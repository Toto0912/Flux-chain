package com.admin.common.utils;


import com.admin.common.dto.GostDto;
import com.admin.entity.Node;
import com.admin.mapper.SpeedLimitMapper;
import com.admin.service.NodeService;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import javax.annotation.Resource;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;


@Slf4j
public class WebSocketServer extends TextWebSocketHandler {
    private static final int NODE_TEXT_MESSAGE_LIMIT = 256 * 1024;

    @Resource
    NodeService nodeService;

    @Resource
    AccountAccess accounts;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.telegram.TelegramNodeMonitorService telegramNodeMonitorService;

    // Only session publication and the corresponding DB write share this lock.
    private static final Object[] nodeLocks = java.util.stream.IntStream.range(0, 64)
            .mapToObj(i -> new Object()).toArray(Object[]::new);

    private static Object nodeLock(long id) {
        return nodeLocks[Math.floorMod(id, nodeLocks.length)];
    }

    // 存储所有活跃的 WebSocket 连接（
    private final CopyOnWriteArraySet<WebSocketSession> activeSessions = new CopyOnWriteArraySet<>();
    
    // 存储节点ID和对应的WebSocket session映射
    private static final ConcurrentHashMap<Long, WebSocketSession> nodeSessions = new ConcurrentHashMap<>();
    
    // 存储等待响应的请求，key为requestId，value为CompletableFuture
    private static final class SegmentReply extends CompletableFuture<GostDto> {
        private final String responseType;
        private SegmentReply(String type){responseType=type+"Response";}
    }

    private static final ConcurrentHashMap<String, CompletableFuture<GostDto>> pendingRequests = new ConcurrentHashMap<>();
    
    // 缓存加密器实例，避免重复创建
    private static final ConcurrentHashMap<String, AESCrypto> cryptoCache = new ConcurrentHashMap<>();

    //接受客户端消息
    @Override
    public void handleTextMessage(WebSocketSession session, TextMessage message) {
        if (!"1".equals(session.getAttributes().get("type"))) return;
        Long id = (Long) session.getAttributes().get("id");
        if (nodeSessions.get(id) != session) return;
        String secret = (String) session.getAttributes().get("nodeSecret");
        try {
            JSONObject body = JSON.parseObject(message.getPayload());
            if (Boolean.TRUE.equals(session.getAttributes().get("encryptedCommands")) && !body.getBooleanValue("encrypted")) return;
            if (body.getBooleanValue("encrypted")) {
                body = JSON.parseObject(getOrCreateCrypto(secret).decryptString(body.getString("data")));
            }
            String requestId = body.getString("requestId");
            if (requestId != null) {
                String key=session.getId()+"/"+requestId;
                CompletableFuture<GostDto> pending=pendingRequests.get(key);
                if (pending instanceof SegmentReply segment && (!segment.responseType.equals(body.getString("type"))
                        || message.getPayloadLength()>8192))return;
                if (pending != null && pendingRequests.remove(key,pending)) {
                    GostDto result = new GostDto();
                    result.setCode(Boolean.TRUE.equals(body.getBoolean("success")) ? 0 : "missing".equals(body.getString("errorKind")) ? 404 : "limiterMissing".equals(body.getString("errorKind")) ? 422 : "probeBusy".equals(body.getString("errorKind")) ? 429 : 1);
                    result.setMsg(Objects.toString(body.getString("message"), "节点回执缺少消息"));
                    result.setData(body.getJSONObject("data"));
                    pending.complete(result);
                }
                return;
            }
            JSONObject fifo = body.getJSONObject(FIFO_TARGETS);
            if (fifo != null) {
                receiveFifoTargets(session, fifo);
                return;
            }
            JSONObject targets = body.getJSONObject(BUSINESS_TARGETS);
            if (targets != null) {
                receiveBusinessTargets(session, targets);
                return;
            }
            JSONObject metrics = new JSONObject();
            for (String key : new String[]{"memory_usage", "cpu_usage", "bytes_received", "bytes_transmitted", "uptime"}) {
                Object value = body.get(key);
                if (!(value instanceof Number) || !Double.isFinite(((Number) value).doubleValue())) return;
                metrics.put(key, value);
            }
            for (String key : new String[]{"withheld_input", "withheld_output"}) {
                Object value = body.get(key);
                if (value instanceof Number number && number.longValue() >= 0) metrics.put(key, number);
            }
            sendToUser(session, "{\"type\":\"call\"}", secret);
            synchronized(nodeLock(id)) { broadcast(id, "info", metrics.toJSONString(), session); }
        } catch (Exception e) {
            log.warn("节点 {} 的消息处理失败，类型 {}", id, e.getClass().getSimpleName());
        }
    }

    private static final String BUSINESS_TARGETS = "chainBusinessTargets";
    private static final java.util.regex.Pattern EXIT_NAME = java.util.regex.Pattern.compile("fcx_[0-9]+_[a-f0-9]+");
    private static final String FIFO_TARGETS = "chainFifoTargets";
    private static final java.util.regex.Pattern FIFO_EXIT = java.util.regex.Pattern.compile("fcx_[0-9]+_[a-f0-9]+(?:_udp)?");
    private record FifoSelection(String address, long received) {}

    // These are the exit's current choices for new connections, independent
    // of the last successful business connection or any probe destination.
    @SuppressWarnings("unchecked")
    private static void receiveFifoTargets(WebSocketSession session, JSONObject changes) {
        if (changes.size() > 64) return;
        var targets = (ConcurrentHashMap<String, FifoSelection>) session.getAttributes().computeIfAbsent(
                FIFO_TARGETS, key -> new ConcurrentHashMap<String, FifoSelection>());
        long now = System.nanoTime();
        changes.forEach((name, value) -> {
            if (name.length() > 100 || !FIFO_EXIT.matcher(name).matches() || !(value instanceof String address)) return;
            if (address.isEmpty()) targets.remove(name);
            else if (address.length() <= 300 && (targets.size() < 65535 || targets.containsKey(name)))
                targets.put(name, new FifoSelection(address, now));
        });
    }

    public static String fifoTarget(long nodeId, String sessionId, String endpoint) {
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session == null || !session.isOpen() || !session.getId().equals(sessionId)) return null;
        Object values = session.getAttributes().get(FIFO_TARGETS);
        // Nodes renew unchanged selections every ten seconds.
        if (values instanceof java.util.Map<?, ?> targets && targets.get(endpoint) instanceof FifoSelection target
                && System.nanoTime() - target.received() < TimeUnit.SECONDS.toNanos(20)) return target.address();
        return null;
    }

    @SuppressWarnings("unchecked")
    private static void receiveBusinessTargets(WebSocketSession session, JSONObject changes) {
        if (changes.size() > 64) return;
        var targets = (ConcurrentHashMap<String, String>) session.getAttributes().computeIfAbsent(
                BUSINESS_TARGETS, key -> new ConcurrentHashMap<String, String>());
        changes.forEach((name, value) -> {
            if (name.length() > 100 || !EXIT_NAME.matcher(name).matches() || !(value instanceof String address)) return;
            if (address.isEmpty()) targets.remove(name);
            else if (address.length() <= 300 && (targets.size() < 65535 || targets.containsKey(name))) targets.put(name, address);
        });
    }

    public static String lastBusinessTarget(long nodeId, String endpoint) {
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session == null || !session.isOpen()) return null;
        Object targets = session.getAttributes().get(BUSINESS_TARGETS);
        if (targets instanceof java.util.Map<?, ?> values && values.get(endpoint) instanceof String address) return address;
        return null;
    }

    private static AESCrypto getOrCreateCrypto(String secret) {
        return cryptoCache.computeIfAbsent(secret, AESCrypto::create);
    }

    public static boolean whileOffline(long id,java.util.function.BooleanSupplier confirm){
        synchronized(nodeLock(id)){return !online(id) && confirm.getAsBoolean();}
    }
    public static boolean online(long id){
        WebSocketSession session=nodeSessions.get(id);
        return session!=null && session.isOpen();
    }
    public static GostDto setProtocol(long id, Object settings, Object previous, java.util.function.BooleanSupplier save) {
        WebSocketSession session = nodeSessions.get(id);
        GostDto ack = send(id,session,settings,"SetProtocol",Long.MAX_VALUE);
        if (!Objects.equals(ack.getCode(),0) || !"OK".equals(ack.getMsg())) {
            ack.setCode(1);
            return ack;
        }
        try {
            synchronized(nodeLock(id)) {
                if (nodeSessions.get(id)!=session || !session.isOpen()) {
                    ack.setCode(1);
                    ack.setMsg("节点会话已变化，请刷新重试");
                    return ack;
                }
                if (save.getAsBoolean()) return ack;
            }
        } catch (RuntimeException failure) {
            send(id,session,previous,"SetProtocol",Long.MAX_VALUE);
            throw failure;
        }
        GostDto rollback = send(id,session,previous,"SetProtocol",Long.MAX_VALUE);
        ack.setCode(1);
        ack.setMsg(Objects.equals(rollback.getCode(),0) ? "面板保存失败，节点已恢复原设置" : "面板保存失败，节点回退尚未确认");
        return ack;
    }

    public static void forgetNode(long id, String secret) {
        WebSocketSession retired;
        synchronized(nodeLock(id)){
            retired=nodeSessions.get(id);
            if(retired!=null && Objects.equals(retired.getAttributes().get("nodeSecret"),secret)){
                nodeSessions.remove(id,retired);
            } else retired=null;
            if(secret!=null)cryptoCache.remove(secret);
        }
        if(retired!=null){cancelRequests(retired);close(retired);}
    }

    private static void cancelRequests(WebSocketSession session) {
        String prefix=session.getId()+"/";
        pendingRequests.forEach((key,future)->{
            if(key.startsWith(prefix)&&pendingRequests.remove(key,future))
                future.completeExceptionally(new java.io.IOException("节点连接已关闭"));
        });
    }

    private static void close(WebSocketSession session) {
        try { session.close(); } catch (Exception ignored) {}
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        if ("0".equals(session.getAttributes().get("type"))) {
            MonitorFeed feed=new MonitorFeed(session);
            feeds.put(session,feed);
            activeSessions.add(session);
            try { senders.execute(feed); }
            catch (java.util.concurrent.RejectedExecutionException full){activeSessions.remove(session);feeds.remove(session); close(session);}
            return;
        }
        Long id = (Long) session.getAttributes().get("id");
        session.setTextMessageSizeLimit(NODE_TEXT_MESSAGE_LIMIT);
        session.getAttributes().put("handler", this);
        WebSocketSession previous = null;
        boolean installed = false;
        try {
            synchronized (nodeLock(id)) {
                com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Node> update =
                        new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<>();
                update.eq("id", id).eq("secret", session.getAttributes().get("nodeSecret"))
                        .set("status", 1)
                        .set("last_online_time", System.currentTimeMillis());
                Object version = session.getAttributes().get("nodeVersion");
                if (version != null) update.set("version", version);
                for (String key : new String[]{"http", "tls", "socks"}) {
                    Object flag = session.getAttributes().get(key);
                    if (flag != null) update.set(key, Integer.valueOf(flag.toString()));
                }
                if (nodeService.update(update)) {
                    previous = nodeSessions.put(id, session);
                    installed = true;
                    broadcast(id, "status", 1, session);
                }
            }
        } finally {
            if (!installed) close(session);
            if (previous != null && previous != session) {cancelRequests(previous);close(previous);}
        }
        if (installed && telegramNodeMonitorService != null) {
            telegramNodeMonitorService.onNodeOnline(id);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        MonitorFeed feed=feeds.remove(session);
        if(feed!=null)feed.stop();
        if (activeSessions.remove(session) || !"1".equals(session.getAttributes().get("type"))) return;
        Long id = (Long) session.getAttributes().get("id");
        boolean removed = false;
        try {
            synchronized (nodeLock(id)) {
                if(nodeSessions.remove(id,session)){
                    nodeService.update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Node>()
                            .eq("id",id).set("status",0).set("last_offline_time", System.currentTimeMillis()));
                    broadcast(id,"status",0,null);
                    removed = true;
                }
            }
        } finally {cancelRequests(session);}
        if (removed && telegramNodeMonitorService != null) {
            telegramNodeMonitorService.onNodeOffline(id);
        }
    }

    private void broadcast(Long id, String kind, Object data, WebSocketSession source) {
        JSONObject event = new JSONObject();
        event.put("id", id.toString());
        event.put("type", kind);
        event.put("data", data);
        String message = event.toJSONString();
        for(WebSocketSession browser:activeSessions) {
            MonitorFeed feed=feeds.get(browser);
            if(feed!=null && nodeSessions.get(id)==source)feed.offer(id,kind,message);
        }
    }

    private final java.util.concurrent.ExecutorService senders=new java.util.concurrent.ThreadPoolExecutor(
        0,64,30,TimeUnit.SECONDS,new java.util.concurrent.SynchronousQueue<>(),
        r->{Thread t=new Thread(r,"monitor-send"); t.setDaemon(true);return t;});
    private final ConcurrentHashMap<WebSocketSession,MonitorFeed> feeds=new ConcurrentHashMap<>();
    @javax.annotation.PreDestroy
    public void stopMonitors(){
        feeds.forEach((session,feed)->{feed.stop();activeSessions.remove(session);close(session);});
        feeds.clear();
        senders.shutdownNow();
        nodeSessions.forEach((id,session)->{
            if(session.getAttributes().get("handler")==this){
                try {afterConnectionClosed(session,CloseStatus.GOING_AWAY);}
                catch(RuntimeException failure){log.warn("节点 {} 停机状态更新失败 {}",id,failure.getClass().getSimpleName());}
                finally {close(session);}
            }
        });
    }
    @Resource private com.admin.service.ForwardIntentService intents;
    private record Event(long node,String kind,String text) {}
    private final class MonitorFeed implements Runnable {
        final WebSocketSession session;
        final java.util.ArrayDeque<Event> queue=new java.util.ArrayDeque<>();
        boolean stopped;
        long checks, checkNanos;
        MonitorFeed(WebSocketSession s){session=s;
            if(s instanceof org.springframework.web.socket.adapter.standard.StandardWebSocketSession standard)
                standard.getNativeSession().getUserProperties().put("org.apache.tomcat.websocket.BLOCKING_SEND_TIMEOUT",3000L);
        }
        synchronized void offer(long node,String kind,String text){
            if(stopped)return;
            queue.removeIf(e->e.node()==node && e.kind().equals("info"));
            if(queue.size()>=128){stop();return;}
            queue.addLast(new Event(node,kind,text));notifyAll();
        }
        synchronized void stop(){stopped=true;queue.clear();notifyAll();}
        public void run(){
            try {
                while(true){
                    Event event;
                    synchronized(this){while(!stopped && queue.isEmpty())wait(); if(stopped)return;event=queue.removeFirst();}
                    long started=System.nanoTime();
                    com.admin.entity.User user;
                    try {user=accounts.authenticate((String)session.getAttributes().get("monitorToken"));}
                    finally {checks++; checkNanos+=System.nanoTime()-started;}
                    if(user==null || !Objects.equals(user.getRoleId(),0)||!session.isOpen())return;
                    session.sendMessage(new TextMessage(event.text()));
                }
            }catch(InterruptedException interrupted){Thread.currentThread().interrupt();}
            catch(Exception failure){log.debug("监控发送结束 {}",failure.getClass().getSimpleName());}
            finally{log.debug("监控会话权限复核次数 {} 累计毫秒 {}",checks,TimeUnit.NANOSECONDS.toMillis(checkNanos));
                activeSessions.remove(session);feeds.remove(session,this);close(session);}
        }
    }

    private static void sendToUser(WebSocketSession session, String message, String secret) throws Exception {
        sendToUser(session, message, secret, Long.MAX_VALUE);
    }

    private static void sendToUser(WebSocketSession session, String message, String secret, long until) throws Exception {
        synchronized (session) {
            if (until != Long.MAX_VALUE && System.nanoTime() >= until) throw new TimeoutException();
            if (!session.isOpen()) throw new java.io.IOException("连接已关闭");
            JSONObject encrypted = new JSONObject();
            encrypted.put("encrypted", true);
            encrypted.put("data", getOrCreateCrypto(secret).encrypt(message));
            encrypted.put("timestamp", System.currentTimeMillis());
            session.sendMessage(new TextMessage(encrypted.toJSONString()));
        }
    }

    public static boolean supportsUdpStunProbe(Long nodeId) {
        return supportsProbe(nodeId, "udpStunProbe");
    }

    public static boolean supportsUdpEchoProbe(Long nodeId) {
        return supportsProbe(nodeId, "udpEchoProbe");
    }

    public static boolean supportsForwardUdpStun(Long nodeId) {
        return supportsProbe(nodeId, "forwardUdpStun");
    }

    public static boolean supportsForwardUdpEcho(Long nodeId) {
        return supportsProbe(nodeId, "forwardUdpEcho");
    }

    public static boolean supportsUdpEchoAuth(Long nodeId) {
        return supportsProbe(nodeId, "udpEchoAuth");
    }

    public static boolean supportsForwardEgressStun(Long nodeId) {
        return supportsProbe(nodeId, "forwardEgressStun");
    }

    public static boolean supportsForwardTargetHealth(Long nodeId) {
        return supportsProbe(nodeId, "forwardTargetHealth");
    }

    public static boolean supportsChainMultiTarget(Long nodeId) {
        return supportsProbe(nodeId, "chainMultiTarget");
    }

    private static final ThreadLocal<java.util.Map<Long, String>> expectedSessions = new ThreadLocal<>();

    public static <T> T withProbeSessions(java.util.Map<Long, String> sessions, java.util.function.Supplier<T> command) {
        var previous = expectedSessions.get();
        expectedSessions.set(sessions);
        try {
            return command.get();
        } finally {
            if (previous == null) expectedSessions.remove(); else expectedSessions.set(previous);
        }
    }

    public static String probeSession(Long nodeId, String... capabilities) {
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session == null || !session.isOpen()) return null;
        for (String capability : capabilities) {
            if (!Boolean.TRUE.equals(session.getAttributes().get(capability))) return null;
        }
        return session.getId();
    }

    public static boolean supportsProbe(Long nodeId, String capability) {
        WebSocketSession session = nodeSessions.get(nodeId);
        return session != null && session.isOpen() && Boolean.TRUE.equals(session.getAttributes().get(capability));
    }

    @Resource private SpeedLimitMapper speedLimits;

    // No queue: a stalled transport may keep its writer, but cannot extend a grant batch.
    private static final ThreadPoolExecutor boundedWriters = new ThreadPoolExecutor(
            0, 4, 30, TimeUnit.SECONDS, new SynchronousQueue<>(),
            Thread.ofPlatform().daemon().name("bounded-ws-write-", 0).factory());

    // Isolate the 16 probe workers from grant/cleanup admission. A short queue
    // covers back-to-back sends while a just-completed writer is returning.
    private static final ThreadPoolExecutor segmentWriters = new ThreadPoolExecutor(
            16, 16, 30, TimeUnit.SECONDS, new java.util.concurrent.ArrayBlockingQueue<>(16),
            Thread.ofPlatform().daemon().name("segment-ws-write-",0).factory());
    static { segmentWriters.allowCoreThreadTimeOut(true); }

    private static GostDto limiterError(String message) {
        GostDto result = new GostDto();
        result.setCode(422);
        result.setMsg(message);
        return result;
    }

    public static GostDto sendForward(Long nodeId, Object msg, String type, Integer limiter, Long tunnelId, long deadline) {
        Long budget = cleanupDeadline.get();
        if (budget != null) deadline = Math.min(deadline,budget);
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session != null && limiter != null) {
            WebSocketServer owner = (WebSocketServer) session.getAttributes().get("handler");
            var definition = owner == null ? null : owner.speedLimits.forTunnel(limiter, tunnelId);
            if (definition == null) return limiterError("限速定义已失效，请更换或清除授权限速");
            if (!Boolean.TRUE.equals(session.getAttributes().get("registeredLimiter"))) {
                // Stock nodes check the real registry before accepting UpdateLimiters.
                var payload = GostUtil.limiterUpdate(definition.getId(), GostUtil.limiterRate(definition.getSpeed()));
                GostDto ack = send(nodeId, session, payload, "UpdateLimiters", deadline);
                if (!Objects.equals(ack.getCode(), 0) || !"OK".equals(ack.getMsg()))
                    return limiterError("旧节点未确认限速定义，请先同步入口节点的限速规则");
            }
        }
        return send(nodeId, session, msg, type, deadline);
    }

    private static final ThreadLocal<Long> cleanupDeadline = new ThreadLocal<>();
    public static boolean withCleanupBudget(java.util.function.BooleanSupplier cleanup) {
        return withBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(3), cleanup);
    }
    public static boolean withBudget(long deadline, java.util.function.BooleanSupplier cleanup) {
        cleanupDeadline.set(deadline);
        try { return cleanup.getAsBoolean(); }
        finally { cleanupDeadline.remove(); }
    }

    public static GostDto send_msg(Long node_id, Object msg, String type) {
        return send_msg(node_id, msg, type, null);
    }

    public static GostDto send_msg(Long node_id, Object msg, String type, String requiredCapability) {
        WebSocketSession session = nodeSessions.get(node_id);
        var expected = expectedSessions.get();
        if (expected != null && expected.containsKey(node_id)
                && (session == null || !expected.get(node_id).equals(session.getId()))) {
            GostDto stale = new GostDto();
            stale.setMsg("节点连接已更换，等待重新探测");
            return stale;
        }
        if (requiredCapability != null && (session == null || !Boolean.TRUE.equals(session.getAttributes().get(requiredCapability)))) {
            GostDto refused = new GostDto();
            refused.setMsg("chainSegmentProbeV1".equals(requiredCapability) ? "节点缺少分段探测能力" : "入口节点不能确认创建时暂停，请先升级节点");
            return refused;
        }
        Long until = cleanupDeadline.get();
        return send(node_id, session, msg, type, until == null ? Long.MAX_VALUE : until);
    }

    private static GostDto send(Long node_id, WebSocketSession nodeSession, Object msg, String type, long deadline) {

        if (nodeSession == null) {
            log.info("发送消息失败：节点 {} 不在线或会话不存在", node_id);
            GostDto result = new GostDto();
            result.setMsg("节点不在线");
            return result;
        }

        WebSocketServer owner=(WebSocketServer)nodeSession.getAttributes().get("handler");
        if (owner!=null && owner.intents!=null && java.util.Set.of("AddService","UpdateService","ResumeService").contains(type)
                && owner.intents.blocksDeployment(node_id)){
            GostDto result=new GostDto();result.setMsg("节点有待确认的已删除规则，请等待清理");return result;
        }
        if (!nodeSession.isOpen()) {
            log.info("发送消息失败：节点 {} 连接已断开，清理会话", node_id);
            WebSocketServer handler = (WebSocketServer) nodeSession.getAttributes().get("handler");
            if (handler != null) handler.afterConnectionClosed(nodeSession, CloseStatus.SERVER_ERROR);
            GostDto result = new GostDto();
            result.setMsg("节点连接已断开");
            return result;
        }

        // 生成唯一的请求ID
        String requestId = UUID.randomUUID().toString();
        
        // 创建CompletableFuture用于等待响应
        CompletableFuture<GostDto> future = type.endsWith("ChainSegmentV1") ? new SegmentReply(type) : new CompletableFuture<>();
        String pendingKey = nodeSession.getId() + "/" + requestId;
        synchronized(nodeLock(node_id)) {
            if (nodeSessions.get(node_id) != nodeSession) {
                GostDto stale = new GostDto();
                stale.setMsg("节点连接已更换");
                return stale;
            }
            pendingRequests.put(pendingKey, future);
        }
        
        // 获取节点密钥用于加密
        String nodeSecret = (String) nodeSession.getAttributes().get("nodeSecret");

        try {
            JSONObject data = new JSONObject();
            data.put("type", type);
            data.put("data", msg);
            data.put("requestId", requestId);
            String message = data.toJSONString();
            GostDto result;
            if (deadline == Long.MAX_VALUE) {
                sendToUser(nodeSession, message, nodeSecret);
                result = future.get(10, TimeUnit.SECONDS);
            } else {
                long now = System.nanoTime();
                long until = Math.min(deadline, now + TimeUnit.SECONDS.toNanos(10));
                if (until <= now) throw new TimeoutException();
                try {
                    boolean probe = type.endsWith("ChainSegmentV1") || "TcpPing".equals(type)
                            || "UdpStunProbe".equals(type) || "QuicUdpProbe".equals(type);
                    (probe ? segmentWriters : boundedWriters).execute(() -> {
                        try {
                            sendToUser(nodeSession, message, nodeSecret, until);
                        } catch (Exception failure) {
                            future.completeExceptionally(failure);
                        }
                    });
                } catch (RejectedExecutionException busy) {
                    throw new TimeoutException();
                }
                result = future.get(Math.max(0L, until - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
            
            log.debug("节点 {} 命令完成，结果码 {}", node_id, result.getCode());
            return result;
            
        } catch (InterruptedException interrupted) {
            pendingRequests.remove(pendingKey,future);
            Thread.currentThread().interrupt();
            GostDto result=new GostDto();result.setMsg("调用已取消");return result;
        } catch (Exception e) {
            // 清理请求和映射关系
            pendingRequests.remove(pendingKey, future);

            GostDto result = new GostDto();
            if (e instanceof TimeoutException || e.getCause() instanceof TimeoutException) {
                result.setMsg("等待响应超时");
                log.info("节点 {} 响应超时，可能存在连接问题", node_id);
            } else {
                result.setMsg("发送消息失败");
                log.warn("向节点 {} 发送命令失败，类型 {}", node_id, e.getClass().getSimpleName());
                close(nodeSession);
            }
            return result;
        }
    }

    
}
