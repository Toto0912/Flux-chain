package com.admin.common.utils;


import com.admin.common.dto.GostDto;
import com.admin.entity.Node;
import com.admin.service.nft.ProtocolState;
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
import java.util.Map;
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

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.NftDomainRuntime domainRuntime;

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
                    JSONObject dataObj = body.getJSONObject("data");
                    result.setData(dataObj);
                    String errKind = body.getString("errorKind");
                    result.setSessionId(session.getId());
                    if (dataObj != null) {
                        String fc = dataObj.getString("failureCode");
                        String ec = dataObj.getString("errorCategory");
                        if ((errKind == null || errKind.isBlank()) && fc != null && !fc.isBlank()) {
                            errKind = fc;
                        }
                        if ("APPLY_UNCONFIRMED".equals(fc) || "READBACK_MISMATCH".equals(fc) || "UNCONFIRMED".equals(ec)) {
                            result.setUnconfirmed(true);
                        }
                    }
                    result.setErrorKind(errKind);
                    result.setTransportStatus(Integer.valueOf(0).equals(result.getCode()) ? "OK" : "NODE_ERROR");
                    pending.complete(result);
                }
                return;
            }
            JSONObject versions = body.getJSONObject(DOMAIN_VERSIONS);
            if (versions != null) {
                receiveDomainVersions(session, versions);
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
            JSONObject nftCap = body.getJSONObject("nftCapability");
            if (nftCap != null) {
                receiveNftCapability(id, session, nftCap);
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
    private static final String DOMAIN_VERSIONS = "chainDomainVersions";
    private static final java.util.regex.Pattern DOMAIN_SLOT = java.util.regex.Pattern.compile("[0-9]{1,19}:[0-9]{1,19}:T[1-4]");
    private record AddressVersion(long version, long received) {}

    // Each authenticated connection owns only its own exit observations.
    @SuppressWarnings("unchecked")
    private static void receiveDomainVersions(WebSocketSession session, JSONObject changes) {
        if (changes.size() > 64) return;
        var versions = (ConcurrentHashMap<String, AddressVersion>) session.getAttributes().computeIfAbsent(
                DOMAIN_VERSIONS, ignored -> new ConcurrentHashMap<String, AddressVersion>());
        long now = System.nanoTime();
        changes.forEach((name, value) -> {
            if (!DOMAIN_SLOT.matcher(name).matches() || !(value instanceof String raw) || raw.length()>19) return;
            if (raw.isEmpty()) { versions.remove(name); return; }
            try {
                long version = Long.parseLong(raw);
                if (version > 0 && (versions.size()<65535 || versions.containsKey(name)))
                    versions.put(name, new AddressVersion(version, now));
            } catch (NumberFormatException ignored) { versions.remove(name); }
        });
    }

    public static long domainVersion(long node, long chain, long revision, String id) {
        var session = nodeSessions.get(node);
        if (session == null || !session.isOpen()) return 0;
        Object raw = session.getAttributes().get(DOMAIN_VERSIONS);
        if (raw instanceof java.util.Map<?, ?> versions
                && versions.get(chain + ":" + revision + ":" + id) instanceof AddressVersion current
                && System.nanoTime()-current.received < TimeUnit.SECONDS.toNanos(20)) return current.version;
        return 0;
    }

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
    public static boolean protocolPending(Long id) {
        return supportsProbe(id, "protocolPending");
    }

    private static boolean confirmsProtocol(GostDto ack, JSONObject flags, java.util.List<Integer> families,
                                            boolean modern, ProtocolState state) {
        if (ack == null || !Objects.equals(ack.getCode(), 0) || !"OK".equals(ack.getMsg())) return false;
        if (!modern) return families.isEmpty();
        int mask = ProtocolState.mask(flags.getInteger("http"), flags.getInteger("tls"), flags.getInteger("socks"));
        return state != null && state.confirms(mask, families);
    }

    private static ProtocolState observed(GostDto ack) {
        return ack != null && ack.getData() instanceof JSONObject json ? ProtocolState.read(json) : null;
    }

    private static void noteProtocol(long id, WebSocketSession session, ProtocolState observed, boolean pending) {
        session.getAttributes().put("protocolPending", pending);
        if (nftCapabilityRegistry != null && Boolean.TRUE.equals(session.getAttributes().get("protocolStateV1")))
            nftCapabilityRegistry.recordProtocol(id, session.getId(), observed);
    }

    // Called under @SerializeNodePorts. Never wait for a remote reply while holding nodeLock.
    public static GostDto setProtocol(long id, String expectedSession, JSONObject settings, JSONObject previous,
                                      java.util.List<Integer> families, java.util.function.BooleanSupplier save) {
        WebSocketSession session = nodeSessions.get(id);
        if (session == null || !session.getId().equals(expectedSession)) return protocolError("节点会话已变化，请刷新重试");
        boolean modern = Boolean.TRUE.equals(session.getAttributes().get("protocolStateV1"));
        GostDto ack = send(id, session, settings, "SetProtocol", Long.MAX_VALUE);
        ProtocolState state = observed(ack);
        var live = nftCapabilityRegistry == null ? null : nftCapabilityRegistry.getFreshLive(id, expectedSession);
        ProtocolState seen = live == null ? null : live.getProtocolState();
        if (!confirmsProtocol(ack, settings, families, modern, state)
                || (modern && seen != null && state.revision() < seen.revision())) {
            noteProtocol(id, session, state, true);
            String detail = ack == null || "OK".equals(ack.getMsg()) ? "节点回执不完整" : ack.getMsg();
            return protocolError(detail + "，协议设置待核对，请刷新后重新保存");
        }
        synchronized (nodeLock(id)) {
            if (nodeSessions.get(id) != session || !session.isOpen())
                return protocolError("节点会话已变化，协议设置待核对");
            try {
                if (save.getAsBoolean()) {
                    noteProtocol(id, session, state, false);
                    return ack;
                }
            } catch (RuntimeException failure) {
                log.warn("节点 {} 协议设置写库失败，尝试恢复", id, failure);
            }
        }
        GostDto rollback = send(id, session, previous, "SetProtocol", Long.MAX_VALUE);
        ProtocolState restored = observed(rollback);
        boolean confirmed = nodeSessions.get(id) == session && session.isOpen()
                && confirmsProtocol(rollback, previous, families, modern, restored)
                && (!modern || restored.revision() > state.revision());
        noteProtocol(id, session, restored, !confirmed);
        return protocolError(confirmed ? "面板保存失败，节点已恢复原设置" : "面板保存失败，节点回退待核对");
    }

    private static GostDto protocolError(String message) {
        var result = new GostDto();
        result.setCode(1);
        result.setMsg(message);
        return result;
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
                long connectedAt = System.currentTimeMillis();
                WebSocketSession current = nodeSessions.get(id);
                if (current != null && current.getAttributes().get("connectedAt") instanceof Long old)
                    connectedAt = Math.max(connectedAt, old + 1);
                session.getAttributes().put("connectedAt", connectedAt);
                session.getAttributes().put("capabilityLock", new Object());
                update.eq("id", id).eq("secret", session.getAttributes().get("nodeSecret"))
                        .set("status", 1)
                        .set("last_online_time", connectedAt);
                Object version = session.getAttributes().get("nodeVersion");
                if (version != null) update.set("version", version);
                // Modern handshakes report observed state. Only a legacy GOST-only
                // node may initialize flags directly from the query string.
                if (!Boolean.TRUE.equals(session.getAttributes().get("protocolStateV1"))) {
                    Node stored = Boolean.TRUE.equals(session.getAttributes().get("nftPlanV1"))
                            ? nodeService.getById(id) : null;
                    if (stored != null && (Boolean.TRUE.equals(stored.getNftEnabled()) || "DRAINING".equals(stored.getNftAdminState()))) {
                        for (String key : new String[]{"http", "tls", "socks"}) {
                            if ("1".equals(String.valueOf(session.getAttributes().get(key))))
                                session.getAttributes().put("protocolPending", true);
                        }
                    } else {
                        for (String key : new String[]{"http", "tls", "socks"}) {
                            Object flag = session.getAttributes().get(key);
                            if (flag != null) update.set(key, Integer.valueOf(flag.toString()));
                        }
                    }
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
        if (installed && domainRuntime != null) domainRuntime.queue(id);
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
        if (removed && nftCapabilityRegistry != null) {
            nftCapabilityRegistry.clearNode(id, session.getId());
        }
        if (nodeClockSync != null) {
            nodeClockSync.clearSession(session.getId());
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

    public static java.util.List<Long> domainNodes() {
        return nodeSessions.keySet().stream().filter(WebSocketServer::supportsNftDomainV1).toList();
    }

    public static boolean supportsNftDomainV1(Long nodeId) {
        return nodeId != null && supportsProbe(nodeId, "nftDomainV1") && supportsNftLeaseV2(nodeId);
    }

    public static boolean supportsNftPlanV1(Long nodeId) {
        return supportsProbe(nodeId, "nftPlanV1");
    }

    public static boolean supportsNftPlanV2(Long nodeId) {
        return supportsProbe(nodeId, "nftPlanV2");
    }

    public static boolean supportsNftLeaseV2(Long nodeId) {
        return supportsProbe(nodeId, "nftLeaseV2");
    }

    public static boolean supportsNftProbeV1(Long nodeId) {
        return supportsProbe(nodeId, "nftProbeV1");
    }

    public static String activeSessionId(Long nodeId) {
        WebSocketSession session = nodeSessions.get(nodeId);
        return (session != null && session.isOpen()) ? session.getId() : null;
    }

    public static String activeNftSessionId(Long nodeId) {
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session == null || !session.isOpen()) {
            return null;
        }
        Object attr = session.getAttributes().get("nftSessionId");
        return attr instanceof String s && !s.isBlank() ? s : session.getId();
    }

    @javax.annotation.Resource
    public void setNftCapabilityRegistry(com.admin.service.nft.NodeNftCapabilityRegistry registry) {
        WebSocketServer.nftCapabilityRegistry = registry;
    }

    private static com.admin.service.nft.NodeNftCapabilityRegistry nftCapabilityRegistry;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setNodeClockSync(com.admin.service.nft.NodeClockSync clockSync) {
        WebSocketServer.nodeClockSync = clockSync;
    }

    private static com.admin.service.nft.NodeClockSync nodeClockSync;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setLeaseRecoveryService(com.admin.service.nft.EngineLeaseRecoveryService recoveryService) {
        WebSocketServer.leaseRecoveryService = recoveryService;
    }

    private static com.admin.service.nft.EngineLeaseRecoveryService leaseRecoveryService;

    public static GostDto sendClockSync(long nodeId, String expectedWsSession, String nftSessionId, String syncId) {
        WebSocketSession session = nodeSessions.get(nodeId);
        if (session == null || !session.isOpen()
                || (expectedWsSession != null && !expectedWsSession.equals(session.getId()))
                || !java.util.Objects.equals(nftSessionId, activeNftSessionId(nodeId))) {
            GostDto stale = new GostDto();
            stale.setMsg("节点连接已更换或离线");
            stale.setTransportStatus("PRE_SEND_SESSION_MISMATCH");
            return stale;
        }
        if (!Boolean.TRUE.equals(session.getAttributes().get("nftLeaseV2"))) {
            GostDto unsupported = new GostDto();
            unsupported.setMsg("节点不支持 V2 时钟同步");
            unsupported.setTransportStatus("PRE_SEND_UNSUPPORTED");
            return unsupported;
        }
        JSONObject payload = JSONObject.of(
                "schema", 2,
                "kind", "ClockSync",
                "nodeId", nodeId,
                "sessionId", nftSessionId,
                "syncId", syncId
        );
        Long activeBudget = cleanupDeadline.get();
        long clockBudget = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        long deadline = activeBudget == null ? clockBudget : Math.min(activeBudget, clockBudget);
        return send(nodeId, session, payload, "NftClockSync", deadline);
    }

    private void receiveNftCapability(Long nodeId, WebSocketSession session, JSONObject nftCap) {
        if (nftCapabilityRegistry == null || nodeId == null || session == null || nodeSessions.get(nodeId) != session
                || !java.util.Objects.equals(nftCap.getLong("nodeId"), nodeId)
                || !java.util.Objects.equals(activeNftSessionId(nodeId), nftCap.getString("sessionId"))) {
            return;
        }
        var snap = recordCapability(nodeId, session.getId(), nftCap, nodeService, nftCapabilityRegistry, false);
        if (snap != null && nodeClockSync != null && Boolean.TRUE.equals(session.getAttributes().get("nftLeaseV2"))
                && snap.getInstanceId() != null && !snap.getInstanceId().isBlank()) {
            String instance = snap.getInstanceId();
            String nftSid = activeNftSessionId(nodeId);
            Map<String, Object> attrs = session.getAttributes();
            if (!instance.equals(attrs.get("clockSyncWarm"))
                    && !instance.equals(attrs.put("clockSyncWarm", instance))) {
                // Do not synchronously wait for a write from its own executor.
                Thread.ofVirtual().name("nft-clock-warm-" + nodeId).start(() -> {
                    try {
                        if (nodeSessions.get(nodeId) == session && session.isOpen()
                                && nodeClockSync.sync(nodeId, session.getId(), nftSid, instance) != null) return;
                    } catch (RuntimeException failed) {
                        log.debug("Clock warm-up deferred for node {}", nodeId, failed);
                    }
                    attrs.remove("clockSyncWarm", instance);
                });
            }
        }
        if (snap != null && !snap.isActiveVerified() && supportsProbe(nodeId, "nftCapV1")
                && session.getAttributes().putIfAbsent("autoVerify", true) == null) {
            try {
                capabilityChecks.execute(() -> {
                    try {
                        if (nodeSessions.get(nodeId) != session || !session.isOpen()) return;
                        Node node = nodeService.getById(nodeId);
                        if (node == null || !Boolean.TRUE.equals(node.getNftEnabled())
                                || "DRAINING".equals(node.getNftAdminState())) return;
                        var live = nftCapabilityRegistry.getFreshLive(nodeId, session.getId());
                        if (live == null || live.isActiveVerified()) return;
                        long now = System.currentTimeMillis();
                        Long previous = lastVerification.putIfAbsent(nodeId, now);
                        if (previous != null && (now - previous < 30_000L
                                || !lastVerification.replace(nodeId, previous, now))) {
                            session.getAttributes().remove("autoVerify");
                            return;
                        }
                        if (lastVerification.size() > 512)
                            lastVerification.entrySet().removeIf(e -> now - e.getValue() > 60_000L);
                        withProbeSessions(java.util.Map.of(nodeId, session.getId()), () -> nodeService.verifyNodeNft(nodeId));
                    } catch (RuntimeException e) {
                        log.warn("Automatic nftables check failed for node {}", nodeId, e);
                    }
                });
            } catch (RejectedExecutionException busy) {
                session.getAttributes().remove("autoVerify");
            }
        }
    }

    private static final ConcurrentHashMap<Long,Long> lastVerification = new ConcurrentHashMap<>();
    private static final ThreadPoolExecutor capabilityChecks = new ThreadPoolExecutor(
            2, 2, 30, TimeUnit.SECONDS, new java.util.concurrent.ArrayBlockingQueue<>(32),
            Thread.ofPlatform().daemon().name("nft-recheck-", 0).factory());
    static { capabilityChecks.allowCoreThreadTimeOut(true); }

    // Serialize only this connection's snapshot writes. A replacement session
    // advances last_online_time so an old, slow SQL write no longer matches.
    public static com.admin.service.nft.NodeNftCapabilityRegistry.CapabilitySnapshot recordCapability(
            Long id, String sessionId, JSONObject report, NodeService nodes,
            com.admin.service.nft.NodeNftCapabilityRegistry registry, boolean verified) {
        WebSocketSession session = nodeSessions.get(id);
        if (session == null || !session.getId().equals(sessionId)) return null;
        synchronized (session.getAttributes().getOrDefault("capabilityLock", session.getAttributes())) {
            if (nodeSessions.get(id) != session || !session.isOpen()) return null;
            var snap = registry.updateFromNode(id, sessionId, report);
            if (snap == null || nodes == null || nodeSessions.get(id) != session) return null;
            var update = new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Node>()
                    .eq("id", id).eq("status", 1)
                    .eq("last_online_time", session.getAttributes().get("connectedAt"))
                    .set("nft_capability_json", snap.getRawJson());
            if (verified) {
                String state = switch (String.valueOf(snap.getState())) {
                    case "READY" -> "READY";
                    case "LIMITED" -> "LIMITED";
                    default -> "BLOCKED";
                };
                update.setSql("nft_admin_state=IF(nft_enabled=1 AND nft_admin_state<>'DRAINING','"
                        + state + "',nft_admin_state)");
            }
            nodes.update(update);
            boolean stillCurrent = nodeSessions.get(id) == session;
            if (stillCurrent && snap.isActiveVerified() && leaseRecoveryService != null
                    && Boolean.TRUE.equals(session.getAttributes().get("nftLeaseV2"))) {
                try {
                    capabilityChecks.execute(() -> {
                        try {
                            leaseRecoveryService.onNodeReady(id);
                        } catch (RuntimeException ex) {
                            log.warn("Failed to enqueue auto-recovery after node {} capability ready", id, ex);
                        }
                    });
                } catch (RejectedExecutionException ignored) {
                }
            }
            return stillCurrent ? snap : null;
        }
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

    // Clock handshakes must not queue behind renewal writers or consume fence capacity.
    private static final ThreadPoolExecutor leaseWriters = new ThreadPoolExecutor(
            4, 8, 30, TimeUnit.SECONDS, new java.util.concurrent.ArrayBlockingQueue<>(64),
            Thread.ofPlatform().daemon().name("lease-ws-write-", 0).factory());
    static { leaseWriters.allowCoreThreadTimeOut(true); }

    private static final ThreadPoolExecutor clockWriters = new ThreadPoolExecutor(
            4, 4, 30, TimeUnit.SECONDS, new java.util.concurrent.ArrayBlockingQueue<>(64),
            Thread.ofPlatform().daemon().name("clock-ws-write-", 0).factory());
    static { clockWriters.allowCoreThreadTimeOut(true); }

    // Dedicated priority pool for revocation/fence commands so active撤权 can never
    // be starved behind lease renewals or probe traffic.
    private static final ThreadPoolExecutor fenceWriters = new ThreadPoolExecutor(
            4, 8, 30, TimeUnit.SECONDS, new java.util.concurrent.ArrayBlockingQueue<>(64),
            Thread.ofPlatform().daemon().name("fence-ws-write-", 0).factory());
    static { fenceWriters.allowCoreThreadTimeOut(true); }

    private static final java.util.concurrent.atomic.AtomicLong leaseQueueRejects = new java.util.concurrent.atomic.AtomicLong();
    private static final java.util.concurrent.atomic.AtomicLong fenceQueueRejects = new java.util.concurrent.atomic.AtomicLong();

    public static long leaseWriterRejectCount() {
        return leaseQueueRejects.get();
    }

    public static long fenceWriterRejectCount() {
        return fenceQueueRejects.get();
    }

    private static ThreadPoolExecutor selectBoundedPool(String type) {
        if ("NftFenceService".equals(type) || "PauseService".equals(type) || "DeleteService".equals(type)) {
            return fenceWriters;
        }
        if ("NftClockSync".equals(type)) return clockWriters;
        if ("NftRenewLease".equals(type)) return leaseWriters;
        boolean probe = type.endsWith("ChainSegmentV1") || "TcpPing".equals(type)
                || "NftProbeTcpSegment".equals(type) || "NftProbeTcpChain".equals(type)
                || "UdpStunProbe".equals(type) || "QuicUdpProbe".equals(type);
        return probe ? segmentWriters : boundedWriters;
    }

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
        return withRpcBudget(deadline, cleanup::getAsBoolean);
    }

    public static long limitRpcDeadline(long proposed) {
        Long outer = cleanupDeadline.get();
        return outer == null ? proposed : Math.min(outer, proposed);
    }

    public static <T> T withRpcBudget(long deadline, java.util.function.Supplier<T> action) {
        Long outer = cleanupDeadline.get();
        cleanupDeadline.set(outer == null ? deadline : Math.min(outer, deadline));
        try { return action.get(); }
        finally {
            if (outer == null) cleanupDeadline.remove();
            else cleanupDeadline.set(outer);
        }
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
            stale.setTransportStatus("PRE_SEND_SESSION_MISMATCH");
            return stale;
        }
        if (session == null) {
            GostDto offline = new GostDto();
            offline.setMsg("节点不在线");
            offline.setTransportStatus("PRE_SEND_OFFLINE");
            return offline;
        }
        if (requiredCapability != null && !Boolean.TRUE.equals(session.getAttributes().get(requiredCapability))) {
            GostDto refused = new GostDto();
            refused.setTransportStatus("PRE_SEND_UNSUPPORTED");
            refused.setMsg("chainSegmentProbeV1".equals(requiredCapability) ? "节点缺少分段探测能力"
                    : "pausedIngress".equals(requiredCapability) ? "入口节点不能确认创建时暂停，请先升级节点"
                    : "节点缺少所需能力：" + requiredCapability + "，请先升级节点");
            return refused;
        }
        Long until = cleanupDeadline.get();
        long retryDeadline = limitRpcDeadline(System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
        GostDto result = send(node_id, session, msg, type, until == null ? Long.MAX_VALUE : until);
        // Only the dispatcher's explicit rejection precedes execution. A plan
        // receipt, lost response or session change must go through reconciliation.
        if ("BUSY".equals(result.getErrorKind()) && result.getData() == null && !result.isUnconfirmed()
                && "NODE_ERROR".equals(result.getTransportStatus()) && session.getId().equals(result.getSessionId())
                && java.util.Set.of("NftCheckDomainTargets", "NftPreparePlan", "NftActivatePlan",
                        "NftInspectPlan", "NftRetirePlan", "NftAbortPlan", "SetProtocol").contains(type)
                && retryDeadline - System.nanoTime() > TimeUnit.MILLISECONDS.toNanos(400)) {
            try { Thread.sleep(60); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return result;
            }
            if (nodeSessions.get(node_id) == session && session.isOpen()
                    && retryDeadline - System.nanoTime() > TimeUnit.MILLISECONDS.toNanos(300))
                return send(node_id, session, msg, type, retryDeadline);
        }
        return result;
    }

    private static GostDto send(Long node_id, WebSocketSession nodeSession, Object msg, String type, long deadline) {

        if (nodeSession == null) {
            log.info("发送消息失败：节点 {} 不在线或会话不存在", node_id);
            GostDto result = new GostDto();
            result.setMsg("节点不在线");
            result.setTransportStatus("PRE_SEND_OFFLINE");
            return result;
        }

        WebSocketServer owner=(WebSocketServer)nodeSession.getAttributes().get("handler");
        if (owner!=null && owner.intents!=null && java.util.Set.of("AddService","UpdateService","ResumeService","NftPreparePlan","NftActivatePlan").contains(type)
                && owner.intents.blocksDeployment(node_id)){
            GostDto result=new GostDto();
            result.setMsg("节点有待确认的已删除规则，请等待清理");
            result.setTransportStatus("PRE_SEND_BLOCKED");
            return result;
        }
        if (!nodeSession.isOpen()) {
            log.info("发送消息失败：节点 {} 连接已断开，清理会话", node_id);
            WebSocketServer handler = (WebSocketServer) nodeSession.getAttributes().get("handler");
            if (handler != null) handler.afterConnectionClosed(nodeSession, CloseStatus.SERVER_ERROR);
            GostDto result = new GostDto();
            result.setMsg("节点连接已断开");
            result.setTransportStatus("PRE_SEND_OFFLINE");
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
                stale.setTransportStatus("PRE_SEND_SESSION_MISMATCH");
                return stale;
            }
            pendingRequests.put(pendingKey, future);
        }
        
        // 获取节点密钥用于加密
        String nodeSecret = (String) nodeSession.getAttributes().get("nodeSecret");
        java.util.concurrent.atomic.AtomicBoolean sendAttempted = new java.util.concurrent.atomic.AtomicBoolean(false);

        try {
            JSONObject data = new JSONObject();
            data.put("type", type);
            data.put("data", msg);
            data.put("requestId", requestId);
            if (type.startsWith("Nft") || "SetProtocol".equals(type)) {
                data.put("controlSession",nodeSession.getAttributes().getOrDefault("nftSessionId",nodeSession.getId()));
                data.put("issuedAt",System.currentTimeMillis());
            }
            String message = data.toJSONString();
            GostDto result;
            if (deadline == Long.MAX_VALUE) {
                sendAttempted.set(true);
                sendToUser(nodeSession, message, nodeSecret);
                result = future.get(10, TimeUnit.SECONDS);
            } else {
                long now = System.nanoTime();
                long until = Math.min(deadline, now + TimeUnit.SECONDS.toNanos(10));
                if (until <= now) {
                    GostDto busy = new GostDto();
                    busy.setMsg("等待响应超时");
                    busy.setTransportStatus("PRE_SEND_DEADLINE");
                    return busy;
                }
                try {
                    ThreadPoolExecutor pool = selectBoundedPool(type);
                    long queuedAtNs = System.nanoTime();
                    // Once accepted the task may start even if the caller is interrupted.
                    sendAttempted.set(true);
                    pool.execute(() -> {
                        long startedWriteNs = System.nanoTime();
                        try {
                            sendToUser(nodeSession, message, nodeSecret, until);
                            long doneWriteNs = System.nanoTime();
                            long queueWaitMs = TimeUnit.NANOSECONDS.toMillis(startedWriteNs - queuedAtNs);
                            long writeMs = TimeUnit.NANOSECONDS.toMillis(doneWriteNs - startedWriteNs);
                            if ((pool == leaseWriters || pool == clockWriters || pool == fenceWriters) && (queueWaitMs > 500L || writeMs > 500L)) {
                                log.warn("节点 {} {} 发送延迟偏高: queueWaitMs={} writeMs={} active={}",
                                        node_id, type, queueWaitMs, writeMs, pool.getActiveCount());
                            }
                        } catch (Exception failure) {
                            future.completeExceptionally(failure);
                        }
                    });
                } catch (RejectedExecutionException busy) {
                    if ("NftRenewLease".equals(type) || "NftClockSync".equals(type)) {
                        leaseQueueRejects.incrementAndGet();
                    } else if ("NftFenceService".equals(type) || "PauseService".equals(type) || "DeleteService".equals(type)) {
                        fenceQueueRejects.incrementAndGet();
                    }
                    GostDto rejected = new GostDto();
                    rejected.setMsg("发送队列繁忙");
                    rejected.setTransportStatus("PRE_SEND_BUSY");
                    return rejected;
                }
                result = future.get(Math.max(0L, until - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
            
            log.debug("节点 {} 命令完成，结果码 {}", node_id, result.getCode());
            return result;
            
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            GostDto result=new GostDto();
            result.setMsg("调用已取消");
            result.setTransportStatus("INTERRUPTED");
            result.setUnconfirmed(sendAttempted.get());
            result.setSessionId(nodeSession.getId());
            return result;
        } catch (Exception e) {

            GostDto result = new GostDto();
            result.setSessionId(nodeSession.getId());
            if (e instanceof TimeoutException || e.getCause() instanceof TimeoutException) {
                result.setMsg("等待响应超时");
                result.setTransportStatus("TIMEOUT");
                result.setUnconfirmed(sendAttempted.get());
                log.info("节点 {} 响应超时，可能存在连接问题", node_id);
            } else {
                result.setMsg("发送消息失败");
                result.setTransportStatus(sendAttempted.get() ? "IN_FLIGHT_DISCONNECT" : "PRE_SEND_ERROR");
                result.setUnconfirmed(sendAttempted.get());
                log.warn("向节点 {} 发送命令失败，类型 {}", node_id, e.getClass().getSimpleName());
                close(nodeSession);
            }
            return result;
        } finally {
            pendingRequests.remove(pendingKey, future);
        }
    }

    
}
