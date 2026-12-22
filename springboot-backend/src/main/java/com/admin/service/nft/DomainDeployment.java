package com.admin.service.nft;

import com.admin.common.aop.NodePortAllocationAspect;
import com.admin.common.lang.R;
import com.admin.common.utils.DisplayNames;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.Forward;
import com.admin.entity.ForwardChain;
import com.admin.entity.Node;
import com.admin.entity.Tunnel;
import com.admin.entity.UserTunnel;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;

/**
 * A deployment has two short, serialized visits. The first only reads and
 * validates the candidate. DNS and health calls run between visits, after
 * leaving the port lock, the service monitor and any transaction. Re-entering
 * uses the normal operation, so all authorization and port checks run again.
 */
@Service
public class DomainDeployment {
    private final JdbcTemplate db;
    private final ChainPlanCompiler compiler;
    private final NftDomainRuntime runtime;
    private final LeaseEligibility leases;
    private final ExecutorService workers = new ThreadPoolExecutor(8, 8, 20, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64), task -> {
                Thread t = new Thread(task, "nft-check-domain");
                t.setDaemon(true);
                return t;
            });

    public DomainDeployment(JdbcTemplate db, ChainPlanCompiler compiler, NftDomainRuntime runtime, LeaseEligibility leases) {
        this.db = db;
        this.compiler = compiler;
        this.runtime = runtime;
        this.leases = leases;
    }

    @PreDestroy
    public void close() { workers.shutdownNow(); }

    record Version(long rev, long policy) {}
    record Recipient(long node, String label, String session, String ws, Long nodeEpoch, List<Map<String,Object>> items) {}
    record Snapshot(String kind, long owner, int user, long tunnel, long recovery, Version version, List<?> rule,
                    List<NftDomainRuntime.Endpoint> endpoints, List<Recipient> recipients, int timeoutMs) {}
    record Answer(long node, String ref, long expires, String error) {}
    record Checked(Snapshot snapshot, String attempt, Map<Long,Answer> answers) {}

    // Only present while the same caller performs its revalidated commit.
    private static final ThreadLocal<Checked> current = new ThreadLocal<>();

    private static long n(Long value) { return Objects.requireNonNullElse(value, 0L); }

    Version preview(String kind, long id, Long desired, Long confirmed, Long policy) {
        long rev = Math.max(n(desired), n(confirmed)), epoch = n(policy);
        if (id != 0) {
            List<Version> rows = db.query("SELECT max_rev,max_policy_epoch FROM engine_owner_floor WHERE owner_kind=? AND owner_id=?",
                    (rs,i) -> new Version(rs.getLong(1), rs.getLong(2)), kind, id);
            if (!rows.isEmpty()) {
                rev = Math.max(rev, rows.get(0).rev);
                epoch = Math.max(epoch, rows.get(0).policy);
            }
        }
        return new Version(Math.incrementExact(rev), Math.incrementExact(epoch));
    }

    static int budgetMs(Object settings) {
        if (settings == null) return 4000;
        var cfg = JSONObject.from(settings);
        int timeout = cfg.getIntValue("timeoutMs");
        if (timeout <= 0) timeout = cfg.getIntValue("timeoutSeconds") * 1000;
        return Math.min(8000, Math.max(4000, timeout + 2000));
    }

    static boolean needsCheck(Map<String,Object> item) {
        if (Boolean.TRUE.equals(item.get("paused"))) return false;
        if ("exit".equals(item.get("role")) && item.containsKey("domainBase")) return true;
        if (item.get("targets") instanceof List<?> targets) {
            for (Object target : targets) {
                if (target instanceof Map<?,?> spec && "".equals(spec.get("ip"))) return true;
            }
        }
        if (item.get("targetHealth") == null) return false;
        var settings = JSONObject.from(item.get("targetHealth"));
        var echoes = settings.getJSONArray("udpTargets");
        if (echoes != null) for (Object value : echoes) {
            if (value instanceof String address && !address.isBlank() && ChainPlanCompiler.parseTargets(address,0).hasDomain()) return true;
        }
        return false;
    }

    Recipient recipient(Node node, List<Map<String,Object>> items) {
        return new Recipient(node.getId(), DisplayNames.node(node), WebSocketServer.activeNftSessionId(node.getId()),
                WebSocketServer.activeSessionId(node.getId()), node.getNftPolicyEpoch(), items);
    }

    List<NftDomainRuntime.Endpoint> protection(String kind, long id, Node ingress, int port) {
        var result = new LinkedHashSet<>(NftDomainRuntime.endpoints(ingress.getId(), port, ingress.getIp(), ingress.getServerIp()));
        if (id > 0) {
            db.query("""
                SELECT DISTINCT e.node_id,e.port,n.ip,n.server_ip FROM engine_resource e JOIN node n ON n.id=e.node_id
                WHERE e.owner_kind=? AND e.owner_id=? AND e.role IN ('entry','forward') AND e.protocol='tcp'
                  AND e.state IN ('active','prepared','unconfirmed') ORDER BY e.node_id,e.port
                """, (org.springframework.jdbc.core.RowCallbackHandler) rs -> result.addAll(NftDomainRuntime.endpoints(
                    rs.getLong(1), rs.getInt(2), rs.getString(3), rs.getString(4))), kind, id);
        }
        return List.copyOf(result);
    }

    public R forward(Forward f, Forward previous, Tunnel tunnel, UserTunnel grant, Node node, long recovery) {
        if (f.getNftTargetFamily() == null && (f.getTargetHealthConfig()==null || !f.getTargetHealthConfig().contains("udpTargets")))
            return withoutDomainCheck();
        try {
            var inputs = compiler.prepareForward(f,tunnel);
            long id = n(f.getId());
            Version candidate = preview("forward",id,f.getDesiredRev(),f.getConfirmedRev(),f.getPolicyEpoch());
            var items = compiler.compileOrdinaryForwardItems(f,inputs,null,candidate.rev,0,"",30);
            for (var item:items) {
                item.put("ownerId",id);
                item.put("paused",false);
            }
            if (items.stream().noneMatch(DomainDeployment::needsCheck)) return withoutDomainCheck();
            List<?> identity = Arrays.asList(f.getName(), f.getRemoteAddr(), f.getStrategy(), f.getNftTargetFamily(),
                    f.getInPort(), f.getInterfaceName(), f.getTargetHealthConfig(), f.getEffectiveEngine(),
                    previous==null?null:previous.getUpdatedTime(), previous==null?null:previous.getStatus(),
                    previous==null?null:previous.getTunnelId(), grant==null?null:grant.getId(),
                    tunnel.getTcpListenAddr(),tunnel.getUdpListenAddr(),tunnel.getInterfaceName(),tunnel.getType());
            return require(new Snapshot("forward",id,f.getUserId(),tunnel.getId(),recovery,candidate,identity,
                    protection("forward",id,node,f.getInPort()),List.of(recipient(node,items)),budgetMs(inputs.health())));
        } catch (IllegalArgumentException e) {
            return R.err(409,e.getMessage());
        }
    }

    // A new chain uses zero only for this read-only preview. The node binds
    // the reference to the durable id on the first matching Prepare.
    public R chain(ForwardChain f, Map<Long,Node> nodes, ChainPlanCompiler.ChainLayout layout,
                   ChainPlanCompiler.ChainRules rules, long recovery, boolean willFence, String previous) {
        long id=n(f.getId());
        Version v=preview("chain",id,f.getDesiredRev(),f.getConfirmedRev(),n(f.getPolicyEpoch()) + (willFence ? 1 : 0));
        Map<Long,List<Map<String,Object>>> exits=new TreeMap<>();
        for (var ep:layout.endpoints().values()) {
            if (layout.downstream(ep)!=null) continue;
            Node node=nodes.get(ep.getLong("nodeId"));
            var peers=layout.peers().get(ep.getString("suffixKey"));
            for (var draft:rules.endpoint(node,ep,peers,null,null)) {
                if (needsCheck(draft.item()))
                    exits.computeIfAbsent(node.getId(),k->new ArrayList<>()).add(draft.stamp(id,v.rev));
            }
        }
        if (exits.isEmpty()) return withoutDomainCheck();
        List<Recipient> recipients=new ArrayList<>();
        exits.forEach((key,items)->recipients.add(recipient(nodes.get(key),items)));
        Node entry=nodes.get(f.getInNodeId());
        List<?> identity=Arrays.asList(f.getName(), f.getRemoteAddr(), f.getHopsJson(), f.getProtocol(), f.getProbeMode(),
                f.getUdpEchoPort(), f.getProbeIntervalMs(), f.getProbeTimeoutMs(), f.getSwitchThresholdMs(), f.getStrategy(),
                f.getInNodeId(), f.getInPort(), f.getStatus(), f.getSelectedPathIndex(), f.getConfirmedRev(), f.getDesiredRev(),
                f.getPolicyEpoch(), layout.reservedPorts(), rules.bindings(), previous, nodes.values().stream()
                    .sorted(Comparator.comparing(Node::getId)).map(node->Arrays.asList(node.getId(),node.getNftPolicyEpoch(),
                       node.getServerIp(),node.getIp(),WebSocketServer.activeNftSessionId(node.getId()),
                       WebSocketServer.activeSessionId(node.getId()))).toList());
        return require(new Snapshot("chain",id,f.getUserId().intValue(),0,recovery,v,identity,
                protection("chain",id,entry,f.getInPort()),recipients,budgetMs(rules.health())));
    }

    public static boolean rechecking() { return current.get()!=null; }

    // Older callers can omit the engine or inherit a rule's echo configuration.
    // A second pass must still validate the candidate even if a concurrent edit
    // would now send it down the GOST or literal-only path.
    public static R withoutDomainCheck() {
        return rechecking() ? R.err(409, "检查期间规则或转发引擎已变化，请重新提交") : null;
    }


    public static long[] chainProbeIdentity(long chain) {
        var pending = current.get();
        if (pending == null || !"chain".equals(pending.snapshot.kind) ||
                pending.snapshot.owner != 0 && pending.snapshot.owner != chain)
            throw new IllegalStateException("缺少本次转发链部署的解析凭据");
        var version = pending.snapshot.version;
        return new long[]{version.rev, version.policy};
    }

    public static Long restoringChain() {
        Checked check=current.get();
        return check!=null && "chain".equals(check.snapshot.kind) ? check.snapshot.owner : null;
    }

    static boolean currentExits(long owner,long rev,long policy) {
        var check=current.get();
        if (check==null || !"chain".equals(check.snapshot.kind)) return false;
        var p=check.snapshot;
        if ((p.owner!=0 && p.owner!=owner) || !p.version.equals(new Version(rev,policy))) return false;
        for (var r:p.recipients) {
            var a=check.answers.get(r.node);
            if (a==null || a.expires<=System.nanoTime() || !WebSocketServer.supportsNftDomainV1(r.node)
                    || !r.session.equals(WebSocketServer.activeNftSessionId(r.node))
                    || !r.ws.equals(WebSocketServer.activeSessionId(r.node))) return false;
        }
        return true;
    }

    boolean online(Recipient r) {
        return r.session != null && r.ws != null && WebSocketServer.supportsNftDomainV1(r.node)
                && r.session.equals(WebSocketServer.activeNftSessionId(r.node)) && r.ws.equals(WebSocketServer.activeSessionId(r.node));
    }

    R require(Snapshot plan) {
        if (plan.recipients.isEmpty()) return R.err(409,"没有可用的域名解析节点");
        for (Recipient r : plan.recipients) {
            if (!online(r)) return R.err(409,r.label + "会话或域名转发能力已变化，请重新检查");
        }
        long expiry = plan.tunnel == 0 ? leases.chainDeadline(plan.user) : leases.deadline(plan.user,plan.tunnel,Long.MAX_VALUE);
        if (expiry <= System.currentTimeMillis()+NodeClockSync.MIN_SAFE_BUDGET_MS)
            return R.err(409,"账号或授权状态已变化，暂不能部署");
        Checked ready = current.get();
        if (ready == null) return NodePortAllocationAspect.outside(recheck -> checkOutside(plan,recheck));
        if (!ready.snapshot.equals(plan)) return R.err(409,"检查期间规则、授权、端口或节点已变化，请重新提交");
        for (Recipient r:plan.recipients) {
            var reply = ready.answers.get(r.node);
            if (reply == null || reply.expires-System.nanoTime() < TimeUnit.SECONDS.toNanos(3))
                return R.err(409,"节点检查已过期，请重新提交");
        }
        return null;
    }

    private R checkOutside(Snapshot plan, NodePortAllocationAspect.Recheck recheck) throws Throwable {
        if (org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
            return R.err(409, "外层事务尚未结束，暂不能进行域名检查");
        String attempt = UUID.randomUUID().toString();
        long sequence = runtime.nextSequence();
        long until = WebSocketServer.limitRpcDeadline(System.nanoTime()+TimeUnit.MILLISECONDS.toNanos(plan.timeoutMs));
        var completion = new ExecutorCompletionService<Answer>(workers);
        List<Future<Answer>> pending = new ArrayList<>();
        Map<Long, Answer> replies = new HashMap<>();
        try {
            for (Recipient r : plan.recipients)
                pending.add(completion.submit(() -> query(plan,r,attempt,sequence,until)));
            for (int i=0;i<pending.size();i++) {
                Future<Answer> finished = completion.poll(Math.max(0,until-System.nanoTime()), TimeUnit.NANOSECONDS);
                if (finished == null || System.nanoTime()>=until) return R.err(409,"域名解析或目标探活超时，请稍后重试");
                Answer reply = finished.get();
                if (reply.error != null) return R.err(409,reply.error);
                replies.put(reply.node, reply);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return R.err(409,"节点检查已中断，请重试");
        } catch (ExecutionException | RejectedExecutionException failed) {
            return R.err(409,"节点暂时无法完成域名检查，请稍后重试");
        } finally {
            for (var f : pending) if (!f.isDone()) f.cancel(true);
        }
        current.set(new Checked(plan,attempt,replies));
        try { return recheck.run(); }
        finally { current.remove(); }
    }

    JSONObject send(long id, JSONObject request, long deadline) {
        var result = WebSocketServer.withRpcBudget(deadline, () ->
                WebSocketServer.send_msg(id,request,"NftCheckDomainTargets","nftDomainV1"));
        if (result==null||!Objects.equals(result.getCode(),0)||result.getData()==null) return null;
        return JSON.parseObject(JSON.toJSONString(result.getData()));
    }

    private Answer query(Snapshot p, Recipient r, String attempt, long sequence, long until) {
        long started = System.nanoTime();
        long budget = TimeUnit.NANOSECONDS.toMillis(until-started);
        Answer unavailable = new Answer(r.node,null,0,r.label+"域名检查未确认，请检查节点连接");
        if (budget<1 || !online(r)) return unavailable;
        // Complete candidate guard and its acknowledgement travel with the
        // check. It never replaces the currently serving guard on rejection.
        var guard = new NftDomainRuntime.Guard(p.kind,p.owner,attempt,sequence,true,p.endpoints);
        JSONObject request = JSONObject.of("schema",2,"nodeId",r.node,"sessionId",r.session,"attemptId",attempt);
        request.put("owner",Map.of("kind",p.kind,"id",p.owner));
        request.put("loopGuard",guard);
        request.put("revision",p.version.rev);
        request.put("policyEpoch",p.version.policy);
        request.put("recoveryGeneration",p.recovery);
        request.put("items",r.items);
        request.put("budgetMs",budget);
        JSONObject a=send(r.node,request,until);
        if (a==null || a.getLongValue("nodeId")!=r.node || !attempt.equals(a.getString("attemptId"))
                || !r.session.equals(a.getString("sessionId")) || !online(r) || a.getLongValue("guardSeq")!=sequence) return unavailable;
        if (!a.getBooleanValue("success")) {
            String target=Objects.toString(a.getString("targetId"),"");
            if (!target.matches("T[0-9]{1,3}")) target="";
            String why=switch(Objects.toString(a.getString("reason"),"")) {
                case "TIMEOUT","BUDGET_EXHAUSTED" -> "域名查询或探活超时";
                case "FAMILY_MISMATCH","NOT_FOUND","NO_ADDRESS" -> "未解析到所选地址族的可用地址";
                case "HEALTH_FAILED" -> "未通过目标健康检查";
                case "POLICY_REJECTED","ECHO_REJECTED" -> "返回了受限地址或指向转发入口";
                case "STALE_CHECK","NODE_NOT_READY","BUSY" -> "节点状态已变化，请重新检查";
                default -> "暂时无法解析或验证目标";
            };
            String subject = target.isEmpty() ? "" : "目标 " + target + "（IPv" + r.items.get(0).get("family") + "）";
            return new Answer(r.node,null,0,r.label+subject+why);
        }
        String ref=a.getString("resolutionRef");
        long valid=a.getLongValue("remainingMs");
        if (ref==null||ref.isBlank()||ref.length()>256||valid<=0||valid>30000||a.getString("instanceId")==null) return unavailable;
        return new Answer(r.node,ref,started+TimeUnit.MILLISECONDS.toNanos(valid),null);
    }

    static void attach(JSONObject request, long node, String session, String kind, long id, long rev,long epoch) {
        Checked ready=current.get();
        if (ready==null) return;
        Snapshot p=ready.snapshot;
        Answer reply=ready.answers.get(node);
        if (reply!=null && p.kind.equals(kind) && (p.owner==0||p.owner==id) && p.version.equals(new Version(rev,epoch))
                && p.recipients.stream().anyMatch(r -> r.node==node && r.session.equals(session)) && reply.expires>System.nanoTime()) {
            request.put("attemptId",ready.attempt);
            request.put("resolutionRef",reply.ref);
        }
    }
}
