package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.common.utils.ForwardChainTargets;
import com.admin.common.utils.WebSocketServer;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;

/** A read of the confirmed deployment, never an instruction to resolve a host. */
@Service
public class NftTargetStatus {
    private final JdbcTemplate db;
    private final LeaseEligibility leases;
    private final ExecutorService readers = new ThreadPoolExecutor(0, 12, 30, TimeUnit.SECONDS,
            new SynchronousQueue<>(), Thread.ofPlatform().daemon().name("nft-status-",0).factory());

    public NftTargetStatus(JdbcTemplate db, LeaseEligibility leases) {
        this.db = db;
        this.leases = leases;
    }

    @PreDestroy public void close() { readers.shutdownNow(); }

    private record Rule(long revision, long policy, int owner, boolean active, String addresses) {}
    private record Exit(long node, String name, int family, String ws, String session) {}

    private Rule rule(boolean chain, long id, int user, int role) {
        if (chain && role!=0) return null;
        // A definitively rejected edit advances the desired revision only.
        // Keep showing the previous confirmed generation, still checked below
        // against the active resource, policy epoch, session and target labels.
        // expected_rev is local to the attempted destination. On a move
        // to a fresh node it is zero even when the source is still active.
        var found = db.query("""
                SELECT f.confirmed_rev,f.policy_epoch,f.user_id,
                       (f.status=1 AND f.effective_engine='nftables' AND (
                           f.confirmed_rev=f.desired_rev OR
                           (? AND f.desired_rev>f.confirmed_rev AND EXISTS(
                               SELECT 1 FROM engine_operation o WHERE o.owner_kind='forward' AND o.owner_id=f.id
                               AND o.rev=f.desired_rev AND (o.expected_rev=f.confirmed_rev OR o.expected_rev=0)
                               AND o.operation_kind='update'
                               AND o.phase='FAILED' AND o.failure_category='DEFINITE_NOT_APPLIED'
                           ))
                       )),f.remote_addr
                FROM %s f JOIN user u ON u.id=? AND u.status=1 AND u.role_id=? AND u.exp_time>?
                WHERE f.id=? AND (u.role_id=0 OR u.id=f.user_id)
                """.formatted(chain ? "forward_chain" : "forward"),
                (rs,i) -> new Rule(rs.getLong(1),rs.getLong(2),rs.getInt(3),rs.getBoolean(4),rs.getString(5)),
                !chain,user,role,System.currentTimeMillis(),id);
        if (found.size()!=1) return null;
        var rule=found.get(0);
        if (role!=0 && leases.deadlines(Set.of(id),false).getOrDefault(id,0L)<=System.currentTimeMillis()) return null;
        return rule;
    }

    private List<Exit> exits(String kind, long id, Rule rule) {
        return db.query("""
                SELECT DISTINCT e.node_id,n.name,e.family
                FROM engine_resource e JOIN node n ON n.id=e.node_id
                WHERE e.owner_kind=? AND e.owner_id=? AND e.generation=? AND e.policy_epoch=?
                  AND e.role IN ('exit','forward') AND e.engine='nftables' AND e.state='active'
                ORDER BY e.node_id
                """, (rs,i) -> {
                    long node = rs.getLong(1);
                    return new Exit(node,rs.getString(2),rs.getInt(3),
                            WebSocketServer.activeSessionId(node),WebSocketServer.activeNftSessionId(node));
                },kind,id,rule.revision,rule.policy);
    }

    public R read(String kind, long id, Integer user, Integer role) {
        boolean chain = "chain".equals(kind);
        if (id<1 || role==null || user==null || !chain && !"forward".equals(kind)) return R.err(403,"无法核实所属规则");
        Rule rule=rule(chain,id,user,role);
        if (rule==null) return R.err(403,"无法核实所属规则");
        if (!rule.active || rule.revision<=0 || rule.addresses==null) return R.err("暂无生效的域名部署");
        var exits=exits(kind,id,rule);
        if (exits.isEmpty()) return R.err("状态待核实");
        List<String> labels=Arrays.stream(rule.addresses.split(",")).map(String::strip).filter(s->!s.isEmpty()).toList();
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(4);
        var work=new ArrayList<Future<List<JSONObject>>>();
        for (var exit:exits) {
            try {
                work.add(readers.submit(() -> WebSocketServer.withRpcBudget(deadline,
                        () -> query(kind,id,rule,exit,labels,role==0))));
            } catch (RejectedExecutionException busy) {
                work.add(CompletableFuture.completedFuture(List.of()));
            }
        }
        var results=new ArrayList<JSONObject>();
        for (int i=0;i<work.size();i++) {
            var future=work.get(i);
            List<JSONObject> values;
            try {
                values=future.get(Math.max(0,deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                return R.err("状态待核实");
            } catch (TimeoutException | ExecutionException unavailable) {
                future.cancel(true);
                values=List.of();
            }
            JSONObject part=JSONObject.of("pending",values.isEmpty(),"targets",values);
            if (role==0) part.put("nodeName",exits.get(i).name);
            results.add(part);
        }
        if (!rule.equals(rule(chain,id,user,role)) || !exits.equals(exits(kind,id,rule))) return R.err("部署已变化，状态待核实");
        return R.ok(Map.of("nodes",results));
    }

    private List<JSONObject> query(String kind,long id,Rule rule,Exit e,List<String> labels,boolean admin) {
        if (e.session==null || e.ws==null || !WebSocketServer.supportsNftDomainV1(e.node)) return List.of();
        var q=JSONObject.of("schema",2,"nodeId",e.node,"sessionId",e.session,"revision",rule.revision);
        q.put("policyEpoch",rule.policy);
        q.put("owner", Map.of("kind",kind,"id",id));
        var response=WebSocketServer.send_msg(e.node,q,"NftDomainStatus","nftDomainV1");
        if (response==null || !e.ws.equals(response.getSessionId()) || !Integer.valueOf(0).equals(response.getCode())
                || !(response.getData() instanceof JSONObject data) || data.getIntValue("schema")!=2
                || !e.session.equals(data.getString("sessionId")) || data.getLongValue("nodeId")!=e.node
                || rule.revision!=data.getLongValue("revision") || rule.policy!=data.getLongValue("policyEpoch")
                || data.getJSONObject("owner")==null || !kind.equals(data.getJSONObject("owner").getString("kind"))
                || id!=data.getJSONObject("owner").getLongValue("id")) return List.of();
        return approvedRows(data,labels,e.family,admin);
    }

    // Build a new response from the owner's configuration and an allow-list.
    // Never pass arbitrary node strings, internal identifiers or RPC receipts through.
    static List<JSONObject> approvedRows(JSONObject data,List<String> labels,int family,boolean admin) {
        var rows=data.getJSONArray("targets");
        if (rows==null || rows.size()!=2*labels.size()) return List.of();
        List<JSONObject> accepted=new ArrayList<>();
        Set<String> seen=new HashSet<>();
        for (int i=0;i<rows.size();i++) {
            var raw=rows.getJSONObject(i);
            String id=raw.getString("targetId"),transport=raw.getString("transport");
            if (id==null || !id.matches("T[1-9][0-9]{0,2}") || !("tcp".equals(transport)||"udp".equals(transport))
                    || family!=raw.getIntValue("family") || !seen.add(id+transport)) return List.of();
            int index=Integer.parseInt(id.substring(1))-1;
            if (index>=labels.size()) return List.of();
            String configured=labels.get(index);
            String endpoint=ForwardChainTargets.formatAddress(raw.getString("host"),raw.getInteger("port"));
            if (!ForwardChainTargets.endpointKey(configured).equals(ForwardChainTargets.endpointKey(endpoint))) return List.of();
            var row=JSONObject.of("target",configured,"transport",transport,"family",family);
            boolean pending=raw.getBooleanValue("pending") || !raw.getBooleanValue("guarded");
            row.put("guarded",raw.getBooleanValue("guarded"));
            row.put("pending",pending);
            if (!pending) {
                for (String key:List.of("attemptAt","successAt","changedAt","addressVersion"))
                    if (raw.getLongValue(key)>0) row.put(key,raw.getLongValue(key));
                row.put("cached",raw.getBooleanValue("cached"));
                row.put("candidate",raw.getBooleanValue("candidate"));
                String reason=raw.getString("reason");
                if (reason!=null && Set.of("POLICY_REJECTED","FAMILY_MISMATCH","ECHO_REJECTED","HEALTH_FAILED",
                        "PUBLISH_FAILED","BUDGET_EXHAUSTED","TIMEOUT","NOT_FOUND","LOOKUP_FAILED","NO_ADDRESS").contains(reason))
                    row.put("reason",reason);
                if (admin) {
                    String ip=raw.getString("ip");
                    if (ip!=null && ChainPlanCompiler.literalFamily(ip)==family) row.put("ip",ip);
                    row.put("member",raw.getBooleanValue("member"));
                }
            }
            accepted.add(row);
        }
        return accepted;
    }
}
