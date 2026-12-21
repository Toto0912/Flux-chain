package com.admin.service;

import com.admin.common.utils.DisplayNames;
import com.admin.common.annotation.SerializeNodePorts;
import com.admin.common.lang.R;
import com.admin.entity.Forward;
import com.admin.entity.Tunnel;
import com.admin.entity.UserTunnel;
import java.util.List;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import com.admin.mapper.ForwardMapper;
import com.admin.common.exception.ForwardValidationException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.ColumnMapRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Persist the endpoints before RPC so a failed deployment can be quiesced after restart. */
@Service
public class ForwardIntentService {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineSwitchService switches;

    private final JdbcTemplate db;
    @javax.annotation.Resource private ForwardMapper forwards;
    // The deployment contract is one panel process. A persisted token fences commits after restart.
    private final Set<Long> active=ConcurrentHashMap.newKeySet();
    public ForwardIntentService(JdbcTemplate db){this.db=db;}
    public boolean claim(long id){return active.add(id);}
    public void release(long id){active.remove(id);}
    public static final String TO_GOST = "switch_gost";
    public static final String OPEN_GOST = "open_gost";
    public static final String RESTORE_GOST = "restore_gost";
    public static final String RESTORE_NFT = "restore_nft";

    public record End(long entry,Long exit,String name) {}
    public record Operation(String token, End previous, End candidate, int remaining, String type, String engineOpId) {
        public boolean switchesEngine() {
            return TO_GOST.equals(type) || OPEN_GOST.equals(type) || RESTORE_GOST.equals(type) || RESTORE_NFT.equals(type);
        }

        public Operation(String token, End previous, End candidate, int remaining, String type) {
            this(token, previous, candidate, remaining, type, null);
        }
    }
    public record PreemptedDelete(Operation operation, long newPolicyEpoch) {}
    public record ResourceKey(long node,String name,boolean chain) {}
    public record CleanupResource(int bit, ResourceKey key) {}
    public List<CleanupResource> resources(Operation op) {
        return resources(op.previous(), op.candidate());
    }

    private List<CleanupResource> resources(End previous, End candidate) {
        var keys = new LinkedHashMap<ResourceKey,Integer>();
        int shift = 0;
        for (End end : List.of(previous, candidate)) {
            keys.putIfAbsent(new ResourceKey(end.entry(),end.name()+"_tcp",false),1 << shift);
            keys.putIfAbsent(new ResourceKey(end.entry(),end.name()+"_udp",false),2 << shift);
            if (end.exit()!=null) {
                keys.putIfAbsent(new ResourceKey(end.entry(),end.name()+"_chains",true),4 << shift);
                keys.putIfAbsent(new ResourceKey(end.exit(),end.name()+"_tls",false),8 << shift);
            }
            shift += 4;
        }
        return keys.entrySet().stream().map(e->new CleanupResource(e.getValue(),e.getKey())).toList();
    }

    private List<Long> remainingNodes(End previous, End candidate, int mask) {
        return resources(previous, candidate).stream().filter(r -> (r.bit() & mask) != 0)
                .map(r -> r.key().node()).distinct().toList();
    }

    private List<Long> offline(List<Long> nodes) {
        return nodes.stream().filter(n -> !com.admin.common.utils.WebSocketServer.online(n)).toList();
    }

    public List<Long> offlineRemaining(long id) {
        Operation op = operation(id);
        return op == null ? List.of() : offline(remainingNodes(op.previous(), op.candidate(), op.remaining()));
    }

    public long detachedCount() {
        return db.queryForObject("""
                SELECT COUNT(*) FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id
                WHERE f.id IS NULL
                """, Long.class);
    }

    public List<Map<String, Object>> detachedAfter(long after) {
        // Read endpoints and mask in one snapshot. Keep the original API fields for older clients.
        record Pending(Map<String, Object> row, List<Long> nodes) {}
        var columns = new ColumnMapRowMapper();
        var ids = new LinkedHashSet<Long>();
        var page = db.query("""
                SELECT op.forward_id AS id, op.rule_name AS ruleName, t.name AS tunnelName, op.remaining,
                       op.old_entry, op.old_exit, op.old_name, op.new_entry, op.new_exit, op.new_name
                FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id
                LEFT JOIN tunnel t ON t.id=op.target_tunnel
                WHERE f.id IS NULL AND op.forward_id>? ORDER BY op.forward_id LIMIT 100
                """, (rs, i) -> {
            End previous = new End(rs.getLong("old_entry"), rs.getObject("old_exit", Long.class), rs.getString("old_name"));
            End candidate = new End(rs.getLong("new_entry"), rs.getObject("new_exit", Long.class), rs.getString("new_name"));
            var nodes = remainingNodes(previous, candidate, rs.getInt("remaining"));
            ids.addAll(nodes);
            return new Pending(columns.mapRow(rs, i), nodes);
        }, after);
        var names = DisplayNames.nodeNames(db, ids);
        for (var pending : page) {
            var labels = new LinkedHashMap<Long, String>();
            for (Long id : pending.nodes()) {
                if (names.containsKey(id)) labels.put(id, names.get(id));
            }
            pending.row().put("nodeNames", labels);
            pending.row().put("pendingNodes", pending.nodes());
            pending.row().put("retirableNodes", offline(pending.nodes()));
        }
        return page.stream().map(Pending::row).toList();
    }

    public String pendingRuleLabel(long id) {
        var names = db.queryForList("""
                SELECT COALESCE(f.name, op.rule_name) FROM forward_operation op
                LEFT JOIN forward f ON f.id=op.forward_id WHERE op.forward_id=?
                """, String.class, id);
        return DisplayNames.rule(names.isEmpty() ? null : names.get(0));
    }
    public boolean ownerExists(long owner){
        return db.queryForObject("SELECT EXISTS(SELECT 1 FROM user WHERE id=?)",Integer.class,owner)!=0;
    }

    private static final String REMAINING_NODE =
        "((old_entry=? AND (remaining & 7)<>0) OR (old_exit=? AND (remaining & 8)<>0) "+
        "OR (new_entry=? AND (remaining & 112)<>0) OR (new_exit=? AND (remaining & 128)<>0))";

    public Long pendingForNode(long node){
        var rows=db.queryForList("SELECT op.forward_id FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id "+
            "WHERE (f.id IS NOT NULL AND ? IN (old_entry,old_exit,new_entry,new_exit)) OR (f.id IS NULL AND "+REMAINING_NODE+") "+
            "ORDER BY op.forward_id LIMIT 1",Long.class,node,node,node,node,node);
        return rows.isEmpty()?null:rows.get(0);
    }
    public boolean blocksDeployment(long node) {
        return db.queryForObject("SELECT EXISTS(SELECT 1 FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id "+
            "WHERE f.id IS NULL AND "+REMAINING_NODE+")",Integer.class,node,node,node,node)!=0;
    }
    // Old installations could leave an operation without its rule. Their default
    // mask includes unused bits for a direct tunnel or identical endpoints.
    public void normalizeDetached(long id,Operation op){
        int valid=0;
        for(CleanupResource resource:resources(op))valid|=resource.bit();
        if ((op.remaining() & ~valid)!=0) {
            db.update("UPDATE forward_operation SET remaining=remaining & ? WHERE forward_id=? AND token=? "+
                "AND NOT EXISTS (SELECT 1 FROM forward WHERE id=?)",valid,id,op.token(),id);
        }
    }
    public void confirmed(long id,String token,int bit){
        db.update("UPDATE forward_operation SET remaining=remaining & (255 ^ ?) WHERE forward_id=? AND token=?",bit,id,token);
    }
    @Transactional
    public boolean confirmRetired(long id,long node){
        if(!claim(id))return false;
        releaseAfterCompletion(id);
        if(!db.queryForList("SELECT id FROM forward WHERE id=? FOR UPDATE",id).isEmpty())return false;
        if(currentToken(id)==null)return false;
        Operation op=operation(id);
        normalizeDetached(id,op);
        int bits=0;
        for(CleanupResource r:resources(op))if(r.key().node()==node)bits |=r.bit();
        if((bits & op.remaining())==0)return false;
        confirmed(id,op.token(),bits);
        forgetDetached(id,op.token());
        return true;
    }
    public void forgetDetached(long id,String token){
        db.update("DELETE FROM forward_operation WHERE forward_id=? AND token=? AND remaining=0 AND NOT EXISTS (SELECT 1 FROM forward WHERE id=?) "+
            "AND NOT EXISTS (SELECT 1 FROM engine_resource WHERE owner_kind='forward' AND owner_id=?)",id,token,id,id);
    }
    private boolean lockRule(Forward rule){
        return !db.queryForList("SELECT id FROM forward WHERE id=? AND user_id=? FOR UPDATE",rule.getId(),rule.getUserId()).isEmpty();
    }
    @Transactional
    public void detachForOwnerDeletion(Forward rule){
        if(!claim(rule.getId()))throw new ForwardValidationException("转发正在变更，请稍后重试");
        releaseAfterCompletion(rule.getId());
        detach(rule,Set.of());
    }
    private void releaseAfterCompletion(long id){
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization(){
            public void afterCompletion(int status){release(id);}
        });
    }
    @Transactional
    public void detach(Forward rule, Set<Long> retired){
        lockOwner(rule.getUserId());
        if (!lockRule(rule)) return;
        Operation op=operation(rule.getId());
        if (op==null) {
            List<End> ends=db.query("SELECT t.in_node_id, IF(t.type=2,t.out_node_id,NULL) AS exit_id, COALESCE(g.id,0) AS grant_id "+
                "FROM tunnel t LEFT JOIN user_tunnel g ON g.tunnel_id=t.id AND g.user_id=? WHERE t.id=?",
                (rs,row)->new End(rs.getLong(1),rs.getObject(2,Long.class),rule.getId()+"_"+rule.getUserId()+"_"+rs.getLong(3)),rule.getUserId(),rule.getTunnelId());
            if (ends.size()!=1)throw new ForwardValidationException("无法确认待清理规则的隧道或授权");
            record(rule,rule.getTunnelId(),ends.get(0),ends.get(0),rule);
            op=operation(rule.getId());
        }
        int mask=0;
        for(CleanupResource r:resources(op)) if(!retired.contains(r.key().node())) mask |= r.bit() & op.remaining();
        // Snapshot the locked row, including when an earlier deployment already owns the intent.
        db.update("""
                UPDATE forward_operation op JOIN forward f ON f.id=op.forward_id
                SET op.remaining=?, op.rule_name=f.name WHERE op.forward_id=? AND op.token=?
                """, mask, rule.getId(), op.token());
        if(forwards.deleteById(rule.getId())!=1)throw new IllegalStateException("forward deletion lost");
        if(mask==0)forgetDetached(rule.getId(),op.token());
    }
    @Transactional
    public String create(Forward rule,Tunnel tunnel,UserTunnel grant) {
        lockOwner(rule.getUserId());
        if(!eligible(rule,tunnel,grant))return null;
        if (!hasCreationCapacity(rule, grant, 1)) return null;
        rule.setStatus(-3);
        if(forwards.insert(rule)!=1)throw new IllegalStateException("forward insert");
        if(!claim(rule.getId()))throw new IllegalStateException("new forward already claimed");
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization(){
            public void afterCompletion(int status){if(status!=STATUS_COMMITTED)release(rule.getId());}
        });
        End next=end(rule,tunnel,grant);
        return record(rule,tunnel.getId().intValue(),next,next,rule);
    }
    public End end(Forward rule,Tunnel tunnel,UserTunnel grant){
        return new End(tunnel.getInNodeId(),Objects.equals(tunnel.getType(),2)?tunnel.getOutNodeId():null,
            rule.getId()+"_"+rule.getUserId()+"_"+(grant==null?0:grant.getId()));
    }
    public void cancelTargetGrant(long owner,long tunnel){
        db.update("UPDATE forward SET status=-2 WHERE user_id=? AND status IN (-3,-1) "+
            "AND id IN (SELECT forward_id FROM forward_operation WHERE target_tunnel=?) ORDER BY id",owner,tunnel);
    }
    public void lockOwner(long owner){db.queryForList("SELECT id FROM user WHERE id=? FOR UPDATE",owner);}
    private boolean eligible(Forward rule,Tunnel dest,UserTunnel grant){
        int n=db.queryForObject("SELECT COUNT(*) FROM user u JOIN tunnel t ON t.id=? LEFT JOIN user_tunnel g ON g.user_id=u.id AND g.tunnel_id=t.id "+
          "WHERE u.id=? AND u.status=1 AND t.status=1 AND ((g.id IS NULL AND u.role_id=0 AND ?=0) OR (g.id=? AND g.status=1 "+
          "AND (u.exp_time IS NULL OR u.exp_time>?) AND (g.exp_time IS NULL OR g.exp_time>?) "+
          "AND CAST(u.in_flow AS DECIMAL(32))+u.out_flow < CAST(u.flow AS DECIMAL(32))*1073741824 "+
          "AND CAST(g.in_flow AS DECIMAL(32))+g.out_flow < CAST(g.flow AS DECIMAL(32))*1073741824))",
          Integer.class,dest.getId(),rule.getUserId(),grant==null?0:grant.getId(),grant==null?0:grant.getId(),System.currentTimeMillis(),System.currentTimeMillis());
        return n == 1 && (rule.getId() == null || Objects.equals(rule.getTunnelId(), dest.getId().intValue())
                || hasTargetSlot(rule, grant));
    }

    @Transactional
    public String begin(Forward rule,Tunnel dest,UserTunnel grant,End oldEnd,Forward candidate){
        lockOwner(rule.getUserId());
        if(!eligible(rule,dest,grant))return null;
        int changed = forwards.beginDeployment(rule);
        if(changed!=1)return null;
        End next=end(rule,dest,grant);
        return record(rule,dest.getId().intValue(),oldEnd,next,candidate);
    }
    // Persist intent before stopping the old listener. The forward row keeps the last
    // committed settings. Only the migration worker may open a new GOST listener.
    @Transactional
    public String beginSwitch(Forward rule, Tunnel dest, UserTunnel grant, End previous, Forward candidate,
                              boolean leavingGost) {
        String token = begin(rule, dest, grant, previous, candidate);
        if (token == null) return null;
        Forward target = leavingGost ? rule : candidate;
        String type = leavingGost ? RESTORE_GOST : TO_GOST;
        if (db.update("UPDATE forward_operation SET operation_type=?,switch_config=? WHERE forward_id=? AND token=?",
                type, com.alibaba.fastjson2.JSON.toJSONString(target), rule.getId(), token) != 1)
            throw new IllegalStateException("无法保存引擎切换配置");
        if (switches != null) switches.begin("forward", rule.getId(), !leavingGost, rule.getDesiredRev());
        return token;
    }

    public Forward switchTarget(long id, Operation op) {
        List<String> rows = db.queryForList("SELECT switch_config FROM forward_operation WHERE forward_id=? AND token=? AND operation_type=?",
                String.class, id, op.token(), op.type());
        return rows.isEmpty() ? null : com.alibaba.fastjson2.JSON.parseObject(rows.get(0), Forward.class);
    }

    @Transactional
    public boolean advanceSwitch(Forward rule, Operation op, String next) {
        lockOwner(rule.getUserId());
        if (!lockRule(rule)) return false;
        return db.update("UPDATE forward_operation o JOIN forward f ON o.forward_id=f.id SET o.operation_type=? " +
                "WHERE f.id=? AND f.status=-3 AND o.token=? AND o.operation_type=?",
                next, rule.getId(), op.token(), op.type()) == 1;
    }

    @Transactional
    public boolean cancelSwitch(Forward rule, Operation op, boolean remove) {
        if (op == null || !op.switchesEngine()) return false;
        if (!advanceSwitch(rule, op, remove ? "remove" : "deploy")) return false;
        if (!remove) forwards.cancelDeployment(rule.getId());
        if (switches != null) switches.cancelForward(rule.getId());
        return true;
    }

    // The port lock covers T1 only. Its caller keeps the per-forward claim
    // through RPC and completion, so unrelated decisions cannot wait on I/O.
    @SerializeNodePorts(boundedWait = true)
    public R prepareAutoRecovery(long id, java.util.function.Supplier<?> prepare) {
        if (!claim(id)) return R.err(409, "BUSY");
        try {
            return R.ok(Objects.requireNonNull(prepare.get()));
        } catch (RuntimeException | Error failed) {
            release(id);
            throw failed;
        }
    }

    @Transactional
    public String beginWithEngineOp(Forward rule, Tunnel dest, UserTunnel grant, End oldEnd, Forward candidate, String engineOpId) {
        lockOwner(rule.getUserId());
        if (!eligible(rule, dest, grant)) return null;
        if (currentToken(rule.getId()) != null) return null;
        long expectedDesired = Objects.requireNonNullElse(rule.getDesiredRev(), 0L);
        long expectedEpoch = Objects.requireNonNullElse(rule.getPolicyEpoch(), 0L);
        int changed = db.update("UPDATE forward SET status=-3 WHERE id=? AND user_id=? AND status=1 AND tunnel_id=? " +
                        "AND effective_engine='nftables' AND desired_rev=? AND policy_epoch=? AND confirmed_rev=?",
                rule.getId(), rule.getUserId(), rule.getTunnelId(), expectedDesired, expectedEpoch, rule.getConfirmedRev());
        if (changed != 1) return null;
        End next = end(rule, dest, grant);
        return record(rule, dest.getId().intValue(), oldEnd, next, candidate, "deploy", engineOpId);
    }
    @Transactional
    public boolean finishAutoRecover(Forward rule, Tunnel dest, UserTunnel grant, String token,
                                     long expectedRev, long expectedEpoch, BooleanSupplier persist) {
        lockOwner(rule.getUserId());
        List<java.util.Map<String, Object>> locked = db.queryForList(
                "SELECT status, desired_rev, policy_epoch FROM forward WHERE id=? AND user_id=? FOR UPDATE",
                rule.getId(), rule.getUserId());
        if (locked.isEmpty()) return false;
        int curStatus = ((Number) locked.get(0).get("status")).intValue();
        long curDesired = locked.get(0).get("desired_rev") == null ? 0L : ((Number) locked.get(0).get("desired_rev")).longValue();
        long curEpoch = locked.get(0).get("policy_epoch") == null ? 0L : ((Number) locked.get(0).get("policy_epoch")).longValue();
        Operation op = operation(rule.getId(), true);
        if (curStatus != -3 || curDesired != expectedRev || curEpoch != expectedEpoch
                || op == null || !Objects.equals(token, op.token()) || !"deploy".equals(op.type())) {
            return false;
        }
        if (!eligible(rule, dest, grant)) {
            db.update("UPDATE forward SET status=-2 WHERE id=? AND status=-3 AND desired_rev=? AND policy_epoch=?",
                    rule.getId(), expectedRev, expectedEpoch);
            return false;
        }
        if (!persist.getAsBoolean()) return false;
        if (db.update("DELETE FROM forward_operation WHERE forward_id=? AND token=?", rule.getId(), token) != 1) {
            throw new IllegalStateException("自动恢复确认期间操作令牌已变化");
        }
        return true;
    }
    @Transactional
    public boolean rollbackFailedAutoRecover(Forward rule, Tunnel dest, UserTunnel grant, String token,
                                             long expectedRev, long expectedEpoch, long previousEpoch,
                                             BooleanSupplier rollbackEngineRows) {
        return rollbackUnappliedDeployment(rule, dest, grant, token, expectedRev, expectedEpoch,
                previousEpoch, false, rollbackEngineRows);
    }

    // The same locked transition is used after a complete absence proof.
    // Never open a listener here. A GOST handoff keeps its original snapshot
    // and goes through the switch worker's authorization and port checks.
    @Transactional
    public boolean rollbackUnappliedDeployment(Forward rule, Tunnel dest, UserTunnel grant, String token,
                                               long expectedRev, long expectedEpoch, long previousEpoch,
                                               boolean restoreGost, BooleanSupplier rollbackEngineRows) {
        lockOwner(rule.getUserId());
        List<java.util.Map<String, Object>> locked = db.queryForList(
                "SELECT status, desired_rev, policy_epoch FROM forward WHERE id=? AND user_id=? FOR UPDATE",
                rule.getId(), rule.getUserId());
        if (locked.isEmpty()) return false;
        int curStatus = ((Number) locked.get(0).get("status")).intValue();
        long curDesired = locked.get(0).get("desired_rev") == null ? 0L : ((Number) locked.get(0).get("desired_rev")).longValue();
        long curEpoch = locked.get(0).get("policy_epoch") == null ? 0L : ((Number) locked.get(0).get("policy_epoch")).longValue();
        Operation op = operation(rule.getId(), true);
        // Never overwrite a concurrent revocation (admin pause/delete/quota bump).
        if (curStatus != -3 || curDesired != expectedRev || curEpoch != expectedEpoch
                || op == null || !Objects.equals(token, op.token()) || !"deploy".equals(op.type())) {
            return false;
        }
        boolean allowed = eligible(rule, dest, grant) && Objects.equals(op.previous(), end(rule, dest, grant));
        Forward saved = restoreGost && allowed ? switchTarget(rule.getId(), op) : null;
        if (restoreGost && allowed && (saved == null || !Objects.equals(saved.getId(), rule.getId())
                || !Objects.equals(saved.getUserId(), rule.getUserId()) || !"gost".equals(saved.getEffectiveEngine())
                || !Objects.equals(saved.getStatus(), 1))) return false;
        if (!rollbackEngineRows.getAsBoolean()) throw new IllegalStateException("候选资源回滚失败");
        if (saved != null) {
            saved.setDesiredRev(expectedRev);
            if (db.update("UPDATE forward_operation SET operation_type=?, switch_config=? WHERE forward_id=? AND token=? AND operation_type='deploy'",
                    RESTORE_GOST, com.alibaba.fastjson2.JSON.toJSONString(saved), rule.getId(), token) != 1)
                throw new IllegalStateException("原引擎恢复任务已变化");
            return true;
        }
        int restoredStatus = allowed ? 1 : -2;
        int updated = db.update("UPDATE forward SET status=?, policy_epoch=? WHERE id=? AND status=-3 AND desired_rev=? AND policy_epoch=?",
                restoredStatus, previousEpoch, rule.getId(), expectedRev, expectedEpoch);
        if (updated != 1 || db.update("DELETE FROM forward_operation WHERE forward_id=? AND token=?", rule.getId(), token) != 1) {
            throw new IllegalStateException("自动恢复回滚期间规则已变化");
        }
        return true;
    }
    @Transactional
    public Long preemptAutoRecoverForPause(long forwardId, long userId, java.util.function.Predicate<String> isAutoRecoverOp) {
        lockOwner(userId);
        List<java.util.Map<String, Object>> locked = db.queryForList(
                "SELECT status, policy_epoch FROM forward WHERE id=? AND user_id=? FOR UPDATE",
                forwardId, userId);
        if (locked.isEmpty()) return null;
        int curStatus = ((Number) locked.get(0).get("status")).intValue();
        if (curStatus != -3) return null;
        Operation op = operation(forwardId, true);
        if (op == null || !"deploy".equals(op.type()) || op.engineOpId() == null || !isAutoRecoverOp.test(op.engineOpId())) {
            return null;
        }
        long curEpoch = locked.get(0).get("policy_epoch") == null ? 0L : ((Number) locked.get(0).get("policy_epoch")).longValue();
        long nextEpoch = curEpoch + 1L;
        int updated = db.update("UPDATE forward SET status=-2, policy_epoch=? WHERE id=? AND status=-3 AND policy_epoch=?",
                nextEpoch, forwardId, curEpoch);
        return updated == 1 ? nextEpoch : null;
    }
    @Transactional
    public PreemptedDelete preemptAutoRecoverForDelete(long forwardId, long userId, java.util.function.Predicate<String> isAutoRecoverOp) {
        lockOwner(userId);
        List<java.util.Map<String, Object>> locked = db.queryForList(
                "SELECT status, policy_epoch FROM forward WHERE id=? AND user_id=? FOR UPDATE",
                forwardId, userId);
        if (locked.isEmpty()) return null;
        int curStatus = ((Number) locked.get(0).get("status")).intValue();
        if (curStatus != -3) return null;
        Operation op = operation(forwardId, true);
        if (op == null || !"deploy".equals(op.type()) || op.engineOpId() == null || !isAutoRecoverOp.test(op.engineOpId())) {
            return null;
        }
        long curEpoch = locked.get(0).get("policy_epoch") == null ? 0L : ((Number) locked.get(0).get("policy_epoch")).longValue();
        long nextEpoch = curEpoch + 1L;
        int updated = db.update("UPDATE forward SET policy_epoch=? WHERE id=? AND status=-3 AND policy_epoch=?",
                nextEpoch, forwardId, curEpoch);
        if (updated != 1) return null;
        if (db.update("UPDATE forward_operation SET operation_type='remove' WHERE forward_id=? AND token=?", forwardId, op.token()) != 1) {
            throw new IllegalStateException("更新删除意图时操作令牌已变化");
        }
        return new PreemptedDelete(operation(forwardId, true), nextEpoch);
    }
    @Transactional
    public String beginRemoval(Forward rule,Tunnel tunnel,UserTunnel grant){
        lockOwner(rule.getUserId());
        if(!lockRule(rule) || currentToken(rule.getId())!=null)return null;
        if(db.update("UPDATE forward SET status=-3 WHERE id=? AND status=? AND status NOT IN(-2,-3)",rule.getId(),rule.getStatus())!=1)return null;
        End endpoint=end(rule,tunnel,grant);
        return record(rule,rule.getTunnelId(),endpoint,endpoint,rule,"remove");
    }
    private String record(Forward rule,int tunnelId,End oldEnd,End next,Forward candidate){
        return record(rule,tunnelId,oldEnd,next,candidate,"deploy",null);
    }
    private String record(Forward rule,int tunnelId,End oldEnd,End next,Forward candidate,String type){
        return record(rule,tunnelId,oldEnd,next,candidate,type,null);
    }
    private String record(Forward rule,int tunnelId,End oldEnd,End next,Forward candidate,String type,String engineOpId){
        String token=UUID.randomUUID().toString();
        if (engineOpId != null) {
            db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_exit,old_name,new_entry,new_exit,new_name,new_targets,new_health,operation_type,engine_op_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
              rule.getId(),token,tunnelId,oldEnd.entry(),oldEnd.exit(),oldEnd.name(),next.entry(),next.exit(),next.name(),candidate.getRemoteAddr(),candidate.getTargetHealthConfig(),type,engineOpId);
        } else {
            db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_exit,old_name,new_entry,new_exit,new_name,new_targets,new_health,operation_type) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
              rule.getId(),token,tunnelId,oldEnd.entry(),oldEnd.exit(),oldEnd.name(),next.entry(),next.exit(),next.name(),candidate.getRemoteAddr(),candidate.getTargetHealthConfig(),type);
        }
        return token;
    }
    // The current tunnel remains reserved until commit. A pending move must
    // also occupy one slot at the destination. Exclude itself on continuation.
    // All admission and completion decisions recheck this under the owner lock.
    public boolean hasTargetSlot(Forward rule, UserTunnel grant) {
        if (grant == null) return true;
        return db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM user_tunnel g WHERE g.id=? AND g.user_id=?
                AND (SELECT COUNT(*) FROM forward f LEFT JOIN forward_operation op ON op.forward_id=f.id
                     WHERE f.user_id=g.user_id AND f.id<>?
                       AND (f.tunnel_id=g.tunnel_id OR op.target_tunnel=g.tunnel_id)) < g.num)
                """, Integer.class, grant.getId(), rule.getUserId(), Objects.requireNonNullElse(rule.getId(), 0L)) == 1;
    }

    private boolean hasCreationCapacity(Forward rule, UserTunnel grant, int additional) {
        if (grant == null) return true;
        return hasTargetSlot(rule, grant) && db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM user u WHERE u.id=?
                  AND (SELECT COUNT(*) FROM forward WHERE user_id=u.id)+? <= u.num)
                """, Integer.class, rule.getUserId(), additional) == 1;
    }

    @Transactional
    public boolean finishCreation(Forward rule,Tunnel dest,UserTunnel grant,String token,BooleanSupplier persist){
        return finish(rule,dest,grant,token,()->{
            if (hasCreationCapacity(rule, grant, 0)) return persist.getAsBoolean();
            forwards.cancelDeployment(rule.getId());
            return false;
        });
    }
    @Transactional
    public boolean canRestore(Forward rule,Tunnel dest,UserTunnel grant,String token) {
        lockOwner(rule.getUserId());
        return lockRule(rule) && Objects.equals(token,currentToken(rule.getId())) && eligible(rule,dest,grant);
    }
    @Transactional
    public boolean finish(Forward rule,Tunnel dest,UserTunnel grant,String token,BooleanSupplier persist){
        lockOwner(rule.getUserId());
        if(!lockRule(rule) || !Objects.equals(token,currentToken(rule.getId())))return false;
        if(!eligible(rule,dest,grant)){
            forwards.cancelDeployment(rule.getId());
            return false;
        }
        if(!persist.getAsBoolean())return false;
        db.update("DELETE FROM forward_operation WHERE forward_id=? AND token=?",rule.getId(),token);
        if (switches != null) switches.finish("forward", rule.getId());
        return true;
    }
    private String currentToken(long id){
        List<String> rows=db.queryForList("SELECT token FROM forward_operation WHERE forward_id=? FOR UPDATE",String.class,id);
        return rows.isEmpty()?null:rows.get(0);
    }
    public Operation operation(long id){
        return operation(id,false);
    }
    private static String readEngineOpId(java.sql.ResultSet rs) {
        try {
            return rs.getString("engine_op_id");
        } catch (java.sql.SQLException ignored) {
            return null;
        }
    }
    private Operation operation(long id,boolean lock){
        List<Operation> rows=db.query("SELECT * FROM forward_operation WHERE forward_id=?"+(lock ? " FOR UPDATE" : ""),(rs,i)->new Operation(rs.getString("token"),
          new End(rs.getLong("old_entry"),rs.getObject("old_exit",Long.class),rs.getString("old_name")),
          new End(rs.getLong("new_entry"),rs.getObject("new_exit",Long.class),rs.getString("new_name")),
          rs.getInt("remaining"),rs.getString("operation_type"),readEngineOpId(rs)),id);
        return rows.isEmpty()?null:rows.get(0);
    }
    @Transactional
    public boolean settled(Forward rule, Operation expected) {
        long id = rule.getId();
        lockOwner(rule.getUserId());
        if (!lockRule(rule)) return false;
        Operation current = operation(id, true);
        if (!Objects.equals(expected == null ? null : expected.token(), current == null ? null : current.token())) {
            return false;
        }
        if (current != null && resources(current).stream().anyMatch(r -> (current.remaining() & r.bit()) != 0)) {
            return false;
        }
        boolean removed = current != null && "remove".equals(current.type())
                && db.update("DELETE FROM forward WHERE id=? AND status=-3", id) == 1;
        if (removed) db.update("DELETE FROM node_port_reservation WHERE owner_kind='forward' AND owner_id=? "+
            "AND phase='ACTIVE' AND resource_ref IS NULL AND reservation_id IN (?,?)",id,"mig-f-in-"+id,"mig-f-out-"+id);
        // Quota cancellation keeps the counters. Historical deployments remain repairable.
        int changed = removed ? 1 : db.update("UPDATE forward SET status=IF(status=-2,0,-1) WHERE id=? AND status IN (-3,-2)", id);
        if (changed == 1 && current != null) {
            db.update("DELETE FROM forward_operation WHERE forward_id=? AND token=?", id, current.token());
            if (!removed && switches != null) switches.cancelForward(id);
        }
        return removed;
    }
}
