package com.admin.service;

import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.GostDto;
import com.admin.common.utils.GostUtil;
import com.admin.entity.*;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import java.util.List;
import java.util.Objects;
import javax.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class QuotaPauseService {
    public static final int PENDING = -2;
    @Resource private ForwardService forwards;
    @Resource private TunnelService tunnels;
    @Resource private UserTunnelService grants;
    @Resource private UserService users;
    @Resource private com.admin.telegram.TelegramReminderPlans reminders;
    @Resource private BillingCycle billingCycle;
    @Resource private ForwardIntentService intents;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineDeploymentService engineDeploymentService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineLeaseScheduler leaseScheduler;
    @Resource private org.springframework.jdbc.core.JdbcTemplate db;
    private final java.util.concurrent.ThreadPoolExecutor workers=new java.util.concurrent.ThreadPoolExecutor(6,6,0,java.util.concurrent.TimeUnit.SECONDS,new java.util.concurrent.ArrayBlockingQueue<>(32),
        r->{Thread t=new Thread(r,"quota-pause"); t.setDaemon(true);return t;});
    private final java.util.concurrent.ConcurrentHashMap<Long,Long> retryAt=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.Set<Long> busyNodes=java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ConcurrentHashMap<Long,String> reasons=new java.util.concurrent.ConcurrentHashMap<>();
    public String pendingReason(long id){return reasons.get(id);}
    private long cursor;
    @javax.annotation.PreDestroy public void stop(){workers.shutdownNow();}

    @org.springframework.transaction.annotation.Transactional
    public void expireUser(long id, long now) {
        intents.lockOwner(id);
        reminders.naturalExpiry(id,false,id,now);
        if (users.update(new UpdateWrapper<User>().eq("id", id).eq("status", 1).le("exp_time", now).set("status", 0))) mark(id, null);
    }

    @org.springframework.transaction.annotation.Transactional
    public void expireGrant(UserTunnel grant, long now) {
        intents.lockOwner(grant.getUserId());
        reminders.naturalExpiry(grant.getUserId(),true,grant.getId(),now);
        if (grants.update(new UpdateWrapper<UserTunnel>().eq("id", grant.getId()).eq("status", 1).le("exp_time", now)
                .set("status", 0))) mark(grant.getUserId(), grant.getTunnelId());
    }

    @org.springframework.transaction.annotation.Transactional
    public boolean saveLimits(long owner, Integer tunnel, long rowId, Number newResetDay, java.util.function.BooleanSupplier save) {
        intents.lockOwner(owner);
        billingCycle.settleLocked(owner, tunnel != null, rowId, java.time.LocalDate.now(), newResetDay);
        var before=reminders.beforeChange(owner,tunnel!=null,rowId);
        if (!save.getAsBoolean()) {
            org.springframework.transaction.interceptor.TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return false;
        }
        reminders.afterLimits(owner,tunnel!=null,rowId,before);
        String query = "SELECT COUNT(*) FROM " + (tunnel == null ? "user WHERE id=?" : "user_tunnel WHERE user_id=? AND tunnel_id=?")
                + " AND (status<>1 OR exp_time<=? OR CAST(in_flow AS DECIMAL(30))+out_flow>=CAST(flow AS DECIMAL(30))*1073741824)";
        long now = System.currentTimeMillis();
        Object[] args = tunnel == null ? new Object[]{owner, now} : new Object[]{owner,tunnel,now};
        if (db.queryForObject(query, Integer.class, args) > 0) mark(owner,tunnel);
        if (leaseScheduler != null) {
            if (org.springframework.transaction.support.TransactionSynchronizationManager.isSynchronizationActive()) {
                org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                        new org.springframework.transaction.support.TransactionSynchronization() {
                            @Override public void afterCommit() { leaseScheduler.limitsChanged(); }
                        });
            } else {
                leaseScheduler.limitsChanged();
            }
        }
        return true;
    }

    public void mark(long userId, Integer tunnelId) {
        if(tunnelId==null) db.update("UPDATE forward SET status=-2 WHERE user_id=? AND status IN (1,-1,-3) ORDER BY id",userId);
        else db.update("UPDATE forward SET status=-2 WHERE user_id=? AND status IN (1,-1,-3) AND (tunnel_id=? OR id IN (SELECT forward_id FROM forward_operation WHERE target_tunnel=?)) ORDER BY id",userId,tunnelId,tunnelId);
    }

    @Scheduled(fixedDelay=1000)
    public void reconcile(){
        List<Long> ids=db.queryForList("SELECT id FROM (SELECT id FROM forward WHERE id>? AND status IN (-2,-3) UNION ALL SELECT op.forward_id FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id WHERE op.forward_id>? AND f.id IS NULL) pending ORDER BY id LIMIT 48",Long.class,cursor,cursor);
        cursor=ids.size()<48?0:ids.get(ids.size()-1);
        for(long id:ids){
            if(retryAt.getOrDefault(id,0L)>System.currentTimeMillis() || !intents.claim(id))continue;
            try{workers.execute(()->{try{reconcileClaimed(id);} catch(RuntimeException e){postpone(id);log.warn("暂停任务 {} {}",id,e.getClass().getSimpleName());}finally{intents.release(id);}});}
            catch(java.util.concurrent.RejectedExecutionException busy){intents.release(id);}
        }
        if(cursor==0)retryAt.entrySet().removeIf(e->{if(e.getValue()>=System.currentTimeMillis()-60000)return false; reasons.remove(e.getKey());return true;});
    }

    public void pausePending(long id){
        if(!intents.claim(id))return;
        try{reconcileClaimed(id);}finally{intents.release(id);}
    }
    private void postpone(long id){retryAt.put(id,System.currentTimeMillis()+10000);}
    private void reconcileClaimed(long id){
        Forward rule=forwards.getById(id);
        if(rule!=null && !List.of(-2,-3).contains(rule.getStatus()))return;
        ForwardIntentService.Operation op=intents.operation(id);
        if (rule != null && Objects.equals(rule.getStatus(), -3) && op != null && op.switchesEngine()) {
            var result = forwards.continueEngineSwitch(id, op.token());
            if (result.getCode() == 0) {
                retryAt.remove(id);
                reasons.remove(id);
            } else {
                reasons.put(id, result.getMsg());
                if (result.getCode() != 202) postpone(id);
            }
            return;
        }
        if (rule != null && Objects.equals(rule.getStatus(), -3) && op != null && "deploy".equals(op.type())
                && engineDeploymentService != null
                && (engineDeploymentService.awaitingConfirmation("forward", id)
                    || (op.engineOpId() != null && engineDeploymentService.isEngineOpProtectedFromPauseCleanup(op.engineOpId())))) {
            postpone(id);
            return;
        }
        java.util.Set<String> issues=new java.util.LinkedHashSet<>();
        Result result;
        if(op!=null){
            // Never infer the engine from the old row. It may already be gone, or
            // the candidate listener may have been created before cancellation.
            if (rule == null) intents.normalizeDetached(id,op);
            result = Result.CONFIRMED;
            if (engineDeploymentService != null) {
                var retired = engineDeploymentService.retireAllForwards(id);
                if (retired.getCode() != 0) {
                    issues.add(retired.getMsg());
                    result = Result.FAILED;
                }
            }
            result = result.merge(clean(id,op,issues));
        }else{
            if(rule==null)return;
            Tunnel tunnel=tunnels.getById(rule.getTunnelId());
            List<UserTunnel> matches=grants.list(new QueryWrapper<UserTunnel>().eq("user_id",rule.getUserId()).eq("tunnel_id",rule.getTunnelId()));
            User owner=users.getById(rule.getUserId());
            if(tunnel==null || owner==null || matches.size()>1 || matches.isEmpty() && !Objects.equals(owner.getRoleId(),0)){
                reasons.put(id,"缺少隧道、所属账号或唯一授权");postpone(id);log.warn("转发 {} 缺少唯一授权或节点元数据，等待同步",id);return;
            }
            if ("nftables".equals(rule.getEffectiveEngine()) && engineDeploymentService != null) {
                com.admin.common.lang.R fenceRes = engineDeploymentService.fenceForward(rule.getId(), tunnel.getInNodeId(),
                        rule.getConfirmedRev() == null ? 0L : rule.getConfirmedRev(),
                        (rule.getPolicyEpoch() == null ? 0L : rule.getPolicyEpoch()) + 1L, false);
                result = fenceRes.getCode() == 0 ? Result.CONFIRMED : Result.FAILED;
                if (result != Result.CONFIRMED) issues.add(fenceRes.getMsg());
            } else {
                ForwardIntentService.End end=intents.end(rule,tunnel,matches.isEmpty()?null:matches.get(0));
                result=stopEnd(end.entry(),end.name(),false,issues);
                if(end.exit()!=null)result=result.merge(stopEnd(end.exit(),end.name(),true,issues));
            }
        }
        if(result==Result.CONFIRMED){
            if(rule==null)intents.forgetDetached(id,op.token());
            else intents.settled(rule,op);
            retryAt.remove(id);reasons.remove(id);
        }else if(result==Result.FAILED){
            reasons.put(id,String.join("；",issues)+"，10 秒后重试");postpone(id);
        }else if(result==Result.LEGACY){
            reasons.put(id,String.join("；",issues)+"，请检查或升级节点");postpone(id);
        }else{
            reasons.remove(id);retryAt.remove(id);
        }
    }
    private enum Result {
        CONFIRMED, BUSY, FAILED, LEGACY;
        Result merge(Result other){return ordinal()>=other.ordinal()?this:other;}
    }
    // Caller owns the rule claim. Individual confirmations survive interruption.
    public boolean cleanForRemoval(long id,ForwardIntentService.Operation op){
        var issues=new java.util.LinkedHashSet<String>();
        Result result=clean(id,op,issues);
        if(!issues.isEmpty())reasons.put(id,String.join("；",issues));
        return result==Result.CONFIRMED;
    }

    private Result clean(long id,ForwardIntentService.Operation op,java.util.Set<String> issues){
        Result total=Result.CONFIRMED;
        for(var resource:intents.resources(op)){
            if((op.remaining() & resource.bit())==0)continue;
            var key=resource.key();
            if(!busyNodes.add(key.node())){total=total.merge(Result.BUSY);continue;}
            try{
                GostDto ack=key.chain()
                    ?com.admin.common.utils.WebSocketServer.send_msg(key.node(),java.util.Map.of("chain",key.name()),"DeleteChains")
                    :com.admin.common.utils.WebSocketServer.send_msg(key.node(),java.util.Map.of("services",List.of(key.name())),"DeleteService");
                if(acknowledged(ack) || ack!=null && Objects.equals(ack.getCode(),404))
                    intents.confirmed(id,op.token(),resource.bit());
                else total=total.merge(unconfirmed(key.node(),ack,issues));
            }finally{busyNodes.remove(key.node());}
        }
        return total;
    }
    private Result unconfirmed(long node,GostDto ack,java.util.Set<String> issues){
        boolean online=com.admin.common.utils.WebSocketServer.online(node);
        boolean legacy=online && !com.admin.common.utils.WebSocketServer.supportsProbe(node,"pauseReceipts");
        String label = DisplayNames.nodeLabel(DisplayNames.nodeNames(db, List.of(node)).get(node));
        issues.add(label + (online?(legacy?" 旧节点无法逐项确认":" 未确认"):" 离线")+"，应答码 "+(ack==null || ack.getCode()==null?"无":ack.getCode()));
        if(!online)return Result.FAILED;
        return com.admin.common.utils.WebSocketServer.supportsProbe(node,"pauseReceipts")?Result.FAILED:Result.LEGACY;
    }
    private Result stopEnd(long id,String name,boolean exit,java.util.Set<String> issues){
        if(!busyNodes.add(id))return Result.BUSY;
        try{
            if(!com.admin.common.utils.WebSocketServer.supportsProbe(id,"pauseReceipts")){
                GostDto ack=exit?GostUtil.PauseRemoteService(id,name):GostUtil.PauseService(id,name);
                return acknowledged(ack)?Result.CONFIRMED:unconfirmed(id,ack,issues);
            }
            List<String> names=exit?List.of(name+"_tls"):List.of(name+"_tcp",name+"_udp");
            GostDto ack=com.admin.common.utils.WebSocketServer.send_msg(id,java.util.Map.of("services",names),"ConfirmPause");
            if(!acknowledged(ack) || !(ack.getData() instanceof java.util.Map<?,?> receipts))return unconfirmed(id,ack,issues);
            return names.stream().allMatch(n->"stopped".equals(receipts.get(n)) || "absent".equals(receipts.get(n)))?Result.CONFIRMED:unconfirmed(id,ack,issues);
        } finally {busyNodes.remove(id);}
    }

    private boolean acknowledged(GostDto response) {
        return response != null && Objects.equals(response.getCode(), 0) && "OK".equals(response.getMsg());
    }
}
