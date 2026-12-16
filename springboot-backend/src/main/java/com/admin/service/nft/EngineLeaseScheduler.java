package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineResource;
import com.admin.entity.Forward;
import com.admin.entity.ForwardChain;
import com.admin.mapper.EngineResourceMapper;
import com.admin.mapper.ForwardChainMapper;
import com.admin.mapper.ForwardMapper;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.*;

@Slf4j
@Component
public class EngineLeaseScheduler {

    public static final int QUOTA_LEASE_SECONDS = 30;
    public static final int CHAIN_LEASE_SECONDS = 120;

    @Autowired(required = false)
    private EngineResourceMapper resourceMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private ForwardChainMapper forwardChainMapper;
    @Autowired private LeaseEligibility eligibility;

    private final java.util.concurrent.ExecutorService workers =
            java.util.concurrent.Executors.newFixedThreadPool(6, r -> {
                Thread thread = new Thread(r, "nft-renewal");
                thread.setDaemon(true);
                return thread;
            });
    private final Set<Long> inFlight = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @javax.annotation.PreDestroy
    public void stop() { ticker.shutdownNow(); workers.shutdownNow(); }

    private final java.util.concurrent.ScheduledExecutorService ticker =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor(task -> {
                Thread t = new Thread(task,"nft-lease-timer");
                t.setDaemon(true);
                return t;
            });

    @javax.annotation.PostConstruct
    public void start() {
        ticker.scheduleWithFixedDelay(() -> {
            try { renewActiveLeases(); }
            catch (RuntimeException failure) { log.warn("Lease scheduling failed",failure); }
        }, 5,5,java.util.concurrent.TimeUnit.SECONDS);
    }

    public void renewActiveLeases() {
        if (resourceMapper == null || forwardMapper == null || forwardChainMapper == null) return;
        long now = System.currentTimeMillis();
        List<EngineResource> resources = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .in("state", "active", "draining").eq("engine", "nftables").eq("meter_blocked",0)
                .lt("lease_until", now + 100_000L).orderByAsc("lease_until"));
        if (resources == null || resources.isEmpty()) return;
        Set<Long> fids = new HashSet<>(), cids = new HashSet<>();
        for (EngineResource r : resources) {
            if ("forward".equals(r.getOwnerKind())) fids.add(r.getOwnerId());
            else if ("chain".equals(r.getOwnerKind())) cids.add(r.getOwnerId());
        }
        Map<Long,Long> forwards = new HashMap<>(), chains = new HashMap<>();
        if (!fids.isEmpty()) for (Forward f : forwardMapper.selectBatchIds(fids)) {
            if (Objects.equals(f.getStatus(), 1) && "nftables".equals(f.getEffectiveEngine()))
                forwards.put(f.getId(), f.getPolicyEpoch());
        }
        if (!cids.isEmpty()) for (ForwardChain fc : forwardChainMapper.selectBatchIds(cids)) {
            if (Objects.equals(fc.getStatus(), 1) && "nftables".equals(fc.getEffectiveEngine()))
                chains.put(fc.getId(), fc.getPolicyEpoch());
        }
        var ordinaryExpiry = eligibility.deadlines(fids,false);
        var chainExpiry = eligibility.deadlines(cids,true);
        Map<Long,List<EngineResource>> pending = new LinkedHashMap<>();
        for (EngineResource r : resources) {
            boolean quota = "forward".equals(r.getOwnerKind());
            Long epoch = (quota ? forwards : chains).get(r.getOwnerId());
            Long expiry = (quota ? ordinaryExpiry : chainExpiry).get(r.getOwnerId());
            if (epoch == null || expiry == null || expiry <= now+1000 || r.getLeaseUntil()==null
                    || (r.getLeaseUntil() <= expiry && r.getLeaseUntil() > now + (quota ? 20_000 : 90_000))) continue;
            // The same owner can have a draining generation and a newer active generation.
            r.setPolicyEpoch(epoch);
            pending.computeIfAbsent(r.getNodeId(), id -> new ArrayList<>()).add(r);
        }
        pending.forEach((node, items) -> {
            if (!inFlight.add(node)) return;
            workers.execute(() -> {
                try {
                    if (!WebSocketServer.online(node) || !WebSocketServer.supportsNftPlanV1(node)) return;
                    for (String kind : List.of("forward", "chain")) {
                        boolean quota = "forward".equals(kind);
                        Set<Long> owners = new HashSet<>();
                        for (var r:items) if(kind.equals(r.getOwnerKind())) owners.add(r.getOwnerId());
                        if (owners.isEmpty()) continue;
                        // Revalidate after a material queue delay. An in-flight renewal
                        // may shorten, but never extend, the original grant deadline.
                        var initial = quota ? ordinaryExpiry : chainExpiry;
                        var deadlines = System.currentTimeMillis()-now>=1000 ? eligibility.deadlines(owners,!quota) : initial;
                        long maximum = System.currentTimeMillis() + (quota ? QUOTA_LEASE_SECONDS : CHAIN_LEASE_SECONDS) * 1000L;
                        Map<Long,List<EngineResource>> batches = new TreeMap<>();
                        for (var r : items) if (kind.equals(r.getOwnerKind())) {
                            long deadline = Math.min(maximum, Math.min(initial.getOrDefault(r.getOwnerId(),0L),
                                    deadlines.getOrDefault(r.getOwnerId(),0L)));
                            if (deadline<=System.currentTimeMillis()+1000L) continue;
                            batches.computeIfAbsent(deadline,k -> new ArrayList<>()).add(r);
                        }
                        batches.forEach((end,group) -> {
                            for (int i=0; i<group.size(); i+=128)
                                {
                                var part=group.subList(i,Math.min(i+128,group.size()));
                                WebSocketServer.withBudget(System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(4), () -> {
                                    sendRenew(node,part,end);
                                    return true;
                                });
                            }
                        });
                    }
                } catch (RuntimeException e) {
                    log.warn("Nft lease renewal failed on node {}", node, e);
                } finally { inFlight.remove(node); }
            });
        });
    }

    private void sendRenew(long nodeId, List<EngineResource> items, long until) {
        String session = WebSocketServer.activeNftSessionId(nodeId);
        int seconds = (int)((until-System.currentTimeMillis()+999)/1000);
        if (session == null || session.isBlank() || until <= System.currentTimeMillis()) return;
        Map<String,Long> epochs = new LinkedHashMap<>();
        Map<String,Boolean> drainOnly = new HashMap<>();
        for (EngineResource item : items) {
            epochs.put(item.getResourceId(), item.getPolicyEpoch());
            drainOnly.put(item.getResourceId(), "draining".equals(item.getState()));
        }
        String op = "lease-" + UUID.randomUUID();
        JSONObject req = JSONObject.of("schema", 2, "operationId", op, "kind", "RenewLease",
                "nodeId", nodeId, "sessionId", session);
        req.put("leaseSeconds", seconds);
        req.put("leaseUntil", until);
        req.put("resourceIds", epochs.keySet());
        req.put("leaseEpochs", epochs);
        req.put("drainOnly", drainOnly);
        var resp = WebSocketServer.send_msg(nodeId, req, "NftRenewLease", "nftPlanV1");
        if (resp == null || resp.isUnconfirmed() || !Integer.valueOf(0).equals(resp.getCode()) || !(resp.getData() instanceof JSONObject jo)
                || !jo.getBooleanValue("success") || !"LEASE_RENEWED".equals(jo.getString("phase"))
                || !op.equals(jo.getString("operationId")) || !session.equals(jo.getString("sessionId"))
                || !session.equals(WebSocketServer.activeNftSessionId(nodeId)) || jo.getLongValue("nodeId") != nodeId) return;
        var results = jo.getJSONArray("resourceResults");
        if (results == null || results.size() != epochs.size()) return;
        Set<String> missing = new HashSet<>(epochs.keySet());
        Map<Long, List<String>> confirmed = new HashMap<>();
        for (int i = 0; i < results.size(); i++) {
            JSONObject st = results.getJSONObject(i);
            if (st == null || !missing.remove(st.getString("resourceId"))) return;
            String rid = st.getString("resourceId");
            long deadline = st.getLongValue("leaseUntil");
            if (st.getBooleanValue("present") && Boolean.FALSE.equals(st.get("fenced")) && !st.getBooleanValue("pendingIntent")
                    && Objects.equals(epochs.get(rid), st.getLong("policyEpoch"))
                    && drainOnly.get(rid) == st.getBooleanValue("draining")
                    && deadline > System.currentTimeMillis() && deadline <= until)
                confirmed.computeIfAbsent(deadline, k -> new ArrayList<>()).add(rid);
        }
        confirmed.forEach((deadline, ids) -> resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                .eq("node_id", nodeId).in("resource_id", ids).in("state", "active", "draining")
                .eq("meter_blocked",0).eq("engine","nftables")
                .and(scope -> {
                    for (String id : ids) scope.or(row -> row.eq("resource_id",id)
                            .eq("state", drainOnly.get(id) ? "draining" : "active")
                            .le("policy_epoch", epochs.get(id)));
                })
                .set("lease_until",deadline).set("updated_at",System.currentTimeMillis())));
    }
}
