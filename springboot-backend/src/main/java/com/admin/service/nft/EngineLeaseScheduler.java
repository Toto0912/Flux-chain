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

    private final java.util.concurrent.ExecutorService workers =
            java.util.concurrent.Executors.newFixedThreadPool(6, r -> {
                Thread thread = new Thread(r, "nft-renewal");
                thread.setDaemon(true);
                return thread;
            });
    private final Set<Long> inFlight = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @javax.annotation.PreDestroy
    public void stop() { workers.shutdownNow(); }

    @Scheduled(fixedDelay = 5_000L)
    public void renewActiveLeases() {
        if (resourceMapper == null || forwardMapper == null || forwardChainMapper == null) return;
        long now = System.currentTimeMillis();
        List<EngineResource> resources = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .in("state", "active", "draining").eq("engine", "nftables")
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
        Map<Long,List<EngineResource>> pending = new LinkedHashMap<>();
        for (EngineResource r : resources) {
            boolean quota = "forward".equals(r.getOwnerKind());
            Long epoch = (quota ? forwards : chains).get(r.getOwnerId());
            if (epoch == null || r.getLeaseUntil() == null || r.getLeaseUntil() > now + (quota ? 20_000 : 90_000)) continue;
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
                        List<EngineResource> same = items.stream().filter(r -> kind.equals(r.getOwnerKind())).toList();
                        for (int i = 0; i < same.size(); i += 128)
                            sendRenew(node, same.subList(i, Math.min(i + 128, same.size())),
                                    "forward".equals(kind) ? QUOTA_LEASE_SECONDS : CHAIN_LEASE_SECONDS, now);
                    }
                } catch (RuntimeException e) {
                    log.warn("Nft lease renewal failed on node {}", node, e);
                } finally { inFlight.remove(node); }
            });
        });
    }

    private void sendRenew(long nodeId, List<EngineResource> items, int seconds, long issuedAt) {
        String session = WebSocketServer.activeNftSessionId(nodeId);
        long until = issuedAt + seconds * 1000L;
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
                .lt("lease_until", deadline).set("lease_until", deadline)));
    }
}
