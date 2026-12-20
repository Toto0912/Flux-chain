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

    public static final int QUOTA_LEASE_SECONDS = 90;
    public static final int LEGACY_QUOTA_LEASE_SECONDS = 30;
    public static final int CHAIN_LEASE_SECONDS = 120;
    public static final long V2_QUOTA_RENEW_THRESHOLD_MS = 65_000L;
    public static final long LEGACY_QUOTA_RENEW_THRESHOLD_MS = 24_000L;
    public static final long CHAIN_RENEW_THRESHOLD_MS = 90_000L;
    public static final long RENEW_RPC_BUDGET_SECONDS = 6L;

    @Autowired(required = false)
    private EngineResourceMapper resourceMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private ForwardChainMapper forwardChainMapper;
    @Autowired private LeaseEligibility eligibility;

    @Autowired(required = false)
    private NodeNftCapabilityRegistry capabilityRegistry;

    @Autowired(required = false)
    private LeaseDiagnosticRegistry diagnostics;

    @Autowired(required = false)
    private NftSchemaHealth schemaHealth;

    @Autowired(required = false)
    private NodeClockSync clockSync;

    @Autowired(required = false)
    private EngineLeaseRecoveryService recoveryService;
    @Autowired(required = false) private ChainLeaseRecoveryService chainRecovery;

    private volatile NodeClockSync fallbackClockSync;

    private NodeClockSync resolveClockSync() {
        if (clockSync != null) return clockSync;
        if (fallbackClockSync == null) {
            fallbackClockSync = new NodeClockSync();
        }
        return fallbackClockSync;
    }

    private static final long WARN_INTERVAL_MS = 30_000L;
    private static final int MAX_WARN_KEYS = 4096;
    private final java.util.concurrent.ConcurrentHashMap<String, Long> lastWarnAt = new java.util.concurrent.ConcurrentHashMap<>();

    private boolean shouldWarn(String key, long now) {
        Long prev = lastWarnAt.get(key);
        if (prev != null && now - prev < WARN_INTERVAL_MS) return false;
        lastWarnAt.put(key, now);
        if (lastWarnAt.size() > MAX_WARN_KEYS) {
            lastWarnAt.entrySet().removeIf(e -> now - e.getValue() > WARN_INTERVAL_MS * 10L);
        }
        return true;
    }

    private void warnRateLimited(String key, String message, Object... args) {
        if (shouldWarn(key, System.currentTimeMillis())) {
            log.warn(message, args);
        }
    }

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

    private static final long SCAN_INTERVAL_MS = 5_000L;
    private java.util.concurrent.ScheduledFuture<?> deadlineCheck;

    // One extra scan for the earliest short grant that could expire between ticks.
    // Always re-read eligibility at that time: the user may have extended it again.
    private synchronized void checkBeforeExpiry(long until) {
        long delay = Math.max(0L, until - System.currentTimeMillis() - NodeClockSync.MIN_SAFE_BUDGET_MS);
        if (ticker.isShutdown() || delay > SCAN_INTERVAL_MS) return;
        var unit = java.util.concurrent.TimeUnit.MILLISECONDS;
        if (deadlineCheck != null && !deadlineCheck.isDone()) {
            if (deadlineCheck.getDelay(unit) <= delay) return;
            deadlineCheck.cancel(false);
        }
        try { deadlineCheck = ticker.schedule(this::limitsChanged, delay, unit); }
        catch (java.util.concurrent.RejectedExecutionException stopped) {
            if (!ticker.isShutdown()) throw stopped;
        }
    }

    @javax.annotation.PostConstruct
    public void start() {
        ticker.scheduleWithFixedDelay(() -> {
            try { renewActiveLeases(); }
            catch (RuntimeException failure) { log.warn("Lease scheduling failed",failure); }
        }, SCAN_INTERVAL_MS, SCAN_INTERVAL_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    private final java.util.concurrent.atomic.AtomicLong limitChanges = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicBoolean refreshQueued = new java.util.concurrent.atomic.AtomicBoolean();

    // Calls are made after the authorization transaction commits. A worker that
    // was already sending the previous limits requests one more scan on exit.
    public void limitsChanged() {
        limitChanges.incrementAndGet();
        queueRefresh();
    }

    private void queueRefresh() {
        if (ticker.isShutdown() || !refreshQueued.compareAndSet(false, true)) return;
        try {
            ticker.execute(() -> {
                refreshQueued.set(false);
                try { renewActiveLeases(); }
                catch (RuntimeException e) { log.warn("Lease refresh after authorization change failed", e); }
            });
        } catch (java.util.concurrent.RejectedExecutionException stopped) {
            refreshQueued.set(false);
        }
    }

    // A lost receipt can leave the kernel ahead of lease_until. This is only an
    // upper bound for revocation, never proof of a live lease or an input to recovery.
    private record GrantKey(Long node, String resource, Long generation) {
        GrantKey(EngineResource r) { this(r.getNodeId(), r.getResourceId(), r.getGeneration()); }
    }
    private final Map<GrantKey, Long> unconfirmedUntil = new java.util.concurrent.ConcurrentHashMap<>();

    private boolean needsCut(EngineResource r, long deadline, long now) {
        long saved = Objects.requireNonNullElse(r.getLeaseUntil(), 0L);
        long possible = Math.max(saved, unconfirmedUntil.getOrDefault(new GrantKey(r), 0L));
        // Also protect a restarted panel that has lost the in-memory upper bound.
        return possible > 0 && (possible > deadline || deadline <= now + NodeClockSync.MIN_SAFE_BUDGET_MS);
    }

    public void renewActiveLeases() {
        long change = limitChanges.get();
        if (resourceMapper == null || forwardMapper == null || forwardChainMapper == null) return;
        long now = System.currentTimeMillis();
        unconfirmedUntil.values().removeIf(end -> end <= now);
        List<EngineResource> resources = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .in("state", "active", "draining").eq("engine", "nftables").eq("meter_blocked",0)
                .orderByAsc("lease_until"));
        if (resources == null || resources.isEmpty()) return;
        Set<Long> fids = new HashSet<>(), cids = new HashSet<>();
        for (EngineResource r : resources) {
            if ("forward".equals(r.getOwnerKind())) fids.add(r.getOwnerId());
            else if ("chain".equals(r.getOwnerKind())) cids.add(r.getOwnerId());
        }
        boolean forwardSchemaOk = schemaHealth == null || schemaHealth.isForwardHealthy();
        boolean chainSchemaOk = schemaHealth == null || schemaHealth.isChainHealthy();
        if (!forwardSchemaOk && !fids.isEmpty()) {
            warnRateLimited("schema:forward", "跳过普通 nftables 转发续约：{}", schemaHealth.blockingReasonForForward());
        }
        if (!chainSchemaOk && !cids.isEmpty()) {
            warnRateLimited("schema:chain", "跳过全链路 nftables 转发链续约：{}", schemaHealth.blockingReasonForChain());
        }
        Map<Long,Long> forwards = new HashMap<>(), chains = new HashMap<>();
        if (forwardSchemaOk && !fids.isEmpty()) for (Forward f : forwardMapper.selectBatchIds(fids)) {
            if (Objects.equals(f.getStatus(), 1) && "nftables".equals(f.getEffectiveEngine()))
                forwards.put(f.getId(), f.getPolicyEpoch());
        }
        if (chainSchemaOk && !cids.isEmpty()) for (ForwardChain fc : forwardChainMapper.selectBatchIds(cids)) {
            if (Objects.equals(fc.getStatus(), 1) && "nftables".equals(fc.getEffectiveEngine()))
                chains.put(fc.getId(), fc.getPolicyEpoch());
        }
        var ordinaryExpiry = forwardSchemaOk ? eligibility.deadlines(fids,false) : Map.<Long,Long>of();
        var chainExpiry = chainSchemaOk ? eligibility.deadlines(cids,true) : Map.<Long,Long>of();
        Map<Long,List<EngineResource>> pending = new LinkedHashMap<>();
        for (EngineResource r : resources) {
            boolean quota = "forward".equals(r.getOwnerKind());
            if (quota ? !forwardSchemaOk : !chainSchemaOk) continue;
            Long epoch = (quota ? forwards : chains).get(r.getOwnerId());
            Long expiry = (quota ? ordinaryExpiry : chainExpiry).get(r.getOwnerId());
            if (epoch == null) continue;
            boolean v2 = r.getNodeId() != null && WebSocketServer.supportsNftLeaseV2(r.getNodeId());
            long renewThresholdMs = quota
                    ? (v2 ? V2_QUOTA_RENEW_THRESHOLD_MS : LEGACY_QUOTA_RENEW_THRESHOLD_MS)
                    : CHAIN_RENEW_THRESHOLD_MS;
            long minLeadMs = v2 ? NodeClockSync.MIN_SAFE_BUDGET_MS : 1000L;
            if (expiry == null) expiry = 0L;
            if (expiry <= now + minLeadMs && !(v2 && needsCut(r, expiry, now))) {
                if (r.getLeaseUntil() != null && r.getLeaseUntil() <= now + renewThresholdMs) {
                    warnRateLimited("ineligible:" + r.getOwnerKind() + ":" + r.getOwnerId(),
                            "跳过 {} #{} 续约：当前不满足准入条件（账号/授权到期、超流、限速或隧道异常）",
                            r.getOwnerKind(), r.getOwnerId());
                }
                continue;
            }
            if (r.getLeaseUntil() == null || (r.getLeaseUntil() > now + renewThresholdMs
                    && (v2 ? !needsCut(r, expiry, now) : r.getLeaseUntil() <= expiry))) continue;
            // The same owner can have a draining generation and a newer active generation.
            r.setPolicyEpoch(epoch);
            pending.computeIfAbsent(r.getNodeId(), id -> new ArrayList<>()).add(r);
        }
        pending.forEach((node, items) -> {
            if (!inFlight.add(node)) return;
            workers.execute(() -> {
                try {
                    if (!WebSocketServer.online(node) || !WebSocketServer.supportsNftPlanV1(node)) return;
                    boolean v2 = WebSocketServer.supportsNftLeaseV2(node);
                    for (String kind : List.of("forward", "chain")) {
                        boolean quota = "forward".equals(kind);
                        int capSec = quota ? (v2 ? QUOTA_LEASE_SECONDS : LEGACY_QUOTA_LEASE_SECONDS) : CHAIN_LEASE_SECONDS;
                        long minLeadMs = v2 ? NodeClockSync.MIN_SAFE_BUDGET_MS : 1000L;
                        Set<Long> owners = new HashSet<>();
                        for (var r:items) if(kind.equals(r.getOwnerKind())) owners.add(r.getOwnerId());
                        if (owners.isEmpty()) continue;
                        // Revalidate after a material queue delay. An in-flight renewal
                        // may shorten, but never extend, the original grant deadline.
                        var initial = quota ? ordinaryExpiry : chainExpiry;
                        var deadlines = System.currentTimeMillis()-now>=1000 ? eligibility.deadlines(owners,!quota) : initial;
                        long maximum = System.currentTimeMillis() + capSec * 1000L;
                        Map<Long,List<EngineResource>> batches = new TreeMap<>();
                        for (var r : items) if (kind.equals(r.getOwnerKind())) {
                            long deadline = Math.min(maximum, Math.min(initial.getOrDefault(r.getOwnerId(),0L),
                                    deadlines.getOrDefault(r.getOwnerId(),0L)));
                            long sendingAt = System.currentTimeMillis();
                            if (deadline <= sendingAt + minLeadMs && !(v2 && needsCut(r, deadline, sendingAt))) continue;
                            batches.computeIfAbsent(deadline,k -> new ArrayList<>()).add(r);
                        }
                        batches.forEach((end, group) -> {
                            for (int i = 0; i < group.size(); i += 128) {
                                var part = group.subList(i, Math.min(i + 128, group.size()));
                                try {
                                    WebSocketServer.withBudget(System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(RENEW_RPC_BUDGET_SECONDS), () -> {
                                        sendRenew(node, part, end, capSec, v2);
                                        return true;
                                    });
                                } catch (RuntimeException ex) {
                                    log.warn("Lease renewal batch failed node={} kind={} offset={}", node, kind, i, ex);
                                }
                            }
                        });
                    }
                } catch (RuntimeException e) {
                    log.warn("Nft lease renewal failed on node {}", node, e);
                } finally {
                    inFlight.remove(node);
                    if (change != limitChanges.get()) queueRefresh();
                }
            });
        });
    }

    private void sendRenew(long nodeId, List<EngineResource> items, long until) {
        boolean v2 = WebSocketServer.supportsNftLeaseV2(nodeId);
        boolean quota = items != null && !items.isEmpty() && "forward".equals(items.get(0).getOwnerKind());
        int capSec = quota ? (v2 ? QUOTA_LEASE_SECONDS : LEGACY_QUOTA_LEASE_SECONDS) : CHAIN_LEASE_SECONDS;
        sendRenew(nodeId, items, until, capSec, v2);
    }

    private void sendRenew(long nodeId, List<EngineResource> items, long until, int maxLeaseSec, boolean v2) {
        Set<GrantKey> unanswered = new HashSet<>();
        try {
            sendRenewBatch(nodeId, items, until, maxLeaseSec, v2, unanswered);
        } finally {
            // One worker per node. Preserve earlier unknown grants across explicit rejections.
            unanswered.forEach(key -> unconfirmedUntil.merge(key, until, Math::max));
        }
    }

    private void confirmedGrant(EngineResource row, Set<GrantKey> unanswered) {
        GrantKey key = new GrantKey(row);
        unanswered.remove(key);
        unconfirmedUntil.remove(key);
    }

    private void sendRenewBatch(long nodeId, List<EngineResource> items, long until, int maxLeaseSec,
                                boolean v2, Set<GrantKey> unanswered) {
        String wsSession = WebSocketServer.activeSessionId(nodeId);
        String session = WebSocketServer.activeNftSessionId(nodeId);
        if (session == null || session.isBlank() || wsSession == null) return;
        String expectedInstance = NodeClockSync.liveInstance(capabilityRegistry, nodeId, wsSession, session);
        long selectedAt = System.currentTimeMillis();
        Set<String> cuts = new HashSet<>();
        if (v2) for (EngineResource item : items) {
            if (!needsCut(item, until, selectedAt)) continue;
            cuts.add(item.getResourceId());
            if (diagnostics != null) {
                diagnostics.recordFailure(item.getOwnerKind(), item.getOwnerId(), nodeId, expectedInstance,
                        Objects.requireNonNullElse(item.getGeneration(), 0L), item.getProtocol(), item.getResourceId(),
                        "CUT_UNCONFIRMED", null, null, 0, 0L, selectedAt);
            }
        }
        if (v2 && expectedInstance == null) {
            warnRateLimited("renew-cap:" + nodeId, "节点 {} 当前会话实例待核实，暂停 V2 租约下发", nodeId);
            return;
        }

        Map<String,Long> epochs = new LinkedHashMap<>();
        Map<String,Boolean> drainOnly = new HashMap<>();
        Map<String,EngineResource> itemByRid = new HashMap<>(items.size());
        for (EngineResource item : items) {
            epochs.put(item.getResourceId(), item.getPolicyEpoch());
            drainOnly.put(item.getResourceId(), "draining".equals(item.getState()));
            itemByRid.put(item.getResourceId(), item);
        }

        NodeClockSync sync = v2 ? resolveClockSync() : null;
        com.admin.common.dto.GostDto resp = null;
        JSONObject jo = null;
        String op = null;
        long pw0 = System.currentTimeMillis();
        long pm0 = 0L, pm1 = 0L, pw1 = pw0, genBefore = 0L;

        boolean cutting = !cuts.isEmpty();
        boolean expireOnly = false;
        int maxAttempts = v2 ? 2 : 1;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            pw0 = v2 ? sync.panelWallNowMs() : System.currentTimeMillis();
            if (!cutting && until <= pw0) return;
            int seconds = Math.min(maxLeaseSec, (int) ((until - pw0 + 999L) / 1000L));
            if (!cutting && seconds < 1) return;

            op = "lease-" + UUID.randomUUID();
            JSONObject req = JSONObject.of("schema", 2, "operationId", op, "kind", "RenewLease",
                    "nodeId", nodeId, "sessionId", session);
            req.put("leaseSeconds", seconds);
            req.put("leaseUntil", until);
            req.put("resourceIds", epochs.keySet());
            req.put("leaseEpochs", epochs);
            req.put("drainOnly", drainOnly);

            if (v2) {
                // Do not spend the last safe window waiting for a clock reply.
                long clockBudget = until - pw0 - NodeClockSync.MIN_SAFE_BUDGET_MS;
                boolean retry = attempt > 0;
                NodeClockSync.Translation tx = clockBudget <= 0 ? null : WebSocketServer.withRpcBudget(
                        System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(clockBudget),
                        () -> sync.translateDeadline(nodeId, wsSession, session, until, retry, expectedInstance));
                if (tx == null && items.stream().anyMatch(item -> !cuts.contains(item.getResourceId())
                        && item.getLeaseUntil() != null && item.getLeaseUntil() > 0)) {
                    checkBeforeExpiry(until);
                }
                if (tx == null && !cutting) {
                    warnRateLimited("renew-clocksync:" + nodeId,
                            "节点 {} V2 时钟同步或安全剩余预算不足，跳过本批续约（拒绝静默降级 V1）", nodeId);
                    return;
                }
                req.put("leaseVersion", 2);
                expireOnly = tx == null;
                if (expireOnly) {
                    // This control can only revoke. There is deliberately no
                    // positive deadline for an older node to interpret as a grant.
                    // The same authorization deadline may also be extending shorter leases.
                    // A failed clock sample must never revoke those siblings.
                    epochs.keySet().retainAll(cuts);
                    drainOnly.keySet().retainAll(cuts);
                    req.put("expireOnly", true);
                    req.put("leaseSeconds", 0);
                    req.put("leaseUntil", 0L);
                } else {
                    req.put("nodeMonoDeadlineMs", tx.nodeMonoDeadlineMs());
                    req.put("clockEpoch", tx.clockEpoch());
                }
                genBefore = sync.panelClockGeneration();
                pm0 = sync.panelMonoNowMs();
                pw0 = sync.panelWallNowMs();
            }

            if (v2 && !expectedInstance.equals(NodeClockSync.liveInstance(capabilityRegistry, nodeId, wsSession, session))) return;
            if (v2 && !expireOnly) {
                for (EngineResource item : items) {
                    if (item.getLeaseUntil() != null && until > item.getLeaseUntil()) {
                        unanswered.add(new GrantKey(item));
                    }
                }
            }
            resp = WebSocketServer.withProbeSessions(Map.of(nodeId, wsSession),
                    () -> WebSocketServer.send_msg(nodeId, req, "NftRenewLease", "nftPlanV1"));
            if (v2) {
                pm1 = sync.panelMonoNowMs();
                pw1 = sync.panelWallNowMs();
            }
            if (resp == null || resp.isUnconfirmed() || !(resp.getData() instanceof JSONObject parsed)) {
                warnRateLimited("renew-transport:" + nodeId + ":" + (resp == null ? "NULL" : resp.getTransportStatus()),
                        "节点 {} nftables 租约续期通信未确认: count={} code={} transport={} msg={}",
                        nodeId, items.size(), resp == null ? null : resp.getCode(),
                        resp == null ? "NULL" : resp.getTransportStatus(), resp == null ? "null" : resp.getMsg());
                return;
            }
            jo = parsed;
            if (!"LEASE_RENEWED".equals(jo.getString("phase")) || !op.equals(jo.getString("operationId"))
                    || jo.getLongValue("nodeId") != nodeId || !session.equals(jo.getString("sessionId"))
                    || !session.equals(WebSocketServer.activeNftSessionId(nodeId))
                    || !wsSession.equals(WebSocketServer.activeSessionId(nodeId))
                    || jo.getIntValue("leaseVersion") != (v2 ? 2 : 0)
                    || (expectedInstance != null && (!expectedInstance.equals(jo.getString("instanceId"))
                    || !expectedInstance.equals(NodeClockSync.liveInstance(capabilityRegistry, nodeId, wsSession, session))))) {
                warnRateLimited("renew-envelope:" + nodeId, "节点 {} 续约回执身份、版本或操作不匹配，忽略本批回执", nodeId);
                return;
            }
            if (v2 && "CLOCK_EPOCH_STALE".equals(jo.getString("failureCode")) && !jo.getBooleanValue("success")) {
                unanswered.clear();
                if (attempt > 0) return;
                warnRateLimited("renew-clock-epoch:" + nodeId,
                        "节点 {} 报告 CLOCK_EPOCH_STALE，自动重校单调时钟后重试续约", nodeId);
                sync.invalidateNode(nodeId);
                continue;
            }
            if (v2 && !expireOnly && jo.getBooleanValue("success")
                    && !Objects.equals(jo.getLong("clockEpoch"), req.getLong("clockEpoch"))) {
                sync.invalidateNode(nodeId);
                return;
            }
            break;
        }
        if (jo == null || op == null) return;
        String respInstance = jo.getString("instanceId");
        var results = jo.getJSONArray("resourceResults");
        if (results == null || results.size() != epochs.size()) {
            warnRateLimited("renew-size:" + nodeId,
                    "节点 {} nftables 租约回执条目数不匹配: expected={} actual={} failureCode={} msg={}",
                    nodeId, epochs.size(), results == null ? 0 : results.size(),
                    jo.getString("failureCode"), jo.getString("message"));
            return;
        }
        // Validate completeness before mutating DB or recording diagnostics.
        Set<String> missing = new HashSet<>(epochs.keySet());
        for (int i = 0; i < results.size(); i++) {
            JSONObject st = results.getJSONObject(i);
            if (st == null || !missing.remove(st.getString("resourceId"))) {
                warnRateLimited("renew-missing:" + nodeId,
                        "节点 {} nftables 租约回执资源集合不完整，忽略本批回执", nodeId);
                return;
            }
        }
        boolean batchAccepted = !expireOnly && Integer.valueOf(0).equals(resp.getCode())
                && Boolean.TRUE.equals(jo.get("success")) && blank(jo.getString("failureCode"));
        String failureCode = jo.getString("failureCode");
        String failureMessage = jo.getString("message");
        if (!batchAccepted) {
            warnRateLimited("renew-batch-reject:" + nodeId + ":" + failureCode,
                    "节点 {} nftables 租约整批续期被拒: count={} code={} failureCode={} msg={} instance={}",
                    nodeId, epochs.size(), resp.getCode(), failureCode, failureMessage, respInstance);
        }
        long now = v2 ? sync.panelWallNowMs() : System.currentTimeMillis();
        Map<Long, List<String>> confirmed = new HashMap<>();
        List<String> fenced = new ArrayList<>();
        Map<Long, String> signals = new LinkedHashMap<>();
        for (int i = 0; i < results.size(); i++) {
            JSONObject st = results.getJSONObject(i);
            String rid = st.getString("resourceId");
            try {
                EngineResource meta = itemByRid.get(rid);
                long nodeDeadline = st.getLongValue("leaseUntil");
                long leaseRemSec = st.getLongValue("leaseRemaining");
                String reason = st.getString("reason");
                String pauseReason = st.getString("pauseReason");
                int pendingUsageCount = st.getIntValue("pendingUsageCount");
                long oldestPendingAgeMs = st.getLongValue("oldestPendingAgeMs");

                long effectiveDeadline;
                boolean leaseBoundsOk;
                if (v2) {
                    leaseBoundsOk = leaseRemSec >= 1L && leaseRemSec <= maxLeaseSec;
                    effectiveDeadline = leaseBoundsOk ? pw0 + leaseRemSec * 1000L : 0L;
                    leaseBoundsOk = leaseBoundsOk && effectiveDeadline > now && effectiveDeadline <= until;
                } else {
                    effectiveDeadline = nodeDeadline;
                    leaseBoundsOk = nodeDeadline > now && nodeDeadline <= until;
                    if (leaseBoundsOk && leaseRemSec >= 1L && leaseRemSec <= maxLeaseSec) {
                        long byRem = pw0 + leaseRemSec * 1000L;
                        if (byRem > now) {
                            effectiveDeadline = Math.min(effectiveDeadline, byRem);
                        }
                    }
                }

                boolean sameGeneration = meta.getGeneration() != null && meta.getGeneration().equals(st.getLong("generation"));
                boolean itemConfirmed = batchAccepted && blank(reason) && blank(pauseReason)
                        && (!v2 || (Boolean.TRUE.equals(st.get("verified")) && sameGeneration
                                && Objects.equals(drainOnly.get(rid), st.get("draining"))))
                        && Boolean.TRUE.equals(st.get("present"))
                        && Boolean.FALSE.equals(st.get("fenced"))
                        && !st.getBooleanValue("pendingIntent")
                        && Objects.equals(epochs.get(rid), st.getLong("policyEpoch"))
                        && drainOnly.get(rid) == st.getBooleanValue("draining")
                        && leaseBoundsOk;
                if (itemConfirmed) {
                    confirmed.computeIfAbsent(effectiveDeadline, k -> new ArrayList<>()).add(rid);
                    if (diagnostics != null && meta != null) {
                        diagnostics.recordSuccess(meta.getOwnerKind(), meta.getOwnerId(), nodeId, respInstance,
                                meta.getGeneration() == null ? 0L : meta.getGeneration(), meta.getProtocol(), rid, now);
                    }
                } else {
                    if (v2 && sameGeneration && Boolean.TRUE.equals(st.get("present"))
                            && !st.getBooleanValue("verified") && leaseRemSec == 0 && nodeDeadline == 0
                            && Objects.equals(drainOnly.get(rid), st.get("draining"))
                            && Objects.equals(epochs.get(rid), st.getLong("policyEpoch"))
                            && !st.getBooleanValue("pendingIntent")) {
                        if (Boolean.TRUE.equals(st.get("fenced")) && "LEASE_EXPIRED".equals(pauseReason)) {
                            fenced.add(rid);
                        } else if ("USAGE_PENDING".equals(reason) || (!blank(pauseReason) && pauseReason.equals(reason))) {
                            // The coordinator rejected this entry before writing an extended TTL.
                            unanswered.remove(new GrantKey(meta));
                        }
                    }
                    String diagCode = !blank(reason) ? reason
                            : v2 && !sameGeneration ? "GENERATION_MISMATCH"
                            : v2 && batchAccepted && !Boolean.TRUE.equals(st.get("verified")) ? "LEASE_UNVERIFIED"
                            : inferPanelRejectCode(
                            batchAccepted, st, epochs.get(rid), drainOnly.get(rid),
                            effectiveDeadline, leaseRemSec, maxLeaseSec, v2, now, until, failureCode);
                    long lastOk = (diagnostics != null && meta != null)
                            ? diagnostics.lastSuccessAt(meta.getOwnerKind(), meta.getOwnerId(), nodeId, respInstance,
                            Objects.requireNonNullElse(meta.getGeneration(), 0L), meta.getProtocol(), rid) : 0L;
                    if (diagnostics != null && meta != null) {
                        diagnostics.recordFailure(meta.getOwnerKind(), meta.getOwnerId(), nodeId, respInstance,
                                meta.getGeneration() == null ? 0L : meta.getGeneration(), meta.getProtocol(), rid,
                                diagCode, pauseReason, failureMessage, pendingUsageCount, oldestPendingAgeMs, now);
                    }
                    if (v2 && sameGeneration
                            && !drainOnly.get(rid) && st.getBooleanValue("present") && !st.getBooleanValue("pendingIntent")
                            && Objects.equals(epochs.get(rid), st.getLong("policyEpoch"))) {
                        String signal = blank(reason) ? pauseReason : reason;
                        if (!blank(signal) && EngineLeaseRecoveryService.ALLOWED_PAUSE_REASONS.contains(signal)
                                && (blank(pauseReason) || signal.equals(pauseReason))) {
                            if ("forward".equals(meta.getOwnerKind()) && recoveryService != null)
                                signals.put(meta.getOwnerId(), signal);
                            else if ("chain".equals(meta.getOwnerKind()) && chainRecovery != null)
                                chainRecovery.signal(meta.getOwnerId(), nodeId);
                        }
                    }
                    warnRateLimited("renew-item:" + nodeId + ":" + rid + ":" + diagCode,
                            "节点 {} 续期未确认: owner={}#{} rid={} proto={} gen={} code={} pauseReason={} pendingUsage={} oldestPendingMs={} lastSuccessAt={} leaseRem={} retUntil={} now={} maxUntil={}",
                            nodeId, meta == null ? "?" : meta.getOwnerKind(), meta == null ? -1 : meta.getOwnerId(),
                            rid, meta == null ? "?" : meta.getProtocol(), meta == null ? -1 : meta.getGeneration(),
                            diagCode, pauseReason, pendingUsageCount, oldestPendingAgeMs, lastOk, leaseRemSec, nodeDeadline, now, until);
                }
            } catch (RuntimeException malformed) {
                warnRateLimited("renew-row:" + nodeId + ":" + rid, "节点 {} 资源 {} 续约回执无法解析，跳过该项", nodeId, rid);
            }
        }
        if (!fenced.isEmpty()) {
            int saved = resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                    .eq("node_id", nodeId).eq("engine", "nftables").in("resource_id", fenced)
                    .in("state", "active", "draining").gt("lease_until", 0L).le("updated_at", pw0)
                    .and(scope -> {
                        for (String id : fenced) scope.or(row -> row.eq("resource_id", id)
                                .eq("generation", itemByRid.get(id).getGeneration())
                                .le("policy_epoch", epochs.get(id)));
                    }).set("lease_until", 0L).set("updated_at", System.currentTimeMillis()));
            if (saved == fenced.size()) fenced.forEach(id -> confirmedGrant(itemByRid.get(id), unanswered));
        }
        if (batchAccepted && !confirmed.isEmpty()) {
            if (v2) sync.observeReceipt(nodeId, wsSession, session, expectedInstance, jo, pm0, pw0, pm1, pw1, genBefore);
            confirmed.forEach((deadline, ids) -> {
                int saved = resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                        .eq("node_id", nodeId).in("resource_id", ids).in("state", "active", "draining")
                        .eq("meter_blocked",0).eq("engine","nftables")
                        .and(scope -> {
                            for (String id : ids) scope.or(row -> row.eq("resource_id",id)
                                    .eq("state", drainOnly.get(id) ? "draining" : "active")
                                    .eq(v2, "generation", itemByRid.get(id).getGeneration())
                                    .le("policy_epoch", epochs.get(id)));
                        })
                        .set("lease_until",deadline).set("updated_at",System.currentTimeMillis()));
                if (saved == ids.size()) ids.forEach(id -> confirmedGrant(itemByRid.get(id), unanswered));
            });
        }
        signals.forEach((owner, signal) -> recoveryService.onLeaseExpiredSignal(nodeId, owner, signal));
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static String inferPanelRejectCode(boolean batchAccepted, JSONObject st, Long expectedEpoch,
                                               Boolean expectedDraining, long deadline, long leaseRemSec,
                                               int maxLeaseSec, boolean v2, long now, long until,
                                               String failureCode) {
        if (!batchAccepted && failureCode != null && !failureCode.isBlank()) return failureCode;
        if (!st.getBooleanValue("present")) return "NOT_FOUND";
        if (!Boolean.FALSE.equals(st.get("fenced"))) return "FENCED";
        if (st.getBooleanValue("pendingIntent")) return "APPLY_UNCONFIRMED";
        if (!Objects.equals(expectedEpoch, st.getLong("policyEpoch"))) return "STALE_POLICY";
        if (!Objects.equals(expectedDraining, st.getBooleanValue("draining"))) return "DRAIN_SCOPE_MISMATCH";
        if (v2 && leaseRemSec <= 0L) return "ZERO_LEASE_REMAINING";
        if (v2 && leaseRemSec > maxLeaseSec) return "LEASE_EXCEEDS_CAP";
        if (deadline <= now) return "DEADLINE_BEHIND_PANEL";
        if (deadline > until) return "DEADLINE_EXCEEDS_GRANT";
        return "RENEWAL_REJECTED";
    }
}
