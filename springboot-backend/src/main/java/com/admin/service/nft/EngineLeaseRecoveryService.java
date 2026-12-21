package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineOperation;
import com.admin.entity.EngineResource;
import com.admin.service.ForwardIntentService;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.admin.entity.EngineUsageBinding;
import com.admin.entity.Forward;
import com.admin.entity.Tunnel;
import com.admin.mapper.EngineResourceMapper;
import com.admin.mapper.EngineUsageBindingMapper;
import com.admin.mapper.ForwardMapper;
import com.admin.mapper.TunnelMapper;
import com.admin.service.impl.ForwardServiceImpl;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Controlled Stage 3 auto-recovery for ordinary nftables forwards.
 *
 * Only triggers when a V2 node's active ordinary forward (DB status==1) has BOTH
 * TCP and UDP confirmed-generation resources fenced in the kernel with an allowed
 * pauseReason (LEASE_EXPIRED or RESTART_UNVERIFIED), all local & historical
 * generations' metering batches are fully settled (proven via SampleBeforeInspect),
 * and full eligibility/quota checks pass.
 *
 * Chain recovery uses the same owner audit in {@link ChainLeaseRecoveryService}.
 */
@Slf4j
@Service
public class EngineLeaseRecoveryService {

    public static final Set<String> ALLOWED_PAUSE_REASONS = Set.of("LEASE_EXPIRED", "RESTART_UNVERIFIED");
    public static final Set<String> FORBIDDEN_PAUSE_REASONS = Set.of(
            "CLOCK_ANOMALY", "EXPLICIT_FENCE", "ADMIN_PAUSED", "PREPARED", "PROTOCOL_FENCED");

    private static final long[] BACKOFF_MS = {10_000L, 30_000L, 60_000L, 300_000L};
    private static final long CIRCUIT_WINDOW_MS = 10 * 60 * 1000L;
    private static final int CIRCUIT_MAX_FAILURES = 3;
    private static final long CIRCUIT_OPEN_MS = 10 * 60 * 1000L;
    private static final int MAX_GLOBAL_CONCURRENCY = 4;
    private static final int SCAN_PAGE = 256;
    private record ScanCursor(long ownerId, long nodeId) {}
    private volatile ScanCursor scanCursor;

    @Autowired(required = false)
    private EngineResourceMapper resourceMapper;

    @Autowired(required = false)
    private EngineUsageBindingMapper bindingMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private TunnelMapper tunnelMapper;

    @Autowired(required = false)
    private NodeNftCapabilityRegistry capabilityRegistry;

    @Autowired(required = false)
    private LeaseDiagnosticRegistry diagnostics;

    @Autowired(required = false)
    private NftSchemaHealth schemaHealth;

    @Autowired(required = false)
    private EngineDeploymentService deploymentService;

    @Lazy
    @Autowired(required = false)
    private ForwardServiceImpl forwardService;

    @Autowired private ForwardIntentService intents;

    public enum AuditDecision {
        PROCEED,
        WAIT_NO_RETRY_PENALTY,
        FORBIDDEN
    }

    public record RecoveryProof(long forwardId, long nodeId, long generation, long desiredRev, long policyEpoch,
                                String wsSession, String nftSession, String instanceId, String ruleKey, String inventoryKey) {}
    public record AuditOutcome(AuditDecision decision, String reason, RecoveryProof proof) {}
    private record Inventory(Map<String, EngineResource> rows, String key) {}

    private static AuditOutcome waitFor(String reason) {
        return new AuditOutcome(AuditDecision.WAIT_NO_RETRY_PENALTY, reason, null);
    }

    private static AuditOutcome deny(String reason) {
        return new AuditOutcome(AuditDecision.FORBIDDEN, reason, null);
    }

    private static final class BackoffState {
        int consecutiveFailures;
        long windowStartedAt;
        int failuresInWindow;
        long nextAllowedAt;
        boolean circuitOpen;
    }

    private static final class NodeQueue {
        final ConcurrentLinkedQueue<Long> queue = new ConcurrentLinkedQueue<>();
        final Set<Long> enqueued = ConcurrentHashMap.newKeySet();
        final AtomicBoolean draining = new AtomicBoolean(false);
    }

    private final ExecutorService workers = Executors.newFixedThreadPool(MAX_GLOBAL_CONCURRENCY, r -> {
        Thread t = new Thread(r, "nft-auto-recover");
        t.setDaemon(true);
        return t;
    });

    private final ConcurrentHashMap<Long, NodeQueue> nodeQueues = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, BackoffState> backoffs = new ConcurrentHashMap<>();

    @PreDestroy
    public void stop() {
        workers.shutdownNow();
    }

    /**
     * Event trigger from EngineLeaseScheduler when a V2 renew receipt reports
     * LEASE_EXPIRED or RESTART_UNVERIFIED on an ordinary forward.
     */
    public void onLeaseExpiredSignal(long nodeId, long forwardId, String reasonOrPauseReason) {
        if (reasonOrPauseReason == null || !ALLOWED_PAUSE_REASONS.contains(reasonOrPauseReason)) {
            return;
        }
        enqueue(nodeId, forwardId);
    }

    /**
     * Event trigger when a V2 node reconnects and its active capability verification completes.
     */
    public void onNodeReady(long nodeId) {
        if (resourceMapper == null || !WebSocketServer.online(nodeId) || !WebSocketServer.supportsNftLeaseV2(nodeId)) {
            return;
        }
        long now = System.currentTimeMillis();
        List<EngineResource> expired = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("node_id", nodeId)
                .eq("owner_kind", "forward")
                .eq("engine", "nftables")
                .eq("state", "active")
                .eq("meter_blocked", 0)
                .and(w -> w.isNull("lease_until").or().le("lease_until", now)));
        if (expired == null || expired.isEmpty()) return;
        Set<Long> forwardIds = new LinkedHashSet<>();
        for (EngineResource r : expired) {
            if (r.getOwnerId() != null) forwardIds.add(r.getOwnerId());
        }
        for (Long fid : forwardIds) {
            enqueue(nodeId, fid);
        }
    }

    /**
     * 30-second fallback scan covering all expired ordinary nftables forwards,
     * explicitly including rows with lease_until = 0 (e.g. reset by inventory sync).
     */
    @Scheduled(fixedDelay = 30_000L, initialDelay = 15_000L)
    public void scanExpiredForwards() {
        if (resourceMapper == null) return;
        if (schemaHealth != null && !schemaHealth.isForwardHealthy()) return;
        long now = System.currentTimeMillis();
        // Offline and blocked resources can remain expired indefinitely. Advance past
        // them even if this whole page was ineligible, then wrap on the last page.
        ScanCursor after = scanCursor;
        var query = new QueryWrapper<EngineResource>().select("owner_id", "node_id")
                .eq("owner_kind", "forward").eq("engine", "nftables")
                .eq("state", "active").eq("meter_blocked", 0)
                .and(w -> w.isNull("lease_until").or().le("lease_until", now));
        if (after != null) {
            query.and(w -> w.gt("owner_id", after.ownerId())
                    .or(same -> same.eq("owner_id", after.ownerId()).gt("node_id", after.nodeId())));
        }
        List<EngineResource> expired = resourceMapper.selectList(query.groupBy("owner_id", "node_id")
                .orderByAsc("owner_id", "node_id").last("LIMIT " + SCAN_PAGE));
        var last = expired != null && expired.size() == SCAN_PAGE ? expired.get(expired.size() - 1) : null;
        scanCursor = last == null ? null : new ScanCursor(last.getOwnerId(), last.getNodeId());
        if (expired == null) return;
        for (EngineResource r : expired) {
            if (!WebSocketServer.online(r.getNodeId()) || !WebSocketServer.supportsNftLeaseV2(r.getNodeId())) continue;
            enqueue(r.getNodeId(), r.getOwnerId());
        }
    }

    public void clearBackoff(long forwardId) {
        backoffs.remove(forwardId);
    }

    public boolean isCircuitOpen(long forwardId, long now) {
        BackoffState st = backoffs.get(forwardId);
        return st != null && st.circuitOpen && now < st.nextAllowedAt;
    }

    void enqueue(long nodeId, long forwardId) {
        if (workers.isShutdown()) return;
        NodeQueue nq = nodeQueues.computeIfAbsent(nodeId, k -> new NodeQueue());
        if (nq.enqueued.add(forwardId)) {
            nq.queue.offer(forwardId);
        }
        scheduleDrain(nodeId, nq);
    }

    private void scheduleDrain(long nodeId, NodeQueue nq) {
        if (!nq.draining.compareAndSet(false, true)) {
            return;
        }
        try {
            workers.execute(() -> {
                try {
                    Long fid;
                    while ((fid = nq.queue.poll()) != null) {
                        nq.enqueued.remove(fid);
                        try {
                            recoverOne(nodeId, fid);
                        } catch (RuntimeException ex) {
                            log.warn("自动恢复普通 nftables 转发 #{} 异常 (node={})", fid, nodeId, ex);
                        }
                    }
                } finally {
                    releaseQueue(nodeId, nq);
                }
            });
        } catch (RejectedExecutionException ignored) {
            nq.draining.set(false);
        }
    }

    private void releaseQueue(long node, NodeQueue q) {
        q.draining.set(false);
        if (!q.queue.isEmpty() && !workers.isShutdown()) scheduleDrain(node, q);
    }

    // NftInspectPlan and plan changes share one worker on a node. Avoid sending two
    // automatic recoveries there at once. Never hold a partial set while waiting.
    boolean withIdleNodes(Set<Long> nodes, Runnable action) {
        Map<Long, NodeQueue> acquired = new HashMap<>();
        try {
            for (long node : nodes) {
                NodeQueue q = nodeQueues.computeIfAbsent(node, k -> new NodeQueue());
                if (!q.draining.compareAndSet(false, true)) return false;
                acquired.put(node, q);
            }
            action.run();
            return true;
        } finally {
            acquired.forEach(this::releaseQueue);
        }
    }

    /**
     * Evaluates whole-rule DB + node synchronous audit and executes atomic
     * auto-recovery when all preconditions are satisfied. Package-visible for testing.
     */
    R recoverOne(long nodeId, long forwardId) {
        long now = System.currentTimeMillis();
        BackoffState bs = backoffs.get(forwardId);
        if (bs != null && now < bs.nextAllowedAt) {
            return R.err(429, bs.circuitOpen ? "CIRCUIT_OPEN" : "BACKOFF_ACTIVE");
        }
        AuditOutcome audit = auditForRecovery(nodeId, forwardId, now);
        if (audit.decision() == AuditDecision.WAIT_NO_RETRY_PENALTY) {
            return R.err(202, audit.reason());
        }
        if (audit.decision() == AuditDecision.FORBIDDEN) {
            return R.err(403, audit.reason());
        }
        if (forwardService == null) {
            return R.err("FORWARD_SERVICE_UNAVAILABLE");
        }

        R res = forwardService.autoRecoverExpiredNftForward(forwardId, audit.proof());
        if (res != null && res.getCode() == 0) {
            clearBackoff(forwardId);
            log.info("普通 nftables 转发 #{} 租约过期自动恢复成功 (node={})", forwardId, nodeId);
            return res;
        }
        if (res != null && res.getCode() == 202) {
            // Unconfirmed: EngineReconciler owns reconciliation now; apply short cooldown without tripping circuit breaker.
            setCooldownNoPenalty(forwardId, now + 15_000L);
            return res;
        }
        if (res != null && res.getCode() == 409) {
            String msg = res.getMsg();
            if ("BUSY".equals(msg) || "NOT_ELIGIBLE_STATE".equals(msg) || "POLICY_CHANGED_DURING_RECOVERY".equals(msg)) {
                return res;
            }
            // Eligibility / quota / tunnel inactive: do not trip permanent circuit breaker, just pause 30s.
            setCooldownNoPenalty(forwardId, now + 30_000L);
            return res;
        }
        recordRealFailure(forwardId, now, res == null ? "NULL_RESPONSE" : res.getMsg());
        return res == null ? R.err("RECOVERY_FAILED") : res;
    }

    /**
     * Full whole-rule pre-recovery audit spanning DB resources, all unsettled
     * bindings across nodes/generations, and synchronous SampleBeforeInspect node audit.
     */
    AuditOutcome auditForRecovery(long nodeId, long forwardId, long now) {
        return auditForRecovery(nodeId, forwardId, now, null, null);
    }

    // A retry after T1 must prove the old deployment again. Only the exact, not yet
    // applied candidate recorded in T1 may be excluded from the old inventory.
    public AuditOutcome auditForRecovery(long nodeId, long forwardId, long now, EngineOperation replay, JSONObject plan) {
        if (schemaHealth != null && !schemaHealth.isForwardHealthy()) return waitFor("SCHEMA_UNHEALTHY");
        if (forwardMapper == null || tunnelMapper == null || resourceMapper == null || bindingMapper == null
                || deploymentService == null) return waitFor("SERVICES_UNAVAILABLE");
        Forward f = forwardMapper.selectById(forwardId);
        if (f == null || !Objects.equals(f.getId(), forwardId) || !Objects.equals(f.getStatus(), replay == null ? 1 : -3)
                || !"nftables".equals(f.getEffectiveEngine()) || f.getUserId() == null || f.getTunnelId() == null
                || f.getConfirmedRev() == null || f.getConfirmedRev() <= 0 || f.getDesiredRev() == null
                || f.getPolicyEpoch() == null || f.getDesiredRev() < f.getConfirmedRev()) return deny("FORWARD_NOT_ACTIVE_NFT");
        Tunnel tunnel = tunnelMapper.selectById(f.getTunnelId());
        if (tunnel == null || !Objects.equals(tunnel.getStatus(), 1) || !Objects.equals(tunnel.getInNodeId(), nodeId)) {
            return deny("TUNNEL_OR_NODE_MISMATCH");
        }
        if (replay == null && deploymentService.awaitingConfirmation("forward", forwardId)) return waitFor("AWAITING_CONFIRMATION");
        String ws = WebSocketServer.activeSessionId(nodeId);
        String nft = WebSocketServer.activeNftSessionId(nodeId);
        String instance = NodeClockSync.liveInstance(capabilityRegistry, nodeId, ws, nft);
        if (instance == null || !ready(nodeId, ws, nft, instance)) return waitFor("CAPABILITY_NOT_READY");
        long rev = f.getConfirmedRev();
        if (replay != null && (!validCandidate(f, replay, plan) || !instance.equals(plan.getString("sourceInstance")))) {
            return deny("RECOVERY_SUPERSEDED");
        }
        long epoch = replay == null ? f.getPolicyEpoch() : plan.getLongValue("sourceEpoch");
        Inventory inventory = inventory(f, nodeId, rev, epoch, now, replay, plan);
        if (inventory == null) return waitFor("INCOMPLETE_INVENTORY");
        RecoveryProof proof = new RecoveryProof(forwardId, nodeId, rev, f.getDesiredRev(), epoch, ws, nft, instance,
                ruleKey(f, tunnel), inventory.key());
        if (replay != null && (!proof.ruleKey().equals(plan.getString("sourceRule"))
                || !proof.inventoryKey().equals(plan.getString("sourceInventory")))) return deny("RECOVERY_SOURCE_CHANGED");

        var audit = deploymentService.inspectOwnerForRecovery(nodeId, "forward", forwardId);
        if (audit == null || !audit.ok()) return waitFor(audit == null ? "INSPECT_UNCONFIRMED" : audit.error());
        if (!instance.equals(audit.instanceId()) || !ready(nodeId, ws, nft, instance)) return waitFor("INSTANCE_CHANGED");
        if (audit.policyEpoch() != epoch) return deny("STALE_POLICY");
        if (audit.anyPendingIntent()) return waitFor("PENDING_INTENT_ON_NODE");
        if (audit.totalPendingUsage() != 0 || audit.oldestPendingAgeMs() != 0 || audit.anyCounterGap() || audit.anyUnsettled()) {
            for (String proto : List.of("tcp", "udp")) {
                recordUsagePendingDiag(forwardId, nodeId, instance, rev, proto, null,
                        audit.totalPendingUsage(), audit.oldestPendingAgeMs(), now);
            }
            return waitFor("USAGE_PENDING");
        }
        if (audit.resources() == null || audit.resources().size() != inventory.rows().size()) return deny("INCOMPLETE_AUDIT");
        Set<String> seen = new HashSet<>();
        for (var row : audit.resources()) {
            if (row == null || row.resourceId() == null || !seen.add(row.resourceId())) return deny("DUPLICATE_OR_MISSING_RESOURCE");
            EngineResource r = inventory.rows().get(row.resourceId());
            if (r == null || !Objects.equals(r.getProtocol(), row.transport()) || row.generation() != r.getGeneration()
                    || row.policyEpoch() != epoch || !Objects.equals(r.getMeterEpoch(), row.meterEpoch())
                    || !Objects.equals(r.getBindingId(), row.bindingId())) return deny("AUDIT_RESOURCE_MISMATCH");
            if (row.pendingIntent()) return waitFor("PENDING_INTENT_ON_NODE");
            if (!row.settled() || row.pendingUsageCount() != 0 || row.oldestPendingAgeMs() != 0 || row.hasCounterGap()
                    || row.lastSeq() < 0 || row.lastSeq() != row.ackedSeq()) {
                recordUsagePendingDiag(forwardId, nodeId, instance, rev, r.getProtocol(), r.getResourceId(),
                        row.pendingUsageCount(), row.oldestPendingAgeMs(), now);
                return waitFor("USAGE_PENDING");
            }
            if (row.leased() || !row.fenced() || !"paused".equals(row.state())) return waitFor("SIDE_STILL_ACTIVE_OR_UNFENCED");
            if (row.generation() != rev) continue;
            String reason = row.pauseReason();
            if (row.finalizedFlag() || reason == null || !ALLOWED_PAUSE_REASONS.contains(reason)) {
                if (diagnostics != null && reason != null && !reason.isBlank()) {
                    diagnostics.recordFailure("forward", forwardId, nodeId, instance, rev, r.getProtocol(), r.getResourceId(),
                            reason, reason, "节点暂停原因禁止自动恢复 " + reason, 0, 0L, now);
                }
                return deny("FORBIDDEN_PAUSE_REASON:" + reason);
            }
        }
        return new AuditOutcome(AuditDecision.PROCEED, "OK", proof);
    }

    private boolean ready(long node, String ws, String nft, String instance) {
        if (!WebSocketServer.online(node) || !WebSocketServer.supportsNftLeaseV2(node) || instance == null
                || !instance.equals(NodeClockSync.liveInstance(capabilityRegistry, node, ws, nft))) return false;
        var live = capabilityRegistry.getFreshLive(node, ws);
        return live != null && live.isActiveVerified() && instance.equals(live.getInstanceId());
    }

    static String ruleKey(Forward f, Tunnel t) {
        var fields = new ArrayList<Object>(Arrays.asList(
                f.getId(), f.getUserId(), f.getTunnelId(), f.getInPort(), f.getOutPort(), f.getRemoteAddr(),
                f.getStrategy(), f.getInterfaceName(), f.getProbeMode(), f.getUdpEchoPort(), f.getTargetHealthConfig(),
                f.getForwardEngine(), f.getEffectiveEngine(), t.getId(), t.getStatus(), t.getType(), t.getInNodeId(),
                t.getTcpListenAddr(), t.getUdpListenAddr(), t.getInterfaceName(), t.getTrafficRatio(), t.getFlow()));
        if (f.getNftTargetFamily() != null) fields.add(f.getNftTargetFamily());
        return EngineDeploymentService.computeDigestSha256(JSON.toJSONString(fields));
    }

    private boolean validCandidate(Forward f, EngineOperation op, JSONObject plan) {
        if (plan == null || op == null || !"auto_recover".equals(op.getOperationKind()) || !"forward".equals(op.getOwnerKind())
                || !Objects.equals(f.getId(), op.getOwnerId()) || !Objects.equals(f.getStatus(), -3)
                || !Objects.equals(f.getConfirmedRev(), op.getExpectedRev()) || !Objects.equals(f.getDesiredRev(), op.getRev())
                || !Objects.equals(f.getPolicyEpoch(), op.getPolicyEpoch()) || op.getOpId() == null || intents == null) return false;
        var intent = intents.operation(f.getId());
        return intent != null && "deploy".equals(intent.type()) && op.getOpId().equals(intent.engineOpId());
    }

    // The outer call binds the checked rule to the current session. The second
    // check runs inside T1 and the last one immediately before the actual send.
    public boolean stillValid(RecoveryProof proof, Forward f, Tunnel t, EngineOperation op, JSONObject plan) {
        if (proof == null || f == null || t == null || !Objects.equals(f.getId(), proof.forwardId())
                || !Objects.equals(t.getInNodeId(), proof.nodeId()) || !Objects.equals(f.getConfirmedRev(), proof.generation())
                || !proof.ruleKey().equals(ruleKey(f, t)) || !ready(proof.nodeId(), proof.wsSession(), proof.nftSession(), proof.instanceId())) return false;
        if (op == null) {
            if (!Objects.equals(f.getDesiredRev(), proof.desiredRev()) || !Objects.equals(f.getPolicyEpoch(), proof.policyEpoch())) return false;
        } else if (!validCandidate(f, op, plan)) return false;
        Inventory db = inventory(f, proof.nodeId(), proof.generation(), proof.policyEpoch(), System.currentTimeMillis(), op, plan);
        return db != null && proof.inventoryKey().equals(db.key());
    }

    private Inventory inventory(Forward f, long node, long rev, long epoch, long now, EngineOperation candidate, JSONObject plan) {
        long fid = f.getId();
        List<EngineResource> all = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", "forward").eq("owner_id", fid));
        List<EngineUsageBinding> open = bindingMapper.selectList(new QueryWrapper<EngineUsageBinding>()
                .eq("owner_kind", "forward").eq("owner_id", fid)
                .and(w -> w.ne("settlement_status", "SETTLED").or().isNull("settlement_status")));
        if (all == null || open == null || epoch <= 0) return null;
        Map<String, EngineResource> rows = new TreeMap<>();
        Map<String, Object> evidence = new TreeMap<>();
        Map<String, Object> bindings = new TreeMap<>();
        Set<String> active = new HashSet<>(), referenced = new HashSet<>(), candidates = new HashSet<>();
        String currentBinding = null, newBinding = null;
        for (EngineResource r : all) {
            if (r == null || !Objects.equals(r.getNodeId(), node) || !Objects.equals(r.getOwnerId(), fid)
                    || !"forward".equals(r.getOwnerKind()) || !"nftables".equals(r.getEngine()) || !"forward".equals(r.getRole())
                    || r.getResourceId() == null || r.getResourceId().isBlank() || r.getGeneration() == null || r.getGeneration() <= 0
                    || r.getPolicyEpoch() == null || r.getBindingId() == null || r.getBindingId().isBlank()
                    || r.getMeterEpoch() == null || r.getMeterEpoch() <= 0 || !Objects.equals(r.getMeterBlocked(), 0)
                    || (!"tcp".equals(r.getProtocol()) && !"udp".equals(r.getProtocol()))) return null;
            if (candidate != null && candidate.getOpId().equals(r.getOpId())) {
                if (!"unconfirmed".equals(r.getState()) || !Objects.equals(candidate.getRev(), r.getGeneration())
                        || !Objects.equals(candidate.getPolicyEpoch(), r.getPolicyEpoch()) || !candidates.add(r.getProtocol())
                        || (newBinding != null && !newBinding.equals(r.getBindingId()))) return null;
                newBinding = r.getBindingId();
                continue;
            }
            if (r.getGeneration() > rev || rows.put(r.getResourceId(), r) != null) return null;
            if (r.getGeneration() == rev) {
                if (!"active".equals(r.getState()) || r.getPolicyEpoch() != epoch || !active.add(r.getProtocol())
                        || (r.getLeaseUntil() != null && r.getLeaseUntil() > now)
                        || (currentBinding != null && !currentBinding.equals(r.getBindingId()))) return null;
                currentBinding = r.getBindingId();
            } else if (!"draining".equals(r.getState()) && !"paused".equals(r.getState())) return null;
            referenced.add(r.getBindingId());
            evidence.put(r.getResourceId(), Arrays.asList(r.getGeneration(), r.getProtocol(), r.getBindingId(),
                    r.getMeterEpoch(), r.getPolicyEpoch(), r.getState(), r.getPort(), r.getOpId()));
        }
        if (active.size() != 2 || (candidate != null && (candidates.size() != 2 || referenced.contains(newBinding)
                || !matchesCandidate(all, candidate, plan)))) return null;
        boolean foundNew = false;
        for (EngineUsageBinding b : open) {
            if (b == null || !Objects.equals(b.getNodeId(), node) || !"forward".equals(b.getOwnerKind())
                    || !Objects.equals(b.getOwnerId(), fid) || !Objects.equals(b.getUserId(), f.getUserId().longValue())
                    || b.getBindingId() == null || (!"ACTIVE".equals(b.getSettlementStatus()) && !"FROZEN".equals(b.getSettlementStatus()))) return null;
            if (b.getBindingId().equals(newBinding)) {
                if (foundNew || !"ACTIVE".equals(b.getSettlementStatus())) return null;
                foundNew = true;
                continue;
            }
            if (b.getBindingId().equals(currentBinding) && (!"ACTIVE".equals(b.getSettlementStatus())
                    || !Objects.equals(b.getTunnelId(), f.getTunnelId().longValue()))) return null;
            if (!referenced.remove(b.getBindingId())) return null;
            bindings.put(b.getBindingId(), Arrays.asList(b.getTunnelId(), b.getUserTunnelId(), b.getSettlementStatus()));
        }
        if (!referenced.isEmpty() || (candidate != null && !foundNew)) return null;
        return new Inventory(rows, EngineDeploymentService.computeDigestSha256(JSON.toJSONString(List.of(evidence, bindings))));
    }

    private static boolean matchesCandidate(List<EngineResource> all, EngineOperation op, JSONObject plan) {
        var items = plan.getJSONArray("items");
        if (items == null || items.size() != 2) return false;
        Map<String, EngineResource> byId = new HashMap<>();
        for (EngineResource r : all) if (op.getOpId().equals(r.getOpId())) byId.put(r.getResourceId(), r);
        for (int i = 0; i < items.size(); i++) {
            JSONObject row = items.getJSONObject(i);
            if (row == null) return false;
            EngineResource r = byId.remove(row.getString("resourceId"));
            if (r == null || !Objects.equals(row.getString("transport"), r.getProtocol())
                    || !Objects.equals(row.getString("bindingId"), r.getBindingId())
                    || !Objects.equals(row.getLong("meterEpoch"), r.getMeterEpoch())
                    || !Objects.equals(row.getLong("generation"), r.getGeneration())) return false;
        }
        return byId.isEmpty();
    }

    private void recordUsagePendingDiag(long forwardId, long nodeId, String instanceId, long gen,
                                        String proto, String rid, int pendingCount, long oldestMs, long now) {
        if (diagnostics != null && proto != null) {
            diagnostics.recordFailure("forward", forwardId, nodeId, instanceId, gen, proto, rid,
                    "USAGE_PENDING", null, "等待全代际计量结清后再自动恢复", pendingCount, oldestMs, now);
        }
    }

    private void setCooldownNoPenalty(long forwardId, long nextAllowedAt) {
        backoffs.compute(forwardId, (k, existing) -> {
            BackoffState st = existing == null ? new BackoffState() : existing;
            if (!st.circuitOpen) {
                st.nextAllowedAt = Math.max(st.nextAllowedAt, nextAllowedAt);
            }
            return st;
        });
    }

    private void recordRealFailure(long forwardId, long now, String detail) {
        backoffs.compute(forwardId, (k, existing) -> {
            BackoffState st = existing == null ? new BackoffState() : existing;
            if (st.windowStartedAt == 0L || now - st.windowStartedAt > CIRCUIT_WINDOW_MS) {
                st.windowStartedAt = now;
                st.failuresInWindow = 0;
                st.circuitOpen = false;
            }
            st.consecutiveFailures++;
            st.failuresInWindow++;
            if (st.failuresInWindow >= CIRCUIT_MAX_FAILURES) {
                st.circuitOpen = true;
                st.nextAllowedAt = now + CIRCUIT_OPEN_MS;
                log.warn("普通 nftables 转发 #{} 10分钟内自动恢复连续失败 {} 次，触发熔断暂停自动恢复 10 分钟: {}",
                        forwardId, st.failuresInWindow, detail);
            } else {
                int idx = Math.min(st.consecutiveFailures - 1, BACKOFF_MS.length - 1);
                st.nextAllowedAt = now + BACKOFF_MS[idx];
                log.warn("普通 nftables 转发 #{} 自动恢复失败 (第{}次)，{}ms 后退避重试: {}",
                        forwardId, st.consecutiveFailures, BACKOFF_MS[idx], detail);
            }
            return st;
        });
    }
}
