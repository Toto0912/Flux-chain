package com.admin.service.nft;

import com.admin.common.dto.GostDto;
import com.admin.common.utils.WebSocketServer;
import com.alibaba.fastjson2.JSONObject;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Maintains per-session dual-monotonic clock envelopes for V2 nftables leases
 * and detects panel wall-clock steps (>250ms) to invalidate stale anchors.
 */
@Slf4j
@Component
public class NodeClockSync {

    public static final long PANEL_CLOCK_JUMP_THRESHOLD_MS = 250L;
    public static final long MAX_SAMPLE_AGE_MS = 120_000L;
    public static final long MAX_ENVELOPE_WIDTH_MS = 2_000L;
    public static final long MAX_DIAGNOSTIC_RTT_MS = 2_000L;
    public static final long SKEW_WARN_THRESHOLD_MS = 10_000L;
    // 1000ms minimum integer nftables set timeout + 500ms single netlink commitSlack deduction.
    public static final long MIN_SAFE_BUDGET_MS = 1_500L;
    private static final long WARN_INTERVAL_MS = 600_000L;
    private static final int MAX_ENVELOPES = 512;

    @FunctionalInterface
    public interface SyncTransport {
        GostDto sendClockSync(long nodeId, String wsSessionId, String nftSessionId, String syncId);
    }

    public record Envelope(
            long nodeId,
            String wsSessionId,
            String nftSessionId,
            String instanceId,
            long clockEpoch,
            long monoOffsetMinMs,
            long monoOffsetMaxMs,
            long rttMs,
            long syncedAtPanelMonoMs,
            long panelClockGen
    ) {}

    public record Translation(
            long nodeMonoDeadlineMs,
            long clockEpoch,
            long expectedNodeRemainingMs,
            String instanceId
    ) {}

    private final LongSupplier wallClockMs;
    private final LongSupplier monoClockMs;
    private final SyncTransport transport;

    private final Object anchorLock = new Object();
    private long panelWallAnchorMs;
    private long panelMonoAnchorMs;
    private final AtomicLong panelClockGen = new AtomicLong(1L);

    private final ConcurrentHashMap<String, Envelope> envelopes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> lastSkewWarnAt = new ConcurrentHashMap<>();

    public NodeClockSync() {
        this(System::currentTimeMillis, () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()),
                WebSocketServer::sendClockSync);
    }

    NodeClockSync(LongSupplier wallClockMs, LongSupplier monoClockMs, SyncTransport transport) {
        this.wallClockMs = Objects.requireNonNull(wallClockMs);
        this.monoClockMs = Objects.requireNonNull(monoClockMs);
        this.transport = Objects.requireNonNull(transport);
        this.panelMonoAnchorMs = monoClockMs.getAsLong();
        this.panelWallAnchorMs = wallClockMs.getAsLong();
    }

    static String liveInstance(NodeNftCapabilityRegistry registry, long nodeId, String wsId, String nftId) {
        if (registry == null || wsId == null || nftId == null || !wsId.equals(WebSocketServer.activeSessionId(nodeId))
                || !nftId.equals(WebSocketServer.activeNftSessionId(nodeId))) return null;
        var live = registry.getFreshLive(nodeId, wsId);
        return live == null || live.getInstanceId() == null || live.getInstanceId().isBlank() ? null : live.getInstanceId();
    }

    public long panelWallNowMs() {
        return wallClockMs.getAsLong();
    }

    public long panelMonoNowMs() {
        return monoClockMs.getAsLong();
    }

    public long panelClockGeneration() {
        return panelClockGen.get();
    }

    /**
     * Detects any panel wall-clock jump (>250ms relative to System.nanoTime) and
     * immediately invalidates all cached session clock envelopes.
     */
    public boolean checkPanelClockJump() {
        long pm = monoClockMs.getAsLong();
        long pw = wallClockMs.getAsLong();
        synchronized (anchorLock) {
            long expectedWall = panelWallAnchorMs + (pm - panelMonoAnchorMs);
            long step = pw - expectedWall;
            if (Math.abs(step) > PANEL_CLOCK_JUMP_THRESHOLD_MS) {
                panelWallAnchorMs = pw;
                panelMonoAnchorMs = pm;
                long nextGen = panelClockGen.incrementAndGet();
                envelopes.clear();
                log.warn("检测到面板系统时钟跳变: stepMs={} newGen={}，已作废全部在线节点时钟包络", step, nextGen);
                return true;
            }
        }
        return false;
    }

    public void clearSession(String wsSessionId) {
        if (wsSessionId != null) {
            envelopes.remove(wsSessionId);
        }
    }

    public void invalidateNode(long nodeId) {
        envelopes.values().removeIf(e -> e.nodeId() == nodeId);
    }

    public Envelope currentEnvelope(String wsSessionId) {
        if (wsSessionId == null) return null;
        checkPanelClockJump();
        Envelope env = envelopes.get(wsSessionId);
        if (env == null || env.panelClockGen() != panelClockGen.get()) {
            return null;
        }
        return env;
    }

    /**
     * Executes an explicit NftClockSync RPC bound to the active node session and
     * records the resulting monotonic offset envelope.
     */
    Envelope sync(long nodeId, String wsSessionId, String nftSessionId) {
        return sync(nodeId, wsSessionId, nftSessionId, null);
    }

    public Envelope sync(long nodeId, String wsSessionId, String nftSessionId, String expectedInstance) {
        if (wsSessionId == null || wsSessionId.isBlank() || nftSessionId == null || nftSessionId.isBlank()) {
            return null;
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            checkPanelClockJump();
            long genBefore = panelClockGen.get();
            String syncId = "clk-" + UUID.randomUUID();
            long pm0 = monoClockMs.getAsLong();
            long pw0 = wallClockMs.getAsLong();
            GostDto resp = transport.sendClockSync(nodeId, wsSessionId, nftSessionId, syncId);
            long pm1 = monoClockMs.getAsLong();
            long pw1 = wallClockMs.getAsLong();
            if (checkPanelClockJump() || panelClockGen.get() != genBefore) {
                // Panel clock jumped mid-RPC; retry once with the fresh anchor.
                continue;
            }
            if (resp == null || resp.isUnconfirmed() || !Integer.valueOf(0).equals(resp.getCode())
                    || !(resp.getData() instanceof JSONObject jo) || !jo.getBooleanValue("success")) {
                return null;
            }
            if (!syncId.equals(jo.getString("syncId"))
                    || jo.getLongValue("nodeId") != nodeId
                    || !nftSessionId.equals(jo.getString("sessionId"))) {
                return null;
            }
            String instance = jo.getString("instanceId");
            if (instance == null || instance.isBlank() || (expectedInstance != null && !expectedInstance.equals(instance))
                    || pm1 < pm0 || pm1 - pm0 > MAX_ENVELOPE_WIDTH_MS) {
                return null;
            }
            Long nodeMonoMs = jo.getLong("nodeMonoMs");
            Long clockEpoch = jo.getLong("clockEpoch");
            if (nodeMonoMs == null || nodeMonoMs < 0L || clockEpoch == null || clockEpoch <= 0L) {
                return null;
            }
            long rttMs = Math.max(0L, pm1 - pm0);
            Envelope env = new Envelope(
                    nodeId,
                    wsSessionId,
                    nftSessionId,
                    instance,
                    clockEpoch,
                    nodeMonoMs - pm1,
                    nodeMonoMs - pm0,
                    rttMs,
                    pm1,
                    genBefore
            );
            storeEnvelope(env);
            maybeWarnClockSkew(nodeId, jo.getLong("observedAt"), pw0, pw1, rttMs);
            return env;
        }
        return null;
    }

    /**
     * Refreshes or invalidates the session envelope from a verified V2 lease receipt.
     */
    void observeReceipt(long nodeId, String wsSessionId, String nftSessionId, String expectedInstance,
                        JSONObject receipt, long pm0, long pw0, long pm1, long pw1, long genBefore) {
        if (receipt == null || wsSessionId == null || wsSessionId.isBlank() || pm1 < pm0
                || nftSessionId == null || !nftSessionId.equals(receipt.getString("sessionId"))
                || nodeId != receipt.getLongValue("nodeId") || receipt.getIntValue("leaseVersion") != 2
                || expectedInstance == null || !expectedInstance.equals(receipt.getString("instanceId"))) {
            return;
        }
        if (checkPanelClockJump() || panelClockGen.get() != genBefore) {
            return;
        }
        Long nodeMonoMs = receipt.getLong("nodeMonoMs");
        Long clockEpoch = receipt.getLong("clockEpoch");
        if (nodeMonoMs == null || nodeMonoMs < 0L || clockEpoch == null || clockEpoch <= 0L) {
            return;
        }
        long rttMs = Math.max(0L, pm1 - pm0);
        Envelope existing = envelopes.get(wsSessionId);
        if (rttMs > MAX_DIAGNOSTIC_RTT_MS) {
            // High RTT sample should not widen a clean envelope, but if epoch changed invalidate immediately.
            if (existing != null && existing.clockEpoch() != clockEpoch) {
                envelopes.remove(wsSessionId, existing);
            }
            return;
        }
        Envelope fresh = new Envelope(
                nodeId,
                wsSessionId,
                nftSessionId,
                receipt.getString("instanceId"),
                clockEpoch,
                nodeMonoMs - pm1,
                nodeMonoMs - pm0,
                rttMs,
                pm1,
                genBefore
        );
        storeEnvelope(fresh);
        maybeWarnClockSkew(nodeId, receipt.getLong("observedAt"), pw0, pw1, rttMs);
    }

    /**
     * Translates a panel wall-clock authorization deadline into a conservative
     * node-local monotonic hard deadline (deducting ONLY dual-clock driftBudgetMs;
     * node netlink deducts commitSlack once right before kernel flush).
     * Returns null (fail-closed) if clock sync fails or remaining safe budget is insufficient.
     */
    Translation translateDeadline(long nodeId, String wsSessionId, String nftSessionId,
                                  long panelDeadlineMs, boolean forceSync) {
        return translateDeadline(nodeId, wsSessionId, nftSessionId, panelDeadlineMs, forceSync, null);
    }

    Translation translateDeadline(long nodeId, String wsSessionId, String nftSessionId,
                                  long panelDeadlineMs, boolean forceSync, String expectedInstance) {
        if (wsSessionId == null || nftSessionId == null) return null;
        Envelope env = forceSync ? null : envelopes.get(wsSessionId);
        if (usable(env, nodeId, nftSessionId, expectedInstance)) {
            Translation cached = computeTranslation(env, panelDeadlineMs);
            if (safe(cached)) return cached;
        }
        env = sync(nodeId, wsSessionId, nftSessionId, expectedInstance);
        if (!usable(env, nodeId, nftSessionId, expectedInstance)) return null;
        Translation fresh = computeTranslation(env, panelDeadlineMs);
        return safe(fresh) ? fresh : null;
    }

    private static boolean safe(Translation tx) {
        return tx != null && tx.expectedNodeRemainingMs() >= MIN_SAFE_BUDGET_MS && tx.nodeMonoDeadlineMs() > 0L;
    }

    private boolean usable(Envelope env, long nodeId, String nftSessionId, String expectedInstance) {
        if (env == null || checkPanelClockJump()) return false;
        long age = monoClockMs.getAsLong() - env.syncedAtPanelMonoMs();
        long width = env.monoOffsetMaxMs() - env.monoOffsetMinMs();
        return env.nodeId() == nodeId && env.panelClockGen() == panelClockGen.get()
                && nftSessionId.equals(env.nftSessionId())
                && (expectedInstance == null || expectedInstance.equals(env.instanceId()))
                && age >= 0 && age <= MAX_SAMPLE_AGE_MS && width >= 0 && width <= MAX_ENVELOPE_WIDTH_MS;
    }

    Long ensureClockEpoch(long nodeId, String wsSessionId, String nftSessionId, boolean forceSync, String expectedInstance) {
        if (wsSessionId == null || nftSessionId == null) return null;
        Envelope env = forceSync ? null : envelopes.get(wsSessionId);
        if (!usable(env, nodeId, nftSessionId, expectedInstance)) {
            env = sync(nodeId, wsSessionId, nftSessionId, expectedInstance);
        }
        return usable(env, nodeId, nftSessionId, expectedInstance) ? env.clockEpoch() : null;
    }

    private Translation computeTranslation(Envelope env, long panelDeadlineMs) {
        long pmNow = monoClockMs.getAsLong();
        long pwNow = wallClockMs.getAsLong();
        long remPanelMs = panelDeadlineMs - pwNow;
        if (remPanelMs <= 0L) {
            return null;
        }
        long sampleAgeMs = Math.max(0L, pmNow - env.syncedAtPanelMonoMs());
        long totalHorizonSec = (sampleAgeMs + remPanelMs + 999L) / 1000L;
        // 1000 ppm (1ms per second) covers dual-endpoint crystal oscillator drift.
        long driftBudgetMs = Math.max(1L, totalHorizonSec);
        // Refinement #2: deduct ONLY driftBudgetMs on panel; commitSlack (500ms) is deducted once on node right before flush().
        long nodeMonoDeadlineMs = (pmNow + remPanelMs) + env.monoOffsetMinMs() - driftBudgetMs;
        long nodeMonoUpperNow = pmNow + env.monoOffsetMaxMs();
        long expectedNodeRemainingMs = nodeMonoDeadlineMs - nodeMonoUpperNow;
        return new Translation(nodeMonoDeadlineMs, env.clockEpoch(), expectedNodeRemainingMs, env.instanceId());
    }

    private void storeEnvelope(Envelope env) {
        envelopes.put(env.wsSessionId(), env);
        if (envelopes.size() > MAX_ENVELOPES) {
            long pmNow = monoClockMs.getAsLong();
            long curGen = panelClockGen.get();
            envelopes.entrySet().removeIf(e -> e.getValue().panelClockGen() != curGen
                    || pmNow - e.getValue().syncedAtPanelMonoMs() > MAX_SAMPLE_AGE_MS * 2L);
        }
    }

    private void maybeWarnClockSkew(long nodeId, Long nodeObservedAt, long pw0, long pw1, long rttMs) {
        if (nodeObservedAt == null || nodeObservedAt <= 0L || rttMs > MAX_DIAGNOSTIC_RTT_MS) {
            return;
        }
        long panelMid = pw0 + (pw1 - pw0) / 2L;
        long skewMs = nodeObservedAt - panelMid;
        if (nodeObservedAt < pw0 - SKEW_WARN_THRESHOLD_MS || nodeObservedAt > pw1 + SKEW_WARN_THRESHOLD_MS) {
            long now = wallClockMs.getAsLong();
            Long prev = lastSkewWarnAt.get(nodeId);
            if (prev == null || now - prev >= WARN_INTERVAL_MS) {
                lastSkewWarnAt.put(nodeId, now);
                log.warn("节点 {} 与面板存在墙上时钟偏移: skewMs={} rttMs={}（V2 单调租约已自动免疫）",
                        nodeId, skewMs, rttMs);
            }
        }
    }
}
