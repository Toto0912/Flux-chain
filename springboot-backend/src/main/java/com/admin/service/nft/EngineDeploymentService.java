package com.admin.service.nft;

import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.GostDto;
import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;

@Slf4j
@Service
public class EngineDeploymentService {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineSwitchService switches;


    public static final String PHASE_PLANNED = "PLANNED";
    public static final String PHASE_PREPARED = "PREPARED";
    public static final String PHASE_DOWNSTREAM_READY = "DOWNSTREAM_READY";
    public static final String PHASE_ENTRY_COMMITTED = "ENTRY_COMMITTED";
    public static final String PHASE_CONFIRMED = "CONFIRMED";
    public static final String PHASE_APPLY_UNCONFIRMED = "APPLY_UNCONFIRMED";
    public static final String PHASE_DRAINING = "DRAINING";
    public static final String PHASE_DONE = "DONE";
    public static final String PHASE_FAILED = "FAILED";
    public static final String PHASE_BLOCKED = "BLOCKED";
    public static final String PHASE_ROLLED_BACK = "ROLLED_BACK";

    public static final String CAT_DEFINITE_NOT_APPLIED = "DEFINITE_NOT_APPLIED";
    public static final String CAT_UNCONFIRMED = "UNCONFIRMED";
    public static final String CAT_CLEANUP_PENDING = "CLEANUP_PENDING";

    @Autowired(required = false)
    private EngineOperationMapper operationMapper;

    @Autowired(required = false)
    private EngineOperationNodeMapper operationNodeMapper;

    @Autowired(required = false)
    private EngineOperationCommandMapper operationCommandMapper;

    @Autowired(required = false)
    private EngineOwnerFloorMapper ownerFloorMapper;

    @Autowired(required = false)
    private EngineResourceMapper resourceMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private ForwardChainMapper forwardChainMapper;

    @Autowired(required = false)
    private TunnelMapper tunnelMapper;

    @Autowired(required = false)
    private UserTunnelMapper userTunnelMapper;

    @Autowired(required = false)
    private NodeMapper nodeMapper;

    @Autowired(required = false)
    private ChainPlanCompiler compiler;

    @Autowired(required = false)
    private NodePortReservationService reservationService;

    @Autowired(required = false)
    private EngineAccountingService accountingService;
    @Autowired private LeaseEligibility eligibility;
    @Autowired private NodeNftCapabilityRegistry capabilityRegistry;
    @Autowired private EngineEligibilityService engineGate;

    @Autowired(required = false)
    private NftSchemaHealth schemaHealth;

    @Autowired(required = false)
    private LeaseDiagnosticRegistry leaseDiagnostics;

    @Autowired(required = false)
    private NodeClockSync clockSync;

    @org.springframework.context.annotation.Lazy
    @Autowired private EngineLeaseRecoveryService leaseRecovery;
    @Autowired @org.springframework.context.annotation.Lazy private ChainLeaseRecoveryService chainRecovery;
    @org.springframework.context.annotation.Lazy
    @Autowired(required = false) private EngineLeaseScheduler leaseScheduler;

    // A grant change committed during deployment can be missed by the active-only
    // renewal scan. Re-read after the forward is visible again, after the intent transaction releases its row locks.
    public void recheckForwardDeadline(Forward active) {
        if (active == null || leaseScheduler == null || eligibility == null) return;
        long horizon = System.currentTimeMillis() + EngineLeaseScheduler.QUOTA_LEASE_SECONDS * 1000L;
        try {
            if (eligibility.deadline(active.getUserId(), active.getTunnelId(), horizon) >= horizon) return;
        } catch (RuntimeException e) {
            log.warn("Cannot verify expiry after forward {} activation, scheduling a fresh scan", active.getId(), e);
        }
        leaseScheduler.limitsChanged();
    }

    private volatile NodeClockSync fallbackClockSync;

    private NodeClockSync resolveClockSync() {
        if (clockSync != null) return clockSync;
        if (fallbackClockSync == null) {
            fallbackClockSync = new NodeClockSync();
        }
        return fallbackClockSync;
    }

    int forwardLeaseCapSeconds(long nodeId) {
        return WebSocketServer.supportsNftLeaseV2(nodeId)
                ? EngineLeaseScheduler.QUOTA_LEASE_SECONDS
                : EngineLeaseScheduler.LEGACY_QUOTA_LEASE_SECONDS;
    }

    private record PlanSendResult(GostDto response, long sendStartedWallMs, boolean v2) {}

    private PlanSendResult sendPlanWithClockRetry(long nodeId, String wsSession, String nftSession,
                                                  JSONObject reqPayload, String wsCmd,
                                                  long deadlineMs, int maxLeaseSec, boolean expectActive) {
        return sendPlanWithClockRetry(nodeId, wsSession, nftSession, reqPayload, wsCmd, deadlineMs, maxLeaseSec, expectActive, null);
    }

    private boolean recoveryReady(EngineLeaseRecoveryService.RecoveryProof proof, String opId, long deadline) {
        if (proof == null || opId == null || leaseRecovery == null || eligibility == null) return false;
        EngineOperation op = operationMapper.selectById(opId);
        Forward f = forwardMapper.selectById(proof.forwardId());
        if (op == null || f == null || f.getTunnelId() == null || op.getNewPlan() == null
                || !(PHASE_PLANNED.equals(op.getPhase()) || PHASE_APPLY_UNCONFIRMED.equals(op.getPhase()))) return false;
        Tunnel t = tunnelMapper.selectById(f.getTunnelId());
        Node n = nodeMapper.selectById(proof.nodeId());
        if (n == null || !Boolean.TRUE.equals(n.getNftEnabled()) || "DRAINING".equalsIgnoreCase(n.getNftAdminState())
                || !leaseRecovery.stillValid(proof, f, t, op, JSON.parseObject(op.getNewPlan()))) return false;
        return deadline >= System.currentTimeMillis() + NodeClockSync.MIN_SAFE_BUDGET_MS
                && eligibility.deadline(f.getUserId(), t.getId(), deadline) >= deadline;
    }

    private PlanSendResult sendPlanWithClockRetry(long nodeId, String wsSession, String nftSession,
                                                   JSONObject reqPayload, String wsCmd,
                                                   long deadlineMs, int maxLeaseSec, boolean expectActive,
                                                   EngineLeaseRecoveryService.RecoveryProof proof) {
        boolean v2 = WebSocketServer.supportsNftLeaseV2(nodeId);
        if (proof != null && (!v2 || nodeId != proof.nodeId() || !proof.wsSession().equals(wsSession)
                || !proof.nftSession().equals(nftSession))) {
            return new PlanSendResult(switchError("自动恢复会话已变化"), System.currentTimeMillis(), true);
        }
        reqPayload.put("leaseSeconds", maxLeaseSec);
        reqPayload.put("leaseUntil", deadlineMs);
        if (!v2) {
            long started = System.currentTimeMillis();
            GostDto resp = sendWithSession(nodeId, wsSession, reqPayload, wsCmd, "nftPlanV1");
            return new PlanSendResult(resp, started, false);
        }
        NodeClockSync sync = resolveClockSync();
        String expectedInstance = NodeClockSync.liveInstance(capabilityRegistry, nodeId, wsSession, nftSession);
        if (expectedInstance == null) {
            return new PlanSendResult(switchError("无法核实当前节点实例，暂不下发 V2 租约"), sync.panelWallNowMs(), true);
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            if (expectActive) {
                NodeClockSync.Translation tx = sync.translateDeadline(nodeId, wsSession, nftSession, deadlineMs, attempt > 0, expectedInstance);
                if (tx == null) {
                    GostDto failed = new GostDto();
                    failed.setCode(1);
                    failed.setMsg("节点 V2 单调时钟同步失败或剩余授权预算不足");
                    failed.setErrorKind("CLOCK_SYNC_FAILED");
                    failed.setData(JSONObject.of("success", false, "failureCode", "CLOCK_SYNC_FAILED",
                            "errorCategory", CAT_DEFINITE_NOT_APPLIED, "message", failed.getMsg()));
                    return new PlanSendResult(failed, sync.panelWallNowMs(), true);
                }
                reqPayload.put("leaseVersion", 2);
                reqPayload.put("nodeMonoDeadlineMs", tx.nodeMonoDeadlineMs());
                reqPayload.put("clockEpoch", tx.clockEpoch());
            } else {
                Long epoch = sync.ensureClockEpoch(nodeId, wsSession, nftSession, attempt > 0, expectedInstance);
                if (epoch == null) {
                    GostDto failed = new GostDto();
                    failed.setCode(1);
                    failed.setMsg("节点 V2 单调时钟同步失败");
                    failed.setErrorKind("CLOCK_SYNC_FAILED");
                    failed.setData(JSONObject.of("success", false, "failureCode", "CLOCK_SYNC_FAILED",
                            "errorCategory", CAT_DEFINITE_NOT_APPLIED, "message", failed.getMsg()));
                    return new PlanSendResult(failed, sync.panelWallNowMs(), true);
                }
                reqPayload.put("leaseVersion", 2);
                reqPayload.put("clockEpoch", epoch);
                reqPayload.remove("nodeMonoDeadlineMs");
            }
            if (proof != null && (!proof.instanceId().equals(expectedInstance)
                    || !recoveryReady(proof, reqPayload.getString("operationId"), deadlineMs))) {
                GostDto changed = switchError("自动恢复审核依据或授权已变化");
                changed.setErrorKind("RECOVERY_CHANGED");
                return new PlanSendResult(changed, sync.panelWallNowMs(), true);
            }
            long pw0 = sync.panelWallNowMs();
            if (!expectedInstance.equals(NodeClockSync.liveInstance(capabilityRegistry, nodeId, wsSession, nftSession))) {
                return new PlanSendResult(switchError("节点实例已变更，请重新核实"), pw0, true);
            }
            GostDto resp = sendWithSession(nodeId, wsSession, reqPayload, wsCmd, "nftPlanV1");
            if (resp != null && !resp.isUnconfirmed() && resp.getData() instanceof JSONObject jo) {
                if ("CLOCK_EPOCH_STALE".equals(jo.getString("failureCode")) && attempt == 0
                        && expectedInstance.equals(jo.getString("instanceId"))) {
                    sync.invalidateNode(nodeId);
                    continue;
                }
                if (jo.getBooleanValue("success") && (!expectedInstance.equals(jo.getString("instanceId"))
                        || !Objects.equals(reqPayload.getLong("clockEpoch"), jo.getLong("clockEpoch"))
                        || (expectActive && !withinRequestedLease(jo, pw0, deadlineMs, maxLeaseSec)))) {
                    resp.setUnconfirmed(true);
                }
            }
            return new PlanSendResult(resp, pw0, true);
        }
        GostDto failed = new GostDto();
        failed.setCode(1);
        failed.setMsg("节点时钟代次连续变化，请稍后重试");
        failed.setErrorKind("CLOCK_EPOCH_STALE");
        failed.setData(JSONObject.of("success", false, "failureCode", "CLOCK_EPOCH_STALE",
                "errorCategory", CAT_DEFINITE_NOT_APPLIED, "message", failed.getMsg()));
        return new PlanSendResult(failed, sync.panelWallNowMs(), true);
    }

    @org.springframework.context.annotation.Lazy
    @Autowired
    private com.admin.service.impl.ForwardServiceImpl ordinaryServices;

    @org.springframework.context.annotation.Lazy
    @Autowired
    private com.admin.service.impl.ForwardChainServiceImpl chainServices;

    static boolean containsNode(ForwardChain chain, long nodeId, boolean exitOnly) {
        if (!exitOnly && Objects.equals(chain.getInNodeId(), nodeId)) return true;
        if (chain.getHopsJson() == null || chain.getHopsJson().isBlank()) return false;
        var hops = JSON.parseArray(chain.getHopsJson(), com.admin.common.dto.ForwardChainDto.Hop.class);
        if (hops == null || hops.isEmpty()) return false;
        for (int i = exitOnly ? hops.size() - 1 : 0; i < hops.size(); i++) {
            var hop = hops.get(i);
            if (hop != null && hop.getNodeIds() != null && hop.getNodeIds().contains(nodeId)) return true;
        }
        return false;
    }

    @Autowired(required = false)
    private org.springframework.transaction.support.TransactionTemplate transaction;

    private void deleteConfirmedResources(QueryWrapper<EngineResource> filter) {
        commitState(() -> {
            List<EngineResource> retired = resourceMapper.selectList(filter);
            if (reservationService != null) reservationService.protectRetiredPorts(retired);
            List<String> bindings = retired.stream()
                    .map(EngineResource::getBindingId).filter(Objects::nonNull).distinct().toList();
            resourceMapper.delete(filter);
            if (accountingService != null && !bindings.isEmpty())
                accountingService.settleRetiredBindings(bindings);
        });
    }

    private void commitState(Runnable writes) {
        if (transaction == null) writes.run();
        else transaction.executeWithoutResult(tx -> writes.run());
    }

    private record PreparedForward(EngineUsageBinding binding, List<Map<String,Object>> items, String digest, String intentToken) {}
    private static final class PreparationConflict extends RuntimeException {
        PreparationConflict(String message) { super(message); }
    }

    public record OwnerAuditRow(
            String resourceId,
            String transport,
            long generation,
            long meterEpoch,
            String bindingId,
            String state,
            boolean fenced,
            boolean leased,
            String pauseReason,
            long policyEpoch,
            boolean pendingIntent,
            int pendingUsageCount,
            long oldestPendingAgeMs,
            boolean hasCounterGap,
            long lastSeq,
            long ackedSeq,
            boolean settled,
            boolean finalizedFlag
    ) {}

    public record OwnerAuditResult(
            boolean ok,
            String instanceId,
            long policyEpoch,
            int totalPendingUsage,
            long oldestPendingAgeMs,
            boolean anyCounterGap,
            boolean anyUnsettled,
            boolean anyPendingIntent,
            List<OwnerAuditRow> resources,
            String error
    ) {}

    public boolean isEngineOpProtectedFromPauseCleanup(String opId) {
        if (operationMapper == null || opId == null || opId.isBlank()) return false;
        EngineOperation op = operationMapper.selectById(opId);
        if (op == null || op.getPhase() == null) return false;
        return List.of(PHASE_PLANNED, PHASE_PREPARED, PHASE_DOWNSTREAM_READY,
                PHASE_ENTRY_COMMITTED, PHASE_APPLY_UNCONFIRMED, PHASE_CONFIRMED).contains(op.getPhase());
    }

    public boolean isAutoRecoverOp(String opId) {
        if (operationMapper == null || opId == null || opId.isBlank()) return false;
        EngineOperation op = operationMapper.selectById(opId);
        return op != null && "auto_recover".equals(op.getOperationKind());
    }

    public void raiseOwnerPolicyFloor(String ownerKind, long ownerId, long minPolicyEpoch) {
        if (ownerFloorMapper == null || ownerKind == null || minPolicyEpoch <= 0L) return;
        commitState(() -> bumpOwnerFloor(ownerKind, ownerId, 0L, minPolicyEpoch, System.currentTimeMillis()));
    }

    private static boolean ownerMatches(JSONObject data, String kind, long id) {
        JSONObject owner = data.getJSONObject("owner");
        return owner != null && kind.equals(owner.getString("kind")) && Objects.equals(owner.getLong("id"), id);
    }

    static boolean completeAudit(JSONObject receipt, JSONObject audit) {
        JSONArray resources = audit.getJSONArray("resources"), readback = receipt.getJSONArray("resourceResults");
        if (resources == null || readback == null || resources.isEmpty() || resources.size() != readback.size()
                || resources.size() != receipt.getIntValue("totalCount") || audit.getLongValue("policyEpoch") <= 0
                || !(audit.get("totalPendingUsage") instanceof Number) || !(audit.get("oldestPendingAgeMs") instanceof Number)
                || !(audit.get("anyUnsettled") instanceof Boolean) || !(audit.get("anyCounterGap") instanceof Boolean)
                || !(audit.get("anyPendingIntent") instanceof Boolean)) return false;
        Map<String, JSONObject> verified = new HashMap<>();
        for (int i = 0; i < readback.size(); i++) {
            JSONObject r = readback.getJSONObject(i);
            if (r == null || !Boolean.TRUE.equals(r.get("verified")) || !Boolean.TRUE.equals(r.get("present"))
                    || r.getBooleanValue("pendingIntent") || r.getString("reason") != null || r.getString("resourceId") == null
                    || verified.put(r.getString("resourceId"), r) != null) return false;
        }
        long latest = 0;
        for (int i = 0; i < resources.size(); i++) {
            JSONObject r = resources.getJSONObject(i);
            if (r == null) return false;
            JSONObject checked = verified.remove(r.getString("resourceId"));
            if (checked == null || r.getIntValue("token") <= 0 || r.getIntValue("token") != checked.getIntValue("token")
                    || r.getLongValue("generation") != checked.getLongValue("generation")
                    || r.getLongValue("policyEpoch") != checked.getLongValue("policyEpoch")
                    || !Objects.equals(r.get("state"), checked.get("state"))
                    || !Objects.equals(r.get("pauseReason"), checked.get("pauseReason"))
                    || !Objects.equals(r.get("fenced"), checked.get("fenced"))
                    || !(r.get("leased") instanceof Boolean) || !(r.get("fenced") instanceof Boolean)
                    || !(r.get("hasCounterGap") instanceof Boolean) || !(r.get("settled") instanceof Boolean)
                    || !(r.get("lastSeq") instanceof Number) || !(r.get("ackedSeq") instanceof Number)
                    || !(r.get("pendingUsageCount") instanceof Number) || !(r.get("oldestPendingAgeMs") instanceof Number)) return false;
            latest = Math.max(latest, r.getLongValue("generation"));
        }
        return verified.isEmpty() && latest > 0 && receipt.getLongValue("observedRevision") == latest;
    }

    /**
     * Independent owner-level node audit for Stage 3 ordinary-forward auto-recovery.
     * Triggers synchronous pre-inspect counter sampling (sampleBeforeInspect=true) and
     * aggregates ALL local generations/protocols (active, draining, paused, prepared)
     * without rejecting draining rows like checkInspection does.
     */
    public OwnerAuditResult inspectOwnerForRecovery(long nodeId, String ownerKind, long ownerId) {
        String wsSession = WebSocketServer.activeSessionId(nodeId);
        String nftSession = WebSocketServer.activeNftSessionId(nodeId);
        if (wsSession == null || nftSession == null) {
            return new OwnerAuditResult(false, null, 0L, 0, 0L, false, true, false, List.of(), "NODE_OFFLINE");
        }
        String opId = "op-audit-" + ownerKind + "-" + ownerId + "-" + System.currentTimeMillis();
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", opId);
        req.put("action", "inspect");
        req.put("kind", "InspectPlan");
        req.put("nodeId", nodeId);
        req.put("sessionId", nftSession);
        req.put("owner", Map.of("kind", ownerKind, "id", ownerId));
        req.put("ownerFilter", Map.of("kind", ownerKind, "id", ownerId));
        req.put("sampleBeforeInspect", true);

        GostDto resp = WebSocketServer.withProbeSessions(Map.of(nodeId, wsSession),
                () -> WebSocketServer.send_msg(nodeId, req, "NftInspectPlan", "nftPlanV1"));
        if (!Objects.equals(nftSession, WebSocketServer.activeNftSessionId(nodeId))
                || !Objects.equals(wsSession, WebSocketServer.activeSessionId(nodeId))
                || resp == null || resp.isUnconfirmed() || !Integer.valueOf(0).equals(resp.getCode())
                || !(resp.getData() instanceof JSONObject d)) {
            return new OwnerAuditResult(false, null, 0L, 0, 0L, false, true, false, List.of(), "INSPECT_UNCONFIRMED");
        }
        if (!Objects.equals(opId, d.getString("operationId"))
                || !Objects.equals(nftSession, d.getString("sessionId"))
                || d.getLongValue("nodeId") != nodeId
                || !"INSPECTED".equals(d.getString("phase")) || !"inspect".equals(d.getString("action"))
                || !Boolean.TRUE.equals(d.get("success")) || !Boolean.TRUE.equals(d.get("complete"))
                || d.getString("failureCode") != null || d.getString("nextCursor") != null
                || !ownerMatches(d, ownerKind, ownerId) || !sameInstance(nodeId, wsSession, d)
                || !WebSocketServer.supportsNftLeaseV2(nodeId)
                || d.getString("actualDigest") == null || !d.getString("actualDigest").matches("sha256:[a-f0-9]{64}")) {
            return new OwnerAuditResult(false, d.getString("instanceId"), 0L, 0, 0L, false, true, false, List.of(), "INSPECT_IDENTITY_MISMATCH");
        }
        JSONObject audit = d.getJSONObject("ownerAudit");
        if (audit == null || !ownerMatches(audit, ownerKind, ownerId) || !Boolean.TRUE.equals(audit.get("sampled"))
                || !completeAudit(d, audit)) {
            return new OwnerAuditResult(false, d.getString("instanceId"), 0L, 0, 0L, false, true, false, List.of(), "AUDIT_NOT_SAMPLED");
        }
        List<OwnerAuditRow> rows = new ArrayList<>();
        JSONArray arr = audit.getJSONArray("resources");
        if (arr != null) {
            for (int i = 0; i < arr.size(); i++) {
                JSONObject r = arr.getJSONObject(i);
                if (r == null) continue;
                rows.add(new OwnerAuditRow(
                        r.getString("resourceId"),
                        r.getString("transport"),
                        r.getLongValue("generation"),
                        r.getLongValue("meterEpoch"),
                        r.getString("bindingId"),
                        r.getString("state"),
                        r.getBooleanValue("fenced"),
                        r.getBooleanValue("leased"),
                        r.getString("pauseReason"),
                        r.getLongValue("policyEpoch"),
                        r.getBooleanValue("pendingIntent"),
                        r.getIntValue("pendingUsageCount"),
                        r.getLongValue("oldestPendingAgeMs"),
                        r.getBooleanValue("hasCounterGap"),
                        r.getLongValue("lastSeq"),
                        r.getLongValue("ackedSeq"),
                        r.getBooleanValue("settled"),
                        r.getBooleanValue("finalized")
                ));
            }
        }
        return new OwnerAuditResult(
                true,
                d.getString("instanceId"),
                audit.getLongValue("policyEpoch"),
                audit.getIntValue("totalPendingUsage"),
                audit.getLongValue("oldestPendingAgeMs"),
                audit.getBooleanValue("anyCounterGap"),
                audit.getBooleanValue("anyUnsettled"),
                audit.getBooleanValue("anyPendingIntent"),
                rows,
                null
        );
    }

    /**
     * Controlled ordinary-forward auto-recovery using atomic T1 (prepare) ->
     * off-TX V2 RPC -> atomic T2 (confirm) or atomic T3 (safe rollback).
     */
    public R autoRecoverOrdinaryForward(Forward forward, Tunnel tunnel, Node inNode,
                                        com.admin.service.ForwardIntentService intents,
                                        UserTunnel grant,
                                        com.admin.service.ForwardIntentService.End end, EngineLeaseRecoveryService.RecoveryProof proof) {
        if (forward == null || tunnel == null || inNode == null || operationMapper == null || intents == null) {
            return R.err("自动恢复参数不完整");
        }
        if (!Objects.equals(forward.getStatus(), 1) || !"nftables".equals(forward.getEffectiveEngine())) {
            return R.err(409, "规则当前状态不允许自动恢复");
        }
        if (transaction == null || eligibility == null || accountingService == null || reservationService == null
                || leaseRecovery == null || !Objects.equals(inNode.getId(), tunnel.getInNodeId())
                || !leaseRecovery.stillValid(proof, forward, tunnel, null, null)) {
            return R.err(409, "POLICY_CHANGED_DURING_RECOVERY");
        }
        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForForward();
            if (schemaErr != null) return R.err(schemaErr);
        }
        long now = System.currentTimeMillis();
        ChainPlanCompiler.ForwardInputs inputs;
        try {
            inputs = compiler.prepareForward(forward, tunnel);
        } catch (IllegalArgumentException e) {
            return R.err(e.getMessage());
        }
        if (awaitingConfirmation("forward", forward.getId())) return R.err(202, "前次操作尚待确认");
        int leaseCap = forwardLeaseCapSeconds(inNode.getId());
        long leaseCapMs = leaseCap * 1000L;
        long deadline = eligibility.deadline(forward.getUserId(), tunnel.getId(), now + leaseCapMs);
        if (deadline < now + NodeClockSync.MIN_SAFE_BUDGET_MS) {
            return R.err(409, "账号或隧道授权无效、流量已用尽或已绑定限速规则");
        }

        long previousDesired = Objects.requireNonNullElse(forward.getDesiredRev(), 0L);
        long previousEpoch = Objects.requireNonNullElse(forward.getPolicyEpoch(), 0L);
        long baseRev = Math.max(previousDesired, Objects.requireNonNullElse(forward.getConfirmedRev(), 0L));
        long[] revEpoch = nextRevisionAndEpoch("forward", forward.getId(), baseRev, forward.getPolicyEpoch(), true, now);
        long nextRev = revEpoch[0];
        long policyEpoch = revEpoch[1];
        long confirmedRev = Objects.requireNonNullElse(forward.getConfirmedRev(), 0L);
        String opId = "op-fwd-" + forward.getId() + "-" + nextRev;
        String action = "activate";
        String wsCmd = "NftActivatePlan";
        Long grantId = grant != null && grant.getId() != null ? grant.getId().longValue() : null;
        final long expectedRevision = confirmedRev;
        String wsSessionId = proof.wsSession();
        String nftSessionId = proof.nftSession();
        String commandId = opId + ":" + inNode.getId() + ":" + action + ":0";
        List<String> priorResourceIds = listResourceIds("forward", forward.getId(), inNode.getId());

        // Atomic local transaction T1: lock user + verify quota + 1->-3 + forward_operation(engine_op_id)
        // + port reservation + desired_rev/policy_epoch + binding + engine_operation(PLANNED, auto_recover) + unconfirmed resources.
        java.util.function.Supplier<PreparedForward> prepareT1 = () -> {
            String intentToken = intents.beginWithEngineOp(forward, tunnel, grant, end, forward, opId);
            if (intentToken == null || !leaseRecovery.stillValid(proof, forwardMapper.selectById(forward.getId()),
                    tunnelMapper.selectById(tunnel.getId()), null, null)) {
                throw new PreparationConflict("转发状态、授权或并发操作已变更，放弃自动恢复");
            }
            if (!reservationService.reservePorts("forward", forward.getId(), opId,
                    Map.of(inNode.getId(), List.of(forward.getInPort())), "PREPARING")) {
                throw new PreparationConflict("PORT_IN_USE: " + DisplayNames.node(inNode) + "端口 " + forward.getInPort() + " 已被预留");
            }
            if (forwardMapper != null && forwardMapper.update(null, new UpdateWrapper<Forward>()
                    .eq("id", forward.getId()).eq("status", -3)
                    .eq("desired_rev", previousDesired).eq("policy_epoch", previousEpoch)
                    .set("desired_rev", nextRev).set("policy_epoch", policyEpoch)) != 1) {
                throw new PreparationConflict("规则版本已变化，放弃自动恢复");
            }
            EngineUsageBinding binding = accountingService.createBinding("forward", forward.getId(), forward.getId(),
                    forward.getUserId().longValue(), grantId, tunnel.getId(), inNode.getId(),
                    tunnel.getTrafficRatio(), tunnel.getFlow(), null);
            if (binding == null || binding.getBindingId() == null) throw new PreparationConflict("创建计量绑定失败");
            List<Map<String, Object>> items = compiler.compileOrdinaryForwardItems(
                    forward, inputs, grantId, nextRev, now, binding.getBindingId(), leaseCap);

            String oldPlanJson = snapshotOwnerResourcesJson("forward", forward.getId());
            String newPlanJson = canonicalItems(items);
            Forward desiredSnap = new Forward();
            org.springframework.beans.BeanUtils.copyProperties(forward, desiredSnap);
            desiredSnap.setStatus(1);
            desiredSnap.setDesiredRev(nextRev);
            desiredSnap.setPolicyEpoch(policyEpoch);
            JSONObject stored = JSONObject.of("items", items, "nodeId", inNode.getId(), "forward", desiredSnap);
            stored.put("sourceInstance", proof.instanceId());
            stored.put("sourceEpoch", proof.policyEpoch());
            stored.put("sourceRule", proof.ruleKey());
            stored.put("sourceInventory", proof.inventoryKey());
            String reqDigest = computeDigestSha256(action + "|" + nextRev + "|" + policyEpoch + "|" + newPlanJson);

            EngineOperation op = new EngineOperation();
            op.setOpId(opId);
            op.setOwnerKind("forward");
            op.setOwnerId(forward.getId());
            op.setRev(nextRev);
            op.setExpectedRev(expectedRevision);
            op.setPolicyEpoch(policyEpoch);
            op.setOperationKind("auto_recover");
            op.setPhase(PHASE_PLANNED);
            op.setRequestDigest(reqDigest);
            op.setIdempotencyKey(opId + ":" + action);
            op.setAttemptCount(1);
            op.setOldPlan(oldPlanJson);
            op.setNewPlan(stored.toJSONString());
            op.setUpdatedAt(now);
            operationMapper.insert(op);
            if (operationNodeMapper != null) {
                EngineOperationNode opNode = new EngineOperationNode();
                opNode.setOpId(opId);
                opNode.setNodeId(inNode.getId());
                opNode.setSessionId(wsSessionId);
                opNode.setPhase(PHASE_PLANNED);
                opNode.setAck(false);
                opNode.setRetryCount(0);
                opNode.setUpdatedAt(now);
                operationNodeMapper.insert(opNode);
            }
            recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest, PHASE_PLANNED, null, null, 1, 0L, null, now);
            upsertEngineResources("forward", forward.getId(), inNode.getId(), items, nextRev, policyEpoch,
                    "unconfirmed", opId, binding.getBindingId(), 0, now);
            return new PreparedForward(binding, items, reqDigest, intentToken);
        };

        PreparedForward prepared;
        try {
            R result = intents.prepareAutoRecovery(forward.getId(), () -> transaction.execute(tx -> prepareT1.get()));
            if (result.getCode() != 0) return result;
            prepared = (PreparedForward) result.getData();
        } catch (PreparationConflict ex) {
            return R.err(409, ex.getMessage());
        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException ex) {
            log.error("Preparing nft forward {} auto_recover failed before RPC", forward.getId(), ex);
            return R.err("自动恢复准备事务失败");
        }

        try {
            EngineUsageBinding binding = prepared.binding();
            var items = prepared.items();
            String reqDigest = prepared.digest();
            String intentToken = prepared.intentToken();
            List<String> expectedRids = extractResourceIds(items);
            forward.setDesiredRev(nextRev);
            forward.setPolicyEpoch(policyEpoch);

            // Network RPC strictly outside DB transactions.
            JSONObject reqPayload = buildPlanPayload(opId, commandId, action, "0", "ActivatePlan",
                    inNode.getId(), nftSessionId, "forward", forward.getId(),
                    confirmedRev, nextRev, policyEpoch, reqDigest, leaseCap, items);
            PlanSendResult sendResult = sendPlanWithClockRetry(inNode.getId(), wsSessionId, nftSessionId,
                    reqPayload, wsCmd, deadline, leaseCap, true, proof);
            GostDto resp = sendResult.response();
            Outcome outcome = classifyOutcome(resp, expectedRids, true, true, leaseCap);

            if (outcome.status == OutcomeStatus.UNCONFIRMED) {
                String errMsg = outcome.message;
                markOperationOutcome(opId, inNode.getId(), PHASE_APPLY_UNCONFIRMED, CAT_UNCONFIRMED, false, errMsg, null, now + 1000L, 1);
                recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                        PHASE_APPLY_UNCONFIRMED, outcome.failureCode, CAT_UNCONFIRMED, 1, now + 1000L, resp, now);
                if (reservationService != null) {
                    reservationService.updatePhaseByReservationId(opId, "UNCONFIRMED");
                }
                fenceCancelledRecovery(forward.getId(), inNode.getId(), expectedRids, nextRev, policyEpoch);
                return R.err(202, "自动恢复内核结果待核实：" + errMsg);
            }

            if (outcome.status == OutcomeStatus.FAILED) {
                // Atomic T3: clean engine artifacts and conditionally restore status/policy_epoch ONLY if no concurrent revocation occurred!
                java.util.function.BooleanSupplier rollbackEngine = () -> {
                    accountingService.freezeBinding(binding.getBindingId());
                    if (resourceMapper != null) {
                        QueryWrapper<EngineResource> q = new QueryWrapper<EngineResource>()
                                .eq("op_id", opId).eq("owner_kind", "forward").eq("owner_id", forward.getId()).eq("state", "unconfirmed");
                        List<String> bindings = resourceMapper.selectList(q).stream()
                                .map(EngineResource::getBindingId).filter(Objects::nonNull).distinct().toList();
                        resourceMapper.delete(q);
                        if (accountingService != null && !bindings.isEmpty()) accountingService.settleRetiredBindings(bindings);
                    }
                    markOperationOutcome(opId, inNode.getId(), PHASE_FAILED, CAT_DEFINITE_NOT_APPLIED, false, outcome.message, null, 0L, 1);
                    recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                            PHASE_FAILED, outcome.failureCode, CAT_DEFINITE_NOT_APPLIED, 1, 0L, resp, now);
                    if (reservationService != null) {
                        reservationService.releaseByReservationId(opId);
                    }
                    return true;
                };
                if (!intents.rollbackFailedAutoRecover(forward, tunnel, grant, intentToken, nextRev, policyEpoch, previousEpoch, rollbackEngine)) {
                    return R.err(409, "POLICY_CHANGED_DURING_RECOVERY");
                }
                if ("RECOVERY_CHANGED".equals(outcome.failureCode)) return R.err(409, "POLICY_CHANGED_DURING_RECOVERY");
                return R.err(outcome.message);
            }

            // Atomic T2: verify token/status=-3/policy_epoch/quota + confirm engine_operation + active resources + status -3->1 + delete forward_operation.
            JSONObject respData = resp != null && resp.getData() instanceof JSONObject jo ? jo : null;
            int confirmedLeaseSec = remainingSeconds(respData, sendResult.sendStartedWallMs(), deadline, leaseCap, true);
            boolean committed;
            try {
                committed = intents.finishAutoRecover(forward, tunnel, grant, intentToken, nextRev, policyEpoch, () -> {
                    if (forwardMapper != null && forwardMapper.update(null, new UpdateWrapper<Forward>()
                            .eq("id", forward.getId()).eq("status", -3)
                            .eq("desired_rev", nextRev).eq("policy_epoch", policyEpoch)
                            .set("forward_engine", "nftables").set("effective_engine", "nftables")
                            .set("confirmed_rev", nextRev).set("status", 1)
                            .set("updated_time", System.currentTimeMillis())) != 1) {
                        return false;
                    }
                    upsertEngineResources("forward", forward.getId(), inNode.getId(), items, nextRev, policyEpoch,
                            "active", opId, binding.getBindingId(),
                            confirmedLeaseSec, sendResult.sendStartedWallMs());
                    drainOlderForwards(forward.getId(), nextRev, System.currentTimeMillis());
                    reservationService.updatePhaseByReservationId(opId, "ACTIVE");
                    recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                            PHASE_CONFIRMED, null, null, 1, 0L, resp, System.currentTimeMillis());
                    markOperationOutcome(opId, inNode.getId(), PHASE_CONFIRMED, null, true, null, outcome.actualDigest, 0L, 1);
                    return true;
                });
            } catch (RuntimeException e) {
                log.warn("Auto-recover T2 failed for forward {}, handing off to reconciler", forward.getId(), e);
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_UNCONFIRMED, "自动恢复事务待核实", System.currentTimeMillis() + 1000L, 1, System.currentTimeMillis());
                return R.err(202, "等待自动恢复状态核实");
            }

            if (!committed) {
                // Concurrent admin pause, delete, or quota exhaustion won the race: hand off immediately to EngineReconciler for high-epoch fence & cleanup.
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_UNCONFIRMED, "自动恢复期间发生撤权或策略变更，等待围栏回收",
                        System.currentTimeMillis(), 1, System.currentTimeMillis());
                fenceCancelledRecovery(forward.getId(), inNode.getId(), expectedRids, nextRev, policyEpoch);
                return R.err(409, "POLICY_CHANGED_DURING_RECOVERY");
            }

            forward.setEffectiveEngine("nftables");
            forward.setConfirmedRev(nextRev);
            forward.setStatus(1);
            if (leaseDiagnostics != null) {
                leaseDiagnostics.clearOwner("forward", forward.getId());
            }
            // Best-effort retirement of older generations WITHOUT touching active port reservations.
            recheckForwardDeadline(forward);
            List<String> retireOld = new ArrayList<>();
            Set<String> newSet = new HashSet<>(expectedRids);
            for (String oldRid : priorResourceIds) {
                if (!newSet.contains(oldRid)) retireOld.add(oldRid);
            }
            if (!retireOld.isEmpty()) {
                try {
                    retireForwardResources(forward.getId(), inNode.getId(), retireOld, false, false);
                } catch (RuntimeException ignored) {
                    // Handled asynchronously by reconcileDraining.
                }
            }
            return R.ok(JSONObject.of("opId", opId, "revision", nextRev, "phase", PHASE_CONFIRMED));
        } finally {
            intents.release(forward.getId());
        }
    }

    public R deployOrdinaryForward(Forward forward, Tunnel tunnel, Node inNode, String opKind) {
        if (forward == null || tunnel == null || inNode == null || operationMapper == null) {
            return R.err("部署参数不完整");
        }
        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForForward();
            if (schemaErr != null) return R.err(schemaErr);
        }
        long now = System.currentTimeMillis();
        // Reject invalid endpoints before allocating a revision or looking up an operation.
        ChainPlanCompiler.ForwardInputs inputs;
        try {
            inputs = compiler.prepareForward(forward, tunnel);
        } catch (IllegalArgumentException e) {
            return R.err(e.getMessage());
        }
        if (awaitingConfirmation("forward",forward.getId())) return R.err(202, "前次操作尚待确认");
        int leaseCap = forwardLeaseCapSeconds(inNode.getId());
        long leaseCapMs = leaseCap * 1000L;
        long minLeadMs = WebSocketServer.supportsNftLeaseV2(inNode.getId()) ? NodeClockSync.MIN_SAFE_BUDGET_MS : 1000L;
        long deadline = eligibility == null ? now + leaseCapMs : eligibility.deadline(forward.getUserId(), tunnel.getId(), now + leaseCapMs);
        if (deadline < now + minLeadMs) return R.err(409,"账号或隧道授权无效、流量已用尽或已绑定限速规则");
        long previousEpoch = Objects.requireNonNullElse(forward.getPolicyEpoch(),0L);
        long baseRev = Math.max(forward.getDesiredRev() == null ? 0L : forward.getDesiredRev(),
                forward.getConfirmedRev() == null ? 0L : forward.getConfirmedRev());
        long[] revEpoch = nextRevisionAndEpoch("forward", forward.getId(),
                baseRev, forward.getPolicyEpoch(), true, now);
        long nextRev = revEpoch[0];
        long policyEpoch = revEpoch[1];
        // The revision floor belongs to the destination node, not the tunnel.
        long confirmedRev = forward.getConfirmedRev() == null ? 0L : forward.getConfirmedRev();
        if (confirmedRev > 0 && resourceMapper != null && resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                .eq("owner_kind","forward").eq("owner_id",forward.getId())
                .eq("node_id",inNode.getId()).eq("generation",confirmedRev)) == 0) confirmedRev = 0;
        String opId = "op-fwd-" + forward.getId() + "-" + nextRev;
        boolean paused = Objects.equals(forward.getStatus(), 0);
        String action = paused ? "prepare" : "activate";
        String wsCmd = paused ? "NftPreparePlan" : "NftActivatePlan";

        Long userTunnelId = null;
        if (userTunnelMapper != null && forward.getUserId() != null && tunnel.getId() != null) {
            UserTunnel ut = userTunnelMapper.selectOne(new QueryWrapper<UserTunnel>()
                    .eq("user_id", forward.getUserId())
                    .eq("tunnel_id", tunnel.getId())
                    .last("LIMIT 1"));
            if (ut != null && ut.getId() != null) {
                userTunnelId = ut.getId().longValue();
            }
        }

        final Long grantId=userTunnelId;
        final long expectedRevision=confirmedRev;
        String wsSessionId = WebSocketServer.activeSessionId(inNode.getId());
        String nftSessionId = WebSocketServer.activeNftSessionId(inNode.getId());
        String commandId = opId + ":" + inNode.getId() + ":" + action + ":0";
        // Commit all local prerequisites before sending a command. Never hold SQL locks across the RPC.
        java.util.function.Supplier<PreparedForward> prepare = () -> {
            if (reservationService != null) {
                Map<Long, Collection<Integer>> portMap = Map.of(inNode.getId(), List.of(forward.getInPort()));
                if (!reservationService.reservePorts("forward", forward.getId(), opId, portMap, "PREPARING")) {
                    throw new PreparationConflict("PORT_IN_USE: " + DisplayNames.node(inNode) + "端口 " + forward.getInPort() + " 已被预留");
                }
            }
            if (forwardMapper != null && forwardMapper.update(null, new UpdateWrapper<Forward>()
                    .eq("id", forward.getId()).eq("desired_rev", Objects.requireNonNullElse(forward.getDesiredRev(),0L))
                    .eq("policy_epoch",previousEpoch)
                    .set("desired_rev", nextRev).set("policy_epoch", policyEpoch)) != 1) {
                if (reservationService != null) reservationService.releaseByReservationId(opId);
                throw new PreparationConflict("规则版本已变化，请重新加载");
            }
            boolean handedOver = forwardMapper != null && "migrate_to_nft".equals(opKind)
                    && forwardMapper.handOverToNft(forward.getId()) == 1;
            EngineUsageBinding binding = accountingService != null
                    ? accountingService.createBinding("forward", forward.getId(), forward.getId(),
                    forward.getUserId() != null ? forward.getUserId().longValue() : null,
                    grantId, tunnel.getId(), inNode.getId(), tunnel.getTrafficRatio(),
                    tunnel.getFlow(), null)
                    : null;

            List<Map<String, Object>> items = compiler.compileOrdinaryForwardItems(
                    forward, inputs, grantId, nextRev, now, binding != null ? binding.getBindingId() : "", leaseCap);

            String oldPlanJson = snapshotOwnerResourcesJson("forward", forward.getId());
            String newPlanJson = canonicalItems(items);
            JSONObject stored = JSONObject.of("items", items, "nodeId", inNode.getId(), "forward", forward);
            if (handedOver) stored.put("restoreGost", true);
            String reqDigest = computeDigestSha256(action + "|" + nextRev + "|" + policyEpoch + "|" + newPlanJson);

            EngineOperation op = new EngineOperation();
            op.setOpId(opId);
            op.setOwnerKind("forward");
            op.setOwnerId(forward.getId());
            op.setRev(nextRev);
            op.setExpectedRev(expectedRevision);
            op.setPolicyEpoch(policyEpoch);
            op.setOperationKind(opKind);
            op.setPhase(PHASE_PLANNED);
            op.setRequestDigest(reqDigest);
            op.setIdempotencyKey(opId + ":" + action);
            op.setAttemptCount(1);
            op.setOldPlan(oldPlanJson);
            op.setNewPlan(stored.toJSONString());
            op.setUpdatedAt(now);
            operationMapper.insert(op);
            EngineOperationNode opNode = new EngineOperationNode();
            opNode.setOpId(opId);
            opNode.setNodeId(inNode.getId());
            opNode.setSessionId(wsSessionId);
            opNode.setPhase(PHASE_PLANNED);
            opNode.setAck(false);
            opNode.setRetryCount(0);
            opNode.setUpdatedAt(now);
            if (operationNodeMapper != null) {
                operationNodeMapper.insert(opNode);
            }
            recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest, PHASE_PLANNED, null, null, 1, 0L, null, now);
            upsertEngineResources("forward", forward.getId(), inNode.getId(), items, nextRev, policyEpoch,
                    "unconfirmed", opId, binding != null ? binding.getBindingId() : null, 0, now);
            return new PreparedForward(binding, items, reqDigest, null);
        };
        PreparedForward prepared;
        try {
            prepared = transaction==null ? prepare.get() : transaction.execute(tx -> prepare.get());
        } catch (PreparationConflict ex) {
            return R.err(409,ex.getMessage());
        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException ex) {
            log.error("Preparing nft forward {} failed before RPC",forward.getId(),ex);
            return R.err("保存转发操作失败，未向节点下发");
        }
        EngineUsageBinding binding = prepared.binding();
        var items = prepared.items();
        String reqDigest = prepared.digest();
        List<String> expectedRids = extractResourceIds(items);
        forward.setDesiredRev(nextRev);
        forward.setPolicyEpoch(policyEpoch);
        JSONObject reqPayload = buildPlanPayload(opId, commandId, action, "0",
                paused ? "PreparePlan" : "ActivatePlan", inNode.getId(), nftSessionId,
                "forward", forward.getId(), confirmedRev, nextRev, policyEpoch, reqDigest, leaseCap, items);

        PlanSendResult sendResult = sendPlanWithClockRetry(inNode.getId(), wsSessionId, nftSessionId,
                reqPayload, wsCmd, deadline, leaseCap, !paused);
        GostDto resp = sendResult.response();
        Outcome outcome = classifyOutcome(resp, expectedRids, !paused, sendResult.v2(), leaseCap);

        if (outcome.status == OutcomeStatus.UNCONFIRMED) {
            String errMsg = outcome.message;
            markOperationOutcome(opId, inNode.getId(), PHASE_APPLY_UNCONFIRMED, CAT_UNCONFIRMED, false, errMsg, null, now + 1000L, 1);
            recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                    PHASE_APPLY_UNCONFIRMED, outcome.failureCode, CAT_UNCONFIRMED, 1, now + 1000L, resp, now);
            if (reservationService != null) {
                reservationService.updatePhaseByReservationId(opId, "UNCONFIRMED");
            }
            if (switches != null && "migrate_to_nft".equals(opKind))
                switches.missingReply("forward", forward.getId(), inNode.getId(), resp);
            return R.err(202, DisplayNames.node(inNode) + "下发结果待核实，请勿重复保存：" + errMsg);
        }

        if (outcome.status == OutcomeStatus.FAILED) {
            if (binding != null) accountingService.freezeBinding(binding.getBindingId());
            if (resourceMapper != null) deleteConfirmedResources(new QueryWrapper<EngineResource>()
                    .eq("op_id",opId).eq("owner_kind","forward").eq("owner_id",forward.getId()).eq("state","unconfirmed"));
            if (forwardMapper != null && "update".equals(opKind)) {
                forwardMapper.update(null,new UpdateWrapper<Forward>().eq("id",forward.getId())
                        .eq("desired_rev",nextRev).eq("policy_epoch",policyEpoch).set("policy_epoch",previousEpoch));
            }
            markOperationOutcome(opId, inNode.getId(), PHASE_FAILED, CAT_DEFINITE_NOT_APPLIED, false, outcome.message, null, 0L, 1);
            recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                    PHASE_FAILED, outcome.failureCode, CAT_DEFINITE_NOT_APPLIED, 1, 0L, resp, now);
            if (reservationService != null) {
                reservationService.releaseByReservationId(opId);
            }
            return R.err(outcome.message);
        }

        try {
            commitState(() -> {
                if (forwardMapper != null && forwardMapper.update(null, new UpdateWrapper<Forward>()
                        .eq("id", forward.getId()).eq("desired_rev",nextRev).eq("policy_epoch",policyEpoch)
                        .set("forward_engine","nftables").set("effective_engine","nftables").set("confirmed_rev",nextRev)) != 1)
                    throw new IllegalStateException("转发发布期间策略变化");
                JSONObject respData = resp != null && resp.getData() instanceof JSONObject jo ? jo : null;
                int confirmedLeaseSec = paused ? 0 : remainingSeconds(respData, sendResult.sendStartedWallMs(), deadline, leaseCap, sendResult.v2());
                upsertEngineResources("forward", forward.getId(), inNode.getId(), items, nextRev, policyEpoch,
                        paused ? "paused" : "active", opId, binding != null ? binding.getBindingId() : null, confirmedLeaseSec, sendResult.sendStartedWallMs());
                drainOlderForwards(forward.getId(), nextRev, now);
                if (reservationService != null) reservationService.updatePhaseByReservationId(opId,"ACTIVE");
                recordCommand(commandId, opId, inNode.getId(), action, "0", wsSessionId, reqDigest,
                        PHASE_CONFIRMED, null, null, 1, 0L, resp, now);
                markOperationOutcome(opId,inNode.getId(),PHASE_CONFIRMED,null,true,null,outcome.actualDigest,0L,1);
            });
        } catch (RuntimeException e) {
            updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED,CAT_UNCONFIRMED,"节点已应用，等待面板事务确认",now+1000,1,now);
            return R.err(202,"等待转发记录与节点状态核实");
        }
        forward.setEffectiveEngine("nftables");
        forward.setConfirmedRev(nextRev);
        return R.ok(JSONObject.of("opId", opId, "revision", nextRev, "phase", PHASE_CONFIRMED));
    }

    private GostDto sendLifecycle(long node, JSONObject req, String type) {
        GostDto response = WebSocketServer.send_msg(node, req, type, "nftPlanV1");
        if (response == null || response.isUnconfirmed()) return response;
        if (response.getData() instanceof JSONObject receipt
                && matchesLifecycle(req, receipt, WebSocketServer.activeNftSessionId(node))) return response;
        // Preserve transport diagnostics, but never use unverified resource data.
        GostDto rejected = switchError("未收到匹配的操作回执");
        rejected.setTransportStatus(response.getTransportStatus());
        return rejected;
    }

    static boolean matchesLifecycle(JSONObject req, JSONObject receipt, String session) {
        if (session == null || session.isBlank() || !session.equals(req.getString("sessionId"))) return false;
        for (String k : List.of("sessionId", "operationId", "nodeId", "action")) {
            if (req.getString(k) == null || !req.getString(k).equals(receipt.getString(k))) return false;
        }
        JSONObject expected = req.getJSONObject("owner"), owner = receipt.getJSONObject("owner");
        String phase = "fence".equals(req.getString("action")) ? "FENCED" : "RETIRED";
        return owner != null && expected != null && phase.equals(receipt.getString("phase"))
                && Objects.equals(expected.getString("kind"), owner.getString("kind"))
                && Objects.equals(expected.getLong("id"), owner.getLong("id"))
                && Objects.equals(receipt.getLong("revision"), req.getLongValue("revision"))
                && Objects.equals(receipt.getLong("policyEpoch"), req.getLongValue("policyEpoch"));
    }

    private boolean confirmedFence(GostDto resp,List<String> ids) {
        if (resp == null || !Integer.valueOf(0).equals(resp.getCode()) || resp.isUnconfirmed()
                || !(resp.getData() instanceof JSONObject data) || !data.getBooleanValue("success")) return false;
        JSONArray results = data.getJSONArray("resourceResults");
        if (results == null || results.size() != ids.size()) return false;
        Set<String> missing = new HashSet<>(ids);
        for (int i=0; i<results.size(); i++) {
            JSONObject item = results.getJSONObject(i);
            if (item == null || !missing.remove(item.getString("resourceId")) || !(item.get("present") instanceof Boolean)
                    || item.getBooleanValue("pendingIntent") || item.getBooleanValue("present") && !item.getBooleanValue("fenced")) return false;
        }
        return missing.isEmpty();
    }

    public R fenceForward(long forwardId, long nodeId, long rev, long policyEpoch, boolean deleteConntrack) {
        if (forwardMapper != null) {
            forwardMapper.update(null, new UpdateWrapper<Forward>()
                    .eq("id", forwardId)
                    .lt("policy_epoch", policyEpoch)
                    .set("policy_epoch", policyEpoch));
        }
        bumpOwnerFloor("forward", forwardId, 0L, policyEpoch, System.currentTimeMillis());
        List<String> resourceIds = listResourceIds("forward", forwardId, nodeId);
        if (resourceIds.isEmpty()) {
            return R.ok("无活跃 nftables 资源需要阻断");
        }
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", "op-fence-fwd-" + forwardId + "-" + System.currentTimeMillis());
        req.put("action", "fence");
        req.put("kind", "FenceService");
        req.put("nodeId", nodeId);
        req.put("sessionId", WebSocketServer.activeNftSessionId(nodeId));
        req.put("owner", Map.of("kind", "forward", "id", forwardId));
        req.put("revision", rev);
        req.put("policyEpoch", policyEpoch);
        req.put("resourceIds", resourceIds);
        req.put("deleteConntrack", deleteConntrack);

        GostDto resp = sendLifecycle(nodeId, req, "NftFenceService");
        if (!confirmedFence(resp,resourceIds)) {
            return R.err(202, "未收到完整的入口阻断回执");
        }
        if (resourceMapper != null) {
            resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                    .eq("owner_kind", "forward").eq("owner_id", forwardId).eq("node_id", nodeId)
                    .set("state", "paused").set("policy_epoch", policyEpoch).set("updated_at", System.currentTimeMillis()));
        }
        return R.ok("已阻断 nftables 转发流量");
    }

    /** A detached row or a cancelled migration may have generations on several nodes. */
    public R retireAllForwards(long id) {
        return retireAllForwards(id, false);
    }

    public R retireForGostSwitch(long id) {
        return retireAllForwards(id, true);
    }

    private R retireAllForwards(long id, boolean switching) {
        if (resourceMapper == null) return R.err(202,"等待资源清单");
        var rows = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind","forward").eq("owner_id",id));
        var byNode = new LinkedHashMap<Long,List<String>>();
        long revision = 0, epoch = 0;
        // Older versions could crash after sending, before recording engine_resource.
        // The operation plan is durable evidence of *possible* ownership.
        if (operationMapper != null) {
            var pendingOps = operationMapper.selectList(new QueryWrapper<EngineOperation>()
                    .eq("owner_kind","forward").eq("owner_id",id)
                    .in("phase",PHASE_PLANNED,PHASE_APPLY_UNCONFIRMED,PHASE_BLOCKED));
            for (var op : pendingOps) {
                String raw = op.getNewPlan();
                JSONObject plan = raw!=null && raw.stripLeading().startsWith("{") ? JSON.parseObject(raw) : null;
                Long node = plan==null ? null : plan.getLong("nodeId");
                List<String> ids = extractResourceIds(parsePlanList(plan==null ? raw : plan.getString("items")));
                if (node==null) {
                    var nodes = rows.stream().filter(r -> Objects.equals(r.getOpId(),op.getOpId()))
                            .map(EngineResource::getNodeId).distinct().toList();
                    if (nodes.size()==1) node=nodes.get(0);
                }
                if (node==null || ids.isEmpty()) return R.err(202,"无法核实候选节点与资源，保留端口");
                byNode.computeIfAbsent(node,k -> new ArrayList<>()).addAll(ids);
                epoch=Math.max(epoch,Objects.requireNonNullElse(op.getPolicyEpoch(),0L));
                revision=Math.max(revision,Objects.requireNonNullElse(op.getRev(),0L));
            }
        }
        // A verified partial RetirePlan has already stopped admission. Keep
        // checking final usage and exact tuples without issuing a new fence on
        // every polling tick. Pending plans always require a full fence.
        boolean draining = switching && byNode.isEmpty() && !rows.isEmpty()
                && rows.stream().allMatch(r -> "draining".equals(r.getState()));
        for (EngineResource row : rows) {
            byNode.computeIfAbsent(row.getNodeId(), k -> new ArrayList<>()).add(row.getResourceId());
            epoch = Math.max(epoch, Objects.requireNonNullElse(row.getPolicyEpoch(),0L));
            revision = Math.max(revision, Objects.requireNonNullElse(row.getGeneration(),0L));
        }
        if (!draining && !byNode.isEmpty()) {
            if (forwardMapper!=null) {
                Forward current=forwardMapper.selectById(id);
                if (current!=null) epoch=Math.max(epoch,Objects.requireNonNullElse(current.getPolicyEpoch(),0L));
                forwardMapper.update(null,new UpdateWrapper<Forward>().eq("id",id).lt("policy_epoch",epoch+1).set("policy_epoch",epoch+1));
            }
            bumpOwnerFloor("forward",id,revision,epoch+1,System.currentTimeMillis());
        }
        if (accountingService != null) accountingService.freezeBindingsForOwner("forward",id);
        Map<Long, String> pending = new LinkedHashMap<>();
        for (var node : byNode.entrySet()) {
            List<String> ids = node.getValue().stream().distinct().toList();
            if (!draining) {
                GostDto fence = fenceForIds(node.getKey(), "forward", id, ids, revision, epoch + 1);
                if (!confirmedFence(fence, ids)) {
                    pending.put(node.getKey(), "等待阻断确认");
                    if (switching && switches != null)
                        switches.receipt("forward", id, node.getKey(), inspectRetireResponse(fence, List.of()));
                    continue;
                }
            }
            R result = retireForwardResources(id, node.getKey(), ids, true, false);
            if (result.getCode() != 0) pending.put(node.getKey(), result.getMsg());
        }
        if (!pending.isEmpty()) return R.err(202, nodeMessages(pending));
        if (resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                .eq("owner_kind","forward").eq("owner_id",id)) != 0) return R.err(202,"等待全部节点确认回收");
        if (operationMapper != null) operationMapper.update(null,new UpdateWrapper<EngineOperation>()
                .eq("owner_kind","forward").eq("owner_id",id)
                .in("phase",PHASE_PLANNED,PHASE_APPLY_UNCONFIRMED,PHASE_BLOCKED)
                .set("phase",PHASE_ROLLED_BACK).set("updated_at",System.currentTimeMillis()));
        if (reservationService != null) reservationService.releaseByOwner("forward",id);
        return R.ok();
    }

    private Map<Long, String> nodeNames(Collection<Long> ids) {
        Map<Long, String> names = new HashMap<>();
        if (nodeMapper != null && !ids.isEmpty()) {
            for (Node node : nodeMapper.selectBatchIds(ids)) {
                names.put(node.getId(), node.getName());
            }
        }
        return names;
    }

    private String nodeLabel(long id) {
        return DisplayNames.nodeLabel(nodeNames(List.of(id)).get(id));
    }

    private String nodeMessages(Map<Long, String> pending) {
        var names = nodeNames(pending.keySet());
        var text = new StringJoiner("；");
        pending.forEach((id, reason) -> text.add(DisplayNames.nodeLabel(names.get(id)) + "：" + reason));
        return text.toString();
    }

    public R retireForward(long forwardId, long nodeId, boolean deleteConntrack) {
        if (accountingService != null) accountingService.freezeBindingsForOwner("forward", forwardId);
        return retireForwardResources(forwardId, nodeId, listResourceIds("forward", forwardId, nodeId), deleteConntrack);
    }

    public R retireForwardResources(long forwardId, long nodeId, List<String> resourceIds, boolean deleteConntrack) {
        return retireForwardResources(forwardId,nodeId,resourceIds,deleteConntrack,true);
    }

    private R retireForwardResources(long forwardId, long nodeId, List<String> resourceIds, boolean deleteConntrack, boolean releasePorts) {

        if (resourceIds == null || resourceIds.isEmpty()) {
            if (resourceMapper != null) {
                Integer left = resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                        .eq("owner_kind", "forward").eq("owner_id", forwardId));
                if (left == null || left == 0) {
                    if (releasePorts && reservationService != null) {
                        reservationService.releaseByOwner("forward", forwardId);
                    }
                    return R.ok("已回收 nftables 资源");
                }
                return R.err(202, "仍有待确认资源未清理");
            }
            if (releasePorts && reservationService != null) {
                reservationService.releaseByOwner("forward", forwardId);
            }
            return R.ok("已回收 nftables 资源");
        }
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", "op-retire-fwd-" + forwardId + "-" + System.currentTimeMillis());
        req.put("action", "retire");
        req.put("kind", "RetirePlan");
        req.put("nodeId", nodeId);
        req.put("sessionId", WebSocketServer.activeNftSessionId(nodeId));
        req.put("owner", Map.of("kind", "forward", "id", forwardId));
        req.put("resourceIds", resourceIds);
        req.put("deleteConntrack", deleteConntrack);
        GostDto resp = sendLifecycle(nodeId, req, "NftRetirePlan");

        RetireCheck check = inspectRetireResponse(resp, resourceIds);
        if (switches != null && !releasePorts) switches.receipt("forward", forwardId, nodeId, check);
        if (resourceMapper != null) {
            if (!check.retiredIds.isEmpty()) {
                deleteConfirmedResources(new QueryWrapper<EngineResource>()
                        .eq("owner_kind", "forward").eq("owner_id", forwardId)
                        .eq("node_id", nodeId).in("resource_id", check.retiredIds));
                if (releasePorts && reservationService != null) reservationService.releaseUnusedForwardPorts(forwardId);
            }
            if (!check.drainingIds.isEmpty()) {
                resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                        .eq("owner_kind", "forward").eq("owner_id", forwardId)
                        .eq("node_id", nodeId).in("resource_id", check.drainingIds)
                        .set("state", "draining").set("updated_at", System.currentTimeMillis()));
            }
        }
        if (!check.allConfirmed) {
            return R.err(202, check.message);
        }
        if (resourceMapper != null) {
            Integer remaining = resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                    .eq("owner_kind", "forward").eq("owner_id", forwardId));
            if (remaining != null && remaining > 0) {
                return R.ok("已回收指定旧代 nftables 资源");
            }
        }
        if (releasePorts && reservationService != null) {
            reservationService.releaseByOwner("forward", forwardId);
        }
        return R.ok("已回收 nftables 资源");
    }

    private List<Forward> affectedForwards(long nodeId) {
        if (tunnelMapper == null || forwardMapper == null) return List.of();
        List<Integer> tunnels = tunnelMapper.selectList(new QueryWrapper<Tunnel>().select("id")
                .eq("in_node_id", nodeId)).stream().map(Tunnel::getId)
                .filter(Objects::nonNull).map(Number::intValue).toList();
        if (tunnels.isEmpty()) return List.of();
        return forwardMapper.selectList(new QueryWrapper<Forward>().in("tunnel_id", tunnels)
                .and(w -> w.eq("forward_engine", "nftables").or().eq("effective_engine", "nftables")));
    }

    private List<ForwardChain> affectedChains(long nodeId, boolean exitOnly) {
        if (forwardChainMapper == null) return List.of();
        return forwardChainMapper.selectList(new QueryWrapper<ForwardChain>()
                .and(w -> w.eq("chain_engine", "nftables").or().eq("effective_engine", "nftables")))
                .stream().filter(chain -> containsNode(chain, nodeId, exitOnly)).toList();
    }

    public boolean hasRunningNftChain(long nodeId, boolean exitOnly) {
        return affectedChains(nodeId, exitOnly).stream().anyMatch(chain -> !Objects.equals(chain.getStatus(), 0)
                || awaitingConfirmation("chain", chain.getId()));
    }

    public Map<String, Object> previewNodeNftImpact(long nodeId) {
        var forwards = affectedForwards(nodeId);
        int forwardCount = forwards.size();
        int pausedForwardCount = (int) forwards.stream().filter(f -> Objects.equals(f.getStatus(), 0)).count();
        int chainCount = affectedChains(nodeId, false).size();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("nodeId", nodeId);
        out.put("forwardCount", forwardCount);
        out.put("pausedForwardCount", pausedForwardCount);
        out.put("chainCount", chainCount);
        out.put("requiresDrain", forwardCount > 0 || chainCount > 0);
        out.put("reconnectNotice", "关闭 nftables 后，受影响的普通规则将逐条、转发链将逐条整链迁回 GOST，同端口切换期间会触发短暂重连。");
        return out;
    }

    public R getOperationStatus(String opId, Integer callerUserId, Integer callerRoleId) {
        return getOperationStatus(opId, callerUserId, callerRoleId, false);
    }

    public R getOperationStatus(String opId, Integer callerUserId, Integer callerRoleId, boolean includeCommands) {
        if (operationMapper == null || opId == null || opId.isBlank()) {
            return R.err("操作号不能为空");
        }
        EngineOperation op = operationMapper.selectById(opId);
        if (op == null) {
            return R.err(403,"无权访问该操作");
        }
        String authErr = authorizeOperation(op, callerUserId, callerRoleId);
        if (authErr != null) {
            return R.err(403,"无权访问该操作");
        }
        List<EngineOperationNode> nodes = operationNodeMapper != null
                ? operationNodeMapper.selectList(new QueryWrapper<EngineOperationNode>().eq("op_id", opId))
                : Collections.emptyList();
        if (nodes != null && !nodes.isEmpty()) {
            var ids = new LinkedHashSet<Long>();
            for (var node : nodes) if (node != null && node.getNodeId() != null) ids.add(node.getNodeId());
            var names = nodeNames(ids);
            for (var node : nodes) if (node != null) node.setNodeName(names.get(node.getNodeId()));
        }
        String desiredEngine = null;
        String effectiveEngine = null;
        Long ownerRevision = null;
        Integer ownerStatus = null;
        boolean retryForward = false;
        boolean canRollback = false;
        if ("forward".equals(op.getOwnerKind()) && forwardMapper != null && op.getOwnerId() != null) {
            Forward f = forwardMapper.selectById(op.getOwnerId());
            if (f != null) {
                desiredEngine = f.getForwardEngine();
                effectiveEngine = f.getEffectiveEngine();
                ownerRevision = f.getDesiredRev();
                ownerStatus = f.getStatus();
                retryForward = canRetryForward(op, f);
                canRollback = Objects.equals(f.getStatus(), 1) || Objects.equals(f.getStatus(), 0);
            }
        } else if ("chain".equals(op.getOwnerKind()) && forwardChainMapper != null && op.getOwnerId() != null) {
            ForwardChain fc = forwardChainMapper.selectById(op.getOwnerId());
            if (fc != null) {
                desiredEngine = fc.getChainEngine();
                effectiveEngine = fc.getEffectiveEngine();
                ownerRevision = fc.getDesiredRev();
                ownerStatus = fc.getStatus();
                canRollback = Objects.equals(fc.getStatus(), 1) || Objects.equals(fc.getStatus(), 0);
            }
        }
        JSONObject res = new JSONObject();
        // Never expose internal plans, bindings, transport payloads or recovery snapshots to the browser.
        JSONObject summary = JSON.parseObject(JSON.toJSONString(op));
        summary.remove("oldPlan");
        summary.remove("newPlan");
        res.put("operation", summary);
        res.put("nodes", nodes);
        res.put("desiredEngine", desiredEngine);
        res.put("effectiveEngine", effectiveEngine);
        res.put("failureCategory", op.getFailureCategory());
        res.put("attemptCount", op.getAttemptCount());
        res.put("nextRetryAt", op.getRetryAt());
        List<String> availableActions = new ArrayList<>();
        if (PHASE_APPLY_UNCONFIRMED.equals(op.getPhase()) || retryForward) {
            availableActions.add("retry");
        }
        if (canRollback && Objects.equals(callerRoleId, 0) && Objects.equals(ownerRevision, op.getRev()) && PHASE_CONFIRMED.equals(op.getPhase()) && "nftables".equals(effectiveEngine))
            availableActions.add("rollback");
        if (switches != null && op.getOwnerId() != null) {
            var task = EngineSwitchService.current(switches.list(op.getOwnerKind(), List.of(op.getOwnerId())).get(op.getOwnerId()), ownerRevision, ownerStatus);
            if (task != null) {
                res.put("switchTask", task);
                if (task.getBooleanValue("pending")) {
                    availableActions.clear();
                    res.put("desiredEngine", task.getString("target"));
                }
            }
        }
        res.put("availableActions", availableActions);
        if (includeCommands && Objects.equals(callerRoleId, 0) && operationCommandMapper != null) {
            List<EngineOperationCommand> cmds = operationCommandMapper.selectList(
                    new QueryWrapper<EngineOperationCommand>().eq("op_id", opId));
            res.put("commands", cmds != null ? cmds : Collections.emptyList());
        }
        return R.ok(res);
    }

    private static Long previousEpoch(EngineOperation op) {
        JSONObject saved = JSON.parseObject(op.getNewPlan()).getJSONObject("forward");
        return saved == null ? null : saved.getLong("policyEpoch");
    }

    static boolean canRetryForward(EngineOperation op, Forward f) {
        return f != null && "forward".equals(op.getOwnerKind()) && PHASE_FAILED.equals(op.getPhase())
                && CAT_DEFINITE_NOT_APPLIED.equals(op.getFailureCategory())
                && Objects.equals(f.getDesiredRev(), op.getRev())
                && (Objects.equals(f.getPolicyEpoch(),op.getPolicyEpoch())
                    || ("update".equals(op.getOperationKind()) && op.getPolicyEpoch()!=null && f.getPolicyEpoch()!=null
                        && f.getPolicyEpoch()<op.getPolicyEpoch() && op.getNewPlan()!=null && op.getNewPlan().startsWith("{")
                    && Objects.equals(f.getPolicyEpoch(),previousEpoch(op))))
                && (Objects.equals(f.getStatus(),1) || Objects.equals(f.getStatus(),-1)
                    || (Objects.equals(f.getStatus(),0) && "resume".equals(op.getOperationKind())));
    }

    @com.admin.common.annotation.SerializeNodePorts(boundedWait = true)
    public R retryOperation(String opId, Long expectedRev, Integer callerUserId, Integer callerRoleId) {
        if (operationMapper == null) return R.err("服务不可用");
        EngineOperation op = operationMapper.selectById(opId);
        if (op == null) return R.err(403,"无权访问该操作");
        String authErr = authorizeOperation(op, callerUserId, callerRoleId);
        if (authErr != null) return R.err(403,"无权访问该操作");
        if (expectedRev != null && !Objects.equals(expectedRev, op.getRev())) {
            return R.err("STALE_REVISION: 资源版本已变更，请刷新后重试");
        }
        if (PHASE_APPLY_UNCONFIRMED.equals(op.getPhase())) {
            return reconcileOperation(op, false);
        }
        if (!PHASE_FAILED.equals(op.getPhase())) {
            return R.err("当前操作状态为 " + op.getPhase() + "，不可重复提交");
        }
        if ("forward".equals(op.getOwnerKind()) && forwardMapper != null && tunnelMapper != null && nodeMapper != null) {
            Forward f = forwardMapper.selectById(op.getOwnerId());
            if (!canRetryForward(op,f) || op.getNewPlan()==null || !op.getNewPlan().startsWith("{"))
                return R.err(409,"原计划已过期，请重新预检");
            Forward desired = JSON.parseObject(op.getNewPlan()).getObject("forward",Forward.class);
            if (desired==null || !Objects.equals(f.getId(),desired.getId()) || !ordinaryServices.mayRecover(f, desired))
                return R.err(409, "规则、授权或节点能力已改变，请重新预检");
            R result;
            if ("resume".equals(op.getOperationKind())) result = ordinaryServices.resumeForward(f.getId());
            else {
                var dto = new com.admin.common.dto.ForwardUpdateDto();
                org.springframework.beans.BeanUtils.copyProperties(desired,dto);
                dto.setForwardEngine("nftables");
                if (desired.getTargetHealthConfig()!=null)
                    dto.setTargetHealth(JSON.parseObject(desired.getTargetHealthConfig(),com.admin.common.dto.ForwardTargetHealthConfig.class));
                result = ordinaryServices.updateForward(dto);
            }
            Forward latest = forwardMapper.selectById(f.getId());
            if (latest!=null && !Objects.equals(latest.getDesiredRev(),op.getRev()))
                result.setData(JSONObject.of("opId","op-fwd-"+f.getId()+"-"+latest.getDesiredRev(),"revision",latest.getDesiredRev()));
            return result;
        }
        return R.err("当前仅支持未确认状态对账或普通转发失败重试");
    }

    public void confirmGost(String kind, long ownerId, Long revision) {
        if (operationMapper == null || revision == null) return;
        operationMapper.update(null, new UpdateWrapper<EngineOperation>().eq("owner_kind", kind)
                .eq("owner_id", ownerId).eq("rev", revision).eq("phase", PHASE_CONFIRMED)
                .set("phase", PHASE_ROLLED_BACK).set("updated_at", System.currentTimeMillis()));
    }

    public R rollbackOperation(String opId, Long expectedRev, Integer callerUserId, Integer callerRoleId) {
        if (operationMapper == null) return R.err("服务不可用");
        EngineOperation op = operationMapper.selectById(opId);
        if (op == null) return R.err(403,"无权访问该操作");
        String authErr = authorizeOperation(op, callerUserId, callerRoleId);
        if (authErr != null) return R.err(403,"无权访问该操作");
        if (expectedRev != null && !Objects.equals(expectedRev, op.getRev())) {
            return R.err("STALE_REVISION: 资源版本已变更，拒绝回滚");
        }
        if (!PHASE_CONFIRMED.equals(op.getPhase()) || !Objects.equals(callerRoleId, 0)) {
            return R.err(409, "仅管理员可将当前已确认版本迁回 GOST");
        }
        R result;
        if ("forward".equals(op.getOwnerKind())) {
            Forward f = forwardMapper.selectById(op.getOwnerId());
            if (f == null || !Objects.equals(f.getDesiredRev(), op.getRev())) return R.err(409, "规则已变更");
            result = ordinaryServices.restoreGost(f.getId(), f.getDesiredRev());
        } else {
            ForwardChain chain = forwardChainMapper.selectById(op.getOwnerId());
            if (chain == null || !Objects.equals(chain.getDesiredRev(), op.getRev())) return R.err(409, "转发链已变更");
            result = chainServices.restoreGost(chain.getId(), chain.getDesiredRev());
        }
        if (result.getCode() == 0) updateParentOperation(opId, PHASE_ROLLED_BACK, null, null, 0L, 0, System.currentTimeMillis());
        return result;
    }

    private String authorizeOperation(EngineOperation op, Integer callerUserId, Integer callerRoleId) {
        if (Objects.equals(callerRoleId, 0)) {
            return null;
        }
        if ("forward".equals(op.getOwnerKind()) && forwardMapper != null && callerUserId != null) {
            Forward f = forwardMapper.selectById(op.getOwnerId());
            if (f != null && Objects.equals(f.getUserId(), callerUserId)) {
                return null;
            }
        }
        return "无权访问该引擎操作记录";
    }

    // A confirmed deployment is historical. Check the live leases of the
    // confirmed generation, never an older draining or a newer staged plan.
    public Map<Long, String> leaseIssues(String kind, Map<Long, Long> revisions) {
        if (revisions.isEmpty()) return Map.of();
        Map<Long, String> issues = new HashMap<>();
        revisions.keySet().forEach(id -> issues.put(id, "UNCONFIRMED"));
        if (resourceMapper == null) return issues;
        long now = System.currentTimeMillis();
        Map<Long, String> diagnostics = leaseDiagnostics == null ? Map.of()
                : leaseDiagnostics.issuesByOwner(kind, revisions, node -> {
                    if (capabilityRegistry == null) return null;
                    var cap = capabilityRegistry.getFreshLive(node, WebSocketServer.activeSessionId(node));
                    return cap == null ? null : cap.getInstanceId();
                }, now);
        List<Long> ids = new ArrayList<>(revisions.keySet());
        for (int i = 0; i < ids.size(); i += 500) {
            var rows = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                    .select("owner_id", "generation", "MAX(meter_blocked) AS meter_blocked",
                    "MIN(CASE WHEN state='active' AND lease_until>0 THEN lease_until END) AS earliest_active_lease",
                            """
                        CASE WHEN COUNT(DISTINCT CASE WHEN `role` IN ('entry','forward') THEN protocol END) = 2
                             THEN MIN(CASE WHEN state = 'active' AND meter_blocked = 0 THEN COALESCE(lease_until,0) ELSE 0 END)
                             ELSE 0 END AS lease_until""")
                    .eq("engine", "nftables").eq("owner_kind", kind)
                    .in("owner_id", ids.subList(i, Math.min(i + 500, ids.size())))
                    .groupBy("owner_id", "generation"));
            for (EngineResource row : rows) {
                Long id = row.getOwnerId();
                if (row.getGeneration() == null || !row.getGeneration().equals(revisions.get(id))) continue;
                String specific = diagnostics.get(id);
                if (Objects.equals(row.getMeterBlocked(), 1) && (specific == null
                        || "chain".equals(kind) && EngineLeaseRecoveryService.ALLOWED_PAUSE_REASONS.contains(specific)))
                    specific = "USAGE_PENDING";
                // An active hop can expire while another hop is deliberately retired.
                if (specific == null && row.getEarliestActiveLease() != null && row.getEarliestActiveLease() > 0 && row.getEarliestActiveLease() <= now)
                    specific = "EXPIRED";
                if (row.getLeaseUntil() == null || row.getLeaseUntil() <= 0) {
                    if (specific != null) issues.put(id, specific);
                    continue;
                }
                if (row.getLeaseUntil() <= now) {
                    issues.put(id, specific != null ? specific : "EXPIRED");
                } else if (specific != null) {
                    issues.put(id, specific);
                } else {
                    issues.remove(id);
                }
            }
        }
        return issues;
    }

    public Map<Long, EngineOperation> latestOperationsByOwnerKind(String ownerKind) {
        if (operationMapper == null) return Collections.emptyMap();
        List<EngineOperation> list = operationMapper.selectList(new QueryWrapper<EngineOperation>()
                .select("owner_id", "op_id", "operation_kind", "phase", "rev", "failure_category", "updated_at")
                .apply("(owner_kind,owner_id,rev) IN (SELECT owner_kind,owner_id,MAX(rev) FROM engine_operation WHERE owner_kind={0} GROUP BY owner_kind,owner_id)", ownerKind)
                .eq("owner_kind", ownerKind)
                .orderByDesc("rev"));
        Map<Long, EngineOperation> out = new HashMap<>();
        if (list != null) {
            for (EngineOperation op : list) {
                if (op != null && op.getOwnerId() != null) {
                    out.putIfAbsent(op.getOwnerId(), op);
                }
            }
        }
        return out;
    }

    public R deployForwardChain(ForwardChain chain, Node entryNode, List<JSONObject> endpointItems,
                                Map<Long, List<ChainPlanCompiler.ChainRule>> drafts,
                                Map<Long, Collection<Integer>> reservedPortsByNode,
                                String opKind) {
        return publishChain(chain, entryNode, endpointItems, drafts, reservedPortsByNode, opKind, null);
    }

    public R deployRecoveredChain(ForwardChain chain, Node entry, List<JSONObject> endpoints,
                                  Map<Long, List<ChainPlanCompiler.ChainRule>> drafts,
                                  Map<Long, Collection<Integer>> ports, ChainLeaseRecoveryService.Proof proof) {
        if (!chainRecovery.ready(proof) || !proof.sessions().keySet().equals(drafts.keySet()))
            return R.err(202, "等待原节点会话核实");
        return publishChain(chain, entry, endpoints, drafts, ports, ChainLeaseRecoveryService.OPERATION, proof);
    }

    private R publishChain(ForwardChain chain, Node entryNode, List<JSONObject> endpointItems,
                                Map<Long, List<ChainPlanCompiler.ChainRule>> drafts,
                                Map<Long, Collection<Integer>> reservedPortsByNode,
                                String opKind, ChainLeaseRecoveryService.Proof proof) {
        if (chain == null || entryNode == null || operationMapper == null) {
            return R.err("链路部署参数不完整");
        }
        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForChain();
            if (schemaErr != null) return R.err(schemaErr);
        }
        long now = System.currentTimeMillis();
        if (awaitingConfirmation("chain",chain.getId())) return R.err(202, "前次链路发布尚待确认");
        long[] revEpoch = nextRevisionAndEpoch("chain", chain.getId(),
                chain.getDesiredRev(), chain.getPolicyEpoch(), true, now);
        long nextRev = revEpoch[0];
        long policyEpoch = revEpoch[1];
        long confirmedRev = chain.getConfirmedRev() == null ? 0L : chain.getConfirmedRev();
        String opId = "op-chain-" + chain.getId() + "-" + nextRev;
        boolean paused = Objects.equals(chain.getStatus(), 0);
        String action = paused ? "prepare" : "activate";

        long chainDeadline = eligibility==null ? Long.MAX_VALUE :
                eligibility.deadlines(Set.of(chain.getId()),true).getOrDefault(chain.getId(),0L);
        if (chainDeadline<=now+1000) return R.err(409,"链路所属账号已停用或过期");
        Map<Long, List<Map<String, Object>>> nodePlanItems = new LinkedHashMap<>();
        String initialAction=action;
        java.util.function.Supplier<EngineUsageBinding> prepareChain = () -> {
            if (reservationService != null && !reservedPortsByNode.isEmpty()) {
                if (!reservationService.reservePorts("chain", chain.getId(), opId, reservedPortsByNode, "PREPARING")) {
                    throw new PreparationConflict("PORT_IN_USE: 转发链端口预留冲突");
                }
            }
            EngineUsageBinding chainBinding = accountingService != null
                    ? accountingService.createBinding("chain", chain.getId(), null,
                    chain.getUserId() != null ? chain.getUserId().longValue() : null,
                    null, null, entryNode.getId(), java.math.BigDecimal.ONE, 1, null)
                    : null;
            // Only the durable revision may be used for rule IDs, including after an interrupted deploy.

            drafts.forEach((nodeId, rules) -> {
                List<Map<String, Object>> items = new ArrayList<>(rules.size());
                for (var rule : rules) {
                    var item = rule.stamp(chain.getId(), nextRev);
                    if (chainBinding != null && Objects.equals(nodeId, entryNode.getId())) {
                        item.put("bindingId", chainBinding.getBindingId());
                        item.put("meterEpoch", now);
                    }
                    if (paused) item.put("paused", true);
                    items.add(item);
                }
                if (items.size()>EngineEligibilityService.MAX_NODE_RECEIPT_ROWS)
                    throw new PreparationConflict("单节点回执超出限制，请减少候选或目标数量");
                nodePlanItems.put(nodeId, items);
            });

            JSONObject storedPlan = new JSONObject();
            storedPlan.put("entryNodeId", entryNode.getId());
            storedPlan.put("inPort", chain.getInPort());
            storedPlan.put("paused", paused);
            storedPlan.put("paths", chain.getPathsJson());
            storedPlan.put("selected", chain.getSelectedPathIndex());
            Map<String,Object> keyedPlans = new LinkedHashMap<>();
            nodePlanItems.forEach((id, items) -> keyedPlans.put(String.valueOf(id),items));
            storedPlan.put("nodePlanItems", keyedPlans);
            storedPlan.put("endpointItems", endpointItems);
            if (chainBinding != null) {
                storedPlan.put("entryBindingId", chainBinding.getBindingId());
            }
            String newPlanJson = storedPlan.toJSONString();
            String reqDigest = computeDigestSha256(initialAction + "|" + nextRev + "|" + policyEpoch + "|" + newPlanJson);

            EngineOperation op = new EngineOperation();
            op.setOpId(opId);
            op.setOwnerKind("chain");
            op.setOwnerId(chain.getId());
            op.setRev(nextRev);
            op.setExpectedRev(confirmedRev);
            op.setPolicyEpoch(policyEpoch);
            op.setOperationKind(opKind);
            op.setPhase(PHASE_PLANNED);
            op.setRequestDigest(reqDigest);
            op.setIdempotencyKey(opId + ":" + initialAction);
            op.setAttemptCount(1);
            op.setOldPlan(snapshotOwnerResourcesJson("chain", chain.getId()));
            op.setNewPlan(newPlanJson);
            op.setUpdatedAt(now);
            operationMapper.insert(op);

            if (forwardChainMapper != null) {
                int changed = forwardChainMapper.update(null, new UpdateWrapper<ForwardChain>()
                        .eq("id", chain.getId())
                        .eq(proof != null, "status", 1).eq(proof != null, "confirmed_rev", confirmedRev)
                        .eq("desired_rev",Objects.requireNonNullElse(chain.getDesiredRev(),0L))
                        .eq("policy_epoch",Objects.requireNonNullElse(chain.getPolicyEpoch(),0L))
                        .set("desired_rev", nextRev)
                        .set("policy_epoch", policyEpoch));
                if(changed!=1) throw new PreparationConflict("链路版本已变化，请重新加载");
            }
            return chainBinding;
        };
        EngineUsageBinding chainBinding;
        try {
            chainBinding = transaction==null ? prepareChain.get() : transaction.execute(tx -> prepareChain.get());
        } catch (PreparationConflict failure) {
            return R.err(409,failure.getMessage());
        } catch (org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException failure) {
            log.error("Preparing nft chain {} failed before RPC",chain.getId(),failure);
            return R.err("保存链路操作失败，未向节点下发");
        }
        chain.setDesiredRev(nextRev);
        chain.setPolicyEpoch(policyEpoch);

        List<Long> orderedNodes = downstreamFirst(entryNode.getId(), nodePlanItems.keySet(), endpointItems);
        boolean domainChain=!paused && nodePlanItems.values().stream().flatMap(Collection::stream)
                .anyMatch(DomainDeployment::needsCheck);
        Map<Long,String> deploymentSessions=new HashMap<>();
        if (domainChain) for (long node : orderedNodes) deploymentSessions.put(node,WebSocketServer.activeSessionId(node));

        Set<Long> activatedNodes = new LinkedHashSet<>();
        for (boolean preparing : paused ? List.of(true) : List.of(true, false)) {
        action = preparing ? "prepare" : "activate";
        String wsCmd = preparing ? "NftPreparePlan" : "NftActivatePlan";
        for (Long nid : orderedNodes) {
            List<Map<String, Object>> items = nodePlanItems.get(nid);
            if (items == null || items.isEmpty()) continue;

            String wsSessionId = WebSocketServer.activeSessionId(nid);
            String nftSessionId = WebSocketServer.activeNftSessionId(nid);
            String commandId = opId + ":" + nid + ":" + action + ":0";
            if (domainChain && (!DomainDeployment.currentExits(chain.getId(),nextRev,policyEpoch)
                    || !Objects.equals(deploymentSessions.get(nid),wsSessionId)
                    || !preparing && Objects.equals(nid,entryNode.getId())
                    && (deploymentSessions.entrySet().stream().anyMatch(s -> s.getValue()==null ||
                            !s.getValue().equals(WebSocketServer.activeSessionId(s.getKey())))
                        || eligibility!=null && eligibility.deadlines(Set.of(chain.getId()),true).getOrDefault(chain.getId(),0L)
                                <= System.currentTimeMillis()+NodeClockSync.MIN_SAFE_BUDGET_MS))) {
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                        "域名检查或节点会话已变化，等待核实候选",System.currentTimeMillis()+1000,1,System.currentTimeMillis());
                return R.err(202,"转发链状态已变化，正在核实本次部署");
            }
            if (proof != null && (!Objects.equals(wsSessionId, proof.sessions().get(nid).ws())
                    || !Objects.equals(nftSessionId, proof.sessions().get(nid).nft())
                    || !WebSocketServer.supportsNftLeaseV2(nid)
                    || (!preparing && Objects.equals(nid, entryNode.getId())
                    && !chainRecovery.current(operationMapper.selectById(opId), proof.sessions(), chainDeadline)))) {
                // Do not activate the entry after a downstream restart. Retire only this candidate.
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                        "恢复期间节点会话或授权变化，等待回收候选", System.currentTimeMillis()+1000, 1, System.currentTimeMillis());
                return R.err(202, "等待核实本轮整链恢复");
            }
            // A slow rollout must not be taken over while it is still advancing.
                if (operationMapper.update(null,new UpdateWrapper<EngineOperation>().eq("op_id",opId)
                        .in("phase",PHASE_PLANNED,PHASE_PREPARED,PHASE_DOWNSTREAM_READY,PHASE_ENTRY_COMMITTED)
                        .set("updated_at",System.currentTimeMillis()))!=1)
                    return R.err(202,"操作状态已变化，等待逐节点核实");
                String nodeDigest = computeDigestSha256(action + "|" + nextRev + "|" + policyEpoch + "|" + canonicalItems(items));

            if (preparing && operationNodeMapper != null) {
                EngineOperationNode opNode = new EngineOperationNode();
                opNode.setOpId(opId);
                opNode.setNodeId(nid);
                opNode.setSessionId(wsSessionId);
                opNode.setPhase(PHASE_PREPARED);
                opNode.setAck(false);
                opNode.setRetryCount(0);
                opNode.setUpdatedAt(now);
                operationNodeMapper.insert(opNode);
            }

            JSONObject reqPayload = buildPlanPayload(opId, commandId, action, "0",
                    preparing ? "PreparePlan" : "ActivatePlan", nid, nftSessionId,
                    "chain", chain.getId(), preparing ? 0L : nextRev, nextRev, policyEpoch, nodeDigest, 120, items);
            long nodeStart = System.currentTimeMillis();
            long nodeDeadline = Math.min(nodeStart + 120_000L, chainDeadline);
            reqPayload.put("leaseUntil", nodeDeadline);
            recordCommand(commandId, opId, nid, action, "0", wsSessionId, nodeDigest, PHASE_PREPARED, null, null, 1, 0L, null, now);

            PlanSendResult sendResult = sendPlanWithClockRetry(nid, wsSessionId, nftSessionId,
                    reqPayload, wsCmd, nodeDeadline, 120, !preparing);
            GostDto resp = sendResult.response();
            List<String> expectedRids = extractResourceIds(items);
            Outcome outcome = classifyOutcome(resp, expectedRids, !preparing, sendResult.v2(), 120);

            String nodeBindingId = Objects.equals(nid, entryNode.getId()) && chainBinding != null ? chainBinding.getBindingId() : null;

            if (outcome.status == OutcomeStatus.UNCONFIRMED) {
                markNodeOutcome(opId, nid, PHASE_APPLY_UNCONFIRMED, false, outcome.message, null);
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_UNCONFIRMED, outcome.message, now + 1000L, 1, now);
                recordCommand(commandId, opId, nid, action, "0", wsSessionId, nodeDigest,
                        PHASE_APPLY_UNCONFIRMED, outcome.failureCode, CAT_UNCONFIRMED, 1, now + 1000L, resp, now);
                upsertEngineResources("chain", chain.getId(), nid, items, nextRev, policyEpoch,
                        "unconfirmed", opId, nodeBindingId, (int)Math.min(120L, Math.max(0L,(chainDeadline-nodeStart)/1000)), nodeStart);
                if (reservationService != null) {
                    reservationService.updatePhaseByReservationId(opId, "UNCONFIRMED");
                }
                if (switches != null) switches.missingReply("chain", chain.getId(), nid, resp);
                return R.err(202, nodeLabel(nid) + "结果待核实，系统正在自动对账：" + outcome.message);
            }

            if (outcome.status == OutcomeStatus.FAILED) {
                markNodeOutcome(opId, nid, PHASE_FAILED, false, outcome.message, null);
                recordCommand(commandId, opId, nid, action, "0", wsSessionId, nodeDigest,
                        PHASE_FAILED, outcome.failureCode, CAT_DEFINITE_NOT_APPLIED, 1, 0L, resp, now);
                // Mark the decision before cleanup. Recovery must never publish a rejected candidate.
                updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                        outcome.message, System.currentTimeMillis() + 180_000L, 1, System.currentTimeMillis());
                boolean allAborted = true;
                List<Long> reverse = new ArrayList<>(activatedNodes);
                Collections.reverse(reverse);
                for (Long doneNid : reverse) {
                    if (!abortChainNode(chain.getId(), doneNid, nodePlanItems.get(doneNid), proof == null ? 0L : confirmedRev)) allAborted = false;
                }
                if (allAborted) {
                        if (chainBinding != null) accountingService.settleRetiredBindings(List.of(chainBinding.getBindingId()));
                        updateParentOperation(opId, PHASE_FAILED, CAT_DEFINITE_NOT_APPLIED, outcome.message, 0L, 1, now);
                    if (reservationService != null) {
                        reservationService.releaseByReservationId(opId);
                    }
                    return R.err(outcome.message);
                } else {
                    updateParentOperation(opId, PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                            outcome.message + "（部分候选清理待确认）", now + 1000L, 1, now);
                    return R.err(202, nodeLabel(nid) + "部署失败，部分下游候选待核实清理");
                }
            }

            activatedNodes.add(nid);
            markNodeOutcome(opId, nid, preparing ? PHASE_PREPARED : PHASE_CONFIRMED, true, null, outcome.actualDigest);
            recordCommand(commandId, opId, nid, action, "0", wsSessionId, nodeDigest,
                    PHASE_CONFIRMED, null, null, 1, 0L, resp, now);
            JSONObject respData = resp != null && resp.getData() instanceof JSONObject jo ? jo : null;
            int nodeLeaseSec = preparing ? 0 : remainingSeconds(respData, sendResult.sendStartedWallMs(), nodeDeadline, 120, sendResult.v2());
            upsertEngineResources("chain", chain.getId(), nid, items, nextRev, policyEpoch,
                    preparing ? (paused ? "paused" : "prepared") : "active", opId, nodeBindingId, nodeLeaseSec, sendResult.sendStartedWallMs());
            if (preparing) continue;
            if (!Objects.equals(nid, entryNode.getId())) {
                updateParentOperation(opId, PHASE_DOWNSTREAM_READY, null, null, 0L, 1, now);
            } else {
                updateParentOperation(opId, PHASE_ENTRY_COMMITTED, null, null, 0L, 1, now);
            }
        }
        if (preparing) updateParentOperation(opId, PHASE_PREPARED, null, null, 0L, 1, now);
        }

        try {
            commitState(() -> {
                JSONObject fmt3 = compiler.buildFormat3Snapshot(chain.getId(),opId,nextRev,policyEpoch,
                        entryNode,chain.getInPort(),endpointItems);
                if (forwardChainMapper == null || forwardChainMapper.update(null,new UpdateWrapper<ForwardChain>()
                        .eq("id",chain.getId()).eq("desired_rev",nextRev).eq("policy_epoch",policyEpoch)
                        .eq(proof != null, "status", 1)
                        .set("chain_engine","nftables").set("effective_engine","nftables").set("confirmed_rev",nextRev)
                        .set("status",paused ? 0 : 1)
                        .set("paths_json",chain.getPathsJson()).set("selected_path_index",chain.getSelectedPathIndex())
                        .set("endpoint_ports_json",fmt3.toJSONString())) != 1)
                    throw new IllegalStateException("转发链发布期间策略变化");
                if (reservationService != null) reservationService.updatePhaseByReservationId(opId,"ACTIVE");
                if (chainServices != null) chainServices.finishRecoveredChain(chain.getId(), nextRev);
                updateParentOperation(opId,PHASE_CONFIRMED,null,null,0,1,System.currentTimeMillis());
            });
        } catch (RuntimeException ex) {
            updateParentOperation(opId,PHASE_APPLY_UNCONFIRMED,CAT_UNCONFIRMED,"入口已应用，等待面板事务核实",now+1000,1,now);
            return R.err(202,"等待逐节点核实链路");
        }
        chain.setEffectiveEngine("nftables");
        chain.setConfirmedRev(nextRev);
        return R.ok(JSONObject.of("opId", opId, "revision", nextRev, "phase", PHASE_CONFIRMED));
    }

    // The entry may already be serving while the final DB commit is unconfirmed.
    // Stop both transports now, even if their resource rows have not been inserted.
    // The durable pause/delete job still verifies all resources and final accounting.
    public void fenceRecoveryEntry(ForwardChain chain, long epoch) {
        long id = chain.getId(), rev = chain.getDesiredRev();
        var ids = List.of(ChainPlanCompiler.resourceId(id, rev, "entry", "tcp"),
                ChainPlanCompiler.resourceId(id, rev, "entry", "udp"));
        if (!sendFenceForIds(chain.getInNodeId(), "chain", id, ids, rev, epoch))
            log.warn("转发链 #{} 取消恢复，入口阻断待核实", id);
    }

    public R fenceForwardChain(ForwardChain chain, boolean deleteConntrack) {
        if (chain == null || resourceMapper == null) return R.ok("无活跃资源");
        long now = System.currentTimeMillis();
        long newEpoch = (chain.getPolicyEpoch() == null ? 0L : chain.getPolicyEpoch()) + 1L;
        if (forwardChainMapper != null) {
            forwardChainMapper.update(null, new UpdateWrapper<ForwardChain>()
                    .eq("id", chain.getId())
                    .lt("policy_epoch", newEpoch)
                    .set("policy_epoch", newEpoch));
        }
        chain.setPolicyEpoch(newEpoch);
        bumpOwnerFloor("chain", chain.getId(), 0L, newEpoch, now);

        List<EngineResource> res = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", "chain").eq("owner_id", chain.getId()));
        if (res == null || res.isEmpty()) return R.ok("无活跃 nftables 链资源");
        Map<Long, List<String>> byNode = new HashMap<>();
        for (EngineResource r : res) {
            byNode.computeIfAbsent(r.getNodeId(), k -> new ArrayList<>()).add(r.getResourceId());
        }
        List<Long> order = new ArrayList<>();
        if (chain.getInNodeId() != null && byNode.containsKey(chain.getInNodeId())) {
            order.add(chain.getInNodeId());
        }
        List<Long> rest = new ArrayList<>();
        for (Long nid : byNode.keySet()) {
            if (!Objects.equals(nid, chain.getInNodeId())) rest.add(nid);
        }
        Collections.sort(rest);
        order.addAll(rest);

        for (Long nid : order) {
            JSONObject req = new JSONObject();
            req.put("schema", 2);
            req.put("operationId", "op-fence-ch-" + chain.getId() + "-" + nid + "-" + now);
            req.put("action", "fence");
            req.put("kind", "FenceService");
            req.put("nodeId", nid);
            req.put("sessionId", WebSocketServer.activeNftSessionId(nid));
            req.put("owner", Map.of("kind", "chain", "id", chain.getId()));
            req.put("policyEpoch", newEpoch);
            req.put("resourceIds", byNode.get(nid));
            req.put("deleteConntrack", deleteConntrack);
            GostDto resp = sendLifecycle(nid, req, "NftFenceService");
            if (!confirmedFence(resp,byNode.get(nid))) {
                if (switches != null) switches.receipt("chain", chain.getId(), nid, inspectRetireResponse(resp, List.of()));
                return R.err(202, nodeLabel(nid) + "等待阻断确认");
            }
            resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                    .eq("owner_kind", "chain").eq("owner_id", chain.getId()).eq("node_id", nid)
                    .set("state", "paused").set("policy_epoch", newEpoch).set("updated_at", now));
        }
        return R.ok("已阻断全链路 nftables 转发");
    }

    public R retireForwardChain(long chainId, boolean deleteConntrack) {
        if (accountingService != null) {
            accountingService.freezeBindingsForOwner("chain", chainId);
        }
        if (resourceMapper == null) {
            if (reservationService != null) {
                reservationService.releaseByOwner("chain", chainId);
            }
            return R.ok("已回收 nftables 链资源");
        }
        List<EngineResource> res = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", "chain").eq("owner_id", chainId));
        return retireChainResources(chainId, deleteConntrack, res, true,0);
    }

    public R retireForDomainRecovery(long chainId, long confirmed) {
        if (accountingService != null) accountingService.freezeBindingsForOwner("chain", chainId);
        List<EngineResource> rows = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind","chain").eq("owner_id",chainId));
        return retireChainResources(chainId, true, rows, true,confirmed);
    }

    private R retireChainResources(long chainId, boolean deleteConntrack, List<EngineResource> res, boolean wholeChain, long recovery) {
        if (res == null || res.isEmpty()) {
            if (wholeChain && reservationService != null) {
                reservationService.releaseByOwner("chain", chainId);
            }
            return R.ok("已回收 nftables 链资源");
        }
        Map<Long, List<String>> byNode = new HashMap<>();
        Long entryNodeId = null;
        for (EngineResource r : res) {
            byNode.computeIfAbsent(r.getNodeId(), k -> new ArrayList<>()).add(r.getResourceId());
            if ("entry".equals(r.getRole())) {
                entryNodeId = r.getNodeId();
            }
        }
        List<Long> order = new ArrayList<>();
        if (entryNodeId != null && byNode.containsKey(entryNodeId)) {
            order.add(entryNodeId);
        }
        List<Long> rest = new ArrayList<>();
        for (Long nid : byNode.keySet()) {
            if (!Objects.equals(nid, entryNodeId)) rest.add(nid);
        }
        Collections.sort(rest);
        order.addAll(rest);

        Map<Long, String> pendingMessages = new LinkedHashMap<>();
        long now = System.currentTimeMillis();
        for (Long nid : order) {
            List<String> rids = byNode.get(nid);
            JSONObject req = new JSONObject();
            req.put("schema", 2);
            req.put("operationId", "op-retire-ch-" + chainId + "-" + nid + "-" + now);
            req.put("action", "retire");
            req.put("kind", "RetirePlan");
            req.put("nodeId", nid);
            req.put("sessionId", WebSocketServer.activeNftSessionId(nid));
            req.put("owner", Map.of("kind", "chain", "id", chainId));
            req.put("resourceIds", rids);
            req.put("deleteConntrack", deleteConntrack);
            if (recovery>0) req.put("recoveryGeneration", recovery);
            GostDto resp = sendLifecycle(nid, req, "NftRetirePlan");
            RetireCheck check = inspectRetireResponse(resp, rids);
            if (switches != null && wholeChain) switches.receipt("chain", chainId, nid, check);
            if (!check.retiredIds.isEmpty()) {
                deleteConfirmedResources(new QueryWrapper<EngineResource>()
                        .eq("owner_kind", "chain").eq("owner_id", chainId)
                        .eq("node_id", nid).in("resource_id", check.retiredIds));
            }
            if (!check.drainingIds.isEmpty()) {
                resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                        .eq("owner_kind", "chain").eq("owner_id", chainId)
                        .eq("node_id", nid).in("resource_id", check.drainingIds)
                        .set("state", "draining").set("updated_at", now));
            }
            if (!check.allConfirmed) {
                pendingMessages.put(nid, check.message);
            }
        }
        if (!pendingMessages.isEmpty()) {
            return R.err(202, nodeMessages(pendingMessages));
        }
        Integer remaining = resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                .eq("owner_kind", "chain").eq("owner_id", chainId));
        if (remaining != null && remaining > 0) {
            return R.err(202, "仍有待确认资源未清理");
        }
        if (wholeChain && reservationService != null) {
            reservationService.releaseByOwner("chain", chainId);
        }
        return R.ok("已回收 nftables 链资源");
    }

    static JSONObject nodePlans(JSONObject stored) {
        // Earlier fastjson2 snapshots may contain numeric object keys instead of JSON strings.
        if (stored == null || !(stored.get("nodePlanItems") instanceof Map<?,?> raw)) return null;
        JSONObject normalized = new JSONObject();
        for (var group : raw.entrySet()) {
            String id = String.valueOf(group.getKey());
            if (!id.matches("[1-9][0-9]*") || normalized.containsKey(id)) return null;
            normalized.put(id,group.getValue());
        }
        return normalized;
    }

    public GostDto updateChainEntryNextHop(ForwardChain chain, Node entry, String nextHost, int nextPort) {
        if (entry == null || nextHost == null || nextHost.isBlank() || nextPort < 1 || nextPort > 65535)
            return switchError("入口路径参数不完整");
        return switchChainPair(chain, entry, "entry", "entry", Map.of("ip", nextHost, "port", nextPort), null);
    }

    // Only switch the ingress after both protocols and every downstream candidate
    // were confirmed together. An old snapshot must not supply a port for a new revision.
    public GostDto selectChainPair(ForwardChain chain, Node entry, JSONObject path, List<String> targets, String target) {
        int index = targets.indexOf(target);
        JSONObject snapshot = JSON.parseObject(chain.getEndpointPortsJson());
        if (index < 0 || snapshot == null || snapshot.getIntValue("format") != 3
                || !Objects.equals(snapshot.getLong("confirmedRevision"), chain.getConfirmedRev())
                || !Objects.equals(snapshot.getLong("policyEpoch"), chain.getPolicyEpoch())
                || entry == null || !Objects.equals(entry.getId(), chain.getInNodeId())) {
            return switchError("路径或目标版本未确认");
        }
        JSONArray endpoints = snapshot.getJSONArray("endpoints");
        JSONArray hops = path.getJSONArray("hops");
        if (hops == null || hops.isEmpty() || endpoints == null) return switchError("路径缺少后缀");
        int nextPort = -1;
        for (int h = 0; h < hops.size(); h++) {
            JSONObject hop = hops.getJSONObject(h);
            JSONObject ep = null;
            for (int i = 0; i < endpoints.size(); i++) {
                JSONObject candidate = endpoints.getJSONObject(i);
                if (Objects.equals(candidate.getString("suffixKey"), hop.getString("suffixKey"))
                        && Objects.equals(candidate.getLong("nodeId"), hop.getLong("nodeId"))) {
                    ep = candidate;
                    break;
                }
            }
            JSONArray ports = ep == null ? null : ep.getJSONArray("targetPorts");
            if (ports == null || ports.size() != targets.size() || ports.getIntValue(index) <= 0
                    || ports.getIntValue(index) > 65535 || ports.getIntValue(0) != hop.getIntValue("port")) {
                return switchError("目标独立端口未部署，请重新部署转发链");
            }
            if (h == 0) nextPort = ports.getIntValue(index);
        }
        return updateChainEntryNextHop(chain, entry, hops.getJSONObject(0).getString("host"), nextPort);
    }

    public GostDto pinChainExitTarget(ForwardChain chain, Node exit, String suffixKey, String target) {
        if (exit == null || suffixKey == null || target == null) return switchError("出口参数不完整");
        return switchChainPair(chain, exit, "exit", suffixKey, null, target);
    }

    private static GostDto switchError(String message) {
        GostDto error = new GostDto();
        error.setCode(1);
        error.setMsg(message);
        return error;
    }

    // Start with the confirmed, complete node plan. Peer sets and probe identities belong to the suffix.
    private GostDto switchChainPair(ForwardChain chain, Node node, String role, String suffix,
                                    Map<String, Object> next, String target) {
        if (chain == null || chain.getConfirmedRev() == null || !Objects.equals(chain.getConfirmedRev(), chain.getDesiredRev())
                || !Objects.equals(chain.getStatus(), 1)) return switchError("链路版本未确认");
        long rev = chain.getConfirmedRev();
        List<String> ids = List.of(ChainPlanCompiler.resourceId(chain.getId(), rev, suffix, "tcp"),
                ChainPlanCompiler.resourceId(chain.getId(), rev, suffix, "udp"));
        Map<String, Object> requested = null;
        if (next == null) {
            if (target == null || target.isBlank()) return switchError("缺少切换目标");
            try {
                var choices = ChainPlanCompiler.parseAndValidateTargets(target.trim(), 0);
                if (choices.size() != 1) return switchError("请指定一个目标");
                requested = choices.get(0);
            } catch (IllegalArgumentException invalid) {
                return switchError("目标地址格式无效");
            }
        }
        List<EngineResource> resources = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind","chain").eq("owner_id",chain.getId()).eq("node_id",node.getId())
                .eq("generation",rev).eq("policy_epoch",chain.getPolicyEpoch()).eq("state","active")
                .eq("role",role).in("resource_id",ids));
        if (resources.size() != 2 || !Objects.equals(resources.get(0).getOpId(), resources.get(1).getOpId()))
            return switchError("当前代 TCP 和 UDP 资源不完整");
        EngineOperation op = operationMapper.selectById(resources.get(0).getOpId());
        if (op == null || !PHASE_CONFIRMED.equals(op.getPhase()) || !Objects.equals(op.getRev(), rev))
            return switchError("未找到已确认的计划");
        JSONObject plan = nodePlans(JSON.parseObject(op.getNewPlan()));
        JSONArray group = plan == null ? null : plan.getJSONArray(String.valueOf(node.getId()));
        if (group == null) return switchError("计划中缺少节点");
        // The ingress may select a different relay or exit. Recheck the confirmed
        // candidate set in one query before issuing any switch command.
        if (engineGate != null) {
            String conflict = engineGate.chainPlanConflict(plan, resources.get(0).getFamily());
            if (conflict != null) return switchError(conflict);
        }
        List<Map<String,Object>> items = new ArrayList<>();
        for (int i=0; i<group.size(); i++) {
            JSONObject item = group.getJSONObject(i);
            if (!ids.contains(item.getString("resourceId"))) continue;
            if (next != null) item.put("next",next);
            else {
                JSONArray choices = item.getJSONArray("targets");
                JSONObject selected = null;
                for (int j=0; choices != null && j<choices.size(); j++) {
                    JSONObject t = choices.getJSONObject(j);
                    if (t != null && Objects.equals(t.getString("ip"), requested.get("ip"))
                            && (!"".equals(requested.get("ip")) || Objects.equals(t.getString("host"), requested.get("host")))
                            && Objects.equals(t.getInteger("port"), requested.get("port"))) selected = t;
                }
                if (selected == null || item.getJSONArray("allowedPeers") == null || item.getJSONArray("allowedPeers").isEmpty())
                    return switchError("目标或上游许可未确认");
                item.put("targets", List.of(selected));
                item.put("strategy","fifo");
            }
            items.add(item);
        }
        if (items.size()!=2 || !extractResourceIds(items).containsAll(ids)) return switchError("双协议计划不完整");
        long now = System.currentTimeMillis();
        String opId = "switch-" + UUID.randomUUID();
        String digest = computeDigestSha256("activate|"+rev+"|"+chain.getPolicyEpoch()+"|"+canonicalItems(items));
        String session = WebSocketServer.activeSessionId(node.getId());
        String nftSession = WebSocketServer.activeNftSessionId(node.getId());
        JSONObject payload = buildPlanPayload(opId, opId + ":activate", "activate", "0", "ActivatePlan",
                node.getId(), nftSession, "chain", chain.getId(), rev, rev,
                chain.getPolicyEpoch(), digest, 120, items);
        String switchId=opId+":activate";
        recordCommand(switchId,op.getOpId(),node.getId(),"activate","0",session,digest,
                PHASE_PLANNED,null,null,1,now+5000,null,now);
        long switchDeadline = now + 120_000L;
        PlanSendResult sendResult = sendPlanWithClockRetry(node.getId(), session, nftSession,
                payload, "NftActivatePlan", switchDeadline, 120, true);
        GostDto result = sendResult.response();
        Outcome outcome = classifyOutcome(result, ids, true, sendResult.v2(), 120);
        long leaseUntil = switchDeadline;
        if (outcome.status == OutcomeStatus.CONFIRMED && result != null && result.getData() instanceof JSONObject ackData) {
            int remSec = remainingSeconds(ackData, sendResult.sendStartedWallMs(), switchDeadline, 120, sendResult.v2());
            if (remSec > 0) {
                leaseUntil = Math.min(leaseUntil, sendResult.sendStartedWallMs() + remSec * 1000L);
            }
        }
        if (outcome.status==OutcomeStatus.UNCONFIRMED && session!=null
                && session.equals(WebSocketServer.activeSessionId(node.getId()))) {
            InspectCheck confirmation=inspectNodeResources(node.getId(),"chain",chain.getId(),opId,ids,rev,chain.getPolicyEpoch());
            long observed=confirmation.pairLease(next==null ? target : next.get("ip")+":"+next.get("port"), System.currentTimeMillis(), 120);
            if (observed>System.currentTimeMillis() && session.equals(WebSocketServer.activeSessionId(node.getId()))) {
                result=new GostDto();
                result.setCode(0);
                result.setMsg("切换目标已通过双协议回读确认");
                result.setData(confirmation.receipt);
                outcome=new Outcome(OutcomeStatus.CONFIRMED,null,null,confirmation.actualDigest);
                leaseUntil=Math.min(leaseUntil,observed);
            }
        }
        if (outcome.status != OutcomeStatus.CONFIRMED) {
            recordCommand(switchId,op.getOpId(),node.getId(),"activate","0",session,digest,
                    outcome.status==OutcomeStatus.FAILED ? PHASE_FAILED : PHASE_APPLY_UNCONFIRMED,
                    outcome.failureCode,null,1,0,result,System.currentTimeMillis());
            return switchError(outcome.message);
        }
        final long deadline=leaseUntil;
        final GostDto ack=result;
        String targetJson=JSON.toJSONString(next == null ? items.get(0).get("targets") : next);
        try {
            commitState(() -> {
                int saved=resourceMapper.update(null,new UpdateWrapper<EngineResource>()
                        .eq("owner_kind","chain").eq("owner_id",chain.getId()).eq("node_id",node.getId())
                        .eq("generation",rev).eq("policy_epoch",chain.getPolicyEpoch()).eq("state","active").in("resource_id",ids)
                        .set("target_json",targetJson).set("lease_until",deadline).set("updated_at",now));
                if (saved!=2) throw new IllegalStateException("待核实的资源已发生变化");
                recordCommand(switchId,op.getOpId(),node.getId(),"activate","0",session,digest,
                        PHASE_CONFIRMED,null,null,1,0,ack,System.currentTimeMillis());
            });
        } catch (RuntimeException changed) {
            recordCommand(switchId,op.getOpId(),node.getId(),"activate","0",session,digest,
                    PHASE_APPLY_UNCONFIRMED,null,CAT_UNCONFIRMED,1,0,ack,System.currentTimeMillis());
            return switchError("切换结果待重新核实");
        }
        return ack;
    }

    public R drainNodeToGost(long nodeId) {
        if (nodeMapper != null) {
            nodeMapper.update(null, new UpdateWrapper<Node>()
                    .eq("id", nodeId)
                    .set("nft_admin_state", "DRAINING"));
        }
        int migratedForwards = 0;
        String firstProblem = null;
        int migratedChains = 0;
        int waiting = 0;
        int failed = 0;
        for (Forward f : affectedForwards(nodeId)) {
            R result = ordinaryServices.restoreGost(f.getId(), f.getDesiredRev());
            Forward after = forwardMapper.selectById(f.getId());
            if (result != null && result.getCode() == 0 && after != null
                    && "gost".equals(after.getEffectiveEngine()) && "gost".equals(after.getForwardEngine())
                    && (Objects.equals(after.getStatus(), 1) || Objects.equals(after.getStatus(), 0))) migratedForwards++;
            else if (result != null && result.getCode() == 202) waiting++;
            else {
                failed++;
                if (firstProblem == null && result != null)
                    firstProblem = DisplayNames.rule(f.getName()) + "：" + result.getMsg();
            }
        }
        for (ForwardChain chain : affectedChains(nodeId, false)) {
            R result = chainServices.restoreGost(chain.getId(), chain.getDesiredRev());
            ForwardChain after = forwardChainMapper.selectById(chain.getId());
            if (result != null && result.getCode() == 0 && after != null
                    && "gost".equals(after.getEffectiveEngine()) && "gost".equals(after.getChainEngine())
                    && (Objects.equals(after.getStatus(), 1) || Objects.equals(after.getStatus(), 0))) migratedChains++;
            else if (result != null && result.getCode() == 202) waiting++;
            else {
                failed++;
                if (firstProblem == null && result != null) firstProblem = DisplayNames.chain(chain.getName()) + "：" + result.getMsg();
            }
        }
        if (waiting > 0 && failed == 0) return R.err(202, "已有 " + waiting + " 条规则正在迁回 GOST，完成后请再次确认关闭");
        // A failed or interrupted migration can leave resources without a visible owner.
        if (failed == 0 && resourceMapper != null && resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                .eq("node_id", nodeId).eq("engine", "nftables")) > 0) {
            return R.err("节点仍有待清理的 nftables 资源，维持 DRAINING，请完成核实后重试");
        }
        if (nodeMapper != null && failed == 0) {
            nodeMapper.update(null, new UpdateWrapper<Node>()
                    .eq("id", nodeId)
                    .set("nft_enabled", false)
                    .set("nft_admin_state", "OFF"));
        }
        return failed == 0
                ? R.ok(JSONObject.of("migratedForwards", migratedForwards, "migratedChains", migratedChains, "failed", 0))
                : R.err("部分规则迁回失败（成功转发 " + migratedForwards + "、链路 " + migratedChains + "，等待 " + waiting + "，失败 " + failed + "），节点维持 DRAINING 状态" + (firstProblem == null ? "" : "。"+firstProblem));
    }

    private boolean abortChainNode(long chainId, long nodeId, List<Map<String, Object>> items, long recoveryGeneration) {
        if (items == null || items.isEmpty()) return true;
        List<String> ids = extractResourceIds(items);
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", "op-abort-ch-" + chainId + "-" + nodeId + "-" + System.currentTimeMillis());
        if (recoveryGeneration > 0) req.put("recoveryGeneration", recoveryGeneration);
        req.put("action", "retire");
        req.put("kind", "RetirePlan");
        req.put("nodeId", nodeId);
        req.put("sessionId", WebSocketServer.activeNftSessionId(nodeId));
        req.put("owner", Map.of("kind", "chain", "id", chainId));
        req.put("resourceIds", ids);
        req.put("deleteConntrack", true);
        GostDto resp = sendLifecycle(nodeId, req, "NftRetirePlan");
        if (!inspectRetireResponse(resp, ids).allConfirmed) return false;
        if (resourceMapper != null) {
            deleteConfirmedResources(new QueryWrapper<EngineResource>()
                    .eq("owner_kind", "chain").eq("owner_id", chainId)
                    .eq("node_id", nodeId).in("resource_id", ids));
        }
        return true;
    }

    // Manual retries already hold this lock. Serialize automatic recovery receipts with
    // pause/delete and the normal chain publisher as well.
    @com.admin.common.annotation.SerializeNodePorts(boundedWait = true)
    public R reconcileChainRecovery(EngineOperation op) {
        return reconcileOperation(op, true);
    }

    public R reconcileOperation(EngineOperation op, boolean fromScheduler) {
        if (op == null || operationMapper == null) return R.err("操作不存在");
        long now = System.currentTimeMillis();
        if (!fromScheduler && op.getRetryAt()!=null && op.getRetryAt()>now)
            return R.err(202,"操作处于重试冷却期，请稍后核实");
        if (PHASE_APPLY_UNCONFIRMED.equals(op.getPhase())) {
            int claimed = operationMapper.update(null, new UpdateWrapper<EngineOperation>()
                    .eq("op_id", op.getOpId())
                    .eq("phase", PHASE_APPLY_UNCONFIRMED)
                .le("claim_until", now).le("retry_at",now)
                    .set("claim_until", now + 120_000L));
            if (claimed == 0) {
                return R.err(202, "任务已被其他执行器认领");
            }
            op.setClaimUntil(now + 120_000L);
        }
        if (!PHASE_APPLY_UNCONFIRMED.equals(op.getPhase())) {
            return R.ok("操作状态无需核实");
        }
        int nextAttempt = (op.getAttemptCount() == null ? 0 : op.getAttemptCount()) + 1;
        long backoff = Math.min(30_000L, 1000L * (1L << Math.min(nextAttempt - 1, 4)));

        String reason = "等待逐项核实";
        try {
            if ("chain".equals(op.getOwnerKind())) return recoverChain(op, nextAttempt, now);
            if ("forward".equals(op.getOwnerKind())) return recoverForward(op, nextAttempt, now);
        } catch (IllegalStateException ex) {
            reason = ex.getMessage();
        } catch (RuntimeException ex) {
            log.warn("Deferred operation {}",op.getOpId(),ex);
            reason="核实过程异常，已安排重试";
        }
        String category = CAT_CLEANUP_PENDING.equals(op.getFailureCategory()) ? CAT_CLEANUP_PENDING : CAT_UNCONFIRMED;
        long finished=System.currentTimeMillis();
        operationMapper.update(null,new UpdateWrapper<EngineOperation>()
                .eq("op_id",op.getOpId()).eq("phase",PHASE_APPLY_UNCONFIRMED).eq("claim_until",op.getClaimUntil())
                .set("failure_category",category).set("error",reason).set("retry_at",finished+backoff)
                .set("attempt_count",nextAttempt).set("claim_until",0L).set("updated_at",finished));
        return R.err(202, reason);
    }

    private record InventoryCheck(String session, String instance, List<String> ids) {}
    private final Map<Long, InventoryCheck> inspections = new LinkedHashMap<>();

    public void noteInventory(long node, JSONObject body) {
        if (!Boolean.TRUE.equals(body.get("nftInventoryComplete")) || capabilityRegistry==null) return;
        String session = WebSocketServer.activeSessionId(node);
        var cap = capabilityRegistry.getFreshLive(node,session);
        if (cap==null || cap.getInstanceId()==null || !cap.getInstanceId().equals(body.getString("nftInstanceId"))
                || !(body.get("nftResources") instanceof List<?> entries)) return;
        Map<String,String> reported = new LinkedHashMap<>();
        for (Object value : entries) {
            if (!(value instanceof Map<?,?> row) || !(row.get("resourceId") instanceof String id)
                    || id.isBlank() || !(row.get("state") instanceof String state)
                    || reported.putIfAbsent(id,state)!=null) return;
        }
        List<String> suspect = new ArrayList<>();
        for (var row : resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .select("resource_id","state","lease_until").eq("node_id",node).eq("engine","nftables"))) {
            String observed = reported.remove(row.getResourceId());
            if ("active".equals(row.getState()) && !"active".equals(observed)
                    && row.getLeaseUntil()!=null && row.getLeaseUntil()>0) suspect.add(row.getResourceId());
        }
        // Never retire or adopt unknown resources from an inventory snapshot.
        if (!reported.isEmpty()) log.warn("Node {} reported {} untracked nft resources",node,reported.size());
        suspect.addAll(reported.keySet());
        synchronized (inspections) {
            if (suspect.isEmpty()) inspections.remove(node);
            else inspections.put(node,new InventoryCheck(session,cap.getInstanceId(),
                    List.copyOf(suspect.subList(0,Math.min(128,suspect.size())))));
        }
    }

    // At most one independent inspection per sweep, outside /flow/config and the renewal thread.
    public void reconcileInventory() {
        long node;
        InventoryCheck check;
        synchronized (inspections) {
            if (inspections.isEmpty()) return;
            node=inspections.keySet().iterator().next();
            check=inspections.remove(node);
        }
        if (!check.session().equals(WebSocketServer.activeSessionId(node))) return;
        String session = WebSocketServer.activeNftSessionId(node);
        String op = "inventory-"+UUID.randomUUID();
        var req = JSONObject.of("schema",2,"operationId",op,"nodeId",node,"sessionId",session);
        req.put("kind","InspectPlan");
        req.put("action","inspect");
        req.put("resourceIds",check.ids());
        long sent = System.currentTimeMillis();
        var resp = WebSocketServer.send_msg(node,req,"NftInspectPlan","nftPlanV1");
        if (resp==null || resp.isUnconfirmed() || !Integer.valueOf(0).equals(resp.getCode())
                || !(resp.getData() instanceof JSONObject data) || !data.getBooleanValue("success")
                || !check.session().equals(WebSocketServer.activeSessionId(node)) || session==null
                || !session.equals(data.getString("sessionId")) || node!=data.getLongValue("nodeId")
                || !op.equals(data.getString("operationId")) || !check.instance().equals(data.getString("instanceId"))
                || !sameInstance(node,check.session(),data) || !data.getBooleanValue("complete")
                || !"INSPECTED".equals(data.getString("phase")) || data.getString("actualDigest")==null
                || !data.getString("actualDigest").matches("sha256:[a-f0-9]{64}")) return;
        JSONArray rows = data.getJSONArray("resourceResults");
        if (rows==null || rows.size()!=check.ids().size()) return;
        Set<String> pending = new HashSet<>(check.ids());
        List<String> missing = new ArrayList<>();
        for (int i=0;i<rows.size();i++) {
            JSONObject row = rows.getJSONObject(i);
            if (row==null || !pending.remove(row.getString("resourceId"))) return;
            if (!row.getBooleanValue("pendingIntent") && (Boolean.FALSE.equals(row.get("present"))
                    || row.getBooleanValue("verified") && row.getBooleanValue("fenced")))
                missing.add(row.getString("resourceId"));
        }
        if (missing.isEmpty()) return;
        // Expire the panel's stale positive indication, preserving ownership, billing and reservations.
        resourceMapper.update(null,new UpdateWrapper<EngineResource>().eq("node_id",node)
                .eq("state","active").eq("engine","nftables").in("resource_id",missing)
                .lt("updated_at",sent).set("lease_until",0L));
    }

    public boolean awaitingConfirmation(String kind, long id) {
        return operationMapper != null && operationMapper.selectCount(new QueryWrapper<EngineOperation>()
                .eq("owner_kind",kind).eq("owner_id",id)
                .in("phase", PHASE_PLANNED, PHASE_PREPARED, PHASE_DOWNSTREAM_READY, PHASE_ENTRY_COMMITTED, PHASE_APPLY_UNCONFIRMED)) > 0;
    }

    private boolean terminalRejection(Outcome outcome, JSONObject receipt) {
        return outcome.status==OutcomeStatus.FAILED && receipt!=null
                && CAT_DEFINITE_NOT_APPLIED.equals(receipt.getString("errorCategory"))
                && Boolean.FALSE.equals(receipt.getBoolean("success"));
    }

    private R cancelForwardRecovery(EngineOperation op,int attempt,long now,String reason) {
        // The quota worker owns cleanup after -2. Do not release reservations
        // just because the latest attempt failed before applying.
        commitState(() -> {
            forwardMapper.update(null,new UpdateWrapper<Forward>().eq("id",op.getOwnerId())
                    .eq("desired_rev",op.getRev()).eq("policy_epoch",op.getPolicyEpoch())
                    .in("status",-3,1).set("status",-2));
            updateParentOperation(op.getOpId(),PHASE_APPLY_UNCONFIRMED,CAT_CLEANUP_PENDING,reason,now+1000L,attempt,now);
        });
        return R.err(202,reason+"，等待核实并清理");
    }

    private void fenceCancelledRecovery(long id, long node, List<String> ids, long revision, long epoch) {
        Forward cancelled = forwardMapper.selectById(id);
        if (cancelled != null && Objects.equals(cancelled.getStatus(), -2)
                && Objects.equals(cancelled.getDesiredRev(), revision)
                && Objects.equals(cancelled.getPolicyEpoch(), epoch)
                && !sendFenceForIds(node, "forward", id, ids, revision, epoch)) {
            log.warn("Forward {} cancelled during recovery, fence pending", id);
        }
    }

    private R rollbackUndeliveredDomain(EngineOperation op, Forward current, JSONObject stored,
                                        List<Map<String,Object>> items, long node, int attempt, boolean auto, String session) {
        boolean gost = "migrate_to_nft".equals(op.getOperationKind()) && "gost".equals(current.getEffectiveEngine())
                && stored != null && stored.getBooleanValue("restoreGost");
        Long previous = stored == null ? null : auto ? stored.getLong("sourceEpoch") : previousEpoch(op);
        if (gost) previous = Objects.requireNonNullElse(previous, 0L);
        boolean restoreNft = (auto || "update".equals(op.getOperationKind())) && "nftables".equals(current.getEffectiveEngine())
                && current.getConfirmedRev() != null && current.getConfirmedRev() > 0 && previous != null && previous > 0;
        if (!gost && (!restoreNft || resourceMapper.selectCount(new QueryWrapper<EngineResource>()
                .eq("owner_kind","forward").eq("owner_id",op.getOwnerId()).eq("state","active")
                .eq("generation",current.getConfirmedRev()).eq("policy_epoch",previous)) != 2))
            return cancelForwardRecovery(op, attempt, System.currentTimeMillis(), "节点未收到域名配置，需重新执行检查");
        if (previous >= op.getPolicyEpoch() || !Objects.equals(current.getStatus(), -3))
            throw new IllegalStateException("等待核实原规则版本");
        String reason = gost ? "新配置未送达，已安排核实原 GOST 服务" : "新配置未送达，保留上次确认的规则";
        boolean rolled = ordinaryServices.rollbackUndelivered(current, auto ? op.getOpId() : null, previous, gost, () -> {
            String binding = (String) items.get(0).get("bindingId");
            if (binding == null || binding.isBlank() || !Objects.equals(binding,items.get(1).get("bindingId"))) return false;
            var filter = new QueryWrapper<EngineResource>().eq("op_id",op.getOpId()).eq("owner_kind","forward")
                    .eq("owner_id",op.getOwnerId()).eq("node_id",node).eq("generation",op.getRev())
                    .eq("binding_id",binding).eq("state","unconfirmed");
            if (resourceMapper.selectCount(filter) != 2) return false;
            accountingService.freezeBinding(binding);
            deleteConfirmedResources(filter);
            reservationService.releaseByReservationId(op.getOpId());
            markOperationOutcome(op.getOpId(),node,PHASE_FAILED,CAT_DEFINITE_NOT_APPLIED,false,reason,null,0,attempt);
            recordCommand(op.getOpId()+":"+node+":activate:0",op.getOpId(),node,"activate","0",session,
                    op.getRequestDigest(),PHASE_FAILED,"NOT_DELIVERED",CAT_DEFINITE_NOT_APPLIED,attempt,0,null,System.currentTimeMillis());
            return true;
        });
        if (!rolled) throw new IllegalStateException("等待核实原规则及授权状态");
        return R.err(409,reason);
    }

    private R recoverForward(EngineOperation op, int attempt, long now) {
        Forward current = forwardMapper.selectById(op.getOwnerId());
        String raw = op.getNewPlan();
        JSONObject stored = raw != null && raw.trim().startsWith("{") ? JSON.parseObject(raw) : null;
        Forward desired = stored == null ? current : stored.getObject("forward", Forward.class);
        Tunnel tunnel = desired == null ? null : tunnelMapper.selectById(desired.getTunnelId());
        Long node = stored == null ? (tunnel == null ? null : tunnel.getInNodeId()) : stored.getLong("nodeId");
        List<Map<String,Object>> items = parsePlanList(stored == null ? raw : stored.getString("items"));
        List<String> ids = extractResourceIds(items);
        if (node == null || desired == null || ids.isEmpty()) throw new IllegalStateException("等待原计划及节点信息");
        if (current == null || !List.of(1,-3).contains(current.getStatus()) || tunnel == null
                || !Objects.equals(tunnel.getInNodeId(),node) || !Objects.equals(current.getDesiredRev(), op.getRev())
                || !Objects.equals(current.getPolicyEpoch(),op.getPolicyEpoch())) {
            long fenceEpoch = current==null ? op.getPolicyEpoch() : Math.max(op.getPolicyEpoch(),current.getPolicyEpoch());
            if (!sendFenceForIds(node,"forward",op.getOwnerId(),ids,op.getRev(),fenceEpoch))
                throw new IllegalStateException("撤权后等待入口阻断确认");
            var cleaned=retireForwardResources(op.getOwnerId(),node,ids,true);
            if (cleaned.getCode()!=0) throw new IllegalStateException("等待撤销候选资源");
            if (reservationService!=null) reservationService.releaseByReservationId(op.getOpId());
            updateParentOperation(op.getOpId(),PHASE_ROLLED_BACK,null,"候选已回收",0,attempt,now);
            return R.err(409, "策略已改变");
        }
        boolean paused = Objects.equals(desired.getStatus(), 0);
        String action = paused ? "prepare" : "activate";
        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForForward();
            if (schemaErr != null) throw new IllegalStateException(schemaErr);
        }
        int leaseCap = forwardLeaseCapSeconds(node);
        long leaseCapMs = leaseCap * 1000L;
        boolean v2Node = WebSocketServer.supportsNftLeaseV2(node);
        boolean auto = "auto_recover".equals(op.getOperationKind());
        String recoveryWs = WebSocketServer.activeSessionId(node);
        String recoveryNft = WebSocketServer.activeNftSessionId(node);
        if (auto) {
            if (recoveryWs == null || recoveryNft == null || !WebSocketServer.online(node))
                throw new IllegalStateException("等待自动恢复节点上线");
            String live = NodeClockSync.liveInstance(capabilityRegistry, node, recoveryWs, recoveryNft);
            if (!v2Node || stored == null || paused || !Objects.equals(current.getConfirmedRev(), op.getExpectedRev())
                    || !EngineLeaseRecoveryService.ruleKey(current, tunnel).equals(stored.getString("sourceRule"))
                    || (live != null && !live.equals(stored.getString("sourceInstance")))) {
                return cancelForwardRecovery(op, attempt, now, "自动恢复的节点、协议或源规则已变化");
            }
            if (live == null) throw new IllegalStateException("等待自动恢复节点能力");
        }
        long authorizedUntil = eligibility == null ? now + leaseCapMs : eligibility.deadline(desired.getUserId(), tunnel.getId(), now + leaseCapMs);
        if (!paused && v2Node && authorizedUntil < System.currentTimeMillis() + NodeClockSync.MIN_SAFE_BUDGET_MS) {
            // A lost activation reply can hide a live, longer grant. There is no
            // safe budget to resume or retry. Persist cleanup before the fence RPC.
            R result = cancelForwardRecovery(op, attempt, now, "剩余授权不足，已中止恢复");
            fenceCancelledRecovery(op.getOwnerId(), node, ids, op.getRev(), op.getPolicyEpoch());
            return result;
        }
        if (authorizedUntil <= now || CAT_CLEANUP_PENDING.equals(op.getFailureCategory()))
            return cancelForwardRecovery(op,attempt,now,"授权已失效或部署被拒绝");
        InspectCheck check = inspectNodeResources(node,"forward",op.getOwnerId(),op.getOpId(),ids,op.getRev(),op.getPolicyEpoch());
        // An activation may be durably installed yet already expired when the
        // panel returns. Record that generation with zero lease. No activation
        // is sent here; the next attempt requires a new full owner audit.
        boolean checkedDomain = !paused && items.stream().anyMatch(DomainDeployment::needsCheck);
        boolean stoppedDomain = checkedDomain && !auto && check.allStopped;
        boolean absentDomain = checkedDomain && check.nonePresent;
        boolean installedExpired = (auto || stoppedDomain) && check.allStopped;
        String verifiedInstance = auto ? stored.getString("sourceInstance") : null;
        if (!auto && (stoppedDomain || absentDomain)) {
            if (!v2Node || !WebSocketServer.supportsNftDomainV1(node) || recoveryWs==null || recoveryNft==null)
                throw new IllegalStateException("等待域名节点新会话就绪");
            verifiedInstance = NodeClockSync.liveInstance(capabilityRegistry,node,recoveryWs,recoveryNft);
        }
        if (auto || stoppedDomain || absentDomain) {
            JSONObject observed = check.receipt;
            if (ids.size() != 2 || observed == null || !Boolean.TRUE.equals(observed.get("complete"))
                    || !ownerMatches(observed, "forward", op.getOwnerId()) || !"INSPECTED".equals(observed.getString("phase"))
                    || observed.getLongValue("clockEpoch") <= 0 || !recoveryNft.equals(observed.getString("sessionId"))
                    || verifiedInstance==null || !verifiedInstance.equals(observed.getString("instanceId")))
                throw new IllegalStateException("等待核实自动恢复候选代次");
            if ((check.allPresent || installedExpired) && (!Objects.equals(op.getRev(), observed.getLong("observedRevision"))
                    || !Objects.equals(op.getPolicyEpoch(), observed.getLong("policyEpoch"))))
                throw new IllegalStateException("自动恢复的代次与核查结果不符");
            if (installedExpired && check.forbiddenStop)
                return cancelForwardRecovery(op, attempt, now, "候选已封停，暂停原因不允许自动恢复");
        }
        long leaseAnchor = now;
        if (!installedExpired && !(paused ? check.prepared : check.allPresent)) {
            if ((!check.nonePresent && !check.mayReplay(action, op.getRequestDigest()))
                    || !ordinaryServices.mayRecover(current, desired)) throw new IllegalStateException("等待核实入口与授权");
            EngineLeaseRecoveryService.RecoveryProof replayProof = null;
            if (auto) {
                if (!check.nonePresent || leaseRecovery == null) {
                    return cancelForwardRecovery(op, attempt, now, "候选在节点上仍有未决操作，停止自动重放");
                }
                var audit = leaseRecovery.auditForRecovery(node, op.getOwnerId(), System.currentTimeMillis(), op, stored);
                if (audit.decision() == EngineLeaseRecoveryService.AuditDecision.FORBIDDEN)
                    return cancelForwardRecovery(op, attempt, now, "自动恢复复核未通过 " + audit.reason());
                if (audit.decision() != EngineLeaseRecoveryService.AuditDecision.PROCEED || audit.proof() == null)
                    throw new IllegalStateException("等待复核原属主资源及计量 " + audit.reason());
                replayProof = audit.proof();
                if (!Objects.equals(recoveryWs, replayProof.wsSession()) || !Objects.equals(recoveryNft, replayProof.nftSession()))
                    throw new IllegalStateException("复核期间节点已换连");
            }
            if (absentDomain) {
                // Inspect and Activate share the node's single change worker.
                // A matching complete absence result excludes queued work and
                // pending intents. A new session cannot reuse a resolutionRef.
                if (!Objects.equals(verifiedInstance, NodeClockSync.liveInstance(capabilityRegistry,node,recoveryWs,recoveryNft))
                        || check.receipt.getLongValue("observedRevision") >= op.getRev()
                        || check.receipt.getLongValue("observedRevision") < Objects.requireNonNullElse(op.getExpectedRev(),0L))
                    throw new IllegalStateException("等待核实未送达配置的节点与代次");
                return rollbackUndeliveredDomain(op, current, stored, items, node, attempt, auto, recoveryWs);
            }
            String command = op.getOpId() + ":" + node + ":" + action + ":0";
            String wsSession = WebSocketServer.activeSessionId(node);
            String nftSession = WebSocketServer.activeNftSessionId(node);
            JSONObject request = buildPlanPayload(op.getOpId(),command,action,"0",paused ? "PreparePlan" : "ActivatePlan",node,
                    nftSession,"forward",op.getOwnerId(),op.getExpectedRev(),op.getRev(),
                    op.getPolicyEpoch(),op.getRequestDigest(),leaseCap,items);
            long deadline = authorizedUntil;
            if (eligibility != null) {
                deadline = eligibility.deadline(desired.getUserId(), tunnel.getId(), System.currentTimeMillis() + leaseCapMs);
                long minLeadMs = v2Node ? NodeClockSync.MIN_SAFE_BUDGET_MS : 1000L;
                if (deadline <= System.currentTimeMillis() + minLeadMs) throw new IllegalStateException("恢复时授权已失效");
                authorizedUntil = deadline;
            }
            PlanSendResult sendResult = sendPlanWithClockRetry(node, wsSession, nftSession,
                    request, paused ? "NftPreparePlan" : "NftActivatePlan", deadline, leaseCap, !paused, replayProof);
            leaseAnchor = sendResult.sendStartedWallMs();
            GostDto response = sendResult.response();
            Outcome outcome = classifyOutcome(response, ids, !paused, sendResult.v2(), leaseCap);
            check.actualDigest = outcome.actualDigest;
            check.receipt = response!=null && response.getData() instanceof JSONObject payload ? payload : null;
            if (terminalRejection(outcome,check.receipt))
                return cancelForwardRecovery(op,attempt,now,"节点明确拒绝重放");
            if (outcome.status != OutcomeStatus.CONFIRMED)
                throw new IllegalStateException("重发原指令后等待回执");
        }
        // Inspection reports a previously installed lease. Clipping it to a recently
        // shortened grant would hide the need for a cut from the post-commit scan.
        long receiptLimit = v2Node && check.allPresent ? leaseAnchor + leaseCapMs : authorizedUntil;
        int observedLeaseSec = paused || installedExpired ? 0
                : remainingSeconds(check.receipt, leaseAnchor, receiptLimit, leaseCap, v2Node);
        if ((auto || stoppedDomain) && (!WebSocketServer.supportsNftLeaseV2(node) || check.receipt == null
                || !Objects.equals(recoveryNft, check.receipt.getString("sessionId"))
                || !Objects.equals(verifiedInstance, check.receipt.getString("instanceId"))
                || !Objects.equals(verifiedInstance, NodeClockSync.liveInstance(capabilityRegistry, node, recoveryWs, recoveryNft))
                || (!installedExpired && observedLeaseSec <= 0)))
            throw new IllegalStateException("自动恢复确认时会话或租约依据已变化");
        final long finalLeaseAnchor = leaseAnchor;
        boolean[] committed = {false};
        commitState(() -> {
            if (!ordinaryServices.confirmRecovered(current, desired, op.getRev(), op.getPolicyEpoch(),
                    "create".equals(op.getOperationKind()), auto ? op.getOpId() : null))
                return; // finish() may have committed the cancellation transition to -2.
            upsertEngineResources("forward",op.getOwnerId(),node,items,op.getRev(),op.getPolicyEpoch(),paused ? "paused" : "active",
                    op.getOpId(),(String)items.get(0).get("bindingId"),
                    observedLeaseSec, finalLeaseAnchor);
            drainOlderForwards(op.getOwnerId(), op.getRev(), now);
            if (reservationService != null) reservationService.updatePhaseByReservationId(op.getOpId(),"ACTIVE");
            markOperationOutcome(op.getOpId(),node,PHASE_CONFIRMED,null,true,null,check.actualDigest,0,attempt);
            committed[0]=true;
        });
        if (!committed[0]) {
            if (auto) fenceCancelledRecovery(op.getOwnerId(), node, ids, op.getRev(), op.getPolicyEpoch());
            throw new IllegalStateException("等待授权事务确认");
        }
        if (auto && leaseRecovery != null) leaseRecovery.clearBackoff(op.getOwnerId());
        if (installedExpired) return R.ok("已核实候选代次，租约已停止，等待重新审核");
        if (!paused) recheckForwardDeadline(desired);
        return R.ok("入口已核实");
    }

    // Publish downstream first. Recovery inspects this same order in reverse.
    static List<Long> downstreamFirst(long entry, Collection<Long> nodes, List<JSONObject> endpoints) {
        Map<Long, Integer> depth = new HashMap<>();
        for (JSONObject ep : endpoints) {
            JSONArray suffix = ep.getJSONArray("suffixNodeIds");
            if (suffix != null) depth.merge(ep.getLongValue("nodeId"), suffix.size(), Math::max);
        }
        List<Long> ordered = new ArrayList<>(nodes);
        ordered.remove(Long.valueOf(entry));
        ordered.sort(Comparator.<Long>comparingInt(id -> depth.getOrDefault(id, Integer.MAX_VALUE))
                .thenComparingLong(Long::longValue));
        ordered.add(entry);
        return ordered;
    }

    // A slow multi-node inspection can take more than one claim period.
    // Extend only the original claim and stop before sending if it was lost.
    private void maintainClaim(EngineOperation op) {
        long now = System.currentTimeMillis();
        Long claim = op.getClaimUntil();
        if (claim == null || claim <= now) throw new IllegalStateException("核实操作已超时，等待重新认领");
        if (claim - now > 60_000L) return;
        long extended = now + 120_000L;
        if (operationMapper.update(null, new UpdateWrapper<EngineOperation>()
                .eq("op_id", op.getOpId()).eq("phase", PHASE_APPLY_UNCONFIRMED)
                .eq("claim_until", claim).set("claim_until", extended).set("updated_at", now)) != 1)
            throw new IllegalStateException("操作已由其他执行器接管");
        op.setClaimUntil(extended);
    }

    private EngineEligibilityService.PreflightResult preflightCandidate(ForwardChain chain) {
        if (engineGate == null) return null;
        var dto = new com.admin.common.dto.ForwardChainDto();
        org.springframework.beans.BeanUtils.copyProperties(chain, dto);
        dto.setChainEngine("nftables");
        dto.setHops(JSON.parseArray(chain.getHopsJson(), com.admin.common.dto.ForwardChainDto.Hop.class));
        return engineGate.preflightChain(dto, chain.getId());
    }

    private R recoverChain(EngineOperation op, int attempt, long now) {
        ForwardChain chain = forwardChainMapper.selectById(op.getOwnerId());
        JSONObject plan = JSON.parseObject(op.getNewPlan());
        JSONObject groups = nodePlans(plan);
        long entry = plan.getLongValue("entryNodeId");
        boolean paused = plan.getBooleanValue("paused");
        if (groups == null || !groups.containsKey(String.valueOf(entry))) throw new IllegalStateException("缺少原入口清单");
        if (CAT_CLEANUP_PENDING.equals(op.getFailureCategory())) {
            List<String> order = new ArrayList<>(groups.keySet());
            order.remove(String.valueOf(entry));
            order.add(0, String.valueOf(entry));
            for (String key : order) {
                maintainClaim(op);
                var items = parsePlanList(groups.getString(key));
                if (items.isEmpty() || !sendFenceForIds(Long.parseLong(key),"chain",op.getOwnerId(),
                        extractResourceIds(items),op.getRev(),chain==null ? op.getPolicyEpoch(): Math.max(chain.getPolicyEpoch(),op.getPolicyEpoch()))
                        || !abortChainNode(op.getOwnerId(), Long.parseLong(key), items,
                                ChainLeaseRecoveryService.OPERATION.equals(op.getOperationKind())
                                        ? Objects.requireNonNullElse(op.getExpectedRev(), 0L) : 0L))
                    throw new IllegalStateException(nodeLabel(Long.parseLong(key)) + "等待清理失败的候选资源");
            }
            if (reservationService != null) reservationService.releaseByReservationId(op.getOpId());
            if (accountingService!=null && plan.getString("entryBindingId")!=null)
                accountingService.settleRetiredBindings(List.of(plan.getString("entryBindingId")));
            updateParentOperation(op.getOpId(), PHASE_FAILED, CAT_DEFINITE_NOT_APPLIED, "部署失败，候选资源已清理", 0, attempt, now);
            return R.err(409, "部署失败，候选资源已清理");
        }
        boolean automatic = ChainLeaseRecoveryService.OPERATION.equals(op.getOperationKind());
        if (chain == null || !Objects.equals(chain.getDesiredRev(),op.getRev()) || !Objects.equals(chain.getPolicyEpoch(),op.getPolicyEpoch())
                || automatic && (!ChainLeaseRecoveryService.enabled(chain) || paused)) {
            List<String> cleanupOrder = new ArrayList<>(groups.keySet());
            cleanupOrder.remove(String.valueOf(entry));
            cleanupOrder.add(0,String.valueOf(entry));
            for (String key : cleanupOrder) {
                maintainClaim(op);
                List<String> ids = extractResourceIds(parsePlanList(groups.getString(key)));
                if (!sendFenceForIds(Long.parseLong(key),"chain",op.getOwnerId(),ids,op.getRev(),chain==null ? op.getPolicyEpoch() : Math.max(chain.getPolicyEpoch(),op.getPolicyEpoch())))
                    throw new IllegalStateException("等待撤销旧版本候选");
            }
            updateParentOperation(op.getOpId(),PHASE_APPLY_UNCONFIRMED,CAT_CLEANUP_PENDING,"链路版本已变更",now+1000,attempt,now);
            return R.err(409,"链路版本已变更");
        }
        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForChain();
            if (schemaErr != null) throw new IllegalStateException(schemaErr);
        }
        long chainDeadline = eligibility==null ? now+120_000 :
                eligibility.deadlines(Set.of(chain.getId()),true).getOrDefault(chain.getId(),0L);
        if (chainDeadline<=now+1000) {
            updateParentOperation(op.getOpId(),PHASE_APPLY_UNCONFIRMED,CAT_CLEANUP_PENDING,"所属账号已失效",now+1000,attempt,now);
            return R.err(202,"等待清理失效的候选");
        }
        List<JSONObject> endpoints = plan.getJSONArray("endpointItems").toJavaList(JSONObject.class);
        List<Long> nodes = downstreamFirst(entry, groups.keySet().stream().map(Long::valueOf).toList(), endpoints);
        // A persisted domain attempt has no reusable resolutionRef. After a
        // lost reply only a fully installed chain can be confirmed in place.
        // Otherwise recover from the journal after retiring this candidate.
        boolean checkedChain = automatic || !paused && nodes.stream()
                .flatMap(node -> parsePlanList(groups.getString(String.valueOf(node))).stream())
                .anyMatch(DomainDeployment::needsCheck);
        var sessions = checkedChain ? chainRecovery.liveSessions(nodes) : null;
        if (checkedChain && sessions.isEmpty()) throw new IllegalStateException("等待全部 V2 节点就绪");
        // Inspect entry first. An uncertain entry must never trigger downstream teardown.
        Map<Long,InspectCheck> observed = new HashMap<>();
        for (int i = nodes.size()-1; i>=0; i--) {
            maintainClaim(op);
            long node = nodes.get(i);
            var ids = extractResourceIds(parsePlanList(groups.getString(String.valueOf(node))));
            InspectCheck check = inspectNodeResources(node,"chain",chain.getId(),op.getOpId(),ids,op.getRev(),op.getPolicyEpoch());
            if (!check.allPresent && !check.prepared && !check.nonePresent && check.replayAction == null
                    && !(checkedChain && check.allStopped && !check.forbiddenStop))
                throw new IllegalStateException(nodeLabel(node) + "等待完整回读");
            observed.put(node,check);
        }
        if (checkedChain) {
            // Adopt a complete, verified generation after a lost final reply. Never re-activate
            // a partially installed automatic candidate. Fence and retire only its exact IDs
            // before the durable lease_deploy task allocates a new revision.
            // The administrator may have disabled a node while the panel was down.
            var live = observed.values().stream().allMatch(check -> check.allPresent)
                    ? preflightCandidate(chain) : null;
            if (!automatic && !sessions.equals(chainRecovery.liveSessions(nodes)))
                throw new IllegalStateException("核实时节点会话已变化，等待重新读取");
            if (live == null || !live.isEligible() || live.conflictsWithBindings(groups)
                    || (automatic && !chainRecovery.current(op, sessions, chainDeadline))) {
                updateParentOperation(op.getOpId(), PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                        "恢复候选不完整或部署条件已变化，等待回收", System.currentTimeMillis()+1000, attempt, now);
                return R.err(202, "等待重新部署整链");
            }
        }
        for (boolean prepare : paused ? List.of(true) : List.of(true,false)) {
            for (long node : nodes) {
                maintainClaim(op);
                var items = parsePlanList(groups.getString(String.valueOf(node)));
                InspectCheck check = observed.get(node);
                if (paused && (check.allPresent || "activate".equals(check.replayAction))) throw new IllegalStateException("暂停候选异常激活");
                if (prepare && "activate".equals(check.replayAction)) continue;
                if (!check.allPresent && !(prepare && check.prepared)) {
                    var live = preflightCandidate(chain);
                    // Never replay the previous public-IP binding or mutate a signed revision in place.
                    if (live != null && live.conflictsWithBindings(groups)) {
                        updateParentOperation(op.getOpId(), PHASE_APPLY_UNCONFIRMED, CAT_CLEANUP_PENDING,
                                "转发链本机地址已变化，等待回收旧计划", System.currentTimeMillis()+1000, attempt, now);
                        return R.err(202, "转发链本机地址已变化，等待回收后重新部署");
                    }
                    if (live == null || !live.isEligible())
                        throw new IllegalStateException("当前节点或链路不再符合重放要求");
                    String action = prepare ? "prepare" : "activate";
                    String command = op.getOpId()+":"+node+":"+action+":0";
                    String digest = computeDigestSha256(action+"|"+op.getRev()+"|"+op.getPolicyEpoch()+"|"+canonicalItems(items));
                    if (action.equals(check.replayAction) && !check.mayReplay(action, digest))
                        throw new IllegalStateException("等待匹配原始指令摘要");
                    String nftSession = WebSocketServer.activeNftSessionId(node);
                    String session = WebSocketServer.activeSessionId(node);
                    JSONObject request = buildPlanPayload(op.getOpId(),command,action,"0",prepare?"PreparePlan":"ActivatePlan",node,
                            nftSession,"chain",chain.getId(),prepare?0:op.getRev(),op.getRev(),
                            op.getPolicyEpoch(),digest,120,items);
                    long nodeDeadline = Math.min(System.currentTimeMillis() + 120_000L, chainDeadline);
                    PlanSendResult sendResult = sendPlanWithClockRetry(node, session, nftSession,
                            request, prepare ? "NftPreparePlan" : "NftActivatePlan", nodeDeadline, 120, !prepare);
                    GostDto resp = sendResult.response();
                    Outcome result = classifyOutcome(resp, extractResourceIds(items), !prepare, sendResult.v2(), 120);
                    check.receipt = resp!=null && resp.getData() instanceof JSONObject payload ? payload : null;
                    if (terminalRejection(result,check.receipt)) {
                        updateParentOperation(op.getOpId(),PHASE_APPLY_UNCONFIRMED,CAT_CLEANUP_PENDING,
                                "节点明确拒绝重放，等待回收",System.currentTimeMillis()+1000,attempt,now);
                        return R.err(202,"等待清理失败候选");
                    }
                    if (result.status!=OutcomeStatus.CONFIRMED) throw new IllegalStateException(nodeLabel(node) + "等待确认");
                    check.actualDigest = result.actualDigest;
                    recordCommand(command,op.getOpId(),node,action,"0",session,digest,PHASE_CONFIRMED,null,null,attempt,0,resp,now);
                }
                if (prepare && !paused) continue;
                boolean nodeV2 = WebSocketServer.supportsNftLeaseV2(node);
                upsertEngineResources("chain",chain.getId(),node,items,op.getRev(),op.getPolicyEpoch(),paused?"paused":"active",
                        op.getOpId(),node == entry ? plan.getString("entryBindingId") : null,
                        paused ? 0 : remainingSeconds(check.receipt,now,chainDeadline,120,nodeV2),now);
                markNodeOutcome(op.getOpId(),node,PHASE_CONFIRMED,true,null,check.actualDigest);
            }
        }
        maintainClaim(op);
        Node entryNode = nodeMapper.selectById(entry);
        JSONObject fmt = compiler.buildFormat3Snapshot(chain.getId(),op.getOpId(),op.getRev(),op.getPolicyEpoch(),entryNode,plan.getIntValue("inPort"),endpoints);
        commitState(() -> {
            int changed = forwardChainMapper.update(null,new UpdateWrapper<ForwardChain>().eq("id",chain.getId())
                    .eq("desired_rev",op.getRev()).eq("policy_epoch",op.getPolicyEpoch()).eq(automatic, "status", 1)
                    .set("confirmed_rev",op.getRev())
                    .set("effective_engine","nftables").set("chain_engine","nftables").set("status",paused?0:1)
                    .set("endpoint_ports_json",fmt.toJSONString()).set(plan.containsKey("paths"),"paths_json",plan.getString("paths"))
                    .set(plan.containsKey("selected"),"selected_path_index",plan.getInteger("selected")));
            if (changed!=1) throw new IllegalStateException("链路版本已变化");
            if (reservationService != null) reservationService.updatePhaseByReservationId(op.getOpId(),"ACTIVE");
            chainServices.finishRecoveredChain(chain.getId(),op.getRev());
            updateParentOperation(op.getOpId(),PHASE_CONFIRMED,null,null,0,attempt,now);
        });
        return R.ok("全链路逐节点核实完成");
    }

    private void drainOlderForwards(long id, long revision, long now) {
        if (resourceMapper != null) resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                .eq("owner_kind","forward").eq("owner_id",id).lt("generation",revision)
                .set("state","draining").set("updated_at",now));
    }

    private long portOwnerCursor, portNodeCursor;

    // Audit at most one node/owner per sweep, outside the allocation lock.
    // Include reservations left behind by versions predating this reconciler.
    public void reconcileChainPorts() {
        if (reservationService == null || forwardChainMapper == null || resourceMapper == null || compiler == null) return;
        var rows = reservationService.unusedChainPorts(portOwnerCursor, portNodeCursor);
        if (rows == null || rows.isEmpty()) {
            portOwnerCursor = portNodeCursor = 0;
            return;
        }
        long owner = portOwnerCursor = rows.get(0).getOwnerId();
        long node = portNodeCursor = rows.get(0).getNodeId();
        var chain = forwardChainMapper.selectById(owner);
        if (chain == null || chain.getConfirmedRev() == null ||
                compiler.detectEndpointPortsFormat(chain.getEndpointPortsJson()) != ChainPlanCompiler.FORMAT_NFT_V3) return;
        var snapshot = JSON.parseObject(chain.getEndpointPortsJson());
        if (!Objects.equals(snapshot.getLong("confirmedRevision"), chain.getConfirmedRev())
                || snapshot.getJSONArray("endpoints") == null || snapshot.getJSONArray("endpoints").isEmpty()
                || snapshot.getJSONArray("draining") != null && !snapshot.getJSONArray("draining").isEmpty()) return;
        var used = compiler.collectPortsByNode(chain.getEndpointPortsJson(), System.currentTimeMillis()).getOrDefault(node, Set.of());
        var candidates = rows.stream().filter(r -> r.getOwnerId() == owner && r.getNodeId() == node
                && !used.contains(r.getPort())).toList();
        if (candidates.isEmpty()) return;
        var audit = inspectOwnerForRecovery(node, "chain", owner);
        if (!audit.ok() || audit.anyPendingIntent() || audit.anyCounterGap()) return;
        var known = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("node_id", node).eq("owner_kind", "chain").eq("owner_id", owner));
        Set<String> ids = new HashSet<>();
        for (var row : known) ids.add(row.getResourceId());
        for (var observed : audit.resources()) {
            if (observed.pendingIntent() || !ids.remove(observed.resourceId())) return;
        }
        if (ids.isEmpty()) reservationService.releaseUnusedChainPorts(candidates, chain.getConfirmedRev());
    }

    public void reconcileDraining() {
        if (resourceMapper == null) return;
        List<EngineResource> draining = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .in("state", "draining", "retiring")
                // The recovery worker owns this phase. A generic retire has no
                // confirmed generation and would discard the exit's DNS backup.
                .notExists("SELECT 1 FROM chain_cleanup cc WHERE engine_resource.owner_kind='chain' " +
                        "AND cc.chain_id=engine_resource.owner_id AND cc.kind='lease_retire'")
                .orderByAsc("updated_at").last("LIMIT 20"));
        if (draining == null || draining.isEmpty()) return;
        Map<String, List<EngineResource>> grouped = new LinkedHashMap<>();
        for (EngineResource r : draining) {
            if (r == null || r.getOwnerKind() == null || r.getOwnerId() == null || r.getNodeId() == null) continue;
            String key = r.getOwnerKind() + ":" + r.getOwnerId() + ":" + r.getNodeId();
            grouped.computeIfAbsent(key, k -> new ArrayList<>()).add(r);
        }
        for (List<EngineResource> grp : grouped.values()) {
            EngineResource first = grp.get(0);
            List<String> rids = new ArrayList<>(grp.size());
            for (EngineResource r : grp) rids.add(r.getResourceId());
            // Rotate failed attempts too. A disconnected node must not monopolize the oldest 20 slots.
            try {
                resourceMapper.update(null, new UpdateWrapper<EngineResource>()
                        .eq("node_id", first.getNodeId()).in("resource_id", rids)
                        .in("state", "draining", "retiring").set("updated_at", System.currentTimeMillis()));
                if ("forward".equals(first.getOwnerKind())) {
                    retireForwardResources(first.getOwnerId(), first.getNodeId(), rids, false);
                } else if ("chain".equals(first.getOwnerKind())) {
                    retireChainResources(first.getOwnerId(), false, grp, false,0);
                }
            } catch (RuntimeException e) {
                log.warn("资源排空稍后重试，节点 {}，所属 {} #{}", first.getNodeId(), first.getOwnerKind(), first.getOwnerId(), e);
            }
        }
    }

    private enum OutcomeStatus { CONFIRMED, UNCONFIRMED, FAILED }

    private static final class Outcome {
        final OutcomeStatus status;
        final String failureCode;
        final String message;
        final String actualDigest;
        Outcome(OutcomeStatus status, String failureCode, String message, String actualDigest) {
            this.status = status;
            this.failureCode = failureCode;
            this.message = message;
            this.actualDigest = actualDigest;
        }
    }

    static final class RetireCheck {
        boolean allConfirmed = true;
        final List<String> retiredIds = new ArrayList<>();
        final List<String> drainingIds = new ArrayList<>();
        String message = "回收失败";
        String problem = "UNCONFIRMED";
        final List<JSONObject> details = new ArrayList<>();
    }

    private static boolean withinRequestedLease(JSONObject receipt, long started, long deadline, int maximum) {
        var rows = receipt.getJSONArray("resourceResults");
        if (rows == null || rows.isEmpty()) return false;
        for (int i = 0; i < rows.size(); i++) {
            JSONObject row = rows.getJSONObject(i);
            if (row == null) return false;
            long seconds = row.getLongValue("leaseRemaining");
            if (seconds <= 0 || seconds > maximum || started + seconds * 1000L > deadline) return false;
        }
        return true;
    }

    static int remainingSeconds(JSONObject receipt, long started, long deadline, int maximum) {
        boolean v2 = receipt != null && receipt.getIntValue("leaseVersion") == 2;
        return remainingSeconds(receipt, started, deadline, maximum, v2);
    }

    static int remainingSeconds(JSONObject receipt, long started, long deadline, int maximum, boolean v2) {
        long end = Math.min(deadline, started + maximum * 1000L);
        JSONArray rows = receipt == null ? null : receipt.getJSONArray("resourceResults");
        if (rows == null || rows.isEmpty()) return 0;
        for (int i = 0; i < rows.size(); i++) {
            JSONObject row = rows.getJSONObject(i);
            if (row == null || !row.getBooleanValue("present")) return 0;
            long rawRem = row.getLongValue("leaseRemaining");
            if (v2 && (rawRem <= 0 || rawRem > maximum)) return 0;
            long seconds = Math.min(maximum, rawRem);
            if (seconds <= 0) return 0;
            end = Math.min(end, started + seconds * 1000L);
            if (!v2 && row.getLongValue("leaseUntil") > 0) {
                end = Math.min(end, row.getLongValue("leaseUntil"));
            }
        }
        return (int) Math.max(0, (end - started) / 1000L);
    }

    static final class InspectCheck {
        boolean allPresent;
        boolean allStopped;
        boolean forbiddenStop;
        boolean nonePresent;
        boolean prepared;
        String actualDigest;
        String replayAction;
        String replayDigest;
        JSONObject receipt;

        long pairLease(String destination) {
            return pairLease(destination, System.currentTimeMillis(), 120);
        }

        long pairLease(String destination, long now, int maximum) {
            if (!allPresent || receipt==null || !receipt.getBooleanValue("complete")
                    || !"INSPECTED".equals(receipt.getString("phase"))) return 0;
            var rows=receipt.getJSONArray("resourceResults");
            if (rows==null || rows.size()!=2) return 0;
            boolean v2Receipt = receipt.getIntValue("leaseVersion") == 2 || receipt.getLongValue("clockEpoch") > 0;
            long until=Long.MAX_VALUE;
            for (int i=0;i<2;i++) {
                JSONObject row=rows.getJSONObject(i);
                if (!sameDestination(destination,row.getString("observedTarget"))) return 0;
                long remSec = row.getLongValue("leaseRemaining");
                if (v2Receipt && remSec > maximum) return 0;
                if (remSec > 0) {
                    long byRem = now + Math.min(maximum, remSec) * 1000L;
                    until = Math.min(until, byRem);
                    if (!v2Receipt && row.getLongValue("leaseUntil") > 0) {
                        until = Math.min(until, row.getLongValue("leaseUntil"));
                    }
                } else if (!v2Receipt) {
                    until = Math.min(until, row.getLongValue("leaseUntil"));
                } else {
                    return 0;
                }
            }
            return until == Long.MAX_VALUE ? 0 : until;
        }

        private static boolean sameDestination(String expected,String observed) {
            if (expected==null || observed==null) return false;
            int a=expected.lastIndexOf(':'), b=observed.lastIndexOf(':');
            return a>0 && b>0 && expected.substring(a).equals(observed.substring(b))
                    && ChainPlanCompiler.unmapIpLiteral(expected.substring(0,a))
                        .equals(ChainPlanCompiler.unmapIpLiteral(observed.substring(0,b)));
        }


        boolean mayReplay(String action, String digest) {
            return action.equals(replayAction) && replayDigest != null && replayDigest.equals(digest);
        }
    }

    private InspectCheck inspectNodeResources(long nodeId, String ownerKind, long ownerId, String opId, List<String> rids, Long revision, Long epoch) {
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", opId);
        req.put("action", "inspect");
        req.put("kind", "InspectPlan");
        req.put("nodeId", nodeId);
        req.put("sessionId", WebSocketServer.activeNftSessionId(nodeId));
        req.put("owner", Map.of("kind", ownerKind, "id", ownerId));
        req.put("resourceIds", rids);
        req.put("revision", revision);
        req.put("policyEpoch", epoch);
        GostDto resp = WebSocketServer.send_msg(nodeId, req, "NftInspectPlan", "nftPlanV1");
        if (!Objects.equals(req.getString("sessionId"), WebSocketServer.activeNftSessionId(nodeId))
                || resp == null || resp.isUnconfirmed() || !Integer.valueOf(0).equals(resp.getCode()) || !(resp.getData() instanceof JSONObject d)) {
            return new InspectCheck();
        }
        if (!sameInstance(nodeId,WebSocketServer.activeSessionId(nodeId),d)
                || d.getString("actualDigest")==null || !d.getString("actualDigest").matches("sha256:[a-f0-9]{64}"))
            return new InspectCheck();
        return checkInspection(req, d, rids, revision, epoch);
    }

    static InspectCheck checkInspection(JSONObject req, JSONObject d, List<String> rids, Long revision, Long epoch) {
        InspectCheck ic = new InspectCheck();
        ic.receipt = d;
        ic.actualDigest = d.getString("actualDigest");
        if (ic.actualDigest == null || ic.actualDigest.isBlank() || req.getString("sessionId") == null) return ic;
        JSONArray arr = d.getJSONArray("resourceResults");
        if (arr == null || arr.size() != rids.size() || rids.isEmpty() || !d.getBooleanValue("success")
                || !Objects.equals(req.getString("sessionId"), d.getString("sessionId")) || !Objects.equals(req.getLong("nodeId"), d.getLong("nodeId"))
                || !Objects.equals(req.getString("operationId"), d.getString("operationId")) || d.getString("nextCursor") != null) return ic;
        Set<String> pending = new HashSet<>(rids);
        int absent = 0, active = 0, staged = 0, unresolved = 0, stopped = 0;
        String prefix = req.getString("operationId") + ":" + req.getLong("nodeId") + ":";
        String action = null, digest = null;
        for (int i = 0; i < arr.size(); i++) {
            JSONObject item = arr.getJSONObject(i);
            if (item == null || !pending.remove(item.getString("resourceId"))
                    || !(item.get("present") instanceof Boolean) || item.getBooleanValue("draining")) return ic;
            if (item.getBooleanValue("pendingIntent")) {
                String command = item.getString("pendingCommand");
                String candidate = (prefix + "activate:0").equals(command) ? "activate"
                        : (prefix + "prepare:0").equals(command) ? "prepare" : null;
                String hash = item.getString("pendingDigest");
                if (candidate == null || hash == null || hash.isBlank()
                        || !Objects.equals(item.getLong("generation"), revision)
                        || !Objects.equals(item.getLong("policyEpoch"), epoch)
                        || unresolved > 0 && (!candidate.equals(action) || !hash.equals(digest))) return ic;
                action = candidate;
                digest = hash;
                unresolved++;
                continue;
            }
            if (!item.getBooleanValue("present")) { absent++; continue; }
            if (!item.getBooleanValue("verified") || !item.containsKey("fenced")
                    || !Objects.equals(item.getLong("generation"),revision)
                    || !Objects.equals(item.getLong("policyEpoch"),epoch)) return ic;
            if ("paused".equals(item.getString("state")) && Boolean.TRUE.equals(item.get("fenced"))
                    && item.getLongValue("leaseRemaining") == 0) {
                String reason = item.getString("pauseReason");
                if (reason == null || !EngineLeaseRecoveryService.ALLOWED_PAUSE_REASONS.contains(reason)) ic.forbiddenStop = true;
                stopped++;
            } else if ("prepared".equals(item.getString("state")) && item.getBooleanValue("fenced")) staged++;
            else if ("active".equals(item.getString("state")) && !item.getBooleanValue("fenced")
                    && item.getLongValue("leaseRemaining") > 0) active++;
        }
        if (unresolved == rids.size()) {
            ic.replayAction = action;
            ic.replayDigest = digest;
        }
        ic.allPresent = active == rids.size();
        ic.allStopped = stopped == rids.size();
        ic.prepared = staged == rids.size();
        ic.nonePresent = absent == rids.size();
        return ic;
    }

    private boolean sendFenceForIds(long nodeId, String ownerKind, long ownerId, List<String> rids, Long rev, long epoch) {
        return confirmedFence(fenceForIds(nodeId, ownerKind, ownerId, rids, rev, epoch), rids);
    }

    private GostDto fenceForIds(long nodeId, String ownerKind, long ownerId, List<String> rids, Long rev, long epoch) {
        JSONObject req = new JSONObject();
        req.put("schema", 2);
        req.put("operationId", "op-fence-iso-" + ownerId + "-" + System.currentTimeMillis());
        req.put("action", "fence");
        req.put("kind", "FenceService");
        req.put("nodeId", nodeId);
        req.put("sessionId", WebSocketServer.activeNftSessionId(nodeId));
        req.put("owner", Map.of("kind", ownerKind, "id", ownerId));
        req.put("revision", rev == null ? 0L : rev);
        req.put("policyEpoch", epoch);
        req.put("resourceIds", rids);
        req.put("deleteConntrack", true);
        return sendLifecycle(nodeId, req, "NftFenceService");
    }

    static RetireCheck inspectRetireResponse(GostDto resp, List<String> requestedIds) {
        RetireCheck rc = new RetireCheck();
        rc.allConfirmed = false;
        rc.message = "缺少有效的逐项回收证据，等待核实";
        if (resp != null && "PRE_SEND_OFFLINE".equals(resp.getTransportStatus())) {
            rc.problem = "OFFLINE";
            rc.message = "节点离线，等待重新连接";
        } else if (resp == null || resp.isUnconfirmed() || "TIMEOUT".equals(resp.getTransportStatus())
                || "IN_FLIGHT_DISCONNECT".equals(resp.getTransportStatus())) {
            rc.problem = "TIMEOUT";
            rc.message = "回收回执超时或连接中断，等待核实";
        }
        if (resp == null || resp.isUnconfirmed() || "TIMEOUT".equals(resp.getTransportStatus())
                || "IN_FLIGHT_DISCONNECT".equals(resp.getTransportStatus())
                || !(resp.getData() instanceof JSONObject d)) return rc;
        boolean success = Integer.valueOf(0).equals(resp.getCode()) && Boolean.TRUE.equals(d.get("success"));
        boolean partial = resp.getCode() != null && resp.getCode() != 0 && Boolean.FALSE.equals(d.get("success"))
                && CAT_CLEANUP_PENDING.equals(d.getString("failureCode"))
                && CAT_CLEANUP_PENDING.equals(d.getString("errorCategory"));
        if (!success && !partial) return rc;
        JSONArray arr = d.getJSONArray("resourceResults");
        if (arr == null || requestedIds.isEmpty() || arr.size() != requestedIds.size()) return rc;
        // Validate the entire envelope before letting the caller release any row.
        Set<String> missing = new HashSet<>(requestedIds);
        List<String> retired = new ArrayList<>(), draining = new ArrayList<>();
        for (int i = 0; i < arr.size(); i++) {
            JSONObject st = arr.getJSONObject(i);
            if (st == null || !missing.remove(st.getString("resourceId")) || st.getBooleanValue("pendingIntent")
                    || !(st.get("present") instanceof Boolean) || !(st.get("activeFlows") instanceof Number flows)) return rc;
            String rid = st.getString("resourceId");
            if (!st.getBooleanValue("present") && !st.getBooleanValue("draining") && flows.longValue() == 0) retired.add(rid);
            else draining.add(rid);
        }
        if (!missing.isEmpty() || success != draining.isEmpty()) return rc;
        rc.retiredIds.addAll(retired);
        rc.drainingIds.addAll(draining);
        rc.allConfirmed = success;
        rc.problem = null;
        if (partial) {
            boolean usage = false, cleanupError = false;
            long active = 0;
            for (int i = 0; i < arr.size(); i++) {
                JSONObject row = arr.getJSONObject(i);
                long count = row.getLongValue("activeFlows");
                String rid = row.getString("resourceId");
                if (!row.getBooleanValue("present") && !row.getBooleanValue("draining") && count == 0) continue;
                String reason = row.getString("reason");
                boolean waiting = "USAGE_PENDING".equals(reason);
                boolean error = count < 0 || !waiting && !"ACTIVE_FLOWS_REMAINING".equals(reason);
                cleanupError |= error;
                usage |= waiting;
                active += Math.max(0, count);
                rc.details.add(JSONObject.of("resourceId", rid, "activeFlows", count,
                        "reason", error ? "CLEANUP_FAILED" : reason));
            }
            List<String> reasons = new ArrayList<>();
            if (usage) reasons.add("等待最后一笔计量确认");
            if (active > 0) reasons.add("仍有 " + active + " 条活动连接");
            if (cleanupError) {
                rc.problem = "CLEANUP_FAILED";
                reasons.add("节点清理未成功，将重试");
            }
            rc.message = reasons.isEmpty() ? "等待回收确认" : String.join("，", reasons);
        }
        return rc;
    }

    // Called only for authenticated plan receipts, after matching the request
    // tuple. A rejected first append made no kernel change. A checkpoint
    // failure after publication and any ambiguous transport still need inspect.
    static boolean journalRejectedBeforeApply(JSONObject receipt) {
        return receipt != null && receipt.getIntValue("leaseVersion")==2
                && "JOURNAL_FAILED".equals(receipt.getString("failureCode"))
                && Boolean.FALSE.equals(receipt.get("success"))
                && CAT_DEFINITE_NOT_APPLIED.equals(receipt.getString("errorCategory"))
                && Boolean.FALSE.equals(receipt.get("retryable"))
                && ("prepare".equals(receipt.getString("action")) || "activate".equals(receipt.getString("action")))
                && !receipt.containsKey("actualDigest") && !receipt.containsKey("resourceResults");
    }

    private Outcome classifyOutcome(GostDto resp, List<String> expectedRids, boolean expectActive) {
        return classifyOutcome(resp, expectedRids, expectActive, false, Integer.MAX_VALUE);
    }

    private Outcome classifyOutcome(GostDto resp, List<String> expectedRids, boolean expectActive,
                                    boolean expectV2, int maxLeaseSec) {
        if (resp == null) {
            return new Outcome(OutcomeStatus.UNCONFIRMED, "APPLY_UNCONFIRMED", "节点未响应", null);
        }
        String ts = resp.getTransportStatus();
        if (resp.isUnconfirmed() || "TIMEOUT".equals(ts) || "IN_FLIGHT_DISCONNECT".equals(ts)) {
            return new Outcome(OutcomeStatus.UNCONFIRMED, "APPLY_UNCONFIRMED",
                    resp.getMsg() != null ? resp.getMsg() : "等待响应超时", null);
        }
        JSONObject d = resp.getData() instanceof JSONObject jo ? jo : null;
        if (expectV2 && journalRejectedBeforeApply(d))
            return new Outcome(OutcomeStatus.FAILED, "JOURNAL_FAILED", "节点无法写入部署日志，未应用新配置，请检查存储后重试", null);
        String digest = d != null ? d.getString("actualDigest") : null;
        if (digest != null && digest.length() > 96)
            return new Outcome(OutcomeStatus.UNCONFIRMED, "READBACK_MISMATCH", "回执摘要过长，等待核实", null);
        if (Integer.valueOf(0).equals(resp.getCode())) {
            if (d != null && Boolean.FALSE.equals(d.getBoolean("success"))) {
                String fc = d.getString("failureCode");
                String ec = d.getString("errorCategory");
                if ("UNCONFIRMED".equals(ec) || "APPLY_UNCONFIRMED".equals(fc) || "READBACK_MISMATCH".equals(fc) || "JOURNAL_FAILED".equals(fc)) {
                    return new Outcome(OutcomeStatus.UNCONFIRMED, fc, d.getString("message"), digest);
                }
                return new Outcome(OutcomeStatus.FAILED, fc, d.getString("message"), digest);
            }
            if (expectV2 && (d == null || d.getIntValue("leaseVersion") != 2)) {
                return new Outcome(OutcomeStatus.UNCONFIRMED, "READBACK_MISMATCH",
                        "V2 会话返回非 V2 租约回执，拒绝静默降级", digest);
            }
            JSONArray results = d != null ? d.getJSONArray("resourceResults") : null;
            if (expectedRids != null && !expectedRids.isEmpty()) {
                if (results == null || results.size() != expectedRids.size() || !Boolean.TRUE.equals(d.getBoolean("success")))
                    return new Outcome(OutcomeStatus.UNCONFIRMED, "READBACK_MISMATCH", "逐项回读数量与计划不符", digest);
                Map<String, JSONObject> byId = new HashMap<>();
                for (int i = 0; i < results.size(); i++) {
                    JSONObject r = results.getJSONObject(i);
                    if (r != null && r.getString("resourceId") != null) {
                        byId.put(r.getString("resourceId"), r);
                    }
                }
                for (String rid : expectedRids) {
                    JSONObject st = byId.get(rid);
                    if (st == null || !st.getBooleanValue("present") || st.getBooleanValue("pendingIntent")
                            || st.getBooleanValue("draining") || !st.containsKey("fenced")
                            || st.getBooleanValue("fenced") == expectActive
                            || (expectActive && (st.getLongValue("leaseRemaining") <= 0 || st.getLongValue("leaseRemaining") > maxLeaseSec))) {
                        return new Outcome(OutcomeStatus.UNCONFIRMED, "READBACK_MISMATCH",
                                "节点回读未完整确认所有资源", digest);
                    }
                }
            }
            return new Outcome(OutcomeStatus.CONFIRMED, null, null, digest);
        }
        String fc = d != null ? d.getString("failureCode") : resp.getErrorKind();
        String ec = d != null ? d.getString("errorCategory") : null;
        String msg = resp.getMsg() != null ? resp.getMsg() : (d != null ? d.getString("message") : "节点执行失败");
        if ("UNCONFIRMED".equals(ec) || "APPLY_UNCONFIRMED".equals(fc) || "READBACK_MISMATCH".equals(fc) || "JOURNAL_FAILED".equals(fc)) {
            return new Outcome(OutcomeStatus.UNCONFIRMED, fc != null ? fc : "APPLY_UNCONFIRMED", msg, digest);
        }
        return new Outcome(OutcomeStatus.FAILED, fc, msg, digest);
    }

    private long[] nextRevisionAndEpoch(String ownerKind, long ownerId, Long curDesiredRev, Long curPolicyEpoch, boolean bumpPolicy, long now) {
        long rev = Objects.requireNonNullElse(curDesiredRev, 0L);
        long epoch = Objects.requireNonNullElse(curPolicyEpoch, 0L);
        if (ownerFloorMapper == null) return new long[]{rev + 1, bumpPolicy ? epoch + 1 : epoch};
        long[] result = new long[2];
        commitState(() -> {
            // Lock or create the row before reading. Concurrent pause and deploy
            // must never lower the policy floor or allocate the same revision.
            bumpOwnerFloor(ownerKind, ownerId, rev, epoch, now);
            EngineOwnerFloor floor = ownerFloorMapper.selectOne(new QueryWrapper<EngineOwnerFloor>()
                    .eq("owner_kind", ownerKind).eq("owner_id", ownerId).last("FOR UPDATE"));
            long base = floor == null ? rev : Math.max(rev, Objects.requireNonNullElse(floor.getMaxRev(), 0L));
            long policy = floor == null ? epoch : Math.max(epoch, Objects.requireNonNullElse(floor.getMaxPolicyEpoch(), 0L));
            result[0] = Math.incrementExact(base);
            result[1] = bumpPolicy ? Math.incrementExact(policy) : policy;
            bumpOwnerFloor(ownerKind, ownerId, result[0], result[1], now);
        });
        return result;
    }

    private void bumpOwnerFloor(String ownerKind, long ownerId, long minRev, long minEpoch, long now) {
        if (ownerFloorMapper == null) return;
        EngineOwnerFloor row = new EngineOwnerFloor();
        row.setOwnerKind(ownerKind);
        row.setOwnerId(ownerId);
        row.setMaxRev(minRev);
        row.setMaxPolicyEpoch(minEpoch);
        row.setUpdatedAt(now);
        ownerFloorMapper.raiseFloor(row);
    }

    private JSONObject buildPlanPayload(String opId, String commandId, String action, String stepId,
                                      String kind, long nodeId, String sessionId,
                                      String ownerKind, long ownerId, long expectedRev, long rev, long policyEpoch,
                                      String requestDigest, int leaseSeconds, List<Map<String, Object>> items) {
        JSONObject reqPayload = new JSONObject();
        reqPayload.put("schema", 2);
        reqPayload.put("operationId", opId);
        reqPayload.put("commandId", commandId);
        reqPayload.put("action", action);
        reqPayload.put("stepId", stepId);
        reqPayload.put("kind", kind);
        reqPayload.put("nodeId", nodeId);
        reqPayload.put("sessionId", sessionId);
        reqPayload.put("owner", Map.of("kind", ownerKind, "id", ownerId));
        reqPayload.put("expectedRevision", expectedRev);
        reqPayload.put("revision", rev);
        reqPayload.put("policyEpoch", policyEpoch);
        reqPayload.put("requestDigest", requestDigest);
        reqPayload.put("planDigest", requestDigest);
        reqPayload.put("leaseSeconds", leaseSeconds);
        reqPayload.put("items", items);
        DomainDeployment.attach(reqPayload, nodeId, sessionId, ownerKind, ownerId, rev, policyEpoch);
        return reqPayload;
    }

    private GostDto sendWithSession(long nodeId, String wsSessionId, JSONObject payload, String type, String cap) {
        GostDto result = wsSessionId == null || wsSessionId.isBlank()
                ? WebSocketServer.send_msg(nodeId, payload, type, cap)
                : WebSocketServer.withProbeSessions(Map.of(nodeId, wsSessionId),
                        () -> WebSocketServer.send_msg(nodeId, payload, type, cap));
        if (result == null || result.isUnconfirmed()) return result;
        if (!Integer.valueOf(0).equals(result.getCode()) && !(result.getData() instanceof JSONObject)) return result;
        if (result.getData() instanceof JSONObject receipt && matchesPlanReceipt(payload, receipt)
                && (!receipt.getBooleanValue("success") || sameInstance(nodeId, wsSessionId, receipt))
                && Objects.equals(wsSessionId, WebSocketServer.activeSessionId(nodeId))) return result;
        GostDto unknown = switchError("节点回执与本次部署的会话、阶段、版本或摘要不匹配");
        unknown.setUnconfirmed(true);
        return unknown;
    }

    private boolean sameInstance(long nodeId,String session,JSONObject receipt) {
        var cap = capabilityRegistry==null ? null : capabilityRegistry.getFreshLive(nodeId,session);
        return cap!=null && Objects.equals(cap.getInstanceId(),receipt.getString("instanceId"))
                && Objects.equals(cap.getBootId(),receipt.getString("bootId"))
                && Objects.equals(cap.getNetns(),receipt.getString("netns"));
    }

    static boolean matchesPlanReceipt(JSONObject request, JSONObject receipt) {
        for (String key : List.of("operationId", "commandId", "action", "stepId", "sessionId",
                "nodeId", "revision", "policyEpoch", "requestDigest")) {
            String expected = request.getString(key);
            if (expected == null || expected.isBlank() || !expected.equals(receipt.getString(key))) return false;
        }
        if (!receipt.getBooleanValue("success")) return true;
        if (request.getIntValue("leaseVersion") != receipt.getIntValue("leaseVersion")) return false;
        String phase = "prepare".equals(request.getString("action")) ? "PREPARED" : "ACTIVE";
        if (!phase.equals(receipt.getString("phase")) || receipt.getString("actualDigest") == null
                || receipt.getString("actualDigest").isBlank()) return false;
        JSONArray rows = receipt.getJSONArray("resourceResults");
        if (rows == null || rows.isEmpty()) return false;
        StringJoiner proof = new StringJoiner("|");
        for (String field : List.of("requestDigest","instanceId","bootId","netns","kernelDigest")) {
            String value = receipt.getString(field);
            if (value==null || value.isBlank()) return false;
            proof.add(value);
        }
        if (!receipt.getString("kernelDigest").matches("sha256:[a-f0-9]{64}")) return false;
        for (int i = 0; i < rows.size(); i++) {
            JSONObject row = rows.getJSONObject(i);
            if (row==null || !row.getBooleanValue("verified") || !row.getBooleanValue("present")
                    || row.getIntValue("token")<=0 || !Objects.equals(row.getLong("generation"), request.getLong("revision"))
                    || !Objects.equals(row.getLong("policyEpoch"),request.getLong("policyEpoch"))) return false;
            StringJoiner item = new StringJoiner(":");
            for (String field : List.of("resourceId","token","generation","policyEpoch","present","verified","fenced","draining")) {
                if (row.get(field)==null) return false;
                item.add(row.getString(field));
            }
            proof.add(item.toString());
        }
        return computeDigestSha256(proof.toString()).equals(receipt.getString("actualDigest"));
    }

    private void recordCommand(String commandId, String opId, long nodeId, String action, String stepId,
                               String sessionId, String reqDigest, String phase, String failureCode, String failureCategory,
                               int attemptCount, long nextRetryAt, GostDto resp, long now) {
        if (operationCommandMapper == null) return;
        EngineOperationCommand cmd = operationCommandMapper.selectById(commandId);
        boolean insert = (cmd == null);
        if (cmd == null) {
            cmd = new EngineOperationCommand();
            cmd.setCommandId(commandId);
            cmd.setOpId(opId);
            cmd.setNodeId(nodeId);
            cmd.setAction(action);
            cmd.setStepId(stepId);
        }
        cmd.setSessionId(sessionId);
        cmd.setRequestDigest(reqDigest);
        cmd.setPhase(phase);
        cmd.setFailureCode(failureCode!=null && failureCode.length()>48 ? "INVALID_FAILURE_CODE" : failureCode);
        cmd.setFailureCategory(failureCategory);
        cmd.setAttemptCount(attemptCount);
        cmd.setNextRetryAt(nextRetryAt);
        cmd.setUpdatedAt(now);
        if (resp != null && resp.getData() instanceof JSONObject jo) {
            if (jo.getString("actualDigest")!=null && jo.getString("actualDigest").length()<=96) cmd.setActualDigest(jo.getString("actualDigest"));
            if (jo.getString("bootId")!=null && jo.getString("bootId").length()<=64) cmd.setBootId(jo.getString("bootId"));
            cmd.setLastReceipt(jo.toJSONString());
        }
        if (insert) {
            operationCommandMapper.insert(cmd);
        } else {
            operationCommandMapper.updateById(cmd);
        }
    }

    private void markOperationOutcome(String opId, long nodeId, String phase, String failureCategory, boolean ack,
                                      String error, String actualDigest, long retryAt, int attemptCount) {
        long now = System.currentTimeMillis();
        updateParentOperation(opId, phase, failureCategory, error, retryAt, attemptCount, now);
        markNodeOutcome(opId, nodeId, phase, ack, error, actualDigest);
    }

    private void updateParentOperation(String opId, String phase, String failureCategory, String error, long retryAt, int attemptCount, long now) {
        if (operationMapper != null) {
            operationMapper.update(null, new UpdateWrapper<EngineOperation>()
                    .eq("op_id", opId).ne("phase", PHASE_ROLLED_BACK)
                    .set("phase", phase)
                    .set("failure_category", failureCategory)
                    .set("error", error)
                    .set("retry_at", retryAt)
                    .set("attempt_count", attemptCount)
                    .set("claim_until", 0L)
                    .set("updated_at", System.currentTimeMillis()));
        }
    }

    private void markNodeOutcome(String opId, long nodeId, String phase, boolean ack, String error, String actualDigest) {
        long now = System.currentTimeMillis();
        if (operationNodeMapper != null) {
            operationNodeMapper.update(null, new UpdateWrapper<EngineOperationNode>()
                    .eq("op_id", opId)
                    .eq("node_id", nodeId)
                    .set("phase", phase)
                    .set("ack", ack)
                    .set("error", error)
                    .set("actual_digest", actualDigest != null && actualDigest.length() <= 96 ? actualDigest : null)
                    .set("updated_at", now));
        }
    }

    private void upsertEngineResources(String ownerKind, long ownerId, long nodeId,
                                       List<Map<String, Object>> items, long generation, long policyEpoch,
                                       String state, String opId, String bindingId, int leaseSec, long now) {
        if (resourceMapper == null || items == null || items.isEmpty()) return;
        List<EngineResource> rows = new ArrayList<>(items.size());
        for (Map<String, Object> it : items) {
            String rid = String.valueOf(it.get("resourceId"));
            EngineResource r = new EngineResource();
            r.setNodeId(nodeId);
            r.setResourceId(rid);
            r.setOwnerKind(ownerKind);
            r.setOwnerId(ownerId);
            r.setGeneration(generation);
            r.setPolicyEpoch(policyEpoch);
            r.setRole(String.valueOf(it.get("role")));
            r.setProtocol(String.valueOf(it.get("transport")));
            r.setFamily(((Number) it.get("family")).intValue());
            Map<?, ?> listen = (Map<?, ?>) it.get("listen");
            r.setListenIp(String.valueOf(listen.get("ip")));
            r.setPort(((Number) listen.get("port")).intValue());
            r.setServiceName(it.get("serviceName") != null ? String.valueOf(it.get("serviceName")) : null);
            if (it.get("targets") != null) r.setTargetJson(JSON.toJSONString(it.get("targets")));
            else if (it.get("next") != null) r.setTargetJson(JSON.toJSONString(it.get("next")));
            if (it.get("allowedPeers") != null) r.setAllowedPeersJson(JSON.toJSONString(it.get("allowedPeers")));
            r.setProbePort(it.get("probePort") instanceof Number pn ? pn.intValue() : 0);
            r.setOpId(opId);
            r.setEngine("nftables");
            r.setState(Boolean.TRUE.equals(it.get("paused")) && !"unconfirmed".equals(state) ? "paused" : state);
            r.setLeaseUntil(leaseSec <= 0 ? 0L : now + leaseSec * 1000L);
            r.setMeterEpoch(it.get("meterEpoch") instanceof Number n ? n.longValue() : now);
            r.setBindingId(bindingId);
            r.setUpdatedAt(now);
            rows.add(r);
        }
        // A node's stage is atomic, including across bounded SQL batches.
        commitState(() -> {
            for (int start = 0; start < rows.size(); start += 128) {
                persistResourceBatch(rows.subList(start, Math.min(rows.size(), start + 128)));
            }
        });
    }

    private void persistResourceBatch(List<EngineResource> batch) {
        EngineResource first = batch.get(0);
        List<String> ids = batch.stream().map(EngineResource::getResourceId).toList();
        Set<String> existing = new HashSet<>();
        for (var stored : resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .select("resource_id").eq("node_id", first.getNodeId()).in("resource_id", ids))) {
            existing.add(stored.getResourceId());
        }
        List<EngineResource> creates = new ArrayList<>();
        Map<String,List<String>> updates = new HashMap<>();
        for (var r : batch) {
            if (existing.contains(r.getResourceId())) {
                updates.computeIfAbsent(r.getState(), k -> new ArrayList<>()).add(r.getResourceId());
            } else creates.add(r);
        }
        if (!creates.isEmpty() && resourceMapper.insertResources(creates) != creates.size())
            throw new IllegalStateException("节点资源未完整写入");
        // Replays may only advance this operation's phase. Preserve confirmed
        // target changes, counters, billing identity and later lease renewals.
        updates.forEach((phase, keys) -> {
            var update = new UpdateWrapper<EngineResource>()
                    .eq("node_id", first.getNodeId()).in("resource_id", keys)
                    .eq("owner_kind", first.getOwnerKind()).eq("owner_id", first.getOwnerId())
                    .eq("generation", first.getGeneration()).eq("policy_epoch", first.getPolicyEpoch())
                    .eq("op_id", first.getOpId()).in("state", "prepared", "unconfirmed", phase)
                    .setSql("lease_until=IF(updated_at>" + first.getUpdatedAt()
                            + " AND state='active',lease_until," + first.getLeaseUntil() + ")")
                    .set("state", phase).setSql("updated_at=GREATEST(updated_at," + first.getUpdatedAt() + ")");
            if (resourceMapper.update(null, update) != keys.size())
                throw new IllegalStateException("节点资源归属或阶段已改变，等待核实");
        });
    }

    private String snapshotOwnerResourcesJson(String ownerKind, long ownerId) {
        if (resourceMapper == null) return null;
        List<EngineResource> list = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", ownerKind).eq("owner_id", ownerId));
        return (list == null || list.isEmpty()) ? null : JSON.toJSONString(list);
    }

    private static List<String> extractResourceIds(List<Map<String, Object>> items) {
        if (items == null || items.isEmpty()) return Collections.emptyList();
        List<String> ids = new ArrayList<>(items.size());
        for (Map<String, Object> it : items) {
            if (it != null && it.get("resourceId") != null) {
                ids.add(String.valueOf(it.get("resourceId")));
            }
        }
        return ids;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> parsePlanList(String raw) {
        if (raw == null || raw.isBlank()) return Collections.emptyList();
        try {
            JSONArray arr = JSON.parseArray(raw);
            if (arr == null) return Collections.emptyList();
            List<Map<String, Object>> out = new ArrayList<>(arr.size());
            for (int i = 0; i < arr.size(); i++) {
                out.add(arr.getJSONObject(i));
            }
            return out;
        } catch (Exception e) {
            return Collections.emptyList();
        }
    }

    private static Object sorted(Object value) {
        if (value instanceof Map<?,?> map) {
            Map<String,Object> result = new TreeMap<>();
            map.forEach((k,v) -> result.put(String.valueOf(k),sorted(v)));
            return result;
        }
        if (value instanceof List<?> list) return list.stream().map(EngineDeploymentService::sorted).toList();
        return value;
    }

    static String canonicalItems(Object items) {
        return JSON.toJSONString(sorted(JSON.parseArray(JSON.toJSONString(items))))
                .replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
                .replace("\u2028","\\u2028").replace("\u2029","\\u2029");
    }

    static String computeDigestSha256(String input) {
        return "sha256:" + ChainPlanCompiler.sha256Hex(input);
    }

    public List<String> listResourceIds(String ownerKind, long ownerId, long nodeId) {
        if (resourceMapper == null) return Collections.emptyList();
        List<EngineResource> list = resourceMapper.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", ownerKind).eq("owner_id", ownerId).eq("node_id", nodeId));
        if (list == null || list.isEmpty()) return Collections.emptyList();
        List<String> ids = new ArrayList<>(list.size());
        for (EngineResource r : list) {
            if (r.getResourceId() != null) ids.add(r.getResourceId());
        }
        return ids;
    }
}
