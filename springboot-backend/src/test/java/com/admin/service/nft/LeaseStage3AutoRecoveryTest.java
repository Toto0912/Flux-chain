package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.ForwardIntentService;
import com.admin.service.NodeService;
import com.admin.service.impl.ForwardServiceImpl;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class LeaseStage3AutoRecoveryTest {

    @Test
    void auditPauseReasonWhitelistDualProtocolOldGenMeteringAndCircuitBreaker() throws Exception {
        long nodeId = 90301L;
        long forwardId = 501L;
        WebSocketServer server = new WebSocketServer();
        NodeService nodeService = mock(NodeService.class);
        when(nodeService.update(any())).thenReturn(true);
        setField(server, "nodeService", nodeService);

        WebSocketSession session = mock(WebSocketSession.class);
        Map<String, Object> attrs = new ConcurrentHashMap<>();
        attrs.put("type", "1");
        attrs.put("id", nodeId);
        attrs.put("nodeSecret", "s3-secret");
        attrs.put("nftSessionId", "nft-s3-1");
        attrs.put("nftPlanV1", true);
        attrs.put("nftLeaseV2", true);
        when(session.getId()).thenReturn("ws-s3-1");
        when(session.isOpen()).thenReturn(true);
        when(session.getAttributes()).thenReturn(attrs);

        server.afterConnectionEstablished(session);
        try {
            EngineLeaseRecoveryService recovery = new EngineLeaseRecoveryService();
            ForwardMapper forwardMapper = mock(ForwardMapper.class);
            TunnelMapper tunnelMapper = mock(TunnelMapper.class);
            EngineResourceMapper resourceMapper = mock(EngineResourceMapper.class);
            EngineUsageBindingMapper bindingMapper = mock(EngineUsageBindingMapper.class);
            EngineDeploymentService deploySvc = mock(EngineDeploymentService.class);
            ForwardServiceImpl forwardSvc = mock(ForwardServiceImpl.class);
            LeaseDiagnosticRegistry diag = new LeaseDiagnosticRegistry();
            NodeNftCapabilityRegistry capReg = new NodeNftCapabilityRegistry();
            capReg.updateFromNode(nodeId, "ws-s3-1", JSONObject.of(
                    "state", "READY", "activeVerified", true, "instanceId", "inst-s3"));

            setField(recovery, "forwardMapper", forwardMapper);
            setField(recovery, "tunnelMapper", tunnelMapper);
            setField(recovery, "resourceMapper", resourceMapper);
            setField(recovery, "bindingMapper", bindingMapper);
            setField(recovery, "deploymentService", deploySvc);
            setField(recovery, "forwardService", forwardSvc);
            setField(recovery, "diagnostics", diag);
            setField(recovery, "capabilityRegistry", capReg);

            Forward f = new Forward();
            f.setId(forwardId);
            f.setStatus(1);
            f.setEffectiveEngine("nftables");
            f.setTunnelId(10);
            f.setConfirmedRev(2L); f.setDesiredRev(2L); f.setPolicyEpoch(2L); f.setUserId(10);
            when(forwardMapper.selectById(forwardId)).thenReturn(f);

            Tunnel t = new Tunnel();
            t.setId(10L);
            t.setStatus(1);
            t.setInNodeId(nodeId);
            when(tunnelMapper.selectById(10)).thenReturn(t);
            when(deploySvc.awaitingConfirmation("forward", forwardId)).thenReturn(false);
            EngineUsageBinding currentBinding = new EngineUsageBinding();
            currentBinding.setNodeId(nodeId); currentBinding.setOwnerKind("forward"); currentBinding.setOwnerId(forwardId);
            currentBinding.setUserId(10L); currentBinding.setTunnelId(10L);
            currentBinding.setBindingId("bind-2"); currentBinding.setSettlementStatus("ACTIVE");
            when(bindingMapper.selectList(any())).thenReturn(List.of(currentBinding));

            // Both TCP & UDP expired (including lease_until = 0!).
            EngineResource dbTcp = new EngineResource();
            dbTcp.setNodeId(nodeId); dbTcp.setOwnerKind("forward"); dbTcp.setOwnerId(forwardId);
            dbTcp.setGeneration(2L); dbTcp.setProtocol("tcp"); dbTcp.setResourceId("fwd-501-tcp-g2");
            dbTcp.setState("active"); dbTcp.setMeterBlocked(0); dbTcp.setLeaseUntil(0L);
            EngineResource dbUdp = new EngineResource();
            dbUdp.setNodeId(nodeId); dbUdp.setOwnerKind("forward"); dbUdp.setOwnerId(forwardId);
            dbUdp.setGeneration(2L); dbUdp.setProtocol("udp"); dbUdp.setResourceId("fwd-501-udp-g2");
            dbUdp.setState("active"); dbUdp.setMeterBlocked(0); dbUdp.setLeaseUntil(0L);
            for (EngineResource r : List.of(dbTcp, dbUdp)) {
                r.setRole("forward"); r.setEngine("nftables"); r.setPolicyEpoch(2L); r.setMeterEpoch(2L); r.setBindingId("bind-2");
            }
            when(resourceMapper.selectList(any())).thenReturn(List.of(dbTcp, dbUdp));

            long now = System.currentTimeMillis();

            // 1. Both LEASE_EXPIRED + fenced + settled -> PROCEED
            when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                    new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 0, 0L, false, false, false, List.of(
                            auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "LEASE_EXPIRED", 0, true),
                            auditRow("fwd-501-udp-g2", "udp", 2L, true, false, "LEASE_EXPIRED", 0, true)
                    ), null));
            assertEquals(EngineLeaseRecoveryService.AuditDecision.PROCEED,
                    recovery.auditForRecovery(nodeId, forwardId, now).decision());

            var proof = recovery.auditForRecovery(nodeId, forwardId, now).proof();
            assertTrue(recovery.stillValid(proof, f, t, null, null));
            f.setDesiredRev(3L);
            assertFalse(recovery.stillValid(proof, f, t, null, null));
            f.setDesiredRev(2L);
            attrs.put("nftSessionId", "reconnected");
            assertFalse(recovery.stillValid(proof, f, t, null, null));
            attrs.put("nftSessionId", "nft-s3-1");
            dbUdp.setMeterEpoch(33L);
            assertEquals("AUDIT_RESOURCE_MISMATCH", recovery.auditForRecovery(nodeId, forwardId, now).reason());
            dbUdp.setMeterEpoch(2L);
            dbUdp.setProtocol("tcp");
            assertEquals("INCOMPLETE_INVENTORY", recovery.auditForRecovery(nodeId, forwardId, now).reason());
            dbUdp.setProtocol("udp");
            when(resourceMapper.selectList(any())).thenReturn(List.of(dbTcp));
            assertEquals("INCOMPLETE_INVENTORY", recovery.auditForRecovery(nodeId, forwardId, now).reason());
            when(resourceMapper.selectList(any())).thenReturn(List.of(dbTcp, dbUdp));
            EngineUsageBinding orphan = new EngineUsageBinding();
            org.springframework.beans.BeanUtils.copyProperties(currentBinding, orphan);
            orphan.setBindingId("old-unsettled");
            when(bindingMapper.selectList(any())).thenReturn(List.of(currentBinding, orphan));
            assertEquals("INCOMPLETE_INVENTORY", recovery.auditForRecovery(nodeId, forwardId, now).reason());
            when(bindingMapper.selectList(any())).thenReturn(List.of(currentBinding));

            // 2. Both RESTART_UNVERIFIED + fenced + settled -> PROCEED (Refinement #3!)
            when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                    new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 0, 0L, false, false, false, List.of(
                            auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "RESTART_UNVERIFIED", 0, true),
                            auditRow("fwd-501-udp-g2", "udp", 2L, true, false, "RESTART_UNVERIFIED", 0, true)
                    ), null));
            assertEquals(EngineLeaseRecoveryService.AuditDecision.PROCEED,
                    recovery.auditForRecovery(nodeId, forwardId, now).decision());

            // 3. Every forbidden pauseReason on either side -> FORBIDDEN!
            for (String forbidden : List.of("CLOCK_ANOMALY", "EXPLICIT_FENCE", "ADMIN_PAUSED", "PREPARED", "PROTOCOL_FENCED")) {
                when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                        new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 0, 0L, false, false, false, List.of(
                                auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "LEASE_EXPIRED", 0, true),
                                auditRow("fwd-501-udp-g2", "udp", 2L, true, false, forbidden, 0, true)
                        ), null));
                var res = recovery.auditForRecovery(nodeId, forwardId, now);
                assertEquals(EngineLeaseRecoveryService.AuditDecision.FORBIDDEN, res.decision(),
                        "pauseReason=" + forbidden + " must strictly forbid auto-recovery");
            }

            // 4. Single-side still active (UDP leased=true, fenced=false) -> WAIT, NEVER rebuild!
            when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                    new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 0, 0L, false, false, false, List.of(
                            auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "LEASE_EXPIRED", 0, true),
                            auditRow("fwd-501-udp-g2", "udp", 2L, false, true, "", 0, true)
                    ), null));
            assertEquals(EngineLeaseRecoveryService.AuditDecision.WAIT_NO_RETRY_PENALTY,
                    recovery.auditForRecovery(nodeId, forwardId, now).decision());

            // 5. Old draining generation g1 still has unsettled metering -> WAIT without consuming circuit breaker!
            when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                    new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 1, 5_000L, false, true, false, List.of(
                            auditRow("fwd-501-tcp-g1", "tcp", 1L, true, false, "LEASE_EXPIRED", 1, false),
                            auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "LEASE_EXPIRED", 0, true),
                            auditRow("fwd-501-udp-g2", "udp", 2L, true, false, "LEASE_EXPIRED", 0, true)
                    ), null));
            for (int i = 0; i < 6; i++) {
                R r = recovery.recoverOne(nodeId, forwardId);
                assertEquals(202, r.getCode());
                assertEquals("USAGE_PENDING", r.getMsg());
            }
            assertFalse(recovery.isCircuitOpen(forwardId, System.currentTimeMillis()),
                    "Waiting for metering settlement must NEVER trip circuit breaker");
            verify(forwardSvc, never()).autoRecoverExpiredNftForward(anyLong(), any());

            // 6. Now metering clears -> 3 real failures trip circuit breaker!
            when(deploySvc.inspectOwnerForRecovery(nodeId, "forward", forwardId)).thenReturn(
                    new EngineDeploymentService.OwnerAuditResult(true, "inst-s3", 2L, 0, 0L, false, false, false, List.of(
                            auditRow("fwd-501-tcp-g2", "tcp", 2L, true, false, "LEASE_EXPIRED", 0, true),
                            auditRow("fwd-501-udp-g2", "udp", 2L, true, false, "LEASE_EXPIRED", 0, true)
                    ), null));
            when(forwardSvc.autoRecoverExpiredNftForward(eq(forwardId), any())).thenReturn(R.err("KERNEL_APPLY_ERR"));

            for (int i = 0; i < 3; i++) {
                // Reset backoff timestamp via reflection to simulate elapsed backoff window.
                clearNextAllowed(recovery, forwardId);
                R fail = recovery.recoverOne(nodeId, forwardId);
                assertNotEquals(0, fail.getCode());
            }
            assertTrue(recovery.isCircuitOpen(forwardId, System.currentTimeMillis()),
                    "3 consecutive real failures within 10 minutes must trip circuit breaker");
            R blocked = recovery.recoverOne(nodeId, forwardId);
            assertEquals(429, blocked.getCode());
            assertEquals("CIRCUIT_OPEN", blocked.getMsg());
        } finally {
            server.afterConnectionClosed(session, CloseStatus.NORMAL);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void atomicT3RollbackNeverOverwritesConcurrentRevocationAndPreemptionWorks() {
        JdbcTemplate db = mock(JdbcTemplate.class);
        ForwardIntentService intents = new ForwardIntentService(db);

        Forward rule = new Forward();
        rule.setId(801L);
        rule.setUserId(10);
        rule.setTunnelId(5);
        Tunnel tunnel = new Tunnel();
        tunnel.setId(5L);

        // Simulate concurrent admin pause bumped policy_epoch from 3 -> 4 and set status = -2!
        when(db.queryForList(contains("FROM user WHERE id=? FOR UPDATE"), anyLong())).thenReturn(List.of(Map.of("id", 10)));
        when(db.queryForList(contains("SELECT status, desired_rev, policy_epoch FROM forward"), eq(801L), eq(10)))
                .thenReturn(List.of(Map.of("status", -2, "desired_rev", 5L, "policy_epoch", 4L)));
        ForwardIntentService.Operation deployOp = new ForwardIntentService.Operation(
                "tok-1", new ForwardIntentService.End(1L, null, "801_10_0"),
                new ForwardIntentService.End(1L, null, "801_10_0"), -1, "deploy", "op-fwd-801-5");
        when(db.query(contains("FROM forward_operation WHERE forward_id=? FOR UPDATE"), any(RowMapper.class), eq(801L)))
                .thenReturn(List.of(deployOp));

        AtomicInteger engineCleaned = new AtomicInteger();
        boolean reverted = intents.rollbackFailedAutoRecover(rule, tunnel, null, "tok-1", 5L, 3L, 2L, () -> {
            engineCleaned.incrementAndGet();
            return true;
        });
        assertFalse(reverted, "T3 rollback must NOT revert status/policy_epoch when concurrent revocation bumped epoch");
        assertEquals(0, engineCleaned.get(), "A preempted T3 must leave cleanup to the new owner");
        verify(db, never()).update(contains("UPDATE forward SET status=?, policy_epoch=?"), any(), any(), any(), any(), any());

        // Test admin pause preemption of in-flight auto_recover:
        when(db.queryForList(contains("SELECT status, policy_epoch FROM forward"), eq(801L), eq(10L)))
                .thenReturn(List.of(Map.of("status", -3, "policy_epoch", 3L)));
        when(db.update(eq("UPDATE forward SET status=-2, policy_epoch=? WHERE id=? AND status=-3 AND policy_epoch=?"),
                eq(4L), eq(801L), eq(3L))).thenReturn(1);

        // Non-auto_recover op MUST NOT be preempted:
        assertNull(intents.preemptAutoRecoverForPause(801L, 10L, opId -> false));
        // auto_recover op MUST be preempted atomically with policy_epoch++ and status=-2:
        assertEquals(4L, intents.preemptAutoRecoverForPause(801L, 10L, "op-fwd-801-5"::equals));

        // Test admin delete preemption of in-flight auto_recover:
        when(db.update(eq("UPDATE forward SET policy_epoch=? WHERE id=? AND status=-3 AND policy_epoch=?"),
                eq(4L), eq(801L), eq(3L))).thenReturn(1);
        when(db.update(eq("UPDATE forward_operation SET operation_type='remove' WHERE forward_id=? AND token=?"),
                eq(801L), eq("tok-1"))).thenReturn(1);
        var preemptedDel = intents.preemptAutoRecoverForDelete(801L, 10L, "op-fwd-801-5"::equals);
        assertNotNull(preemptedDel);
        assertEquals(4L, preemptedDel.newPolicyEpoch());
        verify(db, times(1)).update(eq("UPDATE forward_operation SET operation_type='remove' WHERE forward_id=? AND token=?"),
                eq(801L), eq("tok-1"));
    }

    @Test
    void perNodeSerialExecutionAndCrossNodeIsolation() throws Exception {
        CountDownLatch node1Started = new CountDownLatch(1);
        CountDownLatch releaseNode1 = new CountDownLatch(1);
        CountDownLatch fastNodesDone = new CountDownLatch(2);
        CountDownLatch allDone = new CountDownLatch(4);
        AtomicInteger node1Active = new AtomicInteger();
        AtomicInteger node1MaxConcurrent = new AtomicInteger();
        List<Long> node1Order = Collections.synchronizedList(new ArrayList<>());

        EngineLeaseRecoveryService svc = new EngineLeaseRecoveryService() {
            @Override
            R recoverOne(long nodeId, long forwardId) {
                if (nodeId == 1L) {
                    int cur = node1Active.incrementAndGet();
                    node1MaxConcurrent.accumulateAndGet(cur, Math::max);
                    node1Order.add(forwardId);
                    node1Started.countDown();
                    try {
                        releaseNode1.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        node1Active.decrementAndGet();
                        allDone.countDown();
                    }
                    return R.ok();
                } else {
                    fastNodesDone.countDown();
                    allDone.countDown();
                    return R.ok();
                }
            }
        };
        try {
            // Enqueue 2 forwards on slow node 1 and 2 forwards on fast nodes 2 & 3.
            svc.enqueue(1L, 101L);
            svc.enqueue(1L, 102L);
            assertTrue(node1Started.await(3, TimeUnit.SECONDS));

            svc.enqueue(2L, 201L);
            svc.enqueue(3L, 301L);
            // Fast nodes MUST complete immediately while slow node 1 is still blocked!
            assertTrue(fastNodesDone.await(3, TimeUnit.SECONDS),
                    "Slow node must NEVER block recovery on other nodes");
            assertEquals(1, node1MaxConcurrent.get(),
                    "Same node must execute strictly serially (concurrency == 1)");

            releaseNode1.countDown();
            assertTrue(allDone.await(3, TimeUnit.SECONDS));
            assertEquals(1, node1MaxConcurrent.get());
            assertEquals(List.of(101L, 102L), node1Order);
        } finally {
            svc.stop();
        }
    }

    private static EngineDeploymentService.OwnerAuditRow auditRow(
            String rid, String transport, long gen, boolean fenced, boolean leased,
            String pauseReason, int pendingUsage, boolean settled) {
        return new EngineDeploymentService.OwnerAuditRow(
                rid, transport, gen, gen, "bind-" + gen, fenced ? "paused" : "active",
                fenced, leased, pauseReason, 2L, false, pendingUsage, 0L, false,
                1L, settled ? 1L : 0L, settled, false);
    }

    private static void clearNextAllowed(EngineLeaseRecoveryService svc, long fid) throws Exception {
        Field bf = EngineLeaseRecoveryService.class.getDeclaredField("backoffs");
        bf.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<Long, Object> map = (Map<Long, Object>) bf.get(svc);
        Object st = map.get(fid);
        if (st != null) {
            Field f = st.getClass().getDeclaredField("nextAllowedAt");
            f.setAccessible(true);
            f.setLong(st, 0L);
        }
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(target, value);
    }
}
