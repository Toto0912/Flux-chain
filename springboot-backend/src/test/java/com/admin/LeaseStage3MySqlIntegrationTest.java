package com.admin;

import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.ForwardIntentService;
import com.admin.service.QuotaPauseService;
import com.admin.service.nft.EngineDeploymentService;
import com.admin.service.nft.NftSchemaHealth;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import javax.annotation.Resource;
import java.util.Map;
import java.util.concurrent.*;
import com.admin.common.utils.JwtUtil;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext
@EnabledIfEnvironmentVariable(named = "FLUXCHAIN_INTEGRATION_TESTS", matches = "true")
class LeaseStage3MySqlIntegrationTest {

    private static final long NODE_ID = 88901L;
    private static final int USER_ID = 88910;
    private static final int TUNNEL_ID = 88920;
    private static final int GRANT_ID = 88930;
    private static final long FWD_ID = 88940L;
    private static final String OP_ID = "op-fwd-88940-2";

    @Resource JdbcTemplate db;
    @Resource TransactionTemplate tx;
    @Resource ForwardIntentService intents;
    @Resource EngineDeploymentService deploymentService;
    @Resource QuotaPauseService quotaPauseService;
    @Resource com.admin.service.nft.NftTargetStatus targetStatus;
    @Resource NftSchemaHealth schemaHealth;
    @Resource ForwardMapper forwardMapper;
    @Resource TunnelMapper tunnelMapper;
    @Resource UserTunnelMapper userTunnelMapper;
    @Resource EngineOperationMapper operationMapper;
    @Resource com.admin.service.impl.ForwardServiceImpl forwards;

    @Resource EngineResourceMapper resources;

    @Test
    void grantShortenedWhileWaitingForActivationRequestsAnotherLeaseScan() {
        seedFixture();
        var rule = forwardMapper.selectById(FWD_ID);
        var isolated = new EngineDeploymentService();
        var scheduler = org.mockito.Mockito.mock(com.admin.service.nft.EngineLeaseScheduler.class);
        org.springframework.test.util.ReflectionTestUtils.setField(isolated, "eligibility",
                org.springframework.test.util.ReflectionTestUtils.getField(deploymentService, "eligibility"));
        org.springframework.test.util.ReflectionTestUtils.setField(isolated, "leaseScheduler", scheduler);
        isolated.recheckForwardDeadline(rule);
        org.mockito.Mockito.verifyNoInteractions(scheduler);
        db.update("UPDATE user_tunnel SET exp_time=? WHERE id=?", System.currentTimeMillis() + 6000L, GRANT_ID);
        isolated.recheckForwardDeadline(rule);
        org.mockito.Mockito.verify(scheduler).limitsChanged();
    }

    @Test
    @org.springframework.transaction.annotation.Transactional
    void expiredScanRotatesPastOfflineOwnersAndWraps() {
        long offline = 88902L, last = 88903L;
        String insert = "INSERT INTO engine_resource(node_id, resource_id, owner_kind, owner_id, " +
                "`role`, protocol, port, state, lease_until) VALUES (?, ?, 'forward', ?, 'forward', 'tcp', ?, 'active', ?)";
        java.util.List<Object[]> seeds = new java.util.ArrayList<>();
        for (int i = 0; i < 257; i++) {
            seeds.add(new Object[]{offline, "test-rotate-" + i, 92000L + i, 19000 + i, 0L});
        }
        seeds.add(new Object[]{last, "test-last", 92300L, 19500, 1L});
        db.batchUpdate(insert, seeds);
        var scan = new com.admin.service.nft.EngineLeaseRecoveryService();
        var returned = new java.util.HashSet<Long>();
        EngineResourceMapper pages = org.mockito.Mockito.mock(EngineResourceMapper.class);
        org.mockito.Mockito.when(pages.selectList(org.mockito.ArgumentMatchers.any())).thenAnswer(invocation -> {
            var batch = resources.selectList(invocation.getArgument(0));
            batch.forEach(row -> returned.add(row.getNodeId()));
            return batch;
        });
        org.springframework.test.util.ReflectionTestUtils.setField(scan, "resourceMapper", pages);
        try {
            // All nodes stay offline, so their rows remain at the front on every pass.
            scan.scanExpiredForwards();
            scan.scanExpiredForwards();
            assertTrue(returned.contains(last), "The first 256 offline rows must not starve later owners");
            returned.clear();
            scan.scanExpiredForwards();
            assertTrue(returned.contains(offline), "The cursor must eventually return to earlier owners");
        } finally {
            scan.stop();
        }
    }

    @AfterEach
    void cleanup() {
        db.update("DELETE FROM forward_operation WHERE forward_id=?", FWD_ID);
        db.update("DELETE FROM engine_operation_command WHERE op_id=?", OP_ID);
        db.update("DELETE FROM engine_operation_node WHERE op_id=?", OP_ID);
        db.update("DELETE FROM engine_operation WHERE op_id=?", OP_ID);
        db.update("DELETE FROM engine_resource WHERE owner_kind='forward' AND owner_id=?", FWD_ID);
        db.update("DELETE FROM engine_owner_floor WHERE owner_kind='forward' AND owner_id=?", FWD_ID);
        db.update("DELETE FROM node_port_reservation WHERE owner_kind='forward' AND owner_id=?", FWD_ID);
        db.update("DELETE FROM forward WHERE id=?", FWD_ID);
        db.update("DELETE FROM user_tunnel WHERE id=?", GRANT_ID);
        db.update("DELETE FROM tunnel WHERE id=?", TUNNEL_ID);
        db.update("DELETE FROM user WHERE id=?", USER_ID);
        db.update("DELETE FROM node WHERE id=?", NODE_ID);
    }

    private void seedFixture() {
        cleanup();
        long now = System.currentTimeMillis();
        long future = now + 86_400_000L;
        db.update("INSERT INTO node(id,name,secret,server_ip,port_sta,port_end,created_time,status,nft_enabled,nft_admin_state) "
                + "VALUES(?,'s3-node','s3-secret','127.0.0.1',10000,60000,?,1,1,'READY')", NODE_ID, now);
        db.update("INSERT INTO user(id,user,pwd,role_id,exp_time,flow,flow_reset_time,num,created_time,status) "
                + "VALUES(?,'s3user','s3pwd',1,?,100,1,5,?,1)", USER_ID, future, now);
        db.update("INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) "
                + "VALUES(?,'s3-tun',?,'127.0.0.1',?,'127.0.0.1',1,1,?,?,1)", TUNNEL_ID, NODE_ID, NODE_ID, now, now);
        db.update("INSERT INTO user_tunnel(id,user_id,tunnel_id,num,flow,flow_reset_time,exp_time,status) "
                + "VALUES(?,?,?,5,100,1,?,1)", GRANT_ID, USER_ID, TUNNEL_ID, future);
        db.update("INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status,forward_engine,effective_engine,desired_rev,confirmed_rev,policy_epoch) "
                + "VALUES(?,?,'s3user','s3-fwd',?,29840,'198.51.100.1:443',?,?,1,'nftables','nftables',1,1,1)",
                FWD_ID, USER_ID, TUNNEL_ID, now, now);
    }

    private void insertAutoRecoverEngineOp(String phase) {
        EngineOperation op = new EngineOperation();
        op.setOpId(OP_ID);
        op.setOwnerKind("forward");
        op.setOwnerId(FWD_ID);
        op.setRev(2L);
        op.setExpectedRev(1L);
        op.setPolicyEpoch(2L);
        op.setOperationKind("auto_recover");
        op.setPhase(phase);
        op.setRequestDigest("sha256:test");
        op.setIdempotencyKey(OP_ID + ":activate");
        op.setAttemptCount(1);
        op.setUpdatedAt(System.currentTimeMillis());
        operationMapper.insert(op);
    }

    @Test
    void administratorCanPreemptWhileNodeResponseIsOutstanding() throws Exception {
        for (boolean remove : new boolean[]{false, true}) {
            seedFixture();
            Forward rule = forwardMapper.selectById(FWD_ID);
            Tunnel tunnel = tunnelMapper.selectById(TUNNEL_ID);
            UserTunnel grant = userTunnelMapper.selectById(GRANT_ID);
            var prepared = intents.prepareAutoRecovery(FWD_ID, () -> tx.execute(s -> {
                String token = intents.beginWithEngineOp(rule, tunnel, grant, intents.end(rule, tunnel, grant), rule, OP_ID);
                assertNotNull(token);
                assertEquals(1, db.update("UPDATE forward SET desired_rev=2,policy_epoch=2 WHERE id=? AND status=-3", FWD_ID));
                insertAutoRecoverEngineOp(EngineDeploymentService.PHASE_PLANNED);
                return token;
            }));
            assertEquals(0, prepared.getCode());
            try {
                var request = CompletableFuture.supplyAsync(() -> {
                    User admin = new User();
                    admin.setId(1L);
                    admin.setUser("test-admin");
                    admin.setPwd("isolated-fixture");
                    admin.setRoleId(0);
                    MockHttpServletRequest http = new MockHttpServletRequest();
                    http.addHeader("Authorization", JwtUtil.generateToken(admin));
                    RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(http));
                    try {
                        return remove ? forwards.deleteForward(FWD_ID) : forwards.pauseForward(FWD_ID);
                    } finally {
                        RequestContextHolder.resetRequestAttributes();
                    }
                });
                var result = request.get(4, TimeUnit.SECONDS);
                assertEquals(remove ? 202 : 0, result.getCode(), result::toString);
                var latest = forwardMapper.selectById(FWD_ID);
                assertEquals(3L, latest.getPolicyEpoch());
                assertEquals(remove ? -3 : -2, latest.getStatus());
                assertEquals(remove ? "remove" : "deploy", intents.operation(FWD_ID).type());
                String token = (String) prepared.getData();
                assertFalse(intents.finishAutoRecover(rule, tunnel, grant, token, 2L, 2L, () -> fail("late T2")));
                assertFalse(intents.rollbackFailedAutoRecover(rule, tunnel, grant, token, 2L, 2L, 1L, () -> fail("late T3")));
            } finally {
                intents.release(FWD_ID);
            }
        }
    }

    @Test
    void schemaHealthAtomicT1T2T3CrashProtectionAndAdminPreemptionOnRealMySql() {
        // 1. Live MySQL 5.7 schema sanity check includes forward_operation.engine_op_id.
        NftSchemaHealth.Snapshot snap = schemaHealth.refresh();
        assertTrue(snap.forwardReady(), "Live MySQL schema must pass forwardReady including engine_op_id");
        assertTrue(snap.chainReady(), "Live MySQL schema must pass chainReady");

        // 2. Atomic T1 + crash window protection by QuotaPauseService + atomic T2 commit.
        seedFixture();
        final Forward fwd1 = forwardMapper.selectById(FWD_ID);
        final Tunnel tun = tunnelMapper.selectById(TUNNEL_ID);
        final UserTunnel grant = userTunnelMapper.selectById(GRANT_ID);
        final ForwardIntentService.End end = intents.end(fwd1, tun, grant);

        String token = tx.execute(s -> {
            String tok = intents.beginWithEngineOp(fwd1, tun, grant, end, fwd1, OP_ID);
            assertNotNull(tok);
            assertEquals(1, db.update("UPDATE forward SET desired_rev=2, policy_epoch=2 WHERE id=? AND status=-3 AND desired_rev=1 AND policy_epoch=1", FWD_ID));
            insertAutoRecoverEngineOp(EngineDeploymentService.PHASE_PLANNED);
            return tok;
        });
        assertNotNull(token);
        ForwardIntentService.Operation storedOp = intents.operation(FWD_ID);
        assertNotNull(storedOp);
        assertEquals(OP_ID, storedOp.engineOpId());
        assertTrue(deploymentService.isEngineOpProtectedFromPauseCleanup(OP_ID));
        assertTrue(deploymentService.isAutoRecoverOp(OP_ID));

        // Crash window simulation: QuotaPauseService runs while T1 is committed (status=-3, PLANNED) -> MUST NOT wipe it!
        quotaPauseService.pausePending(FWD_ID);
        assertEquals(-3, forwardMapper.selectById(FWD_ID).getStatus(),
                "QuotaPauseService must NOT destroy an in-flight auto_recover linked via engine_op_id");
        assertNotNull(intents.operation(FWD_ID));

        // Atomic T2 commit: transitions status -3 -> 1, updates confirmed_rev, deletes forward_operation.
        boolean committed = intents.finishAutoRecover(fwd1, tun, grant, token, 2L, 2L, () ->
                db.update("UPDATE forward SET status=1, confirmed_rev=2 WHERE id=? AND status=-3 AND desired_rev=2 AND policy_epoch=2", FWD_ID) == 1);
        assertTrue(committed);
        assertEquals(1, forwardMapper.selectById(FWD_ID).getStatus());
        assertEquals(2L, forwardMapper.selectById(FWD_ID).getConfirmedRev());
        assertNull(intents.operation(FWD_ID));

        // 3. Concurrent admin PAUSE preemption during in-flight auto_recover blocks BOTH T2 commit AND T3 rollback!
        seedFixture();
        final Forward fwd2 = forwardMapper.selectById(FWD_ID);
        String token2 = tx.execute(s -> {
            String tok = intents.beginWithEngineOp(fwd2, tun, grant, end, fwd2, OP_ID);
            db.update("UPDATE forward SET desired_rev=2, policy_epoch=2 WHERE id=? AND status=-3", FWD_ID);
            insertAutoRecoverEngineOp(EngineDeploymentService.PHASE_PLANNED);
            return tok;
        });
        Long preemptEpoch = intents.preemptAutoRecoverForPause(FWD_ID, USER_ID, deploymentService::isAutoRecoverOp);
        assertEquals(3L, preemptEpoch, "Admin pause preemption must bump policy_epoch 2 -> 3");
        Map<String, Object> afterPreempt = db.queryForMap("SELECT status, policy_epoch FROM forward WHERE id=?", FWD_ID);
        assertEquals(-2, ((Number) afterPreempt.get("status")).intValue());
        assertEquals(3L, ((Number) afterPreempt.get("policy_epoch")).longValue());

        // In-flight RPC returns CONFIRMED -> T2 MUST fail CAS!
        assertFalse(intents.finishAutoRecover(fwd2, tun, grant, token2, 2L, 2L, () -> true),
                "T2 must fail after admin pause preemption");
        // In-flight RPC returns FAILED -> T3 MUST NOT revert policy_epoch=3 or status=-2!
        assertFalse(intents.rollbackFailedAutoRecover(fwd2, tun, grant, token2, 2L, 2L, 1L,
                        () -> fail("A superseded callback must not clean artifacts owned by the pause operation")),
                "T3 rollback must NEVER overwrite admin pause preemption epoch/status");
        afterPreempt = db.queryForMap("SELECT status, policy_epoch FROM forward WHERE id=?", FWD_ID);
        assertEquals(-2, ((Number) afterPreempt.get("status")).intValue());
        assertEquals(3L, ((Number) afterPreempt.get("policy_epoch")).longValue());

        // 4. Concurrent admin DELETE preemption upgrades operation_type='remove' and bumps policy_epoch, blocking T2!
        seedFixture();
        final Forward fwd3 = forwardMapper.selectById(FWD_ID);
        String token3 = tx.execute(s -> {
            String tok = intents.beginWithEngineOp(fwd3, tun, grant, end, fwd3, OP_ID);
            db.update("UPDATE forward SET desired_rev=2, policy_epoch=2 WHERE id=? AND status=-3", FWD_ID);
            insertAutoRecoverEngineOp(EngineDeploymentService.PHASE_PLANNED);
            return tok;
        });
        ForwardIntentService.PreemptedDelete delPreempt = intents.preemptAutoRecoverForDelete(
                FWD_ID, USER_ID, deploymentService::isAutoRecoverOp);
        assertNotNull(delPreempt);
        assertEquals(3L, delPreempt.newPolicyEpoch());
        assertEquals("remove", delPreempt.operation().type());
        assertFalse(intents.finishAutoRecover(fwd3, tun, grant, token3, 2L, 2L, () -> true),
                "T2 must fail after admin delete preemption");

        // 5. Clean T3 rollback when NO concurrent revocation occurred restores status=1 & policy_epoch=1!
        seedFixture();
        final Forward fwd4 = forwardMapper.selectById(FWD_ID);
        String token4 = tx.execute(s -> {
            String tok = intents.beginWithEngineOp(fwd4, tun, grant, end, fwd4, OP_ID);
            db.update("UPDATE forward SET desired_rev=2, policy_epoch=2 WHERE id=? AND status=-3", FWD_ID);
            insertAutoRecoverEngineOp(EngineDeploymentService.PHASE_PLANNED);
            return tok;
        });
        assertTrue(intents.rollbackFailedAutoRecover(fwd4, tun, grant, token4, 2L, 2L, 1L, () -> true));
        Map<String, Object> restored = db.queryForMap("SELECT status, policy_epoch FROM forward WHERE id=?", FWD_ID);
        assertEquals(1, ((Number) restored.get("status")).intValue());
        assertEquals(1L, ((Number) restored.get("policy_epoch")).longValue());
        assertNull(intents.operation(FWD_ID));
    }

    @Test
    @org.springframework.transaction.annotation.Transactional
    void undeliveredDomainSwitchOnlyRestoresTheAuthorizedOriginalSnapshot() {
        seedFixture();
        db.update("UPDATE forward SET forward_engine='gost',effective_engine='gost', remote_addr='game.test:443' WHERE id=?", FWD_ID);
        Forward old = forwardMapper.selectById(FWD_ID);
        Tunnel tunnel = tunnelMapper.selectById(TUNNEL_ID);
        UserTunnel grant = userTunnelMapper.selectById(GRANT_ID);
        Forward next = new Forward();
        org.springframework.beans.BeanUtils.copyProperties(old, next);
        next.setRemoteAddr("edited.test:443");
        next.setForwardEngine("nftables");
        String token = intents.beginSwitch(old,tunnel,grant,intents.end(old,tunnel,grant),next,true);
        assertNotNull(token);
        assertEquals(1,forwardMapper.handOverToNft(FWD_ID));
        db.update("UPDATE forward SET desired_rev=2, policy_epoch=2 WHERE id=?", FWD_ID);
        assertFalse(intents.rollbackUnappliedDeployment(old,tunnel,grant,token,2,3,1,true,()->fail("stale epoch")));
        assertTrue(forwards.rollbackUndelivered(forwardMapper.selectById(FWD_ID), null, 1, true, () -> true));
        var pending = intents.operation(FWD_ID);
        assertEquals(ForwardIntentService.RESTORE_GOST,pending.type());
        Forward restored = intents.switchTarget(FWD_ID,pending);
        assertEquals(2L,restored.getDesiredRev());
        assertEquals("game.test:443",restored.getRemoteAddr());
        assertEquals(-3,forwardMapper.selectById(FWD_ID).getStatus());
        db.update("UPDATE user_tunnel SET status=0 WHERE id=?", GRANT_ID);
        assertFalse(intents.canRestore(old,tunnel,grant,token));
    }

    @Test
    @org.springframework.transaction.annotation.Transactional
    void failedMoveToANewNodeDoesNotHideTheConfirmedSource() {
        seedFixture();
        db.update("UPDATE forward SET remote_addr='game.test:443',nft_target_family=4,desired_rev=2 WHERE id=?", FWD_ID);
        insertAutoRecoverEngineOp("FAILED");
        db.update("UPDATE engine_operation SET operation_kind='update',expected_rev=0,failure_category='DEFINITE_NOT_APPLIED' WHERE op_id=?",OP_ID);
        for (String protocol : java.util.List.of("tcp","udp")) {
            db.update("INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,`role`,protocol,port,state,family,generation,policy_epoch,engine)" +
                    " VALUES (?,?,'forward',?,'forward',?,29840,'active',4,1,1,'nftables')",
                    NODE_ID,"source-"+protocol,FWD_ID,protocol);
        }
        // An offline source still returns a pending node. A stale policy
        // epoch or an uncertain destination must not expose an old result.
        assertEquals(0,targetStatus.read("forward", FWD_ID, USER_ID, 1).getCode());
        db.update("UPDATE engine_operation SET phase='APPLY_UNCONFIRMED' WHERE op_id=?",OP_ID);
        assertNotEquals(0,targetStatus.read("forward", FWD_ID, USER_ID, 1).getCode());
        db.update("UPDATE engine_operation SET phase='FAILED' WHERE op_id=?",OP_ID);
        db.update("UPDATE forward SET policy_epoch=3 WHERE id=?",FWD_ID);
        assertNotEquals(0,targetStatus.read("forward", FWD_ID, USER_ID, 1).getCode());
    }

}
