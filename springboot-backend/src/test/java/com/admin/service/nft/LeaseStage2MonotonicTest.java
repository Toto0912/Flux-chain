package com.admin.service.nft;

import com.admin.common.dto.GostDto;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineResource;
import com.admin.mapper.EngineResourceMapper;
import com.admin.service.NodeService;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class LeaseStage2MonotonicTest {

    @Test
    void nodeClockSyncDualMonotonicTranslationAndPanelJumpInvalidation() {
        AtomicLong panelWall = new AtomicLong(1_700_000_000_000L);
        AtomicLong panelMono = new AtomicLong(100_000L);
        AtomicLong nodeMono = new AtomicLong(500_000L);
        AtomicLong nodeEpoch = new AtomicLong(1L);
        AtomicInteger syncCalls = new AtomicInteger();

        NodeClockSync sync = new NodeClockSync(panelWall::get, panelMono::get,
                (nodeId, wsSid, nftSid, syncId) -> {
                    syncCalls.incrementAndGet();
                    // Simulate 40ms RTT while node wall clock is -45s skewed.
                    panelMono.addAndGet(40L);
                    panelWall.addAndGet(40L);
                    nodeMono.addAndGet(20L); // node observed halfway through RTT
                    GostDto dto = new GostDto();
                    dto.setCode(0);
                    dto.setData(new JSONObject(Map.of(
                            "success", true,
                            "syncId", syncId,
                            "nodeId", nodeId,
                            "sessionId", nftSid,
                            "instanceId", "inst-v2",
                            "nodeMonoMs", nodeMono.get(),
                            "observedAt", panelWall.get() - 45_000L,
                            "clockEpoch", nodeEpoch.get()
                    )));
                    nodeMono.addAndGet(20L);
                    return dto;
                });

        // 5s grant remaining -> deducts ONLY driftBudgetMs (5ms) on panel, NOT commitSlack (500ms).
        long grantDeadline = panelWall.get() + 5_000L;
        NodeClockSync.Translation tx = sync.translateDeadline(91L, "ws-91", "nft-91", grantDeadline, false);
        assertNotNull(tx);
        assertEquals(1, syncCalls.get());
        assertEquals(1L, tx.clockEpoch());
        // With 40ms RTT + 5ms drift budget, expected remaining on node should be ~4915..4960ms (NOT ~4455ms!).
        assertTrue(tx.expectedNodeRemainingMs() > 4_850L && tx.expectedNodeRemainingMs() <= 5_000L,
                "Expected single commitSlack deduction (panel only deducts driftBudgetMs), got " + tx.expectedNodeRemainingMs());
        // True node monotonic time at grant expiry = nodeMono.get() + (grantDeadline - panelWall.get()).
        long trueNodeMonoAtExpiry = nodeMono.get() + (grantDeadline - panelWall.get());
        assertTrue(tx.nodeMonoDeadlineMs() <= trueNodeMonoAtExpiry,
                "Translated nodeMonoDeadlineMs must NEVER exceed true node mono at grant expiry");

        // Remaining < 1500ms must fail closed (cannot safely satisfy 1s timeout + 500ms commitSlack).
        NodeClockSync.Translation tooShort = sync.translateDeadline(91L, "ws-91", "nft-91", panelWall.get() + 1_200L, false);
        assertNull(tooShort, "Budget < 1500ms must fail-closed");

        // Simulate panel wall-clock jump (+1500ms while monotonic clock doesn't move) -> invalidates cached envelope!
        int beforeJumpSyncs = syncCalls.get();
        long genBefore = sync.panelClockGeneration();
        panelWall.addAndGet(1_500L);
        assertTrue(sync.checkPanelClockJump());
        assertTrue(sync.panelClockGeneration() > genBefore);
        assertNull(sync.currentEnvelope("ws-91"), "Panel clock jump must immediately invalidate session envelope");

        NodeClockSync.Translation afterJump = sync.translateDeadline(91L, "ws-91", "nft-91", panelWall.get() + 60_000L, false);
        assertNotNull(afterJump);
        assertEquals(beforeJumpSyncs + 1, syncCalls.get(), "Translation after panel clock jump must force fresh sync");
        assertNull(sync.translateDeadline(91L, "ws-91", "nft-91", panelWall.get() + 60_000L, false, "other"));
    }

    @Test
    void excessiveRttMustBlockBothFreshAndCachedClockSamples() {
        for (long rtt : List.of(1999L, 2000L, 2001L, 2500L)) {
            AtomicLong time = new AtomicLong(100_000L);
            NodeClockSync clocks = new NodeClockSync(time::get, time::get, (node, ws, ns, nonce) -> {
                time.addAndGet(rtt);
                GostDto dto = new GostDto();
                dto.setCode(0);
                dto.setData(new JSONObject(Map.of("nodeId", node, "sessionId", ns, "instanceId", "live",
                        "syncId", nonce, "nodeMonoMs", 100_000L, "clockEpoch", 1L, "success", true)));
                return dto;
            });
            boolean accepted = rtt <= NodeClockSync.MAX_ENVELOPE_WIDTH_MS;
            assertEquals(accepted, clocks.translateDeadline(1, "ws", "ns", 160_000L, false, "live") != null);
            assertEquals(accepted, clocks.currentEnvelope("ws") != null);
            assertEquals(accepted, clocks.ensureClockEpoch(1, "ws", "ns", false, "live") != null);
        }
    }

    @Test
    void v2RenewAutoResyncsOnClockEpochStaleAndRejectsSilentDowngrade() throws Exception {
        long nodeId = 90092L;
        String secret = "stage2-secret-90092";
        WebSocketServer server = new WebSocketServer();
        NodeService nodeService = mock(NodeService.class);
        when(nodeService.update(any())).thenReturn(true);
        setField(server, "nodeService", nodeService);

        AtomicInteger renewCalls = new AtomicInteger();
        AtomicInteger syncCalls = new AtomicInteger();
        AtomicLong epoch = new AtomicLong(1L);
        List<JSONObject> capturedRenews = new CopyOnWriteArrayList<>();
        // Mode: 0 = return CLOCK_EPOCH_STALE on 1st renew then V2 success on 2nd;
        //       1 = return legacy leaseVersion=0 on V2 session (must reject!);
        //       2 = return leaseRemaining=0 on V2 session (must reject!).
        AtomicInteger mode = new AtomicInteger(0);

        WebSocketSession session = mock(WebSocketSession.class);
        Map<String, Object> attrs = new java.util.concurrent.ConcurrentHashMap<>();
        attrs.put("type", "1");
        attrs.put("id", nodeId);
        attrs.put("nodeSecret", secret);
        attrs.put("nftSessionId", "nft-sess-90092");
        attrs.put("nftPlanV1", true);
        attrs.put("nftLeaseV2", true);
        when(session.getId()).thenReturn("ws-sess-90092");
        when(session.isOpen()).thenReturn(true);
        when(session.getAttributes()).thenReturn(attrs);

        doAnswer(inv -> {
            TextMessage raw = inv.getArgument(0);
            JSONObject env = JSON.parseObject(raw.getPayload());
            String decrypted = com.admin.common.utils.AESCrypto.create(secret).decryptString(env.getString("data"));
            JSONObject cmd = JSON.parseObject(decrypted);
            String reqId = cmd.getString("requestId");
            String type = cmd.getString("type");
            JSONObject data = cmd.getJSONObject("data");

            JSONObject reply;
            if ("NftClockSync".equals(type)) {
                int sc = syncCalls.incrementAndGet();
                long curEpoch = sc >= 2 ? 2L : epoch.get();
                epoch.set(curEpoch);
                reply = new JSONObject(Map.of(
                        "requestId", reqId,
                        "success", true,
                        "message", "OK",
                        "data", new JSONObject(Map.of(
                                "success", true,
                                "syncId", data.getString("syncId"),
                                "nodeId", nodeId,
                                "sessionId", data.getString("sessionId"),
                                "instanceId", "inst-v2-live",
                                "nodeMonoMs", 50_000L + sc * 100L,
                                "observedAt", System.currentTimeMillis() - 45_000L, // -45s skewed node!
                                "clockEpoch", curEpoch
                        ))
                ));
            } else {
                capturedRenews.add(data);
                int call = renewCalls.incrementAndGet();
                int m = mode.get();
                if (m == 0 && call == 1) {
                    reply = new JSONObject(Map.of(
                            "requestId", reqId,
                            "success", false,
                            "message", "clock epoch stale",
                            "data", new JSONObject(Map.of(
                                    "success", false,
                                    "operationId", data.getString("operationId"),
                                    "nodeId", nodeId,
                                    "sessionId", data.getString("sessionId"),
                                    "instanceId", "inst-v2-live",
                                    "phase", "LEASE_RENEWED",
                                    "failureCode", "CLOCK_EPOCH_STALE",
                                    "leaseVersion", 2,
                                    "clockEpoch", 2L
                            ))
                    ));
                } else {
                    int retVersion = (m == 1) ? 0 : 2;
                    long retRem = (m == 2) ? 0L : 89L;
                    JSONObject itemRes = new JSONObject(Map.of(
                            "resourceId", "fwd-77-tcp-g1",
                            "verified", true,
                            "generation", 1L,
                            "present", true,
                            "fenced", false,
                            "pendingIntent", false,
                            "policyEpoch", 1L,
                            "draining", false,
                            "leaseRemaining", retRem,
                            // Deliberately -45s skewed node wall leaseUntil!
                            "leaseUntil", System.currentTimeMillis() + 44_000L
                    ));
                    JSONObject payload = new JSONObject();
                    payload.put("success", true);
                    payload.put("operationId", data.getString("operationId"));
                    payload.put("nodeId", nodeId);
                    payload.put("sessionId", data.getString("sessionId"));
                    payload.put("instanceId", "inst-v2-live");
                    payload.put("phase", "LEASE_RENEWED");
                    payload.put("leaseVersion", retVersion);
                    payload.put("nodeMonoMs", 50_500L);
                    payload.put("observedAt", System.currentTimeMillis() - 45_000L);
                    payload.put("clockEpoch", epoch.get());
                    if (m == 3) itemRes.put("verified", false);
                    if (m == 4) itemRes.put("generation", 2L);
                    if (m == 5) payload.put("leaseVersion", 3);
                    if (m == 6) itemRes.put("reason", "LEASE_READBACK_MISMATCH");
                    JSONArray rows = new JSONArray(List.of(itemRes));
                    if (m == 7) {
                        rows.add(new JSONObject(Map.of("resourceId", "fwd-77-udp-g1", "present", true, "fenced", false,
                                "policyEpoch", 1L, "generation", 1L, "draining", false, "reason", "USAGE_PENDING")));
                    }
                    payload.put("resourceResults", rows);
                    reply = new JSONObject(Map.of(
                            "requestId", reqId,
                            "success", true,
                            "message", "OK",
                            "data", payload
                    ));
                }
            }
            String enc = com.admin.common.utils.AESCrypto.create(secret).encrypt(reply.toJSONString());
            JSONObject wire = JSONObject.of("encrypted", true, "data", enc);
            server.handleTextMessage(session, new TextMessage(wire.toJSONString()));
            return null;
        }).when(session).sendMessage(any(TextMessage.class));

        server.afterConnectionEstablished(session);
        try {
            assertTrue(WebSocketServer.supportsNftLeaseV2(nodeId));

            // A nested sync can shorten the enclosing RPC budget, never extend or drop it.
            java.util.function.Supplier<GostDto> checkClock = () -> WebSocketServer.sendClockSync(
                    nodeId, session.getId(), "nft-sess-90092", "expired-budget");
            WebSocketServer.withBudget(System.nanoTime() - 1L, () -> {
                assertEquals("PRE_SEND_DEADLINE", WebSocketServer.withRpcBudget(
                        System.nanoTime() + 2_000_000_000L, checkClock).getTransportStatus());
                assertEquals("PRE_SEND_DEADLINE", checkClock.get().getTransportStatus());
                return true;
            });
            assertEquals(0, syncCalls.get());

            EngineLeaseScheduler scheduler = new EngineLeaseScheduler();
            EngineResourceMapper resourceMapper = mock(EngineResourceMapper.class);
            LeaseDiagnosticRegistry diag = new LeaseDiagnosticRegistry();
            NodeNftCapabilityRegistry capReg = new NodeNftCapabilityRegistry();
            capReg.updateFromNode(nodeId, "ws-sess-90092", JSONObject.of("state", "READY", "instanceId", "inst-v2-live"));
            NodeClockSync clockSync = new NodeClockSync();

            setField(scheduler, "resourceMapper", resourceMapper);
            setField(scheduler, "diagnostics", diag);
            setField(scheduler, "capabilityRegistry", capReg);
            setField(scheduler, "clockSync", clockSync);

            EngineResource r = new EngineResource();
            r.setNodeId(nodeId);
            r.setOwnerKind("forward");
            r.setOwnerId(77L);
            r.setGeneration(1L);
            r.setProtocol("tcp");
            r.setResourceId("fwd-77-tcp-g1");
            r.setState("active");
            r.setPolicyEpoch(1L);

            Method sendRenew = EngineLeaseScheduler.class.getDeclaredMethod("sendRenew", long.class, List.class, long.class);
            sendRenew.setAccessible(true);

            // Case A: CLOCK_EPOCH_STALE triggers 1 automatic re-sync + retry and succeeds with 90s V2 cap!
            long now = System.currentTimeMillis();
            sendRenew.invoke(scheduler, nodeId, List.of(r), now + 90_000L);
            assertEquals(2, syncCalls.get(), "Should sync once initially and re-sync once after CLOCK_EPOCH_STALE");
            assertEquals(2, renewCalls.get(), "Should retry NftRenewLease once after CLOCK_EPOCH_STALE");
            assertEquals(2, capturedRenews.get(0).getIntValue("leaseVersion"));
            assertEquals(1L, capturedRenews.get(0).getLongValue("clockEpoch"));
            assertEquals(2L, capturedRenews.get(1).getLongValue("clockEpoch"));
            assertTrue(capturedRenews.get(1).getLongValue("nodeMonoDeadlineMs") > 0L);
            verify(resourceMapper, times(1)).update(isNull(), any());

            // Case B: V2 session returning leaseVersion=0 MUST be rejected (zero silent downgrade!).
            mode.set(1);
            sendRenew.invoke(scheduler, nodeId, List.of(r), System.currentTimeMillis() + 90_000L);
            verify(resourceMapper, times(1)).update(isNull(), any()); // still 1, not 2!

            // Case C: V2 session returning leaseRemaining=0 for active resource MUST be rejected!
            mode.set(2);
            sendRenew.invoke(scheduler, nodeId, List.of(r), System.currentTimeMillis() + 90_000L);
            verify(resourceMapper, times(1)).update(isNull(), any()); // still 1, not 2!
            var entries = diag.activeFor("forward", 77L, 1L, "inst-v2-live", System.currentTimeMillis());
            assertEquals(1, entries.size());
            assertEquals("ZERO_LEASE_REMAINING", entries.get(0).code());
            setField(scheduler, "recoveryService", mock(EngineLeaseRecoveryService.class));
            for (int invalid = 3; invalid <= 6; invalid++) {
                mode.set(invalid);
                sendRenew.invoke(scheduler, nodeId, List.of(r), System.currentTimeMillis() + 90_000L);
                verify(resourceMapper, times(1)).update(isNull(), any());
            }
            EngineResource udp = new EngineResource();
            org.springframework.beans.BeanUtils.copyProperties(r, udp);
            udp.setProtocol("udp");
            udp.setResourceId("fwd-77-udp-g1");
            udp.setLeaseUntil(System.currentTimeMillis() + 20_000L);
            mode.set(7);
            sendRenew.invoke(scheduler, nodeId, List.of(r, udp), System.currentTimeMillis() + 90_000L);
            verify(resourceMapper, times(2)).update(isNull(), any());
            var remaining = diag.activeFor("forward", 77L, 1L, "inst-v2-live", System.currentTimeMillis());
            assertEquals(1, remaining.size());
            assertEquals("USAGE_PENDING", remaining.get(0).code());

            // A clock failure must not revoke the shorter sibling in the same batch.
            long start = System.currentTimeMillis();
            r.setLeaseUntil(start + 80_000L);
            udp.setLeaseUntil(start + 20_000L);
            mode.set(1); // Wrong-version receipt is not confirmation of the cut.
            NodeClockSync unavailable = new NodeClockSync(System::currentTimeMillis,
                    () -> System.nanoTime() / 1_000_000L, (a,b,c,d) -> null);
            setField(scheduler, "clockSync", unavailable);
            sendRenew.invoke(scheduler, nodeId, List.of(r, udp), start + 35_000L);
            var cut = capturedRenews.get(capturedRenews.size() - 1);
            var badCut = diag.activeFor("forward", 77L, 1L, "inst-v2-live", System.currentTimeMillis()).stream()
                    .anyMatch(entry -> "tcp".equals(entry.protocol()) && "CUT_UNCONFIRMED".equals(entry.code()));
            setField(scheduler, "clockSync", clockSync);
            mode.set(0); // 89 seconds is below the protocol cap, but exceeds this shorter grant.
            sendRenew.invoke(scheduler, nodeId, List.of(r), start + 35_000L);
            assertAll(
                    () -> assertTrue(cut.getBooleanValue("expireOnly")),
                    () -> assertEquals(List.of(r.getResourceId()), cut.getJSONArray("resourceIds")),
                    () -> assertEquals(Set.of(r.getResourceId()), cut.getJSONObject("leaseEpochs").keySet()),
                    () -> assertEquals(Set.of(r.getResourceId()), cut.getJSONObject("drainOnly").keySet()),
                    () -> assertTrue(badCut, "An unconfirmed cut must not show a healthy lease"),
                    () -> verify(resourceMapper, times(2)).update(isNull(), any()));

            // A missing proof of the 90s extension must not hide a later 15s cut
            // just because the previous confirmed lease has less than 1s left.
            r.setLeaseUntil(System.currentTimeMillis() + 750L);
            mode.set(1);
            sendRenew.invoke(scheduler, nodeId, List.of(r), System.currentTimeMillis() + 90_000L);
            int beforeRetry = capturedRenews.size();
            setField(scheduler, "clockSync", unavailable);
            sendRenew.invoke(scheduler, nodeId, List.of(r), System.currentTimeMillis() + 15_000L);
            assertEquals(beforeRetry + 1, capturedRenews.size());
            assertTrue(capturedRenews.get(beforeRetry).getBooleanValue("expireOnly"));
            verify(resourceMapper, times(2)).update(isNull(), any());
            scheduler.stop();
        } finally {
            server.afterConnectionClosed(session, CloseStatus.NORMAL);
        }
    }

    @Test
    void v2RemainingSecondsAndPairLeaseIgnoreSkewedNodeWallClockAndEnforceBoundaries() throws Exception {
        assertEquals(90, EngineLeaseScheduler.QUOTA_LEASE_SECONDS);
        assertEquals(30, EngineLeaseScheduler.LEGACY_QUOTA_LEASE_SECONDS);
        assertEquals(65_000L, EngineLeaseScheduler.V2_QUOTA_RENEW_THRESHOLD_MS);
        assertEquals(24_000L, EngineLeaseScheduler.LEGACY_QUOTA_RENEW_THRESHOLD_MS);
        assertEquals(6L, EngineLeaseScheduler.RENEW_RPC_BUDGET_SECONDS);

        long started = 1_700_000_000_000L;
        long deadline = started + 90_000L;

        // V2 receipt from a -45s skewed node: leaseUntil is 45s behind, but leaseRemaining is 89s!
        JSONObject v2Receipt = new JSONObject();
        v2Receipt.put("leaseVersion", 2);
        v2Receipt.put("resourceResults", new JSONArray(List.of(
                JSONObject.of("present", true, "leaseRemaining", 89L, "leaseUntil", started + 44_000L)
        )));
        assertEquals(89, EngineDeploymentService.remainingSeconds(v2Receipt, started, deadline, 90, true),
                "V2 remainingSeconds must trust monotonic leaseRemaining and ignore skewed node wall leaseUntil");

        // V2 receipt with leaseRemaining=0 or > max must return 0 (rejected).
        JSONObject zeroReceipt = new JSONObject();
        zeroReceipt.put("leaseVersion", 2);
        zeroReceipt.put("resourceResults", new JSONArray(List.of(
                JSONObject.of("present", true, "leaseRemaining", 0L, "leaseUntil", started + 89_000L)
        )));
        assertEquals(0, EngineDeploymentService.remainingSeconds(zeroReceipt, started, deadline, 90, true));

        JSONObject overCapReceipt = new JSONObject();
        overCapReceipt.put("leaseVersion", 2);
        overCapReceipt.put("resourceResults", new JSONArray(List.of(
                JSONObject.of("present", true, "leaseRemaining", 95L, "leaseUntil", started + 95_000L)
        )));
        assertEquals(0, EngineDeploymentService.remainingSeconds(overCapReceipt, started, deadline, 90, true));

        // InspectCheck.pairLease on V2 receipt with skewed node wall leaseUntil:
        EngineDeploymentService.InspectCheck ic = new EngineDeploymentService.InspectCheck();
        ic.allPresent = true;
        JSONObject inspectReceipt = new JSONObject();
        inspectReceipt.put("complete", true);
        inspectReceipt.put("phase", "INSPECTED");
        inspectReceipt.put("clockEpoch", 3L);
        inspectReceipt.put("resourceResults", new JSONArray(List.of(
                JSONObject.of("observedTarget", "10.0.0.2:8080", "leaseRemaining", 115L, "leaseUntil", started - 10_000L),
                JSONObject.of("observedTarget", "10.0.0.2:8080", "leaseRemaining", 112L, "leaseUntil", started - 10_000L)
        )));
        ic.receipt = inspectReceipt;
        assertEquals(started + 112_000L, ic.pairLease("10.0.0.2:8080", started, 120));

        // Verify classifyOutcome allows 0 lease on paused/prepared (expectActive=false) while rejecting on active!
        inspectReceipt.getJSONArray("resourceResults").getJSONObject(0).put("leaseRemaining", 121L);
        assertEquals(0, ic.pairLease("10.0.0.2:8080", started, 120), "A V2 pair with an invalid duration is unconfirmed");

        EngineDeploymentService svc = new EngineDeploymentService();
        Method classify = EngineDeploymentService.class.getDeclaredMethod(
                "classifyOutcome", GostDto.class, List.class, boolean.class, boolean.class, int.class);
        classify.setAccessible(true);

        GostDto preparedResp = new GostDto();
        preparedResp.setCode(0);
        JSONObject prepData = new JSONObject();
        prepData.put("success", true);
        prepData.put("leaseVersion", 2);
        prepData.put("actualDigest", "sha256:" + "a".repeat(64));
        prepData.put("resourceResults", new JSONArray(List.of(
                new JSONObject(Map.of("resourceId", "fwd-1-tcp-g1", "present", true, "pendingIntent", false,
                        "draining", false, "fenced", true, "leaseRemaining", 0L))
        )));
        preparedResp.setData(prepData);
        Object prepOutcome = classify.invoke(svc, preparedResp, List.of("fwd-1-tcp-g1"), false, true, 90);
        Field statusField = prepOutcome.getClass().getDeclaredField("status");
        statusField.setAccessible(true);
        assertEquals("CONFIRMED", statusField.get(prepOutcome).toString(),
                "Prepared/paused V2 items must allow leaseRemaining=0");

        // Active item with leaseVersion=0 on V2 session -> UNCONFIRMED (reject silent downgrade!)
        GostDto downgradeResp = new GostDto();
        downgradeResp.setCode(0);
        JSONObject downData = new JSONObject();
        downData.put("success", true);
        downData.put("leaseVersion", 0);
        downData.put("actualDigest", "sha256:" + "b".repeat(64));
        downData.put("resourceResults", new JSONArray(List.of(
                new JSONObject(Map.of("resourceId", "fwd-1-tcp-g1", "present", true, "pendingIntent", false,
                        "draining", false, "fenced", false, "leaseRemaining", 30L))
        )));
        downgradeResp.setData(downData);
        Object downOutcome = classify.invoke(svc, downgradeResp, List.of("fwd-1-tcp-g1"), true, true, 90);
        assertEquals("UNCONFIRMED", statusField.get(downOutcome).toString(),
                "V2 session must reject legacy leaseVersion=0 activation receipt");
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        f.set(target, value);
    }
}
