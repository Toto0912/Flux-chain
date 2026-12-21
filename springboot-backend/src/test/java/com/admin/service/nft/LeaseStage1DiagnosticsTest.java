package com.admin.service.nft;

import com.admin.common.utils.AESCrypto;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineResource;
import com.admin.entity.Forward;
import com.admin.mapper.EngineResourceMapper;
import com.admin.mapper.ForwardChainMapper;
import com.admin.mapper.ForwardMapper;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.sql.ResultSet;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class LeaseStage1DiagnosticsTest {

    private final List<WebSocketSession> opened = new ArrayList<>();
    private final WebSocketServer server = new WebSocketServer();

    @AfterEach
    void cleanup() {
        for (WebSocketSession s : opened) {
            server.afterConnectionClosed(s, CloseStatus.NORMAL);
        }
        opened.clear();
    }

    @Test
    void diagnosticCacheIsolatesProtocolInstanceAndGeneration() {
        LeaseDiagnosticRegistry reg = new LeaseDiagnosticRegistry();
        long now = System.currentTimeMillis();

        reg.recordFailure("forward", 10L, 1L, "inst-a", 3L, "udp", "fwd-10-udp-g3",
                "USAGE_PENDING", null, "pending", 4, 125_000L, now);
        reg.recordFailure("forward", 10L, 1L, "inst-a", 3L, "tcp", "fwd-10-tcp-g3",
                "EXPIRED_OR_PAUSED", null, "expired", 0, 0L, now);

        // TCP succeeding must NOT wipe UDP's USAGE_PENDING failure.
        reg.recordSuccess("forward", 10L, 1L, "inst-a", 3L, "tcp", "fwd-10-tcp-g3", now + 100);
        assertEquals("USAGE_PENDING", reg.resolveSpecificIssue("forward", 10L, 3L, "inst-a", now + 200));

        // Newer generation or different instance must NOT inherit stale failure.
        assertNull(reg.resolveSpecificIssue("forward", 10L, 4L, "inst-a", now + 200));
        assertNull(reg.resolveSpecificIssue("forward", 10L, 3L, "inst-b", now + 200));

        // UDP succeeding clears the remaining failure.
        reg.recordSuccess("forward", 10L, 1L, "inst-a", 3L, "udp", "fwd-10-udp-g3", now + 300);
        assertNull(reg.resolveSpecificIssue("forward", 10L, 3L, "inst-a", now + 400));
    }

    @Test
    void chainDiagnosticsTrackEachResourceAndCurrentNodeInstanceIndependently() {
        LeaseDiagnosticRegistry reg = new LeaseDiagnosticRegistry();
        long now = System.currentTimeMillis();
        var revs = Map.of(42L, 7L);
        java.util.function.LongFunction<String> live = node -> node == 1 ? "entry" : "exit";
        reg.recordFailure("chain", 42L, 2L, "exit", 7L, "udp", "a",
                "CLOCK_ANOMALY", null, "", 0, 0L, now);
        reg.recordFailure("chain", 42L, 2L, "exit", 7L, "udp", "b",
                "USAGE_PENDING", null, "", 1, 0L, now);
        reg.recordFailure("chain", 42L, 1L, "entry", 7L, "tcp", "c",
                "LEASE_EXPIRED", null, "", 0, 0L, now);
        assertEquals("USAGE_PENDING", reg.issuesByOwner("chain", revs, live, now).get(42L));
        reg.recordSuccess("chain", 42L, 2L, "exit", 7L, "udp", "b", now + 10);
        reg.recordSuccess("chain", 42L, 3L, "exit", 7L, "udp", "a", now + 10);
        assertEquals("CLOCK_ANOMALY", reg.issuesByOwner("chain", revs, live, now + 11).get(42L));
        assertEquals(0, reg.lastSuccessAt("chain", 42L, 2L, "exit", 7L, "udp", "a"));
        assertEquals("EXPIRED", reg.issuesByOwner("chain", revs, node -> "entry", now + 11).get(42L));
        assertTrue(reg.issuesByOwner("chain", Map.of(42L, 8L), live, now + 11).isEmpty());
        reg.recordSuccess("chain", 42L, 2L, "exit", 7L, "udp", "a", now + 12);
        reg.recordFailure("chain", 42L, 2L, "exit", 7L, "udp", "a",
                "USAGE_PENDING", null, "", 1, 0L, now + 11);
        assertEquals("EXPIRED", reg.issuesByOwner("chain", revs, live, now + 13).get(42L));
        assertTrue(reg.issuesByOwner("chain", revs, live, now + LeaseDiagnosticRegistry.ENTRY_TTL_MS + 1).isEmpty());
    }

    @Test
    void schemaHealthPartitionsForwardAndChainDomains() {
        Set<String> tables = new HashSet<>(List.of(
                "engine_resource", "engine_switch", "engine_operation", "engine_operation_command",
                "engine_operation_node", "engine_owner_floor", "engine_usage_binding",
                "engine_usage_cursor", "node_port_reservation",
                "user", "user_tunnel", "forward", "forward_operation", "forward_chain"));
        Map<String, List<String>> cols = new LinkedHashMap<>();
        cols.put("engine_resource", List.of("node_id", "resource_id", "owner_kind", "owner_id",
                "generation", "policy_epoch", "state", "lease_until", "meter_blocked", "binding_id"));
        cols.put("engine_switch", List.of("owner_kind", "owner_id", "task_id", "target_engine", "phase", "revision", "started_at", "updated_at", "finished_at", "node_details"));
        cols.put("engine_operation", List.of("op_id", "owner_kind", "owner_id", "phase", "policy_epoch"));
        cols.put("engine_operation_command", List.of("command_id", "op_id", "node_id"));
        cols.put("engine_operation_node", List.of("op_id", "node_id", "phase"));
        cols.put("engine_owner_floor", List.of("owner_kind", "owner_id", "max_rev", "max_policy_epoch"));
        cols.put("engine_usage_binding", List.of("binding_id", "owner_kind", "owner_id", "settlement_status"));
        cols.put("engine_usage_cursor", List.of("node_id", "resource_id", "meter_epoch", "instance_id", "last_seq", "binding_id"));
        cols.put("node_port_reservation", List.of("node_id", "port", "phase", "resource_ref"));
        // Simulate missing user.settled_period while everything else (including chain) is intact!
        cols.put("forward", List.of("nft_target_family"));
        cols.put("user", List.of("id"));
        cols.put("user_tunnel", List.of("settled_period"));
        cols.put("forward_operation", List.of("forward_id", "token", "operation_type", "engine_op_id", "switch_config"));
        cols.put("forward_chain", List.of("chain_engine", "effective_engine", "desired_rev", "confirmed_rev", "policy_epoch"));

        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        doAnswer(inv -> {
            String sql = inv.getArgument(0);
            RowCallbackHandler rch = inv.getArgument(1);
            if (sql.contains("information_schema.tables")) {
                for (String t : tables) {
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getString(1)).thenReturn(t);
                    rch.processRow(rs);
                }
            } else {
                for (var e : cols.entrySet()) {
                    for (String c : e.getValue()) {
                        ResultSet rs = mock(ResultSet.class);
                        when(rs.getString(1)).thenReturn(e.getKey());
                        when(rs.getString(2)).thenReturn(c);
                        rch.processRow(rs);
                    }
                }
            }
            return null;
        }).when(jdbc).query(anyString(), any(RowCallbackHandler.class));

        NftSchemaHealth health = new NftSchemaHealth();
        ReflectionTestUtils.setField(health, "db", jdbc);
        health.refresh();

        // Missing settled_period blocks ordinary forward ONLY; chain stays healthy!
        assertFalse(health.isForwardHealthy());
        assertTrue(health.blockingReasonForForward().contains("user.settled_period"));
        assertTrue(health.isChainHealthy());
        assertNull(health.blockingReasonForChain());

        // After migration adds user.settled_period, online refresh restores health without restart.
        cols.put("user", List.of("id", "settled_period"));
        health.refresh();
        assertTrue(health.isForwardHealthy());
        assertNull(health.blockingReasonForForward());

        cols.put("forward", List.of("id"));
        health.refresh();
        assertTrue(health.blockingReasonForForward().contains("forward.nft_target_family"));
        assertTrue(health.isChainHealthy());
        cols.put("forward", List.of("nft_target_family"));

        cols.put("forward_operation", List.of("forward_id", "token", "operation_type", "engine_op_id"));
        health.refresh();
        assertFalse(health.isForwardHealthy());
        assertTrue(health.isChainHealthy());

        // Query exception produces CHECK_ERROR distinctly from MISSING_SCHEMA.
        doThrow(new RuntimeException("access denied")).when(jdbc).query(anyString(), any(RowCallbackHandler.class));
        var errSnap = health.refresh();
        assertEquals(NftSchemaHealth.Status.CHECK_ERROR, errSnap.common().status());
        assertFalse(health.isForwardHealthy());
        assertFalse(health.isChainHealthy());
        when(jdbc.queryForObject(anyString(), eq(Boolean.class))).thenReturn(false);
        assertTrue(assertThrows(IllegalStateException.class, () -> health.run(null))
                .getMessage().contains("nft_target_family"));
    }

    @Test
    void batchAllRejectedReceiptStillRecordsDiagnosticsAndNeverExtendsLease() throws Exception {
        long nodeId = 9901L;
        String secret = "stage1-secret-9901";
        AESCrypto crypto = AESCrypto.create(secret);
        NodeNftCapabilityRegistry capRegistry = new NodeNftCapabilityRegistry();
        LeaseDiagnosticRegistry diagRegistry = new LeaseDiagnosticRegistry();
        com.admin.service.NodeService mockNodeService = mock(com.admin.service.NodeService.class);
        com.admin.entity.Node mockNode = new com.admin.entity.Node();
        mockNode.setId(nodeId);
        mockNode.setStatus(1);
        when(mockNodeService.getById(nodeId)).thenReturn(mockNode);
        when(mockNodeService.update(any())).thenReturn(true);
        ReflectionTestUtils.setField(server, "nodeService", mockNodeService);

        String[] replyInstance = {"inst-live"};
        WebSocketSession session = mock(WebSocketSession.class);
        Map<String, Object> attrs = new HashMap<>(Map.of(
                "id", nodeId, "type", "1", "nodeSecret", secret,
                "encryptedCommands", true, "nftPlanV1", true));
        String wsId = "ws-stage1-" + UUID.randomUUID();
        when(session.getAttributes()).thenReturn(attrs);
        when(session.getId()).thenReturn(wsId);
        when(session.isOpen()).thenReturn(true);

        doAnswer(call -> {
            JSONObject env = JSONObject.parseObject(((TextMessage) call.getArgument(0)).getPayload());
            JSONObject cmd = JSONObject.parseObject(crypto.decryptString(env.getString("data")));
            JSONObject reqData = cmd.getJSONObject("data");
            // Simulate coordinator.go:2099 returning Success=false (all items rejected)
            JSONObject receipt = new JSONObject();
            receipt.put("operationId", reqData.getString("operationId"));
            receipt.put("nodeId", nodeId);
            receipt.put("sessionId", reqData.getString("sessionId"));
            receipt.put("instanceId", replyInstance[0]);
            receipt.put("phase", "LEASE_RENEWED");
            receipt.put("success", false);
            receipt.put("failureCode", "POLICY_CONFLICT");
            receipt.put("message", "no eligible lease targets");
            JSONObject tcpRes = new JSONObject(Map.of(
                    "resourceId", "fwd-50-tcp-g2", "present", true, "fenced", false,
                    "policyEpoch", 1L, "draining", false, "reason", "USAGE_PENDING",
                    "pendingUsageCount", 3, "oldestPendingAgeMs", 130_000L));
            JSONObject udpRes = new JSONObject(Map.of(
                    "resourceId", "fwd-50-udp-g2", "present", true, "fenced", true,
                    "policyEpoch", 1L, "draining", false, "reason", "EXPIRED_OR_PAUSED"));
            receipt.put("resourceResults", List.of(tcpRes, udpRes));
            JSONObject reply = new JSONObject();
            reply.put("requestId", cmd.getString("requestId"));
            reply.put("success", false);
            reply.put("message", "no eligible lease targets");
            reply.put("data", receipt);
            JSONObject wrapped = JSONObject.of("encrypted", true, "data", crypto.encrypt(reply.toJSONString()));
            server.handleTextMessage(session, new TextMessage(wrapped.toJSONString()));
            return null;
        }).when(session).sendMessage(any());

        server.afterConnectionEstablished(session);
        opened.add(session);
        capRegistry.updateFromNode(nodeId, wsId, JSONObject.of("instanceId", "inst-live", "state", "READY", "activeVerified", true));

        EngineResourceMapper resMapper = mock(EngineResourceMapper.class);
        ForwardMapper fwdMapper = mock(ForwardMapper.class);
        ForwardChainMapper chainMapper = mock(ForwardChainMapper.class);
        JdbcTemplate eligDb = mock(JdbcTemplate.class);
        long now = System.currentTimeMillis();
        doAnswer(inv -> {
            RowCallbackHandler rch = inv.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getLong(1)).thenReturn(50L);
            when(rs.getLong(2)).thenReturn(now + 600_000L);
            rch.processRow(rs);
            return null;
        }).when(eligDb).query(anyString(), any(RowCallbackHandler.class), any());
        LeaseEligibility eligibility = new LeaseEligibility(eligDb);

        EngineResource tcp = new EngineResource();
        tcp.setNodeId(nodeId); tcp.setResourceId("fwd-50-tcp-g2"); tcp.setOwnerKind("forward"); tcp.setOwnerId(50L);
        tcp.setGeneration(2L); tcp.setPolicyEpoch(1L); tcp.setProtocol("tcp"); tcp.setState("active");
        tcp.setLeaseUntil(now + 10_000L);
        EngineResource udp = new EngineResource();
        udp.setNodeId(nodeId); udp.setResourceId("fwd-50-udp-g2"); udp.setOwnerKind("forward"); udp.setOwnerId(50L);
        udp.setGeneration(2L); udp.setPolicyEpoch(1L); udp.setProtocol("udp"); udp.setState("active");
        udp.setLeaseUntil(now + 10_000L);

        Forward f = new Forward();
        f.setId(50L); f.setStatus(1); f.setEffectiveEngine("nftables"); f.setPolicyEpoch(1L);
        when(resMapper.selectList(any())).thenReturn(List.of(tcp, udp));
        when(fwdMapper.selectBatchIds(any())).thenReturn(List.of(f));

        EngineLeaseScheduler scheduler = new EngineLeaseScheduler();
        ReflectionTestUtils.setField(scheduler, "resourceMapper", resMapper);
        ReflectionTestUtils.setField(scheduler, "forwardMapper", fwdMapper);
        ReflectionTestUtils.setField(scheduler, "forwardChainMapper", chainMapper);
        ReflectionTestUtils.setField(scheduler, "eligibility", eligibility);
        ReflectionTestUtils.setField(scheduler, "capabilityRegistry", capRegistry);
        ReflectionTestUtils.setField(scheduler, "diagnostics", diagRegistry);

        try {
            // 1) Wrong instanceId must be rejected completely (neither DB update nor diagnostics)
            replyInstance[0] = "inst-wrong";
            scheduler.renewActiveLeases();
            Thread.sleep(300);
            assertTrue(diagRegistry.activeFor("forward", 50L, 2L, "inst-live", System.currentTimeMillis()).isEmpty());
            verify(resMapper, never()).update(any(), any());

            // 2) Matching instanceId with batch-all-rejected MUST parse diagnostics and still never extend DB lease!
            replyInstance[0] = "inst-live";
            scheduler.renewActiveLeases();
            long waitEnd = System.currentTimeMillis() + 3000;
            while (System.currentTimeMillis() < waitEnd
                    && diagRegistry.activeFor("forward", 50L, 2L, "inst-live", System.currentTimeMillis()).size() < 2) {
                Thread.sleep(25);
            }
            var entries = diagRegistry.activeFor("forward", 50L, 2L, "inst-live", System.currentTimeMillis());
            assertEquals(2, entries.size());
            assertEquals("USAGE_PENDING", diagRegistry.resolveSpecificIssue("forward", 50L, 2L, "inst-live", System.currentTimeMillis()));
            verify(resMapper, never()).update(any(), any());
        } finally {
            scheduler.stop();
        }
    }

    @Test
    void domainGuardWaitingIsScopedAndClearsOnSuccessfulRenewal() {
        LeaseDiagnosticRegistry registry = new LeaseDiagnosticRegistry();
        long now = System.currentTimeMillis();
        registry.recordFailure("forward", 5L, 1L, "instance", 3L, "tcp", "rid",
                "DNS_GUARD_PENDING", null, "", 0, 0, now);
        assertEquals("DNS_GUARD_PENDING",registry.resolveSpecificIssue("forward",5L,3L,"instance",now));
        assertNull(registry.resolveSpecificIssue("forward",5L,4L,"instance",now));
        registry.recordSuccess("forward",5L,1L,"instance",3L,"tcp","rid",now+1);
        assertNull(registry.resolveSpecificIssue("forward",5L,3L,"instance",now+2));
    }
}
