package com.admin.service.nft;

import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.ForwardDto;
import com.admin.common.dto.UserTunnelUpdateDto;
import com.admin.common.lang.R;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.NodePortUsageService;
import com.admin.service.QuotaPauseService;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class NftablesForwardSuiteTest {

    private NodeMapper nodeMapper;
    private TunnelMapper tunnelMapper;
    private UserTunnelMapper userTunnelMapper;
    private ForwardMapper forwardMapper;
    private ForwardChainMapper forwardChainMapper;
    private EngineOperationMapper operationMapper;
    private EngineOperationNodeMapper operationNodeMapper;
    private EngineUsageCursorMapper cursorMapper;
    private EngineUsageBindingMapper bindingMapper;
    private UserMapper userMapper;
    private QuotaPauseService quotaPauseService;
    private NodeNftCapabilityRegistry capabilityRegistry;
    private NodePortUsageService portUsageService;
    private NodePortReservationService reservationService;

    private EngineEligibilityService eligibilityService;
    private ChainPlanCompiler compiler;
    private EngineAccountingService accountingService;
    private EngineDeploymentService deploymentService;

    @BeforeEach
    void setUp() {
        nodeMapper = mock(NodeMapper.class);
        tunnelMapper = mock(TunnelMapper.class);
        userTunnelMapper = mock(UserTunnelMapper.class);
        forwardMapper = mock(ForwardMapper.class);
        forwardChainMapper = mock(ForwardChainMapper.class);
        operationMapper = mock(EngineOperationMapper.class);
        operationNodeMapper = mock(EngineOperationNodeMapper.class);
        cursorMapper = mock(EngineUsageCursorMapper.class);
        bindingMapper = mock(EngineUsageBindingMapper.class);
        userMapper = mock(UserMapper.class);
        quotaPauseService = mock(QuotaPauseService.class);
        capabilityRegistry = new NodeNftCapabilityRegistry();
        portUsageService = mock(NodePortUsageService.class);
        reservationService = mock(NodePortReservationService.class);

        eligibilityService = new EngineEligibilityService();
        ReflectionTestUtils.setField(eligibilityService, "nodeMapper", nodeMapper);
        ReflectionTestUtils.setField(eligibilityService, "tunnelMapper", tunnelMapper);
        ReflectionTestUtils.setField(eligibilityService, "userTunnelMapper", userTunnelMapper);
        ReflectionTestUtils.setField(eligibilityService, "forwardMapper", forwardMapper);
        ReflectionTestUtils.setField(eligibilityService, "forwardChainMapper", forwardChainMapper);
        ReflectionTestUtils.setField(eligibilityService, "capabilityRegistry", capabilityRegistry);
        ReflectionTestUtils.setField(eligibilityService, "nodePortUsageService", portUsageService);
        ReflectionTestUtils.setField(eligibilityService, "reservationService", reservationService);

        compiler = new ChainPlanCompiler();

        accountingService = new EngineAccountingService();
        ReflectionTestUtils.setField(accountingService, "cursorMapper", cursorMapper);
        ReflectionTestUtils.setField(accountingService, "bindingMapper", bindingMapper);
        ReflectionTestUtils.setField(accountingService, "forwardMapper", forwardMapper);
        ReflectionTestUtils.setField(accountingService, "forwardChainMapper", forwardChainMapper);
        ReflectionTestUtils.setField(accountingService, "userMapper", userMapper);
        ReflectionTestUtils.setField(accountingService, "userTunnelMapper", userTunnelMapper);
        ReflectionTestUtils.setField(accountingService, "quotaPauseService", quotaPauseService);

        deploymentService = new EngineDeploymentService();
        ReflectionTestUtils.setField(deploymentService, "operationMapper", operationMapper);
        ReflectionTestUtils.setField(deploymentService, "operationNodeMapper", operationNodeMapper);
        ReflectionTestUtils.setField(deploymentService, "forwardMapper", forwardMapper);
        ReflectionTestUtils.setField(deploymentService, "forwardChainMapper", forwardChainMapper);
        ReflectionTestUtils.setField(deploymentService, "tunnelMapper", tunnelMapper);
        ReflectionTestUtils.setField(deploymentService, "userTunnelMapper", userTunnelMapper);
        ReflectionTestUtils.setField(deploymentService, "nodeMapper", nodeMapper);
        ReflectionTestUtils.setField(deploymentService, "compiler", compiler);
        ReflectionTestUtils.setField(deploymentService, "accountingService", accountingService);
    }

    @Test
    void eligibilityRejectsMissingGrantsType2SpeedLimitAndNonUdpChains() {
        Tunnel t2 = new Tunnel();
        t2.setId(10L);
        t2.setType(2);
        t2.setStatus(1);
        t2.setInNodeId(1L);
        when(tunnelMapper.selectById(10)).thenReturn(t2);

        ForwardDto dto = new ForwardDto();
        dto.setTunnelId(10);
        dto.setRemoteAddr("198.51.100.10:8080");
        var denied = eligibilityService.preflightForward(dto, 2, 1, null);
        assertFalse(denied.isEligible());
        assertTrue(denied.getAffectedNodes().isEmpty());
        verify(tunnelMapper,org.mockito.Mockito.never()).selectById(10);
        var resType2 = eligibilityService.preflightForward(dto, 1, 0, null);
        assertFalse(resType2.isEligible());
        assertTrue(resType2.getReasons().get(0).contains("type=1"));

        // A rate-limited grant still requires GOST.
        Tunnel t1 = new Tunnel();
        t1.setId(11L);
        t1.setType(1);
        t1.setStatus(1);
        t1.setInNodeId(1L);
        when(tunnelMapper.selectById(11)).thenReturn(t1);

        Node n1 = new Node();
        n1.setId(1L);
        n1.setName("Entry-1");
        n1.setNftEnabled(true);
        n1.setHttp(0);
        n1.setTls(0);
        n1.setSocks(0);
        when(nodeMapper.selectById(1L)).thenReturn(n1);

        UserTunnel ut = new UserTunnel();
        ut.setId(5);
        ut.setUserId(2);
        ut.setTunnelId(11);
        ut.setStatus(1);
        ut.setSpeedId(99);
        when(userTunnelMapper.selectOne(any())).thenReturn(ut);

        dto.setTunnelId(11);
        var resGrant = eligibilityService.preflightForward(dto, 2, 1, null);
        assertFalse(resGrant.isEligible());
        assertTrue(resGrant.getReasons().stream().anyMatch(r -> r.contains("speedId")));
        assertTrue(resGrant.getAffectedNodes().isEmpty());

        when(userTunnelMapper.selectOne(any())).thenReturn(null);
        dto.setRemoteAddr("198.51.100.10:8080,198.51.100.11:8081");
        var health = new com.admin.common.dto.ForwardTargetHealthConfig();
        health.setEnabled(true);
        health.setUdpMode("echo");
        health.setUdpTargets(Map.of("198.51.100.10:8080", "127.0.0.1:12345"));
        dto.setTargetHealth(health);
        var blocked = eligibilityService.preflightForward(dto, 1, 0, null);
        assertTrue(blocked.getReasons().stream().anyMatch(r -> r.contains("UDP 回显地址")));
        health.setUdpTargets(Map.of("198.51.100.10:8080", "198.51.100.10:12345"));
        dto.setInPort(70000);
        var checked = eligibilityService.preflightForward(dto, 1, 0, null);
        assertFalse(checked.getReasons().stream().anyMatch(r -> r.contains("UDP 回显地址")));
        assertTrue(checked.getReasons().stream().anyMatch(r -> r.contains("入口监听端口")));

        // Only a speed limit conflicts with existing nftables rules.
        when(forwardMapper.selectCount(any())).thenReturn(2);
        UserTunnelUpdateDto utUpd = new UserTunnelUpdateDto();
        assertNull(eligibilityService.checkUserTunnelMutationConflicts(ut, utUpd));
        utUpd.setSpeedId(12);
        assertNotNull(eligibilityService.checkUserTunnelMutationConflicts(ut, utUpd));

        // Chain preflight rejects non-UDP protocols and >256 paths
        ForwardChainDto chainDto = new ForwardChainDto();
        chainDto.setInNodeId(1L);
        chainDto.setProtocol("tcp");
        ForwardChainDto.Hop h1 = new ForwardChainDto.Hop();
        h1.setNodeIds(List.of(2L));
        chainDto.setHops(List.of(h1));
        var chainTcp = eligibilityService.preflightChain(chainDto, null);
        assertFalse(chainTcp.isEligible());
        assertTrue(chainTcp.getReasons().get(0).contains("原生 UDP"));

        chainDto.setProtocol("udp");
        ForwardChainDto.Hop huge = new ForwardChainDto.Hop();
        List<Long> ids = new ArrayList<>();
        for (long i = 2; i <= 260; i++) ids.add(i);
        huge.setNodeIds(ids);
        chainDto.setHops(List.of(huge));
        var chainCap = eligibilityService.preflightChain(chainDto, null);
        assertFalse(chainCap.isEligible());
        assertTrue(chainCap.getReasons().get(0).contains("256"));
    }

    @Test
    void compilerHandlesFormats1To3AndRejectsUnknownFormats() {
        // Legacy format 1
        Map<Long, Set<Integer>> f1 = compiler.collectPortsByNode("{\"1\": 21001, \"2\": 22001}", System.currentTimeMillis());
        assertEquals(Set.of(21001), f1.get(1L));
        assertEquals(Set.of(22001), f1.get(2L));

        // Format 3
        Node entry = new Node();
        entry.setId(1L);
        entry.setServerIp("192.0.2.1");
        JSONObject ep = new JSONObject();
        ep.put("nodeId", 2L);
        ep.put("port", 28100);
        ep.put("stunPort", 28101);
        JSONObject fmt3 = compiler.buildFormat3Snapshot(7L, "op-chain-7-1", 1L, 1L, entry, 20000, List.of(ep));
        assertEquals(3, compiler.detectEndpointPortsFormat(fmt3.toJSONString()));
        Map<Long, Set<Integer>> f3 = compiler.collectPortsByNode(fmt3.toJSONString(), System.currentTimeMillis());
        assertEquals(Set.of(28100, 28101), f3.get(2L));

        // Unknown format 4 must NOT be misparsed as nodeId
        assertEquals(-1, compiler.detectEndpointPortsFormat("{\"format\": 4, \"1\": 9999}"));
        assertTrue(compiler.collectPortsByNode("{\"format\": 4, \"1\": 9999}", System.currentTimeMillis()).isEmpty());
    }

    @Test
    void accountingEnforcesIdempotencyRegressionRejectionAndQuotaPause() {
        EngineUsageBinding binding = new EngineUsageBinding();
        binding.setBindingId("ub-1");
        binding.setOwnerKind("forward");
        binding.setOwnerId(5L);
        binding.setForwardId(5L);
        binding.setUserId(2L);
        binding.setUserTunnelId(3L);
        binding.setTunnelId(11L);
        binding.setNodeId(1L);
        binding.setTrafficRatio(new BigDecimal("1.5"));
        binding.setFlowMode(2);
        when(bindingMapper.selectById("ub-1")).thenReturn(binding);

        User u = new User();
        u.setId(2L);
        u.setStatus(1);
        u.setExpTime(Long.MAX_VALUE);
        u.setFlow(1L);
        u.setInFlow(2_000_000_000L);
        u.setOutFlow(0L);
        when(userMapper.selectById(2L)).thenReturn(u);

        UserTunnel ut = new UserTunnel();
        ut.setId(3);
        ut.setStatus(1);
        ut.setExpTime(Long.MAX_VALUE);
        ut.setFlow(10L);
        when(userTunnelMapper.selectById(3L)).thenReturn(ut);

        when(cursorMapper.selectOne(any())).thenReturn(null);
        JSONObject batch1 = new JSONObject()
                .fluentPut("resourceId", "fwd-5-udp-g1")
                .fluentPut("bindingId", "ub-1")
                .fluentPut("meterEpoch", 1L)
                .fluentPut("seq", 1L)
                .fluentPut("rawD", "100")
                .fluentPut("rawU", "50")
                .fluentPut("nodeId",1L).fluentPut("instanceId","test-instance")
                .fluentPut("policyEpoch",1L).fluentPut("meterBasis","nft_ip_bytes").fluentPut("sampledAt",1000L);
        batch1.put("digest", EngineAccountingService.usageDigest(batch1));
        EngineResourceMapper usageResources = mock(EngineResourceMapper.class);
        EngineResource resource = new EngineResource();
        resource.setBindingId("ub-1");
        resource.setMeterEpoch(1L);
        resource.setOwnerKind("forward");
        resource.setOwnerId(5L);
        resource.setRole("forward");
        when(usageResources.selectOne(any())).thenReturn(resource);
        ReflectionTestUtils.setField(accountingService, "resourceMapper", usageResources);
        JSONObject corrupt = new JSONObject(batch1);
        corrupt.put("rawU","500");
        assertNotEquals(0,accountingService.processUsageV2(1L,corrupt).getCode());
        verify(cursorMapper,never()).insert(any());
        R r1 = accountingService.processUsageV2(1L, batch1);
        assertEquals(0, r1.getCode());
        verify(cursorMapper).insert(any());
        // Account-wide exhaustion must suspend every tunnel of this user.
        verify(quotaPauseService).mark(2, null);
        verify(quotaPauseService, never()).mark(2, 11);

        // Idempotent replay of seq=1 with same digest succeeds without re-charging
        EngineUsageCursor existing = new EngineUsageCursor();
        existing.setNodeId(1L);
        existing.setResourceId("fwd-5-udp-g1");
        existing.setMeterEpoch(1L);
        existing.setLastSeq(1L);
        existing.setRawD("100");
        existing.setRawU("50");
        existing.setLastDigest(batch1.getString("digest"));
        when(cursorMapper.selectOne(any())).thenReturn(existing);

        R replay = accountingService.processUsageV2(1L, batch1);
        assertEquals(0, replay.getCode());
        verify(forwardMapper, times(1)).update(isNull(), any());

        // Recovery must not turn unknown gaps into normal usage. A verified
        // no-op advances the cursor without charging or pausing the user.
        existing.setBindingId("ub-1");
        JSONObject gap = new JSONObject(batch1);
        gap.put("counterGap", true);
        gap.put("seq", 2L);
        gap.put("digest", EngineAccountingService.usageDigest(gap));
        assertNotEquals(0, accountingService.processUsageV2(1L, gap).getCode());
        gap.put("counterRecovered", true);
        for (String bytes : List.of("49","51")) {
            gap.put("rawU", bytes);
            gap.put("digest", EngineAccountingService.usageDigest(gap));
            assertNotEquals(0, accountingService.processUsageV2(1L, gap).getCode());
        }
        gap.put("rawU", "50");
        gap.put("seq", 3L);
        gap.put("digest", EngineAccountingService.usageDigest(gap));
        assertNotEquals(0, accountingService.processUsageV2(1L, gap).getCode());
        gap.put("seq", 2L);
        gap.put("digest", EngineAccountingService.usageDigest(gap));
        assertEquals(0, accountingService.processUsageV2(1L, gap).getCode());
        existing.setLastSeq(2L);
        existing.setLastDigest(gap.getString("digest"));
        assertEquals(0, accountingService.processUsageV2(1L, gap).getCode());
        verify(cursorMapper, times(1)).update(isNull(), any());
        verify(forwardMapper, times(1)).update(isNull(), any());
        verify(quotaPauseService, times(1)).mark(2, null);

        // Regression rawD < prevD rejected
        JSONObject reg = new JSONObject()
                .fluentPut("resourceId", "fwd-5-udp-g1")
                .fluentPut("bindingId", "ub-1")
                .fluentPut("meterEpoch", 1L)
                .fluentPut("seq", 3L)
                .fluentPut("rawD", "90")
                .fluentPut("rawU", "50")
                .fluentPut("nodeId",1L).fluentPut("instanceId","test-instance")
                .fluentPut("policyEpoch",1L).fluentPut("meterBasis","nft_ip_bytes").fluentPut("sampledAt",2000L);
        reg.put("digest", EngineAccountingService.usageDigest(reg));
        R regRes = accountingService.processUsageV2(1L, reg);
        assertNotEquals(0, regRes.getCode());

        // A grant-only limit must leave the user's other tunnels in service.
        u.setInFlow(0L);
        ut.setInFlow(11_000_000_000L);
        reg.put("rawD", "150");
        reg.put("digest", EngineAccountingService.usageDigest(reg));
        assertEquals(0, accountingService.processUsageV2(1L, reg).getCode());
        verify(quotaPauseService).mark(2, 11);
        verify(quotaPauseService, times(1)).mark(2, null);
        assertTrue(regRes.getMsg().contains("COUNTER_GAP"));
    }

    @Test
    void deploymentOperationEnforcesOwnershipAuthAndStaleRevision() {
        EngineOperation op = new EngineOperation();
        op.setOpId("op-fwd-5-1");
        op.setOwnerKind("forward");
        op.setOwnerId(5L);
        op.setExpectedRev(1L);
        op.setPhase("CONFIRMED");
        when(operationMapper.selectById("op-fwd-5-1")).thenReturn(op);

        Forward f = new Forward();
        f.setId(5L);
        f.setUserId(2);
        f.setForwardEngine("nftables");
        f.setEffectiveEngine("nftables");
        when(forwardMapper.selectById(5L)).thenReturn(f);

        EngineOperationNode opNode = new EngineOperationNode();
        opNode.setOpId("op-fwd-5-1");
        opNode.setNodeId(1L);
        opNode.setPhase("CONFIRMED");
        when(operationNodeMapper.selectList(any())).thenReturn(List.of(opNode));
        Node node1 = new Node();
        node1.setId(1L);
        node1.setName("Test-Node-1");
        when(nodeMapper.selectBatchIds(any())).thenReturn(List.of(node1));

        // Owner allowed
        R ownerOk = deploymentService.getOperationStatus("op-fwd-5-1", 2, 1);
        assertEquals(0, ownerOk.getCode());
        JSONObject statusData = (JSONObject) ownerOk.getData();
        assertEquals("nftables", statusData.getString("desiredEngine"));
        assertEquals("nftables", statusData.getString("effectiveEngine"));
        @SuppressWarnings("unchecked")
        List<EngineOperationNode> statusNodes = (List<EngineOperationNode>) statusData.get("nodes");
        assertEquals("Test-Node-1", statusNodes.get(0).getNodeName());

        // Other user rejected with 403
        R forbidden = deploymentService.getOperationStatus("op-fwd-5-1", 99, 1);
        assertEquals(403, forbidden.getCode());

        // Stale expectedRevision rejected on retry
        R stale = deploymentService.retryOperation("op-fwd-5-1", 999L, 2, 1);
        assertNotEquals(0, stale.getCode());
        assertTrue(stale.getMsg().contains("STALE_REVISION"));
    }

    @Test
    void deployBindingsPopulateUserTunnelIdAndChainBindingId() {
        UserTunnel ut = new UserTunnel();
        ut.setId(42);
        ut.setUserId(2);
        ut.setTunnelId(10);
        when(userTunnelMapper.selectOne(any())).thenReturn(ut);

        Forward fwd = new Forward();
        fwd.setId(5L);
        fwd.setUserId(2);
        fwd.setInPort(10000);
        fwd.setRemoteAddr("1.1.1.1:443");
        Tunnel tun = new Tunnel();
        tun.setId(10L);
        tun.setFlow(1);
        tun.setTrafficRatio(BigDecimal.ONE);
        Node inNode = new Node();
        inNode.setId(1L);
        inNode.setServerIp("10.0.0.1");

        when(forwardMapper.update(isNull(),any())).thenReturn(1);
        deploymentService.deployOrdinaryForward(fwd, tun, inNode, "deploy");
        verify(bindingMapper).insert(argThat(b -> b != null
                && "forward".equals(b.getOwnerKind())
                && Long.valueOf(42L).equals(b.getUserTunnelId())));

        ForwardChain chain = new ForwardChain();
        chain.setId(77L);
        chain.setUserId(2L);
        chain.setInPort(20000);
        Map<String, Object> entryItem = new LinkedHashMap<>();
        entryItem.put("transport", "tcp");
        var plan = Map.of(1L, List.of(new ChainPlanCompiler.ChainRule("entry", entryItem)));

        deploymentService.deployForwardChain(chain, inNode, Collections.emptyList(), plan, Collections.emptyMap(), "deploy");
        verify(bindingMapper).insert(argThat(b -> b != null
                && "chain".equals(b.getOwnerKind())
                && Long.valueOf(77L).equals(b.getOwnerId())));
        assertEquals("ch-77-entry-tcp-g" + entryItem.get("generation"), entryItem.get("resourceId"));
        assertNotNull(entryItem.get("bindingId"));
        assertNotNull(entryItem.get("meterEpoch"));
    }

    @Test
    void longSuffixUsesSameStableKeyForDeploymentAndSwitches() {
        String suffix = "1234567890_".repeat(12);
        var rule = new ChainPlanCompiler.ChainRule(suffix, new java.util.HashMap<>(Map.of("transport", "tcp")));
        var id = ChainPlanCompiler.resourceId(Long.MAX_VALUE, Long.MAX_VALUE, suffix, "tcp");
        assertTrue(id.length() <= 128);
        assertEquals(id, rule.stamp(Long.MAX_VALUE, Long.MAX_VALUE).get("resourceId"));
        assertNotEquals(id, ChainPlanCompiler.resourceId(Long.MAX_VALUE, Long.MAX_VALUE, suffix, "udp"));
        assertEquals("ch-7-entry-tcp-g5", ChainPlanCompiler.resourceId(7, 5, "entry", "tcp"));
    }

    @Test
    void sharedExitPreservesPeersAndTargetPortsAndUsesFinalRevision() {
        ForwardChain chain = new ForwardChain();
        chain.setId(71L);
        chain.setInNodeId(1L);
        chain.setInPort(19000);
        chain.setStrategy("latency");
        Map<Long, Node> nodes = new HashMap<>();
        for (long n = 1; n <= 4; n++) {
            Node node = new Node();
            node.setId(n);
            node.setServerIp("192.0.2." + n);
            node.setPortSta(21000);
            node.setPortEnd(21002);
            nodes.put(n, node);
        }
        var layout = ChainPlanCompiler.layout(chain, List.of(List.of(2L, 4L), List.of(3L, 4L)), nodes,
                new HashMap<>(), 4, 2);
        assertEquals(2, layout.paths().size());
        assertEquals(3, layout.endpoints().size());
        assertEquals(Set.of("192.0.2.2", "192.0.2.3"), layout.peers().get("4"));
        assertEquals(List.of(4L, 2L, 3L, 1L), EngineDeploymentService.downstreamFirst(
                1L, nodes.keySet(), new ArrayList<>(layout.endpoints().values())));
        var targets = ChainPlanCompiler.parseAndValidateTargets("198.51.100.1:80,198.51.100.2:81", 4);
        var bindings = new java.util.HashMap<Long, ChainPlanCompiler.ChainBinding>();
        nodes.forEach((id, node) -> bindings.put(id,
                new ChainPlanCompiler.ChainBinding("10.0.0." + id, "10.0.0." + id)));
        var rules = new ChainPlanCompiler.ChainRules(71, 4, "latency", targets, false, null, bindings);
        var relay = layout.endpoints().get("2_4");
        var exit = layout.downstream(relay);
        var items = rules.endpoint(nodes.get(2L), relay, layout.peers().get("2_4"), exit, "192.0.2.4");
        assertEquals(4, items.size());
        var entryItems = rules.entry(nodes.get(1L), 19000, "entry", "192.0.2.2", 21000);
        for (var rule : entryItems) {
            assertEquals(Map.of("ip", "10.0.0.1", "port", 19000), rule.item().get("listen"));
            assertEquals("10.0.0.1", rule.item().get("snat"));
            assertEquals(Map.of("ip", "192.0.2.2", "port", 21000), rule.item().get("next"));
        }
        for (var rule : items) {
            assertEquals("10.0.0.2", ((Map<?, ?>) rule.item().get("listen")).get("ip"));
            assertEquals("10.0.0.2", rule.item().get("snat"));
            assertEquals(List.of("192.0.2.1"), rule.item().get("allowedPeers"));
        }
        assertEquals(21001, items.get(0).item().get("probePort"));
        assertEquals(0, items.get(1).item().get("probePort"));
        assertEquals(Map.of("ip", "192.0.2.4", "port", 21002), items.get(1).item().get("next"));
        var exits = rules.endpoint(nodes.get(4L), exit, layout.peers().get("4"), null, null);
        for (var rule : exits) {
            assertEquals("10.0.0.4", rule.item().get("snat"));
            assertEquals(List.of("192.0.2.2", "192.0.2.3"), rule.item().get("allowedPeers"));
        }
        assertEquals(List.of(targets.get(1)), exits.get(3).item().get("targets"));

        bindings.replaceAll((id, binding) -> new ChainPlanCompiler.ChainBinding(binding.listenIp(), "10.0.0.22"));
        var pinned = new ChainPlanCompiler.ChainRules(71, 4, "latency", targets, false, null, bindings);
        assertEquals(entryItems, pinned.entry(nodes.get(1L), 19000, "entry", "192.0.2.2", 21000));
        assertEquals(items, pinned.endpoint(nodes.get(2L), relay, layout.peers().get("2_4"), exit, "192.0.2.4"));
        assertEquals("ch-71-2_4_t2-udp-g9", items.get(3).stamp(71, 9).get("resourceId"));
        var selected = pinned.endpoint(nodes.get(4L), exit, layout.peers().get("4"), null, null);
        assertEquals(4, selected.size());
        for (int i = 0; i < selected.size(); i++) {
            var expected = new java.util.HashMap<>(exits.get(i).item());
            expected.put("snat", "10.0.0.22");
            assertEquals(expected, selected.get(i).item());
        }
    }

    @Test
    void recoveryRejectsStaleBindingsButWaitsForMissingHeartbeats() {
        var result = new EngineEligibilityService.PreflightResult();
        var detail = new EngineEligibilityService.NodeCheckDetail();
        detail.setNodeId(7L);
        detail.setListenIp("10.0.0.7");
        detail.setSnatIp("10.0.0.7");
        result.getAffectedNodes().add(detail);
        var item = JSONObject.of("listen", JSONObject.of("ip", "10.0.0.7"), "snat", "10.0.0.7");
        var plan = JSONObject.of("7", com.alibaba.fastjson2.JSONArray.of(item));
        result.setEligible(true);
        assertFalse(result.conflictsWithBindings(plan));
        detail.setSnatIp("10.0.0.22");
        assertTrue(result.conflictsWithBindings(plan));
        item.put("role", "exit");
        item.put("snat", "10.0.0.22");
        assertFalse(result.conflictsWithBindings(plan));
        item.getJSONObject("listen").put("ip", "192.0.2.7");
        assertTrue(result.conflictsWithBindings(plan));
        result.reject("NODE_NOT_READY", "offline");
        assertFalse(result.conflictsWithBindings(plan));
        result.reject("CHAIN_ADDRESS_CONFLICT", "pin no longer present");
        assertTrue(result.conflictsWithBindings(plan));
    }

    @Test
    void changingAnExitPinChecksAllLastHopCandidatesButNotRelays() {
        var chain = new ForwardChain();
        chain.setInNodeId(1L);
        chain.setHopsJson("[{\"nodeIds\":[2,3]},{\"nodeIds\":[4,5]}]");
        for (long id = 1; id <= 5; id++) {
            assertTrue(EngineDeploymentService.containsNode(chain, id, false));
            assertEquals(id >= 4, EngineDeploymentService.containsNode(chain, id, true));
        }
        assertFalse(EngineDeploymentService.containsNode(chain, 6, false));
    }

    @Test
    void exitSourceMustStayOnTheNicAndOnlyAppliesToTheLastHop() {
        Node node = new Node();
        node.setServerIp("192.0.2.1");
        var addresses = List.of("192.0.2.1", "192.0.2.2", "2001:db8::1", "2001:db8::2");
        var original = new ChainPlanCompiler.ChainBinding("192.0.2.1", "192.0.2.1");
        assertEquals(original, ChainPlanCompiler.chainBinding(node, 4, addresses, true));
        node.setNftExitIp("192.0.2.2");
        assertEquals(original, ChainPlanCompiler.chainBinding(node, 4, addresses, false));
        assertEquals("192.0.2.2", ChainPlanCompiler.chainBinding(node, 4, addresses, true).snatIp());
        for (String invalid : List.of("192.0.2.3", "2001:db8::1", "0.0.0.0", "127.0.0.1", "bad.host", "169.254.1.1")) {
            node.setNftExitIp(invalid);
            assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.chainBinding(node, 4, addresses, true));
            assertEquals(original, ChainPlanCompiler.chainBinding(node, 4, addresses, false));
        }
        node.setServerIp("2001:db8::1");
        node.setNftExitIp("2001:db8:0:0:0:0:0:2");
        assertEquals(node.getNftExitIp(), ChainPlanCompiler.chainBinding(node, 6, addresses, true).snatIp());
    }

    @Test
    void resolvesOnlyUnambiguousLocalChainAddresses() {
        Node node = new Node();
        node.setServerIp("192.0.2.1");
        assertEquals("10.4.0.2", ChainPlanCompiler.chainLocalIp(node, 4,
                List.of("10.4.0.2", "10.4.0.2", "169.254.0.1", "::1", "2001:db8::1")));
        assertEquals("192.0.2.1", ChainPlanCompiler.chainLocalIp(node, 4, List.of("10.4.0.2", "192.0.2.1")));
        assertEquals("100.64.0.1", ChainPlanCompiler.chainLocalIp(node, 4, List.of("100.64.0.1")));
        for (var invalid : List.of(List.of("10.4.0.2", "172.17.0.1"), List.of("192.0.2.99"),
                List.of("::1", "0.0.0.0", "127.0.0.1", "224.0.0.1", "not.an.ip"), List.of("2001:db8::1")))
            assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.chainLocalIp(node, 4, invalid));
        node.setNftLocalIp("10.4.0.2");
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.chainLocalIp(node, 4, List.of("10.4.0.3")));
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.chainLocalIp(node, 4, List.of("10.4.0.2","192.0.2.1")));
        node.setNftLocalIp(null);
        node.setServerIp("10.4.0.2");
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.chainLocalIp(node, 4, List.of("10.4.0.3")));
        node.setServerIp("2001:db8::1");
        assertEquals("2001:db8:0:0:0:0:0:1", ChainPlanCompiler.chainLocalIp(node, 6, List.of("2001:db8:0::1")));
    }

    @Test
    void multiTargetPreflightCountsIndependentPortsAndReusesOneOccupancySnapshot() {
        ForwardChainDto dto = new ForwardChainDto();
        dto.setProtocol("udp");
        dto.setStrategy("latency");
        dto.setRemoteAddr("192.0.2.10:5001,192.0.2.10:5002,192.0.2.10:5003,192.0.2.10:5004");
        dto.setInNodeId(1L);
        var hops = new ArrayList<ForwardChainDto.Hop>();
        for (long n = 2; n <= 6; n += 2) {
            var hop = new ForwardChainDto.Hop();
            hop.setNodeIds(List.of(n, n + 1));
            hops.add(hop);
        }
        dto.setHops(hops);
        var result = eligibilityService.preflightChain(dto, 5L);
        assertEquals(57, result.getPortCost());
        assertEquals(14, result.getProbeCost());
        verify(portUsageService, times(1)).collectUsedPorts(null, 5L);
        verify(nodeMapper).selectBatchIds(argThat(ids -> ids.size() == 7 && ids.contains(7L)));
        verify(nodeMapper, never()).selectById(any());
        dto.setStrategy("round");
        var round = eligibilityService.preflightChain(dto, 5L);
        assertEquals(15, round.getPortCost());
        assertEquals(14, round.getProbeCost());
    }

    @Test
    void independentTargetPortsAreReservedAndOnlyConfirmedPathsCanSelectThem() {
        var svc = spy(deploymentService);
        var entry = new Node();
        entry.setId(7L);
        entry.setServerIp("192.0.2.7");
        var chain = new ForwardChain();
        chain.setId(1L);
        chain.setInNodeId(7L);
        chain.setConfirmedRev(3L);
        chain.setPolicyEpoch(4L);
        var ep = JSONObject.of("nodeId", 8L, "suffixKey", "8", "port", 20001,
                "targetPorts", List.of(20001, 20003), "stunPort", 20002);
        var path = JSONObject.of("hops", List.of(JSONObject.of("nodeId", 8L, "host", "192.0.2.8",
                "suffixKey", "8", "port", 20001)));
        var targets = List.of("192.0.2.10:443","192.0.2.11:443");
        chain.setEndpointPortsJson(compiler.buildFormat3Snapshot(1L,"op",3L,4L,entry,10000,List.of(ep)).toJSONString());
        assertEquals(Set.of(20001, 20002, 20003), compiler.collectPortsByNode(chain.getEndpointPortsJson(), 0).get(8L));
        doReturn(null).when(svc).updateChainEntryNextHop(any(),any(),anyString(),anyInt());
        svc.selectChainPair(chain, entry, path, targets, targets.get(1));
        verify(svc).updateChainEntryNextHop(chain,entry,"192.0.2.8",20003);
        assertNotEquals(0,svc.selectChainPair(chain,entry,path,targets,"192.0.2.10:444").getCode());
        chain.setPolicyEpoch(5L);
        assertNotEquals(0,svc.selectChainPair(chain,entry,path,targets,targets.get(0)).getCode());
        chain.setEndpointPortsJson(compiler.buildFormat3Snapshot(1L,"op",3L,5L,entry,10000,
                List.of(JSONObject.of("nodeId",8L,"suffixKey","8","port",20001))).toJSONString());
        assertNotEquals(0,svc.selectChainPair(chain,entry,path,targets,targets.get(0)).getCode());
        verify(svc,times(1)).updateChainEntryNextHop(any(),any(),anyString(),anyInt());
    }

    @Test
    void nftChainPlannerAndIngressSwitchPreserveResources() {
        ForwardChain chain = new ForwardChain();
        chain.setId(88L);
        chain.setInNodeId(1L);
        chain.setInPort(10000);
        chain.setProtocol("udp");
        chain.setProbeMode("tcp");
        chain.setChainEngine("nftables");
        chain.setEffectiveEngine("nftables");
        chain.setStrategy("fifo");
        chain.setTargetHost("1.1.1.1");
        chain.setTargetPort(53);
        chain.setRemoteAddr("1.1.1.1:53");
        chain.setSelectedPathIndex(0);
        chain.setHopsJson("[{\"nodeIds\":[2]}]");
        chain.setPathsJson("[{\"name\":\"fcroute_88_0\",\"hops\":[{\"nodeId\":2,\"nodeName\":\"Node2\",\"host\":\"10.0.0.2\",\"port\":10000,\"stunPort\":10001,\"endpointName\":\"fcx_88_hash\",\"suffixKey\":\"2\"}]}]");
        chain.setEndpointPortsJson("{\"format\":3,\"engine\":\"nftables\",\"endpoints\":[{\"suffixKey\":\"2\",\"nodeId\":2,\"name\":\"fcx_88_hash\",\"udpServiceName\":\"fcx_88_hash_udp\",\"port\":10000,\"stunPort\":10001,\"suffixNodeIds\":[2]}]}");

        var planner = new com.admin.service.segment.ChainProbePlanner(chain, "入口");
        assertFalse(planner.invalid);
        assertEquals(1, planner.paths.size());
        String linkId = planner.paths.get(0).links().get(0);
        assertEquals(10001, planner.edges.get(linkId).endpoint().port());
        assertEquals("tcp", planner.edges.get(linkId).transport());

        // Also test updateChainEntryNextHop preserves resourceId & bindingId
        EngineResourceMapper resMapper = mock(EngineResourceMapper.class);
        ReflectionTestUtils.setField(deploymentService, "resourceMapper", resMapper);
        EngineResource tcpEntry = new EngineResource();
        tcpEntry.setResourceId("ch-88-entry-tcp-g1");
        tcpEntry.setOwnerKind("chain");
        tcpEntry.setOwnerId(88L);
        tcpEntry.setNodeId(1L);
        tcpEntry.setRole("entry");
        tcpEntry.setProtocol("tcp");
        tcpEntry.setFamily(4);
        tcpEntry.setListenIp("10.0.0.1");
        tcpEntry.setPort(10000);
        tcpEntry.setBindingId("ub-chain-88-1");
        tcpEntry.setMeterEpoch(1000L);
        tcpEntry.setGeneration(1L);
        when(resMapper.selectList(any())).thenReturn(List.of(tcpEntry));

        Node entryNode = new Node();
        entryNode.setId(1L);
        entryNode.setServerIp("10.0.0.1");
        var resp = deploymentService.updateChainEntryNextHop(chain, entryNode, "10.0.0.3", 10002);
        assertNotNull(resp);
    }
}
