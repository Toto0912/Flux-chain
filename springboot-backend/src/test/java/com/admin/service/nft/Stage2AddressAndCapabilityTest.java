package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.common.dto.ForwardDto;
import com.admin.entity.*;
import com.admin.mapper.EngineOperationMapper;
import com.admin.mapper.NodeMapper;
import com.admin.mapper.TunnelMapper;
import com.admin.mapper.UserTunnelMapper;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class Stage2AddressAndCapabilityTest {

    @Test
    void compileUsesPerProtocolListenAddrsAndUnmapsV4Mapped() {
        ChainPlanCompiler compiler = new ChainPlanCompiler();
        Forward fwd = new Forward();
        fwd.setId(11L);
        fwd.setUserId(2);
        fwd.setInPort(25001);
        fwd.setRemoteAddr("[::ffff:198.51.100.1]:443");
        fwd.setStrategy("fifo");
        fwd.setStatus(1);

        Tunnel tunnel = new Tunnel();
        tunnel.setId(3L);
        tunnel.setType(1);
        tunnel.setTcpListenAddr("198.51.100.10");
        tunnel.setUdpListenAddr("198.51.100.11");

        Node node = new Node();
        node.setId(7L);

        List<Map<String, Object>> items = compiler.compileOrdinaryForwardItems(fwd, compiler.prepareForward(fwd, tunnel), null, 1L, 1L, "b1", 30);
        assertEquals(2, items.size());

        Map<String, Object> tcp = items.get(0);
        Map<String, Object> udp = items.get(1);
        assertEquals("tcp", tcp.get("transport"));
        assertEquals("198.51.100.10", ((Map<?, ?>) tcp.get("listen")).get("ip"));
        assertEquals("udp", udp.get("transport"));
        assertEquals("198.51.100.11", ((Map<?, ?>) udp.get("listen")).get("ip"));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> targets = (List<Map<String, Object>>) tcp.get("targets");
        assertEquals("198.51.100.1", targets.get(0).get("ip"));
    }

    @Test
    void invalidTargetsAndCrossFamilyRejectedWithoutBindingOrReservation() {
        ChainPlanCompiler compiler = new ChainPlanCompiler();
        EngineAccountingService acct = mock(EngineAccountingService.class);
        NodePortReservationService resSvc = mock(NodePortReservationService.class);
        EngineOperationMapper opMapper = mock(EngineOperationMapper.class);

        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "compiler", compiler);
        ReflectionTestUtils.setField(dep, "accountingService", acct);
        ReflectionTestUtils.setField(dep, "reservationService", resSvc);
        ReflectionTestUtils.setField(dep, "operationMapper", opMapper);

        Node node = new Node();
        node.setId(7L);

        List<String[]> badCases = List.of(
                new String[]{"2001:db8::1", "198.51.100.2:443"},       // v6 listen vs v4 target
                new String[]{"0.0.0.0", "[2001:db8::2]:443"},          // v4 wildcard vs v6 target
                new String[]{"::", "198.51.100.2:443"},                // v6 wildcard vs v4 target
                new String[]{"0.0.0.0", "198.51.100.2:443, [2001:db8::2]:443"}, // mixed v4/v6
                new String[]{"0.0.0.0", "198.51.100.2:0"},             // port 0
                new String[]{"0.0.0.0", "198.51.100.2:70000"},         // port > 65535
                new String[]{"0.0.0.0", "198.51.100.2:abc"},           // non-numeric port
                new String[]{"0.0.0.0", "127.0.0.1:443"},              // loopback target
                new String[]{"0.0.0.0", "255.255.255.255:443"},        // broadcast target
                new String[]{"0.0.0.0", ""}                            // empty target
        );

        for (String[] bc : badCases) {
            Forward fwd = new Forward();
            fwd.setId(21L);
            fwd.setUserId(2);
            fwd.setInPort(25002);
            fwd.setRemoteAddr(bc[1]);
            fwd.setStrategy("fifo");
            fwd.setStatus(1);

            Tunnel tunnel = new Tunnel();
            tunnel.setId(3L);
            tunnel.setType(1);
            tunnel.setTcpListenAddr(bc[0]);
            tunnel.setUdpListenAddr(bc[0]);

            R r = dep.deployOrdinaryForward(fwd, tunnel, node, "create");
            assertNotEquals(0, r.getCode(), "Expected failure for listen=" + bc[0] + " remote=" + bc[1]);
        }

        verifyNoInteractions(acct, resSvc, opMapper);
    }

    @Test
    void preflightRejectsCrossFamilyListenAndForbiddenTargets() {
        TunnelMapper tunnelMapper = mock(TunnelMapper.class);
        NodeMapper nodeMapper = mock(NodeMapper.class);
        UserTunnelMapper utMapper = mock(UserTunnelMapper.class);
        NodeNftCapabilityRegistry capReg = new NodeNftCapabilityRegistry();

        Tunnel tunnel = new Tunnel();
        tunnel.setId(5L);
        tunnel.setStatus(1);
        tunnel.setType(1);
        tunnel.setInNodeId(1L);
        tunnel.setTcpListenAddr("::");
        tunnel.setUdpListenAddr("0.0.0.0");
        when(tunnelMapper.selectById(5)).thenReturn(tunnel);

        Node node = new Node();
        node.setId(1L);
        node.setName("n1");
        node.setNftEnabled(true);
        node.setNftAdminState("ACTIVE");
        when(nodeMapper.selectById(1L)).thenReturn(node);

        EngineEligibilityService svc = new EngineEligibilityService();
        ReflectionTestUtils.setField(svc, "tunnelMapper", tunnelMapper);
        ReflectionTestUtils.setField(svc, "nodeMapper", nodeMapper);
        ReflectionTestUtils.setField(svc, "userTunnelMapper", utMapper);
        ReflectionTestUtils.setField(svc, "capabilityRegistry", capReg);

        ForwardDto dto = new ForwardDto();
        dto.setTunnelId(5);
        dto.setRemoteAddr("198.51.100.10:443");
        dto.setStrategy("fifo");

        EngineEligibilityService.PreflightResult r = svc.preflightForward(dto, 1, 0, null);
        assertFalse(r.isEligible());
        assertTrue(r.getErrorCodes().contains("FAMILY_MISMATCH"));

        dto.setRemoteAddr("255.255.255.255:443");
        EngineEligibilityService.PreflightResult r2 = svc.preflightForward(dto, 1, 0, null);
        assertFalse(r2.isEligible());
        assertTrue(r2.getErrorCodes().contains("POLICY_CONFLICT"));

        tunnel.setTcpListenAddr("0.0.0.0");
        dto.setRemoteAddr("a.test:443,b.test:443");
        var health = new com.admin.common.dto.ForwardTargetHealthConfig();
        health.setEnabled(true);
        health.setUdpMode("echo");
        dto.setTargetHealth(health);
        health.setUdpTargets(java.util.Map.of("a.test:443","[2001:db8::1]:19302"));
        var mismatch = svc.preflightForward(dto, 1, 0, null);
        assertTrue(mismatch.getErrorCodes().contains("FAMILY_MISMATCH"));
        assertTrue(mismatch.getAffectedNodes().isEmpty());
        health.setUdpTargets(java.util.Map.of("a.test:443","[::ffff:192.0.2.3]:19302","b.test:443","game.test:19302"));
        var compatible = svc.preflightForward(dto, 1, 0, null);
        assertFalse(compatible.getErrorCodes().contains("FAMILY_MISMATCH"));
        assertEquals(1, compatible.getAffectedNodes().size());
    }

    @Test
    void capabilityRegistryRequiresActiveVerifiedAndStage2Features() {
        NodeNftCapabilityRegistry reg = new NodeNftCapabilityRegistry();
        com.alibaba.fastjson2.JSONObject raw = com.alibaba.fastjson2.JSON.parseObject("""
            {
              "state": "READY",
              "activeVerified": false,
              "features": {
                "ipv4": true, "ipv6": true, "nat": true, "directionMatch": true,
                "namedCounter": true, "timedSet": true, "ctMark": true,
                "fibLocal": true, "concatMap": true, "objRefMap": true, "vmap": true,
                "ipv4Forwarding": true, "ipv6Forwarding": true
              }
            }
            """);
        NodeNftCapabilityRegistry.CapabilitySnapshot snap = reg.updateFromNode(1L, "s1", raw);
        assertFalse(snap.supportsFamily(4, "fifo"), "read-only activeVerified=false must never be ready");

        raw.put("activeVerified", true);
        raw.getJSONObject("features").put("objRefMap", false);
        snap = reg.updateFromNode(1L, "s1", raw);
        assertFalse(snap.supportsFamily(4, "fifo"), "missing objRefMap must fail");

        raw.getJSONObject("features").put("objRefMap", true);
        snap = reg.updateFromNode(1L, "s1", raw);
        assertTrue(snap.supportsFamily(4, "fifo"));
        assertTrue(snap.supportsFamily(6, "fifo"));
    }
}
