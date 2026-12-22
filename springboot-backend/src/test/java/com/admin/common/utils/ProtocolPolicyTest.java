package com.admin.common.utils;

import com.admin.common.dto.NodeUpdateDto;
import com.admin.common.dto.ForwardChainDto;
import com.admin.service.nft.EngineDeploymentService;
import com.admin.service.nft.ChainPlanCompiler;
import com.admin.entity.Node;
import com.admin.entity.Tunnel;
import com.admin.service.NodeService;
import com.admin.service.impl.NodeServiceImpl;
import com.admin.service.nft.EngineEligibilityService;
import com.admin.service.nft.NodeNftCapabilityRegistry;
import com.admin.service.nft.ProtocolState;
import com.alibaba.fastjson2.JSONObject;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.*;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolPolicyTest {
    private static final long ID = 100561;
    private final WebSocketServer handler = new WebSocketServer();
    private final WebSocketSession ws = mock(WebSocketSession.class);
    private final NodeNftCapabilityRegistry registry = new NodeNftCapabilityRegistry();
    private final EngineEligibilityService gate = new EngineEligibilityService();
    private final Map<String,Object> attrs = new HashMap<>();
    private final List<JSONObject> requests = new ArrayList<>();
    private final String secret = "isolated-protocol-fixture";
    private final AtomicInteger replies = new AtomicInteger();
    private int corruptReply;
    private boolean legacy;

    @BeforeEach void open() throws Exception {
        handler.nodeService = mock(NodeService.class);
        when(handler.nodeService.update(any(com.baomidou.mybatisplus.core.conditions.Wrapper.class))).thenReturn(true);
        attrs.putAll(Map.of("type", "1", "id", ID, "nodeSecret", secret, "protocolStateV1", true,
                "nftPlanV1", true, "http", "0", "tls", "0", "socks", "0"));
        when(ws.getAttributes()).thenReturn(attrs);
        when(ws.getId()).thenReturn("session-P");
        when(ws.isOpen()).thenReturn(true);
        handler.afterConnectionEstablished(ws);
        ReflectionTestUtils.setField(gate, "capabilityRegistry", registry);
        doAnswer(call -> {
            String payload = ((TextMessage) call.getArgument(0)).getPayload();
            String plain = AESCrypto.create(secret).decryptString(JSONObject.parseObject(payload).getString("data"));
            var request = JSONObject.parseObject(plain);
            assertEquals("SetProtocol", request.getString("type"));
            var flags = request.getJSONObject("data");
            requests.add(flags);
            int rev = replies.incrementAndGet();
            int mask = ProtocolState.mask(flags.getInteger("http"), flags.getInteger("tls"), flags.getInteger("socks"));
            var reply = JSONObject.of("type","SetProtocolResponse","requestId",request.getString("requestId"),
                    "success",true,"message","OK");
            if (!legacy) reply.put("data", observation(rev, rev == corruptReply ? 7 : mask));
            handler.handleTextMessage(ws, new TextMessage(reply.toJSONString()));
            return null;
        }).when(ws).sendMessage(any());
    }

    @AfterEach void close() throws Exception {
        handler.afterConnectionClosed(ws, CloseStatus.NORMAL);
    }

    private JSONObject observation(int rev, int mask) {
        return JSONObject.of("protocolState", JSONObject.of("revision", rev, "mask", mask,
                "status", "applied", "verifiedFamilies", List.of(4)));
    }

    private NodeNftCapabilityRegistry.CapabilitySnapshot report(int rev, boolean v4, boolean v6) {
        var cap = observation(rev, 2);
        var f = new JSONObject();
        for (String name : "nat namedCounter timedSet ctMark directionMatch fibLocal concatMap objRefMap vmap ipv4 ipv6 ipv4Forwarding ipv6Forwarding".split(" "))
            f.put(name, true);
        f.put("protocolBlockIPv4", v4);
        f.put("protocolBlockIPv6", v6);
        cap.putAll(Map.of("capabilityRevision", rev, "activeVerified", true, "features", f,
                "state", "READY", "bootId", "boot", "netns", "net", "instanceId", "instance"));
        return registry.updateFromNode(ID, ws.getId(), cap);
    }

    @Test void requiresOnlyUsedFamiliesAndRejectsExpiredOrStaleEvidence() {
        var node = new Node();
        node.setId(ID);
        node.setTls(1);
        for (boolean v4 : List.of(true,false)) for (boolean v6 : List.of(true,false)) {
            var live = report(10, v4, v6);
            assertEquals(v4, gate.protocolConflict(node,4) == null);
            assertEquals(v6, gate.protocolConflict(node,6) == null);
            assertEquals(v4 && v6, gate.checkNodeMutationConflicts(ID,2,List.of(4,6)) == null);
            assertNull(gate.checkNodeMutationConflicts(ID,0,List.of(4,6)));
            var tunnel = new Tunnel();
            tunnel.setTcpListenAddr("0.0.0.0");
            tunnel.setUdpListenAddr("0.0.0.0");
            assertEquals(v4,gate.tunnelReady(node,tunnel));
            assertSame(live,report(9,true,true));
            assertNull(registry.getFreshLive(ID,"other"));
            live.setReceivedAtMillis(System.currentTimeMillis()-91_000);
            assertNotNull(gate.protocolConflict(node,4));
            registry.clearNode(ID, ws.getId());
        }
        report(1,true,true);
        registry.recordProtocol(ID, ws.getId(), new ProtocolState(3,List.of(4),"applied",5));
        assertEquals(3, report(2,true,true).getProtocolState().mask());
        assertNotNull(gate.protocolConflict(node,4));
        registry.clearNode(ID, ws.getId());
        attrs.remove("protocolStateV1");
        assertNotNull(gate.protocolConflict(node,4));
        node.setTls(0);
        assertNull(gate.protocolConflict(node,4));
    }

    private String change(List<Integer> families, BooleanSupplier save) {
        var before = JSONObject.of("http",0,"tls",0,"socks",0);
        var after = JSONObject.of("http",1,"tls",0,"socks",0);
        return WebSocketServer.setProtocol(ID,ws.getId(),after,before,families,save).getMsg();
    }

    @Test void staleRelayBlocksSwitchEvenWhenEntryIsReady() throws Exception {
        var mapper = mock(com.admin.mapper.NodeMapper.class);
        ReflectionTestUtils.setField(gate, "nodeMapper", mapper);
        Node entry = new Node(), relay = new Node();
        entry.setId(ID);
        entry.setTls(1);
        relay.setId(ID + 1);
        relay.setName("relay-B");
        relay.setSocks(1);
        entry.setServerIp("192.0.2.1");
        relay.setServerIp("192.0.2.2");
        entry.setNftEnabled(true);
        relay.setNftEnabled(true);
        attrs.put("nftProbeV1", true);
        var snap = report(1, true, false);
        snap.setLocalAddresses(List.of("10.0.0.1"));
        doReturn(List.of(entry, relay)).when(mapper).selectBatchIds(anyCollection());
        var original = Map.of(ID, new ChainPlanCompiler.ChainBinding("10.0.0.1", "10.0.0.1"),
                ID+1, new ChainPlanCompiler.ChainBinding("10.0.0.2", "10.0.0.2"));
        var rules = new ChainPlanCompiler.ChainRules(1, 4, "fifo", List.of(), false, null, original);
        var stages = new JSONObject();
        for (Node node : List.of(entry, relay))
            stages.put(node.getId().toString(), rules.entry(node, 20000, "test", "192.0.2.3", 21000)
                    .stream().map(ChainPlanCompiler.ChainRule::item).toList());
        var plan = JSONObject.parseObject(stages.toJSONString());
        assertNull(gate.protocolConflict(entry, 4));
        assertTrue(gate.chainPlanConflict(plan, 4).contains("relay-B"));

        var peer = mock(WebSocketSession.class);
        var peerAttrs = new HashMap<>(attrs);
        peerAttrs.put("id", ID + 1);
        when(peer.getAttributes()).thenReturn(peerAttrs);
        when(peer.isOpen()).thenReturn(true);
        when(peer.getId()).thenReturn("session-relay");
        handler.afterConnectionEstablished(peer);
        try {
            relay.setSocks(0);
            relay.setTls(1);
            JSONObject raw = JSONObject.parseObject(snap.getRawJson());
            raw.put("localAddresses", List.of("10.0.0.2", "172.17.0.1"));
            registry.updateFromNode(ID+1, peer.getId(), raw);
            var dto = new ForwardChainDto();
            dto.setInNodeId(ID);
            dto.setProtocol("udp");
            dto.setStrategy("fifo");
            dto.setRemoteAddr("198.51.100.2:443");
            var hop = new ForwardChainDto.Hop();
            hop.setNodeIds(List.of(ID+1));
            dto.setHops(List.of(hop));
            var ambiguous = gate.preflightChain(dto, null);
            assertFalse(ambiguous.isEligible());
            assertTrue(ambiguous.getErrorCodes().contains("CHAIN_ADDRESS_CONFLICT"));
            relay.setNftLocalIp("10.0.0.2");
            var preflight = gate.preflightChain(dto, null);
            assertTrue(preflight.isEligible(), preflight.getReasons().toString());
            assertEquals(List.of("10.0.0.1", "10.0.0.2"), preflight.getAffectedNodes().stream()
                    .map(EngineEligibilityService.NodeCheckDetail::getListenIp).toList());
            assertEquals(original, gate.chainBindings(List.of(entry, relay), 4, List.of(ID+1)));
            assertNull(gate.chainPlanConflict(plan, 4));
            relay.setNftExitIp("10.0.0.9");
            assertTrue(gate.preflightChain(dto, null).getErrorCodes().contains("CHAIN_ADDRESS_CONFLICT"));
            relay.setNftExitIp("172.17.0.1");
            var pinned = gate.preflightChain(dto, null);
            assertTrue(pinned.isEligible());
            assertEquals("172.17.0.1", pinned.getAffectedNodes().get(1).getSnatIp());
            for (var row : plan.getJSONArray(relay.getId().toString()).toJavaList(JSONObject.class)) {
                row.put("role", "exit");
                row.put("snat", "172.17.0.1");
            }
            assertNull(gate.chainPlanConflict(plan, 4));
            relay.setNftExitIp(null);
            assertNotNull(gate.chainPlanConflict(plan, 4));
            relay.setNftExitIp("172.17.0.1");
            plan.getJSONArray(entry.getId().toString()).getJSONObject(1).put("snat", entry.getServerIp());
            assertNotNull(gate.chainPlanConflict(plan, 4));
            snap.setReceivedAtMillis(System.currentTimeMillis() - 91_000);
            assertThrows(IllegalArgumentException.class, () -> gate.chainBindings(List.of(entry), 4, List.of()));
        } finally {
            handler.afterConnectionClosed(peer, CloseStatus.NORMAL);
        }
    }

    @Test void checksBothRollbackPathsAndRejectsInvalidCompensation() {
        assertTrue(change(List.of(4), () -> false).contains("已恢复"));
        assertTrue(change(List.of(4), () -> { throw new IllegalStateException("test DB failure"); }).contains("已恢复"));
        corruptReply = 6;
        assertTrue(change(List.of(4), () -> false).contains("待核对"));
        assertTrue(WebSocketServer.protocolPending(ID));
        assertEquals(6,requests.size());
        assertTrue(change(List.of(4,6), () -> fail("IPv6 was not acknowledged")).contains("待核对"));
        assertEquals(7,requests.size());
        assertNotEquals(0,WebSocketServer.setProtocol(ID,"expired",null,null,List.of(),()->true).getCode());
        assertEquals(7,requests.size());
    }

    @Test void missingReplyAndStaleConnectionCannotSave() throws Exception {
        doThrow(new java.io.IOException("test lost reply")).when(ws).sendMessage(any());
        assertTrue(change(List.of(4), () -> fail("lost reply")).contains("待核对"));
        assertTrue(WebSocketServer.protocolPending(ID));
        assertNotEquals(0, WebSocketServer.setProtocol(ID, "different", null, null, List.of(),
                () -> fail("wrong session")).getCode());
    }

    @Test void requiresReceiptsExceptForLegacyGost() {
        legacy = true;
        assertTrue(change(List.of(), () -> fail("missing ACK data")).contains("待核对"));
        attrs.remove("protocolStateV1");
        assertEquals("OK", change(List.of(), () -> true));
        assertTrue(change(List.of(4), () -> fail("legacy NFT")).contains("待核对"));
    }

    @Test void localPinIsCheckedAndCanBeClearedWithoutChangingServerIp() {
        var svc = spy(new NodeServiceImpl());
        var node = new Node();
        node.setId(ID);
        node.setServerIp("192.0.2.1"); node.setIp(node.getServerIp());
        node.setPortSta(10000); node.setPortEnd(20000);
        var dto = new NodeUpdateDto();
        org.springframework.beans.BeanUtils.copyProperties(node, dto);
        var deploy = mock(EngineDeploymentService.class);
        ReflectionTestUtils.setField(svc, "engineDeploymentService", deploy);
        ReflectionTestUtils.setField(svc, "nftCapabilityRegistry", registry);
        doReturn(node).when(svc).getById(ID);
        var patches = new ArrayList<Node>();
        doAnswer(inv -> patches.add(inv.getArgument(0))).when(svc).updateById(any(Node.class));
        report(1, true, false).setLocalAddresses(List.of("10.0.0.2", "172.17.0.1"));
        dto.setNftLocalIp("10.0.0.3");
        assertNotEquals(0, svc.updateNode(dto).getCode());
        dto.setNftLocalIp("10.0.0.2");
        when(deploy.hasRunningNftChain(ID, false)).thenReturn(true, false);
        assertNotEquals(0, svc.updateNode(dto).getCode());
        assertTrue(patches.isEmpty());
        assertEquals(0, svc.updateNode(dto).getCode());
        assertEquals("10.0.0.2", patches.get(0).getNftLocalIp());
        assertEquals("192.0.2.1", patches.get(0).getServerIp());
        node.setNftLocalIp("10.0.0.2");
        dto.setNftLocalIp(null);
        assertEquals(0, svc.updateNode(dto).getCode());
        assertNull(patches.get(1).getNftLocalIp());
        dto.setNftLocalIp("");
        assertEquals(0, svc.updateNode(dto).getCode());
        assertEquals("", patches.get(2).getNftLocalIp());

        dto.setNftLocalIp(null);
        dto.setNftExitIp("10.0.0.3");
        assertNotEquals(0, svc.updateNode(dto).getCode());
        dto.setNftExitIp("172.17.0.1");
        when(deploy.hasRunningNftChain(ID, true)).thenReturn(true, false);
        assertNotEquals(0, svc.updateNode(dto).getCode());
        assertEquals(3, patches.size());
        assertEquals(0, svc.updateNode(dto).getCode());
        assertEquals("172.17.0.1", patches.get(3).getNftExitIp());
        assertNull(patches.get(3).getNftLocalIp());
        node.setNftExitIp("172.17.0.1");
        dto.setNftExitIp(null);
        assertEquals(0, svc.updateNode(dto).getCode());
        assertNull(patches.get(4).getNftExitIp());
        dto.setNftExitIp("");
        assertEquals(0, svc.updateNode(dto).getCode());
        assertEquals("", patches.get(5).getNftExitIp());
    }

    @Test void mergesPartialEditAndLeavesPolicyEpochUnchanged() {
        var svc = spy(new NodeServiceImpl());
        var node = new Node();
        node.setId(ID);
        node.setServerIp("192.0.2.1"); node.setIp(node.getServerIp());
        node.setPortSta(10000); node.setPortEnd(20000);
        node.setHttp(1); node.setTls(1); node.setSocks(0);
        node.setNftEnabled(true); node.setNftPolicyEpoch(72L);
        var dto = new NodeUpdateDto();
        org.springframework.beans.BeanUtils.copyProperties(node,dto);
        dto.setTls(null); dto.setSocks(null); dto.setHttp(0);
        var serviceGate = spy(gate);
        doReturn(List.of(4)).when(serviceGate).managedTcpFamilies(ID);
        ReflectionTestUtils.setField(svc,"engineEligibilityService",serviceGate);
        ReflectionTestUtils.setField(svc,"nftCapabilityRegistry",registry);
        doReturn(node).when(svc).getById(ID);
        doAnswer(inv -> {
            Node patch = inv.getArgument(0);
            assertNull(patch.getNftPolicyEpoch());
            assertNull(patch.getNftAdminState());
            return true;
        }).when(svc).updateById(any(Node.class));
        report(1,false,true);
        assertNotEquals(0, svc.updateNode(dto).getCode());
        assertTrue(requests.isEmpty());
        report(2,true,true);
        assertEquals(0,svc.updateNode(dto).getCode());
        assertEquals(JSONObject.of("http",0,"tls",1,"socks",0),requests.get(0));
        node.setHttp(0);
        assertEquals(0,svc.updateNode(dto).getCode());
        assertEquals(1,requests.size());
        attrs.put("protocolPending",true);
        assertEquals(0,svc.updateNode(dto).getCode());
        assertEquals(2,requests.size());
    }
}
