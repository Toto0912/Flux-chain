package com.admin.common.utils;

import com.admin.common.dto.NodeUpdateDto;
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

    @Test void staleRelayBlocksSwitchEvenWhenEntryIsReady() {
        var mapper = mock(com.admin.mapper.NodeMapper.class);
        ReflectionTestUtils.setField(gate, "nodeMapper", mapper);
        Node entry = new Node(), relay = new Node();
        entry.setId(ID);
        entry.setTls(1);
        relay.setId(ID + 1);
        relay.setName("relay-B");
        relay.setSocks(1);
        report(1, true, false);
        doReturn(List.of(entry, relay)).when(mapper).selectBatchIds(anyCollection());
        Set<String> ids = Set.of(String.valueOf(ID), String.valueOf(ID + 1));
        assertNull(gate.protocolConflict(entry, 4));
        assertTrue(gate.chainProtocolConflict(ids, 4).contains("relay-B"));
        relay.setSocks(0);
        assertNull(gate.chainProtocolConflict(ids, 4));
        verify(mapper, times(2)).selectBatchIds(anyCollection());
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
