package com.admin.service.nft;

import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.ForwardDto;
import com.admin.common.dto.ForwardUpdateDto;
import com.admin.common.dto.GostDto;
import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.NodeService;
import com.admin.service.impl.ForwardChainServiceImpl;
import com.admin.service.impl.ForwardServiceImpl;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.WebSocketSession;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class Stage1ContainmentTest {

    @Test
    void recoveryRequiresVerifiedEffectiveMappings() {
        JSONObject req = JSONObject.of("sessionId", "live", "nodeId", 3, "operationId", "op");
        JSONObject row = new JSONObject(Map.of("resourceId", "r", "present", true, "state", "active",
                "fenced", false, "generation", 2, "policyEpoch", 4, "leaseRemaining", 30));
        JSONObject ack = new JSONObject(req);
        ack.put("success", true);
        ack.put("actualDigest", "kernel");
        ack.put("resourceResults", List.of(row));
        var ids = List.of("r");
        assertFalse(EngineDeploymentService.checkInspection(req, ack, ids, 2L, 4L).allPresent);
        row.put("verified", true);
        assertTrue(EngineDeploymentService.checkInspection(req, ack, ids, 2L, 4L).allPresent);
        row.remove("leaseRemaining");
        row.put("state", "prepared");
        row.put("fenced", true);
        assertTrue(EngineDeploymentService.checkInspection(req, ack, ids, 2L, 4L).prepared);
        row.put("verified", false);
        assertFalse(EngineDeploymentService.checkInspection(req, ack, ids, 2L, 4L).prepared);
    }

    @SuppressWarnings("unchecked")
    private Map<Long, WebSocketSession> nodeSessions() {
        return (Map<Long, WebSocketSession>) ReflectionTestUtils.getField(WebSocketServer.class, "nodeSessions");
    }

    @AfterEach
    void clearSessions() {
        nodeSessions().clear();
    }

    @Test
    void consecutiveForwardUpdatesPreserveFieldsAndAdvanceRevision() {
        Node node = new Node();
        node.setId(3L);
        node.setServerIp("192.0.2.3");

        ForwardServiceImpl svc = new ForwardServiceImpl();
        NodeService ns = mock(NodeService.class);
        ReflectionTestUtils.setField(svc, "nodeService", ns);
        when(ns.getNodeById(3L)).thenReturn(node);

        Tunnel tunnel = new Tunnel();
        tunnel.setId(10L);
        tunnel.setType(1);
        tunnel.setInNodeId(3L);

        Forward old = new Forward();
        old.setUserId(7);
        old.setId(5L);
        old.setTunnelId(10);
        old.setInPort(10001);
        old.setDesiredRev(1L);
        old.setConfirmedRev(1L);
        old.setPolicyEpoch(1L);
        old.setStatus(1);
        old.setForwardEngine("nftables");
        old.setEffectiveEngine("nftables");

        ForwardUpdateDto dto = new ForwardUpdateDto();
        dto.setId(5L);
        dto.setTunnelId(10);
        dto.setRemoteAddr("198.51.100.72:443");
        dto.setStrategy("fifo");
        dto.setForwardEngine("nftables");

        Forward edit1 = ReflectionTestUtils.invokeMethod(svc, "updateForwardEntity", dto, old, tunnel);
        assertNotNull(edit1);
        assertEquals("nftables", edit1.getEffectiveEngine());
        assertEquals(1L, edit1.getDesiredRev());
        assertEquals(1L, edit1.getConfirmedRev());
        assertEquals(1L, edit1.getPolicyEpoch());

        EngineOperationMapper ops = mock(EngineOperationMapper.class);
        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "compiler", new ChainPlanCompiler());
        ReflectionTestUtils.setField(dep, "operationMapper", ops);

        List<String> opIds = new ArrayList<>();
        doAnswer(inv -> {
            EngineOperation o = inv.getArgument(0);
            opIds.add(o.getOpId());
            if (opIds.size() == 1) {
                throw new IllegalStateException("stop-1");
            }
            throw new IllegalStateException("stop-2");
        }).when(ops).insert(any(EngineOperation.class));

        assertThrows(IllegalStateException.class, () -> dep.deployOrdinaryForward(edit1, tunnel, node, "update"));
        assertEquals("op-fwd-5-2", opIds.get(0));

        // Second edit after rev=2 must produce op-fwd-5-3
        edit1.setConfirmedRev(2L);
        assertThrows(IllegalStateException.class, () -> dep.deployOrdinaryForward(edit1, tunnel, node, "update"));
        assertEquals("op-fwd-5-3", opIds.get(1));
    }

    @Test
    void timeoutAndDisconnectAreClassifiedAsApplyUnconfirmedAndPreserved() {
        EngineOperationMapper ops = mock(EngineOperationMapper.class);
        EngineOperationNodeMapper opNodes = mock(EngineOperationNodeMapper.class);
        EngineResourceMapper resMapper = mock(EngineResourceMapper.class);
        ForwardMapper fwdMapper = mock(ForwardMapper.class);
        NodePortReservationService resSvc = mock(NodePortReservationService.class);
        when(resSvc.reservePorts(anyString(), anyLong(), anyString(), anyMap(), anyString())).thenReturn(true);

        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "compiler", new ChainPlanCompiler());
        ReflectionTestUtils.setField(dep, "operationMapper", ops);
        ReflectionTestUtils.setField(dep, "operationNodeMapper", opNodes);
        ReflectionTestUtils.setField(dep, "resourceMapper", resMapper);
        ReflectionTestUtils.setField(dep, "forwardMapper", fwdMapper);
        ReflectionTestUtils.setField(dep, "reservationService", resSvc);

        Forward f = new Forward();
        f.setId(9L);
        f.setInPort(20009);
        f.setRemoteAddr("198.51.100.9:443");
        f.setDesiredRev(0L);
        f.setConfirmedRev(0L);
        f.setPolicyEpoch(0L);
        f.setStatus(1);
        Tunnel t = new Tunnel();
        t.setId(1L);
        t.setType(1);
        t.setInNodeId(99L);
        Node n = new Node();
        n.setId(99L);
        n.setServerIp("192.0.2.99");

        // Node 99 offline -> DEFINITE_NOT_APPLIED, releases only this op's reservationId
        R offlineRes = dep.deployOrdinaryForward(f, t, n, "create");
        assertNotEquals(0, offlineRes.getCode());
        assertNotEquals(202, offlineRes.getCode());
        verify(resSvc).releaseByReservationId("op-fwd-9-1");

        // Now test classifyOutcome on Chinese timeout & IN_FLIGHT_DISCONNECT
        GostDto timeoutDto = new GostDto();
        timeoutDto.setMsg("等待响应超时");
        timeoutDto.setTransportStatus("TIMEOUT");
        timeoutDto.setUnconfirmed(true);
        Object outTimeout = ReflectionTestUtils.invokeMethod(dep, "classifyOutcome", timeoutDto, List.of("fwd-9-tcp-g1"), true);
        assertEquals("UNCONFIRMED", ReflectionTestUtils.getField(outTimeout, "status").toString());

        GostDto disconnectDto = new GostDto();
        disconnectDto.setMsg("发送消息失败");
        disconnectDto.setTransportStatus("IN_FLIGHT_DISCONNECT");
        disconnectDto.setUnconfirmed(true);
        Object outDisc = ReflectionTestUtils.invokeMethod(dep, "classifyOutcome", disconnectDto, List.of("fwd-9-tcp-g1"), true);
        assertEquals("UNCONFIRMED", ReflectionTestUtils.getField(outDisc, "status").toString());
    }

    @Test
    void unconfirmedRollbackIsRejectedAndOnlyReconciliationIsExposed() {
        EngineOperationMapper ops = mock(EngineOperationMapper.class);
        EngineOperationNodeMapper opNodes = mock(EngineOperationNodeMapper.class);
        ForwardMapper fwdMapper = mock(ForwardMapper.class);

        EngineOperation op = new EngineOperation();
        op.setOpId("op-chain-1-1");
        op.setOwnerKind("chain");
        op.setOwnerId(1L);
        op.setRev(1L);
        op.setExpectedRev(0L);
        op.setPhase(EngineDeploymentService.PHASE_APPLY_UNCONFIRMED);
        op.setFailureCategory(EngineDeploymentService.CAT_UNCONFIRMED);
        when(ops.selectById("op-chain-1-1")).thenReturn(op);

        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "operationMapper", ops);
        ReflectionTestUtils.setField(dep, "operationNodeMapper", opNodes);
        ReflectionTestUtils.setField(dep, "forwardMapper", fwdMapper);

        R rb = dep.rollbackOperation("op-chain-1-1", 1L, 1, 0);
        assertEquals(409, rb.getCode());
        verify(ops, never()).update(any(), any());
        verify(fwdMapper, never()).update(any(), any());

        R status = dep.getOperationStatus("op-chain-1-1", 1, 0);
        assertEquals(0, status.getCode());
        JSONObject data = (JSONObject) status.getData();
        @SuppressWarnings("unchecked")
        List<String> actions = (List<String>) data.get("availableActions");
        assertTrue(actions.contains("retry"));
        assertFalse(actions.contains("rollback"));
    }

    @Test
    void rollbackRequiresCurrentOwnerVersionAndConfirmedService() {
        EngineOperationMapper ops = mock(EngineOperationMapper.class);
        ForwardMapper mapper = mock(ForwardMapper.class);
        ForwardServiceImpl service = mock(ForwardServiceImpl.class);
        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "operationMapper", ops);
        ReflectionTestUtils.setField(dep, "forwardMapper", mapper);
        ReflectionTestUtils.setField(dep, "ordinaryServices", service);
        Forward f = new Forward();
        f.setId(5L);
        f.setDesiredRev(2L);
        f.setEffectiveEngine("nftables");
        EngineOperation op = new EngineOperation();
        op.setOpId("a");
        op.setOwnerKind("forward");
        op.setOwnerId(5L);
        op.setRev(2L);
        op.setPhase(EngineDeploymentService.PHASE_CONFIRMED);
        when(ops.selectById("a")).thenReturn(op);
        when(mapper.selectById(5L)).thenReturn(f);
        when(service.restoreGost(5L, 2L)).thenReturn(R.err(202, "waiting"), R.ok());
        assertNotEquals(0, dep.rollbackOperation("a", 1L, 1, 0).getCode());
        assertEquals(202, dep.rollbackOperation("a", 2L, 1, 0).getCode());
        verify(ops, never()).update(any(), any());
        assertEquals(0, dep.rollbackOperation("a", 2L, 1, 0).getCode());
        verify(ops).update(any(), any());
    }

    @Test
    void successfulReceiptMustMatchCommandSessionAndEachGeneration() {
        JSONObject request = JSONObject.of("operationId","deploy","commandId","cmd","action","activate",
                "stepId","0","nodeId",2L);
        request.putAll(Map.of("sessionId","node-session","requestDigest","sha","revision",5L,"policyEpoch",3L));
        JSONObject receipt = JSONObject.parseObject(request.toJSONString());
        receipt.put("phase","ACTIVE");
        receipt.put("success",true);
        String kernel="sha256:"+"a".repeat(64);
        receipt.putAll(Map.of("instanceId","inst","bootId","boot","netns","net","kernelDigest",kernel));
        receipt.put("actualDigest","sha256:"+ChainPlanCompiler.sha256Hex(
                "sha|inst|boot|net|"+kernel+"|rid:7:5:3:true:true:false:false"));
        JSONObject row=JSONObject.of("generation",5,"policyEpoch",3);
        row.putAll(Map.of("resourceId","rid","token",7,"verified",true,"present",true,"fenced",false,"draining",false));
        receipt.put("resourceResults",List.of(row));
        assertTrue(EngineDeploymentService.matchesPlanReceipt(request,receipt));
        for (String key : request.keySet()) {
            Object saved = receipt.put(key,"wrong");
            assertFalse(EngineDeploymentService.matchesPlanReceipt(request,receipt),key);
            receipt.put(key,saved);
        }
        row.put("verified",false);
        assertFalse(EngineDeploymentService.matchesPlanReceipt(request,receipt));
        row.put("verified",true);
        receipt.put("actualDigest","sha256:"+"b".repeat(64));
        assertFalse(EngineDeploymentService.matchesPlanReceipt(request,receipt));
        receipt.put("actualDigest","sha256:"+ChainPlanCompiler.sha256Hex(
                "sha|inst|boot|net|"+kernel+"|rid:7:5:3:true:true:false:false"));
        row.put("generation",4);
        assertFalse(EngineDeploymentService.matchesPlanReceipt(request,receipt));
        row.put("generation",5);
        receipt.remove("actualDigest");
        assertFalse(EngineDeploymentService.matchesPlanReceipt(request,receipt));
    }

    @Test
    void partialOrDuplicateReadbackCannotConfirmActivation() {
        EngineDeploymentService dep = new EngineDeploymentService();
        GostDto ack = new GostDto();
        ack.setCode(0);
        JSONObject result = JSONObject.of("resourceId","a","present",true,"fenced",false,"leaseRemaining",30);
        for (List<JSONObject> rows : List.of(List.<JSONObject>of(), List.of(result), List.of(result,result))) {
            ack.setData(JSONObject.of("success",true,"resourceResults",rows));
            Object outcome = ReflectionTestUtils.invokeMethod(dep, "classifyOutcome", ack, List.of("a","b"), true);
            assertEquals("UNCONFIRMED", ReflectionTestUtils.getField(outcome, "status").toString());
        }
    }

    @Test
    void retireForwardChainOfflinePreservesResourcesAndReturns202() {
        EngineResourceMapper resMapper = mock(EngineResourceMapper.class);
        NodePortReservationService resSvc = mock(NodePortReservationService.class);
        EngineResource r = new EngineResource();
        r.setResourceId("ch-12-4-udp-g1");
        r.setNodeId(444L); // offline
        r.setRole("exit");
        when(resMapper.selectList(any())).thenReturn(List.of(r));

        EngineDeploymentService dep = new EngineDeploymentService();
        ReflectionTestUtils.setField(dep, "resourceMapper", resMapper);
        ReflectionTestUtils.setField(dep, "reservationService", resSvc);

        R out = dep.retireForwardChain(12L, true);
        assertEquals(202, out.getCode());
        verify(resMapper, never()).delete(any());
        verify(resSvc, never()).releaseByOwner(anyString(), anyLong());
    }

    @Test
    void portReservationConflictRejectsMixedOwnerRequest() {
        NodePortReservationMapper mapper = mock(NodePortReservationMapper.class);
        NodePortReservation existing = new NodePortReservation();
        existing.setNodeId(2L);
        existing.setPort(10002);
        existing.setOwnerKind("forward");
        existing.setOwnerId(99L);

        when(mapper.selectOne(any())).thenReturn(null).thenReturn(existing);

        NodePortReservationService svc = new NodePortReservationService();
        ReflectionTestUtils.setField(svc, "reservationMapper", mapper);

        Map<Long, Collection<Integer>> req = new LinkedHashMap<>();
        req.put(1L, List.of(10001));
        req.put(2L, List.of(10002));
        boolean ok = svc.reservePorts("chain", 1L, "op-chain-1-1", req, "PREPARING");
        assertFalse(ok);
    }

    @Test
    void pausedPlanMarksBothTransportsInactive() {
        ChainPlanCompiler compiler = new ChainPlanCompiler();
        Forward f = new Forward();
        f.setId(1L);
        f.setInPort(10000);
        f.setRemoteAddr("1.1.1.1:53");
        f.setStatus(0);
        Tunnel t = new Tunnel();
        t.setInIp("192.0.2.1");
        Node n = new Node();
        n.setId(1L);
        n.setServerIp("192.0.2.1");
        List<Map<String, Object>> items = compiler.compileOrdinaryForwardItems(f, compiler.prepareForward(f, t), null, 1L, 1L, "b1", 30);
        assertEquals(2, items.size());
        assertTrue(items.stream().allMatch(item -> Boolean.TRUE.equals(item.get("paused"))));
        assertEquals(Set.of("tcp","udp"),items.stream().map(item -> item.get("transport")).collect(java.util.stream.Collectors.toSet()));
    }
}
