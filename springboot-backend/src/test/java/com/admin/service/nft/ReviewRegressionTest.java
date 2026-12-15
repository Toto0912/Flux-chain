package com.admin.service.nft;

import com.admin.common.dto.GostDto;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ReviewRegressionTest {
    @Test void leaseStatusOnlyUsesTheConfirmedGenerationAndRequiresRealEvidence() {
        var mapper = org.mockito.Mockito.mock(com.admin.mapper.EngineResourceMapper.class);
        var service = new EngineDeploymentService();
        org.springframework.test.util.ReflectionTestUtils.setField(service, "resourceMapper", mapper);
        var rows = new java.util.ArrayList<com.admin.entity.EngineResource>();
        long now = System.currentTimeMillis();
        for (long[] values : new long[][]{{1,1,now+50000},{1,2,now-1},{2,1,now-1},
                {2,2,now+50000},{3,2,0},{4,1,now+50000}}) {
            var row = new com.admin.entity.EngineResource();
            row.setOwnerId(values[0]);
            row.setGeneration(values[1]);
            row.setLeaseUntil(values[2]);
            rows.add(row);
        }
        org.mockito.Mockito.when(mapper.selectList(org.mockito.Mockito.any())).thenReturn(rows);
        assertEquals(Map.of(1L,"EXPIRED",3L,"UNCONFIRMED",4L,"UNCONFIRMED",5L,"UNCONFIRMED"),
                service.leaseIssues("chain",Map.of(1L,2L,2L,2L,3L,2L,4L,2L,5L,2L)));
    }

    @Test void onlyFinalDeploymentCanTakeOverThisChainsProbePorts() {
        var mapper = org.mockito.Mockito.mock(com.admin.mapper.NodePortReservationMapper.class);
        var service = new NodePortReservationService();
        org.springframework.test.util.ReflectionTestUtils.setField(service,"reservationMapper",mapper);
        var pre = new com.admin.entity.NodePortReservation();
        pre.setOwnerKind("chain");
        pre.setOwnerId(14L);
        pre.setReservationId("pre-chain-14");
        pre.setPhase("PREPARING");
        org.mockito.Mockito.when(mapper.selectOne(org.mockito.Mockito.any())).thenReturn(pre);
        org.mockito.Mockito.when(mapper.update(org.mockito.Mockito.isNull(),org.mockito.Mockito.any())).thenReturn(1);
        Map<Long,java.util.Collection<Integer>> ports = Map.of(4L,List.of(21001));
        assertFalse(service.reservePorts("chain",15L,"op-chain-15-1",ports,"PREPARING"));
        assertFalse(service.reservePorts("chain",14L,"op-chain-15-1",ports,"PREPARING"));
        assertTrue(service.reservePorts("chain",14L,"op-chain-14-1",ports,"PREPARING"));
        pre.setPhase("UNCONFIRMED");
        assertFalse(service.reservePorts("chain",14L,"op-chain-14-2",ports,"PREPARING"));
    }

    @Test void retryOnlyTargetsTheCurrentRejectedVersion() {
        var op = new com.admin.entity.EngineOperation();
        op.setOwnerKind("forward");
        op.setRev(4L);
        op.setPolicyEpoch(7L);
        op.setPhase("FAILED");
        op.setFailureCategory("DEFINITE_NOT_APPLIED");
        var f = new com.admin.entity.Forward();
        f.setStatus(1);
        f.setDesiredRev(4L);
        f.setPolicyEpoch(7L);
        f.setForwardEngine("nftables");
        assertTrue(EngineDeploymentService.canRetryForward(op,f));
        f.setPolicyEpoch(8L);
        assertFalse(EngineDeploymentService.canRetryForward(op,f));
        f.setPolicyEpoch(7L);
        op.setFailureCategory("CLEANUP_PENDING");
        assertFalse(EngineDeploymentService.canRetryForward(op,f));
    }

    @Test void capabilityIsBoundToALiveSessionAndMonotonicRevision() {
        var registry = new NodeNftCapabilityRegistry();
        var raw = JSONObject.of("capabilityRevision",7,"state","READY","features",
                JSONObject.of("ipv4",true,"ipv4Forwarding",true));
        var snapshot = registry.updateFromNode(4,"a",raw);
        assertEquals(false, snapshot.toViewMap(System.currentTimeMillis()).get("ipv4Ready"));
        assertNull(registry.getFreshLive(4,null));
        assertNull(registry.getFreshLive(4,"b"));
        raw.put("capabilityRevision",6);
        assertSame(snapshot, registry.updateFromNode(4,"a",raw));
        assertSame(snapshot, registry.getFreshLive(4,"a"));
        assertNotSame(snapshot, registry.updateFromNode(4,"b",raw));
        registry.clearNode(4,"a");
        assertNotNull(registry.getFreshLive(4,"b"));
    }

    @Test void fractionalTrafficIsIndependentOfBatchBoundaries() {
        var ratio = new BigDecimal("0.5");
        var base = BigInteger.ONE.shiftLeft(63);
        for (long mode : List.of(1L, 2L)) {
            long a = EngineAccountingService.scaledDelta(base.add(BigInteger.ONE), base, ratio, mode);
            long b = EngineAccountingService.scaledDelta(base.add(BigInteger.TWO), base.add(BigInteger.ONE), ratio, mode);
            assertEquals(mode, a + b);
            assertEquals(a + b, EngineAccountingService.scaledDelta(base.add(BigInteger.TWO), base, ratio, mode));
        }
    }

    @Test void lifecycleEvidenceMustBelongToThisSessionOwnerAndRequest() {
        var req = JSONObject.of("action","retire","sessionId","s","nodeId",9,"operationId","op");
        req.put("owner",Map.of("kind","forward","id",7L));
        var result = new JSONObject(req);
        result.put("phase","RETIRED");
        result.put("revision",0);
        result.put("policyEpoch",0);
        assertTrue(EngineDeploymentService.matchesLifecycle(req,result,"s"));
        assertFalse(EngineDeploymentService.matchesLifecycle(req,result,"new-session"));
        for (String key : List.of("nodeId","sessionId","owner","operationId","phase","action","policyEpoch","revision")) {
            Object old = result.remove(key);
            assertFalse(EngineDeploymentService.matchesLifecycle(req,result,"s"),key);
            result.put(key,old);
        }
    }

    @Test void retireRequiresUnambiguousProofBeforeReleasingAnyRow() {
        var a = JSONObject.of("resourceId","a","present",false,"activeFlows",0);
        var b = JSONObject.of("resourceId","b","present",true,"activeFlows",1,"draining",true);
        var ids = List.of("a","b");
        var resp = new GostDto();
        resp.setCode(500);
        var d = JSONObject.of("success",false,"failureCode","CLEANUP_PENDING","errorCategory","CLEANUP_PENDING");
        resp.setData(d);
        d.put("resourceResults",JSONArray.of(a,b));
        assertEquals(List.of("a"),EngineDeploymentService.inspectRetireResponse(resp,ids).retiredIds);
        for (var rows : List.of(JSONArray.of(a,a),JSONArray.of(a),JSONArray.of(a,b,b))) {
            d.put("resourceResults",rows);
            assertTrue(EngineDeploymentService.inspectRetireResponse(resp,ids).retiredIds.isEmpty());
        }
        d.put("resourceResults",JSONArray.of(a,b));
        a.remove("activeFlows");
        assertTrue(EngineDeploymentService.inspectRetireResponse(resp,ids).retiredIds.isEmpty());
        a.put("activeFlows",0);
        d.put("failureCode","JOURNAL_FAILED");
        assertTrue(EngineDeploymentService.inspectRetireResponse(resp,ids).retiredIds.isEmpty());
    }

    @Test void pendingInspectionOnlyAllowsOriginalWholeCommand() {
        var req = JSONObject.of("sessionId","s","nodeId",3,"operationId","op");
        var first = JSONObject.of("resourceId","a","pendingIntent",true,"pendingCommand","op:3:activate:0",
                "pendingDigest","digest","present",true);
        first.put("generation",7);
        first.put("policyEpoch",8);
        var second = new JSONObject(first);
        second.put("resourceId","b");
        var receipt = new JSONObject(req);
        receipt.put("success", true);
        receipt.put("actualDigest","kernel");
        receipt.put("resourceResults", JSONArray.of(first,second));
        var ids = List.of("a","b");
        var check = EngineDeploymentService.checkInspection(req,receipt,ids,7L,8L);
        assertFalse(check.allPresent || check.prepared || check.nonePresent);
        assertTrue(check.mayReplay("activate","digest"));
        assertFalse(check.mayReplay("prepare","digest"));
        assertFalse(check.mayReplay("activate","changed"));
        for (String field : List.of("pendingDigest","pendingCommand","generation","policyEpoch","resourceId","pendingIntent")) {
            Object old = second.remove(field);
            assertNull(EngineDeploymentService.checkInspection(req,receipt,ids,7L,8L).replayAction, field);
            second.put(field,old);
        }
    }
}
