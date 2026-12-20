package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.entity.EngineResource;
import com.admin.entity.ForwardChain;
import com.admin.service.nft.EngineDeploymentService.OwnerAuditResult;
import com.admin.service.nft.EngineDeploymentService.OwnerAuditRow;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.admin.service.nft.ChainLeaseRecoveryService.*;
import static org.junit.jupiter.api.Assertions.*;

class ChainLeaseRecoveryTest {
    private static EngineResource expected(String proto, boolean entry) {
        EngineResource r = new EngineResource();
        r.setResourceId(proto);
        r.setNodeId(8L);
        r.setRole(entry ? "entry" : "relay");
        r.setProtocol(proto);
        r.setGeneration(4L);
        r.setPolicyEpoch(7L);
        r.setMeterEpoch(99L); // Non-billable downstream DB timestamps are not node meter epochs.
        if (entry) r.setBindingId("bill");
        return r;
    }

    private static OwnerAuditRow row(String proto, String reason, boolean entry, int pending) {
        boolean stopped = reason != null;
        return new OwnerAuditRow(proto, proto, 4, entry ? 99 : 0, entry ? "bill" : null,
                stopped ? "paused" : "active", stopped, !stopped, reason, 7, false,
                pending, 0, false, 3 + pending, 3, pending == 0, false);
    }

    private static State assess(boolean entry, boolean afterFence, OwnerAuditRow... rows) {
        int count = 0;
        for (var r : rows) count += r.pendingUsageCount();
        var audit = new OwnerAuditResult(true,"i",7,count,0,false,count > 0,false,List.of(rows),null);
        return evaluate(8,7,"i",Map.of("tcp",expected("tcp",entry),"udp",expected("udp",entry)),audit,afterFence);
    }

    @Test void automaticRecoveriesShareOnlyTheNodesTheyNeedAndRequeueWhileBusy() throws Exception {
        var served = new CountDownLatch(1);
        var queue = new EngineLeaseRecoveryService() {
            @Override R recoverOne(long node, long forward) {
                if (node == 13 && forward == 21) served.countDown();
                return R.ok();
            }
        };
        try {
            assertTrue(queue.withIdleNodes(Set.of(13L), () -> {
                queue.enqueue(13, 21);
                assertEquals(1L, served.getCount());
                assertFalse(queue.withIdleNodes(new LinkedHashSet<>(List.of(2L, 13L)), () -> fail("overlap")));
                assertTrue(queue.withIdleNodes(Set.of(2L), () -> {}));
            }));
            assertTrue(served.await(3, TimeUnit.SECONDS), "the queued forward must run after release");
            assertThrows(IllegalStateException.class, () -> queue.withIdleNodes(Set.of(5L), () -> {
                throw new IllegalStateException("simulated failure");
            }));
            assertTrue(queue.withIdleNodes(Set.of(5L), () -> {}));
        } finally {
            queue.stop();
        }
    }

    @Test void onlyTheSelectedSuffixAndEntryCanTriggerRecovery() {
        ForwardChain c = new ForwardChain();
        c.setStatus(1);
        c.setUserId(1L);
        c.setInNodeId(13L);
        c.setDesiredRev(2L);
        c.setConfirmedRev(2L);
        c.setPolicyEpoch(4L);
        c.setEffectiveEngine("nftables");
        c.setChainEngine("nftables");
        c.setPathsJson("""
                [{"hops":[{"nodeId":2},{"nodeId":4}]},{"hops":[{"nodeId":3},{"nodeId":5}]}]
                """);
        c.setSelectedPathIndex(1);
        assertTrue(enabled(c));
        assertEquals(Set.of(13L,3L,5L), selectedNodes(c));
        c.setStatus(0);
        assertFalse(enabled(c));
        c.setStatus(1);
        c.setChainEngine("gost");
        assertFalse(enabled(c));
        c.setSelectedPathIndex(10);
        assertTrue(selectedNodes(c).isEmpty());
    }

    @Test void completeSameGenerationPairsMustAgreeOnKernelState() {
        var t = row("tcp", "RESTART_UNVERIFIED",true,0);
        var u = row("udp", "LEASE_EXPIRED",true,0);
        assertEquals(State.STOPPED, assess(true,false,t,u));
        assertEquals(State.UNKNOWN, assess(true,false,t));
        assertEquals(State.UNKNOWN, assess(true,false,t,t));
        assertEquals(State.UNKNOWN, assess(true,false,t,row("udp",null,true,0)));
        assertEquals(State.UNKNOWN, assess(true,false,t,row("udp","LEASE_EXPIRED",true,1)));
        for (String reason : EngineLeaseRecoveryService.FORBIDDEN_PAUSE_REASONS)
            assertEquals(State.UNKNOWN, assess(true,false,t,row("udp",reason,true,0)), reason);
        assertEquals(State.STOPPED, assess(false,false,row("tcp","LEASE_EXPIRED",false,0),
                row("udp","LEASE_EXPIRED",false,0)));
        assertEquals(State.UNKNOWN, assess(false,false,t,u));
    }

    @Test void liveTailCanOnlyProceedToFenceAndCannotPassSettlement() {
        var t = row("tcp",null,true,1);
        var u = row("udp",null,true,2);
        assertEquals(State.LIVE, assess(true,false,t,u));
        assertEquals(State.UNKNOWN, assess(true,true,t,u));
        var a = row("tcp","EXPLICIT_FENCE",true,0);
        var b = row("udp","EXPLICIT_FENCE",true,0);
        assertEquals(State.UNKNOWN, assess(true,false,a,b));
        assertEquals(State.UNKNOWN, assess(true,true,a,row("udp","EXPLICIT_FENCE",true,1)));
        assertEquals(State.STOPPED, assess(true,true,a,b));
    }

    @Test void counterGapsPendingIntentsAndStaleReceiptsNeverPass() {
        var rows = Map.of("tcp",expected("tcp",true),"udp",expected("udp",true));
        var pair = List.of(row("tcp","LEASE_EXPIRED",true,0),row("udp","RESTART_UNVERIFIED",true,0));
        for (var audit : List.of(
                new OwnerAuditResult(false,"i",7,0,0,false,false,false,pair,"offline"),
                new OwnerAuditResult(true,"other",7,0,0,false,false,false,pair,null),
                new OwnerAuditResult(true,"i",8,0,0,false,false,false,pair,null),
                new OwnerAuditResult(true,"i",7,0,0,true,false,false,pair,null),
                new OwnerAuditResult(true,"i",7,0,0,false,false,true,pair,null),
                new OwnerAuditResult(true,"i",7,1,5001,false,true,false,pair,null)))
            assertEquals(State.UNKNOWN, evaluate(8,7,"i",rows,audit,false));
        rows.get("tcp").setGeneration(3L);
        assertEquals(State.UNKNOWN, evaluate(8,7,"i",rows,
                new OwnerAuditResult(true,"i",7,0,0,false,false,false,pair,null),false));
    }

    @Test void recoveryReusesTheConfirmedBusinessProbeAndIndependentTargetPorts() {
        var entry = new com.admin.entity.Node();
        entry.setId(13L);
        entry.setServerIp("192.0.2.13");
        var exit = new com.admin.entity.Node();
        exit.setId(5L);
        exit.setServerIp("192.0.2.5");
        exit.setPortSta(20000);
        exit.setPortEnd(20200);
        ForwardChain c = new ForwardChain();
        c.setId(1L);
        c.setInNodeId(13L);
        c.setInPort(443);
        c.setStrategy("latency");
        c.setEndpointPortsJson("""
                {"format":3,"endpoints":[{"suffixKey":"5","nodeId":5,"port":20022,
                  "stunPort":20113,"targetPorts":[20022,20118]}]}
                """);
        var paths = List.of(List.of(5L));
        var nodes = Map.of(13L,entry,5L,exit);
        var result = ChainPlanCompiler.layout(c, paths, nodes, new java.util.HashMap<>(), 4, 2, true);
        assertEquals(List.of(20022,20113,20118),result.reservedPorts().get(5L));
        assertEquals(20113,result.endpoints().get("5").getIntValue("stunPort"));
        Map<Long, Set<Integer>> inUse = new java.util.HashMap<>();
        inUse.put(5L,new java.util.HashSet<>(Set.of(20118)));
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.layout(c, paths, nodes, inUse, 4, 2, true));
    }
}
