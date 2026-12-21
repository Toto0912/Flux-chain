package com.admin.service.nft;

import com.admin.common.annotation.SerializeNodePorts;
import com.admin.common.aop.NodePortAllocationAspect;
import com.admin.common.lang.R;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DomainDeploymentTest {
    static class NodeChecks extends DomainDeployment {
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger calls = new AtomicInteger();
        volatile boolean late;
        NodeChecks() { super(null,null,new NftDomainRuntime(null),granted()); }
        private static LeaseEligibility granted() {
            var db = mock(org.springframework.jdbc.core.JdbcTemplate.class);
            when(db.query(anyString(), org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Long>>any(),
                    anyInt(), anyLong())).thenReturn(List.of(Long.MAX_VALUE));
            return new LeaseEligibility(db);
        }
        @Override boolean online(Recipient r) { return true; }
        @Override JSONObject send(long id, JSONObject request, long deadline) {
            calls.incrementAndGet();
            entered.countDown();
            try {
                if (!release.await(6,TimeUnit.SECONDS)) return null;
            } catch (InterruptedException e) { Thread.currentThread().interrupt();return null; }
            var ack = JSONObject.of("nodeId",id,"attemptId",request.getString("attemptId"),
                    "sessionId","session","success",true);
            ack.put("guardSeq", ((NftDomainRuntime.Guard)request.get("loopGuard")).guardSeq());
            ack.put("resolutionRef","checked-"+id);
            ack.put("remainingMs",late ? 1000 : 30000);
            ack.put("instanceId","node-"+id);
            return ack;
        }
    }

    static class Submission {
        final DomainDeployment checks;
        int version=1;
        boolean usesDomains=true;
        final AtomicInteger commits=new AtomicInteger();
        Submission(DomainDeployment checks) {this.checks=checks;}
        @SerializeNodePorts public synchronized R submit() {
            List<Map<String,Object>> items = List.of(Map.of("family",4));
            var plan = new DomainDeployment.Snapshot("chain",1,1,1,0,new DomainDeployment.Version(version,1),
                    List.of("listener"),List.of(),List.of(new DomainDeployment.Recipient(1,"甲","session","ws",1L,items),
                    new DomainDeployment.Recipient(2,"乙","session","ws",1L,items)),4000);
            R check=usesDomains ? checks.require(plan) : DomainDeployment.withoutDomainCheck();
            if (check!=null) return check;
            for (long id=1;id<=2;id++) {
                JSONObject req=new JSONObject();
                DomainDeployment.attach(req,id,"session","chain",1,version,1);
                assertEquals("checked-"+id,req.getString("resolutionRef"));
            }
            commits.incrementAndGet();
            return R.ok();
        }
        @SerializeNodePorts public synchronized R unrelated(boolean mutate) { if (mutate) version++; return R.ok(); }
        @SerializeNodePorts public synchronized R switchToGost() { usesDomains=false; return R.ok(); }
        public int count() {return commits.get();}
    }

    @Configuration @EnableAspectJAutoProxy(proxyTargetClass=true)
    static class TestContext {
        @Bean NodePortAllocationAspect aspect() {return new NodePortAllocationAspect();}
        @Bean NodeChecks gate() {return new NodeChecks();}
        @Bean Submission submission(NodeChecks gate) {return new Submission(gate);}
    }

    @Test void budgetIncludesLongHealthTimeout() {
        assertEquals(4000,DomainDeployment.budgetMs(null));
        assertEquals(4000,DomainDeployment.budgetMs(Map.of("timeoutSeconds",1)));
        assertEquals(7000,DomainDeployment.budgetMs(Map.of("timeoutSeconds",5)));
        assertEquals(8000,DomainDeployment.budgetMs(Map.of("timeoutMs",7000)));
    }

    @Test void changingToGostDuringRemoteLookupCannotBypassRevalidation() throws Exception {
        assertNull(DomainDeployment.withoutDomainCheck());
        try (var app=new AnnotationConfigApplicationContext(TestContext.class)) {
            var service=app.getBean(Submission.class);
            var gate=app.getBean(NodeChecks.class);
            var caller=CompletableFuture.supplyAsync(service::submit);
            try {
                assertTrue(gate.entered.await(2,TimeUnit.SECONDS));
                assertEquals(0,service.switchToGost().getCode());
            } finally {gate.release.countDown();}
            assertEquals(409,caller.get(2,TimeUnit.SECONDS).getCode());
            assertEquals(0,service.count());
        }
    }

    @Test void bothExitsRunBeforeReenteringTheActualPortAndMonitorAspect() throws Exception {
        for (int scenario=0;scenario<3;scenario++) {
            try (var app=new AnnotationConfigApplicationContext(TestContext.class)) {
                var service=app.getBean(Submission.class);
                var gate=app.getBean(NodeChecks.class);
                gate.late=scenario==2;
                var caller=CompletableFuture.supplyAsync(service::submit);
                boolean mutate=scenario==1;
                try {
                    assertTrue(gate.entered.await(2,TimeUnit.SECONDS));
                    assertEquals(0,CompletableFuture.supplyAsync(()->service.unrelated(mutate)).get(1,TimeUnit.SECONDS).getCode());
                } finally {gate.release.countDown();}
                assertEquals(scenario==0?0:409,caller.get(2,TimeUnit.SECONDS).getCode());
                assertEquals(scenario==0?1:0,service.count());
                assertEquals(2,gate.calls.get());
            }
        }
    }
    @Test
    void statusRequiresBothProtocolsAndMasksUnconfirmedOrPrivateData() {
        var labels=List.of("Game.test.:443");
        var rows=new com.alibaba.fastjson2.JSONArray();
        for (String proto: List.of("tcp","udp")) {
            var row=JSONObject.of("targetId","T1","transport",proto,"family",4,"host","game.test","port",443);
            row.putAll(Map.of("ip","10.9.8.7","member",true,"guarded",true,"reason","internal detail",
                    "instanceId","internal","ticket","secret","successAt",1234,"addressVersion",9));
            rows.add(row);
        }
        var data=JSONObject.of("targets",rows);
        var owner=NftTargetStatus.approvedRows(data,labels,4,false);
        assertEquals(2,owner.size());
        for (var row:owner) {
            assertEquals(labels.get(0),row.getString("target"));
            assertEquals(1234,row.getIntValue("successAt"));
            for (var sensitive:List.of("ip","member","instanceId","ticket","reason"))
                assertFalse(row.containsKey(sensitive));
        }
        rows.getJSONObject(0).put("reason","PUBLISH_FAILED");
        assertEquals("PUBLISH_FAILED",NftTargetStatus.approvedRows(data,labels,4,false).get(0).getString("reason"));
        rows.getJSONObject(0).put("guarded", false);
        var admin=NftTargetStatus.approvedRows(data,labels,4,true);
        assertTrue(admin.get(0).getBooleanValue("pending"));
        assertFalse(admin.get(0).containsKey("ip"));
        assertEquals("10.9.8.7",admin.get(1).getString("ip"));
        assertFalse(admin.get(1).containsKey("ticket"));
        assertTrue(NftTargetStatus.approvedRows(data,labels,6,true).isEmpty());
        assertTrue(NftTargetStatus.approvedRows(data,List.of("game.test:444"),4,true).isEmpty());
        rows.getJSONObject(0).put("transport","udp");
        assertTrue(NftTargetStatus.approvedRows(data,labels,4,true).isEmpty());
        rows.remove(1);
        assertTrue(NftTargetStatus.approvedRows(data,labels,4,true).isEmpty());
    }

    @Test
    void onlyAnExplicitPrePublicationJournalRejectionCanReleaseTheCandidate() {
        var rejection=new JSONObject(Map.of("leaseVersion",2,"failureCode","JOURNAL_FAILED","action","activate",
                "success",false,"errorCategory","DEFINITE_NOT_APPLIED","retryable",false));
        assertTrue(EngineDeploymentService.journalRejectedBeforeApply(rejection));
        for (String key: List.of("leaseVersion","success","failureCode","action","errorCategory","retryable")) {
            var missing=new JSONObject(rejection);
            missing.remove(key);
            assertFalse(EngineDeploymentService.journalRejectedBeforeApply(missing));
        }
        for (var key:List.of("resourceResults","actualDigest","errorCategory","action","retryable")) {
            var uncertain=new JSONObject(rejection);
            uncertain.put(key,"UNCONFIRMED");
            assertFalse(EngineDeploymentService.journalRejectedBeforeApply(uncertain));
        }
    }
}
