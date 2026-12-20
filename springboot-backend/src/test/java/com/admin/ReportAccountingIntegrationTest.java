package com.admin;

import com.admin.common.utils.JwtUtil;
import com.admin.controller.FlowController;
import com.admin.entity.User;
import com.admin.service.UserService;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import com.admin.common.utils.AESCrypto;
import com.admin.common.utils.WebSocketServer;
import com.admin.service.QuotaPauseService;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.junit.jupiter.api.AfterEach;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import javax.annotation.Resource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext // Do not keep a second scheduler running against the same panel database.
@Transactional
@EnabledIfEnvironmentVariable(named="FLUXCHAIN_INTEGRATION_TESTS",matches="true")
class ReportAccountingIntegrationTest {
    @Resource JdbcTemplate db;
    @Resource FlowController flow;
    @Resource MockMvc mvc;
    @Resource UserService users;

    @Resource(name="myHandler") WebSocketServer sockets;
    @Resource QuotaPauseService pauses;
    final List<WebSocketSession> peers = new ArrayList<>();

    private String inspectTarget;
    private java.util.function.BiConsumer<JSONObject,Runnable> deliverReply = (command,reply) -> reply.run();
    private java.util.function.Consumer<JSONObject> onCommand = command -> {};
    private java.util.function.Predicate<JSONObject> rejectCommand=command->false;
    @Resource com.admin.service.UserTunnelService grants;

    WebSocketSession peer(long id, List<JSONObject> commands) throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        String secret = "test-node-" + id;
        AESCrypto crypto = AESCrypto.create(secret);
        Map<String,Object> attrs = new HashMap<>(Map.of("id",id,"type","1","nodeSecret",secret,"encryptedCommands",true));
        when(session.getAttributes()).thenReturn(attrs);
        when(session.getId()).thenReturn(java.util.UUID.randomUUID().toString());
        when(session.isOpen()).thenReturn(true);
        doAnswer(call -> {
            JSONObject envelope = JSONObject.parseObject(((TextMessage)call.getArgument(0)).getPayload());
            assertTrue(envelope.getBooleanValue("encrypted"));
            JSONObject command = JSONObject.parseObject(crypto.decryptString(envelope.getString("data")));
            commands.add(command);
            onCommand.accept(command);
            if (command.containsKey("requestId")) {
                JSONObject reply = new JSONObject();
                boolean accepted=!rejectCommand.test(command);
                reply.put("success",accepted);
                reply.put("message",accepted?"OK":"legacy: one service missing");
                if("ConfirmPause".equals(command.getString("type"))){
                    var receipts=new JSONObject();
                    command.getJSONObject("data").getJSONArray("services").forEach(name->receipts.put(name.toString(),"absent"));
                    reply.put("data",receipts);
                }
            if(java.util.Set.of("NftRetirePlan","NftFenceService").contains(command.getString("type"))){
                var d = command.getJSONObject("data"); boolean fence="fence".equals(d.getString("action"));
                d.put("phase",fence?"FENCED":"RETIRED");d.put("success",true);
                d.put("revision",d.getLongValue("revision"));d.put("policyEpoch",d.getLongValue("policyEpoch"));
                d.put("resourceResults",d.getJSONArray("resourceIds").stream().map(rid->Map.of("resourceId",rid,"activeFlows",0,"present",fence,"fenced",fence)).toList());
                reply.put("data",d);
            }
                if ("NftInspectPlan".equals(command.getString("type"))) {
                    var d = command.getJSONObject("data");
                    d.putAll(Map.of("instanceId","lab","bootId","boot","netns","ns","phase","INSPECTED",
                            "success",true,"complete",true,"actualDigest","sha256:"+"1".repeat(64)));
                    d.put("resourceResults",d.getJSONArray("resourceIds").stream().map(rid -> {
                        if (inspectTarget==null) return Map.of("resourceId",rid,"present",false);
                        return Map.of("resourceId",rid,"present",true,"verified",true,"fenced",false,"state","active",
                                "generation",2,"policyEpoch",1,"leaseRemaining",30,"leaseUntil",System.currentTimeMillis()+30000L,
                                "observedTarget",rid.toString().contains("-tcp-") ? "192.0.2.7:19141" : inspectTarget);
                    }).toList());
                    reply.put("data",d);
                }
                reply.put("requestId",command.getString("requestId"));
                JSONObject wrapped = new JSONObject();
                wrapped.put("encrypted",true);
                wrapped.put("data",crypto.encrypt(reply.toJSONString()));
                deliverReply.accept(command, () -> {
                    try { sockets.handleTextMessage(session,new TextMessage(wrapped.toJSONString())); }
                    catch (Exception e) { throw new IllegalStateException(e); }
                });
            }
            return null;
        }).when(session).sendMessage(any());
        sockets.afterConnectionEstablished(session);
        peers.add(session);
        return session;
    }

    @Test
    void lastBusinessTargetBelongsToTheReportingExitSession() throws Exception {
        var exit = modernPeer(7802, new ArrayList<>());
        String endpoint = "fcx_91_7802";
        var crypto = com.admin.common.utils.AESCrypto.create((String) exit.getAttributes().get("nodeSecret"));
        java.util.function.BiConsumer<WebSocketSession, String> report = (session, address) -> {
            var changes = JSONObject.of("chainBusinessTargets", Map.of(endpoint, address));
            var envelope = JSONObject.of("encrypted", true, "data", crypto.encrypt(changes.toJSONString()));
            sockets.handleTextMessage(session, new TextMessage(envelope.toJSONString()));
        };
        report.accept(exit, "first.example:80");
        assertEquals("first.example:80", WebSocketServer.lastBusinessTarget(7802, endpoint));
        assertNull(WebSocketServer.lastBusinessTarget(7801, endpoint));
        report.accept(exit, "fourth.example:443");
        assertEquals("fourth.example:443", WebSocketServer.lastBusinessTarget(7802, endpoint));
        report.accept(exit, "");
        assertNull(WebSocketServer.lastBusinessTarget(7802, endpoint));
        var replacement = modernPeer(7802, new ArrayList<>());
        report.accept(exit, "stale.example:80");
        assertNull(WebSocketServer.lastBusinessTarget(7802, endpoint));
        report.accept(replacement, "current.example:80");
        assertEquals("current.example:80", WebSocketServer.lastBusinessTarget(7802, endpoint));
    }

    WebSocketSession modernPeer(long id, List<JSONObject> commands) throws Exception {
        WebSocketSession socket=peer(id,commands);
        socket.getAttributes().put("pausedIngress",true);
        socket.getAttributes().put("pauseReceipts",true);
        socket.getAttributes().put("registeredLimiter",true);
        return socket;
    }

    @AfterEach void disconnectPeers() {
        for (WebSocketSession session:peers) sockets.afterConnectionClosed(session, CloseStatus.NORMAL);
    }

    @Test void eachPausedRuleNeedsItsOwnEntryAndExitAcknowledgements() throws Exception {
        List<JSONObject> entries = new ArrayList<>(), exits = new ArrayList<>();
        peer(7801, entries);
        pauses.mark(7810, null);
        pauses.pausePending(7840);
        assertEquals(-2,db.queryForObject("SELECT status FROM forward WHERE id=7840", Integer.class));
        peer(7802, exits);
        pauses.pausePending(7840);
        pauses.pausePending(7841);
        assertEquals(List.of(0,0),db.queryForList("SELECT status FROM forward WHERE user_id=7810 ORDER BY id",Integer.class));
        assertEquals(List.of("7840_7810_7830_tcp","7840_7810_7830_udp"),entries.get(1).getJSONObject("data").getJSONArray("services"));
        assertEquals(List.of("7841_7810_7831_tcp","7841_7810_7831_udp"),entries.get(2).getJSONObject("data").getJSONArray("services"));
        assertEquals(List.of("7840_7810_7830_tls"),exits.get(0).getJSONObject("data").getJSONArray("services"));
        assertEquals(List.of("7841_7810_7831_tls"),exits.get(1).getJSONObject("data").getJSONArray("services"));
    }

    @Test void replacedSocketCannotMarkNewNodeOffline() throws Exception {
        WebSocketSession old = peer(7801,new ArrayList<>());
        WebSocketSession current = peer(7801,new ArrayList<>());
        sockets.afterConnectionClosed(old,CloseStatus.NORMAL);
        assertEquals(1,db.queryForObject("SELECT status FROM node WHERE id=7801",Integer.class));
        sockets.afterConnectionClosed(current,CloseStatus.NORMAL);
        assertEquals(0,db.queryForObject("SELECT status FROM node WHERE id=7801",Integer.class));
    }

    @Test void delegatedEditUsesOwnersLimiterAtCapacityAndRejectsPausedRule() throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(9,\'fixture\',8,7820,\'fixture\',1,1)");
        db.update("UPDATE user_tunnel SET speed_id=9,num=1 WHERE id=7830");
        List<JSONObject> commands = new ArrayList<>();
        modernPeer(7801,commands);
        User admin = users.getOne(new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<User>().eq("role_id",0).last("LIMIT 1"));
        String token = JwtUtil.generateToken(admin);
        String body = "{\"id\":7840,\"userId\":7810,\"tunnelId\":7820,\"name\":\"updated\",\"remoteAddr\":\"192.0.2.1:80\"}";
        mvc.perform(post("/api/v1/forward/update").header("Authorization",token).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(jsonPath("$.code").value(0));
        JSONObject service = commands.stream().filter(c -> "UpdateService".equals(c.getString("type"))).findFirst().orElseThrow();
        assertEquals("9", service.getJSONArray("data").getJSONObject(0).getString("limiter"));
        int count = commands.size();
        pauses.mark(7810, null);
        mvc.perform(post("/api/v1/forward/update").header("Authorization",token).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(jsonPath("$.code").value(org.hamcrest.Matchers.not(0)));
        assertEquals(count,commands.size());
    }

    @Test void interruptedCallerLeavesNodeConnectedAndForgetCancelsPending() throws Exception {
        List<JSONObject> commands=new java.util.concurrent.CopyOnWriteArrayList<>();
        var node=peer(7801,commands);
        var sent=new java.util.concurrent.CountDownLatch(1);
        doAnswer(call->{sent.countDown();return null;}).when(node).sendMessage(any());
        var interrupted=new java.util.concurrent.atomic.AtomicBoolean();
        Thread caller=new Thread(()->{
            WebSocketServer.send_msg(7801L,Map.of(),"Test");
            interrupted.set(Thread.currentThread().isInterrupted());
        });
        caller.start(); assertTrue(sent.await(2,java.util.concurrent.TimeUnit.SECONDS));
        caller.interrupt(); caller.join(2000);
        assertTrue(interrupted.get());verify(node,never()).close();
        var secondSent=new java.util.concurrent.CountDownLatch(1);
        doAnswer(call->{secondSent.countDown();return null;}).when(node).sendMessage(any());
        var waiting=java.util.concurrent.CompletableFuture.supplyAsync(()->WebSocketServer.send_msg(7801L,Map.of(),"Test"));
        assertTrue(secondSent.await(2,java.util.concurrent.TimeUnit.SECONDS));
        WebSocketServer.forgetNode(7801L,"test-node-7801");
        assertNotEquals(0,waiting.get(2,java.util.concurrent.TimeUnit.SECONDS).getCode());
    }

    @Test void expiryWhileResumingCannotPublishActive() throws Exception { expiryDuringDeployment(false); }
    @Test void expiryWhileMovingCleansBothRecordedEnds() throws Exception { expiryDuringDeployment(true); }

    private void expiryDuringDeployment(boolean move) throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id IN(7820,7821)");
        db.update("UPDATE tunnel SET in_node_id=7803 WHERE id=7821");
        if (!move) db.update("UPDATE forward SET status=0 WHERE id=7840");
        long targetGrant=move?7831:7830;
        List<JSONObject> entry=new java.util.concurrent.CopyOnWriteArrayList<>();
        List<JSONObject> target=new java.util.concurrent.CopyOnWriteArrayList<>();
        modernPeer(7801,entry);
        modernPeer(7803,target);
        String jwt=JwtUtil.generateToken(users.getById(7810));
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var release=new java.util.concurrent.CountDownLatch(1);
        var reached=new java.util.concurrent.CountDownLatch(1);
        var executor=java.util.concurrent.Executors.newSingleThreadExecutor();
        onCommand=command->{
            if ((move?"AddService":"ResumeService").equals(command.getString("type"))) {
                reached.countDown();
                try {if (!release.await(5,java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("timed out waiting for expiry");}
                catch(InterruptedException ex){Thread.currentThread().interrupt();throw new AssertionError(ex);}
            }
        };
        try {
            String action=move?"update":"resume";
            String body=move?"{\"id\":7840,\"userId\":7810,\"tunnelId\":7821,\"name\":\"move\",\"inPort\":19005,\"remoteAddr\":\"127.0.0.1:00080\"}":"{\"id\":7840}";
            var result=executor.submit(()->mvc.perform(post("/api/v1/forward/"+action).header("Authorization",jwt)
                    .contentType(MediaType.APPLICATION_JSON).content(body)).andReturn().getResponse().getContentAsString());
            assertTrue(reached.await(6,java.util.concurrent.TimeUnit.SECONDS), "deployment did not reach node");
            assertEquals(-3,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
            assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM forward_operation WHERE forward_id=7840",Integer.class));
            db.update("UPDATE user_tunnel SET exp_time=1 WHERE id=?",targetGrant);
            pauses.expireGrant(grants.getById(targetGrant),System.currentTimeMillis());
            assertEquals(-2,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
            assertEquals(200,report("7841_7810_7831_tcp",7803,4,7));
            for (String record:List.of("user WHERE id=7810","forward WHERE id=7841","user_tunnel WHERE id=7831")) {
                assertEquals(4L,db.queryForObject("SELECT in_flow FROM "+record,Long.class));
                assertEquals(7L,db.queryForObject("SELECT out_flow FROM "+record,Long.class));
            }
            release.countDown();
            assertNotEquals(0,JSONObject.parseObject(result.get(6,java.util.concurrent.TimeUnit.SECONDS)).getIntValue("code"));
            for(int i=0;i<25 && db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class)!=0;i++){
                pauses.pausePending(7840); Thread.sleep(40);
            }
            assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward_operation WHERE forward_id=7840",Integer.class));
            assertTrue(entry.stream().anyMatch(c->"DeleteService".equals(c.getString("type"))));
            if(move)assertTrue(target.stream().anyMatch(c->"DeleteService".equals(c.getString("type")) && c.toJSONString().contains("7840_7810_7831_tcp")));
        } finally {
            release.countDown();executor.shutdownNow();executor.awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS);
            for(String record:List.of("forward_operation WHERE forward_id IN(7840,7841)","forward WHERE id IN(7840,7841)","user_tunnel WHERE id IN(7830,7831)",
                "tunnel WHERE id IN(7820,7821)","node WHERE id IN(7801,7802,7803)","user WHERE id=7810")) db.update("DELETE FROM "+record);
        }
    }

    @Resource com.admin.service.ForwardIntentService intents;

    @Test void detachedCleanupPersistsEachReceiptAndRequiresAdminForRetirement() throws Exception {
        db.update("UPDATE node SET name='东京出口' WHERE id=7802");
        var rule=forwardMapper.selectById(7840L);
        db.update("UPDATE forward SET name='游戏线路 🎮' WHERE id=7840");
        intents.detach(rule,java.util.Set.of());
        assertNull(forwardMapper.selectById(7840L));
        assertTrue(intents.blocksDeployment(7801));
        peer(7801,new ArrayList<>());
        pauses.pausePending(7840);
        var remaining=intents.operation(7840);
        assertEquals(8,remaining.remaining());
        assertFalse(intents.blocksDeployment(7801));
        assertTrue(intents.blocksDeployment(7802));
        var row = intents.detachedAfter(7839).get(0);
        assertEquals(7840L, ((Number)row.get("id")).longValue());
        assertEquals("游戏线路 🎮", row.get("ruleName"));
        assertEquals(8, ((Number)row.get("remaining")).intValue());
        assertEquals(7801L, ((Number)row.get("old_entry")).longValue());
        assertEquals(List.of(7802L), row.get("pendingNodes"));
        assertEquals(List.of(7802L), row.get("retirableNodes"));
        assertEquals(Map.of(7802L, "东京出口"), row.get("nodeNames"));
        assertTrue(pauses.pendingReason(7840).contains("东京出口"));
        assertEquals("规则「游戏线路 🎮」", intents.pendingRuleLabel(7840));
        assertFalse(intents.finish(rule,new com.admin.entity.Tunnel(),null,remaining.token(),()->fail("late commit")));
        String body="{\"id\":7840,\"nodeId\":7802,\"confirmedRetired\":true}";
        mvc.perform(post("/api/v1/forward/confirm-retired").header("Authorization",JwtUtil.generateToken(users.getById(7810)))
            .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(jsonPath("$.code").value(403));
        var admin=users.getOne(new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<User>().eq("role_id",0).last("LIMIT 1"));
        mvc.perform(post("/api/v1/forward/confirm-retired").header("Authorization",JwtUtil.generateToken(admin))
            .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(jsonPath("$.code").value(0));
        assertNull(intents.operation(7840));
        assertEquals(0, intents.detachedCount());
    }

    @Test void cleanupCountsRulesAcrossPagesAndOnlyAdminsCanReadThem() throws Exception {
        var admin = JwtUtil.generateToken(users.getById(1));
        var owner = JwtUtil.generateToken(users.getById(7810));
        db.update("UPDATE node SET name='上海入口' WHERE id=7801");
        String insert = """
            INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_exit,old_name,new_entry,new_exit,new_name)
            VALUES(?, 'fixture', 7820, 7801, 7802, 'old', 7801, 7802, 'old')
            """;
        db.update(insert, 7841); // The attached intent must not count.
        for (int i=0; i<101; i++) db.update(insert, 90000+i);
        for (String endpoint : List.of("/pending-cleanup", "/pending-cleanup/count")) {
            mvc.perform(get("/api/v1/forward" + endpoint).header("Authorization", owner))
                    .andExpect(jsonPath("$.code").value(403));
        }
        mvc.perform(get("/api/v1/forward/pending-cleanup/count").header("Authorization", admin))
                .andExpect(jsonPath("$.data").value(101));
        mvc.perform(get("/api/v1/forward/pending-cleanup").header("Authorization", admin))
                .andExpect(jsonPath("$.data.length()").value(100))
                .andExpect(jsonPath("$.data[0].ruleName").isEmpty())
                .andExpect(jsonPath("$.data[0].retirableNodes.length()").value(2))
                .andExpect(jsonPath("$.data[0].nodeNames['7801']").value("上海入口"));
        mvc.perform(get("/api/v1/forward/pending-cleanup").param("after","90099").header("Authorization", admin))
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].id").value(90100));
        intents.detach(forwardMapper.selectById(7841L), java.util.Set.of());
        assertEquals(102, intents.detachedCount());
        assertEquals("same-display-name", intents.detachedAfter(0).get(0).get("ruleName"));
    }

    @Resource com.admin.service.nft.EngineSwitchService switchTasks;

    @Test void engineReceiptsAndOfflineWarningsReferToNodeNames() throws Exception {
        db.update("UPDATE node SET name='广州入口' WHERE id=7801");
        db.update("UPDATE node SET name='日本出口' WHERE id=7802");
        mvc.perform(post("/api/v1/forward/delete").header("Authorization", JwtUtil.generateToken(users.getById(7810)))
                .contentType(MediaType.APPLICATION_JSON).content("{\"id\":7840}"))
                .andExpect(jsonPath("$.msg").value(org.hamcrest.Matchers.containsString("节点「广州入口」离线")));
        switchTasks.begin("forward",7840,true,1L);
        db.update("""
                UPDATE engine_switch SET node_details='{"7802":{"nodeId":7802,"retired":false,"resources":[]}}'
                WHERE owner_kind='forward' AND owner_id=7840
                """);
        switchTasks.waiting("forward",7840,7801,"OFFLINE");
        var task=switchTasks.list("forward",List.of(7840L)).get(7840L);
        assertEquals("广州入口",task.getJSONObject("waiting").getString("nodeName"));
        assertEquals("日本出口",task.getJSONArray("nodes").getJSONObject(0).getString("nodeName"));
    }

    @Test void candidateProtectsTunnelSettingsAndSyncReportsOnlyFailedRule() throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name) "+
            "VALUES(7841,'candidate',7820,7803,'old',7801,'candidate')");
        String jwt=JwtUtil.generateToken(users.getOne(new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<User>().eq("role_id",0).last("LIMIT 1")));
        String body="{\"id\":7820,\"name\":\"new-tunnel-name\",\"flow\":1,\"protocol\":\"tls\",\"udpListenAddr\":\"[::]\",\"tcpListenAddr\":\"127.0.0.1\"}";
        mvc.perform(post("/api/v1/tunnel/update").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body))
            .andExpect(jsonPath("$.code").value(org.hamcrest.Matchers.not(0)));
        mvc.perform(post("/api/v1/tunnel/update").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body.replace("127.0.0.1","[::]")))
            .andExpect(jsonPath("$.code").value(0));
        db.update("DELETE FROM forward_operation WHERE forward_id=7841");
        db.update("UPDATE user SET num=10 WHERE id=7810");
        db.update("UPDATE user_tunnel SET num=10 WHERE id=7830");
        for(int id:List.of(7842,7843)){
            db.update("INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status) "+
                "VALUES(?,7810,'fixture','sync',7820,?,?,1,1,1)",id,19003+id-7842,id==7842?"host.invalid:99999":"127.0.0.1:80");
        }
        List<JSONObject> commands=new ArrayList<>();modernPeer(7801,commands);
        mvc.perform(post("/api/v1/tunnel/update").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body))
            .andExpect(jsonPath("$.msg").value("隧道已保存，以下规则待同步：规则「sync」"))
            .andExpect(jsonPath("$.data.pending.length()").value(1))
            .andExpect(jsonPath("$.data.pending[0]").value(7842));
        for(int id:List.of(7840,7843))assertTrue(commands.stream().anyMatch(c->c.toJSONString().contains(id+"_7810_7830")));
    }

    @Test void successfulDualToDirectUpdateClearsStoredExitPort() throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id=7821");
        db.update("UPDATE forward SET out_port=19011,in_flow=17 WHERE id=7840");
        modernPeer(7801,new ArrayList<>());modernPeer(7802,new ArrayList<>());
        String body="{\"id\":7840,\"userId\":7810,\"tunnelId\":7821,\"name\":\"direct\",\"inPort\":19007,\"remoteAddr\":\"127.0.0.1:80\"}";
        mvc.perform(post("/api/v1/forward/update").header("Authorization",JwtUtil.generateToken(users.getById(7810)))
            .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(jsonPath("$.code").value(0));
        assertNull(db.queryForObject("SELECT out_port FROM forward WHERE id=7840",Integer.class));
        assertEquals(17L,db.queryForObject("SELECT in_flow FROM forward WHERE id=7840",Long.class));
    }

    @Test void partialLegacyBatchKeepsRulePendingUntilReceiptsAreAvailable() throws Exception {
        var entry=peer(7801,new ArrayList<>());peer(7802,new ArrayList<>());
        rejectCommand=c->"PauseService".equals(c.getString("type")) && c.toJSONString().contains("_tcp");
        pauses.mark(7810,null);pauses.pausePending(7840);
        assertEquals(-2,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertTrue(pauses.pendingReason(7840L).contains("节点「fixture」 旧节点无法逐项确认"));
        assertFalse(pauses.pendingReason(7840L).contains("7801"));
        entry.getAttributes().put("pauseReceipts",true);
        pauses.pausePending(7840);
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
    }

    @Test void grantRemovalLeavesCleanupAndReleasesTunnelReference(){
        assertEquals(0,grants.removeUserTunnel(7830).getCode());
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward WHERE id=7840",Integer.class));
        assertNotNull(intents.operation(7840));
        assertEquals(0,tunnelService.deleteTunnel(7820L).getCode());
        // Independent admin requests run after the grant-removal transaction releases its claim.
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        try{
            assertTrue(intents.confirmRetired(7840,7801));
            assertTrue(intents.confirmRetired(7840,7802));
            assertNull(intents.operation(7840));
        }finally{
            for(String rows:List.of("forward_operation WHERE forward_id IN(7840,7841)","forward WHERE id IN(7840,7841)",
                "user_tunnel WHERE id IN(7830,7831)","tunnel WHERE id IN(7820,7821)","node WHERE id IN(7801,7802,7803)",
                "user WHERE id=7810"))db.update("DELETE FROM "+rows);
        }
    }
    @Resource com.admin.service.TunnelService tunnelService;

    @Test void busyNodeDoesNotPenalizeRulesAndIndependentNodeFinishes() throws Exception {
        db.update("UPDATE tunnel SET type=1,in_node_id=7803 WHERE id=7821");
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        pauses.mark(7810,null);
        var busy=(java.util.Set<Long>)org.springframework.test.util.ReflectionTestUtils.getField(pauses,"busyNodes");
        var retries=(java.util.Map<Long,Long>)org.springframework.test.util.ReflectionTestUtils.getField(pauses,"retryAt");
        busy.add(7801L);
        try{
            peer(7803,new ArrayList<>());
            pauses.pausePending(7840);
            assertFalse(retries.containsKey(7840L));
            pauses.pausePending(7841);
            assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7841",Integer.class));
        } finally {busy.remove(7801L);}
        pauses.pausePending(7840);
        assertTrue(retries.get(7840L)>System.currentTimeMillis());
        assertTrue(pauses.pendingReason(7840L).contains("节点「fixture」 离线"));
        assertFalse(pauses.pendingReason(7840L).contains("7801"));
        peer(7801,new ArrayList<>());
        pauses.pausePending(7840);
        assertFalse(retries.containsKey(7840L));
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
    }

    @Resource com.admin.common.task.CheckGostConfigAsync snapshots;
    @Resource com.admin.service.NodeService nodes;
    private int action(String path,Object body,User user) throws Exception {
        var response=mvc.perform(post("/api/v1/"+path).header("Authorization",JwtUtil.generateToken(user))
            .contentType(MediaType.APPLICATION_JSON).content(JSONObject.toJSONString(body))).andReturn().getResponse();
        return JSONObject.parseObject(response.getContentAsString()).getIntValue("code");
    }

    @Test void registeredResourcesNeverUseSnapshotDeletion() throws Exception {
        var in=new ArrayList<JSONObject>();var out=new ArrayList<JSONObject>();
        peer(7801,in);peer(7802,out);
        intents.detach(forwardMapper.selectById(7840L),java.util.Set.of());
        String base="7840_7810_7830";
        var items=new ArrayList<com.admin.common.dto.ConfigItem>();
        for(String name:List.of(base+"_tcp",base+"_udp",base+"_tls","7970_7810_0_udp","word_3_0_tcp","0_3_0_tcp")){
            var i=new com.admin.common.dto.ConfigItem();i.setName(name);items.add(i);
        }
        var snapshot=new com.admin.common.dto.GostConfigDto();snapshot.setServices(items);
        var chain=new com.admin.common.dto.ConfigItem();chain.setName(base+"_chains");snapshot.setChains(List.of(chain));
        com.admin.common.task.CheckGostConfigAsync task=org.springframework.test.util.AopTestUtils.getUltimateTargetObject(snapshots);
        assertTrue(intents.claim(7970));
        try{task.cleanNodeConfigs("7801",snapshot);assertTrue(in.isEmpty());}finally{intents.release(7970);}
        task.cleanNodeConfigs("7801",snapshot);task.cleanNodeConfigs("7802",snapshot);
        for(var sent:List.of(in,out)){assertEquals(1,sent.size());assertTrue(sent.get(0).toJSONString().contains("7970_7810_0_udp"));}
        var op=intents.operation(7840);intents.confirmed(7840,"stale-token",15);
        assertEquals(op.remaining(),intents.operation(7840).remaining());
        rejectCommand=c->c.toJSONString().contains(base+"_tls");
        pauses.pausePending(7840);
        assertEquals(8,intents.operation(7840).remaining());assertFalse(intents.blocksDeployment(7801));
        assertTrue(intents.blocksDeployment(7802));assertFalse(intents.blocksDeployment(7803));
        rejectCommand=c->false;pauses.pausePending(7840);assertNull(intents.operation(7840));
    }

    @Resource org.springframework.transaction.PlatformTransactionManager transactionManager;

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void ownerDeletionAndGrantExpiryShareFirstLock(boolean withRules) throws Exception {
        if(!withRules)db.update("DELETE FROM forward WHERE user_id=7810");
        else db.update("UPDATE forward SET status=0 WHERE user_id=7810");
        db.update("UPDATE user_tunnel SET exp_time=1 WHERE id=7830");
        var grant=grants.getById(7830);
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var pool=java.util.concurrent.Executors.newSingleThreadExecutor();
        var started=new java.util.concurrent.CountDownLatch(1);
        var result=new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<com.admin.common.lang.R>>();
        try{
            new org.springframework.transaction.support.TransactionTemplate(transactionManager).executeWithoutResult(status->{
                intents.lockOwner(7810);
                result.set(pool.submit(()->{started.countDown();return users.deleteUser(7810L);}));
                try{
                    assertTrue(started.await(2,java.util.concurrent.TimeUnit.SECONDS));
                    assertThrows(java.util.concurrent.TimeoutException.class,()->result.get().get(200,java.util.concurrent.TimeUnit.MILLISECONDS));
                }catch(InterruptedException e){throw new IllegalStateException(e);}
                pauses.expireGrant(grant,System.currentTimeMillis());
            });
            assertEquals(0,result.get().get(5,java.util.concurrent.TimeUnit.SECONDS).getCode());
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM user_tunnel WHERE user_id=7810",Integer.class));
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM user WHERE id=7810",Integer.class));
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward WHERE user_id=7810",Integer.class));
            assertEquals(403,report("7840_7810_7830_tcp",7801,1,2));
        }finally{
            pool.shutdownNow();pool.awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS);
            for(String rows:List.of("forward_operation WHERE forward_id IN(7840,7841)","forward WHERE id IN(7840,7841)","user_tunnel WHERE id IN(7830,7831)",
                "tunnel WHERE id IN(7820,7821)","node WHERE id IN(7801,7802,7803)","user WHERE id=7810"))db.update("DELETE FROM "+rows);
        }
    }

    @Test void offlinePreflightAndForceAuthorizationPreserveRule() throws Exception {
        var owner=users.getById(7810);db.update("UPDATE user SET num=8 WHERE id=7810");
        var create=Map.of("name","blocked","tunnelId",7820,"remoteAddr","127.0.0.1:80","inPort",19009);
        assertNotEquals(0,action("forward/create",create,owner));
        db.update("UPDATE forward SET status=0 WHERE id=7840");
        assertNotEquals(0,action("forward/resume",Map.of("id",7840),owner));
        assertEquals(403,action("forward/force-delete",Map.of("id",7840),owner));
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward WHERE name='blocked'",Integer.class));
        assertNull(intents.operation(7840));
    }

    @Test void gatedTargetCannotReserveOrDisruptOriginalRule() throws Exception {
        db.update("UPDATE user SET num=8 WHERE id=7810");
        db.update("UPDATE tunnel SET type=1,in_node_id=7803 WHERE id=7821");
        var owner=users.getById(7810);var commands=new ArrayList<JSONObject>();
        modernPeer(7801,commands);modernPeer(7802,commands);modernPeer(7803,commands);
        intents.detach(forwardMapper.selectById(7841L),java.util.Set.of());
        assertTrue(intents.blocksDeployment(7803));
        var create=Map.of("name","gated","tunnelId",7821,"inPort",19009,"remoteAddr","127.0.0.1:80");
        assertNotEquals(0,action("forward/create",create,owner));
        var update=new java.util.HashMap<String,Object>(create);update.put("userId",7810);update.put("id",7840);
        assertNotEquals(0,action("forward/update",update,owner));assertTrue(commands.isEmpty());
        assertEquals(7820,db.queryForObject("SELECT tunnel_id FROM forward WHERE id=7840",Integer.class));
        assertNull(intents.operation(7840));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward WHERE name='gated'",Integer.class));
    }
    @Test void echoOverrideIsCanonicalInStorageAndNodeProjection() throws Exception{
        var health=new com.admin.common.dto.ForwardTargetHealthConfig();health.setEnabled(true);health.setUdpMode("echo");
        health.setUdpTargets(Map.of("one.example:80"," 127.0.0.1:00080 ","two.example:81","[::1]:00080"));
        String targets="one.example:80,two.example:81";
        var normalized=com.admin.common.dto.ForwardTargetHealthConfig.validate(health,targets,"round");
        db.update("UPDATE forward SET target_health_config=? WHERE id=7840",JSONObject.toJSONString(normalized));
        String stored=db.queryForObject("SELECT target_health_config FROM forward WHERE id=7840",String.class);
        var saved=com.admin.common.dto.ForwardTargetHealthConfig.read(stored);
        assertEquals(List.of("127.0.0.1:80","[::1]:80"),saved.nodeSettings(List.of("one.example:80","two.example:81")).get("udpTargets"));
    }
    private long number(String table,String column,long id) {
        return db.queryForObject("SELECT "+column+" FROM "+table+" WHERE id=?",Long.class,id);
    }

    @Resource com.admin.service.BillingCycle billingCycle;
    @Resource com.admin.common.utils.AccountAccess access;
    @Resource com.admin.service.ForwardChainService chainJobs;

    @Test void initializationPasswordEpochInvalidatesInitialToken() throws Exception {
        var admin=users.getById(1);
        db.update("UPDATE user SET pwd=? WHERE id=1","init:"+com.admin.common.utils.Credentials.digest("fixture-one-use"));
        sqlSession.clearCache();admin=users.getById(1);
        String initial=JwtUtil.generateToken(admin);
        assertNull(access.authenticate(initial));
        assertNotNull(access.authenticate(initial,true));
        assertNotEquals(0,action("user/list",Map.of(),admin));
        assertEquals(0,action("user/updatePassword",Map.of("currentPassword","fixture-one-use","newPassword","fixture-changed-2026","confirmPassword","fixture-changed-2026","newUsername","fixture-manager"),admin));
        assertNull(access.authenticate(initial,true));
        sqlSession.clearCache();
        var initialized=users.getById(1);
        assertNotNull(access.authenticate(JwtUtil.generateToken(initialized)));
    }

    @Test void billingCycleOnlyResetsOnceAndPreservesMigrationBaseline() {
        db.update("UPDATE user SET flow_reset_time=31,settled_period=NULL,in_flow=70,out_flow=90 WHERE id=7810");
        assertFalse(billingCycle.settle(false,7810,java.time.LocalDate.of(2024,2,28)));
        assertEquals(70,number("user","in_flow",7810));
        assertTrue(billingCycle.settle(false,7810,java.time.LocalDate.of(2024,3,1)));
        assertEquals(0,number("user","in_flow",7810));
        db.update("UPDATE user SET in_flow=7 WHERE id=7810");
        assertFalse(billingCycle.settle(false,7810,java.time.LocalDate.of(2024,3,2)));
        assertEquals(7,number("user","in_flow",7810));
        for (int day:List.of(28,29,30,31)) assertEquals(202302,com.admin.service.BillingCycle.period(java.time.LocalDate.of(2023,2,28),day));
    }

    @Test void refusalOnOfflineProtocolChangeAllowsRename() throws Exception {
        db.update("UPDATE node SET status=1,ip=server_ip WHERE id=7803");
        var admin=users.getById(1);var n=nodes.getNodeById(7803L);
        var req=new java.util.HashMap<String,Object>();
        req.put("id",7803);req.put("name","renamed");req.put("ip",n.getIp());req.put("serverIp",n.getServerIp());
        req.put("portSta",n.getPortSta());req.put("portEnd",n.getPortEnd());req.put("http",1);
        assertNotEquals(0,action("node/update",req,admin));
        req.remove("http");assertEquals(0,action("node/update",req,admin));
        var list=adminGrant("node/list",Map.of(),admin).getJSONArray("data");
        assertTrue(list.toJavaList(JSONObject.class).stream().anyMatch(row->row.getLongValue("id")==7803 && row.getIntValue("status")==0));
    }

    @Test void loginUpgradesLegacyHash() throws Exception {
        db.update("UPDATE user SET pwd=MD5('fixture-secret') WHERE id=7810");
        var login=Map.of("username","fixture","password","fixture-secret");
        var result=mvc.perform(post("/api/v1/user/login").contentType("application/json").content(JSONObject.toJSONString(login))).andReturn();
        var body=JSONObject.parseObject(result.getResponse().getContentAsString(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals(0,body.getIntValue("code"),body.getString("msg"));
        String stored=db.queryForObject("SELECT pwd FROM user WHERE id=7810",String.class);
        assertTrue(stored.startsWith("p2$")); assertTrue(com.admin.common.utils.Credentials.matches("fixture-secret",stored));
    }

    @Test void twoConcurrentCreationsCanOwnOnlyOneLoginName() throws Exception {
        // Both requests use independent connections; they do not need the uncommitted fixture rows.
        org.springframework.test.context.transaction.TestTransaction.end();
        var admin=users.getById(1);
        var form=Map.of("user","unique-fixture","pwd","unique-secret","flow",1,"num",1,"expTime",4102444800000L,"flowResetTime",1,"status",1);
        var start=new java.util.concurrent.CountDownLatch(1);
        var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var jobs=new ArrayList<java.util.concurrent.Future<Integer>>();
            for(int i=0;i<2;i++)jobs.add(pool.submit(()->{ start.await();return action("user/create",form,admin); }));
            start.countDown();
            int a=jobs.get(0).get(8,java.util.concurrent.TimeUnit.SECONDS),b=jobs.get(1).get(8,java.util.concurrent.TimeUnit.SECONDS);
            assertTrue((a==0) != (b==0));
            var read = new org.springframework.transaction.support.TransactionTemplate(transactionManager);
            read.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            assertEquals(Integer.valueOf(1),read.execute(tx -> db.queryForObject("SELECT COUNT(*) FROM user WHERE user='unique-fixture'",Integer.class)));
        } finally {
            pool.shutdownNow();
            var cleanup=new org.springframework.transaction.support.TransactionTemplate(transactionManager);
            cleanup.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            cleanup.executeWithoutResult(tx->db.update("DELETE FROM user WHERE user='unique-fixture'"));
        }
    }

    @Test void chainFailedCandidateAndFailedRestoreRetainProgress() throws Exception {
        var frames=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801,frames); modernPeer(7802,frames);
        var form=new java.util.HashMap<String,Object>(Map.of("name","kept-chain","inNodeId",7801,"inPort",19355,"targetHost","127.0.0.1","targetPort",19350,"protocol","tls","hops",List.of(Map.of("nodeIds",List.of(7802)))));
        var admin=users.getById(1);
        rejectCommand=cmd->"AddService".equals(cmd.getString("type"));
        assertEquals(202,action("forward-chain/create",form,admin));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE kind='create'",Integer.class));
        var svc=(com.admin.service.impl.ForwardChainServiceImpl)chainJobs;
        svc.reconcileChains(); svc.reconcileChains();
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE name='kept-chain'",Integer.class));
        rejectCommand=cmd->false;
        var created=adminGrant("forward-chain/create",form,admin);
        assertEquals(0,created.getIntValue("code"),created.getString("msg"));
        long id=created.getJSONObject("data").getLongValue("id");
        form.put("id",id);form.put("name","discarded-candidate");form.put("targetPort",19351);
        rejectCommand=cmd->"AddService".equals(cmd.getString("type"));
        assertEquals(202,action("forward-chain/update",form,admin)); svc.reconcileChains();
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?",Integer.class,id));
        rejectCommand=cmd->false; svc.reconcileChains(); svc.reconcileChains();
        assertEquals("kept-chain",db.queryForObject("SELECT name FROM forward_chain WHERE id=?",String.class,id));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?",Integer.class,id));
    }

    @Test void wholePeriodFirstReportAndDirectionExamples() {
        db.update("UPDATE user SET settled_period=202001,flow_reset_time=1,in_flow=900,out_flow=800 WHERE id=7810");
        db.update("UPDATE user_tunnel SET settled_period=202001,flow_reset_time=1,in_flow=700,out_flow=600 WHERE id=7830");
        db.update("UPDATE tunnel SET flow=2,traffic_ratio=0.5 WHERE id=7820");
        // 7 and 19 bytes at half rate truncate independently to 3 and 9, then double.
        assertEquals(200,report("7840_7810_7830_tcp",7801,7,19));
        for (String row:List.of("user WHERE id=7810","forward WHERE id=7840","user_tunnel WHERE id=7830")) {
            assertEquals(6L,db.queryForObject("SELECT in_flow FROM "+row,Long.class));
            assertEquals(18L,db.queryForObject("SELECT out_flow FROM "+row,Long.class));
        }
        assertEquals(200,report("7840_7810_7830_tls",7802,0,10));
        assertEquals(200,report("7840_7810_7830_tcp",7801,10,0));
        for (String row:List.of("user WHERE id=7810","forward WHERE id=7840","user_tunnel WHERE id=7830")) {
            assertEquals(16L,db.queryForObject("SELECT in_flow FROM "+row,Long.class));
            assertEquals(28L,db.queryForObject("SELECT out_flow FROM "+row,Long.class));
        }
    }

    @Test void modeAndStoragePrecisionMatchAtApiBoundary() throws Exception {
        var admin=users.getById(1);
        var form=new java.util.HashMap<String,Object>(Map.of("id",7820,"name","billing","flow",1,"protocol","tls","udpListenAddr","[::]","tcpListenAddr","[::]"));
        db.update("UPDATE tunnel SET udp_listen_addr='[::]',tcp_listen_addr='[::]',protocol='tls',interface_name=NULL WHERE id=7820");
        for(String amount:List.of("0","0.04","100.1")) {
            form.put("trafficRatio",new java.math.BigDecimal(amount));
            assertNotEquals(0,action("tunnel/update",form,admin));
        }
        for(String amount:List.of("0.1","1.0","100.0")) {
            form.put("trafficRatio",new java.math.BigDecimal(amount));
            assertEquals(0,action("tunnel/update",form,admin));
            assertEquals(0,new java.math.BigDecimal(amount).compareTo(db.queryForObject("SELECT traffic_ratio FROM tunnel WHERE id=7820",java.math.BigDecimal.class)));
        }
        form.put("flow",3);assertNotEquals(0,action("tunnel/update",form,admin));
    }

    @Test void limiterMoveRetainsOfflineReceiptAndSkipsReturnsToSameOwner() throws Exception {
        db.update("UPDATE tunnel SET in_node_id=7802 WHERE id=7821");
        db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(7880,'move',5,7820,'fixture',1,1)");
        var sent=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();modernPeer(7802,sent);
        var name=db.queryForObject("SELECT name FROM tunnel WHERE id=7821",String.class);
        var result=adminGrant("speed-limit/update",Map.of("id",7880,"name","move","speed",5,"tunnelId",7821,"tunnelName",name),users.getById(1));
        assertEquals(202,result.getIntValue("code"),result.getString("msg"));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM limiter_cleanup WHERE limiter_id=7880 AND node_id=7801",Integer.class));
        var old=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();modernPeer(7801,old);
        limits.removeStaleDefinition(7801,7880);
        assertTrue(old.stream().anyMatch(cmd->"DeleteLimiters".equals(cmd.getString("type"))));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM limiter_cleanup WHERE limiter_id=7880",Integer.class));
        sent.clear();limits.removeStaleDefinition(7802,7880);assertTrue(sent.isEmpty());
    }
    @Resource com.admin.service.SpeedLimitService limits;

    private void seedReviewChain() {
        db.update("INSERT INTO forward_chain(id,user_id,name,in_node_id,in_port,target_host,target_port,hops_json,paths_json,endpoint_ports_json,in_flow,out_flow,created_time,updated_time,status) VALUES(7893,1,'review-chain',7801,19341,'127.0.0.1',19342,'[[7802]]','[]','{}',11,13,1,1,1)");
    }

    @Test void fullReviewOfflineChainDeletion() throws Exception {
        seedReviewChain();
        JSONObject res = adminGrant("forward-chain/delete", Map.of("id",7893), users.getById(1));
        int rows = db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=7893",Integer.class);
        System.out.printf("CHECK chain offline deletion: code=%d remaining=%d connected-test-peers=%d%n",res.getIntValue("code"), rows, peers.size());
        assertEquals(202,res.getIntValue("code"));
        assertEquals(1,rows);
        assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=7893",Integer.class));
        assertTrue(peers.isEmpty());
        modernPeer(7801,new java.util.concurrent.CopyOnWriteArrayList<>());
        ((com.admin.service.impl.ForwardChainServiceImpl)chainJobs).reconcileChains();
        ((com.admin.service.impl.ForwardChainServiceImpl)chainJobs).reconcileChains();
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=7893",Integer.class));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=7893",Integer.class));
    }

    @Test
    @org.springframework.transaction.annotation.Transactional(propagation=org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void fullReviewChainAccountingWhilePausing() throws Exception {
        try {
            seedReviewChain();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
            peer(7801, commands);
            java.util.concurrent.atomic.AtomicInteger http = new java.util.concurrent.atomic.AtomicInteger();
            onCommand = command -> {
                if (!"PauseService".equals(command.getString("type"))) return;
                http.set(report("fc_7893_tcp",7801,17,29));
                System.out.printf("CHECK committed chain report: HTTP=%d in=%d out=%d%n",http.get(),number("forward_chain","in_flow",7893),number("forward_chain","out_flow",7893));
            };
            JSONObject res = adminGrant("forward-chain/set-status",Map.of("id",7893,"status",0),users.getById(1));
            long in=number("forward_chain","in_flow",7893), out=number("forward_chain","out_flow",7893);
            System.out.printf("CHECK chain status after report: code=%d status=%d in=%d out=%d%n",res.getIntValue("code"),number("forward_chain","status",7893),in,out);
            assertEquals(200,http.get()); assertEquals(0,res.getIntValue("code"));
            assertEquals(28,in); assertEquals(42,out);
        } finally {
            db.update("DELETE FROM forward_chain WHERE id=7893");
            clearCommittedFixture();
        }
    }

    @Test void fullReviewAdminDisablesGrantAndAccount() throws Exception {
        var form=grantForm();
        form.put("status",0);
        JSONObject grant=adminGrant("tunnel/user/update",form,users.getById(1));
        Map<String,Object> owner=Map.of("id",7810,"user","fixture","flow",1,"num",2,"expTime",4102444800000L,"flowResetTime",1,"status",0);
        JSONObject user=adminGrant("user/update",owner,users.getById(1));
        long pending=db.queryForObject("SELECT COUNT(*) FROM forward_operation WHERE forward_id IN(7840,7841)",Long.class);
        System.out.printf("CHECK administrative disable: return=%d/%d grant=%d owner=%d forward=%d/%d intents=%d%n",grant.getIntValue("code"),user.getIntValue("code"),number("user_tunnel","status",7830),number("user","status",7810),number("forward","status",7840),number("forward","status",7841),pending);
        assertEquals(0,grant.getIntValue("code")); assertEquals(0,user.getIntValue("code"));
        assertEquals(0,number("user","status",7810)); assertEquals(0,number("user_tunnel","status",7830));
        assertEquals(-2,number("forward","status",7840)); assertEquals(-2,number("forward","status",7841)); assertEquals(0,pending);
    }

@Test void fullReviewNodeAddressUpdatesOnlyDatabase() throws Exception {
        var sentEntry=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var sentExit=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        peer(7801,sentEntry); peer(7802,sentExit);
        Map<String,Object> data=Map.of("id",7802,"name","normal-migration","ip","127.0.0.1","serverIp","127.0.0.2","portSta",1000,"portEnd",65000);
        var res=adminGrant("node/update",data,users.getById(1));
        String address=db.queryForObject("SELECT out_ip FROM tunnel WHERE id=7820",String.class);
        int commands=sentEntry.size()+sentExit.size();
        System.out.printf("CHECK active exit address change: code=%d tunnel=%s nodeCommands=%d%n",res.getIntValue("code"),address,commands);
        assertNotEquals(0,res.getIntValue("code")); assertNotEquals("127.0.0.2",address); assertEquals(0,commands);
    }

    @Test void fullReviewTunnelRetryWithUnchangedForm() throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        Map<String,Object> body=Map.of("id",7820,"name","changed-listen","flow",1,"protocol","tls","udpListenAddr","[::]","tcpListenAddr","127.0.0.1");
        var first=adminGrant("tunnel/update",body,users.getById(1));
        var cmds=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801,cmds);
        var second=adminGrant("tunnel/update",body,users.getById(1));
        System.out.printf("CHECK tunnel offline then online same-value retry: first=%d second=%d commands=%d firstMsg=%s%n",first.getIntValue("code"),second.getIntValue("code"),cmds.size(),first.getString("msg"));
        assertNotEquals(0,first.getIntValue("code")); assertEquals(0,second.getIntValue("code"));assertFalse(cmds.isEmpty());
    }

    @Test void fullReviewTunnelStillOwnsUnusedLimiter() throws Exception {
        db.update("DELETE FROM forward WHERE id=7840");
        db.update("DELETE FROM user_tunnel WHERE id=7830");
        db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(7885,'unused',2,7820,'fixture',1,1)");
        JSONObject res=adminGrant("tunnel/delete",Map.of("id",7820),users.getById(1));
        int limits=db.queryForObject("SELECT COUNT(*) FROM speed_limit WHERE tunnel_id=7820",Integer.class);
        int tunnels=db.queryForObject("SELECT COUNT(*) FROM tunnel WHERE id=7820",Integer.class);
        System.out.printf("CHECK unused limiter after parent deletion: code=%d tunnel=%d limiter=%d%n",res.getIntValue("code"),tunnels,limits);
        assertNotEquals(0,res.getIntValue("code")); assertEquals(1,tunnels); assertEquals(1,limits);
    }

    @Resource com.admin.service.ForwardIntentService auditIntents;

    @Test void fullReviewChainSharesNodeWithPendingCleanup() throws Exception {
        var entry=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var exit=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801,entry); modernPeer(7802,exit);
        db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,remaining,operation_type) VALUES(7888,'detached-example',7820,7801,'old',7801,'old',1,'remove')");
        boolean held=auditIntents.blocksDeployment(7801);
        var admin=users.getById(1);
        var req=Map.of("name","review-chain","inNodeId",7801,"inPort",19355,"targetHost","127.0.0.1","targetPort",19350,"protocol","tls","hops",List.of(Map.of("nodeIds",List.of(7802))));
        JSONObject res=adminGrant("forward-chain/create",req,admin);
        System.out.printf("CHECK chain allocation during detached cleanup: ordinaryNodeGuard=%s multiHopCode=%d entryCommands=%d hopCommands=%d%n",held,res.getIntValue("code"),entry.size(),exit.size());
        System.out.printf("CHECK chain gate: reason=%s entryTypes=%s hopTypes=%s%n",res.getString("msg"),entry.stream().map(x->x.getString("type")).toList(),exit.stream().map(x->x.getString("type")).toList());
        assertTrue(held); assertNotEquals(0,res.getIntValue("code")); assertTrue(res.getString("msg").contains("未确认"));
        assertTrue(entry.isEmpty()); assertTrue(exit.isEmpty());
    }

    @Test void fullReviewDirectionPolicyWithUnequalTraffic() {
        db.update("UPDATE tunnel SET type=1,traffic_ratio=1,flow=CASE id WHEN 7820 THEN 1 ELSE 2 END WHERE id IN (7820,7821)");
        int first=report("7840_7810_7830_tcp",7801,7,19);
        int second=report("7841_7810_7831_tcp",7801,7,19);
        long a=number("forward","in_flow",7840),b=number("forward","out_flow",7840);
        long c=number("forward","in_flow",7841),d=number("forward","out_flow",7841);
        System.out.printf("CHECK direction policy, identical direct reports 7/19, ratio=1: mode1=%d/%d total=%d mode2=%d/%d total=%d responses=%d/%d%n",a,b,a+b,c,d,c+d,first,second);
        assertEquals(200,first);assertEquals(200,second);assertEquals(26,a+b);assertEquals(52,c+d);
    }

    @Test void fullReviewFractionalRatePrecision() throws Exception {
        Map<String,Object> form=Map.of("id",7820,"name","rounded-rate","flow",1,"trafficRatio",new java.math.BigDecimal("0.04"),"protocol","tls","udpListenAddr","[::]","tcpListenAddr","[::]");
        var r=adminGrant("tunnel/update",form,users.getById(1));
        var rate=db.queryForObject("SELECT traffic_ratio FROM tunnel WHERE id=7820",java.math.BigDecimal.class);
        System.out.printf("CHECK decimal ratio: requested=0.04 stored=%s code=%d%n",rate,r.getIntValue("code"));
        assertNotEquals(0,r.getIntValue("code")); assertTrue(rate.signum()>0);
    }

    @Resource com.admin.common.task.StatisticsFlowAsync auditStatistics;

    @Test void fullReviewFirstHourAfterStatsGap() {
        db.update("UPDATE user SET in_flow=37,out_flow=53 WHERE id=7810");
        db.update("INSERT INTO statistics_flow(user_id,flow,total_flow,time,created_time) VALUES(7810,0,90,'00:00',?)",System.currentTimeMillis()-72L*3600*1000);
        auditStatistics.statistics_flow();
        long chart=db.queryForObject("SELECT flow FROM statistics_flow WHERE user_id=7810 ORDER BY id DESC LIMIT 1",Long.class);
        System.out.printf("CHECK first chart after 72h gap: prior total=90 new total=90 interval chart=%d%n",chart);
        assertEquals(0,chart);
    }

    @Test void quotaAfterRemoteRemovalPreservesRuleAndCounters() throws Exception {
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        try {
        var owner=users.getById(7810);peer(7801,new ArrayList<>());peer(7802,new ArrayList<>());
        onCommand=c->{if(c.toJSONString().contains("7840_7810_7830_tls")){
            db.update("UPDATE forward SET in_flow=123 WHERE id=7840");pauses.mark(7810,null);
        }};
        assertNotEquals(0,action("forward/delete",Map.of("id",7840),owner));
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertNull(intents.operation(7840));sqlSession.clearCache();pauses.pausePending(7840);
        assertEquals(123L,db.queryForObject("SELECT in_flow FROM forward WHERE id=7840",Long.class));
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        } finally { clearCommittedFixture(); }
    }
    @Test void ordinaryDeletionRefusesPendingAndCompletesWhenConfirmed() throws Exception {
        var owner=users.getById(7810);var commands=new ArrayList<JSONObject>();peer(7801,commands);peer(7802,commands);
        db.update("UPDATE forward SET status=-2 WHERE id=7840");
        assertNotEquals(0,action("forward/delete",Map.of("id",7840),owner));assertTrue(commands.isEmpty());
        db.update("UPDATE forward SET status=1 WHERE id=7840");sqlSession.clearCache();
        assertEquals(0,action("forward/delete",Map.of("id",7840),owner));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward WHERE id=7840",Integer.class));
        assertNull(intents.operation(7840));assertEquals(4,commands.size());
    }
    @Test void detachedExitProtectsOnlyThatNodeAndClaimLastsUntilTransactionEnds(){
        intents.detach(forwardMapper.selectById(7840L),java.util.Set.of(7801L));
        assertNull(intents.pendingForNode(7801));assertEquals(7840L,intents.pendingForNode(7802));
        assertTrue(intents.confirmRetired(7840,7802));assertFalse(intents.claim(7840));
        org.springframework.test.context.transaction.TestTransaction.end();
        assertTrue(intents.claim(7840));intents.release(7840);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void parentDeletionAndNewReferencesRespectBothOrders(boolean deleteFirst) {
        var dto = new com.admin.common.dto.TunnelDto();
        db.update("UPDATE node SET ip=server_ip WHERE id=7803");
        dto.setName("parent-order");
        dto.setType(1);
        dto.setFlow(1);
        dto.setInNodeId(7803L);
        if (deleteFirst) {
            assertEquals(0, nodes.deleteNode(7803L).getCode());
            assertNotEquals(0, tunnelService.createTunnel(dto).getCode());
        } else {
            assertEquals(0, tunnelService.createTunnel(dto).getCode());
            assertNotEquals(0, nodes.deleteNode(7803L).getCode());
        }

        db.update("DELETE FROM forward WHERE tunnel_id=7821");
        db.update("DELETE FROM user_tunnel WHERE tunnel_id=7821");
        var grant = new com.admin.common.dto.UserTunnelDto();
        grant.setTunnelId(7821);
        grant.setUserId(7810);
        grant.setNum(1);
        grant.setFlow(1L);
        grant.setFlowResetTime(1L);
        grant.setExpTime(4102444800000L);
        if (deleteFirst) {
            assertEquals(0, tunnelService.deleteTunnel(7821L).getCode());
            assertNotEquals(0, grants.assignUserTunnel(grant).getCode());
        } else {
            assertEquals(0, grants.assignUserTunnel(grant).getCode());
            assertNotEquals(0, tunnelService.deleteTunnel(7821L).getCode());
        }
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM user_tunnel u LEFT JOIN tunnel t ON t.id=u.tunnel_id WHERE u.user_id=7810 AND t.id IS NULL",Integer.class));
    }

    @Test void detachedExitOutlivesParentsUntilConfirmedRetired() {
        intents.detach(forwardMapper.selectById(7840L), java.util.Set.of(7801L));
        db.update("DELETE FROM forward WHERE id=7841");
        db.update("DELETE FROM user_tunnel WHERE user_id=7810");
        assertEquals(0, tunnelService.deleteTunnel(7820L).getCode());
        assertEquals(0, tunnelService.deleteTunnel(7821L).getCode());
        assertEquals(0, nodes.deleteNode(7801L).getCode());
        assertNotEquals(0, nodes.deleteNode(7802L).getCode());
        assertTrue(intents.confirmRetired(7840,7802));
        assertEquals(0, nodes.deleteNode(7802L).getCode());
    }

    @Test void orphanFromOlderSchemaCanFinishWithDefaultMask() throws Exception {
        db.update("DELETE FROM forward WHERE id=7840");
        db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name) "+
            "VALUES(7840,'legacy-orphan',7820,7801,'7840_7810_7830',7801,'7840_7810_7830')");
        assertEquals(-1,intents.operation(7840).remaining());
        peer(7801,new ArrayList<>());pauses.pausePending(7840);
        assertNull(intents.operation(7840));
    }

    @Test void restartWithOnlyUdpPendingSendsOnlyUdp() throws Exception {
        intents.detach(forwardMapper.selectById(7840L),java.util.Set.of());
        var op=intents.operation(7840);
        intents.confirmed(7840,op.token(),13);
        assertEquals(2,intents.operation(7840).remaining());
        List<JSONObject> commands=new ArrayList<>();
        peer(7801,commands);
        pauses.pausePending(7840);
        assertEquals(1,commands.size());
        assertTrue(commands.get(0).toJSONString().contains("7840_7810_7830_udp"));
        assertNull(intents.operation(7840));
    }

    @Test void administratorCreatesAndBillsUsingTheActualGrant() throws Exception {
        db.update("UPDATE user SET role_id=0,num=10 WHERE id=7810");
        db.update("UPDATE tunnel SET type=1 WHERE id IN (7820,7821)");
        db.update("DELETE FROM user_tunnel WHERE id=7831");
        List<JSONObject> sent=new ArrayList<>();peer(7801,sent);
        var jwt=JwtUtil.generateToken(users.getById(7810));
        for(int tunnel:List.of(7820,7821)){
            String body=String.format("{\"name\":\"admin-%d\",\"inPort\":%d,\"tunnelId\":%d,\"remoteAddr\":\"127.0.0.1:80\"}",tunnel,19008+tunnel-7820,tunnel);
            mvc.perform(post("/api/v1/forward/create").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(jsonPath("$.code").value(0));
            long id=db.queryForObject("SELECT id FROM forward WHERE name=?",Long.class,"admin-"+tunnel);
            String wire=id+"_7810_"+(tunnel==7820?7830:0)+"_tcp";
            assertTrue(sent.stream().anyMatch(c->c.toJSONString().contains(wire)));
            assertEquals(200,report(wire,7801,3,4));
            assertEquals(3L,db.queryForObject("SELECT in_flow FROM forward WHERE id=?",Long.class,id));
        }
        assertEquals(3L,db.queryForObject("SELECT in_flow FROM user_tunnel WHERE id=7830",Long.class));
    }

    @Test void creationChecksUsedBytesBeforeDeployAndAfterNodeAck() throws Exception {
        db.update("UPDATE user SET num=10 WHERE id=7810");
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        List<JSONObject> commands=new ArrayList<>();
        peer(7801,commands);
        var jwt=JwtUtil.generateToken(users.getById(7810));
        String body="{\"name\":\"new-fixture\",\"tunnelId\":7820,\"inPort\":19008,\"remoteAddr\":\"127.0.0.1:80\"}";
        for(long used:List.of(1073741824L,1073741825L)){
            db.update("UPDATE user_tunnel SET in_flow=? WHERE id=7830",used);
            mvc.perform(post("/api/v1/forward/create").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(jsonPath("$.code").value(org.hamcrest.Matchers.not(0)));
            assertTrue(commands.isEmpty());
        }
        db.update("UPDATE user_tunnel SET in_flow=0 WHERE id=7830");
        onCommand=cmd->{if("AddService".equals(cmd.getString("type"))){
            assertEquals(-3,db.queryForObject("SELECT status FROM forward WHERE name='new-fixture'",Integer.class));
            db.update("UPDATE user_tunnel SET exp_time=1 WHERE id=7830");
            db.update("UPDATE forward SET in_flow=123 WHERE name='new-fixture'");
        }};
        mvc.perform(post("/api/v1/forward/create").header("Authorization",jwt).contentType(MediaType.APPLICATION_JSON).content(body))
            .andExpect(jsonPath("$.code").value(org.hamcrest.Matchers.not(0)));
        long id=db.queryForObject("SELECT id FROM forward WHERE name='new-fixture'",Long.class);
        assertEquals(-2,db.queryForObject("SELECT status FROM forward WHERE id=?",Integer.class,id));
        pauses.pausePending(id);
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=?",Integer.class,id));
        assertEquals(123,db.queryForObject("SELECT in_flow FROM forward WHERE id=?",Long.class,id));
        assertNull(intents.operation(id));
    }

    @Resource com.admin.mapper.ForwardMapper forwardMapper;
    @Resource org.mybatis.spring.SqlSessionTemplate sqlSession;

    @Test void probeReservationsFollowPendingCandidateAndReleaseOnPause(){
        db.update("UPDATE forward SET target_health_config='{}',status=-2 WHERE id=7840");
        assertTrue(forwardMapper.selectReservedTargetHealthForNode(7802L,null).stream().anyMatch(r->r.getId()==7840L));
        db.update("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_exit,old_name,new_entry,new_exit,new_name,new_targets,new_health) "+
            "VALUES(7840,'fixture',7821,7801,7802,'old',7803,NULL,'new','127.0.0.1:80,127.0.0.2:80','{}')");
        assertEquals(1,forwardMapper.selectReservedTargetHealthForNode(7803L,null).size());
        db.update("UPDATE forward SET status=0 WHERE id=7840");
        sqlSession.clearCache(); // The fixture uses JDBC directly within the same test transaction.
        assertTrue(forwardMapper.selectReservedTargetHealthForNode(7803L,null).isEmpty());
        assertTrue(forwardMapper.selectReservedTargetHealthForNode(7802L,null).isEmpty());
    }

    @Test void repairingAnErrorRebuildsServicesAndNormalizesDecimalPort() throws Exception {
        db.update("UPDATE tunnel SET type=1 WHERE id=7820");
        db.update("UPDATE forward SET status=-1 WHERE id=7840");
        List<JSONObject> commands=new ArrayList<>();modernPeer(7801,commands);
        String body="{\"id\":7840,\"userId\":7810,\"tunnelId\":7820,\"inPort\":19003,\"name\":\"fixed\",\"remoteAddr\":\"localhost:00080\"}";
        mvc.perform(post("/api/v1/forward/update").header("Authorization",JwtUtil.generateToken(users.getById(7810)))
            .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(jsonPath("$.code").value(0));
        assertEquals(1,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertEquals("localhost:80",db.queryForObject("SELECT remote_addr FROM forward WHERE id=7840",String.class));
        assertTrue(commands.stream().anyMatch(c->"AddService".equals(c.getString("type"))));
    }

    private void clearCommittedFixture() {
        for (String rows : List.of("forward_operation WHERE forward_id IN(7840,7841)",
                "forward WHERE id IN(7840,7841)", "user_tunnel WHERE id IN(7830,7831)",
                "tunnel WHERE id IN(7820,7821)", "node WHERE id IN(7801,7802,7803)", "user WHERE id=7810")) {
            db.update("DELETE FROM " + rows);
        }
    }

    @Resource com.admin.service.NodePortUsageService portUsage;

    @Test void busyOrdinaryRemovalCompletesInScheduler() throws Exception {
        var owner = users.getById(7810);
        db.update("UPDATE forward SET in_port=19009 WHERE id=7840");
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var entry = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var exit = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        @SuppressWarnings("unchecked")
        var busy = (java.util.Set<Long>) org.springframework.test.util.ReflectionTestUtils.getField(pauses, "busyNodes");
        try {
            modernPeer(7801,entry);
            modernPeer(7802,exit);
            assertTrue(busy.add(7802L));
            assertEquals(202,action("forward/delete", Map.of("id",7840), owner));
            var op = intents.operation(7840);
            assertEquals("remove",op.type());
            assertEquals(8,op.remaining() & 15);
            var rule = forwardMapper.selectById(7840L);
            intents.confirmed(7840,"late-token",8);
            intents.confirmed(7840,op.token(),1);
            assertFalse(intents.settled(rule,op));
            assertTrue(portUsage.collectUsedPorts(null,null).get(7801L).contains(19009));
            busy.remove(7802L);
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
            while (intents.operation(7840) != null && System.nanoTime() < deadline) Thread.sleep(40);
            assertNull(intents.operation(7840));
            assertNull(forwardMapper.selectById(7840L));
            assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM forward WHERE user_id=7810",Integer.class));
            assertFalse(portUsage.collectUsedPorts(null,null).get(7801L).contains(19009));
            assertEquals(3,entry.size());
            assertEquals(1,exit.size());
            assertFalse(intents.settled(rule,op));
        } finally {
            busy.remove(7802L);
            clearCommittedFixture();
        }
    }

    @Test void lastReceiptCannotFinalizeReplacedRemovalToken() {
        var rule = forwardMapper.selectById(7840L);
        String token = intents.beginRemoval(rule,tunnelService.getById(7820),grants.getById(7830));
        var stale = intents.operation(7840);
        db.update("UPDATE forward_operation SET token='replacement' WHERE forward_id=7840");
        intents.confirmed(7840,token,255);
        assertEquals(-1,intents.operation(7840).remaining());
        intents.confirmed(7840,"replacement",255);
        assertFalse(intents.settled(rule,stale));
        assertEquals("replacement",intents.operation(7840).token());
        assertEquals(-3,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertTrue(intents.settled(rule,intents.operation(7840)));
        assertNull(intents.operation(7840));
    }

    private Map<String,Object> grantForm() {
        return new HashMap<>(Map.of("id",7830,"num",4,"flow",5,"status",1,"flowResetTime",1,"expTime",4102444800000L));
    }

    private JSONObject adminGrant(String path, Map<String,?> body, User admin) throws Exception {
        var result = mvc.perform(post("/api/v1/" + path).header("Authorization",JwtUtil.generateToken(admin))
                .contentType(MediaType.APPLICATION_JSON).content(JSONObject.toJSONString(body))).andReturn().getResponse();
        return JSONObject.parseObject(result.getContentAsString(java.nio.charset.StandardCharsets.UTF_8));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
    void configurationAndAccountingPreserveBothCommitOrders(boolean chargeFirst) throws Exception {
        var admin = users.getById(1);
        var form = grantForm();
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var pool = java.util.concurrent.Executors.newSingleThreadExecutor();
        java.util.concurrent.Callable<Integer> charge = () -> report("7840_7810_7830_tcp",7801,17,29);
        java.util.concurrent.Callable<Integer> edit = () -> action("tunnel/user/update",form,admin);
        try {
            var waiting = new org.springframework.transaction.support.TransactionTemplate(transactionManager).execute(status -> {
                try {
                    assertEquals(chargeFirst ? 200 : 0, (chargeFirst ? charge : edit).call());
                    var future = pool.submit(chargeFirst ? edit : charge);
                    String sql = null;
                    long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
                    while (sql == null && System.nanoTime() < until) {
                        var running = db.queryForList("SHOW FULL PROCESSLIST");
                        sql = running.stream().map(row -> String.valueOf(row.get("Info")).toLowerCase(java.util.Locale.ROOT))
                                .filter(q -> q.contains("from user") && q.contains("for update"))
                                .findFirst().orElse(null);
                        if (sql == null) Thread.sleep(15);
                    }
                    assertNotNull(sql, "expected competing transaction at owner row");
                    assertFalse(future.isDone());
                    return future;
                } catch (Exception e) { throw new IllegalStateException(e); }
            });
            assertEquals(chargeFirst ? 0 : 200,waiting.get(5,java.util.concurrent.TimeUnit.SECONDS));
            for (String row : List.of("user WHERE id=7810","forward WHERE id=7840","user_tunnel WHERE id=7830")) {
                assertEquals(17L,db.queryForObject("SELECT in_flow FROM "+row,Long.class));
                assertEquals(29L,db.queryForObject("SELECT out_flow FROM "+row,Long.class));
            }
            assertEquals(5,db.queryForObject("SELECT flow FROM user_tunnel WHERE id=7830",Integer.class));
            assertEquals(0, action("user/reset",Map.of("id",7830,"type",2),admin));
            assertEquals(0L,db.queryForObject("SELECT in_flow+out_flow FROM user_tunnel WHERE id=7830",Long.class));
            assertEquals(46L,db.queryForObject("SELECT in_flow+out_flow FROM user WHERE id=7810",Long.class));
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5,java.util.concurrent.TimeUnit.SECONDS);
            clearCommittedFixture();
        }
    }

    @Test void staleAndCrossTunnelLimitsCannotBeAssignedOrMoved() throws Exception {
        var admin = users.getById(1);
        var form = grantForm();
        db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(7870,'valid',10,7820,'fixture',1,1),(7871,'other',5,7821,'fixture',1,1)");
        for (int invalid : List.of(7871,7899)) {
            form.put("speedId",invalid);
            assertNotEquals(0,action("tunnel/user/update",form,admin));
            assertNull(db.queryForObject("SELECT speed_id FROM user_tunnel WHERE id=7830",Integer.class));
            var assign = new HashMap<>(form);
            assign.put("tunnelId",7820);
            assign.put("userId",admin.getId());
            assertNotEquals(0,action("tunnel/user/assign",assign,admin));
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM user_tunnel WHERE tunnel_id=7820 AND user_id=?",Integer.class,admin.getId()));
        }
        db.update("UPDATE user_tunnel SET speed_id=7870 WHERE id=7830");
        assertNotEquals(0,action("speed-limit/delete",Map.of("id",7870),admin));
        assertNotEquals(0,action("speed-limit/update",Map.of("id",7870,"speed",5,"name","move","tunnelId",7821,"tunnelName","fixture"),admin));
        assertEquals(7820,db.queryForObject("SELECT tunnel_id FROM speed_limit WHERE id=7870",Integer.class));
        db.update("UPDATE user_tunnel SET speed_id=7899 WHERE id=7830");
        sqlSession.clearCache();
        var response = adminGrant("tunnel/user/retry-speed",Map.of("id",7830),admin);
        assertTrue(response.getString("msg").contains("更换或清除"));
    }

    @Test void blockedWriterCannotDelayBatchOrFlushAnExpiredCommand() throws Exception {
        var commands = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var session = modernPeer(7801, commands);
        synchronized (session) {
            long start = System.nanoTime();
            var reply = WebSocketServer.sendForward(7801L, Map.of(), "UpdateService", null, 7820L,
                    start + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(300));
            assertNotEquals(Integer.valueOf(0), reply.getCode());
            assertTrue(System.nanoTime() - start < java.util.concurrent.TimeUnit.SECONDS.toNanos(2));
        }
        var next = WebSocketServer.sendForward(7801L, Map.of(), "UpdateService", null, 7820L,
                System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2));
        assertEquals(Integer.valueOf(0), next.getCode());
        assertEquals(1, commands.size());
    }

    @Test void batchDeadlineReturnsContinuationAndDoesNotConsumeLateReply() throws Exception {
        var admin = users.getById(1);
        db.update("UPDATE forward SET tunnel_id=7820 WHERE id=7841");
        for (int id : List.of(7842,7843,7844)) {
            db.update("INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status) VALUES(?,7810,'fixture','batch',7820,19001,'127.0.0.1:19002',1,1,1)",id);
        }
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var timer = java.util.concurrent.Executors.newScheduledThreadPool(2);
        var waiting = java.util.concurrent.Executors.newFixedThreadPool(2);
        var started = new java.util.concurrent.CountDownLatch(1);
        var late = new java.util.concurrent.atomic.AtomicReference<Runnable>();
        var commands = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        try {
            modernPeer(7801,commands);
            deliverReply = (cmd,reply) -> {
                int position = commands.size();
                started.countDown();
                if (position <= 2) timer.schedule(reply,2,java.util.concurrent.TimeUnit.SECONDS);
                else late.set(reply);
            };
            var busy = waiting.submit(() -> {
                assertTrue(started.await(5,java.util.concurrent.TimeUnit.SECONDS));
                return action("tunnel/user/update",grantForm(),admin);
            });
            var unrelated = waiting.submit(() -> {
                assertTrue(started.await(5,java.util.concurrent.TimeUnit.SECONDS));
                return nodes.deleteNode(7803L).getCode();
            });
            long start = System.nanoTime();
            var result = adminGrant("tunnel/user/retry-speed",Map.of("id",7830),admin);
            long elapsed = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start);
            assertTrue(elapsed >= 10000 && elapsed < 18000,"elapsed="+elapsed);
            assertEquals(409,busy.get(1,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(2,db.queryForObject("SELECT num FROM user_tunnel WHERE id=7830",Integer.class));
            assertEquals(0,unrelated.get(2,java.util.concurrent.TimeUnit.SECONDS));
            var batch = result.getJSONObject("data");
            assertEquals(List.of(7840,7841),batch.getJSONArray("synced"));
            assertEquals(List.of(7843,7844,7842),batch.getJSONArray("pending"));
            deliverReply = (cmd,reply) -> reply.run();
            var ids = List.of(7843,7844,7842,7843,999999);
            var retried = adminGrant("tunnel/user/retry-speed",Map.of("id",7830,"ruleIds",ids),admin);
            assertEquals(List.of(7843,7844,7842),retried.getJSONObject("data").getJSONArray("synced"));
            assertEquals(6,commands.size());
            db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(7870,'valid',10,7820,'fixture',1,1)");
            var newer=grantForm();newer.put("speedId",7870);
            assertEquals(0,action("tunnel/user/update",newer,admin));
            late.get().run();
            assertEquals(7870,db.queryForObject("SELECT speed_id FROM user_tunnel WHERE id=7830",Integer.class));
            System.out.println("Grant batch elapsedMs="+elapsed+" completed=[7840,7841] continuation=[7843,7844,7842], busy edit unsaved, unrelated node removed");
        } finally {
            waiting.shutdownNow();
            timer.shutdownNow();
            db.update("DELETE FROM forward WHERE id IN(7842,7843,7844)");
            db.update("DELETE FROM speed_limit WHERE id=7870");
            clearCommittedFixture();
        }
    }

    @Test void partialLimiterSyncRetriesSavedValueAndDefersPausedRule() throws Exception {
        var admin = users.getById(1);
        var form = grantForm();
        form.put("speedId",7870);
        db.update("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(7870,'fixture',10,7820,'fixture',1,1)");
        db.update("UPDATE forward SET tunnel_id=7820,in_port=19003 WHERE id=7841");
        var sent = new ArrayList<JSONObject>();
        var firstPeer = modernPeer(7801,sent);
        when(firstPeer.isOpen()).thenAnswer(invocation -> sent.isEmpty());
        var partial = adminGrant("tunnel/user/update",form,admin);
        assertEquals(1,partial.getIntValue("code"));
        var data = partial.getJSONObject("data");
        assertEquals(List.of(7840),data.getJSONArray("synced"));
        assertEquals(List.of(7841),data.getJSONArray("pending"));
        assertEquals("same-display-name", data.getJSONObject("ruleNames").getString("7840"));
        assertEquals("same-display-name", data.getJSONObject("ruleNames").getString("7841"));
        assertEquals(7870,db.queryForObject("SELECT speed_id FROM user_tunnel WHERE id=7830",Integer.class));
        modernPeer(7801,sent);
        var retried = adminGrant("tunnel/user/update",form,admin);
        assertEquals(List.of(7840,7841),retried.getJSONObject("data").getJSONArray("synced"));
        db.update("UPDATE forward SET status=0 WHERE id=7841");
        sqlSession.clearCache();
        form.remove("speedId");
        int before = sent.size();
        var cleared = adminGrant("tunnel/user/update",form,admin).getJSONObject("data");
        assertEquals(List.of(7841),cleared.getJSONArray("paused"));
        assertEquals(before+1,sent.size());
        assertFalse(sent.get(before).toJSONString().contains("\"limiter\""));
        assertNull(db.queryForObject("SELECT speed_id FROM user_tunnel WHERE id=7830",Integer.class));
        assertTrue(intents.claim(7840));
        try {
            int sentBeforeRetry=sent.size();
            var busy=adminGrant("tunnel/user/retry-speed",Map.of("id",7830),admin);
            assertEquals(List.of(7840),busy.getJSONObject("data").getJSONArray("pending"));
            assertEquals(sentBeforeRetry,sent.size());
        } finally {
            intents.release(7840);
        }
        assertEquals(0,action("tunnel/user/retry-speed", Map.of("id",7830),admin));
        assertEquals(403,action("tunnel/user/retry-speed", Map.of("id",7830),users.getById(7810)));
        form.put("speedId",7870);
        assertEquals(0,action("tunnel/user/update",form,admin));
        modernPeer(7802,new ArrayList<>());
        assertEquals(0,action("forward/resume",Map.of("id",7841),users.getById(7810)));
        var last=sent.get(sent.size()-1);
        assertEquals("UpdateService",last.getString("type"));
        assertTrue(last.toJSONString().contains("\"limiter\":\"7870\""));
    }

    private static final String adminFixture = com.admin.common.utils.Credentials.hash(java.util.UUID.randomUUID().toString());

    @org.junit.jupiter.api.BeforeAll
    static void initializeSeedForManagementTests(@org.springframework.beans.factory.annotation.Autowired org.springframework.jdbc.core.JdbcTemplate jdbc) {
        jdbc.update("UPDATE user SET pwd=? WHERE id=1 AND role_id=0 AND pwd='!bootstrap'", adminFixture);
    }

    @org.junit.jupiter.api.AfterAll
    static void restoreSeed(@org.springframework.beans.factory.annotation.Autowired org.springframework.jdbc.core.JdbcTemplate jdbc) {
        jdbc.update("UPDATE user SET pwd='!bootstrap' WHERE id=1 AND role_id=0 AND pwd=?", adminFixture);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void overdueCycleIsSettledBeforeQuotaEdit(boolean grant) throws Exception {
        String table = grant ? "user_tunnel" : "user";
        int record = grant ? 7830 : 7810;
        java.time.LocalDate today = java.time.LocalDate.now();
        java.time.LocalDate lastMonth = today.minusMonths(1);
        int previous = lastMonth.getYear()*100 + lastMonth.getMonthValue();
        db.update("UPDATE " + table + " SET settled_period=?,flow_reset_time=1,in_flow=1610612736,out_flow=0,flow=3 WHERE id=?",previous,record);
        var admin = users.getById(1);
        JSONObject answer;
        if (grant) {
            var form = grantForm();
            form.put("flow",1); form.put("flowResetTime",1); form.put("status",1);
            answer=adminGrant("tunnel/user/update",form,admin);
        } else {
            answer=adminGrant("user/update",Map.of("id",7810,"user","fixture","flow",1,"num",2,
                    "expTime",4102444800000L,"flowResetTime",1,"status",1),admin);
        }
        assertEquals(0,answer.getIntValue("code"),answer.getString("msg"));
        assertEquals(1,number("forward","status",7840));
        assertEquals(0,number(table,"in_flow",record));
        assertFalse(billingCycle.settle(grant,record,today));
        // An imported row without a cycle keeps its bytes; equality with quota must pause.
        db.update("UPDATE "+table+" SET settled_period=NULL,in_flow=1073741824,flow=3 WHERE id=?",record);
        db.update("UPDATE forward SET status=0 WHERE id=7841");
        if (grant) {
            var form=grantForm(); form.put("flow",1);
            assertEquals(0,action("tunnel/user/update",form,admin));
        } else {
            assertEquals(0,action("user/update",Map.of("id",7810,"user","fixture","flow",1,"num",2,
                    "expTime",4102444800000L,"flowResetTime",1,"status",1),admin));
        }
        assertEquals(-2,number("forward","status",7840));
        assertEquals(0,number("forward","status",7841));
        assertEquals(1073741824,number(table,"in_flow",record));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void quotaMaintenanceAndFirstReportShareSettlement(boolean grant) throws Exception {
        int id = grant ? 7830 : 7810;
        String table = grant ? "user_tunnel" : "user";
        var today = java.time.LocalDate.now();
        db.update("UPDATE "+table+" SET flow_reset_time=1,settled_period=202001,in_flow=1610612736,flow=3 WHERE id=?",id);
        org.springframework.test.context.transaction.TestTransaction.flagForCommit();
        org.springframework.test.context.transaction.TestTransaction.end();
        var start = new java.util.concurrent.CountDownLatch(1);
        var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var admin=users.getById(1);
            var charge=pool.submit(()->{start.await(); return report("7840_7810_7830_tcp",7801,7,19);});
            var save=pool.submit(()->{
                start.await();
                if(grant) {var form=grantForm(); form.put("flow",1); return action("tunnel/user/update",form,admin);}
                return action("user/update",Map.of("id",7810,"user","fixture","flow",1,"num",2,"expTime",4102444800000L,"flowResetTime",1,"status",1),admin);
            });
            start.countDown();
            assertEquals(200,charge.get(10,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0,save.get(10,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(7,number(table,"in_flow",id)); assertEquals(19,number(table,"out_flow",id));
            assertEquals(1,number("forward","status",7840));
            assertFalse(billingCycle.settle(grant,id,today));
        } finally {pool.shutdownNow(); clearCommittedFixture();}
    }

    @Test void changingResetDayPreservesUsageAcrossBothSchedules() {
        var date=java.time.LocalDate.of(2026,11,15);
        db.update("UPDATE user SET flow_reset_time=25,settled_period=202610,in_flow=123 WHERE id=7810");
        assertFalse(billingCycle.settle(false,7810,date,5));
        db.update("UPDATE user SET flow_reset_time=5 WHERE id=7810");
        assertFalse(billingCycle.settle(false,7810,date));
        assertEquals(123,number("user","in_flow",7810));
        assertTrue(billingCycle.settle(false,7810,date.plusMonths(1)));
        assertEquals(0,number("user","in_flow",7810));
    }

    private Map<String,Object> reviewChainForm(String name) {
        return new HashMap<>(Map.of("name", name, "inNodeId", 7801, "inPort", 19355,
                "targetHost","127.0.0.1", "targetPort",19350, "protocol","tls",
                "hops",List.of(Map.of("nodeIds",List.of(7802)))));
    }

    @Test
    void oldFormCannotTruncateTargetsAndAbsoluteDnsSurvivesRename() throws Exception {
        var frames = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801, frames);
        modernPeer(7802, frames).getAttributes().put("chainMultiTarget", true);
        var form = reviewChainForm("old-form");
        form.put("remoteAddr", "backend.example.:443,other.example.:443");
        form.put("strategy", "round");
        var admin = users.getById(1);
        var created = adminGrant("forward-chain/create", form, admin);
        assertEquals(0, created.getIntValue("code"), created.toString());
        long id = created.getJSONObject("data").getLongValue("id");
        form.put("id", id);
        form.put("name", "renamed");
        form.remove("remoteAddr");
        form.remove("strategy");
        frames.clear();
        assertNotEquals(0, action("forward-chain/update", form, admin));
        assertTrue(frames.isEmpty());
        assertEquals("backend.example.:443,other.example.:443", db.queryForObject(
                "SELECT remote_addr FROM forward_chain WHERE id=?", String.class, id));
        assertEquals("round", db.queryForObject("SELECT strategy FROM forward_chain WHERE id=?", String.class, id));
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?", Integer.class, id));
        form.put("remoteAddr", "backend.example.:443");
        assertEquals(0, action("forward-chain/update", form, admin));
        assertTrue(frames.stream().filter(f -> "AddService".equals(f.getString("type")))
                .anyMatch(f -> f.toJSONString().contains("backend.example.:443")));
        frames.clear();
        form.remove("remoteAddr");
        form.put("targetHost", "backend.example.");
        form.put("targetPort", 443);
        form.put("name", "absolute-renamed");
        assertEquals(0, action("forward-chain/update", form, admin));
        assertEquals("backend.example.:443", db.queryForObject("SELECT remote_addr FROM forward_chain WHERE id=?", String.class, id));
        assertTrue(frames.isEmpty());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"tls","udp","quic"})
    void pausedIngressIsCreatedPausedEvenDuringRollback(String protocol) throws Exception {
        var frames = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var peer = modernPeer(7801,frames);
        var exitFrames = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7802,exitFrames);
        var form = reviewChainForm("pause-original");
        form.put("protocol",protocol);
        var admin = users.getById(1);
        var created = adminGrant("forward-chain/create",form,admin);
        assertEquals(0,created.getIntValue("code"),created.toString());
        long id = created.getJSONObject("data").getLongValue("id");
        assertEquals(0,action("forward-chain/set-status",Map.of("id",id,"status",0),admin));
        form.put("id",id);
        form.put("targetPort",19351);
        frames.clear();
        exitFrames.clear();
        peer.getAttributes().remove("pausedIngress");
        assertNotEquals(0,action("forward-chain/update",form,admin));
        assertTrue(frames.isEmpty());
        assertTrue(exitFrames.isEmpty());
        assertEquals(19355,number("forward_chain","in_port",id));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?",Integer.class,id));
        peer.getAttributes().put("pausedIngress",true);
        assertEquals(0,action("forward-chain/update",form,admin));
        form.put("targetPort",19352);
        java.util.function.Predicate<JSONObject> ingress=c->"AddService".equals(c.getString("type"))
                && c.getJSONArray("data").getJSONObject(0).getString("name").equals("fc_"+id+"_tcp");
        if (protocol.equals("tls")) {
            deliverReply=(cmd,reply)->{if(!ingress.test(cmd)) reply.run();};
        } else rejectCommand=ingress;
        assertEquals(202,action("forward-chain/update",form,admin));
        rejectCommand=c->false;
        deliverReply=(cmd,reply)->reply.run();
        var svc=(com.admin.service.impl.ForwardChainServiceImpl)chainJobs;
        for(int i=0;i<4;i++) svc.reconcileChains();
        long batches=0;
        for(var cmd:frames) {
            if (!"AddService".equals(cmd.getString("type"))) continue;
            var services=cmd.getJSONArray("data");
            assertEquals(2,services.size());
            for(int i=0;i<2;i++) assertTrue(services.getJSONObject(i).getJSONObject("metadata").getBooleanValue("paused"));
            batches++;
        }
        assertEquals(3,batches);
        assertEquals(19351,number("forward_chain","target_port",(int)id));
        assertEquals(0,number("forward_chain","status",(int)id));
    }

    @Test void healthyNodeCanFinishCleanupWhileEntryDoesNotAcknowledge() throws Exception {
        var entry = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var exit = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801,entry);
        modernPeer(7802,exit);
        var admin = users.getById(1);
        var created = adminGrant("forward-chain/create",reviewChainForm("review18-drain"),admin);
        assertEquals(0,created.getIntValue("code"),created.getString("msg"));
        long id = created.getJSONObject("data").getLongValue("id");
        var otherForm=reviewChainForm("second-chain");
        otherForm.put("inPort",19356);
        var other=adminGrant("forward-chain/create",otherForm,admin);
        assertEquals(0,other.getIntValue("code"),other.getString("msg"));
        long second=other.getJSONObject("data").getLongValue("id");
        String name = "fc_" + id + "_tcp";
        deliverReply = (cmd,reply) -> {
            if (!"DeleteService".equals(cmd.getString("type")) ||
                    !cmd.getJSONObject("data").getJSONArray("services").contains(name)) reply.run();
        };
        entry.clear();
        exit.clear();
        var svc = (com.admin.service.impl.ForwardChainServiceImpl)chainJobs;
        var response = adminGrant("forward-chain/delete",Map.of("id",id),admin);
        assertEquals(202,response.getIntValue("code"),response.getString("msg"));
        for(int pass=0;pass<4 && exit.size()<2;pass++) svc.reconcileChains();
        assertEquals(2,exit.size());
        var slow=deliverReply;
        deliverReply=(cmd,reply)->{ if(!"DeleteService".equals(cmd.getString("type"))) reply.run(); };
        assertEquals(202,action("forward-chain/delete",Map.of("id",second),admin));
        deliverReply=slow;
        // A new coordinator starts with a zero cursor and reads the persisted per-node order.
        org.springframework.test.util.ReflectionTestUtils.setField(svc,"cleanupCursor",0L);
        for(int i=0;i<5;i++) {
            svc.reconcileChains();
            if(db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=?",Integer.class,second)==0) break;
        }
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=?",Integer.class,second));
        var remaining = com.alibaba.fastjson2.JSON.parseArray(db.queryForObject("SELECT resources FROM chain_cleanup WHERE chain_id=?",String.class,id));
        assertEquals(3,remaining.size());
        for(int i=0;i<remaining.size();i++) assertEquals(7801L,remaining.getJSONObject(i).getLongValue("node"));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=?",Integer.class,id));
        deliverReply=(cmd,reply)->reply.run();
        for(int pass=0;pass<4;pass++) svc.reconcileChains();
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM forward_chain WHERE id=?",Integer.class,id));
    }

    @Resource com.admin.service.nft.NodePortReservationService portReservations;
    @Resource com.admin.service.nft.EngineLeaseScheduler leaseScheduler;
    @Resource com.admin.service.nft.EngineAccountingService nftAccounting;

    @Test void conflictingSecondReservationRollsBackFirstInsert() {
        var tx = new org.springframework.transaction.support.TransactionTemplate(transactionManager);
        tx.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.executeWithoutResult(s -> db.update("INSERT INTO node_port_reservation(node_id, port, owner_kind, owner_id, reservation_id, phase) "+
                "VALUES(98302,39441,'forward',5841,'conflict-test','ACTIVE')"));
        try {
            var ports = new java.util.LinkedHashMap<Long,java.util.Collection<Integer>>();
            ports.put(98301L,List.of(39441));
            ports.put(98302L,List.of(39441));
            try {
                Boolean reserved=tx.execute(s -> portReservations.reservePorts("chain",9540,"op-chain-9540-1",ports,"PREPARING"));
                assertFalse(Boolean.TRUE.equals(reserved));
            } catch (org.springframework.transaction.UnexpectedRollbackException expected) {
                // The reservation service explicitly marked the transaction rollback-only.
            }
            // A fresh transaction must see no committed partial reservation.
            Integer partial = tx.execute(s -> db.queryForObject(
                    "SELECT COUNT(*) FROM node_port_reservation WHERE node_id=98301 AND port=39441",Integer.class));
            assertEquals(0,partial);
        } finally {
            tx.executeWithoutResult(s -> db.update("DELETE FROM node_port_reservation WHERE reservation_id='conflict-test' AND node_id=98302"));
        }
    }

    private void seedNftListener() {
        db.update("UPDATE tunnel SET type=1,tcp_listen_addr='0.0.0.0',udp_listen_addr='0.0.0.0' WHERE id=7820");
        db.update("UPDATE forward SET effective_engine='nftables',forward_engine='nftables',in_port=19117 WHERE id=7840");
        db.update("INSERT INTO engine_usage_binding(binding_id,owner_kind,owner_id,forward_id,user_id,user_tunnel_id,tunnel_id,node_id) "+
                "VALUES ('test-meter','forward',7840,7840,7810,7830,7820,7801)");
        db.update("INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,role,protocol,port,state,meter_epoch,binding_id) "+
                "VALUES(7801,'test-tcp','forward',7840,'forward','tcp',19117,'active',1,'test-meter')");
        db.update("INSERT INTO node_port_reservation(node_id,port,owner_kind,owner_id,reservation_id,phase) VALUES(7801,19117,'forward',7840,'test-op','ACTIVE')");
        sqlSession.clearCache();
    }

    @Test void detachedForwardKeepsItsCleanupUntilFencedAndRetired() throws Exception {
        seedNftListener();
        var commands = new ArrayList<JSONObject>();
        peer(7801,commands).getAttributes().put("nftPlanV1",true);
        var admin = users.getOne(new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<User>().eq("role_id",0).last("LIMIT 1"));
        assertEquals(0,action("forward/force-delete",Map.of("id",7840),admin));
        var types = commands.stream().map(c->c.getString("type")).toList();
        assertTrue(types.containsAll(List.of("NftFenceService","NftRetirePlan")));
        assertNull(intents.operation(7840));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM engine_resource WHERE owner_id=7840",Integer.class));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM node_port_reservation WHERE owner_id=7840",Integer.class));
        assertEquals("SETTLED",db.queryForObject("SELECT settlement_status FROM engine_usage_binding WHERE binding_id='test-meter'",String.class));
    }

    @Test void drainCommitsOnlyAfterGostAcknowledges() throws Exception {
        seedNftListener();
        var commands = new ArrayList<JSONObject>();
        var ws = modernPeer(7801, commands);
        ws.getAttributes().put("nftPlanV1", true);
        var result = nftDeploy.drainNodeToGost(7801);
        assertEquals(0, result.getCode(), result.getMsg());
        var types = commands.stream().map(c -> c.getString("type")).toList();
        assertTrue(types.containsAll(List.of("NftFenceService", "NftRetirePlan", "AddService")), types.toString());
        assertTrue(types.indexOf("NftRetirePlan") < types.indexOf("AddService"));
        assertEquals("gost",db.queryForObject("SELECT effective_engine FROM forward WHERE id=7840",String.class));
        assertEquals(1,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
        assertNull(intents.operation(7840));
        for (JSONObject command : commands) if (command.getString("type").startsWith("Nft")) {
            assertEquals(ws.getId(), command.getString("controlSession"));
            assertTrue(command.getLongValue("issuedAt") > 0);
        }
    }

    @Test void drainRevokedDuringAddKeepsBothCleanupEndpoints() throws Exception {
        seedNftListener();
        var commands = new ArrayList<JSONObject>();
        modernPeer(7801, commands).getAttributes().put("nftPlanV1", true);
        onCommand = cmd -> {
            if ("AddService".equals(cmd.getString("type"))) db.update("UPDATE user_tunnel SET exp_time=1 WHERE id=7830");
        };
        assertNotEquals(0, nftDeploy.drainNodeToGost(7801).getCode());
        assertEquals("DRAINING", db.queryForObject("SELECT nft_admin_state FROM node WHERE id=7801",String.class));
        assertNotNull(intents.operation(7840));
        assertTrue(commands.stream().anyMatch(c -> "DeleteService".equals(c.getString("type"))));
        pauses.pausePending(7840);
        assertNull(intents.operation(7840));
        assertEquals(0,db.queryForObject("SELECT status FROM forward WHERE id=7840",Integer.class));
    }

    @Test void staleHandshakeCannotOverwriteCurrentCapability() throws Exception {
        var old = peer(7801, new ArrayList<>());
        var current = peer(7801, new ArrayList<>());
        var report = JSONObject.of("nodeId",7801,"state","LIMITED","activeVerified",true,"capabilityRevision",5);
        assertNotNull(WebSocketServer.recordCapability(7801L, current.getId(), report, nodes, capabilities, true));
        report.put("state","READY");
        assertNull(WebSocketServer.recordCapability(7801L, old.getId(), report, nodes, capabilities, true));
        assertEquals("LIMITED", JSONObject.parseObject(db.queryForObject(
                "SELECT nft_capability_json FROM node WHERE id=7801",String.class)).getString("state"));
    }

    @Resource com.admin.service.nft.EngineEligibilityService nftEligibility;

    @Test void ordinaryGrantUsesNodePolicyAndKeepsQuotaChecks() throws Exception {
        // Use the normal grant defaults, without a separate accounting permission.
        db.update("UPDATE tunnel SET type=1,tcp_listen_addr='0.0.0.0',udp_listen_addr='0.0.0.0' WHERE id=7820");
        var session = peer(7801, new ArrayList<>());
        session.getAttributes().put("nftPlanV1", true);
        var features = new JSONObject();
        for (String flag : List.of("ipv4", "ipv4Forwarding", "nat", "namedCounter", "timedSet", "ctMark",
                "directionMatch", "fibLocal", "concatMap", "objRefMap", "vmap")) features.put(flag, true);
        capabilities.updateFromNode(7801, session.getId(),
                JSONObject.of("state", "READY", "activeVerified", true, "features", features));
        var dto = new com.admin.common.dto.ForwardDto();
        dto.setTunnelId(7820);
        dto.setRemoteAddr("192.0.2.1:80");
        var disabled = nftEligibility.preflightForward(dto, 7810, 1, null);
        assertTrue(disabled.getErrorCodes().contains("NODE_NOT_READY"), disabled.getReasons().toString());

        db.update("UPDATE node SET nft_enabled=1 WHERE id=7801");
        sqlSession.clearCache();
        var allowed = nftEligibility.preflightForward(dto, 7810, 1, null);
        assertTrue(allowed.isEligible(), allowed.getReasons().toString());
        assertEquals("入口 IP 报文字节（含协议头）", allowed.getBillingBasis());
        assertNull(allowed.getAffectedNodes().get(0).getListenIp());
        assertNull(allowed.getAffectedNodes().get(0).getNodeId());

        db.update("UPDATE user_tunnel SET in_flow=1073741824 WHERE id=7830");
        var exhausted = nftEligibility.preflightForward(dto, 7810, 1, null);
        assertFalse(exhausted.isEligible());
        assertTrue(exhausted.getAffectedNodes().isEmpty());
    }

    @Test void expiredGrantFailsBeforeNodeDetailsAreReturned() {
        seedNftListener();
        db.update("UPDATE user_tunnel SET exp_time=1 WHERE id=7830");
        var dto = new com.admin.common.dto.ForwardDto();
        dto.setTunnelId(7820);
        dto.setRemoteAddr("192.0.2.1:80");
        var check = nftEligibility.preflightForward(dto, 7810, 1, 7840L);
        assertFalse(check.isEligible());
        assertTrue(check.getReasons().stream().anyMatch(r -> r.contains("过期")), check.getReasons().toString());
        assertTrue(check.getAffectedNodes().isEmpty());
    }

    @Test void renewalCannotOutliveGrant() throws Exception {
        seedNftListener();
        var commands = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        peer(7801,commands).getAttributes().put("nftPlanV1",true);
        long expiry = System.currentTimeMillis()+5000;
        db.update("UPDATE user_tunnel SET exp_time=? WHERE id=7830",expiry);
        leaseScheduler.renewActiveLeases();
        for(int i=0; i<100 && commands.isEmpty(); i++) Thread.sleep(20);
        assertFalse(commands.isEmpty());
        assertEquals("NftRenewLease",commands.get(0).getString("type"));
        assertEquals(expiry,commands.get(0).getJSONObject("data").getLongValue("leaseUntil"));
    }

    @Test void bindingRemainsBillableUntilLastResourceIsRetired() {
        seedNftListener();
        nftAccounting.freezeBinding("test-meter");
        String query = "SELECT settlement_status FROM engine_usage_binding WHERE binding_id='test-meter'";
        nftAccounting.settleRetiredBindings(List.of("test-meter"));
        assertEquals("FROZEN", db.queryForObject(query, String.class));
        db.update("DELETE FROM engine_resource WHERE binding_id='test-meter'");
        nftAccounting.settleRetiredBindings(List.of("test-meter"));
        assertEquals("SETTLED", db.queryForObject(query, String.class));
    }

    @Test void firstRecoveredGapMustMatchZeroAndNextIncrementIsCountedOnce() {
        seedNftListener();
        var sample = JSONObject.of("nodeId",7801,"resourceId","test-tcp","bindingId","test-meter","instanceId","instance-1");
        sample.putAll(Map.of("meterEpoch",1,"policyEpoch",1,"seq",1,"rawD","999","rawU","0",
                "sampledAt",System.currentTimeMillis(),"meterBasis","nft_ip_bytes","counterGap",true,"counterRecovered",true));
        sample.put("digest", org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                com.admin.service.nft.EngineAccountingService.class, "usageDigest", sample));
        assertNotEquals(0, nftAccounting.processUsageV2(7801, sample).getCode());
        for (int seq=1; seq<=2; seq++) {
            sample.put("seq",seq);
            sample.put("rawD",seq==1 ? "0" : "41");
            sample.put("counterGap",seq==1);
            sample.put("digest", org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                    com.admin.service.nft.EngineAccountingService.class, "usageDigest", sample));
            assertEquals(0, nftAccounting.processUsageV2(7801, sample).getCode());
            assertEquals(0, nftAccounting.processUsageV2(7801, sample).getCode());
        }
        assertEquals(41L, db.queryForObject("SELECT charged_d FROM engine_usage_cursor WHERE binding_id='test-meter'", Long.class));
        assertEquals(0, db.queryForObject("SELECT meter_blocked FROM engine_resource WHERE binding_id='test-meter'", Integer.class));
    }

    @Test void meterCannotAdvanceFromAnotherInstance() {
        seedNftListener();
        for (int seq=1;seq<=2;seq++) {
            var sample=JSONObject.of("nodeId",7801,"resourceId","test-tcp","bindingId","test-meter","instanceId","instance-"+seq);
            sample.putAll(Map.of("meterEpoch",1,"policyEpoch",1,"seq",seq,"rawD",String.valueOf(100*seq),
                    "rawU","0","sampledAt",System.currentTimeMillis(),"meterBasis","nft_ip_bytes"));
            sample.put("digest",org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                    com.admin.service.nft.EngineAccountingService.class,"usageDigest",sample));
            assertEquals(seq==1,nftAccounting.processUsageV2(7801,sample).getCode()==0);
        }
        assertEquals("instance-1",db.queryForObject("SELECT instance_id FROM engine_usage_cursor WHERE node_id=7801",String.class));
        assertEquals(1,db.queryForObject("SELECT last_seq FROM engine_usage_cursor WHERE node_id=7801",Integer.class));
        assertEquals(1,db.queryForObject("SELECT meter_blocked FROM engine_resource WHERE resource_id='test-tcp'",Integer.class));
    }

    @Resource com.admin.service.nft.EngineDeploymentService nftDeploy;

    @Test void pairSwitchKeepsFullCommandIdentityWhenAckIsInconclusive() throws Exception {
        var chain=new com.admin.entity.ForwardChain();
        chain.setId(7850L);
        chain.setStatus(1);
        chain.setDesiredRev(2L);
        chain.setConfirmedRev(2L);
        chain.setPolicyEpoch(1L);
        var node=new com.admin.entity.Node();
        node.setId(7801L);
        node.setServerIp("192.0.2.1");
        db.update("UPDATE node SET server_ip=?, nft_local_ip='10.1.0.2' WHERE id=7801", node.getServerIp());
        var items=new ArrayList<JSONObject>();
        for (String proto:List.of("tcp","udp")) {
            String rid="ch-7850-entry-"+proto+"-g2";
            items.add(JSONObject.of("resourceId",rid, "listen", Map.of("ip","10.1.0.2","port",19139), "snat","10.1.0.2"));
            db.update("INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,role,protocol,port,state,generation,policy_epoch,op_id) "+
                    "VALUES (7801,?,'chain',7850,'entry',?,19139,'active',2,1,'test-switch')",rid,proto);
        }
        db.update("INSERT INTO engine_operation(op_id,owner_kind,owner_id,rev,operation_kind,phase,new_plan) "+
                "VALUES('test-switch','chain',7850,2,'create','CONFIRMED',?)",JSONObject.of("nodePlanItems",Map.of("7801",items)).toJSONString());
        var commands=new ArrayList<JSONObject>();
        var socket=peer(7801,commands);
        socket.getAttributes().put("nftPlanV1",true);
        var report=JSONObject.of("instanceId","lab","bootId","boot","netns","ns",
                "localAddresses",List.of("10.1.0.3","172.17.0.1"));
        capabilities.updateFromNode(7801,socket.getId(),report);
        assertNotEquals(0,nftDeploy.updateChainEntryNextHop(chain,node,"192.0.2.7",19141).getCode());
        assertTrue(commands.isEmpty(), "a missing bound address must block the switch before any RPC");
        report.put("localAddresses",List.of("10.1.0.2","172.17.0.1"));
        capabilities.updateFromNode(7801,socket.getId(),report);
        inspectTarget="192.0.2.8:19141";
        assertNotEquals(0,nftDeploy.updateChainEntryNextHop(chain,node,"192.0.2.7",19141).getCode());
        assertEquals(2,commands.size());
        var payload=commands.get(0).getJSONObject("data");
        assertTrue(payload.getString("commandId").startsWith("switch-"));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM engine_operation_command WHERE op_id='test-switch' "+
                "AND command_id=? AND step_id=? AND phase='APPLY_UNCONFIRMED'",Integer.class,payload.getString("commandId"),payload.getString("stepId")));
        assertEquals(2,db.queryForObject("SELECT COUNT(*) FROM engine_resource WHERE owner_id=7850 AND target_json IS NULL",Integer.class));
        // A second request loses the same ACK, but both live kernel rows
        // now confirm the destination and the remaining lease.
        inspectTarget="192.0.2.7:19141";
        assertEquals(0,nftDeploy.updateChainEntryNextHop(chain,node,"192.0.2.7",19141).getCode());
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM engine_operation_command WHERE op_id='test-switch' "+
                "AND phase='CONFIRMED'",Integer.class));
        assertEquals(2,db.queryForObject("SELECT COUNT(*) FROM engine_resource WHERE owner_id=7850 AND target_json LIKE '%19141%' "+
                "AND lease_until BETWEEN ? AND ?",Integer.class,System.currentTimeMillis(),System.currentTimeMillis()+35000L));
    }

    @Test void unresolvedCounterGapBlocksRenewalWithoutCharging() {
        seedNftListener();
        var sample=JSONObject.of("nodeId",7801,"resourceId","test-tcp","bindingId","test-meter","instanceId","instance-1");
        sample.putAll(Map.of("meterEpoch",1,"policyEpoch",1,"seq",1,"rawD","123","rawU","0","sampledAt",System.currentTimeMillis(),
                "meterBasis","nft_ip_bytes","counterGap",true));
        sample.put("digest",org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                com.admin.service.nft.EngineAccountingService.class,"usageDigest",sample));
        assertNotEquals(0,nftAccounting.processUsageV2(7801,sample).getCode());
        assertEquals(1,db.queryForObject("SELECT meter_blocked FROM engine_resource WHERE resource_id='test-tcp'",Integer.class));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM engine_usage_cursor WHERE resource_id='test-tcp'",Integer.class));
    }

    @Resource com.admin.service.nft.NodeNftCapabilityRegistry capabilities;
    @Test void onlyCompleteInventoryFromCurrentInstanceTriggersInspection() throws Exception {
        seedNftListener();
        db.update("UPDATE engine_resource SET lease_until=? WHERE resource_id='test-tcp'", System.currentTimeMillis()+30000L);
        var commands=new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        var session=peer(7801,commands);
        session.getAttributes().put("nftPlanV1",true);
        capabilities.updateFromNode(7801,session.getId(),JSONObject.of("instanceId","lab","bootId","boot","netns","ns"));
        var body=JSONObject.of("nftResources",List.of(),"nftInventoryComplete",false,"nftInstanceId","lab");
        nftDeploy.noteInventory(7801,body);
        body.put("nftInventoryComplete",true);
        body.put("nftInstanceId","other");
        nftDeploy.noteInventory(7801,body);
        nftDeploy.reconcileInventory();
        assertTrue(commands.isEmpty());
        body.put("nftInstanceId","lab");
        nftDeploy.noteInventory(7801,body);
        assertTrue(commands.isEmpty());
        nftDeploy.reconcileInventory();
        for (int i=0;i<50 && commands.isEmpty();i++) Thread.sleep(20);
        assertEquals("NftInspectPlan",commands.get(0).getString("type"));
        assertEquals(0L,db.queryForObject("SELECT lease_until FROM engine_resource WHERE resource_id='test-tcp'",Long.class));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM node_port_reservation WHERE owner_id=7840",Integer.class));
    }

    @Test void preparationFailureRollsBackPortBindingAndVersionBeforeSend() {
        var fresh = new org.springframework.transaction.support.TransactionTemplate(transactionManager);
        fresh.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        var outside = new org.springframework.transaction.support.TransactionTemplate(transactionManager);
        outside.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_NOT_SUPPORTED);
        fresh.executeWithoutResult(s -> {
            db.update("INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) "+
                    "VALUES(98720,'preparation',98701,'127.0.0.1',98701,'127.0.0.1',1,1,1,1,1)");
            db.update("INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status) "+
                    "VALUES(98740,1,'admin','preparation',98720,39010,'192.0.2.1:443',1,1,1)");
            db.update("INSERT INTO engine_operation(op_id,owner_kind,owner_id,rev,operation_kind,phase) "+
                    "VALUES('op-fwd-98740-1','forward',98740,1,'create','FAILED')");
        });
        try {
            outside.executeWithoutResult(s -> {
                var f=new com.admin.entity.Forward();
                f.setId(98740L); f.setUserId(1); f.setTunnelId(98720); f.setStatus(1);
                f.setInPort(39010); f.setRemoteAddr("192.0.2.1:443");
                var t=new com.admin.entity.Tunnel();
                t.setId(98720L); t.setInNodeId(98701L); t.setFlow(1);
                t.setTcpListenAddr("[::]"); t.setUdpListenAddr("[::]");
                var n=new com.admin.entity.Node(); n.setId(98701L);
                assertTrue(nftDeploy.deployOrdinaryForward(f,t,n,"create").getMsg().contains("未向节点下发"));
                assertEquals(0L,db.queryForObject("SELECT desired_rev FROM forward WHERE id=98740",Long.class));
                assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM engine_usage_binding WHERE owner_id=98740",Integer.class));
                assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM node_port_reservation WHERE node_id=98701",Integer.class));
            });
        } finally {
            fresh.executeWithoutResult(s -> {
                db.update("DELETE FROM engine_operation WHERE op_id='op-fwd-98740-1'");
                db.update("DELETE FROM engine_owner_floor WHERE owner_kind='forward' AND owner_id=98740");
                db.update("DELETE FROM node_port_reservation WHERE node_id=98701 AND owner_id=98740");
                db.update("DELETE FROM engine_usage_binding WHERE owner_kind='forward' AND owner_id=98740");
                db.update("DELETE FROM forward WHERE id=98740");
                db.update("DELETE FROM tunnel WHERE id=98720");
            });
        }
    }

    @BeforeEach void fixtures() {
        for (int id : List.of(7801,7802,7803)) db.update("INSERT INTO node(id,name,secret,server_ip,port_sta,port_end,created_time,status) VALUES(?, 'fixture',?,'127.0.0.1',1000,65000,1,1)",id,"test-node-"+id);
        db.update("INSERT INTO user(id,user,pwd,role_id,exp_time,flow,flow_reset_time,num,created_time,status) VALUES(7810,'fixture','fixture-only',1,4102444800000,1,1,2,1,1)");
        for (int id : List.of(7820,7821)) db.update("INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) VALUES(?,'fixture',7801,'127.0.0.1',7802,'127.0.0.1',2,1,1,1,1)",id);
        for (int i=0;i<2;i++) {
            db.update("INSERT INTO user_tunnel(id,user_id,tunnel_id,num,flow,flow_reset_time,exp_time,status) VALUES(?,7810,?,2,1,1,4102444800000,1)",7830+i,7820+i);
            db.update("INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status) VALUES(?,7810,'fixture','same-display-name',?,19001,'127.0.0.1:19002',1,1,1)",7840+i,7820+i);
        }
    }

    int report(String name,int node,long d,long u) {
        return flow.uploadFlowData(String.format("{\"n\":\"%s\",\"d\":%d,\"u\":%d}",name,d,u),null,"test-node-"+node).getStatusCodeValue();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
    void naturalExpiryPersistsBothFactsRegardlessOfOrder(boolean grantFirst) {
        long expiry=System.currentTimeMillis()-1;
        db.update("INSERT INTO telegram_config(id,enabled) VALUES(1,1) ON DUPLICATE KEY UPDATE enabled=1");
        db.update("UPDATE user SET exp_time=?,telegram_chat_id='78100',telegram_notify_enabled=1 WHERE id=7810",expiry);
        db.update("UPDATE user_tunnel SET exp_time=? WHERE id=7830",expiry);
        var grant=grants.getById(7830);
        if (grantFirst) pauses.expireGrant(grant,expiry);
        pauses.expireUser(7810,expiry);
        pauses.expireGrant(grant,expiry);
        pauses.expireUser(7810,expiry);
        assertEquals(2,db.queryForObject("SELECT COUNT(*) FROM telegram_reminder_state WHERE user_id=7810 AND natural_expiry=?",Integer.class,expiry));
        assertEquals(2,db.queryForObject("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=7810 AND stage=0 AND status='PENDING'",Integer.class));
    }

    @Test void personalStagesUsePostRolloverBalanceAndActualBilledDelta() {
        long gib=1L<<30;
        db.update("INSERT INTO telegram_config(id,enabled) VALUES(1,1) ON DUPLICATE KEY UPDATE enabled=1");
        db.update("UPDATE user SET flow=6,in_flow=?,telegram_chat_id='78100',telegram_notify_enabled=1,settled_period=200001 WHERE id=7810",5*gib);
        db.update("UPDATE user_tunnel SET flow=8,in_flow=?,settled_period=209901 WHERE id=7830",gib);
        db.update("UPDATE tunnel SET traffic_ratio=2 WHERE id=7820");
        String name="7840_7810_7830_tcp";
        assertEquals(403,report(name,7803,gib,0));
        assertEquals(200,report("fcx_91_7802",7802,gib,0));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=7810",Integer.class));
        assertEquals(200,report(name,7801,2*gib,0));
        assertEquals(4*gib,db.queryForObject("SELECT in_flow FROM user WHERE id=7810",Long.class));
        assertEquals(5*gib,db.queryForObject("SELECT in_flow FROM user_tunnel WHERE id=7830",Long.class));
        assertEquals(3,db.queryForObject("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=7810 AND status='PENDING'",Integer.class));
        db.update("UPDATE user_tunnel SET settled_period=200001 WHERE id=7830");
        assertEquals(200,report(name,7801,gib,0));
        assertEquals(2*gib,db.queryForObject("SELECT in_flow FROM user_tunnel WHERE id=7830",Long.class));
        assertEquals(6*gib,db.queryForObject("SELECT in_flow FROM user WHERE id=7810",Long.class));
        assertEquals(200,report(name,7801,0,0));
        assertEquals(3,db.queryForObject("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=7810 AND status='PENDING'",Integer.class));
    }

    @Test void confirmedReportsChargeOnlyTheirOwnerAndBothEnds() {
        String base="7840_7810_7830";
        assertEquals(200,report(base+"_tcp",7801,5,9));
        assertEquals(200,report(base+"_tls",7802,7,11));
        assertEquals(200,report(base,7801,1,2));
        assertEquals(403,report(base+"_udp",7803,99,1));
        assertEquals(403,report("7840_7810_7831_tcp",7801,99,1));
        assertEquals(403,report("7840_7810_0_tcp",7801,99,1));
        assertEquals(400,report(base+"_tcp",7801,-1,1));
        for (String record:List.of("user WHERE id=7810","forward WHERE id=7840","user_tunnel WHERE id=7830")) {
            assertEquals(13L,db.queryForObject("SELECT in_flow FROM "+record,Long.class));
            assertEquals(22L,db.queryForObject("SELECT out_flow FROM "+record,Long.class));
        }
        assertEquals(0L,db.queryForObject("SELECT in_flow FROM forward WHERE id=7841",Long.class));
    }

    @Test void reachingQuotaMarksAllOwnedRulesAndPreservesCounters() {
        db.update("UPDATE user SET in_flow=1073741823 WHERE id=7810");
        assertEquals(200,report("7840_7810_7830_tcp",7801,1,0));
        assertEquals(List.of(-2,-2),db.queryForList("SELECT status FROM forward WHERE user_id=7810 ORDER BY id",Integer.class));
        assertEquals(1073741824L,db.queryForObject("SELECT in_flow FROM user WHERE id=7810",Long.class));
    }

    @Test void administrativeReadUsesCurrentAccountAndPublicNameStillWorks() throws Exception {
        User account=users.getById(7810);
        String token=JwtUtil.generateToken(account);
        mvc.perform(post("/api/v1/config/list").header("Authorization",token)).andExpect(jsonPath("$.code").value(403));
        users.update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<User>().eq("id",7810).set("role_id",0));
        mvc.perform(post("/api/v1/config/list").header("Authorization",token)).andExpect(jsonPath("$.code").value(401));
        String admin=JwtUtil.generateToken(users.getById(7810));
        mvc.perform(post("/api/v1/config/list").header("Authorization",admin)).andExpect(jsonPath("$.code").value(0));
        users.update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<User>().eq("id",7810).set("status",0));
        mvc.perform(post("/api/v1/config/list").header("Authorization",admin)).andExpect(jsonPath("$.code").value(401));
        mvc.perform(post("/api/v1/config/get").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"app_name\"}")).andExpect(jsonPath("$.code").value(0));
        mvc.perform(post("/api/v1/config/get").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"ip\"}")).andExpect(jsonPath("$.code").value(403));
        mvc.perform(post("/flow/upload").contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isUnauthorized());
        assertFalse(new com.fasterxml.jackson.databind.ObjectMapper().valueToTree(account).has("pwd"));
        assertFalse(com.alibaba.fastjson2.JSON.toJSONString(account).contains("fixture-only"));
        assertFalse(com.alibaba.fastjson2.JSON.parseObject(com.alibaba.fastjson2.JSON.toJSONString(account)).containsKey("pwd"));
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"bracketed", "aliases"})
    void legacyRenamePreservesRowAndListeners(String scenario) throws Exception {
        var frames = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801, frames);
        modernPeer(7802, frames).getAttributes().put("chainMultiTarget", true);
        var form = reviewChainForm("before-rename");
        var admin = users.getById(1);
        boolean aliases = "aliases".equals(scenario);
        String first = aliases ? "[::ffff:192.0.2.41]:7070" : "[2001:db8::41]:7070";
        form.put("remoteAddr", first);
        var created = adminGrant("forward-chain/create", form, admin);
        assertEquals(0, created.getIntValue("code"), created.toString());
        long id = created.getJSONObject("data").getLongValue("id");
        if (aliases) {
            db.update("UPDATE forward_chain SET remote_addr=?,strategy='round' WHERE id=?", first + ",192.0.2.41:07070", id);
        } else {
            db.update("UPDATE forward_chain SET target_host='[2001:db8::41]' WHERE id=?", id);
        }
        var paths = com.alibaba.fastjson2.JSONArray.parseArray(db.queryForObject(
                "SELECT paths_json FROM forward_chain WHERE id=?", String.class, id));
        paths.getJSONObject(0).put("activeTarget", first);
        paths.getJSONObject(0).put("pathPending", true);
        db.update("UPDATE forward_chain SET paths_json=? WHERE id=?", paths.toJSONString(), id);
        sqlSession.clearCache();
        var before = db.queryForMap("SELECT * FROM forward_chain WHERE id=?", id);

        form.put("id", id);
        form.put("name", "after-rename");
        frames.clear();
        assertEquals(0, action("forward-chain/update", form, admin));
        assertTrue(frames.isEmpty(), () -> "Unexpected node operations: " + frames.size());
        before.put("name", "after-rename");
        assertEquals(before, db.queryForMap("SELECT * FROM forward_chain WHERE id=?", id));

        db.update("INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES(?, 'edit', '[]')", id);
        sqlSession.clearCache();
        form.put("name", "blocked-rename");
        assertEquals(202, action("forward-chain/update", form, admin));
        assertTrue(frames.isEmpty());
        assertEquals(before, db.queryForMap("SELECT * FROM forward_chain WHERE id=?", id));
        db.update("DELETE FROM chain_cleanup WHERE chain_id=?", id);
        sqlSession.clearCache();

        String second = "192.0.2.42:7070";
        for (String targets : List.of(first + "," + second, second + "," + first,
                "192.0.2.42:7071," + first, "192.0.2.43:7071," + first)) {
            frames.clear();
            form.put("remoteAddr", targets);
            form.put("strategy", "round");
            assertEquals(0, action("forward-chain/update", form, admin));
            assertTrue(frames.stream().anyMatch(cmd -> "DeleteService".equals(cmd.getString("type"))));
            assertTrue(frames.stream().anyMatch(cmd -> "AddService".equals(cmd.getString("type"))));
            assertEquals(targets, db.queryForObject("SELECT remote_addr FROM forward_chain WHERE id=?", String.class, id));
        }
    }

    @Test
    void renamePreservesConfirmedTargetAndPendingState() throws Exception {
        var frames = new java.util.concurrent.CopyOnWriteArrayList<JSONObject>();
        modernPeer(7801, frames);
        modernPeer(7802, frames).getAttributes().put("chainMultiTarget",true);
        var form=reviewChainForm("review-before");
        String first="alpha.example.:443", previous="beta.example.:443";
        form.put("remoteAddr",first+","+previous);
        form.put("strategy","latency");
        var admin=users.getById(1);
        var created=adminGrant("forward-chain/create",form,admin);
        assertEquals(0,created.getIntValue("code"),created.toString());
        long id=created.getJSONObject("data").getLongValue("id");
        var paths=com.alibaba.fastjson2.JSONArray.parseArray(db.queryForObject("SELECT paths_json FROM forward_chain WHERE id=?",String.class,id));
        paths.getJSONObject(0).put("activeTarget",previous);
        paths.getJSONObject(0).put("pairPending",true);
        db.update("UPDATE forward_chain SET paths_json=? WHERE id=?",paths.toJSONString(),id);
        sqlSession.clearCache();
        frames.clear();
        form.put("id",id);
        form.put("name","review-after");
        assertEquals(0,action("forward-chain/update",form,admin));
        assertTrue(frames.isEmpty());
        assertEquals(paths.toJSONString(),db.queryForObject("SELECT paths_json FROM forward_chain WHERE id=?",String.class,id));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?",Integer.class,id));
        assertEquals("review-after",db.queryForObject("SELECT name FROM forward_chain WHERE id=?",String.class,id));
        form.put("remoteAddr",previous);
        assertEquals(0,action("forward-chain/update",form,admin));
        assertTrue(frames.stream().anyMatch(frame -> "AddService".equals(frame.getString("type"))));
        assertEquals(previous,db.queryForObject("SELECT remote_addr FROM forward_chain WHERE id=?",String.class,id));
    }
}
