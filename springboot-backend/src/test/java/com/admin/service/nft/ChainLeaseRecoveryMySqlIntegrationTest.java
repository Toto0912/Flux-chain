package com.admin.service.nft;

import com.admin.common.utils.AESCrypto;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineOperation;
import com.alibaba.fastjson2.JSONObject;
import com.admin.mapper.EngineOperationMapper;
import com.admin.service.impl.ForwardChainServiceImpl;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext
@Transactional
@EnabledIfEnvironmentVariable(named = "FLUXCHAIN_INTEGRATION_TESTS", matches = "true")
class ChainLeaseRecoveryMySqlIntegrationTest {
    @Resource(name = "myHandler") WebSocketServer sockets;
    @Resource JdbcTemplate db;
    @Resource EngineOperationMapper operations;
    @Resource ForwardChainServiceImpl chains;

    private void stage(long id, String kind) {
        db.update("""
                INSERT INTO forward_chain(id,user_id,name,in_node_id,in_port,target_host,target_port,
                  hops_json,paths_json,endpoint_ports_json,created_time,updated_time,
                  status,protocol,chain_engine,effective_engine,desired_rev,confirmed_rev,policy_epoch)
                VALUES (?,1,'reboot',?,20544,'192.0.2.9',1234,'[]','[]','{}',1,1,1,'udp','nftables','nftables',4,3,8)
                """, id, id);
        db.update("INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES (?,?,'[]')", id,kind);
        db.update("""
                INSERT INTO engine_operation(op_id,owner_kind,owner_id,rev,expected_rev,policy_epoch,operation_kind,phase)
                VALUES (?,'chain',?,4,3,8,'chain_recover','APPLY_UNCONFIRMED')
                """, "op-chain-"+id+"-4",id);
    }

    private String phase(long id) {
        return db.queryForObject("SELECT MAX(kind) FROM chain_cleanup WHERE chain_id=?",String.class,id);
    }

    private WebSocketSession entry(long id, List<JSONObject> requests) throws Exception {
        WebSocketSession ws = mock(WebSocketSession.class);
        String key = "test-recovery-" + id;
        db.update("""
                INSERT INTO node(id,name,secret,server_ip,port_sta,port_end,created_time,status)
                VALUES (?,'recovery',?,'192.0.2.10',1000,65000,1,0)
                """, id, key);
        var crypto = AESCrypto.create(key);
        var attrs = new HashMap<String, Object>(Map.of("id", id, "type", "1", "nodeSecret", key,
                "encryptedCommands", true, "nftPlanV1", true, "nftSessionId", "entry-session"));
        when(ws.getAttributes()).thenReturn(attrs);
        when(ws.getId()).thenReturn("recovery-" + id);
        when(ws.isOpen()).thenReturn(true);
        doAnswer(call -> {
            var msg = JSONObject.parseObject(((TextMessage) call.getArgument(0)).getPayload());
            var cmd = JSONObject.parseObject(crypto.decryptString(msg.getString("data")));
            if ("NftFenceService".equals(cmd.getString("type"))) requests.add(cmd.getJSONObject("data"));
            // An unverified reply must not clear the durable cancellation.
            var reply = JSONObject.of("requestId", cmd.getString("requestId"), "success", false, "message", "busy");
            var frame = JSONObject.of("encrypted", true, "data", crypto.encrypt(reply.toJSONString()));
            sockets.handleTextMessage(ws, new TextMessage(frame.toJSONString()));
            return null;
        }).when(ws).sendMessage(any());
        sockets.afterConnectionEstablished(ws);
        return ws;
    }

    @Test void pauseAndDeletePreemptAnUnknownRecoveryWithoutPublishingTheCandidate() throws Exception {
        for (boolean delete : new boolean[]{false,true}) {
            long id = delete ? 98441 : 98440;
            stage(id, "lease_deploy");
            var requests = new ArrayList<JSONObject>();
            var ws = entry(id, requests);
            try {
                assertEquals("entry-session", WebSocketServer.activeNftSessionId(id));
                assertEquals(202, (delete ? chains.deleteChain(id) : chains.setStatus(id, 0)).getCode());
                // No engine_resource rows yet. The desired generation still needs an immediate fence.
                assertEquals(1, requests.size());
                var req = requests.get(0);
                assertEquals("entry-session", req.getString("sessionId"));
                assertEquals(9L, req.getLongValue("policyEpoch"));
                assertEquals(List.of("ch-" + id + "-entry-tcp-g4", "ch-" + id + "-entry-udp-g4"),
                        req.getJSONArray("resourceIds").toJavaList(String.class));
                assertTrue(req.getBooleanValue("deleteConntrack"));
            } finally {
                sockets.afterConnectionClosed(ws, CloseStatus.NORMAL);
            }
            assertEquals(0, chains.getById(id).getStatus());
            assertEquals(9L, chains.getById(id).getPolicyEpoch());
            assertEquals(delete ? "delete" : "pause", phase(id));
            chains.finishRecoveredChain(id,4);
            assertEquals(delete ? "delete" : "pause", phase(id));
            assertEquals(3L, chains.getById(id).getConfirmedRev());
        }
    }

    @Test void onlyTheConfirmedRevisionCanFinishTheJournal() {
        long id = 98442;
        stage(id,"lease_deploy");
        chains.finishRecoveredChain(id,3);
        chains.finishRecoveredChain(id,4);
        assertEquals("lease_deploy",phase(id));
        db.update("UPDATE forward_chain SET confirmed_rev=4 WHERE id=?",id);
        chains.finishRecoveredChain(id,4);
        assertNull(phase(id));
    }

    @Test void drainTakesOverOnlyAfterUncertainDeploymentHasBeenResolved() {
        long id = 98443;
        stage(id, "lease_deploy");
        assertEquals(202,chains.restoreGost(id,4L).getCode());
        assertEquals("lease_deploy",phase(id));
        assertEquals(1, operations.update(null, new LambdaUpdateWrapper<EngineOperation>()
                .eq(EngineOperation::getOpId, "op-chain-" + id + "-4")
                .set(EngineOperation::getPhase, "FAILED")));
        // The test node is offline. Switching must keep the journal until the fence is verified.
        db.update("""
                INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,role,protocol,port,state)
                VALUES (?,'test-drain-chain','chain',?,'entry','tcp',20544,'paused')
                """,id,id);
        assertEquals(202,chains.restoreGost(id,4L).getCode());
        assertEquals("restore",phase(id));
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?",Integer.class,id));
        assertEquals("nftables",chains.getById(id).getEffectiveEngine());
    }
}
