package com.admin.service.nft;

import com.admin.common.dto.TunnelUpdateDto;
import com.admin.service.TunnelService;
import com.admin.service.ViteConfigService;
import java.math.BigDecimal;
import java.util.*;
import javax.annotation.Resource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.annotation.Transactional;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext
@EnabledIfEnvironmentVariable(named="FLUXCHAIN_INTEGRATION_TESTS",matches="true")
class DomainMySqlIntegrationTest {
    @Resource JdbcTemplate db;
    @Resource TunnelService tunnels;
    @Resource ViteConfigService configs;
    @Resource NftDomainRuntime runtime;
    @Resource com.admin.service.impl.ForwardChainServiceImpl chains;
    @Resource EngineDeploymentService deployments;

    @Test @Transactional void pausedDomainEditRollsBackWithoutOpeningProbesOrWaitingForDns() {
        db.update("""
            INSERT INTO forward_chain(id,user_id,name,in_node_id,in_port,target_host,target_port,remote_addr,protocol,
                probe_mode,hops_json,paths_json,endpoint_ports_json,selected_path_index,created_time,updated_time,
                status,chain_engine,effective_engine,desired_rev,confirmed_rev,policy_epoch)
            VALUES(99841,1,'原链',99801,39104,'game.test',443,'game.test:443','udp','udp_echo',
                '[{"nodeIds":[99802,99803]}]','[{},{}]','{}',1,1,1,0,'nftables','nftables',3,3,4)
            """);
        String previous = com.alibaba.fastjson2.JSON.toJSONString(chains.getById(99841L));
        db.update("INSERT INTO chain_cleanup VALUES(99841,'edit','[]',?)",previous);
        db.update("UPDATE forward_chain SET name='未完成',desired_rev=4,policy_epoch=6 WHERE id=99841");
        chains.reconcileChains();
        var chain = chains.getById(99841L);
        assertEquals("原链",chain.getName());
        assertEquals(0,chain.getStatus());
        assertEquals(1,chain.getSelectedPathIndex());
        assertEquals("[]",chain.getPathsJson());
        assertEquals(4L,chain.getDesiredRev());
        assertEquals(7L,chain.getPolicyEpoch());
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=99841",Integer.class));
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM engine_resource WHERE owner_id=99841",Integer.class));
    }

    @Test @Transactional void genericDrainingLeavesRecoveryExitToItsGenerationAwareWorker() {
        db.update("INSERT INTO chain_cleanup VALUES(99842,'lease_retire','[]',NULL)");
        db.update("""
            INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,role,protocol,port,state,updated_at)
            VALUES(99802,'retry-exit','chain',99842,'exit','tcp',40001,'draining',1),
                  (99802,'ordinary-exit','chain',99843,'exit','tcp',40002,'draining',1)
            """);
        deployments.reconcileDraining();
        assertEquals(1L,db.queryForObject("SELECT updated_at FROM engine_resource WHERE resource_id='retry-exit'",Long.class));
        assertTrue(db.queryForObject("SELECT updated_at FROM engine_resource WHERE resource_id='ordinary-exit'",Long.class)>1);
    }

    @Test @Transactional void conflictingListenerEditNeverQueuesSyncOrChangesRate() {
        db.update("""
            INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status,tcp_listen_addr,udp_listen_addr)
            VALUES(99820,'双栈测试',99801,'192.0.2.3',99801,'192.0.2.3',1,1,1,1,1,'[::]','[::]')
            """);
        db.update("""
            INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status,forward_engine,nft_target_family)
            VALUES(99840,1,'admin','IPv6 游戏',99820,39103,'game.test:443',1,1,1,'nftables',6)
            """);
        var before = db.queryForMap("SELECT * FROM tunnel WHERE id=99820");
        var req = new TunnelUpdateDto();
        req.setId(99820L); req.setFlow(2); req.setName("改名"); req.setTrafficRatio(new BigDecimal("3.0")); req.setProtocol("tcp");
        for (int mask = 1; mask < 4; mask++) {
            req.setTcpListenAddr((mask&1)==0 ? "[::]" : "0.0.0.0");
            req.setUdpListenAddr((mask&2)==0 ? "[::]" : "0.0.0.0");
            var response = tunnels.updateTunnel(req);
            assertNotEquals(0,response.getCode());
            assertTrue(response.getMsg().contains("IPv6 游戏") && response.getMsg().contains((mask&1)!=0 ? "TCP" : "UDP"), response.getMsg());
            assertEquals(before,db.queryForMap("SELECT * FROM tunnel WHERE id=99820"));
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM tunnel_sync WHERE tunnel_id=99820",Integer.class));
        }
    }

    @Test void malformedOrFailedBatchIsAtomic() {
        String key = NftDomainRuntime.INTERVAL;
        var previous = db.queryForList("SELECT value FROM vite_config WHERE name=?", String.class, key);
        try {
            assertEquals(0,configs.updateConfig(key, " 60 ").getCode());
            assertEquals(60,runtime.seconds());
            var changes = new LinkedHashMap<String,String>();
            changes.put(key,"90"); changes.put("fc127_test_long", "x".repeat(256));
            assertNotEquals(0,configs.updateConfigs(changes).getCode());
            assertEquals("60", db.queryForObject("SELECT value FROM vite_config WHERE name=?",String.class,key));
            assertEquals(60,runtime.seconds());
            assertNotEquals(0,configs.updateConfigs(Map.of(key,"3e2","fc127_test","new")).getCode());
            assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM vite_config WHERE name='fc127_test'",Integer.class));
            assertEquals(0,configs.updateConfig(key,"").getCode());
            assertEquals(300,runtime.seconds());
        } finally {
            db.update("DELETE FROM vite_config WHERE name IN (?,'fc127_test','fc127_test_long')",key);
            if (!previous.isEmpty()) configs.updateConfig(key,previous.get(0));
            runtime.reload();
        }
    }
}
