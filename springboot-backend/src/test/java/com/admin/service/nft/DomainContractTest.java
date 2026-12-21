package com.admin.service.nft;

import com.admin.entity.Forward;
import com.admin.entity.Tunnel;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DomainContractTest {
    @Test void resolveFamilyWithoutDNSAndPreserveSlots() {
        var tunnel = new Tunnel();
        tunnel.setTcpListenAddr("[::]");
        var all = ChainPlanCompiler.forwardTargets("Game.Test.:443,other.test:53", tunnel, null);
        assertEquals(4, all.storedFamily());
        assertEquals("game.test", all.items().get(0).get("host"));
        assertEquals("", all.items().get(0).get("ip"));
        assertEquals("T2", all.items().get(1).get("targetId"));
        assertEquals(6, ChainPlanCompiler.forwardTargets("Game.Test.:443", tunnel, 6).family());
        assertEquals(6, ChainPlanCompiler.forwardTargets("game.test:53,[2001:db8::1]:54",tunnel,null).family());
        assertEquals(4, ChainPlanCompiler.forwardTargets("game.test:53,[::ffff:192.0.2.3]:54",tunnel,null).family());
        assertNull(ChainPlanCompiler.forwardTargets("1.1.1.1:53",tunnel,null).storedFamily());
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.forwardTargets("game.test:53",tunnel,5));
        tunnel.setUdpListenAddr("::");
        assertEquals(List.of(6),ChainPlanCompiler.allowedFamilies(tunnel));
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.forwardTargets("game.test:53",tunnel,4));
        tunnel.setTcpListenAddr("0.0.0.0");
        assertTrue(ChainPlanCompiler.allowedFamilies(tunnel).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.forwardTargets("game.test:53",tunnel,null));
    }

    @Test void malformedAndForbiddenNamesNeverBecomeCandidates() {
        assertTrue(ChainPlanCompiler.parseTargets("123-456.Example:443",0).hasDomain());
        for (String invalid : List.of("localhost.:443","A.LOCALHOST:80","127.0.0.11:80","[::1]:80",
                "0.1.1.1:22","1.02.3.4:80","999.999.999.999:123","[fe80::1%eth0]:999","[example.test]:443",
                "123:53","123-456:443","12-34.56:443","a..test:80","a.test..:443","-a.test:80","a.test:+1","*.test:80","game.test:0",
                "a".repeat(64)+".test:80","Example.org.:80,example.org:080","[2001:db8::2]:22,192.0.2.10:22"))
            assertThrows(IllegalArgumentException.class, () -> ChainPlanCompiler.parseTargets(invalid,0),invalid);
    }

    @Test void recoveryKeyDistinguishesFamilyButIgnoresPublicAddressChanges() {
        Forward f = new Forward(); f.setRemoteAddr("game.test:80"); f.setNftTargetFamily(6);
        Tunnel t = new Tunnel();
        String six = EngineLeaseRecoveryService.ruleKey(f,t);
        t.setInIp("203.0.113.8");
        assertEquals(six, EngineLeaseRecoveryService.ruleKey(f,t));
        f.setNftTargetFamily(4);
        assertNotEquals(six, EngineLeaseRecoveryService.ruleKey(f,t));
    }

    @Test void intervalContractAndBoundedReconnectBatch() {
        for (String bad : List.of("-1","0","29","3601","5e2","2.3","00031","9".repeat(256)))
            assertThrows(IllegalArgumentException.class, () -> NftDomainRuntime.normalize(bad));
        for (String value : List.of("", "30", "300", "3600"))
            assertEquals(value, NftDomainRuntime.normalize(" "+value+" "));
        var endpoints = NftDomainRuntime.endpoints(3,443,"192.0.2.5,192.0.2.4","192.0.2.4");
        assertEquals(4,endpoints.size());
        var guards = new ArrayList<NftDomainRuntime.Guard>();
        for (long id = 1; id <= 130; id++)
            guards.add(new NftDomainRuntime.Guard("chain",id,"4",1,true,endpoints));
        var batches = NftDomainRuntime.batches(guards);
        assertEquals(List.of(64,64,2),batches.stream().map(List::size).toList());
        assertEquals(guards,batches.stream().flatMap(List::stream).toList());
    }
}
