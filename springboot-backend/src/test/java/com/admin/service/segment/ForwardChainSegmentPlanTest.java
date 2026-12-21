package com.admin.service.segment;

import static com.admin.service.segment.SegmentRound.Sample;
import static org.junit.jupiter.api.Assertions.*;

import com.admin.common.utils.NftProbeScope;
import com.admin.common.utils.WebSocketServer;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.WebSocketSession;
import static org.mockito.Mockito.*;
import com.admin.common.dto.ForwardChainDto;
import com.admin.entity.ForwardChain;
import com.admin.service.ForwardChainProbeExecutor;
import com.alibaba.fastjson2.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;

class ForwardChainSegmentPlanTest {

    static ForwardChain create(int size, int depth, boolean split) {
        ForwardChain c = new ForwardChain();
        c.setId(7L);
        c.setInNodeId(1L);
        c.setProtocol(split ? "quic" : "tls");
        c.setProbeMode("tcp");
        c.setProbeTimeoutMs(3000);
        c.setStatus(1);
        c.setProbeIntervalMs(300000);
        c.setSwitchThresholdMs(3);
        c.setRemoteAddr("T1:443");
        c.setStrategy("fifo");
        c.setSelectedPathIndex(0);
        var groups = new JSONArray();
        var routes = new JSONArray();
        var ports = new JSONObject();
        var endpoints = new LinkedHashMap<String, JSONObject>();
        int total = 1;
        for (int k = 0; k < depth; k++) {
            var ids = new JSONArray();
            for (int n = 0; n < size; n++) ids.add(2 + k * size + n);
            groups.add(JSONObject.of("nodeIds", ids));
            total *= size;
        }
        for (int i = 0; i < total; i++) {
            var hops = new JSONArray();
            var ids = new ArrayList<Integer>();
            int q = i;
            for (int k = 0; k < depth; k++) {
                ids.add(0, 2 + (depth - k - 1) * size + (q % size));
                q /= size;
            }
            for (int k = 0; k < depth; k++) {
                int id = ids.get(k);
                String label = size == 2
                    ? String.valueOf((char) ('A' + id - 2))
                    : List.of("东京", "西雅图", "波特兰", "芝加哥", "纽约").get(k) +
                    " " +
                    (char) ('A' + k) +
                    (((id - 2) % size) + 1);
                var hop = JSONObject.of("nodeId", id, "nodeName", label, "host", "192.0.2." + id, "port", 20000 + id);
                if (split) {
                    var suffix = ids.subList(k, depth);
                    String key = String.join("_", suffix.stream().map(String::valueOf).toList());
                    var ep = endpoints.computeIfAbsent(key, x ->
                        JSONObject.of(
                            "nodeId",
                            id,
                            "suffixKey",
                            x,
                            "name",
                            "fcx_7_" + x,
                            "port",
                            31001 + endpoints.size(),
                            "stunPort",
                            40001 + endpoints.size()
                        )
                    );
                    ep.put("suffixNodeIds", suffix);
                    hop.put("port", ep.get("port"));
                    if (k == 0) hop.put("stunPort", ep.get("stunPort"));
                    hop.put("endpointName", ep.get("name"));
                    hop.put("suffixKey", key);
                } else ports.put("" + id, 20000 + id);
                hops.add(hop);
            }
            routes.add(JSONObject.of("name", "fcroute_7_" + i, "hops", hops));
        }
        if (split) {
            ports.put("format", 2);
            ports.put("endpoints", endpoints.values());
        }
        c.setHopsJson(groups.toJSONString());
        c.setPathsJson(routes.toJSONString());
        c.setEndpointPortsJson(ports.toJSONString());
        return c;
    }

    static Sample sample(double ms) {
        return new Sample(
            ms >= 0 ? "UP" : ms == -1 ? "DOWN" : "UNKNOWN",
            ms >= 0 ? ms : null,
            "LOCAL_ACK",
            ms >= 0 ? null : ms == -1 ? "PROBE_TIMEOUT" : "BUSY",
            false,
            System.currentTimeMillis()
        );
    }

    static void fill(SegmentRound r, double... values) {
        r.samples = new LinkedHashMap<>();
        for (var e : r.graph.edges.values())
            r.samples.put(e.edgeId(), sample(values[r.samples.size() % values.length]));
    }

    static JSONObject snapshot(SegmentStore store, SegmentRound r, String reason) {
        store.publish(r, r.chain, reason);
        store.finish(r);
        return (JSONObject) store.read(r.chain, null, null, null, null, null).getData();
    }

    @Test
    @SuppressWarnings("unchecked")
    void domainSwapInvalidatesLateResultsAndKeepsConfirmedPath() {
        var chain = create(2, 2, true);
        chain.setChainEngine("nftables");
        chain.setEffectiveEngine("nftables");
        chain.setConfirmedRev(3L);
        chain.setPolicyEpoch(5L);
        chain.setProtocol("udp");
        chain.setProbeMode("udp_echo");
        chain.setRemoteAddr("Game.Test.:443,game.test:8443,alt.test:443");
        var store = new SegmentStore();
        var session = mock(WebSocketSession.class);
        var attributes = new ConcurrentHashMap<String, Object>();
        for (var key : List.of("encryptedCommands","chainSegmentProbeV1","segment_udp","targetProbe","localAck","nftProbeV1"))
            attributes.put(key, true);
        when(session.getAttributes()).thenReturn(attributes);
        when(session.isOpen()).thenReturn(true);
        when(session.getId()).thenReturn("exit-4");
        var sessions = (Map<Long,WebSocketSession>) ReflectionTestUtils.getField(WebSocketServer.class, "nodeSessions");
        var saved = sessions.put(4L,session);
        try {
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T1","1","7:3:T2","1","7:3:T3","5"));
            var stamp = NftProbeScope.capture(chain, 4, "GAME.test", 0, true);
            assertEquals(List.of("T1","T2"), stamp.ids());
            assertEquals(List.of("T2"), NftProbeScope.capture(chain,4,"game.test",8443,false).ids());
            assertEquals(1L, stamp.version());
            var round = store.start(chain, "E");
            assertTrue(round.stillValid());
            assertTrue(round.stamps.containsValue(stamp));
            fill(round, 8);
            var previous = snapshot(store, round, "TEST");
            assertNotNull(previous.getString("snapshotId"));
            var late = store.start(chain, "E");
            fill(late, 2);
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T1","2","7:3:T2","2"));
            assertFalse(stamp.current());
            assertFalse(late.stillValid());
            var waiting = snapshot(store, late, "TEST");
            assertTrue(waiting.getBooleanValue("dnsRefreshing"));
            assertEquals(previous.getJSONArray("confirmedNodes"), waiting.getJSONArray("confirmedNodes"));
            assertFalse(waiting.containsKey("snapshotId"));
            assertNotNull(waiting.getJSONArray("edges"));
            var obsolete = round.stamps.entrySet().stream().filter(e -> e.getValue().equals(stamp))
                    .map(Map.Entry::getKey).findFirst().orElseThrow();
            assertTrue(waiting.getJSONArray("samples").toJavaList(JSONObject.class).stream().noneMatch(row ->
                    obsolete.equals(row.getString("edgeId"))));
            assertEquals(previous.getJSONArray("samples").size()-1,waiting.getJSONArray("samples").size());
            assertFalse(waiting.getJSONObject("selected").containsKey("measuredMs"));
            assertNotEquals(0, store.read(chain, null, previous.getString("snapshotId"),null,0,null).getCode());
            assertTrue(store.needsFirstRound(chain));
            var retry = store.start(chain, "E");
            assertTrue(retry.stillValid());
            fill(retry, 4);
            var next = snapshot(store, retry, "TEST");
            assertNotNull(next.getString("snapshotId"));
            assertNotEquals(previous.getString("snapshotId"), next.getString("snapshotId"));
            assertFalse(store.needsFirstRound(chain));
            assertEquals(5L, NftProbeScope.capture(chain,4,"alt.test",0,true).version());
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T1","3","7:3:T2","2"));
            var unequal = NftProbeScope.capture(chain,4,"game.test",19302,true);
            assertTrue(unequal.current());
            assertEquals(List.of(3L,2L), unequal.versions());
            var request = NftProbeScope.request(chain,unequal,4,"exit",true);
            assertTrue(unequal.confirms(JSON.parseObject(request.toJSONString())));
            assertFalse(unequal.confirms(JSONObject.of("addressVersion",3)));
            assertFalse(unequal.confirms(JSONObject.of("addressVersion",3,"addressVersions",List.of(3,3))));
            var skew = store.start(chain, "E");
            fill(skew, 4);
            snapshot(store,skew,"TEST");
            assertFalse(store.needsFirstRound(chain));
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T2","4"));
            assertFalse(unequal.current());
            assertTrue(store.needsFirstRound(chain));
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T2",""));
            var unknown = NftProbeScope.capture(chain,4,"game.test",19302,true);
            assertFalse(unknown.current());
            assertFalse(unknown.changed());
            assertFalse(unknown.confirms(JSONObject.of("addressVersion",0)));
            ReflectionTestUtils.invokeMethod(WebSocketServer.class, "receiveDomainVersions", session,
                    JSONObject.of("7:3:T2","5"));
            assertTrue(unknown.changed());
        } finally {
            if (saved != null) sessions.put(4L,saved);
            else sessions.remove(4L,session);
        }
    }

    @Test
    void f1AndFailure() throws Exception {
        try (var exec = new ForwardChainProbeExecutor()) {
            var c = create(2, 2, false);
            var store = new SegmentStore();
            for (boolean failure : List.of(false, true)) {
                c.setSelectedPathIndex(2);
                var r = store.start(c, "入口 E");
                assertFalse(r.graph.invalid);
                assertEquals(6, r.graph.vertices.size());
                assertEquals(8, r.graph.edges.size());
                fill(r, -1, 92.1, 3.1, 89.6, 13.2, 12.4, failure ? -1 : 96.3, 90.5);
                var v = r.verifier = new RouteVerifier(r, 2, null);
                assertNull(v.estimates.get(new RouteVerifier.Pair(0, 0)).ms());
                if (!failure) assertEquals(111.8, v.estimates.get(v.current).ms(), .001);
                assertEquals(116.1, v.estimates.get(new RouteVerifier.Pair(3, 0)).ms(), .001);
                v.verify(exec, p -> reading(p.path() == 3 ? 124.2 : p.path() == 2 && !failure ? 118.6 : -1));
                assertEquals(failure ? 3 : 2, v.winner.path());
                c.setSelectedPathIndex(v.winner.path());
                JSONObject d = snapshot(store, r, failure ? "SWITCHED_FAILURE" : "KEPT_THRESHOLD");
                assertEquals(failure ? 124.2 : 118.6, d.getJSONObject("selected").getDoubleValue("measuredMs"));
                Files.writeString(Path.of("target", failure ? "F1-B.json" : "F1.json"), d.toJSONString());
            }
        }
    }

    static RouteVerifier.Reading reading(double ms) {
        return new RouteVerifier.Reading(ms < 0 ? "DOWN" : "UP", ms < 0 ? null : ms, System.currentTimeMillis());
    }

    @Test
    void inboundAndUnknown() {
        var store = new SegmentStore();
        for (int status : List.of(1, -1, -2)) {
            var c = create(2, 2, false);
            var r = store.start(c, "E");
            fill(r, -1, -1, 2, -1, 2, 3, -1, status);
            var d = snapshot(store, r, "TEST");
            assertEquals(
                status == 1 ? "SOME_UP" : status == -1 ? "ALL_DOWN" : "INDETERMINATE",
                d.getJSONArray("hops").getJSONObject(1).getString("inboundStatus")
            );
        }
        var c = create(2, 2, false);
        var r = store.start(c, "E");
        fill(r, 1, 1, -1, 1, -1, 1, 1, 1);
        assertTrue(
            new RouteVerifier(r, 0, null)
                .estimates.values()
                .stream()
                .allMatch(s -> s.ms() == null)
        );
        for (var h : snapshot(store, r, "TEST").getJSONArray("hops").toJavaList(JSONObject.class))
            assertEquals("SOME_UP", h.getString("inboundStatus"));
    }

    @Test
    void physicalAndAuxiliaryPorts() {
        var c = create(2, 2, true);
        var store = new SegmentStore();
        var r = store.start(c, "E");
        assertFalse(r.graph.invalid);
        fill(r, 1);
        r.samples.put("e0", sample(-1));
        r.samples.put("e3", sample(8));
        assertEquals(10, r.graph.edges.size());
        var estimates = new RouteVerifier(r, 0, null).estimates;
        assertNull(estimates.get(new RouteVerifier.Pair(0, 0)).ms());
        assertEquals(10, estimates.get(new RouteVerifier.Pair(1, 0)).ms());
        var first = snapshot(store, r, "TEST").getJSONArray("edges").getJSONObject(0);
        assertEquals(2, first.getIntValue("expectedCount"));
        assertEquals(1, first.getIntValue("upCount"));
        c.setProtocol("udp");
        c.setProbeMode("udp_echo");
        var aux = store.start(c, "E");
        assertFalse(aux.graph.invalid);
        assertEquals(8, aux.graph.edges.size());
        assertEquals(40002, aux.graph.edges.get("e1").endpoint().port());
        fill(aux, -1);
        assertEquals(
            "INDETERMINATE",
            snapshot(store, aux, "TEST").getJSONArray("hops").getJSONObject(0).getString("inboundStatus")
        );
        c.setEndpointPortsJson("{}");
        assertTrue(new ChainProbePlanner(c, "E").invalid);
    }

    private static ForwardChain udp(String mode) {
        var c = create(2, 2, true);
        c.setProtocol("udp");
        c.setProbeMode(mode);
        return c;
    }

    @Test
    void localUdpSharesOneSamplePerDirectedEdgeOnly() {
        for (String mode : List.of("udp_echo", "udp_stun")) {
            var c = udp(mode);
            String routes = c.getPathsJson(), ports = c.getEndpointPortsJson();
            var store = new SegmentStore();
            for (int current : List.of(0, 3)) {
                c.setSelectedPathIndex(current);
                var r = store.start(c, "E");
                var g = r.graph;
                assertFalse(g.invalid);
                assertEquals(8, g.edges.size());
                var bc = g.paths.get(2).links();
                var bd = g.paths.get(3).links();
                assertEquals(bc.get(0), bd.get(0));
                assertNotEquals(bc.get(1), bd.get(1));
                assertEquals(current == 3 ? 40006 : 40005, g.edges.get(bc.get(0)).endpoint().port());
                assertEquals(current == 3, g.borrowsUdp(2, bc.get(0)));
                assertEquals(current != 3, g.borrowsUdp(3, bd.get(0)));
                fill(r, 1);
                r.samples.put(bc.get(0), sample(10));
                r.samples.put(bd.get(1), sample(5));
                var v = new RouteVerifier(r, current, null);
                assertEquals(12, v.estimates.get(new RouteVerifier.Pair(2, 0)).ms());
                assertEquals(16, v.estimates.get(new RouteVerifier.Pair(3, 0)).ms());
                var d = snapshot(store, r, "TEST");
                var incoming = d.getJSONArray("samples").toJavaList(JSONObject.class).stream()
                    .filter(s -> "E-N3".equals(s.getString("logicalEdgeId"))).toList();
                assertEquals(1, incoming.size());
                assertTrue(incoming.get(0).getBooleanValue("shared"));
                assertEquals(8, d.getIntValue("sampleCount"));
                assertEquals(routes, c.getPathsJson());
                assertEquals(ports, c.getEndpointPortsJson());
            }
            var quic = create(2, 2, true);
            quic.setProbeMode(mode);
            assertEquals(10, new ChainProbePlanner(quic, "E").edges.size());
        }
        assertEquals(10, new ChainProbePlanner(udp("tcp"), "E").edges.size());
        var c = udp("udp_echo");
        c.setRemoteAddr("a.test:80,a.test:443,b.test:443");
        var g = new ChainProbePlanner(c, "E");
        assertEquals(2, g.targets.size());
        assertEquals(10, g.edges.size());
        // An invalid non-representative listener must still invalidate the deployment.
        var routes = JSON.parseArray(c.getPathsJson());
        routes.getJSONObject(1).getJSONArray("hops").getJSONObject(0).put("stunPort", 0);
        c.setPathsJson(routes.toJSONString());
        assertTrue(new ChainProbePlanner(c, "E").invalid);
    }

    @Test
    void udpLocalFailureDoesNotEliminateAnUnmeasuredPort() throws Exception {
        try (var exec = new ForwardChainProbeExecutor()) {
            for (int status : List.of(-1, -2)) {
                var c = udp("udp_stun");
                var store = new SegmentStore();
                var r = store.start(c, "E");
                fill(r, 1);
                String shared = r.graph.paths.get(2).links().get(0);
                r.samples.put(shared, status == -1 ? sample(-1) : Sample.unknown("PREPARE_UNAVAILABLE"));
                var v = r.verifier = new RouteVerifier(r, 0, null);
                assertEquals(status == -1 ? "DOWN" : "UNKNOWN", v.estimates.get(new RouteVerifier.Pair(2, 0)).state());
                assertEquals("UNKNOWN", v.estimates.get(new RouteVerifier.Pair(3, 0)).state());
                v.verify(exec, p -> reading(p.path() == 3 ? 5 : 30));
                assertEquals(3, v.winner.path());
                assertFalse(v.conflict);
                c.setSelectedPathIndex(3);
                var d = snapshot(store, r, "SWITCHED");
                assertFalse(d.getJSONArray("warnings").contains("分段与整链结果不一致"));
                var selected = d.getJSONObject("selected");
                assertEquals(5, selected.getDouble("measuredMs"));
                assertNull(selected.getDouble("estimatedMs"));
                assertTrue(selected.getJSONArray("borrowedEdgeIds").contains(shared));
                if (status == -1) Files.writeString(Path.of("target", "F1-UDP.json"), d.toJSONString());
                var next = store.start(c, "E");
                assertEquals(40006, next.graph.edges.get(shared).endpoint().port());
                assertFalse(next.graph.borrowsUdp(3, shared));
                assertTrue(next.samples.isEmpty());
                store.finish(next);
            }
        }
    }

    @Test
    void udpFallbackRespectsTargetStrategies() throws Exception {
        var c = udp("udp_echo");
        c.setRemoteAddr("a.test:443,b.test:443");
        var r = new SegmentRound(c, "E", "deployment", 1);
        fill(r, 1);
        r.samples.put(r.graph.paths.get(2).links().get(0), sample(-1));
        try (var exec = new ForwardChainProbeExecutor()) {
            var fifo = new RouteVerifier(r, 0, null);
            fifo.verify(exec, p -> reading(p.path() == 3 ? 5 : 30));
            assertEquals(new RouteVerifier.Pair(3, 0), fifo.winner);
            assertTrue(fifo.checked.keySet().stream().allMatch(p -> p.target() == 0));
            c.setStrategy("latency");
            var pairs = new RouteVerifier(r, 0, null);
            pairs.verify(exec, p -> reading(p.path() == 3 && p.target() == 1 ? 5 : 30));
            assertEquals(new RouteVerifier.Pair(3, 1), pairs.winner);
            c.setStrategy("round");
            var coverage = new RouteVerifier(r, 0, null);
            coverage.verify(exec, p -> reading(p.path() == 3 ? (p.target() == 1 ? -1 : 5) : 30));
            assertEquals(0, coverage.winner.path());
            assertEquals(8, coverage.checked.size());
        }
    }

    @Test
    void udpSharingDistinguishesPortsAtIntermediateHops() {
        // Two different upstream paths can use the very same downstream listener.
        var deep = create(2, 3, true);
        deep.setProtocol("udp");
        deep.setProbeMode("udp_stun");
        deep.setSelectedPathIndex(5);
        var g = new ChainProbePlanner(deep, "E");
        assertFalse(g.invalid);
        var shared = g.paths.get(5).links().get(1);
        assertEquals("4_7", g.edges.get(shared).suffix());
        assertEquals(shared, g.paths.get(4).links().get(1));
        assertTrue(g.borrowsUdp(4, shared));
        assertFalse(g.borrowsUdp(5, shared));
        assertEquals(g.paths.get(1).links().get(2), g.paths.get(5).links().get(2));
        assertFalse(g.sharedUdp(g.paths.get(5).links().get(2)));
    }

    @Test
    void udpWholePathFailureExpandsChecksWithoutRepeats() throws Exception {
        var c = udp("udp_echo");
        var r = new SegmentRound(c, "E", "deployment", 1);
        fill(r, 1);
        try (var exec = new ForwardChainProbeExecutor()) {
            var normal = new RouteVerifier(r, 0, null);
            normal.verify(exec, p -> reading(30));
            assertEquals(3, normal.checked.size());
            var v = new RouteVerifier(r, 0, null);
            var probes = new AtomicInteger();
            v.verify(exec, p -> {
                probes.incrementAndGet();
                return reading(p.path() == 1 ? -1 : p.path() == 3 ? 5 : 30);
            });
            assertEquals(4, probes.get());
            assertEquals(4, v.checked.size());
            assertEquals(3, v.winner.path());
            r.samples.put(r.graph.paths.get(0).links().get(0), sample(-1));
            var failover = new RouteVerifier(r, 0, null);
            failover.verify(exec, p -> reading(p.path() == 0 ? -1 : p.path() == 1 ? 5 : 30));
            assertEquals(1, failover.winner.path());
            var incomplete = new RouteVerifier(r, 0, null);
            incomplete.verify(exec, p -> p.path() == 1 ? null : reading(30));
            assertTrue(incomplete.uncertain);
            assertEquals(0, incomplete.winner.path());
        }
    }

    @Test
    void invalidReadingsAndTargetKeys() {
        for (Object n : new Object[] { null, -1, 0, Double.NaN, Double.POSITIVE_INFINITY, "99" }) {
            var result = Sample.parse(JSONObject.of("phase", "LOCAL_ACK", "state", "UP", "latencyMs", n));
            assertEquals(Objects.equals(n, 0) ? "UP" : "UNKNOWN", result.state());
        }
        var c = create(2, 2, false);
        c.setRemoteAddr("Example.org:443,example.org:443,EXAMPLE.org:80,[::ffff:192.0.2.2]:88,192.0.2.2:88");
        assertEquals(3, new ChainProbePlanner(c, "E").targets.size());
        c.setProbeMode("udp_echo");
        assertEquals(2, new ChainProbePlanner(c, "E").targets.size());
        c.setProbeMode("udp_stun");
        assertEquals(1, new ChainProbePlanner(c, "E").targets.size());
    }

    @Test
    void sparseSelectionAndThreshold() throws Exception {
        var c = create(2, 2, false);
        c.setSwitchThresholdMs(5);
        var r = new SegmentRound(c, "E", "d", 1);
        fill(r, 1);
        try (var exec = new ForwardChainProbeExecutor()) {
            for (double ms : List.of(95d, 94.9)) {
                var v = new RouteVerifier(r, 0, null);
                v.verify(exec, p -> reading(p.path() == 0 ? 100 : p.path() == 2 ? ms : -1));
                assertEquals(ms == 95 ? 0 : 2, v.winner.path());
                assertEquals(3, v.checked.size());
            }
            var v = new RouteVerifier(r, 0, null);
            v.verify(exec, p -> reading(p.path() == 3 ? 100 : -1));
            assertEquals(3, v.winner.path());
            assertEquals(4, v.checked.size());
            r.samples.put("e0", sample(-1));
            v = new RouteVerifier(r, 0, null);
            v.verify(exec, p -> reading(p.path() == 0 ? 100 : 5));
            assertTrue(v.conflict);
            assertEquals(0, v.winner.path());
            v = new RouteVerifier(r, 0, null);
            v.verify(exec, p -> null);
            assertTrue(v.uncertain);
            assertEquals(0, v.winner.path());
        }
    }

    @Test
    void controlRoundRecordsShortlistMiss() throws Exception {
        var c = create(2, 2, false);
        var store = new SegmentStore();
        double[] latency = { 100, 95, 96, 10 };
        try (var exec = new ForwardChainProbeExecutor()) {
            for (int n = 1; n <= 10; n++) {
                var r = store.start(c, "E");
                fill(r, 1);
                var v = r.verifier = new RouteVerifier(r, 0, null);
                v.verify(exec, p -> reading(latency[p.path()]));
                assertEquals(n == 10 ? 3 : 1, v.winner.path());
                assertEquals(n == 10 ? 4 : 3, v.checked.size());
                c.setSelectedPathIndex(v.winner.path());
                var d = snapshot(store, r, "TEST").getJSONObject("decision");
                if (n == 10) {
                    assertEquals(Boolean.FALSE, d.getBoolean("shortlistHit"));
                    assertEquals(85d, d.getDouble("missCostMs"));
                    System.out.println("CONTROL MISS " + d);
                }
                c.setSelectedPathIndex(0);
            }
        }
    }

    @Test
    void retiredPlanFromOlderClientsIsIgnored() throws Exception {
        var json = new ObjectMapper();
        for (String old : List.of("full", "observe", "segmented")) {
            var dto = json.convertValue(Map.of("probePlan", old, "probeMode", "udp_echo"), ForwardChainDto.class);
            assertEquals("udp_echo", dto.getProbeMode());
            assertFalse(json.writeValueAsString(dto).contains("probePlan"));
        }
    }

    @Test
    void waitingSnapshotDoesNotLabelAnAverageAsSingleTargetLatency() {
        var c = create(2, 2, false);
        c.setStrategy("round");
        c.setRemoteAddr("a:80,b:80");
        var paths = JSON.parseArray(c.getPathsJson());
        var p = paths.getJSONObject(0);
        p.put("probeTarget", "b:80");
        p.put("latencyMs", 20);
        p.put("probeSamples", List.of(JSONObject.of("latencyMs", 10), JSONObject.of("latencyMs", 30)));
        c.setPathsJson(paths.toJSONString());
        var data = (JSONObject) new SegmentStore().read(c, null, null, null, null, null).getData();
        assertEquals("WAITING", data.getString("state"));
        assertEquals("segmented", data.getString("effectivePlan"));
        assertFalse(data.containsKey("probePlan"));
        assertEquals(30d, data.getJSONObject("selected").getDouble("measuredMs"));
    }

    @Test
    void strategies() throws Exception {
        var c = create(2, 2, false);
        c.setRemoteAddr("a:80,b:80,c:80,d:80");
        try (var exec = new ForwardChainProbeExecutor()) {
            for (String strategy : List.of("fifo", "round", "rand", "latency")) {
                c.setStrategy(strategy);
                var r = new SegmentRound(c, "E", "d", 1);
                fill(r, 1);
                var v = new RouteVerifier(r, 0, "a:80");
                if (strategy.equals("fifo")) {
                    v.verify(exec, p -> reading(p.path() == 3 ? 300 : p.target() == 0 ? -1 : 10));
                    assertEquals(new RouteVerifier.Pair(3, 0), v.winner);
                    v = new RouteVerifier(r, 0, null);
                    v.verify(exec, p -> reading(p.target() == 0 ? -1 : 20));
                    assertEquals(1, v.winner.target());
                    assertEquals(7, v.checked.size());
                } else if (strategy.equals("latency")) {
                    r.samples.put(r.graph.paths.get(0).targets().get(3), sample(0));
                    v = new RouteVerifier(r, 0, "a:80");
                    v.verify(exec, p -> reading(p.target() == 3 ? 10 : 100));
                    assertEquals(new RouteVerifier.Pair(0, 3), v.winner);
                } else {
                    v.verify(exec, p -> reading(p.target() < (p.path() == 3 ? 3 : 2) ? p.path() == 3 ? 200 : 10 : -1));
                    assertEquals(3, v.winner.path());
                    v = new RouteVerifier(r, 1, null);
                    v.verify(exec, p -> reading(p.path() == p.target() ? 5 : -1));
                    assertEquals(1, v.winner.path());
                }
            }
        }
    }

    @Test
    void largeSnapshotIncludesOnlySelectedPathAndItsExitTargets() {
        for (String strategy : List.of("latency", "fifo", "round", "rand")) {
            var store = new SegmentStore();
            var c = create(12, 2, false);
            c.setStrategy(strategy);
            c.setRemoteAddr("a.test:80,a.test:81,b.test:80,b.test:81");
            c.setSelectedPathIndex(17);
            var r = store.start(c, "E");
            fill(r, 1);
            var route = r.graph.paths.get(c.getSelectedPathIndex());
            var expected = new HashSet<>(route.links());
            expected.addAll(route.targets());
            var d = snapshot(store, r, "TEST");
            assertEquals(204, d.getIntValue("sampleCount"), strategy);
            var rows = d.getJSONArray("samples").toJavaList(JSONObject.class);
            assertEquals(6, rows.size(), strategy);
            var actual = new HashSet<String>();
            for (var row : rows) actual.add(row.getString("edgeId"));
            assertEquals(expected, actual, strategy);
        }
    }

    @Test
    void snapshotIsolationAndExpiry() {
        var clock = new AtomicLong(2000);
        var store = new SegmentStore(clock::get, 64 << 20);
        var c = create(4, 5, true);
        var r = store.start(c, "E");
        fill(r, 1);
        var d = snapshot(store, r, "TEST");
        assertEquals(2388, d.getIntValue("sampleCount"));
        assertEquals(6, d.getJSONArray("samples").size());
        assertEquals(
            100,
            ((JSONObject) store.read(c, null, r.round, null, 0, null).getData()).getJSONArray("samples").size()
        );
        clock.addAndGet(600001);
        assertEquals("STALE", store.summary(c).get("state"));
        var old = store.start(c, "E");
        store.invalidate(c.getId());
        snapshot(store, old, "OLD");
        assertEquals("WAITING", store.summary(c).get("state"));
        assertNotEquals(0, store.read(c, null, r.round, null, 0, null).getCode());
        store = new SegmentStore(clock::get, 64);
        snapshot(store, store.start(c, "E"), "TEST");
        assertEquals("WAITING", store.summary(c).get("state"));
    }

    @Test
    void twoChainsShareSourceAndDestinationLimits() throws Exception {
        var graph = new ChainProbePlanner(create(4, 3, true), "E");
        var peak = new AtomicInteger();
        var counts = new ConcurrentHashMap<Long, AtomicInteger>();
        var complete = new AtomicInteger();
        try (var exec = new ForwardChainProbeExecutor(); var runners = Executors.newFixedThreadPool(2)) {
            Callable<Void> run = () -> {
                exec.probeSegments(
                    graph.edges.values(),
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(10),
                    () -> true,
                    e -> {
                        var ids = new ArrayList<Long>();
                        ids.add(e.sourceNodeId());
                        if (e.destNodeId() != null) ids.add(e.destNodeId());
                        for (long id : ids)
                            peak.accumulateAndGet(
                                counts.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet(),
                                Math::max
                            );
                        java.util.concurrent.locks.LockSupport.parkNanos(2000000);
                        for (long id : ids) counts.get(id).decrementAndGet();
                        complete.incrementAndGet();
                    }
                );
                return null;
            };
            var first = runners.submit(run);
            var second = runners.submit(run);
            first.get(12, TimeUnit.SECONDS);
            second.get(12, TimeUnit.SECONDS);
        }
        assertEquals(296, complete.get());
        assertTrue(peak.get() <= 4);
        assertTrue(
            counts
                .values()
                .stream()
                .allMatch(c -> c.get() == 0)
        );
        System.out.printf("SHARED tasks=%d peak=%d%n", complete.get(), peak.get());
    }

    @Test
    void missingAndLateResultsNeverImplyTotalFailure() {
        var store = new SegmentStore();
        var c = create(2, 2, false);
        for (var reason : List.of("STALE_SESSION", "ROUND_BUDGET", "BUSY", "CONTROL_TIMEOUT")) {
            var r = store.start(c, "E");
            fill(r, -1);
            r.samples.put("e1", Sample.unknown(reason));
            var d = snapshot(store, r, "KEPT_UNCERTAIN");
            assertEquals("INDETERMINATE", d.getJSONArray("hops").getJSONObject(1).getString("inboundStatus"));
        }
        var r = new SegmentRound(create(4, 5, true), "E", "d", 1);
        r.estimateDuration(TimeUnit.SECONDS.toNanos(1));
        assertEquals(5000, r.projectedMs);
        assertTrue(r.warnings.isEmpty());
        r.estimateDuration(TimeUnit.SECONDS.toNanos(25));
        assertTrue(r.projectedMs > r.budgetMs());
        assertFalse(r.warnings.isEmpty());
    }

    @Test
    void capacity() {
        int[][] cases = {
            { 2, 2, 8, 10 },
            { 4, 3, 40, 148 },
            { 4, 5, 72, 2388 },
            { 5, 3, 60, 280 },
            { 8, 3, 144, 1096 },
        };
        for (var shape : cases)
            for (boolean split : List.of(false, true)) {
                var g = new ChainProbePlanner(create(shape[0], shape[1], split), "E");
                assertFalse(g.invalid);
                assertEquals(
                    shape[2],
                    g.edges.values().stream().map(ChainProbePlanner.Edge::logicalEdgeId).distinct().count()
                );
                assertEquals(split ? shape[3] : shape[2], g.edges.size());
                if (split) {
                    var c = create(shape[0], shape[1], true);
                    c.setProtocol("udp");
                    c.setProbeMode("udp_stun");
                    var udp = new ChainProbePlanner(c, "E");
                    assertFalse(udp.invalid);
                    assertEquals(shape[2], udp.edges.size());
                }
            }
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "segment.load", matches = "true")
    void load() throws Exception {
        var c = create(4, 5, false);
        var times = new ArrayList<Long>();
        var store = new SegmentStore();
        var peak = new AtomicInteger();
        var counters = new ConcurrentHashMap<Long, AtomicInteger>();
        try (var exec = new ForwardChainProbeExecutor()) {
            for (int n = 1; n <= 100; n++) {
                long start = System.nanoTime();
                var r = store.start(c, "E");
                exec.probeSegments(
                    r.graph.edges.values(),
                    start + TimeUnit.SECONDS.toNanos(30),
                    () -> true,
                    e -> {
                        var counter = counters.computeIfAbsent(e.sourceNodeId(), k -> new AtomicInteger());
                        peak.accumulateAndGet(counter.incrementAndGet(), Math::max);
                        sleep();
                        counter.decrementAndGet();
                    }
                );
                fill(r, 20);
                var v = r.verifier = new RouteVerifier(r, 0, null);
                v.verify(exec, p -> {
                    sleep();
                    return reading(120);
                });
                assertEquals(v.control ? 1024 : 3, v.checked.size());
                var d = snapshot(store, r, "KEPT_THRESHOLD");
                long elapsed = (System.nanoTime() - start) / 1000000;
                if (!v.control) times.add(elapsed);
                System.out.printf(
                    "LOAD round=%d edges=%d full=%d peak=%d elapsed=%d bytes=%d threads=%d%n",
                    n,
                    r.graph.edges.size(),
                    v.checked.size(),
                    peak.get(),
                    elapsed,
                    JSON.toJSONBytes(d).length,
                    Thread.activeCount()
                );
            }
        }
        times.sort(Long::compare);
        System.out.printf("LOAD P50=%d P95=%d max=%d%n", times.get(44), times.get(85), Collections.max(times));
        assertTrue(peak.get() <= 4);
        assertTrue(
            counters
                .values()
                .stream()
                .allMatch(v -> v.get() == 0)
        );
    }

    // Report control-plane serialization sizes separately from network traffic.
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "segment.load", matches = "true")
    void comparePlans() throws Exception {
        try (var exec = new ForwardChainProbeExecutor()) {
            for (var shape : List.of(new int[] { 2, 2 }, new int[] { 4, 3 }, new int[] { 4, 5 })) {
                for (var split : List.of(false, true)) {
                    var c = create(shape[0], shape[1], split);
                    var store = new SegmentStore();
                    var r = store.start(c, "E");
                    var all = new Double[r.graph.paths.size()];
                    var inFlight = new AtomicInteger();
                    var peak = new AtomicInteger();
                    long start = System.nanoTime();
                    exec.probePaths(all.length, i -> {
                        peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                        sleep();
                        all[i] = (r.graph.depth + 1) * 20d;
                        inFlight.decrementAndGet();
                    });
                    long fullMs = (System.nanoTime() - start) / 1000000;
                    int fullPeak = peak.get();
                    var counters = new ConcurrentHashMap<Long, AtomicInteger>();
                    peak.set(0);
                    start = System.nanoTime();
                    exec.probeSegments(
                        r.graph.edges.values(),
                        start + TimeUnit.SECONDS.toNanos(90),
                        () -> true,
                        e -> {
                            var n = counters.computeIfAbsent(e.sourceNodeId(), k -> new AtomicInteger());
                            peak.accumulateAndGet(n.incrementAndGet(), Math::max);
                            if (e.destNodeId() != null) r.prepares.incrementAndGet();
                            r.probes.incrementAndGet();
                            sleep();
                            n.decrementAndGet();
                        }
                    );
                    assertEquals(r.graph.edges.size(), r.probes.get());
                    fill(r, 20);
                    var v = r.verifier = new RouteVerifier(r, 0, null);
                    v.verify(exec, p -> {
                        sleep();
                        return reading(all[p.path()]);
                    });
                    var d = snapshot(store, r, "KEPT_THRESHOLD");
                    long segmentedMs = (System.nanoTime() - start) / 1000000;
                    assertEquals(0, v.winner.path());
                    assertEquals(3, v.checked.size());
                    System.out.printf(
                        "PLAN size=%d depth=%d split=%s full=%d logical=%d physical=%d prepare=%d checks=%d fullPeak=%d segmentPeak=%d fullMs=%d segmentMs=%d readingsBytes=%d snapshotBytes=%d%n",
                        shape[0],
                        shape[1],
                        split,
                        all.length,
                        d.getJSONArray("edges").size(),
                        r.probes.get(),
                        r.prepares.get(),
                        v.checked.size(),
                        fullPeak,
                        peak.get(),
                        fullMs,
                        segmentedMs,
                        JSON.toJSONBytes(all).length,
                        JSON.toJSONBytes(d).length
                    );
                }
            }
        }
    }

    static void sleep() {
        try {
            Thread.sleep(20);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
