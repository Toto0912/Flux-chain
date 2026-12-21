package com.admin.service.impl;

import com.admin.common.dto.ForwardChainProbeStatus;
import com.admin.common.utils.AESCrypto;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.ForwardChain;
import com.admin.entity.Node;
import com.admin.mapper.ForwardChainMapper;
import com.admin.service.ForwardChainProbeExecutor;
import com.admin.service.NodeService;
import com.admin.service.nft.ChainLeaseRecoveryService;
import com.admin.service.nft.EngineDeploymentService;
import com.admin.service.nft.EngineEligibilityService;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ForwardChainMultiTargetProbeTest {
    private ForwardChainServiceImpl service;
    private ForwardChainMapper mapper;
    private NodeService nodeService;
    private ForwardChainProbeExecutor executor;

    @BeforeAll
    static void initMybatisLambdaCache() {
        if (TableInfoHelper.getTableInfo(ForwardChain.class) == null) {
            TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), ForwardChain.class);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        ReflectionTestUtils.setField(com.admin.common.utils.UdpEchoKeyUtil.class, "SECRET_KEY", "isolated-echo-key");
        service = new ForwardChainServiceImpl();
        mapper = mock(ForwardChainMapper.class);
        nodeService = mock(NodeService.class);
        executor = new ForwardChainProbeExecutor();
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "nodeService", nodeService);
        ReflectionTestUtils.setField(service, "probeExecutor", executor);

        Node entry = new Node();
        entry.setId(1L);
        entry.setName("entry");
        entry.setSecret("entry-secret");
        entry.setServerIp("192.0.2.1");
        when(nodeService.getById(1L)).thenReturn(entry);
        installCommandResponder(2L, "exit-2", cmd -> null);
        installCommandResponder(3L, "exit-3", cmd -> null);
        when(mapper.cleanupPending(anyLong())).thenReturn(false);
        when(mapper.update(any(), any())).thenReturn(1);
    }

    @SuppressWarnings("unchecked")
    private Map<Long, WebSocketSession> nodeSessions() {
        return (Map<Long, WebSocketSession>) ReflectionTestUtils.getField(WebSocketServer.class, "nodeSessions");
    }

    private void installCommandResponder(long nodeId, String secret, Function<JSONObject, JSONObject> responder) throws Exception {
        WebSocketSession session = mock(WebSocketSession.class);
        AESCrypto crypto = AESCrypto.create(secret);
        WebSocketServer handler = new WebSocketServer();
        Map<String, Object> attrs = new HashMap<>(Map.of(
                "id", nodeId,
                "type", "1",
                "nodeSecret", secret,
                "chainMultiTarget", true, "udpEchoProbe", true, "udpEchoAuth", true,
                "encryptedCommands", true
        ));
        when(session.getAttributes()).thenReturn(attrs);
        when(session.getId()).thenReturn("test-session-" + nodeId + "-" + UUID.randomUUID());
        when(session.isOpen()).thenReturn(true);
        doAnswer(call -> {
            JSONObject envelope = JSONObject.parseObject(((TextMessage) call.getArgument(0)).getPayload());
            JSONObject command = JSONObject.parseObject(crypto.decryptString(envelope.getString("data")));
            JSONObject dataPayload = responder.apply(command);
            if (dataPayload != null && dataPayload.getBooleanValue("omitReply")) return null;
            JSONObject reply = new JSONObject();
            reply.put("type", command.getString("type")+"Response");
            reply.put("requestId", command.getString("requestId"));
            reply.put("success", true);
            reply.put("message", "OK");
            if (dataPayload != null && dataPayload.containsKey("replyError")) {
                reply.put("success", false);
                reply.put("message", dataPayload.getString("replyError"));
            }
            if (dataPayload != null && dataPayload.containsKey("dispatchError")) {
                reply.put("success", false);
                reply.put("errorKind", dataPayload.getString("dispatchError"));
            } else if (dataPayload != null) {
                reply.put("data", dataPayload);
            }
            JSONObject wrapped = new JSONObject();
            wrapped.put("encrypted", true);
            wrapped.put("data", crypto.encrypt(reply.toJSONString()));
            handler.handleTextMessage(session, new TextMessage(wrapped.toJSONString()));
            return null;
        }).when(session).sendMessage(any(TextMessage.class));
        nodeSessions().put(nodeId, session);
    }

    @Test void retryOnlyDefiniteDispatcherBusyOnceWithNewRequestId() throws Exception {
        var ids = new java.util.concurrent.CopyOnWriteArrayList<String>();
        installCommandResponder(1, "busy-peer", command -> {
            ids.add(command.getString("requestId"));
            return switch (ids.size()) {
                case 2 -> JSONObject.of("success", true);
                case 5 -> JSONObject.of("replyError","unknown","failureCode","BUSY","errorCategory","UNCONFIRMED");
                case 6 -> JSONObject.of("omitReply", true);
                default -> JSONObject.of("dispatchError","BUSY");
            };
        });
        var op = JSONObject.of("operationId", "stable");
        assertEquals(0, WebSocketServer.send_msg(1L, op, "NftPreparePlan").getCode());
        assertEquals(2, ids.size());
        assertNotEquals(ids.get(0), ids.get(1));
        assertEquals("BUSY", WebSocketServer.send_msg(1L, op, "NftActivatePlan").getErrorKind());
        assertEquals(4, ids.size());
        assertTrue(WebSocketServer.send_msg(1L, op, "NftPreparePlan").isUnconfirmed());
        assertEquals(5, ids.size());
        var timeout = WebSocketServer.withRpcBudget(System.nanoTime() + 500_000_000,
                () -> WebSocketServer.send_msg(1L, op, "NftPreparePlan"));
        assertTrue(timeout.isUnconfirmed());
        assertEquals(6, ids.size());
    }

    @Test void intervalEditDoesNotReissueGuardsOrLoseAConcurrentFullSync() throws Exception {
        var requests = new java.util.concurrent.LinkedBlockingQueue<JSONObject>();
        var release = new java.util.concurrent.CountDownLatch(1);
        installCommandResponder(1, "runtime-peer", command -> {
            var req = command.getJSONObject("data");
            requests.add(req);
            try { release.await(3, java.util.concurrent.TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            var ack = new JSONObject(req);
            ack.put("success", true);
            ack.put("persisted", true);
            ack.put("guards", req.get("loopGuards"));
            return ack;
        });
        nodeSessions().get(1L).getAttributes().putAll(Map.of("nftDomainV1", true, "nftLeaseV2", true));
        var db = mock(org.springframework.jdbc.core.JdbcTemplate.class);
        var runtime = new com.admin.service.nft.NftDomainRuntime(db);
        when(db.queryForObject(anyString(), eq(String.class), anyString())).thenReturn("60", "90");
        when(db.query(anyString(), org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<com.admin.service.nft.NftDomainRuntime.Guard>>any(),
                eq(1L))).thenAnswer(call -> List.of(new com.admin.service.nft.NftDomainRuntime.Guard(
                        "forward", 2, "3", 2, true, List.of())));
        try {
            runtime.reload();
            var interval = requests.poll(3, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(interval);
            assertEquals(60, interval.getIntValue("dnsRefreshSeconds"));
            assertFalse(interval.containsKey("loopGuards"));
            runtime.queue(1L);
            runtime.reload();
            release.countDown();
            var full = requests.poll(3, java.util.concurrent.TimeUnit.SECONDS);
            assertNotNull(full);
            assertEquals(90, full.getIntValue("dnsRefreshSeconds"));
            assertEquals(1, full.getJSONArray("loopGuards").size());
            assertEquals(full.getLongValue("configSeq"), full.getJSONArray("loopGuards").getJSONObject(0).getLongValue("guardSeq"));
            long until = System.nanoTime() + 2_000_000_000L;
            while (runtime.pending() && System.nanoTime() < until) Thread.sleep(5);
            assertFalse(runtime.pending());
            assertTrue(requests.isEmpty());
        } finally {
            release.countDown();
            runtime.shutdown();
        }
    }

    @AfterEach
    void tearDown() {
        executor.close();
        nodeSessions().remove(1L);
        nodeSessions().remove(2L);
        nodeSessions().remove(3L);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"fifo,2", "fifo,1", "fifo,4", "fifo,5"})
    void baselineStopsAtFirstReachableTargetOrEndOfList(String strategy, int reachableTarget) throws Exception {
        ForwardChain chain = new ForwardChain();
        chain.setId(10L);
        chain.setStatus(1);
        chain.setProtocol("tls");
        chain.setProbeMode("tcp");
        chain.setInNodeId(1L);
        chain.setInPort(28100);
        chain.setTargetHost("10.0.0.1");
        chain.setTargetPort(80);
        chain.setRemoteAddr("10.0.0.1:80,10.0.0.2:80,10.0.0.3:80,10.0.0.4:80");
        chain.setStrategy(strategy);
        setSingleHopPaths(chain, 28200, 28201);
        chain.setProbeTimeoutMs(2000);
        chain.setSwitchThresholdMs(500);
        chain.setSelectedPathIndex(0);
        chain.setUpdatedTime(1000L);
        when(mapper.selectById(10L)).thenReturn(chain);

        List<String> probedTargets = java.util.Collections.synchronizedList(new ArrayList<>());
        installCommandResponder(1L, "entry-secret", command -> {
            String type = command.getString("type");
            if ("TcpPing".equals(type)) {
                JSONObject data = command.getJSONObject("data");
                String target = data.getString("ip") + ":" + data.getInteger("port");
                probedTargets.add(target);
                JSONObject res = new JSONObject();
                if (("10.0.0." + reachableTarget + ":80").equals(target) && "fcroute_10_1".equals(data.getString("chain"))) {
                    res.put("success", true);
                    res.put("averageTime", 12.5);
                } else {
                    res.put("success", false);
                    res.put("errorMessage", "connect failed");
                }
                return res;
            }
            if ("UpdateService".equals(type)) {
                JSONArray services = command.getJSONArray("data");
                assertEquals("0.0.0.0:0", services.getJSONObject(0).getJSONObject("forwarder").getJSONArray("nodes").getJSONObject(0).getString("addr"));
            }
            return null;
        });

        ForwardChainProbeStatus status = ReflectionTestUtils.invokeMethod(service, "runProbeCycle", 10L);
        assertNotNull(status);
        assertEquals(reachableTarget <= 4 ? ForwardChainProbeStatus.State.SWITCHED : ForwardChainProbeStatus.State.KEPT, status.state());
        int attempts = Math.min(4, reachableTarget);
        assertEquals(attempts * 2, probedTargets.size());
        for (int i = 1; i <= attempts; i++) {
            assertEquals(2, java.util.Collections.frequency(probedTargets, "10.0.0." + i + ":80"));
        }
    }

    @Test
    void latencyMeasuresAllPairsAndPinsFourthEvenWhenFirstIsHealthy() throws Exception {
        ForwardChain chain = new ForwardChain();
        chain.setId(12L);
        chain.setStatus(1);
        chain.setStrategy("latency");
        chain.setProtocol("udp");
        chain.setProbeMode("tcp");
        chain.setRemoteAddr("a:80,b:80,c:80,d:80");
        chain.setInNodeId(1L);
        chain.setInPort(28100);
        chain.setSelectedPathIndex(0);
        chain.setProbeTimeoutMs(2000);
        chain.setSwitchThresholdMs(10);
        setSingleHopPaths(chain, 2000, 3000);
        when(mapper.selectById(12L)).thenReturn(chain);
        doAnswer(call -> {
            var wrapper = (com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<?>) call.getArgument(1);
            for (Object value : wrapper.getParamNameValuePairs().values()) {
                if (value instanceof String json && json.startsWith("[{")) chain.setPathsJson(json);
            }
            return 1;
        }).when(mapper).update(any(), any());
        int[] cycle = {0};
        var probes = new java.util.concurrent.atomic.AtomicInteger();
        var ingress = new java.util.concurrent.atomic.AtomicInteger();
        List<String> pins = new ArrayList<>();
        installCommandResponder(1L, "entry-secret", cmd -> {
            if ("UpdateService".equals(cmd.getString("type"))) { ingress.incrementAndGet(); return null; }
            JSONObject data = cmd.getJSONObject("data");
            String address = data.getString("ip");
            double ms = 120;
            if ("fcroute_12_1".equals(data.getString("chain"))) {
                if ("d".equals(address)) ms = 20;
                if ("a".equals(address)) ms = cycle[0] == 1 ? 10 : cycle[0] >= 2 ? 9 : 100;
            }
            probes.incrementAndGet();
            JSONObject reply = new JSONObject();
            reply.put("success", cycle[0] < 3);
            reply.put("averageTime", ms);
            return reply;
        });
        installCommandResponder(3L, "exit-secret", cmd -> {
            assertEquals("UpdateService", cmd.getString("type"));
            JSONArray services = cmd.getJSONArray("data");
            assertEquals(2, services.size());
            String pinned = null;
            for (int i = 0; i < 2; i++) {
                JSONArray nodes = services.getJSONObject(i).getJSONObject("forwarder").getJSONArray("nodes");
                assertEquals(4, nodes.size());
                var winners = nodes.toJavaList(JSONObject.class).stream()
                        .filter(n -> n.containsKey("matcher")).map(n -> n.getString("addr")).toList();
                assertEquals(1, winners.size());
                if (i == 0) pinned = winners.get(0); else assertEquals(pinned, winners.get(0));
            }
            pins.add(pinned);
            return null;
        });
        for (; cycle[0] < 4; cycle[0]++) {
            ForwardChainProbeStatus status = ReflectionTestUtils.invokeMethod(service, "runProbeCycle", 12L);
            assertEquals(cycle[0] == 0 || cycle[0] == 2 ? ForwardChainProbeStatus.State.SWITCHED : ForwardChainProbeStatus.State.KEPT, status.state());
            assertEquals(List.of("手动探测完成，已切换路径", "手动探测完成，保持当前路径",
                    "手动探测完成，保持当前路径", "所有路径均不可用，保留当前路径").get(cycle[0]), status.message());
            chain.setSelectedPathIndex(1);
            assertEquals(cycle[0] < 2 ? "d:80" : "a:80", JSONArray.parseArray(chain.getPathsJson()).getJSONObject(1).getString("activeTarget"));
        }
        assertEquals(32, probes.get());
        assertEquals(List.of("d:80", "a:80"), pins);
        assertEquals(1, ingress.get());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"round", "rand"})
    void coverageMeasuresAllFourTargetsOnEveryPathEveryRound(String strategy) throws Exception {
        ForwardChain chain = new ForwardChain();
        chain.setId(12L);
        chain.setStatus(1);
        chain.setInNodeId(1L);
        chain.setInPort(28100);
        chain.setRemoteAddr("a:80,b:80,c:80,d:80");
        chain.setTargetHost("a");
        chain.setTargetPort(80);
        chain.setStrategy(strategy);
        chain.setProtocol("tcp");
        chain.setProbeMode("tcp");
        chain.setProbeTimeoutMs(2000);
        chain.setSwitchThresholdMs(1000);
        chain.setSelectedPathIndex(0);
        chain.setUpdatedTime(1000L);
        setSingleHopPaths(chain, 2000, 3000);
        when(mapper.selectById(12L)).thenReturn(chain);
        doAnswer(call -> {
            var update = (com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<?>) call.getArgument(1);
            // Capture persisted round results as the next invocation would read them.
            for (Object value : update.getParamNameValuePairs().values()) {
                if (value instanceof String json && json.startsWith("[{")) chain.setPathsJson(json);
            }
            return 1;
        }).when(mapper).update(any(), any());

        Map<String,List<String>> measured = new java.util.concurrent.ConcurrentHashMap<>();
        installCommandResponder(1L, "entry-secret", cmd -> {
            assertEquals("TcpPing", cmd.getString("type"));
            JSONObject data = cmd.getJSONObject("data");
            String path = data.getString("chain");
            String target = data.getString("ip");
            measured.computeIfAbsent(path, key -> new ArrayList<>()).add(target);
            JSONObject reply = new JSONObject();
            reply.put("success", path.equals("fcroute_12_0") || target.equals("a"));
            reply.put("averageTime", path.equals("fcroute_12_0") ? 100d : 1d);
            return reply;
        });
        List<String> expected = List.of("a","b","c","d");
        for (int round = 0; round < 2; round++) {
            ForwardChainProbeStatus status = ReflectionTestUtils.invokeMethod(service, "runProbeCycle", 12L);
            assertEquals(ForwardChainProbeStatus.State.KEPT, status.state());
            assertEquals(expected, measured.get("fcroute_12_0"));
            assertEquals(expected, measured.get("fcroute_12_1"));
            JSONArray saved = JSONArray.parseArray(chain.getPathsJson());
            assertEquals(4, saved.getJSONObject(0).getJSONArray("probeSamples").size());
            assertEquals(1d, saved.getJSONObject(1).getDouble("latencyMs"));
            measured.clear();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"two-hosts", "legacy-four-hosts", "four-hosts"})
    void udpEchoSamplesOnlyDeployedDistinctHosts(String deployment) throws Exception {
        ForwardChain chain = new ForwardChain();
        chain.setId(11L);
        chain.setStatus(1);
        chain.setProtocol("udp");
        chain.setProbeMode("udp_echo");
        chain.setUdpEchoPort(19302);
        chain.setInNodeId(1L);
        chain.setInPort(28100);
        chain.setTargetHost("10.0.0.1");
        chain.setTargetPort(8001);
        String targets = "10.0.0.1:8001,10.0.0.1:8002,10.0.0.2:8001";
        if (!deployment.equals("two-hosts")) targets += ",10.0.0.3:8001,10.0.0.4:8001";
        chain.setRemoteAddr(targets);
        chain.setStrategy("round");
        setSingleHopPaths(chain, 28200);
        chain.setProbeTimeoutMs(2000);
        chain.setSwitchThresholdMs(500);
        chain.setSelectedPathIndex(0);
        chain.setUpdatedTime(1000L);
        if (!deployment.equals("two-hosts")) {
            JSONArray previous = JSONArray.parseArray(chain.getPathsJson());
            previous.getJSONObject(0).put("nextProbeTarget", 3);
            chain.setPathsJson(previous.toJSONString());
            if (deployment.equals("four-hosts")) {
                JSONObject endpoints = JSONObject.parseObject(chain.getEndpointPortsJson());
                endpoints.put("echoHostCount", 4);
                chain.setEndpointPortsJson(endpoints.toJSONString());
            }
        }
        when(mapper.selectById(11L)).thenReturn(chain);

        if (deployment.equals("legacy-four-hosts")) {
            installCommandResponder(2L, "exit-secret", cmd -> {
                assertEquals("UpdateService", cmd.getString("type"));
                JSONObject md = cmd.getJSONArray("data").getJSONObject(0).getJSONObject("handler").getJSONObject("metadata");
                assertEquals(4, md.getJSONArray("echoTargets").size());
                return null;
            });
        }
        List<Integer> targetIndexes = new ArrayList<>();
        installCommandResponder(1L, "entry-secret", command -> {
            assertEquals("UdpStunProbe", command.getString("type"));
            JSONObject data = command.getJSONObject("data");
            int idx = data.getIntValue("targetIndex");
            targetIndexes.add(idx);
            JSONObject res = new JSONObject();
            if (idx == 1) {
                res.put("success", true);
                res.put("latencyMs", 18.0);
            } else {
                res.put("success", false);
                res.put("errorMessage", "timeout");
            }
            return res;
        });

        ForwardChainProbeStatus status = ReflectionTestUtils.invokeMethod(service, "runProbeCycle", 11L);
        assertNotNull(status);
        assertEquals(ForwardChainProbeStatus.State.KEPT, status.state());

        List<Integer> expected = deployment.equals("two-hosts") ? List.of(0, 1) : List.of(0, 1, 2, 3);
        assertEquals(expected, targetIndexes);
    }

    // Use the deployed route names and endpoint table even when exercising legacy nodes.
    private static void setSingleHopPaths(ForwardChain chain, int... ports) {
        var routes = new JSONArray();
        var config = new JSONObject();
        var endpoints = new JSONArray();
        var nodeIds = new ArrayList<Integer>();
        for (int i = 0; i < ports.length; i++) {
            int node = i + 2;
            nodeIds.add(node);
            var hop = JSONObject.of("nodeId", node, "host", "192.0.2." + node, "port", ports[i]);
            if ("udp".equals(chain.getProtocol())) {
                String suffix = String.valueOf(node);
                String name = "fcx_" + chain.getId() + "_" + suffix;
                hop.put("suffixKey", suffix);
                hop.put("endpointName", name);
                var endpoint = JSONObject.of("nodeId", node, "name", name, "port", ports[i],
                        "suffixKey", suffix, "suffixNodeIds", List.of(node));
                if (!"tcp".equals(chain.getProbeMode())) {
                    hop.put("stunPort", ports[i] + 1);
                    endpoint.put("stunPort", ports[i] + 1);
                }
                endpoints.add(endpoint);
            } else {
                config.put(String.valueOf(node), ports[i]);
            }
            routes.add(JSONObject.of("name", "fcroute_" + chain.getId() + "_" + i, "hops", List.of(hop)));
        }
        if (!endpoints.isEmpty()) {
            config.put("format", 2);
            config.put("endpoints", endpoints);
        }
        chain.setProbeIntervalMs(300000);
        chain.setHopsJson(JSONArray.of(JSONObject.of("nodeIds", nodeIds)).toJSONString());
        chain.setPathsJson(routes.toJSONString());
        chain.setEndpointPortsJson(config.toJSONString());
    }

    private ForwardChain twoPathChain(long id,String strategy) {
        ForwardChain chain=new ForwardChain();
        chain.setId(id);chain.setStatus(1);chain.setInNodeId(1L);chain.setInPort(28100);
        chain.setProtocol("tls");chain.setProbeMode("tcp");chain.setStrategy(strategy);
        chain.setRemoteAddr("alpha.example:80,beta.example:80");chain.setTargetHost("alpha.example");chain.setTargetPort(80);
        chain.setSelectedPathIndex(0);chain.setUpdatedTime(1000L);
        chain.setProbeTimeoutMs(2000);chain.setSwitchThresholdMs(100);
        setSingleHopPaths(chain, 28200, 28201);
        when(mapper.selectById(id)).thenReturn(chain);
        return chain;
    }
    private void persistPaths(ForwardChain chain, java.util.concurrent.atomic.AtomicBoolean failFinal) {
        doAnswer(call -> {
            var wrapper = (com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<?>) call.getArgument(1);
            if (wrapper.getSqlSet().contains("selected_path_index") && failFinal.getAndSet(false)) return 0;
            for (Object value : wrapper.getParamNameValuePairs().values()) {
                if (value instanceof String json && json.startsWith("[{")) chain.setPathsJson(json);
            }
            return 1;
        }).when(mapper).update(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"round,false,old","rand,true,new","fifo,true,none"})
    void uncertainIngressIsReconfirmedAcrossCycles(String strategy, boolean failSave, String nextWinner) throws Exception {
        var chain = twoPathChain(51, strategy);
        var failFinal = new java.util.concurrent.atomic.AtomicBoolean(failSave);
        persistPaths(chain, failFinal);
        var first = new java.util.concurrent.atomic.AtomicBoolean(true);
        var live = new java.util.concurrent.atomic.AtomicReference<>("fcroute_51_0");
        var updates = new ArrayList<String>();
        installCommandResponder(1, "entry-secret", cmd -> {
            JSONObject out = new JSONObject();
            if ("UpdateService".equals(cmd.getString("type"))) {
                String path = cmd.getJSONArray("data").getJSONObject(0).getJSONObject("handler").getString("chain");
                live.set(path);
                updates.add(path);
                out.put("omitReply", first.get() && !failSave);
            } else {
                String path = cmd.getJSONObject("data").getString("chain");
                boolean next = first.get() || nextWinner.equals("new");
                out.put("success", (first.get() || !nextWinner.equals("none")) && path.equals(next ? "fcroute_51_1" : "fcroute_51_0"));
                out.put("averageTime", 10.0);
            }
            return out;
        });
        assertEquals(ForwardChainProbeStatus.State.FAILED, cycle(chain).state());
        assertEquals("fcroute_51_1", live.get());
        assertTrue(JSONArray.parseArray(chain.getPathsJson()).getJSONObject(0).getBooleanValue("pathPending"));
        first.set(false);
        // Recreate the panel service; only database state and live node sessions survive.
        service = new ForwardChainServiceImpl();
        ReflectionTestUtils.setField(service, "baseMapper", mapper);
        ReflectionTestUtils.setField(service, "nodeService", nodeService);
        ReflectionTestUtils.setField(service, "probeExecutor", executor);
        var result = cycle(chain);
        assertNotEquals(ForwardChainProbeStatus.State.FAILED, result.state());
        String expected = nextWinner.equals("new") ? "fcroute_51_1" : "fcroute_51_0";
        assertEquals(List.of("fcroute_51_1", expected), updates);
        assertEquals(expected, live.get());
        assertFalse(JSONArray.parseArray(chain.getPathsJson()).getJSONObject(0).getBooleanValue("pathPending"));
    }

    private ForwardChainProbeStatus cycle(ForwardChain chain) {
        return ReflectionTestUtils.invokeMethod(service, "runProbeCycle", chain.getId());
    }

    private ForwardChain segmentedFixture() {
        var c = twoPathChain(77, "fifo");
        c.setRemoteAddr("alpha.example:80");
        return c;
    }

    private void installSegmentSessions(java.util.List<String> commands, String condition)throws Exception{
        for(long n=1;n<=3;n++) {
            long node=n;
            installCommandResponder(node,"seg-"+node,cmd->{
                String type=cmd.getString("type");
                commands.add(type);
                if("UpdateService".equals(type))return new JSONObject();
                var q=cmd.getJSONObject("data");
                if("TcpPing".equals(type))return JSONObject.of("success",true,"averageTime",
                    q.getString("chain").endsWith("_0")?400:10);
                JSONObject answer=new JSONObject();
                for(String key:List.of("chainId","deploymentId","roundId","edgeId"))answer.put(key,q.get(key));
                if(type.startsWith("Prepare")) answer.put("ticket","a".repeat(64));
                else{
                    answer.put("state","UP");answer.put("phase",q.containsKey("targetRef")?"TARGET":"LOCAL_ACK");
                    answer.put("latencyMs",2);
                    if("mismatch".equals(condition))answer.put("roundId","stale");
                    if("disconnect".equals(condition)&&node==2)nodeSessions().remove(2L);
                    if("cancel".equals(condition)) {
                        com.admin.service.segment.SegmentStore store=(com.admin.service.segment.SegmentStore)
                                ReflectionTestUtils.getField(service,"segments");
                        store.invalidate(77L);
                    }
                }
                return answer;
            });
            if ((node == 3 && "legacy".equals(condition)) || (node == 1 && "legacy-entry".equals(condition))) continue;
            for(String cap:List.of("chainSegmentProbeV1","localAck","targetProbe","segment_tcp","segment_tls"))
                nodeSessions().get(node).getAttributes().put(cap,true);
            if (node == 2 && "missing-transport".equals(condition))
                nodeSessions().get(node).getAttributes().remove("segment_tls");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"normal,4", "legacy,0", "legacy-entry,0", "missing-transport,0"})
    void automaticallyUsesSegmentProbesAndRecoversAfterUpgrade(String condition, int probes) throws Exception {
        var chain = segmentedFixture();
        var calls = new java.util.concurrent.CopyOnWriteArrayList<String>();
        installSegmentSessions(calls, condition);
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean());
        assertEquals(ForwardChainProbeStatus.State.SWITCHED, cycle(chain).state());
        assertEquals(probes, java.util.Collections.frequency(calls, "ProbeChainSegmentV1"));
        assertEquals(2, java.util.Collections.frequency(calls, "TcpPing"));
        assertEquals(1, java.util.Collections.frequency(calls, "UpdateService"));
        var data = (JSONObject) service.topology(77L, null, null, null, null).getData();
        if (probes == 0) {
            assertFalse(calls.contains("PrepareChainSegmentV1"));
            assertEquals("full", data.getString("effectivePlan"));
            assertTrue(data.getString("degradedReason").contains("节点能力不足"));
            assertEquals(0, data.getIntValue("sampleCount"));
            chain.setSelectedPathIndex(1);
            installSegmentSessions(calls, "normal");
            data = (JSONObject) service.topology(77L, null, null, null, null).getData();
            assertEquals("WAITING", data.getString("state"));
            assertEquals(ForwardChainProbeStatus.State.KEPT, cycle(chain).state());
            assertEquals(4, java.util.Collections.frequency(calls, "ProbeChainSegmentV1"));
            assertEquals(1, java.util.Collections.frequency(calls, "UpdateService"));
            data = (JSONObject) service.topology(77L, null, null, null, null).getData();
        }
        assertEquals("segmented", data.getString("effectivePlan"));
        assertEquals(4, data.getIntValue("sampleCount"));
    }

    @Test
    void missingEndpointDoesNotTriggerUnverifiedFallback() throws Exception {
        var chain = segmentedFixture();
        chain.setEndpointPortsJson("{\"3\":28201}");
        var calls = new java.util.concurrent.CopyOnWriteArrayList<String>();
        installSegmentSessions(calls, "normal");
        assertEquals(ForwardChainProbeStatus.State.FAILED, cycle(chain).state());
        assertTrue(calls.isEmpty());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"mismatch","disconnect","cancel"})
    void untrustedRoundCannotWrite(String condition)throws Exception{
        var chain=segmentedFixture();
        var calls=new java.util.concurrent.CopyOnWriteArrayList<String>();
        installSegmentSessions(calls,condition);
        var result=cycle(chain);
        assertFalse(calls.contains("UpdateService"));
        assertTrue(result.state()==ForwardChainProbeStatus.State.FAILED || result.state()==ForwardChainProbeStatus.State.CANCELLED);
        var d=(JSONObject)service.topology(77L,null,null,null,null).getData();
        assertFalse(d.toJSONString().contains("a".repeat(64)));
        if("cancel".equals(condition))assertEquals("WAITING",d.getString("state"));
    }

    @Test
    void exhaustedSegmentBudgetPreservesRouteWithoutFallingBackAndCanRecover() throws Exception {
        var chain = segmentedFixture();
        var calls = new java.util.concurrent.CopyOnWriteArrayList<String>();
        installSegmentSessions(calls, "normal");
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean());
        var noCapacity = mock(ForwardChainProbeExecutor.class, invocation -> {
            if (invocation.getMethod().getName().equals("probeSegments")) return null;
            return invocation.getMethod().invoke(executor, invocation.getArguments());
        });
        ReflectionTestUtils.setField(service, "probeExecutor", noCapacity);
        assertEquals(ForwardChainProbeStatus.State.FAILED, cycle(chain).state());
        assertFalse(calls.contains("UpdateService"));
        assertFalse(calls.contains("TcpPing"));
        var info = (JSONObject) service.topology(77L,null,null,null,null).getData();
        assertEquals("PARTIAL", info.getString("state"));
        assertEquals(4, info.getJSONArray("samples").size());
        for (var item : info.getJSONArray("samples").toJavaList(JSONObject.class)) {
            assertEquals("UNKNOWN", item.getString("state"));
            assertEquals("ROUND_BUDGET", item.getString("reason"));
        }
        ReflectionTestUtils.setField(service, "probeExecutor", executor);
        assertEquals(ForwardChainProbeStatus.State.SWITCHED, cycle(chain).state());
        assertEquals(1, java.util.Collections.frequency(calls, "UpdateService"));
        assertEquals(4, java.util.Collections.frequency(calls, "ProbeChainSegmentV1"));
        info = (JSONObject) service.topology(77L,null,null,null,null).getData();
        assertEquals("READY", info.getString("state"));
        installSegmentSessions(calls, "legacy");
        info = (JSONObject) service.topology(77L,null,null,null,null).getData();
        assertEquals("WAITING", info.getString("state"));
        assertNull(info.get("samples"));
    }

    @Test void segmentedFinalWriteFailureReconcilesOldRoute()throws Exception {
        var chain=segmentedFixture();
        var calls=new java.util.concurrent.CopyOnWriteArrayList<String>();
        installSegmentSessions(calls,"normal");
        persistPaths(chain,new java.util.concurrent.atomic.AtomicBoolean(true));
        assertEquals(ForwardChainProbeStatus.State.FAILED,cycle(chain).state());
        var d=(JSONObject)service.topology(77L,null,null,null,null).getData();
        assertTrue(d.getJSONObject("selected").getBooleanValue("pending"));
        assertEquals(0,d.getJSONObject("selected").getIntValue("pathIndex"));
        assertEquals(ForwardChainProbeStatus.State.KEPT,cycle(chain).state());
        assertFalse(JSONArray.parseArray(chain.getPathsJson()).getJSONObject(0).getBooleanValue("pathPending"));
    }

    @Test
    void busySampleDefersRankingButRealFailureSwitches() throws Exception {
        var chain = twoPathChain(52, "round");
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean());
        var busy = new java.util.concurrent.atomic.AtomicBoolean(true);
        var updates = new java.util.concurrent.atomic.AtomicInteger();
        installCommandResponder(1, "entry-secret", cmd -> {
            if ("UpdateService".equals(cmd.getString("type"))) { updates.incrementAndGet(); return null; }
            JSONObject data = cmd.getJSONObject("data");
            boolean current = "fcroute_52_0".equals(data.getString("chain"));
            boolean failed = current && "alpha.example".equals(data.getString("ip"));
            JSONObject out = new JSONObject();
            if (failed && busy.get()) out.put("replyError", "节点探测并发已满，请稍后重试");
            out.put("success", !failed);
            out.put("averageTime", current ? 5 : 90);
            return out;
        });
        assertEquals(ForwardChainProbeStatus.State.FAILED, cycle(chain).state());
        assertTrue(chain.getPathsJson().contains("采样未完成"));
        assertEquals(0, updates.get());
        busy.set(false);
        assertEquals(ForwardChainProbeStatus.State.SWITCHED, cycle(chain).state());
        assertFalse(chain.getPathsJson().contains("probeWarning"));
        assertEquals(1, updates.get());
    }

    @Test
    void exitRefusalBeforeIngressSwitchLeavesIngressAlone() throws Exception {
        var chain = twoPathChain(65, "latency");
        var paths = JSONArray.parseArray(chain.getPathsJson());
        paths.getJSONObject(0).put("activeTarget", "alpha.example:80");
        chain.setPathsJson(paths.toJSONString());
        var updates = new java.util.concurrent.atomic.AtomicInteger();
        var restored = new ArrayList<String>();
        installCommandResponder(1, "entry-secret", cmd -> {
            if ("UpdateService".equals(cmd.getString("type"))) { updates.incrementAndGet(); return null; }
            JSONObject out = new JSONObject();
            out.put("success", true);
            out.put("averageTime", "fcroute_65_1".equals(cmd.getJSONObject("data").getString("chain")) ? 5 : 500);
            return out;
        });
        installCommandResponder(3, "exit-3", cmd -> JSONObject.of("replyError", "出口未确认"));
        installCommandResponder(2, "exit-2", cmd -> {
            for (JSONObject node : cmd.getJSONArray("data").getJSONObject(0).getJSONObject("forwarder")
                    .getJSONArray("nodes").toJavaList(JSONObject.class)) {
                if (node.containsKey("matcher")) restored.add(node.getString("addr"));
            }
            return null;
        });
        assertEquals(ForwardChainProbeStatus.State.FAILED, cycle(chain).state());
        assertEquals(List.of("alpha.example:80"), restored);
        assertEquals(0, updates.get());
    }

    @Test
    void changedExitSessionInvalidatesIndexedSamples() throws Exception {
        var chain = twoPathChain(54, "round");
        chain.setProtocol("udp");
        chain.setProbeMode("udp_echo");
        setSingleHopPaths(chain, 12343, 12344);
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean());
        var counts = new java.util.concurrent.ConcurrentHashMap<String, Integer>();
        var replace = new java.util.concurrent.atomic.AtomicBoolean(false);
        var original = nodeSessions().get(2L);
        original.getAttributes().remove("chainMultiTarget");
        installCommandResponder(1, "entry-secret", cmd -> {
            if ("UpdateService".equals(cmd.getString("type"))) return null;
            String data = cmd.getJSONObject("data").toJSONString();
            boolean first = data.contains("12344");
            counts.merge(first ? "first" : "second", 1, Integer::sum);
            if (first && replace.getAndSet(false)) {
                // Replace the control session after the first indexed sample was dispatched.
                nodeSessions().put(2L, nodeSessions().get(3L));
            }
            return JSONObject.of("success", true, "latencyMs", first ? 2 : 20);
        });
        assertEquals(ForwardChainProbeStatus.State.SWITCHED, cycle(chain).state());
        assertEquals(0, counts.getOrDefault("first", 0));
        assertEquals(2, counts.get("second"));
        chain.setSelectedPathIndex(1);
        original.getAttributes().put("chainMultiTarget", true);
        replace.set(true);
        assertEquals(ForwardChainProbeStatus.State.KEPT, cycle(chain).state());
        assertEquals(1, counts.get("first"));
        assertEquals(4, counts.get("second"));
        var invalid = JSONArray.parseArray(chain.getPathsJson()).getJSONObject(0);
        assertNull(invalid.get("probeSamples"));
        assertTrue(invalid.getString("error").contains("待核实"));
        installCommandResponder(2, "upgraded-exit", cmd -> null);
        cycle(chain);
        assertEquals(3, counts.get("first"));
        assertEquals(6, counts.get("second"));
    }


    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"tls", "quic", "udp"})
    void rollbackPinsConfirmedTargetBeforeOpeningIngress(String protocol) throws Exception {
        var old=twoPathChain(53,"latency");
        old.setProtocol(protocol);
        old.setHopsJson("[{\"nodeIds\":[2]}]");
        old.setPathsJson("[{\"name\":\"fcroute_53_0\",\"hops\":[{\"nodeId\":2,\"port\":28200}],\"activeTarget\":\"beta.example:80\"}]");
        var sql=mock(org.springframework.jdbc.core.JdbcTemplate.class);
        var block=mock(com.admin.service.ForwardIntentService.class);
        var portService=mock(com.admin.service.NodePortUsageService.class);
        var tx=mock(org.springframework.transaction.support.TransactionTemplate.class);
        ReflectionTestUtils.setField(service,"journal",sql);
        ReflectionTestUtils.setField(service,"intents",block);
        ReflectionTestUtils.setField(service,"transactions",tx);
        ReflectionTestUtils.setField(service,"portUsageService",portService);
        when(portService.collectUsedPorts(any(),any())).thenAnswer(i->new HashMap<>());
        when(sql.queryForList(startsWith("SELECT chain_id"),eq(Long.class),eq(0L))).thenReturn(List.of(53L));
        when(sql.queryForObject(startsWith("SELECT resources"),eq(String.class),eq(53L))).thenReturn("[]");
        when(sql.queryForObject(startsWith("SELECT kind"),eq(String.class),eq(53L))).thenReturn("edit");
        when(sql.queryForObject(startsWith("SELECT previous_config"),eq(String.class),eq(53L))).thenReturn(JSONObject.toJSONString(old));
        Node exit=new Node();exit.setId(2L);exit.setSecret("exit-secret");exit.setName("exit");exit.setServerIp("192.0.2.2");exit.setPortSta(28200);exit.setPortEnd(28202);
        when(nodeService.getById(2L)).thenReturn(exit);
        when(mapper.updateById(any(ForwardChain.class))).thenReturn(1);
        var pins=new ArrayList<String>();
        installCommandResponder(1,"entry-secret",cmd->{
            if ("AddService".equals(cmd.getString("type"))) assertEquals("beta.example:80",pins.get(pins.size()-1));
            return null;
        });
        installCommandResponder(2,"exit-secret",cmd->{
            if("AddService".equals(cmd.getString("type"))||"UpdateService".equals(cmd.getString("type"))) {
                for (JSONObject svc : cmd.getJSONArray("data").toJavaList(JSONObject.class)) {
                JSONArray nodes=svc.getJSONObject("forwarder").getJSONArray("nodes");
                for(int i=0;i<nodes.size();i++)if(nodes.getJSONObject(i).containsKey("matcher"))pins.add(nodes.getJSONObject(i).getString("addr"));
                }
            }
            return null;
        });
        service.reconcileChains();
        verify(sql).update("DELETE FROM chain_cleanup WHERE chain_id=?",53L);
        assertEquals("beta.example:80", pins.get(pins.size()-1));
        if ("udp".equals(protocol)) assertEquals(2, java.util.Collections.frequency(pins, "beta.example:80"));
    }

    @Test void interruptedRetireCompletesBeforeAnotherDomainLookup() throws Exception {
        installCommandResponder(1,"entry-secret",cmd->null);
        var saved=twoPathChain(54L,"fifo");
        saved.setChainEngine("nftables"); saved.setEffectiveEngine("nftables");
        saved.setConfirmedRev(3L); saved.setDesiredRev(3L);
        var proof=new ChainLeaseRecoveryService.Proof(saved,ChainLeaseRecoveryService.RETIRE,Map.of(),null);
        var sql=mock(org.springframework.jdbc.core.JdbcTemplate.class);
        var checks=mock(ChainLeaseRecoveryService.class);
        var deploy=mock(EngineDeploymentService.class);
        var eligibility=mock(EngineEligibilityService.class);
        var ok=new EngineEligibilityService.PreflightResult(); ok.setEligible(true);
        when(eligibility.preflightChain(any(),eq(54L))).thenReturn(ok);
        ReflectionTestUtils.setField(service,"journal",sql);
        ReflectionTestUtils.setField(service,"chainRecovery",checks);
        ReflectionTestUtils.setField(service,"engineEligibilityService",eligibility);
        ReflectionTestUtils.setField(service,"engineDeploymentService",deploy);
        ReflectionTestUtils.setField(service,"intents",mock(com.admin.service.ForwardIntentService.class));
        when(mapper.cleanupPending(54L)).thenReturn(true);
        when(sql.queryForObject(startsWith("SELECT kind"),eq(String.class),eq(54L))).thenReturn("lease_retire");
        when(sql.queryForObject(startsWith("SELECT previous_config"),eq(String.class),eq(54L))).thenReturn(JSONObject.toJSONString(saved));
        when(sql.update(startsWith("UPDATE chain_cleanup SET kind="),eq("lease_deploy"),eq(54L),eq("lease_retire"))).thenReturn(1);
        when(checks.stillValid(proof,saved)).thenReturn(false,true);
        when(checks.retired(54L)).thenReturn(true);
        when(checks.ready(proof)).thenReturn(true);
        when(deploy.retireForDomainRecovery(54L,3L)).thenReturn(com.admin.common.lang.R.ok());
        assertEquals(202, service.recoverExpiredChain(proof).getCode());
        verifyNoInteractions(deploy);
        assertEquals(202, service.recoverExpiredChain(proof).getCode());
        verify(deploy).retireForDomainRecovery(54L,3L);
        verify(sql).update(startsWith("UPDATE chain_cleanup SET kind="),eq("lease_deploy"),eq(54L),eq("lease_retire"));
    }

    private boolean tcpReachable(int port) {
        try (var socket = new java.net.Socket()) {
            socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 250);
            return true;
        } catch (java.io.IOException expected) {
            return false;
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"fifo","round","rand","latency"})
    void disconnectedIncumbentFailsOverToHealthyExit(String strategy) throws Exception {
        var chain=twoPathChain(81, strategy);
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean(false));
        var active=new java.util.concurrent.atomic.AtomicReference<>("fcroute_81_0");
        var probes=new java.util.concurrent.atomic.AtomicInteger();
        var updates=new java.util.concurrent.atomic.AtomicInteger();
        try (var healthy = new java.net.ServerSocket(0, 32, java.net.InetAddress.getByName("127.0.0.1"))) {
            int closedPort;
            try (var bound = new java.net.ServerSocket(0, 8, java.net.InetAddress.getByName("127.0.0.1"))) {
                closedPort = bound.getLocalPort();
            }
            assertFalse(tcpReachable(closedPort));
            assertTrue(tcpReachable(healthy.getLocalPort()));
            installCommandResponder(1L, "entry-secret", command -> {
                if ("UpdateService".equals(command.getString("type"))) {
                    updates.incrementAndGet();
                    active.set(command.getJSONArray("data").getJSONObject(0).getJSONObject("handler").getString("chain"));
                    return null;
                }
                assertEquals("TcpPing",command.getString("type"));
                probes.incrementAndGet();
                boolean isHealthyPath="fcroute_81_1".equals(command.getJSONObject("data").getString("chain"));
                boolean ok=tcpReachable(isHealthyPath ? healthy.getLocalPort() : closedPort);
                return JSONObject.of("success", ok, "averageTime", ok?8.0:0.0);
            });
            nodeSessions().remove(2L);
            assertEquals(ForwardChainProbeStatus.State.SWITCHED,cycle(chain).state());
            assertTrue(probes.get()>0);
            assertEquals(1,updates.get());
            assertEquals("fcroute_81_1",active.get());
            var oldPath=JSONArray.parseArray(chain.getPathsJson()).getJSONObject(0);
            assertNull(oldPath.get("available"));
            assertNull(oldPath.get("probeSamples"));
            assertTrue(oldPath.getString("error").contains("待核实"));
        }
    }

    @Test
    void partiallyMigratedEchoTableOnlyRanksConfirmedExit() throws Exception {
        var chain = twoPathChain(84, "round");
        chain.setProtocol("udp");
        chain.setProbeMode("udp_echo");
        chain.setRemoteAddr("a:80,b:80,c:80,d:80");
        setSingleHopPaths(chain, 27997, 28001);
        // Only exit 3 acknowledges the upgrade from a three-slot echo table.
        installCommandResponder(2, "exit-2", cmd -> JSONObject.of("replyError", "出口未确认"));
        installCommandResponder(3,"exit-3",cmd -> {
            assertEquals("UpdateService",cmd.getString("type"));
            return null;
        });
        var indexes = new ArrayList<Integer>();
        installCommandResponder(1,"entry-secret",cmd -> {
            if ("UpdateService".equals(cmd.getString("type"))) return null;
            var data = cmd.getJSONObject("data");
            assertEquals("192.0.2.3:28002",data.getString("address"));
            indexes.add(data.getIntValue("targetIndex"));
            return JSONObject.of("success",true,"latencyMs",5);
        });
        assertEquals(ForwardChainProbeStatus.State.SWITCHED,cycle(chain).state());
        assertEquals(List.of(0,1,2,3),indexes);
        var config = JSONObject.parseObject(chain.getEndpointPortsJson());
        assertFalse(config.containsKey("echoHosts"));
        assertNull(config.getJSONArray("endpoints").getJSONObject(0).get("echoHosts"));
        assertEquals(4, config.getJSONArray("endpoints").getJSONObject(1).getJSONArray("echoHosts").size());
    }

    @Test
    void controlDisconnectAloneKeepsReachableIncumbent() throws Exception {
        var chain = twoPathChain(82, "round");
        persistPaths(chain, new java.util.concurrent.atomic.AtomicBoolean());
        installCommandResponder(1, "entry-secret", cmd -> {
            assertEquals("TcpPing",cmd.getString("type"));
            return JSONObject.of("success",true,"averageTime",5);
        });
        nodeSessions().remove(2L);
        assertTrue(cycle(chain).message().contains("仍能探通"));
        nodeSessions().remove(3L);
        assertTrue(cycle(chain).message().contains("待核实"));
        assertEquals(0, chain.getSelectedPathIndex());
    }

    @Test
    void mappedIpv4SharesEndpointAndEchoIdentity() {
        String first = "[0:0:0:0:0:ffff:7f00:1]:8080";
        var chain = twoPathChain(83, "round");
        chain.setRemoteAddr(first + ",127.0.0.1:08080,127.0.0.1:8081,[2001:db8::1]:8080");
        var targets = com.admin.common.utils.ForwardChainTargets.effectiveTargets(chain);
        assertEquals(List.of(first, "127.0.0.1:8081", "[2001:db8::1]:8080"), targets);
        assertEquals(List.of("0:0:0:0:0:ffff:7f00:1","2001:db8::1"),com.admin.common.utils.ForwardChainTargets.distinctHosts(targets));
        assertThrows(com.admin.common.exception.ForwardValidationException.class, () ->
                com.admin.common.utils.ForwardChainTargets.normalizeTargets("127.0.0.1:8080,[::ffff:127.0.0.1]:08080",null,null));
    }

}
