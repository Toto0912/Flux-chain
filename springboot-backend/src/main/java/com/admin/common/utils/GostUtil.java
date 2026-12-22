package com.admin.common.utils;

import com.admin.common.dto.GostConfigDto;
import com.admin.common.dto.GostDto;
import com.admin.common.dto.ForwardTargetHealthConfig;
import com.admin.entity.Tunnel;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.apache.commons.lang3.StringUtils;
import org.aspectj.apache.bcel.generic.RET;

import java.util.List;
import java.util.Objects;

public class GostUtil {

    private static final String UDP_IDLE_CHECK_INTERVAL = "60s";

    public static GostDto AddLimiters(Long node_id, Long name, String speed) {
        JSONObject data = createLimiterData(name, speed);
        return WebSocketServer.send_msg(node_id, data, "AddLimiters");
    }

    public static GostDto UpdateLimiters(Long node_id, Long name, String speed) {
        return WebSocketServer.send_msg(node_id, limiterUpdate(name, speed), "UpdateLimiters");
    }

    public static String limiterRate(Integer speed) {
        return java.math.BigDecimal.valueOf(speed / 8.0).setScale(1, java.math.RoundingMode.HALF_UP).toPlainString();
    }

    static JSONObject limiterUpdate(Long name, String speed) {
        JSONObject data = createLimiterData(name, speed);
        JSONObject req = new JSONObject();
        req.put("limiter", name + "");
        req.put("data", data);
        return req;
    }

    public static GostDto DeleteLimiters(Long node_id, Long name) {
        JSONObject req = new JSONObject();
        req.put("limiter", name + "");
        return WebSocketServer.send_msg(node_id, req, "DeleteLimiters");
    }

    public static GostDto AddService(Long node_id, String name, Integer in_port, Integer limiter, String remoteAddr,
                                     Integer fow_type, Tunnel tunnel, String strategy, String interfaceName, String targetHealthConfig) {
        JSONArray services = new JSONArray();
        String[] protocols = {"tcp", "udp"};
        for (String protocol : protocols) {
            JSONObject service = createServiceConfig(name, in_port, limiter, remoteAddr, protocol, fow_type, tunnel, strategy, interfaceName, targetHealthConfig);
            services.add(service);
        }
        return WebSocketServer.sendForward(node_id, services, "AddService", limiter, tunnel.getId(), Long.MAX_VALUE);
    }

    public static GostDto UpdateService(Long node_id, String name, Integer in_port, Integer limiter, String remoteAddr,
                                        Integer fow_type, Tunnel tunnel, String strategy, String interfaceName, String targetHealthConfig) {
        return UpdateService(node_id, name, in_port, limiter, remoteAddr, fow_type, tunnel, strategy, interfaceName, targetHealthConfig, Long.MAX_VALUE);
    }

    public static GostDto UpdateService(Long node_id, String name, Integer in_port, Integer limiter, String remoteAddr,
                                        Integer fow_type, Tunnel tunnel, String strategy, String interfaceName, String targetHealthConfig, long deadline) {
        JSONArray services = new JSONArray();
        String[] protocols = {"tcp", "udp"};
        for (String protocol : protocols) {
            JSONObject service = createServiceConfig(name, in_port, limiter, remoteAddr, protocol, fow_type, tunnel, strategy, interfaceName, targetHealthConfig);
            services.add(service);
        }
        return WebSocketServer.sendForward(node_id, services, "UpdateService", limiter, tunnel.getId(), deadline);
    }

    public static GostDto DeleteService(Long node_id, String name) {
        return DeleteService(node_id, name, false);
    }

    public static GostDto DeleteService(Long node_id, String name, boolean udpHandoff) {
        JSONObject data = new JSONObject();
        if (udpHandoff) data.put("udpHandoff", true);
        JSONArray services = new JSONArray();
        services.add(name + "_tcp");
        services.add(name + "_udp");
        data.put("services", services);
        return WebSocketServer.send_msg(node_id, data, "DeleteService");
    }

    public static GostDto AddRemoteService(Long node_id, String name, Integer out_port, String remoteAddr,
                                           String protocol, String strategy, String interfaceName, String targetHealthConfig) {
        JSONArray services = remoteServices(name, out_port, remoteAddr, protocol, strategy, interfaceName, targetHealthConfig);
        return WebSocketServer.send_msg(node_id, services, "AddService");
    }

    public static GostDto UpdateRemoteService(Long node_id, String name, Integer out_port, String remoteAddr,
                                              String protocol, String strategy, String interfaceName, String targetHealthConfig) {
        JSONArray services = remoteServices(name, out_port, remoteAddr, protocol, strategy, interfaceName, targetHealthConfig);
        return WebSocketServer.send_msg(node_id, services, "UpdateService");
    }

    private static JSONArray remoteServices(String name, Integer out_port, String remoteAddr, String protocol,
                                            String strategy, String interfaceName, String targetHealthConfig) {
        JSONObject data = new JSONObject();
        data.put("name", name + "_tls");
        data.put("addr", ":" + out_port);

        if (StringUtils.isNotBlank(interfaceName)) {
            JSONObject metadata = new JSONObject();
            metadata.put("interface", interfaceName);
            data.put("metadata", metadata);
        }


        JSONObject handler = new JSONObject();
        handler.put("type", "relay");
        data.put("handler", handler);
        JSONObject listener = new JSONObject();
        listener.put("type", protocol);
        data.put("listener", listener);
        data.put("forwarder", createForwarder(remoteAddr, strategy, targetHealthConfig));
        JSONArray services = new JSONArray();
        services.add(data);
        return services;
    }

    public static GostDto DeleteRemoteService(Long node_id, String name) {
        JSONArray data = new JSONArray();
        data.add(name + "_tls");
        JSONObject req = new JSONObject();
        req.put("services", data);
        return WebSocketServer.send_msg(node_id, req, "DeleteService");
    }

    public static GostDto PauseService(Long node_id, String name) {
        JSONObject data = new JSONObject();
        JSONArray services = new JSONArray();
        services.add(name + "_tcp");
        services.add(name + "_udp");
        data.put("services", services);
        return WebSocketServer.send_msg(node_id, data, "PauseService");
    }

    public static GostDto ResumeService(Long node_id, String name) {
        return ResumeService(node_id, name, null, null);
    }

    public static GostDto ResumeService(Long node_id, String name, Integer limiter, Long tunnelId) {
        JSONObject data = new JSONObject();
        JSONArray services = new JSONArray();
        services.add(name + "_tcp");
        services.add(name + "_udp");
        data.put("services", services);
        if (tunnelId != null) data.put("limiter", Objects.toString(limiter, ""));
        return WebSocketServer.sendForward(node_id, data, "ResumeService", limiter, tunnelId, Long.MAX_VALUE);
    }

    public static GostDto PauseRemoteService(Long node_id, String name) {
        JSONObject data = new JSONObject();
        JSONArray services = new JSONArray();
        services.add(name + "_tls");
        data.put("services", services);
        return WebSocketServer.send_msg(node_id, data, "PauseService");
    }

    public static GostDto ResumeRemoteService(Long node_id, String name) {
        JSONObject data = new JSONObject();
        JSONArray services = new JSONArray();
        services.add(name + "_tls");
        data.put("services", services);
        return WebSocketServer.send_msg(node_id, data, "ResumeService");
    }

    public static GostDto AddChains(Long node_id, String name, String remoteAddr, String protocol, String interfaceName) {
        JSONObject dialer = new JSONObject();
        dialer.put("type", protocol);
        if (Objects.equals(protocol, "quic")){
            JSONObject metadata = new JSONObject();
            metadata.put("keepAlive", true);
            metadata.put("ttl", "10s");
            dialer.put("metadata", metadata);
        }




        JSONObject connector = new JSONObject();
        connector.put("type", "relay");

        JSONObject node = new JSONObject();
        node.put("name", "node-" + name);
        node.put("addr", remoteAddr);
        node.put("connector", connector);
        node.put("dialer", dialer);

        if (StringUtils.isNotBlank(interfaceName)) {
            node.put("interface", interfaceName);
        }


        JSONArray nodes = new JSONArray();
        nodes.add(node);

        JSONObject hop = new JSONObject();
        hop.put("name", "hop-" + name);
        hop.put("nodes", nodes);

        JSONArray hops = new JSONArray();
        hops.add(hop);

        JSONObject data = new JSONObject();
        data.put("name", name + "_chains");
        data.put("hops", hops);

        return WebSocketServer.send_msg(node_id, data, "AddChains");
    }

    public static GostDto UpdateChains(Long node_id, String name, String remoteAddr, String protocol, String interfaceName) {
        JSONObject dialer = new JSONObject();
        dialer.put("type", protocol);

        if (Objects.equals(protocol, "quic")){
            JSONObject metadata = new JSONObject();
            metadata.put("keepAlive", true);
            metadata.put("ttl", "10s");
            dialer.put("metadata", metadata);
        }


        JSONObject connector = new JSONObject();
        connector.put("type", "relay");

        JSONObject node = new JSONObject();
        node.put("name", "node-" + name);
        node.put("addr", remoteAddr);
        node.put("connector", connector);
        node.put("dialer", dialer);

        if (StringUtils.isNotBlank(interfaceName)) {
            node.put("interface", interfaceName);
        }

        JSONArray nodes = new JSONArray();
        nodes.add(node);

        JSONObject hop = new JSONObject();
        hop.put("name", "hop-" + name);
        hop.put("nodes", nodes);

        JSONArray hops = new JSONArray();
        hops.add(hop);

        JSONObject data = new JSONObject();
        data.put("name", name + "_chains");
        data.put("hops", hops);
        JSONObject req = new JSONObject();
        req.put("chain", name + "_chains");
        req.put("data", data);
       return WebSocketServer.send_msg(node_id, req, "UpdateChains");
    }

    public static GostDto DeleteChains(Long node_id, String name) {
        JSONObject data = new JSONObject();
        data.put("chain", name + "_chains");
        return WebSocketServer.send_msg(node_id, data, "DeleteChains");
    }

    private static JSONObject createLimiterData(Long name, String speed) {
        JSONObject data = new JSONObject();
        data.put("name", name.toString());
        JSONArray limits = new JSONArray();
        limits.add("$ " + speed + "MB " + speed + "MB");
        data.put("limits", limits);
        return data;
    }

    private static JSONObject createServiceConfig(String name, Integer in_port, Integer limiter, String remoteAddr,
                                                  String protocol, Integer fow_type, Tunnel tunnel, String strategy,
                                                  String interfaceName, String targetHealthConfig) {
        JSONObject service = new JSONObject();
        service.put("name", name + "_" + protocol);
        if (Objects.equals(protocol, "tcp")){
            service.put("addr", tunnel.getTcpListenAddr() + ":" + in_port);
        }else {
            service.put("addr", tunnel.getUdpListenAddr() + ":" + in_port);
        }

        if (StringUtils.isNotBlank(interfaceName)) {
            JSONObject metadata = new JSONObject();
            metadata.put("interface", interfaceName);
            service.put("metadata", metadata);
        }


        // 添加限流器配置
        if (limiter != null) {
            service.put("limiter", limiter.toString());
        }

        // 配置处理器
        JSONObject handler = createHandler(protocol, name, fow_type);
        service.put("handler", handler);

        // 配置监听器
        JSONObject listener = createListener(protocol, fow_type);
        service.put("listener", listener);

        // 端口转发需要配置转发器
        if (isPortForwarding(fow_type)) {
            JSONObject forwarder = createForwarder(remoteAddr, strategy, targetHealthConfig);
            service.put("forwarder", forwarder);
        }
        return service;
    }

    private static JSONObject createHandler(String protocol, String name, Integer fow_type) {
        JSONObject handler = new JSONObject();
        handler.put("type", protocol);

        // 隧道转发需要添加链配置
        if (isTunnelForwarding(fow_type)) {
            handler.put("chain", name + "_chains");
        }

        return handler;
    }

    private static JSONObject createListener(String protocol, Integer fow_type) {
        JSONObject listener = new JSONObject();
        listener.put("type", protocol);
        if (Objects.equals(protocol, "udp")){
            JSONObject metadata = new JSONObject();
            metadata.put("keepAlive", true);
            if (isPortForwarding(fow_type)) {
                metadata.put("ttl", UDP_IDLE_CHECK_INTERVAL);
            }
            // A listener otherwise falls back to 8192 bytes and silently
            // truncates larger datagrams. Use a string for older agent parsers.
            metadata.put("readBufferSize", "65535");
            listener.put("metadata", metadata);
        }
        return listener;
    }

    public static Object forwardHealthSettings(String remoteAddr, String strategy, String targetHealthConfig) {
        return createForwarder(remoteAddr,strategy,targetHealthConfig).get("targetHealth");
    }

    private static JSONObject createForwarder(String remoteAddr, String strategy, String targetHealthConfig) {
        JSONObject forwarder = new JSONObject();
        JSONArray nodes = new JSONArray();

        ForwardTargetHealthConfig health = ForwardTargetHealthConfig.read(targetHealthConfig);
        List<String> targets = health == null ? List.of(remoteAddr.split(",")) : ForwardTargetHealthConfig.targetList(remoteAddr);
        int num = 1;
        for (String addr : targets) {
            JSONObject node = new JSONObject();
            node.put("name", "node_" + num );
            node.put("addr", addr);
            nodes.add(node);
            num ++;
        }

        if (strategy == null || strategy.equals("")){
            strategy = "fifo";
        }

        forwarder.put("nodes", nodes);

        JSONObject selector = new JSONObject();
        selector.put("strategy", strategy);
        selector.put("maxFails", 1);
        selector.put("failTimeout", "600s");
        forwarder.put("selector", selector);
        if (health != null) {
            String echoKey = ForwardTargetHealthConfig.FIXED_ECHO.equals(health.getUdpMode())
                    ? UdpEchoKeyUtil.getEchoKey() : null;
            forwarder.put("targetHealth", health.nodeSettings(targets, echoKey));
        }
        return forwarder;
    }

    private static boolean isPortForwarding(Integer fow_type) {
        return fow_type != null && fow_type == 1;
    }

    private static boolean isTunnelForwarding(Integer fow_type) {
        return fow_type != null && fow_type != 1;
    }


    public static GostDto AddRouteChain(Long nodeId, String name, JSONArray hops, String protocol) {
        JSONObject data = new JSONObject();
        data.put("name", name);
        data.put("hops", hops);
        return WebSocketServer.send_msg(nodeId, data, "AddChains");
    }

    public static final String CHAIN_SENTINEL_TARGET = "0.0.0.0:0";

    public static JSONObject buildChainTargetHealth(String protocol, String probeMode, Integer udpEchoPort,
                                                    int probeIntervalMs, int probeTimeoutMs, int switchThresholdMs,
                                                    boolean relayService, String udpEchoKey) {
        int intervalSeconds = Math.max(5, Math.min(3600, Math.round(probeIntervalMs / 1000.0f)));
        int timeoutSeconds = Math.max(1, Math.min(5, (probeTimeoutMs + 999) / 1000));
        if (relayService) {
            if (("udp".equals(protocol) || "quic".equals(protocol)) && !"tcp".equals(probeMode)) {
                return null;
            }
            JSONObject health = new JSONObject();
            health.put("tcp", true);
            health.put("udpMode", "off");
            health.put("intervalSeconds", intervalSeconds);
            health.put("timeoutSeconds", timeoutSeconds);
            health.put("timeoutMs", probeTimeoutMs);
            health.put("switchThresholdMs", switchThresholdMs);
            return health;
        }
        if (!"udp".equals(protocol) || !"udp_echo".equals(probeMode)) {
            return null;
        }
        JSONObject health = new JSONObject();
        health.put("tcp", false);
        health.put("udpMode", "echo_fixed");
        health.put("udpEchoPort", udpEchoPort != null ? udpEchoPort : 19302);
        if (StringUtils.isNotBlank(udpEchoKey)) {
            health.put("udpEchoKey", udpEchoKey);
        }
        health.put("intervalSeconds", intervalSeconds);
        health.put("timeoutSeconds", timeoutSeconds);
        health.put("timeoutMs", probeTimeoutMs);
        health.put("switchThresholdMs", switchThresholdMs);
        return health;
    }

    public static JSONObject buildChainForwarder(List<String> targets, String strategy, JSONObject targetHealth) {
        if ("latency".equals(strategy)) return pinnedForwarder(targets, targets.get(0));
        return forwarderConfig(targets, strategy, targetHealth, null);
    }

    private static JSONObject forwarderConfig(List<String> targets, String strategy, JSONObject targetHealth, String preferred) {
        JSONObject forwarder = new JSONObject();
        JSONArray nodes = new JSONArray();
        int index = 1;
        for (String target : targets) {
            JSONObject node = new JSONObject();
            node.put("name", "node_" + index++);
            node.put("addr", target);
            if (target.equals(preferred)) node.put("matcher", java.util.Map.of("priority", 1));
            nodes.add(node);
        }
        forwarder.put("nodes", nodes);

        String resolvedStrategy = (strategy == null || strategy.isBlank()) ? "fifo" : strategy;
        JSONObject selector = new JSONObject();
        selector.put("strategy", resolvedStrategy);
        selector.put("maxFails", 1);
        selector.put("failTimeout", "600s");
        forwarder.put("selector", selector);
        if (targetHealth != null) {
            forwarder.put("targetHealth", targetHealth);
        }
        return forwarder;
    }

    public static GostDto AddChainEndpoint(Long nodeId, String name, Integer port, String protocol, String autherName) {
        return AddChainEndpoint(nodeId, name, port, protocol, autherName, null, false);
    }

    public static GostDto AddChainEndpoint(Long nodeId, String name, Integer port, String protocol, String autherName,
                                           JSONObject exitForwarder, boolean directProbe) {
        JSONObject service = new JSONObject();
        service.put("name", name);
        service.put("addr", ":" + port);
        JSONObject handler = new JSONObject();
        handler.put("type", "relay");
        handler.put("auther", autherName);
        JSONObject metadata = chainRelayConnectorMetadata();
        if (directProbe) metadata.put("directProbe", true);
        handler.put("metadata", metadata);
        service.put("handler", handler);
        JSONObject listener = new JSONObject();
        listener.put("type", protocol);
        service.put("listener", listener);
        if (exitForwarder != null) {
            service.put("forwarder", exitForwarder);
        }
        return WebSocketServer.send_msg(nodeId, new JSONArray(java.util.Collections.singletonList(service)), "AddService");
    }

    /**
     * Add a per-hop relay endpoint. Each endpoint terminates one QUIC link and
     * forwards the TCP/UDP request through its own next-hop chain. A null
     * chainName means the endpoint forwards directly to the final target.
     */
    public static GostDto AddChainStageEndpoint(Long nodeId, String name, Integer port, String protocol,
                                                String autherName, String targetHost, Integer targetPort,
                                                String chainName) {
        JSONObject target = new JSONObject();
        target.put("addr", formatChainTarget(targetHost, targetPort));
        JSONObject forwarder = new JSONObject();
        forwarder.put("nodes", new JSONArray(java.util.Collections.singletonList(target)));
        return AddChainStageEndpoint(nodeId, name, port, protocol, autherName, forwarder, chainName, false);
    }

    public static GostDto AddChainStageEndpoint(Long nodeId, String name, Integer port, String protocol,
                                                String autherName, JSONObject forwarder,
                                                String chainName, boolean directProbe) {
        return AddChainStageEndpoint(nodeId, name, port, protocol, autherName, forwarder, chainName, directProbe, List.of());
    }

    public static GostDto AddChainStageEndpoint(Long nodeId, String name, Integer port, String protocol,
                                                String autherName, JSONObject forwarder, String chainName,
                                                boolean directProbe, List<String> udpProbeTargets) {
        JSONObject service = chainRelayService(name, port, protocol, autherName, forwarder, chainName, directProbe, udpProbeTargets);
        return WebSocketServer.send_msg(nodeId, new JSONArray(java.util.Collections.singletonList(service)), "AddService");
    }

    private static JSONObject chainRelayService(String name, int port, String protocol, String autherName,
                                                JSONObject forwarder, String chainName, boolean directProbe, List<String> udpProbeTargets) {
        JSONObject service = new JSONObject();
        service.put("name", name);
        service.put("addr", ":" + port);

        JSONObject handler = new JSONObject();
        handler.put("type", "relay");
        handler.put("auther", autherName);
        JSONObject metadata = chainRelayConnectorMetadata();
        if (directProbe) metadata.put("directProbe", true);
        handler.put("metadata", metadata);
        if (!udpProbeTargets.isEmpty()) metadata.put("udpProbeTargets", udpProbeTargets);
        if (StringUtils.isNotBlank(chainName)) handler.put("chain", chainName);
        service.put("handler", handler);

        JSONObject listener = new JSONObject();
        listener.put("type", protocol);
        service.put("listener", listener);

        if (forwarder != null) {
            service.put("forwarder", forwarder);
        }
        return service;
    }

    /** Keep every destination in the relay probe allowlist, but give business traffic one fixed winner. */
    public static GostDto selectChainExitTarget(long nodeId, String name, int port, String protocol,
                                                String autherName, List<String> targets, String selected, List<String> udpProbeTargets) {
        JSONObject forwarder = pinnedForwarder(targets, selected);
        boolean rawUdp = "udp".equals(protocol);
        JSONArray services = new JSONArray();
        services.add(chainRelayService(name, port, rawUdp ? "tcp" : protocol, autherName, forwarder, null, true, udpProbeTargets));
        if (rawUdp) services.add(plainUdpStageConfig(name + "_udp", port, forwarder));
        return WebSocketServer.send_msg(nodeId, services, "UpdateService");
    }

    private static JSONObject pinnedForwarder(List<String> targets, String selected) {
        if (!targets.contains(selected)) throw new IllegalArgumentException("选中的目标已移除");
        return forwarderConfig(targets, "fifo", null, selected);
    }

    public static GostDto DeleteNamedService(Long nodeId, String serviceName) {
        return DeleteNamedService(nodeId, serviceName, false);
    }

    public static GostDto DeleteNamedService(Long nodeId, String serviceName, boolean udpHandoff) {
        JSONObject data = new JSONObject();
        if (udpHandoff) data.put("udpHandoff", true);
        JSONArray names = new JSONArray();
        names.add(serviceName);
        data.put("services", names);
        return WebSocketServer.send_msg(nodeId, data, "DeleteService");
    }

    public static GostDto AddChainForwardServices(Long nodeId, String serviceName, Integer port, String host,
            Integer targetPort, String chainName, String udpHost, Integer udpPort, boolean update, boolean paused) {
        return AddChainForwardServices(nodeId, serviceName, port, formatChainTarget(host, targetPort),
                chainName, udpHost, udpPort, update, paused);
    }

    public static GostDto AddChainForwardServices(Long nodeId, String serviceName, Integer port, String ingressTargetAddr,
            String chainName, String udpHost, Integer udpPort, boolean update, boolean paused) {
        JSONArray services = buildChainForwardServices(serviceName, port, ingressTargetAddr, chainName, udpHost, udpPort);
        if (paused) {
            for (int i = 0; i < services.size(); i++) services.getJSONObject(i).put("metadata", java.util.Map.of("paused", true));
        }
        return WebSocketServer.send_msg(nodeId, services, update ? "UpdateService" : "AddService", paused ? "pausedIngress" : null);
    }

    public static GostDto AddPlainUdpStage(Long nodeId, String serviceName, Integer port, String host, Integer targetPort) {
        return WebSocketServer.send_msg(nodeId,
                new JSONArray(java.util.Collections.singletonList(plainUdpStageConfig(serviceName, port, host, targetPort))), "AddService");
    }

    public static GostDto AddPlainUdpStage(Long nodeId, String serviceName, Integer port, JSONObject forwarder) {
        return WebSocketServer.send_msg(nodeId,
                new JSONArray(java.util.Collections.singletonList(plainUdpStageConfig(serviceName, port, forwarder))), "AddService");
    }

    public static GostDto AddUdpProbeStage(Long nodeId, String name, int port, String nextHop, String echoTarget, String key) {
        return AddUdpProbeStage(nodeId, name, port, nextHop, echoTarget, key, null);
    }

    public static GostDto AddUdpProbeStage(Long nodeId, String name, int port, String nextHop, String echoTarget, String key, String echoKey) {
        List<String> targets = echoTarget == null ? List.of() : List.of(echoTarget);
        return AddUdpProbeStage(nodeId, name, port, nextHop, targets, key, echoKey);
    }

    public static GostDto AddUdpProbeStage(Long nodeId, String name, int port, String nextHop, List<String> echoTargets, String key, String echoKey) {
        return deployUdpProbeStage(nodeId, name, port, nextHop, echoTargets, key, echoKey, false);
    }

    public static GostDto deployUdpProbeStage(Long nodeId, String name, int port, String nextHop, List<String> echoTargets, String key, String echoKey, boolean update) {
        return deployUdpProbeStage(nodeId, name, port, nextHop, echoTargets, key, echoKey, update, List.of());
    }

    public static GostDto deployUdpProbeStage(Long nodeId, String name, int port, String nextHop, List<String> echoTargets,
                                             String key, String echoKey, boolean update, List<JSONObject> domainTargets) {
        return deployUdpProbeStage(nodeId, name, ":" + port, nextHop, echoTargets, key, echoKey, update, domainTargets);
    }

    public static GostDto deployUdpProbeStage(Long nodeId, String name, String listenAddr, String nextHop, List<String> echoTargets,
                                             String key, String echoKey, boolean update, List<JSONObject> domainTargets) {
        JSONObject metadata = new JSONObject();
        metadata.put("fluxchainStunKey", key);
        if (nextHop != null) metadata.put("nextHop", nextHop);
        if (echoTargets != null && !echoTargets.isEmpty()) {
            if (!domainTargets.isEmpty()) {
                if (domainTargets.size() != echoTargets.size()) throw new IllegalArgumentException("回显目标与业务目标不匹配");
                metadata.put("echoFamily", domainTargets.get(0).getString("family"));
                metadata.put("nftDomainTargets", com.alibaba.fastjson2.JSON.toJSONString(domainTargets));
            }
            metadata.put("echoTarget", echoTargets.get(0));
            if (echoTargets.size() > 1) {
                JSONArray array = new JSONArray();
                array.addAll(echoTargets);
                metadata.put("echoTargets", array);
            }
            if (StringUtils.isNotBlank(echoKey)) metadata.put("udpEchoKey", echoKey);
        }
        JSONObject handler = new JSONObject();
        handler.put("type", "fluxchain-stun");
        handler.put("metadata", metadata);

        JSONObject listener = new JSONObject();
        listener.put("type", "udp");
        JSONObject listenerMetadata = new JSONObject();
        listenerMetadata.put("readBufferSize", "128");
        listener.put("metadata", listenerMetadata);

        JSONObject service = new JSONObject();
        service.put("name", name);
        service.put("addr", listenAddr);
        service.put("handler", handler);
        service.put("listener", listener);
        return WebSocketServer.send_msg(nodeId,
                new JSONArray(java.util.Collections.singletonList(service)), update ? "UpdateService" : "AddService");
    }

    static JSONObject plainUdpStageConfig(String serviceName, Integer port, String host, Integer targetPort) {
        JSONObject target = new JSONObject();
        target.put("addr", formatChainTarget(host, targetPort));
        JSONObject forwarder = new JSONObject();
        forwarder.put("nodes", new JSONArray(java.util.Collections.singletonList(target)));
        return plainUdpStageConfig(serviceName, port, forwarder);
    }

    static JSONObject plainUdpStageConfig(String serviceName, Integer port, JSONObject forwarder) {
        JSONObject service = new JSONObject();
        service.put("name", serviceName);
        service.put("addr", ":" + port);
        JSONObject handler = new JSONObject();
        handler.put("type", "udp");
        service.put("handler", handler);
        JSONObject listener = new JSONObject();
        listener.put("type", "udp");
        listener.put("metadata", chainUdpListenerMetadata());
        service.put("listener", listener);
        service.put("forwarder", forwarder);
        return service;
    }

    private static JSONObject chainUdpListenerMetadata() {
        JSONObject metadata = new JSONObject();
        metadata.put("keepalive", true);
        metadata.put("ttl", UDP_IDLE_CHECK_INTERVAL);
        // Preserve a complete UDP datagram at ingress and every intermediate hop.
        // Older agents decode JSON numbers as float64, while GetInt accepts
        // only int/string. A string works for both old and current node builds.
        metadata.put("readBufferSize", "65535");
        return metadata;
    }

    public static JSONObject chainRelayConnectorMetadata() {
        JSONObject metadata = new JSONObject();
        // Exchange the relay request/response immediately, even when a TCP
        // probe sends no application bytes. Every stage confirms the next one.
        metadata.put("nodelay", true);
        metadata.put("connectTimeout", "5s");
        return metadata;
    }

    private static String formatChainTarget(String host, Integer port) {
        return host != null && host.contains(":") && !host.startsWith("[")
                ? "[" + host + "]:" + port : host + ":" + port;
    }

    static JSONArray buildChainForwardServices(String serviceName, Integer port, String host, Integer targetPort,
            String chainName, String udpHost, Integer udpPort) {
        return buildChainForwardServices(serviceName, port, formatChainTarget(host, targetPort), chainName, udpHost, udpPort);
    }

    static JSONArray buildChainForwardServices(String serviceName, Integer port, String ingressTargetAddr,
            String chainName, String udpHost, Integer udpPort) {
        JSONArray services = new JSONArray();
        for (String protocol : new String[]{"tcp", "udp"}) {
            boolean directUdp = "udp".equals(protocol) && udpHost != null;
            JSONObject service = new JSONObject();
            service.put("name", serviceName + "_" + protocol);
            service.put("addr", ":" + port);
            JSONObject handler = new JSONObject();
            handler.put("type", protocol);
            if (!directUdp) handler.put("chain", chainName);
            service.put("handler", handler);
            JSONObject forwarder = new JSONObject();
            JSONArray nodes = new JSONArray();
            JSONObject target = new JSONObject();
            target.put("addr", directUdp ? formatChainTarget(udpHost, udpPort) : ingressTargetAddr);
            nodes.add(target);
            forwarder.put("nodes", nodes);
            service.put("forwarder", forwarder);
            JSONObject listener = new JSONObject();
            listener.put("type", protocol);
            if ("udp".equals(protocol)) {
                listener.put("metadata", chainUdpListenerMetadata());
            }
            service.put("listener", listener);
            services.add(service);
        }
        return services;
    }

    public static GostDto TcpPingThroughChain(Long nodeId, String chainName, String host, Integer port, Integer timeoutMs) {
        JSONObject data = new JSONObject();
        data.put("ip", host);
        data.put("port", port);
        data.put("count", 1);
        data.put("timeout", timeoutMs);
        data.put("chain", chainName);
        return WebSocketServer.send_msg(nodeId, data, "TcpPing");
    }

    public static GostDto UdpProbeThroughChain(Long nodeId, String firstHop, String key, int timeoutMs, String mode) {
        return UdpProbeThroughChain(nodeId, firstHop, key, timeoutMs, mode, 0);
    }

    public static GostDto UdpProbeThroughChain(Long nodeId, String firstHop, String key, int timeoutMs, String mode, int targetIndex) {
        JSONObject data = new JSONObject();
        data.put("address", firstHop);
        data.put("fluxchainStunKey", key);
        data.put("timeout", timeoutMs);
        data.put("mode", mode);
        if (targetIndex > 0) data.put("targetIndex", targetIndex);
        return WebSocketServer.send_msg(nodeId, data, "UdpStunProbe");
    }

    public static GostDto probeQuicUdp(Long nodeId, String chain, int timeout, String mode, String echoAddress) {
        JSONObject data = new JSONObject();
        data.put("chain", chain);
        data.put("timeout", timeout);
        data.put("mode", mode);
        if ("udp_echo".equals(mode)) {
            data.put("target", echoAddress);
            data.put("udpEchoKey", UdpEchoKeyUtil.getEchoKey());
        }
        return WebSocketServer.send_msg(nodeId, data, "QuicUdpProbe");
    }

    public static GostDto PrepareForwardUdpStun(Long nodeId, String serviceName) {
        JSONObject data = new JSONObject();
        data.put("service", serviceName + "_tls");
        data.put("linkOnly", true);
        return WebSocketServer.send_msg(nodeId, data, "PrepareForwardUdpStun");
    }

    public static GostDto ProbeForwardUdpStun(Long nodeId, String serviceName, String token, String interfaceName, int timeoutMs) {
        JSONObject data = new JSONObject();
        data.put("timeout", timeoutMs);
        if (serviceName != null) {
            data.put("chain", serviceName + "_chains");
            data.put("token", token);
            data.put("linkOnly", true);
        } else if (StringUtils.isNotBlank(interfaceName)) {
            data.put("interface", interfaceName);
        }
        return WebSocketServer.send_msg(nodeId, data, "ForwardUdpStun");
    }

    public static GostDto ProbeForwardUdpEcho(Long nodeId, String target, String interfaceName, int timeoutMs, String echoKey) {
        JSONObject data = new JSONObject();
        data.put("mode", "udp_echo");
        data.put("target", target);
        data.put("timeout", timeoutMs);
        if (StringUtils.isNotBlank(echoKey)) {
            data.put("udpEchoKey", echoKey);
        }
        if (StringUtils.isNotBlank(interfaceName)) {
            data.put("interface", interfaceName);
        }
        return WebSocketServer.send_msg(nodeId, data, "ForwardUdpStun");
    }

    public static GostDto ForwardTargetHealthStatus(Long nodeId, List<String> serviceNames) {
        JSONObject data = new JSONObject();
        data.put("services", serviceNames);
        data.put("largeResponse", true);
        return WebSocketServer.send_msg(nodeId, data, "ForwardTargetHealthStatus");
    }

    public static GostDto DeleteRouteChain(Long nodeId, String name) {
        JSONObject data = new JSONObject();
        data.put("chain", name);
        return WebSocketServer.send_msg(nodeId, data, "DeleteChains");
    }

    public static GostDto AddAuther(Long nodeId, String name, String username, String password) {
        JSONObject data = new JSONObject();
        data.put("name", name);
        JSONArray auths = new JSONArray();
        JSONObject auth = new JSONObject(); auth.put("username", username); auth.put("password", password); auths.add(auth);
        data.put("auths", auths);
        return WebSocketServer.send_msg(nodeId, data, "AddAuthers");
    }

    public static GostDto DeleteAuther(Long nodeId, String name) {
        JSONObject data = new JSONObject(); data.put("auther", name);
        return WebSocketServer.send_msg(nodeId, data, "DeleteAuthers");
    }
}
