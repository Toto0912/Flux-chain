package com.admin.service.nft;

import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.ForwardChainDto;
import com.admin.entity.*;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.stereotype.Service;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class ChainPlanCompiler {

    public static final int FORMAT_LEGACY = 1;
    public static final int FORMAT_SEGMENTED_V2 = 2;
    public static final int FORMAT_NFT_V3 = 3;

    public static Map<Long, Node> loadChainNodes(Long entry, List<ForwardChainDto.Hop> hops,
            java.util.function.Function<Collection<Long>, List<Node>> loader) {
        Set<Long> ids = new LinkedHashSet<>();
        ids.add(entry);
        for (var hop : hops) ids.addAll(hop.getNodeIds());
        ids.remove(null);
        Map<Long, Node> nodes = new HashMap<>();
        if (!ids.isEmpty()) for (Node n : loader.apply(ids)) nodes.put(n.getId(), n);
        return nodes;
    }

    public static int[] suffixesPerNode(List<ForwardChainDto.Hop> hops) {
        int[] counts = new int[hops.size()];
        int downstream = 1;
        for (int i = hops.size() - 1; i >= 0; i--) {
            counts[i] = downstream;
            downstream = (int) Math.min(65536, (long) downstream * hops.get(i).getNodeIds().size());
        }
        return counts;
    }

    public static int portsPerSuffix(String strategy, int targetCount) {
        return "latency".equals(strategy == null ? null : strategy.trim()) ? Math.max(1, targetCount) : 1;
    }

    public static String stageEndpointName(Long chainId, String suffixHash) { return "fcx_" + chainId + "_" + suffixHash; }
    public static String pathName(Long chainId, int index) { return "fcroute_" + chainId + "_" + index; }

    public static Integer allocateStagePort(Node node, Set<Integer> used) {
        for (int port = node.getPortSta(); port <= node.getPortEnd(); port++) {
            if (used.add(port)) return port;
        }
        return null;
    }

    public static JSONObject pathHop(Node node, JSONObject endpoint, boolean includeProbe) {
        JSONObject pathHop = new JSONObject();
        pathHop.put("nodeId", node.getId());
        pathHop.put("nodeName", node.getName());
        pathHop.put("host", node.getServerIp());
        pathHop.put("port", endpoint.getInteger("port"));
        if (includeProbe) pathHop.put("stunPort", endpoint.getInteger("stunPort"));
        pathHop.put("endpointName", endpoint.getString("name"));
        pathHop.put("suffixKey", endpoint.getString("suffixKey"));
        return pathHop;
    }

    public static JSONObject path(long chainId, int pathIndex, JSONArray pathHops) {
        JSONObject path = new JSONObject();
        path.put("name", pathName(chainId, pathIndex));
        path.put("hops", pathHops);
        path.put("available", false);
        path.put("latencyMs", null);
        path.put("lastProbeTime", null);
        path.put("error", null);
        return path;
    }

    public record ChainLayout(Map<String, JSONObject> endpoints, JSONArray paths,
                              Map<Long, Collection<Integer>> reservedPorts, Map<String, Set<String>> peers) {
        public JSONObject downstream(JSONObject endpoint) {
            String key = endpoint.getString("suffixKey");
            int split = key.indexOf('_');
            return split < 0 ? null : Objects.requireNonNull(endpoints.get(key.substring(split + 1)));
        }
    }

    // Work on a deployment-local port inventory. Shared suffixes and their peer
    // sets are built once, while each complete route retains its own hops.
    public static ChainLayout layout(ForwardChain chain, List<List<Long>> combinations, Map<Long, Node> nodes,
                                     Map<Long, Set<Integer>> usedPorts, int family, int targetCount) {
        return layout(chain, combinations, nodes, usedPorts, family, targetCount, false);
    }

    // Auto-recovery must not move a live chain to lower ports freed by another owner.
    // Rebuild addresses and peer sets from current nodes, retaining the confirmed suffix/port map.
    public static ChainLayout layout(ForwardChain chain, List<List<Long>> combinations, Map<Long, Node> nodes,
                                     Map<Long, Set<Integer>> usedPorts, int family, int targetCount, boolean restore) {
        Map<String, JSONObject> prior = new HashMap<>();
        if (restore) {
            var saved = JSON.parseObject(chain.getEndpointPortsJson());
            if (saved == null || saved.getIntValue("format") != FORMAT_NFT_V3 || saved.getJSONArray("endpoints") == null)
                throw new IllegalArgumentException("缺少已确认的转发链端口清单");
            for (var ep : saved.getJSONArray("endpoints").toJavaList(JSONObject.class))
                if (prior.put(ep.getString("suffixKey"), ep) != null) throw new IllegalArgumentException("重复的转发链后缀");
        }
        Node entry = nodes.get(chain.getInNodeId());
        LinkedHashMap<String, JSONObject> endpoints = new LinkedHashMap<>();
        JSONArray paths = new JSONArray();
        Map<Long, Collection<Integer>> reservedPorts = new LinkedHashMap<>();
        reservedPorts.put(entry.getId(), new ArrayList<>(List.of(chain.getInPort())));
        Map<String, Set<String>> peers = new HashMap<>();
        int width = portsPerSuffix(chain.getStrategy(), targetCount);
        for (int pathIndex = 0; pathIndex < combinations.size(); pathIndex++) {
            List<Long> combination = combinations.get(pathIndex);
            JSONArray pathHops = new JSONArray();
            for (int hopIndex = 0; hopIndex < combination.size(); hopIndex++) {
                List<Long> suffix = combination.subList(hopIndex, combination.size());
                String suffixKey = suffix.stream().map(String::valueOf).collect(Collectors.joining("_"));
                Long nodeId = combination.get(hopIndex);
                Node node = nodes.get(nodeId);
                if (node == null || literalFamily(node.getServerIp()) != family)
                    throw new IllegalArgumentException(node == null ? "候选节点已不存在" : DisplayNames.node(node) + "转发地址族不匹配");
                Node peer = hopIndex == 0 ? entry : nodes.get(combination.get(hopIndex - 1));
                peers.computeIfAbsent(suffixKey, k -> new LinkedHashSet<>()).add(peer.getServerIp().trim());
                JSONObject endpoint = endpoints.get(suffixKey);
                if (endpoint == null) {
                    Set<Integer> used = usedPorts.computeIfAbsent(nodeId, k -> new HashSet<>());
                    var old = prior.remove(suffixKey);
                    if (restore && (old == null || !nodeId.equals(old.getLong("nodeId"))
                            || (width > 1 && (old.getJSONArray("targetPorts") == null
                            || old.getJSONArray("targetPorts").size() != width))))
                        throw new IllegalArgumentException("已确认的转发链端口清单与配置不符");
                    Integer port = stagePort(node, used, old, 0);
                    if (port == null) throw new IllegalArgumentException("候选节点端口范围已用尽");
                    Integer probePort = stagePort(node, used, old, -1);
                    if (probePort == null) throw new IllegalArgumentException("候选节点探测端口范围已用尽");
                    reservedPorts.computeIfAbsent(nodeId, k -> new ArrayList<>()).add(port);
                    reservedPorts.get(nodeId).add(probePort);
                    String name = stageEndpointName(chain.getId(), sha256Hex(suffixKey));
                    endpoint = new JSONObject();
                    endpoint.put("suffixKey", suffixKey);
                    endpoint.put("nodeId", nodeId);
                    endpoint.put("name", name);
                    endpoint.put("udpServiceName", name + "_udp");
                    endpoint.put("port", port);
                    endpoint.put("stunPort", probePort);
                    if (width > 1) {
                        JSONArray ports = new JSONArray();
                        ports.add(port);
                        for (int t = 1; t < width; t++) {
                            Integer p = stagePort(node, used, old, t);
                            if (p == null) throw new IllegalArgumentException("节点 " + node.getName() + " 缺少目标独立转发端口");
                            reservedPorts.get(nodeId).add(p);
                            ports.add(p);
                        }
                        endpoint.put("targetPorts", ports);
                    }
                    endpoint.put("probe", Map.of("kind", chain.getProbeMode() == null ? "tcp" : chain.getProbeMode(),
                            "port", probePort, "service", name + "_probe"));
                    endpoint.put("suffixNodeIds", new ArrayList<>(suffix));
                    endpoints.put(suffixKey, endpoint);
                }
                pathHops.add(pathHop(node, endpoint, true));
            }
            paths.add(path(chain.getId(), pathIndex, pathHops));
        }
        if (!prior.isEmpty()) throw new IllegalArgumentException("转发链后缀已变化");
        return new ChainLayout(endpoints, paths, reservedPorts, peers);
    }

    private static Integer stagePort(Node node, Set<Integer> used, JSONObject old, int target) {
        if (old == null) return allocateStagePort(node, used);
        int port = target < 0 ? old.getIntValue("stunPort") : ChainRules.port(old, target);
        if (port < node.getPortSta() || port > node.getPortEnd() || !used.add(port))
            throw new IllegalArgumentException(DisplayNames.node(node) + "的原端口 " + port + " 已不可用");
        return port;
    }

    static String resourceId(long chainId, long rev, String key, String transport) {
        String prefix = "ch-" + chainId + "-";
        String tail = "-" + transport + "-g" + rev;
        String id = prefix + key + tail;
        return id.length() <= 128 ? id : prefix + "h1-" + sha256Hex(key) + tail;
    }

    // Draft keys are local to the chain. The durable owner revision is allocated
    // by the deployment service before the final resource ID is constructed.
    public record ChainRule(String key, Map<String, Object> item) {
        Map<String, Object> stamp(long chainId, long rev) {
            item.put("generation", rev);
            item.put("resourceId", resourceId(chainId, rev, key, String.valueOf(item.get("transport"))));
            return item;
        }
    }

    // serverIp is advertised to adjacent nodes. Only a verified NIC address can
    // be a local DNAT key, TCP probe bind address and pre-cloud SNAT source.
    public static String chainLocalIp(Node node, int family, Collection<String> reported) {
        String prefix = "节点「" + node.getName() + "」";
        String server = node.getServerIp();
        if (literalFamily(server) != family || family == 0 || isForbiddenHostLiteral(server))
            throw new IllegalArgumentException(prefix + "需要有效的同地址族转发 IP");
        String advertised = unmapIpLiteral(server);
        Set<String> local = new LinkedHashSet<>();
        if (reported != null) {
            for (String address : reported) {
                if (literalFamily(address) == family && !isForbiddenHostLiteral(address))
                    local.add(unmapIpLiteral(address));
            }
        }
        if (local.isEmpty())
            throw new IllegalArgumentException(prefix + "未上报可用的本机 IPv" + family + " 地址，请复检节点");
        String override = node.getNftLocalIp();
        if (override != null && !override.isBlank()) {
            String selected = unmapIpLiteral(override);
            if (!local.contains(selected))
                throw new IllegalArgumentException(prefix + "指定的转发链本机 IP 不在当前网卡上，请复检并重新选择");
            if (local.contains(advertised) && !advertised.equals(selected))
                throw new IllegalArgumentException(prefix + "转发 IP 已在本机网卡上，请将转发链本机 IP 恢复自动");
            return selected;
        }
        if (local.contains(advertised)) return advertised;
        // Infer only the usual public IPv4 -> single private NIC mapping.
        // A Docker bridge, secondary NIC or multiple EIPs require an explicit choice.
        if (family == 4 && local.size() == 1 && !privateV4(advertised) && privateV4(local.iterator().next()))
            return local.iterator().next();
        throw new IllegalArgumentException(prefix + "无法唯一确定转发 IP 的映射，请在节点编辑页指定转发链本机 IP");
    }

    // Only the last hop may use a different source. Upstream peers still identify
    // an entry/relay by its advertised IP, and the listener must keep its DNAT key.
    public record ChainBinding(String listenIp, String snatIp) {
        boolean matches(JSONArray items) {
            if (items == null || items.isEmpty() || listenIp == null || snatIp == null) return false;
            for (int i = 0; i < items.size(); i++) {
                JSONObject item = items.getJSONObject(i);
                JSONObject listen = item == null ? null : item.getJSONObject("listen");
                if (listen == null || !sameIp(listenIp, listen.getString("ip")) || !sameIp(snatIp, item.getString("snat")))
                    return false;
                if (!listenIp.equals(snatIp) && !"exit".equals(item.getString("role"))) return false;
            }
            return true;
        }
    }

    public static String checkedExitIp(Node node, int family, Collection<String> reported) {
        String ip = node.getNftExitIp();
        String prefix = "节点「" + node.getName() + "」";
        if (family == 0 || literalFamily(ip) != family || isForbiddenHostLiteral(ip))
            throw new IllegalArgumentException(prefix + "转发链出口源 IP 必须是与转发 IP 同地址族的有效本机地址");
        String selected = unmapIpLiteral(ip);
        if (reported == null || reported.stream().noneMatch(a -> sameIp(selected, a)))
            throw new IllegalArgumentException(prefix + "转发链出口源 IP 不在当前网卡上，请复检并重新选择");
        return selected;
    }

    static ChainBinding chainBinding(Node node, int family, Collection<String> reported, boolean exit) {
        String listen = chainLocalIp(node, family, reported);
        String source = exit && node.getNftExitIp() != null && !node.getNftExitIp().isBlank()
                ? checkedExitIp(node, family, reported) : listen;
        return new ChainBinding(listen, source);
    }

    private static boolean sameIp(String expected, String actual) {
        return expected.equals(actual) || actual != null && expected.equals(unmapIpLiteral(actual));
    }

    private static boolean privateV4(String ip) {
        // Input is a canonical dotted IPv4 literal. Include shared carrier space.
        int dot = ip.indexOf('.');
        int a = Integer.parseInt(ip.substring(0, dot));
        int b = Integer.parseInt(ip.substring(dot + 1, ip.indexOf('.', dot + 1)));
        return a == 10 || a == 172 && b >= 16 && b <= 31 || a == 192 && b == 168 || a == 100 && b >= 64 && b <= 127;
    }

    public record ChainRules(long chainId, int family, String strategy, List<Map<String, Object>> targets,
                             boolean udpProbe, JSONObject health, Map<Long, ChainBinding> bindings) {
        private Map<String, Object> base(Node node, int port, String transport, String role, String name) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("ownerKind", "chain");
            item.put("ownerId", chainId);
            item.put("role", role);
            item.put("engine", "nftables");
            item.put("family", family);
            item.put("transport", transport);
            ChainBinding binding = Objects.requireNonNull(bindings.get(node.getId()), "missing verified chain addresses");
            item.put("listen", Map.of("ip", binding.listenIp(), "port", port));
            item.put("snat", "exit".equals(role) ? binding.snatIp() : binding.listenIp());
            item.put("billing", "entry".equals(role) ? "chain" : "diagnostic");
            item.put("serviceName", name);
            item.put("leaseSeconds", 120);
            return item;
        }

        public List<ChainRule> entry(Node entry, int port, String name, String nextHost, int nextPort) {
            List<ChainRule> items = new ArrayList<>(2);
            for (String transport : List.of("tcp", "udp")) {
                var item = base(entry, port, transport, "entry", name + "_" + transport);
                item.put("next", Map.of("ip", nextHost, "port", nextPort));
                items.add(new ChainRule("entry", item));
            }
            return items;
        }

        public List<ChainRule> endpoint(Node node, JSONObject ep, Set<String> peers, JSONObject next, String nextHost) {
            if (peers==null || peers.isEmpty()) throw new IllegalArgumentException("INVALID_PLAN: 中转和出口必须指定上游节点");
            int width = portsPerSuffix(strategy, targets.size());
            List<ChainRule> items = new ArrayList<>(2 * width);
            for (String transport : List.of("tcp", "udp")) {
                boolean udp = "udp".equals(transport);
                for (int t = 0; t < width; t++) {
                    String key = ep.getString("suffixKey") + (t == 0 ? "" : "_t" + (t + 1));
                    String name = t == 0 ? ep.getString(udp ? "udpServiceName" : "name")
                            : stageEndpointName(chainId, sha256Hex(key)) + (udp ? "_udp" : "");
                    var item = base(node, port(ep, t), transport, next == null ? "exit" : "relay", name);
                    if (!peers.isEmpty()) item.put("allowedPeers", new ArrayList<>(peers));
                    item.put("probePort", t == 0 && !udpProbe && !udp ? ep.getIntValue("stunPort") : 0);
                    if (next == null) {
                        item.put("targets", width > 1 ? List.of(targets.get(t)) : targets);
                        item.put("strategy", width > 1 ? "fifo" : strategy);
                        if (health != null && width == 1) item.put("targetHealth", health);
                        if (targets.stream().anyMatch(tgt -> "".equals(tgt.get("ip")))) {
                            item.put("domainBase",ep.getString("name"));
                            if (ep.getIntValue("domainEchoPort")>0) item.put("domainEchoPort",ep.getIntValue("domainEchoPort"));
                        }
                    } else {
                        item.put("next", Map.of("ip", nextHost, "port", port(next, t)));
                    }
                    items.add(new ChainRule(key, item));
                }
            }
            return items;
        }

        private static int port(JSONObject ep, int target) {
            return target == 0 ? ep.getIntValue("port") : ep.getJSONArray("targetPorts").getIntValue(target);
        }
    }

    public int detectEndpointPortsFormat(String json) {
        if (json == null || json.trim().isEmpty()) {
            return FORMAT_LEGACY;
        }
        try {
            JSONObject obj = JSON.parseObject(json);
            if (obj == null) {
                return -1;
            }
            if (obj.containsKey("format")) {
                int fmt = obj.getIntValue("format");
                if (fmt < 1 || fmt > FORMAT_NFT_V3) {
                    return -1; // Unknown format -> refuse write/cleanup
                }
                return fmt;
            }
            if (obj.containsKey("endpoints")) {
                return FORMAT_SEGMENTED_V2;
            }
            return FORMAT_LEGACY;
        } catch (Exception e) {
            return -1;
        }
    }

    /**
     * Unified reader for endpoint_ports_json across format 1 (legacy nodeId->port map),
     * format 2 (GOST segmented endpoints), and format 3 (nftables full-chain).
     * Unknown formats (>3) return an empty set rather than misinterpreting "format" as a nodeId.
     */
    public Map<Long, Set<Integer>> collectPortsByNode(String endpointPortsJson, long nowMillis) {
        int fmt = detectEndpointPortsFormat(endpointPortsJson);
        if (fmt < 0) {
            return Collections.emptyMap();
        }
        JSONObject obj = JSON.parseObject(endpointPortsJson);
        if (obj == null) {
            return Collections.emptyMap();
        }
        Map<Long, Set<Integer>> out = new HashMap<>();
        if (fmt == FORMAT_LEGACY) {
            for (String key : obj.keySet()) {
                if ("retiredPorts".equals(key)) {
                    collectRetiredPorts(obj.getJSONObject("retiredPorts"), out, nowMillis);
                    continue;
                }
                try {
                    long nodeId = Long.parseLong(key);
                    int port = obj.getIntValue(key);
                    if (nodeId > 0 && port > 0) {
                        out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(port);
                    }
                } catch (NumberFormatException ignored) {
                }
            }
            return out;
        }

        collectRetiredPorts(obj.getJSONObject("retiredPorts"), out, nowMillis);
        JSONArray endpoints = obj.getJSONArray("endpoints");
        if (endpoints != null) {
            for (int i = 0; i < endpoints.size(); i++) {
                JSONObject ep = endpoints.getJSONObject(i);
                if (ep == null) continue;
                long nodeId = ep.getLongValue("nodeId");
                int port = ep.getIntValue("port");
                int stunPort = ep.getIntValue("stunPort");
                if (nodeId > 0 && port > 0) {
                    out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(port);
                }
                if (nodeId > 0 && stunPort > 0) {
                    out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(stunPort);
                }
                JSONArray targetPorts = ep.getJSONArray("targetPorts");
            if (nodeId > 0 && targetPorts != null) {
                for (int iPort = 0; iPort < targetPorts.size(); iPort++) {
                    int p = targetPorts.getIntValue(iPort);
                    if (p > 0 && p <= 65535) out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(p);
                }
            }
            JSONObject probe = ep.getJSONObject("probe");
                if (probe != null && nodeId > 0 && probe.getIntValue("port") > 0) {
                    out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(probe.getIntValue("port"));
                }
            }
        }
        return out;
    }

    private void collectRetiredPorts(JSONObject retired, Map<Long, Set<Integer>> out, long nowMillis) {
        if (retired == null) return;
        for (String nodeKey : retired.keySet()) {
            long nodeId;
            try {
                nodeId = Long.parseLong(nodeKey);
            } catch (NumberFormatException e) {
                continue;
            }
            JSONArray arr = retired.getJSONArray(nodeKey);
            if (arr == null) continue;
            for (int i = 0; i < arr.size(); i++) {
                JSONObject entry = arr.getJSONObject(i);
                if (entry == null) continue;
                if (entry.getLongValue("expiresAt") > nowMillis && entry.getIntValue("port") > 0) {
                    out.computeIfAbsent(nodeId, k -> new HashSet<>()).add(entry.getIntValue("port"));
                }
            }
        }
    }

    /**
     * Compiles an ordinary type=1 port forward into per-protocol (TCP + UDP) nftables plan items
     * sharing the same listen port and revision.
     */
    public record Targets(int family, List<Map<String, Object>> items, boolean hasDomain) {
        public Integer storedFamily() { return hasDomain ? family : null; }
    }
    record ForwardInputs(Targets targets, String tcpListenIp, String udpListenIp, Object health) {}

    static boolean supportsStrategy(String strategy) {
        return strategy==null || strategy.isEmpty() || Set.of("round","rand","fifo","latency").contains(strategy);
    }

    ForwardInputs prepareForward(Forward forward, Tunnel tunnel) {
        if (forward == null || tunnel == null) throw new IllegalArgumentException("INVALID_PLAN: 转发或隧道不能为空");
        if (!supportsStrategy(forward.getStrategy())) throw new IllegalArgumentException("INVALID_PLAN: 不支持该负载策略");
        Targets targets = forwardTargets(forward.getRemoteAddr(), tunnel, forward.getNftTargetFamily());
        String tcp = normalizeAndValidateListenIp(tunnel.getTcpListenAddr(), targets.family(), "tcpListenAddr");
        String udp = normalizeAndValidateListenIp(tunnel.getUdpListenAddr(), targets.family(), "udpListenAddr");
        String config = forward.getTargetHealthConfig();
        Object health = targets.items().size() > 1 && config != null && !config.isBlank()
                ? com.admin.common.utils.GostUtil.forwardHealthSettings(forward.getRemoteAddr(), forward.getStrategy(), config)
                : null;
        return new ForwardInputs(targets, tcp, udp, health);
    }

    List<Map<String, Object>> compileOrdinaryForwardItems(Forward forward, ForwardInputs inputs, Long userTunnelId,
                                                         long revision, long meterEpoch, String bindingId, int leaseSeconds) {
        List<Map<String, Object>> items = new ArrayList<>(2);
        for (String transport : List.of("tcp", "udp")) {
            String listenIp = "tcp".equals(transport) ? inputs.tcpListenIp() : inputs.udpListenIp();
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("resourceId", "fwd-" + forward.getId() + "-" + transport + "-g" + revision);
            item.put("ownerKind", "forward");
            item.put("ownerId", forward.getId());
            item.put("role", "forward");
            item.put("engine", "nftables");
            item.put("family", inputs.targets().family());
            item.put("transport", transport);
            item.put("listen", Map.of("ip", listenIp, "port", forward.getInPort()));
            item.put("targets", inputs.targets().items());
            if (inputs.health() != null) item.put("targetHealth", inputs.health());
            if (inputs.targets().hasDomain() && "udp_echo".equals(forward.getProbeMode()))
                item.put("domainEchoPort",Objects.requireNonNullElse(forward.getUdpEchoPort(),19302));
            item.put("strategy", forward.getStrategy() == null ? "fifo" : forward.getStrategy());
            item.put("billing", "account");
            item.put("bindingId", bindingId);
            item.put("meterEpoch", meterEpoch);
            item.put("generation", revision);
            item.put("leaseSeconds", leaseSeconds);
            item.put("paused", Objects.equals(forward.getStatus(), 0));
            item.put("serviceName", forward.getId() + "_" + forward.getUserId() + "_" + Objects.requireNonNullElse(userTunnelId, 0L) + "_" + transport);
            items.add(item);
        }
        return items;
    }

    /**
     * Compiles a format=3 endpoint_ports_json document for a native UDP forward chain
     * running under full-chain nftables.
     */
    public JSONObject buildFormat3Snapshot(
            long chainId,
            String deploymentId,
            long confirmedRevision,
            long policyEpoch,
            Node entryNode,
            int entryPort,
            List<JSONObject> compiledEndpoints) {
        JSONObject root = new JSONObject();
        root.put("format", FORMAT_NFT_V3);
        root.put("engine", "nftables");
        root.put("deploymentId", deploymentId);
        root.put("confirmedRevision", confirmedRevision);
        root.put("policyEpoch", policyEpoch);
        JSONObject entry = new JSONObject();
        entry.put("nodeId", entryNode.getId());
        entry.put("port", entryPort);
        entry.put("host", entryNode.getServerIp());
        root.put("entry", entry);
        root.put("endpoints", compiledEndpoints);
        root.put("draining", new JSONArray());
        root.put("retiredPorts", new JSONObject());
        return root;
    }

    public static String sha256Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static String normalizeAndValidateListenIp(String raw, int family, String fieldName) {
        if (raw == null || raw.trim().isEmpty()) {
            return family == 6 ? "::" : "0.0.0.0";
        }
        String trimmed = raw.trim();
        if (family==4 && "[::]".equals(trimmed)) return "0.0.0.0";
        if (trimmed.startsWith("[") && trimmed.endsWith("]") && trimmed.length() > 2) {
            trimmed = trimmed.substring(1, trimmed.length() - 1).trim();
        }
        if ("0.0.0.0".equals(trimmed)) {
            if (family != 4) {
                throw new IllegalArgumentException("FAMILY_MISMATCH: " + fieldName + " (0.0.0.0) 与 IPv6 目标族不匹配");
            }
            return "0.0.0.0";
        }
        if ("::".equals(trimmed)) {
            if (family != 6) {
                throw new IllegalArgumentException("FAMILY_MISMATCH: " + fieldName + " (::) 与 IPv4 目标族不匹配");
            }
            return "::";
        }
        int f = literalFamily(trimmed);
        if (f == 0) {
            throw new IllegalArgumentException("INVALID_PLAN: " + fieldName + " 非法 IP 地址：" + raw);
        }
        if (f != family) {
            throw new IllegalArgumentException("FAMILY_MISMATCH: " + fieldName + " (" + trimmed + ") 与目标 IPv" + family + " 不匹配");
        }
        return unmapIpLiteral(trimmed);
    }

    public static List<Map<String, Object>> parseAndValidateTargets(String remoteAddr, int family) {
        return parseTargets(remoteAddr, family).items();
    }

    public static List<Integer> allowedFamilies(Tunnel tunnel) {
        List<Integer> allowed = new ArrayList<>(2);
        for (int family : List.of(4, 6)) {
            try {
                normalizeAndValidateListenIp(tunnel.getTcpListenAddr(), family, "tcpListenAddr");
                normalizeAndValidateListenIp(tunnel.getUdpListenAddr(), family, "udpListenAddr");
                allowed.add(family);
            } catch (IllegalArgumentException incompatible) {
                // A listener can pin just one family, or conflict with its pair.
            }
        }
        return allowed;
    }

    public static Targets forwardTargets(String remote, Tunnel tunnel, Integer requested) {
        List<Integer> allowed = allowedFamilies(tunnel);
        Targets parsed = parseTargets(remote, allowed.size() == 1 ? allowed.get(0) : 0, requested);
        if (allowed.isEmpty())
            throw new IllegalArgumentException("FAMILY_MISMATCH: TCP 与 UDP 监听地址不兼容");
        return parsed;
    }

    public static Targets parseTargets(String remote, int forced) {
        return parseTargets(remote, forced, null);
    }

    static Targets parseTargets(String remote, int forced, Integer requested) {
        if (requested != null && requested != 4 && requested != 6)
            throw new IllegalArgumentException("INVALID_PLAN: 目标地址族仅支持 4 或 6");
        if (remote == null || remote.isBlank() || remote.length() > 65535)
            throw new IllegalArgumentException("INVALID_PLAN: 目标地址为空或过长");
        List<Map<String,Object>> targets = new ArrayList<>();
        Set<String> keys = new HashSet<>();
        boolean hasDomain = false, duplicate = false;
        int family = forced;
        for (String line : remote.split("[,\\r\\n]+")) {
            if (line.isBlank()) continue;
            if (targets.size() >= 256) throw new IllegalArgumentException("INVALID_PLAN: 目标过多");
            HostPort hp;
            try {
                hp = parseHostPort(com.admin.common.utils.ForwardDestination.normalize(line.trim()));
            } catch (com.admin.common.exception.ForwardValidationException invalid) {
                throw new IllegalArgumentException("INVALID_PLAN: " + invalid.getMessage());
            }
            String host = hp.host;
            int literal = literalFamily(host);
            String ip = "";
            if (literal == 0) {
                host = canonicalHost(host);
                if (host.chars().noneMatch(c -> c >= 'a' && c <= 'z'))
                    throw new IllegalArgumentException("INVALID_PLAN: nftables 目标域名须至少包含一个英文字母");
                if (host.equals("localhost") || host.endsWith(".localhost"))
                    throw new IllegalArgumentException("POLICY_CONFLICT: 目标地址属于受限或保留地址");
                hasDomain = true;
            } else {
                if (isForbiddenHostLiteral(host))
                    throw new IllegalArgumentException("POLICY_CONFLICT: 目标地址「" + host + "」属于受限或保留地址");
                if (family != 0 && family != literal)
                    throw new IllegalArgumentException("FAMILY_MISMATCH: 目标与 IPv" + family + " 地址族不兼容");
                family = literal;
                ip = unmapIpLiteral(host);
            }
            duplicate |= !keys.add((ip.isEmpty() ? host : ip) + ":" + hp.port);
            Map<String,Object> target = new LinkedHashMap<>();
            target.put("targetId", "T" + (targets.size() + 1));
            target.put("host", host);
            target.put("ip", ip);
            target.put("port", hp.port);
            target.put("priority", targets.size() + 1);
            targets.add(target);
        }
        if (targets.isEmpty()) throw new IllegalArgumentException("INVALID_PLAN: 目标地址不能为空");
        if (hasDomain && duplicate) throw new IllegalArgumentException("INVALID_PLAN: 请合并重复的目标地址和端口");
        if (requested != null && family != 0 && requested != family)
            throw new IllegalArgumentException("FAMILY_MISMATCH: 指定的目标地址族与监听或目标 IP 不兼容");
        return new Targets(family != 0 ? family : requested == null ? 4 : requested, targets, hasDomain);
    }

    public static String canonicalHost(String host) {
        if (literalFamily(host) != 0) return unmapIpLiteral(host);
        String h = host.trim().toLowerCase(Locale.ROOT);
        return h.endsWith(".") ? h.substring(0, h.length() - 1) : h;
    }

    public static final class HostPort {
        public final String host;
        public final int port;
        public HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    public static HostPort parseHostPort(String trimmed) {
        if (trimmed == null || trimmed.isEmpty()) {
            throw new IllegalArgumentException("INVALID_PLAN: 空目标地址");
        }
        String host;
        String portStr;
        if (trimmed.startsWith("[")) {
            int end = trimmed.indexOf(']');
            if (end <= 1 || end + 2 > trimmed.length() || trimmed.charAt(end + 1) != ':') {
                throw new IllegalArgumentException("INVALID_PLAN: 非法 IPv6 目标格式：" + trimmed);
            }
            host = trimmed.substring(1, end).trim();
            portStr = trimmed.substring(end + 2).trim();
        } else {
            int colon = trimmed.lastIndexOf(':');
            if (colon <= 0 || colon >= trimmed.length() - 1) {
                throw new IllegalArgumentException("INVALID_PLAN: 目标缺少有效端口：" + trimmed);
            }
            if (trimmed.indexOf(':') != colon) {
                throw new IllegalArgumentException("INVALID_PLAN: IPv6 目标必须使用 [ip]:port 格式：" + trimmed);
            }
            host = trimmed.substring(0, colon).trim();
            portStr = trimmed.substring(colon + 1).trim();
        }
        if (host.isEmpty()) {
            throw new IllegalArgumentException("INVALID_PLAN: 目标主机不能为空：" + trimmed);
        }
        int port;
        try {
            port = Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("INVALID_PLAN: 目标端口非法：" + trimmed);
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("INVALID_PLAN: 目标端口超出范围（1-65535）：" + trimmed);
        }
        return new HostPort(host, port);
    }

    public static int literalFamily(String host) {
        if (host == null || host.isEmpty()) return 0;
        String h = host.trim();
        if (h.startsWith("[") && h.endsWith("]") && h.length() > 2) {
            h = h.substring(1, h.length() - 1).trim();
        }
        if (!h.contains(":")) {
            String[] parts=h.split("\\.",-1);
            if (parts.length!=4) return 0;
            for (String part:parts) {
                if (!part.matches("0|[1-9][0-9]{0,2}") || Integer.parseInt(part)>255) return 0;
            }
            return 4;
        }
        if (h.matches("[0-9A-Fa-f:.]+")) {
            try {
                InetAddress addr = InetAddress.getByName(h);
                if (addr instanceof Inet4Address) return 4;
                if (addr instanceof Inet6Address) return 6;
            } catch (Exception ignored) {
                return 0;
            }
        }
        return 0;
    }

    public static String unmapIpLiteral(String host) {
        String h = host.trim();
        if (h.startsWith("[") && h.endsWith("]") && h.length() > 2) {
            h = h.substring(1, h.length() - 1).trim();
        }
        if (literalFamily(h)==0) return h;
        try {
            InetAddress addr = InetAddress.getByName(h);
            return addr.getHostAddress();
        } catch (Exception ignored) {
            return h;
        }
    }

    public static boolean isForbiddenHostLiteral(String host) {
        if (host == null || host.trim().isEmpty()) return true;
        String lower = host.trim().toLowerCase(Locale.ROOT);
        if ("localhost".equals(lower) || "0.0.0.0".equals(lower) || "::".equals(lower) || "255.255.255.255".equals(lower)) {
            return true;
        }
        if (literalFamily(lower) != 0) {
            try {
                InetAddress ip = InetAddress.getByName(lower);
                if (ip instanceof Inet4Address) {
                    byte[] raw = ip.getAddress();
                    if ((raw[0] & 0xFF) == 0 || (raw[0] & 0xFF) == 255) {
                        return true;
                    }
                }
                return ip.isAnyLocalAddress() || ip.isLoopbackAddress() || ip.isMulticastAddress() || ip.isLinkLocalAddress();
            } catch (Exception ignored) {
                return true;
            }
        }
        return false;
    }
}
