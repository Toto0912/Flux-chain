package com.admin.service.segment;

import com.admin.common.dto.ForwardChainDto;
import com.admin.common.utils.ForwardChainTargets;
import com.admin.entity.ForwardChain;
import com.alibaba.fastjson2.*;
import java.util.*;
import java.util.stream.Collectors;

/** One deployment. IDs are local to this graph and never identify credentials. */
public final class ChainProbePlanner {

    public record Vertex(String id, String kind, int column, String label, Long nodeId) {}

    public record Endpoint(String service, String host, int port) {}

    public record Edge(
        String edgeId,
        String logicalEdgeId,
        String from,
        String to,
        int column,
        Long sourceNodeId,
        Long destNodeId,
        String sourceService,
        Endpoint endpoint,
        String transport,
        String kind,
        String evidenceScope,
        String suffix,
        boolean valid
    ) {}

    public record PathRef(int pathIndex, String pathName, List<String> links, List<String> targets) {
        public List<String> edgeIds(int column) {
            var result = new ArrayList<>(links);
            result.add(targets.get(column));
            return result;
        }
    }

    public final List<Vertex> vertices = new ArrayList<>();
    public final List<PathRef> paths = new ArrayList<>();
    public final Map<String, Edge> edges = new LinkedHashMap<>();
    public final List<String> targets;
    public final List<String> business;
    public final Map<Long, String> nodes = new LinkedHashMap<>();
    public final int depth;
    public final boolean echo, stun;
    public boolean invalid;
    private final Map<List<Object>, String> physical = new HashMap<>();
    // Only suffixes using a different probe endpoint borrow the measured latency.
    private final Map<String, BitSet> borrowedUdp = new HashMap<>();
    private final Map<String, Integer> udpPorts = new HashMap<>();
    private final Set<String> isolated = new HashSet<>();

    // New deployment options may change routing. Only the known, uniform format may share.
    private static final Set<String> HOP_FIELDS = Set.of(
        "nodeId", "nodeName", "host", "port", "stunPort", "endpointName", "suffixKey"
    );
    private static final Set<String> ENDPOINT_FIELDS = Set.of(
        "nodeId", "name", "port", "stunPort", "suffixKey", "suffixNodeIds", "udpServiceName", "chainName", "echoHosts", "probe", "targetPorts", "domainEchoPort"
    );

    boolean isolated(String id) {
        return isolated.contains(id);
    }

    int pathPort(int path, Edge edge) {
        if (!borrowsUdp(path, edge.edgeId())) return edge.endpoint().port();
        return udpPorts.get(path + ":" + edge.edgeId());
    }

    boolean sharedUdp(String edgeId) {
        return borrowedUdp.containsKey(edgeId);
    }

    boolean borrowsUdp(int path, String edgeId) {
        BitSet borrowers = borrowedUdp.get(edgeId);
        return borrowers != null && borrowers.get(path);
    }

    private String measurementKey(String address) {
        return echo ? ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(address))
                    : ForwardChainTargets.endpointKey(address);
    }

    int targetColumn(String address) {
        if (address == null || stun) return -1;
        String key = measurementKey(address);
        for (int t = 0; t < targets.size(); t++) {
            if (key.equals(measurementKey(targets.get(t)))) return t;
        }
        return -1;
    }

    public ChainProbePlanner(ForwardChain c, String entryLabel) {
        business = ForwardChainTargets.effectiveTargets(c);
        echo = "udp_echo".equals(c.getProbeMode());
        stun = "udp_stun".equals(c.getProbeMode());
        targets = stun
            ? List.of("stun.l.google.com:19302")
            : echo
                ? ForwardChainTargets.distinctHosts(business)
                    .stream()
                    .map(h ->
                        ForwardChainTargets.formatAddress(h, Objects.requireNonNullElse(c.getUdpEchoPort(), 19302))
                    )
                    .toList()
                : business;
        var groups = JSON.parseArray(c.getHopsJson(), ForwardChainDto.Hop.class);
        depth = groups.size();
        var routes = JSON.parseArray(c.getPathsJson());
        var ports = JSON.parseObject(c.getEndpointPortsJson());
        var stages = new HashMap<String, JSONObject>();
        boolean split = Set.of("udp", "quic").contains(c.getProtocol());
        boolean udp = "udp".equals(c.getProtocol()) && (echo || stun);
        boolean nft = "nftables".equals(c.getEffectiveEngine()) || "nftables".equals(c.getChainEngine());
        String transport = "udp".equals(c.getProtocol()) && !udp ? "tcp" : c.getProtocol();
        String scope = udp ? "UDP_CHANNEL" : "udp".equals(c.getProtocol()) ? "COMPANION_TCP" : "RELAY";
        var names = new HashSet<String>();
        var listeners = new HashSet<List<Long>>();
        int fmt = ports.getIntValue("format");
        if (split && (fmt == 2 || fmt == 3) && ports.getJSONArray("endpoints") != null) {
            for (var ep : ports.getJSONArray("endpoints").toJavaList(JSONObject.class)) {
                if (!names.add(ep.getString("name")) ||
                    !listeners.add(List.of(ep.getLongValue("nodeId"), ep.getLongValue("port")))) invalid = true;
                if (stages.put(ep.getString("suffixKey"), ep) != null) invalid = true;
            }
        }
        nodes.put(c.getInNodeId(), entryLabel);
        long expected = 1;
        for (var group : groups) {
            expected *= group.getNodeIds().size();
            for (long node : group.getNodeIds()) if (nodes.put(node, "未命名节点") != null) invalid = true;
        }
        if (expected != routes.size() || depth == 0 || targets.isEmpty()) invalid = true;
        int current = Objects.requireNonNullElse(c.getSelectedPathIndex(), 0);
        if (current < 0 || current >= routes.size()) invalid = true;
        var seen = new HashSet<List<Long>>();
        for (int i = 0; i < routes.size(); i++) {
            var route = routes.getJSONObject(i);
            var hops = route.getJSONArray("hops");
            if (hops == null || hops.size() != depth) {
                invalid = true;
                continue;
            }
            var ids = hops
                .toJavaList(JSONObject.class)
                .stream()
                .map(h -> h.getLong("nodeId"))
                .toList();
            if (!seen.add(ids) || !("fcroute_" + c.getId() + "_" + i).equals(route.getString("name"))) invalid = true;
            String source = "E",
                service = "fc_" + c.getId() + "_tcp";
            boolean sourceUniform = true;
            long prev = c.getInNodeId();
            var links = new ArrayList<String>();
            for (int k = 0; k < depth; k++) {
                var hop = hops.getJSONObject(k);
                long node = ids.get(k);
                String dest = "N" + node;
                boolean valid = groups.get(k).getNodeIds().contains(node);
                String host = hop.getString("host");
                // Segment commands carry host and port separately. Go joins them at dial time.
                if (host != null && host.startsWith("[") && host.endsWith("]") && host.contains(":")) {
                    host = host.substring(1, host.length() - 1);
                }
                nodes.put(node, hop.getString("nodeName") == null ? "未命名节点" : hop.getString("nodeName"));
                int port = hop.getIntValue("port");
                String name = "fcx_" + c.getId() + "_" + node;
                String suffix = "";
                boolean uniform = HOP_FIELDS.containsAll(hop.keySet());
                if (split) {
                    suffix = ids.subList(k, depth).stream().map(String::valueOf).collect(Collectors.joining("_"));
                    var ep = stages.get(suffix);
                    uniform &= ep != null && ENDPOINT_FIELDS.containsAll(ep.keySet());
                    if (ep != null && ep.containsKey("probe")) {
                        JSONObject probe = ep.getJSONObject("probe");
                        boolean known = fmt == 3 && nft && probe != null &&
                                Set.of("kind", "port", "service").equals(probe.keySet()) &&
                                Objects.equals(probe.getString("kind"), Objects.requireNonNullElse(c.getProbeMode(), "tcp")) &&
                                Objects.equals(probe.getString("service"), ep.getString("name") + "_probe") &&
                                probe.getIntValue("port") > 0 && probe.getIntValue("port") == ep.getIntValue("stunPort");
                        uniform &= known;
                        if (probe == null || probe.getIntValue("port") != ep.getIntValue("stunPort")) invalid = true;
                    }
                    name = hop.getString("endpointName");
                    valid &=
                        ep != null &&
                        suffix.equals(hop.getString("suffixKey")) &&
                        name != null &&
                        name.startsWith("fcx_" + c.getId() + "_") &&
                        name.equals(ep.getString("name")) &&
                        node == ep.getLongValue("nodeId") &&
                        port == ep.getIntValue("port") &&
                        ep.getJSONArray("suffixNodeIds") != null &&
                        ids.subList(k, depth).equals(ep.getJSONArray("suffixNodeIds").toJavaList(Long.class));
                    if (udp || nft) {
                        port = ep == null ? 0 : ep.getIntValue("stunPort");
                        valid &= k > 0 || port == hop.getIntValue("stunPort");
                    }
                } else valid &= port == ports.getIntValue(String.valueOf(node));
                var endpoint = new Endpoint(udp ? name + "_stun" : name, host, port);
                links.add(
                    add(
                        source,
                        dest,
                        k + 1,
                        prev,
                        node,
                        service,
                        endpoint,
                        transport,
                        udp ? "UDP_LOCAL" : "RELAY_LOCAL",
                        scope,
                        suffix,
                        valid,
                        udp && Objects.equals(c.getSelectedPathIndex(), i)
                    )
                );
                if (!uniform || !sourceUniform) isolated.add(links.get(k));
                sourceUniform = uniform;
                source = dest;
                service = name;
                prev = node;
            }
            var ends = new ArrayList<String>();
            for (int t = 0; t < targets.size(); t++) {
                String address = targets.get(t);
                String kind = stun ? "STUN_TARGET" : echo ? "UDP_ECHO_TARGET" : "TCP_TARGET";
                ends.add(
                    add(
                        source,
                        "T" + (t + 1),
                        depth + 1,
                        prev,
                        null,
                        service,
                        new Endpoint(
                            "",
                            ForwardChainTargets.extractHost(address),
                            ForwardChainTargets.extractPort(address)
                        ),
                        echo || stun ? "udp" : "tcp",
                        kind,
                        kind,
                        "",
                        true,
                        false
                    )
                );
            }
            paths.add(new PathRef(i, route.getString("name"), List.copyOf(links), List.copyOf(ends)));
        }
        // The incumbent may appear after other paths. Compare against the final representative.
        if (udp && !invalid) for (var path : paths) {
            var hops = routes.getJSONObject(path.pathIndex()).getJSONArray("hops");
            for (int k = 0; k < depth; k++) {
                String id = path.links().get(k);
                if (!edges.get(id).suffix().equals(hops.getJSONObject(k).getString("suffixKey"))) {
                    udpPorts.put(path.pathIndex() + ":" + id, stages.get(hops.getJSONObject(k).getString("suffixKey")).getIntValue("stunPort"));
                    borrowedUdp.computeIfAbsent(id, ignored -> new BitSet()).set(path.pathIndex());
                }
            }
        }
        vertices.add(new Vertex("E", "ENTRY", 0, entryLabel, c.getInNodeId()));
        for (int i = 0; i < depth; i++) for (Long n : groups.get(i).getNodeIds())
            vertices.add(new Vertex("N" + n, i == depth - 1 ? "EXIT" : "HOP", i + 1, nodes.get(n), n));
        for (int t = 0; t < targets.size(); t++) vertices.add(
            new Vertex("T" + (t + 1), "TARGET", depth + 1, stun ? "Google STUN" : targets.get(t), null)
        );
    }

    private String add(
        String from,
        String to,
        int col,
        long src,
        Long dest,
        String service,
        Endpoint ep,
        String transport,
        String kind,
        String scope,
        String suffix,
        boolean valid,
        boolean preferEndpoint
    ) {
        valid &=
            ep.port > 0 &&
            ep.port <= 65535 &&
            ep.host != null &&
            !ep.host.isBlank() &&
            !Set.of("0.0.0.0", "::", "[::]").contains(ep.host);
        if (!valid) invalid = true;
        String logical = from + "-" + to;
        // UDP_LOCAL stops at the next node. Whole-path probes still use each route's own stunPort.
        var key = "UDP_LOCAL".equals(kind)
            ? List.<Object>of(src, dest, transport, kind)
            : List.<Object>of(logical, ep, transport, kind, suffix, valid);
        String id = physical.computeIfAbsent(key, ignored -> "e" + edges.size());
        if (preferEndpoint || !edges.containsKey(id)) {
            edges.put(
                id,
                new Edge(id, logical, from, to, col, src, dest, service, ep, transport, kind, scope, suffix, valid)
            );
        }
        return id;
    }
}
