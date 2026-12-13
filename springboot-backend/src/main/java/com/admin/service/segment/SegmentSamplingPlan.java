package com.admin.service.segment;

import com.admin.common.utils.ForwardChainTargets;
import com.admin.service.segment.ChainProbePlanner.Edge;
import com.admin.service.segment.SegmentRound.Sample;
import java.util.*;

/** One deployment and round only. Members remain original edges, never synthesized endpoints. */
final class SegmentSamplingPlan {
    private static final int MAX_EXTRA = 16;
    private record Key(int column, long from, long to, String host, String transport, String kind, String scope) {}
    private record Group(Edge primary, Edge spare, boolean incumbent) {}
    enum Source { DIRECT, BORROWED, UNSAMPLED }
    record Binding(Source source, Edge edge, Sample sample) {}

    final List<Edge> primary;
    private final List<Group> groups;
    private final Map<String, Group> membership = new HashMap<>();
    private final ChainProbePlanner graph;

    SegmentSamplingPlan(ChainProbePlanner graph, int current) {
        this.graph = graph;
        var selected = new HashSet<>(graph.paths.get(current).links());
        var first = new HashMap<String, Integer>();
        for (var path : graph.paths) for (String id : path.links()) first.putIfAbsent(id, path.pathIndex());
        var order = Comparator.<Edge>comparingInt(e -> first.get(e.edgeId()))
            .thenComparing(Edge::suffix).thenComparingInt(e -> e.endpoint().port());
        var buckets = new LinkedHashMap<Key, List<Edge>>();
        for (var e : graph.edges.values()) {
            if (e.destNodeId() == null || !"RELAY_LOCAL".equals(e.kind()) || graph.isolated(e.edgeId())) continue;
            if (!("quic".equals(e.transport()) && "RELAY".equals(e.evidenceScope())) &&
                !("tcp".equals(e.transport()) && "COMPANION_TCP".equals(e.evidenceScope()))) continue;
            var key = new Key(e.column(), e.sourceNodeId(), e.destNodeId(),
                ForwardChainTargets.hostKey(e.endpoint().host()), e.transport(), e.kind(), e.evidenceScope());
            buckets.computeIfAbsent(key, ignored -> new ArrayList<>()).add(e);
        }
        var shared = new ArrayList<Group>();
        for (var members : buckets.values()) {
            if (members.size() < 2) continue;
            members.sort(order);
            Edge main = members.stream().filter(e -> selected.contains(e.edgeId())).findFirst().orElse(members.get(0));
            Edge spare = members.get(0) == main ? members.get(1) : members.get(0);
            var group = new Group(main, spare, selected.contains(main.edgeId()));
            shared.add(group);
            for (var e : members) membership.put(e.edgeId(), group);
        }
        shared.sort(Comparator.comparing(Group::incumbent).reversed()
            .thenComparingInt(g -> g.primary.column()).thenComparing(Group::primary, order));
        groups = List.copyOf(shared);
        primary = graph.edges.values().stream().filter(e -> {
            var group = membership.get(e.edgeId());
            return group == null || group.primary == e;
        }).toList();
    }

    List<Edge> extras(Map<String, Sample> answers) {
        var extra = new ArrayList<Edge>();
        for (var g : groups) {
            Sample result = answers.get(g.primary.edgeId());
            if (result != null && "DOWN".equals(result.state())) extra.add(g.spare);
            if (extra.size() == MAX_EXTRA) break;
        }
        return List.copyOf(extra);
    }

    String groupId(String id) {
        var group = membership.get(id);
        return group == null ? id : group.primary.edgeId();
    }

    boolean shared(String id) {
        return membership.containsKey(id) || graph.sharedUdp(id);
    }

    // Resolve against sealed samples, never against the post-switch selected path.
    Binding resolve(int path, String id, Map<String, Sample> samples) {
        var own = samples.get(id);
        if (graph.borrowsUdp(path, id)) return borrow(graph.edges.get(id), own);
        if (own != null) return new Binding(Source.DIRECT, graph.edges.get(id), own);
        var group = membership.get(id);
        if (group == null) return missing();
        var main = samples.get(group.primary.edgeId());
        if (main != null && main.latencyMs() != null) return borrow(group.primary, main);
        return borrow(group.spare, samples.get(group.spare.edgeId()));
    }

    private static Binding borrow(Edge e, Sample result) {
        return result != null && "UP".equals(result.state()) && result.latencyMs() != null
            ? new Binding(Source.BORROWED, e, result) : missing();
    }

    private static Binding missing() {
        return new Binding(Source.UNSAMPLED, null, null);
    }
}
