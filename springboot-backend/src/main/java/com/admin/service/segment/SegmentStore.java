package com.admin.service.segment;

import com.admin.common.lang.R;
import com.admin.common.utils.ForwardChainTargets;
import com.admin.common.utils.NftProbeScope;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.ForwardChain;
import com.alibaba.fastjson2.*;
import java.util.*;
import java.util.function.LongSupplier;

/** A snapshot is immutable serialized data, never the live paths or the command payloads. */
public final class SegmentStore {

    private static final int PAGE_SIZE = 100;

    // Decode at most one page per request, even when filtering a large multi-port snapshot.
    private static final class SampleIndex {
        final byte[][] rows;
        final String[] logicalIds;
        final int bytes;

        SampleIndex(List<JSONObject> samples) {
            rows = new byte[samples.size()][];
            logicalIds = new String[samples.size()];
            int size = 0;
            for (int i = 0; i < rows.length; i++) {
                rows[i] = JSON.toJSONBytes(samples.get(i));
                logicalIds[i] = samples.get(i).getString("logicalEdgeId");
                size += rows[i].length + 2 * logicalIds[i].length() + 2 * Long.BYTES;
            }
            bytes = size;
        }

        int read(String logical, int start, JSONObject out) {
            var page = new ArrayList<JSONObject>(PAGE_SIZE);
            int total = 0;
            for (int i = 0; i < rows.length; i++) {
                if (logical != null && !logical.equals(logicalIds[i])) continue;
                if (total >= start && page.size() < PAGE_SIZE) page.add(JSON.parseObject(rows[i]));
                total++;
            }
            out.put("samples", page);
            out.put("total", total);
            return total;
        }
    }

    // Keep only the selected exit and its business-to-measurement mapping.
    // The current FIFO choice may change between probe rounds.
    private record FifoExit(long node, String service, Map<String, String> columns) {
        static FifoExit of(ForwardChain c, ChainProbePlanner graph, ChainProbePlanner.PathRef route, boolean pending) {
            if (pending || graph.invalid || graph.stun || graph.business.size() < 2 || !"fifo".equals(c.getStrategy()))
                return null;
            var exit = graph.edges.get(route.targets().get(0));
            String service = exit.sourceService();
            if ("udp".equals(c.getProtocol()) && graph.echo) service += "_udp";
            var refs = new HashMap<String, String>();
            for (String address : graph.business) {
                int column = graph.targetColumn(address);
                if (column >= 0) refs.put(address, "T" + (column + 1));
            }
            return new FifoExit(exit.sourceNodeId(), service, Map.copyOf(refs));
        }
    }

    private record Snapshot(
        String id,
        String mode,
        String state,
        long at,
        long sampledAt,
        long meanNanos,
        Map<Long, String> sessions,
        Map<String, NftProbeScope.Stamp> stamps,
        Map<String, SegmentRound.Sample> readings,
        FifoExit fifo,
        byte[] body,
        SampleIndex samples,
        ControlComparison.Totals comparisons
    ) {
        boolean changed() {
            return stamps.values().stream().anyMatch(NftProbeScope.Stamp::changed);
        }

        int bytes() {
            return body.length + samples.bytes + 160 * readings.size() + 192 * stamps.size();
        }
    }

    // Only opening details touches the LRU order. The regular list refresh must not evict popular chains.
    private final Map<Long, Snapshot> cache = new LinkedHashMap<>();
    private final Map<Long, String> deployments = new HashMap<>();
    private final Map<Long, Integer> rounds = new HashMap<>();
    private final Map<Long, SegmentRound> active = new HashMap<>();
    private final LongSupplier clock;
    private final long budget;
    private long bytes;

    public SegmentStore() {
        this(System::currentTimeMillis, 64L << 20);
    }

    public SegmentStore(LongSupplier clock, long budget) {
        this.clock = clock;
        this.budget = budget;
    }

    public synchronized void invalidate(Long id) {
        var old = cache.remove(id);
        if (old != null) bytes -= old.bytes();
        var running = active.remove(id);
        if (running != null) running.cancelled = true;
        deployments.remove(id);
        rounds.remove(id);
    }

    // A changed session invalidates capability decisions as well as cached edge readings.
    private Snapshot latest(Long id) {
        Snapshot snapshot = cache.get(id);
        if (snapshot != null) {
            for (var entry : snapshot.sessions.entrySet()) {
                if (!Objects.equals(entry.getValue(), WebSocketServer.probeSession(entry.getKey()))) {
                    bytes -= cache.remove(id).bytes();
                    if (!active.containsKey(id)) {
                        deployments.remove(id);
                        rounds.remove(id);
                    }
                    return null;
                }
            }
        }
        return snapshot;
    }

    public synchronized boolean needsFirstRound(ForwardChain c) {
        var s = latest(c.getId());
        return !deployments.containsKey(c.getId()) || s != null && s.changed();
    }

    // Invalid deployments have still used their scheduled attempt. Drop any old success
    // without forcing a retry on every scheduler tick.
    public synchronized void rejectDeployment(long id) {
        invalidate(id);
        deployments.put(id, UUID.randomUUID().toString());
    }

    public synchronized SegmentRound start(ForwardChain c, String label) {
        long id = c.getId();
        var previous = latest(id);
        var round = new SegmentRound(
            c,
            label,
            deployments.computeIfAbsent(id, k -> UUID.randomUUID().toString()),
            rounds.merge(id, 1, Integer::sum)
        );
        if (previous != null) round.estimateDuration(previous.meanNanos);
        if (previous != null && previous.changed() && previous.sessions.equals(round.sessions))
            round.reuseUnchanged(previous.stamps,previous.readings);
        active.put(id, round);
        return round;
    }

    public synchronized void finish(SegmentRound round) {
        if (round != null && active.remove(round.chain.getId(), round) && !round.addressesCurrent())
            deployments.remove(round.chain.getId());
    }

    private String state(ForwardChain c, Snapshot s) {
        if (!Objects.equals(c.getStatus(), 1)) return "PAUSED";
        if (s != null && clock.getAsLong() - s.sampledAt > Math.max(30000, 2 * c.getProbeIntervalMs())) return "STALE";
        if (active.containsKey(c.getId())) return "RUNNING";
        return s == null ? "WAITING" : s.state;
    }

    public synchronized Map<String, Object> summary(ForwardChain c) {
        var s = latest(c.getId());
        var m = new LinkedHashMap<String, Object>();
        m.put("state", state(c, s));
        m.put("effectivePlan", s == null ? "segmented" : s.mode);
        if (s != null) {
            if (s.changed()) {
                m.put("state", "WAITING");
                m.put("dnsRefreshing", true);
                m.put("serverTime", clock.getAsLong());
                m.put("confirmedRev", c.getConfirmedRev());
            } else {
                m.put("snapshotId", s.id);
                m.put("finishedAt", s.at);
            }
            var exit = s.fifo;
            // A list and a detail request can complete out of order. Date the
            // selection even when it was withdrawn from the same snapshot.
            if (exit != null) m.put("serverTime", clock.getAsLong());
            if (exit != null && Objects.equals(c.getStatus(), 1) && c.getPendingOperation() == null) {
                String address = WebSocketServer.fifoTarget(exit.node, s.sessions.get(exit.node), exit.service);
                if (address != null) {
                    try {
                        String key = ForwardChainTargets.endpointKey(address);
                        exit.columns.forEach((label, column) -> {
                            if (ForwardChainTargets.endpointKey(label).equals(key))
                                m.put("fifoTarget", Map.of("address", label, "targetRef", column));
                        });
                    } catch (IllegalArgumentException | IndexOutOfBoundsException invalid) {
                        // Ignore an unrecognized address reported by a legacy node.
                    }
                }
            }
        }
        return m;
    }

    public R read(ForwardChain c, String known, String snapshot, String logical, Integer cursor, String business) {
        Snapshot s;
        JSONObject out = new JSONObject();
        synchronized (this) {
            out.putAll(summary(c));
            s = cache.remove(c.getId());
            if (s != null) cache.put(c.getId(), s);
        }
        out.put("chainId", c.getId());
        out.put("effectiveEngine", c.getEffectiveEngine());
        out.put("confirmedRev", c.getConfirmedRev());
        out.putIfAbsent("serverTime", clock.getAsLong());
        out.put("lastBusinessTarget", business);
        if (snapshot != null) {
            if (s == null || out.getBooleanValue("dnsRefreshing") || !s.id.equals(snapshot)) return R.err("快照已更换，请刷新拓扑");
            if (cursor != null && cursor < 0) return R.err("分页参数无效");
            int start = Objects.requireNonNullElse(cursor, 0);
            int total = s.samples.read(logical, start, out);
            if (start > total) return R.err("分页参数无效");
        } else if (s != null && !out.getBooleanValue("dnsRefreshing")) {
            if (s.id.equals(known)) out.put("unchanged", true);
            else {
                out.putAll(JSON.parseObject(s.body));
                out.put("comparisonStats", s.comparisons.summary());
            }
        } else {
            out.put("protocol", c.getProtocol());
            out.put("probeMode", c.getProbeMode());
            out.put("strategy", c.getStrategy());
            out.put("warnings", List.of(out.getBooleanValue("dnsRefreshing") ? "出口地址已变化，正在补测" : "等待探测"));
            try {
                var graph = new ChainProbePlanner(c, "入口");
                out.put("vertices", graph.vertices);
                out.put("targets", graph.targets);
                out.put("business", graph.business);
                int index = Objects.requireNonNullElse(c.getSelectedPathIndex(), 0);
                if (graph.invalid || index < 0 || index >= graph.paths.size()) {
                    out.put("warnings", List.of("部署路径或端点配置不匹配，请核对链配置"));
                    return R.ok(out);
                }
                var chosen = selection(c, graph, null);
                if (s != null) refreshingEdges(s, graph, out);
                out.put("selected", chosen);
                if (chosen.getBooleanValue("pending") && Objects.equals(1, c.getStatus())) out.put("state", "PENDING");
                out.put(
                    "confirmedNodes",
                    graph.paths
                        .get(index)
                        .links()
                        .stream()
                        .map(k -> graph.edges.get(k).to())
                        .toList()
                );
            } catch (RuntimeException ignored) {
                out.put("warnings", List.of("等待部署有效路径"));
            }
        }
        return R.ok(out);
    }

    // Keep the confirmed route visible during remeasurement. Only references
    // from the old graph are reusable. The old page cursor and end-to-end
    // verification no longer identify the live set of exit addresses.
    private static void refreshingEdges(Snapshot previous, ChainProbePlanner graph, JSONObject out) {
        var outdated = new HashSet<String>();
        previous.stamps.forEach((id, stamp) -> {
            var edge = graph.edges.get(id);
            if (edge != null && stamp.changed()) outdated.add(edge.logicalEdgeId());
        });
        var body = JSON.parseObject(previous.body);
        var edges = body.getJSONArray("edges");
        if (edges != null) {
            for (int i = 0; i < edges.size(); i++) {
                var e = edges.getJSONObject(i);
                if (outdated.contains(e.getString("id"))) {
                    edges.set(i, JSONObject.of("id",e.getString("id"),"from",e.getString("from"),
                            "to",e.getString("to"),"state","UNKNOWN"));
                }
            }
            out.put("edges",edges);
        }
        var samples = body.getJSONArray("samples");
        if (samples != null) {
            samples.removeIf(row -> outdated.contains(((JSONObject) row).getString("logicalEdgeId")));
            out.put("samples",samples);
            out.put("sampleCount",samples.size());
        }
        out.put("paths",graph.paths);
    }

    private static JSONObject savedSample(JSONArray samples, List<String> targets, int column) {
        if (samples == null) return null;
        for (int i = 0; i < samples.size(); i++) {
            JSONObject sample = samples.getJSONObject(i);
            String address = sample.getString("target");
            // Only legacy, dense rows can be read by position. Sparse rows carry target addresses.
            if (targets.get(column).equals(address) ||
                (address == null && samples.size() == targets.size() && i == column)) {
                return sample;
            }
        }
        return null;
    }

    private static JSONObject selection(ForwardChain c, ChainProbePlanner graph, RouteVerifier v) {
        int index = Objects.requireNonNullElse(c.getSelectedPathIndex(), 0);
        JSONObject path = JSON.parseArray(c.getPathsJson()).getJSONObject(index);
        var ref = graph.paths.get(index);
        String target = path.getString("activeTarget");
        if (target == null) target = path.getString("probeTarget");
        int t = Math.max(0, graph.targetColumn(target));
        if (v != null && v.winner.path() == index && target == null) t = v.winner.target();
        var samples = path.getJSONArray("probeSamples");
        if (v == null && target == null && ("round".equals(c.getStrategy()) || "rand".equals(c.getStrategy()))) {
            for (int i = 0; i < graph.targets.size(); i++) {
                var sample = savedSample(samples, graph.targets, i);
                if (sample != null && sample.get("latencyMs") != null) {
                    t = i;
                    break;
                }
            }
        }
        boolean pending = path.getBooleanValue("pathPending") || path.getBooleanValue("pairPending");
        JSONObject selected = JSONObject.of(
            "pathIndex",
            index,
            "pathName",
            ref.pathName(),
            "targetRef",
            "T" + (t + 1),
            "pending",
            pending
        );
        selected.put("activeTarget", path.getString("activeTarget"));
        selected.put("edgeIds", ref.edgeIds(t));
        if (v != null) {
            var pair = new RouteVerifier.Pair(index, t);
            selected.put("estimatedMs", v.estimates.get(pair).ms());
            var actual = v.checked.get(pair);
            if (actual != null) {
                selected.put("measuredMs", actual.ms());
                selected.put("verifiedAt", actual.at());
                selected.put("state", actual.state());
            }
        } else if (!pending && !graph.invalid && (graph.stun || !NftProbeScope.required(c))) {
            // A coverage row stores an average. Only display the reading for the named target.
            var sample = savedSample(samples, graph.targets, t);
            Double ms = path.getDouble("activeTargetLatency");
            if (ms == null && sample != null) ms = sample.getDouble("latencyMs");
            if (ms == null && samples == null) ms = path.getDouble("latencyMs");
            if (ms != null) selected.put("state", "UP");
            else if (sample != null) selected.put("state", sample.getString("state"));
            else if (samples == null && path.get("lastProbeTime") != null && Boolean.FALSE.equals(path.get("available"))) {
                selected.put("state", path.getBooleanValue("inconclusive") ? "UNKNOWN" : "DOWN");
            }
            selected.put("measuredMs", ms);
            selected.put("verifiedAt", path.getLong("lastProbeTime"));
        }
        return selected;
    }

    public void publish(SegmentRound r, ForwardChain saved, String reason) {
        if (r.cancelled) return;
        r.invalidateStale();
        var g = r.graph;
        var v = r.verifier;
        var selected = selection(saved, g, v);
        boolean pending = selected.getBooleanValue("pending");
        String effective = g.invalid || r.useSegments() ? "segmented" : "full";
        var data = JSONObject.of(
            "deploymentId",
            r.deployment,
            "roundId",
            r.round,
            "startedAt",
            r.startedAt
        );
        data.put("protocol", saved.getProtocol());
        data.put("probeMode", saved.getProbeMode());
        data.put("strategy", saved.getStrategy());
        data.put("degradedReason", r.degraded);
        data.put("vertices", g.vertices);
        data.put("targets", g.targets);
        data.put("business", g.business);
        data.put("selected", selected);
        data.put("sampledAt", r.sampledAt);
        int index = selected.getIntValue("pathIndex");
        var route = g.paths.get(index);
        var fifo = FifoExit.of(saved, g, route, pending);
        data.put("confirmedNodes", route.links().stream().map(k -> g.edges.get(k).to()).toList());
        // The default view compares all targets from this exit, even on a paged snapshot.
        var referenced = new HashSet<>(route.targets());
        if (r.plan != null && !r.samples.isEmpty()) {
            var bindings = new JSONArray();
            var borrowed = new ArrayList<String>();
            int target = Integer.parseInt(selected.getString("targetRef").substring(1)) - 1;
            for (String id : route.edgeIds(target)) {
                var edge = g.edges.get(id);
                var binding = r.resolve(index, id);
                var row = JSONObject.of("edgeId", id, "logicalEdgeId", edge.logicalEdgeId(),
                    "pathPort", g.pathPort(index, edge), "source", binding.source().name());
                if (binding.sample() != null) {
                    referenced.add(binding.edge().edgeId());
                    row.put("sampleEdgeId", binding.edge().edgeId());
                    row.put("samplePort", binding.edge().endpoint().port());
                    row.put("latencyMs", binding.sample().latencyMs());
                }
                if (binding.source() == SegmentSamplingPlan.Source.BORROWED || g.borrowsUdp(index, id)) borrowed.add(id);
                bindings.add(row);
            }
            selected.put("segmentBindings", bindings);
            if (!borrowed.isEmpty()) selected.put("borrowedEdgeIds", borrowed);
        }
        var samples = new ArrayList<JSONObject>();
        Map<String, JSONObject> edges = new LinkedHashMap<>();
        int[][] counts = new int[g.depth + 2][3];
        Set<Integer> conflicts = new HashSet<>();
        if (v != null) {
            for (var entry : v.checked.entrySet())
                if (entry.getValue().ms() != null) {
                    var pair = entry.getKey();
                    for (String id : g.paths.get(pair.path()).edgeIds(pair.target())) {
                        var s = r.samples.get(id);
                        if (s != null && "DOWN".equals(s.state()) && !g.borrowsUdp(pair.path(), id)) {
                            conflicts.add(g.edges.get(id).column());
                        }
                    }
                }
        }
        data.put("conflict", !conflicts.isEmpty());
        if (!conflicts.isEmpty()) r.warnings.add("分段与整链结果不一致");
        if (!r.samples.isEmpty()) for (var e : g.edges.values()) {
            var s = r.samples.get(e.edgeId());
            var edge = edges.computeIfAbsent(e.logicalEdgeId(), k -> {
                var row = JSONObject.of("id", k, "from", e.from(), "to", e.to());
                for (String key : List.of("expectedCount", "upCount", "downCount", "unknownCount",
                        "measuredUnknownCount", "unsampledCount")) row.put(key, 0);
                return row;
            });
            edge.put("expectedCount", edge.getIntValue("expectedCount") + 1);
            int[] group = counts[e.column()];
            group[0]++;
            if (s == null) {
                edge.put("unsampledCount", edge.getIntValue("unsampledCount") + 1);
                edge.put("unknownCount", edge.getIntValue("unknownCount") + 1);
                continue;
            }
            String field = s.state().toLowerCase(Locale.ROOT) + "Count";
            edge.put(field, edge.getIntValue(field) + 1);
            if ("UNKNOWN".equals(s.state())) edge.put("measuredUnknownCount", edge.getIntValue("measuredUnknownCount") + 1);
            if ("UP".equals(s.state())) group[1]++;
            if ("DOWN".equals(s.state()) && "RELAY".equals(e.evidenceScope())) group[2]++;
            var item = JSONObject.of(
                "edgeId",
                e.edgeId(),
                "logicalEdgeId",
                e.logicalEdgeId(),
                "port",
                e.endpoint().port(),
                "state",
                s.state()
            );
            item.put("host", e.endpoint().host());
            item.put("service", e.endpoint().service());
            item.put("suffix", e.suffix());
            item.put("transport", e.transport());
            item.put("reused", s.reused());
            item.put("phase", s.phase());
            item.put("reason", s.reason());
            item.put("latencyMs", s.latencyMs());
            item.put("sampledAt", s.sampledAt());
            item.put("evidenceScope", e.evidenceScope());
            if (r.plan != null && r.plan.shared(e.edgeId())) item.put("shared", true);
            item.put("samplingRole", r.extra(e.edgeId()) ? "EXTRA" : "PRIMARY");
            samples.add(item);
        }
        var hops = new JSONArray();
        for (int k = 1; k <= g.depth; k++) {
            int[] h = counts[k];
            hops.add(
                JSONObject.of(
                    "column",
                    k,
                    "inboundStatus",
                    h[1] > 0
                        ? "SOME_UP"
                        : h[0] > 0 && h[2] == h[0] && !conflicts.contains(k)
                            ? "ALL_DOWN"
                            : "INDETERMINATE"
                )
            );
        }
        for (var edge : edges.values()) {
            int n = edge.getIntValue("expectedCount"),
                up = edge.getIntValue("upCount");
            edge.put("memberCount", n);
            edge.put("scheduledCount", n - edge.getIntValue("unsampledCount"));
            edge.put(
                "state",
                up == n ? "UP" : up > 0 ? "PARTIAL" : edge.getIntValue("downCount") == n ? "DOWN" : "UNKNOWN"
            );
        }
        data.put("edges", edges.values());
        data.put("hops", hops);
        data.put("paths", g.paths);
        var decision = JSONObject.of(
            "reason",
            pending ? "PENDING_ACK" : reason,
            "totalPaths",
            g.paths.size(),
            "prepares",
            r.prepares.get(),
            "probes",
            r.probes.get()
        );
        decision.put("baselineEdgeCount", g.edges.size());
        decision.put("primaryCount", r.plan == null ? 0 : r.plan.primary.size());
        decision.put("extraCount", r.extraCount());
        decision.put("prepareTotalMs", r.prepareNanos.sum() / 1000000d);
        decision.put("segmentMs", r.elapsedMs);
        decision.put("segmentBudgetMs", r.budgetMs());
        if (r.projectedMs > 0) decision.put("projectedMs", r.projectedMs);
        if (v != null) {
            decision.put("shortlist", v.shortlist);
            ControlComparison.record(r, decision, !conflicts.isEmpty());
            decision.put("improvement", v.improvement);
            decision.put("verifiedPaths", v.checked.keySet().stream().map(RouteVerifier.Pair::path).distinct().count());
            decision.put("verifiedPairs", v.checked.size());
            decision.put("control", v.control);
            data.put(
                "checks",
                v.checked
                    .entrySet()
                    .stream()
                    .map(en ->
                        JSONObject.of(
                            "path",
                            en.getKey().path(),
                            "target",
                            en.getKey().target(),
                            "reading",
                            en.getValue()
                        )
                    )
                    .toList()
            );
        }
        data.put("decision", decision);
        data.put("warnings", r.warnings);
        data.put("sampleCount", samples.size());
        data.put(
            "samples",
            samples.size() <= 200
                ? samples
                : samples
                    .stream()
                    .filter(s -> referenced.contains(s.get("edgeId")))
                    .toList()
        );
        boolean partial = r.degraded != null || "KEPT_UNCERTAIN".equals(reason) ||
            (v != null && (v.uncertain || v.checked.values().stream().anyMatch(a -> "UNKNOWN".equals(a.state())))) ||
            samples.stream().anyMatch(s -> "UNKNOWN".equals(s.getString("state")));
        Map<Long, String> sessions = new HashMap<>();
        for (Long node : g.nodes.keySet()) sessions.put(node, r.sessions.get(node));
        long finished = clock.getAsLong();
        byte[] body = JSON.toJSONBytes(data);
        var sampleIndex = new SampleIndex(samples);
        synchronized (this) {
            long id = saved.getId();
            if (active.get(id) != r || !r.stillValid() || !r.deployment.equals(deployments.get(id))) return;
            Snapshot old = cache.get(id);
            if (old != null && old.id.equals(r.round)) return;
            var previous = old != null && old.sessions.equals(sessions)
                ? old.comparisons : ControlComparison.Totals.EMPTY;
            var snapshot = new Snapshot(
                r.round,
                effective,
                pending ? "PENDING" : partial ? "PARTIAL" : "READY",
                finished,
                r.sampledAt > 0 ? r.sampledAt : finished,
                r.meanTaskNanos(),
                sessions,
                Map.copyOf(r.stamps),
                r.stamps.isEmpty() ? Map.of() : Map.copyOf(r.samples),
                fifo,
                body,
                sampleIndex,
                previous.include(decision)
            );
            cache.remove(id);
            cache.put(id, snapshot);
            bytes += snapshot.bytes() - (old == null ? 0 : old.bytes());
            while (bytes > budget) {
                var iter = cache.values().iterator();
                bytes -= iter.next().bytes();
                iter.remove();
            }
        }
    }
}
