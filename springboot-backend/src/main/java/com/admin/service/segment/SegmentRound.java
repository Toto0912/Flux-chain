package com.admin.service.segment;

import static com.admin.service.segment.ChainProbePlanner.*;

import com.admin.common.dto.GostDto;
import com.admin.common.utils.UdpEchoKeyUtil;
import com.admin.common.utils.NftProbeScope;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.ForwardChain;
import com.admin.service.ForwardChainProbeExecutor;
import com.alibaba.fastjson2.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public final class SegmentRound {

    public record Sample(String state, Double latencyMs, String phase, String reason, boolean reused, long sampledAt) {
        public static Sample unknown(String reason) {
            return new Sample("UNKNOWN", null, "CONTROL", reason, false, System.currentTimeMillis());
        }

        public static Sample parse(JSONObject d) {
            String state = d.getString("state"),
                phase = d.getString("phase"),
                reason = d.getString("reason");
            if (
                phase == null ||
                !Set.of("PREPARE", "CONTROL", "RESOLVE", "DIAL", "HANDSHAKE", "LOCAL_ACK", "TARGET").contains(phase)
            ) return unknown("INVALID_RESULT");
            long now = System.currentTimeMillis();
            if (
                "UP".equals(state) &&
                reason == null &&
                ("TARGET".equals(phase) || "LOCAL_ACK".equals(phase)) &&
                d.get("latencyMs") instanceof Number n &&
                Double.isFinite(n.doubleValue()) &&
                n.doubleValue() >= 0
            ) return new Sample(state, n.doubleValue(), phase, null, d.getBooleanValue("reused"), now);
            if (
                "DOWN".equals(state) &&
                d.get("latencyMs") == null &&
                Set.of("DIAL", "TARGET", "LOCAL_ACK").contains(phase) &&
                reason != null &&
                Set.of("REFUSED", "UNREACHABLE", "PROBE_TIMEOUT").contains(reason)
            ) return new Sample(state, null, phase, reason, d.getBooleanValue("reused"), now);
            if (
                "UNKNOWN".equals(state) &&
                reason != null &&
                Set.of(
                    "AUTH_ERROR",
                    "HANDSHAKE_ERROR",
                    "CANCELLED",
                    "ECHO_CONFIG_ERROR",
                    "DNS_ERROR",
                    "BUSY",
                    "UNSUPPORTED",
                    "MISSING_ENDPOINT"
                ).contains(reason)
            ) return new Sample(state, null, phase, reason, false, now);
            return unknown("INVALID_RESULT");
        }
    }

    public final ChainProbePlanner graph;
    public final ForwardChain chain;
    final SegmentSamplingPlan plan;
    private Set<String> extras = Set.of();

    boolean extra(String id) {
        return extras.contains(id);
    }

    int extraCount() {
        return extras.size();
    }

    SegmentSamplingPlan.Binding resolve(int path, String id) {
        return plan.resolve(path, id, samples);
    }
    public final String deployment,
        round = UUID.randomUUID().toString();
    public final long startedAt = System.currentTimeMillis();
    public final int number;
    public final Map<Long, String> sessions = new HashMap<>();
    final Map<String, NftProbeScope.Stamp> stamps = new LinkedHashMap<>();
    private Map<String, Sample> reusable = Map.of();
    private int family;

    boolean addressesCurrent() {
        // Missing versions invalidate only their own samples. A stable lack
        // of evidence must not force a new round on every scheduler tick.
        return stamps.values().stream().noneMatch(NftProbeScope.Stamp::changed);
    }

    // Only a DNS-triggered round may borrow measurements. Keep the original
    // timestamps so repeated changes cannot make an old measurement immortal.
    void reuseUnchanged(Map<String,NftProbeScope.Stamp> previous, Map<String,Sample> prior) {
        if (!useSegments() || stamps.isEmpty() || !stamps.keySet().equals(previous.keySet())) return;
        long limit = Math.min(chain.getProbeIntervalMs(), 60_000);
        var usable = new HashMap<String,Sample>();
        for (Edge e : plan.primary) {
            String key = e.edgeId();
            Sample s = prior.get(key);
            if (s != null && "UP".equals(s.state) && s.sampledAt <= startedAt && startedAt-s.sampledAt < limit &&
                    Objects.equals(stamps.get(key), previous.get(key))) usable.put(key,s);
        }
        reusable = usable;
    }

    public final List<String> warnings = new ArrayList<>();
    public final AtomicInteger prepares = new AtomicInteger(),
        probes = new AtomicInteger();
    public String degraded;
    public volatile boolean cancelled;
    public Map<String, Sample> samples = Map.of();
    public long deadline, sampledAt, elapsedMs, projectedMs;
    public final LongAdder prepareNanos = new LongAdder();
    private final LongAdder workNanos = new LongAdder();
    private final LongAdder completedTasks = new LongAdder();

    public long budgetMs() {
        return Math.max(30000, Math.min(120000, 2L * chain.getProbeIntervalMs()));
    }

    public long meanTaskNanos() {
        // Budget-exhausted tasks that never ran provide no duration observation.
        return workNanos.sum() / Math.max(1, completedTasks.sum());
    }

    // The slowest node and shared workers both bound throughput. No projection changes the winner.
    void estimateDuration(long recentNanos) {
        if (recentNanos <= 0 || degraded != null) return;
        Map<Long, Integer> jobs = new HashMap<>();
        for (Edge e : plan.primary) {
            jobs.merge(e.sourceNodeId(), 1, Integer::sum);
            if (e.destNodeId() != null) jobs.merge(e.destNodeId(), 1, Integer::sum);
        }
        int peak = jobs.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        int waves = Math.max((peak + 3) / 4, (plan.primary.size() + 15) / 16);
        projectedMs = TimeUnit.NANOSECONDS.toMillis(waves * recentNanos);
        if (projectedMs > budgetMs()) warnings.add("按上轮耗时预计分段任务会超出预算，未完成区段将标为未知");
    }

    public final Map<RouteVerifier.Pair, RouteVerifier.Reading> fallbackReadings = new LinkedHashMap<>();
    public RouteVerifier verifier;
    // Diagnostic only. Acknowledgement recovery can override the verification winner.
    public boolean reconciling, verificationBudgetExhausted;

    public SegmentRound(ForwardChain c, String label, String deployment, int number) {
        chain = c;
        graph = new ChainProbePlanner(c, label);
        this.deployment = deployment;
        this.number = number;
        if (graph.invalid) degraded = "部署路径或端点配置不匹配";
        else if (graph.edges.size() > 4096) degraded = "物理区段超过 4096 条，本轮使用完整路径";
        for (Long node : graph.nodes.keySet()) {
            String session = WebSocketServer.probeSession(node);
            if (session == null) continue;
            sessions.put(node, session);
            if (WebSocketServer.probeSession(node, "encryptedCommands", "chainSegmentProbeV1") == null) warnings.add(
                graph.nodes.get(node) + " 未支持分段探测"
            );
        }
        if (!graph.invalid && !graph.stun && NftProbeScope.required(c)) {
            family = NftProbeScope.family(c);
            for (var e : graph.edges.values()) if (e.destNodeId()==null) {
                stamps.put(e.edgeId(), NftProbeScope.capture(c,e.sourceNodeId(),e.endpoint().host(),e.endpoint().port(),graph.echo));
            }
        }
        Set<Long> missing = new LinkedHashSet<>();
        boolean nft = isNftChain();
        for (Edge e : graph.edges.values()) {
            if (nft && !graph.stun && !graph.echo) {
                if (sessions.containsKey(e.sourceNodeId()) && !WebSocketServer.supportsNftProbeV1(e.sourceNodeId())) {
                    missing.add(e.sourceNodeId());
                }
                if (e.destNodeId() != null && sessions.containsKey(e.destNodeId())
                        && !WebSocketServer.supportsNftProbeV1(e.destNodeId())) {
                    missing.add(e.destNodeId());
                }
                continue;
            }
            if (
                sessions.containsKey(e.sourceNodeId()) &&
                (!WebSocketServer.supportsProbe(e.sourceNodeId(), "segment_" + e.transport()) ||
                    (e.destNodeId() == null && !WebSocketServer.supportsProbe(e.sourceNodeId(), "targetProbe")))
            ) missing.add(e.sourceNodeId());
            if (
                sessions.containsKey(e.destNodeId()) &&
                WebSocketServer.probeSession(e.destNodeId(), "localAck", "segment_" + e.transport()) == null
            ) missing.add(e.destNodeId());
        }
        missing.forEach(n -> warnings.add(graph.nodes.get(n) + " 缺少对应传输能力"));
        if (!warnings.isEmpty() && degraded == null) degraded = "节点能力不足，本轮使用完整路径";
        plan = degraded == null ? new SegmentSamplingPlan(graph, Objects.requireNonNullElse(c.getSelectedPathIndex(), 0)) : null;
    }

    public boolean useSegments() {
        return degraded == null;
    }

    public boolean current(Long id) {
        return id == null || (sessions.containsKey(id) && sessions.get(id).equals(WebSocketServer.probeSession(id)));
    }

    public boolean stillValid() {
        // An initially offline node may reconnect with different capabilities mid-round.
        return !cancelled && addressesCurrent() && graph.nodes.keySet().stream()
            .allMatch(id -> Objects.equals(sessions.get(id), WebSocketServer.probeSession(id)));
    }

    public void collect(ForwardChainProbeExecutor executor) throws InterruptedException {
        if (degraded != null) return;
        long started = System.nanoTime();
        deadline = started + TimeUnit.MILLISECONDS.toNanos(budgetMs());
        var answers = new ConcurrentHashMap<String, Sample>();
        answers.putAll(reusable);
        collectBatch(executor, reusable.isEmpty() ? plan.primary :
                plan.primary.stream().filter(e -> !reusable.containsKey(e.edgeId())).toList(), answers);
        List<Edge> retry = stillValid() && System.nanoTime() < deadline ? plan.extras(answers) : List.of();
        if (!retry.isEmpty()) {
            extras = Set.copyOf(retry.stream().map(Edge::edgeId).toList());
            collectBatch(executor, retry, answers);
        }
        elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        sampledAt = System.currentTimeMillis();
        if (answers.size() < plan.primary.size() + retry.size()) warnings.add("分段探测超出预算，未完成区段标为未知");
        var sealed = new LinkedHashMap<String, Sample>();
        for (var batch : List.of(plan.primary, retry)) for (Edge e : batch) {
            var value = answers.get(e.edgeId());
            sealed.put(e.edgeId(), value == null ? Sample.unknown("ROUND_BUDGET") : value);
        }
        samples = Collections.unmodifiableMap(sealed);
        invalidateStale();
    }

    private void collectBatch(ForwardChainProbeExecutor executor, List<Edge> batch, Map<String, Sample> answers)
        throws InterruptedException {
        executor.probeSegments(batch, deadline, () -> !cancelled, e -> {
            long begin = System.nanoTime();
            if (cancelled || begin >= deadline) return;
            Sample value;
            try {
                value = measure(e);
            } catch (RuntimeException failure) {
                value = Sample.unknown("INVALID_RESULT");
            }
            long end = System.nanoTime();
            if (!cancelled && end < deadline) {
                answers.putIfAbsent(e.edgeId(), value);
                workNanos.add(end - begin);
                completedTasks.increment();
            }
        });
    }

    public void invalidateStale() {
        if (samples.isEmpty() || stillValid()) return;
        var updated = new LinkedHashMap<>(samples);
        for (String id : samples.keySet()) {
            Edge e = graph.edges.get(id);
            if (changed(e.sourceNodeId()) || changed(e.destNodeId())) updated.put(id, Sample.unknown("STALE_SESSION"));
            else if (stamps.containsKey(id) && !stamps.get(id).current()) updated.put(id, Sample.unknown("DNS_CHANGED"));
        }
        samples = Collections.unmodifiableMap(updated);
    }

    private boolean changed(Long node) {
        return node != null && !Objects.equals(sessions.get(node), WebSocketServer.probeSession(node));
    }

    private boolean isNftChain() {
        return "nftables".equals(chain.getEffectiveEngine()) || "nftables".equals(chain.getChainEngine());
    }

    private Sample measure(Edge e) {
        if (!current(e.sourceNodeId())) return Sample.unknown("SOURCE_OFFLINE");
        if (!current(e.destNodeId())) return Sample.unknown("PREPARE_UNAVAILABLE");
        if (isNftChain() && "RELAY_LOCAL".equals(e.kind()) && e.destNodeId() != null) {
            return measureNftTcpSegment(e);
        }
        JSONObject q = JSONObject.of(
            "chainId",
            chain.getId(),
            "deploymentId",
            deployment,
            "roundId",
            round,
            "edgeId",
            e.edgeId()
        );
        q.put("sourceNodeId", e.sourceNodeId());
        q.put("sourceService", e.sourceService());
        q.put("endpoint", e.endpoint());
        q.put("kind", e.kind());
        q.put("transport", e.transport());
        q.put("timeoutMs", chain.getProbeTimeoutMs());
        if (e.destNodeId() != null) {
            q.put("destNodeId", e.destNodeId());
            long requesting = System.nanoTime();
            if (cancelled || requesting >= deadline || !current(e.sourceNodeId()) || !current(e.destNodeId()))
                return Sample.unknown("STALE_SESSION");
            prepares.incrementAndGet();
            var prepared = call(e.destNodeId(), q, "PrepareChainSegmentV1");
            prepareNanos.add(System.nanoTime() - requesting);
            if (!prepared.containsKey("chainId")) return Sample.unknown(prepared.getString("reason"));
            if (
                !(prepared.get("ticket") instanceof String ticket) || !ticket.matches("[A-Za-z0-9_-]{64}")
            ) return Sample.unknown("INVALID_RESULT");
            if (
                System.nanoTime() - requesting > TimeUnit.MILLISECONDS.toNanos(14000 - chain.getProbeTimeoutMs())
            ) return Sample.unknown("TICKET_EXPIRED");
            q.put("ticket", ticket);
        } else {
            q.put("targetRef", e.to());
            var stamp = stamps.get(e.edgeId());
            if (stamp != null) {
                if (!stamp.current()) return Sample.unknown("DNS_CHANGED");
                q.put("domain", NftProbeScope.request(chain,stamp,family,e.sourceService(),graph.echo));
            }
            if (graph.echo) q.put("echoKey", UdpEchoKeyUtil.getEchoKey());
        }
        if (cancelled || !current(e.sourceNodeId()) || !current(e.destNodeId())) return Sample.unknown("STALE_SESSION");
        if (System.nanoTime() >= deadline) return Sample.unknown("ROUND_BUDGET");
        probes.incrementAndGet();
        var data = call(e.sourceNodeId(), q, "ProbeChainSegmentV1");
        var stamp = stamps.get(e.edgeId());
        if (stamp != null && !stamp.confirms(data))
            return Sample.unknown("DNS_CHANGED");
        if (!data.containsKey("state")) return Sample.unknown(
            data.containsKey("chainId") ? "INVALID_RESULT" : data.getString("reason")
        );
        Sample sample = Sample.parse(data);
        if ("UNKNOWN".equals(sample.state())) return sample;
        String expectedPhase = e.destNodeId() == null ? "TARGET" : "LOCAL_ACK";
        boolean relayDial = e.destNodeId() != null && "DIAL".equals(sample.phase());
        if ((!relayDial && !expectedPhase.equals(sample.phase())) ||
            (sample.latencyMs() != null && sample.latencyMs() > chain.getProbeTimeoutMs())) {
            return Sample.unknown("INVALID_RESULT");
        }
        return sample;
    }

    private JSONObject call(long node, JSONObject q, String type) {
        GostDto[] result = new GostDto[1];
        WebSocketServer.withBudget(deadline, () -> {
            result[0] = WebSocketServer.withProbeSessions(sessions, () ->
                WebSocketServer.send_msg(node, q, type, "chainSegmentProbeV1")
            );
            return true;
        });
        var r = result[0];
        if (r == null || !Objects.equals(0, r.getCode())) return JSONObject.of(
            "reason",
            r != null && (Objects.equals(429, r.getCode()) || "PRE_SEND_BUSY".equals(r.getTransportStatus()))
                ? "BUSY"
                : r != null && Objects.equals(1, r.getCode())
                    ? "AUTH_ERROR"
                    : "CONTROL_TIMEOUT"
        );
        if (
            !(r.getData() instanceof JSONObject d) ||
            !(d.get("chainId") instanceof Number id) ||
            !(id instanceof Integer || id instanceof Long) ||
            chain.getId() != id.longValue() ||
            !deployment.equals(d.get("deploymentId")) ||
            !round.equals(d.get("roundId")) ||
            !q.get("edgeId").equals(d.get("edgeId"))
        ) return JSONObject.of("reason", "INVALID_RESULT");
        return d;
    }

    private Sample measureNftTcpSegment(Edge e) {
        long requesting = System.nanoTime();
        if (cancelled || requesting >= deadline || !current(e.sourceNodeId()) || !current(e.destNodeId())) {
            return Sample.unknown("STALE_SESSION");
        }
        long rev = chain.getConfirmedRev() != null && chain.getConfirmedRev() > 0 ? chain.getConfirmedRev() : 1L;
        JSONObject scope = new JSONObject();
        scope.put("chainId", chain.getId());
        scope.put("deploymentId", deployment);
        scope.put("revision", rev);
        scope.put("roundId", round);
        scope.put("session", sessions.getOrDefault(e.destNodeId(), ""));
        scope.put("source", e.sourceNodeId());
        scope.put("destination", e.destNodeId());
        scope.put("suffix", e.suffix() == null ? "" : e.suffix());
        scope.put("nonce", UUID.randomUUID().toString());

        prepares.incrementAndGet();
        JSONObject issueReq = new JSONObject();
        issueReq.put("action", "issue");
        issueReq.put("scope", scope);
        issueReq.put("listenPort", e.endpoint().port());
        issueReq.put("allowedKind", "TCP_LOCAL");
        JSONObject prepared = callCap(e.destNodeId(), issueReq, "NftProbeTcpSegment", "nftProbeV1");
        prepareNanos.add(System.nanoTime() - requesting);
        String ticket = prepared.getString("ticket");
        if (ticket == null || ticket.isBlank()) {
            String reason = prepared.getString("reason");
            return Sample.unknown(reason != null ? reason : "PREPARE_UNAVAILABLE");
        }
        if (cancelled || !current(e.sourceNodeId()) || !current(e.destNodeId())) return Sample.unknown("STALE_SESSION");
        if (System.nanoTime() >= deadline) return Sample.unknown("ROUND_BUDGET");

        String host = e.endpoint().host();
        String addr = (host != null && host.contains(":") && !host.startsWith("["))
                ? "[" + host + "]:" + e.endpoint().port()
                : host + ":" + e.endpoint().port();
        JSONObject probeReq = new JSONObject();
        probeReq.put("action", "probeLocal");
        probeReq.put("addr", addr);
        probeReq.put("scope", scope);
        probeReq.put("ticket", ticket);
        probeReq.put("timeoutMs", chain.getProbeTimeoutMs());

        probes.incrementAndGet();
        JSONObject data = callCap(e.sourceNodeId(), probeReq, "NftProbeTcpSegment", "nftProbeV1");
        if (!data.containsKey("state")) {
            return Sample.unknown(data.getString("reason") != null ? data.getString("reason") : "INVALID_RESULT");
        }
        Sample sample = Sample.parse(data);
        if ("UNKNOWN".equals(sample.state())) return sample;
        if ("UP".equals(sample.state()) && !"LOCAL_ACK".equals(sample.phase())) {
            return Sample.unknown("INVALID_RESULT");
        }
        if (sample.latencyMs() != null && sample.latencyMs() > chain.getProbeTimeoutMs()) {
            return Sample.unknown("INVALID_RESULT");
        }
        return sample;
    }

    private JSONObject callCap(long node, JSONObject q, String type, String cap) {
        GostDto[] result = new GostDto[1];
        WebSocketServer.withBudget(deadline, () -> {
            result[0] = WebSocketServer.withProbeSessions(sessions, () ->
                WebSocketServer.send_msg(node, q, type, cap)
            );
            return true;
        });
        var r = result[0];
        if (r == null || !Objects.equals(0, r.getCode())) return JSONObject.of(
            "reason",
            r != null && (Objects.equals(429, r.getCode()) || "PRE_SEND_BUSY".equals(r.getTransportStatus()))
                ? "BUSY"
                : r != null && Objects.equals(1, r.getCode())
                    ? "AUTH_ERROR"
                    : "CONTROL_TIMEOUT"
        );
        if (r.getData() instanceof JSONObject d) return d;
        if (r.getData() == null) return JSONObject.of("reason", "INVALID_RESULT");
        JSONObject parsed = JSON.parseObject(JSON.toJSONString(r.getData()));
        return parsed != null ? parsed : JSONObject.of("reason", "INVALID_RESULT");
    }
}
