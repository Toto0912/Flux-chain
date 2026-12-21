package com.admin.service.nft;

import com.admin.common.utils.WebSocketServer;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/** Configuration belongs to an authenticated session, never to a static deployment digest. */
@Service
public final class NftDomainRuntime {
    public static final String INTERVAL = "nft_dns_refresh_interval";
    private final JdbcTemplate db;
    private final AtomicLong sequence = new AtomicLong();
    private volatile int seconds = 300;
    // true includes an ingress inventory refresh. An interval edit alone must
    // not advance guard versions and invalidate a concurrent deployment check.
    private final Map<Long, Boolean> pending = new ConcurrentHashMap<>();
    private final Set<Long> running = ConcurrentHashMap.newKeySet();
    private final ThreadPoolExecutor writers = new ThreadPoolExecutor(4, 4, 30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(128), r -> {
        Thread t = new Thread(r, "nft-domain-config");
        t.setDaemon(true);
        return t;
    });

    public NftDomainRuntime(JdbcTemplate db) { this.db = db; }

    public static String normalize(String value) {
        if (value == null) throw new IllegalArgumentException("缺少 DNS 刷新时间");
        String raw = value.trim();
        if (raw.isEmpty()) return "";
        if (raw.matches("[1-9][0-9]{1,3}")) {
            int n = Integer.parseInt(raw);
            if (n >= 30 && n <= 3600) return raw;
        }
        throw new IllegalArgumentException("DNS 刷新时间须为 30–3600 秒的整数，留空恢复默认值");
    }

    public int seconds() { return seconds; }

    long nextSequence() { return sequence.incrementAndGet(); }

    @PostConstruct
    public synchronized void reload() {
        try {
            String raw = normalize(db.queryForObject(
                    "SELECT COALESCE(MAX(value),'') FROM vite_config WHERE name=?", String.class, INTERVAL));
            int next = raw.isEmpty() ? 300 : Integer.parseInt(raw);
            if (seconds != next) {
                seconds = next;
                WebSocketServer.domainNodes().forEach(node -> queue(node, false));
            }
            dirty = false;
        } catch (RuntimeException unavailable) {
            dirty = true;
        }
    }

    private volatile boolean dirty;

    public boolean pending() { return dirty || !pending.isEmpty() || !running.isEmpty(); }

    public void queue(long node) {
        queue(node, true);
    }

    private void queue(long node, boolean guards) {
        if (!WebSocketServer.supportsNftDomainV1(node)) return;
        pending.merge(node, guards, Boolean::logicalOr);
        submit(node);
    }

    public void ingressChanged(long ingress) {
        // Rebuild only for nodes hosting an exit/forward of this ingress.
        try {
            db.queryForList("""
                    SELECT DISTINCT e.node_id FROM engine_resource e
                    JOIN engine_resource a ON a.owner_kind=e.owner_kind AND a.owner_id=e.owner_id
                       AND a.generation=e.generation
                    WHERE a.node_id=? AND a.role IN ('entry','forward') AND e.role IN ('forward','exit')
                    """, Long.class, ingress).forEach(this::queue);
        } catch (RuntimeException unavailable) {
            WebSocketServer.domainNodes().forEach(this::queue);
        }
    }

    @Scheduled(fixedDelay = 3000)
    public void retry() {
        if (dirty) {
            try { writers.execute(this::reload); } catch (RejectedExecutionException ignored) {}
        }
        pending.keySet().forEach(this::submit);
    }

    private void submit(long node) {
        if (!running.add(node)) return;
        try {
            writers.execute(() -> {
                Boolean guards = pending.remove(node);
                boolean complete = false;
                try {
                    if (guards == null) return;
                    String session = WebSocketServer.activeNftSessionId(node);
                    complete = session == null || !WebSocketServer.supportsNftDomainV1(node)
                            || sync(node, session, guards);
                } catch (RuntimeException transientFailure) {
                    // Retry against the current session and database on the scheduled pass.
                } finally {
                    if (guards != null && !complete) pending.merge(node, guards, Boolean::logicalOr);
                    running.remove(node);
                    if ((complete || guards == null) && pending.containsKey(node)) submit(node);
                }
            });
        } catch (RejectedExecutionException full) { running.remove(node); }
    }

    @PreDestroy public void shutdown() { writers.shutdownNow(); }

    public record Endpoint(long ingressNodeId, int family, String ip, int port, String protocol) {}
    public record Guard(String ownerKind, long ownerId, String deploymentRef, long guardSeq,
                        boolean complete, List<Endpoint> endpoints) {}

    public static List<Endpoint> endpoints(long ingress, int port, String ip, String serverIp) {
        Set<Endpoint> result = new LinkedHashSet<>();
        for (String raw : List.of(Objects.toString(ip, ""), Objects.toString(serverIp, ""))) {
            for (String host : raw.split("[,\\s]+")) {
                int family = ChainPlanCompiler.literalFamily(host);
                if (family == 0) continue;
                String literal = ChainPlanCompiler.unmapIpLiteral(host);
                for (String protocol : List.of("tcp", "udp"))
                    result.add(new Endpoint(ingress, family, literal, port, protocol));
            }
        }
        return List.copyOf(result);
    }

    private List<Guard> inventory(long node, long seq) {
        return db.query("""
            SELECT DISTINCT e.owner_kind,e.owner_id,e.generation,a.node_id,a.port,n.ip,n.server_ip
            FROM engine_resource e JOIN engine_resource a
              ON a.owner_kind=e.owner_kind AND a.owner_id=e.owner_id AND a.generation=e.generation
             AND a.role IN ('forward','entry') AND a.protocol='tcp'
            JOIN node n ON n.id=a.node_id
            LEFT JOIN forward f ON e.owner_kind='forward' AND f.id=e.owner_id
            WHERE e.node_id=? AND e.role IN ('forward','exit') AND e.engine='nftables'
              AND e.state NOT IN ('retired','draining')
              AND (e.target_json LIKE '%"ip":""%' OR f.target_health_config LIKE '%"udpTargets"%')
            ORDER BY e.owner_kind,e.owner_id,e.generation
            """, (rs,i) -> new Guard(rs.getString(1), rs.getLong(2), rs.getString(3), seq, true,
                endpoints(rs.getLong(4), rs.getInt(5), rs.getString(6), rs.getString(7))), node);
    }

    static List<List<Guard>> batches(List<Guard> guards) {
        List<List<Guard>> result = new ArrayList<>();
        List<Guard> batch = new ArrayList<>();
        int size = 0;
        for (Guard g : guards) {
            int bytes = JSON.toJSONBytes(g).length;
            if (!batch.isEmpty() && (batch.size() >= 64 || size + bytes > 96 * 1024)) {
                result.add(batch);
                batch = new ArrayList<>();
                size = 0;
            }
            batch.add(g);
            size += bytes;
        }
        if (!batch.isEmpty() || result.isEmpty()) result.add(batch);
        return result;
    }

    private boolean sync(long node, String session, boolean guards) {
        long seq = sequence.incrementAndGet();
        int value = seconds;
        boolean first = true;
        for (List<Guard> batch : batches(guards ? inventory(node, seq) : List.of())) {
            JSONObject request = JSONObject.of("schema", 2, "nodeId", node, "sessionId", session);
            if (first) request.putAll(Map.of("configSeq", seq, "dnsRefreshSeconds", value));
            if (!batch.isEmpty()) request.put("loopGuards", batch);
            if (!session.equals(WebSocketServer.activeNftSessionId(node))) return false;
            var response = WebSocketServer.withRpcBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(4),
                    () -> WebSocketServer.send_msg(node, request, "NftUpdateRuntimeConfig", "nftDomainV1"));
            if (response == null || !Objects.equals(response.getCode(), 0) || response.getData() == null) return false;
            var result = JSON.parseObject(JSON.toJSONString(response.getData()));
            if (result == null || !session.equals(result.getString("sessionId")) || result.getLongValue("nodeId") != node
                    || !result.getBooleanValue("success") || !result.getBooleanValue("persisted")) return false;
            if (first && (result.getLongValue("configSeq") != seq || result.getIntValue("dnsRefreshSeconds") != value)) return false;
            var acks = result.getJSONArray("guards");
            if (!batch.isEmpty() && (acks == null || acks.size() != batch.size())) return false;
            for (int i = 0; i < batch.size(); i++) {
                var ack = acks.getJSONObject(i);
                var g = batch.get(i);
                if (ack.getLongValue("guardSeq") != seq || !g.ownerKind().equals(ack.getString("ownerKind"))
                        || g.ownerId() != ack.getLongValue("ownerId") || !g.deploymentRef().equals(ack.getString("deploymentRef"))) return false;
            }
            first = false;
        }
        return session.equals(WebSocketServer.activeNftSessionId(node));
    }
}
