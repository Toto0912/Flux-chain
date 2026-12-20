package com.admin.service.nft;

import com.admin.common.dto.ForwardChainDto;
import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.EngineOperation;
import com.admin.entity.EngineResource;
import com.admin.entity.EngineUsageBinding;
import com.admin.entity.ForwardChain;
import com.admin.mapper.EngineOperationMapper;
import com.admin.mapper.EngineResourceMapper;
import com.admin.mapper.EngineUsageBindingMapper;
import com.admin.service.impl.ForwardChainServiceImpl;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Rebuild a stopped V2 chain as a new generation. Never grant a new lease to an old token. */
@Service
@Slf4j
public class ChainLeaseRecoveryService {
    public static final String FENCE = "lease_fence", SETTLE = "lease_settle", RETIRE = "lease_retire", DEPLOY = "lease_deploy";
    public static final String OPERATION = "chain_recover";
    public static boolean recovering(String phase) {
        return FENCE.equals(phase) || SETTLE.equals(phase) || RETIRE.equals(phase) || DEPLOY.equals(phase);
    }

    @Autowired private JdbcTemplate db;
    @Autowired private NftSchemaHealth schema;
    @Autowired private LeaseEligibility eligibility;
    @Autowired private NodeNftCapabilityRegistry capabilities;
    @Autowired private EngineResourceMapper resources;
    @Autowired private EngineUsageBindingMapper bindings;
    @Autowired private EngineOperationMapper operations;
    @Lazy @Autowired private EngineDeploymentService deployments;
    @Lazy @Autowired private EngineLeaseRecoveryService recoveryQueues;
    @Lazy @Autowired private ForwardChainServiceImpl chains;

    private record Signal(long id, long node) {}
    record Session(String ws, String nft, String instance) {}
    public record Proof(ForwardChain chain, String phase, Map<Long, Session> sessions, String inventory) {
        public Map<Long, String> sockets() {
            Map<Long, String> ids = new HashMap<>();
            sessions.forEach((node, session) -> ids.put(node, session.ws()));
            return ids;
        }
    }
    private final Set<Signal> signals = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean running = new AtomicBoolean();
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "nft-chain-recovery");
        t.setDaemon(true);
        return t;
    });
    private long cursor;
    private final Map<Long, Long> retryAfter = new HashMap<>();

    @PreDestroy public void stop() { worker.shutdownNow(); }

    // A reboot may invalidate a token long before the previous SQL lease_until.
    // A signal only requests an audit. It never authorizes a mutation.
    void signal(long id, long node) {
        signals.add(new Signal(id, node));
    }

    @Scheduled(fixedDelay = 4000, initialDelay = 3000)
    public void tick() {
        if (worker.isShutdown() || !running.compareAndSet(false, true)) return;
        worker.execute(() -> {
            try {
                scan();
            } catch (RuntimeException failure) {
                log.warn("转发链自动恢复扫描延后", failure);
            } finally {
                running.set(false);
            }
        });
    }

    private void scan() {
        if (!schema.isChainHealthy()) return;
        long now = System.currentTimeMillis();
        retryAfter.values().removeIf(t -> t <= now);
        // Include interrupted recoveries even when the last old resource was already retired.
        List<Long> page = db.queryForList("""
                SELECT f.id FROM forward_chain f LEFT JOIN chain_cleanup j ON j.chain_id=f.id
                WHERE f.id>? AND f.status=1 AND f.effective_engine='nftables' AND f.chain_engine='nftables'
                  AND (j.kind IN ('lease_fence','lease_settle','lease_retire','lease_deploy') OR
                    (j.chain_id IS NULL AND f.desired_rev=f.confirmed_rev AND EXISTS (
                     SELECT 1 FROM engine_resource r WHERE r.owner_kind='chain' AND r.owner_id=f.id
                       AND r.engine='nftables' AND r.state='active' AND r.generation=f.confirmed_rev
                       AND (r.lease_until IS NULL OR r.lease_until<=?))))
                ORDER BY f.id LIMIT 64
                """, Long.class, cursor, now);
        cursor = page.size() == 64 ? page.get(page.size()-1) : 0;
        Set<Long> ids = new LinkedHashSet<>(page);
        Map<Long, Set<Long>> reported = new HashMap<>();
        for (Signal s : signals) {
            if (!signals.remove(s)) continue;
            ids.add(s.id());
            reported.computeIfAbsent(s.id(), key -> new HashSet<>()).add(s.node());
        }
        for (long id : ids) {
            if (worker.isShutdown()) return;
            if (retryAfter.containsKey(id)) continue;
            try {
                attempt(id, reported.getOrDefault(id, Set.of()));
            } catch (RuntimeException failure) {
                retryAfter.put(id, System.currentTimeMillis() + 15_000);
                log.warn("转发链 #{} 自动恢复延后", id, failure);
            }
        }
    }

    static boolean enabled(ForwardChain c) {
        return c != null && Integer.valueOf(1).equals(c.getStatus()) && c.getUserId() != null
                && "nftables".equals(c.getChainEngine()) && "nftables".equals(c.getEffectiveEngine())
                && c.getConfirmedRev() != null && c.getConfirmedRev() > 0 && c.getPolicyEpoch() != null
                && c.getDesiredRev() != null && c.getDesiredRev() >= c.getConfirmedRev();
    }

    public boolean permitted(long id) {
        return schema.isChainHealthy() && !deployments.awaitingConfirmation("chain", id)
                && eligibility.deadlines(Set.of(id), true).getOrDefault(id, 0L) > System.currentTimeMillis() + 1000
                && !Boolean.TRUE.equals(db.queryForObject("""
                    SELECT EXISTS(SELECT 1 FROM engine_switch WHERE owner_kind='chain' AND owner_id=? AND finished_at IS NULL)
                    """, Boolean.class, id));
    }

    private Session session(long node) {
        String ws = WebSocketServer.activeSessionId(node), nft = WebSocketServer.activeNftSessionId(node);
        String instance = NodeClockSync.liveInstance(capabilities, node, ws, nft);
        if (instance == null || !WebSocketServer.supportsNftLeaseV2(node)) return null;
        var cap = capabilities.getFreshLive(node, ws);
        return cap != null && cap.isActiveVerified() && instance.equals(cap.getInstanceId())
                ? new Session(ws, nft, instance) : null;
    }

    Map<Long, Session> liveSessions(Collection<Long> nodes) {
        Map<Long, Session> result = new LinkedHashMap<>();
        for (long node : nodes) {
            Session live = session(node);
            if (live == null) return Map.of();
            result.put(node, live);
        }
        return result;
    }

    boolean current(EngineOperation op, Map<Long, Session> sessions, long deadline) {
        if (op == null || !OPERATION.equals(op.getOperationKind())) return false;
        long id = op.getOwnerId();
        long limit = eligibility.deadlines(Set.of(id), true).getOrDefault(id, 0L);
        return limit > System.currentTimeMillis() + 1000 && limit >= deadline
                && !sessions.isEmpty() && sessions.equals(liveSessions(sessions.keySet()))
                && Boolean.TRUE.equals(db.queryForObject("""
                    SELECT EXISTS(SELECT 1 FROM forward_chain f JOIN chain_cleanup j ON j.chain_id=f.id
                      WHERE f.id=? AND f.status=1 AND f.effective_engine='nftables' AND f.chain_engine='nftables'
                      AND f.desired_rev=? AND f.confirmed_rev=? AND f.policy_epoch=? AND j.kind='lease_deploy')
                    """, Boolean.class, id, op.getRev(), op.getExpectedRev(), op.getPolicyEpoch()));
    }

    private void attempt(long id, Set<Long> reported) {
        ForwardChain c = chains.getById(id);
        if (!enabled(c) || !permitted(id)) return;
        String phase = db.queryForObject("SELECT MAX(kind) FROM chain_cleanup WHERE chain_id=?", String.class, id);
        if (phase != null && !recovering(phase)) return;
        Set<Long> nodes = new LinkedHashSet<>();
        nodes.add(c.getInNodeId());
        for (var hop : JSON.parseArray(c.getHopsJson(), ForwardChainDto.Hop.class)) nodes.addAll(hop.getNodeIds());
        Map<Long, Session> sessions = liveSessions(nodes);
        if (sessions.isEmpty()) return;
        if (!recoveryQueues.withIdleNodes(nodes, () -> {
            Proof proof = inspect(c, phase, sessions, reported);
            if (proof == null) return;
            R result = chains.recoverExpiredChain(proof);
            if (Integer.valueOf(0).equals(result.getCode())) {
                log.info("nftables 转发链 #{} 已自动恢复，原版本 {}", id, proof.chain().getConfirmedRev());
            } else if (!Integer.valueOf(202).equals(result.getCode())) {
                retryAfter.put(id, System.currentTimeMillis() + 30_000);
                log.warn("转发链 #{} 恢复延后，{}", id, result.getMsg());
            }
        })) {
            // An ordinary rule is using a shared node. Retry the early signal next tick.
            reported.forEach(node -> signal(id, node));
        }
    }

    private Proof inspect(ForwardChain c, String phase, Map<Long, Session> sessions, Set<Long> reported) {
        long id = c.getId();
        Set<Long> nodes = sessions.keySet();
        if (phase != null) return new Proof(c, phase, sessions, null);
        if (!Objects.equals(c.getConfirmedRev(), c.getDesiredRev())) return null;
        Inventory inventory = inventory(c, nodes);
        if (inventory == null) return null;
        // The entry targets exactly one suffix. A stopped backup must not tear down a working path.
        Set<Long> path = selectedNodes(c);
        long now = System.currentTimeMillis();
        if (Collections.disjoint(reported, path) && inventory.rows.values().stream().noneMatch(r ->
                path.contains(r.getNodeId()) && (r.getLeaseUntil() == null || r.getLeaseUntil() <= now))) return null;
        boolean interrupted = false;
        for (long node : nodes) {
            var result = deployments.inspectOwnerForRecovery(node, "chain", id);
            var decision = evaluate(node, c.getPolicyEpoch(), sessions.get(node).instance(), inventory.rows, result, false);
            if (decision == State.UNKNOWN) {
                log.debug("转发链 #{} 等待节点 #{} 完整核实，{}", id, node, result == null ? null : result.error());
                return null;
            }
            if (decision == State.STOPPED && path.contains(node)) interrupted = true;
        }
        return interrupted ? new Proof(c, null, sessions, inventory.key) : null;
    }

    static Set<Long> selectedNodes(ForwardChain c) {
        var paths = JSON.parseArray(c.getPathsJson());
        int selected = Objects.requireNonNullElse(c.getSelectedPathIndex(), 0);
        if (paths == null || selected < 0 || selected >= paths.size()) return Set.of();
        Set<Long> path = new LinkedHashSet<>();
        path.add(c.getInNodeId());
        for (var hop : paths.getJSONObject(selected).getJSONArray("hops").toJavaList(JSONObject.class))
            path.add(hop.getLong("nodeId"));
        return path;
    }

    enum State { LIVE, STOPPED, UNKNOWN }

    static State evaluate(long node, long epoch, String instance, Map<String, EngineResource> rows,
                          EngineDeploymentService.OwnerAuditResult result, boolean afterFence) {
        if (result == null || !result.ok() || !instance.equals(result.instanceId()) || result.policyEpoch() != epoch
                || result.anyPendingIntent() || result.anyCounterGap() || result.oldestPendingAgeMs() < 0 || result.oldestPendingAgeMs() > 5000
                || result.resources() == null || result.resources().isEmpty()) return State.UNKNOWN;
        Set<String> seen = new HashSet<>();
        State state = null;
        long tail = 0, oldest = 0;
        for (var item : result.resources()) {
            if (item == null || !seen.add(item.resourceId())) return State.UNKNOWN;
            var expected = rows.get(item.resourceId());
            // Only entry resources are billed. Relays/exits have no binding or meter epoch on the node.
            if (expected == null || !Objects.equals(node, expected.getNodeId())
                    || !Objects.equals(item.generation(), expected.getGeneration()) || item.policyEpoch() != epoch
                    || !Objects.equals(item.transport(), expected.getProtocol())
                    || !Objects.equals(item.bindingId(), expected.getBindingId())
                    || (item.bindingId() == null ? item.meterEpoch() != 0 : !Objects.equals(item.meterEpoch(), expected.getMeterEpoch()))
                    || item.pendingIntent() || item.finalizedFlag() || item.hasCounterGap()
                    || item.oldestPendingAgeMs() < 0 || item.ackedSeq() < 0) return State.UNKNOWN;
            State current;
            if ("active".equals(item.state()) && item.leased() && !item.fenced()
                    && (item.pauseReason() == null || item.pauseReason().isEmpty())) current = State.LIVE;
            else if ("paused".equals(item.state()) && !item.leased() && item.fenced()
                    && item.pauseReason() != null && (afterFence ? "EXPLICIT_FENCE".equals(item.pauseReason())
                    : EngineLeaseRecoveryService.ALLOWED_PAUSE_REASONS.contains(item.pauseReason()))) current = State.STOPPED;
            else return State.UNKNOWN;
            // SampleBeforeInspect samples all owners on the node. Reconnecting clients and
            // other chains' audits can add several batches in one 5 s upload period. Only
            // a contiguous, recent tail on a live entry can proceed to fencing, never to activation.
            if (item.pendingUsageCount() != 0 || !item.settled() || item.lastSeq() != item.ackedSeq()) {
                if (afterFence || current != State.LIVE || !"entry".equals(expected.getRole())
                        || item.settled() || item.pendingUsageCount() <= 0
                        || item.lastSeq() - item.ackedSeq() != item.pendingUsageCount()) return State.UNKNOWN;
                tail += item.pendingUsageCount();
                oldest = Math.max(oldest, item.oldestPendingAgeMs());
            } else if (item.oldestPendingAgeMs() != 0) return State.UNKNOWN;
            if (state != null && state != current) return State.UNKNOWN;
            state = current;
        }
        if (result.totalPendingUsage() != tail || result.oldestPendingAgeMs() != oldest || result.anyUnsettled() != (tail > 0)) return State.UNKNOWN;
        return seen.size() == rows.values().stream().filter(r -> Objects.equals(node, r.getNodeId())).count()
                ? state : State.UNKNOWN;
    }

    private record Inventory(Map<String, EngineResource> rows, String key) {}

    private List<EngineUsageBinding> openBindings(long id) {
        return bindings.selectList(new QueryWrapper<EngineUsageBinding>().eq("owner_kind", "chain")
                .eq("owner_id", id).and(q -> q.isNull("settlement_status").or().ne("settlement_status", "SETTLED")));
    }

    private Inventory inventory(ForwardChain c, Set<Long> nodes) {
        var snapshot = JSON.parseObject(c.getEndpointPortsJson());
        if (snapshot == null || snapshot.getIntValue("format") != 3
                || !Objects.equals(c.getConfirmedRev(), snapshot.getLong("confirmedRevision"))
                || !Objects.equals(c.getPolicyEpoch(), snapshot.getLong("policyEpoch"))) return null;
        String opId = snapshot.getString("deploymentId");
        var op = opId == null ? null : operations.selectById(opId);
        if (op == null || !EngineDeploymentService.PHASE_CONFIRMED.equals(op.getPhase())
                || !"chain".equals(op.getOwnerKind()) || !Objects.equals(c.getId(), op.getOwnerId())
                || !Objects.equals(c.getConfirmedRev(), op.getRev()) || !Objects.equals(c.getPolicyEpoch(), op.getPolicyEpoch()))
            return null;
        var plan = JSON.parseObject(op.getNewPlan());
        var groups = EngineDeploymentService.nodePlans(plan);
        if (groups == null || groups.size() != nodes.size() || plan.getBooleanValue("paused")
                || !Objects.equals(c.getInNodeId(), plan.getLong("entryNodeId"))
                || !Objects.equals(c.getInPort(), plan.getInteger("inPort"))) return null;
        var open = openBindings(c.getId());
        if (open.size() != 1) return null;
        var binding = open.get(0);
        if (!"ACTIVE".equals(binding.getSettlementStatus()) || !Objects.equals(c.getUserId(), binding.getUserId())
                || !Objects.equals(c.getInNodeId(), binding.getNodeId()) || binding.getBindingId() == null
                || !binding.getBindingId().equals(plan.getString("entryBindingId"))) return null;

        Map<String, EngineResource> rows = new HashMap<>();
        for (var r : resources.selectList(new QueryWrapper<EngineResource>().eq("owner_kind", "chain").eq("owner_id", c.getId()))) {
            if (!opId.equals(r.getOpId()) || !"active".equals(r.getState()) || !"nftables".equals(r.getEngine())
                    || !Objects.equals(r.getMeterBlocked(), 0) || !Objects.equals(c.getConfirmedRev(), r.getGeneration())
                    || !Objects.equals(c.getPolicyEpoch(), r.getPolicyEpoch()) || r.getResourceId() == null
                    || rows.put(r.getResourceId(), r) != null) return null;
        }
        Set<String> remaining = new HashSet<>(rows.keySet());
        for (long node : nodes) {
            boolean entry = Objects.equals(c.getInNodeId(), node);
            var items = groups.getJSONArray(Long.toString(node));
            if (items == null || items.isEmpty() || (entry && items.size() != 2)) return null;
            Set<String> tcp = new HashSet<>(), udp = new HashSet<>();
            for (int i = 0; i < items.size(); i++) {
                var item = items.getJSONObject(i);
                String rid = item.getString("resourceId");
                var row = rows.get(rid);
                if (!remaining.remove(rid) || !Objects.equals(node, row.getNodeId())
                        || !Objects.equals(row.getGeneration(), item.getLong("generation"))
                        || !Objects.equals(row.getRole(), item.getString("role")) || entry != "entry".equals(row.getRole())
                        || !Objects.equals(row.getProtocol(), item.getString("transport"))
                        || !Objects.equals(row.getPort(), item.getJSONObject("listen").getInteger("port"))
                        || !Objects.equals(row.getBindingId(), entry ? binding.getBindingId() : null)
                        || entry && (!binding.getBindingId().equals(item.getString("bindingId"))
                        || row.getMeterEpoch() == null || !row.getMeterEpoch().equals(item.getLong("meterEpoch")))) return null;
                if (!"tcp".equals(row.getProtocol()) && !"udp".equals(row.getProtocol())) return null;
                if (!("tcp".equals(row.getProtocol()) ? tcp : udp).add(row.getRole() + "/" + row.getPort())) return null;
            }
            if (!tcp.equals(udp)) return null;
        }
        return remaining.isEmpty() ? new Inventory(rows, EngineDeploymentService.computeDigestSha256(op.getNewPlan())) : null;
    }

    /** Recheck the proof inside the normal configuration lock, before any destructive action. */
    public boolean stillValid(Proof proof, ForwardChain c) {
        var old = proof.chain();
        if (!enabled(c) || !Objects.equals(c.getUserId(), old.getUserId())
                || !Objects.equals(c.getDesiredRev(), old.getDesiredRev()) || !Objects.equals(c.getConfirmedRev(), old.getConfirmedRev())
                || !Objects.equals(c.getPolicyEpoch(), old.getPolicyEpoch()) || !ready(proof)) return false;
        if (proof.phase() != null) return recovering(proof.phase());
        var inventory = inventory(c, proof.sessions().keySet());
        return inventory != null && inventory.key().equals(proof.inventory());
    }

    public boolean ready(Proof proof) {
        return permitted(proof.chain().getId())
                && proof.sessions().entrySet().stream().allMatch(e -> e.getValue().equals(session(e.getKey())));
    }

    // Only this journal phase can accept the explicit fence that we installed. Re-sample
    // both entry protocols after the fence and wait for the last cumulative usage ACK.
    public boolean settled(Proof proof, ForwardChain chain) {
        long entry = chain.getInNodeId();
        Map<String, EngineResource> rows = new HashMap<>();
        for (var row : resources.selectList(new QueryWrapper<EngineResource>()
                .eq("owner_kind", "chain").eq("owner_id", chain.getId()).eq("node_id", entry))) {
            if (!"entry".equals(row.getRole()) || !"paused".equals(row.getState())
                    || !Objects.equals(row.getMeterBlocked(), 0) || row.getBindingId() == null
                    || !Objects.equals(row.getGeneration(), chain.getConfirmedRev())
                    || !Objects.equals(row.getPolicyEpoch(), chain.getPolicyEpoch())) return false;
            rows.put(row.getResourceId(), row);
        }
        return rows.size() == 2 && evaluate(entry, chain.getPolicyEpoch(), proof.sessions().get(entry).instance(),
                rows, deployments.inspectOwnerForRecovery(entry, "chain", chain.getId()), true) == State.STOPPED;
    }

    public boolean retired(long id) {
        return openBindings(id).isEmpty() && resources.selectCount(new QueryWrapper<EngineResource>()
                .eq("owner_kind","chain").eq("owner_id",id)) == 0;
    }
}
