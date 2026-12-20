package com.admin.service.nft;

import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.GostDto;
import com.admin.common.utils.WebSocketServer;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;

// One durable summary per owner. The deployment ledger remains the source of
// truth for nftables revisions. A switch never consumes or rewinds a revision.
@Service
public class EngineSwitchService {
    private final JdbcTemplate db;
    private final NftSchemaHealth schema;

    public EngineSwitchService(JdbcTemplate db, NftSchemaHealth schema) {
        this.db = db;
        this.schema = schema;
    }

    private boolean ready(String kind) {
        return "chain".equals(kind) ? schema.isChainHealthy() : schema.isForwardHealthy();
    }

    public void begin(String kind, long id, boolean toGost, Long revision) {
        long now = System.currentTimeMillis();
        db.update("""
                INSERT INTO engine_switch(owner_kind,owner_id,task_id,target_engine,phase,revision,started_at,updated_at,node_details)
                VALUES(?,?,?,?,?,?,?,?,'{}') ON DUPLICATE KEY UPDATE task_id=VALUES(task_id),
                target_engine=VALUES(target_engine),phase=VALUES(phase),revision=VALUES(revision),
                started_at=VALUES(started_at),updated_at=VALUES(updated_at),finished_at=NULL,node_details='{}'
                """, kind, id, "sw-" + UUID.randomUUID(), toGost ? "gost" : "nftables",
                toGost ? "RETIRING_NFT" : "STOPPING_GOST", Objects.requireNonNullElse(revision, 0L), now, now);
    }

    @Transactional
    public void stage(String kind, long id, String phase) {
        if ("DEPLOYING_GOST".equals(phase)) reconcileRetirements(kind, id);
        db.update("UPDATE engine_switch SET phase=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL",
                phase, System.currentTimeMillis(), kind, id);
    }

    // The periodic drainer may have confirmed the final subset between two
    // switch attempts. Only close outstanding rows after the whole-owner
    // retirement succeeded. Keep ackAt as the time of the last real reply.
    private void reconcileRetirements(String kind, long id) {
        var rows = db.queryForList("""
                SELECT node_details FROM engine_switch s WHERE owner_kind=? AND owner_id=?
                AND phase='RETIRING_NFT' AND finished_at IS NULL
                AND NOT EXISTS (SELECT 1 FROM engine_resource r
                  WHERE r.owner_kind=s.owner_kind AND r.owner_id=s.owner_id) FOR UPDATE
                """, String.class, kind, id);
        if (rows.isEmpty()) return;
        var detail = JSON.parseObject(rows.get(0));
        boolean changed = detail.remove("waiting") != null;
        for (String key : detail.keySet()) {
            var info = detail.getJSONObject(key);
            if (info.getBooleanValue("retired")) continue;
            info.put("retired", true);
            info.put("reconciled", true);
            info.put("resources", List.of());
            info.remove("problem");
            changed = true;
        }
        if (changed) db.update("UPDATE engine_switch SET node_details=? WHERE owner_kind=? AND owner_id=?",
                detail.toJSONString(), kind, id);
    }

    // Keep the last unanswered step separate from the per-resource retirement
    // receipts. A later phase or a terminal result supersedes it.
    public void waiting(String kind, long id, long node, String problem) {
        if (!ready(kind)) return;
        db.update("""
                UPDATE engine_switch SET node_details=JSON_SET(node_details,'$.waiting',
                JSON_OBJECT('nodeId',?,'problem',?,'phase',phase)),updated_at=?
                WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL
                """, node, problem, System.currentTimeMillis(), kind, id);
    }

    public void missingReply(String kind, long id, long node, GostDto result) {
        boolean timeout = result == null || result.isUnconfirmed() || "TIMEOUT".equals(result.getTransportStatus())
                || "IN_FLIGHT_DISCONNECT".equals(result.getTransportStatus());
        waiting(kind, id, node, timeout ? "TIMEOUT" : "UNCONFIRMED");
    }

    @Transactional
    public void receipt(String kind, long id, long node, EngineDeploymentService.RetireCheck check) {
        var rows = db.queryForList("""
                SELECT node_details FROM engine_switch WHERE owner_kind=? AND owner_id=?
                AND phase='RETIRING_NFT' AND finished_at IS NULL FOR UPDATE
                """, String.class, kind, id);
        if (rows.isEmpty()) return;
        var detail = JSON.parseObject(rows.get(0));
        String key = String.valueOf(node);
        JSONObject previous = detail.getJSONObject(key);
        long now = System.currentTimeMillis();
        boolean acknowledged = check.allConfirmed || !check.drainingIds.isEmpty();
        JSONObject info = JSONObject.of("nodeId", node, "acknowledged", acknowledged,
                "retired", check.allConfirmed, "problem", check.problem, "resources", check.details);
        if (acknowledged) info.put("ackAt", now);
        else if (previous != null) info.put("ackAt", previous.getLong("ackAt"));
        detail.put(key, info);
        db.update("UPDATE engine_switch SET node_details=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL",
                detail.toJSONString(), now, kind, id);
    }

    // Final result follows the committed engine, including a compensation or
    // a cancellation. Closing the journal alone is not a success signal.
    public void finish(String kind, long id) {
        if (!ready(kind)) return;
        long now = System.currentTimeMillis();
        String table = "chain".equals(kind) ? "forward_chain" : "forward";
        db.update("""
                UPDATE engine_switch s JOIN %s f ON f.id=s.owner_id SET s.phase=CASE
                WHEN f.status NOT IN (0,1) THEN 'FAILED'
                WHEN f.effective_engine=s.target_engine THEN 'SUCCEEDED' ELSE 'RESTORED' END,
                s.revision=COALESCE(f.desired_rev,0),s.updated_at=?,s.finished_at=?
                WHERE s.owner_kind=? AND s.owner_id=? AND s.finished_at IS NULL
                """.formatted(table), now, now, kind, id);
    }

    public void cancelForward(long id) {
        if (!ready("forward")) return;
        long now = System.currentTimeMillis();
        db.update("""
                UPDATE engine_switch s JOIN forward f ON f.id=s.owner_id
                SET s.phase=IF(f.status=-1,'FAILED','CANCELLED'),s.revision=COALESCE(f.desired_rev,0),
                    s.updated_at=?,s.finished_at=?
                WHERE s.owner_kind='forward' AND s.owner_id=? AND s.finished_at IS NULL
                """, now, now, id);
    }

    // Handles interrupted cleanup, quota cancellation, and deleted owners.
    public void reconcile() {
        for (String kind : List.of("forward", "chain")) {
            if (!ready(kind)) continue;
            boolean chain = "chain".equals(kind);
            String table = chain ? "forward_chain" : "forward";
            String journal = chain ? "chain_cleanup" : "forward_operation";
            String key = chain ? "chain_id" : "forward_id";
            db.update("DELETE s FROM engine_switch s LEFT JOIN " + table +
                    " f ON f.id=s.owner_id WHERE s.owner_kind=? AND f.id IS NULL", kind);
            long now = System.currentTimeMillis();
            db.update("""
                    UPDATE engine_switch s JOIN %s f ON f.id=s.owner_id LEFT JOIN %s j ON j.%s=f.id
                    SET s.phase=CASE WHEN f.status NOT IN (0,1) THEN 'FAILED'
                    WHEN f.effective_engine=s.target_engine THEN 'SUCCEEDED'
                    WHEN f.status=0 THEN 'CANCELLED' ELSE 'RESTORED' END,
                    s.revision=COALESCE(f.desired_rev,0), s.finished_at=?, s.updated_at=?
                    WHERE s.owner_kind=? AND s.finished_at IS NULL AND j.%s IS NULL AND s.updated_at<?
                    """.formatted(table,journal,key,key), now, now, kind, now - 5000);
        }
    }

    public static JSONObject current(JSONObject task, Long revision, Integer status) {
        if (task == null) return null;
        if (!task.getBooleanValue("pending"))
            return Objects.equals(task.getLong("revision"), Objects.requireNonNullElse(revision, 0L)) ? task : null;
        if (Objects.equals(status, -2)) task.put("phase", "CANCELLING");
        return task;
    }

    public Map<Long, JSONObject> list(String kind, Collection<Long> owners) {
        if (owners.isEmpty() || !ready(kind)) return Map.of();
        Map<Long, JSONObject> out = new HashMap<>();
        var receipts = new ArrayList<JSONObject>();
        var ids = new ArrayList<>(owners);
        for (int i = 0; i < ids.size(); i += 500) {
            List<Object> params = new ArrayList<>();
            params.add(kind);
            params.addAll(ids.subList(i, Math.min(i + 500, ids.size())));
            String in = String.join(",", Collections.nCopies(params.size() - 1, "?"));
            db.query("SELECT * FROM engine_switch WHERE owner_kind=? AND owner_id IN (" + in + ")", rs -> {
                long owner = rs.getLong("owner_id");
                boolean pending = rs.getObject("finished_at") == null;
                var nodes = JSON.parseObject(rs.getString("node_details"));
                var waiting = nodes.getJSONObject("waiting");
                nodes.remove("waiting");
                for (String node : nodes.keySet()) {
                    JSONObject info = nodes.getJSONObject(node);
                    receipts.add(info);
                    if (pending && !info.getBooleanValue("retired") && !WebSocketServer.online(info.getLongValue("nodeId"))) {
                        info.put("problem", "OFFLINE");
                    }
                }
                var task = JSONObject.of("taskId", rs.getString("task_id"), "target", rs.getString("target_engine"),
                        "phase", rs.getString("phase"), "pending", pending, "revision", rs.getLong("revision"));
                task.put("startedAt", rs.getLong("started_at"));
                task.put("updatedAt", rs.getLong("updated_at"));
                task.put("nodes", nodes.values());
                if (pending && waiting != null && Objects.equals(waiting.getString("phase"), task.getString("phase"))) {
                    if (!WebSocketServer.online(waiting.getLongValue("nodeId"))) waiting.put("problem", "OFFLINE");
                    else if ("OFFLINE".equals(waiting.getString("problem"))) waiting.put("problem", "UNCONFIRMED");
                    receipts.add(waiting);
                    task.put("waiting", waiting);
                }
                out.put(owner, task);
            }, params.toArray());
        }
        // Resolve only the nodes of the authorized owners, without a per-receipt lookup.
        var nodeIds = new LinkedHashSet<Long>();
        for (var info : receipts) nodeIds.add(info.getLongValue("nodeId"));
        var names = DisplayNames.nodeNames(db, nodeIds);
        for (var info : receipts) info.put("nodeName", names.get(info.getLongValue("nodeId")));
        return out;
    }
}
