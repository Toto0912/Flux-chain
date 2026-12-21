package com.admin.service.nft;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.*;

/**
 * Read-only schema sanity check partitioned by dependency domain so a missing
 * ordinary-forward column (e.g. {@code user.settled_period}) blocks only
 * ordinary nftables forwards without needlessly halting forward chains.
 *
 * Fence, pause, and cleanup operations intentionally bypass this gate, though
 * fencing still relies on core tables ({@code engine_resource}, {@code forward})
 * being accessible.
 */
@Slf4j
@Component
public class NftSchemaHealth implements ApplicationRunner {

    public enum Status {
        HEALTHY,
        MISSING_SCHEMA,
        CHECK_ERROR
    }

    public record DomainReport(Status status, List<String> missing, String error) {
        public boolean healthy() {
            return status == Status.HEALTHY;
        }
    }

    public record Snapshot(DomainReport common, DomainReport forwardOnly, DomainReport chainOnly, long checkedAt) {
        public boolean forwardReady() {
            return common.healthy() && forwardOnly.healthy();
        }

        public boolean chainReady() {
            return common.healthy() && chainOnly.healthy();
        }
    }

    private static final long RECHECK_INTERVAL_MS = 60_000L;

    private static final Map<String, List<String>> COMMON_SCHEMA = new LinkedHashMap<>();
    private static final Map<String, List<String>> FORWARD_SCHEMA = new LinkedHashMap<>();
    private static final Map<String, List<String>> CHAIN_SCHEMA = new LinkedHashMap<>();

    static {
        COMMON_SCHEMA.put("engine_resource", List.of(
                "node_id", "resource_id", "owner_kind", "owner_id", "generation",
                "policy_epoch", "state", "lease_until", "meter_blocked", "binding_id"));
        COMMON_SCHEMA.put("engine_switch", List.of("owner_kind", "owner_id", "task_id", "target_engine", "phase", "revision", "started_at", "updated_at", "finished_at", "node_details"));
        COMMON_SCHEMA.put("engine_operation", List.of("op_id", "owner_kind", "owner_id", "phase", "policy_epoch"));
        COMMON_SCHEMA.put("engine_operation_command", List.of("command_id", "op_id", "node_id"));
        COMMON_SCHEMA.put("engine_operation_node", List.of("op_id", "node_id", "phase"));
        COMMON_SCHEMA.put("engine_owner_floor", List.of("owner_kind", "owner_id", "max_rev", "max_policy_epoch"));
        COMMON_SCHEMA.put("engine_usage_binding", List.of("binding_id", "owner_kind", "owner_id", "settlement_status"));
        COMMON_SCHEMA.put("engine_usage_cursor", List.of("node_id", "resource_id", "meter_epoch", "instance_id", "last_seq", "binding_id"));
        COMMON_SCHEMA.put("node_port_reservation", List.of("node_id", "port", "phase", "resource_ref"));

        FORWARD_SCHEMA.put("forward", List.of("nft_target_family"));
        FORWARD_SCHEMA.put("user", List.of("settled_period"));
        FORWARD_SCHEMA.put("user_tunnel", List.of("settled_period"));
        FORWARD_SCHEMA.put("forward_operation", List.of("forward_id", "token", "operation_type", "engine_op_id", "switch_config"));

        CHAIN_SCHEMA.put("forward_chain", List.of(
                "chain_engine", "effective_engine", "desired_rev", "confirmed_rev", "policy_epoch"));
    }

    @Autowired(required = false)
    private JdbcTemplate db;

    private volatile Snapshot cached;
    private final Object refreshLock = new Object();

    @Override
    public void run(ApplicationArguments args) {
        Snapshot snap = refresh();
        // Both engines use ForwardMapper, so a partial migration cannot serve even a GOST listing.
        if (db != null &&
                !Boolean.TRUE.equals(db.queryForObject("""
                    SELECT COUNT(*) = 1 FROM information_schema.columns
                    WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='nft_target_family'
                      AND data_type='tinyint' AND is_nullable='YES' AND column_default IS NULL
                    """, Boolean.class))) {
            throw new IllegalStateException("缺少 forward.nft_target_family 或字段类型不正确，请先执行数据库升级 upgrade_forward_chain.sql");
        }
        if (!snap.forwardReady() || !snap.chainReady()) {
            log.error("nftables 数据库升级完整性自检未通过：common={}, forwardOnly={}, chainOnly={}。"
                            + "请确认已完整执行 upgrade_forward_chain.sql（修复后将在 60 秒内自动复检生效，无需重启）",
                    describe(snap.common()), describe(snap.forwardOnly()), describe(snap.chainOnly()));
        } else {
            log.info("nftables 数据库完整性自检通过");
        }
    }

    public Snapshot current() {
        Snapshot snap = cached;
        long now = System.currentTimeMillis();
        if (snap == null || ((!snap.forwardReady() || !snap.chainReady()) && now - snap.checkedAt() >= RECHECK_INTERVAL_MS)) {
            return refresh();
        }
        return snap;
    }

    public Snapshot refresh() {
        synchronized (refreshLock) {
            long now = System.currentTimeMillis();
            if (db == null) {
                DomainReport ok = new DomainReport(Status.HEALTHY, List.of(), null);
                cached = new Snapshot(ok, ok, ok, now);
                return cached;
            }
            Snapshot next;
            try {
                Set<String> tables = new HashSet<>();
                Map<String, Set<String>> columnsByTable = new HashMap<>();
                db.query("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()", rs -> {
                    String t = rs.getString(1);
                    if (t != null) tables.add(t.toLowerCase(Locale.ROOT));
                });
                db.query("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = DATABASE()", rs -> {
                    String t = rs.getString(1);
                    String c = rs.getString(2);
                    if (t != null && c != null) {
                        columnsByTable.computeIfAbsent(t.toLowerCase(Locale.ROOT), k -> new HashSet<>())
                                .add(c.toLowerCase(Locale.ROOT));
                    }
                });
                next = new Snapshot(
                        evaluate(COMMON_SCHEMA, tables, columnsByTable),
                        evaluate(FORWARD_SCHEMA, tables, columnsByTable),
                        evaluate(CHAIN_SCHEMA, tables, columnsByTable),
                        now
                );
            } catch (RuntimeException ex) {
                String msg = ex.getClass().getSimpleName() + ": " + Objects.toString(ex.getMessage(), "查询 information_schema 失败");
                log.warn("nftables 数据库自检查询失败（可能缺少 information_schema 权限或连接异常）：{}", msg);
                DomainReport err = new DomainReport(Status.CHECK_ERROR, List.of(), msg);
                next = new Snapshot(err, err, err, now);
            }
            cached = next;
            return next;
        }
    }

    public boolean isForwardHealthy() {
        return current().forwardReady();
    }

    public boolean isChainHealthy() {
        return current().chainReady();
    }

    public String blockingReasonForForward() {
        Snapshot snap = current();
        if (snap.forwardReady()) return null;
        return formatBlockingReason("普通 nftables 转发", snap.common(), snap.forwardOnly());
    }

    public String blockingReasonForChain() {
        Snapshot snap = current();
        if (snap.chainReady()) return null;
        return formatBlockingReason("全链路 nftables 转发链", snap.common(), snap.chainOnly());
    }

    private static DomainReport evaluate(Map<String, List<String>> spec,
                                         Set<String> tables,
                                         Map<String, Set<String>> columnsByTable) {
        List<String> missing = new ArrayList<>();
        for (var entry : spec.entrySet()) {
            String table = entry.getKey().toLowerCase(Locale.ROOT);
            if (!tables.contains(table)) {
                missing.add("表 " + table);
                continue;
            }
            Set<String> cols = columnsByTable.getOrDefault(table, Set.of());
            for (String col : entry.getValue()) {
                if (!cols.contains(col.toLowerCase(Locale.ROOT))) {
                    missing.add(table + "." + col);
                }
            }
        }
        return missing.isEmpty()
                ? new DomainReport(Status.HEALTHY, List.of(), null)
                : new DomainReport(Status.MISSING_SCHEMA, List.copyOf(missing), null);
    }

    private static String formatBlockingReason(String scope, DomainReport common, DomainReport specific) {
        List<String> missing = new ArrayList<>();
        if (common.status() == Status.MISSING_SCHEMA) missing.addAll(common.missing());
        if (specific.status() == Status.MISSING_SCHEMA) missing.addAll(specific.missing());
        if (!missing.isEmpty()) {
            return "数据库尚未完成升级迁移，" + scope + "缺少必要结构（" + String.join("、", missing)
                    + "），请先执行 upgrade_forward_chain.sql 后重试";
        }
        String err = common.error() != null ? common.error() : specific.error();
        return "数据库完整性自检失败，暂不允许执行" + scope + "操作（" + Objects.toString(err, "未知错误") + "）";
    }

    private static String describe(DomainReport r) {
        if (r.healthy()) return "HEALTHY";
        if (r.status() == Status.MISSING_SCHEMA) return "MISSING_SCHEMA" + r.missing();
        return "CHECK_ERROR(" + r.error() + ")";
    }
}
