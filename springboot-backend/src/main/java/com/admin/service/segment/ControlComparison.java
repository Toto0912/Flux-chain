package com.admin.service.segment;

import com.admin.service.segment.RouteVerifier.Pair;
import com.admin.service.segment.RouteVerifier.Reading;
import com.alibaba.fastjson2.JSONObject;
import java.util.*;

/** Observes a finished control round. Never runs the selector or probes a missing pair. */
final class ControlComparison {
    private ControlComparison() {}

    static void record(SegmentRound round, JSONObject decision, boolean conflict) {
        RouteVerifier v = round.verifier;
        if (v == null || !v.control) return;
        String skip = invalidReason(round, v, decision.getString("reason"), conflict);
        decision.put("comparisonValid", skip == null);
        if (skip != null) {
            decision.put("skipReason", skip);
            return;
        }

        // FIFO repeats the incumbent in each visited column. Coverage measures whole rows.
        // A latency candidate, including the unpinned T1 seed, is exactly one pair.
        int column = v.winner.target();
        Pair incumbent = v.pairs ? v.current : new Pair(v.current.path(), column);
        var initial = new ArrayList<Pair>();
        initial.add(incumbent);
        for (Pair p : v.shortlist) {
            if (v.coverage) initial.add(new Pair(p.path(), column));
            else if (v.pairs || p.target() == column) initial.add(p);
        }
        boolean hit = initial.contains(v.winner);
        decision.put("shortlistHit", hit);
        if (!hit && !v.coverage) {
            initial.stream().map(v.checked::get).filter(Objects::nonNull).map(Reading::ms).filter(Objects::nonNull)
                .min(Double::compare)
                .ifPresent(ms -> decision.put("missCostMs", ms - v.checked.get(v.winner).ms()));
        }
    }

    private static String invalidReason(SegmentRound round, RouteVerifier v, String reason, boolean conflict) {
        if (round.reconciling || "PENDING_ACK".equals(reason)) return "PENDING_ACK";
        if (round.verificationBudgetExhausted ||
            round.samples.values().stream().anyMatch(s -> "ROUND_BUDGET".equals(s.reason()))) return "BUDGET";
        if (conflict || v.conflict) return "CONFLICT";
        if (round.samples.values().stream().anyMatch(s -> "BUSY".equals(s.reason()))) return "BUSY";
        if (v.uncertain || "KEPT_UNCERTAIN".equals(reason) ||
            round.samples.values().stream().anyMatch(s -> "UNKNOWN".equals(s.state()))) return "UNKNOWN";

        // Priority selection stops at the first usable target. An all-down control
        // must exhaust every column, even though winner still points to current.
        boolean up = false;
        for (int t = 0; t < v.width; t++) {
            for (int i = 0; i < v.count; i++) {
                Reading a = v.at(i, t);
                if (a == null) return "INCOMPLETE";
                if ("DOWN".equals(a.state()) && a.ms() == null) continue;
                if (!validUp(a)) return "UNKNOWN";
                up = true;
            }
            if (up && !v.pairs && !v.coverage) break;
        }
        if (!up) return "NO_VERIFIED_PATH";
        if (v.winner == null || !validUp(v.checked.get(v.winner))) return "NO_VERIFIED_WINNER";
        return null;
    }

    private static boolean validUp(Reading a) {
        return a != null && "UP".equals(a.state()) && a.ms() != null && Double.isFinite(a.ms()) && a.ms() >= 0;
    }

    // Scoped to one cached chain and its sessions. Only publication advances counters.
    record Totals(long hits, long valid, Map<String, Long> skipped) {
        static final Totals EMPTY = new Totals(0, 0, Map.of());

        Totals include(JSONObject decision) {
            if (!Boolean.TRUE.equals(decision.get("control"))) return this;
            if (Boolean.TRUE.equals(decision.get("comparisonValid")) && decision.get("shortlistHit") instanceof Boolean hit)
                return new Totals(hits + (hit ? 1 : 0), valid + 1, skipped);
            String reason = decision.getString("skipReason");
            if (reason == null || !Boolean.FALSE.equals(decision.get("comparisonValid"))) return this;
            var counts = new HashMap<>(skipped);
            counts.merge(reason, 1L, Long::sum);
            return new Totals(hits, valid, Map.copyOf(counts));
        }

        JSONObject summary() {
            var stats = JSONObject.of("hits", hits, "valid", valid, "skipped", skipped);
            stats.put("display", valid == 0 ? "暂无有效对照" : String.format(Locale.ROOT, "%.2f%%", hits * 100d / valid));
            if (valid > 0) stats.put("hitRate", (double) hits / valid);
            return stats;
        }
    }
}
