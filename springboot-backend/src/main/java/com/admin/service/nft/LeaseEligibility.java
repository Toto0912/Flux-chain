package com.admin.service.nft;

import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Use the same grant policy for the first activation, replay and renewal. */
@Component
final class LeaseEligibility {
    private final JdbcTemplate db;
    LeaseEligibility(JdbcTemplate db) { this.db = db; }

    private static final String ELIGIBLE = """
        SELECT f.id, LEAST(u.exp_time, COALESCE(g.exp_time,u.exp_time)) AS expiry
        FROM %s f JOIN user u ON u.id=f.user_id
        JOIN tunnel t ON t.id=f.tunnel_id AND t.status=1
        LEFT JOIN user_tunnel g ON g.user_id=u.id AND g.tunnel_id=f.tunnel_id
        WHERE u.status=1 AND (u.role_id=0 OR CAST(u.in_flow AS DECIMAL(32))+u.out_flow < CAST(u.flow AS DECIMAL(32))*1073741824)
          AND NOT EXISTS (SELECT 1 FROM user_tunnel other_grant
                    WHERE other_grant.user_id=f.user_id AND other_grant.tunnel_id=f.tunnel_id AND other_grant.id<>g.id)
          AND ((g.id IS NULL AND u.role_id=0) OR (g.status=1 AND g.speed_id IS NULL
          AND CAST(g.in_flow AS DECIMAL(32))+g.out_flow < CAST(g.flow AS DECIMAL(32))*1073741824))
        """;

    long deadline(int userId, long tunnelId, long max) {
        var ends = db.query(ELIGIBLE.formatted("(SELECT 0 id, ? user_id, ? tunnel_id)"),(rs,i)->rs.getLong(2),userId,tunnelId);
        return ends.size()==1 ? Math.min(max,ends.get(0)) : 0;
    }

    long chainDeadline(int userId) {
        var ends = db.query("SELECT exp_time FROM user WHERE id=? AND status=1 AND role_id=0",
                (rs,i)->rs.getLong(1), userId);
        return ends.size() == 1 ? ends.get(0) : 0;
    }

    Map<Long,Long> deadlines(Set<Long> ids, boolean chain) {
        Map<Long,Long> out = new HashMap<>();
        if (ids.isEmpty()) return out;
        String base = chain ? "SELECT f.id,u.exp_time expiry FROM forward_chain f JOIN user u ON u.id=f.user_id WHERE u.status=1"
                : ELIGIBLE.formatted("forward");
        String sql = base + " AND f.id IN (" + String.join(",",Collections.nCopies(ids.size(),"?")) + ")";
        db.query(sql, rs -> { out.merge(rs.getLong(1),rs.getLong(2),(x,y)->0L); }, ids.toArray());
        return out;
    }
}
