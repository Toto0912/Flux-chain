package com.admin.common.utils;

import com.admin.entity.Node;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Only use names in presentation text. IDs and node service keys stay in control messages. */
public final class DisplayNames {
    private DisplayNames() {}

    public static String node(Node node) {
        return nodeLabel(node == null ? null : node.getName());
    }

    public static String nodeLabel(String name) {
        return label("节点", name);
    }

    public static String rule(String name) {
        return label("规则", name);
    }

    public static String chain(String name) {
        return label("转发链", name);
    }

    private static String label(String kind, String name) {
        return kind + "「" + (name == null || name.isBlank() ? "名称未记录" : name.strip()) + "」";
    }

    public static Map<Long, String> nodeNames(JdbcTemplate db, Collection<Long> ids) {
        Map<Long, String> names = new HashMap<>();
        var keys = new ArrayList<>(ids);
        for (int i = 0; i < keys.size(); i += 500) {
            var part = keys.subList(i, Math.min(i + 500, keys.size()));
            String params = String.join(",", Collections.nCopies(part.size(), "?"));
            db.query("SELECT id, name FROM node WHERE id IN (" + params + ")", rs -> {
                names.put(rs.getLong("id"), rs.getString("name"));
            }, part.toArray());
        }
        return names;
    }
}
