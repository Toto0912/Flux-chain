package com.admin.service.nft;

import com.admin.entity.Node;
import com.alibaba.fastjson2.JSONObject;
import java.util.Collection;
import java.util.List;

/** Observed state for the current WS session. A null state denotes a legacy node. */
public record ProtocolState(int mask, List<Integer> verifiedFamilies, String status, long revision) {
    public static int mask(Integer http, Integer tls, Integer socks) {
        return bit(http) | bit(tls) << 1 | bit(socks) << 2;
    }

    public static int mask(Node node) {
        return mask(node.getHttp(), node.getTls(), node.getSocks());
    }

    private static int bit(Integer value) {
        if (value == null) return 0;
        if (value != 0 && value != 1) throw new IllegalArgumentException("协议开关只接受 0 或 1");
        return value;
    }

    public static ProtocolState read(JSONObject data) {
        if (data == null || !data.containsKey("protocolState")) return null;
        if (data.get("protocolState") instanceof JSONObject p
                && p.get("mask") instanceof Integer m && m >= 0 && m <= 7
                && (p.get("revision") instanceof Integer || p.get("revision") instanceof Long)
                && p.getLongValue("revision") >= 0
                && p.get("verifiedFamilies") instanceof List<?> families
                && families.stream().allMatch(f -> Integer.valueOf(4).equals(f) || Integer.valueOf(6).equals(f))) {
            return new ProtocolState(m, families.stream().map(Integer.class::cast).distinct().toList(),
                    p.getString("status"), p.getLongValue("revision"));
        }
        return pending(0);
    }

    static ProtocolState pending(long revision) {
        return new ProtocolState(-1, List.of(), "unconfirmed", revision);
    }

    public boolean confirms(int expected, Collection<Integer> required) {
        return "applied".equals(status) && mask == expected && verifiedFamilies.containsAll(required);
    }
}
