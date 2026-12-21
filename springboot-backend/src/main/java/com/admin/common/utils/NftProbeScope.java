package com.admin.common.utils;

import com.admin.entity.ForwardChain;
import com.admin.service.nft.ChainPlanCompiler;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Selectors for the installed exit. DNS values never cross the probe interface. */
public final class NftProbeScope {
    private NftProbeScope() {}

    public static boolean required(ForwardChain chain) {
        return ("nftables".equals(chain.getEffectiveEngine()) || "nftables".equals(chain.getChainEngine()))
                && ForwardChainTargets.effectiveTargets(chain).stream()
                .anyMatch(t -> ChainPlanCompiler.literalFamily(ForwardChainTargets.extractHost(t)) == 0);
    }

    public static int family(ForwardChain chain) {
        // All endpoints of a confirmed nftables chain share the ingress family.
        String host = JSON.parseArray(chain.getPathsJson()).getJSONObject(0)
                .getJSONArray("hops").getJSONObject(0).getString("host");
        return ChainPlanCompiler.literalFamily(host);
    }

    public static List<String> slots(List<String> targets, String host, int port, boolean echo) {
        String key = ForwardChainTargets.hostKey(host);
        var result = new ArrayList<String>();
        for (int i=0; i<targets.size(); i++) {
            String target = targets.get(i);
            if (key.equals(ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(target)))
                    && (echo || ForwardChainTargets.extractPort(target)==port)) result.add("T"+(i+1));
        }
        if (result.isEmpty() || !echo && result.size()!=1) throw new IllegalArgumentException("探测目标不属于当前部署");
        return List.copyOf(result);
    }

    public record Stamp(long node, long owner, long revision, List<String> ids, List<Long> versions) {
        public long version() { return versions.contains(0L) ? 0L : versions.get(0); }
        public boolean changed() { return !versions.equals(read(node,owner,revision,ids)); }
        public boolean current() { return version() != 0 && !changed(); }
        public boolean multipleVersions() { return versions.stream().anyMatch(v -> !v.equals(versions.get(0))); }

        public boolean confirms(JSONObject response) {
            if (!current() || version() != response.getLongValue("addressVersion")) return false;
            if (!multipleVersions()) return true;
            var reported = response.getJSONArray("addressVersions");
            return reported != null && versions.equals(reported.toJavaList(Long.class));
        }
    }

    private static List<Long> read(long node, long chain, long revision, List<String> ids) {
        return ids.stream().map(id -> WebSocketServer.domainVersion(node, chain, revision, id)).toList();
    }

    public static Stamp capture(ForwardChain chain, long node, String host, int port, boolean echo) {
        var ids = slots(ForwardChainTargets.effectiveTargets(chain),host,port,echo);
        long rev = chain.getConfirmedRev();
        return new Stamp(node, chain.getId(), rev, ids, read(node, chain.getId(), rev, ids));
    }

    private static JSONObject target(long chain, long revision, long policy, String service, int family,
                                     List<String> ids, boolean echo) {
        return new JSONObject(Map.of("owner", Map.of("kind","chain","id",chain), "revision",revision,
                "policyEpoch",policy, "service",service, "family",family, "targetIds",ids, "echo",echo));
    }

    public static JSONObject request(ForwardChain chain, Stamp stamp, int family, String service, boolean echo) {
        var data = target(stamp.owner, stamp.revision, chain.getPolicyEpoch(), service, family, stamp.ids, echo);
        data.put("addressVersion", stamp.version());
        if (stamp.multipleVersions()) data.put("addressVersions", stamp.versions());
        return data;
    }

    // Persistent relay metadata carries the deployment and slot mapping only.
    // The exit resolves the installed version on each authenticated request.
    public static List<JSONObject> echoColumns(ForwardChain chain, String service, int family,
                                               List<String> hosts, long revision, long policy) {
        var targets = ForwardChainTargets.effectiveTargets(chain);
        return hosts.stream().map(host -> target(chain.getId(), revision, policy, service, family,
                slots(targets,host,0,true),true)).toList();
    }
}
