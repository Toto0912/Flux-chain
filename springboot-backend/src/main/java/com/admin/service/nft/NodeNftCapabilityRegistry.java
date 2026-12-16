package com.admin.service.nft;

import com.alibaba.fastjson2.JSONObject;
import lombok.Data;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class NodeNftCapabilityRegistry {

    public static final long CAPABILITY_TTL_MS = 90_000L;

    @Data
    public static class CapabilitySnapshot {
        private long nodeId;
        private String sessionId;
        private String bootId;
        private String netns;
        private String instanceId;
        private long capabilityRevision;
        private long checkedAt;
        private long verifiedAt;
        private boolean activeVerified;
        private String state; // UNVERIFIED | READY | LIMITED | UNAVAILABLE
        private boolean ipv4;
        private boolean ipv6;
        private boolean nat;
        private boolean directionMatch;
        private boolean namedCounter;
        private boolean timedSet;
        private boolean ctMark;
        private boolean numgenInc;
        private boolean numgenRandom;
        private boolean conntrack;
        private boolean fibLocal;
        private boolean concatMap;
        private boolean objRefMap;
        private boolean vmap;
        private boolean ipv4Forwarding;
        private boolean ipv6Forwarding;
        private boolean flowtableRisk;
        private boolean markConflict;
        private boolean protocolBlockIPv4;
        private boolean protocolBlockIPv6;
        private String protocolReason;
        private volatile ProtocolState protocolState;

        public boolean supportsProtocol(int family) {
            return supportsFamily(family, null) && (family == 4 ? protocolBlockIPv4 : protocolBlockIPv6);
        }
        private List<String> localAddresses = Collections.emptyList();
        private long conntrackUsed;
        private long conntrackMax;
        private String markMask;
        private List<String> reasons = Collections.emptyList();
        private long receivedAtMillis;
        private String rawJson;

        public boolean isFresh(long nowMillis) {
            return receivedAtMillis > 0 && nowMillis >= receivedAtMillis && nowMillis - receivedAtMillis <= CAPABILITY_TTL_MS;
        }

        public boolean supportsFamily(int family, String strategy) {
            if (!activeVerified) {
                return false;
            }
            if (!"READY".equals(state) && !"LIMITED".equals(state)) {
                return false;
            }
            if (!nat || !namedCounter || !timedSet || !ctMark || !directionMatch
                    || !fibLocal || !concatMap || !objRefMap || !vmap
                    || flowtableRisk || markConflict) {
                return false;
            }
            if ("round".equals(strategy) && !numgenInc) {
                return false;
            }
            if ("rand".equals(strategy) && !numgenRandom) {
                return false;
            }
            if (family == 4) {
                return ipv4 && ipv4Forwarding;
            }
            if (family == 6) {
                return ipv6 && ipv6Forwarding;
            }
            return false;
        }

        public Map<String, Object> toViewMap(long nowMillis) {
            return Map.ofEntries(
                    Map.entry("state", state == null ? "UNVERIFIED" : state),
                    Map.entry("localAddresses", localAddresses),
                    Map.entry("fresh", isFresh(nowMillis)),
                    Map.entry("activeVerified", activeVerified),
                    Map.entry("ipv4Ready", isFresh(nowMillis) && supportsFamily(4, "fifo")),
                    Map.entry("ipv6Ready", isFresh(nowMillis) && supportsFamily(6, "fifo")),
                    Map.entry("numgenInc", numgenInc),
                    Map.entry("numgenRandom", numgenRandom),
                    Map.entry("conntrack", conntrack),
                    Map.entry("fibLocal", fibLocal),
                    Map.entry("concatMap", concatMap),
                    Map.entry("objRefMap", objRefMap),
                    Map.entry("vmap", vmap),
                    Map.entry("conntrackUsed", conntrackUsed),
                    Map.entry("conntrackMax", conntrackMax),
                    Map.entry("flowtableRisk", flowtableRisk),
                    Map.entry("protocolBlockIPv4", supportsProtocol(4)),
                    Map.entry("protocolBlockIPv6", supportsProtocol(6)),
                    Map.entry("protocolReason", protocolReason == null ? "" : protocolReason),
                    Map.entry("protocolState", protocolState == null ? Map.of() : protocolState),
                    Map.entry("checkedAt", checkedAt),
                    Map.entry("verifiedAt", verifiedAt),
                    Map.entry("reasons", reasons == null ? Collections.emptyList() : reasons)
            );
        }
    }

    private final ConcurrentHashMap<Long, CapabilitySnapshot> liveCapabilities = new ConcurrentHashMap<>();

    public CapabilitySnapshot updateFromNode(long nodeId, String sessionId, JSONObject raw) {
        if (raw == null || sessionId == null || sessionId.isBlank()) {
            return null;
        }
        CapabilitySnapshot snap = new CapabilitySnapshot();
        snap.setNodeId(nodeId);
        snap.setSessionId(sessionId);
        snap.setBootId(raw.getString("bootId"));
        snap.setNetns(raw.getString("netns"));
        snap.setInstanceId(raw.getString("instanceId"));
        snap.setCapabilityRevision(raw.getLongValue("capabilityRevision"));
        snap.setCheckedAt(raw.getLongValue("checkedAt"));
        snap.setVerifiedAt(raw.getLongValue("verifiedAt"));
        snap.setActiveVerified(raw.getBooleanValue("activeVerified"));
        snap.setState(raw.getString("state"));
        snap.setConntrackUsed(raw.getLongValue("conntrackUsed"));
        snap.setConntrackMax(raw.getLongValue("conntrackMax"));
        snap.setMarkMask(raw.getString("markMask"));
        snap.setReceivedAtMillis(System.currentTimeMillis());
        snap.setRawJson(raw.toJSONString());
        String reason = raw.getString("protocolReason");
        if (raw.get("protocolState") instanceof JSONObject state && state.get("notice") instanceof String notice)
            reason = (notice + " " + (reason == null ? "" : reason)).trim();
        snap.setProtocolReason(reason);
        snap.setProtocolState(ProtocolState.read(raw));

        JSONObject f = raw.getJSONObject("features");
        if (f != null) {
            snap.setIpv4(f.getBooleanValue("ipv4"));
            snap.setIpv6(f.getBooleanValue("ipv6"));
            snap.setNat(f.getBooleanValue("nat"));
            snap.setDirectionMatch(f.getBooleanValue("directionMatch"));
            snap.setNamedCounter(f.getBooleanValue("namedCounter"));
            snap.setTimedSet(f.getBooleanValue("timedSet"));
            snap.setCtMark(f.getBooleanValue("ctMark"));
            snap.setNumgenInc(f.getBooleanValue("numgenInc"));
            snap.setNumgenRandom(f.getBooleanValue("numgenRandom"));
            snap.setConntrack(f.getBooleanValue("conntrack"));
            snap.setFibLocal(f.getBooleanValue("fibLocal"));
            snap.setConcatMap(f.getBooleanValue("concatMap"));
            snap.setObjRefMap(f.getBooleanValue("objRefMap"));
            snap.setVmap(f.getBooleanValue("vmap"));
            snap.setIpv4Forwarding(f.getBooleanValue("ipv4Forwarding"));
            snap.setIpv6Forwarding(f.getBooleanValue("ipv6Forwarding"));
            snap.setFlowtableRisk(f.getBooleanValue("flowtableRisk"));
            snap.setMarkConflict(f.getBooleanValue("markConflict"));
            snap.setProtocolBlockIPv4(Boolean.TRUE.equals(f.get("protocolBlockIPv4")));
            snap.setProtocolBlockIPv6(Boolean.TRUE.equals(f.get("protocolBlockIPv6")));
        }
        if (raw.getJSONArray("localAddresses") != null) {
            snap.setLocalAddresses(raw.getJSONArray("localAddresses").toJavaList(String.class));
        }
        if (raw.getJSONArray("reasons") != null) {
            snap.setReasons(raw.getJSONArray("reasons").toJavaList(String.class));
        }
        return liveCapabilities.compute(nodeId, (key, old) -> {
            if (old != null && sessionId.equals(old.getSessionId()) && old.getCapabilityRevision() > 0
                    && snap.getCapabilityRevision() <= old.getCapabilityRevision()) return old;
            if (old != null && sessionId.equals(old.getSessionId()) && old.protocolState != null
                    && (snap.protocolState == null || snap.protocolState.revision() < old.protocolState.revision())) {
                snap.protocolState = old.protocolState;
            }
            if (old!=null && old.isActiveVerified() && !snap.isActiveVerified() && old.isFresh(System.currentTimeMillis())
                    && sessionId.equals(old.getSessionId()) && java.util.Objects.equals(old.getBootId(),snap.getBootId())
                    && java.util.Objects.equals(old.getNetns(),snap.getNetns()) && java.util.Objects.equals(old.getInstanceId(),snap.getInstanceId())
                    && old.getVerifiedAt()>0 && System.currentTimeMillis()-old.getVerifiedAt()<CAPABILITY_TTL_MS
                    && !snap.isFlowtableRisk() && !snap.isMarkConflict()
                    && ("READY".equals(snap.getState()) || "LIMITED".equals(snap.getState()))) {
                snap.setActiveVerified(true);
                snap.setVerifiedAt(old.getVerifiedAt());
                snap.setProtocolBlockIPv4(old.isProtocolBlockIPv4() && snap.isProtocolBlockIPv4());
                snap.setProtocolBlockIPv6(old.isProtocolBlockIPv6() && snap.isProtocolBlockIPv6());
            }
            return snap;
        });
    }

    // An ACK is evidence of an applied setting, never a new environment check.
    public void recordProtocol(long nodeId, String sessionId, ProtocolState observed) {
        liveCapabilities.computeIfPresent(nodeId, (key, live) -> {
            if (live.sessionId.equals(sessionId)) {
                long rev = live.protocolState == null ? 0 : live.protocolState.revision();
                if (observed == null) live.protocolState = ProtocolState.pending(rev);
                else if (observed.revision() >= rev) live.protocolState = observed;
            }
            return live;
        });
    }

    public void clearNode(long nodeId, String sessionId) {
        liveCapabilities.computeIfPresent(nodeId, (k, existing) ->
                sessionId == null || sessionId.equals(existing.getSessionId()) ? null : existing);
    }

    public CapabilitySnapshot getFreshLive(long nodeId, String activeSessionId) {
        CapabilitySnapshot snap = liveCapabilities.get(nodeId);
        if (snap == null || !snap.isFresh(System.currentTimeMillis())) {
            return null;
        }
        if (activeSessionId == null || !activeSessionId.equals(snap.getSessionId())) {
            return null;
        }
        return snap;
    }
}
