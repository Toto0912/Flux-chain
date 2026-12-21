package com.admin.service.nft;

import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bounded, TTL-scoped diagnostic cache partitioned by (ownerKind, ownerId,
 * nodeId, instanceId, generation, protocol, resourceId) so one successful renewal can
 * never erase another protocol's failure, and stale generations/instances never
 * leak into newer deployments.
 */
@Component
public class LeaseDiagnosticRegistry {

    public static final int MAX_ENTRIES = 4096;
    public static final long ENTRY_TTL_MS = 10 * 60 * 1000L;

    private record Key(String ownerKind, long ownerId, long nodeId, String instanceId, long generation,
                       String protocol, String resourceId) {}

    public record Entry(
            String ownerKind,
            long ownerId,
            long nodeId,
            String instanceId,
            long generation,
            String protocol,
            String resourceId,
            String code,
            String pauseReason,
            String detail,
            int pendingUsageCount,
            long oldestPendingAgeMs,
            long observedAt
    ) {}

    private final ConcurrentHashMap<Key, Entry> failures = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Key, Long> lastSuccess = new ConcurrentHashMap<>();

    public void recordFailure(String ownerKind, long ownerId, long nodeId, String instanceId,
                              long generation, String protocol, String resourceId,
                              String code, String pauseReason, String detail,
                              int pendingUsageCount, long oldestPendingAgeMs, long now) {
        if (ownerKind == null || protocol == null || code == null) return;
        String inst = normalizeInstance(instanceId);
        Key key = new Key(ownerKind, ownerId, nodeId, inst, generation, protocol, resourceId);
        Entry failure = new Entry(ownerKind, ownerId, nodeId, inst, generation, protocol,
                resourceId, code, pauseReason, detail, pendingUsageCount, oldestPendingAgeMs, now);
        failures.compute(key, (k, previous) -> lastSuccess.getOrDefault(k, 0L) > now ||
                (previous != null && (previous.observedAt() > now
                        || ("CUT_UNCONFIRMED".equals(code) && previous.observedAt() + ENTRY_TTL_MS > now
                            && issueRank(mapToUiIssue(previous.code(), previous.pauseReason())) < issueRank("UNCONFIRMED")))) ? previous : failure);
        evictIfNeeded(now);
    }

    public void recordSuccess(String kind, long ownerId, long nodeId, String instance,
                              long generation, String protocol, String resourceId, long now) {
        if (kind == null || protocol == null) return;
        String inst = normalizeInstance(instance);
        Key key = new Key(kind, ownerId, nodeId, inst, generation, protocol, resourceId);
        lastSuccess.merge(key, now, Math::max);
        clearThrough(key, now);
        if (!inst.isEmpty()) clearThrough(new Key(kind, ownerId, nodeId, "", generation, protocol, resourceId), now);
        // Ordinary forwards have one resource per protocol. An owner-level
        // metering warning can also be recorded without a resource ID.
        if ("forward".equals(kind) && resourceId != null) {
            clearThrough(new Key(kind, ownerId, nodeId, inst, generation, protocol, null), now);
        }
        if (lastSuccess.size() > MAX_ENTRIES) pruneOldestSuccess(now);
    }

    private void clearThrough(Key key, long time) {
        failures.computeIfPresent(key, (k, e) -> e.observedAt() <= time ? null : e);
    }

    public void clearOwner(String ownerKind, long ownerId) {
        if (ownerKind == null) return;
        failures.keySet().removeIf(k -> ownerKind.equals(k.ownerKind()) && k.ownerId() == ownerId);
        lastSuccess.keySet().removeIf(k -> ownerKind.equals(k.ownerKind()) && k.ownerId() == ownerId);
    }

    public long lastSuccessAt(String kind, long ownerId, long nodeId, String instance, long generation,
                              String protocol, String resourceId) {
        return lastSuccess.getOrDefault(new Key(kind, ownerId, nodeId, normalizeInstance(instance), generation,
                protocol, resourceId), 0L);
    }

    // The instance that sent a diagnostic belongs to its own node, including
    // intermediate and exit nodes. Keep recent evidence while a node is offline.
    public Map<Long, String> issuesByOwner(String kind, Map<Long, Long> revisions,
                                          java.util.function.LongFunction<String> liveInstance, long now) {
        Map<Long, String> results = new HashMap<>(), instances = new HashMap<>();
        failures.forEach((key, entry) -> {
            if (now - entry.observedAt() > ENTRY_TTL_MS) {
                failures.remove(key, entry);
                return;
            }
            if (!kind.equals(entry.ownerKind()) || !Objects.equals(revisions.get(entry.ownerId()), entry.generation())) return;
            String current = instances.computeIfAbsent(entry.nodeId(), node -> normalizeInstance(liveInstance.apply(node)));
            if (!current.isEmpty() && !entry.instanceId().isEmpty() && !current.equals(entry.instanceId())) return;
            String issue = mapToUiIssue(entry.code(), entry.pauseReason());
            if (issue != null) results.merge(entry.ownerId(), issue, (a, b) -> issueRank(a) <= issueRank(b) ? a : b);
        });
        return results;
    }

    public List<Entry> activeFor(String ownerKind, long ownerId, long generation, String currentInstanceId, long now) {
        String expectedInst = normalizeInstance(currentInstanceId);
        List<Entry> matched = new ArrayList<>();
        for (var it = failures.entrySet().iterator(); it.hasNext(); ) {
            var e = it.next();
            Entry val = e.getValue();
            if (now - val.observedAt() > ENTRY_TTL_MS) {
                failures.remove(e.getKey(), val);
                continue;
            }
            if (!ownerKind.equals(val.ownerKind()) || val.ownerId() != ownerId || val.generation() != generation) {
                continue;
            }
            if (!expectedInst.isEmpty() && !val.instanceId().isEmpty() && !expectedInst.equals(val.instanceId())) {
                continue;
            }
            matched.add(val);
        }
        return matched;
    }

    /**
     * Resolves a higher-specificity UI issue code when active diagnostics identify
     * the exact failure cause (e.g. USAGE_PENDING, CLOCK_ANOMALY, RESTART_UNVERIFIED).
     */
    public String resolveSpecificIssue(String ownerKind, long ownerId, long generation, String currentInstanceId, long now) {
        List<Entry> list = activeFor(ownerKind, ownerId, generation, currentInstanceId, now);
        if (list.isEmpty()) return null;
        String best = null;
        int bestRank = Integer.MAX_VALUE;
        for (Entry e : list) {
            String mapped = mapToUiIssue(e.code(), e.pauseReason());
            if (mapped == null) continue;
            int rank = issueRank(mapped);
            if (rank < bestRank) {
                bestRank = rank;
                best = mapped;
            }
        }
        return best;
    }

    private static String mapToUiIssue(String code, String pauseReason) {
        if ("DNS_GUARD_PENDING".equals(code)) return "DNS_GUARD_PENDING";
        if ("USAGE_PENDING".equals(code)) return "USAGE_PENDING";
        if ("CLOCK_ANOMALY".equals(code) || "CLOCK_ANOMALY".equals(pauseReason)) return "CLOCK_ANOMALY";
        if ("RESTART_UNVERIFIED".equals(code) || "RESTART_UNVERIFIED".equals(pauseReason)) return "RESTART_UNVERIFIED";
        if ("LEASE_EXPIRED".equals(code) || "LEASE_EXPIRED".equals(pauseReason)) return "EXPIRED";
        if ("RECOVERING".equals(code)) return "RECOVERING";
        return "UNCONFIRMED";
    }

    private static int issueRank(String issue) {
        return switch (issue) {
            case "USAGE_PENDING" -> 1;
            case "CLOCK_ANOMALY" -> 2;
            case "RESTART_UNVERIFIED" -> 3;
            case "RECOVERING" -> 4;
            case "EXPIRED" -> 5;
            case "DNS_GUARD_PENDING" -> 6;
            case "UNCONFIRMED" -> 7;
            default -> 99;
        };
    }

    private void evictIfNeeded(long now) {
        if (failures.size() <= MAX_ENTRIES) return;
        failures.entrySet().removeIf(e -> now - e.getValue().observedAt() > ENTRY_TTL_MS);
        if (failures.size() <= MAX_ENTRIES) return;
        List<Map.Entry<Key, Entry>> all = new ArrayList<>(failures.entrySet());
        all.sort(Comparator.comparingLong(a -> a.getValue().observedAt()));
        int toRemove = all.size() - MAX_ENTRIES;
        for (int i = 0; i < toRemove; i++) {
            failures.remove(all.get(i).getKey(), all.get(i).getValue());
        }
    }

    private void pruneOldestSuccess(long now) {
        lastSuccess.entrySet().removeIf(e -> now - e.getValue() > 24 * 60 * 60 * 1000L);
        if (lastSuccess.size() <= MAX_ENTRIES) return;
        List<Map.Entry<Key, Long>> all = new ArrayList<>(lastSuccess.entrySet());
        all.sort(Comparator.comparingLong(Map.Entry::getValue));
        int toRemove = all.size() - MAX_ENTRIES;
        for (int i = 0; i < toRemove; i++) {
            lastSuccess.remove(all.get(i).getKey(), all.get(i).getValue());
        }
    }

    private static String normalizeInstance(String instanceId) {
        return instanceId == null ? "" : instanceId.trim();
    }
}
