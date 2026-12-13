package com.admin.service.segment;

import com.admin.common.utils.ForwardChainSelection;
import com.admin.service.ForwardChainProbeExecutor;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** Sparse evidence: absent = not requested, UNKNOWN = inconclusive, DOWN = measured failure. */
public final class RouteVerifier {

    public record Pair(int path, int target) {}

    public record Reading(String state, Double ms, long at) {
        static Reading unknown() {
            return new Reading("UNKNOWN", null, System.currentTimeMillis());
        }
    }

    public final Map<Pair, Reading> checked = new ConcurrentHashMap<>();
    public final Map<Pair, Reading> estimates = new LinkedHashMap<>();
    public final List<Pair> shortlist = new ArrayList<>();
    public final Pair current;
    public final boolean coverage, pairs, control;
    public final boolean hasIncumbent;
    public final int count, width;
    public Pair winner;
    public boolean conflict, uncertain;
    public Double improvement;
    private final double threshold;
    private final Map<Integer, Set<String>> sharedLinks = new HashMap<>();
    private final BitSet sharedPaths = new BitSet();
    private final BitSet checkOwnPort = new BitSet();

    public RouteVerifier(SegmentRound round, int old, String active) {
        var graph = round.graph;
        var chain = round.chain;
        count = graph.paths.size();
        width = graph.targets.size();
        threshold = chain.getSwitchThresholdMs();
        coverage =
            !graph.stun &&
            graph.business.size() > 1 &&
            ("round".equals(chain.getStrategy()) || "rand".equals(chain.getStrategy()));
        pairs = !graph.stun && graph.business.size() > 1 && "latency".equals(chain.getStrategy());
        control = round.useSegments() && round.number % 10 == 0;
        int target = graph.targetColumn(active);
        // Before the first pin, T1 is a probe seed only. No pair is protected by the threshold yet.
        hasIncumbent = !pairs || target >= 0;
        current = new Pair(old, Math.max(0, target));
        winner = current;
        for (var p : graph.paths) {
            var prefix = new Reading("UP", 0d, 0);
            for (String id : p.links()) {
                if (round.plan == null) {
                    prefix = Reading.unknown();
                    break;
                }
                var binding = round.resolve(p.pathIndex(), id);
                if (round.plan.shared(id)) {
                    sharedPaths.set(p.pathIndex());
                    sharedLinks.computeIfAbsent(p.pathIndex(), k -> new HashSet<>()).add(round.plan.groupId(id));
                    if (binding.source() == SegmentSamplingPlan.Source.UNSAMPLED) checkOwnPort.set(p.pathIndex());
                }
                prefix = add(prefix, binding.sample());
            }
            for (int t = 0; t < width; t++) estimates.put(
                new Pair(p.pathIndex(), t),
                add(prefix, round.samples.get(p.targets().get(t)))
            );
        }
    }

    // Full-path selection already committed. Describe that result without running the selector again.
    public void recordFallback(SegmentRound round, int selected, String active) {
        checked.putAll(round.fallbackReadings);
        int column = Math.max(0, round.graph.targetColumn(active));
        if (!pairs) {
            for (int t = 0; t < width; t++) {
                Reading reading = at(selected, t);
                if (reading != null && reading.ms() != null) {
                    column = t;
                    break;
                }
            }
        }
        winner = new Pair(selected, column);
        var actual = checked.get(winner);
        if (!hasIncumbent || actual == null || actual.ms() == null) return;
        if (coverage) {
            var complete = new ArrayList<Integer>();
            for (int i = 0; i < count; i++) if (at(i, width - 1) != null) complete.add(i);
            if (complete.contains(selected) && complete.contains(current.path())) coverageImprovement(complete, selected);
        } else {
            Reading previous = pairs ? checked.get(current) : at(current.path(), column);
            if (previous != null && previous.ms() != null) improvement = previous.ms() - actual.ms();
        }
    }

    private static Reading add(Reading prefix, SegmentRound.Sample s) {
        if ("DOWN".equals(prefix.state()) || (s != null && "DOWN".equals(s.state()))) return new Reading(
            "DOWN",
            null,
            0
        );
        if (prefix.ms() == null || s == null || s.latencyMs() == null) return Reading.unknown();
        return new Reading("UP", prefix.ms() + s.latencyMs(), 0);
    }

    public Reading at(int path, int target) {
        return checked.get(new Pair(path, target));
    }

    private List<Pair> order(int column) {
        var choices = new ArrayList<Pair>();
        for (int i = 0; i < count; i++) for (int t = 0; t < (pairs ? width : 1); t++) choices.add(
            new Pair(i, pairs ? t : column)
        );
        if (!coverage) {
            choices.sort(
                Comparator.<Pair>comparingInt(p ->
                    switch (estimates.get(p).state()) {
                        case "UP" -> 0;
                        case "UNKNOWN" -> 1;
                        default -> 2;
                    }
                )
                    .thenComparing(p -> estimates.get(p).ms(), Comparator.nullsLast(Double::compare))
                    .thenComparing(p -> p.path() != current.path())
            );
        } else {
            Map<Integer, List<Pair>> groups = new TreeMap<>(Comparator.reverseOrder());
            for (Pair p : choices)
                groups.computeIfAbsent(reachable(estimates, p.path()), k -> new ArrayList<>()).add(p);
            choices.clear();
            for (var group : groups.values()) {
                var columns = common(estimates, group);
                group.sort(
                    Comparator.<Pair>comparingDouble(p -> mean(estimates, p.path(), columns)).thenComparing(
                        p -> p.path() != current.path()
                    )
                );
                choices.addAll(group);
            }
        }
        return choices;
    }

    private int reachable(Map<Pair, Reading> data, int i) {
        int result = 0;
        for (int t = 0; t < width; t++) {
            var v = data.get(new Pair(i, t));
            if (v != null && v.ms() != null) result++;
        }
        return result;
    }

    private List<Integer> common(Map<Pair, Reading> data, List<Pair> group) {
        var result = new ArrayList<Integer>();
        for (int t = 0; t < width; t++) {
            final int j = t;
            if (group.stream().allMatch(p -> data.get(new Pair(p.path(), j)).ms() != null)) result.add(j);
        }
        return result;
    }

    private double mean(Map<Pair, Reading> data, int path, List<Integer> columns) {
        return columns
            .stream()
            .mapToDouble(t -> data.get(new Pair(path, t)).ms())
            .average()
            .orElse(0);
    }

    public void verify(ForwardChainProbeExecutor executor, Function<Pair, Reading> probe) throws InterruptedException {
        for (int t = 0; t < (coverage || pairs ? 1 : width); t++) {
            Pair incumbent = pairs ? current : new Pair(current.path(), t);
            var remaining = new ArrayList<Pair>();
            var batch = new ArrayList<Pair>();
            batch.add(incumbent);
            int slots = 2;
            for (Pair p : order(t)) {
                if (p.equals(incumbent)) continue;
                if (slots > 0 && (coverage ? reachable(estimates, p.path()) > 0 : estimates.get(p).ms() != null)) {
                    shortlist.add(p);
                    batch.add(p);
                    slots--;
                } else if (control || checkOwnPort.get(p.path())) {
                    // A port-specific check does not take a slot from the normal shortlist.
                    batch.add(p);
                } else remaining.add(p);
            }
            // If a shared estimate fails, check the same physical group first.
            var related = new HashSet<String>();
            for (Pair p : batch) if (sharedPaths.get(p.path())) related.addAll(sharedLinks.get(p.path()));
            if (!related.isEmpty()) remaining.sort(Comparator.comparing(p ->
                Collections.disjoint(related, sharedLinks.getOrDefault(p.path(), Set.of()))));
            measure(batch, executor, probe);
            if (uncertain) return;
            boolean full = needsFullCheck(batch);
            int offset = 0;
            while (offset < remaining.size() && (full || !anyUp(t))) {
                int end = full ? remaining.size() : Math.min(offset + 2, remaining.size());
                var next = remaining.subList(offset, end);
                measure(next, executor, probe);
                if (uncertain) return;
                offset = end;
                full |= needsFullCheck(next);
            }
            if (!anyUp(t)) continue;
            // Preserve a verified incumbent while its failed segment reading is in conflict.
            // Keep priority order: for FIFO only this target column is eligible.
            if (conflict && hasIncumbent) {
                for (int col = 0; col < (coverage ? width : 1); col++) {
                    var p = coverage ? new Pair(current.path(), col) : incumbent;
                    var measured = checked.get(p);
                    if (measured != null && measured.ms() != null && "DOWN".equals(estimates.get(p).state())) {
                        winner = p;
                        return;
                    }
                }
            }
            if (coverage) chooseCoverage();
            else chooseFastest(incumbent);
            return;
        }
    }

    private boolean needsFullCheck(List<Pair> batch) {
        if (conflict) return true;
        if (coverage) return batch.stream().anyMatch(p -> reachable(checked, p.path()) < width);
        // The shared port was reachable, but an actual route failed. Check the remaining
        // candidates even if another path in the shortlist still works.
        return batch.stream().anyMatch(p ->
            sharedPaths.get(p.path()) && estimates.get(p).ms() != null && "DOWN".equals(checked.get(p).state())
        );
    }

    private boolean anyUp(int column) {
        return checked
            .entrySet()
            .stream()
            .anyMatch(e -> (coverage || pairs || e.getKey().target() == column) && e.getValue().ms() != null);
    }

    private void measure(List<Pair> batch, ForwardChainProbeExecutor executor, Function<Pair, Reading> probe)
        throws InterruptedException {
        for (int t = 0; t < (coverage ? width : 1); t++) {
            final int column = t;
            var work = batch
                .stream()
                .map(p -> coverage ? new Pair(p.path(), column) : p)
                .distinct()
                .filter(p -> !checked.containsKey(p))
                .toList();
            executor.probePaths(work.size(), i -> {
                Pair p = work.get(i);
                var reading = probe.apply(p);
                checked.putIfAbsent(p, reading == null ? Reading.unknown() : reading);
            });
            for (Pair p : work) {
                Reading actual = checked.get(p);
                if (actual == null || "UNKNOWN".equals(actual.state())) {
                    uncertain = true;
                    return;
                }
                if (actual.ms() != null && "DOWN".equals(estimates.get(p).state())) conflict = true;
            }
        }
    }

    private void chooseFastest(Pair incumbent) {
        Pair best = checked
            .keySet()
            .stream()
            .filter(p -> checked.get(p).ms() != null)
            .min(
                Comparator.<Pair>comparingDouble(p -> checked.get(p).ms())
                    .thenComparing(p -> p.path() != current.path())
                    .thenComparingInt(Pair::path)
                    .thenComparingInt(Pair::target)
            )
            .orElseThrow();
        Double old = hasIncumbent ? checked.get(incumbent).ms() : null;
        if (old != null) improvement = old - checked.get(best).ms();
        winner = old == null || improvement > threshold ? best : incumbent;
    }

    private void chooseCoverage() {
        // Only fully measured rows enter the original coverage selector. Map back to deployment indices.
        var rows = new ArrayList<List<Double>>();
        var indices = new ArrayList<Integer>();
        for (int i = 0; i < count; i++) if (at(i, 0) != null) {
            var row = new ArrayList<Double>();
            for (int t = 0; t < width; t++) row.add(at(i, t).ms());
            rows.add(row);
            indices.add(i);
        }
        int selected = indices.get(
            ForwardChainSelection.chooseByCoverage(rows, indices.indexOf(current.path()), threshold)
        );
        int t = 0;
        while (at(selected, t).ms() == null) t++;
        winner = new Pair(selected, t);
        coverageImprovement(indices, selected);
    }

    private void coverageImprovement(List<Integer> indices, int selected) {
        var tied = indices
            .stream()
            .filter(i -> reachable(checked, i) == reachable(checked, selected))
            .map(i -> new Pair(i, 0))
            .toList();
        var cols = common(checked, tied);
        if (!cols.isEmpty() && reachable(checked, current.path()) == reachable(checked, selected)) improvement =
            mean(checked, current.path(), cols) - mean(checked, selected, cols);
    }
}
