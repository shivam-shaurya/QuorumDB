package io.quorumdb.gateway;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Gateway-observed command metrics: what this gateway sent and saw back, over a sliding window.
 * Not cluster-wide truth (other clients, e.g. the CLI, are not counted). Thread-safe.
 */
final class Metrics {
    static final long WINDOW_MS = 60_000;
    private record Sample(long atMs, long latencyMicros, String outcome) {}

    private final ArrayDeque<Sample> window = new ArrayDeque<>();
    private final Map<String, Long> totals = new LinkedHashMap<>();
    private final long startedAt = System.currentTimeMillis();

    synchronized void record(String outcome, long latencyNanos) {
        long now = System.currentTimeMillis();
        window.addLast(new Sample(now, latencyNanos / 1000, outcome));
        totals.merge(outcome, 1L, Long::sum);
        prune(now);
    }

    private void prune(long now) {
        while (!window.isEmpty() && (now - window.peekFirst().atMs > WINDOW_MS || window.size() > 200_000)) window.removeFirst();
    }

    synchronized Map<String, Object> summary() {
        long now = System.currentTimeMillis();
        prune(now);
        Map<String, Long> counts = new LinkedHashMap<>();
        List<Long> committed = new ArrayList<>();
        long last10s = 0;
        for (Sample s : window) {
            counts.merge(s.outcome, 1L, Long::sum);
            if (s.outcome.equals("COMMITTED")) committed.add(s.latencyMicros);
            if (now - s.atMs <= 10_000) last10s++;
        }
        committed.sort(null);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("source", "gateway-observed commands only (this gateway's clients), not cluster-wide");
        out.put("windowSeconds", WINDOW_MS / 1000);
        out.put("opsPerSecond10s", last10s / 10.0);
        out.put("countsInWindow", counts);
        Map<String, Object> latency = new LinkedHashMap<>();  // not Map.of: percentiles are null with no samples
        latency.put("p50", pct(committed, 50));
        latency.put("p95", pct(committed, 95));
        latency.put("p99", pct(committed, 99));
        latency.put("samples", committed.size());
        out.put("committedLatencyMs", latency);
        out.put("totalsSinceStart", new LinkedHashMap<>(totals));
        out.put("gatewayStartedAt", startedAt);
        return out;
    }

    /** Nearest-rank percentile in milliseconds; null when there are no samples. */
    static Double pct(List<Long> sortedMicros, int p) {
        if (sortedMicros.isEmpty()) return null;
        int rank = (int) Math.ceil(p / 100.0 * sortedMicros.size());
        return sortedMicros.get(Math.max(0, rank - 1)) / 1000.0;
    }
}
