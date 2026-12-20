package io.quorumdb.bench;

import com.google.gson.Gson;
import io.quorumdb.client.Outcome;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.StorageStats;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Result;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.stream.Stream;

/**
 * End-to-end benchmark against real node JVMs on this machine (M6). Closed loop: each client thread sends
 * one command, waits for the outcome, sends the next. A fresh cluster with empty data directories is
 * started for every trial.
 *
 * <pre>
 * quorumdb-bench load     --nodes 3 --clients 16 --workload write|read|mixed --warmup 3 --duration 10 --trials 3 --out f.jsonl
 * quorumdb-bench failover --clients 4 --kills 5 --kill-every 4 --out f.jsonl
 * </pre>
 *
 * <p>Measurement window: only operations that start and complete inside [warm-up end, window end] count
 * toward latency and throughput; "attempted" counts operations started in the window. Unknown outcomes are
 * reported separately, never as failures or successes. Acknowledged writes use unique keys and are read
 * back through the normal linearizable (logged) GET path after the run.
 */
public final class Bench {
    /** KvStateMachine.DEFAULT_MAX_DEDUP_ENTRIES: every request id (reads included) holds a slot for the cluster's life. */
    static final int DEDUP_CAPACITY = 100_000;

    record Config(String mode, int nodes, int clients, String workload, int warmupS, int durationS, int trials,
                  int valueBytes, int keys, int verifyMax, int kills, int killEveryS, long seed, Path out, Path workDir, String label, List<String> nodeArgs) {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0 || !(args[0].equals("load") || args[0].equals("failover"))) {
            System.err.println("usage: quorumdb-bench load|failover [--nodes N --clients C --workload write|read|mixed --warmup S"
                    + " --duration S --trials T --value-bytes B --keys K --verify-max V --kills K --kill-every S --seed X --out FILE --label L"
                    + " --node-args '--max-batch 1']");
            System.exit(2);
        }
        Map<String, String> o = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i += 2) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) throw new IllegalArgumentException("bad argument " + args[i]);
            o.put(args[i].substring(2), args[i + 1]);
        }
        boolean failover = args[0].equals("failover");
        Config c = new Config(args[0], intOpt(o, "nodes", 3), intOpt(o, "clients", 4), o.getOrDefault("workload", "write"),
                intOpt(o, "warmup", 3), intOpt(o, "duration", 10), intOpt(o, "trials", failover ? 1 : 3),
                intOpt(o, "value-bytes", 128), intOpt(o, "keys", 1000), intOpt(o, "verify-max", 20_000),
                intOpt(o, "kills", failover ? 5 : 0), intOpt(o, "kill-every", 4), Long.parseLong(o.getOrDefault("seed", "1")),
                Path.of(o.getOrDefault("out", "bench-results.jsonl")), Path.of(o.getOrDefault("work-dir", System.getProperty("java.io.tmpdir"))),
                o.getOrDefault("label", ""),
                o.getOrDefault("node-args", "").isBlank() ? List.of() : List.of(o.get("node-args").trim().split("\\s+")));
        if (failover && c.nodes() < 3) throw new IllegalArgumentException("failover needs at least 3 nodes");
        if (!List.of("write", "read", "mixed").contains(c.workload())) throw new IllegalArgumentException("unknown workload " + c.workload());
        for (int t = 1; t <= c.trials(); t++) {
            Map<String, Object> r = trial(c, t);
            String line = new Gson().toJson(r);
            Files.writeString(c.out(), line + "\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            System.out.println(summary(r));
        }
    }

    private final Config cfg;
    private final int trial;
    private volatile boolean stop;
    private volatile long windowStart = Long.MAX_VALUE, windowEnd = Long.MAX_VALUE;

    static Map<String, Object> trial(Config c, int t) throws Exception { return new Bench(c, t).run(); }

    private Bench(Config cfg, int trial) {
        this.cfg = cfg;
        this.trial = trial;
    }

    /** Per client thread; read by the main thread only after join. */
    private static final class Worker {
        long attempted, committed, unknown, failed, rejected;
        long[] latNanos = new long[1024];
        int nLat;
        long[] completions = new long[1024];
        int nComp;
        final List<String> acked = new ArrayList<>(), unknownKeys = new ArrayList<>();
        final List<String> errors = new ArrayList<>();

        void lat(long v) {
            if (nLat == latNanos.length) latNanos = Arrays.copyOf(latNanos, nLat * 2);
            latNanos[nLat++] = v;
        }

        void completion(long t) {
            if (nComp == completions.length) completions = Arrays.copyOf(completions, nComp * 2);
            completions[nComp++] = t;
        }
    }

    private Map<String, Object> run() throws Exception {
        Path dir = Files.createTempDirectory(cfg.workDir(), "qdb-bench-");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("time", Instant.now().toString());
        out.put("label", cfg.label());
        out.put("mode", cfg.mode());
        out.put("trial", trial);
        out.put("config", Map.ofEntries(Map.entry("nodes", cfg.nodes()),
                Map.entry("clients", cfg.clients()),
                Map.entry("workload", cfg.workload()),
                Map.entry("warmupS", cfg.warmupS()),
                Map.entry("durationS", cfg.durationS()),
                Map.entry("valueBytes", cfg.valueBytes()),
                Map.entry("preloadedKeys", cfg.keys()),
                Map.entry("seed", cfg.seed() + trial),
                Map.entry("kills", cfg.kills()),
                Map.entry("killEveryS", cfg.killEveryS()),
                Map.entry("nodeArgs", cfg.nodeArgs())));
        out.put("env", Map.of("javaVersion", System.getProperty("java.version"), "os", System.getProperty("os.name") + " " + System.getProperty("os.version"),
                "arch", System.getProperty("os.arch"), "cores", Runtime.getRuntime().availableProcessors(),
                "nodeJvm", "-Xmx256m, tick 50 ms, request timeout 5 s, snapshot every 10000 (node defaults)", "topology", "localhost JVMs, loopback gRPC",
                "dedupCapacityPerCluster", DEDUP_CAPACITY));
        boolean ok = false;
        try (BenchCluster cluster = new BenchCluster(dir, cfg.nodes(), cfg.nodeArgs()); QuorumClient admin = cluster.client("bench-admin-" + trial)) {
            cluster.awaitLeader(admin, Duration.ofSeconds(20));
            if (!cfg.workload().equals("write")) preload(admin, out);

            List<Worker> workers = new ArrayList<>();
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < cfg.clients(); i++) {
                Worker w = new Worker();
                workers.add(w);
                int idx = i;
                threads.add(Thread.ofPlatform().name("client-" + i).start(() -> clientLoop(cluster, idx, w)));
            }
            Thread.sleep(cfg.warmupS() * 1000L);
            Map<String, Long> cpu0 = cpu(cluster);
            long t0 = System.nanoTime();
            windowStart = t0;
            List<Map<String, Object>> kills = cfg.mode().equals("failover") ? killLoop(cluster, admin) : List.of();
            if (kills.isEmpty()) Thread.sleep(cfg.durationS() * 1000L);
            long t1 = System.nanoTime();
            windowEnd = t1;
            Map<String, Long> cpu1 = cpu(cluster);
            stop = true;
            for (Thread t : threads) t.join(30_000);

            double windowS = (t1 - t0) / 1e9;
            out.put("windowSeconds", windowS);
            long attempted = 0, committed = 0, unknown = 0, failed = 0, rejected = 0;
            long[] lat = new long[0];
            List<String> acked = new ArrayList<>(), unknownKeys = new ArrayList<>(), errors = new ArrayList<>();
            long[] comps = new long[0];
            for (Worker w : workers) {
                attempted += w.attempted; committed += w.committed; unknown += w.unknown; failed += w.failed; rejected += w.rejected;
                lat = concat(lat, Arrays.copyOf(w.latNanos, w.nLat));
                comps = concat(comps, Arrays.copyOf(w.completions, w.nComp));
                acked.addAll(w.acked);
                unknownKeys.addAll(w.unknownKeys);
                if (errors.size() < 5) errors.addAll(w.errors.subList(0, Math.min(5 - errors.size(), w.errors.size())));
            }
            Arrays.sort(lat);
            Arrays.sort(comps);
            Map<String, Object> res = new LinkedHashMap<>();
            res.put("attempted", attempted);
            res.put("committed", committed);
            res.put("unknown", unknown);
            res.put("failed", failed);
            res.put("rejectedByLimits", rejected);
            res.put("committedOpsPerSec", committed / windowS);
            res.put("attemptedOpsPerSec", attempted / windowS);
            res.put("latencyMs", latency(lat));
            res.put("sampleErrors", errors);
            out.put("results", res);
            if (!kills.isEmpty()) {
                for (Map<String, Object> k : kills) {
                    long tk = (long) k.remove("killNanos");
                    int i = Arrays.binarySearch(comps, tk);
                    int first = i >= 0 ? i : -i - 1;
                    k.put("firstCommitAfterKillMs", first < comps.length ? (comps[first] - tk) / 1e6 : null);
                }
                out.put("kills", kills);
            }
            out.put("nodes", nodeStats(cluster, cpu0, cpu1, t1 - t0));
            out.put("verification", verify(cluster, acked, unknownKeys));
            ok = true;
        } catch (Exception e) {
            out.put("status", "FAILED");
            out.put("error", e.toString());
            out.put("logsKeptIn", dir.toString());
            return out;
        }
        out.put("status", ok ? "OK" : "FAILED");
        deleteTree(dir); // our own temporary directory, created above
        return out;
    }

    private void preload(QuorumClient admin, Map<String, Object> out) {
        long t0 = System.nanoTime();
        for (int k = 0; k < cfg.keys(); k++) {
            String key = "pre:" + k;
            Outcome o = admin.submit(new Command.Put(admin.nextId(), key, value(key)));
            if (!(o instanceof Outcome.Committed c) || !(c.result() instanceof Result.Written))
                throw new IllegalStateException("preload of " + key + " failed: " + o);
        }
        out.put("preloadSeconds", (System.nanoTime() - t0) / 1e9);
    }

    private void clientLoop(BenchCluster cluster, int idx, Worker w) {
        Random r = new Random(cfg.seed() * 1_000_003L + trial * 1_009L + idx);
        long seq = 0;
        try (QuorumClient c = cluster.client("b" + trial + "-" + idx)) {
            while (!stop) {
                String key;
                Command.ClientCommand cmd;
                boolean uniqueWrite = false;
                int p = cfg.workload().equals("mixed") ? r.nextInt(100) : -1;
                if (cfg.workload().equals("write")) {
                    key = "bench:" + idx + ":" + seq++;
                    cmd = new Command.Put(c.nextId(), key, value(key));
                    uniqueWrite = true;
                } else if (cfg.workload().equals("read") || p < 50) {
                    key = "pre:" + r.nextInt(cfg.keys());
                    cmd = new Command.Get(c.nextId(), key);
                } else if (p < 90) {
                    key = "pre:" + r.nextInt(cfg.keys());
                    cmd = new Command.Put(c.nextId(), key, value(key));
                } else {
                    key = "cas:" + idx + ":" + seq++;
                    cmd = new Command.Cas(c.nextId(), key, OptionalLong.empty(), value(key));
                    uniqueWrite = true;
                }
                long t0 = System.nanoTime();
                Outcome o = c.submit(cmd);
                long t1 = System.nanoTime();
                boolean started = t0 >= windowStart && t0 <= windowEnd, inWindow = started && t1 <= windowEnd;
                if (started) w.attempted++;
                switch (o) {
                    case Outcome.Committed cm when cm.result() instanceof Result.Rejected -> {
                        if (inWindow) w.rejected++;
                        if (w.errors.size() < 5) w.errors.add(key + ": " + cm.result());
                    }
                    case Outcome.Committed cm -> {
                        if (inWindow) { w.committed++; w.lat(t1 - t0); }
                        w.completion(t1);
                        if (uniqueWrite && cm.result() instanceof Result.Written) w.acked.add(key);
                    }
                    case Outcome.Unknown u -> {
                        if (inWindow) w.unknown++;
                        if (uniqueWrite) w.unknownKeys.add(key);
                        if (w.errors.size() < 5) w.errors.add(key + ": unknown: " + u.reason());
                    }
                    case Outcome.Failed f -> {
                        if (inWindow) w.failed++;
                        if (w.errors.size() < 5) w.errors.add(key + ": failed: " + f.reason());
                    }
                }
            }
        }
    }

    /** SIGKILL the current leader every kill-every seconds; time until another node is observed as leader. */
    private List<Map<String, Object>> killLoop(BenchCluster cluster, QuorumClient admin) throws Exception {
        List<Map<String, Object>> kills = new ArrayList<>();
        for (int k = 0; k < cfg.kills(); k++) {
            Thread.sleep(cfg.killEveryS() * 1000L);
            String old = cluster.awaitLeader(admin, Duration.ofSeconds(20));
            long tk = System.nanoTime();
            cluster.kill(old);
            String next = null;
            while (System.nanoTime() - tk < 20_000_000_000L) {
                next = cluster.leader(admin);
                if (next != null && !next.equals(old)) break;
                Thread.sleep(5);
            }
            long te = System.nanoTime();
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("killed", old);
            m.put("newLeader", next);
            m.put("leaderObservedAfterMs", next == null ? null : (te - tk) / 1e6);
            m.put("killNanos", tk);
            kills.add(m);
            cluster.start(old); // rejoin as follower; recovers from its own data directory
        }
        Thread.sleep(cfg.killEveryS() * 1000L);
        return kills;
    }

    private Map<String, Object> verify(BenchCluster cluster, List<String> acked, List<String> unknownKeys) {
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("acknowledgedWrites", acked.size());
        List<String> sample = new ArrayList<>(acked);
        Collections.shuffle(sample, new Random(cfg.seed() + trial));
        sample = sample.subList(0, Math.min(cfg.verifyMax(), sample.size()));
        long present = 0, missing = 0, wrongValue = 0, notVerified = 0;
        List<String> problems = new ArrayList<>();
        try (QuorumClient c = cluster.client("bench-verify-" + trial)) {
            for (String key : sample) {
                Outcome o = c.submit(new Command.Get(c.nextId(), key));
                if (o instanceof Outcome.Committed cm && cm.result() instanceof Result.Found f) {
                    if (Arrays.equals(f.value(), value(key))) present++; else { wrongValue++; problems.add(key + ": wrong value"); }
                } else if (o instanceof Outcome.Committed cm && cm.result() instanceof Result.Absent) {
                    missing++;
                    problems.add(key + ": ACKNOWLEDGED WRITE MISSING");
                } else {
                    notVerified++;
                    if (problems.size() < 5) problems.add(key + ": could not verify: " + o);
                }
            }
            v.put("verified", sample.size());
            v.put("present", present);
            v.put("missing", missing);
            v.put("wrongValue", wrongValue);
            v.put("notVerified", notVerified);
            long uPresent = 0, uAbsent = 0;
            for (String key : unknownKeys.subList(0, Math.min(cfg.verifyMax(), unknownKeys.size()))) {
                Outcome o = c.submit(new Command.Get(c.nextId(), key));
                if (o instanceof Outcome.Committed cm && cm.result() instanceof Result.Found) uPresent++;
                else if (o instanceof Outcome.Committed cm && cm.result() instanceof Result.Absent) uAbsent++;
            }
            v.put("unknownWrites", unknownKeys.size());
            v.put("unknownLaterPresent", uPresent);
            v.put("unknownLaterAbsent", uAbsent);
        }
        v.put("problems", problems.subList(0, Math.min(10, problems.size())));
        return v;
    }

    private Map<String, Object> nodeStats(BenchCluster cluster, Map<String, Long> cpu0, Map<String, Long> cpu1, long windowNanos) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (String id : cluster.ids) {
            Map<String, Object> m = new LinkedHashMap<>();
            if (cpu0.containsKey(id) && cpu1.containsKey(id) && cpu1.get(id) >= cpu0.get(id))
                m.put("cpuPercentOfOneCore", 100.0 * (cpu1.get(id) - cpu0.get(id)) / windowNanos);
            Process p = cluster.process(id);
            if (p != null) m.put("rssMiB", rssMiB(p.pid()));
            try {
                NodeTelemetry t = cluster.telemetry(id);
                StorageStats s = t.getStorage();
                m.put("role", t.getStatus().getRole());
                m.put("term", t.getStatus().getTerm());
                m.put("commitIndex", t.getStatus().getCommitIndex());
                m.put("snapshotIndex", t.getStatus().getSnapshotIndex());
                m.put("logBytes", s.getLogBytes());
                m.put("snapshotBytes", s.getSnapshotBytes());
                m.put("logAppends", s.getLogAppends());
                m.put("fsyncs", s.getFsyncs());
                m.put("fsyncAvgMicros", s.getFsyncAvgMicros());
                m.put("fsyncMaxMicros", s.getFsyncMaxMicros());
                m.put("hardStateWrites", s.getHardstateWrites());
                m.put("snapshotsTaken", s.getSnapshotsTaken());
                m.put("proposalBatches", s.getProposalBatches());
                m.put("batchedCommands", s.getBatchedCommands());
                m.put("maxBatch", s.getMaxBatch());
                m.put("readIndexReads", s.getReadIndexReads());
                m.put("readIndexFallbacks", s.getReadIndexFallbacks());
                m.put("note", "storage counters are since this node process started");
            } catch (RuntimeException e) {
                m.put("telemetryError", e.getMessage());
            }
            out.put(id, m);
        }
        return out;
    }

    private static Map<String, Long> cpu(BenchCluster cluster) {
        Map<String, Long> m = new LinkedHashMap<>();
        for (String id : cluster.ids) {
            Process p = cluster.process(id);
            Long ns = p == null ? null : cpuNanos(ps(p.pid(), "time="));
            if (ns != null) m.put(id, ns);
        }
        return m;
    }

    /** Parses ps cumulative CPU time "[[dd-]hh:]mm:ss[.ss]" (macOS and Linux); null if unparsable. */
    static Long cpuNanos(String t) {
        if (t == null || t.isBlank()) return null;
        try {
            String s = t.trim();
            long days = 0;
            int dash = s.indexOf('-');
            if (dash > 0) { days = Long.parseLong(s.substring(0, dash)); s = s.substring(dash + 1); }
            String[] parts = s.split(":");
            double secs = 0;
            for (String part : parts) secs = secs * 60 + Double.parseDouble(part);
            return (long) ((days * 86400 + secs) * 1e9);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String ps(long pid, String field) {
        try {
            Process ps = new ProcessBuilder("ps", "-o", field, "-p", Long.toString(pid)).redirectErrorStream(true).start();
            String s = new String(ps.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            ps.waitFor();
            return s;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /** Resident set size from ps (macOS and Linux); null if unavailable. */
    private static Double rssMiB(long pid) {
        String s = ps(pid, "rss=");
        try {
            return s == null || s.isEmpty() ? null : Long.parseLong(s) / 1024.0;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Deterministic value for a key, so verification can recompute it. */
    private byte[] value(String key) {
        byte[] v = new byte[cfg.valueBytes()];
        byte[] k = key.getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < v.length; i++) v[i] = k.length == 0 ? 0 : k[i % k.length];
        return v;
    }

    /** Nearest-rank percentiles over committed operations in the window. */
    static Map<String, Object> latency(long[] sortedNanos) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("samples", sortedNanos.length);
        if (sortedNanos.length == 0) return m;
        m.put("p50", pct(sortedNanos, 50));
        m.put("p95", pct(sortedNanos, 95));
        m.put("p99", pct(sortedNanos, 99));
        m.put("max", sortedNanos[sortedNanos.length - 1] / 1e6);
        m.put("mean", Arrays.stream(sortedNanos).average().orElse(0) / 1e6);
        return m;
    }

    static double pct(long[] sorted, double p) {
        int rank = (int) Math.ceil(p / 100.0 * sorted.length);
        return sorted[Math.max(0, rank - 1)] / 1e6;
    }

    private static long[] concat(long[] a, long[] b) {
        long[] r = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }

    @SuppressWarnings("unchecked")
    private static String summary(Map<String, Object> r) {
        if (!"OK".equals(r.get("status"))) return "trial " + r.get("trial") + " FAILED: " + r.get("error") + " (logs: " + r.get("logsKeptIn") + ")";
        Map<String, Object> c = (Map<String, Object>) r.get("config"), res = (Map<String, Object>) r.get("results"),
                lat = (Map<String, Object>) res.get("latencyMs"), v = (Map<String, Object>) r.get("verification");
        return String.format("%s nodes=%s clients=%s workload=%s trial=%s: %.0f ops/s committed, p50=%s p95=%s p99=%s ms, unknown=%s failed=%s rejected=%s;"
                        + " verified %s/%s acked writes, missing=%s%s",
                r.get("mode"), c.get("nodes"), c.get("clients"), c.get("workload"), r.get("trial"), (double) res.get("committedOpsPerSec"),
                fmt(lat.get("p50")), fmt(lat.get("p95")), fmt(lat.get("p99")), res.get("unknown"), res.get("failed"), res.get("rejectedByLimits"),
                v.get("verified"), v.get("acknowledgedWrites"), v.get("missing"),
                r.containsKey("kills") ? "; kills=" + r.get("kills") : "");
    }

    private static String fmt(Object d) { return d == null ? "-" : String.format("%.2f", (double) d); }

    private static int intOpt(Map<String, String> o, String k, int def) {
        int v = Integer.parseInt(o.getOrDefault(k, Integer.toString(def)));
        if (v < 0) throw new IllegalArgumentException("--" + k + " must be >= 0");
        return v;
    }

    private static void deleteTree(Path dir) throws IOException {
        try (Stream<Path> s = Files.walk(dir)) {
            for (Path p : s.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(p);
        }
    }
}
