package io.quorumdb.node;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.client.Outcome;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.client.check.History;
import io.quorumdb.client.check.LinearizabilityChecker;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Command.*;
import io.quorumdb.kv.Result;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** End-to-end tests against three real node processes talking gRPC over localhost. */
class ClusterProcessTest {
    static final Duration ELECTION = Duration.ofSeconds(15);
    @TempDir Path dir;
    LocalCluster cluster;

    @AfterEach
    void stop() throws Exception { if (cluster != null) cluster.close(); }

    static byte[] b(String s) { return s.getBytes(UTF_8); }

    static Result committed(Outcome o) {
        assertInstanceOf(Outcome.Committed.class, o, () -> "expected committed, got " + o);
        return ((Outcome.Committed) o).result();
    }

    /** Guided experiment 1: acknowledged writes survive the real leader's death. */
    @Test
    void leaderKillElectsNewLeaderAndKeepsAcknowledgedWrites() throws Exception {
        cluster = new LocalCluster(dir, 3);
        String leader = cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("exp1")) {
            Result.Written w = (Result.Written) committed(c.submit(new Put(c.nextId(), "config:checkout_enabled", b("true"))));
            assertEquals(new Result.Found(b("true"), w.version()), committed(c.submit(new Get(c.nextId(), "config:checkout_enabled"))));

            cluster.kill(leader);
            String next = cluster.awaitLeader(ELECTION);
            assertNotEquals(leader, next);
            assertEquals(new Result.Found(b("true"), w.version()), committed(c.submit(new Get(c.nextId(), "config:checkout_enabled"))),
                    "acknowledged write survives leader crash\n" + cluster.logs());
            committed(c.submit(new Put(c.nextId(), "config:second", b("v2"))));

            cluster.start(leader); // old leader rejoins as follower and catches up
            long deadline = System.nanoTime() + ELECTION.toNanos();
            while (System.nanoTime() < deadline) {
                var st = cluster.statuses().get(leader);
                if (st != null && st.getRole().equals("FOLLOWER") && st.getLastApplied() >= w.version() + 1) break;
                Thread.sleep(50);
            }
            var st = cluster.statuses().get(leader);
            assertNotNull(st);
            assertEquals("FOLLOWER", st.getRole());
            assertTrue(st.getLastApplied() > w.version(), "restarted node re-applied committed entries: " + st);
        }
    }

    /** M7 (ADR 0016): GET is served by ReadIndex without a log entry; --read-mode log keeps the logged GET. */
    @Test
    void readIndexGetAddsNoLogEntryWhileLoggedModeDoes() throws Exception {
        cluster = new LocalCluster(dir, 3);
        String leader = cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("ri")) {
            Result.Written w = (Result.Written) committed(c.submit(new Put(c.nextId(), "config:flag", b("on"))));
            long lastBefore = cluster.statuses().get(leader).getLastIndex();
            for (int i = 0; i < 5; i++) {
                Outcome o = c.submit(new Get(c.nextId(), "config:flag"));
                assertEquals(new Result.Found(b("on"), w.version()), committed(o));
                assertTrue(((Outcome.Committed) o).logIndex() >= w.version(), "served from state applied through the write");
            }
            assertEquals(new Result.Absent(), committed(c.submit(new Get(c.nextId(), "config:missing"))));
            assertEquals(lastBefore, cluster.statuses().get(leader).getLastIndex(), "ReadIndex GETs appended nothing\n" + cluster.logs());
        }
        cluster.close();
        cluster = new LocalCluster(Files.createDirectories(dir.resolve("logged")), 3, List.of("--read-mode", "log"));
        String l2 = cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("logged")) {
            committed(c.submit(new Put(c.nextId(), "config:flag", b("on"))));
            long lastBefore = cluster.statuses().get(l2).getLastIndex();
            committed(c.submit(new Get(c.nextId(), "config:flag")));
            assertEquals(lastBefore + 1, cluster.statuses().get(l2).getLastIndex(), "logged GET is a log entry");
        }
    }

    /** Guided experiment 2: with 1 of 3 nodes nothing commits; restoring a majority recovers. */
    @Test
    void noQuorumMeansNoSuccessfulCommitThenRecovers() throws Exception {
        cluster = new LocalCluster(dir, 3);
        String leader = cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("exp2")) {
            committed(c.submit(new Put(c.nextId(), "inventory:demo", b("1"))));
        }
        List<String> followers = cluster.ids.stream().filter(id -> !id.equals(leader)).toList();
        cluster.kill(followers.get(0));
        try (QuorumClient c = cluster.client("exp2b")) {
            committed(c.submit(new Put(c.nextId(), "inventory:demo", b("2")))); // 2 of 3 still commit
        }
        cluster.kill(followers.get(1));
        Put blocked;
        try (QuorumClient c = cluster.client("exp2c", Duration.ofSeconds(4))) {
            blocked = new Put(c.nextId(), "inventory:demo", b("3"));
            Outcome o = c.submit(blocked);
            assertFalse(o instanceof Outcome.Committed, "must not report success without a majority: " + o);
            assertInstanceOf(Outcome.Unknown.class, o, "leader appended locally, so the outcome is unknown, not 'not written'");
        }
        cluster.start(followers.get(0));
        try (QuorumClient c = cluster.client("exp2c", Duration.ofSeconds(20))) {
            // Retrying the same logical request resolves the ambiguity exactly once.
            Result r1 = committed(c.submit(blocked));
            Result r2 = committed(c.submit(blocked));
            assertEquals(r1, r2, "dedup returns the original result");
            assertInstanceOf(Result.Written.class, r1);
        }
    }

    /** Guided experiment 6: kill all nodes, restart with the same disks; state and dedup results survive. */
    @Test
    void fullClusterRestartKeepsStateAndDedupResults() throws Exception {
        cluster = new LocalCluster(dir, 3);
        cluster.awaitLeader(ELECTION);
        RequestId fixed = new RequestId("exp6", 42);
        Result first;
        try (QuorumClient c = cluster.client("exp6")) {
            first = committed(c.submit(new Put(fixed, "config:flag", b("on"))));
        }
        for (String id : cluster.ids) cluster.kill(id);
        for (String id : cluster.ids) cluster.start(id);
        cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("exp6-after")) {
            assertEquals(first, committed(c.submit(new Put(fixed, "config:flag", b("on")))), "retry after full restart: original result");
            assertEquals(new Result.RequestConflict(), committed(c.submit(new Put(fixed, "config:flag", b("off")))));
            Result.Written w = (Result.Written) first;
            assertEquals(new Result.Found(b("on"), w.version()), committed(c.submit(new Get(c.nextId(), "config:flag"))));
        }
    }

    /**
     * M4 gate on real processes: a follower that was down while the others compacted their logs catches
     * up through InstallSnapshot; request dedup survives snapshots, the transfer and a full restart.
     */
    @Test
    void laggedFollowerCatchesUpThroughSnapshotAndDedupSurvives() throws Exception {
        cluster = new LocalCluster(dir, 3, List.of("--snapshot-every", "20"));
        String leader = cluster.awaitLeader(ELECTION);
        String lagger = cluster.ids.stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
        RequestId early = new RequestId("exp4", 1);
        Result first;
        try (QuorumClient c = cluster.client("exp4")) {
            first = committed(c.submit(new Put(early, "early", b("v0"))));
            cluster.kill(lagger);
            for (int i = 2; i <= 120; i++) committed(c.submit(new Put(new RequestId("exp4", i), "k" + (i % 10), b("v" + i))));
        }
        var before = cluster.statuses();
        long leaderCommit = before.values().stream().filter(s -> s != null).mapToLong(s -> s.getCommitIndex()).max().orElseThrow();
        assertTrue(before.values().stream().filter(s -> s != null).allMatch(s -> s.getSnapshotIndex() >= 100),
                "live nodes compacted: " + before);
        long lagLogBefore = Files.size(dir.resolve(lagger).resolve("raft.log"));

        cluster.start(lagger);
        long end = System.nanoTime() + ELECTION.toNanos();
        while (System.nanoTime() < end) {
            var s = cluster.statuses().get(lagger);
            if (s != null && s.getLastApplied() >= leaderCommit) break;
            Thread.sleep(50);
        }
        var st = cluster.statuses().get(lagger);
        assertNotNull(st, cluster.logs());
        assertTrue(st.getLastApplied() >= leaderCommit, "lagger caught up: " + st + "\n" + cluster.logs());
        assertTrue(st.getSnapshotIndex() >= 100, "lagger now holds the leader's snapshot: " + st);
        assertTrue(Files.readString(dir.resolve(lagger + ".log")).contains("restored snapshot"), "caught up via InstallSnapshot");
        assertTrue(Files.size(dir.resolve(lagger).resolve("raft.log")) <= lagLogBefore + 4096, "lagger's log holds only the post-snapshot tail");

        try (QuorumClient c = cluster.client("exp4-retry")) {
            assertEquals(first, committed(c.submit(new Put(early, "early", b("v0")))), "retry of a pre-snapshot request: original result");
        }
        for (String id : cluster.ids) cluster.kill(id);
        for (String id : cluster.ids) cluster.start(id);
        cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("exp4-after")) {
            assertEquals(first, committed(c.submit(new Put(early, "early", b("v0")))), "and again after a full restart from snapshots");
            assertArrayEquals(b("v120"), ((Result.Found) committed(c.submit(new Get(c.nextId(), "k0")))).value(), "last write survived");
            assertEquals(new Result.RequestConflict(), committed(c.submit(new Put(early, "early", b("changed")))));
        }
    }

    /** Guided experiment 5: concurrent CAS on one version, exactly one winner; retry returns identical result. */
    @Test
    void concurrentCasHasExactlyOneWinner() throws Exception {
        cluster = new LocalCluster(dir, 3);
        cluster.awaitLeader(ELECTION);
        int clients = 8;
        long version;
        try (QuorumClient c = cluster.client("setup")) {
            version = ((Result.Written) committed(c.submit(new Put(c.nextId(), "inventory:demo", b("10"))))).version();
        }
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        List<Future<Object[]>> fs = new ArrayList<>();
        CountDownLatch go = new CountDownLatch(1);
        for (int i = 0; i < clients; i++) {
            int n = i;
            fs.add(pool.submit(() -> {
                try (QuorumClient c = cluster.client("cas-" + n)) {
                    Cas cas = new Cas(c.nextId(), "inventory:demo", OptionalLong.of(version), b("9-by-" + n));
                    go.await();
                    return new Object[] {cas, committed(c.submit(cas))};
                }
            }));
        }
        go.countDown();
        List<Object[]> results = new ArrayList<>();
        for (var f : fs) results.add(f.get(60, TimeUnit.SECONDS));
        pool.shutdown();
        List<Object[]> winners = results.stream().filter(r -> r[1] instanceof Result.Written).toList();
        assertEquals(1, winners.size(), "exactly one CAS wins");
        long winVersion = ((Result.Written) winners.get(0)[1]).version();
        for (Object[] r : results)
            if (r[1] instanceof Result.CasMismatch m) assertEquals(OptionalLong.of(winVersion), m.currentVersion());
        try (QuorumClient c = cluster.client(((Cas) winners.get(0)[0]).requestId().clientId())) {
            assertEquals(winners.get(0)[1], committed(c.submit((Cas) winners.get(0)[0])), "same request id → identical result");
        }
    }

    /**
     * Concurrent random workload on 3 keys while the leader is SIGKILLed and later restarted. The
     * recorded history (with unknown outcomes kept as possibly-effective) must be linearizable.
     */
    @Test
    void historyAcrossLeaderFailureIsLinearizable() throws Exception {
        cluster = new LocalCluster(dir, 3);
        String leader = cluster.awaitLeader(ELECTION);
        History history = new History();
        int workers = 5, opsPerWorker = 24;
        String[] keys = {"k0", "k1", "k2"};
        AtomicBoolean killed = new AtomicBoolean();
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        List<Future<?>> fs = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            int proc = w;
            fs.add(pool.submit(() -> {
                Random rnd = new Random(proc);
                try (QuorumClient c = cluster.client("w" + proc, Duration.ofSeconds(8))) {
                    for (int i = 0; i < opsPerWorker; i++) {
                        String key = keys[rnd.nextInt(keys.length)];
                        Command.ClientCommand cmd = switch (rnd.nextInt(4)) {
                            case 0, 1 -> new Get(c.nextId(), key);
                            case 2 -> new Put(c.nextId(), key, b("w" + proc + "-" + i));
                            default -> new Cas(c.nextId(), key, rnd.nextBoolean() ? OptionalLong.empty() : OptionalLong.of(1 + rnd.nextInt(60)), b("c" + proc + "-" + i));
                        };
                        long t0 = System.nanoTime();
                        Outcome o = c.submit(cmd);
                        history.add(new History.Op(proc, cmd, t0, System.nanoTime(), o));
                        if (proc == 0 && i == opsPerWorker / 3 && killed.compareAndSet(false, true)) {
                            cluster.kill(leader);
                        }
                    }
                }
                return null;
            }));
        }
        for (var f : fs) f.get(5, TimeUnit.MINUTES);
        pool.shutdown();
        List<History.Op> ops = history.ops();
        long committedOps = ops.stream().filter(o -> o.outcome() instanceof Outcome.Committed).count();
        long unknownOps = ops.stream().filter(o -> o.outcome() instanceof Outcome.Unknown).count();
        System.out.println("history: " + ops.size() + " ops, committed=" + committedOps + " unknown=" + unknownOps
                + " failed=" + (ops.size() - committedOps - unknownOps));
        assertTrue(killed.get());
        assertTrue(committedOps > ops.size() / 2, "most operations commit despite the failover");
        var report = LinearizabilityChecker.check(history);
        assertTrue(report.linearizable(), report.detail());
        System.out.println("checker: " + report.detail());
    }

    /**
     * Majority loss mid-workload with short client deadlines, so some operations end UNKNOWN (appended
     * by the stranded leader, maybe committed later, maybe overwritten) or FAILED (connection refused).
     * After restoring the nodes, the whole history must still be linearizable.
     */
    @Test
    void historyAcrossMajorityLossWithUnknownOutcomesIsLinearizable() throws Exception {
        cluster = new LocalCluster(dir, 3);
        String leader = cluster.awaitLeader(ELECTION);
        String follower = cluster.ids.stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
        History history = new History();
        int workers = 4, opsPerWorker = 30;
        String[] keys = {"k0", "k1", "k2"};
        ExecutorService pool = Executors.newFixedThreadPool(workers + 1);
        List<Future<?>> fs = new ArrayList<>();
        fs.add(pool.submit(() -> {                   // chaos: lose the majority for ~3 s, then restore
            Thread.sleep(800);
            cluster.kill(follower);
            Thread.sleep(300);
            String current = cluster.awaitLeader(ELECTION);
            String other = cluster.ids.stream().filter(id -> !id.equals(follower) && !id.equals(current)).findFirst().orElseThrow();
            cluster.kill(other);                      // only `current` left: it may append, never commit
            Thread.sleep(3000);
            cluster.start(follower);
            cluster.start(other);
            return null;
        }));
        for (int w = 0; w < workers; w++) {
            int proc = w;
            fs.add(pool.submit(() -> {
                Random rnd = new Random(100 + proc);
                try (QuorumClient c = cluster.client("m" + proc, Duration.ofMillis(1200))) {
                    for (int i = 0; i < opsPerWorker; i++) {
                        String key = keys[rnd.nextInt(keys.length)];
                        Command.ClientCommand cmd = switch (rnd.nextInt(4)) {
                            case 0 -> new Get(c.nextId(), key);
                            case 1, 2 -> new Put(c.nextId(), key, b("m" + proc + "-" + i));
                            default -> new Cas(c.nextId(), key, OptionalLong.empty(), b("c" + proc + "-" + i));
                        };
                        long t0 = System.nanoTime();
                        Outcome o = c.submit(cmd);
                        history.add(new History.Op(proc, cmd, t0, System.nanoTime(), o));
                        Thread.sleep(40);
                    }
                }
                return null;
            }));
        }
        for (var f : fs) f.get(5, TimeUnit.MINUTES);
        pool.shutdown();
        // Read every key once more after recovery so late effects of unknown writes are observed.
        cluster.awaitLeader(ELECTION);
        try (QuorumClient c = cluster.client("final-reader", Duration.ofSeconds(20))) {
            for (String k : keys) {
                Get g = new Get(c.nextId(), k);
                long t0 = System.nanoTime();
                Outcome o = committedOutcome(c.submit(g));
                history.add(new History.Op(99, g, t0, System.nanoTime(), o));
            }
        }
        List<History.Op> ops = history.ops();
        long committedOps = ops.stream().filter(o -> o.outcome() instanceof Outcome.Committed).count();
        long unknownOps = ops.stream().filter(o -> o.outcome() instanceof Outcome.Unknown).count();
        System.out.println("majority-loss history: " + ops.size() + " ops, committed=" + committedOps + " unknown=" + unknownOps
                + " failed=" + (ops.size() - committedOps - unknownOps));
        assertTrue(unknownOps + (ops.size() - committedOps - unknownOps) > 0, "the outage must produce non-committed outcomes");
        var report = LinearizabilityChecker.check(history);
        assertTrue(report.linearizable(), report.detail());
        System.out.println("checker: " + report.detail());
    }

    static Outcome committedOutcome(Outcome o) {
        committed(o);
        return o;
    }

    @Test
    void invalidRequestsAreRejectedBeforeLogging() throws Exception {
        cluster = new LocalCluster(dir, 3);
        cluster.awaitLeader(ELECTION);
        var ch = io.grpc.Grpc.newChannelBuilder(cluster.endpoints().get(0).split("=")[1], io.grpc.InsecureChannelCredentials.create()).build();
        try {
            var stub = io.quorumdb.contracts.kv.KvGrpc.newBlockingStub(ch).withDeadlineAfter(5, TimeUnit.SECONDS);
            var reply = stub.submit(io.quorumdb.contracts.kv.CommandRequest.newBuilder().setClientId("x")
                    .setGet(io.quorumdb.contracts.kv.GetOp.newBuilder().setKey("")).build());
            assertEquals(io.quorumdb.contracts.kv.CommandReply.Status.INVALID_ARGUMENT, reply.getStatus());
        } finally {
            ch.shutdownNow();
        }
    }
}
