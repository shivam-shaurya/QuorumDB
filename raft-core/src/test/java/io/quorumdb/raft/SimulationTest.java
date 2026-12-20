package io.quorumdb.raft;

import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.storage.LogEntry;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Cluster-level tests on the deterministic simulator. Replay a failure with
 * {@code ./gradlew :raft-core:test -Dquorumdb.sim.first=<seed> -Dquorumdb.sim.seeds=1}.
 */
class SimulationTest {
    static final RaftConfig CFG = new RaftConfig(10, 20, 3, 8, 1 << 20);

    static LongStream seeds() {
        long first = Long.getLong("quorumdb.sim.first", 1);
        return LongStream.range(first, first + Long.getLong("quorumdb.sim.seeds", 300));
    }

    /**
     * Random faults (10% drop, 5% duplication, delays 1–5 ticks so messages reorder, crashes, restarts,
     * partitions) with safety invariants checked every step; then heal everything and require liveness.
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void randomFaultsPreserveSafetyAndRecoverLiveness(long seed) {
        int n = seed % 2 == 0 ? 3 : 5;
        runRandomFaults(new Simulation(n, seed, new Simulation.Faults(0.10, 0.05, 5), CFG), n);
    }

    static LongStream longDelaySeeds() {
        long first = Long.getLong("quorumdb.sim.first", 1);
        return LongStream.range(first, first + Long.getLong("quorumdb.sim.longDelaySeeds", 100));
    }

    /**
     * Messages delayed up to 40 ticks (longer than an election plus a commit), as after a process pause or a
     * congested link: a reply to an old heartbeat can arrive after a newer leader committed writes. ReadIndex
     * must not count such a reply as confirming a later read (M7).
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("longDelaySeeds")
    void randomFaultsWithLongDelaysNeverServeStaleReads(long seed) {
        int n = seed % 2 == 0 ? 3 : 5;
        runRandomFaults(new Simulation(n, seed, new Simulation.Faults(0.10, 0.05, 40), CFG), n);
    }

    /** Snapshot chunk size of 48 bytes, so every transfer spans many InstallSnapshot messages. */
    static final RaftConfig SNAP_CFG = new RaftConfig(10, 20, 3, 8, 48);
    static final java.util.concurrent.atomic.AtomicInteger RANDOM_SNAPSHOT_TRANSFERS = new java.util.concurrent.atomic.AtomicInteger();
    static final java.util.concurrent.atomic.AtomicInteger RANDOM_SNAPSHOT_SEEDS = new java.util.concurrent.atomic.AtomicInteger();

    static LongStream snapshotSeeds() {
        long first = Long.getLong("quorumdb.sim.first", 1);
        return LongStream.range(first, first + Long.getLong("quorumdb.sim.snapshotSeeds", 200));
    }

    /**
     * Same random faults with frequent snapshots (every 2–7 applied entries) and tiny chunks: lagging or
     * restarted nodes must catch up through InstallSnapshot while chunks are dropped, duplicated and
     * reordered, and nodes crash mid-transfer. All invariants, including state-machine safety on the
     * restored applied lists, are checked every step.
     */
    @ParameterizedTest(name = "seed {0}")
    @MethodSource("snapshotSeeds")
    void randomFaultsWithSnapshotsPreserveSafetyAndRecoverLiveness(long seed) {
        int n = seed % 2 == 0 ? 3 : 5;
        var sim = new Simulation(n, seed, new Simulation.Faults(0.10, 0.05, 5), SNAP_CFG);
        sim.snapshotEvery = 2 + sim.rnd.nextInt(6);
        runRandomFaults(sim, n);
        RANDOM_SNAPSHOT_TRANSFERS.addAndGet(sim.snapshotTransfers);
        RANDOM_SNAPSHOT_SEEDS.incrementAndGet();
    }

    static final java.util.concurrent.atomic.AtomicInteger READS_CONFIRMED = new java.util.concurrent.atomic.AtomicInteger();
    static final java.util.concurrent.atomic.AtomicInteger READS_FAILED = new java.util.concurrent.atomic.AtomicInteger();

    @org.junit.jupiter.api.AfterAll
    static void randomRunsExercisedReadIndex() {
        System.out.println("ReadIndex reads in random runs: confirmed " + READS_CONFIRMED.get() + ", failed on step-down " + READS_FAILED.get());
        if (RANDOM_SNAPSHOT_SEEDS.get() >= 50) assertTrue(READS_CONFIRMED.get() > 0 && READS_FAILED.get() > 0, "random runs must confirm and fail reads");
    }

    @org.junit.jupiter.api.AfterAll
    static void randomSnapshotSeedsExercisedInstallSnapshot() {
        System.out.println("random snapshot seeds: " + RANDOM_SNAPSHOT_SEEDS.get() + ", completed InstallSnapshot transfers: " + RANDOM_SNAPSHOT_TRANSFERS.get());
        if (RANDOM_SNAPSHOT_SEEDS.get() >= 50) assertTrue(RANDOM_SNAPSHOT_TRANSFERS.get() > 0, "random runs never completed a snapshot transfer");
    }

    private static void runRandomFaults(Simulation sim, int n) {
        long seed = sim.seed;
        int proposal = 0;
        for (int step = 0; step < 1500; step++) {
            double r = sim.rnd.nextDouble();
            List<String> up = sim.up();
            List<String> down = sim.ids.stream().filter(id -> !up.contains(id)).toList();
            if (r < 0.04 && !up.isEmpty()) {
                String target = up.get(sim.rnd.nextInt(up.size())), p = "s" + seed + "-p" + proposal++;
                if (proposal % 3 == 0) sim.proposeBatch(target, List.of(p + "a", p + "b", p + "c")); // group commit path
                else sim.propose(target, p);
            }
            else if (r < 0.045 && !up.isEmpty()) sim.crash(up.get(sim.rnd.nextInt(up.size())));
            else if (r < 0.055 && !down.isEmpty()) sim.start(down.get(sim.rnd.nextInt(down.size())));
            else if (r < 0.06) {
                Set<String> side = sim.randomSubset(1 + sim.rnd.nextInt(n - 1));
                Set<String> other = new HashSet<>(sim.ids);
                other.removeAll(side);
                sim.partition(List.of(side, other));
            } else if (r < 0.068) sim.heal();
            // ReadIndex reads on random live nodes, including isolated old leaders (must never return stale data).
            if (step % 7 == 0 && !up.isEmpty()) sim.requestRead(up.get(step / 7 % up.size()));
            sim.step();
        }
        READS_CONFIRMED.addAndGet(sim.readsConfirmed);
        READS_FAILED.addAndGet(sim.readsFailed);
        sim.heal();
        for (String id : sim.ids) if (!sim.up().contains(id)) sim.start(id);
        sim.faults = Simulation.Faults.NONE;
        if (!sim.commitsEverywhere("final-" + seed, 3000)) sim.fail("no progress after healing everything");
        sim.checkLogMatching();
    }

    // ------------------------------------------------------------ snapshots (M4)

    /** A follower that missed compacted entries catches up through a multi-chunk InstallSnapshot. */
    @Test
    void laggedFollowerCatchesUpThroughInstallSnapshot() {
        var sim = new Simulation(3, 29, Simulation.Faults.NONE, SNAP_CFG);
        sim.snapshotEvery = 5;
        assertTrue(sim.commitsEverywhere("base", 300));
        String lagger = sim.ids.stream().filter(id -> !id.equals(sim.leader().id())).findFirst().orElseThrow();
        sim.crash(lagger);
        for (int i = 0; i < 30; i++) assertTrue(sim.commitsEverywhere("while-down-" + i, 300));
        RaftNode leader = sim.leader();
        assertTrue(sim.disks.get(leader.id()).snapshotIndex() > sim.disks.get(lagger).lastIndex() + 1,
                "leader compacted entries the lagger still needs");
        sim.start(lagger);
        assertTrue(sim.commitsEverywhere("after-catch-up", 500));
        assertTrue(sim.snapshotTransfers >= 1, "caught up via InstallSnapshot");
        assertTrue(sim.chunksDelivered.get(lagger) > 1, "transfer was chunked");
        assertTrue(hasCommitted(sim, "while-down-0"));
        sim.checkLogMatching();
    }

    /** A follower crash in the middle of a transfer loses the partial chunks; the transfer restarts and completes. */
    @Test
    void followerCrashMidTransferRestartsTheTransfer() {
        var sim = new Simulation(3, 31, Simulation.Faults.NONE, SNAP_CFG);
        sim.snapshotEvery = 5;
        assertTrue(sim.commitsEverywhere("base", 300));
        String lagger = sim.ids.stream().filter(id -> !id.equals(sim.leader().id())).findFirst().orElseThrow();
        sim.crash(lagger);
        for (int i = 0; i < 30; i++) assertTrue(sim.commitsEverywhere("while-down-" + i, 300));
        sim.start(lagger);
        assertTrue(sim.runUntil(() -> sim.chunksDelivered.getOrDefault(lagger, 0) >= 3, 300), "transfer started");
        assertEquals(0, sim.snapshotTransfers, "and is not finished yet");
        sim.crash(lagger);
        sim.run(20);
        sim.start(lagger);
        assertTrue(sim.commitsEverywhere("after-resume", 600));
        assertEquals(1, sim.snapshotTransfers);
    }

    /** All nodes restart from their snapshots: state is restored before any leader exists. */
    @Test
    void allNodesRestartFromSnapshots() {
        var sim = new Simulation(3, 37, Simulation.Faults.NONE, SNAP_CFG);
        sim.snapshotEvery = 4;
        for (int i = 0; i < 12; i++) assertTrue(sim.commitsEverywhere("v" + i, 300));
        for (String id : sim.ids) sim.crash(id);
        sim.manual = true; // no messages: prove restoration needs no leader
        for (String id : sim.ids) {
            sim.start(id);
            long snap = sim.disks.get(id).snapshotIndex();
            assertTrue(snap > 0, id + " has a snapshot");
            assertEquals(snap, sim.nodes.get(id).commitIndex(), "snapshot is a durable commit lower bound");
            assertEquals(snap, sim.applied.get(id).size(), id + " restored its state from the snapshot");
        }
        sim.dropHeld();
        sim.manual = false;
        assertTrue(sim.commitsEverywhere("after-full-restart", 500));
        assertTrue(hasCommitted(sim, "v0"));
    }

    @Test
    void electsExactlyOneLeaderAndReplicates() {
        var sim = new Simulation(3, 7, Simulation.Faults.NONE, CFG);
        assertTrue(sim.runUntil(() -> sim.leader() != null, 200));
        assertTrue(sim.commitsEverywhere("hello", 200));
        long leaders = sim.nodes.values().stream().filter(x -> x.role() == RaftNode.Role.LEADER).count();
        assertEquals(1, leaders);
    }

    @Test
    void leaderCrashElectsNewLeaderAndKeepsCommittedEntries() {
        var sim = new Simulation(3, 11, Simulation.Faults.NONE, CFG);
        assertTrue(sim.commitsEverywhere("before-crash", 300));
        RaftNode old = sim.leader();
        sim.crash(old.id());
        assertTrue(sim.runUntil(() -> sim.leader() != null, 300), "majority of 2 elects a new leader");
        assertNotEquals(old.id(), sim.leader().id());
        assertTrue(sim.commitsEverywhere("after-crash", 300));
        sim.start(old.id());
        assertTrue(sim.commitsEverywhere("after-restart", 300));
        assertTrue(hasCommitted(sim, "before-crash"));
    }

    @Test
    void noCommitWithoutMajorityThenRecovers() {
        var sim = new Simulation(3, 13, Simulation.Faults.NONE, CFG);
        assertTrue(sim.commitsEverywhere("warmup", 300));
        RaftNode leader = sim.leader();
        List<String> followers = sim.ids.stream().filter(id -> !id.equals(leader.id())).toList();
        sim.crash(followers.get(0));
        sim.crash(followers.get(1));
        ProposeResult.Accepted a = sim.propose(leader.id(), "no-quorum");
        assertNotNull(a, "leader still accepts locally");
        long commitBefore = leader.commitIndex();
        sim.run(300);
        assertEquals(commitBefore, leader.commitIndex(), "cannot commit with 1 of 3");
        sim.start(followers.get(0));
        assertTrue(sim.commitsEverywhere("restored", 400));
    }

    /**
     * Old leader isolated: it keeps reporting LEADER in its old term but cannot commit; the majority
     * elects a new leader; after healing, the old leader's uncommitted suffix is replaced.
     */
    @Test
    void isolatedOldLeaderCannotCommitAndItsSuffixIsRepaired() {
        var sim = new Simulation(3, 17, Simulation.Faults.NONE, CFG);
        assertTrue(sim.commitsEverywhere("base", 300));
        RaftNode old = sim.leader();
        Set<String> majority = new HashSet<>(sim.ids);
        majority.remove(old.id());
        sim.partition(List.of(Set.of(old.id()), majority));
        ProposeResult.Accepted lost = sim.propose(old.id(), "doomed");
        assertNotNull(lost);
        assertTrue(sim.runUntil(() -> sim.leader() != null && !sim.leader().id().equals(old.id()), 400));
        assertEquals(RaftNode.Role.LEADER, old.role(), "isolated node still believes it leads (old term)");
        assertTrue(old.currentTerm() < sim.leader().currentTerm());
        assertTrue(old.commitIndex() < lost.index(), "old leader never commits without quorum");
        assertTrue(sim.commitsOn(majority, "majority-write", 300), "majority side keeps committing");
        sim.heal();
        assertTrue(sim.commitsEverywhere("after-heal", 400));
        assertEquals(RaftNode.Role.FOLLOWER, old.role());
        assertFalse(hasCommitted(sim, "doomed"), "uncommitted entry from the isolated leader was replaced");
        LogEntry atLost = sim.disks.get(old.id()).entry(lost.index());
        assertNotEquals(lost.term(), atLost.term(), "old leader's suffix overwritten by the new leader's entries");
    }

    @Test
    void allNodesRestartAndCommittedStateIsReapplied() {
        var sim = new Simulation(5, 19, Simulation.Faults.NONE, CFG);
        for (int i = 0; i < 5; i++) assertTrue(sim.commitsEverywhere("v" + i, 300));
        long committedBefore = sim.committed().size();
        for (String id : sim.ids) sim.crash(id);
        for (String id : sim.ids) sim.start(id);
        assertTrue(sim.commitsEverywhere("after-full-restart", 500));
        for (String id : sim.ids) assertTrue(sim.applied.get(id).size() > committedBefore, id + " reapplied history");
    }

    /**
     * Raft paper Figure 8, scripted message by message on 5 nodes. A leader that re-replicates an
     * old-term entry to a majority must not commit it; otherwise a later leader can overwrite it and
     * the simulator's state-machine-safety invariant fires.
     */
    @Test
    void figure8PriorTermEntryOnMajorityIsNotCommitted() {
        var cfg = new RaftConfig(10, 20, 3, 1, 1 << 20); // one entry per AppendEntries for precise control
        var sim = new Simulation(5, 23, Simulation.Faults.NONE, cfg);
        sim.manual = true;
        java.util.function.BiPredicate<Message, Set<String>> between = (m, s) -> s.contains(m.from()) && s.contains(m.to());
        java.util.function.Predicate<Message> votes = m -> m instanceof Message.RequestVote || m instanceof Message.RequestVoteResponse;

        // (a) n1 leads term 1; its no-op (index 1) reaches everyone; "x" (index 2) reaches only n2.
        sim.timeoutNode("n1");
        sim.deliver(m -> true);
        assertEquals(RaftNode.Role.LEADER, sim.nodes.get("n1").role());
        long t1 = sim.nodes.get("n1").currentTerm();
        sim.propose("n1", "x");
        sim.deliver(m -> between.test(m, Set.of("n1", "n2")));
        sim.dropHeld();
        assertEquals(2, sim.disks.get("n2").lastIndex());

        // (b) n1 crashes; n5 wins with n3, n4 and appends its own no-op at index 2, replicated nowhere.
        sim.crash("n1");
        sim.timeoutNode("n5");
        sim.deliver(m -> votes.test(m) && between.test(m, Set.of("n3", "n4", "n5")));
        assertEquals(RaftNode.Role.LEADER, sim.nodes.get("n5").role());
        sim.dropHeld();
        assertTrue(sim.disks.get("n5").termAt(2) > t1);

        // (c) n5 crashes; n1 restarts and wins a later term with n2, n3 (retrying elections as needed).
        sim.crash("n5");
        sim.start("n1");
        while (sim.nodes.get("n1").role() != RaftNode.Role.LEADER) {
            sim.timeoutNode("n1");
            sim.deliver(m -> votes.test(m) && between.test(m, Set.of("n1", "n2", "n3", "n4")));
            sim.dropHeld();
        }
        // n1 probes n3 (rejected: n3 lacks index 2), backtracks and re-replicates index 2 (old term);
        // once n3 holds index 2 it is never sent n1's current-term no-op (index 3).
        sim.nodes.get("n1").tick(); sim.nodes.get("n1").tick(); sim.nodes.get("n1").tick(); // heartbeat round
        sim.deliver(m -> between.test(m, Set.of("n1", "n2"))
                || (between.test(m, Set.of("n1", "n3"))
                    && !(m instanceof Message.AppendEntries ae && sim.disks.get("n3").lastIndex() >= 2
                         && ae.entries().stream().anyMatch(e -> e.index() >= 3))));
        sim.dropHeld();
        assertEquals(2, sim.disks.get("n3").lastIndex(), "old-term entry now on n1, n2, n3: a majority");
        assertTrue(sim.nodes.get("n1").commitIndex() < 2, "Figure 2: never commit a prior-term entry by counting replicas");

        // (d) n1 crashes; n5 restarts, wins with n3, n4 (its last term is higher) and overwrites index 2.
        sim.crash("n1");
        sim.start("n5");
        while (sim.nodes.get("n5").role() != RaftNode.Role.LEADER) {
            sim.timeoutNode("n5");
            sim.deliver(m -> votes.test(m) && between.test(m, Set.of("n3", "n4", "n5")));
            sim.dropHeld();
        }
        for (int i = 0; i < 3; i++) {
            for (int k = 0; k < cfg.heartbeatTicks(); k++) sim.nodes.get("n5").tick();
            sim.deliver(m -> between.test(m, Set.of("n3", "n4", "n5")));
        }
        assertTrue(sim.nodes.get("n5").commitIndex() >= 3);
        assertNotEquals("x", new String(sim.committed().get(2L).payload(), StandardCharsets.UTF_8),
                "x was never committed, so overwriting it is safe");
    }

    private static boolean hasCommitted(Simulation sim, String payload) {
        return sim.committed().values().stream()
                .anyMatch(e -> new String(e.payload(), StandardCharsets.UTF_8).equals(payload));
    }
}
