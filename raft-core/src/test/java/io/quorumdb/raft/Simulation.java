package io.quorumdb.raft;

import io.quorumdb.raft.Message.RequestVoteResponse;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;

/**
 * Deterministic cluster simulator: virtual ticks, a seeded network that delays, drops, duplicates and
 * (via random delays) reorders messages, partitions, and crash/restart with intact storage.
 * Everything derives from one seed, so a failing seed replays exactly. Safety invariants are checked
 * after every step; violations throw with the seed and a bounded trace of recent events.
 */
final class Simulation {
    record Faults(double drop, double duplicate, int maxDelay) {
        static final Faults NONE = new Faults(0, 0, 1);
    }

    private record InFlight(long deliverAt, long order, Message msg) {}

    final long seed;
    final Random rnd;
    final List<String> ids;
    final RaftConfig config;
    Faults faults;
    long now;

    final Map<String, MemoryRaftStorage> disks = new HashMap<>();
    final Map<String, RaftNode> nodes = new HashMap<>();          // absent = crashed
    final Map<String, List<LogEntry>> applied = new HashMap<>();  // this runtime's applied entries
    private final Map<String, Integer> group = new HashMap<>();   // partition group per node
    private final PriorityQueue<InFlight> network =
            new PriorityQueue<>((a, b) -> a.deliverAt != b.deliverAt ? Long.compare(a.deliverAt, b.deliverAt) : Long.compare(a.order, b.order));
    private long order;
    /** Manual mode: messages are held until a test delivers them explicitly (scripted interleavings). */
    boolean manual;
    final List<Message> held = new ArrayList<>();
    /** > 0: every node snapshots once it has applied this many entries past its last snapshot. */
    int snapshotEvery;
    /** Snapshots installed from a leader (restores after start), for coverage assertions. */
    int snapshotTransfers;
    final Map<String, Integer> chunksDelivered = new HashMap<>();

    // Invariant bookkeeping across the whole run (survives crashes).
    private final Map<Long, String> leaderOfTerm = new HashMap<>();
    private final Map<Long, LogEntry> committed = new HashMap<>();   // index -> committed entry
    private final Map<Long, Long> commitTerm = new HashMap<>();      // index -> leader term that first committed it
    private final Map<String, String> voteOf = new HashMap<>();      // voter@term -> candidate
    private final Map<String, Long> lastTermSeen = new HashMap<>();
    private final Map<String, Long> lastCommitSeen = new HashMap<>();
    private final Deque<String> trace = new ArrayDeque<>();
    private int proposals;
    // ReadIndex (M7): a confirmed read must reflect every index known committed when it was requested.
    private record ReadReq(String node, long mustSee) {}
    private final Map<Long, ReadReq> reads = new HashMap<>();
    private long nextReadId = 1;
    int readsRequested, readsConfirmed, readsFailed;

    Simulation(int n, long seed, Faults faults, RaftConfig config) {
        this.seed = seed;
        this.rnd = new Random(seed);
        this.faults = faults;
        this.config = config;
        ids = new ArrayList<>();
        for (int i = 1; i <= n; i++) ids.add("n" + i);
        for (String id : ids) {
            disks.put(id, new MemoryRaftStorage());
            group.put(id, 0);
            start(id);
        }
    }

    // ------------------------------------------------------------ control

    void start(String id) {
        List<String> peers = ids.stream().filter(p -> !p.equals(id)).toList();
        List<LogEntry> app = new ArrayList<>();
        applied.put(id, app);
        lastCommitSeen.put(id, 0L);
        // Model state machine: the list of applied entries; its snapshot is that list, encoded.
        boolean[] started = {false};
        Applier applier = new Applier() {
            @Override public void apply(LogEntry e) { app.add(e); }
            @Override public void restore(Snapshot snap) {
                if (started[0]) snapshotTransfers++; // else: the restore on start
                List<LogEntry> image = decode(snap.data());
                if (image.size() != snap.lastIndex()) throw new IllegalStateException("snapshot image size mismatch");
                app.clear();
                app.addAll(image);
                log("restore " + id + " " + snap);
            }
        };
        nodes.put(id, new RaftNode(id, peers, config, disks.get(id), this::send, applier,
                new Random(rnd.nextLong()), new byte[0]));
        started[0] = true;
        log("start " + id);
    }

    static byte[] encode(List<LogEntry> entries) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buf)) {
            out.writeInt(entries.size());
            for (LogEntry e : entries) {
                out.writeLong(e.index());
                out.writeLong(e.term());
                out.writeInt(e.payload().length);
                out.write(e.payload());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buf.toByteArray();
    }

    static List<LogEntry> decode(byte[] data) {
        ByteBuffer b = ByteBuffer.wrap(data);
        List<LogEntry> out = new ArrayList<>();
        for (int n = b.getInt(), i = 0; i < n; i++) {
            long index = b.getLong(), term = b.getLong();
            byte[] p = new byte[b.getInt()];
            b.get(p);
            out.add(new LogEntry(index, term, p));
        }
        if (b.hasRemaining()) throw new IllegalArgumentException("trailing snapshot bytes");
        return out;
    }

    private void maybeSnapshot(RaftNode n) {
        if (snapshotEvery > 0 && n.lastApplied() - n.snapshotIndex() >= snapshotEvery && n.takeSnapshot(encode(applied.get(n.id()))))
            log("snapshot " + n.id() + " at " + n.lastApplied());
    }

    void crash(String id) {
        nodes.remove(id);
        log("crash " + id);
    }

    void partition(List<Set<String>> groups) {
        for (String id : ids) group.put(id, -1 - ids.indexOf(id)); // default: everyone isolated
        for (int g = 0; g < groups.size(); g++) for (String id : groups.get(g)) group.put(id, g);
        log("partition " + groups);
    }

    void heal() {
        for (String id : ids) group.put(id, 0);
        log("heal");
    }

    /** Proposes to the node with the given id if it is up; returns the accepted result or null. */
    ProposeResult.Accepted propose(String id, String payload) {
        RaftNode n = nodes.get(id);
        if (n == null) return null;
        ProposeResult r = n.propose(payload.getBytes(StandardCharsets.UTF_8));
        log("propose " + id + " '" + payload + "' -> " + r);
        proposals++;
        return r instanceof ProposeResult.Accepted a ? a : null;
    }

    /** Group commit: several commands in one durable append on node {@code id}. */
    void proposeBatch(String id, List<String> payloads) {
        RaftNode n = nodes.get(id);
        if (n == null) return;
        List<ProposeResult> r = n.proposeBatch(payloads.stream().map(p -> p.getBytes(StandardCharsets.UTF_8)).toList());
        log("proposeBatch " + id + " " + payloads + " -> " + r);
        proposals += payloads.size();
    }

    /** A ReadIndex read on node {@code id} (any role; followers answer NOT_LEADER). */
    void requestRead(String id) {
        RaftNode n = nodes.get(id);
        if (n == null) return;
        long mustSee = committed.keySet().stream().mapToLong(Long::longValue).max().orElse(0);
        for (RaftNode x : nodes.values()) mustSee = Math.max(mustSee, x.commitIndex());
        long rid = nextReadId++;
        RaftNode.ReadStatus st = n.requestReadBatch(List.of(rid));
        log("read " + rid + " on " + id + " (must see " + mustSee + ") -> " + st);
        if (st == RaftNode.ReadStatus.ACCEPTED) { reads.put(rid, new ReadReq(id, mustSee)); readsRequested++; }
        checkReads();
    }

    private void checkReads() {
        for (var e : nodes.entrySet()) {
            for (RaftNode.ReadResult r : e.getValue().drainReadResults()) {
                ReadReq q = reads.remove(r.id());
                if (q == null || !q.node().equals(e.getKey())) fail("read " + r.id() + " completed on the wrong node or twice");
                if (!r.confirmed()) { readsFailed++; continue; }
                if (r.readIndex() < q.mustSee()) fail("STALE READ " + r.id() + " on " + e.getKey() + ": readIndex " + r.readIndex() + " < committed " + q.mustSee());
                if (e.getValue().lastApplied() < r.readIndex()) fail("read " + r.id() + " confirmed before applying through " + r.readIndex());
                readsConfirmed++;
                log("read " + r.id() + " confirmed on " + e.getKey() + " at " + r.readIndex());
            }
        }
    }

    void step() {
        now++;
        for (String id : ids) { RaftNode n = nodes.get(id); if (n != null) n.tick(); }
        while (!network.isEmpty() && network.peek().deliverAt <= now) {
            Message m = network.poll().msg;
            RaftNode to = nodes.get(m.to());
            if (to == null || !group.get(m.from()).equals(group.get(m.to()))) continue; // crashed or partitioned
            countSnapshotChunk(m);
            to.handle(m);
        }
        for (RaftNode n : nodes.values()) maybeSnapshot(n);
        checkInvariants();
        checkReads();
    }

    /** Manual mode: tick one node until it becomes a candidate (or leader). */
    void timeoutNode(String id) {
        RaftNode n = nodes.get(id);
        RaftNode.Role before = n.role();
        long term = n.currentTerm();
        for (int i = 0; i <= config.electionTimeoutMaxTicks() && n.currentTerm() == term; i++) n.tick();
        log("timeout " + id + " " + before + "->" + n.role() + " term " + n.currentTerm());
        checkInvariants();
    }

    /** Manual mode: repeatedly deliver held messages matching the filter (FIFO) until none match. */
    void deliver(java.util.function.Predicate<Message> filter) {
        for (boolean progress = true; progress; ) {
            progress = false;
            for (int i = 0; i < held.size(); i++) {
                Message m = held.get(i);
                if (!filter.test(m)) continue;
                held.remove(i);
                RaftNode to = nodes.get(m.to());
                if (to != null) { log("deliver " + m.getClass().getSimpleName() + " " + m.from() + "->" + m.to()); countSnapshotChunk(m); to.handle(m); }
                checkInvariants();
                progress = true;
                break;
            }
        }
    }

    void dropHeld() { held.clear(); }

    private void countSnapshotChunk(Message m) {
        if (!(m instanceof Message.InstallSnapshot)) return;
        chunksDelivered.merge(m.to(), 1, Integer::sum);
    }

    void run(int steps) { for (int i = 0; i < steps; i++) step(); }

    /** Runs until predicate holds or the step budget is exhausted. */
    boolean runUntil(java.util.function.BooleanSupplier done, int maxSteps) {
        for (int i = 0; i < maxSteps; i++) {
            if (done.getAsBoolean()) return true;
            step();
        }
        return done.getAsBoolean();
    }

    RaftNode leader() {
        // Highest-term live leader (an isolated old leader may still report LEADER in a lower term).
        return nodes.values().stream().filter(n -> n.role() == RaftNode.Role.LEADER)
                .max((a, b) -> Long.compare(a.currentTerm(), b.currentTerm())).orElse(null);
    }

    List<String> up() { return ids.stream().filter(nodes::containsKey).toList(); }

    Map<Long, LogEntry> committed() { return committed; }

    private void send(Message m) {
        // Observe vote grants for the unique-vote invariant before the network can lose them.
        if (m instanceof RequestVoteResponse r && r.granted()) {
            String prev = voteOf.putIfAbsent(r.from() + "@" + r.term(), r.to());
            if (prev != null && !prev.equals(r.to()))
                fail(r.from() + " voted for both " + prev + " and " + r.to() + " in term " + r.term());
        }
        if (manual) { held.add(m); return; }
        if (rnd.nextDouble() < faults.drop) return;
        enqueue(m);
        if (rnd.nextDouble() < faults.duplicate) enqueue(m);
    }

    private void enqueue(Message m) {
        network.add(new InFlight(now + 1 + rnd.nextInt(faults.maxDelay), order++, m));
    }

    // ------------------------------------------------------------ invariants

    private void checkInvariants() {
        for (RaftNode n : nodes.values()) {
            String id = n.id();
            long term = n.currentTerm();
            // Terms are monotonic per node, across restarts (they live on the durable disk).
            if (term < lastTermSeen.getOrDefault(id, 0L)) fail(id + " term went backwards");
            lastTermSeen.put(id, term);
            // commitIndex monotonic within a runtime.
            if (n.commitIndex() < lastCommitSeen.get(id)) fail(id + " commitIndex regressed");
            lastCommitSeen.put(id, n.commitIndex());

            if (n.role() == RaftNode.Role.LEADER) {
                // Election safety: at most one leader per term, ever.
                String prev = leaderOfTerm.putIfAbsent(term, id);
                if (prev != null && !prev.equals(id)) fail("two leaders in term " + term + ": " + prev + ", " + id);
                // Record commit term for newly committed indices (only leaders commit by counting).
                for (long i = 1; i <= n.commitIndex(); i++) commitTerm.putIfAbsent(i, term);
            }
            // State machine safety: every applied entry equals the one committed at that index everywhere.
            MemoryRaftStorage disk = disks.get(id);
            List<LogEntry> app = applied.get(id);
            for (int i = 0; i < app.size(); i++) {
                LogEntry e = app.get(i);
                if (e.index() != i + 1) fail(id + " applied out of order");
                LogEntry known = committed.putIfAbsent(e.index(), e);
                if (known != null && !same(known, e)) fail("state machine safety: index " + e.index() + " differs on " + id);
            }
            if (app.size() != n.lastApplied()) fail(id + " lastApplied mismatch");
            if (disk.snapshotIndex() > n.lastApplied()) fail(id + " snapshot " + disk.snapshotIndex() + " ahead of lastApplied " + n.lastApplied());
            // Compacted entries are checked through the applied list, which a restore fills from the snapshot.
            for (long i = disk.snapshotIndex() + 1; i <= n.commitIndex(); i++) {
                LogEntry known = committed.putIfAbsent(i, disk.entry(i));
                if (known != null && !same(known, disk.entry(i))) fail("committed entry " + i + " differs on " + id);
            }
        }
        // Leader completeness: a leader of term T holds every entry committed in a term < T.
        for (RaftNode n : nodes.values()) {
            if (n.role() != RaftNode.Role.LEADER) continue;
            MemoryRaftStorage disk = disks.get(n.id());
            for (var c : commitTerm.entrySet()) {
                if (c.getValue() >= n.currentTerm()) continue;
                long idx = c.getKey();
                if (idx <= disk.snapshotIndex()) continue; // in the leader's snapshot; its applied list is checked above
                if (idx > disk.lastIndex() || !same(disk.entry(idx), committed.get(idx)))
                    fail("leader completeness: leader " + n.id() + " term " + n.currentTerm() + " lacks committed " + idx);
            }
        }
        if (now % 25 == 0) checkLogMatching();
    }

    /** Log matching: same index and term on two logs implies identical prefixes. */
    void checkLogMatching() {
        for (int a = 0; a < ids.size(); a++) {
            for (int b = a + 1; b < ids.size(); b++) {
                MemoryRaftStorage x = disks.get(ids.get(a)), y = disks.get(ids.get(b));
                long upto = Math.min(x.lastIndex(), y.lastIndex());
                long from = Math.max(x.snapshotIndex(), y.snapshotIndex()) + 1; // below: compacted (committed) on one side
                long highestMatch = 0;
                for (long i = upto; i >= from; i--) if (x.termAt(i) == y.termAt(i)) { highestMatch = i; break; }
                for (long i = from; i <= highestMatch; i++)
                    if (!same(x.entry(i), y.entry(i))) fail("log matching violated at " + i + " between " + ids.get(a) + "," + ids.get(b));
            }
        }
    }

    private static boolean same(LogEntry a, LogEntry b) {
        return a.index() == b.index() && a.term() == b.term() && Arrays.equals(a.payload(), b.payload());
    }

    private void log(String event) {
        trace.addLast("t=" + now + " " + event);
        if (trace.size() > 200) trace.removeFirst();
    }

    void fail(String why) {
        StringBuilder st = new StringBuilder();
        for (String id : ids) st.append("\n  ").append(nodes.containsKey(id) ? nodes.get(id).status() : id + " DOWN");
        throw new AssertionError("seed=" + seed + " t=" + now + " proposals=" + proposals + ": " + why
                + "\nnode status:" + st + "\nrecent events:\n  " + String.join("\n  ", trace));
    }

    /** Liveness check: a fresh proposal commits and is applied on every live node. */
    boolean commitsEverywhere(String payload, int maxSteps) {
        return commitsOn(null, payload, maxSteps);
    }

    /** Liveness check on a subset (null = all live nodes): propose via the current leader until applied. */
    boolean commitsOn(java.util.Collection<String> on, String payload, int maxSteps) {
        ProposeResult.Accepted[] acc = new ProposeResult.Accepted[1];
        String[] by = new String[1];
        return runUntil(() -> {
            if (acc[0] == null || stale(acc[0], by[0])) {
                RaftNode l = leader();
                if (l != null) { acc[0] = propose(l.id(), payload); by[0] = l.id(); }
            }
            java.util.Collection<String> check = on == null ? up() : on;
            return acc[0] != null && check.stream().allMatch(id -> containsApplied(id, acc[0], payload));
        }, maxSteps);
    }

    /** The proposal can no longer commit if another entry won its index, or its leader lost that term uncommitted. */
    private boolean stale(ProposeResult.Accepted a, String leaderId) {
        LogEntry c = committed.get(a.index());
        if (c != null) return c.term() != a.term();
        RaftNode l = nodes.get(leaderId);
        return l == null || l.role() != RaftNode.Role.LEADER || l.currentTerm() != a.term();
    }

    private boolean containsApplied(String id, ProposeResult.Accepted a, String payload) {
        List<LogEntry> app = applied.get(id);
        return app.size() >= a.index() && app.get((int) a.index() - 1).term() == a.term()
                && new String(app.get((int) a.index() - 1).payload(), StandardCharsets.UTF_8).equals(payload);
    }

    Set<String> randomSubset(int size) {
        List<String> shuffled = new ArrayList<>(ids);
        java.util.Collections.shuffle(shuffled, rnd);
        return new HashSet<>(shuffled.subList(0, size));
    }
}
