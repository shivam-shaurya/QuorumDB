package io.quorumdb.raft;

import io.quorumdb.raft.Message.AppendEntries;
import io.quorumdb.raft.Message.AppendEntriesResponse;
import io.quorumdb.raft.Message.InstallSnapshot;
import io.quorumdb.raft.Message.InstallSnapshotResponse;
import io.quorumdb.raft.Message.RequestVote;
import io.quorumdb.raft.Message.RequestVoteResponse;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.zip.CRC32C;

/**
 * One Raft server (extended paper, Figure 2). Deterministic and single-threaded: the owner calls
 * {@link #tick()}, {@link #handle(Message)} and {@link #propose(byte[])} from one thread (the node event
 * loop in production; the simulator in tests). Not thread-safe by design: all consensus state has one owner.
 *
 * <p>Durability barrier: every storage call is durable on return and happens before any message that
 * depends on it is handed to the Transport (vote grant after vote persisted; AppendEntries success after
 * entries persisted; RequestVote after term+self-vote persisted).
 *
 * <p>Storage failure: an IOException poisons the node (fail closed); every later call throws.
 *
 * <p>Snapshots (ADR 0013): the owner calls {@link #takeSnapshot} with the state-machine image at
 * {@link #lastApplied()}; the log prefix it covers is discarded. A follower whose next needed entry is
 * compacted receives the snapshot via chunked InstallSnapshot. Invariant: snapshotIndex <= lastApplied
 * <= commitIndex, so only committed state is ever in a snapshot.
 */
public final class RaftNode {
    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    private final String id;
    private final List<String> peers;
    private final RaftConfig config;
    private final RaftStorage storage;
    private final Transport transport;
    private final Applier applier;
    private final Random random;
    private final byte[] noopPayload;

    // Volatile state (Figure 2). commitIndex/lastApplied restart at the snapshot index, else 0 (ADR 0008, 0013).
    private Role role = Role.FOLLOWER;
    private Optional<String> leaderId = Optional.empty();
    private long commitIndex;
    private long lastApplied;
    private int electionElapsed;
    private int randomizedElectionTimeout;
    private int heartbeatElapsed;
    private final Set<String> votes = new HashSet<>();

    // Leader-only state, reinitialized on election.
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<String, Long> lastSentSeq = new HashMap<>();
    private final Set<String> inflight = new HashSet<>();
    // ReadIndex (ADR 0016): reads waiting for a post-request heartbeat majority and the apply barrier.
    private final List<PendingRead> pendingReads = new ArrayList<>();
    private final List<ReadResult> readResults = new ArrayList<>();
    private long leaderNoopIndex = Long.MAX_VALUE; // first entry of our current leadership term
    private final Map<String, Long> snapshotSending = new HashMap<>(); // peer -> snapshot index being streamed
    private final Map<String, Long> snapshotOffset = new HashMap<>();  // peer -> next byte offset to send
    private long checksumIndex = -1, checksumValue; // CRC32C of our snapshot at checksumIndex, computed once

    /** Follower: chunks received so far for one snapshot from one leader term. Volatile: a crash restarts the transfer. */
    private record PendingSnapshot(long leaderTerm, String from, long index, long term, ByteArrayOutputStream data) {}
    private PendingSnapshot pending;

    private boolean failed;

    /**
     * @param noopPayload payload of the entry a new leader appends in its term (the applier must accept it)
     * @param random seeds election-timeout randomization; injected for deterministic tests
     */
    public RaftNode(String id, List<String> peers, RaftConfig config, RaftStorage storage, Transport transport,
                    Applier applier, Random random, byte[] noopPayload) {
        if (peers.contains(id) || new HashSet<>(peers).size() != peers.size())
            throw new IllegalArgumentException("peers must be distinct and exclude self");
        this.id = id;
        this.peers = List.copyOf(peers);
        this.config = config;
        this.storage = storage;
        this.transport = transport;
        this.applier = applier;
        this.random = random;
        this.noopPayload = noopPayload.clone();
        for (String p : this.peers) lastSentSeq.put(p, 0L);
        resetElectionTimer();
        guard(() -> storage.snapshot().ifPresent(snap -> {
            // A snapshot holds only committed state: restore it and resume from there.
            applier.restore(snap);
            commitIndex = lastApplied = snap.lastIndex();
        }));
    }

    // ---------------------------------------------------------------- public entry points

    /** Advances logical time by one tick. */
    public void tick() {
        guard(() -> {
            if (role == Role.LEADER) {
                if (++heartbeatElapsed >= config.heartbeatTicks()) {
                    heartbeatElapsed = 0;
                    for (String p : peers) sendAppend(p); // heartbeat doubles as retry of lost messages
                }
            } else if (++electionElapsed >= randomizedElectionTimeout) {
                startElection();
            }
        });
    }

    public void handle(Message m) {
        if (!m.to().equals(id)) throw new IllegalArgumentException("message for " + m.to() + " delivered to " + id);
        if (!peers.contains(m.from())) return; // fixed membership: ignore unknown senders
        guard(() -> {
            if (m.term() > currentTerm()) stepDown(m.term());
            switch (m) {
                case RequestVote rv -> handleRequestVote(rv);
                case RequestVoteResponse r -> handleVoteResponse(r);
                case AppendEntries ae -> handleAppendEntries(ae);
                case AppendEntriesResponse r -> handleAppendResponse(r);
                case InstallSnapshot is -> handleInstallSnapshot(is);
                case InstallSnapshotResponse r -> handleSnapshotResponse(r);
            }
        });
    }

    /** Appends a client command on the leader. Accepted means durably appended locally, not committed. */
    public ProposeResult propose(byte[] payload) { return proposeBatch(List.of(payload)).get(0); }

    /**
     * Group commit: appends all payloads as consecutive entries with ONE durable storage append (one fsync),
     * then replicates them together. Results are all Accepted (consecutive indices, same term) or all
     * NotLeader. Same guarantee as {@link #propose}: durably appended locally, not committed.
     */
    public List<ProposeResult> proposeBatch(List<byte[]> payloads) {
        if (payloads.isEmpty()) return List.of();
        List<ProposeResult> out = new ArrayList<>(payloads.size());
        guard(() -> {
            if (role != Role.LEADER) {
                for (int i = 0; i < payloads.size(); i++) out.add(new ProposeResult.NotLeader(leaderId, currentTerm()));
                return;
            }
            long first = storage.lastIndex() + 1, term = currentTerm();
            List<LogEntry> entries = new ArrayList<>(payloads.size());
            for (int i = 0; i < payloads.size(); i++) entries.add(new LogEntry(first + i, term, payloads.get(i)));
            storage.append(entries);
            advanceLeaderCommit(); // single-node cluster commits immediately
            for (String p : peers) if (!inflight.contains(p)) sendAppend(p);
            for (LogEntry e : entries) out.add(new ProposeResult.Accepted(e.index(), e.term()));
        });
        return out;
    }

    /** ACCEPTED: pending until confirmed or failed (see drainReadResults). NOT_READY: no current-term commit yet. */
    public enum ReadStatus { ACCEPTED, NOT_LEADER, NOT_READY }

    /**
     * Outcome of a ReadIndex read. confirmed = a majority acknowledged this leader after the read was requested
     * and lastApplied >= readIndex, so the local state machine now reflects every entry committed before the
     * request: serving it is linearizable. Not confirmed = leadership lost; the read had no effect.
     */
    public record ReadResult(long id, boolean confirmed, long readIndex) {}

    private static final class PendingRead {
        final long id, readIndex;
        final Map<String, Long> requiredSeq = new HashMap<>();
        final Set<String> acked = new HashSet<>();
        PendingRead(long id, long readIndex) { this.id = id; this.readIndex = readIndex; }
    }

    /**
     * ReadIndex (Raft dissertation §6.4), no clocks or leases: records readIndex = commitIndex and sends ONE
     * heartbeat round to every peer for the whole batch. Each read needs, from a majority (self included), a
     * same-term response to a message sent after the read was requested.
     */
    public ReadStatus requestReadBatch(List<Long> ids) {
        ReadStatus[] out = new ReadStatus[1];
        guard(() -> {
            if (role != Role.LEADER) { out[0] = ReadStatus.NOT_LEADER; return; }
            // Until our term's no-op commits, commitIndex may lag entries committed by earlier leaders.
            if (commitIndex < leaderNoopIndex) { out[0] = ReadStatus.NOT_READY; return; }
            out[0] = ReadStatus.ACCEPTED;
            if (ids.isEmpty()) return;
            List<PendingRead> batch = new ArrayList<>();
            for (long rid : ids) {
                PendingRead r = new PendingRead(rid, commitIndex);
                for (String p : peers) r.requiredSeq.put(p, lastSentSeq.get(p) + 1);
                batch.add(r);
            }
            pendingReads.addAll(batch);
            for (String p : peers) sendAppend(p); // the confirming round (carries entries too, if any are due)
            completeReads();
        });
        return out[0];
    }

    /** Confirmed and failed reads since the last call, in completion order. */
    public List<ReadResult> drainReadResults() {
        if (readResults.isEmpty()) return List.of();
        List<ReadResult> out = List.copyOf(readResults);
        readResults.clear();
        return out;
    }

    /**
     * Saves {@code stateMachineImage} as the snapshot at {@link #lastApplied()} and compacts the log.
     * The caller guarantees the image reflects exactly entries 1..lastApplied(). Durable on return.
     *
     * @return false if lastApplied is not past the current snapshot (nothing to do)
     */
    public boolean takeSnapshot(byte[] stateMachineImage) {
        boolean[] taken = new boolean[1];
        guard(() -> {
            if (lastApplied <= storage.snapshotIndex()) return;
            storage.saveSnapshot(new Snapshot(lastApplied, storage.termAt(lastApplied), stateMachineImage));
            taken[0] = true;
        });
        return taken[0];
    }

    public RaftStatus status() {
        return new RaftStatus(id, role, currentTerm(), storage.votedFor(), leaderId, storage.lastIndex(),
                storage.termAt(storage.lastIndex()), commitIndex, lastApplied, storage.snapshotIndex());
    }

    public long snapshotIndex() { return storage.snapshotIndex(); }

    /** Leader's replication progress per peer (telemetry); empty unless LEADER. */
    public record Progress(long matchIndex, long nextIndex) {}

    public Map<String, Progress> progress() {
        Map<String, Progress> out = new java.util.LinkedHashMap<>();
        if (role == Role.LEADER) for (String p : peers) out.put(p, new Progress(matchIndex.get(p), nextIndex.get(p)));
        return out;
    }

    public String id() { return id; }
    public Role role() { return role; }
    public long currentTerm() { return storage.currentTerm(); }
    public long commitIndex() { return commitIndex; }
    public long lastApplied() { return lastApplied; }
    public boolean isFailed() { return failed; }

    // ---------------------------------------------------------------- elections

    private void startElection() throws IOException {
        long term = currentTerm() + 1;
        storage.saveHardState(term, Optional.of(id)); // term + self-vote durable before any RequestVote
        role = Role.CANDIDATE;
        leaderId = Optional.empty();
        votes.clear();
        votes.add(id);
        resetElectionTimer();
        if (votes.size() >= quorum()) {
            becomeLeader();
            return;
        }
        long lastIndex = storage.lastIndex();
        for (String p : peers) transport.send(new RequestVote(id, p, term, lastIndex, storage.termAt(lastIndex)));
    }

    private void handleRequestVote(RequestVote rv) throws IOException {
        Optional<String> voted = storage.votedFor();
        boolean grant = rv.term() == currentTerm()
                && (voted.isEmpty() || voted.get().equals(rv.from()))
                && candidateLogUpToDate(rv.lastLogTerm(), rv.lastLogIndex());
        if (grant) {
            if (voted.isEmpty()) storage.saveHardState(currentTerm(), Optional.of(rv.from())); // vote durable before reply
            resetElectionTimer();
        }
        transport.send(new RequestVoteResponse(id, rv.from(), currentTerm(), grant));
    }

    /** §5.4.1: compare last term first, then last index. */
    private boolean candidateLogUpToDate(long lastTerm, long lastIndex) {
        long myLast = storage.lastIndex(), myLastTerm = storage.termAt(myLast);
        return lastTerm > myLastTerm || (lastTerm == myLastTerm && lastIndex >= myLast);
    }

    private void handleVoteResponse(RequestVoteResponse r) throws IOException {
        // Responses from earlier elections carry an older term and are ignored.
        if (role != Role.CANDIDATE || r.term() != currentTerm() || !r.granted()) return;
        votes.add(r.from()); // a set: duplicated responses count once
        if (votes.size() >= quorum()) becomeLeader();
    }

    private void becomeLeader() throws IOException {
        role = Role.LEADER;
        leaderId = Optional.of(id);
        heartbeatElapsed = 0;
        inflight.clear();
        snapshotSending.clear();
        for (String p : peers) {
            nextIndex.put(p, storage.lastIndex() + 1);
            matchIndex.put(p, 0L);
        }
        // §5.4.2/§8: a current-term entry lets prior-term entries commit once it reaches a majority.
        leaderNoopIndex = storage.lastIndex() + 1;
        storage.append(List.of(new LogEntry(leaderNoopIndex, currentTerm(), noopPayload)));
        advanceLeaderCommit();
        for (String p : peers) sendAppend(p);
    }

    /** Adopts a higher term: persist (term, no vote) first, then become follower. */
    private void stepDown(long term) throws IOException {
        storage.saveHardState(term, Optional.empty());
        if (role == Role.LEADER) failPendingReads();
        if (role != Role.FOLLOWER) resetElectionTimer();
        role = Role.FOLLOWER;
        leaderId = Optional.empty();
    }

    // ---------------------------------------------------------------- replication (follower side)

    private void handleAppendEntries(AppendEntries ae) throws IOException {
        if (ae.term() < currentTerm()) {
            reply(ae, false, 0); // stale leader: reject, and do NOT reset our election timer
            return;
        }
        if (role == Role.LEADER) throw new IllegalStateException("election safety violated: two leaders in term " + ae.term());
        role = Role.FOLLOWER; // a candidate yields to the leader of its own term
        leaderId = Optional.of(ae.from());
        resetElectionTimer();

        long snapIndex = storage.snapshotIndex();
        // A prefix at or below our snapshot is committed here, so by Leader Completeness the leader of this
        // (equal or later) term holds the same entries: it matches without a term check.
        if (ae.prevLogIndex() > storage.lastIndex()
                || (ae.prevLogIndex() >= snapIndex && storage.termAt(ae.prevLogIndex()) != ae.prevLogTerm())) {
            reply(ae, false, 0);
            return;
        }
        // Skip entries we already hold with the same term; truncate only at the first real conflict.
        // An empty or older (reordered) AppendEntries therefore never removes a matching suffix.
        List<LogEntry> entries = ae.entries();
        for (int i = 0; i < entries.size(); i++) {
            LogEntry e = entries.get(i);
            if (e.index() <= snapIndex) continue; // compacted and committed: identical by the argument above
            if (e.index() <= storage.lastIndex()) {
                if (storage.termAt(e.index()) == e.term()) continue;
                if (e.index() <= commitIndex)
                    throw new IllegalStateException("leader tried to overwrite committed entry " + e.index());
                storage.truncateSuffix(e.index());
            }
            storage.append(entries.subList(i, entries.size()));
            break;
        }
        long lastNew = Math.max(ae.prevLogIndex() + entries.size(), snapIndex); // last index proved to match
        if (ae.leaderCommit() > commitIndex) commitIndex = Math.max(commitIndex, Math.min(ae.leaderCommit(), lastNew));
        applyCommitted();
        reply(ae, true, lastNew);
    }

    private void reply(AppendEntries ae, boolean success, long match) {
        transport.send(new AppendEntriesResponse(id, ae.from(), currentTerm(), success, match, storage.lastIndex(), ae.seq()));
    }

    private void handleInstallSnapshot(InstallSnapshot is) throws IOException {
        if (is.term() < currentTerm()) {
            replySnapshot(is, 0, false); // stale leader; our higher term in the reply makes it step down
            return;
        }
        if (role == Role.LEADER) throw new IllegalStateException("election safety violated: two leaders in term " + is.term());
        role = Role.FOLLOWER;
        leaderId = Optional.of(is.from());
        resetElectionTimer();

        if (is.lastIncludedIndex() <= commitIndex) {
            // We already hold this committed prefix (duplicate, reordered or redundant snapshot).
            pending = null;
            replySnapshot(is, 0, true);
            return;
        }
        if (is.offset() == 0)
            pending = new PendingSnapshot(is.term(), is.from(), is.lastIncludedIndex(), is.lastIncludedTerm(), new ByteArrayOutputStream());
        PendingSnapshot ps = pending;
        boolean same = ps != null && ps.leaderTerm == is.term() && ps.from.equals(is.from())
                && ps.index == is.lastIncludedIndex() && ps.term == is.lastIncludedTerm();
        if (!same || is.offset() != ps.data.size()) {
            replySnapshot(is, same ? ps.data.size() : 0, false); // tells the leader where to resume
            return;
        }
        if ((long) ps.data.size() + is.data().length > SnapshotFile.MAX_DATA_BYTES) {
            pending = null; // refuse rather than crash on an oversized transfer
            replySnapshot(is, 0, false);
            return;
        }
        ps.data.write(is.data());
        if (!is.done()) {
            replySnapshot(is, ps.data.size(), false);
            return;
        }
        pending = null;
        Snapshot snap = new Snapshot(is.lastIncludedIndex(), is.lastIncludedTerm(), ps.data.toByteArray());
        if (crc32c(snap.data()) != is.checksum()) {
            replySnapshot(is, 0, false); // corrupted or misassembled transfer: start over, install nothing
            return;
        }
        applier.restore(snap);      // decode first: undecodable data throws before anything is persisted
        storage.saveSnapshot(snap); // durable (and log compacted) before we acknowledge
        commitIndex = lastApplied = snap.lastIndex();
        replySnapshot(is, snap.data().length, true);
    }

    private void replySnapshot(InstallSnapshot is, long nextOffset, boolean installed) {
        transport.send(new InstallSnapshotResponse(id, is.from(), currentTerm(), is.lastIncludedIndex(), nextOffset, installed, is.seq()));
    }

    // ---------------------------------------------------------------- replication (leader side)

    private void handleAppendResponse(AppendEntriesResponse r) throws IOException {
        if (role != Role.LEADER || r.term() != currentTerm()) return; // stale term: ignore
        String p = r.from();
        ackReads(p, r.seq()); // success or not: a same-term reply means p had not moved to a newer term
        boolean current = r.seq() == lastSentSeq.get(p);
        if (r.success()) {
            // Success facts are monotonic within a term, so even a late response is safe to absorb.
            long match = Math.max(matchIndex.get(p), r.matchIndex());
            matchIndex.put(p, match);
            nextIndex.put(p, Math.max(nextIndex.get(p), match + 1));
            advanceLeaderCommit();
        } else if (current) {
            long next = Math.min(nextIndex.get(p) - 1, r.lastLogIndex() + 1);
            nextIndex.put(p, Math.max(matchIndex.get(p) + 1, Math.max(1, next)));
        }
        if (!current) return; // only the response to our latest request drives the next send
        inflight.remove(p);
        if (nextIndex.get(p) <= storage.lastIndex()) sendAppend(p);
    }

    private void handleSnapshotResponse(InstallSnapshotResponse r) throws IOException {
        if (role != Role.LEADER || r.term() != currentTerm()) return;
        String p = r.from();
        ackReads(p, r.seq());
        boolean current = r.seq() == lastSentSeq.get(p);
        if (r.installed()) {
            // The follower's state covers lastIncludedIndex: committed entries, identical to ours.
            long match = Math.max(matchIndex.get(p), r.lastIncludedIndex());
            matchIndex.put(p, match);
            nextIndex.put(p, Math.max(nextIndex.get(p), match + 1));
            advanceLeaderCommit();
        } else if (current && Long.valueOf(r.lastIncludedIndex()).equals(snapshotSending.get(p))) {
            snapshotOffset.put(p, r.nextOffset());
        }
        if (!current) return;
        inflight.remove(p);
        if (nextIndex.get(p) <= storage.lastIndex()) sendAppend(p);
    }

    /** Next chunk of our current snapshot; a newer snapshot restarts the transfer from offset 0. */
    private void sendSnapshotChunk(String p) throws IOException {
        Snapshot snap = storage.snapshot().orElseThrow();
        byte[] data = snap.data();
        if (!Long.valueOf(snap.lastIndex()).equals(snapshotSending.get(p))) {
            snapshotSending.put(p, snap.lastIndex());
            snapshotOffset.put(p, 0L);
        }
        long off = snapshotOffset.get(p);
        if (off > data.length) off = 0; // nonsense offset from the follower: start over
        int len = (int) Math.min(config.maxBytesPerAppend(), data.length - off);
        byte[] chunk = Arrays.copyOfRange(data, (int) off, (int) off + len);
        long seq = lastSentSeq.get(p) + 1;
        lastSentSeq.put(p, seq);
        inflight.add(p);
        if (checksumIndex != snap.lastIndex()) {
            checksumValue = crc32c(data);
            checksumIndex = snap.lastIndex();
        }
        transport.send(new InstallSnapshot(id, p, currentTerm(), snap.lastIndex(), snap.lastTerm(), off, chunk,
                off + len == data.length, checksumValue, seq));
    }

    private static long crc32c(byte[] data) {
        CRC32C c = new CRC32C();
        c.update(data);
        return c.getValue();
    }

    private void sendAppend(String p) throws IOException {
        if (nextIndex.get(p) <= storage.snapshotIndex()) {
            sendSnapshotChunk(p); // the entries this follower needs were compacted away
            return;
        }
        long next = nextIndex.get(p), prev = next - 1, last = storage.lastIndex();
        List<LogEntry> batch = new ArrayList<>();
        long bytes = 0;
        for (long i = next; i <= last && batch.size() < config.maxEntriesPerAppend(); i++) {
            LogEntry e = storage.entry(i);
            bytes += e.payload().length;
            if (!batch.isEmpty() && bytes > config.maxBytesPerAppend()) break;
            batch.add(e);
        }
        long seq = lastSentSeq.get(p) + 1;
        lastSentSeq.put(p, seq);
        inflight.add(p);
        transport.send(new AppendEntries(id, p, currentTerm(), prev, storage.termAt(prev), batch, commitIndex, seq));
    }

    /**
     * Figure 2 leader rule: commit N only if a majority has matchIndex >= N AND log[N].term == currentTerm.
     * Prior-term entries are never committed by counting replicas (Figure 8); they commit implicitly
     * when a later current-term entry does.
     */
    private void advanceLeaderCommit() throws IOException {
        for (long n = storage.lastIndex(); n > commitIndex; n--) {
            long t = storage.termAt(n);
            if (t < currentTerm()) break; // terms are non-decreasing: nothing lower is current-term
            int replicas = 1; // the leader's own durable copy
            for (String p : peers) if (matchIndex.get(p) >= n) replicas++;
            if (replicas >= quorum()) {
                commitIndex = n;
                applyCommitted();
                return;
            }
        }
    }

    private void applyCommitted() throws IOException {
        while (lastApplied < commitIndex) {
            LogEntry e = storage.entry(lastApplied + 1);
            lastApplied++;
            applier.apply(e);
        }
        if (role == Role.LEADER) completeReads();
    }

    private void ackReads(String p, long seq) {
        if (pendingReads.isEmpty()) return;
        for (PendingRead r : pendingReads) if (seq >= r.requiredSeq.get(p)) r.acked.add(p);
        completeReads();
    }

    /** Confirmed = majority acknowledged after the request (self counts) AND applied through readIndex. */
    private void completeReads() {
        for (Iterator<PendingRead> it = pendingReads.iterator(); it.hasNext(); ) {
            PendingRead r = it.next();
            if (r.acked.size() + 1 >= quorum() && lastApplied >= r.readIndex) {
                it.remove();
                readResults.add(new ReadResult(r.id, true, r.readIndex));
            }
        }
    }

    private void failPendingReads() {
        for (PendingRead r : pendingReads) readResults.add(new ReadResult(r.id, false, r.readIndex));
        pendingReads.clear();
    }

    // ---------------------------------------------------------------- helpers

    private int quorum() { return (peers.size() + 1) / 2 + 1; }

    private void resetElectionTimer() {
        electionElapsed = 0;
        randomizedElectionTimeout = config.electionTimeoutMinTicks()
                + random.nextInt(config.electionTimeoutMaxTicks() - config.electionTimeoutMinTicks());
    }

    private interface IoAction { void run() throws IOException; }

    private void guard(IoAction action) {
        if (failed) throw new IllegalStateException("node " + id + " failed after a storage error");
        try {
            action.run();
        } catch (IOException e) {
            failed = true;
            throw new UncheckedIOException(e);
        }
    }
}
