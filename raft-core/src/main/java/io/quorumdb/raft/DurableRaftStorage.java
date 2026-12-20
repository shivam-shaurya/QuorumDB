package io.quorumdb.raft;

import io.quorumdb.storage.AtomicFiles;
import io.quorumdb.storage.CorruptLogException;
import io.quorumdb.storage.DirectoryLock;
import io.quorumdb.storage.DurableLog;
import io.quorumdb.storage.HardStateFile;
import io.quorumdb.storage.HardStateFile.HardState;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * On-disk RaftStorage: {@code LOCK}, {@code IDENTITY} (mode=raft + node id), {@code HARDSTATE}
 * (term+vote, atomic publish), {@code SNAPSHOT} (atomic publish) and {@code raft.log} (DurableLog
 * holding only entries after the snapshot). Log entries are never replayed into a state machine on
 * open: they are applied only after a leader re-establishes commitIndex (ADR 0008). The snapshot is
 * committed state, so the node restores it on start (ADR 0013).
 *
 * <p>Snapshot save order: (1) publish SNAPSHOT, (2) rewrite raft.log without the covered prefix. A
 * crash between (1) and (2) leaves an uncompacted log under a newer snapshot; open() finishes (2).
 */
public final class DurableRaftStorage implements RaftStorage, AutoCloseable {
    static final String IDENTITY_FILE = "IDENTITY", HARDSTATE_FILE = "HARDSTATE", LOG_FILE = "raft.log", SNAPSHOT_FILE = "SNAPSHOT";

    private final Path dir;
    private final DirectoryLock lock;
    private final DurableLog log;
    private HardState hard;
    private Optional<Snapshot> snapshot; // cached: the leader streams it to lagging followers
    // Telemetry counters (owner thread only).
    private long hardStateWrites, truncations, truncatedEntries, snapshotSaves, lastSnapshotSaveNanos, openNanos;

    private DurableRaftStorage(Path dir, DirectoryLock lock, DurableLog log, HardState hard, Optional<Snapshot> snapshot) {
        this.dir = dir;
        this.lock = lock;
        this.log = log;
        this.hard = hard;
        this.snapshot = snapshot;
    }

    public static DurableRaftStorage open(Path dir, String nodeId) throws IOException {
        long t0 = System.nanoTime();
        DurableRaftStorage s = openInternal(dir, nodeId);
        s.openNanos = System.nanoTime() - t0;
        return s;
    }

    private static DurableRaftStorage openInternal(Path dir, String nodeId) throws IOException {
        Files.createDirectories(dir);
        DirectoryLock lock = DirectoryLock.acquire(dir);
        try {
            byte[] identity = ("quorumdb\nformat=1\nmode=raft\nnode=" + nodeId + "\n").getBytes(StandardCharsets.UTF_8);
            Path idFile = dir.resolve(IDENTITY_FILE);
            boolean fresh = !Files.exists(idFile);
            if (fresh) {
                if (Files.exists(dir.resolve(LOG_FILE)) || Files.exists(dir.resolve(HARDSTATE_FILE)) || Files.exists(dir.resolve(SNAPSHOT_FILE)))
                    throw new CorruptLogException(dir + " has Raft data but no IDENTITY");
                AtomicFiles.write(idFile, identity);
            } else if (!Arrays.equals(Files.readAllBytes(idFile), identity)) {
                throw new IOException(dir + " belongs to a different node or mode (IDENTITY mismatch)");
            }
            Optional<HardState> hs = HardStateFile.read(dir.resolve(HARDSTATE_FILE));
            Optional<Snapshot> snap = SnapshotFile.read(dir.resolve(SNAPSHOT_FILE));
            long snapIndex = snap.map(Snapshot::lastIndex).orElse(0L), snapTerm = snap.map(Snapshot::lastTerm).orElse(0L);
            DurableLog log = DurableLog.open(dir.resolve(LOG_FILE), snapIndex, e -> {});
            try {
                if (hs.isEmpty() && (log.lastIndex() > 0 || snap.isPresent()))
                    // Without the persisted term/vote we could vote twice in a term. Refuse.
                    throw new CorruptLogException(dir + " has log entries or a snapshot but no HARDSTATE");
                if (log.baseIndex() > snapIndex)
                    throw new CorruptLogException("log starts at " + (log.baseIndex() + 1) + " but snapshot covers only up to " + snapIndex);
                if (log.baseIndex() < snapIndex) {
                    // Crash between snapshot publish and log compaction: finish the compaction.
                    boolean keepSuffix = log.lastIndex() >= snapIndex && log.termAt(snapIndex) == snapTerm;
                    if (!keepSuffix && log.lastIndex() > log.baseIndex()) log.truncateSuffix(log.baseIndex() + 1);
                    log.compactTo(snapIndex);
                }
                long lastTerm = log.lastIndex() > snapIndex ? log.lastTerm() : snapTerm;
                if (log.lastIndex() > snapIndex && log.termAt(snapIndex + 1) < snapTerm)
                    throw new CorruptLogException("first log term " + log.termAt(snapIndex + 1) + " < snapshot term " + snapTerm);
                if (hs.isPresent() && hs.get().term() < lastTerm)
                    throw new CorruptLogException("HARDSTATE term " + hs.get().term() + " < last log term " + lastTerm);
            } catch (IOException | RuntimeException e) {
                log.close();
                throw e;
            }
            return new DurableRaftStorage(dir, lock, log, hs.orElse(new HardState(0, Optional.empty())), snap);
        } catch (IOException | RuntimeException e) {
            lock.close();
            throw e;
        }
    }

    @Override public long currentTerm() { return hard.term(); }
    @Override public Optional<String> votedFor() { return hard.votedFor(); }
    @Override public void saveHardState(long term, Optional<String> votedFor) throws IOException {
        if (term < hard.term()) throw new IllegalStateException("term must never decrease");
        HardState next = new HardState(term, votedFor);
        HardStateFile.write(dir.resolve(HARDSTATE_FILE), next);
        hard = next; // update the cache only after the write is durable
        hardStateWrites++;
    }

    @Override public long lastIndex() { return log.lastIndex(); } // log base == snapshotIndex()
    @Override public long termAt(long index) { return index == snapshotIndex() ? snapshotTerm() : log.termAt(index); }
    @Override public LogEntry entry(long index) throws IOException { return log.read(index); }
    @Override public void append(List<LogEntry> entries) throws IOException {
        // The log cannot see the snapshot term when it is empty after compaction; check it here.
        if (!entries.isEmpty() && entries.get(0).term() < termAt(lastIndex()))
            throw new IllegalArgumentException("term decreased at index " + entries.get(0).index());
        log.append(entries);
    }
    @Override public void truncateSuffix(long fromIndex) throws IOException {
        long removed = Math.max(0, log.lastIndex() - fromIndex + 1);
        log.truncateSuffix(fromIndex);
        if (removed > 0) {
            truncations++;
            truncatedEntries += removed;
        }
    }

    @Override public long snapshotIndex() { return snapshot.map(Snapshot::lastIndex).orElse(0L); }
    @Override public long snapshotTerm() { return snapshot.map(Snapshot::lastTerm).orElse(0L); }
    @Override public Optional<Snapshot> snapshot() { return snapshot; }

    @Override public void saveSnapshot(Snapshot s) throws IOException {
        if (s.lastIndex() <= snapshotIndex()) throw new IllegalArgumentException("snapshot " + s.lastIndex() + " not after " + snapshotIndex());
        long t0 = System.nanoTime();
        boolean keepSuffix = s.lastIndex() <= lastIndex() && termAt(s.lastIndex()) == s.lastTerm();
        SnapshotFile.write(dir.resolve(SNAPSHOT_FILE), s); // (1) durable before any log entry is discarded
        snapshot = Optional.of(s);
        if (!keepSuffix && log.lastIndex() > log.baseIndex()) log.truncateSuffix(log.baseIndex() + 1);
        log.compactTo(s.lastIndex());                      // (2)
        snapshotSaves++;
        lastSnapshotSaveNanos = System.nanoTime() - t0;
    }

    /** Telemetry snapshot of the counters above plus the log's own; call from the owner thread. */
    public record Stats(DurableLog.Stats log, DurableLog.Recovery recovery, long hardStateWrites, long truncations,
                        long truncatedEntries, long snapshotSaves, long lastSnapshotSaveNanos, long openNanos) {}

    public Stats stats() {
        return new Stats(log.stats(), log.recovery(), hardStateWrites, truncations, truncatedEntries, snapshotSaves,
                lastSnapshotSaveNanos, openNanos);
    }

    public long logBytes() { return log.sizeBytes(); }

    @Override public void close() throws IOException {
        try { log.close(); } finally { lock.close(); }
    }
}
