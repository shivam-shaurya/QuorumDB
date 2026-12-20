package io.quorumdb.raft;

import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Durable Raft state. Every mutating method must be durable when it returns: the node sends votes,
 * acknowledgements and replication messages only after these calls return.
 *
 * <p>Compaction (M4): entries up to {@link #snapshotIndex()} live only in the snapshot. The log holds
 * {@code snapshotIndex()+1 .. lastIndex()}; {@code termAt(snapshotIndex())} is the snapshot's term and
 * smaller indices throw.
 */
public interface RaftStorage {
    long currentTerm();
    Optional<String> votedFor();
    /** Persists term and vote together, atomically. */
    void saveHardState(long term, Optional<String> votedFor) throws IOException;

    /** Last log index, or snapshotIndex() if the log after the snapshot is empty. */
    long lastIndex();
    /** 0 for index 0; the snapshot term for snapshotIndex(); throws for compacted indices below it. */
    long termAt(long index);
    LogEntry entry(long index) throws IOException;
    void append(List<LogEntry> entries) throws IOException;
    /** Removes entries with index >= fromIndex. fromIndex must be > snapshotIndex(). */
    void truncateSuffix(long fromIndex) throws IOException;

    /** 0 if there is no snapshot. */
    long snapshotIndex();
    /** 0 if there is no snapshot. */
    long snapshotTerm();
    Optional<Snapshot> snapshot() throws IOException;
    /**
     * Durably stores {@code s} (lastIndex > snapshotIndex()), then discards every log entry <= s.lastIndex().
     * Entries after it are kept only if the log holds s.lastIndex() with term s.lastTerm() (§7); otherwise
     * the whole log is discarded, because it conflicts with committed state.
     */
    void saveSnapshot(Snapshot s) throws IOException;
}
