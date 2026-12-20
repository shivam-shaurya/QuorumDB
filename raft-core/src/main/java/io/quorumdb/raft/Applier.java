package io.quorumdb.raft;

import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;

/**
 * The replicated state machine as Raft sees it. Called only from the RaftNode's owner thread.
 * Committed entries arrive once per node runtime, in index order, with no gaps after the last restore.
 */
@FunctionalInterface
public interface Applier {
    void apply(LogEntry entry);

    /**
     * Replaces the entire state with the snapshot image (covering 1..snapshot.lastIndex()). Called on
     * start when a snapshot exists and when a follower installs one from the leader. Must throw on
     * data it cannot decode. The default suits appliers used only without snapshots (unit tests).
     */
    default void restore(Snapshot snapshot) {
        throw new UnsupportedOperationException("this applier cannot restore snapshots");
    }
}
