package io.quorumdb.raft;

import io.quorumdb.storage.LogEntry;
import java.util.List;

/** Raft peer RPCs (extended paper, Figure 2). Responses are separate one-way messages. */
public sealed interface Message {
    String from();
    String to();
    long term();

    record RequestVote(String from, String to, long term, long lastLogIndex, long lastLogTerm) implements Message {}

    record RequestVoteResponse(String from, String to, long term, boolean granted) implements Message {}

    /**
     * @param seq per-follower send sequence chosen by the leader and echoed in the response; used only
     *     for flow control (which response answers the latest request), never for safety.
     */
    record AppendEntries(String from, String to, long term, long prevLogIndex, long prevLogTerm,
                         List<LogEntry> entries, long leaderCommit, long seq) implements Message {
        public AppendEntries {
            if (prevLogIndex < 0 || prevLogTerm < 0 || leaderCommit < 0) throw new IllegalArgumentException("negative field");
            entries = List.copyOf(entries);
            for (int i = 0; i < entries.size(); i++) {
                if (entries.get(i).index() != prevLogIndex + 1 + i)
                    throw new IllegalArgumentException("entries must be contiguous after prevLogIndex");
                if (entries.get(i).term() > term) throw new IllegalArgumentException("entry term exceeds message term");
            }
        }
    }

    /**
     * @param matchIndex on success, the last index this request proved identical to the leader's log
     * @param lastLogIndex follower's last index, a hint for quick backtracking on failure
     */
    record AppendEntriesResponse(String from, String to, long term, boolean success, long matchIndex,
                                 long lastLogIndex, long seq) implements Message {}

    /**
     * One chunk of the leader's snapshot (extended paper, Figure 13). Chunks are sent one at a time;
     * the follower accepts only the chunk at the offset it expects.
     *
     * @param checksum CRC32C of the whole snapshot (same on every chunk), verified before installing
     * @param seq as in AppendEntries: flow control only
     */
    record InstallSnapshot(String from, String to, long term, long lastIncludedIndex, long lastIncludedTerm,
                           long offset, byte[] data, boolean done, long checksum, long seq) implements Message {
        public InstallSnapshot {
            if (lastIncludedIndex < 1 || lastIncludedTerm < 1 || lastIncludedTerm > term)
                throw new IllegalArgumentException("bad snapshot index/term");
            if (offset < 0 || offset + data.length > io.quorumdb.storage.SnapshotFile.MAX_DATA_BYTES)
                throw new IllegalArgumentException("bad snapshot chunk offset");
            if (checksum < 0 || checksum > 0xFFFF_FFFFL) throw new IllegalArgumentException("checksum is a u32");
            data = data.clone();
        }
        /** The chunk itself, not a copy (copied once on construction). */
        @Override public byte[] data() { return data; }
        @Override public String toString() {
            return "InstallSnapshot[" + from + "->" + to + " term=" + term + " last=" + lastIncludedIndex + "/" + lastIncludedTerm
                    + " offset=" + offset + " bytes=" + data.length + " done=" + done + " seq=" + seq + "]";
        }
    }

    /**
     * @param installed the follower's state now covers lastIncludedIndex (installed now or already committed)
     * @param nextOffset when not installed, the byte offset the follower expects next for this snapshot
     */
    record InstallSnapshotResponse(String from, String to, long term, long lastIncludedIndex, long nextOffset,
                                   boolean installed, long seq) implements Message {}
}
