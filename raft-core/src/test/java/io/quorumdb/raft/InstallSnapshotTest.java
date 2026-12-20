package io.quorumdb.raft;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.raft.Message.*;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** M4 single-node tests of InstallSnapshot handling, with messages injected by hand. */
class InstallSnapshotTest {
    static final RaftConfig CFG = new RaftConfig(10, 20, 3, 64, 4); // 4-byte chunks

    final List<Message> out = new ArrayList<>();
    final List<LogEntry> applied = new ArrayList<>();
    final List<Snapshot> restored = new ArrayList<>();
    final MemoryRaftStorage storage = new MemoryRaftStorage();

    RaftNode node(String id, String... peers) {
        Applier a = new Applier() {
            @Override public void apply(LogEntry e) { applied.add(e); }
            @Override public void restore(Snapshot s) { restored.add(s); }
        };
        return new RaftNode(id, List.of(peers), CFG, storage, out::add, a, new Random(1), new byte[0]);
    }

    static long crc(String s) {
        var c = new java.util.zip.CRC32C();
        c.update(s.getBytes(UTF_8));
        return c.getValue();
    }

    static final long FULL_CRC = crc("abcdefghij");

    static InstallSnapshot chunk(long offset, String data, boolean done) {
        return new InstallSnapshot("a", "b", 3, 10, 2, offset, data.getBytes(UTF_8), done, FULL_CRC, offset + 1);
    }

    @Test
    void checksumMismatchInstallsNothingAndRestartsTheTransfer() {
        RaftNode b = node("b", "a", "c");
        b.handle(chunk(0, "abcd", false));
        b.handle(chunk(4, "efgX", false)); // corrupted in transit
        b.handle(chunk(8, "ij", true));
        assertFalse(lastResponse().installed());
        assertEquals(0, lastResponse().nextOffset(), "leader restarts from offset 0");
        assertTrue(restored.isEmpty());
        assertEquals(0, storage.snapshotIndex());
        b.handle(chunk(0, "abcd", false));
        b.handle(chunk(4, "efgh", false));
        b.handle(chunk(8, "ij", true));
        assertTrue(lastResponse().installed());
    }

    InstallSnapshotResponse lastResponse() {
        return (InstallSnapshotResponse) out.get(out.size() - 1);
    }

    @Test
    void followerAssemblesChunksInOrderAndRejectsGaps() {
        RaftNode b = node("b", "a", "c");
        b.handle(chunk(0, "abcd", false));
        assertEquals(4, lastResponse().nextOffset());
        b.handle(chunk(8, "ijkl", false)); // gap: chunk 4..8 lost
        assertFalse(lastResponse().installed());
        assertEquals(4, lastResponse().nextOffset(), "tells the leader where to resume");
        b.handle(chunk(0, "abcd", false)); // a duplicate of chunk 0 restarts cleanly
        b.handle(chunk(4, "efgh", false));
        assertTrue(restored.isEmpty(), "nothing installed before the final chunk");
        b.handle(chunk(8, "ij", true));
        assertTrue(lastResponse().installed());
        assertEquals("abcdefghij", new String(restored.get(0).data(), UTF_8));
        assertEquals(10, storage.snapshotIndex(), "durable before the acknowledgement");
        assertEquals(10, b.commitIndex());
        assertEquals(10, b.lastApplied());
        assertEquals(3, storage.currentTerm(), "adopted the leader's term");

        b.handle(chunk(8, "ij", true)); // duplicate final chunk: already covered, no second restore
        assertTrue(lastResponse().installed());
        assertEquals(1, restored.size());
    }

    @Test
    void staleTermSnapshotIsRejected() {
        storage.saveHardState(5, Optional.empty());
        RaftNode b = node("b", "a", "c");
        b.handle(chunk(0, "abcd", true));
        assertFalse(lastResponse().installed());
        assertEquals(5, lastResponse().term());
        assertTrue(restored.isEmpty());
    }

    @Test
    void appendEntriesBelowTheSnapshotAreAcceptedAsMatching() {
        storage.saveHardState(2, Optional.empty());
        storage.saveSnapshot(new Snapshot(10, 2, new byte[] {1}));
        RaftNode b = node("b", "a", "c");
        assertEquals(1, restored.size(), "restored on start");
        assertEquals(10, b.commitIndex());
        // A delayed AppendEntries from before the snapshot: prefix 5..10 is compacted (committed) here.
        List<LogEntry> entries = new ArrayList<>();
        for (long i = 6; i <= 12; i++) entries.add(new LogEntry(i, 2, ("e" + i).getBytes(UTF_8)));
        b.handle(new AppendEntries("a", "b", 2, 5, 1, entries, 12, 1));
        AppendEntriesResponse r = (AppendEntriesResponse) out.get(out.size() - 1);
        assertTrue(r.success());
        assertEquals(12, r.matchIndex());
        assertEquals(12, storage.lastIndex());
        assertEquals(List.of(11L, 12L), applied.stream().map(LogEntry::index).toList());
    }

    @Test
    void leaderStreamsSnapshotToAFollowerThatNeedsCompactedEntries() {
        storage.saveHardState(1, Optional.empty());
        storage.append(List.of(new LogEntry(1, 1, new byte[0]), new LogEntry(2, 1, new byte[0])));
        storage.saveSnapshot(new Snapshot(2, 1, "0123456789".getBytes(UTF_8)));
        RaftNode a = node("a", "b", "c");
        for (int i = 0; i < 20 && a.role() != RaftNode.Role.LEADER; i++) a.tick();
        a.handle(new RequestVoteResponse("b", "a", a.currentTerm(), true));
        assertEquals(RaftNode.Role.LEADER, a.role());
        long term = a.currentTerm();
        // b reports an empty log: it needs index 1, which is compacted.
        AppendEntries first = out.stream().filter(m -> m instanceof AppendEntries ae && ae.to().equals("b")).map(m -> (AppendEntries) m).reduce((x, y) -> y).orElseThrow();
        out.clear();
        a.handle(new AppendEntriesResponse("b", "a", term, false, 0, 0, first.seq()));
        a.handle(new AppendEntriesResponse("b", "a", term, false, 0, 0, first.seq())); // stale duplicate: ignored
        StringBuilder received = new StringBuilder();
        for (int guard = 0; guard < 10; guard++) {
            List<InstallSnapshot> sent = out.stream().filter(m -> m instanceof InstallSnapshot is && is.to().equals("b")).map(m -> (InstallSnapshot) m).toList();
            assertEquals(1, sent.size(), "one chunk in flight at a time");
            InstallSnapshot is = sent.get(0);
            assertEquals(received.length(), is.offset());
            received.append(new String(is.data(), UTF_8));
            out.clear();
            assertEquals(crc("0123456789"), is.checksum());
            a.handle(new InstallSnapshotResponse("b", "a", term, 2, received.length(), is.done(), is.seq()));
            if (is.done()) break;
        }
        assertEquals("0123456789", received.toString());
        AppendEntries next = (AppendEntries) out.stream().filter(m -> m instanceof AppendEntries ae && ae.to().equals("b")).findFirst().orElseThrow();
        assertEquals(2, next.prevLogIndex(), "after the snapshot, replication resumes from its last index");
        assertEquals(1, next.prevLogTerm());
    }
}
