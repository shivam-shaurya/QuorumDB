package io.quorumdb.raft;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.storage.CorruptLogException;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * M4: DurableRaftStorage snapshot save and recovery at every crash point of the save sequence
 * (1) publish SNAPSHOT (temp, force, rename, dir force) then (2) rewrite raft.log (same steps).
 */
class SnapshotStorageTest {
    @TempDir Path dir;

    static LogEntry e(long index, long term) { return new LogEntry(index, term, ("e" + index).getBytes(UTF_8)); }

    static List<LogEntry> range(long from, long to, long term) {
        List<LogEntry> out = new ArrayList<>();
        for (long i = from; i <= to; i++) out.add(e(i, term));
        return out;
    }

    /** Node with 10 entries in term 2. */
    private void seedTen() throws IOException {
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveHardState(2, Optional.empty());
            s.append(range(1, 10, 2));
        }
    }

    @Test
    void snapshotCompactsAndSurvivesReopen() throws IOException {
        seedTen();
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            long before = s.logBytes();
            s.saveSnapshot(new Snapshot(7, 2, "img7".getBytes(UTF_8)));
            assertTrue(s.logBytes() < before, "log file shrank");
            assertEquals(7, s.snapshotIndex());
            assertEquals(2, s.termAt(7));
            assertThrows(IllegalArgumentException.class, () -> s.termAt(6), "compacted");
            assertThrows(IllegalArgumentException.class, () -> s.saveSnapshot(new Snapshot(7, 2, new byte[0])), "not after current");
        }
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            assertEquals(7, s.snapshotIndex());
            assertEquals(10, s.lastIndex());
            assertArrayEquals("e8".getBytes(UTF_8), s.entry(8).payload());
            assertArrayEquals("img7".getBytes(UTF_8), s.snapshot().orElseThrow().data());
            s.append(List.of(e(11, 2)));
        }
    }

    @Test
    void crashBeforeSnapshotRenameKeepsTheOldStateIntact() throws IOException {
        seedTen();
        Files.write(dir.resolve("SNAPSHOT.tmp"), new byte[] {1, 2, 3}); // torn temp file, never renamed
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            assertEquals(0, s.snapshotIndex());
            assertEquals(10, s.lastIndex());
            assertArrayEquals("e1".getBytes(UTF_8), s.entry(1).payload());
        }
    }

    @Test
    void crashBetweenSnapshotPublishAndLogCompactionIsCompletedOnOpen() throws IOException {
        seedTen();
        SnapshotFile.write(dir.resolve("SNAPSHOT"), new Snapshot(6, 2, "img6".getBytes(UTF_8))); // step (1) only
        Files.write(dir.resolve("raft.log.tmp"), new byte[] {9}); // step (2) torn before its rename
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            assertEquals(6, s.snapshotIndex());
            assertEquals(10, s.lastIndex(), "matching suffix kept");
            assertArrayEquals("e7".getBytes(UTF_8), s.entry(7).payload());
            assertThrows(IllegalArgumentException.class, () -> s.entry(6));
        }
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            assertEquals(10, s.lastIndex(), "completion was durable and idempotent");
        }
    }

    @Test
    void installedSnapshotThatConflictsWithTheLogDiscardsTheWholeLog() throws IOException {
        seedTen();
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveHardState(5, Optional.empty());
            s.saveSnapshot(new Snapshot(8, 5, "img8".getBytes(UTF_8))); // our entry 8 has term 2, not 5
            assertEquals(8, s.lastIndex(), "conflicting (uncommitted) suffix discarded");
            assertEquals(5, s.termAt(8));
            assertThrows(IllegalArgumentException.class, () -> s.append(List.of(e(9, 4))), "terms never decrease past the snapshot");
            s.append(List.of(e(9, 5)));
        }
        // Same, but crashing between the two steps: recovery discards the conflicting log too.
        Path other = dir.resolve("other");
        try (var s = DurableRaftStorage.open(other, "n1")) {
            s.saveHardState(5, Optional.empty());
            s.append(range(1, 4, 2));
        }
        SnapshotFile.write(other.resolve("SNAPSHOT"), new Snapshot(20, 5, "img20".getBytes(UTF_8)));
        try (var s = DurableRaftStorage.open(other, "n1")) {
            assertEquals(20, s.lastIndex());
            assertEquals(20, s.snapshotIndex());
        }
    }

    @Test
    void lostOrCorruptSnapshotIsFatalNotSilentlyIgnored() throws IOException {
        seedTen();
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveSnapshot(new Snapshot(7, 2, "img7".getBytes(UTF_8)));
        }
        byte[] snap = Files.readAllBytes(dir.resolve("SNAPSHOT"));
        Files.delete(dir.resolve("SNAPSHOT"));
        assertThrows(CorruptLogException.class, () -> DurableRaftStorage.open(dir, "n1"), "log starts at 8 with nothing before it");
        byte[] bad = snap.clone();
        bad[bad.length - 6] ^= 1;
        Files.write(dir.resolve("SNAPSHOT"), bad);
        assertThrows(CorruptLogException.class, () -> DurableRaftStorage.open(dir, "n1"));
        Files.write(dir.resolve("SNAPSHOT"), snap);
        try (var s = DurableRaftStorage.open(dir, "n1")) { assertEquals(7, s.snapshotIndex()); }
    }

    @Test
    void snapshotWithoutHardStateIsRefused() throws IOException {
        try (var s = DurableRaftStorage.open(dir, "n1")) { /* IDENTITY only */ }
        SnapshotFile.write(dir.resolve("SNAPSHOT"), new Snapshot(3, 1, new byte[] {1}));
        assertThrows(CorruptLogException.class, () -> DurableRaftStorage.open(dir, "n1"));
    }
}
