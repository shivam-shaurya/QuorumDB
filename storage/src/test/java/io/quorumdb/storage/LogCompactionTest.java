package io.quorumdb.storage;

import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M4: DurableLog compaction (base index) and the SNAPSHOT file. */
class LogCompactionTest {
    @TempDir Path dir;

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, ("payload-" + index).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void compactionKeepsSuffixAndSurvivesReopen() throws IOException {
        Path f = dir.resolve("raft.log");
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            for (int i = 1; i <= 10; i++) log.append(List.of(entry(i, 1 + i / 4)));
            log.compactTo(7);
            assertEquals(7, log.baseIndex());
            assertEquals(10, log.lastIndex());
            assertEquals(entry(8, 3).term(), log.termAt(8));
            assertArrayEquals(entry(9, 3).payload(), log.read(9).payload());
            assertThrows(IllegalArgumentException.class, () -> log.read(7), "compacted entries are gone");
            assertThrows(IllegalArgumentException.class, () -> log.truncateSuffix(7), "cannot truncate into the compacted prefix");
            log.append(List.of(entry(11, 3)));
            log.truncateSuffix(10);
            assertEquals(9, log.lastIndex());
        }
        List<LogEntry> replayed = new ArrayList<>();
        try (DurableLog log = DurableLog.open(f, 0, replayed::add)) {
            assertEquals(7, log.baseIndex(), "a non-empty file's base comes from its first frame, not the default");
            assertEquals(9, log.lastIndex());
        }
        assertEquals(List.of(8L, 9L), replayed.stream().map(LogEntry::index).toList());
        assertFalse(Files.exists(dir.resolve("raft.log.tmp")), "temp file renamed away");
    }

    @Test
    void compactionPastTheEndLeavesAnEmptyLogWhoseBaseTheOwnerSupplies() throws IOException {
        Path f = dir.resolve("raft.log");
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            for (int i = 1; i <= 3; i++) log.append(List.of(entry(i, 1)));
            log.compactTo(50); // snapshot installed from a leader, far past our log
            assertEquals(50, log.lastIndex());
            assertEquals(0, log.sizeBytes());
        }
        try (DurableLog log = DurableLog.open(f, 50, e -> fail("nothing to replay"))) {
            assertEquals(50, log.baseIndex());
            log.append(List.of(entry(51, 4)));
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(53, 4))), "gap rejected");
        }
    }

    @Test
    void snapshotFileRoundTripsAndCorruptionIsFatal() throws IOException {
        Path f = dir.resolve("SNAPSHOT");
        assertEquals(Optional.empty(), SnapshotFile.read(f));
        byte[] data = "state-image".getBytes(StandardCharsets.UTF_8);
        SnapshotFile.write(f, new Snapshot(42, 7, data));
        Snapshot back = SnapshotFile.read(f).orElseThrow();
        assertEquals(42, back.lastIndex());
        assertEquals(7, back.lastTerm());
        assertArrayEquals(data, back.data());

        byte[] raw = Files.readAllBytes(f);
        for (int pos : new int[] {0, 6, 25, raw.length - 1}) { // magic, index, data, checksum
            byte[] bad = raw.clone();
            bad[pos] ^= 0x01;
            Files.write(f, bad);
            assertThrows(CorruptLogException.class, () -> SnapshotFile.read(f), "flip at " + pos);
        }
        Files.write(f, java.util.Arrays.copyOf(raw, raw.length - 3));
        assertThrows(CorruptLogException.class, () -> SnapshotFile.read(f), "truncated");
    }

    @Test
    void interruptedSnapshotWriteLeavesThePreviousSnapshot() throws IOException {
        Path f = dir.resolve("SNAPSHOT");
        SnapshotFile.write(f, new Snapshot(10, 2, new byte[] {1, 2, 3}));
        // Crash after the temp file was (partly) written, before the rename.
        Files.write(dir.resolve("SNAPSHOT.tmp"), new byte[] {9, 9, 9, 9});
        assertEquals(10, SnapshotFile.read(f).orElseThrow().lastIndex());
        SnapshotFile.write(f, new Snapshot(20, 3, new byte[] {4})); // the leftover temp is simply overwritten
        assertEquals(20, SnapshotFile.read(f).orElseThrow().lastIndex());
    }
}
