package io.quorumdb.storage;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DurableLogTest {
    @TempDir Path dir;

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, ("payload-" + index).getBytes(StandardCharsets.UTF_8));
    }

    private List<LogEntry> reopen(Path file) throws IOException {
        List<LogEntry> out = new ArrayList<>();
        try (DurableLog log = DurableLog.open(file, out::add)) {
            assertEquals(out.size(), log.lastIndex());
        }
        return out;
    }

    private Path writeLog(int n) throws IOException {
        Path f = dir.resolve("log.qdb");
        try (DurableLog log = DurableLog.open(f, e -> fail("new log must be empty"))) {
            for (int i = 1; i <= n; i++) log.append(List.of(entry(i, 1 + i / 3)));
        }
        return f;
    }

    private static void assertSameEntries(List<LogEntry> expected, List<LogEntry> actual) {
        assertEquals(expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i).index(), actual.get(i).index());
            assertEquals(expected.get(i).term(), actual.get(i).term());
            assertArrayEquals(expected.get(i).payload(), actual.get(i).payload());
        }
    }

    @Test
    void appendAndRecoverRoundTrip() throws IOException {
        Path f = writeLog(10);
        List<LogEntry> expected = new ArrayList<>();
        for (int i = 1; i <= 10; i++) expected.add(entry(i, 1 + i / 3));
        assertSameEntries(expected, reopen(f));
    }

    @Test
    void batchAppendAndEmptyPayload() throws IOException {
        Path f = dir.resolve("log.qdb");
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            log.append(List.of(entry(1, 1), new LogEntry(2, 1, new byte[0]), entry(3, 2)));
            assertEquals(3, log.lastIndex());
            assertEquals(2, log.lastTerm());
        }
        assertEquals(0, reopen(f).get(1).payload().length);
    }

    /** Crash-point test: every possible torn length of the final frame recovers the earlier prefix. */
    @Test
    void everyTornTailOfLastFrameIsTruncatedToPreviousBoundary() throws IOException {
        Path full = writeLog(4);
        byte[] bytes = Files.readAllBytes(full);
        long boundary = sizeOfLog(3);
        for (int cut = (int) boundary; cut < bytes.length; cut++) {
            Path f = dir.resolve("cut-" + cut);
            Files.write(f, Arrays.copyOf(bytes, cut));
            try (DurableLog log = DurableLog.open(f, e -> {})) {
                assertEquals(3, log.lastIndex(), "cut at " + cut);
                assertEquals(cut - boundary, log.recovery().truncatedTailBytes());
                assertEquals(boundary, Files.size(f), "file truncated to the last complete frame");
                log.append(List.of(entry(4, 99))); // log is writable again after recovery
            }
            assertEquals(4, reopen(f).size());
        }
    }

    private long sizeOfLog(int n) throws IOException {
        Path f = dir.resolve("size-" + n);
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            for (int i = 1; i <= n; i++) log.append(List.of(entry(i, 1 + i / 3)));
            return log.sizeBytes();
        }
    }

    @Test
    void zeroFilledTailIsTreatedAsIncomplete() throws IOException {
        Path f = writeLog(3);
        long size = Files.size(f);
        Files.write(f, new byte[5000], java.nio.file.StandardOpenOption.APPEND);
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            assertEquals(3, log.lastIndex());
            assertEquals(5000, log.recovery().truncatedTailBytes());
        }
        assertEquals(size, Files.size(f));
    }

    /** Fail closed: flipping ANY single byte of a complete log is detected, never silently truncated. */
    @Test
    void everySingleByteCorruptionIsFatal() throws IOException {
        Path full = writeLog(3);
        byte[] bytes = Files.readAllBytes(full);
        for (int i = 0; i < bytes.length; i++) {
            byte[] bad = bytes.clone();
            bad[i] ^= 0x5A;
            Path f = dir.resolve("bad-" + i);
            Files.write(f, bad);
            int pos = i;
            assertThrows(CorruptLogException.class, () -> DurableLog.open(f, e -> {}), "flip at byte " + pos);
            assertArrayEquals(bad, Files.readAllBytes(f), "corrupt log must not be modified");
        }
    }

    @Test
    void nonZeroGarbageAfterValidFramesIsFatal() throws IOException {
        Path f = writeLog(2);
        byte[] garbage = new byte[100];
        garbage[50] = 1;
        Files.write(f, garbage, java.nio.file.StandardOpenOption.APPEND);
        assertThrows(CorruptLogException.class, () -> DurableLog.open(f, e -> {}));
    }

    @Test
    void appendValidatesContiguityAndTermMonotonicity() throws IOException {
        try (DurableLog log = DurableLog.open(dir.resolve("log.qdb"), e -> {})) {
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(2, 1))));
            log.append(List.of(entry(1, 5)));
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(2, 4))));
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(2, 5), entry(4, 5))));
            assertEquals(1, log.lastIndex(), "rejected batches leave the log unchanged");
        }
    }

    @Test
    void truncateSuffixIsDurableAndAllowsNewTermEntries() throws IOException {
        Path f = writeLog(5);
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            log.truncateSuffix(3);
            assertEquals(2, log.lastIndex());
            assertEquals(1, log.lastTerm());
            log.truncateSuffix(10); // beyond end: no-op
            log.append(List.of(entry(3, 7)));
        }
        List<LogEntry> got = reopen(f);
        assertEquals(3, got.size());
        assertEquals(7, got.get(2).term());
    }

    @Test
    void truncateEverything() throws IOException {
        Path f = writeLog(3);
        try (DurableLog log = DurableLog.open(f, e -> {})) {
            log.truncateSuffix(1);
            assertEquals(0, log.lastIndex());
            assertEquals(0, log.sizeBytes());
        }
        assertEquals(0, reopen(f).size());
    }
}
