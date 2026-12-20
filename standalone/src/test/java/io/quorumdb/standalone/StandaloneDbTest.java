package io.quorumdb.standalone;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.kv.Command.*;
import io.quorumdb.kv.Result;
import io.quorumdb.kv.Result.*;
import io.quorumdb.storage.CorruptLogException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StandaloneDbTest {
    @TempDir Path dir;
    private final AtomicLong seq = new AtomicLong();

    private RequestId id() { return new RequestId("t", seq.getAndIncrement()); }
    private static byte[] b(String s) { return s.getBytes(UTF_8); }

    @Test
    void stateAndDedupResultsSurviveRestart() throws IOException {
        RequestId put = id(), cas = id();
        try (var db = StandaloneDb.open(dir)) {
            assertEquals(new Written(1), db.submit(new Put(put, "config:checkout_enabled", b("true"))));
            assertEquals(new CasMismatch(OptionalLong.of(1)), db.submit(new Cas(cas, "config:checkout_enabled", OptionalLong.empty(), b("x"))));
            db.submit(new Delete(id(), "missing"));
        }
        try (var db = StandaloneDb.open(dir)) {
            assertEquals(new Found(b("true"), 1), db.submit(new Get(id(), "config:checkout_enabled")));
            // Retries after restart return the original committed results.
            assertEquals(new Written(1), db.submit(new Put(put, "config:checkout_enabled", b("true"))));
            assertEquals(new CasMismatch(OptionalLong.of(1)), db.submit(new Cas(cas, "config:checkout_enabled", OptionalLong.empty(), b("x"))));
            assertEquals(new RequestConflict(), db.submit(new Put(put, "config:checkout_enabled", b("false"))));
            assertEquals(7, db.stats().lastIndex(), "duplicates and conflicts are still logged commands");
        }
    }

    /** Concurrent read-modify-write via CAS: no lost updates, exactly N increments. */
    @Test
    void concurrentCasIncrementsLoseNoUpdates() throws Exception {
        int threads = 8, perThread = 50;
        try (var db = StandaloneDb.open(dir)) {
            db.submit(new Put(id(), "inventory:demo", b("0")));
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            List<Future<Integer>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    int mismatches = 0;
                    for (int i = 0; i < perThread; ) {
                        Found cur = (Found) db.submit(new Get(id(), "inventory:demo"));
                        long next = Long.parseLong(new String(cur.value(), UTF_8)) + 1;
                        Result r = db.submit(new Cas(id(), "inventory:demo", OptionalLong.of(cur.version()), b(Long.toString(next))));
                        if (r instanceof Written) i++; else mismatches++;
                    }
                    return mismatches;
                }));
            }
            for (Future<Integer> f : futures) f.get();
            pool.shutdown();
            Found end = (Found) db.submit(new Get(id(), "inventory:demo"));
            assertEquals(Integer.toString(threads * perThread), new String(end.value(), UTF_8));
        }
        try (var db = StandaloneDb.open(dir)) {
            Found end = (Found) db.submit(new Get(id(), "inventory:demo"));
            assertEquals(Integer.toString(threads * perThread), new String(end.value(), UTF_8), "same after replay");
        }
    }

    @Test
    void secondOpenOfSameDirectoryFails() throws IOException {
        try (var db = StandaloneDb.open(dir)) {
            IOException e = assertThrows(IOException.class, () -> StandaloneDb.open(dir));
            assertTrue(e.getMessage().contains("already in use"));
        }
    }

    @Test
    void tornTailIsRecoveredAndReported() throws IOException {
        try (var db = StandaloneDb.open(dir)) {
            db.submit(new Put(id(), "a", b("1")));
            db.submit(new Put(id(), "b", b("2")));
        }
        Path log = dir.resolve(StandaloneDb.LOG_FILE);
        byte[] bytes = Files.readAllBytes(log);
        Files.write(log, java.util.Arrays.copyOf(bytes, bytes.length - 3)); // simulate an interrupted last append
        try (var db = StandaloneDb.open(dir)) {
            assertEquals(1, db.stats().lastIndex());
            assertTrue(db.stats().recovery().truncatedTailBytes() > 0);
            assertEquals(new Absent(), db.submit(new Get(id(), "b")), "unacknowledged torn write is not visible");
            assertEquals(new Found(b("1"), 1), db.submit(new Get(id(), "a")));
        }
    }

    @Test
    void corruptedCommittedRecordRefusesToOpenAndLeavesFileUntouched() throws IOException {
        try (var db = StandaloneDb.open(dir)) {
            db.submit(new Put(id(), "a", b("1")));
            db.submit(new Put(id(), "b", b("2")));
        }
        Path log = dir.resolve(StandaloneDb.LOG_FILE);
        byte[] bytes = Files.readAllBytes(log);
        bytes[40] ^= 1;
        Files.write(log, bytes);
        assertThrows(CorruptLogException.class, () -> StandaloneDb.open(dir));
        assertArrayEquals(bytes, Files.readAllBytes(log));
        // The failed open released the directory lock, so a later open fails on corruption again, not on the lock.
        assertThrows(CorruptLogException.class, () -> StandaloneDb.open(dir));
    }

    @Test
    void identityMismatchOrMissingIdentityRefusesToOpen() throws IOException {
        StandaloneDb.open(dir).close();
        Files.writeString(dir.resolve(StandaloneDb.IDENTITY_FILE), "quorumdb\nformat=1\nmode=cluster\n");
        assertThrows(IOException.class, () -> StandaloneDb.open(dir));
        Files.delete(dir.resolve(StandaloneDb.IDENTITY_FILE));
        assertThrows(CorruptLogException.class, () -> StandaloneDb.open(dir));
    }

    @Test
    void cliRoundTripAndSameRequestRetry() {
        String d = dir.toString();
        assertEquals("WRITTEN version=1", cli("--data-dir", d, "--client-id", "demo", "--request-id", "1", "put", "config:checkout_enabled", "true"));
        assertEquals("WRITTEN version=1", cli("--data-dir", d, "--client-id", "demo", "--request-id", "1", "put", "config:checkout_enabled", "true"));
        assertEquals("FOUND version=1 value=true", cli("--data-dir", d, "get", "config:checkout_enabled"));
        assertEquals("CAS_MISMATCH current=1", cli("--data-dir", d, "cas", "config:checkout_enabled", "absent", "false"));
        assertEquals("WRITTEN version=5", cli("--data-dir", d, "cas", "config:checkout_enabled", "1", "false"));
        assertEquals("DELETED previousVersion=5", cli("--data-dir", d, "delete", "config:checkout_enabled"));
        assertEquals(2, Cli.run(new String[] {"--data-dir", d, "put", "k"}, new PrintStream(new ByteArrayOutputStream()), new PrintStream(new ByteArrayOutputStream())));
    }

    private static String cli(String... args) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        int code = Cli.run(args, new PrintStream(out, true, UTF_8), new PrintStream(err, true, UTF_8));
        assertEquals(0, code, err.toString(UTF_8));
        String[] lines = out.toString(UTF_8).trim().split("\n");
        return lines[lines.length - 1];
    }
}
