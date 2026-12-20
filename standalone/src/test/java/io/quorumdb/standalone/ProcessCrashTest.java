package io.quorumdb.standalone;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.kv.Command.*;
import io.quorumdb.kv.Result;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real process crash: a child JVM writes unique keys and prints "ACK n" only after submit() returns
 * (i.e. after fsync). We SIGKILL it mid-stream, reopen the directory and require every acknowledged
 * key to be present with its value. This is a process crash, NOT a power cut: the OS page cache
 * survives, so it does not prove fsync reaches the platter.
 */
class ProcessCrashTest {
    @TempDir Path dir;

    @RepeatedTest(3)
    void everyAcknowledgedWriteSurvivesKillDashNine() throws Exception {
        Process p = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"),
                Writer.class.getName(), dir.toString())
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        List<Integer> acked = new ArrayList<>();
        try (var in = new BufferedReader(new InputStreamReader(p.getInputStream(), UTF_8))) {
            String line;
            while ((line = in.readLine()) != null && acked.size() < 150) {
                if (line.startsWith("ACK ")) acked.add(Integer.parseInt(line.substring(4)));
            }
            p.destroyForcibly(); // SIGKILL on POSIX: no shutdown hooks, no close()
            assertTrue(p.waitFor(30, TimeUnit.SECONDS));
        }
        assertEquals(150, acked.size(), "writer did not produce enough acknowledgements");

        try (var db = StandaloneDb.open(dir)) {
            for (int n : acked) {
                Result r = db.submit(new Get(new RequestId("verifier", n), "crash:key-" + n));
                assertEquals(new Result.Found(("value-" + n).getBytes(UTF_8), n), r, "acknowledged write " + n + " lost");
            }
            assertTrue(db.stats().lastIndex() >= acked.size() * 2L, "log holds at least every acked write plus verifier reads");
        }
    }

    /** Child process: writes until killed. Each write is the only command, so version == n. */
    public static final class Writer {
        public static void main(String[] args) throws Exception {
            try (var db = StandaloneDb.open(Path.of(args[0]))) {
                for (int n = 1; ; n++) {
                    db.submit(new Put(new RequestId("writer", n), "crash:key-" + n, ("value-" + n).getBytes(UTF_8)));
                    System.out.println("ACK " + n);
                    System.out.flush();
                }
            }
        }
    }
}
