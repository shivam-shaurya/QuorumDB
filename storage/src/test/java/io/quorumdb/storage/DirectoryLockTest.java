package io.quorumdb.storage;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectoryLockTest {
    @TempDir Path dir;

    @Test
    void secondAcquireInSameJvmFailsUntilReleased() throws IOException {
        try (DirectoryLock ignored = DirectoryLock.acquire(dir)) {
            assertThrows(IOException.class, () -> DirectoryLock.acquire(dir));
        }
        DirectoryLock.acquire(dir).close();
    }

    /** A real second OS process cannot lock a directory held by this process. */
    @Test
    void otherProcessCannotAcquire() throws Exception {
        try (DirectoryLock ignored = DirectoryLock.acquire(dir)) {
            Process p = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"),
                    LockProbe.class.getName(), dir.toString())
                    .redirectErrorStream(true).start();
            assertTrue(p.waitFor(30, TimeUnit.SECONDS));
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            assertEquals("LOCKED_BY_OTHER", out);
        }
    }

    @Test
    void atomicWriteReplacesContentAndIgnoresStaleTemp() throws IOException {
        Path target = dir.resolve("IDENTITY");
        Files.write(dir.resolve("IDENTITY.tmp"), "half-written garbage".getBytes(StandardCharsets.UTF_8));
        AtomicFiles.write(target, "v1".getBytes(StandardCharsets.UTF_8));
        AtomicFiles.write(target, "v2".getBytes(StandardCharsets.UTF_8));
        assertEquals("v2", Files.readString(target));
        assertFalse(Files.exists(dir.resolve("IDENTITY.tmp")));
    }

    /** Entry point run in a child JVM by {@link #otherProcessCannotAcquire}. */
    public static final class LockProbe {
        public static void main(String[] args) {
            try (DirectoryLock ignored = DirectoryLock.acquire(Path.of(args[0]))) {
                System.out.println("ACQUIRED");
            } catch (IOException e) {
                System.out.println("LOCKED_BY_OTHER");
            }
        }
    }
}
