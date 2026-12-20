package io.quorumdb.storage;

import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.storage.HardStateFile.HardState;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HardStateFileTest {
    @TempDir Path dir;

    @Test
    void roundTripWithAndWithoutVote() throws IOException {
        Path f = dir.resolve("HARDSTATE");
        assertEquals(Optional.empty(), HardStateFile.read(f));
        HardStateFile.write(f, new HardState(7, Optional.of("n2")));
        assertEquals(new HardState(7, Optional.of("n2")), HardStateFile.read(f).orElseThrow());
        HardStateFile.write(f, new HardState(8, Optional.empty()));
        assertEquals(new HardState(8, Optional.empty()), HardStateFile.read(f).orElseThrow());
    }

    @Test
    void everyCorruptionAndTruncationIsFatal() throws IOException {
        Path f = dir.resolve("HARDSTATE");
        HardStateFile.write(f, new HardState(3, Optional.of("node-1")));
        byte[] good = Files.readAllBytes(f);
        for (int i = 0; i < good.length; i++) {
            byte[] bad = good.clone();
            bad[i] ^= 0x21;
            Files.write(f, bad);
            assertThrows(CorruptLogException.class, () -> HardStateFile.read(f), "flip " + i);
        }
        for (int len = 0; len < good.length; len++) {
            Files.write(f, Arrays.copyOf(good, len));
            assertThrows(CorruptLogException.class, () -> HardStateFile.read(f), "cut " + len);
        }
    }

    @Test
    void readBackEntriesFromLog() throws IOException {
        try (DurableLog log = DurableLog.open(dir.resolve("log"), e -> {})) {
            log.append(List.of(new LogEntry(1, 1, "a".getBytes(StandardCharsets.UTF_8)), new LogEntry(2, 3, new byte[0])));
            assertEquals("a", new String(log.read(1).payload(), StandardCharsets.UTF_8));
            assertEquals(3, log.read(2).term());
            assertEquals(0, log.termAt(0));
            assertEquals(3, log.termAt(2));
            assertThrows(IllegalArgumentException.class, () -> log.read(3));
        }
    }
}
