package io.quorumdb.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BenchTest {
    @Test
    void nearestRankPercentiles() {
        long[] ms = {1_000_000, 2_000_000, 3_000_000, 4_000_000, 100_000_000};
        assertEquals(3.0, Bench.pct(ms, 50));
        assertEquals(100.0, Bench.pct(ms, 99));
        assertEquals(5, Bench.latency(ms).get("samples"));
    }

    @Test
    void parsesPsCpuTime() {
        assertEquals(1_230_000_000L, Bench.cpuNanos("0:01.23"));
        assertEquals((3600L + 120 + 5) * 1_000_000_000L, Bench.cpuNanos("01:02:05"));
        assertEquals((86400L + 3600) * 1_000_000_000L, Bench.cpuNanos("1-01:00:00"));
        assertEquals(null, Bench.cpuNanos(""));
    }

    /** Smoke: a real 3-node failover trial completes, every acknowledged write is read back, nothing is missing. */
    @Test
    @SuppressWarnings("unchecked")
    void failoverTrialVerifiesAcknowledgedWrites(@TempDir Path dir) throws Exception {
        var c = new Bench.Config("failover", 3, 2, "write", 1, 0, 1, 64, 10, 100_000, 1, 2, 7, dir.resolve("r.jsonl"), dir, "test", java.util.List.of());
        Map<String, Object> r = Bench.trial(c, 1);
        assertEquals("OK", r.get("status"), String.valueOf(r));
        Map<String, Object> v = (Map<String, Object>) r.get("verification");
        assertTrue(((Number) v.get("acknowledgedWrites")).longValue() > 0, String.valueOf(v));
        assertEquals(v.get("acknowledgedWrites"), v.get("verified"));
        assertEquals(0L, v.get("missing"));
        assertEquals(0L, v.get("wrongValue"));
        assertEquals(1, ((java.util.List<?>) r.get("kills")).size());
    }
}
