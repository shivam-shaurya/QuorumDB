package io.quorumdb.gateway;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MetricsTest {
    @Test
    void emptyWindowHasNullPercentilesInsteadOfFailing() {
        Map<?, ?> latency = (Map<?, ?>) new Metrics().summary().get("committedLatencyMs");
        assertNull(latency.get("p50"));
        assertEquals(0, latency.get("samples"));
    }

    @Test
    void nearestRankPercentiles() {
        List<Long> micros = List.of(1000L, 2000L, 3000L, 4000L, 100_000L);
        assertEquals(3.0, Metrics.pct(micros, 50));
        assertEquals(100.0, Metrics.pct(micros, 95));
        assertEquals(1.0, Metrics.pct(micros, 1));
    }
}
