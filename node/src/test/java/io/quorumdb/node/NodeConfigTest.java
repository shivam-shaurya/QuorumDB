package io.quorumdb.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class NodeConfigTest {
    static final String[] BASE = {"--id", "n1", "--data-dir", "/tmp/x"};

    @Test
    void defaultsFlagsAndEnvironment() {
        NodeConfig d = NodeConfig.parse(BASE, Map.of());
        assertEquals(256, d.maxBatch());
        assertEquals(10_000, d.snapshotEvery());
        assertTrue(d.peers().isEmpty(), "single-node cluster allowed");
        assertEquals(1, NodeConfig.parse(new String[]{"--id", "n1", "--data-dir", "/tmp/x", "--max-batch", "1"}, Map.of()).maxBatch());
        assertEquals(8, NodeConfig.parse(BASE, Map.of("QUORUMDB_MAX_BATCH", "8")).maxBatch());
        assertTrue(d.readIndex(), "ReadIndex GETs by default (M7)");
        assertFalse(NodeConfig.parse(BASE, Map.of("QUORUMDB_READ_MODE", "log")).readIndex());
    }

    @Test
    void rejectsOutOfRangeBatchAndShortToken() {
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.parse(BASE, Map.of("QUORUMDB_MAX_BATCH", "0")));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.parse(BASE, Map.of("QUORUMDB_MAX_BATCH", "257")));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.parse(BASE, Map.of("QUORUMDB_ADMIN_TOKEN", "short")));
        assertThrows(IllegalArgumentException.class, () -> NodeConfig.parse(BASE, Map.of("QUORUMDB_READ_MODE", "lease")), "no lease reads");
    }

    @Test
    void tokenComesFromEnvironmentOnlyAndIsNeverPrinted() {
        NodeConfig c = NodeConfig.parse(BASE, Map.of("QUORUMDB_ADMIN_TOKEN", "fictional-token-0123456789"));
        assertTrue(c.adminToken().isPresent());
        assertFalse(c.toString().contains("fictional-token"));
        assertTrue(NodeConfig.parse(new String[]{"--id", "n1", "--data-dir", "/tmp/x", "--admin-token", "fictional-token-0123456789"}, Map.of())
                .adminToken().isEmpty(), "a flag is ignored: it would be visible in the process list");
    }
}
