package io.quorumdb.raft;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.storage.CorruptLogException;
import io.quorumdb.storage.LogEntry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DurableRaftStorageTest {
    @TempDir Path dir;

    @Test
    void hardStateAndLogSurviveReopen() throws IOException {
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveHardState(3, Optional.of("n2"));
            s.append(List.of(new LogEntry(1, 1, "a".getBytes(UTF_8)), new LogEntry(2, 3, "b".getBytes(UTF_8))));
            s.truncateSuffix(2);
            s.append(List.of(new LogEntry(2, 3, "c".getBytes(UTF_8))));
        }
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            assertEquals(3, s.currentTerm());
            assertEquals(Optional.of("n2"), s.votedFor());
            assertEquals(2, s.lastIndex());
            assertEquals("c", new String(s.entry(2).payload(), UTF_8));
            assertThrows(IllegalStateException.class, () -> s.saveHardState(2, Optional.empty()), "term never decreases");
        }
    }

    @Test
    void refusesWrongNodeStandaloneDataAndMissingHardState() throws IOException {
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveHardState(1, Optional.empty());
            s.append(List.of(new LogEntry(1, 1, new byte[0])));
        }
        assertThrows(IOException.class, () -> DurableRaftStorage.open(dir, "n2"), "IDENTITY names n1");
        Files.delete(dir.resolve(DurableRaftStorage.HARDSTATE_FILE));
        assertThrows(CorruptLogException.class, () -> DurableRaftStorage.open(dir, "n1"), "could double-vote");

        Path standalone = dir.resolve("standalone");
        Files.createDirectories(standalone);
        Files.writeString(standalone.resolve("IDENTITY"), "quorumdb\nformat=1\nmode=standalone\n");
        assertThrows(IOException.class, () -> DurableRaftStorage.open(standalone, "n1"));
    }

    @Test
    void hardStateTermBelowLastLogTermIsFatal() throws IOException {
        try (var s = DurableRaftStorage.open(dir, "n1")) {
            s.saveHardState(5, Optional.empty());
            s.append(List.of(new LogEntry(1, 5, new byte[0])));
        }
        // Simulate an inconsistent rollback of HARDSTATE.
        io.quorumdb.storage.HardStateFile.write(dir.resolve(DurableRaftStorage.HARDSTATE_FILE),
                new io.quorumdb.storage.HardStateFile.HardState(4, Optional.empty()));
        assertThrows(CorruptLogException.class, () -> DurableRaftStorage.open(dir, "n1"));
    }

    /**
     * Three RaftNodes on real files: elect, commit, close every node (full-cluster restart), reopen and
     * verify terms/votes/logs were kept and committed entries are re-applied after a new election.
     */
    @Test
    void threeNodeClusterOnDiskSurvivesFullRestart() throws IOException {
        List<String> ids = List.of("n1", "n2", "n3");
        Cluster c = new Cluster(ids, 1);
        assertTrue(c.runUntilLeader(500));
        RaftNode leader = c.leader();
        for (int i = 0; i < 5; i++) leader.propose(("v" + i).getBytes(UTF_8));
        c.run(50);
        long committed = leader.commitIndex();
        assertEquals(6, committed, "no-op + 5 entries");
        Map<String, Long> terms = new HashMap<>();
        for (String id : ids) terms.put(id, c.storages.get(id).currentTerm());
        c.close();

        Cluster again = new Cluster(ids, 2);
        for (String id : ids) assertEquals(terms.get(id), again.storages.get(id).currentTerm(), id + " term persisted");
        assertTrue(again.runUntilLeader(500));
        again.run(50);
        for (String id : ids) {
            List<String> payloads = again.applied.get(id).stream().map(e -> new String(e.payload(), UTF_8)).toList();
            assertTrue(payloads.containsAll(List.of("v0", "v1", "v2", "v3", "v4")), id + " re-applied " + payloads);
        }
        again.close();
    }

    /** Minimal synchronous message pump over durable storage (no faults; the simulator covers those). */
    private final class Cluster {
        final Map<String, DurableRaftStorage> storages = new HashMap<>();
        final Map<String, RaftNode> nodes = new HashMap<>();
        final Map<String, List<LogEntry>> applied = new HashMap<>();
        final ArrayDeque<Message> queue = new ArrayDeque<>();

        Cluster(List<String> ids, long seed) throws IOException {
            Random rnd = new Random(seed);
            for (String id : ids) {
                var s = DurableRaftStorage.open(dir.resolve(id), id);
                storages.put(id, s);
                List<LogEntry> app = new ArrayList<>();
                applied.put(id, app);
                nodes.put(id, new RaftNode(id, ids.stream().filter(p -> !p.equals(id)).toList(), RaftConfig.DEFAULT,
                        s, queue::add, app::add, new Random(rnd.nextLong()), new byte[0]));
            }
        }

        void run(int ticks) {
            for (int t = 0; t < ticks; t++) {
                nodes.values().forEach(RaftNode::tick);
                while (!queue.isEmpty()) { Message m = queue.poll(); nodes.get(m.to()).handle(m); }
            }
        }

        boolean runUntilLeader(int maxTicks) {
            for (int t = 0; t < maxTicks && leader() == null; t++) run(1);
            return leader() != null;
        }

        RaftNode leader() {
            return nodes.values().stream().filter(n -> n.role() == RaftNode.Role.LEADER).findFirst().orElse(null);
        }

        void close() throws IOException { for (var s : storages.values()) s.close(); }
    }
}
