package io.quorumdb.kv;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** M4: state-machine snapshots must capture values, versions AND the dedup table. */
class KvSnapshotTest {
    static Command.RequestId id(String c, long s) { return new Command.RequestId(c, s); }

    /** A deterministic mix of every command type, including retries and conflicts. */
    static List<Command> history(long seed, int n) {
        Random r = new Random(seed);
        List<Command> cmds = new ArrayList<>();
        for (int i = 1; i <= n; i++) {
            String key = "k" + r.nextInt(8), client = "c" + r.nextInt(3);
            byte[] v = ("v" + i).getBytes(UTF_8);
            cmds.add(switch (r.nextInt(6)) {
                case 0 -> new Command.Put(id(client, i), key, v);
                case 1 -> new Command.Get(id(client, i), key);
                case 2 -> new Command.Delete(id(client, i), key);
                case 3 -> new Command.Cas(id(client, i), key, r.nextBoolean() ? OptionalLong.empty() : OptionalLong.of(1 + r.nextInt(i)), v);
                case 4 -> new Command.Noop();
                default -> cmds.isEmpty() ? new Command.Noop() : cmds.get(r.nextInt(cmds.size())); // retry an earlier command
            });
        }
        return cmds;
    }

    @Test
    void restoredMachineBehavesIdenticallyIncludingRetries() {
        for (long seed = 1; seed <= 20; seed++) {
            List<Command> cmds = history(seed, 200);
            KvStateMachine original = new KvStateMachine(), restored = new KvStateMachine();
            for (int i = 0; i < 120; i++) original.apply(i + 1, cmds.get(i));
            restored.restore(120, original.snapshot());
            assertEquals(120, restored.lastApplied());
            assertArrayEquals(original.snapshot(), restored.snapshot(), "seed " + seed);
            // The rest of the history (with retries of pre-snapshot requests) yields identical results.
            for (int i = 120; i < cmds.size(); i++)
                assertEquals(original.apply(i + 1, cmds.get(i)), restored.apply(i + 1, cmds.get(i)), "seed " + seed + " index " + (i + 1));
        }
    }

    @Test
    void retryAfterRestoreReturnsTheOriginalResultInsteadOfReExecuting() {
        KvStateMachine sm = new KvStateMachine();
        Command put = new Command.Put(id("alice", 1), "k", "v1".getBytes(UTF_8));
        assertEquals(new Result.Written(1), sm.apply(1, put));
        sm.apply(2, new Command.Put(id("bob", 1), "k", "v2".getBytes(UTF_8)));
        KvStateMachine restored = new KvStateMachine();
        restored.restore(2, sm.snapshot());
        assertEquals(new Result.Written(1), restored.apply(3, put), "dedup survived the snapshot");
        assertEquals(new Result.Found("v2".getBytes(UTF_8), 2), restored.apply(4, new Command.Get(id("carol", 1), "k")));
        assertEquals(new Result.RequestConflict(), restored.apply(5, new Command.Put(id("alice", 1), "k", "other".getBytes(UTF_8))));
    }

    @Test
    void equalStatesProduceEqualBytesRegardlessOfInsertionOrder() {
        KvStateMachine a = new KvStateMachine(), b = new KvStateMachine();
        a.apply(1, new Command.Put(id("x", 1), "k1", new byte[] {1}));
        a.apply(2, new Command.Put(id("y", 1), "k2", new byte[] {2}));
        b.restore(2, a.snapshot());
        assertArrayEquals(a.snapshot(), b.snapshot());
    }

    @Test
    void malformedImagesAreRejectedAndLeaveStateUntouched() {
        KvStateMachine src = new KvStateMachine();
        for (int i = 1; i <= 5; i++) src.apply(i, new Command.Put(id("c", i), "k" + i, new byte[] {(byte) i}));
        byte[] good = src.snapshot();

        KvStateMachine target = new KvStateMachine();
        target.apply(1, new Command.Put(id("t", 1), "mine", new byte[] {7}));
        byte[] before = target.snapshot();

        assertThrows(IllegalArgumentException.class, () -> target.restore(4, good), "index mismatch");
        assertThrows(IllegalArgumentException.class, () -> target.restore(5, java.util.Arrays.copyOf(good, good.length - 1)), "truncated");
        byte[] trailing = java.util.Arrays.copyOf(good, good.length + 1);
        assertThrows(IllegalArgumentException.class, () -> target.restore(5, trailing), "trailing bytes");
        byte[] badMagic = good.clone();
        badMagic[0] ^= 1;
        assertThrows(IllegalArgumentException.class, () -> target.restore(5, badMagic));
        assertThrows(IllegalArgumentException.class, () -> new KvStateMachine(3, 100).restore(5, good), "exceeds this replica's key limit");
        assertArrayEquals(before, target.snapshot(), "failed restores changed nothing");
    }
}
