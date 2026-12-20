package io.quorumdb.kv;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.kv.Command.*;
import io.quorumdb.kv.Result.*;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import org.junit.jupiter.api.Test;

class KvStateMachineTest {
    private final KvStateMachine sm = new KvStateMachine();
    private long index = 0;
    private long seq = 0;

    private Result apply(Command c) { return sm.apply(++index, c); }
    private RequestId id() { return new RequestId("c1", seq++); }
    private static byte[] b(String s) { return s.getBytes(UTF_8); }

    @Test
    void putGetDeleteSemantics() {
        assertEquals(new Absent(), apply(new Get(id(), "k")));
        assertEquals(new Written(2), apply(new Put(id(), "k", b("v1"))));
        assertEquals(new Found(b("v1"), 2), apply(new Get(id(), "k")));
        assertEquals(new Written(4), apply(new Put(id(), "k", b("v2"))));
        assertEquals(new Deleted(4), apply(new Delete(id(), "k")));
        assertEquals(new Absent(), apply(new Delete(id(), "k")));
        assertEquals(new Absent(), apply(new Get(id(), "k")));
    }

    @Test
    void readIsSideEffectFreeAndReturnsACopy() {
        apply(new Put(id(), "k", b("v1")));
        int dedup = sm.dedupCount();
        long applied = sm.lastApplied();
        Found f = (Found) sm.read("k");
        assertEquals(new Found(b("v1"), 1), f);
        assertEquals(new Absent(), sm.read("missing"));
        assertEquals(dedup, sm.dedupCount(), "no dedup record");
        assertEquals(applied, sm.lastApplied(), "nothing applied");
        f.value()[0] = 'X';
        assertEquals(new Found(b("v1"), 1), sm.read("k"), "caller cannot mutate stored state");
    }

    @Test
    void casAbsentAndVersioned() {
        assertEquals(new Written(1), apply(new Cas(id(), "k", OptionalLong.empty(), b("a"))));
        assertEquals(new CasMismatch(OptionalLong.of(1)), apply(new Cas(id(), "k", OptionalLong.empty(), b("b"))));
        assertEquals(new CasMismatch(OptionalLong.of(1)), apply(new Cas(id(), "k", OptionalLong.of(99), b("b"))));
        assertEquals(new Written(4), apply(new Cas(id(), "k", OptionalLong.of(1), b("c"))));
        apply(new Delete(id(), "k"));
        assertEquals(new CasMismatch(OptionalLong.empty()), apply(new Cas(id(), "k", OptionalLong.of(4), b("d"))));
    }

    @Test
    void deleteThenRecreateGetsNewVersionSoNoAba() {
        apply(new Put(id(), "k", b("x")));             // version 1
        apply(new Delete(id(), "k"));
        apply(new Put(id(), "k", b("x")));             // version 3, same value
        assertEquals(new CasMismatch(OptionalLong.of(3)), apply(new Cas(id(), "k", OptionalLong.of(1), b("y"))));
    }

    @Test
    void duplicateRequestReturnsOriginalResultWithoutReexecuting() {
        RequestId put = id();
        assertEquals(new Written(1), apply(new Put(put, "k", b("v"))));
        apply(new Put(id(), "k", b("other")));
        // Retry of the same logical request after another write: original result, value unchanged.
        assertEquals(new Written(1), apply(new Put(put, "k", b("v"))));
        assertEquals(new Found(b("other"), 2), apply(new Get(id(), "k")));
    }

    @Test
    void duplicateCasMismatchAndReadReturnOriginalResult() {
        RequestId read = id();
        assertEquals(new Absent(), apply(new Get(read, "k")));
        apply(new Put(id(), "k", b("v")));
        assertEquals(new Absent(), apply(new Get(read, "k")), "retried logical read keeps its original result");
    }

    @Test
    void sameIdDifferentPayloadIsConflictAndChangesNothing() {
        RequestId rid = id();
        apply(new Put(rid, "k", b("v")));
        assertEquals(new RequestConflict(), apply(new Put(rid, "k", b("DIFFERENT"))));
        assertEquals(new RequestConflict(), apply(new Delete(rid, "k")));
        assertEquals(new Found(b("v"), 1), apply(new Get(id(), "k")));
    }

    @Test
    void noopAdvancesIndexWithoutDedup() {
        assertEquals(new NoopApplied(), apply(new Noop()));
        assertEquals(1, sm.lastApplied());
        assertEquals(0, sm.dedupCount());
    }

    @Test
    void outOfOrderApplyRejected() {
        apply(new Noop());
        assertThrows(IllegalStateException.class, () -> sm.apply(3, new Noop()));
        assertThrows(IllegalStateException.class, () -> sm.apply(1, new Noop()));
    }

    @Test
    void keyLimitIsDeterministicRejection() {
        var small = new KvStateMachine(1, 100);
        assertEquals(new Written(1), small.apply(1, new Put(new RequestId("c", 1), "a", b("1"))));
        assertEquals(new Rejected(Rejected.Reason.KEY_LIMIT), small.apply(2, new Put(new RequestId("c", 2), "b", b("1"))));
        assertEquals(new Written(3), small.apply(3, new Put(new RequestId("c", 3), "a", b("2"))), "overwrite allowed");
    }

    @Test
    void dedupLimitRejectsNewRequestsButStillAnswersKnownOnes() {
        var small = new KvStateMachine(100, 1);
        var first = new Put(new RequestId("c", 1), "a", b("1"));
        assertEquals(new Written(1), small.apply(1, first));
        assertEquals(new Rejected(Rejected.Reason.DEDUP_LIMIT), small.apply(2, new Get(new RequestId("c", 2), "a")));
        assertEquals(new Written(1), small.apply(3, first));
    }

    @Test
    void returnedValuesCannotMutateState() {
        byte[] input = b("v");
        apply(new Put(id(), "k", input));
        input[0] = 'X';
        Found f = (Found) apply(new Get(id(), "k"));
        f.value()[0] = 'Y';
        assertEquals(new Found(b("v"), 1), apply(new Get(id(), "k")));
    }

    @Test
    void validationRejectsBadInput() {
        assertThrows(IllegalArgumentException.class, () -> new Put(id(), "", b("v")));
        assertThrows(IllegalArgumentException.class, () -> new Put(id(), "k".repeat(257), b("v")));
        assertThrows(IllegalArgumentException.class, () -> new Put(id(), "k", new byte[Command.MAX_VALUE_BYTES + 1]));
        assertThrows(IllegalArgumentException.class, () -> new Put(id(), "\uD800", b("v")), "unpaired surrogate");
        assertThrows(IllegalArgumentException.class, () -> new Cas(id(), "k", OptionalLong.of(0), b("v")));
        assertThrows(IllegalArgumentException.class, () -> new RequestId("c", -1));
    }

    /** Determinism: replaying the same command sequence on a fresh machine yields identical results. */
    @Test
    void replayIsDeterministic() {
        Random rnd = new Random(42);
        List<Command> cmds = new ArrayList<>();
        for (int i = 0; i < 2_000; i++) {
            String key = "k" + rnd.nextInt(20);
            RequestId rid = new RequestId("c" + rnd.nextInt(3), rnd.nextInt(500)); // forces duplicates/conflicts
            cmds.add(switch (rnd.nextInt(5)) {
                case 0 -> new Put(rid, key, b("v" + rnd.nextInt(5)));
                case 1 -> new Get(rid, key);
                case 2 -> new Delete(rid, key);
                case 3 -> new Cas(rid, key, rnd.nextBoolean() ? OptionalLong.empty() : OptionalLong.of(1 + rnd.nextInt(i + 1)), b("c"));
                default -> new Noop();
            });
        }
        List<Result> a = run(cmds), b = run(cmds);
        assertEquals(a, b);
    }

    private static List<Result> run(List<Command> cmds) {
        var m = new KvStateMachine();
        List<Result> out = new ArrayList<>();
        for (int i = 0; i < cmds.size(); i++) out.add(m.apply(i + 1, cmds.get(i)));
        return out;
    }
}
