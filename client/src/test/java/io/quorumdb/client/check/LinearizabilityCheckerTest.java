package io.quorumdb.client.check;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.client.Outcome;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Command.*;
import io.quorumdb.kv.Result;
import io.quorumdb.kv.Result.*;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

/** Known-good and known-bad histories; times are abstract ticks. */
class LinearizabilityCheckerTest {
    private final History h = new History();
    private long seq;

    private RequestId id() { return new RequestId("t", seq++); }
    private static byte[] b(String s) { return s.getBytes(UTF_8); }
    private void op(Command.ClientCommand c, long inv, long done, Result r) { h.add(new History.Op(0, c, inv, done, new Outcome.Committed(r, 0, "n"))); }
    private void unknown(Command.ClientCommand c, long inv) { h.add(new History.Op(0, c, inv, Long.MAX_VALUE, new Outcome.Unknown("timeout"))); }
    private boolean ok() { return LinearizabilityChecker.check(h).linearizable(); }

    @Test
    void sequentialHistoryIsLinearizable() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Get(id(), "k"), 2, 3, new Found(b("a"), 5));
        op(new Cas(id(), "k", OptionalLong.of(5), b("b")), 4, 5, new Written(9));
        op(new Delete(id(), "k"), 6, 7, new Deleted(9));
        op(new Get(id(), "k"), 8, 9, new Absent());
        assertTrue(ok());
    }

    @Test
    void staleReadAfterCompletedWriteIsAViolation() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Put(id(), "k", b("b")), 2, 3, new Written(6));
        op(new Get(id(), "k"), 4, 5, new Found(b("a"), 5));
        assertFalse(ok());
    }

    @Test
    void concurrentReadMaySeeEitherValue() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Put(id(), "k", b("b")), 2, 10, new Written(6));
        op(new Get(id(), "k"), 3, 4, new Found(b("a"), 5));
        op(new Get(id(), "k"), 5, 6, new Found(b("b"), 6));
        assertTrue(ok());
    }

    @Test
    void readGoingBackwardsIsAViolation() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Put(id(), "k", b("b")), 2, 10, new Written(6));
        op(new Get(id(), "k"), 3, 4, new Found(b("b"), 6));
        op(new Get(id(), "k"), 5, 6, new Found(b("a"), 5));
        assertFalse(ok());
    }

    @Test
    void lostAcknowledgedWriteIsAViolation() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Get(id(), "k"), 2, 3, new Absent());
        assertFalse(ok());
    }

    @Test
    void twoCasSuccessesOnTheSameExpectedVersionIsAViolation() {
        op(new Put(id(), "k", b("0")), 0, 1, new Written(3));
        op(new Cas(id(), "k", OptionalLong.of(3), b("x")), 2, 6, new Written(7));
        op(new Cas(id(), "k", OptionalLong.of(3), b("y")), 2, 6, new Written(8));
        assertFalse(ok());
    }

    @Test
    void casLoserReportsWinnersVersion() {
        op(new Put(id(), "k", b("0")), 0, 1, new Written(3));
        op(new Cas(id(), "k", OptionalLong.of(3), b("x")), 2, 6, new Written(7));
        op(new Cas(id(), "k", OptionalLong.of(3), b("y")), 2, 6, new CasMismatch(OptionalLong.of(7)));
        assertTrue(ok());
    }

    @Test
    void unknownWriteMayTakeEffectLaterOrNever() {
        unknown(new Put(id(), "k", b("u")), 0);
        op(new Get(id(), "k"), 1, 2, new Absent());
        op(new Get(id(), "k"), 3, 4, new Found(b("u"), 12)); // took effect after the first read
        assertTrue(ok());

        var never = new History();
        never.add(new History.Op(0, new Put(id(), "k", b("u")), 0, Long.MAX_VALUE, new Outcome.Unknown("x")));
        never.add(new History.Op(0, new Get(id(), "k"), 5, 6, new Outcome.Committed(new Absent(), 0, "n")));
        assertTrue(LinearizabilityChecker.check(never).linearizable());
    }

    @Test
    void valueNobodyWroteIsAViolation() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(5));
        op(new Get(id(), "k"), 2, 3, new Found(b("zzz"), 5));
        assertFalse(ok());
    }

    @Test
    void writeVersionsMustIncreaseInRealTimeOrder() {
        op(new Put(id(), "k", b("a")), 0, 1, new Written(9));
        op(new Put(id(), "k", b("b")), 2, 3, new Written(4)); // later write, smaller commit index: impossible
        assertFalse(ok());
    }

    @Test
    void failedOpsAreIgnoredAndKeysAreIndependent() {
        h.add(new History.Op(0, new Put(id(), "k", b("never")), 0, 1, new Outcome.Failed("refused")));
        op(new Get(id(), "k"), 2, 3, new Absent());
        op(new Put(id(), "j", b("a")), 0, 1, new Written(2));
        op(new Get(id(), "j"), 2, 3, new Found(b("a"), 2));
        assertTrue(ok());
    }
}
