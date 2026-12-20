package io.quorumdb.client.check;

import io.quorumdb.client.Outcome;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Result;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

/**
 * Bounded, exhaustive per-key linearizability check (Wing &amp; Gong search with memoization, as in
 * Lowe's WGL / Knossos) against a sequential model of one versioned key.
 *
 * <p>Semantics of the history:
 * <ul>
 *   <li>Committed ops must take effect exactly once between invocation and completion and produce
 *       exactly the recorded result.</li>
 *   <li>Unknown ops may take effect once at any time after invocation, or never; their result is unconstrained.</li>
 *   <li>Failed ops (definitively not executed) are ignored.</li>
 * </ul>
 * Versions: a committed write's version must exceed every version already in the linearization (versions
 * are commit indices, so they must increase in linearization order). An unknown write leaves the
 * version unknown; the first later observation binds it. This leniency can miss some violations but
 * never reports a false one. Per-key checking is sound because single-key operations are independent
 * in this model (linearizability is compositional/local).
 *
 * <p>Exponential worst case: at most {@link #MAX_OPS_PER_KEY} operations per key.
 */
public final class LinearizabilityChecker {
    public static final int MAX_OPS_PER_KEY = 62;
    private static final long UNKNOWN = -1;

    public record Report(boolean linearizable, String detail) {}

    /** present=false means absent. version UNKNOWN only when written by an unknown op and not yet observed. */
    private record State(boolean present, String value, long version, long floor) {}

    private record Item(Command.ClientCommand cmd, long invoke, long complete, Result result) {} // result null = unknown

    private record Key(long mask, State state) {}

    public static Report check(History history) {
        Map<String, List<History.Op>> byKey = new TreeMap<>();
        for (History.Op op : history.ops()) {
            if (op.outcome() instanceof Outcome.Failed) continue;
            byKey.computeIfAbsent(op.key(), k -> new ArrayList<>()).add(op);
        }
        int checked = 0;
        for (var e : byKey.entrySet()) {
            Report r = checkKey(e.getKey(), e.getValue());
            if (!r.linearizable()) return r;
            checked += e.getValue().size();
        }
        return new Report(true, checked + " operations on " + byKey.size() + " keys are linearizable");
    }

    static Report checkKey(String key, List<History.Op> ops) {
        if (ops.size() > MAX_OPS_PER_KEY)
            throw new IllegalArgumentException("key " + key + " has " + ops.size() + " ops; exhaustive check is limited to " + MAX_OPS_PER_KEY);
        List<Item> items = new ArrayList<>();
        for (History.Op op : ops) {
            boolean known = op.outcome() instanceof Outcome.Committed;
            items.add(new Item(op.command(), op.invokeNanos(), known ? op.completeNanos() : Long.MAX_VALUE,
                    known ? ((Outcome.Committed) op.outcome()).result() : null));
        }
        items.sort(Comparator.comparingLong(Item::invoke));
        long required = 0;
        for (int i = 0; i < items.size(); i++) if (items.get(i).result != null) required |= 1L << i;
        boolean ok = search(items, required, 0, new State(false, null, 0, 0), new HashSet<>());
        return new Report(ok, ok ? "ok" : "key " + key + ": no linearization of " + items.size() + " ops exists: " + items);
    }

    private static boolean search(List<Item> items, long required, long done, State s, Set<Key> seen) {
        if ((done & required) == required) return true;
        if (!seen.add(new Key(done, s))) return false;
        long minComplete = Long.MAX_VALUE;
        for (int i = 0; i < items.size(); i++) if ((done & (1L << i)) == 0) minComplete = Math.min(minComplete, items.get(i).complete);
        for (int i = 0; i < items.size(); i++) {
            if ((done & (1L << i)) != 0) continue;
            Item it = items.get(i);
            if (it.invoke > minComplete) break; // sorted by invoke: no later op can precede the earliest completion
            for (State next : step(s, it)) if (search(items, required, done | (1L << i), next, seen)) return true;
        }
        return false;
    }

    /** Possible successor states of applying one op to s (empty = this op cannot be next). */
    private static List<State> step(State s, Item it) {
        Result r = it.result;
        if (r instanceof Result.RequestConflict || r instanceof Result.Rejected) return List.of(s); // no state change
        return switch (it.cmd) {
            case Command.Get g -> switch (r) {
                case null -> List.of(s);
                case Result.Found f -> s.present && s.value.equals(str(f.value())) && matches(s, f.version()) ? List.of(bind(s, f.version())) : List.of();
                case Result.Absent a -> s.present ? List.of() : List.of(s);
                default -> List.of();
            };
            case Command.Put p -> switch (r) {
                case null -> List.of(new State(true, str(p.value()), UNKNOWN, s.floor));
                case Result.Written w -> w.version() > s.floor ? List.of(new State(true, str(p.value()), w.version(), w.version())) : List.of();
                default -> List.of();
            };
            case Command.Delete d -> switch (r) {
                case null -> List.of(s.present ? new State(false, null, 0, s.floor) : s);
                case Result.Deleted del -> s.present && matches(s, del.previousVersion())
                        ? List.of(new State(false, null, 0, bind(s, del.previousVersion()).floor)) : List.of();
                case Result.Absent a -> s.present ? List.of() : List.of(s);
                default -> List.of();
            };
            case Command.Cas c -> cas(s, c, r);
        };
    }

    private static List<State> cas(State s, Command.Cas c, Result r) {
        OptionalLong exp = c.expectedVersion();
        String v = str(c.value());
        if (r == null) { // unknown: applied iff the expectation held at its linearization point
            if (exp.isEmpty()) return List.of(s.present ? s : new State(true, v, UNKNOWN, s.floor));
            if (!s.present) return List.of(s);
            if (s.version != UNKNOWN) return List.of(s.version == exp.getAsLong() ? new State(true, v, UNKNOWN, s.floor) : s);
            List<State> both = new ArrayList<>(List.of(s));
            if (matches(s, exp.getAsLong())) both.add(new State(true, v, UNKNOWN, bind(s, exp.getAsLong()).floor));
            return both;
        }
        if (r instanceof Result.Written w) {
            State bound = s;
            if (exp.isEmpty()) { if (s.present) return List.of(); }
            else { if (!s.present || !matches(s, exp.getAsLong())) return List.of(); bound = bind(s, exp.getAsLong()); }
            return w.version() > bound.floor ? List.of(new State(true, v, w.version(), w.version())) : List.of();
        }
        if (r instanceof Result.CasMismatch m) {
            if (m.currentVersion().isEmpty()) return !s.present && exp.isPresent() ? List.of(s) : List.of();
            long cur = m.currentVersion().getAsLong();
            if (!s.present || !matches(s, cur)) return List.of();
            if (exp.isPresent() && exp.getAsLong() == cur) return List.of(); // it would have matched
            return List.of(bind(s, cur));
        }
        return List.of();
    }

    private static boolean matches(State s, long version) {
        return s.version == version || (s.version == UNKNOWN && version > s.floor);
    }

    private static State bind(State s, long version) {
        return s.version == UNKNOWN ? new State(s.present, s.value, version, Math.max(s.floor, version)) : s;
    }

    private static String str(byte[] b) { return new String(b, StandardCharsets.ISO_8859_1); } // lossless byte<->char
}
