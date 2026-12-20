package io.quorumdb.client.check;

import io.quorumdb.client.Outcome;
import io.quorumdb.kv.Command;
import java.util.ArrayList;
import java.util.List;

/**
 * Thread-safe record of client operations: what was invoked, when (monotonic nanos), and the final
 * outcome. Each entry is ONE logical operation, however many retries the client made internally.
 */
public final class History {
    public record Op(int process, Command.ClientCommand command, long invokeNanos, long completeNanos, Outcome outcome) {
        String key() { return command.key(); }
    }

    private final List<Op> ops = new ArrayList<>();

    public synchronized void add(Op op) { ops.add(op); }

    public synchronized List<Op> ops() { return List.copyOf(ops); }
}
