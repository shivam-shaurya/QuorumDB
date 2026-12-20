package io.quorumdb.client;

import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Result;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Cluster CLI. Exit codes: 0 committed, 1 definitively not executed, 2 usage/validation error,
 * 3 UNKNOWN outcome (retry with the same --client-id/--request-id to learn it).
 */
public final class Cli {
    static final String USAGE = """
            usage: quorumdb --endpoints n1=host:port,n2=host:port,... [--client-id ID --request-id N] [--timeout-ms MS] COMMAND
              put KEY VALUE | get KEY | delete KEY | cas KEY (absent|EXPECTED_VERSION) VALUE | status
            Retrying with the same --client-id/--request-id returns the original committed result.""";

    // Strong reference: j.u.l. loggers are weakly held, and the level would be lost on GC.
    private static final java.util.logging.Logger GRPC_LOG = java.util.logging.Logger.getLogger("io.grpc");

    public static void main(String[] args) {
        GRPC_LOG.setLevel(java.util.logging.Level.SEVERE); // retries are expected; don't print transport warnings
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err) {
        String endpoints = System.getenv("QUORUMDB_ENDPOINTS"), clientId = null;
        Long requestId = null;
        long timeoutMs = 10_000;
        List<String> rest = new ArrayList<>();
        Command.ClientCommand cmd;
        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--endpoints" -> endpoints = args[++i];
                    case "--client-id" -> clientId = args[++i];
                    case "--request-id" -> requestId = Long.parseLong(args[++i]);
                    case "--timeout-ms" -> timeoutMs = Long.parseLong(args[++i]);
                    default -> rest.add(args[i]);
                }
            }
            if (endpoints == null || rest.isEmpty()) throw new IllegalArgumentException("missing --endpoints or command");
            if ((clientId == null) != (requestId == null)) throw new IllegalArgumentException("--client-id and --request-id go together");
            var id = clientId == null ? new Command.RequestId("cli-" + UUID.randomUUID(), 0) : new Command.RequestId(clientId, requestId);
            String op = rest.get(0);
            cmd = switch (op) {
                case "put" -> { need(rest, 3); yield new Command.Put(id, rest.get(1), utf8(rest.get(2))); }
                case "get" -> { need(rest, 2); yield new Command.Get(id, rest.get(1)); }
                case "delete" -> { need(rest, 2); yield new Command.Delete(id, rest.get(1)); }
                case "cas" -> {
                    need(rest, 4);
                    yield new Command.Cas(id, rest.get(1), rest.get(2).equals("absent") ? OptionalLong.empty()
                            : OptionalLong.of(Long.parseLong(rest.get(2))), utf8(rest.get(3)));
                }
                case "status" -> { need(rest, 1); yield null; }
                default -> throw new IllegalArgumentException("unknown command " + op);
            };
            try (var client = new QuorumClient(Arrays.asList(endpoints.split(",")), id.clientId(),
                    Duration.ofMillis(timeoutMs), Duration.ofMillis(Math.min(timeoutMs, 3000)))) {
                if (cmd == null) {
                    client.statuses().forEach((node, s) -> out.println(node + ": " + (s == null ? "UNREACHABLE" : describe(s))));
                    return 0;
                }
                out.println("request " + id.clientId() + "/" + id.sequence());
                return switch (client.submit(cmd)) {
                    case Outcome.Committed c -> { out.println(Result.format(c.result()) + " (logIndex=" + c.logIndex() + " via " + c.node() + ")"); yield 0; }
                    case Outcome.Unknown u -> { out.println("UNKNOWN_OUTCOME " + u.reason()); yield 3; }
                    case Outcome.Failed f -> { out.println("NOT_EXECUTED " + f.reason()); yield 1; }
                };
            }
        } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
            err.println("error: " + e.getMessage());
            err.println(USAGE);
            return 2;
        }
    }

    private static String describe(NodeStatus s) {
        return s.getRole() + " term=" + s.getTerm() + " leaderHint=" + (s.getLeaderHint().isEmpty() ? "-" : s.getLeaderHint())
                + " lastIndex=" + s.getLastIndex() + " commitIndex=" + s.getCommitIndex() + " lastApplied=" + s.getLastApplied()
                + " snapshotIndex=" + s.getSnapshotIndex() + " pending=" + s.getPendingRequests();
    }

    private static void need(List<String> a, int n) {
        if (a.size() != n) throw new IllegalArgumentException("wrong number of arguments for " + a.get(0));
    }

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
}
