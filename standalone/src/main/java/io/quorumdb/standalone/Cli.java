package io.quorumdb.standalone;

import io.quorumdb.kv.Command;
import io.quorumdb.kv.Command.RequestId;
import io.quorumdb.kv.Result;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Standalone CLI. Each invocation opens the data directory, runs one command and exits.
 * Exit codes: 0 committed result, 1 storage failure / unknown outcome, 2 usage or validation error.
 */
public final class Cli {
    static final String USAGE = """
            usage: quorumdb-standalone --data-dir DIR [--client-id ID --request-id N] COMMAND
              put KEY VALUE
              get KEY
              delete KEY
              cas KEY (absent|EXPECTED_VERSION) VALUE
              stats
            Reusing the same --client-id/--request-id retries one logical request and returns its original result.""";

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err) {
        Path dir = null;
        String clientId = null;
        Long requestId = null;
        List<String> rest = new ArrayList<>();
        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--data-dir" -> dir = Path.of(args[++i]);
                    case "--client-id" -> clientId = args[++i];
                    case "--request-id" -> requestId = Long.parseLong(args[++i]);
                    default -> rest.add(args[i]);
                }
            }
            if (dir == null || rest.isEmpty()) return usage(err, "missing --data-dir or command");
            if ((clientId == null) != (requestId == null)) return usage(err, "--client-id and --request-id go together");
            RequestId id = clientId == null ? new RequestId("cli-" + UUID.randomUUID(), 0) : new RequestId(clientId, requestId);
            String op = rest.get(0);
            Command cmd = switch (op) {
                case "put" -> { need(rest, 3); yield new Command.Put(id, rest.get(1), utf8(rest.get(2))); }
                case "get" -> { need(rest, 2); yield new Command.Get(id, rest.get(1)); }
                case "delete" -> { need(rest, 2); yield new Command.Delete(id, rest.get(1)); }
                case "cas" -> {
                    need(rest, 4);
                    OptionalLong expected = rest.get(2).equals("absent") ? OptionalLong.empty() : OptionalLong.of(Long.parseLong(rest.get(2)));
                    yield new Command.Cas(id, rest.get(1), expected, utf8(rest.get(3)));
                }
                case "stats" -> { need(rest, 1); yield null; }
                default -> throw new IllegalArgumentException("unknown command " + op);
            };
            try (StandaloneDb db = StandaloneDb.open(dir)) {
                if (cmd == null) {
                    out.println(db.stats());
                } else {
                    out.println("request " + id.clientId() + "/" + id.sequence());
                    out.println(format(db.submit(cmd)));
                }
                return 0;
            }
        } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
            return usage(err, e.getMessage());
        } catch (IOException | IllegalStateException e) {
            err.println("ERROR (outcome unknown if a write was in progress): " + e.getMessage());
            return 1;
        }
    }

    static String format(Result r) { return Result.format(r); }

    private static void need(List<String> args, int n) {
        if (args.size() != n) throw new IllegalArgumentException("wrong number of arguments for " + args.get(0));
    }

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    private static int usage(PrintStream err, String msg) {
        err.println("error: " + msg);
        err.println(USAGE);
        return 2;
    }
}
