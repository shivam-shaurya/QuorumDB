package io.quorumdb.node;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Static node configuration. Membership is fixed: every node must be started with the same peer set.
 *
 * @param peers peer id -> host:port of that peer's PEER listener
 */
public record NodeConfig(String id, Path dataDir, int clientPort, int peerPort, Map<String, String> peers,
                         int tickMillis, int requestTimeoutMillis, int maxPendingRequests, int snapshotEvery,
                         int adminPort, java.util.Optional<String> adminToken, int maxBatch, boolean readIndex) {
    public NodeConfig {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("--id is required");
        if (dataDir == null) throw new IllegalArgumentException("--data-dir is required");
        if (peers.containsKey(id)) throw new IllegalArgumentException("--peers must not include this node");
        if (tickMillis < 1 || requestTimeoutMillis < 1 || maxPendingRequests < 1 || snapshotEvery < 1 || maxBatch < 1 || maxBatch > NodeServer.MAX_TASKS_PER_ITERATION) throw new IllegalArgumentException("bad limits");
        peers = Map.copyOf(peers);
        if (adminToken.isPresent() && adminToken.get().length() < 16)
            throw new IllegalArgumentException("QUORUMDB_ADMIN_TOKEN must be at least 16 characters");
    }

    @Override public String toString() { // never print the token
        return "NodeConfig[id=" + id + ", dataDir=" + dataDir + ", clientPort=" + clientPort + ", peerPort=" + peerPort
                + ", peers=" + peers + ", maxBatch=" + maxBatch + ", readMode=" + (readIndex ? "readindex" : "log") + ", adminPort=" + adminPort + ", admin=" + (adminToken.isPresent() ? "enabled" : "disabled") + "]";
    }

    /** Flags fall back to QUORUMDB_* environment variables (Compose-friendly). */
    public static NodeConfig parse(String[] args, Map<String, String> env) {
        Map<String, String> opt = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) throw new IllegalArgumentException("bad argument " + args[i]);
            opt.put(args[i].substring(2), args[++i]);
        }
        java.util.function.Function<String, String> get = k ->
                opt.getOrDefault(k, env.get("QUORUMDB_" + k.toUpperCase().replace('-', '_')));
        Map<String, String> peers = new LinkedHashMap<>();
        String peerSpec = get.apply("peers");
        if (peerSpec != null && !peerSpec.isBlank()) {
            for (String p : peerSpec.split(",")) {
                String[] kv = p.trim().split("=", 2);
                if (kv.length != 2 || kv[0].isBlank() || !kv[1].contains(":")) throw new IllegalArgumentException("bad peer " + p + " (want id=host:port)");
                peers.put(kv[0], kv[1]);
            }
        }
        String dir = get.apply("data-dir");
        return new NodeConfig(get.apply("id"), dir == null ? null : Path.of(dir),
                Integer.parseInt(orDefault(get.apply("client-port"), "7001")), Integer.parseInt(orDefault(get.apply("peer-port"), "7101")),
                peers, Integer.parseInt(orDefault(get.apply("tick-ms"), "50")),
                Integer.parseInt(orDefault(get.apply("request-timeout-ms"), "5000")),
                Integer.parseInt(orDefault(get.apply("max-pending"), "1000")),
                Integer.parseInt(orDefault(get.apply("snapshot-every"), "10000")),
                Integer.parseInt(orDefault(get.apply("admin-port"), "7201")),
                // Environment only: a flag would be visible to every local user in the process list.
                java.util.Optional.ofNullable(env.get("QUORUMDB_ADMIN_TOKEN")).filter(t -> !t.isBlank()),
                // Group commit (M6): max client commands per durable append; 1 = the pre-M6 one-fsync-per-command behaviour.
                Integer.parseInt(orDefault(get.apply("max-batch"), "256")),
                // GET path (M7, ADR 0016): readindex = quorum-confirmed read without a log entry; log = logged GET (M1-M6).
                readMode(orDefault(get.apply("read-mode"), "readindex")));
    }

    private static String orDefault(String v, String d) { return v == null ? d : v; }

    private static boolean readMode(String m) {
        return switch (m) {
            case "readindex" -> true;
            case "log" -> false;
            default -> throw new IllegalArgumentException("--read-mode must be readindex or log");
        };
    }
}
