package io.quorumdb.node;

import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.kv.NodeStatus;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Three (or N) real node JVMs on localhost with separate data directories and real gRPC. Crashes are
 * SIGKILL (destroyForcibly): no shutdown hooks run. Logs go to dir/&lt;id&gt;.log.
 */
final class LocalCluster implements AutoCloseable {
    final Path dir;
    final List<String> ids = new ArrayList<>();
    private final Map<String, Integer> clientPorts = new LinkedHashMap<>();
    private final Map<String, Integer> peerPorts = new LinkedHashMap<>();
    private final Map<String, Process> procs = new LinkedHashMap<>();
    private final List<String> extraArgs;

    LocalCluster(Path dir, int n) throws IOException { this(dir, n, List.of()); }

    /** @param extraArgs additional node flags, e.g. {@code --snapshot-every 20} */
    LocalCluster(Path dir, int n, List<String> extraArgs) throws IOException {
        this.dir = dir;
        this.extraArgs = List.copyOf(extraArgs);
        for (int i = 1; i <= n; i++) {
            String id = "n" + i;
            ids.add(id);
            clientPorts.put(id, freePort());
            peerPorts.put(id, freePort());
        }
        for (String id : ids) start(id);
    }

    void start(String id) throws IOException {
        StringBuilder peers = new StringBuilder();
        for (String p : ids) if (!p.equals(id)) peers.append(peers.isEmpty() ? "" : ",").append(p).append("=127.0.0.1:").append(peerPorts.get(p));
        Path log = dir.resolve(id + ".log");
        List<String> cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-cp", System.getProperty("java.class.path"), Main.class.getName(),
                "--id", id, "--data-dir", dir.resolve(id).toString(),
                "--client-port", clientPorts.get(id).toString(), "--peer-port", peerPorts.get(id).toString(),
                "--peers", peers.toString(), "--tick-ms", "20", "--request-timeout-ms", "2000"));
        cmd.addAll(extraArgs);
        Process p = new ProcessBuilder(cmd)
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        procs.put(id, p);
    }

    /** SIGKILL: a process crash (files survive, page cache survives; not a power cut). */
    void kill(String id) throws InterruptedException {
        Process p = procs.remove(id);
        if (p == null) return;
        p.destroyForcibly();
        p.waitFor(10, TimeUnit.SECONDS);
    }

    List<String> endpoints() {
        return ids.stream().map(id -> id + "=127.0.0.1:" + clientPorts.get(id)).toList();
    }

    QuorumClient client(String clientId) {
        return new QuorumClient(endpoints(), clientId, Duration.ofSeconds(10), Duration.ofSeconds(3));
    }

    QuorumClient client(String clientId, Duration deadline) {
        return new QuorumClient(endpoints(), clientId, deadline, Duration.ofSeconds(2));
    }

    /** Waits until a live node reports LEADER in the highest term any live node reports. */
    String awaitLeader(Duration timeout) throws InterruptedException {
        long end = System.nanoTime() + timeout.toNanos();
        try (QuorumClient c = client("observer")) {
            while (System.nanoTime() < end) {
                Map<String, NodeStatus> st = c.statuses();
                long maxTerm = st.values().stream().filter(s -> s != null).mapToLong(NodeStatus::getTerm).max().orElse(-1);
                for (var e : st.entrySet())
                    if (e.getValue() != null && e.getValue().getRole().equals("LEADER") && e.getValue().getTerm() == maxTerm && procs.containsKey(e.getKey()))
                        return e.getKey();
                Thread.sleep(50);
            }
        }
        throw new AssertionError("no leader within " + timeout + "\n" + logs());
    }

    Map<String, NodeStatus> statuses() {
        try (QuorumClient c = client("observer")) { return c.statuses(); }
    }

    String logs() {
        StringBuilder sb = new StringBuilder();
        for (String id : ids) {
            try {
                List<String> lines = Files.readAllLines(dir.resolve(id + ".log"));
                sb.append("--- ").append(id).append(" (last 15 lines)\n");
                lines.subList(Math.max(0, lines.size() - 15), lines.size()).forEach(l -> sb.append(l).append('\n'));
            } catch (IOException e) {
                sb.append("--- ").append(id).append(": no log\n");
            }
        }
        return sb.toString();
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); }
    }

    @Override public void close() throws InterruptedException {
        for (String id : new ArrayList<>(procs.keySet())) kill(id);
    }
}
