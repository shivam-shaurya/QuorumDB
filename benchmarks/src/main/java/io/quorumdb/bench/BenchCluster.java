package io.quorumdb.bench;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.ObserveGrpc;
import io.quorumdb.contracts.observe.TelemetryRequest;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * N real node JVMs on localhost (production defaults: tick 50 ms, request timeout 5 s), each with its own
 * data directory. Crashes are SIGKILL. Logs go to dir/&lt;id&gt;.log.
 */
final class BenchCluster implements AutoCloseable {
    final Path dir;
    final List<String> ids = new ArrayList<>();
    private final Map<String, Integer> clientPorts = new LinkedHashMap<>();
    private final Map<String, Integer> peerPorts = new LinkedHashMap<>();
    private final Map<String, Process> procs = new LinkedHashMap<>();
    private final Map<String, ManagedChannel> observe = new LinkedHashMap<>();

    private final List<String> nodeArgs;

    /** @param nodeArgs extra node flags, e.g. {@code --max-batch 1} */
    BenchCluster(Path dir, int n, List<String> nodeArgs) throws IOException {
        this.dir = dir;
        this.nodeArgs = List.copyOf(nodeArgs);
        for (int i = 1; i <= n; i++) {
            String id = "n" + i;
            ids.add(id);
            clientPorts.put(id, freePort());
            peerPorts.put(id, freePort());
            observe.put(id, Grpc.newChannelBuilder("127.0.0.1:" + clientPorts.get(id), InsecureChannelCredentials.create()).build());
        }
        for (String id : ids) start(id);
    }

    void start(String id) throws IOException {
        StringBuilder peers = new StringBuilder();
        for (String p : ids) if (!p.equals(id)) peers.append(peers.isEmpty() ? "" : ",").append(p).append("=127.0.0.1:").append(peerPorts.get(p));
        List<String> cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-cp", System.getProperty("java.class.path"), "io.quorumdb.node.Main",
                "--id", id, "--data-dir", dir.resolve(id).toString(),
                "--client-port", clientPorts.get(id).toString(), "--peer-port", peerPorts.get(id).toString()));
        if (!peers.isEmpty()) cmd.addAll(List.of("--peers", peers.toString()));
        cmd.addAll(nodeArgs);
        procs.put(id, new ProcessBuilder(cmd).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve(id + ".log").toFile())).start());
    }

    void kill(String id) throws InterruptedException {
        Process p = procs.remove(id);
        if (p == null) return;
        p.destroyForcibly();
        p.waitFor(10, TimeUnit.SECONDS);
    }

    boolean running(String id) { return procs.containsKey(id); }

    Process process(String id) { return procs.get(id); }

    List<String> endpoints() { return ids.stream().map(id -> id + "=127.0.0.1:" + clientPorts.get(id)).toList(); }

    QuorumClient client(String clientId) {
        return new QuorumClient(endpoints(), clientId, Duration.ofSeconds(10), Duration.ofSeconds(3));
    }

    /** The live node reporting LEADER in the highest reported term, or null. */
    String leader(QuorumClient c) {
        Map<String, NodeStatus> st = c.statuses();
        long maxTerm = st.values().stream().filter(s -> s != null).mapToLong(NodeStatus::getTerm).max().orElse(-1);
        for (var e : st.entrySet())
            if (e.getValue() != null && e.getValue().getRole().equals("LEADER") && e.getValue().getTerm() == maxTerm && running(e.getKey()))
                return e.getKey();
        return null;
    }

    String awaitLeader(QuorumClient c, Duration timeout) throws InterruptedException {
        long end = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < end) {
            String l = leader(c);
            if (l != null) return l;
            Thread.sleep(10);
        }
        throw new IllegalStateException("no leader within " + timeout + " (see node logs in " + dir + ")");
    }

    NodeTelemetry telemetry(String id) {
        return ObserveGrpc.newBlockingStub(observe.get(id)).withDeadlineAfter(2, TimeUnit.SECONDS)
                .telemetry(TelemetryRequest.newBuilder().setAfterEventSeq(Long.MAX_VALUE).build());
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); }
    }

    @Override public void close() throws InterruptedException {
        for (String id : new ArrayList<>(procs.keySet())) kill(id);
        observe.values().forEach(ManagedChannel::shutdownNow);
    }
}
