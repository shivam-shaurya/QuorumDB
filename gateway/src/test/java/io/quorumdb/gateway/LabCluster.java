package io.quorumdb.gateway;

import io.quorumdb.node.Main;
import io.quorumdb.node.Supervisor;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** Three node JVMs, each started by its own Supervisor JVM, with admin ports and a token: the Compose layout on localhost. */
final class LabCluster implements AutoCloseable {
    static final String TOKEN = "lab-test-token-0123456789";
    final Path dir;
    final Map<String, int[]> ports = new LinkedHashMap<>(); // id -> client, peer, admin, control
    private final List<Process> supervisors = new ArrayList<>();

    LabCluster(Path dir, int snapshotEvery) throws IOException {
        this.dir = dir;
        for (int i = 1; i <= 3; i++) ports.put("n" + i, new int[] {freePort(), freePort(), freePort(), freePort()});
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString(), cp = System.getProperty("java.class.path");
        for (String id : ports.keySet()) {
            StringBuilder peers = new StringBuilder();
            for (String p : ports.keySet()) if (!p.equals(id)) peers.append(peers.isEmpty() ? "" : ",").append(p).append("=127.0.0.1:").append(ports.get(p)[1]);
            int[] pt = ports.get(id);
            ProcessBuilder pb = new ProcessBuilder(java, "-Xmx96m", "-cp", cp, Supervisor.class.getName(),
                    java, "-Xmx256m", "-cp", cp, Main.class.getName(), "--id", id, "--data-dir", dir.resolve(id).toString(),
                    "--client-port", "" + pt[0], "--peer-port", "" + pt[1], "--admin-port", "" + pt[2], "--peers", peers.toString(),
                    "--tick-ms", "20", "--request-timeout-ms", "2000", "--snapshot-every", "" + snapshotEvery)
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve(id + ".log").toFile()));
            pb.environment().put("QUORUMDB_ADMIN_TOKEN", TOKEN);
            pb.environment().put("QUORUMDB_SUPERVISOR_PORT", "" + pt[3]);
            supervisors.add(pb.start());
        }
    }

    GatewayConfig gatewayConfig(int rateLimit) {
        Map<String, String> nodes = new LinkedHashMap<>(), admin = new LinkedHashMap<>(), sup = new LinkedHashMap<>();
        ports.forEach((id, p) -> {
            nodes.put(id, "127.0.0.1:" + p[0]);
            admin.put(id, "127.0.0.1:" + p[2]);
            sup.put(id, "http://127.0.0.1:" + p[3]);
        });
        return new GatewayConfig(0, nodes, admin, sup, Optional.of(TOKEN), Optional.empty(), rateLimit);
    }

    String logs() {
        StringBuilder sb = new StringBuilder();
        for (String id : ports.keySet()) {
            try {
                List<String> lines = Files.readAllLines(dir.resolve(id + ".log"));
                sb.append("--- ").append(id).append('\n');
                lines.subList(Math.max(0, lines.size() - 25), lines.size()).forEach(l -> sb.append(l).append('\n'));
            } catch (IOException e) {
                sb.append("--- ").append(id).append(": no log\n");
            }
        }
        return sb.toString();
    }

    private static int freePort() throws IOException { try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); } }

    @Override public void close() throws InterruptedException {
        for (Process p : supervisors) p.destroy(); // SIGTERM: each supervisor stops its node gracefully
        for (Process p : supervisors) if (!p.waitFor(15, TimeUnit.SECONDS)) p.destroyForcibly();
    }
}
