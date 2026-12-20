package io.quorumdb.node;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.quorumdb.client.Outcome;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.admin.IsolationRequest;
import io.quorumdb.contracts.admin.NodeAdminGrpc;
import io.quorumdb.contracts.observe.LogRequest;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.ObserveGrpc;
import io.quorumdb.contracts.observe.TelemetryRequest;
import io.quorumdb.kv.Command.Put;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** M5: a single-node cluster under a real Supervisor process; telemetry and the admin fault switch. */
class SupervisorAndTelemetryTest {
    static final String TOKEN = "test-token-0123456789";
    @TempDir Path dir;
    Process supervisor;
    final HttpClient http = HttpClient.newHttpClient();
    int clientPort, adminPort, controlPort;

    @AfterEach void stop() throws Exception {
        if (supervisor != null) {
            supervisor.destroy(); // SIGTERM: the supervisor stops its child gracefully
            if (!supervisor.waitFor(15, TimeUnit.SECONDS)) supervisor.destroyForcibly();
        }
    }

    static int freePort() throws Exception { try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); } }

    void startSupervisor(String maxDownSeconds) throws Exception {
        clientPort = freePort(); adminPort = freePort(); controlPort = freePort();
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString(), cp = System.getProperty("java.class.path");
        List<String> cmd = new ArrayList<>(List.of(java, "-Xmx128m", "-cp", cp, Supervisor.class.getName(),
                java, "-Xmx256m", "-cp", cp, Main.class.getName(), "--id", "solo", "--data-dir", dir.resolve("solo").toString(),
                "--client-port", "" + clientPort, "--peer-port", "" + freePort(), "--admin-port", "" + adminPort,
                "--tick-ms", "20", "--snapshot-every", "5"));
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(dir.resolve("supervisor.log").toFile());
        pb.environment().put("QUORUMDB_ADMIN_TOKEN", TOKEN);
        pb.environment().put("QUORUMDB_SUPERVISOR_PORT", "" + controlPort);
        pb.environment().put("QUORUMDB_MAX_DOWN_SECONDS", maxDownSeconds);
        supervisor = pb.start();
        assertTrue(await(() -> health().contains("\"RUNNING\""), 10_000), log());
    }

    String health() {
        try {
            return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + controlPort + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
        } catch (Exception e) {
            return "unreachable";
        }
    }

    int control(String action, String token) throws Exception {
        var b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + controlPort + "/v1/" + action)).POST(HttpRequest.BodyPublishers.noBody());
        if (token != null) b.header("Authorization", "Bearer " + token);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    QuorumClient client() {
        return new QuorumClient(List.of("solo=127.0.0.1:" + clientPort), "t", Duration.ofSeconds(5), Duration.ofSeconds(2));
    }

    boolean committedPut(QuorumClient c, String key) {
        return c.submit(new Put(c.nextId(), key, "v".getBytes(UTF_8))) instanceof Outcome.Committed;
    }

    static boolean await(BooleanSupplier cond, long ms) throws InterruptedException {
        long end = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < end) { if (cond.getAsBoolean()) return true; Thread.sleep(100); }
        return cond.getAsBoolean();
    }

    String log() {
        try { return java.nio.file.Files.readString(dir.resolve("supervisor.log")); } catch (Exception e) { return "no log"; }
    }

    @Test
    void killIsARealCrashAndStartRecoversFromDisk() throws Exception {
        startSupervisor("120");
        try (QuorumClient c = client()) {
            assertTrue(await(() -> committedPut(c, "config:a"), 10_000), log());
            assertEquals(401, control("kill", null), "no token");
            assertEquals(401, control("kill", "wrong-token-0123456789"));
            assertEquals(200, control("kill", TOKEN));
            assertTrue(health().contains("STOPPED_BY_OPERATOR"));
            assertNull(c.statuses().get("solo"), "node process is gone, its port is closed");
            Thread.sleep(1500);
            assertTrue(health().contains("STOPPED_BY_OPERATOR"), "an operator stop is not auto-restarted");
            assertEquals(200, control("start", TOKEN));
            assertTrue(await(() -> committedPut(c, "config:b"), 15_000), log());
        }
        assertTrue(log().contains("operator kill: SIGKILL"));
    }

    @Test
    void childThatDiesByItselfIsRestartedAndAForgottenStopHeals() throws Exception {
        startSupervisor("3");
        long pid = Long.parseLong(health().replaceAll(".*\"pid\":(\\d+).*", "$1"));
        ProcessHandle.of(pid).orElseThrow().destroyForcibly(); // e.g. fail-closed exit or OOM kill
        assertTrue(await(() -> health().contains("\"restarts\":1") && health().contains("RUNNING"), 10_000), health());
        assertEquals(200, control("kill", TOKEN));
        assertTrue(await(() -> health().contains("RUNNING"), 10_000), "watchdog starts it again after max down: " + health());
    }

    @Test
    void telemetryLogSliceAndIsolationSwitch() throws Exception {
        startSupervisor("120");
        ManagedChannel ch = Grpc.newChannelBuilder("127.0.0.1:" + clientPort, InsecureChannelCredentials.create()).build();
        ManagedChannel adm = Grpc.newChannelBuilder("127.0.0.1:" + adminPort, InsecureChannelCredentials.create()).build();
        try (QuorumClient c = client()) {
            assertTrue(await(() -> committedPut(c, "config:x"), 10_000), log());
            for (int i = 0; i < 6; i++) assertTrue(committedPut(c, "inventory:k" + i));
            var observe = ObserveGrpc.newBlockingStub(ch).withDeadlineAfter(2, TimeUnit.SECONDS);
            NodeTelemetry t = observe.telemetry(TelemetryRequest.getDefaultInstance());
            assertEquals("LEADER", t.getStatus().getRole());
            assertTrue(t.getStorage().getFsyncs() >= 7, "every append was forced: " + t.getStorage());
            assertTrue(t.getStorage().getSnapshotsTaken() >= 1 && t.getStatus().getSnapshotIndex() >= 5, "snapshot every 5: " + t.getStorage());
            assertEquals(7, t.getStorage().getKeys());
            assertTrue(t.getEventsList().stream().anyMatch(e -> e.getType().equals("STARTED")));
            assertTrue(t.getEventsList().stream().anyMatch(e -> e.getType().equals("SNAPSHOT")));
            long lastSeq = t.getEvents(t.getEventsCount() - 1).getSeq();
            assertEquals(0, observe.telemetry(TelemetryRequest.newBuilder().setAfterEventSeq(lastSeq).build()).getEventsCount(), "cursor works");

            var slice = observe.log(LogRequest.newBuilder().setLimit(1000).build());
            assertEquals(slice.getSnapshotIndex() + 1, slice.getFirstAvailable());
            assertTrue(slice.getEntriesCount() >= 1 && slice.getEntriesCount() <= 200);
            var lastEntry = slice.getEntries(slice.getEntriesCount() - 1);
            assertEquals("PUT", lastEntry.getType());
            assertEquals("inventory:k5", lastEntry.getKey());
            assertEquals(1, lastEntry.getValueBytes(), "size only, never the value");

            var admin = NodeAdminGrpc.newBlockingStub(adm).withDeadlineAfter(2, TimeUnit.SECONDS);
            var noAuth = assertThrows(StatusRuntimeException.class, () -> admin.setIsolation(IsolationRequest.newBuilder().setIsolated(true).setTtlSeconds(5).build()));
            assertEquals(io.grpc.Status.Code.UNAUTHENTICATED, noAuth.getStatus().getCode());
            Metadata md = new Metadata();
            md.put(NodeServer.TokenCheck.AUTH, "Bearer " + TOKEN);
            var authed = admin.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md));
            assertThrows(StatusRuntimeException.class, () -> authed.setIsolation(IsolationRequest.newBuilder().setIsolated(true).setTtlSeconds(0).build()), "ttl required");
            assertTrue(authed.setIsolation(IsolationRequest.newBuilder().setIsolated(true).setTtlSeconds(2).build()).getIsolated());
            assertTrue(observe.telemetry(TelemetryRequest.getDefaultInstance()).getIsolated());
            assertTrue(await(() -> !ObserveGrpc.newBlockingStub(ch).telemetry(TelemetryRequest.getDefaultInstance()).getIsolated(), 5_000), "TTL heals by itself");
            assertTrue(ObserveGrpc.newBlockingStub(ch).telemetry(TelemetryRequest.getDefaultInstance()).getEventsList().stream()
                    .filter(e -> e.getType().equals("ISOLATION")).count() >= 2, "ON and OFF events");
        } finally {
            ch.shutdownNow();
            adm.shutdownNow();
        }
    }
}
