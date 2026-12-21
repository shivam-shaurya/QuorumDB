package io.quorumdb.gateway;

import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * the REST API and all six guided experiments, end to end, against three real supervised node
 * processes. Every assertion is on what the HTTP API reports from the real cluster.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class GatewayLabTest {
    LabCluster cluster;
    Gateway gateway;
    final HttpClient http = HttpClient.newHttpClient();

    @BeforeAll void start(@TempDir Path dir) throws Exception {
        cluster = new LabCluster(dir, 50);
        gateway = new Gateway(cluster.gatewayConfig(1000)).start();
        long end = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < end && get("/api/v1/ready").statusCode() != 200) Thread.sleep(200);
        assertEquals(200, get("/api/v1/ready").statusCode(), cluster.logs());
    }

    @AfterAll void stop() throws Exception {
        if (gateway != null) gateway.close();
        if (cluster != null) cluster.close();
    }

    HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gateway.port() + path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> post(String path, String body, String token) throws Exception {
        var b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gateway.port() + path)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (token != null) b.header("Authorization", "Bearer " + token);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    static JsonObject json(HttpResponse<String> r) { return JsonParser.parseString(r.body()).getAsJsonObject(); }

    @Test @Order(1)
    void commandsMapOutcomesToHttpStatus() throws Exception {
        var put = post("/api/v1/commands", "{\"op\":\"PUT\",\"key\":\"config:checkout_enabled\",\"value\":\"true\",\"clientId\":\"t1\",\"requestId\":1}", null);
        assertEquals(200, put.statusCode(), put.body());
        JsonObject r = json(put);
        assertEquals("COMMITTED", r.get("outcome").getAsString());
        assertEquals("written", r.getAsJsonObject("result").get("type").getAsString());
        long version = r.getAsJsonObject("result").get("version").getAsLong();

        var retry = post("/api/v1/commands", "{\"op\":\"PUT\",\"key\":\"config:checkout_enabled\",\"value\":\"true\",\"clientId\":\"t1\",\"requestId\":1}", null);
        assertEquals(version, json(retry).getAsJsonObject("result").get("version").getAsLong(), "retry returns the original result");
        var conflict = post("/api/v1/commands", "{\"op\":\"PUT\",\"key\":\"config:checkout_enabled\",\"value\":\"false\",\"clientId\":\"t1\",\"requestId\":1}", null);
        assertEquals(409, conflict.statusCode());
        var cas = post("/api/v1/commands", "{\"op\":\"CAS\",\"key\":\"config:checkout_enabled\",\"value\":\"x\",\"expectedVersion\":" + (version + 1000) + "}", null);
        assertEquals(200, cas.statusCode(), "a CAS mismatch is a committed result");
        assertEquals("cas_mismatch", json(cas).getAsJsonObject("result").get("type").getAsString());
        var read = post("/api/v1/commands", "{\"op\":\"GET\",\"key\":\"config:checkout_enabled\"}", null);
        assertEquals("true", json(read).getAsJsonObject("result").get("value").getAsString());

        assertEquals(400, post("/api/v1/commands", "{\"op\":\"PUT\",\"key\":\"../etc/passwd\",\"value\":\"x\"}", null).statusCode());
        assertEquals(400, post("/api/v1/commands", "{not json", null).statusCode());
        assertEquals(400, post("/api/v1/commands", "{\"op\":\"CAS\",\"key\":\"a\",\"value\":\"x\"}", null).statusCode(), "CAS needs an expectation");
        assertEquals(400, post("/api/v1/commands", "{\"op\":\"PUT\",\"key\":\"a\",\"value\":\"" + "x".repeat(2000) + "\"}", null).statusCode(), "demo value limit");
    }

    @Test @Order(2)
    void observationEndpointsReportRealNodeState() throws Exception {
        Thread.sleep(1200); // two telemetry polls
        JsonObject c = json(get("/api/v1/cluster"));
        assertEquals(3, c.getAsJsonArray("nodes").size());
        assertEquals(1, c.getAsJsonArray("reportedLeaders").size(), c.toString());
        assertTrue(c.getAsJsonObject("lab").get("enabled").getAsBoolean());
        JsonObject n1 = c.getAsJsonArray("nodes").get(0).getAsJsonObject();
        assertEquals("RUNNING", n1.getAsJsonObject("process").get("state").getAsString(), "supervisor process state is shown");

        var log = get("/api/v1/nodes/n1/log?limit=500");
        assertEquals(200, log.statusCode());
        JsonArray entries = json(log).getAsJsonArray("entries");
        assertTrue(entries.size() >= 1 && entries.size() <= 200);
        assertFalse(log.body().contains("\"value\""), "values are never exposed");
        assertEquals(404, get("/api/v1/nodes/evil.example:22/log").statusCode(), "only configured node ids");

        JsonObject storage = json(get("/api/v1/storage")).getAsJsonArray("nodes").get(0).getAsJsonObject();
        assertTrue(storage.getAsJsonObject("io").get("fsyncs").getAsLong() > 0);
        JsonObject metrics = json(get("/api/v1/metrics-summary"));
        assertTrue(metrics.getAsJsonObject("totalsSinceStart").get("COMMITTED").getAsLong() >= 4);
        assertTrue(get("/api/v1/events?after=0").body().contains("\"STARTED\""));
        assertEquals(404, get("/../../etc/passwd").statusCode());
    }

    @Test @Order(3)
    void experimentsNeedTheTokenAndOneRunsAtATime() throws Exception {
        assertEquals(401, post("/api/v1/demo/scenarios/concurrent-cas", "", null).statusCode());
        assertEquals(401, post("/api/v1/demo/scenarios/concurrent-cas", "", "wrong-token-0123456789").statusCode());
        assertEquals(404, post("/api/v1/demo/scenarios/rm-rf", "", LabCluster.TOKEN).statusCode(), "allowlisted scenarios only");
        var first = post("/api/v1/demo/scenarios/concurrent-cas", "", LabCluster.TOKEN);
        assertEquals(202, first.statusCode(), first.body());
        assertEquals(409, post("/api/v1/demo/scenarios/full-restart", "", LabCluster.TOKEN).statusCode(), "exclusive lease");
        assertEquals("PASSED", awaitRun(json(first).get("runId").getAsString()).get("status").getAsString());
    }

    @Test @Order(4)
    void rateLimitReturns429WithoutSending() throws Exception {
        try (Gateway slow = new Gateway(cluster.gatewayConfig(1)).start()) {
            int limited = 0;
            for (int i = 0; i < 6; i++) {
                var r = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + slow.port() + "/api/v1/commands"))
                        .POST(HttpRequest.BodyPublishers.ofString("{\"op\":\"GET\",\"key\":\"config:x\"}")).build(), HttpResponse.BodyHandlers.ofString());
                if (r.statusCode() == 429) limited++;
            }
            assertTrue(limited >= 3, "burst of 2 at 1/s: " + limited + " limited");
        }
    }

    static Stream<String> scenarios() { return Lab.SCENARIOS.stream().map(Lab.Scenario::id); }

    /** A restarted container can come back on another IP while the old one now belongs to a different node. */
    @Test @Order(5)
    void telemetryRefusesAnswersFromAnotherNodeAtAStaleAddress() {
        GatewayConfig real = cluster.gatewayConfig(1000);
        var swapped = new java.util.LinkedHashMap<>(real.nodes());
        swapped.put("n1", real.nodes().get("n2")); // n1's address now reaches n2
        GatewayConfig stale = new GatewayConfig(real.port(), swapped, real.adminNodes(), real.supervisors(), real.adminToken(),
                real.webDir(), real.rateLimitPerSecond());
        try (Telemetry t = new Telemetry(stale)) {
            assertEquals("n2", t.fetch("n2").getStatus().getId());
            var e = assertThrows(IllegalStateException.class, () -> t.fetch("n1"));
            assertTrue(e.getMessage().contains("answered as n2"), e.getMessage());
            assertThrows(IllegalStateException.class, () -> t.log("n1", 0, 10));
        }
    }

    @ParameterizedTest(name = "{0}") @Order(6)
    @MethodSource("scenarios")
    void guidedExperimentPassesOnTheRealCluster(String scenario) throws Exception {
        var r = post("/api/v1/demo/scenarios/" + scenario, "", LabCluster.TOKEN);
        assertEquals(202, r.statusCode(), r.body());
        JsonObject run = awaitRun(json(r).get("runId").getAsString());
        System.out.println("=== " + scenario + " -> " + run.get("status").getAsString());
        for (var s : run.getAsJsonArray("steps")) {
            JsonObject st = s.getAsJsonObject();
            String ok = st.get("ok").isJsonNull() ? "info" : st.get("ok").getAsBoolean() ? "ok" : "FAIL";
            System.out.println("  [" + ok + "] " + st.get("name").getAsString() + " :: " + st.get("observed").getAsString());
        }
        assertEquals("PASSED", run.get("status").getAsString(), run + "\n" + cluster.logs());
    }

    JsonObject awaitRun(String runId) throws Exception {
        long end = System.currentTimeMillis() + 180_000;
        JsonObject run;
        do {
            Thread.sleep(250);
            run = json(get("/api/v1/demo/runs/" + runId));
        } while (run.get("status").getAsString().equals("RUNNING") && System.currentTimeMillis() < end);
        return run;
    }
}
