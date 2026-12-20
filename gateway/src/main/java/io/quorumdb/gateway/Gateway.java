package io.quorumdb.gateway;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.quorumdb.client.Outcome;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.contracts.observe.LogEntryInfo;
import io.quorumdb.contracts.observe.LogSlice;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.StorageStats;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Result;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/**
 * REST API v1 and static console (ADR 0014). The gateway routes commands through the same client the CLI
 * uses and reports exactly what the cluster replied; it is not a consensus authority and keeps no KV
 * state. It is a single point of failure for the demo (documented), not for the database.
 *
 * <p>HTTP mapping: committed result → 200 (a CAS mismatch is a committed result, still 200);
 * request_conflict → 409; invalid input → 400; demo rate limit → 429; definitively not executed → 503;
 * outcome unknown → 504.
 */
public final class Gateway implements AutoCloseable {
    static final int MAX_BODY_BYTES = 16 * 1024;
    static final int DEMO_MAX_VALUE_BYTES = 1024;
    static final Pattern DEMO_KEY = Pattern.compile("[A-Za-z0-9_.:\\-]{1,128}");
    static final Pattern CLIENT_ID = Pattern.compile("[A-Za-z0-9_.:\\-]{1,64}");

    private final GatewayConfig config;
    private final Telemetry telemetry;
    private final Lab lab;
    private final Metrics metrics = new Metrics();
    private final RateLimiter limiter;
    private final QuorumClient client;
    private final Gson gson = new GsonBuilder().serializeNulls().disableHtmlEscaping().create();
    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(16);

    public Gateway(GatewayConfig config) throws IOException {
        this.config = config;
        this.telemetry = new Telemetry(config);
        this.lab = new Lab(config, telemetry);
        this.limiter = new RateLimiter(config.rateLimitPerSecond());
        this.client = new QuorumClient(config.nodes().entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).toList(),
                "gateway", Duration.ofSeconds(5), Duration.ofSeconds(2));
        this.server = HttpServer.create(new InetSocketAddress(config.port()), 64);
        server.setExecutor(executor);
        server.createContext("/", this::handle);
    }

    public Gateway start() {
        telemetry.start();
        server.start();
        log("gateway listening on " + server.getAddress().getPort() + " " + config);
        return this;
    }

    public int port() { return server.getAddress().getPort(); }

    // ---------------------------------------------------------------- routing

    private void handle(HttpExchange ex) throws IOException {
        try (ex) {
            String path = ex.getRequestURI().getPath(), method = ex.getRequestMethod();
            if (!path.startsWith("/api/")) {
                serveStatic(ex, path);
                return;
            }
            String[] seg = path.substring(1).split("/");
            if (seg.length < 3 || !seg[1].equals("v1")) { json(ex, 404, error("unknown API path")); return; }
            switch (method + " " + seg[2]) {
                case "GET health" -> json(ex, 200, Map.of("status", "UP", "meaning", "gateway process is running; says nothing about quorum"));
                case "GET ready" -> ready(ex);
                case "GET cluster" -> json(ex, 200, cluster());
                case "GET storage" -> json(ex, 200, storage());
                case "GET metrics-summary" -> json(ex, 200, metrics.summary());
                case "GET events" -> events(ex);
                case "GET nodes" -> nodeLog(ex, seg);
                case "POST commands" -> command(ex);
                case "GET demo", "POST demo" -> demo(ex, method, seg);
                default -> json(ex, 404, error("unknown API path"));
            }
        } catch (RuntimeException e) {
            log("request failed: " + e);
            try { json(ex, 500, error("internal error: " + e.getClass().getSimpleName())); } catch (IOException ignored) { }
        }
    }

    // ---------------------------------------------------------------- commands

    private void command(HttpExchange ex) throws IOException {
        JsonObject body;
        try {
            body = readJson(ex);
        } catch (IllegalArgumentException e) {
            json(ex, 400, error(e.getMessage()));
            return;
        }
        Command.ClientCommand cmd;
        String clientId;
        long requestId;
        try {
            clientId = optString(body, "clientId").orElse("web-" + UUID.randomUUID().toString().substring(0, 8));
            if (!CLIENT_ID.matcher(clientId).matches()) throw new IllegalArgumentException("clientId must match " + CLIENT_ID);
            requestId = body.has("requestId") && !body.get("requestId").isJsonNull() ? body.get("requestId").getAsLong() : 0;
            String op = optString(body, "op").orElseThrow(() -> new IllegalArgumentException("op is required"));
            String key = optString(body, "key").orElseThrow(() -> new IllegalArgumentException("key is required"));
            if (!DEMO_KEY.matcher(key).matches()) throw new IllegalArgumentException("demo keys must match " + DEMO_KEY + " (use fictional keys like config:checkout_enabled)");
            var id = new Command.RequestId(clientId, requestId);
            cmd = switch (op.toUpperCase()) {
                case "PUT" -> new Command.Put(id, key, value(body));
                case "GET" -> new Command.Get(id, key);
                case "DELETE" -> new Command.Delete(id, key);
                case "CAS" -> {
                    boolean absent = body.has("expectAbsent") && body.get("expectAbsent").getAsBoolean();
                    boolean hasVersion = body.has("expectedVersion") && !body.get("expectedVersion").isJsonNull();
                    if (absent == hasVersion) throw new IllegalArgumentException("CAS needs exactly one of expectAbsent=true or expectedVersion");
                    yield new Command.Cas(id, key, absent ? OptionalLong.empty() : OptionalLong.of(body.get("expectedVersion").getAsLong()), value(body));
                }
                default -> throw new IllegalArgumentException("op must be PUT, GET, DELETE or CAS");
            };
        } catch (IllegalArgumentException | IllegalStateException | UnsupportedOperationException | ClassCastException e) {
            json(ex, 400, error(e.getMessage()));
            return;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("clientId", clientId);
        out.put("requestId", requestId);
        if (!limiter.tryAcquire()) {
            metrics.record("RATE_LIMITED", 0);
            out.put("outcome", "RATE_LIMITED");
            out.put("message", "demo rate limit (" + config.rateLimitPerSecond() + " commands/s); nothing was sent");
            json(ex, 429, out);
            return;
        }
        long t0 = System.nanoTime();
        Outcome o = client.submit(cmd);
        long took = System.nanoTime() - t0;
        out.put("latencyMs", took / 1_000_000.0);
        int status;
        switch (o) {
            case Outcome.Committed c -> {
                out.put("outcome", "COMMITTED");
                out.put("result", resultJson(c.result()));
                out.put("logIndex", c.logIndex());
                out.put("node", c.node());
                status = c.result() instanceof Result.RequestConflict ? 409 : 200;
            }
            case Outcome.Unknown u -> {
                out.put("outcome", "UNKNOWN");
                out.put("message", "the command may or may not have been applied; retry with the same clientId and requestId to find out (" + u.reason() + ")");
                status = 504;
            }
            case Outcome.Failed f -> {
                out.put("outcome", "NOT_EXECUTED");
                out.put("message", f.reason());
                status = f.reason().contains("INVALID_ARGUMENT") ? 400 : 503;
            }
        }
        metrics.record((String) out.get("outcome"), took);
        json(ex, status, out);
    }

    private static byte[] value(JsonObject body) {
        String v = optString(body, "value").orElseThrow(() -> new IllegalArgumentException("value is required"));
        byte[] b = v.getBytes(StandardCharsets.UTF_8);
        if (b.length > DEMO_MAX_VALUE_BYTES) throw new IllegalArgumentException("demo values are limited to " + DEMO_MAX_VALUE_BYTES + " UTF-8 bytes");
        return b;
    }

    static Map<String, Object> resultJson(Result r) {
        Map<String, Object> m = new LinkedHashMap<>();
        switch (r) {
            case Result.Written w -> { m.put("type", "written"); m.put("version", w.version()); }
            case Result.Found f -> { m.put("type", "found"); m.put("value", new String(f.value(), StandardCharsets.UTF_8)); m.put("version", f.version()); }
            case Result.Absent a -> m.put("type", "absent");
            case Result.Deleted d -> { m.put("type", "deleted"); m.put("previousVersion", d.previousVersion()); }
            case Result.CasMismatch c -> { m.put("type", "cas_mismatch"); m.put("currentVersion", c.currentVersion().isPresent() ? c.currentVersion().getAsLong() : null); }
            case Result.RequestConflict c -> m.put("type", "request_conflict");
            case Result.Rejected rj -> { m.put("type", "rejected"); m.put("reason", rj.reason().name()); }
            case Result.NoopApplied n -> m.put("type", "noop");
        }
        m.put("text", Result.format(r));
        return m;
    }

    // ---------------------------------------------------------------- observation

    private Map<String, Object> cluster() {
        long now = System.currentTimeMillis();
        List<Map<String, Object>> nodes = new ArrayList<>();
        List<Map<String, Object>> leaders = new ArrayList<>();
        for (Telemetry.NodeView v : telemetry.views()) {
            Map<String, Object> n = new LinkedHashMap<>();
            n.put("id", v.id());
            n.put("reachable", v.reachable());
            n.put("lastOkMs", v.lastOkMs() == 0 ? null : v.lastOkMs());
            n.put("ageMs", v.lastOkMs() == 0 ? null : now - v.lastOkMs());
            n.put("stale", v.lastOkMs() == 0 || now - v.lastOkMs() > Telemetry.STALE_MS);
            n.put("error", v.error());
            n.put("process", v.process() == null ? null : JsonParser.parseString(v.process()));
            NodeTelemetry t = v.telemetry();
            if (t != null) {
                NodeStatus s = t.getStatus();
                n.put("role", s.getRole());
                n.put("term", s.getTerm());
                n.put("leaderHint", s.getLeaderHint().isEmpty() ? null : s.getLeaderHint());
                n.put("lastIndex", s.getLastIndex());
                n.put("commitIndex", s.getCommitIndex());
                n.put("lastApplied", s.getLastApplied());
                n.put("snapshotIndex", s.getSnapshotIndex());
                n.put("pendingRequests", s.getPendingRequests());
                n.put("isolated", t.getIsolated());
                n.put("bootId", t.getBootId());
                n.put("startedAtMs", t.getStartedAtMs());
                n.put("progress", t.getProgressList().stream().map(p -> Map.of("id", p.getId(), "matchIndex", p.getMatchIndex(), "nextIndex", p.getNextIndex())).toList());
                if (v.reachable() && s.getRole().equals("LEADER")) leaders.add(Map.of("id", v.id(), "term", s.getTerm()));
            }
            nodes.add(n);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("observedAtMs", now);
        out.put("nodes", nodes);
        out.put("reportedLeaders", leaders);
        out.put("note", "Each node's values are its own report at its last successful poll (every " + Telemetry.POLL_MS
                + " ms). Two nodes can report LEADER in different terms during a partition; reachability from the gateway does not prove quorum.");
        out.put("lab", Map.of("enabled", lab.enabled(), "running", lab.current().map(r -> r.id).orElse("")));
        return out;
    }

    private void ready(HttpExchange ex) throws IOException {
        List<Telemetry.NodeView> views = telemetry.views();
        long reachable = views.stream().filter(Telemetry.NodeView::reachable).count();
        Optional<Telemetry.NodeView> leader = views.stream().filter(v -> v.reachable() && v.telemetry() != null
                && v.telemetry().getStatus().getRole().equals("LEADER")).findFirst();
        boolean ok = leader.isPresent() && reachable > views.size() / 2;
        json(ex, ok ? 200 : 503, Map.of("ready", ok, "reachableNodes", reachable, "reportedLeader", leader.map(Telemetry.NodeView::id).orElse(""),
                "meaning", "observed: a node reports LEADER and a majority answers telemetry; not a proof that writes will commit"));
    }

    private Map<String, Object> storage() {
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (Telemetry.NodeView v : telemetry.views()) {
            Map<String, Object> n = new LinkedHashMap<>();
            n.put("id", v.id());
            n.put("reachable", v.reachable());
            n.put("ageMs", v.lastOkMs() == 0 ? null : System.currentTimeMillis() - v.lastOkMs());
            if (v.telemetry() != null) {
                StorageStats s = v.telemetry().getStorage();
                NodeStatus st = v.telemetry().getStatus();
                n.put("disk", Map.of("logBytes", s.getLogBytes(), "logFirstIndex", s.getLogFirstIndex(), "lastIndex", st.getLastIndex(),
                        "snapshotIndex", st.getSnapshotIndex(), "snapshotTerm", s.getSnapshotTerm(), "snapshotBytes", s.getSnapshotBytes()));
                n.put("io", Map.of("logAppends", s.getLogAppends(), "fsyncs", s.getFsyncs(), "fsyncAvgMicros", s.getFsyncAvgMicros(),
                        "fsyncMaxMicros", s.getFsyncMaxMicros(), "fsyncLastMicros", s.getFsyncLastMicros(), "hardStateWrites", s.getHardstateWrites()));
                n.put("lifecycle", Map.of("recoveredEntries", s.getRecoveredEntries(), "recoveryTruncatedBytes", s.getRecoveryTruncatedBytes(),
                        "openMillis", s.getOpenMillis(), "snapshotsTaken", s.getSnapshotsTaken(), "snapshotsInstalled", s.getSnapshotsInstalled(),
                        "lastSnapshotMillis", s.getLastSnapshotMillis(), "truncations", s.getTruncations(), "truncatedEntries", s.getTruncatedEntries(),
                        "snapshotEvery", s.getSnapshotEvery()));
                n.put("memory", Map.of("keys", s.getKeys(), "dedupEntries", s.getDedupEntries(),
                        "note", "in-memory materialized KV map, rebuilt from snapshot + log; not a disk structure"));
            }
            nodes.add(n);
        }
        return Map.of("nodes", nodes, "note", "Counters are since each node process started; fsync figures cover raft.log only.");
    }

    private void events(HttpExchange ex) throws IOException {
        long after = queryLong(ex, "after", 0);
        var list = telemetry.eventsAfter(after, 500);
        json(ex, 200, Map.of("events", list, "next", list.isEmpty() ? Math.max(after, 0) : list.get(list.size() - 1).seq(),
                "latest", telemetry.lastEventSeq()));
    }

    private void nodeLog(HttpExchange ex, String[] seg) throws IOException {
        if (seg.length != 5 || !seg[4].equals("log")) { json(ex, 404, error("use /api/v1/nodes/{id}/log")); return; }
        String id = seg[3];
        if (!config.nodes().containsKey(id)) { json(ex, 404, error("unknown node id")); return; }
        long from = queryLong(ex, "from", 0);
        int limit = (int) Math.max(1, Math.min(200, queryLong(ex, "limit", 50)));
        LogSlice s;
        try {
            s = telemetry.log(id, from, limit);
        } catch (RuntimeException e) {
            json(ex, 503, error(id + " did not answer: " + e.getMessage()));
            return;
        }
        List<Map<String, Object>> entries = new ArrayList<>();
        for (LogEntryInfo e : s.getEntriesList()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("index", e.getIndex());
            m.put("term", e.getTerm());
            m.put("type", e.getType());
            m.put("key", e.getKey().isEmpty() ? null : e.getKey());
            m.put("request", e.getClientId().isEmpty() ? null : e.getClientId() + "/" + e.getSequence());
            m.put("valueBytes", e.getValueBytes());
            m.put("state", e.getIndex() <= s.getLastApplied() ? "applied" : e.getIndex() <= s.getCommitIndex() ? "committed" : "appended");
            entries.add(m);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("node", id);
        out.put("observedAtMs", System.currentTimeMillis());
        out.put("firstAvailable", s.getFirstAvailable());
        out.put("lastIndex", s.getLastIndex());
        out.put("commitIndex", s.getCommitIndex());
        out.put("lastApplied", s.getLastApplied());
        out.put("snapshotIndex", s.getSnapshotIndex());
        out.put("snapshotTerm", s.getSnapshotTerm());
        out.put("entries", entries);
        out.put("note", "This node's own log and its own commitIndex (which can lag the cluster). Values are redacted; entries <= snapshotIndex are compacted.");
        json(ex, 200, out);
    }

    // ---------------------------------------------------------------- experiments

    private void demo(HttpExchange ex, String method, String[] seg) throws IOException {
        String what = seg.length > 3 ? seg[3] : "";
        if (method.equals("GET") && what.equals("scenarios")) {
            json(ex, 200, Map.of("enabled", lab.enabled(), "scenarios", Lab.SCENARIOS,
                    "note", lab.enabled() ? "Running an experiment needs the admin token." : "Experiments are disabled: set QUORUMDB_ADMIN_TOKEN for the nodes and the gateway."));
            return;
        }
        if (method.equals("GET") && what.equals("runs")) {
            if (seg.length == 5) {
                var run = lab.find(seg[4]);
                if (run.isEmpty()) json(ex, 404, error("unknown run id"));
                else json(ex, 200, runJson(run.get()));
            } else {
                json(ex, 200, Map.of("runs", lab.recentRuns().stream().map(this::runJson).toList()));
            }
            return;
        }
        if (!method.equals("POST")) { json(ex, 404, error("unknown API path")); return; }
        if (!lab.enabled()) { json(ex, 403, error("experiments are disabled: QUORUMDB_ADMIN_TOKEN is not configured")); return; }
        if (!authorized(ex)) { json(ex, 401, error("admin token required (Authorization: Bearer <token>)")); return; }
        if (what.equals("heal")) {
            try {
                lab.healNow();
                json(ex, 200, Map.of("healed", true));
            } catch (IllegalStateException e) {
                json(ex, 409, error(e.getMessage()));
            } catch (Exception e) {
                json(ex, 503, error("heal failed: " + e.getMessage()));
            }
            return;
        }
        if (what.equals("scenarios") && seg.length == 5) {
            var scenario = Lab.SCENARIOS.stream().filter(s -> s.id().equals(seg[4])).findFirst();
            if (scenario.isEmpty()) { json(ex, 404, error("unknown scenario; see GET /api/v1/demo/scenarios")); return; }
            var run = lab.start(scenario.get());
            if (run.isEmpty()) json(ex, 409, error("another experiment is running (" + lab.current().map(r -> r.id).orElse("?") + "); try again when it ends"));
            else json(ex, 202, runJson(run.get()));
            return;
        }
        json(ex, 404, error("unknown API path"));
    }

    private Map<String, Object> runJson(Lab.Run r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("runId", r.id);
        m.put("scenario", r.scenario);
        m.put("title", r.title);
        m.put("status", r.status);
        m.put("startedAtMs", r.startedAt);
        m.put("endedAtMs", r.endedAt == 0 ? null : r.endedAt);
        m.put("error", r.error);
        m.put("steps", r.steps());
        return m;
    }

    private boolean authorized(HttpExchange ex) {
        String got = ex.getRequestHeaders().getFirst("Authorization");
        byte[] want = ("Bearer " + config.adminToken().orElseThrow()).getBytes(StandardCharsets.UTF_8);
        return got != null && MessageDigest.isEqual(want, got.getBytes(StandardCharsets.UTF_8));
    }

    // ---------------------------------------------------------------- static files

    private void serveStatic(HttpExchange ex, String path) throws IOException {
        if (config.webDir().isEmpty()) {
            text(ex, 404, "No web console bundled. API: /api/v1/cluster");
            return;
        }
        if (!ex.getRequestMethod().equals("GET") && !ex.getRequestMethod().equals("HEAD")) { text(ex, 405, "GET only"); return; }
        Path root = config.webDir().get().toAbsolutePath().normalize();
        Path file = root.resolve(path.substring(1)).normalize();
        if (!file.startsWith(root)) { text(ex, 404, "not found"); return; } // path traversal
        if (!Files.isRegularFile(file)) file = root.resolve("index.html"); // single-page app routes
        if (!Files.isRegularFile(file)) { text(ex, 404, "not found"); return; }
        String name = file.getFileName().toString();
        String type = name.endsWith(".html") ? "text/html; charset=utf-8" : name.endsWith(".js") ? "text/javascript; charset=utf-8"
                : name.endsWith(".css") ? "text/css; charset=utf-8" : name.endsWith(".svg") ? "image/svg+xml" : name.endsWith(".json") ? "application/json"
                : "application/octet-stream";
        byte[] body = Files.readAllBytes(file);
        securityHeaders(ex);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.getResponseHeaders().set("Cache-Control", name.endsWith(".html") ? "no-cache" : "public, max-age=31536000, immutable");
        ex.sendResponseHeaders(200, body.length);
        try (OutputStream o = ex.getResponseBody()) { o.write(body); }
    }

    // ---------------------------------------------------------------- helpers

    private static void securityHeaders(HttpExchange ex) {
        var h = ex.getResponseHeaders();
        h.set("X-Content-Type-Options", "nosniff");
        h.set("Referrer-Policy", "no-referrer");
        h.set("X-Frame-Options", "DENY");
        h.set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'");
    }

    private void json(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = gson.toJson(body).getBytes(StandardCharsets.UTF_8);
        securityHeaders(ex);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream o = ex.getResponseBody()) { o.write(bytes); }
    }

    private static void text(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        securityHeaders(ex);
        ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream o = ex.getResponseBody()) { o.write(bytes); }
    }

    private static Map<String, Object> error(String message) { return Map.of("error", message == null ? "invalid request" : message); }

    private static JsonObject readJson(HttpExchange ex) throws IOException {
        try (InputStream in = ex.getRequestBody()) {
            byte[] raw = in.readNBytes(MAX_BODY_BYTES + 1);
            if (raw.length > MAX_BODY_BYTES) throw new IllegalArgumentException("request body larger than " + MAX_BODY_BYTES + " bytes");
            JsonElement e = JsonParser.parseString(new String(raw, StandardCharsets.UTF_8));
            if (!e.isJsonObject()) throw new IllegalArgumentException("body must be a JSON object");
            return e.getAsJsonObject();
        } catch (com.google.gson.JsonParseException e) {
            throw new IllegalArgumentException("malformed JSON");
        }
    }

    private static Optional<String> optString(JsonObject o, String name) {
        if (!o.has(name) || o.get(name).isJsonNull()) return Optional.empty();
        if (!o.get(name).isJsonPrimitive() || !o.get(name).getAsJsonPrimitive().isString()) throw new IllegalArgumentException(name + " must be a string");
        return Optional.of(o.get(name).getAsString());
    }

    private static long queryLong(HttpExchange ex, String name, long dflt) {
        String q = ex.getRequestURI().getRawQuery();
        if (q == null) return dflt;
        for (String part : q.split("&")) {
            String[] kv = part.split("=", 2);
            if (kv.length == 2 && kv[0].equals(name)) {
                try { return Long.parseLong(kv[1]); } catch (NumberFormatException e) { return dflt; }
            }
        }
        return dflt;
    }

    static void log(String msg) { System.err.println(java.time.Instant.now() + " gateway: " + msg); }

    @Override public void close() {
        server.stop(0);
        executor.shutdownNow();
        lab.close();
        telemetry.close();
        client.close();
    }
}
