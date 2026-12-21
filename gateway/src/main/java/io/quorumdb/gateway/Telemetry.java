package io.quorumdb.gateway;

import io.grpc.ConnectivityState;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.quorumdb.contracts.observe.LogRequest;
import io.quorumdb.contracts.observe.LogSlice;
import io.quorumdb.contracts.observe.NodeEvent;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.ObserveGrpc;
import io.quorumdb.contracts.observe.TelemetryRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Polls every node's Observe.Telemetry (and its supervisor's /health) every POLL_MS and keeps the latest
 * answer per node plus a merged, sequence-numbered event log. Everything here is an observation with a
 * timestamp: a node's report can be stale, and gateway reachability says nothing about quorum.
 */
final class Telemetry implements AutoCloseable {
    static final long POLL_MS = 500, STALE_MS = 2_000;
    static final int EVENT_CAPACITY = 2_000;

    /** Latest observation of one node. telemetry is the last successful answer (may be old: see lastOkMs). */
    record NodeView(String id, boolean reachable, long lastOkMs, long lastAttemptMs, NodeTelemetry telemetry, String error,
                    String process) {}

    record Event(long seq, String node, long timeMs, String source, String type, String message) {}

    private final GatewayConfig config;
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
    private final Map<String, NodeView> views = new ConcurrentHashMap<>();
    private final Map<String, Long> lastNodeSeq = new ConcurrentHashMap<>();
    private final Map<String, String> lastBoot = new ConcurrentHashMap<>();
    private final ArrayDeque<Event> events = new ArrayDeque<>();
    private long eventSeq;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(400)).build();
    private final ScheduledExecutorService poller = Executors.newScheduledThreadPool(4, r -> {
        Thread t = new Thread(r, "telemetry-poller");
        t.setDaemon(true);
        return t;
    });

    Telemetry(GatewayConfig config) {
        this.config = config;
        for (var e : config.nodes().entrySet()) {
            channels.put(e.getKey(), Grpc.newChannelBuilder(e.getValue(), InsecureChannelCredentials.create()).build());
            views.put(e.getKey(), new NodeView(e.getKey(), false, 0, 0, null, "not polled yet", null));
        }
    }

    void start() {
        for (String id : config.nodes().keySet()) poller.scheduleWithFixedDelay(() -> poll(id), 0, POLL_MS, TimeUnit.MILLISECONDS);
    }

    private void poll(String id) {
        long now = System.currentTimeMillis();
        NodeView prev = views.get(id);
        String process = supervisorHealth(id);
        try {
            NodeTelemetry t = ObserveGrpc.newBlockingStub(channels.get(id)).withDeadlineAfter(400, TimeUnit.MILLISECONDS)
                    .telemetry(TelemetryRequest.newBuilder().setAfterEventSeq(lastNodeSeq.getOrDefault(id, 0L)).build());
            if (!t.getStatus().getId().equals(id))
                throw new IllegalStateException("address of " + id + " answered as " + t.getStatus().getId() + " (stale address; re-resolving)");
            String boot = lastBoot.put(id, t.getBootId());
            if (boot != null && !boot.equals(t.getBootId())) {
                addEvent(id, "gateway", "RESTART_OBSERVED", "new boot id: the node process restarted since the last poll");
                // Events of the new process start at seq 1 again; re-read them all.
                lastNodeSeq.put(id, 0L);
                t = ObserveGrpc.newBlockingStub(channels.get(id)).withDeadlineAfter(400, TimeUnit.MILLISECONDS)
                        .telemetry(TelemetryRequest.getDefaultInstance());
            }
            for (NodeEvent e : t.getEventsList()) {
                addEvent(id, "node", e.getType(), e.getMessage(), e.getTimeMs());
                lastNodeSeq.put(id, e.getSeq());
            }
            if (!prev.reachable() && prev.lastAttemptMs() > 0) addEvent(id, "gateway", "REACHABLE", "telemetry answered again");
            views.put(id, new NodeView(id, true, System.currentTimeMillis(), now, t, null, process));
        } catch (RuntimeException e) {
            // Without this, gRPC's reconnect backoff (up to 120 s) and its cached address delay reaching a restarted node.
            reResolve(id);
            if (prev.reachable()) addEvent(id, "gateway", "UNREACHABLE", "telemetry call failed: " + e.getMessage());
            views.put(id, new NodeView(id, false, prev.lastOkMs(), now, prev.telemetry(), String.valueOf(e.getMessage()), process));
        }
    }

    /** Supervisor process state JSON, or null when there is no supervisor configured or it does not answer. */
    private String supervisorHealth(String id) {
        String url = config.supervisors().get(id);
        if (url == null) return null;
        try {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url + "/health")).timeout(Duration.ofMillis(400)).build(),
                    HttpResponse.BodyHandlers.ofString());
            return r.statusCode() == 200 ? r.body() : null;
        } catch (Exception e) {
            return null;
        }
    }

    void addEvent(String node, String source, String type, String message) { addEvent(node, source, type, message, System.currentTimeMillis()); }

    synchronized void addEvent(String node, String source, String type, String message, long timeMs) {
        if (events.size() == EVENT_CAPACITY) events.removeFirst();
        events.addLast(new Event(++eventSeq, node, timeMs, source, type, message));
    }

    synchronized List<Event> eventsAfter(long after, int max) {
        List<Event> out = new ArrayList<>();
        for (Event e : events) if (e.seq > after && out.size() < max) out.add(e);
        return out;
    }

    synchronized long lastEventSeq() { return eventSeq; }

    List<NodeView> views() {
        List<NodeView> out = new ArrayList<>();
        for (String id : config.nodes().keySet()) out.add(views.get(id));
        return out;
    }

    /**
     * Drop the connection and resolve the name again on the next call. A container restarted by
     * {@code docker compose kill/start} can come back with a new IP, and its old IP can then belong to
     * another node: a long-lived channel would keep failing, or silently talk to the wrong node.
     */
    private void reResolve(String id) {
        ManagedChannel ch = channels.get(id);
        ch.enterIdle();
        ch.resetConnectBackoff();
    }

    private ManagedChannel direct(String id) {
        if (channels.get(id).getState(false) == ConnectivityState.TRANSIENT_FAILURE) reResolve(id);
        return channels.get(id);
    }

    /** Direct call that must be answered by {@code id} itself; re-resolves while another node (or nothing) answers. */
    private NodeTelemetry verifiedTelemetry(String id, long afterEventSeq) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(6); // > the 5 s JVM DNS cache set in Main
        while (true) {
            RuntimeException failure;
            try {
                NodeTelemetry t = ObserveGrpc.newBlockingStub(direct(id)).withWaitForReady().withDeadlineAfter(1, TimeUnit.SECONDS)
                        .telemetry(TelemetryRequest.newBuilder().setAfterEventSeq(afterEventSeq).build());
                if (t.getStatus().getId().equals(id)) return t;
                failure = new IllegalStateException("address of " + id + " answered as " + t.getStatus().getId() + " (stale address)");
            } catch (RuntimeException e) {
                failure = e;
            }
            reResolve(id);
            if (System.nanoTime() - end >= 0) throw failure;
            try {
                Thread.sleep(250);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw failure;
            }
        }
    }

    /** A fresh, direct call (not the cached view), verified to come from {@code id}. */
    NodeTelemetry fetch(String id) { return verifiedTelemetry(id, Long.MAX_VALUE); }

    /** Fresh telemetry including all retained events of the current process. */
    NodeTelemetry fetchWithEvents(String id) { return verifiedTelemetry(id, 0); }

    /** Log slice of {@code id}; the identity check first makes sure the channel reaches that node. */
    LogSlice log(String id, long from, int limit) {
        verifiedTelemetry(id, Long.MAX_VALUE);
        return ObserveGrpc.newBlockingStub(channels.get(id)).withWaitForReady().withDeadlineAfter(2, TimeUnit.SECONDS)
                .log(LogRequest.newBuilder().setFromIndex(from).setLimit(limit).build());
    }

    @Override public void close() {
        poller.shutdownNow();
        channels.values().forEach(ManagedChannel::shutdownNow);
    }
}
