package io.quorumdb.node;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Container PID 1 for a node (ADR 0014): starts the node JVM as a child process and offers a fixed,
 * private control surface instead of a Docker socket. Endpoints (port QUORUMDB_SUPERVISOR_PORT, default
 * 7301; never published):
 * <ul>
 *   <li>{@code GET /health}: process health of the supervisor and child (no auth). Not quorum readiness.
 *   <li>{@code POST /v1/kill}: SIGKILL the child (a real process crash, no shutdown hooks) and keep it down.
 *   <li>{@code POST /v1/start}: start the child again (it runs normal recovery from its data directory).
 * </ul>
 * kill/start need "Authorization: Bearer $QUORUMDB_ADMIN_TOKEN" and are disabled without a token. There is
 * no way to run any other command. Watchdog: a child that exits on its own (e.g. fail-closed exit 70) is
 * restarted after 1 s; a child stopped by the operator is started again after QUORUMDB_MAX_DOWN_SECONDS
 * (default 120) so a forgotten experiment heals.
 *
 * <p>Usage: {@code java -cp ... io.quorumdb.node.Supervisor <child command...>}
 */
public final class Supervisor {
    private final List<String> command;
    private final Optional<byte[]> expectedAuth;
    private final long maxDownNanos;
    private Process child;            // guarded by this
    private boolean operatorStopped;  // guarded by this
    private long stoppedAtNanos;      // guarded by this
    private int restarts;             // guarded by this
    private Integer lastExitCode;     // guarded by this
    private volatile boolean shuttingDown;

    Supervisor(List<String> command, Optional<String> token, long maxDownSeconds) {
        if (command.isEmpty()) throw new IllegalArgumentException("usage: Supervisor <child command...>");
        this.command = List.copyOf(command);
        this.expectedAuth = token.map(t -> ("Bearer " + t).getBytes(StandardCharsets.UTF_8));
        this.maxDownNanos = TimeUnit.SECONDS.toNanos(maxDownSeconds);
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();
        Optional<String> token = Optional.ofNullable(env.get("QUORUMDB_ADMIN_TOKEN")).filter(t -> !t.isBlank());
        if (token.isPresent() && token.get().length() < 16) {
            System.err.println("error: QUORUMDB_ADMIN_TOKEN must be at least 16 characters");
            System.exit(2);
        }
        Supervisor s = new Supervisor(List.of(args), token, Long.parseLong(env.getOrDefault("QUORUMDB_MAX_DOWN_SECONDS", "120")));
        s.serve(Integer.parseInt(env.getOrDefault("QUORUMDB_SUPERVISOR_PORT", "7301")));
        Runtime.getRuntime().addShutdownHook(new Thread(s::shutdown)); // docker stop: stop the child gracefully
        Thread.currentThread().join();
    }

    void serve(int port) throws IOException {
        startChild();
        HttpServer http = HttpServer.create(new InetSocketAddress(port), 16);
        http.setExecutor(Executors.newFixedThreadPool(2));
        http.createContext("/health", ex -> respond(ex, 200, stateJson()));
        http.createContext("/v1/kill", ex -> control(ex, this::kill));
        http.createContext("/v1/start", ex -> control(ex, this::start));
        http.start();
        Thread watchdog = new Thread(this::watch, "supervisor-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
        log("supervising " + command + " on control port " + port + " (admin " + (expectedAuth.isPresent() ? "enabled" : "disabled") + ")");
    }

    private void control(HttpExchange ex, Runnable action) throws IOException {
        if (!"POST".equals(ex.getRequestMethod())) { respond(ex, 405, "{\"error\":\"POST only\"}"); return; }
        if (expectedAuth.isEmpty()) { respond(ex, 403, "{\"error\":\"admin disabled: QUORUMDB_ADMIN_TOKEN not set\"}"); return; }
        String got = ex.getRequestHeaders().getFirst("Authorization");
        if (got == null || !MessageDigest.isEqual(expectedAuth.get(), got.getBytes(StandardCharsets.UTF_8))) {
            respond(ex, 401, "{\"error\":\"admin token required\"}");
            return;
        }
        action.run();
        respond(ex, 200, stateJson());
    }

    synchronized void kill() {
        operatorStopped = true;
        stoppedAtNanos = System.nanoTime();
        if (child == null || !child.isAlive()) return;
        log("operator kill: SIGKILL pid " + child.pid());
        child.destroyForcibly(); // SIGKILL on Linux and macOS
        try {
            child.waitFor(10, TimeUnit.SECONDS); // return only once the process (and its ports) are gone
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        lastExitCode = child.isAlive() ? null : child.exitValue();
    }

    synchronized void start() {
        operatorStopped = false;
        if (child == null || !child.isAlive()) startChild();
    }

    private synchronized void startChild() {
        if (shuttingDown) return;
        try {
            child = new ProcessBuilder(command).inheritIO().start();
            log("started child pid " + child.pid());
        } catch (IOException e) {
            log("cannot start child: " + e); // the watchdog retries
            child = null;
        }
    }

    private void watch() {
        while (!shuttingDown) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                return;
            }
            boolean restart = false;
            synchronized (this) {
                if (child != null && !child.isAlive() && !operatorStopped) {
                    lastExitCode = child.exitValue();
                    log("child exited by itself with code " + lastExitCode + "; restarting in 1 s");
                    child = null;
                    restarts++;
                    restart = true;
                } else if (child == null && !operatorStopped) {
                    restart = true; // an earlier start attempt failed
                } else if (operatorStopped && System.nanoTime() - stoppedAtNanos > maxDownNanos) {
                    log("child down for longer than the maximum; starting it again (watchdog heal)");
                    operatorStopped = false;
                    restart = true;
                }
            }
            if (restart) {
                try { Thread.sleep(1000); } catch (InterruptedException e) { return; }
                synchronized (this) { if (!operatorStopped && (child == null || !child.isAlive())) startChild(); }
            }
        }
    }

    void shutdown() {
        shuttingDown = true;
        Process p;
        synchronized (this) { p = child; }
        if (p == null || !p.isAlive()) return;
        p.destroy(); // SIGTERM: the node's shutdown hook closes listeners and storage
        try {
            if (!p.waitFor(10, TimeUnit.SECONDS)) p.destroyForcibly();
        } catch (InterruptedException e) {
            p.destroyForcibly();
        }
    }

    synchronized String stateJson() {
        boolean running = child != null && child.isAlive();
        String state = running ? "RUNNING" : operatorStopped ? "STOPPED_BY_OPERATOR" : "RESTARTING";
        long downMs = operatorStopped ? TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stoppedAtNanos) : 0;
        return "{\"state\":\"" + state + "\",\"running\":" + running + ",\"pid\":" + (running ? child.pid() : -1)
                + ",\"restarts\":" + restarts + ",\"lastExitCode\":" + lastExitCode + ",\"downForMs\":" + downMs + "}";
    }

    private static void respond(HttpExchange ex, int code, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(code, body.length);
        try (OutputStream o = ex.getResponseBody()) { o.write(body); }
    }

    private static void log(String msg) { System.err.println(java.time.Instant.now() + " supervisor: " + msg); }
}
