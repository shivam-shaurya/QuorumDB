package io.quorumdb.gateway;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import io.quorumdb.client.Outcome;
import io.quorumdb.client.QuorumClient;
import io.quorumdb.contracts.admin.IsolationReply;
import io.quorumdb.contracts.admin.IsolationRequest;
import io.quorumdb.contracts.admin.NodeAdminGrpc;
import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.contracts.observe.LogEntryInfo;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Command.Cas;
import io.quorumdb.kv.Command.Get;
import io.quorumdb.kv.Command.Put;
import io.quorumdb.kv.Result;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/**
 * Guided experiments against the real cluster (ADR 0014). Fault actions are limited to a fixed set:
 * SIGKILL/start of a node process through its container's supervisor, and the node's isolation switch.
 * One experiment runs at a time (exclusive lease); every run ends by healing (all nodes started, isolation
 * cleared) whatever happened. Every step records what was expected and what was actually observed; a run
 * passes only if every check held. Nothing here can make a command succeed: it only uses the client API.
 */
final class Lab implements AutoCloseable {
    record Scenario(String id, String title, String description) {}

    static final List<Scenario> SCENARIOS = List.of(
            new Scenario("leader-failover", "1. Leader failover",
                    "Write and read a key, SIGKILL the elected leader's process, observe a new election, read the key and write another, restart the old leader."),
            new Scenario("majority-loss", "2. Majority loss",
                    "Stop one follower (writes still commit), stop the second (nothing can commit), restore the majority and resolve the ambiguous write by retrying its request id."),
            new Scenario("isolated-leader", "3. Isolated old leader",
                    "Cut the leader off from its peers (application-level switch) while clients can still reach it. It cannot acknowledge; the majority elects a new leader; on heal its uncommitted suffix is replaced."),
            new Scenario("snapshot-catch-up", "4. Snapshot catch-up",
                    "Stop a follower, write until the others compact their logs past it, restart it and observe InstallSnapshot and catch-up; a retry of a pre-snapshot request still returns its original result."),
            new Scenario("concurrent-cas", "5. Concurrent CAS",
                    "Eight clients CAS the same key from the same expected version at once: exactly one wins; the winner's retry returns the identical result."),
            new Scenario("full-restart", "6. Full restart",
                    "SIGKILL all three node processes, start them on their retained disks, and verify the acknowledged value and the dedup result survive."));

    /** One step of a run. ok == null marks an informational observation (no expectation). */
    record Step(long atMs, String name, String expected, String observed, Boolean ok) {}

    static final class Run {
        final String id, scenario, title;
        final long startedAt = System.currentTimeMillis();
        volatile long endedAt;
        volatile String status = "RUNNING";
        volatile String error;
        private final List<Step> steps = new ArrayList<>();

        Run(String id, Scenario s) { this.id = id; this.scenario = s.id(); this.title = s.title(); }
        synchronized void add(Step s) { steps.add(s); }
        synchronized List<Step> steps() { return List.copyOf(steps); }
    }

    static final class CheckFailed extends RuntimeException {
        private static final long serialVersionUID = 1L;
        CheckFailed(String m) { super(m); }
    }

    private final GatewayConfig config;
    private final Telemetry telemetry;
    private final Map<String, ManagedChannel> adminChannels = new LinkedHashMap<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final AtomicReference<Run> lease = new AtomicReference<>();
    private final ArrayDeque<Run> recent = new ArrayDeque<>();
    private final ExecutorService runner = Executors.newSingleThreadExecutor(r -> new Thread(r, "lab-runner"));

    Lab(GatewayConfig config, Telemetry telemetry) {
        this.config = config;
        this.telemetry = telemetry;
        if (config.labEnabled())
            for (var e : config.adminNodes().entrySet())
                adminChannels.put(e.getKey(), Grpc.newChannelBuilder(e.getValue(), InsecureChannelCredentials.create()).build());
    }

    boolean enabled() { return config.labEnabled(); }

    Optional<Run> current() { return Optional.ofNullable(lease.get()); }

    synchronized Optional<Run> find(String runId) {
        Run cur = lease.get();
        if (cur != null && cur.id.equals(runId)) return Optional.of(cur);
        return recent.stream().filter(r -> r.id.equals(runId)).findFirst();
    }

    synchronized List<Run> recentRuns() { return List.copyOf(recent); }

    /** Starts a run, or returns empty if another experiment holds the lease. */
    Optional<Run> start(Scenario s) {
        Run run = new Run(Long.toString(System.currentTimeMillis(), 36) + "-" + Integer.toHexString((int) (Math.random() * 0xFFFF)), s);
        if (!lease.compareAndSet(null, run)) return Optional.empty();
        synchronized (this) {
            recent.addFirst(run);
            while (recent.size() > 20) recent.removeLast();
        }
        telemetry.addEvent("-", "lab", "EXPERIMENT_STARTED", s.title() + " (run " + run.id + ")");
        runner.submit(() -> execute(run));
        return Optional.of(run);
    }

    private void execute(Run run) {
        Ctx c = new Ctx(run);
        String status = "PASSED", error = null;
        try {
            switch (run.scenario) {
                case "leader-failover" -> c.leaderFailover();
                case "majority-loss" -> c.majorityLoss();
                case "isolated-leader" -> c.isolatedLeader();
                case "snapshot-catch-up" -> c.snapshotCatchUp();
                case "concurrent-cas" -> c.concurrentCas();
                case "full-restart" -> c.fullRestart();
                default -> throw new IllegalStateException("unknown scenario " + run.scenario);
            }
        } catch (CheckFailed e) {
            status = "FAILED";
            error = e.getMessage();
        } catch (Exception e) {
            status = "ERROR";
            error = e.toString();
        } finally {
            try {
                c.heal();
            } catch (Exception e) {
                run.add(new Step(System.currentTimeMillis(), "heal", "all nodes running, no isolation", "heal failed: " + e, false));
                if (status.equals("PASSED")) status = "ERROR";
            }
            c.close();
            run.error = error;
            run.endedAt = System.currentTimeMillis();
            telemetry.addEvent("-", "lab", "EXPERIMENT_" + status, run.title + " (run " + run.id + ")" + (error == null ? "" : ": " + error));
            lease.set(null);
            // Published last: a client that sees a final status also sees the heal done and the lease free.
            run.status = status;
        }
    }

    /** Stops whatever experiment state may linger (start all nodes, clear isolation). */
    void healNow() throws Exception {
        if (lease.get() != null) throw new IllegalStateException("an experiment is running; it heals when it ends");
        for (String id : config.nodes().keySet()) {
            supervisor(id, "start");
            isolate(id, false, 0);
        }
        telemetry.addEvent("-", "lab", "HEAL", "all node processes started, isolation cleared");
    }

    // ---------------------------------------------------------------- fixed fault actions

    private void supervisor(String id, String action) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(config.supervisors().get(id) + "/v1/" + action))
                .header("Authorization", "Bearer " + config.adminToken().orElseThrow()).timeout(Duration.ofSeconds(15))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) throw new IllegalStateException("supervisor " + id + " " + action + " -> HTTP " + r.statusCode() + " " + r.body());
    }

    /** Sets the switch on {@code id} itself: a channel to a restarted container's stale IP may reach another node, so the reply's id is checked. */
    private void isolate(String id, boolean on, int ttlSeconds) throws InterruptedException {
        Metadata md = new Metadata();
        md.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + config.adminToken().orElseThrow());
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(6); // > the 5 s JVM DNS cache set in Main
        while (true) {
            RuntimeException failure;
            try {
                IsolationReply r = NodeAdminGrpc.newBlockingStub(adminChannels.get(id)).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                        .withWaitForReady().withDeadlineAfter(2, TimeUnit.SECONDS)
                        .setIsolation(IsolationRequest.newBuilder().setIsolated(on).setTtlSeconds(ttlSeconds).build());
                if (r.getNodeId().equals(id)) return;
                failure = new IllegalStateException("admin address of " + id + " answered as " + r.getNodeId() + " (stale address)");
                // Undo the switch on the node that answered by mistake.
                NodeAdminGrpc.newBlockingStub(adminChannels.get(id)).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                        .withDeadlineAfter(2, TimeUnit.SECONDS).setIsolation(IsolationRequest.newBuilder().setIsolated(false).build());
            } catch (RuntimeException e) {
                failure = e;
            }
            adminChannels.get(id).enterIdle();
            adminChannels.get(id).resetConnectBackoff();
            if (System.nanoTime() - end >= 0) throw failure;
            Thread.sleep(250);
        }
    }

    @Override public void close() {
        runner.shutdownNow();
        adminChannels.values().forEach(ManagedChannel::shutdownNow);
    }

    // ---------------------------------------------------------------- scenario context

    private final class Ctx implements AutoCloseable {
        final Run run;
        final List<QuorumClient> clients = new ArrayList<>();
        final QuorumClient all;
        final String prefix;
        final List<String> ids = new ArrayList<>(config.nodes().keySet());

        Ctx(Run run) {
            this.run = run;
            this.prefix = "lab:" + run.id + ":";
            this.all = client(ids, Duration.ofSeconds(10));
        }

        QuorumClient client(List<String> on, Duration deadline) {
            List<String> eps = on.stream().map(id -> id + "=" + config.nodes().get(id)).toList();
            QuorumClient c = new QuorumClient(eps, "lab-" + run.id + "-" + clients.size(), deadline, Duration.ofSeconds(2));
            clients.add(c);
            return c;
        }

        void info(String name, String observed) {
            run.add(new Step(System.currentTimeMillis(), name, null, observed, null));
        }

        void check(String name, String expected, String observed, boolean ok) {
            run.add(new Step(System.currentTimeMillis(), name, expected, observed, ok));
            if (!ok) throw new CheckFailed(name + ": expected " + expected + ", observed " + observed);
        }

        void kill(String id) throws Exception {
            supervisor(id, "kill");
            info("SIGKILL " + id, id + " process killed by its supervisor (no shutdown hooks run)");
        }

        void start(String id) throws Exception {
            supervisor(id, "start");
            info("start " + id, id + " process started; it recovers from its own data directory");
        }

        /** Each node's own status (null = unreachable), via direct calls. */
        Map<String, NodeStatus> statuses() { return all.statuses(); }

        /** Waits for a node among {@code among} reporting LEADER with term > minTerm; the highest such term wins. */
        Map.Entry<String, NodeStatus> awaitLeader(List<String> among, long minTerm, long timeoutMs) throws InterruptedException {
            long end = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < end) {
                Map.Entry<String, NodeStatus> best = null;
                for (var e : statuses().entrySet()) {
                    NodeStatus s = e.getValue();
                    if (s == null || !among.contains(e.getKey()) || !s.getRole().equals("LEADER") || s.getTerm() <= minTerm) continue;
                    if (best == null || s.getTerm() > best.getValue().getTerm()) best = e;
                }
                if (best != null) return best;
                Thread.sleep(100);
            }
            return null;
        }

        NodeStatus awaitStatus(String id, Predicate<NodeStatus> cond, long timeoutMs) throws InterruptedException {
            long end = System.currentTimeMillis() + timeoutMs;
            NodeStatus last = null;
            while (System.currentTimeMillis() < end) {
                last = statuses().get(id);
                if (last != null && cond.test(last)) return last;
                Thread.sleep(100);
            }
            return last;
        }

        Outcome put(QuorumClient c, Command.RequestId id, String key, String value) {
            return c.submit(new Put(id, key, value.getBytes(StandardCharsets.UTF_8)));
        }

        Outcome get(QuorumClient c, String key) { return c.submit(new Get(c.nextId(), key)); }

        String fmt(Outcome o) {
            return switch (o) {
                case Outcome.Committed cm -> "Committed " + Result.format(cm.result()) + " at log index " + cm.logIndex() + " via " + cm.node();
                case Outcome.Unknown u -> "Unknown outcome (" + u.reason() + ")";
                case Outcome.Failed f -> "Not executed (" + f.reason() + ")";
            };
        }

        static Result committed(Outcome o) { return o instanceof Outcome.Committed c ? c.result() : null; }

        Map.Entry<String, NodeStatus> requireLeader(List<String> among, long minTerm) throws InterruptedException {
            long t0 = System.currentTimeMillis();
            var l = awaitLeader(among, minTerm, 15_000);
            check("leader elected" + (minTerm > 0 ? " (term > " + minTerm + ")" : ""), "a node among " + among + " reports LEADER",
                    l == null ? "none within 15 s" : l.getKey() + " is LEADER in term " + l.getValue().getTerm() + " (observed after "
                            + (System.currentTimeMillis() - t0) + " ms)", l != null);
            return l;
        }

        List<String> others(String... excluded) {
            List<String> out = new ArrayList<>(ids);
            out.removeAll(List.of(excluded));
            return out;
        }

        void heal() throws Exception {
            for (String id : ids) {
                try { isolate(id, false, 0); } catch (RuntimeException e) { /* node may be down; isolation also expires by TTL */ }
                supervisor(id, "start");
            }
            var l = awaitLeader(ids, 0, 20_000);
            run.add(new Step(System.currentTimeMillis(), "heal", "all node processes running, isolation cleared, a leader elected",
                    l == null ? "no leader within 20 s after heal" : "healed; " + l.getKey() + " is LEADER in term " + l.getValue().getTerm(), l != null));
        }

        @Override public void close() { clients.forEach(QuorumClient::close); }

        // ------------------------------------------------------------ 1
        void leaderFailover() throws Exception {
            String k1 = prefix + "config:checkout_enabled", k2 = prefix + "config:after_failover";
            var first = requireLeader(ids, 0);
            Outcome w = put(all, all.nextId(), k1, "true");
            check("write k1", "Committed Written", fmt(w), committed(w) instanceof Result.Written);
            long v = ((Result.Written) committed(w)).version();
            Outcome r = get(all, k1);
            check("linearizable read k1", "Found value=true version=" + v, fmt(r), new Result.Found("true".getBytes(StandardCharsets.UTF_8), v).equals(committed(r)));
            String old = first.getKey();
            long t0 = System.currentTimeMillis();
            kill(old);
            var next = requireLeader(others(old), first.getValue().getTerm());
            info("election duration (observed)", (System.currentTimeMillis() - t0) + " ms from SIGKILL to a new leader being observed by polling");
            Outcome r2 = get(all, k1);
            check("read k1 after failover", "same value and version " + v, fmt(r2), new Result.Found("true".getBytes(StandardCharsets.UTF_8), v).equals(committed(r2)));
            Outcome w2 = put(all, all.nextId(), k2, "yes");
            check("write k2 under new leader " + next.getKey(), "Committed Written", fmt(w2), committed(w2) instanceof Result.Written);
            long target = ((Outcome.Committed) w2).logIndex();
            start(old);
            NodeStatus s = awaitStatus(old, st -> st.getLastApplied() >= target && st.getRole().equals("FOLLOWER"), 20_000);
            check("old leader rejoins", old + " FOLLOWER with lastApplied >= " + target,
                    s == null ? "unreachable" : s.getRole() + " term " + s.getTerm() + " lastApplied " + s.getLastApplied(),
                    s != null && s.getRole().equals("FOLLOWER") && s.getLastApplied() >= target);
        }

        // ------------------------------------------------------------ 2
        void majorityLoss() throws Exception {
            var l = requireLeader(ids, 0);
            List<String> followers = others(l.getKey());
            String k = prefix + "inventory:demo";
            kill(followers.get(0));
            Outcome w = put(all, all.nextId(), k, "10");
            check("write with one follower down", "Committed (2 of 3 is a majority)", fmt(w), committed(w) instanceof Result.Written);
            kill(followers.get(1));
            QuorumClient shortClient = client(ids, Duration.ofSeconds(4));
            Command.RequestId ambiguous = shortClient.nextId();
            Outcome w2 = put(shortClient, ambiguous, k, "9");
            check("write with two nodes down", "not Committed (Unknown or not executed): one node cannot commit", fmt(w2), !(w2 instanceof Outcome.Committed));
            Outcome r = get(shortClient, k);
            check("read with two nodes down", "not Committed: a read needs a majority to confirm the leader (ReadIndex) or to commit it (logged mode)", fmt(r), !(r instanceof Outcome.Committed));
            start(followers.get(0));
            requireLeader(ids, 0);
            Outcome retry = put(all, ambiguous, k, "9");
            check("retry the ambiguous write with the same request id", "Committed exactly once", fmt(retry), committed(retry) instanceof Result.Written);
            long appliedAt = ((Result.Written) committed(retry)).version();
            info("what the ambiguous write really did", appliedAt < ((Outcome.Committed) retry).logIndex()
                    ? "it HAD taken effect (applied at log index " + appliedAt + " once a majority returned); the retry returned that original result instead of writing again"
                    : "it had not taken effect; the retry applied it now, at log index " + appliedAt);
            Outcome again = put(all, ambiguous, k, "9");
            check("retry once more", "identical result (dedup)", fmt(again), committed(retry).equals(committed(again)));
            start(followers.get(1));
            long target = ((Outcome.Committed) again).logIndex();
            NodeStatus s = awaitStatus(followers.get(1), st -> st.getLastApplied() >= target, 20_000);
            check("second follower catches up", "lastApplied >= " + target, s == null ? "unreachable" : "lastApplied " + s.getLastApplied(),
                    s != null && s.getLastApplied() >= target);
        }

        // ------------------------------------------------------------ 3
        void isolatedLeader() throws Exception {
            String k = prefix + "config:region";
            var l = requireLeader(ids, 0);
            String old = l.getKey();
            Outcome base = put(all, all.nextId(), k, "v0");
            check("base write", "Committed", fmt(base), committed(base) instanceof Result.Written);
            l = requireLeader(ids, 0); // leadership may have moved; isolate whoever leads now
            old = l.getKey();
            long oldTerm = l.getValue().getTerm();
            isolate(old, true, 60);
            info("isolate " + old, "application-level switch: " + old + " drops all peer RPCs for up to 60 s; client RPCs still reach it");
            QuorumClient toOld = client(List.of(old), Duration.ofSeconds(3));
            Command.RequestId isolatedId = toOld.nextId();
            Outcome w = put(toOld, isolatedId, k, "from-isolated-leader");
            check("write sent only to the isolated leader", "not Committed: it cannot reach a majority", fmt(w), !(w instanceof Outcome.Committed));
            var next = requireLeader(others(old), oldTerm);
            NodeStatus oldView = statuses().get(old);
            info("isolated node's own report", oldView == null ? "unreachable" : old + " reports " + oldView.getRole() + " in term "
                    + oldView.getTerm() + " (older than " + next.getValue().getTerm() + "): reported roles are shown as reported");
            // The client gave up, but the server may still hand the request to the node late (seen under CPU load), so poll briefly.
            LogEntryInfo appended = awaitEntry(old, isolatedId, 5_000);
            check("isolated leader appended the write locally", "an uncommitted entry for this request in " + old + "'s log",
                    appended == null ? "not found" : "index " + appended.getIndex() + " term " + appended.getTerm(), appended != null);
            QuorumClient majority = client(others(old), Duration.ofSeconds(10));
            Outcome conflicting = put(majority, majority.nextId(), k, "from-majority");
            check("conflicting write through the majority", "Committed", fmt(conflicting), committed(conflicting) instanceof Result.Written);
            isolate(old, false, 0);
            info("heal partition", old + " isolation switched off");
            long target = ((Outcome.Committed) conflicting).logIndex();
            NodeStatus s = awaitStatus(old, st -> st.getRole().equals("FOLLOWER") && st.getLastApplied() >= target, 20_000);
            check("old leader steps down and catches up", "FOLLOWER, lastApplied >= " + target,
                    s == null ? "unreachable" : s.getRole() + " term " + s.getTerm() + " lastApplied " + s.getLastApplied(),
                    s != null && s.getRole().equals("FOLLOWER") && s.getLastApplied() >= target);
            LogEntryInfo now = telemetry.log(old, appended.getIndex(), 1).getEntriesList().stream().findFirst().orElse(null);
            boolean replaced = now == null || now.getTerm() != appended.getTerm() || now.getSequence() != isolatedId.sequence()
                    || !now.getClientId().equals(isolatedId.clientId());
            check("uncommitted suffix repaired", "index " + appended.getIndex() + " on " + old + " no longer holds the isolated write",
                    now == null ? "index compacted into a snapshot" : "index " + now.getIndex() + " now term " + now.getTerm() + " " + now.getType()
                            + " " + now.getClientId() + "/" + now.getSequence(), replaced);
            boolean truncateEvent = telemetry.fetchWithEvents(old).getEventsList().stream().anyMatch(e -> e.getType().equals("TRUNCATE"));
            info("TRUNCATE event on " + old, truncateEvent ? "present" : "not present (entry may have been compacted instead)");
            Outcome r = get(all, k);
            check("read after heal", "value from-majority (the acknowledged write)", fmt(r), committed(r) instanceof Result.Found f
                    && new String(f.value(), StandardCharsets.UTF_8).equals("from-majority"));
            Outcome retry = put(all, isolatedId, k, "from-isolated-leader");
            info("retry the ambiguous request id", fmt(retry) + ": it was never acknowledged nor committed, so the retry applies it once now");
        }

        LogEntryInfo awaitEntry(String node, Command.RequestId id, long timeoutMs) throws InterruptedException {
            long end = System.currentTimeMillis() + timeoutMs;
            LogEntryInfo e = findEntry(node, id);
            while (e == null && System.currentTimeMillis() < end) {
                Thread.sleep(100);
                e = findEntry(node, id);
            }
            return e;
        }

        LogEntryInfo findEntry(String node, Command.RequestId id) {
            for (LogEntryInfo e : telemetry.log(node, 0, 200).getEntriesList())
                if (e.getClientId().equals(id.clientId()) && e.getSequence() == id.sequence()) return e;
            return null;
        }

        // ------------------------------------------------------------ 4
        void snapshotCatchUp() throws Exception {
            var l = requireLeader(ids, 0);
            NodeTelemetry lt = telemetry.fetch(l.getKey());
            int every = lt.getStorage().getSnapshotEvery();
            check("snapshot interval small enough for a demo", "QUORUMDB_SNAPSHOT_EVERY <= 2000", "snapshot every " + every + " applied entries", every <= 2000);
            String follower = others(l.getKey()).get(0);
            Command.RequestId early = all.nextId();
            Outcome first = put(all, early, prefix + "config:first", "before-snapshot");
            check("first write (before the follower stops)", "Committed", fmt(first), committed(first) instanceof Result.Written);
            NodeStatus fs = awaitStatus(follower, st -> st.getLastApplied() >= ((Outcome.Committed) first).logIndex(), 10_000);
            long followerLast = fs == null ? 0 : fs.getLastIndex();
            kill(follower);
            int writes = 0;
            long leaderSnap = 0;
            String leader = l.getKey();
            while (writes < 2 * every + 100) {
                Outcome w = put(all, all.nextId(), prefix + "inventory:k" + (writes % 20), "v" + writes);
                if (!(w instanceof Outcome.Committed)) check("bulk write " + writes, "Committed", fmt(w), false);
                writes++;
                if (writes % 25 == 0) {
                    leader = ((Outcome.Committed) w).node();
                    leaderSnap = telemetry.fetch(leader).getStatus().getSnapshotIndex();
                    if (leaderSnap > followerLast + 1) break;
                }
            }
            check("leader compacted past the stopped follower", "leader snapshotIndex > follower's last index + 1 (" + (followerLast + 1) + ")",
                    writes + " writes; " + leader + " snapshotIndex " + leaderSnap, leaderSnap > followerLast + 1);
            long target = telemetry.fetch(leader).getStatus().getCommitIndex();
            start(follower);
            NodeStatus s = awaitStatus(follower, st -> st.getLastApplied() >= target, 30_000);
            check("follower catches up", "lastApplied >= " + target, s == null ? "unreachable" : "lastApplied " + s.getLastApplied()
                    + ", snapshotIndex " + s.getSnapshotIndex(), s != null && s.getLastApplied() >= target);
            var installed = telemetry.fetchWithEvents(follower).getEventsList().stream().filter(e -> e.getType().equals("SNAPSHOT_INSTALLED")).findFirst();
            check("caught up through InstallSnapshot", "a SNAPSHOT_INSTALLED event in " + follower + "'s events since restart",
                    installed.map(e -> e.getMessage()).orElse("no SNAPSHOT_INSTALLED event"), installed.isPresent());
            Outcome retry = put(all, early, prefix + "config:first", "before-snapshot");
            check("retry the first (pre-snapshot) request", "identical original result: the dedup table is inside the snapshot", fmt(retry),
                    committed(first).equals(committed(retry)));
        }

        // ------------------------------------------------------------ 5
        void concurrentCas() throws Exception {
            requireLeader(ids, 0);
            String k = prefix + "inventory:demo";
            Outcome init = put(all, all.nextId(), k, "10");
            check("initial value", "Committed Written", fmt(init), committed(init) instanceof Result.Written);
            long v = ((Result.Written) committed(init)).version();
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<Command.RequestId> reqIds = new ArrayList<>();
            List<Future<Outcome>> futures = new ArrayList<>();
            try {
                for (int i = 0; i < 8; i++) {
                    Command.RequestId id = all.nextId();
                    reqIds.add(id);
                    String value = Integer.toString(9 - i % 2);
                    futures.add(pool.submit(() -> all.submit(new Cas(id, k, OptionalLong.of(v), value.getBytes(StandardCharsets.UTF_8)))));
                }
                List<Outcome> outs = new ArrayList<>();
                for (Future<Outcome> f : futures) outs.add(f.get(30, TimeUnit.SECONDS));
                long winners = outs.stream().filter(o -> committed(o) instanceof Result.Written).count();
                long mismatches = outs.stream().filter(o -> committed(o) instanceof Result.CasMismatch).count();
                check("8 concurrent CAS(expected version " + v + ")", "exactly 1 Written and 7 CasMismatch",
                        winners + " Written, " + mismatches + " CasMismatch", winners == 1 && mismatches == 7);
                int wi = 0;
                for (int i = 0; i < outs.size(); i++) if (committed(outs.get(i)) instanceof Result.Written) wi = i;
                long winVersion = ((Result.Written) committed(outs.get(wi))).version();
                boolean mismatchNamesWinner = outs.stream().map(Ctx::committed).filter(r -> r instanceof Result.CasMismatch)
                        .allMatch(r -> ((Result.CasMismatch) r).currentVersion().equals(OptionalLong.of(winVersion)));
                check("losers see the winner's version", "every CasMismatch reports version " + winVersion,
                        mismatchNamesWinner ? "all do" : "some do not", mismatchNamesWinner);
                Command.RequestId winId = reqIds.get(wi);
                String winValue = Integer.toString(9 - wi % 2);
                Outcome retry = all.submit(new Cas(winId, k, OptionalLong.of(v), winValue.getBytes(StandardCharsets.UTF_8)));
                check("winner retries its request id", "identical result " + Result.format(committed(outs.get(wi))), fmt(retry),
                        committed(outs.get(wi)).equals(committed(retry)));
            } finally {
                pool.shutdownNow();
            }
        }

        // ------------------------------------------------------------ 6
        void fullRestart() throws Exception {
            requireLeader(ids, 0);
            String k = prefix + "config:flag";
            Command.RequestId fixed = all.nextId();
            Outcome w = put(all, fixed, k, "on");
            check("write with a fixed request id", "Committed", fmt(w), committed(w) instanceof Result.Written);
            for (String id : ids) kill(id);
            for (String id : ids) start(id);
            requireLeader(ids, 0);
            Outcome r = get(all, k);
            long v = ((Result.Written) committed(w)).version();
            check("read after full restart", "Found value=on version=" + v, fmt(r), new Result.Found("on".getBytes(StandardCharsets.UTF_8), v).equals(committed(r)));
            Outcome retry = put(all, fixed, k, "on");
            check("retry the same request id", "original result " + Result.format(committed(w)), fmt(retry), committed(w).equals(committed(retry)));
            Outcome conflict = put(all, fixed, k, "off");
            check("same request id, different payload", "RequestConflict (nothing changes)", fmt(conflict), committed(conflict) instanceof Result.RequestConflict);
        }
    }
}
