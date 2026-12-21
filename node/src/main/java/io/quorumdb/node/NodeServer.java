package io.quorumdb.node;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.quorumdb.contracts.KvProto;
import io.quorumdb.contracts.admin.IsolationReply;
import io.quorumdb.contracts.admin.IsolationRequest;
import io.quorumdb.contracts.admin.NodeAdminGrpc;
import io.quorumdb.contracts.observe.LogEntryInfo;
import io.quorumdb.contracts.observe.LogRequest;
import io.quorumdb.contracts.observe.LogSlice;
import io.quorumdb.contracts.observe.NodeTelemetry;
import io.quorumdb.contracts.observe.ObserveGrpc;
import io.quorumdb.contracts.observe.PeerProgress;
import io.quorumdb.contracts.observe.StorageStats;
import io.quorumdb.contracts.observe.TelemetryRequest;
import io.quorumdb.contracts.kv.CommandReply;
import io.quorumdb.contracts.kv.CommandRequest;
import io.quorumdb.contracts.kv.KvGrpc;
import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.contracts.kv.StatusRequest;
import io.quorumdb.contracts.raft.Ack;
import io.quorumdb.contracts.raft.Envelope;
import io.quorumdb.contracts.raft.RaftPeerGrpc;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.CommandCodec;
import io.quorumdb.kv.KvStateMachine;
import io.quorumdb.kv.Result;
import io.quorumdb.raft.DurableRaftStorage;
import io.quorumdb.raft.Message;
import io.quorumdb.raft.ProposeResult;
import io.quorumdb.raft.RaftConfig;
import io.quorumdb.raft.RaftNode;
import io.quorumdb.raft.RaftStatus;
import io.quorumdb.raft.Applier;
import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.io.IOException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One QuorumDB cluster member: durable Raft storage, a RaftNode, the KV state machine and two gRPC
 * listeners (client port, private peer port).
 *
 * <p>Concurrency ownership (ADR 0011): a single event-loop thread owns the RaftNode, the state
 * machine and the waiter table. gRPC threads only validate input and enqueue tasks into a bounded
 * queue; timer ticks come from the loop's own monotonic clock (System.nanoTime). Replies to clients
 * are sent from the loop only after the command's entry is committed AND applied locally.
 */
public final class NodeServer implements AutoCloseable {
    static final int QUEUE_CAPACITY = 10_000;
    static final int MAX_INFLIGHT_PER_PEER = 64;
    static final long PEER_RPC_DEADLINE_MS = 2_000;
    static final int MAX_MESSAGE_BYTES = 8 * 1024 * 1024;

    private record Waiter(long term, StreamObserver<CommandReply> observer, long deadlineNanos) {}

    private record Peer(String id, ManagedChannel channel, RaftPeerGrpc.RaftPeerStub stub, AtomicInteger inflight,
                        java.util.concurrent.atomic.AtomicLong lastReconnectNanos) {}
    static final long RECONNECT_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);

    private final NodeConfig config;
    private final DurableRaftStorage storage;
    private final KvStateMachine stateMachine = new KvStateMachine();
    private final RaftNode raft;
    private final BlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    /** Loop-owned: commands collected this iteration, proposed together by flushProposals(). */
    private final List<PendingProposal> pendingProposals = new ArrayList<>();
    private record PendingProposal(byte[] payload, StreamObserver<CommandReply> observer) {}
    static final int MAX_TASKS_PER_ITERATION = 256;
    private long batches, batchedCommands, maxBatch; // loop-owned group-commit counters (telemetry)
    /** Loop-owned ReadIndex state: GETs collected this iteration, and reads awaiting confirmation. */
    private record PendingGet(Command.Get get, byte[] payload, StreamObserver<CommandReply> observer) {}
    private record ReadWaiter(Command.Get get, StreamObserver<CommandReply> observer, long deadlineNanos) {}
    private final List<PendingGet> pendingGets = new ArrayList<>();
    private final Map<Long, ReadWaiter> readWaiters = new HashMap<>();
    private long nextReadId = 1, readIndexReads, readIndexFallbacks;
    private final Map<Long, Waiter> waiters = new HashMap<>(); // loop-owned: log index -> client waiting for it
    private final Map<String, Peer> peers = new HashMap<>();
    private final Consumer<Throwable> onFatal;
    private final Thread loop;
    private final ExecutorService grpcExecutor = Executors.newFixedThreadPool(8);
    private Server clientServer;
    private Server peerServer;
    private Server adminServer;
    // Telemetry. events/started/lastTruncations/snapshotsInstalled are loop-owned.
    private final NodeEvents events = new NodeEvents();
    private final String bootId = java.util.UUID.randomUUID().toString();
    private final long startedAtMs = System.currentTimeMillis();
    private boolean started;
    private long lastTruncations, snapshotsInstalled;
    // Fault switch: peer RPCs are dropped while System.nanoTime() < isolatedUntilNanos.
    private volatile long isolatedUntilNanos = System.nanoTime();
    private boolean lastIsolated;
    static final int MAX_ISOLATION_SECONDS = 300;
    private volatile boolean running = true;
    private volatile Throwable fatal;
    private RaftNode.Role lastRole;
    private long lastTerm = -1;

    private NodeServer(NodeConfig config, DurableRaftStorage storage, Consumer<Throwable> onFatal) {
        this.config = config;
        this.storage = storage;
        this.onFatal = onFatal;
        for (var e : config.peers().entrySet()) {
            ManagedChannel ch = Grpc.newChannelBuilder(e.getValue(), InsecureChannelCredentials.create())
                    .maxInboundMessageSize(MAX_MESSAGE_BYTES).build();
            peers.put(e.getKey(), new Peer(e.getKey(), ch, RaftPeerGrpc.newStub(ch), new AtomicInteger(),
                    new java.util.concurrent.atomic.AtomicLong(System.nanoTime() - RECONNECT_INTERVAL_NANOS)));
        }
        int ticksPerSecond = Math.max(1, 1000 / config.tickMillis());
        Applier applier = new Applier() {
            @Override public void apply(LogEntry entry) { NodeServer.this.apply(entry); }
            @Override public void restore(Snapshot snap) {
                stateMachine.restore(snap.lastIndex(), snap.data());
                log("restored snapshot " + snap);
                if (started) {
                    snapshotsInstalled++;
                    events.add("SNAPSHOT_INSTALLED", "installed leader snapshot at index " + snap.lastIndex() + " (term " + snap.lastTerm() + ", " + snap.data().length + " bytes)");
                } else {
                    events.add("SNAPSHOT_RESTORED", "restored own snapshot at index " + snap.lastIndex() + " on start (" + snap.data().length + " bytes)");
                }
            }
        };
        this.raft = new RaftNode(config.id(), new ArrayList<>(config.peers().keySet()), RaftConfig.DEFAULT, storage,
                this::sendToPeer, applier, new SecureRandom(), CommandCodec.encode(new Command.Noop()));
        this.loop = new Thread(this::runLoop, "raft-loop-" + config.id());
        started = true;
        var st = storage.stats();
        events.add("STARTED", "boot " + bootId.substring(0, 8) + ": recovered " + st.recovery().entries() + " log entries ("
                + st.recovery().truncatedTailBytes() + " torn tail bytes discarded), snapshot index " + storage.snapshotIndex()
                + ", term " + storage.currentTerm() + ", opened in " + TimeUnit.NANOSECONDS.toMillis(st.openNanos()) + " ms");
        log("configured: tick=" + config.tickMillis() + "ms (" + ticksPerSecond + "/s), maxBatch=" + config.maxBatch() + ", peers=" + config.peers());
    }

    /** Opens storage (fail-closed recovery), starts the event loop and both listeners. */
    public static NodeServer start(NodeConfig config, Consumer<Throwable> onFatal) throws IOException {
        DurableRaftStorage storage = DurableRaftStorage.open(config.dataDir(), config.id());
        NodeServer n = new NodeServer(config, storage, onFatal);
        try {
            n.loop.start();
            n.peerServer = Grpc.newServerBuilderForPort(config.peerPort(), InsecureServerCredentials.create())
                    .executor(n.grpcExecutor).maxInboundMessageSize(MAX_MESSAGE_BYTES).addService(n.new PeerService()).build().start();
            n.clientServer = Grpc.newServerBuilderForPort(config.clientPort(), InsecureServerCredentials.create())
                    .executor(n.grpcExecutor).maxInboundMessageSize(1024 * 1024).addService(n.new ClientService())
                    .addService(n.new ObserveService()).build().start();
            if (config.adminToken().isPresent())
                n.adminServer = Grpc.newServerBuilderForPort(config.adminPort(), InsecureServerCredentials.create()).executor(n.grpcExecutor)
                        .addService(ServerInterceptors.intercept(n.new AdminService(), new TokenCheck(config.adminToken().get()))).build().start();
        } catch (IOException | RuntimeException e) {
            n.close();
            throw e;
        }
        log(config.id() + " listening: client=" + config.clientPort() + " peer=" + config.peerPort()
                + " admin=" + (n.adminServer != null ? config.adminPort() : "disabled")
                + " term=" + storage.currentTerm() + " lastIndex=" + storage.lastIndex());
        return n;
    }

    // ---------------------------------------------------------------- event loop (single owner)

    private void runLoop() {
        long tickNanos = TimeUnit.MILLISECONDS.toNanos(config.tickMillis());
        long nextTick = System.nanoTime() + tickNanos;
        try {
            while (running) {
                long wait = nextTick - System.nanoTime();
                Runnable task = wait > 0 ? queue.poll(wait, TimeUnit.NANOSECONDS) : queue.poll();
                // Drain what has accumulated (e.g. during the last fsync), but never past a due tick.
                for (int n = 0; task != null; n++) {
                    task.run();
                    task = n + 1 < MAX_TASKS_PER_ITERATION && System.nanoTime() - nextTick < 0 ? queue.poll() : null;
                }
                flushReads(); // before proposals: a not-ready read falls back to the logged path this iteration
                flushProposals();
                long now = System.nanoTime();
                if (now - nextTick >= 0) {
                    raft.tick();
                    expireWaiters(now);
                    nextTick += tickNanos;
                    if (now - nextTick > 10 * tickNanos) nextTick = now + tickNanos; // after a long pause, don't burst ticks
                }
                serveReads(now);
                observeRole();
                maybeSnapshot();
                observeStorageAndFaults();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            // Storage error or safety violation: stop serving rather than continue with unknown state.
            fatal = t;
            running = false;
            failAllWaiters(CommandReply.Status.UNKNOWN_OUTCOME, "node failed: " + t);
            // Collected but never proposed, so definitively not appended.
            for (PendingProposal p : pendingProposals) reply(p.observer(), statusReply(CommandReply.Status.UNAVAILABLE, "node failed before proposing"));
            pendingProposals.clear();
            for (PendingGet g : pendingGets) reply(g.observer(), statusReply(CommandReply.Status.UNAVAILABLE, "node failed; read had no effect"));
            for (ReadWaiter w : readWaiters.values()) reply(w.observer(), statusReply(CommandReply.Status.UNAVAILABLE, "node failed; read had no effect"));
            pendingGets.clear();
            readWaiters.clear();
            log("FATAL: " + t);
            onFatal.accept(t);
        }
    }

    private void observeRole() {
        RaftNode.Role role = raft.role();
        if (role != lastRole || raft.currentTerm() != lastTerm) {
            events.add("ROLE", role + " in term " + raft.currentTerm() + " (lastIndex " + raft.status().lastIndex() + ")");
            lastRole = role;
            lastTerm = raft.currentTerm();
        }
        // An entry we proposed may still commit under a later leader, or may be discarded: unknown.
        if (role != RaftNode.Role.LEADER && !waiters.isEmpty()) {
            events.add("LEADERSHIP_LOST", waiters.size() + " pending request(s) answered UNKNOWN_OUTCOME");
            failAllWaiters(CommandReply.Status.UNKNOWN_OUTCOME, "leadership lost before commit");
        }
    }

    private void observeStorageAndFaults() {
        var st = storage.stats();
        if (st.truncations() != lastTruncations) {
            events.add("TRUNCATE", "conflicting uncommitted suffix removed (" + st.truncatedEntries() + " entries removed since start); log now ends at " + raft.status().lastIndex());
            lastTruncations = st.truncations();
        }
        boolean iso = isolated();
        if (iso != lastIsolated) {
            events.add("ISOLATION", iso ? "peer RPCs dropped (application-level isolation switch ON)" : "isolation switch OFF: peer RPCs flow again");
            lastIsolated = iso;
        }
    }

    boolean isolated() { return System.nanoTime() - isolatedUntilNanos < 0; }

    /**
     * Snapshot every {@code snapshotEvery} applied entries. Runs on the loop thread, so the image is exactly
     * the state at lastApplied. shortcut: synchronous: serialization + fsync stall the loop (clients and
     * heartbeats) for the snapshot's duration; move to a copy-on-write image written off-thread if the
     * stall approaches the election timeout.
     */
    private void maybeSnapshot() {
        if (raft.lastApplied() - raft.snapshotIndex() < config.snapshotEvery()) return;
        if (stateMachine.lastApplied() != raft.lastApplied())
            throw new IllegalStateException("state machine at " + stateMachine.lastApplied() + " but Raft applied " + raft.lastApplied());
        long t0 = System.nanoTime();
        byte[] image = stateMachine.snapshot();
        if (raft.takeSnapshot(image))
            events.add("SNAPSHOT", "snapshot at " + raft.lastApplied() + ": " + image.length + " bytes, " + stateMachine.keyCount() + " keys, "
                    + stateMachine.dedupCount() + " request ids, " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) + " ms; log compacted to "
                    + storage.logBytes() + " bytes");
    }

    /** Applier callback: runs on the loop thread, in index order, once per runtime. */
    private void apply(LogEntry entry) {
        Command cmd;
        try {
            cmd = CommandCodec.decode(entry.payload());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("committed entry " + entry.index() + " does not decode", e);
        }
        Result result = stateMachine.apply(entry.index(), cmd);
        Waiter w = waiters.remove(entry.index());
        if (w == null) return;
        if (w.term == entry.term()) {
            reply(w.observer, KvProto.ok(result, entry.index()).build());
        } else {
            // Another entry committed at this index, so ours (index, term) can never commit.
            reply(w.observer, CommandReply.newBuilder().setStatus(CommandReply.Status.NOT_LEADER)
                    .setTerm(raft.currentTerm()).setLeaderHint(raft.status().leaderId().orElse(""))
                    .setMessage("superseded before commit; retry with the same request id").build());
        }
    }

    private void submitOnLoop(byte[] payload, StreamObserver<CommandReply> obs) {
        if (waiters.size() + pendingProposals.size() >= config.maxPendingRequests()) {
            reply(obs, statusReply(CommandReply.Status.OVERLOADED, "too many pending requests"));
            return;
        }
        pendingProposals.add(new PendingProposal(payload, obs)); // proposed by flushProposals() this iteration
    }

    /**
     * Group commit: every command collected in this loop iteration is appended with one durable write
     * (one fsync) and replicated together. Nothing is acknowledged here; replies still wait for commit+apply.
     */
    private void flushProposals() {
        while (!pendingProposals.isEmpty()) {
            List<PendingProposal> chunk = pendingProposals.subList(0, Math.min(config.maxBatch(), pendingProposals.size()));
            List<PendingProposal> batch = List.copyOf(chunk);
            chunk.clear();
            proposeTogether(batch);
        }
    }

    private void proposeTogether(List<PendingProposal> batch) {
        RaftStatus st = raft.status();
        long first = st.lastIndex() + 1;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.requestTimeoutMillis());
        // Register before proposing: a single-node cluster commits and applies inside proposeBatch().
        for (int i = 0; i < batch.size(); i++) {
            Waiter previous = waiters.put(first + i, new Waiter(st.term(), batch.get(i).observer(), deadline));
            if (previous != null) reply(previous.observer, statusReply(CommandReply.Status.UNKNOWN_OUTCOME, "superseded waiter"));
        }
        List<byte[]> payloads = new ArrayList<>(batch.size());
        for (PendingProposal p : batch) payloads.add(p.payload());
        List<ProposeResult> results = raft.proposeBatch(payloads);
        batches++;
        batchedCommands += batch.size();
        maxBatch = Math.max(maxBatch, batch.size());
        for (int i = 0; i < batch.size(); i++) {
            switch (results.get(i)) {
                case ProposeResult.NotLeader nl -> {
                    waiters.remove(first + i);
                    reply(batch.get(i).observer(), CommandReply.newBuilder().setStatus(CommandReply.Status.NOT_LEADER)
                            .setLeaderHint(nl.leaderHint().orElse("")).setTerm(nl.term()).build());
                }
                case ProposeResult.Accepted a -> {
                    if (a.index() != first + i || a.term() != st.term())
                        throw new IllegalStateException("propose appended at " + a + ", expected " + (first + i) + "/" + st.term());
                }
            }
        }
    }

    private void readOnLoop(Command.Get get, byte[] payload, StreamObserver<CommandReply> obs) {
        if (waiters.size() + pendingProposals.size() + readWaiters.size() + pendingGets.size() >= config.maxPendingRequests()) {
            reply(obs, statusReply(CommandReply.Status.OVERLOADED, "too many pending requests"));
            return;
        }
        pendingGets.add(new PendingGet(get, payload, obs));
    }

    /** ReadIndex (ADR 0016): one confirming heartbeat round for all GETs collected this iteration. */
    private void flushReads() {
        if (pendingGets.isEmpty()) return;
        List<PendingGet> batch = List.copyOf(pendingGets);
        pendingGets.clear();
        List<Long> ids = new ArrayList<>(batch.size());
        for (int i = 0; i < batch.size(); i++) ids.add(nextReadId + i);
        switch (raft.requestReadBatch(ids)) {
            case ACCEPTED -> {
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.requestTimeoutMillis());
                for (int i = 0; i < batch.size(); i++) readWaiters.put(ids.get(i), new ReadWaiter(batch.get(i).get(), batch.get(i).observer(), deadline));
                nextReadId += batch.size();
            }
            case NOT_LEADER -> {
                for (PendingGet g : batch) reply(g.observer(), CommandReply.newBuilder().setStatus(CommandReply.Status.NOT_LEADER)
                        .setTerm(raft.currentTerm()).setLeaderHint(raft.status().leaderId().orElse("")).build());
            }
            case NOT_READY -> { // new leader before its term's no-op commits: use the logged GET path instead
                readIndexFallbacks += batch.size();
                for (PendingGet g : batch) pendingProposals.add(new PendingProposal(g.payload(), g.observer()));
            }
        }
    }

    /** Serves confirmed reads from the local state machine; failed or expired reads had no effect. */
    private void serveReads(long now) {
        for (RaftNode.ReadResult r : raft.drainReadResults()) {
            ReadWaiter w = readWaiters.remove(r.id());
            if (w == null) continue; // already expired
            if (!r.confirmed()) {
                reply(w.observer(), CommandReply.newBuilder().setStatus(CommandReply.Status.NOT_LEADER).setTerm(raft.currentTerm())
                        .setLeaderHint(raft.status().leaderId().orElse("")).setMessage("leadership lost before the read was confirmed; it had no effect").build());
                continue;
            }
            // lastApplied >= readIndex: the state reflects every write committed before the read arrived.
            readIndexReads++;
            reply(w.observer(), KvProto.ok(stateMachine.read(w.get().key()), stateMachine.lastApplied()).build());
        }
        for (Iterator<ReadWaiter> it = readWaiters.values().iterator(); it.hasNext(); ) {
            ReadWaiter w = it.next();
            if (now - w.deadlineNanos() >= 0) {
                it.remove();
                reply(w.observer(), statusReply(CommandReply.Status.UNAVAILABLE, "read not confirmed by a majority within the timeout; it had no effect"));
            }
        }
    }

    private void expireWaiters(long now) {
        for (Iterator<Waiter> it = waiters.values().iterator(); it.hasNext(); ) {
            Waiter w = it.next();
            if (now - w.deadlineNanos >= 0) {
                it.remove();
                reply(w.observer, statusReply(CommandReply.Status.UNKNOWN_OUTCOME, "not committed within timeout; retry with the same request id"));
            }
        }
    }

    private void failAllWaiters(CommandReply.Status status, String why) {
        for (Waiter w : waiters.values()) reply(w.observer, statusReply(status, why));
        waiters.clear();
    }

    private void sendToPeer(Message m) {
        if (isolated()) return; // fault switch: the message is lost, as in a partition
        Peer p = peers.get(m.to());
        if (p == null || p.inflight.get() >= MAX_INFLIGHT_PER_PEER) return; // Raft tolerates loss; heartbeats retry
        p.inflight.incrementAndGet();
        p.stub.withDeadlineAfter(PEER_RPC_DEADLINE_MS, TimeUnit.MILLISECONDS).deliver(PeerCodec.toProto(m), new StreamObserver<>() {
            @Override public void onNext(Ack ack) {}
            @Override public void onError(Throwable t) {
                p.inflight.decrementAndGet();
                reconnect(p, t);
            }
            @Override public void onCompleted() { p.inflight.decrementAndGet(); }
        });
    }

    /**
     * After a peer RPC fails, drop the channel's connection and name resolution (rate-limited) so the
     * next send re-resolves DNS. Without this, a healthy TCP connection to a stale address (e.g. a
     * restarted container whose IP now belongs to another peer, which rejects our misaddressed
     * messages) is never re-resolved and the node stays partitioned. Found by the compose smoke test.
     */
    private static void reconnect(Peer p, Throwable t) {
        long now = System.nanoTime(), last = p.lastReconnectNanos.get();
        if (now - last < RECONNECT_INTERVAL_NANOS || !p.lastReconnectNanos.compareAndSet(last, now)) return;
        log("peer " + p.id + " RPC failed (" + Status.fromThrowable(t).getCode() + ": "
                + Status.fromThrowable(t).getDescription() + "); re-resolving and reconnecting");
        p.channel.enterIdle();
        p.channel.resetConnectBackoff();
    }

    // ---------------------------------------------------------------- gRPC services (no consensus state here)

    private final class ClientService extends KvGrpc.KvImplBase {
        @Override public void submit(CommandRequest req, StreamObserver<CommandReply> obs) {
            Command.ClientCommand cmd;
            try {
                cmd = KvProto.fromProto(req);
            } catch (IllegalArgumentException e) {
                reply(obs, statusReply(CommandReply.Status.INVALID_ARGUMENT, e.getMessage()));
                return;
            }
            if (!running) {
                reply(obs, statusReply(CommandReply.Status.UNAVAILABLE, "node not running"));
                return;
            }
            byte[] payload = CommandCodec.encode(cmd);
            Runnable task = config.readIndex() && cmd instanceof Command.Get g ? () -> readOnLoop(g, payload, obs) : () -> submitOnLoop(payload, obs);
            if (!queue.offer(task))
                reply(obs, statusReply(CommandReply.Status.OVERLOADED, "event loop queue full"));
        }

        @Override public void status(StatusRequest req, StreamObserver<NodeStatus> obs) {
            onLoop(obs, () -> nodeStatus());
        }
    }

    private NodeStatus nodeStatus() {
        RaftStatus s = raft.status();
        return NodeStatus.newBuilder().setId(s.id()).setRole(s.role().name()).setTerm(s.term())
                .setLeaderHint(s.leaderId().orElse("")).setLastIndex(s.lastIndex()).setCommitIndex(s.commitIndex())
                .setLastApplied(s.lastApplied()).setPendingRequests(waiters.size()).setSnapshotIndex(s.snapshotIndex()).build();
    }

    /** Runs a read-only query on the loop thread (the owner of all state) and replies from there. */
    private <T> void onLoop(StreamObserver<T> obs, java.util.function.Supplier<T> query) {
        boolean queued = running && queue.offer(() -> {
            T v;
            try {
                v = query.get();
            } catch (RuntimeException e) {
                obs.onError(Status.INTERNAL.withDescription(String.valueOf(e.getMessage())).asRuntimeException());
                return;
            }
            obs.onNext(v);
            obs.onCompleted();
        });
        if (!queued) obs.onError(Status.UNAVAILABLE.withDescription("node busy or stopped").asRuntimeException());
    }

    static final int MAX_LOG_SLICE = 200, MAX_EVENTS_PER_CALL = 200;

    /** Read-only telemetry (ADR 0014). Each answer is this node's own view, computed on the loop thread. */
    private final class ObserveService extends ObserveGrpc.ObserveImplBase {
        @Override public void telemetry(TelemetryRequest req, StreamObserver<NodeTelemetry> obs) {
            onLoop(obs, () -> {
                var st = storage.stats();
                var b = NodeTelemetry.newBuilder().setStatus(nodeStatus()).setBootId(bootId).setStartedAtMs(startedAtMs)
                        .setObservedAtMs(System.currentTimeMillis()).setIsolated(isolated())
                        .setStorage(StorageStats.newBuilder()
                                .setLogBytes(storage.logBytes()).setLogFirstIndex(storage.snapshotIndex() + 1)
                                .setSnapshotTerm(storage.snapshotTerm())
                                .setSnapshotBytes(storage.snapshot().map(x -> (long) x.data().length).orElse(0L))
                                .setLogAppends(st.log().appends()).setFsyncs(st.log().fsyncs())
                                .setFsyncAvgMicros(st.log().fsyncs() == 0 ? 0 : st.log().fsyncNanosTotal() / st.log().fsyncs() / 1000)
                                .setFsyncMaxMicros(st.log().fsyncNanosMax() / 1000).setFsyncLastMicros(st.log().fsyncNanosLast() / 1000)
                                .setHardstateWrites(st.hardStateWrites()).setTruncations(st.truncations()).setTruncatedEntries(st.truncatedEntries())
                                .setSnapshotsTaken(st.snapshotSaves() - snapshotsInstalled).setSnapshotsInstalled(snapshotsInstalled)
                                .setLastSnapshotMillis(TimeUnit.NANOSECONDS.toMillis(st.lastSnapshotSaveNanos()))
                                .setRecoveredEntries(st.recovery().entries()).setRecoveryTruncatedBytes(st.recovery().truncatedTailBytes())
                                .setOpenMillis(TimeUnit.NANOSECONDS.toMillis(st.openNanos()))
                                .setKeys(stateMachine.keyCount()).setDedupEntries(stateMachine.dedupCount())
                                .setSnapshotEvery(config.snapshotEvery())
                                .setProposalBatches(batches).setBatchedCommands(batchedCommands).setMaxBatch(maxBatch)
                                .setReadIndexReads(readIndexReads).setReadIndexFallbacks(readIndexFallbacks));
                raft.progress().forEach((peer, pr) -> b.addProgress(PeerProgress.newBuilder().setId(peer)
                        .setMatchIndex(pr.matchIndex()).setNextIndex(pr.nextIndex())));
                b.addAllEvents(events.after(req.getAfterEventSeq(), MAX_EVENTS_PER_CALL));
                return b.build();
            });
        }

        @Override public void log(LogRequest req, StreamObserver<LogSlice> obs) {
            onLoop(obs, () -> {
                RaftStatus s = raft.status();
                long first = storage.snapshotIndex() + 1;
                int limit = req.getLimit() <= 0 ? 50 : Math.min(MAX_LOG_SLICE, req.getLimit()); // uint32 > 2^31 arrives negative
                long from = req.getFromIndex() == 0 ? Math.max(first, s.lastIndex() - limit + 1) : Math.max(first, req.getFromIndex());
                var b = LogSlice.newBuilder().setFirstAvailable(first).setLastIndex(s.lastIndex()).setCommitIndex(s.commitIndex())
                        .setLastApplied(s.lastApplied()).setSnapshotIndex(storage.snapshotIndex()).setSnapshotTerm(storage.snapshotTerm());
                for (long i = from; i <= s.lastIndex() && i < from + limit; i++) b.addEntries(describe(i));
                return b.build();
            });
        }
    }

    /** Entry metadata only: values are never exposed. */
    private LogEntryInfo describe(long index) {
        LogEntry e;
        try {
            e = storage.entry(index);
        } catch (IOException ex) {
            throw new java.io.UncheckedIOException(ex);
        }
        var b = LogEntryInfo.newBuilder().setIndex(index).setTerm(e.term());
        try {
            switch (CommandCodec.decode(e.payload())) {
                case Command.Noop n -> b.setType("NOOP");
                case Command.ClientCommand cc -> {
                    b.setKey(cc.key()).setClientId(cc.requestId().clientId()).setSequence(cc.requestId().sequence());
                    switch (cc) {
                        case Command.Put p -> b.setType("PUT").setValueBytes(p.value().length);
                        case Command.Get g -> b.setType("GET");
                        case Command.Delete d -> b.setType("DELETE");
                        case Command.Cas c -> b.setType("CAS").setValueBytes(c.value().length);
                    }
                }
            }
        } catch (IllegalArgumentException ex) {
            b.setType("UNDECODABLE");
        }
        return b.build();
    }

    /** Private fault switch, only served when an admin token is configured (ADR 0014). */
    private final class AdminService extends NodeAdminGrpc.NodeAdminImplBase {
        @Override public void setIsolation(IsolationRequest req, StreamObserver<IsolationReply> obs) {
            if (req.getIsolated()) {
                if (req.getTtlSeconds() < 1 || req.getTtlSeconds() > MAX_ISOLATION_SECONDS) {
                    obs.onError(Status.INVALID_ARGUMENT.withDescription("ttl_seconds must be 1.." + MAX_ISOLATION_SECONDS).asRuntimeException());
                    return;
                }
                isolatedUntilNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(req.getTtlSeconds());
            } else {
                isolatedUntilNanos = System.nanoTime();
            }
            obs.onNext(IsolationReply.newBuilder().setIsolated(isolated()).setNodeId(config.id()).build());
            obs.onCompleted();
        }
    }

    /** Requires "authorization: Bearer <token>"; constant-time comparison. */
    static final class TokenCheck implements ServerInterceptor {
        static final Metadata.Key<String> AUTH = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
        private final byte[] expected;

        TokenCheck(String token) { this.expected = ("Bearer " + token).getBytes(java.nio.charset.StandardCharsets.UTF_8); }

        @Override public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
            String got = headers.get(AUTH);
            if (got == null || !java.security.MessageDigest.isEqual(expected, got.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                call.close(Status.UNAUTHENTICATED.withDescription("admin token required"), new Metadata());
                return new ServerCall.Listener<>() {};
            }
            return next.startCall(call, headers);
        }
    }

    private final class PeerService extends RaftPeerGrpc.RaftPeerImplBase {
        @Override public void deliver(Envelope env, StreamObserver<Ack> obs) {
            Message m;
            try {
                m = PeerCodec.fromProto(env);
                if (!m.to().equals(config.id())) throw new IllegalArgumentException("message addressed to " + m.to());
            } catch (IllegalArgumentException e) {
                obs.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
                return;
            }
            if (isolated()) {
                obs.onError(Status.UNAVAILABLE.withDescription("isolated by fault switch").asRuntimeException());
                return;
            }
            if (running) queue.offer(() -> raft.handle(m)); // dropped if full: Raft retries
            obs.onNext(Ack.getDefaultInstance());
            obs.onCompleted();
        }
    }

    // ---------------------------------------------------------------- helpers and lifecycle

    private static CommandReply statusReply(CommandReply.Status s, String message) {
        return CommandReply.newBuilder().setStatus(s).setMessage(message == null ? "" : message).build();
    }

    private static void reply(StreamObserver<CommandReply> obs, CommandReply r) {
        try {
            obs.onNext(r);
            obs.onCompleted();
        } catch (RuntimeException e) {
            // Client already cancelled; nothing to do. Never let a dead client break the loop.
        }
    }

    public Throwable fatalError() { return fatal; }

    static void log(String msg) { System.err.println(java.time.Instant.now() + " " + msg); }

    /** Graceful stop: listeners first, then the loop, then storage (the loop is its only user). */
    @Override public void close() throws IOException {
        running = false;
        for (Server s : new Server[] {clientServer, peerServer, adminServer}) if (s != null) s.shutdown();
        try {
            for (Server s : new Server[] {clientServer, peerServer, adminServer}) if (s != null) s.awaitTermination(5, TimeUnit.SECONDS);
            loop.interrupt();
            loop.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!loop.isAlive()) failAllWaiters(CommandReply.Status.UNKNOWN_OUTCOME, "node shutting down");
        for (Peer p : peers.values()) p.channel.shutdownNow();
        grpcExecutor.shutdownNow();
        storage.close();
    }
}
