package io.quorumdb.client;

import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.quorumdb.contracts.KvProto;
import io.quorumdb.contracts.kv.CommandReply;
import io.quorumdb.contracts.kv.CommandRequest;
import io.quorumdb.contracts.kv.KvGrpc;
import io.quorumdb.contracts.kv.NodeStatus;
import io.quorumdb.contracts.kv.StatusRequest;
import io.quorumdb.kv.Command;
import java.net.ConnectException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Cluster client with bounded retries (ADR 0012). One logical request keeps its RequestId across every
 * retry, so the replicated dedup table makes retries safe. Leader hints are only hints.
 *
 * <p>Outcome rules: any reply OK → Committed. INVALID_ARGUMENT → Failed. Once any attempt could have
 * been appended (UNKNOWN_OUTCOME reply, deadline exceeded, connection lost after sending), the request
 * stays ambiguous unless a later attempt returns OK; a deadline then yields Unknown, never "not written".
 * Thread-safe.
 */
public final class QuorumClient implements AutoCloseable {
    private final List<String> ids = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<KvGrpc.KvBlockingStub> stubs = new ArrayList<>();
    private final String clientId;
    private final AtomicLong sequence = new AtomicLong();
    private final Duration overallDeadline;
    private final Duration attemptTimeout;
    private volatile int preferred;

    /** @param endpoints "id=host:port" (enables leader hints) or plain "host:port" */
    public QuorumClient(List<String> endpoints, String clientId, Duration overallDeadline, Duration attemptTimeout) {
        if (endpoints.isEmpty()) throw new IllegalArgumentException("no endpoints");
        for (String e : endpoints) {
            String[] kv = e.split("=", 2);
            ids.add(kv.length == 2 ? kv[0] : e);
            ManagedChannel ch = Grpc.newChannelBuilder(kv.length == 2 ? kv[1] : e, InsecureChannelCredentials.create()).build();
            channels.add(ch);
            stubs.add(KvGrpc.newBlockingStub(ch));
        }
        this.clientId = clientId;
        this.overallDeadline = overallDeadline;
        this.attemptTimeout = attemptTimeout;
    }

    /** A fresh logical request id (fresh reads need fresh ids; retries reuse the old one). */
    public Command.RequestId nextId() { return new Command.RequestId(clientId, sequence.getAndIncrement()); }

    public Outcome submit(Command.ClientCommand cmd) {
        CommandRequest req = KvProto.toProto(cmd);
        long deadline = System.nanoTime() + overallDeadline.toNanos();
        boolean ambiguous = false;
        String last = "no attempt";
        int target = preferred;
        for (int attempt = 0; ; attempt++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            boolean retryNow = false;
            try {
                CommandReply r = stubs.get(target)
                        .withDeadlineAfter(Math.min(attemptTimeout.toNanos(), remaining), TimeUnit.NANOSECONDS).submit(req);
                last = ids.get(target) + ": " + r.getStatus() + (r.getMessage().isEmpty() ? "" : " (" + r.getMessage() + ")");
                switch (r.getStatus()) {
                    case OK -> {
                        preferred = target;
                        return new Outcome.Committed(KvProto.result(r), r.getLogIndex(), ids.get(target));
                    }
                    case INVALID_ARGUMENT -> { return new Outcome.Failed(last); }
                    case NOT_LEADER -> {
                        int hinted = ids.indexOf(r.getLeaderHint());
                        if (hinted >= 0 && hinted != target) { target = hinted; retryNow = true; }
                        else target = next(target);
                    }
                    case UNKNOWN_OUTCOME -> { ambiguous = true; target = next(target); }
                    default -> target = next(target); // UNAVAILABLE / OVERLOADED: definitively not appended
                }
            } catch (StatusRuntimeException e) {
                last = ids.get(target) + ": " + e.getStatus().getCode() + " " + e.getStatus().getDescription();
                // A refused connection means the request never left this process; anything else might have.
                if (!(e.getCause() instanceof ConnectException)) ambiguous = true;
                target = next(target);
            }
            if (!retryNow) sleepBackoff(attempt, deadline);
        }
        return ambiguous ? new Outcome.Unknown("deadline exceeded; last: " + last)
                         : new Outcome.Failed("no node accepted the request before the deadline; last: " + last);
    }

    /** Each node's own view (not authoritative); entries are null for unreachable nodes. */
    public Map<String, NodeStatus> statuses() {
        Map<String, NodeStatus> out = new LinkedHashMap<>();
        for (int i = 0; i < stubs.size(); i++) {
            try {
                out.put(ids.get(i), stubs.get(i).withDeadlineAfter(1, TimeUnit.SECONDS).status(StatusRequest.getDefaultInstance()));
            } catch (StatusRuntimeException e) {
                out.put(ids.get(i), null);
            }
        }
        return out;
    }

    private int next(int i) { return (i + 1) % stubs.size(); }

    /** Exponential backoff with full jitter, capped at 1 s and at the remaining deadline. */
    private static void sleepBackoff(int attempt, long deadline) {
        long capMs = Math.min(1000, 20L << Math.min(attempt, 6));
        long ms = ThreadLocalRandom.current().nextLong(capMs / 2, capMs + 1);
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
        try {
            Thread.sleep(Math.max(0, Math.min(ms, remainingMs)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override public void close() {
        for (ManagedChannel c : channels) c.shutdownNow();
    }
}
