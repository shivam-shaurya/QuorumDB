package io.quorumdb.node;

import io.quorumdb.contracts.observe.NodeEvent;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/** Bounded, sequence-numbered event log for telemetry. Owned by the event loop (not thread-safe). */
final class NodeEvents {
    static final int CAPACITY = 500;
    private final ArrayDeque<NodeEvent> ring = new ArrayDeque<>();
    private long seq;

    void add(String type, String message) {
        if (ring.size() == CAPACITY) ring.removeFirst();
        ring.addLast(NodeEvent.newBuilder().setSeq(++seq).setTimeMs(System.currentTimeMillis()).setType(type).setMessage(message).build());
        NodeServer.log("event " + type + ": " + message);
    }

    /** Events with seq > after, oldest first, at most max. */
    List<NodeEvent> after(long after, int max) {
        List<NodeEvent> out = new ArrayList<>();
        for (NodeEvent e : ring) {
            if (e.getSeq() <= after) continue;
            out.add(e);
            if (out.size() == max) break;
        }
        return out;
    }
}
