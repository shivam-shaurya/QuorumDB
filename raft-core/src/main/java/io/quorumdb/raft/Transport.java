package io.quorumdb.raft;

/** Outbound messages. Called only after any persistence the message depends on has completed. */
@FunctionalInterface
public interface Transport {
    void send(Message message);
}
