package io.quorumdb.raft;

import java.util.Optional;

/** Point-in-time view of one node's own state (not an authoritative cluster view). */
public record RaftStatus(String id, RaftNode.Role role, long term, Optional<String> votedFor,
                         Optional<String> leaderId, long lastIndex, long lastTerm, long commitIndex, long lastApplied,
                         long snapshotIndex) {}
