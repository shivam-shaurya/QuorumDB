package io.quorumdb.raft;

import java.util.Optional;

public sealed interface ProposeResult {
    /** Appended durably to the leader's log at (index, term). NOT committed yet. */
    record Accepted(long index, long term) implements ProposeResult {}

    /** Definitively not appended. leaderHint is only a hint. */
    record NotLeader(Optional<String> leaderHint, long term) implements ProposeResult {}
}
