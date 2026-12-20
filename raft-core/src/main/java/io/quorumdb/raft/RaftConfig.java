package io.quorumdb.raft;

/**
 * Timing is in abstract ticks driven by the owner (fake clock in tests, a monotonic scheduler in a
 * real node). Safety never depends on these values; only liveness does.
 */
public record RaftConfig(int electionTimeoutMinTicks, int electionTimeoutMaxTicks, int heartbeatTicks,
                         int maxEntriesPerAppend, int maxBytesPerAppend) {
    public static final RaftConfig DEFAULT = new RaftConfig(10, 20, 3, 64, 512 * 1024);

    public RaftConfig {
        if (heartbeatTicks < 1 || electionTimeoutMinTicks <= heartbeatTicks || electionTimeoutMaxTicks <= electionTimeoutMinTicks)
            throw new IllegalArgumentException("need 1 <= heartbeat < electionMin < electionMax");
        if (maxEntriesPerAppend < 1 || maxBytesPerAppend < 1) throw new IllegalArgumentException("batch limits must be >= 1");
    }
}
