package io.quorumdb.raft;

import io.quorumdb.storage.LogEntry;
import io.quorumdb.storage.SnapshotFile.Snapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * In-memory RaftStorage for deterministic tests and the simulator. Every write is "durable" the
 * moment it returns, matching DurableRaftStorage's synchronous force; keeping this object across a
 * simulated crash models intact disks. Validation mirrors DurableLog.
 */
public final class MemoryRaftStorage implements RaftStorage {
    private long term;
    private Optional<String> votedFor = Optional.empty();
    private final List<LogEntry> log = new ArrayList<>(); // entries snapshotIndex+1 ..
    private Optional<Snapshot> snapshot = Optional.empty();
    private long base, baseTerm;

    @Override public long currentTerm() { return term; }
    @Override public Optional<String> votedFor() { return votedFor; }
    @Override public void saveHardState(long term, Optional<String> votedFor) {
        if (term < this.term) throw new IllegalStateException("term must never decrease");
        this.term = term;
        this.votedFor = votedFor;
    }

    @Override public long lastIndex() { return base + log.size(); }
    @Override public long termAt(long index) {
        if (index == base) return baseTerm;
        if (index < base) throw new IllegalArgumentException("index " + index + " is compacted (snapshot at " + base + ")");
        return entry(index).term();
    }
    @Override public LogEntry entry(long index) {
        if (index <= base || index > lastIndex()) throw new IllegalArgumentException("no entry " + index);
        return log.get((int) (index - base) - 1);
    }

    @Override public void append(List<LogEntry> entries) {
        long expect = lastIndex() + 1, prevTerm = termAt(lastIndex());
        for (LogEntry e : entries) {
            if (e.index() != expect++ || e.term() < prevTerm) throw new IllegalArgumentException("bad append " + e.index());
            prevTerm = e.term();
        }
        log.addAll(entries);
    }

    @Override public void truncateSuffix(long fromIndex) {
        if (fromIndex <= base) throw new IllegalArgumentException("cannot truncate compacted index " + fromIndex);
        while (lastIndex() >= fromIndex) log.remove(log.size() - 1);
    }

    @Override public long snapshotIndex() { return base; }
    @Override public long snapshotTerm() { return baseTerm; }
    @Override public Optional<Snapshot> snapshot() { return snapshot; }

    @Override public void saveSnapshot(Snapshot s) {
        if (s.lastIndex() <= base) throw new IllegalArgumentException("snapshot " + s.lastIndex() + " not after " + base);
        boolean keepSuffix = s.lastIndex() <= lastIndex() && termAt(s.lastIndex()) == s.lastTerm();
        List<LogEntry> suffix = keepSuffix ? new ArrayList<>(log.subList((int) (s.lastIndex() - base), log.size())) : List.of();
        snapshot = Optional.of(s);
        base = s.lastIndex();
        baseTerm = s.lastTerm();
        log.clear();
        log.addAll(suffix);
    }
}
