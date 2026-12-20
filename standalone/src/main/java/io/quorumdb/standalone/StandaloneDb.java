package io.quorumdb.standalone;

import io.quorumdb.kv.Command;
import io.quorumdb.kv.CommandCodec;
import io.quorumdb.kv.KvStateMachine;
import io.quorumdb.kv.Result;
import io.quorumdb.storage.AtomicFiles;
import io.quorumdb.storage.CorruptLogException;
import io.quorumdb.storage.DirectoryLock;
import io.quorumdb.storage.DurableLog;
import io.quorumdb.storage.LogEntry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Single-node durable KV database. Commit point = durable log append: a command is committed once
 * its record is forced to disk, and only then applied and answered.
 *
 * <p>Data directory: {@code LOCK} (OS lock), {@code IDENTITY} (format + mode, published atomically),
 * {@code log.qdb} (the write-ahead log, which is the only source of truth; the KV map is rebuilt
 * from it on every open).
 *
 * <p>Concurrency: one writer lock serializes append + apply, so log order == apply order. The lock
 * is held across fsync (no group commit yet), so throughput is bounded by fsync latency.
 */
public final class StandaloneDb implements AutoCloseable {
    static final String IDENTITY_FILE = "IDENTITY";
    static final String LOG_FILE = "log.qdb";
    static final byte[] IDENTITY = "quorumdb\nformat=1\nmode=standalone\n".getBytes(StandardCharsets.UTF_8);
    /** Standalone mode has no elections; every record uses term 0. */
    static final long TERM = 0;

    private final DirectoryLock lock;
    private final DurableLog log;
    private final KvStateMachine stateMachine;
    private final ReentrantLock writer = new ReentrantLock();
    private boolean failed;

    private StandaloneDb(DirectoryLock lock, DurableLog log, KvStateMachine stateMachine) {
        this.lock = lock;
        this.log = log;
        this.stateMachine = stateMachine;
    }

    public static StandaloneDb open(Path dir) throws IOException {
        return open(dir, new KvStateMachine());
    }

    static StandaloneDb open(Path dir, KvStateMachine sm) throws IOException {
        Files.createDirectories(dir);
        DirectoryLock lock = DirectoryLock.acquire(dir);
        try {
            checkOrCreateIdentity(dir);
            DurableLog log = DurableLog.open(dir.resolve(LOG_FILE), e -> replay(sm, e));
            return new StandaloneDb(lock, log, sm);
        } catch (UncheckedIOException e) {
            lock.close();
            throw e.getCause();
        } catch (IOException | RuntimeException e) {
            lock.close();
            throw e;
        }
    }

    private static void replay(KvStateMachine sm, LogEntry e) {
        Command c;
        try {
            c = CommandCodec.decode(e.payload());
        } catch (IllegalArgumentException ex) {
            // Checksum passed but content is invalid: a bug or undetected corruption. Fail closed.
            throw new UncheckedIOException(new CorruptLogException("entry " + e.index() + " does not decode: " + ex.getMessage()));
        }
        sm.apply(e.index(), c);
    }

    private static void checkOrCreateIdentity(Path dir) throws IOException {
        Path id = dir.resolve(IDENTITY_FILE);
        if (Files.exists(id)) {
            if (!java.util.Arrays.equals(Files.readAllBytes(id), IDENTITY))
                throw new IOException(dir + " is not a QuorumDB standalone v1 data directory (IDENTITY mismatch)");
            return;
        }
        if (Files.exists(dir.resolve(LOG_FILE)))
            throw new CorruptLogException(dir + " has a log but no IDENTITY; refusing to guess its format");
        AtomicFiles.write(id, IDENTITY); // published before the log exists, so a log always has an identity
    }

    /**
     * Durably logs, applies and returns the committed result.
     *
     * @throws IOException if the append failed. The outcome is then UNKNOWN: the record may or may not
     *     be on disk and may take effect on the next open. The database refuses further commands.
     */
    public Result submit(Command command) throws IOException {
        writer.lock();
        try {
            if (failed) throw new IllegalStateException("database failed after an I/O error; reopen to recover");
            long index = log.lastIndex() + 1;
            try {
                log.append(List.of(new LogEntry(index, TERM, CommandCodec.encode(command))));
            } catch (IOException | RuntimeException e) {
                failed = true;
                throw e;
            }
            return stateMachine.apply(index, command);
        } finally {
            writer.unlock();
        }
    }

    public record Stats(long lastIndex, int keys, int dedupEntries, long logBytes, DurableLog.Recovery recovery) {}

    public Stats stats() {
        writer.lock();
        try {
            return new Stats(log.lastIndex(), stateMachine.keyCount(), stateMachine.dedupCount(), log.sizeBytes(), log.recovery());
        } finally {
            writer.unlock();
        }
    }

    @Override public void close() throws IOException {
        writer.lock();
        try {
            try { log.close(); } finally { lock.close(); }
        } finally {
            writer.unlock();
        }
    }
}
