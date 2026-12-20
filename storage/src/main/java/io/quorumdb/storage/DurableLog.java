package io.quorumdb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

/**
 * Append-only, checksummed, single-file log.
 *
 * <pre>
 * frame := u32 magic | u8 frameVersion | u32 payloadLen | i64 index | i64 term | u32 headerCrc
 *          | payload | u32 payloadCrc
 * headerCrc = crc32c(magic..term); payloadCrc = crc32c(payload). Big-endian.
 * The separate header checksum means a corrupted length field is detected instead of being mistaken
 * for a torn tail (which would silently drop the following, possibly committed, entries).
 * </pre>
 *
 * <p>Durability: {@link #append} and {@link #truncateSuffix} return only after FileChannel.force(true).
 * A caller may acknowledge an entry only after append returns.
 *
 * <p>Recovery rule: the only data discarded is a <em>demonstrably incomplete tail</em>: a final frame
 * whose declared length runs past end-of-file, a final fragment shorter than a header, or a tail that
 * is entirely zero bytes (some filesystems extend the file size before data reaches disk). A complete
 * header or frame with a bad checksum, bad magic followed by non-zero data, an index gap
 * or a decreasing term is fatal ({@link CorruptLogException}); it is never truncated, because it may be
 * a committed entry.
 *
 * <p>Compaction (M4): the log may start after index 1. Its <em>base</em> is the index just before the
 * first entry (0 for an uncompacted log). A non-empty file's base comes from its first frame; an empty
 * file's base is supplied by the owner (the snapshot index). {@link #compactTo} rewrites the file
 * atomically, so a crash leaves either the old or the new file, never a mix.
 *
 * <p>Not thread-safe: one owner serializes all calls. Once an I/O error occurs during a write the log
 * is poisoned and every later call fails, because the on-disk state is no longer known.
 */
public final class DurableLog implements AutoCloseable {
    static final int MAGIC = 0x51444231; // "QDB1"
    static final byte FRAME_VERSION = 1;
    static final int HEADER_BYTES = 4 + 1 + 4 + 8 + 8 + 4;
    static final int TRAILER_BYTES = 4;
    public static final int MAX_PAYLOAD_BYTES = 1 << 20;

    /** What recovery found: number of valid entries replayed and bytes of incomplete tail removed. */
    public record Recovery(long entries, long truncatedTailBytes) {}

    /** Counters since open: append calls and FileChannel.force calls with their latency (telemetry only). */
    public record Stats(long appends, long fsyncs, long fsyncNanosTotal, long fsyncNanosMax, long fsyncNanosLast) {}

    private final Path file;
    private FileChannel channel;
    private final Recovery recovery;
    private long base;
    private long[] offsets = new long[1024]; // offsets[i] = file offset of entry index i+1
    private long[] terms = new long[1024];
    private int count;
    private long end;
    private boolean failed;
    private long appends, fsyncs, fsyncNanosTotal, fsyncNanosMax, fsyncNanosLast;

    private DurableLog(Path file, FileChannel channel, long baseIfEmpty, Consumer<LogEntry> replay) throws IOException {
        this.file = file;
        this.channel = channel;
        this.base = baseIfEmpty;
        this.recovery = recover(replay);
    }

    /** Opens (creating if absent) and recovers the log, passing each valid entry to {@code replay} in order. */
    public static DurableLog open(Path file, Consumer<LogEntry> replay) throws IOException {
        return open(file, 0, replay);
    }

    /** As {@link #open(Path, Consumer)}; {@code baseIfEmpty} is the base used when the file holds no complete frame. */
    public static DurableLog open(Path file, long baseIfEmpty, Consumer<LogEntry> replay) throws IOException {
        if (baseIfEmpty < 0) throw new IllegalArgumentException("base must be >= 0");
        boolean created = !Files.exists(file);
        FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            if (created) AtomicFiles.forceDirectory(file.toAbsolutePath().getParent()); // make the new dir entry durable
            return new DurableLog(file, ch, baseIfEmpty, replay);
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
    }

    public Recovery recovery() { return recovery; }
    public long lastIndex() { return base + count; }
    /** Index just before the first entry: 0 unless compacted. */
    public long baseIndex() { return base; }
    public long lastTerm() { return count == 0 ? 0 : terms[count - 1]; }
    public long sizeBytes() { return end; }
    public Stats stats() { return new Stats(appends, fsyncs, fsyncNanosTotal, fsyncNanosMax, fsyncNanosLast); }

    private void force() throws IOException {
        long t0 = System.nanoTime();
        channel.force(true);
        long took = System.nanoTime() - t0;
        fsyncs++;
        fsyncNanosTotal += took;
        fsyncNanosMax = Math.max(fsyncNanosMax, took);
        fsyncNanosLast = took;
    }

    private Recovery recover(Consumer<LogEntry> replay) throws IOException {
        long size = channel.size();
        long pos = 0;
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        while (pos < size) {
            if (size - pos < HEADER_BYTES) break; // torn header at tail
            header.clear();
            readFully(header, pos);
            header.flip();
            int magic = header.getInt();
            byte version = header.get();
            int len = header.getInt();
            long index = header.getLong();
            long term = header.getLong();
            int headerCrc = header.getInt();
            if (magic != MAGIC) {
                if (isZeroTail(pos, size)) break;
                throw new CorruptLogException("bad magic at offset " + pos);
            }
            if (crc(header.array(), 0, HEADER_BYTES - 4) != headerCrc)
                throw new CorruptLogException("header checksum mismatch at offset " + pos);
            if (version != FRAME_VERSION) throw new CorruptLogException("unknown frame version " + version + " at offset " + pos);
            if (len < 0 || len > MAX_PAYLOAD_BYTES) throw new CorruptLogException("bad payload length " + len + " at offset " + pos);
            long frameEnd = pos + HEADER_BYTES + len + TRAILER_BYTES;
            if (frameEnd > size) break; // torn body at tail
            ByteBuffer body = ByteBuffer.allocate(len + TRAILER_BYTES);
            readFully(body, pos + HEADER_BYTES);
            body.flip();
            byte[] payload = new byte[len];
            body.get(payload);
            if (crc(payload, 0, len) != body.getInt())
                throw new CorruptLogException("checksum mismatch in complete frame at offset " + pos + " (index " + index + ")");
            if (count == 0) {
                if (index < 1) throw new CorruptLogException("bad first index " + index);
                base = index - 1; // a compacted log starts after its snapshot
            }
            if (index != base + count + 1) throw new CorruptLogException("index gap: expected " + (base + count + 1) + " found " + index);
            if (term < lastTerm()) throw new CorruptLogException("term decreased at index " + index);
            replay.accept(new LogEntry(index, term, payload));
            track(pos, term);
            pos = frameEnd;
        }
        long truncated = size - pos;
        if (truncated > 0) {
            channel.truncate(pos);
            channel.force(true);
        }
        end = pos;
        return new Recovery(count, truncated);
    }

    /**
     * Term of the entry at {@code index}; 0 for index 0 (the empty prefix). O(1), in memory. The term of a
     * compacted base is not stored here (the snapshot holds it).
     */
    public long termAt(long index) {
        if (index == 0) return 0;
        if (index <= base || index > lastIndex()) throw new IllegalArgumentException("no entry " + index + " (log holds " + (base + 1) + ".." + lastIndex() + ")");
        return terms[(int) (index - base) - 1];
    }

    /** Reads one entry back from disk, re-verifying its payload checksum. */
    public LogEntry read(long index) throws IOException {
        checkUsable();
        if (index <= base || index > lastIndex()) throw new IllegalArgumentException("no entry " + index);
        int slot = (int) (index - base) - 1;
        long off = offsets[slot];
        long next = slot == count - 1 ? end : offsets[slot + 1];
        ByteBuffer buf = ByteBuffer.allocate((int) (next - off));
        readFully(buf, off);
        buf.flip();
        buf.position(4 + 1);
        int len = buf.getInt();
        buf.position(HEADER_BYTES);
        byte[] payload = new byte[len];
        buf.get(payload);
        if (crc(payload, 0, len) != buf.getInt()) throw new CorruptLogException("checksum mismatch reading index " + index);
        return new LogEntry(index, terms[slot], payload);
    }

    /** Appends contiguous entries and forces them to stable storage before returning. */
    public void append(List<LogEntry> entries) throws IOException {
        checkUsable();
        if (entries.isEmpty()) return;
        long expectIndex = lastIndex() + 1, prevTerm = lastTerm();
        for (LogEntry e : entries) {
            if (e.index() != expectIndex++) throw new IllegalArgumentException("non-contiguous index " + e.index());
            if (e.term() < prevTerm) throw new IllegalArgumentException("term decreased at index " + e.index());
            prevTerm = e.term();
        }
        ByteBuffer buf = encode(entries);
        try {
            long pos = end;
            while (buf.hasRemaining()) pos += channel.write(buf, pos);
            force(); // durability barrier: content and size reach stable storage
            appends++;
        } catch (IOException e) {
            failed = true;
            throw e;
        }
        long pos = end;
        for (LogEntry e : entries) {
            track(pos, e.term());
            pos += HEADER_BYTES + e.payloadUnsafe().length + TRAILER_BYTES;
        }
        end = pos;
    }

    /**
     * Durably removes all entries with index >= fromIndex (Raft conflicting-suffix repair). The caller
     * is responsible for never truncating committed entries.
     */
    public void truncateSuffix(long fromIndex) throws IOException {
        checkUsable();
        if (fromIndex <= base) throw new IllegalArgumentException("cannot truncate compacted index " + fromIndex + " (base " + base + ")");
        if (fromIndex > lastIndex()) return;
        long newEnd = offsets[(int) (fromIndex - base) - 1];
        try {
            channel.truncate(newEnd);
            force();
        } catch (IOException e) {
            failed = true;
            throw e;
        }
        count = (int) (fromIndex - base) - 1;
        end = newEnd;
    }

    /**
     * Durably discards every entry with index <= newBase (log compaction after a snapshot at newBase).
     * Entries after newBase are kept. newBase may exceed lastIndex (snapshot installed past our log),
     * leaving an empty log whose base the owner must supply on the next open.
     *
     * <p>Rewrites the whole retained suffix via temp + force + atomic rename + directory force:
     * O(retained bytes). shortcut: retained suffix is buffered in memory; it is normally the short
     * uncommitted tail. Stream it if snapshots are ever taken far behind lastIndex.
     */
    public void compactTo(long newBase) throws IOException {
        checkUsable();
        if (newBase < base) throw new IllegalArgumentException("compaction cannot move base backwards");
        if (newBase == base) return;
        List<LogEntry> keep = new ArrayList<>();
        for (long i = newBase + 1; i <= lastIndex(); i++) keep.add(read(i));
        try {
            AtomicFiles.write(file, encode(keep).array());
            FileChannel reopened = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
            channel.close();
            channel = reopened;
        } catch (IOException e) {
            failed = true; // file is old or new, but we no longer know which: restart and recover
            throw e;
        }
        base = newBase;
        count = 0;
        long pos = 0;
        for (LogEntry e : keep) {
            track(pos, e.term());
            pos += HEADER_BYTES + e.payloadUnsafe().length + TRAILER_BYTES;
        }
        end = pos;
    }

    private static ByteBuffer encode(List<LogEntry> entries) {
        int bytes = 0;
        for (LogEntry e : entries) bytes += HEADER_BYTES + e.payloadUnsafe().length + TRAILER_BYTES;
        ByteBuffer buf = ByteBuffer.allocate(bytes);
        for (LogEntry e : entries) {
            int start = buf.position();
            byte[] p = e.payloadUnsafe();
            buf.putInt(MAGIC).put(FRAME_VERSION).putInt(p.length).putLong(e.index()).putLong(e.term());
            buf.putInt(crc(buf.array(), start, HEADER_BYTES - 4));
            buf.put(p).putInt(crc(p, 0, p.length));
        }
        buf.flip();
        return buf;
    }

    private static int crc(byte[] b, int off, int len) {
        CRC32C c = new CRC32C();
        c.update(b, off, len);
        return (int) c.getValue();
    }

    private void track(long offset, long term) {
        if (count == offsets.length) {
            offsets = Arrays.copyOf(offsets, count * 2);
            terms = Arrays.copyOf(terms, count * 2);
        }
        offsets[count] = offset;
        terms[count] = term;
        count++;
    }

    private boolean isZeroTail(long from, long size) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(8192);
        for (long pos = from; pos < size; ) {
            buf.clear().limit((int) Math.min(buf.capacity(), size - pos));
            readFully(buf, pos);
            for (int i = 0; i < buf.position(); i++) if (buf.get(i) != 0) return false;
            pos += buf.position();
        }
        return true;
    }

    private void readFully(ByteBuffer buf, long pos) throws IOException {
        while (buf.hasRemaining()) {
            int n = channel.read(buf, pos);
            if (n < 0) throw new IOException("unexpected EOF at " + pos);
            pos += n;
        }
    }

    private void checkUsable() {
        if (failed) throw new IllegalStateException("log is unusable after an I/O failure; restart and recover");
        if (!channel.isOpen()) throw new IllegalStateException("log is closed");
    }

    @Override public void close() throws IOException { channel.close(); }
}
