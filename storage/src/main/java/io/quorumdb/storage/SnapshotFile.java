package io.quorumdb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * One durable snapshot: the state-machine image covering every entry up to and including
 * {@code lastIndex} (whose term is {@code lastTerm}). The data is opaque to this layer.
 *
 * <pre>u32 magic "QDSN" | u8 version=1 | i64 lastIndex | i64 lastTerm | u32 dataLen | data | u32 crc32c(all preceding)</pre>
 *
 * <p>Published with {@link AtomicFiles#write}: after a crash the file is the complete old snapshot or
 * the complete new one. A present but invalid file is fatal: the log prefix it replaced is gone, so
 * there is nothing to fall back to.
 *
 * <p>shortcut: the whole snapshot is one in-memory byte array (max {@link #MAX_DATA_BYTES}); stream it
 * to and from disk when datasets approach the heap size.
 */
public final class SnapshotFile {
    static final int MAGIC = 0x5144534E; // "QDSN"
    static final byte VERSION = 1;
    static final int OVERHEAD = 4 + 1 + 8 + 8 + 4 + 4;
    public static final int MAX_DATA_BYTES = 1 << 30;

    public record Snapshot(long lastIndex, long lastTerm, byte[] data) {
        public Snapshot {
            if (lastIndex < 1 || lastTerm < 1) throw new IllegalArgumentException("snapshot index and term must be >= 1");
            if (data.length > MAX_DATA_BYTES) throw new IllegalArgumentException("snapshot too large: " + data.length);
        }
        /** The array itself, not a copy: snapshots are immutable by convention and can be large. */
        @Override public byte[] data() { return data; }
        @Override public String toString() { return "Snapshot[lastIndex=" + lastIndex + ", lastTerm=" + lastTerm + ", bytes=" + data.length + "]"; }
    }

    private SnapshotFile() {}

    /** Empty if the file does not exist. */
    public static Optional<Snapshot> read(Path file) throws IOException {
        if (!Files.exists(file)) return Optional.empty();
        byte[] bytes = Files.readAllBytes(file);
        if (bytes.length < OVERHEAD) throw new CorruptLogException("truncated snapshot " + file);
        ByteBuffer b = ByteBuffer.wrap(bytes);
        if (b.getInt() != MAGIC) throw new CorruptLogException("bad snapshot magic in " + file);
        if (b.get() != VERSION) throw new CorruptLogException("unknown snapshot version in " + file);
        long index = b.getLong(), term = b.getLong();
        int len = b.getInt();
        if (len < 0 || len != bytes.length - OVERHEAD) throw new CorruptLogException("snapshot length mismatch in " + file);
        byte[] data = new byte[len];
        b.get(data);
        if (crc(bytes, bytes.length - 4) != b.getInt()) throw new CorruptLogException("snapshot checksum mismatch in " + file);
        try {
            return Optional.of(new Snapshot(index, term, data));
        } catch (IllegalArgumentException e) {
            throw new CorruptLogException("invalid snapshot header in " + file + ": " + e.getMessage());
        }
    }

    /** Durable when this returns. */
    public static void write(Path file, Snapshot s) throws IOException {
        ByteBuffer b = ByteBuffer.allocate(OVERHEAD + s.data().length);
        b.putInt(MAGIC).put(VERSION).putLong(s.lastIndex()).putLong(s.lastTerm()).putInt(s.data().length).put(s.data());
        b.putInt(crc(b.array(), b.position()));
        AtomicFiles.write(file, b.array());
    }

    private static int crc(byte[] b, int len) {
        CRC32C c = new CRC32C();
        c.update(b, 0, len);
        return (int) c.getValue();
    }
}
