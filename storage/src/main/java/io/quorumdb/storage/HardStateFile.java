package io.quorumdb.storage;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * Raft hard state (currentTerm + votedFor), always written together in one atomic file publication,
 * so a crash can never leave a new term with an old vote or vice versa.
 *
 * <pre>u32 magic "QDHS" | u8 version=1 | i64 term | u16 votedForLen (0 = none) | votedFor UTF-8 | u32 crc32c</pre>
 */
public final class HardStateFile {
    static final int MAGIC = 0x51444853; // "QDHS"
    static final byte VERSION = 1;

    public record HardState(long term, Optional<String> votedFor) {
        public HardState {
            if (term < 0) throw new IllegalArgumentException("term must be >= 0");
            if (votedFor == null) throw new IllegalArgumentException("votedFor must not be null");
        }
    }

    private HardStateFile() {}

    /** Empty if the file does not exist. A present but invalid file is fatal. */
    public static Optional<HardState> read(Path file) throws IOException {
        if (!Files.exists(file)) return Optional.empty();
        byte[] bytes = Files.readAllBytes(file);
        try {
            ByteBuffer b = ByteBuffer.wrap(bytes);
            if (b.getInt() != MAGIC) throw new CorruptLogException("bad hard-state magic in " + file);
            if (b.get() != VERSION) throw new CorruptLogException("unknown hard-state version in " + file);
            long term = b.getLong();
            int len = Short.toUnsignedInt(b.getShort());
            byte[] vote = new byte[len];
            b.get(vote);
            int stored = b.getInt();
            if (b.hasRemaining() || crc(bytes, bytes.length - 4) != stored)
                throw new CorruptLogException("hard-state checksum mismatch in " + file);
            return Optional.of(new HardState(term,
                    len == 0 ? Optional.empty() : Optional.of(new String(vote, StandardCharsets.UTF_8))));
        } catch (BufferUnderflowException e) {
            throw new CorruptLogException("truncated hard-state file " + file);
        }
    }

    /** Durable when this returns: temp + force + atomic rename + directory force. */
    public static void write(Path file, HardState state) throws IOException {
        byte[] vote = state.votedFor().map(v -> v.getBytes(StandardCharsets.UTF_8)).orElse(new byte[0]);
        if (vote.length > 0xFFFF) throw new IllegalArgumentException("votedFor too long");
        ByteBuffer b = ByteBuffer.allocate(4 + 1 + 8 + 2 + vote.length + 4);
        b.putInt(MAGIC).put(VERSION).putLong(state.term()).putShort((short) vote.length).put(vote);
        b.putInt(crc(b.array(), b.position()));
        AtomicFiles.write(file, b.array());
    }

    private static int crc(byte[] b, int len) {
        CRC32C c = new CRC32C();
        c.update(b, 0, len);
        return (int) c.getValue();
    }
}
