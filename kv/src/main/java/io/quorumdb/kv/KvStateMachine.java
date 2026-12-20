package io.quorumdb.kv;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Comparator;
import java.util.Map;
import java.util.OptionalLong;

/**
 * Deterministic in-memory KV state machine. apply() depends only on (current state, index, command):
 * no clocks, randomness or I/O, so replaying the same committed log on any node yields identical
 * state and identical results.
 *
 * <p>Not thread-safe: the owner (standalone DB writer lock, later the Raft event loop) serializes calls.
 *
 * <p>Limits are part of the replicated semantics: every replica must use the same values.
 */
public final class KvStateMachine {
    public static final int DEFAULT_MAX_KEYS = 100_000;
    public static final int DEFAULT_MAX_DEDUP_ENTRIES = 100_000;

    private record Entry(byte[] value, long version) {}
    private record DedupRecord(byte[] fingerprint, Result result) {}

    private final Map<String, Entry> data = new HashMap<>();
    private final Map<Command.RequestId, DedupRecord> dedup = new HashMap<>();
    private final int maxKeys;
    private final int maxDedupEntries;
    private long lastApplied;

    static final int SNAPSHOT_MAGIC = 0x51444B56; // "QDKV"
    static final byte SNAPSHOT_VERSION = 1;
    private static final int FINGERPRINT_BYTES = 32;

    public KvStateMachine() { this(DEFAULT_MAX_KEYS, DEFAULT_MAX_DEDUP_ENTRIES); }

    public KvStateMachine(int maxKeys, int maxDedupEntries) {
        if (maxKeys < 1 || maxDedupEntries < 1) throw new IllegalArgumentException("limits must be >= 1");
        this.maxKeys = maxKeys;
        this.maxDedupEntries = maxDedupEntries;
    }

    public long lastApplied() { return lastApplied; }
    public int keyCount() { return data.size(); }
    public int dedupCount() { return dedup.size(); }

    /**
     * Applies the committed command at {@code index}. Indices must be applied exactly once, in order.
     * Complexity: O(key + value) for hashing/copy; O(1) expected map operations.
     */
    public Result apply(long index, Command command) {
        if (index != lastApplied + 1)
            throw new IllegalStateException("apply out of order: expected " + (lastApplied + 1) + " got " + index);
        lastApplied = index;

        if (!(command instanceof Command.ClientCommand cc)) return new Result.NoopApplied();

        byte[] fingerprint = sha256(CommandCodec.encode(cc));
        DedupRecord prior = dedup.get(cc.requestId());
        if (prior != null) {
            // Retry of a known logical request: return the original result, never re-execute.
            return Arrays.equals(prior.fingerprint, fingerprint) ? prior.result : new Result.RequestConflict();
        }
        // Not stored, so a retry is re-evaluated; deterministic because the table never shrinks in v1.
        if (dedup.size() >= maxDedupEntries) return new Result.Rejected(Result.Rejected.Reason.DEDUP_LIMIT);

        Result result = execute(index, cc);
        dedup.put(cc.requestId(), new DedupRecord(fingerprint, result));
        return result;
    }

    /**
     * Side-effect-free read of the current state (ReadIndex reads, M7): no dedup record, nothing logged.
     * The caller guarantees linearizability by serving it only after the ReadIndex barrier (ADR 0016).
     */
    public Result read(String key) {
        Entry cur = data.get(key);
        return cur == null ? new Result.Absent() : new Result.Found(cur.value, cur.version);
    }

    private Result execute(long index, Command.ClientCommand cc) {
        Entry cur = data.get(cc.key());
        return switch (cc) {
            case Command.Get g -> cur == null ? new Result.Absent() : new Result.Found(cur.value, cur.version);
            case Command.Delete d -> {
                if (cur == null) yield new Result.Absent();
                data.remove(d.key());
                yield new Result.Deleted(cur.version);
            }
            case Command.Put p -> write(index, p.key(), p.valueUnsafe(), cur);
            case Command.Cas c -> {
                OptionalLong actual = cur == null ? OptionalLong.empty() : OptionalLong.of(cur.version);
                yield actual.equals(c.expectedVersion())
                        ? write(index, c.key(), c.valueUnsafe(), cur)
                        : new Result.CasMismatch(actual);
            }
        };
    }

    private Result write(long index, String key, byte[] value, Entry cur) {
        if (cur == null && data.size() >= maxKeys) return new Result.Rejected(Result.Rejected.Reason.KEY_LIMIT);
        // Version = log index: unique and monotonic, so a delete+recreate can never reuse a version (no ABA).
        data.put(key, new Entry(value, index));
        return new Result.Written(index);
    }

    // ---------------------------------------------------------------- snapshots (M4)

    /**
     * Canonical image of the whole state: keys, values, versions, the dedup table (with stored results)
     * and lastApplied. Keys and request ids are sorted, so equal states always produce equal bytes.
     *
     * <pre>
     * u32 magic "QDKV" | u8 version=1 | i64 lastApplied
     * u32 keyCount   | { u16 keyLen key | i64 version | i32 valueLen value }*            (sorted by key)
     * u32 dedupCount | { u16 clientLen client | i64 seq | 32B sha256 | result }*         (sorted by id)
     * result := u8 tag | fields  (1 Written v | 2 Found i32 len bytes, v | 3 Absent | 4 Deleted v
     *           | 5 CasMismatch u8 present [v] | 6 RequestConflict | 7 Rejected u8 reason | 8 Noop)
     * </pre>
     * Integrity on disk and in transit is the snapshot file's CRC; this decoder is still strict.
     * Complexity: O(n log n) for sorting plus O(total bytes).
     */
    public byte[] snapshot() {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buf)) {
            out.writeInt(SNAPSHOT_MAGIC);
            out.writeByte(SNAPSHOT_VERSION);
            out.writeLong(lastApplied);
            out.writeInt(data.size());
            for (var e : data.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList()) {
                writeString(out, e.getKey());
                out.writeLong(e.getValue().version);
                out.writeInt(e.getValue().value.length);
                out.write(e.getValue().value);
            }
            out.writeInt(dedup.size());
            var byId = Comparator.comparing(Command.RequestId::clientId).thenComparingLong(Command.RequestId::sequence);
            for (var e : dedup.entrySet().stream().sorted(Map.Entry.comparingByKey(byId)).toList()) {
                writeString(out, e.getKey().clientId());
                out.writeLong(e.getKey().sequence());
                out.write(e.getValue().fingerprint);
                writeResult(out, e.getValue().result);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("in-memory stream cannot fail", e);
        }
        return buf.toByteArray();
    }

    /**
     * Replaces the entire state with a snapshot image taken at {@code index}. The image is decoded and
     * validated completely before anything changes; on any error this throws IllegalArgumentException
     * and the current state is untouched.
     */
    public void restore(long index, byte[] image) {
        Map<String, Entry> newData = new HashMap<>();
        Map<Command.RequestId, DedupRecord> newDedup = new HashMap<>();
        ByteBuffer b = ByteBuffer.wrap(image);
        try {
            if (b.getInt() != SNAPSHOT_MAGIC) throw new IllegalArgumentException("not a KV snapshot");
            if (b.get() != SNAPSHOT_VERSION) throw new IllegalArgumentException("unknown KV snapshot version");
            long applied = b.getLong();
            if (applied != index) throw new IllegalArgumentException("snapshot image is at " + applied + ", expected " + index);
            int keys = b.getInt();
            if (keys < 0 || keys > maxKeys) throw new IllegalArgumentException("snapshot key count " + keys + " exceeds limit " + maxKeys);
            for (int i = 0; i < keys; i++) {
                String key = CommandCodec.string(b, Command.MAX_KEY_BYTES);
                long version = b.getLong();
                if (version < 1 || version > applied) throw new IllegalArgumentException("bad version " + version);
                if (newData.put(key, new Entry(CommandCodec.value(b), version)) != null) throw new IllegalArgumentException("duplicate key");
            }
            int ids = b.getInt();
            if (ids < 0 || ids > maxDedupEntries) throw new IllegalArgumentException("snapshot dedup count " + ids + " exceeds limit " + maxDedupEntries);
            for (int i = 0; i < ids; i++) {
                var id = new Command.RequestId(CommandCodec.string(b, Command.MAX_CLIENT_ID_BYTES), b.getLong());
                byte[] fp = new byte[FINGERPRINT_BYTES];
                b.get(fp);
                if (newDedup.put(id, new DedupRecord(fp, readResult(b))) != null) throw new IllegalArgumentException("duplicate request id");
            }
            if (b.hasRemaining()) throw new IllegalArgumentException("trailing bytes in KV snapshot");
            data.clear();
            data.putAll(newData);
            dedup.clear();
            dedup.putAll(newDedup);
            lastApplied = applied;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("truncated KV snapshot", e);
        }
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] raw = s.getBytes(StandardCharsets.UTF_8);
        out.writeShort(raw.length);
        out.write(raw);
    }

    private static void writeResult(DataOutputStream out, Result r) throws IOException {
        switch (r) {
            case Result.Written w -> { out.writeByte(1); out.writeLong(w.version()); }
            case Result.Found f -> { out.writeByte(2); byte[] v = f.value(); out.writeInt(v.length); out.write(v); out.writeLong(f.version()); }
            case Result.Absent a -> out.writeByte(3);
            case Result.Deleted d -> { out.writeByte(4); out.writeLong(d.previousVersion()); }
            case Result.CasMismatch m -> {
                out.writeByte(5);
                out.writeBoolean(m.currentVersion().isPresent());
                if (m.currentVersion().isPresent()) out.writeLong(m.currentVersion().getAsLong());
            }
            case Result.RequestConflict c -> out.writeByte(6);
            case Result.Rejected rj -> { out.writeByte(7); out.writeByte(rj.reason().ordinal()); }
            case Result.NoopApplied n -> out.writeByte(8);
        }
    }

    private static Result readResult(ByteBuffer b) {
        byte tag = b.get();
        return switch (tag) {
            case 1 -> new Result.Written(b.getLong());
            case 2 -> { byte[] v = CommandCodec.value(b); yield new Result.Found(v, b.getLong()); }
            case 3 -> new Result.Absent();
            case 4 -> new Result.Deleted(b.getLong());
            case 5 -> switch (b.get()) {
                case 0 -> new Result.CasMismatch(OptionalLong.empty());
                case 1 -> new Result.CasMismatch(OptionalLong.of(b.getLong()));
                default -> throw new IllegalArgumentException("bad CAS result flag");
            };
            case 6 -> new Result.RequestConflict();
            case 7 -> {
                int reason = b.get();
                var reasons = Result.Rejected.Reason.values();
                if (reason < 0 || reason >= reasons.length) throw new IllegalArgumentException("bad reject reason " + reason);
                yield new Result.Rejected(reasons[reason]);
            }
            case 8 -> new Result.NoopApplied();
            default -> throw new IllegalArgumentException("bad result tag " + tag);
        };
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("SHA-256 is mandatory in every JDK", e);
        }
    }
}
