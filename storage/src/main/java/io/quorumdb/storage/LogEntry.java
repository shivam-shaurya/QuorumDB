package io.quorumdb.storage;

/** One log record: Raft index and term plus opaque command bytes (encoded by the kv module). */
public record LogEntry(long index, long term, byte[] payload) {
    public LogEntry {
        if (index < 1) throw new IllegalArgumentException("index must be >= 1");
        if (term < 0) throw new IllegalArgumentException("term must be >= 0");
        if (payload == null || payload.length > DurableLog.MAX_PAYLOAD_BYTES)
            throw new IllegalArgumentException("payload missing or larger than " + DurableLog.MAX_PAYLOAD_BYTES);
        payload = payload.clone();
    }
    @Override public byte[] payload() { return payload.clone(); }
    byte[] payloadUnsafe() { return payload; }
}
