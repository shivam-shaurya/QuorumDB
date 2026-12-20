package io.quorumdb.kv;

import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.OptionalLong;

/**
 * A replicated state-machine command. Constructors validate every limit, so any Command instance
 * (whether built by a client or decoded from disk) is within bounds.
 */
public sealed interface Command {
    int MAX_KEY_BYTES = 256;
    int MAX_VALUE_BYTES = 64 * 1024;
    int MAX_CLIENT_ID_BYTES = 64;

    /** Logical request identity used for deduplication; retries of one logical operation reuse it. */
    record RequestId(String clientId, long sequence) {
        public RequestId {
            requireBoundedUtf8("clientId", clientId, MAX_CLIENT_ID_BYTES);
            if (sequence < 0) throw new IllegalArgumentException("sequence must be >= 0");
        }
    }

    /** Commands submitted by clients carry a RequestId; NOOP is internal and carries none. */
    sealed interface ClientCommand extends Command {
        RequestId requestId();
        String key();
    }

    record Put(RequestId requestId, String key, byte[] value) implements ClientCommand {
        public Put {
            requireNonNull(requestId);
            requireKey(key);
            value = copyValue(value);
        }
        @Override public byte[] value() { return value.clone(); }
        byte[] valueUnsafe() { return value; }
    }

    record Get(RequestId requestId, String key) implements ClientCommand {
        public Get { requireNonNull(requestId); requireKey(key); }
    }

    record Delete(RequestId requestId, String key) implements ClientCommand {
        public Delete { requireNonNull(requestId); requireKey(key); }
    }

    /**
     * Compare-and-set. An empty expectedVersion means "key must be absent"; otherwise the key's
     * current version must equal it. Versions are log indices and therefore always >= 1.
     */
    record Cas(RequestId requestId, String key, OptionalLong expectedVersion, byte[] value)
            implements ClientCommand {
        public Cas {
            requireNonNull(requestId);
            requireKey(key);
            if (expectedVersion == null) throw new IllegalArgumentException("expectedVersion must not be null");
            if (expectedVersion.isPresent() && expectedVersion.getAsLong() < 1)
                throw new IllegalArgumentException("expectedVersion must be >= 1 or empty (absent)");
            value = copyValue(value);
        }
        @Override public byte[] value() { return value.clone(); }
        byte[] valueUnsafe() { return value; }
    }

    /** Internal command (e.g. a new Raft leader's no-op). Not deduplicated. */
    record Noop() implements Command {}

    private static void requireNonNull(RequestId id) {
        if (id == null) throw new IllegalArgumentException("requestId must not be null");
    }

    private static void requireKey(String key) {
        requireBoundedUtf8("key", key, MAX_KEY_BYTES);
        if (key.isEmpty()) throw new IllegalArgumentException("key must not be empty");
    }

    private static byte[] copyValue(byte[] value) {
        if (value == null) throw new IllegalArgumentException("value must not be null");
        if (value.length > MAX_VALUE_BYTES)
            throw new IllegalArgumentException("value exceeds " + MAX_VALUE_BYTES + " bytes");
        return Arrays.copyOf(value, value.length);
    }

    private static void requireBoundedUtf8(String field, String s, int maxBytes) {
        if (s == null) throw new IllegalArgumentException(field + " must not be null");
        try {
            // Strict encoder rejects unpaired surrogates, so every stored string round-trips exactly.
            int len = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(java.nio.CharBuffer.wrap(s)).remaining();
            if (len > maxBytes) throw new IllegalArgumentException(field + " exceeds " + maxBytes + " UTF-8 bytes");
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(field + " is not valid Unicode", e);
        }
    }
}
