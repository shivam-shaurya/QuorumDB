package io.quorumdb.kv;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.OptionalLong;

/**
 * Canonical, versioned binary encoding of commands. The same command always encodes to the same
 * bytes, so the encoding doubles as the dedup payload fingerprint input.
 *
 * <pre>
 * u8 formatVersion(=1) | u8 type
 * client commands: u16 clientIdLen | clientId | i64 sequence | u16 keyLen | key
 * PUT:  i32 valueLen | value
 * CAS:  u8 expectKind (0=absent, 1=version) | [i64 expectedVersion] | i32 valueLen | value
 * </pre>
 * All integers big-endian; strings strict UTF-8.
 */
public final class CommandCodec {
    static final byte FORMAT_VERSION = 1;
    private static final byte NOOP = 0, PUT = 1, GET = 2, DELETE = 3, CAS = 4;

    private CommandCodec() {}

    public static byte[] encode(Command command) {
        return switch (command) {
            case Command.Noop n -> new byte[] {FORMAT_VERSION, NOOP};
            case Command.Put p -> {
                byte[] head = header(PUT, p);
                byte[] v = p.valueUnsafe();
                yield ByteBuffer.allocate(head.length + 4 + v.length).put(head).putInt(v.length).put(v).array();
            }
            case Command.Get g -> header(GET, g);
            case Command.Delete d -> header(DELETE, d);
            case Command.Cas c -> {
                byte[] head = header(CAS, c);
                byte[] v = c.valueUnsafe();
                ByteBuffer b = ByteBuffer.allocate(head.length + 1 + 8 + 4 + v.length).put(head);
                if (c.expectedVersion().isPresent()) b.put((byte) 1).putLong(c.expectedVersion().getAsLong());
                else b.put((byte) 0);
                b.putInt(v.length).put(v);
                yield java.util.Arrays.copyOf(b.array(), b.position());
            }
        };
    }

    private static byte[] header(byte type, Command.ClientCommand c) {
        byte[] client = c.requestId().clientId().getBytes(StandardCharsets.UTF_8);
        byte[] key = c.key().getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(2 + 2 + client.length + 8 + 2 + key.length)
                .put(FORMAT_VERSION).put(type)
                .putShort((short) client.length).put(client)
                .putLong(c.requestId().sequence())
                .putShort((short) key.length).put(key)
                .array();
    }

    /** Decodes strictly; any malformed, truncated, oversized or trailing input throws IllegalArgumentException. */
    public static Command decode(byte[] bytes) {
        ByteBuffer b = ByteBuffer.wrap(bytes);
        try {
            byte version = b.get();
            if (version != FORMAT_VERSION) throw new IllegalArgumentException("unknown command format " + version);
            byte type = b.get();
            Command cmd;
            if (type == NOOP) {
                cmd = new Command.Noop();
            } else {
                var id = new Command.RequestId(string(b, Command.MAX_CLIENT_ID_BYTES), b.getLong());
                String key = string(b, Command.MAX_KEY_BYTES);
                cmd = switch (type) {
                    case PUT -> new Command.Put(id, key, value(b));
                    case GET -> new Command.Get(id, key);
                    case DELETE -> new Command.Delete(id, key);
                    case CAS -> {
                        byte kind = b.get();
                        OptionalLong expected = switch (kind) {
                            case 0 -> OptionalLong.empty();
                            case 1 -> OptionalLong.of(b.getLong());
                            default -> throw new IllegalArgumentException("bad CAS expect kind " + kind);
                        };
                        yield new Command.Cas(id, key, expected, value(b));
                    }
                    default -> throw new IllegalArgumentException("unknown command type " + type);
                };
            }
            if (b.hasRemaining()) throw new IllegalArgumentException("trailing bytes after command");
            return cmd;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("truncated command", e);
        }
    }

    static String string(ByteBuffer b, int max) {
        int len = Short.toUnsignedInt(b.getShort());
        if (len > max) throw new IllegalArgumentException("string length " + len + " exceeds " + max);
        byte[] raw = new byte[len];
        b.get(raw);
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(raw)).toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("invalid UTF-8", e);
        }
    }

    static byte[] value(ByteBuffer b) {
        int len = b.getInt();
        if (len < 0 || len > Command.MAX_VALUE_BYTES) throw new IllegalArgumentException("bad value length " + len);
        byte[] v = new byte[len];
        b.get(v);
        return v;
    }
}
