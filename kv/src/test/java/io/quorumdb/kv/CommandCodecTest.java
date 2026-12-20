package io.quorumdb.kv;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.kv.Command.*;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class CommandCodecTest {
    private static final RequestId ID = new RequestId("client-é", Long.MAX_VALUE);

    private static final List<Command> SAMPLES = List.of(
            new Noop(),
            new Put(ID, "config:checkout_enabled", "true".getBytes(UTF_8)),
            new Put(ID, "k", new byte[0]),
            new Get(ID, "ключ"),
            new Delete(ID, "k"),
            new Cas(ID, "inventory:demo", OptionalLong.empty(), "1".getBytes(UTF_8)),
            new Cas(ID, "inventory:demo", OptionalLong.of(7), new byte[Command.MAX_VALUE_BYTES]));

    @Test
    void roundTripIsCanonical() {
        for (Command c : SAMPLES) {
            byte[] enc = CommandCodec.encode(c);
            assertArrayEquals(enc, CommandCodec.encode(CommandCodec.decode(enc)), c.toString());
        }
    }

    @Test
    void everyTruncationIsRejected() {
        for (Command c : SAMPLES) {
            byte[] enc = CommandCodec.encode(c);
            for (int len = 0; len < enc.length; len++) {
                byte[] cut = Arrays.copyOf(enc, len);
                assertThrows(IllegalArgumentException.class, () -> CommandCodec.decode(cut), c + " cut at " + len);
            }
        }
    }

    @Test
    void trailingBytesUnknownTypeAndVersionRejected() {
        byte[] enc = CommandCodec.encode(new Get(ID, "k"));
        assertThrows(IllegalArgumentException.class, () -> CommandCodec.decode(Arrays.copyOf(enc, enc.length + 1)));
        byte[] badType = enc.clone(); badType[1] = 99;
        assertThrows(IllegalArgumentException.class, () -> CommandCodec.decode(badType));
        byte[] badVersion = enc.clone(); badVersion[0] = 2;
        assertThrows(IllegalArgumentException.class, () -> CommandCodec.decode(badVersion));
    }

    @Test
    void oversizedLengthsRejectedBeforeAllocation() {
        byte[] enc = CommandCodec.encode(new Put(ID, "k", new byte[1]));
        // Overwrite value length (last 5 bytes are i32 len + 1 byte) with a huge value.
        int off = enc.length - 5;
        enc[off] = 0x7f;
        assertThrows(IllegalArgumentException.class, () -> CommandCodec.decode(enc));
    }
}
