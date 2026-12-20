package io.quorumdb.contracts;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.contracts.kv.CasOp;
import io.quorumdb.contracts.kv.CommandRequest;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.CommandCodec;
import io.quorumdb.kv.Result;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class KvProtoTest {
    static final Command.RequestId ID = new Command.RequestId("c", 9);

    @Test
    void commandsRoundTripExactly() {
        for (Command.ClientCommand c : List.of(
                new Command.Put(ID, "k", "v".getBytes(UTF_8)), new Command.Get(ID, "k"), new Command.Delete(ID, "k"),
                new Command.Cas(ID, "k", OptionalLong.empty(), new byte[0]), new Command.Cas(ID, "k", OptionalLong.of(3), "x".getBytes(UTF_8)))) {
            assertArrayEquals(CommandCodec.encode(c), CommandCodec.encode(KvProto.fromProto(KvProto.toProto(c))));
        }
    }

    @Test
    void resultsRoundTrip() {
        for (Result r : List.<Result>of(new Result.Written(4), new Result.Found("v".getBytes(UTF_8), 2), new Result.Absent(),
                new Result.Deleted(3), new Result.CasMismatch(OptionalLong.empty()), new Result.CasMismatch(OptionalLong.of(5)),
                new Result.RequestConflict(), new Result.Rejected(Result.Rejected.Reason.KEY_LIMIT))) {
            assertEquals(r, KvProto.result(KvProto.ok(r, 7).build()));
        }
    }

    @Test
    void invalidRequestsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> KvProto.fromProto(CommandRequest.newBuilder().setClientId("c").build()));
        assertThrows(IllegalArgumentException.class, () -> KvProto.fromProto(CommandRequest.newBuilder().setClientId("c")
                .setCas(CasOp.newBuilder().setKey("k")).build()));
        assertThrows(IllegalArgumentException.class, () -> KvProto.fromProto(CommandRequest.newBuilder().setClientId("c")
                .setCas(CasOp.newBuilder().setKey("k").setExpectAbsent(false)).build()));
        assertThrows(IllegalArgumentException.class, () -> KvProto.fromProto(CommandRequest.newBuilder().setClientId("c")
                .setSequence(-1).setGet(io.quorumdb.contracts.kv.GetOp.newBuilder().setKey("k")).build()), "uint64 above Long.MAX");
        assertThrows(IllegalArgumentException.class, () -> KvProto.fromProto(CommandRequest.newBuilder().setClientId("c")
                .setGet(io.quorumdb.contracts.kv.GetOp.newBuilder().setKey("")).build()));
    }
}
