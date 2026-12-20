package io.quorumdb.contracts;

import com.google.protobuf.ByteString;
import io.quorumdb.contracts.kv.*;
import io.quorumdb.kv.Command;
import io.quorumdb.kv.Result;
import java.util.OptionalLong;

/** Canonical mapping between KV domain types and the v1 wire contract. */
public final class KvProto {
    private KvProto() {}

    public static CommandRequest toProto(Command.ClientCommand c) {
        var b = CommandRequest.newBuilder().setClientId(c.requestId().clientId()).setSequence(c.requestId().sequence());
        switch (c) {
            case Command.Put p -> b.setPut(PutOp.newBuilder().setKey(p.key()).setValue(ByteString.copyFrom(p.value())));
            case Command.Get g -> b.setGet(GetOp.newBuilder().setKey(g.key()));
            case Command.Delete d -> b.setDelete(DeleteOp.newBuilder().setKey(d.key()));
            case Command.Cas cas -> {
                var op = CasOp.newBuilder().setKey(cas.key()).setValue(ByteString.copyFrom(cas.value()));
                if (cas.expectedVersion().isPresent()) op.setExpectedVersion(cas.expectedVersion().getAsLong());
                else op.setExpectAbsent(true);
                b.setCas(op);
            }
        }
        return b.build();
    }

    /** Validates at the trust boundary; throws IllegalArgumentException on any invalid request. */
    public static Command.ClientCommand fromProto(CommandRequest r) {
        if (r.getSequence() < 0) throw new IllegalArgumentException("sequence out of range"); // uint64 > Long.MAX
        var id = new Command.RequestId(r.getClientId(), r.getSequence());
        return switch (r.getOpCase()) {
            case PUT -> new Command.Put(id, r.getPut().getKey(), r.getPut().getValue().toByteArray());
            case GET -> new Command.Get(id, r.getGet().getKey());
            case DELETE -> new Command.Delete(id, r.getDelete().getKey());
            case CAS -> {
                CasOp op = r.getCas();
                OptionalLong expected = switch (op.getExpectedCase()) {
                    case EXPECT_ABSENT -> {
                        if (!op.getExpectAbsent()) throw new IllegalArgumentException("expect_absent must be true when set");
                        yield OptionalLong.empty();
                    }
                    case EXPECTED_VERSION -> OptionalLong.of(op.getExpectedVersion());
                    case EXPECTED_NOT_SET -> throw new IllegalArgumentException("CAS needs expect_absent or expected_version");
                };
                yield new Command.Cas(id, op.getKey(), expected, op.getValue().toByteArray());
            }
            case OP_NOT_SET -> throw new IllegalArgumentException("missing operation");
        };
    }

    public static CommandReply.Builder ok(Result result, long logIndex) {
        var b = CommandReply.newBuilder().setStatus(CommandReply.Status.OK).setLogIndex(logIndex);
        switch (result) {
            case Result.Written w -> b.setWritten(Written.newBuilder().setVersion(w.version()));
            case Result.Found f -> b.setFound(Found.newBuilder().setValue(ByteString.copyFrom(f.value())).setVersion(f.version()));
            case Result.Absent a -> b.setAbsent(Absent.getDefaultInstance());
            case Result.Deleted d -> b.setDeleted(Deleted.newBuilder().setPreviousVersion(d.previousVersion()));
            case Result.CasMismatch m -> b.setCasMismatch(m.currentVersion().isPresent()
                    ? CasMismatch.newBuilder().setVersion(m.currentVersion().getAsLong())
                    : CasMismatch.newBuilder().setAbsent(true));
            case Result.RequestConflict c -> b.setRequestConflict(RequestConflict.getDefaultInstance());
            case Result.Rejected rj -> b.setRejected(Rejected.newBuilder().setReason(rj.reason().name()));
            case Result.NoopApplied n -> throw new IllegalArgumentException("NOOP is internal");
        }
        return b;
    }

    /** Result carried by an OK reply. */
    public static Result result(CommandReply r) {
        if (r.getStatus() != CommandReply.Status.OK) throw new IllegalArgumentException("not an OK reply: " + r.getStatus());
        return switch (r.getResultCase()) {
            case WRITTEN -> new Result.Written(r.getWritten().getVersion());
            case FOUND -> new Result.Found(r.getFound().getValue().toByteArray(), r.getFound().getVersion());
            case ABSENT -> new Result.Absent();
            case DELETED -> new Result.Deleted(r.getDeleted().getPreviousVersion());
            case CAS_MISMATCH -> new Result.CasMismatch(r.getCasMismatch().getCurrentCase() == CasMismatch.CurrentCase.VERSION
                    ? OptionalLong.of(r.getCasMismatch().getVersion()) : OptionalLong.empty());
            case REQUEST_CONFLICT -> new Result.RequestConflict();
            case REJECTED -> new Result.Rejected(Result.Rejected.Reason.valueOf(r.getRejected().getReason()));
            case RESULT_NOT_SET -> throw new IllegalArgumentException("OK reply without result");
        };
    }
}
