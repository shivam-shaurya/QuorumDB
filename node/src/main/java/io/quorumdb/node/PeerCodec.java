package io.quorumdb.node;

import com.google.protobuf.ByteString;
import io.quorumdb.contracts.raft.*;
import io.quorumdb.raft.Message;
import io.quorumdb.storage.LogEntry;
import java.util.ArrayList;
import java.util.List;

/** Raft Message <-> Envelope. fromProto validates (via record constructors) and throws IllegalArgumentException. */
final class PeerCodec {
    private PeerCodec() {}

    static Envelope toProto(Message m) {
        var b = Envelope.newBuilder().setFrom(m.from()).setTo(m.to()).setTerm(m.term());
        switch (m) {
            case Message.RequestVote rv -> b.setRequestVote(RequestVoteMsg.newBuilder()
                    .setLastLogIndex(rv.lastLogIndex()).setLastLogTerm(rv.lastLogTerm()));
            case Message.RequestVoteResponse r -> b.setRequestVoteResponse(RequestVoteResponseMsg.newBuilder().setGranted(r.granted()));
            case Message.AppendEntries ae -> {
                var a = AppendEntriesMsg.newBuilder().setPrevLogIndex(ae.prevLogIndex()).setPrevLogTerm(ae.prevLogTerm())
                        .setLeaderCommit(ae.leaderCommit()).setSeq(ae.seq());
                for (LogEntry e : ae.entries())
                    a.addEntries(LogEntryMsg.newBuilder().setIndex(e.index()).setTerm(e.term()).setPayload(ByteString.copyFrom(e.payload())));
                b.setAppendEntries(a);
            }
            case Message.AppendEntriesResponse r -> b.setAppendEntriesResponse(AppendEntriesResponseMsg.newBuilder()
                    .setSuccess(r.success()).setMatchIndex(r.matchIndex()).setLastLogIndex(r.lastLogIndex()).setSeq(r.seq()));
            case Message.InstallSnapshot is -> b.setInstallSnapshot(InstallSnapshotMsg.newBuilder()
                    .setLastIncludedIndex(is.lastIncludedIndex()).setLastIncludedTerm(is.lastIncludedTerm())
                    .setOffset(is.offset()).setData(ByteString.copyFrom(is.data())).setDone(is.done()).setSeq(is.seq())
                    .setChecksum((int) is.checksum()));
            case Message.InstallSnapshotResponse r -> b.setInstallSnapshotResponse(InstallSnapshotResponseMsg.newBuilder()
                    .setLastIncludedIndex(r.lastIncludedIndex()).setNextOffset(r.nextOffset()).setInstalled(r.installed()).setSeq(r.seq()));
        }
        return b.build();
    }

    static Message fromProto(Envelope e) {
        String from = e.getFrom(), to = e.getTo();
        long term = nonNegative(e.getTerm());
        return switch (e.getBodyCase()) {
            case REQUEST_VOTE -> new Message.RequestVote(from, to, term,
                    nonNegative(e.getRequestVote().getLastLogIndex()), nonNegative(e.getRequestVote().getLastLogTerm()));
            case REQUEST_VOTE_RESPONSE -> new Message.RequestVoteResponse(from, to, term, e.getRequestVoteResponse().getGranted());
            case APPEND_ENTRIES -> {
                AppendEntriesMsg a = e.getAppendEntries();
                List<LogEntry> entries = new ArrayList<>(a.getEntriesCount());
                for (LogEntryMsg m : a.getEntriesList())
                    entries.add(new LogEntry(nonNegative(m.getIndex()), nonNegative(m.getTerm()), m.getPayload().toByteArray()));
                yield new Message.AppendEntries(from, to, term, nonNegative(a.getPrevLogIndex()), nonNegative(a.getPrevLogTerm()),
                        entries, nonNegative(a.getLeaderCommit()), a.getSeq());
            }
            case APPEND_ENTRIES_RESPONSE -> {
                AppendEntriesResponseMsg r = e.getAppendEntriesResponse();
                yield new Message.AppendEntriesResponse(from, to, term, r.getSuccess(), nonNegative(r.getMatchIndex()),
                        nonNegative(r.getLastLogIndex()), r.getSeq());
            }
            case INSTALL_SNAPSHOT -> {
                InstallSnapshotMsg s = e.getInstallSnapshot();
                yield new Message.InstallSnapshot(from, to, term, nonNegative(s.getLastIncludedIndex()), nonNegative(s.getLastIncludedTerm()),
                        nonNegative(s.getOffset()), s.getData().toByteArray(), s.getDone(), Integer.toUnsignedLong(s.getChecksum()), s.getSeq());
            }
            case INSTALL_SNAPSHOT_RESPONSE -> {
                InstallSnapshotResponseMsg r = e.getInstallSnapshotResponse();
                yield new Message.InstallSnapshotResponse(from, to, term, nonNegative(r.getLastIncludedIndex()),
                        nonNegative(r.getNextOffset()), r.getInstalled(), r.getSeq());
            }
            case BODY_NOT_SET -> throw new IllegalArgumentException("empty envelope");
        };
    }

    /** uint64 values above Long.MAX_VALUE arrive negative in Java: reject them. */
    private static long nonNegative(long v) {
        if (v < 0) throw new IllegalArgumentException("uint64 field out of range");
        return v;
    }
}
