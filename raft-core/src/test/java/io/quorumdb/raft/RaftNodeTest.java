package io.quorumdb.raft;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import io.quorumdb.raft.Message.*;
import io.quorumdb.raft.RaftNode.Role;
import io.quorumdb.storage.LogEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** Single-node unit tests: messages are injected by hand and outgoing messages captured. */
class RaftNodeTest {
    static final RaftConfig CFG = new RaftConfig(10, 20, 3, 64, 1 << 20);

    final List<Message> out = new ArrayList<>();
    final List<LogEntry> applied = new ArrayList<>();
    MemoryRaftStorage storage = new MemoryRaftStorage();

    RaftNode node(String id, String... peers) {
        return new RaftNode(id, List.of(peers), CFG, storage, out::add, applied::add, new Random(1), new byte[0]);
    }

    static LogEntry e(long index, long term) { return new LogEntry(index, term, ("e" + index + "t" + term).getBytes(UTF_8)); }

    static void ticks(RaftNode n, int count) { for (int i = 0; i < count; i++) n.tick(); }

    <T extends Message> List<T> sent(Class<T> type) {
        return out.stream().filter(type::isInstance).map(type::cast).toList();
    }

    /** Pre-populate storage as if the node had a history. */
    void seed(long term, LogEntry... entries) {
        storage.saveHardState(term, Optional.empty());
        storage.append(List.of(entries));
    }

    // ------------------------------------------------------------ elections

    @Test
    void electionTimeoutStartsElectionWithPersistedTermAndSelfVote() {
        RaftNode n = node("a", "b", "c");
        ticks(n, CFG.electionTimeoutMaxTicks());
        assertEquals(Role.CANDIDATE, n.role());
        assertEquals(1, storage.currentTerm());
        assertEquals(Optional.of("a"), storage.votedFor());
        List<RequestVote> rvs = sent(RequestVote.class);
        assertEquals(2, rvs.size());
        assertTrue(rvs.stream().allMatch(r -> r.term() == 1 && r.lastLogIndex() == 0));
    }

    @Test
    void timeoutIsRandomizedWithinBounds() {
        RaftNode n = node("a", "b", "c");
        ticks(n, CFG.electionTimeoutMinTicks() - 1);
        assertEquals(Role.FOLLOWER, n.role(), "never fires before the minimum timeout");
    }

    @Test
    void majorityOfDistinctVotesWinsAndLeaderAppendsCurrentTermNoop() {
        RaftNode n = node("a", "b", "c", "d", "e");
        ticks(n, 20);
        n.handle(new RequestVoteResponse("b", "a", 1, true));
        n.handle(new RequestVoteResponse("b", "a", 1, true)); // duplicate counts once
        assertEquals(Role.CANDIDATE, n.role());
        n.handle(new RequestVoteResponse("c", "a", 1, true));
        assertEquals(Role.LEADER, n.role());
        assertEquals(1, storage.lastIndex());
        assertEquals(1, storage.termAt(1), "no-op is in the new leader's term");
        assertEquals(4, sent(AppendEntries.class).size());
    }

    @Test
    void grantsAtMostOneVotePerTermAndPersistsItBeforeReplying() {
        RaftNode n = node("a", "b", "c");
        n.handle(new RequestVote("b", "a", 5, 0, 0));
        assertEquals(Optional.of("b"), storage.votedFor());
        assertEquals(5, storage.currentTerm());
        n.handle(new RequestVote("c", "a", 5, 0, 0));
        n.handle(new RequestVote("b", "a", 5, 0, 0)); // repeat from same candidate: granted again
        List<RequestVoteResponse> r = sent(RequestVoteResponse.class);
        assertEquals(List.of(true, false, true), r.stream().map(RequestVoteResponse::granted).toList());
    }

    @Test
    void voteSurvivesRestartSoNoDoubleVote() {
        node("a", "b", "c").handle(new RequestVote("b", "a", 5, 0, 0));
        out.clear();
        RaftNode restarted = node("a", "b", "c"); // same storage = intact disk
        restarted.handle(new RequestVote("c", "a", 5, 0, 0));
        assertFalse(sent(RequestVoteResponse.class).get(0).granted());
    }

    @Test
    void rejectsCandidateWithStaleLog() {
        seed(3, e(1, 1), e(2, 3));
        RaftNode n = node("a", "b", "c");
        n.handle(new RequestVote("b", "a", 4, 5, 2));   // longer but older last term
        n.handle(new RequestVote("c", "a", 5, 1, 3));   // same last term, shorter
        n.handle(new RequestVote("b", "a", 6, 2, 3));   // same term and length: up to date
        assertEquals(List.of(false, false, true), sent(RequestVoteResponse.class).stream().map(RequestVoteResponse::granted).toList());
        assertEquals(6, storage.currentTerm(), "higher terms adopted even when vote denied");
    }

    @Test
    void rejectsStaleTermRequestVote() {
        seed(5);
        RaftNode n = node("a", "b", "c");
        n.handle(new RequestVote("b", "a", 4, 10, 4));
        RequestVoteResponse r = sent(RequestVoteResponse.class).get(0);
        assertFalse(r.granted());
        assertEquals(5, r.term());
    }

    @Test
    void splitVoteLeadsToNewElectionInHigherTerm() {
        RaftNode n = node("a", "b", "c", "d");          // 4 nodes: quorum 3
        ticks(n, 20);
        n.handle(new RequestVoteResponse("b", "a", 1, true));
        n.handle(new RequestVoteResponse("c", "a", 1, false));
        n.handle(new RequestVoteResponse("d", "a", 1, false));
        assertEquals(Role.CANDIDATE, n.role());
        ticks(n, 20);
        assertEquals(2, storage.currentTerm());
        n.handle(new RequestVoteResponse("b", "a", 1, true)); // delayed grant from the old election
        n.handle(new RequestVoteResponse("c", "a", 1, true));
        assertEquals(Role.CANDIDATE, n.role(), "grants from term 1 must not count in term 2");
    }

    @Test
    void higherTermResponseMakesLeaderStepDown() {
        RaftNode n = leaderOf3();
        n.handle(new AppendEntriesResponse("b", "a", 9, false, 0, 0, 1));
        assertEquals(Role.FOLLOWER, n.role());
        assertEquals(9, storage.currentTerm());
        assertEquals(Optional.empty(), storage.votedFor());
        assertInstanceOf(ProposeResult.NotLeader.class, n.propose(new byte[0]));
    }

    @Test
    void candidateYieldsToLeaderOfSameTerm() {
        RaftNode n = node("a", "b", "c");
        ticks(n, 20);
        n.handle(new AppendEntries("b", "a", 1, 0, 0, List.of(), 0, 1));
        assertEquals(Role.FOLLOWER, n.role());
        assertEquals(Optional.of("b"), n.status().leaderId());
    }

    @Test
    void staleLeaderMessagesDoNotResetElectionTimer() {
        seed(5);
        RaftNode n = node("a", "b", "c");
        for (int i = 0; i < 25; i++) {
            n.handle(new AppendEntries("b", "a", 4, 0, 0, List.of(), 0, i));
            n.tick();
        }
        assertEquals(Role.CANDIDATE, n.role(), "a deposed leader cannot keep followers from electing");
    }

    // ------------------------------------------------------------ replication: follower

    @Test
    void appendRejectsMissingOrMismatchedPrefix() {
        seed(2, e(1, 1), e(2, 2));
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 3, 5, 2, List.of(), 0, 1));   // missing index 5
        n.handle(new AppendEntries("b", "a", 3, 2, 1, List.of(), 0, 2));   // term mismatch at 2
        List<AppendEntriesResponse> r = sent(AppendEntriesResponse.class);
        assertFalse(r.get(0).success());
        assertEquals(2, r.get(0).lastLogIndex());
        assertFalse(r.get(1).success());
        assertEquals(2, storage.lastIndex(), "rejection never modifies the log");
    }

    @Test
    void conflictingUncommittedSuffixIsReplaced() {
        seed(2, e(1, 1), e(2, 2), e(3, 2));
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 3, 1, 1, List.of(e(2, 3)), 0, 1));
        assertEquals(2, storage.lastIndex());
        assertEquals(3, storage.termAt(2));
        AppendEntriesResponse r = sent(AppendEntriesResponse.class).get(0);
        assertTrue(r.success());
        assertEquals(2, r.matchIndex());
    }

    @Test
    void emptyHeartbeatAndReorderedOldAppendNeverTruncateMatchingSuffix() {
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 1, 0, 0, List.of(e(1, 1), e(2, 1), e(3, 1)), 0, 2));
        n.handle(new AppendEntries("b", "a", 1, 1, 1, List.of(), 0, 3));            // heartbeat at prev=1
        n.handle(new AppendEntries("b", "a", 1, 0, 0, List.of(e(1, 1)), 0, 1));      // delayed older request
        assertEquals(3, storage.lastIndex());
        List<AppendEntriesResponse> r = sent(AppendEntriesResponse.class);
        assertEquals(List.of(3L, 1L, 1L), r.stream().map(AppendEntriesResponse::matchIndex).toList(),
                "matchIndex reports only what each request proved");
    }

    @Test
    void commitIsLimitedToLastEntryConfirmedByThisRequest() {
        seed(1, e(1, 1), e(2, 1), e(3, 1));   // index 3 may be a stale uncommitted entry
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 2, 1, 1, List.of(), 3, 1)); // leaderCommit 3, but only index 1 confirmed
        assertEquals(1, n.commitIndex());
        assertEquals(1, applied.size());
    }

    @Test
    void appliesExactlyOnceInOrder() {
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 1, 0, 0, List.of(e(1, 1), e(2, 1)), 1, 1));
        n.handle(new AppendEntries("b", "a", 1, 2, 1, List.of(e(3, 1)), 3, 2));
        n.handle(new AppendEntries("b", "a", 1, 3, 1, List.of(), 3, 3));
        n.handle(new AppendEntries("b", "a", 1, 3, 1, List.of(), 2, 4)); // lower leaderCommit: no regression
        assertEquals(List.of(1L, 2L, 3L), applied.stream().map(LogEntry::index).toList());
        assertEquals(3, n.commitIndex());
    }

    @Test
    void overwritingCommittedEntryIsDetected() {
        RaftNode n = node("a", "b", "c");
        n.handle(new AppendEntries("b", "a", 1, 0, 0, List.of(e(1, 1), e(2, 1)), 2, 1));
        assertThrows(IllegalStateException.class,
                () -> n.handle(new AppendEntries("c", "a", 2, 1, 1, List.of(e(2, 2)), 2, 1)));
    }

    // ------------------------------------------------------------ replication: leader

    RaftNode leaderOf3() {
        RaftNode n = node("a", "b", "c");
        ticks(n, 20);
        n.handle(new RequestVoteResponse("b", "a", storage.currentTerm(), true));
        assertEquals(Role.LEADER, n.role());
        out.clear();
        return n;
    }

    @Test
    void leaderCommitsAfterMajorityDurableMatchAndApplies() {
        RaftNode n = leaderOf3();
        ProposeResult.Accepted p = (ProposeResult.Accepted) n.propose("x".getBytes(UTF_8));
        assertEquals(2, p.index());
        assertEquals(0, n.commitIndex(), "appended on leader only: not committed");
        n.handle(new AppendEntriesResponse("b", "a", 1, true, 2, 2, 1));
        assertEquals(2, n.commitIndex());
        assertEquals(2, applied.size());
    }

    @Test
    void proposeBatchAppendsConsecutiveEntriesReplicatesTogetherAndCommitsOnMajority() {
        RaftNode n = leaderOf3();
        long term = storage.currentTerm();
        List<ProposeResult> rs = n.proposeBatch(List.of("x".getBytes(UTF_8), "y".getBytes(UTF_8), "z".getBytes(UTF_8)));
        assertEquals(List.of(new ProposeResult.Accepted(2, term), new ProposeResult.Accepted(3, term), new ProposeResult.Accepted(4, term)), rs);
        assertEquals(4, storage.lastIndex(), "all three durably appended on the leader");
        assertEquals(0, n.commitIndex(), "not committed before a majority");
        out.clear();
        n.handle(new AppendEntriesResponse("b", "a", term, true, 1, 1, 1)); // ack the no-op; flow control releases the batch
        AppendEntries ae = (AppendEntries) out.stream().filter(m -> m.to().equals("b") && m instanceof AppendEntries).findFirst().orElseThrow();
        assertTrue(ae.entries().stream().map(LogEntry::index).toList().containsAll(List.of(2L, 3L, 4L)), "replicated in one message");
        n.handle(new AppendEntriesResponse("b", "a", term, true, 4, 4, ae.seq()));
        assertEquals(4, n.commitIndex());
        assertEquals(4, applied.size());
        assertEquals(List.of(), n.proposeBatch(List.of()));
    }

    @Test
    void proposeBatchOnFollowerIsDefinitivelyRejectedForEveryCommand() {
        RaftNode n = node("a", "b", "c");
        List<ProposeResult> rs = n.proposeBatch(List.of(new byte[0], new byte[0]));
        assertEquals(2, rs.size());
        assertTrue(rs.stream().allMatch(r -> r instanceof ProposeResult.NotLeader));
        assertEquals(0, storage.lastIndex(), "nothing appended");
    }

    // ------------------------------------------------------------ ReadIndex (M7)

    /** Leader of 3 whose term no-op (index 1) is committed via b's acknowledgement. */
    RaftNode readyLeaderOf3() {
        RaftNode n = leaderOf3();
        n.handle(new AppendEntriesResponse("b", "a", storage.currentTerm(), true, 1, 1, 1));
        assertEquals(1, n.commitIndex());
        out.clear();
        return n;
    }

    long lastSeqTo(String peer) {
        return out.stream().filter(m -> m.to().equals(peer) && m instanceof AppendEntries).map(m -> ((AppendEntries) m).seq())
                .reduce((a, b) -> b).orElseThrow();
    }

    @Test
    void readIndexConfirmsOnlyAfterAMajorityAcksAMessageSentAfterTheRequest() {
        RaftNode n = readyLeaderOf3();
        long term = storage.currentTerm();
        assertEquals(RaftNode.ReadStatus.ACCEPTED, n.requestReadBatch(List.of(7L, 8L)));
        assertEquals(List.of(), n.drainReadResults(), "self alone is not a majority of 3");
        assertEquals(2, sent(AppendEntries.class).size(), "one confirming round for the whole batch");
        long seqB = lastSeqTo("b");
        n.handle(new AppendEntriesResponse("b", "a", term, true, 1, 1, seqB - 1)); // reply to an OLDER message
        assertEquals(List.of(), n.drainReadResults(), "a reply to a message sent before the read proves nothing");
        n.handle(new AppendEntriesResponse("b", "a", term, false, 0, 0, seqB)); // log mismatch still confirms the term
        assertEquals(List.of(new RaftNode.ReadResult(7, true, 1), new RaftNode.ReadResult(8, true, 1)), n.drainReadResults());
        assertEquals(List.of(), n.drainReadResults(), "drained once");
    }

    @Test
    void readIndexIsNotReadyUntilTheTermNoopCommitsAndRejectedOnFollowers() {
        RaftNode leader = leaderOf3();
        assertEquals(RaftNode.ReadStatus.NOT_READY, leader.requestReadBatch(List.of(1L)), "term no-op not yet committed");
        storage = new MemoryRaftStorage();
        RaftNode follower = node("x", "y", "z");
        assertEquals(RaftNode.ReadStatus.NOT_LEADER, follower.requestReadBatch(List.of(1L)));
    }

    @Test
    void pendingReadsFailWhenTheLeaderStepsDown() {
        RaftNode n = readyLeaderOf3();
        long term = storage.currentTerm();
        n.requestReadBatch(List.of(5L));
        n.handle(new AppendEntriesResponse("c", "a", term + 1, false, 0, 0, 99)); // a newer term exists
        assertEquals(Role.FOLLOWER, n.role());
        assertEquals(List.of(new RaftNode.ReadResult(5, false, 1)), n.drainReadResults());
    }

    @Test
    void readIndexOnSingleNodeConfirmsImmediately() {
        RaftNode n = node("solo");
        ticks(n, CFG.electionTimeoutMaxTicks());
        assertEquals(Role.LEADER, n.role());
        n.propose("w".getBytes(UTF_8));
        assertEquals(RaftNode.ReadStatus.ACCEPTED, n.requestReadBatch(List.of(1L)));
        assertEquals(List.of(new RaftNode.ReadResult(1, true, 2)), n.drainReadResults());
    }

    /**
     * Figure 8 trap: a term-2 entry replicated on a majority must NOT be committed by a term-4 leader
     * until an entry from term 4 is also on a majority.
     */
    @Test
    void priorTermEntryIsNotCommittedByCountingReplicas() {
        seed(3, e(1, 1), e(2, 2));
        RaftNode n = node("s1", "s2", "s3", "s4", "s5");
        ticks(n, 20);                                       // term 4 election
        assertEquals(4, storage.currentTerm());
        n.handle(new RequestVoteResponse("s2", "s1", 4, true));
        n.handle(new RequestVoteResponse("s3", "s1", 4, true));
        assertEquals(Role.LEADER, n.role());                // log: [1:t1, 2:t2, 3:t4(no-op)]
        // s2 and s3 confirm only up to index 2 (the term-2 entry): majority holds index 2.
        n.handle(new AppendEntriesResponse("s2", "s1", 4, true, 2, 2, 99));
        n.handle(new AppendEntriesResponse("s3", "s1", 4, true, 2, 2, 99));
        assertEquals(0, n.commitIndex(), "prior-term entry must not commit by replica count");
        n.handle(new AppendEntriesResponse("s2", "s1", 4, true, 3, 3, 99));
        assertEquals(0, n.commitIndex());
        n.handle(new AppendEntriesResponse("s3", "s1", 4, true, 3, 3, 99));
        assertEquals(3, n.commitIndex(), "current-term entry on a majority commits it and its prefix");
        assertEquals(List.of(1L, 2L, 3L), applied.stream().map(LogEntry::index).toList());
    }

    @Test
    void staleSuccessNeverRegressesAndStaleFailureIsIgnored() {
        RaftNode n = leaderOf3();
        n.propose("x".getBytes(UTF_8));
        n.propose("y".getBytes(UTF_8));
        n.handle(new AppendEntriesResponse("b", "a", 1, true, 3, 3, 0));   // late, non-current success: absorbed
        n.handle(new AppendEntriesResponse("b", "a", 1, true, 1, 3, 0));   // older success: no regression
        assertEquals(3, n.commitIndex());
        out.clear();
        n.handle(new AppendEntriesResponse("b", "a", 1, false, 0, 0, 0));  // stale failure: ignored
        assertTrue(sent(AppendEntries.class).isEmpty());
        n.tick(); n.tick(); n.tick();                                     // heartbeat
        AppendEntries hb = sent(AppendEntries.class).stream().filter(m -> m.to().equals("b")).findFirst().orElseThrow();
        assertEquals(3, hb.prevLogIndex(), "nextIndex for b stayed at matchIndex+1");
    }

    @Test
    void failureBacktracksUsingFollowerHint() {
        seed(1, e(1, 1), e(2, 1), e(3, 1), e(4, 1));
        RaftNode n = node("a", "b", "c");
        ticks(n, 20);
        n.handle(new RequestVoteResponse("b", "a", 2, true));
        AppendEntries first = sent(AppendEntries.class).stream().filter(m -> m.to().equals("c")).findFirst().orElseThrow();
        // nextIndex = lastIndex+1 at election time, so the first request carries the no-op at index 5.
        assertEquals(4, first.prevLogIndex());
        assertEquals(1, first.entries().size());
        out.clear();
        n.handle(new AppendEntriesResponse("c", "a", 2, false, 0, 1, first.seq())); // c only has index 1
        AppendEntries retry = sent(AppendEntries.class).get(0);
        assertEquals(1, retry.prevLogIndex());
        assertEquals(4, retry.entries().size());
    }

    @Test
    void duplicatedResponsesDoNotAmplifySends() {
        RaftNode n = leaderOf3();                 // election sent b the no-op with seq 1; b is in flight
        n.propose("x".getBytes(UTF_8));
        assertTrue(sent(AppendEntries.class).stream().noneMatch(m -> m.to().equals("b")), "in flight: no extra send");
        var resp = new AppendEntriesResponse("b", "a", 1, true, 1, 1, 1);
        n.handle(resp);
        n.handle(resp);
        n.handle(resp);
        assertEquals(1, sent(AppendEntries.class).size(), "one follow-up send, not one per duplicate");
    }

    @Test
    void singleNodeClusterElectsItselfAndCommitsImmediately() {
        RaftNode n = node("solo");
        ticks(n, 20);
        assertEquals(Role.LEADER, n.role());
        n.propose("x".getBytes(UTF_8));
        assertEquals(2, n.commitIndex());
        assertEquals(2, applied.size());
    }

    @Test
    void messagesFromNonMembersAreIgnored() {
        RaftNode n = node("a", "b", "c");
        n.handle(new RequestVote("z", "a", 50, 0, 0));
        assertEquals(0, storage.currentTerm());
        assertTrue(out.isEmpty());
    }
}
