# ADR 0016: ReadIndex reads

- Status: Accepted (2026-12-20, v0.7). Supersedes ADR 0006 (logged GET) as the default read path. The logged GET remains available with `--read-mode log` and is used automatically while a new leader is not yet ready.

## Context
Since v0.1, every GET has been a log command: appended, replicated, fsynced by a majority, applied, and stored in the dedup table. That gave a simple, verifiable linearization point, but the v0.6 benchmarks showed what it costs:
- GET-only throughput (792 ops/s at 16 clients) was barely above writes (686), because each read paid a durable append on a majority;
- every read used up one of the 100 000 lifetime dedup slots.

The spec allows quorum-confirmed reads after current-term commitment and an apply barrier, but no wall-clock lease reads.

## Decision
Use ReadIndex (Raft dissertation §6.4) for GET by default. In `RaftNode` (deterministic core):
1. **Ready check:** `requestReadBatch(ids)` returns NOT_LEADER on a non-leader and NOT_READY until the leader has committed the first entry of its own term (its no-op, `leaderNoopIndex`). Before that, its `commitIndex` may lag entries committed by an earlier leader.
2. **Read index:** each read records `readIndex = commitIndex` and, for every peer, the first `seq` the leader will send after this moment. One AppendEntries/heartbeat round goes to all peers for the whole batch.
3. **Acknowledgement:** a peer acknowledges a read when it returns any same-term response (AppendEntries or InstallSnapshot, success or not) whose echoed `seq` is at least the recorded one. A same-term reply proves the peer had not moved to a newer term when it answered. Replies to messages sent before the read prove nothing about the moment of the read and are not counted.
4. **Confirmation:** a read is confirmed when acknowledgements plus the leader reach a majority **and** `lastApplied ≥ readIndex`. Results come out of `drainReadResults()`.
5. **Step-down:** all pending reads are reported as not confirmed.

In `NodeServer` (event loop):
- GETs collected during one iteration are requested together (one heartbeat round), mirroring group commit (ADR 0015);
- NOT_READY GETs fall back to the logged path in the same iteration;
- a confirmed read is answered from `KvStateMachine.read(key)`, a new side-effect-free lookup, with `log_index` = the applied index the state reflects (≥ readIndex);
- a failed read (step-down) gets NOT_LEADER and a read not confirmed within the request timeout gets UNAVAILABLE. Both are definitive, because a read has no effect.

## Why it is linearizable
Let write W be acknowledged before read R arrives at leader L. W was committed (index i) before R arrived, so the leader that committed W had commitIndex ≥ i.
- If L is still the only leader of the newest term when it confirms R: L's commitIndex already covers every committed entry once its own term's no-op committed (Leader Completeness plus the NOT_READY rule). So readIndex ≥ i, and serving after `lastApplied ≥ readIndex` reflects W.
- If a newer leader existed in term T' > T, a majority had moved to a term ≥ T' before it was elected. Any majority of acknowledgements for R, all to messages sent after R arrived, intersects that majority in at least one node. That node would have answered with term ≥ T', which makes L step down instead of counting it. So R cannot be confirmed by a deposed leader.

No clock assumption is involved. A paused or isolated old leader simply never confirms.

## Semantics changes
- A GET no longer creates a dedup record or a log entry. Retrying a GET with the same request id may return a **newer** value than an earlier attempt; that is still linearizable, because the logical read takes effect somewhere within its whole invocation interval. A request id reused for a different GET is no longer reported as RequestConflict in ReadIndex mode.
- Reads no longer use up the 100 000 dedup capacity. Writes still do.
- `CommandReply.log_index` for a ReadIndex GET is the state's applied index, not the index of a new entry.

## Verification
- `RaftNodeTest` (+4):
  - a reply to an older message does not confirm a read; a same-term failure reply does;
  - one round serves a batch;
  - NOT_READY before the no-op commits and NOT_LEADER on followers;
  - reads fail on step-down;
  - a single node confirms immediately.
- Simulator: every random run issues reads on rotating live nodes, including isolated old leaders. A confirmed read with `readIndex <` the highest index known committed when it was requested fails the run as STALE READ.
  - 554 default tests: 13 020 reads confirmed, 3 594 failed on step-down, 0 stale.
  - A long-delay variant (delays up to 40 ticks, 100 seeds) also passes.
- Mutation checks (each applied temporarily, then reverted):
  - confirming without the heartbeat majority → 164 seeds fail with STALE READ;
  - serving before the term's no-op commits → 270 seeds fail with STALE READ;
  - counting replies to messages sent **before** the read → **not detected by the random simulator** (it drops partition-crossing messages at delivery, so the needed long-delayed reply never reaches an isolated old leader), but detected by the scripted `RaftNodeTest`.
- Real processes:
  - `ClusterProcessTest.readIndexGetAddsNoLogEntryWhileLoggedModeDoes`;
  - both linearizability-checked histories (across leader failure, and across majority loss with unknown outcomes) now use ReadIndex GETs;
  - all lab experiments pass, including the isolated old leader.
- Performance: see [BENCHMARKS.md](../BENCHMARKS.md) (run `2026-12-20-m7`).

## Alternatives
- **Lease reads** (serve without a round trip while a time lease holds): faster, but correctness depends on bounded clock drift. The spec forbids it in v1.
- **Follower reads** (a follower asks the leader for a read index, then waits for its own apply): spreads the load. Deferred; the leader still does the confirmation round.
- **Keep logged GETs:** simplest proof, but it costs a durable majority append per read and a dedup slot.
