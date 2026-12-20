# ADR 0008 — Hard state persistence and conservative restart (no durable commit watermark)

- Status: Accepted (2026-12-19, v0.2). Restart strategy amended by ADR 0013 (2026-12-20): a node now restores its snapshot on start and begins with commitIndex = lastApplied = snapshotIndex. Everything else here still holds.

## Decision
- **Hard state:** `currentTerm` and `votedFor` are written together in one `HARDSTATE` file (CRC32C) by atomic publish: temp, force, `ATOMIC_MOVE`, directory force. The in-memory copy is updated only after the write is durable. Ordering is enforced in `RaftNode`:
  - persist term + self-vote → send RequestVote;
  - persist vote → grant reply;
  - persist higher term → act on the message.
- **Restart:** `commitIndex = lastApplied = 0`, the volatile state of Figure 2. The KV state machine is in memory and starts empty. Nothing on disk is assumed committed. Entries are re-applied only as a leader's `leaderCommit` (bounded by the entries each AppendEntries proved matching) or the node's own current-term majority re-establishes commitment.
- **Fail-closed checks when opening:**
  - IDENTITY must match the node id and mode=raft;
  - a log with no HARDSTATE is refused, because the node could vote twice;
  - a HARDSTATE term lower than the last log term is refused;
  - a corrupt HARDSTATE is refused.

## Alternatives
- **Durable commit watermark:** applies faster after restart, but adds a metadata write on the commit path plus another atomicity invariant. A snapshot (v0.4) will provide a durable lower bound with the same safety.
- **Separate files for term and vote:** a crash between the two writes could pair a new term with an old vote. Rejected.

## Consequences
- After a full-cluster restart nothing is served until a leader commits a current-term entry (its no-op). Old entries then re-apply. Restart cost grows with log length until v0.4.
- Each election or vote costs about two fsyncs plus a rename (file and directory). Not measured yet.
