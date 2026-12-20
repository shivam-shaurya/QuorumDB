# ADR 0011 — Node event loop, client waiters and reply semantics

- Status: Accepted (2026-12-19, v0.3)

## Decision
- **One owner thread per node** (`raft-loop-<id>`) owns `RaftNode`, `KvStateMachine` and the waiter table. gRPC threads validate input and `offer()` tasks into a bounded queue (10 000 entries). Ticks come from the loop's own `System.nanoTime` schedule, 50 ms by default, so elections take 0.5–1 s and heartbeats every 150 ms. After a long pause the loop skips missed ticks instead of bursting them.
- **Disk writes** stay synchronous on the loop thread: fsync on append and on hard-state change. Simple and ordered; throughput is not measured yet.
- **Waiters:** before `propose()`, the loop registers `(lastIndex+1, currentTerm)` → reply observer. This matters because a single-node cluster commits inside `propose()`. When `apply(entry)` runs for that index:
  - same term → `OK` with the state machine's result. The reply is sent after commit **and** local apply.
  - different term → `NOT_LEADER`. Another entry committed at that index, so ours can never commit.
- **Ambiguity:** whenever the loop observes it is no longer leader, every waiter gets `UNKNOWN_OUTCOME`, because the entry may still commit under the next leader. A waiter older than `request-timeout-ms` (5 s) also gets `UNKNOWN_OUTCOME`.
- **Definitive rejections** (nothing appended):
  - `INVALID_ARGUMENT`: validation at the gRPC boundary;
  - `OVERLOADED`: queue full or more than 1 000 pending;
  - `UNAVAILABLE`: node not running;
  - `NOT_LEADER`: `propose()` refused.
- **Fail closed:** any exception on the loop (storage I/O, a checksummed entry that fails to decode, a safety-violation assertion) answers waiters with `UNKNOWN_OUTCOME` and halts the process with exit code 70. Restarting runs recovery.
- **Peer sends** are async gRPC calls with a 2 s deadline and at most 64 in flight per peer; anything beyond is dropped and Raft retries. On any peer RPC error the channel is put into idle and its backoff reset, at most once every 2 s per peer, which forces DNS re-resolution. The JVM DNS cache TTL is 5 s.

## Why the reconnect rule exists
The Compose smoke test found a liveness bug. n2 and n3 restarted and swapped IP addresses while n1 kept running. n1's gRPC channels kept healthy TCP connections to the wrong peers. Every message was rejected (`to` mismatch), but gRPC never re-resolves while a connection is up, so n1 stayed partitioned: CANDIDATE with its term climbing 37 → 82 over 40 s while the others sat at term 7. Safety held throughout. After the fix the logs show the same misrouting (`INVALID_ARGUMENT: message addressed to n3`) heal and the cluster converge.

## Consequences
- A deposed leader answers outstanding clients `UNKNOWN_OUTCOME` even if the entry later commits. Clients resolve it by retrying the same request id (dedup).
- No PreVote: the stranded node above rejoined with a much higher term and forced one extra election (ADR 0009).
