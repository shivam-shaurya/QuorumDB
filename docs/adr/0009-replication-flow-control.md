# ADR 0009 — Replication flow control, batching and backtracking

- Status: Accepted (2026-12-19, v0.2)

## Decision
- Each AppendEntries carries a per-follower `seq` that the follower echoes. `seq` is used **only for flow control**, never for safety:
  - A **success** response from the current term is always absorbed, even if late, because success facts are monotonic within a term. `matchIndex = max(matchIndex, resp.matchIndex)` and nextIndex never regresses below `matchIndex + 1`.
  - Only the response to the **latest** `seq` clears "in flight", triggers the next send, or applies a failure backtrack. Duplicated or stale responses therefore cannot cause extra sends or wrong backtracking. A test sends one response three times and checks for exactly one follow-up send.
- At most one proposal-driven request is in flight per follower. Every heartbeat (3 ticks) resends to each follower from `nextIndex`, which also retries lost messages. Retries are bounded by the heartbeat rate; there are no busy loops.
- **Batches:** at most `maxEntriesPerAppend` entries (default 64) and `maxBytesPerAppend` payload bytes (default 512 KiB), with at least one entry.
- **Backtracking on failure:** `nextIndex = max(matchIndex+1, min(nextIndex-1, followerLastIndex+1))`. This is simple decrement plus the follower's log-length hint. Term-based conflict hints are not implemented.
- **Follower:** `matchIndex` in the reply is `prevLogIndex + entries.size()`, the prefix this request proved. `commitIndex = max(commitIndex, min(leaderCommit, that index))`. It truncates only at the first index whose term differs. Overwriting an index ≤ its own `commitIndex` throws, as a safety violation.

## Not implemented (documented limitations)
- **PreVote / CheckQuorum:** a node rejoining after isolation with an inflated term forces the leader to step down; this disrupts availability but not safety. An isolated leader keeps reporting LEADER in its old term until it hears a higher term. It cannot commit.
- **Pipelining** of several outstanding requests per follower.
- **Leadership transfer.**
