# ADR 0012 — Client retry policy and linearizability checking

- Status: Accepted (2026-12-19, v0.3)

## Client (`QuorumClient`)
- One logical request keeps one `RequestId` across all retries. `nextId()` gives fresh ids; fresh reads use fresh ids.
- Retry loop with an overall deadline (default 10 s) and a per-attempt timeout (default 3 s):
  - backoff is exponential, capped at 1 s, with jitter in [cap/2, cap];
  - a `NOT_LEADER` hint naming a known endpoint is retried immediately; otherwise the next endpoint is tried.
- **Outcome:**
  - `Committed(result, logIndex, node)` on any `OK` reply;
  - `Failed` on `INVALID_ARGUMENT`, or when every attempt was definitively refused. A gRPC error caused by `ConnectException` counts as refused, because the request never left the process;
  - otherwise `Unknown`: an `UNKNOWN_OUTCOME` reply, a deadline, or a connection lost after sending, with no later `OK`.
  - **A timeout is never reported as "not written".**
- Not exactly-once delivery: dedup only stops a logical request from taking effect twice in this database.

## Checker (`LinearizabilityChecker`)
- WGL-style exhaustive search with memoization, run per key. This is sound because single-key linearizability is local, or compositional.
- The sequential model is one versioned key.
- Committed ops must take effect once, inside their real-time interval, with exactly the recorded result.
- Unknown ops may take effect once at any point after invocation, or never.
- Failed ops are dropped.
- Versions must increase in linearization order. An unknown write's version is bound by its first later observation. This leniency can miss some violations but never reports a false one.
- Bounded to 62 ops per key because the search is exponential.

## Evidence and limits
- Unit tests check known-good histories, and known-bad ones: stale read, read going backwards, lost acknowledged write, two CAS winners, an unwritten value, decreasing versions.
- In the real 3-process tests:
  - **leader-kill history:** 120 ops, all committed (the clients retried through the failover), linearizable;
  - **majority-loss history:** 123 ops, 111 committed and 12 unknown, linearizable.
- Not a proof. Histories are short. No mutation test of the end-to-end path (for example deliberately serving unlogged reads) has been done yet.
