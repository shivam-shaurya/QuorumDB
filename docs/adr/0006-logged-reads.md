# ADR 0006 — Logged reads in v1

- Status: Accepted (2026-12-18); **superseded as the default by [ADR 0016](0016-readindex-reads.md) (2026-12-20, v0.7)**. The logged GET remains available with `--read-mode log` and is used automatically while a new leader is not yet ready.

## Decision
GET is a logged command. It is linearized at its commit index, which makes linearizability straightforward to argue and to test. Standalone mode does the same so that both modes share one model and dedup covers reads.

## Alternatives
- ReadIndex (quorum heartbeat plus apply barrier): no log append. Optional in v0.7.
- Leader leases: depend on bounded clock drift. Rejected for v1.
- Local follower reads: stale. Rejected.

## Consequences
Each read costs one fsync (standalone) or one replication round plus fsync (cluster), and grows the log.
