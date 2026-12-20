# ADR 0002 — Append-only log + in-memory map (+ snapshots in v0.4), not LSM-first

- Status: Accepted (2026-12-18, v0.1)

## Decision
v1 persistence is a single append-only checksummed log, which becomes the Raft log in v0.2. The KV map is rebuilt in memory on open by replaying the log. Snapshots and log compaction come in v0.4. An LSM backend stays optional (v0.7).

## Alternatives
- **LSM-first** (memtable, SSTables, compaction): better for datasets larger than RAM, but it adds a second durable structure whose applied index must stay atomic with Raft's. Not needed for correctness and would delay the project.
- **B-tree/page store**: in-place updates need a WAL anyway, plus a page cache and torn-page handling.

## Consequences
- Data must fit in RAM. Startup time is proportional to log length until v0.4 snapshots exist.
- Every command, reads included, is one log record, so disk use grows until compaction (v0.4).
- Write throughput in v0.1 is bounded by fsync latency (one force per command, no group commit).
