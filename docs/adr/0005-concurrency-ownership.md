# ADR 0005 — Serialized ownership of log and state machine

- Status: Accepted for standalone (2026-12-18, v0.1). The Raft event loop is planned for v0.2.

## Decision
- `KvStateMachine` and `DurableLog` are not thread-safe. Each has exactly one owner that serializes access.
- Standalone: one `ReentrantLock` covers `assign index → append+force → apply → return`, so log order equals apply order equals index order. `ReentrantLock` rather than `synchronized`, because on Java 21 a virtual thread blocked in `synchronized` pins its carrier during fsync.
- v0.2 plan: one event-loop thread per Raft node owns term, role, log metadata, commitIndex and apply. Timers and RPC callbacks enqueue events and never mutate state directly.

## Alternatives
- Fine-grained locks over a shared map: faster reads, but the order of log and apply becomes hard to reason about. It also does not match how Raft serializes commits.
- Group commit (batch several commands per fsync): optional measured optimization later, with the same "ack after force" barrier.

## Consequences
Throughput is about 1 / fsync latency. This will be measured in v0.6 and has not been measured yet.
