# ADR 0007 — Deterministic, tick-driven Raft core behind storage/transport interfaces

- Status: Accepted (2026-12-19, v0.2)

## Decision
- `raft-core` holds the protocol as a plain object, `RaftNode`. It has three inputs (`tick()`, `handle(Message)`, `propose(bytes)`) and three outputs (`Transport.send`, `Applier.apply`, `RaftStorage` writes). It has no threads, clocks, sockets or randomness of its own: `Random` is injected.
- Time is counted in **ticks**. Defaults: election timeout randomized in [10, 20) ticks, heartbeat every 3 ticks. Tests drive ticks directly. The v0.3 node will tick from a monotonic scheduler (`System.nanoTime`-based) on its event loop. Safety never depends on tick timing; liveness needs heartbeat < election timeout.
- `RaftStorage` sits at a real boundary with two implementations:
  - `MemoryRaftStorage` for unit tests and the simulator. It survives simulated crashes, which models intact disks.
  - `DurableRaftStorage`: `DurableLog` (`raft.log`) plus `HardStateFile` (`HARDSTATE`), `IDENTITY` (mode=raft, node id) and `LOCK`.
- `raft-core` depends on `storage` (for `LogEntry`) but not on `kv`. The leader's no-op payload is injected, and v0.3 will pass the kv codec's NOOP encoding.

## Alternatives
- Wall-clock timers inside the node: non-deterministic and needs sleeps in tests. Rejected.
- Embedding an existing Raft library: forbidden by the spec.
- Making the Simulation generic over `RaftStorage`: `entry()` throws `IOException`, which adds noise. Durable storage is instead covered by a small 3-node on-disk cluster test.

## Consequences
- Any interleaving can be replayed from a seed, and a scripted manual-delivery mode can reproduce paper scenarios such as Figure 8.
- The v0.3 event loop must call the node from exactly one thread.
