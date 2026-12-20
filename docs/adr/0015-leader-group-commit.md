# ADR 0015: Leader group commit (natural batching)

- Status: Accepted (2026-12-20, v0.6). Refines ADR 0011 (event loop) and the "one fsync per command" limitation recorded since v0.1.

## Context
The first v0.6 benchmark (`quorumdb-bench`, real node JVMs) showed one durable append per client command on the leader:
- `logAppends == fsyncs == committed commands`, each `FileChannel.force` taking about 3.7–4 ms on the test Mac;
- throughput stopped at about 230–260 committed ops/s for 16 or 64 clients, and for 1 or 3 nodes alike. The leader's serial fsync, not replication, was the bottleneck.

Followers already batch, because one AppendEntries carries many entries and gets one fsync.

## Decision
- `RaftNode.proposeBatch(List<byte[]>)` appends all payloads as consecutive entries of the current term with **one** `storage.append` (one fsync), advances commit (single node) and replicates once. `propose(x)` is `proposeBatch([x])`.
- Event loop (`NodeServer`):
  - a client submit task only validates and queues the command in a loop-owned `pendingProposals` list;
  - each iteration runs the first task, then drains already-queued tasks without waiting, up to 256 and **never past a due tick**, then calls `flushProposals()`;
  - `flushProposals()` registers waiters for the expected indices and proposes in chunks of at most `--max-batch` (`QUORUMDB_MAX_BATCH`, 1..256, default 256).
- There is **no batching timer**. A batch is whatever arrived while the previous fsync ran, so a lone client sees no added latency.
- `--max-batch 1` restores one durable append per command. Benchmarks use it to reproduce the "before" case from the same build.
- Telemetry: `StorageStats.proposal_batches`, `batched_commands`, `max_batch`.

## Safety argument (unchanged guarantees)
- **Durable before counted:** the leader's entries are forced before `advanceLeaderCommit` and before AppendEntries is sent. The leader counts itself in a majority only for durable entries, exactly as before.
- **Never acknowledged early:** waiters still reply only after commit and apply. A batch changes when entries are appended, not when anything is acknowledged.
- **Order:** entries are appended in queue order, the same order the single-proposal path used. Dedup and versions (the log index) are unaffected.
- **Leadership change mid-iteration:** if a drained Raft message steps the node down before the flush, `proposeBatch` returns NotLeader for every command. They were never appended, so NOT_LEADER (definitive) is correct.
- **Failure:** a storage error in the batched append fails the node closed. Waiters registered for that batch get UNKNOWN_OUTCOME; collected but unproposed commands get UNAVAILABLE (definitively not appended).
- **Ticks:** draining stops when a tick is due, so heartbeats and election timers are not starved by long drains of fsync-heavy follower tasks.

## Verification
- `RaftNodeTest`: a batch gets consecutive indices, is replicated in one message and commits on a majority; a follower rejects every command in the batch with nothing appended.
- `SimulationTest`: every third random proposal is a batch of three, in all seeded fault runs (300 + 200 snapshot seeds in the default suite; 5 000 + 5 000 extra seeds run once, 0 failures).
- `NodeConfigTest`: `--max-batch` bounds.
- Real processes: the full node and gateway suites, all six lab experiments, and the benchmark's acknowledged-write verification. Before/after numbers are in [BENCHMARKS.md](../BENCHMARKS.md).

## Alternatives
- **Timer-based batching** (wait N µs to fill a batch): adds latency at low load and needs tuning. Rejected because natural batching already captures the queueing that happens during an fsync.
- **Async fsync off the loop with completion barriers:** higher potential throughput (the loop keeps working during the fsync), but adds a second owner of log durability state and new ordering barriers. Deferred.
- **Pipelining appends to followers before the leader's own fsync completes** (allowed by Raft): deferred for the same reason.

## Consequences
- With 1 client nothing changes (batch size 1). With many clients, throughput scales with batch size until the follower fsync and the round trip dominate.
- A batch can be up to 256 × 64 KiB = 16 MiB in one write. AppendEntries already splits by its own byte limits (ADR 0009).
