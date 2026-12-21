# Changelog

All notable changes. Dates are local (YYYY-MM-DD). Each version below is a development stage that added one capability on top of the previous one; none is a tagged release yet.

## [Unreleased]

### 2026-12-21 — Gateway stale-address fix
- Fixed: after a container restart changed IPs, the gateway's long-lived telemetry/admin channels could fail for a while or reach a **different node**. This made the CI lab job flaky. Telemetry answers are now checked against the expected node id and the channel re-resolves on mismatch or failure; `IsolationReply` gains `node_id` and the lab verifies it; the isolated-leader experiment polls briefly for a late-arriving write. No Raft/storage/KV change.
- Spec, assistant-instruction and starter files are no longer tracked (and were removed from history).

### 2026-12-20 — Documentation and terminology
- Internal milestone labels (M0–M7) replaced by development versions v0.1–v0.7 with capability names in docs and the changelog; milestone tags removed from code comments. Refactor with no architectural, protocol, storage or API impact.
- New `docs/GUIDE.md`: basics-to-advanced walk-through with real-world scenarios (feature flags, CAS edits, inventory, job locks) and a demo script. README reframed around the coordination-store use case, with a "How it was built" table; stale status lines fixed.
- Removed accidentally committed IDE build output (`*/bin/*.class`); `bin/` is now git-ignored.

### 2026-12-20 — v0.7: ReadIndex reads
- **ReadIndex reads** (ADR 0016, supersedes ADR 0006 as default): a GET is served by the leader after its own-term no-op commits, one heartbeat majority confirms leadership, and `lastApplied ≥ readIndex`. No log entry, no dedup slot, no leases. Falls back to a logged GET while the leader is not ready. `--read-mode readindex|log` / `QUORUMDB_READ_MODE` (default `readindex`). Telemetry `read_index_reads`, `read_index_fallbacks`.
- API semantics: GET `log_index` is now the applied index served; a failed or expired read returns NOT_LEADER / UNAVAILABLE (no effect); a same-id GET retry may return a newer value.
- Simulator checks every confirmed read for staleness; a new long-delay variant. Mutation checks recorded in ADR 0016.
- Benchmark run `2026-12-20-m7`: read-only 600 → 23 597 ops/s (16 clients), 2 360 → 48 592 (64). **Mixed workload regressed 641 → 512 ops/s** (documented, not fixed). `scripts/bench.sh` gains ReadIndex/logged scenarios and an `ONLY=` filter; the summary column is relabelled to fsyncs per logged command.
- Tests: 749 passing (+106).

### 2026-12-20
- Added the MIT license (`LICENSE`) and a License section in the README.

### 2026-12-20 — v0.6: Performance, benchmarks and hardening
- **Leader group commit** (ADR 0015): `RaftNode.proposeBatch`. The node event loop collects every command drained in one iteration (never past a due tick) and appends them with one fsync. `--max-batch` / `QUORUMDB_MAX_BATCH` (default 256; 1 = previous behaviour). Batch counters in `StorageStats`. Guarantees unchanged.
- **Benchmarks:** new `benchmarks` module (`quorumdb-bench load|failover`) driving real node JVMs, with acknowledged-write verification on unique keys. `scripts/bench.sh` matrix and `scripts/bench-summary.py`. First results in `benchmarks/results/2026-12-20-m6/` and `docs/BENCHMARKS.md`; one run is marked invalid because it hit the dedup capacity.
- **Hardening:** base images pinned by digest; Compose `cap_drop: ALL`, `no-new-privileges`, `pids_limit`, tmpfs size limits. New `docs/SECURITY.md` (surfaces, limits, gaps).
- **Release docs:** `docs/DEPLOYMENT.md` (local verified; cloud VM guide not executed).
- **Console:** Playwright e2e tests (`npm run e2e`) and a `DEMO=1` walkthrough recording. The Benchmarks page shows labelled historical results.
- **CI:** `compose` job (Linux Compose, smoke test, six experiments, e2e). Not run yet.
- Tests: 643 passing (+8: RaftNode batch 2, NodeConfig 3, Bench 3); simulator runs now include batched proposals.

### 2026-12-20 — v0.5: Observability console and fault lab
- Contracts: `observe.proto` (read-only `Observe.Telemetry`/`Log` on the client port) and `admin.proto` (`NodeAdmin.SetIsolation`, private admin port 7201, token-guarded).
- Node: storage and fsync counters (`DurableLog.Stats`, `DurableRaftStorage.Stats`), leader progress, a 500-entry event ring, a value-redacted log slice, and an application-level isolation switch with a TTL. The admin token is read from `QUORUMDB_ADMIN_TOKEN` only (≥ 16 chars) and never logged.
- `Supervisor`: PID 1 in node containers; token-guarded SIGKILL/start of the node process, a watchdog restart of crashed nodes, and auto-start after `QUORUMDB_MAX_DOWN_SECONDS`. No Docker socket.
- New `gateway` module: REST v1 with explicit outcome→HTTP mapping (UNKNOWN → 504), a telemetry poller, gateway-observed metrics, a global rate limit, demo input limits, and static console serving with CSP. The lab runner has six guided experiments, an exclusive lease, heal in `finally`, and expected-vs-observed steps.
- New `web/` console (React 19, Vite 8, TypeScript 7), served by the gateway.
- Docker: multi-stage build with `node` and `gateway` targets. Compose adds the gateway on 127.0.0.1:8080 and process health checks, and the default `QUORUMDB_SNAPSHOT_EVERY` drops from 10 000 to 200. Added `scripts/lab-smoke.sh` and a CI `web` job.
- Fixed in new v0.5 code before it was committed:
  - metrics endpoint NPE on an empty window;
  - run status was published before heal and lease release;
  - telemetry channels were stuck in reconnect backoff;
  - node order in API responses.
- Tests: 635 passing (+15).

### 2026-12-20 — v0.4: Snapshots and log compaction
- Snapshots: `KvStateMachine.snapshot/restore` (deterministic image with keys, versions, the dedup table and lastApplied) and `SnapshotFile` (atomic, CRC32C). Nodes snapshot every `--snapshot-every` applied entries (default 10 000).
- Log compaction: `DurableLog` supports a base index and an atomic `compactTo`. `DurableRaftStorage` publishes SNAPSHOT before compacting and completes an interrupted compaction on open.
- Restart restores the snapshot (commitIndex = lastApplied = snapshotIndex).
- InstallSnapshot: chunked transfer with offsets, seq flow control and an end-to-end CRC32C. A follower never moves its applied state backwards.
- Contracts: `raft.proto` gains `InstallSnapshotMsg`/`InstallSnapshotResponseMsg`; `kv.proto` `NodeStatus` gains `snapshot_index`; the CLI shows it.
- Simulator: model snapshots, invariants adjusted for compacted logs, 200 random snapshot seeds and 3 scripted snapshot scenarios.
- Guided experiment 4 verified on real processes.
- Refactor, no behaviour change: `CommandCodec.string/value` made package-private for reuse by the snapshot decoder.
- Tests: 620 passing.

### 2026-12-19 — v0.3: Replicated cluster
- Added `contracts`: `raft.proto` (one-way peer `Deliver`) and `kv.proto` (client v1 with explicit statuses), plus the `KvProto` mapping. Pinned gRPC 1.86.0 and protobuf 3.25.9.
- Added `node`: `NodeServer` with a single event loop owning Raft, the KV state machine and client waiters. Replies are sent only after commit and apply; UNKNOWN_OUTCOME on leadership loss or timeout; fail-closed exit (code 70); peer channels re-resolve DNS after errors.
- Added `client`: `QuorumClient` (same-id retries with backoff and jitter, Committed/Unknown/Failed outcomes), the `quorumdb` CLI, `History`, and a per-key WGL `LinearizabilityChecker`.
- Added Docker Compose: three nodes with private volumes, non-root, read-only root filesystem, localhost-only client ports. Added `scripts/compose-smoke.sh` with a convergence check.
- Fixed a liveness bug found by the smoke test: a node stayed partitioned after its peers restarted with swapped IPs.
- Refactor, no behaviour change: result formatting moved to `Result.format`, shared by both CLIs.
- Tests: 397 passing, including 7 tests against real 3-process clusters.

### 2026-12-19 — v0.2: Raft consensus core
- Added the `raft-core` module: a deterministic tick-driven `RaftNode` with elections (randomized timeouts, durable term+vote, up-to-date log check), replication (prefix check, conflict truncation, batch limits, hint backtracking, seq-based flow control), a current-term-only majority commit and in-order apply. Plus `MemoryRaftStorage` and `DurableRaftStorage`.
- Storage: `HardStateFile` (atomic, CRC32C), `DurableLog.read` and `termAt`.
- Deterministic simulator (drop, duplication, reordering, partitions, crash/restart) checking Raft safety invariants after every step, and a scripted Figure 8 scenario.
- Tests: 376 passing; 5 000 extra simulator seeds passing.
- ADRs 0007–0009.

### 2026-12-18 — v0.1: Durable single-node store
- Added the `kv` module: validated sealed `Command`s (PUT/GET/DELETE/CAS/NOOP), a canonical binary `CommandCodec` v1, and a deterministic `KvStateMachine` with log-index versions, request dedup (SHA-256 fingerprint) and deterministic key/dedup limits.
- Added the `storage` module: `DurableLog` frame v1 (header CRC32C plus payload CRC32C), fail-closed recovery with torn-tail truncation, durable suffix truncation, `DirectoryLock`, and `AtomicFiles` (temp + force + atomic rename + directory force).
- Added the `standalone` module: `StandaloneDb` (commit = durable append, logged reads, an `IDENTITY` file) and a CLI.
- Tests: 39 passing, including exhaustive torn-tail and single-byte-corruption tests and a real SIGKILL crash test.

### 2026-12-18 — Project setup
- Gradle 9.9.3 wrapper, multi-module build targeting Java 21, GitHub Actions workflow (not yet run), ADRs 0001–0006, README, API, runbook and benchmark docs.
