# QuorumDB — living architecture and engineering change history

> **Status: v0.1–v0.7 implemented and verified (2026-12-20).** Three real node processes replicate a KV store over gRPC with Raft: durable checksummed log, snapshots and log compaction, request deduplication, group commit, ReadIndex linearizable reads, an observability console with a constrained fault lab, and reproducible benchmarks. Section 1 has the evidence table; section 10 is the dated build history.

## 1. Purpose and status

QuorumDB is a standalone Java distributed KV database with a custom persistent log, deterministic state machine, fixed-membership Raft consensus and an observable developer playground. It is independent of Orchestrix.

Current version: **v0.7 (ReadIndex reads).** v0.7 is committed and pushed to `shivam-shaurya/QuorumDB`, where CI (build, web, compose) passed. Last verified: 2026-12-20:
- `./gradlew build --rerun-tasks`: 749/749 tests pass (JDK 25 with `--release 21`, macOS arm64);
- v0.7 ReadIndex benchmark `benchmarks/results/2026-12-20-m7` (see [BENCHMARKS.md](BENCHMARKS.md));
- the items below are from the v0.6 verification and were not repeated for v0.7:
- `web/`: `npm run build` passes; Playwright end-to-end tests 4/4 against the running stack;
- clean-checkout start (all non-ignored files copied to a fresh directory, separate Compose project): build, all containers healthy, `compose-smoke.sh` OK, `lab-smoke.sh` 6/6 PASSED, e2e 4/4, data and dedup preserved across `down`/`up`;
- benchmark run `benchmarks/results/2026-12-20-m6` (see [BENCHMARKS.md](BENCHMARKS.md)).

| Component | Status | Evidence |
|---|---|---|
| Build, modules, CI workflow | Verified: local build, and GitHub Actions passed on the pushed v0.6 code | `./gradlew build`; `.github/workflows/ci.yml` |
| KV commands / CAS / request dedup | Verified (unit) | `KvStateMachineTest` (13), `CommandCodecTest` (4) |
| Binary log / recovery / dir lock | Verified (unit + crash-point + real SIGKILL) | `DurableLogTest` (9), `DirectoryLockTest` (3), `ProcessCrashTest` (3 runs) |
| Standalone DB + CLI | Verified (integration) | `StandaloneDbTest` (7), manual CLI session in history |
| Hard state (term/vote) | Verified (unit + restart) | `HardStateFileTest` (3), `DurableRaftStorageTest` (4) |
| Raft core / simulated transport | Verified in simulation (not on a real network) | `RaftNodeTest` (30), `SimulationTest` (609: +100 long-delay read seeds since v0.7; 300 seeded fault runs + 200 seeded runs with snapshots + 9 scripted incl. Figure 8), extra sweeps of 5 000 seeds each (with and without snapshots) |
| Three real networked nodes (gRPC) | Verified (localhost JVMs + Docker Compose) | `ClusterProcessTest` (8), compose smoke |
| Commit/apply replies, logged GET, CAS, dedup over Raft | Verified (integration) | `ClusterProcessTest`: failover, no-quorum, full restart, CAS contention |
| Client SDK/CLI with retries; history linearizability checker | Verified (unit + 2 real histories) | `LinearizabilityCheckerTest` (11), history tests in `ClusterProcessTest` |
| Docker Compose deployment (local) | Verified locally, with process health checks (supervisor `/health`, gateway `/api/v1/health`) | `docker-compose.yml`, `scripts/compose-smoke.sh`, `scripts/lab-smoke.sh` |
| Snapshots / log compaction / InstallSnapshot | Verified (unit + crash-point + simulation + real processes) | `LogCompactionTest` (4), `KvSnapshotTest` (4), `SnapshotStorageTest` (6), `InstallSnapshotTest` (5), `SimulationTest` (+203: 200 snapshot seeds + 3 scripted), `ClusterProcessTest.laggedFollowerCatchesUpThroughSnapshotAndDedupSurvives`, extra sweep of 5 000 snapshot seeds |
| Node telemetry (`Observe`) and isolation switch (`NodeAdmin`) | Verified (real processes) | `SupervisorAndTelemetryTest.telemetryLogSliceAndIsolationSwitch` |
| Supervisor (SIGKILL/start, watchdog, auto-heal) | Verified (real processes) | `SupervisorAndTelemetryTest` (kill + auth, crash restart + forgotten-stop heal) |
| Gateway REST v1, telemetry poller, metrics, rate limit | Verified (integration) | `GatewayLabTest` (4 API tests), `MetricsTest` (2) |
| Guided experiments 1–6 (lab runner) | Verified (3 supervisor JVMs locally + Docker Compose) | `GatewayLabTest` (6 scenarios, 8 consecutive green runs), `scripts/lab-smoke.sh` in Compose |
| Web console | Builds and renders live data (headless screenshots of 5 pages). No automated UI tests | `web/`, `npm run build` |
| Leader group commit | Verified (unit + simulation + real processes + benchmark) | `RaftNodeTest` (+2), `SimulationTest` (batched proposals in all seeded runs), `NodeConfigTest` (3), before/after in BENCHMARKS.md |
| Load and failover benchmarks | Measured (local JVMs, one laptop) | `scripts/bench.sh`, `benchmarks/results/2026-12-20-m6/` and `-m7/`, `BenchTest` (3) |
| Console end-to-end tests | Verified locally (Playwright, real browser, running stack) | `web/e2e/console.spec.ts` (4) |
| Container hardening, digest-pinned images | Verified (clean-checkout run) | `docker-compose.yml`, `Dockerfile`, [SECURITY.md](SECURITY.md) |
| Linux CI (build, web, Compose + lab + e2e) | Verified on GitHub Actions for v0.6; v0.7 not pushed yet | `.github/workflows/ci.yml` |
| Cloud deployment | Guide only, **not executed**; no public URL | [DEPLOYMENT.md](DEPLOYMENT.md) |
| ReadIndex reads (default GET path, v0.7) | Verified (unit + simulation with stale-read check + mutation checks + real processes + benchmark) | `RaftNodeTest` (+4), `SimulationTest` (reads in every random run, +100 long-delay seeds), `KvStateMachineTest` (+1), `NodeConfigTest` (+read mode), `ClusterProcessTest.readIndexGetAddsNoLogEntryWhileLoggedModeDoes`, ADR 0016 |
| Custom LSM backend | Optional future work | None |

## 2. Architecture

### 2.1 Current (v0.1): single node

```mermaid
flowchart LR
  CLI[Cli: one command per process] --> DB[StandaloneDb<br/>writer lock]
  DB -->|encode| CODEC[CommandCodec]
  DB -->|append + force| LOG[DurableLog<br/>log.qdb]
  DB -->|apply index, cmd| SM[KvStateMachine<br/>map + dedup table]
  DB --> LOCK[DirectoryLock<br/>LOCK]
  DB --> ID[IDENTITY<br/>atomic publish]
```

Module dependencies (Gradle): `standalone → kv, storage`; `raft-core → storage` (api); `contracts → kv` (+ gRPC/protobuf); `node → raft-core, contracts`; `client → contracts`. Pinned third-party versions live in `gradle/libs.versions.toml` (ADR 0010). `kv` and `storage` have no dependencies on each other or on third-party libraries. `storage` treats payloads as opaque bytes, so the same log can become the Raft log in v0.2.

| Module | Path | Contents |
|---|---|---|
| kv | `kv/src/main/java/io/quorumdb/kv/` | `Command` (sealed, validated), `Result` (sealed), `CommandCodec`, `KvStateMachine` |
| storage | `storage/src/main/java/io/quorumdb/storage/` | `DurableLog`, `LogEntry`, `CorruptLogException`, `DirectoryLock`, `AtomicFiles` |
| standalone | `standalone/src/main/java/io/quorumdb/standalone/` | `StandaloneDb`, `Cli` |
| contracts | `contracts/src/main/proto/`, `contracts/src/main/java/io/quorumdb/contracts/` | `raft.proto` (peer), `kv.proto` (client v1), `KvProto` mapping |
| node | `node/src/main/java/io/quorumdb/node/` | `NodeServer` (event loop, waiters, gRPC services, peer transport), `PeerCodec`, `NodeConfig`, `Main` |
| client | `client/src/main/java/io/quorumdb/client/` | `QuorumClient` (retries), `Outcome`, `Cli`, `check/History`, `check/LinearizabilityChecker` |
| raft-core | `raft-core/src/main/java/io/quorumdb/raft/` | `RaftNode`, `Message`, `RaftConfig`, `RaftStorage` (+ `MemoryRaftStorage`, `DurableRaftStorage`), `Transport`, `Applier`, `ProposeResult`, `RaftStatus` |

Storage additions in v0.2: `DurableLog.read(index)` (re-verifies the payload CRC), `DurableLog.termAt(index)` (in memory), and `HardStateFile`.

### 2.1b Raft core (v0.2): deterministic, single-owner

```mermaid
flowchart LR
  DRV[Owner: simulator / tests now; event loop in v0.3] -->|tick / handle / propose| RN[RaftNode]
  RN -->|send| TR[Transport]
  RN -->|apply committed| AP[Applier → KvStateMachine in v0.3]
  RN -->|saveHardState / append / truncate| ST[RaftStorage]
  ST --> MEM[MemoryRaftStorage: simulator]
  ST --> DUR[DurableRaftStorage]
  DUR --> HS[HARDSTATE]
  DUR --> RL[raft.log: DurableLog]
  DUR --> IDF[IDENTITY mode=raft node=ID]
```

### 2.1c Running cluster (v0.3, verified)

```mermaid
flowchart TD
  CLI[quorumdb CLI / QuorumClient<br/>retries, same request id] -->|gRPC Kv.Submit / Status<br/>client port 7001| N1
  CLI --> N2
  CLI --> N3
  subgraph compose network
    N1[n1 JVM: NodeServer<br/>raft-loop thread] <-->|gRPC RaftPeer.Deliver<br/>peer port 7101, not published| N2[n2 JVM]
    N2 <--> N3[n3 JVM]
    N1 <--> N3
  end
  N1 --> V1[(volume n1-data:<br/>IDENTITY HARDSTATE SNAPSHOT raft.log)]
  N2 --> V2[(n2-data)]
  N3 --> V3[(n3-data)]
```

Compose (`docker-compose.yml`):
- containers run as uid 10001 with a read-only root filesystem, `/tmp` as tmpfs, `mem_limit` 512m, 1 CPU and `restart: unless-stopped`;
- client ports are published only on `127.0.0.1:7001-7003`;
- the image is a multi-stage build (`eclipse-temurin:21-jdk` → `21-jre`), not digest-pinned.

There is no gateway yet, so clients talk to nodes directly.

### 2.1d Snapshots and compaction (v0.4, verified)

```mermaid
flowchart LR
  subgraph loop[raft-loop thread, every --snapshot-every applied entries]
    SM["KvStateMachine.snapshot()<br/>sorted keys, versions,<br/>dedup table, lastApplied"] --> RN["RaftNode.takeSnapshot<br/>index = lastApplied"]
  end
  RN --> S1["(1) SNAPSHOT<br/>temp, force, rename, dir force"]
  S1 --> S2["(2) raft.log rewritten:<br/>entries > index only"]
  RN -. follower nextIndex ≤ snapshotIndex .-> IS["InstallSnapshot chunks<br/>≤ 512 KiB, offset/done/crc32c"]
```

- Who owns what: the snapshot is taken on the event loop, so the image is exactly the state at `lastApplied`. `DurableRaftStorage` owns the files. The leader keeps its latest snapshot in memory to stream it.
- Invariant: `snapshotIndex <= lastApplied <= commitIndex`. A snapshot contains only committed state, and a node never installs one at or below its own `commitIndex`, so applied state never moves backwards.
- Decisions, failure cases and the deviation from the spec's generations-plus-manifest wording: [ADR 0013](adr/0013-snapshots-compaction-and-install-snapshot.md).

### 2.1e Gateway, telemetry and fault lab (v0.5, verified)

```mermaid
flowchart TD
  B[Browser: web console<br/>React, polling] -->|HTTP 127.0.0.1:8080<br/>same origin| G
  CURL[curl / scripts] --> G
  subgraph compose network
    G[gateway JVM<br/>REST v1 · telemetry poller · metrics · rate limit · Lab] -->|Kv.Submit via QuorumClient<br/>Observe.Telemetry / Log :7001| N1
    G -->|NodeAdmin.SetIsolation :7201<br/>Bearer token| N1
    G -->|POST /v1/kill, /v1/start :7301<br/>Bearer token| S1
    subgraph c1[container n1]
      S1[Supervisor PID 1<br/>watchdog] -->|spawn / SIGKILL| N1[node JVM]
    end
    N1 <-->|peers :7101| N2[n2 container] & N3[n3 container]
  end
```

- Telemetry is read on each node's event loop (consistent with its Raft state at that instant) and is always that node's own view. The gateway adds only what it observed itself (reachability, restarts seen by boot id, its own command latencies).
- Fault actions are fixed. There are two kinds: SIGKILL/start of the node process through the container's own supervisor, and an application-level isolation switch with a TTL enforced inside the node. All of them need the admin token. No Docker socket, shell or host access exists anywhere.
- Lab runs hold an exclusive lease and always heal in `finally`. Their final status is published only after heal and lease release.
- Decisions, deviations (no Prometheus, no separate frontend container, application-level partition) and risks: [ADR 0014](adr/0014-gateway-telemetry-and-constrained-fault-lab.md).

### 2.2 Target (unchanged from baseline)

```mermaid
flowchart TD
  UI[Developer console] --> G[Gateway / client]
  CLI[CLI] --> G
  G --> N1[Node 1 JVM]
  G --> N2[Node 2 JVM]
  G --> N3[Node 3 JVM]
  N1 <-->|Raft RPC| N2
  N2 <-->|Raft RPC| N3
  N1 <-->|Raft RPC| N3
  N1 --> D1[(Private durable log and snapshot)]
  N2 --> D2[(Private durable log and snapshot)]
  N3 --> D3[(Private durable log and snapshot)]
```

Planned modules: `raft-core` (v0.2), `contracts` + `node` (v0.3), `client`, `gateway`, `web` (v0.5), `cluster-tests`/`benchmarks` as needed. Each is created only when it has code (ADR 0001).

## 3. Command flow

### 3.1 Current standalone flow (verified)

```mermaid
sequenceDiagram
  participant C as Caller (CLI/test)
  participant DB as StandaloneDb
  participant L as DurableLog
  participant SM as KvStateMachine
  C->>DB: submit(cmd)  [writer lock]
  DB->>L: append(index=last+1, term=0, encode(cmd))
  L->>L: write loop + force(true)
  L-->>DB: durable
  DB->>SM: apply(index, cmd) → dedup check → execute
  SM-->>DB: Result
  DB-->>C: committed Result
```

- Commit point in standalone mode is the return of the durable append. A command is answered only after `force` returns.
- If `append` throws, the outcome is **unknown**: the record may be on disk and will then apply on the next open. The DB instance refuses further commands until it is reopened.
- A record that reached disk without an acknowledgement (crash between write and reply) is committed and applied on recovery. The client saw a failure or timeout, so its outcome was ambiguous, never "not written".
- Every command (GET included) is logged (ADR 0006). This is the standalone DB only; in the cluster, GET uses ReadIndex since v0.7 (section 3.4).

### 3.2 Raft protocol (v0.2, implemented in `raft-core`, verified in simulation)

Roles:

```mermaid
stateDiagram-v2
  [*] --> Follower: start / restart (restore snapshot; commitIndex = lastApplied = snapshotIndex, else 0)
  Follower --> Candidate: election timeout (no valid leader contact, no vote granted)
  Candidate --> Candidate: timeout (split vote): term+1, new random timeout
  Candidate --> Leader: votes from a majority (distinct ids, current term only)
  Candidate --> Follower: AppendEntries of same term, or any higher term
  Leader --> Follower: any message or response with a higher term
```

Election (every arrow out of a node happens after the persistence shown before it):

```mermaid
sequenceDiagram
  participant A as Candidate A
  participant B as Follower B
  A->>A: persist (term+1, votedFor=A)
  A->>B: RequestVote(term, lastLogIndex, lastLogTerm)
  B->>B: higher term? persist (term, none)
  B->>B: grant iff no other vote this term AND A's log up to date (last term, then index)
  B->>B: persist votedFor=A, reset election timer
  B-->>A: RequestVoteResponse(granted)
  A->>A: majority → Leader: nextIndex=last+1, matchIndex=0, append no-op(term)
```

Replication, commit and conflict repair:

```mermaid
sequenceDiagram
  participant L as Leader (term T)
  participant F as Follower
  L->>L: propose: append + force (Accepted ≠ committed)
  L->>F: AppendEntries(prevIndex, prevTerm, entries ≤64 / ≤512KiB, leaderCommit, seq)
  alt prefix missing or term mismatch
    F-->>L: success=false, lastLogIndex hint
    L->>L: nextIndex = max(match+1, min(next-1, hint+1)); resend
  else prefix matches
    F->>F: skip identical entries; truncate at first conflicting index (never ≤ own commitIndex); append + force
    F->>F: commitIndex = max(commitIndex, min(leaderCommit, prevIndex+|entries|)); apply in order
    F-->>L: success, matchIndex = prevIndex+|entries|, seq
    L->>L: matchIndex = max(..); commit N iff majority match ≥ N AND log[N].term == T; apply
  end
```

Restart: hard state and log come from disk. The state machine is restored from the snapshot, if there is one, and commitIndex and lastApplied start at the snapshot index. Log entries after it are applied only after a leader re-establishes commitment (ADR 0008 as amended by ADR 0013). Flow control and backtracking: ADR 0009.

Catch-up after compaction (v0.4, ADR 0013):

```mermaid
sequenceDiagram
  participant L as Leader (term T, snapshot at S)
  participant F as Lagging follower
  L->>F: AppendEntries(prev = nextIndex-1)
  F-->>L: success=false, lastLogIndex hint
  L->>L: nextIndex ≤ S: switch to snapshot
  loop one chunk in flight, seq flow control
    L->>F: InstallSnapshot(S, term(S), offset, data, done, crc32c, seq)
    F->>F: offset == bytes held? append : reply expected offset
    F-->>L: InstallSnapshotResponse(nextOffset, installed=false)
  end
  F->>F: done: verify crc32c → restore state machine → persist SNAPSHOT + compact log
  F->>F: commitIndex = lastApplied = S
  F-->>L: installed=true
  L->>L: matchIndex = S, nextIndex = S+1 → AppendEntries resumes
```

A follower answers an AppendEntries whose `prevLogIndex` is below its snapshot as matching. That prefix is committed on the follower, so by Leader Completeness the leader holds the same entries.

### 3.3 Client request in the cluster (v0.3, verified)

```mermaid
sequenceDiagram
  participant C as QuorumClient
  participant G as gRPC thread (any node)
  participant L as raft-loop (leader)
  participant F as Followers
  C->>G: Submit(clientId, seq, op)
  G->>G: validate (KvProto.fromProto) → INVALID_ARGUMENT if bad
  G->>L: queue.offer(task) → OVERLOADED if full
  L->>L: collect commands drained this loop iteration (v0.6 group commit)
  L->>L: register waiters(lastIndex+1..+k, term); proposeBatch: ONE durable append → NOT_LEADER(hint) for all if follower
  L->>F: AppendEntries (Deliver)
  F-->>L: AppendEntriesResponse (Deliver)
  L->>L: current-term majority → commit → apply: KvStateMachine (dedup, CAS, logged GET)
  L-->>C: OK(result, logIndex) only after commit + local apply
  Note over L,C: leadership lost → UNKNOWN_OUTCOME; waiter timeout (5 s) → UNKNOWN_OUTCOME;<br/>other term applied at that index → NOT_LEADER (ours can never commit)
  C->>C: on UNKNOWN/timeout: retry same request id (dedup returns the original result)
```

Concurrency ownership (ADR 0011):

| State | Owner | Other threads may |
|---|---|---|
| RaftNode, KvStateMachine, waiter table, DurableRaftStorage | `raft-loop-<id>` (one thread) | only enqueue tasks (bounded 10 000) |
| gRPC server threads (8, fixed pool) | gRPC | validate input, enqueue, reply to rejected requests |
| peer channels | gRPC client internals | count in-flight sends (≤ 64 per peer); re-resolve after errors |

Group commit (v0.6, [ADR 0015](adr/0015-leader-group-commit.md)): each loop iteration runs one task, drains already-queued tasks without waiting (up to 256, stopping when a tick is due), then proposes all collected client commands with one `storage.append` (one fsync), in chunks of at most `--max-batch` (default 256). There is no batching timer. Replies still wait for commit and apply.

The leader's no-op payload is `CommandCodec.encode(Noop)`, applied as `NoopApplied` so that indices stay contiguous in the state machine.

### 3.4 ReadIndex GET (v0.7, verified; ADR 0016)

```mermaid
sequenceDiagram
  participant C as Client
  participant L as Leader loop
  participant F as Followers
  C->>L: GET k (queued)
  L->>L: own-term no-op committed? no → logged GET (3.3)
  L->>L: readIndex = commitIndex; requiredSeq[p] = next seq
  L->>F: AppendEntries/heartbeat (one round per batch of GETs)
  F-->>L: same-term replies with seq ≥ requiredSeq
  L->>L: majority (self included) and lastApplied ≥ readIndex
  L-->>C: OK value, log_index = lastApplied (no log entry, no dedup record)
  Note over L: step-down → NOT_LEADER · not confirmed in time → UNAVAILABLE (a read has no effect)
```

- Complexity: per batch of B reads, one message per follower and O(B·n) acknowledgement bookkeeping. No disk write.
- Ownership: all ReadIndex state lives in `RaftNode` and is touched only by the node loop thread. `NodeServer` keeps the waiters.
- No leases and no clock assumption. A deposed leader cannot gather a majority of same-term replies to messages sent after the read arrived.
- `--read-mode log` restores logged GETs; the logged path is also the automatic fallback until the new leader is ready.

## 4. Persistence layout and crash model (v0.1 verified)

Data directory:

| File | Purpose | Write protocol |
|---|---|---|
| `LOCK` | OS advisory lock (`FileChannel.tryLock`); a second process or open fails | Created on open; lock released by the OS on process death |
| `IDENTITY` | `quorumdb\nformat=1\nmode=standalone\n` (exact match required) | temp + force + `ATOMIC_MOVE` + directory force; published **before** the log exists |
| `log.qdb` | Append-only log, the only source of truth | positional write loop + `force(true)` per append |

Frame (ADR 0003), big-endian, 33 bytes overhead:
`u32 magic "QDB1" | u8 ver=1 | u32 len | i64 index | i64 term | u32 crc32c(header) | payload | u32 crc32c(payload)`

Command payload (CommandCodec, `formatVersion=1`): `u8 ver | u8 type | [u16+clientId | i64 seq | u16+key] | PUT: i32+value | CAS: u8 kind [i64 expected] i32+value`. Strict UTF-8, bounded lengths, no trailing bytes.

Recovery on open:
1. Acquire LOCK.
2. Validate IDENTITY. If the log exists but IDENTITY does not, fail. If IDENTITY does not match, fail.
3. Scan frames in order. Validate magic, version, header CRC, length bounds, payload CRC, contiguous index and non-decreasing term.
4. Truncate only an incomplete tail (short header fragment, body past EOF, all-zero tail), then force.
5. Any other inconsistency throws `CorruptLogException` and leaves the file byte-for-byte untouched.
6. Decode and apply each entry in order. A checksummed entry that fails to decode is fatal.

Raft data directory (`DurableRaftStorage`, v0.2):

| File | Purpose | Write protocol |
|---|---|---|
| `LOCK` | as above | as above |
| `IDENTITY` | `quorumdb\nformat=1\nmode=raft\nnode=<id>\n`. A standalone dir or another node's dir is refused. | atomic publish, before any other file |
| `HARDSTATE` | `u32 "QDHS" \| u8 ver=1 \| i64 term \| u16 len \| votedFor \| u32 crc32c` | atomic publish per change (term and vote together) |
| `SNAPSHOT` (v0.4) | `u32 "QDSN" \| u8 ver=1 \| i64 lastIndex \| i64 lastTerm \| u32 len \| data \| u32 crc32c(all preceding)`; data = KV image (`"QDKV"` v1, see `KvStateMachine.snapshot`) | atomic publish (temp, force, `ATOMIC_MOVE`, dir force); one generation retained |
| `raft.log` | DurableLog frames v1; payload = command bytes. Since v0.4 it holds only entries after `SNAPSHOT.lastIndex`; a non-empty file's base comes from its first frame, an empty one's from the snapshot | append + force; compaction = atomic rewrite of the retained suffix, only **after** SNAPSHOT is durable |

Opening a Raft directory fails if:
- IDENTITY is missing but other files exist, or IDENTITY does not match;
- the log or a SNAPSHOT exists but HARDSTATE is missing;
- the HARDSTATE term is below the last log term (or the snapshot term);
- the log starts after the snapshot (a gap);
- the first log term is below the snapshot term;
- any file is corrupt.

A log whose base is behind the snapshot is the leftover of a crash between publishing the snapshot and compacting the log. Open completes the compaction, keeping the suffix only if the entry at the snapshot index has the snapshot's term. Each crash point is reproduced in `SnapshotStorageTest`.

Crash model tested: process kill (SIGKILL) and every truncation point of the final frame. **Not tested:** power loss, a lying disk cache, the macOS `F_FULLFSYNC` question, disk-full behaviour. Disk loss and repair of arbitrary corruption are out of scope.

## 5. Correctness and failure contract

Verified in v0.1 (single node, tests listed in section 8):
- Every acknowledged write survives process crash and restart.
- Torn final appends are discarded. Unacknowledged torn data is never visible.
- Every single-byte corruption of a complete log is detected and refused (exhaustive over a 3-record log), and the file is not modified.
- The state machine is deterministic: identical command sequences give identical results (2 000-command seeded replay).
- Dedup returns the original result across restart. Same id with a different payload gives `RequestConflict`.
- Concurrent CAS read-modify-write by 8 threads loses no updates (400 increments, exact).
- Two processes cannot open the same directory.

Raft safety properties are checked in the deterministic simulator after **every step** of every run. This is evidence from bounded random and scripted exploration, not a proof:

| Raft property / rule (paper ref) | Code | Evidence |
|---|---|---|
| Election safety: ≤ 1 leader per term (§5.2) | `handleVoteResponse`, `handleRequestVote` | Simulator invariant `leaderOfTerm`; `RaftNodeTest.grantsAtMostOneVotePerTerm…` |
| One durable vote per term, across restarts (Fig. 2) | `saveHardState` before reply | Simulator invariant `voteOf` (watches every grant); `voteSurvivesRestartSoNoDoubleVote`; mutation: vote not persisted → 241/300 seeds fail |
| Up-to-date log vote restriction (§5.4.1) | `candidateLogUpToDate` | `rejectsCandidateWithStaleLog`; mutation: check removed → 294/300 seeds fail (leader completeness) |
| Log matching (§5.3) | prev check + suffix truncation | Simulator `checkLogMatching` (every 25 steps and at the end) |
| Leader completeness (§5.4) | vote restriction + commit rule | Simulator invariant (leader of term T holds every entry committed in a term < T) |
| State machine safety (§5.4.3) | `applyCommitted` | Simulator: every applied or committed entry identical across nodes and runs |
| Current-term-only commit (§5.4.2, Fig. 8) | `advanceLeaderCommit` | `priorTermEntryIsNotCommittedByCountingReplicas`; scripted `figure8PriorTermEntryOnMajorityIsNotCommitted`. Mutation: term check removed → this test fails, and with its explicit assertion disabled the invariant checker alone reports "leader completeness: leader n5 term 4 lacks committed 2". Random seeds did **not** catch this mutation, which is why the scripted case exists. |
| Empty/reordered AppendEntries never truncate a matching suffix | `handleAppendEntries` | `emptyHeartbeatAndReorderedOldAppendNeverTruncateMatchingSuffix` |
| Follower commit bounded by the confirmed prefix | `handleAppendEntries` | `commitIsLimitedToLastEntryConfirmedByThisRequest` |
| Stale terms/responses ignored; higher term → step down (§5.1) | `handle`, `stepDown` | `staleLeaderMessages…`, `splitVote…`, `higherTermResponse…`, `staleSuccessNeverRegresses…` |
| Monotonic term (durable) and commitIndex (per runtime) | storage guard + logic | Simulator invariants |
| Apply exactly once, in order | `applyCommitted` | `appliesExactlyOnceInOrder`; simulator contiguity check |
| Liveness after healing (majority up, faults stopped) | timers | every seeded run must commit a new entry on all nodes within 3 000 ticks after full heal |

Simulator faults: 10% drop, 5% duplication, delivery delay 1–5 ticks (which reorders messages), random 2-way partitions, crash/restart with intact storage, 3- and 5-node clusters, 1 500 fault steps per seed. Not modelled: disk failure or loss, storage I/O errors, clock-rate differences (all nodes tick together), asymmetric partitions.

Client-level guarantees (v0.3), verified on real processes but not proven:
- A success (`OK` / `Committed`) is sent only after the command's entry is committed by a current-term majority and applied locally.
- Logged GETs (v0.3–v0.6), and ReadIndex GETs since v0.7, give no stale successful reads: no violation was observed in the histories checked. The simulator also checks every confirmed ReadIndex read against the highest index known committed when the read was issued.
- Retries with the same request id apply at most once and return the original result, including after a full-cluster restart.
- With only 1 of 3 nodes up, no write succeeds; the client reports `Unknown`, never "not written".
- Concurrent CAS on one version has exactly one winner.

| Real-process evidence (`ClusterProcessTest`) | Observed |
|---|---|
| Guided exp. 1: SIGKILL leader; new leader; acknowledged write still read; second write commits; old leader rejoins as follower and catches up | pass |
| Guided exp. 2: one follower down still commits; two down → `Unknown` (not success); restore one → the same request id commits once and a repeat returns the identical result | pass |
| Guided exp. 5: 8 concurrent CAS on one version → exactly 1 `Written`, 7 `CasMismatch` naming the winner's version; winner's retry gives the identical result | pass |
| Guided exp. 6: SIGKILL all three, restart on the same disks → dedup result and value preserved; reusing the id with a new payload → `RequestConflict` | pass |
| History with leader SIGKILL during 5 concurrent workers | 120 ops, 120 committed, linearizable |
| History with majority loss (two nodes down for ~3 s), 1.2 s client deadlines | 123 ops, 111 committed, 12 unknown, linearizable |

| Guided exp. 4 (v0.4): follower SIGKILLed; 119 more writes with `--snapshot-every 20`; live nodes compact (snapshotIndex ≥ 100); follower restarts, logs `restored snapshot`, reaches the leader's commitIndex with a compacted log; a retry of the first (pre-snapshot) request returns its original result, also after a full restart from snapshots | pass |

Experiment 3 (isolated old leader with client access) is not run on real processes yet. It needs a network fault switch (v0.5). The isolated-leader case is covered in the simulator. The fault model and non-claims from the baseline still apply. There is no formal proof, no universal exactly-once, and no tolerance of disk loss or failure of multiple AZs.

## 6. APIs, observability and deployment

- Current API: Java `StandaloneDb.submit(Command) → Result` and the CLI. See [API.md](API.md).
- gRPC client API v1 (`kv.proto`) and private peer API (`raft.proto`, including InstallSnapshot since v0.4) are implemented. See [API.md](API.md).
- Node configuration comes from flags or `QUORUMDB_*` environment variables (see `.env.example`). Membership is static.
- Security: peer and client traffic is plaintext with no authentication. Peers are reachable only on the Compose network and clients only on localhost. TLS/mTLS and auth are not implemented.
- Observability (v0.5): `Observe.Telemetry`/`Observe.Log` per node (status, storage and fsync counters, leader progress, event ring, value-redacted log slice). The gateway merges them and adds gateway-observed command metrics. No Prometheus/OTel export (ADR 0014).
- REST gateway v1 and web console (v0.5) on `127.0.0.1:8080`, served by one gateway container. Admin and fault operations need `QUORUMDB_ADMIN_TOKEN` (shared secret, plaintext on the Compose network). See [API.md](API.md).
- Hardening (v0.6): non-root, read-only root, `cap_drop: ALL`, `no-new-privileges`, `pids_limit`, memory/CPU limits, digest-pinned base images. Enforced limits and threat model: [SECURITY.md](SECURITY.md). Deployment guide (cloud steps not executed): [DEPLOYMENT.md](DEPLOYMENT.md).
- Nothing is deployed and there is no public URL.

## 7. Decisions

| ADR | Decision | Status |
|---|---|---|
| [0001](adr/0001-build-toolchain-and-modules.md) | Gradle 9.9.3, `--release 21`, modules only when they hold code | Accepted |
| [0002](adr/0002-append-log-plus-snapshot-engine.md) | Append log + in-memory map (+ v0.4 snapshots), not LSM-first | Accepted |
| [0003](adr/0003-log-frame-format-and-recovery.md) | Frame format, header CRC, fail-closed recovery rule | Accepted |
| [0004](adr/0004-versions-dedup-and-limits.md) | Version = log index; dedup by (clientId, seq) + SHA-256; deterministic limits | Accepted |
| [0005](adr/0005-concurrency-ownership.md) | Serialized single owner (writer lock now, event loop in v0.2) | Accepted (standalone) |
| [0006](adr/0006-logged-reads.md) | Logged GET in v1 | Superseded as default by 0016; still `--read-mode log` and the not-ready fallback |
| [0007](adr/0007-deterministic-tick-driven-raft-core.md) | Deterministic tick-driven RaftNode behind storage/transport interfaces | Accepted |
| [0008](adr/0008-hard-state-and-restart-strategy.md) | Atomic term+vote file; restart with commitIndex=0, no durable watermark | Accepted; restart part amended by 0013 |
| [0009](adr/0009-replication-flow-control.md) | Per-follower seq for flow control; batch limits; hint backtracking; no PreVote | Accepted |
| [0010](adr/0010-grpc-contracts-and-peer-delivery.md) | gRPC/Protobuf contracts, one-way peer Deliver, pinned versions | Accepted |
| [0011](adr/0011-node-event-loop-and-reply-semantics.md) | Single loop thread; waiters reply after commit+apply; UNKNOWN on leadership loss; fail-closed exit; peer re-resolution | Accepted |
| [0012](adr/0012-client-retries-and-linearizability-checking.md) | Client retry/outcome rules; per-key WGL checker | Accepted |
| [0013](adr/0013-snapshots-compaction-and-install-snapshot.md) | Single-file atomic snapshot then log rewrite; restore on start; chunked InstallSnapshot with CRC32C; deviation from generations+manifest | Accepted |
| [0015](adr/0015-leader-group-commit.md) | Leader group commit: natural batching per loop iteration, one fsync per batch, `--max-batch` knob | Accepted |
| [0016](adr/0016-readindex-reads.md) | ReadIndex GET: quorum heartbeat confirmation after own-term commit, apply barrier, no leases; logged fallback | Accepted |
| [0014](adr/0014-gateway-telemetry-and-constrained-fault-lab.md) | Observe/NodeAdmin gRPC; supervisor PID 1 for kill/start (no Docker socket); gateway REST + lab with lease and heal; console served by the gateway | Accepted |

## 8. Verification and benchmarks

Environment: macOS 27.2 arm64, APFS, Temurin JDK 25.0.5.1 running Gradle 9.9.3, compiled with `--release 21`.

| Test class | Tests | What it shows |
|---|---|---|
| `KvStateMachineTest` | 13 | GET/PUT/DELETE/CAS semantics, ABA-free versions, dedup, conflicts, limits, defensive copies, validation, deterministic replay |
| `CommandCodecTest` | 4 | Canonical round trip, every truncation rejected, bad version/type/trailing/oversized rejected |
| `DurableLogTest` | 9 | Round trip, batch, every torn-tail cut point, zero tail, every single-byte flip is fatal, garbage tail, append validation, durable suffix truncation |
| `DirectoryLockTest` | 3 | Same-JVM and **cross-process** lock exclusion, atomic publish over a stale temp file |
| `StandaloneDbTest` | 7 | Restart with dedup, concurrent CAS, double open, torn tail, corruption refusal, identity checks, CLI |
| `ProcessCrashTest` | 3 (repeated) | Child JVM SIGKILLed after 150 fsync-acknowledged writes; all present after reopen |
| `HardStateFileTest` | 3 | Round trip; every byte flip and truncation is fatal; log read-back |
| `RaftNodeTest` | 24 | Elections, votes, split vote, stale terms, step-down, prefix checks, conflict repair, heartbeat safety, commit bounds, Figure 8 commit trap, stale/duplicate responses, backtracking, single node |
| `DurableRaftStorageTest` | 4 | Hard state and log persisted; wrong node, standalone dir, missing HARDSTATE or rolled-back term refused; 3-node on-disk cluster full restart |
| `SimulationTest` | 306 | 300 seeded fault runs (seeds 1–300) + 6 scripted scenarios (leader crash, majority loss, isolated old leader, full restart, Figure 8, basic) |

| `KvProtoTest` | 3 | Command/result wire round trips; invalid requests (missing op, bad CAS expectation, uint64 overflow, empty key) rejected |
| `LinearizabilityCheckerTest` | 11 | Known-linearizable histories accepted; stale read, backwards read, lost write, double CAS winner, phantom value, decreasing versions rejected; unknown ops handled |
| `ClusterProcessTest` | 8 | Three real node JVMs over gRPC: guided experiments 1, 2, 4, 5, 6; two linearizability-checked histories; invalid request rejected before logging |
| `LogCompactionTest` (v0.4) | 4 | Compaction keeps the suffix and survives reopen (base from first frame); compaction past the end; SNAPSHOT round trip, byte flips and truncation fatal; leftover temp file ignored |
| `KvSnapshotTest` (v0.4) | 4 | Restored machine behaves identically for the rest of 20 seeded histories, including retries; dedup result survives; deterministic bytes; malformed images rejected with state untouched |
| `SnapshotStorageTest` (v0.4) | 6 | Save and reopen; crash before snapshot rename; crash between snapshot publish and log compaction (completed on open, idempotent); conflicting log discarded; lost or corrupt SNAPSHOT fatal; SNAPSHOT without HARDSTATE refused |
| `InstallSnapshotTest` (v0.4) | 5 | Chunks accepted only in order, gaps answered with the expected offset; checksum mismatch installs nothing; stale term rejected; AppendEntries below the snapshot accepted; leader streams chunks one at a time, then resumes AppendEntries |
| `SimulationTest` snapshot runs (v0.4) | 203 | 200 seeds with snapshots every 2–7 entries and 48-byte chunks under the same faults (396 completed installs in seeds 1–200), plus scripted lagged-follower catch-up, crash mid-transfer and full restart from snapshots |

Compose smoke (`scripts/compose-smoke.sh`, 3 consecutive runs, all `SMOKE OK`): put, then get; SIGKILL the leader container; the new leader serves the same version; a same-id retry returns the original version; restart the killed node, then restart all with volumes kept; value present; all three nodes converge on one leader, term and commitIndex.

Extra evidence (not in the default suite): `./gradlew :raft-core:test --tests '*randomFaults*' -Dquorumdb.sim.first=1000 -Dquorumdb.sim.seeds=5000` → 5 000 tests, 0 failures, 11.1 s (v0.2). v0.4: `./gradlew :raft-core:test --tests '*randomFaultsWithSnapshots*' -Dquorumdb.sim.first=1000 -Dquorumdb.sim.snapshotSeeds=5000` → 5 000 tests, 0 failures, 7.7 s, 9 869 completed InstallSnapshot transfers.

v0.4 mutation checks (each applied temporarily, then reverted; 200 snapshot seeds + 3 scripted tests):
- follower accepts chunks at any offset (before the checksum existed) → 9 seeds fail (misassembled images fail to decode);
- leader treats every InstallSnapshot response as installed → 201 failures, all liveness ("no progress after healing"). This is expected, because entries at or below the leader's snapshot are already committed, so it is not a safety bug;
- storage keeps the log suffix even when the term at the snapshot index conflicts → **not detected**. The case needs a divergent uncommitted entry exactly at the snapshot index, and AppendEntries' consistency check would repair the suffix before it is applied anyway. The check stays as required by the paper.

| `SupervisorAndTelemetryTest` (v0.5) | 3 | Real SIGKILL through the supervisor and token enforcement (401/403); a crashed child restarted; a forgotten stop healed after max-down; telemetry, log slice and the isolation switch with its TTL |
| `GatewayLabTest` (v0.5) | 10 | 3 supervisor JVMs + gateway: HTTP outcome mapping, observation endpoints, token and exclusive lease, 429 rate limit, all six guided experiments PASSED |
| `MetricsTest` (v0.5) | 2 | Empty window answers with null percentiles; nearest-rank percentiles |

| `NodeConfigTest` (v0.6) | 3 | Defaults (single node allowed), `--max-batch` bounds, token from environment only and never printed |
| `BenchTest` (v0.6) | 3 | Percentiles, `ps` CPU-time parsing, a real 3-node failover trial with every acknowledged write read back |
| `RaftNodeTest` batch tests (v0.6) | +2 | Batch gets consecutive indices, one replication message, commit on majority; follower rejects every command |
| Playwright `console.spec.ts` (v0.6, not in Gradle) | 4 | Real browser against the running stack: cluster view, PUT + same-id retry, replication and storage pages, an experiment run |

v0.6 benchmarks: [BENCHMARKS.md](BENCHMARKS.md). Group commit took 3-node writes at 16 clients from 300 to 686 ops/s and at 64 clients from 335 to 2 697 ops/s. Failover median: 947 ms from leader SIGKILL to the next committed write. 0 missing or wrong acknowledged writes: 326 812 read back (a random sample of up to 20 000 per trial) out of 646 350 acknowledged across the run.

v0.5 lab evidence: `scripts/lab-smoke.sh` against Docker Compose runs all six experiments through the public REST API. Each step's observed text comes from the cluster (section 10, v0.5 entry, has the full output).

Benchmarks: see [BENCHMARKS.md](BENCHMARKS.md) (first run 2026-12-20, v0.6).

## 9. Risks, limitations and next steps

- v0.1 limitations:
  - one fsync per command and no group commit;
  - the whole log is replayed on open and grows without bound until v0.4;
  - data must fit in RAM;
  - the dedup table never shrinks (capacity-rejected after 100 000 ids);
  - a torn multi-sector record after power loss is treated as fatal, a deliberate fail-closed trade-off (ADR 0003);
  - only process crashes are tested.
- CI is not proven until the workflow runs on GitHub. Local runs used JDK 25, not 21.
- v0.2 risks: persisted term/vote atomicity, old-term commit trap (Figure 8), stale RPC responses and timers, conflict truncation of committed entries, determinism of the simulator.
- v0.2 limitations:
  - Raft is exercised only in process (simulator, in-JVM pump), never over a network;
  - there is no event-loop thread yet;
  - KV commands do not yet run through Raft;
  - no PreVote/CheckQuorum, so a rejoining node can disrupt the leader;
  - restart re-applies the whole log (no snapshots);
  - the simulator does not model storage I/O errors or clock-rate skew;
  - an fsync per vote and per append is unmeasured.
- v0.3 limitations:
  - no snapshots, so restart replays the whole log and the log grows without bound;
  - no PreVote/CheckQuorum (a rejoining node with an inflated term forces an election);
  - plaintext and unauthenticated gRPC;
  - no health or readiness checks in Compose;
  - no gateway, metrics or UI;
  - no network fault switch, so guided experiment 3 hasn't run on real processes;
  - fsync on the loop thread, unmeasured;
  - base images not digest-pinned;
  - the linearizability evidence comes from two short histories (≤ 62 ops per key), with no end-to-end mutation test;
  - Compose verified only on macOS Docker Desktop (arm64); Linux and CI unverified.
- v0.4 limitations:
  - snapshotting runs synchronously on the event loop (serialization, two fsyncs, two renames), so a large state stalls heartbeats and client handling. The stall is logged but not measured against the election timeout;
  - the whole snapshot is one in-memory byte array (≤ 1 GiB), held by the leader in addition to the KV map;
  - compaction rewrites the retained log suffix, with one generation and no manifest or segments (ADR 0013 deviation);
  - partial InstallSnapshot chunks are memory-only, so a restart or a new leader term restarts the transfer from 0;
  - the standalone mode (v0.1) still has no snapshots and replays its whole log;
  - a follower that receives an undecodable snapshot (correct CRC, wrong content) exits fail-closed and keeps its previous disk state;
  - mixed v0.3/v0.4 clusters are unsupported, and v0.3 code refuses an v0.4 directory that has a SNAPSHOT;
  - no metrics for snapshot size, duration or log bytes beyond log lines (v0.5);
  - the dedup table still never shrinks, so snapshots grow with every distinct request id.
- v0.5 limitations:
  - the isolation switch is an application-level partition (both directions, all peers). No packet loss, latency, asymmetric or partial partitions;
  - one shared admin token (nodes, supervisors, gateway), no rotation or per-user identity, plaintext on the Compose network and localhost;
  - the gateway is a single process; if it dies the cluster keeps serving clients, but console and lab stop. Lab runs and metrics live in its memory only;
  - console data is polled (500 ms telemetry, 1–2 s UI), so it can be up to ~2.5 s old. Events are listed in the order the gateway received them;
  - gateway metrics cover only REST commands, not lab or CLI traffic, and are not benchmarks;
  - no automated UI tests; the console was checked by build/typecheck and headless screenshots only;
  - not hardened for public exposure (no per-visitor quotas, TLS or sandbox reset); bound to 127.0.0.1;
  - `GatewayLabTest` once took 78 s instead of ~21 s (still green); the cause was not investigated. Update 2026-12-21: a similar stall was traced to the whole machine being suspended (every process, including the test JVM, overshot its timeouts by the same ~110 s), not to the nodes;
  - the default `QUORUMDB_SNAPSHOT_EVERY` in Compose is now 200 (was 10 000) so experiment 4 works out of the box. This costs a snapshot every 200 writes on the loop thread.
- v0.6 limitations:
  - benchmarks come from one laptop with local JVMs: no Docker/Linux numbers, no separate machines, short 10 s windows, noticeable variance between trials;
  - the dedup table is a hard lifetime cap: 100 000 request ids (reads included) per cluster, which a 1-node benchmark exhausted in about 15 s. Without client sessions or safe expiry, a long-lived cluster eventually rejects all new requests (`DEDUP_LIMIT`);
  - fsync still runs synchronously on the event loop (about 4 ms here). Group commit amortizes it but does not overlap it with other work;
  - logged GETs cost a log append and fsync like writes (792 vs 686 ops/s at 16 clients);
  - CI, including the new Linux Compose + e2e job, has never run;
  - the cloud deployment guide is unexecuted; public exposure would still need per-visitor quotas, an isolated sandbox with reset, and TLS (not implemented);
  - the demo video was recorded locally and is not in the repository;
  - Playwright 1.66.1 expects Chromium revision 1260; the local run used the cached 1255 build via `PW_CHROMIUM`.
- v0.7 limitations:
  - ReadIndex reads are served by the leader only; followers forward nothing and answer NOT_LEADER (no follower reads);
  - each batch of reads costs a heartbeat round, so read latency is about one network round trip plus a loop iteration. There are no lease reads, by design;
  - a GET retried with the same request id may return a newer value than the earlier attempt (still linearizable), and a request id reused for a different GET is no longer reported as RequestConflict;
  - the mutation "count replies to messages sent before the read" is caught only by a scripted unit test, not by the random simulator: the simulator drops partition-crossing messages at delivery instead of delaying them past a heal;
  - writes still use one dedup slot each (lifetime cap 100 000);
  - mixed read/write throughput regressed (641 → 512 ops/s at 16 clients): reads force an extra replication round under one-in-flight flow control instead of sharing the write batch. Not fixed (BENCHMARKS.md).
- Next: async/pipelined log writes, client sessions for dedup expiry, follower reads, or the LSM backend (each needs its own ADR first).
- Superseded plan text, kept for history — Next (optional v0.7, separate ADR first): ReadIndex reads, async/pipelined log writes, client sessions for dedup expiry, or the LSM backend. Before that: push and get CI green (needs the user's approval).
- Superseded plan text, kept for history — Next: v0.6. Benchmarks with raw evidence (throughput/latency vs. fsync cost, election time distribution), longer randomized linearizability runs over the real cluster, CI proven on GitHub, deployment hardening (and public hosting only with explicit approval).

## 10. Append-only architecture history

### 2026-12-18 — Specification baseline
- Stage: project setup planned.
- Change: proposed architecture and development/documentation requirements established.
- Reason: scope standalone portfolio project around verified persistence, Raft, real failures and reproducible demonstrations.
- Affected files: master specification, CLAUDE.md, this document.
- Impact: no implementation, schema or deployment changed.
- Verification: documentation baseline only; no tests or benchmarks run.
- Remaining risks: all proposed mechanisms require implementation and verification.

### 2026-12-18 — Project setup: repository, build and living docs
- Stage: project setup (no commit yet; the repository was initialised locally with `git init` and nothing has been pushed).
- Problem and reason: greenfield repository with only spec docs. It needed a reproducible build, module boundaries, CI and ADRs before any engine code.
- Affected files: `settings.gradle.kts`, `build.gradle.kts`, `*/build.gradle.kts`, `gradlew*`, `gradle/wrapper/*`, `.gitignore`, `.github/workflows/ci.yml`, `docs/adr/0001…0006`, `README.md`, `CHANGELOG.md`, `docs/API.md`, `docs/RUNBOOK.md`, `docs/BENCHMARKS.md`.
- Previous → new: no build → Gradle 9.9.3 wrapper with three modules (`kv`, `storage`, `standalone`) targeting Java 21.
- Impact: no protocol or deployment exists yet.
- Alternatives: ADR 0001 (no empty placeholder modules; `--release 21` instead of an auto-provisioned toolchain, because JDK 21 is not installed).
- Verification: `./gradlew build` succeeds locally. CI has not run.
- Remaining risks: tests have not run on a real JDK 21 runtime until CI runs.

### 2026-12-18 — v0.1: deterministic state machine, durable log, recovery, standalone CLI
- Version: v0.1.
- Problem and reason: needed a correct single-node durable KV with the same command/state-machine abstraction that Raft will replicate.
- Affected files:
  - `kv/…/Command.java`, `Result.java`, `CommandCodec.java`, `KvStateMachine.java`;
  - `storage/…/DurableLog.java`, `LogEntry.java`, `CorruptLogException.java`, `DirectoryLock.java`, `AtomicFiles.java`;
  - `standalone/…/StandaloneDb.java`, `Cli.java`;
  - tests in each module's `src/test`.
- Previous → new: nothing → standalone durable KV. Commit is the durable append; GET is logged; versions are log indices; replicated dedup table; fail-closed recovery.
- Storage format: log frame v1 and command format v1 (ADR 0003, section 4). `IDENTITY` format=1 mode=standalone. No migration needed (first format).
- Design change made during implementation: the first frame draft had one trailing CRC over header and payload. Analysis showed a corrupted length field pointing past EOF would be misread as a torn tail, silently truncating committed records. A separate header CRC was added. The exhaustive single-byte-flip test now covers this.
- Alternatives: ADR 0002 (LSM-first rejected for v1), ADR 0004 (dedup semantics), ADR 0005 (ReentrantLock writer), ADR 0006 (logged reads).
- Verification commands and observed results:
  - `JAVA_HOME=<temurin-25> ./gradlew test`: BUILD SUCCESSFUL, 39 tests, 0 failures, 0 skipped. Per class: KvStateMachineTest 13, CommandCodecTest 4, DurableLogTest 9, DirectoryLockTest 3, StandaloneDbTest 7, ProcessCrashTest 3.
  - The first full run failed one assertion in `StandaloneDbTest` (expected lastIndex 6, actual 7). The test's arithmetic was wrong, not the code. It was corrected to 7.
  - `./gradlew :standalone:installDist` followed by a manual CLI session: put → `WRITTEN version=1`; the same request id retried → `WRITTEN version=1`; the same id with a different value → `REQUEST_CONFLICT`; `cas absent` → `WRITTEN version=4`, then `CAS_MISMATCH current=4`; stats `lastIndex=6, keys=2, dedupEntries=4, logBytes=564`; unknown command → exit 2.
- Remaining limitations: see section 9. No power-cut test, no group commit, no compaction, CI unverified.

### 2026-12-19 — v0.2: Raft core, durable hard state, deterministic simulator
- Version: v0.2. Not committed. The repository has no commits yet, by the user's choice.
- Problem and reason: implement Raft (elections, replication, conflict repair, majority commit with the current-term rule) as a deterministic core that can be tested exhaustively before networking.
- Affected files:
  - new: `raft-core/**` (main: `RaftNode`, `Message`, `RaftConfig`, `RaftStorage`, `MemoryRaftStorage`, `DurableRaftStorage`, `Transport`, `Applier`, `ProposeResult`, `RaftStatus`; tests: `RaftNodeTest`, `Simulation`, `SimulationTest`, `DurableRaftStorageTest`);
  - storage: `DurableLog` (`read`, `termAt`), new `HardStateFile`, `HardStateFileTest`;
  - `settings.gradle.kts`, root `build.gradle.kts` (forwards `-Dquorumdb.*` properties to test JVMs);
  - ADRs 0007–0009.
- Previous → new: single-node commit-on-append only → additionally a Raft core that can elect, replicate, repair and commit, with hard state persisted. Standalone mode is unchanged.
- Storage format: new `HARDSTATE` v1 and Raft `IDENTITY` (mode=raft, node id). Log frame v1 is reused unchanged. Standalone and Raft directories refuse each other. No migration.
- Design decisions made during implementation:
  - Late success responses are absorbed for progress, but only the latest `seq` drives sends. Without this, duplicated responses multiply sends and the growth compounds.
  - Initial nextIndex is taken before the no-op append, as in the paper. Two unit-test expectations were wrong about this and were corrected; the code was not changed.
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 376 tests, 0 failures. New: HardStateFileTest 3, RaftNodeTest 24, SimulationTest 306, DurableRaftStorageTest 4.
  - First simulator run: seed 1 and others failed "no progress after healing", and `isolatedOldLeader…` failed. Node dumps showed converged, healthy clusters. Two **harness** bugs were the cause: the liveness helper waited forever on a proposal that a stale leader accepted and that was later truncated, and the scripted test required the isolated node to apply. Both were fixed in the harness; RaftNode was not changed.
  - Mutation checks (bugs injected temporarily, file restored and verified with `diff`):
    - vote not persisted → 241 of 300 seeds fail ("n1 voted for both n2 and n3 in term 1");
    - up-to-date check removed → 294 of 300 seeds fail ("leader completeness…");
    - current-term commit check removed → 0 random seeds fail, which prompted the scripted Figure 8 test. That test fails under the mutation, and the invariant checker alone also detects it.
  - Extra sweep of seeds 1000–5999: 5 000 tests, 0 failures, 11.1 s.
- Remaining limitations: see section 9 (no network, no event loop, no PreVote, no KV over Raft yet, CI not run, tests on JDK 25 only).

### 2026-12-19 — v0.3: real gRPC nodes, KV over Raft, client retries, Compose, history checking
- Version: v0.3. Not committed; the repository still has no commits.
- Problem and reason: run Raft as independent processes over a real network and serve linearizable KV commands with honest ambiguity handling.
- Affected files:
  - new modules `contracts/**` (protos, `KvProto`), `node/**` (`NodeServer`, `PeerCodec`, `NodeConfig`, `Main`; tests `LocalCluster`, `ClusterProcessTest`) and `client/**` (`QuorumClient`, `Outcome`, `Cli`, `check/History`, `check/LinearizabilityChecker`; checker tests);
  - `gradle/libs.versions.toml`, `settings.gradle.kts`;
  - `kv/Result.java` (shared `format`), `standalone/Cli.java` (uses it; pure refactor, no behaviour change);
  - `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `.env.example`, `scripts/compose-smoke.sh`;
  - ADRs 0010–0012.
- Previous → new: Raft only in-process → three JVMs exchanging Raft messages over gRPC, applying committed KV commands. Clients get replies only after commit and apply, with explicit NOT_LEADER, UNKNOWN_OUTCOME, OVERLOADED, INVALID_ARGUMENT and UNAVAILABLE.
- Protocol, API and deployment: new wire contracts v1 (ADR 0010). On-disk formats unchanged from v0.2. New Compose deployment, local only.
- Bugs found and fixed while building this version:
  1. **Liveness bug (Compose smoke):** after peers restarted with swapped IPs, a node that kept running stayed partitioned for 40+ s, because healthy gRPC connections to the wrong peer are never re-resolved. Its term climbed 37 → 82 while the others stayed at 7, and all misaddressed messages were rejected safely. Fix: re-resolve and reconnect on peer RPC errors (rate-limited) and a 5 s JVM DNS TTL. Afterwards the logs show the misrouting (`message addressed to n3`) heal, and the smoke test converged 3 of 3 times. No automated in-JVM regression test exists for this (it needs changing IPs); the smoke test's convergence check covers it.
  2. Test and harness errors, not product bugs:
     - a `status` helper name clashed with the gRPC `status` method (compile error);
     - a history test captured the completion time before calling `submit` (argument evaluation order);
     - the smoke script reused a fixed request id across runs (correctly answered `REQUEST_CONFLICT`);
     - `wc -l` padding on macOS broke the convergence check.
  3. Noise: netty could not load its native transport from a no-exec `/tmp`; the tmpfs is now mounted `exec`.
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 397 tests, 0 failures. New: KvProtoTest 3, LinearizabilityCheckerTest 11, ClusterProcessTest 7.
  - `./gradlew :node:test --rerun-tasks`, repeated 3 times: all pass (about 17 s each).
  - Majority-loss history test, 3 separate runs: 123 ops each; committed/unknown = 111/12, 115/8, 111/12; all linearizable.
  - `docker compose build` (about 82 s cold), `docker compose up -d`, `scripts/compose-smoke.sh` ×3 → `SMOKE OK` ×3. Afterwards `docker compose down`; volumes kept.
- Remaining limitations: see section 9.

### 2026-12-20 — v0.4: snapshots, log compaction, InstallSnapshot, restart from snapshot
- Version: v0.4. Not committed; the repository still has no commits.
- Problem and reason: the Raft log grew without bound, every restart replayed all of it, and there was no way to bring a follower up to date once entries are compacted.
- Affected files:
  - `storage`: new `SnapshotFile`; `DurableLog` gains a base index, `open(path, baseIfEmpty, replay)` and `compactTo`;
  - `kv`: `KvStateMachine.snapshot/restore`; `CommandCodec.string/value` made package-private for reuse (no behaviour change);
  - `raft-core`: `RaftStorage` (+snapshot methods), `MemoryRaftStorage`, `DurableRaftStorage` (SNAPSHOT file, recovery completion), `Message` (+InstallSnapshot, +InstallSnapshotResponse), `Applier.restore`, `RaftStatus.snapshotIndex`, `RaftNode` (restore on start, `takeSnapshot`, AppendEntries below the snapshot, both sides of InstallSnapshot);
  - `contracts`: `raft.proto` (+2 messages), `kv.proto` (+`NodeStatus.snapshot_index`);
  - `node`: `NodeServer` (applier restore, `maybeSnapshot`), `NodeConfig` (`--snapshot-every`), `PeerCodec`;
  - `client/Cli` (shows snapshotIndex);
  - `docker-compose.yml`, `.env.example` (`QUORUMDB_SNAPSHOT_EVERY`);
  - tests: `LogCompactionTest`, `KvSnapshotTest`, `SnapshotStorageTest`, `InstallSnapshotTest`, simulator snapshot model and invariants, `SimulationTest` snapshot runs, `ClusterProcessTest` experiment 4, `LocalCluster` extra args;
  - ADR 0013.
- Previous → new:
  - restart replayed nothing and waited for a leader to re-commit the whole log → restart restores the snapshot (commitIndex = lastApplied = snapshotIndex) and waits only for the tail;
  - the log only grew → the log holds only entries after the latest snapshot;
  - a follower behind a compacted prefix could not catch up → chunked InstallSnapshot with CRC32C verification.
- Storage, API and compatibility: new on-disk file `SNAPSHOT`; `raft.log` may start after index 1. v0.3 directories open unchanged (verified: the Compose smoke test ran on volumes written by v0.3). New peer messages and a status field (ADR 0013). Mixed-version clusters are unsupported.
- Alternatives: generation files plus manifest plus segments (spec text), unbounded single-message transfer, background copy-on-write snapshots. See ADR 0013.
- Bugs found while building this version: none in the product. Test-side errors:
  - a test generator produced CAS version 0, which `Command` correctly rejects;
  - a scripted test assumed exactly one transfer, but the leader legitimately took a newer snapshot meanwhile, which needed a second;
  - the simulator's first transfer counter counted delivered final chunks rather than installs. A stale final chunk reached a restarted follower, which correctly rejected it;
  - while reviewing against the spec I found that the transfer had no end-to-end checksum. It was added (CRC32C on every chunk, verified before restore) with a test.
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 620 tests, 0 failures. New since v0.3: 223 tests (LogCompaction 4, KvSnapshot 4, SnapshotStorage 6, InstallSnapshot 5, Simulation +203, ClusterProcess +1).
  - `./gradlew :node:test --rerun-tasks`: 8/8 on 3 runs; the experiment 4 test takes about 4.5 s.
  - Snapshot seed sweep 1000–5999: 5 000/5 000 pass, 9 869 installs.
  - Three mutation checks; results in section 8.
  - Compose, run 1 (image before the checksum was added): `docker compose up -d --build` then `scripts/compose-smoke.sh` → `SMOKE OK` on volumes holding v0.3 data (snapshotIndex=0 at the default interval of 10 000).
  - Compose, run 2 (final image, `QUORUMDB_SNAPSHOT_EVERY=20`): smoke → `SMOKE OK`, all three at snapshotIndex=69. Then experiment 4 by hand:
    1. SIGKILL follower n3;
    2. 60 puts through n1 (leader and n2 reach snapshotIndex=129);
    3. start n3. Its log shows `restored snapshot Snapshot[lastIndex=69…]` (its own, on start), then `restored snapshot Snapshot[lastIndex=129, lastTerm=245, bytes=7564]` (installed from the leader);
    4. all three report commitIndex=lastApplied=138;
    5. retrying request 1 returned its original `WRITTEN version=78`.

    The term went 245 → 248 when n3 rejoined (no PreVote) while n1 stayed leader. Afterwards `docker compose down`; volumes kept, and they now contain v0.4 SNAPSHOT files.
- Remaining limitations: see section 9 (v0.4 limitations).

### 2026-12-20 — v0.5: gateway, real telemetry, constrained fault lab, web console
- Version: v0.5. Not committed; the repository still has no commits.
- Problem and reason: the cluster was observable only through `Status` and logs. Failure experiments needed host-level `docker` commands, and experiment 3 (isolated leader) could not run on real processes at all. The spec requires a working console with real data and constrained, authenticated experiment controls.
- Affected files:
  - `contracts`: new `observe.proto`, `admin.proto`;
  - `storage/DurableLog` (+`Stats`, timed `force`);
  - `raft-core`: `DurableRaftStorage` (+`Stats`, counters), `RaftNode` (+`Progress`, `progress()`);
  - `node`: `NodeServer` (Observe and NodeAdmin services, isolation switch, events, token interceptor), `NodeEvents` (new), `NodeConfig` (`--admin-port`, token from env), `Supervisor` (new);
  - new module `gateway` (`Main`, `Gateway`, `GatewayConfig`, `Telemetry`, `Metrics`, `RateLimiter`, `Lab`);
  - new `web/` (React console);
  - `Dockerfile` (web stage; `node` and `gateway` targets; supervisor entrypoint), `docker-compose.yml` (gateway service, health checks, token, snapshot default 200), `.dockerignore`, `.gitignore` (`.env`, web artifacts), `.env.example`, `scripts/lab-smoke.sh`, CI `web` job, `gradle/libs.versions.toml` (Gson pinned), `settings.gradle.kts`;
  - tests: `SupervisorAndTelemetryTest`, `GatewayLabTest`, `MetricsTest`, `LabCluster`;
  - ADR 0014.
- Previous → new:
  - `Status` only → per-node telemetry (storage, fsync, progress, events, log slice) and a gateway that merges it;
  - failures injected by `docker compose kill` on the host → token-guarded supervisor kill/start and an isolation switch, driven by a lab runner with lease and heal;
  - CLI only → REST v1 and a web console;
  - Compose had no health checks → process health checks for nodes and the gateway.
- Protocol, storage, guarantee and API impact:
  - new client-port service `Observe` (read-only) and admin-port service `NodeAdmin`, which exists only with a token;
  - Raft and storage formats unchanged; v0.4 volumes open as-is (Compose ran on them);
  - no guarantee changed. The gateway maps UNKNOWN to HTTP 504 and never to success.
- Alternatives: Docker socket, iptables/tc, Prometheus/Grafana, WebSocket push. Rejected for the reasons in ADR 0014.
- Migration and rollback: the node image entrypoint is now the supervisor, and node containers need the new image. Without `QUORUMDB_ADMIN_TOKEN` everything except experiments works as before. Rollback = v0.4 image; data compatible.
- Bugs found and fixed while building this version (all in new v0.5 code):
  - `/api/v1/metrics-summary` failed (NPE from `Map.of` with null percentiles) until the first committed REST command. Fixed, with a regression test;
  - the lab published PASSED **before** its heal ran and its lease was released, so a client could see a finished run and get 409 on the next start (found as a flaky `GatewayLabTest`). The status is now published last;
  - direct telemetry calls from the lab failed fast while the channel was reconnecting after node restarts → `withWaitForReady()` on direct calls;
  - the telemetry channel stayed in gRPC reconnect backoff for seconds after a node came back → `resetConnectBackoff()` on failed polls;
  - nodes were shown in hash order (n2, n1, n3) because `Map.copyOf` dropped the configured order → order-preserving map.
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 635 tests, 0 failures (new: SupervisorAndTelemetry 3, GatewayLab 10, Metrics 2);
  - `./gradlew :gateway:test --rerun-tasks` 8 consecutive runs after the fixes: all 12/12 (≈21 s each, one run 78 s);
  - `web`: `npm run build` → typecheck clean, bundle 240.9 kB JS (75.4 kB gzip), 7.0 kB CSS;
  - Compose: `docker compose build`, then `docker compose up -d` with a random `QUORUMDB_ADMIN_TOKEN` (`openssl rand -hex 16`, not stored). All four containers healthy. `scripts/lab-smoke.sh` → `LAB OK: 6 experiment(s) passed`. Observations from that run (pre-fix image; repeated with the fixed image, again 6/6 PASSED):
    1. leader failover: n2 SIGKILLed, n3 elected in term 250, observed 663 ms after the kill by 500 ms polling (not a precise election time); k1 still read at version 142;
    2. majority loss: with two nodes down, write and read both came back Unknown (deadline); after one node returned, the same-id retry returned version 148 at log index 152, showing the ambiguous write had taken effect at index 148 and was not applied twice;
    3. isolated leader: n3 still reported LEADER in term 252 while n1 led term 253; n3's local entry 156 (term 252) was replaced by a term-253 NOOP after heal; TRUNCATE event present; read returned the majority's value;
    4. snapshot catch-up: 175 writes while n2 was down; n2 installed the leader's snapshot at index 329 (22 154 bytes) and caught up; the pre-snapshot request id returned its original version 160;
    5. concurrent CAS: 1 Written, 7 CasMismatch, all losers saw the winner's version;
    6. full restart: all three SIGKILLed and restarted, leader in term 254 observed after 1 127 ms, value and dedup result preserved, same id with different payload → REQUEST_CONFLICT;
  - token checks in Compose: lab POST without a token → 401; with no token configured → 403 (gateway) and 403 from the supervisor itself; path traversal `/../../etc/passwd` → 404; CSP, nosniff and no-referrer headers present;
  - console: headless Chromium screenshots of Cluster, Commands, Replication, Storage and Experiments pages showed live values matching the API;
  - afterwards `docker compose down`; volumes kept.
- Remaining limitations: see section 9 (v0.5 limitations).

### 2026-12-20 — v0.6: benchmarks, group commit, hardening, release docs
- Version: v0.6. Not committed; the repository still has no commits.
- Problem and reason: the spec requires reproducible load and failure measurements, security and resource limits, release and deployment docs, CI and verified clean startup. The first benchmark showed the leader doing one fsync per command (about 4 ms), which capped 3-node throughput near 250–335 ops/s at any concurrency.
- Affected files:
  - `raft-core`: `RaftNode.proposeBatch`;
  - `node`: `NodeServer` (drain plus `flushProposals`, batch telemetry, fatal path replies UNAVAILABLE to unproposed commands), `NodeConfig` (`--max-batch`);
  - `contracts/observe.proto` (+3 `StorageStats` fields);
  - new `benchmarks` module (`Bench`, `BenchCluster`), `scripts/bench.sh`, `scripts/bench-summary.py`, raw results in `benchmarks/results/2026-12-20-m6/`;
  - `Dockerfile` (digest pins, benchmarks in the build context), `docker-compose.yml` (cap_drop, no-new-privileges, pids_limit, tmpfs size, `QUORUMDB_MAX_BATCH`), `.dockerignore`, `.gitignore`;
  - CI `compose` job (Compose + smoke + lab + Playwright);
  - `web`: Playwright config and `e2e/console.spec.ts` + `e2e/demo.spec.ts`; the Benchmarks page shows labelled historical results;
  - tests: `RaftNodeTest` (+2), `SimulationTest`/`Simulation` (batched proposals), `NodeConfigTest`, `BenchTest`;
  - docs: ADR 0015, `BENCHMARKS.md`, `SECURITY.md`, `DEPLOYMENT.md`, `API.md`, `RUNBOOK.md`, README, CHANGELOG.
- Previous → new:
  - one durable append per client command on the leader → one per loop-iteration batch (no timer);
  - no benchmarks → reproducible matrix with raw JSON and environment record;
  - images pinned by tag → by digest;
  - containers ran with default capabilities → `cap_drop: ALL` and no-new-privileges;
  - no UI tests → 4 browser e2e tests.
- Protocol, storage, guarantee and API impact:
  - no wire or disk format change; new telemetry fields only;
  - guarantees unchanged: entries are durable on the leader before they count toward a majority, and replies come only after commit and apply (ADR 0015 safety argument);
  - new node flag `--max-batch`.
- Alternatives: timer batching, async fsync with completion barriers, pipelined replication before the local fsync. All in ADR 0015.
- Migration and rollback: none; v0.5 volumes open unchanged. `QUORUMDB_MAX_BATCH=1` restores the old per-command fsync behaviour.
- Bugs found: no product bugs. The first benchmark probe recorded 0% CPU because `ProcessHandle.totalCpuDuration` is not reported for child processes on macOS; switched to `ps`. A new RaftNode batch test first assumed no AppendEntries was in flight; flow control correctly held the batch until the no-op was acknowledged, so the test was fixed.
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 643 tests, 0 failures;
  - simulation sweep with batched proposals: `-Dquorumdb.sim.first=1000 -Dquorumdb.sim.seeds=5000 -Dquorumdb.sim.snapshotSeeds=5000` → 10 000 tests, 0 failures, 23 s;
  - `scripts/bench.sh m6`: 17 scenarios × 3 trials, all trials OK, about 50 minutes. One scenario (`write-1n-c64`) hit the dedup capacity and is marked invalid. 0 missing or wrong acknowledged writes in every scenario. Key figures in section 8 and BENCHMARKS.md;
  - clean-checkout run in a separate Compose project (`qdbclean`):
    - `docker compose up -d --build --wait` → 4 healthy;
    - `scripts/compose-smoke.sh` → SMOKE OK;
    - `scripts/lab-smoke.sh` → 6/6 PASSED;
    - `npx playwright test` → 4/4;
    - `DEMO=1` walkthrough recorded (72 s);
    - REST PUT `release:check` → version 252, then `docker compose down` (3 s, graceful) and `up`, then GET → FOUND version 252, same-id retry → original version 252;
    - finally `docker compose down -v` of that throwaway project only. The real `quorumdb_*` volumes were not touched.
- Remaining limitations: see section 9 (v0.6 limitations).

### 2026-12-20 — v0.7: ReadIndex reads
- Version: v0.7. Base commit `7c07da2` (v0.6 + license, pushed); v0.7 changes are committed locally on top of it.
- Problem and reason: a logged GET costs a durable majority append and a dedup slot. v0.6 measured GET-only throughput at 792 ops/s, close to writes (686), and found that reads helped exhaust the 100 000-id dedup cap.
- Affected files:
  - `raft-core`: `RaftNode` (`requestReadBatch`, `drainReadResults`, `ReadStatus`, `ReadResult`, `leaderNoopIndex`; reads acknowledged in the AppendEntries/InstallSnapshot response handlers, completed after apply, failed on step-down);
  - `kv`: `KvStateMachine.read` (side-effect free);
  - `node`: `NodeConfig` (`--read-mode`), `NodeServer` (`flushReads` before `flushProposals`, `serveReads` after the tick, NOT_READY → logged fallback, telemetry);
  - `contracts/observe.proto` (`read_index_reads`, `read_index_fallbacks`);
  - `benchmarks/Bench` (records the new counters), `scripts/bench.sh` (ReadIndex vs logged scenarios, `ONLY=` filter);
  - `docker-compose.yml`, `.env.example` (`QUORUMDB_READ_MODE`);
  - `gateway/Lab` (expectation text only), console wording (Commands, Architecture pages);
  - tests: `RaftNodeTest` (+4), `Simulation`/`SimulationTest` (reads plus the STALE READ check, long-delay variant), `KvStateMachineTest` (+1), `NodeConfigTest`, `ClusterProcessTest` (+1);
  - docs: ADR 0016 (new), ADR 0006 status, `API.md`, `BENCHMARKS.md`, `RUNBOOK.md`, `SECURITY.md`, README, CHANGELOG.
- Previous → new:
  - GET appended, committed and applied as a log command → GET confirmed by one heartbeat majority after the leader's own-term no-op commits, then served from the state machine once `lastApplied ≥ readIndex`;
  - GETs used a dedup slot → they do not.
- Protocol, storage, guarantee and API impact:
  - no wire or disk format change (it reuses AppendEntries and seq echoes); two telemetry fields added;
  - linearizable reads are kept (safety argument in ADR 0016);
  - GET `log_index` now means the applied index served; a failed or expired read is NOT_LEADER / UNAVAILABLE with no effect;
  - new flag `--read-mode`.
- Alternatives: lease reads (rejected: clock assumption), follower reads (deferred), keeping logged GETs (still available).
- Migration and rollback: none on disk. `QUORUMDB_READ_MODE=log` restores v0.6 behaviour.
- Bugs found: none in product code. A new `ClusterProcessTest` first failed because its second cluster's log directory did not exist (test setup only).
- Verification commands and observed results:
  - `./gradlew build --rerun-tasks`: BUILD SUCCESSFUL, 749 tests, 0 failures (643 + RaftNodeTest 4, SimulationTest 100 long-delay seeds, KvStateMachineTest 1, ClusterProcessTest 1);
  - raft-core 554/554 with reads in every random run: 13 020 reads confirmed, 3 594 failed on step-down, 0 stale. Long-delay variant (`maxDelay` 40) 100/100;
  - mutation checks (each reverted, original restored and byte-compared): skipping the majority confirmation → 164 STALE READ seeds; skipping the own-term no-op check → 270 STALE READ seeds; counting replies to messages sent before the read → caught only by `RaftNodeTest`;
  - sweep `-Dquorumdb.sim.first=1000 -Dquorumdb.sim.seeds=5000 -Dquorumdb.sim.snapshotSeeds=5000 -Dquorumdb.sim.longDelaySeeds=1000` → 11 009 tests, 0 failures, about 25 s; 259 551 reads confirmed, 71 231 failed on step-down, 0 stale;
  - node 15/15, including both linearizability-checked histories now using ReadIndex GETs; gateway 12/12 (all six experiments);
  - `ONLY='read-|mixed-' scripts/bench.sh m7`: 7 scenarios × 3 trials, all OK. Read-only ReadIndex 23 597 vs logged 600 ops/s (16 clients) and 48 592 vs 2 360 (64 clients). **Mixed regressed** from 641 to 512 ops/s (likely flow-control interaction, see BENCHMARKS.md). 0 missing acknowledged writes.
- Remaining limitations: see section 9 (v0.7 limitations). Docker/Compose and Playwright were not rerun for v0.7; CI will cover them once pushed.

### 2026-12-20 — Documentation and terminology refactor (no architectural impact)
- Problem and reason: internal milestone labels (M0–M7) described the project's planning process rather than the product. Readers need capability names.
- Change: in docs, M1–M7 became development versions v0.1–v0.7 with capability names, and M0 became "project setup". Milestone tags were removed from code comments, and "gate" wording replaced. Earlier history entries keep their content; only the labels changed. Added `docs/GUIDE.md`, reframed the README, and removed committed IDE build output (`kv/bin`, `storage/bin`, `standalone/bin`).
- Protocol, storage, guarantee, API and deployment impact: none. Comments and docs only, plus a `.gitignore` entry.
- Verification: `./gradlew build` and `npm run build` after the edit (see the commit).

### 2026-12-21 — Planning files untracked (no architectural impact)
- The requirements document and local assistant instruction files (`QUORUMDB_MASTER_PROMPT.md`, `CLAUDE.md`, `START_HERE.md`) are no longer tracked and are git-ignored. They stay in the owner's working copy. ADR text that cites "the spec" refers to those original requirements. Earlier commits still contain the files.

### 2026-12-21 — Gateway stale-address fix (found by CI)
- Version: v0.7 maintenance. Found because the GitHub Actions `compose` job failed in `lab-smoke.sh` on the docs commit (the code was unchanged since the green M7 run).
- Problem: `compose-smoke.sh` restarts whole containers (`docker compose kill/start`), and a restarted container can get a new IP while its old IP goes to another node. The gateway's long-lived telemetry and admin gRPC channels kept the old address. Calls then failed with a stale "connection refused" until gRPC re-resolved, or, worse, were answered by a **different node**. Seen in the lab as: snapshot catch-up ERROR (connection refused), and "isolated leader appended the write locally: not found" (the log was read from the wrong node). The node already handled this for its peer channels (re-resolve on failure, misaddressed messages rejected); the gateway did not. Raft and the KV store were not involved: node logs showed the isolated leader appended the write and its retry, answered UNKNOWN_OUTCOME on step-down, and truncated them after the heal.
- Change:
  - `Telemetry`: every answer's `status.id` is checked against the expected node. On a mismatch or failure the channel drops its connection and re-resolves (`enterIdle` + `resetConnectBackoff`). Direct calls (`fetch`, `fetchWithEvents`, `log`) retry for up to 6 s (more than the 5 s JVM DNS cache) and otherwise fail with "answered as …".
  - `admin.proto` `IsolationReply.node_id` (new field, backward-compatible); `Lab.isolate` verifies it, undoes a switch flipped on the wrong node, and re-resolves.
  - `Lab` isolated-leader scenario: polls up to 5 s for the isolated write in the old leader's log, because a request the client gave up on can still reach the node late.
- Impact: no Raft, storage or KV change. Gateway behaviour is more correct: the console can no longer show one node's telemetry under another node's name.
- Verification:
  - reproduced the failure locally in the CI order (fresh cluster, `compose-smoke.sh`, then `lab-smoke.sh`, with host CPU load): 3 of 4 cycles failed before the fix, 6 of 6 cycles (36/36 experiments) passed after;
  - new `GatewayLabTest.telemetryRefusesAnswersFromAnotherNodeAtAStaleAddress` points n1's address at n2 and asserts the gateway refuses the answer;
  - `./gradlew build --rerun-tasks`: 750 tests, 0 failures.
- Remaining: application-level checks only; there is no mutual TLS or node identity certificate, which a production deployment would use to rule out misaddressed traffic.

### Entry template — copy for every material change

- Date / version / actual commit or PR if known:
- Problem and reason for change:
- Affected components and exact files:
- Previous behavior → new behavior:
- Protocol/storage/guarantee/API/deployment impact:
- Alternatives / ADR references:
- Migration/rollback requirements:
- Verification commands and observed pass/fail results:
- Remaining limitations, risks and next steps:
- Related tests and raw benchmark evidence:
