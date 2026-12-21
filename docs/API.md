# API

## REST API v1 (gateway, `http://127.0.0.1:8080`)
JSON over HTTP, same origin as the web console. Read endpoints need no auth. Experiment endpoints need `Authorization: Bearer $QUORUMDB_ADMIN_TOKEN` and are disabled (403) when the gateway has no token.

| Method and path | Returns |
|---|---|
| `GET /api/v1/health` | `{"status":"UP"}`: the gateway process is up (says nothing about quorum) |
| `GET /api/v1/ready` | `ready`, `reachableNodes`, `reportedLeader`: observed, not a guarantee that writes will commit; 503 when not ready |
| `GET /api/v1/cluster` | Per node: reachable, last observation time, its own `status`, `progress` (leader only), supervisor `process` state, `isolated` |
| `GET /api/v1/storage` | Per node: `StorageStats` (log/snapshot sizes, fsync count and avg/max/last µs, truncations, recovery, keys, dedup records) |
| `GET /api/v1/metrics-summary` | **Gateway-observed** REST commands only: ops/s (10 s), outcome counts and committed latency p50/p95/p99 over 60 s (`null` with no samples), totals |
| `GET /api/v1/events?after=SEQ` | Up to 500 merged events with `seq` > SEQ (node, gateway and lab sources), plus `next` cursor |
| `GET /api/v1/nodes/{id}/log?from=I&limit=N` | That node's log slice (N ≤ 200): index, term, type, key, request id, value **length** only |
| `POST /api/v1/commands` | Runs one command (below) |
| `GET /api/v1/demo/scenarios` | `enabled`, scenario ids, titles, descriptions |
| `POST /api/v1/demo/scenarios/{id}` (token) | 202 `{runId}`; 409 if another run holds the lease |
| `GET /api/v1/demo/runs`, `GET /api/v1/demo/runs/{runId}` | Recent runs (20, in memory); a run's steps: `name`, `expected`, `observed`, `ok` (`null` = informational), `status` RUNNING/PASSED/FAILED/ERROR. A final status is published only after heal finished and the lease is free |
| `POST /api/v1/demo/heal` (token) | Clears isolation and starts every node |

`POST /api/v1/commands` body: `{"op":"PUT|GET|DELETE|CAS", "key":"...", "value":"...", "expectAbsent":true | "expectedVersion":N, "clientId":"...", "requestId":N}`.
- Demo limits: key `[A-Za-z0-9_.:-]{1,128}`, value ≤ 1024 UTF-8 bytes, body ≤ 16 KiB, clientId `[A-Za-z0-9_.:-]{1,64}`.
- To make a retry meaningful, send the same `clientId` **and** `requestId`. Without `clientId` the gateway picks a fresh random one (requestId 0).

| HTTP | `outcome` | Meaning |
|---|---|---|
| 200 | `COMMITTED` | Committed and applied; `result` (`written`, `found`, `absent`, `deleted`, `cas_mismatch`, `rejected`), `logIndex`, `node`, `latencyMs`. A CAS mismatch is a 200 |
| 409 | `COMMITTED` | `result.type = request_conflict`: the id was reused with a different payload |
| 504 | `UNKNOWN` | May or may not have been applied. Retry with the same clientId and requestId to find out |
| 503 | `NOT_EXECUTED` | Definitively not executed (e.g. no node reachable, overloaded) |
| 400 | (error) | Invalid input; nothing was sent |
| 429 | `RATE_LIMITED` | Gateway demo rate limit (`QUORUMDB_RATE_LIMIT`, default 50/s, burst 2x); nothing was sent |

```sh
curl -s -X POST 127.0.0.1:8080/api/v1/commands -H 'Content-Type: application/json' \
  -d '{"op":"PUT","key":"config:checkout_enabled","value":"true","clientId":"demo","requestId":1}'
curl -s -X POST 127.0.0.1:8080/api/v1/commands -H 'Content-Type: application/json' \
  -d '{"op":"CAS","key":"inventory:demo","expectAbsent":true,"value":"10"}'
curl -s -X POST 127.0.0.1:8080/api/v1/demo/scenarios/leader-failover -H "Authorization: Bearer $QUORUMDB_ADMIN_TOKEN"
```

Scenario ids: `leader-failover`, `majority-loss`, `isolated-leader`, `snapshot-catch-up`, `concurrent-cas`, `full-restart`. They use keys prefixed `lab:<runId>:` only.

## Node observation API, `observe.proto`, client port 7001
`quorumdb.observe.v1.Observe`, read-only, no auth (same exposure as `Kv`):
- `Telemetry(after_event_seq) → NodeTelemetry`: `status`, `boot_id` (new per process), `started_at_ms`, `observed_at_ms`, `storage` (`StorageStats`; since v0.6 also `proposal_batches`, `batched_commands`, `max_batch` for group commit; since v0.7 `read_index_reads`, `read_index_fallbacks`), `progress` (leader's per-peer match/next), `events` with seq > `after_event_seq` (ring of 500; seq restarts with the process), `isolated`.
- `Log(from_index, limit ≤ 200, default 50) → LogSlice`: first available index, last/commit/applied/snapshot indices and entries `{index, term, type, key, client_id, sequence, value_bytes}`. Values are never returned.

## Node admin API (private), `admin.proto`, admin port 7201
`quorumdb.admin.v1.NodeAdmin.SetIsolation(isolated, ttl_seconds 1..300) → IsolationReply(isolated, node_id)`. `node_id` (since 2026-12-21) names the answering node so callers can detect a stale address. Needs metadata `authorization: Bearer <token>`. Started only when the node has `QUORUMDB_ADMIN_TOKEN` (≥ 16 chars). While isolated, the node drops outgoing peer messages and rejects incoming ones (application-level partition); it heals itself when the TTL expires.

## Supervisor HTTP (private), port 7301 in each node container
- `GET /health` → `{state, running, pid, restarts, lastExitCode, downForMs}`.
- `POST /v1/kill` (SIGKILL the node process) and `POST /v1/start`: both need `Authorization: Bearer <token>`. They return 403 if no token is configured and 401 if it is wrong.
- Watchdog: a node that exits by itself is restarted after 1 s; one stopped by an operator is started again after `QUORUMDB_MAX_DOWN_SECONDS` (default 120).


## gRPC client API v1, `contracts/src/main/proto/kv.proto`
Service `quorumdb.kv.v1.Kv` on each node's client port (default 7001). Plaintext, no authentication (local or private network only).

`Submit(CommandRequest) → CommandReply`
- Request: `client_id`, `sequence` (the logical request id; reuse it on retry), and one of `put{key,value}`, `get{key}`, `delete{key}`, or `cas{key, expect_absent=true | expected_version≥1, value}`.

| `status` | Meaning | Logged? | Client action |
|---|---|---|---|
| `OK` | Committed by a current-term majority **and** applied; `result` + `log_index` | yes | done |
| `NOT_LEADER` | Not appended, or our entry was superseded and can never commit; `leader_hint` (hint only), `term` | no / never commits | retry elsewhere with the same id |
| `UNKNOWN_OUTCOME` | Appended but outcome unknown (leadership lost, or not committed within `request-timeout-ms`) | maybe | retry with the **same** id |
| `OVERLOADED` | Queue full or too many pending requests | no | back off and retry |
| `UNAVAILABLE` | Node not running | no | try another node |
| `INVALID_ARGUMENT` | Validation failed (key, value or id limits; missing or contradictory fields; uint64 above 2^63-1) | no | fix the request |

- `result` variants inside `OK` are committed results: `written{version}`, `found{value,version}`, `absent`, `deleted{previous_version}`, `cas_mismatch{absent | version}`, `request_conflict` (same id, different payload), `rejected{reason}`. A CAS mismatch is a definitive committed result, not an error.
- GET (v0.7, ADR 0016): by default a **ReadIndex** read. The leader confirms with a majority, via a heartbeat sent after the request, that it is still leader, waits until it has applied everything committed before the request, then answers from its state. No log entry and no dedup record are created. `log_index` is the applied index the answer reflects. A retry with the same request id may return a newer value (still linearizable). A read that fails returns NOT_LEADER (leadership lost) or UNAVAILABLE (not confirmed within the timeout); both mean no effect. With `--read-mode log`, or while a new leader has not committed its first entry, GET is a logged command as before (ADR 0006): one replication round, a dedup record, and `log_index` = its own entry.

`Status(StatusRequest) → NodeStatus`: the node's own `role`, `term`, `leader_hint`, `last_index`, `commit_index`, `last_applied`, `pending_requests` and (v0.4) `snapshot_index` (0 = no snapshot; log entries at or below it are compacted away). This is not an authoritative view of the cluster, and an isolated node may report LEADER in an old term.

HTTP mapping used by the gateway: see "REST API v1" below (implemented in v0.5).

## Java client (`QuorumClient`) and CLI (`quorumdb`)
- `submit(cmd)` returns `Committed(result, logIndex, node)`, `Unknown(reason)` or `Failed(reason)` (ADR 0012). Default deadline 10 s overall, 3 s per attempt.
- CLI: `quorumdb --endpoints n1=host:port,... [--client-id ID --request-id N] [--timeout-ms MS] put|get|delete|cas|status`. Exit codes: `0` committed, `1` not executed, `2` usage, `3` unknown outcome.

## Peer API (private), `raft.proto`
`quorumdb.raft.v1.RaftPeer.Deliver(Envelope) → Ack` on the peer port (default 7101). Every Raft message, including responses, is one Deliver call. `Ack` = enqueued. An envelope addressed to another node id is rejected with INVALID_ARGUMENT. Never expose this port publicly.

Envelope bodies: `request_vote`, `request_vote_response`, `append_entries`, `append_entries_response`, and since v0.4 (ADR 0013):
- `install_snapshot{last_included_index, last_included_term, offset, data, done, seq, checksum}`: one chunk (≤ 512 KiB) of the leader's snapshot. `checksum` is the CRC32C of the whole snapshot, the same on every chunk. The follower accepts only the chunk at the offset it expects. On `done` it verifies the checksum, restores, persists and only then replies installed.
- `install_snapshot_response{last_included_index, next_offset, installed, seq}`: `installed` means the follower's state now covers `last_included_index` (installed now, or already committed). Otherwise `next_offset` is where the leader should resume.

Node flags:
- (v0.4) `--snapshot-every N` / `QUORUMDB_SNAPSHOT_EVERY` (default 10 000 applied entries).
- (v0.7) `--read-mode readindex|log` / `QUORUMDB_READ_MODE` (default `readindex`). There is no lease mode; reads never depend on clocks.
- (v0.6) `--max-batch N` / `QUORUMDB_MAX_BATCH` (1..256, default 256): the most client commands the leader appends with one durable write (group commit, ADR 0015). `1` = one fsync per command (the pre-v0.6 behaviour).

# Standalone Java API and CLI

## Raft peer messages (in-process Java records; wire format since v0.3; snapshot messages v0.4)
`io.quorumdb.raft.Message`:
- `RequestVote(term, lastLogIndex, lastLogTerm)` and `RequestVoteResponse(term, granted)`.
- `AppendEntries(term, prevLogIndex, prevLogTerm, entries, leaderCommit, seq)`. Validation rejects non-contiguous entries and entry terms above the message term.
- `AppendEntriesResponse(term, success, matchIndex, lastLogIndex, seq)`. `matchIndex` is the prefix this request proved; `lastLogIndex` is a backtracking hint; `seq` is used for flow control only.
- `InstallSnapshot(term, lastIncludedIndex, lastIncludedTerm, offset, data, done, checksum, seq)` and `InstallSnapshotResponse(term, lastIncludedIndex, nextOffset, installed, seq)` (v0.4).
- `RaftNode.takeSnapshot(image)` saves the state-machine image at `lastApplied()` and compacts the log. `Applier.restore(snapshot)` replaces the state machine with an image (on start and on install).

`RaftNode.propose(bytes)` returns `Accepted(index, term)`, meaning durably appended on the leader but **not committed**, or `NotLeader(leaderHint, term)`, meaning definitively not appended. Committed entries are delivered through `Applier`, in order, exactly once per runtime.

## Commands
Every client command carries a `RequestId(clientId ≤ 64 UTF-8 bytes, sequence ≥ 0)`. Keys are 1–256 UTF-8 bytes and values 0–64 KiB of bytes. Invalid input is rejected with `IllegalArgumentException` before anything is logged.

| Command | Result variants (all committed, definitive) |
|---|---|
| `Put(id, key, value)` | `Written(version)` · `Rejected(KEY_LIMIT)` |
| `Get(id, key)` | `Found(value, version)` · `Absent` |
| `Delete(id, key)` | `Deleted(previousVersion)` · `Absent` |
| `Cas(id, key, expectedVersion: OptionalLong, value)` | `Written(version)` · `CasMismatch(currentVersion: OptionalLong)` · `Rejected(KEY_LIMIT)` |
| any of the above | `RequestConflict` (id reused with a different payload) · `Rejected(DEDUP_LIMIT)` |

- `version` is the log index of the command that last wrote the key: unique, monotonic and ≥ 1. A recreated key never reuses a version.
- `Cas` with an empty expectation means "the key must be absent".
- A retry with the same id and the same payload returns the **original** result, including for GET.

## Error semantics
- `StandaloneDb.submit` throws `IOException`: storage failure, outcome **UNKNOWN**. The command may take effect on the next open. Retry the same request id after reopening to learn the result.
- `IllegalStateException`: the DB already failed or is closed. Reopen it.
- Opening the DB can fail with `CorruptLogException` (fail closed, see RUNBOOK) or an `IOException` if the directory is locked or its identity does not match.

## CLI
```
quorumdb-standalone --data-dir DIR [--client-id ID --request-id N] COMMAND
  put KEY VALUE | get KEY | delete KEY | cas KEY (absent|VERSION) VALUE | stats
```
- Values on the command line are UTF-8 strings.
- Without `--client-id`/`--request-id`, a random client id is used (no retry identity).
- Output lines: `WRITTEN version=N`, `FOUND version=N value=…`, `ABSENT`, `DELETED previousVersion=N`, `CAS_MISMATCH current=N|absent`, `REQUEST_CONFLICT …`, `REJECTED KEY_LIMIT|DEDUP_LIMIT`.
- Exit codes: `0` committed result (CAS mismatch included), `1` storage error or unknown outcome, `2` usage or validation error.
