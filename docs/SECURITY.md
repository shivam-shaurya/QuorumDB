# Security model and resource limits (M6)

QuorumDB is a learning and portfolio project. This document describes what is actually enforced today and what is not. It is not a security certification.

## Threat model
- **In scope:**
  - curious or abusive users of a local or demo deployment who can reach the gateway (port 8080);
  - accidental misuse (oversized input, floods, abandoned experiments).
- **Out of scope:** malicious peers (Raft is not Byzantine-tolerant), anyone with shell access to the host or containers, disk tampering, side channels and denial of service by volume beyond the documented limits.

## Network surfaces

| Port | Who listens | Exposure in Compose | Authentication |
|---|---|---|---|
| 8080 | gateway: REST v1 + console | `127.0.0.1` only | Reads and commands: none (rate-limited). Experiments and heal: `Bearer $QUORUMDB_ADMIN_TOKEN` |
| 7001 | node: `Kv`, `Observe` (gRPC) | `127.0.0.1:7001-7003` (development convenience) | none |
| 7101 | node: `RaftPeer` | Compose network only | none (fixed membership; trusted network assumed) |
| 7201 | node: `NodeAdmin` (isolation switch) | Compose network only; started only with a token | `Bearer` token, compared in constant time |
| 7301 | supervisor: `/health`, `/v1/kill`, `/v1/start` | Compose network only | `/health` none; kill/start: `Bearer` token (403 if no token is configured) |

- All traffic is **plaintext** (no TLS/mTLS). Inside Compose that is the shared bridge network; for anything beyond localhost, put TLS in front of the gateway (see [DEPLOYMENT.md](DEPLOYMENT.md)) and never publish 7001/7101/7201/7301.
- The admin token is read from the environment only (≥ 16 chars), never from flags (a flag would show in `ps`), and never logged or printed by `toString`. One shared token for every component; no rotation, expiry or per-user identity.
- There is no Docker socket, shell or command execution anywhere. The supervisor can only kill or start its one hardcoded child process; the isolation switch has a TTL of at most 300 s enforced inside the node.

## Container hardening (docker-compose.yml)
- Runs as non-root uid 10001.
- Read-only root filesystem; `/tmp` tmpfs capped at 64 MiB.
- `cap_drop: [ALL]`, `no-new-privileges`, `pids_limit: 256`.
- Memory 512 MiB per node (JVM heap 256 MiB), 384 MiB for the gateway (heap 192 MiB), 1 CPU each.
- Base images pinned by multi-arch index digest (resolved 2026-12-20).
- Data volumes are **not** size-limited. Docker named volumes have no portable quota, so disk use is bounded only by the application limits below.

## Enforced limits

| Limit | Value | Where | When exceeded |
|---|---|---|---|
| Key size | 1–256 UTF-8 bytes (gateway demo: `[A-Za-z0-9_.:-]{1,128}`) | `Command`, gateway | `INVALID_ARGUMENT` / HTTP 400, nothing logged |
| Value size | ≤ 64 KiB (gateway demo: ≤ 1 KiB) | `Command`, gateway | as above |
| clientId | ≤ 64 UTF-8 bytes (gateway: `[A-Za-z0-9_.:-]{1,64}`) | `Command`, gateway | as above |
| Distinct keys | 100 000 | `KvStateMachine` | committed `Rejected(KEY_LIMIT)` |
| Dedup records (distinct request ids; since M7 writes only, unless `--read-mode log`) | 100 000 per cluster lifetime | `KvStateMachine` | committed `Rejected(DEDUP_LIMIT)`. No eviction (unsafe), so a long-lived cluster eventually stops accepting new request ids. See BENCHMARKS.md |
| Client gRPC message | 1 MiB | node client port | gRPC `RESOURCE_EXHAUSTED` |
| Peer gRPC message | 8 MiB (snapshot chunk ≤ 512 KiB) | node peer port | rejected; Raft retries |
| Event-loop queue / pending requests | 10 000 queued tasks; 1 000 pending (`QUORUMDB_MAX_PENDING`) | node | `OVERLOADED` (definitive, not appended) |
| Group-commit batch | ≤ 256 commands per durable append (`QUORUMDB_MAX_BATCH`) | node | split into several appends |
| Snapshot size | ≤ 1 GiB | `SnapshotFile` | fatal (fail closed) |
| REST body | ≤ 16 KiB | gateway | HTTP 400 |
| REST command rate | 50/s global, burst 100 (`QUORUMDB_RATE_LIMIT`) | gateway | HTTP 429, nothing sent |
| Log slice | ≤ 200 entries, values never returned | node `Observe.Log` | clamped |
| Concurrent experiments | 1 (exclusive lease), last 20 runs kept | gateway | HTTP 409 |
| Gateway HTTP worker threads | 16 | gateway | requests queue |

## Known gaps
- No TLS or authentication on the node client port. Anyone who can reach 7001 can read and write all keys.
- The gateway rate limit is global, not per visitor, so one visitor can use up the budget for everyone.
- Values are shown in the console (Commands page) and returned by GET. All demo data must be synthetic.
- No audit log of admin actions beyond node and gateway stdout events.
- No automated dependency vulnerability scan in CI.
