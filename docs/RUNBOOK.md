# Runbook (M1 standalone; cluster sections below)

| Symptom on open | Meaning | Action |
|---|---|---|
| `already in use by another QuorumDB process` | Another process holds `LOCK` | Stop the other process. Never delete `LOCK` to force an open while it runs. |
| `IDENTITY mismatch` | The directory is not a standalone v1 data dir (for example a future cluster dir) | Use the correct directory. Standalone and cluster data are not interchangeable. |
| `has a log but no IDENTITY` | Inconsistent directory | Investigate. QuorumDB refuses to guess. |
| `CorruptLogException: checksum mismatch…` / `bad magic…` / `index gap…` | A complete record is damaged. It may be committed data. | **The file is left untouched.** Back up the directory. Automated repair is not provided. In a future cluster, replace the node by an explicit procedure, never by silent reinitialization. |
| `Recovery[… truncatedTailBytes=N]` in `stats` with N > 0 | An interrupted final append was discarded (never acknowledged) | None. This is expected after a crash. |

## Raft data directories (M2, used by tests; nodes arrive in M3)
| Symptom on open | Meaning | Action |
|---|---|---|
| `belongs to a different node or mode (IDENTITY mismatch)` | Wrong `--node-id` for this directory, or a standalone directory | Use the matching node id and directory. Never copy one node's data to another. |
| `has log entries but no HARDSTATE` | The term/vote record is lost; the node could vote twice | Do not recreate HARDSTATE by hand. Treat the node as lost (a replacement procedure will be documented in M6). |
| `HARDSTATE term … < last log term` | Hard state was rolled back or restored inconsistently | As above. |
| `has log entries or a snapshot but no HARDSTATE` (M4 wording) | As the HARDSTATE row above | As above. |
| `log starts at N but snapshot covers only up to M` | `SNAPSHOT` is missing or older than the compacted log: entries before N exist nowhere on this node | Do not delete or edit files. Treat the node as lost (no automated replacement yet). |
| `snapshot checksum mismatch` / `bad snapshot magic` / `truncated snapshot` | The SNAPSHOT file is damaged. Its log prefix was already compacted, so there is nothing to fall back to. | As above. The previous snapshot is not kept (one generation, ADR 0013). |
| `SNAPSHOT.tmp` or `raft.log.tmp` present | Leftover of a crash during publication. The real file is the complete old or new version. | None. It is overwritten next time. |

## Cluster (M3, Docker Compose)
| Task / symptom | Command / meaning |
|---|---|
| Start, or rebuild and start | `docker compose up -d --build` |
| Health of each node (its own view) | `docker compose exec -T n1 /opt/quorumdb/bin/quorumdb --endpoints n1=n1:7001,n2=n2:7001,n3=n3:7001 status` |
| Logs (role and term changes, peer reconnects) | `docker compose logs -f n1` |
| Crash a node | `docker compose kill -s SIGKILL n2`, then `docker compose start n2` |
| Container exits with code 70 | Fail closed: a storage error, an undecodable committed entry or a safety assertion. Read the `FATAL:` log line. `restart: unless-stopped` restarts it and recovery runs; if it repeats, investigate before forcing anything. |
| `peer nX RPC failed (...); re-resolving` in logs | Normal during peer restarts. If it repeats continuously for one peer, check DNS and the network. `INVALID_ARGUMENT: message addressed to …` means a stale address was used and is being re-resolved. |
| A node is CANDIDATE with a rising term | It can't reach a majority (network or peers down). When it reconnects, its higher term forces one new election (no PreVote). |
| Writes return UNKNOWN_OUTCOME / CLI exit 3 | No majority, or leadership changed. Restore nodes, then retry with the same `--client-id/--request-id`. |
| Watch snapshots (M4) | Log lines `snapshot at N: … bytes … ms; log now … bytes` (taken locally) and `restored snapshot Snapshot[lastIndex=…]` (on start, or installed from the leader). `status` shows `snapshotIndex`. |
| Group commit off (comparison only) | `QUORUMDB_MAX_BATCH=1 docker compose up -d` |
| Snapshot more often (demo) | `QUORUMDB_SNAPSHOT_EVERY=20 docker compose up -d` (Compose default 200 since M5; node default 10 000). Snapshotting stalls the node's event loop while it runs; keep the interval large for big datasets. |
| Stop (data kept) | `docker compose down` |
| **Destroy all data** | `docker compose down -v` (deletes volumes `quorumdb_n1-data`, `quorumdb_n2-data`, `quorumdb_n3-data`) |

## Gateway, console and fault lab (M5)
| Task / symptom | Command / meaning |
|---|---|
| Enable experiments | Put `QUORUMDB_ADMIN_TOKEN=$(openssl rand -hex 16)` in `.env` (git-ignored), then `docker compose up -d --build`. Nodes, supervisors and gateway must share the same token. |
| Open the console | http://127.0.0.1:8080 (localhost only) |
| Run all experiments from a shell | `QUORUMDB_ADMIN_TOKEN=... scripts/lab-smoke.sh` (or name scenario ids) |
| Experiments page says "disabled" / API 403 | The gateway has no token, or is missing admin or supervisor addresses for a node. |
| 401 on an experiment | Wrong token. |
| 409 "another experiment is running" | Exclusive lease. Wait for the run to end; every run heals in `finally`. |
| A node stays down after a crashed gateway or abandoned run | The supervisor starts it automatically after `QUORUMDB_MAX_DOWN_SECONDS` (120 s). Isolation expires by its TTL (≤ 300 s). Or `curl -X POST -H "Authorization: Bearer $QUORUMDB_ADMIN_TOKEN" 127.0.0.1:8080/api/v1/demo/heal`. |
| Container `unhealthy` | Health checks cover only the process (supervisor up and node running, or gateway up), not quorum. Check `docker compose logs nX` for `FATAL:` or a restart loop. `GET /api/v1/ready` shows observed quorum readiness. |
| Kill a node by hand (no Docker) | `docker compose exec -T n1 bash -c 'exec 3<>/dev/tcp/127.0.0.1/7301; printf "POST /v1/kill HTTP/1.0\r\nAuthorization: Bearer %s\r\nContent-Length: 0\r\n\r\n" "$QUORUMDB_ADMIN_TOKEN" >&3; cat <&3'` (the console and lab do this for you) |
| `docker compose kill nX` | Still works, but kills the supervisor too; Compose restarts the container. |
| Console numbers look stale | Every card shows "observed N ms ago". Telemetry is polled every 500 ms and the UI every 1–2 s. An unreachable node keeps its last values, marked stale. |

## Benchmarks (M6)
| Task | Command / meaning |
|---|---|
| Full matrix (~50 min, local JVMs, not Docker) | `scripts/bench.sh <label>` → `benchmarks/results/<date>-<label>/` (raw JSONL per scenario, `env.json`, `summary.md`) |
| One scenario | `./gradlew :benchmarks:installDist` then `benchmarks/build/install/quorumdb-bench/bin/quorumdb-bench load --nodes 3 --clients 16 --workload write --duration 10 --trials 3 --out f.jsonl` |
| Compare without group commit | add `--node-args "--max-batch 1"` |
| A trial reports `FAILED` | Its temporary data and node logs are kept at `logsKeptIn` in the JSON. Successful trials delete their own temp dirs. |
| `rejectedByLimits` > 0 | The cluster hit `DEDUP_LIMIT` (100 000 request ids per cluster lifetime) or `KEY_LIMIT`. Shorten the run or lower `--verify-max`. |
| Run benchmarks on a quiet machine | Other load (Docker builds, browsers) changes fsync and CPU numbers. Record it if it can't be avoided. |

## Read mode (M7)
- Default `QUORUMDB_READ_MODE=readindex`. Set `log` and restart the nodes to go back to logged GETs (for example to compare, or for write-heavy mixed workloads; see BENCHMARKS.md). No data migration is needed in either direction.
- Telemetry `storage.readIndexReads` counts reads served by ReadIndex on that node; `readIndexFallbacks` counts GETs sent through the log because the leader had not yet committed its own-term entry (expected briefly after each election).
- A GET answering UNAVAILABLE "read not confirmed by a majority" means the leader could not reach a majority within the request timeout. Check partitions and isolation switches. The read had no effect and can be retried.

## Console end-to-end tests (M6)
`cd web && npx playwright install chromium` (once), start the cluster, then `QUORUMDB_ADMIN_TOKEN=... npm run e2e`. Without a token the experiment test is skipped. `DEMO=1` records a video per test under `web/test-results/`.

Never copy one node's volume to another node id, and never delete `HARDSTATE`. Both can break vote safety.

Cleanup: deleting a data directory permanently destroys its data.
