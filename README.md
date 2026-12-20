# QuorumDB

A distributed key-value database written from scratch in Java. It has its own append-only log, crash recovery, deterministic state machine, snapshots and fixed-membership Raft consensus. It is a learning and portfolio project, not a production database.

## What it is for
Every fleet of services needs a small, very reliable store for the data that coordinates everything else: feature flags, configuration, "who is the primary", and counters that must never be double-counted. In production that role is played by **etcd** (Kubernetes keeps all cluster state in it), **ZooKeeper** (Kafka, Hadoop) and **Consul**. Those systems hold little data, but they must:
- never lose a write they acknowledged, even if a machine crashes right after;
- never return stale data, even while the cluster is electing a new leader;
- keep working when one of three machines is down;
- let two admins edit the same setting at the same time without silently overwriting each other.

QuorumDB is a from-scratch implementation of that kind of store, built to show how those guarantees are actually achieved and tested: a write-ahead log with fsync and crash recovery, Raft consensus, snapshots, idempotent retries, compare-and-set and linearizable reads. It is a learning and portfolio project, not a production database. See [docs/GUIDE.md](docs/GUIDE.md) for a walk-through from basics to advanced topics, with real-world scenarios.

**Current version: v0.7.** CI (build, web, Docker Compose with failure experiments and browser tests) runs on every push. Verified status and evidence: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## How it was built
Each version adds one capability on top of the previous one, with its own tests and design record (ADR):

| Version | Capability | Why it comes at this point |
|---|---|---|
| v0.1 | Durable single-node store: append-only log, fsync, crash recovery, versions, CAS, request dedup | Get durability right on one machine before adding the network |
| v0.2 | Raft consensus core, deterministic and tested in a fault-injecting simulator | Consensus logic without sockets or threads, so every interleaving is reproducible |
| v0.3 | Replicated cluster: three real processes over gRPC, client retries, linearizability checker | Run the same core on a real network; check client-visible histories |
| v0.4 | Snapshots, log compaction, InstallSnapshot catch-up | Bound disk use and restart time |
| v0.5 | Observability console and constrained fault lab (kill, partition, heal) | Make failures visible and repeatable |
| v0.6 | Benchmarks, leader group commit, container hardening, CI | Measure first, then fix the measured bottleneck (fsync per command) |
| v0.7 | ReadIndex linearizable reads | Reads no longer pay for a durable log write |

## What works today (verified by tests)
- `PUT`, `GET`, `DELETE` and compare-and-set (`CAS`). The version of a key is the log index of its last write.
- A custom checksummed append-only log with `fsync` before every acknowledgement. Recovery discards only an incomplete tail and refuses to start if a complete record is corrupted.
- Request deduplication: retrying with the same `(clientId, requestId)` returns the original result, even after a restart.
- Directory locking, so two processes cannot share one data directory.
- A real `kill -9` crash test: every acknowledged write survives.
- Three independent node processes with their own data directories, communicating over gRPC. A reply is sent only after the command is committed by a majority and applied. A timeout is reported as unknown, never as "not written".
- Tests against real processes: killing the leader, losing the majority, restarting all nodes, concurrent CAS, and recorded client histories checked by a linearizability checker.
- Snapshots and log compaction: each node periodically saves its whole state (values, versions and the dedup table) atomically and discards the log entries it covers. A follower that fell behind receives the snapshot in checksummed chunks (InstallSnapshot), then normal replication resumes. Restarts load the snapshot instead of replaying all history.
- Linearizable reads without a log entry (ReadIndex, v0.7): the leader serves a GET only after a majority confirms it is still the leader and it has applied everything committed before the read. There are no clock-based leases. `--read-mode log` keeps the older logged GET.
- A Raft core (elections, log replication, conflict repair, majority commit restricted to current-term entries, term and vote saved durably). It is tested by a seeded simulator that drops, duplicates, delays and reorders messages, partitions the network and crashes nodes, and checks Raft's safety properties after every step. A scripted version of the Raft paper's Figure 8 scenario is included. Since v0.3 the same core runs over the network in the node processes.

## Measured performance (one laptop, local JVMs, 2026-12-20)
Medians of 3 trials, 128-byte values, closed-loop clients, fsync before every acknowledgement (about 4 ms per fsync on this SSD). Full method, raw JSON and caveats: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

| 3 nodes, writes | committed ops/s | p50 / p99 ms |
|---|---|---|
| 1 client | 96 | 10.8 / 13.3 |
| 16 clients, group commit off → on | 300 → 686 | 54.0 / 77.4 → 23.9 / 33.3 |
| 64 clients, group commit off → on | 335 → 2 697 | 184.6 / 329.7 → 22.9 / 42.7 |

Reads (v0.7, same machine, logged baseline measured in the same session): ReadIndex GET-only reaches 23 597 ops/s at 16 clients (p99 1.6 ms) against 600 for logged GETs, and 48 592 against 2 360 at 64 clients. A 50/50 read-write mix got **slower** with ReadIndex (512 vs 641 ops/s); the cause and options are in docs/BENCHMARKS.md.

Failover: after a leader SIGKILL under load, the next write committed a median of 947 ms later (range 766–2 100 ms, 15 kills). 0 of 326 812 acknowledged writes read back were missing. These numbers come from one machine. They are not a production claim.

## Console and guided experiments (Docker, local only)
```sh
cp .env.example .env
echo "QUORUMDB_ADMIN_TOKEN=$(openssl rand -hex 16)" >> .env   # enables experiments; .env is git-ignored
docker compose up -d --build                                   # n1-n3 + gateway; console on http://127.0.0.1:8080
set -a; . ./.env; set +a; scripts/lab-smoke.sh                 # runs all six experiments over the REST API
```
- Console pages: Cluster (each node's own report and events), Commands (real commands, with retry using the same id), Replication (each node's log, values hidden), Storage (log/snapshot sizes, fsync timings), Experiments, plus Benchmarks (historical, labelled results from `benchmarks/results/`) and Architecture.
- Experiments: leader failover, majority loss, isolated old leader, snapshot catch-up, concurrent CAS, full restart. Faults are real (SIGKILL of the node process by each container's supervisor, and an in-node isolation switch). Every step shows expected vs observed; runs are exclusive and always heal.
- Without a token, everything except experiments works. No Docker socket is mounted anywhere. See [ADR 0014](docs/adr/0014-gateway-telemetry-and-constrained-fault-lab.md).

## Run the 3-node cluster (Docker)
Requires Docker with Compose v2. Verified on Docker Desktop for macOS (arm64) only.
```sh
docker compose up -d --build          # n1, n2, n3; client ports on 127.0.0.1:7001-7003
scripts/compose-smoke.sh              # put/get, SIGKILL the leader, failover, restart, convergence check
Q="docker compose exec -T n1 /opt/quorumdb/bin/quorumdb --endpoints n1=n1:7001,n2=n2:7001,n3=n3:7001"
$Q status
$Q --client-id demo --request-id 1 put config:checkout_enabled true
$Q --client-id demo --request-id 1 put config:checkout_enabled true   # retry: same original version
$Q cas inventory:demo absent 10
docker compose kill -s SIGKILL n1     # kill a node (if it was leader, a new one is elected)
docker compose start n1
docker compose down                   # stop; data volumes are KEPT
docker compose down -v                # DESTRUCTIVE: also deletes all three data volumes
```
CLI exit codes: `0` committed, `3` unknown outcome (retry with the same id), `1` definitively not executed, `2` usage error.

## Build and test
Requirements: JDK 21 or newer (the code compiles to Java 21 bytecode). No other installs: the Gradle Wrapper downloads Gradle itself.

```sh
./gradlew test                    # all tests
./gradlew :standalone:installDist # build the CLI
```

## Try it
```sh
Q=standalone/build/install/quorumdb-standalone/bin/quorumdb-standalone
$Q --data-dir ./data/demo --client-id demo --request-id 1 put config:checkout_enabled true   # WRITTEN version=1
$Q --data-dir ./data/demo --client-id demo --request-id 1 put config:checkout_enabled true   # same retry -> WRITTEN version=1
$Q --data-dir ./data/demo get config:checkout_enabled                                        # FOUND version=1 value=true
$Q --data-dir ./data/demo cas inventory:demo absent 10                                       # WRITTEN version=4
$Q --data-dir ./data/demo cas inventory:demo absent 11                                       # CAS_MISMATCH current=4
$Q --data-dir ./data/demo stats
```
`./data/` is git-ignored. Delete it to start over; this is destructive and removes all demo data.

## Guarantees and non-guarantees
- **Cluster:** a successful reply means the command is on a majority's durable log, committed and applied. With 3 nodes the cluster tolerates 1 unavailable node, not 2. Containers on one host give no hardware or zone independence.
- **Ambiguity:** a timed-out or interrupted request may still take effect. Retrying with the same request id is safe and returns the original result.
- **Evidence:** linearizability is supported by checked histories and fault tests, not by a formal proof. Process crashes are tested; **power loss is assumed, not tested**.
- **Telemetry is per node:** each node reports its own view; an isolated node can report LEADER in an old term, and the console shows that as reported. Gateway metrics are what the gateway observed, not benchmarks.
- **Capacity:** at most 100 000 distinct write request ids per cluster lifetime (ReadIndex GETs since v0.7 use none), then new requests are rejected (`DEDUP_LIMIT`); 100 000 keys. See [docs/SECURITY.md](docs/SECURITY.md).
- **Not yet:** TLS, per-user auth (one shared admin token), real network fault injection (isolation is application-level), lease-based locks (no TTLs), watch/notify, membership changes, public hosting. Data must fit in RAM.

## License
MIT. See [LICENSE](LICENSE).

## Docs
[Guide](docs/GUIDE.md) · [Architecture & history](docs/ARCHITECTURE.md) · [ADRs](docs/adr/) · [API](docs/API.md) · [Runbook](docs/RUNBOOK.md) · [Benchmarks](docs/BENCHMARKS.md) · [Security & limits](docs/SECURITY.md) · [Deployment](docs/DEPLOYMENT.md) · [Changelog](CHANGELOG.md) · [Spec](QUORUMDB_MASTER_PROMPT.md)
