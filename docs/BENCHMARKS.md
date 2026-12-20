# Benchmarks

Measured results only. Each run records its environment, workload and raw per-trial JSON under `benchmarks/results/`. Failed trials and invalid runs are marked, not dropped. Test-suite wall times are not benchmarks.

## Run 2026-12-20-m7 (v0.7, ReadIndex vs logged GET)
Same machine, method and harness as the v0.6 run below. 3 nodes, 3 trials per scenario, 10 s windows. The logged baseline was measured **in this same session** with `--node-args "--read-mode log"`; compare within this run only. Logged GET at 16 clients measured 600 ops/s today against 792 in the v0.6 run, which shows the run-to-run variance on this laptop.
Command: `ONLY='read-|mixed-' scripts/bench.sh m7`. Raw JSONL, `env.json` and `summary.md` are in `benchmarks/results/2026-12-20-m7/`. The filter also reran the v0.6 scenarios `read-3n-c16` and `mixed-3n-c16`, which use the new default (ReadIndex).

| scenario | read mode | ops/s median (range) | p50 / p99 ms | mean write batch |
|---|---|---|---|---|
| read, 16 clients | ReadIndex | 23 597 (22 079–24 966) | 0.62 / 1.60 | n/a (no log writes) |
| read, 16 clients | logged | 600 (587–644) | 25.1 / 42.1 | 3.1 |
| read, 64 clients | ReadIndex | 48 592 (48 057–49 324) | 1.17 / 3.94 | n/a |
| read, 64 clients | logged | 2 360 (2 083–2 413) | 26.2 / 44.1 | 11.0 |
| mixed (50% GET / 40% PUT / 10% CAS), 16 clients | ReadIndex | 512 (504–546) | 31.1 / 48.1 | 1.7 |
| mixed, 16 clients | logged | 641 (637–809) | 24.9 / 38.5 | 3.2 |

All trials OK. 0 unknown, failed or rejected operations. Mixed runs verified every acknowledged unique-key write (2 020/2 020 ReadIndex, 2 753/2 753 logged), with 0 missing. Telemetry confirms the path: e.g. 282 594 `read_index_reads` and 0 fallbacks on the leader in one 16-client read trial, and 0 in logged mode.

### What the numbers say
- **Read-only: about 39× (16 clients) and 21× (64 clients) more throughput, p50 25 ms → 0.6 ms.** A ReadIndex read costs one heartbeat round on loopback and no fsync. The leader CPU is now the limit (about 4.2 cores at 16 clients), not the disk.
- **Mixed got slower: 641 → 512 ops/s, p99 38 → 48 ms.** This regression is reported as measured. Likely cause (a hypothesis, not profiled): before, GETs joined the same group-commit batch as writes, so the mean batch was 3.2. Now each batch of reads forces an extra AppendEntries round to every follower. Under per-follower flow control (one message in flight, ADR 0009), a read has to wait for the in-flight write round to finish and then for one more round, and the extra sends split writes into smaller batches. That fits the numbers: mean batch 3.2 → 1.7, leader fsyncs per logged command 0.31 → 0.58.
- Possible fixes, not done: allow empty heartbeats past the in-flight limit, or let a read ride the next write round instead of forcing its own. Either changes flow control and needs its own ADR and tests. `--read-mode log` is available for write-heavy mixed workloads.
- The summary column formerly labelled `leader fsyncs/op` is fsyncs per **logged** command (preload included). The label is fixed in the script; for read-only ReadIndex runs it only reflects the 1 000-key preload.

## Run 2026-12-20-m6 (v0.6)

**How to reproduce:** `scripts/bench.sh m6` (about 50 minutes on this machine). Raw data: [`benchmarks/results/2026-12-20-m6/`](../benchmarks/results/2026-12-20-m6/): one JSONL file per scenario, one line per trial, plus `env.json` and the generated `summary.md`.

**Environment:**
- Apple M5 laptop, 10 cores, 16 GiB RAM, macOS 27.2.1 arm64;
- data on the internal SSD, APFS (`/System/Volumes/Data`, temporary directories);
- Temurin JDK 25.0.5.1 running Java 21 bytecode;
- three (or one) node JVMs on localhost with `-Xmx256m` and node defaults (tick 50 ms, request timeout 5 s, snapshot every 10 000 entries), talking gRPC over loopback;
- clients run in a separate JVM on the same machine. Not Docker: Docker Desktop adds a VM and a virtual disk.

**Durability policy:** `FileChannel.force(true)` after every log append batch, every truncation and every hard-state change, before any reply or vote. About 4 ms per call was observed here. That is consistent with a full device-cache flush (as with macOS `F_FULLFSYNC`) rather than a plain `fsync`, but I did not confirm it from the JDK source.

**Workload:**
- closed loop: each client thread sends one command, waits for the outcome, sends the next;
- 3 s warm-up (not measured), then a 10 s measurement window;
- 3 trials per scenario, each on a **fresh cluster with empty data directories**;
- 128-byte values;
- write = PUT to a unique key per operation; read = logged GET of 1 000 preloaded keys; mixed = 50% GET / 40% PUT to preloaded keys / 10% CAS-if-absent on unique keys;
- seeds are recorded in every result line.

**Measured:**
- latency and throughput count only committed operations that started and completed inside the window (nearest-rank percentiles);
- unknown, failed and limit-rejected outcomes are counted separately;
- CPU is per node process (`ps` cumulative CPU time over the window; 100% = one core);
- fsync counts and timings come from each node's own telemetry, counted since that process started.

**Acknowledged-write verification:**
- after each trial, while the cluster still runs, a random sample of up to 20 000 acknowledged unique-key writes per trial is read back through the normal linearizable (logged) GET;
- a write counts as present only if the value matches byte for byte;
- writes with unknown outcome are read back separately and are never counted as lost or as successful.

### Results (medians of 3 trials)

| scenario | nodes | clients | workload | node args | trials | committed ops/s (median) | range | p50 | p95 | p99 | unknown | failed | rejected | leader fsyncs/op | mean batch | leader CPU % | acked writes verified | missing |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-3n-c16 | 3 | 16 | write | defaults | 3/3 | 634 | 620–651 | 18.73 | 26.11 | 35.17 | 0 | 0 | 0 | 0.460 | 3.8 | 10 | 59534/62314 | 0 |
| mixed-3n-c16 | 3 | 16 | mixed | defaults | 3/3 | 704 | 685–839 | 22.77 | 30.49 | 34.61 | 0 | 0 | 0 | 0.303 | 3.3 | 33 | 2902/2902 | 0 |
| read-3n-c16 | 3 | 16 | read | defaults | 3/3 | 792 | 686–812 | 19.54 | 29.50 | 35.22 | 0 | 0 | 0 | 0.301 | 3.3 | 33 | 0/0 | 0 |
| write-1n-c1 | 1 | 1 | write | defaults | 3/3 | 272 | 246–280 | 3.95 | 4.86 | 5.23 | 0 | 0 | 0 | 1.000 | 1.0 | 26 | 10264/10264 | 0 |
| write-1n-c16 | 1 | 16 | write | defaults | 3/3 | 2,174 | 2,160–2,306 | 7.48 | 8.36 | 9.71 | 0 | 0 | 0 | 0.125 | 8.0 | 52 | 60000/89111 | 0 |
| write-1n-c64 **(hit a capacity limit: throughput not valid)** | 1 | 64 | write | defaults | 3/3 | 6,968 | 6,925–7,395 | 7.79 | 9.71 | 14.16 | 0 | 0 | 31425 | 0.031 | 32.0 | 88 | 60000/300000 | 0 |
| write-3n-c1-batch1 | 3 | 1 | write | --max-batch 1 | 3/3 | 93 | 92–96 | 11.06 | 12.17 | 13.07 | 0 | 0 | 0 | 1.001 | 1.0 | 25 | 3644/3644 | 0 |
| write-3n-c1 | 3 | 1 | write | defaults | 3/3 | 96 | 93–97 | 10.83 | 12.15 | 13.31 | 0 | 0 | 0 | 1.001 | 1.0 | 25 | 3689/3689 | 0 |
| write-3n-c16-batch1 | 3 | 16 | write | --max-batch 1 | 3/3 | 300 | 235–326 | 54.01 | 68.86 | 77.35 | 0 | 0 | 0 | 1.000 | 1.0 | 31 | 11117/11117 | 0 |
| write-3n-c16 | 3 | 16 | write | defaults | 3/3 | 686 | 625–880 | 23.91 | 29.90 | 33.33 | 0 | 0 | 0 | 0.239 | 4.2 | 37 | 28796/28796 | 0 |
| write-3n-c4-batch1 | 3 | 4 | write | --max-batch 1 | 3/3 | 154 | 154–159 | 25.82 | 34.92 | 39.23 | 0 | 0 | 0 | 1.000 | 1.0 | 26 | 6079/6079 | 0 |
| write-3n-c4 | 3 | 4 | write | defaults | 3/3 | 181 | 180–214 | 21.18 | 32.13 | 36.08 | 0 | 0 | 0 | 0.804 | 1.2 | 27 | 7424/7424 | 0 |
| write-3n-c64-batch1 | 3 | 64 | write | --max-batch 1 | 3/3 | 335 | 328–350 | 184.59 | 249.62 | 329.68 | 0 | 0 | 0 | 1.000 | 1.0 | 32 | 13363/13363 | 0 |
| write-3n-c64 | 3 | 64 | write | defaults | 3/3 | 2,697 | 2,487–2,819 | 22.86 | 33.01 | 42.72 | 0 | 0 | 0 | 0.062 | 16.2 | 43 | 60000/107647 | 0 |

### Failover under load

#### Failover (failover-3n-c16): 15 leader SIGKILLs over 3 trials

| measure | min | median | max |
|---|---|---|---|
| new leader observed after kill (ms, 5 ms status polling) | 489.8 | 780.9 | 2,069.6 |
| first committed write after kill (ms, client-observed) | 765.7 | 947.0 | 2,100.4 |

Acknowledged writes verified: 59534/62314, missing 0, wrong value 0. Unknown-outcome writes: 0 (later present 0, absent 0). Committed ops/s over the whole fault window (median): 634.


### What the numbers say
- **Group commit (ADR 0015) is the measured optimization.** At 16 clients, 3 nodes: 300 → 686 ops/s (2.3×), p50 54 → 24 ms. At 64 clients: 335 → 2 697 ops/s (8×), p99 330 → 43 ms. With 1 client it changes nothing (93 vs 96 ops/s, within trial noise), as expected, because there is never more than one command to batch. Before group commit the leader did exactly one fsync per command (`leader fsyncs/op` = 1.000). After, it does 0.24 per command at 16 clients and 0.06 at 64.
- **Replication cost:** with 1 client, one node commits in about 4.0 ms (one fsync), three nodes in about 10.8 ms. The leader fsyncs, then sends AppendEntries, the follower fsyncs and replies, and the leader then commits and applies. That is two sequential fsyncs plus loopback round trips. At 16 clients, 1 node gives 2 174 ops/s against 686 for 3 nodes.
- **Logged reads are not cheap:** a GET is a log entry too (ADR 0006), so read-only at 16 clients reaches 792 ops/s, close to writes at 686. ReadIndex reads (v0.7, optional) would remove the fsync from reads. (v0.7 result: see the 2026-12-20-m7 run above.)
- **Fsync dominates:** about 4 ms per `force` on this SSD. Leader CPU stayed at 25–45% of one core in the 3-node runs, so the CPU was not the limit.
- **Failover:**
  - a new leader was observed a median of 781 ms after a leader SIGKILL (election timeout randomized over 10–20 ticks of 50 ms = 500–1 000 ms, plus a vote round and 5 ms status polling), with a worst case of 2.07 s, probably a split vote;
  - clients saw the first committed write a median of 947 ms after the kill;
  - throughput over the whole fault window (5 kills in about 24 s) was 634 ops/s against 686 steady;
  - no write had an unknown final outcome: the client retried in-flight requests with the same request id against the new leader and got their committed result (dedup);
  - 0 acknowledged writes missing out of 59 534 read back.

### Invalid or limited results
- **`write-1n-c64` hit a capacity limit:** every trial reached the 100 000 request-id dedup capacity (`Rejected(DEDUP_LIMIT)` on 31 425 commands across the trials), so its throughput is **not valid** and is not quoted. The limit is a documented safety trade-off: dedup records are never evicted (ADR 0004). It also means a cluster accepts at most 100 000 distinct request ids in its lifetime, which this run hit in about 15 seconds.
- **Variance between trials** is noticeable (e.g. `write-3n-c16` 625–880 ops/s). The machine was a laptop doing other light work, and trials are short. Medians and ranges are reported, never the best trial.
- **Correction to the raw record:** this run's `env.json` (and the `summary.md` generated from it) states "F_FULLFSYNC on macOS via the JDK". That was an unverified assumption in the script; the script has been corrected, and the raw files are left as recorded.
- **Not measured:** Docker or Linux numbers, separate machines or a real network, power-loss durability, long-duration runs (> 10 s windows), recovery time for large logs, snapshot cost at large state sizes, memory growth over time.

## History
- 2026-12-18 to 2026-12-20 (up to v0.5): no benchmarks were run.
- 2026-12-20 (v0.7): ReadIndex vs logged GET run `2026-12-20-m7`. Read-only throughput up about 21–39×; mixed workload regressed (641 → 512 ops/s), reported above. Summary column relabelled to "leader fsyncs per logged command".
