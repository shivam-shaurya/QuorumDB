# Understanding QuorumDB: from basics to advanced

This guide explains what QuorumDB does, why each piece exists, and how it maps to systems used in production. Read it top to bottom: each level builds on the previous one. Commands use the cluster CLI `$Q` from the README; version numbers in example outputs are illustrative. Code pointers are given so you can check every claim in the source. The "Interview angle" lines are questions this design lets you answer from experience.

---

## Level 0 — The real-world problem

Imagine an online shop with 200 service instances. They all need to agree on a few small facts:
- **Feature flags:** is the new checkout enabled? (`config:checkout_enabled = true`)
- **Configuration:** what is the payment timeout, and which database is the primary?
- **Coordination:** only one instance may run the nightly billing job.
- **Counters with consequences:** we have 10 units of an item and must not sell 11.

This data is tiny (kilobytes to megabytes), but it is the most critical data in the company. If two instances disagree on which database is primary, both write to different databases ("split brain"). If an acknowledged flag change is lost after a crash, half the fleet runs old behaviour without anyone knowing.

Production systems built for exactly this:

| System | Used by | Role |
|---|---|---|
| etcd | Kubernetes (all cluster state), many platforms | Raft-replicated KV store |
| ZooKeeper | Kafka (before KRaft), Hadoop, HBase | ZAB-replicated coordination service |
| Consul | Service discovery and config | Raft-replicated KV + catalog |
| Kafka KRaft, CockroachDB, TiKV | Metadata and data ranges | Raft inside larger databases |

QuorumDB is a from-scratch store of this kind: small data, strong guarantees, three nodes, tolerates one failure.

---

## Level 1 — A key-value store on one machine

**Operations** ([Command.java](../kv/src/main/java/io/quorumdb/kv/Command.java), [KvStateMachine.java](../kv/src/main/java/io/quorumdb/kv/KvStateMachine.java)):
- `PUT key value`, `GET key`, `DELETE key`;
- `CAS key expected value`: compare-and-set. Write only if the key is currently at version `expected`, or absent.

**Versions.** Every key carries the log index of its last write as its version. Versions only go up, so they never repeat, even after a delete and re-create. That avoids the **ABA problem**: "I saw version 5, something changed it and changed it back, and I still think it is unchanged".

**Scenario: two admins edit the same flag.**
```sh
$Q get config:payment_timeout_ms                       # FOUND version=5 value=3000
# Admin A and admin B both read version 5.
$Q --client-id A --request-id 1 cas config:payment_timeout_ms 5 4000   # WRITTEN version=9
$Q --client-id B --request-id 1 cas config:payment_timeout_ms 5 2500   # CAS_MISMATCH current=9
```
B is told that someone changed the value first. B re-reads and decides. Nobody's edit is silently lost. This is **optimistic concurrency control**; etcd transactions and Kubernetes `resourceVersion` work the same way.

**Scenario: don't oversell.** Read `inventory:sku42` (value 10, version 12), then `cas inventory:sku42 12 9`. If another buyer got there first you get `CAS_MISMATCH`, so you re-read and retry. A read-modify-write loop over CAS is safe with any number of concurrent buyers.

> Interview angle: why CAS instead of a lock? A lock needs the holder to stay alive and release it. CAS needs no holder and survives client crashes.

---

## Level 2 — Durability: surviving a crash

An acknowledgement is a promise. If the process dies one microsecond after replying "written", the write must still be there after a restart.

**Write-ahead log** ([DurableLog.java](../storage/src/main/java/io/quorumdb/storage/DurableLog.java), ADR 0003):
1. Encode the command as a record: length, header checksum, payload, checksum.
2. Append it to the log file.
3. Call `FileChannel.force(true)` (fsync), which forces the operating system to put the bytes on the disk itself.
4. Only then apply the command to the in-memory map, then reply.

**Why fsync matters:** `write()` returns once the data is in the OS page cache. Without fsync, a power cut can lose data that was acknowledged. Fsync is slow: about 4 ms on the benchmark laptop. That single number shapes all the performance work in Level 8.

**Recovery** ([Recovery.java](../storage/src/main/java/io/quorumdb/storage/Recovery.java)): on start, read the log from the beginning and re-apply every record.
- An **incomplete last record** (a torn write during a crash) was never acknowledged, so it is safely cut off.
- A **corrupted complete record in the middle** means the disk is lying. QuorumDB refuses to start (**fail closed**) instead of silently dropping acknowledged data.

**State machine determinism:** applying the same log in the same order must always give the same state. No clocks, no randomness, no hash-map iteration order inside `apply`. That is what lets replicas (Level 4) and recovery agree.

**Directory lock** ([DirectoryLock.java](../storage/src/main/java/io/quorumdb/storage/DirectoryLock.java)): two processes on the same data directory would interleave writes and corrupt the log, so the second one refuses to start.

Evidence: `ProcessCrashTest` really `kill -9`s a writer process and checks that every acknowledged write survives.

> Interview angle: what is the difference between a torn tail and mid-log corruption, and why are they treated differently?

---

## Level 3 — Idempotent retries: the unknown outcome

A client sends `PUT`, then the network drops the reply. Did the write happen? **The client cannot know.** This is the most important fact in distributed systems: after a timeout, the outcome is **unknown**, not "failed".

If the client simply retries a non-idempotent command, it could apply twice. "Reserve 1 unit" twice sells two units.

**QuorumDB's answer** (ADR 0004): every command carries `(clientId, requestId)`. The state machine remembers the result of each id, plus a SHA-256 fingerprint of the payload.
- Same id, same payload → returns the **original** result without re-executing it.
- Same id, different payload → `REQUEST_CONFLICT` (a client bug).

```sh
$Q --client-id shop-7 --request-id 41 put config:checkout_enabled true   # WRITTEN version=20
# reply lost; retry with the SAME id
$Q --client-id shop-7 --request-id 41 put config:checkout_enabled true   # WRITTEN version=20 (not 21)
```
The dedup table is part of the replicated state and of snapshots, so it survives restarts and failover.

The CLI makes the distinction explicit. Exit code `0` means committed, `1` means definitely not executed, and `3` means unknown: retry with the same id.

**Limitation:** the table never shrinks (100 000 ids per cluster lifetime). Real systems use client sessions with expiry. This is listed as future work, and it is a good interview discussion.

> Interview angle: "exactly once" over a network is only achievable as at-most-once execution plus retries with deduplication. Where does that break? (Dedup state lost or expired, or a client that changes the payload on retry.)

---

## Level 4 — Why one machine is not enough: replication

One node means the disk dying or the machine rebooting takes the service down. Copy the log to three machines, then:
- any **majority (2 of 3)** can make progress, so **one** failure is tolerated;
- every two majorities overlap in at least one node, and that overlap is what prevents two different "truths".

The hard part is agreeing on **one order** of commands while machines crash and messages get lost, duplicated or delayed. That is **consensus**, and QuorumDB implements **Raft** ([RaftNode.java](../raft-core/src/main/java/io/quorumdb/raft/RaftNode.java)).

### Raft in five ideas
1. **Terms:** time is divided into numbered terms, each with at most one leader. Any message from a higher term makes a node step down. The term and vote are fsynced before the node answers (ADR 0008), so a restarted node cannot vote twice in one term.
2. **Elections:** a follower that hears nothing for a random 500–1 000 ms (10–20 ticks of 50 ms) becomes a candidate and asks for votes. A node votes only for a candidate whose log is at least as up to date as its own, so a leader always has every committed entry (**Leader Completeness**).
3. **Log replication:** the leader appends client commands to its log and sends them (AppendEntries) to followers, which check that the previous entry matches before accepting. On a mismatch the leader walks back and overwrites the follower's conflicting entries.
4. **Commit:** an entry is committed once it is stored durably on a majority **and** it belongs to the leader's current term. The second condition fixes the famous **Figure 8** problem from the Raft paper, where an entry from an old term reaches a majority and is still overwritten later. QuorumDB has a scripted test of that exact scenario.
5. **Apply and reply:** committed entries are applied in order on every node. The leader replies to the client only after commit **and** apply. A new leader first commits an empty **no-op** entry from its own term, to learn what is committed.

### Single-threaded core
`RaftNode` has no threads, sockets or clocks. Time advances only through `tick()`, and messages arrive through `handle()` (ADR 0007). In production, the node's event loop ([NodeServer.java](../node/src/main/java/io/quorumdb/node/NodeServer.java)) owns it. In tests, a **deterministic simulator** owns it ([Simulation.java](../raft-core/src/test/java/io/quorumdb/raft/Simulation.java)): it drops, duplicates, delays and reorders messages, partitions the network and crashes nodes, all from a seed. A failing seed replays exactly. After every simulated step it checks the safety properties: one leader per term, committed entries never change, and all nodes apply the same commands.

> Interview angle: why must a candidate's log be "at least as up to date"? Why can't a leader commit an old-term entry just by counting replicas?

---

## Level 5 — Failures you can watch

The fault lab (console → Experiments, or `scripts/lab-smoke.sh`) runs real faults against real processes:

| Experiment | What happens | What it proves |
|---|---|---|
| Leader failover | SIGKILL the leader | New leader in about 0.5–1 s; acknowledged writes survive; retries with the same id return original results |
| Majority loss | Kill 2 of 3 | Writes **do not** succeed (reported as unknown, never "not written"); availability is given up to stay consistent (CAP: CP) |
| Isolated old leader | Cut the leader off from peers | It may still *think* it is leader, but it cannot commit or serve reads; the majority side elects a new leader |
| Snapshot catch-up | A follower misses many writes while the log is compacted | It receives a snapshot (Level 6) and catches up |
| Concurrent CAS | Many clients CAS the same version | Exactly one wins |
| Full restart | Kill all three, restart on the same disks | Data and dedup results are intact |

Faults are real process kills done by a small supervisor inside each container. The partition is an in-node switch: it is application-level, not a real network cut. The web side has no Docker socket and no shell access (ADR 0014, SECURITY.md).

---

## Level 6 — Snapshots: the log cannot grow forever

A log of every command ever means unbounded disk and ever slower restarts. Periodically each node:
1. serializes its whole state (values, versions, dedup table, last applied index) to a file, with fsync and an atomic rename;
2. drops the log entries the snapshot covers (**compaction**).

A follower so far behind that the leader no longer has the entries it needs receives the snapshot in checksummed chunks (**InstallSnapshot**, ADR 0013). Restart loads the snapshot and then replays only the tail.

Crash safety matters at every step. `SnapshotStorageTest` crashes the save sequence at every point and checks that recovery always finds either the old state or the new one, never a mix.

---

## Level 7 — Reads that are never stale

The trap: a leader that was cut off may still believe it is leader while a new leader has accepted newer writes. If it answers reads from memory, it returns **stale data**, for example an old primary-database address.

QuorumDB has implemented two correct strategies:
1. **Logged reads** (v0.1–v0.6, ADR 0006): treat GET like a write and put it through the log. Correct, but every read pays a replicated fsync (about 600–800 reads/s).
2. **ReadIndex** (v0.7, default, ADR 0016): the leader
   - makes sure its own-term no-op is committed (otherwise it does not know the latest commit point and falls back to a logged read);
   - records `readIndex = commitIndex`;
   - sends one heartbeat round and waits for a majority to answer **messages sent after the read arrived**, which proves no newer leader existed at that moment;
   - waits until it has applied up to `readIndex`, then answers from memory. No disk write.

   The result was about 23 600 reads/s at 16 clients, around 39× more.

What QuorumDB deliberately does **not** do is **lease reads** (skip the heartbeat while "my lease hasn't expired"). They are faster but depend on clocks running at similar speeds. A paused JVM (GC, VM migration) can serve stale data. etcd offers both modes; QuorumDB chose correctness without clock assumptions.

**How it is tested:**
- The simulator issues reads on random nodes, including cut-off old leaders, and fails the run if a confirmed read is older than something already committed.
- **Mutation testing:** each safety check was deliberately removed. Two of the removals were caught by the simulator (164 and 270 failing seeds). The third was caught only by a hand-written unit test, which revealed a blind spot in the simulator (it drops messages across partitions rather than delaying them).

> Interview angle: walk through why a deposed leader cannot complete a ReadIndex read. (Its majority of acknowledgements must overlap the majority that elected the new leader, and that overlapping node answers with a higher term.)

---

## Level 8 — Performance: measure, then fix the bottleneck

The benchmarks ([BENCHMARKS.md](BENCHMARKS.md), raw JSON in `benchmarks/results/`) run real node processes with closed-loop clients, then verify that every acknowledged write is really there.

**What was measured:** writes were stuck around 300 ops/s no matter how many clients were added. The leader did one ~4 ms fsync per command, all in sequence.

**Fix: group commit** (ADR 0015). Commands that arrive during one event-loop iteration are appended together with **one** fsync. At 64 clients, throughput went from 335 to 2 697 ops/s and p99 from 330 to 43 ms. The durability guarantee is unchanged, because every command is still on disk before it counts toward the majority. PostgreSQL, MySQL and Kafka all use the same idea.

**An honest regression:** with ReadIndex, a 50/50 read/write mix got slower (641 → 512 ops/s). Reads now force an extra replication round instead of riding along with the write batch. This is measured, explained and left documented rather than hidden. The likely fix (heartbeats outside the one-message-in-flight flow control) changes replication behaviour, so it needs its own design record.

**Failover numbers:** a new leader appears a median of 781 ms after the old one is killed. The election timeout is 500–1 000 ms, which trades faster failover against false elections on a slow network.

---

## Level 9 — Testing a distributed system

Unit tests are not enough, because the bugs live in interleavings. QuorumDB layers its evidence:
1. **Unit tests** for each component: log, state machine, Raft message handling.
2. **Deterministic simulation:** thousands of seeded random fault schedules, with safety checked after every step (the FoundationDB and TigerBeetle approach). A sweep of 11 009 runs passes.
3. **Crash-point tests:** crash at every step of a write or snapshot sequence.
4. **Real processes:** `ClusterProcessTest` starts real node JVMs, kills them, partitions them and restarts them.
5. **Linearizability checking** ([LinearizabilityChecker.java](../client/src/main/java/io/quorumdb/client/check/LinearizabilityChecker.java)): records each client operation with start and end times and searches for a valid sequential order (Wing–Gong algorithm, like Jepsen's Knossos). A stale read or a lost write makes the history impossible.
6. **Mutation testing** of safety rules: remove a check, then confirm the tests catch it. A rule no test catches is a rule that isn't really tested.
7. **CI:** build, the browser end-to-end tests and the full Docker Compose fault lab run on every push.

None of this is a formal proof. TLA+ or similar would be the next level of rigour.

---

## Level 10 — Advanced: what production systems add

These are known gaps, each a real design topic:

| Gap | Why it matters | How production systems solve it |
|---|---|---|
| Locks with TTL / leases | A crashed lock holder would hold `lock:billing` forever, because QuorumDB keys never expire | etcd leases with keep-alive; ZooKeeper ephemeral nodes tied to sessions |
| Fencing tokens | A paused old lock holder can wake up and act | Use a monotonically increasing number on every action. QuorumDB versions already have that property: the version returned by a successful CAS can serve as the token |
| Watches | Services poll for flag changes | etcd watch streams by revision; ZooKeeper watches |
| Membership changes | The cluster is fixed at 3 nodes | Raft joint consensus or single-server changes |
| Dedup expiry | 100 000-id lifetime cap | Client sessions with leases and expiry |
| Pipelined, async fsync | The fsync blocks the event loop | Overlapping disk writes with network sends (etcd, TiKV) |
| Follower reads | The leader serves all reads | A follower asks the leader for a read index, then serves locally |
| Multi-AZ, TLS, auth | Single host, no encryption | Spread across zones, mutual TLS, role-based access |

**Scenario: leader election for a cron job, and its limits.**
```sh
$Q --client-id worker-a --request-id 1 cas lock:nightly-billing absent worker-a   # WRITTEN version=31 → A runs the job
$Q --client-id worker-b --request-id 1 cas lock:nightly-billing absent worker-b   # CAS_MISMATCH current=31 → B stands by
```
This works while A is healthy. If A crashes, the lock is stuck until someone deletes it, and `delete` is unconditional, so B could delete a lock A still holds. Explaining why etcd adds **leases** and why systems pass **fencing tokens** (version 31 here) to the resources they protect is a strong interview answer.

---

## A 5-minute demo script

1. `docker compose up -d --build`, then open http://127.0.0.1:8080. On the Cluster page, point out the leader, the term and the commit index.
2. On the Commands page, PUT `config:checkout_enabled=true`. Press "retry with same id": the version is unchanged (idempotency).
3. On the Experiments page, run **Leader failover**. Watch the term increase and a new leader appear, while the acknowledged value survives.
4. Run **Isolated old leader**. The old leader still reports LEADER in its old term, but it cannot commit or serve reads. Explain ReadIndex.
5. Run **Concurrent CAS**: exactly one winner.
6. On the Benchmarks page, show group commit (fsync amortization) and the honest mixed-workload regression.

## Where to read next
- [ARCHITECTURE.md](ARCHITECTURE.md): current design, failure contract, dated build history.
- [ADRs](adr/): one decision per file, with the alternatives considered.
- In the Raft paper (Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm"), Figure 2 is the core rules, used directly in `RaftNode`. In Ongaro's dissertation, §6.4 covers ReadIndex.
- Kleppmann, *Designing Data-Intensive Applications*: chapters 5, 7 and 9.
