// HISTORICAL results copied from benchmarks/results/2026-12-20-m6/ and -m7/summary.md (medians of 3 trials). Not live data.
const RUN = "2026-12-20, Apple M5 laptop (10 cores, macOS 27.2, APFS), JDK 25, three node JVMs on localhost";
const ROWS: [string, string, string, string, string][] = [
  ["3 nodes, 1 client, write", "96", "10.8", "13.3", "one command at a time: leader fsync, then follower fsync"],
  ["3 nodes, 16 clients, write, group commit off", "300", "54.0", "77.4", "one fsync per command on the leader"],
  ["3 nodes, 16 clients, write", "686", "23.9", "33.3", "group commit: mean batch 4.2"],
  ["3 nodes, 64 clients, write, group commit off", "335", "184.6", "329.7", ""],
  ["3 nodes, 64 clients, write", "2,697", "22.9", "42.7", "mean batch 16.2"],
  ["3 nodes, 16 clients, logged GET only", "792", "19.5", "35.2", "v0.6 run: reads went through the log too"],
  ["v0.7 run: 3 nodes, 16 clients, ReadIndex GET only", "23,597", "0.62", "1.60", "same session, logged GET: 600 ops/s"],
  ["v0.7 run: 3 nodes, 64 clients, ReadIndex GET only", "48,592", "1.17", "3.94", "same session, logged GET: 2,360 ops/s"],
  ["v0.7 run: 3 nodes, 16 clients, mixed (ReadIndex)", "512", "31.1", "48.1", "slower than logged (641): see BENCHMARKS.md"],
  ["1 node, 1 client, write", "272", "4.0", "5.2", "no replication: one fsync"],
  ["1 node, 16 clients, write", "2,174", "7.5", "9.7", ""],
];

export function BenchmarksPage() {
  return (
    <section>
      <h1>Benchmarks</h1>
      <p className="callout warn">Historical results, not live: recorded {RUN}. Raw JSON per trial is in <code>benchmarks/results/2026-12-20-m6/</code> and <code>2026-12-20-m7/</code>;
        rerun with <code>scripts/bench.sh</code>. Live, gateway-observed numbers are on the Commands page.</p>
      <table className="table">
        <thead><tr><th>scenario</th><th>committed ops/s</th><th>p50 ms</th><th>p99 ms</th><th>note</th></tr></thead>
        <tbody>{ROWS.map((r) => <tr key={r[0]}>{r.map((c, i) => <td key={i}>{c}</td>)}</tr>)}</tbody>
      </table>
      <h2>Failover under load</h2>
      <p className="lede">15 leader SIGKILLs at 16 clients: a new leader was observed after 490–2,070 ms (median 781 ms) and the first write committed
        again 766–2,100 ms after the kill (median 947 ms). Every acknowledged write that was read back was present: 0 missing out of 59,534 checked.</p>
      <p className="note">Closed-loop clients on the same machine as the nodes; numbers depend heavily on the disk's fsync latency (about 4 ms here)
        and say nothing about other hardware or networks. A 1-node, 64-client run hit the 100 000 request-id dedup limit and is excluded.</p>
    </section>
  );
}

export function ArchitecturePage() {
  return (
    <section className="prose">
      <h1>Architecture</h1>
      <p>QuorumDB is a fixed three-node key-value store written from scratch in Java: its own checksummed log, crash recovery, snapshots,
        a deterministic state machine and Raft consensus. There is no Redis, RocksDB, etcd or Raft library underneath.</p>
      <h2>Pieces</h2>
      <ul>
        <li><b>Nodes</b>: one JVM process each, with a private data directory. A single event-loop thread owns Raft, the KV map and the waiting clients. Peers talk gRPC.</li>
        <li><b>Supervisor</b>: PID 1 in each node container. It can SIGKILL and restart its node, and nothing else. This is what the experiments use instead of a Docker socket.</li>
        <li><b>Gateway</b>: REST and this console. It routes commands through the same client as the CLI and reports exactly what the cluster replied. It holds no data and decides nothing, but it is a single point of failure for the demo.</li>
      </ul>
      <h2>What it guarantees</h2>
      <ul>
        <li>A success is sent only after a current-term majority has stored the command and it has been applied.</li>
        <li>Reads use ReadIndex: the leader confirms with a majority that it is still the leader, then answers from state that includes every write committed before the read. No log entry, no clock-based lease, never stale.</li>
        <li>Retrying with the same request id applies a command at most once and returns the original result, even across restarts and snapshots.</li>
        <li>A timeout is reported as an unknown outcome, never as "not written".</li>
      </ul>
      <h2>What it does not claim</h2>
      <ul>
        <li>No formal proof, no universal exactly-once delivery, no tolerance of disk loss, and no multi-host or multi-zone resilience (all containers share one machine).</li>
        <li>Two of three nodes must be reachable for anything to commit.</li>
      </ul>
      <p className="note">The full design, with diagrams, decisions (ADRs) and test evidence, is in <code>docs/ARCHITECTURE.md</code> in the repository.</p>
    </section>
  );
}
