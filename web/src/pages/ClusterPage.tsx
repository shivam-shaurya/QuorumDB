import { fmtAge, fmtTime, useEvents, type Cluster, type NodeView } from "../api";

function NodeCard({ n }: { n: NodeView }) {
  const role = !n.reachable ? (n.process && !n.process.running ? "STOPPED" : "UNREACHABLE") : n.role ?? "UNKNOWN";
  return (
    <article className={`card node role-${role.toLowerCase()}`} aria-label={`node ${n.id}`}>
      <header>
        <h3>{n.id}</h3>
        <span className={`badge ${role.toLowerCase()}`}>{role}</span>
        {n.isolated && n.reachable && <span className="badge isolated">ISOLATED</span>}
      </header>
      <dl className="kv">
        <dt>term</dt><dd>{n.term ?? "–"}</dd>
        <dt>last index</dt><dd>{n.lastIndex ?? "–"}</dd>
        <dt>commit index</dt><dd>{n.commitIndex ?? "–"}</dd>
        <dt>last applied</dt><dd>{n.lastApplied ?? "–"}</dd>
        <dt>snapshot index</dt><dd>{n.snapshotIndex ?? "–"}</dd>
        <dt>leader hint</dt><dd>{n.leaderHint ?? "–"}</dd>
        <dt>pending</dt><dd>{n.pendingRequests ?? "–"}</dd>
        <dt>process</dt>
        <dd>{n.process ? `${n.process.state.toLowerCase().replaceAll("_", " ")}${n.process.restarts ? `, ${n.process.restarts} auto-restart(s)` : ""}` : "no supervisor"}</dd>
      </dl>
      {n.progress && n.progress.length > 0 && (
        <table className="mini">
          <caption>replication progress (leader's view)</caption>
          <thead><tr><th>peer</th><th>match</th><th>next</th><th>lag</th></tr></thead>
          <tbody>
            {n.progress.map((p) => (
              <tr key={p.id}><td>{p.id}</td><td>{p.matchIndex}</td><td>{p.nextIndex}</td><td>{(n.lastIndex ?? 0) - p.matchIndex}</td></tr>
            ))}
          </tbody>
        </table>
      )}
      <footer className={n.stale ? "stale" : ""}>
        {n.reachable ? `observed ${fmtAge(n.ageMs)}` : `last answer ${fmtAge(n.ageMs)}: ${n.error ?? "unreachable"}`}
        {n.stale && n.reachable === false && n.term != null && " (values above are stale)"}
      </footer>
    </article>
  );
}

export function ClusterPage({ cluster }: { cluster: { data: Cluster | null; error: string | null } }) {
  const events = useEvents();
  const c = cluster.data;
  return (
    <section>
      <h1>Cluster</h1>
      <p className="lede">Three independent JVM processes, each with its own disk, running Raft over gRPC. Every number below is what that node itself reported.</p>
      {c?.reportedLeaders && c.reportedLeaders.length > 1 && (
        <p className="callout warn">
          More than one node reports LEADER: {c.reportedLeaders.map((l) => `${l.id} in term ${l.term}`).join(", ")}. During a partition an old
          leader keeps its belief in an older term, but it cannot commit anything. Only the highest term can.
        </p>
      )}
      <div className="grid3">{c?.nodes.map((n) => <NodeCard key={n.id} n={n} />)}</div>
      <p className="note">{c?.note}</p>
      <h2>Events</h2>
      <p className="note">Role changes, snapshots, truncations and restarts reported by the nodes, plus what the gateway itself observed. Newest received first (node clocks and poll timing can make times interleave).</p>
      <ol className="events" aria-live="polite">
        {[...events].reverse().slice(0, 80).map((e) => (
          <li key={e.seq} className={`src-${e.source}`}>
            <time>{fmtTime(e.timeMs)}</time>
            <span className="who">{e.node}</span>
            <span className="type">{e.type}</span>
            <span className="msg">{e.message}</span>
          </li>
        ))}
        {events.length === 0 && <li className="empty">No events yet.</li>}
      </ol>
    </section>
  );
}
