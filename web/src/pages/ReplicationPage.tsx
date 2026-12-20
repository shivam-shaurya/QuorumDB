import { usePoll, type Cluster, type LogSlice } from "../api";

function NodeLog({ id }: { id: string }) {
  const { data, error } = usePoll<LogSlice>(`/api/v1/nodes/${id}/log?limit=30`, 1500);
  return (
    <article className="card log" aria-label={`log of ${id}`}>
      <header>
        <h3>{id}</h3>
        {data && <span className="note">commit {data.commitIndex} · applied {data.lastApplied} · last {data.lastIndex}</span>}
      </header>
      {error && <p className="bad">{error}{data ? " (showing last answer)" : ""}</p>}
      {data && (
        <table className="mini">
          <thead><tr><th>#</th><th>term</th><th>type</th><th>key</th><th>state</th></tr></thead>
          <tbody>
            {data.entries.map((e) => (
              <tr key={e.index} className={`st-${e.state}`} title={e.request ? `request ${e.request}, ${e.valueBytes} value bytes` : undefined}>
                <td>{e.index}</td>
                <td><span className={`term t${e.term % 6}`}>{e.term}</span></td>
                <td>{e.type}</td>
                <td className="key">{e.key ?? ""}</td>
                <td>{e.state}</td>
              </tr>
            ))}
            {data.snapshotIndex > 0 && (
              <tr className="boundary"><td colSpan={5}>entries ≤ {data.snapshotIndex} compacted into a snapshot (term {data.snapshotTerm})</td></tr>
            )}
          </tbody>
        </table>
      )}
    </article>
  );
}

export function ReplicationPage({ cluster }: { cluster: Cluster | null }) {
  return (
    <section>
      <h1>Replication</h1>
      <p className="lede">Each column is one node's own log, read from that node's disk. <em>appended</em> means durably in the log but not known committed by
        that node; <em>committed</em> and <em>applied</em> use that node's own indices, which can lag the cluster. Values are never shown.</p>
      <div className="grid3">{cluster?.nodes.map((n) => <NodeLog key={n.id} id={n.id} />)}</div>
      <p className="note">Hover over an entry to see its request id. Term colours make divergence visible: after a partition heals, an old leader's
        uncommitted entries are replaced by the new leader's (see the TRUNCATE event).</p>
    </section>
  );
}
