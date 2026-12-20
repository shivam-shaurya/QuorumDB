import { fmtAge, fmtBytes, usePoll } from "../api";

export function StoragePage() {
  const { data, error } = usePoll<any>("/api/v1/storage", 2000);
  const nodes: any[] = data?.nodes ?? [];
  const row = (label: string, f: (n: any) => string | number | undefined) => (
    <tr><th scope="row">{label}</th>{nodes.map((n) => <td key={n.id}>{n.disk ? f(n) ?? "–" : "–"}</td>)}</tr>
  );
  return (
    <section>
      <h1>Storage</h1>
      <p className="lede">Each node writes its own checksummed append-only log, plus an atomic snapshot that replaces the compacted prefix. It is not an LSM tree.</p>
      {error && <p className="bad">{error}</p>}
      <table className="table storage">
        <thead><tr><th />{nodes.map((n) => <th key={n.id}>{n.id} <span className="note">{n.reachable ? fmtAge(n.ageMs) : "unreachable"}</span></th>)}</tr></thead>
        <tbody>
          <tr className="group"><th colSpan={nodes.length + 1}>On disk</th></tr>
          {row("raft.log size", (n) => fmtBytes(n.disk.logBytes))}
          {row("log holds indices", (n) => (n.disk.lastIndex >= n.disk.logFirstIndex ? `${n.disk.logFirstIndex}–${n.disk.lastIndex}` : "empty"))}
          {row("snapshot index / term", (n) => (n.disk.snapshotIndex ? `${n.disk.snapshotIndex} / ${n.disk.snapshotTerm}` : "none"))}
          {row("snapshot size", (n) => (n.disk.snapshotIndex ? fmtBytes(n.disk.snapshotBytes) : "–"))}
          <tr className="group"><th colSpan={nodes.length + 1}>Durability I/O (since process start)</th></tr>
          {row("log appends", (n) => n.io.logAppends)}
          {row("fsyncs (raft.log)", (n) => n.io.fsyncs)}
          {row("fsync avg / max", (n) => `${(n.io.fsyncAvgMicros / 1000).toFixed(2)} / ${(n.io.fsyncMaxMicros / 1000).toFixed(2)} ms`)}
          {row("hard-state writes", (n) => n.io.hardStateWrites)}
          <tr className="group"><th colSpan={nodes.length + 1}>Recovery and compaction</th></tr>
          {row("entries recovered on open", (n) => n.lifecycle.recoveredEntries)}
          {row("torn tail discarded", (n) => fmtBytes(n.lifecycle.recoveryTruncatedBytes))}
          {row("open time", (n) => `${n.lifecycle.openMillis} ms`)}
          {row("snapshots taken / installed", (n) => `${n.lifecycle.snapshotsTaken} / ${n.lifecycle.snapshotsInstalled}`)}
          {row("snapshot every", (n) => `${n.lifecycle.snapshotEvery} entries`)}
          {row("conflict truncations", (n) => `${n.lifecycle.truncations} (${n.lifecycle.truncatedEntries} entries)`)}
          <tr className="group"><th colSpan={nodes.length + 1}>In memory (materialized state, rebuilt from snapshot + log)</th></tr>
          {row("keys", (n) => n.memory.keys)}
          {row("dedup records", (n) => n.memory.dedupEntries)}
        </tbody>
      </table>
      <p className="note">{data?.note} fsync timings are measured inside the node around FileChannel.force; on Docker Desktop they reflect the VM's disk, not the host's.</p>
    </section>
  );
}
