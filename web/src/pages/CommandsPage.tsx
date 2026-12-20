import { useState } from "react";
import { postJson, usePoll } from "../api";

interface Attempt { at: number; body: Record<string, unknown>; status: number; reply: any }

const CLIENT_ID = `web-${Math.random().toString(16).slice(2, 10)}`;

export function CommandsPage() {
  const [op, setOp] = useState("PUT");
  const [key, setKey] = useState("config:checkout_enabled");
  const [value, setValue] = useState("true");
  const [expected, setExpected] = useState("absent");
  const [seq, setSeq] = useState(1);
  const [busy, setBusy] = useState(false);
  const [history, setHistory] = useState<Attempt[]>([]);
  const metrics = usePoll<any>("/api/v1/metrics-summary", 2000);

  async function send(body: Record<string, unknown>) {
    setBusy(true);
    try {
      const r = await postJson("/api/v1/commands", body);
      setHistory((h) => [{ at: Date.now(), body, status: r.status, reply: r.body }, ...h].slice(0, 30));
    } catch {
      setHistory((h) => [{ at: Date.now(), body, status: 0, reply: { outcome: "GATEWAY_UNREACHABLE", message: "no HTTP answer: outcome unknown" } }, ...h]);
    } finally {
      setBusy(false);
    }
  }

  function submit(e: React.FormEvent) {
    e.preventDefault();
    const body: Record<string, unknown> = { op, key, clientId: CLIENT_ID, requestId: seq };
    if (op === "PUT" || op === "CAS") body.value = value;
    if (op === "CAS") {
      if (expected.trim() === "absent") body.expectAbsent = true;
      else body.expectedVersion = Number(expected);
    }
    setSeq(seq + 1);
    send(body);
  }

  const last = history[0];
  const m = metrics.data;
  return (
    <section>
      <h1>Commands</h1>
      <p className="lede">Real commands against the cluster. Writes are committed by a majority and applied before they succeed. A GET is served only after a majority confirms the leader is still current and its state includes every earlier committed write (ReadIndex), so a successful read is never stale.</p>
      <div className="two">
        <form className="card form" onSubmit={submit}>
          <label>Operation
            <select value={op} onChange={(e) => setOp(e.target.value)}>
              <option>PUT</option><option>GET</option><option>DELETE</option><option>CAS</option>
            </select>
          </label>
          <label>Key<input value={key} onChange={(e) => setKey(e.target.value)} spellCheck={false} /></label>
          {(op === "PUT" || op === "CAS") && <label>Value<input value={value} onChange={(e) => setValue(e.target.value)} /></label>}
          {op === "CAS" && (
            <label>Expected version<input value={expected} onChange={(e) => setExpected(e.target.value)} placeholder='a version number, or "absent"' /></label>
          )}
          <p className="note">Request id <code>{CLIENT_ID}/{seq}</code>. Each new command gets a fresh id; a retry reuses the old one.</p>
          <div className="row">
            <button type="submit" disabled={busy}>Send</button>
            <button type="button" className="secondary" disabled={busy || !last} onClick={() => last && send(last.body)}
              title="Send the previous command again with the same clientId and requestId">
              Retry last request (same id)
            </button>
          </div>
        </form>
        <div className="card">
          <h2>Last reply</h2>
          {!last && <p className="note">Nothing sent yet. Try a PUT, then a retry of it: the version stays the same.</p>}
          {last && <Reply a={last} />}
        </div>
      </div>
      <h2>Gateway-observed metrics</h2>
      <p className="note">Only commands sent through this gateway in the last {m?.windowSeconds ?? 60} s. The CLI and other clients are not counted.</p>
      <div className="stats">
        <div><b>{m ? m.opsPerSecond10s.toFixed(1) : "–"}</b><span>ops/s (10 s)</span></div>
        <div><b>{m?.committedLatencyMs?.p50 ?? "–"}</b><span>p50 ms</span></div>
        <div><b>{m?.committedLatencyMs?.p95 ?? "–"}</b><span>p95 ms</span></div>
        <div><b>{m?.committedLatencyMs?.p99 ?? "–"}</b><span>p99 ms</span></div>
        <div><b>{m?.countsInWindow?.COMMITTED ?? 0}</b><span>committed</span></div>
        <div><b>{m?.countsInWindow?.UNKNOWN ?? 0}</b><span>unknown</span></div>
        <div><b>{(m?.countsInWindow?.NOT_EXECUTED ?? 0) + (m?.countsInWindow?.RATE_LIMITED ?? 0)}</b><span>not executed</span></div>
      </div>
      <h2>History</h2>
      <table className="table">
        <thead><tr><th>request</th><th>command</th><th>HTTP</th><th>outcome</th><th>result</th><th>log index</th><th>node</th><th>latency</th></tr></thead>
        <tbody>
          {history.map((a, i) => (
            <tr key={i} className={`o-${String(a.reply?.outcome ?? "").toLowerCase()}`}>
              <td><code>{String(a.body.clientId)}/{String(a.body.requestId)}</code></td>
              <td>{String(a.body.op)} {String(a.body.key)}</td>
              <td>{a.status || "–"}</td>
              <td>{a.reply?.outcome}</td>
              <td>{a.reply?.result?.text ?? a.reply?.message ?? a.reply?.error}</td>
              <td>{a.reply?.logIndex ?? "–"}</td>
              <td>{a.reply?.node ?? "–"}</td>
              <td>{a.reply?.latencyMs != null ? `${a.reply.latencyMs.toFixed(1)} ms` : "–"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}

function Reply({ a }: { a: Attempt }) {
  const o = a.reply?.outcome;
  const explain: Record<string, string> = {
    COMMITTED: a.status === 409 ? "Committed, but this request id was already used with a different payload, so nothing changed." : "Committed by a majority and applied.",
    UNKNOWN: "Outcome unknown: the command may or may not have taken effect. Retry with the same request id to find out. That is safe: a retry never applies it twice.",
    NOT_EXECUTED: "Definitively not executed. No node accepted it into its log.",
    RATE_LIMITED: "Demo rate limit. Nothing was sent to the cluster.",
    GATEWAY_UNREACHABLE: "The gateway did not answer, so the outcome is unknown.",
  };
  return (
    <div className={`reply o-${String(o ?? "invalid").toLowerCase()}`}>
      <p className="big">{o ?? `HTTP ${a.status}`}</p>
      <p>{explain[o] ?? a.reply?.error}</p>
      {a.reply?.result && <p><code>{a.reply.result.text}</code></p>}
      {a.reply?.logIndex != null && <p className="note">log index {a.reply.logIndex}, via {a.reply.node}, {a.reply.latencyMs.toFixed(1)} ms</p>}
    </div>
  );
}
