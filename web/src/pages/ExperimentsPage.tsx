import { useEffect, useState } from "react";
import { getJson, postJson, usePoll, fmtTime, type Run, type Scenario } from "../api";

export function ExperimentsPage() {
  const catalog = usePoll<{ enabled: boolean; scenarios: Scenario[]; note: string }>("/api/v1/demo/scenarios", 10000);
  const runs = usePoll<{ runs: Run[] }>("/api/v1/demo/runs", 1500);
  const [token, setToken] = useState("");
  const [selected, setSelected] = useState<string | null>(null);
  const [run, setRun] = useState<Run | null>(null);
  const [message, setMessage] = useState<string | null>(null);

  useEffect(() => {
    if (!selected) return;
    let alive = true;
    const tick = async () => {
      try { const r = await getJson<Run>(`/api/v1/demo/runs/${selected}`); if (alive) setRun(r); } catch { /* keep last */ }
    };
    tick();
    const t = setInterval(tick, 700);
    return () => { alive = false; clearInterval(t); };
  }, [selected]);

  async function start(id: string) {
    setMessage(null);
    const r = await postJson(`/api/v1/demo/scenarios/${id}`, undefined, token);
    if (r.status === 202) setSelected(r.body.runId);
    else setMessage(`HTTP ${r.status}: ${r.body?.error ?? "failed"}`);
  }

  async function heal() {
    const r = await postJson("/api/v1/demo/heal", undefined, token);
    setMessage(r.status === 200 ? "Healed: all node processes started, isolation cleared." : `HTTP ${r.status}: ${r.body?.error}`);
  }

  const enabled = catalog.data?.enabled;
  const running = runs.data?.runs.find((r) => r.status === "RUNNING");
  return (
    <section>
      <h1>Experiments</h1>
      <p className="lede">Guided failure experiments against the running cluster. They use real process kills (SIGKILL from each container's supervisor)
        and an application-level isolation switch inside a node. Progress comes from checks on what the cluster actually returned, never from a script.</p>
      {catalog.data && !enabled && <p className="callout warn">{catalog.data.note}</p>}
      {enabled && (
        <div className="card row">
          <label className="grow">Admin token
            <input type="password" value={token} onChange={(e) => setToken(e.target.value)} autoComplete="off" placeholder="QUORUMDB_ADMIN_TOKEN from your .env" />
          </label>
          <button className="secondary" onClick={heal} disabled={!token || !!running}>Heal cluster</button>
        </div>
      )}
      {message && <p className="callout">{message}</p>}
      <div className="grid2">
        {catalog.data?.scenarios.map((s) => (
          <article key={s.id} className="card scenario">
            <h3>{s.title}</h3>
            <p>{s.description}</p>
            <button onClick={() => start(s.id)} disabled={!enabled || !token || !!running}>
              {running?.scenario === s.id ? "Running…" : "Run"}
            </button>
          </article>
        ))}
      </div>
      {run && (
        <div className="card runlog">
          <h2>{run.title} <span className={`badge ${run.status.toLowerCase()}`}>{run.status}</span></h2>
          <p className="note">run id <code>{run.runId}</code>, started {fmtTime(run.startedAtMs)}{run.endedAtMs ? `, took ${((run.endedAtMs - run.startedAtMs) / 1000).toFixed(1)} s` : ""}</p>
          <table className="table">
            <thead><tr><th /><th>step</th><th>expected</th><th>observed</th></tr></thead>
            <tbody>
              {run.steps.map((s, i) => (
                <tr key={i} className={s.ok === false ? "fail" : ""}>
                  <td className="mark">{s.ok === null ? "·" : s.ok ? "✓" : "✗"}</td>
                  <td>{s.name}</td>
                  <td>{s.expected ?? <span className="note">observation</span>}</td>
                  <td>{s.observed}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {run.error && <p className="bad">{run.error}</p>}
        </div>
      )}
      <h2>Recent runs</h2>
      <ul className="runs">
        {runs.data?.runs.map((r) => (
          <li key={r.runId}>
            <button className="link" onClick={() => setSelected(r.runId)}>{r.title}</button>
            <span className={`badge ${r.status.toLowerCase()}`}>{r.status}</span>
            <code>{r.runId}</code> {fmtTime(r.startedAtMs)}
          </li>
        ))}
        {runs.data?.runs.length === 0 && <li className="note">No runs since the gateway started.</li>}
      </ul>
    </section>
  );
}
