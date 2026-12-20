import { useEffect, useRef, useState } from "react";

// Shapes returned by the gateway (docs/API.md). Every node value is that node's own report.
export interface ProcessState { state: string; running: boolean; restarts: number; lastExitCode: number | null; downForMs: number }
export interface NodeView {
  id: string; reachable: boolean; ageMs: number | null; stale: boolean; error: string | null; process: ProcessState | null;
  role?: string; term?: number; leaderHint?: string | null; lastIndex?: number; commitIndex?: number; lastApplied?: number;
  snapshotIndex?: number; pendingRequests?: number; isolated?: boolean; bootId?: string; startedAtMs?: number;
  progress?: { id: string; matchIndex: number; nextIndex: number }[];
}
export interface Cluster { observedAtMs: number; nodes: NodeView[]; reportedLeaders: { id: string; term: number }[]; note: string; lab: { enabled: boolean; running: string } }
export interface GatewayEvent { seq: number; node: string; timeMs: number; source: string; type: string; message: string }
export interface LogEntry { index: number; term: number; type: string; key: string | null; request: string | null; valueBytes: number; state: string }
export interface LogSlice { node: string; firstAvailable: number; lastIndex: number; commitIndex: number; lastApplied: number; snapshotIndex: number; snapshotTerm: number; entries: LogEntry[] }
export interface Step { atMs: number; name: string; expected: string | null; observed: string; ok: boolean | null }
export interface Run { runId: string; scenario: string; title: string; status: string; startedAtMs: number; endedAtMs: number | null; error: string | null; steps: Step[] }
export interface Scenario { id: string; title: string; description: string }

export class HttpError extends Error {
  constructor(public status: number, public body: unknown) { super(`HTTP ${status}`); }
}

export async function getJson<T>(url: string): Promise<T> {
  const r = await fetch(url, { headers: { Accept: "application/json" } });
  const body = await r.json().catch(() => null);
  if (!r.ok) throw new HttpError(r.status, body);
  return body as T;
}

/** POST returning status and body, without throwing on 4xx/5xx (those are meaningful outcomes here). */
export async function postJson(url: string, body: unknown, token?: string): Promise<{ status: number; body: any }> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (token) headers.Authorization = `Bearer ${token}`;
  const r = await fetch(url, { method: "POST", headers, body: body === undefined ? "" : JSON.stringify(body) });
  return { status: r.status, body: await r.json().catch(() => null) };
}

/** Polls a URL; keeps the last good data and reports errors separately, so stale data stays visible but marked. */
export function usePoll<T>(url: string | null, intervalMs: number) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [at, setAt] = useState<number>(0);
  useEffect(() => {
    if (!url) return;
    let alive = true;
    const tick = async () => {
      try {
        const d = await getJson<T>(url);
        if (alive) { setData(d); setError(null); setAt(Date.now()); }
      } catch (e) {
        if (alive) setError(e instanceof HttpError ? `gateway answered HTTP ${e.status}` : "gateway unreachable");
      }
    };
    tick();
    const t = setInterval(tick, intervalMs);
    return () => { alive = false; clearInterval(t); };
  }, [url, intervalMs]);
  return { data, error, at };
}

/** Follows /api/v1/events with a cursor; keeps the newest `keep` events. */
export function useEvents(keep = 300) {
  const [events, setEvents] = useState<GatewayEvent[]>([]);
  const cursor = useRef(0);
  useEffect(() => {
    let alive = true;
    const tick = async () => {
      try {
        const r = await getJson<{ events: GatewayEvent[]; next: number }>(`/api/v1/events?after=${cursor.current}`);
        if (!alive || r.events.length === 0) return;
        cursor.current = r.next;
        setEvents((prev) => [...prev, ...r.events].slice(-keep));
      } catch { /* shown by the cluster poll */ }
    };
    tick();
    const t = setInterval(tick, 1000);
    return () => { alive = false; clearInterval(t); };
  }, [keep]);
  return events;
}

export const fmtTime = (ms: number) => new Date(ms).toLocaleTimeString([], { hour12: false });
export const fmtAge = (ms: number | null) => (ms == null ? "never" : ms < 1000 ? `${ms} ms ago` : `${(ms / 1000).toFixed(1)} s ago`);
export const fmtBytes = (b: number) => (b < 1024 ? `${b} B` : b < 1048576 ? `${(b / 1024).toFixed(1)} KiB` : `${(b / 1048576).toFixed(1)} MiB`);
