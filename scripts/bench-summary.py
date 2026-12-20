#!/usr/bin/env python3
"""Summarise benchmarks/results/<run>/*.jsonl as Markdown: medians across trials, failed trials marked."""
import json, statistics, sys, pathlib

run = pathlib.Path(sys.argv[1])
med = lambda xs: statistics.median(xs) if xs else None
f = lambda x, d=1: "-" if x is None else f"{x:,.{d}f}"
env = json.loads((run / "env.json").read_text()) if (run / "env.json").exists() else {}
print(f"# Benchmark summary: {run.name}\n")
print("Environment: " + "; ".join(f"{k}={v}" for k, v in env.items() if v) + "\n")
print("Medians across trials; latency in ms, nearest rank, committed operations only. 'trials' = OK/total.\n")
print("| scenario | nodes | clients | workload | node args | trials | committed ops/s (median) | range | p50 | p95 | p99 | unknown | failed | rejected | leader fsyncs per logged command | mean batch | leader CPU % | acked writes verified | missing |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
fail = []
for p in sorted(run.glob("*.jsonl")):
    rows = [json.loads(l) for l in p.read_text().splitlines() if l.strip()]
    ok = [r for r in rows if r.get("status") == "OK"]
    fail += [(p.stem, r.get("trial"), r.get("error"), r.get("logsKeptIn")) for r in rows if r.get("status") != "OK"]
    if not ok:
        continue
    c = ok[0]["config"]
    def leader(r):
        return next((m for m in r["nodes"].values() if m.get("role") == "LEADER"), {})
    res = [r["results"] for r in ok]
    fsync_per_op = [leader(r)["fsyncs"] / max(1, leader(r)["batchedCommands"]) for r in ok if leader(r).get("batchedCommands")]
    batch = [leader(r)["batchedCommands"] / max(1, leader(r)["proposalBatches"]) for r in ok if leader(r).get("proposalBatches")]
    cpu = [leader(r)["cpuPercentOfOneCore"] for r in ok if "cpuPercentOfOneCore" in leader(r)]
    v = [r["verification"] for r in ok]
    ops = [x['committedOpsPerSec'] for x in res]
    rejected = sum(x['rejectedByLimits'] for x in res)
    name = p.stem + (" **(hit a capacity limit: throughput not valid)**" if rejected else "")
    print(f"| {name} | {c['nodes']} | {c['clients']} | {c['workload']} | {' '.join(c.get('nodeArgs') or []) or 'defaults'} | {len(ok)}/{len(rows)} "
          f"| {f(med(ops), 0)} | {f(min(ops), 0)}–{f(max(ops), 0)} "
          f"| {f(med([x['latencyMs'].get('p50') for x in res if x['latencyMs'].get('p50') is not None]), 2)} "
          f"| {f(med([x['latencyMs'].get('p95') for x in res if x['latencyMs'].get('p95') is not None]), 2)} "
          f"| {f(med([x['latencyMs'].get('p99') for x in res if x['latencyMs'].get('p99') is not None]), 2)} "
          f"| {sum(x['unknown'] for x in res)} | {sum(x['failed'] for x in res)} | {sum(x['rejectedByLimits'] for x in res)} "
          f"| {f(med(fsync_per_op), 3)} | {f(med(batch), 1)} | {f(med(cpu), 0)} "
          f"| {sum(x['verified'] for x in v)}/{sum(x['acknowledgedWrites'] for x in v)} | {sum(x['missing'] + x['wrongValue'] for x in v)} |")

for p in sorted(run.glob("failover*.jsonl")):
    rows = [json.loads(l) for l in p.read_text().splitlines() if l.strip() and json.loads(l).get("status") == "OK"]
    kills = [k for r in rows for k in r.get("kills", [])]
    obs = sorted(k["leaderObservedAfterMs"] for k in kills if k.get("leaderObservedAfterMs") is not None)
    gap = sorted(k["firstCommitAfterKillMs"] for k in kills if k.get("firstCommitAfterKillMs") is not None)
    v = [r["verification"] for r in rows]
    print(f"\n## Failover ({p.stem}): {len(kills)} leader SIGKILLs over {len(rows)} trials\n")
    print("| measure | min | median | max |\n|---|---|---|---|")
    for name, xs in [("new leader observed after kill (ms, 5 ms status polling)", obs), ("first committed write after kill (ms, client-observed)", gap)]:
        print(f"| {name} | {f(xs[0] if xs else None)} | {f(med(xs))} | {f(xs[-1] if xs else None)} |")
    print(f"\nAcknowledged writes verified: {sum(x['verified'] for x in v)}/{sum(x['acknowledgedWrites'] for x in v)}, "
          f"missing {sum(x['missing'] for x in v)}, wrong value {sum(x['wrongValue'] for x in v)}. "
          f"Unknown-outcome writes: {sum(x['unknownWrites'] for x in v)} (later present {sum(x['unknownLaterPresent'] for x in v)}, "
          f"absent {sum(x['unknownLaterAbsent'] for x in v)}). Committed ops/s over the whole fault window (median): "
          f"{f(med([r['results']['committedOpsPerSec'] for r in rows]), 0)}.")

if fail:
    print("\n## Failed trials (kept, not hidden)\n")
    for name, t, err, logs in fail:
        print(f"- {name} trial {t}: {err} (node logs: {logs})")
