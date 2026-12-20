#!/usr/bin/env bash
# Reproducible M6 benchmark matrix against real node JVMs on THIS machine (not Docker).
# Writes raw JSONL per scenario + env.json to benchmarks/results/<YYYY-MM-DD>-<label>/, then a summary.md.
# Takes ~65 minutes on the M6 reference machine. Set ONLY="read-|mixed-" to run a subset by scenario-name regex. Uses temporary data dirs that are deleted after each successful trial.
# Usage: scripts/bench.sh [label]     (env: TRIALS=3 WARMUP=3 DURATION=10)
set -euo pipefail
cd "$(dirname "$0")/.."
LABEL="${1:-local}"
TRIALS="${TRIALS:-3}"; WARMUP="${WARMUP:-3}"; DURATION="${DURATION:-10}"
OUT="benchmarks/results/$(date +%F)-$LABEL"
mkdir -p "$OUT"
./gradlew -q --console=plain :benchmarks:installDist
B=benchmarks/build/install/quorumdb-bench/bin/quorumdb-bench

python3 - "$OUT/env.json" <<'PY'
import json, platform, subprocess, sys, os
def sh(*c):
    try: return subprocess.run(c, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception: return None
env = {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version(),
       "cpu": sh("sysctl", "-n", "machdep.cpu.brand_string") or sh("sh", "-c", "grep -m1 'model name' /proc/cpuinfo"),
       "cores": os.cpu_count(), "memBytes": sh("sysctl", "-n", "hw.memsize") or sh("sh", "-c", "grep MemTotal /proc/meminfo"),
       "java": sh("sh", "-c", '"${JAVA_HOME:+$JAVA_HOME/bin/}java" -version 2>&1 | head -1'),
       "tmpFilesystem": sh("sh", "-c", 'df -h "${TMPDIR:-/tmp}" | tail -1; mount | grep -E " on / | on /System/Volumes/Data "'),
       "fsyncPolicy": "FileChannel.force(true) after every log append batch, truncation and hard-state change, before replies/votes"}
json.dump(env, open(sys.argv[1], "w"), indent=2)
PY

run() { local file=$1; shift; [[ -n "${ONLY:-}" && ! "$file" =~ ${ONLY} ]] && return 0; echo "== $file $*"; $B "$@" --trials "$TRIALS" --warmup "$WARMUP" --duration "$DURATION" --out "$OUT/$file.jsonl" 2>&1 | grep -v '^WARNING'; }

# A. group commit before/after, 3 nodes, write-only, concurrency sweep
for c in 1 4 16 64; do
  run "write-3n-c$c-batch1" load --nodes 3 --clients "$c" --workload write --label "batch1" --node-args "--max-batch 1"
  run "write-3n-c$c"        load --nodes 3 --clients "$c" --workload write --label "batch256"
done
# B. single node (no replication) vs three nodes
for c in 1 16 64; do run "write-1n-c$c" load --nodes 1 --clients "$c" --workload write --label "single-node"; done
# C. logged-read cost and mixed workload (50% GET / 40% PUT / 10% CAS), 3 nodes
run "read-3n-c16"  load --nodes 3 --clients 16 --workload read
run "mixed-3n-c16" load --nodes 3 --clients 16 --workload mixed
# E. (M7) ReadIndex reads vs logged reads (--read-mode log), 3 nodes
for c in 16 64; do
  run "read-3n-c$c-readindex" load --nodes 3 --clients "$c" --workload read --label readindex
  run "read-3n-c$c-logged"    load --nodes 3 --clients "$c" --workload read --label logged --node-args "--read-mode log"
done
run "mixed-3n-c16-logged" load --nodes 3 --clients 16 --workload mixed --label logged --node-args "--read-mode log"
# D. failover under load: SIGKILL the leader every 4 s, 5 times per trial
[[ -z "${ONLY:-}" || "failover" =~ ${ONLY} ]] && echo "== failover" && $B failover --nodes 3 --clients 16 --kills 5 --kill-every 4 --warmup "$WARMUP" --trials "$TRIALS" --out "$OUT/failover-3n-c16.jsonl" 2>&1 | grep -v '^WARNING'

python3 scripts/bench-summary.py "$OUT" > "$OUT/summary.md"
echo "results: $OUT (summary.md)"
