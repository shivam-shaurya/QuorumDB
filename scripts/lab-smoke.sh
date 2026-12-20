#!/usr/bin/env bash
# Runs every guided experiment through the gateway REST API against the running compose cluster and
# prints each step (expected vs observed). Needs QUORUMDB_ADMIN_TOKEN (the same value the cluster was
# started with) and curl + python3. Non-destructive: volumes are kept; each run heals the cluster.
# Usage: QUORUMDB_ADMIN_TOKEN=... scripts/lab-smoke.sh [scenario-id ...]
set -euo pipefail
GW="${QUORUMDB_GATEWAY:-http://127.0.0.1:8080}"
: "${QUORUMDB_ADMIN_TOKEN:?set QUORUMDB_ADMIN_TOKEN to the token the cluster was started with}"
SCENARIOS=("$@")
[ ${#SCENARIOS[@]} -eq 0 ] && SCENARIOS=(leader-failover majority-loss isolated-leader snapshot-catch-up concurrent-cas full-restart)
for _ in $(seq 1 60); do curl -fsS "$GW/api/v1/ready" >/dev/null 2>&1 && break; sleep 1; done
curl -fsS "$GW/api/v1/ready" >/dev/null || { echo "gateway not ready at $GW" >&2; exit 1; }
failed=0
for s in "${SCENARIOS[@]}"; do
  run=$(curl -fsS -X POST -H "Authorization: Bearer $QUORUMDB_ADMIN_TOKEN" "$GW/api/v1/demo/scenarios/$s" \
        | python3 -c 'import json,sys; print(json.load(sys.stdin)["runId"])')
  while :; do
    sleep 1
    body=$(curl -fsS "$GW/api/v1/demo/runs/$run")
    status=$(printf '%s' "$body" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
    [ "$status" != RUNNING ] && break
  done
  printf '%s' "$body" | python3 -c '
import json,sys
r=json.load(sys.stdin)
print("=== %s  %s  (run %s, %.1f s)" % (r["title"], r["status"], r["runId"], (r["endedAtMs"]-r["startedAtMs"])/1000))
for s in r["steps"]:
    mark = "  .  " if s["ok"] is None else ("  ok " if s["ok"] else " FAIL")
    print("%s %s :: %s" % (mark, s["name"], s["observed"]))
if r["error"]: print("  error:", r["error"])'
  [ "$status" = PASSED ] || failed=$((failed+1))
done
[ $failed -eq 0 ] && echo "LAB OK: ${#SCENARIOS[@]} experiment(s) passed" || { echo "LAB FAILED: $failed experiment(s) did not pass" >&2; exit 1; }
