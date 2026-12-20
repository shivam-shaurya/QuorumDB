#!/usr/bin/env bash
# Smoke test against the running compose cluster: write, read, SIGKILL the real leader container,
# verify a new leader serves the acknowledged write, restart, verify persistence across restart.
# Non-destructive: does not remove volumes. Usage: scripts/compose-smoke.sh
set -euo pipefail
cd "$(dirname "$0")/.."
EP="n1=n1:7001,n2=n2:7001,n3=n3:7001"
q() { docker compose exec -T "$1" /opt/quorumdb/bin/quorumdb --endpoints "$EP" "${@:2}"; }
leader() {
  for _ in $(seq 1 100); do
    l=$(q "$1" status | awk -F: '/ LEADER /{print $1; exit}')
    [ -n "$l" ] && { echo "$l"; return; }
    sleep 0.3
  done
  echo "no leader" >&2; return 1
}
RUN=$(date +%s)
KEY="config:smoke_$RUN"
echo "== status"; q n1 status
L=$(leader n1); echo "== leader: $L"
echo "== put $KEY"; q n1 --client-id "smoke-$RUN" --request-id 1 put "$KEY" enabled
echo "== get"; q n1 get "$KEY"
echo "== SIGKILL leader container $L"; docker compose kill -s SIGKILL "$L" >/dev/null
S=$( [ "$L" = n1 ] && echo n2 || echo n1 )
NL=$(leader "$S"); echo "== new leader: $NL"
echo "== get after failover"; q "$S" get "$KEY"
echo "== retry same request id (dedup)"; q "$S" --client-id "smoke-$RUN" --request-id 1 put "$KEY" enabled
echo "== restart $L"; docker compose start "$L" >/dev/null
echo "== restart all (volumes kept)"; docker compose restart >/dev/null
leader n1 >/dev/null
echo "== get after full restart"; q n1 get "$KEY"
echo "== convergence: one leader, same term and commitIndex on all three nodes"
for i in $(seq 1 60); do
  st=$(q n1 status)
  if [ "$(echo "$st" | grep -c ' LEADER ')" = 1 ] && [ "$(echo "$st" | grep -oE 'term=[0-9]+ ' | sort -u | wc -l | tr -d " ")" = 1 ] \
     && [ "$(echo "$st" | grep -oE 'commitIndex=[0-9]+' | sort -u | wc -l | tr -d " ")" = 1 ] && ! echo "$st" | grep -q UNREACHABLE; then
    echo "$st"; echo "SMOKE OK"; exit 0
  fi
  sleep 0.5
done
echo "$st"; echo "SMOKE FAILED: cluster did not converge" >&2; exit 1
