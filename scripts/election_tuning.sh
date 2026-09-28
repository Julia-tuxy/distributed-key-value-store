#!/usr/bin/env bash
# Election-timeout experiment on the kind cluster.
#
# For each Raft timing config: roll it out, put `tc netem` delay+jitter on
# every member's interface, run a write-only benchmark, and read from
# Prometheus how many elections / leader changes happened during the run.
#
#   scripts/election_tuning.sh [delay_ms] [jitter_ms] [duration_s] [threads] ["hb:min:max[:prevote] ..."]
#   NETEM_DIST=paretonormal for heavy-tailed jitter. "-pv" in the output = pre-vote disabled.
#
# Requires `scripts/k8s.sh up` first. Prints one summary row per config and
# leaves the raw benchmark output in $OUT_DIR.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DELAY=${1:-25}
JITTER=${2:-25}
DURATION=${3:-60}
THREADS=${4:-16}
CONFIGS=${5:-"50:150:300 50:300:600 100:1000:2000"}
OUT_DIR=${OUT_DIR:-$ROOT/docs/results/election-tuning}
mkdir -p "$OUT_DIR"
NS=kv

kubectl -n "$NS" port-forward svc/prometheus 9090:9090 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null; "$ROOT/scripts/k8s.sh" netem-clear >/dev/null' EXIT
sleep 3

# Sums a counter across the three members.
prom_sum() {
  curl -s "localhost:9090/api/v1/query" --data-urlencode "query=sum($1)" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(int(float(r[0]["value"][1])) if r else 0)'
}

printf "%-16s %10s %10s %10s %12s %12s %12s %10s\n" \
  "hb/min/max(ms)" "pre-votes" "elections" "new_leader" "ops/sec" "put_p50(ms)" "put_p99(ms)" "errors" | tee "$OUT_DIR/summary.txt"

for cfg in $CONFIGS; do
  IFS=: read -r hb emin emax prevote <<<"$cfg"
  prevote=${prevote:-true}
  "$ROOT/scripts/k8s.sh" timeouts "$hb" "$emin" "$emax" "$prevote" >/dev/null
  sleep 15  # let Prometheus see the fresh pods and a leader settle
  for p in kv-0 kv-1 kv-2; do "$ROOT/scripts/k8s.sh" netem "$p" "$DELAY" "$JITTER" 0 >/dev/null; done
  sleep 5

  v0=$(prom_sum 'raft_elections_started_total{phase="pre_vote"}')
  e0=$(prom_sum 'raft_elections_started_total{phase="vote"}')
  l0=$(prom_sum 'max(raft_leader_changes_total)')
  "$ROOT/scripts/k8s.sh" bench --threads="$THREADS" --duration-s="$DURATION" --write-ratio=1.0 \
    >"$OUT_DIR/bench-$hb-$emin-$emax.txt" 2>&1
  sleep 4  # one more scrape
  v1=$(prom_sum 'raft_elections_started_total{phase="pre_vote"}')
  e1=$(prom_sum 'raft_elections_started_total{phase="vote"}')
  l1=$(prom_sum 'max(raft_leader_changes_total)')
  "$ROOT/scripts/k8s.sh" netem-clear >/dev/null

  row=$(grep -E "^$THREADS " "$OUT_DIR/bench-$hb-$emin-$emax.txt")
  ops=$(awk '{print $2}' <<<"$row")
  p50=$(awk '{print $3}' <<<"$row")
  p99=$(awk '{print $8}' <<<"$row")
  errs=$(awk '{print $9}' <<<"$row")
  printf "%-16s %10s %10s %10s %12s %12s %12s %10s\n" \
    "$hb/$emin/$emax$([[ $prevote == false ]] && echo ' -pv')" "$((v1 - v0))" "$((e1 - e0))" "$((l1 - l0))" "$ops" "$p50" "$p99" "$errs" | tee -a "$OUT_DIR/summary.txt"
done
echo "netem: delay ${DELAY}ms ±${JITTER}ms ${NETEM_DIST:-uniform} on every member, ${THREADS} writers, ${DURATION}s per config" |
  tee -a "$OUT_DIR/summary.txt"
