#!/usr/bin/env bash
# Runs a local kv_raft_server cluster as plain processes.
#
#   scripts/raft_cluster.sh start [N] [extra server flags...]   start N nodes (default 3)
#   scripts/raft_cluster.sh stop                                kill all nodes
#   scripts/raft_cluster.sh kill <id>                           SIGKILL one node (crash)
#   scripts/raft_cluster.sh restart <id>                        start a killed node again
#   scripts/raft_cluster.sh status                              role/term/indexes per node
#   scripts/raft_cluster.sh endpoints                           comma-separated client endpoints
#
# Node i listens on port 7000+i+1 (clients and peers share it), serves
# Prometheus metrics on 9100+i+1, and keeps
# its WAL/snapshot in $KV_CLUSTER_DIR/node-i. Set KV_CLEAN=1 on start to
# wipe old data first.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${BUILD_DIR:-$SCRIPT_DIR/../build}"
CLUSTER_DIR="${KV_CLUSTER_DIR:-/tmp/kvraft}"
BASE_PORT=7000

nodes() { cat "$CLUSTER_DIR/size" 2>/dev/null || echo 3; }

peers() {
  local n=$1 out=""
  for ((i = 0; i < n; i++)); do out+="${out:+,}$i=localhost:$((BASE_PORT + i + 1))"; done
  echo "$out"
}

endpoints() {
  local n=$1 out=""
  for ((i = 0; i < n; i++)); do out+="${out:+,}localhost:$((BASE_PORT + i + 1))"; done
  echo "$out"
}

start_node() {
  local i=$1 n=$2
  shift 2
  mkdir -p "$CLUSTER_DIR"
  "$BUILD_DIR/kv_raft_server" --id="$i" --peers="$(peers "$n")" \
    --data-dir="$CLUSTER_DIR/node-$i" --metrics-port=$((9100 + i + 1)) "$@" $(cat "$CLUSTER_DIR/flags" 2>/dev/null || true) \
    >>"$CLUSTER_DIR/node-$i.log" 2>&1 &
  echo $! >"$CLUSTER_DIR/node-$i.pid"
  echo "node $i: pid $!, port $((BASE_PORT + i + 1))"
}

stop_node() {
  local i=$1 sig=${2:-TERM}
  local pidfile="$CLUSTER_DIR/node-$i.pid"
  [[ -f $pidfile ]] || return 0
  kill -"$sig" "$(cat "$pidfile")" 2>/dev/null || true
  rm -f "$pidfile"
}

cmd=${1:-}
shift || true
case "$cmd" in
  start)
    n=${1:-3}
    shift || true
    [[ ${KV_CLEAN:-0} == 1 ]] && rm -rf "$CLUSTER_DIR"
    mkdir -p "$CLUSTER_DIR"
    echo "$n" >"$CLUSTER_DIR/size"
    echo "$*" >"$CLUSTER_DIR/flags"
    for ((i = 0; i < n; i++)); do start_node "$i" "$n"; done
    echo "endpoints: $(endpoints "$n")"
    ;;
  stop)
    for ((i = 0; i < $(nodes); i++)); do stop_node "$i"; done
    echo "stopped"
    ;;
  kill)
    [[ -f "$CLUSTER_DIR/node-$1.pid" ]] || { echo "node $1 not running (no pid file in $CLUSTER_DIR)" >&2; exit 1; }
    stop_node "$1" KILL
    echo "node $1 killed"
    ;;
  restart)
    start_node "$1" "$(nodes)"
    ;;
  status)
    "$BUILD_DIR/kv_admin" status "$(endpoints "$(nodes)")"
    ;;
  endpoints)
    endpoints "$(nodes)"
    ;;
  *)
    sed -n '2,15p' "$0"
    exit 2
    ;;
esac
