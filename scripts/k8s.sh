#!/usr/bin/env bash
# Kubernetes workflow for the Raft StatefulSet on a local kind cluster.
#
#   scripts/k8s.sh up            create the kind cluster (if needed), build + load images, deploy
#   scripts/k8s.sh redeploy      rebuild images, load them, restart the StatefulSet
#   scripts/k8s.sh status        pods + Raft role/term/commit of each member
#   scripts/k8s.sh bench [args]  run kv_benchmark as an in-cluster Job (extra args override)
#   scripts/k8s.sh chaos [args]  run kv_chaos as an in-cluster Job (extra args override)
#   scripts/k8s.sh netem <pod> <delay_ms> <jitter_ms> [loss_pct]   real tc netem on a pod's eth0
#                                (NETEM_DIST=normal|pareto|paretonormal for a non-uniform jitter shape)
#   scripts/k8s.sh netem-clear [pod...]
#   scripts/k8s.sh kill-leader   force-delete the current leader pod
#   scripts/k8s.sh timeouts <heartbeat> <min> <max> [pre_vote]   change Raft timing, roll the StatefulSet
#   scripts/k8s.sh prometheus    port-forward Prometheus to localhost:9090
#   scripts/k8s.sh down          delete the kind cluster
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER=kv
NS=kv
ENDPOINTS="kv-0.kv-headless.kv.svc.cluster.local:7000,kv-1.kv-headless.kv.svc.cluster.local:7000,kv-2.kv-headless.kv.svc.cluster.local:7000"

build_and_load() {
  docker build -t kv-raft:latest --target server "$ROOT"
  docker build -t kv-raft-tools:latest --target tools "$ROOT"
  kind load docker-image kv-raft:latest kv-raft-tools:latest --name "$CLUSTER"
}

wait_ready() {
  kubectl -n "$NS" rollout status statefulset/kv --timeout=180s
}

# Runs a one-shot Job from the tools image, streams its logs, and waits.
run_job() {
  local name=$1 cmd=$2
  shift 2
  kubectl -n "$NS" delete job "$name" --ignore-not-found --wait=true >/dev/null
  local args="" a
  for a in "$@"; do args+="\"$a\","; done
  kubectl -n "$NS" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: $name, namespace: $NS}
spec:
  backoffLimit: 0
  template:
    spec:
      serviceAccountName: kv-chaos
      restartPolicy: Never
      containers:
        - name: $name
          image: kv-raft-tools:latest
          imagePullPolicy: IfNotPresent
          command: ["$cmd"]
          args: [${args%,}]
EOF
  kubectl -n "$NS" wait --for=condition=ready pod -l job-name="$name" --timeout=120s >/dev/null
  kubectl -n "$NS" logs -f job/"$name"
}

cmd=${1:-}
shift || true
case "$cmd" in
  up)
    kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --config "$ROOT/k8s/kind-cluster.yaml"
    build_and_load
    kubectl apply -k "$ROOT/k8s"
    kubectl apply -f "$ROOT/k8s/jobs/rbac.yaml"
    wait_ready
    ;;
  redeploy)
    build_and_load
    kubectl -n "$NS" rollout restart statefulset/kv
    wait_ready
    ;;
  status)
    kubectl -n "$NS" get pods -o wide -l app=kv
    kubectl -n "$NS" exec kv-0 -- kv_admin status "$ENDPOINTS"
    ;;
  bench)
    run_job kv-benchmark kv_benchmark --endpoints="$ENDPOINTS" "${@:---threads=1,4,8,16,32,64}"
    ;;
  chaos)
    run_job kv-chaos kv_chaos --endpoints="$ENDPOINTS" \
      "--kill-cmd=kubectl -n $NS delete pod kv-{id} --grace-period=0 --force --wait=false" \
      "--restart-cmd=" "$@"
    ;;
  netem)
    pod=$1 delay=$2 jitter=$3 loss=${4:-0}
    dist=()
    [[ -n ${NETEM_DIST:-} ]] && dist=(distribution "$NETEM_DIST")
    kubectl -n "$NS" exec "$pod" -- tc qdisc replace dev eth0 root netem \
      delay "${delay}ms" "${jitter}ms" "${dist[@]}" loss "${loss}%"
    echo "$pod: netem delay ${delay}ms ±${jitter}ms ${NETEM_DIST:-uniform} loss ${loss}%"
    ;;
  netem-clear)
    pods=("$@")
    [[ ${#pods[@]} -eq 0 ]] && pods=(kv-0 kv-1 kv-2)
    for p in "${pods[@]}"; do
      kubectl -n "$NS" exec "$p" -- tc qdisc del dev eth0 root 2>/dev/null || true
    done
    echo "netem cleared on ${pods[*]}"
    ;;
  kill-leader)
    leader=$(kubectl -n "$NS" exec kv-0 -- kv_admin leader "$ENDPOINTS")
    pod=${leader%%.*}
    kubectl -n "$NS" delete pod "$pod" --grace-period=0 --force
    ;;
  timeouts)
    kubectl -n "$NS" patch configmap kv-raft-config --type merge \
      -p "{\"data\":{\"HEARTBEAT_MS\":\"$1\",\"ELECTION_MIN_MS\":\"$2\",\"ELECTION_MAX_MS\":\"$3\",\"PRE_VOTE\":\"${4:-true}\"}}"
    kubectl -n "$NS" rollout restart statefulset/kv
    wait_ready
    ;;
  prometheus)
    kubectl -n "$NS" port-forward svc/prometheus 9090:9090
    ;;
  down)
    kind delete cluster --name "$CLUSTER"
    ;;
  *)
    sed -n '2,17p' "$0"
    exit 2
    ;;
esac
