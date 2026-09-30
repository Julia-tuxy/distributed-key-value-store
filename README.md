# Distributed Key-Value Store

A replicated key-value store in C++17, built from scratch on **Raft**: leader election, log replication, and persistent storage. It runs as a three-node **Kubernetes StatefulSet**, is tested under injected faults, and is instrumented with **Prometheus**.

Every number in this README comes from a run whose raw output is checked in under [docs/results/](docs/results/).

## At a glance

| | |
|---|---|
| Consensus | Raft with pre-vote, leader stickiness, check-quorum, conflict-term log backtracking, snapshots + InstallSnapshot |
| Storage | CRC-framed write-ahead log + atomic hard-state and snapshot files; fsync before acknowledging; group commit; torn-write recovery |
| Reads | Linearizable, served by the leader under a lease, falling back to a fresh heartbeat round |
| Throughput (k8s) | **~8,000 ops/s at 0.66 ms p99** with one client, up to **34,000 ops/s at 4.9 ms p99** with 64 clients (80/20 read/write) |
| Fault tolerance | **100 fault-injection trials** (pod kills, partitions, delay, loss): **387,915 acknowledged writes, 0 lost**; **median leader failover 629 ms**; see [chaos results](#fault-injection) |
| Observability | Replication lag, commit latency, leader changes, elections, heartbeat gaps, fsync time; Prometheus rules + alerts |
| Tuning | 150–300 ms election timeouts caused 206 needless elections in 2 min under jitter; fixing them cut put p99 **666 → 250 ms (−62%)**; see [docs/election-timeout-tuning.md](docs/election-timeout-tuning.md) |

## Architecture

```
            clients (KvClient: follows leader hints, retries across nodes)
                 │ kv.KeyValueStore gRPC (Get / Put / Delete)
     ┌───────────┼─────────────────────────────┐
     ▼           ▼                             ▼
 ┌────────┐  ┌────────┐  raft.Raft gRPC   ┌────────┐
 │ kv-0   │◄─┤ kv-1   ├──────────────────►│ kv-2   │   one gRPC port per node serves
 │follower│  │ LEADER │ AppendEntries /   │follower│   KV API + Raft RPCs + admin;
 └───┬────┘  └───┬────┘ RequestVote /     └───┬────┘   :9100 serves /metrics
     │           │      InstallSnapshot       │
   PVC          PVC                          PVC       WAL + hardstate + snapshot
```

Each `kv_raft_server` runs one `RaftNode` ([include/raft/raft_node.h](include/raft/raft_node.h)), and its threads have one job each:

- **Replicators** (one per peer): while this node is leader, stream batched AppendEntries with one RPC in flight per peer. Heartbeats are simply empty batches.
- **Flusher**: fsyncs the WAL off the main lock. One fsync covers every append made before it (group commit). The leader counts itself toward a commit quorum only up to its *durable* index.
- **Applier**: applies committed entries to the KV state machine in order, and snapshots it every `--snapshot-threshold` entries.
- **Ticker**: handles election timeouts and check-quorum.

Followers reply to AppendEntries only after the entries are on disk.

The Raft core depends only on a `RaftTransport` interface. The tests run whole clusters in one process over a simulated network that delays, drops, and partitions messages; production uses gRPC.

### Safety and liveness details

- **No acknowledged write is ever rolled back.** A client gets OK only after its entry is committed (on disk on a majority) and applied.
  - If leadership is lost while the client waits, it gets UNAVAILABLE ("outcome unknown"), not OK.
  - A node asked to truncate a committed entry aborts the process rather than continuing.
- **Pre-vote + leader stickiness:** a node that was partitioned away, or merely missed heartbeats, can't bump the term and depose a healthy leader.
- **Check-quorum:** a leader that can't reach a majority for an election timeout steps down instead of accepting writes it can never commit.
- **Linearizable reads:** the leader serves reads locally only after it has committed an entry in its term, and while its lease is valid. Followers refuse votes for `election_timeout_min` after hearing from the leader; the lease is 80% of that.

## Running it

### Build and test

Dependencies:
- CMake 3.16+, C++17
- gRPC + Protobuf with pkg-config files (Homebrew, conda-forge, or Debian's `libgrpc++-dev`)

```bash
cmake -B build && cmake --build build -j
(cd build && ctest --output-on-failure)          # storage, election, replication, snapshot tests
cmake -B build-tsan -DTSAN_BUILD=ON && cmake --build build-tsan -j   # ThreadSanitizer: clean
```

The replication and snapshot suites include randomized runs: crashes, restarts, partitions, and message loss while a client writes continuously. Each run checks that every acknowledged command is applied exactly once, in the same order, on every node. One run is typically about 30–50k acknowledged commands.

### Local three-process cluster

```bash
scripts/raft_cluster.sh start 3          # ports 7001-7003, metrics on 9101-9103
./build/kv_client                        # PUT a 1 / GET a / LEADER
scripts/raft_cluster.sh status
scripts/raft_cluster.sh kill 1           # crash a node (SIGKILL) ...
scripts/raft_cluster.sh restart 1        # ... and bring it back from its WAL
./build/kv_benchmark --threads=1,8,32,64 --duration-s=5
./build/kv_chaos --trials=12 --rate=800  # fault-injection trials against local processes
scripts/raft_cluster.sh stop
```

### Kubernetes (kind)

```bash
scripts/k8s.sh up            # kind cluster (1 control plane + 3 workers), build + load images, deploy
scripts/k8s.sh status        # pods + each member's role / term / commit index
scripts/k8s.sh bench         # kv_benchmark as an in-cluster Job
scripts/k8s.sh chaos --trials=100 --rate=800
scripts/k8s.sh kill-leader   # force-delete the leader pod and watch it recover
scripts/k8s.sh prometheus    # port-forward Prometheus to :9090
```

What's deployed ([k8s/](k8s/)):
- **StatefulSet `kv`**:
  - 3 replicas.
  - `podManagementPolicy: Parallel`, because a lone member can't elect itself, so ordered startup would deadlock.
  - Anti-affinity across nodes, and a PVC per member for the WAL and snapshots.
  - A PodDisruptionBudget of one.
- **Peer discovery**:
  - Each pod derives its Raft id from its ordinal (`kv-2` → 2).
  - It finds peers through the headless service's stable DNS names (`kv-N.kv-headless.kv.svc.cluster.local`).
  - The service sets `publishNotReadyAddresses: true`, so a restarting member is reachable before it is ready.
  - gRPC reconnect backoff and DNS re-resolution are tightened, so a recreated pod's new IP is picked up within about a second.
- **Leader rediscovery**:
  - Followers answer UNAVAILABLE with the leader's DNS name in the `leader-addr` trailing metadata.
  - `KvClient` follows that hint. With no hint (dead or partitioned node), it rotates to the next endpoint with exponential backoff.
- **Prometheus** discovers the pods through the Kubernetes API and loads [k8s/raft_rules.yml](k8s/raft_rules.yml).
- **Raft timing** lives in the `kv-raft-config` ConfigMap. Change it with `scripts/k8s.sh timeouts <hb> <min> <max> [pre_vote]`.

`docker compose up -d --build` runs the same three-node cluster without Kubernetes.

## Benchmarks

kind on Docker Desktop (Apple M-series laptop, 10 vCPU VM). One member per worker node, real fsync to PVCs, and the client runs as an in-cluster Job. Raw output: [docs/results/k8s-benchmark.txt](docs/results/k8s-benchmark.txt).

**80% GET / 20% PUT**, 1000 keys, 64 B values, 10 s per level:

| client threads | ops/s | p50 | p99 | p99.9 | PUT p99 |
|---|---|---|---|---|---|
| 1  | 7,992  | 0.04 ms | 0.66 ms | 1.16 ms | 0.89 ms |
| 8  | 17,347 | 0.24 ms | 1.82 ms | 2.62 ms | 2.20 ms |
| 32 | 30,030 | 0.82 ms | 3.11 ms | 5.82 ms | 4.28 ms |
| 64 | 34,119 | 1.59 ms | 4.89 ms | 16.42 ms | 6.84 ms |

**100% PUT** (every write fsynced on a majority):

| client threads | ops/s | p50 | p99 |
|---|---|---|---|
| 1  | 1,632  | 0.55 ms | 1.44 ms |
| 8  | 5,742  | 1.31 ms | 3.08 ms |
| 32 | 13,851 | 2.23 ms | 4.31 ms |
| 64 | 15,821 | 3.68 ms | 9.25 ms |

Write throughput scales with concurrency because of group commit and batching. A single AppendEntries and a single fsync carry every write that arrived while the previous round was in flight.

## Fault injection

[`kv_chaos`](src/kv_chaos.cpp) runs repeated trials. In each one:
1. Paced writers PUT unique keys and record every acknowledged write.
2. One fault is injected, held for 3 s, then healed.
3. Every acknowledged key is read back with a linearizable GET. After the last trial, every key from every trial is checked again.

The faults:
- **Pod failure:** `kubectl delete pod --force` on the leader or a follower. The StatefulSet recreates it on the same PVC.
- **Partition:** leader or follower isolated from its peers (RaftAdmin `SetFaults`).
- **Delay:** 40 ms ± 30 ms on every peer link.
- **Loss:** 20% message loss on every peer link.

Real kernel-level jitter (`tc netem`) is used for the [election-timeout experiment](docs/election-timeout-tuning.md). `scripts/k8s.sh netem` applies it to any pod.

**100 trials on the kind StatefulSet**:
- Election timeout 300–600 ms, heartbeat 50 ms, pre-vote on.
- 4 writers paced at 800 writes/s in total.
- Raw log: [docs/results/k8s-chaos-100-trials.txt](docs/results/k8s-chaos-100-trials.txt).

| fault | trials | failover p50 | failover p90 | longest write stall (p50) |
|---|---|---|---|---|
| kill leader pod     | 17 | 690 ms | 850 ms | 518 ms |
| partition leader    | 17 | 628 ms | 633 ms | 626 ms |
| kill follower pod   | 17 | — | — | 38 ms |
| partition follower  | 17 | — | — | 17 ms |
| delay 40 ± 30 ms    | 16 | — | — | 171 ms |
| 20% message loss    | 16 | — | — | 1363 ms |

- **387,915 acknowledged writes, 0 lost**, both in the per-trial checks and in a final re-check of every key from all 100 trials.
- **Median leader failover 629 ms** (p90 826 ms) over the 34 leader faults. Failover is measured from fault injection to the first write acknowledged by a *new* leader, as the client sees it. That includes election time, the client noticing the old leader is gone, and the redirect.
- 0 writes failed outright. Requests caught mid-failover were retried transparently by the client.
- Killed pods came back on their PVCs and rejoined from their own snapshot + WAL, or via InstallSnapshot when they had fallen behind the leader's compaction point.

## Observability

Each member serves `/metrics` on :9100. The main series:

| metric | what it shows |
|---|---|
| `raft_replication_lag_entries{peer}` | leader's last index minus the peer's match index |
| `raft_peer_ack_age_seconds{peer}` | how stale the peer's latest acknowledgement is |
| `raft_commit_latency_seconds` (histogram) | leader: client entry appended → committed |
| `raft_leader_changes_total`, `raft_became_leader_total` | leader transitions |
| `raft_elections_started_total{phase="pre_vote"\|"vote"}` | election timers firing vs. real elections |
| `raft_leader_contact_gap_seconds` (histogram) | follower: gap between AppendEntries. Its tail vs. the election timeout predicts spurious elections |
| `raft_check_quorum_stepdowns_total` | leaders that lost their majority |
| `raft_append_entries_rpc_seconds`, `raft_wal_fsync_seconds` | where commit latency goes |
| `kv_request_duration_seconds{op}`, `kv_requests_total{op,outcome}` | client-facing latency and redirects |
| `raft_term`, `raft_commit_index`, `raft_applied_index`, `raft_snapshot_index`, `raft_is_leader` | state |

Recording rules and alerts (`RaftLeaderFlapping`, `RaftNoLeader`, `RaftFollowerLagging`) are in [k8s/raft_rules.yml](k8s/raft_rules.yml).

These metrics drove the [election-timeout tuning](docs/election-timeout-tuning.md):
- Under heavy-tailed jitter, `raft_elections_started_total` climbed while `raft_check_quorum_stepdowns_total` stayed at 0.
- So no node was failing; followers were timing out on heartbeats that were merely late.
- The fix was raising the minimum election timeout from 150 to 300 ms.

## Layout

```
proto/raft.proto            Raft RPCs, log entry / command format, admin + fault-injection API
proto/kv.proto              client API (shared with the legacy coordinator)
include/raft/, src/raft/    RaftNode, WAL storage, KV state machine, gRPC transport, fault injector
include/metrics/, src/metrics/   Prometheus counters/gauges/histograms + /metrics HTTP endpoint
src/kv_raft_server.cpp      cluster member
src/kv_client_lib.cpp       leader-aware client library
src/kv_client.cpp           REPL       src/kv_admin.cpp   status / leader / faults / heal
src/kv_benchmark.cpp        throughput + latency sweep
src/kv_chaos.cpp            fault-injection trial harness
tests/                      storage, election, replication, snapshot tests (simulated network)
k8s/                        StatefulSet, services, ConfigMap, Prometheus, Jobs, kind config
scripts/                    local cluster, k8s workflow, election-timeout experiment
docs/                       experiment write-ups and raw results
```

## History

The project started as a single-node, thread-safe map. It then grew a gRPC API, and then a coordinator that sharded keys over stateless nodes with consistent hashing, plus best-effort replication and health-check failover. That design is still in the tree: `kv_server`, `kv_coordinator`, and `docker-compose.legacy.yml`.

Its limits motivated the move to Raft:
- A write could succeed on one replica and be missing on another.
- A replica that was down during a write never caught up.
- The coordinator itself was a single point of failure.
