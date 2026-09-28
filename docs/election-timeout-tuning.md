# Election timeouts under network jitter

**Question:** with heartbeats every 50 ms, how short can the election timeout
be before network jitter starts causing elections that nobody needed? What do
those elections cost in write latency?

## Setup

- kind cluster on Docker Desktop: 3 Raft members, one per worker node, with fsync to PVCs.
- Real kernel-level jitter: `tc netem` on every member's `eth0` (`scripts/k8s.sh netem`).
  It delays each node's outgoing packets, both to peers and to clients.
- Write-only closed-loop load: 16 in-cluster clients, 64 B values (`kv_benchmark --write-ratio=1.0`).
- For each Raft timing config, `scripts/election_tuning.sh` does the following:
  1. Rolls out the config.
  2. Applies netem.
  3. Runs the load.
  4. Reads these counters from Prometheus before and after the run:
     - `raft_elections_started_total{phase="pre_vote"|"vote"}`
     - `raft_leader_changes_total`
- Columns in the tables below:
  - *pre-votes*: election timers that fired.
  - *elections*: real elections, which increment the term.
  - *new_leader*: leader changes.

Raw benchmark output for every run is in [results/election-tuning/](results/election-tuning/).

## Results

### Mild uniform jitter does nothing

With 25 ms ± 25 ms uniform delay (run1), and with 5 ms ± 25 ms paretonormal delay (run3), no election timer fired in any config. That includes the aggressive 150–300 ms timeout. The p99 differences between configs (145 vs. 149 vs. 132 ms in run3) are run-to-run noise.

Heartbeat gaps follow the AppendEntries round trip, because each peer has one RPC in flight. At these delays that round trip stays well under 150 ms.

### Heavy-tailed jitter: 20 ms ± 40 ms, `distribution paretonormal`

The occasional long delay spikes push some heartbeat gaps past 150 ms.

| heartbeat / election timeout | pre-vote | pre-votes | elections | leader changes | put p50 | **put p99** |
|---|---|---|---|---|---|---|
| 50 / 150–300 ms   | off | — | **206** | **61** | 89.6 ms | **666 ms** |
| 50 / 300–600 ms   | off | — | 0 | 0 | 90.6 ms | 250 ms |
| 100 / 600–1200 ms | off | — | 0 | 0 | 88.0 ms | 251 ms |
| 100 / 1000–2000 ms | off | — | 0 | 0 | 91.7 ms | 248 ms |
| 50 / 150–300 ms   | on  | 67 | 2 | 1 | 88.6 ms | 268 ms |
| 100 / 1000–2000 ms | on | 0 | 0 | 0 | 88.7 ms | 250 ms |

120 s per row (run4, run5, run6). Run2 is a shorter 40 s repeat of the pre-vote-on rows, with the same outcome: 2 elections, then 0, and put p99 of 266 vs. 254 ms.

## What the numbers say

1. **The unnecessary elections come from the 150–300 ms timeout.** With pre-vote off, the cluster held 206 elections and changed leader 61 times in two minutes, with nothing actually wrong.
   - Every election stalls writes until a new leader commits its no-op entry.
   - In-flight proposals on the deposed leader come back as "outcome unknown", and clients retry them.

   Raising the minimum timeout to 300 ms removed the elections completely. Put p99 fell from **666 ms to 250 ms (−62%)**, and p50 stayed flat, so only the tail improved.
2. **Above 300 ms, a longer timeout buys nothing under this jitter.** It only slows real failover, because a follower waits at least the minimum timeout before it starts an election (see the chaos results).
3. **Pre-vote hides most of the problem.** With pre-vote on, the 150–300 ms timeout still fired 67 times. But pre-vote and leader stickiness rejected 65 of those attempts without a term bump: the other follower was still hearing from the leader. Only 2 became real elections, and the p99 penalty dropped to about 7% (268 vs. 250 ms).

   The timeout is still wrong in that configuration; pre-vote is just paying for it.

## Configuration chosen

**Heartbeat 50 ms, election timeout 300–600 ms, pre-vote on.** This is the default in [k8s/raft-config.yaml](../k8s/raft-config.yaml).
- It is the shortest timeout that showed no spurious elections under the heavy-tailed profile, so failover stays as fast as possible.
- Pre-vote stays on as defense in depth.

## How to spot this in Prometheus

These signals point to the election timeout, not to a failing node:
- `raft_elections_started_total{phase="pre_vote"}` rises while `raft_check_quorum_stepdowns_total` stays at 0.
- `raft_leader_contact_gap_seconds` has a tail that reaches into the election-timeout range.

The `RaftLeaderFlapping` alert in [k8s/raft_rules.yml](../k8s/raft_rules.yml) fires on more than 3 leader changes in 5 minutes.

*Note:* in run1 and run2, the `leader_chg` column used an older definition of `raft_leader_changes_total`. That definition also counted a follower forgetting and then re-learning the *same* leader around a pre-vote. Later runs count only a real change of leader or term.
