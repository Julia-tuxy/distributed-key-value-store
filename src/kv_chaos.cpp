// kv_chaos: fault-injection trials against a running kv_raft_server cluster.
//
// Each trial:
//   1. waits for a healthy cluster (a leader, every node reachable and
//      caught up),
//   2. starts writer threads that PUT unique keys continuously and record
//      every write the cluster acknowledged,
//   3. injects one fault -- kill the leader / a follower (via a shell
//      command, so the same tool drives local processes or Kubernetes
//      pods), partition the leader / a follower, add delay+jitter, or drop
//      messages (via the RaftAdmin.SetFaults RPC),
//   4. heals it, lets writes continue, then stops the writers,
//   5. reads back every acknowledged key with a linearizable GET and counts
//      any that are missing or wrong ("lost").
//
// For leader faults it also measures failover: the time from injecting the
// fault to the first write acknowledged by a *different* leader.
//
// After the last trial every key acknowledged in any trial is verified
// again, so a write lost by a later fault (or by a snapshot/restart) is
// still caught.
//
// Usage: kv_chaos [flags]
//   --endpoints=h:p,...        cluster endpoints (default local 3-node cluster)
//   --trials=N                 default 20
//   --faults=a,b,...           cycle through these fault types (default all):
//                              kill-leader, kill-follower, partition-leader,
//                              partition-follower, delay, loss
//   --kill-cmd=CMD             shell command to crash node {id}
//                              (default: scripts/raft_cluster.sh kill {id})
//   --restart-cmd=CMD          shell command to bring node {id} back; empty if
//                              the platform restarts it (Kubernetes)
//                              (default: scripts/raft_cluster.sh restart {id})
//   --writers=N                concurrent writer threads (default 4)
//   --rate=N                   target total writes/sec across writers (0 = as fast as
//                              possible). Pacing never bursts to catch up after a stall.
//   --warmup-ms / --fault-ms / --recover-ms   phase lengths (1000/3000/2000)
//   --delay-ms=N --jitter-ms=N --drop=F       parameters for delay/loss faults
//   --attempt-timeout-ms=N     client per-attempt timeout (default 500)
//   --csv=PATH                 per-trial results
//   --seed=N

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "kv_client_lib.h"
#include "raft.grpc.pb.h"
#include "raft/grpc_transport.h"

namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

struct Options {
  std::string endpoints = "localhost:7001,localhost:7002,localhost:7003";
  int trials = 20;
  std::vector<std::string> faults = {"kill-leader",        "partition-leader", "kill-follower",
                                     "partition-follower", "delay",            "loss"};
  std::string kill_cmd = "scripts/raft_cluster.sh kill {id}";
  std::string restart_cmd = "scripts/raft_cluster.sh restart {id}";
  int writers = 4;
  double rate = 0;
  int warmup_ms = 1000, fault_ms = 3000, recover_ms = 2000;
  int delay_ms = 40, jitter_ms = 30;
  double drop = 0.2;
  int attempt_timeout_ms = 500;
  std::string csv;
  unsigned seed = 1;
};

std::vector<std::string> Split(const std::string& s) {
  std::vector<std::string> out;
  std::stringstream ss(s);
  std::string tok;
  while (std::getline(ss, tok, ',')) {
    if (!tok.empty()) out.push_back(tok);
  }
  return out;
}

Options Parse(int argc, char** argv) {
  Options o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto eq = a.find('=');
    std::string k = a.substr(0, eq), v = eq == std::string::npos ? "" : a.substr(eq + 1);
    if (k == "--endpoints") o.endpoints = v;
    else if (k == "--trials") o.trials = std::stoi(v);
    else if (k == "--faults") o.faults = Split(v);
    else if (k == "--kill-cmd") o.kill_cmd = v;
    else if (k == "--restart-cmd") o.restart_cmd = v;
    else if (k == "--writers") o.writers = std::stoi(v);
    else if (k == "--rate") o.rate = std::stod(v);
    else if (k == "--warmup-ms") o.warmup_ms = std::stoi(v);
    else if (k == "--fault-ms") o.fault_ms = std::stoi(v);
    else if (k == "--recover-ms") o.recover_ms = std::stoi(v);
    else if (k == "--delay-ms") o.delay_ms = std::stoi(v);
    else if (k == "--jitter-ms") o.jitter_ms = std::stoi(v);
    else if (k == "--drop") o.drop = std::stod(v);
    else if (k == "--attempt-timeout-ms") o.attempt_timeout_ms = std::stoi(v);
    else if (k == "--csv") o.csv = v;
    else if (k == "--seed") o.seed = static_cast<unsigned>(std::stoul(v));
    else {
      std::cerr << "unknown flag " << a << " (see the header of kv_chaos.cpp)\n";
      std::exit(2);
    }
  }
  return o;
}

std::string Now() {
  auto t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm tm{};
  localtime_r(&t, &tm);
  std::ostringstream ss;
  ss << std::put_time(&tm, "%H:%M:%S");
  return ss.str();
}

// --- cluster control ---------------------------------------------------------

class Cluster {
 public:
  explicit Cluster(std::vector<std::string> endpoints) : endpoints_(std::move(endpoints)) {
    for (const auto& ep : endpoints_) {
      admin_[ep] = raft::RaftAdmin::NewStub(raft::MakeChannel(ep));
    }
  }

  std::optional<raft::StatusResponse> Status(const std::string& ep) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(500));
    raft::StatusResponse resp;
    if (!admin_[ep]->Status(&ctx, raft::StatusRequest(), &resp).ok()) return std::nullopt;
    return resp;
  }

  // Node id -> endpoint, learned from Status responses.
  std::map<int, std::string> Members() {
    for (const auto& ep : endpoints_) {
      if (auto s = Status(ep)) members_[s->id()] = ep;
    }
    return members_;
  }

  // (id, endpoint) of the node that is leader in the highest term, if any.
  std::optional<std::pair<int, std::string>> Leader() {
    std::optional<std::pair<int, std::string>> best;
    uint64_t best_term = 0;
    for (const auto& ep : endpoints_) {
      auto s = Status(ep);
      if (s && s->role() == "leader" && s->term() >= best_term) {
        best_term = s->term();
        best = std::make_pair(s->id(), ep);
      }
    }
    return best;
  }

  // Every node reachable, one leader that all agree on, logs caught up.
  bool Healthy() {
    int leader = -2;
    uint64_t max_commit = 0, min_applied = UINT64_MAX;
    for (const auto& ep : endpoints_) {
      auto s = Status(ep);
      if (!s || s->leader_id() < 0) return false;
      if (leader == -2) leader = s->leader_id();
      if (s->leader_id() != leader) return false;
      max_commit = std::max(max_commit, s->commit_index());
      min_applied = std::min(min_applied, s->last_applied());
    }
    return max_commit - min_applied < 100;
  }

  bool WaitHealthy(milliseconds timeout) {
    auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
      if (Healthy()) return true;
      std::this_thread::sleep_for(milliseconds(100));
    }
    return false;
  }

  bool SetFaults(const std::string& ep, const raft::FaultConfig& config) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(1000));
    raft::FaultAck ack;
    return admin_[ep]->SetFaults(&ctx, config, &ack).ok();
  }

  void HealAll() {
    for (const auto& ep : endpoints_) SetFaults(ep, raft::FaultConfig());
  }

  const std::vector<std::string>& endpoints() const { return endpoints_; }

 private:
  std::vector<std::string> endpoints_;
  std::map<std::string, std::unique_ptr<raft::RaftAdmin::Stub>> admin_;
  std::map<int, std::string> members_;
};

int RunCommand(std::string tmpl, int id) {
  if (tmpl.empty()) return 0;
  for (size_t pos; (pos = tmpl.find("{id}")) != std::string::npos;) {
    tmpl.replace(pos, 4, std::to_string(id));
  }
  int rc = std::system((tmpl + " >/dev/null 2>&1").c_str());
  if (rc != 0) std::cerr << "  command failed (" << rc << "): " << tmpl << "\n";
  return rc;
}

// --- workload ----------------------------------------------------------------

struct Ack {
  std::string key, value;
  Clock::time_point at;
  std::string via;  // address of the leader that acknowledged it
};

struct TrialResult {
  int trial = 0;
  std::string fault;
  int target = -1, old_leader = -1, new_leader = -1;
  double failover_ms = -1;  // leader faults only
  double max_gap_ms = 0;
  long acked = 0, errors = 0, lost = 0;
};

long VerifyAcked(const std::vector<std::string>& endpoints, const std::vector<Ack>& acks,
                 int threads = 8) {
  std::atomic<long> lost{0};
  std::atomic<size_t> next{0};
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; ++t) {
    pool.emplace_back([&] {
      kv::ClientOptions opts;
      opts.op_timeout = milliseconds(15000);
      kv::KvClient client(endpoints, opts);
      for (size_t i = next++; i < acks.size(); i = next++) {
        std::string value;
        bool found = false;
        auto s = client.Get(acks[i].key, &value, &found);
        if (!s.ok() || !found || value != acks[i].value) {
          if (lost < 10) {
            std::cerr << "  LOST " << acks[i].key << ": "
                      << (!s.ok() ? "read failed: " + s.error_message()
                                  : !found ? "not found" : "value " + value)
                      << "\n";
          }
          ++lost;
        }
      }
    });
  }
  for (auto& t : pool) t.join();
  return lost.load();
}

double Median(std::vector<double> v) {
  if (v.empty()) return -1;
  std::sort(v.begin(), v.end());
  return v.size() % 2 ? v[v.size() / 2] : (v[v.size() / 2 - 1] + v[v.size() / 2]) / 2;
}

// Nearest-rank percentile.
double Pct(std::vector<double> v, double p) {
  if (v.empty()) return -1;
  std::sort(v.begin(), v.end());
  size_t rank = static_cast<size_t>(std::ceil(p * static_cast<double>(v.size())));
  return v[std::min(v.size(), std::max<size_t>(rank, 1)) - 1];
}

}  // namespace

int main(int argc, char** argv) {
  Options o = Parse(argc, argv);
  auto endpoints = kv::KvClient::ParseEndpoints(o.endpoints);
  Cluster cluster(endpoints);
  std::mt19937 rng(o.seed);
  const std::string run_id = std::to_string(std::chrono::duration_cast<std::chrono::seconds>(
                                                std::chrono::system_clock::now().time_since_epoch())
                                                .count());

  std::ofstream csv;
  if (!o.csv.empty()) {
    csv.open(o.csv);
    csv << "trial,fault,target,old_leader,new_leader,failover_ms,max_gap_ms,acked,errors,lost\n";
  }

  cluster.HealAll();
  if (!cluster.WaitHealthy(milliseconds(60000))) {
    std::cerr << "cluster not healthy at start\n";
    return 1;
  }

  std::vector<TrialResult> results;
  std::vector<Ack> all_acks;

  for (int trial = 1; trial <= o.trials; ++trial) {
    TrialResult r;
    r.trial = trial;
    r.fault = o.faults[(trial - 1) % o.faults.size()];

    if (!cluster.WaitHealthy(milliseconds(90000))) {
      std::cerr << "[" << Now() << "] trial " << trial << ": cluster did not recover, aborting\n";
      break;
    }
    auto members = cluster.Members();
    auto leader = cluster.Leader();
    if (!leader) continue;
    r.old_leader = leader->first;
    const std::string old_leader_ep = leader->second;
    std::vector<int> followers;
    for (const auto& [id, ep] : members) {
      if (id != r.old_leader) followers.push_back(id);
    }

    // --- writers
    std::atomic<bool> stop{false};
    std::mutex acks_mu;
    std::vector<Ack> acks;
    std::atomic<long> errors{0};
    std::vector<std::thread> writers;
    for (int w = 0; w < o.writers; ++w) {
      writers.emplace_back([&, w] {
        kv::ClientOptions opts;
        opts.op_timeout = milliseconds(10000);
        opts.attempt_timeout = milliseconds(o.attempt_timeout_ms);
        kv::KvClient client(endpoints, opts);
        const auto interval = o.rate > 0 ? std::chrono::duration_cast<Clock::duration>(
                                               std::chrono::duration<double>(o.writers / o.rate))
                                         : Clock::duration::zero();
        auto next = Clock::now();
        for (long seq = 0; !stop; ++seq) {
          if (o.rate > 0) {
            next = std::max(next + interval, Clock::now() - interval);
            std::this_thread::sleep_until(next);
          }
          std::string key = "chaos-" + run_id + "-t" + std::to_string(trial) + "-w" +
                            std::to_string(w) + "-" + std::to_string(seq);
          std::string value = "v" + std::to_string(seq);
          auto s = client.Put(key, value);
          if (s.ok()) {
            Ack a{key, value, Clock::now(), client.leader()};
            std::lock_guard<std::mutex> lock(acks_mu);
            acks.push_back(std::move(a));
          } else {
            ++errors;  // outcome unknown -- not counted as acknowledged
          }
        }
      });
    }

    std::this_thread::sleep_for(milliseconds(o.warmup_ms));

    // --- inject
    const auto t_fault = Clock::now();
    int killed = -1;
    std::vector<std::string> faulted;
    if (r.fault == "kill-leader" || r.fault == "kill-follower") {
      r.target = r.fault == "kill-leader" ? r.old_leader
                                          : followers[rng() % followers.size()];
      if (RunCommand(o.kill_cmd, r.target) != 0) {
        std::cerr << "kill command failed; aborting so no trial is silently fault-free\n";
        return 2;
      }
      killed = r.target;
      // Confirm the node actually went away.
      bool gone = false;
      for (int i = 0; i < 50 && !gone; ++i) {
        gone = !cluster.Status(members[r.target]).has_value();
        if (!gone) std::this_thread::sleep_for(milliseconds(100));
      }
      if (!gone) {
        std::cerr << "node " << r.target << " still answering 5 s after kill; aborting\n";
        return 2;
      }
    } else if (r.fault == "partition-leader" || r.fault == "partition-follower") {
      r.target = r.fault == "partition-leader" ? r.old_leader
                                               : followers[rng() % followers.size()];
      raft::FaultConfig isolated;
      for (const auto& [id, ep] : members) {
        if (id == r.target) continue;
        isolated.add_blocked_peers(id);
        raft::FaultConfig other;
        other.add_blocked_peers(r.target);
        cluster.SetFaults(ep, other);
      }
      cluster.SetFaults(members[r.target], isolated);
    } else if (r.fault == "delay" || r.fault == "loss") {
      raft::FaultConfig cfg;
      if (r.fault == "delay") {
        cfg.set_delay_ms(static_cast<uint32_t>(o.delay_ms));
        cfg.set_jitter_ms(static_cast<uint32_t>(o.jitter_ms));
      } else {
        cfg.set_drop_rate(o.drop);
      }
      for (const auto& [id, ep] : members) cluster.SetFaults(ep, cfg);
    } else {
      std::cerr << "unknown fault " << r.fault << "\n";
      return 2;
    }

    std::this_thread::sleep_for(milliseconds(o.fault_ms));

    // --- heal
    const auto t_heal = Clock::now();
    cluster.HealAll();
    if (killed >= 0) RunCommand(o.restart_cmd, killed);
    std::this_thread::sleep_for(milliseconds(o.recover_ms));
    stop = true;
    for (auto& t : writers) t.join();

    // --- measure
    std::sort(acks.begin(), acks.end(), [](const Ack& a, const Ack& b) { return a.at < b.at; });
    r.acked = static_cast<long>(acks.size());
    r.errors = errors.load();
    const bool leader_fault = r.fault == "kill-leader" || r.fault == "partition-leader";
    Clock::time_point prev = t_fault;
    for (const auto& a : acks) {
      if (a.at < t_fault) continue;
      r.max_gap_ms = std::max(r.max_gap_ms, std::chrono::duration<double, std::milli>(a.at - prev).count());
      prev = a.at;
      if (leader_fault && r.failover_ms < 0 && a.via != old_leader_ep) {
        r.failover_ms = std::chrono::duration<double, std::milli>(a.at - t_fault).count();
      }
    }
    (void)t_heal;

    if (!cluster.WaitHealthy(milliseconds(90000))) {
      std::cerr << "  cluster did not become healthy after trial " << trial << "\n";
    }
    if (auto l = cluster.Leader()) r.new_leader = l->first;
    r.lost = VerifyAcked(endpoints, acks);
    all_acks.insert(all_acks.end(), acks.begin(), acks.end());

    std::cout << "[" << Now() << "] trial " << std::setw(3) << trial << "  " << std::left
              << std::setw(19) << r.fault << std::right << " target=" << std::setw(2) << r.target
              << " leader " << r.old_leader << "->" << r.new_leader << "  failover="
              << (r.failover_ms < 0 ? std::string("   -  ") : std::to_string(static_cast<int>(r.failover_ms)) + "ms")
              << "  max_gap=" << static_cast<int>(r.max_gap_ms) << "ms  acked=" << r.acked
              << " errors=" << r.errors << " lost=" << r.lost << std::endl;
    if (csv) {
      csv << r.trial << "," << r.fault << "," << r.target << "," << r.old_leader << ","
          << r.new_leader << "," << std::fixed << std::setprecision(1) << r.failover_ms << ","
          << r.max_gap_ms << "," << r.acked << "," << r.errors << "," << r.lost << "\n";
      csv.flush();
    }
    results.push_back(r);
  }

  // --- final re-verification of every acknowledged write from every trial
  std::cout << "\nRe-verifying all " << all_acks.size() << " acknowledged writes..." << std::endl;
  cluster.WaitHealthy(milliseconds(60000));
  long final_lost = VerifyAcked(endpoints, all_acks);

  // --- summary
  std::map<std::string, std::vector<double>> failovers, gaps;
  long acked = 0, lost = 0, errors = 0;
  std::vector<double> all_failovers;
  for (const auto& r : results) {
    if (r.failover_ms >= 0) {
      failovers[r.fault].push_back(r.failover_ms);
      all_failovers.push_back(r.failover_ms);
    }
    gaps[r.fault].push_back(r.max_gap_ms);
    acked += r.acked;
    lost += r.lost;
    errors += r.errors;
  }
  std::cout << "\n" << std::left << std::setw(20) << "fault" << std::right << std::setw(8) << "trials"
            << std::setw(16) << "failover p50" << std::setw(14) << "failover p90" << std::setw(14)
            << "max-gap p50" << "\n";
  for (const auto& f : o.faults) {
    if (!gaps.count(f)) continue;
    auto fmt = [](double v) { return v < 0 ? std::string("-") : std::to_string(static_cast<int>(v)) + " ms"; };
    std::cout << std::left << std::setw(20) << f << std::right << std::setw(8) << gaps[f].size()
              << std::setw(16) << fmt(Median(failovers[f])) << std::setw(14)
              << fmt(Pct(failovers[f], 0.9)) << std::setw(14) << fmt(Median(gaps[f])) << "\n";
  }
  std::cout << "\ntrials: " << results.size() << "   leader failovers: " << all_failovers.size()
            << "   median failover: " << static_cast<int>(Median(all_failovers)) << " ms"
            << "   p90: " << static_cast<int>(Pct(all_failovers, 0.9)) << " ms\n"
            << "acknowledged writes: " << acked << "   lost (per-trial check): " << lost
            << "   lost (final re-check): " << final_lost
            << "   failed/unknown-outcome writes: " << errors << "\n";
  return (lost == 0 && final_lost == 0) ? 0 : 1;
}
