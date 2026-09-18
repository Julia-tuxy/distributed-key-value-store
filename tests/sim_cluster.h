#pragma once

// In-process Raft cluster for tests: nodes talk through SimNetwork, which
// calls the target node's handler directly but can delay, drop, and
// partition messages, and nodes can be crashed and restarted from their
// on-disk state.

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <thread>
#include <vector>

#include "raft/raft_node.h"
#include "test_util.h"

namespace testing {

using namespace std::chrono_literals;

// Records every command applied, in order -- lets tests compare the exact
// applied sequence across nodes.
class RecordingStateMachine : public raft::StateMachine {
 public:
  std::string Apply(const std::string& command) override {
    std::lock_guard<std::mutex> lock(mu_);
    applied_.push_back(command);
    return "applied:" + command;
  }
  std::string TakeSnapshot() override {
    std::lock_guard<std::mutex> lock(mu_);
    std::string out;
    for (const auto& c : applied_) out += c + "\n";
    return out;
  }
  void Restore(const std::string& snapshot) override {
    std::lock_guard<std::mutex> lock(mu_);
    applied_.clear();
    std::stringstream ss(snapshot);
    std::string line;
    while (std::getline(ss, line)) applied_.push_back(line);
  }
  std::vector<std::string> Applied() {
    std::lock_guard<std::mutex> lock(mu_);
    return applied_;
  }

 private:
  std::mutex mu_;
  std::vector<std::string> applied_;
};

class SimNetwork {
 public:
  void Register(int id, std::shared_ptr<raft::RaftNode> node) {
    std::lock_guard<std::mutex> lock(mu_);
    nodes_[id] = std::move(node);
  }
  void Unregister(int id) {
    std::lock_guard<std::mutex> lock(mu_);
    nodes_.erase(id);
  }
  // Cuts (or restores) both directions between a and b.
  void SetLink(int a, int b, bool up) {
    std::lock_guard<std::mutex> lock(mu_);
    if (up) {
      blocked_.erase({a, b});
      blocked_.erase({b, a});
    } else {
      blocked_.insert({a, b});
      blocked_.insert({b, a});
    }
  }
  void Isolate(int id, const std::vector<int>& all) {
    for (int other : all) {
      if (other != id) SetLink(id, other, false);
    }
  }
  void HealAll() {
    std::lock_guard<std::mutex> lock(mu_);
    blocked_.clear();
  }
  void SetDropRate(double p) {
    std::lock_guard<std::mutex> lock(mu_);
    drop_rate_ = p;
  }
  void SetDelay(int min_ms, int max_ms) {
    std::lock_guard<std::mutex> lock(mu_);
    delay_min_ms_ = min_ms;
    delay_max_ms_ = max_ms;
  }

  // Delivers one RPC from `from` to `to`. Returns false (after waiting out
  // the timeout, like a real lost message) if the link is down or the
  // request/response is dropped.
  template <typename Fn>
  bool Deliver(int from, int to, std::chrono::milliseconds timeout, Fn&& handler_call) {
    std::shared_ptr<raft::RaftNode> target;
    int delay_ms = 0;
    bool drop = false;
    {
      std::lock_guard<std::mutex> lock(mu_);
      auto it = nodes_.find(to);
      if (it != nodes_.end() && !blocked_.count({from, to})) target = it->second;
      delay_ms = RandomDelayLocked();
      drop = Chance(drop_rate_);
    }
    if (!target || drop) {
      std::this_thread::sleep_for(timeout);
      return false;
    }
    if (delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    handler_call(*target);
    {
      std::lock_guard<std::mutex> lock(mu_);
      delay_ms = RandomDelayLocked();
      drop = Chance(drop_rate_) || blocked_.count({to, from}) || !nodes_.count(from);
    }
    if (drop) {
      std::this_thread::sleep_for(timeout);
      return false;
    }
    if (delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    return true;
  }

  std::shared_ptr<raft::RaftTransport> TransportFor(int id);

 private:
  int RandomDelayLocked() {
    if (delay_max_ms_ <= 0) return 0;
    std::uniform_int_distribution<int> d(delay_min_ms_, delay_max_ms_);
    return d(rng_);
  }
  bool Chance(double p) {
    if (p <= 0) return false;
    std::uniform_real_distribution<double> d(0, 1);
    return d(rng_) < p;
  }

  std::mutex mu_;
  std::map<int, std::shared_ptr<raft::RaftNode>> nodes_;
  std::set<std::pair<int, int>> blocked_;
  double drop_rate_ = 0;
  int delay_min_ms_ = 0, delay_max_ms_ = 0;
  std::mt19937 rng_{12345};
};

class SimTransport : public raft::RaftTransport {
 public:
  SimTransport(SimNetwork* net, int self) : net_(net), self_(self) {}

  bool RequestVote(int peer, const raft::RequestVoteRequest& req, raft::RequestVoteResponse* resp,
                   std::chrono::milliseconds timeout) override {
    raft::RequestVoteResponse out;
    bool ok = net_->Deliver(self_, peer, timeout,
                            [&](raft::RaftNode& n) { n.HandleRequestVote(req, &out); });
    if (ok) *resp = out;
    return ok;
  }
  bool AppendEntries(int peer, const raft::AppendEntriesRequest& req,
                     raft::AppendEntriesResponse* resp, std::chrono::milliseconds timeout) override {
    raft::AppendEntriesResponse out;
    bool ok = net_->Deliver(self_, peer, timeout,
                            [&](raft::RaftNode& n) { n.HandleAppendEntries(req, &out); });
    if (ok) *resp = out;
    return ok;
  }
  bool InstallSnapshot(int peer, const raft::InstallSnapshotRequest& req,
                       raft::InstallSnapshotResponse* resp,
                       std::chrono::milliseconds timeout) override {
    raft::InstallSnapshotResponse out;
    bool ok = net_->Deliver(self_, peer, timeout,
                            [&](raft::RaftNode& n) { n.HandleInstallSnapshot(req, &out); });
    if (ok) *resp = out;
    return ok;
  }

 private:
  SimNetwork* net_;
  int self_;
};

inline std::shared_ptr<raft::RaftTransport> SimNetwork::TransportFor(int id) {
  return std::make_shared<SimTransport>(this, id);
}

class SimCluster {
 public:
  explicit SimCluster(int n, raft::RaftConfig base = DefaultConfig()) : base_(std::move(base)) {
    for (int i = 0; i < n; ++i) ids_.push_back(i);
    for (int i = 0; i < n; ++i) {
      dirs_.push_back(TempDir("node" + std::to_string(i)));
      sms_.push_back(nullptr);
      nodes_.push_back(nullptr);
    }
    for (int i = 0; i < n; ++i) Start(i);
  }

  ~SimCluster() {
    for (int i = 0; i < static_cast<int>(nodes_.size()); ++i) Crash(i);
  }

  static raft::RaftConfig DefaultConfig() {
    raft::RaftConfig c;
    c.heartbeat_ms = 20;
    c.election_timeout_min_ms = 100;
    c.election_timeout_max_ms = 200;
    c.rpc_timeout_ms = 60;
    c.fsync = false;
    return c;
  }

  void Start(int i) {
    raft::RaftConfig c = base_;
    c.id = i;
    c.members = ids_;
    c.data_dir = dirs_[i];
    auto sm = std::make_unique<RecordingStateMachine>();
    auto node = std::make_shared<raft::RaftNode>(c, net_.TransportFor(i), sm.get());
    {
      std::lock_guard<std::mutex> lock(nodes_mu_);
      sms_[i] = std::move(sm);
      nodes_[i] = node;
    }
    net_.Register(i, node);
    node->Start();
  }

  // Kill the node; its data directory survives for a later Start(i).
  void Crash(int i) {
    std::shared_ptr<raft::RaftNode> node;
    {
      std::lock_guard<std::mutex> lock(nodes_mu_);
      node = std::move(nodes_[i]);
      nodes_[i].reset();
    }
    if (!node) return;
    net_.Unregister(i);
    node->Stop();
    // The state machine outlives the node object only while someone still
    // holds the node; keep the old one until the next Start(i) replaces it.
  }

  bool Alive(int i) {
    std::lock_guard<std::mutex> lock(nodes_mu_);
    return nodes_[i] != nullptr;
  }
  // Safe to call concurrently with Crash/Start; may return null.
  std::shared_ptr<raft::RaftNode> NodePtr(int i) {
    std::lock_guard<std::mutex> lock(nodes_mu_);
    return nodes_[i];
  }
  raft::RaftNode* Node(int i) { return NodePtr(i).get(); }
  RecordingStateMachine* Sm(int i) {
    std::lock_guard<std::mutex> lock(nodes_mu_);
    return sms_[i].get();
  }
  SimNetwork& Net() { return net_; }
  const std::vector<int>& Ids() const { return ids_; }
  int Size() const { return static_cast<int>(ids_.size()); }

  // Waits until exactly one live node considers itself leader of the
  // highest term, and returns its id (-1 on timeout). Also fails the test
  // if two nodes ever claim leadership of the same term.
  int WaitForLeader(std::chrono::milliseconds timeout = 3000ms) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      std::map<uint64_t, std::vector<int>> leaders_by_term;
      for (int i : ids_) {
        auto node = NodePtr(i);
        if (!node) continue;
        auto s = node->Status();
        if (s.role == raft::Role::kLeader) leaders_by_term[s.term].push_back(i);
      }
      for (const auto& [term, ls] : leaders_by_term) {
        if (ls.size() > 1) {
          std::cerr << "two leaders in term " << term << "\n";
          ++Failures();
        }
      }
      if (!leaders_by_term.empty()) return leaders_by_term.rbegin()->second.front();
      std::this_thread::sleep_for(10ms);
    }
    return -1;
  }

  // Proposes through whichever node is leader, retrying across leader
  // changes. Returns true once a proposal is acknowledged.
  bool Propose(const std::string& cmd, std::chrono::milliseconds timeout = 3000ms) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      int leader = WaitForLeader(500ms);
      auto node = leader < 0 ? nullptr : NodePtr(leader);
      if (!node) continue;
      auto r = node->Propose(cmd, 500ms);
      if (r.code == raft::RaftNode::Code::kOk) return true;
      std::this_thread::sleep_for(10ms);
    }
    return false;
  }

  // Waits until every live node has applied at least `count` commands.
  bool WaitApplied(size_t count, std::chrono::milliseconds timeout = 3000ms) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      bool all = true;
      for (int i : ids_) {
        if (Alive(i) && Sm(i)->Applied().size() < count) all = false;
      }
      if (all) return true;
      std::this_thread::sleep_for(10ms);
    }
    return false;
  }

 private:
  raft::RaftConfig base_;
  SimNetwork net_;
  std::vector<int> ids_;
  std::vector<std::string> dirs_;
  std::vector<std::unique_ptr<RecordingStateMachine>> sms_;
  std::mutex nodes_mu_;
  std::vector<std::shared_ptr<raft::RaftNode>> nodes_;
};

}  // namespace testing
