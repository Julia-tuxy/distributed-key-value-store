#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include "raft.pb.h"
#include "raft/transport.h"

namespace raft {

// Runtime-configurable network faults for one node's peer traffic (see
// FaultConfig in raft.proto). Shared by the outgoing transport wrapper and
// the incoming RPC handlers, so a single SetFaults() call shapes both
// directions of every link this node has.
class FaultInjector {
 public:
  void Set(const FaultConfig& config) {
    std::lock_guard<std::mutex> lock(mu_);
    config_ = config;
    blocked_ = std::set<int>(config.blocked_peers().begin(), config.blocked_peers().end());
  }

  FaultConfig Get() {
    std::lock_guard<std::mutex> lock(mu_);
    return config_;
  }

  bool Blocked(int peer) {
    std::lock_guard<std::mutex> lock(mu_);
    return blocked_.count(peer) > 0;
  }

  // Rolls the dice for one message.
  bool Drop() {
    std::lock_guard<std::mutex> lock(mu_);
    if (config_.drop_rate() <= 0) return false;
    return std::uniform_real_distribution<double>(0, 1)(rng_) < config_.drop_rate();
  }

  std::chrono::milliseconds Delay() {
    std::lock_guard<std::mutex> lock(mu_);
    int base = static_cast<int>(config_.delay_ms());
    int jitter = static_cast<int>(config_.jitter_ms());
    if (base == 0 && jitter == 0) return std::chrono::milliseconds(0);
    int d = base + (jitter > 0 ? std::uniform_int_distribution<int>(-jitter, jitter)(rng_) : 0);
    return std::chrono::milliseconds(std::max(0, d));
  }

 private:
  std::mutex mu_;
  FaultConfig config_;
  std::set<int> blocked_;
  std::mt19937 rng_{std::random_device{}()};
};

// Wraps a real transport, applying the injector to outgoing requests. A
// "lost" message costs the caller its full timeout, exactly like a request
// that vanished on the wire.
class FaultyTransport : public RaftTransport {
 public:
  FaultyTransport(std::shared_ptr<RaftTransport> inner, std::shared_ptr<FaultInjector> faults)
      : inner_(std::move(inner)), faults_(std::move(faults)) {}

  bool RequestVote(int peer, const RequestVoteRequest& req, RequestVoteResponse* resp,
                   std::chrono::milliseconds timeout) override {
    return Run(peer, timeout, [&](auto t) { return inner_->RequestVote(peer, req, resp, t); });
  }
  bool AppendEntries(int peer, const AppendEntriesRequest& req, AppendEntriesResponse* resp,
                     std::chrono::milliseconds timeout) override {
    return Run(peer, timeout, [&](auto t) { return inner_->AppendEntries(peer, req, resp, t); });
  }
  bool InstallSnapshot(int peer, const InstallSnapshotRequest& req, InstallSnapshotResponse* resp,
                       std::chrono::milliseconds timeout) override {
    return Run(peer, timeout, [&](auto t) { return inner_->InstallSnapshot(peer, req, resp, t); });
  }

 private:
  template <typename Fn>
  bool Run(int peer, std::chrono::milliseconds timeout, Fn&& call) {
    if (faults_->Blocked(peer) || faults_->Drop()) {
      std::this_thread::sleep_for(timeout);
      return false;
    }
    auto delay = faults_->Delay();
    if (delay >= timeout) {
      std::this_thread::sleep_for(timeout);
      return false;
    }
    if (delay.count() > 0) std::this_thread::sleep_for(delay);
    return call(timeout - delay);
  }

  std::shared_ptr<RaftTransport> inner_;
  std::shared_ptr<FaultInjector> faults_;
};

}  // namespace raft
