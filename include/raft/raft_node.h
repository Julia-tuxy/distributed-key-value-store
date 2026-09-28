#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "metrics/metrics.h"
#include "raft.pb.h"
#include "raft/state_machine.h"
#include "raft/storage.h"
#include "raft/transport.h"

namespace raft {

struct RaftConfig {
  int id = 0;
  std::vector<int> members;  // every node id in the cluster, including this one
  std::string data_dir;

  int heartbeat_ms = 50;
  int election_timeout_min_ms = 300;
  int election_timeout_max_ms = 600;
  int rpc_timeout_ms = 500;
  bool pre_vote = true;
  bool fsync = true;
  size_t max_entries_per_append = 1024;
  // Snapshot + compact the log once this many applied entries have piled
  // up past the last snapshot (0 disables).
  uint64_t snapshot_threshold = 10000;
  bool log_transitions = false;  // print role / leader changes to stderr
  // Where to register Prometheus metrics; a private registry if null.
  metrics::Registry* metrics = nullptr;
};

enum class Role { kFollower, kPreCandidate, kCandidate, kLeader };
const char* RoleName(Role role);

struct NodeStatus {
  int id = 0;
  Role role = Role::kFollower;
  uint64_t term = 0;
  int leader_id = -1;
  uint64_t commit_index = 0;
  uint64_t last_applied = 0;
  uint64_t last_index = 0;
  uint64_t first_index = 0;  // index of the snapshot sentinel
};

// One member of a Raft cluster.
//
// Threads owned by a node:
//   ticker      -- fires election timeouts, enforces leader check-quorum
//   replicator  -- one per peer; while leader, streams AppendEntries batches
//                  and heartbeats, one RPC in flight per peer
//   flusher     -- fsyncs the WAL in the background (group commit) and
//                  advances durable_index_
//   applier     -- applies committed entries to the StateMachine in order
// plus short-lived threads for vote requests during an election.
//
// All Raft state is guarded by a single mutex mu_. Disk writes happen under
// mu_ (they're just write(2) into the page cache); the expensive fsync runs
// on the flusher thread without mu_.
class RaftNode {
 public:
  RaftNode(RaftConfig config, std::shared_ptr<RaftTransport> transport, StateMachine* sm);
  ~RaftNode();

  void Start();
  void Stop();

  // --- client-facing API -------------------------------------------------

  enum class Code {
    kOk,
    kNotLeader,  // this node isn't the leader; see leader_hint
    kTimeout,    // deadline expired; the command may or may not commit later
    kUnknown,    // lost leadership while waiting; the command may or may not commit
    kShutdown,
  };

  struct ProposeResult {
    Code code = Code::kOk;
    std::string result;   // StateMachine::Apply output when code == kOk
    int leader_hint = -1;
    uint64_t index = 0;
  };

  // Appends `command` to the log and blocks until it has been committed and
  // applied (kOk), or until it's clear this node can't say (other codes).
  ProposeResult Propose(const std::string& command, std::chrono::milliseconds timeout);

  // Blocks until this node can serve a linearizable read from its local
  // state machine: it must be leader, have committed an entry in its
  // current term, hold a valid leader lease (or confirm leadership with a
  // fresh heartbeat round), and have applied up to the commit index it saw
  // when the read arrived. Returns kOk or why not.
  Code WaitForReadable(std::chrono::milliseconds timeout, int* leader_hint);

  // --- peer RPC handlers ---------------------------------------------------

  void HandleRequestVote(const RequestVoteRequest& req, RequestVoteResponse* resp);
  void HandleAppendEntries(const AppendEntriesRequest& req, AppendEntriesResponse* resp);
  void HandleInstallSnapshot(const InstallSnapshotRequest& req, InstallSnapshotResponse* resp);

  NodeStatus Status();
  int id() const { return config_.id; }
  const RaftConfig& config() const { return config_; }

 private:
  using Clock = std::chrono::steady_clock;

  struct PeerState {
    uint64_t next_index = 1;
    uint64_t match_index = 0;
    Clock::time_point last_send{};
    Clock::time_point retry_after{};  // back off after a failed RPC instead of spinning
    Clock::time_point last_ack_send{};  // send time of the newest request the peer answered in our term
  };

  // Hot-path instruments; slow-changing values (indexes, per-peer lag) are
  // read by a scrape-time collector instead.
  struct Instruments {
    metrics::Counter* leader_changes;
    metrics::Counter* pre_votes;
    metrics::Counter* elections;
    metrics::Counter* became_leader;
    metrics::Counter* quorum_stepdowns;
    metrics::Counter* snapshots_taken;
    metrics::Counter* snapshots_installed;
    metrics::Histogram* commit_latency;
    metrics::Histogram* append_rpc_latency;
    metrics::Histogram* fsync_latency;
    metrics::Histogram* leader_contact_gap;
  };
  void InitMetrics();
  void CollectMetrics();

  struct ApplyResult {
    uint64_t term = 0;
    std::string result;
  };

  // ---- log helpers (mu_ held). log_[0] is a sentinel holding the index and
  // term of the last entry covered by the snapshot (0/0 initially).
  uint64_t FirstIndex() const { return log_.front().index(); }
  uint64_t LastIndex() const { return log_.back().index(); }
  uint64_t LastTerm() const { return log_.back().term(); }
  const LogEntry& EntryAt(uint64_t index) const { return log_[index - FirstIndex()]; }
  uint64_t TermAt(uint64_t index) const { return EntryAt(index).term(); }
  bool LogUpToDate(uint64_t last_index, uint64_t last_term) const;

  // ---- state transitions (mu_ held)
  void BecomeFollower(uint64_t term, int leader_id);
  void BecomeLeader();
  void StartElection(bool pre_vote);
  void SetLeader(int leader_id);
  void LogTransition(const std::string& what);
  void PersistHardState();
  void ResetElectionTimer();
  void AppendLocal(LogEntry entry);
  void TruncateLocal(uint64_t first_removed);
  void MaybeAdvanceCommit();
  void CompactLog(uint64_t index, uint64_t term, std::string data);
  Clock::time_point QuorumAckTime(Clock::time_point now) const;
  int Majority() const { return static_cast<int>(config_.members.size()) / 2 + 1; }

  // ---- threads
  void TickerLoop();
  void ReplicatorLoop(int peer);
  void FlusherLoop();
  void ApplyLoop();
  void SendVoteRequest(int peer, RequestVoteRequest req, uint64_t election_id);
  bool ReplicateOnce(std::unique_lock<std::mutex>& lock, int peer);
  bool SendSnapshot(std::unique_lock<std::mutex>& lock, int peer);

  const RaftConfig config_;
  std::shared_ptr<RaftTransport> transport_;
  StateMachine* sm_;
  RaftStorage storage_;
  std::vector<int> peers_;  // members minus self

  std::mutex mu_;
  std::condition_variable replicate_cv_;  // wakes replicators
  std::condition_variable apply_cv_;      // wakes the applier
  std::condition_variable state_cv_;      // wakes client waiters: applied / role / acks changed
  std::condition_variable flush_cv_;      // wakes the flusher
  std::condition_variable durable_cv_;    // durable_index_ advanced

  // Serializes AppendEntries / InstallSnapshot handling on a follower so a
  // retransmitted request can't interleave with the original.
  std::mutex append_mu_;

  // Persistent state (mirrored to storage_ before it's acted on).
  uint64_t current_term_ = 0;
  int voted_for_ = -1;
  std::deque<LogEntry> log_;

  // Volatile state.
  Role role_ = Role::kFollower;
  int leader_id_ = -1;
  int last_known_leader_ = -1;  // last non-(-1) leader, for counting real leader changes
  uint64_t last_known_leader_term_ = 0;
  uint64_t commit_index_ = 0;
  uint64_t last_applied_ = 0;
  Clock::time_point election_deadline_{};
  Clock::time_point last_leader_contact_{};
  std::mt19937_64 rng_;

  // Durability bookkeeping for group commit.
  uint64_t durable_index_ = 0;
  uint64_t truncate_generation_ = 0;

  // Leader state.
  std::map<int, PeerState> peer_state_;
  uint64_t leader_first_index_ = 0;  // index of this term's no-op entry

  // Candidate state.
  uint64_t election_id_ = 0;
  int votes_ = 0;

  // Snapshot state.
  std::shared_ptr<const std::string> snapshot_data_;
  bool pending_restore_ = false;

  // Linearizable reads waiting for a heartbeat round to confirm leadership.
  int read_waiters_ = 0;

  // Results for proposals still being waited on.
  std::unordered_set<uint64_t> waiting_;
  std::unordered_map<uint64_t, ApplyResult> results_;

  // Metrics.
  std::unique_ptr<metrics::Registry> own_registry_;
  metrics::Registry* registry_ = nullptr;
  Instruments m_{};
  int collector_id_ = -1;
  std::map<int, metrics::Gauge*> lag_gauges_, ack_age_gauges_;
  std::deque<std::pair<uint64_t, Clock::time_point>> proposal_times_;  // leader: index -> append time

  bool started_ = false;
  bool stopped_ = false;
  std::vector<std::thread> threads_;
  int outstanding_vote_threads_ = 0;
};

}  // namespace raft
