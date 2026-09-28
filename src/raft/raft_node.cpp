#include "raft/raft_node.h"

#include <algorithm>
#include <cstdlib>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace raft {

using std::chrono::milliseconds;

const char* RoleName(Role role) {
  switch (role) {
    case Role::kFollower: return "follower";
    case Role::kPreCandidate: return "pre-candidate";
    case Role::kCandidate: return "candidate";
    case Role::kLeader: return "leader";
  }
  return "?";
}

RaftNode::RaftNode(RaftConfig config, std::shared_ptr<RaftTransport> transport, StateMachine* sm)
    : config_(std::move(config)),
      transport_(std::move(transport)),
      sm_(sm),
      storage_(config_.data_dir, config_.fsync),
      rng_(std::random_device{}() ^ (static_cast<uint64_t>(config_.id) << 32)) {
  for (int m : config_.members) {
    if (m != config_.id) peers_.push_back(m);
  }
  InitMetrics();
}

RaftNode::~RaftNode() {
  Stop();
  registry_->RemoveCollector(collector_id_);
}

void RaftNode::InitMetrics() {
  if (config_.metrics != nullptr) {
    registry_ = config_.metrics;
  } else {
    own_registry_ = std::make_unique<metrics::Registry>();
    registry_ = own_registry_.get();
  }
  auto& r = *registry_;
  m_.leader_changes = r.GetCounter(
      "raft_leader_changes_total",
      "Times this node learned of a new leader or leader term (including itself)");
  m_.pre_votes = r.GetCounter("raft_elections_started_total",
                              "Election attempts started by this node", {{"phase", "pre_vote"}});
  m_.elections = r.GetCounter("raft_elections_started_total",
                              "Election attempts started by this node", {{"phase", "vote"}});
  m_.became_leader = r.GetCounter("raft_became_leader_total", "Times this node won an election");
  m_.quorum_stepdowns = r.GetCounter("raft_check_quorum_stepdowns_total",
                                     "Times this leader stepped down after losing its quorum");
  m_.snapshots_taken = r.GetCounter("raft_snapshots_taken_total", "Local log compactions");
  m_.snapshots_installed =
      r.GetCounter("raft_snapshots_installed_total", "Snapshots received from the leader");
  m_.commit_latency = r.GetHistogram(
      "raft_commit_latency_seconds",
      "Leader: time from appending a client command to the log until it is committed",
      metrics::LatencyBuckets());
  m_.append_rpc_latency = r.GetHistogram("raft_append_entries_rpc_seconds",
                                         "Leader: AppendEntries round-trip time (successful RPCs)",
                                         metrics::LatencyBuckets());
  m_.fsync_latency =
      r.GetHistogram("raft_wal_fsync_seconds", "WAL fsync duration", metrics::LatencyBuckets());
  m_.leader_contact_gap = r.GetHistogram(
      "raft_leader_contact_gap_seconds",
      "Follower: time between consecutive AppendEntries from the same leader. Gaps near the "
      "election timeout are what trigger spurious elections",
      {0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5, 0.75, 1, 1.5, 2, 5});
  for (int p : peers_) {
    metrics::Labels l{{"peer", std::to_string(p)}};
    lag_gauges_[p] = r.GetGauge("raft_replication_lag_entries",
                                "Leader: entries the peer is behind the leader's last log index", l);
    ack_age_gauges_[p] = r.GetGauge(
        "raft_peer_ack_age_seconds",
        "Leader: age of the newest AppendEntries the peer has acknowledged", l);
  }
  collector_id_ = r.AddCollector([this] { CollectMetrics(); });
}

void RaftNode::CollectMetrics() {
  std::lock_guard<std::mutex> lock(mu_);
  if (log_.empty()) return;
  auto& r = *registry_;
  r.GetGauge("raft_term", "Current term")->Set(static_cast<double>(current_term_));
  r.GetGauge("raft_role", "0=follower 1=pre-candidate 2=candidate 3=leader")
      ->Set(static_cast<double>(static_cast<int>(role_)));
  r.GetGauge("raft_is_leader", "1 if this node is the leader")->Set(role_ == Role::kLeader ? 1 : 0);
  r.GetGauge("raft_leader_id", "Id of the leader this node follows (-1 if unknown)")
      ->Set(leader_id_);
  r.GetGauge("raft_commit_index", "Highest committed log index")->Set(static_cast<double>(commit_index_));
  r.GetGauge("raft_applied_index", "Highest applied log index")->Set(static_cast<double>(last_applied_));
  r.GetGauge("raft_last_log_index", "Last index in the local log")->Set(static_cast<double>(LastIndex()));
  r.GetGauge("raft_snapshot_index", "Last index covered by the snapshot")
      ->Set(static_cast<double>(FirstIndex()));
  r.GetGauge("raft_apply_lag_entries", "Committed entries not yet applied")
      ->Set(static_cast<double>(commit_index_ - last_applied_));
  auto now = Clock::now();
  for (int p : peers_) {
    const auto& ps = peer_state_.at(p);
    bool leader = role_ == Role::kLeader;
    lag_gauges_[p]->Set(leader ? static_cast<double>(LastIndex() - std::min(ps.match_index, LastIndex())) : 0);
    ack_age_gauges_[p]->Set(
        leader ? std::chrono::duration<double>(now - ps.last_ack_send).count() : 0);
  }
}

void RaftNode::Start() {
  std::unique_lock<std::mutex> lock(mu_);
  if (started_) return;

  HardState hs;
  SnapshotMeta meta;
  std::string snapshot;
  std::vector<LogEntry> entries;
  storage_.Load(&hs, &meta, &snapshot, &entries);

  current_term_ = hs.term;
  voted_for_ = hs.voted_for;

  log_.clear();
  LogEntry sentinel;
  sentinel.set_index(meta.last_index);
  sentinel.set_term(meta.last_term);
  log_.push_back(sentinel);
  for (auto& e : entries) log_.push_back(std::move(e));

  if (meta.last_index > 0) {
    snapshot_data_ = std::make_shared<const std::string>(snapshot);
    sm_->Restore(snapshot);
  }
  commit_index_ = meta.last_index;
  last_applied_ = meta.last_index;
  durable_index_ = LastIndex();

  role_ = Role::kFollower;
  leader_id_ = -1;
  for (int p : peers_) peer_state_[p] = PeerState{};
  ResetElectionTimer();

  started_ = true;
  threads_.emplace_back(&RaftNode::TickerLoop, this);
  threads_.emplace_back(&RaftNode::FlusherLoop, this);
  threads_.emplace_back(&RaftNode::ApplyLoop, this);
  for (int p : peers_) threads_.emplace_back(&RaftNode::ReplicatorLoop, this, p);
}

void RaftNode::Stop() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!started_ || stopped_) return;
    stopped_ = true;
    replicate_cv_.notify_all();
    apply_cv_.notify_all();
    state_cv_.notify_all();
    flush_cv_.notify_all();
    durable_cv_.notify_all();
  }
  for (auto& t : threads_) t.join();
  threads_.clear();
  std::unique_lock<std::mutex> lock(mu_);
  state_cv_.wait(lock, [&] { return outstanding_vote_threads_ == 0; });
}

NodeStatus RaftNode::Status() {
  std::lock_guard<std::mutex> lock(mu_);
  NodeStatus s;
  s.id = config_.id;
  s.role = role_;
  s.term = current_term_;
  s.leader_id = leader_id_;
  s.commit_index = commit_index_;
  s.last_applied = last_applied_;
  s.last_index = log_.empty() ? 0 : LastIndex();
  s.first_index = log_.empty() ? 0 : FirstIndex();
  return s;
}

// ---------------------------------------------------------------------------
// Helpers (mu_ held)
// ---------------------------------------------------------------------------

bool RaftNode::LogUpToDate(uint64_t last_index, uint64_t last_term) const {
  return last_term > LastTerm() || (last_term == LastTerm() && last_index >= LastIndex());
}

void RaftNode::ResetElectionTimer() {
  std::uniform_int_distribution<int> dist(config_.election_timeout_min_ms,
                                          config_.election_timeout_max_ms);
  election_deadline_ = Clock::now() + milliseconds(dist(rng_));
}

void RaftNode::PersistHardState() { storage_.SaveHardState({current_term_, voted_for_}); }

void RaftNode::SetLeader(int leader_id) {
  if (leader_id == leader_id_) return;
  leader_id_ = leader_id;
  // Forgetting the leader (e.g. a follower whose timer fired starts a
  // pre-vote) and then hearing from the same leader again is not a change.
  if (leader_id != -1 &&
      (leader_id != last_known_leader_ || current_term_ != last_known_leader_term_)) {
    last_known_leader_ = leader_id;
    last_known_leader_term_ = current_term_;
    m_.leader_changes->Inc();
    LogTransition("leader is now " + std::to_string(leader_id) + " (term " +
                  std::to_string(current_term_) + ")");
  }
}

void RaftNode::LogTransition(const std::string& what) {
  if (!config_.log_transitions) return;
  auto now = std::chrono::system_clock::now();
  auto t = std::chrono::system_clock::to_time_t(now);
  auto ms = std::chrono::duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000;
  std::tm tm{};
  gmtime_r(&t, &tm);
  std::ostringstream line;
  line << std::put_time(&tm, "%H:%M:%S") << "." << std::setw(3) << std::setfill('0') << ms
       << " [node " << config_.id << "] " << what << "\n";
  std::cerr << line.str();
}

void RaftNode::AppendLocal(LogEntry entry) {
  storage_.Append(entry);
  log_.push_back(std::move(entry));
  flush_cv_.notify_one();
}

void RaftNode::TruncateLocal(uint64_t first_removed) {
  if (first_removed <= commit_index_) {
    // Raft guarantees committed entries are never overwritten; reaching
    // this means a bug, and continuing would silently corrupt data.
    std::cerr << "FATAL: node " << config_.id << " asked to truncate committed index "
              << first_removed << " (commit=" << commit_index_ << ")\n";
    std::abort();
  }
  storage_.TruncateSuffix(first_removed);
  log_.erase(log_.begin() + static_cast<long>(first_removed - FirstIndex()), log_.end());
  durable_index_ = std::min(durable_index_, LastIndex());
  ++truncate_generation_;
}

void RaftNode::CompactLog(uint64_t index, uint64_t term, std::string data) {
  std::vector<LogEntry> retained(log_.begin() + static_cast<long>(index - FirstIndex()) + 1,
                                 log_.end());
  storage_.SaveSnapshot({index, term}, data, retained);
  log_.erase(log_.begin(), log_.begin() + static_cast<long>(index - FirstIndex()));
  LogEntry sentinel;
  sentinel.set_index(index);
  sentinel.set_term(term);
  log_.front() = std::move(sentinel);
  snapshot_data_ = std::make_shared<const std::string>(std::move(data));
  m_.snapshots_taken->Inc();
  // SaveSnapshot rewrote and synced the WAL, so everything retained is on
  // disk; bump the generation so an fsync of the old file doesn't count.
  durable_index_ = LastIndex();
  ++truncate_generation_;
  durable_cv_.notify_all();
  MaybeAdvanceCommit();
}

RaftNode::Clock::time_point RaftNode::QuorumAckTime(Clock::time_point now) const {
  // The leader always "acks" itself at `now`. The k-th most recent ack,
  // k = majority, is the newest point in time at which a majority of the
  // cluster provably still recognized this node as leader.
  std::vector<Clock::time_point> acks{now};
  for (int p : peers_) acks.push_back(peer_state_.at(p).last_ack_send);
  std::sort(acks.begin(), acks.end(), std::greater<>());
  return acks[Majority() - 1];
}

void RaftNode::MaybeAdvanceCommit() {
  if (role_ != Role::kLeader) return;
  std::vector<uint64_t> matches{std::min(durable_index_, LastIndex())};
  for (int p : peers_) matches.push_back(peer_state_.at(p).match_index);
  std::sort(matches.begin(), matches.end(), std::greater<>());
  uint64_t n = matches[Majority() - 1];
  // Only entries from the current term are committed by counting replicas
  // (Raft paper section 5.4.2); older entries commit indirectly.
  if (n > commit_index_ && TermAt(n) == current_term_) {
    commit_index_ = n;
    apply_cv_.notify_one();
    auto now = Clock::now();
    while (!proposal_times_.empty() && proposal_times_.front().first <= n) {
      m_.commit_latency->Observe(
          std::chrono::duration<double>(now - proposal_times_.front().second).count());
      proposal_times_.pop_front();
    }
  }
}

// ---------------------------------------------------------------------------
// Role transitions (mu_ held)
// ---------------------------------------------------------------------------

void RaftNode::BecomeFollower(uint64_t term, int leader_id) {
  Role old = role_;
  if (term > current_term_) {
    current_term_ = term;
    voted_for_ = -1;
    PersistHardState();
  }
  role_ = Role::kFollower;
  SetLeader(leader_id);
  if (old != Role::kFollower) {
    ResetElectionTimer();
    LogTransition(std::string(RoleName(old)) + " -> follower (term " +
                  std::to_string(current_term_) + ")");
  }
  if (old == Role::kLeader) state_cv_.notify_all();  // wake proposers so they can bail out
}

void RaftNode::StartElection(bool pre_vote) {
  uint64_t term;
  if (pre_vote) {
    role_ = Role::kPreCandidate;
    term = current_term_ + 1;  // the term we'd use -- not adopted yet
  } else {
    role_ = Role::kCandidate;
    current_term_ += 1;
    voted_for_ = config_.id;
    PersistHardState();
    term = current_term_;
  }
  SetLeader(-1);
  ++election_id_;
  votes_ = 1;  // our own
  (pre_vote ? m_.pre_votes : m_.elections)->Inc();
  LogTransition(std::string(pre_vote ? "pre-vote" : "election") + " for term " +
                std::to_string(term));
  ResetElectionTimer();

  if (votes_ >= Majority()) {  // single-node cluster
    if (pre_vote) {
      StartElection(false);
    } else {
      BecomeLeader();
    }
    return;
  }

  RequestVoteRequest req;
  req.set_term(term);
  req.set_candidate_id(config_.id);
  req.set_last_log_index(LastIndex());
  req.set_last_log_term(LastTerm());
  req.set_pre_vote(pre_vote);
  for (int p : peers_) {
    ++outstanding_vote_threads_;
    std::thread(&RaftNode::SendVoteRequest, this, p, req, election_id_).detach();
  }
}

void RaftNode::BecomeLeader() {
  role_ = Role::kLeader;
  SetLeader(config_.id);
  LogTransition("became leader for term " + std::to_string(current_term_));
  m_.became_leader->Inc();
  proposal_times_.clear();

  // A no-op in the new term: committing it commits everything before it,
  // and until it commits the leader doesn't know its commit index is
  // current (so it can't serve linearizable reads yet).
  LogEntry noop;
  noop.set_term(current_term_);
  noop.set_index(LastIndex() + 1);
  noop.set_type(ENTRY_NOOP);
  leader_first_index_ = noop.index();

  auto now = Clock::now();
  for (int p : peers_) {
    PeerState ps;
    ps.next_index = noop.index();
    ps.match_index = 0;
    ps.last_ack_send = now;  // grace period before check-quorum can trip
    peer_state_[p] = ps;
  }
  AppendLocal(std::move(noop));
  replicate_cv_.notify_all();
}

// ---------------------------------------------------------------------------
// Client API
// ---------------------------------------------------------------------------

RaftNode::ProposeResult RaftNode::Propose(const std::string& command, milliseconds timeout) {
  std::unique_lock<std::mutex> lock(mu_);
  ProposeResult r;
  if (stopped_ || !started_) {
    r.code = Code::kShutdown;
    return r;
  }
  if (role_ != Role::kLeader) {
    r.code = Code::kNotLeader;
    r.leader_hint = leader_id_;
    return r;
  }

  const uint64_t term = current_term_;
  LogEntry entry;
  entry.set_term(term);
  entry.set_index(LastIndex() + 1);
  entry.set_type(ENTRY_COMMAND);
  entry.set_data(command);
  const uint64_t index = entry.index();
  r.index = index;

  AppendLocal(std::move(entry));
  proposal_times_.emplace_back(index, Clock::now());
  waiting_.insert(index);
  replicate_cv_.notify_all();

  state_cv_.wait_until(lock, Clock::now() + timeout, [&] {
    return stopped_ || last_applied_ >= index || role_ != Role::kLeader || current_term_ != term;
  });

  auto it = results_.find(index);
  if (it != results_.end()) {
    if (it->second.term == term) {
      r.code = Code::kOk;
      r.result = std::move(it->second.result);
    } else {
      r.code = Code::kUnknown;  // our entry was overwritten by another leader's
    }
    results_.erase(it);
  } else if (stopped_) {
    r.code = Code::kShutdown;
  } else if (last_applied_ >= index || role_ != Role::kLeader || current_term_ != term) {
    r.code = Code::kUnknown;
    r.leader_hint = leader_id_;
  } else {
    r.code = Code::kTimeout;
  }
  waiting_.erase(index);
  return r;
}

RaftNode::Code RaftNode::WaitForReadable(milliseconds timeout, int* leader_hint) {
  std::unique_lock<std::mutex> lock(mu_);
  const auto deadline = Clock::now() + timeout;
  auto fail = [&]() {
    if (leader_hint) *leader_hint = leader_id_;
    if (stopped_) return Code::kShutdown;
    return role_ != Role::kLeader ? Code::kNotLeader : Code::kTimeout;
  };
  if (stopped_ || !started_ || role_ != Role::kLeader) return fail();
  const uint64_t term = current_term_;
  auto lost = [&] { return stopped_ || role_ != Role::kLeader || current_term_ != term; };

  // 1. Until this term's no-op commits, our commit index may lag what an
  //    earlier leader acknowledged.
  if (!state_cv_.wait_until(lock, deadline,
                            [&] { return lost() || commit_index_ >= leader_first_index_; }) ||
      lost()) {
    return fail();
  }
  const uint64_t read_index = commit_index_;

  // 2. Make sure we're still leader *now*. Within the lease no other node
  //    can have been elected: followers refuse votes for a full minimum
  //    election timeout after hearing from us, and the lease is shorter
  //    than that. Otherwise, force a heartbeat round and wait for a
  //    majority to answer a request sent after this read arrived.
  const auto start = Clock::now();
  const auto lease = milliseconds(config_.election_timeout_min_ms * 8 / 10);
  if (start >= QuorumAckTime(start) + lease) {
    ++read_waiters_;
    for (auto& [peer, ps] : peer_state_) ps.last_send = Clock::time_point{};
    replicate_cv_.notify_all();
    bool confirmed = state_cv_.wait_until(lock, deadline, [&] {
      return lost() || QuorumAckTime(Clock::now()) >= start;
    });
    --read_waiters_;
    if (!confirmed || lost()) return fail();
  }

  // 3. Wait for the state machine to catch up to the read index.
  if (!state_cv_.wait_until(lock, deadline, [&] { return lost() || last_applied_ >= read_index; }) ||
      lost()) {
    return fail();
  }
  return Code::kOk;
}

// ---------------------------------------------------------------------------
// RPC handlers
// ---------------------------------------------------------------------------

void RaftNode::HandleRequestVote(const RequestVoteRequest& req, RequestVoteResponse* resp) {
  std::lock_guard<std::mutex> lock(mu_);
  resp->set_term(current_term_);
  resp->set_vote_granted(false);
  if (!started_ || stopped_) return;

  // Leader stickiness (Raft thesis 4.2.3): while we're hearing from a live
  // leader, refuse to help unseat it. This stops a node that merely missed
  // a few heartbeats from forcing an election, and it's what makes leader
  // leases safe.
  auto now = Clock::now();
  bool leader_active =
      role_ == Role::kLeader ||
      (leader_id_ != -1 && now - last_leader_contact_ < milliseconds(config_.election_timeout_min_ms));
  bool log_ok = LogUpToDate(req.last_log_index(), req.last_log_term());

  if (req.pre_vote()) {
    resp->set_vote_granted(req.term() > current_term_ && !leader_active && log_ok);
    return;
  }

  if (req.term() < current_term_) return;
  if (req.term() > current_term_ && leader_active) return;
  if (req.term() > current_term_) BecomeFollower(req.term(), -1);
  resp->set_term(current_term_);

  if ((voted_for_ == -1 || voted_for_ == req.candidate_id()) && log_ok) {
    voted_for_ = req.candidate_id();
    PersistHardState();
    ResetElectionTimer();
    resp->set_vote_granted(true);
  }
}

void RaftNode::HandleAppendEntries(const AppendEntriesRequest& req, AppendEntriesResponse* resp) {
  std::lock_guard<std::mutex> append_lock(append_mu_);
  std::unique_lock<std::mutex> lock(mu_);
  resp->set_term(current_term_);
  resp->set_success(false);
  if (!started_ || stopped_) return;
  if (req.term() < current_term_) return;

  if (req.term() > current_term_ || role_ != Role::kFollower) {
    BecomeFollower(req.term(), req.leader_id());
  }
  auto contact = Clock::now();
  if (leader_id_ == req.leader_id() && last_leader_contact_ != Clock::time_point{}) {
    m_.leader_contact_gap->Observe(std::chrono::duration<double>(contact - last_leader_contact_).count());
  }
  SetLeader(req.leader_id());
  last_leader_contact_ = contact;
  ResetElectionTimer();
  resp->set_term(current_term_);

  const int n = req.entries_size();
  uint64_t prev = req.prev_log_index();
  int skip = 0;

  if (prev < FirstIndex()) {
    // The start of this batch is already folded into our snapshot. Those
    // entries are committed, so they're guaranteed to match the leader's --
    // skip past them.
    uint64_t covered = FirstIndex() - prev;
    if (covered >= static_cast<uint64_t>(n)) {
      resp->set_success(true);
      resp->set_match_index(FirstIndex());
      return;
    }
    skip = static_cast<int>(covered);
    prev = FirstIndex();
  } else {
    if (prev > LastIndex()) {
      resp->set_conflict_index(LastIndex() + 1);
      resp->set_conflict_term(0);
      return;
    }
    if (TermAt(prev) != req.prev_log_term()) {
      uint64_t conflict_term = TermAt(prev);
      uint64_t conflict_index = prev;
      while (conflict_index > FirstIndex() + 1 && TermAt(conflict_index - 1) == conflict_term) {
        --conflict_index;
      }
      resp->set_conflict_term(conflict_term);
      resp->set_conflict_index(conflict_index);
      return;
    }
  }

  // Find the first entry we don't already have (or that conflicts), then
  // append from there.
  int i = skip;
  for (; i < n; ++i) {
    const LogEntry& e = req.entries(i);
    if (e.index() > LastIndex()) break;
    if (TermAt(e.index()) != e.term()) {
      TruncateLocal(e.index());
      break;
    }
  }
  if (i < n) {
    std::vector<LogEntry> batch(req.entries().begin() + i, req.entries().end());
    storage_.Append(batch);
    for (auto& e : batch) log_.push_back(std::move(e));
    flush_cv_.notify_one();
  }

  const uint64_t match = req.prev_log_index() + static_cast<uint64_t>(n);
  // Don't acknowledge until the entries are on disk -- the leader counts
  // this reply toward a commit quorum.
  durable_cv_.wait(lock, [&] { return stopped_ || durable_index_ >= match; });
  if (stopped_) return;

  uint64_t new_commit = std::min<uint64_t>(req.leader_commit(), match);
  if (new_commit > commit_index_) {
    commit_index_ = new_commit;
    apply_cv_.notify_one();
  }
  resp->set_term(current_term_);
  resp->set_success(true);
  resp->set_match_index(match);
}

void RaftNode::HandleInstallSnapshot(const InstallSnapshotRequest& req,
                                     InstallSnapshotResponse* resp) {
  std::lock_guard<std::mutex> append_lock(append_mu_);
  std::lock_guard<std::mutex> lock(mu_);
  resp->set_term(current_term_);
  if (!started_ || stopped_) return;
  if (req.term() < current_term_) return;
  if (req.term() > current_term_ || role_ != Role::kFollower) {
    BecomeFollower(req.term(), req.leader_id());
  }
  SetLeader(req.leader_id());
  last_leader_contact_ = Clock::now();
  ResetElectionTimer();
  resp->set_term(current_term_);

  const uint64_t index = req.last_included_index();
  const uint64_t term = req.last_included_term();
  if (index <= commit_index_) return;  // nothing we don't already have committed

  // If our log already contains the snapshot's last entry, the entries
  // after it are still valid; otherwise the snapshot replaces everything.
  std::vector<LogEntry> retained;
  if (index <= LastIndex() && TermAt(index) == term) {
    retained.assign(log_.begin() + static_cast<long>(index - FirstIndex()) + 1, log_.end());
  }
  storage_.SaveSnapshot({index, term}, req.data(), retained);

  log_.clear();
  LogEntry sentinel;
  sentinel.set_index(index);
  sentinel.set_term(term);
  log_.push_back(std::move(sentinel));
  for (auto& e : retained) log_.push_back(std::move(e));

  snapshot_data_ = std::make_shared<const std::string>(req.data());
  commit_index_ = index;
  durable_index_ = LastIndex();
  ++truncate_generation_;
  pending_restore_ = true;  // the applier loads it into the state machine
  m_.snapshots_installed->Inc();
  apply_cv_.notify_one();
  LogTransition("installed snapshot through index " + std::to_string(index));
}

// ---------------------------------------------------------------------------
// Background threads
// ---------------------------------------------------------------------------

void RaftNode::TickerLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (!stopped_) {
    auto now = Clock::now();
    if (role_ == Role::kLeader) {
      // Check-quorum: a leader that can't reach a majority for a full
      // election timeout steps down instead of lingering as a zombie that
      // accepts writes it can never commit.
      if (!peers_.empty() &&
          now - QuorumAckTime(now) > milliseconds(config_.election_timeout_max_ms)) {
        LogTransition("lost contact with a quorum, stepping down");
        m_.quorum_stepdowns->Inc();
        BecomeFollower(current_term_, -1);
      }
    } else if (now >= election_deadline_) {
      StartElection(config_.pre_vote);
    }
    state_cv_.wait_for(lock, milliseconds(5));
  }
}

void RaftNode::SendVoteRequest(int peer, RequestVoteRequest req, uint64_t election_id) {
  RequestVoteResponse resp;
  bool ok = transport_->RequestVote(peer, req, &resp, milliseconds(config_.rpc_timeout_ms));

  std::lock_guard<std::mutex> lock(mu_);
  struct Done {
    RaftNode* self;
    ~Done() {
      --self->outstanding_vote_threads_;
      self->state_cv_.notify_all();
    }
  } done{this};

  if (!ok || stopped_ || election_id != election_id_) return;
  Role expected = req.pre_vote() ? Role::kPreCandidate : Role::kCandidate;
  if (role_ != expected) return;
  if (resp.term() > current_term_) {
    BecomeFollower(resp.term(), -1);
    return;
  }
  if (!resp.vote_granted()) return;
  if (++votes_ >= Majority()) {
    if (req.pre_vote()) {
      StartElection(false);
    } else {
      BecomeLeader();
    }
  }
}

void RaftNode::ReplicatorLoop(int peer) {
  std::unique_lock<std::mutex> lock(mu_);
  while (!stopped_) {
    if (role_ != Role::kLeader) {
      replicate_cv_.wait(lock);
      continue;
    }
    PeerState& ps = peer_state_[peer];
    auto now = Clock::now();
    bool pending = ps.next_index <= LastIndex();
    bool backing_off = now < ps.retry_after;
    auto heartbeat_at = ps.last_send + milliseconds(config_.heartbeat_ms);
    if ((!pending || backing_off) && now < heartbeat_at) {
      auto wake = heartbeat_at;
      if (pending) wake = std::min(wake, ps.retry_after);
      replicate_cv_.wait_until(lock, wake);
      continue;
    }
    ReplicateOnce(lock, peer);
  }
}

bool RaftNode::SendSnapshot(std::unique_lock<std::mutex>& lock, int peer) {
  PeerState& ps = peer_state_[peer];
  const uint64_t term = current_term_;
  const auto send_time = Clock::now();
  ps.last_send = send_time;

  InstallSnapshotRequest req;
  req.set_term(term);
  req.set_leader_id(config_.id);
  req.set_last_included_index(FirstIndex());
  req.set_last_included_term(TermAt(FirstIndex()));
  auto data = snapshot_data_;

  lock.unlock();
  req.set_data(*data);  // copy outside the lock; snapshots can be large
  InstallSnapshotResponse resp;
  bool ok = transport_->InstallSnapshot(peer, req, &resp,
                                        milliseconds(config_.rpc_timeout_ms * 10));
  lock.lock();

  if (stopped_) return false;
  if (!ok) {
    ps.retry_after = send_time + milliseconds(config_.heartbeat_ms);
    return false;
  }
  if (resp.term() > current_term_) {
    BecomeFollower(resp.term(), -1);
    return false;
  }
  if (role_ != Role::kLeader || current_term_ != term) return false;
  ps.last_ack_send = std::max(ps.last_ack_send, send_time);
  ps.match_index = std::max(ps.match_index, req.last_included_index());
  ps.next_index = ps.match_index + 1;
  MaybeAdvanceCommit();
  return true;
}

bool RaftNode::ReplicateOnce(std::unique_lock<std::mutex>& lock, int peer) {
  PeerState& ps = peer_state_[peer];
  // The entries this peer needs next were compacted away: ship the snapshot.
  if (ps.next_index <= FirstIndex()) return SendSnapshot(lock, peer);

  const uint64_t term = current_term_;
  const auto send_time = Clock::now();
  ps.last_send = send_time;

  AppendEntriesRequest req;
  req.set_term(term);
  req.set_leader_id(config_.id);
  uint64_t prev = ps.next_index - 1;
  req.set_prev_log_index(prev);
  req.set_prev_log_term(TermAt(prev));
  req.set_leader_commit(commit_index_);
  uint64_t last = std::min<uint64_t>(LastIndex(), prev + config_.max_entries_per_append);
  for (uint64_t i = prev + 1; i <= last; ++i) *req.add_entries() = EntryAt(i);

  lock.unlock();
  AppendEntriesResponse resp;
  bool ok = transport_->AppendEntries(peer, req, &resp, milliseconds(config_.rpc_timeout_ms));
  lock.lock();

  if (stopped_) return false;
  if (!ok) {
    ps.retry_after = send_time + milliseconds(config_.heartbeat_ms);
    return false;
  }
  if (resp.term() > current_term_) {
    BecomeFollower(resp.term(), -1);
    return false;
  }
  if (role_ != Role::kLeader || current_term_ != term) return false;

  // Any same-term reply, success or not, proves the peer still accepts us
  // as leader as of send_time.
  ps.last_ack_send = std::max(ps.last_ack_send, send_time);
  if (read_waiters_ > 0) state_cv_.notify_all();

  m_.append_rpc_latency->Observe(std::chrono::duration<double>(Clock::now() - send_time).count());
  if (resp.success()) {
    ps.match_index = std::max(ps.match_index, resp.match_index());
    ps.next_index = ps.match_index + 1;
    MaybeAdvanceCommit();
    return true;
  }

  uint64_t next = resp.conflict_index();
  if (resp.conflict_term() != 0) {
    // If we have entries from the follower's conflicting term, resume just
    // after our last one; otherwise skip the follower's whole term.
    for (uint64_t i = std::min(LastIndex(), prev); i > FirstIndex(); --i) {
      if (TermAt(i) == resp.conflict_term()) {
        next = i + 1;
        break;
      }
      if (TermAt(i) < resp.conflict_term()) break;
    }
  }
  next = std::max<uint64_t>(next, ps.match_index + 1);
  next = std::min<uint64_t>(next, LastIndex() + 1);
  ps.next_index = std::max<uint64_t>(next, 1);
  return false;
}

void RaftNode::FlusherLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (true) {
    flush_cv_.wait(lock, [&] { return stopped_ || durable_index_ < LastIndex(); });
    if (stopped_) return;
    const uint64_t target = LastIndex();
    const uint64_t generation = truncate_generation_;
    lock.unlock();
    auto t0 = Clock::now();
    storage_.Sync();  // one fsync covers every append made before it: group commit
    m_.fsync_latency->Observe(std::chrono::duration<double>(Clock::now() - t0).count());
    lock.lock();
    if (generation == truncate_generation_ && target > durable_index_) {
      durable_index_ = target;
      durable_cv_.notify_all();
      MaybeAdvanceCommit();
    }
  }
}

void RaftNode::ApplyLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (true) {
    apply_cv_.wait(lock,
                   [&] { return stopped_ || pending_restore_ || commit_index_ > last_applied_; });
    if (stopped_) return;

    if (pending_restore_) {
      pending_restore_ = false;
      auto data = snapshot_data_;
      const uint64_t index = FirstIndex();
      lock.unlock();
      sm_->Restore(*data);
      lock.lock();
      last_applied_ = std::max(last_applied_, index);
      state_cv_.notify_all();
      continue;
    }

    const uint64_t from = last_applied_ + 1;
    const uint64_t to = std::min<uint64_t>(commit_index_, last_applied_ + 512);
    std::vector<LogEntry> batch;
    batch.reserve(to - from + 1);
    for (uint64_t i = from; i <= to; ++i) batch.push_back(EntryAt(i));

    lock.unlock();
    std::vector<std::string> outputs(batch.size());
    for (size_t i = 0; i < batch.size(); ++i) {
      if (batch[i].type() == ENTRY_COMMAND) outputs[i] = sm_->Apply(batch[i].data());
    }
    lock.lock();

    for (size_t i = 0; i < batch.size(); ++i) {
      uint64_t idx = batch[i].index();
      if (waiting_.count(idx)) results_[idx] = ApplyResult{batch[i].term(), std::move(outputs[i])};
    }
    last_applied_ = to;
    state_cv_.notify_all();

    if (config_.snapshot_threshold > 0 && !pending_restore_ &&
        last_applied_ - FirstIndex() >= config_.snapshot_threshold) {
      // Only this thread mutates the state machine, so a snapshot taken
      // now reflects exactly last_applied_.
      const uint64_t index = last_applied_;
      const uint64_t term = TermAt(index);
      lock.unlock();
      std::string data = sm_->TakeSnapshot();
      lock.lock();
      if (!stopped_ && !pending_restore_ && index > FirstIndex()) {
        CompactLog(index, term, std::move(data));
      }
    }
  }
}

}  // namespace raft
