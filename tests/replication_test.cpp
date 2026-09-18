#include <atomic>
#include <set>

#include "raft/kv_state_machine.h"
#include "sim_cluster.h"

using namespace testing;
using raft::RaftNode;
using raft::Role;

namespace {

bool AllApplyTheSameSequence(SimCluster& c) {
  std::vector<std::string> reference;
  bool first = true;
  for (int i : c.Ids()) {
    if (!c.Alive(i)) continue;
    auto applied = c.Sm(i)->Applied();
    if (first) {
      reference = applied;
      first = false;
    } else if (applied != reference) {
      std::cerr << "node " << i << " applied " << applied.size() << " cmds, reference has "
                << reference.size() << "\n";
      return false;
    }
  }
  return true;
}

// Waits for all live nodes to converge on an identical applied sequence.
bool WaitConverged(SimCluster& c, std::chrono::milliseconds timeout = 5000ms) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    std::vector<std::vector<std::string>> seqs;
    for (int i : c.Ids()) {
      if (c.Alive(i)) seqs.push_back(c.Sm(i)->Applied());
    }
    bool same = true;
    for (auto& s : seqs) same = same && s == seqs.front();
    if (same) return true;
    std::this_thread::sleep_for(20ms);
  }
  return AllApplyTheSameSequence(c);
}

}  // namespace

TEST(CommittedCommandsReachEveryNode) {
  SimCluster c(3);
  for (int i = 0; i < 50; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  CHECK(c.WaitApplied(50));
  CHECK(AllApplyTheSameSequence(c));
  CHECK_EQ(c.Sm(0)->Applied()[17], std::string("cmd-17"));
}

TEST(ProposeReturnsApplyResult) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  auto r = c.Node(leader)->Propose("x", 1000ms);
  CHECK(r.code == RaftNode::Code::kOk);
  CHECK_EQ(r.result, std::string("applied:x"));
}

TEST(FollowerRejectsProposalWithLeaderHint) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  std::this_thread::sleep_for(100ms);
  int follower = (leader + 1) % 3;
  auto r = c.Node(follower)->Propose("x", 1000ms);
  CHECK(r.code == RaftNode::Code::kNotLeader);
  CHECK_EQ(r.leader_hint, leader);
}

TEST(LaggingFollowerCatchesUp) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  int follower = (leader + 1) % 3;
  c.Net().Isolate(follower, c.Ids());
  for (int i = 0; i < 30; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  CHECK(c.Sm(follower)->Applied().empty());
  c.Net().HealAll();
  CHECK(c.WaitApplied(30));
  CHECK(AllApplyTheSameSequence(c));
}

TEST(IsolatedLeadersUncommittedEntriesAreDiscarded) {
  SimCluster c(3);
  CHECK(c.Propose("before"));
  int old_leader = c.WaitForLeader();
  c.Net().Isolate(old_leader, c.Ids());

  // The isolated leader accepts this into its log but can never commit it.
  auto r = c.Node(old_leader)->Propose("doomed", 300ms);
  CHECK(r.code != RaftNode::Code::kOk);

  // The majority elects a new leader and commits something else at that index.
  int new_leader = -1;
  auto deadline = std::chrono::steady_clock::now() + 3s;
  while (new_leader < 0 && std::chrono::steady_clock::now() < deadline) {
    for (int i : c.Ids()) {
      if (i != old_leader && c.Node(i)->Status().role == Role::kLeader) new_leader = i;
    }
    std::this_thread::sleep_for(10ms);
  }
  CHECK(new_leader >= 0);
  auto r2 = c.Node(new_leader)->Propose("after", 1000ms);
  CHECK(r2.code == RaftNode::Code::kOk);

  c.Net().HealAll();
  CHECK(WaitConverged(c));
  auto applied = c.Sm(old_leader)->Applied();
  CHECK(std::find(applied.begin(), applied.end(), "doomed") == applied.end());
  CHECK(std::find(applied.begin(), applied.end(), "after") != applied.end());
}

TEST(FullClusterRestartRecoversCommittedState) {
  auto cfg = SimCluster::DefaultConfig();
  cfg.fsync = true;
  SimCluster c(3, cfg);
  for (int i = 0; i < 20; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  for (int i : c.Ids()) c.Crash(i);
  for (int i : c.Ids()) c.Start(i);
  // A fresh leader commits its no-op, which re-commits (and so re-applies)
  // everything from the previous terms.
  CHECK(c.WaitForLeader() >= 0);
  CHECK(c.WaitApplied(20));
  CHECK(AllApplyTheSameSequence(c));
  CHECK_EQ(c.Sm(0)->Applied().back(), std::string("cmd-19"));
  CHECK(c.Propose("after-restart"));
}

TEST(KvStateMachineAppliesPutAndDelete) {
  raft::KvStateMachine sm;
  CHECK_EQ(sm.Apply(raft::KvStateMachine::EncodePut("a", "1")), std::string(""));
  CHECK_EQ(sm.Apply(raft::KvStateMachine::EncodePut("b", "2")), std::string(""));
  CHECK_EQ(sm.Apply(raft::KvStateMachine::EncodeDelete("a")), std::string("1"));
  CHECK_EQ(sm.Apply(raft::KvStateMachine::EncodeDelete("a")), std::string("0"));
  CHECK(!sm.store().Get("a").has_value());

  raft::KvStateMachine restored;
  restored.Restore(sm.TakeSnapshot());
  CHECK_EQ(restored.store().Get("b").value_or(""), std::string("2"));
  CHECK_EQ(restored.store().Size(), 1u);
}

// Random crashes, restarts, partitions and message loss while a client
// writes continuously. Every acknowledged command must end up applied
// exactly once, in the same order, on every node.
TEST(RandomFaultsNeverLoseAcknowledgedCommands) {
  SimCluster c(3);
  std::atomic<bool> done{false};
  std::mutex acked_mu;
  std::set<std::string> acked;

  std::thread client([&] {
    int seq = 0;
    while (!done) {
      std::string cmd = "w" + std::to_string(seq++);
      std::shared_ptr<RaftNode> node;
      for (int i : c.Ids()) {
        auto n = c.NodePtr(i);
        if (n && n->Status().role == Role::kLeader) node = n;
      }
      if (!node) {
        std::this_thread::sleep_for(5ms);
        continue;
      }
      // Single attempt per command, no retries -- so "acked" really means
      // this exact proposal was reported committed.
      auto r = node->Propose(cmd, 300ms);
      if (r.code == RaftNode::Code::kOk) {
        std::lock_guard<std::mutex> lock(acked_mu);
        acked.insert(cmd);
      }
    }
  });

  std::mt19937 rng(42);
  int down = -1;
  for (int step = 0; step < 30; ++step) {
    switch (rng() % 5) {
      case 0:  // crash or restart a node (at most one down)
        if (down < 0) {
          down = static_cast<int>(rng() % 3);
          c.Crash(down);
        } else {
          c.Start(down);
          down = -1;
        }
        break;
      case 1:
        c.Net().Isolate(static_cast<int>(rng() % 3), c.Ids());
        break;
      case 2:
        c.Net().SetDropRate(0.1);
        break;
      case 3:
        c.Net().SetDelay(0, 15);
        break;
      default:
        c.Net().HealAll();
        c.Net().SetDropRate(0);
        c.Net().SetDelay(0, 0);
    }
    std::this_thread::sleep_for(150ms);
  }
  done = true;
  client.join();

  c.Net().HealAll();
  c.Net().SetDropRate(0);
  c.Net().SetDelay(0, 0);
  if (down >= 0) c.Start(down);
  CHECK(c.Propose("final"));
  CHECK(WaitConverged(c));

  auto applied = c.Sm(0)->Applied();
  std::map<std::string, int> counts;
  for (const auto& cmd : applied) counts[cmd]++;
  int lost = 0, dup = 0;
  for (const auto& cmd : acked) {
    if (counts[cmd] == 0) ++lost;
    if (counts[cmd] > 1) ++dup;
  }
  std::cout << "  acked=" << acked.size() << " applied=" << applied.size() << " lost=" << lost
            << " duplicated=" << dup << "\n";
  CHECK(acked.size() > 50);
  CHECK_EQ(lost, 0);
  CHECK_EQ(dup, 0);
}

TEST_MAIN()
