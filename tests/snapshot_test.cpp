#include <atomic>
#include <set>

#include "sim_cluster.h"

using namespace testing;
using raft::RaftNode;
using raft::Role;

namespace {

raft::RaftConfig SmallSnapshots(uint64_t threshold, bool fsync = false) {
  auto c = SimCluster::DefaultConfig();
  c.snapshot_threshold = threshold;
  c.fsync = fsync;
  return c;
}

bool Converged(SimCluster& c, std::chrono::milliseconds timeout = 5000ms) {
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
  return false;
}

}  // namespace

TEST(LogIsCompactedPastThreshold) {
  SimCluster c(3, SmallSnapshots(50));
  for (int i = 0; i < 200; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  CHECK(c.WaitApplied(200));
  CHECK(Converged(c));
  for (int i : c.Ids()) {
    auto s = c.Node(i)->Status();
    CHECK(s.first_index >= 150);                    // compacted
    CHECK(s.last_index - s.first_index < 100);      // and the in-memory log stays short
  }
}

TEST(LaggingFollowerIsCaughtUpBySnapshot) {
  SimCluster c(3, SmallSnapshots(50));
  int leader = c.WaitForLeader();
  int follower = (leader + 1) % 3;
  c.Net().Isolate(follower, c.Ids());
  for (int i = 0; i < 200; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  // The entries the follower is missing no longer exist in the leader's log.
  CHECK(c.Node(c.WaitForLeader())->Status().first_index > 1);
  c.Net().HealAll();
  CHECK(c.WaitApplied(200));
  CHECK(Converged(c));
  CHECK_EQ(c.Sm(follower)->Applied()[123], std::string("cmd-123"));
}

TEST(RestartRecoversFromSnapshotPlusWal) {
  SimCluster c(3, SmallSnapshots(50, /*fsync=*/true));
  for (int i = 0; i < 120; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  CHECK(c.WaitApplied(120));
  for (int i : c.Ids()) c.Crash(i);
  for (int i : c.Ids()) c.Start(i);
  // Snapshot is restored at Start(), before any leader exists. (Indexes
  // include the leaders' no-op entries, so ~99 of the 120 commands.)
  for (int i : c.Ids()) CHECK(c.Sm(i)->Applied().size() >= 90);
  CHECK(c.WaitApplied(120));
  CHECK(Converged(c));
  CHECK(c.Propose("after-restart"));
  CHECK(c.WaitApplied(121));
}

TEST(CrashedNodeRejoinsAfterCompaction) {
  SimCluster c(3, SmallSnapshots(30, /*fsync=*/true));
  int leader = c.WaitForLeader();
  int victim = (leader + 2) % 3;
  CHECK(c.Propose("early"));
  c.Crash(victim);
  for (int i = 0; i < 150; ++i) CHECK(c.Propose("cmd-" + std::to_string(i)));
  c.Start(victim);
  CHECK(c.WaitApplied(151));
  CHECK(Converged(c));
}

TEST(RandomFaultsWithFrequentSnapshots) {
  SimCluster c(3, SmallSnapshots(100));
  std::atomic<bool> done{false};
  std::mutex mu;
  std::set<std::string> acked;
  std::thread client([&] {
    int seq = 0;
    while (!done) {
      std::shared_ptr<RaftNode> node;
      for (int i : c.Ids()) {
        auto n = c.NodePtr(i);
        if (n && n->Status().role == Role::kLeader) node = n;
      }
      if (!node) {
        std::this_thread::sleep_for(5ms);
        continue;
      }
      std::string cmd = "w" + std::to_string(seq++);
      if (node->Propose(cmd, 300ms).code == RaftNode::Code::kOk) {
        std::lock_guard<std::mutex> lock(mu);
        acked.insert(cmd);
      }
    }
  });

  std::mt19937 rng(7);
  int down = -1;
  for (int step = 0; step < 25; ++step) {
    switch (rng() % 4) {
      case 0:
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
        c.Net().SetDropRate(0.15);
        break;
      default:
        c.Net().HealAll();
        c.Net().SetDropRate(0);
    }
    std::this_thread::sleep_for(150ms);
  }
  done = true;
  client.join();
  c.Net().HealAll();
  c.Net().SetDropRate(0);
  if (down >= 0) c.Start(down);
  CHECK(c.Propose("final"));
  CHECK(Converged(c));

  std::map<std::string, int> counts;
  for (const auto& cmd : c.Sm(0)->Applied()) counts[cmd]++;
  int lost = 0, dup = 0;
  for (const auto& cmd : acked) {
    if (counts[cmd] == 0) ++lost;
    if (counts[cmd] > 1) ++dup;
  }
  std::cout << "  acked=" << acked.size() << " lost=" << lost << " duplicated=" << dup << "\n";
  CHECK(acked.size() > 50);
  CHECK_EQ(lost, 0);
  CHECK_EQ(dup, 0);
}

TEST_MAIN()
