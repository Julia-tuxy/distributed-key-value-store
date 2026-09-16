#include "sim_cluster.h"

using namespace testing;
using raft::Role;

TEST(ElectsExactlyOneLeader) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  CHECK(leader >= 0);
  std::this_thread::sleep_for(200ms);  // let heartbeats spread the news
  auto term = c.Node(leader)->Status().term;
  int leaders = 0;
  for (int i : c.Ids()) {
    auto s = c.Node(i)->Status();
    if (s.role == Role::kLeader) ++leaders;
    CHECK_EQ(s.term, term);
    CHECK_EQ(s.leader_id, leader);
  }
  CHECK_EQ(leaders, 1);
}

TEST(LeaderIsStableWithoutFaults) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  CHECK(leader >= 0);
  auto term = c.Node(leader)->Status().term;
  std::this_thread::sleep_for(1500ms);  // ~7 max election timeouts
  CHECK_EQ(c.WaitForLeader(), leader);
  CHECK_EQ(c.Node(leader)->Status().term, term);
}

TEST(NewLeaderAfterLeaderCrash) {
  SimCluster c(3);
  int old_leader = c.WaitForLeader();
  CHECK(old_leader >= 0);
  auto old_term = c.Node(old_leader)->Status().term;
  c.Crash(old_leader);
  int new_leader = c.WaitForLeader();
  CHECK(new_leader >= 0);
  CHECK(new_leader != old_leader);
  CHECK(c.Node(new_leader)->Status().term > old_term);
}

TEST(IsolatedLeaderStepsDownAndMajorityElectsNewOne) {
  SimCluster c(3);
  int old_leader = c.WaitForLeader();
  CHECK(old_leader >= 0);
  c.Net().Isolate(old_leader, c.Ids());

  // Majority side elects someone else...
  int new_leader = -1;
  auto deadline = std::chrono::steady_clock::now() + 3s;
  while (std::chrono::steady_clock::now() < deadline) {
    for (int i : c.Ids()) {
      if (i != old_leader && c.Node(i)->Status().role == Role::kLeader) new_leader = i;
    }
    if (new_leader >= 0) break;
    std::this_thread::sleep_for(10ms);
  }
  CHECK(new_leader >= 0);

  // ...and the isolated old leader notices it lost its quorum.
  std::this_thread::sleep_for(400ms);
  CHECK(c.Node(old_leader)->Status().role != Role::kLeader);

  // After healing, everyone converges on the new leader.
  c.Net().HealAll();
  std::this_thread::sleep_for(500ms);
  CHECK_EQ(c.WaitForLeader(), new_leader);
  CHECK_EQ(c.Node(old_leader)->Status().leader_id, new_leader);
}

TEST(PreVoteKeepsRejoiningFollowerFromDisruptingLeader) {
  SimCluster c(3);
  int leader = c.WaitForLeader();
  CHECK(leader >= 0);
  int follower = (leader + 1) % 3;
  auto term = c.Node(leader)->Status().term;

  // Cut the follower off long enough to time out many times over. Without
  // pre-vote it would bump its term on every timeout and force an election
  // when it rejoins.
  c.Net().Isolate(follower, c.Ids());
  std::this_thread::sleep_for(1000ms);
  CHECK_EQ(c.Node(follower)->Status().term, term);
  c.Net().HealAll();
  std::this_thread::sleep_for(500ms);

  CHECK_EQ(c.WaitForLeader(), leader);
  CHECK_EQ(c.Node(leader)->Status().term, term);
}

TEST(MinorityCannotElectLeader) {
  SimCluster c(5);
  int leader = c.WaitForLeader();
  CHECK(leader >= 0);
  // Put the leader plus one follower on one side: 2 of 5 is not a quorum.
  int buddy = (leader + 1) % 5;
  for (int i : c.Ids()) {
    if (i != leader && i != buddy) {
      c.Net().SetLink(leader, i, false);
      c.Net().SetLink(buddy, i, false);
    }
  }
  std::this_thread::sleep_for(1500ms);
  // The minority side must have no leader in any term newer than the majority's.
  CHECK(c.Node(leader)->Status().role != Role::kLeader);
  CHECK(c.Node(buddy)->Status().role != Role::kLeader);
}

TEST(SingleNodeClusterElectsItself) {
  SimCluster c(1);
  CHECK_EQ(c.WaitForLeader(), 0);
}

TEST_MAIN()
