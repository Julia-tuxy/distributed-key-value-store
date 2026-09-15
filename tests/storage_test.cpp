#include <fcntl.h>
#include <unistd.h>

#include <fstream>

#include "raft/storage.h"
#include "test_util.h"

using raft::HardState;
using raft::LogEntry;
using raft::RaftStorage;
using raft::SnapshotMeta;

namespace {

LogEntry Entry(uint64_t index, uint64_t term, const std::string& data = "") {
  LogEntry e;
  e.set_index(index);
  e.set_term(term);
  e.set_data(data.empty() ? "cmd-" + std::to_string(index) : data);
  return e;
}

struct Loaded {
  HardState hs;
  SnapshotMeta meta;
  std::string snap;
  std::vector<LogEntry> entries;
};

Loaded Reload(const std::string& dir) {
  RaftStorage storage(dir, true);
  Loaded l;
  storage.Load(&l.hs, &l.meta, &l.snap, &l.entries);
  return l;
}

}  // namespace

TEST(EmptyDirectoryLoadsDefaults) {
  auto l = Reload(testing::TempDir("empty"));
  CHECK_EQ(l.hs.term, 0u);
  CHECK_EQ(l.hs.voted_for, -1);
  CHECK_EQ(l.meta.last_index, 0u);
  CHECK(l.entries.empty());
}

TEST(HardStateRoundTrips) {
  std::string dir = testing::TempDir("hs");
  {
    RaftStorage s(dir, true);
    s.SaveHardState({7, 2});
    s.SaveHardState({9, -1});
  }
  auto l = Reload(dir);
  CHECK_EQ(l.hs.term, 9u);
  CHECK_EQ(l.hs.voted_for, -1);
}

TEST(AppendedEntriesSurviveRestart) {
  std::string dir = testing::TempDir("append");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.Append(Entry(1, 1));
    s.Append({Entry(2, 1), Entry(3, 2), Entry(4, 2)});
    s.Sync();
    CHECK_EQ(s.LastIndex(), 4u);
  }
  auto l = Reload(dir);
  CHECK_EQ(l.entries.size(), 4u);
  CHECK_EQ(l.entries[2].term(), 2u);
  CHECK_EQ(l.entries[3].data(), std::string("cmd-4"));
}

TEST(TruncateSuffixThenAppendReplacesTail) {
  std::string dir = testing::TempDir("trunc");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.Append({Entry(1, 1), Entry(2, 1), Entry(3, 1), Entry(4, 1)});
    s.TruncateSuffix(3);
    CHECK_EQ(s.LastIndex(), 2u);
    s.Append({Entry(3, 5, "new-3")});
    s.Sync();
  }
  auto l = Reload(dir);
  CHECK_EQ(l.entries.size(), 3u);
  CHECK_EQ(l.entries[2].term(), 5u);
  CHECK_EQ(l.entries[2].data(), std::string("new-3"));
}

TEST(TruncateEverythingAllowsRestartAtSameIndex) {
  std::string dir = testing::TempDir("truncall");
  RaftStorage s(dir, true);
  Loaded l;
  s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
  s.Append({Entry(1, 1), Entry(2, 1)});
  s.TruncateSuffix(1);
  CHECK_EQ(s.LastIndex(), 0u);
  s.Append(Entry(1, 3));
  CHECK_EQ(s.LastIndex(), 1u);
}

TEST(TornTailIsDiscarded) {
  std::string dir = testing::TempDir("torn");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.Append({Entry(1, 1), Entry(2, 1), Entry(3, 1)});
    s.Sync();
  }
  // Simulate a crash mid-write: chop a few bytes off the last record.
  std::string wal = dir + "/raft.wal";
  std::ifstream in(wal, std::ios::binary | std::ios::ate);
  auto size = static_cast<off_t>(in.tellg());
  in.close();
  CHECK(::truncate(wal.c_str(), size - 3) == 0);

  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    CHECK_EQ(l.entries.size(), 2u);
    // The next append must land right after entry 2, not after the garbage.
    s.Append(Entry(3, 2, "after-crash"));
    s.Sync();
  }
  auto l = Reload(dir);
  CHECK_EQ(l.entries.size(), 3u);
  CHECK_EQ(l.entries[2].data(), std::string("after-crash"));
}

TEST(CorruptRecordEndsLog) {
  std::string dir = testing::TempDir("corrupt");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.Append({Entry(1, 1), Entry(2, 1), Entry(3, 1)});
    s.Sync();
  }
  // Flip one byte in the last record's payload.
  std::string wal = dir + "/raft.wal";
  int fd = ::open(wal.c_str(), O_RDWR);
  off_t end = ::lseek(fd, 0, SEEK_END);
  char c;
  ::pread(fd, &c, 1, end - 2);
  c ^= 0x5a;
  ::pwrite(fd, &c, 1, end - 2);
  ::close(fd);

  auto l = Reload(dir);
  CHECK_EQ(l.entries.size(), 2u);
}

TEST(SnapshotCompactsWal) {
  std::string dir = testing::TempDir("snap");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    for (uint64_t i = 1; i <= 10; ++i) s.Append(Entry(i, 1));
    s.SaveSnapshot({7, 1}, "state@7", {Entry(8, 1), Entry(9, 1), Entry(10, 1)});
    CHECK_EQ(s.FirstIndex(), 8u);
    s.Append(Entry(11, 2));
    s.Sync();
  }
  auto l = Reload(dir);
  CHECK_EQ(l.meta.last_index, 7u);
  CHECK_EQ(l.meta.last_term, 1u);
  CHECK_EQ(l.snap, std::string("state@7"));
  CHECK_EQ(l.entries.size(), 4u);
  CHECK_EQ(l.entries.front().index(), 8u);
  CHECK_EQ(l.entries.back().index(), 11u);
}

TEST(SnapshotWithStaleWalSkipsCoveredEntries) {
  // Crash between writing snapshot.bin and rewriting raft.wal: the WAL still
  // holds entries the snapshot covers. They must be ignored, and the WAL
  // must accept snapshot_index + 1 as the next append.
  std::string dir = testing::TempDir("stale");
  {
    RaftStorage s(dir, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.Append({Entry(1, 1), Entry(2, 1), Entry(3, 1)});
    s.Sync();
  }
  {
    // Write a snapshot at index 5 directly via a second storage instance
    // pointed at a scratch dir, then copy only snapshot.bin over.
    std::string other = testing::TempDir("stale-src");
    RaftStorage s(other, true);
    Loaded l;
    s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
    s.SaveSnapshot({5, 2}, "state@5", {});
    std::ifstream src(other + "/snapshot.bin", std::ios::binary);
    std::ofstream dst(dir + "/snapshot.bin", std::ios::binary);
    dst << src.rdbuf();
  }
  RaftStorage s(dir, true);
  Loaded l;
  s.Load(&l.hs, &l.meta, &l.snap, &l.entries);
  CHECK_EQ(l.meta.last_index, 5u);
  CHECK(l.entries.empty());
  s.Append(Entry(6, 2));
  CHECK_EQ(s.LastIndex(), 6u);
}

TEST_MAIN()
