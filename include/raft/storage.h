#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "raft.pb.h"

namespace raft {

// The two fields of Raft state that must survive a crash *before* a node
// answers any RPC that depended on them.
struct HardState {
  uint64_t term = 0;
  int32_t voted_for = -1;
};

struct SnapshotMeta {
  uint64_t last_index = 0;
  uint64_t last_term = 0;
};

// On-disk layout of one Raft node, all inside `dir`:
//
//   hardstate      term + votedFor, rewritten atomically (tmp + fsync + rename)
//   snapshot.bin   latest state-machine snapshot, also replaced atomically
//   raft.wal       append-only log of entries after the snapshot
//
// WAL record framing: [u32 payload_len][u32 crc32(payload)][payload], where
// payload is a serialized LogEntry. On startup the WAL is scanned and the
// first record that is short or fails its CRC -- i.e. a write torn by a
// crash -- ends the log; the file is truncated back to the last good
// record so later appends don't land after garbage.
//
// Threading: Append / TruncateSuffix / SaveSnapshot / SaveHardState must be
// externally serialized (RaftNode calls them under its own mutex). Sync()
// may run concurrently with Append from a separate flusher thread -- that's
// how group commit works: many appends, one fsync.
class RaftStorage {
 public:
  RaftStorage(std::string dir, bool fsync_enabled);
  ~RaftStorage();

  RaftStorage(const RaftStorage&) = delete;
  RaftStorage& operator=(const RaftStorage&) = delete;

  // Reads all persisted state. `entries` receives only entries newer than
  // the snapshot, in index order.
  void Load(HardState* hard_state, SnapshotMeta* snapshot_meta, std::string* snapshot_data,
            std::vector<LogEntry>* entries);

  void SaveHardState(const HardState& state);

  // write(2)s entries to the WAL; durable only after the next Sync().
  // Indexes must continue directly from the last appended entry.
  void Append(const std::vector<LogEntry>& entries);
  void Append(const LogEntry& entry);

  // Drops every entry with index >= first_removed.
  void TruncateSuffix(uint64_t first_removed);

  // fsyncs the WAL. Everything Append()ed before this call is durable once
  // it returns.
  void Sync();

  // Atomically installs a new snapshot and rewrites the WAL to hold only
  // `retained` (entries after the snapshot). Both files are synced before
  // this returns.
  void SaveSnapshot(const SnapshotMeta& meta, const std::string& data,
                    const std::vector<LogEntry>& retained);

  // Index range currently in the WAL (0/0 when empty).
  uint64_t FirstIndex() const { return first_index_; }
  uint64_t LastIndex() const { return first_index_ == 0 ? 0 : first_index_ + offsets_.size() - 1; }

  const std::string& dir() const { return dir_; }

 private:
  std::string Path(const char* name) const;
  void OpenWal();
  void LoadWal(uint64_t snapshot_index, std::vector<LogEntry>* entries);
  void WriteFileAtomically(const std::string& path, const std::string& contents);
  void SyncDir();
  void DoSync(int fd);

  std::string dir_;
  bool fsync_enabled_;

  std::mutex fd_mutex_;  // guards fd_ against a concurrent Sync() while SaveSnapshot swaps files
  int fd_ = -1;
  uint64_t file_size_ = 0;
  uint64_t first_index_ = 0;      // index of the first entry in the WAL, 0 if empty
  std::vector<uint64_t> offsets_;  // offsets_[i] = file offset of entry first_index_ + i
};

uint32_t Crc32(const void* data, size_t len);

}  // namespace raft
