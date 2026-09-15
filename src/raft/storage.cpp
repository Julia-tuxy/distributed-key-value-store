#include "raft/storage.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>

namespace raft {

namespace {

std::array<uint32_t, 256> MakeCrcTable() {
  std::array<uint32_t, 256> table{};
  for (uint32_t i = 0; i < 256; ++i) {
    uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
    table[i] = c;
  }
  return table;
}

[[noreturn]] void Fail(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

void PutU32(std::string* out, uint32_t v) {
  for (int i = 0; i < 4; ++i) out->push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
void PutU64(std::string* out, uint64_t v) {
  for (int i = 0; i < 8; ++i) out->push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
uint32_t GetU32(const char* p) {
  uint32_t v = 0;
  for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}
uint64_t GetU64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}

bool ReadWholeFile(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return false;
  std::ostringstream ss;
  ss << in.rdbuf();
  *out = ss.str();
  return true;
}

void WriteAll(int fd, const char* data, size_t len) {
  while (len > 0) {
    ssize_t n = ::write(fd, data, len);
    if (n < 0) {
      if (errno == EINTR) continue;
      Fail("write");
    }
    data += n;
    len -= static_cast<size_t>(n);
  }
}

std::string EncodeRecord(const LogEntry& entry) {
  std::string payload;
  entry.SerializeToString(&payload);
  std::string record;
  record.reserve(payload.size() + 8);
  PutU32(&record, static_cast<uint32_t>(payload.size()));
  PutU32(&record, Crc32(payload.data(), payload.size()));
  record += payload;
  return record;
}

}  // namespace

uint32_t Crc32(const void* data, size_t len) {
  static const std::array<uint32_t, 256> table = MakeCrcTable();
  uint32_t c = 0xFFFFFFFFu;
  auto* p = static_cast<const unsigned char*>(data);
  for (size_t i = 0; i < len; ++i) c = table[(c ^ p[i]) & 0xff] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

RaftStorage::RaftStorage(std::string dir, bool fsync_enabled)
    : dir_(std::move(dir)), fsync_enabled_(fsync_enabled) {
  if (::mkdir(dir_.c_str(), 0755) != 0 && errno != EEXIST) Fail("mkdir " + dir_);
}

RaftStorage::~RaftStorage() {
  if (fd_ >= 0) ::close(fd_);
}

std::string RaftStorage::Path(const char* name) const { return dir_ + "/" + name; }

void RaftStorage::DoSync(int fd) {
  if (!fsync_enabled_) return;
#if defined(__linux__)
  if (::fdatasync(fd) != 0) Fail("fdatasync");
#else
  // Plain fsync on macOS hands data to the drive but doesn't force a cache
  // flush (that's F_FULLFSYNC, which is ~10x slower). It's the same
  // guarantee most databases settle for on a Mac dev box.
  if (::fsync(fd) != 0) Fail("fsync");
#endif
}

void RaftStorage::SyncDir() {
  if (!fsync_enabled_) return;
  int dfd = ::open(dir_.c_str(), O_RDONLY);
  if (dfd < 0) Fail("open dir");
  ::fsync(dfd);
  ::close(dfd);
}

void RaftStorage::WriteFileAtomically(const std::string& path, const std::string& contents) {
  std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) Fail("open " + tmp);
  WriteAll(fd, contents.data(), contents.size());
  DoSync(fd);
  ::close(fd);
  if (::rename(tmp.c_str(), path.c_str()) != 0) Fail("rename " + tmp);
  SyncDir();
}

void RaftStorage::OpenWal() {
  fd_ = ::open(Path("raft.wal").c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd_ < 0) Fail("open wal");
}

void RaftStorage::Load(HardState* hard_state, SnapshotMeta* snapshot_meta,
                       std::string* snapshot_data, std::vector<LogEntry>* entries) {
  *hard_state = HardState{};
  *snapshot_meta = SnapshotMeta{};
  snapshot_data->clear();
  entries->clear();

  std::string buf;
  if (ReadWholeFile(Path("hardstate"), &buf) && buf.size() == 16) {
    uint32_t crc = GetU32(buf.data() + 12);
    if (crc == Crc32(buf.data(), 12)) {
      hard_state->term = GetU64(buf.data());
      hard_state->voted_for = static_cast<int32_t>(GetU32(buf.data() + 8));
    } else {
      throw std::runtime_error("hardstate checksum mismatch");
    }
  }

  if (ReadWholeFile(Path("snapshot.bin"), &buf) && buf.size() >= 28) {
    uint64_t index = GetU64(buf.data());
    uint64_t term = GetU64(buf.data() + 8);
    uint64_t len = GetU64(buf.data() + 16);
    uint32_t crc = GetU32(buf.data() + 24);
    if (buf.size() != 28 + len || Crc32(buf.data() + 28, len) != crc) {
      throw std::runtime_error("snapshot checksum mismatch");
    }
    snapshot_meta->last_index = index;
    snapshot_meta->last_term = term;
    snapshot_data->assign(buf.data() + 28, len);
  }

  LoadWal(snapshot_meta->last_index, entries);
}

void RaftStorage::LoadWal(uint64_t snapshot_index, std::vector<LogEntry>* entries) {
  std::string buf;
  ReadWholeFile(Path("raft.wal"), &buf);

  first_index_ = 0;
  offsets_.clear();
  size_t pos = 0;
  while (pos + 8 <= buf.size()) {
    uint32_t len = GetU32(buf.data() + pos);
    uint32_t crc = GetU32(buf.data() + pos + 4);
    if (pos + 8 + len > buf.size()) break;  // torn write: header made it, payload didn't
    const char* payload = buf.data() + pos + 8;
    if (Crc32(payload, len) != crc) break;
    LogEntry entry;
    if (!entry.ParseFromArray(payload, static_cast<int>(len))) break;
    if (first_index_ != 0 && entry.index() != LastIndex() + 1) break;
    if (first_index_ == 0) first_index_ = entry.index();
    offsets_.push_back(pos);
    if (entry.index() > snapshot_index) entries->push_back(std::move(entry));
    pos += 8 + len;
  }

  OpenWal();
  if (pos != buf.size()) {
    // Cut off the partial record so the next append starts on a clean boundary.
    if (::ftruncate(fd_, static_cast<off_t>(pos)) != 0) Fail("ftruncate wal");
    DoSync(fd_);
  }
  file_size_ = pos;

  // Everything left in the WAL is already covered by the snapshot (we
  // crashed between installing a snapshot and rewriting the WAL). Empty it
  // so the next append, at snapshot_index + 1, is contiguous.
  if (entries->empty() && first_index_ != 0) {
    if (::ftruncate(fd_, 0) != 0) Fail("ftruncate wal");
    DoSync(fd_);
    first_index_ = 0;
    offsets_.clear();
    file_size_ = 0;
  }

  if (!entries->empty() && entries->front().index() != snapshot_index + 1) {
    throw std::runtime_error("WAL does not continue from snapshot index " +
                             std::to_string(snapshot_index));
  }
}

void RaftStorage::SaveHardState(const HardState& state) {
  std::string buf;
  PutU64(&buf, state.term);
  PutU32(&buf, static_cast<uint32_t>(state.voted_for));
  PutU32(&buf, Crc32(buf.data(), buf.size()));
  WriteFileAtomically(Path("hardstate"), buf);
}

void RaftStorage::Append(const LogEntry& entry) {
  if (fd_ < 0) OpenWal();
  if (first_index_ != 0 && entry.index() != LastIndex() + 1) {
    throw std::logic_error("non-contiguous WAL append at index " + std::to_string(entry.index()));
  }
  std::string record = EncodeRecord(entry);
  WriteAll(fd_, record.data(), record.size());
  if (first_index_ == 0) first_index_ = entry.index();
  offsets_.push_back(file_size_);
  file_size_ += record.size();
}

void RaftStorage::Append(const std::vector<LogEntry>& entries) {
  if (entries.empty()) return;
  if (fd_ < 0) OpenWal();
  if (first_index_ != 0 && entries.front().index() != LastIndex() + 1) {
    throw std::logic_error("non-contiguous WAL append at index " +
                           std::to_string(entries.front().index()));
  }
  // One write(2) for the whole batch.
  std::string batch;
  uint64_t offset = file_size_;
  std::vector<uint64_t> new_offsets;
  new_offsets.reserve(entries.size());
  for (const auto& entry : entries) {
    std::string record = EncodeRecord(entry);
    new_offsets.push_back(offset);
    offset += record.size();
    batch += record;
  }
  WriteAll(fd_, batch.data(), batch.size());
  if (first_index_ == 0) first_index_ = entries.front().index();
  offsets_.insert(offsets_.end(), new_offsets.begin(), new_offsets.end());
  file_size_ = offset;
}

void RaftStorage::TruncateSuffix(uint64_t first_removed) {
  if (first_index_ == 0 || first_removed > LastIndex()) return;
  uint64_t keep = first_removed <= first_index_ ? 0 : first_removed - first_index_;
  uint64_t new_size = offsets_[keep];  // offsets_[0] == 0
  if (::ftruncate(fd_, static_cast<off_t>(new_size)) != 0) Fail("ftruncate wal");
  offsets_.resize(keep);
  if (offsets_.empty()) first_index_ = 0;
  file_size_ = new_size;
}

void RaftStorage::Sync() {
  std::lock_guard<std::mutex> lock(fd_mutex_);
  if (fd_ >= 0) DoSync(fd_);
}

void RaftStorage::SaveSnapshot(const SnapshotMeta& meta, const std::string& data,
                               const std::vector<LogEntry>& retained) {
  std::string buf;
  PutU64(&buf, meta.last_index);
  PutU64(&buf, meta.last_term);
  PutU64(&buf, data.size());
  PutU32(&buf, Crc32(data.data(), data.size()));
  buf += data;
  WriteFileAtomically(Path("snapshot.bin"), buf);

  // Rewrite the WAL with just the retained suffix. If we crash after the
  // snapshot rename but before this one, Load() simply skips WAL entries
  // the snapshot already covers.
  std::string wal;
  std::vector<uint64_t> offsets;
  for (const auto& entry : retained) {
    offsets.push_back(wal.size());
    wal += EncodeRecord(entry);
  }
  WriteFileAtomically(Path("raft.wal"), wal);

  std::lock_guard<std::mutex> lock(fd_mutex_);
  if (fd_ >= 0) ::close(fd_);
  OpenWal();
  offsets_ = std::move(offsets);
  first_index_ = retained.empty() ? 0 : retained.front().index();
  file_size_ = wal.size();
}

}  // namespace raft
