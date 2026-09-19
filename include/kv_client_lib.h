#pragma once

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "kv.grpc.pb.h"

namespace kv {

struct ClientOptions {
  // Total time an operation may take, across all retries and redirects.
  std::chrono::milliseconds op_timeout{5000};
  // Time allowed for one attempt against one node before trying another.
  std::chrono::milliseconds attempt_timeout{1000};
};

// Leader-aware client for a kv_raft_server cluster.
//
// Only the leader can serve reads and writes. The client remembers which
// node that is; when a request fails it either follows the "leader-addr"
// hint a follower returns, or -- if the node is dead, partitioned, or
// doesn't know the leader either -- moves on to the next endpoint with a
// short exponential backoff. That's the whole of leader rediscovery: no
// separate discovery service, just retries that converge on whoever won
// the latest election.
//
// Retrying a PUT whose first attempt timed out is safe (it's idempotent);
// a retried DELETE may report existed=false if the first attempt actually
// committed.
//
// Thread-safe: one client can be shared by many threads.
class KvClient {
 public:
  explicit KvClient(std::vector<std::string> endpoints, ClientOptions options = {});

  grpc::Status Put(const std::string& key, const std::string& value);
  grpc::Status Get(const std::string& key, std::string* value, bool* found);
  grpc::Status Delete(const std::string& key, bool* existed);

  // Best current guess at the leader's address ("" if unknown).
  std::string leader();

  // How many times a request was re-sent (redirect or failure).
  long retries() const { return retries_.load(); }

  // Parses "host:port,host:port".
  static std::vector<std::string> ParseEndpoints(const std::string& csv);

 private:
  template <typename Fn>
  grpc::Status Run(Fn&& attempt);
  KeyValueStore::Stub* StubFor(const std::string& address);

  ClientOptions options_;
  std::mutex mu_;
  std::vector<std::string> endpoints_;
  std::map<std::string, std::unique_ptr<KeyValueStore::Stub>> stubs_;
  std::string leader_;
  size_t next_endpoint_ = 0;
  std::atomic<long> retries_{0};
};

}  // namespace kv
