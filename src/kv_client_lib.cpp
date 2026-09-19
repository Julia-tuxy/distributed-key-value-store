#include "kv_client_lib.h"

#include <algorithm>
#include <sstream>
#include <thread>

#include "raft/grpc_transport.h"

namespace kv {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

KvClient::KvClient(std::vector<std::string> endpoints, ClientOptions options)
    : options_(options), endpoints_(std::move(endpoints)) {}

std::vector<std::string> KvClient::ParseEndpoints(const std::string& csv) {
  std::vector<std::string> out;
  std::stringstream ss(csv);
  std::string item;
  while (std::getline(ss, item, ',')) {
    if (!item.empty()) out.push_back(item);
  }
  return out;
}

std::string KvClient::leader() {
  std::lock_guard<std::mutex> lock(mu_);
  return leader_;
}

KeyValueStore::Stub* KvClient::StubFor(const std::string& address) {
  auto it = stubs_.find(address);
  if (it == stubs_.end()) {
    it = stubs_.emplace(address, KeyValueStore::NewStub(raft::MakeChannel(address))).first;
  }
  return it->second.get();
}

template <typename Fn>
grpc::Status KvClient::Run(Fn&& attempt) {
  const auto deadline = Clock::now() + options_.op_timeout;
  auto backoff = milliseconds(10);
  grpc::Status status(grpc::StatusCode::UNAVAILABLE, "no endpoints");
  bool first = true;

  while (true) {
    std::string target;
    KeyValueStore::Stub* stub;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (endpoints_.empty()) return status;
      target = leader_.empty() ? endpoints_[next_endpoint_ % endpoints_.size()] : leader_;
      stub = StubFor(target);
    }
    if (!first) retries_.fetch_add(1, std::memory_order_relaxed);
    first = false;

    auto now = Clock::now();
    auto attempt_deadline = std::min(deadline, now + options_.attempt_timeout);
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() +
                     std::chrono::duration_cast<std::chrono::microseconds>(attempt_deadline - now));
    status = attempt(stub, &ctx);

    if (status.ok()) {
      std::lock_guard<std::mutex> lock(mu_);
      leader_ = target;
      return status;
    }
    switch (status.error_code()) {
      case grpc::StatusCode::UNAVAILABLE:
      case grpc::StatusCode::DEADLINE_EXCEEDED:
      case grpc::StatusCode::CANCELLED:
      case grpc::StatusCode::UNKNOWN:
        break;  // retryable
      default:
        return status;
    }

    std::string hint;
    const auto& trailers = ctx.GetServerTrailingMetadata();
    auto it = trailers.find("leader-addr");
    if (it != trailers.end()) hint.assign(it->second.data(), it->second.size());

    bool follow_hint = false;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (!hint.empty() && hint != target) {
        leader_ = hint;  // redirect: go straight to the leader, no backoff
        follow_hint = true;
        if (std::find(endpoints_.begin(), endpoints_.end(), hint) == endpoints_.end()) {
          endpoints_.push_back(hint);
        }
      } else {
        // Dead, partitioned, or leaderless node: try the next one.
        if (leader_ == target) leader_.clear();
        next_endpoint_++;
      }
    }

    if (Clock::now() >= deadline) return status;
    if (!follow_hint) {
      auto sleep = std::min<Clock::duration>(backoff, deadline - Clock::now());
      std::this_thread::sleep_for(sleep);
      backoff = std::min(backoff * 2, milliseconds(200));
    }
  }
}

grpc::Status KvClient::Put(const std::string& key, const std::string& value) {
  PutRequest req;
  req.set_key(key);
  req.set_value(value);
  return Run([&](KeyValueStore::Stub* stub, grpc::ClientContext* ctx) {
    PutResponse resp;
    return stub->Put(ctx, req, &resp);
  });
}

grpc::Status KvClient::Get(const std::string& key, std::string* value, bool* found) {
  GetRequest req;
  req.set_key(key);
  return Run([&](KeyValueStore::Stub* stub, grpc::ClientContext* ctx) {
    GetResponse resp;
    auto s = stub->Get(ctx, req, &resp);
    if (s.ok()) {
      *found = resp.found();
      *value = resp.value();
    }
    return s;
  });
}

grpc::Status KvClient::Delete(const std::string& key, bool* existed) {
  DeleteRequest req;
  req.set_key(key);
  return Run([&](KeyValueStore::Stub* stub, grpc::ClientContext* ctx) {
    DeleteResponse resp;
    auto s = stub->Delete(ctx, req, &resp);
    if (s.ok()) *existed = resp.existed();
    return s;
  });
}

}  // namespace kv
