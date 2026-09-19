#pragma once

#include <map>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>

#include "raft.grpc.pb.h"
#include "raft/transport.h"

namespace raft {

// Channel settings shared by every gRPC client in the project (peer
// transport, KV client library, admin tools).
//
// gRPC's defaults are tuned for long-lived, rarely-failing backends: a
// failed connection backs off up to 120 s before reconnecting, and DNS is
// re-resolved at most every 30 s. In a Raft cluster where pods die and
// come back with new IPs, both would turn a sub-second failover into a
// minute-long outage, so they're tightened here.
grpc::ChannelArguments DefaultChannelArgs();

std::shared_ptr<grpc::Channel> MakeChannel(const std::string& address);

// RaftTransport over gRPC: one channel + stub per peer, created eagerly.
class GrpcTransport : public RaftTransport {
 public:
  explicit GrpcTransport(const std::map<int, std::string>& peer_addresses);

  bool RequestVote(int peer, const RequestVoteRequest& request, RequestVoteResponse* response,
                   std::chrono::milliseconds timeout) override;
  bool AppendEntries(int peer, const AppendEntriesRequest& request,
                     AppendEntriesResponse* response, std::chrono::milliseconds timeout) override;
  bool InstallSnapshot(int peer, const InstallSnapshotRequest& request,
                       InstallSnapshotResponse* response,
                       std::chrono::milliseconds timeout) override;

 private:
  Raft::Stub* StubFor(int peer);

  std::map<int, std::unique_ptr<Raft::Stub>> stubs_;
};

}  // namespace raft
