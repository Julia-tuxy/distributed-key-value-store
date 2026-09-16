#pragma once

#include <chrono>

#include "raft.pb.h"

namespace raft {

// How a RaftNode talks to its peers. Calls are synchronous and must return
// within `timeout`; a false return means "no response" (peer down, message
// lost, deadline hit) and the caller simply retries later.
//
// The production implementation is gRPC (grpc_transport.cpp); the tests use
// an in-process network that can delay, drop and partition messages.
class RaftTransport {
 public:
  virtual ~RaftTransport() = default;

  virtual bool RequestVote(int peer, const RequestVoteRequest& request,
                           RequestVoteResponse* response, std::chrono::milliseconds timeout) = 0;

  virtual bool AppendEntries(int peer, const AppendEntriesRequest& request,
                             AppendEntriesResponse* response,
                             std::chrono::milliseconds timeout) = 0;

  virtual bool InstallSnapshot(int peer, const InstallSnapshotRequest& request,
                               InstallSnapshotResponse* response,
                               std::chrono::milliseconds timeout) = 0;
};

}  // namespace raft
