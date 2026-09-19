#include "raft/grpc_transport.h"

namespace raft {

grpc::ChannelArguments DefaultChannelArgs() {
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
  args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 100);
  args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
  args.SetInt(GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS, 500);
  args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 10000);
  args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 2000);
  args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
  args.SetMaxReceiveMessageSize(256 * 1024 * 1024);  // snapshots
  args.SetMaxSendMessageSize(256 * 1024 * 1024);
  return args;
}

std::shared_ptr<grpc::Channel> MakeChannel(const std::string& address) {
  return grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(),
                                   DefaultChannelArgs());
}

GrpcTransport::GrpcTransport(const std::map<int, std::string>& peer_addresses) {
  for (const auto& [id, address] : peer_addresses) {
    stubs_[id] = Raft::NewStub(MakeChannel(address));
  }
}

Raft::Stub* GrpcTransport::StubFor(int peer) {
  auto it = stubs_.find(peer);
  return it == stubs_.end() ? nullptr : it->second.get();
}

namespace {
template <typename Req, typename Resp, typename Method>
bool Call(Raft::Stub* stub, Method method, const Req& req, Resp* resp,
          std::chrono::milliseconds timeout) {
  if (stub == nullptr) return false;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + timeout);
  return (stub->*method)(&ctx, req, resp).ok();
}
}  // namespace

bool GrpcTransport::RequestVote(int peer, const RequestVoteRequest& request,
                                RequestVoteResponse* response, std::chrono::milliseconds timeout) {
  return Call(StubFor(peer), &Raft::Stub::RequestVote, request, response, timeout);
}

bool GrpcTransport::AppendEntries(int peer, const AppendEntriesRequest& request,
                                  AppendEntriesResponse* response,
                                  std::chrono::milliseconds timeout) {
  return Call(StubFor(peer), &Raft::Stub::AppendEntries, request, response, timeout);
}

bool GrpcTransport::InstallSnapshot(int peer, const InstallSnapshotRequest& request,
                                    InstallSnapshotResponse* response,
                                    std::chrono::milliseconds timeout) {
  return Call(StubFor(peer), &Raft::Stub::InstallSnapshot, request, response, timeout);
}

}  // namespace raft
