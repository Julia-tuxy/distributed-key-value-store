// kv_admin: operator tool for a kv_raft_server cluster.
//
//   kv_admin status host:port[,host:port...]   per-node role/term/log indexes
//   kv_admin leader host:port[,host:port...]   prints the leader's address
//   kv_admin faults host:port[,...] [--delay-ms=N] [--jitter-ms=N] [--drop=F]
//                                               apply network faults to every listed node
//   kv_admin heal host:port[,...]               clear all injected faults

#include <algorithm>
#include <iomanip>
#include <iostream>
#include <string>

#include "kv_client_lib.h"
#include "raft.grpc.pb.h"
#include "raft/grpc_transport.h"

namespace {

bool QueryStatus(const std::string& addr, raft::StatusResponse* resp) {
  auto stub = raft::RaftAdmin::NewStub(raft::MakeChannel(addr));
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(1000));
  return stub->Status(&ctx, raft::StatusRequest(), resp).ok();
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    std::cerr << "usage: " << argv[0] << " status|leader|faults|heal host:port[,host:port...]\n";
    return 2;
  }
  std::string cmd = argv[1];
  auto endpoints = kv::KvClient::ParseEndpoints(argv[2]);

  size_t w = 10;
  for (const auto& ep : endpoints) w = std::max(w, ep.size() + 2);
  const int width = static_cast<int>(w);

  if (cmd == "status") {
    std::cout << std::left << std::setw(width) << "endpoint" << std::setw(5) << "id" << std::setw(15)
              << "role" << std::setw(7) << "term" << std::setw(8) << "leader" << std::setw(10)
              << "commit" << std::setw(10) << "applied" << std::setw(10) << "last" << "snapshot\n";
    for (const auto& ep : endpoints) {
      raft::StatusResponse s;
      if (!QueryStatus(ep, &s)) {
        std::cout << std::setw(width) << ep << "(unreachable)\n";
        continue;
      }
      std::cout << std::setw(width) << ep << std::setw(5) << s.id() << std::setw(15) << s.role()
                << std::setw(7) << s.term() << std::setw(8) << s.leader_id() << std::setw(10)
                << s.commit_index() << std::setw(10) << s.last_applied() << std::setw(10)
                << s.last_index() << s.snapshot_index() << "\n";
    }
    return 0;
  }
  if (cmd == "leader") {
    for (const auto& ep : endpoints) {
      raft::StatusResponse s;
      if (QueryStatus(ep, &s) && s.role() == "leader") {
        std::cout << ep << "\n";
        return 0;
      }
    }
    std::cerr << "no leader found\n";
    return 1;
  }
  if (cmd == "faults" || cmd == "heal") {
    raft::FaultConfig config;
    for (int i = 3; i < argc; ++i) {
      std::string a = argv[i];
      auto eq = a.find('=');
      std::string k = a.substr(0, eq), v = eq == std::string::npos ? "" : a.substr(eq + 1);
      if (k == "--delay-ms") config.set_delay_ms(static_cast<uint32_t>(std::stoi(v)));
      else if (k == "--jitter-ms") config.set_jitter_ms(static_cast<uint32_t>(std::stoi(v)));
      else if (k == "--drop") config.set_drop_rate(std::stod(v));
      else {
        std::cerr << "unknown flag " << a << "\n";
        return 2;
      }
    }
    if (cmd == "heal") config.Clear();
    int failures = 0;
    for (const auto& ep : endpoints) {
      auto stub = raft::RaftAdmin::NewStub(raft::MakeChannel(ep));
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(1000));
      raft::FaultAck ack;
      if (!stub->SetFaults(&ctx, config, &ack).ok()) {
        std::cerr << ep << ": unreachable\n";
        ++failures;
      }
    }
    std::cout << (cmd == "heal" ? "healed " : "faults set on ") << endpoints.size() - failures
              << " node(s)\n";
    return failures == 0 ? 0 : 1;
  }
  std::cerr << "unknown command " << cmd << "\n";
  return 2;
}
