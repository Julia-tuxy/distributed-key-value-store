// kv_admin: operator tool for a kv_raft_server cluster.
//
//   kv_admin status host:port[,host:port...]   per-node role/term/log indexes
//   kv_admin leader host:port[,host:port...]   prints the leader's address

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
    std::cerr << "usage: " << argv[0] << " status|leader host:port[,host:port...]\n";
    return 2;
  }
  std::string cmd = argv[1];
  auto endpoints = kv::KvClient::ParseEndpoints(argv[2]);

  if (cmd == "status") {
    std::cout << std::left << std::setw(22) << "endpoint" << std::setw(5) << "id" << std::setw(15)
              << "role" << std::setw(7) << "term" << std::setw(8) << "leader" << std::setw(10)
              << "commit" << std::setw(10) << "applied" << std::setw(10) << "last" << "snapshot\n";
    for (const auto& ep : endpoints) {
      raft::StatusResponse s;
      if (!QueryStatus(ep, &s)) {
        std::cout << std::setw(22) << ep << "(unreachable)\n";
        continue;
      }
      std::cout << std::setw(22) << ep << std::setw(5) << s.id() << std::setw(15) << s.role()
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
  std::cerr << "unknown command " << cmd << "\n";
  return 2;
}
