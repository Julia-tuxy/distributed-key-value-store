// kv_raft_server: one member of a Raft-replicated key-value cluster.
//
// A single gRPC port serves three services:
//   kv.KeyValueStore  -- client API (same service the old coordinator spoke,
//                        so kv_client / kv_benchmark work unchanged)
//   raft.Raft         -- peer-to-peer consensus RPCs
//   raft.RaftAdmin    -- status for operators and the chaos harness
//
// Cluster membership comes from either an explicit list
//   --id=0 --peers=0=localhost:7001,1=localhost:7002,2=localhost:7003
// or, under a Kubernetes StatefulSet, from the pod's ordinal + DNS template
//   --id-from-hostname --replicas=3 --peer-template=kv-{id}.kv-headless:7000

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>

#include "kv.grpc.pb.h"
#include "metrics/metrics.h"
#include "raft.grpc.pb.h"
#include "raft/fault_injector.h"
#include "raft/grpc_transport.h"
#include "raft/kv_state_machine.h"
#include "raft/raft_node.h"

namespace {

using Code = raft::RaftNode::Code;
using std::chrono::milliseconds;

constexpr auto kMaxClientWait = milliseconds(5000);

// --- flag parsing ----------------------------------------------------------

std::map<std::string, std::string> ParseFlags(int argc, char** argv) {
  std::map<std::string, std::string> flags;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg.rfind("--", 0) != 0) {
      std::cerr << "unexpected argument: " << arg << "\n";
      std::exit(2);
    }
    arg = arg.substr(2);
    auto eq = arg.find('=');
    if (eq == std::string::npos) {
      flags[arg] = "true";
    } else {
      flags[arg.substr(0, eq)] = arg.substr(eq + 1);
    }
  }
  return flags;
}

std::string Flag(const std::map<std::string, std::string>& f, const std::string& name,
                 const std::string& def = "") {
  auto it = f.find(name);
  return it == f.end() ? def : it->second;
}

int IntFlag(const std::map<std::string, std::string>& f, const std::string& name, int def) {
  auto v = Flag(f, name);
  return v.empty() ? def : std::stoi(v);
}

bool BoolFlag(const std::map<std::string, std::string>& f, const std::string& name) {
  auto v = Flag(f, name);
  return v == "true" || v == "1";
}

// "kv-2" -> 2: a StatefulSet pod's identity is its ordinal suffix.
int OrdinalFromHostname() {
  const char* env = std::getenv("POD_NAME");
  std::string name;
  if (env != nullptr) {
    name = env;
  } else {
    char buf[256] = {0};
    gethostname(buf, sizeof(buf) - 1);
    name = buf;
  }
  auto dash = name.rfind('-');
  if (dash == std::string::npos) {
    std::cerr << "cannot derive ordinal from hostname '" << name << "'\n";
    std::exit(2);
  }
  return std::stoi(name.substr(dash + 1));
}

std::map<int, std::string> ParsePeers(const std::string& spec) {
  std::map<int, std::string> peers;
  std::stringstream ss(spec);
  std::string item;
  while (std::getline(ss, item, ',')) {
    auto eq = item.find('=');
    if (eq == std::string::npos) {
      std::cerr << "bad --peers entry '" << item << "' (want id=host:port)\n";
      std::exit(2);
    }
    peers[std::stoi(item.substr(0, eq))] = item.substr(eq + 1);
  }
  return peers;
}

std::map<int, std::string> PeersFromTemplate(const std::string& tmpl, int replicas) {
  std::map<int, std::string> peers;
  for (int i = 0; i < replicas; ++i) {
    std::string addr = tmpl;
    auto pos = addr.find("{id}");
    if (pos != std::string::npos) addr.replace(pos, 4, std::to_string(i));
    peers[i] = addr;
  }
  return peers;
}

std::string PortOf(const std::string& address) { return address.substr(address.rfind(':') + 1); }

// --- services --------------------------------------------------------------

class RaftServiceImpl final : public raft::Raft::Service {
 public:
  RaftServiceImpl(raft::RaftNode* node, std::shared_ptr<raft::FaultInjector> faults)
      : node_(node), faults_(std::move(faults)) {}

  grpc::Status RequestVote(grpc::ServerContext* ctx, const raft::RequestVoteRequest* req,
                           raft::RequestVoteResponse* resp) override {
    return Handle(ctx, req->candidate_id(), [&] { node_->HandleRequestVote(*req, resp); });
  }
  grpc::Status AppendEntries(grpc::ServerContext* ctx, const raft::AppendEntriesRequest* req,
                             raft::AppendEntriesResponse* resp) override {
    return Handle(ctx, req->leader_id(), [&] { node_->HandleAppendEntries(*req, resp); });
  }
  grpc::Status InstallSnapshot(grpc::ServerContext* ctx, const raft::InstallSnapshotRequest* req,
                               raft::InstallSnapshotResponse* resp) override {
    return Handle(ctx, req->leader_id(), [&] { node_->HandleInstallSnapshot(*req, resp); });
  }

 private:
  // Inbound half of fault injection: requests from a partitioned peer are
  // never processed, and our *responses* get this node's delay/loss -- the
  // sender's FaultyTransport already applied its own to the request.
  template <typename Fn>
  grpc::Status Handle(grpc::ServerContext* ctx, int sender, Fn&& handle) {
    if (faults_->Blocked(sender)) return Lose(ctx);
    handle();
    if (faults_->Drop()) return Lose(ctx);
    auto delay = faults_->Delay();
    if (delay.count() > 0) std::this_thread::sleep_for(delay);
    return grpc::Status::OK;
  }

  static grpc::Status Lose(grpc::ServerContext* ctx) {
    // Hold the call until the caller gives up, as a lost packet would.
    auto cap = std::chrono::system_clock::now() + std::chrono::seconds(5);
    std::this_thread::sleep_until(std::min(ctx->deadline(), cap));
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "fault injection: message lost");
  }

  raft::RaftNode* node_;
  std::shared_ptr<raft::FaultInjector> faults_;
};

// Per-operation request latency and outcome counts.
class RequestMetrics {
 public:
  RequestMetrics(metrics::Registry* r, const std::string& op) : registry_(r), op_(op) {
    latency_ = r->GetHistogram("kv_request_duration_seconds",
                               "Client request latency at the server, by operation and outcome",
                               metrics::LatencyBuckets(), {{"op", op}});
  }
  void Record(std::chrono::steady_clock::time_point start, const grpc::Status& s) {
    double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    if (s.ok()) latency_->Observe(secs);
    Outcome(s)->Inc();
  }

 private:
  metrics::Counter* Outcome(const grpc::Status& s) {
    const char* outcome = "ok";
    if (!s.ok()) outcome = s.error_message() == "not leader" ? "not_leader" : "error";
    return registry_->GetCounter("kv_requests_total", "Client requests by operation and outcome",
                                 {{"op", op_}, {"outcome", outcome}});
  }
  metrics::Registry* registry_;
  std::string op_;
  metrics::Histogram* latency_;
};

class KvServiceImpl final : public kv::KeyValueStore::Service {
 public:
  KvServiceImpl(raft::RaftNode* node, raft::KvStateMachine* sm, std::map<int, std::string> peers,
                metrics::Registry* registry)
      : node_(node),
        sm_(sm),
        peers_(std::move(peers)),
        get_metrics_(registry, "get"),
        put_metrics_(registry, "put"),
        delete_metrics_(registry, "delete") {}

  grpc::Status Get(grpc::ServerContext* ctx, const kv::GetRequest* req,
                   kv::GetResponse* resp) override {
    auto start = std::chrono::steady_clock::now();
    auto s = DoGet(ctx, req, resp);
    get_metrics_.Record(start, s);
    return s;
  }

  grpc::Status Put(grpc::ServerContext* ctx, const kv::PutRequest* req,
                   kv::PutResponse* resp) override {
    auto start = std::chrono::steady_clock::now();
    auto s = DoPut(ctx, req, resp);
    put_metrics_.Record(start, s);
    return s;
  }

  grpc::Status Delete(grpc::ServerContext* ctx, const kv::DeleteRequest* req,
                      kv::DeleteResponse* resp) override {
    auto start = std::chrono::steady_clock::now();
    auto s = DoDelete(ctx, req, resp);
    delete_metrics_.Record(start, s);
    return s;
  }

  grpc::Status Ping(grpc::ServerContext*, const kv::PingRequest*, kv::PingResponse* resp) override {
    resp->set_ok(true);
    return grpc::Status::OK;
  }

 private:
  grpc::Status DoGet(grpc::ServerContext* ctx, const kv::GetRequest* req, kv::GetResponse* resp) {
    int hint = -1;
    Code code = node_->WaitForReadable(Budget(ctx), &hint);
    if (code != Code::kOk) return Error(ctx, code, hint);
    auto value = sm_->store().Get(req->key());
    resp->set_found(value.has_value());
    if (value) resp->set_value(*value);
    return grpc::Status::OK;
  }

  grpc::Status DoPut(grpc::ServerContext* ctx, const kv::PutRequest* req, kv::PutResponse* resp) {
    auto r = node_->Propose(raft::KvStateMachine::EncodePut(req->key(), req->value()), Budget(ctx));
    if (r.code != Code::kOk) return Error(ctx, r.code, r.leader_hint);
    resp->set_success(true);
    return grpc::Status::OK;
  }

  grpc::Status DoDelete(grpc::ServerContext* ctx, const kv::DeleteRequest* req,
                        kv::DeleteResponse* resp) {
    auto r = node_->Propose(raft::KvStateMachine::EncodeDelete(req->key()), Budget(ctx));
    if (r.code != Code::kOk) return Error(ctx, r.code, r.leader_hint);
    resp->set_existed(r.result == "1");
    return grpc::Status::OK;
  }

  // How long we may block: the client's remaining deadline, capped.
  static milliseconds Budget(grpc::ServerContext* ctx) {
    auto remaining = std::chrono::duration_cast<milliseconds>(ctx->deadline() -
                                                              std::chrono::system_clock::now());
    if (remaining <= milliseconds(0) || remaining > kMaxClientWait) return kMaxClientWait;
    return remaining;
  }

  // Non-leaders answer UNAVAILABLE and attach the leader's address as
  // trailing metadata, so clients can go straight there.
  grpc::Status Error(grpc::ServerContext* ctx, Code code, int leader_hint) {
    auto it = peers_.find(leader_hint);
    if (it != peers_.end()) {
      ctx->AddTrailingMetadata("leader-id", std::to_string(leader_hint));
      ctx->AddTrailingMetadata("leader-addr", it->second);
    }
    switch (code) {
      case Code::kNotLeader:
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "not leader");
      case Code::kTimeout:
        return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "timed out; outcome unknown");
      case Code::kUnknown:
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "lost leadership; outcome unknown");
      case Code::kShutdown:
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "shutting down");
      case Code::kOk:
        break;
    }
    return grpc::Status::OK;
  }

  raft::RaftNode* node_;
  raft::KvStateMachine* sm_;
  std::map<int, std::string> peers_;
  RequestMetrics get_metrics_, put_metrics_, delete_metrics_;
};

class AdminServiceImpl final : public raft::RaftAdmin::Service {
 public:
  AdminServiceImpl(raft::RaftNode* node, std::map<int, std::string> peers,
                   std::shared_ptr<raft::FaultInjector> faults)
      : node_(node), peers_(std::move(peers)), faults_(std::move(faults)) {}

  grpc::Status SetFaults(grpc::ServerContext*, const raft::FaultConfig* config,
                         raft::FaultAck*) override {
    faults_->Set(*config);
    std::cerr << "faults: delay=" << config->delay_ms() << "ms jitter=" << config->jitter_ms()
              << "ms drop=" << config->drop_rate() << " blocked=" << config->blocked_peers_size()
              << " peer(s)\n";
    return grpc::Status::OK;
  }

  grpc::Status Status(grpc::ServerContext*, const raft::StatusRequest*,
                      raft::StatusResponse* resp) override {
    auto s = node_->Status();
    resp->set_id(s.id);
    resp->set_role(raft::RoleName(s.role));
    resp->set_term(s.term);
    resp->set_leader_id(s.leader_id);
    auto it = peers_.find(s.leader_id);
    if (it != peers_.end()) resp->set_leader_address(it->second);
    resp->set_commit_index(s.commit_index);
    resp->set_last_applied(s.last_applied);
    resp->set_last_index(s.last_index);
    resp->set_snapshot_index(s.first_index);
    return grpc::Status::OK;
  }

 private:
  raft::RaftNode* node_;
  std::map<int, std::string> peers_;
  std::shared_ptr<raft::FaultInjector> faults_;
};

void Usage(const char* prog) {
  std::cerr
      << "usage: " << prog << " [flags]\n"
      << "  --id=N                    this node's id (or --id-from-hostname)\n"
      << "  --peers=0=h:p,1=h:p,...   every member including this one\n"
      << "  --peer-template=T --replicas=N   members from a DNS template, {id} = ordinal\n"
      << "  --listen=ADDR             default 0.0.0.0:<this node's port>\n"
      << "  --data-dir=DIR            default ./data/node-<id>\n"
      << "  --heartbeat-ms=50 --election-min-ms=300 --election-max-ms=600\n"
      << "  --rpc-timeout-ms=500 --snapshot-threshold=10000\n"
      << "  --metrics-port=9100        Prometheus /metrics and /healthz (0 disables)\n"
      << "  --pre-vote=true|false (or --no-prevote) --no-fsync --quiet\n";
}

}  // namespace

int main(int argc, char** argv) {
  auto flags = ParseFlags(argc, argv);
  if (flags.count("help")) {
    Usage(argv[0]);
    return 0;
  }

  int id = BoolFlag(flags, "id-from-hostname") ? OrdinalFromHostname() : IntFlag(flags, "id", -1);
  std::map<int, std::string> peers;
  if (!Flag(flags, "peers").empty()) {
    peers = ParsePeers(Flag(flags, "peers"));
  } else if (!Flag(flags, "peer-template").empty()) {
    peers = PeersFromTemplate(Flag(flags, "peer-template"), IntFlag(flags, "replicas", 3));
  }
  if (id < 0 || !peers.count(id)) {
    Usage(argv[0]);
    return 2;
  }

  raft::RaftConfig config;
  config.id = id;
  for (const auto& [pid, addr] : peers) config.members.push_back(pid);
  config.data_dir = Flag(flags, "data-dir", "./data/node-" + std::to_string(id));
  config.heartbeat_ms = IntFlag(flags, "heartbeat-ms", config.heartbeat_ms);
  config.election_timeout_min_ms = IntFlag(flags, "election-min-ms", config.election_timeout_min_ms);
  config.election_timeout_max_ms = IntFlag(flags, "election-max-ms", config.election_timeout_max_ms);
  config.rpc_timeout_ms = IntFlag(flags, "rpc-timeout-ms", config.rpc_timeout_ms);
  config.snapshot_threshold = static_cast<uint64_t>(
      IntFlag(flags, "snapshot-threshold", static_cast<int>(config.snapshot_threshold)));
  config.fsync = !BoolFlag(flags, "no-fsync");
  config.pre_vote = !BoolFlag(flags, "no-prevote") && Flag(flags, "pre-vote", "true") != "false";
  config.log_transitions = !BoolFlag(flags, "quiet");

  std::string listen = Flag(flags, "listen", "0.0.0.0:" + PortOf(peers[id]));

  metrics::Registry registry;
  config.metrics = &registry;
  registry.GetGauge("raft_election_timeout_min_seconds", "Configured minimum election timeout")
      ->Set(config.election_timeout_min_ms / 1000.0);
  registry.GetGauge("raft_heartbeat_interval_seconds", "Configured heartbeat interval")
      ->Set(config.heartbeat_ms / 1000.0);
  int metrics_port = IntFlag(flags, "metrics-port", 9100);
  std::unique_ptr<metrics::HttpExposer> exposer;

  // Block SIGINT/SIGTERM before any threads start so they're delivered to
  // sigwait() below rather than killing the process mid-write.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  std::map<int, std::string> others = peers;
  others.erase(id);
  auto faults = std::make_shared<raft::FaultInjector>();
  auto transport = std::make_shared<raft::FaultyTransport>(
      std::make_shared<raft::GrpcTransport>(others), faults);
  raft::KvStateMachine sm;
  raft::RaftNode node(config, transport, &sm);

  RaftServiceImpl raft_service(&node, faults);
  KvServiceImpl kv_service(&node, &sm, peers, &registry);
  AdminServiceImpl admin_service(&node, peers, faults);

  grpc::ServerBuilder builder;
  builder.AddListeningPort(listen, grpc::InsecureServerCredentials());
  builder.SetMaxReceiveMessageSize(256 * 1024 * 1024);
  builder.RegisterService(&raft_service);
  builder.RegisterService(&kv_service);
  builder.RegisterService(&admin_service);
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  if (!server) {
    std::cerr << "failed to listen on " << listen << "\n";
    return 1;
  }

  node.Start();
  if (metrics_port > 0) exposer = std::make_unique<metrics::HttpExposer>(&registry, metrics_port);
  std::cerr << "kv_raft_server: node " << id << " of " << peers.size() << " listening on " << listen
            << ", data in " << config.data_dir << ", election timeout "
            << config.election_timeout_min_ms << "-" << config.election_timeout_max_ms
            << " ms, heartbeat " << config.heartbeat_ms << " ms, metrics on :" << metrics_port
            << "\n";

  int sig = 0;
  sigwait(&signals, &sig);
  std::cerr << "kv_raft_server: signal " << sig << ", shutting down\n";
  // Stop the node first: that releases any handler blocked waiting for a
  // commit (it returns UNAVAILABLE), so the server can drain promptly.
  exposer.reset();
  node.Stop();
  server->Shutdown(std::chrono::system_clock::now() + milliseconds(500));
  return 0;
}
