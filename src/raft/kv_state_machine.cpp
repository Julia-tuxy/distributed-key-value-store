#include "raft/kv_state_machine.h"

#include <unordered_map>

#include "raft.pb.h"

namespace raft {

std::string KvStateMachine::Apply(const std::string& command) {
  Command cmd;
  if (!cmd.ParseFromString(command)) return "";
  switch (cmd.op()) {
    case Command::PUT:
      store_.Put(cmd.key(), cmd.value());
      return "";
    case Command::DELETE:
      return store_.Delete(cmd.key()) ? "1" : "0";
    default:
      return "";
  }
}

std::string KvStateMachine::TakeSnapshot() {
  KvSnapshot snapshot;
  for (auto& [key, value] : store_.Dump()) {
    KvPair* pair = snapshot.add_pairs();
    pair->set_key(key);
    pair->set_value(value);
  }
  std::string out;
  snapshot.SerializeToString(&out);
  return out;
}

void KvStateMachine::Restore(const std::string& data) {
  KvSnapshot snapshot;
  snapshot.ParseFromString(data);
  std::unordered_map<std::string, std::string> map;
  map.reserve(snapshot.pairs_size());
  for (const auto& pair : snapshot.pairs()) map[pair.key()] = pair.value();
  store_.Replace(std::move(map));
}

std::string KvStateMachine::EncodePut(const std::string& key, const std::string& value) {
  Command cmd;
  cmd.set_op(Command::PUT);
  cmd.set_key(key);
  cmd.set_value(value);
  return cmd.SerializeAsString();
}

std::string KvStateMachine::EncodeDelete(const std::string& key) {
  Command cmd;
  cmd.set_op(Command::DELETE);
  cmd.set_key(key);
  return cmd.SerializeAsString();
}

}  // namespace raft
