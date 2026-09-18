#pragma once

#include <string>

#include "kv_store.h"
#include "raft/state_machine.h"

namespace raft {

// Replicated KV state machine: applies PUT/DELETE commands from the Raft
// log to a KVStore. Reads go straight to store() -- the Raft node decides
// *when* a read is safe (see RaftNode::WaitForReadable), not this class.
//
// Apply() result encoding: "" for PUT, "1"/"0" for DELETE (key existed).
class KvStateMachine : public StateMachine {
 public:
  std::string Apply(const std::string& command) override;
  std::string TakeSnapshot() override;
  void Restore(const std::string& snapshot) override;

  kv::KVStore& store() { return store_; }

  static std::string EncodePut(const std::string& key, const std::string& value);
  static std::string EncodeDelete(const std::string& key);

 private:
  kv::KVStore store_;
};

}  // namespace raft
