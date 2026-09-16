#pragma once

#include <string>

namespace raft {

// The deterministic application that Raft replicates. RaftNode calls these
// from a single apply thread, in log order, so implementations only need to
// be safe against their *own* concurrent readers (e.g. GET handlers).
class StateMachine {
 public:
  virtual ~StateMachine() = default;

  // Applies one committed command and returns an opaque result that is
  // handed back to the client that proposed it.
  virtual std::string Apply(const std::string& command) = 0;

  // Serializes the full current state.
  virtual std::string TakeSnapshot() = 0;

  // Replaces the full current state with a snapshot.
  virtual void Restore(const std::string& snapshot) = 0;
};

}  // namespace raft
