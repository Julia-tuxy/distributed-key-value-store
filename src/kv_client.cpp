#include <iostream>
#include <sstream>
#include <string>

#include "kv_client_lib.h"

// Interactive command-line client. Give it one endpoint (a kv_server or the
// old kv_coordinator) or every node of a Raft cluster, comma-separated; for
// a Raft cluster it finds the leader itself and follows it across
// failovers.
//
// Commands:
//   PUT <key> <value>
//   GET <key>
//   DELETE <key>
//   LEADER
//   QUIT
int main(int argc, char** argv) {
  std::string targets = argc > 1 ? argv[1] : "localhost:7001,localhost:7002,localhost:7003";
  kv::KvClient client(kv::KvClient::ParseEndpoints(targets));

  std::cout << "kv_client -> " << targets
            << "\ncommands: PUT <key> <value> | GET <key> | DELETE <key> | LEADER | QUIT\n";

  auto report = [](const grpc::Status& s) {
    std::cout << "error: " << s.error_message() << " (code " << s.error_code() << ")\n";
  };

  std::string line;
  while (true) {
    std::cout << "> " << std::flush;
    if (!std::getline(std::cin, line)) break;

    std::istringstream iss(line);
    std::string cmd;
    iss >> cmd;
    for (auto& c : cmd) c = static_cast<char>(std::toupper(c));

    if (cmd.empty()) {
      continue;
    } else if (cmd == "PUT") {
      std::string key, value;
      iss >> key;
      std::getline(iss, value);
      if (!value.empty() && value[0] == ' ') value.erase(0, 1);
      if (key.empty() || value.empty()) {
        std::cout << "usage: PUT <key> <value>\n";
        continue;
      }
      auto s = client.Put(key, value);
      if (s.ok()) std::cout << "OK\n"; else report(s);
    } else if (cmd == "GET") {
      std::string key, value;
      iss >> key;
      bool found = false;
      auto s = client.Get(key, &value, &found);
      if (s.ok()) std::cout << (found ? value : "(not found)") << "\n"; else report(s);
    } else if (cmd == "DELETE") {
      std::string key;
      iss >> key;
      bool existed = false;
      auto s = client.Delete(key, &existed);
      if (s.ok()) std::cout << (existed ? "OK\n" : "(not found)\n"); else report(s);
    } else if (cmd == "LEADER") {
      auto l = client.leader();
      std::cout << (l.empty() ? "(unknown)" : l) << "\n";
    } else if (cmd == "QUIT" || cmd == "EXIT") {
      break;
    } else {
      std::cout << "unknown command: " << cmd << "\n";
    }
  }
  return 0;
}
