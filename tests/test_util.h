#pragma once

// Tiny self-contained test harness -- avoids pulling GoogleTest into the
// build for a handful of test binaries. Each TEST registers itself; main()
// runs them all and exits non-zero if any CHECK failed, which is all CTest
// needs.

#include <unistd.h>

#include <cstdlib>
#include <functional>
#include <iostream>
#include <string>
#include <vector>

namespace testing {

struct TestCase {
  const char* name;
  std::function<void()> fn;
};

inline std::vector<TestCase>& Registry() {
  static std::vector<TestCase> tests;
  return tests;
}

inline int& Failures() {
  static int failures = 0;
  return failures;
}

struct Registrar {
  Registrar(const char* name, std::function<void()> fn) { Registry().push_back({name, std::move(fn)}); }
};

// Fresh scratch directory under /tmp, unique per call.
inline std::string TempDir(const std::string& tag) {
  std::string tmpl = "/tmp/raft-test-" + tag + "-XXXXXX";
  std::vector<char> buf(tmpl.begin(), tmpl.end());
  buf.push_back('\0');
  if (::mkdtemp(buf.data()) == nullptr) {
    std::perror("mkdtemp");
    std::abort();
  }
  return std::string(buf.data());
}

inline int RunAll(int argc, char** argv) {
  std::string filter = argc > 1 ? argv[1] : "";
  int ran = 0;
  for (const auto& t : Registry()) {
    if (!filter.empty() && std::string(t.name).find(filter) == std::string::npos) continue;
    int before = Failures();
    std::cout << "[ RUN  ] " << t.name << std::endl;
    t.fn();
    std::cout << (Failures() == before ? "[  OK  ] " : "[ FAIL ] ") << t.name << std::endl;
    ++ran;
  }
  std::cout << ran << " test(s), " << Failures() << " failure(s)" << std::endl;
  return Failures() == 0 ? 0 : 1;
}

}  // namespace testing

#define TEST(name)                                                   \
  static void name();                                                \
  static ::testing::Registrar registrar_##name(#name, name);         \
  static void name()

#define CHECK(cond)                                                                     \
  do {                                                                                  \
    if (!(cond)) {                                                                      \
      std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK failed: " #cond << std::endl; \
      ++::testing::Failures();                                                          \
    }                                                                                   \
  } while (0)

#define CHECK_EQ(a, b)                                                                   \
  do {                                                                                   \
    auto va = (a);                                                                       \
    auto vb = (b);                                                                       \
    if (!(va == vb)) {                                                                   \
      std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK_EQ failed: " #a " == " #b     \
                << " (" << va << " vs " << vb << ")" << std::endl;                       \
      ++::testing::Failures();                                                           \
    }                                                                                    \
  } while (0)

#define TEST_MAIN() \
  int main(int argc, char** argv) { return ::testing::RunAll(argc, argv); }
