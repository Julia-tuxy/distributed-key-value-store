// Benchmark suite: runs a mixed read/write workload at increasing client
// concurrency and reports throughput plus latency percentiles at each
// level. Sweeping concurrency shows *how* the system degrades -- throughput
// flattening while p99 climbs is the signature of a bottleneck -- which a
// single ops/sec number hides.
//
// Works against a Raft cluster (give every node; the leader-aware client
// finds the leader) or a single kv_server / kv_coordinator.
//
// Usage: kv_benchmark [flags]
//   --endpoints=h:p,h:p,...  default localhost:7001,localhost:7002,localhost:7003
//   --threads=1,2,4,...      client concurrency levels to sweep
//   --ops=N                  operations per thread per level (default 2000)
//   --duration-s=S           run each level for S seconds instead of --ops
//   --write-ratio=F          fraction of PUTs (default 0.2; the rest are GETs)
//   --keys=N                 key space size (default 1000)
//   --value-size=N           bytes per value (default 64)
//   --csv                    also print one CSV row per level

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "kv_client_lib.h"

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
  std::string endpoints = "localhost:7001,localhost:7002,localhost:7003";
  std::vector<int> threads = {1, 2, 4, 8, 16, 32};
  int ops = 2000;
  double duration_s = 0;
  double write_ratio = 0.2;
  int keys = 1000;
  int value_size = 64;
  bool csv = false;
};

struct LevelResult {
  int threads = 0;
  long ops = 0;
  double seconds = 0;
  double throughput = 0;
  double p50 = 0, p95 = 0, p99 = 0, p999 = 0, max = 0;  // microseconds
  double write_p99 = 0;
  long errors = 0;
  long retries = 0;
};

std::vector<int> ParseInts(const std::string& csv) {
  std::vector<int> out;
  std::stringstream ss(csv);
  std::string tok;
  while (std::getline(ss, tok, ',')) {
    if (!tok.empty()) out.push_back(std::stoi(tok));
  }
  return out;
}

Options ParseOptions(int argc, char** argv) {
  Options o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto eq = a.find('=');
    std::string k = a.substr(0, eq), v = eq == std::string::npos ? "" : a.substr(eq + 1);
    if (k == "--endpoints") o.endpoints = v;
    else if (k == "--threads") o.threads = ParseInts(v);
    else if (k == "--ops") o.ops = std::stoi(v);
    else if (k == "--duration-s") o.duration_s = std::stod(v);
    else if (k == "--write-ratio") o.write_ratio = std::stod(v);
    else if (k == "--keys") o.keys = std::stoi(v);
    else if (k == "--value-size") o.value_size = std::stoi(v);
    else if (k == "--csv") o.csv = true;
    else {
      std::cerr << "unknown flag " << a << " (see the header of kv_benchmark.cpp)\n";
      std::exit(2);
    }
  }
  return o;
}

double Percentile(const std::vector<double>& sorted, double p) {
  if (sorted.empty()) return 0;
  return sorted[static_cast<size_t>(p * static_cast<double>(sorted.size() - 1))];
}

LevelResult RunLevel(const Options& o, int thread_count) {
  std::vector<std::vector<double>> all_lat(thread_count), write_lat(thread_count);
  std::atomic<long> errors{0}, retries{0}, ops_done{0};
  std::atomic<bool> stop{false};
  const std::string value(static_cast<size_t>(o.value_size), 'x');
  auto endpoints = kv::KvClient::ParseEndpoints(o.endpoints);

  auto worker = [&](int tid) {
    kv::KvClient client(endpoints);
    std::mt19937 rng(static_cast<unsigned>(tid * 7919 + 1));
    std::uniform_int_distribution<int> key_dist(0, o.keys - 1);
    std::uniform_real_distribution<double> op_dist(0, 1);
    for (int i = 0; o.duration_s > 0 ? !stop.load() : i < o.ops; ++i) {
      std::string key = "bench-" + std::to_string(key_dist(rng));
      bool write = op_dist(rng) < o.write_ratio;
      auto t0 = Clock::now();
      grpc::Status s;
      if (write) {
        s = client.Put(key, value);
      } else {
        std::string v;
        bool found;
        s = client.Get(key, &v, &found);
      }
      double us = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
      ops_done.fetch_add(1, std::memory_order_relaxed);
      if (!s.ok()) {
        errors.fetch_add(1, std::memory_order_relaxed);
        continue;
      }
      all_lat[tid].push_back(us);
      if (write) write_lat[tid].push_back(us);
    }
    retries.fetch_add(client.retries());
  };

  std::vector<std::thread> threads;
  auto start = Clock::now();
  for (int t = 0; t < thread_count; ++t) threads.emplace_back(worker, t);
  if (o.duration_s > 0) {
    std::this_thread::sleep_for(std::chrono::duration<double>(o.duration_s));
    stop = true;
  }
  for (auto& t : threads) t.join();
  double seconds = std::chrono::duration<double>(Clock::now() - start).count();

  std::vector<double> lat, wlat;
  for (auto& v : all_lat) lat.insert(lat.end(), v.begin(), v.end());
  for (auto& v : write_lat) wlat.insert(wlat.end(), v.begin(), v.end());
  std::sort(lat.begin(), lat.end());
  std::sort(wlat.begin(), wlat.end());

  LevelResult r;
  r.threads = thread_count;
  r.ops = ops_done.load();
  r.seconds = seconds;
  r.throughput = static_cast<double>(lat.size()) / seconds;  // successful ops only
  r.p50 = Percentile(lat, 0.50);
  r.p95 = Percentile(lat, 0.95);
  r.p99 = Percentile(lat, 0.99);
  r.p999 = Percentile(lat, 0.999);
  r.max = lat.empty() ? 0 : lat.back();
  r.write_p99 = Percentile(wlat, 0.99);
  r.errors = errors.load();
  r.retries = retries.load();
  return r;
}

}  // namespace

int main(int argc, char** argv) {
  Options o = ParseOptions(argc, argv);
  auto endpoints = kv::KvClient::ParseEndpoints(o.endpoints);

  {
    kv::KvClient seed(endpoints);
    std::cout << "Seeding " << o.keys << " keys via " << o.endpoints << "...\n";
    const std::string value(static_cast<size_t>(o.value_size), 's');
    for (int i = 0; i < o.keys; ++i) {
      auto s = seed.Put("bench-" + std::to_string(i), value);
      if (!s.ok()) {
        std::cerr << "seeding failed: " << s.error_message() << "\n";
        return 1;
      }
    }
    std::cout << "leader: " << seed.leader() << "\n";
  }

  std::cout << "\nWorkload: " << static_cast<int>(o.write_ratio * 100) << "% PUT / "
            << static_cast<int>((1 - o.write_ratio) * 100) << "% GET, " << o.keys << " keys, "
            << o.value_size << "B values, "
            << (o.duration_s > 0 ? std::to_string(o.duration_s) + " s/level"
                                 : std::to_string(o.ops) + " ops/thread")
            << "\n\n";
  std::cout << std::left << std::setw(9) << "threads" << std::right << std::setw(10) << "ops/sec"
            << std::setw(10) << "p50(ms)" << std::setw(10) << "p95(ms)" << std::setw(10)
            << "p99(ms)" << std::setw(11) << "p99.9(ms)" << std::setw(10) << "max(ms)"
            << std::setw(12) << "putp99(ms)" << std::setw(8) << "errors" << std::setw(9)
            << "retries" << "\n";

  std::vector<LevelResult> results;
  for (int tc : o.threads) {
    LevelResult r = RunLevel(o, tc);
    results.push_back(r);
    std::cout << std::left << std::setw(9) << r.threads << std::right << std::fixed
              << std::setprecision(0) << std::setw(10) << r.throughput << std::setprecision(2)
              << std::setw(10) << r.p50 / 1000 << std::setw(10) << r.p95 / 1000 << std::setw(10)
              << r.p99 / 1000 << std::setw(11) << r.p999 / 1000 << std::setw(10) << r.max / 1000
              << std::setw(12) << r.write_p99 / 1000 << std::setw(8) << r.errors << std::setw(9)
              << r.retries << std::endl;
  }

  if (o.csv) {
    std::cout << "\nthreads,ops_per_sec,p50_ms,p95_ms,p99_ms,p999_ms,max_ms,put_p99_ms,errors\n";
    for (const auto& r : results) {
      std::cout << r.threads << "," << std::setprecision(1) << r.throughput << ","
                << std::setprecision(3) << r.p50 / 1000 << "," << r.p95 / 1000 << ","
                << r.p99 / 1000 << "," << r.p999 / 1000 << "," << r.max / 1000 << ","
                << r.write_p99 / 1000 << "," << r.errors << "\n";
    }
  }
  return 0;
}
