// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Microbenchmark & oracle for DaemonMetrics::getSnapshot() and
// RequestDispatcher::handleStatusRequest() (single-threaded + 8-thread concurrent).

#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace yams::daemon;

namespace {

struct BenchResult {
    std::string name;
    double usPerOp{0.0};
    std::uint64_t ops{0};
    std::uint64_t oracleHash{0};
};

inline void mixHash(std::uint64_t& h, std::uint64_t v) noexcept {
    h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
}

std::uint64_t hashSnapshot(const MetricsSnapshot& s) {
    std::uint64_t h = 1469598103934665603ULL;
    mixHash(h, s.running ? 1U : 0U);
    mixHash(h, s.ready ? 1U : 0U);
    mixHash(h, s.version.size());
    mixHash(h, s.readinessStates.size());
    mixHash(h, s.initProgress.size());
    mixHash(h, s.repairRunning ? 1U : 0U);
    mixHash(h, s.statusDetailAvailable ? 1U : 0U);
    return h;
}

std::uint64_t hashStatusResponse(const StatusResponse& r) {
    std::uint64_t h = 1469598103934665603ULL;
    mixHash(h, r.running ? 1U : 0U);
    mixHash(h, r.version.size());
    mixHash(h, r.metadataWalBytes);
    mixHash(h, r.vectorWalBytes);
    mixHash(h, r.readinessStates.size());
    mixHash(h, r.requestCounts.size());
    mixHash(h, r.retryAfterMs);
    return h;
}

template <typename Fn> BenchResult runSingleThread(const std::string& name, int iters, Fn&& fn) {
    // Warmup
    std::uint64_t warm = 0;
    for (int i = 0; i < 64; ++i) {
        warm ^= fn();
    }
    const auto t0 = std::chrono::steady_clock::now();
    std::uint64_t h = 0;
    for (int i = 0; i < iters; ++i) {
        h ^= fn();
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double us =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / static_cast<double>(iters);
    if (warm == 0xdeadbeefULL) {
        std::cerr << warm;
    }
    return {name, us, static_cast<std::uint64_t>(iters), h};
}

template <typename Fn>
BenchResult runMultiThread(const std::string& name, int threads, int itersPerThread, Fn&& fn) {
    std::atomic<bool> startFlag{false};
    std::vector<std::thread> workers;
    std::vector<std::uint64_t> hashes(static_cast<std::size_t>(threads), 0);
    workers.reserve(static_cast<std::size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t]() {
            while (!startFlag.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            std::uint64_t local = 0;
            for (int i = 0; i < itersPerThread; ++i) {
                local ^= fn();
            }
            hashes[static_cast<std::size_t>(t)] = local;
        });
    }
    const auto t0 = std::chrono::steady_clock::now();
    startFlag.store(true, std::memory_order_release);
    for (auto& w : workers) {
        w.join();
    }
    const auto t1 = std::chrono::steady_clock::now();
    const std::uint64_t totalOps =
        static_cast<std::uint64_t>(threads) * static_cast<std::uint64_t>(itersPerThread);
    const double us =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / static_cast<double>(totalOps);
    std::uint64_t combined = 0;
    for (auto v : hashes) {
        combined ^= v;
    }
    return {name, us, totalOps, combined};
}

} // namespace

int main(int argc, char** argv) {
    int scale = 1;
    std::string filter;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--scale" && i + 1 < argc) {
            scale = std::max(1, std::stoi(argv[++i]));
        } else if (arg == "--filter" && i + 1 < argc) {
            filter = argv[++i];
        }
    }

    const fs::path tempDir =
        fs::temp_directory_path() /
        ("yams_metrics_bench_" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(tempDir);
    {
        std::ofstream f1(tempDir / "yams.db-wal", std::ios::binary);
        f1 << std::string(4096, 'w');
        std::ofstream f2(tempDir / "vectors.db-wal", std::ios::binary);
        f2 << std::string(2048, 'v');
    }

    DaemonConfig config;
    config.dataDir = tempDir;
    config.socketPath = tempDir / "yams.sock";
    config.pidFile = tempDir / "yams.pid";

    StateComponent state;
    state.stats.requestsProcessed.store(12345, std::memory_order_relaxed);
    state.stats.repairBatchesAttempted.store(42, std::memory_order_relaxed);
    state.stats.repairEmbeddingsGenerated.store(500, std::memory_order_relaxed);

    DaemonLifecycleFsm lifecycle;
    WorkCoordinator coordinator;
    coordinator.start(2);

    ServiceManager services(config, state, lifecycle);
    DaemonMetrics metrics(&lifecycle, &state, &services, &coordinator, nullptr);

    // Prime both fast and detailed snapshots so the cache is warm.
    auto primeSnap = metrics.getSnapshot(true);
    if (!primeSnap) {
        std::cerr << "Failed to prime DaemonMetrics snapshot\n";
        return 1;
    }

    RequestDispatcher dispatcher(nullptr, &services, &state, &metrics);
    boost::asio::io_context ioc;

    auto dispatchStatus = [&](bool detailed) -> std::uint64_t {
        StatusRequest req;
        req.detailed = detailed;
        auto fut =
            boost::asio::co_spawn(ioc, dispatcher.dispatch(Request{req}), boost::asio::use_future);
        ioc.restart();
        ioc.run();
        auto resp = fut.get();
        if (auto* status = std::get_if<StatusResponse>(&resp)) {
            return hashStatusResponse(*status);
        }
        return 0;
    };

    std::vector<BenchResult> results;
    auto maybeRun = [&](const std::string& name, auto&& runner) {
        if (!filter.empty() && name.find(filter) == std::string::npos) {
            return;
        }
        results.push_back(runner());
    };

    maybeRun("get_snapshot_fast_1t", [&] {
        return runSingleThread("get_snapshot_fast_1t", 20000 * scale, [&] {
            auto s = metrics.getSnapshot(false);
            return s ? hashSnapshot(*s) : 0ULL;
        });
    });

    maybeRun("get_snapshot_detailed_1t", [&] {
        return runSingleThread("get_snapshot_detailed_1t", 20000 * scale, [&] {
            auto s = metrics.getSnapshot(true);
            return s ? hashSnapshot(*s) : 0ULL;
        });
    });

    maybeRun("get_snapshot_fast_8t", [&] {
        return runMultiThread("get_snapshot_fast_8t", 8, 10000 * scale, [&] {
            auto s = metrics.getSnapshot(false);
            return s ? hashSnapshot(*s) : 0ULL;
        });
    });

    maybeRun("get_snapshot_detailed_8t", [&] {
        return runMultiThread("get_snapshot_detailed_8t", 8, 10000 * scale, [&] {
            auto s = metrics.getSnapshot(true);
            return s ? hashSnapshot(*s) : 0ULL;
        });
    });

    maybeRun("status_request_fast_1t", [&] {
        return runSingleThread("status_request_fast_1t", 4000 * scale,
                               [&] { return dispatchStatus(false); });
    });

    maybeRun("status_request_detailed_1t", [&] {
        return runSingleThread("status_request_detailed_1t", 4000 * scale,
                               [&] { return dispatchStatus(true); });
    });

    for (const auto& r : results) {
        std::cout << std::left << std::setw(28) << r.name << " " << std::fixed
                  << std::setprecision(4) << std::setw(10) << r.usPerOp << " us/op  ops=" << r.ops
                  << "  oracle=0x" << std::hex << r.oracleHash << std::dec << "\n";
    }

    metrics.stopPolling();
    coordinator.stop();
    std::error_code ec;
    fs::remove_all(tempDir, ec);
    return 0;
}
