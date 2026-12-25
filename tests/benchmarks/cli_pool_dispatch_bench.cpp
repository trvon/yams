// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
// Clean-room Slice 6 benchmark: DaemonClientPool concurrent acquire/release,
// global shared-lease dispatch, pool create/teardown latency, and CLI heuristics.

#include <yams/cli/daemon_helpers.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

double usSince(Clock::time_point start) {
    return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

struct Metrics {
    double acquireReleaseUs{0.0};
    double sharedAcquireUs{0.0};
    double lifecycleUs{0.0};
    double heuristicsUs{0.0};
    std::uint64_t totalAcquires{0};
    std::uint64_t totalShared{0};
    std::uint64_t totalCycles{0};
    std::uint64_t heuristicHits{0};
};

Metrics runBench(std::size_t scale) {
    Metrics m{};

    yams::daemon::ClientConfig clientCfg;
    clientCfg.transportMode = yams::daemon::ClientTransportMode::InProcess;
    clientCfg.autoStart = false;
    clientCfg.requestTimeout = std::chrono::milliseconds(5000);

    // 1. Concurrent DaemonClientPool acquire/release (8 threads contending on 4 slots)
    {
        yams::cli::DaemonClientPool::Config poolCfg;
        poolCfg.min_clients = 2;
        poolCfg.max_clients = 4;
        poolCfg.acquire_timeout = std::chrono::milliseconds(5000);
        poolCfg.idle_timeout = std::chrono::seconds(60);
        poolCfg.client_config = clientCfg;

        yams::cli::DaemonClientPool pool(poolCfg);
        constexpr std::size_t kThreads = 8;
        const std::size_t itersPerThread = 2500 * scale;
        std::atomic<std::uint64_t> ok{0};

        const auto t0 = Clock::now();
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (std::size_t t = 0; t < kThreads; ++t) {
            workers.emplace_back([&]() {
                std::uint64_t local = 0;
                for (std::size_t i = 0; i < itersPerThread; ++i) {
                    auto lease = pool.acquire();
                    if (lease && lease.value().valid()) {
                        auto moved = std::move(lease.value());
                        if (moved.client_id() > 0) {
                            ++local;
                        }
                    }
                }
                ok.fetch_add(local, std::memory_order_relaxed);
            });
        }
        for (auto& w : workers) {
            w.join();
        }
        const double elapsed = usSince(t0);
        const auto stats = pool.stats();
        m.totalAcquires = ok.load();
        if (stats.total_acquires != m.totalAcquires || stats.total_releases != m.totalAcquires ||
            stats.busy_clients != 0) {
            std::cerr << "Pool stats mismatch: acq=" << stats.total_acquires
                      << " rel=" << stats.total_releases << " busy=" << stats.busy_clients << "\n";
            std::exit(1);
        }
        m.acquireReleaseUs = elapsed / static_cast<double>(kThreads * itersPerThread);
    }

    // 2. Global acquire_cli_daemon_client_shared (4 threads)
    {
        yams::cli::shutdown_cli_daemon_client_pool();
        constexpr std::size_t kThreads = 4;
        const std::size_t itersPerThread = 1500 * scale;
        std::atomic<std::uint64_t> ok{0};

        const auto t0 = Clock::now();
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (std::size_t t = 0; t < kThreads; ++t) {
            workers.emplace_back([&]() {
                std::uint64_t local = 0;
                for (std::size_t i = 0; i < itersPerThread; ++i) {
                    auto lease = yams::cli::acquire_cli_daemon_client_shared(clientCfg, 2, 6);
                    if (lease && lease.value() && lease.value()->valid()) {
                        ++local;
                    }
                }
                ok.fetch_add(local, std::memory_order_relaxed);
            });
        }
        for (auto& w : workers) {
            w.join();
        }
        m.sharedAcquireUs = usSince(t0) / static_cast<double>(kThreads * itersPerThread);
        m.totalShared = ok.load();
        yams::cli::shutdown_cli_daemon_client_pool();
    }

    // 3. Pool create -> acquire/release -> prompt shutdown lifecycle
    {
        yams::cli::DaemonClientPool::Config poolCfg;
        poolCfg.min_clients = 1;
        poolCfg.max_clients = 4;
        poolCfg.idle_timeout = std::chrono::seconds(60);
        poolCfg.client_config = clientCfg;

        const std::size_t cycles = 40 * scale;
        const auto t0 = Clock::now();
        for (std::size_t c = 0; c < cycles; ++c) {
            yams::cli::DaemonClientPool pool(poolCfg);
            auto l1 = pool.acquire();
            auto l2 = pool.acquire();
            if (l1 && l2) {
                ++m.totalCycles;
            }
        }
        m.lifecycleUs = usSince(t0) / static_cast<double>(cycles);
    }

    // 4. Streaming heuristics + transport classification + ClientConfig equality
    {
        const std::size_t iters = 20000 * scale;
        yams::daemon::SearchRequest sreq;
        sreq.limit = 100;
        yams::daemon::ListRequest lreq;
        lreq.limit = 50;
        lreq.showSnippets = true;
        yams::daemon::GrepRequest greq;
        greq.recursive = true;

        yams::Error e1{yams::ErrorCode::Timeout, "deadline exceeded"};
        yams::Error e2{yams::ErrorCode::InvalidState,
                       "Daemon not ready yet for list (status=initializing)"};
        yams::Error e3{yams::ErrorCode::NotFound, "missing"};

        auto cfg2 = clientCfg;
        const auto t0 = Clock::now();
        std::uint64_t hits = 0;
        for (std::size_t i = 0; i < iters; ++i) {
            sreq.limit = (i & 1) ? 100 : 10;
            hits += yams::cli::should_stream(sreq) ? 1 : 0;
            hits += yams::cli::should_stream(lreq) ? 1 : 0;
            hits += yams::cli::should_stream(greq) ? 1 : 0;
            hits += yams::cli::is_transport_failure(e1) ? 1 : 0;
            hits += yams::cli::is_transport_failure(e2) ? 1 : 0;
            hits += yams::cli::is_transport_failure(e3) ? 1 : 0;
            hits += yams::cli::operator==(clientCfg, cfg2) ? 1 : 0;
        }
        m.heuristicsUs = usSince(t0) / static_cast<double>(iters);
        m.heuristicHits = hits;
    }

    return m;
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);
    std::size_t scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = static_cast<std::size_t>(std::stoull(argv[++i]));
        }
    }
    const auto m = runBench(scale);
    const std::string oracle =
        "acq=" + std::to_string(m.totalAcquires) + ";sh=" + std::to_string(m.totalShared) +
        ";cyc=" + std::to_string(m.totalCycles) + ";h=" + std::to_string(m.heuristicHits);
    std::cout << json{{"pool_acquire_release_us_per_op", m.acquireReleaseUs},
                      {"pool_shared_acquire_us_per_op", m.sharedAcquireUs},
                      {"pool_lifecycle_us_per_op", m.lifecycleUs},
                      {"heuristics_us_per_op", m.heuristicsUs},
                      {"oracle", oracle}}
                     .dump()
              << "\n";
    return 0;
}
