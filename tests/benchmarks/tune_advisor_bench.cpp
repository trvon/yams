// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Benchmark: TuneAdvisor production compatibility-environment snapshot,
// bounded env parsers, hot-path knob reads, and multi-thread contention.

#include <yams/config/config_helpers.h>
#include <yams/daemon/components/TuneAdvisor.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using yams::daemon::TuneAdvisor;

std::uint64_t fnvMix(std::uint64_t h, std::uint64_t v) noexcept {
    h ^= v;
    h *= 1099511628211ULL;
    return h;
}

std::uint64_t sampleHotKnobs() {
    std::uint64_t acc = 0;
    acc += static_cast<std::uint64_t>(TuneAdvisor::tuningProfile());
    acc += static_cast<std::uint64_t>(TuneAdvisor::cpuHighThresholdPercent() * 10.0);
    acc += TuneAdvisor::ipcTimeoutMs();
    acc += TuneAdvisor::streamChunkTimeoutMs();
    acc += TuneAdvisor::workerPollMs();
    acc += TuneAdvisor::repairMaxBatch();
    acc += TuneAdvisor::repairStartupBatchSize();
    acc += TuneAdvisor::repairTokensIdle();
    acc += TuneAdvisor::repairTokensBusy();
    acc += TuneAdvisor::metricsCacheMs();
    acc += TuneAdvisor::backgroundMaxDeferralMs();
    acc += TuneAdvisor::fts5StartupDelayMs();
    acc += TuneAdvisor::orphanScanIntervalHours();
    return acc;
}

std::uint64_t sampleBudget() {
    const auto b = TuneAdvisor::postIngestBudgetAll(true);
    return static_cast<std::uint64_t>(b.extraction) * 100000ULL +
           static_cast<std::uint64_t>(b.kg) * 10000ULL +
           static_cast<std::uint64_t>(b.symbol) * 1000ULL +
           static_cast<std::uint64_t>(b.entity) * 100ULL +
           static_cast<std::uint64_t>(b.title) * 10ULL + static_cast<std::uint64_t>(b.embed);
}

void clearBenchEnv() {
    (void)yams::config::set_environment("YAMS_TUNING_PROFILE", nullptr);
    (void)yams::config::set_environment("YAMS_CPU_HIGH_PCT", nullptr);
    (void)yams::config::set_environment("YAMS_IPC_TIMEOUT_MS", nullptr);
    (void)yams::config::set_environment("YAMS_REPAIR_MAX_BATCH", nullptr);
    (void)yams::config::set_environment("YAMS_METRICS_CACHE_MS", nullptr);
    TuneAdvisor::refreshCompatibilityEnvironmentSnapshot();
}

void setBenchEnv() {
    (void)yams::config::set_environment("YAMS_TUNING_PROFILE", "aggressive");
    (void)yams::config::set_environment("YAMS_CPU_HIGH_PCT", "72.5");
    (void)yams::config::set_environment("YAMS_IPC_TIMEOUT_MS", "4500");
    (void)yams::config::set_environment("YAMS_REPAIR_MAX_BATCH", "48");
    (void)yams::config::set_environment("YAMS_METRICS_CACHE_MS", "500");
    TuneAdvisor::refreshCompatibilityEnvironmentSnapshot();
}

} // namespace

int main(int argc, char** argv) {
    int scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = std::max(1, std::stoi(argv[++i]));
        }
    }

    const int kEmptyIters = 40000 * scale;
    const int kPopulatedIters = 25000 * scale;
    const int kBudgetIters = 12000 * scale;
    const int kConcurrentPerThread = 15000 * scale;
    constexpr int kThreads = 8;

    std::uint64_t oracle = 14695981039346656037ULL;
    std::uint64_t sink = 0;

    // 1. Empty compatibility environment (99.9% production case)
    clearBenchEnv();
    oracle = fnvMix(oracle, sampleHotKnobs());
    oracle = fnvMix(oracle, sampleBudget());

    auto t0 = Clock::now();
    for (int i = 0; i < kEmptyIters; ++i) {
        sink += sampleHotKnobs();
    }
    auto t1 = Clock::now();
    const double emptyUs = std::chrono::duration<double, std::micro>(t1 - t0).count() / kEmptyIters;

    // 2. PostIngestBudgetAll (empty env)
    t0 = Clock::now();
    for (int i = 0; i < kBudgetIters; ++i) {
        sink += sampleBudget();
    }
    t1 = Clock::now();
    const double budgetUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kBudgetIters;

    // 3. Concurrent 8-thread hot knob reads (empty env)
    std::atomic<std::uint64_t> threadSink{0};
    t0 = Clock::now();
    {
        std::vector<std::thread> threads;
        threads.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&]() {
                std::uint64_t local = 0;
                for (int i = 0; i < kConcurrentPerThread; ++i) {
                    local += sampleHotKnobs();
                }
                threadSink.fetch_add(local, std::memory_order_relaxed);
            });
        }
        for (auto& th : threads) {
            th.join();
        }
    }
    t1 = Clock::now();
    sink += threadSink.load(std::memory_order_relaxed);
    const double concurrentEmptyUs = std::chrono::duration<double, std::micro>(t1 - t0).count() /
                                     (static_cast<double>(kThreads) * kConcurrentPerThread);

    // 4. Populated compatibility environment (5 YAMS_* env vars set)
    setBenchEnv();
    oracle = fnvMix(oracle, sampleHotKnobs());
    oracle = fnvMix(oracle, sampleBudget());

    t0 = Clock::now();
    for (int i = 0; i < kPopulatedIters; ++i) {
        sink += sampleHotKnobs();
    }
    t1 = Clock::now();
    const double populatedUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kPopulatedIters;

    // 5. Concurrent 8-thread hot knob reads (populated env)
    threadSink.store(0, std::memory_order_relaxed);
    t0 = Clock::now();
    {
        std::vector<std::thread> threads;
        threads.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&]() {
                std::uint64_t local = 0;
                for (int i = 0; i < kConcurrentPerThread; ++i) {
                    local += sampleHotKnobs();
                }
                threadSink.fetch_add(local, std::memory_order_relaxed);
            });
        }
        for (auto& th : threads) {
            th.join();
        }
    }
    t1 = Clock::now();
    sink += threadSink.load(std::memory_order_relaxed);
    const double concurrentPopUs = std::chrono::duration<double, std::micro>(t1 - t0).count() /
                                   (static_cast<double>(kThreads) * kConcurrentPerThread);

    clearBenchEnv();

    std::cout << std::fixed << std::setprecision(4);
    std::cout << "oracle=" << std::hex << oracle << std::dec << "\n";
    std::cout << "hot_knobs_empty_env_us_per_op=" << emptyUs << "\n";
    std::cout << "post_ingest_budget_us_per_op=" << budgetUs << "\n";
    std::cout << "concurrent_8t_empty_env_us_per_op=" << concurrentEmptyUs << "\n";
    std::cout << "hot_knobs_populated_env_us_per_op=" << populatedUs << "\n";
    std::cout << "concurrent_8t_populated_env_us_per_op=" << concurrentPopUs << "\n";
    std::cout << "sink=" << sink << "\n";
    return 0;
}
