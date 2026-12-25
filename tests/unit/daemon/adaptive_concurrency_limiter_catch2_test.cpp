// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/AdaptiveConcurrencyLimiter.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

using yams::daemon::AdaptiveConcurrencyLimiter;
using yams::daemon::RequestDispatcher;
using yams::daemon::ResourceGovernor;
using yams::daemon::ResourcePressureLevel;
using yams::daemon::TuneAdvisor;

namespace {
class HardwareConcurrencyGuard {
public:
    explicit HardwareConcurrencyGuard(unsigned hardwareConcurrency)
        : previous_(TuneAdvisor::hardwareConcurrency()) {
        TuneAdvisor::setHardwareConcurrencyForTests(hardwareConcurrency);
    }

    ~HardwareConcurrencyGuard() { TuneAdvisor::setHardwareConcurrencyForTests(previous_); }

private:
    unsigned previous_;
};
} // namespace

TEST_CASE("RequestDispatcher accepts lane baselines above its adaptive growth ceiling",
          "[daemon][concurrency][adaptive]") {
    HardwareConcurrencyGuard hardwareGuard(48);
    REQUIRE(TuneAdvisor::searchConcurrencyLimit() > 16);
    CHECK_NOTHROW(RequestDispatcher(nullptr, nullptr, nullptr));
}

TEST_CASE("AdaptiveConcurrencyLimiter scales up when saturated with flat latency",
          "[daemon][concurrency][adaptive]") {
    AdaptiveConcurrencyLimiter limiter(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = 8,
        .minLimit = 2,
        .maxLimit = 24,
        .windowSamples = 8,
    });

    REQUIRE(limiter.effectiveLimit(24) == 8);

    // Feed 10 saturated windows with flat 2 ms RTT.
    for (int w = 0; w < 10; ++w) {
        const auto cur = limiter.effectiveLimit(24);
        for (int s = 0; s < 8; ++s) {
            limiter.recordSample(/*rttUs=*/2000, /*observedInFlight=*/cur, /*hardCap=*/24, false);
        }
    }

    const auto snap = limiter.snapshot();
    CHECK(snap.effectiveLimit > 8);
    CHECK(snap.effectiveLimit <= 24);
    CHECK(snap.scaleUps > 0);
    CHECK(snap.scaleDowns == 0);
}

TEST_CASE("AdaptiveConcurrencyLimiter does not inflate limit when app-limited",
          "[daemon][concurrency][adaptive]") {
    AdaptiveConcurrencyLimiter limiter(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = 8,
        .minLimit = 2,
        .maxLimit = 24,
        .windowSamples = 8,
    });

    // Only 1 request in flight at a time (< 0.7 * 8): should stay at initial limit.
    for (int i = 0; i < 80; ++i) {
        limiter.recordSample(/*rttUs=*/1000, /*observedInFlight=*/1, /*hardCap=*/24, false);
    }

    CHECK(limiter.effectiveLimit(24) == 8);
    CHECK(limiter.snapshot().scaleUps == 0);
}

TEST_CASE("AdaptiveConcurrencyLimiter backs off on latency spikes and contention",
          "[daemon][concurrency][adaptive]") {
    AdaptiveConcurrencyLimiter limiter(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = 16,
        .minLimit = 2,
        .maxLimit = 24,
        .windowSamples = 8,
    });

    // Establish a 2 ms baseline RTT.
    for (int i = 0; i < 16; ++i) {
        limiter.recordSample(/*rttUs=*/2000, /*observedInFlight=*/12, /*hardCap=*/24, false);
    }
    const auto beforeSpike = limiter.effectiveLimit(24);
    REQUIRE(beforeSpike >= 16);

    // Simulate backend saturation: RTT jumps 10x to 20 ms.
    for (int w = 0; w < 10; ++w) {
        for (int s = 0; s < 8; ++s) {
            limiter.recordSample(/*rttUs=*/20000, /*observedInFlight=*/beforeSpike, /*hardCap=*/24,
                                 false);
        }
    }
    const auto afterSpike = limiter.effectiveLimit(24);
    CHECK(afterSpike < beforeSpike);
    CHECK(afterSpike >= 2);
    CHECK(limiter.snapshot().scaleDowns > 0);

    // Explicit contention signal (admission timeout) drives limit further down toward minLimit.
    for (int i = 0; i < 12; ++i) {
        limiter.recordSample(/*rttUs=*/25000, /*observedInFlight=*/afterSpike, /*hardCap=*/24,
                             /*contention=*/true);
    }
    CHECK(limiter.effectiveLimit(24) <= afterSpike);
    CHECK(limiter.effectiveLimit(24) >= 2);
}

TEST_CASE("AdaptiveConcurrencyLimiter immediately honors tighter governor hard caps",
          "[daemon][concurrency][adaptive]") {
    AdaptiveConcurrencyLimiter limiter(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = 16,
        .minLimit = 2,
        .maxLimit = 24,
        .windowSamples = 8,
    });

    CHECK(limiter.effectiveLimit(24) == 16);
    CHECK(limiter.effectiveLimit(6) == 6); // Warning cap
    CHECK(limiter.effectiveLimit(2) == 2); // Critical cap
    CHECK(limiter.effectiveLimit(1) == 1); // Emergency cap (below minLimit!)
}

TEST_CASE("AdaptiveConcurrencyLimiter is thread-safe under concurrent readers and recorders",
          "[daemon][concurrency][adaptive]") {
    AdaptiveConcurrencyLimiter limiter(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = 8,
        .minLimit = 2,
        .maxLimit = 24,
        .windowSamples = 8,
    });

    constexpr int kThreads = 12;
    constexpr int kIters = 250;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    std::atomic<int> done{0};
    std::atomic<int> outOfRange{0};

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kIters; ++i) {
                const uint32_t lim = limiter.effectiveLimit(24);
                if (lim < 2 || lim > 24) {
                    outOfRange.fetch_add(1, std::memory_order_relaxed);
                }
                const uint64_t rttUs = ((t + i) % 11 == 0) ? 18000 : 2000;
                limiter.recordSample(rttUs, lim, 24, (i % 53) == 0);
            }
            done.fetch_add(1, std::memory_order_release);
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    REQUIRE(outOfRange.load(std::memory_order_acquire) == 0);
    REQUIRE(done.load(std::memory_order_acquire) == kThreads);
    const auto snap = limiter.snapshot();
    CHECK(snap.samples == static_cast<std::uint64_t>(kThreads * kIters));
    CHECK(snap.effectiveLimit >= 2);
    CHECK(snap.effectiveLimit <= 24);
}

TEST_CASE("ResourceGovernor governs list concurrency alongside search and grep",
          "[daemon][governor][concurrency]") {
    auto& gov = ResourceGovernor::instance();
    const auto normalCap = gov.maxListConcurrency();
    CHECK(normalCap >= 1);
    CHECK(normalCap == TuneAdvisor::listInflightLimit());

    const auto prevListOverride = TuneAdvisor::listInflightLimit();
    TuneAdvisor::setListInflightLimit(12);
    CHECK(TuneAdvisor::hasExplicitListInflightOverride());
    // Restore default auto state
    TuneAdvisor::resetConfiguredOverrides();
    CHECK_FALSE(TuneAdvisor::hasExplicitListInflightOverride());
    CHECK(TuneAdvisor::listInflightLimit() == prevListOverride);
}
