// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/admission_wait_queue.hpp>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using yams::daemon::AdmissionWaitQueue;

namespace {

bool tryIncrementBounded(std::atomic<uint64_t>& active, uint64_t limit) {
    auto cur = active.load(std::memory_order_acquire);
    while (cur < limit) {
        if (active.compare_exchange_weak(cur, cur + 1, std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

} // namespace

TEST_CASE("AdmissionWaitQueue wakes parked waiter immediately on slot release",
          "[daemon][admission][concurrency]") {
    boost::asio::io_context ioc;
    auto queue = std::make_shared<AdmissionWaitQueue>();
    std::atomic<uint64_t> active{1}; // Single slot initially occupied

    std::atomic<bool> acquired{false};
    std::chrono::steady_clock::time_point releaseTime{};
    std::chrono::steady_clock::time_point wakeTime{};

    boost::asio::co_spawn(
        ioc,
        [&]() -> boost::asio::awaitable<void> {
            const bool ok =
                co_await queue->acquire([&]() { return tryIncrementBounded(active, 1); }, 2000ms);
            wakeTime = std::chrono::steady_clock::now();
            acquired.store(ok, std::memory_order_release);
            if (ok) {
                active.fetch_sub(1, std::memory_order_acq_rel);
                queue->notifyOne();
            }
            co_return;
        },
        boost::asio::detached);

    // Wait until waiter is parked, then release the slot from another thread.
    std::thread releaser([&]() {
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (queue->queuedWaiterCount() == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(100us);
        }
        releaseTime = std::chrono::steady_clock::now();
        active.fetch_sub(1, std::memory_order_acq_rel);
        queue->notifyOne();
    });

    ioc.run();
    releaser.join();

    REQUIRE(acquired.load(std::memory_order_acquire));
    REQUIRE(active.load(std::memory_order_acquire) == 0);
    REQUIRE(queue->queuedWaiterCount() == 0);
    REQUIRE(queue->activeWaitingCount() == 0);

    // Wakeup must happen far faster than the legacy 5ms polling interval (use a generous
    // 50ms ceiling for TSAN/CI jitter while verifying no timeout/stall occurred).
    const auto wakeupUs =
        std::chrono::duration_cast<std::chrono::microseconds>(wakeTime - releaseTime).count();
    REQUIRE(wakeupUs >= 0);
    REQUIRE(wakeupUs < 50000);
}

TEST_CASE("AdmissionWaitQueue enforces FIFO fairness without starvation under contention",
          "[daemon][admission][concurrency]") {
    boost::asio::io_context ioc;
    auto workGuard = boost::asio::make_work_guard(ioc);

    constexpr std::size_t kIoThreads = 4;
    std::vector<std::thread> threads;
    threads.reserve(kIoThreads);
    for (std::size_t i = 0; i < kIoThreads; ++i) {
        threads.emplace_back([&]() { ioc.run(); });
    }

    auto queue = std::make_shared<AdmissionWaitQueue>();
    constexpr uint64_t kSlots = 2;
    constexpr int kAgents = 16;
    constexpr int kRoundsPerAgent = 20;

    std::atomic<uint64_t> active{0};
    std::atomic<uint64_t> peakActive{0};
    std::atomic<int> completedAgents{0};
    std::vector<std::atomic<int>> perAgentSuccess(kAgents);
    for (auto& c : perAgentSuccess) {
        c.store(0, std::memory_order_relaxed);
    }

    for (int id = 0; id < kAgents; ++id) {
        boost::asio::co_spawn(
            ioc,
            [&, id]() -> boost::asio::awaitable<void> {
                auto exec = co_await boost::asio::this_coro::executor;
                boost::asio::steady_timer holdTimer(exec);
                for (int r = 0; r < kRoundsPerAgent; ++r) {
                    const bool ok = co_await queue->acquire(
                        [&]() { return tryIncrementBounded(active, kSlots); }, 5000ms);
                    if (ok) {
                        const auto cur = active.load(std::memory_order_acquire);
                        auto peak = peakActive.load(std::memory_order_relaxed);
                        while (cur > peak && !peakActive.compare_exchange_weak(
                                                 peak, cur, std::memory_order_relaxed)) {
                        }
                        perAgentSuccess[static_cast<std::size_t>(id)].fetch_add(
                            1, std::memory_order_relaxed);
                        holdTimer.expires_after(200us);
                        boost::system::error_code ec;
                        co_await holdTimer.async_wait(
                            boost::asio::redirect_error(boost::asio::use_awaitable, ec));
                        active.fetch_sub(1, std::memory_order_acq_rel);
                        queue->notifyOne();
                    }
                }
                completedAgents.fetch_add(1, std::memory_order_release);
                co_return;
            },
            boost::asio::detached);
    }

    const auto deadline = std::chrono::steady_clock::now() + 15s;
    while (completedAgents.load(std::memory_order_acquire) < kAgents &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(5ms);
    }

    workGuard.reset();
    for (auto& t : threads) {
        t.join();
    }

    REQUIRE(completedAgents.load(std::memory_order_acquire) == kAgents);
    REQUIRE(peakActive.load(std::memory_order_acquire) <= kSlots);
    REQUIRE(active.load(std::memory_order_acquire) == 0);
    REQUIRE(queue->queuedWaiterCount() == 0);
    REQUIRE(queue->activeWaitingCount() == 0);

    for (int id = 0; id < kAgents; ++id) {
        REQUIRE(perAgentSuccess[static_cast<std::size_t>(id)].load(std::memory_order_relaxed) ==
                kRoundsPerAgent);
    }
}

TEST_CASE("AdmissionWaitQueue times out cleanly and removes expired waiter",
          "[daemon][admission][concurrency]") {
    boost::asio::io_context ioc;
    auto queue = std::make_shared<AdmissionWaitQueue>();
    std::atomic<uint64_t> active{1}; // Slot stays held

    std::atomic<bool> acquired{true};
    boost::asio::co_spawn(
        ioc,
        [&]() -> boost::asio::awaitable<void> {
            const bool ok =
                co_await queue->acquire([&]() { return tryIncrementBounded(active, 1); }, 30ms);
            acquired.store(ok, std::memory_order_release);
            co_return;
        },
        boost::asio::detached);

    ioc.run();

    REQUIRE_FALSE(acquired.load(std::memory_order_acquire));
    REQUIRE(queue->queuedWaiterCount() == 0);
    REQUIRE(queue->activeWaitingCount() == 0);
}

TEST_CASE("AdmissionWaitQueue cancelAll wakes and rejects parked waiters cleanly",
          "[daemon][admission][concurrency]") {
    boost::asio::io_context ioc;
    auto queue = std::make_shared<AdmissionWaitQueue>();
    std::atomic<uint64_t> active{1};

    constexpr int kWaiters = 8;
    std::atomic<int> exited{0};
    std::atomic<int> acquiredCount{0};

    for (int i = 0; i < kWaiters; ++i) {
        boost::asio::co_spawn(
            ioc,
            [&]() -> boost::asio::awaitable<void> {
                const bool ok = co_await queue->acquire(
                    [&]() { return tryIncrementBounded(active, 1); }, 10000ms);
                if (ok) {
                    acquiredCount.fetch_add(1, std::memory_order_relaxed);
                }
                exited.fetch_add(1, std::memory_order_release);
                co_return;
            },
            boost::asio::detached);
    }

    std::thread canceller([&]() {
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (queue->queuedWaiterCount() < kWaiters &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(500us);
        }
        queue->cancelAll();
    });

    ioc.run();
    canceller.join();

    REQUIRE(exited.load(std::memory_order_acquire) == kWaiters);
    REQUIRE(acquiredCount.load(std::memory_order_acquire) == 0);
    REQUIRE(queue->queuedWaiterCount() == 0);
    REQUIRE(queue->activeWaitingCount() == 0);
}
