// WorkCoordinator test suite (Catch2)
// Tests the centralized async work coordination component

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <yams/daemon/components/IngestService.h>
#include <yams/daemon/components/WorkCoordinator.h>

using namespace yams::daemon;
using namespace std::chrono_literals;

namespace {
// Local wait_for_condition helper (avoids GTest dependency from test_helpers.h)
inline bool wait_for_condition(std::chrono::milliseconds timeout,
                               std::chrono::milliseconds interval,
                               const std::function<bool()>& predicate) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(interval);
    }
    return predicate();
}

class SpdlogCaptureGuard {
public:
    SpdlogCaptureGuard()
        : previousLogger_(spdlog::default_logger()), previousLevel_(spdlog::get_level()) {
        auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(stream_);
        logger_ = std::make_shared<spdlog::logger>("work_coordinator_capture", sink);
        logger_->set_level(spdlog::level::warn);
        spdlog::set_default_logger(logger_);
        spdlog::set_level(spdlog::level::warn);
    }

    ~SpdlogCaptureGuard() {
        if (previousLogger_) {
            spdlog::set_default_logger(previousLogger_);
        }
        spdlog::set_level(previousLevel_);
    }

    SpdlogCaptureGuard(const SpdlogCaptureGuard&) = delete;
    SpdlogCaptureGuard& operator=(const SpdlogCaptureGuard&) = delete;

    std::string str() {
        logger_->flush();
        return stream_.str();
    }

private:
    std::ostringstream stream_;
    std::shared_ptr<spdlog::logger> previousLogger_;
    std::shared_ptr<spdlog::logger> logger_;
    spdlog::level::level_enum previousLevel_;
};
} // namespace

TEST_CASE("Ingest stop waits for a scheduled but not yet running poller",
          "[daemon][work_coordinator][ingest-drain]") {
    SpdlogCaptureGuard logs;
    WorkCoordinator coordinator;
    std::promise<void> releaseWorker;
    auto released = releaseWorker.get_future().share();
    struct WorkerRelease {
        std::promise<void>& promise;
        bool done{false};
        void release() {
            if (!done) {
                done = true;
                promise.set_value();
            }
        }
        ~WorkerRelease() { release(); }
    } release{releaseWorker};
    coordinator.start(1);
    std::promise<void> entered;
    auto enteredFuture = entered.get_future();
    boost::asio::post(*coordinator.getIOContext(),
                      [entered = std::move(entered), released]() mutable {
                          entered.set_value();
                          released.wait();
                      });
    REQUIRE(enteredFuture.wait_for(2s) == std::future_status::ready);
    IngestService ingest(nullptr, &coordinator);
    ingest.start();
    std::promise<void> stopCalling;
    auto stopCallingFuture = stopCalling.get_future();
    auto stopped = std::async(std::launch::async, [&] {
        stopCalling.set_value();
        ingest.stop();
    });
    CHECK(stopCallingFuture.wait_for(2s) == std::future_status::ready);
    // The only worker is deliberately held: completion is impossible until
    // release. A short future deadline checks blocking, not a guessed sleep.
    const bool returnedBeforePollerStarted = stopped.wait_for(25ms) == std::future_status::ready;
    release.release();
    REQUIRE(stopped.wait_for(2s) == std::future_status::ready);
    stopped.get();
    CHECK_FALSE(returnedBeforePollerStarted);
    coordinator.stop();
    coordinator.join();
}

TEST_CASE("WorkCoordinator lifecycle", "[daemon][work_coordinator][lifecycle]") {
    SECTION("Construct without starting") {
        WorkCoordinator coordinator;
        REQUIRE_FALSE((coordinator.isRunning()));
        REQUIRE((coordinator.getWorkerCount() == 0));
        REQUIRE((coordinator.getIOContext() != nullptr));
    }

    SECTION("Stop and join without start are no-ops") {
        WorkCoordinator coordinator;
        coordinator.stop();
        coordinator.join();

        REQUIRE_FALSE((coordinator.isRunning()));
        REQUIRE((coordinator.getWorkerCount() == 0));
    }

    SECTION("Start and stop basic lifecycle") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        REQUIRE((coordinator.isRunning()));
        REQUIRE((coordinator.getWorkerCount() == 2));
        REQUIRE_FALSE((coordinator.getIOContext()->stopped()));
        coordinator.stop();
        coordinator.join();

        REQUIRE_FALSE((coordinator.isRunning()));
        REQUIRE((coordinator.getWorkerCount() == 0));
    }

    SECTION("Default thread count uses hardware_concurrency") {
        WorkCoordinator coordinator;
        coordinator.start(); // No explicit thread count

        auto expected = std::max<std::size_t>(1, std::thread::hardware_concurrency());
        REQUIRE((coordinator.getWorkerCount() == expected));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("Starts with correct worker count") {
        WorkCoordinator coordinator;
        coordinator.start(2);
        // Double-start is a YAMS_PRECONDITION abort, covered by
        // catch2_assert_val's fork-based WorkCoordinator death test.
        REQUIRE((coordinator.getWorkerCount() == 2));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("Stop and join are idempotent") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        coordinator.stop();
        coordinator.stop(); // Should not throw

        coordinator.join();
        coordinator.join(); // Should not throw
    }

    SECTION("Destructor cleans up if not explicitly stopped") {
        {
            WorkCoordinator coordinator;
            coordinator.start(2);
            // Destructor should call stop() and join()
        }
        // Should not hang or crash
        REQUIRE((true));
    }
}

TEST_CASE("WorkCoordinator work execution", "[daemon][work_coordinator][execution]") {
    SECTION("Post simple work") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<int> counter{0};

        for (int i = 0; i < 10; ++i) {
            boost::asio::post(coordinator.getExecutor(), [&counter]() { counter.fetch_add(1); });
        }

        // Wait for work to complete with timeout
        bool completed =
            wait_for_condition(1000ms, 10ms, [&counter]() { return counter.load() == 10; });

        REQUIRE((completed));
        REQUIRE((counter.load() == 10));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("Work executes on worker threads") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<bool> work_executed{false};
        auto main_thread_id = std::this_thread::get_id();
        std::atomic<bool> on_different_thread{false};

        boost::asio::post(coordinator.getExecutor(), [&]() {
            work_executed = true;
            on_different_thread = (std::this_thread::get_id() != main_thread_id);
        });

        // Wait for work with timeout
        bool completed =
            wait_for_condition(1000ms, 10ms, [&work_executed]() { return work_executed.load(); });

        REQUIRE((completed));
        REQUIRE((work_executed));
        REQUIRE((on_different_thread));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("Work drains on stop") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<int> completed{0};
        constexpr int total_work = 100;

        for (int i = 0; i < total_work; ++i) {
            boost::asio::post(coordinator.getExecutor(),
                              [&completed]() { completed.fetch_add(1); });
        }

        // Wait for all posted work to complete before stopping
        bool all_done = wait_for_condition(
            5000ms, 10ms, [&completed]() { return completed.load() == total_work; });

        coordinator.stop();
        coordinator.join();

        REQUIRE((all_done));
        REQUIRE((completed.load() == total_work));
    }
}

TEST_CASE("WorkCoordinator progress probe reports queued executor work",
          "[daemon][work_coordinator][progress]") {
    WorkCoordinator coordinator;
    coordinator.start(1);

    auto blockerStarted = std::make_shared<std::promise<void>>();
    auto blockerStartedFuture = blockerStarted->get_future();
    auto releaseBlocker = std::make_shared<std::promise<void>>();
    auto releaseFuture = releaseBlocker->get_future().share();
    boost::asio::post(coordinator.getExecutor(), [blockerStarted, releaseFuture] {
        blockerStarted->set_value();
        releaseFuture.wait();
    });

    REQUIRE(blockerStartedFuture.wait_for(1s) == std::future_status::ready);
    const auto before = coordinator.getStats();
    coordinator.requestProgressProbe();
    const auto stalled = coordinator.getStats();

    CHECK(stalled.progressProbeInFlight);
    CHECK(stalled.progressProbesPosted >= before.progressProbesPosted);
    CHECK(stalled.progressProbesCompleted == before.progressProbesCompleted);

    releaseBlocker->set_value();
    REQUIRE(wait_for_condition(1s, 2ms, [&] {
        const auto recovered = coordinator.getStats();
        return !recovered.progressProbeInFlight &&
               recovered.progressProbesCompleted > before.progressProbesCompleted;
    }));

    const auto recovered = coordinator.getStats();
    CHECK(recovered.progressProbesCompleted == recovered.progressProbesPosted);

    coordinator.stop();
    coordinator.join();
}

TEST_CASE("WorkCoordinator queued progress probe state outlives its coordinator",
          "[daemon][work_coordinator][progress][lifetime]") {
    std::shared_ptr<boost::asio::io_context> context;
    {
        WorkCoordinator coordinator;
        context = coordinator.getIOContext();
        coordinator.requestProgressProbe();
        CHECK(coordinator.getStats().progressProbeInFlight);
    }

    REQUIRE(context);
    CHECK(context->run() == 1);
}

TEST_CASE("WorkCoordinator async operations", "[daemon][work_coordinator][async]") {
    SECTION("Spawn coroutines") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<int> result{0};

        auto coro = [&]() -> boost::asio::awaitable<void> {
            boost::asio::steady_timer timer(*coordinator.getIOContext());
            timer.expires_after(10ms);
            co_await timer.async_wait(boost::asio::use_awaitable);
            result.store(42);
        };

        boost::asio::co_spawn(coordinator.getExecutor(), coro(), boost::asio::detached);

        // Wait for coroutine to complete with timeout
        bool completed =
            wait_for_condition(1000ms, 10ms, [&result]() { return result.load() == 42; });

        REQUIRE((completed));
        REQUIRE((result.load() == 42));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("Multiple concurrent coroutines") {
        WorkCoordinator coordinator;
        coordinator.start(4);

        std::atomic<int> counter{0};
        constexpr int num_coros = 20;

        auto coro = [&]() -> boost::asio::awaitable<void> {
            counter.fetch_add(1);
            co_return;
        };

        for (int i = 0; i < num_coros; ++i) {
            boost::asio::co_spawn(coordinator.getExecutor(), coro(), boost::asio::detached);
        }

        // Wait for all coroutines to complete with timeout
        bool completed =
            wait_for_condition(2000ms, 10ms, [&counter]() { return counter.load() == num_coros; });

        REQUIRE((completed));
        REQUIRE((counter.load() == num_coros));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("New work is rejected after stop") {
        WorkCoordinator coordinator;
        coordinator.start(2);
        coordinator.stop();
        coordinator.join();

        std::atomic<int> counter{0};
        boost::asio::post(coordinator.getExecutor(), [&counter]() { counter.fetch_add(1); });

        REQUIRE((counter.load() == 0));
    }
}

TEST_CASE("WorkCoordinator strand isolation", "[daemon][work_coordinator][strand]") {
    SECTION("Strand serializes work") {
        WorkCoordinator coordinator;
        coordinator.start(4);

        auto strand = coordinator.makeStrand();

        std::vector<int> execution_order;
        std::mutex order_mutex;

        auto work = [&](int id) {
            boost::asio::post(strand, [&, id]() {
                std::this_thread::sleep_for(5ms);
                std::lock_guard<std::mutex> lk(order_mutex);
                execution_order.push_back(id);
            });
        };

        for (int i = 0; i < 10; ++i) {
            work(i);
        }

        // Wait for all work to complete with timeout
        bool completed = wait_for_condition(3000ms, 20ms, [&execution_order, &order_mutex]() {
            std::lock_guard<std::mutex> lk(order_mutex);
            return execution_order.size() == 10;
        });

        REQUIRE((completed));
        // Strand guarantees FIFO order
        {
            std::lock_guard<std::mutex> lk(order_mutex);
            REQUIRE((execution_order.size() == 10));
            for (size_t i = 0; i < execution_order.size(); ++i) {
                REQUIRE((execution_order[i] == static_cast<int>(i)));
            }
        }

        coordinator.stop();
        coordinator.join();
    }

    SECTION("Multiple strands can execute concurrently") {
        WorkCoordinator coordinator;
        coordinator.start(4);

        auto strand1 = coordinator.makeStrand();
        auto strand2 = coordinator.makeStrand();

        std::atomic<int> strand1_work{0};
        std::atomic<int> strand2_work{0};
        std::atomic<bool> concurrent_execution{false};

        // Post long-running work on strand1
        boost::asio::post(strand1, [&]() {
            for (int i = 0; i < 5; ++i) {
                strand1_work.fetch_add(1);
                std::this_thread::sleep_for(10ms);
                if (strand2_work.load() > 0) {
                    concurrent_execution = true;
                }
            }
        });

        // Post work on strand2 that should run concurrently
        boost::asio::post(strand2, [&]() {
            for (int i = 0; i < 5; ++i) {
                strand2_work.fetch_add(1);
                std::this_thread::sleep_for(10ms);
            }
        });

        // Wait for both strands to complete with timeout
        bool completed = wait_for_condition(
            3000ms, 20ms, [&]() { return strand1_work.load() == 5 && strand2_work.load() == 5; });

        REQUIRE((completed));
        REQUIRE((strand1_work.load() == 5));
        REQUIRE((strand2_work.load() == 5));
        REQUIRE(concurrent_execution); // Strands ran in parallel

        coordinator.stop();
        coordinator.join();
    }
}

TEST_CASE("WorkCoordinator priority executors", "[daemon][work_coordinator][priority]") {
    SECTION("High priority executor runs posted work") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<bool> ran{false};
        boost::asio::post(coordinator.getPriorityExecutor(WorkCoordinator::Priority::High),
                          [&]() { ran.store(true, std::memory_order_release); });

        bool completed =
            wait_for_condition(1000ms, 10ms, [&]() { return ran.load(std::memory_order_acquire); });

        REQUIRE((completed));
        coordinator.stop();
        coordinator.join();
    }

    SECTION("post helper routes work through priority executor") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<int> ran{0};
        coordinator.post(WorkCoordinator::Priority::High, "test.high",
                         [&]() { ran.fetch_add(1, std::memory_order_relaxed); });
        coordinator.post(WorkCoordinator::Priority::Normal, "test.normal",
                         [&]() { ran.fetch_add(1, std::memory_order_relaxed); });
        coordinator.post(WorkCoordinator::Priority::Background, "test.background",
                         [&]() { ran.fetch_add(1, std::memory_order_relaxed); });

        bool completed = wait_for_condition(
            1000ms, 10ms, [&]() { return ran.load(std::memory_order_relaxed) == 3; });

        REQUIRE((completed));
        coordinator.stop();
        coordinator.join();
    }
}

TEST_CASE("WorkCoordinator load handling", "[daemon][work_coordinator][load]") {
    SECTION("Handle high concurrent load") {
        WorkCoordinator coordinator;
        coordinator.start(4);

        std::atomic<int> completed{0};
        constexpr int heavy_load = 1000;

        for (int i = 0; i < heavy_load; ++i) {
            boost::asio::post(coordinator.getExecutor(), [&]() {
                // Simulate light work
                [[maybe_unused]] volatile int x = 0;
                for (int j = 0; j < 100; ++j) {
                    x += j;
                }
                completed.fetch_add(1);
            });
        }

        // Ensure all posted work is drained before stopping. stop() resets the work guard and
        // stops the io_context, which can prevent queued handlers from running.
        bool drained = wait_for_condition(5000ms, 10ms, [&]() {
            return completed.load(std::memory_order_relaxed) == heavy_load;
        });

        coordinator.stop();
        coordinator.join();

        REQUIRE((drained));
        REQUIRE((completed.load(std::memory_order_relaxed) == heavy_load));
    }

    SECTION("Work stealing across threads") {
        WorkCoordinator coordinator;
        coordinator.start(4);

        std::set<std::thread::id> thread_ids;
        std::mutex ids_mutex;
        std::atomic<int> completed_count{0};

        for (int i = 0; i < 100; ++i) {
            boost::asio::post(coordinator.getExecutor(), [&]() {
                std::this_thread::sleep_for(2ms);
                std::lock_guard<std::mutex> lk(ids_mutex);
                thread_ids.insert(std::this_thread::get_id());
                completed_count.fetch_add(1, std::memory_order_relaxed);
            });
        }

        // Wait for work to be distributed across threads with timeout
        bool completed = wait_for_condition(2000ms, 20ms, [&]() {
            std::lock_guard<std::mutex> lk(ids_mutex);
            return thread_ids.size() >= 2 && completed_count.load(std::memory_order_relaxed) == 100;
        });

        REQUIRE((completed));
        // Work should be distributed across multiple threads
        {
            std::lock_guard<std::mutex> lk(ids_mutex);
            REQUIRE((thread_ids.size() >= 2));
        }

        coordinator.stop();
        coordinator.join();
    }
}

TEST_CASE("WorkCoordinator shutdown behavior", "[daemon][work_coordinator][shutdown]") {
    SECTION("Stop interrupts waiting work") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<bool> work_started{false};
        std::atomic<bool> work_completed{false};

        auto long_running = [&]() -> boost::asio::awaitable<void> {
            work_started = true;
            boost::asio::steady_timer timer(*coordinator.getIOContext());
            timer.expires_after(10s); // Long delay
            try {
                co_await timer.async_wait(boost::asio::use_awaitable);
                work_completed = true;
            } catch (const boost::system::system_error& error) {
                if (error.code() != boost::asio::error::operation_aborted) {
                    throw;
                }
            }
        };

        boost::asio::co_spawn(coordinator.getExecutor(), long_running(), boost::asio::detached);

        // Wait for work to start with timeout
        bool started =
            wait_for_condition(2000ms, 5ms, [&work_started]() { return work_started.load(); });

        REQUIRE((started));
        coordinator.stop();
        coordinator.join();

        REQUIRE_FALSE(work_completed); // Should not have waited 10s
    }

    SECTION("Join waits for all work to complete") {
        WorkCoordinator coordinator;
        coordinator.start(2);

        std::atomic<int> completed{0};
        auto start = std::chrono::steady_clock::now();

        for (int i = 0; i < 10; ++i) {
            boost::asio::post(coordinator.getExecutor(), [&]() {
                std::this_thread::sleep_for(20ms);
                completed.fetch_add(1);
            });
        }

        // Wait for all work to finish before stopping
        bool all_done =
            wait_for_condition(5000ms, 10ms, [&completed]() { return completed.load() == 10; });

        auto duration = std::chrono::steady_clock::now() - start;

        coordinator.stop();
        coordinator.join();

        REQUIRE((all_done));
        REQUIRE((completed.load() == 10));
        // Should have taken at least ~100ms with 2 threads (10 tasks * 20ms / 2 threads)
        REQUIRE((duration >= 100ms));
    }

    SECTION("joinWithTimeout avoids timeout-length waits when workers exit quickly") {
        constexpr auto kTimeout = 300ms;
        constexpr auto kSlowThreshold = 260ms;
        constexpr int kIterations = 80;

        int slowJoinCount = 0;
        auto maxElapsed = 0ms;

        for (int i = 0; i < kIterations; ++i) {
            WorkCoordinator coordinator;
            coordinator.start(1);

            std::atomic<bool> posted{false};
            boost::asio::post(coordinator.getExecutor(),
                              [&]() { posted.store(true, std::memory_order_release); });

            bool postedDone = wait_for_condition(
                1000ms, 2ms, [&]() { return posted.load(std::memory_order_acquire); });
            REQUIRE((postedDone));
            coordinator.stop();

            const auto joinStart = std::chrono::steady_clock::now();
            bool joined = coordinator.joinWithTimeout(kTimeout);
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - joinStart);

            REQUIRE((joined));
            if (elapsed > maxElapsed) {
                maxElapsed = elapsed;
            }
            if (elapsed >= kSlowThreshold) {
                ++slowJoinCount;
            }
        }

        INFO("max joinWithTimeout elapsed: " << maxElapsed.count() << "ms over " << kIterations
                                             << " iterations");
        REQUIRE((slowJoinCount == 0));
    }

    SECTION("joinWithTimeout leaves timed-out workers joinable for a later join") {
        WorkCoordinator coordinator;
        coordinator.start(1);

        std::mutex gateMutex;
        std::condition_variable gateCv;
        bool allowExit = false;
        std::atomic<bool> entered{false};
        std::atomic<bool> finished{false};

        boost::asio::post(coordinator.getExecutor(), [&]() {
            {
                std::lock_guard<std::mutex> lk(gateMutex);
                entered.store(true, std::memory_order_release);
            }
            gateCv.notify_all();

            std::unique_lock<std::mutex> lk(gateMutex);
            gateCv.wait(lk, [&] { return allowExit; });
            finished.store(true, std::memory_order_release);
        });

        bool started = wait_for_condition(
            1000ms, 5ms, [&]() { return entered.load(std::memory_order_acquire); });
        REQUIRE((started));

        coordinator.stop();

        constexpr auto kTimeout = 100ms;
        const auto joinStart = std::chrono::steady_clock::now();
        bool joined = coordinator.joinWithTimeout(kTimeout);
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - joinStart);

        CHECK_FALSE((joined));
        CHECK((elapsed >= kTimeout));
        CHECK((coordinator.getWorkerCount() == 1));
        CHECK((coordinator.isRunning()));
        CHECK_FALSE((finished.load(std::memory_order_acquire)));

        {
            std::lock_guard<std::mutex> lk(gateMutex);
            allowExit = true;
        }
        gateCv.notify_all();

        bool finishedAfterRelease = wait_for_condition(
            1000ms, 5ms, [&]() { return finished.load(std::memory_order_acquire); });
        REQUIRE((finishedAfterRelease));

        coordinator.join();
        CHECK_FALSE((coordinator.isRunning()));
        CHECK((coordinator.getWorkerCount() == 0));
    }

    SECTION("Many workers drain parked handlers after stop (shutdown-race guard)") {
        constexpr int kWorkers = 12;
        constexpr int kPostedItems = 200;
        constexpr auto kJoinTimeout = 3000ms;

        WorkCoordinator coordinator;
        coordinator.start(kWorkers);

        std::atomic<int> executed{0};

        // Post many fast handlers to exercise the poll() drain in stop().
        for (int i = 0; i < kPostedItems; ++i) {
            boost::asio::post(coordinator.getExecutor(), [&]() { executed.fetch_add(1); });
        }

        // Wait for at least some work to start.
        REQUIRE(wait_for_condition(2000ms, 5ms, [&]() { return executed.load() > 0; }));

        coordinator.stop();
        bool joined = coordinator.joinWithTimeout(kJoinTimeout);

        CHECK(joined);
        CHECK((coordinator.getWorkerCount() == 0));
        CHECK_FALSE(coordinator.isRunning());
    }
}

TEST_CASE("WorkCoordinator shutdown stress no stuck workers",
          "[daemon][work_coordinator][shutdown][stress][slow]") {
    // Regression test: 12 workers, stop, verify all exit within 5s.
    // Reproduces the pre-existing shutdown race where 12 workers hung past 30s.
    constexpr int kWorkers = 12;
    constexpr auto kJoinTimeout = 5000ms;

    WorkCoordinator coordinator;
    coordinator.start(kWorkers);

    // Post a few quick work items to get workers running.
    std::atomic<int> executed{0};
    for (int i = 0; i < 100; ++i) {
        boost::asio::post(coordinator.getExecutor(), [&]() { executed.fetch_add(1); });
    }

    // Wait for work to start executing.
    REQUIRE(wait_for_condition(2000ms, 5ms, [&]() { return executed.load() > 0; }));

    coordinator.stop();
    bool joined = coordinator.joinWithTimeout(kJoinTimeout);

    INFO("Executed: " << executed.load() << " / 100");
    CHECK(joined);
    CHECK((coordinator.getWorkerCount() == 0));
    CHECK_FALSE(coordinator.isRunning());
}

TEST_CASE("WorkCoordinator detached coroutine requires explicit cancel (known limitation)",
          "[daemon][work_coordinator][shutdown][channel]") {
    // Documents the pre-existing shutdown race: co_spawn with detached
    // does not receive cancellation from io_context::stop().
    // The production fix requires bind_cancellation_slot on pollers.
    // This test validates that explicit cancel BEFORE stop works.
    constexpr int kWorkers = 4;

    WorkCoordinator coordinator;
    coordinator.start(kWorkers);

    std::atomic<bool> coroutineExited{false};

    // Use an atomic flag the coroutine can poll — avoids timer cancel
    // complexity while still validating the shutdown flow.
    std::atomic<bool> keepRunning{true};

    boost::asio::co_spawn(
        coordinator.getExecutor(),
        [&]() -> boost::asio::awaitable<void> {
            while (keepRunning.load(std::memory_order_relaxed)) {
                boost::asio::steady_timer t(*coordinator.getIOContext());
                t.expires_after(5ms);
                co_await t.async_wait(boost::asio::use_awaitable);
            }
            coroutineExited.store(true);
            co_return;
        },
        boost::asio::detached);

    // Let the coroutine run briefly.
    std::this_thread::sleep_for(50ms);

    // Signal exit, then stop.
    keepRunning.store(false);
    std::this_thread::sleep_for(20ms); // let the coroutine see the flag

    coordinator.stop();
    bool joined = coordinator.joinWithTimeout(5000ms);

    CHECK(joined);
    CHECK((coordinator.getWorkerCount() == 0));
}

TEST_CASE("WorkCoordinator spawnDetached cancels timer poller on stop",
          "[daemon][work_coordinator][shutdown][cancel]") {
    WorkCoordinator coordinator;
    coordinator.start(4);

    auto started = std::make_shared<std::atomic<bool>>(false);

    auto exec = coordinator.getExecutor();
    auto ioCtx = coordinator.getIOContext();
    auto task = [started, ioCtx]() -> boost::asio::awaitable<void> {
        started->store(true, std::memory_order_release);
        for (;;) {
            boost::asio::steady_timer timer(*ioCtx);
            timer.expires_after(5s);
            co_await timer.async_wait(boost::asio::use_awaitable);
        }
    };
    coordinator.spawnDetached(std::move(exec), task());

    REQUIRE(wait_for_condition(1000ms, 5ms,
                               [&]() { return started->load(std::memory_order_acquire); }));

    coordinator.stop();
    const bool joined = coordinator.joinWithTimeout(1000ms);

    CHECK(joined);
    CHECK((coordinator.getWorkerCount() == 0));
    CHECK_FALSE(coordinator.isRunning());
}

TEST_CASE("WorkCoordinator names in-flight jobs in shutdown diagnostics",
          "[daemon][work_coordinator][shutdown][diagnostics]") {
    WorkCoordinator coordinator;
    coordinator.start(2);

    std::promise<void> entered;
    auto enteredFuture = entered.get_future();
    std::promise<void> release;
    auto releaseFuture = release.get_future().share();
    std::promise<void> finished;
    auto finishedFuture = finished.get_future();

    coordinator.post(WorkCoordinator::Priority::Normal, "test.blocking_list",
                     [&entered, &finished, releaseFuture]() {
                         entered.set_value();
                         releaseFuture.wait();
                         finished.set_value();
                     });
    REQUIRE((enteredFuture.wait_for(5s) == std::future_status::ready));
    std::this_thread::sleep_for(20ms);

    const auto jobs = coordinator.activeJobs();
    REQUIRE((jobs.size() == 1));
    CHECK((jobs.front().name == "test.blocking_list"));
    CHECK((jobs.front().age >= 20ms));
    CHECK((jobs.front().workerIndex < 2));

    {
        SpdlogCaptureGuard capture;
        coordinator.stop();
        CHECK_FALSE(coordinator.joinWithTimeout(50ms));
        const auto logs = capture.str();
        INFO(logs);
        CHECK((logs.find("job=test.blocking_list") != std::string::npos));
    }

    release.set_value();
    REQUIRE((finishedFuture.wait_for(5s) == std::future_status::ready));
    REQUIRE(coordinator.joinWithTimeout(5000ms));
    CHECK(coordinator.activeJobs().empty());
}

TEST_CASE("WorkCoordinator job scopes restore the enclosing job name",
          "[daemon][work_coordinator][diagnostics]") {
    WorkCoordinator coordinator;
    coordinator.start(1);

    std::promise<std::vector<std::string>> observed;
    auto observedFuture = observed.get_future();
    boost::asio::post(coordinator.getExecutor(), [&coordinator, &observed]() {
        std::vector<std::string> names;
        auto snapshotName = [&coordinator]() {
            const auto jobs = coordinator.activeJobs();
            return jobs.empty() ? std::string{"<none>"} : jobs.front().name;
        };
        names.push_back(snapshotName());
        {
            WorkCoordinator::JobScope outer("test.outer");
            names.push_back(snapshotName());
            {
                WorkCoordinator::JobScope inner("test.inner");
                names.push_back(snapshotName());
            }
            names.push_back(snapshotName());
        }
        names.push_back(snapshotName());
        observed.set_value(std::move(names));
    });

    REQUIRE((observedFuture.wait_for(5s) == std::future_status::ready));
    const auto names = observedFuture.get();
    CHECK((names ==
           std::vector<std::string>{"<none>", "test.outer", "test.inner", "test.outer", "<none>"}));

    // A scope opened off the worker pool is a no-op rather than a misattributed slot.
    {
        WorkCoordinator::JobScope offWorker("test.caller_thread");
        CHECK(coordinator.activeJobs().empty());
    }

    coordinator.stop();
    REQUIRE(coordinator.joinWithTimeout(5000ms));
}

TEST_CASE("WorkCoordinator stop releases idle workers past a detached strand that never suspends",
          "[daemon][work_coordinator][shutdown][cancel]") {
    // lt-safety A2.1 (was lt_red_detached_never_suspends). The coroutine's only co_await never
    // suspends, so its strand cannot run the cancellation stop() posts. stop() must not let that
    // one strand keep the idle workers inside run().
    constexpr std::size_t kWorkers = 4;
    constexpr auto kDrainBudget = 100ms;
    WorkCoordinator coordinator;
    coordinator.start(kWorkers);

    auto entered = std::make_shared<std::atomic<bool>>(false);
    auto release = std::make_shared<std::atomic<bool>>(false);
    auto busy = [entered, release]() -> boost::asio::awaitable<void> {
        entered->store(true, std::memory_order_release);
        const auto deadline = std::chrono::steady_clock::now() + 20s;
        while (!release->load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < deadline) {
            const auto state = co_await boost::asio::this_coro::cancellation_state;
            (void)state;
            std::this_thread::sleep_for(1ms);
        }
    };
    coordinator.spawnDetached(coordinator.getExecutor(), busy());
    REQUIRE(
        wait_for_condition(2000ms, 1ms, [&] { return entered->load(std::memory_order_acquire); }));

    // The capture guard swaps spdlog's default logger; exiting workers log through it, so the
    // guard must outlive the join.
    SpdlogCaptureGuard capture;
    const auto stopStart = std::chrono::steady_clock::now();
    coordinator.stop(kDrainBudget);
    CHECK((std::chrono::steady_clock::now() - stopStart >= kDrainBudget));

    // The three idle workers leave run(); only the pinned one remains until release.
    REQUIRE(
        wait_for_condition(5000ms, 1ms, [&] { return coordinator.getActiveWorkerCount() <= 1; }));
    CHECK((coordinator.getActiveWorkerCount() == 1));

    release->store(true, std::memory_order_release);
    REQUIRE(coordinator.joinWithTimeout(10s));
    CHECK((coordinator.getActiveWorkerCount() == 0));
    CHECK_FALSE(coordinator.isRunning());

    const auto logs = capture.str();
    INFO(logs);
    CHECK((logs.find("did not run their cancellation") != std::string::npos));
}

namespace {
// Forwards to an io_context executor until `fail` is set, then throws from execute(). stop()
// posts each detached strand's cancellation through its executor, so this makes stop() throw
// before it releases the work guard.
struct FailingExecutor {
    boost::asio::io_context::executor_type inner;
    std::shared_ptr<std::atomic<std::thread::id>> failThread;

    boost::asio::execution_context& query(boost::asio::execution::context_t) const noexcept {
        return inner.context();
    }
    static constexpr auto query(boost::asio::execution::blocking_t) noexcept {
        return boost::asio::execution::blocking.never;
    }
    FailingExecutor require(boost::asio::execution::blocking_t::never_t) const { return *this; }

    template <typename F> void execute(F&& f) const {
        const auto target = failThread->load(std::memory_order_acquire);
        if (target != std::thread::id{} && std::this_thread::get_id() == target) {
            throw std::runtime_error("injected executor failure");
        }
        boost::asio::require(inner, boost::asio::execution::blocking.never)
            .execute(std::forward<F>(f));
    }

    bool operator==(const FailingExecutor& other) const noexcept {
        return inner == other.inner && failThread == other.failThread;
    }
    bool operator!=(const FailingExecutor& other) const noexcept { return !(*this == other); }
};
} // namespace

TEST_CASE("WorkCoordinator destructor returns when stop() throws",
          "[daemon][work_coordinator][shutdown][cancel]") {
    auto coordinator = std::make_unique<WorkCoordinator>();
    coordinator->start(2);

    auto failThread = std::make_shared<std::atomic<std::thread::id>>(std::thread::id{});
    auto started = std::make_shared<std::atomic<bool>>(false);
    auto ioCtx = coordinator->getIOContext();
    auto task = [started, ioCtx]() -> boost::asio::awaitable<void> {
        started->store(true, std::memory_order_release);
        boost::asio::steady_timer timer(*ioCtx);
        timer.expires_after(1h);
        co_await timer.async_wait(boost::asio::use_awaitable);
    };
    coordinator->spawnDetached(FailingExecutor{coordinator->getExecutor(), failThread}, task());
    REQUIRE(
        wait_for_condition(2000ms, 1ms, [&] { return started->load(std::memory_order_acquire); }));

    // Destroy on another thread so a regression fails the test instead of hanging the suite.
    // Scope the injected executor failure to the destroyer thread so io_context worker threads
    // finishing coroutine setup cannot trip it and call std::terminate() before stop() runs.
    auto destroyed = std::make_shared<std::promise<void>>();
    auto done = destroyed->get_future();
    std::thread destroyer([c = std::move(coordinator), destroyed, failThread]() mutable {
        failThread->store(std::this_thread::get_id(), std::memory_order_release);
        c.reset();
        destroyed->set_value();
    });
    const bool returned = done.wait_for(10s) == std::future_status::ready;
    if (returned) {
        destroyer.join();
    } else {
        destroyer.detach();
    }
    REQUIRE(returned);
}

TEST_CASE("WorkCoordinator stop does not wait the drain budget when every strand yields",
          "[daemon][work_coordinator][shutdown][cancel]") {
    WorkCoordinator coordinator;
    coordinator.start(2);

    auto started = std::make_shared<std::atomic<bool>>(false);
    auto ioCtx = coordinator.getIOContext();
    auto poller = [started, ioCtx]() -> boost::asio::awaitable<void> {
        started->store(true, std::memory_order_release);
        for (;;) {
            boost::asio::steady_timer timer(*ioCtx);
            timer.expires_after(5s);
            co_await timer.async_wait(boost::asio::use_awaitable);
        }
    };
    coordinator.spawnDetached(coordinator.getExecutor(), poller());
    REQUIRE(
        wait_for_condition(2000ms, 1ms, [&] { return started->load(std::memory_order_acquire); }));

    SpdlogCaptureGuard capture; // outlives the join: exiting workers log through it
    // A generous budget: a suspended coroutine's strand runs the cancellation at once, so stop()
    // must return long before it.
    const auto stopStart = std::chrono::steady_clock::now();
    coordinator.stop(30s);
    CHECK((std::chrono::steady_clock::now() - stopStart < 30s));
    REQUIRE(coordinator.joinWithTimeout(10s));
    CHECK((capture.str().find("did not run their cancellation") == std::string::npos));
}
