#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>

#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/global_io_context.h>

using namespace std::chrono_literals;

TEST_CASE("awaitResultSync drains a cancelled coroutine before returning a timeout",
          "[daemon][client][timeout]") {
    auto coroutineExited = std::make_shared<std::atomic<bool>>(false);

    const auto startedAt = std::chrono::steady_clock::now();
    const auto result = yams::daemon::detail::awaitResultSync<void>(
        yams::daemon::GlobalIOContext::global_executor(),
        [coroutineExited]() -> boost::asio::awaitable<yams::Result<void>> {
            struct ExitMark {
                std::shared_ptr<std::atomic<bool>> exited;
                ~ExitMark() { exited->store(true, std::memory_order_release); }
            } exitMark{coroutineExited};

            boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
            timer.expires_after(5s);
            co_await timer.async_wait(boost::asio::use_awaitable);
            co_return yams::Result<void>();
        },
        10ms, "timeout regression");

    const auto elapsed = std::chrono::steady_clock::now() - startedAt;
    REQUIRE_FALSE(result);
    CHECK(result.error().code == yams::ErrorCode::Timeout);
    CHECK(coroutineExited->load(std::memory_order_acquire));
    CHECK(elapsed < 1s);
}

TEST_CASE("awaitResultSync finishes owned work in the background when asked",
          "[daemon][client][timeout]") {
    auto finished = std::make_shared<std::promise<void>>();
    auto finishedFuture = finished->get_future();

    const auto startedAt = std::chrono::steady_clock::now();
    const auto result = yams::daemon::detail::awaitResultSync<void>(
        yams::daemon::GlobalIOContext::global_executor(),
        [finished]() -> boost::asio::awaitable<yams::Result<void>> {
            boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor, 200ms);
            co_await timer.async_wait(boost::asio::use_awaitable);
            finished->set_value();
            co_return yams::Result<void>();
        },
        10ms, "background", yams::daemon::detail::AtDeadline::FinishInBackground);

    REQUIRE_FALSE(result);
    CHECK(result.error().code == yams::ErrorCode::Timeout);
    CHECK(std::chrono::steady_clock::now() - startedAt < 150ms);
    CHECK(finishedFuture.wait_for(5s) == std::future_status::ready);
}

TEST_CASE("awaitResultSync stops waiting for a coroutine that ignores cancellation",
          "[daemon][client][timeout]") {
    auto release = std::make_shared<std::promise<void>>();
    auto finished = std::make_shared<std::promise<void>>();
    auto finishedFuture = finished->get_future();

    const auto result = yams::daemon::detail::awaitResultSync<void>(
        yams::daemon::GlobalIOContext::global_executor(),
        [release, finished]() -> boost::asio::awaitable<yams::Result<void>> {
            release->get_future().wait();
            finished->set_value();
            co_return yams::Result<void>();
        },
        10ms, "stuck");

    REQUIRE_FALSE(result);
    CHECK(result.error().code == yams::ErrorCode::Timeout);
    CHECK(result.error().message == "stuck timed out and is still running after cancellation");
    // Returning before this release is the point: the coroutine is still stuck.
    release->set_value();
    CHECK(finishedFuture.wait_for(5s) == std::future_status::ready);
}
