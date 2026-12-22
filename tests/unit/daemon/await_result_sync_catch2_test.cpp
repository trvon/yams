#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <memory>

#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/global_io_context.h>

using namespace std::chrono_literals;

TEST_CASE("awaitResultSyncDrained drains a cancelled coroutine before returning a timeout",
          "[daemon][client][timeout]") {
    auto coroutineExited = std::make_shared<std::atomic<bool>>(false);

    const auto startedAt = std::chrono::steady_clock::now();
    const auto result = yams::daemon::detail::awaitResultSyncDrained<void>(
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
