#pragma once

#include <chrono>
#include <utility>

#include <boost/asio/awaitable.hpp>

#include <yams/core/types.h>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/global_io_context.h>

namespace yams::cli {

// Run a Boost.Asio awaitable<Result<T>> synchronously with a timeout. A deadline requests
// cancellation and drains the coroutine before returning, so the operation cannot outlive objects
// owned by its caller.
template <typename T, typename Rep, typename Period>
inline yams::Result<T> run_sync(boost::asio::awaitable<yams::Result<T>> aw,
                                const std::chrono::duration<Rep, Period>& timeout) {
    auto timeoutMs = std::chrono::duration_cast<std::chrono::milliseconds>(timeout);
    if (timeout > std::chrono::duration<Rep, Period>::zero() && timeoutMs.count() == 0) {
        timeoutMs = std::chrono::milliseconds{1};
    }
    return yams::daemon::detail::awaitResultSyncDrained<T>(
        yams::daemon::GlobalIOContext::global_executor(), std::move(aw), timeoutMs,
        "CLI operation");
}

} // namespace yams::cli
