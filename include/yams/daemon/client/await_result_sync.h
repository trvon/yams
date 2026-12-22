#pragma once

#include <chrono>
#include <exception>
#include <future>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/system/system_error.hpp>

#include <yams/core/types.h>

namespace yams::daemon::detail {

// Runs an awaitable factory on the supplied executor and synchronously returns its result.
// A zero or negative timeout preserves the established unbounded-wait behavior. On timeout,
// cancellation is requested and the coroutine is drained before returning so references captured
// by the awaitable cannot outlive their caller.
template <typename T, typename AwaitableFactory>
Result<T> awaitResultSync(boost::asio::any_io_executor executor, AwaitableFactory&& makeAwaitable,
                          std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                          std::string_view operation = "Awaitable") {
    using Factory = std::decay_t<AwaitableFactory>;

    boost::asio::cancellation_signal cancelSignal;
    auto operationName = std::string(operation);
    std::future<Result<T>> future;

    try {
        future = boost::asio::co_spawn(
            std::move(executor),
            [makeAwaitable = Factory(std::forward<AwaitableFactory>(makeAwaitable)),
             operationName]() mutable -> boost::asio::awaitable<Result<T>> {
                try {
                    co_return co_await makeAwaitable();
                } catch (const boost::system::system_error& exception) {
                    if (exception.code() == boost::asio::error::operation_aborted) {
                        co_return Error{ErrorCode::OperationCancelled,
                                        operationName + " was cancelled"};
                    }
                    co_return Error{ErrorCode::InternalError,
                                    operationName + " failed with exception: " + exception.what()};
                } catch (const std::exception& exception) {
                    co_return Error{ErrorCode::InternalError,
                                    operationName + " failed with exception: " + exception.what()};
                } catch (...) {
                    co_return Error{ErrorCode::InternalError,
                                    operationName + " failed with unknown exception"};
                }
            },
            boost::asio::bind_cancellation_slot(cancelSignal.slot(), boost::asio::use_future));
    } catch (const std::exception& exception) {
        return Error{ErrorCode::InternalError,
                     operationName + " failed to start: " + exception.what()};
    } catch (...) {
        return Error{ErrorCode::InternalError, operationName + " failed to start"};
    }

    const bool timedOut =
        timeout.count() > 0 && future.wait_for(timeout) != std::future_status::ready;
    if (timedOut) {
        try {
            cancelSignal.emit(boost::asio::cancellation_type::terminal);
        } catch (...) {
            // Draining below is the lifetime guarantee even if a cancellation handler misbehaves.
        }
    }

    try {
        auto result = future.get();
        if (timedOut) {
            return Error{ErrorCode::Timeout, operationName + " timed out"};
        }
        return result;
    } catch (const std::exception& exception) {
        if (timedOut) {
            return Error{ErrorCode::Timeout, operationName + " timed out"};
        }
        return Error{ErrorCode::InternalError,
                     operationName + " failed with exception: " + exception.what()};
    } catch (...) {
        if (timedOut) {
            return Error{ErrorCode::Timeout, operationName + " timed out"};
        }
        return Error{ErrorCode::InternalError, operationName + " failed with unknown exception"};
    }
}

template <typename T>
Result<T> awaitResultSync(boost::asio::any_io_executor executor,
                          boost::asio::awaitable<Result<T>> awaitable,
                          std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                          std::string_view operation = "Awaitable") {
    return awaitResultSync<T>(
        std::move(executor),
        [awaitable = std::move(awaitable)]() mutable { return std::move(awaitable); }, timeout,
        operation);
}

} // namespace yams::daemon::detail
