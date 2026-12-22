#pragma once

#include <chrono>
#include <exception>
#include <future>
#include <memory>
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
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#include <boost/system/system_error.hpp>

#include <yams/core/types.h>

namespace yams::daemon::detail {

// How long awaitResultSyncDrained() waits for a cancelled coroutine. One that ignores cancellation
// for longer is left running and may still use state borrowed from the caller.
inline constexpr std::chrono::milliseconds kCancelDrainLimit{5000};

// Shared body of the two functions below. `work` is an awaitable or a factory that returns one.
template <typename T, typename Work>
Result<T> runAwaitableSync(boost::asio::any_io_executor executor, Work&& work,
                           std::chrono::milliseconds timeout, std::string operationName,
                           bool drainOnTimeout) {
    using StoredWork = std::decay_t<Work>;

    if (drainOnTimeout) {
        // Cancellation is not thread-safe: it must run on the same strand as the coroutine.
        executor = boost::asio::make_strand(executor);
    }

    // The coroutine's cancellation state lives inside the signal, so the completion handler keeps
    // the signal alive for a coroutine that outlasts this call.
    auto cancelSignal = std::make_shared<boost::asio::cancellation_signal>();
    auto promise = std::make_shared<std::promise<Result<T>>>();
    auto future = promise->get_future();

    try {
        boost::asio::co_spawn(
            executor,
            [work = StoredWork(std::forward<Work>(work)),
             operationName]() mutable -> boost::asio::awaitable<Result<T>> {
                try {
                    if constexpr (std::is_invocable_v<StoredWork&>) {
                        co_return co_await work();
                    } else {
                        co_return co_await std::move(work);
                    }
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
            boost::asio::bind_cancellation_slot(
                cancelSignal->slot(),
                [promise, cancelSignal](std::exception_ptr failure, Result<T> result) {
                    if (failure) {
                        promise->set_exception(std::move(failure));
                    } else {
                        promise->set_value(std::move(result));
                    }
                }));
    } catch (const std::exception& exception) {
        return Error{ErrorCode::InternalError,
                     operationName + " failed to start: " + exception.what()};
    } catch (...) {
        return Error{ErrorCode::InternalError, operationName + " failed to start"};
    }

    if (timeout.count() > 0 && future.wait_for(timeout) != std::future_status::ready) {
        auto message = operationName + " timed out";
        if (drainOnTimeout) {
            boost::asio::post(executor, [cancelSignal] {
                cancelSignal->emit(boost::asio::cancellation_type::terminal);
            });
            if (future.wait_for(kCancelDrainLimit) != std::future_status::ready) {
                message += " and is still running after cancellation";
            }
        }
        return Error{ErrorCode::Timeout, std::move(message)};
    }

    try {
        return future.get();
    } catch (const std::exception& exception) {
        return Error{ErrorCode::InternalError,
                     operationName + " failed with exception: " + exception.what()};
    } catch (...) {
        return Error{ErrorCode::InternalError, operationName + " failed with unknown exception"};
    }
}

// Runs an awaitable, or a factory that returns one, on the supplied executor and synchronously
// returns its result. A zero or negative timeout waits without a limit. The work must own every
// object it references because the coroutine may finish after a timed-out caller has returned.
template <typename T, typename Work>
Result<T> awaitResultSync(boost::asio::any_io_executor executor, Work&& work,
                          std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                          std::string_view operation = "Awaitable") {
    return runAwaitableSync<T>(std::move(executor), std::forward<Work>(work), timeout,
                               std::string(operation), false);
}

// Use this variant when the work can reference caller-owned state. A timeout requests cancellation
// and drains the coroutine, for up to kCancelDrainLimit, before returning.
template <typename T, typename Work>
Result<T> awaitResultSyncDrained(boost::asio::any_io_executor executor, Work&& work,
                                 std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                                 std::string_view operation = "Awaitable") {
    return runAwaitableSync<T>(std::move(executor), std::forward<Work>(work), timeout,
                               std::string(operation), true);
}

} // namespace yams::daemon::detail
