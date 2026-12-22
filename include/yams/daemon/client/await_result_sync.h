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

enum class AtDeadline {
    // Cancel the coroutine and wait for it to finish, for coroutines that borrow caller state.
    CancelAndDrain,
    // Return at once and let the coroutine finish, for factories that own everything they use.
    FinishInBackground,
};

// How long CancelAndDrain waits for a cancelled coroutine. One that ignores cancellation for
// longer is left running and may still use state borrowed from the caller.
inline constexpr std::chrono::milliseconds kCancelDrainLimit{5000};

// Runs an awaitable factory on the supplied executor and synchronously returns its result.
// A zero or negative timeout waits without a limit.
template <typename T, typename AwaitableFactory>
Result<T> awaitResultSync(boost::asio::any_io_executor executor, AwaitableFactory&& makeAwaitable,
                          std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                          std::string_view operation = "Awaitable",
                          AtDeadline atDeadline = AtDeadline::CancelAndDrain) {
    using Factory = std::decay_t<AwaitableFactory>;

    if (atDeadline == AtDeadline::CancelAndDrain) {
        // Cancellation is not thread-safe: it must run on the same strand as the coroutine.
        executor = boost::asio::make_strand(executor);
    }

    // The coroutine's cancellation state lives inside the signal, so the completion handler keeps
    // the signal alive for a coroutine that outlasts this call.
    auto cancelSignal = std::make_shared<boost::asio::cancellation_signal>();
    auto promise = std::make_shared<std::promise<Result<T>>>();
    auto future = promise->get_future();
    auto operationName = std::string(operation);

    try {
        boost::asio::co_spawn(
            executor,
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
        if (atDeadline == AtDeadline::CancelAndDrain) {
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
