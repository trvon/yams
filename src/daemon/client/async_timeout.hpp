// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp>

namespace yams::daemon::detail {

/// Races a Boost.Asio async operation against a steady_timer timeout (and optional coroutine
/// cancellation slot) using a single atomic completion latch.
///
/// `startOp` receives a completion callback `void(ResultT)` and must initiate the async op.
/// Returns `std::optional<ResultT>`: `std::nullopt` on timeout, otherwise the operation result.
/// If `onCancelResult` is provided and the coroutine's cancellation slot is connected, terminal
/// cancellation settles the race with `onCancelResult()` instead of destroying the suspended frame.
template <typename ResultT, typename StartOp, typename OnCancel = std::nullptr_t>
boost::asio::awaitable<std::optional<ResultT>>
asyncWithTimeout(boost::asio::any_io_executor timerExecutor, std::chrono::milliseconds timeout,
                 StartOp&& startOp, OnCancel&& onCancelResult = nullptr) {
    auto completionExecutor = co_await boost::asio::this_coro::executor;
    auto cancelState = co_await boost::asio::this_coro::cancellation_state;
    auto cancelSlot = cancelState.slot();

    co_return co_await boost::asio::async_initiate<
        decltype(boost::asio::use_awaitable), void(std::exception_ptr, std::optional<ResultT>)>(
        [timerExecutor = std::move(timerExecutor),
         completionExecutor = std::move(completionExecutor), timeout, cancelSlot,
         startOp = std::forward<StartOp>(startOp),
         onCancelResult = std::forward<OnCancel>(onCancelResult)](auto handler) mutable {
            auto completed = std::make_shared<std::atomic<bool>>(false);
            auto timer = std::make_shared<boost::asio::steady_timer>(timerExecutor);
            timer->expires_after(timeout);

            using HandlerT = std::decay_t<decltype(handler)>;
            auto handlerPtr = std::make_shared<HandlerT>(std::move(handler));
            auto completionExec =
                boost::asio::get_associated_executor(*handlerPtr, completionExecutor);

            if constexpr (!std::is_same_v<std::decay_t<OnCancel>, std::nullptr_t>) {
                if (cancelSlot.is_connected()) {
                    cancelSlot.assign([completed, timer, handlerPtr, completionExec,
                                       onCancel = std::move(onCancelResult)](
                                          boost::asio::cancellation_type type) mutable {
                        if (type == boost::asio::cancellation_type::none) {
                            return;
                        }
                        if (!completed->exchange(true, std::memory_order_acq_rel)) {
                            timer->cancel();
                            auto val = onCancel();
                            boost::asio::post(completionExec, [h = std::move(*handlerPtr),
                                                               v = std::move(val)]() mutable {
                                std::move(h)(std::exception_ptr{},
                                             std::optional<ResultT>(std::move(v)));
                            });
                        }
                    });
                }
            } else {
                (void)cancelSlot;
                (void)onCancelResult;
            }

            timer->async_wait([completed, handlerPtr,
                               completionExec](const boost::system::error_code& ec) mutable {
                if (ec == boost::asio::error::operation_aborted) {
                    return;
                }
                if (!completed->exchange(true, std::memory_order_acq_rel)) {
                    boost::asio::post(completionExec, [h = std::move(*handlerPtr)]() mutable {
                        std::move(h)(std::exception_ptr{}, std::optional<ResultT>(std::nullopt));
                    });
                }
            });

            startOp([timer, completed, handlerPtr, completionExec](ResultT result) mutable {
                if (!completed->exchange(true, std::memory_order_acq_rel)) {
                    timer->cancel();
                    boost::asio::post(completionExec, [h = std::move(*handlerPtr),
                                                       r = std::move(result)]() mutable {
                        std::move(h)(std::exception_ptr{}, std::optional<ResultT>(std::move(r)));
                    });
                }
            });
        },
        boost::asio::use_awaitable);
}

} // namespace yams::daemon::detail
