// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#pragma once

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <vector>

namespace yams::daemon {

// Event-driven FIFO async wait queue for bounded daemon request admission.
//
// Replaces fixed-interval steady_timer polling loops with immediate slot-handoff wakeups:
// - Lock-free fast path when no waiters are queued.
// - Strict FIFO ordering under contention (newcomers do not barge ahead of queued waiters).
// - Per-waiter Asio strand serializes timer arming, wait, and cancel (TSAN-clean).
// - Lost-wakeup prevention via 2-phase enqueue-then-recheck under mutex_ and baton relay
//   when a woken waiter times out or is cancelled before acquiring a slot.
class AdmissionWaitQueue : public std::enable_shared_from_this<AdmissionWaitQueue> {
public:
    struct Waiter {
        boost::asio::strand<boost::asio::any_io_executor> strand;
        std::shared_ptr<boost::asio::steady_timer> timer;
        std::atomic<bool> notified{false};
        std::atomic<bool> cancelled{false};
        bool finished{false}; // Accessed strictly on strand

        explicit Waiter(boost::asio::strand<boost::asio::any_io_executor> s)
            : strand(std::move(s)), timer(std::make_shared<boost::asio::steady_timer>(strand)) {}
    };

    AdmissionWaitQueue() = default;

    // Acquire a slot using `tryAcquire`, waiting FIFO up to `maxWait` if currently full.
    // Callers MUST pair every successful acquisition with a slot release followed by notifyOne().
    template <typename TryAcquireFn>
    boost::asio::awaitable<bool> acquire(TryAcquireFn&& tryAcquire,
                                         std::chrono::milliseconds maxWait) {
        if (shuttingDown_.load(std::memory_order_acquire)) {
            co_return false;
        }

        // Uncontended fast path: zero locks, zero allocations.
        if (waitingCount_.load(std::memory_order_acquire) == 0 && tryAcquire()) {
            co_return true;
        }

        const auto clampedWait = std::max(std::chrono::milliseconds(1), maxWait);
        const auto deadline = std::chrono::steady_clock::now() + clampedWait;
        auto callerExec = co_await boost::asio::this_coro::executor;

        waitingCount_.fetch_add(1, std::memory_order_acq_rel);
        bool acquired = false;
        bool receivedNotification = false;

        struct ScopeGuard {
            AdmissionWaitQueue* self;
            bool* acquiredPtr;
            bool* notifiedPtr;
            ~ScopeGuard() {
                self->waitingCount_.fetch_sub(1, std::memory_order_acq_rel);
                // Baton relay: if a slot release woke us specifically, but we exited without
                // consuming a slot (e.g. deadline expired or coroutine cancelled), wake the next
                // queued waiter so the freed slot cannot stall behind us.
                if (*notifiedPtr && !*acquiredPtr) {
                    self->notifyOne();
                }
            }
        } guard{this, &acquired, &receivedNotification};

        for (;;) {
            if (shuttingDown_.load(std::memory_order_acquire)) {
                co_return false;
            }

            if (receivedNotification && tryAcquire()) {
                acquired = true;
                co_return true;
            }

            if (std::chrono::steady_clock::now() >= deadline) {
                co_return false;
            }

            auto strand = boost::asio::make_strand(callerExec);
            auto waiter = std::make_shared<Waiter>(strand);

            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (shuttingDown_.load(std::memory_order_acquire)) {
                    co_return false;
                }
                const bool wasEmpty = waiters_.empty();
                if (receivedNotification) {
                    // Re-queue at front if we were already woken head-of-line and lost a race.
                    waiters_.push_front(waiter);
                } else {
                    waiters_.push_back(waiter);
                }
                // Lost-wakeup guard: release() always decrements the slot counter BEFORE
                // locking mutex_ in notifyOne(). If we are at the head of the queue, re-checking
                // tryAcquire() while holding mutex_ observes any release that raced ahead of us.
                if ((wasEmpty || receivedNotification) && tryAcquire()) {
                    eraseLocked(waiter.get());
                    acquired = true;
                    co_return true;
                }
            }

            receivedNotification = false;

            auto waitOnStrand = [waiter, deadline]() -> boost::asio::awaitable<void> {
                if (waiter->notified.load(std::memory_order_acquire) ||
                    waiter->cancelled.load(std::memory_order_acquire)) {
                    waiter->finished = true;
                    co_return;
                }
                waiter->timer->expires_at(deadline);
                boost::system::error_code ec;
                co_await waiter->timer->async_wait(
                    boost::asio::redirect_error(boost::asio::use_awaitable, ec));
                waiter->finished = true;
            };

            struct WaiterUnregister {
                AdmissionWaitQueue* self;
                Waiter* ptr;
                ~WaiterUnregister() {
                    std::lock_guard<std::mutex> lock(self->mutex_);
                    self->eraseLocked(ptr);
                }
            } unregister{this, waiter.get()};

            co_await boost::asio::co_spawn(strand, std::move(waitOnStrand),
                                           boost::asio::use_awaitable);

            if (waiter->notified.load(std::memory_order_acquire)) {
                receivedNotification = true;
            }
            if (waiter->cancelled.load(std::memory_order_acquire) ||
                shuttingDown_.load(std::memory_order_acquire)) {
                co_return false;
            }

            if (tryAcquire()) {
                acquired = true;
                co_return true;
            }
        }
    }

    // Wake the head FIFO waiter after a slot has been released.
    // Safe to call from any thread; never invokes Asio callbacks while holding mutex_.
    void notifyOne() {
        std::shared_ptr<Waiter> toWake;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            while (!waiters_.empty()) {
                auto candidate = std::move(waiters_.front());
                waiters_.pop_front();
                if (candidate && !candidate->cancelled.load(std::memory_order_acquire)) {
                    candidate->notified.store(true, std::memory_order_release);
                    toWake = std::move(candidate);
                    break;
                }
            }
        }
        if (toWake) {
            // Capture strand before moving `toWake` (MSVC evaluates arguments right-to-left).
            auto strand = toWake->strand;
            boost::asio::post(strand, [w = std::move(toWake)]() {
                if (!w->finished) {
                    w->timer->cancel();
                }
            });
        }
    }

    // Wake and reject all parked waiters (e.g. during daemon shutdown).
    void cancelAll() {
        std::vector<std::shared_ptr<Waiter>> toCancel;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shuttingDown_.store(true, std::memory_order_release);
            toCancel.reserve(waiters_.size());
            while (!waiters_.empty()) {
                toCancel.push_back(std::move(waiters_.front()));
                waiters_.pop_front();
            }
        }
        for (auto& w : toCancel) {
            if (!w) {
                continue;
            }
            w->cancelled.store(true, std::memory_order_release);
            boost::asio::post(w->strand, [w]() {
                if (!w->finished) {
                    w->timer->cancel();
                }
            });
        }
    }

    std::size_t queuedWaiterCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return waiters_.size();
    }

    std::size_t activeWaitingCount() const noexcept {
        return waitingCount_.load(std::memory_order_acquire);
    }

private:
    void eraseLocked(const Waiter* target) {
        for (auto it = waiters_.begin(); it != waiters_.end(); ++it) {
            if (it->get() == target) {
                waiters_.erase(it);
                return;
            }
        }
    }

    mutable std::mutex mutex_;
    std::deque<std::shared_ptr<Waiter>> waiters_;
    std::atomic<std::size_t> waitingCount_{0};
    std::atomic<bool> shuttingDown_{false};
};

} // namespace yams::daemon
