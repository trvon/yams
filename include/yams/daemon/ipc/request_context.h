#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>

namespace yams {
namespace daemon {

struct RequestContext {
    std::chrono::steady_clock::time_point start{};
    std::atomic<bool> completed{false};
    std::atomic<bool> canceled{false};
    std::atomic<size_t> frames_enqueued{0};
    std::atomic<size_t> bytes_enqueued{0};

    void cancel() noexcept {
        if (canceled.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        std::function<void()> cb;
        {
            std::lock_guard<std::mutex> lk(cancelMutex_);
            cb = std::move(cancelCallback_);
        }
        if (cb) {
            try {
                cb();
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
    }

    // Registers a one-shot cancel callback; invokes immediately if already canceled.
    void setCancelCallback(std::function<void()> cb) {
        if (!cb) {
            std::lock_guard<std::mutex> lk(cancelMutex_);
            cancelCallback_ = nullptr;
            return;
        }
        bool alreadyCanceled = false;
        {
            std::lock_guard<std::mutex> lk(cancelMutex_);
            if (canceled.load(std::memory_order_acquire)) {
                alreadyCanceled = true;
            } else {
                cancelCallback_ = std::move(cb);
            }
        }
        if (alreadyCanceled) {
            try {
                cb();
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
    }

private:
    std::mutex cancelMutex_;
    std::function<void()> cancelCallback_;
};

} // namespace daemon
} // namespace yams
