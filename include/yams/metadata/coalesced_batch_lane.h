// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/thread_name.h>
#include <yams/core/types.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace yams::metadata {

/// Single-owner, dedicated-thread coalescing write lane.
///
/// Serializes and adaptively coalesces concurrent `ReqT` submissions onto one worker thread
/// (off the daemon io_context, so callers on the io_context can safely block on the returned
/// futures without deadlocking). Supports optional per-item fallback isolation when a batch
/// transaction rolls back, lock-free metrics, explicit `flush()`, and bounded `shutdown()` drain.
template <typename ReqT, typename ResT> class CoalescedBatchLane {
public:
    static constexpr bool kIsVoidResult = std::is_void_v<ResT>;
    using BatchResultType =
        std::conditional_t<kIsVoidResult, Result<void>, Result<std::vector<ResT>>>;
    using BatchCommitFn = std::function<BatchResultType(std::vector<ReqT>&)>;
    using SingleFallbackFn = std::function<Result<ResT>(ReqT&)>;

    struct Options {
        std::size_t maxBatchCount{64};
        std::chrono::microseconds maxDelay{std::chrono::microseconds{100}};
        std::string threadName{"yams-write-lane"};
        bool adaptiveCoalescing{true};
    };

    struct MetricsSnapshot {
        std::uint64_t submittedItems{0};
        std::uint64_t completedItems{0};
        std::uint64_t rejectedItems{0};
        std::uint64_t batches{0};
        std::uint64_t batchItems{0};
        std::uint64_t maxBatchSize{0};
        std::uint64_t queueWaitSamples{0};
        std::uint64_t queueWaitTotalUs{0};
        std::uint64_t queueWaitMaxUs{0};
        std::uint64_t batchApplySamples{0};
        std::uint64_t batchApplyTotalUs{0};
        std::uint64_t batchApplyMaxUs{0};
        std::uint64_t failedBatches{0};
        std::uint64_t fallbackItems{0};
    };

    CoalescedBatchLane(Options options, BatchCommitFn commitBatch,
                       SingleFallbackFn fallbackSingle = {})
        : options_(std::move(options)), commitBatch_(std::move(commitBatch)),
          fallbackSingle_(std::move(fallbackSingle)) {
        if (options_.maxBatchCount == 0) {
            options_.maxBatchCount = 1;
        }
        worker_ = std::thread([this] {
            if (!options_.threadName.empty()) {
                yams::setCurrentThreadName(options_.threadName);
            }
            run();
        });
    }

    ~CoalescedBatchLane() { shutdown(); }

    CoalescedBatchLane(const CoalescedBatchLane&) = delete;
    CoalescedBatchLane& operator=(const CoalescedBatchLane&) = delete;

    std::future<Result<ResT>> submit(ReqT request) {
        std::lock_guard lock(mutex_);
        if (!accepting_) {
            metrics_.rejectedItems.fetch_add(1, std::memory_order_relaxed);
            return readyFuture(Result<ResT>(ErrorCode::InvalidState));
        }
        QueueItem item;
        item.sequence = nextSequence_++;
        item.enqueuedAt = std::chrono::steady_clock::now();
        item.request = std::move(request);
        auto future = item.promise.get_future();
        queue_.push_back(std::move(item));
        metrics_.submittedItems.fetch_add(1, std::memory_order_relaxed);
        cv_.notify_one();
        return future;
    }

    std::vector<std::future<Result<ResT>>> submitBatch(std::vector<ReqT> requests) {
        std::vector<std::future<Result<ResT>>> futures;
        if (requests.empty()) {
            return futures;
        }
        futures.reserve(requests.size());

        std::lock_guard lock(mutex_);
        if (!accepting_) {
            metrics_.rejectedItems.fetch_add(static_cast<std::uint64_t>(requests.size()),
                                             std::memory_order_relaxed);
            for (std::size_t i = 0; i < requests.size(); ++i) {
                futures.push_back(readyFuture(Result<ResT>(ErrorCode::InvalidState)));
            }
            return futures;
        }

        const auto now = std::chrono::steady_clock::now();
        for (auto& req : requests) {
            QueueItem item;
            item.sequence = nextSequence_++;
            item.enqueuedAt = now;
            item.request = std::move(req);
            futures.push_back(item.promise.get_future());
            queue_.push_back(std::move(item));
        }
        metrics_.submittedItems.fetch_add(static_cast<std::uint64_t>(requests.size()),
                                          std::memory_order_relaxed);
        cv_.notify_one();
        return futures;
    }

    Result<void> flush() {
        std::unique_lock lock(mutex_);
        const auto target = nextSequence_ - 1;
        drainedCv_.wait(lock, [&] { return completedSequence_ >= target && queue_.empty(); });
        return Result<void>{};
    }

    [[nodiscard]] MetricsSnapshot metricsSnapshot() const noexcept {
        MetricsSnapshot s;
        s.submittedItems = metrics_.submittedItems.load(std::memory_order_relaxed);
        s.completedItems = metrics_.completedItems.load(std::memory_order_relaxed);
        s.rejectedItems = metrics_.rejectedItems.load(std::memory_order_relaxed);
        s.batches = metrics_.batches.load(std::memory_order_relaxed);
        s.batchItems = metrics_.batchItems.load(std::memory_order_relaxed);
        s.maxBatchSize = metrics_.maxBatchSize.load(std::memory_order_relaxed);
        s.queueWaitSamples = metrics_.queueWaitSamples.load(std::memory_order_relaxed);
        s.queueWaitTotalUs = metrics_.queueWaitTotalUs.load(std::memory_order_relaxed);
        s.queueWaitMaxUs = metrics_.queueWaitMaxUs.load(std::memory_order_relaxed);
        s.batchApplySamples = metrics_.batchApplySamples.load(std::memory_order_relaxed);
        s.batchApplyTotalUs = metrics_.batchApplyTotalUs.load(std::memory_order_relaxed);
        s.batchApplyMaxUs = metrics_.batchApplyMaxUs.load(std::memory_order_relaxed);
        s.failedBatches = metrics_.failedBatches.load(std::memory_order_relaxed);
        s.fallbackItems = metrics_.fallbackItems.load(std::memory_order_relaxed);
        return s;
    }

    void resetMetrics() noexcept {
        metrics_.submittedItems.store(0, std::memory_order_relaxed);
        metrics_.completedItems.store(0, std::memory_order_relaxed);
        metrics_.rejectedItems.store(0, std::memory_order_relaxed);
        metrics_.batches.store(0, std::memory_order_relaxed);
        metrics_.batchItems.store(0, std::memory_order_relaxed);
        metrics_.maxBatchSize.store(0, std::memory_order_relaxed);
        metrics_.queueWaitSamples.store(0, std::memory_order_relaxed);
        metrics_.queueWaitTotalUs.store(0, std::memory_order_relaxed);
        metrics_.queueWaitMaxUs.store(0, std::memory_order_relaxed);
        metrics_.batchApplySamples.store(0, std::memory_order_relaxed);
        metrics_.batchApplyTotalUs.store(0, std::memory_order_relaxed);
        metrics_.batchApplyMaxUs.store(0, std::memory_order_relaxed);
        metrics_.failedBatches.store(0, std::memory_order_relaxed);
        metrics_.fallbackItems.store(0, std::memory_order_relaxed);
    }

    /// Single-owner bounded shutdown: stops accepting new work, drains queued items, and joins.
    void shutdown() {
        {
            std::lock_guard lock(mutex_);
            if (stopping_) {
                return;
            }
            accepting_ = false;
            stopping_ = true;
        }
        cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
        drainedCv_.notify_all();
    }

    static std::future<Result<ResT>> readyFuture(Result<ResT> result) {
        std::promise<Result<ResT>> promise;
        promise.set_value(std::move(result));
        return promise.get_future();
    }

private:
    struct QueueItem {
        std::uint64_t sequence{0};
        std::chrono::steady_clock::time_point enqueuedAt{};
        ReqT request;
        std::promise<Result<ResT>> promise;
    };

    struct AtomicMetrics {
        std::atomic<std::uint64_t> submittedItems{0};
        std::atomic<std::uint64_t> completedItems{0};
        std::atomic<std::uint64_t> rejectedItems{0};
        std::atomic<std::uint64_t> batches{0};
        std::atomic<std::uint64_t> batchItems{0};
        std::atomic<std::uint64_t> maxBatchSize{0};
        std::atomic<std::uint64_t> queueWaitSamples{0};
        std::atomic<std::uint64_t> queueWaitTotalUs{0};
        std::atomic<std::uint64_t> queueWaitMaxUs{0};
        std::atomic<std::uint64_t> batchApplySamples{0};
        std::atomic<std::uint64_t> batchApplyTotalUs{0};
        std::atomic<std::uint64_t> batchApplyMaxUs{0};
        std::atomic<std::uint64_t> failedBatches{0};
        std::atomic<std::uint64_t> fallbackItems{0};
    };

    template <typename Rep, typename Period>
    static std::uint64_t elapsedMicros(std::chrono::duration<Rep, Period> duration) noexcept {
        const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(duration).count();
        return micros > 0 ? static_cast<std::uint64_t>(micros) : 0;
    }

    static void updateMaxRelaxed(std::atomic<std::uint64_t>& maximum,
                                 std::uint64_t value) noexcept {
        auto current = maximum.load(std::memory_order_relaxed);
        while (current < value &&
               !maximum.compare_exchange_weak(current, value, std::memory_order_relaxed)) {
        }
    }

    std::vector<QueueItem> takeBatch(std::unique_lock<std::mutex>& lock) {
        if (queue_.empty()) {
            return {};
        }
        const bool shouldCoalesce =
            !options_.adaptiveCoalescing || (queue_.size() > 1 || lastBatchSize_ > 1);
        if (shouldCoalesce && options_.maxDelay.count() > 0 &&
            queue_.size() < options_.maxBatchCount && !stopping_) {
            cv_.wait_for(lock, options_.maxDelay,
                         [&] { return stopping_ || queue_.size() >= options_.maxBatchCount; });
        }
        const auto count = std::min(options_.maxBatchCount, queue_.size());
        lastBatchSize_ = count;
        std::vector<QueueItem> items;
        items.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            items.push_back(std::move(queue_.front()));
            queue_.pop_front();
        }
        return items;
    }

    void run() {
        while (true) {
            std::vector<QueueItem> items;
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, [&] { return stopping_ || !queue_.empty(); });
                if (queue_.empty() && stopping_) {
                    break;
                }
                items = takeBatch(lock);
            }
            if (items.empty()) {
                continue;
            }

            const auto batchStartedAt = std::chrono::steady_clock::now();
            std::uint64_t queueWaitTotalUs = 0;
            std::uint64_t queueWaitMaxUs = 0;
            for (const auto& item : items) {
                const auto waitUs = elapsedMicros(batchStartedAt - item.enqueuedAt);
                queueWaitTotalUs += waitUs;
                queueWaitMaxUs = std::max(queueWaitMaxUs, waitUs);
            }
            const auto batchSize = static_cast<std::uint64_t>(items.size());
            metrics_.batches.fetch_add(1, std::memory_order_relaxed);
            metrics_.batchItems.fetch_add(batchSize, std::memory_order_relaxed);
            updateMaxRelaxed(metrics_.maxBatchSize, batchSize);
            metrics_.queueWaitSamples.fetch_add(batchSize, std::memory_order_relaxed);
            metrics_.queueWaitTotalUs.fetch_add(queueWaitTotalUs, std::memory_order_relaxed);
            updateMaxRelaxed(metrics_.queueWaitMaxUs, queueWaitMaxUs);

            std::vector<ReqT> requests;
            requests.reserve(items.size());
            for (auto& item : items) {
                requests.push_back(std::move(item.request));
            }
            const auto lastSequence = items.back().sequence;

            bool batchThrew = false;
            std::string exceptionMsg;
            BatchResultType result = Error{ErrorCode::InternalError, "uninitialized"};
            const auto applyStartedAt = std::chrono::steady_clock::now();
            try {
                result = commitBatch_(requests);
            } catch (const std::exception& ex) {
                batchThrew = true;
                exceptionMsg = ex.what();
                spdlog::error("[{}] batch commit threw: {}", options_.threadName, ex.what());
            } catch (...) {
                batchThrew = true;
                exceptionMsg = "batch commit threw unknown exception";
                spdlog::error("[{}] batch commit threw unknown exception", options_.threadName);
            }
            const auto applyUs = elapsedMicros(std::chrono::steady_clock::now() - applyStartedAt);
            metrics_.batchApplySamples.fetch_add(1, std::memory_order_relaxed);
            metrics_.batchApplyTotalUs.fetch_add(applyUs, std::memory_order_relaxed);
            updateMaxRelaxed(metrics_.batchApplyMaxUs, applyUs);
            if (batchThrew || !result) {
                metrics_.failedBatches.fetch_add(1, std::memory_order_relaxed);
            }

            if (!batchThrew && result) {
                if constexpr (kIsVoidResult) {
                    for (auto& item : items) {
                        item.promise.set_value(Result<void>{});
                    }
                } else {
                    const auto& outcomes = result.value();
                    for (std::size_t i = 0; i < items.size(); ++i) {
                        items[i].promise.set_value(i < outcomes.size()
                                                       ? Result<ResT>(outcomes[i])
                                                       : Result<ResT>(ErrorCode::InternalError));
                    }
                }
            } else if (!batchThrew && fallbackSingle_) {
                metrics_.fallbackItems.fetch_add(batchSize, std::memory_order_relaxed);
                for (std::size_t i = 0; i < items.size(); ++i) {
                    Result<ResT> single = Error{ErrorCode::InternalError, "uninitialized"};
                    try {
                        single = fallbackSingle_(requests[i]);
                    } catch (const std::exception& ex) {
                        single = Error{ErrorCode::InternalError, ex.what()};
                    } catch (...) {
                        single = Error{ErrorCode::InternalError, "fallback threw unknown error"};
                    }
                    items[i].promise.set_value(std::move(single));
                }
            } else {
                const Error err =
                    batchThrew ? Error{ErrorCode::InternalError, exceptionMsg} : result.error();
                for (auto& item : items) {
                    item.promise.set_value(Result<ResT>(err));
                }
            }

            metrics_.completedItems.fetch_add(batchSize, std::memory_order_relaxed);
            {
                std::lock_guard lock(mutex_);
                completedSequence_ = std::max(completedSequence_, lastSequence);
            }
            drainedCv_.notify_all();
        }

        std::deque<QueueItem> leftovers;
        {
            std::lock_guard lock(mutex_);
            leftovers.swap(queue_);
            if (!leftovers.empty()) {
                completedSequence_ = std::max(completedSequence_, leftovers.back().sequence);
            }
        }
        for (auto& item : leftovers) {
            item.promise.set_value(Result<ResT>(ErrorCode::InvalidState));
        }
        metrics_.completedItems.fetch_add(static_cast<std::uint64_t>(leftovers.size()),
                                          std::memory_order_relaxed);
        drainedCv_.notify_all();
    }

    Options options_;
    BatchCommitFn commitBatch_;
    SingleFallbackFn fallbackSingle_;

    std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable drainedCv_;
    std::deque<QueueItem> queue_;
    std::size_t lastBatchSize_{0};
    std::thread worker_;
    bool stopping_{false};
    bool accepting_{true};
    std::uint64_t nextSequence_{1};
    std::uint64_t completedSequence_{0};
    AtomicMetrics metrics_;
};

} // namespace yams::metadata
