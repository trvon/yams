// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::daemon {

/// Thread-safe RAII watchdog tracker for in-flight embedding inference sub-batches.
///
/// Tracks started/completed counts, last/max durations, slow-batch warning counts,
/// and oldest currently active sub-batch age. Every `ScopedBatch` is guaranteed to
/// finalize on scope exit even under exceptions or early returns.
class InferBatchTracker {
public:
    using Clock = std::chrono::steady_clock;
    using SlowCallback = std::function<void(std::uint64_t durMs, const char* outcome)>;

    class ScopedBatch {
    public:
        ScopedBatch(InferBatchTracker& tracker, std::uint64_t warnThresholdMs,
                    SlowCallback onSlow = {})
            : tracker_(&tracker), startedAt_(Clock::now()), token_(tracker.begin(startedAt_)),
              warnThresholdMs_(warnThresholdMs), onSlow_(std::move(onSlow)) {}

        ~ScopedBatch() {
            if (tracker_) {
                (void)finish("exit");
            }
        }

        ScopedBatch(const ScopedBatch&) = delete;
        ScopedBatch& operator=(const ScopedBatch&) = delete;

        [[nodiscard]] Clock::time_point startedAt() const noexcept { return startedAt_; }

        std::uint64_t finish(const char* outcome) {
            if (!tracker_) {
                return lastDurMs_;
            }
            auto* t = std::exchange(tracker_, nullptr);
            lastDurMs_ = t->end(token_, startedAt_, warnThresholdMs_, outcome, onSlow_);
            return lastDurMs_;
        }

    private:
        InferBatchTracker* tracker_{nullptr};
        Clock::time_point startedAt_{};
        std::uint64_t token_{0};
        std::uint64_t warnThresholdMs_{0};
        SlowCallback onSlow_;
        std::uint64_t lastDurMs_{0};
    };

    void clearActive() {
        std::lock_guard<std::mutex> lock(mutex_);
        active_.clear();
    }

    [[nodiscard]] ScopedBatch track(std::uint64_t warnThresholdMs, SlowCallback onSlow = {}) {
        return ScopedBatch(*this, warnThresholdMs, std::move(onSlow));
    }

    [[nodiscard]] std::size_t activeCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return active_.size();
    }

    [[nodiscard]] std::uint64_t startedCount() const noexcept {
        return started_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t completedCount() const noexcept {
        return completed_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t lastDurationMs() const noexcept {
        return lastDurationMs_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t maxDurationMs() const noexcept {
        return maxDurationMs_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t warnCount() const noexcept {
        return warnCount_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::uint64_t oldestActiveMs() const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (active_.empty()) {
            return 0;
        }
        const auto now = Clock::now();
        auto oldest = now;
        for (const auto& [_, started] : active_) {
            if (started < oldest) {
                oldest = started;
            }
        }
        return static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(now - oldest).count());
    }

private:
    std::uint64_t begin(Clock::time_point startedAt) {
        const std::uint64_t token = tokenCounter_.fetch_add(1, std::memory_order_relaxed) + 1;
        started_.fetch_add(1, std::memory_order_relaxed);
        std::lock_guard<std::mutex> lock(mutex_);
        active_[token] = startedAt;
        return token;
    }

    std::uint64_t end(std::uint64_t token, Clock::time_point startedAt,
                      std::uint64_t warnThresholdMs, const char* outcome,
                      const SlowCallback& onSlow) {
        const auto durMs = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - startedAt)
                .count());
        lastDurationMs_.store(durMs, std::memory_order_relaxed);
        std::uint64_t prevMax = maxDurationMs_.load(std::memory_order_relaxed);
        while (durMs > prevMax &&
               !maxDurationMs_.compare_exchange_weak(prevMax, durMs, std::memory_order_relaxed)) {
        }
        completed_.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            active_.erase(token);
        }
        if (warnThresholdMs > 0 && durMs >= warnThresholdMs) {
            warnCount_.fetch_add(1, std::memory_order_relaxed);
            if (onSlow) {
                onSlow(durMs, outcome);
            }
        }
        return durMs;
    }

    std::atomic<std::uint64_t> tokenCounter_{0};
    std::atomic<std::uint64_t> started_{0};
    std::atomic<std::uint64_t> completed_{0};
    std::atomic<std::uint64_t> lastDurationMs_{0};
    std::atomic<std::uint64_t> maxDurationMs_{0};
    std::atomic<std::uint64_t> warnCount_{0};
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, Clock::time_point> active_;
};

/// C++20/23 typed stage pipeline for dynamically extensible embedding execution stages.
template <typename CtxT>
requires std::is_object_v<CtxT>
class EmbedStagePipeline {
public:
    using StageFn = std::function<bool(CtxT&)>;
    using TimingFn = std::function<void(std::string_view, std::chrono::steady_clock::time_point)>;

    struct Stage {
        std::string name;
        int priority{0};
        bool enabled{true};
        StageFn run;
    };

    void upsert(Stage stage) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = std::find_if(stages_.begin(), stages_.end(),
                                     [&](const Stage& s) { return s.name == stage.name; });
        if (it != stages_.end()) {
            *it = std::move(stage);
        } else {
            stages_.push_back(std::move(stage));
        }
        std::stable_sort(stages_.begin(), stages_.end(),
                         [](const Stage& a, const Stage& b) { return a.priority > b.priority; });
    }

    bool setEnabled(std::string_view name, bool enabled) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = std::find_if(stages_.begin(), stages_.end(),
                                     [&](const Stage& s) { return s.name == name; });
        if (it == stages_.end()) {
            return false;
        }
        it->enabled = enabled;
        return true;
    }

    /// Runs all enabled stages in descending priority order; stops if any stage returns false.
    bool execute(CtxT& ctx, const TimingFn& onTiming = {}) const {
        std::vector<Stage> snapshot;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            snapshot = stages_;
        }
        for (const auto& stage : snapshot) {
            if (!stage.enabled || !stage.run) {
                continue;
            }
            const auto t0 = std::chrono::steady_clock::now();
            const bool ok = stage.run(ctx);
            if (onTiming) {
                onTiming(stage.name, t0);
            }
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stages_.size();
    }

private:
    mutable std::mutex mutex_;
    std::vector<Stage> stages_;
};

} // namespace yams::daemon
