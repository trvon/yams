// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <mutex>

namespace yams::daemon {

/// Lock-free-read, RTT-gradient adaptive concurrency limiter (Gradient2 / Little's Law).
///
/// Designed for foreground daemon request lanes (search, grep, list):
/// - Hot admission path reads `effectiveLimit(hardCap)` via a single relaxed atomic load.
/// - Request completions accumulate lightweight atomic window stats and perform the EWMA /
///   gradient update at most once per window (`windowSamples` completions or `windowMs`) under a
///   non-blocking `try_lock`, avoiding hot-path mutex contention at 64+ concurrent clients.
/// - Probes upward additively only when concurrency is actively utilized (`maxInFlight >= 0.7 *
///   limit`) and latency remains near baseline (`gradient >= 0.9`).
/// - Backs off multiplicatively when queueing latency rises (`shortRtt > longRtt * tolerance`) or
///   admission/backend contention occurs, while always respecting `[minLimit, hardCap]`.
class AdaptiveConcurrencyLimiter {
public:
    struct Config {
        std::uint32_t initialLimit{8};
        std::uint32_t minLimit{2};
        std::uint32_t maxLimit{16};
        std::uint32_t windowSamples{16};
        std::uint32_t windowMs{50};
        double tolerance{1.50};
        double smoothing{0.25};
        double longRttAlpha{0.05};
        double shortRttAlpha{0.20};
    };

    struct Snapshot {
        std::uint32_t effectiveLimit{0};
        std::uint32_t minLimit{0};
        std::uint32_t maxLimit{0};
        double shortRttMs{0.0};
        double longRttMs{0.0};
        double gradient{1.0};
        std::uint64_t samples{0};
        std::uint64_t scaleUps{0};
        std::uint64_t scaleDowns{0};
    };

    explicit AdaptiveConcurrencyLimiter(Config cfg) noexcept
        : cfg_(sanitize(cfg)), limit_(static_cast<double>(cfg_.initialLimit)),
          effectiveLimit_(cfg_.initialLimit), lastWindowNs_(nowNs()) {}

    [[nodiscard]] std::uint32_t maxLimit() const noexcept { return cfg_.maxLimit; }
    [[nodiscard]] std::uint32_t minLimit() const noexcept { return cfg_.minLimit; }

    /// Fast-path effective concurrency cap clamped to `hardCap` (when `hardCap > 0`).
    [[nodiscard]] std::uint32_t effectiveLimit(std::uint32_t hardCap) const noexcept {
        const std::uint32_t current = effectiveLimit_.load(std::memory_order_relaxed);
        if (hardCap == 0) {
            return current;
        }
        const std::uint32_t floorVal = std::min(cfg_.minLimit, hardCap);
        return std::clamp(current, floorVal, hardCap);
    }

    /// Record a completed request's service RTT (`rttUs`) and observed in-flight count on this
    /// lane. Set `contention = true` on admission wait timeout or backend busy/lock contention.
    void recordSample(std::uint64_t rttUs, std::uint32_t observedInFlight, std::uint32_t hardCap,
                      bool contention = false) noexcept {
        const std::uint64_t clampedRttUs = std::max<std::uint64_t>(rttUs, 10ULL);
        windowRttSumUs_.fetch_add(clampedRttUs, std::memory_order_relaxed);
        const std::uint32_t count = windowCount_.fetch_add(1, std::memory_order_relaxed) + 1;
        totalSamples_.fetch_add(1, std::memory_order_relaxed);

        // Track peak concurrency reached during the window so idle/app-limited traffic does not
        // spuriously inflate the limit.
        std::uint32_t prevMax = windowMaxInFlight_.load(std::memory_order_relaxed);
        while (observedInFlight > prevMax &&
               !windowMaxInFlight_.compare_exchange_weak(prevMax, observedInFlight,
                                                         std::memory_order_relaxed,
                                                         std::memory_order_relaxed)) {
        }
        if (contention) {
            windowContention_.fetch_add(1, std::memory_order_relaxed);
        }

        const std::uint64_t now = nowNs();
        const std::uint64_t last = lastWindowNs_.load(std::memory_order_relaxed);
        const bool windowReady =
            contention || count >= cfg_.windowSamples ||
            (count >= 4 && now >= last &&
             (now - last) >= static_cast<std::uint64_t>(cfg_.windowMs) * 1'000'000ULL);
        if (!windowReady) {
            return;
        }

        std::unique_lock<std::mutex> lock(updateMutex_, std::try_to_lock);
        if (!lock.owns_lock()) {
            return;
        }

        const std::uint32_t n = windowCount_.exchange(0, std::memory_order_acq_rel);
        if (n == 0) {
            return;
        }
        const std::uint64_t rttSumUs = windowRttSumUs_.exchange(0, std::memory_order_acq_rel);
        const std::uint32_t peakInFlight =
            windowMaxInFlight_.exchange(0, std::memory_order_acq_rel);
        const std::uint32_t contentionEvents =
            windowContention_.exchange(0, std::memory_order_acq_rel);
        lastWindowNs_.store(now, std::memory_order_relaxed);

        const double avgRttUs = static_cast<double>(rttSumUs) / static_cast<double>(n);
        if (shortRttUs_ <= 0.0) {
            shortRttUs_ = avgRttUs;
            longRttUs_ = avgRttUs;
        } else {
            shortRttUs_ = shortRttUs_ * (1.0 - cfg_.shortRttAlpha) + avgRttUs * cfg_.shortRttAlpha;
            // Track unloaded baseline RTT while allowing slow upward drift if the workload shifts
            // permanently (prevents stale min-RTT lock-in on larger corpora).
            if (avgRttUs < longRttUs_) {
                longRttUs_ =
                    longRttUs_ * (1.0 - cfg_.shortRttAlpha) + avgRttUs * cfg_.shortRttAlpha;
            } else {
                longRttUs_ = longRttUs_ * (1.0 - cfg_.longRttAlpha) + avgRttUs * cfg_.longRttAlpha;
            }
        }

        const std::uint32_t upperBound =
            hardCap > 0 ? std::min(cfg_.maxLimit, hardCap) : cfg_.maxLimit;
        const std::uint32_t lowerBound = std::min(cfg_.minLimit, upperBound);
        const double prevLimit =
            std::clamp(limit_, static_cast<double>(lowerBound), static_cast<double>(upperBound));

        double gradient = 1.0;
        if (shortRttUs_ > 0.0 && longRttUs_ > 0.0) {
            gradient = std::clamp((longRttUs_ * cfg_.tolerance) / shortRttUs_, 0.5, 1.0);
        }
        if (contentionEvents > 0) {
            gradient = std::min(gradient, 0.75);
        }
        lastGradient_ = gradient;

        const double queueAllowance = std::max(1.0, std::sqrt(prevLimit));
        double targetLimit = prevLimit;

        if (contentionEvents > 0 || gradient < 0.90) {
            // Queueing / latency rise detected: shrink smoothly toward Little's Law equilibrium.
            targetLimit = prevLimit * gradient + queueAllowance * 0.25;
        } else if (static_cast<double>(peakInFlight) >= prevLimit * 0.70) {
            // Saturated current limit with healthy latency: probe upward additively.
            targetLimit = prevLimit + queueAllowance * 0.50;
        }

        const double nextLimit =
            std::clamp(prevLimit * (1.0 - cfg_.smoothing) + targetLimit * cfg_.smoothing,
                       static_cast<double>(lowerBound), static_cast<double>(upperBound));

        const auto prevRounded = static_cast<std::uint32_t>(std::lround(prevLimit));
        const auto nextRounded =
            std::clamp(static_cast<std::uint32_t>(std::lround(nextLimit)), lowerBound, upperBound);
        limit_ = nextLimit;
        effectiveLimit_.store(nextRounded, std::memory_order_relaxed);
        if (nextRounded > prevRounded) {
            scaleUps_.fetch_add(1, std::memory_order_relaxed);
        } else if (nextRounded < prevRounded) {
            scaleDowns_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] Snapshot snapshot() const noexcept {
        std::lock_guard<std::mutex> lock(updateMutex_);
        Snapshot s;
        s.effectiveLimit = effectiveLimit_.load(std::memory_order_relaxed);
        s.minLimit = cfg_.minLimit;
        s.maxLimit = cfg_.maxLimit;
        s.shortRttMs = shortRttUs_ / 1000.0;
        s.longRttMs = longRttUs_ / 1000.0;
        s.gradient = lastGradient_;
        s.samples = totalSamples_.load(std::memory_order_relaxed);
        s.scaleUps = scaleUps_.load(std::memory_order_relaxed);
        s.scaleDowns = scaleDowns_.load(std::memory_order_relaxed);
        return s;
    }

private:
    static Config sanitize(Config c) noexcept {
        c.minLimit = std::max<std::uint32_t>(1u, c.minLimit);
        c.maxLimit = std::max<std::uint32_t>(c.minLimit, c.maxLimit);
        c.initialLimit = std::clamp(c.initialLimit, c.minLimit, c.maxLimit);
        c.windowSamples = std::max<std::uint32_t>(4u, c.windowSamples);
        c.windowMs = std::max<std::uint32_t>(10u, c.windowMs);
        c.tolerance = std::clamp(c.tolerance, 1.0, 2.0);
        c.smoothing = std::clamp(c.smoothing, 0.05, 0.8);
        c.longRttAlpha = std::clamp(c.longRttAlpha, 0.005, 0.2);
        c.shortRttAlpha = std::clamp(c.shortRttAlpha, 0.05, 0.5);
        return c;
    }

    static std::uint64_t nowNs() noexcept {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                              std::chrono::steady_clock::now().time_since_epoch())
                                              .count());
    }

    const Config cfg_;
    mutable std::mutex updateMutex_;
    double limit_{8.0};
    double shortRttUs_{0.0};
    double longRttUs_{0.0};
    double lastGradient_{1.0};

#if defined(__APPLE__) && defined(__aarch64__)
    static constexpr std::size_t kCacheLine = 128;
#else
    static constexpr std::size_t kCacheLine = 64;
#endif
    alignas(kCacheLine) std::atomic<std::uint32_t> effectiveLimit_{8};
    alignas(kCacheLine) std::atomic<std::uint32_t> windowCount_{0};
    std::atomic<std::uint64_t> windowRttSumUs_{0};
    std::atomic<std::uint32_t> windowMaxInFlight_{0};
    std::atomic<std::uint32_t> windowContention_{0};
    std::atomic<std::uint64_t> lastWindowNs_{0};
    std::atomic<std::uint64_t> totalSamples_{0};
    std::atomic<std::uint64_t> scaleUps_{0};
    std::atomic<std::uint64_t> scaleDowns_{0};
};

} // namespace yams::daemon
