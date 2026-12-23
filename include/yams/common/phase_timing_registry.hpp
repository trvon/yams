// SPDX-License-Identifier: GPL-3.0-or-later
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace yams::common {

inline void updateMaxRelaxed(std::atomic<std::uint64_t>& target, std::uint64_t value) noexcept {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

template <std::size_t N> class AtomicMetricRegistry {
public:
    struct Slot {
        std::atomic<std::uint64_t> calls{0};
        std::atomic<std::uint64_t> total{0};
        std::atomic<std::uint64_t> max{0};
        std::atomic<std::uint64_t> totalMs{0};
        std::atomic<std::uint64_t> maxMs{0};
    };

    explicit constexpr AtomicMetricRegistry(std::array<std::string_view, N> names) noexcept
        : names_(names) {}

    void recordValue(std::string_view name, std::uint64_t value) noexcept {
        if (const auto idx = indexOf(name)) {
            auto& s = slots_[*idx];
            s.calls.fetch_add(1, std::memory_order_relaxed);
            s.total.fetch_add(value, std::memory_order_relaxed);
            updateMaxRelaxed(s.max, value);
        }
    }

    void recordTiming(std::string_view name, std::chrono::steady_clock::time_point start) noexcept {
        if (const auto idx = indexOf(name)) {
            const auto elapsed = std::chrono::steady_clock::now() - start;
            const auto us = static_cast<std::uint64_t>(std::max<std::int64_t>(
                0, std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count()));
            const auto ms = static_cast<std::uint64_t>(std::max<std::int64_t>(
                0, std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()));
            auto& s = slots_[*idx];
            s.calls.fetch_add(1, std::memory_order_relaxed);
            s.total.fetch_add(us, std::memory_order_relaxed);
            updateMaxRelaxed(s.max, us);
            s.totalMs.fetch_add(ms, std::memory_order_relaxed);
            updateMaxRelaxed(s.maxMs, ms);
        }
    }

    void reset() noexcept {
        for (auto& s : slots_) {
            s.calls.store(0, std::memory_order_relaxed);
            s.total.store(0, std::memory_order_relaxed);
            s.max.store(0, std::memory_order_relaxed);
            s.totalMs.store(0, std::memory_order_relaxed);
            s.maxMs.store(0, std::memory_order_relaxed);
        }
    }

    template <typename OutT> [[nodiscard]] std::unordered_map<std::string, OutT> snapshot() const {
        std::unordered_map<std::string, OutT> out;
        out.reserve(N);
        for (std::size_t i = 0; i < N; ++i) {
            const auto& s = slots_[i];
            if constexpr (requires { OutT{}.totalMs; }) {
                out.emplace(std::string(names_[i]), OutT{s.calls.load(std::memory_order_relaxed),
                                                         s.totalMs.load(std::memory_order_relaxed),
                                                         s.maxMs.load(std::memory_order_relaxed),
                                                         s.total.load(std::memory_order_relaxed),
                                                         s.max.load(std::memory_order_relaxed)});
            } else {
                out.emplace(std::string(names_[i]), OutT{s.calls.load(std::memory_order_relaxed),
                                                         s.total.load(std::memory_order_relaxed),
                                                         s.max.load(std::memory_order_relaxed)});
            }
        }
        return out;
    }

private:
    [[nodiscard]] std::optional<std::size_t> indexOf(std::string_view name) const noexcept {
        for (std::size_t i = 0; i < N; ++i) {
            if (names_[i] == name) {
                return i;
            }
        }
        return std::nullopt;
    }

    std::array<std::string_view, N> names_;
    std::array<Slot, N> slots_{};
};

} // namespace yams::common
