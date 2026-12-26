// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <atomic>
#include <concepts>
#include <cstdint>
#include <type_traits>
#include <utility>
#include <variant>

namespace yams::core {

/// Classic C++20/23 overloaded visitor helper for exhaustive std::visit on state variants.
template <class... Ts> struct Overloaded : Ts... {
    using Ts::operator()...;
};
template <class... Ts> Overloaded(Ts...) -> Overloaded<Ts...>;

/// Concept for compact enum-based state machines stored in lock-free atomics.
template <typename E>
concept StateEnum = std::is_enum_v<E> && std::is_trivially_copyable_v<E> &&
                    sizeof(std::underlying_type_t<E>) <= sizeof(std::uint64_t);

/// Thin, zero-overhead atomic FSM wrapper over a scoped StateEnum.
/// Replaces ad-hoc clusters of `std::atomic<bool>` flags with explicit CAS transitions.
template <StateEnum E> class AtomicFsm {
public:
    constexpr explicit AtomicFsm(E initial) noexcept : state_(initial) {}

    AtomicFsm(const AtomicFsm&) = delete;
    AtomicFsm& operator=(const AtomicFsm&) = delete;

    [[nodiscard]] E load(std::memory_order order = std::memory_order_acquire) const noexcept {
        return state_.load(order);
    }

    void store(E next, std::memory_order order = std::memory_order_release) noexcept {
        state_.store(next, order);
    }

    [[nodiscard]] E exchange(E next, std::memory_order order = std::memory_order_acq_rel) noexcept {
        return state_.exchange(next, order);
    }

    /// Atomically transition from `expected` to `desired`. Returns true on success.
    [[nodiscard]] bool transition(E expected, E desired,
                                  std::memory_order success = std::memory_order_acq_rel,
                                  std::memory_order failure = std::memory_order_acquire) noexcept {
        return state_.compare_exchange_strong(expected, desired, success, failure);
    }

    /// Atomically transition from any state matching `pred(current)` to `desired`.
    /// Returns the prior state if transitioned, or std::nullopt otherwise.
    template <std::predicate<E> Pred>
    [[nodiscard]] bool
    transitionIf(Pred&& pred, E desired, E* priorOut = nullptr,
                 std::memory_order success = std::memory_order_acq_rel,
                 std::memory_order failure = std::memory_order_acquire) noexcept {
        E cur = state_.load(failure);
        while (pred(cur)) {
            if (state_.compare_exchange_weak(cur, desired, success, failure)) {
                if (priorOut != nullptr) {
                    *priorOut = cur;
                }
                return true;
            }
        }
        return false;
    }

private:
    std::atomic<E> state_;
};

} // namespace yams::core
