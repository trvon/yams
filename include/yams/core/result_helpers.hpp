// Copyright (c) 2025-2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

/**
 * @file result_helpers.hpp
 * @brief Error handling macros and combinators for Result<T>.
 *
 * Provides TRY macros (`YAMS_TRY`, `YAMS_TRY_ASSIGN`, `YAMS_TRY_UNWRAP`),
 * monadic-style combinators (`transform`, `and_then`, `or_else`, `value_or`,
 * `to_optional`, `from_optional`, `combine`), and `ScopeGuard` / `scope_exit`.
 */

#include <yams/core/cpp23_features.hpp>
#include <yams/core/types.h>

#include <optional>
#include <tuple>
#include <utility>

namespace yams {

// ============================================================================
// TRY Macros - Early return on error
// ============================================================================

/**
 * @def YAMS_TRY(expr)
 * @brief Evaluate expression and return early if it's an error.
 */
#define YAMS_TRY(expr)                                                                             \
    do {                                                                                           \
        auto _yams_try_result = (expr);                                                            \
        if (!_yams_try_result.has_value()) {                                                       \
            return _yams_try_result.error();                                                       \
        }                                                                                          \
    } while (0)

/**
 * @def YAMS_TRY_ASSIGN(var, expr)
 * @brief Evaluate expression, assign value to var, or return error.
 */
#define YAMS_TRY_ASSIGN(var, expr)                                                                 \
    do {                                                                                           \
        auto _yams_try_r = (expr);                                                                 \
        if (!_yams_try_r.has_value()) {                                                            \
            return _yams_try_r.error();                                                            \
        }                                                                                          \
        var = std::move(_yams_try_r).value();                                                      \
    } while (0)

/**
 * @def YAMS_TRY_UNWRAP(var, expr)
 * @brief Declare and initialize variable from Result, returning error if failed.
 */
#define YAMS_TRY_UNWRAP(var, expr)                                                                 \
    auto _yams_res_##var = (expr);                                                                 \
    if (!_yams_res_##var.has_value()) {                                                            \
        return _yams_res_##var.error();                                                            \
    }                                                                                              \
    auto var = std::move(_yams_res_##var).value()

// ============================================================================
// Result Transformation Helpers
// ============================================================================

template <typename T, typename Func>
auto transform(Result<T>&& result, Func&& func) -> Result<decltype(func(std::declval<T>()))> {
    if (!result.has_value()) {
        return result.error();
    }
    return func(std::move(result).value());
}

template <typename T, typename Func>
auto transform(const Result<T>& result, Func&& func) -> Result<decltype(func(std::declval<T>()))> {
    if (!result.has_value()) {
        return result.error();
    }
    return func(result.value());
}

template <typename T, typename Func>
auto and_then(Result<T>&& result, Func&& func) -> decltype(func(std::declval<T>())) {
    if (!result.has_value()) {
        return result.error();
    }
    return func(std::move(result).value());
}

template <typename T, typename Func>
auto and_then(Result<T>& result, Func&& func) -> decltype(func(std::declval<T&>())) {
    if (!result.has_value()) {
        return result.error();
    }
    return func(result.value());
}

template <typename T, typename Handler> T or_else(Result<T>&& result, Handler&& handler) {
    if (result.has_value()) {
        return std::move(result).value();
    }
    return handler(result.error());
}

template <typename T, typename Handler> T or_else(const Result<T>& result, Handler&& handler) {
    if (result.has_value()) {
        return result.value();
    }
    return handler(result.error());
}

template <typename T> T value_or(Result<T>&& result, T defaultValue) {
    if (result.has_value()) {
        return std::move(result).value();
    }
    return std::move(defaultValue);
}

template <typename T> T value_or(const Result<T>& result, const T& defaultValue) {
    if (result.has_value()) {
        return result.value();
    }
    return defaultValue;
}

// ============================================================================
// Optional/Result Conversion
// ============================================================================

template <typename T> std::optional<T> to_optional(Result<T>&& result) {
    if (result.has_value()) {
        return std::move(result).value();
    }
    return std::nullopt;
}

template <typename T> std::optional<T> to_optional(const Result<T>& result) {
    if (result.has_value()) {
        return result.value();
    }
    return std::nullopt;
}

template <typename T>
Result<T> from_optional(std::optional<T>&& opt, const Error& error = Error{ErrorCode::NotFound}) {
    if (opt.has_value()) {
        return std::move(opt).value();
    }
    return error;
}

template <typename T>
Result<T> from_optional(const std::optional<T>& opt,
                        const Error& error = Error{ErrorCode::NotFound}) {
    if (opt.has_value()) {
        return opt.value();
    }
    return error;
}

// ============================================================================
// Result Combination
// ============================================================================

template <typename... Ts> Result<std::tuple<Ts...>> combine(Result<Ts>&&... results) {
    std::optional<Error> firstError;
    ((results.has_value() || firstError ? void() : firstError = results.error()), ...);

    if (firstError) {
        return *firstError;
    }

    return std::make_tuple(std::move(results).value()...);
}

// ============================================================================
// Scope Guard for RAII-style cleanup
// ============================================================================

template <typename Func> class ScopeGuard {
public:
    explicit ScopeGuard(Func func) : func_(std::move(func)) {}

    ~ScopeGuard() {
        if (active_) {
            func_();
        }
    }

    // Move-only
    ScopeGuard(ScopeGuard&& other) noexcept
        : func_(std::move(other.func_)), active_(other.active_) {
        other.active_ = false;
    }
    ScopeGuard& operator=(ScopeGuard&&) = delete;
    ScopeGuard(const ScopeGuard&) = delete;
    ScopeGuard& operator=(const ScopeGuard&) = delete;

    void dismiss() noexcept { active_ = false; }

private:
    Func func_;
    bool active_ = true;
};

template <typename Func> ScopeGuard<Func> scope_exit(Func func) {
    return ScopeGuard<Func>(std::move(func));
}

} // namespace yams
