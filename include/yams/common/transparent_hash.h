// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace yams::common {

/**
 * @brief Transparent hasher for string-keyed unordered containers.
 *
 * Enables heterogeneous lookup (`find`, `contains`, `count`, `equal_range`) with
 * `std::string_view` and `const char*` without constructing a temporary `std::string`.
 */
struct TransparentStringHash {
    using is_transparent = void;

    [[nodiscard]] std::size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }

    [[nodiscard]] std::size_t operator()(const std::string& s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }

    [[nodiscard]] std::size_t operator()(const char* s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};

using TransparentStringEqual = std::equal_to<>;

template <typename V, typename Alloc = std::allocator<std::pair<const std::string, V>>>
using StringHashMap =
    std::unordered_map<std::string, V, TransparentStringHash, TransparentStringEqual, Alloc>;

using StringHashSet =
    std::unordered_set<std::string, TransparentStringHash, TransparentStringEqual>;

template <typename V, typename Alloc = std::allocator<std::pair<const std::string, V>>>
using OrderedStringMap = std::map<std::string, V, std::less<>, Alloc>;

using OrderedStringSet = std::set<std::string, std::less<>>;

} // namespace yams::common
