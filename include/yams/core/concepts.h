#pragma once

#include <concepts>
#include <cstddef>
#include <filesystem>
#include <type_traits>

namespace yams {

// Core concepts used throughout the project

// Concept for data that exposes contiguous storage (data()+size()) so we can
// safely construct a byte span in C++20 (std::span does NOT yet provide CTAD
// from arbitrary containers before C++23).
template <typename T>
concept ByteSpanConvertible = requires(const T& t) {
    { t.data() } -> std::convertible_to<const void*>; // contiguous base pointer
    { t.size() } -> std::convertible_to<std::size_t>; // element count
};

// Concept for hashable data types
template <typename T>
concept HashableData = ByteSpanConvertible<T> || std::is_same_v<T, std::filesystem::path>;

} // namespace yams
