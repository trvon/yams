// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

// Included first, before any standard header, so the gates see only what the header
// itself pulls in. A gate that reads a __cpp_lib_* macro without <version> fails the
// agreement checks below.
#include <yams/core/cpp23_features.hpp>

#include <yams/common/transparent_hash.h>
#include <yams/core/result_helpers.hpp>
#include <yams/core/types.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>
#include <version>
#include <catch2/catch_test_macros.hpp>

#if YAMS_HAS_EXPECTED
#include <expected>
#endif
#if YAMS_HAS_FLAT_MAP
#include <flat_map>
#endif
#if YAMS_HAS_MOVE_ONLY_FUNCTION
#include <functional>
#include <memory>
#endif
#if YAMS_HAS_RANGES
#include <ranges>
#endif
#if YAMS_HAS_REFLECTION
#include <meta>
#endif

using namespace yams::features;

namespace {

// Expected gate values, computed here from the compiler's own feature-test macros.
#if defined(__cpp_lib_constexpr_vector) && __cpp_lib_constexpr_vector >= 201907L
constexpr bool kStdConstexprVector = true;
#else
constexpr bool kStdConstexprVector = false;
#endif
#if defined(__cpp_lib_constexpr_string) && __cpp_lib_constexpr_string >= 201907L
constexpr bool kStdConstexprString = true;
#else
constexpr bool kStdConstexprString = false;
#endif
#if defined(__cpp_lib_ranges) && __cpp_lib_ranges >= 201911L
constexpr bool kStdRanges = true;
#else
constexpr bool kStdRanges = false;
#endif
#if defined(__cpp_lib_constexpr_algorithms) && __cpp_lib_constexpr_algorithms >= 201806L
constexpr bool kStdConstexprAlgorithms = true;
#else
constexpr bool kStdConstexprAlgorithms = false;
#endif
#if defined(__has_cpp_attribute) && __has_cpp_attribute(likely) >= 201803L
constexpr bool kStdLikely = true;
#else
constexpr bool kStdLikely = false;
#endif
#if defined(__cpp_lib_atomic_shared_ptr) && __cpp_lib_atomic_shared_ptr >= 201711L
constexpr bool kStdAtomicSharedPtr = true;
#else
constexpr bool kStdAtomicSharedPtr = false;
#endif
#if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202202L
constexpr bool kStdExpected = true;
#else
constexpr bool kStdExpected = false;
#endif
#if defined(__cpp_lib_string_contains) && __cpp_lib_string_contains >= 202011L
constexpr bool kStdStringContains = true;
#else
constexpr bool kStdStringContains = false;
#endif
#if defined(__cpp_lib_flat_map) && __cpp_lib_flat_map >= 202207L
constexpr bool kStdFlatMap = true;
#else
constexpr bool kStdFlatMap = false;
#endif
#if defined(__cpp_lib_move_only_function) && __cpp_lib_move_only_function >= 202110L
constexpr bool kStdMoveOnlyFunction = true;
#else
constexpr bool kStdMoveOnlyFunction = false;
#endif
#if defined(__cpp_lib_byteswap) && __cpp_lib_byteswap >= 202110L
constexpr bool kStdByteswap = true;
#else
constexpr bool kStdByteswap = false;
#endif
#if defined(__cpp_lib_to_underlying) && __cpp_lib_to_underlying >= 202102L
constexpr bool kStdToUnderlying = true;
#else
constexpr bool kStdToUnderlying = false;
#endif
#if defined(__cpp_lib_unreachable) && __cpp_lib_unreachable >= 202202L
constexpr bool kStdUnreachable = true;
#else
constexpr bool kStdUnreachable = false;
#endif
#if defined(__cpp_impl_reflection) && __cpp_impl_reflection >= 202506L &&                          \
    defined(__cpp_lib_reflection) && __cpp_lib_reflection >= 202506L
constexpr bool kStdReflection = true;
#else
constexpr bool kStdReflection = false;
#endif

YAMS_CONSTEXPR_IF_SUPPORTED int answer() {
    return 42;
}

} // namespace

TEST_CASE("Feature gates agree with compiler feature-test macros", "[core][cpp23]") {
    STATIC_REQUIRE(FeatureInfo::has_constexpr_vector == kStdConstexprVector);
    STATIC_REQUIRE(FeatureInfo::has_constexpr_string == kStdConstexprString);
    STATIC_REQUIRE(FeatureInfo::has_constexpr_containers ==
                   (kStdConstexprVector && kStdConstexprString));
    STATIC_REQUIRE(FeatureInfo::has_ranges == kStdRanges);
    STATIC_REQUIRE(FeatureInfo::has_constexpr_algorithms == kStdConstexprAlgorithms);
    STATIC_REQUIRE(FeatureInfo::has_likely_unlikely == kStdLikely);
    STATIC_REQUIRE(FeatureInfo::has_atomic_shared_ptr == kStdAtomicSharedPtr);
    STATIC_REQUIRE(FeatureInfo::has_expected == kStdExpected);
    STATIC_REQUIRE(FeatureInfo::has_string_contains == kStdStringContains);
    STATIC_REQUIRE(FeatureInfo::has_flat_map == kStdFlatMap);
    STATIC_REQUIRE(FeatureInfo::has_move_only_function == kStdMoveOnlyFunction);
    STATIC_REQUIRE(FeatureInfo::has_byteswap == kStdByteswap);
    STATIC_REQUIRE(FeatureInfo::has_to_underlying == kStdToUnderlying);
    STATIC_REQUIRE(FeatureInfo::has_unreachable == kStdUnreachable);
    STATIC_REQUIRE(FeatureInfo::has_reflection == kStdReflection);
}

TEST_CASE("Gates match what every supported toolchain provides", "[core][cpp23]") {
    // C++20 floor: GCC 12+/libstdc++, Clang 18+, Apple Clang 17+, MSVC 19.4x+.
    STATIC_REQUIRE(YAMS_HAS_CONSTEXPR_CONTAINERS == 1);
    STATIC_REQUIRE(YAMS_HAS_RANGES == 1);
    STATIC_REQUIRE(YAMS_HAS_CONSTEXPR_ALGORITHMS == 1);
    STATIC_REQUIRE(YAMS_HAS_LIKELY_UNLIKELY == 1);
    STATIC_REQUIRE(YAMS_CPP_VERSION >= 202002L);
}

TEST_CASE("Enabled gates expose a usable feature", "[core][cpp23]") {
#if YAMS_HAS_EXPECTED
    std::expected<int, std::string> ok{7};
    std::expected<int, std::string> err{std::unexpected(std::string{"bad"})};
    CHECK(ok.value() == 7);
    CHECK_FALSE(err.has_value());
#endif
#if YAMS_HAS_FLAT_MAP
    std::flat_map<int, int> fm;
    fm[2] = 20;
    fm[1] = 10;
    CHECK(fm.begin()->first == 1);
#endif
#if YAMS_HAS_MOVE_ONLY_FUNCTION
    auto owned = std::make_unique<int>(5);
    std::move_only_function<int()> fn = [p = std::move(owned)] { return *p; };
    CHECK(fn() == 5);
#endif
#if YAMS_HAS_RANGES
    std::vector<int> v{1, 2, 3, 4};
    auto evens = v | std::views::filter([](int x) { return x % 2 == 0; });
    CHECK(std::ranges::distance(evens) == 2);
#endif
#if YAMS_HAS_REFLECTION
    STATIC_REQUIRE(std::meta::is_type(^^int));
#endif
#if YAMS_HAS_LIKELY_UNLIKELY
    int branch = 0;
    if (FeatureInfo::cpp_version > 0) [[likely]] {
        branch = 1;
    }
    CHECK(branch == 1);

    AtomicSharedPtr<int> atomicPtr{std::make_shared<int>(10)};
    auto loaded = atomicPtr.load(std::memory_order_acquire);
    REQUIRE(loaded != nullptr);
    CHECK(*loaded == 10);
    auto prev = atomicPtr.exchange(std::make_shared<int>(20), std::memory_order_acq_rel);
    REQUIRE(prev != nullptr);
    CHECK(*prev == 10);
    atomicPtr.store(std::make_shared<int>(30), std::memory_order_release);
    auto updated = atomicPtr.load(std::memory_order_acquire);
    REQUIRE(updated != nullptr);
    CHECK(*updated == 30);
#endif
}

TEST_CASE("Compiler info and summary are defined", "[core][cpp23]") {
    REQUIRE(FeatureInfo::compiler_name != nullptr);
    REQUIRE(FeatureInfo::compiler_version > 0);
    REQUIRE(FeatureInfo::cpp_version >= 202002L);

    const std::string summary = get_feature_summary();
    if (FeatureInfo::cpp_version > 202302L) {
        CHECK(summary == "C++26");
    } else if (FeatureInfo::cpp_version > 202002L) {
        CHECK(summary == "C++23");
    } else {
        CHECK(summary == "C++20");
    }
}

TEST_CASE("String helpers", "[core][cpp23]") {
    const std::string path = "docs/notes.md";
    CHECK(string_contains(path, "notes"));
    CHECK_FALSE(string_contains(path, "absent"));
    CHECK(string_starts_with(path, "docs/"));
    CHECK(string_ends_with(path, ".md"));
    CHECK_FALSE(string_ends_with(path, "docs/notes.md.bak"));
    STATIC_REQUIRE(string_contains(std::string_view{"abc"}, "b"));
}

TEST_CASE("YAMS_CONSTEXPR_IF_SUPPORTED expands", "[core][cpp23]") {
    REQUIRE(answer() == 42);
#if YAMS_HAS_CONSTEXPR_CONTAINERS
    STATIC_REQUIRE(answer() == 42);
#endif
}

#if YAMS_HAS_CONSTEXPR_CONTAINERS
TEST_CASE("Constexpr vector and string evaluate at compile time", "[core][cpp23][constexpr]") {
    constexpr auto vecSum = [] {
        std::vector<int> v{1, 2, 3};
        int sum = 0;
        for (int x : v) {
            sum += x;
        }
        return sum;
    }();
    constexpr auto strLen = [] {
        std::string s = "hello";
        s += " world";
        return s.size();
    }();
    STATIC_REQUIRE(vecSum == 6);
    STATIC_REQUIRE(strLen == 11);
}
#endif

TEST_CASE("Deprecation macro compiles", "[core][cpp23]") {
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
#elif defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#elif defined(_MSC_VER)
#pragma warning(push)
#pragma warning(disable : 4996)
#endif
    YAMS_CPP23_DEPRECATED("test message")
    auto old_function = []() { return 42; };
    REQUIRE(old_function() == 42);
#if defined(__clang__)
#pragma clang diagnostic pop
#elif defined(__GNUC__)
#pragma GCC diagnostic pop
#elif defined(_MSC_VER)
#pragma warning(pop)
#endif
}

TEST_CASE("byteswap handles 1, 2, 4, and 8 byte integers at compile time and runtime",
          "[core][cpp23][byteswap]") {
    STATIC_REQUIRE(byteswap(std::uint8_t{0xABu}) == std::uint8_t{0xABu});
    STATIC_REQUIRE(byteswap(std::uint16_t{0x1234u}) == std::uint16_t{0x3412u});
    STATIC_REQUIRE(byteswap(std::uint32_t{0x12345678u}) == std::uint32_t{0x78563412u});
    STATIC_REQUIRE(byteswap(std::uint64_t{0x0123456789ABCDEFull}) ==
                   std::uint64_t{0xEFCDAB8967452301ull});
    STATIC_REQUIRE(byteswap(std::int16_t{0x0102}) == std::int16_t{0x0201});
    STATIC_REQUIRE(byteswap(std::int32_t{0x01020304}) == std::int32_t{0x04030201});

    volatile std::uint32_t magic = 0x59414D53u; // "YAMS"
    const std::uint32_t swapped = byteswap(static_cast<std::uint32_t>(magic));
    CHECK(swapped == 0x534D4159u);
    CHECK(byteswap(swapped) == 0x59414D53u);

    volatile std::uint64_t wide = 0x1122334455667788ull;
    const std::uint64_t swappedWide = byteswap(static_cast<std::uint64_t>(wide));
    CHECK(swappedWide == 0x8877665544332211ull);
    CHECK(byteswap(swappedWide) == 0x1122334455667788ull);
}

TEST_CASE("to_underlying converts scoped and unscoped enums with exact underlying type",
          "[core][cpp23][to_underlying]") {
    enum class SmallEnum : std::uint8_t { Zero = 0, Seven = 7, Max = 255 };
    enum class SignedEnum : std::int16_t { Neg = -42, Pos = 19 };
    enum UnscopedEnum : std::uint32_t { UnscopedVal = 99u };

    STATIC_REQUIRE(std::is_same_v<decltype(to_underlying(SmallEnum::Seven)), std::uint8_t>);
    STATIC_REQUIRE(std::is_same_v<decltype(to_underlying(SignedEnum::Neg)), std::int16_t>);
    STATIC_REQUIRE(std::is_same_v<decltype(to_underlying(UnscopedVal)), std::uint32_t>);

    STATIC_REQUIRE(to_underlying(SmallEnum::Zero) == 0u);
    STATIC_REQUIRE(to_underlying(SmallEnum::Seven) == 7u);
    STATIC_REQUIRE(to_underlying(SmallEnum::Max) == 255u);
    STATIC_REQUIRE(to_underlying(SignedEnum::Neg) == -42);
    STATIC_REQUIRE(to_underlying(SignedEnum::Pos) == 19);
    STATIC_REQUIRE(to_underlying(UnscopedVal) == 99u);
}

TEST_CASE("unreachable satisfies noreturn control flow", "[core][cpp23][unreachable]") {
    enum class BinaryChoice { A, B };
    auto classify = [](BinaryChoice choice) -> int {
        switch (choice) {
            case BinaryChoice::A:
                return 1;
            case BinaryChoice::B:
                return 2;
        }
        unreachable();
    };
    CHECK(classify(BinaryChoice::A) == 1);
    CHECK(classify(BinaryChoice::B) == 2);
}

TEST_CASE("TransparentStringHash supports heterogeneous lookups", "[core][transparent_hash]") {
    using yams::common::OrderedStringMap;
    using yams::common::OrderedStringSet;
    using yams::common::StringHashMap;
    using yams::common::StringHashSet;
    using yams::common::TransparentStringHash;

    const std::string full = "prefix:tool_name:suffix";
    const std::string_view slice = std::string_view(full).substr(7, 9); // "tool_name" (non-NUL)
    const std::string owned = "tool_name";
    constexpr const char* literal = "tool_name";

    TransparentStringHash hasher;
    CHECK(hasher(slice) == hasher(owned));
    CHECK(hasher(slice) == hasher(literal));
    CHECK(hasher(owned) == hasher(literal));

    StringHashMap<int> map;
    map.emplace("tool_name", 42);
    map.emplace("other", 7);

    CHECK(map.contains(slice));
    CHECK(map.contains(literal));
    CHECK_FALSE(map.contains(std::string_view{"missing"}));

    const auto it = map.find(slice);
    REQUIRE(it != map.end());
    CHECK(it->second == 42);

    const auto litIt = map.find("other");
    REQUIRE(litIt != map.end());
    CHECK(litIt->second == 7);

    StringHashSet set;
    set.emplace("tool_name");
    CHECK(set.contains(slice));
    CHECK(set.contains(literal));
    CHECK_FALSE(set.contains(std::string_view{"absent"}));

    OrderedStringMap<int> ordered;
    ordered.emplace("tool_name", 99);
    ordered.emplace("alpha", 1);
    CHECK(ordered.begin()->first == "alpha");
    CHECK(ordered.find(slice) != ordered.end());
    CHECK(ordered.find(slice)->second == 99);
    CHECK(ordered.contains(literal));

    OrderedStringSet orderedSet;
    orderedSet.emplace("tool_name");
    CHECK(orderedSet.contains(slice));
    CHECK(orderedSet.contains(literal));
}

TEST_CASE("Result::value_or returns value or converted default", "[core][result]") {
    yams::Result<std::string> ok{std::string{"hello"}};
    yams::Result<std::string> err{yams::Error{yams::ErrorCode::NotFound, "missing"}};

    CHECK(ok.value_or("fallback") == "hello");
    CHECK(err.value_or("fallback") == "fallback");

    // Rvalue overload supports move-only types without copying
    yams::Result<std::unique_ptr<int>> okPtr{std::make_unique<int>(17)};
    yams::Result<std::unique_ptr<int>> errPtr{yams::Error{yams::ErrorCode::InvalidState, "none"}};

    auto movedOk = std::move(okPtr).value_or(std::make_unique<int>(99));
    REQUIRE(movedOk != nullptr);
    CHECK(*movedOk == 17);

    auto movedFallback = std::move(errPtr).value_or(std::make_unique<int>(99));
    REQUIRE(movedFallback != nullptr);
    CHECK(*movedFallback == 99);

    // Public <yams/core/result_helpers.hpp> combinators work directly in yams::
    auto doubled = yams::transform(yams::Result<int>{21}, [](int x) { return x * 2; });
    REQUIRE(doubled.has_value());
    CHECK(doubled.value() == 42);
}
