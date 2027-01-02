// Tests for UTF-8 validation/sanitization and ASCII lowercasing helpers.

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <yams/common/string_utils.h>
#include <yams/common/utf8_utils.h>

using yams::common::asciiToLower;
using yams::common::asciiToLowerCopy;
using yams::common::ensureValidUtf8;
using yams::common::isValidUtf8;
using yams::common::sanitizeUtf8;
using yams::common::sanitizeUtf8Strict;

namespace {

// Scalar reference oracles (strictly byte-by-byte, no SIMD) for differential parity verification.
size_t refUtf8Len(const unsigned char* data, size_t i, size_t size) noexcept {
    const unsigned char c = data[i];
    if (c < 0x80) {
        return 1;
    }
    auto cont = [&](size_t k) { return (data[i + k] & 0xC0) == 0x80; };
    if (c >= 0xC2 && c <= 0xDF) {
        return i + 1 < size && cont(1) ? 2 : 0;
    }
    if (c >= 0xE0 && c <= 0xEF) {
        if (i + 2 >= size || !cont(1) || !cont(2)) {
            return 0;
        }
        const unsigned char c1 = data[i + 1];
        if ((c == 0xE0 && c1 < 0xA0) || (c == 0xED && c1 >= 0xA0)) {
            return 0;
        }
        return 3;
    }
    if (c >= 0xF0 && c <= 0xF4) {
        if (i + 3 >= size || !cont(1) || !cont(2) || !cont(3)) {
            return 0;
        }
        const unsigned char c1 = data[i + 1];
        if ((c == 0xF0 && c1 < 0x90) || (c == 0xF4 && c1 >= 0x90)) {
            return 0;
        }
        return 4;
    }
    return 0;
}

bool refIsValidUtf8(std::string_view s) noexcept {
    const auto* data = reinterpret_cast<const unsigned char*>(s.data());
    const size_t size = s.size();
    size_t i = 0;
    while (i < size) {
        const size_t len = refUtf8Len(data, i, size);
        if (len == 0) {
            return false;
        }
        i += len;
    }
    return true;
}

std::string refSanitizeUtf8(std::string_view input) {
    std::string out;
    out.reserve(input.size());
    const auto* data = reinterpret_cast<const unsigned char*>(input.data());
    const size_t size = input.size();
    size_t i = 0;
    while (i < size) {
        if (const size_t len = refUtf8Len(data, i, size); len > 0) {
            out.append(input, i, len);
            i += len;
        } else {
            out.push_back('?');
            ++i;
        }
    }
    return out;
}

std::string refSanitizeUtf8Strict(std::string_view input) {
    constexpr std::string_view kReplacement = "\xEF\xBF\xBD";
    std::string out;
    out.reserve(input.size());
    const auto* data = reinterpret_cast<const unsigned char*>(input.data());
    const size_t size = input.size();
    size_t i = 0;
    while (i < size) {
        if (const size_t len = refUtf8Len(data, i, size); len > 0) {
            out.append(input, i, len);
            i += len;
        } else {
            out.append(kReplacement);
            ++i;
        }
    }
    return out;
}

std::string refAsciiToLowerCopy(std::string_view input) {
    std::string out(input);
    for (char& ch : out) {
        const auto c = static_cast<unsigned char>(ch);
        if (c >= 'A' && c <= 'Z') {
            ch = static_cast<char>(c | 0x20U);
        }
    }
    return out;
}

uint64_t fnv1aUpdate(uint64_t h, std::string_view s) noexcept {
    for (unsigned char c : s) {
        h ^= static_cast<uint64_t>(c);
        h *= 1099511628211ULL;
    }
    h ^= static_cast<uint64_t>(s.size());
    h *= 1099511628211ULL;
    return h;
}

uint64_t fnv1aUpdateBool(uint64_t h, bool b) noexcept {
    h ^= static_cast<uint64_t>(b ? 1U : 0U);
    h *= 1099511628211ULL;
    return h;
}

struct XorShift64 {
    uint64_t state;
    explicit XorShift64(uint64_t seed) noexcept : state(seed) {}
    uint64_t next() noexcept {
        uint64_t x = state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state = x;
        return x;
    }
};

void checkAllApisMatchOracle(std::string_view input) {
    const bool expectedValid = refIsValidUtf8(input);
    const std::string expectedSanitized = refSanitizeUtf8(input);
    const std::string expectedStrict = refSanitizeUtf8Strict(input);
    const std::string expectedLower = refAsciiToLowerCopy(input);

    CHECK(isValidUtf8(input) == expectedValid);
    CHECK(sanitizeUtf8(input) == expectedSanitized);
    CHECK(sanitizeUtf8Strict(input) == expectedStrict);
    CHECK(asciiToLowerCopy(input) == expectedLower);
    CHECK(asciiToLowerCopy(std::string(input)) == expectedLower);

    std::string storage = "stale-previous-content";
    const std::string_view ensured = ensureValidUtf8(input, storage);
    if (expectedValid) {
        CHECK(ensured == input);
        CHECK(ensured.data() == input.data());
        CHECK(storage == "stale-previous-content");
    } else {
        CHECK(ensured == expectedSanitized);
        CHECK(ensured.data() == storage.data());
    }
}

} // namespace

TEST_CASE("common::sanitizeUtf8 preserves ASCII", "[common][utf8][catch2]") {
    CHECK(sanitizeUtf8("hello") == "hello");
    CHECK(sanitizeUtf8("") == "");
}

TEST_CASE("common::sanitizeUtf8 preserves valid multibyte sequences", "[common][utf8][catch2]") {
    // 2-byte: C2 A2
    CHECK(sanitizeUtf8(std::string("\xC2\xA2")) == std::string("\xC2\xA2"));
    // 3-byte: E2 82 AC
    CHECK(sanitizeUtf8(std::string("\xE2\x82\xAC")) == std::string("\xE2\x82\xAC"));
    // 4-byte: F0 9F 98 80
    CHECK(sanitizeUtf8(std::string("\xF0\x9F\x98\x80")) == std::string("\xF0\x9F\x98\x80"));
}

TEST_CASE("common::sanitizeUtf8 replaces invalid sequences with '?'", "[common][utf8][catch2]") {
    // Lone continuation byte
    CHECK(sanitizeUtf8(std::string("\x80")) == "?");

    // 2-byte lead followed by invalid continuation: consumes lead, keeps next byte
    CHECK(sanitizeUtf8(std::string("\xC2"
                                   "x")) == "?x");

    // Truncated 3-byte sequence at end: each invalid byte becomes '?'
    CHECK(sanitizeUtf8(std::string("\xE2\x82")) == "??");

    // Overlong starter (0xC0) is not treated as a valid lead
    CHECK(sanitizeUtf8(std::string("\xC0\x80")) == "??");
}

TEST_CASE("common::sanitizeUtf8Strict preserves valid UTF-8", "[common][utf8][strict]") {
    const std::string valid = "ASCII \xC2\xA2 \xE2\x82\xAC \xF0\x9F\x98\x80";
    CHECK(sanitizeUtf8Strict(valid) == valid);
}

TEST_CASE("common::sanitizeUtf8Strict replaces each invalid byte with U+FFFD",
          "[common][utf8][strict]") {
    const std::string replacement = "\xEF\xBF\xBD";

    CHECK(sanitizeUtf8Strict(std::string("\x80")) == replacement);
    CHECK(sanitizeUtf8Strict(std::string("\xE0\x80\x80")) ==
          replacement + replacement + replacement);
    CHECK(sanitizeUtf8Strict(std::string("\xED\xA0\x80")) ==
          replacement + replacement + replacement);
    CHECK(sanitizeUtf8Strict(std::string("\xF4\x90\x80\x80")) ==
          replacement + replacement + replacement + replacement);
    CHECK(sanitizeUtf8Strict(std::string("\xE2\x82")) == replacement + replacement);
}

// --- ensureValidUtf8 tests ---

TEST_CASE("ensureValidUtf8 returns input view for valid ASCII", "[common][utf8][lazy]") {
    std::string storage;
    std::string_view input = "hello world";
    auto result = ensureValidUtf8(input, storage);
    CHECK(result == "hello world");
    CHECK(result.data() == input.data()); // Points to original, not storage
    CHECK(storage.empty());
}

TEST_CASE("ensureValidUtf8 returns input view for valid multibyte", "[common][utf8][lazy]") {
    std::string storage;
    // 2-byte
    std::string two("\xC2\xA2");
    auto r2 = ensureValidUtf8(two, storage);
    CHECK(r2 == two);
    CHECK(r2.data() == two.data());
    CHECK(storage.empty());

    // 3-byte
    std::string three("\xE2\x82\xAC");
    auto r3 = ensureValidUtf8(three, storage);
    CHECK(r3 == three);
    CHECK(r3.data() == three.data());

    // 4-byte
    std::string four("\xF0\x9F\x98\x80");
    auto r4 = ensureValidUtf8(four, storage);
    CHECK(r4 == four);
    CHECK(r4.data() == four.data());
}

TEST_CASE("ensureValidUtf8 sanitizes invalid input into storage", "[common][utf8][lazy]") {
    std::string storage;
    std::string invalid("\x80invalid");
    auto result = ensureValidUtf8(invalid, storage);
    CHECK(result == sanitizeUtf8(invalid));
    CHECK(result.data() == storage.data()); // Points into storage
    CHECK(!storage.empty());
}

TEST_CASE("ensureValidUtf8 storage reuse across calls", "[common][utf8][lazy]") {
    std::string storage;

    // First call: valid input, storage untouched
    std::string valid = "abc";
    auto r1 = ensureValidUtf8(valid, storage);
    CHECK(r1.data() == valid.data());
    CHECK(storage.empty());

    // Second call: invalid input, storage written
    std::string invalid("\xFE\xFF");
    auto r2 = ensureValidUtf8(invalid, storage);
    CHECK(r2 == sanitizeUtf8(invalid));
    CHECK(!storage.empty());

    // Third call: different invalid input overwrites prior storage cleanly
    std::string invalid2("prefix_ok_\x80_suffix");
    auto r3 = ensureValidUtf8(invalid2, storage);
    CHECK(r3 == "prefix_ok_?_suffix");
    CHECK(r3.data() == storage.data());
}

TEST_CASE("ensureValidUtf8 handles empty input", "[common][utf8][lazy]") {
    std::string storage;
    std::string_view empty;
    auto result = ensureValidUtf8(empty, storage);
    CHECK(result.empty());
    CHECK(storage.empty());
}

TEST_CASE("ensureValidUtf8 handles storage aliasing safely", "[common][utf8][lazy][alias]") {
    // Invalid byte at index 0
    {
        std::string storage("\x80"
                            "hello world");
        const auto res = ensureValidUtf8(storage, storage);
        CHECK(res == "?hello world");
        CHECK(res.data() == storage.data());
    }
    // Invalid byte after >=64B ASCII prefix (exercises SIMD prefix copy + aliasing)
    {
        std::string storage(80, 'A');
        storage.push_back(static_cast<char>(0xED));
        storage.push_back(static_cast<char>(0xA0));
        storage.push_back(static_cast<char>(0x80));
        storage.append("tail");
        const std::string expected = std::string(80, 'A') + "???tail";
        const auto res = ensureValidUtf8(storage, storage);
        CHECK(res == expected);
        CHECK(res.data() == storage.data());
    }
    // Invalid byte at the final byte
    {
        std::string storage(70, 'B');
        storage.push_back(static_cast<char>(0xFF));
        const std::string expected = std::string(70, 'B') + "?";
        const auto res = ensureValidUtf8(storage, storage);
        CHECK(res == expected);
        CHECK(res.data() == storage.data());
    }
    // Substring view aliasing storage (substr starting mid-buffer)
    {
        std::string storage(72, 'C');
        storage[10] = static_cast<char>(0x80);
        storage[71] = static_cast<char>(0xFE);
        const std::string_view sub = std::string_view(storage).substr(5);
        const std::string expected = refSanitizeUtf8(sub);
        const auto res = ensureValidUtf8(sub, storage);
        CHECK(res == expected);
        CHECK(res.data() == storage.data());
    }
}

TEST_CASE("asciiToLowerCopy handles nullptr and in-place std::string overload",
          "[common][string][simd]") {
    CHECK(asciiToLowerCopy(static_cast<const char*>(nullptr)).empty());
    std::string mixed(100, 'A');
    mixed[0] = '@';
    mixed[33] = 'Z';
    mixed[64] = '[';
    mixed[99] = static_cast<char>(0xC3);
    CHECK(asciiToLowerCopy(mixed) == refAsciiToLowerCopy(mixed));
}

// sanitizeUtf8 feeds proto3 string fields, which reject overlong encodings, UTF-16 surrogates
// and code points above U+10FFFF. Its output (and ensureValidUtf8's) must be well-formed UTF-8,
// i.e. unchanged by the strict sanitizer.
TEST_CASE("common::sanitizeUtf8 output is well-formed UTF-8", "[common][utf8][catch2]") {
    const std::string cases[] = {
        std::string("\xE0\x80\x80", 3),     // overlong 3-byte (U+0000)
        std::string("\xE0\x9F\xBF", 3),     // overlong 3-byte (U+07FF)
        std::string("\xED\xA0\x80", 3),     // UTF-16 high surrogate
        std::string("\xED\xBF\xBF", 3),     // UTF-16 low surrogate
        std::string("\xF0\x80\x80\x80", 4), // overlong 4-byte
        std::string("\xF4\x90\x80\x80", 4), // above U+10FFFF
        std::string("ok \xED\xA0\x80 tail", 10),
    };
    for (const auto& input : cases) {
        const auto lenient = sanitizeUtf8(input);
        INFO("input bytes: " << input.size());
        CHECK(sanitizeUtf8Strict(lenient) == lenient);

        std::string storage;
        const std::string ensured(ensureValidUtf8(input, storage));
        CHECK(sanitizeUtf8Strict(ensured) == ensured);
    }
    // Valid boundary code points are preserved.
    const std::string valid =
        "\xE0\xA0\x80\xED\x9F\xBF\xEE\x80\x80\xF0\x90\x80\x80\xF4\x8F\xBF\xBF";
    CHECK(sanitizeUtf8(valid) == valid);
}

TEST_CASE("UTF-8 1..4-byte boundaries, overlongs, surrogates, >U+10FFFF, and truncated tails",
          "[common][utf8][simd][boundary]") {
    // Valid boundary code points
    const std::vector<std::string> validBoundaries = {
        std::string("", 0),                 // empty
        std::string("\x00", 1),             // U+0000
        std::string("\x7F", 1),             // U+007F
        std::string("\xC2\x80", 2),         // U+0080 (min 2-byte)
        std::string("\xDF\xBF", 2),         // U+07FF (max 2-byte)
        std::string("\xE0\xA0\x80", 3),     // U+0800 (min 3-byte)
        std::string("\xED\x9F\xBF", 3),     // U+D7FF (before surrogates)
        std::string("\xEE\x80\x80", 3),     // U+E000 (after surrogates)
        std::string("\xEF\xBF\xBF", 3),     // U+FFFF (max 3-byte)
        std::string("\xF0\x90\x80\x80", 4), // U+10000 (min 4-byte)
        std::string("\xF4\x8F\xBF\xBF", 4), // U+10FFFF (max Unicode)
    };
    for (const auto& s : validBoundaries) {
        CHECK(isValidUtf8(s));
        checkAllApisMatchOracle(s);
        // Embed after ASCII prefixes of lengths 0..64 to hit every SIMD lane and re-entry
        for (size_t prefixLen : {size_t{0}, size_t{1}, size_t{7}, size_t{8}, size_t{15}, size_t{16},
                                 size_t{17}, size_t{31}, size_t{32}, size_t{63}, size_t{64}}) {
            std::string padded(prefixLen, 'A');
            padded += s;
            padded.append(33, 'z');
            CHECK(isValidUtf8(padded));
            checkAllApisMatchOracle(padded);
        }
    }

    // Invalid sequences: overlongs, surrogates, >U+10FFFF, lone continuations, truncated tails
    const std::vector<std::string> invalidCases = {
        std::string("\x80", 1),             // lone continuation
        std::string("\xBF", 1),             // lone continuation max
        std::string("\xC0\x80", 2),         // overlong 2-byte NUL
        std::string("\xC1\xBF", 2),         // overlong 2-byte U+007F
        std::string("\xE0\x80\x80", 3),     // overlong 3-byte min
        std::string("\xE0\x9F\xBF", 3),     // overlong 3-byte max
        std::string("\xED\xA0\x80", 3),     // U+D800 surrogate start
        std::string("\xED\xAD\xBF", 3),     // U+DB7F surrogate mid
        std::string("\xED\xBF\xBF", 3),     // U+DFFF surrogate end
        std::string("\xF0\x80\x80\x80", 4), // overlong 4-byte min
        std::string("\xF0\x8F\xBF\xBF", 4), // overlong 4-byte max
        std::string("\xF4\x90\x80\x80", 4), // U+110000 (>U+10FFFF)
        std::string("\xF5\x80\x80\x80", 4), // invalid lead 0xF5
        std::string("\xFE", 1),             // invalid byte 0xFE
        std::string("\xFF", 1),             // invalid byte 0xFF
        // Truncated tails
        std::string("\xC2", 1),
        std::string("\xDF", 1),
        std::string("\xE0", 1),
        std::string("\xE0\xA0", 2),
        std::string("\xE2\x82", 2),
        std::string("\xF0", 1),
        std::string("\xF0\x90", 2),
        std::string("\xF0\x90\x80", 3),
        std::string("\xF4\x8F\xBF", 3),
    };
    for (const auto& s : invalidCases) {
        CHECK_FALSE(isValidUtf8(s));
        checkAllApisMatchOracle(s);
        for (size_t prefixLen : {size_t{0}, size_t{1}, size_t{15}, size_t{16}, size_t{31},
                                 size_t{32}, size_t{48}, size_t{65}}) {
            std::string padded(prefixLen, 'M');
            padded += s;
            CHECK_FALSE(isValidUtf8(padded));
            checkAllApisMatchOracle(padded);
        }
    }

    // Every single byte 0x00..0xFF
    for (int b = 0; b <= 255; ++b) {
        const char ch = static_cast<char>(b);
        const std::string one(1, ch);
        CHECK(isValidUtf8(one) == (b < 0x80));
        checkAllApisMatchOracle(one);
        const char expectedLower =
            (b >= 'A' && b <= 'Z') ? static_cast<char>(b | 0x20) : static_cast<char>(b);
        CHECK(asciiToLower(static_cast<unsigned char>(b)) == expectedLower);
    }
}

TEST_CASE("UTF-8 & ASCII SIMD alignment 0..63 and lengths 0..1025 parity",
          "[common][utf8][simd][alignment]") {
    // Allocate a buffer large enough to slice at any alignment 0..63 with lengths up to 1025.
    constexpr size_t kMaxAlign = 64;
    constexpr size_t kMaxLen = 1025;
    std::vector<char> asciiBuf(kMaxAlign + kMaxLen);
    for (size_t i = 0; i < asciiBuf.size(); ++i) {
        // Cover '@', 'A'..'Z', '[', '`', 'a'..'z', '{', digits, punctuation, NUL, 0x7F
        asciiBuf[i] = static_cast<char>(i % 128);
    }

    // Check all lengths 0..1025 at alignment 0
    for (size_t len = 0; len <= kMaxLen; ++len) {
        const std::string_view sv(asciiBuf.data(), len);
        CHECK(isValidUtf8(sv));
        CHECK(asciiToLowerCopy(sv) == refAsciiToLowerCopy(sv));
        if (len <= 128 || (len % 64) == 0 || len == kMaxLen) {
            checkAllApisMatchOracle(sv);
        }
    }

    // Check all alignments 0..63 for representative lengths around SIMD lane widths
    for (size_t align = 0; align < kMaxAlign; ++align) {
        for (size_t len : {size_t{0}, size_t{1}, size_t{7}, size_t{8}, size_t{15}, size_t{16},
                           size_t{17}, size_t{31}, size_t{32}, size_t{33}, size_t{63}, size_t{64},
                           size_t{65}, size_t{129}, size_t{257}}) {
            const std::string_view sv(asciiBuf.data() + align, len);
            checkAllApisMatchOracle(sv);
        }
    }

    // Mutate single non-ASCII / invalid byte at every position in a 130-byte buffer at alignments
    // 0..15
    for (size_t align = 0; align < 16; ++align) {
        std::vector<char> buf(align + 130, 'X');
        for (size_t pos = 0; pos < 130; ++pos) {
            buf[align + pos] = static_cast<char>(0x80);
            const std::string_view sv(buf.data() + align, 130);
            CHECK_FALSE(isValidUtf8(sv));
            std::string storage;
            const auto ensured = ensureValidUtf8(sv, storage);
            CHECK(ensured == refSanitizeUtf8(sv));
            CHECK(ensured.data() == storage.data());
            buf[align + pos] = 'X';
        }
    }
}

TEST_CASE("Deterministic PRNG corpus FNV-1a parity oracle", "[common][utf8][simd][prng]") {
    XorShift64 rng(0x9E3779B97F4A7C15ULL);
    uint64_t simdHash = 14695981039346656037ULL;
    uint64_t refHash = 14695981039346656037ULL;

    static constexpr std::array<std::string_view, 8> kValidUtf8Tokens = {
        "\xC2\xA2",         // cent
        "\xC3\xA9",         // e-acute
        "\xDF\xBF",         // max 2-byte
        "\xE0\xA0\x80",     // min 3-byte
        "\xE2\x82\xAC",     // euro
        "\xEF\xBF\xBD",     // replacement
        "\xF0\x9F\x98\x80", // emoji
        "\xF4\x8F\xBF\xBF", // max 4-byte
    };
    static constexpr std::array<std::string_view, 8> kInvalidTokens = {
        "\x80",
        "\xC0\x80",
        "\xC2",
        "\xE0\x80\x80",
        "\xED\xA0\x80",
        "\xF0\x80\x80\x80",
        "\xF4\x90\x80\x80",
        "\xFF",
    };

    std::string storageSimd;
    for (int iter = 0; iter < 400; ++iter) {
        const size_t targetLen = static_cast<size_t>(rng.next() % 513);
        const int mode = iter % 5;
        std::string s;
        s.reserve(targetLen + 8);
        while (s.size() < targetLen) {
            const uint64_t r = rng.next();
            if (mode == 0) {
                // Pure ASCII
                s.push_back(static_cast<char>(r & 0x7FU));
            } else if (mode == 1) {
                // 95% ASCII + 5% valid UTF-8
                if ((r % 20) == 0) {
                    s.append(kValidUtf8Tokens[(r >> 8) % kValidUtf8Tokens.size()]);
                } else {
                    s.push_back(static_cast<char>(r & 0x7FU));
                }
            } else if (mode == 2) {
                // Valid UTF-8 heavy
                if ((r % 3) == 0) {
                    s.append(kValidUtf8Tokens[(r >> 8) % kValidUtf8Tokens.size()]);
                } else {
                    s.push_back(static_cast<char>(0x20 + (r % 95)));
                }
            } else if (mode == 3) {
                // Mixed valid + invalid
                const uint64_t bucket = r % 20;
                if (bucket == 0) {
                    s.append(kInvalidTokens[(r >> 8) % kInvalidTokens.size()]);
                } else if (bucket <= 2) {
                    s.append(kValidUtf8Tokens[(r >> 8) % kValidUtf8Tokens.size()]);
                } else {
                    s.push_back(static_cast<char>(r & 0x7FU));
                }
            } else {
                // Arbitrary random bytes
                s.push_back(static_cast<char>(r & 0xFFU));
            }
        }

        const bool vSimd = isValidUtf8(s);
        const bool vRef = refIsValidUtf8(s);
        REQUIRE(vSimd == vRef);

        const std::string sanSimd = sanitizeUtf8(s);
        const std::string sanRef = refSanitizeUtf8(s);
        REQUIRE(sanSimd == sanRef);

        const std::string strictSimd = sanitizeUtf8Strict(s);
        const std::string strictRef = refSanitizeUtf8Strict(s);
        REQUIRE(strictSimd == strictRef);

        const std::string_view ensSimd = ensureValidUtf8(s, storageSimd);
        const std::string_view ensRef = vRef ? std::string_view(s) : std::string_view(sanRef);
        REQUIRE(ensSimd == ensRef);
        if (vRef) {
            REQUIRE(ensSimd.data() == s.data());
        } else {
            REQUIRE(ensSimd.data() == storageSimd.data());
        }

        const std::string lowSimd = asciiToLowerCopy(std::string_view(s));
        const std::string lowRef = refAsciiToLowerCopy(s);
        REQUIRE(lowSimd == lowRef);

        simdHash = fnv1aUpdateBool(simdHash, vSimd);
        simdHash = fnv1aUpdate(simdHash, sanSimd);
        simdHash = fnv1aUpdate(simdHash, strictSimd);
        simdHash = fnv1aUpdate(simdHash, ensSimd);
        simdHash = fnv1aUpdate(simdHash, lowSimd);

        refHash = fnv1aUpdateBool(refHash, vRef);
        refHash = fnv1aUpdate(refHash, sanRef);
        refHash = fnv1aUpdate(refHash, strictRef);
        refHash = fnv1aUpdate(refHash, ensRef);
        refHash = fnv1aUpdate(refHash, lowRef);
    }

    CHECK(simdHash == refHash);
}
