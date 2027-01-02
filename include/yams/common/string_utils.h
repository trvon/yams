#pragma once

#include <array>
#include <bit>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#if defined(__ARM_NEON) || defined(__aarch64__)
#include <arm_neon.h>
#elif defined(__SSE2__) ||                                                                         \
    (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)))
#include <emmintrin.h>
#endif

namespace yams::common {

[[nodiscard]] inline char asciiToLower(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c | 0x20U) : static_cast<char>(c);
}

namespace detail {

#if defined(__SSE2__) ||                                                                           \
    (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)))
inline __m128i loadLowerM128i(std::span<const char> bytes, std::size_t offset) noexcept {
    const auto chunk = bytes.subspan(offset, 16);
    std::array<char, 16> tmp{};
    for (std::size_t k = 0; k < 16; ++k) {
        tmp[k] = chunk[k];
    }
    return std::bit_cast<__m128i>(tmp);
}

inline void storeLowerM128i(std::span<char> bytes, std::size_t offset, __m128i v) noexcept {
    const auto tmp = std::bit_cast<std::array<char, 16>>(v);
    const auto chunk = bytes.subspan(offset, 16);
    for (std::size_t k = 0; k < 16; ++k) {
        chunk[k] = tmp[k];
    }
}
#endif

// Branchless, locale-independent ASCII lowercasing ('A'..'Z' -> | 0x20).
// Safe for both in-place (dst.data() == src.data()) and non-overlapping buffers.
inline void asciiToLowerRange(std::span<char> dst, std::span<const char> src) noexcept {
    const std::size_t size = src.size();
    std::size_t i = 0;

#if defined(__ARM_NEON) || defined(__aarch64__)
    const uint8x16_t kA = vdupq_n_u8(static_cast<uint8_t>('A'));
    const uint8x16_t kRange = vdupq_n_u8(static_cast<uint8_t>('Z' - 'A'));
    const uint8x16_t kBit = vdupq_n_u8(0x20U);
    while (size - i >= 32) {
        const auto sChunk = src.subspan(i, 32);
        const auto dChunk = dst.subspan(i, 32);
        const uint8x16_t v0 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(sChunk.subspan(0, 16).data()));
        const uint8x16_t v1 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(sChunk.subspan(16, 16).data()));
        const uint8x16_t m0 = vcleq_u8(vsubq_u8(v0, kA), kRange);
        const uint8x16_t m1 = vcleq_u8(vsubq_u8(v1, kA), kRange);
        vst1q_u8(reinterpret_cast<uint8_t*>(dChunk.subspan(0, 16).data()),
                 vorrq_u8(v0, vandq_u8(m0, kBit)));
        vst1q_u8(reinterpret_cast<uint8_t*>(dChunk.subspan(16, 16).data()),
                 vorrq_u8(v1, vandq_u8(m1, kBit)));
        i += 32;
    }
    while (size - i >= 16) {
        const uint8x16_t v = vld1q_u8(reinterpret_cast<const uint8_t*>(src.subspan(i, 16).data()));
        const uint8x16_t mask = vcleq_u8(vsubq_u8(v, kA), kRange);
        vst1q_u8(reinterpret_cast<uint8_t*>(dst.subspan(i, 16).data()),
                 vorrq_u8(v, vandq_u8(mask, kBit)));
        i += 16;
    }
#elif defined(__SSE2__) ||                                                                         \
    (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)))
    // Map 'A'..'Z' (0x41..0x5A) to signed int8 range -128..-103 via +0x3F; compare (-102 >
    // shifted).
    const __m128i kBias = _mm_set1_epi8(static_cast<char>(0x3F));
    const __m128i kLimit = _mm_set1_epi8(static_cast<char>(-102));
    const __m128i kBit = _mm_set1_epi8(static_cast<char>(0x20));
    while (size - i >= 32) {
        const __m128i v0 = loadLowerM128i(src, i);
        const __m128i v1 = loadLowerM128i(src, i + 16);
        const __m128i m0 = _mm_cmpgt_epi8(kLimit, _mm_add_epi8(v0, kBias));
        const __m128i m1 = _mm_cmpgt_epi8(kLimit, _mm_add_epi8(v1, kBias));
        storeLowerM128i(dst, i, _mm_or_si128(v0, _mm_and_si128(m0, kBit)));
        storeLowerM128i(dst, i + 16, _mm_or_si128(v1, _mm_and_si128(m1, kBit)));
        i += 32;
    }
    while (size - i >= 16) {
        const __m128i v = loadLowerM128i(src, i);
        const __m128i mask = _mm_cmpgt_epi8(kLimit, _mm_add_epi8(v, kBias));
        storeLowerM128i(dst, i, _mm_or_si128(v, _mm_and_si128(mask, kBit)));
        i += 16;
    }
#else
    while (size - i >= 8) {
        std::array<char, 8> buf{};
        for (std::size_t k = 0; k < 8; ++k) {
            buf[k] = src[i + k];
        }
        uint64_t w = std::bit_cast<uint64_t>(buf);
        if ((w & 0x8080808080808080ULL) == 0) {
            const uint64_t geA = (w + 0x3F3F3F3F3F3F3F3FULL) & 0x8080808080808080ULL;
            const uint64_t gtZ = (w + 0x2525252525252525ULL) & 0x8080808080808080ULL;
            w |= ((geA & ~gtZ) >> 2);
            const auto outBuf = std::bit_cast<std::array<char, 8>>(w);
            for (std::size_t k = 0; k < 8; ++k) {
                dst[i + k] = outBuf[k];
            }
        } else {
            for (std::size_t k = 0; k < 8; ++k) {
                dst[i + k] = asciiToLower(static_cast<unsigned char>(src[i + k]));
            }
        }
        i += 8;
    }
#endif
    while (i < size) {
        dst[i] = asciiToLower(static_cast<unsigned char>(src[i]));
        ++i;
    }
}

} // namespace detail

[[nodiscard]] inline std::string asciiToLowerCopy(std::string value) {
    if (!value.empty()) {
        detail::asciiToLowerRange(std::span<char>(value), std::span<const char>(value));
    }
    return value;
}

[[nodiscard]] inline std::string asciiToLowerCopy(std::string_view value) {
    std::string out;
    if (value.empty()) {
        return out;
    }
    out.resize(value.size());
    detail::asciiToLowerRange(std::span<char>(out), std::span<const char>(value));
    return out;
}

[[nodiscard]] inline std::string asciiToLowerCopy(const char* value) {
    return asciiToLowerCopy(std::string_view(value ? value : ""));
}

[[nodiscard]] inline std::string sanitizeProjectName(std::string value) {
    if (value.empty()) {
        return "project";
    }
    for (auto& character : value) {
        const auto byte = static_cast<unsigned char>(character);
        if (!(std::isalnum(byte) || character == '-' || character == '_')) {
            character = '-';
        } else {
            character = asciiToLower(byte);
        }
    }
    return value;
}

[[nodiscard]] inline std::string sanitizeForTerminal(std::string_view input) {
    std::string output;
    output.reserve(input.size());
    for (unsigned char c : input) {
        if (c >= 0x20 && c <= 0x7E) {
            output.push_back(static_cast<char>(c));
        } else if (c == '\n' || c == '\r' || c == '\t') {
            output.push_back(static_cast<char>(c));
        } else {
            output.push_back('?');
        }
    }
    return output;
}

[[nodiscard]] inline std::string trimCopy(std::string_view value) {
    std::size_t start = 0;
    std::size_t end = value.size();
    while (start < end && std::isspace(static_cast<unsigned char>(value[start])) != 0) {
        ++start;
    }
    while (end > start && std::isspace(static_cast<unsigned char>(value[end - 1])) != 0) {
        --end;
    }
    return std::string(value.substr(start, end - start));
}

/**
 * @brief Whether a string contains glob metacharacters (* or ?).
 */
[[nodiscard]] inline bool hasWildcard(std::string_view value) noexcept {
    return value.find('*') != std::string_view::npos || value.find('?') != std::string_view::npos;
}

// Regex metacharacters that break literal sequences.
inline constexpr std::string_view kRegexMetaChars = "\\^$.|?*+()[]{}";

/**
 * @brief Whether a character is a regex metacharacter.
 */
[[nodiscard]] inline bool isRegexMetaChar(char c) noexcept {
    return kRegexMetaChars.find(c) != std::string_view::npos;
}

/**
 * @brief Escape regex metacharacters so the input matches literally.
 */
[[nodiscard]] inline std::string escapeRegex(std::string_view text) {
    std::string escaped;
    escaped.reserve(text.size() * 2);
    for (char c : text) {
        if (isRegexMetaChar(c)) {
            escaped += '\\';
        }
        escaped += c;
    }
    return escaped;
}

/**
 * @brief Percent-encode a string per RFC 3986 §2.1 (unreserved chars pass through).
 */
[[nodiscard]] inline std::string percentEncode(std::string_view input, bool encodeSlash = true) {
    static constexpr char kHex[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(input.size());
    for (const unsigned char c : input) {
        const bool isUnreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                                  (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_' ||
                                  c == '~' || (!encodeSlash && c == '/');
        if (isUnreserved) {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(kHex[c >> 4]);
            out.push_back(kHex[c & 0x0Fu]);
        }
    }
    return out;
}

/**
 * @brief Percent-decode a string per RFC 3986. Returns std::nullopt on malformed %XX escapes.
 */
[[nodiscard]] inline std::optional<std::string> percentDecode(std::string_view input,
                                                              bool plusAsSpace = false) {
    auto hexVal = [](unsigned char ch) noexcept -> int {
        if (ch >= '0' && ch <= '9') {
            return ch - '0';
        }
        if (ch >= 'a' && ch <= 'f') {
            return ch - 'a' + 10;
        }
        if (ch >= 'A' && ch <= 'F') {
            return ch - 'A' + 10;
        }
        return -1;
    };

    std::string out;
    out.reserve(input.size());
    for (std::size_t i = 0; i < input.size(); ++i) {
        const char ch = input[i];
        if (ch == '+' && plusAsSpace) {
            out.push_back(' ');
        } else if (ch == '%') {
            if (i + 2 >= input.size()) {
                return std::nullopt;
            }
            const int hi = hexVal(static_cast<unsigned char>(input[i + 1]));
            const int lo = hexVal(static_cast<unsigned char>(input[i + 2]));
            if (hi < 0 || lo < 0) {
                return std::nullopt;
            }
            out.push_back(static_cast<char>((hi << 4) | lo));
            i += 2;
        } else {
            out.push_back(ch);
        }
    }
    return out;
}

} // namespace yams::common
