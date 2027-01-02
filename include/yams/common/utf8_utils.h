#pragma once

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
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

// Length of the well-formed UTF-8 sequence starting at data[i], or 0 if it is malformed.
// Rejects overlong encodings, UTF-16 surrogate code points (U+D800..U+DFFF) and values above
// U+10FFFF, matching what protobuf accepts for proto3 string fields.
inline size_t wellFormedUtf8Length(const unsigned char* data, size_t i, size_t size) noexcept {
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
            return 0; // overlong or surrogate
        }
        return 3;
    }
    if (c >= 0xF0 && c <= 0xF4) {
        if (i + 3 >= size || !cont(1) || !cont(2) || !cont(3)) {
            return 0;
        }
        const unsigned char c1 = data[i + 1];
        if ((c == 0xF0 && c1 < 0x90) || (c == 0xF4 && c1 >= 0x90)) {
            return 0; // overlong or above U+10FFFF
        }
        return 4;
    }
    return 0;
}

namespace detail {

inline uint64_t loadU64(std::span<const char> bytes, size_t offset) noexcept {
    const auto chunk = bytes.subspan(offset, 8);
    std::array<char, 8> tmp{};
    for (size_t k = 0; k < 8; ++k) {
        tmp[k] = chunk[k];
    }
    return std::bit_cast<uint64_t>(tmp);
}

#if defined(__SSE2__) ||                                                                           \
    (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)))
inline __m128i loadM128i(std::span<const char> bytes, size_t offset) noexcept {
    const auto chunk = bytes.subspan(offset, 16);
    std::array<char, 16> tmp{};
    for (size_t k = 0; k < 16; ++k) {
        tmp[k] = chunk[k];
    }
    return std::bit_cast<__m128i>(tmp);
}
#endif

// Advance `i` past contiguous ASCII bytes (< 0x80) using SIMD (NEON/SSE2) with a portable
// 8-byte SWAR fallback. Safe for any alignment; never reads past `bytes.size()`.
inline size_t skipAsciiPrefix(std::span<const char> bytes, size_t i) noexcept {
    const size_t size = bytes.size();
#if defined(__ARM_NEON) || defined(__aarch64__)
    auto isAllAscii16 = [](uint8x16_t v) noexcept -> bool {
#if defined(__aarch64__)
        return vmaxvq_u8(v) < 0x80U;
#else
        const uint8x8_t folded = vorr_u8(vget_low_u8(v), vget_high_u8(v));
        return (vget_lane_u64(vreinterpret_u64_u8(folded), 0) & 0x8080808080808080ULL) == 0;
#endif
    };
    while (size - i >= 64) {
        const auto chunk = bytes.subspan(i, 64);
        const uint8x16_t v0 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(chunk.subspan(0, 16).data()));
        const uint8x16_t v1 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(chunk.subspan(16, 16).data()));
        const uint8x16_t v2 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(chunk.subspan(32, 16).data()));
        const uint8x16_t v3 =
            vld1q_u8(reinterpret_cast<const uint8_t*>(chunk.subspan(48, 16).data()));
        const uint8x16_t acc = vorrq_u8(vorrq_u8(v0, v1), vorrq_u8(v2, v3));
        if (!isAllAscii16(acc)) {
            break;
        }
        i += 64;
    }
    while (size - i >= 16) {
        const uint8x16_t v =
            vld1q_u8(reinterpret_cast<const uint8_t*>(bytes.subspan(i, 16).data()));
        if (!isAllAscii16(v)) {
            break;
        }
        i += 16;
    }
#elif defined(__SSE2__) ||                                                                         \
    (defined(_MSC_VER) && (defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)))
    while (size - i >= 64) {
        const __m128i v0 = loadM128i(bytes, i);
        const __m128i v1 = loadM128i(bytes, i + 16);
        const __m128i v2 = loadM128i(bytes, i + 32);
        const __m128i v3 = loadM128i(bytes, i + 48);
        const __m128i acc = _mm_or_si128(_mm_or_si128(v0, v1), _mm_or_si128(v2, v3));
        if (_mm_movemask_epi8(acc) != 0) {
            break;
        }
        i += 64;
    }
    while (size - i >= 16) {
        const __m128i v = loadM128i(bytes, i);
        if (_mm_movemask_epi8(v) != 0) {
            break;
        }
        i += 16;
    }
#endif
    while (size - i >= 8) {
        if ((loadU64(bytes, i) & 0x8080808080808080ULL) != 0) {
            break;
        }
        i += 8;
    }
    while (i < size && static_cast<unsigned char>(bytes[i]) < 0x80U) {
        ++i;
    }
    return i;
}

// Span-batched sanitization starting at `i`: appends contiguous valid ASCII/UTF-8 runs in bulk
// and emits `replacement` for each malformed byte.
inline void sanitizeUtf8From(std::string_view input, size_t i, std::string_view replacement,
                             std::string& out) {
    const std::span<const char> bytes(input);
    const auto* data = reinterpret_cast<const unsigned char*>(input.data());
    const size_t size = bytes.size();
    size_t runStart = i;
    while (i < size) {
        i = skipAsciiPrefix(bytes, i);
        if (i >= size) {
            break;
        }
        if (const size_t len = wellFormedUtf8Length(data, i, size); len > 0) {
            i += len;
        } else {
            if (i > runStart) {
                out.append(input.substr(runStart, i - runStart));
            }
            out.append(replacement);
            ++i;
            runStart = i;
        }
    }
    if (i > runStart) {
        out.append(input.substr(runStart, i - runStart));
    }
}

} // namespace detail

// Returns true if the entire input is well-formed UTF-8.
[[nodiscard]] inline bool isValidUtf8(std::string_view s) noexcept {
    const std::span<const char> bytes(s);
    const auto* data = reinterpret_cast<const unsigned char*>(s.data());
    const size_t size = bytes.size();
    size_t i = 0;
    while (i < size) {
        i = detail::skipAsciiPrefix(bytes, i);
        if (i >= size) {
            return true;
        }
        const size_t len = wellFormedUtf8Length(data, i, size);
        if (len == 0) {
            return false;
        }
        i += len;
    }
    return true;
}

// Replace each byte that does not start a well-formed UTF-8 sequence with '?' so the result
// satisfies Protobuf string constraints.
inline std::string sanitizeUtf8(std::string_view input) {
    std::string out;
    out.reserve(input.size());
    detail::sanitizeUtf8From(input, 0, "?", out);
    return out;
}

// Preserve well-formed UTF-8 and replace each malformed input byte with U+FFFD.
// This rejects overlong encodings, UTF-16 surrogate code points, and values above U+10FFFF.
inline std::string sanitizeUtf8Strict(std::string_view input) {
    constexpr std::string_view kReplacement = "\xEF\xBF\xBD";

    std::string out;
    out.reserve(input.size());
    detail::sanitizeUtf8From(input, 0, kReplacement, out);
    return out;
}

// Validate UTF-8 and return a view to the original data if valid.
// If invalid, sanitize into `storage` without rescanning the validated prefix and return a view
// to `storage`. Callers can hoist `storage` outside loops for capacity reuse.
inline std::string_view ensureValidUtf8(std::string_view input, std::string& storage) {
    const std::span<const char> bytes(input);
    const auto* data = reinterpret_cast<const unsigned char*>(input.data());
    const size_t size = bytes.size();
    size_t i = 0;
    while (i < size) {
        i = detail::skipAsciiPrefix(bytes, i);
        if (i >= size) {
            return input;
        }
        const size_t len = wellFormedUtf8Length(data, i, size);
        if (len == 0) {
            const bool aliasesStorage =
                !storage.empty() && std::less_equal<const char*>{}(storage.data(), input.data()) &&
                std::less<const char*>{}(input.data(), std::to_address(storage.end()));
            if (aliasesStorage) {
                std::string tmp;
                tmp.reserve(size);
                if (i > 0) {
                    tmp.append(input.substr(0, i));
                }
                tmp.push_back('?');
                detail::sanitizeUtf8From(input, i + 1, "?", tmp);
                storage = std::move(tmp);
                return storage;
            }
            storage.clear();
            storage.reserve(size);
            if (i > 0) {
                storage.append(input.substr(0, i));
            }
            storage.push_back('?');
            detail::sanitizeUtf8From(input, i + 1, "?", storage);
            return storage;
        }
        i += len;
    }
    return input;
}

} // namespace yams::common
