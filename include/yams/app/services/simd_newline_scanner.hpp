#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

// Platform detection
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#define YAMS_SIMD_X86 1
#if defined(__AVX2__)
#define YAMS_SIMD_AVX2 1
#include <immintrin.h>
#elif defined(__SSE2__) || defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP >= 2)
#define YAMS_SIMD_SSE2 1
#include <emmintrin.h>
#endif
#elif defined(__ARM_NEON) || defined(__aarch64__)
#define YAMS_SIMD_NEON 1
#include <arm_neon.h>
#endif

namespace yams {
namespace app {
namespace services {

/**
 * Newline scanner for grep performance
 *
 * Uses memchr() / scalar scanning: benchmarks show memchr is faster than
 * custom SIMD implementations for single-byte search on modern CPUs.
 */
class SimdNewlineScanner {
public:
    /**
     * Find the first newline character in a buffer using SIMD
     *
     * @param data Pointer to buffer to search
     * @param size Size of buffer in bytes
     * @return Offset of first '\n', or size if not found
     * Null data with nonzero size is treated as no match.
     */
    static inline size_t findNewline(const char* data, size_t size) {
        if (size == 0 || data == nullptr) {
            return size;
        }
        const void* result = std::memchr(data, '\n', size);
        if (result == nullptr) {
            return size;
        }
        return static_cast<size_t>(static_cast<const char*>(result) - data);
    }

    /**
     * Check if buffer contains any newline characters (fast existence check)
     *
     * @param data Pointer to buffer to search
     * @param size Size of buffer in bytes
     * @return true if buffer contains '\n', false otherwise
     * Null data with nonzero size is treated as no match.
     */
    static inline bool containsNewline(const char* data, size_t size) {
        return findNewline(data, size) < size;
    }

    /**
     * Count newlines in buffer (useful for line number calculations)
     *
     * @param data Pointer to buffer to search
     * @param size Size of buffer in bytes
     * @return Number of '\n' characters found
     * Null data with nonzero size returns 0.
     */
    static inline size_t countNewlines(const char* data, size_t size) {
        if (size == 0 || data == nullptr)
            return 0;
        size_t count = 0;
        size_t i = 0;
#if defined(YAMS_SIMD_NEON)
        const uint8x16_t nl = vdupq_n_u8(static_cast<uint8_t>('\n'));
        // Accumulate 4x16B chunks into uint8x16_t lanes (vceqq_u8 returns 0xFF == -1, so
        // vsubq_u8 adds +1 per match). Flush every 60*4 = 240 adds (< 255) to prevent overflow.
        while (i + 64 <= size) {
            uint8x16_t acc = vdupq_n_u8(0);
            const size_t batchChunks = std::min<size_t>((size - i) / 64, 60);
            for (size_t b = 0; b < batchChunks; ++b, i += 64) {
                const auto* p = reinterpret_cast<const uint8_t*>(data + i);
                acc = vsubq_u8(acc, vceqq_u8(vld1q_u8(p), nl));
                acc = vsubq_u8(acc, vceqq_u8(vld1q_u8(p + 16), nl));
                acc = vsubq_u8(acc, vceqq_u8(vld1q_u8(p + 32), nl));
                acc = vsubq_u8(acc, vceqq_u8(vld1q_u8(p + 48), nl));
            }
#if defined(__aarch64__) || defined(_M_ARM64)
            count += static_cast<size_t>(vaddlvq_u8(acc));
#else
            uint16x8_t sum16 = vpaddlq_u8(acc);
            uint32x4_t sum32 = vpaddlq_u16(sum16);
            uint64x2_t sum64 = vpaddlq_u32(sum32);
            count += static_cast<size_t>(vgetq_lane_u64(sum64, 0) + vgetq_lane_u64(sum64, 1));
#endif
        }
        if (i + 16 <= size) {
            uint8x16_t acc = vdupq_n_u8(0);
            while (i + 16 <= size) {
                acc = vsubq_u8(acc,
                               vceqq_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(data + i)), nl));
                i += 16;
            }
#if defined(__aarch64__) || defined(_M_ARM64)
            count += static_cast<size_t>(vaddlvq_u8(acc));
#else
            uint16x8_t sum16 = vpaddlq_u8(acc);
            uint32x4_t sum32 = vpaddlq_u16(sum16);
            uint64x2_t sum64 = vpaddlq_u32(sum32);
            count += static_cast<size_t>(vgetq_lane_u64(sum64, 0) + vgetq_lane_u64(sum64, 1));
#endif
        }
#elif defined(YAMS_SIMD_AVX2)
        const __m256i nl = _mm256_set1_epi8('\n');
        const __m256i zero = _mm256_setzero_si256();
        while (i + 32 <= size) {
            __m256i acc = zero;
            const size_t batchChunks = std::min<size_t>((size - i) / 32, 240);
            for (size_t b = 0; b < batchChunks; ++b, i += 32) {
                const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
                acc = _mm256_sub_epi8(acc, _mm256_cmpeq_epi8(v, nl));
            }
            const __m256i sad = _mm256_sad_epu8(acc, zero);
            count += static_cast<size_t>(_mm256_extract_epi64(sad, 0)) +
                     static_cast<size_t>(_mm256_extract_epi64(sad, 1)) +
                     static_cast<size_t>(_mm256_extract_epi64(sad, 2)) +
                     static_cast<size_t>(_mm256_extract_epi64(sad, 3));
        }
#elif defined(YAMS_SIMD_SSE2)
        const __m128i nl = _mm_set1_epi8('\n');
        const __m128i zero = _mm_setzero_si128();
        while (i + 16 <= size) {
            __m128i acc = zero;
            const size_t batchChunks = std::min<size_t>((size - i) / 16, 240);
            for (size_t b = 0; b < batchChunks; ++b, i += 16) {
                const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(data + i));
                acc = _mm_sub_epi8(acc, _mm_cmpeq_epi8(v, nl));
            }
            const __m128i sad = _mm_sad_epu8(acc, zero);
            count += static_cast<size_t>(_mm_cvtsi128_si64(sad)) +
                     static_cast<size_t>(_mm_cvtsi128_si64(_mm_srli_si128(sad, 8)));
        }
#endif
        for (; i < size; ++i) {
            if (data[i] == '\n')
                ++count;
        }
        return count;
    }
};

} // namespace services
} // namespace app
} // namespace yams
