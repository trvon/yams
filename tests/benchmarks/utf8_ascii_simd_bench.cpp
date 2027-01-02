// Standalone micro-benchmark for UTF-8 validation/sanitization and ASCII lowercasing.
// Self-contained (header-only dependencies on utf8_utils.h and string_utils.h) with --json output
// and an FNV-1a 64-bit parity oracle across all workloads.

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <yams/common/string_utils.h>
#include <yams/common/utf8_utils.h>

namespace {

using Clock = std::chrono::steady_clock;

constexpr uint64_t kFnvOffset = 14695981039346656037ULL;
constexpr uint64_t kFnvPrime = 1099511628211ULL;

inline uint64_t fnv1aBytes(uint64_t h, std::string_view s) noexcept {
    for (char ch : s) {
        const auto c = static_cast<unsigned char>(ch);
        h ^= static_cast<uint64_t>(c);
        h *= kFnvPrime;
    }
    h ^= static_cast<uint64_t>(s.size());
    h *= kFnvPrime;
    return h;
}

inline uint64_t fnv1aU64(uint64_t h, uint64_t v) noexcept {
    h ^= v;
    h *= kFnvPrime;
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

std::string makePureAscii(size_t size, uint64_t seed) {
    XorShift64 rng(seed);
    std::string out;
    out.resize(size);
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 _-./:,;{}[]()\"'=\n";
    for (size_t i = 0; i < size; ++i) {
        out[i] = kAlphabet[rng.next() % kAlphabet.size()];
    }
    return out;
}

std::string makeProse98Ascii2Utf8(size_t size, uint64_t seed) {
    XorShift64 rng(seed);
    static constexpr std::array<std::string_view, 5> kUtf8 = {
        "\xC3\xA9",         // e-acute (2B)
        "\xC2\xA2",         // cent (2B)
        "\xE2\x82\xAC",     // euro (3B)
        "\xE2\x80\x94",     // em-dash (3B)
        "\xF0\x9F\x98\x80", // emoji (4B)
    };
    std::string out;
    out.reserve(size + 8);
    while (out.size() < size) {
        const uint64_t r = rng.next();
        if ((r % 125) == 0 && out.size() + 4 <= size) {
            out.append(kUtf8[(r >> 8) % kUtf8.size()]);
        } else {
            out.push_back(static_cast<char>(0x20 + (r % 95)));
        }
    }
    out.resize(size);
    return out;
}

std::string makeInvalidEarly(size_t size, uint64_t seed) {
    std::string out = makePureAscii(size, seed);
    if (size > 40) {
        out[37] = static_cast<char>(0xED);
        out[38] = static_cast<char>(0xA0);
        out[39] = static_cast<char>(0x80);
    }
    return out;
}

std::string makeInvalidLate(size_t size, uint64_t seed) {
    std::string out = makePureAscii(size, seed);
    if (size > 40) {
        out[size - 37] = static_cast<char>(0xF4);
        out[size - 36] = static_cast<char>(0x90);
        out[size - 35] = static_cast<char>(0x80);
        out[size - 34] = static_cast<char>(0x80);
    }
    return out;
}

std::string makeMixedInvalid2Pct(size_t size, uint64_t seed) {
    std::string out = makeProse98Ascii2Utf8(size, seed);
    XorShift64 rng(seed ^ 0xA5A5A5A5A5A5A5A5ULL);
    for (size_t i = 0; i < size; i += 50) {
        const size_t pos = i + (rng.next() % std::min<size_t>(50, size - i));
        out[pos] = static_cast<char>(0x80 + (rng.next() % 0x40));
    }
    return out;
}

template <class T> inline void doNotOptimize(const T& value) noexcept {
#if defined(__clang__) || defined(__GNUC__)
    asm volatile("" : : "r,m"(value) : "memory");
#else
    volatile auto sink = reinterpret_cast<uintptr_t>(&value);
    (void)sink;
#endif
}

struct WorkloadResult {
    std::string name;
    size_t bytesPerIter = 0;
    size_t iterations = 0;
    double elapsedSec = 0.0;
    double throughputMBs = 0.0;
    uint64_t oracle = 0;
};

template <class Fn>
WorkloadResult runWorkload(std::string name, size_t bytesPerIter, size_t targetBytes, Fn&& fn) {
    const size_t iters = std::max<size_t>(16, targetBytes / std::max<size_t>(1, bytesPerIter));

    // Warmup + parity oracle capture (1 deterministic pass)
    const uint64_t oracle = fn();
    for (size_t w = 0; w < 4; ++w) {
        uint64_t sink = fn();
        doNotOptimize(sink);
    }

    const auto start = Clock::now();
    uint64_t acc = 0;
    for (size_t i = 0; i < iters; ++i) {
        acc ^= fn();
    }
    const auto end = Clock::now();
    doNotOptimize(acc);

    const double sec = std::chrono::duration<double>(end - start).count();
    const double totalMB =
        static_cast<double>(bytesPerIter) * static_cast<double>(iters) / (1024.0 * 1024.0);
    return WorkloadResult{
        .name = std::move(name),
        .bytesPerIter = bytesPerIter,
        .iterations = iters,
        .elapsedSec = sec,
        .throughputMBs = sec > 0.0 ? totalMB / sec : 0.0,
        .oracle = oracle,
    };
}

std::string hexU64(uint64_t v) {
    std::ostringstream oss;
    oss << "0x" << std::hex << std::setw(16) << std::setfill('0') << v;
    return oss.str();
}

} // namespace

int main(int argc, char** argv) {
    bool jsonOut = false;
    size_t targetMB = 64;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "--json") {
            jsonOut = true;
        } else if (arg == "--mb" && i + 1 < argc) {
            targetMB = static_cast<size_t>(std::stoull(argv[++i]));
        }
    }
    const size_t targetBytes = targetMB * 1024ULL * 1024ULL;

    const std::string ascii4k = makePureAscii(4 * 1024, 0x1001);
    const std::string ascii64k = makePureAscii(64 * 1024, 0x1002);
    const std::string ascii1m = makePureAscii(1024 * 1024, 0x1003);
    const std::string prose64k = makeProse98Ascii2Utf8(64 * 1024, 0x2001);
    const std::string invalidEarly64k = makeInvalidEarly(64 * 1024, 0x3001);
    const std::string invalidLate64k = makeInvalidLate(64 * 1024, 0x3002);
    const std::string mixedInvalid64k = makeMixedInvalid2Pct(64 * 1024, 0x3003);

    std::vector<WorkloadResult> results;
    results.reserve(14);

    // 1. isValidUtf8
    results.push_back(runWorkload("isValidUtf8_ascii_4KB", ascii4k.size(), targetBytes, [&] {
        const bool ok = yams::common::isValidUtf8(ascii4k);
        return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
    }));
    results.push_back(runWorkload("isValidUtf8_ascii_64KB", ascii64k.size(), targetBytes, [&] {
        const bool ok = yams::common::isValidUtf8(ascii64k);
        return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
    }));
    results.push_back(runWorkload("isValidUtf8_ascii_1MB", ascii1m.size(), targetBytes, [&] {
        const bool ok = yams::common::isValidUtf8(ascii1m);
        return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
    }));
    results.push_back(runWorkload("isValidUtf8_prose98_64KB", prose64k.size(), targetBytes, [&] {
        const bool ok = yams::common::isValidUtf8(prose64k);
        return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
    }));
    results.push_back(
        runWorkload("isValidUtf8_invalid_early_64KB", invalidEarly64k.size(), targetBytes, [&] {
            const bool ok = yams::common::isValidUtf8(invalidEarly64k);
            return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
        }));
    results.push_back(
        runWorkload("isValidUtf8_invalid_late_64KB", invalidLate64k.size(), targetBytes, [&] {
            const bool ok = yams::common::isValidUtf8(invalidLate64k);
            return fnv1aU64(kFnvOffset, ok ? 1ULL : 0ULL);
        }));

    // 2. ensureValidUtf8
    std::string ensureStorage;
    results.push_back(runWorkload("ensureValidUtf8_ascii_64KB", ascii64k.size(), targetBytes, [&] {
        const auto v = yams::common::ensureValidUtf8(ascii64k, ensureStorage);
        return fnv1aU64(kFnvOffset, v.size() ^ (v.data() == ascii64k.data() ? 1ULL : 0ULL));
    }));
    results.push_back(
        runWorkload("ensureValidUtf8_prose98_64KB", prose64k.size(), targetBytes, [&] {
            const auto v = yams::common::ensureValidUtf8(prose64k, ensureStorage);
            return fnv1aU64(kFnvOffset, v.size() ^ (v.data() == prose64k.data() ? 1ULL : 0ULL));
        }));
    results.push_back(runWorkload(
        "ensureValidUtf8_invalid_late_64KB", invalidLate64k.size(), targetBytes / 2, [&] {
            const auto v = yams::common::ensureValidUtf8(invalidLate64k, ensureStorage);
            return fnv1aU64(kFnvOffset, v.size() ^ static_cast<unsigned char>(v[v.size() - 37]));
        }));

    // 3. sanitizeUtf8 & sanitizeUtf8Strict
    results.push_back(runWorkload("sanitizeUtf8_ascii_64KB", ascii64k.size(), targetBytes / 2, [&] {
        const auto out = yams::common::sanitizeUtf8(ascii64k);
        return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.front()) ^
                                        static_cast<unsigned char>(out.back()));
    }));
    results.push_back(
        runWorkload("sanitizeUtf8_prose98_64KB", prose64k.size(), targetBytes / 2, [&] {
            const auto out = yams::common::sanitizeUtf8(prose64k);
            return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.front()) ^
                                            static_cast<unsigned char>(out.back()));
        }));
    results.push_back(runWorkload(
        "sanitizeUtf8_mixed_invalid_64KB", mixedInvalid64k.size(), targetBytes / 2, [&] {
            const auto out = yams::common::sanitizeUtf8(mixedInvalid64k);
            return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.back()));
        }));
    results.push_back(runWorkload(
        "sanitizeUtf8Strict_mixed_invalid_64KB", mixedInvalid64k.size(), targetBytes / 2, [&] {
            const auto out = yams::common::sanitizeUtf8Strict(mixedInvalid64k);
            return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.back()));
        }));

    // 4. asciiToLowerCopy
    results.push_back(
        runWorkload("asciiToLowerCopy_ascii_4KB", ascii4k.size(), targetBytes / 2, [&] {
            const auto out = yams::common::asciiToLowerCopy(std::string_view(ascii4k));
            return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.front()) ^
                                            static_cast<unsigned char>(out.back()));
        }));
    results.push_back(
        runWorkload("asciiToLowerCopy_ascii_64KB", ascii64k.size(), targetBytes / 2, [&] {
            const auto out = yams::common::asciiToLowerCopy(std::string_view(ascii64k));
            return fnv1aU64(kFnvOffset, out.size() ^ static_cast<unsigned char>(out.front()) ^
                                            static_cast<unsigned char>(out.back()));
        }));

    // Full byte-for-byte FNV-1a parity oracle across all workloads (outside timed loops)
    uint64_t combinedOracle = kFnvOffset;
    combinedOracle = fnv1aU64(combinedOracle, yams::common::isValidUtf8(ascii4k) ? 1ULL : 0ULL);
    combinedOracle = fnv1aU64(combinedOracle, yams::common::isValidUtf8(ascii64k) ? 1ULL : 0ULL);
    combinedOracle = fnv1aU64(combinedOracle, yams::common::isValidUtf8(ascii1m) ? 1ULL : 0ULL);
    combinedOracle = fnv1aU64(combinedOracle, yams::common::isValidUtf8(prose64k) ? 1ULL : 0ULL);
    combinedOracle =
        fnv1aU64(combinedOracle, yams::common::isValidUtf8(invalidEarly64k) ? 1ULL : 0ULL);
    combinedOracle =
        fnv1aU64(combinedOracle, yams::common::isValidUtf8(invalidLate64k) ? 1ULL : 0ULL);
    combinedOracle =
        fnv1aBytes(combinedOracle, yams::common::ensureValidUtf8(ascii64k, ensureStorage));
    combinedOracle =
        fnv1aBytes(combinedOracle, yams::common::ensureValidUtf8(prose64k, ensureStorage));
    combinedOracle =
        fnv1aBytes(combinedOracle, yams::common::ensureValidUtf8(invalidLate64k, ensureStorage));
    combinedOracle = fnv1aBytes(combinedOracle, yams::common::sanitizeUtf8(ascii64k));
    combinedOracle = fnv1aBytes(combinedOracle, yams::common::sanitizeUtf8(prose64k));
    combinedOracle = fnv1aBytes(combinedOracle, yams::common::sanitizeUtf8(mixedInvalid64k));
    combinedOracle = fnv1aBytes(combinedOracle, yams::common::sanitizeUtf8Strict(mixedInvalid64k));
    combinedOracle =
        fnv1aBytes(combinedOracle, yams::common::asciiToLowerCopy(std::string_view(ascii4k)));
    combinedOracle =
        fnv1aBytes(combinedOracle, yams::common::asciiToLowerCopy(std::string_view(ascii64k)));

    if (jsonOut) {
        std::cout << "{\n";
        std::cout << "  \"fnv1a_oracle\": \"" << hexU64(combinedOracle) << "\",\n";
        std::cout << "  \"workloads\": [\n";
        for (size_t i = 0; i < results.size(); ++i) {
            const auto& r = results[i];
            std::cout << "    {\"name\": \"" << r.name << "\", \"bytes\": " << r.bytesPerIter
                      << ", \"iterations\": " << r.iterations << ", \"elapsed_sec\": " << std::fixed
                      << std::setprecision(6) << r.elapsedSec
                      << ", \"mb_per_sec\": " << std::setprecision(2) << r.throughputMBs << "}"
                      << (i + 1 < results.size() ? "," : "") << "\n";
        }
        std::cout << "  ]\n";
        std::cout << "}\n";
    } else {
        std::cout << "FNV-1a parity oracle: " << hexU64(combinedOracle) << "\n";
        std::cout << std::left << std::setw(40) << "Workload" << std::right << std::setw(12)
                  << "MB/s" << std::setw(12) << "Iters" << "\n";
        for (const auto& r : results) {
            std::cout << std::left << std::setw(40) << r.name << std::right << std::setw(12)
                      << std::fixed << std::setprecision(1) << r.throughputMBs << std::setw(12)
                      << r.iterations << "\n";
        }
    }
    return 0;
}
