#include <spdlog/fmt/fmt.h>
#include <array>
#include <cstring>
#include <yams/common/crc32.h>
#include <yams/compression/compression_utils.h>

namespace yams::compression {

uint32_t calculateCRC32(std::span<const std::byte> data) {
    return yams::common::crc32(data);
}

uint32_t updateCRC32(uint32_t crc, std::span<const std::byte> data) {
    // Undo the final XOR of the previous computation, continue, re-apply.
    return yams::common::crc32Update(crc ^ 0xFFFFFFFFU, data) ^ 0xFFFFFFFFU;
}

size_t estimateCompressionRatio(std::span<const std::byte> data, CompressionAlgorithm algorithm) {
    // Sample the first 64KB for estimation
    const size_t sampleSize = std::min(data.size(), size_t(65536));
    const auto sample = data.subspan(0, sampleSize);

    // Count unique bytes for a rough estimate
    std::array<bool, 256> seen{};
    size_t uniqueBytes = 0;

    for (const auto& byte : sample) {
        const uint8_t b = static_cast<uint8_t>(byte);
        if (!seen[b]) {
            seen[b] = true;
            uniqueBytes++;
        }
    }

    // Estimate based on byte diversity and algorithm
    const double diversity = static_cast<double>(uniqueBytes) / 256.0;

    switch (algorithm) {
        case CompressionAlgorithm::Zstandard:
            // Zstandard typical ratios
            if (diversity < 0.1)
                return 10; // Very repetitive
            if (diversity < 0.3)
                return 5; // Somewhat repetitive
            if (diversity < 0.6)
                return 3; // Normal text/code
            if (diversity < 0.9)
                return 2; // Binary data
            return 1;     // Random/encrypted

        case CompressionAlgorithm::LZMA:
            // LZMA typically achieves better ratios
            if (diversity < 0.1)
                return 20;
            if (diversity < 0.3)
                return 8;
            if (diversity < 0.6)
                return 4;
            if (diversity < 0.9)
                return 2;
            return 1;

        case CompressionAlgorithm::None:
        default:
            return 1;
    }
}

Result<std::string> getCompressionStats(const CompressionResult& result) {
    const double ratio = result.ratio();
    const double reductionPercent = result.originalSize > 0 ? result.spaceSaved() * 100.0 : 0.0;

    const double throughputMBps = result.duration.count() > 0
                                      ? (static_cast<double>(result.originalSize) / (1024 * 1024)) /
                                            (static_cast<double>(result.duration.count()) / 1000.0)
                                      : 0.0;

    std::string algorithmName;
    switch (result.algorithm) {
        case CompressionAlgorithm::None:
            algorithmName = "None";
            break;
        case CompressionAlgorithm::Zstandard:
            algorithmName = "Zstandard";
            break;
        case CompressionAlgorithm::LZMA:
            algorithmName = "LZMA";
            break;
        default:
            algorithmName = "Unknown";
    }

    return fmt::format("Algorithm: {} (level {})\n"
                       "Original size: {} bytes\n"
                       "Compressed size: {} bytes\n"
                       "Compression ratio: {:.2f}x ({:.1f}% reduction)\n"
                       "Compression time: {}ms\n"
                       "Throughput: {:.2f} MB/s",
                       algorithmName, result.level, result.originalSize, result.compressedSize,
                       ratio, reductionPercent, result.duration.count(), throughputMBps);
}

const char* algorithmName(CompressionAlgorithm algorithm) noexcept {
    switch (algorithm) {
        case CompressionAlgorithm::None:
            return "None";
        case CompressionAlgorithm::Zstandard:
            return "Zstandard";
        case CompressionAlgorithm::LZMA:
            return "LZMA";
        default:
            return "Unknown";
    }
}

} // namespace yams::compression