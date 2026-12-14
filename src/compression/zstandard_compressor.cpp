#include "zstandard_compressor.h"
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <span>
#include <vector>
#include <yams/profiling.h>

namespace yams::compression {

namespace {
constexpr uint8_t ZSTD_DEFAULT_COMPRESSION_LEVEL = 3;
[[maybe_unused]] constexpr size_t MIN_DICT_SIZE = 1024;

/**
 * @brief Convert Zstandard error to Result error
 */
[[nodiscard]] Error makeZstdError(const char* operation, size_t code) {
    return Error{ErrorCode::CompressionError,
                 fmt::format("{} failed: {}", operation, ZSTD_getErrorName(code))};
}
} // namespace

//-----------------------------------------------------------------------------
// ZstandardCompressor::Impl
//-----------------------------------------------------------------------------

class ZstandardCompressor::Impl {
public:
    Impl() {
        // Create contexts with custom deleters
        cctx.reset(ZSTD_createCCtx());
        if (!cctx) {
            spdlog::error("Failed to create Zstandard compression context");
        }

        dctx.reset(ZSTD_createDCtx());
        if (!dctx) {
            spdlog::error("Failed to create Zstandard decompression context");
        }
    }

    ~Impl() = default;

    [[nodiscard]] Result<CompressionResult> compress(std::span<const std::byte> data,
                                                     uint8_t level) {
        std::lock_guard<std::mutex> lock(cctxMutex_);
        if (!cctx) {
            return Error{ErrorCode::InvalidState, "Compression context not initialized"};
        }

        // Use default level if 0
        if (level == 0) {
            level = ZSTD_DEFAULT_COMPRESSION_LEVEL;
        }

        // Validate level
        if (level < 1 || level > 22) {
            return Error{ErrorCode::InvalidArgument,
                         fmt::format("Invalid compression level: {}", level)};
        }

        // Get maximum compressed size
        const size_t maxSize = ZSTD_compressBound(data.size());
        std::vector<std::byte> compressed;
        try {
            compressed.resize(maxSize);
        } catch (const std::bad_alloc&) {
            return Error{
                ErrorCode::ResourceExhausted,
                fmt::format("Failed to allocate {} bytes for Zstandard compression", maxSize)};
        }

        auto start = std::chrono::steady_clock::now();

        // Perform compression
        const size_t result = ZSTD_compressCCtx(cctx.get(), compressed.data(), compressed.size(),
                                                data.data(), data.size(), level);

        if (ZSTD_isError(result)) {
            return makeZstdError("ZSTD_compressCCtx", result);
        }

        auto end = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);

        // Resize to actual compressed size
        compressed.resize(result);

        // If compression didn't help (output + 64-byte header >= input), return original
        // uncompressed
        constexpr size_t HEADER_OVERHEAD = 64;
        if (result + HEADER_OVERHEAD >= data.size()) {
            spdlog::debug(
                "Zstandard compression ineffective ({} >= {}), storing uncompressed in {}μs",
                result, data.size(), duration.count());
            return CompressionResult::makeUncompressed(
                data, std::chrono::duration_cast<std::chrono::milliseconds>(duration));
        }

        CompressionResult compResult;
        compResult.data = std::move(compressed);
        compResult.algorithm = CompressionAlgorithm::Zstandard;
        compResult.level = level;
        compResult.originalSize = data.size();
        compResult.compressedSize = result;
        compResult.duration = std::chrono::duration_cast<std::chrono::milliseconds>(duration);

        spdlog::debug(
            "Zstandard compressed {} bytes to {} bytes (ratio: {:.2f}x) in {}μs", data.size(),
            result,
            (result > 0 ? static_cast<double>(data.size()) / static_cast<double>(result) : 0.0),
            duration.count());

        return compResult;
    }

    [[nodiscard]] Result<std::vector<std::byte>>
    decompressBoundedLocked(std::span<const std::byte> data, size_t maxSize) {
        try {
            if (const size_t reset = ZSTD_DCtx_reset(dctx.get(), ZSTD_reset_session_only);
                ZSTD_isError(reset)) {
                return makeZstdError("ZSTD_DCtx_reset", reset);
            }
            std::vector<std::byte> out;
            std::vector<std::byte> chunk(ZSTD_DStreamOutSize());
            ZSTD_inBuffer in{data.data(), data.size(), 0};
            while (true) {
                ZSTD_outBuffer ob{chunk.data(), chunk.size(), 0};
                const size_t remaining = ZSTD_decompressStream(dctx.get(), &ob, &in);
                if (ZSTD_isError(remaining)) {
                    return makeZstdError("ZSTD_decompressStream", remaining);
                }
                if (ob.pos > maxSize - out.size()) {
                    return Error{
                        ErrorCode::InvalidData,
                        fmt::format("Zstandard data decompresses beyond the allowed {} bytes",
                                    maxSize)};
                }
                out.insert(out.end(), chunk.begin(),
                           chunk.begin() + static_cast<std::ptrdiff_t>(ob.pos));
                if (remaining == 0) {
                    return out;
                }
                if (in.pos == in.size && ob.pos == 0) {
                    return Error{ErrorCode::InvalidData, "Truncated Zstandard frame"};
                }
            }
        } catch (const std::bad_alloc&) {
            return Error{ErrorCode::ResourceExhausted,
                         "Out of memory during bounded Zstandard decompression"};
        }
    }

    [[nodiscard]] Result<std::vector<std::byte>> decompress(std::span<const std::byte> data,
                                                            size_t expectedSize) {
        std::lock_guard<std::mutex> lock(dctxMutex_);
        if (!dctx) {
            return Error{ErrorCode::InvalidState, "Decompression context not initialized"};
        }

        // Get the decompressed size. A caller-provided size usually comes from a storage header
        // that has no checksum of its own, so it must agree with the size the frame records
        // before it is allowed to size an allocation.
        const unsigned long long frameSize = ZSTD_getFrameContentSize(data.data(), data.size());
        if (frameSize == ZSTD_CONTENTSIZE_ERROR) {
            return Error{ErrorCode::InvalidData, "Not a valid Zstandard frame"};
        }
        const bool frameSizeKnown = frameSize != ZSTD_CONTENTSIZE_UNKNOWN;
        if (expectedSize != 0 && frameSizeKnown && frameSize != expectedSize) {
            return Error{ErrorCode::InvalidData,
                         fmt::format("Expected decompressed size {} disagrees with the Zstandard "
                                     "frame content size {}",
                                     expectedSize, frameSize)};
        }

        constexpr size_t kMaxAbsoluteSize = 16ULL * 1024 * 1024 * 1024; // 16 GiB explicit cap
        constexpr size_t kMaxDefaultSize = 256ULL * 1024 * 1024;        // 256 MiB untrusted cap
        constexpr size_t kMaxUpfrontAlloc = 16ULL * 1024 * 1024;        // 16 MiB upfront cap
        constexpr size_t kMaxUpfrontRatio = 8;
        constexpr size_t kMaxCompressionRatio = 1000;

        if (expectedSize > kMaxAbsoluteSize) {
            return Error{ErrorCode::InvalidData,
                         fmt::format("Reported decompressed size {} exceeds maximum allowed ({})",
                                     expectedSize, kMaxAbsoluteSize)};
        }

        // Unknown-size (streaming) frames: always decode incrementally so output grows only with
        // real decompressed bytes, capped by expectedSize or the safe default ceiling.
        if (!frameSizeKnown) {
            const size_t maxAllowed = expectedSize != 0 ? expectedSize : kMaxDefaultSize;
            return decompressBoundedLocked(data, maxAllowed);
        }

        const size_t maxAllowed = expectedSize != 0 ? expectedSize : kMaxDefaultSize;
        if (frameSize > maxAllowed) {
            return Error{ErrorCode::InvalidData,
                         fmt::format("Reported decompressed size {} exceeds maximum allowed ({})",
                                     frameSize, maxAllowed)};
        }

        const size_t decompressedSize = static_cast<size_t>(frameSize);

        // Ratio check when size comes only from the frame header (not caller-provided)
        if (expectedSize == 0) {
            const size_t maxByRatio = (data.size() <= maxAllowed / kMaxCompressionRatio)
                                          ? data.size() * kMaxCompressionRatio
                                          : maxAllowed;
            if (decompressedSize > maxByRatio) {
                return Error{ErrorCode::InvalidData,
                             fmt::format("Frame header claims {} bytes but compressed data is only "
                                         "{} bytes (ratio {}x exceeds limit)",
                                         decompressedSize, data.size(),
                                         decompressedSize / std::max(data.size(), size_t{1}))};
            }
        }

        // Never pre-allocate untrusted frameSize/expectedSize above a bounded upfront cap before
        // verifying decompression; route larger or high-ratio claims through streaming decode.
        const size_t byUpfrontRatio = (data.size() <= kMaxUpfrontAlloc / kMaxUpfrontRatio)
                                          ? data.size() * kMaxUpfrontRatio
                                          : kMaxUpfrontAlloc;
        const size_t upfrontCap = std::min(maxAllowed, std::max<size_t>(byUpfrontRatio, 4096));
        if (decompressedSize > upfrontCap) {
            return decompressBoundedLocked(data, decompressedSize);
        }

        std::vector<std::byte> decompressed;
        try {
            decompressed.resize(decompressedSize);
        } catch (const std::bad_alloc&) {
            return Error{ErrorCode::ResourceExhausted,
                         fmt::format("Failed to allocate {} bytes for Zstandard decompression",
                                     decompressedSize)};
        }

        const bool debugLog = spdlog::should_log(spdlog::level::debug);
        const auto start =
            debugLog ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

        // Perform decompression
        const size_t result = ZSTD_decompressDCtx(dctx.get(), decompressed.data(),
                                                  decompressed.size(), data.data(), data.size());

        if (ZSTD_isError(result)) {
            return makeZstdError("ZSTD_decompressDCtx", result);
        }

        // Resize to actual decompressed size
        decompressed.resize(result);

        if (debugLog) {
            const auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start);
            spdlog::debug("Zstandard decompressed {} bytes to {} bytes in {}μs", data.size(),
                          result, duration.count());
        }

        return decompressed;
    }

    // Thread-safe context management
    std::mutex cctxMutex_;
    std::mutex dctxMutex_;
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> cctx{nullptr, &ZSTD_freeCCtx};
    std::unique_ptr<ZSTD_DCtx, decltype(&ZSTD_freeDCtx)> dctx{nullptr, &ZSTD_freeDCtx};

    // Dictionary support (future)
    std::shared_ptr<ZSTD_CDict> cdict;
    std::shared_ptr<ZSTD_DDict> ddict;
};

//-----------------------------------------------------------------------------
// ZstandardCompressor
//-----------------------------------------------------------------------------

ZstandardCompressor::ZstandardCompressor() : pImpl(std::make_unique<Impl>()) {}

ZstandardCompressor::~ZstandardCompressor() = default;

Result<CompressionResult> ZstandardCompressor::compress(std::span<const std::byte> data,
                                                        uint8_t level) {
    YAMS_ZONE_SCOPED_N("ZstandardCompressor::compress");
    return pImpl->compress(data, level);
}

Result<std::vector<std::byte>> ZstandardCompressor::decompress(std::span<const std::byte> data,
                                                               size_t expectedSize) {
    YAMS_ZONE_SCOPED_N("ZstandardCompressor::decompress");
    return pImpl->decompress(data, expectedSize);
}

std::unique_ptr<IStreamingCompressor> ZstandardCompressor::createStreamCompressor(uint8_t level) {
    return std::make_unique<ZstandardStreamCompressor>(level);
}

std::unique_ptr<IStreamingDecompressor> ZstandardCompressor::createStreamDecompressor() {
    return std::make_unique<ZstandardStreamDecompressor>();
}

//-----------------------------------------------------------------------------
// ZstandardStreamCompressor::Impl
//-----------------------------------------------------------------------------

class ZstandardStreamCompressor::Impl {
public:
    explicit Impl(uint8_t level) : level_(level) {
        cstream.reset(ZSTD_createCStream());
        if (!cstream) {
            spdlog::error("Failed to create Zstandard compression stream");
            return;
        }

        // Initialize stream
        const size_t initResult =
            ZSTD_initCStream(cstream.get(), level_ == 0 ? ZSTD_DEFAULT_COMPRESSION_LEVEL : level_);
        if (ZSTD_isError(initResult)) {
            spdlog::error("Failed to initialize compression stream: {}",
                          ZSTD_getErrorName(initResult));
            cstream.reset();
        }
    }

    [[nodiscard]] Result<size_t> compress(std::span<const std::byte> input,
                                          std::span<std::byte> output, bool isLastChunk) {
        if (!cstream) {
            return Error{ErrorCode::InvalidState, "Compression stream not initialized"};
        }

        ZSTD_inBuffer inBuf{input.data(), input.size(), 0};
        ZSTD_outBuffer outBuf{output.data(), output.size(), 0};

        const ZSTD_EndDirective mode = isLastChunk ? ZSTD_e_end : ZSTD_e_continue;
        size_t remaining = 0;

        do {
            const size_t prevInPos = inBuf.pos;
            const size_t prevOutPos = outBuf.pos;
            remaining = ZSTD_compressStream2(cstream.get(), &outBuf, &inBuf, mode);
            if (ZSTD_isError(remaining)) {
                return makeZstdError("ZSTD_compressStream2", remaining);
            }
            const bool moreWork = (mode == ZSTD_e_end && remaining > 0) ||
                                  (mode == ZSTD_e_continue && inBuf.pos < inBuf.size);
            if (moreWork && (outBuf.pos == outBuf.size ||
                             (inBuf.pos == prevInPos && outBuf.pos == prevOutPos))) {
                return Error{ErrorCode::CompressionError,
                             "Output buffer too small for Zstandard streaming compression"};
            }
        } while ((mode == ZSTD_e_end && remaining > 0) ||
                 (mode == ZSTD_e_continue && inBuf.pos < inBuf.size));

        return outBuf.pos;
    }

    [[nodiscard]] Result<void> reset() {
        if (!cstream) {
            return Error{ErrorCode::InvalidState, "Compression stream not initialized"};
        }

        const size_t result = ZSTD_CCtx_reset(cstream.get(), ZSTD_reset_session_only);
        if (ZSTD_isError(result)) {
            return makeZstdError("ZSTD_CCtx_reset", result);
        }

        return {};
    }

    [[nodiscard]] size_t recommendedOutputSize(size_t /*inputSize*/) const {
        return ZSTD_CStreamOutSize();
    }

private:
    std::unique_ptr<ZSTD_CStream, decltype(&ZSTD_freeCStream)> cstream{nullptr, &ZSTD_freeCStream};
    uint8_t level_;
};

//-----------------------------------------------------------------------------
// ZstandardStreamCompressor
//-----------------------------------------------------------------------------

ZstandardStreamCompressor::ZstandardStreamCompressor(uint8_t level)
    : pImpl(std::make_unique<Impl>(level)) {}

ZstandardStreamCompressor::~ZstandardStreamCompressor() = default;

Result<void> ZstandardStreamCompressor::init(uint8_t /*level*/) {
    // Already initialized in constructor
    return {};
}

Result<size_t> ZstandardStreamCompressor::compress(std::span<const std::byte> input,
                                                   std::span<std::byte> output) {
    return pImpl->compress(input, output, false);
}

Result<size_t> ZstandardStreamCompressor::finish(std::span<std::byte> output) {
    std::span<const std::byte> empty{};
    return pImpl->compress(empty, output, true);
}

void ZstandardStreamCompressor::reset() {
    auto result = pImpl->reset();
    if (!result) {
        spdlog::error("Failed to reset stream: {}", result.error().message);
    }
}

size_t ZstandardStreamCompressor::recommendedOutputSize(size_t inputSize) const {
    return pImpl->recommendedOutputSize(inputSize);
}

//-----------------------------------------------------------------------------
// ZstandardStreamDecompressor::Impl
//-----------------------------------------------------------------------------

class ZstandardStreamDecompressor::Impl {
public:
    Impl() {
        dstream.reset(ZSTD_createDStream());
        if (!dstream) {
            spdlog::error("Failed to create Zstandard decompression stream");
            return;
        }

        const size_t initResult = ZSTD_initDStream(dstream.get());
        if (ZSTD_isError(initResult)) {
            spdlog::error("Failed to initialize decompression stream: {}",
                          ZSTD_getErrorName(initResult));
            dstream.reset();
        }
    }

    [[nodiscard]] Result<size_t> decompress(std::span<const std::byte> input,
                                            std::span<std::byte> output) {
        if (!dstream) {
            return Error{ErrorCode::InvalidState, "Decompression stream not initialized"};
        }

        ZSTD_inBuffer inBuf{input.data(), input.size(), 0};
        ZSTD_outBuffer outBuf{output.data(), output.size(), 0};

        const size_t result = ZSTD_decompressStream(dstream.get(), &outBuf, &inBuf);
        if (ZSTD_isError(result)) {
            return makeZstdError("ZSTD_decompressStream", result);
        }

        isComplete_ = (result == 0);
        return outBuf.pos;
    }

    [[nodiscard]] Result<void> reset() {
        if (!dstream) {
            return Error{ErrorCode::InvalidState, "Decompression stream not initialized"};
        }

        const size_t result = ZSTD_DCtx_reset(dstream.get(), ZSTD_reset_session_only);
        if (ZSTD_isError(result)) {
            return makeZstdError("ZSTD_DCtx_reset", result);
        }

        isComplete_ = false;
        return {};
    }

    [[nodiscard]] bool isComplete() const { return isComplete_; }

    [[nodiscard]] size_t recommendedOutputSize(size_t /*inputSize*/) const {
        return ZSTD_DStreamOutSize();
    }

private:
    std::unique_ptr<ZSTD_DStream, decltype(&ZSTD_freeDStream)> dstream{nullptr, &ZSTD_freeDStream};
    bool isComplete_{false};
};

//-----------------------------------------------------------------------------
// ZstandardStreamDecompressor
//-----------------------------------------------------------------------------

ZstandardStreamDecompressor::ZstandardStreamDecompressor() : pImpl(std::make_unique<Impl>()) {}

ZstandardStreamDecompressor::~ZstandardStreamDecompressor() = default;

Result<void> ZstandardStreamDecompressor::init() {
    // Already initialized in constructor
    return {};
}

Result<size_t> ZstandardStreamDecompressor::decompress(std::span<const std::byte> input,
                                                       std::span<std::byte> output) {
    return pImpl->decompress(input, output);
}

void ZstandardStreamDecompressor::reset() {
    auto result = pImpl->reset();
    if (!result) {
        spdlog::error("Failed to reset stream: {}", result.error().message);
    }
}

bool ZstandardStreamDecompressor::isFinished() const {
    return pImpl->isComplete();
}

size_t ZstandardStreamDecompressor::recommendedOutputSize(size_t inputSize) const {
    return pImpl->recommendedOutputSize(inputSize);
}

} // namespace yams::compression
