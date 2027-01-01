#include <spdlog/spdlog.h>
#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <future>
#include <limits>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <zstd.h>
#ifndef _WIN32
#include <unistd.h>
#endif
#include "storage_key.h"

#include <yams/compression/compression_header.h>
#include <yams/compression/compression_stats.h>
#include <yams/compression/compression_utils.h>
#include <yams/compression/compressor_interface.h>
#include <yams/config/config_helpers.h>
#include <yams/crypto/hasher.h>
#include <yams/storage/compressed_storage_engine.h>

namespace yams::storage {

// Internal utilities
namespace {

Result<std::optional<compression::CompressionHeader>>
inspectStoredCompressionHeader(std::span<const std::byte> data) {
    auto parsed = compression::CompressionHeader::parse(data);
    if (!parsed) {
        return std::optional<compression::CompressionHeader>{std::nullopt};
    }

    const auto& header = parsed.value();
    if (header.version != compression::CompressionHeader::VERSION ||
        header.algorithm == static_cast<uint8_t>(compression::CompressionAlgorithm::None)) {
        return std::optional<compression::CompressionHeader>{std::nullopt};
    }
    if (header.compressedSize >
        std::numeric_limits<size_t>::max() - compression::CompressionHeader::SIZE) {
        return Error{ErrorCode::CorruptedData, "Truncated or malformed compressed object"};
    }
    const auto expectedSize =
        compression::CompressionHeader::SIZE + static_cast<size_t>(header.compressedSize);
    if (data.size() != expectedSize) {
        return Error{ErrorCode::CorruptedData, "Truncated or malformed compressed object"};
    }

    return std::optional<compression::CompressionHeader>{header};
}

std::optional<compression::CompressionHeader>
parseStoredCompressionHeader(std::span<const std::byte> data) {
    auto inspected = inspectStoredCompressionHeader(data);
    if (!inspected) {
        return std::nullopt;
    }
    return inspected.value();
}

bool isCompressedData(std::span<const std::byte> data) {
    return parseStoredCompressionHeader(data).has_value();
}

bool isLikelyIncompressible(std::span<const std::byte> data) noexcept {
    const auto n = data.size();
    if (n < 3) {
        return false;
    }
    const auto* b = reinterpret_cast<const uint8_t*>(data.data());

    // 2-3 byte magic headers: GZIP, JPEG, BZIP2
    if (b[0] == 0x1F && b[1] == 0x8B) {
        return true; // GZIP
    }
    if (b[0] == 0xFF && b[1] == 0xD8 && b[2] == 0xFF) {
        return true; // JPEG
    }
    if (b[0] == 'B' && b[1] == 'Z' && b[2] == 'h' && n >= 4 && b[3] >= '1' && b[3] <= '9') {
        return true; // BZIP2
    }

    if (n < 4) {
        return false;
    }

    // 4-byte magic headers: ZIP/JAR/APK, ZSTD, LZ4, OGG, FLAC, WOFF2, 7z, RAR, CNRK
    if ((b[0] == 'P' && b[1] == 'K' && b[2] == 0x03 && b[3] == 0x04) ||   // ZIP/JAR/APK
        (b[0] == 0x28 && b[1] == 0xB5 && b[2] == 0x2F && b[3] == 0xFD) || // ZSTD
        (b[0] == 0x04 && b[1] == 0x22 && b[2] == 0x4D && b[3] == 0x18) || // LZ4
        (b[0] == 'O' && b[1] == 'g' && b[2] == 'g' && b[3] == 'S') ||     // OGG
        (b[0] == 'f' && b[1] == 'L' && b[2] == 'a' && b[3] == 'C') ||     // FLAC
        (b[0] == 'w' && b[1] == 'O' && b[2] == 'F' && b[3] == '2') ||     // WOFF2
        (b[0] == '7' && b[1] == 'z' && b[2] == 0xBC && b[3] == 0xAF) ||   // 7z
        (b[0] == 'R' && b[1] == 'a' && b[2] == 'r' && b[3] == '!') ||     // RAR
        (b[0] == 'C' && b[1] == 'N' && b[2] == 'R' && b[3] == 'K')) {     // YAMS CNRK
        return true;
    }

    // 6-byte magic headers: GIF87a/GIF89a, XZ
    if (n >= 6) {
        if ((b[0] == 'G' && b[1] == 'I' && b[2] == 'F' && b[3] == '8' &&
             (b[4] == '7' || b[4] == '9') && b[5] == 'a') ||
            (b[0] == 0xFD && b[1] == '7' && b[2] == 'z' && b[3] == 'X' && b[4] == 'Z' &&
             b[5] == 0x00)) {
            return true;
        }
    }

    // 8-byte magic headers: PNG, ISO BMFF (MP4/MOV: 4-byte BE box size + "ftyp" at offset 4)
    if (n >= 8) {
        if ((b[0] == 0x89 && b[1] == 0x50 && b[2] == 0x4E && b[3] == 0x47 && b[4] == 0x0D &&
             b[5] == 0x0A && b[6] == 0x1A && b[7] == 0x0A) ||
            (b[0] == 0x00 && b[1] == 0x00 && b[4] == 'f' && b[5] == 't' && b[6] == 'y' &&
             b[7] == 'p')) {
            return true;
        }
    }

    // 12-byte magic header: WebP ("RIFF" + 4-byte size + "WEBP")
    if (n >= 12 && b[0] == 'R' && b[1] == 'I' && b[2] == 'F' && b[3] == 'F' && b[8] == 'W' &&
        b[9] == 'E' && b[10] == 'B' && b[11] == 'P') {
        return true;
    }

    return false;
}

} // anonymous namespace

/**
 * @brief Implementation class for CompressedStorageEngine
 */
class CompressedStorageEngine::Impl {
public:
    Impl(std::shared_ptr<IStorageEngine> underlying, Config config)
        : underlying_(std::move(underlying)), config_(std::move(config)),
          policy_(config_.policyRules), compressionEnabled_(config_.enableCompression),
          shutdownFlag_(false) {
        if (config_.asyncCompression) {
            startAsyncWorkers();
        }
    }

    ~Impl() { shutdown(); }

    enum class WriteMode : std::uint8_t { Store, Replace, ReplaceIfExists };

    Result<void> store(std::string_view hash, std::span<const std::byte> data) {
        return writeWithCompression(hash, data, WriteMode::Store);
    }

    Result<IStorageEngine::RawObject> retrieveRaw(std::string_view hash) const {
        auto raw = underlying_->retrieveRaw(hash);
        if (!raw) {
            return raw;
        }

        auto obj = std::move(raw.value());
        std::span<const std::byte> data{obj.data.data(), obj.data.size()};

        if (!obj.header) {
            obj.header = parseStoredCompressionHeader(data);
        }

        return obj;
    }

    Result<std::vector<std::byte>> retrieve(std::string_view hash) const {
        auto rawResult = retrieveRaw(hash);
        if (!rawResult) {
            return rawResult.error();
        }

        auto& obj = rawResult.value();
        std::span<const std::byte> data{obj.data.data(), obj.data.size()};
        std::vector<std::byte> decoded;
        if (!obj.header) {
            auto inspected = inspectStoredCompressionHeader(data);
            if (!inspected) {
                return inspected.error();
            }
            if (!inspected.value()) {
                decoded = std::move(obj.data);
            } else {
                auto decomp = decompressData(data);
                if (!decomp) {
                    return decomp.error();
                }
                decoded = std::move(decomp.value());
            }
        } else {
            auto decomp = decompressData(data);
            if (!decomp) {
                return decomp.error();
            }
            decoded = std::move(decomp.value());
        }

        if (underlying_ != nullptr && underlying_->isVerifyReadsEnabled() && !isManifestKey(hash)) {
            auto computed = crypto::SHA256Hasher::hash(std::span<const std::byte>(decoded));
            if (computed != hash) {
                spdlog::error("CompressedStorageEngine retrieve hash mismatch for {}: computed={}",
                              hash, computed);
                return Result<std::vector<std::byte>>(ErrorCode::HashMismatch);
            }
        }

        return decoded;
    }

    Result<bool> exists(std::string_view hash) const noexcept { return underlying_->exists(hash); }

    Result<void> replace(std::string_view hash, std::span<const std::byte> data) {
        return writeWithCompression(hash, data, WriteMode::Replace);
    }

    Result<void> replaceIfExists(std::string_view hash, std::span<const std::byte> data) {
        return writeWithCompression(hash, data, WriteMode::ReplaceIfExists);
    }

    bool hasUnderlying() const noexcept { return underlying_ != nullptr; }

    Result<void> verifyUnderlying() const {
        return underlying_
                   ? underlying_->verifyStorage()
                   : Result<void>(Error{ErrorCode::InvalidState,
                                        "CompressedStorageEngine has no underlying storage"});
    }

    Result<void> compactUnderlying() {
        return underlying_
                   ? underlying_->compactStorage()
                   : Result<void>(Error{ErrorCode::InvalidState,
                                        "CompressedStorageEngine has no underlying storage"});
    }

    [[nodiscard]] bool isUnderlyingVerifyReadsEnabled() const noexcept {
        return underlying_ && underlying_->isVerifyReadsEnabled();
    }

    [[nodiscard]] std::optional<std::filesystem::path> underlyingBasePath() const {
        return underlying_ ? underlying_->storageBasePath() : std::nullopt;
    }

    Result<void> remove(std::string_view hash) { return underlying_->remove(hash); }

    Result<uint64_t> size(std::string_view hash) {
        auto rawResult = retrieveRaw(hash);
        if (!rawResult) {
            if (rawResult.error().code == ErrorCode::NotFound) {
                return Error(ErrorCode::NotFound);
            }
            return rawResult.error();
        }

        const auto& obj = rawResult.value();
        if (obj.header) {
            return obj.header->uncompressedSize;
        }

        auto inspected = inspectStoredCompressionHeader(
            std::span<const std::byte>{obj.data.data(), obj.data.size()});
        if (!inspected) {
            return inspected.error();
        }
        if (inspected.value()) {
            return inspected.value()->uncompressedSize;
        }

        return obj.data.size();
    }

    // Note: list(), stats(), and compact() methods removed as they're not part of the StorageEngine
    // interface

    StorageStats getStats() const noexcept { return underlying_->getStats(); }

    Result<uint64_t> getStorageSize() const { return underlying_->getStorageSize(); }

    Result<std::vector<std::string>> list(std::string_view prefix) const {
        return underlying_->list(prefix);
    }

    Result<uint64_t> getBlockSize(std::string_view hash) const {
        return underlying_->getBlockSize(hash);
    }

    Result<IStorageEngine::BlockSizeInfo> getBlockSizes(std::string_view hash) const {
        return underlying_->getBlockSizes(hash);
    }

    bool underlyingSupportsPackedSegments() const noexcept {
        return underlying_ && underlying_->supportsPackedSegments();
    }

    // Async operations - delegate to underlying storage
    std::future<Result<void>> storeAsync(std::string_view hash, std::span<const std::byte> data) {
        // For simplicity, run synchronously in thread - could be optimized
        return std::async(std::launch::async,
                          [this, hash = std::string(hash),
                           data = std::vector<std::byte>(data.begin(), data.end())] {
                              return this->store(hash, std::span<const std::byte>(data));
                          });
    }

    std::future<Result<IStorageEngine::RawObject>> retrieveRawAsync(std::string_view hash) const {
        return std::async(std::launch::async,
                          [this, hash = std::string(hash)] { return this->retrieveRaw(hash); });
    }

    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view hash) const {
        return std::async(std::launch::async,
                          [this, hash = std::string(hash)] { return this->retrieve(hash); });
    }

    // Batch operations
    struct PreparedBatch {
        std::vector<std::pair<std::string, std::vector<std::byte>>> encoded;
        bool useEncoded{false};
    };

    PreparedBatch
    prepareBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
        PreparedBatch prepared;
        if (!compressionEnabled_) {
            return prepared;
        }

        const auto compressionFloor =
            std::max(config_.compressionThreshold, policy_.rules().neverCompressBelow);
        bool needsEncoding = false;
        std::size_t precompressedFiles = 0;
        std::size_t precompressedBytes = 0;
        for (const auto& [_, data] : items) {
            if (isCompressedData(data)) {
                ++precompressedFiles;
                precompressedBytes += data.size();
            } else if (data.size() >= compressionFloor && !isLikelyIncompressible(data)) {
                needsEncoding = true;
            }
        }
        if (precompressedFiles > 0) {
            totalCompressedFiles_.fetch_add(precompressedFiles, std::memory_order_relaxed);
            totalCompressedBytes_.fetch_add(precompressedBytes, std::memory_order_relaxed);
        }
        if (!needsEncoding) {
            return prepared;
        }

        prepared.useEncoded = true;
        prepared.encoded.reserve(items.size());
        const auto level =
            config_.policyRules.defaultZstdLevel == 0 ? 3 : config_.policyRules.defaultZstdLevel;
        const auto decision = compression::CompressionDecision::compress(
            compression::CompressionAlgorithm::Zstandard, level, "eager batch compression");
        for (const auto& [hash, data] : items) {
            if (isCompressedData(data) || data.size() < compressionFloor ||
                isLikelyIncompressible(data)) {
                prepared.encoded.emplace_back(hash, data);
                continue;
            }

            auto compressed = compressData(data, decision);
            if (!compressed) {
                spdlog::warn("Compression failed for hash {}, storing uncompressed: {}", hash,
                             compressed.error().message);
                prepared.encoded.emplace_back(hash, data);
                continue;
            }
            prepared.encoded.emplace_back(hash, std::move(compressed).value());
        }
        return prepared;
    }

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
        if (items.empty()) {
            return {};
        }
        auto prepared = prepareBatch(items);
        return underlying_->storeBatch(prepared.useEncoded ? prepared.encoded : items);
    }

    std::vector<Result<uint64_t>>
    storeBatchWithSizes(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
        if (items.empty()) {
            return {};
        }
        auto prepared = prepareBatch(items);
        return underlying_->storeBatchWithSizes(prepared.useEncoded ? prepared.encoded : items);
    }

    compression::CompressionStats getCompressionStats() const {
        compression::CompressionStats snapshot;
        snapshot.totalCompressedFiles.store(totalCompressedFiles_.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        snapshot.totalUncompressedFiles.store(
            totalUncompressedFiles_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        snapshot.totalCompressedBytes.store(totalCompressedBytes_.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        snapshot.totalUncompressedBytes.store(
            totalUncompressedBytes_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        snapshot.totalSpaceSaved.store(totalSpaceSaved_.load(std::memory_order_relaxed),
                                       std::memory_order_relaxed);
        snapshot.cacheHits.store(cacheHits_.load(std::memory_order_relaxed),
                                 std::memory_order_relaxed);
        snapshot.cacheMisses.store(cacheMisses_.load(std::memory_order_relaxed),
                                   std::memory_order_relaxed);
        snapshot.cacheEvictions.store(cacheEvictions_.load(std::memory_order_relaxed),
                                      std::memory_order_relaxed);
        snapshot.backgroundCompressions.store(
            backgroundCompressions_.load(std::memory_order_relaxed), std::memory_order_relaxed);
        snapshot.onDemandCompressions.store(onDemandCompressions_.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        snapshot.peakMemoryUsageBytes.store(peakMemoryUsageBytes_.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        snapshot.currentWorkerThreads.store(currentWorkerThreads_.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        snapshot.queuedCompressions.store(queuedCompressions_.load(std::memory_order_relaxed),
                                          std::memory_order_relaxed);
        snapshot.startTime = statsStartTime_;
        snapshot.lastResetTime = statsStartTime_;

        auto copyAlgo = [&](compression::CompressionAlgorithm algo, const AtomicAlgoStats& src) {
            if (!src.touched.load(std::memory_order_relaxed)) {
                return;
            }
            auto& dst = snapshot.algorithmStats[algo];
            dst.filesCompressed.store(src.filesCompressed.load(std::memory_order_relaxed),
                                      std::memory_order_relaxed);
            dst.filesDecompressed.store(src.filesDecompressed.load(std::memory_order_relaxed),
                                        std::memory_order_relaxed);
            dst.bytesInput.store(src.bytesInput.load(std::memory_order_relaxed),
                                 std::memory_order_relaxed);
            dst.bytesOutput.store(src.bytesOutput.load(std::memory_order_relaxed),
                                  std::memory_order_relaxed);
            dst.compressionTimeMs.store(src.compressionTimeMs.load(std::memory_order_relaxed),
                                        std::memory_order_relaxed);
            dst.decompressionTimeMs.store(src.decompressionTimeMs.load(std::memory_order_relaxed),
                                          std::memory_order_relaxed);
            dst.compressionErrors.store(src.compressionErrors.load(std::memory_order_relaxed),
                                        std::memory_order_relaxed);
            dst.decompressionErrors.store(src.decompressionErrors.load(std::memory_order_relaxed),
                                          std::memory_order_relaxed);
        };
        copyAlgo(compression::CompressionAlgorithm::Zstandard, zstdAlgoStats_);
        copyAlgo(compression::CompressionAlgorithm::None, noneAlgoStats_);

        std::lock_guard lock(otherAlgoStatsMutex_);
        for (const auto& [algo, stats] : otherAlgoStats_) {
            snapshot.algorithmStats[algo] = stats;
        }
        return snapshot;
    }

    Result<void> compressExisting(std::string_view hash, bool force) {
        auto rawResult = underlying_->retrieveRaw(hash);
        if (!rawResult) {
            return rawResult.error();
        }

        auto& obj = rawResult.value();
        std::span<const std::byte> data{obj.data.data(), obj.data.size()};

        // Check if already compressed
        if (obj.header || isCompressedData(data)) {
            return Error(ErrorCode::InvalidState, "Data is already compressed");
        }

        // Create metadata for policy
        api::ContentMetadata metadata{.id = std::string(hash),
                                      .name = "",
                                      .size = data.size(),
                                      .mimeType = "application/octet-stream",
                                      .contentHash = std::string(hash),
                                      .createdAt = std::chrono::system_clock::now(),
                                      .modifiedAt = std::chrono::system_clock::now(),
                                      .accessedAt = std::chrono::system_clock::now(),
                                      .tags = {}};

        compression::AccessPattern pattern{.lastAccessed = metadata.createdAt,
                                           .created = metadata.createdAt,
                                           .accessCount = 1,
                                           .readCount = 0,
                                           .writeCount = 0};

        // Check policy or force
        compression::CompressionDecision decision;
        if (force) {
            decision.shouldCompress = true;
            decision.algorithm = compression::CompressionAlgorithm::Zstandard;
            decision.level = 3;
        } else {
            decision = policy_.shouldCompress(metadata, pattern);
            if (!decision.shouldCompress) {
                return Error(ErrorCode::InvalidState, "Policy rejects compression");
            }
        }

        // Compress
        auto compressedResult = compressData(data, decision);
        if (!compressedResult) {
            return compressedResult.error();
        }

        // Replace with compressed version only if the block still exists (avoid resurrecting
        // blocks deleted by concurrent GC).
        const auto& compressed = compressedResult.value();
        return underlying_->replaceIfExists(hash, std::span<const std::byte>(compressed));
    }

    Result<void> decompressExisting(std::string_view hash) {
        auto rawResult = underlying_->retrieveRaw(hash);
        if (!rawResult) {
            return rawResult.error();
        }

        auto& obj = rawResult.value();
        std::span<const std::byte> data{obj.data.data(), obj.data.size()};

        // Check if compressed
        if (!(obj.header || isCompressedData(data))) {
            return Error(ErrorCode::InvalidState, "Data is not compressed");
        }

        // Decompress
        auto decompressedResult = decompressData(data);
        if (!decompressedResult) {
            return decompressedResult.error();
        }

        // Replace with decompressed version only if the block still exists.
        const auto& decompressed = decompressedResult.value();
        return underlying_->replaceIfExists(hash, std::span<const std::byte>(decompressed));
    }

    void setPolicyRules(compression::CompressionPolicy::Rules rules) {
        policy_.updateRules(std::move(rules));
    }

    compression::CompressionPolicy::Rules getPolicyRules() const { return policy_.rules(); }

    void setCompressionEnabled(bool enable) { compressionEnabled_ = enable; }

    bool isCompressionEnabled() const { return compressionEnabled_; }

    Result<size_t> triggerCompressionScan() {
        if (!config_.asyncCompression) {
            return Error(ErrorCode::InvalidState, "Async compression is disabled");
        }

        auto keys = underlying_->list();
        if (!keys) {
            return keys.error();
        }

        const auto compressionFloor =
            std::max(config_.compressionThreshold, policy_.rules().neverCompressBelow);
        size_t queued = 0;
        size_t queueDepth = 0;

        for (const auto& key : keys.value()) {
            auto raw = underlying_->retrieveRaw(key);
            if (!raw) {
                if (raw.error().code == ErrorCode::ChunkNotFound ||
                    raw.error().code == ErrorCode::NotFound) {
                    continue;
                }
                return raw.error();
            }

            const auto& object = raw.value();
            std::span<const std::byte> data{object.data.data(), object.data.size()};
            if (object.header || isCompressedData(data) || data.size() < compressionFloor ||
                isLikelyIncompressible(data)) {
                continue;
            }

            {
                std::lock_guard lock(asyncMutex_);
                if (shutdownFlag_) {
                    return Error{ErrorCode::SystemShutdown,
                                 "Async compression workers are shut down"};
                }
                if (asyncQueue_.size() >= config_.maxAsyncQueue) {
                    break;
                }
                asyncQueue_.push(AsyncJob{AsyncJob::Type::Compress, key});
                queueDepth = asyncQueue_.size();
                ++queued;
            }
        }

        queuedCompressions_.store(queueDepth, std::memory_order_relaxed);
        if (queued > 0) {
            asyncCV_.notify_all();
        }
        return queued;
    }

    bool waitForAsyncOperations(std::chrono::milliseconds timeout) {
        std::unique_lock lock(asyncMutex_);
        return asyncCV_.wait_for(lock, timeout,
                                 [this] { return asyncQueue_.empty() && activeJobs_ == 0; });
    }

#ifdef YAMS_TESTING
    Result<void> testing_enqueueCompressionJob(std::string_view hash) {
        size_t queuedJobs = 0;
        {
            std::lock_guard lock(asyncMutex_);
            if (shutdownFlag_) {
                return Error{ErrorCode::SystemShutdown, "Async compression workers are shut down"};
            }
            if (asyncQueue_.size() >= config_.maxAsyncQueue) {
                return Error{ErrorCode::ResourceExhausted, "Async compression queue is full"};
            }
            asyncQueue_.push(AsyncJob{AsyncJob::Type::Compress, std::string(hash)});
            queuedJobs = asyncQueue_.size();
        }

        queuedCompressions_.store(queuedJobs, std::memory_order_relaxed);
        asyncCV_.notify_one();
        return {};
    }

    size_t testing_asyncQueueDepth() {
        std::lock_guard lock(asyncMutex_);
        return asyncQueue_.size();
    }

    void testing_shutdownAsyncWorkers() { shutdown(); }
#endif

private:
    struct AsyncJob {
        enum class Type { Compress, Decompress };
        Type type;
        std::string key;
    };

    std::shared_ptr<IStorageEngine> underlying_;
    Config config_;
    compression::CompressionPolicy policy_;
    std::atomic<bool> compressionEnabled_;

    // Lock-free hot-path statistics (assembled on demand in getCompressionStats())
    struct AtomicAlgoStats {
        std::atomic<uint64_t> filesCompressed{0};
        std::atomic<uint64_t> filesDecompressed{0};
        std::atomic<uint64_t> bytesInput{0};
        std::atomic<uint64_t> bytesOutput{0};
        std::atomic<uint64_t> compressionTimeMs{0};
        std::atomic<uint64_t> decompressionTimeMs{0};
        std::atomic<uint64_t> compressionErrors{0};
        std::atomic<uint64_t> decompressionErrors{0};
        std::atomic<bool> touched{false};
    };

    mutable std::atomic<uint64_t> totalCompressedFiles_{0};
    mutable std::atomic<uint64_t> totalUncompressedFiles_{0};
    mutable std::atomic<uint64_t> totalCompressedBytes_{0};
    mutable std::atomic<uint64_t> totalUncompressedBytes_{0};
    mutable std::atomic<uint64_t> totalSpaceSaved_{0};
    mutable std::atomic<uint64_t> cacheHits_{0};
    mutable std::atomic<uint64_t> cacheMisses_{0};
    mutable std::atomic<uint64_t> cacheEvictions_{0};
    mutable std::atomic<uint64_t> backgroundCompressions_{0};
    mutable std::atomic<uint64_t> onDemandCompressions_{0};
    mutable std::atomic<uint64_t> peakMemoryUsageBytes_{0};
    mutable std::atomic<uint64_t> currentWorkerThreads_{0};
    mutable std::atomic<uint64_t> queuedCompressions_{0};
    mutable AtomicAlgoStats zstdAlgoStats_;
    mutable AtomicAlgoStats noneAlgoStats_;
    mutable std::unordered_map<compression::CompressionAlgorithm, compression::AlgorithmStats>
        otherAlgoStats_;
    mutable std::mutex otherAlgoStatsMutex_;
    std::chrono::system_clock::time_point statsStartTime_{std::chrono::system_clock::now()};

    // Async compression
    std::vector<std::thread> workers_;
    std::queue<AsyncJob> asyncQueue_;
    std::mutex asyncMutex_;
    std::condition_variable asyncCV_;
    std::atomic<bool> shutdownFlag_;
    std::atomic<size_t> activeJobs_{0};

    AtomicAlgoStats* fastAlgoStats(compression::CompressionAlgorithm algo) const noexcept {
        if (algo == compression::CompressionAlgorithm::Zstandard) {
            return &zstdAlgoStats_;
        }
        if (algo == compression::CompressionAlgorithm::None) {
            return &noneAlgoStats_;
        }
        return nullptr;
    }

    void recordAlgoCompression(compression::CompressionAlgorithm algo,
                               const compression::CompressionResult& result) const {
        if (auto* fast = fastAlgoStats(algo)) {
            fast->touched.store(true, std::memory_order_relaxed);
            fast->filesCompressed.fetch_add(1, std::memory_order_relaxed);
            fast->bytesInput.fetch_add(result.originalSize, std::memory_order_relaxed);
            fast->bytesOutput.fetch_add(result.compressedSize, std::memory_order_relaxed);
            const auto ms =
                static_cast<uint64_t>(result.duration.count() < 0 ? 0L : result.duration.count());
            fast->compressionTimeMs.fetch_add(ms, std::memory_order_relaxed);
            return;
        }
        std::lock_guard lock(otherAlgoStatsMutex_);
        otherAlgoStats_[algo].recordCompression(result);
    }

    void recordAlgoCompressionError(compression::CompressionAlgorithm algo) const {
        if (auto* fast = fastAlgoStats(algo)) {
            fast->touched.store(true, std::memory_order_relaxed);
            fast->compressionErrors.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        std::lock_guard lock(otherAlgoStatsMutex_);
        otherAlgoStats_[algo].compressionErrors.fetch_add(1, std::memory_order_relaxed);
    }

    void recordAlgoDecompression(compression::CompressionAlgorithm algo, size_t inputSize,
                                 size_t outputSize, std::chrono::milliseconds duration) const {
        if (auto* fast = fastAlgoStats(algo)) {
            fast->touched.store(true, std::memory_order_relaxed);
            fast->filesDecompressed.fetch_add(1, std::memory_order_relaxed);
            const auto ms = static_cast<uint64_t>(duration.count() < 0 ? 0L : duration.count());
            fast->decompressionTimeMs.fetch_add(ms, std::memory_order_relaxed);
            return;
        }
        std::lock_guard lock(otherAlgoStatsMutex_);
        otherAlgoStats_[algo].recordDecompression(inputSize, outputSize, duration);
    }

    void recordAlgoDecompressionError(compression::CompressionAlgorithm algo) const {
        if (auto* fast = fastAlgoStats(algo)) {
            fast->touched.store(true, std::memory_order_relaxed);
            fast->decompressionErrors.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        std::lock_guard lock(otherAlgoStatsMutex_);
        otherAlgoStats_[algo].decompressionErrors.fetch_add(1, std::memory_order_relaxed);
    }

    Result<void> writeWithCompression(std::string_view hash, std::span<const std::byte> data,
                                      WriteMode mode) {
        auto writeUnderlying = [&](std::span<const std::byte> payload) -> Result<void> {
            switch (mode) {
                case WriteMode::Store:
                    return underlying_->store(hash, payload);
                case WriteMode::Replace:
                    return underlying_->replace(hash, payload);
                case WriteMode::ReplaceIfExists:
                    return underlying_->replaceIfExists(hash, payload);
            }
            return underlying_->store(hash, payload);
        };

        if (!compressionEnabled_) {
            return writeUnderlying(data);
        }

        if (isCompressedData(data)) {
            totalCompressedFiles_.fetch_add(1, std::memory_order_relaxed);
            totalCompressedBytes_.fetch_add(data.size(), std::memory_order_relaxed);
            return writeUnderlying(data);
        }

        const auto compressionFloor =
            std::max(config_.compressionThreshold, policy_.rules().neverCompressBelow);
        if (data.size() < compressionFloor || isLikelyIncompressible(data)) {
            return writeUnderlying(data);
        }

        auto level =
            config_.policyRules.defaultZstdLevel == 0 ? 3 : config_.policyRules.defaultZstdLevel;
        auto decision = compression::CompressionDecision::compress(
            compression::CompressionAlgorithm::Zstandard, level, "eager compression");

        // Compress data
        auto compressedResult = compressData(data, decision);
        if (!compressedResult) {
            spdlog::warn("Compression failed for hash {}, storing uncompressed: {}", hash,
                         compressedResult.error().message);
            return writeUnderlying(data);
        }

        // Store compressed data
        const auto& compressed = compressedResult.value();
        return writeUnderlying(std::span<const std::byte>(compressed));
    }

    template <typename DecisionType>
    Result<std::vector<std::byte>> compressData(std::span<const std::byte> data,
                                                const DecisionType& decision) {
        auto& registry = compression::CompressionRegistry::instance();
        auto* compressor = registry.getThreadLocalCompressor(decision.algorithm);
        if (!compressor) {
            return Result<std::vector<std::byte>>(
                Error{ErrorCode::InvalidArgument, "Compressor not available"});
        }

        auto result = compressor->compress(data, decision.level);
        if (!result) {
            recordAlgoCompressionError(decision.algorithm);
            return result.error();
        }

        const auto& compressionResult = result.value();

        // If compressor returned None (compression was ineffective), return original data
        if (compressionResult.algorithm == compression::CompressionAlgorithm::None) {
            return std::vector<std::byte>(data.begin(), data.end());
        }

        // Create header
        compression::CompressionHeader header;
        header.magic = compression::CompressionHeader::MAGIC;
        header.version = compression::CompressionHeader::VERSION;
        header.algorithm = static_cast<uint8_t>(decision.algorithm);
        header.level = decision.level;
        header.uncompressedSize = data.size();
        header.compressedSize = compressionResult.compressedSize;
        header.uncompressedCRC32 = compression::calculateCRC32(data);
        header.compressedCRC32 =
            compression::calculateCRC32(std::span<const std::byte>(compressionResult.data));
        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
        header.timestamp = now_ns < 0 ? 0ULL : static_cast<uint64_t>(now_ns);
        header.flags = 0;
        header.reserved1 = 0;
        std::memset(header.reserved2, 0, sizeof(header.reserved2));

        // Combine header and compressed data
        std::vector<std::byte> output;
        output.resize(sizeof(header) + compressionResult.data.size());
        std::memcpy(output.data(), &header, sizeof(header));
        std::memcpy(output.data() + sizeof(header), compressionResult.data.data(),
                    compressionResult.data.size());

        // Store the original bytes when header overhead erases the compression win. This avoids
        // negative/underflowed savings and keeps content-addressed storage smaller.
        if (output.size() >= data.size()) {
            return std::vector<std::byte>(data.begin(), data.end());
        }

        // Update local statistics (lock-free relaxed atomics)
        totalCompressedFiles_.fetch_add(1, std::memory_order_relaxed);
        totalCompressedBytes_.fetch_add(output.size(), std::memory_order_relaxed);
        totalUncompressedBytes_.fetch_add(data.size(), std::memory_order_relaxed);
        totalSpaceSaved_.fetch_add(data.size() - output.size(), std::memory_order_relaxed);
        recordAlgoCompression(decision.algorithm, compressionResult);
        onDemandCompressions_.fetch_add(1, std::memory_order_relaxed);

        return output;
    }

    Result<std::vector<std::byte>> decompressData(std::span<const std::byte> data) const {
        if (data.size() < sizeof(compression::CompressionHeader)) {
            return Error(ErrorCode::CorruptedData, "Data too small for compressed format");
        }

        // Parse and validate header
        auto parsedHeader = parseStoredCompressionHeader(data);
        if (!parsedHeader) {
            return Error(ErrorCode::CorruptedData, "Invalid compression block header or size");
        }
        const auto header = *parsedHeader;

        if (header.version != compression::CompressionHeader::VERSION) {
            return Error(ErrorCode::InvalidArgument,
                         "Unsupported compression version: " + std::to_string(header.version));
        }

        // Extract compressed data
        std::span<const std::byte> compressedData{data.data() +
                                                      compression::CompressionHeader::SIZE,
                                                  static_cast<size_t>(header.compressedSize)};

        const auto compressedCRC = compression::calculateCRC32(compressedData);
        if (compressedCRC != header.compressedCRC32) {
            cacheEvictions_.fetch_add(1, std::memory_order_relaxed);
            return Error(ErrorCode::HashMismatch, "Compressed data CRC mismatch");
        }

        // Get decompressor
        auto algorithm = static_cast<compression::CompressionAlgorithm>(header.algorithm);
        auto& registry = compression::CompressionRegistry::instance();
        auto* decompressor = registry.getThreadLocalCompressor(algorithm);
        if (!decompressor) {
            return Result<std::vector<std::byte>>(
                Error{ErrorCode::InvalidArgument, "Decompressor not available"});
        }

        // Decompress
        auto start = std::chrono::steady_clock::now();
        auto result = decompressor->decompress(compressedData, header.uncompressedSize);
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);

        if (!result) {
            recordAlgoDecompressionError(algorithm);
            return result.error();
        }

        const auto uncompressedCRC =
            compression::calculateCRC32(std::span<const std::byte>(result.value()));
        if (uncompressedCRC != header.uncompressedCRC32) {
            return Error(ErrorCode::HashMismatch, "Decompressed data CRC mismatch");
        }

        // Update statistics (lock-free relaxed atomics)
        recordAlgoDecompression(algorithm, compressedData.size(), result.value().size(), duration);

        return result;
    }

    void startAsyncWorkers() {
        // Default to half the system cores; allow env override; clamp to [1,64]
        size_t numWorkers = std::max<size_t>(1, std::thread::hardware_concurrency() / 2);
        if (const auto s = yams::config::getenv_optional("YAMS_COMPRESSION_WORKERS")) {
            const long v = std::strtol(s->c_str(), nullptr, 10);
            if (v > 0)
                numWorkers = static_cast<size_t>(v);
        }
        if (numWorkers > 64)
            numWorkers = 64;

        for (size_t i = 0; i < numWorkers; ++i) {
            workers_.emplace_back([this] { asyncWorker(); });
        }

        currentWorkerThreads_.store(numWorkers, std::memory_order_relaxed);
    }

    void asyncWorker() {
        while (!shutdownFlag_) {
            AsyncJob job;

            {
                std::unique_lock lock(asyncMutex_);
                asyncCV_.wait(lock, [this] { return !asyncQueue_.empty() || shutdownFlag_; });

                if (shutdownFlag_) {
                    break;
                }

                job = std::move(asyncQueue_.front());
                asyncQueue_.pop();
                activeJobs_++;

                queuedCompressions_.store(asyncQueue_.size(), std::memory_order_relaxed);
            }

            // Process job
            if (job.type == AsyncJob::Type::Compress) {
                auto result = compressExisting(job.key, false);
                if (result) {
                    backgroundCompressions_.fetch_add(1, std::memory_order_relaxed);
                }
            }

            {
                std::lock_guard lock(asyncMutex_);
                activeJobs_--;
            }
            asyncCV_.notify_all();
        }
    }

    void shutdown() {
        {
            std::lock_guard lock(asyncMutex_);
            shutdownFlag_ = true;
            std::queue<AsyncJob> empty;
            asyncQueue_.swap(empty);
        }
        asyncCV_.notify_all();

        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }

        queuedCompressions_.store(0, std::memory_order_relaxed);
        currentWorkerThreads_.store(0, std::memory_order_relaxed);
    }
};

// Public interface implementation

namespace {

// Scratch base for a wrapper whose underlying engine has no base path. It must be per user:
// the StorageEngine base creates objects/ and temp/ under it with the process umask, so a
// shared /tmp/yams-compressed-wrapper made by one user's daemon (e.g. the packaged systemd
// user unit, UMask=0077) made every other user's daemon fail with "Failed to create storage
// directory: Permission denied".
std::filesystem::path wrapperScratchPath() {
    std::string name = "yams-compressed-wrapper";
#ifndef _WIN32
    name += "-" + std::to_string(static_cast<unsigned long long>(::getuid()));
#endif
    return std::filesystem::temp_directory_path() / name;
}

std::filesystem::path wrapperBasePath(const std::shared_ptr<StorageEngine>& underlying) {
    return underlying ? underlying->getBasePath() : wrapperScratchPath();
}

std::filesystem::path wrapperBasePath(const std::shared_ptr<IStorageEngine>& underlying) {
    if (underlying) {
        if (auto base = underlying->storageBasePath(); base && !base->empty()) {
            return *base;
        }
    }
    return wrapperScratchPath();
}

} // namespace

CompressedStorageEngine::CompressedStorageEngine(std::shared_ptr<StorageEngine> underlying,
                                                 Config config)
    : StorageEngine({.basePath = wrapperBasePath(underlying)}),
      pImpl(std::make_unique<Impl>(std::static_pointer_cast<IStorageEngine>(std::move(underlying)),
                                   std::move(config))) {}

CompressedStorageEngine::CompressedStorageEngine(std::shared_ptr<IStorageEngine> underlying,
                                                 Config config)
    : StorageEngine({.basePath = wrapperBasePath(underlying)}),
      pImpl(std::make_unique<Impl>(std::move(underlying), std::move(config))) {}

CompressedStorageEngine::~CompressedStorageEngine() = default;

Result<void> CompressedStorageEngine::store(std::string_view hash,
                                            std::span<const std::byte> data) {
    return pImpl->store(hash, data);
}

Result<void> CompressedStorageEngine::replace(std::string_view hash,
                                              std::span<const std::byte> data) {
    return pImpl->replace(hash, data);
}

Result<void> CompressedStorageEngine::replaceIfExists(std::string_view hash,
                                                      std::span<const std::byte> data) {
    return pImpl->replaceIfExists(hash, data);
}

Result<std::vector<std::byte>> CompressedStorageEngine::retrieve(std::string_view hash) const {
    return pImpl->retrieve(hash);
}

Result<IStorageEngine::RawObject>
CompressedStorageEngine::retrieveRaw(std::string_view hash) const {
    return pImpl->retrieveRaw(hash);
}

Result<bool> CompressedStorageEngine::exists(std::string_view hash) const noexcept {
    return pImpl->exists(hash);
}

Result<void> CompressedStorageEngine::remove(std::string_view hash) {
    return pImpl->remove(hash);
}

Result<uint64_t> CompressedStorageEngine::getBlockSize(std::string_view hash) const {
    return pImpl->getBlockSize(hash);
}

Result<IStorageEngine::BlockSizeInfo>
CompressedStorageEngine::getBlockSizes(std::string_view hash) const {
    return pImpl->getBlockSizes(hash);
}

// Required StorageEngine interface methods
StorageStats CompressedStorageEngine::getStats() const noexcept {
    return pImpl->getStats();
}

Result<uint64_t> CompressedStorageEngine::getStorageSize() const {
    return pImpl->getStorageSize();
}

Result<std::vector<std::string>> CompressedStorageEngine::list(std::string_view prefix) const {
    return pImpl->list(prefix);
}

Result<void> CompressedStorageEngine::verify() const {
    if (!pImpl || !pImpl->hasUnderlying()) {
        return Error{ErrorCode::InvalidState, "CompressedStorageEngine has no underlying storage"};
    }
    return pImpl->verifyUnderlying();
}

Result<void> CompressedStorageEngine::compact() {
    if (!pImpl || !pImpl->hasUnderlying()) {
        return Error{ErrorCode::InvalidState, "CompressedStorageEngine has no underlying storage"};
    }
    return pImpl->compactUnderlying();
}

bool CompressedStorageEngine::isVerifyReadsEnabled() const noexcept {
    return pImpl && pImpl->isUnderlyingVerifyReadsEnabled();
}

bool CompressedStorageEngine::supportsPackedSegments() const noexcept {
    return pImpl && pImpl->underlyingSupportsPackedSegments();
}

std::optional<std::filesystem::path> CompressedStorageEngine::storageBasePath() const {
    return pImpl ? pImpl->underlyingBasePath() : std::nullopt;
}

// Async operations
std::future<Result<void>> CompressedStorageEngine::storeAsync(std::string_view hash,
                                                              std::span<const std::byte> data) {
    return pImpl->storeAsync(hash, data);
}

std::future<Result<std::vector<std::byte>>>
CompressedStorageEngine::retrieveAsync(std::string_view hash) const {
    return pImpl->retrieveAsync(hash);
}

std::future<Result<IStorageEngine::RawObject>>
CompressedStorageEngine::retrieveRawAsync(std::string_view hash) const {
    return pImpl->retrieveRawAsync(hash);
}

// Batch operations
std::vector<Result<void>> CompressedStorageEngine::storeBatch(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    return pImpl->storeBatch(items);
}

std::vector<Result<uint64_t>> CompressedStorageEngine::storeBatchWithSizes(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    return pImpl->storeBatchWithSizes(items);
}

compression::CompressionStats CompressedStorageEngine::getCompressionStats() const {
    return pImpl->getCompressionStats();
}

Result<void> CompressedStorageEngine::compressExisting(std::string_view hash, bool force) {
    return pImpl->compressExisting(hash, force);
}

Result<void> CompressedStorageEngine::decompressExisting(std::string_view hash) {
    return pImpl->decompressExisting(hash);
}

void CompressedStorageEngine::setPolicyRules(compression::CompressionPolicy::Rules rules) {
    pImpl->setPolicyRules(std::move(rules));
}

compression::CompressionPolicy::Rules CompressedStorageEngine::getPolicyRules() const {
    return pImpl->getPolicyRules();
}

void CompressedStorageEngine::setCompressionEnabled(bool enable) {
    pImpl->setCompressionEnabled(enable);
}

bool CompressedStorageEngine::isCompressionEnabled() const {
    return pImpl->isCompressionEnabled();
}

Result<size_t> CompressedStorageEngine::triggerCompressionScan() {
    return pImpl->triggerCompressionScan();
}

bool CompressedStorageEngine::waitForAsyncOperations(std::chrono::milliseconds timeout) {
    return pImpl->waitForAsyncOperations(timeout);
}

#ifdef YAMS_TESTING
Result<void> CompressedStorageEngine::testing_enqueueCompressionJob(std::string_view hash) {
    return pImpl->testing_enqueueCompressionJob(hash);
}

size_t CompressedStorageEngine::testing_asyncQueueDepth() {
    return pImpl->testing_asyncQueueDepth();
}

void CompressedStorageEngine::testing_shutdownAsyncWorkers() {
    pImpl->testing_shutdownAsyncWorkers();
}
#endif

} // namespace yams::storage
