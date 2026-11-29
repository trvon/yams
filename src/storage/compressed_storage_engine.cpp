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
#include <yams/compression/compression_header.h>
#include <yams/compression/compression_stats.h>
#include <yams/compression/compression_utils.h>
#include <yams/compression/compressor_interface.h>
#include <yams/config/config_helpers.h>
#include <yams/storage/compressed_storage_engine.h>

namespace yams::storage {

// Internal utilities
namespace {

std::optional<compression::CompressionHeader>
parseStoredCompressionHeader(std::span<const std::byte> data) {
    auto parsed = compression::CompressionHeader::parse(data);
    if (!parsed) {
        return std::nullopt;
    }

    const auto& header = parsed.value();
    if (header.compressedSize >
        std::numeric_limits<size_t>::max() - compression::CompressionHeader::SIZE) {
        return std::nullopt;
    }
    const auto expectedSize =
        compression::CompressionHeader::SIZE + static_cast<size_t>(header.compressedSize);
    if (data.size() != expectedSize) {
        return std::nullopt;
    }

    return header;
}

bool isCompressedData(std::span<const std::byte> data) {
    return parseStoredCompressionHeader(data).has_value();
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

    Result<void> store(std::string_view hash, std::span<const std::byte> data) {
        return writeWithCompression(hash, data, /*replaceExisting=*/false);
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
        if (!obj.header) {
            return std::move(obj.data);
        }

        // Decompress data
        return decompressData(data);
    }

    Result<bool> exists(std::string_view hash) const noexcept { return underlying_->exists(hash); }

    Result<void> replace(std::string_view hash, std::span<const std::byte> data) {
        return writeWithCompression(hash, data, /*replaceExisting=*/true);
    }

    bool hasUnderlying() const noexcept { return underlying_ != nullptr; }

    const StorageEngine* underlyingStorageEngine() const noexcept {
        return dynamic_cast<const StorageEngine*>(underlying_.get());
    }

    StorageEngine* underlyingStorageEngine() noexcept {
        return dynamic_cast<StorageEngine*>(underlying_.get());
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
            } else if (data.size() >= compressionFloor) {
                needsEncoding = true;
            }
        }
        if (precompressedFiles > 0) {
            updateStats([&](compression::CompressionStats& stats) {
                stats.totalCompressedFiles += precompressedFiles;
                stats.totalCompressedBytes += precompressedBytes;
            });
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
            if (isCompressedData(data) || data.size() < compressionFloor) {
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
        std::lock_guard lock(statsMutex_);
        return compressionStats_;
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

        // Replace with compressed version
        const auto& compressed = compressedResult.value();
        return underlying_->replace(hash, std::span<const std::byte>(compressed));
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

        // Replace with decompressed version
        const auto& decompressed = decompressedResult.value();
        return underlying_->replace(hash, std::span<const std::byte>(decompressed));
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
            if (object.header || isCompressedData(data) || data.size() < compressionFloor) {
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

        updateStats([queueDepth](compression::CompressionStats& stats) {
            stats.queuedCompressions = queueDepth;
        });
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

        updateStats([queuedJobs](compression::CompressionStats& stats) {
            stats.queuedCompressions = queuedJobs;
        });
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

    // Statistics
    mutable compression::CompressionStats compressionStats_;
    mutable std::mutex statsMutex_;

    // Async compression
    std::vector<std::thread> workers_;
    std::queue<AsyncJob> asyncQueue_;
    std::mutex asyncMutex_;
    std::condition_variable asyncCV_;
    std::atomic<bool> shutdownFlag_;
    std::atomic<size_t> activeJobs_{0};

    // Metadata cache
    struct CachedMetadata {
        bool isCompressed;
        size_t originalSize;
        compression::CompressionAlgorithm algorithm;
        std::chrono::steady_clock::time_point cachedAt;
    };
    mutable std::unordered_map<std::string, CachedMetadata> metadataCache_;
    mutable std::mutex cacheMutex_;

    void updateStats(std::function<void(compression::CompressionStats&)> updater) const {
        std::unique_lock lock(statsMutex_);
        updater(compressionStats_);
    }

    Result<void> writeWithCompression(std::string_view hash, std::span<const std::byte> data,
                                      bool replaceExisting) {
        auto writeUnderlying = [&](std::span<const std::byte> payload) -> Result<void> {
            return replaceExisting ? underlying_->replace(hash, payload)
                                   : underlying_->store(hash, payload);
        };

        if (!compressionEnabled_) {
            return writeUnderlying(data);
        }

        if (isCompressedData(data)) {
            updateStats([&](compression::CompressionStats& stats) {
                stats.totalCompressedFiles++;
                stats.totalCompressedBytes += data.size();
            });
            return writeUnderlying(data);
        }

        const auto compressionFloor =
            std::max(config_.compressionThreshold, policy_.rules().neverCompressBelow);
        if (data.size() < compressionFloor) {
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

        // auto start = std::chrono::steady_clock::now(); // unused
        auto result = compressor->compress(data, decision.level);
        if (!result) {
            updateStats([](compression::CompressionStats& stats) {
                stats.algorithmStats[compression::CompressionAlgorithm::Zstandard]
                    .compressionErrors++;
            });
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
        // padding field doesn't exist in the actual header structure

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

        // Update local statistics
        updateStats([&](compression::CompressionStats& stats) {
            stats.totalCompressedFiles++;
            stats.totalCompressedBytes += output.size();
            stats.totalUncompressedBytes += data.size();
            stats.totalSpaceSaved += data.size() - output.size();
            stats.algorithmStats[decision.algorithm].recordCompression(compressionResult);
            stats.onDemandCompressions++;
        });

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
            updateStats([](compression::CompressionStats& stats) {
                stats.cacheEvictions++; // Using as error counter
            });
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
            updateStats([&](compression::CompressionStats& stats) {
                stats.algorithmStats[algorithm].decompressionErrors++;
            });
            return result.error();
        }

        const auto uncompressedCRC =
            compression::calculateCRC32(std::span<const std::byte>(result.value()));
        if (uncompressedCRC != header.uncompressedCRC32) {
            return Error(ErrorCode::HashMismatch, "Decompressed data CRC mismatch");
        }

        // Update statistics
        updateStats([&](compression::CompressionStats& stats) {
            stats.algorithmStats[algorithm].recordDecompression(compressedData.size(),
                                                                result.value().size(), duration);
        });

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

        updateStats([numWorkers](compression::CompressionStats& stats) {
            stats.currentWorkerThreads = numWorkers;
        });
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

                job = asyncQueue_.front();
                asyncQueue_.pop();
                activeJobs_++;

                updateStats([this](compression::CompressionStats& stats) {
                    stats.queuedCompressions = asyncQueue_.size();
                });
            }

            // Process job
            if (job.type == AsyncJob::Type::Compress) {
                auto result = compressExisting(job.key, false);
                if (result) {
                    updateStats([](compression::CompressionStats& stats) {
                        stats.backgroundCompressions++;
                    });
                }
            }

            activeJobs_--;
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

        updateStats([](compression::CompressionStats& stats) {
            stats.queuedCompressions = 0;
            stats.currentWorkerThreads = 0;
        });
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
    if (const auto* concrete = dynamic_cast<const StorageEngine*>(underlying.get())) {
        return concrete->getBasePath();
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
    if (const auto* concrete = pImpl->underlyingStorageEngine()) {
        return concrete->verify();
    }
    return Error{ErrorCode::NotSupported,
                 "Verification not supported by underlying storage engine"};
}

Result<void> CompressedStorageEngine::compact() {
    if (!pImpl || !pImpl->hasUnderlying()) {
        return Error{ErrorCode::InvalidState, "CompressedStorageEngine has no underlying storage"};
    }
    if (auto* concrete = pImpl->underlyingStorageEngine()) {
        return concrete->compact();
    }
    return Error{ErrorCode::NotSupported, "Compaction not supported by underlying storage engine"};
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
