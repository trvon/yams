// pi-lens-ignore: fatal error
#include <yams/api/content_store_builder.h>
#include <yams/api/content_store_error.h>
#include <yams/chunking/chunker.h>
#include <yams/chunking/streaming_chunker.h>
#include <yams/common/fs_utils.h>
#include <yams/compression/compression_policy.h>
#include <yams/config/config_helpers.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/packed_storage_engine.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <charconv>
#include <filesystem>
#include <limits>
#include <optional>

namespace fs = std::filesystem;

// Forward declare the factory function from content_store_impl.cpp
namespace yams::api {
std::unique_ptr<IContentStore> createContentStore(
    std::shared_ptr<storage::IStorageEngine> storage, std::shared_ptr<chunking::IChunker> chunker,
    std::shared_ptr<crypto::IHasher> hasher,
    std::shared_ptr<manifest::IManifestManager> manifestManager,
    std::shared_ptr<storage::IReferenceCounter> refCounter, const ContentStoreConfig& config,
    const storage::DiskPressurePolicy& diskPressure, storage::DiskSpaceProbe diskSpaceProbe);
}

namespace yams::api {

namespace {

template <typename T> std::optional<T> parseIntegralConfig(const std::string& raw) {
    T value{};
    auto begin = raw.data();
    auto end = begin + raw.size();
    auto [ptr, ec] = std::from_chars(begin, end, value);
    if (ec != std::errc{} || ptr != end) {
        return std::nullopt;
    }
    return value;
}

int clampCompressionLevel(int level, int minLevel, int maxLevel) {
    return std::clamp(level, minLevel, maxLevel);
}

std::chrono::hours daysToHoursClamped(int days) {
    if (days <= 0) {
        return std::chrono::hours{0};
    }
    using Rep = std::chrono::hours::rep;
    constexpr Rep kHoursPerDay = 24;
    constexpr Rep kMaxDays = std::numeric_limits<Rep>::max() / kHoursPerDay;
    const Rep safeDays = std::min<Rep>(static_cast<Rep>(days), kMaxDays);
    return std::chrono::hours{safeDays * kHoursPerDay};
}

} // namespace

// Builder implementation
struct ContentStoreBuilder::Impl {
    ContentStoreConfig config;

    // Optional injected components
    std::shared_ptr<storage::IStorageEngine> storageEngine;
    std::shared_ptr<chunking::IChunker> chunker;
    std::shared_ptr<crypto::IHasher> hasher;
    std::shared_ptr<manifest::IManifestManager> manifestManager;
    std::shared_ptr<storage::IReferenceCounter> referenceCounter;
    storage::DiskPressurePolicy diskPressure{};
    storage::DiskSpaceProbe diskSpaceProbe{storage::probeDiskSpace};
    bool storageEngineProvided = false;

    Impl() {
        // Set default configuration
        config.chunkSize = DEFAULT_CHUNK_SIZE;
        config.enableCompression = true;
        config.compressionType = "zstd";
        config.compressionLevel = 3;
        config.enableDeduplication = true;
        config.maxConcurrentOps = 10;
        config.enableIntegrityChecks = true;
        config.gcInterval = std::chrono::seconds(3600);
    }

    Result<void> createDefaultComponents() {
        auto makeCompressionConfig = [&]() {
            // Configure compression policy
            compression::CompressionPolicy::Rules policyRules;

            // Load compression settings from config if available
            bool hasNeverCompressBelow = false;
            bool hasAlwaysCompressAbove = false;
            loadCompressionSettings(policyRules, hasNeverCompressBelow, hasAlwaysCompressAbove);

            // Keep the default ingest path from spending CPU compressing very small objects.
            // The ingestion hot-path ablation showed manifest/chunk storage dominates for
            // ~1 KiB documents; compressing sub-KiB chunks/manifests adds latency while saving
            // little space. Explicit config still wins when operators want eager compression.
            if (!hasNeverCompressBelow) {
                policyRules.neverCompressBelow = 1024;
            }
            if (!hasAlwaysCompressAbove) {
                policyRules.alwaysCompressAbove = 1024;
            }
            if (policyRules.preferZstdBelow == 0) {
                policyRules.preferZstdBelow = std::numeric_limits<uint64_t>::max();
            }
            if (policyRules.compressAfterAge.count() == 0) {
                policyRules.compressAfterAge = std::chrono::hours(0);
            }
            if (policyRules.archiveAfterAge.count() == 0) {
                policyRules.archiveAfterAge = std::chrono::hours(24 * 30);
            }

            return storage::CompressedStorageEngine::Config{
                .enableCompression = true,
                .compressExisting = false, // Don't compress existing data on startup
                .policyRules = policyRules,
                .compressionThreshold = 0,
                .asyncCompression = false,
                .maxAsyncQueue = 0,
                .metadataCacheTTL = std::chrono::seconds(300)};
        };

        // Create storage engine if not provided
        if (storageEngineProvided && !storageEngine) {
            return Result<void>(
                Error{ErrorCode::InvalidArgument, "Explicit storage engine injection was null"});
        }

        if (config.enablePackedStorage && storageEngine) {
            spdlog::warn("ContentStoreBuilder: enablePackedStorage=true ignored because an "
                         "explicit storage engine override is configured");
        }
        if (!storageEngine) {
            storage::StorageConfig storageConfig{
                .basePath = config.storagePath,
                .enableCompression = false // We'll wrap with CompressedStorageEngine instead
            };
            auto baseStorage = storage::createStorageEngine(storageConfig);
            storageEngine = std::shared_ptr<storage::IStorageEngine>(baseStorage.release());
            if (config.enablePackedStorage) {
                storage::PackedStorageConfig packedConfig{
                    .basePath = config.storagePath,
                    .maxPackedObjectBytes = config.packMaxObjectBytes,
                    .maxSegmentBytes = config.packSegmentBytes,
                    .verifyReads = config.enableIntegrityChecks && !config.enableCompression,
                };
                storageEngine = std::make_shared<storage::PackedStorageEngine>(
                    std::move(packedConfig), std::move(storageEngine));
                spdlog::debug("Storage engine wrapped with PackedStorageEngine (maxObj={}B, "
                              "seg={}B)",
                              config.packMaxObjectBytes, config.packSegmentBytes);
            }
        }

        // Wrap either default local storage or an injected storage engine (for example R2/S3) so
        // data is compressed before it is handed to the underlying backend.
        if (config.enableCompression &&
            !std::dynamic_pointer_cast<storage::CompressedStorageEngine>(storageEngine)) {
            storageEngine = std::make_shared<storage::CompressedStorageEngine>(
                storageEngine, makeCompressionConfig());

            spdlog::debug("Storage engine wrapped with compression support (Zstandard for active, "
                          "LZMA for archived)");
        }

        // Create chunker if not provided
        if (!chunker) {
            // Gear-hash CDC: the average chunk size follows targetChunkSize. The min stays well
            // below the target and the max well above it: a target at the min leaves no room for
            // a content-defined cut (fixed-size blocks), and one near the max forces most cuts
            // at the max.
            chunking::ChunkingConfig chunkerConfig{
                .minChunkSize = std::min(MIN_CHUNK_SIZE, config.chunkSize / 4),
                .targetChunkSize = config.chunkSize,
                .maxChunkSize = std::max(MAX_CHUNK_SIZE, config.chunkSize * 4)};
            // Use streaming chunker to avoid loading entire files in memory
            chunker = chunking::createStreamingChunker(chunkerConfig);
            spdlog::debug("Using StreamingChunker for memory-efficient file processing");
        }

        // Create hasher if not provided
        if (!hasher) {
            hasher = crypto::createSHA256Hasher();
        }

        // Create manifest manager if not provided
        if (!manifestManager) {
            manifest::ManifestManager::Config manifestConfig{
                .enableCompression = config.enableCompression,
                .compressionAlgorithm = config.compressionType,
                .enableChecksums = config.enableIntegrityChecks};
            manifestManager = manifest::createManifestManager(manifestConfig);
        }

        // Create reference counter if not provided
        if (!referenceCounter) {
            auto dbPath = config.storagePath / "refs.db";
            storage::ReferenceCounter::Config refConfig{.databasePath = dbPath};
            try {
                referenceCounter = storage::createReferenceCounter(refConfig);
            } catch (const std::exception& e) {
                spdlog::error("Reference counter initialization failed: {}", e.what());
                return Result<void>(ErrorCode::DatabaseError);
            }
            if (!referenceCounter) {
                return Result<void>(ErrorCode::DatabaseError);
            }
        }

        return Result<void>();
    }

    void loadCompressionSettings(compression::CompressionPolicy::Rules& rules,
                                 bool& hasNeverCompressBelow, bool& hasAlwaysCompressAbove) {
        hasNeverCompressBelow = false;
        hasAlwaysCompressAbove = false;

        // Try to read config file
        const fs::path configPath = yams::config::get_config_path();
        if (!fs::exists(configPath)) {
            return; // Use defaults if no config
        }

        auto configMap = yams::config::parse_simple_toml(configPath);

        // Load compression levels
        if (auto it = configMap.find("compression.zstd_level"); it != configMap.end()) {
            if (auto level = parseIntegralConfig<int>(it->second)) {
                const int zstdLevel = clampCompressionLevel(*level, 1, 22);
                rules.defaultZstdLevel = static_cast<std::uint8_t>(zstdLevel);
                const int archiveZstdLevel = zstdLevel <= 19 ? zstdLevel + 3 : 22;
                rules.archiveZstdLevel =
                    static_cast<std::uint8_t>(archiveZstdLevel); // Higher for archives
            }
        }

        if (auto it = configMap.find("compression.lzma_level"); it != configMap.end()) {
            if (auto level = parseIntegralConfig<int>(it->second)) {
                rules.defaultLzmaLevel =
                    static_cast<std::uint8_t>(clampCompressionLevel(*level, 0, 9));
            }
        }

        // Load size thresholds
        if (auto it = configMap.find("compression.chunk_threshold"); it != configMap.end()) {
            if (auto threshold = parseIntegralConfig<std::uint64_t>(it->second)) {
                rules.neverCompressBelow = *threshold;
                hasNeverCompressBelow = true;
            }
        }

        if (auto it = configMap.find("compression.always_compress_above"); it != configMap.end()) {
            if (auto threshold = parseIntegralConfig<std::uint64_t>(it->second)) {
                rules.alwaysCompressAbove = *threshold;
                hasAlwaysCompressAbove = true;
            }
        }

        if (auto it = configMap.find("compression.never_compress_below"); it != configMap.end()) {
            if (auto threshold = parseIntegralConfig<std::uint64_t>(it->second)) {
                rules.neverCompressBelow = *threshold;
                hasNeverCompressBelow = true;
            }
        }

        // Load age-based policies
        if (auto it = configMap.find("compression.compress_after_days"); it != configMap.end()) {
            if (auto days = parseIntegralConfig<int>(it->second)) {
                rules.compressAfterAge = daysToHoursClamped(*days);
            }
        }

        if (auto it = configMap.find("compression.archive_after_days"); it != configMap.end()) {
            if (auto days = parseIntegralConfig<int>(it->second)) {
                rules.archiveAfterAge = daysToHoursClamped(*days);
            }
        }

        // Load performance settings
        if (auto it = configMap.find("compression.max_concurrent_compressions");
            it != configMap.end()) {
            if (auto maxConcurrent = parseIntegralConfig<std::uint64_t>(it->second)) {
                rules.maxConcurrentCompressions = *maxConcurrent;
            }
        }

        spdlog::debug("Loaded compression config: zstd_level={}, lzma_level={}, threshold={}",
                      rules.defaultZstdLevel, rules.defaultLzmaLevel, rules.neverCompressBelow);
    }
};

ContentStoreBuilder::ContentStoreBuilder() : pImpl(std::make_unique<Impl>()) {}

ContentStoreBuilder::~ContentStoreBuilder() = default;

ContentStoreBuilder::ContentStoreBuilder(ContentStoreBuilder&&) noexcept = default;
ContentStoreBuilder& ContentStoreBuilder::operator=(ContentStoreBuilder&&) noexcept = default;

// Configuration methods
ContentStoreBuilder& ContentStoreBuilder::withConfig(const ContentStoreConfig& config) {
    pImpl->config = config;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withStoragePath(const std::filesystem::path& path) {
    pImpl->config.storagePath = path;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withChunkSize(size_t size) {
    pImpl->config.chunkSize = size;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withCompression(bool enable) {
    pImpl->config.enableCompression = enable;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withCompressionType(const std::string& type) {
    pImpl->config.compressionType = type;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withCompressionLevel(size_t level) {
    pImpl->config.compressionLevel = level;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withDeduplication(bool enable) {
    pImpl->config.enableDeduplication = enable;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withIntegrityChecks(bool enable) {
    pImpl->config.enableIntegrityChecks = enable;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withPackedStorage(bool enable) {
    pImpl->config.enablePackedStorage = enable;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withPackMaxObjectBytes(size_t bytes) {
    pImpl->config.packMaxObjectBytes = bytes;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withPackSegmentBytes(uint64_t bytes) {
    pImpl->config.packSegmentBytes = bytes;
    return *this;
}

ContentStoreBuilder&
ContentStoreBuilder::withDiskPressurePolicy(const storage::DiskPressurePolicy& policy,
                                            storage::DiskSpaceProbe probe) {
    pImpl->diskPressure = policy;
    pImpl->diskSpaceProbe = std::move(probe);
    return *this;
}

// Component injection
ContentStoreBuilder&
ContentStoreBuilder::withStorageEngine(std::shared_ptr<storage::IStorageEngine> engine) {
    pImpl->storageEngine = std::move(engine);
    pImpl->storageEngineProvided = true;
    return *this;
}

ContentStoreBuilder& ContentStoreBuilder::withChunker(std::shared_ptr<chunking::IChunker> chunker) {
    pImpl->chunker = std::move(chunker);
    return *this;
}

ContentStoreBuilder&
ContentStoreBuilder::withReferenceCounter(std::shared_ptr<storage::IReferenceCounter> counter) {
    pImpl->referenceCounter = std::move(counter);
    return *this;
}

// Build methods
Result<std::unique_ptr<IContentStore>> ContentStoreBuilder::build() {
    // Validate configuration
    auto validateResult = pImpl->config.validate();
    if (!validateResult) {
        return Result<std::unique_ptr<IContentStore>>(validateResult.error());
    }
    if (const auto diskPolicy = pImpl->diskPressure.validate(); !diskPolicy) {
        return Result<std::unique_ptr<IContentStore>>(diskPolicy.error());
    }
    if (!pImpl->diskSpaceProbe) {
        return Error{ErrorCode::InvalidArgument, "disk-space probe is not configured"};
    }

    // Ensure storage directories exist (may have been created previously).
    try {
        yams::common::ensureDirectories(pImpl->config.storagePath);
        yams::common::ensureDirectories(pImpl->config.storagePath / "temp");
    } catch (const std::exception& e) {
        spdlog::error("Failed to create storage directory: {}", e.what());
        return Result<std::unique_ptr<IContentStore>>(ErrorCode::PermissionDenied);
    }

    // Create default components if not provided
    auto createResult = pImpl->createDefaultComponents();
    if (!createResult) {
        return Result<std::unique_ptr<IContentStore>>(createResult.error());
    }

    // Create content store
    auto store = createContentStore(pImpl->storageEngine, pImpl->chunker, pImpl->hasher,
                                    pImpl->manifestManager, pImpl->referenceCounter, pImpl->config,
                                    pImpl->diskPressure, pImpl->diskSpaceProbe);

    spdlog::debug("Content store built successfully with storage path: {}",
                  pImpl->config.storagePath.string());

    return Result<std::unique_ptr<IContentStore>>(std::move(store));
}

// Static factory methods
Result<std::unique_ptr<IContentStore>>
ContentStoreBuilder::createDefault(const std::filesystem::path& storagePath) {
    return ContentStoreBuilder().withStoragePath(storagePath).build();
}

Result<std::unique_ptr<IContentStore>>
ContentStoreBuilder::createFromConfig(const ContentStoreConfig& config) {
    return ContentStoreBuilder().withConfig(config).build();
}

// Convenience factory functions
Result<std::unique_ptr<IContentStore>>
createContentStore(const std::filesystem::path& storagePath) {
    return ContentStoreBuilder::createDefault(storagePath);
}

Result<std::unique_ptr<IContentStore>> createContentStore(const ContentStoreConfig& config) {
    return ContentStoreBuilder::createFromConfig(config);
}

} // namespace yams::api
