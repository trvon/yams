#pragma once

#include <yams/core/concepts.h>
#include <yams/core/types.h>

#include <atomic>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <yams/compression/compression_header.h>

namespace yams::storage {

// Forward declarations
class AtomicFileWriter;

// Storage engine configuration
struct StorageConfig {
    std::filesystem::path basePath;
    size_t shardDepth = 2;
    size_t mutexPoolSize = 1024;
    bool enableCompression = false;
    size_t maxConcurrentReaders = 1000;
    size_t maxConcurrentWriters = 32;
    /// When true (default), sync the temp file before atomic rename() in
    /// store(). Guarantees write-before-rename crash consistency (no zero-byte
    /// or torn files after rename). Disable only when the caller accepts
    /// best-effort durability (e.g., test fixtures).
    /// On macOS APFS this uses F_BARRIERFSYNC with fallback to F_FULLFSYNC/fsync.
    bool fsyncBeforeRename = true;
    /// When true, verify SHA-256(content) matches the requested hash key on
    /// every retrieve() call. Catches bit-rot in long-lived archives.
    /// Default false — most callers trust the filesystem.
    bool verifyReads = false;
    /// When true, do not create/fsync storage directories on open and reject
    /// all mutating operations (store, replace, remove, compact, cleanupTempFiles)
    /// with PermissionDenied. Intended for read-only inspection (e.g. `yams doctor`).
    bool readOnly = false;
};

// Storage operation statistics
struct StorageStats {
    std::atomic<uint64_t> totalObjects{0};
    std::atomic<uint64_t> totalBytes{0};
    std::atomic<uint64_t> writeOperations{0};
    std::atomic<uint64_t> readOperations{0};
    std::atomic<uint64_t> deleteOperations{0};
    std::atomic<uint64_t> failedOperations{0};

    // Copy constructor
    StorageStats(const StorageStats& other) noexcept
        : totalObjects(other.totalObjects.load()), totalBytes(other.totalBytes.load()),
          writeOperations(other.writeOperations.load()),
          readOperations(other.readOperations.load()),
          deleteOperations(other.deleteOperations.load()),
          failedOperations(other.failedOperations.load()) {}

    // Default constructor
    StorageStats() = default;

    /// Compute storage density: objects per byte stored. Lower values
    /// indicate larger objects on average. For content-addressed storage
    /// this is a density metric, not a traditional dedup ratio.
    [[nodiscard]] double getStorageDensity() const noexcept {
        auto total = totalBytes.load();
        return total > 0 ? static_cast<double>(totalObjects) / static_cast<double>(total) : 0.0;
    }

    /// Deprecated: use getStorageDensity() instead.
    [[deprecated("Use getStorageDensity() instead")]]
    double getDeduplicationRatio() const noexcept {
        return getStorageDensity();
    }
};

// Storage engine interface
class IStorageEngine {
public:
    virtual ~IStorageEngine() = default;

    struct RawObject {
        std::vector<std::byte> data;
        std::optional<compression::CompressionHeader> header;
    };

    struct BlockSizeInfo {
        uint64_t storedBytes{0};
        uint64_t uncompressedBytes{0};
        bool compressed{false};
    };

    // Core operations
    virtual Result<void> store(std::string_view hash, std::span<const std::byte> data) = 0;
    virtual Result<void> replace(std::string_view hash, std::span<const std::byte> data) {
        return store(hash, data);
    }
    virtual Result<std::vector<std::byte>> retrieve(std::string_view hash) const = 0;
    virtual Result<RawObject> retrieveRaw(std::string_view hash) const = 0;
    virtual Result<bool> exists(std::string_view hash) const noexcept = 0;
    // Replace an existing object only if it already exists on disk (returns ChunkNotFound if
    // absent). Used by background compression/decompression to avoid resurrecting GC-deleted
    // blocks.
    virtual Result<void> replaceIfExists(std::string_view hash, std::span<const std::byte> data) {
        auto ex = exists(hash);
        if (!ex) {
            return ex.error();
        }
        if (!ex.value()) {
            return Error{ErrorCode::ChunkNotFound, "Object does not exist"};
        }
        return replace(hash, data);
    }

    virtual Result<void> remove(std::string_view hash) = 0;

    // Get on-disk size of a block (returns compressed size if compression is enabled)
    virtual Result<uint64_t> getBlockSize(std::string_view hash) const = 0;

    /// Classify a stored object's logical vs physical size from its leading header bytes.
    /// Matches `parseExactCompressionHeader()` / `CompressedStorageEngine::size()` semantics:
    /// - Objects shorter than `CompressionHeader::SIZE` or without a `VERSION` / non-`None`
    ///   CNRK header are treated as uncompressed.
    /// - Objects carrying a `VERSION` + non-`None` CNRK header whose `compressedSize` does not
    ///   equal `storedBytes - CompressionHeader::SIZE` fail closed with `CorruptedData`.
    static Result<BlockSizeInfo> classifyBlockSizes(uint64_t storedBytes,
                                                    std::span<const std::byte> headerBytes) {
        BlockSizeInfo info{storedBytes, storedBytes, false};
        if (storedBytes < compression::CompressionHeader::SIZE ||
            headerBytes.size() < compression::CompressionHeader::SIZE) {
            return info;
        }
        auto parsed = compression::CompressionHeader::parse(headerBytes);
        if (!parsed) {
            return info;
        }
        const auto& hdr = parsed.value();
        if (hdr.version != compression::CompressionHeader::VERSION ||
            hdr.algorithm == static_cast<uint8_t>(compression::CompressionAlgorithm::None)) {
            return info;
        }
        if (hdr.compressedSize != storedBytes - compression::CompressionHeader::SIZE) {
            return Error{ErrorCode::CorruptedData, "Truncated or malformed compressed object"};
        }
        info.uncompressedBytes = hdr.uncompressedSize;
        info.compressed = true;
        return info;
    }

    // Header-only size probe returning both stored and uncompressed byte sizes without reading
    // full payloads when overridden by local storage engines.
    virtual Result<BlockSizeInfo> getBlockSizes(std::string_view hash) const {
        auto raw = retrieveRaw(hash);
        if (!raw) {
            return raw.error();
        }
        const uint64_t stored = static_cast<uint64_t>(raw.value().data.size());
        return classifyBlockSizes(stored, std::span<const std::byte>(raw.value().data));
    }

    // Async operations
    virtual std::future<Result<void>> storeAsync(std::string_view hash,
                                                 std::span<const std::byte> data) = 0;
    virtual std::future<Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view hash) const = 0;
    virtual std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const = 0;

    // Batch operations
    virtual std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) = 0;
    virtual std::vector<Result<uint64_t>>
    storeBatchWithSizes(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
        auto results = storeBatch(items);
        std::vector<Result<uint64_t>> sized;
        sized.reserve(results.size());
        for (std::size_t i = 0; i < results.size(); ++i) {
            if (!results[i]) {
                sized.emplace_back(results[i].error());
            } else {
                auto sz = getBlockSize(items[i].first);
                sized.emplace_back(sz ? sz.value() : static_cast<uint64_t>(items[i].second.size()));
            }
        }
        return sized;
    }

    // Statistics & maintenance hooks (polymorphic defaults avoid concrete StorageEngine downcasts)
    virtual StorageStats getStats() const noexcept = 0;
    virtual Result<uint64_t> getStorageSize() const = 0;
    virtual Result<std::vector<std::string>> list(std::string_view prefix = "") const = 0;

    virtual Result<void> verifyStorage() const {
        return Error{ErrorCode::NotSupported, "Verification not supported by storage engine"};
    }
    virtual Result<void> compactStorage() {
        return Error{ErrorCode::NotSupported, "Compaction not supported by storage engine"};
    }
    virtual bool isVerifyReadsEnabled() const noexcept { return false; }
    virtual bool supportsPackedSegments() const noexcept { return false; }
    virtual std::optional<std::filesystem::path> storageBasePath() const { return std::nullopt; }
};

/// Logical bytes of a stored object: decompressed if it carries a compression header.
Result<std::vector<std::byte>> bytesForContentHash(std::span<const std::byte> storedBytes);

// Main storage engine implementation
class StorageEngine : public IStorageEngine {
public:
    explicit StorageEngine(StorageConfig config);
    ~StorageEngine();

    // Delete copy, enable move
    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;
    StorageEngine(StorageEngine&&) noexcept;
    StorageEngine& operator=(StorageEngine&&) noexcept;

    // Core operations
    Result<void> store(std::string_view hash, std::span<const std::byte> data) override;
    Result<void> replace(std::string_view hash, std::span<const std::byte> data) override;
    Result<void> replaceIfExists(std::string_view hash, std::span<const std::byte> data) override;
    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override;
    Result<RawObject> retrieveRaw(std::string_view hash) const override;
    Result<bool> exists(std::string_view hash) const noexcept override;
    Result<void> remove(std::string_view hash) override;
    Result<uint64_t> getBlockSize(std::string_view hash) const override;
    Result<BlockSizeInfo> getBlockSizes(std::string_view hash) const override;

    // Async operations with C++20 coroutines
    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override;

    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view hash) const override;
    std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const override;

    // Batch operations implementation — parallelized via bounded persistent worker pool
    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override;
    std::vector<Result<uint64_t>> storeBatchWithSizes(
        const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override;
    // Expose base storage path (useful for wrappers to log the true root)
    std::filesystem::path getBasePath() const;
    [[nodiscard]] bool verifyReadsEnabled() const noexcept;

    // Statistics and maintenance
    StorageStats getStats() const noexcept override;
    Result<uint64_t> getStorageSize() const override;
    Result<std::vector<std::string>> list(std::string_view prefix = "") const override;

    // Maintenance operations
    virtual Result<void> verify() const;
    // Filesystem-backed compaction is intentionally narrow: clean stale temp files and prune
    // empty shard directories. It does not rewrite live objects or replace garbage collection.
    virtual Result<void> compact();
    Result<void> cleanupTempFiles();

    Result<void> verifyStorage() const override { return verify(); }
    Result<void> compactStorage() override { return compact(); }
    bool isVerifyReadsEnabled() const noexcept override { return verifyReadsEnabled(); }
    std::optional<std::filesystem::path> storageBasePath() const override { return getBasePath(); }

#ifdef YAMS_TESTING
    static void testing_setAtomicWriteFailureAfterBytes(size_t bytes);
    static void testing_clearAtomicWriteFailure();
    static void testing_setFileOpenFailure(bool v);
    static void testing_setRenameFailure(bool v);
#endif

private:
    struct Impl;
    std::unique_ptr<Impl> pImpl;

    // Path management
    [[nodiscard]] std::filesystem::path getObjectPath(std::string_view hash) const;
    [[nodiscard]] Result<std::filesystem::path> getTempPath() const;

    // Internal operations
    Result<void> ensureDirectoryExists(const std::filesystem::path& path) const;
    Result<void> atomicWrite(const std::filesystem::path& path, std::span<const std::byte> data,
                             bool treatExistingAsSuccess = true);
};

// Atomic file writer for safe concurrent writes
class AtomicFileWriter {
public:
    AtomicFileWriter() = default;
    ~AtomicFileWriter() = default;

    // Write data atomically using rename
    template <typename T>
    [[nodiscard]] Result<void> write(const std::filesystem::path& path, const T& data) {
        using Elem = std::remove_reference_t<decltype(*data.data())>;
        auto rawSpan = std::span<const Elem>(data.data(), data.size());
        return writeImpl(path, std::as_bytes(rawSpan));
    }

    // Batch atomic writes
    std::future<std::vector<Result<void>>>
    writeBatch(std::vector<std::pair<std::filesystem::path, std::vector<std::byte>>> items);

private:
    Result<void> writeImpl(const std::filesystem::path& path, std::span<const std::byte> data);

    // Generate unique temporary filename
    [[nodiscard]] std::filesystem::path generateTempName(const std::filesystem::path& target) const;
};

// Factory function
std::unique_ptr<IStorageEngine> createStorageEngine(StorageConfig config);

// Utility functions
Result<void> initializeStorage(const std::filesystem::path& basePath);
Result<bool> validateStorageIntegrity(const std::filesystem::path& basePath);

} // namespace yams::storage
