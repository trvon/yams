#pragma once

#include <yams/core/concepts.h>
#include <yams/core/types.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace yams::storage {

// Forward declarations
class Database;
class GarbageCollector;
class IStorageEngine;
class StorageEngine;

// Reference counting statistics
struct RefCounterCommitPhaseTiming {
    std::uint64_t calls{0};
    std::uint64_t totalUs{0};
    std::uint64_t maxUs{0};
};

struct RefDelta {
    enum class Type { Increment, Decrement, Prune, IncrementManifest, DecrementManifest };
    Type type{Type::Increment};
    std::string blockHash;
    size_t compressedSize{0};
    size_t uncompressedSize{0};
};

struct RefTransactionBatch {
    std::vector<RefDelta> operations;
};

void resetRefCounterCommitPhaseTimings();
std::unordered_map<std::string, RefCounterCommitPhaseTiming>
getRefCounterCommitPhaseTimingsSnapshot();

struct RefCountStats {
    uint64_t totalBlocks;            // Total number of tracked blocks
    uint64_t totalReferences;        // Sum of all reference counts
    uint64_t totalBytes;             // Total size of all blocks (on-disk, compressed)
    uint64_t totalUncompressedBytes; // Total uncompressed size of all blocks
    uint64_t unreferencedBlocks;     // Blocks with ref_count = 0
    uint64_t unreferencedBytes;      // Size of unreferenced blocks
    uint64_t transactions;           // Total transactions processed
    uint64_t rollbacks;              // Total rolled back transactions
};

// Options for garbage collection
struct GCOptions {
    size_t maxBlocksPerRun = 1000; // Maximum blocks to collect per run
    size_t minAgeSeconds = 3600;   // Minimum age before collection (1 hour)
    bool dryRun = false;           // If true, only report what would be collected
    std::function<void(const std::string&, size_t)> progressCallback;
};

// Results from garbage collection
struct GCStats {
    size_t blocksScanned = 0;
    size_t blocksDeleted = 0;
    uint64_t bytesReclaimed = 0;
    std::chrono::milliseconds duration{0};
    std::vector<std::string> errors;
};

// Concepts for batch operations
template <typename T>
concept BlockHashRange =
    std::ranges::input_range<T> && std::convertible_to<std::ranges::range_value_t<T>, std::string>;

template <typename T>
concept BlockInfoRange = std::ranges::input_range<T> && requires(std::ranges::range_value_t<T> v) {
    { v.hash } -> std::convertible_to<std::string>;
    { v.size } -> std::convertible_to<size_t>;
};

// Interface for reference counting operations
class IReferenceCounter {
public:
    virtual ~IReferenceCounter() = default;

    // Single operations
    // New signature with both compressed and uncompressed sizes
    virtual Result<void> increment(std::string_view blockHash, size_t compressedSize,
                                   size_t uncompressedSize) = 0;
    // Legacy signature (assumes no compression: uncompressedSize = compressedSize)
    Result<void> increment(std::string_view blockHash, size_t blockSize) {
        return increment(blockHash, blockSize, blockSize);
    }
    virtual Result<void> decrement(std::string_view blockHash) = 0;

    // Queries
    virtual Result<uint64_t> getRefCount(std::string_view blockHash) const = 0;
    virtual Result<bool> hasReferences(std::string_view blockHash) const = 0;
    virtual Result<RefCountStats> getStats() const = 0;
    // Manifest reference counts are tracked separately from block_references so block stats,
    // GC, and repair only see CAS data blocks. Returns nullopt if no manifest_references row
    // exists (legacy untracked manifest) or if unsupported by a test double; returns 0 when a
    // tracked manifest was decremented to zero and is awaiting physical manifest removal.
    virtual Result<std::optional<uint64_t>>
    getManifestRefCount(std::string_view /*manifestHash*/) const {
        return std::optional<uint64_t>{std::nullopt};
    }
    // Delete a manifest_references row once physical manifest removal has succeeded (only deletes
    // rows still at ref_count = 0 so a concurrent resurrection is never removed).
    virtual Result<void> deleteManifestRef(std::string_view /*manifestHash*/) { return {}; }

    // Atomically verify ref_count == 0, invoke removeBlock(), and prune the zero-ref row so a
    // concurrent 0->1 resurrection cannot have its on-disk blob deleted. Returns true if the block
    // was collected, false if skipped (referenced or absent).
    virtual Result<bool>
    collectIfUnreferenced(std::string_view blockHash,
                          const std::function<Result<void>()>& removeBlock) = 0;

    // Transaction support
    class ITransaction {
    public:
        virtual ~ITransaction() = default;

        // New signature with both compressed and uncompressed sizes
        virtual void increment(std::string_view blockHash, size_t compressedSize,
                               size_t uncompressedSize) = 0;
        // Legacy signature (assumes no compression: uncompressedSize = compressedSize)
        void increment(std::string_view blockHash, size_t blockSize) {
            increment(blockHash, blockSize, blockSize);
        }
        // Unknown-size legacy transaction records use a 1-byte sentinel because the
        // reference schema intentionally rejects zero-sized block rows.
        void increment(std::string_view blockHash) { increment(blockHash, 1, 1); }
        virtual void decrement(std::string_view blockHash) = 0;
        virtual void pruneReference(std::string_view blockHash) = 0;
        virtual void incrementManifest(std::string_view /*manifestHash*/) {}
        virtual void decrementManifest(std::string_view /*manifestHash*/) {}
        virtual Result<void> commit() = 0;
        virtual void rollback() = 0;
        virtual bool isActive() const = 0;
    };

    virtual std::unique_ptr<ITransaction> beginTransaction() = 0;

    // Release idle SQLite page cache memory if backed by SQLite (best-effort, non-blocking).
    virtual bool releaseIdleMemory() { return false; }
};

// Main reference counter implementation
class ReferenceCounter : public IReferenceCounter {
public:
    // Configuration options
    struct Config {
        std::filesystem::path databasePath;
        bool enableWAL = true;        // Write-Ahead Logging
        bool enableStatistics = true; // Track detailed statistics
        size_t cacheSize = 10000;     // SQLite page cache size
        size_t busyTimeout = 5000;    // Busy timeout in milliseconds
        bool enableAuditLog = false;  // Enable audit logging
    };

    explicit ReferenceCounter(Config config);
    ~ReferenceCounter();

    // Delete copy, enable move
    ReferenceCounter(const ReferenceCounter&) = delete;
    ReferenceCounter& operator=(const ReferenceCounter&) = delete;
    ReferenceCounter(ReferenceCounter&&) noexcept;
    ReferenceCounter& operator=(ReferenceCounter&&) noexcept;

    // Single operations
    using IReferenceCounter::increment; // Bring base class overload into scope
    Result<void> increment(std::string_view blockHash, size_t compressedSize,
                           size_t uncompressedSize) override;
    Result<void> decrement(std::string_view blockHash) override;

    // Batch operations with C++20 ranges
    template <BlockHashRange R> Result<void> incrementBatch(R&& hashes, size_t blockSize = 1) {
        auto txn = beginTransaction();
        if (!txn) {
            return Result<void>(ErrorCode::TransactionFailed);
        }

        for (const auto& hash : hashes) {
            txn->increment(hash, blockSize);
        }

        return txn->commit();
    }

    template <BlockInfoRange R> Result<void> incrementBatchWithSizes(R&& items) {
        auto txn = beginTransaction();
        if (!txn) {
            return Result<void>(ErrorCode::TransactionFailed);
        }

        for (const auto& item : items) {
            txn->increment(item.hash, item.size);
        }

        return txn->commit();
    }

    template <BlockHashRange R> Result<void> decrementBatch(R&& hashes) {
        auto txn = beginTransaction();
        if (!txn) {
            return Result<void>(ErrorCode::TransactionFailed);
        }

        for (const auto& hash : hashes) {
            txn->decrement(hash);
        }

        return txn->commit();
    }

    // Async batch operations with coroutines
    template <BlockHashRange R>
    std::future<Result<void>> incrementBatchAsync(R&& hashes, size_t blockSize = 1) {
        return std::async(std::launch::async,
                          [this, hashes = std::forward<R>(hashes), blockSize]() {
                              return incrementBatch(hashes, blockSize);
                          });
    }

    // Queries
    Result<uint64_t> getRefCount(std::string_view blockHash) const override;
    Result<bool> hasReferences(std::string_view blockHash) const override;
    Result<RefCountStats> getStats() const override;
    Result<std::optional<uint64_t>>
    getManifestRefCount(std::string_view manifestHash) const override;
    Result<void> deleteManifestRef(std::string_view manifestHash) override;

    // Get unreferenced blocks for garbage collection
    Result<std::vector<std::string>>
    getUnreferencedBlocks(size_t limit = 1000,
                          std::chrono::seconds minAge = std::chrono::seconds(3600)) const;

    // Transaction implementation with RAII
    class Transaction : public ITransaction {
        friend class ReferenceCounter;

    public:
        ~Transaction();

        // Delete copy, enable move
        Transaction(const Transaction&) = delete;
        Transaction& operator=(const Transaction&) = delete;
        Transaction(Transaction&&) noexcept;
        Transaction& operator=(Transaction&&) noexcept;

        // Operations
        using ITransaction::increment; // Bring legacy overloads into scope
        void increment(std::string_view blockHash, size_t compressedSize,
                       size_t uncompressedSize) override;
        void decrement(std::string_view blockHash) override;
        void pruneReference(std::string_view blockHash) override;
        void incrementManifest(std::string_view manifestHash) override;
        void decrementManifest(std::string_view manifestHash) override;

        // Batch operations for efficiency
        template <BlockHashRange R> void incrementBatch(R&& hashes, size_t blockSize = 1) {
            for (const auto& hash : hashes) {
                increment(hash, blockSize);
            }
        }

        template <BlockHashRange R> void decrementBatch(R&& hashes) {
            for (const auto& hash : hashes) {
                decrement(hash);
            }
        }

        // Transaction control
        Result<void> commit() override;
        void rollback() override;
        bool isActive() const override;

        // Get transaction ID
        int64_t getId() const { return transactionId_; }

    private:
        Transaction(ReferenceCounter* counter, int64_t id);

        ReferenceCounter* counter_;
        int64_t transactionId_;
        uint64_t dbGeneration_{0};
        bool active_;
        bool committed_;
        mutable std::mutex stateMutex_;

        // Track operations for potential rollback
        struct Operation {
            enum class Type { Increment, Decrement, IncrementManifest, DecrementManifest };
            Type type;
            std::string blockHash;
            size_t compressedSize;
            size_t uncompressedSize;
            int delta;
        };
        std::vector<Operation> operations_;
        std::vector<std::string> prunedHashes_;
    };

    std::unique_ptr<ITransaction> beginTransaction() override;

    // Apply multiple logical reference transactions under one SQLite transaction.
    Result<void> commitTransactionBatches(std::span<const RefTransactionBatch> batches);

    Result<bool> collectIfUnreferenced(std::string_view blockHash,
                                       const std::function<Result<void>()>& removeBlock) override;

    // Maintenance operations
    Result<void> vacuum();                // Optimize database
    Result<void> checkpoint();            // Checkpoint WAL
    Result<void> analyze();               // Update statistics
    bool releaseIdleMemory() override;    // Release idle SQLite page cache memory
    Result<uint64_t> pruneAuditHistory(); // Drop/recreate bloated audit and committed txn logs

    // Database backup
    Result<void> backup(const std::filesystem::path& destPath);
    Result<void> restore(const std::filesystem::path& srcPath);

    // Integrity check
    Result<bool> verifyIntegrity() const;

#ifdef YAMS_TESTING
    // Query PRAGMA synchronous on the live connection (0=OFF, 1=NORMAL, 2=FULL, 3=EXTRA)
    Result<int> testing_querySynchronousMode() const;
#endif

public:
    // Statistics update (for garbage collector)
    Result<void> updateStatistics(const std::string& statName, int64_t delta);

private:
    struct Impl;
    std::unique_ptr<Impl> pImpl;

    // Internal methods
    Result<void> initializeDatabase();
    Result<void> executeSchemaMigrations();
    Result<void> updateStatisticsLocked(const std::string& statName, int64_t delta);
};

// Garbage collector for unreferenced blocks
class GarbageCollector {
public:
    GarbageCollector(ReferenceCounter& refCounter, IStorageEngine& storageEngine);
    ~GarbageCollector();

    // Delete copy, enable move
    GarbageCollector(const GarbageCollector&) = delete;
    GarbageCollector& operator=(const GarbageCollector&) = delete;
    GarbageCollector(GarbageCollector&&) noexcept;
    GarbageCollector& operator=(GarbageCollector&&) noexcept;

    // Run garbage collection
    Result<GCStats> collect(const GCOptions& options = {});

    // Async garbage collection
    std::future<Result<GCStats>> collectAsync(const GCOptions& options = {});

    // Schedule periodic collection
    void scheduleCollection(std::chrono::seconds interval, const GCOptions& options = {});

    // Stop scheduled collection
    void stopScheduledCollection();

    // Check if collection is running
    bool isCollecting() const;

    // Get last collection stats
    GCStats getLastStats() const;

private:
    struct Impl;
    std::unique_ptr<Impl> pImpl;
};

// Factory functions
std::unique_ptr<IReferenceCounter> createReferenceCounter(ReferenceCounter::Config config);

std::unique_ptr<GarbageCollector> createGarbageCollector(ReferenceCounter& refCounter,
                                                         IStorageEngine& storageEngine);

// Utility functions
Result<void> rebuildReferenceDatabase(const std::filesystem::path& dbPath,
                                      const std::filesystem::path& storagePath,
                                      const std::filesystem::path& manifestsPath = {},
                                      const std::filesystem::path& metadataDbPath = {});

Result<void> rebuildReferenceDatabase(const std::filesystem::path& dbPath,
                                      const IStorageEngine& storageEngine,
                                      const std::filesystem::path& metadataDbPath = {});

} // namespace yams::storage
