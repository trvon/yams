#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/profiling.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/storage_engine.h>

#include "storage_key.h"

#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <fstream>
#include <limits>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif
#include <spdlog/fmt/fmt.h>
#include <atomic>
#include <condition_variable>
#include <thread>

namespace yams::storage {
namespace {

void notifyCollectionProgress(const GCOptions& options, const std::string& blockHash,
                              const GCStats& stats) {
    if (options.progressCallback) {
        options.progressCallback(blockHash, stats.blocksDeleted);
    }
}

void recordCollectionStatistics(ReferenceCounter& refCounter, const GCOptions& options,
                                const GCStats& stats) {
    if (options.dryRun || stats.blocksDeleted == 0) {
        return;
    }

    refCounter.updateStatistics("gc_runs", 1);
    refCounter.updateStatistics("gc_blocks_collected", static_cast<int64_t>(stats.blocksDeleted));
    refCounter.updateStatistics("gc_bytes_reclaimed", static_cast<int64_t>(stats.bytesReclaimed));
}

} // namespace

// Implementation details
struct GarbageCollector::Impl {
    ReferenceCounter& refCounter;
    StorageEngine& storageEngine;

    // Scheduling state
    std::thread schedulerThread;
    std::condition_variable schedulerCv;
    std::mutex schedulerMutex;
    std::atomic<bool> stopScheduler{false};
    std::atomic<bool> isCollecting{false};

    // Last collection stats
    mutable std::mutex statsMutex;
    GCStats lastStats;

    Impl(ReferenceCounter& rc, StorageEngine& se) : refCounter(rc), storageEngine(se) {}

    ~Impl() { stopScheduledCollection(); }

    void stopScheduledCollection() {
        {
            std::lock_guard lock(schedulerMutex);
            stopScheduler = true;
        }
        schedulerCv.notify_all();
        if (schedulerThread.joinable()) {
            schedulerThread.join();
        }
    }
};

namespace {

void processCollectibleBlock(ReferenceCounter& refCounter, StorageEngine& storageEngine,
                             const GCOptions& options, const std::string& blockHash,
                             GCStats& stats) {
    const auto blockSizeResult = storageEngine.getBlockSize(blockHash);
    if (options.dryRun) {
        auto refCountResult = refCounter.getRefCount(blockHash);
        if (!refCountResult || refCountResult.value() > 0) {
            return;
        }
        notifyCollectionProgress(options, blockHash, stats);
        return;
    }

    auto collectResult = refCounter.collectIfUnreferenced(
        blockHash, [&storageEngine, &blockHash]() { return storageEngine.remove(blockHash); });
    if (!collectResult) {
        stats.errors.push_back(
            fmt::format("Failed to delete block {}: {}", blockHash, collectResult.error().message));
        return;
    }
    if (!collectResult.value()) {
        // Resurrected to ref_count > 0 or already pruned before we acquired dbMutex.
        return;
    }
    if (blockSizeResult) {
        stats.bytesReclaimed += blockSizeResult.value();
    }
    ++stats.blocksDeleted;
    notifyCollectionProgress(options, blockHash, stats);
}

} // namespace

// Constructor
GarbageCollector::GarbageCollector(ReferenceCounter& refCounter, StorageEngine& storageEngine)
    : pImpl(std::make_unique<Impl>(refCounter, storageEngine)) {}

// Destructor

// Move constructor
GarbageCollector::GarbageCollector(GarbageCollector&& other) noexcept {
    if (other.pImpl) {
        other.pImpl->stopScheduledCollection();
    }
    pImpl = std::move(other.pImpl);
}

// Move assignment
GarbageCollector& GarbageCollector::operator=(GarbageCollector&& other) noexcept {
    if (this != &other) {
        if (pImpl) {
            pImpl->stopScheduledCollection();
        }
        if (other.pImpl) {
            other.pImpl->stopScheduledCollection();
        }
        pImpl = std::move(other.pImpl);
    }
    return *this;
}

// Run garbage collection
Result<GCStats> GarbageCollector::collect(const GCOptions& options) {
    YAMS_ZONE_SCOPED_N("GarbageCollector::collect");

    // Check if already collecting
    bool expected = false;
    if (!pImpl->isCollecting.compare_exchange_strong(expected, true)) {
        spdlog::debug("Garbage collection already in progress");
        return Result<GCStats>(ErrorCode::OperationInProgress);
    }

    // RAII to ensure flag is reset
    struct CollectingGuard {
        std::atomic<bool>& flag;
        ~CollectingGuard() { flag = false; }
    } guard{pImpl->isCollecting};

    auto startTime = std::chrono::steady_clock::now();
    GCStats stats{};

    spdlog::debug("Starting garbage collection (dry_run: {}, max_blocks: {}, min_age: {}s)",
                  options.dryRun, options.maxBlocksPerRun, options.minAgeSeconds);

    bool commitSucceeded = true;
    try {
        // Get unreferenced blocks
        YAMS_ZONE_SCOPED_N("Get unreferenced blocks");
        auto blocksResult = pImpl->refCounter.getUnreferencedBlocks(
            options.maxBlocksPerRun, std::chrono::seconds(options.minAgeSeconds));

        if (!blocksResult) {
            return Result<GCStats>(blocksResult.error());
        }

        const auto& blocks = blocksResult.value();
        stats.blocksScanned = blocks.size();

        // Process each block (collectIfUnreferenced serializes ref_count == 0 check,
        // on-disk deletion, and row pruning under ReferenceCounter's dbMutex).
        {
            YAMS_ZONE_SCOPED_N("Process blocks");
            for (const auto& blockHash : blocks) {
                processCollectibleBlock(pImpl->refCounter, pImpl->storageEngine, options, blockHash,
                                        stats);
            }
        }

    } catch (const std::exception& e) {
        commitSucceeded = false;
        stats.errors.push_back(fmt::format("Exception during collection: {}", e.what()));
        spdlog::error("Garbage collection failed: {}", e.what());
    }

    // Calculate duration
    auto endTime = std::chrono::steady_clock::now();
    stats.duration = std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime);

    {
        std::lock_guard lock(pImpl->statsMutex);
        pImpl->lastStats = stats;
    }
    if (commitSucceeded) {
        recordCollectionStatistics(pImpl->refCounter, options, stats);
    }

    spdlog::debug(
        "Garbage collection completed: {} blocks scanned, {} deleted, {} bytes reclaimed in {}ms",
        stats.blocksScanned, stats.blocksDeleted, stats.bytesReclaimed, stats.duration.count());

    if (!commitSucceeded) {
        return Result<GCStats>(ErrorCode::TransactionFailed);
    }
    return stats;
}

// Async garbage collection
std::future<Result<GCStats>> GarbageCollector::collectAsync(const GCOptions& options) {
    return std::async(std::launch::async,
                      [this, options = options]() -> Result<GCStats> { return collect(options); });
}

// Schedule periodic collection
void GarbageCollector::scheduleCollection(std::chrono::seconds interval, const GCOptions& options) {
    // Stop any existing scheduler
    stopScheduledCollection();

    pImpl->stopScheduler = false;

    // Start scheduler thread
    pImpl->schedulerThread = std::thread([this, interval, options]() {
        spdlog::debug("Started scheduled garbage collection (interval: {}s)", interval.count());

        while (!pImpl->stopScheduler) {
            // Wait for interval or stop signal
            std::unique_lock lock(pImpl->schedulerMutex);
            if (pImpl->schedulerCv.wait_for(lock, interval,
                                            [this] { return pImpl->stopScheduler.load(); })) {
                break; // Stop requested
            }

            // Run collection
            if (!pImpl->stopScheduler) {
                spdlog::debug("Running scheduled garbage collection");
                auto result = collect(options);
                if (!result) {
                    spdlog::error("Scheduled garbage collection failed");
                }
            }
        }

        spdlog::debug("Stopped scheduled garbage collection");
    });
}

// Stop scheduled collection
void GarbageCollector::stopScheduledCollection() {
    pImpl->stopScheduledCollection();
}

// Check if collection is running
bool GarbageCollector::isCollecting() const {
    return pImpl->isCollecting.load();
}

// Get last collection stats
GCStats GarbageCollector::getLastStats() const {
    std::lock_guard lock(pImpl->statsMutex);
    return pImpl->lastStats;
}

// Factory function
std::unique_ptr<GarbageCollector> createGarbageCollector(ReferenceCounter& refCounter,
                                                         StorageEngine& storageEngine) {
    return std::make_unique<GarbageCollector>(refCounter, storageEngine);
}

namespace {

#ifndef _WIN32
bool syncRebuildFd(int fd) noexcept {
#if defined(__APPLE__) && defined(F_BARRIERFSYNC)
    if (::fcntl(fd, F_BARRIERFSYNC) == 0) {
        return true;
    }
    return ::fcntl(fd, F_FULLFSYNC) == 0 || ::fsync(fd) == 0;
#elif defined(__APPLE__)
    return ::fcntl(fd, F_FULLFSYNC) == 0 || ::fsync(fd) == 0;
#else
    return ::fsync(fd) == 0;
#endif
}

bool fsyncRebuildFile(const std::filesystem::path& path) {
    int flags = O_RDONLY;
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
    const int fd = ::open(path.c_str(), flags);
    if (fd < 0) {
        return false;
    }
    const bool ok = syncRebuildFd(fd);
    ::close(fd);
    return ok;
}

bool fsyncRebuildDirectory(const std::filesystem::path& dir) {
    const std::filesystem::path targetDir = dir.empty() ? std::filesystem::path(".") : dir;
    int flags = O_RDONLY;
#ifdef O_DIRECTORY
    flags |= O_DIRECTORY;
#endif
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
    const int dirFd = ::open(targetDir.c_str(), flags);
    if (dirFd < 0) {
        const int err = errno;
        return err == EINVAL || err == EROFS || err == ENOSYS || err == EOPNOTSUPP;
    }
    const int rc = ::fsync(dirFd);
    const int syncErr = rc == 0 ? 0 : errno;
    ::close(dirFd);
    return rc == 0 || syncErr == EINVAL || syncErr == EROFS || syncErr == ENOSYS ||
           syncErr == EOPNOTSUPP;
}
#else
bool fsyncRebuildFile(const std::filesystem::path&) {
    return true;
}
bool fsyncRebuildDirectory(const std::filesystem::path&) {
    return true;
}
#endif

Result<void> scanManifestRoot(const std::filesystem::path& root,
                              const manifest::ManifestManager& manifestManager,
                              std::unordered_set<std::string>& manifestedDocHashes,
                              std::unordered_map<std::string, uint64_t>& refCounts) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (root.empty() || !fs::exists(root, ec)) {
        if (ec) {
            return Error{ErrorCode::IOError,
                         "Failed to stat manifest root " + root.string() + ": " + ec.message()};
        }
        return {};
    }

    for (fs::recursive_directory_iterator it(root, ec), endIt; !ec && it != endIt;
         it.increment(ec)) {
        std::error_code fileEc;
        if (!it->is_regular_file(fileEc) || fileEc) {
            if (fileEc) {
                return Error{ErrorCode::IOError, "Failed to inspect manifest entry " +
                                                     it->path().string() + ": " + fileEc.message()};
            }
            continue;
        }
        if (it->path().extension() != kManifestKeySuffix) {
            continue;
        }

        std::ifstream file(it->path(), std::ios::binary | std::ios::ate);
        if (!file) {
            return Error{ErrorCode::IOError,
                         "Failed to open manifest file: " + it->path().string()};
        }
        const auto fileSize = file.tellg();
        if (fileSize <= 0) {
            return Error{ErrorCode::CorruptedData,
                         "Empty or unreadable manifest file: " + it->path().string()};
        }
        file.seekg(0, std::ios::beg);

        std::vector<std::byte> rawBytes(static_cast<size_t>(fileSize));
        file.read(reinterpret_cast<char*>(rawBytes.data()), fileSize);
        if (!file) {
            return Error{ErrorCode::IOError,
                         "Failed to read manifest file: " + it->path().string()};
        }

        std::vector<std::byte> decodedPayload;
        std::span<const std::byte> manifestBytes(rawBytes.data(), rawBytes.size());
        if (compression::CompressionHeader::parse(manifestBytes).has_value()) {
            auto decoded = compression::decodeFramedPayload(manifestBytes);
            if (!decoded) {
                return Error{ErrorCode::CorruptedData, "Failed to decode compressed manifest " +
                                                           it->path().string() + ": " +
                                                           decoded.error().message};
            }
            decodedPayload = std::move(decoded).value();
            manifestBytes =
                std::span<const std::byte>(decodedPayload.data(), decodedPayload.size());
        }

        auto parsed = manifestManager.deserialize(manifestBytes);
        if (!parsed || !parsed.value().isValid()) {
            return Error{ErrorCode::CorruptedData,
                         "Invalid or corrupted manifest " + it->path().string() + ": " +
                             (parsed ? "manifest failed validation" : parsed.error().message)};
        }

        const auto& m = parsed.value();
        if (!manifestedDocHashes.insert(m.fileHash).second) {
            continue;
        }
        for (const auto& chunk : m.chunks) {
            if (!isHexHash(chunk.hash)) {
                return Error{ErrorCode::CorruptedData,
                             "Invalid chunk hash in manifest: " + it->path().string()};
            }
            refCounts[chunk.hash] += 1;
        }
    }
    if (ec) {
        return Error{ErrorCode::IOError, "Failed while scanning manifests under " + root.string() +
                                             ": " + ec.message()};
    }
    return {};
}

Result<bool> scanMetadataDirectDocuments(const std::filesystem::path& metadataDbPath,
                                         const std::unordered_set<std::string>& manifestedDocHashes,
                                         std::unordered_map<std::string, uint64_t>& refCounts) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (metadataDbPath.empty() || !fs::exists(metadataDbPath, ec)) {
        if (ec) {
            return Error{ErrorCode::IOError, "Failed to stat metadata database " +
                                                 metadataDbPath.string() + ": " + ec.message()};
        }
        return false;
    }

    sqlite3* rawDb = nullptr;
    const int openRc = sqlite3_open_v2(metadataDbPath.string().c_str(), &rawDb,
                                       SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX, nullptr);
    struct DbGuard {
        sqlite3* db{nullptr};
        ~DbGuard() {
            if (db) {
                sqlite3_close(db);
            }
        }
    } dbGuard{rawDb};

    if (openRc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to open metadata database " + metadataDbPath.string() + ": " +
                         (rawDb ? sqlite3_errmsg(rawDb) : sqlite3_errstr(openRc))};
    }

    sqlite3_busy_timeout(rawDb, 5000);
    sqlite3_stmt* rawStmt = nullptr;
    const char* sql =
        "SELECT sha256_hash FROM documents WHERE sha256_hash IS NOT NULL AND sha256_hash != ''";
    const int prepRc = sqlite3_prepare_v2(rawDb, sql, -1, &rawStmt, nullptr);
    if (prepRc != SQLITE_OK) {
        const std::string errMsg = sqlite3_errmsg(rawDb);
        if (errMsg.find("no such table") != std::string::npos) {
            return false;
        }
        return Error{ErrorCode::DatabaseError, "Failed to query documents table in " +
                                                   metadataDbPath.string() + ": " + errMsg};
    }

    struct StmtGuard {
        sqlite3_stmt* stmt{nullptr};
        ~StmtGuard() {
            if (stmt) {
                sqlite3_finalize(stmt);
            }
        }
    } stmtGuard{rawStmt};

    int stepRc = SQLITE_OK;
    while ((stepRc = sqlite3_step(rawStmt)) == SQLITE_ROW) {
        const unsigned char* text = sqlite3_column_text(rawStmt, 0);
        if (!text) {
            continue;
        }
        std::string docHash(reinterpret_cast<const char*>(text));
        if (isHexHash(docHash) && manifestedDocHashes.find(docHash) == manifestedDocHashes.end()) {
            refCounts[docHash] += 1;
        }
    }
    if (stepRc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     "Failed while reading documents table: " + std::string(sqlite3_errmsg(rawDb))};
    }
    return true;
}

} // namespace

// Utility function to rebuild reference database
Result<void> rebuildReferenceDatabase(const std::filesystem::path& dbPath,
                                      const std::filesystem::path& storagePath,
                                      const std::filesystem::path& manifestsPath,
                                      const std::filesystem::path& metadataDbPath) {
    spdlog::debug("Starting reference database rebuild from storage at {}", storagePath.string());

    namespace fs = std::filesystem;
    try {
        std::error_code ec;
        if (!fs::exists(storagePath, ec) || ec) {
            return Error{ErrorCode::NotFound,
                         "Storage directory not found: " + storagePath.string()};
        }

        // Normalize trailing slash before checking filename() == "objects".
        fs::path normStorage = storagePath.lexically_normal();
        if (normStorage.filename().empty()) {
            normStorage = normStorage.parent_path();
        }

        // Resolve optional manifests and metadata DB locations if not explicitly provided.
        fs::path effectiveManifestsPath = manifestsPath;
        if (effectiveManifestsPath.empty() && normStorage.filename() == "objects") {
            const fs::path candidate = normStorage.parent_path() / "manifests";
            if (fs::exists(candidate, ec) && !ec) {
                effectiveManifestsPath = candidate;
            }
        }

        fs::path effectiveMetadataDbPath = metadataDbPath;
        if (effectiveMetadataDbPath.empty() && normStorage.filename() == "objects" &&
            normStorage.parent_path().filename() == "storage") {
            const fs::path candidate = normStorage.parent_path().parent_path() / "yams.db";
            if (fs::exists(candidate, ec) && !ec) {
                effectiveMetadataDbPath = candidate;
            }
        }

        // 1. Scan manifests (fail closed on any corrupted or unreadable manifest).
        manifest::ManifestManager::Config manifestCfg;
        manifestCfg.enableCaching = false;
        manifest::ManifestManager manifestManager(manifestCfg);
        std::unordered_set<std::string> manifestedDocHashes;
        std::unordered_map<std::string, uint64_t> refCounts;

        bool manifestsSameAsStorage = false;
        if (!effectiveManifestsPath.empty()) {
            if (auto r = scanManifestRoot(effectiveManifestsPath, manifestManager,
                                          manifestedDocHashes, refCounts);
                !r) {
                return r;
            }
            std::error_code eqEc;
            manifestsSameAsStorage =
                fs::equivalent(effectiveManifestsPath, storagePath, eqEc) && !eqEc;
        }
        // Also scan any .manifest files stored directly under storagePath (unless equivalent).
        if (!manifestsSameAsStorage) {
            if (auto r =
                    scanManifestRoot(storagePath, manifestManager, manifestedDocHashes, refCounts);
                !r) {
                return r;
            }
        }

        // 2. Scan optional yams.db for direct (non-manifested) document references.
        bool scannedMetadataDb = false;
        if (!effectiveMetadataDbPath.empty()) {
            auto metaScan = scanMetadataDirectDocuments(effectiveMetadataDbPath,
                                                        manifestedDocHashes, refCounts);
            if (!metaScan) {
                return metaScan.error();
            }
            scannedMetadataDb = metaScan.value();
        }

        // 3. Scan CAS object shards for on-disk sizes (do not skip 0-byte objects).
        struct ObjectSizes {
            size_t compressedSize{0};
            size_t uncompressedSize{0};
        };
        std::unordered_map<std::string, ObjectSizes> onDiskSizes;
        size_t totalSize = 0;

        for (const auto& shardEntry : fs::directory_iterator(storagePath)) {
            if (!shardEntry.is_directory()) {
                continue;
            }

            for (const auto& blockEntry : fs::directory_iterator(shardEntry)) {
                if (!blockEntry.is_regular_file()) {
                    continue;
                }

                const std::string blockHash =
                    storageHashFromObjectPath(storagePath, blockEntry.path());
                if (!isValidStorageKey(blockHash) || isManifestKey(blockHash)) {
                    continue;
                }

                const size_t compressedSize = blockEntry.file_size();
                size_t uncompressedSize = compressedSize; // Default: assume not compressed

                // Try to read compression header to get uncompressed size
                if (compressedSize >= compression::CompressionHeader::SIZE) {
                    std::ifstream file(blockEntry.path(), std::ios::binary);
                    if (file) {
                        std::array<std::byte, compression::CompressionHeader::SIZE> headerBytes;
                        file.read(reinterpret_cast<char*>(headerBytes.data()), headerBytes.size());
                        if (file.gcount() == static_cast<std::streamsize>(headerBytes.size())) {
                            auto headerResult = compression::CompressionHeader::parse(headerBytes);
                            if (headerResult && headerResult.value().validate()) {
                                const auto& header = headerResult.value();
                                if (header.compressedSize <=
                                        std::numeric_limits<uint64_t>::max() -
                                            compression::CompressionHeader::SIZE &&
                                    static_cast<uint64_t>(compressedSize) ==
                                        compression::CompressionHeader::SIZE +
                                            header.compressedSize &&
                                    header.uncompressedSize <= std::numeric_limits<size_t>::max()) {
                                    uncompressedSize = static_cast<size_t>(header.uncompressedSize);
                                }
                            }
                        }
                    }
                }

                onDiskSizes.emplace(blockHash, ObjectSizes{compressedSize, uncompressedSize});
                totalSize += compressedSize;
            }
        }

        // 4. Rebuild into a temporary database before atomically swapping into dbPath.
        if (!dbPath.parent_path().empty()) {
            fs::create_directories(dbPath.parent_path(), ec);
        }
        auto tempDbPath = dbPath;
        tempDbPath += ".rebuild.tmp";
        std::error_code rmEc;
        fs::remove(tempDbPath, rmEc);
        auto tempWal = tempDbPath;
        tempWal += "-wal";
        auto tempShm = tempDbPath;
        tempShm += "-shm";
        fs::remove(tempWal, rmEc);
        fs::remove(tempShm, rmEc);

        size_t blocksRecorded = 0;
        {
            ReferenceCounter::Config config{
                .databasePath = tempDbPath, .enableWAL = false, .enableStatistics = true};
            auto refCounter = createReferenceCounter(config);

            auto txn = refCounter->beginTransaction();
            if (!txn) {
                fs::remove(tempDbPath, rmEc);
                return Result<void>(ErrorCode::TransactionFailed);
            }

            // Record every on-disk object with its true manifest+document reference multiplicity.
            for (const auto& [blockHash, sizes] : onDiskSizes) {
                // Schema enforces CHECK (block_size > 0) and uncompressed_size >= block_size;
                // use a 1-byte sentinel for 0-byte objects so they are tracked rather than skipped.
                const size_t recordedDisk = std::max<size_t>(sizes.compressedSize, 1);
                const size_t recordedUncompressed =
                    std::max<size_t>(sizes.uncompressedSize, recordedDisk);

                const auto it = refCounts.find(blockHash);
                if (it != refCounts.end() && it->second > 0) {
                    for (uint64_t i = 0; i < it->second; ++i) {
                        txn->increment(blockHash, recordedDisk, recordedUncompressed);
                    }
                } else if (!scannedMetadataDb) {
                    // Without yams.db we cannot distinguish a live direct blob from an orphan,
                    // so retain ref_count = 1 conservatively.
                    txn->increment(blockHash, recordedDisk, recordedUncompressed);
                } else {
                    // Both manifests and yams.db were scanned and neither references this object.
                    // Record it with ref_count = 0 so GC can reclaim it after minAge.
                    txn->increment(blockHash, recordedDisk, recordedUncompressed);
                    txn->decrement(blockHash);
                }

                blocksRecorded++;
                if (blocksRecorded % 1000 == 0) {
                    spdlog::info("Processed {} blocks ({} bytes)", blocksRecorded, totalSize);
                }
            }

            // Also record referenced chunk hashes that are currently missing from disk so
            // reference counts remain accurate to manifests/documents.
            for (const auto& [refHash, count] : refCounts) {
                if (count == 0 || onDiskSizes.find(refHash) != onDiskSizes.end()) {
                    continue;
                }
                for (uint64_t i = 0; i < count; ++i) {
                    txn->increment(refHash, 1, 1);
                }
                blocksRecorded++;
            }

            // Record one live manifest reference for every valid manifest found on disk.
            for (const auto& docHash : manifestedDocHashes) {
                txn->incrementManifest(docHash + std::string(kManifestKeySuffix));
            }

            auto commitResult = txn->commit();
            if (!commitResult) {
                fs::remove(tempDbPath, rmEc);
                return Result<void>(ErrorCode::TransactionFailed);
            }
        }

        if (!fsyncRebuildFile(tempDbPath)) {
            spdlog::warn("fsync failed on rebuilt reference database {}", tempDbPath.string());
        }

        // Remove stale sidecars at destination before swapping rebuilt DB into place.
        auto destWal = dbPath;
        destWal += "-wal";
        auto destShm = dbPath;
        destShm += "-shm";
        fs::remove(destWal, rmEc);
        fs::remove(destShm, rmEc);
        fs::rename(tempDbPath, dbPath);

        if (!fsyncRebuildDirectory(dbPath.parent_path())) {
            spdlog::warn("Directory fsync failed after reference database swap at {}",
                         dbPath.parent_path().string());
        }

        spdlog::info("Reference database rebuild completed: {} blocks, {} bytes total",
                     blocksRecorded, totalSize);

        return {};

    } catch (const std::exception& e) {
        spdlog::error("Failed to rebuild reference database: {}", e.what());
        return Result<void>(ErrorCode::Unknown);
    }
}

GarbageCollector::~GarbageCollector() = default;

} // namespace yams::storage
