#include "storage_key.h"

#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <yams/common/fs_utils.h>
#include <yams/compat/thread_stop_compat.h>
#include <yams/compression/compression_utils.h>
#include <yams/compression/compressor_interface.h>
#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/crypto/hasher.h>
#include <yams/storage/storage_engine.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <functional>
#include <limits>
#include <optional>
#include <random>
#include <shared_mutex>
#include <span>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <yams/compat/unistd.h>
#ifndef _WIN32
#include <sys/stat.h>
#endif
#ifdef _WIN32
#include <windows.h> // CreateFileW / FlushFileBuffers (NOMINMAX/WIN32_LEAN_AND_MEAN set project-wide)
#endif

namespace yams::storage {

namespace {

std::string errnoMessage(int err) {
    return std::error_code(err, std::generic_category()).message();
}

#ifndef _WIN32
bool writeAllFd(int targetFd, const std::byte* ptr, size_t len) noexcept {
    size_t written = 0;
    while (written < len) {
        const ssize_t n = ::write(targetFd, ptr + written, len - written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            errno = EIO;
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

using yams::common::fsyncDirectory;
using yams::common::syncFileDescriptor;
#else
using yams::common::fsyncDirectory;
#endif

Result<std::optional<compression::CompressionHeader>>
parseExactCompressionHeader(std::span<const std::byte> data) {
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

#ifdef YAMS_TESTING
std::atomic<size_t> gAtomicWriteFailureAfterBytes{std::numeric_limits<size_t>::max()};
std::atomic<bool> gFileOpenFailure{false};
std::atomic<bool> gRenameFailure{false};
#endif

} // namespace

Result<std::vector<std::byte>> bytesForContentHash(std::span<const std::byte> storedBytes) {
    auto headerResult = parseExactCompressionHeader(storedBytes);
    if (!headerResult) {
        return headerResult.error();
    }
    const auto& header = headerResult.value();
    if (!header) {
        return std::vector<std::byte>(storedBytes.begin(), storedBytes.end());
    }

    const auto compressedBytes = storedBytes.subspan(compression::CompressionHeader::SIZE,
                                                     static_cast<size_t>(header->compressedSize));
    if (compression::calculateCRC32(compressedBytes) != header->compressedCRC32) {
        return Error(ErrorCode::HashMismatch, "Compressed object CRC mismatch");
    }

    const auto algorithm = static_cast<compression::CompressionAlgorithm>(header->algorithm);
    auto* compressor =
        compression::CompressionRegistry::instance().getThreadLocalCompressor(algorithm);
    if (!compressor) {
        return Error(ErrorCode::InvalidArgument, "Compressor not available for stored object");
    }

    auto decompressed = compressor->decompress(compressedBytes, header->uncompressedSize);
    if (!decompressed) {
        return decompressed.error();
    }
    if (decompressed.value().size() != header->uncompressedSize) {
        return Error(ErrorCode::CorruptedData, "Decompressed object size mismatch");
    }
    if (compression::calculateCRC32(std::span<const std::byte>(decompressed.value())) !=
        header->uncompressedCRC32) {
        return Error(ErrorCode::HashMismatch, "Decompressed object CRC mismatch");
    }

    return std::move(decompressed.value());
}

Result<size_t> cleanupStaleTempFiles(const std::filesystem::path& tempDir) {
    size_t cleanedCount = 0;
    std::error_code ec;

    if (!std::filesystem::exists(tempDir, ec)) {
        if (ec) {
            return Error{ErrorCode::IOError, "Failed to check temp directory: " + tempDir.string() +
                                                 ": " + ec.message()};
        }
        return cleanedCount;
    }

    for (std::filesystem::directory_iterator it(tempDir, ec), end; !ec && it != end;
         it.increment(ec)) {
        const auto& entry = *it;
        std::error_code entryEc;
        if (!entry.is_regular_file(entryEc) || entryEc) {
            continue;
        }

        const auto lastWrite = entry.last_write_time(entryEc);
        if (entryEc) {
            return Error{ErrorCode::IOError, "Failed to read temp file timestamp: " +
                                                 entry.path().string() + ": " + entryEc.message()};
        }

        const auto now = std::filesystem::file_time_type::clock::now();
        if (now - lastWrite <= std::chrono::hours(1)) {
            continue;
        }

        std::filesystem::remove(entry.path(), entryEc);
        if (entryEc) {
            return Error{ErrorCode::IOError, "Failed to remove temp file: " +
                                                 entry.path().string() + ": " + entryEc.message()};
        }
        ++cleanedCount;
    }
    if (ec) {
        return Error{ErrorCode::IOError,
                     "Failed to iterate temp directory: " + tempDir.string() + ": " + ec.message()};
    }

    return cleanedCount;
}

Result<size_t> pruneEmptyDirectories(const std::filesystem::path& root) {
    std::error_code ec;
    if (!std::filesystem::exists(root, ec)) {
        if (ec) {
            return Error{ErrorCode::IOError,
                         "Failed to check directory: " + root.string() + ": " + ec.message()};
        }
        return size_t{0};
    }

    std::vector<std::filesystem::path> directories;
    for (std::filesystem::recursive_directory_iterator it(root, ec), end; !ec && it != end;
         it.increment(ec)) {
        std::error_code entryEc;
        if (it->is_directory(entryEc) && !entryEc) {
            directories.push_back(it->path());
        }
    }
    if (ec) {
        return Error{ErrorCode::IOError,
                     "Failed to iterate directory tree: " + root.string() + ": " + ec.message()};
    }

    std::ranges::sort(directories, [](const auto& lhs, const auto& rhs) {
        return lhs.native().size() > rhs.native().size();
    });

    size_t removedCount = 0;
    for (const auto& dir : directories) {
        const bool isEmpty = std::filesystem::is_empty(dir, ec);
        if (ec) {
            return Error{ErrorCode::IOError,
                         "Failed to inspect directory: " + dir.string() + ": " + ec.message()};
        }
        if (!isEmpty) {
            continue;
        }

        std::filesystem::remove(dir, ec);
        if (ec) {
            return Error{ErrorCode::IOError,
                         "Failed to prune directory: " + dir.string() + ": " + ec.message()};
        }
        ++removedCount;
    }

    return removedCount;
}

// Constants
constexpr size_t TEMP_NAME_LENGTH = 16;
// Removed unused retry helpers; reintroduce if backoff is implemented

// Implementation details
struct StorageEngine::Impl {
    StorageConfig config;
    mutable std::shared_mutex globalMutex;
    mutable std::shared_mutex dirCacheMutex;
    mutable std::unordered_set<std::filesystem::path::string_type> knownDirs;
    mutable StorageStats stats;

    bool ensureDirCached(const std::filesystem::path& dir, std::error_code& ec) const {
        const auto& key = dir.native();
        {
            std::shared_lock<std::shared_mutex> lock(dirCacheMutex);
            if (knownDirs.contains(key)) {
                return true;
            }
        }
        if (!yams::common::ensureDirectories(dir, ec)) {
            return false;
        }
        // Syncing a file's folder does not make the folder's own entry durable. Every caller that
        // misses the cache syncs: another one may have created the folder and not synced it yet.
        if (config.fsyncBeforeRename && !fsyncDirectory(dir.parent_path())) {
            ec = std::make_error_code(std::errc::io_error);
            return false;
        }
        std::unique_lock<std::shared_mutex> lock(dirCacheMutex);
        knownDirs.insert(key);
        return true;
    }

    void invalidateDir(const std::filesystem::path& dir) const {
        std::unique_lock<std::shared_mutex> lock(dirCacheMutex);
        knownDirs.erase(dir.native());
    }

    void invalidateDirCache() const {
        std::unique_lock<std::shared_mutex> lock(dirCacheMutex);
        knownDirs.clear();
    }

    // Persistent lazy worker pool for storeBatch() so every chunk/manifest batch does not spawn
    // and join fresh OS threads.
    struct BatchWritePool {
        using TaskFn = std::function<void()>;
        // Bounds the idle threads (32 writers with the caller) when maxConcurrentWriters is larger.
        // Writers mostly wait for syncs, and syncs that wait together share a disk commit.
        static constexpr std::size_t kMaxBatchPoolWorkers = 31;

        std::mutex dispatchMutex;
        std::mutex stateMutex;
        std::condition_variable workCv;
        std::condition_variable doneCv;
        std::vector<yams::compat::jthread> workers;
        TaskFn currentTask;
        std::uint64_t generation{0};
        std::size_t activeWorkers{0};
        bool stop{false};

        ~BatchWritePool() {
            {
                std::lock_guard<std::mutex> lock(stateMutex);
                stop = true;
            }
            workCv.notify_all();
            workers.clear();
        }

        void ensureStartedLocked(std::size_t desiredWorkers) {
            if (!workers.empty() || desiredWorkers == 0) {
                return;
            }
            workers.reserve(desiredWorkers);
            const std::uint64_t startGen = generation;
            for (std::size_t i = 0; i < desiredWorkers; ++i) {
                workers.emplace_back([this, startGen]() {
                    std::uint64_t seenGen = startGen;
                    for (;;) {
                        TaskFn task;
                        {
                            std::unique_lock<std::mutex> lock(stateMutex);
                            workCv.wait(lock, [&]() { return stop || generation != seenGen; });
                            if (stop) {
                                return;
                            }
                            seenGen = generation;
                            task = currentTask;
                        }
                        struct ActiveGuard {
                            BatchWritePool* pool;
                            ~ActiveGuard() {
                                std::lock_guard<std::mutex> lock(pool->stateMutex);
                                if (pool->activeWorkers > 0 && --pool->activeWorkers == 0) {
                                    pool->doneCv.notify_one();
                                }
                            }
                        } guard{this};
                        if (task) {
                            try {
                                task();
                            } catch (const std::exception& e) {
                                spdlog::error("StorageEngine::BatchWritePool worker threw: {}",
                                              e.what());
                            } catch (...) {
                                spdlog::error(
                                    "StorageEngine::BatchWritePool worker threw unknown exception");
                            }
                        }
                    }
                });
            }
        }

        void run(std::size_t maxConfiguredWriters, const TaskFn& fn) {
            if (maxConfiguredWriters <= 1) {
                fn();
                return;
            }
            std::unique_lock<std::mutex> dispatchLock(dispatchMutex, std::try_to_lock);
            if (!dispatchLock.owns_lock()) {
                // Another caller currently owns the batch pool; execute inline rather than
                // spawning extra OS threads or blocking behind an unrelated batch.
                fn();
                return;
            }
            const std::size_t poolWorkers =
                std::min<std::size_t>(maxConfiguredWriters - 1, kMaxBatchPoolWorkers);
            {
                std::lock_guard<std::mutex> lock(stateMutex);
                ensureStartedLocked(poolWorkers);
                if (workers.empty()) {
                    dispatchLock.unlock();
                    fn();
                    return;
                }
                currentTask = fn;
                activeWorkers = workers.size();
                ++generation;
            }
            struct DrainGuard {
                BatchWritePool* pool;
                ~DrainGuard() {
                    std::unique_lock<std::mutex> lock(pool->stateMutex);
                    pool->doneCv.wait(lock, [&]() { return pool->activeWorkers == 0; });
                    pool->currentTask = nullptr;
                }
            } drainGuard{this};
            workCv.notify_all();
            fn();
        }
    } batchWritePool;

    // Mutex pool for per-hash write synchronization
    struct MutexPool {
        std::vector<std::unique_ptr<std::mutex>> mutexes;

        explicit MutexPool(size_t size) {
            YAMS_ASSERT(size > 0, "mutexPoolSize must be positive");
            mutexes.reserve(size);
            for (size_t i = 0; i < size; ++i) {
                mutexes.emplace_back(std::make_unique<std::mutex>());
            }
        }

        std::mutex& getMutex(std::string_view hash) {
            auto hashValue = std::hash<std::string_view>{}(hash);
            auto index = hashValue % mutexes.size();
            return *mutexes[index];
        }
    } writeMutexPool;

    explicit Impl(StorageConfig cfg)
        : config(std::move(cfg)), writeMutexPool(config.mutexPoolSize) {
        if (config.readOnly) {
            return;
        }
        // Initialize storage directory
        std::error_code ec;
        if (!yams::common::ensureDirectories(config.basePath / "objects", ec)) {
            throw std::runtime_error(
                fmt::format("Failed to create storage directory: {}", ec.message()));
        }

        if (!yams::common::ensureDirectories(config.basePath / "manifests", ec)) {
            throw std::runtime_error(
                fmt::format("Failed to create manifest directory: {}", ec.message()));
        }

        // Also syncs basePath, which covers the objects/ and manifests/ entries.
        if (!ensureDirCached(config.basePath / "temp", ec)) {
            throw std::runtime_error(
                fmt::format("Failed to create temp directory: {}", ec.message()));
        }

        // One sync per root covers all shard folders that already exist.
        for (const auto* root : {"objects", "manifests"}) {
            std::vector<std::filesystem::path::string_type> shards;
            for (std::filesystem::directory_iterator it(config.basePath / root, ec), end;
                 !ec && it != end; it.increment(ec)) {
                shards.push_back(it->path().native());
            }
            if (!ec && (!config.fsyncBeforeRename || fsyncDirectory(config.basePath / root))) {
                knownDirs.insert(shards.begin(), shards.end());
            }
        }
    }
};

StorageEngine::StorageEngine(StorageConfig config)
    : pImpl(std::make_unique<Impl>(std::move(config))) {
    spdlog::debug("Initialized storage engine at: {}", pImpl->config.basePath.string());
}

StorageEngine::~StorageEngine() = default;

StorageEngine::StorageEngine(StorageEngine&&) noexcept = default;
StorageEngine& StorageEngine::operator=(StorageEngine&&) noexcept = default;

std::filesystem::path StorageEngine::getObjectPath(std::string_view hash) const {
    // For manifest files, use a different path structure
    if (hash.ends_with(".manifest")) {
        // Store manifests in manifests/ab/cdef...manifest
        auto baseHash = hash.substr(0, hash.length() - 9); // Remove ".manifest"
        if (baseHash.length() < pImpl->config.shardDepth) {
            // DCHECK aborts in dev/CI; in release it compiles out and the throw
            // preserves backward-compatible catchable std::invalid_argument.
            YAMS_DCHECK(false, "Manifest hash too short for sharding");
            throw std::invalid_argument("Hash too short for sharding");
        }
        auto prefix = baseHash.substr(0, pImpl->config.shardDepth);
        auto suffix = baseHash.substr(pImpl->config.shardDepth);
        return pImpl->config.basePath / "manifests" / std::string(prefix) /
               (std::string(suffix) + ".manifest");
    }

    if (hash.length() < pImpl->config.shardDepth) {
        // DCHECK aborts in dev/CI; in release it compiles out and the throw
        // preserves backward-compatible catchable std::invalid_argument.
        YAMS_DCHECK(false, "Hash too short for sharding");
        throw std::invalid_argument("Hash too short for sharding");
    }

    // Create sharded path: objects/ab/cdef...
    auto prefix = hash.substr(0, pImpl->config.shardDepth);
    auto suffix = hash.substr(pImpl->config.shardDepth);

    return pImpl->config.basePath / "objects" / std::string(prefix) / std::string(suffix);
}

Result<std::filesystem::path> StorageEngine::getTempPath() const {
    // Temp directories can disappear under external cleanup of ephemeral stores (for example
    // /tmp cleanup between construction and a later write). Cache known dirs on the hot path and
    // retry with cache invalidation if open() later reports ENOENT.
    std::error_code ec;
    if (!pImpl->ensureDirCached(pImpl->config.basePath / "temp", ec)) {
        return Error{ErrorCode::PermissionDenied,
                     fmt::format("Failed to create temp directory: {}", ec.message())};
    }

    // Generate random temp filename using pre-computed hex table
    static thread_local std::random_device rd;
    static thread_local std::mt19937 gen(rd());
    static thread_local std::uniform_int_distribution<unsigned> dis(0, 15);
    static constexpr char kHexChars[] = "0123456789abcdef";

    std::string tempName;
    tempName.reserve(TEMP_NAME_LENGTH);

    for (size_t i = 0; i < TEMP_NAME_LENGTH; ++i) {
        tempName.push_back(kHexChars[dis(gen)]);
    }
    YAMS_DCHECK(tempName.size() == TEMP_NAME_LENGTH,
                "Temp name must be exactly TEMP_NAME_LENGTH chars");

    return pImpl->config.basePath / "temp" / tempName;
}

Result<void> StorageEngine::ensureDirectoryExists(const std::filesystem::path& path) const {
    std::error_code ec;
    if (!pImpl->ensureDirCached(path.parent_path(), ec)) {
        spdlog::error("Failed to create directory {}: {}", path.parent_path().string(),
                      ec.message());
        return Result<void>(ErrorCode::PermissionDenied);
    }

    return {};
}

Result<void> StorageEngine::atomicWrite(const std::filesystem::path& path,
                                        std::span<const std::byte> data,
                                        bool treatExistingAsSuccess) {
    // Ensure parent directory exists
    if (auto result = ensureDirectoryExists(path); !result) {
        return result;
    }

    // Write to temporary file
    auto tempPathRes = getTempPath();
    if (!tempPathRes) {
        return tempPathRes.error();
    }
    auto tempPath = std::move(tempPathRes.value());

#ifdef YAMS_TESTING
    if (gFileOpenFailure.load(std::memory_order_relaxed)) {
        return Error{ErrorCode::PermissionDenied, "Injected file open failure"};
    }
#endif

    auto removeTempQuiet = [&tempPath]() {
        std::error_code rmEc;
        std::filesystem::remove(tempPath, rmEc);
    };

#ifdef _WIN32
    {
        std::ofstream file(tempPath, std::ios::binary);
        if (!file) {
            pImpl->invalidateDir(tempPath.parent_path());
            std::error_code dirEc;
            if (pImpl->ensureDirCached(tempPath.parent_path(), dirEc)) {
                file.clear();
                file.open(tempPath, std::ios::binary);
            }
        }
        if (!file) {
            spdlog::error("Failed to create temp file: {}", tempPath.string());
            return Result<void>(ErrorCode::PermissionDenied);
        }

#ifdef YAMS_TESTING
        const auto failAfter = gAtomicWriteFailureAfterBytes.load(std::memory_order_relaxed);
        if (failAfter != std::numeric_limits<size_t>::max() && failAfter < data.size()) {
            file.write(reinterpret_cast<const char*>(data.data()),
                       static_cast<std::streamsize>(failAfter));
            file.flush();
            file.close();
            removeTempQuiet();
            return Error{ErrorCode::WriteError, "Injected partial atomic write failure"};
        }
#endif

        file.write(reinterpret_cast<const char*>(data.data()),
                   static_cast<std::streamsize>(data.size()));
        if (!file) {
            removeTempQuiet();
            return Result<void>(ErrorCode::Unknown);
        }
    }

    if (pImpl->config.fsyncBeforeRename) {
        HANDLE h = ::CreateFileW(tempPath.wstring().c_str(), GENERIC_READ | GENERIC_WRITE,
                                 FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
                                 OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h == INVALID_HANDLE_VALUE) {
            spdlog::warn("Failed to open temp file for fsync: {}", tempPath.string());
            removeTempQuiet();
            return Result<void>(ErrorCode::PermissionDenied);
        }
        if (!::FlushFileBuffers(h)) {
            spdlog::warn("FlushFileBuffers failed on {}", tempPath.string());
            ::CloseHandle(h);
            removeTempQuiet();
            return Result<void>(ErrorCode::IOError);
        }
        ::CloseHandle(h);
    }
#else
    // Single-fd POSIX write + sync avoids double open/close and std::ofstream overhead.
    constexpr int kOpenFlags = O_WRONLY | O_CREAT | O_TRUNC
#ifdef O_CLOEXEC
                               | O_CLOEXEC
#endif
        ;
    int fd = ::open(tempPath.c_str(), kOpenFlags, 0644);
    if (fd < 0 && errno == ENOENT) {
        const int origErr = errno;
        pImpl->invalidateDir(tempPath.parent_path());
        std::error_code dirEc;
        if (pImpl->ensureDirCached(tempPath.parent_path(), dirEc)) {
            fd = ::open(tempPath.c_str(), kOpenFlags, 0644);
        } else {
            spdlog::error("Failed to recreate temp directory {}: {}",
                          tempPath.parent_path().string(), dirEc.message());
            errno = origErr;
        }
    }
    if (fd < 0) {
        spdlog::error("Failed to create temp file: {} ({})", tempPath.string(),
                      errnoMessage(errno));
        return Result<void>(ErrorCode::PermissionDenied);
    }

#ifdef YAMS_TESTING
    const auto failAfter = gAtomicWriteFailureAfterBytes.load(std::memory_order_relaxed);
    if (failAfter != std::numeric_limits<size_t>::max() && failAfter < data.size()) {
        (void)writeAllFd(fd, data.data(), failAfter);
        ::close(fd);
        removeTempQuiet();
        return Error{ErrorCode::WriteError, "Injected partial atomic write failure"};
    }
#endif

    if (!writeAllFd(fd, data.data(), data.size())) {
        const int writeErr = errno;
        spdlog::error("Failed to write temp file {}: {}", tempPath.string(),
                      errnoMessage(writeErr));
        ::close(fd);
        removeTempQuiet();
        return Result<void>(ErrorCode::IOError);
    }

    // Sync temp file before rename: guarantees written data is ordered before the atomic rename
    // commits so a crash cannot expose a zero-byte or partial object.
    if (pImpl->config.fsyncBeforeRename) {
        if (!syncFileDescriptor(fd)) {
            const int syncErr = errno;
            spdlog::warn("fsync failed on {}: {}", tempPath.string(), errnoMessage(syncErr));
            ::close(fd);
            removeTempQuiet();
            return Result<void>(ErrorCode::IOError);
        }
    }

    if (::close(fd) != 0) {
        const int closeErr = errno;
        spdlog::warn("close failed on {}: {}", tempPath.string(), errnoMessage(closeErr));
        removeTempQuiet();
        return Result<void>(ErrorCode::IOError);
    }
#endif

    // Temp file must exist and contain data before rename.
    YAMS_DCHECK(std::filesystem::exists(tempPath), "Temp file must exist after successful write");

    // Atomic rename
    std::error_code ec;
    auto doRename = [&]() {
        auto attemptRename = [&]() {
            ec.clear();
            std::filesystem::rename(tempPath, path, ec);
            if (ec == std::errc::no_such_file_or_directory) {
                pImpl->invalidateDir(path.parent_path());
                std::error_code dirEc;
                if (pImpl->ensureDirCached(path.parent_path(), dirEc)) {
                    ec.clear();
                    std::filesystem::rename(tempPath, path, ec);
                }
            }
        };

        attemptRename();
#ifdef _WIN32
        // On Windows, MoveFileExW (used by std::filesystem::rename) can fail with
        // ERROR_ACCESS_DENIED / ERROR_SHARING_VIOLATION while a concurrent reader has the
        // target open. Retry briefly with bounded backoff so concurrent retrieve() + replace()
        // converges cleanly.
        constexpr int kMaxWinRenameRetries = 16;
        auto isTransientWinShareError = [](const std::error_code& err) {
            if (!err) {
                return false;
            }
            if (err == std::errc::permission_denied || err == std::errc::device_or_resource_busy) {
                return true;
            }
            if (err.category() == std::system_category()) {
                const int val = err.value();
                return val == ERROR_ACCESS_DENIED || val == ERROR_SHARING_VIOLATION ||
                       val == ERROR_LOCK_VIOLATION;
            }
            return false;
        };
        std::chrono::milliseconds backoff{1};
        for (int attempt = 0; attempt < kMaxWinRenameRetries && isTransientWinShareError(ec);
             ++attempt) {
            if (treatExistingAsSuccess) {
                std::error_code existsEc;
                if (std::filesystem::exists(path, existsEc) && !existsEc) {
                    break;
                }
            }
            std::this_thread::sleep_for(backoff);
            backoff = std::min(backoff * 2, std::chrono::milliseconds{5});
            attemptRename();
        }
#endif
    };
#ifdef YAMS_TESTING
    if (gRenameFailure.load(std::memory_order_relaxed)) {
        ec = std::make_error_code(std::errc::permission_denied);
    } else {
        doRename();
    }
#else
    doRename();
#endif

    if (ec) {
        // Clean up temp file
        removeTempQuiet();

        // Check if file already exists (not an error for insert-only content-addressed store,
        // but must remain an error for replace() overwrites).
        if (treatExistingAsSuccess && std::filesystem::exists(path)) {
            return {};
        }

        spdlog::error("Failed to rename {} to {}: {}", tempPath.string(), path.string(),
                      ec.message());
        return Result<void>(ErrorCode::Unknown);
    }

    if (pImpl->config.fsyncBeforeRename && !fsyncDirectory(path.parent_path())) {
        spdlog::error("Failed to sync directory {}", path.parent_path().string());
        if (treatExistingAsSuccess) {
            // A retry must write the object again, not find this unsynced one and succeed.
            std::filesystem::remove(path, ec);
        }
        return Error{ErrorCode::IOError, "Failed to sync object directory"};
    }

    YAMS_DCHECK(std::filesystem::exists(path),
                "Target file must exist after successful atomic rename");
    return {};
}

std::filesystem::path StorageEngine::getBasePath() const {
    return pImpl->config.basePath;
}

bool StorageEngine::verifyReadsEnabled() const noexcept {
    return pImpl->config.verifyReads;
}

Result<void> StorageEngine::store(std::string_view hash, std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    // Allow manifest keys (hash.manifest) and regular hashes. Both forms must be hex-only
    // to keep sharded paths below the storage root.
    if (!isValidStorageKey(hash)) {
        spdlog::error(
            "Invalid storage key for store: expected hex hash or hex hash manifest, got '{}'",
            hash);
        return Result<void>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

    // Block compaction from pruning shard directories while a write is in flight.
    std::shared_lock<std::shared_mutex> storageLock(pImpl->globalMutex);

    // Acquire per-hash write lock
    auto& hashMutex = pImpl->writeMutexPool.getMutex(hash);
    std::lock_guard<std::mutex> lock(hashMutex);

    // Double-check after acquiring lock. Never trust a 0-byte truncated existing object for
    // non-empty data, and when verifyReads is enabled heal bit-rotted existing objects on re-store.
    bool healExisting = false;
    uint64_t existingSize = 0;
    std::error_code existsEc;
    const bool pathExists = std::filesystem::exists(objectPath, existsEc);
    if (existsEc) {
        pImpl->stats.failedOperations.fetch_add(1);
        return Error{ErrorCode::IOError, "Failed to check object path: " + existsEc.message()};
    }
    if (pathExists) {
        std::error_code szEc;
        existingSize = std::filesystem::file_size(objectPath, szEc);
        if (szEc || (existingSize == 0 && !data.empty())) {
            spdlog::warn("Healing truncated/unreadable CAS object {} (existingSize={}, newSize={})",
                         hash, existingSize, data.size());
            if (szEc) {
                existingSize = 0;
            }
            healExisting = true;
        } else if (pImpl->config.verifyReads && !hash.ends_with(".manifest")) {
            std::ifstream existingFile(objectPath, std::ios::binary);
            std::vector<std::byte> storedBytes(static_cast<size_t>(existingSize));
            if (!existingFile || !existingFile.read(reinterpret_cast<char*>(storedBytes.data()),
                                                    static_cast<std::streamsize>(existingSize))) {
                spdlog::warn("Healing unreadable CAS object {}", hash);
                healExisting = true;
            } else {
                auto contentBytes = bytesForContentHash(storedBytes);
                if (!contentBytes ||
                    crypto::SHA256Hasher::hash(std::span<const std::byte>(
                        contentBytes.value().data(), contentBytes.value().size())) != hash) {
                    spdlog::warn("Healing corrupted CAS object {} during store()", hash);
                    healExisting = true;
                }
            }
        }
        if (!healExisting) {
            return {};
        }
    }

    // Perform atomic write (overwrite when healing a damaged existing object)
    auto result = atomicWrite(objectPath, data, /*treatExistingAsSuccess=*/!healExisting);

    if (result) {
        // Update statistics without double-counting totalObjects when healing an existing file.
        if (!healExisting) {
            pImpl->stats.totalObjects.fetch_add(1);
            pImpl->stats.totalBytes.fetch_add(data.size());
        } else if (data.size() >= existingSize) {
            pImpl->stats.totalBytes.fetch_add(data.size() - existingSize);
        } else {
            const uint64_t delta = existingSize - data.size();
            uint64_t cur = pImpl->stats.totalBytes.load(std::memory_order_relaxed);
            while (cur > 0) {
                const uint64_t next = (cur > delta) ? (cur - delta) : 0;
                if (pImpl->stats.totalBytes.compare_exchange_weak(cur, next,
                                                                  std::memory_order_relaxed)) {
                    break;
                }
            }
        }
        pImpl->stats.writeOperations.fetch_add(1);
        spdlog::debug("Stored object {} ({} bytes)", hash, data.size());
    } else {
        pImpl->stats.failedOperations.fetch_add(1);
    }

    return result;
}

Result<void> StorageEngine::replace(std::string_view hash, std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    if (!isValidStorageKey(hash)) {
        spdlog::error(
            "Invalid storage key for replace: expected hex hash or hex hash manifest, got '{}'",
            hash);
        return Result<void>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

    // Block compaction from pruning shard directories while a write is in flight.
    std::shared_lock<std::shared_mutex> storageLock(pImpl->globalMutex);

    // Acquire per-hash write lock
    auto& hashMutex = pImpl->writeMutexPool.getMutex(hash);
    std::lock_guard<std::mutex> lock(hashMutex);

    std::error_code szEc;
    const bool existed = std::filesystem::exists(objectPath, szEc) && !szEc;
    uint64_t oldSize = 0;
    if (existed) {
        oldSize = std::filesystem::file_size(objectPath, szEc);
        if (szEc) {
            oldSize = 0;
        }
    }

    auto result = atomicWrite(objectPath, data, /*treatExistingAsSuccess=*/false);
    if (result) {
        if (!existed) {
            pImpl->stats.totalObjects.fetch_add(1, std::memory_order_relaxed);
            pImpl->stats.totalBytes.fetch_add(data.size(), std::memory_order_relaxed);
        } else if (data.size() >= oldSize) {
            pImpl->stats.totalBytes.fetch_add(data.size() - oldSize, std::memory_order_relaxed);
        } else {
            const uint64_t delta = oldSize - data.size();
            uint64_t cur = pImpl->stats.totalBytes.load(std::memory_order_relaxed);
            while (!pImpl->stats.totalBytes.compare_exchange_weak(
                cur, cur > delta ? cur - delta : 0, std::memory_order_relaxed)) {
            }
        }
        pImpl->stats.writeOperations.fetch_add(1, std::memory_order_relaxed);
        spdlog::debug("Replaced object {} ({} -> {} bytes)", hash, oldSize, data.size());
    } else {
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
    }

    return result;
}

Result<void> StorageEngine::replaceIfExists(std::string_view hash,
                                            std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    if (!isValidStorageKey(hash)) {
        spdlog::error("Invalid storage key for replaceIfExists: expected hex hash or hex hash "
                      "manifest, got '{}'",
                      hash);
        return Result<void>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

    // Block compaction from pruning shard directories while a write is in flight.
    std::shared_lock<std::shared_mutex> storageLock(pImpl->globalMutex);

    // Acquire per-hash write lock so GC remove() cannot interleave between exists check and write.
    auto& hashMutex = pImpl->writeMutexPool.getMutex(hash);
    std::lock_guard<std::mutex> lock(hashMutex);

    std::error_code szEc;
    const bool objectExists = std::filesystem::exists(objectPath, szEc);
    if (szEc && szEc != std::errc::no_such_file_or_directory) {
        return Error{ErrorCode::IOError, "Failed to stat object: " + szEc.message()};
    }
    if (!objectExists) {
        return Error{ErrorCode::ChunkNotFound, "Object does not exist"};
    }
    szEc.clear();
    uint64_t oldSize = std::filesystem::file_size(objectPath, szEc);
    if (szEc) {
        if (szEc == std::errc::no_such_file_or_directory) {
            return Error{ErrorCode::ChunkNotFound, "Object does not exist"};
        }
        return Error{ErrorCode::IOError, "Failed to read object size: " + szEc.message()};
    }

    auto result = atomicWrite(objectPath, data, /*treatExistingAsSuccess=*/false);
    if (result) {
        if (data.size() >= oldSize) {
            pImpl->stats.totalBytes.fetch_add(data.size() - oldSize, std::memory_order_relaxed);
        } else {
            const uint64_t delta = oldSize - data.size();
            uint64_t cur = pImpl->stats.totalBytes.load(std::memory_order_relaxed);
            while (!pImpl->stats.totalBytes.compare_exchange_weak(
                cur, cur > delta ? cur - delta : 0, std::memory_order_relaxed)) {
            }
        }
        pImpl->stats.writeOperations.fetch_add(1, std::memory_order_relaxed);
        spdlog::debug("Replaced existing object {} ({} -> {} bytes)", hash, oldSize, data.size());
    } else {
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
    }

    return result;
}

std::vector<Result<void>> StorageEngine::storeBatch(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    if (items.empty())
        return {};
    if (pImpl->config.readOnly) {
        return std::vector<Result<void>>(
            items.size(), Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"});
    }

    std::vector<Result<void>> results(items.size());
    const std::size_t maxConfiguredWriters =
        std::max<std::size_t>(1, pImpl->config.maxConcurrentWriters);
    if (maxConfiguredWriters <= 1 || items.size() <= 2) {
        for (std::size_t i = 0; i < items.size(); ++i) {
            const auto& [hash, data] = items[i];
            results[i] = store(hash, std::span<const std::byte>(data.data(), data.size()));
        }
        return results;
    }

    std::atomic<std::size_t> next{0};
    auto writeNext = [&]() {
        for (;;) {
            const auto index = next.fetch_add(1, std::memory_order_relaxed);
            if (index >= items.size()) {
                return;
            }
            const auto& [hash, data] = items[index];
            results[index] = store(hash, std::span<const std::byte>(data.data(), data.size()));
        }
    };

    pImpl->batchWritePool.run(maxConfiguredWriters, writeNext);
    return results;
}

std::vector<Result<uint64_t>> StorageEngine::storeBatchWithSizes(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    auto results = storeBatch(items);
    std::vector<Result<uint64_t>> sized;
    sized.reserve(results.size());
    for (std::size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            sized.emplace_back(results[i].error());
        } else {
            sized.emplace_back(static_cast<uint64_t>(items[i].second.size()));
        }
    }
    return sized;
}

Result<IStorageEngine::RawObject> StorageEngine::retrieveRaw(std::string_view hash) const {
    // Allow manifest keys (hash.manifest) and regular hashes. Both forms must be hex-only
    // to keep sharded paths below the storage root.
    if (!isValidStorageKey(hash)) {
        spdlog::error(
            "Invalid storage key for retrieve: expected hex hash or hex hash manifest, got '{}'",
            hash);
        return Result<IStorageEngine::RawObject>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

#ifndef _WIN32
    // Fast POSIX read path: open + fstat + read avoids std::ifstream/filebuf heap buffers and
    // multiple lseek syscalls on the hot CAS scan path.
    const std::string pathStr = objectPath.string();
    int fd = -1;
    do {
        fd = ::open(pathStr.c_str(), O_RDONLY | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);

    if (fd < 0) {
        const int openErr = errno;
        if (openErr == ENOENT || openErr == ENOTDIR) {
            return Result<IStorageEngine::RawObject>(ErrorCode::ChunkNotFound);
        }
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
        return Result<IStorageEngine::RawObject>(ErrorCode::PermissionDenied);
    }

    struct FdCloser {
        int fd;
        ~FdCloser() {
            if (fd >= 0) {
                ::close(fd);
            }
        }
    } fdGuard{fd};

    struct stat st{};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
        return Result<IStorageEngine::RawObject>(ErrorCode::IOError);
    }

    const auto fileSize = static_cast<size_t>(st.st_size);
    if (fileSize == 0) {
        pImpl->stats.readOperations.fetch_add(1, std::memory_order_relaxed);
        IStorageEngine::RawObject obj;
        obj.header = std::nullopt;
        return obj;
    }

    IStorageEngine::RawObject obj;
    obj.data.resize(fileSize);
    size_t offset = 0;
    while (offset < fileSize) {
        const ssize_t n = ::read(fd, obj.data.data() + offset, fileSize - offset);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
            return Result<IStorageEngine::RawObject>(ErrorCode::IOError);
        }
        if (n == 0) {
            pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
            return Result<IStorageEngine::RawObject>(ErrorCode::CorruptedData);
        }
        offset += static_cast<size_t>(n);
    }

    YAMS_DCHECK(offset == fileSize, "File read should consume entire file");
    pImpl->stats.readOperations.fetch_add(1, std::memory_order_relaxed);
    obj.header = std::nullopt;
    return obj;
#else
    // Open directly without a separate stat() call on the hot path; distinguish NotFound
    // vs PermissionDenied only when opening fails.
    errno = 0;
    ::SetLastError(ERROR_SUCCESS);
    std::ifstream file(objectPath, std::ios::binary | std::ios::ate);
    if (!file) {
        // Retry briefly on Windows in case an atomic replace (MoveFileExW) is in flight and
        // caused a transient sharing/access violation. Only retry when the file exists so
        // missing-chunk lookups stay fast.
        constexpr int kMaxWinOpenRetries = 10;
        std::chrono::milliseconds backoff{1};
        for (int attempt = 0; attempt < kMaxWinOpenRetries && !file; ++attempt) {
            const int openErr = errno;
            const DWORD winErr = ::GetLastError();
            const bool transientShare = openErr == EACCES || winErr == ERROR_SHARING_VIOLATION ||
                                        winErr == ERROR_ACCESS_DENIED ||
                                        winErr == ERROR_LOCK_VIOLATION;
            if (!transientShare) {
                break;
            }
            std::error_code existsEc;
            if (!std::filesystem::exists(objectPath, existsEc) && !existsEc) {
                break;
            }
            std::this_thread::sleep_for(backoff);
            backoff = std::min(backoff * 2, std::chrono::milliseconds{5});
            file.clear();
            errno = 0;
            ::SetLastError(ERROR_SUCCESS);
            file.open(objectPath, std::ios::binary | std::ios::ate);
        }
    }
    if (!file) {
        std::error_code ec;
        if (!std::filesystem::exists(objectPath, ec) && !ec) {
            return Result<IStorageEngine::RawObject>(ErrorCode::ChunkNotFound);
        }
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
        return Result<IStorageEngine::RawObject>(ErrorCode::PermissionDenied);
    }

    auto fileSize = file.tellg();
    if (fileSize < 0) {
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
        return Result<IStorageEngine::RawObject>(ErrorCode::IOError);
    }
    file.seekg(0, std::ios::beg);

    if (fileSize == 0) {
        pImpl->stats.readOperations.fetch_add(1, std::memory_order_relaxed);
        IStorageEngine::RawObject obj;
        obj.header = std::nullopt;
        return obj;
    }

    IStorageEngine::RawObject obj;
    obj.data.resize(static_cast<size_t>(fileSize));
    file.read(reinterpret_cast<char*>(obj.data.data()), fileSize);

    if (!file) {
        pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
        return Result<IStorageEngine::RawObject>(ErrorCode::CorruptedData);
    }

    YAMS_DCHECK(static_cast<size_t>(file.tellg()) == static_cast<size_t>(fileSize),
                "File read should consume entire file");
    pImpl->stats.readOperations.fetch_add(1, std::memory_order_relaxed);
    obj.header = std::nullopt;
    return obj;
#endif
}

Result<std::vector<std::byte>> StorageEngine::retrieve(std::string_view hash) const {
    auto rawResult = retrieveRaw(hash);
    if (!rawResult) {
        return rawResult.error();
    }
    auto& data = rawResult.value().data;

    // Optional content-integrity verification: recompute hash and compare.
    // Manifest keys are keyed by the file hash they describe, not by the hash of the
    // serialized manifest bytes. Compressed objects are decoded via bytesForContentHash().
    if (pImpl->config.verifyReads && !isManifestKey(hash)) {
        auto contentBytes = bytesForContentHash(data);
        if (!contentBytes) {
            spdlog::error("Retrieve integrity decode failed for {}: {}", hash,
                          contentBytes.error().message);
            return contentBytes.error();
        }
        auto computed = crypto::SHA256Hasher::hash(
            std::span<const std::byte>(contentBytes.value().data(), contentBytes.value().size()));
        if (computed != hash) {
            spdlog::error("Retrieve hash mismatch for {}: computed={}", hash, computed);
            return Result<std::vector<std::byte>>(ErrorCode::HashMismatch);
        }
    }

    return std::move(data);
}

Result<bool> StorageEngine::exists(std::string_view hash) const noexcept {
    try {
        // Allow manifest keys (hash.manifest) and regular hashes. Both forms must be hex-only
        // to keep sharded paths below the storage root.
        if (!isValidStorageKey(hash)) {
            spdlog::error(
                "Invalid storage key for exists: expected hex hash or hex hash manifest, got '{}'",
                hash);
            return Result<bool>(ErrorCode::InvalidArgument);
        }

        auto objectPath = getObjectPath(hash);

        // Check existence
        return std::filesystem::exists(objectPath);

    } catch (const std::exception& e) {
        spdlog::error("Error checking existence of {}: {}", hash, e.what());
        return Result<bool>(ErrorCode::Unknown);
    }
}

Result<void> StorageEngine::remove(std::string_view hash) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    // Allow manifest keys (hash.manifest) and regular hashes. Both forms must be hex-only
    // to keep sharded paths below the storage root.
    if (!isValidStorageKey(hash)) {
        spdlog::error(
            "Invalid storage key for remove: expected hex hash or hex hash manifest, got '{}'",
            hash);
        return Result<void>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

    // Block compaction from pruning shard directories while a remove is in flight.
    std::shared_lock<std::shared_mutex> storageLock(pImpl->globalMutex);

    // Acquire per-hash write lock
    auto& hashMutex = pImpl->writeMutexPool.getMutex(hash);
    std::lock_guard<std::mutex> lock(hashMutex);

    std::error_code ec;
    bool pathExists = std::filesystem::exists(objectPath, ec);
    if (ec) {
        pImpl->stats.failedOperations.fetch_add(1);
        return Error{ErrorCode::IOError, "Failed to check object path: " + ec.message()};
    }
    if (!pathExists) {
        return Result<void>(ErrorCode::ChunkNotFound);
    }

    bool isFile = std::filesystem::is_regular_file(objectPath, ec);
    if (ec) {
        pImpl->stats.failedOperations.fetch_add(1);
        return Error{ErrorCode::IOError, "Failed to stat object path: " + ec.message()};
    }
    if (!isFile) {
        pImpl->stats.failedOperations.fetch_add(1);
        return Error{ErrorCode::IOError, "Object path is not a regular file"};
    }

    // Get file size before deletion
    auto fileSize = std::filesystem::file_size(objectPath, ec);
    if (ec) {
        pImpl->stats.failedOperations.fetch_add(1);
        return Error{ErrorCode::IOError, "Failed to size object before removal: " + ec.message()};
    }

    // Remove file
    if (!std::filesystem::remove(objectPath, ec)) {
        pImpl->stats.failedOperations.fetch_add(1);
        if (ec) {
            return Error{ErrorCode::PermissionDenied, "Failed to remove object: " + ec.message()};
        }
        return Error{ErrorCode::IOError, "Object was not removed"};
    }
    if (pImpl->config.fsyncBeforeRename) {
        if (!fsyncDirectory(objectPath.parent_path())) {
            spdlog::warn("Failed to fsync parent directory after removing {}", hash);
        }
    }

    // Update statistics using saturating subtraction to prevent underflow
    core::saturating_sub(pImpl->stats.totalObjects, uint64_t{1});
    core::saturating_sub(pImpl->stats.totalBytes, static_cast<uint64_t>(fileSize));
    pImpl->stats.deleteOperations.fetch_add(1);

    spdlog::debug("Removed object {} ({} bytes)", hash, fileSize);

    return {};
}

Result<IStorageEngine::BlockSizeInfo> StorageEngine::getBlockSizes(std::string_view hash) const {
    if (!isValidStorageKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid hash format"};
    }
    const auto objectPath = getObjectPath(hash);
    std::error_code ec;
    const auto sz = std::filesystem::file_size(objectPath, ec);
    if (ec) {
        if (ec == std::errc::no_such_file_or_directory) {
            return Error{ErrorCode::ChunkNotFound, "Object not found"};
        }
        return Error{ErrorCode::IOError, ec.message()};
    }
    const uint64_t stored = static_cast<uint64_t>(sz);
    if (stored < compression::CompressionHeader::SIZE) {
        return BlockSizeInfo{stored, stored, false};
    }
    std::ifstream in(objectPath, std::ios::binary);
    if (!in) {
        return Error{ErrorCode::IOError,
                     "Failed to open storage object for header probe: " + objectPath.string()};
    }
    std::array<std::byte, compression::CompressionHeader::SIZE> hdrBuf{};
    in.read(reinterpret_cast<char*>(hdrBuf.data()), static_cast<std::streamsize>(hdrBuf.size()));
    if (in.gcount() != static_cast<std::streamsize>(hdrBuf.size())) {
        return Error{ErrorCode::IOError,
                     "Short read probing storage object header: " + objectPath.string()};
    }
    return classifyBlockSizes(stored, hdrBuf);
}

Result<uint64_t> StorageEngine::getBlockSize(std::string_view hash) const {
    // Allow manifest keys (hash.manifest) and regular hashes. Both forms must be hex-only
    // to keep sharded paths below the storage root.
    if (!isValidStorageKey(hash)) {
        spdlog::error("Invalid storage key for getBlockSize: expected hex hash or hex hash "
                      "manifest, got '{}'",
                      hash);
        return Result<uint64_t>(ErrorCode::InvalidArgument);
    }

    auto objectPath = getObjectPath(hash);

    std::error_code ec;
    if (!std::filesystem::exists(objectPath, ec)) {
        return Result<uint64_t>(ErrorCode::ChunkNotFound);
    }

    auto fileSize = std::filesystem::file_size(objectPath, ec);
    if (ec) {
        return Result<uint64_t>(ErrorCode::IOError);
    }

    return static_cast<uint64_t>(fileSize);
}

std::future<Result<void>> StorageEngine::storeAsync(std::string_view hash,
                                                    std::span<const std::byte> data) {
    // Create a copy of the data for async operation
    std::vector<std::byte> dataCopy(data.begin(), data.end());
    std::string hashCopy(hash);

    return std::async(std::launch::async,
                      [this, hash = std::move(hashCopy), data = std::move(dataCopy)]() {
                          return store(hash, data);
                      });
}

std::future<Result<std::vector<std::byte>>>
StorageEngine::retrieveAsync(std::string_view hash) const {
    std::string hashCopy(hash);

    return std::async(std::launch::async,
                      [this, hash = std::move(hashCopy)]() { return retrieve(hash); });
}

std::future<Result<IStorageEngine::RawObject>>
StorageEngine::retrieveRawAsync(std::string_view hash) const {
    std::string hashCopy(hash);

    return std::async(std::launch::async,
                      [this, hash = std::move(hashCopy)]() { return retrieveRaw(hash); });
}

StorageStats StorageEngine::getStats() const noexcept {
    return pImpl->stats;
}

Result<uint64_t> StorageEngine::getStorageSize() const {
    uint64_t totalSize = 0;
    std::error_code ec;
    const auto objectsRoot = pImpl->config.basePath / "objects";
    if (!std::filesystem::exists(objectsRoot, ec)) {
        if (ec) {
            spdlog::error("Failed to check objects directory: {}", ec.message());
            return Error{ErrorCode::IOError, ec.message()};
        }
        return totalSize;
    }

    for (std::filesystem::recursive_directory_iterator it(objectsRoot, ec), end; !ec && it != end;
         it.increment(ec)) {
        std::error_code entryEc;
        const bool isReg = it->is_regular_file(entryEc);
        if (entryEc) {
            if (entryEc == std::errc::no_such_file_or_directory) {
                continue;
            }
            spdlog::error("Failed to stat storage object: {}", entryEc.message());
            return Error{ErrorCode::IOError, entryEc.message()};
        }
        if (isReg) {
            const auto sz = it->file_size(entryEc);
            if (entryEc) {
                if (entryEc == std::errc::no_such_file_or_directory) {
                    continue;
                }
                spdlog::error("Failed to read storage object size: {}", entryEc.message());
                return Error{ErrorCode::IOError, entryEc.message()};
            }
            totalSize += sz;
        }
    }
    if (ec) {
        spdlog::error("Failed to calculate storage size: {}", ec.message());
        return Error{ErrorCode::IOError, ec.message()};
    }

    return totalSize;
}

Result<std::vector<std::string>> StorageEngine::list(std::string_view prefix) const {
    std::vector<std::string> keys;
    const auto objectsRoot = pImpl->config.basePath / "objects";
    const auto manifestsRoot = pImpl->config.basePath / "manifests";

    auto collect = [&keys, prefix](const std::filesystem::path& root,
                                   bool manifests) -> Result<void> {
        std::error_code ec;
        if (!std::filesystem::exists(root, ec)) {
            if (ec) {
                return Error{ErrorCode::IOError, "Failed to check storage root: " + ec.message()};
            }
            return {};
        }

        for (std::filesystem::recursive_directory_iterator it(root, ec), end; !ec && it != end;
             it.increment(ec)) {
            std::error_code entryEc;
            if (!it->is_regular_file(entryEc) || entryEc) {
                continue;
            }

            auto key = storageHashFromObjectPath(root, it->path());
            if (manifests && !key.ends_with(".manifest")) {
                key += ".manifest";
            }
            if (!isValidStorageKey(key)) {
                continue;
            }
            if (prefix.empty() || key.starts_with(prefix)) {
                keys.push_back(std::move(key));
            }
        }
        if (ec) {
            return Error{ErrorCode::IOError, "Failed to list storage root: " + ec.message()};
        }
        return {};
    };

    if (auto result = collect(objectsRoot, false); !result) {
        return result.error();
    }
    if (auto result = collect(manifestsRoot, true); !result) {
        return result.error();
    }

    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    return keys;
}

Result<void> StorageEngine::verify() const {
    spdlog::debug("Starting storage verification...");

    size_t verifiedCount = 0;
    size_t errorCount = 0;
    const auto objectsRoot = pImpl->config.basePath / "objects";

    try {
        if (!std::filesystem::exists(objectsRoot)) {
            return Result<void>(ErrorCode::ChunkNotFound);
        }

        for (const auto& entry : std::filesystem::recursive_directory_iterator(objectsRoot)) {
            if (!entry.is_regular_file()) {
                continue;
            }

            const auto expectedKey = storageHashFromObjectPath(objectsRoot, entry.path());
            if (!isValidStorageKey(expectedKey)) {
                spdlog::warn("Storage verification found invalid object path: {}",
                             entry.path().string());
                ++errorCount;
                continue;
            }
            if (expectedKey.ends_with(".manifest")) {
                // Manifest integrity is content-store scoped: the manifest payload is not named by
                // its own content hash. ContentStore::verify() deserializes and validates manifests
                // against chunk objects and reference counts.
                ++verifiedCount;
                continue;
            }
            const auto expectedHash = expectedKey;

            std::ifstream file(entry.path(), std::ios::binary | std::ios::ate);
            if (!file) {
                spdlog::warn("Storage verification failed to open object: {}",
                             entry.path().string());
                ++errorCount;
                continue;
            }

            const auto fileSize = file.tellg();
            if (fileSize < 0) {
                spdlog::warn("Storage verification failed to size object: {}",
                             entry.path().string());
                ++errorCount;
                continue;
            }
            file.seekg(0, std::ios::beg);

            std::vector<std::byte> storedBytes(static_cast<size_t>(fileSize));
            file.read(reinterpret_cast<char*>(storedBytes.data()), fileSize);
            if (!file) {
                spdlog::warn("Storage verification failed to read object: {}",
                             entry.path().string());
                ++errorCount;
                continue;
            }

            auto contentBytes = bytesForContentHash(storedBytes);
            if (!contentBytes) {
                spdlog::warn("Storage verification failed to decode object {}: {}", expectedHash,
                             contentBytes.error().message);
                ++errorCount;
                continue;
            }

            const auto actualHash = crypto::SHA256Hasher::hash(std::span<const std::byte>(
                contentBytes.value().data(), contentBytes.value().size()));
            if (actualHash != expectedHash) {
                spdlog::warn("Storage verification hash mismatch for {}: calculated {}",
                             expectedHash, actualHash);
                ++errorCount;
                continue;
            }

            ++verifiedCount;
        }

        spdlog::debug("Storage verification complete: {} objects verified, {} errors",
                      verifiedCount, errorCount);

        return errorCount == 0 ? Result<void>{} : Result<void>(ErrorCode::CorruptedData);

    } catch (const std::exception& e) {
        spdlog::error("Storage verification failed: {}", e.what());
        return Result<void>(ErrorCode::Unknown);
    }
}

Result<void> StorageEngine::compact() {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    spdlog::debug("Starting storage compaction");

    // Serialize with store/remove so empty shard pruning cannot race target parent creation.
    std::unique_lock<std::shared_mutex> storageLock(pImpl->globalMutex);

    auto cleaned = cleanupStaleTempFiles(pImpl->config.basePath / "temp");
    if (!cleaned) {
        spdlog::error("Storage compaction temp-file cleanup failed: {}", cleaned.error().message);
        return cleaned.error();
    }

    size_t prunedDirectories = 0;
    for (const auto& root :
         {pImpl->config.basePath / "objects", pImpl->config.basePath / "manifests"}) {
        auto pruned = pruneEmptyDirectories(root);
        if (!pruned) {
            pImpl->invalidateDirCache();
            spdlog::error("Storage compaction directory pruning failed for {}: {}", root.string(),
                          pruned.error().message);
            return pruned.error();
        }
        prunedDirectories += pruned.value();
    }
    if (prunedDirectories > 0) {
        pImpl->invalidateDirCache();
    }

    spdlog::debug(
        "Storage compaction complete: removed {} stale temp files, pruned {} empty directories",
        cleaned.value(), prunedDirectories);
    return {};
}

Result<void> StorageEngine::cleanupTempFiles() {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "StorageEngine is read-only"};
    }
    spdlog::debug("Cleaning up temporary files...");

    auto cleaned = cleanupStaleTempFiles(pImpl->config.basePath / "temp");
    if (!cleaned) {
        spdlog::error("Temp file cleanup failed: {}", cleaned.error().message);
        return cleaned.error();
    }

    spdlog::debug("Cleaned up {} temporary files", cleaned.value());
    return {};
}

// AtomicFileWriter implementation
std::filesystem::path
AtomicFileWriter::generateTempName(const std::filesystem::path& target) const {
    auto timestamp = std::chrono::system_clock::now().time_since_epoch().count();
    std::random_device rngDevice;
    std::mt19937 gen(rngDevice());
    constexpr int RAND_ID_MIN = 1000;
    constexpr int RAND_ID_MAX = 9999;
    std::uniform_int_distribution<> dist(RAND_ID_MIN, RAND_ID_MAX);
    return {fmt::format("{}.tmp.{}.{}", target.string(), timestamp, dist(gen))};
}

auto AtomicFileWriter::writeImpl(const std::filesystem::path& path, std::span<const std::byte> data)
    -> Result<void> {
    const std::span<const std::uint8_t> bytes(reinterpret_cast<const std::uint8_t*>(data.data()),
                                              data.size());
    if (auto res = yams::common::atomicWriteFile(path, bytes,
                                                 {.restrictiveMode = false, .fsyncFile = true});
        !res) {
        return res.error();
    }
    if (!fsyncDirectory(path.parent_path())) {
        return Error{ErrorCode::IOError,
                     "Failed to sync directory: " + path.parent_path().string()};
    }
    return {};
}

auto AtomicFileWriter::writeBatch(
    std::vector<std::pair<std::filesystem::path, std::vector<std::byte>>> items)
    -> std::future<std::vector<Result<void>>> {
    return std::async(std::launch::async, [this, items = std::move(items)]() {
        std::vector<Result<void>> results;
        results.reserve(items.size());

        for (const auto& [path, data] : items) {
            results.push_back(writeImpl(path, data));
        }

        return results;
    });
}

// Factory function
auto createStorageEngine(StorageConfig config) -> std::unique_ptr<IStorageEngine> {
    return std::make_unique<StorageEngine>(std::move(config));
}

// Utility functions
auto initializeStorage(const std::filesystem::path& basePath) -> Result<void> {
    try {
        // Create directory structure
        if (!yams::common::ensureDirectories(basePath / "objects")) {
            return {ErrorCode::PermissionDenied};
        }

        if (!yams::common::ensureDirectories(basePath / "temp")) {
            return {ErrorCode::PermissionDenied};
        }

        if (!yams::common::ensureDirectories(basePath / "manifests")) {
            return {ErrorCode::PermissionDenied};
        }

        spdlog::debug("Initialized storage at: {}", basePath.string());
        return {};

    } catch (const std::exception& e) {
        spdlog::error("Failed to initialize storage: {}", e.what());
        return {ErrorCode::Unknown};
    }
}

auto validateStorageIntegrity(const std::filesystem::path& basePath) -> Result<bool> {
    try {
        // Check required directories exist
        if (!std::filesystem::exists(basePath / "objects") ||
            !std::filesystem::exists(basePath / "temp")) {
            return false;
        }

        return true;

    } catch (const std::exception& e) {
        spdlog::error("Storage validation failed: {}", e.what());
        return {ErrorCode::Unknown};
    }
}

#ifdef YAMS_TESTING
void StorageEngine::testing_setAtomicWriteFailureAfterBytes(size_t bytes) {
    gAtomicWriteFailureAfterBytes.store(bytes, std::memory_order_relaxed);
}

void StorageEngine::testing_clearAtomicWriteFailure() {
    gAtomicWriteFailureAfterBytes.store(std::numeric_limits<size_t>::max(),
                                        std::memory_order_relaxed);
}

void StorageEngine::testing_setFileOpenFailure(bool v) {
    gFileOpenFailure.store(v, std::memory_order_relaxed);
}

void StorageEngine::testing_setRenameFailure(bool v) {
    gRenameFailure.store(v, std::memory_order_relaxed);
}
#endif

} // namespace yams::storage
