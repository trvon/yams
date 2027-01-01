#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <string>
#include <string_view>
#include <thread>
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
#include <semaphore>
#include <stop_token>
#endif
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <queue>
#include <source_location>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <yams/metadata/database.h>

namespace yams::metadata {

/**
 * @brief Configuration for connection pool
 */
struct ConnectionPoolConfig {
    size_t minConnections = 2;
    size_t maxConnections = 10;
    float reservedConnectionsPct = 0.20f;
    std::chrono::seconds idleTimeout{300};
    std::chrono::seconds maxConnectionAge{3600};
    std::chrono::seconds connectTimeout{2};
    std::chrono::milliseconds busyTimeout{100};
    bool enableWAL = true;
    bool enableForeignKeys = true;
    bool readOnly =
        false; ///< When true, applies read-optimized PRAGMAs (no mmap, read_uncommitted)
    /// Optional SQLite page cache size in KiB (applied as PRAGMA cache_size = -N).
    /// When unset, desktop defaults (32 MiB readOnly / 256 MiB read-write + env overrides) apply.
    std::optional<int> cacheSizeKb;
    /// Optional SQLite WAL auto-checkpoint threshold in pages.
    /// When unset, defaults to 10000 pages.
    std::optional<int> walAutocheckpointPages;
    /// Optional SQLite journal_size_limit in bytes.
    std::optional<int64_t> journalSizeLimitBytes;
    /// Minimum age between acquire()-time SELECT 1 health probes (0 disables caching).
    std::chrono::seconds healthCheckInterval{30};
};

/**
 * @brief Priority for connection acquisition
 */
enum class ConnectionPriority { Normal, High };

class ConnectionPool;

/**
 * @brief Database connection wrapper with metadata
 */
class PooledConnection {
public:
    explicit PooledConnection(std::unique_ptr<Database> db, ConnectionPool* pool,
                              std::uint64_t generation = 0);
    ~PooledConnection();

    // Move-only
    PooledConnection(PooledConnection&& other) noexcept;
    PooledConnection& operator=(PooledConnection&& other) noexcept;
    PooledConnection(const PooledConnection&) = delete;
    PooledConnection& operator=(const PooledConnection&) = delete;

    /**
     * @brief Access the underlying database
     */
    Database* operator->() { return db_.get(); }
    const Database* operator->() const { return db_.get(); }
    Database& operator*() { return *db_; }
    const Database& operator*() const { return *db_; }

    /**
     * @brief Check if connection is valid
     */
    [[nodiscard]] bool isValid() const { return db_ != nullptr; }

    /**
     * @brief Get last access time
     */
    [[nodiscard]] std::chrono::steady_clock::time_point lastAccessed() const {
        return lastAccessed_;
    }

    /**
     * @brief Get creation time
     */
    [[nodiscard]] std::chrono::steady_clock::time_point createdAt() const { return createdAt_; }

    /**
     * @brief Mark connection as accessed
     */
    void touch() { lastAccessed_ = std::chrono::steady_clock::now(); }

    void markAcquired(std::string_view tag) {
        acquiredAt_ = std::chrono::steady_clock::now();
        holderTag_.assign(tag.data(), tag.size());
        hasCallerLocation_ = false;
    }

    void markAcquired(std::string_view explicitTag, std::source_location callerLocation) {
        acquiredAt_ = std::chrono::steady_clock::now();
        holderTag_.assign(explicitTag.data(), explicitTag.size());
        holderLocation_ = callerLocation;
        hasCallerLocation_ = explicitTag.empty();
    }

    [[nodiscard]] std::chrono::steady_clock::time_point acquiredAt() const { return acquiredAt_; }
    [[nodiscard]] const std::string& holderTag() const;
    [[nodiscard]] std::string formatHolderTag() const;

private:
    friend class ConnectionPool; // Allow ConnectionPool to access private members

    std::unique_ptr<Database> db_;
    ConnectionPool* pool_ = nullptr;
    std::chrono::steady_clock::time_point lastAccessed_;
    std::chrono::steady_clock::time_point createdAt_{std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point acquiredAt_{std::chrono::steady_clock::now()};
    mutable std::string holderTag_;
    std::source_location holderLocation_{};
    bool hasCallerLocation_{false};
    std::atomic<bool> returned_{false};
    uint64_t generation_ = 0; // PBI-079: Track which refresh generation this connection is from
};

/**
 * @brief Thread-safe database connection pool
 */
class ConnectionPool {
public:
    explicit ConnectionPool(const std::string& dbPath, const ConnectionPoolConfig& config = {});
    ~ConnectionPool();

    // Non-copyable, non-movable
    ConnectionPool(const ConnectionPool&) = delete;
    ConnectionPool& operator=(const ConnectionPool&) = delete;
    ConnectionPool(ConnectionPool&&) = delete;
    ConnectionPool& operator=(ConnectionPool&&) = delete;

    /**
     * @brief Initialize the connection pool
     */
    Result<void> initialize();

    /**
     * @brief Shutdown the connection pool
     */
    void shutdown();

    /**
     * @brief Acquire a connection from the pool
     * @param timeout Timeout for waiting for a connection
     * @param priority Priority level (High = client request, Normal = background operation)
     */
    Result<std::unique_ptr<PooledConnection>> acquire(
        std::chrono::milliseconds timeout = std::chrono::milliseconds(30000), // 30 seconds default
        ConnectionPriority priority = ConnectionPriority::Normal, std::string_view callerTag = {},
        std::source_location callerLocation = std::source_location::current());

    /**
     * @brief Execute a function with a connection
     */
    template <typename Func>
    auto withConnection(Func&& func, ConnectionPriority priority = ConnectionPriority::Normal,
                        std::string_view callerTag = {},
                        std::source_location callerLocation = std::source_location::current())
        -> std::invoke_result_t<Func, Database&> {
        auto connResult =
            acquire(std::chrono::milliseconds(30000), priority, callerTag, callerLocation);
        if (!connResult) {
            return connResult.error();
        }

        auto conn = std::move(connResult).value();
        conn->touch();

        try {
            return func(**conn);
        } catch (const std::exception& e) {
            return Error{ErrorCode::DatabaseError, e.what()};
        }
    }

    /**
     * @brief Get current pool statistics
     */
    static constexpr std::size_t kHolderHistogramBucketCount = 8;

    struct Stats {
        size_t totalConnections;
        size_t availableConnections;
        size_t activeConnections;
        size_t waitingRequests;
        size_t maxObservedWaiting;
        std::uint64_t totalWaitMicros;
        size_t timeoutCount;
        size_t totalAcquired;
        size_t totalReleased;
        size_t failedAcquisitions;
        std::array<std::uint64_t, kHolderHistogramBucketCount> holderDurationBuckets{};
        std::uint64_t slowHolderCount{0};
        std::uint64_t maxHolderMicros{0};
    };

    [[nodiscard]] Stats getStats() const;

    /// Completed maintenance passes (health check and idle pruning); lets tests wait for the
    /// maintenance thread to reach its wait instead of sleeping.
    [[nodiscard]] std::uint64_t maintenancePassCount() const noexcept {
        return maintenancePasses_.load(std::memory_order_acquire);
    }

    [[nodiscard]] const std::string& dbPath() const { return dbPath_; }

#if defined(YAMS_TESTING)
    /**
     * Install a callback invoked immediately before each connection creation.
     *
     * Test synchronization seam only. The callback MUST be installed before initialize() and
     * MUST NOT be changed while initialize(), acquire(), healthCheck(), or maintenance can run.
     * The callback runs on creation callers, may run concurrently, and MUST NOT throw.
     */
    void testing_setBeforeCreateHook(std::function<void()> hook) {
        beforeCreateForTesting_ = std::move(hook);
    }
#endif

    void setSlowHolderThreshold(std::chrono::milliseconds threshold) {
        slowHolderThresholdMicros_.store(static_cast<std::uint64_t>(threshold.count()) * 1000ULL,
                                         std::memory_order_relaxed);
    }

    static constexpr std::array<std::uint64_t, kHolderHistogramBucketCount>
        kHolderBucketUpperMicros{
            1'000ULL,     10'000ULL,     100'000ULL,    1'000'000ULL,
            5'000'000ULL, 10'000'000ULL, 30'000'000ULL, std::numeric_limits<std::uint64_t>::max()};

    /**
     * @brief Health check for all connections
     */
    Result<void> healthCheck();

    /**
     * @brief Interrupt blocked acquire() waiters during shutdown.
     *
     * Causes pending and future acquires to fail fast with OperationCancelled
     * instead of waiting for the normal timeout window.
     */
    void interruptPendingAcquires();

    /**
     * @brief Interrupt the statements running on every leased connection.
     *
     * Shutdown-only: calls sqlite3_interrupt on each connection currently handed out so request
     * handlers blocked inside a long query return with an error instead of pinning their worker
     * thread. Leases between statements are unaffected. Leases are not revoked; holders still
     * return their connections normally.
     *
     * @return number of leased connections interrupted
     */
    std::size_t interruptActiveConnections();

    /**
     * @brief Prune idle connections
     */
    void pruneIdleConnections();

    /**
     * @brief Release cached SQLite page memory on idle (non-leased) connections.
     *
     * Calls sqlite3_db_release_memory() on currently available connections without
     * touching or blocking active leased queries.
     *
     * @return number of idle connections whose SQLite cache was released
     */
    std::size_t releaseIdleMemory();

    /**
     * @brief Refresh all available connections (discard all idle connections)
     */
    void refreshAll();

private:
    friend class PooledConnection;

    std::string dbPath_;
    ConnectionPoolConfig config_;
    // Always present so YAMS_TESTING does not change ConnectionPool's object layout.
    std::function<void()> beforeCreateForTesting_;

#if defined(__APPLE__) && defined(__aarch64__)
    static constexpr std::size_t kCacheLineBytes = 128;
#elif defined(__cpp_lib_hardware_interference_size)
    static constexpr std::size_t kCacheLineBytes = std::hardware_destructive_interference_size;
#else
    static constexpr std::size_t kCacheLineBytes = 64;
#endif

    // Cache-line 1: lock + pool queues (written under mutex_)
    alignas(kCacheLineBytes) mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::queue<std::unique_ptr<PooledConnection>> available_;
    std::unordered_set<PooledConnection*> leased_;
    std::size_t pendingCreations_{0}; // Protected by mutex_; not yet published connections.
    bool initialized_{false};

    // Cache-line 2: hot atomic acquisition/release counters (isolated from mutex_ & read-mostly
    // lifecycle flags to avoid false sharing on 128B Apple Silicon and 64B x86 cache lines)
    alignas(kCacheLineBytes) std::atomic<size_t> totalConnections_{0};
    std::atomic<size_t> activeConnections_{0};
    std::atomic<size_t> waitingRequests_{0};
    std::atomic<size_t> maxWaitingRequests_{0};
    std::atomic<std::uint64_t> totalWaitMicros_{0};
    std::atomic<size_t> timeoutCount_{0};
    std::atomic<size_t> totalAcquired_{0};
    std::atomic<size_t> totalReleased_{0};
    std::atomic<size_t> failedAcquisitions_{0};

    // Cache-line 3: read-mostly lifecycle flags
    alignas(kCacheLineBytes) std::atomic<bool> shutdown_{false};
    std::atomic<bool> acquireInterrupted_{false};
    std::atomic<uint64_t> currentGeneration_{0}; // PBI-079: Incremented on refreshAll()

    // Cache-line 4: holder duration telemetry
    alignas(kCacheLineBytes) std::array<std::atomic<std::uint64_t>,
                                        kHolderHistogramBucketCount> holderDurationBuckets_{};
    std::atomic<std::uint64_t> slowHolderCount_{0};
    std::atomic<std::uint64_t> maxHolderMicros_{0};
    std::atomic<std::uint64_t> slowHolderThresholdMicros_{5'000'000ULL};
    std::atomic<std::uint64_t> maintenancePasses_{0};

#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    std::jthread maintenanceThread_;
#endif

    /**
     * @brief Create a new connection
     */
    Result<std::unique_ptr<Database>> createConnection();

    /**
     * @brief Reserve capacity, create outside mutex_, then settle the reservation.
     * @pre lock owns mutex_ and the caller has verified capacity is available.
     * @post lock owns mutex_ and pendingCreations_ has been restored, including on exceptions.
     */
    Result<std::unique_ptr<Database>>
    createConnectionOutsideLock(std::unique_lock<std::mutex>& lock);

    // Unified creation + shutdown/interrupt/stale-generation disposal helper shared by
    // acquire() and healthCheck(). Returns nullptr DB (with success) when stale-gen retry needed.
    struct FreshConnectionResult {
        std::unique_ptr<Database> db;
        std::uint64_t generation{0};
    };
    Result<FreshConnectionResult>
    tryCreateFreshConnectionLocked(std::unique_lock<std::mutex>& lock);

    /**
     * @brief Configure a new connection
     */
    Result<void> configureConnection(Database& db);

    /**
     * @brief Return a connection to the pool
     */
    void returnConnection(PooledConnection* conn);

    /**
     * @brief Check if a connection is still valid
     */
    bool isConnectionValid(const Database& db) const;

#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    void startMaintenanceThread();
#endif
};

/**
 * @brief RAII helper for automatic connection management
 */
class ScopedConnection {
public:
    explicit ScopedConnection(ConnectionPool& pool) : pool_(pool) {
        auto result = pool_.acquire();
        if (result) {
            conn_ = std::move(result).value();
        }
    }

    ~ScopedConnection() = default;

    // Non-copyable, movable
    ScopedConnection(const ScopedConnection&) = delete;
    ScopedConnection& operator=(const ScopedConnection&) = delete;
    ScopedConnection(ScopedConnection&&) = default;
    ScopedConnection& operator=(ScopedConnection&&) = delete;

    /**
     * @brief Check if connection was acquired successfully
     */
    [[nodiscard]] bool isValid() const { return conn_ && conn_->isValid(); }

    /**
     * @brief Access the database connection
     */
    Database* operator->() { return conn_ ? &(**conn_) : nullptr; }

    const Database* operator->() const { return conn_ ? &(**conn_) : nullptr; }

    Database& operator*() { return **conn_; }

    const Database& operator*() const { return **conn_; }

private:
    ConnectionPool& pool_;
    std::unique_ptr<PooledConnection> conn_;
};

} // namespace yams::metadata
