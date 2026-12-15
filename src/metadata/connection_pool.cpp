#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdio>
#include <limits>
#include <source_location>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <yams/config/config_helpers.h>
#include <yams/core/thread_name.h>
#include <yams/metadata/connection_pool.h>
#include <yams/profiling.h>

namespace yams::metadata {

namespace {

bool metadata_pool_trace_enabled() {
    static std::atomic<int> cached{-1};
    int cachedValue = cached.load(std::memory_order_relaxed);
    if (cachedValue >= 0) {
        return cachedValue == 1;
    }

    const bool enabled = yams::config::read_env_bool("YAMS_METADATA_TRACE").valueOr(false);
    cached.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

std::string_view pool_role(const ConnectionPoolConfig& config) {
    if (config.readOnly) {
        return "read";
    }
    if (config.maxConnections == 1) {
        return "write";
    }
    return "mixed";
}

void trace_pool_lifetime(const char* event, const ConnectionPool* pool, std::string_view dbPath,
                         size_t availableCount, size_t leasedCount, size_t totalConnections,
                         size_t activeConnections) {
    if (!yams::config::db_lifetime_trace_enabled()) {
        return;
    }
    std::fprintf(stderr,
                 "[ConnectionPool:%s] this=%p path=%.*s available=%zu leased=%zu total=%zu "
                 "active=%zu\n",
                 event, static_cast<const void*>(pool), static_cast<int>(dbPath.size()),
                 dbPath.data(), availableCount, leasedCount, totalConnections, activeConnections);
    std::fflush(stderr);
}

bool sqlite_profile_trace_enabled() {
    static std::atomic<int> cached{-1};
    int cachedValue = cached.load(std::memory_order_relaxed);
    if (cachedValue >= 0) {
        return cachedValue == 1;
    }

    const bool enabled = yams::config::read_env_bool("YAMS_SQL_TRACE").valueOr(false);
    cached.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

int sqlite_profile_min_ms() {
    static std::atomic<int> cached{-1};
    int cachedValue = cached.load(std::memory_order_relaxed);
    if (cachedValue >= 0) {
        return cachedValue;
    }

    int value = 200;
    if (auto configured = yams::config::read_env_milliseconds("YAMS_SQL_TRACE_MIN_MS").value;
        configured && configured->count() > 0 &&
        configured->count() <= std::numeric_limits<int>::max()) {
        value = static_cast<int>(configured->count());
    }
    cached.store(value, std::memory_order_relaxed);
    return value;
}

int sqlite_profile_trace_callback(unsigned traceCode, void*, void* ptr, void* data) {
    if (traceCode != SQLITE_TRACE_PROFILE || ptr == nullptr || data == nullptr) {
        return 0;
    }

    auto* statement = static_cast<sqlite3_stmt*>(ptr);
    const auto elapsedNs = *static_cast<sqlite3_int64*>(data);
    const auto elapsedMs = elapsedNs / 1000000;
    if (elapsedMs < sqlite_profile_min_ms()) {
        return 0;
    }

    const char* sql = sqlite3_sql(statement);
    spdlog::warn("[sql-trace] elapsed_ms={} sql='{}'", elapsedMs, sql ? sql : "(null)");
    return 0;
}

std::string_view basenameView(std::string_view path) {
    const auto pos = path.find_last_of("/\\");
    if (pos == std::string_view::npos) {
        return path;
    }
    return path.substr(pos + 1);
}

std::string effectiveCallerTag(std::string_view explicitTag,
                               const std::source_location& callerLocation) {
    if (!explicitTag.empty()) {
        return std::string(explicitTag);
    }

    std::ostringstream out;
    out << basenameView(callerLocation.file_name()) << ':' << callerLocation.line();
    const std::string_view function = callerLocation.function_name();
    if (!function.empty()) {
        out << ' ' << function;
    }
    return out.str();
}

} // namespace

// PooledConnection implementation
PooledConnection::PooledConnection(std::unique_ptr<Database> db, ConnectionPool* pool,
                                   std::uint64_t generation)
    : db_(std::move(db)), pool_(pool), lastAccessed_(std::chrono::steady_clock::now()),
      generation_(generation) {}

PooledConnection::~PooledConnection() {
    if (db_ && pool_ && !returned_.exchange(true, std::memory_order_acq_rel)) {
        pool_->returnConnection(this);
    }
}

PooledConnection::PooledConnection(PooledConnection&& other) noexcept
    : db_(std::move(other.db_)), pool_(std::exchange(other.pool_, nullptr)),
      lastAccessed_(other.lastAccessed_), createdAt_(other.createdAt_),
      acquiredAt_(other.acquiredAt_), holderTag_(std::move(other.holderTag_)),
      returned_(other.returned_.exchange(true, std::memory_order_acq_rel)),
      generation_(other.generation_) {}

PooledConnection& PooledConnection::operator=(PooledConnection&& other) noexcept {
    if (this != &other) {
        if (db_ && pool_ && !returned_.exchange(true, std::memory_order_acq_rel)) {
            pool_->returnConnection(this);
        }
        db_ = std::move(other.db_);
        pool_ = std::exchange(other.pool_, nullptr);
        lastAccessed_ = other.lastAccessed_;
        createdAt_ = other.createdAt_;
        acquiredAt_ = other.acquiredAt_;
        holderTag_ = std::move(other.holderTag_);
        generation_ = other.generation_;
        returned_.store(other.returned_.exchange(true, std::memory_order_acq_rel),
                        std::memory_order_release);
    }
    return *this;
}

// ConnectionPool implementation
ConnectionPool::ConnectionPool(const std::string& dbPath, const ConnectionPoolConfig& config)
    : dbPath_(dbPath), config_(config) {
    trace_pool_lifetime("ctor", this, dbPath_, 0, 0, 0, 0);
}

ConnectionPool::~ConnectionPool() {
    shutdown();
    trace_pool_lifetime("dtor", this, dbPath_, 0, 0, totalConnections_.load(),
                        activeConnections_.load());
}

Result<void> ConnectionPool::initialize() {
    std::lock_guard<std::mutex> lock(mutex_);

    if (shutdown_) {
        return Error{ErrorCode::InvalidState, "Pool is shut down"};
    }

    // Create minimum connections
    for (size_t i = 0; i < config_.minConnections; ++i) {
        auto connResult = createConnection();
        if (!connResult) {
            // Clean up any created connections
            while (!available_.empty()) {
                available_.pop();
            }
            totalConnections_ = 0;
            return connResult.error();
        }

        auto pooledConn = std::make_unique<PooledConnection>(std::move(connResult).value(), this,
                                                             currentGeneration_.load());
        pooledConn->returned_ = true;

        available_.push(std::move(pooledConn));
        totalConnections_++;
    }

    spdlog::debug("Connection pool initialized with {} connections", config_.minConnections);
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    startMaintenanceThread();
#endif
    return {};
}

void ConnectionPool::shutdown() {
    std::unique_lock<std::mutex> lock(mutex_);

    if (shutdown_) {
        return; // Already shut down
    }

    trace_pool_lifetime("shutdown.begin", this, dbPath_, available_.size(), leased_.size(),
                        totalConnections_.load(), activeConnections_.load());

    shutdown_ = true;
    cv_.notify_all();

    // Clear all available connections
    while (!available_.empty()) {
        auto conn = std::move(available_.front());
        available_.pop();
        // Mark connection as returned to prevent callback
        conn->returned_ = true;
        if (conn->db_) {
            conn->db_->close();
            conn->db_.reset();
        }
    }

    for (auto* conn : leased_) {
        if (conn == nullptr) {
            continue;
        }
        // Interrupt any running SQLite statement BEFORE setting returned_ = true while we still
        // hold mutex_: any concurrent ~PooledConnection() observing returned_ == false will block
        // on mutex_ in returnConnection(), keeping conn and db_ alive across interrupt().
        if (conn->db_) {
            conn->db_->interrupt();
        }
        conn->returned_.store(true, std::memory_order_release);
    }
    leased_.clear();

    // Reset counters immediately - don't wait for active connections
    // They will handle shutdown state in their destructors
    totalConnections_ = 0;
    activeConnections_ = 0;
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    if (maintenanceThread_.joinable()) {
        maintenanceThread_.request_stop();
    }
#endif

    trace_pool_lifetime("shutdown.end", this, dbPath_, available_.size(), leased_.size(), 0, 0);
}

Result<std::unique_ptr<PooledConnection>>
ConnectionPool::acquire(std::chrono::milliseconds timeout, ConnectionPriority priority,
                        std::string_view callerTag, std::source_location callerLocation) {
    YAMS_ZONE_SCOPED_N("MetadataPool::acquire");
    const auto acquireRequestStart = std::chrono::steady_clock::now();
    const std::string effectiveTag = [&] {
        YAMS_ZONE_SCOPED_N("MetadataPool::callerTag");
        return effectiveCallerTag(callerTag, callerLocation);
    }();
    std::unique_lock<std::mutex> lock(mutex_, std::defer_lock);
    {
        YAMS_ZONE_SCOPED_N("MetadataPool::lock");
        lock.lock();
    }

    if (shutdown_) {
        return Error{ErrorCode::InvalidState, "Pool is shut down"};
    }
    if (acquireInterrupted_.load(std::memory_order_acquire)) {
        return Error{ErrorCode::OperationCancelled, "Connection acquire interrupted for shutdown"};
    }

    class WaitingRequestGuard {
    public:
        explicit WaitingRequestGuard(ConnectionPool& pool) : pool_(pool) {}
        ~WaitingRequestGuard() { finish(); }

        void activate() {
            if (active_)
                return;
            active_ = true;
            startedAt_ = std::chrono::steady_clock::now();
            const auto current = pool_.waitingRequests_.fetch_add(1, std::memory_order_relaxed) + 1;
            auto previous = pool_.maxWaitingRequests_.load(std::memory_order_relaxed);
            while (current > previous &&
                   !pool_.maxWaitingRequests_.compare_exchange_weak(
                       previous, current, std::memory_order_relaxed, std::memory_order_relaxed)) {
                // CAS loop updates 'previous' with the latest observed value.
            }
        }

        void markTimeout() { timeout_ = true; }

        void finish() {
            if (!active_)
                return;
            const auto ended = std::chrono::steady_clock::now();
            pool_.waitingRequests_.fetch_sub(1, std::memory_order_relaxed);
            const auto micros =
                std::chrono::duration_cast<std::chrono::microseconds>(ended - startedAt_).count();
            pool_.totalWaitMicros_.fetch_add(static_cast<std::uint64_t>(micros),
                                             std::memory_order_relaxed);
            if (timeout_) {
                pool_.timeoutCount_.fetch_add(1, std::memory_order_relaxed);
            }
            active_ = false;
            timeout_ = false;
        }

    private:
        ConnectionPool& pool_;
        bool active_{false};
        bool timeout_{false};
        std::chrono::steady_clock::time_point startedAt_;
    } waitingGuard(*this);

    const size_t reservedConns = static_cast<size_t>(static_cast<float>(config_.maxConnections) *
                                                     config_.reservedConnectionsPct);
    const size_t effectiveMaxConnections =
        (priority == ConnectionPriority::High)
            ? config_.maxConnections
            : (config_.maxConnections > reservedConns ? config_.maxConnections - reservedConns : 1);

    // Wait for available connection
    auto deadline = std::chrono::steady_clock::now() + timeout;

    for (;;) {
        while (available_.empty()) {
            // A stale-creation retry may have released mutex_ while closing its Database.
            if (shutdown_) {
                failedAcquisitions_++;
                return Error{ErrorCode::InvalidState, "Pool is shut down"};
            }
            if (acquireInterrupted_.load(std::memory_order_acquire)) {
                failedAcquisitions_++;
                return Error{ErrorCode::OperationCancelled,
                             "Connection acquire interrupted for shutdown"};
            }
            // Can we reserve capacity for a new connection?
            if (totalConnections_ + pendingCreations_ < effectiveMaxConnections) {
                const uint64_t creationGeneration = currentGeneration_.load();
                auto connResult = createConnectionOutsideLock(lock);

                if (shutdown_) {
                    lock.unlock(); // Destroy any successfully created Database outside mutex_.
                    failedAcquisitions_++;
                    return Error{ErrorCode::InvalidState, "Pool is shut down"};
                }
                if (acquireInterrupted_.load(std::memory_order_acquire)) {
                    lock.unlock(); // Destroy any successfully created Database outside mutex_.
                    failedAcquisitions_++;
                    return Error{ErrorCode::OperationCancelled,
                                 "Connection acquire interrupted for shutdown"};
                }
                if (!connResult) {
                    failedAcquisitions_++;
                    return connResult.error();
                }
                if (creationGeneration != currentGeneration_.load()) {
                    auto staleDb = std::move(connResult).value();
                    lock.unlock();
                    staleDb.reset();
                    lock.lock();
                    continue;
                }

                auto pooledConn = std::make_unique<PooledConnection>(std::move(connResult).value(),
                                                                     this, creationGeneration);

                pooledConn->markAcquired(effectiveTag);
                totalConnections_++;
                activeConnections_++;
                totalAcquired_++;
                leased_.insert(pooledConn.get());
                if (metadata_pool_trace_enabled()) {
                    const auto waitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                            std::chrono::steady_clock::now() - acquireRequestStart)
                                            .count();
                    spdlog::info(
                        "ConnectionPool::timeline event='acquire' pool='{}' tag='{}' "
                        "priority='{}' wait_us={} active={} available={} total={} waiting={} "
                        "created=true",
                        pool_role(config_), effectiveTag,
                        priority == ConnectionPriority::High ? "high" : "normal", waitUs,
                        activeConnections_.load(std::memory_order_relaxed), available_.size(),
                        totalConnections_.load(std::memory_order_relaxed),
                        waitingRequests_.load(std::memory_order_relaxed));
                }

                return pooledConn;
            }

            waitingGuard.activate();
            bool woke = false;
            {
                YAMS_ZONE_SCOPED_N("MetadataPool::wait");
#if defined(TRACY_ENABLE)
                // Name the wait by pool and caller so a profile says who queues for which pool.
                const std::string waitZoneName =
                    "MetadataPool::wait[" + std::string(pool_role(config_)) + "] " + effectiveTag;
                YAMS_ZONE_TRANSIENT_N(callerWaitZone, waitZoneName.c_str());
#endif
                woke = cv_.wait_until(lock, deadline, [this, effectiveMaxConnections] {
                    return !available_.empty() ||
                           totalConnections_ + pendingCreations_ < effectiveMaxConnections ||
                           shutdown_ || acquireInterrupted_.load(std::memory_order_acquire);
                });
            }
            if (!woke) {
                waitingGuard.markTimeout();
                waitingGuard.finish();
                failedAcquisitions_++;
                std::ostringstream holders;
                std::size_t shown = 0;
                const auto now = std::chrono::steady_clock::now();
                for (const auto* leased : leased_) {
                    if (!leased) {
                        continue;
                    }
                    if (shown++ > 0) {
                        holders << "; ";
                    }
                    const auto heldMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                            now - leased->acquiredAt())
                                            .count();
                    const auto& tag = leased->holderTag();
                    holders << (tag.empty() ? "<untagged>" : tag) << " held_ms=" << heldMs;
                    if (shown >= 8 && leased_.size() > shown) {
                        holders << "; +" << (leased_.size() - shown) << " more";
                        break;
                    }
                }
                const std::string holderSummary = holders.str();
                spdlog::error(
                    "[ConnectionPool] timeout acquiring connection tag='{}' priority={} active={} "
                    "available={} total={} waiting={} holders=[{}]",
                    effectiveTag.empty() ? "<untagged>" : effectiveTag,
                    priority == ConnectionPriority::High ? "high" : "normal",
                    activeConnections_.load(std::memory_order_relaxed), available_.size(),
                    totalConnections_.load(std::memory_order_relaxed),
                    waitingRequests_.load(std::memory_order_relaxed), holderSummary);
                return Error{
                    ErrorCode::Timeout,
                    "Timeout acquiring connection; active=" +
                        std::to_string(activeConnections_.load(std::memory_order_relaxed)) +
                        " available=" + std::to_string(available_.size()) + " total=" +
                        std::to_string(totalConnections_.load(std::memory_order_relaxed)) +
                        " holders=[" + holderSummary + "]"};
            }
            waitingGuard.finish();

            if (shutdown_) {
                failedAcquisitions_++;
                return Error{ErrorCode::InvalidState, "Pool is shut down"};
            }
            if (acquireInterrupted_.load(std::memory_order_acquire)) {
                failedAcquisitions_++;
                return Error{ErrorCode::OperationCancelled,
                             "Connection acquire interrupted for shutdown"};
            }
        }

        std::unique_ptr<PooledConnection> conn;
        const uint64_t currentGen = currentGeneration_.load();

        // Try up to 3 connections from the pool before creating a new one
        // Note: Validation is performed outside the lock to avoid blocking other threads
        for (int attempt = 0; attempt < 3; ++attempt) {
            // Pop connection under lock
            if (available_.empty()) {
                break;
            }
            conn = std::move(available_.front());
            available_.pop();
            conn->returned_ = false;

            // PBI-079: Check if connection is from an old generation (stale) - cheap check under
            // lock
            if (conn->generation_ < currentGen) {
                conn->returned_ = true; // Prevent destructor deadlock
                totalConnections_--;
                spdlog::debug("[PBI-079] Discarded stale connection (gen {}, current {})",
                              conn->generation_, currentGen);
                conn.reset();
                continue;
            }

            // Only run SQLite SELECT 1 validation when a connection has been idle longer than
            // healthCheckInterval; recently used open handles skip the extra round-trip.
            const auto now = std::chrono::steady_clock::now();
            const bool needsValidation =
                !conn->db_ || !conn->db_->isOpen() ||
                (config_.healthCheckInterval.count() > 0 &&
                 (now - conn->lastAccessed()) >= config_.healthCheckInterval);
            bool valid = conn->db_ && conn->db_->isOpen();
            if (needsValidation) {
                lock.unlock();
                valid = isConnectionValid(**conn);
                lock.lock();
            }

            if (valid) {
                break;
            } else {
                // Connection is stale, discard it
                conn->returned_ = true; // Prevent destructor deadlock
                totalConnections_--;
                spdlog::warn("Discarded stale connection on acquire (attempt {})", attempt + 1);
                conn.reset();
            }
        }

        // Route exhausted/invalid validation batches back through capacity admission. This also
        // handles an available queue drained by another validator while mutex_ was unlocked.
        if (!conn) {
            continue;
        }

        conn->touch();
        conn->markAcquired(effectiveTag);
        activeConnections_++;
        totalAcquired_++;
        leased_.insert(conn.get());

        waitingGuard.finish();

        if (metadata_pool_trace_enabled()) {
            const auto waitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - acquireRequestStart)
                                    .count();
            spdlog::info(
                "ConnectionPool::timeline event='acquire' pool='{}' tag='{}' priority='{}' "
                "wait_us={} active={} available={} total={} waiting={} created={}",
                pool_role(config_), effectiveTag,
                priority == ConnectionPriority::High ? "high" : "normal", waitUs,
                activeConnections_.load(std::memory_order_relaxed), available_.size(),
                totalConnections_.load(std::memory_order_relaxed),
                waitingRequests_.load(std::memory_order_relaxed), "false");
        }

        return conn;
    }
}

ConnectionPool::Stats ConnectionPool::getStats() const {
    std::lock_guard<std::mutex> lock(mutex_);

    Stats out{.totalConnections = totalConnections_,
              .availableConnections = available_.size(),
              .activeConnections = activeConnections_,
              .waitingRequests = waitingRequests_,
              .maxObservedWaiting = maxWaitingRequests_.load(std::memory_order_relaxed),
              .totalWaitMicros = totalWaitMicros_.load(std::memory_order_relaxed),
              .timeoutCount = timeoutCount_.load(std::memory_order_relaxed),
              .totalAcquired = totalAcquired_,
              .totalReleased = totalReleased_,
              .failedAcquisitions = failedAcquisitions_};
    for (std::size_t i = 0; i < kHolderHistogramBucketCount; ++i) {
        out.holderDurationBuckets[i] = holderDurationBuckets_[i].load(std::memory_order_relaxed);
    }
    out.slowHolderCount = slowHolderCount_.load(std::memory_order_relaxed);
    out.maxHolderMicros = maxHolderMicros_.load(std::memory_order_relaxed);
    return out;
}

void ConnectionPool::interruptPendingAcquires() {
    acquireInterrupted_.store(true, std::memory_order_release);
    cv_.notify_all();
}

std::size_t ConnectionPool::interruptActiveConnections() {
    // mutex_ keeps every leased connection open while it is interrupted: a lease leaves leased_
    // under mutex_ before its Database can be closed or handed back to available_.
    std::lock_guard<std::mutex> lock(mutex_);
    std::size_t interrupted = 0;
    for (auto* conn : leased_) {
        if (conn != nullptr && conn->db_ && conn->db_->isOpen()) {
            conn->db_->interrupt();
            ++interrupted;
        }
    }
    return interrupted;
}

Result<void> ConnectionPool::healthCheck() {
    std::unique_lock<std::mutex> lock(mutex_);

    for (;;) {
        if (shutdown_) {
            return Error{ErrorCode::InvalidState, "Pool is shut down"};
        }
        if (acquireInterrupted_.load(std::memory_order_acquire)) {
            return Error{ErrorCode::OperationCancelled,
                         "Connection creation interrupted for shutdown"};
        }

        const size_t physicalConnections = totalConnections_ + pendingCreations_;
        if (physicalConnections >= config_.minConnections ||
            physicalConnections >= config_.maxConnections) {
            return {};
        }

        const uint64_t creationGeneration = currentGeneration_.load();
        auto connResult = createConnectionOutsideLock(lock);

        if (shutdown_) {
            lock.unlock(); // Destroy any successfully created Database outside mutex_.
            return Error{ErrorCode::InvalidState, "Pool is shut down"};
        }
        if (acquireInterrupted_.load(std::memory_order_acquire)) {
            lock.unlock(); // Destroy any successfully created Database outside mutex_.
            return Error{ErrorCode::OperationCancelled,
                         "Connection creation interrupted for shutdown"};
        }
        if (!connResult) {
            return connResult.error();
        }
        if (creationGeneration != currentGeneration_.load()) {
            auto staleDb = std::move(connResult).value();
            lock.unlock();
            staleDb.reset();
            lock.lock();
            continue;
        }

        auto pooledConn = std::make_unique<PooledConnection>(std::move(connResult).value(), this,
                                                             creationGeneration);
        pooledConn->returned_ = true;
        available_.push(std::move(pooledConn));
        totalConnections_++;
        cv_.notify_all();
    }
}

void ConnectionPool::pruneIdleConnections() {
    std::lock_guard<std::mutex> lock(mutex_);

    if (available_.size() <= config_.minConnections) {
        return;
    }

    std::queue<std::unique_ptr<PooledConnection>> keep;
    auto now = std::chrono::steady_clock::now();
    size_t prunedIdle = 0;
    size_t prunedAge = 0;

    while (!available_.empty()) {
        auto conn = std::move(available_.front());
        available_.pop();

        auto age = now - conn->createdAt();
        auto idleTime = now - conn->lastAccessed();

        if (keep.size() + activeConnections_ < config_.minConnections) {
            if (age >= config_.maxConnectionAge) {
                conn->returned_ = true; // Prevent destructor deadlock
                totalConnections_--;
                prunedAge++;
                spdlog::debug("Pruned aged connection (age: {}s)",
                              std::chrono::duration_cast<std::chrono::seconds>(age).count());
            } else {
                keep.push(std::move(conn));
            }
            continue;
        }

        if (age >= config_.maxConnectionAge) {
            conn->returned_ = true; // Prevent destructor deadlock
            totalConnections_--;
            prunedAge++;
            spdlog::debug("Pruned aged connection (age: {}s)",
                          std::chrono::duration_cast<std::chrono::seconds>(age).count());
        } else if (idleTime >= config_.idleTimeout) {
            conn->returned_ = true; // Prevent destructor deadlock
            totalConnections_--;
            prunedIdle++;
            spdlog::debug("Pruned idle connection (idle: {}s)",
                          std::chrono::duration_cast<std::chrono::seconds>(idleTime).count());
        } else {
            keep.push(std::move(conn));
        }
    }

    available_ = std::move(keep);

    if (prunedIdle > 0 || prunedAge > 0) {
        spdlog::info("Connection pool pruned {} idle, {} aged connections", prunedIdle, prunedAge);
    }
}

std::size_t ConnectionPool::releaseIdleMemory() {
    if (shutdown_.load(std::memory_order_acquire)) {
        return 0;
    }

    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (!lock.owns_lock() || shutdown_.load(std::memory_order_relaxed) || available_.empty()) {
        return 0;
    }

    std::queue<std::unique_ptr<PooledConnection>> kept;
    std::size_t released = 0;
    while (!available_.empty()) {
        auto conn = std::move(available_.front());
        available_.pop();
        if (conn && conn->isValid()) {
            if (sqlite3* raw = (*conn)->rawHandle()) {
                if (sqlite3_db_release_memory(raw) == SQLITE_OK) {
                    ++released;
                }
            }
        }
        kept.push(std::move(conn));
    }
    available_ = std::move(kept);
    return released;
}

Result<std::unique_ptr<Database>>
ConnectionPool::createConnectionOutsideLock(std::unique_lock<std::mutex>& lock) {
    ++pendingCreations_;
    lock.unlock();

    auto result = [&]() -> Result<std::unique_ptr<Database>> {
        try {
            return createConnection();
        } catch (...) {
            lock.lock();
            --pendingCreations_;
            cv_.notify_all();
            throw;
        }
    }();
    lock.lock();
    --pendingCreations_;
    cv_.notify_all();
    return result;
}

Result<std::unique_ptr<Database>> ConnectionPool::createConnection() {
    YAMS_ZONE_SCOPED_N("MetadataPool::createConnection");
    if (beforeCreateForTesting_) {
        beforeCreateForTesting_();
    }
    auto db = std::make_unique<Database>();

    const auto mode = config_.readOnly ? ConnectionMode::ReadOnly : ConnectionMode::Create;
    auto openResult = db->open(dbPath_, mode);
    if (!openResult) {
        return openResult.error();
    }

    auto configResult = configureConnection(*db);
    if (!configResult) {
        return configResult.error();
    }

    return db;
}

Result<void> ConnectionPool::configureConnection(Database& db) {
    // Allow env-var override for busy_timeout (default from config, typically 15000ms)
    auto effectiveBusyTimeout = config_.busyTimeout;
    if (auto configured = yams::config::read_env_milliseconds("YAMS_DB_BUSY_TIMEOUT_MS").value;
        configured && configured->count() > 0) {
        effectiveBusyTimeout = *configured;
    }

    // Set busy timeout
    auto timeoutResult = db.setBusyTimeout(effectiveBusyTimeout);
    if (!timeoutResult) {
        return timeoutResult.error();
    }
    db.execute(
        "PRAGMA busy_timeout = " +
        std::to_string(effectiveBusyTimeout.count())); // nosemgrep: yams.cpp.dynamic-sql-execute

    // Enable WAL mode if requested.
    if (config_.enableWAL && !config_.readOnly) {
        auto walResult = db.enableWAL();
        if (!walResult) {
            spdlog::warn("WAL enable failed: {}", walResult.error().message);
        }
    }

    // Enable foreign keys if requested
    if (config_.enableForeignKeys) {
        auto fkResult = db.execute("PRAGMA foreign_keys = ON");
        if (!fkResult) {
            return fkResult.error();
        }
    }

    // Additional pragmas for performance (more relaxed when running tests)
#ifdef YAMS_TESTING
    if (!yams::config::getenv_copy("YAMS_TEST_TMPDIR").empty()) {
        db.execute("PRAGMA synchronous = OFF");
    } else {
        db.execute("PRAGMA synchronous = NORMAL");
    }
#else
    db.execute("PRAGMA synchronous = NORMAL");
#endif
    db.execute("PRAGMA temp_store = MEMORY");

    // mmap_size: both read and write connections use mmap to leverage the OS page cache.
    // With mmap, all connections share the same mapped memory region, so pages read from
    // disk once are visible to all connections without additional I/O. On external drives
    // (USB/NAS), this is critical: without mmap, N connections each call read() for the
    // same pages independently, causing N× the I/O traffic. 256MB covers the hot FTS5
    // index and metadata B-tree pages for typical corpora.
    //
    // Note: page-fault storms were previously a concern for external drives, but the
    // alternative (N × read() syscalls for the same pages) is worse. The OS page cache
    // handles mmap'd page faults efficiently on macOS/Linux.
    db.execute("PRAGMA mmap_size = 268435456"); // 256MB
    if (config_.readOnly) {
        // read_uncommitted: reduces WAL index contention between concurrent readers.
        // Safe for search/list/get since they tolerate seeing latest committed data.
        db.execute("PRAGMA read_uncommitted = ON");
        // Read-only connections use a much shorter busy_timeout because readers in WAL
        // mode with read_uncommitted=ON should almost never encounter SQLITE_BUSY.
        // The default 15s busy_timeout causes catastrophic thread starvation when
        // worker threads block in sqlite3_step() waiting for the write lock.
        db.execute("PRAGMA busy_timeout = 100");
    }

    // Page cache size: default SQLite is -2000 (~2MB), which causes severe thrashing on
    // large databases (23GB+).
    //
    // Read pool: 32MB per connection. Read connections serve short queries (search, list,
    // get) whose hot-set fits easily in 32MB. Keeping this small avoids catastrophic I/O
    // stalls during cache warmup when many connections fill simultaneously from slow media
    // (e.g. 8 conns × 256MB = 2GB from USB → 90+ second stall vs 8 × 32MB = 256MB → <10s).
    //
    // Write pool: 256MB per connection. Ingestion and bulk operations benefit from keeping
    // FTS5 inverted-index nodes and hot B-tree pages resident across long-running transactions.
    //
    // Both are overridable: YAMS_DB_CACHE_SIZE_MB (write pool), YAMS_DB_READ_CACHE_SIZE_MB.
    if (config_.cacheSizeKb.has_value() && *config_.cacheSizeKb > 0) {
        const long long cacheSizeKB = -static_cast<long long>(*config_.cacheSizeKb);
        db.execute("PRAGMA cache_size = " +
                   std::to_string(cacheSizeKB)); // nosemgrep: yams.cpp.dynamic-sql-execute
    } else {
        int defaultCacheMB = config_.readOnly ? 32 : 256;
        const char* envName =
            config_.readOnly ? "YAMS_DB_READ_CACHE_SIZE_MB" : "YAMS_DB_CACHE_SIZE_MB";
        if (auto value = yams::config::read_env_int(envName).value; value && *value > 0) {
            defaultCacheMB = *value;
        }
        // Also check the generic env var as fallback for read pool
        if (config_.readOnly) {
            const auto generic = yams::config::read_env_int("YAMS_DB_CACHE_SIZE_MB");
            if (generic.value && *generic.value > 0 &&
                !yams::config::getenv_optional("YAMS_DB_READ_CACHE_SIZE_MB").has_value()) {
                defaultCacheMB = *generic.value;
            }
        }
        constexpr int kMaxCacheSizeMB = std::numeric_limits<int>::max() / 1024;
        defaultCacheMB = std::clamp(defaultCacheMB, 1, kMaxCacheSizeMB);
        const long long cacheSizeKB =
            -static_cast<long long>(defaultCacheMB) * 1024LL; // negative = KiB for SQLite
        db.execute("PRAGMA cache_size = " +
                   std::to_string(cacheSizeKB)); // nosemgrep: yams.cpp.dynamic-sql-execute
    }
    // Auto-checkpoint WAL after 10000 pages (≈40 MB) by default to prevent unbounded
    // WAL growth during normal operation. Callers (e.g., mobile) can override via config.
    const int walAutocheckpoint =
        (config_.walAutocheckpointPages.has_value() && *config_.walAutocheckpointPages >= 0)
            ? *config_.walAutocheckpointPages
            : 10000;
    db.execute("PRAGMA wal_autocheckpoint = " +
               std::to_string(walAutocheckpoint)); // nosemgrep: yams.cpp.dynamic-sql-execute
    if (config_.journalSizeLimitBytes.has_value() && *config_.journalSizeLimitBytes >= 0) {
        db.execute("PRAGMA journal_size_limit = " +
                   std::to_string(
                       *config_.journalSizeLimitBytes)); // nosemgrep: yams.cpp.dynamic-sql-execute
    }

    if (sqlite_profile_trace_enabled()) {
        sqlite3_trace_v2(db.rawHandle(), SQLITE_TRACE_PROFILE, sqlite_profile_trace_callback,
                         nullptr);
    }

    return {};
}

void ConnectionPool::returnConnection(PooledConnection* conn) {
    YAMS_ZONE_SCOPED_N("MetadataPool::returnConnection");
    if (!conn || !conn->db_)
        return;

    const auto holdMicros =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - conn->acquiredAt())
                                       .count());
    {
        std::size_t bucket = kHolderHistogramBucketCount - 1;
        for (std::size_t i = 0; i < kHolderHistogramBucketCount; ++i) {
            if (holdMicros <= kHolderBucketUpperMicros[i]) {
                bucket = i;
                break;
            }
        }
        holderDurationBuckets_[bucket].fetch_add(1, std::memory_order_relaxed);
        std::uint64_t prevMax = maxHolderMicros_.load(std::memory_order_relaxed);
        while (holdMicros > prevMax && !maxHolderMicros_.compare_exchange_weak(
                                           prevMax, holdMicros, std::memory_order_relaxed)) {
        }
        const auto threshold = slowHolderThresholdMicros_.load(std::memory_order_relaxed);
        if (threshold > 0 && holdMicros > threshold) {
            slowHolderCount_.fetch_add(1, std::memory_order_relaxed);
            const auto& tag = conn->holderTag();
            spdlog::warn("[ConnectionPool] slow {}-connection hold: tag='{}' duration_ms={}",
                         config_.readOnly ? "read" : "write",
                         tag.empty() ? "<untagged>" : tag.c_str(), holdMicros / 1000ULL);
        }
    }

    // Roll back only if an uncommitted transaction is still active on this handle.
    bool valid = (conn->db_ && conn->db_->isOpen());
    if (valid && conn->db_->rawHandle() != nullptr &&
        sqlite3_get_autocommit(conn->db_->rawHandle()) == 0) {
        try {
            conn->operator*().rollback();
            valid = (sqlite3_get_autocommit(conn->db_->rawHandle()) != 0);
        } catch (...) {
            valid = false;
            spdlog::warn("Failed to rollback transaction, discarding connection");
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    leased_.erase(conn);

    // If we're shut down, just discard the connection
    if (shutdown_) {
        // Don't modify counters during shutdown
        spdlog::debug("Discarding connection during shutdown");
        return;
    }

    // Check if connection is still valid
    if (!valid) {
        activeConnections_--;
        totalConnections_--;
        spdlog::warn("Returned connection is invalid, discarding");
        return;
    }

    // Move the database out of the PooledConnection
    auto db = std::move(conn->db_);

    // Create new PooledConnection with the database (preserve generation)
    auto newConn = std::make_unique<PooledConnection>(std::move(db), this, conn->generation_);

    newConn->touch();
    newConn->returned_ = true;
    available_.push(std::move(newConn));
    activeConnections_--;
    totalReleased_++;

    if (metadata_pool_trace_enabled()) {
        const auto& tag = conn->holderTag();
        spdlog::info("ConnectionPool::timeline event='release' pool='{}' tag='{}' hold_us={} "
                     "active={} available={} total={} waiting={} valid=true",
                     pool_role(config_), tag.empty() ? "<untagged>" : tag,
                     static_cast<unsigned long long>(holdMicros),
                     activeConnections_.load(std::memory_order_relaxed), available_.size(),
                     totalConnections_.load(std::memory_order_relaxed),
                     waitingRequests_.load(std::memory_order_relaxed));
    }

    cv_.notify_one();
}

void ConnectionPool::refreshAll() {
    std::lock_guard<std::mutex> lock(mutex_);

    // PBI-079: Increment generation to mark all existing connections as stale
    uint64_t oldGen = currentGeneration_.load();
    currentGeneration_.fetch_add(1);
    uint64_t newGen = currentGeneration_.load();

    spdlog::debug("[PBI-079] refreshAll: generation {} -> {}, discarding {} idle connections",
                  oldGen, newGen, available_.size());

    while (!available_.empty()) {
        auto conn = std::move(available_.front());
        available_.pop();

        // Mark as returned to prevent destructor from calling returnConnection()
        // which would deadlock (we already hold the mutex)
        conn->returned_ = true;

        totalConnections_--;
    }
}

bool ConnectionPool::isConnectionValid(const Database& db) const {
    YAMS_ZONE_SCOPED_N("MetadataPool::validate");
    if (!db.isOpen()) {
        return false;
    }

    try {
        // Runs on every acquire and release: keep the probe in the connection's statement
        // cache instead of compiling it twice per pooled call.
        auto stmtResult = const_cast<Database&>(db).prepareCached("SELECT 1");
        if (!stmtResult)
            return false;

        auto stmt = std::move(stmtResult).value();
        auto result = stmt->step();
        if (!result.has_value())
            return false;

        return true;
    } catch (...) {
        return false;
    }
}

#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
void ConnectionPool::startMaintenanceThread() {
    using namespace std::chrono_literals;
    maintenanceThread_ = std::jthread([this](std::stop_token st) {
        yams::setCurrentThreadName("yams-db-maint");
        // An interruptible wait returns as soon as stop is requested, so destroying the pool
        // (and exiting a CLI command) does not wait out a sleep step.
        std::mutex waitMutex;
        std::condition_variable_any waitCv;
        while (!st.stop_requested()) {
            (void)this->healthCheck();
            this->pruneIdleConnections();
            maintenancePasses_.fetch_add(1, std::memory_order_acq_rel);
            std::unique_lock lock(waitMutex);
            (void)waitCv.wait_for(lock, st, 60s, [] { return false; });
        }
    });
}
#endif

} // namespace yams::metadata
