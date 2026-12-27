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
#include <vector>
#include <yams/config/config_helpers.h>
#include <yams/core/thread_name.h>
#include <yams/metadata/connection_pool.h>
#include <yams/profiling.h>

namespace yams::metadata {

namespace {

bool cachedEnvBool(std::atomic<int>& cache, const char* name) {
    int v = cache.load(std::memory_order_relaxed);
    if (v >= 0) {
        return v == 1;
    }
    const bool enabled = yams::config::read_env_bool(name).valueOr(false);
    cache.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

bool metadata_pool_trace_enabled() {
    static std::atomic<int> cached{-1};
    return cachedEnvBool(cached, "YAMS_METADATA_TRACE");
}

bool sqlite_profile_trace_enabled() {
    static std::atomic<int> cached{-1};
    return cachedEnvBool(cached, "YAMS_SQL_TRACE");
}

int sqlite_profile_min_ms() {
    static std::atomic<int> cached{-1};
    int v = cached.load(std::memory_order_relaxed);
    if (v >= 0) {
        return v;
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

std::string_view pool_role(const ConnectionPoolConfig& config) noexcept {
    if (config.readOnly) {
        return "read";
    }
    return config.maxConnections == 1 ? "write" : "mixed";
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

int sqlite_profile_trace_callback(unsigned traceCode, void*, void* ptr, void* data) {
    if (traceCode != SQLITE_TRACE_PROFILE || ptr == nullptr || data == nullptr) {
        return 0;
    }
    auto* statement = static_cast<sqlite3_stmt*>(ptr);
    const auto elapsedMs = (*static_cast<sqlite3_int64*>(data)) / 1000000;
    if (elapsedMs < sqlite_profile_min_ms()) {
        return 0;
    }
    const char* sql = sqlite3_sql(statement);
    spdlog::warn("[sql-trace] elapsed_ms={} sql='{}'", elapsedMs, sql ? sql : "(null)");
    return 0;
}

std::string_view basenameView(std::string_view path) noexcept {
    const auto pos = path.find_last_of("/\\");
    return pos == std::string_view::npos ? path : path.substr(pos + 1);
}

std::string formatSourceLocationTag(const std::source_location& loc) {
    const std::string_view file = basenameView(loc.file_name());
    const std::string_view fn = loc.function_name();
    std::string out;
    out.reserve(file.size() + fn.size() + 16);
    out.append(file);
    out.push_back(':');
    out.append(std::to_string(loc.line()));
    if (!fn.empty()) {
        out.push_back(' ');
        out.append(fn);
    }
    return out;
}

std::string effectiveCallerTag(std::string_view explicitTag, const std::source_location& loc) {
    return !explicitTag.empty() ? std::string(explicitTag) : formatSourceLocationTag(loc);
}

int resolveCacheSizeKiB(const ConnectionPoolConfig& config) {
    if (config.cacheSizeKb.has_value() && *config.cacheSizeKb > 0) {
        return *config.cacheSizeKb;
    }
    int defaultCacheMB = config.readOnly ? 32 : 256;
    const char* envName = config.readOnly ? "YAMS_DB_READ_CACHE_SIZE_MB" : "YAMS_DB_CACHE_SIZE_MB";
    if (auto value = yams::config::read_env_int(envName).value; value && *value > 0) {
        defaultCacheMB = *value;
    } else if (config.readOnly &&
               !yams::config::getenv_optional("YAMS_DB_READ_CACHE_SIZE_MB").has_value()) {
        if (auto generic = yams::config::read_env_int("YAMS_DB_CACHE_SIZE_MB").value;
            generic && *generic > 0) {
            defaultCacheMB = *generic;
        }
    }
    constexpr int kMaxCacheSizeMB = std::numeric_limits<int>::max() / 1024;
    return std::clamp(defaultCacheMB, 1, kMaxCacheSizeMB) * 1024;
}

} // namespace

// -------------------- PooledConnection --------------------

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
      holderLocation_(other.holderLocation_),
      hasCallerLocation_(std::exchange(other.hasCallerLocation_, false)),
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
        holderLocation_ = other.holderLocation_;
        hasCallerLocation_ = std::exchange(other.hasCallerLocation_, false);
        generation_ = other.generation_;
        returned_.store(other.returned_.exchange(true, std::memory_order_acq_rel),
                        std::memory_order_release);
    }
    return *this;
}

const std::string& PooledConnection::holderTag() const {
    if (holderTag_.empty() && hasCallerLocation_) {
        holderTag_ = formatSourceLocationTag(holderLocation_);
    }
    return holderTag_;
}

std::string PooledConnection::formatHolderTag() const {
    if (!holderTag_.empty()) {
        return holderTag_;
    }
    return hasCallerLocation_ ? formatSourceLocationTag(holderLocation_) : std::string{};
}

// -------------------- ConnectionPool --------------------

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
    if (initialized_) {
        return {};
    }
    for (size_t i = 0; i < config_.minConnections; ++i) {
        auto connResult = createConnection();
        if (!connResult) {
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
    initialized_ = true;
    spdlog::debug("Connection pool initialized with {} connections", config_.minConnections);
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    startMaintenanceThread();
#endif
    return {};
}

void ConnectionPool::shutdown() {
    std::vector<std::unique_ptr<PooledConnection>> toClose;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        if (shutdown_) {
            return;
        }
        trace_pool_lifetime("shutdown.begin", this, dbPath_, available_.size(), leased_.size(),
                            totalConnections_.load(), activeConnections_.load());
        shutdown_ = true;
        cv_.notify_all();

        toClose.reserve(available_.size());
        while (!available_.empty()) {
            auto conn = std::move(available_.front());
            available_.pop();
            conn->returned_ = true;
            toClose.push_back(std::move(conn));
        }

        for (auto* conn : leased_) {
            if (conn == nullptr) {
                continue;
            }
            // Interrupt active SQLite statements while mutex_ still prevents ~PooledConnection()
            // from tearing down conn->db_ concurrently.
            if (conn->db_) {
                conn->db_->interrupt();
            }
            conn->returned_.store(true, std::memory_order_release);
        }
        leased_.clear();
        totalConnections_ = 0;
        activeConnections_ = 0;
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
        if (maintenanceThread_.joinable()) {
            maintenanceThread_.request_stop();
        }
#endif
    }

    // Join maintenance thread and close idle connections outside mutex_.
#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
    if (maintenanceThread_.joinable() &&
        maintenanceThread_.get_id() != std::this_thread::get_id()) {
        maintenanceThread_.join();
    }
#endif
    for (auto& conn : toClose) {
        if (conn && conn->db_) {
            conn->db_->close();
            conn->db_.reset();
        }
    }
    trace_pool_lifetime("shutdown.end", this, dbPath_, 0, 0, 0, 0);
}

Result<ConnectionPool::FreshConnectionResult>
ConnectionPool::tryCreateFreshConnectionLocked(std::unique_lock<std::mutex>& lock) {
    const uint64_t creationGeneration = currentGeneration_.load();
    auto connResult = createConnectionOutsideLock(lock);

    if (shutdown_) {
        lock.unlock();
        connResult = Error{ErrorCode::InvalidState, "Pool is shut down"};
        lock.lock();
        return connResult.error();
    }
    if (acquireInterrupted_.load(std::memory_order_acquire)) {
        lock.unlock();
        connResult =
            Error{ErrorCode::OperationCancelled, "Connection acquire interrupted for shutdown"};
        lock.lock();
        return connResult.error();
    }
    if (!connResult) {
        return connResult.error();
    }
    if (creationGeneration != currentGeneration_.load()) {
        auto staleDb = std::move(connResult).value();
        lock.unlock();
        staleDb.reset();
        lock.lock();
        return FreshConnectionResult{nullptr, creationGeneration};
    }
    return FreshConnectionResult{std::move(connResult).value(), creationGeneration};
}

Result<std::unique_ptr<PooledConnection>>
ConnectionPool::acquire(std::chrono::milliseconds timeout, ConnectionPriority priority,
                        std::string_view callerTag, std::source_location callerLocation) {
    YAMS_ZONE_SCOPED_N("MetadataPool::acquire");
    const bool traceEnabled = metadata_pool_trace_enabled();
    const auto acquireRequestStart =
        traceEnabled ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};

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
            }
        }
        void markTimeout() { timeout_ = true; }
        void finish() {
            if (!active_)
                return;
            const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - startedAt_)
                                    .count();
            pool_.waitingRequests_.fetch_sub(1, std::memory_order_relaxed);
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

    const auto deadline = std::chrono::steady_clock::now() + timeout;

    auto logAcquireTrace = [&](bool created) {
        if (!traceEnabled) {
            return;
        }
        const auto waitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - acquireRequestStart)
                                .count();
        spdlog::info("ConnectionPool::timeline event='acquire' pool='{}' tag='{}' "
                     "priority='{}' wait_us={} active={} available={} total={} waiting={} "
                     "created={}",
                     pool_role(config_), effectiveCallerTag(callerTag, callerLocation),
                     priority == ConnectionPriority::High ? "high" : "normal", waitUs,
                     activeConnections_.load(std::memory_order_relaxed), available_.size(),
                     totalConnections_.load(std::memory_order_relaxed),
                     waitingRequests_.load(std::memory_order_relaxed), created ? "true" : "false");
    };

    for (;;) {
        while (available_.empty()) {
            if (shutdown_) {
                failedAcquisitions_++;
                return Error{ErrorCode::InvalidState, "Pool is shut down"};
            }
            if (acquireInterrupted_.load(std::memory_order_acquire)) {
                failedAcquisitions_++;
                return Error{ErrorCode::OperationCancelled,
                             "Connection acquire interrupted for shutdown"};
            }

            if (totalConnections_ + pendingCreations_ < effectiveMaxConnections) {
                auto fresh = tryCreateFreshConnectionLocked(lock);
                if (!fresh) {
                    failedAcquisitions_++;
                    return fresh.error();
                }
                if (!fresh.value().db) {
                    continue; // Stale generation discarded outside mutex_; retry.
                }
                auto pooledConn = std::make_unique<PooledConnection>(
                    std::move(fresh.value().db), this, fresh.value().generation);
                pooledConn->markAcquired(callerTag, callerLocation);
                totalConnections_++;
                activeConnections_++;
                totalAcquired_++;
                leased_.insert(pooledConn.get());
                logAcquireTrace(/*created=*/true);
                return pooledConn;
            }

            waitingGuard.activate();
            bool woke = false;
            {
                YAMS_ZONE_SCOPED_N("MetadataPool::wait");
#if defined(TRACY_ENABLE)
                const std::string waitZoneName = "MetadataPool::wait[" +
                                                 std::string(pool_role(config_)) + "] " +
                                                 effectiveCallerTag(callerTag, callerLocation);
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
                    if (!leased)
                        continue;
                    if (shown++ > 0)
                        holders << "; ";
                    const auto heldMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                            now - leased->acquiredAt())
                                            .count();
                    const std::string tag = leased->formatHolderTag();
                    holders << (tag.empty() ? "<untagged>" : tag) << " held_ms=" << heldMs;
                    if (shown >= 8 && leased_.size() > shown) {
                        holders << "; +" << (leased_.size() - shown) << " more";
                        break;
                    }
                }
                const std::string holderSummary = holders.str();
                const std::string reqTag = effectiveCallerTag(callerTag, callerLocation);
                spdlog::error(
                    "[ConnectionPool] timeout acquiring connection tag='{}' priority={} active={} "
                    "available={} total={} waiting={} holders=[{}]",
                    reqTag.empty() ? "<untagged>" : reqTag,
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
        for (int attempt = 0; attempt < 3; ++attempt) {
            if (available_.empty()) {
                break;
            }
            conn = std::move(available_.front());
            available_.pop();
            conn->returned_ = false;

            if (conn->generation_ < currentGen) {
                conn->returned_ = true;
                totalConnections_--;
                spdlog::debug("[PBI-079] Discarded stale connection (gen {}, current {})",
                              conn->generation_, currentGen);
                lock.unlock();
                conn.reset();
                lock.lock();
                continue;
            }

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
            }
            conn->returned_ = true;
            totalConnections_--;
            spdlog::warn("Discarded stale connection on acquire (attempt {})", attempt + 1);
            lock.unlock();
            conn.reset();
            lock.lock();
        }

        if (!conn) {
            continue;
        }

        conn->touch();
        conn->markAcquired(callerTag, callerLocation);
        activeConnections_++;
        totalAcquired_++;
        leased_.insert(conn.get());
        waitingGuard.finish();
        logAcquireTrace(/*created=*/false);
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
    {
        std::lock_guard<std::mutex> lock(mutex_);
        acquireInterrupted_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
}

std::size_t ConnectionPool::interruptActiveConnections() {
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

        auto fresh = tryCreateFreshConnectionLocked(lock);
        if (!fresh) {
            return fresh.error();
        }
        if (!fresh.value().db) {
            continue;
        }
        auto pooledConn = std::make_unique<PooledConnection>(std::move(fresh.value().db), this,
                                                             fresh.value().generation);
        pooledConn->returned_ = true;
        available_.push(std::move(pooledConn));
        totalConnections_++;
        cv_.notify_all();
    }
}

void ConnectionPool::pruneIdleConnections() {
    std::vector<std::unique_ptr<PooledConnection>> discarded;
    size_t prunedIdle = 0;
    size_t prunedAge = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (available_.size() <= config_.minConnections) {
            return;
        }
        std::queue<std::unique_ptr<PooledConnection>> keep;
        const auto now = std::chrono::steady_clock::now();

        while (!available_.empty()) {
            auto conn = std::move(available_.front());
            available_.pop();
            const auto age = now - conn->createdAt();
            const auto idleTime = now - conn->lastAccessed();
            const bool belowMin = (keep.size() + activeConnections_ < config_.minConnections);

            if (age >= config_.maxConnectionAge) {
                conn->returned_ = true;
                totalConnections_--;
                prunedAge++;
                discarded.push_back(std::move(conn));
            } else if (!belowMin && idleTime >= config_.idleTimeout) {
                conn->returned_ = true;
                totalConnections_--;
                prunedIdle++;
                discarded.push_back(std::move(conn));
            } else {
                keep.push(std::move(conn));
            }
        }
        available_ = std::move(keep);
    }
    // Destroy discarded connections outside mutex_ so sqlite3_close_v2 never blocks acquire().
    discarded.clear();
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
            if (sqlite3* raw = (*conn)->rawHandle();
                raw != nullptr && sqlite3_db_release_memory(raw) == SQLITE_OK) {
                ++released;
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
    if (auto openResult = db->open(dbPath_, mode); !openResult) {
        return openResult.error();
    }
    if (auto configResult = configureConnection(*db); !configResult) {
        return configResult.error();
    }
    return db;
}

Result<void> ConnectionPool::configureConnection(Database& db) {
    auto effectiveBusyTimeout =
        config_.readOnly ? std::chrono::milliseconds(100) : config_.busyTimeout;
    if (!config_.readOnly) {
        if (auto configured = yams::config::read_env_milliseconds("YAMS_DB_BUSY_TIMEOUT_MS").value;
            configured && configured->count() > 0) {
            effectiveBusyTimeout = *configured;
        }
    }
    if (auto timeoutResult = db.setBusyTimeout(effectiveBusyTimeout); !timeoutResult) {
        return timeoutResult.error();
    }

    bool walEnabled = false;
    if (config_.enableWAL && !config_.readOnly) {
        if (auto walStmt = db.prepare("PRAGMA journal_mode = WAL"); !walStmt) {
            spdlog::warn("WAL enable failed: {}", walStmt.error().message);
        } else if (auto step = walStmt.value().step(); !step || !step.value()) {
            spdlog::warn("WAL enable returned no journal_mode row");
        } else {
            auto mode = walStmt.value().getString(0);
            std::transform(mode.begin(), mode.end(), mode.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            if (mode == "wal") {
                walEnabled = true;
            } else {
                spdlog::warn("SQLite refused WAL mode (active journal_mode='{}'); enforcing "
                             "PRAGMA synchronous = FULL",
                             mode);
            }
        }
    }
    if (config_.enableForeignKeys) {
        if (auto fkResult = db.execute("PRAGMA foreign_keys = ON"); !fkResult) {
            return fkResult.error();
        }
    }

#ifdef YAMS_TESTING
    const bool relaxedSync = !yams::config::getenv_copy("YAMS_TEST_TMPDIR").empty();
    if (!config_.readOnly && !walEnabled) {
        // Non-WAL rollback journal requires FULL to avoid DB corruption on power loss.
        (void)db.execute(relaxedSync ? "PRAGMA synchronous = OFF" : "PRAGMA synchronous = FULL");
    } else {
        (void)db.execute(relaxedSync ? "PRAGMA synchronous = OFF" : "PRAGMA synchronous = NORMAL");
    }
#else
    (void)db.execute((!config_.readOnly && !walEnabled) ? "PRAGMA synchronous = FULL"
                                                        : "PRAGMA synchronous = NORMAL");
#endif
    (void)db.execute("PRAGMA temp_store = MEMORY");
    (void)db.execute("PRAGMA mmap_size = 268435456"); // 256MB
    if (config_.readOnly) {
        (void)db.execute("PRAGMA read_uncommitted = ON");
    }

    const long long cacheSizeKB = -static_cast<long long>(resolveCacheSizeKiB(config_));
    (void)db.execute("PRAGMA cache_size = " +
                     std::to_string(cacheSizeKB)); // nosemgrep: yams.cpp.dynamic-sql-execute

    const int walAutocheckpoint =
        (config_.walAutocheckpointPages.has_value() && *config_.walAutocheckpointPages >= 0)
            ? *config_.walAutocheckpointPages
            : 10000;
    (void)db.execute("PRAGMA wal_autocheckpoint = " +
                     std::to_string(walAutocheckpoint)); // nosemgrep: yams.cpp.dynamic-sql-execute
    if (config_.journalSizeLimitBytes.has_value() && *config_.journalSizeLimitBytes >= 0) {
        (void)db.execute(
            "PRAGMA journal_size_limit = " +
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
    if (!conn || !conn->db_) {
        return;
    }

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
            const std::string tag = conn->formatHolderTag();
            spdlog::warn("[ConnectionPool] slow {}-connection hold: tag='{}' duration_ms={}",
                         config_.readOnly ? "read" : "write",
                         tag.empty() ? "<untagged>" : tag.c_str(), holdMicros / 1000ULL);
        }
    }

    bool valid = (conn->db_ && conn->db_->isOpen());
    if (valid && conn->db_->rawHandle() != nullptr &&
        sqlite3_get_autocommit(conn->db_->rawHandle()) == 0) {
        try {
            (void)conn->db_->rollback();
            valid = (sqlite3_get_autocommit(conn->db_->rawHandle()) != 0);
        } catch (...) {
            valid = false;
            spdlog::warn("Failed to rollback transaction, discarding connection");
        }
    }

    std::lock_guard<std::mutex> lock(mutex_);
    leased_.erase(conn);

    if (shutdown_) {
        spdlog::debug("Discarding connection during shutdown");
        return;
    }
    if (!valid) {
        activeConnections_--;
        totalConnections_--;
        spdlog::warn("Returned connection is invalid, discarding");
        return;
    }

    auto newConn =
        std::make_unique<PooledConnection>(std::move(conn->db_), this, conn->generation_);
    newConn->touch();
    newConn->returned_ = true;
    available_.push(std::move(newConn));
    activeConnections_--;
    totalReleased_++;

    if (metadata_pool_trace_enabled()) {
        const std::string tag = conn->formatHolderTag();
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
    std::vector<std::unique_ptr<PooledConnection>> discarded;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const uint64_t oldGen = currentGeneration_.load();
        const uint64_t newGen = currentGeneration_.fetch_add(1) + 1;
        spdlog::debug("[PBI-079] refreshAll: generation {} -> {}, discarding {} idle connections",
                      oldGen, newGen, available_.size());

        discarded.reserve(available_.size());
        while (!available_.empty()) {
            auto conn = std::move(available_.front());
            available_.pop();
            conn->returned_ = true;
            totalConnections_--;
            discarded.push_back(std::move(conn));
        }
    }
    discarded.clear();
}

bool ConnectionPool::isConnectionValid(const Database& db) const {
    YAMS_ZONE_SCOPED_N("MetadataPool::validate");
    if (!db.isOpen()) {
        return false;
    }
    try {
        auto stmtResult = const_cast<Database&>(db).prepareCached("SELECT 1");
        if (!stmtResult)
            return false;
        auto stmt = std::move(stmtResult).value();
        return stmt->step().has_value();
    } catch (...) {
        return false;
    }
}

#if defined(__cpp_lib_jthread) && __cpp_lib_jthread >= 201911L
void ConnectionPool::startMaintenanceThread() {
    using namespace std::chrono_literals;
    maintenanceThread_ = std::jthread([this](std::stop_token st) {
        yams::setCurrentThreadName("yams-db-maint");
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
