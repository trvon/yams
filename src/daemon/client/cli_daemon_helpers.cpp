// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/cli/daemon_helpers.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <cstdlib>
#include <optional>
#include <utility>
#include <yams/common/string_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/ipc_failure.h>

namespace yams::cli {

// ============================================================================
// DaemonClientPool
// ============================================================================

void DaemonClientPool::Lease::release() {
    if (!pool_ || client_ == nullptr) {
        return;
    }
    // Mark entry free under lock
    {
        std::lock_guard<std::mutex> lk(pool_->mtx_);
        if (entry_) {
            entry_->in_use = false;
            entry_->last_used = std::chrono::steady_clock::now();
        }
        pool_->total_releases_++;
    }
    pool_->cv_.notify_one();

    pool_ = nullptr;
    client_ = nullptr;
    entry_.reset();
}

DaemonClientPool::DaemonClientPool(Config cfg) : cfg_(std::move(cfg)), next_id_(1), stop_(false) {
    // Pre-create min_clients unless the pool is configured for in-process transport.
    // Embedded clients can be expensive to tear down, and in-process mode does not benefit
    // much from eager warmup because the first request can create the client on demand.
    const bool eagerWarmup =
        cfg_.client_config.transportMode != yams::daemon::ClientTransportMode::InProcess;
    for (size_t i = 0; eagerWarmup && i < cfg_.min_clients && i < cfg_.max_clients; ++i) {
        (void)create_entry_unlocked(); // best effort
    }

    // Start pruning thread
    pruning_thread_ = std::thread([this] { pruning_loop(); });
}

DaemonClientPool::~DaemonClientPool() {
    {
        std::lock_guard<std::mutex> lk(mtx_);
        stop_ = true;
    }
    cv_.notify_all();
    if (pruning_thread_.joinable()) {
        pruning_thread_.join();
    }
    // Explicitly cleanup
    std::lock_guard<std::mutex> lk(mtx_);
    entries_.clear();
}

Result<DaemonClientPool::Lease> DaemonClientPool::acquire() {
    return try_acquire_for(cfg_.acquire_timeout);
}

Result<DaemonClientPool::Lease>
DaemonClientPool::try_acquire_for(std::chrono::milliseconds timeout) {
    auto start_wait = std::chrono::steady_clock::now();

    std::unique_lock<std::mutex> lk(mtx_);

    // Fast path: find a free entry
    size_t idx = find_free_unlocked_index_unlocked();
    if (idx != npos) {
        auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start_wait);
        return make_lease_unlocked(lk, idx, waited);
    }

    // Create a new one if we have capacity
    if (entries_.size() < cfg_.max_clients) {
        size_t idx_new = create_entry_unlocked();
        if (idx_new != npos) {
            auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start_wait);
            return make_lease_unlocked(lk, idx_new, waited);
        }
    }

    // Wait for an entry to become free
    bool woke = cv_.wait_for(
        lk, timeout, [this] { return stop_ || find_free_unlocked_index_unlocked() != npos; });

    if (!woke || stop_) {
        acquire_timeouts_++;
        return Error{ErrorCode::Timeout, "Timed out waiting for daemon client from pool"};
    }

    size_t idx2 = find_free_unlocked_index_unlocked();
    if (idx2 == npos) {
        return Error{ErrorCode::InternalError,
                     "Pool signaled free client but none available (race)"};
    }

    auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_wait);
    return make_lease_unlocked(lk, idx2, waited);
}

DaemonClientPool::Stats DaemonClientPool::stats() const {
    std::lock_guard<std::mutex> lk(mtx_);
    Stats s;
    s.total_clients = entries_.size();
    for (auto const& e : entries_) {
        if (e->in_use) {
            s.busy_clients++;
        } else {
            s.idle_clients++;
        }
    }
    s.total_acquires = total_acquires_;
    s.total_releases = total_releases_;
    s.acquire_timeouts = acquire_timeouts_;
    s.connect_failures = connect_failures_;
    return s;
}

size_t DaemonClientPool::find_free_unlocked_index_unlocked() const {
    for (size_t i = 0; i < entries_.size(); ++i) {
        if (!entries_[i]->in_use) {
            return i;
        }
    }
    return npos;
}

size_t DaemonClientPool::create_entry_unlocked() {
    if (entries_.size() >= cfg_.max_clients) {
        return npos;
    }

    auto client_cfg = cfg_.client_config;
    // Nudge timeouts up slightly to handle bursty conditions
    if (client_cfg.headerTimeout < std::chrono::milliseconds(90000)) {
        client_cfg.headerTimeout = std::chrono::milliseconds(90000);
    }
    if (client_cfg.bodyTimeout < std::chrono::milliseconds(300000)) {
        client_cfg.bodyTimeout = std::chrono::milliseconds(300000);
    }
    auto client = std::make_unique<yams::daemon::DaemonClient>(client_cfg);

    // Do not eagerly connect here; AsioTransportAdapter manages connections per-request.

    auto e = std::make_shared<Entry>();
    e->client = std::move(client);
    e->last_used = std::chrono::steady_clock::now();
    e->in_use = false;
    e->id = next_id_++;

    entries_.emplace_back(e);
    if (cfg_.verbose) {
        spdlog::debug("[DaemonClientPool] Created and connected client {}", entries_.back()->id);
    }
    return entries_.size() - 1;
}

Result<DaemonClientPool::Lease>
DaemonClientPool::make_lease_unlocked(std::unique_lock<std::mutex>& lk, size_t idx,
                                      std::chrono::milliseconds waited) {
    // Mark the entry as in use and capture required state while locked.
    auto entry = entries_[idx];
    entry->in_use = true;
    entry->last_used = std::chrono::steady_clock::now();
    total_acquires_++;
    const auto captured_id = entry->id;
    // Capture client pointer while still holding the lock
    yams::daemon::DaemonClient* client_ptr = entry->client.get();

    // We drop the lock during connect; another thread won't see this entry because in_use=true
    lk.unlock();

    if (cfg_.verbose) {
        spdlog::debug("[DaemonClientPool] Acquire client {} (waited {} ms, timeout={} ms, "
                      "request_timeout={} ms)",
                      captured_id, waited.count(), cfg_.acquire_timeout.count(),
                      cfg_.client_config.requestTimeout.count());
    }

    return Lease(this, std::move(entry), client_ptr, waited, captured_id);
}

void DaemonClientPool::pruning_loop() {
    using namespace std::chrono_literals;
    constexpr auto kWakeInterval = 100ms;
    while (true) {
        std::unique_lock<std::mutex> lk(mtx_);
        if (cv_.wait_for(lk, kWakeInterval, [this] { return stop_; })) {
            break;
        }

        auto now = std::chrono::steady_clock::now();
        // Keep at least min_clients
        if (entries_.size() > cfg_.min_clients) {
            // Remove idle entries older than idle_timeout and not in use
            size_t removed = 0;
            for (size_t i = 0; i < entries_.size();) {
                auto& e = entries_[i];
                if (!e->in_use && (now - e->last_used) > cfg_.idle_timeout &&
                    entries_.size() - removed > cfg_.min_clients) {
                    if (cfg_.verbose) {
                        spdlog::debug("[DaemonClientPool] Pruning idle client {}", e->id);
                    }
                    // erase by swap-pop
                    using std::swap;
                    swap(entries_[i], entries_.back());
                    entries_.pop_back();
                    removed++;
                    continue;
                }
                ++i;
            }
            (void)removed;
        }
    }
}

// ============================================================================
// Streaming heuristics & ClientConfig equality
// ============================================================================

bool should_stream(const yams::daemon::SearchRequest& r) {
    size_t limit_threshold = 50;
    if (const auto s = yams::config::getenv_nonempty("YAMS_STREAM_SEARCH_LIMIT")) {
        long v = std::strtol(s->c_str(), nullptr, 10);
        if (v > 0)
            limit_threshold = static_cast<size_t>(v);
    }
    return (r.limit > limit_threshold) || (!r.pathsOnly && r.limit > limit_threshold / 2) ||
           r.jsonOutput;
}

bool should_stream(const yams::daemon::ListRequest& r) {
    size_t limit_threshold = 100;
    if (const auto s = yams::config::getenv_nonempty("YAMS_STREAM_LIST_LIMIT")) {
        long v = std::strtol(s->c_str(), nullptr, 10);
        if (v > 0)
            limit_threshold = static_cast<size_t>(v);
    }
    return (r.limit > limit_threshold) || r.showSnippets || r.pathsOnly;
}

bool should_stream(const yams::daemon::GrepRequest& r) {
    size_t file_hint_threshold = 10;
    if (const auto s = yams::config::getenv_nonempty("YAMS_STREAM_GREP_FILE_HINT")) {
        long v = std::strtol(s->c_str(), nullptr, 10);
        if (v > 0)
            file_hint_threshold = static_cast<size_t>(v);
    }
    return r.pathsOnly || r.filesOnly || r.countOnly || r.maxMatches > 0 || (!r.path.empty()) ||
           (!r.paths.empty() && r.paths.size() >= file_hint_threshold) || r.recursive;
}

bool operator==(const yams::daemon::ClientConfig& lhs, const yams::daemon::ClientConfig& rhs) {
    const bool executorsEqual = lhs.executor.has_value() == rhs.executor.has_value() &&
                                (!lhs.executor.has_value() || *lhs.executor == *rhs.executor);
    return lhs.socketPath == rhs.socketPath && lhs.dataDir == rhs.dataDir &&
           lhs.connectTimeout == rhs.connectTimeout && lhs.headerTimeout == rhs.headerTimeout &&
           lhs.bodyTimeout == rhs.bodyTimeout && lhs.requestTimeout == rhs.requestTimeout &&
           lhs.maxRetries == rhs.maxRetries && lhs.autoStart == rhs.autoStart &&
           lhs.enableChunkedResponses == rhs.enableChunkedResponses &&
           lhs.maxChunkSize == rhs.maxChunkSize && lhs.maxInflight == rhs.maxInflight &&
           lhs.progressiveOutput == rhs.progressiveOutput &&
           lhs.singleUseConnections == rhs.singleUseConnections &&
           lhs.disableStreamingForLargeQueries == rhs.disableStreamingForLargeQueries &&
           lhs.transportMode == rhs.transportMode && lhs.transport == rhs.transport &&
           executorsEqual;
}

bool operator!=(const yams::daemon::ClientConfig& lhs, const yams::daemon::ClientConfig& rhs) {
    return !(lhs == rhs);
}

// ============================================================================
// Process-wide CLI DaemonClientPool singletons
// ============================================================================

std::mutex& cli_pool_mutex() {
    static std::mutex gMutex;
    return gMutex;
}

std::shared_ptr<DaemonClientPool>& cli_pool_instance() {
    static std::shared_ptr<DaemonClientPool> gPool;
    return gPool;
}

yams::daemon::ClientConfig& cli_pool_config() {
    static yams::daemon::ClientConfig gConfig;
    return gConfig;
}

bool& cli_pool_initialized() {
    static bool initialized = false;
    return initialized;
}

void shutdown_cli_daemon_client_pool() {
    std::shared_ptr<DaemonClientPool> oldPool;
    {
        std::lock_guard<std::mutex> lk(cli_pool_mutex());
        oldPool = std::move(cli_pool_instance());
        cli_pool_initialized() = false;
        cli_pool_config() = yams::daemon::ClientConfig{};
    }
    oldPool.reset();
}

// ============================================================================
// detail helpers
// ============================================================================

namespace detail {

std::string to_lower_copy(std::string value) {
    return yams::common::asciiToLowerCopy(std::move(value));
}

std::string trim_copy(std::string_view sv) {
    return yams::common::trimCopy(sv);
}

void log_daemon_fallback_warn(std::string_view opName, std::string_view message) {
    spdlog::warn("{}: daemon path failed ({}); using local services", opName, message);
}

bool is_socket_mode_forced_by_env() {
    const auto raw = yams::config::getenv_nonempty("YAMS_EMBEDDED");
    if (!raw) {
        return false;
    }
    auto mode = yams::common::asciiToLowerCopy(trim_copy(*raw));
    return mode == "0" || mode == "false" || mode == "off" || mode == "no" || mode == "socket" ||
           mode == "daemon";
}

std::filesystem::path explicit_socket_path() {
    if (const auto socketPath = yams::config::getenv_nonempty("YAMS_DAEMON_SOCKET_PATH")) {
        return *socketPath;
    }
    if (const auto socketPath = yams::config::getenv_nonempty("YAMS_DAEMON_SOCKET")) {
        return *socketPath;
    }
    return {};
}

bool is_socket_file_present(const std::filesystem::path& socketPath) {
    if (socketPath.empty()) {
        return false;
    }
    std::error_code ec;
    return std::filesystem::is_socket(socketPath, ec) && !ec;
}

bool explicit_socket_without_autostart() {
    if (explicit_socket_path().empty()) {
        return false;
    }
    if (const auto disableAutoStart =
            yams::config::getenv_nonempty("YAMS_CLI_DISABLE_DAEMON_AUTOSTART")) {
        const std::string mode = yams::common::asciiToLowerCopy(*disableAutoStart);
        if (mode == "1" || mode == "true" || mode == "on" || mode == "yes") {
            return true;
        }
    }
    if (const auto autoStart = yams::config::getenv_nonempty("YAMS_DAEMON_AUTO_START")) {
        const std::string mode = yams::common::asciiToLowerCopy(*autoStart);
        if (mode == "0" || mode == "false" || mode == "off" || mode == "no") {
            return true;
        }
    }
    return false;
}

Result<void> ensure_socket_daemon_ready(const yams::daemon::ClientConfig& cfg,
                                        std::chrono::milliseconds readyTimeout) {
    const auto start = std::chrono::steady_clock::now();
    std::optional<std::filesystem::path> resolvedSocket;
    const std::filesystem::path* effectiveSocket = &cfg.socketPath;
    if (cfg.socketPath.empty()) {
        resolvedSocket = yams::daemon::DaemonClient::resolveSocketPathConfigFirst();
        effectiveSocket = &*resolvedSocket;
    }

    if (!cfg.autoStart && explicit_socket_without_autostart()) {
        cli_perf_trace("daemon_ready.skip_explicit_socket",
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - start));
        return Result<void>();
    }

    if (!cfg.autoStart) {
        const bool socketPresent = is_socket_file_present(*effectiveSocket);
        if (!socketPresent && !cfg.socketPath.empty()) {
            cli_perf_trace("daemon_ready.not_running_fast",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start));
            return Error{ErrorCode::NotInitialized, "Daemon is not running"};
        }
        if (socketPresent && !explicit_socket_path().empty()) {
            cli_perf_trace("daemon_ready.socket_file_fast",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start));
            return Result<void>();
        }
    }

    const bool wasRunning = yams::daemon::DaemonClient::isDaemonRunning(*effectiveSocket);
    if (!wasRunning) {
        if (!cfg.autoStart) {
            return Error{ErrorCode::NotInitialized, "Daemon is not running"};
        }

        yams::daemon::ClientConfig startCfg;
        startCfg.socketPath = *effectiveSocket;
        startCfg.dataDir = cfg.dataDir;
        if (auto r = yams::daemon::DaemonClient::startDaemon(startCfg); !r) {
            cli_perf_trace("daemon_ready.start_failed",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start),
                           r.error().message);
            return Error{ErrorCode::InternalError,
                         std::string("Failed to start daemon: ") + r.error().message};
        }
    }

    if (readyTimeout.count() <= 0) {
        cli_perf_trace("daemon_ready.no_wait",
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - start));
        return Result<void>();
    }

    const auto deadline = std::chrono::steady_clock::now() + readyTimeout;
    auto sleepFor = std::chrono::milliseconds(50);
    bool socketListening = wasRunning;
    while (std::chrono::steady_clock::now() < deadline) {
        if (!socketListening) {
            socketListening = yams::daemon::DaemonClient::isDaemonRunning(*effectiveSocket);
        }
        if (socketListening) {
            if (wasRunning) {
                cli_perf_trace("daemon_ready.success",
                               std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - start));
                return Result<void>();
            }
            try {
                yams::daemon::ClientConfig pollCfg;
                pollCfg.socketPath = *effectiveSocket;
                pollCfg.autoStart = false;
                pollCfg.requestTimeout = std::chrono::milliseconds(1500);
                pollCfg.headerTimeout = std::chrono::milliseconds(1500);
                pollCfg.bodyTimeout = std::chrono::milliseconds(1500);
                pollCfg.initializingRetryBudgetMs = std::chrono::milliseconds(0);
                auto pollClient = std::make_shared<yams::daemon::DaemonClient>(pollCfg);
                auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - std::chrono::steady_clock::now());
                auto callTimeout = std::min(std::chrono::milliseconds(1500),
                                            std::max(remaining, std::chrono::milliseconds(100)));
                auto statusRes =
                    yams::daemon::detail::awaitResultSync<yams::daemon::StatusResponse>(
                        yams::daemon::GlobalIOContext::global_executor(),
                        [pollClient]() { return pollClient->status(); }, callTimeout,
                        "daemon_ready.status");
                if (statusRes) {
                    const auto& st = statusRes.value();
                    const auto csIt = st.readinessStates.find("content_store");
                    const auto mrIt = st.readinessStates.find("metadata_repo");
                    const bool coreReady = st.ready || st.overallStatus == "ready" ||
                                           st.overallStatus == "degraded" ||
                                           (csIt != st.readinessStates.end() && csIt->second &&
                                            mrIt != st.readinessStates.end() && mrIt->second);
                    if (coreReady) {
                        cli_perf_trace("daemon_ready.success",
                                       std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - start));
                        return Result<void>();
                    }
                }
            } catch (...) {
                // Retry until deadline
            }
        }
        auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            break;
        }
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
        std::this_thread::sleep_for(std::min(sleepFor, remaining));
        sleepFor = std::min(sleepFor * 2, std::chrono::milliseconds(250));
    }

    if (socketListening) {
        cli_perf_trace("daemon_ready.socket_only",
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - start));
        return Result<void>();
    }

    cli_perf_trace("daemon_ready.timeout", std::chrono::duration_cast<std::chrono::microseconds>(
                                               std::chrono::steady_clock::now() - start));
    return Error{ErrorCode::Timeout, "Daemon did not become ready in time"};
}

} // namespace detail

// ============================================================================
// Config builders, error classification, and pool acquisition
// ============================================================================

bool cli_one_shot_enabled() {
    const auto raw = yams::config::getenv_nonempty("YAMS_CLI_ONE_SHOT");
    if (!raw) {
        return false;
    }
    auto mode = yams::common::asciiToLowerCopy(detail::trim_copy(*raw));
    return mode == "1" || mode == "true" || mode == "on" || mode == "yes";
}

yams::daemon::ClientConfig
build_cli_daemon_client_config(const boost::asio::any_io_executor& executor,
                               const std::filesystem::path& explicitDataDir,
                               const CliDaemonRequestOptions& options) {
    yams::daemon::ClientConfig cfg;
    const bool cliOneShot = cli_one_shot_enabled();
    if (cliOneShot && options.routeOneShotToSocket) {
        cfg.socketPath = yams::daemon::DaemonClient::resolveSocketPathConfigFirst();
    } else {
        cfg.executor = executor;
    }

    if (!explicitDataDir.empty()) {
        cfg.dataDir = explicitDataDir;
    }
    if (options.requestTimeout.count() > 0) {
        cfg.requestTimeout = options.requestTimeout;
    }
    if (options.headerTimeout.count() > 0) {
        cfg.headerTimeout = options.headerTimeout;
    }
    if (options.bodyTimeout.count() > 0) {
        cfg.bodyTimeout = options.bodyTimeout;
    }
    cfg.singleUseConnections = options.singleUseConnections || cliOneShot;
    cfg.enableChunkedResponses = options.enableChunkedResponses;
    cfg.progressiveOutput = options.progressiveOutput;
    cfg.maxChunkSize = options.maxChunkSize;
    return cfg;
}

bool is_transport_failure(const yams::Error& err) {
    if (err.code == ErrorCode::Timeout) {
        return true;
    }
    if (err.code == ErrorCode::InvalidState &&
        err.message.find("Daemon not ready yet") != std::string::npos) {
        return true;
    }
    return yams::daemon::parseIpcFailureKind(err.message).has_value();
}

Result<DaemonClientPool::Lease> acquire_cli_daemon_client(const yams::daemon::ClientConfig& cfg,
                                                          size_t min_clients, size_t max_clients) {
    auto& gMutex = cli_pool_mutex();
    auto& gPool = cli_pool_instance();
    auto& gConfig = cli_pool_config();
    auto& initialized = cli_pool_initialized();

    std::shared_ptr<DaemonClientPool> poolStrong;
    {
        std::lock_guard<std::mutex> lk(gMutex);
        if (!initialized || cfg != gConfig || !gPool) {
            DaemonClientPool::Config pcfg;
            size_t env_min = 0, env_max = 0;
            if (const auto s = yams::config::getenv_nonempty("YAMS_DAEMON_POOL_MIN")) {
                long v = std::strtol(s->c_str(), nullptr, 10);
                if (v > 0)
                    env_min = static_cast<size_t>(v);
            }
            if (const auto s = yams::config::getenv_nonempty("YAMS_DAEMON_POOL_MAX")) {
                long v = std::strtol(s->c_str(), nullptr, 10);
                if (v > 0)
                    env_max = static_cast<size_t>(v);
            }
            pcfg.min_clients = std::max<size_t>(1, env_min ? env_min : min_clients);
            pcfg.max_clients = std::max(pcfg.min_clients, env_max ? env_max : max_clients);
            pcfg.client_config = cfg;
            gPool = std::make_shared<DaemonClientPool>(pcfg);
            gConfig = cfg;
            initialized = true;
        }
        poolStrong = gPool;
    }

    if (!poolStrong) {
        return Error{ErrorCode::InternalError, "Daemon client pool unavailable"};
    }

    return poolStrong->acquire();
}

Result<std::shared_ptr<DaemonClientPool::Lease>>
acquire_cli_daemon_client_shared(const yams::daemon::ClientConfig& cfg, size_t min_clients,
                                 size_t max_clients) {
    auto lease = acquire_cli_daemon_client(cfg, min_clients, max_clients);
    if (!lease)
        return lease.error();

    std::shared_ptr<DaemonClientPool> poolStrong;
    {
        std::lock_guard<std::mutex> lk(cli_pool_mutex());
        poolStrong = cli_pool_instance();
    }

    if (!poolStrong) {
        return Error{ErrorCode::InternalError, "Daemon client pool unavailable"};
    }

    auto sharedLease = std::shared_ptr<DaemonClientPool::Lease>(
        new DaemonClientPool::Lease(std::move(lease.value())),
        [poolStrong = std::move(poolStrong)](DaemonClientPool::Lease* leasePtr) {
            delete leasePtr;
            (void)poolStrong;
        });
    return sharedLease;
}

} // namespace yams::cli
