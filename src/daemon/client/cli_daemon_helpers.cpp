// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/cli/daemon_helpers.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <condition_variable>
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

struct DaemonClientPool::State {
    explicit State(Config config) : cfg(std::move(config)) {}

    Config cfg;
    mutable std::mutex mtx;
    std::condition_variable cv;
    std::condition_variable prune_cv;
    std::vector<std::shared_ptr<Entry>> entries;
    std::atomic<size_t> next_id{1};
    bool stop{false};
    size_t waiters{0};

    size_t total_acquires{0};
    size_t total_releases{0};
    size_t acquire_timeouts{0};
    size_t connect_failures{0};
};

void DaemonClientPool::Lease::release() {
    if (!state_ || client_ == nullptr) {
        return;
    }
    bool shouldNotify = false;
    {
        std::lock_guard<std::mutex> lk(state_->mtx);
        if (entry_) {
            entry_->in_use = false;
            entry_->last_used = std::chrono::steady_clock::now();
        }
        state_->total_releases++;
        shouldNotify = state_->waiters > 0;
    }
    if (shouldNotify) {
        state_->cv.notify_one();
    }

    state_.reset();
    client_ = nullptr;
    entry_.reset();
}

DaemonClientPool::DaemonClientPool(Config cfg) : state_(std::make_shared<State>(std::move(cfg))) {
    // Pre-create min_clients unless the pool is configured for in-process transport.
    // Embedded clients can be expensive to tear down, and in-process mode does not benefit
    // much from eager warmup because the first request can create the client on demand.
    const bool eagerWarmup =
        state_->cfg.client_config.transportMode != yams::daemon::ClientTransportMode::InProcess;
    for (size_t i = 0; eagerWarmup && i < state_->cfg.min_clients && i < state_->cfg.max_clients;
         ++i) {
        (void)create_entry_unlocked(); // best effort
    }

    // Start event-driven pruning thread (blocks with zero wakeups while entries <= min_clients).
    pruning_thread_ = std::thread([st = state_] { pruning_loop(std::move(st)); });
}

DaemonClientPool::~DaemonClientPool() {
    if (state_) {
        {
            std::lock_guard<std::mutex> lk(state_->mtx);
            state_->stop = true;
        }
        state_->cv.notify_all();
        state_->prune_cv.notify_all();
    }
    if (pruning_thread_.joinable()) {
        pruning_thread_.join();
    }
    if (state_) {
        std::lock_guard<std::mutex> lk(state_->mtx);
        state_->entries.clear();
    }
}

const DaemonClientPool::Config& DaemonClientPool::config() const {
    return state_->cfg;
}

Result<DaemonClientPool::Lease> DaemonClientPool::acquire() {
    return try_acquire_for(state_->cfg.acquire_timeout);
}

Result<DaemonClientPool::Lease>
DaemonClientPool::try_acquire_for(std::chrono::milliseconds timeout) {
    auto start_wait = std::chrono::steady_clock::now();

    std::unique_lock<std::mutex> lk(state_->mtx);

    // Fast path: find a free entry
    size_t idx = find_free_unlocked_index_unlocked();
    if (idx != npos) {
        auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start_wait);
        return make_lease_unlocked(lk, idx, waited);
    }

    // Create a new one if we have capacity
    if (state_->entries.size() < state_->cfg.max_clients) {
        size_t idx_new = create_entry_unlocked();
        if (idx_new != npos) {
            if (state_->entries.size() == state_->cfg.min_clients + 1) {
                state_->prune_cv.notify_one();
            }
            auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start_wait);
            return make_lease_unlocked(lk, idx_new, waited);
        }
    }

    // Wait for an entry to become free
    ++state_->waiters;
    const bool woke = state_->cv.wait_for(lk, timeout, [this] {
        return state_->stop || find_free_unlocked_index_unlocked() != npos;
    });
    --state_->waiters;

    if (!woke || state_->stop) {
        state_->acquire_timeouts++;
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
    std::lock_guard<std::mutex> lk(state_->mtx);
    Stats s;
    s.total_clients = state_->entries.size();
    for (auto const& e : state_->entries) {
        if (e->in_use) {
            s.busy_clients++;
        } else {
            s.idle_clients++;
        }
    }
    s.total_acquires = state_->total_acquires;
    s.total_releases = state_->total_releases;
    s.acquire_timeouts = state_->acquire_timeouts;
    s.connect_failures = state_->connect_failures;
    return s;
}

size_t DaemonClientPool::find_free_unlocked_index_unlocked() const {
    for (size_t i = 0; i < state_->entries.size(); ++i) {
        if (!state_->entries[i]->in_use) {
            return i;
        }
    }
    return npos;
}

size_t DaemonClientPool::create_entry_unlocked() {
    if (state_->entries.size() >= state_->cfg.max_clients) {
        return npos;
    }

    auto client_cfg = state_->cfg.client_config;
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
    e->id = state_->next_id++;

    state_->entries.emplace_back(e);
    if (state_->cfg.verbose) {
        spdlog::debug("[DaemonClientPool] Created and connected client {}",
                      state_->entries.back()->id);
    }
    return state_->entries.size() - 1;
}

Result<DaemonClientPool::Lease>
DaemonClientPool::make_lease_unlocked(std::unique_lock<std::mutex>& lk, size_t idx,
                                      std::chrono::milliseconds waited) {
    // Mark the entry as in use and capture required state while locked.
    auto entry = state_->entries[idx];
    entry->in_use = true;
    entry->last_used = std::chrono::steady_clock::now();
    state_->total_acquires++;
    const auto captured_id = entry->id;
    yams::daemon::DaemonClient* client_ptr = entry->client.get();
    const bool verbose = state_->cfg.verbose;
    const auto acqTimeoutMs = state_->cfg.acquire_timeout.count();
    const auto reqTimeoutMs = state_->cfg.client_config.requestTimeout.count();

    lk.unlock();

    if (verbose) {
        spdlog::debug("[DaemonClientPool] Acquire client {} (waited {} ms, timeout={} ms, "
                      "request_timeout={} ms)",
                      captured_id, waited.count(), acqTimeoutMs, reqTimeoutMs);
    }

    return Lease(state_, std::move(entry), client_ptr, waited, captured_id);
}

void DaemonClientPool::pruning_loop(std::shared_ptr<State> state) {
    using namespace std::chrono_literals;
    std::unique_lock<std::mutex> lk(state->mtx);
    while (!state->stop) {
        // Sleep indefinitely with zero wakeups while pool size is at or below min_clients.
        if (state->entries.size() <= state->cfg.min_clients) {
            state->prune_cv.wait(
                lk, [&] { return state->stop || state->entries.size() > state->cfg.min_clients; });
            if (state->stop) {
                break;
            }
        }

        const auto wakeInterval = std::max<std::chrono::milliseconds>(
            100ms,
            std::min<std::chrono::milliseconds>(
                std::chrono::duration_cast<std::chrono::milliseconds>(state->cfg.idle_timeout),
                1000ms));
        if (state->prune_cv.wait_for(lk, wakeInterval, [&] { return state->stop; })) {
            break;
        }

        const auto now = std::chrono::steady_clock::now();
        for (size_t i = 0;
             i < state->entries.size() && state->entries.size() > state->cfg.min_clients;) {
            auto& e = state->entries[i];
            if (!e->in_use && (now - e->last_used) > state->cfg.idle_timeout) {
                if (state->cfg.verbose) {
                    spdlog::debug("[DaemonClientPool] Pruning idle client {}", e->id);
                }
                using std::swap;
                swap(state->entries[i], state->entries.back());
                state->entries.pop_back();
                continue;
            }
            ++i;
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

    // Lease owns shared_ptr<DaemonClientPool::State>, so it remains safe even if the global pool
    // is later replaced or shut down.
    return std::make_shared<DaemonClientPool::Lease>(std::move(lease.value()));
}

} // namespace yams::cli
