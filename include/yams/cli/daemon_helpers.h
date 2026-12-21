#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <yams/app/services/retrieval_service.h>
#include <yams/cli/cli_perf_trace.h>
#include <yams/core/types.h>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/ipc/response_of.hpp>

namespace yams::cli {

// ============================================================================
// DaemonClientPool: pool of DaemonClient instances with instrumentation
// ============================================================================

class DaemonClientPool {
public:
    struct Config {
        size_t min_clients = 1;
        size_t max_clients = 8;

        std::chrono::milliseconds acquire_timeout{2000};
        std::chrono::seconds idle_timeout{60};

        yams::daemon::ClientConfig client_config{};

        bool verbose = false;
    };

    struct Entry {
        std::unique_ptr<yams::daemon::DaemonClient> client;
        std::chrono::steady_clock::time_point last_used{};
        bool in_use = false;
        size_t id = 0;

        Entry() = default;
        Entry(Entry&& other) noexcept
            : client(std::move(other.client)), last_used(other.last_used), in_use(other.in_use),
              id(other.id) {}

        Entry& operator=(Entry&& other) noexcept {
            if (this != &other) {
                client = std::move(other.client);
                last_used = other.last_used;
                in_use = other.in_use;
                id = other.id;
            }
            return *this;
        }

        Entry(const Entry&) = delete;
        Entry& operator=(const Entry&) = delete;
    };

    struct State;

    class Lease {
    public:
        Lease() = default;
        Lease(std::shared_ptr<State> state, std::shared_ptr<Entry> entry,
              yams::daemon::DaemonClient* client, std::chrono::milliseconds waited,
              size_t client_id)
            : state_(std::move(state)), entry_(std::move(entry)), client_(client), waited_(waited),
              client_id_cached_(client_id) {}

        ~Lease() { release(); }

        Lease(const Lease&) = delete;
        Lease& operator=(const Lease&) = delete;

        Lease(Lease&& other) noexcept : client_(nullptr), waited_(0) {
            move_from(std::move(other));
        }
        Lease& operator=(Lease&& other) noexcept {
            if (this != &other) {
                release();
                move_from(std::move(other));
            }
            return *this;
        }

        bool valid() const { return client_ != nullptr; }
        explicit operator bool() const { return valid(); }

        yams::daemon::DaemonClient* operator->() { return client_; }
        yams::daemon::DaemonClient& operator*() { return *client_; }
        const yams::daemon::DaemonClient* operator->() const { return client_; }
        const yams::daemon::DaemonClient& operator*() const { return *client_; }

        size_t client_id() const { return client_id_cached_; }
        std::chrono::milliseconds waited() const { return waited_; }

    private:
        void release();

        void move_from(Lease&& other) noexcept {
            state_ = std::move(other.state_);
            entry_ = std::move(other.entry_);
            client_ = other.client_;
            waited_ = other.waited_;
            client_id_cached_ = other.client_id_cached_;
            other.client_ = nullptr;
            other.waited_ = std::chrono::milliseconds{0};
            other.client_id_cached_ = static_cast<size_t>(-1);
        }

        std::shared_ptr<State> state_;
        std::shared_ptr<Entry> entry_;
        yams::daemon::DaemonClient* client_ = nullptr;
        std::chrono::milliseconds waited_{0};
        size_t client_id_cached_ = static_cast<size_t>(-1);
    };

    explicit DaemonClientPool(Config cfg);
    ~DaemonClientPool();

    Result<Lease> acquire();
    Result<Lease> try_acquire_for(std::chrono::milliseconds timeout);

    struct Stats {
        size_t total_clients = 0;
        size_t busy_clients = 0;
        size_t idle_clients = 0;
        size_t total_acquires = 0;
        size_t total_releases = 0;
        size_t acquire_timeouts = 0;
        size_t connect_failures = 0;
    };

    Stats stats() const;

    const Config& config() const;

private:
    static constexpr size_t npos = static_cast<size_t>(-1);

    size_t find_free_unlocked_index_unlocked() const;
    size_t create_entry_unlocked();
    Result<Lease> make_lease_unlocked(std::unique_lock<std::mutex>& lk, size_t idx,
                                      std::chrono::milliseconds waited);
    static void pruning_loop(std::shared_ptr<State> state);

    std::shared_ptr<State> state_;
    std::thread pruning_thread_;

    friend class Lease;
};

// ============================================================================
// Streaming heuristics
// ============================================================================

bool should_stream(const yams::daemon::SearchRequest& r);
bool should_stream(const yams::daemon::ListRequest& r);
bool should_stream(const yams::daemon::GrepRequest& r);

bool operator==(const yams::daemon::ClientConfig& lhs, const yams::daemon::ClientConfig& rhs);
bool operator!=(const yams::daemon::ClientConfig& lhs, const yams::daemon::ClientConfig& rhs);

std::mutex& cli_pool_mutex();
std::shared_ptr<DaemonClientPool>& cli_pool_instance();
yams::daemon::ClientConfig& cli_pool_config();
bool& cli_pool_initialized();
void shutdown_cli_daemon_client_pool();

enum class CliDaemonAccessPolicy {
    AllowInProcessFallback,
    RequireSocket,
};

struct CliDaemonClientPlan {
    yams::daemon::ClientConfig config{};
    yams::daemon::ClientTransportMode resolvedMode{yams::daemon::ClientTransportMode::Auto};
    bool requireSocket{false};
    bool allowInProcessFallback{true};
    bool allowLocalServiceFallback{false};
    bool allowSocketAutoStart{false};
    bool usedInProcessFallback{false};
    std::string fallbackReason;
};

struct CliDaemonClientLease {
    std::shared_ptr<DaemonClientPool::Lease> lease;
    CliDaemonClientPlan plan;
};

struct CliDaemonRequestOptions {
    CliDaemonAccessPolicy accessPolicy{CliDaemonAccessPolicy::AllowInProcessFallback};
    std::chrono::milliseconds readyTimeout{std::chrono::milliseconds{-1}};
    std::chrono::milliseconds requestTimeout{std::chrono::milliseconds{30000}};
    std::chrono::milliseconds headerTimeout{std::chrono::milliseconds{0}};
    std::chrono::milliseconds bodyTimeout{std::chrono::milliseconds{0}};
    bool singleUseConnections{false};
    bool enableChunkedResponses{false};
    bool progressiveOutput{false};
    std::size_t maxChunkSize{0};
    bool routeOneShotToSocket{true};
};

struct CliPreparedRetrieval {
    CliDaemonClientPlan plan;
    yams::app::services::RetrievalOptions options;
};

Result<CliDaemonClientPlan> prepare_cli_daemon_client_plan(
    const yams::daemon::ClientConfig& requestedCfg,
    CliDaemonAccessPolicy policy = CliDaemonAccessPolicy::AllowInProcessFallback,
    std::chrono::milliseconds readyTimeout = std::chrono::milliseconds{-1});

void apply_cli_daemon_plan_to_retrieval_options(const CliDaemonClientPlan& plan,
                                                yams::app::services::RetrievalOptions& opts);

bool is_transport_failure(const yams::Error& err);

namespace detail {

std::string to_lower_copy(std::string value);
std::string trim_copy(std::string_view sv);

using yams::cli::cli_perf_trace;
using yams::cli::cli_perf_trace_enabled;

void log_daemon_fallback_warn(std::string_view opName, std::string_view message);
bool is_socket_mode_forced_by_env();
std::filesystem::path explicit_socket_path();
bool is_socket_file_present(const std::filesystem::path& socketPath);
bool explicit_socket_without_autostart();

template <typename FallbackFn>
inline Result<void> daemon_error_or_local_fallback(const yams::Error& err, std::string_view opName,
                                                   FallbackFn&& fallback) {
    if (yams::cli::is_transport_failure(err)) {
        return err;
    }
    log_daemon_fallback_warn(opName, err.message);
    return std::invoke(std::forward<FallbackFn>(fallback));
}

Result<void> ensure_socket_daemon_ready(
    const yams::daemon::ClientConfig& cfg,
    std::chrono::milliseconds readyTimeout = std::chrono::milliseconds{10000});

} // namespace detail

bool cli_one_shot_enabled();

yams::daemon::ClientConfig
build_cli_daemon_client_config(const boost::asio::any_io_executor& executor,
                               const std::filesystem::path& explicitDataDir,
                               const CliDaemonRequestOptions& options = {});

Result<CliPreparedRetrieval> prepare_cli_retrieval(const boost::asio::any_io_executor& executor,
                                                   const std::filesystem::path& explicitDataDir,
                                                   const CliDaemonRequestOptions& options = {});

#if defined(YAMS_TESTING)
inline void cli_pool_reset_for_test() {
    std::lock_guard<std::mutex> lk(cli_pool_mutex());
    cli_pool_instance().reset();
    cli_pool_initialized() = false;
}
#endif

Result<DaemonClientPool::Lease> acquire_cli_daemon_client(const yams::daemon::ClientConfig& cfg,
                                                          size_t min_clients = 1,
                                                          size_t max_clients = 12);

Result<std::shared_ptr<DaemonClientPool::Lease>>
acquire_cli_daemon_client_shared(const yams::daemon::ClientConfig& cfg, size_t min_clients = 1,
                                 size_t max_clients = 12);

Result<CliDaemonClientLease> acquire_cli_daemon_client_shared_with_policy(
    const yams::daemon::ClientConfig& requestedCfg,
    CliDaemonAccessPolicy policy = CliDaemonAccessPolicy::AllowInProcessFallback,
    size_t min_clients = 1, size_t max_clients = 12,
    std::chrono::milliseconds readyTimeout = std::chrono::milliseconds{-1});

Result<std::shared_ptr<DaemonClientPool::Lease>> acquire_cli_daemon_client_shared_with_fallback(
    const yams::daemon::ClientConfig& requestedCfg,
    CliDaemonAccessPolicy policy = CliDaemonAccessPolicy::AllowInProcessFallback,
    size_t min_clients = 1, size_t max_clients = 12,
    std::chrono::milliseconds readyTimeout = std::chrono::milliseconds{-1},
    CliDaemonClientPlan* outPlan = nullptr);

// Generic runner for any boost::asio::awaitable<Result<T>>. Optional timeout (0 => no timeout).
template <typename T>
inline Result<T> run_result(boost::asio::awaitable<Result<T>> aw,
                            std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                            boost::asio::any_io_executor executor = {}) {
    const auto start = std::chrono::steady_clock::now();
    if (!executor) {
        executor = yams::daemon::GlobalIOContext::instance().get_io_context().get_executor();
    }
    auto result =
        yams::daemon::detail::awaitResultSync<T>(std::move(executor), std::move(aw), timeout);
    detail::cli_perf_trace(result || result.error().code != ErrorCode::Timeout
                               ? "run_result.complete"
                               : "run_result.timeout",
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start));
    return result;
}

// Typed CLI RPC dispatch: acquires a pooled client under `policy` and runs `client.call(req)`.
template <typename TRequest, typename TResponse = yams::daemon::ResponseOfT<TRequest>>
inline Result<TResponse>
call_cli_daemon_rpc(const yams::daemon::ClientConfig& requestedCfg, const TRequest& req,
                    std::chrono::milliseconds timeout = std::chrono::milliseconds{0},
                    CliDaemonAccessPolicy policy = CliDaemonAccessPolicy::AllowInProcessFallback) {
    auto leaseRes = acquire_cli_daemon_client_shared_with_fallback(requestedCfg, policy);
    if (!leaseRes) {
        return leaseRes.error();
    }
    const auto effectiveTimeout = timeout.count() > 0 ? timeout : requestedCfg.requestTimeout;
    return run_result<TResponse>((*leaseRes.value())->call(req), effectiveTimeout);
}

} // namespace yams::cli
