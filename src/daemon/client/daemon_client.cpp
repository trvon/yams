#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/compression/framed_payload.h>
#include <yams/daemon/client/asio_connection_pool.h>
#include <yams/daemon/client/asio_transport.h>
#include <yams/daemon/client/await_result_sync.h>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/client/ipc_failure.h>
#include <yams/daemon/client/process_discovery.h>
#include <yams/daemon/client/sandbox_detection.h>
#include <yams/daemon/client/sandbox_probe.h>
#include <yams/daemon/client/streaming_handlers.h>
#include <yams/daemon/client/systemd_user_unit.h>
#include <yams/daemon/ipc/connection_fsm.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/ipc/socket_utils.h>

#include <yams/config/config_helpers.h>

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>

#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#include <sys/file.h>
#include <sys/wait.h>
#else
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif

namespace yams::daemon {

namespace {

void log_client_debug(const char* message) noexcept {
    try {
        spdlog::debug("{}", message);
    } catch (...) {
        // Best-effort diagnostics must not turn cleanup into termination.
        return;
    }
}

void log_client_debug(const char* message, const std::exception& e) noexcept {
    try {
        spdlog::debug("{}: {}", message, e.what());
    } catch (...) {
        // Best-effort diagnostics must not turn cleanup into termination.
        return;
    }
}

// Request timeout categories for snappier UI on fast operations
enum class TimeoutCategory { Fast, Medium, Slow };

// Returns appropriate timeout category based on request type
TimeoutCategory getTimeoutCategory(const Request& req) {
    return std::visit(
        [](const auto& r) -> TimeoutCategory {
            using T = std::decay_t<decltype(r)>;
            // Fast operations (5s) - simple round-trips
            if constexpr (std::is_same_v<T, PingRequest> || std::is_same_v<T, StatusRequest> ||
                          std::is_same_v<T, ShutdownRequest> ||
                          std::is_same_v<T, AddDocumentRequest>) {
                return TimeoutCategory::Fast;
            }
            // Slow operations (120s) - heavy or maintenance work
            else if constexpr (std::is_same_v<T, GenerateEmbeddingRequest> ||
                               std::is_same_v<T, UpdateDocumentRequest> ||
                               std::is_same_v<T, EmbedDocumentsRequest> ||
                               std::is_same_v<T, BatchEmbeddingRequest> ||
                               std::is_same_v<T, PruneRequest>) {
                return TimeoutCategory::Slow;
            }
            // Medium operations (30s) - queries and moderate work
            else {
                return TimeoutCategory::Medium;
            }
        },
        req);
}

// Requests that should use fresh, single-use connections (avoid pooled reuse)
bool requires_single_use_connection(const Request& req) {
    if (const auto* lr = std::get_if<ListRequest>(&req); lr && lr->waitTimeoutMs > 0) {
        return true;
    }
    return std::holds_alternative<StatusRequest>(req) ||
           std::holds_alternative<PruneRequest>(req) || std::holds_alternative<RepairRequest>(req);
}

bool isControlPlaneRequest(const Request& req) {
    return std::holds_alternative<PingRequest>(req) || std::holds_alternative<StatusRequest>(req) ||
           std::holds_alternative<GetStatsRequest>(req) ||
           std::holds_alternative<ShutdownRequest>(req);
}

// Get timeout milliseconds for a category
std::chrono::milliseconds getTimeoutForCategory(TimeoutCategory cat) {
    switch (cat) {
        case TimeoutCategory::Fast:
            return std::chrono::milliseconds(5000); // 5s
        case TimeoutCategory::Medium:
            return std::chrono::milliseconds(30000); // 30s
        case TimeoutCategory::Slow:
        default:
            return std::chrono::milliseconds(120000); // 120s
    }
}

std::chrono::milliseconds minimumRequestTimeoutFloor(const Request& req) {
    auto floor = getTimeoutForCategory(getTimeoutCategory(req));
    if (const auto* lr = std::get_if<ListRequest>(&req); lr && lr->waitTimeoutMs > 0) {
        const auto waitFloor = std::chrono::milliseconds(
            static_cast<int64_t>(std::min<uint32_t>(lr->waitTimeoutMs, 60000U)) + 5000);
        floor = std::max(floor, waitFloor);
    }
    return floor;
}

Error makeNotReadyErrorFromStatus(const StatusResponse& status, std::string_view operation) {
    std::string statusText = status.overallStatus;
    if (statusText.empty()) {
        statusText = status.ready ? "ready" : "initializing";
    }

    std::string message = std::string("Daemon not ready yet for ") + std::string(operation) +
                          " (status=" + statusText + ")";

    if (status.retryAfterMs > 0) {
        message += ", retry in " + std::to_string(status.retryAfterMs) + "ms";
    } else {
        message += ", try again shortly";
    }

    return Error{ErrorCode::InvalidState, std::move(message)};
}

Error makeErrorFromResponse(const ErrorResponse& response) {
    std::string message = response.message;
    if (response.retry.has_value() && response.retry->retryAfterMs > 0 &&
        message.find("retry in ") == std::string::npos) {
        message += "; retry in " + std::to_string(response.retry->retryAfterMs) + "ms";
    }
    Error err{response.code, std::move(message)};
    err.detailsJson = response.detailsJson;
    return err;
}

bool isDaemonInitializingMessage(std::string_view msg) {
    return msg.find("Daemon not ready yet") != std::string_view::npos ||
           msg.find("Metadata repository not ready") != std::string_view::npos ||
           msg.find("Content store not available") != std::string_view::npos;
}

bool isDaemonInitializingError(const ErrorResponse& err) {
    if (err.code != ErrorCode::InvalidState) {
        return false;
    }
    if (err.retry.has_value() && err.retry->reason == "initializing") {
        return true;
    }
    return isDaemonInitializingMessage(err.message);
}

bool isDaemonInitializingError(const Error& err) {
    return err.code == ErrorCode::InvalidState && isDaemonInitializingMessage(err.message);
}

bool requestAllowsInitializingRetry(const Request& req) {
    return !std::holds_alternative<StatusRequest>(req) && !std::holds_alternative<PingRequest>(req);
}

std::chrono::milliseconds
computeInitializingRetryDelay(const std::optional<ErrorResponse::RetryInfo>& retry,
                              std::chrono::milliseconds fallbackBackoff,
                              std::chrono::milliseconds remainingBudget) {
    std::chrono::milliseconds delay = fallbackBackoff;
    if (retry.has_value() && retry->retryAfterMs > 0) {
        delay = std::clamp(std::chrono::milliseconds{retry->retryAfterMs},
                           std::chrono::milliseconds{25}, std::chrono::milliseconds{500});
    }
    return std::min(delay, remainingBudget);
}

std::optional<Error> rewriteListTransportError(const Error& err) {
    auto kindOpt = yams::daemon::parseIpcFailureKind(err.message);
    if (!kindOpt) {
        return std::nullopt;
    }

    using yams::daemon::IpcFailureKind;
    switch (*kindOpt) {
        case IpcFailureKind::Eof:
        case IpcFailureKind::ResetOrBrokenPipe:
        case IpcFailureKind::Timeout:
            return Error{ErrorCode::InvalidState,
                         "Daemon is still processing startup/background work for list; try again "
                         "shortly"};
        default:
            return std::nullopt;
    }
}

} // namespace

// Implementation class
class DaemonClient::Impl {
public:
    explicit Impl(const ClientConfig& config)
        : config_(config), headerTimeout_(config.headerTimeout), bodyTimeout_(config.bodyTimeout) {}

    ~Impl() = default;

    // Mark as shutting down - checked by coroutines to exit early
    void markShuttingDown() { shutting_down_.store(true, std::memory_order_release); }
    bool isShuttingDown() const { return shutting_down_.load(std::memory_order_acquire); }

    ClientConfig config_;
    std::shared_ptr<IClientTransport> transport_;
    ClientTransportMode resolvedTransportMode_{ClientTransportMode::Socket};
    std::chrono::milliseconds headerTimeout_{30000}; // 30s default
    std::chrono::milliseconds bodyTimeout_{60000};   // 60s default
    TransportOptions transportOptions_;
    std::shared_ptr<AsioConnectionPool> pool_;
    bool explicitly_disconnected_{false};    // Track explicit disconnect() calls
    std::atomic<bool> shutting_down_{false}; // Set when DaemonClient is being destroyed

    void refresh_transport() {
        if (transport_) {
            pool_.reset();
            return;
        }
        transportOptions_.socketPath = config_.socketPath;
        transportOptions_.headerTimeout = headerTimeout_;
        transportOptions_.bodyTimeout = bodyTimeout_;
        transportOptions_.requestTimeout = config_.requestTimeout;
        transportOptions_.maxInflight = config_.maxInflight;
        transportOptions_.poolEnabled = !config_.singleUseConnections;
        transportOptions_.executor = config_.executor;
        pool_ = AsioConnectionPool::get_or_create(transportOptions_);
    }
};

// Forward declaration: used during DaemonClient construction for proxy health checks.
static bool pingDaemonSync(const std::filesystem::path& socketPath);
static bool isProxySocketPath(const std::filesystem::path& socketPath);
static std::filesystem::path deriveMainSocketFromProxy(const std::filesystem::path& socketPath);

// DaemonClient implementation
DaemonClient::DaemonClient(const ClientConfig& config) : pImpl(std::make_shared<Impl>(config)) {
    pImpl->transport_ = config.transport;
    pImpl->resolvedTransportMode_ = resolve_transport_mode(pImpl->config_);
    pImpl->config_.transportMode = pImpl->resolvedTransportMode_;

    yams::config::RuntimePathOverrides pathOverrides;
    if (!pImpl->config_.dataDir.empty()) {
        pathOverrides.dataDir = pImpl->config_.dataDir;
    }
    if (!pImpl->config_.socketPath.empty()) {
        pathOverrides.socketPath = pImpl->config_.socketPath;
    }
    auto runtimePaths = yams::config::resolve_runtime_paths(pathOverrides);
    if (!runtimePaths) {
        throw std::invalid_argument(runtimePaths.error().message);
    }
    for (const auto& diagnostic : runtimePaths.value().diagnostics) {
        spdlog::warn("DaemonClient runtime path policy: {}", diagnostic);
    }

    if (pImpl->resolvedTransportMode_ == ClientTransportMode::InProcess && !pImpl->transport_) {
        spdlog::warn(
            "In-process daemon transport is not available in the socket-only daemon client; "
            "falling back to socket transport");
        pImpl->resolvedTransportMode_ = ClientTransportMode::Socket;
        pImpl->config_.transportMode = ClientTransportMode::Socket;
    }

    if (pImpl->resolvedTransportMode_ == ClientTransportMode::Socket) {
        const bool socketForcedByEnv =
            runtimePaths.value().socketPath.source == yams::config::RuntimePathSource::Environment;

        if (pImpl->config_.socketPath.empty()) {
            auto daemonSock = runtimePaths.value().socketPath.value;
            if (isProxySocketPath(daemonSock)) {
                if (pImpl->config_.proxySocketPath.empty()) {
                    pImpl->config_.proxySocketPath = daemonSock;
                }
                if (auto mainSocket = deriveMainSocketFromProxy(daemonSock); !mainSocket.empty()) {
                    daemonSock = std::move(mainSocket);
                }
            }

            if (!socketForcedByEnv && !pingDaemonSync(daemonSock)) {
                if (auto liveSocket = client::discoverLiveDaemonSocket(daemonSock);
                    liveSocket && !liveSocket->empty() && pingDaemonSync(*liveSocket)) {
                    spdlog::info(
                        "DaemonClient: falling back to live daemon socket '{}' instead of '{}'",
                        liveSocket->string(), daemonSock.string());
                    daemonSock = std::move(*liveSocket);
                }
            }

            pImpl->config_.socketPath = daemonSock;
            if (pImpl->config_.proxySocketPath.empty()) {
                pImpl->config_.proxySocketPath =
                    yams::daemon::socket_utils::derive_proxy_socket_path(daemonSock);
            }
        } else if (isProxySocketPath(pImpl->config_.socketPath)) {
            if (pImpl->config_.proxySocketPath.empty()) {
                pImpl->config_.proxySocketPath = pImpl->config_.socketPath;
            }
            if (auto mainSocket = deriveMainSocketFromProxy(pImpl->config_.socketPath);
                !mainSocket.empty()) {
                pImpl->config_.socketPath = std::move(mainSocket);
            }
        } else if (pImpl->config_.proxySocketPath.empty()) {
            pImpl->config_.proxySocketPath =
                yams::daemon::socket_utils::derive_proxy_socket_path(pImpl->config_.socketPath);
        }
    }

    if (pImpl->config_.dataDir.empty()) {
        pImpl->config_.dataDir = runtimePaths.value().dataDir.value;
    }
    pImpl->refresh_transport();

    // In test builds, default to no auto-start to avoid forking child daemons
#ifdef YAMS_TESTING
    pImpl->config_.autoStart = false;
#endif
    // Note: Request-type-aware timeouts are now applied per-request in
    // sendRequest/sendRequestStreaming Fast ops (ping/status): 5s, Medium ops (search/list): 30s,
    // Slow ops (add/embed): 120s
    spdlog::debug("DaemonClient init: resolved socket='{}'", pImpl->config_.socketPath.string());
    if (!pImpl->config_.dataDir.empty()) {
        spdlog::debug("DaemonClient init: resolved dataDir='{}'", pImpl->config_.dataDir.string());
    }
}

DaemonClient::~DaemonClient() {
    // Mark as shutting down FIRST - this allows any pending coroutines to exit early
    // when they resume, preventing use-after-free crashes
    if (pImpl) {
        pImpl->markShuttingDown();
    }
    // Only shut down non-shared pools. Shared pools (from the registry) may be
    // in use by other clients and will be cleaned up by shutdown_all() or when
    // the io_context is reset.
    if (pImpl && pImpl->pool_ && !pImpl->pool_->is_shared()) {
        pImpl->pool_->shutdown();
    }
}

DaemonClient::DaemonClient(DaemonClient&&) noexcept = default;
DaemonClient& DaemonClient::operator=(DaemonClient&&) noexcept = default;

void DaemonClient::setHeaderTimeout(std::chrono::milliseconds timeout) {
    if (pImpl) {
        pImpl->headerTimeout_ = timeout;
        pImpl->refresh_transport();
    }
}

void DaemonClient::setBodyTimeout(std::chrono::milliseconds timeout) {
    if (pImpl) {
        pImpl->bodyTimeout_ = timeout;
        pImpl->refresh_transport();
    }
}

// New: lightweight readiness probe that sends a real Ping and waits briefly
static bool pingDaemonSync(const std::filesystem::path& socketPath) {
    try {
        std::optional<std::filesystem::path> resolvedPath;
        const std::filesystem::path* path = &socketPath;
        if (socketPath.empty()) {
            resolvedPath = DaemonClient::resolveSocketPathConfigFirst();
            path = &*resolvedPath;
        }
        if (path->empty())
            return false;

        constexpr auto kProbeTimeout = std::chrono::milliseconds(1000);

        TransportOptions opts;
        opts.socketPath = *path;
        opts.requestTimeout = kProbeTimeout;
        opts.headerTimeout = kProbeTimeout;
        opts.bodyTimeout = kProbeTimeout;
        opts.poolEnabled = false;

        auto adapter = std::make_shared<AsioTransportAdapter>(opts);

        PingRequest ping;
        ping.timestamp = std::chrono::steady_clock::now();

        auto response = detail::awaitResultSync<Response>(
            GlobalIOContext::global_executor(),
            [adapter = std::move(adapter), ping]() mutable {
                return adapter->send_request(Request{std::in_place_type<PingRequest>, ping});
            },
            kProbeTimeout + std::chrono::milliseconds(250), "Daemon ping");
        if (!response) {
            spdlog::debug("DaemonClient::pingDaemonSync probe failed for '{}': {}", path->string(),
                          response.error().message);
            return false;
        }

        if (std::holds_alternative<PongResponse>(response.value())) {
            return true;
        }

        if (const auto* err = std::get_if<ErrorResponse>(&response.value())) {
            spdlog::debug("DaemonClient::pingDaemonSync probe error response for '{}': {}",
                          path->string(), err->message);
        } else {
            spdlog::debug("DaemonClient::pingDaemonSync probe got unexpected response for '{}'",
                          path->string());
        }
        return false;
    } catch (const std::exception& e) {
        log_client_debug("DaemonClient::pingDaemonSync probe threw", e);
        return false;
    } catch (...) {
        log_client_debug("DaemonClient::pingDaemonSync probe threw");
        return false;
    }
}

static bool isProxySocketPath(const std::filesystem::path& socketPath) {
    const auto name = socketPath.filename().string();
    return name.size() >= 11 && name.rfind(".proxy.sock") == name.size() - 11;
}

struct SocketHealthCacheEntry {
    bool reachable{false};
    std::chrono::steady_clock::time_point checkedAt;
};

static std::mutex& socketHealthCacheMutex() {
    static auto* m = new std::mutex();
    return *m;
}

static std::unordered_map<std::string, SocketHealthCacheEntry>& socketHealthCache() {
    static auto* cache = new std::unordered_map<std::string, SocketHealthCacheEntry>();
    return *cache;
}

static void updateSocketHealthCache(const std::filesystem::path& socketPath, bool reachable) {
    if (socketPath.empty()) {
        return;
    }

    std::lock_guard<std::mutex> lk(socketHealthCacheMutex());
    socketHealthCache()[socketPath.string()] =
        SocketHealthCacheEntry{reachable, std::chrono::steady_clock::now()};
}

static bool socketPingCached(const std::filesystem::path& socketPath,
                             std::chrono::steady_clock::duration healthyTtl,
                             std::chrono::steady_clock::duration unhealthyTtl) {
    if (socketPath.empty()) {
        return false;
    }

    const auto key = socketPath.string();
    const auto now = std::chrono::steady_clock::now();

    {
        std::lock_guard<std::mutex> lk(socketHealthCacheMutex());
        auto& cache = socketHealthCache();
        if (auto it = cache.find(key); it != cache.end()) {
            const auto age = now - it->second.checkedAt;
            const auto ttl = it->second.reachable ? healthyTtl : unhealthyTtl;
            if (age < ttl) {
                return it->second.reachable;
            }
        }
    }

    const bool reachable = pingDaemonSync(socketPath);

    {
        std::lock_guard<std::mutex> lk(socketHealthCacheMutex());
        auto& cache = socketHealthCache();
        cache[key] = SocketHealthCacheEntry{reachable, now};
    }

    return reachable;
}

static std::filesystem::path deriveMainSocketFromProxy(const std::filesystem::path& socketPath) {
    if (!isProxySocketPath(socketPath)) {
        return {};
    }
    auto name = socketPath.filename().string();
    constexpr std::string_view kProxySuffix = ".proxy.sock";
    name.erase(name.size() - kProxySuffix.size());
    name.append(".sock");
    return socketPath.parent_path() / name;
}

static std::filesystem::path selectSocketPathForRequest(const daemon::ClientConfig& config,
                                                        const Request& req) {
    if (isControlPlaneRequest(req) && !config.proxySocketPath.empty()) {
        return config.proxySocketPath;
    }
    return config.socketPath;
}

static bool shouldRetryViaMainSocket(const Error& err) {
    if (auto kindOpt = parseIpcFailureKind(err.message)) {
        switch (*kindOpt) {
            case IpcFailureKind::SocketMissing:
            case IpcFailureKind::PathNotSocket:
            case IpcFailureKind::Refused:
            case IpcFailureKind::ResetOrBrokenPipe:
            case IpcFailureKind::Eof:
                return true;
            default:
                break;
        }
    }

    const std::string& msg = err.message;
    return msg.find("Connection refused") != std::string::npos ||
           msg.find("Connection closed") != std::string::npos ||
           msg.find("Connection reset") != std::string::npos ||
           msg.find("Broken pipe") != std::string::npos ||
           msg.find("End of file") != std::string::npos ||
           msg.find("socket_missing") != std::string::npos ||
           msg.find("path_not_socket") != std::string::npos;
}

boost::asio::awaitable<Result<void>> DaemonClient::connect() {
    // Capture shared_ptr to extend Impl lifetime across co_await suspension points
    auto impl = pImpl;
    if (impl->transport_) {
        impl->explicitly_disconnected_ = false;
        co_return Result<void>();
    }
    // Async variant using adapter's connect helper and timers; avoids blocking sleeps
    // If daemon is not reachable and autoStart is disabled, surface a failure.
    const auto socketPath = impl->config_.socketPath.empty()
                                ? DaemonClient::resolveSocketPathConfigFirst()
                                : impl->config_.socketPath;
    if (socketPath.empty()) {
        co_return Error{ErrorCode::NetworkError, "Socket path not resolved"};
    }

    using boost::asio::awaitable;
    using boost::asio::steady_timer;
    using boost::asio::use_awaitable;
    using boost::asio::this_coro::executor;

    auto try_connect =
        [&](std::chrono::milliseconds timeout) -> boost::asio::awaitable<Result<void>> {
        auto ex = co_await boost::asio::this_coro::executor;
        boost::asio::local::stream_protocol::socket sock(ex);
        boost::asio::local::stream_protocol::endpoint ep(socketPath.string());
        try {
            // Race connect against timeout using async_initiate (no experimental APIs)
            using ConnectResult = std::tuple<boost::system::error_code>;
            using RaceResult = std::variant<ConnectResult, bool>;

            auto connect_result = co_await boost::asio::async_initiate<
                decltype(use_awaitable), void(std::exception_ptr, RaceResult)>(
                [&sock, &ep, ex, timeout](auto handler) mutable {
                    auto completed = std::make_shared<std::atomic<bool>>(false);
                    auto timer = std::make_shared<boost::asio::steady_timer>(ex);
                    timer->expires_after(timeout);

                    using HandlerT = std::decay_t<decltype(handler)>;
                    auto handlerPtr = std::make_shared<HandlerT>(std::move(handler));
                    auto completion_exec = boost::asio::get_associated_executor(*handlerPtr, ex);

                    timer->async_wait([completed, handlerPtr, completion_exec](
                                          const boost::system::error_code& ec) mutable {
                        if (ec == boost::asio::error::operation_aborted)
                            return;
                        if (!completed->exchange(true, std::memory_order_acq_rel)) {
                            boost::asio::post(
                                completion_exec, [h = std::move(*handlerPtr)]() mutable {
                                    std::move(h)(std::exception_ptr{},
                                                 RaceResult(std::in_place_index<1>, true));
                                });
                        }
                    });

                    sock.async_connect(ep, [timer, completed, handlerPtr, completion_exec](
                                               const boost::system::error_code& ec) mutable {
                        if (!completed->exchange(true, std::memory_order_acq_rel)) {
                            timer->cancel();
                            boost::asio::post(completion_exec, [h = std::move(*handlerPtr),
                                                                ec]() mutable {
                                std::move(h)(std::exception_ptr{},
                                             RaceResult(std::in_place_index<0>, ConnectResult{ec}));
                            });
                        }
                    });
                },
                use_awaitable);

            if (connect_result.index() == 1) {
                co_return Error{ErrorCode::Timeout, "Connection timeout"};
            }

            auto& [ec] = std::get<0>(connect_result);
            if (ec) {
                co_return Error{ErrorCode::NetworkError, ec.message()};
            }

            boost::system::error_code close_ec;
            // NOLINTNEXTLINE(bugprone-unused-return-value): result is in ec
            (void)sock.close(close_ec);
            if (close_ec)
                log_client_debug("Connection probe socket close reported an error");
            co_return Result<void>();
        } catch (const std::exception& e) {
            co_return Error{ErrorCode::NetworkError, e.what()};
        }
    };

    {
        // Try with a few retries even when autoStart=false
        // This handles race conditions where daemon reports ready but is still completing async
        // init
        const int quickRetries = impl->config_.autoStart ? 1 : 3;
        static constexpr std::array<int, 3> kConnectRetryDelaysMs = {10, 25, 50};
        Result<void> lastError;

        for (int i = 0; i < quickRetries; ++i) {
            auto r = co_await try_connect(impl->config_.connectTimeout);
            if (r) {
                updateSocketHealthCache(socketPath, true);
                // Clear explicitly disconnected flag on successful connection
                impl->explicitly_disconnected_ = false;
                // Refresh transport to get a fresh pool in case the old one was shut down
                // This handles reconnection after daemon restart
                if (impl->pool_ && impl->pool_->is_shutdown()) {
                    spdlog::debug(
                        "[DaemonClient::connect] pool was shutdown, refreshing transport");
                    impl->refresh_transport();
                }
                co_return Result<void>();
            }
            lastError = r;

            // If not autoStart and socket doesn't exist, don't retry
            // (daemon definitely isn't running)
            if (!impl->config_.autoStart && !std::filesystem::exists(socketPath)) {
                co_return r.error();
            }

            // Brief delay before retry
            if (i + 1 < quickRetries) {
                const auto delayMs = kConnectRetryDelaysMs[static_cast<std::size_t>(
                    std::min<int>(i, static_cast<int>(kConnectRetryDelaysMs.size()) - 1))];
                steady_timer t(co_await boost::asio::this_coro::executor);
                t.expires_after(std::chrono::milliseconds(delayMs));
                co_await t.async_wait(boost::asio::use_awaitable);
            }
        }

        if (!impl->config_.autoStart) {
            co_return lastError.error();
        }
    }

    // Auto-start path
    if (auto result = startDaemon(impl->config_); !result) {
        spdlog::warn("Failed to auto-start daemon: {}",
                     yams::common::sanitizeForTerminal(result.error().message));
        spdlog::info("Please manually start the daemon with: yams daemon start");
        co_return result.error();
    }

    // Retry with exponential backoff using steady_timer
    const int maxRetries = 10;
    const auto baseDelay = std::chrono::milliseconds(100);
    for (int i = 0; i < maxRetries; ++i) {
        auto r = co_await try_connect(impl->config_.connectTimeout);
        if (r) {
            spdlog::debug("Daemon started successfully after {} retries", i + 1);
            updateSocketHealthCache(socketPath, true);
            // Clear explicitly disconnected flag on successful connection
            impl->explicitly_disconnected_ = false;
            co_return Result<void>();
        }
        steady_timer t(co_await boost::asio::this_coro::executor);
        auto delay = baseDelay * (1 << std::min(i, 5));
        t.expires_after(delay);
        co_await t.async_wait(boost::asio::use_awaitable);
    }
    co_return Error{ErrorCode::Timeout, "Daemon failed to start after retries"};
}

void DaemonClient::disconnect() {
    // Only shut down non-shared pools. Shared pools may be in use by other clients.
    if (pImpl->pool_ && !pImpl->pool_->is_shared()) {
        pImpl->pool_->shutdown();
    }
    pImpl->explicitly_disconnected_ = true;
}

bool DaemonClient::isConnected() const {
    // If explicitly disconnected, return false until reconnect
    if (pImpl->explicitly_disconnected_) {
        return false;
    }
    if (pImpl->transport_) {
        return true;
    }
    // Treat connectivity as liveness of the daemon (socket + ping), not a persistent socket
    constexpr auto kHealthyTtl = std::chrono::seconds(2);
    constexpr auto kUnhealthyTtl = std::chrono::seconds(1);
    return socketPingCached(pImpl->config_.socketPath, kHealthyTtl, kUnhealthyTtl);
}

boost::asio::awaitable<Result<SearchResponse>> DaemonClient::search(const SearchRequest& req) {
    // Always use streaming search
    co_return co_await streamingSearch(req);
}

boost::asio::awaitable<Result<SearchResponse>> DaemonClient::unarySearch(const SearchRequest& req) {
    auto r = co_await sendRequest(Request{req});
    if (!r) {
        co_return r.error();
    }

    auto& payload = r.value();
    if (auto* ok = std::get_if<SearchResponse>(&payload)) {
        co_return *ok;
    }
    if (auto* er = std::get_if<ErrorResponse>(&payload)) {
        co_return makeErrorFromResponse(*er);
    }
    co_return Error{ErrorCode::InvalidData, "Unexpected response type"};
}

boost::asio::awaitable<Result<SearchResponse>>
DaemonClient::streamingSearch(const SearchRequest& req) {
    auto handler = std::make_shared<StreamingSearchHandler>(req.pathsOnly, req.limit);

    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        co_return result.error();
    }

    co_return handler->getResults();
}

boost::asio::awaitable<Result<GetResponse>> DaemonClient::get(const GetRequest& req) {
    struct GetHandler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& r) override {
            if (auto* res = std::get_if<GetResponse>(&r)) {
                response_ = *res;
            } else if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error_ = makeErrorFromResponse(*err);
            }
        }
        bool onChunkReceived(const Response& r, bool /*isLast*/) override {
            if (auto* res = std::get_if<GetResponse>(&r)) {
                response_.content.append(res->content);
            } else if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error_ = makeErrorFromResponse(*err);
                return false;
            }
            return true;
        }
        void onError(const Error& e) override { error_ = e; }
        void onComplete() override {}

        Result<GetResponse> getResults() {
            if (error_) {
                return *error_;
            }
            // acceptCompressed transfers arrive framed (header + zstd body). Decode here so
            // every client receives the document; the compression fields stay for display.
            if (response_.compressed) {
                auto decoded = compression::decodeFramedPayload(std::span<const std::byte>(
                    reinterpret_cast<const std::byte*>(response_.content.data()),
                    response_.content.size()));
                if (!decoded) {
                    return Error{decoded.error().code,
                                 "Could not decode document content: " + decoded.error().message};
                }
                response_.content.assign(reinterpret_cast<const char*>(decoded.value().data()),
                                         decoded.value().size());
                response_.compressed = false;
            }
            return response_;
        }

        GetResponse response_;
        std::optional<Error> error_;
    };

    auto handler = std::make_shared<GetHandler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        co_return result.error();
    }
    co_return handler->getResults();
}

boost::asio::awaitable<Result<ListResponse>> DaemonClient::list(const ListRequest& req) {
    spdlog::debug("DaemonClient::list entry: [{}] streaming=true", getRequestName(Request{req}));
    co_return co_await streamingList(req);
}

boost::asio::awaitable<Result<GrepResponse>> DaemonClient::grep(const GrepRequest& req) {
    spdlog::debug("DaemonClient::grep entry: [{}] streaming=true", getRequestName(Request{req}));
    co_return co_await streamingGrep(req);
}

boost::asio::awaitable<Result<FileHistoryResponse>>
DaemonClient::fileHistory(const FileHistoryRequest& req) {
    spdlog::debug("DaemonClient::fileHistory: filepath={}", req.filepath);
    co_return co_await call<FileHistoryRequest>(req);
}

boost::asio::awaitable<Result<StatusResponse>> DaemonClient::status(bool detailed) {
    StatusRequest req;
    req.detailed = detailed;

    // Transient-aware retry loop for early startup/socket closure races
    // Uses exponential backoff: 25ms, 50ms, 100ms (max 175ms total vs old 750ms)
    static constexpr int kMaxRetries = 3;
    static constexpr std::array<int, kMaxRetries> kRetryDelaysMs = {25, 50, 100};

    Error lastErr{ErrorCode::NetworkError, "Uninitialized"};
    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto response = co_await sendRequest(req);
        if (response) {
            if (auto* res = std::get_if<StatusResponse>(&response.value())) {
                co_return *res;
            }
            if (auto* er = std::get_if<ErrorResponse>(&response.value())) {
                co_return makeErrorFromResponse(*er);
            }
            co_return Error{ErrorCode::InvalidData, "Unexpected response type"};
        }

        lastErr = response.error();
        const std::string& msg = lastErr.message;
        bool transient = false;

        // Prefer stable classification when available.
        if (auto kindOpt = yams::daemon::parseIpcFailureKind(msg)) {
            transient = yams::daemon::isTransient(*kindOpt);
        } else {
            transient = (lastErr.code == ErrorCode::NetworkError) &&
                        (msg.find("Connection closed") != std::string::npos ||
                         msg.find("Connection reset") != std::string::npos ||
                         msg.find("ECONNRESET") != std::string::npos ||
                         msg.find("EPIPE") != std::string::npos ||
                         msg.find("Broken pipe") != std::string::npos ||
                         msg.find("read header failed") != std::string::npos ||
                         msg.find("read payload failed") != std::string::npos ||
                         msg.find("Read failed") != std::string::npos);
        }
        if (!transient) {
            co_return lastErr;
        }
        using namespace std::chrono_literals;
        boost::asio::steady_timer t(co_await boost::asio::this_coro::executor);
        t.expires_after(std::chrono::milliseconds(kRetryDelaysMs[attempt]));
        co_await t.async_wait(boost::asio::use_awaitable);
    }
    co_return lastErr;
}

boost::asio::awaitable<Result<Response>> DaemonClient::executeRequest(const Request& req) {
    Request ownedReq = req;
    co_return co_await sendRequest(std::move(ownedReq));
}

boost::asio::awaitable<Result<void>> DaemonClient::shutdown(bool graceful) {
    ShutdownRequest req;
    req.graceful = graceful;

    auto h = std::make_shared<daemon::client::ErrorOnlyHandler>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    co_return Result<void>();
}

boost::asio::awaitable<Result<void>> DaemonClient::ping() {
    PingRequest req;

    auto h = std::make_shared<daemon::client::SuccessHandler<PongResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->success)
        co_return Result<void>();
    co_return Error{ErrorCode::InvalidData, "Unexpected response type for ping"};
}

boost::asio::awaitable<Result<Response>> DaemonClient::sendRequest(const Request& req) {
    Request ownedReq = req;
    co_return co_await sendRequest(std::move(ownedReq));
}

boost::asio::awaitable<Result<Response>> DaemonClient::sendRequest(Request&& req) {
    // Capture shared_ptr to extend Impl lifetime across co_await suspension points
    auto impl = pImpl;
    if (!impl || impl->isShuttingDown()) {
        co_return Error{ErrorCode::InvalidState, "DaemonClient is shutting down"};
    }

    const Request templateReq = std::move(req);
    const bool allowInitRetry = requestAllowsInitializingRetry(templateReq) &&
                                impl->config_.initializingRetryBudgetMs.count() > 0;
    const auto retryDeadline =
        std::chrono::steady_clock::now() + impl->config_.initializingRetryBudgetMs;
    auto backoff = std::chrono::milliseconds{50};

    for (;;) {
        Result<Response> r = Error{ErrorCode::InternalError, "Uninitialized response"};
        if (impl->transport_) {
            r = co_await impl->transport_->send_request(Request{templateReq});
        } else {
            const auto type = getRequestName(templateReq);
            const auto selectedSocket = selectSocketPathForRequest(impl->config_, templateReq);
            spdlog::debug("DaemonClient::sendRequest: [{}] streaming={} sock='{}'", type, false,
                          selectedSocket.string());
            // Use request-type-aware timeout without shortening configured limits
            auto opts = impl->transportOptions_;
            opts.socketPath = selectedSocket;
            auto timeout = minimumRequestTimeoutFloor(templateReq);
            opts.requestTimeout = std::max(opts.requestTimeout, timeout);
            opts.headerTimeout = std::max(opts.headerTimeout, timeout);
            opts.bodyTimeout = std::max(opts.bodyTimeout, timeout);
            if (requires_single_use_connection(templateReq)) {
                opts.poolEnabled = false;
            }
            AsioTransportAdapter adapter(opts);
            r = co_await adapter.send_request(Request{templateReq});

            if (!r && isProxySocketPath(opts.socketPath) && shouldRetryViaMainSocket(r.error())) {
                const auto fallbackSocket = deriveMainSocketFromProxy(opts.socketPath);
                if (!fallbackSocket.empty()) {
                    auto retryOpts = std::move(opts);
                    retryOpts.socketPath = fallbackSocket;
                    spdlog::debug("DaemonClient: retrying request on main socket {}",
                                  fallbackSocket.string());
                    AsioTransportAdapter retryAdapter(retryOpts);
                    r = co_await retryAdapter.send_request(Request{templateReq});
                }
            }
        }

        // After resumption, check if client was destroyed during suspension
        if (impl->isShuttingDown()) {
            co_return Error{ErrorCode::InvalidState, "DaemonClient destroyed during request"};
        }

        if (allowInitRetry) {
            bool isInit = false;
            std::optional<ErrorResponse::RetryInfo> retryInfo;
            if (r.has_value()) {
                if (const auto* er = std::get_if<ErrorResponse>(&r.value());
                    er && isDaemonInitializingError(*er)) {
                    isInit = true;
                    retryInfo = er->retry;
                }
            } else if (isDaemonInitializingError(r.error())) {
                isInit = true;
            }
            if (isInit) {
                const auto now = std::chrono::steady_clock::now();
                if (now < retryDeadline) {
                    const auto remaining =
                        std::chrono::duration_cast<std::chrono::milliseconds>(retryDeadline - now);
                    const auto delay = computeInitializingRetryDelay(retryInfo, backoff, remaining);
                    if (delay.count() > 0) {
                        boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
                        timer.expires_after(delay);
                        co_await timer.async_wait(boost::asio::use_awaitable);
                        backoff = std::min(backoff * 2, std::chrono::milliseconds{500});
                        if (impl->isShuttingDown()) {
                            co_return Error{ErrorCode::InvalidState,
                                            "DaemonClient destroyed during request"};
                        }
                        continue;
                    }
                }
            }
        }

        if (!r)
            co_return r.error();
        co_return r.value();
    }
}

// StreamingListHandler implementation
void DaemonClient::StreamingListHandler::onHeaderReceived(const Response& headerResponse) {
    // Parse header information from response
    if (auto* listRes = std::get_if<ListResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        items_.clear();
        count_ = 0;
        queryInfo_.clear();
        listStats_.clear();
        changeSeq_ = 0;
        etag_.clear();
        unchanged_ = false;
        timedOut_ = false;

        // Store total count from header
        totalCount_ = listRes->totalCount;
        queryInfo_ = listRes->queryInfo;
        listStats_ = listRes->listStats;
        changeSeq_ = listRes->changeSeq;
        etag_ = listRes->etag;
        unchanged_ = listRes->unchanged;
        timedOut_ = listRes->timedOut;

        // Pre-allocate results vector if we know the size
        if (totalCount_ > 0 && limit_ > 0) {
            items_.reserve(static_cast<size_t>(
                std::min<uint64_t>(totalCount_, static_cast<uint64_t>(limit_))));
        } else if (totalCount_ > 0) {
            items_.reserve(totalCount_);
        } else {
            items_.reserve(100); // Default reservation
        }

        // Add any items that might be in the header
        for (const auto& item : listRes->items) {
            if (limit_ > 0 && count_ >= limit_) {
                break;
            }

            items_.push_back(item);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
    } else if (auto* statusRes = std::get_if<StatusResponse>(&headerResponse)) {
        error_ = makeNotReadyErrorFromStatus(*statusRes, "list");
    }
}

// StreamingSearchHandler implementation
void DaemonClient::StreamingSearchHandler::onHeaderReceived(const Response& headerResponse) {
    // Parse header information from response
    if (auto* searchRes = std::get_if<SearchResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        results_.clear();
        count_ = 0;
        queryInfo_.clear();
        searchStats_.clear();

        spdlog::debug("StreamingSearchHandler: header received (totalCount={}, elapsed={}ms)",
                      searchRes->totalCount, searchRes->elapsed.count());
        // Store total count and elapsed time from header
        totalCount_ = searchRes->totalCount;
        elapsed_ = searchRes->elapsed;
        queryInfo_ = searchRes->queryInfo;
        searchStats_ = searchRes->searchStats;

        // Pre-allocate results vector if we know the size
        if (totalCount_ > 0 && limit_ > 0) {
            results_.reserve(static_cast<size_t>(
                std::min<uint64_t>(totalCount_, static_cast<uint64_t>(limit_))));
        } else if (totalCount_ > 0) {
            results_.reserve(totalCount_);
        } else {
            results_.reserve(100); // Default reservation
        }

        // Add any results that might be in the header
        for (const auto& result : searchRes->results) {
            if (limit_ > 0 && count_ >= limit_) {
                break;
            }

            results_.push_back(result);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
    }
}

bool DaemonClient::StreamingListHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool isLastChunk) {
    (void)isLastChunk;
    // Process chunk data
    if (auto* listRes = std::get_if<ListResponse>(&chunkResponse)) {
        // Update totals if they changed
        if (listRes->totalCount > 0) {
            totalCount_ = listRes->totalCount;
        }
        if (!listRes->queryInfo.empty()) {
            queryInfo_ = listRes->queryInfo;
        }
        if (!listRes->listStats.empty()) {
            listStats_.insert(listRes->listStats.begin(), listRes->listStats.end());
        }
        if (listRes->changeSeq > 0) {
            changeSeq_ = listRes->changeSeq;
        }
        if (!listRes->etag.empty()) {
            etag_ = listRes->etag;
        }
        if (listRes->unchanged) {
            unchanged_ = true;
        }
        if (listRes->timedOut) {
            timedOut_ = true;
        }

        // Process items in this chunk
        for (const auto& item : listRes->items) {
            if (limit_ > 0 && count_ >= limit_) {
                return false; // Stop processing if we reached the limit
            }

            items_.push_back(item);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
        return false; // Stop processing on error
    } else if (auto* statusRes = std::get_if<StatusResponse>(&chunkResponse)) {
        error_ = makeNotReadyErrorFromStatus(*statusRes, "list");
        return false; // Stop processing on error
    }

    return true; // Continue processing next chunks
}

bool DaemonClient::StreamingSearchHandler::onChunkReceived(const Response& chunkResponse,
                                                           bool isLastChunk) {
    (void)isLastChunk;
    // Process chunk data
    if (auto* searchRes = std::get_if<SearchResponse>(&chunkResponse)) {
        // Update totals if they changed
        if (searchRes->totalCount > 0) {
            totalCount_ = searchRes->totalCount;
        }
        if (!searchRes->queryInfo.empty()) {
            queryInfo_ = searchRes->queryInfo;
        }
        if (!searchRes->searchStats.empty()) {
            searchStats_.insert(searchRes->searchStats.begin(), searchRes->searchStats.end());
        }

        // Process results in this chunk
        for (const auto& result : searchRes->results) {
            if (limit_ > 0 && count_ >= limit_) {
                return false; // Stop processing if we reached the limit
            }

            results_.push_back(result);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
        return false; // Stop processing on error
    }

    return true; // Continue processing next chunks
}

void DaemonClient::StreamingListHandler::onError(const Error& error) {
    error_ = error;

    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingListHandler: error received: {}", error.message);
}

void DaemonClient::StreamingListHandler::onComplete() {
    // Final processing when all chunks have been received
    if (!error_ && !pathsOnly_) {
        spdlog::debug("List complete: found {} items (of {} total)", count_, totalCount_);
    }
}

Result<ListResponse> DaemonClient::StreamingListHandler::getResults() const {
    if (error_) {
        return *error_;
    }

    // Construct complete response
    ListResponse response;
    response.items = items_;
    response.totalCount = totalCount_;
    response.queryInfo = queryInfo_;
    response.listStats = listStats_;
    response.changeSeq = changeSeq_;
    response.etag = etag_;
    response.unchanged = unchanged_;
    response.timedOut = timedOut_;

    return response;
}

void DaemonClient::StreamingSearchHandler::onError(const Error& error) {
    error_ = error;

    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingSearchHandler: error received: {}", error.message);
}

void DaemonClient::StreamingSearchHandler::onComplete() {
    // Final processing when all chunks have been received
    // Note: All output rendering is handled by the CLI layer (search_command.cpp)
    // to avoid duplicate output and ensure consistent formatting
    if (!error_) {
        spdlog::debug("Search complete: found {} results (of {} total) in {}ms", count_,
                      totalCount_, elapsed_.count());
    }
}

Result<SearchResponse> DaemonClient::StreamingSearchHandler::getResults() const {
    if (error_) {
        return *error_;
    }

    // Construct complete response
    SearchResponse response;
    response.results = results_;
    response.totalCount = totalCount_;
    response.elapsed = elapsed_;
    response.queryInfo = queryInfo_;
    response.searchStats = searchStats_;

    return response;
}

// Streaming list helper method
boost::asio::awaitable<Result<ListResponse>> DaemonClient::streamingList(const ListRequest& req) {
    auto handler = std::make_shared<StreamingListHandler>(req.pathsOnly, req.limit);

    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        if (auto rewritten = rewriteListTransportError(result.error())) {
            co_return *rewritten;
        }
        co_return result.error();
    }

    auto finalResult = handler->getResults();
    if (!finalResult) {
        if (auto rewritten = rewriteListTransportError(finalResult.error())) {
            co_return *rewritten;
        }
        co_return finalResult.error();
    }

    co_return finalResult.value();
}

// Streaming Grep handler methods
void DaemonClient::StreamingGrepHandler::onHeaderReceived(const Response& headerResponse) {
    if (auto* grepRes = std::get_if<GrepResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        matches_.clear();
        perFileCount_.clear();
        searchStats_.clear();
        filesWith_.clear();
        filesWithout_.clear();
        pathsOnlyResults_.clear();

        totalMatches_ = grepRes->totalMatches;
        filesSearched_ = grepRes->filesSearched;
        regexMatches_ = grepRes->regexMatches;
        semanticMatches_ = grepRes->semanticMatches;
        executionTimeMs_ = grepRes->executionTimeMs;
        queryInfo_ = grepRes->queryInfo;
        if (!grepRes->searchStats.empty()) {
            searchStats_ = grepRes->searchStats;
        }
        filesWith_.insert(filesWith_.end(), grepRes->filesWith.begin(), grepRes->filesWith.end());
        filesWithout_.insert(filesWithout_.end(), grepRes->filesWithout.begin(),
                             grepRes->filesWithout.end());
        pathsOnlyResults_.insert(pathsOnlyResults_.end(), grepRes->pathsOnly.begin(),
                                 grepRes->pathsOnly.end());

        // Process any matches included in the header
        for (const auto& m : grepRes->matches) {
            // Enforce per-file cap if set
            if (perFileMax_ > 0) {
                auto& cnt = perFileCount_[m.file];
                if (cnt >= perFileMax_) {
                    continue;
                }
                cnt++;
            }
            matches_.push_back(m);
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        error_ = makeErrorFromResponse(*errRes);
    }
}

bool DaemonClient::StreamingGrepHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool /*isLastChunk*/) {
    if (auto* grepRes = std::get_if<GrepResponse>(&chunkResponse)) {
        // Update totals if present
        if (grepRes->totalMatches > 0) {
            totalMatches_ = grepRes->totalMatches;
        }
        if (grepRes->filesSearched > 0) {
            filesSearched_ = grepRes->filesSearched;
        }
        if (grepRes->regexMatches > 0) {
            regexMatches_ = grepRes->regexMatches;
        }
        if (grepRes->semanticMatches > 0) {
            semanticMatches_ = grepRes->semanticMatches;
        }
        if (grepRes->executionTimeMs > 0) {
            executionTimeMs_ = grepRes->executionTimeMs;
        }
        if (!grepRes->queryInfo.empty()) {
            queryInfo_ = grepRes->queryInfo;
        }
        if (!grepRes->searchStats.empty()) {
            searchStats_.insert(grepRes->searchStats.begin(), grepRes->searchStats.end());
        }
        if (!grepRes->filesWith.empty()) {
            filesWith_.insert(filesWith_.end(), grepRes->filesWith.begin(),
                              grepRes->filesWith.end());
        }
        if (!grepRes->filesWithout.empty()) {
            filesWithout_.insert(filesWithout_.end(), grepRes->filesWithout.begin(),
                                 grepRes->filesWithout.end());
        }
        if (!grepRes->pathsOnly.empty()) {
            pathsOnlyResults_.insert(pathsOnlyResults_.end(), grepRes->pathsOnly.begin(),
                                     grepRes->pathsOnly.end());
        }

        for (const auto& m : grepRes->matches) {
            if (perFileMax_ > 0) {
                auto& cnt = perFileCount_[m.file];
                if (cnt >= perFileMax_) {
                    continue;
                }
                cnt++;
            }
            matches_.push_back(m);
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        error_ = makeErrorFromResponse(*errRes);
        return false;
    }
    return true;
}

void DaemonClient::StreamingGrepHandler::onError(const Error& error) {
    error_ = error;
    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingGrepHandler: error received: {}", error.message);
}

void DaemonClient::StreamingGrepHandler::onComplete() {
    if (!error_ && !pathsOnly_) {
        spdlog::debug("Grep complete: {} matches across {} files", totalMatches_, filesSearched_);
    }
}

Result<GrepResponse> DaemonClient::StreamingGrepHandler::getResults() const {
    if (error_) {
        return *error_;
    }
    GrepResponse r;
    r.matches = matches_;
    r.totalMatches = totalMatches_;
    r.filesSearched = filesSearched_;
    r.regexMatches = regexMatches_;
    r.semanticMatches = semanticMatches_;
    r.executionTimeMs = executionTimeMs_;
    r.queryInfo = queryInfo_;
    r.searchStats = searchStats_;
    r.filesWith = filesWith_;
    r.filesWithout = filesWithout_;
    r.pathsOnly = pathsOnlyResults_;
    return r;
}

// Streaming grep helper method
boost::asio::awaitable<Result<GrepResponse>> DaemonClient::streamingGrep(const GrepRequest& req) {
    // If pathsOnly or filesOnly/countOnly, we can progressively print in handler
    size_t perFileCap = 0;
    if (req.maxMatches > 0) {
        perFileCap = req.maxMatches;
    }
    auto handler =
        std::make_shared<StreamingGrepHandler>(req.pathsOnly || req.filesOnly, perFileCap);

    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        co_return result.error();
    }

    co_return handler->getResults();
}

boost::asio::awaitable<Result<void>>
DaemonClient::sendRequestStreaming(const Request& req,
                                   std::shared_ptr<ChunkedResponseHandler> handler) {
    // Capture shared_ptr to extend Impl lifetime across co_await suspension points
    auto impl = pImpl;
    if (!impl || impl->isShuttingDown()) {
        co_return Error{ErrorCode::InvalidState, "DaemonClient is shutting down"};
    }

    const Request templateReq = req;
    const bool expectsStatus = std::holds_alternative<StatusRequest>(templateReq);
    const std::string operation = std::string(getRequestName(templateReq));
    const bool allowInitRetry = requestAllowsInitializingRetry(templateReq) &&
                                impl->config_.initializingRetryBudgetMs.count() > 0;
    const auto retryDeadline =
        std::chrono::steady_clock::now() + impl->config_.initializingRetryBudgetMs;
    auto backoff = std::chrono::milliseconds{50};

    for (;;) {
        bool sawInitializing = false;
        bool forwardedToHandler = false;
        std::optional<ErrorResponse> initErrResponse;
        std::optional<Error> initRawErr;
        std::optional<ErrorResponse::RetryInfo> retryInfo;

        auto notReady = [expectsStatus, &operation, allowInitRetry, &sawInitializing,
                         &forwardedToHandler, &initRawErr, &retryInfo, handler](const Response& r) {
            const auto* status = expectsStatus ? nullptr : std::get_if<StatusResponse>(&r);
            if (!status) {
                return false;
            }
            Error err = makeNotReadyErrorFromStatus(*status, operation);
            if (allowInitRetry && !forwardedToHandler) {
                sawInitializing = true;
                initRawErr = std::move(err);
                if (status->retryAfterMs > 0) {
                    retryInfo = ErrorResponse::RetryInfo{status->retryAfterMs, "initializing"};
                }
                return true;
            }
            forwardedToHandler = true;
            handler->onError(err);
            return true;
        };

        auto onHeader = [handler, &notReady, allowInitRetry, &sawInitializing, &forwardedToHandler,
                         &initErrResponse, &retryInfo](const Response& r) {
            if (notReady(r)) {
                return;
            }
            if (allowInitRetry && !forwardedToHandler) {
                if (const auto* er = std::get_if<ErrorResponse>(&r);
                    er && isDaemonInitializingError(*er)) {
                    sawInitializing = true;
                    initErrResponse = *er;
                    retryInfo = er->retry;
                    return;
                }
            }
            forwardedToHandler = true;
            handler->onHeaderReceived(r);
        };

        auto onChunk = [handler, &notReady, &sawInitializing,
                        &forwardedToHandler](const Response& r, bool last) {
            if (sawInitializing) {
                return false;
            }
            if (notReady(r)) {
                return false;
            }
            // Log progress events and still forward them so request-specific handlers can
            // surface or collect them for CLI output.
            if (auto* ev = std::get_if<EmbeddingEvent>(&r)) {
                spdlog::info(
                    "[embed] model={} processed={}/{} success={} failure={} inserted={} phase={} "
                    "{}",
                    ev->modelName, ev->processed, ev->total, ev->success, ev->failure, ev->inserted,
                    ev->phase, ev->message);
                forwardedToHandler = true;
                return handler->onChunkReceived(r, last);
            }
            if (auto* ml = std::get_if<ModelLoadEvent>(&r)) {
                if (ml->bytesTotal > 0) {
                    spdlog::info("[model] {} {} {}/{} bytes {}", ml->modelName, ml->phase,
                                 ml->bytesLoaded, ml->bytesTotal, ml->message);
                } else {
                    spdlog::info("[model] {} {} {}", ml->modelName, ml->phase, ml->message);
                }
                (void)last;
                return true;
            }
            forwardedToHandler = true;
            return handler->onChunkReceived(r, last);
        };

        auto onError = [handler, allowInitRetry, &sawInitializing, &forwardedToHandler,
                        &initRawErr](const Error& e) {
            if (sawInitializing) {
                return;
            }
            if (allowInitRetry && !forwardedToHandler && isDaemonInitializingError(e)) {
                sawInitializing = true;
                initRawErr = e;
                return;
            }
            forwardedToHandler = true;
            handler->onError(e);
        };

        auto onComplete = [handler, &sawInitializing]() {
            if (!sawInitializing) {
                handler->onComplete();
            }
        };

        Result<void> res;
        if (impl->transport_) {
            res = co_await impl->transport_->send_request_streaming(Request{templateReq}, onHeader,
                                                                    onChunk, onError, onComplete);
        } else {
            const auto selectedSocket = selectSocketPathForRequest(impl->config_, templateReq);
            // Use request-type-aware timeout without shortening configured limits
            auto opts = impl->transportOptions_;
            opts.socketPath = selectedSocket;
            auto timeout = minimumRequestTimeoutFloor(templateReq);
            opts.requestTimeout = std::max(opts.requestTimeout, timeout);
            opts.headerTimeout = std::max(opts.headerTimeout, timeout);
            opts.bodyTimeout = std::max(opts.bodyTimeout, timeout);
            // Only disable pooling for long-running maintenance ops that might outlive connections
            if (requires_single_use_connection(templateReq)) {
                opts.poolEnabled = false;
            }
            AsioTransportAdapter adapter(opts);
            res = co_await adapter.send_request_streaming(Request{templateReq}, onHeader, onChunk,
                                                          onError, onComplete);

            if (!res && !sawInitializing && isProxySocketPath(opts.socketPath) &&
                shouldRetryViaMainSocket(res.error())) {
                const auto fallbackSocket = deriveMainSocketFromProxy(opts.socketPath);
                if (!fallbackSocket.empty()) {
                    auto retryOpts = std::move(opts);
                    retryOpts.socketPath = fallbackSocket;
                    spdlog::debug("DaemonClient: retrying streaming request on main socket {}",
                                  fallbackSocket.string());
                    AsioTransportAdapter retryAdapter(retryOpts);
                    res = co_await retryAdapter.send_request_streaming(
                        Request{templateReq}, onHeader, onChunk, onError, onComplete);
                }
            }
        }

        // After resumption, check if client was destroyed during suspension
        if (impl->isShuttingDown()) {
            co_return Error{ErrorCode::InvalidState, "DaemonClient destroyed during request"};
        }

        const bool resInitErr =
            allowInitRetry && !forwardedToHandler && !res && isDaemonInitializingError(res.error());
        if (sawInitializing || resInitErr) {
            const auto now = std::chrono::steady_clock::now();
            if (now < retryDeadline) {
                const auto remaining =
                    std::chrono::duration_cast<std::chrono::milliseconds>(retryDeadline - now);
                const auto delay = computeInitializingRetryDelay(retryInfo, backoff, remaining);
                if (delay.count() > 0) {
                    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
                    timer.expires_after(delay);
                    co_await timer.async_wait(boost::asio::use_awaitable);
                    backoff = std::min(backoff * 2, std::chrono::milliseconds{500});
                    if (impl->isShuttingDown()) {
                        co_return Error{ErrorCode::InvalidState,
                                        "DaemonClient destroyed during request"};
                    }
                    continue;
                }
            }
            // Retry budget exhausted: surface the final initializing error to the handler.
            if (initErrResponse.has_value()) {
                handler->onHeaderReceived(Response{*initErrResponse});
                if (res) {
                    handler->onComplete();
                }
            } else if (initRawErr.has_value()) {
                handler->onError(*initRawErr);
                if (res) {
                    handler->onComplete();
                }
            }
        }

        if (!res)
            co_return res.error();
        co_return Result<void>();
    }
}

// Streaming AddDocument helper: header-first then final chunk contains full response
boost::asio::awaitable<Result<AddDocumentResponse>>
DaemonClient::streamingAddDocument(const AddDocumentRequest& req) {
    struct AddDocHandler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            // In unary (non-streaming) server paths, the full AddDocumentResponse may arrive here.
            if (auto* add = std::get_if<AddDocumentResponse>(&headerResponse)) {
                // The transport can retry on a fresh connection after EOF using the same
                // handler. A valid response from that retry supersedes the prior attempt's
                // transport error.
                error.reset();
                value = *add;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
            if (auto* st = std::get_if<StatusResponse>(&headerResponse)) {
                std::string statusStr = st->overallStatus.empty()
                                            ? (st->ready ? "ready" : "initializing")
                                            : st->overallStatus;
                error = Error{ErrorCode::InvalidState,
                              std::string("Daemon not ready yet (status=") + statusStr + ")"};
                return;
            }
        }
        bool onChunkReceived(const Response& chunkResponse, bool isLastChunk) override {
            if (auto* err = std::get_if<ErrorResponse>(&chunkResponse)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* st = std::get_if<StatusResponse>(&chunkResponse)) {
                // When daemon is not ready, dispatcher returns StatusResponse instead of
                // processing the request. Surface a friendly message and stop.
                std::string statusStr = st->overallStatus.empty()
                                            ? (st->ready ? "ready" : "initializing")
                                            : st->overallStatus;
                error = Error{ErrorCode::InvalidState,
                              std::string("Daemon not ready yet (status=") + statusStr + ")"};
                return false;
            }
            if (auto* add = std::get_if<AddDocumentResponse>(&chunkResponse)) {
                if (!isLastChunk) {
                    // We expect the full response as the last chunk; ignore interim
                    return true;
                }
                error.reset();
                value = *add;
                return true;
            }
            // Ignore other chunk types
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<AddDocumentResponse> value;
    };

    static constexpr int kMaxRetries = 3;
    static constexpr std::array<int, kMaxRetries> kRetryDelaysMs = {25, 50, 100};

    auto isTransientAddError = [](const Error& err) {
        const std::string& msg = err.message;
        if (auto kindOpt = yams::daemon::parseIpcFailureKind(msg)) {
            return yams::daemon::isTransient(*kindOpt);
        }

        return (err.code == ErrorCode::NetworkError) &&
               (msg.find("Connection closed") != std::string::npos ||
                msg.find("Connection reset") != std::string::npos ||
                msg.find("ECONNRESET") != std::string::npos ||
                msg.find("EPIPE") != std::string::npos ||
                msg.find("Broken pipe") != std::string::npos ||
                msg.find("read header failed") != std::string::npos ||
                msg.find("read payload failed") != std::string::npos ||
                msg.find("Read failed") != std::string::npos);
    };

    Error lastErr{ErrorCode::InvalidData, "Missing AddDocumentResponse in stream"};

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto handler = std::make_shared<AddDocHandler>();
        auto result = co_await sendRequestStreaming(req, handler);
        if (result) {
            if (handler->error.has_value()) {
                lastErr = *handler->error;
            } else if (handler->value.has_value()) {
                co_return *handler->value;
            } else {
                lastErr = Error{ErrorCode::InvalidData, "Missing AddDocumentResponse in stream"};
            }
        } else {
            lastErr = result.error();
        }

        if (!isTransientAddError(lastErr) || attempt == (kMaxRetries - 1)) {
            co_return lastErr;
        }

        boost::asio::steady_timer t(co_await boost::asio::this_coro::executor);
        t.expires_after(std::chrono::milliseconds(kRetryDelaysMs[attempt]));
        co_await t.async_wait(boost::asio::use_awaitable);
    }

    co_return lastErr;
}

boost::asio::awaitable<Result<EmbeddingResponse>>
DaemonClient::generateEmbedding(const GenerateEmbeddingRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& r) override {
            if (auto* fin = std::get_if<EmbeddingResponse>(&r))
                value = *fin;
            if (auto* er = std::get_if<ErrorResponse>(&r))
                error = makeErrorFromResponse(*er);
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* ev = std::get_if<EmbeddingEvent>(&r)) {
                spdlog::info("[embed] model={} processed={} total={} success={} failure={} {}",
                             ev->modelName, ev->processed, ev->total, ev->success, ev->failure,
                             ev->message);
                (void)isLast;
                return true;
            }
            if (auto* er = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*er);
                return false;
            }
            if (auto* fin = std::get_if<EmbeddingResponse>(&r)) {
                if (isLast)
                    value = *fin;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        std::optional<Error> error;
        std::optional<EmbeddingResponse> value;
    };
    auto h = std::make_shared<Handler>();
    spdlog::info("DaemonClient::generateEmbedding sending request model='{}'", req.modelName);
    auto r = co_await sendRequestStreaming(req, h);
    spdlog::info("DaemonClient::generateEmbedding sendRequestStreaming done ok={} error?{}",
                 r.has_value(), r ? 0 : 1);
    if (!r)
        co_return r.error();
    if (h->error.has_value())
        co_return *h->error;
    if (h->value.has_value())
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing EmbeddingResponse in stream"};
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::generateBatchEmbeddings(const BatchEmbeddingRequest& req) {
    // Route through streaming path even for batch for progress events
    co_return co_await streamingBatchEmbeddings(req);
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::streamingBatchEmbeddings(const BatchEmbeddingRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        Handler() {}
        void onHeaderReceived(const Response& headerResponse) override {
            // Support unary (non-chunked) server responses: final may arrive as header
            if (auto* fin = std::get_if<BatchEmbeddingResponse>(&headerResponse)) {
                // Treat as final; no partials were sent
                value = *fin;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                // Progress only; continue
                (void)e;
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<BatchEmbeddingResponse>(&r)) {
                if (!isLast) {
                    // Partial chunk – accumulate embeddings client-side
                    if (fin->dimensions > 0 && dim == 0)
                        dim = fin->dimensions;
                    if (!value)
                        value = BatchEmbeddingResponse{};
                    if (value->dimensions == 0 && fin->dimensions > 0)
                        value->dimensions = fin->dimensions;
                    value->embeddings.reserve(value->embeddings.size() + fin->embeddings.size());
                    for (auto& v : fin->embeddings)
                        value->embeddings.push_back(std::move(v));
                    value->successCount += fin->embeddings.size();
                    return true;
                }
                // Last chunk – may be summary only; ensure value is set
                if (!value)
                    value = *fin; // fallback if server sent full final
                else {
                    value->modelUsed = fin->modelUsed;
                    if (value->dimensions == 0)
                        value->dimensions = fin->dimensions;
                }
                return true;
            }
            if (auto* init = std::get_if<GetInitResponse>(&r)) {
                // Store handle to download after stream completes
                initResp = *init;
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<BatchEmbeddingResponse> value;
        size_t dim{0};
        std::optional<GetInitResponse> initResp;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->value.has_value())
        co_return *handler->value;
    if (handler->initResp.has_value()) {
        // Download to memory, reconstruct BatchEmbeddingResponse
        const auto& ir = *handler->initResp;
        // Fetch bytes
        std::string data;
        data.reserve(static_cast<size_t>(ir.totalSize));
        uint64_t remaining = ir.totalSize;
        uint64_t offset = 0;
        const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : 256 * 1024;
        while (remaining > 0) {
            GetChunkRequest creq{ir.transferId, offset,
                                 static_cast<uint32_t>(std::min<uint64_t>(remaining, step))};
            Request chunk_req{creq};
            auto cres = co_await sendRequest(std::move(chunk_req));
            if (!cres)
                co_return cres.error();
            auto* chunk = std::get_if<GetChunkResponse>(&cres.value());
            if (!chunk)
                co_return Error{ErrorCode::InvalidData, "Invalid chunk response"};
            if (!chunk->data.empty())
                data.append(chunk->data);
            const uint64_t wrote = chunk->data.size();
            if (wrote == 0 && chunk->bytesRemaining == remaining)
                break;
            offset += wrote;
            remaining = chunk->bytesRemaining;
        }
        if (ir.transferId != 0) {
            GetEndRequest ereq{ir.transferId};
            Request end_req{ereq};
            (void)co_await sendRequest(std::move(end_req));
        }
        // Parse metadata
        size_t dim = 0, count = 0;
        try {
            auto it = ir.metadata.find("dim");
            if (it != ir.metadata.end())
                dim = static_cast<size_t>(std::stoul(it->second));
            it = ir.metadata.find("count");
            if (it != ir.metadata.end())
                count = static_cast<size_t>(std::stoul(it->second));
        } catch (const std::exception& e) {
            spdlog::debug("streamingBatchEmbeddings: failed to parse metadata: {}", e.what());
            dim = 0;
            count = 0;
        }
        if (dim == 0 || count == 0)
            co_return Error{ErrorCode::InvalidData, "Missing embedding metadata"};
        // Reconstruct embeddings from little-endian f32
        const size_t bytes_needed = dim * count * sizeof(float);
        if (data.size() < bytes_needed)
            co_return Error{ErrorCode::InvalidData, "Downloaded size mismatch"};
        BatchEmbeddingResponse out;
        out.dimensions = dim;
        if (auto it = ir.metadata.find("model"); it != ir.metadata.end()) {
            out.modelUsed.append(it->second);
        }
        out.processingTimeMs = 0;
        out.successCount = count;
        out.failureCount = 0;
        out.embeddings.resize(count);
        const char* ptr = data.data();
        for (size_t i = 0; i < count; ++i) {
            out.embeddings[i].resize(dim);
            std::memcpy(out.embeddings[i].data(), ptr + i * dim * sizeof(float),
                        dim * sizeof(float));
        }
        co_return out;
    }
    co_return Error{ErrorCode::InvalidData, "Missing BatchEmbeddingResponse or handle in stream"};
}

boost::asio::awaitable<Result<EmbedDocumentsResponse>>
DaemonClient::streamingEmbedDocuments(const EmbedDocumentsRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            // Support unary (non-chunked) server responses: final may arrive as header
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&headerResponse)) {
                value = *fin;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                try {
                    std::cout << "[embed] model=" << e->modelName;
                    if (e->total > 0) {
                        std::cout << " " << e->processed << "/" << e->total;
                    }
                    std::cout << " phase=" << e->phase;
                    if (e->phase == "completed" || e->success > 0 || e->failure > 0 ||
                        e->inserted > 0) {
                        std::cout << " success=" << e->success << " failure=" << e->failure
                                  << " inserted=" << e->inserted;
                    }
                    if (!e->message.empty()) {
                        std::cout << " " << e->message;
                    }
                    std::cout << "\n";
                    std::cout.flush();
                } catch (const std::exception& ex) {
                    spdlog::debug("streamingEmbedDocuments: progress output failed: {}", ex.what());
                }
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&r)) {
                if (!isLast)
                    return true;
                value = *fin;
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<EmbedDocumentsResponse> value;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->value.has_value())
        co_return *handler->value;
    co_return Error{ErrorCode::InvalidData, "Missing EmbedDocumentsResponse in stream"};
}

boost::asio::awaitable<Result<std::vector<EmbeddingEvent>>>
DaemonClient::callEvents(const EmbedDocumentsRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
            }
        }
        bool onChunkReceived(const Response& r, bool /*isLast*/) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                try {
                    events.push_back(*e);
                } catch (const std::exception& ex) {
                    spdlog::debug("callEvents: failed to push event: {}", ex.what());
                }
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&r)) {
                (void)fin; // final stats are implied by events; keep API lean
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::vector<EmbeddingEvent> events;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    co_return handler->events;
}

boost::asio::awaitable<Result<RepairResponse>>
DaemonClient::callRepair(const RepairRequest& req, std::function<void(const RepairEvent&)> onEvent,
                         std::function<void()> onActivity) {
    struct Handler : public ChunkedResponseHandler {
        explicit Handler(std::function<void(const RepairEvent&)> cb, std::function<void()> activity)
            : onEvent_(std::move(cb)), onActivity_(std::move(activity)) {}
        void onHeaderReceived(const Response& headerResponse) override {
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
            }
        }
        bool onChunkReceived(const Response& r, bool /*isLast*/) override {
            if (onActivity_)
                onActivity_();
            if (auto* ev = std::get_if<RepairEvent>(&r)) {
                if (onEvent_)
                    onEvent_(*ev);
                return true;
            }
            if (auto* fin = std::get_if<RepairResponse>(&r)) {
                finalResponse = *fin;
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::function<void(const RepairEvent&)> onEvent_;
        std::function<void()> onActivity_;
        std::optional<Error> error;
        std::optional<RepairResponse> finalResponse;
    };

    auto handler = std::make_shared<Handler>(std::move(onEvent), std::move(onActivity));
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->finalResponse.has_value())
        co_return *handler->finalResponse;
    // If no final response was captured, synthesize an empty one
    RepairResponse empty;
    empty.success = true;
    co_return empty;
}

boost::asio::awaitable<Result<ModelLoadResponse>>
DaemonClient::loadModel(const LoadModelRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& r) override {
            if (auto* fin = std::get_if<ModelLoadResponse>(&r))
                value = *fin;
            if (auto* er = std::get_if<ErrorResponse>(&r))
                error = makeErrorFromResponse(*er);
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* ev = std::get_if<ModelLoadEvent>(&r)) {
                if (ev->bytesTotal > 0) {
                    spdlog::info("[model] {} {} {}/{} bytes {}", ev->modelName, ev->phase,
                                 ev->bytesLoaded, ev->bytesTotal, ev->message);
                } else {
                    spdlog::info("[model] {} {} {}", ev->modelName, ev->phase, ev->message);
                }
                (void)isLast;
                return true;
            }
            if (auto* er = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*er);
                return false;
            }
            if (auto* fin = std::get_if<ModelLoadResponse>(&r)) {
                if (isLast)
                    value = *fin;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        std::optional<Error> error;
        std::optional<ModelLoadResponse> value;
    };
    auto h = std::make_shared<Handler>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->error.has_value())
        co_return *h->error;
    if (h->value.has_value())
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing ModelLoadResponse in stream"};
}

boost::asio::awaitable<Result<SuccessResponse>>
DaemonClient::unloadModel(const UnloadModelRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<SuccessResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing SuccessResponse in stream"};
}

boost::asio::awaitable<Result<ModelStatusResponse>>
DaemonClient::getModelStatus(const ModelStatusRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<ModelStatusResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing ModelStatusResponse in stream"};
}

boost::asio::awaitable<Result<GetStatsResponse>>
DaemonClient::getStats(const GetStatsRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<GetStatsResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing GetStatsResponse in stream"};
}

boost::asio::awaitable<Result<UpdateDocumentResponse>>
DaemonClient::updateDocument(const UpdateDocumentRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<UpdateDocumentResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing UpdateDocumentResponse in stream"};
}

std::filesystem::path DaemonClient::resolveSocketPathConfigFirst() {
    return yams::daemon::socket_utils::resolve_socket_path_config_first();
}

bool DaemonClient::isDaemonRunning(const std::filesystem::path& socketPath) {
    std::optional<std::filesystem::path> resolvedPath;
    const std::filesystem::path* path = &socketPath;
    if (socketPath.empty()) {
        resolvedPath = resolveSocketPathConfigFirst();
        path = &*resolvedPath;
    }
    // Lightweight readiness probe using real Ping via Asio transport
    if (pingDaemonSync(*path)) {
        return true;
    }

    if (socketPath.empty()) {
        if (auto liveSocket = client::discoverLiveDaemonSocket(*path);
            liveSocket && !liveSocket->empty() && *liveSocket != *path) {
            return pingDaemonSync(*liveSocket);
        }
    }

    return false;
}

Result<void> DaemonClient::startDaemon(const ClientConfig& config) {
    spdlog::info("Starting YAMS daemon...");

    yams::config::RuntimePathOverrides pathOverrides;
    if (!config.dataDir.empty()) {
        pathOverrides.dataDir = config.dataDir;
    }
    if (!config.socketPath.empty()) {
        pathOverrides.socketPath = config.socketPath;
    }
    if (!config.pidFile.empty()) {
        pathOverrides.pidFile = config.pidFile;
    }
    if (!config.configPath.empty()) {
        pathOverrides.configFile = config.configPath;
    }
    auto runtimePaths = yams::config::resolve_runtime_paths(pathOverrides);
    if (!runtimePaths) {
        return runtimePaths.error();
    }
    const auto& paths = runtimePaths.value();
    const auto socketPath = paths.socketPath.value;
    const auto dataDir = paths.dataDir.value;
    const auto pidFile = paths.pidFile.value;
    const auto configPath = paths.configFile.value;

    // Prefer the packaged systemd user unit when it would run exactly this daemon (same
    // socket, data dir and config, default binary): systemd then owns the process, and a
    // later login does not race a CLI-spawned copy for the socket.
    if (config.daemonBinary.empty() && !yams::config::getenv_nonempty("YAMS_DAEMON_BIN")) {
        if (auto defaults = yams::config::resolve_runtime_paths();
            defaults && client::userUnitMatchesPaths(defaults.value()) &&
            defaults.value().socketPath.value == socketPath &&
            defaults.value().dataDir.value == dataDir &&
            defaults.value().configFile.value == configPath &&
            client::queryUserUnit() == client::UserUnitState::Inactive &&
            client::runUserUnit("start")) {
            spdlog::info("Started the yams-daemon systemd user unit");
            return Result<void>();
        }
    }

    // Copy deployment overrides before fork/CreateProcess. Explicit typed launch fields outrank
    // compatibility environment values, and the child receives all policy as CLI arguments.
    const std::optional<std::string> daemonBinOverride =
        !config.daemonBinary.empty() ? std::optional<std::string>{config.daemonBinary.string()}
                                     : yams::config::getenv_nonempty("YAMS_DAEMON_BIN");
    const std::optional<std::string> logLevelOverride =
        !config.logLevel.empty() ? std::optional<std::string>{config.logLevel}
                                 : yams::config::getenv_nonempty("YAMS_LOG_LEVEL");

#ifdef _WIN32
    // Windows implementation using CreateProcess

    // Find yams-daemon.exe
    std::filesystem::path exePath;
    if (daemonBinOverride) {
        exePath = *daemonBinOverride;
    } else {
        // Auto-detect relative to this process path
        wchar_t selfPath[MAX_PATH];
        DWORD len = GetModuleFileNameW(nullptr, selfPath, MAX_PATH);
        if (len > 0 && len < MAX_PATH) {
            std::filesystem::path selfExe(selfPath);
            auto cliDir = selfExe.parent_path();
            // Common build-tree locations
            std::vector<std::filesystem::path> candidates = {
                cliDir / "yams-daemon.exe",
                cliDir.parent_path() / "yams-daemon.exe",
                cliDir.parent_path() / "daemon" / "yams-daemon.exe",
                cliDir.parent_path().parent_path() / "daemon" / "yams-daemon.exe",
                cliDir.parent_path().parent_path() / "yams-daemon.exe",
                cliDir.parent_path().parent_path() / "src" / "daemon" / "yams-daemon.exe"};
            for (const auto& p : candidates) {
                if (std::filesystem::exists(p)) {
                    exePath = p;
                    break;
                }
            }
        }
        if (exePath.empty()) {
            // Fall back to searching PATH
            exePath = "yams-daemon.exe";
        }
    }

    // Build command line
    std::wstring cmdLine = L"\"" + exePath.wstring() + L"\"";
    cmdLine += L" --socket \"" + socketPath.wstring() + L"\"";
    if (!pidFile.empty()) {
        cmdLine += L" --pid-file \"" + pidFile.wstring() + L"\"";
    }

    if (!configPath.empty() && std::filesystem::exists(configPath)) {
        cmdLine += L" --config \"" + configPath.wstring() + L"\"";
    }
    if (logLevelOverride) {
        const std::wstring logLevel(logLevelOverride->begin(), logLevelOverride->end());
        cmdLine += L" --log-level " + logLevel;
    }
    if (!config.logFile.empty()) {
        cmdLine += L" --log-file \"" + config.logFile.wstring() + L"\"";
    }
    if (!dataDir.empty()) {
        cmdLine += L" --data-dir \"" + dataDir.wstring() + L"\"";
    }

    // Create process with DETACHED_PROCESS flag so it doesn't share console
    STARTUPINFOW si = {};
    si.cb = sizeof(si);
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = INVALID_HANDLE_VALUE;
    si.hStdOutput = INVALID_HANDLE_VALUE;
    si.hStdError = INVALID_HANDLE_VALUE;

    PROCESS_INFORMATION pi = {};

    // cmdLine must be mutable for CreateProcessW
    std::vector<wchar_t> cmdLineBuf(cmdLine.begin(), cmdLine.end());
    cmdLineBuf.push_back(L'\0');

    BOOL success = CreateProcessW(
        nullptr,           // lpApplicationName - use cmdLine instead
        cmdLineBuf.data(), // lpCommandLine
        nullptr,           // lpProcessAttributes
        nullptr,           // lpThreadAttributes
        FALSE,             // bInheritHandles
        DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW, // dwCreationFlags
        nullptr,                                                        // lpEnvironment - inherit
        nullptr, // lpCurrentDirectory - inherit
        &si,     // lpStartupInfo
        &pi      // lpProcessInformation
    );

    if (!success) {
        DWORD err = GetLastError();
        return Error{ErrorCode::InternalError,
                     "Failed to start daemon: CreateProcess error " + std::to_string(err)};
    }

    // The daemon does not detach on Windows, so there is no launcher status to wait for.
    // Its start-up checks (locks, socket) run in the first moments; a process that has
    // already exited by then never came up.
    DWORD exitCode = STILL_ACTIVE;
    const bool exitedEarly = WaitForSingleObject(pi.hProcess, 750) == WAIT_OBJECT_0 &&
                             GetExitCodeProcess(pi.hProcess, &exitCode) != 0;
    CloseHandle(pi.hProcess);
    CloseHandle(pi.hThread);
    if (exitedEarly) {
        return Error{ErrorCode::InternalError, "Daemon exited during start-up (status " +
                                                   std::to_string(exitCode) +
                                                   "); see the daemon log"};
    }

    spdlog::info("Daemon process spawned (PID: {}), client will now poll for readiness",
                 pi.dwProcessId);
    return Result<void>();

#else
    // Unix implementation using fork/exec

    // Resolve executable and build all argv storage before fork. The child path must use only
    // async-signal-safe functions until exec because the client may already have worker threads.
    std::string exePath;
    if (daemonBinOverride) {
        exePath = *daemonBinOverride;
    } else {
        std::filesystem::path selfExe;
#if defined(__APPLE__)
        char buffer[1024]{};
        uint32_t size = sizeof(buffer);
        if (_NSGetExecutablePath(buffer, &size) == 0) {
            std::error_code ec;
            auto can = std::filesystem::canonical(buffer, ec);
            selfExe = ec ? std::filesystem::path(buffer) : can;
        }
#else
        char buffer[4096]{};
        const ssize_t length = ::readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
        if (length > 0) {
            buffer[length] = '\0';
            selfExe = std::filesystem::path(buffer);
        }
#endif
        if (!selfExe.empty()) {
            const auto cliDir = selfExe.parent_path();
            const std::vector<std::filesystem::path> candidates = {
                cliDir / "yams-daemon",
                cliDir.parent_path() / "yams-daemon",
                cliDir.parent_path() / "daemon" / "yams-daemon",
                cliDir.parent_path().parent_path() / "daemon" / "yams-daemon",
                cliDir.parent_path().parent_path() / "yams-daemon",
                cliDir.parent_path().parent_path() / "src" / "daemon" / "yams-daemon"};
            for (const auto& candidate : candidates) {
                if (std::filesystem::exists(candidate)) {
                    exePath = candidate.string();
                    break;
                }
            }
        }
        if (exePath.empty()) {
            exePath = "yams-daemon";
        }
    }

    std::vector<std::string> ownedArgs;
    ownedArgs.reserve(13);
    ownedArgs.push_back(exePath);
    ownedArgs.push_back("--socket");
    ownedArgs.push_back(socketPath.string());
    if (!pidFile.empty()) {
        ownedArgs.push_back("--pid-file");
        ownedArgs.push_back(pidFile.string());
    }
    if (!configPath.empty() && std::filesystem::exists(configPath)) {
        ownedArgs.push_back("--config");
        ownedArgs.push_back(configPath.string());
    }
    if (logLevelOverride) {
        ownedArgs.push_back("--log-level");
        ownedArgs.push_back(*logLevelOverride);
    }
    if (!dataDir.empty()) {
        ownedArgs.push_back("--data-dir");
        ownedArgs.push_back(dataDir.string());
    }
    if (!config.logFile.empty()) {
        ownedArgs.push_back("--log-file");
        ownedArgs.push_back(config.logFile.string());
    }
    std::vector<char*> args;
    args.reserve(ownedArgs.size() + 1);
    for (auto& arg : ownedArgs) {
        args.push_back(arg.data());
    }
    args.push_back(nullptr);

    const pid_t pid = ::fork();
    if (pid < 0) {
        const std::error_code forkError(errno, std::generic_category());
        return Error{ErrorCode::InternalError, "Failed to fork: " + forkError.message()};
    }
    if (pid == 0) {
        const int devnull = ::open("/dev/null", O_RDWR);
        if (devnull >= 0) {
            (void)::dup2(devnull, STDIN_FILENO);
            (void)::dup2(devnull, STDOUT_FILENO);
            (void)::dup2(devnull, STDERR_FILENO);
            if (devnull > STDERR_FILENO) {
                (void)::close(devnull);
            }
        }
        ::execvp(args[0], args.data());
        ::_exit(127);
    }

    // The launched process detaches the daemon and exits with the daemon's start result
    // (0 once it holds its locks and socket). Wait for that verdict so a daemon that never
    // came up is an error here, not a later "connection refused".
    const auto verdictDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    int status = 0;
    bool exited = false;
    bool unreapable = false;
    while (!exited && !unreapable) {
        const pid_t reaped = ::waitpid(pid, &status, WNOHANG);
        if (reaped == pid) {
            exited = true;
        } else if (reaped < 0 && errno != EINTR) {
            // The host process ignores SIGCHLD, so the kernel reaped the launcher and its
            // status is gone. The caller's readiness poll is then the only evidence.
            unreapable = true;
        } else if (std::chrono::steady_clock::now() >= verdictDeadline) {
            return Error{ErrorCode::Timeout,
                         "Daemon did not report a start result within 30s; see the daemon log"};
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    if (exited) {
        if (WIFEXITED(status) && WEXITSTATUS(status) == 127) {
            return Error{ErrorCode::NotFound, "Daemon binary could not be executed: " + exePath};
        }
        if (WIFEXITED(status) && WEXITSTATUS(status) != 0) {
            return Error{ErrorCode::InternalError, "Daemon exited during start-up (status " +
                                                       std::to_string(WEXITSTATUS(status)) +
                                                       "); see the daemon log"};
        }
        if (WIFSIGNALED(status)) {
            return Error{ErrorCode::InternalError, "Daemon exited during start-up (signal " +
                                                       std::to_string(WTERMSIG(status)) +
                                                       "); see the daemon log"};
        }
    } else {
        spdlog::warn("Daemon launcher status is unavailable (SIGCHLD ignored); start result "
                     "unknown");
    }

    spdlog::info("Daemon process spawned, client will now poll for readiness");
    return Result<void>();
#endif
}

void DaemonClient::setStreamingEnabled(bool enabled) {
    if (pImpl) {
        pImpl->config_.enableChunkedResponses = enabled;
    }
}

boost::asio::awaitable<Result<DeleteResponse>> DaemonClient::remove(const DeleteRequest& req) {
    co_return co_await call<DeleteRequest>(req);
}

boost::asio::awaitable<Result<DeleteResponse>>
DaemonClient::unlinkPath(const UnlinkPathRequest& req) {
    co_return co_await call<UnlinkPathRequest>(req);
}

boost::asio::awaitable<Result<GetInitResponse>> DaemonClient::getInit(const GetInitRequest& req) {
    return call<GetInitRequest>(req);
}

boost::asio::awaitable<Result<GetChunkResponse>>
DaemonClient::getChunk(const GetChunkRequest& req) {
    return call<GetChunkRequest>(req);
}

boost::asio::awaitable<Result<SuccessResponse>> DaemonClient::getEnd(const GetEndRequest& req) {
    return call<GetEndRequest>(req);
}

boost::asio::awaitable<Result<ListSnapshotsResponse>>
DaemonClient::listSnapshots(const ListSnapshotsRequest& req) {
    return call<ListSnapshotsRequest>(req);
}

boost::asio::awaitable<Result<RestoreSnapshotResponse>>
DaemonClient::restoreSnapshot(const RestoreSnapshotRequest& req) {
    return call<RestoreSnapshotRequest>(req);
}

boost::asio::awaitable<Result<GraphRepairResponse>>
DaemonClient::graphRepair(const GraphRepairRequest& req) {
    return call<GraphRepairRequest>(req);
}

boost::asio::awaitable<Result<GraphValidateResponse>>
DaemonClient::graphValidate(const GraphValidateRequest& req) {
    return call<GraphValidateRequest>(req);
}

boost::asio::awaitable<Result<DownloadResponse>>
DaemonClient::downloadStatus(const DownloadStatusRequest& req) {
    return call<DownloadStatusRequest>(req);
}

boost::asio::awaitable<Result<DownloadResponse>>
DaemonClient::cancelDownloadJob(const CancelDownloadJobRequest& req) {
    return call<CancelDownloadJobRequest>(req);
}

boost::asio::awaitable<Result<ListDownloadJobsResponse>>
DaemonClient::listDownloadJobs(const ListDownloadJobsRequest& req) {
    return call<ListDownloadJobsRequest>(req);
}

boost::asio::awaitable<Result<PrepareSessionResponse>>
DaemonClient::prepareSession(const PrepareSessionRequest& req) {
    return call<PrepareSessionRequest>(req);
}

boost::asio::awaitable<Result<CatResponse>> DaemonClient::cat(const CatRequest& req) {
    return call<CatRequest>(req);
}

boost::asio::awaitable<Result<EmbedDocumentsResponse>>
DaemonClient::call(const EmbedDocumentsRequest& req) {
    co_return co_await streamingEmbedDocuments(req);
}

boost::asio::awaitable<Result<void>> DaemonClient::getToStdout(const GetInitRequest& req) {
    if (auto c = co_await connect(); !c)
        co_return c.error();
    auto init = co_await call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly) {
        co_return Result<void>();
    }
    uint64_t remaining = ir.totalSize;
    if (req.maxBytes > 0 && req.maxBytes < remaining)
        remaining = req.maxBytes;
    uint64_t offset = 0;
    const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : req.chunkSize;
    while (remaining > 0) {
        uint32_t ask = static_cast<uint32_t>(std::min<uint64_t>(remaining, step));
        GetChunkRequest creq{ir.transferId, offset, ask};
        auto cres = co_await call<GetChunkRequest>(creq);
        if (!cres)
            co_return cres.error();
        auto& chunk = cres.value();
        if (!chunk.data.empty()) {
            std::cout.write(chunk.data.data(), static_cast<std::streamsize>(chunk.data.size()));
        }
        uint64_t wrote = chunk.data.size();
        if (wrote == 0 && chunk.bytesRemaining == remaining)
            break;
        offset += wrote;
        if (remaining >= wrote)
            remaining -= wrote;
        else
            remaining = 0;
        if (chunk.bytesRemaining < remaining)
            remaining = chunk.bytesRemaining;
    }
    if (ir.transferId != 0) {
        GetEndRequest ereq{ir.transferId};
        (void)co_await call<GetEndRequest>(ereq);
    }
    if (config_.singleUseConnections) {
        disconnect();
    }
    co_return Result<void>();
}

boost::asio::awaitable<Result<void>>
DaemonClient::getToFile(const GetInitRequest& req, const std::filesystem::path& outputPath) {
    if (auto c = co_await connect(); !c)
        co_return c.error();
    auto init = co_await call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly) {
        co_return Result<void>();
    }
    std::ofstream out(outputPath, std::ios::binary);
    if (!out)
        co_return Error{ErrorCode::WriteError, "Failed to open output path"};
    uint64_t remaining = ir.totalSize;
    if (req.maxBytes > 0 && req.maxBytes < remaining)
        remaining = req.maxBytes;
    uint64_t offset = 0;
    const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : req.chunkSize;
    while (remaining > 0) {
        uint32_t ask = static_cast<uint32_t>(std::min<uint64_t>(remaining, step));
        GetChunkRequest creq{ir.transferId, offset, ask};
        auto cres = co_await call<GetChunkRequest>(creq);
        if (!cres)
            co_return cres.error();
        auto& chunk = cres.value();
        if (!chunk.data.empty()) {
            out.write(chunk.data.data(), static_cast<std::streamsize>(chunk.data.size()));
        }
        uint64_t wrote = chunk.data.size();
        if (wrote == 0 && chunk.bytesRemaining == remaining)
            break;
        offset += wrote;
        if (remaining >= wrote)
            remaining -= wrote;
        else
            remaining = 0;
        if (chunk.bytesRemaining < remaining)
            remaining = chunk.bytesRemaining;
    }
    out.close();
    if (ir.transferId != 0) {
        GetEndRequest ereq{ir.transferId};
        (void)co_await call<GetEndRequest>(ereq);
    }
    if (config_.singleUseConnections) {
        disconnect();
    }
    co_return Result<void>();
}

} // namespace yams::daemon
