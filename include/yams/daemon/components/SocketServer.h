#pragma once

// pi-lens-ignore: fatal error
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/strand.hpp>
#include <yams/core/thread_annotations.h>
#include <yams/core/types.h>
#include <yams/daemon/components/AdmissionPolicy.h>
#include <yams/daemon/components/test_hooks.h>
#include <yams/daemon/ipc/request_handler.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <vector>
#include <yams/compat/thread_stop_compat.h>

namespace yams::daemon {

// Forward declarations
class RequestDispatcher;
class IOCoordinator;
class WorkCoordinator;
struct StateComponent;

/**
 * Modernized socket server using native Boost.ASIO
 *
 * This implementation directly uses Boost.ASIO's local::stream_protocol
 * for Unix domain sockets, eliminating unnecessary abstraction layers.
 */
class SocketServer {
public:
    struct Config {
        std::filesystem::path socketPath;
        size_t maxConnections = 1024;
        std::chrono::milliseconds connectionTimeout{2000};
        std::chrono::milliseconds acceptBackoffMs{100};
        std::chrono::seconds maxConnectionLifetime{300}; // 5 minutes absolute limit

        // Proxy socket for multiplexed CLI connections (empty = disabled)
        std::filesystem::path proxySocketPath;
        size_t proxyMaxConnections = 512;
    };

    SocketServer(const Config& config, IOCoordinator* ioCoordinator, WorkCoordinator* coordinator,
                 RequestDispatcher* dispatcher, StateComponent* state);
    ~SocketServer();

    // Lifecycle
    Result<void> start();
    Result<void> stop();
    bool isRunning() const { return running_.load(); }

    void setWriterBudget(std::size_t bytes);

    // Metrics
    size_t activeConnections() const { return activeConnections_.load(); }
    uint64_t totalConnections() const { return totalConnections_.load(); }

    // Proxy metrics
    size_t proxyActiveConnections() const { return proxyActiveConnections_.load(); }
    std::filesystem::path proxySocketPath() const {
        std::lock_guard<std::mutex> lk(socketPathsMutex_);
        return proxySocketPath_;
    }

    // Compute age of oldest active connection (in seconds); 0 if no connections
    uint64_t oldestConnectionAgeSeconds() const;

    // -------- Dynamic connection slot sizing (PBI-085) --------
    // Resize the connection slot semaphore. Grows immediately, shrinks gracefully via debt
    // tracking. Returns true if resize succeeded (or was a no-op), false on error.
    bool resizeConnectionSlots(size_t newSize);

    // Check slot utilization: activeConnections / slotLimit (0.0 to 1.0+ if overcommitted)
    double getSlotUtilization() const;

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    // Test hooks: keep socket admission accounting observable without needing a live daemon.
    YAMS_DAEMON_TEST_HOOK void testing_setConnectionCounts(size_t mainActive, size_t proxyActive);
    YAMS_DAEMON_TEST_HOOK bool testing_mainSocketEmergencyGuardRejects() const;
    YAMS_DAEMON_TEST_HOOK SocketAdmissionVerdict
    testing_mainSocketAdmissionVerdict(const Request& request) const;
#endif

private:
    // Async operations
    boost::asio::awaitable<void> accept_loop(bool isProxy = false);
    struct TrackedSocket {
        std::shared_ptr<boost::asio::local::stream_protocol::socket> socket;
        boost::asio::any_io_executor executor;
        // Use atomic to prevent data races when accessing creation time from multiple threads
        // Store as nanoseconds since steady_clock epoch for thread-safety
        std::atomic<int64_t> created_at_ns{0}; // Connection creation time in nanoseconds
        std::atomic<int64_t> last_activity_at_ns{0};

        // Helper to get creation time as time_point (thread-safe read)
        std::chrono::steady_clock::time_point created_at() const {
            return std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(created_at_ns.load(std::memory_order_acquire)));
        }

        // Helper to set creation time (thread-safe write)
        void set_created_at(std::chrono::steady_clock::time_point tp) {
            created_at_ns.store(
                std::chrono::duration_cast<std::chrono::nanoseconds>(tp.time_since_epoch()).count(),
                std::memory_order_release);
        }

        std::chrono::steady_clock::time_point last_activity_at() const {
            const auto raw = last_activity_at_ns.load(std::memory_order_acquire);
            if (raw == 0) {
                return created_at();
            }
            return std::chrono::steady_clock::time_point(std::chrono::nanoseconds(raw));
        }

        void touch_activity() {
            last_activity_at_ns.store(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::steady_clock::now().time_since_epoch())
                                          .count(),
                                      std::memory_order_release);
        }
    };

    struct AcceptLoopState {
        mutable std::mutex mutex;
        std::condition_variable cv;
        bool done{true};
        std::exception_ptr error;
    };

    boost::asio::awaitable<void> handle_connection(std::shared_ptr<TrackedSocket> tracked_socket,
                                                   uint64_t conn_token, bool isProxy = false);

    // Register active socket for deterministic shutdown (RAII pattern)
    void register_socket(std::shared_ptr<TrackedSocket> tracked_socket);

    // Configuration
    Config config_;
    IOCoordinator* ioCoordinator_{nullptr};
    WorkCoordinator* coordinator_;
    RequestDispatcher* dispatcher_;
    StateComponent* state_;
    mutable std::mutex dispatcherMutex_;

    // Boost.ASIO components (use IOCoordinator's io_context). All acceptor operations run on
    // one strand because basic_socket_acceptor is not safe for concurrent shared-object access.
    std::optional<boost::asio::strand<boost::asio::io_context::executor_type>> acceptorStrand_;
    std::unique_ptr<boost::asio::local::stream_protocol::acceptor> acceptor_;
    std::shared_ptr<AcceptLoopState> acceptLoopState_;

    // Proxy acceptor (second listen socket for multiplexed CLI connections)
    std::unique_ptr<boost::asio::local::stream_protocol::acceptor> proxyAcceptor_;
    std::shared_ptr<AcceptLoopState> proxyAcceptLoopState_;
    std::atomic<size_t> proxyActiveConnections_{0};
    // actualSocketPath_ and proxySocketPath_ are read from other threads (e.g. DaemonMetrics)
    // while being mutated during start/stop/rebuild.
    mutable std::mutex socketPathsMutex_;
    std::filesystem::path proxySocketPath_ YAMS_GUARDED_BY(socketPathsMutex_);

    // Socket tracking
    std::filesystem::path actualSocketPath_ YAMS_GUARDED_BY(socketPathsMutex_);

    // Connection metrics
    std::atomic<size_t> activeConnections_{0};
    std::atomic<size_t> mainActiveConnections_{0};
    std::atomic<uint64_t> totalConnections_{0};
    std::atomic<uint64_t> connectionToken_{0};
    std::atomic<uint64_t> forcedCloseCount_{0}; // Connections closed due to lifetime exceeded

    mutable std::mutex shutdownMutex_;
    std::condition_variable shutdownCv_;

    std::shared_ptr<std::atomic<std::size_t>> writerBudget_;

    // Lifecycle state
    mutable std::mutex lifecycleMutex_;
    std::atomic<bool> running_{false};
    std::atomic<bool> stopping_{false};

    // Stop token source for canceling active connections during shutdown
    yams::compat::stop_source stop_source_;

    // Track active connections for deterministic shutdown
    mutable std::mutex activeSocketsMutex_;
    std::vector<std::weak_ptr<TrackedSocket>> activeSockets_ YAMS_GUARDED_BY(activeSocketsMutex_);

    // Shared with in-flight connection handlers, which may outlive stop().
    std::shared_ptr<std::counting_semaphore<>> connectionSlots_;
    std::shared_ptr<std::counting_semaphore<>> proxyConnectionSlots_;

    // Dynamic sizing state (PBI-085)
    std::atomic<size_t> slotLimit_{0};   // Current slot limit (tracked for resize decisions)
    std::atomic<int32_t> shrinkDebt_{0}; // Deficit when shrinking below active connections

    size_t mainActiveConnectionCount() const;
    size_t connectionSlotsFreeForLimit(size_t limit) const;
    bool mainSocketEmergencyGuardRejects() const;
    void closeAcceptedSocket(boost::asio::local::stream_protocol::socket& socket) const;
    boost::asio::awaitable<void> backoffAfterReject(std::chrono::milliseconds delay) const;
    boost::asio::awaitable<void>
    rejectProxyAcceptForNoSlots(boost::asio::local::stream_protocol::socket& socket,
                                std::string_view loopLabel, bool trace,
                                uint32_t rejectStreak) const;
    boost::asio::awaitable<void>
    rejectMainAcceptForEmergencyGuard(boost::asio::local::stream_protocol::socket& socket,
                                      std::string_view loopLabel) const;
    size_t recordAcceptedConnection(bool isProxy);
    size_t releaseActiveConnection(bool isProxy);
    void publishConnectionStats(size_t currentActiveConnections,
                                std::optional<size_t> slotLimitOverride = std::nullopt) const;
    SocketAdmissionVerdict evaluateRequestAdmission(const Request& request, bool isProxy) const;
    void ensureWriterBudget();
    RequestDispatcher* currentDispatcher() const;
    RequestHandler::Config makeHandlerConfig(bool isProxy, RequestDispatcher* dispatcher) const;
    void execute_on_io_context(std::function<void()> fn);
    void close_acceptor_on_executor();
    std::size_t
    close_sockets_on_executor(const std::vector<std::shared_ptr<TrackedSocket>>& tracked_sockets);
    std::shared_ptr<AcceptLoopState> schedule_accept_loop(bool isProxy);
    bool wait_accept_loop(const std::shared_ptr<AcceptLoopState>& state,
                          std::chrono::milliseconds timeout, std::string_view label);
};

/**
 * Stop a SocketServer and the IOCoordinator whose io_context runs its connection handlers,
 * without freeing either: stop the server, stop and join the I/O threads, then destroy the
 * handler frames still queued on the io_context while the server is still valid.
 *
 * Request coroutines detached onto other executors (the request executor, WorkCoordinator)
 * still own sockets, strands and RequestHandlers bound to this io_context and server. They are
 * destroyed when those executors are torn down, so free the pair with releaseSocketServer()
 * only after that. Either pointer may be null.
 */
void stopSocketServer(SocketServer* server, IOCoordinator* ioCoordinator) noexcept;

/**
 * Free what stopSocketServer() stopped: the IOCoordinator, then the server. Both pointers are
 * null on return; either may already be null.
 */
void releaseSocketServer(std::unique_ptr<SocketServer>& server,
                         std::unique_ptr<IOCoordinator>& ioCoordinator) noexcept;

/**
 * Give up what stopSocketServer() stopped without freeing it, for a shutdown that kept request
 * frames alive (ServiceManager::requestExecutorRetained()): those frames may still own sockets
 * and strands bound to the io_context, so it stays allocated until process exit. Both pointers
 * are null on return.
 */
void abandonSocketServer(std::unique_ptr<SocketServer>& server,
                         std::unique_ptr<IOCoordinator>& ioCoordinator) noexcept;

/**
 * stopSocketServer() then releaseSocketServer(), for callers with no request coroutines on
 * other executors.
 */
void teardownSocketServer(std::unique_ptr<SocketServer>& server,
                          std::unique_ptr<IOCoordinator>& ioCoordinator) noexcept;

} // namespace yams::daemon
