#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_signal.hpp>

#include <yams/core/thread_annotations.h>
#include <yams/core/types.h>
#include <yams/daemon/client/asio_connection.h>
#include <yams/daemon/client/transport_options.h>
#include <yams/daemon/components/test_hooks.h>

namespace yams::daemon {

// Connection pool that maintains multiple reusable connections per socket path.
// Supports concurrent access with proper lifecycle management and stale connection removal.
class AsioConnectionPool : public std::enable_shared_from_this<AsioConnectionPool> {
public:
    struct RegistryStats {
        std::size_t pools = 0;
        std::size_t sharedPools = 0;
        std::size_t trackedConnections = 0;
        std::size_t liveConnections = 0;
        std::size_t aliveConnections = 0;
        std::size_t inUseConnections = 0;
        std::size_t openSockets = 0;
    };

    static std::shared_ptr<AsioConnectionPool> get_or_create(const TransportOptions& opts);
    static void shutdown_all(std::chrono::milliseconds timeout = std::chrono::milliseconds{2000});
    static RegistryStats registry_stats();

    boost::asio::awaitable<Result<std::shared_ptr<AsioConnection>>> acquire();
    void release(const std::shared_ptr<AsioConnection>& conn);
    void shutdown(std::chrono::milliseconds timeout = std::chrono::milliseconds{2000});
    boost::asio::awaitable<void> ensure_read_loop_started(std::shared_ptr<AsioConnection> conn);
    void retire_connection(const std::shared_ptr<AsioConnection>& conn, const char* reason);

    // Returns true if this pool is shared (from the registry) vs single-use
    bool is_shared() const { return shared_; }

    // Returns true if the pool is being/has been shut down
    bool is_shutdown() const { return shutdown_.load(std::memory_order_acquire); }

#ifdef YAMS_TESTING
    std::size_t testing_pending_creates() {
        std::lock_guard<std::mutex> lk(mutex_);
        return pending_creates_;
    }
#endif

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    using TestingRetryHook = std::function<void()>;
    YAMS_DAEMON_TEST_HOOK void testing_setRetryHook(TestingRetryHook hook);
#endif

    AsioConnectionPool(const TransportOptions& opts, bool shared);
    ~AsioConnectionPool();

private:
    boost::asio::awaitable<Result<std::shared_ptr<AsioConnection>>> create_connection();
    void cleanup_stale_connections();
    void widen_timeouts(const TransportOptions& opts);
    TransportOptions options();

    // A shared pool's timeouts change while in use.
    TransportOptions opts_ YAMS_GUARDED_BY(mutex_);
    bool shared_{true};
    std::atomic<bool> shutdown_{false};
    std::atomic<int64_t> last_cleanup_ns_{0};
    std::mutex mutex_;
    std::condition_variable pending_create_cv_;
    std::size_t pending_creates_{0};
    boost::asio::cancellation_signal shutdown_signal_; // Emitted on shutdown to cancel pending ops
#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    TestingRetryHook testing_retry_hook_;
#endif

    // Pool of available connections (not just one!)
    // Use weak_ptr to allow connections to be destroyed when not in use
    std::vector<std::weak_ptr<AsioConnection>> connection_pool_;
    static constexpr size_t kMaxPoolSize = 32; // Cap concurrent connections per socket path

    // RAII wrapper for automatic checkin on destruction
    class ConnectionGuard {
    public:
        explicit ConnectionGuard(std::shared_ptr<AsioConnection> conn) : conn_(std::move(conn)) {
            if (conn_) {
                conn_->in_use.store(true, std::memory_order_relaxed);
            }
        }
        ~ConnectionGuard() {
            if (conn_) {
                conn_->in_use.store(false, std::memory_order_relaxed);
            }
        }
        ConnectionGuard(const ConnectionGuard&) = delete;
        ConnectionGuard& operator=(const ConnectionGuard&) = delete;
        ConnectionGuard(ConnectionGuard&&) = default;
        ConnectionGuard& operator=(ConnectionGuard&&) = default;

        std::shared_ptr<AsioConnection> get() const { return conn_; }

    private:
        std::shared_ptr<AsioConnection> conn_;
    };
};

} // namespace yams::daemon
