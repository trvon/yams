#pragma once

#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

#include <yams/core/fsm_helpers.h>
#include <yams/core/types.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/client/transport_options.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::daemon {

// Forward declaration for pool keepalive
class AsioConnectionPool;

class ConnectionRegistry {
public:
    static ConnectionRegistry& instance();
    void add(std::weak_ptr<struct AsioConnection> conn);
    void closeAll();

private:
    std::mutex mutex_;
    std::vector<std::weak_ptr<struct AsioConnection>> connections_;
};

struct AsioConnection : std::enable_shared_from_this<AsioConnection> {
    using socket_t = boost::asio::local::stream_protocol::socket;
    // Use std::promise/std::future for thread-safe one-shot response delivery
    // Replaces experimental channels that had data race issues
    using response_promise_t = std::promise<Result<Response>>;
    using void_promise_t = std::promise<Result<void>>;

    explicit AsioConnection(const TransportOptions& o)
        : opts(o),
          strand(o.executor ? *o.executor
                            : GlobalIOContext::instance().get_io_context().get_executor()) {}

    ~AsioConnection();

    /// Declare that every thread running a caller-supplied (TransportOptions::executor) io_context
    /// has been joined, as at process exit. A connection on such a stopped context then closes
    /// its socket at once instead of waiting for a strand that will never run: no handler can
    /// still be using the socket. Until this is declared, stopped() alone is not trusted, since
    /// stop() does not wait for handlers already running on other threads.
    static void declareCallerExecutorsJoined(bool joined = true) noexcept;

    void close();
    void cancel();
    void closeSocketOnStrand(bool cancelFirst, bool resetSocket);

    // Get cancellation slot for binding to async operations
    boost::asio::cancellation_slot cancellation_slot() { return cancel_signal.slot(); }

    enum class ReadLoopState : std::uint8_t { Stopped, Running, Exited };

    [[nodiscard]] bool has_active_streams() const noexcept {
        return active_streams.load(std::memory_order_acquire) > 0;
    }

    TransportOptions opts;
    boost::asio::strand<boost::asio::any_io_executor> strand;
    boost::asio::cancellation_signal cancel_signal;
    std::unique_ptr<socket_t> socket;
    yams::core::AtomicFsm<ReadLoopState> read_loop_state{ReadLoopState::Stopped};
    std::atomic<bool> alive{false};
    std::atomic<uint32_t> active_streams{0};
    std::atomic<bool> in_use{false};
    std::atomic<int64_t> last_health_check_ns{0}; // steady_clock ns; reset on release
    std::mutex read_loop_mutex;
    std::future<void> read_loop_future;
    std::mutex handlers_mutex;
    std::unordered_set<uint64_t> timed_out_requests;

    struct UnaryHandler {
        std::shared_ptr<response_promise_t> promise;
        std::function<void()> on_ready;
    };
    struct StreamingHandler {
        using HeaderCallback = std::function<void(const Response&)>;
        using ChunkCallback = std::function<bool(const Response&, bool)>;
        using ErrorCallback = std::function<void(const Error&)>;
        using CompleteCallback = std::function<void()>;

        HeaderCallback onHeader;
        ChunkCallback onChunk;
        ErrorCallback onError;
        CompleteCallback onComplete;
        std::shared_ptr<void_promise_t> done_promise;
        std::function<void()> on_ready;
        bool stream_counted{false};

        StreamingHandler() = default;
        StreamingHandler(HeaderCallback h, ChunkCallback c, ErrorCallback e, CompleteCallback comp)
            : onHeader(std::move(h)), onChunk(std::move(c)), onError(std::move(e)),
              onComplete(std::move(comp)) {}
    };
    struct Handler {
        std::optional<UnaryHandler> unary;
        std::optional<StreamingHandler> streaming;
    };

    std::unordered_map<uint64_t, Handler> handlers;
    std::mutex write_mutex;
    std::deque<std::vector<uint8_t>> write_queue;
    bool writing{false};
    std::atomic<uint64_t> total_bytes_written{0};
    std::atomic<uint64_t> total_batches{0};
    std::atomic<uint64_t> total_frames{0};
    std::atomic<size_t> peak_handlers{0};
    std::atomic<size_t> batch_cap{256 * 1024};
    std::chrono::steady_clock::time_point last_adjust{std::chrono::steady_clock::now()};

    boost::asio::awaitable<Result<void>> async_write_frame(std::vector<uint8_t> frame);

    // Keep-alive reference to the owning pool (for non-shared pools).
    // This prevents the pool from being destroyed while connections are still in use.
    std::shared_ptr<AsioConnectionPool> pool_keepalive;
};

} // namespace yams::daemon
