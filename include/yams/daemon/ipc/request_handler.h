#pragma once

#include <yams/core/types.h>
#include <yams/daemon/ipc/fair_writer.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <yams/compat/thread_stop_compat.h>
// New: shared request context
#include <yams/daemon/ipc/request_context.h>

namespace yams::daemon {

// Forward declaration to avoid adding heavy includes in this header
class ConnectionFsm;
class RequestDispatcher;

// Request processor interface
class RequestProcessor {
public:
    virtual ~RequestProcessor() = default;

    [[nodiscard]] virtual boost::asio::awaitable<Response> process(const Request& request) = 0;

    // Process a request with streaming response support
    [[nodiscard]] virtual boost::asio::awaitable<std::optional<Response>>
    process_streaming(const Request& request) {
        // Default implementation wraps the normal process method
        auto response = co_await process(request);
        co_return response;
    }

    // Check if a request type should be handled with streaming
    [[nodiscard]] virtual bool supports_streaming(const Request& request) const {
        // Check if this is a request type that benefits from streaming
        if (std::holds_alternative<SearchRequest>(request) ||
            std::holds_alternative<ListRequest>(request) ||
            std::holds_alternative<GrepRequest>(request) ||
            std::holds_alternative<DownloadRequest>(request)) {
            return true;
        }
        return false;
    }

    // Stream chunks for a response (for implementation by derived classes)
    struct ResponseChunk {
        Response data;
        bool is_last_chunk;
    };

    // Stream response chunks (called by process_streaming when it returns std::nullopt)
    [[nodiscard]] virtual boost::asio::awaitable<ResponseChunk> next_chunk() {
        // Default implementation returns an empty last chunk
        co_return ResponseChunk{.data = SuccessResponse{"End of stream"}, .is_last_chunk = true};
    }
};

// Coroutine-based request handler
class RequestHandler : public std::enable_shared_from_this<RequestHandler> {
public:
    using ProcessorFunc = std::function<boost::asio::awaitable<Response>(const Request&)>;

    struct Config {
        struct AdmissionDecision {
            ErrorCode code{ErrorCode::ResourceExhausted};
            std::string message;
            std::optional<ErrorResponse::RetryInfo> retry;
        };

        bool enable_streaming = true; // Use streaming response model
        bool enable_multiplexing =
            true; // Default: allow multiple concurrent requests per connection
        size_t chunk_size = 512ULL * 1024;      // Default chunk size (512KB, increased)
        std::chrono::seconds write_timeout{30}; // Timeout for write operations
        std::chrono::seconds read_timeout{30};  // Timeout for read operations
        std::chrono::milliseconds stream_chunk_timeout{
            30000}; // Timeout for next_chunk() (30s default)
        std::chrono::milliseconds post_response_reuse_grace{
            250}; // Short grace window to detect session reuse
        // Maximum allowed frame size (bytes) for inbound messages; must align with server limits
        size_t max_frame_size = 10ULL * 1024 * 1024; // 10MB default
        // Multiplexing limits (when enable_multiplexing=true)
        size_t max_inflight_per_connection = 2048; // Higher concurrency per connection
        size_t per_request_queue_cap = 1024;       // More frames queued per request
        size_t total_queued_bytes_cap =
            256ULL * 1024 * 1024; // Max bytes queued per connection (256MB)
        size_t writer_budget_bytes_per_turn =
            256ULL * 1024; // Fair-writer byte budget per request turn (fallback)
        std::shared_ptr<std::atomic<std::size_t>> writer_budget_ref{};

        // Executor for offloading CPU-bound work (worker pool)
        boost::asio::any_io_executor worker_executor{};
        boost::asio::any_io_executor cli_executor{};
        std::function<void(bool)> worker_job_signal{};

        // Optional counters for executing requests. Each is incremented only after the socket is
        // validated and decremented when request processing, streaming, or error handling ends.
        std::atomic<uint64_t>* health_check_counter = nullptr;
        std::atomic<uint64_t>* active_non_health_request_counter = nullptr;

        // Optional request-admission hook for protocol-level backpressure on persistent
        // connections. When set, rejected requests receive an immediate unary ErrorResponse and
        // the session stays open for later retries.
        std::function<std::optional<AdmissionDecision>(const Request& request)> admission_control{};

        Config();
    };

    explicit RequestHandler(std::shared_ptr<RequestProcessor> processor = nullptr,
                            Config config = Config{});

    // Constructor for direct RequestDispatcher usage (simplified interface)
    explicit RequestHandler(RequestDispatcher* dispatcher, Config config = Config{});

    ~RequestHandler();

    [[nodiscard]] boost::asio::awaitable<void>
    handle_connection(std::shared_ptr<boost::asio::local::stream_protocol::socket> socket,
                      yams::compat::stop_token token, uint64_t conn_token,
                      std::function<void()> on_activity = nullptr);

    // Handle a single request-response cycle (internal use)
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    handle_request(boost::asio::local::stream_protocol::socket& socket, const Request& request,
                   uint64_t request_id);

    // Simple interface for handling raw request data (for use with native Boost.ASIO)
    [[nodiscard]] boost::asio::awaitable<std::vector<uint8_t>>
    handle_request(std::vector<uint8_t> request_data, yams::compat::stop_token token);

    // Handle a streaming response
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    handle_streaming_request(boost::asio::local::stream_protocol::socket& socket,
                             const Request& request, uint64_t request_id,
                             ConnectionFsm* fsm = nullptr, bool client_expects_streaming = false);

#if defined(YAMS_TESTING)
    // Test-only hooks for deterministic mux queue/writer repro.
    // These avoid preprocessor hacks (e.g., redefining private/public) that can break STL headers.
    [[nodiscard]] FairWriter::Snapshot testing_mux_snapshot() const {
        return fair_writer_->snapshot();
    }

    [[nodiscard]] Result<bool> testing_enqueue_frame_sync(uint64_t request_id,
                                                          std::vector<uint8_t> frame, bool last,
                                                          ConnectionFsm* fsm = nullptr) {
        return enqueue_frame_sync(request_id, std::move(frame), last, fsm);
    }

    [[nodiscard]] Result<bool> testing_enqueue_priority(uint64_t request_id,
                                                        std::vector<uint8_t> frame,
                                                        ConnectionFsm* fsm = nullptr) {
        return fair_writer_->enqueue_priority(request_id, std::move(frame), fsm);
    }

    [[nodiscard]] boost::asio::awaitable<void>
    testing_writer_drain(boost::asio::local::stream_protocol::socket& socket,
                         ConnectionFsm* fsm = nullptr) {
        (void)co_await fair_writer_->drain(socket, fsm);
    }

    [[nodiscard]] boost::asio::awaitable<Result<void>>
    testing_writer_drain_result(boost::asio::local::stream_protocol::socket& socket,
                                ConnectionFsm* fsm = nullptr) {
        co_return co_await fair_writer_->drain(socket, fsm);
    }

    [[nodiscard]] size_t testing_bytes_sent() const {
        return stats_.bytes_sent.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::shared_ptr<RequestContext>
    testing_find_request_context(uint64_t request_id) {
        return find_request_context(request_id);
    }
#endif

private:
    // Write a header frame and optionally flush
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    write_header(boost::asio::local::stream_protocol::socket& socket, Response response,
                 uint64_t request_id, bool flush = true, ConnectionFsm* fsm = nullptr);

    // Write a chunk frame and optionally flush
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    write_chunk(boost::asio::local::stream_protocol::socket& socket, Response response,
                uint64_t request_id, bool last_chunk = false, bool flush = true,
                ConnectionFsm* fsm = nullptr);

    // Priority bypass path: send a small typed error even under saturation caps.
    // Routes through FairWriter::enqueue_priority so the error frame bypasses
    // per-request / total byte caps while remaining serialized with drain().
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    write_error_immediate(boost::asio::local::stream_protocol::socket& socket, uint64_t request_id,
                          ErrorCode code, const std::string& message,
                          std::optional<ErrorResponse::RetryInfo> retry = std::nullopt,
                          ConnectionFsm* fsm = nullptr);

    // Send a unary error response and complete the FSM response lifecycle so persistent
    // connections remain readable after protocol-level backpressure or validation failures.
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    send_error_response(boost::asio::local::stream_protocol::socket& socket, ErrorCode code,
                        const std::string& message, uint64_t request_id,
                        std::optional<ErrorResponse::RetryInfo> retry = std::nullopt,
                        ConnectionFsm* fsm = nullptr);

    // Stream chunks from a processor
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    stream_chunks(boost::asio::local::stream_protocol::socket& socket, const Request& request,
                  uint64_t request_id, std::shared_ptr<RequestProcessor> processor,
                  ConnectionFsm* fsm = nullptr);

    // Statistics
    struct Stats {
        size_t requests_processed{0};
        size_t requests_failed{0};
        size_t bytes_received{0};
        size_t bytes_sent{0};
        std::chrono::nanoseconds total_processing_time{0};
        std::chrono::nanoseconds min_latency{std::chrono::nanoseconds::max()};
        std::chrono::nanoseconds max_latency{0};
    };

    [[nodiscard]] Stats get_stats() const {
        Stats copy;
        copy.requests_processed = stats_.requests_processed.load(std::memory_order_relaxed);
        copy.requests_failed = stats_.requests_failed.load(std::memory_order_relaxed);
        copy.bytes_received = stats_.bytes_received.load(std::memory_order_relaxed);
        copy.bytes_sent = stats_.bytes_sent.load(std::memory_order_relaxed);
        copy.total_processing_time = std::chrono::nanoseconds{
            stats_.total_processing_time_ns.load(std::memory_order_relaxed)};
        copy.min_latency =
            std::chrono::nanoseconds{stats_.min_latency_ns.load(std::memory_order_relaxed)};
        copy.max_latency =
            std::chrono::nanoseconds{stats_.max_latency_ns.load(std::memory_order_relaxed)};
        return copy;
    }

private:
    // Internal stats — fully lock-free using atomics.
    // Nanosecond durations stored as raw int64_t counts for atomic operations.
    struct InternalStats {
        std::atomic<size_t> requests_processed{0};
        std::atomic<size_t> requests_failed{0};
        std::atomic<size_t> bytes_received{0};
        std::atomic<size_t> bytes_sent{0};
        std::atomic<int64_t> total_processing_time_ns{0};
        std::atomic<int64_t> min_latency_ns{std::chrono::nanoseconds::max().count()};
        std::atomic<int64_t> max_latency_ns{0};
    };
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    write_message(boost::asio::local::stream_protocol::socket& socket, const Message& message,
                  ConnectionFsm* fsm = nullptr);

    [[nodiscard]] boost::asio::awaitable<Response> process_request(const Request& request);

    // Check if the processor can handle streaming for this request
    [[nodiscard]] bool can_stream_request(const Request& request) const;

    // Send an error response. If request_id is provided, the error will be correlated
    // with that request; otherwise 0 indicates an out-of-band error and callers should
    // generally close the connection to avoid desynchronization in persistent mode.
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    send_error(boost::asio::local::stream_protocol::socket& socket, ErrorCode code,
               const std::string& message, uint64_t request_id = 0,
               std::optional<ErrorResponse::RetryInfo> retry = std::nullopt,
               ConnectionFsm* fsm = nullptr);

    [[nodiscard]] boost::asio::awaitable<Result<bool>>
    maybe_write_canceled_stream_response(boost::asio::local::stream_protocol::socket& socket,
                                         uint64_t request_id, std::function<void()> abort_stream,
                                         ConnectionFsm* fsm);

    void record_request_latency(std::chrono::steady_clock::time_point start_time) noexcept;

    std::shared_ptr<RequestContext> register_request_context(uint64_t request_id, Request& request);
    void release_request_context(uint64_t request_id) noexcept;

    std::shared_ptr<RequestProcessor> processor_;
    std::shared_ptr<RequestProcessor> dispatcherAdapter_; // Cached adapter for dispatcher_
    RequestDispatcher* dispatcher_ = nullptr;             // Alternative to processor_
    MessageFramer framer_;
    Config config_;
    mutable InternalStats stats_;

    std::atomic<size_t> inflight_{0};

    // Socket closure coordination flag - prevents TSAN race between is_open() and close()
    // Set to true before close(), checked before is_open() in concurrent coroutines
    std::atomic<bool> connection_closing_{false};

    // Unified fair writer: sole socket write path (per-request queues, bounded
    // priority error bypass queue, round-robin scheduler, and timed drain) for
    // both multiplexed and sequential/proxy connections. Owns its own locking.
    // Created in both constructors after config_ is final (the dispatcher ctor
    // tunes caps from TuneAdvisor before it).
    std::unique_ptr<FairWriter> fair_writer_;

    std::mutex activity_mutex_;
    std::function<void()> activity_callback_;
    std::function<void()> write_failed_callback_;

    std::mutex ctx_mtx_;
    std::unordered_map<uint64_t, std::shared_ptr<RequestContext>> contexts_;

    std::shared_ptr<RequestContext> find_request_context(uint64_t request_id);
    bool is_request_canceled(uint64_t request_id);
    void cancelOutstandingRequests() noexcept;
    void set_activity_callback(std::function<void()> on_activity);
    void notify_write_activity();
    void set_write_failed_callback(std::function<void()> on_write_failed);
    void notify_write_failed();

    // Queue a frame for fair writing. Delegates to fair_writer_->enqueue, then
    // bumps the per-request context counters (RequestHandler state; FairWriter
    // knows nothing about contexts_).
    Result<bool> enqueue_frame_sync(uint64_t request_id, std::vector<uint8_t> frame, bool last,
                                    ConnectionFsm* fsm = nullptr);

    // Maps config_'s writer knobs onto FairWriter::Config. Called once config_ is
    // final (the dispatcher ctor tunes caps from TuneAdvisor in its body).
    [[nodiscard]] FairWriter::Config make_writer_config() const;

    // Builds the post-write accounting callback invoked by FairWriter::drain
    // outside rr_mutex_ after each successful frame write.
    [[nodiscard]] std::function<void(std::size_t)> make_frame_written_callback();

    // Builds the fatal write-failure callback invoked by FairWriter::drain to
    // wake handle_connection's read loop on its own executor/strand.
    [[nodiscard]] std::function<void()> make_write_failed_callback();
};

inline RequestHandler::Config::Config() = default;

} // namespace yams::daemon
