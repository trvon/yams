// pi-lens-ignore: fatal error
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/ipc/connection_fsm.h>
#include <yams/daemon/ipc/fair_writer.h>
#include <yams/daemon/ipc/fsm_helpers.h>
#include <yams/daemon/ipc/fsm_metrics_registry.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/proto_serializer.h>
#include <yams/daemon/ipc/request_context_registry.h>
#include <yams/daemon/ipc/request_handler.h>
#include <yams/daemon/ipc/stream_metrics_registry.h>
#include <yams/daemon/ipc/streaming_processor.h>
// Server tuning knobs
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>
// Repair streaming
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/repair/embedding_repair_util.h>

#include <spdlog/spdlog.h>
#include <array>
#include <chrono>
#include <deque>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/compat/thread_stop_compat.h>
#include <yams/profiling.h>

namespace yams::daemon {

namespace {
void log_request_handler_error(const char* message) noexcept {
    try {
        spdlog::error("{}", message);
    } catch (...) {
        return;
    }
}

// Multiplexed requests write to the connection socket from the request executor, so the
// connection loop must not close() it: close() deregisters the descriptor from the reactor
// while a write on another thread may be starting (epoll_reactor::start_op then reads a
// cleared descriptor state). shutdown() only touches the fd: the peer sees EOF, pending and
// later operations fail, and the last owner of the shared socket closes it on destruction.
// Each direction is shut down on its own: the write-failure path may already have shut down
// the receive side, and on macOS a later shutdown(both) then fails with ENOTCONN without
// shutting down the send side.
void shutdownSocketNoexcept(boost::asio::local::stream_protocol::socket& socket) noexcept {
    for (const auto what :
         {boost::asio::socket_base::shutdown_send, boost::asio::socket_base::shutdown_receive}) {
        boost::system::error_code error;
        // NOLINTNEXTLINE(bugprone-unused-return-value): result is in error
        (void)socket.shutdown(what, error);
        if (error && error != boost::asio::error::not_connected)
            log_request_handler_error("IPC socket shutdown failed during connection cleanup");
    }
}

bool is_client_disconnect(const std::string& msg) {
    return msg.find("Connection reset by peer") != std::string::npos ||
           msg.find("Broken pipe") != std::string::npos || msg.find("EPIPE") != std::string::npos ||
           msg.find("ECONNRESET") != std::string::npos;
}

struct TimedReadOutcome {
    boost::system::error_code ec;
    std::size_t bytes{0};
    bool timed_out{false};
};

// Read with an idle deadline. On timeout the pending async_read is explicitly cancelled and
// awaited, so a timed-out read can never remain pending and consume (and discard) the next
// frame that arrives on the persistent connection. All state transitions run on the
// connection executor so timer cancellation and cancellation_signal::emit() are race-free.
boost::asio::awaitable<TimedReadOutcome>
read_with_timeout(boost::asio::local::stream_protocol::socket& socket,
                  boost::asio::mutable_buffer buffer, std::chrono::milliseconds timeout) {
    auto caller_exec = co_await boost::asio::this_coro::executor;
    co_return co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable),
                                                   void(std::exception_ptr, TimedReadOutcome)>(
        [&socket, buffer, caller_exec, timeout](auto handler) mutable {
            using HandlerT = std::decay_t<decltype(handler)>;
            struct State {
                boost::asio::steady_timer timer;
                boost::asio::cancellation_signal cancel_sig;
                std::optional<HandlerT> handler;
                boost::asio::any_io_executor completion_exec;
                bool done{false};
                bool timed_out{false};

                State(boost::asio::any_io_executor ex, HandlerT&& h,
                      boost::asio::any_io_executor comp_ex)
                    : timer(ex), handler(std::move(h)), completion_exec(std::move(comp_ex)) {}
            };

            auto completion_exec = boost::asio::get_associated_executor(handler, caller_exec);
            auto state = std::make_shared<State>(caller_exec, std::move(handler),
                                                 std::move(completion_exec));

            boost::asio::async_read(
                socket, buffer, boost::asio::transfer_at_least(1),
                boost::asio::bind_cancellation_slot(
                    state->cancel_sig.slot(),
                    boost::asio::bind_executor(caller_exec, [state](
                                                                const boost::system::error_code& ec,
                                                                std::size_t bytes) mutable {
                        if (state->done) {
                            return;
                        }
                        state->done = true;
                        state->timer.cancel();
                        // If bytes arrived before cancellation took effect, report them
                        // (ec == success) instead of dropping them as a timeout.
                        const bool timed_out =
                            state->timed_out && ec == boost::asio::error::operation_aborted;
                        auto exec = std::move(state->completion_exec);
                        auto h = std::move(*state->handler);
                        state->handler.reset();
                        boost::asio::post(exec, [h = std::move(h), ec, bytes, timed_out]() mutable {
                            std::move(h)(std::exception_ptr{},
                                         TimedReadOutcome{ec, bytes, timed_out});
                        });
                    })));

            state->timer.expires_after(timeout);
            state->timer.async_wait(boost::asio::bind_executor(
                caller_exec, [state](const boost::system::error_code& timer_ec) mutable {
                    if (timer_ec == boost::asio::error::operation_aborted || state->done) {
                        return;
                    }
                    state->timed_out = true;
                    state->cancel_sig.emit(boost::asio::cancellation_type::terminal);
                }));
        },
        boost::asio::use_awaitable);
}

// Adapter class to convert RequestDispatcher to RequestProcessor interface
// Must be defined outside of constructor to avoid lifetime issues
class DispatcherAdapter : public RequestProcessor {
public:
    explicit DispatcherAdapter(RequestDispatcher* d) : dispatcher_(d) {}

    boost::asio::awaitable<Response> process(const Request& request) override {
        co_return co_await dispatcher_->dispatch(request);
    }

    boost::asio::awaitable<std::optional<Response>>
    process_streaming(const Request& request) override {
        // Return the full response - StreamingRequestProcessor will handle chunking
        co_return co_await dispatcher_->dispatch(request);
    }

    bool supports_streaming(const Request& request) const override {
        // Only enable streaming for request types that benefit from progressive output.
        // Explicitly disable streaming for chunked transfer control messages and simple unary ops.
        if (std::holds_alternative<SearchRequest>(request) ||
            std::holds_alternative<ListRequest>(request) ||
            std::holds_alternative<GrepRequest>(request) ||
            std::holds_alternative<AddDocumentRequest>(request) ||
            std::holds_alternative<BatchEmbeddingRequest>(request) ||
            std::holds_alternative<EmbedDocumentsRequest>(request) ||
            std::holds_alternative<RepairRequest>(request) ||
            std::holds_alternative<GenerateEmbeddingRequest>(request) ||
            std::holds_alternative<LoadModelRequest>(request)) {
            return true;
        }
        // Never stream chunked get control messages
        if (std::holds_alternative<GetInitRequest>(request) ||
            std::holds_alternative<GetChunkRequest>(request) ||
            std::holds_alternative<GetEndRequest>(request)) {
            return false;
        }
        return false;
    }

    boost::asio::awaitable<ResponseChunk> next_chunk() override {
        // Not used when wrapped by StreamingRequestProcessor
        co_return ResponseChunk{};
    }

private:
    RequestDispatcher* dispatcher_;
};

} // anonymous namespace

// ============================================================================
// RequestHandler Implementation
// ============================================================================

RequestHandler::RequestHandler(std::shared_ptr<RequestProcessor> processor, Config config)
    : processor_(std::move(processor)), config_(std::move(config)) {
    fair_writer_ =
        std::make_unique<FairWriter>(make_writer_config(), connection_closing_,
                                     make_frame_written_callback(), make_write_failed_callback());
}

RequestHandler::RequestHandler(RequestDispatcher* dispatcher, Config config)
    : dispatcher_(dispatcher), config_(std::move(config)) {
    // Centralized server knobs via TuneAdvisor
    config_.max_inflight_per_connection = TuneAdvisor::serverMaxInflightPerConn();
    config_.per_request_queue_cap = TuneAdvisor::serverQueueFramesCap();
    config_.total_queued_bytes_cap = TuneAdvisor::serverQueueBytesCap();
    if (!config_.writer_budget_ref && config_.writer_budget_bytes_per_turn == 0)
        config_.writer_budget_bytes_per_turn = TuneAdvisor::serverWriterBudgetBytesPerTurn();
    // Create a processor adapter that wraps the dispatcher (cached for reuse)
    if (dispatcher_) {
        dispatcherAdapter_ = std::make_shared<DispatcherAdapter>(dispatcher_);

        // Always wrap with streaming support
        spdlog::debug("RequestHandler: Wrapping processor with StreamingRequestProcessor");
        processor_ = std::make_shared<StreamingRequestProcessor>(dispatcherAdapter_, config_);
    }
    // Created after the TuneAdvisor cap tuning above so the writer sees final values.
    fair_writer_ =
        std::make_unique<FairWriter>(make_writer_config(), connection_closing_,
                                     make_frame_written_callback(), make_write_failed_callback());
}

RequestHandler::~RequestHandler() {}

std::shared_ptr<RequestContext> RequestHandler::find_request_context(uint64_t request_id) {
    std::lock_guard<std::mutex> lk(ctx_mtx_);
    auto it = contexts_.find(request_id);
    return it != contexts_.end() ? it->second : nullptr;
}

bool RequestHandler::is_request_canceled(uint64_t request_id) {
    auto context = find_request_context(request_id);
    return context && context->canceled.load(std::memory_order_relaxed);
}

void RequestHandler::cancelOutstandingRequests() noexcept {
    std::vector<std::shared_ptr<RequestContext>> toCancel;
    {
        std::lock_guard<std::mutex> lock(ctx_mtx_);
        toCancel.reserve(contexts_.size());
        for (const auto& contextEntry : contexts_) {
            if (contextEntry.second) {
                toCancel.push_back(contextEntry.second);
            }
        }
    }
    for (const auto& context : toCancel) {
        context->cancel();
    }
}

void RequestHandler::set_activity_callback(std::function<void()> on_activity) {
    std::lock_guard<std::mutex> lk(activity_mutex_);
    activity_callback_ = std::move(on_activity);
}

void RequestHandler::notify_write_activity() {
    std::function<void()> on_activity;
    {
        std::lock_guard<std::mutex> lk(activity_mutex_);
        on_activity = activity_callback_;
    }
    if (on_activity) {
        on_activity();
    }
}

void RequestHandler::set_write_failed_callback(std::function<void()> on_write_failed) {
    std::lock_guard<std::mutex> lk(activity_mutex_);
    write_failed_callback_ = std::move(on_write_failed);
}

void RequestHandler::notify_write_failed() {
    std::function<void()> on_write_failed;
    {
        std::lock_guard<std::mutex> lk(activity_mutex_);
        on_write_failed = write_failed_callback_;
    }
    if (on_write_failed) {
        on_write_failed();
    }
}

boost::asio::awaitable<std::vector<uint8_t>>
RequestHandler::handle_request(std::vector<uint8_t> request_data, yams::compat::stop_token token) {
    (void)token; // unused
    auto data = std::move(request_data);
    using boost::asio::use_awaitable;
    try {
        // Parse the message from raw data
        auto message_result = ProtoSerializer::decode_payload(data);
        if (!message_result) {
            // Create error response
            ErrorResponse error;
            error.code = ErrorCode::InvalidArgument;
            error.message = "Failed to deserialize request: " + message_result.error().message;
            Response response(error);
            Message errorMsg;
            errorMsg.payload = response;
            auto encoded = ProtoSerializer::encode_payload(errorMsg);
            if (!encoded) {
                co_return std::vector<uint8_t>{}; // Return empty on encoding failure
            }
            co_return encoded.value();
        }

        const Message& message = message_result.value();

        // Extract the request from the message payload
        if (!std::holds_alternative<Request>(message.payload)) {
            ErrorResponse error;
            error.code = ErrorCode::InvalidArgument;
            error.message = "Message payload is not a Request";
            Response response(error);
            Message errorMsg;
            errorMsg.payload = response;
            auto encoded = ProtoSerializer::encode_payload(errorMsg);
            if (!encoded) {
                co_return std::vector<uint8_t>{};
            }
            co_return encoded.value();
        }

        const Request& request = std::get<Request>(message.payload);

        // Process the request
        Response response = co_await process_request(request);

        // Create response message
        Message responseMsg;
        responseMsg.requestId = message.requestId;
        responseMsg.payload = response;

        // Serialize and return the response
        auto encoded = ProtoSerializer::encode_payload(responseMsg);
        if (!encoded) {
            // Fallback error response
            ErrorResponse error;
            error.code = ErrorCode::InternalError;
            error.message = "Failed to encode response";
            Message errorMsg;
            errorMsg.requestId = message.requestId;
            errorMsg.payload = Response(error);
            auto errorEncoded = ProtoSerializer::encode_payload(errorMsg);
            if (!errorEncoded) {
                co_return std::vector<uint8_t>{};
            }
            co_return std::move(errorEncoded.value());
        }
        co_return encoded.value();

    } catch (const std::exception& e) {
        ErrorResponse error;
        error.code = ErrorCode::InternalError;
        error.message = std::string("Exception during request processing: ") + e.what();
        Message errorMsg;
        errorMsg.payload = Response(error);
        auto encoded = ProtoSerializer::encode_payload(errorMsg);
        co_return encoded ? encoded.value() : std::vector<uint8_t>{};
    }
}

void RequestHandler::record_request_latency(
    std::chrono::steady_clock::time_point start_time) noexcept {
    const auto ns = (std::chrono::steady_clock::now() - start_time).count();
    stats_.requests_processed.fetch_add(1, std::memory_order_relaxed);
    stats_.total_processing_time_ns.fetch_add(ns, std::memory_order_relaxed);
    auto prev_min = stats_.min_latency_ns.load(std::memory_order_relaxed);
    while (ns < prev_min &&
           !stats_.min_latency_ns.compare_exchange_weak(prev_min, ns, std::memory_order_relaxed)) {
    }
    auto prev_max = stats_.max_latency_ns.load(std::memory_order_relaxed);
    while (ns > prev_max &&
           !stats_.max_latency_ns.compare_exchange_weak(prev_max, ns, std::memory_order_relaxed)) {
    }
}

std::shared_ptr<RequestContext> RequestHandler::register_request_context(uint64_t request_id,
                                                                         Request& request) {
    auto requestContext = std::make_shared<RequestContext>();
    requestContext->start = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lk(ctx_mtx_);
        contexts_[request_id] = requestContext;
        RequestContextRegistry::instance().register_context(request_id, requestContext);
    }
    if (auto* searchRequest = std::get_if<SearchRequest>(&request)) {
        searchRequest->cancellationSignal =
            std::shared_ptr<const std::atomic<bool>>(requestContext, &requestContext->canceled);
    } else if (auto* listRequest = std::get_if<ListRequest>(&request)) {
        listRequest->requestContext = requestContext;
    }
    return requestContext;
}

void RequestHandler::release_request_context(uint64_t request_id) noexcept {
    {
        std::lock_guard<std::mutex> lk(ctx_mtx_);
        auto it = contexts_.find(request_id);
        if (it != contexts_.end()) {
            it->second->completed.store(true, std::memory_order_relaxed);
            contexts_.erase(it);
        }
    }
    RequestContextRegistry::instance().deregister_context(request_id);
}

boost::asio::awaitable<void> RequestHandler::handle_connection(
    std::shared_ptr<boost::asio::local::stream_protocol::socket> socket,
    yams::compat::stop_token token, uint64_t conn_token, std::function<void()> on_activity) {
    using boost::asio::use_awaitable;
    (void)conn_token;
    set_activity_callback(on_activity);
    try {
#if defined(TRACY_ENABLE)
        // Treat each connection as a fiber for better cross-await stack attribution
        YAMS_FIBER_ENTER("ipc_conn");
        struct FiberGuard {
            ~FiberGuard() { YAMS_FIBER_LEAVE(); }
        } _fg;
#endif
        if (!socket) {
            co_return;
        }
        auto sock = std::move(socket);
        // Reset socket closure flag for this new connection
        connection_closing_.store(false, std::memory_order_release);
        auto close_connection_socket = [&]() noexcept {
            connection_closing_.store(true, std::memory_order_release);
            if (sock && sock->is_open()) {
                shutdownSocketNoexcept(*sock);
            }
        };
        // Initialize per-connection FSM (adapter kept internal to source file)
        ConnectionFsm fsm;
        fsm.enable_metrics(true);
        fsm.on_connect(sock->native_handle());
        inflight_.store(0, std::memory_order_relaxed);
        auto conn_exec = co_await boost::asio::this_coro::executor;
        set_write_failed_callback([conn_exec, weak_sock = std::weak_ptr(sock)]() {
            boost::asio::post(conn_exec, [weak_sock]() {
                if (auto s = weak_sock.lock(); s && s->is_open()) {
                    boost::system::error_code shutdown_ec;
                    // NOLINTNEXTLINE(bugprone-unused-return-value): result is in ec
                    (void)s->shutdown(boost::asio::socket_base::shutdown_receive, shutdown_ec);
                    boost::system::error_code cancel_ec;
                    // NOLINTNEXTLINE(bugprone-unused-return-value): result is in ec
                    (void)s->cancel(cancel_ec);
                }
            });
        });
        struct WriteFailedCallbackGuard {
            RequestHandler* self;
            ~WriteFailedCallbackGuard() {
                if (self) {
                    self->set_write_failed_callback({});
                }
            }
        } write_failed_guard{this};
        FrameReader reader(MAX_MESSAGE_SIZE);
        bool should_exit = false;
        auto completed_requests = std::make_shared<std::atomic<size_t>>(0);

        uint64_t fsm_guard_fail_count = 0;
        std::uint32_t consecutive_idle_timeouts = 0;

        const std::uint32_t kMaxIdleTimeouts = TuneAdvisor::maxIdleTimeouts();
        while (!token.stop_requested() && !connection_closing_.load(std::memory_order_acquire) &&
               sock->is_open()) {
            // Pause reads when backpressured to avoid amplifying write pressure
            if (fsm.backpressured()) {
                using namespace boost::asio;
                steady_timer bp_timer(co_await this_coro::executor);
                auto pauseMs = ResourceGovernor::instance().recommendBackpressureReadPauseMs(
                    TuneAdvisor::backpressureReadPauseMs());
                bp_timer.expires_after(std::chrono::milliseconds(pauseMs));
                co_await bp_timer.async_wait(use_awaitable);
                continue;
            }
            // Read as much as is available (up to 4096), do not block for exact size
            std::array<uint8_t, 4096> buf{};
            spdlog::debug("About to co_await socket.async_read");
            // FSM guard: ensure reads are allowed before attempting to read from the socket
            bool can_read = true;
            std::string guard_err;
            try {
                fsm_helpers::require_can_read(fsm, "handle_connection:before_async_read");
            } catch (const std::exception& ex) {
                can_read = false;
                guard_err = ex.what();
            }
            if (!can_read) {
                const auto st = fsm.state();
                if (st == ConnectionFsm::State::Error || st == ConnectionFsm::State::Closed) {
                    spdlog::warn("Closing connection immediately due to FSM={} (context={}): {}",
                                 ConnectionFsm::to_string(st), "before_async_read", guard_err);
                    close_connection_socket();
                    break;
                }

                // Otherwise, progressively back off. Warn sparsely with state included.
                fsm_guard_fail_count++;
                if (fsm_guard_fail_count % 2000 == 1) {
                    spdlog::warn(
                        "FSM not ready for read — backing off (occurrences={} state={}): {}",
                        fsm_guard_fail_count, ConnectionFsm::to_string(st), guard_err);
                } else {
                    spdlog::debug("FSM not ready for read (state={}): {}",
                                  ConnectionFsm::to_string(st), guard_err);
                }

                using namespace boost::asio;
                steady_timer wait(co_await this_coro::executor);
                uint32_t base = TuneAdvisor::backpressureReadPauseMs();
                uint32_t mult = (fsm_guard_fail_count > 8000)   ? 16
                                : (fsm_guard_fail_count > 4000) ? 8
                                : (fsm_guard_fail_count > 2000) ? 4
                                : (fsm_guard_fail_count > 500)  ? 2
                                                                : 1;
                uint32_t delay_ms =
                    ResourceGovernor::instance().recommendBackpressureReadPauseMs(base * mult);
                delay_ms = std::min<uint32_t>(delay_ms, 1500);
                wait.expires_after(std::chrono::milliseconds(delay_ms));
                co_await wait.async_wait(use_awaitable);

                // Close sooner under prolonged non-Error unreadable states to avoid resource burn.
                if (fsm_guard_fail_count >= 10000 || st == ConnectionFsm::State::Closing) {
                    spdlog::warn("Closing connection after prolonged unreadable FSM state "
                                 "(count={}, state={})",
                                 fsm_guard_fail_count, ConnectionFsm::to_string(st));
                    close_connection_socket();
                    break;
                }
                continue;
            }

            auto active_work_snapshot = [&]() {
                const auto inflight = inflight_.load(std::memory_order_acquire);
                if (inflight > 0) {
                    return std::pair<bool, size_t>{true, 0};
                }
                std::lock_guard<std::mutex> lk(ctx_mtx_);
                return std::pair<bool, size_t>{!contexts_.empty(), contexts_.size()};
            };
            const auto [active_work_before_read, _active_ctx_count_before_read] =
                active_work_snapshot();
            const auto completed_request_count =
                completed_requests->load(std::memory_order_acquire);
            const bool single_use_reuse_probe = !active_work_before_read &&
                                                completed_request_count == 1 &&
                                                config_.post_response_reuse_grace.count() > 0;
            const auto read_timeout =
                single_use_reuse_probe
                    ? config_.post_response_reuse_grace
                    : std::chrono::duration_cast<std::chrono::milliseconds>(config_.read_timeout);
            const std::uint32_t idle_timeout_budget =
                single_use_reuse_probe ? 1u : kMaxIdleTimeouts;

            auto read_result =
                co_await read_with_timeout(*sock, boost::asio::buffer(buf), read_timeout);

            if (connection_closing_.load(std::memory_order_acquire)) {
                spdlog::debug("Closing connection: writer latched connection_closing_");
                close_connection_socket();
                break;
            }

            size_t bytes_read = 0;
            if (read_result.timed_out) {
                const uint64_t sock_fd = sock && sock->is_open()
                                             ? static_cast<uint64_t>(sock->native_handle())
                                             : static_cast<uint64_t>(-1);
                spdlog::debug(
                    "Read timeout (persistent) on socket {} after {} ms — keeping connection open",
                    sock_fd, read_timeout.count());
                // Bound idle lifetime to avoid FD/backlog exhaustion if clients vanish silently
                if (++consecutive_idle_timeouts >= idle_timeout_budget) {
                    const auto [has_active, active_ctx_count] = active_work_snapshot();

                    if (has_active) {
                        spdlog::info("Idle timeout hit with active work (inflight={} ctxs={}) "
                                     "after {} timeouts (fd={}); keeping connection open",
                                     inflight_.load(std::memory_order_acquire), active_ctx_count,
                                     consecutive_idle_timeouts, sock_fd);
                        consecutive_idle_timeouts = 0;
                        continue;
                    }

                    spdlog::info(
                        "Closing idle connection after {} consecutive read timeouts (fd={})",
                        consecutive_idle_timeouts, sock_fd);
                    close_connection_socket();
                    break;
                }
                continue;
            } else {
                // Header/payload bytes became available
                const auto& read_ec = read_result.ec;
                if (read_ec) {
                    spdlog::debug("Closing connection: read error {} ({})", read_ec.message(),
                                  read_ec.value());
                    close_connection_socket();
                    break;
                }
                bytes_read = read_result.bytes;
                spdlog::debug("socket.async_read returned {} bytes", bytes_read);
                consecutive_idle_timeouts = 0; // traffic observed, reset idle counter
                if (on_activity && bytes_read > 0) {
                    on_activity();
                }
                if (bytes_read == 0) {
                    spdlog::debug("Closing connection: peer sent EOF");
                    fsm.on_close_request();
                    break;
                }
            }

            if (bytes_read == 0) {
                // Defensive EOF handling
                spdlog::debug("Closing connection: peer sent EOF (0 bytes)");
                fsm.on_close_request();
                break;
            }

            // Drive FSM readable event only if the FSM is still alive
            if (fsm.alive()) {
                fsm.on_readable(bytes_read);
            } else {
                spdlog::debug("Closing connection: FSM not alive during read");
                close_connection_socket();
                break;
            }

            // Feed data to frame reader. Loop to handle multiple frames in one read.
            spdlog::debug("Feeding {} bytes to frame reader", bytes_read);
            size_t feed_offset = 0;
            size_t feed_remaining = bytes_read;
            bool feed_error = false;

            while (feed_remaining > 0 && !feed_error && !should_exit &&
                   !connection_closing_.load(std::memory_order_acquire)) {
                auto feed_result = reader.feed(buf.data() + feed_offset, feed_remaining);
                stats_.bytes_received += feed_result.consumed;
                FsmMetricsRegistry::instance().addBytesReceived(feed_result.consumed);
                spdlog::debug("Frame reader consumed {} bytes, status={}", feed_result.consumed,
                              static_cast<int>(feed_result.status));

                feed_offset += feed_result.consumed;
                feed_remaining -= feed_result.consumed;

                if (feed_result.status == FrameReader::FrameStatus::InvalidFrame) {
                    spdlog::error("Invalid frame received");
                    (void)co_await send_error(*sock, ErrorCode::InvalidArgument,
                                              "Invalid frame format");
                    close_connection_socket();
                    feed_error = true;
                    break;
                }

                if (feed_result.status == FrameReader::FrameStatus::FrameTooLarge) {
                    spdlog::error("Frame too large");
                    (void)co_await send_error(*sock, ErrorCode::InvalidArgument,
                                              "Frame exceeds maximum size");
                    close_connection_socket();
                    feed_error = true;
                    break;
                }

                // If no data was consumed and no frame is ready, we need more data
                if (feed_result.consumed == 0 && !reader.has_frame()) {
                    break;
                }

                // Process complete frames before re-feeding remaining data
                while (reader.has_frame() && !connection_closing_.load(std::memory_order_acquire)) {
                    auto frame_result = reader.get_frame();
                    if (!frame_result) {
                        spdlog::error("Closing connection: failed to get frame: {}",
                                      frame_result.error().message);
                        (void)co_await send_error(*sock, ErrorCode::SerializationError,
                                                  "Failed to get frame");
                        close_connection_socket();
                        should_exit = true;
                        break;
                    }

                    // Parse the frame
                    auto message_result = framer_.parse_frame(frame_result.value());
                    if (!message_result) {
                        spdlog::error("Closing connection: failed to parse frame: {}",
                                      message_result.error().message);
                        // Map parse/serialization errors to ErrorResponse at server boundary.
                        // Try to recover request_id from header for correlation; if unavailable,
                        // use 0.
                        uint64_t correlated_id = 0;
                        if (frame_result &&
                            frame_result.value().size() >= sizeof(MessageFramer::FrameHeader)) {
                            MessageFramer::FrameHeader hdr{};
                            std::memcpy(&hdr, frame_result.value().data(), sizeof(hdr));
                            hdr.from_network();
                            // Only accept valid header for correlation
                            if (hdr.is_valid()) {
                                // request_id lives in payload; we cannot extract it without a
                                // successful decode. Keep 0 here but still send a shaped
                                // ErrorResponse so clients don't hang.
                                correlated_id = 0;
                            }
                        }
                        (void)co_await send_error(*sock, message_result.error().code,
                                                  message_result.error().message, correlated_id);
                        close_connection_socket();
                        should_exit = true;
                        break;
                    }

                    // Extract request from message
                    auto message = std::move(message_result.value());
                    auto* request_ptr = std::get_if<Request>(&message.payload);
                    if (!request_ptr) {
                        spdlog::error("Closing connection: received non-request message");
                        // Correlate error with the observed message requestId and close
                        (void)co_await send_error(*sock, ErrorCode::InvalidArgument,
                                                  "Expected request message", message.requestId);
                        close_connection_socket();
                        should_exit = true;
                        break;
                    }

                    // Inform FSM that a valid request header/body has been parsed
                    if (fsm.alive()) {
                        ConnectionFsm::FrameInfo finfo{};
                        finfo.payload_size = 0; // unknown at this level
                        fsm.on_header_parsed(finfo);
                        fsm.on_body_parsed();
                    }

                    // Handle the request with correlation id
                    // Route through streaming-aware path so FSM transitions are captured
                    spdlog::debug("RequestHandler::handle_connection: Routing request_id={} with "
                                  "expectsStreamingResponse={}",
                                  message.requestId, message.expectsStreamingResponse);
                    if (config_.admission_control) {
                        auto decision = config_.admission_control(*request_ptr);
                        if (decision.has_value()) {
                            stats_.requests_failed++;
                            completed_requests->fetch_add(1, std::memory_order_release);
                            (void)co_await send_error_response(*sock, decision->code,
                                                               decision->message, message.requestId,
                                                               decision->retry, &fsm);
                            continue;
                        }
                    }
                    if (config_.enable_multiplexing) {
                        auto cur = inflight_.load(std::memory_order_relaxed);
                        spdlog::debug("[MUX] req_id={} inflight={}/{}", message.requestId, cur,
                                      config_.max_inflight_per_connection);
                        if (cur >= config_.max_inflight_per_connection) {
                            completed_requests->fetch_add(1, std::memory_order_release);
                            (void)co_await send_error_response(
                                *sock, ErrorCode::ResourceExhausted, "Too many in-flight requests",
                                message.requestId, std::nullopt, &fsm);
                        } else if (find_request_context(message.requestId) != nullptr) {
                            completed_requests->fetch_add(1, std::memory_order_release);
                            (void)co_await send_error_response(
                                *sock, ErrorCode::InvalidArgument, "Duplicate live request_id",
                                message.requestId, std::nullopt, &fsm);
                        } else {
                            inflight_.fetch_add(1, std::memory_order_relaxed);
                            auto request_id = message.requestId;
                            auto expects_streaming = message.expectsStreamingResponse;
                            auto routed_request = std::move(*request_ptr);
                            (void)register_request_context(request_id, routed_request);
                            MuxMetricsRegistry::instance().incrementActiveHandlers(1);
                            const bool long_running_stream =
                                std::holds_alternative<RepairRequest>(routed_request) ||
                                std::holds_alternative<EmbedDocumentsRequest>(routed_request);
                            auto spawn_exec =
                                (long_running_stream && config_.worker_executor)
                                    ? config_.worker_executor
                                : config_.cli_executor
                                    ? config_.cli_executor
                                    : (config_.worker_executor ? config_.worker_executor
                                                               : sock->get_executor());
                            boost::asio::co_spawn(
                                spawn_exec,
                                [self = shared_from_this(), sock, req = std::move(routed_request),
                                 req_id = request_id, expects = expects_streaming,
                                 completed_requests]() -> boost::asio::awaitable<void> {
                                    struct Cleanup {
                                        std::shared_ptr<RequestHandler> self;
                                        uint64_t req_id;
                                        std::shared_ptr<std::atomic<size_t>> completed_requests;
                                        ~Cleanup() {
                                            if (!self) {
                                                return;
                                            }
                                            self->inflight_.fetch_sub(1, std::memory_order_relaxed);
                                            MuxMetricsRegistry::instance().incrementActiveHandlers(
                                                -1);
                                            self->release_request_context(req_id);
                                            if (completed_requests) {
                                                completed_requests->fetch_add(
                                                    1, std::memory_order_release);
                                            }
                                        }
                                    } cleanup{self, req_id, completed_requests};

                                    try {
                                        spdlog::debug("[MUX_SPAWN] req_id={} type={} expects={}",
                                                      req_id, static_cast<int>(getMessageType(req)),
                                                      expects);
                                        auto r = co_await self->handle_streaming_request(
                                            *sock, req, req_id, nullptr, expects);
                                        if (!r) {
                                            spdlog::debug(
                                                "Multiplexed request failed (requestId={}): {}",
                                                req_id, r.error().message);
                                        }
                                    } catch (const std::exception& e) {
                                        spdlog::error("Multiplexed request threw exception "
                                                      "(requestId={}): {}",
                                                      req_id, e.what());
                                    } catch (...) {
                                        log_request_handler_error(
                                            ("Multiplexed request threw unknown exception "
                                             "(requestId=" +
                                             std::to_string(req_id) + ")")
                                                .c_str());
                                    }
                                    co_return;
                                },
                                boost::asio::detached);
                            if (fsm.alive()) {
                                fsm.on_response_complete(false);
                            }
                        }
                    } else {
                        auto routed_request = std::move(*request_ptr);
                        auto requestContext =
                            register_request_context(message.requestId, routed_request);

                        auto watchDone = std::make_shared<std::atomic<bool>>(false);
                        auto watchFired = std::make_shared<std::atomic<bool>>(false);
                        bool watchArmed = false;
                        if (auto* listRequest = std::get_if<ListRequest>(&routed_request);
                            listRequest && listRequest->waitTimeoutMs > 0) {
                            watchArmed = true;
                            std::weak_ptr<boost::asio::local::stream_protocol::socket> weakSock =
                                sock;
                            sock->async_wait(boost::asio::socket_base::wait_read,
                                             [weakSock, requestContext, watchDone,
                                              watchFired](const boost::system::error_code& ec) {
                                                 watchFired->store(true, std::memory_order_release);
                                                 if (watchDone->load(std::memory_order_acquire) ||
                                                     ec == boost::asio::error::operation_aborted) {
                                                     return;
                                                 }
                                                 if (ec) {
                                                     requestContext->cancel();
                                                     return;
                                                 }
                                                 if (auto s = weakSock.lock()) {
                                                     boost::system::error_code availEc;
                                                     const std::size_t avail =
                                                         s->available(availEc);
                                                     if (availEc || avail == 0) {
                                                         requestContext->cancel();
                                                     }
                                                 }
                                             });
                        }

                        struct SequentialCleanup {
                            RequestHandler* self;
                            uint64_t req_id;
                            std::shared_ptr<boost::asio::local::stream_protocol::socket> sock;
                            std::shared_ptr<std::atomic<bool>> watchDone;
                            std::shared_ptr<std::atomic<bool>> watchFired;
                            bool watchArmed;
                            std::shared_ptr<std::atomic<size_t>> completed_requests;
                            ~SequentialCleanup() {
                                if (watchArmed && watchDone) {
                                    watchDone->store(true, std::memory_order_release);
                                    if (sock && sock->is_open() &&
                                        (!watchFired ||
                                         !watchFired->load(std::memory_order_acquire))) {
                                        boost::system::error_code cancelEc;
                                        sock->cancel(cancelEc);
                                    }
                                }
                                if (self) {
                                    self->release_request_context(req_id);
                                }
                                if (completed_requests) {
                                    completed_requests->fetch_add(1, std::memory_order_release);
                                }
                            }
                        } cleanup{this,       message.requestId, sock, watchDone, watchFired,
                                  watchArmed, completed_requests};

                        auto handle_result = co_await handle_streaming_request(
                            *sock, routed_request, message.requestId, &fsm,
                            message.expectsStreamingResponse);
                        if (!handle_result) {
                            // Downgrade common client-initiated close errors to debug to avoid
                            // noisy logs
                            const auto& msg = handle_result.error().message;
                            if (is_client_disconnect(msg)) {
                                spdlog::debug("Request handling ended by client: {}", msg);
                            } else {
                                spdlog::error("Request handling failed: {}", msg);
                            }
                            should_exit = true;
                            break;
                        }
                    }

                    // Defensive: ensure FSM is ready to read the next request on persistent
                    // connections. If the processor didn't drive on_response_complete() for any
                    // reason, normalize state back to Connected.
                    auto s = fsm.state();
                    if (s != ConnectionFsm::State::Connected &&
                        s != ConnectionFsm::State::ReadingHeader) {
                        spdlog::debug("Post-response FSM state was {} — forcing Connected for "
                                      "persistence",
                                      ConnectionFsm::to_string(s));
                        if (fsm.alive()) {
                            fsm.on_response_complete(false);
                        }
                    }
                } // end while (reader.has_frame())
            } // end while (feed_remaining > 0)
            if (feed_error || should_exit)
                break;
        }

        if (connection_closing_.load(std::memory_order_acquire)) {
            close_connection_socket();
        }

        // Close out FSM lifecycle
        if (fsm.alive()) {
            fsm.on_close_request();
        }
        spdlog::debug("Connection handler exiting normally");
    } catch (const std::exception& e) {
        spdlog::error("RequestHandler::handle_connection unhandled exception: {}", e.what());
    } catch (...) {
        log_request_handler_error("RequestHandler::handle_connection unhandled unknown exception");
    }
    connection_closing_.store(true, std::memory_order_release);
    cancelOutstandingRequests();
}

boost::asio::awaitable<Result<void>>
RequestHandler::handle_request(boost::asio::local::stream_protocol::socket& socket,
                               const Request& request, uint64_t request_id) {
    // Always use streaming mode
    co_return co_await handle_streaming_request(socket, request, request_id);
}

boost::asio::awaitable<Result<void>>
RequestHandler::write_message(boost::asio::local::stream_protocol::socket& socket,
                              const Message& message, ConnectionFsm* fsm) {
    // Check if socket is still open before attempting to write
    if (connection_closing_.load(std::memory_order_acquire) || !socket.is_open()) {
        spdlog::debug("write_message: socket is not open, aborting write");
        co_return Error{ErrorCode::NetworkError, "Socket is closed"};
    }

    // Frame entire message and route through unified FairWriter; treat as last
    std::vector<uint8_t> frame;
    frame.reserve(MessageFramer::HEADER_SIZE + 4096);
    auto frame_result = framer_.frame_message_into(message, frame);
    if (!frame_result) {
        co_return frame_result.error();
    }

    // Check frame size doesn't exceed reasonable limits
    constexpr size_t MAX_FRAME_SIZE = 100ULL * 1024 * 1024; // 100MB
    if (frame.size() > MAX_FRAME_SIZE) {
        spdlog::error("write_message: frame size {} exceeds maximum {}", frame.size(),
                      MAX_FRAME_SIZE);
        co_return Error{ErrorCode::InvalidArgument, "Response too large to send"};
    }

    spdlog::debug("[WRITE_MSG] req_id={} enqueuing frame ({} bytes)", message.requestId,
                  frame.size());
    auto enq = enqueue_frame_sync(message.requestId, std::move(frame), /*last=*/true, fsm);
    if (!enq) {
        spdlog::warn("[WRITE_MSG] req_id={} enqueue failed: {}", message.requestId,
                     enq.error().message);
        co_return enq.error();
    }
    if (enq.value()) {
        spdlog::debug("[WRITE_MSG] req_id={} starting writer_drain", message.requestId);
        auto drain_res = co_await fair_writer_->drain(socket, fsm);
        if (!drain_res) {
            co_return drain_res.error();
        }
    } else {
        spdlog::debug("[WRITE_MSG] req_id={} writer already running", message.requestId);
    }
    co_return Result<void>();
}

FairWriter::Config RequestHandler::make_writer_config() const {
    FairWriter::Config wc;
    wc.per_request_queue_cap = config_.per_request_queue_cap;
    wc.total_queued_bytes_cap = config_.total_queued_bytes_cap;
    wc.writer_budget_bytes_per_turn = config_.writer_budget_bytes_per_turn;
    wc.writer_budget_ref = config_.writer_budget_ref;
    wc.write_timeout = std::chrono::duration_cast<std::chrono::milliseconds>(config_.write_timeout);
    return wc;
}

std::function<void(std::size_t)> RequestHandler::make_frame_written_callback() {
    return [this](std::size_t bytes) {
        stats_.bytes_sent.fetch_add(bytes, std::memory_order_relaxed);
        FsmMetricsRegistry::instance().incrementPayloadWrites(1);
        FsmMetricsRegistry::instance().addBytesSent(bytes);
        notify_write_activity();
    };
}

std::function<void()> RequestHandler::make_write_failed_callback() {
    return [this]() { notify_write_failed(); };
}

} // namespace yams::daemon
