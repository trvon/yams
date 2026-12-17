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
void log_request_handler_debug(const char* message) noexcept {
    try {
        spdlog::debug("{}", message);
    } catch (...) {
        // Diagnostics must not interrupt connection cleanup or error delivery.
        return;
    }
}

void log_request_handler_debug(const char* message, const std::exception& e) noexcept {
    try {
        spdlog::debug("{}: {}", message, e.what());
    } catch (...) {
        return;
    }
}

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

bool is_control_request(const Request& request) noexcept {
    return std::holds_alternative<ShutdownRequest>(request) ||
           std::holds_alternative<PingRequest>(request) ||
           std::holds_alternative<StatusRequest>(request) ||
           std::holds_alternative<GetStatsRequest>(request) ||
           std::holds_alternative<PrepareSessionRequest>(request);
}

Result<void> check_fsm_can_write(ConnectionFsm* fsm, uint64_t request_id, const char* context,
                                 const char* error_prefix) {
    if (!fsm) {
        return Result<void>();
    }
    try {
        fsm_helpers::require_can_write(*fsm, context);
        return Result<void>();
    } catch (const std::exception& ex) {
        spdlog::error("FSM write guard failed ({}, request_id={}): {}", context, request_id,
                      ex.what());
        return Error{ErrorCode::InternalError, std::string{error_prefix} + ex.what()};
    }
}

// Race an async operation against a steady_timer without Boost.Asio experimental APIs.
// start_op receives a completion callback `void(ResultT)` to invoke when the operation finishes.
template <typename ResultT, typename Executor, typename StartOp>
boost::asio::awaitable<std::variant<ResultT, bool>>
await_with_timeout(Executor executor, std::chrono::milliseconds timeout, StartOp&& start_op) {
    using RaceResult = std::variant<ResultT, bool>;
    co_return co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable),
                                                   void(std::exception_ptr, RaceResult)>(
        [executor, timeout, start_op = std::forward<StartOp>(start_op)](auto handler) mutable {
            auto completed = std::make_shared<std::atomic<bool>>(false);
            auto timer = std::make_shared<boost::asio::steady_timer>(executor);
            timer->expires_after(timeout);

            using HandlerT = std::decay_t<decltype(handler)>;
            auto handlerPtr = std::make_shared<HandlerT>(std::move(handler));
            auto completion_exec = boost::asio::get_associated_executor(*handlerPtr, executor);

            timer->async_wait(
                [completed, handlerPtr, completion_exec](const boost::system::error_code& ec) {
                    if (ec == boost::asio::error::operation_aborted) {
                        return;
                    }
                    if (!completed->exchange(true, std::memory_order_acq_rel)) {
                        boost::asio::post(completion_exec, [h = std::move(*handlerPtr)]() mutable {
                            std::move(h)(std::exception_ptr{},
                                         RaceResult(std::in_place_index<1>, true));
                        });
                    }
                });

            start_op([timer, completed, handlerPtr, completion_exec](ResultT result) mutable {
                if (!completed->exchange(true, std::memory_order_acq_rel)) {
                    timer->cancel();
                    boost::asio::post(completion_exec, [h = std::move(*handlerPtr),
                                                        r = std::move(result)]() mutable {
                        std::move(h)(std::exception_ptr{},
                                     RaceResult(std::in_place_index<0>, std::move(r)));
                    });
                }
            });
        },
        boost::asio::use_awaitable);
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

// Bounded thread-safe event channel shared between a blocking producer thread and an
// async Boost.Asio consumer coroutine (used by RepairRequest & EmbedDocumentsRequest).
struct ProducerEventStream {
    static constexpr std::size_t kMaxQueuedEvents = 4096;

    enum class PollKind { Empty, Event, Final };
    struct PollResult {
        PollKind kind{PollKind::Empty};
        Response response{};
    };

    explicit ProducerEventStream(std::shared_ptr<RequestContext> ctx)
        : request_context_(std::move(ctx)) {}

    void emit(Response event) {
        std::lock_guard<std::mutex> lk(mu_);
        if (aborted_) {
            return;
        }
        if (queued_.size() >= kMaxQueuedEvents) {
            queued_.pop_front();
        }
        queued_.emplace_back(std::move(event));
    }

    void finish(Response final_response) {
        std::lock_guard<std::mutex> lk(mu_);
        if (!aborted_) {
            final_ = std::move(final_response);
            done_ = true;
        }
    }

    void finish_error(ErrorCode code, std::string message) {
        finish(Response{yams::daemon::dispatch::makeErrorResponse(code, std::move(message))});
    }

    void abort() {
        if (request_context_) {
            request_context_->canceled.store(true, std::memory_order_relaxed);
        }
        std::lock_guard<std::mutex> lk(mu_);
        aborted_ = true;
        queued_.clear();
    }

    PollResult poll() {
        std::lock_guard<std::mutex> lk(mu_);
        if (aborted_) {
            return {};
        }
        if (!queued_.empty()) {
            PollResult res{PollKind::Event, std::move(queued_.front())};
            queued_.pop_front();
            return res;
        }
        if (done_ && final_.has_value()) {
            PollResult res{PollKind::Final, std::move(*final_)};
            final_.reset();
            return res;
        }
        return {};
    }

private:
    std::shared_ptr<RequestContext> request_context_;
    std::mutex mu_;
    std::deque<Response> queued_;
    std::optional<Response> final_;
    bool done_{false};
    bool aborted_{false};
};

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

boost::asio::awaitable<Response> RequestHandler::process_request(const Request& request) {
    if (processor_) {
        co_return co_await processor_->process(request);
    }

    co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotImplemented,
                                                        "Request processor not set");
}

bool RequestHandler::can_stream_request(const Request& request) const {
    if (!processor_) {
        return false;
    }

    // Check if streaming is enabled in config
    if (!config_.enable_streaming) {
        return false;
    }

    // Check if the processor supports streaming for this request type
    return processor_->supports_streaming(request);
}

boost::asio::awaitable<Result<void>>
RequestHandler::handle_streaming_request(boost::asio::local::stream_protocol::socket& socket,
                                         const Request& request, uint64_t request_id,
                                         ConnectionFsm* fsm, bool client_expects_streaming) {
    using boost::asio::use_awaitable;
    auto start_time = std::chrono::steady_clock::now();

    try {
        // Check socket is open before processing (check atomic flag first to avoid TSAN race)
        if (connection_closing_.load(std::memory_order_acquire) || !socket.is_open()) {
            spdlog::debug("handle_streaming_request: socket closed before processing request_id={}",
                          request_id);
            co_return Error{ErrorCode::NetworkError, "Socket closed"};
        }

        // Signal worker job start/end for metrics tracking (poolActive, poolPosted, poolCompleted)
        if (config_.worker_job_signal)
            config_.worker_job_signal(true);
        auto job_cleanup = [this]() {
            if (config_.worker_job_signal)
                config_.worker_job_signal(false);
        };
        // Ensure signal(false) fires on all exit paths (co_return, exception)
        struct JobGuard {
            std::function<void()> fn;
            ~JobGuard() {
                if (fn)
                    fn();
            }
        } job_guard{std::move(job_cleanup)};

        const bool is_health_check = std::holds_alternative<PingRequest>(request) ||
                                     std::holds_alternative<StatusRequest>(request);
        struct RequestCounterGuard {
            explicit RequestCounterGuard(std::atomic<uint64_t>* requestCounter)
                : counter(requestCounter) {
                if (counter)
                    counter->fetch_add(1, std::memory_order_relaxed);
            }
            ~RequestCounterGuard() {
                if (counter)
                    counter->fetch_sub(1, std::memory_order_relaxed);
            }
            std::atomic<uint64_t>* counter;
        };
        RequestCounterGuard health_guard{is_health_check ? config_.health_check_counter : nullptr};
        RequestCounterGuard non_health_guard{
            is_health_check ? nullptr : config_.active_non_health_request_counter};

        // Use a request-scoped processor instance for streaming paths.
        // The shared handler-level StreamingRequestProcessor stores mutable per-request state
        // (pending_request_, mode_, chunk cursors). Under multiplexed concurrent requests,
        // sharing that instance can corrupt state across requests. Build a fresh wrapper
        // per request when dispatcher_ is available so streaming state is isolated.
        std::shared_ptr<RequestProcessor> proc = processor_;
        if (dispatcher_ && dispatcherAdapter_) {
            proc = std::make_shared<StreamingRequestProcessor>(dispatcherAdapter_, config_);
        }
        spdlog::debug("handle_streaming_request: processor type={} for request_id={}",
                      proc ? typeid(RequestProcessor).name() : "null", request_id);

        // Process the request. Respect the client's streaming hint strictly:
        // - If the client does NOT expect streaming, always take the unary path so a single
        //   complete frame is returned (prevents hanging unary clients on header-only frames).
        // - Certain control requests should always be unary regardless of client hint
        //   (Status, Ping, Shutdown, GetStats) to guarantee immediate completion.
        // - If the client expects streaming and the request can benefit from it, prefer streaming
        //   unless readiness forces unary.
        spdlog::debug("handle_streaming_request: preparing processing path (request_id={}, "
                      "client_expects_streaming={}, request_type={})",
                      request_id, client_expects_streaming, request.index());
        std::optional<Response> response_opt;

        // Force streaming for long-running progress-producing requests so they cannot fall back
        // to legacy unary execution on the IPC request pool.
        const bool force_streaming = std::holds_alternative<RepairRequest>(request) ||
                                     std::holds_alternative<EmbedDocumentsRequest>(request);

        // Always-unary requests (control/health) regardless of client hint
        const bool always_unary = is_control_request(request);

        if ((!client_expects_streaming && !force_streaming) || always_unary) {
            spdlog::debug("[HSR] req_id={} taking unary path", request_id);
            response_opt = co_await proc->process(request);
            spdlog::debug("[HSR] req_id={} process returned has_value={}", request_id,
                          response_opt.has_value());
        } else {
            // Default behavior: attempt streaming (processor may return std::nullopt to indicate
            // chunked mode) so header is emitted early and progress can be delivered.
            spdlog::debug("[HSR] req_id={} taking STREAMING path (type={})", request_id,
                          request.index());
            response_opt = co_await proc->process_streaming(request);
            spdlog::debug("[HSR] req_id={} process_streaming returned has_value={}", request_id,
                          response_opt.has_value());
        }

        spdlog::debug(
            "handle_streaming_request: process_streaming returned has_value={} for request_id={}",
            response_opt.has_value(), request_id);
        if (!response_opt.has_value()) {
            // No response means we should use the streaming interface
            // Force streaming for stream-capable requests to guarantee header-first behavior
            bool can_stream = can_stream_request(request);
            spdlog::debug("[HSR] req_id={} streaming mode: can_stream={}", request_id, can_stream);
            if (proc && can_stream) {
                spdlog::debug("[HSR] req_id={} entering stream_chunks", request_id);
                // Inform FSM we are transitioning to write header for streaming
                if (fsm) {
                    ConnectionFsm::FrameInfo finfo{};
                    finfo.payload_size = 0; // header-only
                    fsm->on_header_parsed(finfo);
                }
                if (auto guard = check_fsm_can_write(fsm, request_id,
                                                     "handle_streaming_request:enter_streaming",
                                                     "Invalid state for streaming: ");
                    !guard) {
                    co_return guard.error();
                }
                Result<void> stream_result =
                    co_await stream_chunks(socket, request, request_id, proc, fsm);
                record_request_latency(start_time);
                co_return stream_result;
            }

            record_request_latency(start_time);
            co_return Result<void>();
        }

        // We have a complete response. Honor the client's streaming expectation:
        // - If the client does NOT expect streaming or this is a control/health request,
        //   emit a single non-chunked frame (classic unary semantics).
        // - Otherwise, write header + immediate final chunk (one-shot streaming) so clients
        //   consuming streaming APIs can start reading as soon as the header is available.
        auto& response = response_opt.value();
        const bool is_control = is_control_request(request);
        // Force unary mode for GetResponse and CatResponse to avoid header/data frame split
        const bool force_unary_response = std::holds_alternative<GetResponse>(response) ||
                                          std::holds_alternative<CatResponse>(response);
        if (!client_expects_streaming || is_control || force_unary_response) {
            spdlog::debug("handle_streaming_request: writing classic unary (request_id={} type={} "
                          "expects_streaming={} is_control={} force_unary={})",
                          request_id, static_cast<int>(getMessageType(response)),
                          client_expects_streaming, is_control, force_unary_response);
            Message response_msg;
            response_msg.version = PROTOCOL_VERSION;
            response_msg.requestId = request_id;
            response_msg.timestamp = std::chrono::steady_clock::now();
            response_msg.payload = response;
            if (auto guard = check_fsm_can_write(fsm, request_id,
                                                 "handle_streaming_request:write_complete_unary",
                                                 "Invalid state before complete unary write: ");
                !guard) {
                co_return guard.error();
            }
            auto write_result = co_await write_message(socket, response_msg, fsm);
            if (!write_result) {
                co_return write_result.error();
            }
        } else {
            spdlog::debug(
                "handle_streaming_request: one-shot streaming response type={} (request_id={})",
                static_cast<int>(getMessageType(response)), request_id);

            Response header_response;
            try {
                header_response = response;
            } catch (const std::exception& ex) {
                log_request_handler_debug(
                    "handle_streaming_request: failed to copy response into streaming header", ex);
                if (std::holds_alternative<GetResponse>(response)) {
                    header_response = GetResponse{};
                } else if (std::holds_alternative<CatResponse>(response)) {
                    header_response = CatResponse{};
                } else {
                    header_response = SuccessResponse{"Header"};
                }
            }

            if (auto* get_resp = std::get_if<GetResponse>(&header_response)) {
                if (const auto* orig_resp = std::get_if<GetResponse>(&response)) {
                    *get_resp = *orig_resp;
                    get_resp->content.clear();
                    get_resp->hasContent = false;
                }
            } else if (auto* cat_resp = std::get_if<CatResponse>(&header_response)) {
                if (const auto* orig_resp = std::get_if<CatResponse>(&response)) {
                    *cat_resp = *orig_resp;
                    cat_resp->content.clear();
                    cat_resp->hasContent = false;
                }
            } else if (auto* list_resp = std::get_if<ListResponse>(&header_response)) {
                list_resp->items.clear();
            } else if (auto* search_resp = std::get_if<SearchResponse>(&header_response)) {
                search_resp->results.clear();
            }

            if (auto guard =
                    check_fsm_can_write(fsm, request_id, "handle_streaming_request:write_header",
                                        "Invalid state before header write: ");
                !guard) {
                co_return guard.error();
            }
            spdlog::debug("handle_streaming_request: writing header for request_id={} type={}",
                          request_id, static_cast<int>(getMessageType(header_response)));
            auto hdr_res = co_await write_header(socket, header_response, request_id, true, fsm);
            if (!hdr_res) {
                spdlog::debug("handle_streaming_request: write_header failed (request_id={}): {}",
                              request_id, hdr_res.error().message);
                co_return hdr_res.error();
            }
            if (fsm)
                fsm->on_stream_next(false);

            auto chk_res = co_await write_chunk(socket, response, request_id, true, true, fsm);
            if (!chk_res) {
                spdlog::debug("handle_streaming_request: write_chunk failed (request_id={}): {}",
                              request_id, chk_res.error().message);
                co_return chk_res.error();
            }
        }

        if (fsm) {
            fsm->on_response_complete(false);
            spdlog::debug("one-shot streaming complete: fsm_state={} request_id={}",
                          ConnectionFsm::to_string(fsm->state()), request_id);
        }
        spdlog::debug("keeping socket open after response (request_id={})", request_id);
        record_request_latency(start_time);

        co_return Result<void>();
    } catch (const std::exception& e) {
        stats_.requests_failed++;
        spdlog::error("Exception handling streaming request: {}", e.what());
        co_return Error{ErrorCode::InternalError, e.what()};
    }
}

boost::asio::awaitable<Result<void>>
RequestHandler::write_header(boost::asio::local::stream_protocol::socket& socket, Response response,
                             uint64_t request_id, bool flush, ConnectionFsm* fsm) {
    (void)flush;
    // Create message envelope for response header
    Message response_msg;
    response_msg.version = PROTOCOL_VERSION;
    response_msg.requestId = request_id;
    response_msg.timestamp = std::chrono::steady_clock::now();
    response_msg.payload = std::move(response);
    // Debug header write (shows message type)
    spdlog::debug("stream: write_header req_id={} type={}", request_id,
                  static_cast<int>(getMessageType(std::get<Response>(response_msg.payload))));
    // Early check: if socket is closed, abort immediately (check atomic flag first to avoid TSAN
    // race)
    if (connection_closing_.load(std::memory_order_acquire) || !socket.is_open()) {
        co_return Error{ErrorCode::NetworkError, "Socket closed before write_header"};
    }

    // Frame header and route through unified FairWriter
    std::vector<uint8_t> frame;
    frame.reserve(MessageFramer::HEADER_SIZE + 1024);
    auto framed = framer_.frame_message_header_into(response_msg, frame);
    if (!framed) {
        co_return framed.error();
    }
    spdlog::debug("[WRITE_HDR] req_id={} enqueueing frame ({} bytes)", request_id, frame.size());
    auto enq = enqueue_frame_sync(request_id, std::move(frame), /*last=*/false, fsm);
    if (!enq) {
        spdlog::warn("[WRITE_HDR] req_id={} enqueue failed: {}", request_id, enq.error().message);
        if (enq.error().code == ErrorCode::RateLimited ||
            enq.error().code == ErrorCode::ResourceExhausted) {
            // Write error to client, then propagate backpressure error to stop streaming
            auto immediate_res = co_await write_error_immediate(
                socket, request_id, enq.error().code, enq.error().message, std::nullopt, fsm);
            if (!immediate_res) {
                co_return immediate_res.error();
            }
            co_return enq.error();
        }
        co_return enq.error();
    }
    spdlog::debug("[WRITE_HDR] req_id={} enqueue returned should_start={}", request_id,
                  enq.value());
    if (enq.value()) {
        spdlog::debug("[WRITE_HDR] req_id={} starting writer_drain", request_id);
        auto drain_res = co_await fair_writer_->drain(socket, fsm);
        spdlog::debug("[WRITE_HDR] req_id={} writer_drain completed", request_id);
        if (!drain_res) {
            co_return drain_res.error();
        }
    }
    co_return Result<void>{};
}

boost::asio::awaitable<Result<void>>
RequestHandler::write_chunk(boost::asio::local::stream_protocol::socket& socket, Response response,
                            uint64_t request_id, bool last_chunk, bool flush, ConnectionFsm* fsm) {
    (void)flush;
    // Early check: if socket is closed, abort immediately (check atomic flag first to avoid TSAN
    // race)
    if (connection_closing_.load(std::memory_order_acquire) || !socket.is_open()) {
        co_return Error{ErrorCode::NetworkError, "Socket closed before write_chunk"};
    }
    // Create message envelope for response chunk
    Message response_msg;
    response_msg.version = PROTOCOL_VERSION;
    response_msg.requestId = request_id;
    response_msg.timestamp = std::chrono::steady_clock::now();
    response_msg.payload = std::move(response);

    spdlog::debug("[WRITE_CHUNK] req_id={} last={}", request_id, last_chunk);
    std::vector<uint8_t> frame;
    frame.reserve(MessageFramer::HEADER_SIZE + config_.chunk_size + 1024);
    auto framed = framer_.frame_message_chunk_into(response_msg, frame, last_chunk);
    if (!framed) {
        co_return framed.error();
    }
    spdlog::debug("[WRITE_CHUNK] req_id={} enqueueing frame ({} bytes)", request_id, frame.size());
    auto enq = enqueue_frame_sync(request_id, std::move(frame), last_chunk, fsm);
    if (!enq) {
        spdlog::warn("[WRITE_CHUNK] req_id={} enqueue failed: {}", request_id, enq.error().message);
        if (enq.error().code == ErrorCode::RateLimited ||
            enq.error().code == ErrorCode::ResourceExhausted) {
            // Write error to client, then propagate backpressure error to stop producer
            auto immediate_res = co_await write_error_immediate(
                socket, request_id, enq.error().code, enq.error().message, std::nullopt, fsm);
            if (!immediate_res) {
                co_return immediate_res.error();
            }
            // Even if write succeeded, propagate original error to stop streaming loop
            co_return enq.error();
        }
        co_return enq.error();
    }
    spdlog::debug("[WRITE_CHUNK] req_id={} enqueue returned should_start={}", request_id,
                  enq.value());
    if (enq.value()) {
        spdlog::debug("[WRITE_CHUNK] req_id={} starting writer_drain", request_id);
        auto drain_res = co_await fair_writer_->drain(socket, fsm);
        spdlog::debug("[WRITE_CHUNK] req_id={} writer_drain completed", request_id);
        if (!drain_res) {
            co_return drain_res.error();
        }
    }
    co_return Result<void>{};
}

Result<bool> RequestHandler::enqueue_frame_sync(uint64_t request_id, std::vector<uint8_t> frame,
                                                bool last, ConnectionFsm* fsm) {
    const auto sz = frame.size();
    auto result = fair_writer_->enqueue(request_id, std::move(frame), last, fsm);
    if (result) {
        // Update per-request context counters. RequestHandler state, updated
        // after the writer accepted the frame: pre-extraction this ran under
        // rr_mutex_ (nested ctx_mtx_), but no reader observes the pairing and
        // FairWriter deliberately knows nothing about contexts_.
        std::lock_guard<std::mutex> lk(ctx_mtx_);
        auto it = contexts_.find(request_id);
        if (it != contexts_.end()) {
            it->second->frames_enqueued.fetch_add(1, std::memory_order_relaxed);
            it->second->bytes_enqueued.fetch_add(sz, std::memory_order_relaxed);
        }
    }
    return result;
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

// Priority bypass error write used when normal enqueueing is denied due to caps.
// Routes through FairWriter::enqueue_priority so bytes never interleave with an
// active FairWriter::drain() while still bypassing per-request / total byte caps.
boost::asio::awaitable<Result<void>> RequestHandler::write_error_immediate(
    boost::asio::local::stream_protocol::socket& socket, uint64_t request_id, ErrorCode code,
    const std::string& message, std::optional<ErrorResponse::RetryInfo> retry, ConnectionFsm* fsm) {
    // Early check: if socket is closed, abort immediately (check atomic flag first to avoid TSAN
    // race)
    if (connection_closing_.load(std::memory_order_acquire) || !socket.is_open()) {
        co_return Error{ErrorCode::NetworkError, "Socket closed before write_error_immediate"};
    }
    // FSM guard
    if (fsm) {
        try {
            fsm_helpers::require_can_write(*fsm, "write_error_immediate");
        } catch (const std::exception& ex) {
            co_return Error{ErrorCode::InternalError,
                            std::string{"FSM not writeable for immediate error: "} + ex.what()};
        }
    }
    ErrorResponse err;
    err.code = code;
    err.message = message;
    err.retry = std::move(retry);
    Message m;
    m.version = PROTOCOL_VERSION;
    m.requestId = request_id;
    m.timestamp = std::chrono::steady_clock::now();
    m.payload = Response(err);
    std::vector<uint8_t> frame;
    frame.reserve(MessageFramer::HEADER_SIZE + 512);
    auto framed = framer_.frame_message_into(m, frame);
    if (!framed) {
        co_return framed.error();
    }
    auto enq = fair_writer_->enqueue_priority(request_id, std::move(frame), fsm);
    if (!enq) {
        co_return enq.error();
    }
    if (enq.value()) {
        auto drain_res = co_await fair_writer_->drain(socket, fsm);
        if (!drain_res) {
            co_return drain_res.error();
        }
    }
    co_return Result<void>{};
}

boost::asio::awaitable<Result<void>>
RequestHandler::stream_chunks(boost::asio::local::stream_protocol::socket& socket,
                              const Request& request, uint64_t request_id,
                              std::shared_ptr<RequestProcessor> processor, ConnectionFsm* fsm) {
    using boost::asio::use_awaitable;

    // First, send a header-only response to tell client to expect chunks
    Response headerResponse;
    if (std::holds_alternative<SearchRequest>(request)) {
        SearchResponse searchHeader;
        searchHeader.totalCount = 0;
        searchHeader.elapsed = std::chrono::milliseconds(0);
        headerResponse = searchHeader;
    } else if (std::holds_alternative<ListRequest>(request)) {
        ListResponse listHeader;
        listHeader.totalCount = 0;
        headerResponse = listHeader;
    } else if (std::holds_alternative<GrepRequest>(request)) {
        GrepResponse grepHeader;
        grepHeader.totalMatches = 0;
        grepHeader.filesSearched = 0;
        headerResponse = grepHeader;
    } else {
        headerResponse = SuccessResponse{"Streaming response"};
    }

    if (auto guard = check_fsm_can_write(fsm, request_id, "stream_chunks:write_header",
                                         "Invalid state before streaming header: ");
        !guard) {
        co_return guard.error();
    }
    auto header_result = co_await write_header(socket, headerResponse, request_id, true, fsm);
    if (!header_result) {
        spdlog::warn("[STREAM] req_id={} write_header failed: {}", request_id,
                     header_result.error().message);
        co_return header_result.error();
    }
    if (fsm) {
        fsm->on_stream_next(false);
    }

    bool last_chunk_received = false;
    size_t chunk_count = 0;
    bool ttfb_recorded = false;
    auto header_time = std::chrono::steady_clock::now();
    StreamMetricsRegistry::instance().incStreams(1);

    // Unified consumer loop for blocking producer-thread streams (EmbedDocuments & Repair).
    auto drive_producer_stream =
        [&](const char* stream_label, std::shared_ptr<ProducerEventStream> state,
            std::thread& producer) -> boost::asio::awaitable<Result<void>> {
        auto abort_and_detach = [&]() {
            state->abort();
            if (producer.joinable()) {
                producer.detach();
            }
        };
        const auto wait_timeout = config_.stream_chunk_timeout;
        auto next_keepalive = std::chrono::steady_clock::now() + wait_timeout;
        while (true) {
            auto cancel_result = co_await maybe_write_canceled_stream_response(
                socket, request_id, [state]() { state->abort(); }, fsm);
            if (!cancel_result) {
                abort_and_detach();
                co_return cancel_result.error();
            }
            if (cancel_result.value()) {
                abort_and_detach();
                co_return Result<void>();
            }

            auto polled = state->poll();
            if (polled.kind == ProducerEventStream::PollKind::Event) {
                auto wr = co_await write_chunk(socket, std::move(polled.response), request_id,
                                               /*last_chunk=*/false, /*flush=*/true, fsm);
                if (!wr) {
                    abort_and_detach();
                    co_return wr.error();
                }
                chunk_count++;
                next_keepalive = std::chrono::steady_clock::now() + wait_timeout;
                continue;
            }
            if (polled.kind == ProducerEventStream::PollKind::Final) {
                auto wr = co_await write_chunk(socket, std::move(polled.response), request_id,
                                               /*last_chunk=*/true, /*flush=*/true, fsm);
                if (producer.joinable()) {
                    producer.join();
                }
                if (!wr) {
                    state->abort();
                    co_return wr.error();
                }
                chunk_count++;
                break;
            }

            auto sleep_poll = [&](std::chrono::milliseconds delay) -> boost::asio::awaitable<void> {
                boost::asio::steady_timer poll_timer(co_await boost::asio::this_coro::executor);
                poll_timer.expires_after(delay);
                boost::system::error_code timer_ec;
                co_await poll_timer.async_wait(
                    boost::asio::redirect_error(boost::asio::use_awaitable, timer_ec));
            };

            if (wait_timeout.count() > 0) {
                const auto now = std::chrono::steady_clock::now();
                if (now < next_keepalive) {
                    co_await sleep_poll(std::min<std::chrono::milliseconds>(
                        std::chrono::milliseconds(25),
                        std::chrono::duration_cast<std::chrono::milliseconds>(next_keepalive -
                                                                              now)));
                    continue;
                }
                SuccessResponse ok{"keepalive"};
                auto wr = co_await write_chunk(socket, Response{std::move(ok)}, request_id,
                                               /*last_chunk=*/false, /*flush=*/true, fsm);
                if (!wr) {
                    abort_and_detach();
                    co_return wr.error();
                }
                chunk_count++;
                next_keepalive = std::chrono::steady_clock::now() + wait_timeout;
            } else {
                co_await sleep_poll(std::chrono::milliseconds(25));
            }
        }
        spdlog::debug("Sent {} {} chunks (request_id={})", chunk_count, stream_label, request_id);
        co_return Result<void>();
    };

    if (std::holds_alternative<EmbedDocumentsRequest>(request)) {
        ServiceManager* sm = dispatcher_ ? dispatcher_->getServiceManager() : nullptr;
        if (!sm) {
            auto err = yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                                                 "ServiceManager not available");
            (void)co_await write_chunk(socket, Response{std::move(err)}, request_id,
                                       /*last_chunk=*/true, /*flush=*/true, fsm);
            co_return Result<void>();
        }

        auto requestContext = find_request_context(request_id);
        auto state = std::make_shared<ProducerEventStream>(requestContext);
        auto contentStore = sm->getContentStore();
        auto metadataRepo = sm->getMetadataRepo();
        auto modelProvider = sm->getModelProvider();
        auto contentExtractors = sm->getContentExtractors();
        auto req = std::get<EmbedDocumentsRequest>(request);

        std::thread producer([state, sm, req = std::move(req), contentStore, metadataRepo,
                              modelProvider, contentExtractors, requestContext,
                              workerSignal = config_.worker_job_signal]() mutable {
            try {
                if (workerSignal) {
                    workerSignal(true);
                }
                struct SignalGuard {
                    std::function<void(bool)> fn;
                    ~SignalGuard() {
                        if (fn)
                            fn(false);
                    }
                } signal_guard{workerSignal};

                try {
                    if (sm->getEmbeddingProviderFsmSnapshot().state ==
                        EmbeddingProviderState::Degraded) {
                        state->finish_error(ErrorCode::InvalidState,
                                            "Embedding generation disabled: provider degraded");
                        return;
                    }
                } catch (...) {
                    log_request_handler_debug("Could not read embedding-provider state");
                }

                if (!modelProvider || !modelProvider->isAvailable()) {
                    state->finish_error(ErrorCode::NotInitialized, "Model provider not available");
                    return;
                }
                if (!contentStore) {
                    state->finish_error(ErrorCode::NotInitialized, "Content store not available");
                    return;
                }
                if (!metadataRepo) {
                    state->finish_error(ErrorCode::NotInitialized,
                                        "Metadata repository not available");
                    return;
                }

                std::string modelName = req.modelName;
                if (modelName.empty()) {
                    try {
                        modelName = sm->resolvePreferredModel();
                    } catch (...) {
                        log_request_handler_debug("Preferred model lookup failed; trying fallback");
                    }
                }
                if (modelName.empty()) {
                    try {
                        modelName = sm->getEmbeddingModelName();
                    } catch (...) {
                        log_request_handler_debug("Configured embedding model lookup failed");
                    }
                }
                if (modelName.empty()) {
                    state->finish_error(ErrorCode::NotInitialized, "No embedding model configured");
                    return;
                }

                EmbeddingEvent started;
                started.modelName = modelName;
                started.total = req.documentHashes.size();
                started.phase = "started";
                started.message = "embedding repair started";
                state->emit(Response{std::move(started)});

                yams::repair::EmbeddingRepairConfig repairConfig;
                repairConfig.batchSize = req.batchSize;
                repairConfig.skipExisting = req.skipExisting;
                try {
                    repairConfig.dataPath = sm->getResolvedDataDir();
                } catch (...) {
                    spdlog::debug("Embedding repair: resolved data directory unavailable");
                }
                if (const auto policy = sm->getResolvedEmbeddingConfig()) {
                    repairConfig.preferredModel = policy->preferredModel;
                    repairConfig.repairLockTimeoutMs = policy->runtime.repairLockTimeoutMs.value_or(
                        repairConfig.repairLockTimeoutMs);
                }
                if (requestContext) {
                    repairConfig.cancelRequested = &requestContext->canceled;
                }

                auto progress = [state, &modelName](size_t current, size_t total,
                                                    const std::string& details) {
                    EmbeddingEvent ev;
                    ev.modelName.append(modelName.data(), modelName.size());
                    ev.processed = current;
                    ev.total = total;
                    ev.phase = "working";
                    ev.message = details;
                    state->emit(Response{std::move(ev)});
                };

                yams::repair::BeginBulkIngestCallback beginBulkIngest;
                if (auto coord = sm->getVectorIndexCoordinator()) {
                    beginBulkIngest = [coord]() -> yams::repair::BulkIngestLease {
                        auto scope =
                            std::make_shared<yams::daemon::VectorIndexCoordinator::BulkScope>(
                                coord->beginBulkIngest(
                                    yams::daemon::RebuildReason::EmbeddingBatch));
                        return yams::repair::BulkIngestLease{
                            [scope = std::move(scope)]() mutable { scope.reset(); }};
                    };
                }
                auto stats = yams::repair::repairMissingEmbeddings(
                    contentStore, metadataRepo, modelProvider, modelName, repairConfig,
                    req.documentHashes, progress, contentExtractors, std::move(beginBulkIngest));
                if (!stats) {
                    state->finish_error(stats.error().code, stats.error().message);
                    return;
                }

                const auto& value = stats.value();
                if (!req.documentHashes.empty() && value.documentsProcessed == 0) {
                    state->finish_error(
                        ErrorCode::NotFound,
                        "No requested documents were found in the daemon metadata repository");
                    return;
                }

                EmbeddingEvent completed;
                completed.modelName = modelName;
                completed.processed = value.documentsProcessed;
                completed.total = value.documentsProcessed;
                completed.success = value.embeddingsGenerated;
                completed.failure = value.failedOperations;
                completed.inserted = value.embeddingsGenerated;
                completed.phase = "completed";
                completed.message = "embedding repair completed";
                state->emit(Response{std::move(completed)});

                EmbedDocumentsResponse resp;
                resp.requested = value.documentsProcessed;
                resp.embedded = value.embeddingsGenerated;
                resp.skipped = value.embeddingsSkipped;
                resp.failed = value.failedOperations;
                state->finish(Response{std::move(resp)});
            } catch (const std::exception& e) {
                state->finish_error(ErrorCode::InternalError,
                                    std::string("Embedding repair failed: ") + e.what());
            } catch (...) {
                state->finish_error(ErrorCode::InternalError, "Embedding repair failed");
            }
        });

        auto stream_res = co_await drive_producer_stream("embed-doc", state, producer);
        if (!stream_res) {
            co_return stream_res.error();
        }
        last_chunk_received = true;
    }

    if (std::holds_alternative<RepairRequest>(request)) {
        ServiceManager* sm = dispatcher_ ? dispatcher_->getServiceManager() : nullptr;
        auto rs = sm ? sm->getRepairServiceShared() : std::shared_ptr<RepairService>{};
        if (!rs) {
            auto err = yams::daemon::dispatch::makeErrorResponse(
                ErrorCode::NotInitialized,
                "RepairService not available; is the daemon fully initialized?");
            (void)co_await write_chunk(socket, Response{std::move(err)}, request_id,
                                       /*last_chunk=*/true, /*flush=*/true, fsm);
            co_return Result<void>();
        }

        auto requestContext = find_request_context(request_id);
        auto state = std::make_shared<ProducerEventStream>(requestContext);

        std::thread producer([state, rs, req = std::get<RepairRequest>(request), requestContext]() {
            try {
                auto progress = [state](const RepairEvent& ev) { state->emit(Response{ev}); };
                RepairResponse resp = rs->executeRepair(
                    req, progress, requestContext ? &requestContext->canceled : nullptr);
                state->finish(Response{std::move(resp)});
            } catch (const std::exception& e) {
                state->finish_error(ErrorCode::InternalError,
                                    std::string("Repair failed: ") + e.what());
            } catch (...) {
                state->finish_error(ErrorCode::InternalError, "Repair failed");
            }
        });

        auto stream_res = co_await drive_producer_stream("repair", state, producer);
        if (!stream_res) {
            co_return stream_res.error();
        }
        last_chunk_received = true;
    }

    while (!last_chunk_received) {
        if (is_request_canceled(request_id)) {
            co_return Error{ErrorCode::OperationCancelled, "Request canceled"};
        }
        RequestProcessor::ResponseChunk chunk_result{};
        if (config_.stream_chunk_timeout.count() > 0) {
            auto executor = co_await boost::asio::this_coro::executor;
            using ChunkResult = RequestProcessor::ResponseChunk;
            auto chunk_or_timeout = co_await await_with_timeout<ChunkResult>(
                executor, config_.stream_chunk_timeout, [processor, executor](auto finish) mutable {
                    boost::asio::co_spawn(
                        executor,
                        [processor,
                         finish = std::move(finish)]() mutable -> boost::asio::awaitable<void> {
                            finish(co_await processor->next_chunk());
                        },
                        boost::asio::detached);
                });

            if (chunk_or_timeout.index() == 1) {
                const auto timeout_ms = config_.stream_chunk_timeout.count();
                auto err = yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::Timeout,
                    "Streaming chunk timed out after " + std::to_string(timeout_ms) + " ms");
                chunk_result = RequestProcessor::ResponseChunk{.data = Response{std::move(err)},
                                                               .is_last_chunk = true};
                spdlog::warn("stream_chunks: next_chunk() timed out after {} ms (request_id={})",
                             timeout_ms, request_id);
            } else {
                chunk_result = std::get<0>(std::move(chunk_or_timeout));
            }
        } else {
            chunk_result = co_await processor->next_chunk();
        }
        spdlog::debug("stream_chunks processor->next_chunk() returned req_id={} last={}",
                      request_id, chunk_result.is_last_chunk);
        last_chunk_received = chunk_result.is_last_chunk;
        if (chunk_result.data.valueless_by_exception()) {
            log_request_handler_debug(
                "stream_chunks encountered valueless chunk variant; forcing last chunk");
            last_chunk_received = true;
        } else if (std::holds_alternative<ErrorResponse>(chunk_result.data)) {
            last_chunk_received = true;
        }

        size_t item_count = 0;
        int msg_type = static_cast<int>(getMessageType(chunk_result.data));
        try {
            std::visit(
                [&](auto const& resp) {
                    using T = std::decay_t<decltype(resp)>;
                    if constexpr (std::is_same_v<T, SearchResponse>) {
                        item_count = resp.results.size();
                    } else if constexpr (std::is_same_v<T, ListResponse>) {
                        item_count = resp.items.size();
                    } else if constexpr (std::is_same_v<T, GrepResponse>) {
                        item_count = resp.matches.size();
                    }
                },
                chunk_result.data);
        } catch (const std::exception& ex) {
            log_request_handler_debug("stream_chunks failed to inspect chunk payload", ex);
            item_count = 0;
        }
        StreamMetricsRegistry::instance().incBatches(1);
        if (item_count == 0 && !last_chunk_received) {
            StreamMetricsRegistry::instance().incKeepalive(1);
        }
        if (!ttfb_recorded && item_count > 0) {
            auto now = std::chrono::steady_clock::now();
            auto ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(now - header_time).count();
            if (ms >= 0)
                StreamMetricsRegistry::instance().addTtfb(static_cast<uint64_t>(ms));
            ttfb_recorded = true;
        }
        spdlog::debug("stream_chunks: chunk #{} type={} items={} last={} (request_id={})",
                      chunk_count + 1, msg_type, item_count, last_chunk_received, request_id);

        if (auto guard = check_fsm_can_write(fsm, request_id, "stream_chunks:write_chunk",
                                             "Invalid state before streaming chunk: ");
            !guard) {
            co_return guard.error();
        }
        auto write_result = co_await write_chunk(socket, chunk_result.data, request_id,
                                                 last_chunk_received, true, fsm);
        if (!write_result) {
            co_return write_result.error();
        }
        if (fsm) {
            if (last_chunk_received) {
                fsm->on_response_complete(false);
                spdlog::info("streaming complete: fsm_state={} chunks={} request_id={}",
                             ConnectionFsm::to_string(fsm->state()), chunk_count + 1, request_id);
            } else {
                fsm->on_stream_next(false);
            }
        }

        chunk_count++;
    }

    spdlog::debug("Sent {} chunks for streaming response (request_id={})", chunk_count, request_id);
    const uint64_t sock_fd = socket.is_open() ? static_cast<uint64_t>(socket.native_handle())
                                              : static_cast<uint64_t>(-1);
    spdlog::debug("keeping socket open after streaming response (request_id={} fd={})", request_id,
                  sock_fd);
    co_return Result<void>();
}

boost::asio::awaitable<Result<void>>
RequestHandler::send_error(boost::asio::local::stream_protocol::socket& socket, ErrorCode code,
                           const std::string& message, uint64_t request_id,
                           std::optional<ErrorResponse::RetryInfo> retry, ConnectionFsm* fsm) {
    ErrorResponse error;
    error.code = code;
    error.message = message;
    error.retry = std::move(retry);

    // Create message envelope
    Message error_msg;
    error_msg.version = PROTOCOL_VERSION;
    error_msg.requestId = request_id;
    error_msg.timestamp = std::chrono::steady_clock::now();
    error_msg.payload = Response{error};

    co_return co_await write_message(socket, error_msg, fsm);
}

boost::asio::awaitable<Result<bool>> RequestHandler::maybe_write_canceled_stream_response(
    boost::asio::local::stream_protocol::socket& socket, uint64_t request_id,
    std::function<void()> abort_stream, ConnectionFsm* fsm) {
    if (!is_request_canceled(request_id)) {
        co_return false;
    }
    if (abort_stream) {
        abort_stream();
    }
    auto err = yams::daemon::dispatch::makeErrorResponse(ErrorCode::OperationCancelled,
                                                         "Request canceled");
    auto write_result = co_await write_chunk(socket, Response{std::move(err)}, request_id,
                                             /*last_chunk=*/true, /*flush=*/true, fsm);
    if (!write_result) {
        co_return write_result.error();
    }
    co_return true;
}

boost::asio::awaitable<Result<void>> RequestHandler::send_error_response(
    boost::asio::local::stream_protocol::socket& socket, ErrorCode code, const std::string& message,
    uint64_t request_id, std::optional<ErrorResponse::RetryInfo> retry, ConnectionFsm* fsm) {
    if (fsm) {
        try {
            fsm_helpers::require_can_write(*fsm, "send_error_response");
        } catch (const std::exception& ex) {
            co_return Error{ErrorCode::InternalError,
                            std::string{"Invalid state before unary error write: "} + ex.what()};
        }
    }

    // In multiplexed mode, concurrent request coroutines run drain() with fsm=nullptr;
    // do not attach handle_connection's stack-local FSM to a shared FairWriter queue.
    ConnectionFsm* writer_fsm = config_.enable_multiplexing ? nullptr : fsm;
    auto write_result =
        co_await send_error(socket, code, message, request_id, std::move(retry), writer_fsm);
    if (!write_result) {
        co_return write_result.error();
    }

    if (fsm) {
        fsm->on_response_complete(false);
    }

    co_return Result<void>{};
}

} // namespace yams::daemon
