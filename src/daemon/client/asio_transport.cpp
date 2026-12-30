#include <yams/daemon/client/asio_connection_pool.h>
#include <yams/daemon/client/asio_transport.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/client/ipc_wait_config.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>

#include <yams/daemon/client/ipc_failure.h>

#include "transport_disconnect.h"

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>

#include <spdlog/spdlog.h>
#include <atomic>
#include <chrono>
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>
#include <yams/common/format.h>

#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#endif

namespace yams::daemon {

namespace {

// Event-driven wakeup for one-shot IPC response promises.
// All timer operations run strictly on `wait_strand`, so `notify()` (posted from
// `conn->strand`) can never race with `steady_timer::async_wait` or miss a wakeup.
struct ResponseReadySignal : std::enable_shared_from_this<ResponseReadySignal> {
    using strand_t = boost::asio::strand<boost::asio::any_io_executor>;

    explicit ResponseReadySignal(boost::asio::any_io_executor exec)
        : wait_strand(boost::asio::make_strand(std::move(exec))) {}

    strand_t wait_strand;
    std::atomic<bool> ready{false};
    std::optional<boost::asio::steady_timer> timer;

    void notify() {
        ready.store(true, std::memory_order_release);
        boost::asio::post(wait_strand, [self = shared_from_this()]() {
            if (self->timer) {
                self->timer->cancel();
            }
        });
    }

    boost::asio::awaitable<void> wait_until(std::chrono::steady_clock::time_point deadline) {
        if (ready.load(std::memory_order_acquire)) {
            co_return;
        }
        co_await boost::asio::co_spawn(
            wait_strand,
            [self = shared_from_this(), deadline]() -> boost::asio::awaitable<void> {
                co_await boost::asio::this_coro::throw_if_cancelled(false);
                if (self->ready.load(std::memory_order_acquire)) {
                    co_return;
                }
                self->timer.emplace(self->wait_strand, deadline);
                [[maybe_unused]] auto [ec] = co_await self->timer->async_wait(
                    boost::asio::as_tuple(boost::asio::use_awaitable));
                self->timer.reset();
            },
            boost::asio::use_awaitable);
    }
};

} // namespace

using boost::asio::awaitable;
using boost::asio::use_awaitable;
namespace this_coro = boost::asio::this_coro;

namespace {

bool isExpectedDisconnectMessage(const std::string& message) {
    return message.find("Broken pipe") != std::string::npos ||
           message.find("Connection reset") != std::string::npos ||
           message.find("Connection closed") != std::string::npos ||
           message.find("End of file") != std::string::npos ||
           message.find("EPIPE") != std::string::npos ||
           message.find("ECONNRESET") != std::string::npos;
}

} // namespace

AsioTransportAdapter::AsioTransportAdapter(const Options& opts) : opts_(opts) {}

boost::asio::awaitable<Result<std::shared_ptr<AsioConnection>>>
AsioTransportAdapter::get_or_create_connection(const Options& opts) {
    auto pool = AsioConnectionPool::get_or_create(opts);
    co_return co_await pool->acquire();
}

namespace {
// Shared request-id generator for all client request paths (unary + streaming)
std::atomic<uint64_t>& request_id_counter() {
    static std::atomic<uint64_t> counter{
        static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count())};
    return counter;
}

uint64_t next_request_id() {
    return request_id_counter().fetch_add(1, std::memory_order_relaxed);
}

// Owns one request's place on a connection. Every exit, including a cancellation thrown out of a
// co_await, unregisters its handler and releases the connection. Callbacks wrapped by guard()
// borrow the caller's frame: the destructor waits for a running one, and later ones do nothing.
class InflightRequest {
public:
    InflightRequest(std::shared_ptr<AsioConnection> conn, uint64_t id)
        : conn_(std::move(conn)), id_(id) {}
    InflightRequest(const InflightRequest&) = delete;
    InflightRequest& operator=(const InflightRequest&) = delete;
    ~InflightRequest() {
        {
            std::lock_guard<std::mutex> lk(conn_->handlers_mutex);
            if (auto it = conn_->handlers.find(id_); it != conn_->handlers.end()) {
                if (it->second.streaming && it->second.streaming->stream_counted) {
                    auto prev = conn_->active_streams.load(std::memory_order_relaxed);
                    while (prev > 0 && !conn_->active_streams.compare_exchange_weak(
                                           prev, prev - 1, std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
                    }
                }
                conn_->handlers.erase(it);
                // Unanswered: let the read loop recognize a late response.
                if (conn_->timed_out_requests.size() >= 256) {
                    conn_->timed_out_requests.clear();
                }
                conn_->timed_out_requests.insert(id_);
            }
        }
        {
            std::lock_guard<std::mutex> lk(gate_->mutex);
            gate_->open = false;
        }
        releaseConnection();
    }

    void releaseConnection() {
        if (!std::exchange(released_, true)) {
            conn_->in_use.store(false, std::memory_order_release);
        }
    }

    template <typename Callback> auto guard(Callback callback) const {
        return [gate = gate_, callback = std::move(callback)](const auto&... args) {
            using R = std::invoke_result_t<const Callback&, decltype(args)...>;
            std::lock_guard<std::mutex> lk(gate->mutex);
            return gate->open ? callback(args...) : R();
        };
    }

private:
    struct Gate {
        std::mutex mutex;
        bool open{true};
    };
    std::shared_ptr<AsioConnection> conn_;
    uint64_t id_;
    bool released_{false};
    std::shared_ptr<Gate> gate_{std::make_shared<Gate>()};
};
} // namespace

boost::asio::awaitable<Result<Response>> AsioTransportAdapter::send_request(Request req) {
    Request ownedReq = std::move(req);

    // Check cancellation before proceeding
    auto cs = co_await this_coro::cancellation_state;
    if (cs.cancelled() != boost::asio::cancellation_type::none) {
        co_return Error{ErrorCode::OperationCancelled, "Operation cancelled"};
    }

    const auto acquire_start = std::chrono::steady_clock::now();
    auto conn_res = co_await get_or_create_connection(opts_);
    if (!conn_res) {
        co_return conn_res.error();
    }
    if (ipc_wait_trace_enabled()) {
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - acquire_start)
                                    .count();
        if (elapsed_ms >= ipc_wait_warn_ms()) {
            spdlog::info("[IPCWait] stage=transport.acquire slow elapsed_ms={} socket='{}'",
                         elapsed_ms, opts_.socketPath.string());
        }
    }
    auto conn = std::move(conn_res).value();
    if (!conn || !conn->alive) {
        co_return Error{
            ErrorCode::NetworkError,
            formatIpcFailure(IpcFailureKind::Other,
                             yams::format("Connection not alive after acquire (socket='{}')",
                                          opts_.socketPath.string()))};
    }

    const auto req_type = getMessageType(ownedReq);

    Message msg;
    msg.version = PROTOCOL_VERSION;
    msg.requestId = next_request_id();
    msg.timestamp = std::chrono::steady_clock::now();
    msg.payload = std::move(ownedReq);
    msg.clientVersion = "yams-client-0.3.4";
    msg.expectsStreamingResponse = false;
    InflightRequest inflight(conn, msg.requestId);

    MessageFramer framer;
    std::vector<uint8_t> frame;
    frame.reserve(MessageFramer::HEADER_SIZE + 4096);
    auto frame_res = framer.frame_message_into(msg, frame);
    if (!frame_res) {
        co_return Error{ErrorCode::InvalidData, "Frame build failed"};
    }

    // Use promise/future for thread-safe one-shot response delivery with event-driven wakeup.
    auto response_promise = std::make_shared<AsioConnection::response_promise_t>();
    auto response_future = response_promise->get_future();
    auto waiter_exec = co_await this_coro::executor;
    auto ready_signal = std::make_shared<ResponseReadySignal>(waiter_exec);

    {
        std::lock_guard<std::mutex> lk(conn->handlers_mutex);
        if (conn->handlers.size() >= conn->opts.maxInflight) {
            co_return Error{ErrorCode::ResourceExhausted, "Too many in-flight requests"};
        }
        AsioConnection::Handler h{};
        h.unary = AsioConnection::UnaryHandler{response_promise,
                                               [ready_signal]() { ready_signal->notify(); }};
        conn->handlers.emplace(msg.requestId, std::move(h));
    }

    auto pool = AsioConnectionPool::get_or_create(opts_);
    const auto read_loop_start = std::chrono::steady_clock::now();
    co_await pool->ensure_read_loop_started(conn);
    if (ipc_wait_trace_enabled()) {
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - read_loop_start)
                                    .count();
        if (elapsed_ms >= ipc_wait_warn_ms()) {
            spdlog::info(
                "[IPCWait] stage=transport.ensure_read_loop slow elapsed_ms={} req_id={} type={}",
                elapsed_ms, msg.requestId, static_cast<int>(req_type));
        }
    }

    auto frame_size = frame.size();
    spdlog::debug("AsioTransportAdapter::send_request about to write frame req_id={} type={} "
                  "socket_open={} bytes={}",
                  msg.requestId, static_cast<int>(req_type),
                  conn->socket && conn->socket->is_open(), frame_size);

    auto wres = co_await conn->async_write_frame(std::move(frame));
    if (!wres) {
        if (isExpectedDisconnectMessage(wres.error().message)) {
            spdlog::debug("AsioTransportAdapter::send_request peer disconnected req_id={}: {}",
                          msg.requestId, wres.error().message);
        } else {
            spdlog::error("AsioTransportAdapter::send_request write failed req_id={}: {}",
                          msg.requestId, wres.error().message);
        }
        co_return wres.error();
    }
    spdlog::debug("AsioTransportAdapter::send_request wrote frame req_id={} type={} bytes={}",
                  msg.requestId, static_cast<int>(req_type), frame_size);

    // Release connection after write so it can be reused while waiting for response
    inflight.releaseConnection();

    // Event-driven wait with deadline (wakes immediately on response or cancellation).
    using namespace std::chrono_literals;
    const auto wait_start = std::chrono::steady_clock::now();
    const auto deadline = wait_start + opts_.requestTimeout;

    auto finish_ready = [&]() -> Result<Response> {
        auto result = response_future.get();
        if (!opts_.poolEnabled) {
            pool->retire_connection(conn, "single-use request complete");
        }
        if (ipc_wait_trace_enabled()) {
            const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - wait_start)
                                        .count();
            if (elapsed_ms >= ipc_wait_warn_ms()) {
                spdlog::info("[IPCWait] stage=transport.response_wait slow elapsed_ms={} "
                             "req_id={} type={}",
                             elapsed_ms, msg.requestId, static_cast<int>(req_type));
            }
        }
        return result;
    };

    while (std::chrono::steady_clock::now() < deadline) {
        cs = co_await this_coro::cancellation_state;
        if (cs.cancelled() != boost::asio::cancellation_type::none) {
            co_return Error{ErrorCode::OperationCancelled, "Operation cancelled"};
        }

        if (response_future.wait_for(0ms) == std::future_status::ready) {
            co_return finish_ready();
        }
        co_await ready_signal->wait_until(deadline);
    }

    if (response_future.wait_for(0ms) == std::future_status::ready) {
        co_return finish_ready();
    }

    if (!opts_.poolEnabled) {
        pool->retire_connection(conn, "single-use request timeout");
    }
    if (ipc_wait_trace_enabled()) {
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - wait_start)
                                    .count();
        spdlog::warn("[IPCWait] stage=transport.response_wait timeout elapsed_ms={} req_id={} "
                     "type={} timeout_ms={}",
                     elapsed_ms, msg.requestId, static_cast<int>(req_type),
                     opts_.requestTimeout.count());
    }
    co_return Error{ErrorCode::Timeout, formatIpcFailure(IpcFailureKind::Timeout,
                                                         "Request timeout waiting for response")};
}

boost::asio::awaitable<Result<void>> AsioTransportAdapter::send_request_streaming(
    Request req, const HeaderCallback& onHeader, const ChunkCallback& onChunk,
    const ErrorCallback& onError, const CompleteCallback& onComplete) {
    Request ownedReq = std::move(req);

    // Check cancellation before proceeding
    auto cs = co_await this_coro::cancellation_state;
    if (cs.cancelled() != boost::asio::cancellation_type::none) {
        co_return Error{ErrorCode::OperationCancelled, "Operation cancelled"};
    }

    constexpr int kMaxRetries = 1;
    std::optional<Error> lastErr;
    for (int attempt = 0; attempt <= kMaxRetries; ++attempt) {
        // Check cancellation at each retry attempt
        cs = co_await this_coro::cancellation_state;
        if (cs.cancelled() != boost::asio::cancellation_type::none) {
            co_return Error{ErrorCode::OperationCancelled, "Operation cancelled"};
        }

        const auto acquire_start = std::chrono::steady_clock::now();
        auto conn_res = co_await get_or_create_connection(opts_);
        if (!conn_res) {
            lastErr = conn_res.error();
            if (attempt < kMaxRetries) {
                spdlog::debug("Failed to establish connection, retrying (attempt {}/{})",
                              attempt + 1, kMaxRetries + 1);
                continue;
            }
            co_return conn_res.error();
        }
        if (ipc_wait_trace_enabled()) {
            const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - acquire_start)
                                        .count();
            if (elapsed_ms >= ipc_wait_warn_ms()) {
                spdlog::info("[IPCWait] stage=transport.streaming.acquire slow elapsed_ms={} "
                             "attempt={} socket='{}'",
                             elapsed_ms, attempt + 1, opts_.socketPath.string());
            }
        }
        auto conn = std::move(conn_res).value();
        if (!conn || !conn->alive) {
            lastErr = Error{
                ErrorCode::NetworkError,
                formatIpcFailure(IpcFailureKind::Other,
                                 yams::format("Connection not alive after acquire (socket='{}')",
                                              opts_.socketPath.string()))};
            if (attempt < kMaxRetries) {
                spdlog::debug("Failed to establish connection, retrying (attempt {}/{})",
                              attempt + 1, kMaxRetries + 1);
                continue;
            }
            co_return *lastErr;
        }

        Message msg;
        msg.version = PROTOCOL_VERSION;
        msg.requestId = next_request_id();
        msg.timestamp = std::chrono::steady_clock::now();
        msg.payload = ownedReq;
        msg.clientVersion = "yams-client-0.3.4";
        msg.expectsStreamingResponse = true;
        InflightRequest inflight(conn, msg.requestId);

        MessageFramer framer;
        std::vector<uint8_t> frame;
        frame.reserve(MessageFramer::HEADER_SIZE + 4096);
        auto frame_res = framer.frame_message_into(msg, frame);
        if (!frame_res) {
            co_return Error{ErrorCode::InvalidData, "Frame build failed"};
        }

        auto done_promise = std::make_shared<AsioConnection::void_promise_t>();
        auto done_future = done_promise->get_future();
        auto waiter_exec = co_await this_coro::executor;
        auto ready_signal = std::make_shared<ResponseReadySignal>(waiter_exec);

        // Track last activity so the deadline can extend when the server sends
        // keepalives or progress events (prevents premature timeout on
        // long-running streaming operations like repair).
        auto last_activity_ns = std::make_shared<std::atomic<int64_t>>(
            std::chrono::steady_clock::now().time_since_epoch().count());
        auto onChunkWithActivity = [onChunk, last_activity_ns](const Response& r,
                                                               bool last) -> bool {
            last_activity_ns->store(std::chrono::steady_clock::now().time_since_epoch().count(),
                                    std::memory_order_relaxed);
            return onChunk(r, last);
        };
        auto onHeaderWithActivity = [onHeader, last_activity_ns](const Response& r) {
            last_activity_ns->store(std::chrono::steady_clock::now().time_since_epoch().count(),
                                    std::memory_order_relaxed);
            onHeader(r);
        };
        // The read loop reports a connection failure through onError before resolving
        // done_promise. Hold it per attempt: a retried attempt's EOF must not reach the
        // caller's handler, where it would override the retry's response.
        auto attempt_error = std::make_shared<std::optional<Error>>();
        auto onAttemptError = [attempt_error](const Error& e) { *attempt_error = e; };
        auto forwardAttemptError = [&] {
            if (*attempt_error && onError) {
                onError(**attempt_error);
            }
        };

        {
            std::lock_guard<std::mutex> lk(conn->handlers_mutex);
            if (conn->handlers.size() >= conn->opts.maxInflight) {
                co_return Error{ErrorCode::ResourceExhausted, "Too many in-flight requests"};
            }
            AsioConnection::Handler h;
            h.streaming.emplace(inflight.guard(onHeaderWithActivity),
                                inflight.guard(onChunkWithActivity), onAttemptError,
                                inflight.guard(onComplete));
            h.streaming->done_promise = std::move(done_promise);
            h.streaming->on_ready = [ready_signal]() { ready_signal->notify(); };
            conn->handlers.emplace(msg.requestId, std::move(h));
        }

        auto pool = AsioConnectionPool::get_or_create(opts_);
        const auto read_loop_start = std::chrono::steady_clock::now();
        co_await pool->ensure_read_loop_started(conn);
        if (ipc_wait_trace_enabled()) {
            const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - read_loop_start)
                                        .count();
            if (elapsed_ms >= ipc_wait_warn_ms()) {
                spdlog::info("[IPCWait] stage=transport.streaming.ensure_read_loop slow "
                             "elapsed_ms={} req_id={} attempt={}",
                             elapsed_ms, msg.requestId, attempt + 1);
            }
        }

        auto wres = co_await conn->async_write_frame(std::move(frame));
        if (!wres) {
            pool->retire_connection(conn, wres.error().message.c_str());
            forwardAttemptError();
            co_return wres.error();
        }

        inflight.releaseConnection();

        using namespace std::chrono_literals;
        // Activity-based deadline: resets whenever the server sends any chunk
        // (including keepalives).  This prevents long-running streaming
        // operations from timing out while the server is still actively working.
        const auto request_timeout = opts_.requestTimeout;
        const auto stream_wait_start = std::chrono::steady_clock::now();

        auto current_deadline = [&]() {
            auto last = std::chrono::steady_clock::time_point(std::chrono::steady_clock::duration(
                last_activity_ns->load(std::memory_order_relaxed)));
            return last + request_timeout;
        };
        auto is_timed_out = [&]() {
            return std::chrono::steady_clock::now() >= current_deadline();
        };

        bool should_retry = false;
        while (!is_timed_out()) {
            cs = co_await this_coro::cancellation_state;
            if (cs.cancelled() != boost::asio::cancellation_type::none) {
                forwardAttemptError();
                co_return Error{ErrorCode::OperationCancelled, "Operation cancelled"};
            }

            if (done_future.wait_for(0ms) == std::future_status::ready) {
                break;
            }
            co_await ready_signal->wait_until(current_deadline());
        }

        if (done_future.wait_for(0ms) == std::future_status::ready) {
            auto result = done_future.get();
            if (!opts_.poolEnabled) {
                pool->retire_connection(conn, "single-use streaming request complete");
            }
            if (ipc_wait_trace_enabled()) {
                const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                            std::chrono::steady_clock::now() - stream_wait_start)
                                            .count();
                if (elapsed_ms >= ipc_wait_warn_ms()) {
                    spdlog::info("[IPCWait] stage=transport.streaming.response_wait slow "
                                 "elapsed_ms={} req_id={} attempt={} ok={}",
                                 elapsed_ms, msg.requestId, attempt + 1, static_cast<bool>(result));
                }
            }

            if (!result && attempt < kMaxRetries) {
                lastErr = result.error();
                const auto& err_msg = result.error().message;
                bool is_eof_error = err_msg.find("End of file") != std::string::npos ||
                                    err_msg.find("Connection closed") != std::string::npos;

                if (is_eof_error) {
                    pool->retire_connection(conn, err_msg.c_str());
                    spdlog::debug("Connection error detected, retrying with fresh connection");
                    should_retry = true;
                }
            }

            if (!should_retry) {
                forwardAttemptError();
                co_return result;
            }
            continue;
        }

        if (is_timed_out()) {
            pool->retire_connection(conn, "Streaming request timeout");
            if (ipc_wait_trace_enabled()) {
                const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                            std::chrono::steady_clock::now() - stream_wait_start)
                                            .count();
                spdlog::warn("[IPCWait] stage=transport.streaming.response_wait timeout "
                             "elapsed_ms={} req_id={} attempt={} timeout_ms={}",
                             elapsed_ms, msg.requestId, attempt + 1, request_timeout.count());
            }
            forwardAttemptError();
            co_return Error{ErrorCode::Timeout, "Streaming request timeout"};
        }
    }

    if (lastErr)
        co_return *lastErr;
    co_return Error{
        ErrorCode::NetworkError,
        formatIpcFailure(IpcFailureKind::Other, yams::format("Failed after retry (socket='{}')",
                                                             opts_.socketPath.string()))};
}

} // namespace yams::daemon
