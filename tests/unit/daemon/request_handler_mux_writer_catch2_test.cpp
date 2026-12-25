// SPDX-License-Identifier: GPL-3.0-or-later

// Characterization + regression tests for the multiplexed fair-writer path
// (FairWriter queues / round-robin / drain, driven through RequestHandler's
// testing hooks).
//
// - backpressure accounting: on_write_queued must net to zero per frame across
//   the enqueue + drain lifecycle. Regression: the drain re-queued bytes that
//   were already accounted at enqueue time, ratcheting an attached FSM's
//   write_bytes to its cap (when non-null).
// - cap rejection: per-request frame cap -> RateLimited; total bytes cap ->
//   ResourceExhausted.
// - round-robin fairness: with a one-frame-per-turn budget, frames of two
//   requests interleave A,B,A,B on the wire.

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/ipc/connection_fsm.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/request_handler.h>

#include <boost/asio.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

using namespace yams::daemon;

namespace {

// RAII guards for process-global state (AGENTS.md testing convention): a
// failed REQUIRE unwinds past end-of-case restore statements, so the SIGPIPE
// handler and the mux writer budget are restored from destructors instead.

// Ignores SIGPIPE for the duration of a socket test; writing to a closed peer
// would otherwise kill the process.
class SigpipeIgnoreGuard {
public:
#ifdef SIGPIPE
    SigpipeIgnoreGuard() : previous_(std::signal(SIGPIPE, SIG_IGN)) {}
    ~SigpipeIgnoreGuard() { (void)std::signal(SIGPIPE, previous_); }
#else
    SigpipeIgnoreGuard() = default;
    ~SigpipeIgnoreGuard() = default;
#endif
    SigpipeIgnoreGuard(const SigpipeIgnoreGuard&) = delete;
    SigpipeIgnoreGuard& operator=(const SigpipeIgnoreGuard&) = delete;

private:
    // <csignal> declares no typedef for the handler type.
    using Handler = void (*)(int);
    Handler previous_{};
};

// Overrides the process-wide mux writer budget for one test case and restores
// the prior value on exit.
class WriterBudgetGuard {
public:
    explicit WriterBudgetGuard(std::uint64_t budget)
        : previous_(MuxMetricsRegistry::instance().snapshot().writerBudgetBytes) {
        MuxMetricsRegistry::instance().setWriterBudget(budget);
    }
    ~WriterBudgetGuard() { MuxMetricsRegistry::instance().setWriterBudget(previous_); }
    WriterBudgetGuard(const WriterBudgetGuard&) = delete;
    WriterBudgetGuard& operator=(const WriterBudgetGuard&) = delete;

private:
    std::uint64_t previous_;
};

} // namespace

TEST_CASE("RequestHandler: mux drain does not double-count backpressure",
          "[daemon][ipc][mux][backpressure]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;

    // The drain prefers the process-wide registry budget override over config;
    // isolate this case from budget state left by other cases in this binary.
    WriterBudgetGuard budget_guard(0);

    boost::asio::io_context io;

    boost::asio::local::stream_protocol::socket client_sock(io);
    boost::asio::local::stream_protocol::socket server_sock(io);
    boost::asio::local::connect_pair(client_sock, server_sock);

    RequestHandler::Config cfg;
    cfg.enable_multiplexing = true;
    // Pin the processor ctor (see caps case): bare nullptr binds the
    // RequestDispatcher* overload, which overwrites caps from TuneAdvisor.
    auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

    // Default FSM accounting: 2MB cap, 85% high / 50% low watermarks.
    ConnectionFsm fsm;
    REQUIRE_FALSE(fsm.backpressured());

    constexpr std::size_t frame_size = 512ULL * 1024;
    constexpr int iterations = 6;
    constexpr std::size_t expected_total = frame_size * static_cast<std::size_t>(iterations);

    // Client consumes everything the drain writes so async_write never stalls.
    std::atomic<std::size_t> bytes_read{0};
    std::atomic_bool reader_done{false};
    boost::asio::co_spawn(
        io,
        [&client_sock, &bytes_read, &reader_done]() -> boost::asio::awaitable<void> {
            std::vector<char> buf(64ULL * 1024);
            while (bytes_read.load(std::memory_order_relaxed) < expected_total) {
                boost::system::error_code ec;
                const std::size_t n = co_await client_sock.async_read_some(
                    boost::asio::buffer(buf),
                    boost::asio::redirect_error(boost::asio::use_awaitable, ec));
                bytes_read.fetch_add(n, std::memory_order_relaxed);
                if (ec) {
                    break;
                }
            }
            reader_done.store(true, std::memory_order_release);
        },
        boost::asio::detached);

    // Enqueue one frame and fully drain it, repeatedly. With correct accounting
    // the FSM's write_bytes tracks only *pending* bytes and never reaches the
    // high watermark. The double-count regression re-queued on drain as well,
    // ratcheting write_bytes toward the cap by iteration ~4 and sticking
    // backpressured() true (hysteresis keeps it latched above the low watermark).
    for (int i = 0; i < iterations; ++i) {
        INFO("iteration: " << i);
        REQUIRE(handler->testing_enqueue_frame_sync(7, std::vector<uint8_t>(frame_size, 0xAA),
                                                    /*last=*/true, &fsm));

        std::atomic_bool drain_done{false};
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &fsm, &drain_done]() mutable -> boost::asio::awaitable<void> {
                co_await handler->testing_writer_drain(server_sock, &fsm);
                drain_done.store(true, std::memory_order_release);
            },
            boost::asio::detached);

        const auto start = std::chrono::steady_clock::now();
        while (!drain_done.load(std::memory_order_acquire) &&
               (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
            io.run_for(std::chrono::milliseconds(20));
        }
        REQUIRE(drain_done.load(std::memory_order_acquire));
        REQUIRE_FALSE(fsm.backpressured());
    }

    // Let the reader finish; every coroutine must complete before io goes away.
    const auto rstart = std::chrono::steady_clock::now();
    while (!reader_done.load(std::memory_order_acquire) &&
           (std::chrono::steady_clock::now() - rstart) < std::chrono::seconds(5)) {
        io.run_for(std::chrono::milliseconds(20));
    }
    REQUIRE(reader_done.load(std::memory_order_acquire));
    REQUIRE(bytes_read.load(std::memory_order_relaxed) == expected_total);
}

TEST_CASE("RequestHandler: mux enqueue enforces per-request and total-bytes caps",
          "[daemon][ipc][mux][caps]") {
    WriterBudgetGuard budget_guard(0);

    SECTION("per-request queue cap rejects with RateLimited") {
        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.per_request_queue_cap = 2;
        // Pin the processor ctor: RequestHandler(nullptr, cfg) binds the
        // RequestDispatcher* overload (pointer conversion beats the shared_ptr
        // user-defined conversion), which overwrites the caps from TuneAdvisor.
        std::shared_ptr<RequestProcessor> no_processor;
        RequestHandler handler(no_processor, cfg);

        REQUIRE(handler.testing_enqueue_frame_sync(7, std::vector<uint8_t>(64, 0xAA), false));
        REQUIRE(handler.testing_enqueue_frame_sync(7, std::vector<uint8_t>(64, 0xBB), true));

        auto rejected = handler.testing_enqueue_frame_sync(7, std::vector<uint8_t>(64, 0xCC), true);
        REQUIRE_FALSE(rejected);
        REQUIRE(rejected.error().code == yams::ErrorCode::RateLimited);
    }

    SECTION("total queued bytes cap rejects with ResourceExhausted") {
        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.per_request_queue_cap = 100;
        cfg.total_queued_bytes_cap = 512;
        // Pin the processor ctor (see note above): the dispatcher overload
        // overwrites total_queued_bytes_cap from TuneAdvisor.
        std::shared_ptr<RequestProcessor> no_processor;
        RequestHandler handler(no_processor, cfg);

        REQUIRE(handler.testing_enqueue_frame_sync(7, std::vector<uint8_t>(300, 0xAA), false));

        auto rejected =
            handler.testing_enqueue_frame_sync(8, std::vector<uint8_t>(300, 0xBB), true);
        REQUIRE_FALSE(rejected);
        REQUIRE(rejected.error().code == yams::ErrorCode::ResourceExhausted);
    }
}

TEST_CASE("RequestHandler: mux writer interleaves queued requests round-robin",
          "[daemon][ipc][mux][fairness]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;

    // Budget of 1 byte: the drain pops at least one frame per turn, and at most
    // one for frames far larger than the (scaled) budget. The registry value
    // wins over config in the drain's budget chain, so set it explicitly.
    WriterBudgetGuard budget_guard(1);

    boost::asio::io_context io;

    boost::asio::local::stream_protocol::socket client_sock(io);
    boost::asio::local::stream_protocol::socket server_sock(io);
    boost::asio::local::connect_pair(client_sock, server_sock);

    RequestHandler::Config cfg;
    cfg.enable_multiplexing = true;
    cfg.writer_budget_bytes_per_turn = 1; // belt-and-braces; registry wins
    // Pin the processor ctor (see caps case): bare nullptr binds the
    // RequestDispatcher* overload, which overwrites caps from TuneAdvisor.
    auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

    constexpr std::size_t frame_size = 512ULL * 1024;
    // rid 100 -> 0xAA frames, rid 200 -> 0xBB frames.
    REQUIRE(handler->testing_enqueue_frame_sync(100, std::vector<uint8_t>(frame_size, 0xAA),
                                                /*last=*/false));
    REQUIRE(handler->testing_enqueue_frame_sync(100, std::vector<uint8_t>(frame_size, 0xAA),
                                                /*last=*/true));
    REQUIRE(handler->testing_enqueue_frame_sync(200, std::vector<uint8_t>(frame_size, 0xBB),
                                                /*last=*/false));
    REQUIRE(handler->testing_enqueue_frame_sync(200, std::vector<uint8_t>(frame_size, 0xBB),
                                                /*last=*/true));

    {
        auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.queues == 2);
        REQUIRE(snap.active == 2);
        REQUIRE(snap.total_queued_bytes == 4 * frame_size);
    }

    // Reader collects the exact byte stream the drain writes.
    std::vector<uint8_t> got(4 * frame_size);
    std::atomic_bool reader_ok{false};
    std::atomic_bool reader_done{false};
    boost::asio::co_spawn(
        io,
        [&client_sock, &got, &reader_ok, &reader_done]() -> boost::asio::awaitable<void> {
            boost::system::error_code ec;
            co_await boost::asio::async_read(
                client_sock, boost::asio::buffer(got),
                boost::asio::redirect_error(boost::asio::use_awaitable, ec));
            reader_ok.store(!ec, std::memory_order_release);
            reader_done.store(true, std::memory_order_release);
        },
        boost::asio::detached);

    std::atomic_bool drain_done{false};
    boost::asio::co_spawn(
        io,
        [handler, s = std::move(server_sock),
         &drain_done]() mutable -> boost::asio::awaitable<void> {
            co_await handler->testing_writer_drain(s);
            drain_done.store(true, std::memory_order_release);
        },
        boost::asio::detached);

    const auto start = std::chrono::steady_clock::now();
    while ((!drain_done.load(std::memory_order_acquire) ||
            !reader_done.load(std::memory_order_acquire)) &&
           (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
        io.run_for(std::chrono::milliseconds(20));
    }
    REQUIRE(drain_done.load(std::memory_order_acquire));
    REQUIRE(reader_done.load(std::memory_order_acquire));
    REQUIRE(reader_ok.load(std::memory_order_acquire));

    // Round-robin: each request gets one frame per drain turn, so the wire sees
    // A,B,A,B. Budget scaling (multipliers <= 2.0 over 4 turns) keeps the turn
    // budget far below frame_size, so each turn extracts exactly one frame.
    auto range_is = [&got](std::size_t i, uint8_t val) {
        const auto b = got.begin() + i * frame_size; // all-unsigned: no narrowing
        return std::all_of(b, b + frame_size, [val](uint8_t x) { return x == val; });
    };
    REQUIRE(range_is(0, 0xAA));
    REQUIRE(range_is(1, 0xBB));
    REQUIRE(range_is(2, 0xAA));
    REQUIRE(range_is(3, 0xBB));

    {
        auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.queues == 0);
        REQUIRE(snap.active == 0);
        REQUIRE(snap.total_queued_bytes == 0);
        REQUIRE(snap.writer_running == false);
    }
}

namespace {

class UnifiedWriteTestProcessor final : public RequestProcessor {
public:
    explicit UnifiedWriteTestProcessor(std::size_t chunks, std::size_t chunk_bytes)
        : chunks_(chunks), payload_(chunk_bytes, 'Z') {}

    boost::asio::awaitable<Response> process(const Request&) override {
        StatusResponse s{};
        s.running = true;
        s.ready = true;
        s.version = "unified-test";
        s.overallStatus = "ready";
        co_return Response{std::in_place_type<StatusResponse>, std::move(s)};
    }

    boost::asio::awaitable<std::optional<Response>> process_streaming(const Request&) override {
        emitted_.store(0, std::memory_order_relaxed);
        co_return std::nullopt;
    }

    bool supports_streaming(const Request&) const override { return true; }

    boost::asio::awaitable<ResponseChunk> next_chunk() override {
        const auto idx = emitted_.fetch_add(1, std::memory_order_relaxed) + 1;
        co_return ResponseChunk{
            .data = Response{std::in_place_type<SuccessResponse>, SuccessResponse{payload_}},
            .is_last_chunk = (idx >= chunks_),
        };
    }

private:
    std::size_t chunks_;
    std::string payload_;
    std::atomic<std::size_t> emitted_{0};
};

} // namespace

TEST_CASE("RequestHandler: non-mux path routes unary and streaming writes through FairWriter",
          "[daemon][ipc][mux][non-mux]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(0);

    boost::asio::io_context io;
    boost::asio::local::stream_protocol::socket client_sock(io);
    boost::asio::local::stream_protocol::socket server_sock(io);
    boost::asio::local::connect_pair(client_sock, server_sock);

    constexpr std::size_t kChunks = 3;
    constexpr std::size_t kChunkBytes = 64ULL * 1024;

    RequestHandler::Config cfg;
    cfg.enable_multiplexing = false; // proxy/sequential mode
    cfg.enable_streaming = true;
    cfg.write_timeout = std::chrono::seconds(5);
    cfg.stream_chunk_timeout = std::chrono::milliseconds(5000);

    auto processor = std::make_shared<UnifiedWriteTestProcessor>(kChunks, kChunkBytes);
    auto handler = std::make_shared<RequestHandler>(processor, cfg);

    ConnectionFsm fsm;
    fsm.on_connect(static_cast<uint64_t>(server_sock.native_handle()));

    MessageFramer framer(10ULL * 1024 * 1024);

    // 1. Unary StatusRequest: must flush synchronously before returning and leave
    //    FairWriter & FSM completely drained.
    {
        fsm.on_readable(1);
        fsm.on_header_parsed(ConnectionFsm::FrameInfo{});
        fsm.on_body_parsed();

        std::optional<yams::Result<void>> write_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &fsm, &write_outcome]() -> boost::asio::awaitable<void> {
                Request req{std::in_place_type<StatusRequest>, StatusRequest{.detailed = false}};
                write_outcome = co_await handler->handle_streaming_request(
                    server_sock, req, /*request_id=*/11, &fsm, /*client_expects_streaming=*/false);
            },
            boost::asio::detached);

        // Read the single unary frame concurrently on the same io_context.
        std::size_t unary_wire_bytes = 0;
        bool got_status = false;
        boost::asio::co_spawn(
            io,
            [&client_sock, &framer, &unary_wire_bytes,
             &got_status]() -> boost::asio::awaitable<void> {
                std::array<uint8_t, MessageFramer::HEADER_SIZE> hdr_buf{};
                co_await boost::asio::async_read(client_sock, boost::asio::buffer(hdr_buf),
                                                 boost::asio::use_awaitable);
                auto hdr =
                    framer.parse_header(std::span<const uint8_t>(hdr_buf.data(), hdr_buf.size()));
                REQUIRE(hdr);
                REQUIRE_FALSE(hdr.value().is_chunked());
                std::vector<uint8_t> full(hdr_buf.begin(), hdr_buf.end());
                const auto off = full.size();
                full.resize(off + hdr.value().payload_size);
                co_await boost::asio::async_read(
                    client_sock, boost::asio::buffer(full.data() + off, hdr.value().payload_size),
                    boost::asio::use_awaitable);
                auto msg = framer.parse_frame(full);
                REQUIRE(msg);
                REQUIRE(msg.value().requestId == 11);
                auto* resp = std::get_if<Response>(&msg.value().payload);
                REQUIRE(resp != nullptr);
                got_status = std::holds_alternative<StatusResponse>(*resp);
                unary_wire_bytes = full.size();
            },
            boost::asio::detached);

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while ((!write_outcome.has_value() || !got_status) &&
               std::chrono::steady_clock::now() < deadline) {
            io.run_for(std::chrono::milliseconds(20));
        }

        REQUIRE(write_outcome.has_value());
        REQUIRE(write_outcome->has_value());
        REQUIRE(got_status);
        REQUIRE(handler->testing_bytes_sent() == unary_wire_bytes);
        REQUIRE(fsm.state() == ConnectionFsm::State::Connected);
        REQUIRE_FALSE(fsm.backpressured());

        const auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.queues == 0);
        REQUIRE(snap.active == 0);
        REQUIRE(snap.total_queued_bytes == 0);
        REQUIRE_FALSE(snap.writer_running);
    }

    // 2. Chunked streaming SearchRequest (header + 3 x 64KB chunks) on the same
    //    sequential connection: must flush every frame through FairWriter and
    //    conserve FSM backpressure accounting 1:1.
    {
        io.restart();
        const std::size_t bytes_before = handler->testing_bytes_sent();
        fsm.on_readable(1);
        fsm.on_header_parsed(ConnectionFsm::FrameInfo{});
        fsm.on_body_parsed();

        std::optional<yams::Result<void>> stream_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &fsm, &stream_outcome]() -> boost::asio::awaitable<void> {
                Request req{std::in_place_type<SearchRequest>,
                            SearchRequest{.query = "non-mux-stream"}};
                stream_outcome = co_await handler->handle_streaming_request(
                    server_sock, req, /*request_id=*/12, &fsm, /*client_expects_streaming=*/true);
            },
            boost::asio::detached);

        std::size_t frames_read = 0;
        std::size_t stream_wire_bytes = 0;
        bool saw_header = false;
        bool saw_last_chunk = false;
        boost::asio::co_spawn(
            io,
            [&client_sock, &framer, &frames_read, &stream_wire_bytes, &saw_header,
             &saw_last_chunk]() -> boost::asio::awaitable<void> {
                while (!saw_last_chunk) {
                    std::array<uint8_t, MessageFramer::HEADER_SIZE> hdr_buf{};
                    co_await boost::asio::async_read(client_sock, boost::asio::buffer(hdr_buf),
                                                     boost::asio::use_awaitable);
                    auto hdr = framer.parse_header(
                        std::span<const uint8_t>(hdr_buf.data(), hdr_buf.size()));
                    REQUIRE(hdr);
                    std::vector<uint8_t> full(hdr_buf.begin(), hdr_buf.end());
                    const auto off = full.size();
                    full.resize(off + hdr.value().payload_size);
                    if (hdr.value().payload_size > 0) {
                        co_await boost::asio::async_read(
                            client_sock,
                            boost::asio::buffer(full.data() + off, hdr.value().payload_size),
                            boost::asio::use_awaitable);
                    }
                    auto msg = framer.parse_frame(full);
                    REQUIRE(msg);
                    REQUIRE(msg.value().requestId == 12);
                    if (hdr.value().is_header_only()) {
                        saw_header = true;
                    }
                    if (hdr.value().is_last_chunk()) {
                        saw_last_chunk = true;
                    }
                    stream_wire_bytes += full.size();
                    ++frames_read;
                }
            },
            boost::asio::detached);

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while ((!stream_outcome.has_value() || !saw_last_chunk) &&
               std::chrono::steady_clock::now() < deadline) {
            io.run_for(std::chrono::milliseconds(20));
        }

        REQUIRE(stream_outcome.has_value());
        REQUIRE(stream_outcome->has_value());
        REQUIRE(saw_header);
        REQUIRE(saw_last_chunk);
        REQUIRE(frames_read == kChunks + 1); // 1 header + 3 chunks
        REQUIRE(handler->testing_bytes_sent() == bytes_before + stream_wire_bytes);
        REQUIRE(fsm.state() == ConnectionFsm::State::Connected);
        REQUIRE_FALSE(fsm.backpressured());

        const auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.queues == 0);
        REQUIRE(snap.active == 0);
        REQUIRE(snap.total_queued_bytes == 0);
        REQUIRE_FALSE(snap.writer_running);
    }
}

TEST_CASE("RequestHandler: FairWriter enforces write_timeout on stalled peer and conserves FSM",
          "[daemon][ipc][mux][timeout]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(0);

    boost::asio::io_context io;
    boost::asio::local::stream_protocol::socket client_sock(io);
    boost::asio::local::stream_protocol::socket server_sock(io);
    boost::asio::local::connect_pair(client_sock, server_sock);

    // Shrink kernel buffers so the payload deterministically stalls even on
    // Linux hosts with large default AF_UNIX socket buffers.
    {
        boost::system::error_code opt_ec;
        server_sock.set_option(boost::asio::socket_base::send_buffer_size(16384), opt_ec);
        opt_ec.clear();
        client_sock.set_option(boost::asio::socket_base::receive_buffer_size(16384), opt_ec);
    }

    const auto queued_bytes_baseline = MuxMetricsRegistry::instance().snapshot().queuedBytes;

    RequestHandler::Config cfg;
    cfg.enable_multiplexing = false;
    cfg.write_timeout = std::chrono::seconds(1);
    auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

    ConnectionFsm fsm;
    REQUIRE_FALSE(fsm.backpressured());

    // Queue 4 x 512KB = 2MB (exceeds kernel AF_UNIX send buffer and drives FSM
    // past its 85% backpressure high watermark). Never read from client_sock so
    // async_write stalls and must time out cleanly.
    constexpr std::size_t kFrameSize = 512ULL * 1024;
    for (int i = 0; i < 4; ++i) {
        REQUIRE(handler->testing_enqueue_frame_sync(
            55, std::vector<uint8_t>(kFrameSize, static_cast<uint8_t>(i)), /*last=*/(i == 3),
            &fsm));
    }
    REQUIRE(fsm.backpressured());

    std::optional<yams::Result<void>> drain_outcome;
    boost::asio::co_spawn(
        io,
        [handler, &server_sock, &fsm, &drain_outcome]() -> boost::asio::awaitable<void> {
            drain_outcome = co_await handler->testing_writer_drain_result(server_sock, &fsm);
        },
        boost::asio::detached);

    const auto start = std::chrono::steady_clock::now();
    while (!drain_outcome.has_value() &&
           (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
        io.run_for(std::chrono::milliseconds(50));
    }

    REQUIRE(drain_outcome.has_value());
    REQUIRE_FALSE(drain_outcome->has_value());
    REQUIRE(drain_outcome->error().code == yams::ErrorCode::Timeout);

    // Every queued byte (active frame, remaining batch, and dropped queue) must
    // be cleared and flushed back out of the FSM.
    REQUIRE_FALSE(fsm.backpressured());
    const auto snap = handler->testing_mux_snapshot();
    REQUIRE(snap.queues == 0);
    REQUIRE(snap.active == 0);
    REQUIRE(snap.total_queued_bytes == 0);
    REQUIRE_FALSE(snap.writer_running);
    REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes == queued_bytes_baseline);
}

TEST_CASE("RequestHandler: FairWriter write error flushes remaining queued bytes from FSM",
          "[daemon][ipc][mux][error-conservation]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(1); // 1 frame per turn so later frames stay in rr_queues_

    boost::asio::io_context io;
    boost::asio::local::stream_protocol::socket client_sock(io);
    boost::asio::local::stream_protocol::socket server_sock(io);
    boost::asio::local::connect_pair(client_sock, server_sock);

    const auto queued_bytes_baseline = MuxMetricsRegistry::instance().snapshot().queuedBytes;

    RequestHandler::Config cfg;
    cfg.enable_multiplexing = false;
    cfg.write_timeout = std::chrono::seconds(5);
    auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

    ConnectionFsm fsm;
    constexpr std::size_t kFrameSize = 512ULL * 1024;
    for (int i = 0; i < 4; ++i) {
        REQUIRE(handler->testing_enqueue_frame_sync(
            77, std::vector<uint8_t>(kFrameSize, static_cast<uint8_t>(i)), /*last=*/(i == 3),
            &fsm));
    }
    REQUIRE(fsm.backpressured());

    // Close peer before draining so the first frame fails with EPIPE/ECONNRESET.
    client_sock.close();

    std::optional<yams::Result<void>> drain_outcome;
    boost::asio::co_spawn(
        io,
        [handler, &server_sock, &fsm, &drain_outcome]() -> boost::asio::awaitable<void> {
            drain_outcome = co_await handler->testing_writer_drain_result(server_sock, &fsm);
        },
        boost::asio::detached);

    const auto start = std::chrono::steady_clock::now();
    while (!drain_outcome.has_value() &&
           (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
        io.run_for(std::chrono::milliseconds(20));
    }

    REQUIRE(drain_outcome.has_value());
    REQUIRE_FALSE(drain_outcome->has_value());
    REQUIRE(drain_outcome->error().code == yams::ErrorCode::NetworkError);
    REQUIRE_FALSE(fsm.backpressured());

    const auto snap = handler->testing_mux_snapshot();
    REQUIRE(snap.queues == 0);
    REQUIRE(snap.active == 0);
    REQUIRE(snap.total_queued_bytes == 0);
    REQUIRE_FALSE(snap.writer_running);
    REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes == queued_bytes_baseline);
}

TEST_CASE("RequestHandler: priority bypass queue beats caps, drains first, and conserves state",
          "[daemon][ipc][mux][priority]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(1);

    SECTION("bypasses saturation caps, drains ahead of normal frames, and accounts bytes") {
        boost::asio::io_context io;
        boost::asio::local::stream_protocol::socket client_sock(io);
        boost::asio::local::stream_protocol::socket server_sock(io);
        boost::asio::local::connect_pair(client_sock, server_sock);

        const auto queued_bytes_baseline = MuxMetricsRegistry::instance().snapshot().queuedBytes;

        constexpr std::size_t kNormalSize = 64ULL * 1024;
        constexpr std::size_t kPrioSize = 4ULL * 1024;

        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.per_request_queue_cap = 2;
        cfg.total_queued_bytes_cap = 2 * kNormalSize;
        cfg.writer_budget_bytes_per_turn = 1;
        auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

        ConnectionFsm fsm;
        // Saturate both per-request frame cap (2) and total bytes cap (2 * kNormalSize).
        auto first =
            handler->testing_enqueue_frame_sync(100, std::vector<uint8_t>(kNormalSize, 0xAA),
                                                /*last=*/false, &fsm);
        REQUIRE(first);
        REQUIRE(first.value()); // writer_running_ flipped false -> true
        auto second = handler->testing_enqueue_frame_sync(
            100, std::vector<uint8_t>(kNormalSize, 0xAA), /*last=*/true, &fsm);
        REQUIRE(second);
        REQUIRE_FALSE(second.value());

        auto rate_limited = handler->testing_enqueue_frame_sync(100, std::vector<uint8_t>(64, 0xBB),
                                                                /*last=*/true, &fsm);
        REQUIRE_FALSE(rate_limited);
        REQUIRE(rate_limited.error().code == yams::ErrorCode::RateLimited);

        auto bytes_capped = handler->testing_enqueue_frame_sync(200, std::vector<uint8_t>(64, 0xCC),
                                                                /*last=*/true, &fsm);
        REQUIRE_FALSE(bytes_capped);
        REQUIRE(bytes_capped.error().code == yams::ErrorCode::ResourceExhausted);

        // Priority bypass must succeed despite both caps being saturated, without starting
        // a second concurrent drain (writer_running_ is already true).
        auto prio =
            handler->testing_enqueue_priority(200, std::vector<uint8_t>(kPrioSize, 0xEE), &fsm);
        REQUIRE(prio);
        REQUIRE_FALSE(prio.value());

        {
            const auto snap = handler->testing_mux_snapshot();
            REQUIRE(snap.priority_frames == 1);
            REQUIRE(snap.queues == 1);
            REQUIRE(snap.active == 1);
            REQUIRE(snap.total_queued_bytes == 2 * kNormalSize + kPrioSize);
            REQUIRE(snap.writer_running);
            REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes ==
                    queued_bytes_baseline + static_cast<int64_t>(2 * kNormalSize + kPrioSize));
        }

        const std::size_t expected_total = kPrioSize + 2 * kNormalSize;
        std::vector<uint8_t> got(expected_total);
        std::atomic_bool reader_ok{false};
        std::atomic_bool reader_done{false};
        boost::asio::co_spawn(
            io,
            [&client_sock, &got, &reader_ok, &reader_done]() -> boost::asio::awaitable<void> {
                boost::system::error_code ec;
                co_await boost::asio::async_read(
                    client_sock, boost::asio::buffer(got),
                    boost::asio::redirect_error(boost::asio::use_awaitable, ec));
                reader_ok.store(!ec, std::memory_order_release);
                reader_done.store(true, std::memory_order_release);
            },
            boost::asio::detached);

        std::optional<yams::Result<void>> drain_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &fsm, &drain_outcome]() -> boost::asio::awaitable<void> {
                drain_outcome = co_await handler->testing_writer_drain_result(server_sock, &fsm);
            },
            boost::asio::detached);

        const auto start = std::chrono::steady_clock::now();
        while ((!drain_outcome.has_value() || !reader_done.load(std::memory_order_acquire)) &&
               (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
            io.run_for(std::chrono::milliseconds(20));
        }

        REQUIRE(drain_outcome.has_value());
        REQUIRE(drain_outcome->has_value());
        REQUIRE(reader_done.load(std::memory_order_acquire));
        REQUIRE(reader_ok.load(std::memory_order_acquire));

        // Priority frame must arrive first with zero interleaved bytes, followed by normal frames.
        REQUIRE(
            std::all_of(got.begin(), got.begin() + kPrioSize, [](uint8_t b) { return b == 0xEE; }));
        REQUIRE(
            std::all_of(got.begin() + kPrioSize, got.end(), [](uint8_t b) { return b == 0xAA; }));

        // Accounting: on_frame_written, FSM, snapshot, and MuxMetricsRegistry all conserve 1:1.
        REQUIRE(handler->testing_bytes_sent() == expected_total);
        REQUIRE_FALSE(fsm.backpressured());
        const auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.priority_frames == 0);
        REQUIRE(snap.queues == 0);
        REQUIRE(snap.active == 0);
        REQUIRE(snap.total_queued_bytes == 0);
        REQUIRE_FALSE(snap.writer_running);
        REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes == queued_bytes_baseline);
    }

    SECTION("enforces kMaxPriorityFrames safety cap and conserves FSM + metrics on drop") {
        boost::asio::io_context io;
        boost::asio::local::stream_protocol::socket client_sock(io);
        boost::asio::local::stream_protocol::socket server_sock(io);
        boost::asio::local::connect_pair(client_sock, server_sock);

        const auto queued_bytes_baseline = MuxMetricsRegistry::instance().snapshot().queuedBytes;

        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.write_timeout = std::chrono::seconds(5);
        auto handler = std::make_shared<RequestHandler>(std::shared_ptr<RequestProcessor>{}, cfg);

        ConnectionFsm fsm;
        constexpr std::size_t kNormalSize = 512ULL * 1024;
        constexpr std::size_t kPrioSize = 32ULL * 1024;
        REQUIRE(handler->testing_enqueue_frame_sync(1, std::vector<uint8_t>(kNormalSize, 0xAA),
                                                    /*last=*/true, &fsm));
        for (std::size_t i = 0; i < FairWriter::kMaxPriorityFrames; ++i) {
            auto r = handler->testing_enqueue_priority(1000 + i,
                                                       std::vector<uint8_t>(kPrioSize, 0xEE), &fsm);
            REQUIRE(r);
            REQUIRE_FALSE(r.value());
        }
        REQUIRE(fsm.backpressured());

        // One more priority frame must be rejected without mutating queues or metrics.
        const auto bytes_before_overflow = handler->testing_mux_snapshot().total_queued_bytes;
        auto overflow =
            handler->testing_enqueue_priority(9999, std::vector<uint8_t>(128, 0xFF), &fsm);
        REQUIRE_FALSE(overflow);
        REQUIRE(overflow.error().code == yams::ErrorCode::ResourceExhausted);
        REQUIRE(handler->testing_mux_snapshot().priority_frames == FairWriter::kMaxPriorityFrames);
        REQUIRE(handler->testing_mux_snapshot().total_queued_bytes == bytes_before_overflow);

        // Close peer so drain fails immediately and must drop both normal and priority queues.
        client_sock.close();

        std::optional<yams::Result<void>> drain_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &fsm, &drain_outcome]() -> boost::asio::awaitable<void> {
                drain_outcome = co_await handler->testing_writer_drain_result(server_sock, &fsm);
            },
            boost::asio::detached);

        const auto start = std::chrono::steady_clock::now();
        while (!drain_outcome.has_value() &&
               (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
            io.run_for(std::chrono::milliseconds(20));
        }

        REQUIRE(drain_outcome.has_value());
        REQUIRE_FALSE(drain_outcome->has_value());
        REQUIRE(drain_outcome->error().code == yams::ErrorCode::NetworkError);
        REQUIRE_FALSE(fsm.backpressured());

        const auto snap = handler->testing_mux_snapshot();
        REQUIRE(snap.priority_frames == 0);
        REQUIRE(snap.queues == 0);
        REQUIRE(snap.active == 0);
        REQUIRE(snap.total_queued_bytes == 0);
        REQUIRE_FALSE(snap.writer_running);
        REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes == queued_bytes_baseline);
    }

    SECTION("write_error_immediate serializes through FairWriter without interleaving") {
        boost::asio::io_context io;
        boost::asio::local::stream_protocol::socket client_sock(io);
        boost::asio::local::stream_protocol::socket server_sock(io);
        boost::asio::local::connect_pair(client_sock, server_sock);

        const auto queued_bytes_baseline = MuxMetricsRegistry::instance().snapshot().queuedBytes;

        // Small total_queued_bytes_cap so streaming chunk for req 2 trips ResourceExhausted
        // and routes its typed error frame through write_error_immediate -> enqueue_priority.
        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.enable_streaming = true;
        cfg.total_queued_bytes_cap = 8ULL * 1024;
        cfg.write_timeout = std::chrono::seconds(5);
        cfg.stream_chunk_timeout = std::chrono::milliseconds(5000);

        auto processor = std::make_shared<UnifiedWriteTestProcessor>(/*chunks=*/1,
                                                                     /*chunk_bytes=*/16ULL * 1024);
        auto handler = std::make_shared<RequestHandler>(processor, cfg);

        // Pre-queue a valid framed StatusResponse for req 1 so FairWriter is already active.
        MessageFramer framer(10ULL * 1024 * 1024);
        Message status_msg;
        status_msg.version = PROTOCOL_VERSION;
        status_msg.requestId = 1;
        StatusResponse sr{};
        sr.running = true;
        sr.ready = true;
        sr.version = "prio-test";
        sr.overallStatus = "ready";
        status_msg.payload = Response{std::in_place_type<StatusResponse>, std::move(sr)};
        std::vector<uint8_t> status_frame;
        REQUIRE(framer.frame_message_into(status_msg, status_frame));
        REQUIRE(status_frame.size() < cfg.total_queued_bytes_cap);

        auto enq = handler->testing_enqueue_frame_sync(1, std::move(status_frame), /*last=*/true);
        REQUIRE(enq);
        REQUIRE(enq.value());

        // Trigger req 2 streaming request: header fits, 16KB chunk trips ResourceExhausted and
        // calls write_error_immediate while FairWriter::drain is active.
        std::optional<yams::Result<void>> req2_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &req2_outcome]() -> boost::asio::awaitable<void> {
                Request req{std::in_place_type<SearchRequest>,
                            SearchRequest{.query = "trigger-cap"}};
                req2_outcome = co_await handler->handle_streaming_request(
                    server_sock, req, /*request_id=*/2, nullptr, /*client_expects_streaming=*/true);
            },
            boost::asio::detached);

        std::optional<yams::Result<void>> drain_outcome;
        boost::asio::co_spawn(
            io,
            [handler, &server_sock, &drain_outcome]() -> boost::asio::awaitable<void> {
                drain_outcome = co_await handler->testing_writer_drain_result(server_sock);
            },
            boost::asio::detached);

        // Read all 3 expected frames (req 1 status, req 2 header, req 2 ResourceExhausted error)
        // and verify every single frame parses cleanly with zero wire corruption.
        std::vector<Message> received;
        std::size_t total_wire_bytes = 0;
        std::atomic_bool reader_done{false};
        boost::asio::co_spawn(
            io,
            [&client_sock, &framer, &received, &total_wire_bytes,
             &reader_done]() -> boost::asio::awaitable<void> {
                for (int i = 0; i < 3; ++i) {
                    std::array<uint8_t, MessageFramer::HEADER_SIZE> hdr_buf{};
                    co_await boost::asio::async_read(client_sock, boost::asio::buffer(hdr_buf),
                                                     boost::asio::use_awaitable);
                    auto hdr = framer.parse_header(
                        std::span<const uint8_t>(hdr_buf.data(), hdr_buf.size()));
                    REQUIRE(hdr);
                    std::vector<uint8_t> full(hdr_buf.begin(), hdr_buf.end());
                    const auto off = full.size();
                    full.resize(off + hdr.value().payload_size);
                    if (hdr.value().payload_size > 0) {
                        co_await boost::asio::async_read(
                            client_sock,
                            boost::asio::buffer(full.data() + off, hdr.value().payload_size),
                            boost::asio::use_awaitable);
                    }
                    auto parsed = framer.parse_frame(full);
                    REQUIRE(parsed);
                    total_wire_bytes += full.size();
                    received.push_back(std::move(parsed.value()));
                }
                reader_done.store(true, std::memory_order_release);
            },
            boost::asio::detached);

        const auto start = std::chrono::steady_clock::now();
        while ((!req2_outcome.has_value() || !drain_outcome.has_value() ||
                !reader_done.load(std::memory_order_acquire)) &&
               (std::chrono::steady_clock::now() - start) < std::chrono::seconds(5)) {
            io.run_for(std::chrono::milliseconds(20));
        }

        REQUIRE(req2_outcome.has_value());
        REQUIRE_FALSE(req2_outcome->has_value());
        REQUIRE(req2_outcome->error().code == yams::ErrorCode::ResourceExhausted);
        REQUIRE(drain_outcome.has_value());
        REQUIRE(drain_outcome->has_value());
        REQUIRE(reader_done.load(std::memory_order_acquire));
        REQUIRE(received.size() == 3);

        bool saw_req1_status = false;
        bool saw_req2_error = false;
        for (const auto& msg : received) {
            const auto* resp = std::get_if<Response>(&msg.payload);
            REQUIRE(resp != nullptr);
            if (msg.requestId == 1 && std::holds_alternative<StatusResponse>(*resp)) {
                saw_req1_status = true;
            }
            if (msg.requestId == 2) {
                if (const auto* err = std::get_if<ErrorResponse>(resp)) {
                    REQUIRE(err->code == yams::ErrorCode::ResourceExhausted);
                    saw_req2_error = true;
                }
            }
        }
        REQUIRE(saw_req1_status);
        REQUIRE(saw_req2_error);
        REQUIRE(handler->testing_bytes_sent() == total_wire_bytes);
        REQUIRE(MuxMetricsRegistry::instance().snapshot().queuedBytes == queued_bytes_baseline);
    }
}

TEST_CASE("RequestHandler: connection close does not race a request's write on another executor",
          "[daemon][ipc][mux][close-race]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    // A multiplexed request runs on the request executor and writes its frames to the
    // connection socket from there, while the connection loop runs on its own executor.
    // An invalid frame makes the loop close the connection while the request is still
    // streaming. Closing the socket under an in-flight async_write raced epoll_reactor
    // (start_op read the descriptor state that close() had just cleared) and crashed.
    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(0);

    // 200 iterations spawn 600 threads and take ~74s on macOS/TSan, risking per-iteration
    // deadline timeouts under full-suite CPU contention; keep the full count on Linux non-TSan.
#if defined(__SANITIZE_THREAD__) || defined(__APPLE__)
    constexpr int kIterations = 40;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
    constexpr int kIterations = 40;
#else
    constexpr int kIterations = 200;
#endif
#else
    constexpr int kIterations = 200;
#endif
    constexpr std::size_t kChunkBytes = 4ULL * 1024;

    for (int iter = 0; iter < kIterations; ++iter) {
        boost::asio::io_context conn_io;
        boost::asio::io_context req_io;
        auto conn_work = boost::asio::make_work_guard(conn_io);
        auto req_work = boost::asio::make_work_guard(req_io);

        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.enable_streaming = true;
        cfg.write_timeout = (iter % 2 == 0) ? std::chrono::seconds(5) : std::chrono::seconds(0);
        cfg.stream_chunk_timeout = std::chrono::milliseconds(5000);
        cfg.cli_executor = req_io.get_executor();

        auto processor =
            std::make_shared<UnifiedWriteTestProcessor>(/*chunks=*/1000000, kChunkBytes);
        auto handler = std::make_shared<RequestHandler>(processor, cfg);

        boost::asio::local::stream_protocol::socket client_sock(conn_io);
        boost::asio::local::stream_protocol::socket server_sock(conn_io);
        boost::asio::local::connect_pair(client_sock, server_sock);
        auto server_ptr =
            std::make_shared<boost::asio::local::stream_protocol::socket>(std::move(server_sock));

        std::atomic<bool> conn_done{false};
        yams::compat::stop_source stop_source;
        boost::asio::co_spawn(
            boost::asio::make_strand(conn_io),
            [handler, server_ptr, token = stop_source.get_token(),
             &conn_done]() -> boost::asio::awaitable<void> {
                co_await handler->handle_connection(server_ptr, token, 1);
                conn_done.store(true, std::memory_order_release);
            },
            boost::asio::detached);
        server_ptr.reset();

        std::thread conn_thread([&conn_io] { conn_io.run(); });
        std::thread req_thread_a([&req_io] { req_io.run(); });
        std::thread req_thread_b([&req_io] { req_io.run(); });

        Message request;
        request.version = 1;
        request.requestId = 1000 + static_cast<uint64_t>(iter);
        request.expectsStreamingResponse = true;
        request.payload =
            Request{std::in_place_type<SearchRequest>, SearchRequest{.query = "close-race"}};
        MessageFramer framer(1024 * 1024);
        std::vector<uint8_t> frame;
        REQUIRE(framer.frame_message_into(request, frame));
        boost::asio::write(client_sock, boost::asio::buffer(frame));

        // Let the stream get going, then send a frame with a bad magic so the
        // connection loop closes the socket while the request is mid-stream.
        std::array<uint8_t, 64 * 1024> sink{};
        std::size_t received = 0;
        const std::size_t close_after = kChunkBytes * static_cast<std::size_t>(1 + iter % 8);
        boost::system::error_code ec;
        while (received < close_after && !ec) {
            received += client_sock.read_some(boost::asio::buffer(sink), ec);
        }
        REQUIRE_FALSE(ec);
        std::array<uint8_t, MessageFramer::HEADER_SIZE> bad_header{};
        bad_header.fill(0xEE);
        boost::asio::write(client_sock, boost::asio::buffer(bad_header), ec);

        // Drain until the server side goes away.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!ec && std::chrono::steady_clock::now() < deadline) {
            (void)client_sock.read_some(boost::asio::buffer(sink), ec);
        }
        CHECK(ec);

        const auto done_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!conn_done.load(std::memory_order_acquire) &&
               std::chrono::steady_clock::now() < done_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        CHECK(conn_done.load(std::memory_order_acquire));

        stop_source.request_stop();
        client_sock.close(ec);
        // The request's pending write lives in conn_io but belongs to req_io, so neither may be
        // destroyed until the request has finished.
        while (handler.use_count() > 1 && std::chrono::steady_clock::now() < done_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        CHECK(handler.use_count() == 1);
        conn_work.reset();
        req_work.reset();
        conn_io.stop();
        req_io.stop();
        conn_thread.join();
        req_thread_a.join();
        req_thread_b.join();
    }
}

namespace {

// Holds every request in process_streaming() until the gate opens, then streams a chunk every
// 200us without end.
class GatedEndlessProcessor final : public RequestProcessor {
public:
    boost::asio::awaitable<Response> process(const Request&) override {
        co_return Response{std::in_place_type<SuccessResponse>, SuccessResponse{"unary"}};
    }

    boost::asio::awaitable<std::optional<Response>> process_streaming(const Request&) override {
        started.fetch_add(1);
        while (!gate_open.load()) {
            co_await pause(std::chrono::milliseconds(1));
        }
        co_return std::nullopt;
    }

    bool supports_streaming(const Request&) const override { return true; }

    boost::asio::awaitable<ResponseChunk> next_chunk() override {
        co_await pause(std::chrono::microseconds(200));
        co_return ResponseChunk{
            .data = Response{std::in_place_type<SuccessResponse>, SuccessResponse{payload_}},
            .is_last_chunk = false,
        };
    }

    std::atomic<int> started{0};
    std::atomic<bool> gate_open{false};

private:
    static boost::asio::awaitable<void> pause(std::chrono::microseconds delay) {
        boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
        timer.expires_after(delay);
        co_await timer.async_wait(boost::asio::use_awaitable);
    }

    std::string payload_ = std::string(4096, 'Z');
};

// A served multiplexed connection whose send buffer starts full, so the first writer blocks
// until the client reads.
struct BlockedMuxConnection {
    BlockedMuxConnection() {
        RequestHandler::Config cfg;
        cfg.enable_multiplexing = true;
        cfg.enable_streaming = true;
        cfg.write_timeout = std::chrono::seconds(0);
        cfg.per_request_queue_cap = 1U << 20U;
        cfg.stream_chunk_timeout = std::chrono::milliseconds(5000);
        cfg.cli_executor = req_io.get_executor();
        handler = std::make_shared<RequestHandler>(processor, cfg);

        auto server = std::make_shared<boost::asio::local::stream_protocol::socket>(conn_io);
        boost::asio::local::connect_pair(client, *server);
        server->non_blocking(true);
        const std::array<char, 1024> junk{};
        boost::system::error_code ec;
        while (!ec) {
            server->write_some(boost::asio::buffer(junk), ec);
        }

        boost::asio::co_spawn(
            boost::asio::make_strand(conn_io),
            [h = handler, server, token = stop_source.get_token(),
             this]() -> boost::asio::awaitable<void> {
                co_await h->handle_connection(server, token, 1);
                done.store(true);
            },
            boost::asio::detached);
        server.reset();
        threads.emplace_back([this] { conn_io.run(); });
        threads.emplace_back([this] { req_io.run(); });
    }

    ~BlockedMuxConnection() {
        processor->gate_open.store(true);
        stop_source.request_stop();
        boost::system::error_code ec;
        client.close(ec);
        // A request's pending write lives in conn_io but belongs to req_io, so neither may be
        // destroyed until every request has finished.
        CHECK(eventually([this] { return handler.use_count() == 1; }));
        conn_io.stop();
        req_io.stop();
        for (auto& thread : threads) {
            thread.join();
        }
    }

    void send_request(std::uint64_t id) {
        Message request;
        request.version = 1;
        request.requestId = id;
        request.expectsStreamingResponse = true;
        request.payload =
            Request{std::in_place_type<SearchRequest>, SearchRequest{.query = "blocked"}};
        MessageFramer framer(1024 * 1024);
        std::vector<uint8_t> frame;
        REQUIRE(framer.frame_message_into(request, frame));
        boost::asio::write(client, boost::asio::buffer(frame));
    }

    template <typename Predicate> static bool eventually(Predicate predicate) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!predicate()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    boost::asio::io_context conn_io;
    boost::asio::io_context req_io;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> conn_work{
        conn_io.get_executor()};
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> req_work{
        req_io.get_executor()};
    std::shared_ptr<GatedEndlessProcessor> processor = std::make_shared<GatedEndlessProcessor>();
    std::shared_ptr<RequestHandler> handler;
    boost::asio::local::stream_protocol::socket client{conn_io};
    yams::compat::stop_source stop_source;
    std::atomic<bool> done{false};
    std::vector<std::thread> threads;
};

} // namespace

TEST_CASE("RequestHandler: an invalid frame closes the connection while a request keeps streaming",
          "[daemon][ipc][mux][close-race]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(0);
    BlockedMuxConnection connection;

    connection.send_request(1);
    REQUIRE(connection.eventually([&] { return connection.processor->started.load() == 1; }));

    // Nothing else is writing, so the connection loop writes the error itself and blocks.
    std::array<uint8_t, MessageFramer::HEADER_SIZE> bad_header{};
    bad_header.fill(0xEE);
    boost::asio::write(connection.client, boost::asio::buffer(bad_header));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // The request now streams faster than the client reads, so the queue never empties.
    connection.processor->gate_open.store(true);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::array<uint8_t, 4096> sink{};
    boost::system::error_code ec;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!ec && std::chrono::steady_clock::now() < deadline) {
        (void)connection.client.read_some(boost::asio::buffer(sink), ec);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK(ec == boost::asio::error::eof);
    CHECK(connection.done.load());
}

TEST_CASE("RequestHandler: a rejected request does not stop the connection from reading",
          "[daemon][ipc][mux]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
    SigpipeIgnoreGuard sigpipe_guard;
    WriterBudgetGuard budget_guard(0);
    BlockedMuxConnection connection;

    connection.send_request(1);
    REQUIRE(connection.eventually([&] { return connection.processor->started.load() == 1; }));
    connection.send_request(1); // Duplicate: rejected, and the client is not reading.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    connection.send_request(2);
    CHECK(connection.eventually([&] { return connection.processor->started.load() == 2; }));
}
