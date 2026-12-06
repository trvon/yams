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
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/request_handler.h>

#include <boost/asio.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <memory>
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
