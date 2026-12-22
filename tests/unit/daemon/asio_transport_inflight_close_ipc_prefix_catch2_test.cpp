// AsioTransportAdapter unit tests for IPC failure prefix preservation

#include <catch2/catch_test_macros.hpp>

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/buffer.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/asio/write.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <future>
#include <thread>
#include <vector>

#include <yams/core/types.h>
#include <yams/daemon/client/asio_connection_pool.h>
#include <yams/daemon/client/asio_transport.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/client/ipc_failure.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>

#ifndef _WIN32
#include <sys/un.h>
#endif

using namespace yams::daemon;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

fs::path makeTempRuntimeDir(const std::string& name) {
    auto base = fs::temp_directory_path();
#ifndef _WIN32
    constexpr std::size_t maxUnixPath = sizeof(sockaddr_un::sun_path) - 1;
    auto candidate = base / "yams-transport-tests" / name / "ipc.sock";
    if (candidate.native().size() >= maxUnixPath) {
        base = fs::path("/tmp");
    }
#endif
    auto dir = base / "yams-transport-tests" / name;
    std::error_code ec;
    fs::create_directories(dir, ec);
    return dir;
}

std::string randomSuffix() {
    return std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
}

bool hasIpcPrefix(const std::string& message) {
    return message.rfind(std::string(kIpcFailurePrefix), 0) == 0;
}

} // namespace

TEST_CASE("AsioTransportAdapter preserves [ipc:*] prefix when server closes with inflight requests",
          "[daemon][transport][unit][ipc]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("inflight-close-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context server_io;
    boost::asio::local::stream_protocol::acceptor acceptor(
        server_io, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::promise<void> accepted;
    auto acceptedFuture = accepted.get_future();
    std::promise<void> closeNow;

    std::thread server_thread([&] {
        boost::system::error_code bec;
        boost::asio::local::stream_protocol::socket sock(server_io);
        acceptor.accept(sock, bec);
        if (bec) {
            accepted.set_exception(
                std::make_exception_ptr(std::runtime_error("accept failed: " + bec.message())));
            return;
        }

        // Only allow a single client connection to ensure all requests share the same underlying
        // socket/handlers map.
        acceptor.close(bec);

        accepted.set_value();
        closeNow.get_future().wait();

        // Close without sending any response frames. This should surface as EOF in the client's
        // read loop and must preserve the [ipc:*] error prefix.
        sock.close(bec);
    });

    TransportOptions opts;
    opts.socketPath = socketPath;
    opts.poolEnabled = true;
    // Allow multiple pending requests on one socket, then close the socket to
    // force EOF/cancelled IPC errors while handlers are still inflight.
    opts.maxInflight = 8;
    opts.requestTimeout = 10s;
    opts.headerTimeout = 2s;
    opts.bodyTimeout = 2s;

    AsioTransportAdapter adapter(opts);

    constexpr int kNumInflight = 4;
    std::vector<std::future<yams::Result<Response>>> futures;
    futures.reserve(kNumInflight);

    for (int i = 0; i < kNumInflight; ++i) {
        futures.push_back(boost::asio::co_spawn(GlobalIOContext::global_executor(),
                                                adapter.send_request(Request{StatusRequest{}}),
                                                boost::asio::use_future));
        if (i == 0) {
            REQUIRE(acceptedFuture.wait_for(2s) == std::future_status::ready);
            REQUIRE_NOTHROW(acceptedFuture.get());
        }
        // Stagger starts so each request can connect/write and release the connection for reuse.
        std::this_thread::sleep_for(50ms);
    }

    closeNow.set_value();
    server_thread.join();

    bool sawPeerClose = false;
    for (auto& f : futures) {
        REQUIRE(f.wait_for(3s) == std::future_status::ready);
        auto r = f.get();
        REQUIRE_FALSE(r.has_value());
        REQUIRE(hasIpcPrefix(r.error().message));
        auto kind = parseIpcFailureKind(r.error().message);
        REQUIRE(kind.has_value());
        if (*kind == IpcFailureKind::Eof || *kind == IpcFailureKind::Cancelled ||
            *kind == IpcFailureKind::ResetOrBrokenPipe) {
            sawPeerClose = true;
        }
    }
    REQUIRE(sawPeerClose);

    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);
}

TEST_CASE("AsioTransportAdapter never calls streaming callbacks after a cancelled request returns",
          "[daemon][transport][unit][cancel]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    // The callbacks borrow the caller's frame, so none may start, or still be running, once
    // send_request_streaming() has returned.
    bool callbackRunningAtCancel = false;
    SECTION("the response arrives after the cancelled request returned") {}
    SECTION("a callback is running when the request is cancelled") {
        callbackRunningAtCancel = true;
    }

    auto runtimeDir = makeTempRuntimeDir("cancel-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    boost::asio::io_context server_io;
    boost::asio::local::stream_protocol::acceptor acceptor(
        server_io, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::promise<void> requestRead;
    std::promise<void> sendResponse;
    std::promise<void> closeServer;
    auto closeFuture = closeServer.get_future();
    std::thread server([&, sendFuture = sendResponse.get_future()]() mutable {
        boost::system::error_code bec;
        boost::asio::local::stream_protocol::socket sock(server_io);
        acceptor.accept(sock, bec);

        std::vector<uint8_t> frame(MessageFramer::HEADER_SIZE);
        boost::asio::read(sock, boost::asio::buffer(frame), bec);
        MessageFramer::FrameHeader header;
        std::memcpy(&header, frame.data(), sizeof(header));
        header.from_network();
        frame.resize(frame.size() + header.payload_size);
        boost::asio::read(sock, boost::asio::buffer(frame) + MessageFramer::HEADER_SIZE, bec);

        MessageFramer framer;
        auto request = framer.parse_frame(frame);
        requestRead.set_value();
        sendFuture.wait();
        if (request) {
            Message reply;
            reply.version = PROTOCOL_VERSION;
            reply.requestId = request.value().requestId;
            reply.timestamp = std::chrono::steady_clock::now();
            reply.payload = Response{StatusResponse{}};
            std::vector<uint8_t> out;
            if (framer.frame_message_into(reply, out)) {
                boost::asio::write(sock, boost::asio::buffer(out), bec);
            }
        }
        closeFuture.wait_for(5s);
    });

    TransportOptions opts;
    opts.socketPath = socketPath;
    opts.poolEnabled = true;
    opts.requestTimeout = 10s;
    opts.headerTimeout = 5s;
    opts.bodyTimeout = 5s;
    AsioTransportAdapter adapter(opts);

    std::atomic<bool> returned{false};
    std::atomic<int> callsAfterReturn{0};
    std::promise<void> callbackEntered;
    auto onHeader = [&](const Response&) {
        if (callbackRunningAtCancel) {
            callbackEntered.set_value();
            std::this_thread::sleep_for(150ms);
        }
        if (returned.load()) {
            ++callsAfterReturn;
        }
    };
    auto onComplete = [&] {
        if (returned.load()) {
            ++callsAfterReturn;
        }
    };

    auto strand = boost::asio::make_strand(GlobalIOContext::global_executor());
    boost::asio::cancellation_signal cancel;
    auto done = boost::asio::co_spawn(
        strand,
        [&]() -> boost::asio::awaitable<void> {
            struct MarkReturned {
                std::atomic<bool>& flag;
                ~MarkReturned() { flag.store(true); }
            } mark{returned};
            (void)co_await adapter.send_request_streaming(
                Request{StatusRequest{}}, onHeader, [](const Response&, bool) { return true; },
                [](const yams::Error&) {}, onComplete);
        },
        boost::asio::bind_cancellation_slot(cancel.slot(), boost::asio::use_future));

    REQUIRE(requestRead.get_future().wait_for(5s) == std::future_status::ready);
    auto emitCancel = [&] {
        boost::asio::post(strand, [&] { cancel.emit(boost::asio::cancellation_type::terminal); });
    };
    if (callbackRunningAtCancel) {
        sendResponse.set_value();
        CHECK(callbackEntered.get_future().wait_for(5s) == std::future_status::ready);
        emitCancel();
        CHECK(done.wait_for(5s) == std::future_status::ready);
    } else {
        emitCancel();
        CHECK(done.wait_for(5s) == std::future_status::ready);
        sendResponse.set_value();
    }
    std::this_thread::sleep_for(300ms);
    CHECK(callsAfterReturn.load() == 0);

    closeServer.set_value();
    server.join();
    AsioConnectionPool::shutdown_all(100ms);
}
