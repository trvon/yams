// DaemonClient list/status mapping regression tests

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <yams/cli/cli_sync.h>
#include <yams/core/types.h>
#include <yams/daemon/client/asio_connection_pool.h>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>

#ifndef _WIN32
#include <sys/un.h>
#endif

using namespace yams;
using namespace yams::daemon;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

class FixedResponseTransport final : public IClientTransport {
public:
    explicit FixedResponseTransport(const Response& response) : response_(response) {}

    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request) override {
        co_return response_;
    }

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request, const HeaderCallback&, const ChunkCallback&,
                           const ErrorCallback&, const CompleteCallback&) override {
        co_return Error{ErrorCode::InvalidOperation, "streaming not supported"};
    }

private:
    Response response_;
};

class RecordingTransport final : public IClientTransport {
public:
    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request request) override {
        ++unaryRequests;
        lastRequest = std::move(request);
        co_return ListResponse{.totalCount = 1, .queryInfo = "in-process"};
    }

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request request, const HeaderCallback& onHeader, const ChunkCallback&,
                           const ErrorCallback&, const CompleteCallback& onComplete) override {
        ++streamingRequests;
        lastRequest = std::move(request);
        if (onHeader) {
            onHeader(ListResponse{.totalCount = 1, .queryInfo = "in-process"});
        }
        if (onComplete) {
            onComplete();
        }
        co_return Result<void>();
    }

    std::size_t unaryRequests{0};
    std::size_t streamingRequests{0};
    std::optional<Request> lastRequest;
};

fs::path makeTempRuntimeDir(const std::string& name) {
    auto base = fs::temp_directory_path();
#ifndef _WIN32
    constexpr std::size_t maxUnixPath = sizeof(sockaddr_un::sun_path) - 1;
    auto candidate = base / "yams-client-tests" / name / "ipc.sock";
    if (candidate.native().size() >= maxUnixPath) {
        base = fs::path("/tmp");
    }
#endif
    auto dir = base / "yams-client-tests" / name;
    std::error_code ec;
    fs::create_directories(dir, ec);
    return dir;
}

std::string randomSuffix() {
    return std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
}

std::vector<uint8_t> readFrame(boost::asio::local::stream_protocol::socket& sock) {
    MessageFramer::FrameHeader netHeader{};
    boost::system::error_code ec;
    boost::asio::read(sock, boost::asio::buffer(&netHeader, sizeof(netHeader)), ec);
    if (ec) {
        throw std::runtime_error("read header failed: " + ec.message());
    }

    MessageFramer::FrameHeader header = netHeader;
    header.from_network();

    const auto headerBytes = sizeof(netHeader);
    std::vector<uint8_t> frame(headerBytes + header.payload_size);
    std::memcpy(frame.data(), &netHeader, sizeof(netHeader));

    if (header.payload_size > 0) {
        boost::asio::read(sock,
                          boost::asio::buffer(frame.data() + headerBytes, header.payload_size), ec);
        if (ec) {
            throw std::runtime_error("read payload failed: " + ec.message());
        }
    }

    return frame;
}

void writeStatusResponse(boost::asio::local::stream_protocol::socket& sock, uint64_t requestId) {
    MessageFramer framer;

    StatusResponse status{};
    status.running = true;
    status.ready = false;
    status.overallStatus = "initializing";
    status.lifecycleState = "initializing";
    status.retryAfterMs = 200;

    Message responseMsg;
    responseMsg.version = PROTOCOL_VERSION;
    responseMsg.requestId = requestId;
    responseMsg.timestamp = std::chrono::steady_clock::now();
    responseMsg.payload = status;

    auto framed = framer.frame_message(responseMsg);
    if (!framed) {
        throw std::runtime_error("failed to frame response");
    }

    boost::system::error_code ec;
    boost::asio::write(sock, boost::asio::buffer(framed.value()), ec);
    if (ec) {
        throw std::runtime_error("write response failed: " + ec.message());
    }
}

void writeListResponse(boost::asio::local::stream_protocol::socket& sock, uint64_t requestId) {
    MessageFramer framer;

    ListResponse response{};
    response.totalCount = 0;
    response.queryInfo = "list";

    Message responseMsg;
    responseMsg.version = PROTOCOL_VERSION;
    responseMsg.requestId = requestId;
    responseMsg.timestamp = std::chrono::steady_clock::now();
    responseMsg.payload = response;

    auto framed = framer.frame_message(responseMsg);
    if (!framed) {
        throw std::runtime_error("failed to frame list response");
    }

    boost::system::error_code ec;
    boost::asio::write(sock, boost::asio::buffer(framed.value()), ec);
    if (ec) {
        throw std::runtime_error("write list response failed: " + ec.message());
    }
}

void writeAddResponse(boost::asio::local::stream_protocol::socket& sock, uint64_t requestId) {
    MessageFramer framer;

    AddDocumentResponse response{};
    response.hash = "test-hash";
    response.path = "/tmp/test.txt";
    response.message = "queued";

    Message responseMsg;
    responseMsg.version = PROTOCOL_VERSION;
    responseMsg.requestId = requestId;
    responseMsg.timestamp = std::chrono::steady_clock::now();
    responseMsg.payload = response;

    auto framed = framer.frame_message(responseMsg);
    if (!framed) {
        throw std::runtime_error("failed to frame add response");
    }

    boost::system::error_code ec;
    boost::asio::write(sock, boost::asio::buffer(framed.value()), ec);
    if (ec) {
        throw std::runtime_error("write add response failed: " + ec.message());
    }
}

void writePongResponse(boost::asio::local::stream_protocol::socket& sock, uint64_t requestId) {
    MessageFramer framer;

    Message responseMsg;
    responseMsg.version = PROTOCOL_VERSION;
    responseMsg.requestId = requestId;
    responseMsg.timestamp = std::chrono::steady_clock::now();
    responseMsg.payload = PongResponse{.serverTime = std::chrono::steady_clock::now(),
                                       .roundTrip = std::chrono::milliseconds{0}};

    auto framed = framer.frame_message(responseMsg);
    if (!framed) {
        throw std::runtime_error("failed to frame pong response");
    }

    boost::system::error_code ec;
    boost::asio::write(sock, boost::asio::buffer(framed.value()), ec);
    if (ec) {
        throw std::runtime_error("write pong response failed: " + ec.message());
    }
}

} // namespace

TEST_CASE("DaemonClient identifies mismatched IPC response types",
          "[daemon][client][protocol][diagnostics]") {
    auto transport = std::make_shared<FixedResponseTransport>(SuccessResponse{});
    ClientConfig cfg;
    cfg.transportMode = ClientTransportMode::InProcess;
    cfg.transport = transport;

    DaemonClient client(cfg);
    auto result = yams::cli::run_sync(client.call<PruneRequest>(PruneRequest{}), 2s);

    REQUIRE_FALSE(result);
    const auto& message = result.error().message;
    CHECK(message.find("Prune") != std::string::npos);
    CHECK(message.find("PruneResponse") != std::string::npos);
    CHECK(message.find("SuccessResponse") != std::string::npos);
    CHECK(message.find("yams daemon restart") != std::string::npos);
}

TEST_CASE("DaemonClient dispatches through an injected transport", "[daemon][client][transport]") {
    auto transport = std::make_shared<RecordingTransport>();
    ClientConfig cfg;
    cfg.transportMode = ClientTransportMode::InProcess;
    cfg.transport = transport;

    DaemonClient client(cfg);
    auto result = yams::cli::run_sync(client.list(ListRequest{}), 2s);

    REQUIRE(result);
    CHECK(result.value().queryInfo == "in-process");
    CHECK(transport->unaryRequests == 0);
    CHECK(transport->streamingRequests == 1);
    REQUIRE(transport->lastRequest.has_value());
    CHECK(std::holds_alternative<ListRequest>(*transport->lastRequest));
}

TEST_CASE("DaemonClient add accepts a successful transport retry without replaying it again",
          "[daemon][client][add][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("add-retry-success-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));
    std::atomic<int> requestCount{0};

    std::thread serverThread([&] {
        try {
            boost::asio::local::stream_protocol::socket first(serverIo);
            acceptor.accept(first);
            (void)readFrame(first);
            requestCount.fetch_add(1, std::memory_order_relaxed);
            first.close();

            boost::asio::local::stream_protocol::socket retry(serverIo);
            acceptor.accept(retry);
            auto frame = readFrame(retry);
            requestCount.fetch_add(1, std::memory_order_relaxed);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse retried add frame");
            }
            writeAddResponse(retry, parsed.value().requestId);

            // A stale error in the request handler used to trigger an outer AddDocument retry
            // after the transport retry had already succeeded. Give that replay time to arrive.
            std::this_thread::sleep_for(250ms);
            boost::system::error_code availableEc;
            if (retry.available(availableEc) > 0 && !availableEc) {
                auto replay = readFrame(retry);
                requestCount.fetch_add(1, std::memory_order_relaxed);
                auto replayParsed = framer.parse_frame(replay);
                if (replayParsed) {
                    writeAddResponse(retry, replayParsed.value().requestId);
                }
            }
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.autoStart = false;

    DaemonClient client(cfg);
    AddDocumentRequest req;
    req.path = "/tmp/test.txt";
    auto result = yams::cli::run_sync(client.streamingAddDocument(req), 5s);

    if (serverThread.joinable()) {
        serverThread.join();
    }
    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);

    REQUIRE(result.has_value());
    CHECK(result.value().hash == "test-hash");
    CHECK(requestCount.load(std::memory_order_relaxed) == 2);
}

TEST_CASE("DaemonClient ping succeeds when the transport retries after the server closes",
          "[daemon][client][ping][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    // The daemon reaps a connection that went quiet after one response. A pooled client can
    // write its next request just as that happens; the transport then retries on a fresh
    // connection, and the first attempt's EOF must not leak into the caller's result.
    auto runtimeDir = makeTempRuntimeDir("ping-retry-success-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));
    std::atomic<int> requestCount{0};

    std::thread serverThread([&] {
        try {
            boost::asio::local::stream_protocol::socket first(serverIo);
            acceptor.accept(first);
            (void)readFrame(first);
            requestCount.fetch_add(1, std::memory_order_relaxed);
            first.close();

            boost::asio::local::stream_protocol::socket retry(serverIo);
            acceptor.accept(retry);
            auto frame = readFrame(retry);
            requestCount.fetch_add(1, std::memory_order_relaxed);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse retried ping frame");
            }
            writePongResponse(retry, parsed.value().requestId);
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.autoStart = false;

    DaemonClient client(cfg);
    auto result = yams::cli::run_sync(client.ping(), 5s);

    if (serverThread.joinable()) {
        serverThread.join();
    }
    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);

    INFO((result ? std::string{} : result.error().message));
    CHECK(requestCount.load(std::memory_order_relaxed) == 2);
    REQUIRE(result.has_value());
}

TEST_CASE("DaemonClient list returns friendly retry error on StatusResponse",
          "[daemon][client][list][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("list-status-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::thread serverThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(serverIo);
            acceptor.accept(sock);

            auto frame = readFrame(sock);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse request frame");
            }

            const auto& reqMsg = parsed.value();
            REQUIRE(std::holds_alternative<Request>(reqMsg.payload));
            const auto& reqVariant = std::get<Request>(reqMsg.payload);
            REQUIRE(std::holds_alternative<ListRequest>(reqVariant));

            writeStatusResponse(sock, reqMsg.requestId);
            sock.close();
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.initializingRetryBudgetMs = 0ms;
    cfg.autoStart = false;

    DaemonClient client(cfg);
    ListRequest req;
    req.limit = 10;

    auto result = yams::cli::run_sync(client.list(req), 5s);

    if (serverThread.joinable()) {
        serverThread.join();
    }
    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);

    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().code == ErrorCode::InvalidState);
    CHECK(result.error().message.find("Daemon not ready yet") != std::string::npos);
    CHECK(result.error().message.find("initializing") != std::string::npos);
}

TEST_CASE("DaemonClient get reports a starting daemon instead of missing content",
          "[daemon][client][get][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    // A daemon before 0.23.1 answers a get with a StatusResponse while it starts. The client
    // used to drop it and return an empty GetResponse, which cat printed as
    // "Document content not found".
    auto runtimeDir = makeTempRuntimeDir("get-status-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::atomic<bool> sawGet{false};
    std::thread serverThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(serverIo);
            acceptor.accept(sock);

            auto frame = readFrame(sock);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                return;
            }
            const auto& reqMsg = parsed.value();
            if (const auto* reqVariant = std::get_if<Request>(&reqMsg.payload)) {
                sawGet = std::holds_alternative<GetRequest>(*reqVariant);
            }
            writeStatusResponse(sock, reqMsg.requestId);
            sock.close();
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.initializingRetryBudgetMs = 0ms;
    cfg.autoStart = false;

    DaemonClient client(cfg);
    GetRequest req;
    req.hash = std::string(64, 'a');

    auto result = yams::cli::run_sync(client.get(req), 5s);

    if (serverThread.joinable()) {
        serverThread.join();
    }
    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);

    CHECK(sawGet.load());
    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().code == ErrorCode::InvalidState);
    CHECK(result.error().message.find("Daemon not ready yet") != std::string::npos);
    CHECK(result.error().message.find("initializing") != std::string::npos);
}

TEST_CASE("DaemonClient list rewrites repeated EOF to retry guidance",
          "[daemon][client][list][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("list-eof-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::thread serverThread([&] {
        try {
            for (int i = 0; i < 2; ++i) {
                boost::asio::local::stream_protocol::socket sock(serverIo);
                acceptor.accept(sock);
                (void)readFrame(sock);
                sock.close();
            }
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.initializingRetryBudgetMs = 0ms;
    cfg.autoStart = false;

    DaemonClient client(cfg);
    ListRequest req;
    req.limit = 10;

    auto result = yams::cli::run_sync(client.list(req), 5s);

    if (serverThread.joinable()) {
        serverThread.join();
    }
    fs::remove(socketPath, ec);
    AsioConnectionPool::shutdown_all(100ms);

    REQUIRE_FALSE(result.has_value());
    REQUIRE(result.error().code == ErrorCode::InvalidState);
    CHECK(result.error().message.find("try again shortly") != std::string::npos);
    CHECK(result.error().message.find("[ipc:eof]") == std::string::npos);
}

TEST_CASE("DaemonClient status uses a fresh connection for each call",
          "[daemon][client][status][regression]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("status-fresh-connection-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);

    boost::asio::io_context serverIo;
    boost::asio::local::stream_protocol::acceptor acceptor(
        serverIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));

    std::mutex acceptedMutex;
    std::condition_variable acceptedCv;
    std::size_t acceptedCount = 0;
    auto recordAccepted = [&] {
        {
            std::lock_guard<std::mutex> lock(acceptedMutex);
            ++acceptedCount;
        }
        acceptedCv.notify_all();
    };
    auto waitAccepted = [&](std::size_t expected) {
        std::unique_lock<std::mutex> lock(acceptedMutex);
        return acceptedCv.wait_for(lock, 1s, [&] { return acceptedCount >= expected; });
    };
    std::atomic<bool> stop{false};

    std::thread firstServerThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(serverIo);
            acceptor.accept(sock);
            recordAccepted();

            while (!stop.load(std::memory_order_acquire)) {
                auto frame = readFrame(sock);
                MessageFramer framer;
                auto parsed = framer.parse_frame(frame);
                if (!parsed) {
                    throw std::runtime_error("failed to parse request frame");
                }

                const auto& reqMsg = parsed.value();
                REQUIRE(std::holds_alternative<Request>(reqMsg.payload));
                const auto& reqVariant = std::get<Request>(reqMsg.payload);
                REQUIRE(std::holds_alternative<StatusRequest>(reqVariant));

                writeStatusResponse(sock, reqMsg.requestId);
            }
        } catch (...) {
        }
    });

    std::thread secondServerThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(serverIo);
            acceptor.accept(sock);
            recordAccepted();

            auto frame = readFrame(sock);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse request frame");
            }

            const auto& reqMsg = parsed.value();
            REQUIRE(std::holds_alternative<Request>(reqMsg.payload));
            const auto& reqVariant = std::get<Request>(reqMsg.payload);
            REQUIRE(std::holds_alternative<StatusRequest>(reqVariant));

            writeStatusResponse(sock, reqMsg.requestId);
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.autoStart = false;

    DaemonClient client(cfg);

    auto first = yams::cli::run_sync(client.status(), 5s);
    REQUIRE(waitAccepted(1));
    REQUIRE(first.has_value());

    auto second = yams::cli::run_sync(client.status(), 5s);
    REQUIRE(waitAccepted(2));
    REQUIRE(second.has_value());

    stop.store(true, std::memory_order_release);
    AsioConnectionPool::shutdown_all(100ms);
    if (firstServerThread.joinable()) {
        firstServerThread.join();
    }
    if (secondServerThread.joinable()) {
        secondServerThread.join();
    }
    boost::system::error_code closeEc;
    acceptor.close(closeEc);
    fs::remove(socketPath, ec);
}

TEST_CASE("DaemonClient routes status to proxy and list to main socket",
          "[daemon][client][proxy][routing]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif

    auto runtimeDir = makeTempRuntimeDir("proxy-routing-" + randomSuffix());
    auto socketPath = runtimeDir / "ipc.sock";
    auto proxyPath = runtimeDir / "ipc.proxy.sock";
    std::error_code ec;
    fs::remove(socketPath, ec);
    fs::remove(proxyPath, ec);

    boost::asio::io_context mainIo;
    boost::asio::local::stream_protocol::acceptor mainAcceptor(
        mainIo, boost::asio::local::stream_protocol::endpoint(socketPath.string()));
    boost::asio::io_context proxyIo;
    boost::asio::local::stream_protocol::acceptor proxyAcceptor(
        proxyIo, boost::asio::local::stream_protocol::endpoint(proxyPath.string()));

    std::promise<void> proxyAccepted;
    std::promise<void> mainAccepted;

    std::thread proxyThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(proxyIo);
            proxyAcceptor.accept(sock);
            proxyAccepted.set_value();

            auto frame = readFrame(sock);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse proxy request frame");
            }

            const auto& reqMsg = parsed.value();
            REQUIRE(std::holds_alternative<Request>(reqMsg.payload));
            const auto& reqVariant = std::get<Request>(reqMsg.payload);
            REQUIRE(std::holds_alternative<StatusRequest>(reqVariant));

            writeStatusResponse(sock, reqMsg.requestId);
        } catch (...) {
        }
    });

    std::thread mainThread([&] {
        try {
            boost::asio::local::stream_protocol::socket sock(mainIo);
            mainAcceptor.accept(sock);
            mainAccepted.set_value();

            auto frame = readFrame(sock);
            MessageFramer framer;
            auto parsed = framer.parse_frame(frame);
            if (!parsed) {
                throw std::runtime_error("failed to parse main request frame");
            }

            const auto& reqMsg = parsed.value();
            REQUIRE(std::holds_alternative<Request>(reqMsg.payload));
            const auto& reqVariant = std::get<Request>(reqMsg.payload);
            REQUIRE(std::holds_alternative<ListRequest>(reqVariant));

            writeListResponse(sock, reqMsg.requestId);
        } catch (...) {
        }
    });

    ClientConfig cfg;
    cfg.socketPath = socketPath;
    cfg.proxySocketPath = proxyPath;
    cfg.requestTimeout = 3s;
    cfg.headerTimeout = 3s;
    cfg.bodyTimeout = 3s;
    cfg.autoStart = false;

    DaemonClient client(cfg);

    auto statusResult = yams::cli::run_sync(client.status(), 5s);
    REQUIRE(proxyAccepted.get_future().wait_for(1s) == std::future_status::ready);
    REQUIRE(statusResult.has_value());

    ListRequest listReq;
    listReq.limit = 1;
    auto listResult = yams::cli::run_sync(client.list(listReq), 5s);
    REQUIRE(mainAccepted.get_future().wait_for(1s) == std::future_status::ready);
    REQUIRE(listResult.has_value());

    if (proxyThread.joinable()) {
        proxyThread.join();
    }
    if (mainThread.joinable()) {
        mainThread.join();
    }
    boost::system::error_code closeEc;
    mainAcceptor.close(closeEc);
    proxyAcceptor.close(closeEc);
    fs::remove(socketPath, ec);
    fs::remove(proxyPath, ec);
    AsioConnectionPool::shutdown_all(100ms);
}

TEST_CASE("DaemonClient auto-retries transient initializing responses within budget",
          "[daemon][client][initializing][retry]") {
    class ScriptedInitializingTransport final : public IClientTransport {
    public:
        explicit ScriptedInitializingTransport(int failCount) : failCount_(failCount) {}

        boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
        send_request(Request) override {
            const int attempt = ++unaryAttempts;
            if (attempt <= failCount_) {
                ErrorResponse err{};
                err.code = ErrorCode::InvalidState;
                err.message = "Daemon not ready yet (status=initializing)";
                err.retry = ErrorResponse::RetryInfo{25, "initializing"};
                co_return Response{err};
            }
            UpdateDocumentResponse ok{};
            ok.hash = "abc123";
            ok.metadataUpdated = true;
            co_return Response{ok};
        }

        boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
        send_request_streaming(Request, const HeaderCallback& onHeader, const ChunkCallback&,
                               const ErrorCallback&, const CompleteCallback& onComplete) override {
            const int attempt = ++streamingAttempts;
            if (attempt <= failCount_) {
                ErrorResponse err{};
                err.code = ErrorCode::InvalidState;
                err.message = "Daemon not ready yet (status=initializing)";
                err.retry = ErrorResponse::RetryInfo{25, "initializing"};
                if (onHeader) {
                    onHeader(Response{err});
                }
                if (onComplete) {
                    onComplete();
                }
                co_return Result<void>();
            }
            if (onHeader) {
                onHeader(ListResponse{.totalCount = 7, .queryInfo = "ready-after-retry"});
            }
            if (onComplete) {
                onComplete();
            }
            co_return Result<void>();
        }

        std::atomic<int> unaryAttempts{0};
        std::atomic<int> streamingAttempts{0};

    private:
        int failCount_{0};
    };

    SECTION("unary call succeeds after transient initializing responses") {
        auto transport = std::make_shared<ScriptedInitializingTransport>(2);
        ClientConfig cfg;
        cfg.transport = transport;
        cfg.autoStart = false;
        cfg.initializingRetryBudgetMs = 500ms;
        DaemonClient client(cfg);

        UpdateDocumentRequest req;
        req.hash = "abc123";
        auto res = yams::cli::run_sync(client.call(req), 3s);
        REQUIRE(res.has_value());
        CHECK(res.value().hash == "abc123");
        CHECK(transport->unaryAttempts.load() == 3);
    }

    SECTION("streaming call succeeds after transient initializing responses") {
        auto transport = std::make_shared<ScriptedInitializingTransport>(2);
        ClientConfig cfg;
        cfg.transport = transport;
        cfg.autoStart = false;
        cfg.initializingRetryBudgetMs = 500ms;
        DaemonClient client(cfg);

        ListRequest req;
        req.limit = 5;
        auto res = yams::cli::run_sync(client.list(req), 3s);
        REQUIRE(res.has_value());
        CHECK(res.value().totalCount == 7);
        CHECK(transport->streamingAttempts.load() == 3);
    }

    SECTION("fails cleanly once initializing retry budget expires") {
        auto transport = std::make_shared<ScriptedInitializingTransport>(100);
        ClientConfig cfg;
        cfg.transport = transport;
        cfg.autoStart = false;
        cfg.initializingRetryBudgetMs = 200ms;
        DaemonClient client(cfg);

        ListRequest req;
        req.limit = 5;
        auto res = yams::cli::run_sync(client.list(req), 3s);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::InvalidState);
        CHECK(res.error().message.find("Daemon not ready yet") != std::string::npos);
        CHECK(transport->streamingAttempts.load() >= 2);
    }
}

TEST_CASE("DaemonClient::call preserves structured conflict detailsJson on ErrorResponse",
          "[daemon][client][conflict]") {
    ErrorResponse conflict{};
    conflict.code = ErrorCode::Conflict;
    conflict.message = "conflict: metadata key 'status' has value 'claimed' (expected 'open')";
    conflict.detailsJson =
        R"({"current_hash":"deadbeef","current_version":3,"current_metadata":{"status":"claimed"}})";

    ClientConfig cfg;
    cfg.transport = std::make_shared<FixedResponseTransport>(Response{conflict});
    cfg.autoStart = false;
    cfg.initializingRetryBudgetMs = 0ms;
    DaemonClient client(cfg);

    UpdateDocumentRequest req;
    req.hash = "deadbeef";
    auto res = yams::cli::run_sync(client.call(req), 3s);
    REQUIRE_FALSE(res.has_value());
    CHECK(res.error().code == ErrorCode::Conflict);
    CHECK(res.error().message == conflict.message);
    REQUIRE(res.error().detailsJson.has_value());
    CHECK(*res.error().detailsJson == *conflict.detailsJson);
}
