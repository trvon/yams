// pi-lens-ignore: fatal error
#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/ipc/request_context_registry.h>
#include <yams/daemon/ipc/request_handler.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <boost/asio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#ifndef _WIN32
#include <csignal>
#endif
#include <memory>
#include <mutex>
#include <optional>
#include <thread>

using namespace std::chrono_literals;
using namespace yams;
using namespace yams::daemon;

namespace {

#ifndef _WIN32
struct ScopedSigpipeIgnore {
    void (*prev_)(int);
    ScopedSigpipeIgnore() : prev_(std::signal(SIGPIPE, SIG_IGN)) {}
    ~ScopedSigpipeIgnore() { (void)std::signal(SIGPIPE, prev_); }
};
#endif

std::shared_ptr<metadata::ConnectionPool> getRepairCancelTestPool() {
    static std::shared_ptr<metadata::ConnectionPool> pool = [] {
        metadata::ConnectionPoolConfig cfg{};
        cfg.enableWAL = false;
        cfg.enableForeignKeys = false;
        auto p = std::make_shared<metadata::ConnectionPool>(":memory:", cfg);
        (void)p->initialize();
        return p;
    }();
    return pool;
}

class BlockingRepairMetadataRepository final : public metadata::MetadataRepository {
public:
    BlockingRepairMetadataRepository() : metadata::MetadataRepository(*getRepairCancelTestPool()) {}

    Result<std::vector<metadata::DocumentInfo>>
    queryDocuments(const metadata::DocumentQueryOptions&) override {
        std::unique_lock<std::mutex> lk(mu_);
        entered_ = true;
        cv_.notify_all();
        cv_.wait(lk, [&] { return released_; });
        return std::vector<metadata::DocumentInfo>{};
    }

    bool waitUntilEntered(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, timeout, [&] { return entered_; });
    }

    void release() {
        std::lock_guard<std::mutex> lk(mu_);
        released_ = true;
        cv_.notify_all();
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool entered_{false};
    bool released_{false};
};

template <typename Fn> class ScopeExit {
public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ~ScopeExit() { fn_(); }

private:
    Fn fn_;
};

bool waitForCondition(std::chrono::milliseconds timeout, const std::function<bool()>& predicate) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(10ms);
    }
    return predicate();
}

std::optional<Message> readMessageWithTimeout(boost::asio::local::stream_protocol::socket& socket,
                                              MessageFramer& framer,
                                              std::chrono::milliseconds timeout) {
    auto waitForBytes = [&](std::size_t bytes) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        boost::system::error_code ec;
        while (std::chrono::steady_clock::now() < deadline) {
            if (socket.available(ec) >= bytes) {
                return !ec;
            }
            if (ec) {
                return false;
            }
            std::this_thread::sleep_for(5ms);
        }
        return false;
    };

    if (!waitForBytes(MessageFramer::HEADER_SIZE)) {
        return std::nullopt;
    }

    std::array<uint8_t, MessageFramer::HEADER_SIZE> headerBuf{};
    boost::asio::read(socket, boost::asio::buffer(headerBuf));

    auto headerResult =
        framer.parse_header(std::span<const uint8_t>(headerBuf.data(), headerBuf.size()));
    REQUIRE(headerResult);

    std::vector<uint8_t> frame(headerBuf.begin(), headerBuf.end());
    const auto payloadSize = headerResult.value().payload_size;
    if (payloadSize > 0) {
        if (!waitForBytes(payloadSize)) {
            return std::nullopt;
        }
        std::vector<uint8_t> payload(payloadSize);
        boost::asio::read(socket, boost::asio::buffer(payload));
        frame.insert(frame.end(), payload.begin(), payload.end());
    }

    auto messageResult = framer.parse_frame(frame);
    REQUIRE(messageResult);
    return messageResult.value();
}

} // namespace

TEST_CASE("RequestHandler: canceled RepairRequest streaming completes without deadlock",
          "[daemon][ipc][repair][cancel]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
#ifndef _WIN32
    ScopedSigpipeIgnore sigpipeGuard;
#endif

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    auto repo = std::make_shared<BlockingRepairMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.startRepairService([] { return size_t{0}; });
    ScopeExit stopRepair([&] { serviceManager.stopRepairService(); });
    ScopeExit releaseRepo([&] { repo->release(); });

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);

    // io_context must outlive the RequestHandler: the handler's internal
    // write_strand_exec_ holds a strand bound to io's strand_executor_service,
    // and destroying io first would invalidate the strand before ~RequestHandler
    // releases it.
    boost::asio::io_context io;

    RequestHandler::Config handlerConfig;
    handlerConfig.enable_multiplexing = true;
    handlerConfig.enable_streaming = true;
    handlerConfig.stream_chunk_timeout = 25ms;
    auto handler = std::make_shared<RequestHandler>(&dispatcher, handlerConfig);

    boost::asio::local::stream_protocol::socket clientSock(io);
    boost::asio::local::stream_protocol::socket serverSock(io);
    boost::asio::local::connect_pair(clientSock, serverSock);

    yams::compat::stop_source stopSource;
    auto serverSockPtr =
        std::make_shared<boost::asio::local::stream_protocol::socket>(std::move(serverSock));
    boost::asio::co_spawn(
        io,
        [handler, serverSockPtr, token = stopSource.get_token()]() -> boost::asio::awaitable<void> {
            co_await handler->handle_connection(serverSockPtr, token, 1);
            co_return;
        },
        boost::asio::detached);

    auto work = boost::asio::make_work_guard(io);
    std::thread ioThread([&io]() { io.run(); });
    ScopeExit stopIo([&] {
        stopSource.request_stop();
        boost::system::error_code ec;
        clientSock.close(ec);
        work.reset();
        if (ioThread.joinable()) {
            ioThread.join();
        }
    });

    constexpr uint64_t kRequestId = 77;
    RepairRequest repairReq;
    repairReq.repairDownloads = true;

    Message request;
    request.version = 1;
    request.requestId = kRequestId;
    request.expectsStreamingResponse = true;
    request.payload = Request{std::in_place_type<RepairRequest>, repairReq};

    MessageFramer framer(1024 * 1024);
    std::vector<uint8_t> frame;
    REQUIRE(framer.frame_message_into(request, frame));
    boost::asio::write(clientSock, boost::asio::buffer(frame));

    auto headerMessage = readMessageWithTimeout(clientSock, framer, 2s);
    REQUIRE(headerMessage.has_value());
    CHECK(headerMessage->requestId == kRequestId);

    REQUIRE(repo->waitUntilEntered(2s));
    REQUIRE(waitForCondition(
        2s, [&] { return RequestContextRegistry::instance().cancel(kRequestId); }));

    bool sawCancelled = false;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < deadline && !sawCancelled) {
        auto message = readMessageWithTimeout(clientSock, framer, 500ms);
        if (!message.has_value()) {
            continue;
        }
        CHECK(message->requestId == kRequestId);

        auto* payload = std::get_if<Response>(&message->payload);
        REQUIRE(payload != nullptr);
        if (auto* error = std::get_if<ErrorResponse>(payload)) {
            CHECK(error->code == ErrorCode::OperationCancelled);
            CHECK(error->message == "Request canceled");
            sawCancelled = true;
        }
    }

    REQUIRE(sawCancelled);
}

TEST_CASE("RequestHandler: RepairRequest streaming writes refresh connection activity",
          "[daemon][ipc][repair][activity]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
#ifndef _WIN32
    ScopedSigpipeIgnore sigpipeGuard;
#endif

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    auto repo = std::make_shared<BlockingRepairMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.startRepairService([] { return size_t{0}; });
    ScopeExit stopRepair([&] { serviceManager.stopRepairService(); });
    ScopeExit releaseRepo([&] { repo->release(); });

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);
    boost::asio::io_context io;

    RequestHandler::Config handlerConfig;
    handlerConfig.enable_multiplexing = true;
    handlerConfig.enable_streaming = true;
    handlerConfig.stream_chunk_timeout = 50ms;
    auto handler = std::make_shared<RequestHandler>(&dispatcher, handlerConfig);

    boost::asio::local::stream_protocol::socket clientSock(io);
    boost::asio::local::stream_protocol::socket serverSock(io);
    boost::asio::local::connect_pair(clientSock, serverSock);

    yams::compat::stop_source stopSource;
    auto serverSockPtr =
        std::make_shared<boost::asio::local::stream_protocol::socket>(std::move(serverSock));
    std::atomic<size_t> activityCount{0};
    boost::asio::co_spawn(
        io,
        [handler, serverSockPtr, token = stopSource.get_token(),
         &activityCount]() -> boost::asio::awaitable<void> {
            co_await handler->handle_connection(serverSockPtr, token, 1, [&activityCount] {
                activityCount.fetch_add(1, std::memory_order_relaxed);
            });
            co_return;
        },
        boost::asio::detached);

    auto work = boost::asio::make_work_guard(io);
    std::thread ioThread([&io]() { io.run(); });
    ScopeExit stopIo([&] {
        stopSource.request_stop();
        boost::system::error_code ec;
        clientSock.close(ec);
        work.reset();
        if (ioThread.joinable()) {
            ioThread.join();
        }
    });

    constexpr uint64_t kRequestId = 78;
    RepairRequest repairReq;
    repairReq.repairDownloads = true;

    Message request;
    request.version = 1;
    request.requestId = kRequestId;
    request.expectsStreamingResponse = true;
    request.payload = Request{std::in_place_type<RepairRequest>, repairReq};

    MessageFramer framer(1024 * 1024);
    std::vector<uint8_t> frame;
    REQUIRE(framer.frame_message_into(request, frame));
    boost::asio::write(clientSock, boost::asio::buffer(frame));

    auto headerMessage = readMessageWithTimeout(clientSock, framer, 2s);
    REQUIRE(headerMessage.has_value());
    CHECK(headerMessage->requestId == kRequestId);
    REQUIRE(repo->waitUntilEntered(2s));

    const auto baseline = activityCount.load(std::memory_order_relaxed);
    REQUIRE(baseline >= 1);
    REQUIRE(waitForCondition(
        2s, [&] { return activityCount.load(std::memory_order_relaxed) > baseline; }));
}

TEST_CASE("RequestHandler: duplicate live request_id is rejected without clobbering active context",
          "[daemon][ipc][repair][mux][request-id]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
#ifndef _WIN32
    ScopedSigpipeIgnore sigpipeGuard;
#endif

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    auto repo = std::make_shared<BlockingRepairMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.startRepairService([] { return size_t{0}; });
    ScopeExit stopRepair([&] { serviceManager.stopRepairService(); });
    ScopeExit releaseRepo([&] { repo->release(); });

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);
    boost::asio::io_context io;

    RequestHandler::Config handlerConfig;
    handlerConfig.enable_multiplexing = true;
    handlerConfig.enable_streaming = true;
    handlerConfig.stream_chunk_timeout = 500ms;
    auto handler = std::make_shared<RequestHandler>(&dispatcher, handlerConfig);

    boost::asio::local::stream_protocol::socket clientSock(io);
    boost::asio::local::stream_protocol::socket serverSock(io);
    boost::asio::local::connect_pair(clientSock, serverSock);

    yams::compat::stop_source stopSource;
    auto serverSockPtr =
        std::make_shared<boost::asio::local::stream_protocol::socket>(std::move(serverSock));
    boost::asio::co_spawn(
        io,
        [handler, serverSockPtr, token = stopSource.get_token()]() -> boost::asio::awaitable<void> {
            co_await handler->handle_connection(serverSockPtr, token, 1);
            co_return;
        },
        boost::asio::detached);

    auto work = boost::asio::make_work_guard(io);
    std::thread ioThread([&io]() { io.run(); });
    ScopeExit stopIo([&] {
        stopSource.request_stop();
        boost::system::error_code ec;
        clientSock.close(ec);
        work.reset();
        if (ioThread.joinable()) {
            ioThread.join();
        }
    });

    constexpr uint64_t kRequestId = 79;
    RepairRequest repairReq;
    repairReq.repairDownloads = true;

    Message firstReq;
    firstReq.version = 1;
    firstReq.requestId = kRequestId;
    firstReq.expectsStreamingResponse = true;
    firstReq.payload = Request{std::in_place_type<RepairRequest>, repairReq};

    MessageFramer framer(1024 * 1024);
    std::vector<uint8_t> frame;
    REQUIRE(framer.frame_message_into(firstReq, frame));
    boost::asio::write(clientSock, boost::asio::buffer(frame));

    auto headerMessage = readMessageWithTimeout(clientSock, framer, 2s);
    REQUIRE(headerMessage.has_value());
    CHECK(headerMessage->requestId == kRequestId);
    REQUIRE(repo->waitUntilEntered(2s));

    // Send a second request reusing the live request_id; handler must reject it cleanly
    // without overwriting the active RequestContext for the in-flight repair stream.
    Message dupReq;
    dupReq.version = 1;
    dupReq.requestId = kRequestId;
    dupReq.expectsStreamingResponse = false;
    dupReq.payload = Request{PingRequest{}};
    frame.clear();
    REQUIRE(framer.frame_message_into(dupReq, frame));
    boost::asio::write(clientSock, boost::asio::buffer(frame));

    // The in-flight RepairRequest may emit streaming progress frames on kRequestId before the
    // duplicate-id ErrorResponse is drained; skip those frames and verify no PongResponse arrives.
    std::optional<ErrorResponse> dupError;
    for (int attempt = 0; attempt < 16 && !dupError.has_value(); ++attempt) {
        auto msg = readMessageWithTimeout(clientSock, framer, 2s);
        REQUIRE(msg.has_value());
        CHECK(msg->requestId == kRequestId);
        auto* respPayload = std::get_if<Response>(&msg->payload);
        REQUIRE(respPayload != nullptr);
        CHECK_FALSE(std::holds_alternative<PongResponse>(*respPayload));
        if (auto* err = std::get_if<ErrorResponse>(respPayload)) {
            dupError = *err;
        }
    }
    REQUIRE(dupError.has_value());
    CHECK(dupError->code == ErrorCode::InvalidArgument);

    // Original live context must still be registered and cancellable.
    REQUIRE(RequestContextRegistry::instance().cancel(kRequestId));
}

TEST_CASE("RequestHandler: producer stream write failure aborts and cancels producer on open "
          "connection",
          "[daemon][ipc][repair][embed][write-error][cancel]") {
#ifdef _WIN32
    SKIP("Unix domain socket tests skipped on Windows");
#endif
#ifndef _WIN32
    ScopedSigpipeIgnore sigpipeGuard;
#endif

    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    ServiceManager serviceManager(config, state, lifecycle);

    auto repo = std::make_shared<BlockingRepairMetadataRepository>();
    serviceManager.__test_setMetadataRepo(repo);
    serviceManager.startRepairService([] { return size_t{0}; });
    ScopeExit stopRepair([&] { serviceManager.stopRepairService(); });
    ScopeExit releaseRepo([&] { repo->release(); });

    RequestDispatcher dispatcher(nullptr, &serviceManager, &state);
    boost::asio::io_context io;

    RequestHandler::Config handlerConfig;
    handlerConfig.enable_multiplexing = true;
    handlerConfig.enable_streaming = true;
    handlerConfig.stream_chunk_timeout = 25ms;
    auto handler = std::make_shared<RequestHandler>(&dispatcher, handlerConfig);

    boost::asio::local::stream_protocol::socket clientSock(io);
    boost::asio::local::stream_protocol::socket serverSock(io);
    boost::asio::local::connect_pair(clientSock, serverSock);

    yams::compat::stop_source stopSource;
    auto serverSockPtr =
        std::make_shared<boost::asio::local::stream_protocol::socket>(std::move(serverSock));
    boost::asio::co_spawn(
        io,
        [handler, serverSockPtr, token = stopSource.get_token()]() -> boost::asio::awaitable<void> {
            co_await handler->handle_connection(serverSockPtr, token, 1);
            co_return;
        },
        boost::asio::detached);

    auto work = boost::asio::make_work_guard(io);
    std::thread ioThread([&io]() { io.run(); });
    ScopeExit stopIo([&] {
        stopSource.request_stop();
        boost::system::error_code ec;
        clientSock.close(ec);
        work.reset();
        if (ioThread.joinable()) {
            ioThread.join();
        }
    });

    constexpr uint64_t kRequestId = 80;
    RepairRequest repairReq;
    repairReq.repairDownloads = true;

    Message request;
    request.version = 1;
    request.requestId = kRequestId;
    request.expectsStreamingResponse = true;
    request.payload = Request{std::in_place_type<RepairRequest>, repairReq};

    MessageFramer framer(1024 * 1024);
    std::vector<uint8_t> frame;
    REQUIRE(framer.frame_message_into(request, frame));
    boost::asio::write(clientSock, boost::asio::buffer(frame));

    auto headerMessage = readMessageWithTimeout(clientSock, framer, 2s);
    REQUIRE(headerMessage.has_value());
    CHECK(headerMessage->requestId == kRequestId);
    REQUIRE(repo->waitUntilEntered(2s));

    auto ctx = handler->testing_find_request_context(kRequestId);
    REQUIRE(ctx != nullptr);
    REQUIRE_FALSE(ctx->canceled.load(std::memory_order_relaxed));

    // Atomically claim the idle writer through enqueue() before filling the queue. Ignoring the
    // returned ownership bit lets a live drain consume frames concurrently, so the test may never
    // actually reach the cap.
    bool claimedWriter = false;
    const auto claimDeadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < claimDeadline) {
        const auto snapshot = handler->testing_mux_snapshot();
        if (!snapshot.writer_running && snapshot.active == 0 && snapshot.total_queued_bytes == 0) {
            auto claim =
                handler->testing_enqueue_frame_sync(kRequestId, std::vector<uint8_t>{1}, false);
            REQUIRE(claim.has_value());
            if (claim.value()) {
                claimedWriter = true;
                break;
            }
        }
        std::this_thread::sleep_for(1ms);
    }
    REQUIRE(claimedWriter);

    // With the writer claimed but no drain started, saturation is deterministic. The producer's
    // next chunk observes RateLimited and aborts without requiring a socket disconnect.
    bool saturated = false;
    const auto frameCap = TuneAdvisor::serverQueueFramesCap();
    for (size_t i = 1; i <= frameCap; ++i) {
        auto fill = handler->testing_enqueue_frame_sync(kRequestId, std::vector<uint8_t>{1}, false);
        if (!fill.has_value()) {
            REQUIRE(fill.error().code == ErrorCode::RateLimited);
            saturated = true;
            break;
        }
        if (fill.value()) {
            FAIL("queue fill unexpectedly reacquired writer ownership");
        }
    }
    REQUIRE(saturated);
    REQUIRE(waitForCondition(2s, [&] { return ctx->canceled.load(std::memory_order_relaxed); }));
}
