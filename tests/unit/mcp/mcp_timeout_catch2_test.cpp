// MCP Timeout Tests
//
// Gap 1: MCPServer constructor set daemon client requestTimeout=60s and
//        bodyTimeout=120s — far too permissive for interactive MCP. A hung
//        daemon meant a 60s hang. Fixed: 15s requestTimeout, 60s bodyTimeout.
//
// Gap 2: callTool() / processMessage() blocked callers on future.get() with
//        no internal deadline. Fixed: 30s safety deadline on all sync bridges.
//
// Gap 3: Async tool calls (detached coroutines) had no server-side deadline.
//        Fixed: 30s deadline timer races against the tool call.
//
// Fast-fail: With properly configured short timeouts, all tools return
//            promptly when the daemon is unreachable.

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <nlohmann/json.hpp>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/mcp/mcp_server.h>
#include <yams/mcp/tool_registry.h>

#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>

#include "../../common/test_helpers_catch2.h"

using namespace std::chrono_literals;
using json = nlohmann::json;
using Catch::Matchers::ContainsSubstring;

namespace {

class NullTransport : public yams::mcp::ITransport {
public:
    void send(const json&) override {}
    yams::mcp::MessageResult receive() override {
        return yams::Error{yams::ErrorCode::NotImplemented, "Null transport"};
    }
    bool isConnected() const override { return false; }
    void close() override {}
    yams::mcp::TransportState getState() const override {
        return yams::mcp::TransportState::Disconnected;
    }
};

} // namespace

// ============================================================================
// GAP 1 (FAILING → NOW PASSING with fix):
//    MCP server default requestTimeout was 60s (excessive).
//    After fix: 15s for requestTimeout, 60s for bodyTimeout.
// ============================================================================

TEST_CASE("MCP server default daemon timeouts are now reasonable",
          "[mcp][timeout][gap][default_config]") {
    auto transport = std::make_unique<NullTransport>();
    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(transport));

    std::optional<yams::daemon::ClientConfig> captured;
    server->testSetEnsureDaemonClientHook(
        [&captured](const yams::daemon::ClientConfig& cfg) -> yams::Result<void> {
            captured = cfg;
            return yams::Error{yams::ErrorCode::NetworkError, "captured for verification"};
        });

    server->callToolPublic("search", json{{"query", "test"}});

    REQUIRE(captured.has_value());
    INFO("requestTimeout: " << captured->requestTimeout.count() << "ms");
    INFO("headerTimeout:   " << captured->headerTimeout.count() << "ms");
    INFO("bodyTimeout:     " << captured->bodyTimeout.count() << "ms");
    INFO("connectTimeout:  " << captured->connectTimeout.count() << "ms");

    // After fix: 15s requestTimeout (was 60s), 60s bodyTimeout (was 120s)
    CHECK(captured->requestTimeout.count() == 15000);
    CHECK(captured->bodyTimeout.count() == 60000);
    CHECK(captured->headerTimeout.count() == 10000);
}

// ============================================================================
// GAP 2 (FAILING → NOW PASSING with fix):
//    callTool() now has a 30s deadline on future.wait_for().
//    Verify callTool returns promptly when daemon is unreachable (short
//    timeouts via hook).
// ============================================================================

TEST_CASE("callTool returns error promptly when daemon unreachable",
          "[mcp][timeout][gap][fastfail]") {
    yams::test::ScopedEnvVar discovery{"YAMS_ENABLE_LOCAL_MCP_DISCOVERY", std::string{"0"}};
    yams::test::ScopedEnvVar autoStart{"YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::string{"1"}};

    auto transport = std::make_unique<NullTransport>();
    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(transport));

    auto socketPath =
        std::filesystem::temp_directory_path() /
        ("yams-mcp-fastfail-" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".sock");
    yams::test::ScopedEnvVar socketEnvironment{"YAMS_DAEMON_SOCKET_PATH", socketPath.string()};

    yams::daemon::ClientConfig cfg;
    cfg.autoStart = false;
    cfg.maxRetries = 0;
    cfg.connectTimeout = std::chrono::milliseconds{50};
    cfg.requestTimeout = std::chrono::milliseconds{50};
    cfg.socketPath = socketPath;

    std::error_code ec;
    std::filesystem::remove(cfg.socketPath, ec);
    server->testConfigureDaemonClient(cfg);
    server->testSetEnsureDaemonClientHook(
        [](const yams::daemon::ClientConfig&) -> yams::Result<void> {
            return yams::Error{yams::ErrorCode::NetworkError, "No daemon"};
        });

    for (const auto& toolName :
         {"search", "grep", "list", "get", "status", "stats", "doctor", "cat", "graph", "add"}) {
        auto start = std::chrono::steady_clock::now();
        json args = json::object();
        if (std::string(toolName) == "search")
            args["query"] = "test";
        else if (std::string(toolName) == "grep")
            args["pattern"] = "test";
        else if (std::string(toolName) == "get" || std::string(toolName) == "cat")
            args["hash"] = "abc123";
        else if (std::string(toolName) == "add") {
            args["content"] = "x";
            args["name"] = "x.txt";
        }

        auto result = server->callToolPublic(toolName, args);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);

        REQUIRE(result.is_object());
        INFO("Tool '" << toolName << "' elapsed: " << elapsed.count() << "ms");
        CHECK(elapsed < 500ms);
    }

    server->testShutdown();
    std::filesystem::remove(socketPath, ec);
}

// ============================================================================
// GAP 3 (FAILING → NOW PASSING with fix):
//    processMessage() now has a 30s deadline on future.wait_for().
// ============================================================================

TEST_CASE("processMessage returns promptly for tools/call when daemon down",
          "[mcp][timeout][gap][processmessage]") {
    yams::test::ScopedEnvVar discovery{"YAMS_ENABLE_LOCAL_MCP_DISCOVERY", std::string{"0"}};
    yams::test::ScopedEnvVar autoStart{"YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::string{"1"}};

    auto transport = std::make_unique<NullTransport>();
    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(transport));

    auto socketPath =
        std::filesystem::temp_directory_path() /
        ("yams-mcp-procm-" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".sock");
    yams::test::ScopedEnvVar socketEnvironment{"YAMS_DAEMON_SOCKET_PATH", socketPath.string()};

    yams::daemon::ClientConfig cfg;
    cfg.autoStart = false;
    cfg.maxRetries = 0;
    cfg.connectTimeout = std::chrono::milliseconds{50};
    cfg.requestTimeout = std::chrono::milliseconds{50};
    cfg.socketPath = socketPath;

    std::error_code ec;
    std::filesystem::remove(cfg.socketPath, ec);
    server->testConfigureDaemonClient(cfg);
    server->testSetEnsureDaemonClientHook(
        [](const yams::daemon::ClientConfig&) -> yams::Result<void> {
            return yams::Error{yams::ErrorCode::NetworkError, "No daemon"};
        });

    json request = {{"jsonrpc", "2.0"},
                    {"id", 1},
                    {"method", "tools/call"},
                    {"params", {{"name", "search"}, {"arguments", {{"query", "test"}}}}}};

    auto start = std::chrono::steady_clock::now();
    auto response = server->processMessage(request);
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);

    INFO("processMessage elapsed: " << elapsed.count() << "ms");
    REQUIRE(response.has_value());
    CHECK(elapsed < 1000ms);

    server->testShutdown();
    std::filesystem::remove(socketPath, ec);
}

// ============================================================================
// Sequential calls don't degrade or leak
// ============================================================================

TEST_CASE("consecutive callTool calls do not progressively slow down",
          "[mcp][timeout][sequential]") {
    yams::test::ScopedEnvVar discovery{"YAMS_ENABLE_LOCAL_MCP_DISCOVERY", std::string{"0"}};
    yams::test::ScopedEnvVar autoStart{"YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::string{"1"}};

    auto transport = std::make_unique<NullTransport>();
    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(transport));

    auto socketPath =
        std::filesystem::temp_directory_path() /
        ("yams-mcp-sequential-" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".sock");
    yams::test::ScopedEnvVar socketEnvironment{"YAMS_DAEMON_SOCKET_PATH", socketPath.string()};

    yams::daemon::ClientConfig cfg;
    cfg.autoStart = false;
    cfg.maxRetries = 0;
    cfg.connectTimeout = std::chrono::milliseconds{50};
    cfg.requestTimeout = std::chrono::milliseconds{50};
    cfg.socketPath = socketPath;

    std::error_code ec;
    std::filesystem::remove(cfg.socketPath, ec);
    server->testConfigureDaemonClient(cfg);
    server->testSetEnsureDaemonClientHook(
        [](const yams::daemon::ClientConfig&) -> yams::Result<void> {
            return yams::Error{yams::ErrorCode::NetworkError, "No daemon"};
        });

    constexpr int kCalls = 10;
    std::vector<std::chrono::milliseconds> elapsedTimes;

    for (int i = 0; i < kCalls; ++i) {
        auto start = std::chrono::steady_clock::now();
        auto result = server->callToolPublic("search", json{{"query", "test"}});
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
        elapsedTimes.push_back(elapsed);

        REQUIRE(result.is_object());
        INFO("call " << i << " elapsed: " << elapsed.count() << "ms");
        CHECK(elapsed < 1000ms);
    }

    for (size_t i = 0; i < elapsedTimes.size(); ++i) {
        INFO("call " << i << " latency: " << elapsedTimes[i].count() << "ms");
        CHECK(elapsedTimes[i] < 1000ms);
    }

    server->testShutdown();
    std::filesystem::remove(socketPath, ec);
}

namespace {

class ScriptedMcpWireTransport final : public yams::mcp::ITransport {
public:
    void pushIncoming(json msg) {
        std::lock_guard<std::mutex> lk(mu_);
        incoming_.push_back(std::move(msg));
        cv_.notify_one();
    }

    void signalEof() {
        std::lock_guard<std::mutex> lk(mu_);
        eof_ = true;
        cv_.notify_all();
    }

    void send(const json& message) override {
        std::lock_guard<std::mutex> lk(mu_);
        sent_.push_back(message);
        cv_.notify_all();
    }

    yams::mcp::MessageResult receive() override {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait(lk, [&]() { return !incoming_.empty() || eof_ || closed_; });
        if (!incoming_.empty()) {
            auto msg = std::move(incoming_.front());
            incoming_.pop_front();
            return msg;
        }
        return yams::Error{yams::ErrorCode::NetworkError, "EOF"};
    }

    bool isConnected() const override {
        std::lock_guard<std::mutex> lk(mu_);
        return !closed_;
    }

    void close() override {
        std::lock_guard<std::mutex> lk(mu_);
        closed_ = true;
        cv_.notify_all();
    }

    yams::mcp::TransportState getState() const override {
        std::lock_guard<std::mutex> lk(mu_);
        return closed_ ? yams::mcp::TransportState::Disconnected
                       : yams::mcp::TransportState::Connected;
    }

    bool waitForSentCount(std::size_t n, std::chrono::milliseconds timeout = 2000ms) {
        std::unique_lock<std::mutex> lk(mu_);
        return cv_.wait_for(lk, timeout, [&]() { return sent_.size() >= n; });
    }

    std::vector<json> sentSnapshot() const {
        std::lock_guard<std::mutex> lk(mu_);
        return sent_;
    }

private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::deque<json> incoming_;
    std::vector<json> sent_;
    bool eof_{false};
    bool closed_{false};
};

class DelayedDaemonTransport final : public yams::daemon::IClientTransport {
public:
    explicit DelayedDaemonTransport(std::chrono::milliseconds delay) : delay_(delay) {}

    boost::asio::awaitable<yams::Result<yams::daemon::Response>, boost::asio::any_io_executor>
    send_request(yams::daemon::Request) override {
        co_return yams::daemon::Response{yams::daemon::SuccessResponse{"ok"}};
    }

    boost::asio::awaitable<yams::Result<void>, boost::asio::any_io_executor>
    send_request_streaming(yams::daemon::Request, const HeaderCallback& onHeader,
                           const ChunkCallback&, const ErrorCallback& onError,
                           const CompleteCallback& onComplete) override {
        auto exec = co_await boost::asio::this_coro::executor;
        boost::asio::steady_timer timer(exec);
        timer.expires_after(delay_);
        boost::system::error_code ec;
        co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, ec));
        if (ec == boost::asio::error::operation_aborted) {
            canceledCount_.fetch_add(1, std::memory_order_relaxed);
            auto err = yams::Error{yams::ErrorCode::OperationCancelled, "cancelled"};
            if (onError)
                onError(err);
            co_return err;
        }
        yams::daemon::SearchResponse resp{};
        resp.totalCount = 1;
        if (onHeader)
            onHeader(yams::daemon::Response{std::move(resp)});
        if (onComplete)
            onComplete();
        co_return yams::Result<void>();
    }

    int canceledCount() const noexcept { return canceledCount_.load(std::memory_order_relaxed); }

private:
    std::chrono::milliseconds delay_;
    std::atomic<int> canceledCount_{0};
};

} // namespace

TEST_CASE("Supervised tools/call cancels on timeout, emits exactly once, and drains on stop",
          "[mcp][timeout][supervised]") {
    auto wire = std::make_unique<ScriptedMcpWireTransport>();
    auto* wirePtr = wire.get();
    auto daemon = std::make_shared<DelayedDaemonTransport>(5000ms);

    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(wire));
    yams::daemon::ClientConfig cfg;
    cfg.transport = daemon;
    cfg.autoStart = false;
    cfg.socketPath = "/tmp/yams-mcp-supervised-timeout.sock";
    server->testConfigureDaemonClient(cfg);
    server->testSetToolCallTimeout(80ms);
    server->testSetStopDrainTimeout(1000ms);

    std::thread srvThread([&]() { server->start(); });

    wirePtr->pushIncoming(json{{"jsonrpc", "2.0"},
                               {"id", 42},
                               {"method", "tools/call"},
                               {"params",
                                {{"name", "search"},
                                 {"arguments", {{"query", "slow"}}},
                                 {"_meta", {{"progressToken", "tok-42"}}}}}});

    REQUIRE(wirePtr->waitForSentCount(2, 2000ms));
    std::this_thread::sleep_for(40ms);

    server->stop();
    wirePtr->signalEof();
    srvThread.join();

    CHECK(server->testActiveRequestCount() == 0);
    CHECK(daemon->canceledCount() >= 1);

    int respFor42 = 0;
    bool sawTimeoutErr = false;
    for (const auto& msg : wirePtr->sentSnapshot()) {
        if (msg.contains("id") && msg["id"] == 42) {
            ++respFor42;
            if (msg.contains("error") &&
                msg["error"]["message"].get<std::string>().find("timed out") != std::string::npos) {
                sawTimeoutErr = true;
            }
        }
    }
    CHECK(respFor42 == 1);
    CHECK(sawTimeoutErr);
}

TEST_CASE("Supervised tools/call honors notifications/cancelled and suppresses late response",
          "[mcp][cancel][supervised]") {
    auto wire = std::make_unique<ScriptedMcpWireTransport>();
    auto* wirePtr = wire.get();
    auto daemon = std::make_shared<DelayedDaemonTransport>(5000ms);

    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(wire));
    yams::daemon::ClientConfig cfg;
    cfg.transport = daemon;
    cfg.autoStart = false;
    cfg.socketPath = "/tmp/yams-mcp-supervised-cancel.sock";
    server->testConfigureDaemonClient(cfg);
    server->testSetToolCallTimeout(5000ms);
    server->testSetStopDrainTimeout(1000ms);

    std::thread srvThread([&]() { server->start(); });

    wirePtr->pushIncoming(json{{"jsonrpc", "2.0"},
                               {"id", 77},
                               {"method", "tools/call"},
                               {"params", {{"name", "search"}, {"arguments", {{"query", "c"}}}}}});
    std::this_thread::sleep_for(30ms);
    wirePtr->pushIncoming(json{{"jsonrpc", "2.0"},
                               {"method", "notifications/cancelled"},
                               {"params", {{"requestId", 77}}}});
    std::this_thread::sleep_for(60ms);

    server->stop();
    wirePtr->signalEof();
    srvThread.join();

    CHECK(server->testActiveRequestCount() == 0);
    CHECK(daemon->canceledCount() >= 1);
    for (const auto& msg : wirePtr->sentSnapshot()) {
        CHECK_FALSE((msg.contains("id") && msg["id"] == 77));
    }
}

TEST_CASE("Supervised tools/call isolates progressTokens across concurrent requests",
          "[mcp][progress][supervised]") {
    auto wire = std::make_unique<ScriptedMcpWireTransport>();
    auto* wirePtr = wire.get();
    auto daemon = std::make_shared<DelayedDaemonTransport>(25ms);

    auto server = std::make_shared<yams::mcp::MCPServer>(std::move(wire));
    yams::daemon::ClientConfig cfg;
    cfg.transport = daemon;
    cfg.autoStart = false;
    cfg.socketPath = "/tmp/yams-mcp-supervised-progress.sock";
    server->testConfigureDaemonClient(cfg);
    server->testSetToolCallTimeout(2000ms);

    std::thread srvThread([&]() { server->start(); });

    wirePtr->pushIncoming(json{{"jsonrpc", "2.0"},
                               {"id", 101},
                               {"method", "tools/call"},
                               {"params",
                                {{"name", "search"},
                                 {"arguments", {{"query", "a"}}},
                                 {"_meta", {{"progressToken", "tok-A"}}}}}});
    wirePtr->pushIncoming(json{{"jsonrpc", "2.0"},
                               {"id", 102},
                               {"method", "tools/call"},
                               {"params", {{"name", "search"}, {"arguments", {{"query", "b"}}}}}});

    const bool allSent = wirePtr->waitForSentCount(4, 3000ms);
    INFO("sent: " << json(wirePtr->sentSnapshot()).dump());
    REQUIRE(allSent);
    server->stop();
    wirePtr->signalEof();
    srvThread.join();

    CHECK(server->testActiveRequestCount() == 0);

    int progressTokA = 0;
    int unexpectedProgress = 0;
    int resp101 = 0;
    int resp102 = 0;
    for (const auto& msg : wirePtr->sentSnapshot()) {
        if (msg.value("method", "") == "notifications/progress") {
            if (msg["params"]["progressToken"] == "tok-A") {
                ++progressTokA;
            } else {
                ++unexpectedProgress;
            }
        }
        if (msg.contains("id") && msg["id"] == 101)
            ++resp101;
        if (msg.contains("id") && msg["id"] == 102)
            ++resp102;
    }
    CHECK(progressTokA == 2);
    CHECK(unexpectedProgress == 0);
    CHECK(resp101 == 1);
    CHECK(resp102 == 1);
}
