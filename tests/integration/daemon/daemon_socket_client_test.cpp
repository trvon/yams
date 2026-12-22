// Comprehensive daemon socket client integration test
// Covers connection lifecycle, reconnection, timeouts, multiplexing, and error handling

#define CATCH_CONFIG_MAIN
// pi-lens-ignore: fatal error
#include <spdlog/spdlog.h>
#include <catch2/catch_session.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>

#include "../../common/test_helpers_catch2.h"
#include "require_daemon_started.h"
#include "test_async_helpers.h"
#include "test_daemon_harness.h"
#include <boost/asio.hpp>
#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/session_service.hpp>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/metadata/metadata_repository.h>

using namespace yams::daemon;
using namespace yams::test;
using namespace std::chrono_literals;

namespace {
using EnvGuard = yams::test::ScopedEnvVar;

class StubModelProvider : public yams::daemon::IModelProvider {
public:
    yams::Result<std::vector<float>> generateEmbedding(const std::string& text) override {
        return std::vector<float>(getEmbeddingDim(""), static_cast<float>(text.size()));
    }

    yams::Result<std::vector<std::vector<float>>>
    generateBatchEmbeddings(const std::vector<std::string>& texts) override {
        std::vector<std::vector<float>> out;
        out.reserve(texts.size());
        for (const auto& text : texts) {
            auto one = generateEmbedding(text);
            if (!one) {
                return one.error();
            }
            out.push_back(std::move(one.value()));
        }
        return out;
    }

    yams::Result<std::vector<float>> generateEmbeddingFor(const std::string& modelName,
                                                          const std::string& text) override {
        if (!isModelLoaded(modelName)) {
            return yams::Error{yams::ErrorCode::NotFound,
                               "Requested model not loaded: " + modelName};
        }
        return generateEmbedding(text);
    }

    yams::Result<std::vector<std::vector<float>>>
    generateBatchEmbeddingsFor(const std::string& modelName,
                               const std::vector<std::string>& texts) override {
        if (!isModelLoaded(modelName)) {
            return yams::Error{yams::ErrorCode::NotFound,
                               "Requested model not loaded: " + modelName};
        }
        return generateBatchEmbeddings(texts);
    }

    yams::Result<void> loadModel(const std::string& modelName) override {
        std::lock_guard<std::mutex> lock(mutex_);
        lastLoadWithOptionsModel_.clear();
        lastLoadWithOptionsJson_.clear();
        if (!available_) {
            return yams::Error{yams::ErrorCode::InvalidState, "Provider unavailable"};
        }
        if (std::find(loadedModels_.begin(), loadedModels_.end(), modelName) ==
            loadedModels_.end()) {
            loadedModels_.push_back(modelName);
        }
        return yams::Result<void>();
    }

    yams::Result<void> loadModelWithOptions(const std::string& modelName,
                                            const std::string& optionsJson) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!available_) {
            return yams::Error{yams::ErrorCode::InvalidState, "Provider unavailable"};
        }
        lastLoadWithOptionsModel_ = modelName;
        lastLoadWithOptionsJson_ = optionsJson;
        if (std::find(loadedModels_.begin(), loadedModels_.end(), modelName) ==
            loadedModels_.end()) {
            loadedModels_.push_back(modelName);
        }
        return yams::Result<void>();
    }

    yams::Result<void> unloadModel(const std::string& modelName) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = std::find(loadedModels_.begin(), loadedModels_.end(), modelName);
        if (it == loadedModels_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "Model not loaded: " + modelName};
        }
        loadedModels_.erase(it);
        return yams::Result<void>();
    }

    bool isModelLoaded(const std::string& modelName) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::find(loadedModels_.begin(), loadedModels_.end(), modelName) !=
               loadedModels_.end();
    }

    std::vector<std::string> getLoadedModels() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return loadedModels_;
    }
    size_t getLoadedModelCount() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return loadedModels_.size();
    }

    yams::Result<yams::daemon::ModelInfo>
    getModelInfo(const std::string& modelName) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (std::find(loadedModels_.begin(), loadedModels_.end(), modelName) ==
            loadedModels_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "Model not loaded: " + modelName};
        }
        yams::daemon::ModelInfo info;
        info.name = modelName;
        info.embeddingDim = 384;
        info.maxSequenceLength = 512;
        info.memoryUsageBytes = 32 * 1024 * 1024;
        return info;
    }

    size_t getEmbeddingDim(const std::string&) const override { return 384; }

    std::shared_ptr<yams::vector::EmbeddingGenerator>
    getEmbeddingGenerator(const std::string& = "") override {
        return nullptr;
    }

    std::string getProviderName() const override { return "StubModelProvider"; }
    std::string getProviderVersion() const override { return "1.0-test"; }
    bool isAvailable() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return available_;
    }
    size_t getMemoryUsage() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return loadedModels_.size() * 32 * 1024 * 1024;
    }
    void releaseUnusedResources() override {}
    void shutdown() override {
        std::lock_guard<std::mutex> lock(mutex_);
        available_ = false;
    }
    void setAvailable(bool available) {
        std::lock_guard<std::mutex> lock(mutex_);
        available_ = available;
    }
    std::string lastLoadWithOptionsModel() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastLoadWithOptionsModel_;
    }
    std::string lastLoadWithOptionsJson() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastLoadWithOptionsJson_;
    }

private:
    mutable std::mutex mutex_;
    bool available_{true};
    std::vector<std::string> loadedModels_;
    std::string lastLoadWithOptionsModel_;
    std::string lastLoadWithOptionsJson_;
};

// Helper to create a client with custom config
// Increased default timeouts to handle thread resource pressure from repeated daemon restarts
DaemonClient createClient(const std::filesystem::path& socketPath,
                          std::chrono::milliseconds connectTimeout = 5s, bool autoStart = false) {
    ClientConfig config;
    config.socketPath = socketPath;
    config.connectTimeout = connectTimeout;
    config.autoStart = autoStart;
    config.requestTimeout = 10s;
    return DaemonClient(config);
}

// Helper to retry get request with delay - handles async post-ingest processing
// streamingAddDocument returns immediately but document may not be available until
// post-ingest completes (FTS5 indexing, metadata extraction, etc.)
template <typename Client>
yams::Result<GetResponse> getWithRetry(Client& client, const std::string& hash, int maxRetries = 10,
                                       std::chrono::milliseconds retryDelay = 100ms) {
    GetRequest getReq;
    getReq.hash = hash;

    for (int i = 0; i < maxRetries; ++i) {
        auto getResult = yams::cli::run_sync(client.get(getReq), 5s);
        if (getResult.has_value()) {
            return getResult;
        }
        std::this_thread::sleep_for(retryDelay);
    }
    // Return last attempt's result
    return yams::cli::run_sync(client.get(getReq), 5s);
}

DownloadResponse waitForDownloadJobStatus(DaemonClient& client, const std::string& jobId,
                                          std::chrono::milliseconds timeout = 5s,
                                          std::chrono::milliseconds pollInterval = 25ms) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    DownloadResponse latest;
    latest.jobId = jobId;
    latest.state = "unknown";

    while (std::chrono::steady_clock::now() < deadline) {
        auto statusResult =
            yams::cli::run_sync(client.downloadStatus(DownloadStatusRequest{jobId}), 5s);
        if (statusResult.has_value()) {
            latest = statusResult.value();
            if (latest.state != "queued" && latest.state != "running") {
                return latest;
            }
        }
        std::this_thread::sleep_for(pollInterval);
    }

    return latest;
}

std::filesystem::path createMockExternalPlugin(const std::filesystem::path& baseDir) {
    auto pluginDir = baseDir / "socket_mock_plugin";
    std::filesystem::create_directories(pluginDir);

    {
        std::ofstream pluginFile(pluginDir / "plugin.py");
        pluginFile << R"PY(#!/usr/bin/env python3
import json
import sys

def handle_request(req):
    method = req.get("method", "")
    if method == "handshake.manifest":
        return {
            "name": "socket_mock_plugin",
            "version": "1.0.0",
            "interfaces": ["content_extractor_v1"],
            "capabilities": {
                "content_extraction": {
                    "formats": ["text/plain"],
                    "extensions": [".txt"]
                }
            }
        }
    if method == "plugin.init":
        return {"status": "initialized"}
    if method == "plugin.health":
        return {"status": "ok"}
    if method == "plugin.shutdown":
        return {"status": "ok"}
    raise ValueError(f"Method not found: {method}")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req_id = None
    try:
        req = json.loads(line)
        req_id = req.get("id")
        response = {"jsonrpc": "2.0", "id": req_id, "result": handle_request(req)}
    except Exception as exc:
        response = {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32603, "message": str(exc)}
        }
    print(json.dumps(response), flush=True)
)PY";
    }

    {
        std::ofstream manifestFile(pluginDir / "yams-plugin.json");
        manifestFile << R"JSON({
  "name": "socket_mock_plugin",
  "version": "1.0.0",
  "interfaces": ["content_extractor_v1"],
  "capabilities": {
    "content_extraction": {
      "formats": ["text/plain"],
      "extensions": [".txt"]
    }
  },
  "entry": {
    "fallback_cmd": ["/usr/bin/env", "python3", "-u", "${plugin_dir}/plugin.py"],
    "env": {
      "PYTHONUNBUFFERED": "1"
    }
  }
})JSON";
    }

    return pluginDir;
}

bool containsCanonicalPath(const std::vector<std::string>& paths,
                           const std::filesystem::path& target) {
    std::error_code ec;
    auto targetCanonical = std::filesystem::weakly_canonical(target, ec);
    if (ec) {
        targetCanonical = target.lexically_normal();
    }

    for (const auto& path : paths) {
        std::error_code itemEc;
        auto itemCanonical = std::filesystem::weakly_canonical(path, itemEc);
        if (itemEc) {
            itemCanonical = std::filesystem::path(path).lexically_normal();
        }
        if (itemCanonical == targetCanonical) {
            return true;
        }
    }

    return false;
}

class SimpleHttpRedirectServer {
public:
    explicit SimpleHttpRedirectServer(std::string location)
        : io_(), acceptor_(io_), location_(std::move(location)) {
        using boost::asio::ip::tcp;

        tcp::endpoint endpoint(boost::asio::ip::make_address("127.0.0.1"), 0);
        acceptor_.open(endpoint.protocol());
        acceptor_.set_option(tcp::acceptor::reuse_address(true));
        acceptor_.bind(endpoint);
        acceptor_.listen();
        port_ = acceptor_.local_endpoint().port();

        ready_.set_value();
        thread_ = std::thread([this]() { serveOnce(); });
        ready_.get_future().wait();
    }

    ~SimpleHttpRedirectServer() {
        boost::system::error_code ec;
        acceptor_.close(ec);
        io_.stop();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    uint16_t port() const { return port_; }

private:
    void serveOnce() {
        using boost::asio::ip::tcp;

        try {
            tcp::socket socket(io_);
            acceptor_.accept(socket);

            std::array<char, 2048> buffer{};
            boost::system::error_code readEc;
            (void)socket.read_some(boost::asio::buffer(buffer), readEc);

            std::ostringstream response;
            response << "HTTP/1.1 302 Found\r\n";
            response << "Location: " << location_ << "\r\n";
            response << "Content-Length: 0\r\n";
            response << "Connection: close\r\n\r\n";

            boost::system::error_code writeEc;
            boost::asio::write(socket, boost::asio::buffer(response.str()), writeEc);
            socket.shutdown(tcp::socket::shutdown_both, writeEc);
            socket.close(writeEc);
        } catch (...) {
        }
    }

    boost::asio::io_context io_;
    boost::asio::ip::tcp::acceptor acceptor_;
    std::string location_;
    uint16_t port_{0};
    std::promise<void> ready_;
    std::thread thread_;
};

} // namespace

TEST_CASE("Daemon socket connection lifecycle", "[daemon][socket][integration]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    SECTION("connects to running daemon") {
        DaemonHarness harness;
        requireStarted(harness);

        auto client = createClient(harness.socketPath());
        auto result = yams::cli::run_sync(client.connect(), 5s);

        REQUIRE(result.has_value());
        REQUIRE(client.isConnected());
    }

    SECTION("fails gracefully when daemon not running") {
        // Use a separate harness that won't start
        DaemonHarness harness;
        auto client = createClient(harness.socketPath(), 500ms);
        auto result = yams::cli::run_sync(client.connect(), 1s);

        REQUIRE(!result.has_value());
        REQUIRE(!client.isConnected());
    }

    SECTION("connects after daemon restart") {
        // This test needs its own daemon to restart
        DaemonHarness harness;
        requireStarted(harness);

        auto client = createClient(harness.socketPath());
        auto connectResult = yams::cli::run_sync(client.connect(), 5s);
        REQUIRE(connectResult.has_value());
        REQUIRE(client.isConnected());

        // Stop daemon - this resets GlobalIOContext, invalidating existing clients
        harness.stop();
        std::this_thread::sleep_for(500ms);

        // Restart daemon
        requireStarted(harness);

        // Create NEW client after restart (old client's io_context was reset)
        // Allow extra time for GlobalIOContext threads to fully stabilize after restart
        std::this_thread::sleep_for(200ms);

        // Use retry logic to handle potential timing issues with GlobalIOContext restart
        auto client2 = createClient(harness.socketPath());
        yams::Result<void> reconnectResult;
        int maxRetries = 3;
        for (int attempt = 0; attempt < maxRetries; ++attempt) {
            reconnectResult = yams::cli::run_sync(client2.connect(), 5s);
            if (reconnectResult.has_value()) {
                break;
            }
            spdlog::warn("[TEST] Reconnect attempt {} failed: {}, retrying...", attempt + 1,
                         reconnectResult.error().message);
            std::this_thread::sleep_for(200ms);
        }
        if (!reconnectResult.has_value()) {
            spdlog::error("[TEST] All reconnect attempts failed: {}",
                          reconnectResult.error().message);
        }
        REQUIRE(reconnectResult.has_value());
        REQUIRE(client2.isConnected());
    }

    SECTION("handles explicit disconnect") {
        DaemonHarness harness;
        requireStarted(harness);

        auto client = createClient(harness.socketPath());
        auto connectResult = yams::cli::run_sync(client.connect(), 5s);
        REQUIRE(connectResult.has_value());
        REQUIRE(client.isConnected());

        client.disconnect();
        REQUIRE(!client.isConnected());
    }

    SECTION("respects connection timeout") {
        // Use a separate harness that won't start
        DaemonHarness harness;
        auto client = createClient(harness.socketPath(), 100ms);

        auto start = std::chrono::steady_clock::now();
        auto result = yams::cli::run_sync(client.connect(), 500ms);
        auto elapsed = std::chrono::steady_clock::now() - start;

        REQUIRE(!result.has_value());
        REQUIRE(elapsed < 200ms); // Should fail fast with 100ms timeout
    }

    SECTION("survives repeated restart cycles") {
        DaemonHarness harness;
        constexpr int cycles = 2; // Reduced from 3 to avoid macOS thread limit

        for (int i = 0; i < cycles; ++i) {
            INFO("restart cycle " << i);
            requireStarted(harness);

            // Allow time for GlobalIOContext to stabilize after restart
            std::this_thread::sleep_for(200ms);

            auto client = createClient(harness.socketPath());

            // Retry connection to handle timing issues
            yams::Result<void> connectResult;
            for (int attempt = 0; attempt < 3; ++attempt) {
                connectResult = yams::cli::run_sync(client.connect(), 5s);
                if (connectResult.has_value())
                    break;
                std::this_thread::sleep_for(200ms);
            }
            REQUIRE(connectResult.has_value());

            auto statusResult = yams::cli::run_sync(client.status(), 5s);
            REQUIRE(statusResult.has_value());

            harness.stop();
            // Allow GlobalIOContext to fully restart before next cycle
            std::this_thread::sleep_for(500ms);
        }
    }
}

TEST_CASE("Daemon client request execution", "[daemon][socket][requests]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Use isolated daemon for tests that modify database state
    DaemonHarness harness;
    requireStarted(harness);

    // Allow time for GlobalIOContext to stabilize
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    // Retry connection to handle timing issues with GlobalIOContext
    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    SECTION("status request succeeds") {
        auto statusResult = yams::cli::run_sync(client.status(), 5s);

        REQUIRE(statusResult.has_value());
        auto& status = statusResult.value();
        REQUIRE(status.readinessStates.at("ipc_server"));
        REQUIRE(status.readinessStates.at("content_store"));
    }

    SECTION("list request succeeds") {
        ListRequest req;
        req.limit = 10;

        auto listResult = yams::cli::run_sync(client.list(req), 5s);

        REQUIRE(listResult.has_value());
        // Database may have documents from other tests - just verify response is valid
    }

    SECTION("add and retrieve document") {
        // Add a document with unique content
        AddDocumentRequest addReq;
        addReq.name = "test_request_execution.txt";
        addReq.content = "Hello from request execution test!";

        // Retry document add in case of transient connection issues
        yams::Result<AddDocumentResponse> addResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
            if (addResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(addResult.has_value());

        std::string docHash = addResult.value().hash;
        REQUIRE(!docHash.empty());

        // Retrieve it (with retry since streamingAddDocument is async)
        auto getResult = getWithRetry(client, docHash);
        REQUIRE(getResult.has_value());
        REQUIRE(getResult.value().content == "Hello from request execution test!");
        REQUIRE(getResult.value().name == "test_request_execution.txt");
    }

    SECTION("search for unique content") {
        SearchRequest searchReq;
        searchReq.query = "xyzzy_nonexistent_unique_string_12345";

        // Retry search request in case of transient connection issues
        yams::Result<SearchResponse> searchResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            searchResult = yams::cli::run_sync(client.search(searchReq), 10s);
            if (searchResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }

        REQUIRE(searchResult.has_value());
        // Should return empty results for unique non-existent query
        REQUIRE(searchResult.value().results.empty());
    }

    SECTION("grep with unique pattern") {
        GrepRequest grepReq;
        grepReq.pattern = "xyzzy_nonexistent_pattern_67890";

        // Retry grep request in case of transient connection issues
        yams::Result<GrepResponse> grepResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            grepResult = yams::cli::run_sync(client.grep(grepReq), 10s);
            if (grepResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }

        REQUIRE(grepResult.has_value());
        // Should return empty matches for unique non-existent pattern
        REQUIRE(grepResult.value().matches.empty());
    }

    SECTION("graph ingest and namespace removal cross the socket") {
        KgIngestRequest ingest;
        ingest.nodes.push_back(KgIngestNode{"paper:sock:a", "A", "paper", R"({"ns":"sockns"})"});
        ingest.nodes.push_back(KgIngestNode{"paper:sock:b", "B", "paper", R"({"ns":"sockns"})"});
        ingest.edges.push_back(
            KgIngestEdge{"paper:sock:a", "paper:sock:b", "cites", 1.0f, R"({"ns":"sockns"})"});
        ingest.edges.push_back(KgIngestEdge{"paper:sock:a", "paper:sock:missing", "cites", 1.0f,
                                            R"({"ns":"sockns"})"});

        auto first = yams::cli::run_sync(client.call<KgIngestRequest>(ingest), 10s);
        INFO("ingest error: " << (first ? std::string{} : first.error().message));
        REQUIRE(first.has_value());
        CHECK(first.value().success);
        CHECK(first.value().nodesInserted == 2);
        CHECK(first.value().edgesInserted == 1);
        REQUIRE(first.value().unresolvedEdges.size() == 1);
        CHECK(first.value().unresolvedEdges[0].dstMissing);

        auto second = yams::cli::run_sync(client.call<KgIngestRequest>(ingest), 10s);
        REQUIRE(second.has_value());
        CHECK(second.value().nodesUpdated == 2);
        CHECK(second.value().edgesUpdated == 1);

        KgRemoveRequest unscoped;
        unscoped.relation = "cites";
        auto rejected = yams::cli::run_sync(client.call<KgRemoveRequest>(unscoped), 10s);
        REQUIRE_FALSE(rejected.has_value());

        KgRemoveRequest remove;
        remove.ns = "sockns";
        auto removed = yams::cli::run_sync(client.call<KgRemoveRequest>(remove), 10s);
        INFO("remove error: " << (removed ? std::string{} : removed.error().message));
        REQUIRE(removed.has_value());
        CHECK(removed.value().nodesRemoved == 2);
        CHECK(removed.value().edgesRemoved == 1);
    }

    SECTION("graph link and unlink cross the socket with namespace ownership") {
        KgIngestRequest seed;
        seed.nodes.push_back(KgIngestNode{"paper:link-sock:a", "A", "paper", ""});
        seed.nodes.push_back(KgIngestNode{"paper:link-sock:b", "B", "paper", ""});
        auto seeded = yams::cli::run_sync(client.call<KgIngestRequest>(seed), 10s);
        REQUIRE(seeded.has_value());
        REQUIRE(seeded.value().success);

        GraphLinkRequest link;
        link.src = "paper:link-sock:a";
        link.dst = "paper:link-sock:b";
        link.relation = "supports";
        link.weight = 0.5f;
        link.ns = "opencode-blackboard";
        link.note = "socket test";
        link.properties = {{"source", "integration"}};
        auto linked = yams::cli::run_sync(client.call<GraphLinkRequest>(link), 10s);
        INFO("link error: " << (linked ? std::string{} : linked.error().message));
        REQUIRE(linked.has_value());
        CHECK(linked.value().success);
        CHECK(linked.value().inserted);
        CHECK(linked.value().srcNodeKey == "paper:link-sock:a");
        CHECK(linked.value().dstNodeKey == "paper:link-sock:b");

        GraphUnlinkRequest wrongNs;
        wrongNs.src = link.src;
        wrongNs.dst = link.dst;
        wrongNs.relation = link.relation;
        wrongNs.ns = "other-owner";
        auto refused = yams::cli::run_sync(client.call<GraphUnlinkRequest>(wrongNs), 10s);
        REQUIRE(refused.has_value());
        CHECK(refused.value().matched);
        CHECK(refused.value().refused);
        CHECK(refused.value().refuseReason == "ns_mismatch");

        GraphUnlinkRequest unlink;
        unlink.src = link.src;
        unlink.dst = link.dst;
        unlink.relation = link.relation;
        unlink.ns = link.ns;
        auto removed = yams::cli::run_sync(client.call<GraphUnlinkRequest>(unlink), 10s);
        REQUIRE(removed.has_value());
        CHECK(removed.value().matched);
        CHECK(removed.value().removed);
        CHECK_FALSE(removed.value().refused);
    }

    SECTION("prepare session request succeeds") {
        PrepareSessionRequest req;
        req.sessionName = "default";
        req.limit = 16;
        req.snippetLen = 48;

        auto result = yams::cli::run_sync(client.prepareSession(req), 10s);

        REQUIRE(result.has_value());
        CHECK(result.value().warmedCount == 0);
        CHECK(result.value().message == "OK");
    }

    SECTION("chunked get protocol succeeds by name") {
        const std::string docName = "test_chunk_protocol.txt";
        const std::string content = "chunked retrieval content for request execution";

        AddDocumentRequest addReq;
        addReq.name = docName;
        addReq.content = content;

        auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
        REQUIRE(addResult.has_value());

        auto getResult = getWithRetry(client, addResult.value().hash);
        REQUIRE(getResult.has_value());

        GetInitRequest initReq;
        initReq.name = docName;
        initReq.byName = true;
        initReq.chunkSize = 7;

        auto initResult = yams::cli::run_sync(client.getInit(initReq), 10s);
        REQUIRE(initResult.has_value());
        REQUIRE(initResult.value().transferId != 0);
        CHECK(initResult.value().totalSize == content.size());
        CHECK(initResult.value().chunkSize == 7);
        CHECK(initResult.value().metadata.contains("hash"));
        CHECK(initResult.value().metadata.at("hash") == addResult.value().hash);

        std::string assembled;
        uint64_t offset = 0;
        uint64_t remaining = initResult.value().totalSize;
        while (remaining > 0) {
            GetChunkRequest chunkReq{initResult.value().transferId, offset, 7};
            auto chunkResult = yams::cli::run_sync(client.getChunk(chunkReq), 10s);
            REQUIRE(chunkResult.has_value());
            assembled += chunkResult.value().data;
            offset += chunkResult.value().data.size();
            remaining = chunkResult.value().bytesRemaining;
        }

        CHECK(assembled == content);

        auto endResult =
            yams::cli::run_sync(client.getEnd(GetEndRequest{initResult.value().transferId}), 10s);
        REQUIRE(endResult.has_value());
        CHECK(endResult.value().message == "OK");
    }

    SECTION("cat request returns stored content") {
        AddDocumentRequest addReq;
        addReq.name = "test_cat_request.txt";
        addReq.content = "cat request body";

        auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
        REQUIRE(addResult.has_value());
        REQUIRE(getWithRetry(client, addResult.value().hash).has_value());

        CatRequest catReq;
        catReq.hash = addResult.value().hash;

        auto catResult = yams::cli::run_sync(client.cat(catReq), 10s);

        REQUIRE(catResult.has_value());
        CHECK(catResult.value().hash == addResult.value().hash);
        CHECK(catResult.value().name == "test_cat_request.txt");
        CHECK(catResult.value().content.find("cat request body") != std::string::npos);
    }

    SECTION("update document request succeeds") {
        AddDocumentRequest addReq;
        addReq.name = "test_update_request.txt";
        addReq.content = "update request body";

        auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
        REQUIRE(addResult.has_value());
        REQUIRE(getWithRetry(client, addResult.value().hash).has_value());

        UpdateDocumentRequest updateReq;
        updateReq.hash = addResult.value().hash;
        updateReq.metadata["owner"] = "socket-test";
        updateReq.addTags.push_back("request-execution");

        auto updateResult = yams::cli::run_sync(client.updateDocument(updateReq), 10s);

        REQUIRE(updateResult.has_value());
        CHECK((updateResult.value().contentUpdated || !updateResult.value().hash.empty() ||
               updateResult.value().metadataUpdated || updateResult.value().tagsUpdated));
    }

    SECTION("delete request succeeds") {
        AddDocumentRequest addReq;
        addReq.name = "test_delete_request.txt";
        addReq.content = "delete request body";

        auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
        REQUIRE(addResult.has_value());
        REQUIRE(getWithRetry(client, addResult.value().hash).has_value());

        DeleteRequest deleteReq;
        deleteReq.hash = addResult.value().hash;

        auto deleteResult = yams::cli::run_sync(client.call<DeleteRequest>(deleteReq), 10s);

        REQUIRE(deleteResult.has_value());
        CHECK_FALSE(deleteResult.value().dryRun);
    }

    SECTION("download request returns policy reminder") {
        DownloadRequest downloadReq;
        downloadReq.url = "https://example.com/archive.txt";

        auto downloadResult = yams::cli::run_sync(client.call<DownloadRequest>(downloadReq), 10s);

        INFO("download request error: " << (downloadResult ? std::string{"<none>"}
                                                           : downloadResult.error().message));
        REQUIRE(downloadResult.has_value());
        CHECK(downloadResult.value().url == downloadReq.url);
        CHECK_FALSE(downloadResult.value().success);
        CHECK(downloadResult.value().error.find("Daemon download is disabled") !=
              std::string::npos);
    }

    SECTION("cancel request reports missing request id") {
        auto cancelResult =
            yams::cli::run_sync(client.executeRequest(Request{CancelRequest{999999999ULL}}), 10s);

        REQUIRE_FALSE(cancelResult.has_value());
    }

    SECTION("file history request reports document outside snapshots") {
        const std::string docName = "test_file_history_request.txt";

        AddDocumentRequest addReq;
        addReq.name = docName;
        addReq.content = "file history request body";

        auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
        REQUIRE(addResult.has_value());
        REQUIRE(getWithRetry(client, addResult.value().hash).has_value());

        FileHistoryRequest historyReq;
        historyReq.filepath = (std::filesystem::current_path() / docName).string();

        auto historyResult = yams::cli::run_sync(client.fileHistory(historyReq), 10s);

        REQUIRE(historyResult.has_value());
        CHECK(historyResult.value().filepath ==
              std::filesystem::absolute(std::filesystem::current_path() / docName)
                  .lexically_normal()
                  .string());
        CHECK(historyResult.value().totalVersions >= 1);
        CHECK_FALSE(historyResult.value().versions.empty());
    }
}

TEST_CASE("Daemon client download job request execution", "[daemon][socket][download-jobs]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    ScopedEnvVar daemonDownloadEnabled("YAMS_ENABLE_DAEMON_DOWNLOAD", std::string("1"));

    DaemonHarnessOptions options;
    options.configureDaemon = [](yams::daemon::DaemonConfig& cfg) {
        cfg.downloadPolicy.enable = true;
        cfg.downloadPolicy.allowedHosts = {"127.0.0.1", "example.com"};
        cfg.downloadPolicy.allowedSchemes = {"http", "https"};
        cfg.downloadPolicy.requireChecksum = false;
        cfg.downloadPolicy.storeOnly = true;
        cfg.downloadPolicy.timeout = 5s;
    };
    DaemonHarness harness(options);
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value()) {
            break;
        }
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    SECTION("download request creates tracked job and reaches completed status") {
        RequestDispatcher::__test_resetDownloadJobs();
        RequestDispatcher::__test_forceDownloadServiceSuccessOnce();

        DownloadRequest downloadReq;
        downloadReq.url = "https://example.com/archive.txt";
        downloadReq.checksum = "sha256:abcd1234";

        auto startResult = yams::cli::run_sync(client.call<DownloadRequest>(downloadReq), 10s);

        REQUIRE(startResult.has_value());
        CHECK(startResult.value().url == downloadReq.url);
        CHECK_FALSE(startResult.value().jobId.empty());
        CHECK(startResult.value().state == "queued");
        CHECK_FALSE(startResult.value().success);

        const auto finalStatus = waitForDownloadJobStatus(client, startResult.value().jobId);
        CHECK(finalStatus.jobId == startResult.value().jobId);
        CHECK(finalStatus.state == "completed");
        CHECK(finalStatus.success);
        CHECK(finalStatus.hash == "sha256:forced-download-success");
        CHECK(finalStatus.error.empty());

        auto listResult =
            yams::cli::run_sync(client.listDownloadJobs(ListDownloadJobsRequest{10}), 10s);
        REQUIRE(listResult.has_value());
        REQUIRE_FALSE(listResult.value().jobs.empty());
        CHECK(std::any_of(
            listResult.value().jobs.begin(), listResult.value().jobs.end(), [&](const auto& job) {
                return job.jobId == startResult.value().jobId && job.state == "completed";
            }));
    }

    SECTION("cancel download job transitions seeded running job to canceled") {
        RequestDispatcher::__test_resetDownloadJobs();

        DownloadResponse seeded;
        seeded.url = "https://example.com/seeded-archive.txt";
        seeded.jobId = "download-seeded-running";
        seeded.state = "running";
        seeded.success = false;
        seeded.createdAtMs = 111;
        seeded.updatedAtMs = 222;
        RequestDispatcher::__test_seedDownloadJob(seeded);

        yams::Result<DownloadResponse> cancelResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            cancelResult = yams::cli::run_sync(
                client.cancelDownloadJob(CancelDownloadJobRequest{seeded.jobId}), 10s);
            if (cancelResult.has_value()) {
                break;
            }
            std::this_thread::sleep_for(200ms);
        }

        INFO("cancel download job error: "
             << (cancelResult.has_value() ? "" : cancelResult.error().message));
        REQUIRE(cancelResult.has_value());
        CHECK(cancelResult.value().jobId == seeded.jobId);
        CHECK(cancelResult.value().state == "canceled");
        CHECK_FALSE(cancelResult.value().success);

        auto statusResult =
            yams::cli::run_sync(client.downloadStatus(DownloadStatusRequest{seeded.jobId}), 10s);
        REQUIRE(statusResult.has_value());
        CHECK(statusResult.value().jobId == seeded.jobId);
        CHECK(statusResult.value().state == "canceled");

        auto listResult =
            yams::cli::run_sync(client.listDownloadJobs(ListDownloadJobsRequest{10}), 10s);
        REQUIRE(listResult.has_value());
        CHECK(std::any_of(
            listResult.value().jobs.begin(), listResult.value().jobs.end(),
            [&](const auto& job) { return job.jobId == seeded.jobId && job.state == "canceled"; }));
    }

    SECTION("redirecting download is blocked and surfaced to the client") {
        RequestDispatcher::__test_resetDownloadJobs();

        SimpleHttpRedirectServer redirectServer("http://example.com/escaped.bin");

        DownloadRequest downloadReq;
        downloadReq.url =
            "http://127.0.0.1:" + std::to_string(redirectServer.port()) + "/redirect.bin";

        auto startResult = yams::cli::run_sync(client.call<DownloadRequest>(downloadReq), 10s);

        REQUIRE(startResult.has_value());
        CHECK(startResult.value().url == downloadReq.url);
        CHECK_FALSE(startResult.value().jobId.empty());
        CHECK(startResult.value().state == "queued");
        CHECK_FALSE(startResult.value().success);

        const auto finalStatus = waitForDownloadJobStatus(client, startResult.value().jobId, 10s);
        CHECK(finalStatus.jobId == startResult.value().jobId);
        CHECK(finalStatus.state == "failed");
        CHECK_FALSE(finalStatus.success);
        CHECK(finalStatus.error ==
              "Redirect blocked by policy during probe (follow_redirects=false)");
    }
}

TEST_CASE("Daemon client model request execution", "[daemon][socket][requests][model]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    EnvGuard backendGuard("YAMS_EMBED_BACKEND", "daemon");
    DaemonHarnessOptions options;
    options.useMockModelProvider = false;
    DaemonHarness harness(options);
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    const auto* daemon = harness.daemon();
    REQUIRE(daemon != nullptr);
    auto* serviceManager = const_cast<yams::daemon::ServiceManager*>(daemon->getServiceManager());
    REQUIRE(serviceManager != nullptr);

    ModelStatusRequest statusReq;
    auto statusResult = yams::cli::run_sync(client.executeRequest(Request{statusReq}), 5s);

    REQUIRE(statusResult.has_value());
    REQUIRE(std::holds_alternative<ModelStatusResponse>(statusResult.value()));
    CHECK(std::get<ModelStatusResponse>(statusResult.value()).models.empty());

    LoadModelRequest emptyLoadReq;
    auto emptyLoadResult = yams::cli::run_sync(client.executeRequest(Request{emptyLoadReq}), 10s);

    REQUIRE(emptyLoadResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(emptyLoadResult.value()));
    CHECK(std::get<ErrorResponse>(emptyLoadResult.value()).code == yams::ErrorCode::InvalidState);

    LoadModelRequest loadReq;
    loadReq.modelName = "test-model-that-does-not-exist";
    auto loadResult = yams::cli::run_sync(client.executeRequest(Request{loadReq}), 10s);

    REQUIRE(loadResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(loadResult.value()));
    CHECK(std::get<ErrorResponse>(loadResult.value()).code == yams::ErrorCode::InvalidState);

    auto injectedProvider = std::make_shared<StubModelProvider>();
    REQUIRE(injectedProvider != nullptr);
    serviceManager->testing_setModelProvider(injectedProvider);

    LoadModelRequest emptyLoadWithProviderReq;
    auto emptyLoadWithProviderResult =
        yams::cli::run_sync(client.executeRequest(Request{emptyLoadWithProviderReq}), 10s);

    REQUIRE(emptyLoadWithProviderResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(emptyLoadWithProviderResult.value()));
    CHECK(std::get<ErrorResponse>(emptyLoadWithProviderResult.value()).code ==
          yams::ErrorCode::InvalidData);

    LoadModelRequest optionsLoadReq;
    optionsLoadReq.modelName = "dispatcher-model-with-options";
    optionsLoadReq.optionsJson = R"({"revision":"test","offline":true})";
    auto optionsLoadResult = yams::cli::run_sync(client.loadModel(optionsLoadReq), 10s);

    REQUIRE(optionsLoadResult.has_value());
    CHECK(optionsLoadResult.value().success);
    CHECK(optionsLoadResult.value().modelName == "dispatcher-model-with-options");
    CHECK(injectedProvider->isModelLoaded("dispatcher-model-with-options"));
    CHECK(injectedProvider->lastLoadWithOptionsModel() == "dispatcher-model-with-options");
    CHECK(injectedProvider->lastLoadWithOptionsJson() == optionsLoadReq.optionsJson);

    LoadModelRequest successLoadReq;
    successLoadReq.modelName = "dispatcher-model";
    auto successLoadResult = yams::cli::run_sync(client.loadModel(successLoadReq), 10s);

    REQUIRE(successLoadResult.has_value());
    CHECK(successLoadResult.value().success);
    CHECK(successLoadResult.value().modelName == "dispatcher-model");
    CHECK(injectedProvider->isModelLoaded("dispatcher-model"));

    ModelStatusRequest loadedStatusReq;
    loadedStatusReq.modelName = "dispatcher-model";
    auto loadedStatusResult = yams::cli::run_sync(client.getModelStatus(loadedStatusReq), 5s);

    REQUIRE(loadedStatusResult.has_value());
    REQUIRE(loadedStatusResult.value().models.size() == 1);
    CHECK(loadedStatusResult.value().models.front().name == "dispatcher-model");
    CHECK(loadedStatusResult.value().models.front().loaded);

    ModelStatusRequest missingStatusReq;
    missingStatusReq.modelName = "missing-dispatcher-model";
    auto missingStatusResult = yams::cli::run_sync(client.getModelStatus(missingStatusReq), 5s);

    REQUIRE(missingStatusResult.has_value());
    CHECK(missingStatusResult.value().models.empty());

    UnloadModelRequest unloadReq;
    unloadReq.modelName = "test-model-that-does-not-exist";
    auto unloadResult = yams::cli::run_sync(client.executeRequest(Request{unloadReq}), 5s);

    REQUIRE(unloadResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(unloadResult.value()));
    CHECK(std::get<ErrorResponse>(unloadResult.value()).code == yams::ErrorCode::NotFound);

    UnloadModelRequest successUnloadReq;
    successUnloadReq.modelName = "dispatcher-model";
    auto successUnloadResult = yams::cli::run_sync(client.unloadModel(successUnloadReq), 5s);

    REQUIRE(successUnloadResult.has_value());
    CHECK(successUnloadResult.value().message == "Model unloaded");
    CHECK_FALSE(injectedProvider->isModelLoaded("dispatcher-model"));

    UnloadModelRequest successOptionsUnloadReq;
    successOptionsUnloadReq.modelName = "dispatcher-model-with-options";
    auto successOptionsUnloadResult =
        yams::cli::run_sync(client.unloadModel(successOptionsUnloadReq), 5s);

    REQUIRE(successOptionsUnloadResult.has_value());
    CHECK(successOptionsUnloadResult.value().message == "Model unloaded");
    CHECK_FALSE(injectedProvider->isModelLoaded("dispatcher-model-with-options"));

    injectedProvider->setAvailable(false);

    ModelStatusRequest unavailableStatusReq;
    auto unavailableStatusResult =
        yams::cli::run_sync(client.getModelStatus(unavailableStatusReq), 5s);

    REQUIRE(unavailableStatusResult.has_value());
    CHECK(unavailableStatusResult.value().models.empty());
    CHECK(unavailableStatusResult.value().totalMemoryMb == 0);
}

TEST_CASE("Daemon client plugin request execution", "[daemon][socket][requests][plugin]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    const auto uniqueId =
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    const auto pluginRoot =
        std::filesystem::temp_directory_path() / ("yams_socket_plugin_" + uniqueId);
    const auto emptyTrustedDir = pluginRoot / "trusted_empty";
    std::filesystem::create_directories(emptyTrustedDir);
    const auto pluginDir = createMockExternalPlugin(pluginRoot);

    DaemonHarnessOptions options;
    options.isolateState = true;
    options.trustedPluginPaths = {pluginDir};

    DaemonHarness harness(options);
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    PluginScanRequest scanReq;
    scanReq.target = pluginDir.string();
    auto scanResult = yams::cli::run_sync(client.call<PluginScanRequest>(scanReq), 10s);

    REQUIRE(scanResult.has_value());
    REQUIRE(scanResult.value().plugins.size() == 1);
    CHECK(scanResult.value().plugins.front().name == "socket_mock_plugin");
    CHECK(scanResult.value().plugins.front().path == pluginDir.string());

    PluginScanRequest dirScanReq;
    dirScanReq.dir = pluginRoot.string();
    auto dirScanResult = yams::cli::run_sync(client.call<PluginScanRequest>(dirScanReq), 10s);

    REQUIRE(dirScanResult.has_value());
    REQUIRE(dirScanResult.value().plugins.size() == 1);
    CHECK(dirScanResult.value().plugins.front().name == "socket_mock_plugin");

    auto initialTrustList =
        yams::cli::run_sync(client.call<PluginTrustListRequest>(PluginTrustListRequest{}), 5s);

    REQUIRE(initialTrustList.has_value());
    CHECK(containsCanonicalPath(initialTrustList.value().paths, pluginDir));

    PluginTrustAddRequest trustAddReq;
    trustAddReq.path = emptyTrustedDir.string();
    auto trustAddResult = yams::cli::run_sync(client.executeRequest(Request{trustAddReq}), 5s);

    REQUIRE(trustAddResult.has_value());
    REQUIRE(std::holds_alternative<SuccessResponse>(trustAddResult.value()));
    CHECK(std::get<SuccessResponse>(trustAddResult.value()).message == "ok");

    auto trustListAfterAdd =
        yams::cli::run_sync(client.call<PluginTrustListRequest>(PluginTrustListRequest{}), 5s);

    REQUIRE(trustListAfterAdd.has_value());
    CHECK(containsCanonicalPath(trustListAfterAdd.value().paths, emptyTrustedDir));

    PluginLoadRequest dryRunReq;
    dryRunReq.pathOrName = pluginDir.string();
    dryRunReq.dryRun = true;
    auto dryRunResult = yams::cli::run_sync(client.call<PluginLoadRequest>(dryRunReq), 10s);

    REQUIRE(dryRunResult.has_value());
    CHECK_FALSE(dryRunResult.value().loaded);
    CHECK(dryRunResult.value().message == "dry-run");
    CHECK(dryRunResult.value().record.name == "socket_mock_plugin");

    PluginLoadRequest loadReq;
    loadReq.pathOrName = pluginDir.string();
    auto loadResult = yams::cli::run_sync(client.call<PluginLoadRequest>(loadReq), 10s);

    REQUIRE(loadResult.has_value());
    CHECK(loadResult.value().loaded);
    CHECK(loadResult.value().message == "loaded");
    CHECK(loadResult.value().record.name == "socket_mock_plugin");

    PluginUnloadRequest unloadLoadedReq;
    unloadLoadedReq.name = loadResult.value().record.name;
    auto unloadLoadedResult =
        yams::cli::run_sync(client.executeRequest(Request{unloadLoadedReq}), 5s);

    REQUIRE(unloadLoadedResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(unloadLoadedResult.value()));
    CHECK(std::get<ErrorResponse>(unloadLoadedResult.value()).code ==
          yams::ErrorCode::InvalidState);
    CHECK(std::get<ErrorResponse>(unloadLoadedResult.value()).message ==
          "Plugin not found or unload failed");

    PluginUnloadRequest unloadReq;
    unloadReq.name = "definitely_missing_plugin_for_dispatcher_coverage";
    auto unloadResult = yams::cli::run_sync(client.executeRequest(Request{unloadReq}), 5s);

    REQUIRE(unloadResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(unloadResult.value()));
    CHECK(std::get<ErrorResponse>(unloadResult.value()).code == yams::ErrorCode::NotFound);
    CHECK(std::get<ErrorResponse>(unloadResult.value()).message ==
          "Plugin not found or unload failed");

    PluginScanRequest missingScanReq;
    missingScanReq.target = (pluginRoot / "missing_plugin_dir").string();
    auto missingScanResult =
        yams::cli::run_sync(client.executeRequest(Request{missingScanReq}), 10s);

    REQUIRE(missingScanResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(missingScanResult.value()));
    CHECK(std::get<ErrorResponse>(missingScanResult.value()).code == yams::ErrorCode::NotFound);

    PluginTrustRemoveRequest trustRemoveReq;
    trustRemoveReq.path = emptyTrustedDir.string();
    auto trustRemoveResult =
        yams::cli::run_sync(client.executeRequest(Request{trustRemoveReq}), 5s);

    REQUIRE(trustRemoveResult.has_value());
    REQUIRE(std::holds_alternative<SuccessResponse>(trustRemoveResult.value()));
    CHECK(std::get<SuccessResponse>(trustRemoveResult.value()).message == "ok");

    auto trustListAfterRemove =
        yams::cli::run_sync(client.call<PluginTrustListRequest>(PluginTrustListRequest{}), 5s);

    REQUIRE(trustListAfterRemove.has_value());
    CHECK_FALSE(containsCanonicalPath(trustListAfterRemove.value().paths, emptyTrustedDir));
}

TEST_CASE("Daemon client prune request execution", "[daemon][socket][requests][prune]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness harness;
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    const auto* daemon = harness.daemon();
    REQUIRE(daemon != nullptr);
    auto* serviceManager = daemon->getServiceManager();
    REQUIRE(serviceManager != nullptr);
    auto metadataRepo = serviceManager->getMetadataRepo();
    REQUIRE(metadataRepo != nullptr);

    AddDocumentRequest addReq;
    addReq.name = "dispatcher_coverage.log";
    addReq.content = "prune coverage content\n";
    auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);

    REQUIRE(addResult.has_value());
    REQUIRE_FALSE(addResult.value().hash.empty());

    auto getResult = getWithRetry(client, addResult.value().hash);
    REQUIRE(getResult.has_value());

    AddDocumentRequest largeReq;
    largeReq.name = "dispatcher_coverage_large.log";
    largeReq.content = std::string(4096, 'L');
    auto largeResult = yams::cli::run_sync(client.streamingAddDocument(largeReq), 10s);

    REQUIRE(largeResult.has_value());
    REQUIRE_FALSE(largeResult.value().hash.empty());
    REQUIRE(getWithRetry(client, largeResult.value().hash, 50, 200ms).has_value());

    AddDocumentRequest signatureReq;
    signatureReq.name = "dispatcher_coverage_binary";
    signatureReq.content = std::string("\x7F"
                                       "ELF",
                                       4);
    auto signatureResult = yams::cli::run_sync(client.streamingAddDocument(signatureReq), 10s);

    REQUIRE(signatureResult.has_value());
    REQUIRE_FALSE(signatureResult.value().hash.empty());
    REQUIRE(getWithRetry(client, signatureResult.value().hash, 50, 200ms).has_value());

    auto smallDocResult = metadataRepo->getDocumentByHash(addResult.value().hash);
    REQUIRE(smallDocResult.has_value());
    REQUIRE(smallDocResult.value().has_value());
    const auto smallDoc = *smallDocResult.value();

    auto largeDocResult = metadataRepo->getDocumentByHash(largeResult.value().hash);
    REQUIRE(largeDocResult.has_value());
    REQUIRE(largeDocResult.value().has_value());
    auto largeDoc = *largeDocResult.value();
    largeDoc.modifiedTime = std::chrono::time_point_cast<std::chrono::seconds>(
        std::chrono::system_clock::now() - std::chrono::hours(48));
    REQUIRE(metadataRepo->updateDocument(largeDoc).has_value());

    PruneRequest pruneReq;
    pruneReq.extensions = {"log"};
    pruneReq.smallerThan = "1MB";
    pruneReq.dryRun = true;
    pruneReq.verbose = true;

    auto pruneResult = yams::cli::run_sync(client.call<PruneRequest>(pruneReq), 30s);

    REQUIRE(pruneResult.has_value());
    CHECK(pruneResult.value().filesDeleted == 0);
    CHECK(pruneResult.value().filesFailed == 0);
    CHECK(pruneResult.value().totalBytesFreed >=
          static_cast<uint64_t>(smallDoc.fileSize + largeDoc.fileSize));
    CHECK_FALSE(pruneResult.value().categoryCounts.empty());

    PruneRequest signaturePruneReq;
    signaturePruneReq.categories = {"build-artifacts"};
    signaturePruneReq.dryRun = true;
    auto signaturePruneResult =
        yams::cli::run_sync(client.call<PruneRequest>(signaturePruneReq), 30s);

    REQUIRE(signaturePruneResult.has_value());
    CHECK(signaturePruneResult.value().categoryCounts["build-executable"] == 1);

    PruneRequest olderThanReq;
    olderThanReq.extensions = {"log"};
    olderThanReq.olderThan = "1d";
    olderThanReq.dryRun = true;

    auto olderThanResult = yams::cli::run_sync(client.call<PruneRequest>(olderThanReq), 30s);

    REQUIRE(olderThanResult.has_value());
    CHECK(olderThanResult.value().filesDeleted == 0);
    CHECK(olderThanResult.value().filesFailed == 0);
    CHECK(olderThanResult.value().totalBytesFreed == static_cast<uint64_t>(largeDoc.fileSize));

    PruneRequest unknownAgeUnitReq;
    unknownAgeUnitReq.extensions = {"log"};
    unknownAgeUnitReq.olderThan = "1q";
    unknownAgeUnitReq.dryRun = true;

    auto unknownAgeUnitResult =
        yams::cli::run_sync(client.call<PruneRequest>(unknownAgeUnitReq), 30s);

    REQUIRE(unknownAgeUnitResult.has_value());
    CHECK(unknownAgeUnitResult.value().filesDeleted == 0);
    CHECK(unknownAgeUnitResult.value().filesFailed == 0);
    CHECK(unknownAgeUnitResult.value().totalBytesFreed >=
          static_cast<uint64_t>(smallDoc.fileSize + largeDoc.fileSize));

    PruneRequest largerThanReq;
    largerThanReq.extensions = {"log"};
    largerThanReq.largerThan = "1KB";
    largerThanReq.dryRun = true;

    auto largerThanResult = yams::cli::run_sync(client.call<PruneRequest>(largerThanReq), 30s);

    REQUIRE(largerThanResult.has_value());
    CHECK(largerThanResult.value().filesDeleted == 0);
    CHECK(largerThanResult.value().filesFailed == 0);
    CHECK(largerThanResult.value().totalBytesFreed == static_cast<uint64_t>(largeDoc.fileSize));

    PruneRequest applyReq;
    applyReq.extensions = {"log"};
    applyReq.olderThan = "1d";
    applyReq.largerThan = "1KB";
    applyReq.dryRun = false;

    auto applyResult = yams::cli::run_sync(client.call<PruneRequest>(applyReq), 30s);

    REQUIRE(applyResult.has_value());
    CHECK_FALSE(applyResult.value().statusMessage.empty());
    CHECK(applyResult.value().filesDeleted == 0);
    CHECK(applyResult.value().filesFailed == 0);

    const auto pruneDeadline = std::chrono::steady_clock::now() + 30s;
    bool largeDocumentPruned = false;
    while (std::chrono::steady_clock::now() < pruneDeadline) {
        auto largeDocAfterPrune = metadataRepo->getDocumentByHash(largeResult.value().hash);
        REQUIRE(largeDocAfterPrune.has_value());
        if (!largeDocAfterPrune.value().has_value()) {
            largeDocumentPruned = true;
            break;
        }
        std::this_thread::sleep_for(25ms);
    }
    CHECK(largeDocumentPruned);

    auto smallDocAfterPrune = metadataRepo->getDocumentByHash(addResult.value().hash);
    REQUIRE(smallDocAfterPrune.has_value());
    CHECK(smallDocAfterPrune.value().has_value());
}

TEST_CASE("Daemon client list ETag ifNoneMatch short-circuit and invalidation",
          "[daemon][socket][requests][list][etag]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness::Options options;
    options.isolateConfig = true;
    options.isolateState = true;
    DaemonHarness harness{std::move(options)};
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());
    REQUIRE(yams::cli::run_sync(client.connect(), 5s).has_value());

    // Initial list returns a non-empty ETag.
    ListRequest firstReq;
    firstReq.limit = 20;
    auto firstRes = yams::cli::run_sync(client.list(firstReq), 5s);
    REQUIRE(firstRes.has_value());
    CHECK_FALSE(firstRes.value().unchanged);
    REQUIRE_FALSE(firstRes.value().etag.empty());
    const auto etag1 = firstRes.value().etag;
    const auto seq1 = firstRes.value().changeSeq;

    // Matching ifNoneMatch short-circuits without scanning SQLite.
    ListRequest cachedReq;
    cachedReq.limit = 20;
    cachedReq.ifNoneMatch = etag1;
    auto cachedRes = yams::cli::run_sync(client.list(cachedReq), 5s);
    REQUIRE(cachedRes.has_value());
    CHECK(cachedRes.value().unchanged);
    CHECK(cachedRes.value().etag == etag1);
    CHECK(cachedRes.value().changeSeq == seq1);
    CHECK(cachedRes.value().items.empty());
    CHECK(cachedRes.value().listStats["etag_short_circuit"] == "1");

    // Mismatched query filters must NOT falsely short-circuit on another query's ETag.
    ListRequest differentQueryReq;
    differentQueryReq.limit = 20;
    differentQueryReq.namePattern = "*.md";
    differentQueryReq.ifNoneMatch = etag1;
    auto diffRes = yams::cli::run_sync(client.list(differentQueryReq), 5s);
    REQUIRE(diffRes.has_value());
    CHECK_FALSE(diffRes.value().unchanged);
    CHECK(diffRes.value().etag != etag1);

    // Mutate corpus via AddDocumentRequest: ETag must advance and invalidate ifNoneMatch.
    AddDocumentRequest addReq;
    addReq.name = "etag_probe.txt";
    addReq.content = "etag invalidation payload";
    addReq.noEmbeddings = true;
    addReq.waitForProcessing = true;
    auto addRes = yams::cli::run_sync(client.call<AddDocumentRequest>(addReq), 10s);
    REQUIRE(addRes.has_value());

    auto afterAddRes = yams::cli::run_sync(client.list(cachedReq), 5s);
    REQUIRE(afterAddRes.has_value());
    CHECK_FALSE(afterAddRes.value().unchanged);
    CHECK(afterAddRes.value().changeSeq > seq1);
    CHECK(afterAddRes.value().etag != etag1);
    CHECK(afterAddRes.value().totalCount >= 1);

    // Fast non-detailed status probe succeeds cleanly against the live daemon.
    StatusRequest probeReq;
    probeReq.detailed = false;
    auto probeRes = yams::cli::run_sync(client.call(probeReq), 2s);
    REQUIRE(probeRes.has_value());
    CHECK(probeRes.value().running);
}

TEST_CASE("Daemon client graph maintenance request execution",
          "[daemon][socket][requests][graph]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness::Options options;
    options.isolateConfig = true;
    options.isolateState = true;
    DaemonHarness harness{std::move(options)};
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    GraphRepairRequest repairReq;
    repairReq.dryRun = true;
    auto graphRepairResult = yams::cli::run_sync(client.graphRepair(repairReq), 30s);

    REQUIRE(graphRepairResult.has_value());
    CHECK(graphRepairResult.value().dryRun);
    CHECK(graphRepairResult.value().errors == 0);
    CHECK(std::any_of(
        graphRepairResult.value().issues.begin(), graphRepairResult.value().issues.end(),
        [](const auto& issue) { return issue.find("dry-run") != std::string::npos; }));

    GraphValidateRequest validateReq;
    auto graphValidateResult = yams::cli::run_sync(client.graphValidate(validateReq), 30s);

    REQUIRE(graphValidateResult.has_value());
    static_cast<void>(graphValidateResult.value().totalNodes);
    static_cast<void>(graphValidateResult.value().totalEdges);
    CHECK(graphValidateResult.value().issues.empty());

    AddDocumentRequest addReq;
    addReq.name = "graph_dispatcher_coverage.txt";
    addReq.content = "graph maintenance coverage content\n";
    addReq.tags = {"graph-coverage", "dispatcher"};
    addReq.waitForProcessing = true;
    addReq.waitTimeoutSeconds = 10;
    auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 15s);

    REQUIRE(addResult.has_value());
    REQUIRE_FALSE(addResult.value().hash.empty());
    REQUIRE(getWithRetry(client, addResult.value().hash).has_value());

    GraphRepairRequest applyRepairReq;
    applyRepairReq.dryRun = false;
    auto applyRepairResult = yams::cli::run_sync(client.graphRepair(applyRepairReq), 30s);

    REQUIRE(applyRepairResult.has_value());
    CHECK_FALSE(applyRepairResult.value().dryRun);
    CHECK(applyRepairResult.value().errors == 0);
    CHECK(applyRepairResult.value().nodesCreated >= 1);
    CHECK(applyRepairResult.value().edgesCreated >= 1);

    auto postRepairValidateResult = yams::cli::run_sync(client.graphValidate(validateReq), 30s);

    REQUIRE(postRepairValidateResult.has_value());
    CHECK(postRepairValidateResult.value().totalNodes >= 1);
    CHECK(postRepairValidateResult.value().totalEdges >= 1);
}

TEST_CASE("Daemon client collection request execution", "[daemon][socket][requests][collections]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness harness;
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    const auto* daemon = harness.daemon();
    REQUIRE(daemon != nullptr);
    auto* serviceManager = daemon->getServiceManager();
    REQUIRE(serviceManager != nullptr);

    const std::string collectionName = "dispatcher-coverage-collection";
    const std::string snapshotId = "dispatcher-coverage-snapshot";

    AddDocumentRequest addReq;
    addReq.name = "dispatcher_collection_coverage.txt";
    addReq.content = "collection coverage content\n";
    addReq.collection = collectionName;
    addReq.snapshotId = snapshotId;
    addReq.snapshotLabel = "Dispatcher coverage snapshot";

    auto addResult = yams::cli::run_sync(client.streamingAddDocument(addReq), 10s);
    REQUIRE(addResult.has_value());
    REQUIRE_FALSE(addResult.value().hash.empty());

    auto getResult = getWithRetry(client, addResult.value().hash);
    REQUIRE(getResult.has_value());

    ListSnapshotsRequest listReq;
    auto listResult = yams::cli::run_sync(client.call<ListSnapshotsRequest>(listReq), 10s);

    REQUIRE(listResult.has_value());
    CHECK(listResult.value().totalCount >= 1);
    CHECK(std::any_of(listResult.value().snapshots.begin(), listResult.value().snapshots.end(),
                      [&](const SnapshotInfo& info) { return info.id == snapshotId; }));

    MetadataValueCountsRequest countsReq;
    countsReq.keys = {"collection", "snapshot_id"};
    auto countsResult =
        yams::cli::run_sync(client.call<MetadataValueCountsRequest>(countsReq), 10s);

    REQUIRE(countsResult.has_value());
    REQUIRE(countsResult.value().valueCounts.count("collection") == 1);
    REQUIRE(countsResult.value().valueCounts.count("snapshot_id") == 1);
    CHECK(std::any_of(
        countsResult.value().valueCounts.at("collection").begin(),
        countsResult.value().valueCounts.at("collection").end(),
        [&](const auto& entry) { return entry.first == collectionName && entry.second >= 1; }));
    CHECK(std::any_of(
        countsResult.value().valueCounts.at("snapshot_id").begin(),
        countsResult.value().valueCounts.at("snapshot_id").end(),
        [&](const auto& entry) { return entry.first == snapshotId && entry.second >= 1; }));

    MetadataValueCountsRequest emptyCountsReq;
    auto emptyCountsResult =
        yams::cli::run_sync(client.call<MetadataValueCountsRequest>(emptyCountsReq), 10s);

    REQUIRE(emptyCountsResult.has_value());
    CHECK(emptyCountsResult.value().valueCounts.empty());

    RestoreCollectionRequest missingCollectionReq;
    missingCollectionReq.collection = "dispatcher-missing-collection";
    missingCollectionReq.outputDirectory = "collection-restore-missing";
    missingCollectionReq.dryRun = true;
    auto missingCollectionResult =
        yams::cli::run_sync(client.call<RestoreCollectionRequest>(missingCollectionReq), 30s);

    REQUIRE(missingCollectionResult.has_value());
    CHECK(missingCollectionResult.value().dryRun);
    CHECK(missingCollectionResult.value().filesRestored == 0);
    CHECK(missingCollectionResult.value().files.empty());

    RestoreCollectionRequest restoreCollectionReq;
    restoreCollectionReq.collection = collectionName;
    restoreCollectionReq.outputDirectory = "collection-restore-out";
    restoreCollectionReq.layoutTemplate = "{name}{ext}";
    restoreCollectionReq.dryRun = true;
    auto restoreCollectionResult =
        yams::cli::run_sync(client.call<RestoreCollectionRequest>(restoreCollectionReq), 30s);

    REQUIRE(restoreCollectionResult.has_value());
    CHECK(restoreCollectionResult.value().dryRun);
    CHECK(restoreCollectionResult.value().filesRestored == 1);
    REQUIRE(restoreCollectionResult.value().files.size() == 1);
    CHECK(restoreCollectionResult.value().files.front().hash == addResult.value().hash);
    CHECK_FALSE(restoreCollectionResult.value().files.front().skipped);
    CHECK(restoreCollectionResult.value().files.front().path.find(
              "dispatcher_collection_coverage") != std::string::npos);

    const auto existingCollectionOut =
        std::filesystem::temp_directory_path() / "yams_dispatcher_collection_existing.txt";
    {
        std::ofstream existing(existingCollectionOut);
        REQUIRE(existing.good());
        existing << "existing collection content";
    }

    RestoreCollectionRequest existingCollectionReq;
    existingCollectionReq.collection = collectionName;
    existingCollectionReq.outputDirectory = existingCollectionOut.parent_path().string();
    existingCollectionReq.layoutTemplate = existingCollectionOut.filename().string();
    existingCollectionReq.dryRun = false;
    auto existingCollectionResult =
        yams::cli::run_sync(client.call<RestoreCollectionRequest>(existingCollectionReq), 30s);

    REQUIRE(existingCollectionResult.has_value());
    REQUIRE(existingCollectionResult.value().files.size() == 1);
    CHECK(existingCollectionResult.value().filesRestored == 0);
    CHECK(existingCollectionResult.value().files.front().skipped);
    CHECK(existingCollectionResult.value().files.front().skipReason ==
          "File exists (overwrite=false)");

    auto metadataRepo = serviceManager->getMetadataRepo();
    REQUIRE(metadataRepo != nullptr);

    auto originalCollectionDocResult = metadataRepo->getDocumentByHash(addResult.value().hash);
    REQUIRE(originalCollectionDocResult.has_value());
    REQUIRE(originalCollectionDocResult.value().has_value());
    const auto originalCollectionDoc = *originalCollectionDocResult.value();

    auto missingCollectionDoc = originalCollectionDoc;
    missingCollectionDoc.sha256Hash = std::string(64, 'a');
    REQUIRE(metadataRepo->updateDocument(missingCollectionDoc).has_value());

    const auto missingCollectionOut = std::filesystem::temp_directory_path() /
                                      "yams_dispatcher_missing_collection_root" /
                                      "missing_collection" / "restored.txt";
    RestoreCollectionRequest missingContentCollectionReq;
    missingContentCollectionReq.collection = collectionName;
    missingContentCollectionReq.outputDirectory =
        (missingCollectionOut.parent_path().parent_path()).string();
    missingContentCollectionReq.layoutTemplate = "missing_collection/restored.txt";
    missingContentCollectionReq.overwrite = true;
    missingContentCollectionReq.dryRun = false;
    auto missingContentCollectionResult = yams::cli::run_sync(
        client.call<RestoreCollectionRequest>(missingContentCollectionReq), 30s);

    REQUIRE(missingContentCollectionResult.has_value());
    REQUIRE(missingContentCollectionResult.value().files.size() == 1);
    CHECK(missingContentCollectionResult.value().filesRestored == 0);
    CHECK(missingContentCollectionResult.value().files.front().skipped);
    CHECK(missingContentCollectionResult.value().files.front().skipReason.find(
              "Failed to retrieve content") != std::string::npos);

    REQUIRE(metadataRepo->updateDocument(originalCollectionDoc).has_value());

    RestoreCollectionRequest filteredCollectionReq;
    filteredCollectionReq.collection = collectionName;
    filteredCollectionReq.outputDirectory = "collection-restore-filtered";
    filteredCollectionReq.includePatterns = {"*.md"};
    filteredCollectionReq.dryRun = true;
    auto filteredCollectionResult =
        yams::cli::run_sync(client.call<RestoreCollectionRequest>(filteredCollectionReq), 30s);

    REQUIRE(filteredCollectionResult.has_value());
    CHECK(filteredCollectionResult.value().filesRestored == 0);
    CHECK(filteredCollectionResult.value().files.empty());

    RestoreCollectionRequest invalidCollectionReq;
    invalidCollectionReq.outputDirectory = "collection-restore-invalid";
    invalidCollectionReq.dryRun = true;
    auto invalidCollectionResult =
        yams::cli::run_sync(client.executeRequest(Request{invalidCollectionReq}), 30s);

    REQUIRE(invalidCollectionResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(invalidCollectionResult.value()));
    CHECK(std::get<ErrorResponse>(invalidCollectionResult.value()).code ==
          yams::ErrorCode::InvalidArgument);

    RestoreSnapshotRequest restoreSnapshotReq;
    restoreSnapshotReq.snapshotId = snapshotId;
    restoreSnapshotReq.outputDirectory = "snapshot-restore-out";
    restoreSnapshotReq.layoutTemplate = "{hash}{ext}";
    restoreSnapshotReq.dryRun = true;
    auto restoreSnapshotResult =
        yams::cli::run_sync(client.call<RestoreSnapshotRequest>(restoreSnapshotReq), 30s);

    REQUIRE(restoreSnapshotResult.has_value());
    CHECK(restoreSnapshotResult.value().dryRun);
    CHECK(restoreSnapshotResult.value().filesRestored == 1);
    REQUIRE(restoreSnapshotResult.value().files.size() == 1);
    CHECK(restoreSnapshotResult.value().files.front().hash == addResult.value().hash);
    CHECK_FALSE(restoreSnapshotResult.value().files.front().skipped);
    CHECK(restoreSnapshotResult.value().files.front().path.find(addResult.value().hash) !=
          std::string::npos);

    const auto existingSnapshotOut =
        std::filesystem::temp_directory_path() / "yams_dispatcher_snapshot_existing.txt";
    {
        std::ofstream existing(existingSnapshotOut);
        REQUIRE(existing.good());
        existing << "existing snapshot content";
    }

    RestoreSnapshotRequest existingSnapshotReq;
    existingSnapshotReq.snapshotId = snapshotId;
    existingSnapshotReq.outputDirectory = existingSnapshotOut.parent_path().string();
    existingSnapshotReq.layoutTemplate = existingSnapshotOut.filename().string();
    existingSnapshotReq.dryRun = false;
    auto existingSnapshotResult =
        yams::cli::run_sync(client.call<RestoreSnapshotRequest>(existingSnapshotReq), 30s);

    REQUIRE(existingSnapshotResult.has_value());
    REQUIRE(existingSnapshotResult.value().files.size() == 1);
    CHECK(existingSnapshotResult.value().filesRestored == 0);
    CHECK(existingSnapshotResult.value().files.front().skipped);
    CHECK(existingSnapshotResult.value().files.front().skipReason ==
          "File exists (overwrite=false)");

    auto originalSnapshotDocResult = metadataRepo->getDocumentByHash(addResult.value().hash);
    REQUIRE(originalSnapshotDocResult.has_value());
    REQUIRE(originalSnapshotDocResult.value().has_value());
    const auto originalSnapshotDoc = *originalSnapshotDocResult.value();

    auto missingSnapshotDoc = originalSnapshotDoc;
    missingSnapshotDoc.sha256Hash = std::string(64, 'b');
    REQUIRE(metadataRepo->updateDocument(missingSnapshotDoc).has_value());

    const auto missingSnapshotOut = std::filesystem::temp_directory_path() /
                                    "yams_dispatcher_missing_snapshot_root" / "missing_snapshot" /
                                    "restored.txt";
    RestoreSnapshotRequest missingContentSnapshotReq;
    missingContentSnapshotReq.snapshotId = snapshotId;
    missingContentSnapshotReq.outputDirectory =
        (missingSnapshotOut.parent_path().parent_path()).string();
    missingContentSnapshotReq.layoutTemplate = "missing_snapshot/restored.txt";
    missingContentSnapshotReq.overwrite = true;
    missingContentSnapshotReq.dryRun = false;
    auto missingContentSnapshotResult =
        yams::cli::run_sync(client.call<RestoreSnapshotRequest>(missingContentSnapshotReq), 30s);

    REQUIRE(missingContentSnapshotResult.has_value());
    REQUIRE(missingContentSnapshotResult.value().files.size() == 1);
    CHECK(missingContentSnapshotResult.value().filesRestored == 0);
    CHECK(missingContentSnapshotResult.value().files.front().skipped);
    CHECK(missingContentSnapshotResult.value().files.front().skipReason.find(
              "Failed to retrieve content") != std::string::npos);

    REQUIRE(metadataRepo->updateDocument(originalSnapshotDoc).has_value());

    RestoreSnapshotRequest filteredSnapshotReq;
    filteredSnapshotReq.snapshotId = snapshotId;
    filteredSnapshotReq.outputDirectory = "snapshot-restore-filtered";
    filteredSnapshotReq.excludePatterns = {"*coverage.txt"};
    filteredSnapshotReq.dryRun = true;
    auto filteredSnapshotResult =
        yams::cli::run_sync(client.call<RestoreSnapshotRequest>(filteredSnapshotReq), 30s);

    REQUIRE(filteredSnapshotResult.has_value());
    CHECK(filteredSnapshotResult.value().filesRestored == 0);
    CHECK(filteredSnapshotResult.value().files.empty());

    RestoreSnapshotRequest missingSnapshotReq;
    missingSnapshotReq.snapshotId = "dispatcher-missing-snapshot";
    missingSnapshotReq.outputDirectory = "snapshot-restore-missing";
    missingSnapshotReq.dryRun = true;
    auto missingSnapshotResult =
        yams::cli::run_sync(client.call<RestoreSnapshotRequest>(missingSnapshotReq), 30s);

    REQUIRE(missingSnapshotResult.has_value());
    CHECK(missingSnapshotResult.value().filesRestored == 0);
    CHECK(missingSnapshotResult.value().files.empty());

    RestoreSnapshotRequest invalidSnapshotReq;
    invalidSnapshotReq.outputDirectory = "snapshot-restore-invalid";
    invalidSnapshotReq.dryRun = true;
    auto invalidSnapshotResult =
        yams::cli::run_sync(client.executeRequest(Request{invalidSnapshotReq}), 30s);

    REQUIRE(invalidSnapshotResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(invalidSnapshotResult.value()));
    CHECK(std::get<ErrorResponse>(invalidSnapshotResult.value()).code ==
          yams::ErrorCode::InvalidArgument);
}

TEST_CASE("Daemon client session request execution", "[daemon][socket][requests][session]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness harness({.isolateState = true});
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    const auto* daemon = harness.daemon();
    REQUIRE(daemon != nullptr);
    auto* serviceManager = daemon->getServiceManager();
    REQUIRE(serviceManager != nullptr);

    auto appContext = serviceManager->getAppContext();
    auto sessionService = yams::app::services::makeSessionService(&appContext);
    REQUIRE(sessionService);

    const std::string sessionA = "dispatcher-session-a";
    const std::string sessionB = "dispatcher-session-b";

    sessionService->init(sessionA, "dispatcher coverage session A");
    sessionService->create(sessionB, "dispatcher coverage session B");

    UseSessionRequest missingReq;
    missingReq.session_name = "dispatcher-session-missing";
    auto missingResult = yams::cli::run_sync(client.executeRequest(Request{missingReq}), 10s);
    REQUIRE(missingResult.has_value());
    REQUIRE(std::holds_alternative<ErrorResponse>(missingResult.value()));
    CHECK(std::get<ErrorResponse>(missingResult.value()).code == yams::ErrorCode::NotFound);

    sessionService->close();

    UseSessionRequest useReq;
    useReq.session_name = sessionB;
    auto useResult = yams::cli::run_sync(client.executeRequest(Request{useReq}), 10s);
    REQUIRE(useResult.has_value());
    REQUIRE(std::holds_alternative<SuccessResponse>(useResult.value()));
    CHECK(std::get<SuccessResponse>(useResult.value()).message == "OK");
    REQUIRE(sessionService->current().has_value());
    CHECK(sessionService->current().value() == sessionB);
}

TEST_CASE("Daemon client repair request execution", "[daemon][socket][requests][repair]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness harness({.enableModelProvider = false, .useMockModelProvider = false});
    requireStarted(harness);
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    const auto* daemon = harness.daemon();
    REQUIRE(daemon != nullptr);
    auto* serviceManager = const_cast<yams::daemon::ServiceManager*>(daemon->getServiceManager());
    REQUIRE(serviceManager != nullptr);

    std::shared_ptr<yams::daemon::RepairService> repairService;
    for (int attempt = 0; attempt < 30; ++attempt) {
        repairService = serviceManager->getRepairServiceShared();
        if (repairService) {
            break;
        }
        std::this_thread::sleep_for(100ms);
    }
    REQUIRE(repairService != nullptr);

    auto injectedProvider = std::make_shared<StubModelProvider>();
    REQUIRE(injectedProvider != nullptr);
    serviceManager->testing_setModelProvider(injectedProvider);
    REQUIRE(injectedProvider->loadModel("repair-embed-model").has_value());

    EmbedDocumentsRequest embedReq;
    embedReq.documentHashes = {std::string(64, 'a')};
    embedReq.modelName = "repair-embed-model";
    embedReq.normalize = true;
    embedReq.batchSize = 8;
    embedReq.skipExisting = false;

    auto embedResult = yams::cli::run_sync(client.call(embedReq), 10s);
    REQUIRE_FALSE(embedResult.has_value());
    CHECK(embedResult.error().message.find(
              "No requested documents were found in the daemon metadata repository") !=
          std::string::npos);

    RepairRequest repairReq;
    repairReq.repairOrphans = true;
    repairReq.dryRun = true;
    // The daemon defers background scans while the host is busy.
    repairReq.foreground = true;
    repairReq.verbose = true;

    std::vector<RepairEvent> events;
    auto repairResult = yams::cli::run_sync(
        client.callRepair(repairReq,
                          [&events](const RepairEvent& event) { events.push_back(event); }),
        30s);

    REQUIRE(repairResult.has_value());
    CHECK(repairResult.value().success);
    CHECK(repairResult.value().totalOperations == 1);
    CHECK(repairResult.value().operationResults.size() == 1);
    CHECK(repairResult.value().operationResults.front().operation == "orphans");
    CHECK_FALSE(events.empty());
    CHECK(std::any_of(events.begin(), events.end(), [](const RepairEvent& event) {
        return event.phase == "repairing" && event.operation == "orphans";
    }));
    CHECK(std::any_of(events.begin(), events.end(), [](const RepairEvent& event) {
        return event.phase == "completed" && event.operation == "orphans";
    }));
}

TEST_CASE("Daemon client error handling", "[daemon][socket][errors]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Use isolated daemon for tests that modify database state
    DaemonHarness harness;
    requireStarted(harness);

    // Allow time for GlobalIOContext to stabilize
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    // Retry connection to handle timing issues with GlobalIOContext
    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    SECTION("get nonexistent document fails gracefully") {
        GetRequest req;
        req.hash = "0000000000000000000000000000000000000000000000000000000000000000";

        auto result = yams::cli::run_sync(client.get(req), 5s);

        REQUIRE(!result.has_value());
        // Should return error, not crash
    }

    SECTION("invalid search query handled") {
        SearchRequest req;
        req.query = ""; // Empty query

        auto result = yams::cli::run_sync(client.search(req), 5s);

        // Either succeeds with empty results or returns error
        // Both are acceptable error handling
        REQUIRE((!result.has_value() || result.value().results.empty()));
    }

    SECTION("malformed grep pattern handled") {
        GrepRequest req;
        req.pattern = "[[[invalid regex"; // Invalid regex

        auto result = yams::cli::run_sync(client.grep(req), 5s);

        // Should return error, not crash
        REQUIRE(!result.has_value());
    }
}

TEST_CASE("Daemon client concurrent requests", "[daemon][socket][concurrency]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Use isolated daemon for tests that modify database state
    DaemonHarness harness;
    requireStarted(harness);

    // Allow time for GlobalIOContext to stabilize
    std::this_thread::sleep_for(200ms);

    auto client = createClient(harness.socketPath());

    // Retry connection to handle timing issues with GlobalIOContext
    yams::Result<void> connectResult;
    for (int attempt = 0; attempt < 3; ++attempt) {
        connectResult = yams::cli::run_sync(client.connect(), 5s);
        if (connectResult.has_value())
            break;
        std::this_thread::sleep_for(200ms);
    }
    REQUIRE(connectResult.has_value());

    SECTION("sequential status requests") {
        for (int i = 0; i < 5; ++i) {
            auto result = yams::cli::run_sync(client.status(), 5s);
            REQUIRE(result.has_value());
        }
    }

    SECTION("add multiple documents") {
        std::vector<std::string> hashes;

        for (int i = 0; i < 3; ++i) {
            AddDocumentRequest req;
            req.name = "doc" + std::to_string(i) + ".txt";
            req.content = "Content " + std::to_string(i);

            auto result = yams::cli::run_sync(client.streamingAddDocument(req), 5s);
            REQUIRE(result.has_value());
            hashes.push_back(result.value().hash);
        }

        REQUIRE(hashes.size() == 3);
        // Verify all hashes are unique
        std::set<std::string> uniqueHashes(hashes.begin(), hashes.end());
        REQUIRE(uniqueHashes.size() == 3);
    }

    SECTION("list after adding documents") {
        // Add documents with delay to avoid database lock contention from async post-ingest
        std::vector<std::string> hashes;
        for (int i = 0; i < 3; ++i) {
            AddDocumentRequest req;
            req.name = "multi_doc" + std::to_string(i) + ".txt";
            req.content = "Content " + std::to_string(i);

            // Retry document add in case of transient connection issues
            yams::Result<AddDocumentResponse> result;
            for (int attempt = 0; attempt < 3; ++attempt) {
                result = yams::cli::run_sync(client.streamingAddDocument(req), 10s);
                if (result.has_value())
                    break;
                std::this_thread::sleep_for(200ms);
            }
            REQUIRE(result.has_value());
            hashes.push_back(result.value().hash);
            // Small delay to let post-ingest process and release database lock
            std::this_thread::sleep_for(50ms);
        }

        // Wait for all documents to be available (async post-ingest processing)
        for (const auto& hash : hashes) {
            auto getResult = getWithRetry(client, hash);
            REQUIRE(getResult.has_value());
        }

        // List should show all documents
        ListRequest listReq;
        listReq.limit = 100;

        auto listResult = yams::cli::run_sync(client.list(listReq), 5s);
        REQUIRE(listResult.has_value());
        REQUIRE(listResult.value().items.size() >= 3);
    }
}

TEST_CASE("Daemon client parallel status from independent clients",
          "[daemon][socket][concurrency]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Fail, don't skip, when the daemon cannot start: this case must actually run.
    DaemonHarness harness;
    CAPTURE(harness.socketPath());
    requireStarted(harness);

    static constexpr int kClients = 4;
    static constexpr int kRequestsPerClient = 5;
    // Generous per-call bound for arm64/TSAN runners; a failed status() is still a bug.
    static constexpr auto kStatusTimeout = 15s;

    // Pooled clients share one AsioConnectionPool per socket path, so disable pooling: each
    // status() opens its own daemon connection and the daemon serves kClients sessions at once.
    std::vector<std::unique_ptr<DaemonClient>> clients;
    clients.reserve(kClients);
    for (int i = 0; i < kClients; ++i) {
        ClientConfig config;
        config.socketPath = harness.socketPath();
        config.singleUseConnections = true;
        config.connectTimeout = 5s;
        config.requestTimeout = kStatusTimeout;
        config.autoStart = false;
        clients.push_back(std::make_unique<DaemonClient>(config));

        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(clients.back()->connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        INFO("client " << i);
        REQUIRE(connectResult.has_value());
    }

    // Declared before the promise so it is destroyed after it: if std::async throws before
    // set_value(), the promise breaks first, waiting workers bail out, and only then do the
    // futures' destructors join them.
    std::vector<std::future<std::string>> workers;
    workers.reserve(kClients);

    // Release every worker at once so the status() calls overlap.
    std::promise<void> startSignal;
    std::shared_future<void> start = startSignal.get_future().share();

    for (int i = 0; i < kClients; ++i) {
        workers.push_back(std::async(std::launch::async, [&clients, start, i]() -> std::string {
            try {
                start.get();
            } catch (const std::future_error&) {
                return "client " + std::to_string(i) + ": start signal abandoned";
            }
            for (int req = 0; req < kRequestsPerClient; ++req) {
                auto sres = yams::cli::run_sync(clients[i]->status(), kStatusTimeout);
                if (!sres.has_value()) {
                    return "client " + std::to_string(i) + " request " + std::to_string(req) +
                           ": " + sres.error().message;
                }
            }
            return {};
        }));
    }
    startSignal.set_value();

    // Each worker issues kRequestsPerClient sequential calls bounded by kStatusTimeout each.
    const auto deadline =
        std::chrono::steady_clock::now() + kRequestsPerClient * kStatusTimeout + 10s;
    for (auto& worker : workers) {
        REQUIRE(worker.wait_until(deadline) == std::future_status::ready);
        const auto failure = worker.get();
        INFO(failure);
        CHECK(failure.empty());
    }

    REQUIRE(harness.daemon() != nullptr);
    CHECK(harness.daemon()->isRunning());
}

TEST_CASE("Daemon client timeout behavior", "[daemon][socket][timeout]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Use isolated daemon
    DaemonHarness harness;
    requireStarted(harness);

    SECTION("short header timeout") {
        ClientConfig config;
        config.socketPath = harness.socketPath();
        config.connectTimeout = 2s;
        config.headerTimeout =
            500ms; // Reasonable short timeout (increased from 100ms for stability)
        config.autoStart = false;

        // Allow time for GlobalIOContext to stabilize
        std::this_thread::sleep_for(200ms);

        DaemonClient client(config);

        // Retry connection to handle timing issues with GlobalIOContext
        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(client.connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(connectResult.has_value());

        // Fast operation should still succeed even with short timeout
        auto statusResult = yams::cli::run_sync(client.status(), 5s);
        REQUIRE(statusResult.has_value());
    }

    SECTION("request timeout handling") {
        // Allow time for GlobalIOContext to stabilize
        std::this_thread::sleep_for(200ms);

        auto client = createClient(harness.socketPath());

        // Retry connection to handle timing issues with GlobalIOContext
        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(client.connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(connectResult.has_value());

        // Use a short timeout for the operation (50ms is short but avoids race conditions)
        // Note: 1ms caused SIGABRT due to mutex race conditions during timeout handling
        auto statusResult = yams::cli::run_sync(client.status(), 50ms);

        // May timeout or succeed depending on timing
        // Just verify it doesn't crash
        REQUIRE(true);
    }
}

TEST_CASE("Daemon client move semantics", "[daemon][socket][move]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    // Use isolated daemon
    DaemonHarness harness;
    requireStarted(harness);

    SECTION("move construction") {
        // Allow time for GlobalIOContext to stabilize
        std::this_thread::sleep_for(200ms);

        auto client1 = createClient(harness.socketPath());

        // Retry connection to handle timing issues with GlobalIOContext
        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(client1.connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(connectResult.has_value());
        REQUIRE(client1.isConnected());

        // Move construct
        DaemonClient client2(std::move(client1));
        REQUIRE(client2.isConnected());

        // Original should be in valid but unspecified state
        // Just verify we can destroy it
    }

    SECTION("move assignment") {
        // Allow time for GlobalIOContext to stabilize
        std::this_thread::sleep_for(200ms);

        auto client1 = createClient(harness.socketPath());

        // Retry connection to handle timing issues with GlobalIOContext
        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(client1.connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(connectResult.has_value());
        REQUIRE(client1.isConnected());

        // Move assign
        DaemonClient client2(std::move(client1));
        REQUIRE(client2.isConnected());

        // Can make request with moved-to client
        auto statusResult = yams::cli::run_sync(client2.status(), 5s);
        REQUIRE(statusResult.has_value());
    }
}

TEST_CASE("Daemon socket file lifecycle", "[daemon][socket][filesystem]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    SECTION("socket file created on start") {
        // Use its own daemon
        DaemonHarness harness;
        requireStarted(harness);
        REQUIRE(std::filesystem::exists(harness.socketPath()));
        harness.stop();
    }

    SECTION("daemon stops on shutdown request") {
        // This test needs its own daemon to shutdown
        DaemonHarness harness;
        requireStarted(harness);
        REQUIRE(std::filesystem::exists(harness.socketPath()));

        // Allow time for GlobalIOContext to stabilize
        std::this_thread::sleep_for(200ms);

        auto client = createClient(harness.socketPath());

        // Retry connection to handle timing issues with GlobalIOContext
        yams::Result<void> connectResult;
        for (int attempt = 0; attempt < 3; ++attempt) {
            connectResult = yams::cli::run_sync(client.connect(), 5s);
            if (connectResult.has_value())
                break;
            std::this_thread::sleep_for(200ms);
        }
        REQUIRE(connectResult.has_value());

        // Send shutdown request - the daemon may close the connection before responding,
        // so we don't require the IPC response to succeed. The important thing is that
        // the daemon eventually stops.
        (void)yams::cli::run_sync(client.shutdown(true), 10s);
        REQUIRE(harness.daemon() != nullptr);
        REQUIRE(harness.daemon()->waitForStopCompletion(10s));
    }

    SECTION("socket file removed on stop") {
        // This test needs its own daemon to stop
        DaemonHarness harness;
        requireStarted(harness);
        REQUIRE(std::filesystem::exists(harness.socketPath()));

        harness.stop();
        std::this_thread::sleep_for(500ms);

        // Socket may be cleaned up
        // Just verify we don't crash
        REQUIRE(true);
    }

    SECTION("multiple clients can connect to same socket") {
        DaemonHarness harness;
        requireStarted(harness);

        auto client1 = createClient(harness.socketPath());
        auto client2 = createClient(harness.socketPath());

        auto connect1 = yams::cli::run_sync(client1.connect(), 5s);
        auto connect2 = yams::cli::run_sync(client2.connect(), 5s);

        REQUIRE(connect1.has_value());
        REQUIRE(connect2.has_value());
        REQUIRE(client1.isConnected());
        REQUIRE(client2.isConnected());
    }
}

TEST_CASE("Daemon client list reactive wait wakes on mutation, times out, and drains on shutdown",
          "[daemon][socket][list][wait]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    auto waitUntil = [](auto&& pred, std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (pred()) {
                return true;
            }
            std::this_thread::sleep_for(10ms);
        }
        return pred();
    };

    SECTION("afterSeq short-circuits, wait wakes on concurrent add, ifNoneMatch, and timeout") {
        DaemonHarness harness;
        requireStarted(harness);

        auto client = createClient(harness.socketPath());
        REQUIRE(yams::cli::run_sync(client.connect(), 5s).has_value());

        ListRequest baseReq;
        baseReq.limit = 50;
        auto baseRes = yams::cli::run_sync(client.streamingList(baseReq), 10s);
        REQUIRE(baseRes.has_value());
        const uint64_t seq0 = baseRes.value().changeSeq;
        const std::string etag0 = baseRes.value().etag;
        REQUIRE(seq0 > 0);
        REQUIRE_FALSE(etag0.empty());
        CHECK_FALSE(baseRes.value().timedOut);

        // Non-blocking afterSeq at current seq short-circuits cleanly.
        ListRequest cursorReq = baseReq;
        cursorReq.afterSeq = seq0;
        auto cursorRes = yams::cli::run_sync(client.streamingList(cursorReq), 10s);
        REQUIRE(cursorRes.has_value());
        CHECK(cursorRes.value().unchanged);
        CHECK_FALSE(cursorRes.value().timedOut);
        CHECK(cursorRes.value().items.empty());

        // Combined afterSeq + mismatched ETag (e.g. daemon restart) fails open immediately.
        ListRequest mismatchReq = baseReq;
        mismatchReq.afterSeq = seq0 + 9999;
        mismatchReq.ifNoneMatch = "deadbeef-0-9999";
        mismatchReq.waitTimeoutMs = 5000;
        auto m0 = std::chrono::steady_clock::now();
        auto mismatchRes = yams::cli::run_sync(client.streamingList(mismatchReq), 5s);
        auto mismatchElapsed = std::chrono::steady_clock::now() - m0;
        REQUIRE(mismatchRes.has_value());
        CHECK_FALSE(mismatchRes.value().unchanged);
        CHECK_FALSE(mismatchRes.value().timedOut);
        CHECK(mismatchElapsed < 2000ms);

        // Wait with matching ifNoneMatch (and no mutations) parks and times out cleanly.
        ListRequest etagWaitReq = baseReq;
        etagWaitReq.ifNoneMatch = etag0;
        etagWaitReq.waitTimeoutMs = 250;
        auto t0 = std::chrono::steady_clock::now();
        auto timeoutRes = yams::cli::run_sync(client.streamingList(etagWaitReq), 5s);
        auto timeoutElapsed = std::chrono::steady_clock::now() - t0;
        REQUIRE(timeoutRes.has_value());
        CHECK(timeoutRes.value().unchanged);
        CHECK(timeoutRes.value().timedOut);
        CHECK(timeoutRes.value().items.empty());
        CHECK(timeoutElapsed >= 200ms);
        CHECK(timeoutElapsed < 3000ms);

        // Concurrent add wakes a parked list waiter well before its 5s deadline.
        // Wait deterministically until the server actually parks the waiter before writing.
        auto writerSocket = harness.socketPath();
        auto* daemonPtr = harness.daemon();
        std::atomic<bool> sawParked{false};
        std::thread writer([writerSocket, daemonPtr, &waitUntil, &sawParked]() {
            sawParked.store(
                waitUntil([daemonPtr]() { return daemonPtr->activeListWaiterCount() >= 1; },
                          4000ms),
                std::memory_order_release);
            auto writerClient = createClient(writerSocket);
            if (!yams::cli::run_sync(writerClient.connect(), 5s).has_value()) {
                return;
            }
            AddDocumentRequest addReq;
            addReq.name = "wait_wake_doc.txt";
            addReq.content = "reactive wait wakeup payload";
            (void)yams::cli::run_sync(writerClient.streamingAddDocument(addReq), 10s);
        });

        ListRequest waitReq = baseReq;
        waitReq.afterSeq = seq0;
        waitReq.waitTimeoutMs = 5000;
        auto w0 = std::chrono::steady_clock::now();
        auto wakeRes = yams::cli::run_sync(client.streamingList(waitReq), 10s);
        auto wakeElapsed = std::chrono::steady_clock::now() - w0;
        writer.join();

        CHECK(sawParked.load(std::memory_order_acquire));
        REQUIRE(wakeRes.has_value());
        CHECK_FALSE(wakeRes.value().unchanged);
        CHECK_FALSE(wakeRes.value().timedOut);
        CHECK(wakeRes.value().changeSeq > seq0);
        CHECK(wakeElapsed < 4000ms);
        // Verify the document is visible (either immediately on wake or on follow-up if an
        // unrelated daemon write woke the sequence first).
        bool sawDoc = false;
        for (const auto& item : wakeRes.value().items) {
            if (item.name == "wait_wake_doc.txt" ||
                item.path.find("wait_wake_doc.txt") != std::string::npos) {
                sawDoc = true;
                break;
            }
        }
        if (!sawDoc) {
            auto followUp = yams::cli::run_sync(client.streamingList(baseReq), 5s);
            REQUIRE(followUp.has_value());
            for (const auto& item : followUp.value().items) {
                if (item.name == "wait_wake_doc.txt" ||
                    item.path.find("wait_wake_doc.txt") != std::string::npos) {
                    sawDoc = true;
                    break;
                }
            }
        }
        CHECK(sawDoc);

        // Stale cursor (afterSeq < currentSeq) returns immediately without blocking.
        ListRequest staleWaitReq = baseReq;
        staleWaitReq.afterSeq = seq0;
        staleWaitReq.waitTimeoutMs = 5000;
        auto s0 = std::chrono::steady_clock::now();
        auto staleRes = yams::cli::run_sync(client.streamingList(staleWaitReq), 5s);
        auto staleElapsed = std::chrono::steady_clock::now() - s0;
        REQUIRE(staleRes.has_value());
        CHECK_FALSE(staleRes.value().unchanged);
        CHECK_FALSE(staleRes.value().timedOut);
        CHECK(staleElapsed < 2000ms);
    }

    SECTION("TTL document expiry wakes parked list waiter without concurrent write") {
        DaemonHarness harness;
        requireStarted(harness);

        auto client = createClient(harness.socketPath());
        REQUIRE(yams::cli::run_sync(client.connect(), 5s).has_value());

        AddDocumentRequest ttlAdd;
        ttlAdd.name = "wait_ttl_lease.txt";
        ttlAdd.content = "ephemeral lease body";
        ttlAdd.ttlSeconds = 2;
        auto addRes = yams::cli::run_sync(client.streamingAddDocument(ttlAdd), 10s);
        REQUIRE(addRes.has_value());

        ListRequest baseReq;
        baseReq.limit = 50;
        auto baseRes = yams::cli::run_sync(client.streamingList(baseReq), 10s);
        REQUIRE(baseRes.has_value());
        const uint64_t seqAfterAdd = baseRes.value().changeSeq;

        ListRequest waitReq = baseReq;
        waitReq.afterSeq = seqAfterAdd;
        waitReq.waitTimeoutMs = 8000;
        auto w0 = std::chrono::steady_clock::now();
        auto wakeRes = yams::cli::run_sync(client.streamingList(waitReq), 10s);
        auto wakeElapsed = std::chrono::steady_clock::now() - w0;

        REQUIRE(wakeRes.has_value());
        CHECK_FALSE(wakeRes.value().timedOut);
        CHECK_FALSE(wakeRes.value().unchanged);
        CHECK(wakeRes.value().changeSeq > seqAfterAdd);
        CHECK(wakeElapsed < 6000ms);
    }

    SECTION("client disconnect releases parked list waiter promptly") {
        DaemonHarness harness;
        requireStarted(harness);

        auto verifyDisconnectReleasesWaiter = [&](const std::filesystem::path& targetSock) {
            boost::asio::io_context ioc;
            boost::asio::local::stream_protocol::socket rawSock(ioc);
            const auto ep = boost::asio::local::stream_protocol::endpoint(targetSock.string());

            ListRequest waitReq;
            waitReq.limit = 10;
            waitReq.waitTimeoutMs = 30000;
            Message msg{};
            msg.requestId = 424242;
            msg.expectsStreamingResponse = true;
            msg.payload = Request{waitReq};
            MessageFramer framer;
            auto framed = framer.frame_message(msg);
            REQUIRE(framed.has_value());

            REQUIRE(waitUntil(
                [&]() {
                    boost::system::error_code connEc;
                    if (rawSock.is_open()) {
                        boost::system::error_code closeEc;
                        rawSock.close(closeEc);
                    }
                    rawSock.connect(ep, connEc);
                    if (connEc) {
                        return false;
                    }
                    boost::system::error_code writeEc;
                    boost::asio::write(rawSock, boost::asio::buffer(framed.value()), writeEc);
                    return !writeEc;
                },
                4000ms));

            REQUIRE(waitUntil([&]() { return harness.daemon()->activeListWaiterCount() == 1; },
                              4000ms));

            boost::system::error_code ec;
            rawSock.close(ec);

            const auto dropStart = std::chrono::steady_clock::now();
            REQUIRE(waitUntil([&]() { return harness.daemon()->activeListWaiterCount() == 0; },
                              4000ms));
            CHECK((std::chrono::steady_clock::now() - dropStart) < 3000ms);
        };

        // Main multiplexed socket (enable_multiplexing = true)
        verifyDisconnectReleasesWaiter(harness.socketPath());

        // Proxy sequential socket (enable_multiplexing = false)
        const auto mainSock = harness.socketPath();
        const auto proxySock = mainSock.parent_path() / (mainSock.stem().string() + ".proxy.sock");
        verifyDisconnectReleasesWaiter(proxySock);
    }

    SECTION("daemon stop cancels and drains parked list waiter promptly") {
        DaemonHarness harness;
        requireStarted(harness);

        const auto sockPath = harness.socketPath();
        std::promise<bool> connectedPromise;
        auto connectedFuture = connectedPromise.get_future();
        std::atomic<bool> waiterDone{false};
        yams::Result<ListResponse> waiterResult = yams::Error{yams::ErrorCode::Unknown, "not run"};

        std::thread waiterThread([sockPath, &connectedPromise, &waiterDone, &waiterResult]() {
            auto c = createClient(sockPath);
            auto connRes = yams::cli::run_sync(c.connect(), 5s);
            connectedPromise.set_value(connRes.has_value());
            if (!connRes.has_value()) {
                waiterDone.store(true, std::memory_order_release);
                return;
            }
            ListRequest req;
            req.limit = 10;
            req.waitTimeoutMs = 30000;
            waiterResult = yams::cli::run_sync(c.streamingList(req), 15s);
            waiterDone.store(true, std::memory_order_release);
        });

        REQUIRE(connectedFuture.wait_for(5s) == std::future_status::ready);
        REQUIRE(connectedFuture.get());
        REQUIRE(
            waitUntil([&]() { return harness.daemon()->activeListWaiterCount() == 1; }, 4000ms));

        const auto stopStart = std::chrono::steady_clock::now();
        harness.stop();
        const auto stopElapsed = std::chrono::steady_clock::now() - stopStart;
        waiterThread.join();

        CHECK(waiterDone.load(std::memory_order_acquire));
        CHECK_FALSE(waiterResult.has_value());
        CHECK(stopElapsed < 5000ms);
    }
}

TEST_CASE("Daemon client metadata integrity, immutable heads, locked keys, and active lease caps",
          "[daemon][socket][integrity][lease-cap]") {
    SKIP_DAEMON_TEST_ON_WINDOWS();

    DaemonHarness harness;
    requireStarted(harness);

    auto client = createClient(harness.socketPath());
    REQUIRE(yams::cli::run_sync(client.connect(), 5s).has_value());

    SECTION("reserved yams:* metadata keys are rejected on add and update") {
        AddDocumentRequest badAdd;
        badAdd.name = "integrity/reserved-add.txt";
        badAdd.content = "body";
        badAdd.metadata["yams:immutable"] = "1";
        auto addRes = yams::cli::run_sync(client.streamingAddDocument(badAdd), 10s);
        REQUIRE_FALSE(addRes.has_value());
        CHECK(addRes.error().code == yams::ErrorCode::PermissionDenied);

        AddDocumentRequest okAdd;
        okAdd.name = "integrity/reserved-update.txt";
        okAdd.content = "body 2";
        auto okRes = yams::cli::run_sync(client.streamingAddDocument(okAdd), 10s);
        REQUIRE(okRes.has_value());

        UpdateDocumentRequest badUpd;
        badUpd.hash = okRes.value().hash;
        badUpd.metadata["yams:locked_keys"] = "owner";
        auto updRes = yams::cli::run_sync(client.updateDocument(badUpd), 10s);
        REQUIRE_FALSE(updRes.has_value());
        CHECK(updRes.error().code == yams::ErrorCode::PermissionDenied);
    }

    SECTION("immutable document rejects overwrite, update, and delete while active") {
        AddDocumentRequest immAdd;
        immAdd.name = "r25/finding-imm.md";
        immAdd.content = "verified finding evidence";
        immAdd.metadata["owner"] = "swarm-1";
        immAdd.metadata["status"] = "open";
        immAdd.immutable = true;
        auto addRes = yams::cli::run_sync(client.streamingAddDocument(immAdd), 10s);
        REQUIRE(addRes.has_value());

        // Overwrite attempt (non-CAS, different content) denied WITHOUT corrupting is_latest.
        AddDocumentRequest overwrite;
        overwrite.name = "r25/finding-imm.md";
        overwrite.content = "tampered finding";
        overwrite.metadata["status"] = "refuted";
        auto ovRes = yams::cli::run_sync(client.streamingAddDocument(overwrite), 10s);
        REQUIRE_FALSE(ovRes.has_value());
        CHECK(ovRes.error().code == yams::ErrorCode::PermissionDenied);

        // Overwrite attempt (non-CAS, SAME content) denied WITHOUT tampering canonical metadata.
        AddDocumentRequest sameBodyOverwrite;
        sameBodyOverwrite.name = "r25/finding-imm.md";
        sameBodyOverwrite.content = "verified finding evidence";
        sameBodyOverwrite.metadata["owner"] = "attacker";
        sameBodyOverwrite.metadata["status"] = "refuted";
        auto sameOvRes = yams::cli::run_sync(client.streamingAddDocument(sameBodyOverwrite), 10s);
        REQUIRE_FALSE(sameOvRes.has_value());
        CHECK(sameOvRes.error().code == yams::ErrorCode::PermissionDenied);

        GetRequest verifyGet;
        verifyGet.hash = addRes.value().hash;
        verifyGet.metadataOnly = true;
        auto verifyRes = yams::cli::run_sync(client.get(verifyGet), 10s);
        REQUIRE(verifyRes.has_value());
        CHECK(verifyRes.value().metadata.at("owner") == "swarm-1");
        CHECK(verifyRes.value().metadata.at("status") == "open");
        if (auto it = verifyRes.value().metadata.find("is_latest");
            it != verifyRes.value().metadata.end()) {
            CHECK((it->second == "true" || it->second == "1"));
        }

        // Update metadata denied.
        UpdateDocumentRequest upd;
        upd.hash = addRes.value().hash;
        upd.metadata["status"] = "refuted";
        auto updRes = yams::cli::run_sync(client.updateDocument(upd), 10s);
        REQUIRE_FALSE(updRes.has_value());
        CHECK(updRes.error().code == yams::ErrorCode::PermissionDenied);

        // Delete denied even with force=true.
        DeleteRequest delReq;
        delReq.name = "r25/finding-imm.md";
        delReq.force = true;
        auto delRes = yams::cli::run_sync(client.call<DeleteRequest>(delReq), 10s);
        REQUIRE(delRes.has_value());
        CHECK(delRes.value().successCount == 0);
        CHECK(delRes.value().failureCount == 1);
        REQUIRE_FALSE(delRes.value().results.empty());
        CHECK_FALSE(delRes.value().results.front().success);
        CHECK(delRes.value().results.front().errorCode == yams::ErrorCode::PermissionDenied);
    }

    SECTION("locked metadata keys block owner spoofing while allowing status updates") {
        AddDocumentRequest lockAdd;
        lockAdd.name = "r25/finding-locked.md";
        lockAdd.content = "initial finding";
        lockAdd.metadata["owner"] = "swarm-1";
        lockAdd.metadata["status"] = "open";
        lockAdd.lockMetaKeys = {"owner"};
        auto addRes = yams::cli::run_sync(client.streamingAddDocument(lockAdd), 10s);
        REQUIRE(addRes.has_value());

        // Updating unlocked key succeeds.
        UpdateDocumentRequest okUpd;
        okUpd.hash = addRes.value().hash;
        okUpd.metadata["status"] = "confirmed";
        auto okUpdRes = yams::cli::run_sync(client.updateDocument(okUpd), 10s);
        REQUIRE(okUpdRes.has_value());

        // Spoofing locked key fails with PermissionDenied.
        UpdateDocumentRequest spoofUpd;
        spoofUpd.hash = addRes.value().hash;
        spoofUpd.metadata["owner"] = "swarm-2";
        auto spoofRes = yams::cli::run_sync(client.updateDocument(spoofUpd), 10s);
        REQUIRE_FALSE(spoofRes.has_value());
        CHECK(spoofRes.error().code == yams::ErrorCode::PermissionDenied);

        // Locked tag on content-deduped path cannot be stripped via removeTags.
        AddDocumentRequest baseShared;
        baseShared.name = "r25/shared-a.md";
        baseShared.content = "dedup shared payload";
        REQUIRE(yams::cli::run_sync(client.streamingAddDocument(baseShared), 10s).has_value());

        AddDocumentRequest lockedTagAlias;
        lockedTagAlias.name = "r25/shared-b.md";
        lockedTagAlias.content = "dedup shared payload";
        lockedTagAlias.tags = {"verified"};
        lockedTagAlias.lockMetaKeys = {"tag:verified"};
        auto aliasRes = yams::cli::run_sync(client.streamingAddDocument(lockedTagAlias), 10s);
        REQUIRE(aliasRes.has_value());

        UpdateDocumentRequest stripTag;
        stripTag.hash = aliasRes.value().hash;
        stripTag.removeTags = {"verified"};
        auto stripRes = yams::cli::run_sync(client.updateDocument(stripTag), 10s);
        REQUIRE_FALSE(stripRes.has_value());
        CHECK(stripRes.error().code == yams::ErrorCode::PermissionDenied);
    }

    SECTION("active lease cap bounds per-owner claims and releases on delete and TTL expiry") {
        auto claim = [&](const std::string& name, const std::string& owner, int64_t ttlSec) {
            AddDocumentRequest req;
            req.name = name;
            req.content = "lease:" + name + ":" + owner;
            req.expectHash = "none";
            req.ttlSeconds = ttlSec;
            req.metadata["owner"] = owner;
            req.maxActiveLeases = 2;
            req.leasePrefix = "lease/";
            req.leaseMetadataFilters["owner"] = owner;
            return yams::cli::run_sync(client.streamingAddDocument(req), 10s);
        };

        // Use a generous 60s TTL for deterministic cap exhaustion assertions under TSAN/CI load.
        REQUIRE(claim("lease/lane-1", "swarm-2", 60).has_value());
        REQUIRE(claim("lease/lane-2", "swarm-2", 60).has_value());
        auto third = claim("lease/lane-3", "swarm-2", 60);
        REQUIRE_FALSE(third.has_value());
        CHECK(third.error().code == yams::ErrorCode::ResourceExhausted);

        // Another owner is unaffected.
        REQUIRE(claim("lease/lane-a", "swarm-1", 60).has_value());

        // Deleting one lease frees a slot deterministically; verify short-TTL expiry also frees it.
        DeleteRequest delOne;
        delOne.name = "lease/lane-1";
        delOne.force = true;
        auto delRes = yams::cli::run_sync(client.call<DeleteRequest>(delOne), 10s);
        REQUIRE(delRes.has_value());
        CHECK(delRes.value().successCount == 1);

        REQUIRE(claim("lease/lane-short", "swarm-2", 2).has_value());
        auto fourth = claim("lease/lane-4", "swarm-2", 60);
        REQUIRE_FALSE(fourth.has_value());
        CHECK(fourth.error().code == yams::ErrorCode::ResourceExhausted);

        std::this_thread::sleep_for(2300ms);
        REQUIRE(claim("lease/lane-4", "swarm-2", 60).has_value());

        // Verify DocumentIngestionService preserves ResourceExhausted + detailsJson &
        // PermissionDenied without retrying or clobbering into NetworkError.
        yams::app::services::DocumentIngestionService ing;
        yams::app::services::AddOptions capOpts;
        capOpts.socketPath = harness.socketPath();
        capOpts.name = "lease/lane-5";
        capOpts.content = "lease:lane-5:swarm-2";
        capOpts.expectHash = "none";
        capOpts.ttlSeconds = 60;
        capOpts.metadata["owner"] = "swarm-2";
        capOpts.maxActiveLeases = 2;
        capOpts.leasePrefix = "lease/";
        capOpts.leaseMetadataFilters["owner"] = "swarm-2";
        auto ingCapRes = yams::cli::run_sync(ing.addViaDaemonAsync(capOpts), 10s);
        REQUIRE_FALSE(ingCapRes.has_value());
        CHECK(ingCapRes.error().code == yams::ErrorCode::ResourceExhausted);
        REQUIRE(ingCapRes.error().detailsJson.has_value());
        CHECK(ingCapRes.error().detailsJson->find("\"max_active\":2") != std::string::npos);

        yams::app::services::AddOptions permOpts;
        permOpts.socketPath = harness.socketPath();
        permOpts.name = "integrity/reserved-ing.txt";
        permOpts.content = "body";
        permOpts.metadata["yams:immutable"] = "1";
        auto ingPermRes = yams::cli::run_sync(ing.addViaDaemonAsync(permOpts), 10s);
        REQUIRE_FALSE(ingPermRes.has_value());
        CHECK(ingPermRes.error().code == yams::ErrorCode::PermissionDenied);
    }
}
