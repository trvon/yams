// Socket-free MCP handler unit tests via scripted IClientTransport injection.

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/mcp/mcp_server.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <typeindex>
#include <unordered_map>
#include <vector>

namespace {

using json = nlohmann::json;
using namespace yams;
using namespace yams::daemon;
using namespace yams::mcp;

class NullMcpTransport final : public ITransport {
public:
    void send(const json&) override {}
    MessageResult receive() override {
        return Error{ErrorCode::NotImplemented, "NullMcpTransport"};
    }
    bool isConnected() const override { return false; }
    void close() override {}
    TransportState getState() const override { return TransportState::Disconnected; }
};

class ScriptedDaemonTransport final : public IClientTransport {
public:
    using HandlerFn = std::function<Result<Response>(const Request&)>;

    template <typename ReqT> void on(std::function<Result<Response>(const ReqT&)> fn) {
        std::lock_guard<std::mutex> lock(mu_);
        handlers_[std::type_index(typeid(ReqT))] =
            [fn = std::move(fn)](const Request& req) -> Result<Response> {
            return fn(std::get<ReqT>(req));
        };
    }

    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request request) override {
        co_return dispatch(request);
    }

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request request, const HeaderCallback& onHeader, const ChunkCallback&,
                           const ErrorCallback& onError,
                           const CompleteCallback& onComplete) override {
        auto res = dispatch(request);
        if (!res) {
            if (onError) {
                onError(res.error());
            }
            co_return res.error();
        }
        if (onHeader) {
            onHeader(res.value());
        }
        if (onComplete) {
            onComplete();
        }
        co_return Result<void>();
    }

    std::vector<Request> recorded() const {
        std::lock_guard<std::mutex> lock(mu_);
        return recorded_;
    }

    template <typename ReqT> std::vector<ReqT> recordedOf() const {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<ReqT> out;
        for (const auto& r : recorded_) {
            if (std::holds_alternative<ReqT>(r)) {
                out.push_back(std::get<ReqT>(r));
            }
        }
        return out;
    }

private:
    Result<Response> dispatch(const Request& req) {
        HandlerFn handler;
        {
            std::lock_guard<std::mutex> lock(mu_);
            recorded_.push_back(req);
            auto idx = std::visit(
                [](const auto& concrete) { return std::type_index(typeid(concrete)); }, req);
            auto it = handlers_.find(idx);
            if (it != handlers_.end()) {
                handler = it->second;
            }
        }
        if (!handler) {
            return Error{ErrorCode::NotImplemented, "Unscripted daemon request"};
        }
        return handler(req);
    }

    mutable std::mutex mu_;
    std::unordered_map<std::type_index, HandlerFn> handlers_;
    std::vector<Request> recorded_;
};

struct TestHarness {
    std::shared_ptr<ScriptedDaemonTransport> transport;
    std::shared_ptr<MCPServer> server;

    TestHarness() : transport(std::make_shared<ScriptedDaemonTransport>()) {
        server = std::make_shared<MCPServer>(std::make_unique<NullMcpTransport>());
        ClientConfig cfg;
        cfg.transport = transport;
        cfg.socketPath = "/tmp/yams-mcp-unit-test-no-socket.sock";
        cfg.autoStart = false;
        cfg.requestTimeout = std::chrono::milliseconds(2000);
        server->testConfigureDaemonClient(cfg);
    }

    json callTool(const std::string& name, const json& args = json::object()) {
        return server->callToolPublic(name, args);
    }

    json callQueryStep(const std::string& op, const json& params = json::object()) {
        return callTool("query",
                        json{{"steps", json::array({json{{"op", op}, {"params", params}}})}});
    }

    json callExecuteOp(const std::string& op, const json& params = json::object()) {
        return callTool("execute",
                        json{{"operations", json::array({json{{"op", op}, {"params", params}}})}});
    }

    json callJsonRpcTool(const std::string& name, const json& args, int id = 1) {
        json req = {{"jsonrpc", "2.0"},
                    {"id", id},
                    {"method", "tools/call"},
                    {"params", {{"name", name}, {"arguments", args}}}};
        auto res = server->processMessage(req);
        REQUIRE(res.has_value());
        return res.value();
    }

    template <typename Awaitable> auto runAwaitable(Awaitable aw) {
        auto fut = boost::asio::co_spawn(yams::daemon::GlobalIOContext::global_executor(),
                                         std::move(aw), boost::asio::use_future);
        return fut.get();
    }
};

json extractData(const json& toolResult) {
    if (toolResult.contains("structuredContent") &&
        toolResult["structuredContent"].contains("data")) {
        return toolResult["structuredContent"]["data"];
    }
    if (toolResult.contains("content") && toolResult["content"].is_array() &&
        !toolResult["content"].empty() && toolResult["content"][0].contains("text")) {
        try {
            return json::parse(toolResult["content"][0]["text"].get<std::string>());
        } catch (...) {
            return json{{"text", toolResult["content"][0]["text"]}};
        }
    }
    return json::object();
}

bool isQueryStepError(const json& toolResult) {
    if (toolResult.contains("error") || toolResult.value("isError", false)) {
        return true;
    }
    auto data = extractData(toolResult);
    return data.is_object() && data.contains("error") && data["error"].is_string() &&
           !data["error"].get_ref<const std::string&>().empty();
}

bool isExecuteOpError(const json& toolResult) {
    if (toolResult.contains("error") || toolResult.value("isError", false)) {
        return true;
    }
    auto data = extractData(toolResult);
    if (!data.is_object()) {
        return false;
    }
    if (data.value("failed", 0) > 0) {
        return true;
    }
    if (data.contains("results") && data["results"].is_array() && !data["results"].empty()) {
        return !data["results"][0].value("success", true);
    }
    return false;
}

json firstExecuteData(const json& toolResult) {
    auto data = extractData(toolResult);
    REQUIRE(data.contains("results"));
    REQUIRE(data["results"].is_array());
    REQUIRE_FALSE(data["results"].empty());
    return data["results"][0]["data"];
}

} // namespace

TEST_CASE("MCP transport: search happy paths, filters, empty, and daemon error",
          "[mcp][transport][search]") {
    TestHarness h;

    h.transport->on<SearchRequest>([](const SearchRequest& req) -> Result<Response> {
        SearchResponse resp;
        if (req.query == "empty_query") {
            resp.totalCount = 0;
            return Response{std::move(resp)};
        }
        if (req.query == "boom") {
            return Error{ErrorCode::InternalError, "search backend failed"};
        }
        SearchResult r;
        r.id = "1";
        r.path = "src/mcp/mcp_code_mode.cpp";
        r.title = "mcp_code_mode.cpp";
        r.score = 0.91;
        r.snippet = "describeOp implementation";
        r.metadata["hash"] = "aaaa1111bbbb2222cccc3333dddd4444eeee5555ffff66660000111122223333";
        resp.results.push_back(std::move(r));
        resp.totalCount = 1;
        return Response{std::move(resp)};
    });

    SECTION("hybrid search with limit and filters") {
        auto res = h.callQueryStep("search", json{{"query", "describeOp"},
                                                  {"type", "hybrid"},
                                                  {"limit", 5},
                                                  {"path_pattern", "src/mcp/*"},
                                                  {"tags", json::array({"mcp", "core"})}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        REQUIRE(data["total"].get<size_t>() == 1);
        REQUIRE(data["results"].size() == 1);
        CHECK(data["results"][0]["path"] == "src/mcp/mcp_code_mode.cpp");

        auto sent = h.transport->recordedOf<SearchRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].query == "describeOp");
        CHECK(sent[0].searchType == "hybrid");
        CHECK(sent[0].limit == 5);
        CHECK(sent[0].pathPattern == "src/mcp/*");
        CHECK(sent[0].tags == std::vector<std::string>{"mcp", "core"});
    }

    SECTION("keyword and semantic search types propagate") {
        auto kw = h.callQueryStep("search", json{{"query", "foo"}, {"type", "keyword"}});
        REQUIRE_FALSE(isQueryStepError(kw));
        auto sem = h.callQueryStep("search", json{{"query", "bar"}, {"type", "semantic"}});
        REQUIRE_FALSE(isQueryStepError(sem));

        auto sent = h.transport->recordedOf<SearchRequest>();
        REQUIRE(sent.size() == 2);
        CHECK(sent[0].searchType == "keyword");
        CHECK(sent[1].searchType == "semantic");
    }

    SECTION("empty results") {
        auto res = h.callQueryStep("search", json{{"query", "empty_query"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["total"].get<size_t>() == 0);
        CHECK(data["results"].empty());
    }

    SECTION("daemon error propagates as step error") {
        auto res = h.callQueryStep("search", json{{"query", "boom"}});
        CHECK(isQueryStepError(res));
    }
}

TEST_CASE("MCP transport: grep happy path, options, and daemon error", "[mcp][transport][grep]") {
    TestHarness h;

    h.transport->on<GrepRequest>([](const GrepRequest& req) -> Result<Response> {
        if (req.pattern == "FAIL_REGEX") {
            return Error{ErrorCode::InvalidArgument, "bad regex"};
        }
        GrepResponse resp;
        GrepMatch m;
        m.file = "src/mcp/mcp_code_mode.cpp";
        m.lineNumber = 246;
        m.line = "json MCPServer::describeOp(const std::string& target) const {";
        m.contextBefore = {"// Describe a single operation"};
        m.contextAfter = {"    struct OpMeta {"};
        m.hash = "deadbeef";
        resp.matches.push_back(std::move(m));
        resp.totalMatches = 1;
        resp.filesSearched = 4;
        return Response{std::move(resp)};
    });

    SECTION("grep forwards pattern, paths, include_patterns, context, max_count") {
        auto res = h.callQueryStep("grep", json{{"pattern", "describeOp"},
                                                {"paths", json::array({"src/mcp"})},
                                                {"include_patterns", json::array({"*.cpp"})},
                                                {"context", 1},
                                                {"max_count", 10},
                                                {"line_numbers", true}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["match_count"].get<uint64_t>() == 1);
        CHECK(data["file_count"].get<uint64_t>() == 4);

        auto sent = h.transport->recordedOf<GrepRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].pattern == "describeOp");
        CHECK(std::find(sent[0].paths.begin(), sent[0].paths.end(), "src/mcp") !=
              sent[0].paths.end());
        CHECK(sent[0].includePatterns == std::vector<std::string>{"*.cpp"});
        CHECK(sent[0].contextLines == 1);
        CHECK(sent[0].maxMatches == 10);
    }

    SECTION("grep daemon error") {
        auto res = h.callQueryStep("grep", json{{"pattern", "FAIL_REGEX"}});
        CHECK(isQueryStepError(res));
    }
}

TEST_CASE("MCP transport: get by hash, name, version validation, truncation, and not found",
          "[mcp][transport][get]") {
    TestHarness h;

    h.transport->on<GetRequest>([](const GetRequest& req) -> Result<Response> {
        if (req.name == "missing.txt" || req.hash == "missinghash") {
            return Error{ErrorCode::NotFound, "document not found"};
        }
        GetResponse resp;
        resp.hash = req.hash.empty() ? "abc123def456" : req.hash;
        resp.name = req.name.empty() ? "doc.txt" : req.name;
        resp.path = "/docs/" + resp.name;
        resp.fileName = resp.name;
        resp.mimeType = "text/plain";
        resp.hasContent = !req.metadataOnly;
        if (req.name == "huge.txt") {
            resp.content = std::string(120 * 1024, 'x');
            resp.size = resp.content.size();
        } else if (req.version > 0) {
            resp.content = "version-" + std::to_string(req.version);
            resp.size = resp.content.size();
        } else {
            resp.content = "hello world";
            resp.size = resp.content.size();
        }
        return Response{std::move(resp)};
    });

    SECTION("get by hash") {
        auto res = h.callQueryStep("get", json{{"hash", "deadbeef01"}, {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["hash"] == "deadbeef01");
        CHECK(data["content"] == "hello world");
    }

    SECTION("get by name") {
        auto res = h.callQueryStep("get", json{{"name", "readme.md"}, {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["name"] == "readme.md");
        CHECK(data["content"] == "hello world");
    }

    SECTION("get by name with version >= 1") {
        auto res = h.callQueryStep(
            "get", json{{"name", "notes.md"}, {"version", 2}, {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["content"] == "version-2");

        auto sent = h.transport->recordedOf<GetRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].version == 2);
        CHECK(sent[0].byName);
    }

    SECTION("get rejects invalid version <= 0") {
        auto res = h.callQueryStep("get", json{{"name", "notes.md"}, {"version", 0}});
        CHECK(isQueryStepError(res));
        CHECK(h.transport->recordedOf<GetRequest>().empty());
    }

    SECTION("get rejects hash combined with version") {
        auto res = h.callQueryStep("get", json{{"hash", "deadbeef"}, {"version", 1}});
        CHECK(isQueryStepError(res));
        CHECK(h.transport->recordedOf<GetRequest>().empty());
    }

    SECTION("get truncates oversized content at byte cap") {
        auto res = h.callQueryStep("get", json{{"name", "huge.txt"}, {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["content"].get<std::string>().size() < 120 * 1024);
    }

    SECTION("get not found error") {
        auto res = h.callQueryStep("get", json{{"name", "missing.txt"}, {"use_session", false}});
        CHECK(isQueryStepError(res));
    }
}

TEST_CASE("MCP transport: list defaults, sorting, pagination, type filters, and error",
          "[mcp][transport][list]") {
    TestHarness h;

    h.transport->on<ListRequest>([](const ListRequest& req) -> Result<Response> {
        if (req.namePattern == "ERR*") {
            return Error{ErrorCode::DatabaseError, "list query failed"};
        }
        ListResponse resp;
        ListEntry e1;
        e1.hash = "h1";
        e1.name = "a.cpp";
        e1.path = "src/a.cpp";
        e1.size = 42;
        e1.mimeType = "text/x-c++";
        e1.fileType = "code";
        resp.items.push_back(std::move(e1));
        resp.totalCount = 1;
        return Response{std::move(resp)};
    });

    SECTION("default list") {
        auto res = h.callQueryStep("list", json{{"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        REQUIRE(data["documents"].size() == 1);
        CHECK(data["documents"][0]["name"] == "a.cpp");
    }

    SECTION("sort_by, sort_order, pagination, type/extension/binary/text filters") {
        auto res = h.callQueryStep("list", json{{"sort_by", "size"},
                                                {"sort_order", "asc"},
                                                {"offset", 10},
                                                {"limit", 25},
                                                {"type", "code"},
                                                {"extension", ".cpp"},
                                                {"text", true},
                                                {"binary", false},
                                                {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));

        auto sent = h.transport->recordedOf<ListRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].sortBy == "size");
        CHECK(sent[0].reverse);
        CHECK(sent[0].offset == 10);
        CHECK(sent[0].limit == 25);
        CHECK(sent[0].fileType == "code");
        CHECK(sent[0].extensions == ".cpp");
        CHECK(sent[0].textOnly);
        CHECK_FALSE(sent[0].binaryOnly);
    }

    SECTION("list daemon error") {
        auto res = h.callQueryStep("list", json{{"pattern", "ERR*"}, {"use_session", false}});
        CHECK(isQueryStepError(res));
    }
}

TEST_CASE("MCP transport: add inline content, file path, tags/metadata, and error",
          "[mcp][transport][add]") {
    TestHarness h;

    h.transport->on<AddDocumentRequest>([](const AddDocumentRequest& req) -> Result<Response> {
        if (req.name == "fail.txt") {
            return Error{ErrorCode::InvalidArgument, "invalid document payload"};
        }
        AddDocumentResponse resp;
        resp.hash = "1122334455667788";
        resp.path = req.path.empty() ? req.name : req.path;
        resp.size = req.content.empty() ? 12 : req.content.size();
        resp.documentsAdded = 1;
        resp.message = "Stored";
        return Response{std::move(resp)};
    });

    h.transport->on<GetRequest>([](const GetRequest& req) -> Result<Response> {
        GetResponse resp;
        resp.hash = req.hash.empty() ? "1122334455667788" : req.hash;
        resp.name = req.name;
        return Response{std::move(resp)};
    });

    SECTION("inline content with tags and metadata") {
        auto res = h.callExecuteOp("add", json{{"content", "inline payload"},
                                               {"name", "note.md"},
                                               {"tags", json::array({"alpha", "beta"})},
                                               {"metadata", {{"owner", "mcp"}}}});
        REQUIRE_FALSE(isExecuteOpError(res));

        auto sent = h.transport->recordedOf<AddDocumentRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].name == "note.md");
        CHECK(sent[0].content == "inline payload");
        CHECK(std::find(sent[0].tags.begin(), sent[0].tags.end(), "alpha") != sent[0].tags.end());
        CHECK(std::find(sent[0].tags.begin(), sent[0].tags.end(), "beta") != sent[0].tags.end());
        CHECK(sent[0].metadata.at("owner") == "mcp");
    }

    SECTION("add by local file path") {
        auto tmpFile =
            std::filesystem::temp_directory_path() / "yams_mcp_transport_test_add_file.txt";
        {
            std::ofstream ofs(tmpFile);
            ofs << "file content";
        }
        auto canonicalTmp = std::filesystem::weakly_canonical(tmpFile);
        auto res = h.callExecuteOp("add", json{{"path", tmpFile.string()}});
        std::error_code ec;
        std::filesystem::remove(tmpFile, ec);

        REQUIRE_FALSE(isExecuteOpError(res));
        auto sent = h.transport->recordedOf<AddDocumentRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(std::filesystem::weakly_canonical(sent[0].path) == canonicalTmp);
    }

    SECTION("add daemon error") {
        auto res = h.callExecuteOp("add", json{{"content", "x"}, {"name", "fail.txt"}});
        CHECK(isExecuteOpError(res));
    }
}

TEST_CASE("MCP transport: update by hash/name, tags/metadata, and error",
          "[mcp][transport][update]") {
    TestHarness h;

    h.transport->on<UpdateDocumentRequest>(
        [](const UpdateDocumentRequest& req) -> Result<Response> {
            if (req.hash == "badhash") {
                return Error{ErrorCode::NotFound, "no such doc"};
            }
            UpdateDocumentResponse resp;
            resp.hash = req.hash.empty() ? "resolvedhash123" : req.hash;
            resp.metadataUpdated = !req.metadata.empty();
            resp.tagsUpdated = !req.addTags.empty() || !req.removeTags.empty();
            resp.updatesApplied = 1;
            return Response{std::move(resp)};
        });

    h.transport->on<GetRequest>([](const GetRequest& req) -> Result<Response> {
        GetResponse resp;
        resp.hash = "resolvedhash123";
        resp.name = req.name.empty() ? "doc.md" : req.name;
        resp.path = "docs/" + resp.name;
        resp.fileName = resp.name;
        return Response{std::move(resp)};
    });

    h.transport->on<ListRequest>([](const ListRequest&) -> Result<Response> {
        ListResponse resp;
        ListEntry e;
        e.hash = "resolvedhash123";
        e.name = "doc.md";
        e.path = "docs/doc.md";
        e.tags = {"reviewed"};
        resp.items.push_back(std::move(e));
        resp.totalCount = 1;
        return Response{std::move(resp)};
    });

    SECTION("update by hash with metadata and tags") {
        auto res = h.callExecuteOp("update", json{{"hash", "h123"},
                                                  {"metadata", {{"status", "ready"}}},
                                                  {"tags", json::array({"reviewed"})}});
        REQUIRE_FALSE(isExecuteOpError(res));

        auto sent = h.transport->recordedOf<UpdateDocumentRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].hash == "h123");
        CHECK(sent[0].metadata.at("status") == "ready");
        CHECK(sent[0].addTags == std::vector<std::string>{"reviewed"});
    }

    SECTION("update by name resolves hash and updates") {
        auto res = h.callExecuteOp(
            "update", json{{"name", "doc.md"}, {"metadata", {{"k", "v"}}}, {"use_session", false}});
        REQUIRE_FALSE(isExecuteOpError(res));
        auto sent = h.transport->recordedOf<UpdateDocumentRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].hash == "resolvedhash123");
        CHECK(sent[0].metadata.at("k") == "v");
    }

    SECTION("update daemon error") {
        auto res = h.callExecuteOp("update", json{{"hash", "badhash"}, {"metadata", {{"k", "v"}}}});
        CHECK(isExecuteOpError(res));
    }
}

TEST_CASE("MCP transport: delete_by_name, restore, list_collections, and list_snapshots",
          "[mcp][transport][write]") {
    TestHarness h;

    h.transport->on<DeleteRequest>([](const DeleteRequest& req) -> Result<Response> {
        if (req.name == "protected.txt") {
            return Error{ErrorCode::PermissionDenied, "cannot delete"};
        }
        DeleteResponse resp;
        resp.dryRun = req.dryRun;
        resp.successCount = 1;
        DeleteResponse::DeleteResult item;
        item.name = req.name;
        item.hash = "h_del";
        item.success = true;
        resp.results.push_back(std::move(item));
        return Response{std::move(resp)};
    });

    h.transport->on<MetadataValueCountsRequest>(
        [](const MetadataValueCountsRequest&) -> Result<Response> {
            MetadataValueCountsResponse resp;
            resp.valueCounts["collection"] = {{"docs", 5}, {"notes", 2}};
            return Response{std::move(resp)};
        });

    h.transport->on<ListSnapshotsRequest>([](const ListSnapshotsRequest&) -> Result<Response> {
        ListSnapshotsResponse resp;
        SnapshotInfo s;
        s.id = "snap-001";
        s.label = "release-v1";
        s.createdAt = "2026-01-01T00:00:00Z";
        s.documentCount = 3;
        resp.snapshots.push_back(std::move(s));
        resp.totalCount = 1;
        return Response{std::move(resp)};
    });

    h.transport->on<RestoreSnapshotRequest>(
        [](const RestoreSnapshotRequest& req) -> Result<Response> {
            if (req.snapshotId == "snap-fail") {
                return Error{ErrorCode::NotFound, "snapshot not found"};
            }
            RestoreSnapshotResponse resp;
            resp.filesRestored = 2;
            resp.dryRun = req.dryRun;
            RestoredFile f1;
            f1.path = req.outputDirectory + "/a.txt";
            resp.files.push_back(std::move(f1));
            return Response{std::move(resp)};
        });

    SECTION("delete_by_name happy path and error") {
        auto ok = h.callExecuteOp("delete", json{{"name", "old.txt"}, {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(ok));

        auto err = h.callExecuteOp("delete", json{{"name", "protected.txt"}});
        CHECK(isExecuteOpError(err));
    }

    SECTION("list_collections") {
        auto res = h.callQueryStep("list_collections");
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        REQUIRE(data["collections"].size() == 2);
    }

    SECTION("list_snapshots") {
        auto res = h.callQueryStep("list_snapshots");
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        REQUIRE(data["snapshots"].size() == 1);
        CHECK(data["snapshots"][0]["id"] == "snap-001");
        CHECK(data["snapshots"][0]["label"] == "release-v1");
    }

    SECTION("restore by snapshot_id, by snapshot_label, and invalid args") {
        auto byId = h.callExecuteOp(
            "restore",
            json{{"snapshot_id", "snap-001"}, {"output_directory", "/tmp/out"}, {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(byId));

        auto byLabel = h.callExecuteOp("restore", json{{"snapshot_label", "release-v1"},
                                                       {"output_directory", "/tmp/out"},
                                                       {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(byLabel));

        auto badLabel = h.callExecuteOp(
            "restore", json{{"snapshot_label", "unknown-label"}, {"output_directory", "/tmp/out"}});
        CHECK(isExecuteOpError(badLabel));

        auto missing = h.callExecuteOp("restore", json{{"output_directory", "/tmp/out"}});
        CHECK(isExecuteOpError(missing));
    }
}

TEST_CASE("MCP transport: status, stats, and doctor", "[mcp][transport][ops]") {
    TestHarness h;

    bool statusFails = false;
    bool daemonReady = true;

    h.transport->on<StatusRequest>([&](const StatusRequest&) -> Result<Response> {
        if (statusFails) {
            return Error{ErrorCode::NetworkError, "daemon unreachable"};
        }
        StatusResponse resp;
        resp.running = true;
        resp.ready = daemonReady;
        resp.overallStatus = daemonReady ? "ready" : "initializing";
        resp.lifecycleState = daemonReady ? "ready" : "initializing";
        resp.version = "0.24.0-test";
        resp.uptimeSeconds = 42;
        resp.readinessStates["search_engine"] = daemonReady;
        resp.readinessStates["vector_embeddings_available"] = daemonReady;
        return Response{std::move(resp)};
    });

    h.transport->on<GetStatsRequest>([](const GetStatsRequest&) -> Result<Response> {
        GetStatsResponse resp;
        resp.totalDocuments = 17;
        resp.totalSize = 4096;
        resp.indexedDocuments = 17;
        resp.documentsByType["text"] = 10;
        resp.documentsByType["code"] = 7;
        return Response{std::move(resp)};
    });

    SECTION("status happy path and error") {
        auto ok = h.callQueryStep("status", json{{"detailed", true}});
        REQUIRE_FALSE(isQueryStepError(ok));
        auto data = extractData(ok);
        CHECK(data["running"] == true);
        CHECK(data["ready"] == true);
        CHECK(data["overallStatus"] == "ready");

        statusFails = true;
        auto err = h.callQueryStep("status");
        CHECK(isQueryStepError(err));
    }

    SECTION("stats via direct handler") {
        MCPStatsRequest req;
        req.fileTypes = true;
        auto res = h.runAwaitable(h.server->testHandleGetStats(req));
        REQUIRE(res.has_value());
        CHECK(res.value().totalObjects == 17);
        CHECK(res.value().totalBytes == 4096);
    }

    SECTION("doctor healthy and degraded diagnostics") {
        auto healthy = h.callTool("doctor", json{{"verbose", true}});
        REQUIRE_FALSE(healthy.value("isError", false));
        auto data = extractData(healthy);
        CHECK(data["details"]["overallStatus"] == "ready");

        daemonReady = false;
        auto degraded = h.callTool("doctor", json{{"verbose", true}});
        REQUIRE_FALSE(degraded.value("isError", false));
        auto degData = extractData(degraded);
        CHECK(degData["details"]["overallStatus"] == "initializing");
        REQUIRE(degData["issues"].is_array());
        CHECK_FALSE(degData["issues"].empty());
    }
}

TEST_CASE("MCP transport: graph query, graph_ingest, and graph_remove", "[mcp][transport][graph]") {
    TestHarness h;

    h.transport->on<GraphQueryRequest>([](const GraphQueryRequest& req) -> Result<Response> {
        if (req.nodeKey == "broken") {
            return Error{ErrorCode::InternalError, "kg query failed"};
        }
        GraphQueryResponse resp;
        resp.originNode.nodeId = 1;
        resp.originNode.nodeKey = req.nodeKey.empty() ? "doc:h1" : req.nodeKey;
        resp.originNode.label = "Origin";
        resp.originNode.type = "document";

        GraphNode neighbor;
        neighbor.nodeId = 2;
        neighbor.nodeKey = "doc:h2";
        neighbor.label = "Neighbor";
        neighbor.type = "document";
        neighbor.distance = 1;
        resp.connectedNodes.push_back(std::move(neighbor));

        GraphEdge edge;
        edge.edgeId = 10;
        edge.srcNodeId = 1;
        edge.dstNodeId = 2;
        edge.relation = "semantic_neighbor";
        edge.weight = 0.85f;
        resp.edges.push_back(std::move(edge));

        resp.totalNodesFound = 2;
        resp.totalEdgesTraversed = 1;
        resp.maxDepthReached = 1;
        resp.kgAvailable = true;
        return Response{std::move(resp)};
    });

    h.transport->on<KgIngestRequest>([](const KgIngestRequest& req) -> Result<Response> {
        KgIngestResponse resp;
        resp.nodesInserted = req.nodes.size();
        resp.edgesInserted = req.edges.size();
        resp.success = true;
        if (req.ns == "strict_unresolved") {
            decltype(resp.unresolvedEdges)::value_type u;
            u.srcNodeKey = "a";
            u.dstNodeKey = "missing";
            u.relation = "links_to";
            u.dstMissing = true;
            resp.unresolvedEdges.push_back(std::move(u));
        }
        return Response{std::move(resp)};
    });

    h.transport->on<KgRemoveRequest>([](const KgRemoveRequest& req) -> Result<Response> {
        KgRemoveResponse resp;
        resp.dryRun = req.dryRun;
        if (req.ns == "has_foreign" && !req.includeForeignEdges) {
            resp.refused = true;
            resp.foreignEdgesRemoved = 3;
            return Response{std::move(resp)};
        }
        resp.nodesRemoved = 2;
        resp.edgesRemoved = 4;
        return Response{std::move(resp)};
    });

    SECTION("graph query happy path and error") {
        auto ok = h.callQueryStep("graph", json{{"node_key", "doc:h1"}, {"depth", 2}});
        REQUIRE_FALSE(isQueryStepError(ok));
        auto data = extractData(ok);
        CHECK(data["total_nodes_found"].get<uint64_t>() == 2);
        CHECK(data["total_edges_traversed"].get<uint64_t>() == 1);

        auto sent = h.transport->recordedOf<GraphQueryRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].nodeKey == "doc:h1");
        CHECK(sent[0].maxDepth == 2);

        auto err = h.callQueryStep("graph", json{{"node_key", "broken"}});
        CHECK(isQueryStepError(err));
    }

    SECTION("graph_ingest happy path and strict mode failure") {
        auto ok = h.callExecuteOp(
            "graph_ingest",
            json{
                {"ns", "myns"},
                {"nodes", json::array({{{"node_key", "n1"}, {"type", "entity"}, {"label", "N1"}}})},
                {"edges", json::array()}});
        REQUIRE_FALSE(isExecuteOpError(ok));

        auto sent = h.transport->recordedOf<KgIngestRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].ns == "myns");

        auto strictRes = h.callExecuteOp(
            "graph_ingest",
            json{{"ns", "strict_unresolved"},
                 {"strict", true},
                 {"nodes", json::array({{{"node_key", "a"}, {"type", "entity"}}})}});
        auto stepData = firstExecuteData(strictRes);
        CHECK(stepData["success"] == false);
    }

    SECTION("graph_remove happy path, missing ns fail-closed, and refused foreign edges") {
        auto ok = h.callExecuteOp("graph_remove", json{{"ns", "myns"}, {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(ok));

        auto missingNs = h.callExecuteOp("graph_remove", json{{"relation", "links_to"}});
        CHECK(isExecuteOpError(missingNs));

        auto refused = h.callExecuteOp("graph_remove", json{{"ns", "has_foreign"}});
        auto refData = firstExecuteData(refused);
        CHECK(refData["refused"] == true);
        CHECK(refData["success"] == false);
    }
}

TEST_CASE("MCP transport: download_jobs list, status, cancel, and error",
          "[mcp][transport][download_jobs]") {
    TestHarness h;

    h.transport->on<ListDownloadJobsRequest>(
        [](const ListDownloadJobsRequest&) -> Result<Response> {
            ListDownloadJobsResponse resp;
            DownloadResponse job;
            job.jobId = "job-1";
            job.state = "running";
            job.url = "https://example.com/file.bin";
            resp.jobs.push_back(std::move(job));
            return Response{std::move(resp)};
        });

    h.transport->on<DownloadStatusRequest>(
        [](const DownloadStatusRequest& req) -> Result<Response> {
            if (req.jobId == "missing") {
                return Error{ErrorCode::NotFound, "job not found"};
            }
            DownloadResponse job;
            job.jobId = req.jobId;
            job.state = "completed";
            job.success = true;
            job.hash = "dlhash";
            return Response{std::move(job)};
        });

    h.transport->on<CancelDownloadJobRequest>(
        [](const CancelDownloadJobRequest& req) -> Result<Response> {
            DownloadResponse job;
            job.jobId = req.jobId;
            job.state = "canceled";
            job.success = false;
            return Response{std::move(job)};
        });

    SECTION("list, status, cancel happy paths and status error") {
        auto listed = h.callExecuteOp("download_jobs", json{{"action", "list"}});
        REQUIRE_FALSE(isExecuteOpError(listed));
        auto listedData = firstExecuteData(listed);
        REQUIRE(listedData["jobs"].size() == 1);
        CHECK(listedData["jobs"][0]["job_id"] == "job-1");

        auto status =
            h.callExecuteOp("download_jobs", json{{"action", "status"}, {"job_id", "job-1"}});
        REQUIRE_FALSE(isExecuteOpError(status));
        auto statusData = firstExecuteData(status);
        CHECK(statusData["job"]["state"] == "completed");

        auto canceled =
            h.callExecuteOp("download_jobs", json{{"action", "cancel"}, {"job_id", "job-1"}});
        REQUIRE_FALSE(isExecuteOpError(canceled));
        auto cancelData = firstExecuteData(canceled);
        CHECK(cancelData["job"]["state"] == "canceled");

        auto err =
            h.callExecuteOp("download_jobs", json{{"action", "status"}, {"job_id", "missing"}});
        CHECK(isExecuteOpError(err));
    }
}

TEST_CASE("MCP code-mode: describeOp schema parity and $prev multi-step pipeline",
          "[mcp][transport][codemode]") {
    TestHarness h;

    SECTION("describeOp derives schemas directly from internalRegistry_ with zero drift") {
        auto getDesc = h.server->testDescribeOp("get");
        REQUIRE(getDesc["paramsSchema"]["properties"].contains("version"));

        auto listDesc = h.server->testDescribeOp("list");
        const auto& listProps = listDesc["paramsSchema"]["properties"];
        CHECK(listProps.contains("sort_by"));
        CHECK(listProps.contains("sort_order"));
        CHECK(listProps.contains("type"));
        CHECK(listProps.contains("mime"));
        CHECK(listProps.contains("extension"));
        CHECK(listProps.contains("binary"));
        CHECK(listProps.contains("text"));
        CHECK(listProps.contains("use_session"));
        CHECK(listProps.contains("session"));

        auto ingestDesc = h.server->testDescribeOp("graph_ingest");
        const auto& ingestProps = ingestDesc["paramsSchema"]["properties"];
        CHECK(ingestProps.contains("ns"));
        CHECK(ingestProps.contains("strict"));
        CHECK(ingestProps.contains("nodes"));
        CHECK(ingestProps.contains("edges"));

        auto updateDesc = h.server->testDescribeOp("update");
        const auto& updateProps = updateDesc["paramsSchema"]["properties"];
        CHECK(updateProps.contains("path"));
        CHECK(updateProps.contains("names"));
        CHECK(updateProps.contains("latest"));
        CHECK(updateProps.contains("oldest"));

        // Verify query tool schema enum exposes suggest_context and semantic_dedupe
        auto tools = h.server->testListTools();
        bool foundQuery = false;
        for (const auto& t : tools["tools"]) {
            if (t["name"] == "query") {
                foundQuery = true;
                const auto& opEnum =
                    t["inputSchema"]["properties"]["steps"]["items"]["properties"]["op"]["enum"];
                bool hasSuggest = false;
                bool hasDedupe = false;
                for (const auto& v : opEnum) {
                    if (v == "suggest_context")
                        hasSuggest = true;
                    if (v == "semantic_dedupe")
                        hasDedupe = true;
                }
                CHECK(hasSuggest);
                CHECK(hasDedupe);
            }
        }
        CHECK(foundQuery);
    }

    SECTION("multi-step $prev pipeline: search -> get via JSON-RPC tools/call") {
        const std::string expectedHash =
            "9999888877776666555544443333222211110000aaaabbbbccccddddeeeeffff";

        h.transport->on<SearchRequest>([&](const SearchRequest&) -> Result<Response> {
            SearchResponse resp;
            SearchResult r;
            r.id = "1";
            r.path = "docs/architecture.md";
            r.title = "architecture.md";
            r.score = 0.99;
            r.snippet = "YAMS architecture";
            r.metadata["hash"] = expectedHash;
            resp.results.push_back(std::move(r));
            resp.totalCount = 1;
            return Response{std::move(resp)};
        });

        h.transport->on<GetRequest>([&](const GetRequest& req) -> Result<Response> {
            GetResponse resp;
            resp.hash = req.hash;
            resp.name = "architecture.md";
            resp.path = "docs/architecture.md";
            resp.mimeType = "text/markdown";
            resp.hasContent = true;
            resp.content = "# Architecture\nFull content resolved via $prev";
            resp.size = resp.content.size();
            return Response{std::move(resp)};
        });

        json pipelineArgs = {
            {"steps",
             json::array(
                 {json{{"op", "search"}, {"params", {{"query", "architecture"}}}},
                  json{{"op", "get"},
                       {"params", {{"hash", "$prev.results[0].hash"}, {"use_session", false}}}}})}};

        auto rpcResp = h.callJsonRpcTool("query", pipelineArgs, 42);
        REQUIRE(rpcResp.contains("result"));
        REQUIRE_FALSE(rpcResp["result"].value("isError", false));

        auto getRequests = h.transport->recordedOf<GetRequest>();
        REQUIRE(getRequests.size() == 1);
        CHECK(getRequests[0].hash == expectedHash);

        auto data = extractData(rpcResp["result"]);
        REQUIRE(data.contains("steps"));
        REQUIRE(data["steps"].size() == 2);
        CHECK(data["steps"][1]["result"]["content"] ==
              "# Architecture\nFull content resolved via $prev");
    }
}
