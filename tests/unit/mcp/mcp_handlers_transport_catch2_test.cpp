// Socket-free MCP handler unit tests via scripted IClientTransport injection.

#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store_builder.h>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/mcp/mcp_server.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <typeindex>
#include <unordered_map>
#include <vector>

#include "../../common/test_helpers_catch2.h"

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
        if (req.showMetadata) {
            e1.metadata = {{"owner", "mcp"}, {"collection", "core"}, {"tag:pinned", "pinned"}};
        }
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

    SECTION("list changes, change_window, since, collection, include_metadata, and "
            "metadata_filters parity") {
        auto res =
            h.callQueryStep("list", json{{"changes", true},
                                         {"change_window", "7d"},
                                         {"since", "2026-01-01T00:00:00Z"},
                                         {"collection", "core"},
                                         {"include_metadata", true},
                                         {"metadata_filters", {{"owner", "mcp"}, {"env", "ci"}}},
                                         {"use_session", false}});
        REQUIRE_FALSE(isQueryStepError(res));

        auto sent = h.transport->recordedOf<ListRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(sent[0].showChanges);
        CHECK(sent[0].changeWindow == "7d");
        CHECK(sent[0].sinceTime == "2026-01-01T00:00:00Z");
        CHECK(sent[0].collection == "core");
        CHECK(sent[0].showMetadata);
        REQUIRE(sent[0].metadataFilters.size() == 2);
        CHECK(sent[0].metadataFilters.at("owner") == "mcp");
        CHECK(sent[0].metadataFilters.at("env") == "ci");

        auto data = extractData(res);
        REQUIRE(data["documents"].size() == 1);
        REQUIRE(data["documents"][0].contains("metadata"));
        const auto& meta = data["documents"][0]["metadata"];
        CHECK(meta.value("owner", "") == "mcp");
        CHECK(meta.value("collection", "") == "core");
        CHECK_FALSE(meta.contains("tag:pinned"));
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
        static std::atomic<uint64_t> counter{0};
        struct ScopedTempFile {
            std::filesystem::path path;
            ~ScopedTempFile() {
                std::error_code ec;
                std::filesystem::remove(path, ec);
            }
        };
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        ScopedTempFile tmp{std::filesystem::temp_directory_path() /
                           ("yams_mcp_transport_test_add_file_" + std::to_string(stamp) + "_" +
                            std::to_string(counter.fetch_add(1)) + ".txt")};
        {
            std::ofstream ofs(tmp.path);
            ofs << "file content";
        }
        auto canonicalTmp = std::filesystem::weakly_canonical(tmp.path);
        auto res = h.callExecuteOp("add", json{{"path", tmp.path.string()}});

        REQUIRE_FALSE(isExecuteOpError(res));
        auto sent = h.transport->recordedOf<AddDocumentRequest>();
        REQUIRE(sent.size() == 1);
        CHECK(std::filesystem::weakly_canonical(sent[0].path) == canonicalTmp);
    }

    SECTION("add daemon error") {
        auto res = h.callExecuteOp("add", json{{"content", "x"}, {"name", "fail.txt"}});
        CHECK(isExecuteOpError(res));
    }

    SECTION("add CAS expect_hash, if_not_exists, mutual exclusion, and conflict propagation") {
        h.transport->on<AddDocumentRequest>([](const AddDocumentRequest& req) -> Result<Response> {
            if (req.expectHash == "stale_hash") {
                return Error{ErrorCode::Conflict,
                             "CAS conflict: current head hash is actual_head_hash"};
            }
            AddDocumentResponse resp;
            resp.hash = "cas_ok_hash";
            resp.path = req.name;
            resp.size = req.content.size();
            resp.documentsAdded = 1;
            return Response{std::move(resp)};
        });

        auto withExpect = h.callExecuteOp(
            "add", json{{"content", "v2"}, {"name", "cas.md"}, {"expect_hash", "prev_hash"}});
        REQUIRE_FALSE(isExecuteOpError(withExpect));

        auto withIfNotExists = h.callExecuteOp(
            "add", json{{"content", "v1"}, {"name", "new.md"}, {"if_not_exists", true}});
        REQUIRE_FALSE(isExecuteOpError(withIfNotExists));

        auto sent = h.transport->recordedOf<AddDocumentRequest>();
        REQUIRE(sent.size() == 2);
        CHECK(sent[0].expectHash == "prev_hash");
        CHECK(sent[1].expectHash == "none");

        // Mutual exclusion rejected before touching daemon
        auto bothErr = h.callExecuteOp("add", json{{"content", "x"},
                                                   {"name", "both.md"},
                                                   {"expect_hash", "abc"},
                                                   {"if_not_exists", true}});
        CHECK(isExecuteOpError(bothErr));
        CHECK(h.transport->recordedOf<AddDocumentRequest>().size() == 2);

        // CAS conflict error from daemon propagates cleanly
        auto conflict = h.callExecuteOp(
            "add", json{{"content", "v3"}, {"name", "cas.md"}, {"expect_hash", "stale_hash"}});
        CHECK(isExecuteOpError(conflict));
        CHECK(conflict.dump().find("CAS conflict") != std::string::npos);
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
        if (req.hash == "missinghash" || req.name == "missing.md") {
            return Error{ErrorCode::NotFound, "document not found"};
        }
        GetResponse resp;
        resp.hash = req.hash.empty() ? "resolvedhash123" : req.hash;
        resp.name = req.name.empty() ? "doc.md" : req.name;
        resp.path = "docs/" + resp.name;
        resp.fileName = resp.name;
        return Response{std::move(resp)};
    });

    h.transport->on<ListRequest>([](const ListRequest& req) -> Result<Response> {
        ListResponse resp;
        if (req.namePattern.find("missing") != std::string::npos) {
            resp.totalCount = 0;
            return Response{std::move(resp)};
        }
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

    SECTION("update by hash with dry_run probes existence without mutating") {
        auto res = h.callExecuteOp("update", json{{"hash", "h123"},
                                                  {"metadata", {{"status", "ready"}}},
                                                  {"tags", json::array({"reviewed"})},
                                                  {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(res));

        CHECK(h.transport->recordedOf<UpdateDocumentRequest>().empty());
        CHECK(h.transport->recordedOf<ListRequest>().empty());

        auto gets = h.transport->recordedOf<GetRequest>();
        REQUIRE(gets.size() == 1);
        CHECK(gets[0].hash == "h123");
        CHECK_FALSE(gets[0].byName);
        CHECK(gets[0].metadataOnly);
        CHECK_FALSE(gets[0].includeContent);

        auto data = firstExecuteData(res);
        CHECK(data.value("success", false));
        CHECK(data.value("matched", 0) == 1);
        CHECK(data.value("updated", 1) == 0);
        CHECK(data.value("message", "") == "Dry-run: would update 1 document(s)");
        CHECK_FALSE(data.contains("updated_hashes"));
    }

    SECTION("update by missing hash with dry_run returns error without mutating") {
        auto res = h.callExecuteOp(
            "update", json{{"hash", "missinghash"}, {"metadata", {{"k", "v"}}}, {"dry_run", true}});
        CHECK(isExecuteOpError(res));
        CHECK(h.transport->recordedOf<GetRequest>().size() == 1);
        CHECK(h.transport->recordedOf<UpdateDocumentRequest>().empty());
    }

    SECTION("update by name with dry_run resolves target without mutating") {
        auto res = h.callExecuteOp("update", json{{"name", "doc.md"},
                                                  {"metadata", {{"k", "v"}}},
                                                  {"tags", json::array({"reviewed"})},
                                                  {"use_session", false},
                                                  {"dry_run", true}});
        REQUIRE_FALSE(isExecuteOpError(res));

        CHECK(h.transport->recordedOf<UpdateDocumentRequest>().empty());
        for (const auto& lr : h.transport->recordedOf<ListRequest>()) {
            CHECK(lr.tags.empty());
        }

        auto data = firstExecuteData(res);
        CHECK(data.value("success", false));
        CHECK(data.value("matched", 0) == 1);
        CHECK(data.value("updated", 1) == 0);
        CHECK(data.value("message", "") == "Dry-run: would update 1 document(s)");
        CHECK_FALSE(data.contains("updated_hashes"));
    }

    SECTION("update by missing name with dry_run returns error without mutating") {
        auto res = h.callExecuteOp("update", json{{"name", "missing.md"},
                                                  {"metadata", {{"k", "v"}}},
                                                  {"use_session", false},
                                                  {"dry_run", true}});
        CHECK(isExecuteOpError(res));
        CHECK(h.transport->recordedOf<UpdateDocumentRequest>().empty());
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
    bool statusFails = false;
    bool daemonReady = true;
    TestHarness h;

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
        CHECK(listProps.contains("changes"));
        CHECK(listProps.contains("change_window"));
        CHECK(listProps.contains("since"));
        CHECK(listProps.contains("metadata_filters"));

        auto addDesc = h.server->testDescribeOp("add");
        const auto& addProps = addDesc["paramsSchema"]["properties"];
        CHECK(addProps.contains("expect_hash"));
        CHECK(addProps.contains("if_not_exists"));

        auto fhDesc = h.server->testDescribeOp("file_history");
        CHECK(fhDesc["category"] == "query");
        CHECK(fhDesc["readOnly"] == true);
        CHECK(fhDesc["paramsSchema"]["properties"].contains("filepath"));
        CHECK(fhDesc["paramsSchema"]["properties"].contains("name"));

        auto diffDesc = h.server->testDescribeOp("diff");
        CHECK(diffDesc["category"] == "query");
        CHECK(diffDesc["readOnly"] == true);
        const auto& diffProps = diffDesc["paramsSchema"]["properties"];
        CHECK(diffProps.contains("name"));
        CHECK(diffProps.contains("from_version"));
        CHECK(diffProps.contains("to_version"));
        CHECK(diffProps.contains("hash_a"));
        CHECK(diffProps.contains("hash_b"));
        CHECK(diffProps.contains("context_lines"));
        CHECK(diffProps.contains("max_bytes"));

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
                bool hasFileHistory = false;
                bool hasDiff = false;
                for (const auto& v : opEnum) {
                    if (v == "suggest_context")
                        hasSuggest = true;
                    if (v == "semantic_dedupe")
                        hasDedupe = true;
                    if (v == "file_history")
                        hasFileHistory = true;
                    if (v == "diff")
                        hasDiff = true;
                }
                CHECK(hasSuggest);
                CHECK(hasDedupe);
                CHECK(hasFileHistory);
                CHECK(hasDiff);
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

TEST_CASE("MCP transport: file_history happy path, not-found, and missing-filepath validation",
          "[mcp][transport][file_history]") {
    TestHarness h;

    h.transport->on<FileHistoryRequest>([](const FileHistoryRequest& req) -> Result<Response> {
        FileHistoryResponse resp;
        resp.filepath = req.filepath;
        if (req.filepath == "docs/missing.md") {
            resp.found = false;
            resp.totalVersions = 0;
            resp.message = "File not found in index";
            return Response{std::move(resp)};
        }
        resp.found = true;
        resp.totalVersions = 2;
        resp.message = "Found 2 version(s)";
        FileVersion v2;
        v2.version = 2;
        v2.hash = "hash_v2_bbbbbbbbbbbb";
        v2.snapshotId = "snap-2";
        v2.size = 240;
        v2.indexedTimestamp = 1700000200;
        FileVersion v1;
        v1.version = 1;
        v1.hash = "hash_v1_aaaaaaaaaaaa";
        v1.snapshotId = "snap-1";
        v1.size = 120;
        v1.indexedTimestamp = 1700000100;
        resp.versions.push_back(std::move(v2));
        resp.versions.push_back(std::move(v1));
        return Response{std::move(resp)};
    });

    SECTION("multi-version happy path via filepath and name alias") {
        auto res = h.callQueryStep("file_history", json{{"filepath", "docs/spec.md"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["filepath"] == "docs/spec.md");
        CHECK(data["found"] == true);
        CHECK(data["total_versions"] == 2);
        REQUIRE(data["versions"].size() == 2);
        CHECK(data["versions"][0]["version"] == 2);
        CHECK(data["versions"][0]["hash"] == "hash_v2_bbbbbbbbbbbb");
        CHECK(data["versions"][0]["snapshot_id"] == "snap-2");
        CHECK(data["versions"][0]["size"] == 240);
        CHECK(data["versions"][0]["indexed"] == 1700000200);
        CHECK(data["versions"][1]["version"] == 1);

        auto byName = h.callQueryStep("file_history", json{{"name", "docs/spec.md"}});
        REQUIRE_FALSE(isQueryStepError(byName));
        auto sent = h.transport->recordedOf<FileHistoryRequest>();
        REQUIRE(sent.size() == 2);
        CHECK(sent[0].filepath == "docs/spec.md");
        CHECK(sent[1].filepath == "docs/spec.md");
    }

    SECTION("not-found document returns found=false and empty versions") {
        auto res = h.callQueryStep("file_history", json{{"filepath", "docs/missing.md"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["found"] == false);
        CHECK(data["total_versions"] == 0);
        CHECK(data["versions"].empty());
    }

    SECTION("missing filepath rejected without contacting daemon") {
        auto res = h.callQueryStep("file_history", json::object());
        CHECK(isQueryStepError(res));
        CHECK(h.transport->recordedOf<FileHistoryRequest>().empty());
    }
}

TEST_CASE("MCP transport: diff hash mode, document version mode, gaps, truncation, and validation",
          "[mcp][transport][diff]") {
    std::unordered_map<std::string, std::string> blobs = {
        {"hash_v1", "line1\nline2\nline3\n"},
        {"hash_v2", "line1\nline2_changed\nline3\nline4\n"},
        {"hash_v3", "line1\nline2_changed\nline3\nline4\nline5\n"},
        {"hash_same", "identical\ncontent\n"},
        {"hash_big_a", std::string(400, 'a') + "\n"},
        {"hash_big_b", std::string(400, 'b') + "\n"},
        {"hash_utf8_a", "prefix\n"},
        {"hash_utf8_b", "prefix\n\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC"
                        "\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC\xE2\x82\xAC\n"},
        {"hash_bin_a", std::string("\x89PNG\r\n\x1a\n\0\0\0\rIHDR", 16)},
        {"hash_bin_b", std::string("\x89PNG\r\n\x1a\n\0\0\0\rIEND", 16)},
        {"hash_multi_a", "h1_old\nc1\nc2\nc3\nc4\nc5\nc6\nc7\nc8\nc9\nc10\nh2_old\n"},
        {"hash_multi_b", "h1_new\nc1\nc2\nc3\nc4\nc5\nc6\nc7\nc8\nc9\nc10\nh2_new\n"},
    };
    TestHarness h;

    h.transport->on<GetRequest>([&](const GetRequest& req) -> Result<Response> {
        auto it = blobs.find(req.hash);
        if (it == blobs.end()) {
            return Error{ErrorCode::NotFound, "blob not found: " + req.hash};
        }
        GetResponse resp;
        resp.hash = req.hash;
        resp.hasContent = true;
        resp.content = it->second;
        resp.size = it->second.size();
        return Response{std::move(resp)};
    });

    h.transport->on<FileHistoryRequest>([](const FileHistoryRequest& req) -> Result<Response> {
        FileHistoryResponse resp;
        resp.filepath = req.filepath;
        if (req.filepath == "docs/pruned.md") {
            resp.found = true;
            resp.totalVersions = 2;
            FileVersion v3;
            v3.version = 3;
            v3.hash = "hash_v3";
            v3.snapshotId = "snap-3";
            v3.indexedTimestamp = 300;
            FileVersion v1;
            v1.version = 1;
            v1.hash = "hash_v1";
            v1.snapshotId = "snap-1";
            v1.indexedTimestamp = 100;
            resp.versions = {v3, v1}; // version 2 was pruned
            return Response{std::move(resp)};
        }
        if (req.filepath == "docs/single.md") {
            resp.found = true;
            resp.totalVersions = 1;
            FileVersion v1;
            v1.version = 1;
            v1.hash = "hash_v1";
            v1.indexedTimestamp = 100;
            resp.versions = {v1};
            return Response{std::move(resp)};
        }
        if (req.filepath == "docs/same.md") {
            resp.found = true;
            resp.totalVersions = 2;
            FileVersion v2;
            v2.version = 2;
            v2.hash = "hash_same";
            v2.indexedTimestamp = 200;
            FileVersion v1;
            v1.version = 1;
            v1.hash = "hash_same";
            v1.indexedTimestamp = 100;
            resp.versions = {v2, v1};
            return Response{std::move(resp)};
        }
        if (req.filepath == "docs/multi-snap.md") {
            resp.found = true;
            resp.totalVersions = 3;
            FileVersion v2Snap3;
            v2Snap3.version = 2;
            v2Snap3.hash = "hash_v2";
            v2Snap3.snapshotId = "snap-3";
            v2Snap3.indexedTimestamp = 200;
            FileVersion v2Snap2;
            v2Snap2.version = 2;
            v2Snap2.hash = "hash_v2";
            v2Snap2.snapshotId = "snap-2";
            v2Snap2.indexedTimestamp = 200;
            FileVersion v1Snap1;
            v1Snap1.version = 1;
            v1Snap1.hash = "hash_v1";
            v1Snap1.snapshotId = "snap-1";
            v1Snap1.indexedTimestamp = 100;
            resp.versions = {v2Snap3, v2Snap2, v1Snap1};
            return Response{std::move(resp)};
        }
        resp.found = true;
        resp.totalVersions = 3;
        FileVersion v3;
        v3.version = 3;
        v3.hash = "hash_v3";
        v3.snapshotId = "snap-3";
        v3.indexedTimestamp = 300;
        FileVersion v2;
        v2.version = 2;
        v2.hash = "hash_v2";
        v2.snapshotId = "snap-2";
        v2.indexedTimestamp = 200;
        FileVersion v1;
        v1.version = 1;
        v1.hash = "hash_v1";
        v1.snapshotId = "snap-1";
        v1.indexedTimestamp = 100;
        resp.versions = {v3, v2, v1};
        return Response{std::move(resp)};
    });

    SECTION("hash-pair mode fetches raw blobs and computes unified diff") {
        auto res = h.callQueryStep("diff", json{{"hash_a", "hash_v1"}, {"hash_b", "hash_v2"}});
        REQUIRE_FALSE(isQueryStepError(res));

        auto gets = h.transport->recordedOf<GetRequest>();
        REQUIRE(gets.size() == 2);
        CHECK(gets[0].hash == "hash_v1");
        CHECK(gets[0].raw);
        CHECK_FALSE(gets[0].extract);
        CHECK(gets[1].hash == "hash_v2");
        CHECK(gets[1].raw);
        CHECK_FALSE(gets[1].extract);

        auto data = extractData(res);
        CHECK(data["mode"] == "hash");
        CHECK(data["from"]["hash"] == "hash_v1");
        CHECK(data["to"]["hash"] == "hash_v2");
        CHECK(data["identical"] == false);
        CHECK(data["binary"] == false);
        CHECK(data["additions"] == 2);
        CHECK(data["deletions"] == 1);
        CHECK(data["truncated"] == false);
        CHECK(data["unified"].get<std::string>().find("+line2_changed") != std::string::npos);
        CHECK_FALSE(data["hunks"].empty());
    }

    SECTION("document version mode defaults to previous -> latest") {
        auto res = h.callQueryStep("diff", json{{"name", "docs/spec.md"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["mode"] == "version");
        CHECK(data["from"]["version"] == 2);
        CHECK(data["from"]["hash"] == "hash_v2");
        CHECK(data["to"]["version"] == 3);
        CHECK(data["to"]["hash"] == "hash_v3");
        CHECK(data["additions"] == 1);
        CHECK(data["deletions"] == 0);
        CHECK(data["unified"].get<std::string>().find("+line5") != std::string::npos);
    }

    SECTION("document version mode with explicit from_version and to_version") {
        auto res = h.callQueryStep(
            "diff", json{{"name", "docs/spec.md"}, {"from_version", 1}, {"to_version", 3}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["from"]["version"] == 1);
        CHECK(data["to"]["version"] == 3);
        CHECK(data["additions"] == 3);
        CHECK(data["deletions"] == 1);
    }

    SECTION("pruned-version gap rejects missing explicit version without ordinal fallback") {
        // docs/pruned.md has explicit versions [1, 3]; version 2 was pruned.
        auto missing = h.callQueryStep(
            "diff", json{{"name", "docs/pruned.md"}, {"from_version", 2}, {"to_version", 3}});
        CHECK(isQueryStepError(missing));
        CHECK(missing.dump().find("Version 2 not found") != std::string::npos);

        // Requesting explicit 1 -> 3 succeeds
        auto ok = h.callQueryStep(
            "diff", json{{"name", "docs/pruned.md"}, {"from_version", 1}, {"to_version", 3}});
        REQUIRE_FALSE(isQueryStepError(ok));
        auto data = extractData(ok);
        CHECK(data["from"]["version"] == 1);
        CHECK(data["to"]["version"] == 3);
    }

    SECTION("identical documents return identical=true and empty hunks") {
        auto res = h.callQueryStep("diff", json{{"name", "docs/same.md"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["identical"] == true);
        CHECK(data["additions"] == 0);
        CHECK(data["deletions"] == 0);
        CHECK(data["hunks"].empty());
    }

    SECTION("max_bytes clips unified output, bounds hunks, and stays UTF-8 valid") {
        auto res = h.callQueryStep(
            "diff", json{{"hash_a", "hash_big_a"}, {"hash_b", "hash_big_b"}, {"max_bytes", 64}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["truncated"] == true);
        CHECK(data["unified"].get<std::string>().size() <= 64);
        CHECK(data["hunks"].empty());

        // Land max_bytes right in the middle of a 3-byte UTF-8 euro sign (€ = E2 82 AC)
        // and verify nlohmann::json::dump() succeeds without throwing type_error.316.
        for (int cap = 45; cap <= 60; ++cap) {
            auto utf8Res = h.callQueryStep(
                "diff",
                json{{"hash_a", "hash_utf8_a"}, {"hash_b", "hash_utf8_b"}, {"max_bytes", cap}});
            REQUIRE_FALSE(isQueryStepError(utf8Res));
            auto utf8Data = extractData(utf8Res);
            CHECK(utf8Data["truncated"] == true);
            CHECK(utf8Data["unified"].get<std::string>().size() <= static_cast<std::size_t>(cap));
            CHECK_NOTHROW(utf8Data.dump());
        }
    }

    SECTION("single-version history rejected and binary diff flagged") {
        auto single = h.callQueryStep("diff", json{{"name", "docs/single.md"}});
        CHECK(isQueryStepError(single));
        CHECK(single.dump().find("at least 2 versions") != std::string::npos);

        auto bin =
            h.callQueryStep("diff", json{{"hash_a", "hash_bin_a"}, {"hash_b", "hash_bin_b"}});
        REQUIRE_FALSE(isQueryStepError(bin));
        auto binData = extractData(bin);
        CHECK(binData["binary"] == true);
        CHECK(binData["identical"] == false);
    }

    SECTION(
        "multi-snapshot duplicate (version, hash) rows deduplicate before default prev->latest") {
        auto res = h.callQueryStep("diff", json{{"name", "docs/multi-snap.md"}});
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        CHECK(data["mode"] == "version");
        CHECK(data["from"]["version"] == 1);
        CHECK(data["from"]["hash"] == "hash_v1");
        CHECK(data["to"]["version"] == 2);
        CHECK(data["to"]["hash"] == "hash_v2");
        CHECK(data["identical"] == false);
        CHECK(data["additions"] == 2);
        CHECK(data["deletions"] == 1);
    }

    SECTION("truncated hunks never emit mismatched old_count/new_count vs lines") {
        // Two 5-line hunks (~180 bytes estimated each); max_bytes=240 fits hunk 1 only.
        auto partial = h.callQueryStep(
            "diff",
            json{{"hash_a", "hash_multi_a"}, {"hash_b", "hash_multi_b"}, {"max_bytes", 240}});
        REQUIRE_FALSE(isQueryStepError(partial));
        auto partialData = extractData(partial);
        CHECK(partialData["truncated"] == true);
        REQUIRE(partialData["hunks"].size() == 1);
        for (const auto& hunk : partialData["hunks"]) {
            std::size_t oldLines = 0;
            std::size_t newLines = 0;
            for (const auto& line : hunk["lines"]) {
                const auto kind = line["kind"].get<std::string>();
                if (kind == "context") {
                    ++oldLines;
                    ++newLines;
                } else if (kind == "removed") {
                    ++oldLines;
                } else if (kind == "added") {
                    ++newLines;
                }
            }
            CHECK(hunk["old_count"].get<std::size_t>() == oldLines);
            CHECK(hunk["new_count"].get<std::size_t>() == newLines);
        }

        // Budget smaller than a single hunk drops it rather than emitting a partial hunk.
        auto midFirst = h.callQueryStep(
            "diff",
            json{{"hash_a", "hash_multi_a"}, {"hash_b", "hash_multi_b"}, {"max_bytes", 100}});
        REQUIRE_FALSE(isQueryStepError(midFirst));
        auto midFirstData = extractData(midFirst);
        CHECK(midFirstData["truncated"] == true);
        CHECK(midFirstData["hunks"].empty());
    }

    SECTION("bare basename collision returns InvalidArgument with candidate paths") {
        h.transport->on<ListRequest>([](const ListRequest& req) -> Result<Response> {
            ListResponse resp;
            if (req.namePattern == "spec.md") {
                ListEntry e1;
                e1.path = "a/spec.md";
                e1.name = "spec.md";
                ListEntry e2;
                e2.path = "b/spec.md";
                e2.name = "spec.md";
                resp.items = {e1, e2};
                resp.totalCount = 2;
            } else if (req.namePattern == "unique.md") {
                ListEntry e1;
                e1.path = "a/unique.md";
                e1.name = "unique.md";
                resp.items = {e1};
                resp.totalCount = 1;
            } else if (req.namePattern == "exact.md") {
                ListEntry e1;
                e1.path = "exact.md";
                e1.name = "exact.md";
                ListEntry e2;
                e2.path = "sub/exact.md";
                e2.name = "exact.md";
                resp.items = {e1, e2};
                resp.totalCount = 2;
            }
            return Response{std::move(resp)};
        });

        auto ambig = h.callQueryStep("diff", json{{"name", "spec.md"}});
        CHECK(isQueryStepError(ambig));
        const std::string ambigDump = ambig.dump();
        CHECK(ambigDump.find("Ambiguous document name 'spec.md'") != std::string::npos);
        CHECK(ambigDump.find("a/spec.md") != std::string::npos);
        CHECK(ambigDump.find("b/spec.md") != std::string::npos);
        CHECK(h.transport->recordedOf<FileHistoryRequest>().empty());

        auto unique = h.callQueryStep("diff", json{{"name", "unique.md"}});
        REQUIRE_FALSE(isQueryStepError(unique));

        auto exact = h.callQueryStep("diff", json{{"name", "exact.md"}});
        REQUIRE_FALSE(isQueryStepError(exact));
    }

    SECTION("invalid argument combinations rejected before contacting daemon") {
        CHECK(isQueryStepError(h.callQueryStep("diff", json::object())));
        CHECK(isQueryStepError(h.callQueryStep("diff", json{{"hash_a", "hash_v1"}})));
        CHECK(isQueryStepError(h.callQueryStep("diff", json{{"hash_b", "hash_v2"}})));
        CHECK(isQueryStepError(h.callQueryStep(
            "diff", json{{"name", "docs/spec.md"}, {"hash_a", "hash_v1"}, {"hash_b", "hash_v2"}})));
        CHECK(isQueryStepError(
            h.callQueryStep("diff", json{{"name", "docs/spec.md"}, {"from_version", 0}})));
        CHECK(isQueryStepError(
            h.callQueryStep("diff", json{{"name", "docs/spec.md"}, {"to_version", -1}})));
        CHECK(isQueryStepError(h.callQueryStep(
            "diff", json{{"hash_a", "hash_v1"}, {"hash_b", "hash_v2"}, {"max_bytes", 0}})));
        CHECK(isQueryStepError(h.callQueryStep(
            "diff", json{{"hash_a", "hash_v1"}, {"hash_b", "hash_v2"}, {"max_bytes", -1}})));
        CHECK(isQueryStepError(h.callQueryStep(
            "diff", json{{"hash_a", "hash_v1"}, {"hash_b", "hash_v2"}, {"context_lines", 10001}})));
        CHECK(h.transport->recordedOf<GetRequest>().empty());
        CHECK(h.transport->recordedOf<FileHistoryRequest>().empty());
    }
}

TEST_CASE("MCP transport: oversized responses trim cleanly with truncated marker",
          "[mcp][transport][response-trim]") {
    constexpr std::size_t kBudget = 4096;

    SECTION("oversized structuredContent.data arrays trim prefix without -32603") {
        json matches = json::array();
        for (int i = 0; i < 120; ++i) {
            matches.push_back(json{{"file", "src/file_" + std::to_string(i) + ".cpp"},
                                   {"line_number", i + 1},
                                   {"line", std::string(120, 'a') + std::to_string(i)}});
        }
        json msg = {
            {"jsonrpc", "2.0"},
            {"id", 42},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", "Found 120 matches"}}})},
              {"structuredContent",
               {{"type", "tool_result"},
                {"data", {{"total_matches", 120}, {"matches", std::move(matches)}}}}}}}};

        auto trimmed = trimOversizedResponse(msg, kBudget);
        REQUIRE(trimmed.trimmed);
        REQUIRE(trimmed.serialized.size() <= kBudget);

        auto parsed = json::parse(trimmed.serialized);
        CHECK_FALSE(parsed.contains("error"));
        REQUIRE(parsed.contains("result"));
        CHECK(parsed["id"] == 42);
        CHECK(parsed["result"].value("truncated", false));

        const auto& data = parsed["result"]["structuredContent"]["data"];
        CHECK(data.value("truncated", false));
        CHECK(data.value("total_matches", 0) == 120);
        REQUIRE(data.contains("matches"));
        REQUIRE(data["matches"].is_array());
        CHECK_FALSE(data["matches"].empty());
        CHECK(data["matches"].size() < 120);
    }

    SECTION("multi-step query steps and single huge element trim cleanly") {
        json steps = json::array();
        json hugeList = json::array();
        for (int i = 0; i < 80; ++i) {
            hugeList.push_back(json{{"path", "docs/doc_" + std::to_string(i) + ".md"},
                                    {"snippet", std::string(150, 'x')}});
        }
        steps.push_back(json{{"stepIndex", 0},
                             {"op", "search"},
                             {"isError", false},
                             {"result", {{"total", 80}, {"results", std::move(hugeList)}}}});
        steps.push_back(json{{"stepIndex", 1},
                             {"op", "get"},
                             {"isError", false},
                             {"result", {{"content", std::string(3000, 'z')}}}});

        json multiMsg = {
            {"jsonrpc", "2.0"},
            {"id", 43},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", "Pipeline: 2/2"}}})},
              {"structuredContent",
               {{"type", "tool_result"},
                {"data",
                 {{"steps", std::move(steps)}, {"totalSteps", 2}, {"completedSteps", 2}}}}}}}};

        auto trimmedMulti = trimOversizedResponse(multiMsg, kBudget);
        REQUIRE(trimmedMulti.trimmed);
        REQUIRE(trimmedMulti.serialized.size() <= kBudget);
        auto parsedMulti = json::parse(trimmedMulti.serialized);
        CHECK_FALSE(parsedMulti.contains("error"));
        CHECK(parsedMulti["result"].value("truncated", false));
        CHECK(parsedMulti["result"]["structuredContent"]["data"].value("truncated", false));

        json singleHuge = {
            {"jsonrpc", "2.0"},
            {"id", 44},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", "1 match"}}})},
              {"structuredContent",
               {{"type", "tool_result"},
                {"data",
                 {{"total", 1},
                  {"results", json::array({json{{"path", "big.txt"},
                                                {"snippet", std::string(8000, 'q')}}})}}}}}}}};

        auto trimmedSingle = trimOversizedResponse(singleHuge, kBudget);
        REQUIRE(trimmedSingle.trimmed);
        REQUIRE(trimmedSingle.serialized.size() <= kBudget);
        auto parsedSingle = json::parse(trimmedSingle.serialized);
        CHECK_FALSE(parsedSingle.contains("error"));
        CHECK(parsedSingle["result"].value("truncated", false));
        const auto& sData = parsedSingle["result"]["structuredContent"]["data"];
        CHECK(sData.value("truncated", false));
        REQUIRE(sData["results"].size() == 1);
        CHECK(sData["results"][0]["snippet"].get<std::string>().size() < 8000);
    }

    SECTION("oversized content[0].text JSON and UTF-8 escaped plain text trim safely") {
        json largeInnerResults = json::array();
        for (int i = 0; i < 100; ++i) {
            largeInnerResults.push_back(
                json{{"path", "src/item_" + std::to_string(i) + ".cpp"}, {"score", 0.9}});
        }
        json innerJson = {{"total", 100}, {"results", std::move(largeInnerResults)}};
        json jsonTextMsg = {
            {"jsonrpc", "2.0"},
            {"id", 45},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", innerJson.dump()}}})}}}};

        auto trimmedJsonText = trimOversizedResponse(jsonTextMsg, kBudget);
        REQUIRE(trimmedJsonText.trimmed);
        REQUIRE(trimmedJsonText.serialized.size() <= kBudget);
        auto parsedJsonText = json::parse(trimmedJsonText.serialized);
        CHECK_FALSE(parsedJsonText.contains("error"));
        CHECK(parsedJsonText["result"].value("truncated", false));
        auto innerParsed =
            json::parse(parsedJsonText["result"]["content"][0]["text"].get<std::string>());
        CHECK(innerParsed.value("truncated", false));
        CHECK(innerParsed["results"].size() < 100);

        std::string utf8Escaped;
        for (int i = 0; i < 600; ++i) {
            utf8Escaped += "\"\\€\n🚀";
        }
        json plainTextMsg = {
            {"jsonrpc", "2.0"},
            {"id", 46},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", utf8Escaped}}})}}}};

        auto trimmedPlain = trimOversizedResponse(plainTextMsg, kBudget);
        REQUIRE(trimmedPlain.trimmed);
        REQUIRE(trimmedPlain.serialized.size() <= kBudget);
        auto parsedPlain = json::parse(trimmedPlain.serialized);
        CHECK_FALSE(parsedPlain.contains("error"));
        CHECK(parsedPlain["result"].value("truncated", false));
        const auto textOut = parsedPlain["result"]["content"][0]["text"].get<std::string>();
        CHECK(textOut.find("...[truncated]") != std::string::npos);
    }

    SECTION("duplicate content[1] dropped before truncating structuredContent.data") {
        json items = json::array();
        for (int i = 0; i < 45; ++i) {
            items.push_back(
                json{{"path", "src/component_file_" + std::to_string(i) + ".cpp"}, {"line", i}});
        }
        json data = {{"total", 45}, {"results", items}};
        // Under 4096 with one copy, over 4096 when duplicated with pretty indent=2 in content[1].
        json msg = {{"jsonrpc", "2.0"},
                    {"id", 47},
                    {"result",
                     {{"content", json::array({json{{"type", "text"}, {"text", "45 results"}},
                                               json{{"type", "text"}, {"text", data.dump(2)}}})},
                      {"structuredContent", {{"type", "tool_result"}, {"data", data}}}}}};
        REQUIRE(msg.dump().size() > kBudget);

        auto trimmed = trimOversizedResponse(msg, kBudget);
        REQUIRE(trimmed.trimmed);
        REQUIRE(trimmed.serialized.size() <= kBudget);
        auto parsed = json::parse(trimmed.serialized);
        CHECK_FALSE(parsed.contains("error"));
        CHECK(parsed["result"]["content"].size() == 1);
        CHECK(parsed["result"]["structuredContent"]["data"]["results"].size() == 45);
        CHECK_FALSE(parsed["result"].value("truncated", false));
        CHECK_FALSE(parsed["result"]["structuredContent"]["data"].value("truncated", false));
    }

    SECTION("oversized JSON-RPC error preserves original code and message") {
        json errMsg = {{"jsonrpc", "2.0"},
                       {"id", 48},
                       {"error",
                        {{"code", -32602},
                         {"message", "Invalid parameters"},
                         {"data", {{"toolResult", {{"blob", std::string(8000, 'e')}}}}}}}};

        auto trimmed = trimOversizedResponse(errMsg, kBudget);
        REQUIRE(trimmed.trimmed);
        REQUIRE(trimmed.serialized.size() <= kBudget);
        auto parsed = json::parse(trimmed.serialized);
        REQUIRE(parsed.contains("error"));
        CHECK(parsed["id"] == 48);
        CHECK(parsed["error"]["code"] == -32602);
        CHECK(parsed["error"]["message"] == "Invalid parameters");
        CHECK(parsed["error"]["data"].value("truncated", false));
    }

    SECTION("end-to-end MCPServer::sendResponse via StdioTransport emits trimmed NDJSON") {
        std::stringstream outputStream;
        std::streambuf* originalCout = std::cout.rdbuf(outputStream.rdbuf());
        struct CoutGuard {
            std::streambuf* saved;
            ~CoutGuard() { std::cout.rdbuf(saved); }
        } coutGuard{originalCout};

        yams::test::ScopedEnvVar maxOutEnv("YAMS_MCP_MAX_OUTPUT_BYTES", std::string("4096"));

        auto server = std::make_shared<MCPServer>(std::make_unique<StdioTransport>());
        auto daemonTransport = std::make_shared<ScriptedDaemonTransport>();
        daemonTransport->on<GrepRequest>([](const GrepRequest&) -> Result<Response> {
            GrepResponse resp;
            resp.totalMatches = 120;
            for (int i = 0; i < 120; ++i) {
                GrepMatch m;
                m.file = "src/grep_" + std::to_string(i) + ".cpp";
                m.lineNumber = static_cast<uint64_t>(i + 1);
                m.line = std::string(120, 'm') + std::to_string(i);
                resp.matches.push_back(std::move(m));
            }
            return Response{std::move(resp)};
        });
        ClientConfig cfg;
        cfg.transport = daemonTransport;
        cfg.socketPath = "/tmp/yams-mcp-unit-test-no-socket.sock";
        cfg.autoStart = false;
        cfg.requestTimeout = std::chrono::milliseconds(2000);
        server->testConfigureDaemonClient(cfg);

        json rpcReq = {{"jsonrpc", "2.0"},
                       {"id", 99},
                       {"method", "tools/call"},
                       {"params",
                        {{"name", "query"},
                         {"arguments",
                          {{"steps", json::array({json{{"op", "grep"},
                                                       {"params", {{"pattern", "foo"}}}}})}}}}}};
        auto rpcRes = server->processMessage(rpcReq);
        REQUIRE(rpcRes.has_value());
        REQUIRE(rpcRes.value().dump().size() > 4096);

        server->testSendResponse(rpcRes.value());

        std::string line = outputStream.str();
        REQUIRE_FALSE(line.empty());
        if (!line.empty() && line.back() == '\n') {
            line.pop_back();
        }
        CHECK(line.size() <= 4096);
        auto wire = json::parse(line);
        CHECK_FALSE(wire.contains("error"));
        REQUIRE(wire.contains("result"));
        CHECK(wire["id"] == 99);
        CHECK(wire["result"].value("truncated", false));
        CHECK(wire["result"]["structuredContent"]["data"].value("truncated", false));
        CHECK_FALSE(wire["result"]["structuredContent"]["data"]["matches"].empty());

        // Under-limit responses pass through unmodified with no truncated marker.
        outputStream.str("");
        outputStream.clear();
        json smallResp = {
            {"jsonrpc", "2.0"},
            {"id", 100},
            {"result", {{"content", json::array({json{{"type", "text"}, {"text", "ok"}}})}}}};
        server->testSendResponse(smallResp);
        std::string smallLine = outputStream.str();
        if (!smallLine.empty() && smallLine.back() == '\n') {
            smallLine.pop_back();
        }
        auto smallWire = json::parse(smallLine);
        CHECK(smallWire == smallResp);
    }

    SECTION("multi-item content preserves short summary and trims huge sibling") {
        json msg = {{"jsonrpc", "2.0"},
                    {"id", 49},
                    {"result",
                     {{"content",
                       json::array({json{{"type", "text"}, {"text", "hello"}},
                                    json{{"type", "text"}, {"text", std::string(8000, 'b')}}})}}}};

        auto trimmed = trimOversizedResponse(msg, kBudget);
        REQUIRE(trimmed.trimmed);
        REQUIRE(trimmed.serialized.size() <= kBudget);
        auto parsed = json::parse(trimmed.serialized);
        CHECK_FALSE(parsed.contains("error"));
        CHECK(parsed["result"].value("truncated", false));
        REQUIRE(parsed["result"]["content"].size() == 2);
        CHECK(parsed["result"]["content"][0]["text"] == "hello");
        CHECK(parsed["result"]["content"][1]["text"].get<std::string>().size() < 8000);
    }

    SECTION("convergence fallback handles unshrinkable scalar maps and sub-minimal budgets") {
        json unshrinkable = {{"total", 200}};
        for (int i = 0; i < 200; ++i) {
            unshrinkable["metric_counter_number_" + std::to_string(i)] = i * 17;
        }
        json mapMsg = {
            {"jsonrpc", "2.0"},
            {"id", 50},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", "200 metrics"}}})},
              {"structuredContent",
               {{"type", "tool_result"}, {"data", std::move(unshrinkable)}}}}}};

        auto trimmedMap = trimOversizedResponse(mapMsg, kBudget);
        REQUIRE(trimmedMap.trimmed);
        REQUIRE(trimmedMap.serialized.size() <= kBudget);
        auto parsedMap = json::parse(trimmedMap.serialized);
        CHECK_FALSE(parsedMap.contains("error"));
        CHECK(parsedMap["result"].value("truncated", false));
        CHECK(parsedMap["result"]["structuredContent"]["data"].value("truncated", false));
        CHECK(parsedMap["result"]["structuredContent"]["data"].value("total", 0) == 200);

        auto tinyFallback = trimOversizedResponse(mapMsg, 128);
        REQUIRE(tinyFallback.trimmed);
        auto parsedTiny = json::parse(tinyFallback.serialized);
        REQUIRE(parsedTiny.contains("error"));
        CHECK(parsedTiny["id"] == 50);
        CHECK(parsedTiny["error"]["code"] == -32603);
    }

    SECTION("tight error.message truncation and non-bool truncated field do not throw") {
        json longErr = {{"jsonrpc", "2.0"},
                        {"id", 51},
                        {"error", {{"code", -32602}, {"message", std::string(6000, 'm')}}}};
        // Choose a budget just large enough for envelope + truncated message, tight on overhead.
        auto trimmedErr = trimOversizedResponse(longErr, 256);
        REQUIRE(trimmedErr.trimmed);
        REQUIRE(trimmedErr.serialized.size() <= 256);
        auto parsedErr = json::parse(trimmedErr.serialized);
        REQUIRE(parsedErr.contains("error"));
        CHECK(parsedErr["id"] == 51);
        CHECK(parsedErr["error"]["code"] == -32602);
        CHECK(parsedErr["error"]["message"].get<std::string>().find("...[truncated]") !=
              std::string::npos);

        json nullTruncated = json::array();
        for (int i = 0; i < 80; ++i) {
            nullTruncated.push_back(
                json{{"path", "p" + std::to_string(i)}, {"snippet", std::string(100, 's')}});
        }
        json nullFlagMsg = {
            {"jsonrpc", "2.0"},
            {"id", 52},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", "80 hits"}}})},
              {"structuredContent",
               {{"type", "tool_result"},
                {"data", {{"truncated", nullptr}, {"results", std::move(nullTruncated)}}}}}}}};

        auto trimmedNull = trimOversizedResponse(nullFlagMsg, kBudget);
        REQUIRE(trimmedNull.trimmed);
        REQUIRE(trimmedNull.serialized.size() <= kBudget);
        auto parsedNull = json::parse(trimmedNull.serialized);
        CHECK_FALSE(parsedNull.contains("error"));
        CHECK(parsedNull["result"].value("truncated", false));
        CHECK(parsedNull["result"]["structuredContent"]["data"]["truncated"] == true);

        // Also when data itself stays untouched (content[0] oversized) with "truncated": null.
        json nullUntouched = {
            {"jsonrpc", "2.0"},
            {"id", 53},
            {"result",
             {{"content", json::array({json{{"type", "text"}, {"text", std::string(6000, 'u')}}})},
              {"structuredContent",
               {{"type", "tool_result"}, {"data", {{"truncated", nullptr}, {"total", 1}}}}}}}};
        auto trimmedNullUntouched = trimOversizedResponse(nullUntouched, kBudget);
        REQUIRE(trimmedNullUntouched.trimmed);
        REQUIRE(trimmedNullUntouched.serialized.size() <= kBudget);
        auto parsedNullUntouched = json::parse(trimmedNullUntouched.serialized);
        CHECK_FALSE(parsedNullUntouched.contains("error"));
        CHECK(parsedNullUntouched["result"].value("truncated", false));
    }
}

TEST_CASE("MCPServer initializes local services lazily and enforces restore safety",
          "[mcp][handlers][restore][security]") {
    const auto tempRoot =
        std::filesystem::temp_directory_path() /
        ("yams_mcp_restore_" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const auto dataDir = tempRoot / "data";
    const auto outDir = tempRoot / "out";
    std::filesystem::create_directories(dataDir);

    struct Cleanup {
        std::filesystem::path root;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(root, ec);
        }
    } cleanup{tempRoot};

    // Seed a real local content store + metadata DB in dataDir.
    {
        auto storeRes = api::ContentStoreBuilder()
                            .withStoragePath(dataDir)
                            .withChunkSize(65536)
                            .withCompression(false)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        auto store = std::move(storeRes).value();

        metadata::ConnectionPoolConfig poolCfg{};
        poolCfg.minConnections = 1;
        poolCfg.maxConnections = 2;
        metadata::ConnectionPool pool((dataDir / "yams.db").string(), poolCfg);
        REQUIRE(pool.initialize().has_value());
        metadata::MetadataRepository repo(pool);

        auto addDoc = [&](const std::string& name, const std::string& path,
                          const std::string& collection) {
            const std::string payload = "hello-mcp-restore:" + name;
            auto putRes = store->storeBytes(std::span<const std::byte>(
                reinterpret_cast<const std::byte*>(payload.data()), payload.size()));
            REQUIRE(putRes.has_value());

            metadata::DocumentInfo doc;
            doc.fileName = name;
            doc.filePath = path;
            doc.fileExtension = ".md";
            doc.sha256Hash = putRes.value().contentHash;
            doc.mimeType = "text/markdown";
            doc.fileSize = static_cast<int64_t>(payload.size());
            auto idRes = repo.insertDocument(doc);
            REQUIRE(idRes.has_value());
            REQUIRE(
                repo.setMetadata(idRes.value(), "collection", metadata::MetadataValue(collection))
                    .has_value());
        };

        addDoc("notes.md", "/abs/dir/notes.md", "docs");
        addDoc("notes_md", "/abs/dir/notes_md", "docs");
        addDoc("foo[1].txt", "foo[1].txt", "brackets");
        addDoc("../../evil.txt", "../../evil.txt", "evil");
    }

    MCPServer server(std::make_unique<NullMcpTransport>());
    server.testSetDaemonClientDataDir(dataDir);

    auto runRestore = [&](const MCPRestoreCollectionRequest& req) {
        auto fut = boost::asio::co_spawn(
            yams::daemon::GlobalIOContext::global_executor(),
            [&server, req]() -> boost::asio::awaitable<Result<MCPRestoreCollectionResponse>> {
                co_return co_await server.testHandleRestoreCollection(req);
            },
            boost::asio::use_future);
        REQUIRE(fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
        return fut.get();
    };

    SECTION("yams://recent and yams://stats lazily initialize local services") {
        auto recent = server.testReadResource("yams://recent");
        REQUIRE(recent.contains("contents"));
        const std::string recentText = recent["contents"][0]["text"].get<std::string>();
        CHECK(recentText.find("not initialized") == std::string::npos);
        CHECK(recentText.find("notes.md") != std::string::npos);

        auto stats = server.testReadResource("yams://stats");
        REQUIRE(stats.contains("contents"));
        const std::string statsText = stats["contents"][0]["text"].get<std::string>();
        CHECK(statsText.find("not initialized") == std::string::npos);
        CHECK(statsText.find("totalObjects") != std::string::npos);
    }

    SECTION("restore strips leading slash from {path}, escapes globs, and writes inside outDir") {
        MCPRestoreCollectionRequest req;
        req.collection = "docs";
        req.outputDirectory = outDir.string();
        req.layoutTemplate = "{path}";
        req.includePatterns = {"*.md"};
        req.createDirs = true;
        req.overwrite = true;

        auto res = runRestore(req);
        REQUIRE(res.has_value());
        CHECK(res.value().filesRestored == 1);
        const auto expectedPath = outDir / "abs" / "dir" / "notes.md";
        CHECK(std::filesystem::exists(expectedPath));
        CHECK_FALSE(std::filesystem::exists(outDir / "abs" / "dir" / "notes_md"));
    }

    SECTION("wildcard patterns with regex metacharacters do not throw or over-match") {
        MCPRestoreCollectionRequest req;
        req.collection = "brackets";
        req.outputDirectory = outDir.string();
        req.layoutTemplate = "{name}";
        req.includePatterns = {"foo[1].txt"};
        req.createDirs = true;

        auto res = runRestore(req);
        REQUIRE(res.has_value());
        CHECK(res.value().filesRestored == 1);
        CHECK(std::filesystem::exists(outDir / "foo[1].txt"));
    }

    SECTION("path traversal via layoutTemplate or doc filename is rejected") {
        std::filesystem::create_directories(outDir);

        MCPRestoreCollectionRequest tplReq;
        tplReq.collection = "docs";
        tplReq.outputDirectory = outDir.string();
        tplReq.layoutTemplate = "../../escape/{name}";
        tplReq.createDirs = true;
        auto tplRes = runRestore(tplReq);
        REQUIRE_FALSE(tplRes.has_value());
        CHECK(tplRes.error().code == ErrorCode::InvalidArgument);

        MCPRestoreCollectionRequest docReq;
        docReq.collection = "evil";
        docReq.outputDirectory = outDir.string();
        docReq.layoutTemplate = "{name}";
        docReq.createDirs = true;
        auto docRes = runRestore(docReq);
        REQUIRE_FALSE(docRes.has_value());
        CHECK(docRes.error().code == ErrorCode::InvalidArgument);
        CHECK_FALSE(std::filesystem::exists(tempRoot / "evil.txt"));
    }

    SECTION("create_dirs=false fails cleanly when output or nested parent directory is missing") {
        const auto missingOut = tempRoot / "does_not_exist";
        MCPRestoreCollectionRequest req;
        req.collection = "docs";
        req.outputDirectory = missingOut.string();
        req.layoutTemplate = "{name}";
        req.createDirs = false;
        auto res = runRestore(req);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::NotFound);
        CHECK_FALSE(std::filesystem::exists(missingOut));

        std::filesystem::create_directories(outDir);
        MCPRestoreCollectionRequest nestedReq;
        nestedReq.collection = "docs";
        nestedReq.outputDirectory = outDir.string();
        nestedReq.layoutTemplate = "nested/sub/{name}";
        nestedReq.includePatterns = {"notes.md"};
        nestedReq.createDirs = false;
        auto nestedRes = runRestore(nestedReq);
        REQUIRE_FALSE(nestedRes.has_value());
        CHECK(nestedRes.error().code == ErrorCode::NotFound);
        CHECK_FALSE(std::filesystem::exists(outDir / "nested"));
    }

    SECTION("trailing slash on non-existent outputDirectory succeeds in dry-run") {
        const std::string trailingOut = (tempRoot / "dry_run_trailing").string() + "/";
        MCPRestoreCollectionRequest req;
        req.collection = "docs";
        req.outputDirectory = trailingOut;
        req.layoutTemplate = "{path}";
        req.includePatterns = {"*.md"};
        req.dryRun = true;

        auto res = runRestore(req);
        REQUIRE(res.has_value());
        CHECK(res.value().filesRestored == 1);
        REQUIRE(res.value().restoredPaths.size() == 1);
        CHECK(res.value().restoredPaths[0].find("notes.md") != std::string::npos);
    }

    SECTION("relative dot paths and empty outputDirectory are rejected") {
        std::filesystem::create_directories(outDir);

        for (const char* tpl : {".", "./"}) {
            MCPRestoreCollectionRequest dotReq;
            dotReq.collection = "docs";
            dotReq.outputDirectory = outDir.string();
            dotReq.layoutTemplate = tpl;
            dotReq.includePatterns = {"notes.md"};
            dotReq.dryRun = true;
            auto dotRes = runRestore(dotReq);
            REQUIRE_FALSE(dotRes.has_value());
            CHECK(dotRes.error().code == ErrorCode::InvalidArgument);
            CHECK(dotRes.error().message.find("output directory itself") != std::string::npos);
        }

        MCPRestoreCollectionRequest emptyOutReq;
        emptyOutReq.collection = "docs";
        emptyOutReq.outputDirectory.clear();
        emptyOutReq.layoutTemplate = "{name}";
        emptyOutReq.dryRun = true;
        auto emptyOutRes = runRestore(emptyOutReq);
        REQUIRE_FALSE(emptyOutRes.has_value());
        CHECK(emptyOutRes.error().code == ErrorCode::InvalidArgument);
    }

    SECTION("pre-existing symlinks (directory and dangling leaf) escaping outputDir are rejected") {
        const auto outsideDir = tempRoot / "outside";
        std::filesystem::create_directories(outDir);
        std::filesystem::create_directories(outsideDir);

        std::error_code symEc;
        std::filesystem::create_directory_symlink(outsideDir, outDir / "link_dir", symEc);
        REQUIRE_FALSE(symEc);

        MCPRestoreCollectionRequest dirLinkReq;
        dirLinkReq.collection = "docs";
        dirLinkReq.outputDirectory = outDir.string();
        dirLinkReq.layoutTemplate = "link_dir/{name}";
        dirLinkReq.includePatterns = {"notes.md"};
        dirLinkReq.createDirs = true;
        dirLinkReq.overwrite = true;
        auto dirLinkRes = runRestore(dirLinkReq);
        REQUIRE_FALSE(dirLinkRes.has_value());
        CHECK(dirLinkRes.error().code == ErrorCode::InvalidArgument);
        CHECK_FALSE(std::filesystem::exists(outsideDir / "notes.md"));

        // Dangling leaf symlink whose target does not exist yet must also be rejected.
        std::filesystem::create_symlink(outsideDir / "pwned.txt", outDir / "notes.md", symEc);
        REQUIRE_FALSE(symEc);

        MCPRestoreCollectionRequest leafLinkReq;
        leafLinkReq.collection = "docs";
        leafLinkReq.outputDirectory = outDir.string();
        leafLinkReq.layoutTemplate = "{name}";
        leafLinkReq.includePatterns = {"notes.md"};
        leafLinkReq.createDirs = true;
        leafLinkReq.overwrite = true;
        auto leafLinkRes = runRestore(leafLinkReq);
        REQUIRE_FALSE(leafLinkRes.has_value());
        CHECK(leafLinkRes.error().code == ErrorCode::InvalidArgument);
        CHECK_FALSE(std::filesystem::exists(outsideDir / "pwned.txt"));
    }
}

TEST_CASE("MCPServer local services: safe teardown order and race-free concurrent lazy init",
          "[mcp][handlers][lifetime][concurrency]") {
    const auto tempRoot =
        std::filesystem::temp_directory_path() /
        ("yams_mcp_concurrent_" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    const auto dataDir = tempRoot / "data";
    const auto outDir = tempRoot / "out";
    std::filesystem::create_directories(dataDir);

    struct Cleanup {
        std::filesystem::path root;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(root, ec);
        }
    } cleanup{tempRoot};

    {
        auto storeRes = api::ContentStoreBuilder()
                            .withStoragePath(dataDir)
                            .withChunkSize(65536)
                            .withCompression(false)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        auto store = std::move(storeRes).value();

        metadata::ConnectionPoolConfig poolCfg{};
        poolCfg.minConnections = 1;
        poolCfg.maxConnections = 4;
        metadata::ConnectionPool pool((dataDir / "yams.db").string(), poolCfg);
        REQUIRE(pool.initialize().has_value());
        metadata::MetadataRepository repo(pool);

        const std::string payload = "concurrent-init-doc";
        auto putRes = store->storeBytes(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(payload.data()), payload.size()));
        REQUIRE(putRes.has_value());

        metadata::DocumentInfo doc;
        doc.fileName = "alpha.txt";
        doc.filePath = "/alpha.txt";
        doc.fileExtension = ".txt";
        doc.sha256Hash = putRes.value().contentHash;
        doc.mimeType = "text/plain";
        doc.fileSize = static_cast<int64_t>(payload.size());
        auto idRes = repo.insertDocument(doc);
        REQUIRE(idRes.has_value());
        REQUIRE(repo.setMetadata(idRes.value(), "collection", metadata::MetadataValue("local_only"))
                    .has_value());
    }

    SECTION("construction, lazy local init, and destruction tear down pool after repository") {
        // Construct on the stack and destroy directly without resetting dataDir first.
        MCPServer server(std::make_unique<NullMcpTransport>());
        server.testSetDaemonClientDataDir(dataDir);

        auto recent = server.testReadResource("yams://recent");
        REQUIRE(recent.contains("contents"));
        CHECK(recent["contents"][0]["text"].get<std::string>().find("alpha.txt") !=
              std::string::npos);

        auto stats = server.testReadResource("yams://stats");
        REQUIRE(stats.contains("contents"));
        CHECK(stats["contents"][0]["text"].get<std::string>().find("totalObjects") !=
              std::string::npos);
    }

    SECTION("concurrent cold-start lazy init and handlers are race-free") {
        MCPServer server(std::make_unique<NullMcpTransport>());
        server.testSetDaemonClientDataDir(dataDir);

        constexpr int kThreads = 6;
        constexpr int kIterations = 4;
        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::atomic<int> failures{0};
        std::vector<std::thread> workers;
        workers.reserve(kThreads);

        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t]() {
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (int i = 0; i < kIterations; ++i) {
                    if ((t + i) % 4 == 0) {
                        auto r = server.testReadResource("yams://recent");
                        if (!r.contains("contents") ||
                            r["contents"][0]["text"].get<std::string>().find("alpha.txt") ==
                                std::string::npos) {
                            failures.fetch_add(1, std::memory_order_relaxed);
                        }
                    } else if ((t + i) % 4 == 1) {
                        auto s = server.testReadResource("yams://stats");
                        if (!s.contains("contents") ||
                            s["contents"][0]["text"].get<std::string>().find("totalObjects") ==
                                std::string::npos) {
                            failures.fetch_add(1, std::memory_order_relaxed);
                        }
                    } else if ((t + i) % 4 == 2) {
                        MCPRestoreCollectionRequest req;
                        req.collection = "local_only";
                        req.outputDirectory = outDir.string();
                        req.layoutTemplate = "{name}";
                        req.dryRun = true;
                        auto fut = boost::asio::co_spawn(
                            yams::daemon::GlobalIOContext::global_executor(),
                            [&server, req]()
                                -> boost::asio::awaitable<Result<MCPRestoreCollectionResponse>> {
                                co_return co_await server.testHandleRestoreCollection(req);
                            },
                            boost::asio::use_future);
                        if (fut.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
                            failures.fetch_add(1, std::memory_order_relaxed);
                        } else {
                            auto res = fut.get();
                            if (!res || res.value().filesRestored != 1) {
                                failures.fetch_add(1, std::memory_order_relaxed);
                            }
                        }
                    } else {
                        MCPSessionPinRequest pinReq;
                        pinReq.path = "*nonexistent_pattern*";
                        auto fut = boost::asio::co_spawn(
                            yams::daemon::GlobalIOContext::global_executor(),
                            [&server,
                             pinReq]() -> boost::asio::awaitable<Result<MCPSessionPinResponse>> {
                                co_return co_await server.testHandleSessionPin(pinReq);
                            },
                            boost::asio::use_future);
                        if (fut.wait_for(std::chrono::seconds(5)) != std::future_status::ready ||
                            !fut.get().has_value()) {
                            failures.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                }
            });
        }

        while (ready.load(std::memory_order_acquire) < kThreads) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        for (auto& w : workers) {
            w.join();
        }
        CHECK(failures.load() == 0);
    }

    SECTION("list_collections stays daemon-routed even after lazy local services initialize") {
        TestHarness h;
        h.transport->on<MetadataValueCountsRequest>(
            [](const MetadataValueCountsRequest&) -> Result<Response> {
                MetadataValueCountsResponse resp;
                resp.valueCounts["collection"] = {{"daemon_col", 3}};
                return Response{std::move(resp)};
            });

        // Initialize local services against a DB with a distinct "local_only" collection.
        h.server->testSetDaemonClientDataDir(dataDir);
        auto recent = h.server->testReadResource("yams://recent");
        REQUIRE(recent.contains("contents"));
        CHECK(recent["contents"][0]["text"].get<std::string>().find("alpha.txt") !=
              std::string::npos);

        // Rebind daemon client to mock transport and verify list_collections still queries daemon.
        auto res = h.callQueryStep("list_collections");
        REQUIRE_FALSE(isQueryStepError(res));
        auto data = extractData(res);
        REQUIRE(data["collections"].size() == 1);
        CHECK(data["collections"][0] == "daemon_col");
    }
}
