// Comprehensive edge-case and round-trip unit tests for MCP ToolRegistry and DTOs
// Targets uncovered branches in src/mcp/tool_registry.cpp and include/yams/mcp/tool_registry.h.

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include <yams/mcp/tool_registry.h>

namespace {

using yams::Error;
using yams::ErrorCode;
using yams::Result;
using yams::mcp::json;
using yams::mcp::ToolAnnotation;
using yams::mcp::ToolRegistry;
using yams::mcp::ToolWrapper;

struct SyncDummyRequest {
    using RequestType = SyncDummyRequest;

    int value = 0;

    static SyncDummyRequest fromJson(const json& j) {
        if (!j.contains("value")) {
            throw nlohmann::json::type_error::create(302, "missing value", &j);
        }
        SyncDummyRequest req;
        req.value = j.at("value").get<int>();
        return req;
    }

    json toJson() const { return json{{"value", value}}; }
};

struct SyncDummyResponse {
    using ResponseType = SyncDummyResponse;

    int value = 0;

    static SyncDummyResponse fromJson(const json& j) {
        SyncDummyResponse resp;
        resp.value = j.value("value", 0);
        return resp;
    }

    json toJson() const { return json{{"value", value}}; }
};

json runAsyncCall(ToolRegistry& registry, std::string_view name, json args) {
    boost::asio::io_context io;
    auto future = boost::asio::co_spawn(io, registry.callTool(name, std::move(args)),
                                        boost::asio::use_future);
    io.run();
    return future.get();
}

} // namespace

TEST_CASE("MCP ToolRegistry helpers - tolerant numeric parsing and query normalization edge cases",
          "[mcp][dto][helpers][catch2][tool_registry_edge]") {
    using yams::mcp::MCPSearchRequest;

    // Invalid/empty/wrong-type strings and values fall back to defaults
    const auto fallback = MCPSearchRequest::fromJson(json{{"query", "  \t\r\n  "},
                                                          {"limit", ""},
                                                          {"similarity", ""},
                                                          {"context", ""},
                                                          {"before_context", "not-a-number"},
                                                          {"after_context", json::array()}});
    CHECK(fallback.query.empty());
    CHECK(fallback.limit == 10u);
    CHECK(fallback.similarity == Catch::Approx(0.7f));
    CHECK(fallback.context == 0);
    CHECK(fallback.beforeContext == 0);
    CHECK(fallback.afterContext == 0);

    const auto badStrings = MCPSearchRequest::fromJson(json{{"query", "\tfoo\r\n  bar\tbaz  "},
                                                            {"limit", "nope"},
                                                            {"similarity", "nope"},
                                                            {"before_context", json::object()},
                                                            {"after_context", true}});
    CHECK(badStrings.query == "foo bar baz");
    CHECK(badStrings.limit == 10u);
    CHECK(badStrings.similarity == Catch::Approx(0.7f));
    CHECK(badStrings.beforeContext == 0);
    CHECK(badStrings.afterContext == 0);

    // Wrong JSON types for parse_size_tolerant and parse_double_tolerant
    const auto wrongTypes = MCPSearchRequest::fromJson(
        json{{"query", "ok"}, {"limit", false}, {"similarity", json::array({1})}});
    CHECK(wrongTypes.limit == 10u);
    CHECK(wrongTypes.similarity == Catch::Approx(0.7f));

    // Signed integer for parse_size_tolerant and float for parse_double_tolerant
    const auto signedAndFloat = MCPSearchRequest::fromJson(
        json{{"query", "q"}, {"limit", static_cast<int64_t>(-1)}, {"similarity", 0.85}});
    CHECK(signedAndFloat.limit == static_cast<size_t>(int64_t{-1}));
    CHECK(signedAndFloat.similarity == Catch::Approx(0.85f));
}

TEST_CASE("MCP ToolRegistry helpers - retrieval reference hydration hex validation",
          "[mcp][dto][retrieval-reference][catch2][tool_registry_edge]") {
    using yams::mcp::MCPSearchResponse;

    const std::string validHex = "0123456789abcdefABCDEF0123456789abcdefABCDEF0123456789abcdef0123";
    REQUIRE(validHex.size() == 64);

    const std::string shortHex(63, 'a');
    const std::string longHex(65, 'a');
    const std::string nonHex64 = std::string(63, 'a') + "g";

    MCPSearchResponse resp;
    resp.total = 4;
    resp.type = "hybrid";

    auto addItem = [&](const std::string& id, const std::string& hash) {
        MCPSearchResponse::Result r;
        r.id = id;
        r.hash = hash;
        resp.results.push_back(std::move(r));
    };

    addItem("valid", validHex);
    addItem("short", shortHex);
    addItem("long", longHex);
    addItem("nonhex", nonHex64);

    const json out = resp.toJson();
    REQUIRE(out["results"].size() == 4);

    CHECK(out["results"][0]["hash"] == validHex);
    REQUIRE(out["results"][0]["hydration"].is_object());
    CHECK(out["results"][0]["hydration"]["method"] == "get");
    CHECK(out["results"][0]["hydration"]["hash"] == validHex);
    CHECK(out["results"][0]["hydration"]["include_content"] == true);
    CHECK(out["results"][0]["hydration"]["scope"] == "current_corpus");

    CHECK(out["results"][1]["hash"] == shortHex);
    CHECK(out["results"][1]["hydration"].is_null());

    CHECK(out["results"][2]["hash"] == longHex);
    CHECK(out["results"][2]["hydration"].is_null());

    CHECK(out["results"][3]["hash"] == nonHex64);
    CHECK(out["results"][3]["hydration"].is_null());
}

TEST_CASE("MCP DTO - SearchRequest and SearchResponse complete field round-trip",
          "[mcp][dto][search][catch2][tool_registry_edge]") {
    using yams::mcp::MCPSearchRequest;
    using yams::mcp::MCPSearchResponse;

    MCPSearchRequest req;
    req.query = "alpha beta";
    req.limit = 25;
    req.fuzzy = true;
    req.similarity = 0.8f;
    req.hash = std::string(64, 'f');
    req.type = "semantic";
    req.verbose = true;
    req.pathsOnly = true;
    req.lineNumbers = true;
    req.beforeContext = 2;
    req.afterContext = 4;
    req.context = 0;
    req.colorMode = "always";
    req.pathPattern = "src/**";
    req.includePatterns = {"*.cpp", "*.h"};
    req.tags = {"core", "mcp"};
    req.matchAllTags = true;
    req.includeDiff = true;
    req.cwd = "/repo";

    const json reqJson = req.toJson();
    const auto reqBack = MCPSearchRequest::fromJson(reqJson);
    CHECK(reqBack.query == req.query);
    CHECK(reqBack.limit == 25u);
    CHECK(reqBack.fuzzy);
    CHECK(reqBack.similarity == Catch::Approx(0.8f));
    CHECK(reqBack.hash == req.hash);
    CHECK(reqBack.type == "semantic");
    CHECK(reqBack.verbose);
    CHECK(reqBack.pathsOnly);
    CHECK(reqBack.lineNumbers);
    CHECK(reqBack.beforeContext == 2);
    CHECK(reqBack.afterContext == 4);
    CHECK(reqBack.colorMode == "always");
    CHECK(reqBack.pathPattern == "src/**");
    CHECK(reqBack.includePatterns == req.includePatterns);
    CHECK(reqBack.tags == req.tags);
    CHECK(reqBack.matchAllTags);
    CHECK(reqBack.includeDiff);
    CHECK(reqBack.cwd == "/repo");

    const json respJson = {
        {"total", 1},
        {"type", "hybrid"},
        {"execution_time_ms", 42},
        {"trace_id", "trace-99"},
        {"query_info", "expanded=true"},
        {"search_stats", json{{"engine", "hybrid"}, {"ignored_num", 123}}},
        {"results", json::array({json{{"id", "1"},
                                      {"hash", 999}, // non-string hash ignored
                                      {"title", "Title"},
                                      {"path", "a/b.cpp"},
                                      {"score", 0.95},
                                      {"snippet", "hit"},
                                      {"line_start", nullptr},
                                      {"line_end", nullptr},
                                      {"char_start", nullptr},
                                      {"char_end", nullptr},
                                      {"score_breakdown", json{{"vector_score", 0.4},
                                                               {"keyword_score", 0.3},
                                                               {"kg_entity_score", 0.2},
                                                               {"structural_score", 0.1}}}}})}};

    const auto resp = MCPSearchResponse::fromJson(respJson);
    CHECK(resp.traceId == "trace-99");
    CHECK(resp.queryInfo == "expanded=true");
    REQUIRE(resp.searchStats.size() == 1);
    CHECK(resp.searchStats.at("engine") == "hybrid");
    REQUIRE(resp.results.size() == 1);
    CHECK(resp.results[0].hash.empty());
    CHECK_FALSE(resp.results[0].lineStart.has_value());
    REQUIRE(resp.results[0].kgEntityScore.has_value());
    CHECK(*resp.results[0].kgEntityScore == Catch::Approx(0.2f));
    REQUIRE(resp.results[0].keywordScore.has_value());
    CHECK(*resp.results[0].keywordScore == Catch::Approx(0.3f));

    const json serialized = resp.toJson();
    CHECK(serialized.at("trace_id") == "trace-99");
    CHECK(serialized.at("query_info") == "expanded=true");
    CHECK(serialized.at("search_stats").at("engine") == "hybrid");
    CHECK(serialized.at("results")[0].at("score_breakdown").at("kg_entity_score") ==
          Catch::Approx(0.2f));
    CHECK(serialized.at("results")[0].at("score_breakdown").at("keyword_score") ==
          Catch::Approx(0.3f));
}

TEST_CASE("MCP DTO - GrepRequest and GrepResponse optional branches and stats",
          "[mcp][dto][grep][catch2][tool_registry_edge]") {
    using yams::mcp::MCPGrepRequest;
    using yams::mcp::MCPGrepResponse;

    // Negative max_count stays unset; zero max_count is preserved
    CHECK_FALSE(
        MCPGrepRequest::fromJson(json{{"pattern", "p"}, {"max_count", -5}}).maxCount.has_value());
    const auto zeroMax = MCPGrepRequest::fromJson(json{{"pattern", "p"}, {"max_count", 0}});
    REQUIRE(zeroMax.maxCount.has_value());
    CHECK(*zeroMax.maxCount == 0);

    // Empty optional fields omitted in toJson, populated ones included
    MCPGrepRequest minimal;
    minimal.pattern = "foo";
    const json minJson = minimal.toJson();
    CHECK_FALSE(minJson.contains("name"));
    CHECK_FALSE(minJson.contains("max_count"));
    CHECK_FALSE(minJson.contains("tags"));
    CHECK_FALSE(minJson.contains("match_all_tags"));
    CHECK_FALSE(minJson.contains("session"));
    CHECK_FALSE(minJson.contains("cwd"));

    minimal.maxCount = 5;
    CHECK(minimal.toJson().at("max_count") == 5);

    // GrepResponse with query_info, search_stats (ignoring non-string), and empty vs populated
    // matches
    const json grepJson = {
        {"output", "line"},          {"match_count", 2},
        {"file_count", 1},           {"regex_matches", 2},
        {"semantic_matches", 0},     {"execution_time_ms", 15},
        {"query_info", "fast_path"}, {"search_stats", json{{"mode", "regex"}, {"skip", 42}}},
    };
    const auto resp = MCPGrepResponse::fromJson(grepJson);
    CHECK(resp.queryInfo == "fast_path");
    REQUIRE(resp.searchStats.size() == 1);
    CHECK(resp.searchStats.at("mode") == "regex");
    CHECK(resp.matches.empty());

    const json respOut = resp.toJson();
    CHECK(respOut.at("query_info") == "fast_path");
    CHECK(respOut.at("search_stats").at("mode") == "regex");
    CHECK_FALSE(respOut.contains("matches"));
    CHECK_FALSE(respOut.contains("output_truncated"));
    CHECK_FALSE(respOut.contains("output_max_bytes"));
}

TEST_CASE("MCP DTO - DownloadRequest, DownloadResponse, and DownloadJobs full round-trip",
          "[mcp][dto][download][catch2][tool_registry_edge]") {
    using yams::mcp::MCPDownloadJobResponse;
    using yams::mcp::MCPDownloadJobsRequest;
    using yams::mcp::MCPDownloadJobsResponse;
    using yams::mcp::MCPDownloadRequest;
    using yams::mcp::MCPDownloadResponse;
    using yams::mcp::MCPListDownloadJobsResponse;

    // MCPDownloadRequest metadata edge cases (bool false, uint64_t > INT64_MAX) + toJson
    const json dlReqIn = {
        {"url", "https://example.com/file.bin"},
        {"headers", json::array({"X-Test: 1"})},
        {"checksum", "sha256:abc"},
        {"concurrency", 8},
        {"chunk_size_bytes", 1024},
        {"timeout_ms", 5000},
        {"resume", false},
        {"proxy", "http://127.0.0.1:8080"},
        {"follow_redirects", false},
        {"store_only", false},
        {"export_path", "/tmp/out.bin"},
        {"overwrite", "always"},
        {"post_index", false},
        {"tags", json::array({"dl", "bin"})},
        {"metadata", json{{"flag_false", false},
                          {"neg_i64", -42},
                          {"big_u64", std::numeric_limits<uint64_t>::max()},
                          {"null_val", nullptr}}},
        {"collection", "downloads"},
        {"snapshot_id", "snap-1"},
        {"snapshot_label", "v1"},
    };
    const auto dlReq = MCPDownloadRequest::fromJson(dlReqIn);
    CHECK(dlReq.metadata.at("flag_false") == "false");
    CHECK(dlReq.metadata.at("neg_i64") == "-42");
    CHECK(dlReq.metadata.at("big_u64") == std::to_string(std::numeric_limits<uint64_t>::max()));
    CHECK(dlReq.metadata.at("null_val") == "null");

    const json dlReqOut = dlReq.toJson();
    CHECK(dlReqOut.at("url") == "https://example.com/file.bin");
    CHECK(dlReqOut.at("concurrency") == 8);
    CHECK(dlReqOut.at("chunk_size_bytes") == 1024);
    CHECK(dlReqOut.at("overwrite") == "always");
    CHECK(dlReqOut.at("post_index") == false);
    CHECK(dlReqOut.at("collection") == "downloads");
    CHECK(dlReqOut.at("snapshot_id") == "snap-1");
    CHECK(dlReqOut.at("snapshot_label") == "v1");
    CHECK(dlReqOut.at("metadata").at("flag_false") == "false");

    // MCPDownloadResponse all 6 optional fields
    const json dlRespIn = {
        {"url", "https://example.com/paper.pdf"},
        {"hash", std::string(64, 'a')},
        {"stored_path", "/store/paper.pdf"},
        {"size_bytes", 4096},
        {"success", true},
        {"indexed", true},
        {"http_status", 200},
        {"etag", "\"v1\""},
        {"last_modified", "Wed, 21 Oct 2025 07:28:00 GMT"},
        {"checksum_ok", true},
        {"content_type", "application/pdf"},
        {"suggested_name", "paper.pdf"},
    };
    const auto dlResp = MCPDownloadResponse::fromJson(dlRespIn);
    REQUIRE(dlResp.httpStatus.has_value());
    CHECK(*dlResp.httpStatus == 200);
    REQUIRE(dlResp.etag.has_value());
    CHECK(*dlResp.etag == "\"v1\"");
    REQUIRE(dlResp.lastModified.has_value());
    CHECK(*dlResp.lastModified == "Wed, 21 Oct 2025 07:28:00 GMT");
    REQUIRE(dlResp.checksumOk.has_value());
    CHECK(*dlResp.checksumOk == true);
    REQUIRE(dlResp.contentType.has_value());
    CHECK(*dlResp.contentType == "application/pdf");
    REQUIRE(dlResp.suggestedName.has_value());
    CHECK(*dlResp.suggestedName == "paper.pdf");
    CHECK(dlResp.toJson() == dlRespIn);

    // MCPListDownloadJobsResponse ignores non-object elements
    const auto listJobs = MCPListDownloadJobsResponse::fromJson(
        json{{"jobs", json::array({"bad", 42, json{{"job_id", "j1"}, {"state", "done"}}})}});
    REQUIRE(listJobs.jobs.size() == 1);
    CHECK(listJobs.jobs[0].jobId == "j1");

    // MCPDownloadJobsRequest defaults and explicit values
    const auto jobsReqDef = MCPDownloadJobsRequest::fromJson(json::object());
    CHECK(jobsReqDef.action == "status");
    CHECK(jobsReqDef.jobId.empty());

    const auto jobsReq =
        MCPDownloadJobsRequest::fromJson(json{{"action", "cancel"}, {"job_id", "job-9"}});
    CHECK(jobsReq.action == "cancel");
    CHECK(jobsReq.jobId == "job-9");
    CHECK(jobsReq.toJson() == json{{"action", "cancel"}, {"job_id", "job-9"}});

    // MCPDownloadJobsResponse empty, single job, and multiple jobs (ignoring non-objects)
    const auto emptyJobsResp = MCPDownloadJobsResponse::fromJson(json{{"action", "list"}});
    const json emptyJobsJson = emptyJobsResp.toJson();
    CHECK(emptyJobsJson.at("action") == "list");
    CHECK_FALSE(emptyJobsJson.contains("job"));
    CHECK_FALSE(emptyJobsJson.contains("jobs"));

    const json fullJobsIn = {
        {"action", "status"},
        {"job", json{{"job_id", "job-1"}, {"state", "running"}}},
        {"jobs", json::array({123, json{{"job_id", "job-2"}, {"state", "completed"}}})},
    };
    const auto fullJobs = MCPDownloadJobsResponse::fromJson(fullJobsIn);
    CHECK(fullJobs.action == "status");
    CHECK(fullJobs.job.jobId == "job-1");
    REQUIRE(fullJobs.jobs.size() == 1);
    CHECK(fullJobs.jobs[0].jobId == "job-2");

    const json fullJobsOut = fullJobs.toJson();
    REQUIRE(fullJobsOut.contains("job"));
    CHECK(fullJobsOut.at("job").at("job_id") == "job-1");
    REQUIRE(fullJobsOut.contains("jobs"));
    REQUIRE(fullJobsOut.at("jobs").size() == 1);
    CHECK(fullJobsOut.at("jobs")[0].at("job_id") == "job-2");
}

TEST_CASE("MCP DTO - StoreDocumentRequest normalization edge cases and StoreDocumentResponse",
          "[mcp][dto][store][catch2][tool_registry_edge]") {
    using yams::mcp::MCPStoreDocumentRequest;
    using yams::mcp::MCPStoreDocumentResponse;

    // Non-object input returns inputError
    CHECK(MCPStoreDocumentRequest::fromJson(json::array())
              .inputError.find("expects params to be "
                               "an object") != std::string::npos);
    CHECK(MCPStoreDocumentRequest::fromJson(json("scalar"))
              .inputError.find("expects params to be "
                               "an object") != std::string::npos);

    // directory_path / directoryPath preserve explicit recursive=false
    const auto dirFalse1 = MCPStoreDocumentRequest::fromJson(
        json{{"directory_path", "/tmp/dir"}, {"recursive", false}});
    CHECK(dirFalse1.inputError.empty());
    CHECK(dirFalse1.path == "/tmp/dir");
    CHECK_FALSE(dirFalse1.recursive);

    const auto dirFalse2 = MCPStoreDocumentRequest::fromJson(
        json{{"directoryPath", "/tmp/dir2"}, {"recursive", false}});
    CHECK(dirFalse2.inputError.empty());
    CHECK(dirFalse2.path == "/tmp/dir2");
    CHECK_FALSE(dirFalse2.recursive);

    // paths as single string, empty array, or array with empty/non-string entries
    const auto singlePathStr = MCPStoreDocumentRequest::fromJson(json{{"paths", "/tmp/solo.txt"}});
    CHECK(singlePathStr.inputError.empty());
    CHECK(singlePathStr.path == "/tmp/solo.txt");

    const auto filteredToOne =
        MCPStoreDocumentRequest::fromJson(json{{"paths", json::array({"", 42, "/tmp/only.txt"})}});
    CHECK(filteredToOne.inputError.empty());
    CHECK(filteredToOne.path == "/tmp/only.txt");

    const auto emptyPaths = MCPStoreDocumentRequest::fromJson(json{{"paths", json::array()}});
    CHECK(emptyPaths.inputError.find("one 'path' per call") != std::string::npos);

    // Empty expect_hash stays nullopt and is omitted from toJson; metadata is preserved
    const auto reqWithMeta = MCPStoreDocumentRequest::fromJson(json{{"content", "body"},
                                                                    {"name", "note.md"},
                                                                    {"expect_hash", ""},
                                                                    {"metadata", json{{"k", "v"}}},
                                                                    {"tags", json::array({"t1"})}});
    CHECK(reqWithMeta.inputError.empty());
    CHECK_FALSE(reqWithMeta.expectHash.has_value());
    CHECK(reqWithMeta.metadata == json{{"k", "v"}});
    const json reqOut = reqWithMeta.toJson();
    CHECK_FALSE(reqOut.contains("expect_hash"));
    CHECK(reqOut.at("metadata") == json{{"k", "v"}});

    // MCPStoreDocumentResponse round-trip
    const json storeRespIn = {
        {"hash", std::string(64, 'b')}, {"bytes_stored", 512}, {"bytes_deduped", 128}};
    const auto storeResp = MCPStoreDocumentResponse::fromJson(storeRespIn);
    CHECK(storeResp.hash == std::string(64, 'b'));
    CHECK(storeResp.bytesStored == 512u);
    CHECK(storeResp.bytesDeduped == 128u);
    CHECK(storeResp.toJson() == storeRespIn);
}

TEST_CASE("MCP DTO - RetrieveDocumentRequest version clamping and Response metadata filtering",
          "[mcp][dto][retrieve][catch2][tool_registry_edge]") {
    using yams::mcp::MCPRetrieveDocumentRequest;
    using yams::mcp::MCPRetrieveDocumentResponse;

    // Unsigned version > INT64_MAX clamps to INT64_MAX; negative signed version is preserved
    const auto clamped = MCPRetrieveDocumentRequest::fromJson(
        json{{"name", "a.md"}, {"version", std::numeric_limits<uint64_t>::max()}});
    REQUIRE(clamped.version.has_value());
    CHECK(*clamped.version == std::numeric_limits<int64_t>::max());

    const auto negativeVer =
        MCPRetrieveDocumentRequest::fromJson(json{{"name", "a.md"}, {"version", -2}});
    REQUIRE(negativeVer.version.has_value());
    CHECK(*negativeVer.version == -2);

    // Null or non-numeric version stays unset
    CHECK_FALSE(
        MCPRetrieveDocumentRequest::fromJson(json{{"version", nullptr}}).version.has_value());
    CHECK_FALSE(MCPRetrieveDocumentRequest::fromJson(json{{"version", "2"}}).version.has_value());

    // Non-string metadata values and non-array related are ignored
    const auto resp = MCPRetrieveDocumentResponse::fromJson(
        json{{"hash", "h1"},
             {"metadata", json{{"ok", "yes"}, {"num", 7}, {"nil", nullptr}}},
             {"related", "not-array"}});
    REQUIRE(resp.metadata.size() == 1);
    CHECK(resp.metadata.at("ok") == "yes");
    CHECK(resp.related.empty());
}

TEST_CASE("MCP DTO - ListDocumentsRequest null metadata_filters and ListDocumentsResponse",
          "[mcp][dto][list][catch2][tool_registry_edge]") {
    using yams::mcp::MCPListDocumentsRequest;
    using yams::mcp::MCPListDocumentsResponse;

    const auto listReq = MCPListDocumentsRequest::fromJson(
        json{{"metadata_filters", json{{"s", "val"}, {"n", 5}, {"skip", nullptr}}}});
    REQUIRE(listReq.metadataFilters.size() == 2);
    CHECK(listReq.metadataFilters.at("s") == "val");
    CHECK(listReq.metadataFilters.at("n") == "5");

    // Empty ListDocumentsResponse omits query_info and list_stats
    const auto emptyResp =
        MCPListDocumentsResponse::fromJson(json{{"documents", "not-an-array"}, {"total", 0}});
    CHECK(emptyResp.documents.empty());
    const json emptyOut = emptyResp.toJson();
    CHECK(emptyOut.at("total") == 0);
    CHECK_FALSE(emptyOut.contains("query_info"));
    CHECK_FALSE(emptyOut.contains("list_stats"));

    // Populated ListDocumentsResponse
    const json fullIn = {
        {"documents", json::array({json{{"name", "a.md"}}, json{{"name", "b.md"}}})},
        {"total", 2},
        {"query_info", "limit=10"},
        {"list_stats", json{{"source", "daemon"}, {"ignored", 99}}},
    };
    const auto fullResp = MCPListDocumentsResponse::fromJson(fullIn);
    REQUIRE(fullResp.documents.size() == 2);
    CHECK(fullResp.total == 2u);
    CHECK(fullResp.queryInfo == "limit=10");
    REQUIRE(fullResp.listStats.size() == 1);
    CHECK(fullResp.listStats.at("source") == "daemon");

    const json fullOut = fullResp.toJson();
    CHECK(fullOut.at("documents").size() == 2);
    CHECK(fullOut.at("query_info") == "limit=10");
    CHECK(fullOut.at("list_stats").at("source") == "daemon");
}

TEST_CASE("MCP DTO - Session Pin/Unpin, Status, Doctor, and Session Start/Stop/Watch DTOs",
          "[mcp][dto][session][status][doctor][catch2][tool_registry_edge]") {
    using yams::mcp::MCPDoctorRequest;
    using yams::mcp::MCPDoctorResponse;
    using yams::mcp::MCPSessionPinRequest;
    using yams::mcp::MCPSessionPinResponse;
    using yams::mcp::MCPSessionStartResponse;
    using yams::mcp::MCPSessionStopRequest;
    using yams::mcp::MCPSessionStopResponse;
    using yams::mcp::MCPSessionUnpinRequest;
    using yams::mcp::MCPSessionUnpinResponse;
    using yams::mcp::MCPSessionWatchRequest;
    using yams::mcp::MCPSessionWatchResponse;
    using yams::mcp::MCPStatusRequest;
    using yams::mcp::MCPStatusResponse;

    // SessionPinRequest/Response
    const json pinIn = {
        {"path", "src/main.cpp"}, {"tags", json::array({"hot"})}, {"metadata", json{{"a", "b"}}}};
    const auto pinReq = MCPSessionPinRequest::fromJson(pinIn);
    CHECK(pinReq.toJson() == pinIn);

    const auto pinResp = MCPSessionPinResponse::fromJson(json{{"updated", 3}});
    CHECK(pinResp.updated == 3u);
    CHECK(pinResp.toJson() == json{{"updated", 3}});

    // SessionUnpinRequest/Response
    const auto unpinReq = MCPSessionUnpinRequest::fromJson(json{{"path", "src/main.cpp"}});
    CHECK(unpinReq.path == "src/main.cpp");
    CHECK(unpinReq.toJson() == json{{"path", "src/main.cpp"}});

    const auto unpinResp = MCPSessionUnpinResponse::fromJson(json{{"updated", 1}});
    CHECK(unpinResp.updated == 1u);
    CHECK(unpinResp.toJson() == json{{"updated", 1}});

    // Status Request/Response
    const auto statusReq = MCPStatusRequest::fromJson(json{{"detailed", true}});
    CHECK(statusReq.detailed);
    CHECK(statusReq.toJson() == json{{"detailed", true}});

    const json statusRespIn = {
        {"running", true},
        {"ready", true},
        {"overallStatus", "ok"},
        {"lifecycleState", "ready"},
        {"lastError", ""},
        {"version", "0.25.0"},
        {"uptimeSeconds", 120},
        {"requestsProcessed", 55},
        {"activeConnections", 2},
        {"memoryUsageMb", 42.5},
        {"cpuUsagePercent", 3.25},
        {"counters", json{{"search", 10}}},
        {"readinessStates", json{{"db", true}}},
        {"initProgress", json{{"pct", 100}}},
    };
    const auto statusResp = MCPStatusResponse::fromJson(statusRespIn);
    CHECK(statusResp.toJson() == statusRespIn);

    // Doctor Request/Response
    const auto docReq = MCPDoctorRequest::fromJson(json{{"verbose", false}});
    CHECK_FALSE(docReq.verbose);
    CHECK(docReq.toJson() == json{{"verbose", false}});

    const json docRespIn = {{"summary", "healthy"},
                            {"issues", json::array({"none"})},
                            {"details", json{{"checks", 5}}}};
    const auto docResp = MCPDoctorResponse::fromJson(docRespIn);
    CHECK(docResp.toJson() == docRespIn);

    // SessionStartResponse, SessionStopRequest/Response, SessionWatch disable/Response
    const auto startResp =
        MCPSessionStartResponse::fromJson(json{{"name", "s1"}, {"warmed_count", 12}});
    CHECK(startResp.toJson() == json{{"name", "s1"}, {"warmed_count", 12}});

    const auto stopReq = MCPSessionStopRequest::fromJson(json{{"name", "s1"}, {"clear", false}});
    CHECK(stopReq.toJson() == json{{"name", "s1"}, {"clear", false}});

    const auto stopResp = MCPSessionStopResponse::fromJson(json{{"name", "s1"}, {"cleared", true}});
    CHECK(stopResp.toJson() == json{{"name", "s1"}, {"cleared", true}});

    const auto watchDisable = MCPSessionWatchRequest::fromJson(
        json{{"session", "s1"}, {"root", "/r"}, {"disable", true}});
    CHECK_FALSE(watchDisable.enable);
    CHECK(watchDisable.toJson().at("enable") == false);

    const json watchRespIn = {{"session", "s1"},    {"root", "/r"},    {"enabled", true},
                              {"interval_ms", 250}, {"created", true}, {"selector_added", true}};
    const auto watchResp = MCPSessionWatchResponse::fromJson(watchRespIn);
    CHECK(watchResp.toJson() == watchRespIn);
}

TEST_CASE("MCP DTO - FileHistory, Diff, Stats, AddDirectory, DeleteByName, UpdateMetadata toJson",
          "[mcp][dto][misc][catch2][tool_registry_edge]") {
    using yams::mcp::MCPAddDirectoryRequest;
    using yams::mcp::MCPAddDirectoryResponse;
    using yams::mcp::MCPDeleteByNameRequest;
    using yams::mcp::MCPDeleteByNameResponse;
    using yams::mcp::MCPDiffRequest;
    using yams::mcp::MCPDiffResponse;
    using yams::mcp::MCPFileHistoryRequest;
    using yams::mcp::MCPFileHistoryResponse;
    using yams::mcp::MCPStatsRequest;
    using yams::mcp::MCPUpdateMetadataRequest;

    // FileHistory fallback to "path" + non-object version entry + omitted empty message
    CHECK(MCPFileHistoryRequest::fromJson(json{{"path", "a/b.txt"}}).filepath == "a/b.txt");
    const auto fhResp =
        MCPFileHistoryResponse::fromJson(json{{"filepath", "a/b.txt"},
                                              {"found", false},
                                              {"total_versions", 0},
                                              {"versions", json::array({"bad", 1})}});
    CHECK(fhResp.versions.empty());
    CHECK_FALSE(fhResp.toJson().contains("message"));

    // DiffRequest fallback to "filepath" + non-numeric versions + omitted optionals
    const auto diffReq = MCPDiffRequest::fromJson(json{{"filepath", "x.md"},
                                                       {"from_version", "bad"},
                                                       {"to_version", nullptr},
                                                       {"hash_a", "aaa"},
                                                       {"hash_b", "bbb"}});
    CHECK(diffReq.name == "x.md");
    CHECK_FALSE(diffReq.fromVersion.has_value());
    CHECK_FALSE(diffReq.toVersion.has_value());
    const json diffReqJson = diffReq.toJson();
    CHECK_FALSE(diffReqJson.contains("from_version"));
    CHECK_FALSE(diffReqJson.contains("to_version"));
    CHECK(diffReqJson.at("hash_a") == "aaa");
    CHECK(diffReqJson.at("hash_b") == "bbb");

    // DiffResponse with non-object from/to and non-array hunks
    const auto diffResp = MCPDiffResponse::fromJson(
        json{{"mode", "version"}, {"from", "bad"}, {"to", 1}, {"hunks", "bad"}});
    CHECK(diffResp.from.empty());
    CHECK(diffResp.to.empty());
    CHECK(diffResp.hunks.empty());

    // StatsRequest
    const auto statsReq = MCPStatsRequest::fromJson(json{{"file_types", true}, {"verbose", true}});
    CHECK(statsReq.fileTypes);
    CHECK(statsReq.verbose);
    CHECK(statsReq.toJson() == json{{"file_types", true}, {"verbose", true}});

    // AddDirectoryRequest / Response toJson
    const json addDirIn = {{"directory_path", "/repo"},
                           {"collection", "c1"},
                           {"include_patterns", json::array({"*.cpp"})},
                           {"exclude_patterns", json::array({"build/**"})},
                           {"metadata", json{{"team", "core"}}},
                           {"recursive", true},
                           {"follow_symlinks", false},
                           {"snapshot_id", "s1"},
                           {"snapshot_label", "l1"},
                           {"tags", json::array({"code"})}};
    CHECK(MCPAddDirectoryRequest::fromJson(addDirIn).toJson() == addDirIn);

    const json addDirRespIn = {{"directory_path", "/repo"},
                               {"collection", "c1"},
                               {"files_processed", 4},
                               {"files_indexed", 3},
                               {"files_skipped", 1},
                               {"files_failed", 0},
                               {"results", json::array({json{{"file", "a.cpp"}}})}};
    CHECK(MCPAddDirectoryResponse::fromJson(addDirRespIn).toJson() == addDirRespIn);

    // DeleteByNameRequest / Response toJson
    const json delReqIn = {{"name", "a.md"},
                           {"names", json::array({"b.md"})},
                           {"pattern", "*.tmp"},
                           {"dry_run", true}};
    CHECK(MCPDeleteByNameRequest::fromJson(delReqIn).toJson() == delReqIn);

    const json delRespIn = {
        {"deleted", json::array({"a.md", "b.md"})}, {"count", 2}, {"dry_run", true}};
    CHECK(MCPDeleteByNameResponse::fromJson(delRespIn).toJson() == delRespIn);

    // UpdateMetadataRequest toJson
    const json updReqIn = {{"hash", "h1"},
                           {"name", "n1"},
                           {"path", "p1"},
                           {"names", json::array({"n2"})},
                           {"pattern", "*.md"},
                           {"latest", true},
                           {"oldest", false},
                           {"metadata", json{{"k", "v"}}},
                           {"tags", json::array({"t1"})},
                           {"remove_tags", json::array({"t0"})},
                           {"dry_run", true}};
    CHECK(MCPUpdateMetadataRequest::fromJson(updReqIn).toJson() == updReqIn);
}

TEST_CASE("MCP DTO - Restore, ListCollections, and ListSnapshots complete round-trip",
          "[mcp][dto][restore][collections][snapshots][catch2][tool_registry_edge]") {
    using yams::mcp::MCPListCollectionsRequest;
    using yams::mcp::MCPListCollectionsResponse;
    using yams::mcp::MCPListSnapshotsRequest;
    using yams::mcp::MCPListSnapshotsResponse;
    using yams::mcp::MCPRestoreCollectionRequest;
    using yams::mcp::MCPRestoreCollectionResponse;
    using yams::mcp::MCPRestoreRequest;
    using yams::mcp::MCPRestoreResponse;
    using yams::mcp::MCPRestoreSnapshotRequest;
    using yams::mcp::MCPRestoreSnapshotResponse;

    const json rcReq = {{"collection", "docs"},
                        {"output_directory", "/out"},
                        {"layout_template", "{name}"},
                        {"include_patterns", json::array({"*.md"})},
                        {"exclude_patterns", json::array({"*.bak"})},
                        {"overwrite", true},
                        {"create_dirs", false},
                        {"dry_run", true}};
    CHECK(MCPRestoreCollectionRequest::fromJson(rcReq).toJson() == rcReq);

    const json rcResp = {
        {"files_restored", 2}, {"restored_paths", json::array({"/out/a.md"})}, {"dry_run", true}};
    CHECK(MCPRestoreCollectionResponse::fromJson(rcResp).toJson() == rcResp);

    const json rsReq = {{"snapshot_id", "sid"},
                        {"snapshot_label", "v1"},
                        {"output_directory", "/out"},
                        {"layout_template", "{path}"},
                        {"include_patterns", json::array({"*.h"})},
                        {"exclude_patterns", json::array()},
                        {"overwrite", false},
                        {"create_dirs", true},
                        {"dry_run", false}};
    CHECK(MCPRestoreSnapshotRequest::fromJson(rsReq).toJson() == rsReq);
    CHECK(MCPRestoreSnapshotResponse::fromJson(rcResp).toJson() == rcResp);

    const json rReq = {{"collection", "docs"},
                       {"snapshot_id", "sid"},
                       {"snapshot_label", "v1"},
                       {"output_directory", "/out"},
                       {"layout_template", "{path}"},
                       {"include_patterns", json::array({"*"})},
                       {"exclude_patterns", json::array()},
                       {"overwrite", true},
                       {"create_dirs", true},
                       {"dry_run", false}};
    CHECK(MCPRestoreRequest::fromJson(rReq).toJson() == rReq);
    CHECK(MCPRestoreResponse::fromJson(rcResp).toJson() == rcResp);

    // ListCollections Request/Response
    CHECK(MCPListCollectionsRequest::fromJson(json{{"ignored", 1}}).toJson() == json::object());
    const json lcResp = {{"collections", json::array({"c1", "c2"})}};
    CHECK(MCPListCollectionsResponse::fromJson(lcResp).toJson() == lcResp);

    // ListSnapshots Request/Response
    const json lsReq = {{"collection", "docs"}, {"with_labels", false}};
    CHECK(MCPListSnapshotsRequest::fromJson(lsReq).toJson() == lsReq);
    CHECK(MCPListSnapshotsRequest::fromJson(json::object()).withLabels == true);

    const json lsResp = {{"snapshots", json::array({json{{"id", "s1"}, {"label", "v1"}}})}};
    CHECK(MCPListSnapshotsResponse::fromJson(lsResp).toJson() == lsResp);
    CHECK(MCPListSnapshotsResponse::fromJson(json{{"snapshots", "not-array"}}).snapshots.empty());
}

TEST_CASE("MCP DTO - SuggestContextRequest and SuggestContextResponse round-trip",
          "[mcp][dto][suggest_context][catch2][tool_registry_edge]") {
    using yams::mcp::MCPSuggestContextRequest;
    using yams::mcp::MCPSuggestContextResponse;

    const auto req = MCPSuggestContextRequest::fromJson(json{{"query", "  auth\nflow  "},
                                                             {"limit", "8"},
                                                             {"use_session", true},
                                                             {"session", "dev"},
                                                             {"global_search", true}});
    CHECK(req.query == "auth flow");
    CHECK(req.limit == 8u);
    CHECK(req.useSession);
    CHECK(req.sessionName == "dev");
    CHECK(req.globalSearch);
    CHECK(req.toJson() == json{{"query", "auth flow"},
                               {"limit", 8},
                               {"use_session", true},
                               {"session", "dev"},
                               {"global_search", true}});

    // Populated + minimal suggestion/supporting_result to cover optional emission branches
    const json respIn = {
        {"query", "auth flow"},
        {"total", 2},
        {"suggestions",
         json::array(
             {json{{"snapshot_id", "snap-1"},
                   {"label", "backend"},
                   {"directory_path", "/repo/auth"},
                   {"score", 0.92},
                   {"supporting_result_count", 1},
                   {"supporting_results", json::array({json{{"id", "d1"},
                                                            {"hash", "h1"},
                                                            {"title", "Auth"},
                                                            {"path", "auth/login.cpp"},
                                                            {"score", 0.9},
                                                            {"snippet", "verifyToken()"}}})}},
              json{{"snapshot_id", "snap-2"},
                   {"score", 0.5},
                   {"supporting_result_count", 1},
                   {"supporting_results", json::array({json{{"id", "d2"}, {"score", 0.5}}})}}})}};

    const auto resp = MCPSuggestContextResponse::fromJson(respIn);
    REQUIRE(resp.suggestions.size() == 2);
    CHECK(resp.suggestions[0].label == "backend");
    CHECK(resp.suggestions[0].directoryPath == "/repo/auth");
    REQUIRE(resp.suggestions[0].supportingResults.size() == 1);
    CHECK(resp.suggestions[0].supportingResults[0].snippet == "verifyToken()");

    const json respOut = resp.toJson();
    CHECK(respOut.at("suggestions")[0].at("label") == "backend");
    CHECK(respOut.at("suggestions")[0].at("supporting_results")[0].at("hash") == "h1");
    CHECK_FALSE(respOut.at("suggestions")[1].contains("label"));
    CHECK_FALSE(respOut.at("suggestions")[1].contains("directory_path"));
    CHECK_FALSE(respOut.at("suggestions")[1].at("supporting_results")[0].contains("hash"));
    CHECK_FALSE(respOut.at("suggestions")[1].at("supporting_results")[0].contains("title"));
    CHECK_FALSE(respOut.at("suggestions")[1].at("supporting_results")[0].contains("path"));
    CHECK_FALSE(respOut.at("suggestions")[1].at("supporting_results")[0].contains("snippet"));
}

TEST_CASE("MCP DTO - SemanticDedupeRequest and SemanticDedupeResponse round-trip",
          "[mcp][dto][semantic_dedupe][catch2][tool_registry_edge]") {
    using yams::mcp::MCPSemanticDedupeRequest;
    using yams::mcp::MCPSemanticDedupeResponse;

    const auto req = MCPSemanticDedupeRequest::fromJson(
        json{{"group_key", "grp-1"},
             {"document_ids", json::array({10, "skip", 20, false, 30})},
             {"limit", "15"}});
    CHECK(req.groupKey == "grp-1");
    CHECK(req.documentIds == std::vector<int64_t>{10, 20, 30});
    CHECK(req.limit == 15u);
    CHECK(req.toJson() ==
          json{{"group_key", "grp-1"}, {"document_ids", json::array({10, 20, 30})}, {"limit", 15}});

    const json respIn = {
        {"total", 1},
        {"groups",
         json::array({json{{"group_key", "grp-1"},
                           {"algorithm_version", "v2"},
                           {"status", "proposed"},
                           {"review_state", "pending"},
                           {"canonical_document_id", 10},
                           {"member_count", 2},
                           {"max_pair_score", 0.97},
                           {"threshold", 0.9},
                           {"evidence_json", "{}"},
                           {"members", json::array({json{{"document_id", 10},
                                                         {"role", "canonical"},
                                                         {"decision", "keep"},
                                                         {"reason", "newest"},
                                                         {"similarity_to_canonical", 1.0},
                                                         {"title_overlap", 1.0},
                                                         {"path_overlap", 1.0},
                                                         {"pair_score", 1.0}},
                                                    json{{"document_id", 20},
                                                         {"role", "duplicate"},
                                                         {"decision", "merge"},
                                                         {"reason", "near_dup"},
                                                         {"similarity_to_canonical", 0.97},
                                                         {"title_overlap", 0.9},
                                                         {"path_overlap", 0.8},
                                                         {"pair_score", 0.95}}})}}})}};

    const auto resp = MCPSemanticDedupeResponse::fromJson(respIn);
    REQUIRE(resp.groups.size() == 1);
    REQUIRE(resp.groups[0].members.size() == 2);
    CHECK(resp.groups[0].members[1].documentId == 20);
    CHECK(resp.toJson() == respIn);
}

TEST_CASE("MCP DTO - GraphRequest ingest/nav toJson and GraphResponse navResult/error branches",
          "[mcp][dto][graph][catch2][tool_registry_edge]") {
    using yams::mcp::MCPGraphRequest;
    using yams::mcp::MCPGraphResponse;

    const json graphReqIn = {
        {"action", "ingest"},
        {"symbol", "MyClass::run"},
        {"file", "src/my_class.cpp"},
        {"line", "42"},
        {"from", "caller"},
        {"to", "callee"},
        {"nodes", json::array({json{{"node_key", "n1"},
                                    {"label", "Node1"},
                                    {"type", "entity"},
                                    {"properties", json{{"ns", "test"}}}},
                               json{{"node_key", "n2"}, {"label", "Node2"}, {"type", "entity"}}})},
        {"edges",
         json::array({json{{"src_node_key", "n1"},
                           {"dst_node_key", "n2"},
                           {"relation", "links"},
                           {"weight", 0.75},
                           {"properties", json{{"k", 1}}}},
                      json{{"src_node_key", "n2"}, {"dst_node_key", "n1"}, {"relation", "back"}}})},
        {"aliases",
         json::array({json{
             {"node_key", "n1"}, {"alias", "N1"}, {"source", "manual"}, {"confidence", 0.9}}})},
        {"document_hash", std::string(64, 'e')},
        {"ns", "test"},
        {"dry_run", true},
        {"include_foreign_edges", true},
        {"strict", true},
    };

    const auto graphReq = MCPGraphRequest::fromJson(graphReqIn);
    CHECK(graphReq.symbol == "MyClass::run");
    CHECK(graphReq.file == "src/my_class.cpp");
    CHECK(graphReq.line == 42);
    CHECK(graphReq.fromSymbol == "caller");
    CHECK(graphReq.toSymbol == "callee");
    REQUIRE(graphReq.nodes.size() == 2);
    REQUIRE(graphReq.edges.size() == 2);
    REQUIRE(graphReq.aliases.size() == 1);

    const json graphReqOut = graphReq.toJson();
    REQUIRE(graphReqOut.at("nodes").size() == 2);
    CHECK(graphReqOut.at("nodes")[0].at("properties").at("ns") == "test");
    CHECK_FALSE(graphReqOut.at("nodes")[1].contains("properties"));
    REQUIRE(graphReqOut.at("edges").size() == 2);
    CHECK(graphReqOut.at("edges")[0].at("properties").at("k") == 1);
    CHECK_FALSE(graphReqOut.at("edges")[1].contains("properties"));
    REQUIRE(graphReqOut.at("aliases").size() == 1);
    CHECK(graphReqOut.at("aliases")[0].at("source") == "manual");
    CHECK(graphReqOut.at("document_hash") == std::string(64, 'e'));
    CHECK(graphReqOut.at("ns") == "test");
    CHECK(graphReqOut.at("dry_run") == true);
    CHECK(graphReqOut.at("include_foreign_edges") == true);
    CHECK(graphReqOut.at("strict") == true);

    // GraphResponse: ingest with errors + non-array unresolvedEdges/nsConflicts fallback
    {
        MCPGraphResponse resp;
        resp.action = "ingest";
        resp.success = false;
        resp.errors = {"conflict on n1"};
        resp.unresolvedEdges = json::object();
        resp.nsConflicts = nullptr;
        const json out = resp.toJson();
        CHECK(out.at("errors") == json::array({"conflict on n1"}));
        CHECK(out.at("unresolved_edges").is_array());
        CHECK(out.at("unresolved_edges").empty());
        CHECK(out.at("ns_conflicts").is_array());
        CHECK(out.at("ns_conflicts").empty());
    }

    // GraphResponse: remove with errors
    {
        MCPGraphResponse resp;
        resp.action = "remove";
        resp.success = false;
        resp.errors = {"missing ns"};
        const json out = resp.toJson();
        CHECK(out.at("errors") == json::array({"missing ns"}));
    }

    // GraphResponse: navResult branch (with and without warning)
    {
        MCPGraphResponse resp;
        resp.action = "lookup";
        resp.navResult = json{{"definitions", json::array({json{{"file", "a.cpp"}}})}};
        resp.kgAvailable = true;
        const json outNoWarn = resp.toJson();
        CHECK(outNoWarn.at("action") == "lookup");
        CHECK(outNoWarn.at("definitions").size() == 1);
        CHECK(outNoWarn.at("kg_available") == true);
        CHECK_FALSE(outNoWarn.contains("warning"));

        resp.warning = "partial index";
        const json outWarn = resp.toJson();
        CHECK(outWarn.at("warning") == "partial index");
    }
}

TEST_CASE("MCP ToolRegistry header helpers, ToolWrapper, and full annotation/hasTool behavior",
          "[mcp][registry][helpers][catch2][tool_registry_edge]") {
    // Content builders & structured result wrappers
    CHECK(yams::mcp::content::text("hi") == json{{"type", "text"}, {"text", "hi"}});
    CHECK(yams::mcp::content::json(json{{"a", 1}}) ==
          json{{"type", "text"}, {"text", R"({"a":1})"}});
    CHECK(yams::mcp::content::image("AAAA", "image/jpeg") ==
          json{{"type", "image"}, {"data", "AAAA"}, {"mimeType", "image/jpeg"}});

    const json resMinimal = yams::mcp::content::resource("file:///a.txt");
    CHECK(resMinimal.at("resource").at("uri") == "file:///a.txt");
    CHECK_FALSE(resMinimal.at("resource").contains("mimeType"));
    CHECK_FALSE(resMinimal.at("resource").contains("text"));

    const json resFull =
        yams::mcp::content::resource("file:///a.txt", "text/plain", std::string{"hello"});
    CHECK(resFull.at("resource").at("mimeType") == "text/plain");
    CHECK(resFull.at("resource").at("text") == "hello");

    const json wrappedOk = yams::mcp::wrapToolResultStructured(
        json::array({yams::mcp::content::text("ok")}), json{{"count", 1}}, false);
    CHECK(wrappedOk.at("structuredContent").at("count") == 1);
    CHECK_FALSE(wrappedOk.contains("isError"));

    const json wrappedErr = yams::mcp::wrapToolResultStructured(
        json::array({yams::mcp::content::text("fail")}), std::nullopt, true);
    CHECK_FALSE(wrappedErr.contains("structuredContent"));
    CHECK(wrappedErr.at("isError") == true);

    const json svErr = yams::mcp::detail::makeErrorResponse(std::string_view{"view err"});
    CHECK(svErr.at("isError") == true);
    CHECK(svErr.at("content")[0].at("text") == "view err");

    CHECK(yams::mcp::detail::collectStringValues(json("")).empty());
    CHECK(yams::mcp::detail::collectStringValues(json(42)).empty());
    CHECK(yams::mcp::detail::collectStringValues(json("one")) == std::vector<std::string>{"one"});
    CHECK(yams::mcp::detail::collectStringValues(json::array({"", 1, "a", "b"})) ==
          std::vector<std::string>{"a", "b"});

    // Synchronous ToolWrapper: success, Error result, json::exception, std::exception
    {
        ToolWrapper<SyncDummyRequest, SyncDummyResponse> okWrap(
            "sync-ok", [](const SyncDummyRequest& req) -> Result<SyncDummyResponse> {
                return SyncDummyResponse{req.value * 2};
            });
        const json res = okWrap(json{{"value", 21}});
        CHECK_FALSE(res.value("isError", false));
        CHECK(res.at("content")[0].at("text") == R"({"value":42})");

        const json jsonErr = okWrap(json::object());
        CHECK(jsonErr.value("isError", false));
        CHECK(jsonErr.at("content")[0].at("text").get<std::string>().find("JSON error:") !=
              std::string::npos);
    }

    {
        ToolWrapper<SyncDummyRequest, SyncDummyResponse> errWrap(
            "sync-err", [](const SyncDummyRequest&) -> Result<SyncDummyResponse> {
                return Error{ErrorCode::InvalidArgument, "sync fail"};
            });
        const json res = errWrap(json{{"value", 1}});
        CHECK(res.value("isError", false));
        CHECK(res.at("content")[0].at("text") == "Error: sync fail");
    }

    {
        ToolWrapper<SyncDummyRequest, SyncDummyResponse> throwWrap(
            "sync-throw", [](const SyncDummyRequest&) -> Result<SyncDummyResponse> {
                throw std::runtime_error("sync boom");
            });
        const json res = throwWrap(json{{"value", 1}});
        CHECK(res.value("isError", false));
        CHECK(res.at("content")[0].at("text") == "Error: sync boom");
    }

    // ToolRegistry: hasTool, all 4 ToolAnnotation hints, and preserving metadata on empty update
    ToolRegistry registry;
    CHECK_FALSE(registry.hasTool("annotated"));

    ToolAnnotation ann;
    ann.readOnlyHint = false;
    ann.destructiveHint = true;
    ann.idempotentHint = false;
    ann.openWorldHint = true;
    const json schema = {{"type", "object"},
                         {"properties", json{{"value", json{{"type", "integer"}}}}}};

    registry.registerTool<SyncDummyRequest, SyncDummyResponse>(
        "annotated",
        [](const SyncDummyRequest& req) -> boost::asio::awaitable<Result<SyncDummyResponse>> {
            co_return SyncDummyResponse{req.value};
        },
        schema, "initial desc", "Initial Title", ann);
    CHECK(registry.hasTool("annotated"));

    // Duplicate registration with empty metadata preserves prior schema/description/title/ann
    registry.registerTool<SyncDummyRequest, SyncDummyResponse>(
        "annotated",
        [](const SyncDummyRequest& req) -> boost::asio::awaitable<Result<SyncDummyResponse>> {
            co_return SyncDummyResponse{req.value + 5};
        });

    const json listed = registry.listTools();
    REQUIRE(listed.at("tools").size() == 1);
    const auto& tool = listed.at("tools")[0];
    CHECK(tool.at("title") == "Initial Title");
    CHECK(tool.at("description") == "initial desc");
    CHECK(tool.at("inputSchema") == schema);
    CHECK(tool.at("annotations").at("readOnlyHint") == false);
    CHECK(tool.at("annotations").at("destructiveHint") == true);
    CHECK(tool.at("annotations").at("idempotentHint") == false);
    CHECK(tool.at("annotations").at("openWorldHint") == true);

    const json callRes = runAsyncCall(registry, "annotated", json{{"value", 10}});
    CHECK(callRes.at("content")[0].at("text") == R"({"value":15})");
}
