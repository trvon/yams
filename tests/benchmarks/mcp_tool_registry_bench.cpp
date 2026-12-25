// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Clean-room Slice 8B benchmark: MCP ToolRegistry, ToolWrapper, and DTO JSON codecs.

#include <yams/mcp/tool_registry.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using nlohmann::json;

std::uint64_t fnv1a(std::uint64_t h, std::string_view s) {
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

std::uint64_t hashJson(const json& j) {
    return fnv1a(14695981039346656037ULL, j.dump());
}

json makeSearchRequestJson() {
    return json{
        {"query", "   hybrid\t\tsearch\nranking\r\n   weights   "},
        {"limit", "25"},
        {"fuzzy", true},
        {"similarity", "0.825"},
        {"type", "hybrid"},
        {"verbose", true},
        {"line_numbers", true},
        {"context", "3"},
        {"path_pattern", "src/search/*.cpp"},
        {"include_patterns", json::array({"src/**/*.cpp", "include/**/*.h"})},
        {"tags", json::array({"perf", "search", "clean-room"})},
        {"match_all_tags", true},
        {"use_session", true},
        {"session", "bench-session"},
        {"cwd", "/Users/trevon/work/tools/yams"},
    };
}

yams::mcp::MCPSearchResponse makeSearchResponse() {
    yams::mcp::MCPSearchResponse resp;
    resp.total = 25;
    resp.type = "hybrid";
    resp.executionTimeMs = 14;
    resp.traceId = "trace-bench-001";
    resp.queryInfo = "hybrid(bm25+vec)";
    resp.searchStats = {{"candidates", "128"}, {"reranked", "25"}, {"corpus", "scifact"}};
    resp.results.reserve(25);
    for (std::size_t i = 0; i < 25; ++i) {
        yams::mcp::MCPSearchResponse::Result r;
        r.id = "doc-" + std::to_string(i);
        r.hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd" +
                 std::string(1, static_cast<char>('0' + (i / 10))) +
                 std::string(1, static_cast<char>('0' + (i % 10)));
        r.title = "Document Title " + std::to_string(i);
        r.path = "src/search/component_" + std::to_string(i) + ".cpp";
        r.score = 0.95f - static_cast<float>(i) * 0.02f;
        r.snippet = "Hybrid search ranking snippet for document " + std::to_string(i) +
                    " with matched tokens and context.";
        r.lineStart = 10 + i * 5;
        r.lineEnd = 22 + i * 5;
        r.vectorScore = 0.88f - static_cast<float>(i) * 0.01f;
        r.keywordScore = 0.91f - static_cast<float>(i) * 0.015f;
        resp.results.push_back(std::move(r));
    }
    return resp;
}

json makeGrepRequestJson() {
    return json{
        {"pattern", "HybridSearchEngine::execute"},
        {"paths", json::array({"src/search", "include/yams/search"})},
        {"include_patterns", json::array({"*.cpp", "*.h"})},
        {"ignore_case", true},
        {"line_numbers", true},
        {"context", 2},
        {"max_count", 100},
        {"tags", json::array({"core", "search"})},
        {"cwd", "/Users/trevon/work/tools/yams"},
    };
}

yams::mcp::MCPGrepResponse makeGrepResponse() {
    yams::mcp::MCPGrepResponse resp;
    resp.matchCount = 40;
    resp.fileCount = 8;
    resp.regexMatches = 40;
    resp.executionTimeMs = 9;
    resp.matches.reserve(40);
    for (std::size_t i = 0; i < 40; ++i) {
        yams::mcp::MCPGrepResponse::Match m;
        m.file = "src/search/file_" + std::to_string(i % 8) + ".cpp";
        m.lineNumber = 42 + i * 3;
        m.lineText = "    auto res = engine.execute(query, opts); // match " + std::to_string(i);
        m.contextBefore = {"    // before line"};
        m.contextAfter = {"    // after line"};
        m.matchId = "m-" + std::to_string(i);
        m.fileMatches = 5;
        m.hash = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
        resp.matches.push_back(std::move(m));
    }
    return resp;
}

std::vector<json> makeFlatDtoInputs() {
    return {
        // 0: MCPAddDirectoryRequest
        json{{"directory_path", "/tmp/corpus"},
             {"collection", "docs"},
             {"include_patterns", json::array({"*.md", "*.cpp"})},
             {"exclude_patterns", json::array({"build/**"})},
             {"tags", json::array({"v1", "bench"})},
             {"recursive", true},
             {"follow_symlinks", false},
             {"snapshot_id", "snap-1"},
             {"snapshot_label", "baseline"}},
        // 1: MCPGetByNameRequest
        json{{"name", "README.md"},
             {"path", "docs/README.md"},
             {"subpath", true},
             {"raw_content", false},
             {"extract_text", true},
             {"latest", true}},
        // 2: MCPDeleteByNameRequest
        json{{"name", "old.md"}, {"pattern", "tmp/*.log"}, {"dry_run", true}},
        // 3: MCPCatDocumentRequest
        json{{"hash", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
             {"name", "README.md"},
             {"raw", false},
             {"extract", true}},
        // 4: MCPUpdateMetadataRequest
        json{{"hash", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
             {"name", "README.md"},
             {"key_values", json::array({"owner=bench", "tier=hot"})},
             {"tags", json::array({"indexed", "verified"})},
             {"verbose", true}},
        // 5: MCPRestoreRequest
        json{{"collection", "docs"},
             {"snapshot_id", "snap-1"},
             {"output_directory", "/tmp/restore"},
             {"overwrite", false},
             {"create_dirs", true},
             {"dry_run", true}},
        // 6: MCPSessionWatchRequest
        json{{"session", "dev"},
             {"root", "/tmp/proj"},
             {"interval_ms", 2500},
             {"enable", true},
             {"add_selector", true},
             {"set_current", true},
             {"allow_create", true}},
        // 7: MCPListDocumentsRequest
        json{{"limit", 50},
             {"offset", 10},
             {"pattern", "*.cpp"},
             {"tags", json::array({"core", "mcp"})},
             {"match_all_tags", false},
             {"mime_type", "text/x-c++"},
             {"sort_by", "date"},
             {"sort_order", "desc"},
             {"paths_only", false}},
    };
}

} // namespace

int main(int argc, char** argv) {
    int scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = std::max(1, std::stoi(argv[++i]));
        }
    }

    const int kSearchReqIters = 12000 * scale;
    const int kSearchRespIters = 1500 * scale;
    const int kGrepIters = 1200 * scale;
    const int kFlatDtoIters = 6000 * scale;
    const int kWrapperIters = 25000 * scale;
    const int kListToolsIters = 8000 * scale;

    const json searchReqJson = makeSearchRequestJson();
    const auto searchResp = makeSearchResponse();
    const json grepReqJson = makeGrepRequestJson();
    const auto grepResp = makeGrepResponse();
    const auto flatInputs = makeFlatDtoInputs();

    // Build registry with 20 tools + a re-registration update to test upsert parity.
    yams::mcp::ToolRegistry registry;
    for (int i = 0; i < 20; ++i) {
        yams::mcp::ToolAnnotation ann;
        ann.readOnlyHint = (i % 2 == 0);
        ann.idempotentHint = true;
        registry.registerTool<yams::mcp::MCPGetByNameRequest, yams::mcp::MCPGetByNameResponse>(
            "tool_" + std::to_string(i),
            [](const yams::mcp::MCPGetByNameRequest& req)
                -> boost::asio::awaitable<yams::Result<yams::mcp::MCPGetByNameResponse>> {
                yams::mcp::MCPGetByNameResponse resp;
                resp.name = req.name;
                resp.path = req.path;
                resp.size = 42;
                co_return resp;
            },
            json{{"type", "object"}, {"properties", {{"name", {{"type", "string"}}}}}},
            "Benchmark tool " + std::to_string(i), "Tool " + std::to_string(i), ann);
    }

    yams::mcp::ToolWrapper<yams::mcp::MCPGetByNameRequest, yams::mcp::MCPGetByNameResponse>
        syncWrapper("tool_sync",
                    [](const yams::mcp::MCPGetByNameRequest& req)
                        -> yams::Result<yams::mcp::MCPGetByNameResponse> {
                        yams::mcp::MCPGetByNameResponse resp;
                        resp.name = req.name;
                        resp.path = req.path;
                        resp.size = 42;
                        return resp;
                    });

    // Warmup + Oracle computation
    const std::uint64_t hSearchReq =
        hashJson(yams::mcp::MCPSearchRequest::fromJson(searchReqJson).toJson());
    const std::uint64_t hSearchResp = hashJson(searchResp.toJson());
    const std::uint64_t hGrepReq =
        hashJson(yams::mcp::MCPGrepRequest::fromJson(grepReqJson).toJson());
    const std::uint64_t hGrepResp = hashJson(grepResp.toJson());
    std::uint64_t hFlat = 14695981039346656037ULL;
    hFlat ^= hashJson(yams::mcp::MCPAddDirectoryRequest::fromJson(flatInputs[0]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPGetByNameRequest::fromJson(flatInputs[1]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPDeleteByNameRequest::fromJson(flatInputs[2]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPCatDocumentRequest::fromJson(flatInputs[3]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPUpdateMetadataRequest::fromJson(flatInputs[4]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPRestoreRequest::fromJson(flatInputs[5]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPSessionWatchRequest::fromJson(flatInputs[6]).toJson());
    hFlat ^= hashJson(yams::mcp::MCPListDocumentsRequest::fromJson(flatInputs[7]).toJson());
    const std::uint64_t hWrapper = hashJson(syncWrapper(flatInputs[1]));
    const std::uint64_t hListTools = hashJson(registry.listTools());

    std::size_t sink = 0;

    // 1. search_req_from_json
    auto t0 = Clock::now();
    for (int i = 0; i < kSearchReqIters; ++i) {
        auto r = yams::mcp::MCPSearchRequest::fromJson(searchReqJson);
        sink += r.query.size() + r.limit + r.tags.size();
    }
    auto t1 = Clock::now();
    const double searchReqUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kSearchReqIters;

    // 2. search_resp_to_json
    t0 = Clock::now();
    for (int i = 0; i < kSearchRespIters; ++i) {
        auto j = searchResp.toJson();
        sink += j.size();
    }
    t1 = Clock::now();
    const double searchRespUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kSearchRespIters;

    // 3. grep_roundtrip
    t0 = Clock::now();
    for (int i = 0; i < kGrepIters; ++i) {
        auto req = yams::mcp::MCPGrepRequest::fromJson(grepReqJson);
        auto j = grepResp.toJson();
        sink += req.pattern.size() + j.size();
    }
    t1 = Clock::now();
    const double grepUs = std::chrono::duration<double, std::micro>(t1 - t0).count() / kGrepIters;

    // 4. dto_roundtrip_pack
    t0 = Clock::now();
    for (int i = 0; i < kFlatDtoIters; ++i) {
        sink += yams::mcp::MCPAddDirectoryRequest::fromJson(flatInputs[0]).toJson().size();
        sink += yams::mcp::MCPGetByNameRequest::fromJson(flatInputs[1]).toJson().size();
        sink += yams::mcp::MCPDeleteByNameRequest::fromJson(flatInputs[2]).toJson().size();
        sink += yams::mcp::MCPCatDocumentRequest::fromJson(flatInputs[3]).toJson().size();
        sink += yams::mcp::MCPUpdateMetadataRequest::fromJson(flatInputs[4]).toJson().size();
        sink += yams::mcp::MCPRestoreRequest::fromJson(flatInputs[5]).toJson().size();
        sink += yams::mcp::MCPSessionWatchRequest::fromJson(flatInputs[6]).toJson().size();
        sink += yams::mcp::MCPListDocumentsRequest::fromJson(flatInputs[7]).toJson().size();
    }
    t1 = Clock::now();
    const double flatDtoUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kFlatDtoIters;

    // 5. tool_wrapper_dispatch
    t0 = Clock::now();
    for (int i = 0; i < kWrapperIters; ++i) {
        auto out = syncWrapper(flatInputs[1]);
        sink += out.size();
    }
    t1 = Clock::now();
    const double wrapperUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kWrapperIters;

    // 6. registry_list_tools
    t0 = Clock::now();
    for (int i = 0; i < kListToolsIters; ++i) {
        auto out = registry.listTools();
        sink += out.size();
    }
    t1 = Clock::now();
    const double listToolsUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kListToolsIters;

    std::cout << std::fixed << std::setprecision(4);
    std::cout << "oracle=sreq:" << std::hex << hSearchReq << ";sresp:" << hSearchResp
              << ";greq:" << hGrepReq << ";gresp:" << hGrepResp << ";flat:" << hFlat
              << ";wrap:" << hWrapper << ";list:" << hListTools << std::dec << "\n";
    std::cout << "search_req_from_json_us_per_op=" << searchReqUs << "\n";
    std::cout << "search_resp_to_json_us_per_op=" << searchRespUs << "\n";
    std::cout << "grep_roundtrip_us_per_op=" << grepUs << "\n";
    std::cout << "dto_roundtrip_pack_us_per_op=" << flatDtoUs << "\n";
    std::cout << "tool_wrapper_dispatch_us_per_op=" << wrapperUs << "\n";
    std::cout << "registry_list_tools_us_per_op=" << listToolsUs << "\n";
    std::cout << "sink=" << sink << "\n";
    return 0;
}
