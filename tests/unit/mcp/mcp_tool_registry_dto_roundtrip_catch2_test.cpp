// MCP DTO roundtrip tests for search/grep/get response ergonomics

#include <catch2/catch_test_macros.hpp>

#include <yams/mcp/tool_registry.h>

using yams::mcp::json;

TEST_CASE("MCP search references survive missing hashes and paths-only output",
          "[mcp][dto][search][retrieval-reference]") {
    yams::mcp::MCPSearchResponse response;
    response.results.emplace_back();
    auto missing = response.toJson();
    REQUIRE(missing.at("results").at(0).contains("hash"));
    CHECK(missing.at("results").at(0).at("hash").is_null());
    CHECK(missing.at("results").at(0).at("hydration").is_null());
    CHECK(yams::mcp::MCPSearchResponse::fromJson(missing).results.at(0).hash.empty());
    response.results[0].hash = std::string(64, 'a');
    response.pathsOnly = true;
    response.paths = {"/source"};
    auto paths = response.toJson();
    REQUIRE(paths.at("paths") == response.paths);
    REQUIRE(paths.contains("results"));
    CHECK(paths.at("results").at(0).at("hash") == response.results[0].hash);
    CHECK(paths.at("results").at(0).at("hydration").at("method") == "get");
    CHECK(yams::mcp::MCPSearchResponse::fromJson(paths).results.at(0).hash ==
          response.results[0].hash);
}

TEST_CASE("MCP DTO - SearchResponse includes anchors and truncation markers",
          "[mcp][dto][search][anchors][catch2]") {
    yams::mcp::MCPSearchResponse resp;
    resp.total = 1;
    resp.type = "daemon";

    yams::mcp::MCPSearchResponse::Result r;
    r.id = "doc-1";
    r.path = "src/mcp/mcp_server.cpp";
    r.score = 0.91F;
    r.snippet = "registerTool<MCPGraphRequest, MCPGraphResponse>(...)";
    r.lineStart = 4241;
    r.lineEnd = 4245;
    r.charStart = 8;
    r.charEnd = 64;
    r.snippetTruncated = true;
    resp.results.push_back(r);

    json j = resp.toJson();
    REQUIRE(j.contains("results"));
    REQUIRE(j["results"].is_array());
    REQUIRE(j["results"].size() == 1);

    const auto& out = j["results"][0];
    CHECK(out["line_start"] == 4241);
    CHECK(out["line_end"] == 4245);
    CHECK(out["char_start"] == 8);
    CHECK(out["char_end"] == 64);
    CHECK(out["snippet_truncated"].get<bool>());

    auto back = yams::mcp::MCPSearchResponse::fromJson(j);
    REQUIRE(back.results.size() == 1);
    REQUIRE(back.results[0].lineStart.has_value());
    CHECK(back.results[0].lineStart.value() == 4241);
    CHECK(back.results[0].snippetTruncated);
}

TEST_CASE("MCP DTO - GrepResponse preserves structured matches",
          "[mcp][dto][grep][matches][catch2]") {
    yams::mcp::MCPGrepResponse resp;
    resp.output = "src/mcp/mcp_server.cpp:4241: registerTool<...>";
    resp.matchCount = 1;
    resp.fileCount = 1;
    resp.outputTruncated = true;
    resp.outputMaxBytes = 16384;

    yams::mcp::MCPGrepResponse::Match m;
    m.file = "src/mcp/mcp_server.cpp";
    m.lineNumber = 4241;
    m.lineText = "toolRegistry_->registerTool<MCPGraphRequest, MCPGraphResponse>(...)";
    m.contextBefore = {"...", "// Graph tool"};
    m.contextAfter = {"..."};
    m.matchType = "regex";
    m.confidence = 1.0;
    m.matchId = "src/mcp/mcp_server.cpp:4241:1";
    m.fileMatches = 16;
    m.hash = std::string(64, 'a');
    resp.matches.push_back(m);

    json j = resp.toJson();
    REQUIRE(j.contains("matches"));
    REQUIRE(j["matches"].is_array());
    REQUIRE(j["matches"].size() == 1);
    CHECK(j["output_truncated"].get<bool>());
    CHECK(j["output_max_bytes"] == 16384);
    CHECK(j["matches"][0]["hash"] == m.hash);
    CHECK(j["matches"][0]["hydration"]["hash"] == m.hash);
    CHECK(j["matches"][0]["hydration"]["method"] == "get");

    auto back = yams::mcp::MCPGrepResponse::fromJson(j);
    REQUIRE(back.matches.size() == 1);
    CHECK(back.matches[0].file == "src/mcp/mcp_server.cpp");
    CHECK(back.matches[0].lineNumber == 4241);
    CHECK(back.matches[0].fileMatches == 16);
    CHECK(back.matches[0].hash == m.hash);
    CHECK(back.outputTruncated);
}

TEST_CASE("MCP grep unknown identity stays explicitly unhydratable", "[mcp][dto][grep]") {
    const auto legacy = yams::mcp::MCPGrepResponse::fromJson(
        json{{"matches", json::array({json{{"file", "unknown.txt"}}})}});
    const auto output = legacy.toJson();
    CHECK(output.at("matches").at(0).at("hash").is_null());
    CHECK(output.at("matches").at(0).at("hydration").is_null());
    const auto roundtrip = yams::mcp::MCPGrepResponse::fromJson(output);
    REQUIRE(roundtrip.matches.size() == 1);
    CHECK(roundtrip.matches[0].hash.empty());
}

TEST_CASE("MCP DTO - GrepRequest preserves session and selector fields",
          "[mcp][dto][grep][request][catch2]") {
    yams::mcp::MCPGrepRequest req;
    req.pattern = "TODO";
    req.name = "src";
    req.subpath = false;
    req.paths = {"src/**/*.cpp"};
    req.includePatterns = {"src/**", "include/**"};
    req.ignoreCase = true;
    req.lineNumbers = true;
    req.useSession = true;
    req.sessionName = "bench-session";
    req.tags = {"code"};
    req.matchAllTags = true;
    req.cwd = "/tmp/worktree";

    json j = req.toJson();
    CHECK(j["name"] == "src");
    CHECK(j["subpath"] == false);
    REQUIRE(j.contains("include_patterns"));
    CHECK(j["include_patterns"] == json::array({"src/**", "include/**"}));
    CHECK(j["use_session"].get<bool>());
    CHECK(j["session"] == "bench-session");

    auto back = yams::mcp::MCPGrepRequest::fromJson(j);
    CHECK(back.pattern == "TODO");
    CHECK(back.name == "src");
    CHECK(back.subpath == false);
    CHECK(back.paths == std::vector<std::string>{"src/**/*.cpp"});
    CHECK(back.includePatterns == std::vector<std::string>{"src/**", "include/**"});
    CHECK(back.ignoreCase);
    CHECK(back.lineNumbers);
    CHECK(back.useSession);
    CHECK(back.sessionName == "bench-session");
    CHECK(back.tags == std::vector<std::string>{"code"});
    CHECK(back.matchAllTags);
    CHECK(back.cwd == "/tmp/worktree");
}

TEST_CASE("MCP DTO - RetrieveDocumentResponse includes content truncation metadata",
          "[mcp][dto][get][truncation][catch2]") {
    yams::mcp::MCPRetrieveDocumentResponse resp;
    resp.hash = "deadbeef";
    resp.path = "src/mcp/mcp_server.cpp";
    resp.name = "mcp_server.cpp";
    resp.size = 123456;
    resp.mimeType = "text/x-c++src";
    resp.content = std::string("abc");
    resp.contentTruncated = true;
    resp.contentBytes = 3;
    resp.contentMaxBytes = 32768;
    resp.metadata["snapshot_id"] = "snap-1";

    json j = resp.toJson();
    CHECK(j["content_truncated"].get<bool>());
    CHECK(j["content_bytes"] == 3);
    CHECK(j["content_max_bytes"] == 32768);
    REQUIRE(j.contains("metadata"));
    CHECK(j["metadata"]["snapshot_id"] == "snap-1");

    auto back = yams::mcp::MCPRetrieveDocumentResponse::fromJson(j);
    CHECK(back.contentTruncated);
    CHECK(back.contentBytes == 3);
    CHECK(back.contentMaxBytes == 32768);
    REQUIRE(back.metadata.contains("snapshot_id"));
    CHECK(back.metadata["snapshot_id"] == "snap-1");
}

TEST_CASE("MCP DTO - RetrieveDocumentRequest defaults include_content=true",
          "[mcp][dto][get][defaults][catch2]") {
    auto req = yams::mcp::MCPRetrieveDocumentRequest::fromJson(json::object());
    CHECK(req.includeContent);
    CHECK_FALSE(req.version.has_value());
    CHECK_FALSE(req.useSession);
    CHECK(req.sessionName.empty());
}

TEST_CASE("MCP DTO - RetrieveDocumentRequest round-trips use_session, session, and version",
          "[mcp][dto][get][session][version][catch2]") {
    const json input = {{"name", "notes/spec.md"},
                        {"include_content", true},
                        {"use_session", true},
                        {"session", "dev-session"},
                        {"version", 2}};
    auto req = yams::mcp::MCPRetrieveDocumentRequest::fromJson(input);
    CHECK(req.name == "notes/spec.md");
    CHECK(req.includeContent);
    CHECK(req.useSession);
    CHECK(req.sessionName == "dev-session");
    REQUIRE(req.version.has_value());
    CHECK(*req.version == 2);

    const json out = req.toJson();
    CHECK(out.at("use_session").get<bool>());
    CHECK(out.at("session").get<std::string>() == "dev-session");
    CHECK(out.at("version").get<int64_t>() == 2);

    // Non-positive versions must be preserved so handler can reject them explicitly
    auto zeroReq =
        yams::mcp::MCPRetrieveDocumentRequest::fromJson(json{{"name", "x"}, {"version", 0}});
    REQUIRE(zeroReq.version.has_value());
    CHECK(*zeroReq.version == 0);
}

TEST_CASE("MCP DTO - StoreDocumentRequest round-trips CAS expect_hash and if_not_exists",
          "[mcp][dto][add][cas][catch2]") {
    const std::string sha(64, 'c');
    auto req = yams::mcp::MCPStoreDocumentRequest::fromJson(
        json{{"content", "hello"}, {"name", "doc.md"}, {"expect_hash", sha}});
    REQUIRE(req.expectHash.has_value());
    CHECK(*req.expectHash == sha);
    CHECK_FALSE(req.ifNotExists);

    const json serialized = req.toJson();
    CHECK(serialized.at("expect_hash") == sha);
    CHECK(serialized.at("if_not_exists") == false);

    auto roundtrip = yams::mcp::MCPStoreDocumentRequest::fromJson(serialized);
    REQUIRE(roundtrip.expectHash.has_value());
    CHECK(*roundtrip.expectHash == sha);
    CHECK_FALSE(roundtrip.ifNotExists);

    // camelCase aliases
    auto aliasReq = yams::mcp::MCPStoreDocumentRequest::fromJson(
        json{{"content", "hello"}, {"name", "doc.md"}, {"ifNotExists", true}});
    CHECK(aliasReq.ifNotExists);
    CHECK_FALSE(aliasReq.expectHash.has_value());
}

TEST_CASE("MCP DTO - ListDocumentsRequest round-trips changes, change_window, since, "
          "collection, include_metadata, and metadata_filters",
          "[mcp][dto][list][catch2]") {
    const json input = {{"pattern", "*.md"},
                        {"collection", "notes"},
                        {"include_metadata", true},
                        {"changes", true},
                        {"change_window", "7d"},
                        {"since", "2026-01-01T00:00:00Z"},
                        {"metadata_filters", {{"owner", "mcp"}, {"priority", 1}}}};
    auto req = yams::mcp::MCPListDocumentsRequest::fromJson(input);
    CHECK(req.pattern == "*.md");
    CHECK(req.collection == "notes");
    CHECK(req.includeMetadata);
    CHECK(req.changes);
    CHECK(req.changeWindow == "7d");
    CHECK(req.since == "2026-01-01T00:00:00Z");
    REQUIRE(req.metadataFilters.size() == 2);
    CHECK(req.metadataFilters.at("owner") == "mcp");
    CHECK(req.metadataFilters.at("priority") == "1");

    const json out = req.toJson();
    CHECK(out.at("collection") == "notes");
    CHECK(out.at("include_metadata") == true);
    CHECK(out.at("changes") == true);
    CHECK(out.at("change_window") == "7d");
    CHECK(out.at("since") == "2026-01-01T00:00:00Z");
    CHECK(out.at("metadata_filters").at("owner") == "mcp");

    auto back = yams::mcp::MCPListDocumentsRequest::fromJson(out);
    CHECK(back.collection == "notes");
    CHECK(back.includeMetadata);
    CHECK(back.changes);
    CHECK(back.changeWindow == "7d");
    CHECK(back.since == "2026-01-01T00:00:00Z");
    CHECK(back.metadataFilters == req.metadataFilters);
}

TEST_CASE("MCP DTO - FileHistoryRequest and FileHistoryResponse round-trip",
          "[mcp][dto][file_history][catch2]") {
    auto byPath = yams::mcp::MCPFileHistoryRequest::fromJson(json{{"filepath", "docs/spec.md"}});
    CHECK(byPath.filepath == "docs/spec.md");
    CHECK(byPath.toJson().at("filepath") == "docs/spec.md");

    auto byName = yams::mcp::MCPFileHistoryRequest::fromJson(json{{"name", "docs/alias.md"}});
    CHECK(byName.filepath == "docs/alias.md");

    yams::mcp::MCPFileHistoryResponse resp;
    resp.filepath = "docs/spec.md";
    resp.found = true;
    resp.totalVersions = 2;
    resp.message = "Found 2 version(s)";
    resp.versions.push_back({2, std::string(64, 'b'), "snap-2", 200, 1700000200});
    resp.versions.push_back({1, std::string(64, 'a'), "snap-1", 100, 1700000100});

    const json out = resp.toJson();
    CHECK(out.at("filepath") == "docs/spec.md");
    CHECK(out.at("found") == true);
    CHECK(out.at("total_versions") == 2);
    REQUIRE(out.at("versions").size() == 2);
    CHECK(out.at("versions")[0].at("version") == 2);
    CHECK(out.at("versions")[0].at("snapshot_id") == "snap-2");

    auto back = yams::mcp::MCPFileHistoryResponse::fromJson(out);
    CHECK(back.filepath == resp.filepath);
    CHECK(back.found);
    CHECK(back.totalVersions == 2);
    REQUIRE(back.versions.size() == 2);
    CHECK(back.versions[0].version == 2);
    CHECK(back.versions[0].hash == std::string(64, 'b'));
    CHECK(back.versions[1].indexed == 1700000100);
}

TEST_CASE("MCP DTO - DiffRequest and DiffResponse round-trip", "[mcp][dto][diff][catch2]") {
    const json reqJson = {{"name", "docs/spec.md"},
                          {"from_version", 1},
                          {"to_version", 3},
                          {"context_lines", 5},
                          {"max_bytes", 8192}};
    auto req = yams::mcp::MCPDiffRequest::fromJson(reqJson);
    CHECK(req.name == "docs/spec.md");
    REQUIRE(req.fromVersion.has_value());
    CHECK(*req.fromVersion == 1);
    REQUIRE(req.toVersion.has_value());
    CHECK(*req.toVersion == 3);
    CHECK(req.contextLines == 5);
    CHECK(req.maxBytes == 8192);

    const json reqOut = req.toJson();
    auto reqBack = yams::mcp::MCPDiffRequest::fromJson(reqOut);
    CHECK(reqBack.name == "docs/spec.md");
    CHECK(reqBack.fromVersion == req.fromVersion);
    CHECK(reqBack.toVersion == req.toVersion);
    CHECK(reqBack.contextLines == 5);
    CHECK(reqBack.maxBytes == 8192);

    yams::mcp::MCPDiffResponse resp;
    resp.mode = "hash";
    resp.from = json{{"hash", "aaa"}};
    resp.to = json{{"hash", "bbb"}};
    resp.identical = false;
    resp.binary = false;
    resp.additions = 2;
    resp.deletions = 1;
    resp.truncated = true;
    resp.unified = "--- a/aaa\n+++ b/bbb\n";
    resp.hunks.push_back(
        json{{"old_start", 1}, {"old_count", 1}, {"new_start", 1}, {"new_count", 2}});

    const json respOut = resp.toJson();
    auto respBack = yams::mcp::MCPDiffResponse::fromJson(respOut);
    CHECK(respBack.mode == "hash");
    CHECK(respBack.from.at("hash") == "aaa");
    CHECK(respBack.to.at("hash") == "bbb");
    CHECK_FALSE(respBack.identical);
    CHECK_FALSE(respBack.binary);
    CHECK(respBack.additions == 2);
    CHECK(respBack.deletions == 1);
    CHECK(respBack.truncated);
    CHECK(respBack.unified == resp.unified);
    REQUIRE(respBack.hunks.size() == 1);
}
