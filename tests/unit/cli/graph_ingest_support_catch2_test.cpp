#include <catch2/catch_test_macros.hpp>

#include <yams/cli/graph_ingest_support.h>

#include <limits>

using nlohmann::json;
using namespace yams;
using namespace yams::cli;

TEST_CASE("graph ingest payload accepts the MCP ingest shape", "[cli][graph][ingest]") {
    const auto parsed = parseGraphIngestPayloadText(R"({
        "action": "ingest",
        "nodes": [{"node_key": "paper:a", "type": "paper", "label": "A",
                   "properties": {"ns": "paperbridge"}},
                  {"node_key": "paper:b", "properties": "{\"ns\":\"paperbridge\"}"}],
        "edges": [{"src_node_key": "paper:a", "dst_node_key": "paper:b", "relation": "cites"}],
        "aliases": [{"node_key": "paper:a", "alias": "10.1/a", "source": "doi"}],
        "skip_existing_edges": true
    })");
    REQUIRE(parsed.has_value());
    const auto& req = parsed.value();
    REQUIRE(req.nodes.size() == 2);
    CHECK(req.nodes[0].properties == R"({"ns":"paperbridge"})");
    CHECK(req.nodes[1].properties == R"({"ns":"paperbridge"})");
    CHECK(req.nodes[1].type.empty());
    REQUIRE(req.edges.size() == 1);
    CHECK(req.edges[0].weight == 1.0f);
    REQUIRE(req.aliases.size() == 1);
    CHECK(req.aliases[0].confidence == 1.0f);
    CHECK_FALSE(req.skipExistingNodes);
    CHECK(req.skipExistingEdges);
}

TEST_CASE("graph ingest payload rejects malformed input with a located message",
          "[cli][graph][ingest]") {
    const auto reject = [](std::string_view text) {
        auto parsed = parseGraphIngestPayloadText(text);
        REQUIRE_FALSE(parsed.has_value());
        CHECK(parsed.error().code == ErrorCode::InvalidArgument);
        return parsed.error().message;
    };
    CHECK(reject("not json").find("not valid JSON") != std::string::npos);
    CHECK(reject("[]").find("JSON object") != std::string::npos);
    CHECK(reject("{}").find("at least one of") != std::string::npos);
    CHECK(reject(R"({"action":"remove","nodes":[]})").find("action") != std::string::npos);
    CHECK(reject(R"({"nodes":{}})").find("'nodes' must be an array") != std::string::npos);
    CHECK(reject(R"({"nodes":[{"type":"x"}]})").find("nodes[0]") != std::string::npos);
    CHECK(reject(R"({"edges":[{"src_node_key":"a","dst_node_key":"b"}]})").find("relation") !=
          std::string::npos);
    CHECK(reject(R"({"nodes":[{"node_key":"a","properties":[1]}]})").find("properties") !=
          std::string::npos);
    CHECK(reject(R"({"nodes":[{"node_key":"a","properties":"[1]"}]})").find("JSON object") !=
          std::string::npos);
    CHECK(reject(R"({"nodes":[],"skip_existing_nodes":"yes"})").find("boolean") !=
          std::string::npos);
}

TEST_CASE("graph ingest chunks keep nodes ahead of edges and aliases", "[cli][graph][ingest]") {
    daemon::KgIngestRequest req;
    for (int i = 0; i < 5; ++i) {
        req.nodes.push_back(daemon::KgIngestNode{"n" + std::to_string(i), "", "", ""});
    }
    for (int i = 0; i < 3; ++i) {
        req.edges.push_back(daemon::KgIngestEdge{"n0", "n1", "r" + std::to_string(i), 1.0f, ""});
    }
    req.aliases.push_back(daemon::KgIngestAlias{"n0", "alias", "", 1.0f});
    req.skipExistingNodes = true;

    const auto chunks = chunkGraphIngestRequest(req, 2);
    REQUIRE(chunks.size() == 6); // 3 node chunks, 2 edge chunks, 1 alias chunk
    for (std::size_t i = 0; i < 3; ++i) {
        CHECK_FALSE(chunks[i].nodes.empty());
        CHECK(chunks[i].edges.empty());
        CHECK(chunks[i].skipExistingNodes);
    }
    CHECK(chunks[2].nodes.size() == 1);
    CHECK(chunks[3].edges.size() == 2);
    CHECK(chunks[4].edges.size() == 1);
    CHECK(chunks[5].aliases.size() == 1);

    CHECK(chunkGraphIngestRequest(daemon::KgIngestRequest{}, 10).size() == 1);
}

TEST_CASE("graph ingest merges chunk responses and renders the MCP result keys",
          "[cli][graph][ingest]") {
    daemon::KgIngestResponse a;
    a.nodesInserted = 2;
    a.nodesUpdated = 1;
    daemon::KgIngestResponse b;
    b.edgesInserted = 3;
    b.edgesSkipped = 1;
    b.errors = {"Edge destination node not found: x"};
    b.unresolvedEdges.push_back(daemon::KgIngestUnresolvedEdge{"a", "x", "cites", false, true});
    b.success = true;

    const auto merged = mergeGraphIngestResponses({a, b});
    CHECK(merged.success);
    CHECK(merged.nodesInserted == 2);
    CHECK(merged.nodesUpdated == 1);
    CHECK(merged.edgesInserted == 3);
    REQUIRE(merged.unresolvedEdges.size() == 1);

    const auto j = graphIngestResponseToJson(merged);
    for (const auto* key :
         {"nodes_inserted", "nodes_updated", "nodes_skipped", "edges_inserted", "edges_updated",
          "edges_skipped", "aliases_inserted", "aliases_skipped", "unresolved_edges", "success"}) {
        CHECK(j.contains(key));
    }
    CHECK(j["unresolved_edges"][0]["dst_missing"] == true);

    b.success = false;
    CHECK_FALSE(mergeGraphIngestResponses({a, b}).success);

    const auto removed =
        graphRemoveResponseToJson(daemon::KgRemoveResponse{1, 2, true}, "paperbridge", "cites");
    CHECK(removed["nodes_removed"] == 1);
    CHECK(removed["edges_removed"] == 2);
    CHECK(removed["dry_run"] == true);
    CHECK(removed["relation"] == "cites");
}

TEST_CASE("graph ingest payload validates namespaces and rejects document_hash",
          "[cli][graph][ingest]") {
    for (const auto* text : {R"({"nodes":[{"node_key":"a","properties":{"ns":""}}]})",
                             R"({"nodes":[{"node_key":"a","properties":{"ns":true}}]})",
                             R"({"edges":[{"src_node_key":"a","dst_node_key":"b","relation":"r",
                                           "properties":"{\"ns\":7}"}]})",
                             R"({"nodes":[{"node_key":"a"}],"document_hash":"h"})"}) {
        auto parsed = parseGraphIngestPayloadText(text);
        INFO(text);
        CHECK_FALSE(parsed.has_value());
    }
    auto ok =
        parseGraphIngestPayloadText(R"({"nodes":[{"node_key":"a","properties":{"ns":"pb"}}]})");
    REQUIRE(ok.has_value());
}

TEST_CASE("graph ingest progress stops at the first failed chunk and keeps committed counts",
          "[cli][graph][ingest]") {
    daemon::KgIngestResponse committed;
    committed.nodesInserted = 2000;
    committed.success = true;
    daemon::KgIngestResponse rolledBack;
    rolledBack.success = false;
    rolledBack.errors = {"Node upsert failed: disk I/O error"};

    SECTION("a chunk that did not commit") {
        GraphIngestProgress progress(4);
        CHECK(progress.record(committed));
        CHECK_FALSE(progress.record(rolledBack));
        CHECK_FALSE(progress.record(committed)); // later chunks are never accepted
        CHECK_FALSE(progress.complete());
        CHECK(progress.chunksCommitted() == 1);
        CHECK(progress.merged().nodesInserted == 2000);
        const auto j = graphIngestProgressToJson(progress);
        CHECK(j["success"] == false);
        CHECK(j["chunks_committed"] == 1);
        CHECK(j["chunks_total"] == 4);
        CHECK(j["nodes_inserted"] == 2000);
        CHECK(j["error"].get<std::string>().find("chunk 2/4") != std::string::npos);
    }

    SECTION("a transport failure") {
        GraphIngestProgress progress(2);
        CHECK(progress.record(committed));
        CHECK_FALSE(progress.record(Error{ErrorCode::NetworkError, "socket closed"}));
        CHECK(progress.chunksCommitted() == 1);
        CHECK(graphIngestProgressToJson(progress)["error"].get<std::string>().find(
                  "socket closed") != std::string::npos);
    }

    SECTION("all chunks commit") {
        GraphIngestProgress progress(2);
        CHECK(progress.record(committed));
        CHECK(progress.record(committed));
        CHECK(progress.complete());
        CHECK(progress.merged().nodesInserted == 4000);
        CHECK_FALSE(graphIngestProgressToJson(progress).contains("error"));
    }
}

TEST_CASE("graph ingest payload carries the request namespace into every chunk",
          "[cli][graph][ingest]") {
    auto parsed = parseGraphIngestPayloadText(R"({"ns":"pb","nodes":[{"node_key":"a"}],
        "aliases":[{"node_key":"a","alias":"x"}]})");
    REQUIRE(parsed.has_value());
    CHECK(parsed.value().ns == "pb");
    for (const auto& chunk : chunkGraphIngestRequest(parsed.value(), 1)) {
        CHECK(chunk.ns == "pb");
    }
    CHECK_FALSE(parseGraphIngestPayloadText(R"({"ns":"","nodes":[]})").has_value());
    CHECK_FALSE(parseGraphIngestPayloadText(R"({"ns":3,"nodes":[]})").has_value());
}

TEST_CASE("graph link endpoint classification guards Windows drive paths and custom keys",
          "[cli][graph][link]") {
    // Windows drive paths must never be misclassified as KG node keys.
    CHECK(isWindowsDrivePath(R"(C:\Users\docs\spec.md)"));
    CHECK(isWindowsDrivePath("c:/Users/docs/spec.md"));
    CHECK(isWindowsDrivePath("D:"));
    CHECK_FALSE(isWindowsDrivePath("doc:abc123"));
    CHECK_FALSE(isWindowsDrivePath("a:1"));

    for (const auto* winPath : {R"(C:\Users\docs\spec.md)", "c:/Users/docs/spec.md", "D:"}) {
        CHECK_FALSE(hasKnownGraphNodeKeyPrefix(winPath));
        CHECK_FALSE(isFallbackGraphNodeKeyCandidate(winPath));
        CHECK(classifyGraphLinkEndpoint(winPath) == GraphLinkRefKind::DocumentNameOrPath);
    }

    // Known KG prefixes require a non-empty suffix.
    for (const auto* known :
         {"doc:deadbeef", "blob:deadbeef", "path:file:/a/b", "tag:ml", "entity:einstein",
          "nl_entity:person:ada", "topology:cluster:1", "segment:s1"}) {
        CHECK(hasKnownGraphNodeKeyPrefix(known));
        CHECK(classifyGraphLinkEndpoint(known) == GraphLinkRefKind::KnownNodeKey);
    }
    CHECK_FALSE(hasKnownGraphNodeKeyPrefix("doc:"));
    CHECK_FALSE(hasKnownGraphNodeKeyPrefix("entity:"));
    CHECK_FALSE(isFallbackGraphNodeKeyCandidate("doc:"));
    CHECK_FALSE(isFallbackGraphNodeKeyCandidate(":suffix"));

    // Arbitrary non-path KG keys qualify for fallback lookup; paths with colons do not.
    CHECK(isFallbackGraphNodeKeyCandidate("paper:a"));
    CHECK(isFallbackGraphNodeKeyCandidate("note:z"));
    CHECK(isFallbackGraphNodeKeyCandidate("fn:abc123:0x1000"));
    CHECK_FALSE(isFallbackGraphNodeKeyCandidate("/tmp/v1:draft.md"));
    CHECK_FALSE(isFallbackGraphNodeKeyCandidate("docs/2026:report.md"));
    CHECK_FALSE(isFallbackGraphNodeKeyCandidate("spec"));

    // Full SHA-256 and valid hex prefixes classify as HashCandidate; short words stay names.
    const std::string fullSha(64, 'a');
    CHECK(classifyGraphLinkEndpoint(fullSha) == GraphLinkRefKind::HashCandidate);
    CHECK(classifyGraphLinkEndpoint("deadbeef") == GraphLinkRefKind::HashCandidate);
    CHECK(classifyGraphLinkEndpoint("abcdef") == GraphLinkRefKind::HashCandidate);
    CHECK(classifyGraphLinkEndpoint("spec") == GraphLinkRefKind::DocumentNameOrPath);
    CHECK(classifyGraphLinkEndpoint("cafe") == GraphLinkRefKind::DocumentNameOrPath);
    CHECK(classifyGraphLinkEndpoint("docs/spec.md") == GraphLinkRefKind::DocumentNameOrPath);
}

TEST_CASE("graph link validates relation, weight, properties and builds KgIngestRequest",
          "[cli][graph][link]") {
    auto rel = normalizeGraphLinkRelation("  Derived-From ");
    REQUIRE(rel.has_value());
    CHECK(rel.value() == "derived_from");

    auto aliasRel = normalizeGraphLinkRelation("SUPPORTS");
    REQUIRE(aliasRel.has_value());
    CHECK(aliasRel.value() == "supports");

    CHECK_FALSE(normalizeGraphLinkRelation("").has_value());
    CHECK_FALSE(normalizeGraphLinkRelation("   ").has_value());

    CHECK(validateGraphLinkWeight(0.0f).has_value());
    CHECK(validateGraphLinkWeight(1.5f).has_value());
    CHECK_FALSE(validateGraphLinkWeight(-0.1f).has_value());
    CHECK_FALSE(validateGraphLinkWeight(std::numeric_limits<float>::quiet_NaN()).has_value());
    CHECK_FALSE(validateGraphLinkWeight(std::numeric_limits<float>::infinity()).has_value());

    auto emptyProps = buildGraphLinkPropertiesJson("", "", {});
    REQUIRE(emptyProps.has_value());
    CHECK(emptyProps.value().empty());

    auto mergedProps = buildGraphLinkPropertiesJson("audit", "verified", {"source=ci", "k=a=b"});
    REQUIRE(mergedProps.has_value());
    const auto propsObj = json::parse(mergedProps.value());
    CHECK(propsObj["ns"] == "audit");
    CHECK(propsObj["note"] == "verified");
    CHECK(propsObj["source"] == "ci");
    CHECK(propsObj["k"] == "a=b");

    CHECK_FALSE(buildGraphLinkPropertiesJson("", "", {"missing_equals"}).has_value());
    CHECK_FALSE(buildGraphLinkPropertiesJson("", "", {"=empty_key"}).has_value());
    CHECK_FALSE(buildGraphLinkPropertiesJson("", "", {"ns="}).has_value());
    CHECK_FALSE(buildGraphLinkPropertiesJson("a", "", {"ns=b"}).has_value());
    CHECK_FALSE(buildGraphLinkPropertiesJson("", "x", {"note=y"}).has_value());

    GraphLinkRequestOptions opts;
    opts.src.nodeKey = "doc:aaa";
    opts.src.ensureDocumentNode =
        daemon::KgIngestNode{"doc:aaa", "/docs/spec.md", "document", R"({"ns":"should_clear"})"};
    opts.dst.nodeKey = "doc:bbb";
    opts.dst.ensureDocumentNode =
        daemon::KgIngestNode{"doc:bbb", "/docs/result.md", "document", ""};
    opts.relation = "Supports";
    opts.weight = 0.8f;
    opts.ns = "audit";
    opts.note = "strong match";

    auto reqRes = buildGraphLinkIngestRequest(opts);
    REQUIRE(reqRes.has_value());
    const auto& req = reqRes.value();
    CHECK(req.skipExistingNodes);
    CHECK_FALSE(req.skipExistingEdges);
    CHECK(req.ns == "audit");
    REQUIRE(req.nodes.size() == 2);
    CHECK(req.nodes[0].nodeKey == "doc:aaa");
    CHECK(req.nodes[0].properties.empty()); // doc: nodes stay un-namespaced
    CHECK(req.nodes[1].nodeKey == "doc:bbb");
    REQUIRE(req.edges.size() == 1);
    CHECK(req.edges[0].srcNodeKey == "doc:aaa");
    CHECK(req.edges[0].dstNodeKey == "doc:bbb");
    CHECK(req.edges[0].relation == "supports");
    CHECK(req.edges[0].weight == 0.8f);
    const auto edgeProps = json::parse(req.edges[0].properties);
    CHECK(edgeProps["ns"] == "audit");
    CHECK(edgeProps["note"] == "strong match");

    // Self-link deduplicates ensured document node.
    opts.dst = opts.src;
    auto selfReq = buildGraphLinkIngestRequest(opts);
    REQUIRE(selfReq.has_value());
    CHECK(selfReq.value().nodes.size() == 1);

    GraphLinkJsonSummary summary;
    summary.srcNodeKey = "doc:aaa";
    summary.dstNodeKey = "doc:bbb";
    summary.relation = "supports";
    summary.weight = 0.8f;
    summary.ns = "audit";
    summary.propertiesJson = req.edges[0].properties;
    summary.ingest.success = true;
    summary.ingest.nodesInserted = 1;
    summary.ingest.edgesInserted = 1;
    const auto j = graphLinkResponseToJson(summary);
    CHECK(j["action"] == "link");
    CHECK(j["success"] == true);
    CHECK(j["src_node_key"] == "doc:aaa");
    CHECK(j["dst_node_key"] == "doc:bbb");
    CHECK(j["relation"] == "supports");
    CHECK(j["nodes_inserted"] == 1);
    CHECK(j["edges_inserted"] == 1);
    CHECK(j["edges_skipped"] == 0);
    CHECK(j["ns"] == "audit");
    CHECK(j["properties"]["note"] == "strong match");
}
