// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <yams/metadata/kg_relation_summary.h>
#include <yams/metadata/knowledge_graph_store.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>

using Catch::Matchers::ContainsSubstring;
using namespace yams::metadata;

namespace {

std::filesystem::path tempDbPath(const char* prefix) {
    const char* t = std::getenv("YAMS_TEST_TMPDIR");
    auto base = (t && *t) ? std::filesystem::path(t) : std::filesystem::temp_directory_path();
    std::error_code ec;
    std::filesystem::create_directories(base, ec);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto p = base / (std::string(prefix) + std::to_string(ts) + ".db");
    std::filesystem::remove(p, ec);
    return p;
}

struct KGRelationSummaryFixture {
    KGRelationSummaryFixture() {
        dbPath = tempDbPath("kg_relation_summary_");

        KnowledgeGraphStoreConfig cfg;
        cfg.enable_wal = false;
        auto res = makeSqliteKnowledgeGraphStore(dbPath.string(), cfg);
        REQUIRE(res.has_value());
        store = std::move(res.value());
        REQUIRE(store != nullptr);
    }

    ~KGRelationSummaryFixture() {
        store.reset();
        std::error_code ec;
        std::filesystem::remove(dbPath, ec);
    }

    std::filesystem::path dbPath;
    std::unique_ptr<KnowledgeGraphStore> store;
};

} // namespace

TEST_CASE("KGRelationSummary normalizes relation names", "[unit][metadata][kg][relations]") {
    CHECK(normalizeRelationName("  HAS-VERSION  ") == "has_version");
    CHECK(normalizeRelationName("calls") == "calls");
    CHECK(normalizeRelationName("call") == "calls");
    CHECK(normalizeRelationName("include") == "includes");
    CHECK(normalizeRelationName("inherit") == "inherits");
    CHECK(normalizeRelationName("implement") == "implements");
    CHECK(normalizeRelationName("reference") == "references");
    CHECK(normalizeRelationName("rename_to") == "renamed_to");
    CHECK(normalizeRelationName("rename-from") == "renamed_from");
    CHECK(normalizeRelationName("move_to") == "moved_to");
    CHECK(normalizeRelationName("move-from") == "moved_from");
    CHECK(normalizeRelationName("version") == "has_version");
    CHECK(normalizeRelationName("blob_version") == "has_version");
    CHECK(normalizeRelationName("  ") == "");
}

TEST_CASE("KGRelationSummary collects file and hash relations", "[unit][metadata][kg][relations]") {
    KGRelationSummaryFixture fix;

    KGNode fileNode;
    fileNode.nodeKey = "path:file:/repo/main.cpp";
    fileNode.type = std::string("file");
    fileNode.label = std::string("main.cpp");
    auto fileId = fix.store->upsertNode(fileNode);
    REQUIRE(fileId.has_value());

    KGNode docNode;
    docNode.nodeKey = "doc:abc123";
    docNode.type = std::string("document");
    docNode.label = std::string("main.cpp");
    auto docId = fix.store->upsertNode(docNode);
    REQUIRE(docId.has_value());

    KGNode symbolOne;
    symbolOne.nodeKey = "symbol:one";
    symbolOne.type = std::string("symbol");
    auto symOneId = fix.store->upsertNode(symbolOne);
    REQUIRE(symOneId.has_value());

    KGNode symbolTwo;
    symbolTwo.nodeKey = "symbol:two";
    symbolTwo.type = std::string("symbol");
    auto symTwoId = fix.store->upsertNode(symbolTwo);
    REQUIRE(symTwoId.has_value());

    KGEdge versionEdge;
    versionEdge.srcNodeId = fileId.value();
    versionEdge.dstNodeId = docId.value();
    versionEdge.relation = "has-version";
    REQUIRE(fix.store->addEdge(versionEdge).has_value());

    KGEdge callsOne;
    callsOne.srcNodeId = docId.value();
    callsOne.dstNodeId = symOneId.value();
    callsOne.relation = "calls";
    REQUIRE(fix.store->addEdge(callsOne).has_value());

    KGEdge callsTwo;
    callsTwo.srcNodeId = docId.value();
    callsTwo.dstNodeId = symTwoId.value();
    callsTwo.relation = "calls";
    REQUIRE(fix.store->addEdge(callsTwo).has_value());

    auto summary = collectFileRelationSummary(fix.store.get(), "/repo/main.cpp", "abc123");
    REQUIRE(summary.has_value());
    CHECK(summary->totalEdges == 3);
    REQUIRE_FALSE(summary->topRelations.empty());
    CHECK(summary->topRelations.front().first == "calls");
    CHECK(summary->topRelations.front().second == 2);

    auto machineSummary = formatRelationSummary(summary->topRelations, false);
    CHECK_THAT(machineSummary, ContainsSubstring("calls:2"));

    auto humanSummary = formatRelationSummary(summary->topRelations, true);
    CHECK_THAT(humanSummary, ContainsSubstring("calls(2)"));
}

TEST_CASE("KGRelationSummary resolves legacy file key input", "[unit][metadata][kg][relations]") {
    KGRelationSummaryFixture fix;

    KGNode legacyFileNode;
    legacyFileNode.nodeKey = "file:/repo/legacy.cpp";
    legacyFileNode.type = std::string("file");
    auto legacyId = fix.store->upsertNode(legacyFileNode);
    REQUIRE(legacyId.has_value());

    KGNode dst;
    dst.nodeKey = "symbol:legacy";
    dst.type = std::string("symbol");
    auto dstId = fix.store->upsertNode(dst);
    REQUIRE(dstId.has_value());

    KGEdge edge;
    edge.srcNodeId = legacyId.value();
    edge.dstNodeId = dstId.value();
    edge.relation = "includes";
    REQUIRE(fix.store->addEdge(edge).has_value());

    auto summary = collectFileRelationSummary(fix.store.get(), "file:/repo/legacy.cpp");
    REQUIRE(summary.has_value());
    REQUIRE_FALSE(summary->topRelations.empty());
    CHECK(summary->topRelations.front().first == "includes");
}

TEST_CASE("KGRelationSummary batch matches single-file queries and respects bidirectional ordering",
          "[unit][metadata][kg][relations]") {
    KGRelationSummaryFixture fix;

    auto addNode = [&](const char* key, const char* type) {
        KGNode n;
        n.nodeKey = key;
        n.type = std::string(type);
        auto id = fix.store->upsertNode(n);
        REQUIRE(id.has_value());
        return id.value();
    };

    const auto fileA = addNode("path:file:/repo/a.cpp", "file");
    const auto docA = addNode("doc:hashA", "document");
    const auto fileB = addNode("file:/repo/b.cpp", "file");
    const auto sym1 = addNode("symbol:s1", "symbol");
    const auto sym2 = addNode("symbol:s2", "symbol");
    const auto sym3 = addNode("symbol:s3", "symbol");

    auto addEdge = [&](std::int64_t src, std::int64_t dst, const char* rel, float weight) {
        KGEdge e;
        e.srcNodeId = src;
        e.dstNodeId = dst;
        e.relation = rel;
        e.weight = weight;
        REQUIRE(fix.store->addEdge(e).has_value());
    };

    addEdge(fileA, docA, "has_version", 1.0f);
    addEdge(docA, sym1, "calls", 0.9f);
    addEdge(docA, sym2, "calls", 0.5f);
    addEdge(sym3, docA, "references", 0.95f); // incoming edge to docA
    addEdge(fileB, sym1, "includes", 0.7f);

    // Direct test of getEdgesBidirectionalBatch ordering and per-node limit
    auto bidirBatch =
        fix.store->getEdgesBidirectionalBatch({docA, fileB, docA, 999999}, std::nullopt, 2);
    REQUIRE(bidirBatch.has_value());
    REQUIRE(bidirBatch.value().contains(docA));
    REQUIRE(bidirBatch.value().at(docA).size() == 2);
    // Highest weights for docA are 1.0 (has_version) and 0.95 (incoming references)
    CHECK(bidirBatch.value().at(docA)[0].weight >= bidirBatch.value().at(docA)[1].weight);
    CHECK(bidirBatch.value().at(docA)[0].relation == "has_version");
    CHECK(bidirBatch.value().at(docA)[1].relation == "references");
    REQUIRE(bidirBatch.value().contains(fileB));
    CHECK(bidirBatch.value().at(fileB).size() == 1);
    CHECK_FALSE(bidirBatch.value().contains(999999));

    // Relation-filtered batch query
    auto callsOnly =
        fix.store->getEdgesBidirectionalBatch({docA, fileB}, std::string_view("calls"), 10);
    REQUIRE(callsOnly.has_value());
    REQUIRE(callsOnly.value().contains(docA));
    CHECK(callsOnly.value().at(docA).size() == 2);
    CHECK_FALSE(callsOnly.value().contains(fileB));

    // Parity between collectFileRelationSummariesBatch and collectFileRelationSummary
    std::vector<FileRelationQuery> queries{
        FileRelationQuery{.path = "/repo/a.cpp", .hash = std::string_view("hashA")},
        FileRelationQuery{.path = "/repo/b.cpp", .hash = std::nullopt},
        FileRelationQuery{.path = "/repo/missing.cpp", .hash = std::string_view("nohash")},
        FileRelationQuery{.path = "", .hash = std::nullopt},
    };
    auto batch = collectFileRelationSummariesBatch(fix.store.get(), queries);
    REQUIRE(batch.size() == queries.size());

    for (std::size_t i = 0; i < queries.size(); ++i) {
        auto single = collectFileRelationSummary(fix.store.get(), queries[i].path, queries[i].hash);
        REQUIRE(batch[i].has_value() == single.has_value());
        if (single.has_value()) {
            CHECK(batch[i]->totalEdges == single->totalEdges);
            CHECK(batch[i]->topRelations == single->topRelations);
        }
    }
    REQUIRE(batch[0].has_value());
    CHECK(batch[0]->totalEdges == 4);
    CHECK(batch[0]->topRelations.front().first == "calls");
    CHECK(batch[0]->topRelations.front().second == 2);
    REQUIRE(batch[1].has_value());
    CHECK(batch[1]->totalEdges == 1);
    CHECK(batch[1]->topRelations.front().first == "includes");
    CHECK_FALSE(batch[2].has_value());
    CHECK_FALSE(batch[3].has_value());
}

TEST_CASE("KGRelationSummary batch cache invalidates on KG writes and isolates store instances",
          "[unit][metadata][kg][relations][cache]") {
    KGRelationSummaryFixture fix;

    KGNode fileNode;
    fileNode.nodeKey = "path:file:/repo/cached.cpp";
    fileNode.type = std::string("file");
    auto fileId = fix.store->upsertNode(fileNode);
    REQUIRE(fileId.has_value());

    KGNode sym1;
    sym1.nodeKey = "symbol:c1";
    sym1.type = std::string("symbol");
    auto sym1Id = fix.store->upsertNode(sym1);
    REQUIRE(sym1Id.has_value());

    KGNode sym2;
    sym2.nodeKey = "symbol:c2";
    sym2.type = std::string("symbol");
    auto sym2Id = fix.store->upsertNode(sym2);
    REQUIRE(sym2Id.has_value());

    KGEdge edge1;
    edge1.srcNodeId = fileId.value();
    edge1.dstNodeId = sym1Id.value();
    edge1.relation = "calls";
    REQUIRE(fix.store->addEdge(edge1).has_value());

    const std::vector<FileRelationQuery> queries{
        FileRelationQuery{.path = "/repo/cached.cpp", .hash = std::nullopt},
    };

    const auto genBefore = fix.store->changeGeneration();
    auto first = collectFileRelationSummariesBatch(fix.store.get(), queries);
    auto second = collectFileRelationSummariesBatch(fix.store.get(), queries);
    REQUIRE(first.size() == 1);
    REQUIRE(first[0].has_value());
    CHECK(first[0]->totalEdges == 1);
    REQUIRE(second.size() == 1);
    REQUIRE(second[0].has_value());
    CHECK(second[0]->totalEdges == 1);
    CHECK(fix.store->changeGeneration() == genBefore);

    // Mutate the KG: changeGeneration() advances and the next query must reflect the new edge.
    KGEdge edge2;
    edge2.srcNodeId = fileId.value();
    edge2.dstNodeId = sym2Id.value();
    edge2.relation = "includes";
    REQUIRE(fix.store->addEdge(edge2).has_value());
    CHECK(fix.store->changeGeneration() > genBefore);

    auto afterWrite = collectFileRelationSummariesBatch(fix.store.get(), queries);
    REQUIRE(afterWrite.size() == 1);
    REQUIRE(afterWrite[0].has_value());
    CHECK(afterWrite[0]->totalEdges == 2);

    // A separate store instance must have a distinct instanceId so caches cannot collide.
    KGRelationSummaryFixture secondFix;
    CHECK(secondFix.store->instanceId() != fix.store->instanceId());
    auto emptyResult = collectFileRelationSummariesBatch(secondFix.store.get(), queries);
    REQUIRE(emptyResult.size() == 1);
    CHECK_FALSE(emptyResult[0].has_value());
}
