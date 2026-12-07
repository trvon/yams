// Catch2 tests for KG Scorer (Simple implementation)
// Migrated from GTest: kg_scorer_simple_test.cpp

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/kg_scorer.h>

using namespace yams;
using namespace yams::metadata;
using namespace yams::search;

// Forward-declare the simple scorer factory implemented in kg_scorer_simple.cpp
namespace yams::app::services {
class IGraphQueryService;
}

namespace yams::search {
std::shared_ptr<KGScorer>
makeSimpleKGScorer(std::shared_ptr<yams::metadata::KnowledgeGraphStore> store,
                   std::shared_ptr<yams::app::services::IGraphQueryService> graphService = nullptr);
}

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
} // namespace

TEST_CASE("SimpleKGScorer - ScoresEntityAndStructuralOverlap", "[search][kg_scorer][catch2]") {
    auto dbPath = tempDbPath("kg_scorer_simple_");

    // Create KG store (runs migrations) and a repo on same DB
    KnowledgeGraphStoreConfig cfg{};
    auto sres = makeSqliteKnowledgeGraphStore(dbPath.string(), cfg);
    REQUIRE(sres.has_value());
    auto store = std::move(sres.value());

    ConnectionPoolConfig pcfg;
    auto pool = std::make_unique<ConnectionPool>(dbPath.string(), pcfg);
    auto init = pool->initialize();
    REQUIRE(init.has_value());
    auto repo = std::make_unique<MetadataRepository>(*pool);

    // Nodes A and B, alias for A, edge A->B
    auto ids = store->upsertNodes(
        {KGNode{.nodeKey = "ent:a", .label = std::string("A"), .type = std::string("entity")},
         KGNode{.nodeKey = "ent:b", .label = std::string("B"), .type = std::string("entity")}});
    REQUIRE(ids.has_value());
    REQUIRE(ids.value().size() == 2u);

    KGAlias aa{.nodeId = ids.value()[0],
               .alias = std::string("alpha"),
               .source = std::string("test"),
               .confidence = 1.0f};
    auto aaid = store->addAlias(aa);
    REQUIRE(aaid.has_value());

    KGEdge e{
        .srcNodeId = ids.value()[0], .dstNodeId = ids.value()[1], .relation = std::string("REL")};
    auto er = store->addEdge(e);
    REQUIRE(er.has_value());

    // Document 1 has entities A and B; Document 2 is empty/unrelated
    DocumentInfo d1;
    d1.filePath = "/tmp/doc1.txt";
    d1.fileName = "doc1.txt";
    d1.fileExtension = ".txt";
    d1.fileSize = 1;
    d1.sha256Hash = "hash1";
    d1.mimeType = "text/plain";
    d1.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    d1.modifiedTime = d1.createdTime;
    d1.indexedTime = d1.createdTime;
    auto did1 = repo->insertDocument(d1);
    REQUIRE(did1.has_value());

    DocumentInfo d2 = d1;
    d2.fileName = "doc2.txt";
    d2.filePath = "/tmp/doc2.txt";
    d2.sha256Hash = "hash2";
    auto did2 = repo->insertDocument(d2);
    REQUIRE(did2.has_value());

    DocEntity de1{
        .documentId = did1.value(), .entityText = std::string("A"), .nodeId = ids.value()[0]};
    DocEntity de2{
        .documentId = did1.value(), .entityText = std::string("B"), .nodeId = ids.value()[1]};
    auto ar = store->addDocEntities({de1, de2});
    REQUIRE(ar.has_value());

    // Build scorer
    auto scorer = makeSimpleKGScorer(std::shared_ptr<KnowledgeGraphStore>(store.release()));
    REQUIRE(scorer != nullptr);

    KGScoringConfig scfg;
    scfg.max_neighbors = 16;
    scfg.max_hops = 1;
    // This case checks which candidates get scores, not the budget: 100 ms ran out before the
    // second document on a loaded macOS runner.
    scfg.budget = std::chrono::seconds(5);
    scorer->setConfig(scfg);

    // Score two candidates
    std::vector<std::string> cands = {std::to_string(did1.value()), std::to_string(did2.value()),
                                      std::string("abc")};
    auto res = scorer->score("Find Alpha please", cands);
    REQUIRE(res.has_value());

    auto scores = res.value();
    REQUIRE(scores.count(std::to_string(did1.value())) == 1u);
    REQUIRE(scores.count(std::to_string(did2.value())) == 1u);
    REQUIRE(scores.count("abc") == 1u);

    auto s1 = scores[std::to_string(did1.value())];
    // Expect both components > 0 due to alias match (A) and neighbor overlap (B)
    CHECK(s1.entity > 0.0f);
    CHECK(s1.structural > 0.0f);

    auto s2 = scores[std::to_string(did2.value())];
    CHECK(s2.entity == 0.0f);
    CHECK(s2.structural == 0.0f);

    auto s3 = scores["abc"]; // non-numeric id should produce zero scores, but still present
    CHECK(s3.entity == 0.0f);
    CHECK(s3.structural == 0.0f);

    // Explanations best-effort: should be available for the hit
    auto expl = scorer->getLastExplanations();
    CHECK_FALSE(expl.empty());
}

TEST_CASE("SimpleKGScorer - neighbor union is one batched fetch", "[search][kg_scorer][catch2]") {
    auto dbPath = tempDbPath("kg_scorer_batch_");
    {
        auto bootstrap =
            makeSqliteKnowledgeGraphStore(dbPath.string(), KnowledgeGraphStoreConfig{});
        REQUIRE(bootstrap.has_value());
    }
    ConnectionPoolConfig pcfg;
    pcfg.minConnections = 1;
    pcfg.maxConnections = 1;
    auto pool = std::make_shared<ConnectionPool>(dbPath.string(), pcfg);
    REQUIRE(pool->initialize().has_value());
    auto sres = makeSqliteKnowledgeGraphStore(*pool, KnowledgeGraphStoreConfig{});
    REQUIRE(sres.has_value());
    std::shared_ptr<KnowledgeGraphStore> store(sres.value().release());

    // Eight query nodes, each aliased by one query token, each with one outgoing edge.
    std::vector<KGNode> nodes;
    for (int i = 0; i < 9; ++i) {
        nodes.push_back(KGNode{.nodeKey = "ent:q" + std::to_string(i),
                               .label = std::string("Q" + std::to_string(i)),
                               .type = std::string("entity")});
    }
    auto ids = store->upsertNodes(nodes);
    REQUIRE(ids.has_value());
    std::string query;
    for (int i = 0; i < 8; ++i) {
        REQUIRE(store
                    ->addAlias(KGAlias{.nodeId = ids.value()[i],
                                       .alias = std::string("term" + std::to_string(i)),
                                       .source = std::string("test"),
                                       .confidence = 1.0f})
                    .has_value());
        REQUIRE(store
                    ->addEdge(KGEdge{.srcNodeId = ids.value()[i],
                                     .dstNodeId = ids.value()[8],
                                     .relation = std::string("REL")})
                    .has_value());
        query += "term" + std::to_string(i) + " ";
    }

    auto scorer = makeSimpleKGScorer(store);
    REQUIRE(scorer != nullptr);
    KGScoringConfig scfg;
    scfg.max_neighbors = 16;
    scfg.max_hops = 1;
    scfg.budget = std::chrono::milliseconds(1000);
    scorer->setConfig(scfg);

    const auto uncached = [&]() {
        std::size_t count = 0;
        auto r = pool->withConnection([&](Database& db) -> Result<void> {
            count = db.getStatementCacheStats().uncachedPrepares;
            return Result<void>();
        });
        REQUIRE(r.has_value());
        return count;
    };
    std::vector<std::string> cands = {"1", "2"};
    REQUIRE(scorer->score(query, cands).has_value()); // warm-up
    const auto before = uncached();
    REQUIRE(scorer->score(query, cands).has_value());
    // Per-node neighbors() re-prepared once per query node (8); a batch is one IN query.
    CHECK(uncached() - before < 8);
    scorer.reset();
    store.reset();
    pool->shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("SimpleKGScorer - concurrent per-call score isolates configs and explanations",
          "[search][kg_scorer][concurrency][catch2]") {
    auto dbPath = tempDbPath("kg_scorer_concurrent_");
    {
        auto bootstrap =
            makeSqliteKnowledgeGraphStore(dbPath.string(), KnowledgeGraphStoreConfig{});
        REQUIRE(bootstrap.has_value());
    }

    ConnectionPoolConfig pcfg;
    pcfg.minConnections = 2;
    pcfg.maxConnections = 4;
    auto pool = std::make_shared<ConnectionPool>(dbPath.string(), pcfg);
    REQUIRE(pool->initialize().has_value());
    auto repo = std::make_unique<MetadataRepository>(*pool);
    auto sres = makeSqliteKnowledgeGraphStore(*pool, KnowledgeGraphStoreConfig{});
    REQUIRE(sres.has_value());
    std::shared_ptr<KnowledgeGraphStore> store(sres.value().release());

    // Graph: A --(REL_A)--> B, C --(REL_B)--> D, with an extra 2-hop edge A -> B -> E.
    auto ids = store->upsertNodes(
        {KGNode{.nodeKey = "ent:a", .label = std::string("AlphaNode"), .type = std::string("gene")},
         KGNode{.nodeKey = "ent:b", .label = std::string("BetaNode"), .type = std::string("gene")},
         KGNode{.nodeKey = "ent:c", .label = std::string("GammaNode"), .type = std::string("gene")},
         KGNode{.nodeKey = "ent:d", .label = std::string("DeltaNode"), .type = std::string("gene")},
         KGNode{.nodeKey = "ent:e",
                .label = std::string("EpsilonNode"),
                .type = std::string("gene")}});
    REQUIRE(ids.has_value());
    REQUIRE(ids.value().size() == 5u);

    REQUIRE(store
                ->addAlias(KGAlias{.nodeId = ids.value()[0],
                                   .alias = std::string("alpha"),
                                   .source = std::string("test"),
                                   .confidence = 1.0f})
                .has_value());
    REQUIRE(store
                ->addAlias(KGAlias{.nodeId = ids.value()[2],
                                   .alias = std::string("gamma"),
                                   .source = std::string("test"),
                                   .confidence = 1.0f})
                .has_value());

    REQUIRE(store
                ->addEdge(KGEdge{.srcNodeId = ids.value()[0],
                                 .dstNodeId = ids.value()[1],
                                 .relation = std::string("REL_A")})
                .has_value());
    REQUIRE(store
                ->addEdge(KGEdge{.srcNodeId = ids.value()[1],
                                 .dstNodeId = ids.value()[4],
                                 .relation = std::string("REL_A")})
                .has_value());
    REQUIRE(store
                ->addEdge(KGEdge{.srcNodeId = ids.value()[2],
                                 .dstNodeId = ids.value()[3],
                                 .relation = std::string("REL_B")})
                .has_value());

    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    auto insertDoc = [&](const std::string& name, const std::string& hash) {
        DocumentInfo d;
        d.filePath = "/tmp/" + name;
        d.fileName = name;
        d.fileExtension = ".txt";
        d.fileSize = 10;
        d.sha256Hash = hash;
        d.mimeType = "text/plain";
        d.createdTime = now;
        d.modifiedTime = now;
        d.indexedTime = now;
        auto id = repo->insertDocument(d);
        REQUIRE(id.has_value());
        return id.value();
    };

    const auto doc1 = insertDoc("doc_alpha.txt", "hash_alpha");
    const auto doc2 = insertDoc("doc_gamma.txt", "hash_gamma");

    REQUIRE(
        store
            ->addDocEntities(
                {DocEntity{.documentId = doc1, .entityText = "AlphaNode", .nodeId = ids.value()[0]},
                 DocEntity{
                     .documentId = doc1, .entityText = "EpsilonNode", .nodeId = ids.value()[4]},
                 DocEntity{.documentId = doc2, .entityText = "GammaNode", .nodeId = ids.value()[2]},
                 DocEntity{
                     .documentId = doc2, .entityText = "DeltaNode", .nodeId = ids.value()[3]}})
            .has_value());

    auto scorer = makeSimpleKGScorer(store);
    REQUIRE(scorer != nullptr);

    // Base scorer config has path enumeration disabled and max_hops=1; concurrent per-call calls
    // must never mutate it or `getLastExplanations()`.
    KGScoringConfig baseCfg;
    baseCfg.max_neighbors = 16;
    baseCfg.max_hops = 1;
    baseCfg.enable_path_enumeration = false;
    baseCfg.budget = std::chrono::seconds(5);
    scorer->setConfig(baseCfg);

    KGScoringConfig altBaseCfg = baseCfg;
    altBaseCfg.max_neighbors = 24;

    KGScoringConfig cfgA = baseCfg;
    cfgA.enable_path_enumeration = true;
    cfgA.max_hops = 2;
    cfgA.max_paths = 16;

    KGScoringConfig cfgB = baseCfg;
    cfgB.enable_path_enumeration = false;
    cfgB.max_hops = 1;

    const std::string doc1Id = std::to_string(doc1);
    const std::string doc2Id = std::to_string(doc2);
    const std::vector<std::string> candsA = {doc1Id};
    const std::vector<std::string> candsB = {doc2Id};

    constexpr int kIterations = 24;
    std::atomic<int> failures{0};
    std::promise<void> go;
    auto goFuture = go.get_future().share();

    auto workerA = [&]() {
        goFuture.wait();
        for (int i = 0; i < kIterations; ++i) {
            const auto snap = scorer->getConfig();
            if (snap.enable_path_enumeration || snap.max_hops != 1 ||
                (snap.max_neighbors != baseCfg.max_neighbors &&
                 snap.max_neighbors != altBaseCfg.max_neighbors)) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            std::vector<KGExplain> explA;
            auto res = scorer->score("alpha query", candsA, cfgA, &explA);
            if (!res || res.value().count(doc1Id) != 1u || explA.size() != 1u ||
                explA[0].id != doc1Id) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            const auto& score = res.value().at(doc1Id);
            auto pathIt = score.features.find("feature_path_support_score");
            if (score.entity <= 0.0f || pathIt == score.features.end() || pathIt->second <= 0.0f) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
        }
    };

    auto workerB = [&]() {
        goFuture.wait();
        for (int i = 0; i < kIterations; ++i) {
            const auto snap = scorer->getConfig();
            if (snap.enable_path_enumeration || snap.max_hops != 1 ||
                (snap.max_neighbors != baseCfg.max_neighbors &&
                 snap.max_neighbors != altBaseCfg.max_neighbors)) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            std::vector<KGExplain> explB;
            auto res = scorer->score("gamma query", candsB, cfgB, &explB);
            if (!res || res.value().count(doc2Id) != 1u || explB.size() != 1u ||
                explB[0].id != doc2Id) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            const auto& score = res.value().at(doc2Id);
            if (score.entity <= 0.0f || score.structural <= 0.0f ||
                score.features.contains("feature_path_support_score")) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
        }
    };

    auto configWorker = [&]() {
        goFuture.wait();
        for (int i = 0; i < kIterations; ++i) {
            scorer->setConfig((i % 2 == 0) ? altBaseCfg : baseCfg);
            const auto snap = scorer->getConfig();
            if (snap.enable_path_enumeration || snap.max_hops != 1 ||
                (snap.max_neighbors != baseCfg.max_neighbors &&
                 snap.max_neighbors != altBaseCfg.max_neighbors)) {
                failures.fetch_add(1, std::memory_order_relaxed);
                return;
            }
        }
        scorer->setConfig(baseCfg);
    };

    std::thread t1(workerA);
    std::thread t2(workerB);
    std::thread t3(workerA);
    std::thread t4(workerB);
    std::thread t5(configWorker);
    go.set_value();
    t1.join();
    t2.join();
    t3.join();
    t4.join();
    t5.join();

    CHECK(failures.load() == 0);
    // Base config and legacy last_expl_ remain untouched by per-call overload.
    const auto finalCfg = scorer->getConfig();
    CHECK_FALSE(finalCfg.enable_path_enumeration);
    CHECK(finalCfg.max_hops == 1);
    CHECK(finalCfg.max_neighbors == baseCfg.max_neighbors);
    CHECK(scorer->getLastExplanations().empty());

    scorer.reset();
    repo.reset();
    store.reset();
    pool->shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}
