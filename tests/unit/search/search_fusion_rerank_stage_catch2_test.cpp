// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include "src/search/search_fusion_stage.h"
#include "src/search/search_rerank_stage.h"

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/search/search_tracing.h>

#include <nlohmann/json.hpp>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using yams::Error;
using yams::ErrorCode;
using yams::Result;
using yams::search::ComponentResult;
using yams::search::KGExplain;
using yams::search::KGScore;
using yams::search::KGScorer;
using yams::search::KGScoringConfig;
using yams::search::SearchEngineConfig;
using yams::search::SearchResult;
using yams::search::TopologyEvidenceByCandidate;
using yams::search::detail::buildSearchRerankPipelinePlan;
using yams::search::detail::CrossRerankOutcome;
using yams::search::detail::FusionStageRequest;
using yams::search::detail::LexicalRerankOutcome;
using yams::search::detail::RerankStageRequest;
using yams::search::detail::RerankSubstageStatus;
using yams::search::detail::resetGraphRerankGateDiagnosticForTesting;
using yams::search::detail::runSearchFusionStage;
using yams::search::detail::runSearchRerankStage;

namespace {

ComponentResult makeComponent(std::string hash, std::string path, ComponentResult::Source source,
                              float score, std::size_t rank) {
    ComponentResult cr;
    cr.documentHash = std::move(hash);
    cr.filePath = std::move(path);
    cr.source = source;
    cr.score = score;
    cr.rank = rank;
    return cr;
}

SearchResult makeSearchResult(std::string hash, std::string fileName, std::string snippet,
                              double score) {
    SearchResult r;
    r.document.sha256Hash = std::move(hash);
    r.document.fileName = std::move(fileName);
    r.document.filePath = "/corpus/" + r.document.fileName;
    r.snippet = std::move(snippet);
    r.score = score;
    return r;
}

SearchEngineConfig baseFusionConfig() {
    SearchEngineConfig cfg;
    cfg.maxResults = 20;
    cfg.textWeight = 0.50f;
    cfg.vectorWeight = 0.50f;
    cfg.graphTextWeight = 0.20f;
    cfg.graphVectorWeight = 0.20f;
    cfg.vectorOnlyThreshold = 0.72f;
    cfg.topologyMedoidBoost = 0.0f;
    cfg.enableGraphRerank = false;
    cfg.enableReranking = false;
    cfg.lexicalRerankDepth = 0;
    cfg.conceptBoostWeight = 0.0f;
    return cfg;
}

class StubKGScorer final : public KGScorer {
public:
    void setConfig(const KGScoringConfig& cfg) override {
        cfg_ = cfg;
        ++setConfigCalls;
    }
    KGScoringConfig getConfig() const override { return cfg_; }

    Result<std::unordered_map<std::string, KGScore>>
    score(const std::string& queryText, const std::vector<std::string>& candidateIds) override {
        lastQuery = queryText;
        lastCandidates = candidateIds;
        if (failScoring) {
            return Error{ErrorCode::InternalError, "injected kg scorer error"};
        }
        return scores;
    }

    std::vector<KGExplain> getLastExplanations() const override { return explanations; }

    KGScoringConfig cfg_;
    std::size_t setConfigCalls{0};
    std::unordered_map<std::string, KGScore> scores;
    std::vector<KGExplain> explanations;
    bool failScoring{false};
    std::string lastQuery;
    std::vector<std::string> lastCandidates;
};

struct TempDirGuard {
    std::filesystem::path dir;
    explicit TempDirGuard(const char* prefix) {
        dir = std::filesystem::temp_directory_path() /
              (std::string(prefix) + std::to_string(std::random_device{}()));
        std::filesystem::create_directories(dir);
    }
    ~TempDirGuard() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

} // namespace

TEST_CASE("runSearchFusionStage extracts pre-fusion signals and fuses multi-component candidates",
          "[search][fusion-stage][catch2]") {
    const std::vector<ComponentResult> components = {
        makeComponent("hash_both", "/corpus/both.txt", ComponentResult::Source::Text, 0.90f, 0),
        makeComponent("hash_both", "/corpus/both.txt", ComponentResult::Source::Vector, 0.85f, 1),
        makeComponent("hash_text", "/corpus/text.txt", ComponentResult::Source::Text, 0.70f, 1),
        makeComponent("hash_vec", "/corpus/vec.txt", ComponentResult::Source::Vector, 0.88f, 0),
    };
    const TopologyEvidenceByCandidate emptyTopology;
    const std::unordered_set<std::string> emptyMedoids;
    const SearchEngineConfig cfg = baseFusionConfig();

    auto res = runSearchFusionStage(FusionStageRequest{
        .allComponentResults = components,
        .topologyCandidateEvidence = emptyTopology,
        .topologyMedoidHashes = emptyMedoids,
        .workingConfig = cfg,
        .stageTraceEnabled = false,
    });
    REQUIRE(res.has_value());
    const auto& out = res.value();

    CHECK(out.preFusionDocIds.size() == 3);
    CHECK(out.lexicalHitCount == 2);
    CHECK(out.postFusionResultCount == out.results.size());
    CHECK(out.postFusionAllDocIds.size() == out.results.size());
    CHECK(out.evidenceTrace.inputComponents == 4);
    CHECK(out.evidenceTrace.finalCandidates == out.results.size());
    CHECK(out.fusionTimeMicros >= 0);
    CHECK_FALSE(out.noAnchorThresholdRelaxed);
    CHECK(out.effectiveVectorOnlyThreshold == Catch::Approx(0.72f));
    CHECK(out.postFusionSnapshot.empty());
    CHECK(out.graphlessPostFusionSnapshot.empty());

    REQUIRE(out.preFusionSignals.size() == 3);
    const std::string bothDocId = yams::search::documentIdForTrace("/corpus/both.txt", "hash_both");
    const auto bothIt = out.preFusionSignals.find(bothDocId);
    REQUIRE(bothIt != out.preFusionSignals.end());
    CHECK(bothIt->second.hasAnchoring);
    CHECK(bothIt->second.hasVector);
    CHECK(bothIt->second.maxVectorRaw == Catch::Approx(0.85));
    CHECK(bothIt->second.bestTextRank == 0);
    CHECK(bothIt->second.bestVectorRank == 1);

    const std::string vecDocId = yams::search::documentIdForTrace("/corpus/vec.txt", "hash_vec");
    const auto vecIt = out.preFusionSignals.find(vecDocId);
    REQUIRE(vecIt != out.preFusionSignals.end());
    CHECK_FALSE(vecIt->second.hasAnchoring);
    CHECK(vecIt->second.hasVector);
    CHECK(vecIt->second.maxVectorRaw == Catch::Approx(0.88));
}

TEST_CASE("runSearchFusionStage relaxes vectorOnlyThreshold only when no text anchor exists",
          "[search][fusion-stage][catch2]") {
    const TopologyEvidenceByCandidate emptyTopology;
    const std::unordered_set<std::string> emptyMedoids;
    const SearchEngineConfig cfg = baseFusionConfig(); // vectorOnlyThreshold = 0.72f

    SECTION(
        "unanchored vector-only pool relaxes threshold to 0.50 without mutating request config") {
        const std::vector<ComponentResult> components = {
            makeComponent("hash_v1", "/corpus/v1.txt", ComponentResult::Source::Vector, 0.60f, 0),
        };
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = emptyMedoids,
            .workingConfig = cfg,
            .stageTraceEnabled = false,
        });
        REQUIRE(res.has_value());
        CHECK(res.value().noAnchorThresholdRelaxed);
        CHECK(res.value().effectiveVectorOnlyThreshold == Catch::Approx(0.50f));
        CHECK(cfg.vectorOnlyThreshold == Catch::Approx(0.72f));
        REQUIRE(res.value().results.size() == 1);
        CHECK(res.value().results.front().document.sha256Hash == "hash_v1");
    }

    SECTION("anchored pool preserves configured vectorOnlyThreshold") {
        const std::vector<ComponentResult> components = {
            makeComponent("hash_t1", "/corpus/t1.txt", ComponentResult::Source::Text, 0.80f, 0),
            makeComponent("hash_v1", "/corpus/v1.txt", ComponentResult::Source::Vector, 0.60f, 0),
        };
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = emptyMedoids,
            .workingConfig = cfg,
            .stageTraceEnabled = false,
        });
        REQUIRE(res.has_value());
        CHECK_FALSE(res.value().noAnchorThresholdRelaxed);
        CHECK(res.value().effectiveVectorOnlyThreshold == Catch::Approx(0.72f));
    }
}

TEST_CASE("runSearchFusionStage applies deterministic medoid boost when hashes match",
          "[search][fusion-stage][catch2]") {
    const std::vector<ComponentResult> components = {
        makeComponent("hash_a", "/corpus/a.txt", ComponentResult::Source::Text, 0.90f, 0),
        makeComponent("hash_b", "/corpus/b.txt", ComponentResult::Source::Text, 0.88f, 1),
    };
    const TopologyEvidenceByCandidate emptyTopology;
    auto cfg = baseFusionConfig();
    cfg.topologyMedoidBoost = 0.25f;

    SECTION("matching medoid hash is boosted and promoted") {
        const std::unordered_set<std::string> medoids = {"hash_b"};
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = medoids,
            .workingConfig = cfg,
            .stageTraceEnabled = false,
        });
        REQUIRE(res.has_value());
        const auto& out = res.value();
        CHECK(out.medoidBoostEvaluated);
        CHECK(out.medoidBoostApplied);
        CHECK(out.medoidBoostedCount == 1);
        REQUIRE(out.results.size() == 2);
        CHECK(out.results.front().document.sha256Hash == "hash_b");
    }

    SECTION("non-matching medoid hash records zero boosted count") {
        const std::unordered_set<std::string> medoids = {"hash_other"};
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = medoids,
            .workingConfig = cfg,
            .stageTraceEnabled = false,
        });
        REQUIRE(res.has_value());
        const auto& out = res.value();
        CHECK(out.medoidBoostEvaluated);
        CHECK_FALSE(out.medoidBoostApplied);
        CHECK(out.medoidBoostedCount == 0);
        REQUIRE(out.results.size() == 2);
        CHECK(out.results.front().document.sha256Hash == "hash_a");
    }
}

TEST_CASE("runSearchFusionStage populates graphlessPostFusionSnapshot iff stageTraceEnabled",
          "[search][fusion-stage][catch2]") {
    const std::vector<ComponentResult> components = {
        makeComponent("hash_base", "/corpus/base.txt", ComponentResult::Source::Text, 0.80f, 0),
        makeComponent("hash_graph", "/corpus/graph.txt", ComponentResult::Source::GraphText, 0.95f,
                      0),
    };
    const TopologyEvidenceByCandidate emptyTopology;
    const std::unordered_set<std::string> emptyMedoids;
    const auto cfg = baseFusionConfig();

    SECTION("stageTraceEnabled false leaves snapshots empty") {
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = emptyMedoids,
            .workingConfig = cfg,
            .stageTraceEnabled = false,
        });
        REQUIRE(res.has_value());
        CHECK(res.value().postFusionSnapshot.empty());
        CHECK(res.value().graphlessPostFusionSnapshot.empty());
    }

    SECTION("stageTraceEnabled true captures postFusion and graphless snapshots") {
        auto res = runSearchFusionStage(FusionStageRequest{
            .allComponentResults = components,
            .topologyCandidateEvidence = emptyTopology,
            .topologyMedoidHashes = emptyMedoids,
            .workingConfig = cfg,
            .stageTraceEnabled = true,
        });
        REQUIRE(res.has_value());
        const auto& out = res.value();
        REQUIRE(out.postFusionSnapshot.size() == 2);
        REQUIRE(out.graphlessPostFusionSnapshot.size() == 1);
        CHECK(out.graphlessPostFusionSnapshot.front().document.sha256Hash == "hash_base");
    }
}

TEST_CASE("runSearchRerankStage is a no-op when KG, lexical, cross, and concepts are absent",
          "[search][rerank-stage][catch2]") {
    std::vector<SearchResult> results = {
        makeSearchResult("h1", "a.txt", "first snippet", 0.9),
        makeSearchResult("h2", "b.txt", "second snippet", 0.6),
        makeSearchResult("h3", "c.txt", "third snippet", 0.3),
    };
    const auto original = results;
    const auto cfg = baseFusionConfig();
    const std::string query = "test query";
    const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), false, false);

    auto outcome = runSearchRerankStage(RerankStageRequest{
        .results = results,
        .query = query,
        .workingConfig = cfg,
        .rerankPlan = plan,
        .crossRerankScoringMode = "unknown",
    });

    CHECK_FALSE(outcome.graphRerankRan);
    CHECK_FALSE(outcome.graphRerankApplied);
    CHECK(outcome.graphRerankStatus == RerankSubstageStatus::NotRun);
    CHECK_FALSE(outcome.lexicalRerankRan);
    CHECK_FALSE(outcome.crossRerankRan);
    CHECK_FALSE(outcome.conceptBoostApplied);
    REQUIRE(results.size() == original.size());
    for (std::size_t i = 0; i < results.size(); ++i) {
        CHECK(results[i].document.sha256Hash == original[i].document.sha256Hash);
        CHECK(results[i].score == Catch::Approx(original[i].score));
    }
}

TEST_CASE(
    "runSearchRerankStage graph-rerank gate diagnostic guards null kgStore and missing KG doc",
    "[search][rerank-stage][regression][catch2]") {
    struct GraphGateDiagnosticGuard {
        GraphGateDiagnosticGuard() { resetGraphRerankGateDiagnosticForTesting(); }
        ~GraphGateDiagnosticGuard() { resetGraphRerankGateDiagnosticForTesting(); }
    };

    auto scorer = std::make_shared<StubKGScorer>();
    const auto cfg = baseFusionConfig(); // graph rerank disabled; diagnostic gate still probes
    const std::string query = "missing doc regression";

    SECTION("kgScorer present with null kgStore does not crash") {
        GraphGateDiagnosticGuard diagGuard;
        std::vector<SearchResult> results = {
            makeSearchResult("hash_missing_store", "doc.txt", "snippet", 0.8),
        };
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), true, false);

        REQUIRE_NOTHROW([&]() {
            auto outcome = runSearchRerankStage(RerankStageRequest{
                .results = results,
                .query = query,
                .workingConfig = cfg,
                .rerankPlan = plan,
                .kgScorer = scorer,
                .kgStore = nullptr,
                .crossRerankScoringMode = "unknown",
            });
            CHECK_FALSE(outcome.graphRerankApplied);
        }());
    }

    SECTION(
        "kgScorer present with document absent from kgStore does not throw bad_optional_access") {
        GraphGateDiagnosticGuard diagGuard;
        TempDirGuard tmp("yams_rerank_kg_guard_");
        yams::metadata::KnowledgeGraphStoreConfig kgCfg{};
        auto storeRes =
            yams::metadata::makeSqliteKnowledgeGraphStore((tmp.dir / "kg.db").string(), kgCfg);
        REQUIRE(storeRes.has_value());
        std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore(std::move(storeRes.value()));

        std::vector<SearchResult> results = {
            makeSearchResult("hash_not_in_kg", "absent.txt", "snippet", 0.8),
        };
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), true, false);

        REQUIRE_NOTHROW([&]() {
            auto outcome = runSearchRerankStage(RerankStageRequest{
                .results = results,
                .query = query,
                .workingConfig = cfg,
                .rerankPlan = plan,
                .kgScorer = scorer,
                .kgStore = kgStore,
                .crossRerankScoringMode = "unknown",
            });
            CHECK_FALSE(outcome.graphRerankApplied);
        }());
    }
}

TEST_CASE("runSearchRerankStage propagates cross-rerank, graph-rerank, and concept-boost outcomes",
          "[search][rerank-stage][catch2]") {
    SECTION("cross rerank telemetry and trace JSON propagate accurately") {
        std::vector<SearchResult> results = {
            makeSearchResult("h1", "a.txt", "alpha snippet", 0.9),
            makeSearchResult("h2", "b.txt", "beta snippet", 0.6),
            makeSearchResult("h3", "c.txt", "gamma snippet", 0.3),
        };
        auto cfg = baseFusionConfig();
        cfg.enableReranking = true;
        cfg.rerankTopK = 3;
        cfg.rerankReplaceScores = true;
        cfg.rerankScoreGapThreshold = 0.0f;
        const std::string query = "gamma";
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), false, true);

        auto outcome = runSearchRerankStage(RerankStageRequest{
            .results = results,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .crossReranker = [](const std::string&, const std::vector<std::string>&)
                -> Result<std::vector<float>> { return std::vector<float>{0.1f, 0.5f, 0.9f}; },
            .crossRerankScoringMode = "simeon_outer_maxsim",
            .stageTraceEnabled = true,
        });

        CHECK(outcome.crossRerankRan);
        CHECK(outcome.crossRerankApplied);
        CHECK(outcome.crossRerankAvailable);
        CHECK(outcome.crossRerankWindow == 3);
        CHECK(outcome.crossRerankScoringMode == "simeon_outer_maxsim");
        CHECK(outcome.crossRerankSimeonOuterMaxSim);
        CHECK(outcome.crossRerankOutcome.status == CrossRerankOutcome::Status::Applied);
        CHECK(outcome.rerankGuardScoreGap == Catch::Approx(0.4).margin(1e-4));
        CHECK(results.front().document.sha256Hash == "h3");

        auto traceJson = nlohmann::json::parse(outcome.rerankWindowTraceJson);
        REQUIRE(traceJson.is_array());
        CHECK(traceJson.size() == 3);
    }

    SECTION("concept boost uses materializeConcepts callback and reports conceptBoostApplied") {
        std::vector<SearchResult> results = {
            makeSearchResult("h1", "plain.txt", "nothing special here", 1.0),
            makeSearchResult("h2", "target.txt", "discusses ribosome folding", 1.0),
        };
        auto cfg = baseFusionConfig();
        cfg.conceptBoostWeight = 0.15f;
        cfg.conceptMaxBoost = 0.30f;
        const std::string query = "ribosome";
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), false, false);

        int materializeCalls = 0;
        bool sawCollectTextsTrue = false;
        auto outcome = runSearchRerankStage(RerankStageRequest{
            .results = results,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .crossRerankScoringMode = "unknown",
            .materializeConcepts =
                [&materializeCalls, &sawCollectTextsTrue](bool, bool collectTexts) {
                    ++materializeCalls;
                    sawCollectTextsTrue = collectTexts;
                    return collectTexts ? std::vector<std::string>{"ribosome"}
                                        : std::vector<std::string>{};
                },
        });

        CHECK(materializeCalls == 1);
        CHECK(sawCollectTextsTrue);
        CHECK(outcome.conceptBoostApplied);
        CHECK(results.front().document.sha256Hash == "h2");
        CHECK(results.front().score > 1.0);
    }

    SECTION("concept boost disabled still invokes materializeConcepts for side effects without "
            "requesting text copies") {
        std::vector<SearchResult> results = {
            makeSearchResult("h1", "plain.txt", "nothing special here", 1.0),
            makeSearchResult("h2", "target.txt", "discusses ribosome folding", 1.0),
        };
        auto cfg = baseFusionConfig();
        cfg.conceptBoostWeight = 0.0f;
        cfg.conceptMaxBoost = 0.30f;
        const std::string query = "ribosome";
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), false, false);

        int materializeCalls = 0;
        bool sawCollectTexts = true;
        auto outcome = runSearchRerankStage(RerankStageRequest{
            .results = results,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .crossRerankScoringMode = "unknown",
            .materializeConcepts =
                [&materializeCalls, &sawCollectTexts](bool, bool collectTexts) {
                    ++materializeCalls;
                    sawCollectTexts = collectTexts;
                    return std::vector<std::string>{};
                },
        });

        CHECK(materializeCalls == 1);
        CHECK_FALSE(sawCollectTexts);
        CHECK_FALSE(outcome.conceptBoostApplied);
    }

    SECTION("graph rerank boosts scored candidate and restores displaced lexical anchor") {
        auto scorer = std::make_shared<StubKGScorer>();
        KGScore strongScore;
        strongScore.entity = 1.0f;
        strongScore.structural = 1.0f;
        strongScore.features["feature_query_coverage_ratio"] = 1.0f;
        strongScore.features["feature_path_support_score"] = 1.0f;
        scorer->scores["h_vec"] = strongScore;
        scorer->explanations.push_back(KGExplain{
            .id = "h_vec",
            .components = {{"entity", 1.0}},
            .reasons = {"matched test concept"},
        });

        SearchResult anchored = makeSearchResult("h_lex", "lex.txt", "anchored text", 0.55);
        anchored.keywordScore = 0.9;
        SearchResult vectorDoc = makeSearchResult("h_vec", "vec.txt", "vector text", 0.50);
        std::vector<SearchResult> results = {anchored, vectorDoc};
        const std::vector<SearchResult> graphlessSnapshot = {anchored};

        auto cfg = baseFusionConfig();
        cfg.enableGraphRerank = true;
        cfg.graphRerankTopN = 2;
        cfg.graphRerankWeight = 0.50f;
        cfg.graphRerankMaxBoost = 0.50f;
        cfg.graphRerankMinSignal = 0.01f;
        cfg.graphCorroborationFloor = 1.0f;
        cfg.graphUseQueryConcepts = true;
        cfg.graphMaxNeighbors = 42;
        cfg.graphMaxHops = 3;
        cfg.graphEnablePathEnumeration = true;

        const std::string query = "test";
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), true, false);

        auto outcome = runSearchRerankStage(RerankStageRequest{
            .results = results,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .kgScorer = scorer,
            .graphlessPostFusionSnapshot = &graphlessSnapshot,
            .stageTraceEnabled = true,
            .materializeConcepts = [](bool, bool) { return std::vector<std::string>{"alpha"}; },
        });

        CHECK(outcome.graphRerankRan);
        CHECK(outcome.graphRerankApplied);
        CHECK(outcome.graphRerankStatus == RerankSubstageStatus::Applied);
        CHECK(outcome.graphMatchedCandidates == 1);
        CHECK(outcome.graphBoostedDocs == 1);
        CHECK(outcome.graphQueryConceptCount == 1);
        CHECK(scorer->lastQuery.find("alpha") != std::string::npos);
        CHECK(scorer->setConfigCalls == 1);
        CHECK(scorer->getConfig().max_neighbors == 42);
        CHECK(scorer->getConfig().max_hops == 3);
        CHECK(scorer->getConfig().enable_path_enumeration);
        CHECK(outcome.graphCommunityStatsRecorded);
        CHECK(outcome.graphTraceJsonRecorded);
        CHECK(outcome.postGraphSnapshot.size() == 2);
        // Lexical-anchor guard restores `h_lex` after graph rerank promotes `h_vec` above it.
        CHECK(outcome.graphRerankGuardReplacementCount == 1);
        CHECK(results.front().document.sha256Hash == "h_lex");

        // Without a graphless snapshot, `h_vec` remains promoted at rank 0.
        std::vector<SearchResult> unguardedResults = {anchored, vectorDoc};
        auto unguardedOutcome = runSearchRerankStage(RerankStageRequest{
            .results = unguardedResults,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .kgScorer = scorer,
            .stageTraceEnabled = false,
        });
        CHECK(unguardedOutcome.graphRerankApplied);
        CHECK(unguardedOutcome.graphRerankGuardReplacementCount == 0);
        CHECK(unguardedResults.front().document.sha256Hash == "h_vec");
    }

    SECTION("lexical deep rerank invokes repository scorer and records outcome telemetry") {
        TempDirGuard tmp("yams_rerank_lex_");
        const auto dbPath = (tmp.dir / "meta.db").string();
        {
            yams::metadata::Database db;
            REQUIRE(db.open(dbPath, yams::metadata::ConnectionMode::Create));
            yams::metadata::MigrationManager mm(db);
            REQUIRE(mm.initialize());
            mm.registerMigrations(yams::metadata::YamsMetadataMigrations::getAllMigrations());
            REQUIRE(mm.migrate());
            db.close();
        }
        yams::metadata::ConnectionPoolConfig poolCfg;
        poolCfg.minConnections = 1;
        poolCfg.maxConnections = 1;
        auto pool = std::make_shared<yams::metadata::ConnectionPool>(dbPath, poolCfg);
        REQUIRE(pool->initialize().has_value());
        auto repo = std::make_shared<yams::metadata::MetadataRepository>(*pool);

        const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        auto insertDoc = [&](const std::string& hash, const std::string& name,
                             const std::string& body) {
            yams::metadata::DocumentInfo info;
            info.filePath = "/corpus/" + name;
            info.fileName = name;
            info.fileExtension = ".txt";
            info.fileSize = static_cast<int64_t>(body.size());
            info.sha256Hash = hash;
            info.mimeType = "text/plain";
            info.createdTime = now;
            info.modifiedTime = now;
            info.indexedTime = now;
            auto idRes = repo->insertDocument(info);
            REQUIRE(idRes.has_value());
            REQUIRE(
                repo->indexDocumentContent(idRes.value(), name, body, "text/plain").has_value());
            return idRes.value();
        };

        const auto id1 = insertDoc("lex_h1", "d1.txt", "unrelated filler words");
        const auto id2 = insertDoc("lex_h2", "d2.txt", "quantum entanglement quantum entanglement");
        const auto id3 = insertDoc("lex_h3", "d3.txt", "another filler document");

        std::vector<SearchResult> results = {
            makeSearchResult("lex_h1", "d1.txt", "unrelated", 0.90),
            makeSearchResult("lex_h2", "d2.txt", "quantum", 0.60),
            makeSearchResult("lex_h3", "d3.txt", "filler", 0.30),
        };
        results[0].document.id = id1;
        results[1].document.id = id2;
        results[2].document.id = id3;

        auto cfg = baseFusionConfig();
        cfg.lexicalRerankDepth = 3;
        cfg.lexicalRerankWeight = 0.80f;
        const std::string query = "quantum entanglement";
        const auto plan = buildSearchRerankPipelinePlan(cfg, results.size(), false, false);

        auto outcome = runSearchRerankStage(RerankStageRequest{
            .results = results,
            .query = query,
            .workingConfig = cfg,
            .rerankPlan = plan,
            .metadataRepo = repo,
            .crossRerankScoringMode = "unknown",
        });

        CHECK(outcome.lexicalRerankRan);
        CHECK(outcome.lexicalRerankTimeMicros >= 0);
        CHECK(outcome.lexicalRerankOutcome.depth == 3);
        CHECK(outcome.lexicalRerankOutcome.status == LexicalRerankOutcome::Status::Applied);
        CHECK(outcome.lexicalRerankApplied);
        CHECK(results.front().document.sha256Hash == "lex_h2");

        repo.reset();
        pool->shutdown();
    }
}

TEST_CASE("Rerank plan has no cross-rerank stage without a scorer",
          "[unit][search][rerank_stage]") {
    SearchEngineConfig cfg;
    cfg.enableReranking = true;
    cfg.rerankTopK = 5;

    const auto withScorer = buildSearchRerankPipelinePlan(cfg, 10, false, true);
    CHECK(withScorer.crossEnabled);
    CHECK(withScorer.crossWindow == 5);

    // reranker_backend = none (or no provider) clears the scorer; enableReranking stays true.
    const auto withoutScorer = buildSearchRerankPipelinePlan(cfg, 10, false, false);
    CHECK_FALSE(withoutScorer.crossEnabled);
    CHECK(withoutScorer.crossWindow == 0);
}
