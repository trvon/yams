// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

// Synchronous post-fusion rerank stage of SearchEngine::Impl::searchInternal:
// graph rerank + reciprocal/topology community support + lexical-anchor protection guard,
// lexical deep rerank adapter (Simeon in-RAM / SQLite FTS5 + optional static-embedding blend),
// cross-encoder rerank wrapper, and post-fusion concept boost.
// The stage is synchronous and lock-free: it dereferences only the concrete handles in
// RerankStageRequest and returns structured telemetry for SearchEngine::Impl to publish.

#pragma once

#include "cross_rerank_internal.h"
#include "lexical_rerank_internal.h"
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/kg_scorer.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/search_models.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/search/topology_routing_session.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace simeon {
class StaticEmbedding;
}

namespace yams::search::detail {

struct SearchRerankPipelinePlan {
    bool graphEnabled{false};
    bool crossEnabled{false};
    std::size_t graphWindow{0};
    std::size_t crossWindow{0};
};

[[nodiscard]] SearchRerankPipelinePlan
buildSearchRerankPipelinePlan(const SearchEngineConfig& config, std::size_t resultCount,
                              bool kgScorerAvailable, bool crossScorerAvailable);

struct GraphGateDiagnosticContext {
    bool shortQueryBudgeted{false};
    bool corpusWarming{false};
    bool lexicalReady{false};
    bool awaitingDrain{false};
    std::size_t postIngestInFlight{0};
    std::size_t postIngestQueued{0};
};

/// Materializes query concepts (optionally blocking when `waitIfConfigured` is true).
/// When `collectTexts` is true, returns the extracted concept texts; when false, finalizes
/// concept extraction timing/trace side effects without copying concept strings.
/// Never invoked while holding any internal mutex.
using MaterializeConceptsFn =
    std::function<std::vector<std::string>(bool waitIfConfigured, bool collectTexts)>;

struct RerankStageRequest {
    std::vector<SearchResult>& results;
    const std::string& query;
    const SearchEngineConfig& workingConfig;
    SearchRerankPipelinePlan rerankPlan;

    std::shared_ptr<KGScorer> kgScorer{};
    std::shared_ptr<metadata::KnowledgeGraphStore> kgStore{};
    std::shared_ptr<TopologyRoutingSnapshotCache> topologySnapshotCache{};
    std::shared_ptr<metadata::MetadataRepository> metadataRepo{};
    std::shared_ptr<const simeon::StaticEmbedding> staticEmbedding{};
    SimeonLexicalBackend* simeonLexical{nullptr};
    bool simeonLexicalFused{false};
    CrossRerankScorerFn crossReranker{};
    std::string_view crossRerankScoringMode{};
    const std::vector<SearchResult>* graphlessPostFusionSnapshot{nullptr};
    bool stageTraceEnabled{false};
    GraphGateDiagnosticContext gateDiagnostic{};
    MaterializeConceptsFn materializeConcepts{};
};

enum class RerankSubstageStatus {
    NotRun,
    Applied,
    Skipped,
    Failed,
};

struct RerankStageOutcome {
    // Graph rerank
    bool graphRerankRan{false};
    bool graphRerankApplied{false};
    RerankSubstageStatus graphRerankStatus{RerankSubstageStatus::NotRun};
    std::string graphRerankSkipReason;
    std::string graphRerankErrorMessage;
    std::size_t graphRerankWindow{0};
    std::int64_t graphRerankTimeMicros{0};
    std::size_t graphQueryConceptCount{0};
    std::size_t graphMatchedCandidates{0};
    std::size_t graphPositiveSignalCandidates{0};
    std::size_t graphBoostedDocs{0};
    float graphMaxSignal{0.0f};
    std::size_t graphRerankGuardReplacementCount{0};
    bool graphCommunityStatsRecorded{false};
    std::string graphCommunitySourceUsed;
    std::size_t graphCommunitySupportedDocs{0};
    std::size_t graphCommunityEdges{0};
    std::size_t graphLargestCommunity{0};
    double graphCommunitySignalMass{0.0};
    std::size_t graphCommunityBoostedDocs{0};
    float graphCommunityWeight{0.0f};
    bool graphTraceJsonRecorded{false};
    std::string graphExplanationsJson;
    std::string graphDocProbeJson;
    std::vector<SearchResult> postGraphSnapshot;

    // Lexical deep rerank
    bool lexicalRerankRan{false};
    bool lexicalRerankApplied{false};
    std::int64_t lexicalRerankTimeMicros{0};
    LexicalRerankOutcome lexicalRerankOutcome;

    // Cross rerank
    bool crossRerankRan{false};
    bool crossRerankApplied{false};
    bool crossRerankAvailable{false};
    std::size_t crossRerankWindow{0};
    std::int64_t crossRerankTimeMicros{0};
    double rerankGuardScoreGap{0.0};
    std::string crossRerankScoringMode;
    bool crossRerankSimeonOuterMaxSim{false};
    CrossRerankOutcome crossRerankOutcome;
    std::string rerankWindowTraceJson;

    // Concept boost
    bool conceptBoostApplied{false};
};

/// Execute the synchronous rerank + concept-boost stage on `request.results` in place.
[[nodiscard]] RerankStageOutcome runSearchRerankStage(const RerankStageRequest& request);

/// Resets the one-time graph-rerank gate diagnostic latch so unit tests can exercise the
/// diagnostic probe path deterministically across multiple cases.
void resetGraphRerankGateDiagnosticForTesting() noexcept;

} // namespace yams::search::detail
