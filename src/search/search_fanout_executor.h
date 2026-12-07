// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

// Candidate fanout executor of SearchEngine::Impl::searchInternal:
// asynchronous embedding and concept preparation, parallel tiered + sequential component fanout
// (text, path, tag, metadata, topology assist, vector prefetch + VectorStage, entity vector, kg),
// document-seed graph expansion, and auxiliary multi-vector / graph-vector expansion.
//
// Async lifetime contract: every task posted to `request.executor` owns all of its inputs and
// output sidecars by value or `std::shared_ptr` (never capturing caller stack locals or `this`),
// so a component that finishes after `ComponentStatus::TimedOut` or cancellation writes strictly
// into state it owns and is dropped cleanly without touching the search frame.

#pragma once

#include "search_lexical_pipeline_internal.h"
#include "search_vector_stage.h"
#include <yams/core/types.h>
#include <yams/search/evidence_search_pipeline.h>
#include <yams/search/graph_expansion.h>
#include <yams/search/query_concept_extractor.h>
#include <yams/search/query_router.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/search_execution_context.h>
#include <yams/search/search_models.h>
#include <yams/search/search_statistics.h>
#include <yams/search/search_tracing.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/search/topology_routing_session.h>
#include <yams/vector/vector_types.h>

#include <boost/asio/any_io_executor.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

namespace yams::metadata {
class KnowledgeGraphStore;
class MetadataRepository;
} // namespace yams::metadata

namespace yams::vector {
class EmbeddingGenerator;
class VectorDatabase;
} // namespace yams::vector

namespace yams::search::detail {

/// Relaxed-threshold retry bookkeeping for one sequence of vector queries.
struct RelaxedVectorRetryStats {
    bool applied{false};
    bool attempted{false};
    int primaryHitCount{0};
    int retryThresholdMilli{0};
};

/// Request-scoped handle for asynchronous concept extraction (optional GLiNER future plus
/// materialized concepts). Returned by value in `SearchFanoutOutcome` so post-fusion rerank and
/// concept-boost stages can finalize concept extraction without duplicating state or logic.
struct ConceptExtractionSession {
    std::future<Result<QueryConceptResult>> future;
    std::chrono::steady_clock::time_point start{};
    std::vector<QueryConcept> concepts;
    bool materialized{false};

    /// Materializes `concepts` once, optionally waiting up to `workingConfig.componentTimeout`
    /// when `waitIfConfigured` is true (bounded by request/host cancellation). Records
    /// `componentTiming["concepts"]`, `timedOut`, and `traceCollector` status on the calling
    /// thread.
    void materialize(const std::string& query, const SearchEngineConfig& workingConfig,
                     bool waitIfConfigured,
                     const std::shared_ptr<const std::atomic<bool>>& cancellationSignal,
                     const std::shared_ptr<const std::atomic<bool>>& hostCancellationSignal,
                     std::map<std::string, int64_t>& componentTiming,
                     std::vector<std::string>& timedOut, SearchTraceCollector& traceCollector);
};

struct SearchFanoutRequest {
    const std::string& query;
    const SearchParams& params;
    QueryIntent intent{QueryIntent::Mixed};
    const SearchEngineConfig& workingConfig;
    const SearchExecutionContext& executionContext;
    bool delayEmbeddingUntilTier1{false};
    bool relaxedVectorRetryEnabled{false};
    bool stageTraceEnabled{false};
    std::size_t estimatedCandidateCapacity{0};

    std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo;
    std::shared_ptr<vector::VectorDatabase> vectorDb;
    std::shared_ptr<vector::EmbeddingGenerator> embeddingGen;
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore;
    std::shared_ptr<TopologyRoutingSnapshotCache> topologySnapshotCache;
    std::shared_ptr<SimeonLexicalBackend> simeonLexical;
    EntityExtractionFunc conceptExtractor;
    std::optional<boost::asio::any_io_executor> executor;
};

/// Calling-thread observability and statistics sinks updated synchronously during fanout.
/// Never captured by any posted asynchronous task.
struct SearchFanoutSinks {
    SearchResponse& response;
    std::map<std::string, int64_t>& componentTiming;
    std::vector<std::string>& contributing;
    std::vector<std::string>& failed;
    std::vector<std::string>& timedOut;
    std::vector<std::string>& skipped;
    SearchTraceCollector& traceCollector;
    SearchEngineStatistics& stats;
};

struct SearchFanoutOutcome {
    std::vector<ComponentResult> allComponentResults;
    TopologyEvidenceByCandidate topologyCandidateEvidence;
    std::unordered_set<std::string> topologyMedoidHashes;
    ConceptExtractionSession conceptSession;

    bool hasQueryEmbedding{false};
    std::string embeddingStatus;
    std::size_t vectorDbEmbeddingDim{0};
    std::size_t queryEmbeddingDim{0};
    std::string vectorTierSkipReason;

    std::string simeonRouteRecipe;
    QueryExpansionStats textExpansionStats;
    std::vector<GraphExpansionTerm> docSeedGraphTerms;
    std::size_t graphQueryNeighborSeedDocCount{0};
    std::size_t graphDocExpansionTermCount{0};
    std::size_t graphDocExpansionFtsHitCount{0};
    std::size_t graphDocExpansionFtsAddedCount{0};

    std::size_t multiVectorGeneratedPhrases{0};
    std::size_t multiVectorPhraseHits{0};
    std::size_t multiVectorAddedNewCount{0};
    std::size_t multiVectorReplacedBaseCount{0};
    std::size_t graphVectorGeneratedTerms{0};
    std::size_t graphVectorRawHitCount{0};
    std::size_t graphVectorAddedNewCount{0};
    std::size_t graphVectorReplacedBaseCount{0};
    std::size_t graphVectorBlockedUncorroboratedCount{0};
    std::size_t graphVectorBlockedMissingTextAnchorCount{0};
    std::size_t graphVectorBlockedMissingBaselineTextAnchorCount{0};

    bool weakQueryFanoutBoostApplied{false};
    std::size_t effectiveVectorMaxResults{0};
    std::size_t effectiveEntityVectorMaxResults{0};

    RelaxedVectorRetryStats relaxedVectorRetryStats;
    vector::VectorSearchDiagnostics vectorSearchDiagnostics;
};

/// Execute embedding/concept preparation, parallel tiered or sequential component fanout,
/// document-seed graph expansion, and auxiliary vector expansion. Returns
/// `ErrorCode::OperationCancelled` if the request or host cancellation signal fires.
[[nodiscard]] Result<SearchFanoutOutcome> executeSearchFanout(const SearchFanoutRequest& request,
                                                              SearchFanoutSinks& sinks);

} // namespace yams::search::detail
