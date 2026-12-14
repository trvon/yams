#include <yams/search/search_engine.h>

#include <yams/search/bandit_reward.h>
#include <yams/search/evidence_search_pipeline.h>

#include <spdlog/spdlog.h>
#include "cross_rerank_internal.h"
#include "final_result_order_internal.h"
#include "lexical_rerank_internal.h"
#include "search_fanout_executor.h"
#include "search_fusion_stage.h"
#include "search_lexical_pipeline_internal.h"
#include "search_rerank_stage.h"
#include <yams/common/string_utils.h>
#include <yams/config/detail/config_parse_utils.h>
#include <yams/core/assert.hpp>
#include <yams/core/cpp23_features.hpp>
#include <yams/core/magic_numbers.hpp>
#include <yams/crypto/hasher.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/graph_expansion.h>
#include <yams/search/kg_scorer.h>
#include <yams/search/kg_scorer_simple.h>
#include <yams/search/lexical_scoring.h>
#include <yams/search/query_expansion.h>
#include <yams/search/query_router.h>
#include <yams/search/query_text_utils.h>
#include <yams/search/search_execution_context.h>
#include <yams/search/search_metric_keys.h>
#include <yams/search/search_observability.h>
#include <yams/search/search_topology_stage.h>
#include <yams/search/search_tracing.h>
#include <yams/search/search_tuner.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/search/topology_routing_session.h>
#include <yams/search/tuner_mab.h>
#include <yams/search/tuning_features.h>
#include <yams/search/tuning_pipeline.h>
#include <yams/topology/topology_metadata_store.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/simeon_embedding_backend.h>
#include <yams/vector/vector_database.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <limits>
#include <mutex>
#include <numeric>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include <nlohmann/json.hpp>

#include "yams/profiling.h"

#if YAMS_HAS_RANGES
#include <ranges>
#endif

namespace yams::search {

namespace {

using json = nlohmann::json;

using detail::PreFusionDocSignal;
using detail::PreFusionSignalMap;

bool envFlagEnabled(const char* name) {
    if (const char* env = std::getenv(name)) { // NOLINT(concurrency-mt-unsafe) — read-only; env
                                               // vars not modified concurrently
        return yams::config::detail::parseTomlBool(env).value_or(false);
    }
    return false;
}

size_t envSizeTOrDefault(const char* name, size_t defaultValue, size_t minValue, size_t maxValue) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe) — read-only; env vars not modified concurrently
    if (const char* env = std::getenv(name); env && *env) {
        size_t parsed{};
        const auto* end = env + std::strlen(env);
        auto [ptr, ec] = std::from_chars(env, end, parsed);
        if (ec == std::errc{} && ptr == end) {
            return std::clamp(parsed, minValue, maxValue);
        }
    }
    return std::clamp(defaultValue, minValue, maxValue);
}

struct SearchRoutingPlan {
    QueryRouteDecision routeDecision;
    QueryIntent intent = QueryIntent::Mixed;
    QueryRetrievalMode retrievalMode = QueryRetrievalMode::Hybrid;
    SearchEngineConfig::NavigationZoomLevel effectiveZoomLevel =
        SearchEngineConfig::NavigationZoomLevel::Auto;
    bool zoomLevelInferredFromIntent = false;
    std::optional<TuningState> communityOverride;
    SearchEngineConfig config;
};

SearchRoutingPlan buildSearchRoutingPlan(std::string_view query, const SearchEngineConfig& config,
                                         const TunedParams& baseParams,
                                         const std::optional<TuningState>& baselineState,
                                         bool semanticOnly) {
    QueryPolicyResolution policy =
        resolveQueryPolicy(query, config, baseParams, baselineState, semanticOnly);

    SearchRoutingPlan plan;
    plan.routeDecision = std::move(policy.routeDecision);
    plan.intent = plan.routeDecision.intent.label;
    plan.retrievalMode = plan.routeDecision.retrievalMode.label;
    plan.effectiveZoomLevel = policy.effectiveZoomLevel;
    plan.zoomLevelInferredFromIntent = policy.zoomLevelInferredFromIntent;
    plan.communityOverride = std::move(policy.communityOverride);
    plan.config = std::move(policy.config);
    return plan;
}

struct SearchSourceGate {
    bool textConfigured = false;
    bool textCandidateBudgeted = false;
    bool kgConfigured = false;
    bool kgCandidateBudgeted = false;
    bool pathConfigured = false;
    bool vectorConfigured = false;
    bool entityVectorConfigured = false;
    bool tagConfigured = false;
    bool tagCandidateBudgeted = false;
    bool metadataConfigured = false;
    bool conceptsConfigured = false;
    bool multiVectorConfigured = false;
    bool graphRerankConfigured = false;
    bool crossRerankConfigured = false;

    [[nodiscard]] size_t estimatedCandidateCapacity(const SearchEngineConfig& config) const {
        size_t estimated = 0;
        if (textCandidateBudgeted) {
            estimated += config.textMaxResults;
        }
        if (kgCandidateBudgeted) {
            estimated += config.kgMaxResults;
        }
        if (pathConfigured) {
            estimated += config.pathTreeMaxResults;
        }
        if (vectorConfigured) {
            estimated += config.vectorMaxResults;
        }
        if (entityVectorConfigured) {
            estimated += config.entityVectorMaxResults;
        }
        if (tagCandidateBudgeted) {
            estimated += config.tagMaxResults;
        }
        if (metadataConfigured) {
            estimated += config.metadataMaxResults;
        }
        return estimated;
    }
};

SearchSourceGate buildSearchSourceGate(const SearchEngineConfig& config, const SearchParams& params,
                                       bool kgAvailable, bool conceptExtractorAvailable,
                                       bool kgScorerAvailable, bool crossScorerAvailable) {
    SearchSourceGate gate;
    gate.textConfigured = config.textWeight > 0.0f;
    gate.textCandidateBudgeted = config.textWeight > 0.0f || config.simeonTextWeight > 0.0f;
    gate.kgConfigured = config.kgWeight > 0.0f && kgAvailable;
    gate.kgCandidateBudgeted = config.kgWeight > 0.0f;
    gate.pathConfigured = config.pathTreeWeight > 0.0f;
    gate.vectorConfigured = config.vectorWeight > 0.0f;
    gate.entityVectorConfigured = config.entityVectorWeight > 0.0f;
    gate.tagConfigured = config.tagWeight > 0.0f && !params.tags.empty();
    gate.tagCandidateBudgeted = config.tagWeight > 0.0f;
    gate.metadataConfigured = config.metadataWeight > 0.0f;
    gate.conceptsConfigured = conceptExtractorAvailable;
    gate.multiVectorConfigured = config.enableMultiVectorQuery || config.enableGraphQueryExpansion;
    gate.graphRerankConfigured = config.enableGraphRerank && kgScorerAvailable;
    gate.crossRerankConfigured =
        config.enableReranking && config.rerankTopK > 0 && crossScorerAvailable;
    return gate;
}

struct SearchTopKLimitOutcome {
    std::vector<std::string> semanticRescuePromotedDocIds;
    std::vector<std::string> semanticRescueDisplacedDocIds;
    std::vector<std::string> buriedSemanticRescuePromotedDocIds;
    std::vector<std::string> buriedSemanticRescueDisplacedDocIds;
    std::vector<std::string> evidenceRescuePromotedDocIds;
    std::vector<std::string> evidenceRescueDisplacedDocIds;
};

template <typename ResultLess, typename IsSemanticCandidate, typename SemanticBetter,
          typename IsBuriedSemanticCandidate, typename BuriedSemanticBetter,
          typename IsEvidenceCandidate, typename EvidenceBetter, typename EvidenceScore,
          typename DocIdForResult>
SearchTopKLimitOutcome
applySearchTopKLimit(std::vector<SearchResult>& results, const SearchEngineConfig& config,
                     size_t userLimit, size_t buriedVectorRankThreshold, ResultLess resultLess,
                     IsSemanticCandidate isSemanticCandidate, SemanticBetter semanticBetter,
                     IsBuriedSemanticCandidate isBuriedSemanticCandidate,
                     BuriedSemanticBetter buriedSemanticBetter,
                     IsEvidenceCandidate isEvidenceCandidate, EvidenceBetter evidenceBetter,
                     EvidenceScore evidenceScore, DocIdForResult docIdForResult) {
    SearchTopKLimitOutcome outcome;

    // Enforce user-visible limit after all post-fusion stages have had a chance to reorder/boost.
    if (results.size() <= userLimit) {
        return outcome;
    }

    std::partial_sort(results.begin(), results.begin() + static_cast<ptrdiff_t>(userLimit),
                      results.end(), resultLess);

    if (config.semanticRescueSlots > 0 && userLimit > 0) {
        const size_t finalWindow = std::min(userLimit, results.size());
        const size_t rescueTarget = std::min(config.semanticRescueSlots, finalWindow);
        size_t rescuePresent = 0;
        for (size_t i = 0; i < finalWindow; ++i) {
            if (isSemanticCandidate(results[i])) {
                rescuePresent++;
            }
        }

        while (rescuePresent < rescueTarget) {
            size_t bestTailIndex = results.size();
            for (size_t i = finalWindow; i < results.size(); ++i) {
                if (!isSemanticCandidate(results[i])) {
                    continue;
                }
                if (bestTailIndex >= results.size() ||
                    semanticBetter(results[i], results[bestTailIndex])) {
                    bestTailIndex = i;
                }
            }
            if (bestTailIndex >= results.size()) {
                break;
            }

            size_t victimIndex = finalWindow;
            for (size_t i = finalWindow; i > 0; --i) {
                const size_t idx = i - 1;
                if (!isSemanticCandidate(results[idx])) {
                    victimIndex = idx;
                    break;
                }
            }
            if (victimIndex >= finalWindow) {
                break;
            }

            const std::string promotedId = docIdForResult(results[bestTailIndex]);
            const std::string displacedId = docIdForResult(results[victimIndex]);
            if (!promotedId.empty()) {
                outcome.semanticRescuePromotedDocIds.push_back(promotedId);
            }
            if (!displacedId.empty()) {
                outcome.semanticRescueDisplacedDocIds.push_back(displacedId);
            }

            std::swap(results[victimIndex], results[bestTailIndex]);
            rescuePresent++;
        }

        std::sort(results.begin(), results.begin() + static_cast<ptrdiff_t>(finalWindow),
                  resultLess);

        const size_t buriedRescueTarget =
            buriedVectorRankThreshold != std::numeric_limits<size_t>::max() ? size_t(1) : size_t(0);
        size_t buriedRescuePresent = 0;
        for (size_t i = 0; i < finalWindow; ++i) {
            if (isBuriedSemanticCandidate(results[i])) {
                buriedRescuePresent++;
            }
        }

        while (buriedRescuePresent < buriedRescueTarget) {
            size_t bestTailIndex = results.size();
            for (size_t i = finalWindow; i < results.size(); ++i) {
                if (!isBuriedSemanticCandidate(results[i])) {
                    continue;
                }
                if (bestTailIndex >= results.size() ||
                    buriedSemanticBetter(results[i], results[bestTailIndex])) {
                    bestTailIndex = i;
                }
            }
            if (bestTailIndex >= results.size()) {
                break;
            }

            size_t victimIndex = finalWindow;
            for (size_t i = finalWindow; i > 0; --i) {
                const size_t idx = i - 1;
                if (!isBuriedSemanticCandidate(results[idx])) {
                    victimIndex = idx;
                    break;
                }
            }
            if (victimIndex >= finalWindow) {
                break;
            }

            const std::string promotedId = docIdForResult(results[bestTailIndex]);
            const std::string displacedId = docIdForResult(results[victimIndex]);
            if (!promotedId.empty()) {
                outcome.buriedSemanticRescuePromotedDocIds.push_back(promotedId);
            }
            if (!displacedId.empty()) {
                outcome.buriedSemanticRescueDisplacedDocIds.push_back(displacedId);
            }

            std::swap(results[victimIndex], results[bestTailIndex]);
            buriedRescuePresent++;
        }

        if (buriedRescueTarget > 0) {
            std::sort(results.begin(), results.begin() + static_cast<ptrdiff_t>(finalWindow),
                      resultLess);
        }
    }

    if (config.fusionEvidenceRescueSlots > 0 && userLimit > 0) {
        const size_t finalWindow = std::min(userLimit, results.size());
        const size_t rescueTarget = std::min(config.fusionEvidenceRescueSlots, finalWindow);
        size_t rescuePresent = 0;
        for (size_t i = 0; i < finalWindow; ++i) {
            if (isEvidenceCandidate(results[i])) {
                rescuePresent++;
            }
        }

        while (rescuePresent < rescueTarget) {
            size_t bestTailIndex = results.size();
            for (size_t i = finalWindow; i < results.size(); ++i) {
                if (!isEvidenceCandidate(results[i])) {
                    continue;
                }
                if (bestTailIndex >= results.size() ||
                    evidenceBetter(results[i], results[bestTailIndex])) {
                    bestTailIndex = i;
                }
            }
            if (bestTailIndex >= results.size()) {
                break;
            }

            size_t victimIndex = finalWindow;
            double victimEvidence = std::numeric_limits<double>::max();
            for (size_t i = 0; i < finalWindow; ++i) {
                const double evidence = evidenceScore(results[i]);
                if (evidence < victimEvidence) {
                    victimEvidence = evidence;
                    victimIndex = i;
                }
            }
            if (victimIndex >= finalWindow) {
                break;
            }

            const double bestTailEvidence = evidenceScore(results[bestTailIndex]);
            if (bestTailEvidence <= victimEvidence) {
                break;
            }

            const std::string promotedId = docIdForResult(results[bestTailIndex]);
            const std::string displacedId = docIdForResult(results[victimIndex]);
            if (!promotedId.empty()) {
                outcome.evidenceRescuePromotedDocIds.push_back(promotedId);
            }
            if (!displacedId.empty()) {
                outcome.evidenceRescueDisplacedDocIds.push_back(displacedId);
            }

            std::swap(results[victimIndex], results[bestTailIndex]);
            rescuePresent++;
        }

        std::sort(results.begin(), results.begin() + static_cast<ptrdiff_t>(finalWindow),
                  resultLess);
    }

    results.resize(userLimit);
    return outcome;
}

void publishRerankOutcomeDebugStats(
    detail::RerankStageOutcome& rerankOutcome, const SearchEngineConfig& workingConfig,
    SearchResponse& response, std::map<std::string, int64_t>& componentTiming,
    std::vector<std::string>& contributing, std::vector<std::string>& skipped,
    std::vector<std::string>& failed, SearchTraceCollector& traceCollector) {
    if (rerankOutcome.graphRerankRan) {
        componentTiming["graph_rerank"] = rerankOutcome.graphRerankTimeMicros;
        switch (rerankOutcome.graphRerankStatus) {
            case detail::RerankSubstageStatus::Applied:
                contributing.push_back("graph_rerank");
                traceCollector.markStageResult("graph_rerank", {},
                                               rerankOutcome.graphRerankTimeMicros, true);
                break;
            case detail::RerankSubstageStatus::Skipped:
                skipped.push_back("graph_rerank");
                traceCollector.markStageSkipped("graph_rerank",
                                                rerankOutcome.graphRerankSkipReason);
                break;
            case detail::RerankSubstageStatus::Failed:
                failed.push_back("graph_rerank");
                traceCollector.markStageFailure("graph_rerank");
                break;
            case detail::RerankSubstageStatus::NotRun:
                break;
        }
        if (rerankOutcome.graphCommunityStatsRecorded) {
            response.debugStats["graph_community_source"] = rerankOutcome.graphCommunitySourceUsed;
            response.debugStats["graph_community_supported_docs"] =
                std::to_string(rerankOutcome.graphCommunitySupportedDocs);
            response.debugStats["graph_community_edge_count"] =
                std::to_string(rerankOutcome.graphCommunityEdges);
            response.debugStats["graph_community_largest_size"] =
                std::to_string(rerankOutcome.graphLargestCommunity);
            response.debugStats["graph_community_signal_mass"] =
                fmt::format("{:.4f}", rerankOutcome.graphCommunitySignalMass);
            response.debugStats["graph_community_boosted_docs"] =
                std::to_string(rerankOutcome.graphCommunityBoostedDocs);
            response.debugStats["graph_community_weight"] =
                fmt::format("{:.4f}", rerankOutcome.graphCommunityWeight);
        }
        if (rerankOutcome.graphTraceJsonRecorded) {
            response.debugStats["graph_explanations_json"] =
                std::move(rerankOutcome.graphExplanationsJson);
            response.debugStats["graph_doc_probe_json"] =
                std::move(rerankOutcome.graphDocProbeJson);
        }

        // Periodic diagnostic log to verify KG entity signal at query time.
        static std::atomic<uint64_t> grQueryCount{0};
        const auto n = grQueryCount.fetch_add(1, std::memory_order_relaxed) + 1;
        if ((n % 50) == 0 || n == 1) {
            spdlog::info("[graph_rerank] n={} window={} matched={} applied={} concepts={} "
                         "skipped={} failed={} budget_ms={} elapsed_us={}",
                         n, rerankOutcome.graphRerankWindow, rerankOutcome.graphMatchedCandidates,
                         rerankOutcome.graphRerankApplied ? 1 : 0,
                         rerankOutcome.graphQueryConceptCount, skipped.size(), failed.size(),
                         workingConfig.graphScoringBudgetMs, rerankOutcome.graphRerankTimeMicros);
        }
    }

    if (rerankOutcome.lexicalRerankRan) {
        const auto& lexical = rerankOutcome.lexicalRerankOutcome;
        componentTiming["lexical_rerank"] = rerankOutcome.lexicalRerankTimeMicros;
        response.debugStats["lexical_rerank_depth"] = std::to_string(lexical.depth);
        response.debugStats["lexical_rerank_matched"] = std::to_string(lexical.matched);
        response.debugStats["lexical_rerank_applied"] =
            rerankOutcome.lexicalRerankApplied ? "1" : "0";
        response.debugStats["lexical_rerank_us"] =
            std::to_string(rerankOutcome.lexicalRerankTimeMicros);
        response.debugStats["static_rerank_applied"] = lexical.semanticApplied ? "1" : "0";
        response.debugStats["static_rerank_us"] = std::to_string(lexical.semanticMicros);
        response.debugStats["lexical_rerank_bm25_us"] = std::to_string(lexical.lexicalMicros);
        if (!lexical.semanticError.empty()) {
            response.debugStats["static_rerank_error"] = lexical.semanticError;
        }
        if (!lexical.skipReason.empty()) {
            response.debugStats["lexical_rerank_skip_reason"] = lexical.skipReason;
        }
        if (lexical.status == detail::LexicalRerankOutcome::Status::Failed) {
            response.debugStats["lexical_rerank_error"] = lexical.errorMessage;
        }
    }

    if (rerankOutcome.crossRerankRan) {
        const auto& cross = rerankOutcome.crossRerankOutcome;
        response.debugStats["cross_rerank_configured"] = "1";
        response.debugStats["cross_rerank_available"] =
            rerankOutcome.crossRerankAvailable ? "1" : "0";
        response.debugStats["cross_rerank_window"] =
            std::to_string(rerankOutcome.crossRerankWindow);
        response.debugStats["cross_rerank_snippet_max_chars"] =
            std::to_string(workingConfig.rerankSnippetMaxChars);
        response.debugStats["cross_rerank_scoring_mode"] = rerankOutcome.crossRerankScoringMode;
        response.debugStats["cross_rerank_simeon_outer_maxsim"] =
            rerankOutcome.crossRerankSimeonOuterMaxSim ? "1" : "0";
        componentTiming["cross_rerank"] = rerankOutcome.crossRerankTimeMicros;
        if (cross.attempted) {
            traceCollector.markStageAttempted("cross_rerank");
        }
        if (!cross.errorMessage.empty()) {
            response.debugStats["cross_rerank_error"] = cross.errorMessage;
        }
        switch (cross.status) {
            case detail::CrossRerankOutcome::Status::Skipped:
                response.debugStats["cross_rerank_skip_reason"] = cross.skipReason;
                skipped.push_back("cross_rerank");
                traceCollector.markStageSkipped("cross_rerank", cross.skipReason);
                break;
            case detail::CrossRerankOutcome::Status::Failed:
                failed.push_back("cross_rerank");
                traceCollector.markStageFailure("cross_rerank",
                                                rerankOutcome.crossRerankTimeMicros);
                break;
            case detail::CrossRerankOutcome::Status::Applied:
                contributing.push_back("cross_rerank");
                response.debugStats["cross_rerank_skip_reason"] = "";
                response.debugStats["cross_rerank_blend_weight"] =
                    fmt::format("{:.3f}", cross.blendWeight);
                response.debugStats["cross_rerank_replace_scores"] =
                    cross.replaceScores ? "1" : "0";
                response.debugStats["cross_rerank_score_gap"] =
                    fmt::format("{:.6f}", cross.scoreGap);
                traceCollector.markStageResult("cross_rerank", cross.components,
                                               rerankOutcome.crossRerankTimeMicros, true);
                break;
        }
    } else {
        response.debugStats["cross_rerank_configured"] = "0";
        response.debugStats["cross_rerank_available"] =
            rerankOutcome.crossRerankAvailable ? "1" : "0";
    }
}

void populateExtensionFacet(SearchResponse& response) {
    if (response.results.empty()) {
        return;
    }
    std::unordered_map<std::string_view, size_t> extCounts;
    for (const auto& r : response.results) {
        std::string_view path = r.document.filePath;
        auto pos = path.rfind('.');
        std::string_view ext = (pos != std::string_view::npos) ? path.substr(pos) : "no ext";
        extCounts[ext]++;
    }

    std::vector<std::pair<std::string, size_t>> sortedExts;
    sortedExts.reserve(extCounts.size());
    for (auto& kv : extCounts) {
        sortedExts.emplace_back(std::string(kv.first), kv.second);
    }
    std::sort(sortedExts.begin(), sortedExts.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });

    constexpr size_t kMaxFacetValues = 10;
    SearchFacet facet;
    facet.name = "extension";
    facet.displayName = "File Type";
    for (size_t i = 0; i < std::min(sortedExts.size(), kMaxFacetValues); ++i) {
        SearchFacet::FacetValue fv;
        fv.value = sortedExts[i].first;
        fv.display = sortedExts[i].first;
        fv.count = sortedExts[i].second;
        facet.values.push_back(std::move(fv));
    }
    facet.totalValues = sortedExts.size();
    response.facets.push_back(std::move(facet));
}

struct FusionTelemetryCounts {
    std::vector<std::string> fusionDroppedDocIds;
    size_t fusionDroppedDocCount{0};
    size_t anchoredPreFusionDocCount{0};
    size_t anchoredFusionDroppedDocCount{0};
    size_t topTextPreFusionDocCount{0};
    size_t topTextFusionDroppedDocCount{0};
    size_t vectorOnlyDocs{0};
    size_t vectorOnlyBelowThreshold{0};
    size_t vectorOnlyAboveThreshold{0};
    size_t vectorOnlyNearMissEligible{0};
};

FusionTelemetryCounts recordFusionTelemetryAndStats(
    const std::vector<std::string>& preFusionDocIds,
    const std::vector<std::string>& postFusionAllDocIds,
    const std::unordered_map<std::string, PreFusionDocSignal>& preFusionSignals,
    const SearchEngineConfig& workingConfig, bool noAnchorThresholdRelaxed,
    SearchResponse& response) {
    FusionTelemetryCounts counts;
    counts.fusionDroppedDocIds = setDifferenceIds(preFusionDocIds, postFusionAllDocIds);
    counts.fusionDroppedDocCount = counts.fusionDroppedDocIds.size();

    std::unordered_set<std::string> fusionDroppedSet;
    fusionDroppedSet.reserve(counts.fusionDroppedDocIds.size());
    for (const auto& docId : counts.fusionDroppedDocIds) {
        fusionDroppedSet.insert(docId);
    }

    const size_t lexicalFloorTopNForTelemetry =
        workingConfig.lexicalFloorTopN == 0 ? size_t{12} : workingConfig.lexicalFloorTopN;
    const bool nearMissReserveEnabled = workingConfig.vectorOnlyNearMissReserve > 0;
    const double nearMissSlack =
        std::clamp(static_cast<double>(workingConfig.vectorOnlyNearMissSlack), 0.0, 1.0);
    for (const auto& [docId, signal] : preFusionSignals) {
        if (signal.hasAnchoring) {
            counts.anchoredPreFusionDocCount++;
            if (fusionDroppedSet.contains(docId)) {
                counts.anchoredFusionDroppedDocCount++;
            }
            if (signal.bestTextRank != std::numeric_limits<size_t>::max() &&
                signal.bestTextRank < lexicalFloorTopNForTelemetry) {
                counts.topTextPreFusionDocCount++;
                if (fusionDroppedSet.contains(docId)) {
                    counts.topTextFusionDroppedDocCount++;
                }
            }
        }

        if (signal.hasVector && !signal.hasAnchoring) {
            counts.vectorOnlyDocs++;
            if (signal.maxVectorRaw < static_cast<double>(workingConfig.vectorOnlyThreshold)) {
                counts.vectorOnlyBelowThreshold++;
                if (nearMissReserveEnabled &&
                    signal.maxVectorRaw + nearMissSlack >=
                        static_cast<double>(workingConfig.vectorOnlyThreshold)) {
                    counts.vectorOnlyNearMissEligible++;
                }
            } else {
                counts.vectorOnlyAboveThreshold++;
            }
        }
    }

    const auto rateString = [](size_t part, size_t total) {
        const double rate =
            total == 0 ? 0.0 : static_cast<double>(part) / static_cast<double>(total);
        return fmt::format("{:.6f}", rate);
    };
    response.debugStats["fusion_pre_fusion_unique_count"] = std::to_string(preFusionDocIds.size());
    response.debugStats["fusion_post_fusion_count"] = std::to_string(postFusionAllDocIds.size());
    response.debugStats["fusion_dropped_count"] = std::to_string(counts.fusionDroppedDocCount);
    response.debugStats["fusion_dropped_rate"] =
        rateString(counts.fusionDroppedDocCount, preFusionDocIds.size());
    response.debugStats["anchored_pre_fusion_count"] =
        std::to_string(counts.anchoredPreFusionDocCount);
    response.debugStats["anchored_fusion_dropped_count"] =
        std::to_string(counts.anchoredFusionDroppedDocCount);
    response.debugStats["anchored_fusion_dropped_rate"] =
        rateString(counts.anchoredFusionDroppedDocCount, counts.anchoredPreFusionDocCount);
    response.debugStats["top_text_pre_fusion_count"] =
        std::to_string(counts.topTextPreFusionDocCount);
    response.debugStats["top_text_fusion_dropped_count"] =
        std::to_string(counts.topTextFusionDroppedDocCount);
    response.debugStats["top_text_fusion_dropped_rate"] =
        rateString(counts.topTextFusionDroppedDocCount, counts.topTextPreFusionDocCount);
    response.debugStats["vector_only_docs"] = std::to_string(counts.vectorOnlyDocs);
    response.debugStats["vector_only_below_threshold"] =
        std::to_string(counts.vectorOnlyBelowThreshold);
    response.debugStats["vector_only_above_threshold"] =
        std::to_string(counts.vectorOnlyAboveThreshold);
    response.debugStats["vector_only_near_miss_eligible"] =
        std::to_string(counts.vectorOnlyNearMissEligible);
    response.debugStats["adaptive_fusion_enabled"] = workingConfig.enableAdaptiveFusion ? "1" : "0";
    response.debugStats["no_anchor_threshold_relaxed"] = noAnchorThresholdRelaxed ? "1" : "0";
    return counts;
}

struct StageTraceContext {
    const SearchEngineConfig& workingConfig;
    const QueryRouteDecision& routeDecision;
    QueryIntent intent;
    SearchEngineConfig::NavigationZoomLevel effectiveZoomLevel;
    bool zoomLevelInferredFromIntent;
    size_t userLimit;
    size_t fusionCandidateLimit;
    bool graphRerankApplied;
    bool crossRerankApplied;
    double rerankGuardScoreGap;
    size_t semanticRescueTarget;
    size_t semanticRescueFinalCount;
    double semanticRescueRate;
    const std::vector<ComponentResult>& allComponentResults;
    const std::unordered_map<std::string, PreFusionDocSignal>& preFusionSignals;
    const std::vector<std::string>& preFusionDocIds;
    const std::vector<std::string>& postFusionAllDocIds;
    const std::vector<SearchResult>& postFusionSnapshot;
    const std::vector<SearchResult>& graphlessPostFusionSnapshot;
    const std::vector<SearchResult>& postGraphSnapshot;
    const FusionTelemetryCounts& fusionTelemetry;
};

void populateStageTraceDebugStats(const StageTraceContext& ctx, SearchResponse& response) {
    const auto& workingConfig = ctx.workingConfig;
    const size_t traceTopDefault =
        std::max(ctx.userLimit, std::max(workingConfig.rerankTopK, workingConfig.graphRerankTopN));
    const size_t traceTopCount =
        envSizeTOrDefault("YAMS_SEARCH_STAGE_TRACE_TOP_N", traceTopDefault, 1, 10000);
    const size_t componentTopDefault = std::min<size_t>(traceTopCount, 25);
    const size_t componentTopCount =
        std::min(traceTopCount, envSizeTOrDefault("YAMS_SEARCH_STAGE_TRACE_COMPONENT_TOP_N",
                                                  componentTopDefault, 1, 10000));

    const auto& graphlessBasis = ctx.graphlessPostFusionSnapshot.empty()
                                     ? ctx.postFusionSnapshot
                                     : ctx.graphlessPostFusionSnapshot;
    const auto& postGraphBasis =
        ctx.postGraphSnapshot.empty() ? ctx.postFusionSnapshot : ctx.postGraphSnapshot;

    const std::vector<std::string> graphlessPostFusionAllDocIds =
        collectRankedResultDocIds(graphlessBasis);
    const std::vector<std::string> postGraphAllDocIds = collectRankedResultDocIds(postGraphBasis);
    const std::vector<std::string> finalAllDocIds = collectRankedResultDocIds(response.results);

    const std::vector<std::string> graphAddedPostFusionDocIds =
        setDifferenceIds(ctx.postFusionAllDocIds, graphlessPostFusionAllDocIds);
    const std::vector<std::string> graphDisplacedPostFusionDocIds =
        setDifferenceIds(graphlessPostFusionAllDocIds, ctx.postFusionAllDocIds);

    size_t strongVectorOnlyDocs = 0;
    size_t strongVectorOnlyScoreEligibleDocs = 0;
    size_t strongVectorOnlyRankEligibleDocs = 0;
    size_t anchorAndVectorDocs = 0;
    size_t anchorOnlyDocs = 0;
    std::vector<std::pair<std::string, double>> vectorOnlyBelowDocs;
    std::vector<std::pair<std::string, double>> vectorOnlyAboveDocs;

    for (const auto& [docId, signal] : ctx.preFusionSignals) {
        if (signal.hasAnchoring && signal.hasVector) {
            anchorAndVectorDocs++;
        } else if (signal.hasAnchoring && !signal.hasVector) {
            anchorOnlyDocs++;
        }

        if (signal.hasVector && !signal.hasAnchoring) {
            const bool scoreEligible =
                workingConfig.enableStrongVectorOnlyRelief &&
                signal.maxVectorRaw >= static_cast<double>(workingConfig.strongVectorOnlyMinScore);
            const bool rankEligible = workingConfig.enableStrongVectorOnlyRelief &&
                                      workingConfig.strongVectorOnlyTopRank > 0 &&
                                      signal.bestVectorRank != std::numeric_limits<size_t>::max() &&
                                      signal.bestVectorRank < workingConfig.strongVectorOnlyTopRank;
            if (scoreEligible) {
                strongVectorOnlyScoreEligibleDocs++;
            }
            if (rankEligible) {
                strongVectorOnlyRankEligibleDocs++;
            }
            if (scoreEligible || rankEligible) {
                strongVectorOnlyDocs++;
            }

            if (signal.maxVectorRaw < static_cast<double>(workingConfig.vectorOnlyThreshold)) {
                vectorOnlyBelowDocs.emplace_back(docId, signal.maxVectorRaw);
            } else {
                vectorOnlyAboveDocs.emplace_back(docId, signal.maxVectorRaw);
            }
        }
    }

    auto byScoreDesc = [](const auto& a, const auto& b) {
        if (a.second != b.second) {
            return a.second > b.second;
        }
        return a.first < b.first;
    };
    std::sort(vectorOnlyBelowDocs.begin(), vectorOnlyBelowDocs.end(), byScoreDesc);
    std::sort(vectorOnlyAboveDocs.begin(), vectorOnlyAboveDocs.end(), byScoreDesc);

    std::vector<std::string> vectorOnlyBelowTop;
    std::vector<std::string> vectorOnlyAboveTop;
    vectorOnlyBelowTop.reserve(std::min(componentTopCount, vectorOnlyBelowDocs.size()));
    vectorOnlyAboveTop.reserve(std::min(componentTopCount, vectorOnlyAboveDocs.size()));
    for (size_t i = 0; i < std::min(componentTopCount, vectorOnlyBelowDocs.size()); ++i) {
        vectorOnlyBelowTop.push_back(vectorOnlyBelowDocs[i].first);
    }
    for (size_t i = 0; i < std::min(componentTopCount, vectorOnlyAboveDocs.size()); ++i) {
        vectorOnlyAboveTop.push_back(vectorOnlyAboveDocs[i].first);
    }

    const json componentSummary =
        buildComponentHitSummaryJson(ctx.allComponentResults, componentTopCount);
    const json fusionTopSummary = buildFusionTopSummaryJson(ctx.postFusionSnapshot, traceTopCount);
    const json graphlessFusionTopSummary = buildFusionTopSummaryJson(graphlessBasis, traceTopCount);
    const json graphTopSummary = buildFusionTopSummaryJson(postGraphBasis, traceTopCount);
    const json finalTopSummary = buildFusionTopSummaryJson(response.results, traceTopCount);
    const json graphDisplacementSummary = {
        {"graph_added_post_fusion_count", graphAddedPostFusionDocIds.size()},
        {"graph_displaced_post_fusion_count", graphDisplacedPostFusionDocIds.size()},
        {"graph_added_post_fusion_doc_ids", graphAddedPostFusionDocIds},
        {"graph_displaced_post_fusion_doc_ids", graphDisplacedPostFusionDocIds},
    };
    const json preFusionSignalSummary = {
        {"vector_only_docs", ctx.fusionTelemetry.vectorOnlyDocs},
        {"vector_only_below_threshold", ctx.fusionTelemetry.vectorOnlyBelowThreshold},
        {"vector_only_above_threshold", ctx.fusionTelemetry.vectorOnlyAboveThreshold},
        {"vector_only_near_miss_eligible", ctx.fusionTelemetry.vectorOnlyNearMissEligible},
        {"anchor_and_vector_docs", anchorAndVectorDocs},
        {"anchor_only_docs", anchorOnlyDocs},
        {"vector_only_threshold", workingConfig.vectorOnlyThreshold},
        {"vector_only_penalty", workingConfig.vectorOnlyPenalty},
        {"strong_vector_only_relief_enabled", workingConfig.enableStrongVectorOnlyRelief},
        {"strong_vector_only_min_score", workingConfig.strongVectorOnlyMinScore},
        {"strong_vector_only_top_rank", workingConfig.strongVectorOnlyTopRank},
        {"strong_vector_only_penalty", workingConfig.strongVectorOnlyPenalty},
        {"strong_vector_only_docs", strongVectorOnlyDocs},
        {"strong_vector_only_score_eligible_docs", strongVectorOnlyScoreEligibleDocs},
        {"strong_vector_only_rank_eligible_docs", strongVectorOnlyRankEligibleDocs},
        {"vector_only_near_miss_reserve", workingConfig.vectorOnlyNearMissReserve},
        {"vector_only_near_miss_slack", workingConfig.vectorOnlyNearMissSlack},
        {"vector_only_near_miss_penalty", workingConfig.vectorOnlyNearMissPenalty},
        {"semantic_rescue_slots", workingConfig.semanticRescueSlots},
        {"semantic_rescue_min_vector_score", workingConfig.semanticRescueMinVectorScore},
        {"semantic_rescue_target", ctx.semanticRescueTarget},
        {"semantic_rescue_final_count", ctx.semanticRescueFinalCount},
        {"semantic_rescue_rate", ctx.semanticRescueRate},
        {"weak_query_min_text_hits", workingConfig.weakQueryMinTextHits},
        {"weak_query_min_top_text_score", workingConfig.weakQueryMinTopTextScore},
        {"vector_only_below_top_doc_ids", vectorOnlyBelowTop},
        {"vector_only_above_top_doc_ids", vectorOnlyAboveTop},
    };

    response.debugStats["trace_enabled"] = "1";
    response.debugStats["trace_query_intent"] = queryIntentToString(ctx.intent);
    response.debugStats["trace_query_intent_reason"] = ctx.routeDecision.intent.reason;
    response.debugStats["trace_retrieval_mode"] =
        queryRetrievalModeToString(ctx.routeDecision.retrievalMode.label);
    response.debugStats["trace_retrieval_mode_reason"] = ctx.routeDecision.retrievalMode.reason;
    response.debugStats["trace_query_community"] =
        ctx.routeDecision.community.has_value()
            ? queryCommunityToString(ctx.routeDecision.community->label)
            : "none";
    response.debugStats["trace_query_community_reason"] =
        ctx.routeDecision.community.has_value() ? ctx.routeDecision.community->reason : "";
    response.debugStats["trace_zoom_level"] =
        SearchEngineConfig::navigationZoomLevelToString(ctx.effectiveZoomLevel);
    response.debugStats["trace_zoom_source"] =
        ctx.zoomLevelInferredFromIntent ? "intent_auto" : "configured";
    response.debugStats["trace_user_limit"] = std::to_string(ctx.userLimit);
    response.debugStats["trace_fusion_candidate_limit"] = std::to_string(ctx.fusionCandidateLimit);
    response.debugStats["trace_top_window"] = std::to_string(traceTopCount);
    response.debugStats["trace_top_window_default"] = std::to_string(traceTopDefault);
    response.debugStats["trace_component_top_window"] = std::to_string(componentTopCount);
    response.debugStats["trace_component_top_window_default"] = std::to_string(componentTopDefault);
    response.debugStats["trace_graph_rerank_applied"] = ctx.graphRerankApplied ? "1" : "0";
    response.debugStats["trace_cross_rerank_applied"] = ctx.crossRerankApplied ? "1" : "0";
    response.debugStats["trace_rerank_guard_score_gap"] =
        fmt::format("{:.6f}", ctx.rerankGuardScoreGap);

    response.debugStats["trace_pre_fusion_unique_count"] =
        std::to_string(ctx.preFusionDocIds.size());
    response.debugStats["trace_post_fusion_count"] = std::to_string(ctx.postFusionAllDocIds.size());
    response.debugStats["trace_post_graph_count"] = std::to_string(postGraphAllDocIds.size());
    response.debugStats["trace_final_count"] = std::to_string(finalAllDocIds.size());
    response.debugStats["trace_fusion_dropped_count"] =
        std::to_string(ctx.fusionTelemetry.fusionDroppedDocIds.size());

    response.debugStats["trace_pre_fusion_doc_ids"] = joinWithTab(ctx.preFusionDocIds);
    response.debugStats["trace_post_fusion_doc_ids"] = joinWithTab(ctx.postFusionAllDocIds);
    response.debugStats["trace_graphless_post_fusion_doc_ids"] =
        joinWithTab(graphlessPostFusionAllDocIds);
    response.debugStats["trace_post_graph_doc_ids"] = joinWithTab(postGraphAllDocIds);
    response.debugStats["trace_final_doc_ids"] = joinWithTab(finalAllDocIds);
    response.debugStats["trace_fusion_dropped_doc_ids"] =
        joinWithTab(ctx.fusionTelemetry.fusionDroppedDocIds);
    response.debugStats["trace_graph_added_post_fusion_doc_ids"] =
        joinWithTab(graphAddedPostFusionDocIds);
    response.debugStats["trace_graph_displaced_post_fusion_doc_ids"] =
        joinWithTab(graphDisplacedPostFusionDocIds);

    response.debugStats["trace_post_fusion_top_doc_ids"] =
        joinWithTab(collectRankedResultDocIds(ctx.postFusionSnapshot, traceTopCount));
    response.debugStats["trace_post_graph_top_doc_ids"] =
        joinWithTab(collectRankedResultDocIds(postGraphBasis, traceTopCount));
    response.debugStats["trace_final_top_doc_ids"] =
        joinWithTab(collectRankedResultDocIds(response.results, traceTopCount));

    response.debugStats["trace_component_hits_json"] = componentSummary.dump();
    response.debugStats["trace_prefusion_signal_summary_json"] = preFusionSignalSummary.dump();
    response.debugStats["trace_fusion_top_json"] = fusionTopSummary.dump();
    response.debugStats["trace_graphless_fusion_top_json"] = graphlessFusionTopSummary.dump();
    response.debugStats["trace_post_graph_top_json"] = graphTopSummary.dump();
    response.debugStats["trace_final_top_json"] = finalTopSummary.dump();
    response.debugStats["trace_graph_displacement_summary_json"] = graphDisplacementSummary.dump();
}

} // namespace

// ============================================================================
// SearchEngine::Impl
// ============================================================================

class SearchEngine::Impl {
public:
    Impl(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
         std::shared_ptr<vector::VectorDatabase> vectorDb,
         std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
         std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
         const SearchEngineConfig& config)
        : metadataRepo_(std::move(metadataRepo)), vectorDb_(std::move(vectorDb)),
          embeddingGen_(std::move(embeddingGen)), kgStore_(std::move(kgStore)), config_(config) {
        if (kgStore_) {
            kgScorer_ = makeSimpleKGScorer(kgStore_);
        }
        if (metadataRepo_ && kgStore_) {
            auto store = std::make_shared<yams::topology::MetadataKgTopologyArtifactStore>(
                metadataRepo_, kgStore_);
            topologySnapshotCache_ =
                std::make_shared<TopologyRoutingSnapshotCache>(TopologyRoutingSharedSnapshotLoader{
                    [store]() { return store->loadLatestShared(); }});
        }
    }

    Result<std::vector<SearchResult>> search(const std::string& query, const SearchParams& params);

    void setConfig(const SearchEngineConfig& config) {
        config_ = config;
        if (tuner_) {
            tuner_->seedRuntimeConfig(config_);
        }
    }

    const SearchEngineConfig& getConfig() const { return config_; }

    Result<bool> prewarmTopologyRouting() {
        YAMS_ZONE_SCOPED_N("search_engine::prewarm_topology_routing");
        if (!topologySnapshotCache_) {
            return false;
        }
        const SearchEngineConfig config = config_;
        const auto mode = resolveTopologyRoutingMode(config);
        if (!topologyRoutingMayLoad(mode, false) && !topologyRoutingMayLoad(mode, true)) {
            return false;
        }
        auto lookup = refreshRoutingSnapshot(*topologySnapshotCache_,
                                             makeTopologyRoutingOptions(config, mode, false));
        if (!lookup) {
            return lookup.error();
        }
        return lookup.value().snapshot != nullptr;
    }

    void adoptTopologySnapshotCache(const Impl& previous) {
        if (previous.topologySnapshotCache_ && metadataRepo_ == previous.metadataRepo_ &&
            kgStore_ == previous.kgStore_) {
            topologySnapshotCache_ = previous.topologySnapshotCache_;
        }
    }

    const SearchEngine::Statistics& getStatistics() const { return stats_; }

    void resetStatistics() {
        stats_.totalQueries.store(0, std::memory_order_relaxed);
        stats_.successfulQueries.store(0, std::memory_order_relaxed);
        stats_.failedQueries.store(0, std::memory_order_relaxed);

        stats_.textQueries.store(0, std::memory_order_relaxed);
        stats_.pathTreeQueries.store(0, std::memory_order_relaxed);
        stats_.kgQueries.store(0, std::memory_order_relaxed);
        stats_.vectorQueries.store(0, std::memory_order_relaxed);
        stats_.entityVectorQueries.store(0, std::memory_order_relaxed);
        stats_.tagQueries.store(0, std::memory_order_relaxed);
        stats_.metadataQueries.store(0, std::memory_order_relaxed);

        stats_.totalQueryTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgQueryTimeMicros.store(0, std::memory_order_relaxed);

        stats_.avgTextTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgPathTreeTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgKgTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgVectorTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgEntityVectorTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgTagTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgMetadataTimeMicros.store(0, std::memory_order_relaxed);

        stats_.avgResultsPerQuery.store(0, std::memory_order_relaxed);
        stats_.avgComponentsPerResult.store(0, std::memory_order_relaxed);
    }

    Result<void> healthCheck();

    Result<SearchResponse> searchWithResponse(const std::string& query,
                                              const SearchParams& params = {});

    void setExecutor(std::optional<boost::asio::any_io_executor> executor) {
        executor_ = std::move(executor);
    }

    void setConceptExtractor(EntityExtractionFunc extractor) {
        conceptExtractor_ = std::move(extractor);
    }

    void setSearchTuner(std::shared_ptr<SearchTuner> tuner) { tuner_ = std::move(tuner); }

    void setCrossReranker(SearchEngine::CrossRerankScorer scorer, std::string scoringMode) {
        crossReranker_ = std::move(scorer);
        crossRerankScoringMode_ = crossReranker_ && !scoringMode.empty() ? std::move(scoringMode)
                                                                         : std::string("unknown");
    }

    void setStaticEmbedding(std::shared_ptr<const simeon::StaticEmbedding> table) {
        staticEmbedding_ = std::move(table);
    }

    void setSimeonLexicalBackend(std::unique_ptr<SimeonLexicalBackend> backend) {
        simeonLexical_ = std::shared_ptr<SimeonLexicalBackend>(std::move(backend));
        if (simeonLexical_ && metadataRepo_) {
            auto build = simeonLexical_->buildAsync(metadataRepo_);
            if (!build) {
                spdlog::warn("[simeon-lexical] buildAsync failed: {}", build.error().message);
            }
        }
    }
    std::shared_ptr<SearchTuner> getSearchTuner() const { return tuner_; }

    void requestShutdown() noexcept {
        if (simeonLexical_) {
            simeonLexical_->requestStop();
        }
    }

    SearchEngine::SimeonLexicalStatus getSimeonLexicalStatus() const {
        SearchEngine::SimeonLexicalStatus status;
        if (!simeonLexical_) {
            return status;
        }
        status.configured = true;
        status.ready = simeonLexical_->ready();
        status.building = simeonLexical_->building();
        status.conceptMiningEnabled = simeonLexical_->concept_mining_enabled();
        // The build worker publishes its index and counters before ready_. A status
        // request during construction must not read those non-atomic fields.
        if (status.ready && !status.building) {
            status.fragmentGeometryReady = simeonLexical_->fragmentGeometryReady();
            status.docCount = simeonLexical_->doc_count();
            status.conceptCount = simeonLexical_->concept_count();
        }
        return status;
    }

private:
    Result<SearchResponse> searchInternal(const std::string& query, const SearchParams& params);

    std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<vector::VectorDatabase> vectorDb_;
    std::shared_ptr<vector::EmbeddingGenerator> embeddingGen_;
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore_;
    std::shared_ptr<TopologyRoutingSnapshotCache> topologySnapshotCache_;
    std::shared_ptr<KGScorer> kgScorer_;
    std::optional<boost::asio::any_io_executor> executor_;
    SearchEngineConfig config_;
    mutable SearchEngine::Statistics stats_;
    EntityExtractionFunc conceptExtractor_; // GLiNER concept extractor (optional)
    std::shared_ptr<SearchTuner> tuner_;    // Adaptive runtime tuner (optional)
    SearchEngine::CrossRerankScorer crossReranker_;
    std::shared_ptr<const simeon::StaticEmbedding> staticEmbedding_;
    std::string crossRerankScoringMode_ = "unknown";
    std::shared_ptr<SimeonLexicalBackend> simeonLexical_;
    // Per-profile simeon bandit arms. Each corpus profile learns independently
    // which simeon recipe works best via UCB1 from proxy rewards. Training-free.
    using ProfileKey = std::string;
    std::mutex simeonBanditsMutex_;
    std::unordered_map<ProfileKey, TunerMAB> simeonBandits_;
    bool simeonBanditsInitialized_ = false;
};

Result<std::vector<SearchResult>> SearchEngine::Impl::search(const std::string& query,
                                                             const SearchParams& params) {
    auto response = searchWithResponse(query, params);
    if (!response) {
        return Error{response.error().code, response.error().message};
    }
    return response.value().results;
}

Result<SearchResponse> SearchEngine::Impl::searchWithResponse(const std::string& query,
                                                              const SearchParams& params) {
    auto response = searchInternal(query, params);
    if (response) {
        setDebug(response.value().debugStats, metrics::kSearchPipelineName, "topology_evidence");
    }
    return response;
}

Result<SearchResponse> SearchEngine::Impl::searchInternal(const std::string& query,
                                                          const SearchParams& params) {
    YAMS_ZONE_SCOPED_N("search_engine::execute");
    YAMS_FRAME_MARK();

    auto startTime = std::chrono::steady_clock::now();
    stats_.totalQueries.fetch_add(1, std::memory_order_relaxed);
    const std::uint64_t simeonScoreMicrosBefore =
        simeonLexical_ ? simeonLexical_->scoreMicrosTotal() : 0;
    std::string selectedSimeonBanditArm;
    ProfileKey selectedSimeonBanditProfile;

    SearchResponse response;
    std::vector<std::string> timedOut;
    std::vector<std::string> failed;
    std::vector<std::string> contributing;
    std::vector<std::string> skipped;
    std::map<std::string, int64_t> componentTiming;
    const bool stageTraceEnabled = envFlagEnabled("YAMS_SEARCH_STAGE_TRACE");
    bool relaxedVectorRetryEnabled = false;
    SearchEngineConfig workingConfig = config_;
    std::optional<SearchTuner::Snapshot> tunerSnapshot;

    if (tuner_) {
        tunerSnapshot = tuner_->snapshot();
        workingConfig = tunerSnapshot->config;
        workingConfig.applyExecutionPolicyFrom(config_);
    }

    // Snapshot the per-query search execution context once so the tuner
    // and the downstream budget / freshness reads see the same
    // topologyEpoch (previous version loaded twice and could observe a
    // torn read under concurrent topology rebuilds).
    const SearchExecutionContext searchExecutionContext = currentSearchExecutionContext();
    const auto cancellationRequested = [&searchExecutionContext]() noexcept {
        return searchExecutionContext.cancellationRequested();
    };
    if (cancellationRequested()) {
        return Error{ErrorCode::OperationCancelled, "Search request canceled"};
    }

    // Capture the request context once for diagnostics.
    TuningContext tuningCtx;
    if (tuner_) {
        fillCorpusFeatures(tuningCtx, tuner_->corpusStats());
    }
    fillQueryTokenFeature(tuningCtx, query);
    tuningCtx.topologyEpoch = searchExecutionContext.freshness.topologyEpoch;

    std::optional<TuningState> baselineState;
    TunedParams baseParams;
    if (tunerSnapshot) {
        baselineState = tunerSnapshot->state;
        baseParams = std::move(tunerSnapshot->params);
    } else {
        baseParams = seedTunedParamsFromConfig(workingConfig);
    }

    const auto routingStart = std::chrono::steady_clock::now();
    SearchRoutingPlan routingPlan = buildSearchRoutingPlan(query, workingConfig, baseParams,
                                                           baselineState, params.semanticOnly);
    response.componentTimingMicros["query_routing"] =
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                              routingStart)
            .count();
    if (tuner_) {
        response.componentTimingMicros["community_detection"] =
            response.componentTimingMicros.at("query_routing");
    }

    const QueryRouteDecision routeDecision = std::move(routingPlan.routeDecision);
    const QueryIntent intent = routingPlan.intent;
    const QueryRetrievalMode retrievalMode = routingPlan.retrievalMode;
    const auto effectiveZoomLevel = routingPlan.effectiveZoomLevel;
    const bool zoomLevelInferredFromIntent = routingPlan.zoomLevelInferredFromIntent;
    const std::optional<TuningState> communityOverride = std::move(routingPlan.communityOverride);
    workingConfig = std::move(routingPlan.config);

    // Select a Simeon bandit arm after tuner/policy resolution so the arm is
    // request-local and cannot leak through shared config_ state.
    if (simeonLexical_ && simeonLexical_->ready()) {
        std::lock_guard<std::mutex> lock(simeonBanditsMutex_);
        if (!simeonBanditsInitialized_) {
            std::vector<TunerMAB::Arm> arms;
            arms.push_back({"sab_smooth", 0.0, {}});
            if (simeonLexical_->hasStrategyRouter()) {
                arms.push_back({"keyphrase", 0.0, {}});
                arms.push_back({"lead_field", 0.0, {}});
            }
            using CP = SearchEngineConfig::CorpusProfile;
            for (auto profile : {CP::CODE, CP::PROSE, CP::DOCS, CP::MIXED, CP::CUSTOM}) {
                std::vector<TunerMAB::Arm> profileArms = arms;
                auto key = SearchEngineConfig::corpusProfileToString(profile);
                simeonBandits_[key].setArms(std::move(profileArms));
            }
            simeonBanditsInitialized_ = true;
        }

        ProfileKey profileKey =
            std::string{SearchEngineConfig::corpusProfileToString(workingConfig.corpusProfile)};
        auto it = simeonBandits_.find(profileKey);
        if (it == simeonBandits_.end()) {
            profileKey = "MIXED";
            it = simeonBandits_.find(profileKey);
        }
        if (it != simeonBandits_.end()) {
            auto armIdx = it->second.selectArm();
            if (armIdx.has_value() && *armIdx < it->second.arms().size()) {
                selectedSimeonBanditArm = it->second.arms()[*armIdx].id;
                selectedSimeonBanditProfile = std::move(profileKey);
                workingConfig.simeonBanditArm = selectedSimeonBanditArm;
            }
        }
    }

    // R2/audit: route-derived query-fast features populated after
    // classification so R4+ contextual policies see real signals instead
    // of zero-defaulted fields. Vector-path = any retrieval mode that
    // touches the semantic tier; KG anchors = a community route matched
    // or an explicit override landed.
    tuningCtx.queryHasVectorPath = (retrievalMode == QueryRetrievalMode::Semantic ||
                                    retrievalMode == QueryRetrievalMode::Hybrid)
                                       ? std::uint8_t{1}
                                       : std::uint8_t{0};
    tuningCtx.queryHasKgAnchors =
        (routeDecision.community.has_value() || communityOverride.has_value()) ? std::uint8_t{1}
                                                                               : std::uint8_t{0};

    if (communityOverride.has_value() && baselineState.has_value()) {
        const std::string overrideState = tuningStateToString(*communityOverride);
        response.debugStats["community_override"] = overrideState;
        spdlog::debug("[Search] community override: global={} → {} (routing={}μs, query='{}')",
                      tuningStateToString(*baselineState), overrideState,
                      response.componentTimingMicros.at("query_routing"), query);
    }

    // Long prose queries can miss the semantic tier entirely when the default threshold
    // is tuned for code/navigation queries. Retry only after a zero-hit semantic search.
    const size_t queryTokenCount = tokenizeLower(query).size();
    const bool shortQueryBudgeted = searchExecutionContext.shortQueryBudgeted;
    const bool pressureBudgeted = searchExecutionContext.pressureBudgeted;
    const auto& freshness = searchExecutionContext.freshness;
    const auto& topologyOverlayHashes = searchExecutionContext.topologyOverlayHashes;
    const bool corpusWarming = freshness.corpusWarming();
    const bool semanticBudgetActive = shortQueryBudgeted || pressureBudgeted;
    const bool delayEmbeddingUntilTier1 = semanticBudgetActive;
    response.debugStats["semantic_budget_short_query"] = shortQueryBudgeted ? "1" : "0";
    response.debugStats["semantic_budget_pressure"] = pressureBudgeted ? "1" : "0";
    response.debugStats["corpus_warming"] = corpusWarming ? "1" : "0";
    response.debugStats["ingest_queued"] = std::to_string(freshness.ingestQueued);
    response.debugStats["ingest_inflight"] = std::to_string(freshness.ingestInFlight);
    response.debugStats["post_ingest_queued"] = std::to_string(freshness.postIngestQueued);
    response.debugStats["post_ingest_inflight"] = std::to_string(freshness.postIngestInFlight);
    response.debugStats["lexical_delta_pending_docs"] =
        std::to_string(freshness.lexicalDeltaPendingDocs);
    response.debugStats["lexical_delta_queued_epoch"] =
        std::to_string(freshness.lexicalDeltaQueuedEpoch);
    response.debugStats["lexical_delta_published_epoch"] =
        std::to_string(freshness.lexicalDeltaPublishedEpoch);
    response.debugStats["lexical_delta_published_docs"] =
        std::to_string(freshness.lexicalDeltaPublishedDocs);
    recordIndexReadinessDebug(response.debugStats, freshness);
    response.debugStats["search_engine_awaiting_drain"] = freshness.awaitingDrain ? "1" : "0";
    response.debugStats["topology_rebuild_running"] = freshness.topologyRebuildRunning ? "1" : "0";
    response.debugStats["topology_dirty_documents"] =
        std::to_string(freshness.topologyDirtyDocuments);
    response.debugStats["topology_overlay_hashes"] = std::to_string(topologyOverlayHashes.size());
    response.debugStats["semantic_budget_delay_embedding"] = delayEmbeddingUntilTier1 ? "1" : "0";
    if (shortQueryBudgeted) {
        workingConfig.vectorMaxResults = std::min(workingConfig.vectorMaxResults, size_t{8});
        workingConfig.entityVectorMaxResults =
            std::min(workingConfig.entityVectorMaxResults, size_t{4});
        workingConfig.kgMaxResults = 0;
        workingConfig.kgWeight = 0.0f;
        workingConfig.enableGraphRerank = false;
        workingConfig.graphRerankTopN = 0;
        workingConfig.graphScoringBudgetMs = 0;
        response.debugStats["semantic_budget_mode"] = "short_query";
    }
    if (pressureBudgeted) {
        workingConfig.vectorMaxResults = std::min(workingConfig.vectorMaxResults, size_t{16});
        workingConfig.entityVectorMaxResults =
            std::min(workingConfig.entityVectorMaxResults, size_t{8});
        workingConfig.kgMaxResults = std::min(workingConfig.kgMaxResults, size_t{24});
        workingConfig.graphRerankTopN = std::min(workingConfig.graphRerankTopN, size_t{10});
        workingConfig.graphScoringBudgetMs = std::min(workingConfig.graphScoringBudgetMs, 4);
        response.debugStats["semantic_budget_mode"] =
            shortQueryBudgeted ? "short_query+pressure" : "pressure";
    }
    if (corpusWarming && !workingConfig.bypassCorpusWarmingGate) {
        workingConfig.enableGraphRerank = false;
        workingConfig.graphRerankTopN = 0;
        workingConfig.graphScoringBudgetMs = 0;
        workingConfig.kgMaxResults = 0;
        workingConfig.kgWeight = 0.0f;
        response.debugStats["semantic_budget_mode"] =
            response.debugStats.contains("semantic_budget_mode")
                ? response.debugStats["semantic_budget_mode"] + "+warming"
                : "warming";
    }
    relaxedVectorRetryEnabled = intent == QueryIntent::Prose && queryTokenCount >= 6 &&
                                workingConfig.similarityThreshold > 0.20f;

    spdlog::debug("Query intent: {}, retrieval={}, zoom={} ({})", queryIntentToString(intent),
                  queryRetrievalModeToString(retrievalMode),
                  SearchEngineConfig::navigationZoomLevelToString(effectiveZoomLevel),
                  zoomLevelInferredFromIntent ? "intent_auto" : "configured");

    SearchTraceCollector traceCollector(workingConfig, stageTraceEnabled);

    const bool needsEmbedding =
        (workingConfig.vectorWeight > 0.0f || workingConfig.entityVectorWeight > 0.0f);
    const size_t userLimit =
        params.limit > 0 ? static_cast<size_t>(params.limit) : workingConfig.maxResults;
    const size_t semanticRescueProbeWindow =
        workingConfig.semanticRescueSlots > 0
            ? std::max<size_t>(200, workingConfig.semanticRescueSlots * 100)
            : size_t(0);
    const size_t autoFusionLimit = std::max(
        userLimit, std::max(std::max(workingConfig.rerankTopK, workingConfig.graphRerankTopN),
                            workingConfig.rerankTopK + semanticRescueProbeWindow));
    const size_t fusionCandidateLimit = workingConfig.fusionCandidateLimit > 0
                                            ? workingConfig.fusionCandidateLimit
                                            : autoFusionLimit;

    const SearchSourceGate sourceGate = buildSearchSourceGate(
        workingConfig, params, kgStore_ != nullptr, conceptExtractor_ != nullptr,
        kgScorer_ != nullptr, static_cast<bool>(crossReranker_));

    traceCollector.markStageConfigured("embedding", needsEmbedding && embeddingGen_ != nullptr);
    traceCollector.markStageConfigured("concepts", sourceGate.conceptsConfigured);

    workingConfig.maxResults = fusionCandidateLimit;
    traceCollector.markStageConfigured("text", sourceGate.textConfigured);
    traceCollector.markStageConfigured("kg", sourceGate.kgConfigured);
    traceCollector.markStageConfigured("path", sourceGate.pathConfigured);
    traceCollector.markStageConfigured("vector", sourceGate.vectorConfigured);
    traceCollector.markStageConfigured("entity_vector", sourceGate.entityVectorConfigured);
    traceCollector.markStageConfigured("tag", sourceGate.tagConfigured);
    traceCollector.markStageConfigured("metadata", sourceGate.metadataConfigured);
    traceCollector.markStageConfigured("multi_vector", sourceGate.multiVectorConfigured);
    traceCollector.markStageConfigured("graph_rerank", sourceGate.graphRerankConfigured);
    traceCollector.markStageConfigured("cross_rerank", sourceGate.crossRerankConfigured);

    spdlog::debug("Search limit: userLimit={}, fusionCandidateLimit={}, textMax={}, vectorMax={}",
                  userLimit, fusionCandidateLimit, workingConfig.textMaxResults,
                  workingConfig.vectorMaxResults);

    detail::SearchFanoutSinks fanoutSinks{
        .response = response,
        .componentTiming = componentTiming,
        .contributing = contributing,
        .failed = failed,
        .timedOut = timedOut,
        .skipped = skipped,
        .traceCollector = traceCollector,
        .stats = stats_,
    };
    auto fanoutResult = detail::executeSearchFanout(
        detail::SearchFanoutRequest{
            .query = query,
            .params = params,
            .intent = intent,
            .workingConfig = workingConfig,
            .executionContext = searchExecutionContext,
            .delayEmbeddingUntilTier1 = delayEmbeddingUntilTier1,
            .relaxedVectorRetryEnabled = relaxedVectorRetryEnabled,
            .stageTraceEnabled = stageTraceEnabled,
            .estimatedCandidateCapacity = sourceGate.estimatedCandidateCapacity(workingConfig),
            .metadataRepo = metadataRepo_,
            .vectorDb = vectorDb_,
            .embeddingGen = embeddingGen_,
            .kgStore = kgStore_,
            .topologySnapshotCache = topologySnapshotCache_,
            .simeonLexical = simeonLexical_,
            .conceptExtractor = conceptExtractor_,
            .executor = executor_,
        },
        fanoutSinks);
    if (!fanoutResult) {
        return fanoutResult.error();
    }
    auto fanoutOutcome = std::move(fanoutResult.value());
    auto& allComponentResults = fanoutOutcome.allComponentResults;
    const auto& topologyCandidateEvidence = fanoutOutcome.topologyCandidateEvidence;
    const auto& topologyMedoidHashes = fanoutOutcome.topologyMedoidHashes;
    const auto& textExpansionStats = fanoutOutcome.textExpansionStats;
    const auto& docSeedGraphTerms = fanoutOutcome.docSeedGraphTerms;
    const auto& simeonRouteRecipe = fanoutOutcome.simeonRouteRecipe;
    const auto& relaxedVectorRetryStats = fanoutOutcome.relaxedVectorRetryStats;
    const auto& vectorSearchDiagnostics = fanoutOutcome.vectorSearchDiagnostics;
    const auto& embeddingStatus = fanoutOutcome.embeddingStatus;
    const size_t vectorDbEmbeddingDim = fanoutOutcome.vectorDbEmbeddingDim;
    const size_t queryEmbeddingDim = fanoutOutcome.queryEmbeddingDim;
    const auto& vectorTierSkipReason = fanoutOutcome.vectorTierSkipReason;
    const bool weakQueryFanoutBoostApplied = fanoutOutcome.weakQueryFanoutBoostApplied;
    size_t effectiveVectorMaxResults = fanoutOutcome.effectiveVectorMaxResults;
    size_t effectiveEntityVectorMaxResults = fanoutOutcome.effectiveEntityVectorMaxResults;
    const size_t graphQueryNeighborSeedDocCount = fanoutOutcome.graphQueryNeighborSeedDocCount;
    const size_t graphDocExpansionTermCount = fanoutOutcome.graphDocExpansionTermCount;
    const size_t graphDocExpansionFtsHitCount = fanoutOutcome.graphDocExpansionFtsHitCount;
    const size_t graphDocExpansionFtsAddedCount = fanoutOutcome.graphDocExpansionFtsAddedCount;
    const size_t multiVectorGeneratedPhrases = fanoutOutcome.multiVectorGeneratedPhrases;
    const size_t multiVectorPhraseHits = fanoutOutcome.multiVectorPhraseHits;
    const size_t multiVectorAddedNewCount = fanoutOutcome.multiVectorAddedNewCount;
    const size_t multiVectorReplacedBaseCount = fanoutOutcome.multiVectorReplacedBaseCount;
    const size_t graphVectorGeneratedTerms = fanoutOutcome.graphVectorGeneratedTerms;
    const size_t graphVectorRawHitCount = fanoutOutcome.graphVectorRawHitCount;
    const size_t graphVectorAddedNewCount = fanoutOutcome.graphVectorAddedNewCount;
    const size_t graphVectorReplacedBaseCount = fanoutOutcome.graphVectorReplacedBaseCount;
    const size_t graphVectorBlockedUncorroboratedCount =
        fanoutOutcome.graphVectorBlockedUncorroboratedCount;
    const size_t graphVectorBlockedMissingTextAnchorCount =
        fanoutOutcome.graphVectorBlockedMissingTextAnchorCount;
    const size_t graphVectorBlockedMissingBaselineTextAnchorCount =
        fanoutOutcome.graphVectorBlockedMissingBaselineTextAnchorCount;

    YAMS_PLOT("component_results_count", static_cast<int64_t>(allComponentResults.size()));

    // Opt-in diagnostic: help explain "0 results" situations by showing per-component
    // hit counts (pre-fusion) and whether an embedding was available.
    // NOLINTNEXTLINE(concurrency-mt-unsafe) — debug env var; not modified concurrently
    if (const char* env = std::getenv("YAMS_SEARCH_DIAG"); env && std::string(env) == "1") {
        const bool embeddingsAvailable = fanoutOutcome.hasQueryEmbedding;
        spdlog::warn("[search_diag] query='{}' components: contributing={} failed={} timed_out={} "
                     "skipped={} embedding={} pre_fusion_total={} "
                     "weights(text={},simeon_text={},vector={},entity_vector={},kg={},path={},tag={"
                     "},meta={})",
                     query, contributing.size(), failed.size(), timedOut.size(), skipped.size(),
                     embeddingsAvailable ? "yes" : "no", allComponentResults.size(),
                     workingConfig.textWeight, workingConfig.simeonTextWeight,
                     workingConfig.vectorWeight, workingConfig.entityVectorWeight,
                     workingConfig.kgWeight, workingConfig.pathTreeWeight, workingConfig.tagWeight,
                     workingConfig.metadataWeight);
        // Log per-component timing if available
        if (!componentTiming.empty()) {
            std::string timingStr;
            for (const auto& [name, micros] : componentTiming) {
                if (!timingStr.empty())
                    timingStr += ", ";
                timingStr += fmt::format("{}={}us", name, micros);
            }
            spdlog::warn("[search_diag] timing: {}", timingStr);
        }
    }

    // Join per-query traces back to the active simeon encoder recipe.
    {
        const auto embeddingSpaceIdentity =
            embeddingGen_ ? embeddingGen_->getEmbeddingSpaceIdentity() : std::string{};
        const auto fragmentSpaceIdentity =
            simeonLexical_ ? simeonLexical_->fragmentEmbeddingSpaceIdentity() : std::string{};
        response.debugStats["simeon_recipe"] =
            embeddingSpaceIdentity.empty() ? vector::simeonRecipeLabel() : embeddingSpaceIdentity;
        response.debugStats["embedding_space_identity"] = embeddingSpaceIdentity;
        response.debugStats["simeon_fragment_space_identity"] = fragmentSpaceIdentity;
        response.debugStats["simeon_fragment_space_aligned"] =
            !embeddingSpaceIdentity.empty() && embeddingSpaceIdentity == fragmentSpaceIdentity
                ? "1"
                : "0";
        if (!simeonRouteRecipe.empty()) {
            response.debugStats["simeon_route"] = simeonRouteRecipe;
        }
        if (!selectedSimeonBanditArm.empty()) {
            response.debugStats["simeon_bandit_arm"] = selectedSimeonBanditArm;
        }
        if (!selectedSimeonBanditProfile.empty()) {
            response.debugStats["simeon_bandit_profile"] = selectedSimeonBanditProfile;
        }
    }

    auto fusionStageResult = detail::runSearchFusionStage(detail::FusionStageRequest{
        .allComponentResults = allComponentResults,
        .topologyCandidateEvidence = topologyCandidateEvidence,
        .topologyMedoidHashes = topologyMedoidHashes,
        .workingConfig = workingConfig,
        .stageTraceEnabled = stageTraceEnabled,
    });
    if (!fusionStageResult) {
        return Error{fusionStageResult.error().code, fusionStageResult.error().message};
    }
    auto fusionOutcome = std::move(fusionStageResult.value());
    if (fusionOutcome.noAnchorThresholdRelaxed) {
        workingConfig.vectorOnlyThreshold = fusionOutcome.effectiveVectorOnlyThreshold;
    }
    const bool noAnchorThresholdRelaxed = fusionOutcome.noAnchorThresholdRelaxed;
    const auto& preFusionDocIds = fusionOutcome.preFusionDocIds;
    const auto& preFusionSignals = fusionOutcome.preFusionSignals;
    const auto& postFusionAllDocIds = fusionOutcome.postFusionAllDocIds;
    const std::size_t postFusionResultCount = fusionOutcome.postFusionResultCount;
    const auto& postFusionSnapshot = fusionOutcome.postFusionSnapshot;
    const auto& graphlessPostFusionSnapshot = fusionOutcome.graphlessPostFusionSnapshot;

    response.results = std::move(fusionOutcome.results);
    response.debugStats["lexical_hits"] = std::to_string(fusionOutcome.lexicalHitCount);
    setDebug(response.debugStats, metrics::kCandidatePipelineInputComponents,
             std::to_string(fusionOutcome.evidenceTrace.inputComponents));
    setDebug(response.debugStats, metrics::kCandidatePipelineAggregatedCandidates,
             std::to_string(fusionOutcome.evidenceTrace.aggregatedCandidates));
    setDebug(response.debugStats, metrics::kCandidatePipelineFusedCandidates,
             std::to_string(fusionOutcome.evidenceTrace.fusedCandidates));
    setDebug(response.debugStats, metrics::kCandidatePipelineFinalCandidates,
             std::to_string(fusionOutcome.evidenceTrace.finalCandidates));
    setDebug(response.debugStats, metrics::kCandidatePipelineTopologyAnnotatedCandidates,
             std::to_string(fusionOutcome.evidenceTrace.topologyAnnotatedCandidates));
    if (fusionOutcome.medoidBoostEvaluated) {
        response.debugStats["topology_medoid_boosted"] =
            std::to_string(fusionOutcome.medoidBoostedCount);
    }

    // Record simeon bandit reward for the arm selected this query after fusion populates results.
    // Training-free: uses proxy signals (result density per ms).
    if (!selectedSimeonBanditArm.empty() && !selectedSimeonBanditProfile.empty()) {
        double elapsedMs =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - startTime)
                .count();
        const double reward =
            computeSimeonBanditReward(response.results.size(), elapsedMs, selectedSimeonBanditArm);

        std::lock_guard<std::mutex> lock(simeonBanditsMutex_);
        auto profileIt = simeonBandits_.find(selectedSimeonBanditProfile);
        if (profileIt == simeonBandits_.end()) {
            profileIt = simeonBandits_.find("MIXED");
        }
        if (profileIt != simeonBandits_.end()) {
            auto& bandit = profileIt->second;
            std::optional<std::size_t> armIdx;
            const auto& arms = bandit.arms();
            for (std::size_t i = 0; i < arms.size(); ++i) {
                if (arms[i].id == selectedSimeonBanditArm) {
                    armIdx = i;
                    break;
                }
            }
            if (armIdx.has_value()) {
                bandit.recordReward(*armIdx, reward, TunerMAB::RewardSource::Proxy);
            }
        }
    }

    const bool simeonLexicalFused =
        workingConfig.simeonTextWeight > 0.0f &&
        std::any_of(allComponentResults.begin(), allComponentResults.end(),
                    [](const ComponentResult& comp) {
                        return comp.source == ComponentResult::Source::SimeonText;
                    });
    const detail::SearchRerankPipelinePlan rerankPlan = detail::buildSearchRerankPipelinePlan(
        workingConfig, response.results.size(), kgScorer_ != nullptr,
        static_cast<bool>(crossReranker_));
    auto rerankOutcome = detail::runSearchRerankStage(detail::RerankStageRequest{
        .results = response.results,
        .query = query,
        .workingConfig = workingConfig,
        .rerankPlan = rerankPlan,
        .kgScorer = kgScorer_,
        .kgStore = kgStore_,
        .topologySnapshotCache = topologySnapshotCache_,
        .metadataRepo = metadataRepo_,
        .staticEmbedding = staticEmbedding_,
        .simeonLexical = simeonLexical_.get(),
        .simeonLexicalFused = simeonLexicalFused,
        .crossReranker = crossReranker_,
        .crossRerankScoringMode = crossRerankScoringMode_,
        .graphlessPostFusionSnapshot = &graphlessPostFusionSnapshot,
        .stageTraceEnabled = stageTraceEnabled,
        .gateDiagnostic =
            detail::GraphGateDiagnosticContext{
                .shortQueryBudgeted = shortQueryBudgeted,
                .corpusWarming = corpusWarming,
                .lexicalReady = freshness.lexicalReady,
                .awaitingDrain = freshness.awaitingDrain,
                .postIngestInFlight = freshness.postIngestInFlight,
                .postIngestQueued = freshness.postIngestQueued,
            },
        .materializeConcepts =
            [&conceptSession = fanoutOutcome.conceptSession, &query, &workingConfig,
             &searchExecutionContext, &componentTiming, &timedOut,
             &traceCollector](bool waitIfConfigured, bool collectTexts) {
                conceptSession.materialize(query, workingConfig, waitIfConfigured,
                                           searchExecutionContext.cancellationSignal,
                                           searchExecutionContext.hostCancellationSignal,
                                           componentTiming, timedOut, traceCollector);
                std::vector<std::string> texts;
                if (!collectTexts) {
                    return texts;
                }
                texts.reserve(conceptSession.concepts.size());
                for (const auto& conceptItem : conceptSession.concepts) {
                    texts.push_back(conceptItem.text);
                }
                return texts;
            },
    });

    const bool graphRerankApplied = rerankOutcome.graphRerankApplied;
    const bool crossRerankApplied = rerankOutcome.crossRerankApplied;
    const double rerankGuardScoreGap = rerankOutcome.rerankGuardScoreGap;
    const std::size_t graphRerankGuardReplacementCount =
        rerankOutcome.graphRerankGuardReplacementCount;
    const std::size_t graphMatchedCandidates = rerankOutcome.graphMatchedCandidates;
    const std::size_t graphPositiveSignalCandidates = rerankOutcome.graphPositiveSignalCandidates;
    const std::size_t graphBoostedDocs = rerankOutcome.graphBoostedDocs;
    const float graphMaxSignal = rerankOutcome.graphMaxSignal;
    const std::size_t graphQueryConceptCount = rerankOutcome.graphQueryConceptCount;
    const auto& postGraphSnapshot = rerankOutcome.postGraphSnapshot;

    publishRerankOutcomeDebugStats(rerankOutcome, workingConfig, response, componentTiming,
                                   contributing, skipped, failed, traceCollector);

    const size_t compactRerankWindow = 0;
    if (effectiveVectorMaxResults == 0) {
        effectiveVectorMaxResults = workingConfig.vectorMaxResults;
    }
    if (effectiveEntityVectorMaxResults == 0) {
        effectiveEntityVectorMaxResults = workingConfig.entityVectorMaxResults;
    }
    response.debugStats["compact_pre_fusion_count"] = std::to_string(preFusionDocIds.size());
    response.debugStats["compact_post_fusion_count"] = std::to_string(
        postFusionResultCount == 0 ? response.results.size() : postFusionResultCount);
    response.debugStats["compact_rerank_window_count"] = std::to_string(compactRerankWindow);
    response.debugStats["compact_final_count"] = std::to_string(response.results.size());
    response.debugStats["compact_effective_vector_max_results"] =
        std::to_string(effectiveVectorMaxResults);
    response.debugStats["compact_effective_entity_vector_max_results"] =
        std::to_string(effectiveEntityVectorMaxResults);
    response.debugStats["compact_weak_query_fanout_boost_applied"] =
        weakQueryFanoutBoostApplied ? "1" : "0";
    response.debugStats["embedding_status"] = embeddingStatus;
    response.debugStats["vector_db_dim"] = std::to_string(vectorDbEmbeddingDim);
    response.debugStats["query_embedding_dim"] = std::to_string(queryEmbeddingDim);
    response.debugStats["vector_tier_skip_reason"] = vectorTierSkipReason;

    const auto lexicalAnchorScore = [](const SearchResult& r) {
        return detail::finalLexicalAnchorScore(r);
    };

    const auto docIdForResult = [](const SearchResult& result) {
        return documentIdForTrace(result.document.filePath, result.document.sha256Hash);
    };

    const double semanticRescueMinVectorScore =
        std::max(0.0, static_cast<double>(workingConfig.semanticRescueMinVectorScore));

    std::unordered_map<std::string, size_t> currentScoreRankByDoc;
    if (workingConfig.semanticRescueSlots > 0 && !response.results.empty()) {
        std::vector<size_t> rankOrder(response.results.size());
        std::iota(rankOrder.begin(), rankOrder.end(), 0);
        std::sort(rankOrder.begin(), rankOrder.end(), [&](size_t lhs, size_t rhs) {
            const auto& a = response.results[lhs];
            const auto& b = response.results[rhs];
            if (a.score != b.score) {
                return a.score > b.score;
            }
            return documentIdForTrace(a.document.filePath, a.document.sha256Hash) <
                   documentIdForTrace(b.document.filePath, b.document.sha256Hash);
        });

        for (size_t i = 0; i < rankOrder.size(); ++i) {
            const auto& result = response.results[rankOrder[i]];
            const std::string docId =
                documentIdForTrace(result.document.filePath, result.document.sha256Hash);
            if (!docId.empty()) {
                currentScoreRankByDoc.emplace(docId, i + 1);
            }
        }
    }

    const auto semanticRescueSignalForResult =
        [&preFusionSignals,
         &docIdForResult](const SearchResult& result) -> const PreFusionDocSignal* {
        const std::string docId = docIdForResult(result);
        if (docId.empty()) {
            return nullptr;
        }
        auto it = preFusionSignals.find(docId);
        return it != preFusionSignals.end() ? &it->second : nullptr;
    };

    const auto isFinalSemanticRescueCandidate =
        [&lexicalAnchorScore, &semanticRescueSignalForResult,
         semanticRescueMinVectorScore](const SearchResult& result) {
            const auto* signal = semanticRescueSignalForResult(result);
            return signal != nullptr && !signal->hasAnchoring && signal->hasVector &&
                   signal->maxVectorRaw >= semanticRescueMinVectorScore &&
                   lexicalAnchorScore(result) <= 0.0;
        };

    const size_t buriedVectorRankThreshold =
        (intent == QueryIntent::Prose && workingConfig.rerankTopK > 0)
            ? std::max<size_t>(150, workingConfig.rerankTopK * 3)
            : std::numeric_limits<size_t>::max();
    const size_t buriedScoreRankThreshold =
        buriedVectorRankThreshold != std::numeric_limits<size_t>::max() &&
                buriedVectorRankThreshold > 10
            ? buriedVectorRankThreshold - 10
            : std::numeric_limits<size_t>::max();

    const auto isBuriedFinalSemanticRescueCandidate =
        [&isFinalSemanticRescueCandidate, &semanticRescueSignalForResult, &docIdForResult,
         &currentScoreRankByDoc, buriedVectorRankThreshold,
         buriedScoreRankThreshold](const SearchResult& result) {
            if (!isFinalSemanticRescueCandidate(result)) {
                return false;
            }
            const auto* signal = semanticRescueSignalForResult(result);
            if (signal == nullptr || signal->maxVectorRaw < 0.79) {
                return false;
            }

            const std::string docId = docIdForResult(result);
            const auto rankIt = currentScoreRankByDoc.find(docId);
            const size_t currentScoreRank =
                rankIt != currentScoreRankByDoc.end() ? rankIt->second : 0;

            return currentScoreRank >= buriedScoreRankThreshold &&
                   signal->bestVectorRank != std::numeric_limits<size_t>::max() &&
                   signal->bestVectorRank >= buriedVectorRankThreshold;
        };

    const auto finalSemanticRescueBetter = [&semanticRescueSignalForResult, &docIdForResult](
                                               const SearchResult& a, const SearchResult& b) {
        const auto* signalA = semanticRescueSignalForResult(a);
        const auto* signalB = semanticRescueSignalForResult(b);
        const double rawVectorA = signalA != nullptr ? signalA->maxVectorRaw : 0.0;
        const double rawVectorB = signalB != nullptr ? signalB->maxVectorRaw : 0.0;
        if (rawVectorA != rawVectorB) {
            return rawVectorA > rawVectorB;
        }

        if (a.score != b.score) {
            return a.score > b.score;
        }

        return docIdForResult(a) < docIdForResult(b);
    };

    const auto evidenceRescueScore = [&lexicalAnchorScore](const SearchResult& result) {
        const double lexical = lexicalAnchorScore(result);
        const double vector = result.vectorScore.value_or(0.0);
        const double kg = result.kgScore.value_or(0.0);
        const double bestSignal = std::max(
            {lexical, vector, kg, result.pathScore.value_or(0.0), result.tagScore.value_or(0.0)});
        const double componentBonus = (lexical > 0.0 && vector > 0.0) ? 0.01 : 0.0;
        return bestSignal + componentBonus;
    };

    const double finalEvidenceRescueMinScore =
        std::max(0.0, static_cast<double>(workingConfig.fusionEvidenceRescueMinScore));
    const auto isFinalEvidenceRescueCandidate = [finalEvidenceRescueMinScore,
                                                 &evidenceRescueScore](const SearchResult& result) {
        return evidenceRescueScore(result) >= finalEvidenceRescueMinScore;
    };

    const auto finalEvidenceRescueBetter =
        [&evidenceRescueScore, &docIdForResult](const SearchResult& a, const SearchResult& b) {
            const double evidenceA = evidenceRescueScore(a);
            const double evidenceB = evidenceRescueScore(b);
            if (evidenceA != evidenceB) {
                return evidenceA > evidenceB;
            }
            if (a.score != b.score) {
                return a.score > b.score;
            }
            return docIdForResult(a) < docIdForResult(b);
        };

    const auto finalLexicalAwareLess = [&workingConfig](const SearchResult& a,
                                                        const SearchResult& b) {
        return detail::finalLexicalAwareLess(a, b, workingConfig.enableLexicalTieBreak,
                                             workingConfig.lexicalTieBreakEpsilon);
    };

    if (params.pathPredicate) {
        const auto beforeScopeFilter = response.results.size();
        std::erase_if(response.results, [&](const auto& result) {
            return !params.pathPredicate(result.document.filePath);
        });
        response.debugStats["path_predicate_rejected"] =
            std::to_string(beforeScopeFilter - response.results.size());
    }

    const SearchTopKLimitOutcome topKOutcome =
        applySearchTopKLimit(response.results, workingConfig, userLimit, buriedVectorRankThreshold,
                             finalLexicalAwareLess, isFinalSemanticRescueCandidate,
                             finalSemanticRescueBetter, isBuriedFinalSemanticRescueCandidate,
                             finalSemanticRescueBetter, isFinalEvidenceRescueCandidate,
                             finalEvidenceRescueBetter, evidenceRescueScore, docIdForResult);
    const auto& semanticRescuePromotedDocIds = topKOutcome.semanticRescuePromotedDocIds;
    const auto& semanticRescueDisplacedDocIds = topKOutcome.semanticRescueDisplacedDocIds;
    const auto& buriedSemanticRescuePromotedDocIds = topKOutcome.buriedSemanticRescuePromotedDocIds;
    const auto& buriedSemanticRescueDisplacedDocIds =
        topKOutcome.buriedSemanticRescueDisplacedDocIds;
    const auto& evidenceRescuePromotedDocIds = topKOutcome.evidenceRescuePromotedDocIds;
    const auto& evidenceRescueDisplacedDocIds = topKOutcome.evidenceRescueDisplacedDocIds;

    size_t semanticRescueFinalCount = 0;
    std::vector<std::string> semanticRescueFinalDocIds;
    if (workingConfig.semanticRescueSlots > 0 && !response.results.empty()) {
        for (const auto& result : response.results) {
            if (isFinalSemanticRescueCandidate(result)) {
                semanticRescueFinalCount++;
                const std::string docId = docIdForResult(result);
                if (!docId.empty()) {
                    semanticRescueFinalDocIds.push_back(docId);
                }
            }
        }
    }
    const size_t semanticRescueTarget =
        std::min(workingConfig.semanticRescueSlots, response.results.size());
    const double semanticRescueRate = semanticRescueTarget > 0
                                          ? static_cast<double>(semanticRescueFinalCount) /
                                                static_cast<double>(semanticRescueTarget)
                                          : 0.0;

    response.debugStats["semantic_rescue_enabled"] =
        workingConfig.semanticRescueSlots > 0 ? "1" : "0";
    response.debugStats["semantic_rescue_slots"] =
        std::to_string(workingConfig.semanticRescueSlots);
    response.debugStats["semantic_rescue_target"] = std::to_string(semanticRescueTarget);
    response.debugStats["semantic_rescue_final_count"] = std::to_string(semanticRescueFinalCount);
    response.debugStats["semantic_rescue_final_doc_ids"] = joinWithTab(semanticRescueFinalDocIds);
    response.debugStats["semantic_rescue_promoted_doc_ids"] =
        joinWithTab(semanticRescuePromotedDocIds);
    response.debugStats["semantic_rescue_displaced_doc_ids"] =
        joinWithTab(semanticRescueDisplacedDocIds);
    response.debugStats["semantic_rescue_buried_promoted_doc_ids"] =
        joinWithTab(buriedSemanticRescuePromotedDocIds);
    response.debugStats["semantic_rescue_buried_displaced_doc_ids"] =
        joinWithTab(buriedSemanticRescueDisplacedDocIds);
    response.debugStats["evidence_rescue_enabled"] =
        workingConfig.fusionEvidenceRescueSlots > 0 ? "1" : "0";
    response.debugStats["evidence_rescue_slots"] =
        std::to_string(workingConfig.fusionEvidenceRescueSlots);
    response.debugStats["evidence_rescue_min_score"] =
        fmt::format("{:.4f}", workingConfig.fusionEvidenceRescueMinScore);
    response.debugStats["evidence_rescue_promoted_doc_ids"] =
        joinWithTab(evidenceRescuePromotedDocIds);
    response.debugStats["evidence_rescue_displaced_doc_ids"] =
        joinWithTab(evidenceRescueDisplacedDocIds);
    response.debugStats["semantic_rescue_rate"] = fmt::format("{:.3f}", semanticRescueRate);
    response.debugStats["multi_vector_generated_phrases"] =
        std::to_string(multiVectorGeneratedPhrases);
    response.debugStats["multi_vector_raw_hit_count"] = std::to_string(multiVectorPhraseHits);
    response.debugStats["multi_vector_added_new_count"] = std::to_string(multiVectorAddedNewCount);
    response.debugStats["multi_vector_replaced_base_count"] =
        std::to_string(multiVectorReplacedBaseCount);
    response.debugStats["subphrase_generated_count"] =
        std::to_string(textExpansionStats.generatedSubPhrases);
    response.debugStats["subphrase_clause_count"] =
        std::to_string(textExpansionStats.subPhraseClauseCount);
    response.debugStats["subphrase_fts_hit_count"] =
        std::to_string(textExpansionStats.subPhraseFtsHitCount);
    response.debugStats["subphrase_fts_added_count"] =
        std::to_string(textExpansionStats.subPhraseFtsAddedCount);
    response.debugStats["aggressive_fts_clause_count"] =
        std::to_string(textExpansionStats.aggressiveClauseCount);
    response.debugStats["aggressive_fts_hit_count"] =
        std::to_string(textExpansionStats.aggressiveFtsHitCount);
    response.debugStats["aggressive_fts_added_count"] =
        std::to_string(textExpansionStats.aggressiveFtsAddedCount);
    response.debugStats["graph_expansion_term_count"] =
        std::to_string(textExpansionStats.graphExpansionTermCount);
    response.debugStats["graph_expansion_fts_hit_count"] =
        std::to_string(textExpansionStats.graphExpansionFtsHitCount);
    response.debugStats["graph_expansion_fts_added_count"] =
        std::to_string(textExpansionStats.graphExpansionFtsAddedCount);
    response.debugStats["graph_doc_expansion_term_count"] =
        std::to_string(graphDocExpansionTermCount);
    response.debugStats["graph_doc_expansion_fts_hit_count"] =
        std::to_string(graphDocExpansionFtsHitCount);
    response.debugStats["graph_doc_expansion_fts_added_count"] =
        std::to_string(graphDocExpansionFtsAddedCount);
    response.debugStats["graph_text_blocked_low_score_count"] =
        std::to_string(textExpansionStats.graphTextBlockedLowScoreCount);
    response.debugStats["vector_document_refill_attempts"] =
        std::to_string(vectorSearchDiagnostics.documentRefillAttempts);
    response.debugStats["simeon_direct_raw_hit_count"] =
        std::to_string(textExpansionStats.simeonDirectRawHitCount);
    response.debugStats["simeon_direct_added_count"] =
        std::to_string(textExpansionStats.simeonDirectAddedCount);
    traceCollector.recordStageCounter(
        "text", "simeon_direct_raw_hit_count",
        static_cast<std::int64_t>(textExpansionStats.simeonDirectRawHitCount));
    traceCollector.recordStageCounter(
        "text", "simeon_direct_added_count",
        static_cast<std::int64_t>(textExpansionStats.simeonDirectAddedCount));
    if (!docSeedGraphTerms.empty()) {
        json graphDocTerms = json::array();
        for (const auto& term : docSeedGraphTerms) {
            graphDocTerms.push_back({{"text", term.text}, {"score", term.score}});
        }
        response.debugStats["graph_doc_expansion_terms_json"] = graphDocTerms.dump();
    }
    response.debugStats["graph_vector_generated_terms"] = std::to_string(graphVectorGeneratedTerms);
    response.debugStats["graph_vector_raw_hit_count"] = std::to_string(graphVectorRawHitCount);
    response.debugStats["graph_vector_added_new_count"] = std::to_string(graphVectorAddedNewCount);
    response.debugStats["graph_vector_replaced_base_count"] =
        std::to_string(graphVectorReplacedBaseCount);
    response.debugStats["graph_vector_blocked_uncorroborated_count"] =
        std::to_string(graphVectorBlockedUncorroboratedCount);
    response.debugStats["graph_vector_blocked_missing_text_anchor_count"] =
        std::to_string(graphVectorBlockedMissingTextAnchorCount);
    response.debugStats["graph_vector_blocked_missing_baseline_text_anchor_count"] =
        std::to_string(graphVectorBlockedMissingBaselineTextAnchorCount);
    response.debugStats["strong_vector_only_relief_enabled"] =
        workingConfig.enableStrongVectorOnlyRelief ? "1" : "0";
    response.debugStats["strong_vector_only_min_score"] =
        fmt::format("{:.3f}", workingConfig.strongVectorOnlyMinScore);
    response.debugStats["strong_vector_only_top_rank"] =
        std::to_string(workingConfig.strongVectorOnlyTopRank);
    response.debugStats["strong_vector_only_penalty"] =
        fmt::format("{:.3f}", workingConfig.strongVectorOnlyPenalty);
    response.debugStats["relaxed_vector_retry_enabled"] = relaxedVectorRetryEnabled ? "1" : "0";
    const bool relaxedRetryAttemptedFinal = relaxedVectorRetryStats.attempted;
    const bool relaxedRetryAppliedFinal = relaxedVectorRetryStats.applied;
    const int relaxedPrimaryHitFinal = relaxedVectorRetryStats.primaryHitCount;
    const int relaxedRetryThresholdMilliFinal = relaxedVectorRetryStats.retryThresholdMilli;
    response.debugStats["relaxed_vector_retry_attempted"] = relaxedRetryAttemptedFinal ? "1" : "0";
    response.debugStats["relaxed_vector_retry_applied"] = relaxedRetryAppliedFinal ? "1" : "0";
    response.debugStats["relaxed_vector_primary_hit_count"] =
        std::to_string(relaxedPrimaryHitFinal);
    response.debugStats["relaxed_vector_retry_threshold"] =
        fmt::format("{:.3f}", static_cast<double>(relaxedRetryThresholdMilliFinal) / 1000.0);
    setDebug(response.debugStats, metrics::kVectorSearchRowsVisitedStatus,
             vectorSearchDiagnostics.rowsVisitedObserved ? "observed" : "unavailable");
    setDebug(response.debugStats, metrics::kVectorSearchExactDistanceEvaluationsStatus,
             vectorSearchDiagnostics.exactDistanceEvaluationsObserved ? "observed" : "unavailable");
    setDebug(response.debugStats, metrics::kVectorSearchAnnCandidateBudgetStatus,
             vectorSearchDiagnostics.annCandidateBudgetObserved ? "observed" : "unavailable");
    if (vectorSearchDiagnostics.rowsVisitedObserved) {
        setDebug(response.debugStats, metrics::kVectorSearchRowsVisitedActual,
                 std::to_string(vectorSearchDiagnostics.rowsVisited));
    }
    if (vectorSearchDiagnostics.exactDistanceEvaluationsObserved) {
        setDebug(response.debugStats, metrics::kVectorSearchExactDistanceEvaluationsActual,
                 std::to_string(vectorSearchDiagnostics.exactDistanceEvaluations));
    }
    if (vectorSearchDiagnostics.annCandidateBudgetObserved) {
        setDebug(response.debugStats, metrics::kVectorSearchAnnCandidateBudgetActual,
                 std::to_string(vectorSearchDiagnostics.annCandidateBudget));
    }
    setDebug(response.debugStats, metrics::kVectorSearchCandidateLookupCount,
             std::to_string(vectorSearchDiagnostics.candidateLookupCount));
    setDebugBool(response.debugStats, metrics::kVectorSearchCandidateIndexCacheUsed,
                 vectorSearchDiagnostics.usedCandidateIndexCache);
    setDebug(response.debugStats, metrics::kVectorSearchCandidateIndexPayloadBytes,
             std::to_string(vectorSearchDiagnostics.candidateIndexPayloadBytes));
    setDebug(response.debugStats, metrics::kVectorSearchMaterializedRows,
             std::to_string(vectorSearchDiagnostics.materializedRows));
    setDebug(response.debugStats, metrics::kVectorSearchCandidateLookupNs,
             std::to_string(vectorSearchDiagnostics.candidateLookupNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchCandidateProjectionNs,
             std::to_string(vectorSearchDiagnostics.candidateProjectionNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchPqLutNs,
             std::to_string(vectorSearchDiagnostics.pqLutNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchAdcScoringNs,
             std::to_string(vectorSearchDiagnostics.adcScoringNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchTopKSelectionNs,
             std::to_string(vectorSearchDiagnostics.topKSelectionNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchResultMaterializationNs,
             std::to_string(vectorSearchDiagnostics.resultMaterializationNanoseconds));
    setDebug(response.debugStats, metrics::kVectorSearchExactRerankNs,
             std::to_string(vectorSearchDiagnostics.exactRerankNanoseconds));
    traceCollector.recordStageCounter("vector", "rows_visited_observed",
                                      vectorSearchDiagnostics.rowsVisitedObserved ? 1 : 0);
    traceCollector.recordStageCounter("vector", "exact_distance_evaluations_observed",
                                      vectorSearchDiagnostics.exactDistanceEvaluationsObserved ? 1
                                                                                               : 0);
    traceCollector.recordStageCounter("vector", "ann_candidate_budget_observed",
                                      vectorSearchDiagnostics.annCandidateBudgetObserved ? 1 : 0);
    if (vectorSearchDiagnostics.rowsVisitedObserved) {
        traceCollector.recordStageCounter(
            "vector", "rows_visited_actual",
            static_cast<std::int64_t>(vectorSearchDiagnostics.rowsVisited));
    }
    if (vectorSearchDiagnostics.exactDistanceEvaluationsObserved) {
        traceCollector.recordStageCounter(
            "vector", "exact_distance_evaluations_actual",
            static_cast<std::int64_t>(vectorSearchDiagnostics.exactDistanceEvaluations));
    }
    if (vectorSearchDiagnostics.annCandidateBudgetObserved) {
        traceCollector.recordStageCounter(
            "vector", "ann_candidate_budget_actual",
            static_cast<std::int64_t>(vectorSearchDiagnostics.annCandidateBudget));
    }
    traceCollector.recordStageCounter(
        "vector", "candidate_lookup_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.candidateLookupNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "candidate_projection_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.candidateProjectionNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "pq_lut_ns", static_cast<std::int64_t>(vectorSearchDiagnostics.pqLutNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "adc_scoring_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.adcScoringNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "topk_selection_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.topKSelectionNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "result_materialization_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.resultMaterializationNanoseconds));
    traceCollector.recordStageCounter(
        "vector", "exact_rerank_ns",
        static_cast<std::int64_t>(vectorSearchDiagnostics.exactRerankNanoseconds));
    traceCollector.recordStageCounter("vector", "relaxed_retry_enabled",
                                      relaxedVectorRetryEnabled ? 1 : 0);
    traceCollector.recordStageCounter("vector", "relaxed_retry_attempted",
                                      relaxedRetryAttemptedFinal ? 1 : 0);
    traceCollector.recordStageCounter("vector", "relaxed_retry_applied",
                                      relaxedRetryAppliedFinal ? 1 : 0);
    traceCollector.recordStageCounter("vector", "relaxed_primary_hit_count",
                                      static_cast<std::int64_t>(relaxedPrimaryHitFinal));
    traceCollector.recordStageCounter("vector", "relaxed_retry_threshold_milli",
                                      static_cast<std::int64_t>(relaxedRetryThresholdMilliFinal));
    response.debugStats["graph_query_concept_count"] = std::to_string(graphQueryConceptCount);
    response.debugStats["graph_query_neighbor_seed_docs"] =
        std::to_string(graphQueryNeighborSeedDocCount);
    response.debugStats["graph_rerank_guard_replacement_count"] =
        std::to_string(graphRerankGuardReplacementCount);
    response.debugStats["graph_matched_candidates"] = std::to_string(graphMatchedCandidates);
    response.debugStats["graph_positive_signal_candidates"] =
        std::to_string(graphPositiveSignalCandidates);
    response.debugStats["graph_boosted_docs"] = std::to_string(graphBoostedDocs);
    response.debugStats["graph_max_signal"] = fmt::format("{:.4f}", graphMaxSignal);
    response.debugStats.try_emplace("graph_community_supported_docs", "0");
    response.debugStats.try_emplace("graph_community_edge_count", "0");
    response.debugStats.try_emplace("graph_community_largest_size", "0");
    response.debugStats.try_emplace("graph_community_signal_mass", "0.0000");
    response.debugStats.try_emplace("graph_community_boosted_docs", "0");
    response.debugStats.try_emplace(
        "graph_community_weight",
        fmt::format("{:.4f}", std::clamp(workingConfig.graphCommunityWeight, 0.0f, 1.0f)));
    if (stageTraceEnabled) {
        response.debugStats["rerank_window_trace_json"] = rerankOutcome.rerankWindowTraceJson;
    }
    if (workingConfig.semanticRescueSlots > 0 && !response.results.empty()) {
        spdlog::debug(
            "[semantic_rescue] final_count={} target={} rate={:.3f} min_vector_score={:.4f}",
            semanticRescueFinalCount, semanticRescueTarget, semanticRescueRate,
            workingConfig.semanticRescueMinVectorScore);
    }

    populateExtensionFacet(response);

    SearchObservability observability{
        .timedOutComponents = std::move(timedOut),
        .failedComponents = std::move(failed),
        .contributingComponents = std::move(contributing),
        .skippedComponents = std::move(skipped),
        .componentTimingMicros = std::move(componentTiming),
        .includeComponentTiming = workingConfig.includeComponentTiming,
        .includeSimeonLexicalTiming = simeonLexical_ != nullptr,
        .simeonLexicalScoreMicrosDelta =
            simeonLexical_ != nullptr
                ? static_cast<int64_t>(simeonLexical_->scoreMicrosTotal() - simeonScoreMicrosBefore)
                : int64_t{0},
    };
    observability.applyComponentStatus(response);

    const FusionTelemetryCounts fusionTelemetry =
        recordFusionTelemetryAndStats(preFusionDocIds, postFusionAllDocIds, preFusionSignals,
                                      workingConfig, noAnchorThresholdRelaxed, response);

    if (stageTraceEnabled) {
        populateStageTraceDebugStats(
            StageTraceContext{
                .workingConfig = workingConfig,
                .routeDecision = routeDecision,
                .intent = intent,
                .effectiveZoomLevel = effectiveZoomLevel,
                .zoomLevelInferredFromIntent = zoomLevelInferredFromIntent,
                .userLimit = userLimit,
                .fusionCandidateLimit = fusionCandidateLimit,
                .graphRerankApplied = graphRerankApplied,
                .crossRerankApplied = crossRerankApplied,
                .rerankGuardScoreGap = rerankGuardScoreGap,
                .semanticRescueTarget = semanticRescueTarget,
                .semanticRescueFinalCount = semanticRescueFinalCount,
                .semanticRescueRate = semanticRescueRate,
                .allComponentResults = allComponentResults,
                .preFusionSignals = preFusionSignals,
                .preFusionDocIds = preFusionDocIds,
                .postFusionAllDocIds = postFusionAllDocIds,
                .postFusionSnapshot = postFusionSnapshot,
                .graphlessPostFusionSnapshot = graphlessPostFusionSnapshot,
                .postGraphSnapshot = postGraphSnapshot,
                .fusionTelemetry = fusionTelemetry,
            },
            response);
    }

    if (stageTraceEnabled) {
        SearchObservability::publishTraceSummaryDebugStats(response, traceCollector,
                                                           allComponentResults, userLimit);
    }

    if (tuner_) {
        SearchTuner::RuntimeTelemetry telemetry;
        telemetry.latencyMs =
            static_cast<double>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - startTime)
                                    .count());
        telemetry.finalResultCount = response.results.size();
        telemetry.topWindow = std::max<size_t>(userLimit, size_t{25});
        telemetry.preFusionUniqueDocCount = preFusionDocIds.size();
        telemetry.postFusionDocCount = postFusionAllDocIds.size();
        telemetry.fusionDroppedDocCount = fusionTelemetry.fusionDroppedDocCount;
        telemetry.anchoredPreFusionDocCount = fusionTelemetry.anchoredPreFusionDocCount;
        telemetry.anchoredFusionDroppedDocCount = fusionTelemetry.anchoredFusionDroppedDocCount;
        telemetry.topTextPreFusionDocCount = fusionTelemetry.topTextPreFusionDocCount;
        telemetry.topTextFusionDroppedDocCount = fusionTelemetry.topTextFusionDroppedDocCount;
        telemetry.vectorOnlyDocCount = fusionTelemetry.vectorOnlyDocs;
        telemetry.vectorOnlyBelowThresholdCount = fusionTelemetry.vectorOnlyBelowThreshold;
        telemetry.vectorOnlyAboveThresholdCount = fusionTelemetry.vectorOnlyAboveThreshold;
        telemetry.vectorOnlyNearMissEligibleCount = fusionTelemetry.vectorOnlyNearMissEligible;
        telemetry.semanticRescueTarget = semanticRescueTarget;
        telemetry.semanticRescueFinalCount = semanticRescueFinalCount;
        telemetry.adaptiveFusionEnabled = workingConfig.enableAdaptiveFusion;
        telemetry.zoomLevel = effectiveZoomLevel;

        nlohmann::json stageSummary;
        try {
            stageSummary = traceCollector.buildStageSummaryJson();
        } catch (...) { // NOLINT(bugprone-empty-catch) — telemetry must not fail a search
        }
        nlohmann::json fusionSummary;
        try {
            fusionSummary = traceCollector.buildFusionSourceSummaryJson(
                allComponentResults, response.results, std::max<size_t>(userLimit, size_t{25}));
        } catch (...) { // NOLINT(bugprone-empty-catch) — telemetry must not fail a search
        }
        populateRuntimeTelemetrySignals(telemetry, stageSummary, fusionSummary);

        tuner_->observe(telemetry);
        response.debugStats["tuner_adaptive_active"] = "1";
        if (stageTraceEnabled) {
            const auto tunerState = tuner_->adaptiveStateToJson();
            response.debugStats["tuner_decision_reason"] =
                tunerState.value("last_decision", std::string{"unknown"});
            response.debugStats["tuner_adjustments_json"] = tunerState.dump();
            response.debugStats["tuner_runtime_config_json"] = tuner_->getParams().toJson().dump();
            // R3: emit the stable bucket key so users can see which context
            // bucket drove a given query's policy decision. The rules policy
            // ignores the bucket; R5's orchestrator reads it for per-bucket
            // handoff gating.
            response.debugStats["tuner_context_bucket"] = bucketize(tuningCtx);
            response.debugStats["tuner_backend"] = "rules";
        }
    } else {
        response.debugStats["tuner_adaptive_active"] = "0";
    }

    auto endTime = std::chrono::steady_clock::now();
    response.executionTimeMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(endTime - startTime).count();

    stats_.successfulQueries.fetch_add(1, std::memory_order_relaxed);
    auto durationMicros =
        std::chrono::duration_cast<std::chrono::microseconds>(endTime - startTime).count();
    stats_.totalQueryTimeMicros.fetch_add(durationMicros, std::memory_order_relaxed);
    if (simeonLexical_) {
        stats_.simeonLexicalCacheHits.store(simeonLexical_->scoreCacheHits(),
                                            std::memory_order_relaxed);
        stats_.simeonLexicalScoreMicros.store(simeonLexical_->scoreMicrosTotal(),
                                              std::memory_order_relaxed);
        stats_.simeonLexicalScoreCalls.store(simeonLexical_->scoreCalls(),
                                             std::memory_order_relaxed);
    }

    uint64_t totalQueries = stats_.totalQueries.load(std::memory_order_relaxed);
    if (totalQueries > 0) {
        stats_.avgQueryTimeMicros.store(
            stats_.totalQueryTimeMicros.load(std::memory_order_relaxed) / totalQueries,
            std::memory_order_relaxed);
    }

    if (response.isDegraded && response.hasResults()) {
        spdlog::debug("Search returned {} results (degraded: {} timed out, {} failed)",
                      response.results.size(), response.timedOutComponents.size(),
                      response.failedComponents.size());
    }

    return response;
}

Result<void> SearchEngine::Impl::healthCheck() {
    // Check metadata repository
    if (!metadataRepo_) {
        return Error{ErrorCode::InvalidState, "Metadata repository not initialized"};
    }

    // Check vector database
    if (config_.vectorWeight > 0.0f && !vectorDb_) {
        return Error{ErrorCode::InvalidState, "Vector database not initialized"};
    }

    // Check embedding generator
    if (config_.vectorWeight > 0.0f && !embeddingGen_) {
        return Error{ErrorCode::InvalidState, "Embedding generator not initialized"};
    }

    return {};
}

// ============================================================================
// SearchEngine Public API
// ============================================================================

SearchEngine::SearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                           std::shared_ptr<vector::VectorDatabase> vectorDb,
                           std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                           std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                           const SearchEngineConfig& config)
    : pImpl_(std::make_unique<Impl>(std::move(metadataRepo), std::move(vectorDb),
                                    std::move(embeddingGen), std::move(kgStore), config)) {}

SearchEngine::SearchEngine(SearchEngine&&) noexcept = default;
SearchEngine& SearchEngine::operator=(SearchEngine&&) noexcept = default;

Result<std::vector<SearchResult>> SearchEngine::search(const std::string& query,
                                                       const SearchParams& params) {
    if (!pImpl_) {
        return Error{ErrorCode::InvalidState, "SearchEngine not initialized"};
    }
    return pImpl_->search(query, params);
}

Result<SearchResponse> SearchEngine::searchWithResponse(const std::string& query,
                                                        const SearchParams& params) {
    if (!pImpl_) {
        return Error{ErrorCode::InvalidState, "SearchEngine not initialized"};
    }
    return pImpl_->searchWithResponse(query, params);
}

void SearchEngine::setConfig(const SearchEngineConfig& config) {
    pImpl_->setConfig(config);
}

const SearchEngineConfig& SearchEngine::getConfig() const {
    return pImpl_->getConfig();
}

Result<bool> SearchEngine::prewarmTopologyRouting() {
    return pImpl_->prewarmTopologyRouting();
}

void SearchEngine::adoptTopologySnapshotCache(const SearchEngine& previous) {
    if (pImpl_ && previous.pImpl_) {
        pImpl_->adoptTopologySnapshotCache(*previous.pImpl_);
    }
}

const SearchEngine::Statistics& SearchEngine::getStatistics() const {
    return pImpl_->getStatistics();
}

void SearchEngine::resetStatistics() {
    pImpl_->resetStatistics();
}

Result<void> SearchEngine::healthCheck() {
    return pImpl_->healthCheck();
}

void SearchEngine::setExecutor(std::optional<boost::asio::any_io_executor> executor) {
    pImpl_->setExecutor(std::move(executor));
}

void SearchEngine::setConceptExtractor(EntityExtractionFunc extractor) {
    pImpl_->setConceptExtractor(std::move(extractor));
}

void SearchEngine::setSimeonLexicalBackend(std::unique_ptr<SimeonLexicalBackend> backend) {
    pImpl_->setSimeonLexicalBackend(std::move(backend));
}

void SearchEngine::setStaticEmbedding(std::shared_ptr<const simeon::StaticEmbedding> table) {
    pImpl_->setStaticEmbedding(std::move(table));
}

void SearchEngine::setCrossReranker(CrossRerankScorer scorer, std::string scoringMode) {
    pImpl_->setCrossReranker(std::move(scorer), std::move(scoringMode));
}

void SearchEngine::setSearchTuner(std::shared_ptr<SearchTuner> tuner) {
    pImpl_->setSearchTuner(std::move(tuner));
}

std::shared_ptr<SearchTuner> SearchEngine::getSearchTuner() const {
    return pImpl_->getSearchTuner();
}

SearchEngine::SimeonLexicalStatus SearchEngine::getSimeonLexicalStatus() const {
    return pImpl_->getSimeonLexicalStatus();
}

void SearchEngine::requestShutdown() noexcept {
    pImpl_->requestShutdown();
}

// Factory function
std::unique_ptr<SearchEngine>
createSearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                   std::shared_ptr<vector::VectorDatabase> vectorDb,
                   std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                   std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                   const SearchEngineConfig& config) {
    return std::make_unique<SearchEngine>(std::move(metadataRepo), std::move(vectorDb),
                                          std::move(embeddingGen), std::move(kgStore), config);
}

SearchEngine::~SearchEngine() = default;

} // namespace yams::search
