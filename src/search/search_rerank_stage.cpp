// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include "search_rerank_stage.h"

#include "concept_boost_internal.h"
#include <yams/profiling.h>
#include <yams/search/query_concept_extractor.h>
#include <yams/search/search_tracing.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace yams::search::detail {

namespace {

using json = nlohmann::json;

std::atomic<bool> gGraphRerankGateLogged{false};

std::optional<std::int64_t>
resolveGraphCandidateDocumentId(const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
                                std::string_view candidateId) {
    if (!kgStore || candidateId.empty()) {
        return std::nullopt;
    }

    auto byHash = kgStore->getDocumentIdByHash(candidateId);
    if (byHash && byHash.value().has_value()) {
        return byHash.value();
    }

    auto byPath = kgStore->getDocumentIdByPath(candidateId);
    if (byPath && byPath.value().has_value()) {
        return byPath.value();
    }

    return std::nullopt;
}

std::optional<std::int64_t>
resolveGraphCandidateNodeId(const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
                            std::string_view candidateId) {
    if (!kgStore) {
        return std::nullopt;
    }

    auto directNode = kgStore->getNodeByKey(std::string(candidateId));
    if (directNode && directNode.value().has_value()) {
        return directNode.value()->id; // NOLINT(bugprone-unchecked-optional-access) — guarded above
    }

    auto docId = resolveGraphCandidateDocumentId(kgStore, candidateId);
    if (!docId.has_value()) {
        return std::nullopt;
    }

    auto docHash = kgStore->getDocumentHashById(*docId);
    if (!docHash || !docHash.value().has_value() ||
        docHash.value()->empty()) { // NOLINT(bugprone-unchecked-optional-access) — short-circuit:
                                    // .value() only called when docHash is non-empty
        return std::nullopt;
    }

    auto node = kgStore->getNodeByKey(
        "doc:" + *docHash.value()); // NOLINT(bugprone-unchecked-optional-access) — guarded above
    if (!node || !node.value().has_value()) {
        auto fallbackNode = kgStore->getNodeByKey("doc:" + std::string(candidateId));
        if (fallbackNode && fallbackNode.value().has_value()) {
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            return fallbackNode.value()
                ->id; // NOLINT(bugprone-unchecked-optional-access) — guarded above
        }
        return std::nullopt;
    }
    return node.value()->id; // NOLINT(bugprone-unchecked-optional-access) — guarded above
}

std::vector<float> computeReciprocalCommunitySupport(
    const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
    const std::vector<std::string>& candidateIds, std::size_t maxNeighbors,
    float referenceCommunitySize = 0.0f, std::size_t* supportedDocCountOut = nullptr,
    std::size_t* edgeCountOut = nullptr, std::size_t* largestCommunityOut = nullptr,
    float decayHalfLifeDays = 0.0f, float minEdgeWeight = 0.0f) {
    std::vector<float> support(candidateIds.size(), 0.0f);
    if (!kgStore || candidateIds.size() < 2) {
        return support;
    }

    std::unordered_map<std::int64_t, std::size_t> indexByNodeId;
    indexByNodeId.reserve(candidateIds.size());
    for (std::size_t i = 0; i < candidateIds.size(); ++i) {
        auto nodeId = resolveGraphCandidateNodeId(kgStore, candidateIds[i]);
        if (nodeId.has_value()) {
            indexByNodeId.emplace(*nodeId, i);
        }
    }
    if (indexByNodeId.size() < 2) {
        return support;
    }

    // P8: compute decayed weight from (edge.weight, edge.createdTime).
    // halfLife==0 disables decay so the effective weight is just edge.weight,
    // which preserves pre-P8 binary behavior when minEdgeWeight==0 (any
    // reciprocal link counts) and every incoming edge has weight>0.
    const std::int64_t nowSeconds = std::chrono::duration_cast<std::chrono::seconds>(
                                        std::chrono::system_clock::now().time_since_epoch())
                                        .count();
    const double kLn2 = 0.6931471805599453;
    auto decayedWeight = [&](const metadata::KGEdge& edge) -> float {
        float w = edge.weight > 0.0f ? edge.weight : 0.0f;
        if (decayHalfLifeDays > 0.0f && edge.createdTime.has_value()) {
            const double ageSeconds = static_cast<double>(nowSeconds - *edge.createdTime);
            if (ageSeconds > 0.0) {
                const double ageDays = ageSeconds / 86400.0;
                const double factor =
                    std::exp(-kLn2 * ageDays / static_cast<double>(decayHalfLifeDays));
                w = static_cast<float>(static_cast<double>(w) * factor);
            }
        }
        return w;
    };

    // outgoingWeight[i][j] is the decayed weight of the edge from i->j, if any.
    std::vector<std::unordered_map<std::size_t, float>> outgoingWeight(candidateIds.size());
    std::vector<std::vector<std::size_t>> reciprocalAdj(candidateIds.size());

    for (const auto& [nodeId, idx] : indexByNodeId) {
        auto edgesResult =
            kgStore->getEdgesFrom(nodeId, std::string_view("semantic_neighbor"), maxNeighbors, 0);
        if (!edgesResult) {
            continue;
        }
        for (const auto& edge : edgesResult.value()) {
            auto it = indexByNodeId.find(edge.dstNodeId);
            if (it == indexByNodeId.end() || it->second == idx) {
                continue;
            }
            const float w = decayedWeight(edge);
            if (w < minEdgeWeight) {
                continue;
            }
            auto& slot = outgoingWeight[idx][it->second];
            slot = std::max(slot, w);
        }
    }

    std::size_t reciprocalEdgeCount = 0;
    for (std::size_t i = 0; i < outgoingWeight.size(); ++i) {
        for (const auto& [neighbor, w] : outgoingWeight[i]) {
            if (neighbor <= i) {
                continue;
            }
            auto reverseIt = outgoingWeight[neighbor].find(i);
            if (reverseIt != outgoingWeight[neighbor].end()) {
                reciprocalAdj[i].push_back(neighbor);
                reciprocalAdj[neighbor].push_back(i);
                ++reciprocalEdgeCount;
            }
        }
    }

    std::vector<bool> visited(candidateIds.size(), false);
    std::size_t supportedDocCount = 0;
    std::size_t largestCommunity = 0;
    for (std::size_t i = 0; i < reciprocalAdj.size(); ++i) {
        if (visited[i] || reciprocalAdj[i].empty()) {
            continue;
        }
        std::vector<std::size_t> component;
        std::vector<std::size_t> stack = {i};
        visited[i] = true;
        while (!stack.empty()) {
            const auto cur = stack.back();
            stack.pop_back();
            component.push_back(cur);
            for (const auto neighbor : reciprocalAdj[cur]) {
                if (visited[neighbor]) {
                    continue;
                }
                visited[neighbor] = true;
                stack.push_back(neighbor);
            }
        }

        if (component.size() < 2) {
            continue;
        }

        supportedDocCount += component.size();
        largestCommunity = std::max(largestCommunity, component.size());
        // Corpus-adaptive normalization: when a reference community size is supplied, normalize
        // against it so the absolute signal magnitude is stable across candidate-set widths.
        // Fall back to the legacy candidate-set-adaptive denominator when no reference is given.
        const float denom = referenceCommunitySize > 1.0f
                                ? referenceCommunitySize - 1.0f
                                : static_cast<float>(candidateIds.size() - 1);
        const float normalized =
            std::clamp(static_cast<float>(component.size() - 1) / denom, 0.0f, 1.0f);
        for (const auto member : component) {
            support[member] = std::max(support[member], normalized);
        }
    }

    if (supportedDocCountOut) {
        *supportedDocCountOut = supportedDocCount;
    }
    if (edgeCountOut) {
        *edgeCountOut = reciprocalEdgeCount;
    }
    if (largestCommunityOut) {
        *largestCommunityOut = largestCommunity;
    }
    return support;
}

} // namespace

SearchRerankPipelinePlan buildSearchRerankPipelinePlan(const SearchEngineConfig& config,
                                                       std::size_t resultCount,
                                                       bool kgScorerAvailable,
                                                       bool crossScorerAvailable) {
    SearchRerankPipelinePlan plan;
    plan.graphEnabled = config.enableGraphRerank && kgScorerAvailable && resultCount > 0;
    plan.graphWindow = plan.graphEnabled ? std::min(config.graphRerankTopN, resultCount) : 0;
    // No scorer (reranker backend none, or none available) means no cross-rerank stage, not a
    // stage that runs and reports reranker_unavailable on every search.
    plan.crossEnabled = config.enableReranking && config.rerankTopK > 0 && crossScorerAvailable;
    plan.crossWindow = plan.crossEnabled ? std::min(config.rerankTopK, resultCount) : 0;
    return plan;
}

void resetGraphRerankGateDiagnosticForTesting() noexcept {
    gGraphRerankGateLogged.store(false, std::memory_order_relaxed);
}

RerankStageOutcome runSearchRerankStage(const RerankStageRequest& request) {
    RerankStageOutcome outcome;
    auto& results = request.results;
    const auto& workingConfig = request.workingConfig;

    // Diagnostic: log graph reranker gate status once per benchmark run.
    if (!gGraphRerankGateLogged.exchange(true, std::memory_order_relaxed)) {
        // Verify entities are in the KG by querying the store directly.
        // Guard both kgStore and the optional document ID so a null store or document absent from
        // the KG cannot crash or throw std::bad_optional_access.
        std::size_t firstDocEntityCount = 0;
        if (request.kgScorer && request.kgStore && !results.empty()) {
            const auto& first = results[0];
            const std::string& hash = first.document.sha256Hash;
            if (auto docIdRes = request.kgStore->getDocumentIdByHash(hash);
                docIdRes && docIdRes.value().has_value()) {
                auto entities = request.kgStore->getDocEntitiesForDocument(*docIdRes.value(), 5, 0);
                if (entities) {
                    firstDocEntityCount = entities.value().size();
                }
            }
        }
        spdlog::debug("[graph_rerank-gate] enable={} kgScorer={} results={} resultSize={} "
                      "shortQueryBudgeted={} corpusWarming={} bypassWarmingGate={} "
                      "lexicalReady={} awaitingDrain={} postIngestInflight={} postIngestQueued={} "
                      "firstDocEntities={}",
                      workingConfig.enableGraphRerank ? 1 : 0, request.kgScorer ? 1 : 0,
                      !results.empty() ? 1 : 0, results.size(),
                      request.gateDiagnostic.shortQueryBudgeted ? 1 : 0,
                      request.gateDiagnostic.corpusWarming ? 1 : 0,
                      workingConfig.bypassCorpusWarmingGate ? 1 : 0,
                      request.gateDiagnostic.lexicalReady ? 1 : 0,
                      request.gateDiagnostic.awaitingDrain ? 1 : 0,
                      request.gateDiagnostic.postIngestInFlight,
                      request.gateDiagnostic.postIngestQueued, firstDocEntityCount);
    }

    if (request.rerankPlan.graphEnabled && request.kgScorer) {
        YAMS_ZONE_SCOPED_N("graph::rerank");
        const auto graphRerankStart = std::chrono::steady_clock::now();
        outcome.graphRerankRan = true;

        std::vector<std::string> graphConceptTexts;
        if (request.materializeConcepts) {
            graphConceptTexts = request.materializeConcepts(
                workingConfig.graphUseQueryConcepts && workingConfig.waitForConceptExtraction,
                true);
        }
        outcome.graphQueryConceptCount = graphConceptTexts.size();

        const std::size_t rerankWindow = std::min(request.rerankPlan.graphWindow, results.size());
        outcome.graphRerankWindow = rerankWindow;
        if (rerankWindow > 0) {
            // Build a request-local KGScoringConfig (seeding relation filters from the scorer's
            // base config) and invoke the thread-safe per-call score() overload so concurrent
            // searches never mutate shared KGScorer state.
            KGScoringConfig graphCfg = request.kgScorer->getConfig();
            graphCfg.max_neighbors = workingConfig.graphMaxNeighbors;
            graphCfg.max_hops = workingConfig.graphMaxHops;
            graphCfg.budget =
                std::chrono::milliseconds(std::max(0, workingConfig.graphScoringBudgetMs));
            graphCfg.enable_path_enumeration = workingConfig.graphEnablePathEnumeration;
            graphCfg.max_paths = workingConfig.graphMaxPaths;
            graphCfg.hop_decay = std::clamp(workingConfig.graphHopDecay, 0.0f, 1.0f);

            std::vector<std::string> candidateIds;
            candidateIds.reserve(rerankWindow);
            for (std::size_t i = 0; i < rerankWindow; ++i) {
                const auto& res = results[i];
                if (!res.document.sha256Hash.empty()) {
                    candidateIds.push_back(res.document.sha256Hash);
                } else if (!res.document.filePath.empty()) {
                    candidateIds.push_back(res.document.filePath);
                } else {
                    candidateIds.push_back(
                        documentIdForTrace(res.document.filePath, res.document.sha256Hash));
                }
            }

            std::string graphQuery = request.query;
            if (workingConfig.graphUseQueryConcepts && !graphConceptTexts.empty()) {
                std::unordered_set<std::string> seenConcepts;
                for (const auto& conceptText : graphConceptTexts) {
                    if (conceptText.empty() || !seenConcepts.insert(conceptText).second) {
                        continue;
                    }
                    if (graphQuery.find(conceptText) == std::string::npos) {
                        graphQuery.push_back(' ');
                        graphQuery += conceptText;
                    }
                }
            }

            std::vector<KGExplain> graphExplanations;
            auto graphScoresResult =
                request.kgScorer->score(graphQuery, candidateIds, graphCfg,
                                        request.stageTraceEnabled ? &graphExplanations : nullptr);
            if (graphScoresResult) {
                const auto& graphScores = graphScoresResult.value();
                bool boosted = false;
                const float minSignal = std::max(0.0f, workingConfig.graphRerankMinSignal);
                const float maxBoost = std::max(0.0f, workingConfig.graphRerankMaxBoost);
                const float rerankWeight = std::max(0.0f, workingConfig.graphRerankWeight);
                const float communityWeight =
                    std::clamp(workingConfig.graphCommunityWeight, 0.0f, 1.0f);
                const float baseSignalWeight = std::max(0.0f, 1.0f - communityWeight);
                std::size_t graphCommunitySupportedDocs = 0;
                std::size_t graphCommunityEdges = 0;
                std::size_t graphLargestCommunity = 0;
                double graphCommunitySignalMass = 0.0;
                std::size_t graphCommunityBoostedDocs = 0;
                std::vector<float> communitySupport;
                const char* graphCommunitySourceUsed = "reciprocal_edges";
                if (workingConfig.graphCommunitySource ==
                        SearchEngineConfig::GraphCommunitySource::TopologySnapshot &&
                    request.topologySnapshotCache) {
                    // Co-membership from the resident snapshot: no per-candidate edge reads.
                    auto lookup = request.topologySnapshotCache->get(0, false);
                    if (lookup && lookup.value().snapshot) {
                        TopologyCommunityStats communityStats;
                        communitySupport = topologyCommunitySupport(
                            *lookup.value().snapshot, candidateIds,
                            workingConfig.graphCommunityReferenceSize, &communityStats);
                        graphCommunitySupportedDocs = communityStats.supportedDocs;
                        graphLargestCommunity = communityStats.largestCommunity;
                        graphCommunitySourceUsed = "topology_snapshot";
                    }
                }
                if (communitySupport.empty()) {
                    communitySupport = computeReciprocalCommunitySupport(
                        request.kgStore, candidateIds,
                        std::max<std::size_t>(8, workingConfig.graphMaxNeighbors),
                        workingConfig.graphCommunityReferenceSize, &graphCommunitySupportedDocs,
                        &graphCommunityEdges, &graphLargestCommunity,
                        workingConfig.graphCommunityDecayHalfLifeDays,
                        workingConfig.graphCommunityMinEdgeWeight);
                }

                std::vector<float> rawSignals(rerankWindow, 0.0f);
                std::vector<float> lexicalAnchors(rerankWindow, 0.0f);
                std::vector<float> queryCoverages(rerankWindow, 0.0f);
                float maxRawSignal = 0.0f;
                float maxLexicalAnchor = 0.0f;
                std::size_t topSignalIndex = rerankWindow;

                for (std::size_t i = 0; i < rerankWindow; ++i) {
                    const auto& candidateId = candidateIds[i];
                    const auto& result = results[i];
                    auto scoreIt = graphScores.find(candidateId);
                    if (scoreIt != graphScores.end()) {
                        outcome.graphMatchedCandidates++;
                    }

                    const auto getFeature = [&scoreIt, &graphScores](const char* key) {
                        if (scoreIt == graphScores.end()) {
                            return 0.0f;
                        }
                        auto featureIt = scoreIt->second.features.find(key);
                        return featureIt != scoreIt->second.features.end() ? featureIt->second
                                                                           : 0.0f;
                    };

                    const float queryCoverage =
                        std::clamp(getFeature("feature_query_coverage_ratio"), 0.0f, 1.0f);
                    queryCoverages[i] = queryCoverage;
                    const float pathSupport =
                        std::clamp(getFeature("feature_path_support_score"), 0.0f, 1.0f);
                    const float entitySignal =
                        scoreIt != graphScores.end() ? scoreIt->second.entity : 0.0f;
                    const float structuralSignal =
                        scoreIt != graphScores.end() ? scoreIt->second.structural : 0.0f;
                    const float communitySignal = i < communitySupport.size()
                                                      ? std::clamp(communitySupport[i], 0.0f, 1.0f)
                                                      : 0.0f;
                    const float lexicalAnchor =
                        std::clamp(static_cast<float>(result.keywordScore.value_or(0.0) +
                                                      result.pathScore.value_or(0.0) +
                                                      result.tagScore.value_or(0.0)),
                                   0.0f, 1.0f);
                    lexicalAnchors[i] = lexicalAnchor;
                    maxLexicalAnchor = std::max(maxLexicalAnchor, lexicalAnchor);
                    graphCommunitySignalMass += communitySignal;

                    // Composite graph relevance signal (per-profile weights).
                    const float rawSignal =
                        std::clamp((entitySignal * workingConfig.graphEntitySignalWeight +
                                    structuralSignal * workingConfig.graphStructuralSignalWeight +
                                    queryCoverage * workingConfig.graphCoverageSignalWeight +
                                    pathSupport * workingConfig.graphPathSignalWeight) *
                                           baseSignalWeight +
                                       communitySignal * communityWeight,
                                   0.0f, 1.0f);
                    rawSignals[i] = rawSignal;
                    maxRawSignal = std::max(maxRawSignal, rawSignal);
                    if (rawSignal > 0.0f) {
                        outcome.graphPositiveSignalCandidates++;
                    }
                    if (topSignalIndex >= rerankWindow || rawSignal > rawSignals[topSignalIndex]) {
                        topSignalIndex = i;
                    }
                }
                outcome.graphMaxSignal = maxRawSignal;

                for (std::size_t i = 0; i < rerankWindow; ++i) {
                    const auto& candidateId = candidateIds[i];
                    auto scoreIt = graphScores.find(candidateId);
                    if (scoreIt == graphScores.end()) {
                        continue;
                    }

                    const float signal = rawSignals[i];
                    if (signal < minSignal) {
                        continue;
                    }

                    const float normalizedSignal =
                        maxRawSignal > 0.0f ? signal / maxRawSignal : 0.0f;
                    const float effectiveSignal =
                        std::clamp(signal * 0.6f + normalizedSignal * 0.4f, 0.0f, 1.0f);
                    const float lexicalAnchorRatio =
                        maxLexicalAnchor > 0.0f ? lexicalAnchors[i] / maxLexicalAnchor : 0.0f;
                    const float corrobFloor = workingConfig.graphCorroborationFloor;
                    const float corroboration =
                        std::clamp(corrobFloor + (1.0f - corrobFloor) * std::max(lexicalAnchorRatio,
                                                                                 queryCoverages[i]),
                                   0.0f, 1.0f);
                    const float rankPrior = 1.0f / std::sqrt(1.0f + static_cast<float>(i));
                    const float guardedSignal =
                        std::clamp(effectiveSignal * corroboration * rankPrior, 0.0f, 1.0f);

                    const float boost = std::min(maxBoost, rerankWeight * guardedSignal);
                    if (boost <= 0.0f) {
                        continue;
                    }

                    results[i].score *= (1.0 + static_cast<double>(boost));
                    results[i].kgScore = results[i].kgScore.value_or(0.0) + boost;
                    boosted = true;
                    outcome.graphBoostedDocs++;
                    if (communityWeight > 0.0f && i < communitySupport.size() &&
                        communitySupport[i] > 0.0f) {
                        graphCommunityBoostedDocs++;
                    }
                }

                if (!boosted && workingConfig.graphFallbackToTopSignal &&
                    topSignalIndex < rerankWindow && rawSignals[topSignalIndex] > 0.0f) {
                    const float fallbackBoost =
                        std::min(maxBoost * 0.5f, rerankWeight * rawSignals[topSignalIndex]);
                    if (fallbackBoost > 0.0f) {
                        results[topSignalIndex].score *= (1.0 + static_cast<double>(fallbackBoost));
                        results[topSignalIndex].kgScore =
                            results[topSignalIndex].kgScore.value_or(0.0) + fallbackBoost;
                        boosted = true;
                        outcome.graphBoostedDocs++;
                    }
                }

                if (boosted) {
                    std::sort(results.begin(), results.end(),
                              [](const SearchResult& a, const SearchResult& b) {
                                  return a.score > b.score;
                              });
                    outcome.graphRerankApplied = true;
                    outcome.graphRerankStatus = RerankSubstageStatus::Applied;
                } else {
                    outcome.graphRerankStatus = RerankSubstageStatus::Skipped;
                    outcome.graphRerankSkipReason = "no_positive_graph_signal";
                }

                if (request.stageTraceEnabled) {
                    json graphExplainJson = json::array();
                    for (std::size_t i = 0; i < std::min(graphExplanations.size(), rerankWindow);
                         ++i) {
                        const auto& expl = graphExplanations[i];
                        const float communitySignal =
                            i < communitySupport.size()
                                ? std::clamp(communitySupport[i], 0.0f, 1.0f)
                                : 0.0f;
                        graphExplainJson.push_back({
                            {"doc_id", expl.id},
                            {"components", expl.components},
                            {"community_signal", communitySignal},
                            {"reasons", expl.reasons},
                        });
                    }
                    outcome.graphTraceJsonRecorded = true;
                    outcome.graphExplanationsJson = graphExplainJson.dump();
                    outcome.graphDocProbeJson =
                        buildGraphDocProbeJson(request.kgStore, results, rerankWindow).dump();
                }

                outcome.graphCommunityStatsRecorded = true;
                outcome.graphCommunitySourceUsed = graphCommunitySourceUsed;
                outcome.graphCommunitySupportedDocs = graphCommunitySupportedDocs;
                outcome.graphCommunityEdges = graphCommunityEdges;
                outcome.graphLargestCommunity = graphLargestCommunity;
                outcome.graphCommunitySignalMass = graphCommunitySignalMass;
                outcome.graphCommunityBoostedDocs = graphCommunityBoostedDocs;
                outcome.graphCommunityWeight = communityWeight;
            } else {
                outcome.graphRerankStatus = RerankSubstageStatus::Failed;
                outcome.graphRerankErrorMessage = graphScoresResult.error().message;
                spdlog::debug("[graph_rerank] KG scoring failed: {}",
                              graphScoresResult.error().message);
            }
        }

        // Lexical-anchor protection guard driven by `graphlessPostFusionSnapshot` returned from
        // the fusion stage (empty when stageTraceEnabled is false, preserving exact ranking
        // behavior).
        if (outcome.graphRerankApplied && request.graphlessPostFusionSnapshot != nullptr &&
            !request.graphlessPostFusionSnapshot->empty()) {
            const auto& graphlessPostFusionSnapshot = *request.graphlessPostFusionSnapshot;
            const std::size_t guardWindow =
                std::min(results.size(), std::min(graphlessPostFusionSnapshot.size(),
                                                  workingConfig.graphRerankTopN));
            if (guardWindow > 0) {
                const auto lexicalAnchorScore = [](const SearchResult& r) {
                    return r.keywordScore.value_or(0.0) + r.graphTextScore.value_or(0.0) +
                           r.pathScore.value_or(0.0) + r.tagScore.value_or(0.0);
                };

                std::vector<std::string> protectedIds;
                protectedIds.reserve(guardWindow);
                std::unordered_map<std::string, SearchResult> graphlessById;
                graphlessById.reserve(guardWindow);
                for (std::size_t i = 0; i < guardWindow; ++i) {
                    const auto docId =
                        documentIdForTrace(graphlessPostFusionSnapshot[i].document.filePath,
                                           graphlessPostFusionSnapshot[i].document.sha256Hash);
                    if (docId.empty() ||
                        lexicalAnchorScore(graphlessPostFusionSnapshot[i]) <= 0.0) {
                        continue;
                    }
                    protectedIds.push_back(docId);
                    graphlessById.emplace(docId, graphlessPostFusionSnapshot[i]);
                }

                if (!protectedIds.empty()) {
                    const auto actualTopIds = collectRankedResultDocIds(results, guardWindow);
                    std::unordered_set<std::string> protectedSet(protectedIds.begin(),
                                                                 protectedIds.end());
                    std::unordered_set<std::string> actualTopSet(actualTopIds.begin(),
                                                                 actualTopIds.end());

                    std::vector<std::string> displacedProtectedIds;
                    displacedProtectedIds.reserve(protectedIds.size());
                    for (const auto& docId : protectedIds) {
                        if (!actualTopSet.contains(docId)) {
                            displacedProtectedIds.push_back(docId);
                        }
                    }

                    std::size_t displacedCursor = 0;
                    for (std::size_t i = 0;
                         i < guardWindow && displacedCursor < displacedProtectedIds.size(); ++i) {
                        const auto actualId = documentIdForTrace(results[i].document.filePath,
                                                                 results[i].document.sha256Hash);
                        if (protectedSet.contains(actualId)) {
                            continue;
                        }

                        auto restoreIt =
                            graphlessById.find(displacedProtectedIds[displacedCursor++]);
                        if (restoreIt == graphlessById.end()) {
                            continue;
                        }
                        results[i] = restoreIt->second;
                        ++outcome.graphRerankGuardReplacementCount;
                    }
                }
            }
        }

        const auto graphRerankEnd = std::chrono::steady_clock::now();
        outcome.graphRerankTimeMicros =
            std::chrono::duration_cast<std::chrono::microseconds>(graphRerankEnd - graphRerankStart)
                .count();
    }

    if (request.stageTraceEnabled) {
        outcome.postGraphSnapshot = results;
    }

    // When SimeonText actually contributed to Stage-1 fusion, running lexical_rerank via
    // SimeonLexicalBackend without an active static-embedding table double-counts SimeonText at
    // 50% z-score weight and overrides FTS5/vector fusion consensus. Skip redundant Simeon
    // self-rerank unless static embeddings or explicit lexical-rerank settings are active.
    static const SearchEngineConfig kDefaultRerankCfg{};
    const bool wantStaticSemantic = request.staticEmbedding && workingConfig.staticRerankDepth > 0;
    const bool explicitLexicalRerankConfig =
        workingConfig.lexicalRerankDepthOverride.has_value() ||
        workingConfig.lexicalRerankWeightOverride.has_value() ||
        workingConfig.lexicalRerankDepth != kDefaultRerankCfg.lexicalRerankDepth ||
        workingConfig.lexicalRerankWeight != kDefaultRerankCfg.lexicalRerankWeight;
    const bool skipRedundantSimeonLexicalRerank =
        request.simeonLexicalFused && request.simeonLexical && request.simeonLexical->ready() &&
        !wantStaticSemantic && !explicitLexicalRerankConfig;

    if (workingConfig.lexicalRerankDepth > 0 && request.metadataRepo && !results.empty()) {
        if (skipRedundantSimeonLexicalRerank) {
            outcome.lexicalRerankRan = true;
            outcome.lexicalRerankApplied = false;
            outcome.lexicalRerankOutcome.status = LexicalRerankOutcome::Status::Skipped;
            outcome.lexicalRerankOutcome.skipReason = "redundant_simeon_lexical";
        } else {
            YAMS_ZONE_SCOPED_N("search::lexical_rerank");
            const auto lexicalStart = std::chrono::steady_clock::now();
            auto repo = request.metadataRepo;
            SemanticScorerFn semanticScorer;
            if (auto table = request.staticEmbedding) {
                semanticScorer = [repo, table](const std::string& q,
                                               const std::vector<std::string>& hashes)
                    -> Result<std::unordered_map<std::string, double>> {
                    return staticEmbeddingScores(*table, *repo, q, hashes);
                };
            }
            auto* simeonLex = request.simeonLexical;
            auto lexical = applyLexicalDeepRerank(
                results, request.query, workingConfig,
                [repo, simeonLex, &query = request.query, &results,
                 arm = workingConfig.simeonBanditArm](const std::vector<std::string>& terms,
                                                      const std::vector<std::string>& hashes)
                    -> Result<std::unordered_map<std::string, double>> {
                    // Prefer the in-RAM Simeon lexical index (reusing the cached query score vector
                    // from queryFullTextPipeline) to avoid SQLite FTS5's full posting-list scan in
                    // bm25ForDocuments. Fall back to FTS5 if Simeon is unavailable or any doc id is
                    // unpopulated.
                    if (simeonLex && simeonLex->ready() && !hashes.empty()) {
                        std::vector<std::int64_t> docIds(hashes.size(), 0);
                        std::vector<std::string> missingHashes;
                        std::vector<std::size_t> missingIndices;
                        for (std::size_t i = 0; i < hashes.size(); ++i) {
                            if (i < results.size() && results[i].document.sha256Hash == hashes[i] &&
                                results[i].document.id > 0) {
                                docIds[i] = results[i].document.id;
                            } else {
                                missingHashes.push_back(hashes[i]);
                                missingIndices.push_back(i);
                            }
                        }
                        if (!missingHashes.empty()) {
                            auto resolved = repo->batchGetDocumentsByHash(missingHashes);
                            if (resolved) {
                                const auto& docMap = resolved.value();
                                for (std::size_t m = 0; m < missingHashes.size(); ++m) {
                                    if (auto it = docMap.find(missingHashes[m]);
                                        it != docMap.end() && it->second.id > 0) {
                                        const std::size_t idx = missingIndices[m];
                                        docIds[idx] = it->second.id;
                                        // Intentional in-place backfill: caches resolved metadata
                                        // IDs on `results[idx]` for subsequent stages (e.g.,
                                        // cross-rerank preview fetch) without an extra hash lookup.
                                        if (idx < results.size() &&
                                            results[idx].document.sha256Hash == missingHashes[m]) {
                                            results[idx].document.id = it->second.id;
                                        }
                                    }
                                }
                            }
                        }
                        const bool allResolved = std::all_of(
                            docIds.begin(), docIds.end(), [](std::int64_t id) { return id > 0; });
                        if (allResolved) {
                            SimeonLexicalBackend::QuerySession session(*simeonLex, query, arm);
                            auto scored = session.score(docIds);
                            if (scored && scored.value().scores.size() == docIds.size()) {
                                std::unordered_map<std::string, double> out;
                                out.reserve(docIds.size());
                                for (std::size_t i = 0; i < docIds.size(); ++i) {
                                    if (scored.value().scores[i] > 0.0f) {
                                        out.emplace(hashes[i],
                                                    static_cast<double>(scored.value().scores[i]));
                                    }
                                }
                                return out;
                            }
                        }
                    }
                    return repo->bm25ForDocuments(terms, hashes);
                },
                semanticScorer);
            outcome.lexicalRerankRan = true;
            outcome.lexicalRerankTimeMicros = std::chrono::duration_cast<std::chrono::microseconds>(
                                                  std::chrono::steady_clock::now() - lexicalStart)
                                                  .count();
            outcome.lexicalRerankApplied =
                (lexical.status == LexicalRerankOutcome::Status::Applied);
            if (lexical.status == LexicalRerankOutcome::Status::Failed) {
                spdlog::debug("[search] lexical rerank failed: {}", lexical.errorMessage);
            }
            outcome.lexicalRerankOutcome = std::move(lexical);
        }
    }

    json rerankWindowTrace = json::array();
    outcome.crossRerankAvailable = static_cast<bool>(request.crossReranker);
    if (request.rerankPlan.crossEnabled) {
        const std::size_t rerankWindow = std::min(request.rerankPlan.crossWindow, results.size());
        outcome.crossRerankRan = true;
        outcome.crossRerankWindow = rerankWindow;
        outcome.crossRerankScoringMode = std::string(request.crossRerankScoringMode);
        outcome.crossRerankSimeonOuterMaxSim =
            (request.crossRerankScoringMode == "simeon_outer_maxsim");

        const auto crossStart = std::chrono::steady_clock::now();
        auto crossOutcome = applyCrossRerank(results, request.query, workingConfig, rerankWindow,
                                             request.crossReranker, request.metadataRepo);
        outcome.crossRerankTimeMicros = std::chrono::duration_cast<std::chrono::microseconds>(
                                            std::chrono::steady_clock::now() - crossStart)
                                            .count();
        outcome.rerankGuardScoreGap = crossOutcome.scoreGap;
        outcome.crossRerankApplied = (crossOutcome.status == CrossRerankOutcome::Status::Applied);

        if (request.stageTraceEnabled) {
            for (const auto& docTrace : crossOutcome.docTraces) {
                rerankWindowTrace.push_back({
                    {"doc_id", documentIdForTrace(docTrace.filePath, docTrace.documentHash)},
                    {"original_score", docTrace.originalScore},
                    {"rerank_score", docTrace.rerankScore},
                    {"rerank_norm", docTrace.rerankNorm},
                    {"final_score", docTrace.finalScore},
                });
            }
        }
        outcome.crossRerankOutcome = std::move(crossOutcome);
    }
    if (request.stageTraceEnabled) {
        outcome.rerankWindowTraceJson = rerankWindowTrace.dump();
    }

    const bool needBoostConcepts = workingConfig.conceptBoostWeight > 0.0F &&
                                   workingConfig.conceptMaxBoost > 0.0F && !results.empty();
    std::vector<std::string> boostConceptTexts;
    if (request.materializeConcepts) {
        boostConceptTexts =
            request.materializeConcepts(workingConfig.waitForConceptExtraction, needBoostConcepts);
    }
    if (needBoostConcepts && !boostConceptTexts.empty()) {
        std::vector<QueryConcept> boostConcepts;
        boostConcepts.reserve(boostConceptTexts.size());
        for (auto& text : boostConceptTexts) {
            QueryConcept conceptItem;
            conceptItem.text = std::move(text);
            boostConcepts.push_back(std::move(conceptItem));
        }
        YAMS_ZONE_SCOPED_N("concepts::boost");
        outcome.conceptBoostApplied = applyConceptBoost(results, boostConcepts, workingConfig);
    }

    return outcome;
}

} // namespace yams::search::detail
