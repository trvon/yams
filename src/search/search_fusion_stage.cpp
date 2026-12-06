// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include "search_fusion_stage.h"

#include <yams/core/assert.hpp>
#include <yams/profiling.h>
#include <yams/search/search_tracing.h>

#include <algorithm>
#include <chrono>
#include <unordered_set>
#include <utility>

namespace yams::search::detail {

PreFusionSignalMap buildPreFusionSignalMap(const std::vector<ComponentResult>& componentResults) {
    PreFusionSignalMap signals;
    signals.reserve(componentResults.size());

    for (const auto& comp : componentResults) {
        const std::string docId = documentIdForTrace(comp.filePath, comp.documentHash);
        if (docId.empty()) {
            continue;
        }

        auto& signal = signals[docId];
        signal.sources.insert(comp.source);
        if (isVectorComponent(comp.source)) {
            signal.hasVector = true;
            signal.maxVectorRaw = std::max(signal.maxVectorRaw,
                                           std::clamp(static_cast<double>(comp.score), 0.0, 1.0));
            signal.bestVectorRank = std::min(signal.bestVectorRank, comp.rank);
        }
        if (isTextAnchoringComponent(comp.source)) {
            signal.hasAnchoring = true;
        }
        if (comp.source == ComponentResult::Source::Text ||
            comp.source == ComponentResult::Source::SimeonText) {
            signal.bestTextRank = std::min(signal.bestTextRank, comp.rank);
        }
    }

    return signals;
}

Result<FusionStageOutcome> runSearchFusionStage(const FusionStageRequest& request) {
    const auto fusionStart = std::chrono::steady_clock::now();

    FusionStageOutcome outcome;
    outcome.preFusionDocIds = collectUniqueComponentDocIds(request.allComponentResults);
    outcome.preFusionSignals = buildPreFusionSignalMap(request.allComponentResults);

    // Fused scores are normalised to the top hit, so a query that matches no indexed term can
    // still return results scored 1.0. Report how many documents a text component matched.
    {
        std::unordered_set<std::string> lexicalDocs;
        for (const auto& comp : request.allComponentResults) {
            if (comp.source == ComponentResult::Source::Text ||
                comp.source == ComponentResult::Source::SimeonText) {
                lexicalDocs.insert(comp.documentHash);
            }
        }
        outcome.lexicalHitCount = lexicalDocs.size();
    }

    // Per-query vectorOnlyThreshold relaxation: when a query produces no
    // anchored/text results at all, lower the threshold so vector-only docs
    // are not needlessly filtered. This helps benchmark corpora (SciFact)
    // where semantic similarity dominates and lexical anchoring is scarce.
    outcome.effectiveVectorOnlyThreshold = request.workingConfig.vectorOnlyThreshold;
    const SearchEngineConfig* effectiveConfig = &request.workingConfig;
    SearchEngineConfig relaxedConfig;
    if (request.workingConfig.vectorOnlyThreshold > 0.50f) {
        bool hasAnyAnchor = false;
        for (const auto& cr : request.allComponentResults) {
            if (isTextAnchoringComponent(cr.source)) {
                hasAnyAnchor = true;
                break;
            }
        }
        if (!hasAnyAnchor && !request.allComponentResults.empty()) {
            relaxedConfig = request.workingConfig;
            relaxedConfig.vectorOnlyThreshold = 0.50f;
            effectiveConfig = &relaxedConfig;
            outcome.effectiveVectorOnlyThreshold = 0.50f;
            outcome.noAnchorThresholdRelaxed = true;
        }
    }

    const auto fuseCandidatePool =
        [&](const std::vector<ComponentResult>& components,
            bool captureEvidenceTrace) -> Result<std::vector<SearchResult>> {
        EvidenceSearchPipeline evidencePipeline;
        auto evidenceResult =
            evidencePipeline.execute(components, request.topologyCandidateEvidence,
                                     *effectiveConfig, effectiveConfig->maxResults);
        if (!evidenceResult) {
            return Error{evidenceResult.error().code, evidenceResult.error().message};
        }
        if (captureEvidenceTrace) {
            outcome.evidenceTrace = evidenceResult.value().trace;
        }
        return std::move(evidenceResult.value().results);
    };

    {
        YAMS_ZONE_SCOPED_N("fusion::candidate_pipeline");
        auto fused = fuseCandidatePool(request.allComponentResults, /*captureEvidenceTrace=*/true);
        if (!fused) {
            return Error{fused.error().code, fused.error().message};
        }
        outcome.results = std::move(fused.value());
    }

    outcome.postFusionResultCount = outcome.results.size();
    YAMS_PLOT("search.post_fusion_results", outcome.postFusionResultCount);

    if (!request.topologyMedoidHashes.empty() && effectiveConfig->topologyMedoidBoost > 0.0f &&
        !outcome.results.empty()) {
        bool needsSort = false;
        std::size_t boostedMedoids = 0;
        const double boost = 1.0 + static_cast<double>(effectiveConfig->topologyMedoidBoost);
        for (auto& result : outcome.results) {
            if (request.topologyMedoidHashes.contains(result.document.sha256Hash)) {
                result.score *= boost;
                needsSort = true;
                ++boostedMedoids;
            }
        }
        if (needsSort) {
            std::stable_sort(outcome.results.begin(), outcome.results.end(),
                             [](const auto& a, const auto& b) { return a.score > b.score; });
        }
        outcome.medoidBoostEvaluated = true;
        outcome.medoidBoostApplied = boostedMedoids > 0;
        outcome.medoidBoostedCount = boostedMedoids;
    }

    outcome.postFusionAllDocIds = collectRankedResultDocIds(outcome.results);
    YAMS_DCHECK(outcome.postFusionAllDocIds.size() == outcome.postFusionResultCount,
                "post-fusion doc ID count must match result count");

    if (request.stageTraceEnabled) {
        outcome.postFusionSnapshot = outcome.results;
        std::vector<ComponentResult> graphlessComponentResults;
        graphlessComponentResults.reserve(request.allComponentResults.size());
        for (const auto& comp : request.allComponentResults) {
            if (comp.source == ComponentResult::Source::GraphText ||
                comp.source == ComponentResult::Source::GraphVector) {
                continue;
            }
            graphlessComponentResults.push_back(comp);
        }
        if (graphlessComponentResults.size() != request.allComponentResults.size()) {
            auto graphlessFused =
                fuseCandidatePool(graphlessComponentResults, /*captureEvidenceTrace=*/false);
            if (!graphlessFused) {
                return Error{graphlessFused.error().code, graphlessFused.error().message};
            }
            outcome.graphlessPostFusionSnapshot = std::move(graphlessFused.value());
        } else {
            outcome.graphlessPostFusionSnapshot = outcome.postFusionSnapshot;
        }
    }

    outcome.fusionTimeMicros = std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - fusionStart)
                                   .count();
    return outcome;
}

} // namespace yams::search::detail
