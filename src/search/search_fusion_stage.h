// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

// Synchronous candidate fusion stage of SearchEngine::Impl::searchInternal:
// pre-fusion signal extraction, per-query vectorOnlyThreshold relaxation when no text anchor
// exists, EvidenceSearchPipeline execution, topology medoid boost, and optional trace/graphless
// post-fusion snapshots.
// The stage is pure and lock-free: it never mutates workingConfig and has no engine, service,
// bandit, or mutex dependencies.

#pragma once

#include <yams/core/types.h>
#include <yams/search/evidence_search_pipeline.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/search_models.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::search::detail {

struct PreFusionDocSignal {
    bool hasAnchoring{false};
    bool hasVector{false};
    double maxVectorRaw{0.0};
    std::size_t bestVectorRank{std::numeric_limits<std::size_t>::max()};
    std::size_t bestTextRank{std::numeric_limits<std::size_t>::max()};
    std::unordered_set<ComponentResult::Source> sources;
};

using PreFusionSignalMap = std::unordered_map<std::string, PreFusionDocSignal>;

[[nodiscard]] PreFusionSignalMap
buildPreFusionSignalMap(const std::vector<ComponentResult>& componentResults);

struct FusionStageRequest {
    const std::vector<ComponentResult>& allComponentResults;
    const TopologyEvidenceByCandidate& topologyCandidateEvidence;
    const std::unordered_set<std::string>& topologyMedoidHashes;
    const SearchEngineConfig& workingConfig;
    bool stageTraceEnabled{false};
};

struct FusionStageOutcome {
    std::vector<SearchResult> results;
    PreFusionSignalMap preFusionSignals;
    std::vector<std::string> preFusionDocIds;
    std::vector<std::string> postFusionAllDocIds;
    std::size_t postFusionResultCount{0};
    std::size_t lexicalHitCount{0};
    std::vector<SearchResult> postFusionSnapshot;
    std::vector<SearchResult> graphlessPostFusionSnapshot;
    EvidencePipelineTrace evidenceTrace;
    float effectiveVectorOnlyThreshold{0.0f};
    bool noAnchorThresholdRelaxed{false};
    std::int64_t fusionTimeMicros{0};
    bool medoidBoostEvaluated{false};
    bool medoidBoostApplied{false};
    std::size_t medoidBoostedCount{0};
};

/// Execute the synchronous fusion stage without mutating `request.workingConfig`.
[[nodiscard]] Result<FusionStageOutcome> runSearchFusionStage(const FusionStageRequest& request);

} // namespace yams::search::detail
