// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/types.h>
#include <yams/search/corpus_auto_tuner.h>
#include <yams/search/query_router.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/search_models.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

namespace yams::metadata {
class MetadataRepository;
}

namespace yams::vector {
class EmbeddingGenerator;
class VectorDatabase;
} // namespace yams::vector

namespace yams::search {

class SimeonLexicalBackend;

namespace detail {
struct DirectoryPriorIndex;
}

/// Single scored candidate emitted by one retrieval leg (FTS5, Simeon, or dense vector).
struct SearchLegCandidate {
    std::int64_t documentId = 0;
    std::string documentHash;
    metadata::DocumentInfo document;
    std::string snippet;
    /// Positive raw score (higher is better).
    double rawScore = 0.0;
};

/// Result of per-query min-max normalization on a single retrieval leg.
struct NormalizedLegScores {
    std::vector<double> scores;
    double minRaw = 0.0;
    double maxRaw = 0.0;
};

/// Output of Stage 2 convex fusion (candidates + QPP / α diagnostics).
struct SearchFusionOutput {
    std::vector<SearchResult> results;
    double priorAlpha = 0.90;
    double effectiveAlpha = 0.90;
    double lexQppConfidence = 0.0;
    double semQppConfidence = 0.0;
};

/// Per-query min-max normalize positive raw scores to [0, 1].
/// - Empty -> empty.
/// - Flat (max == min): 1.0 when raw > 0, else 0.0.
/// - Non-finite raw scores clamp to 0.0.
[[nodiscard]] NormalizedLegScores
normalizeLegScores(const std::vector<SearchLegCandidate>& candidates);

/// Fuse up to two lexical sub-legs (FTS5 + Simeon) and one dense vector leg via
/// corpus-calibrated + QPP-adaptive convex fusion (Bruch et al., TOIS 2024; Roitman et al.,
/// WWW 2024):
///   lex(d)   = (1 - beta) * norm_fts(d) + beta * norm_simeon(d)   (when both non-empty)
///   score(d) = alpha_eff * lex(d) + (1 - alpha_eff) * norm_sem(d) (when both lex & sem non-empty)
/// Applies SearchParams hard filters, sorts with the bucketed lexical tie-break comparator,
/// and returns the full filtered sorted list (caller slices after optional Stage 3 rerank).
[[nodiscard]] SearchFusionOutput
fuseSearchCandidates(const std::vector<SearchLegCandidate>& ftsCandidates,
                     const std::vector<SearchLegCandidate>& simeonCandidates,
                     const std::vector<SearchLegCandidate>& vectorCandidates, QueryIntent intent,
                     const CorpusSearchProfile& profile, const SearchEngineConfig::V2Config& config,
                     const SearchParams& params,
                     const std::unordered_set<std::string>* allowedHashes = nullptr);

/// Stage 3 top-K rerank blend: min-max normalizes `rerankScores` over the leading
/// `min(rerankTopK, results.size())` items, convex-blends with `rerankBlend`, and re-sorts
/// only that top-K window with the bucketed lexical tie-break comparator.
void applyStage3Rerank(std::vector<SearchResult>& results, std::span<const float> rerankScores,
                       float rerankBlend, bool enableLexicalTieBreak, float lexicalTieBreakEpsilon);

/// Execute the Stage 1 + Stage 2 (+ optional Stage 3) search pipeline.
[[nodiscard]] Result<SearchResponse> executeSearchV2(
    const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
    const std::shared_ptr<vector::VectorDatabase>& vectorDb,
    const std::shared_ptr<vector::EmbeddingGenerator>& embeddingGen,
    SimeonLexicalBackend* simeonLexical,
    const std::function<Result<std::vector<float>>(const std::string&,
                                                   const std::vector<std::string>&)>& crossReranker,
    const std::string& query, const SearchEngineConfig& config, const SearchParams& params,
    const std::shared_ptr<const detail::DirectoryPriorIndex>& directoryPrior = nullptr);

} // namespace yams::search
