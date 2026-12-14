// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/storage/corpus_stats.h>

#include <cstddef>
#include <span>

namespace yams::search {

/// Coarse corpus regime inferred from zero-cost cached CorpusStats.
enum class CorpusKind {
    Code,       ///< Source code repositories (high exact identifier / symbol precision).
    Scientific, ///< Technical / scientific prose without hierarchical path/tag structure.
    Prose,      ///< Structured prose corpora (docs, notes, wikis with paths/tags).
    Mixed,      ///< Balanced code + prose corpora.
    Media,      ///< Binary/media-heavy corpora with thin textual metadata.
};

[[nodiscard]] constexpr const char* corpusKindToString(CorpusKind kind) noexcept {
    switch (kind) {
        case CorpusKind::Code:
            return "code";
        case CorpusKind::Scientific:
            return "scientific";
        case CorpusKind::Prose:
            return "prose";
        case CorpusKind::Mixed:
            return "mixed";
        case CorpusKind::Media:
            return "media";
    }
    return "mixed";
}

/// Bounded corpus-adaptive fusion and Stage 3 reranking profile.
struct CorpusSearchProfile {
    CorpusKind kind = CorpusKind::Mixed;
    /// Base convex lexical weight α for prose/mixed queries.
    float proseLexicalWeight = 0.85f;
    /// Base convex lexical weight α for code/path queries.
    float codeLexicalWeight = 0.92f;
    /// Within-lexical convex blend β between FTS5 BM25 (1 - β) and Simeon SAB-smooth (β).
    float simeonLexicalBlend = 0.50f;
    /// Stage 3 rerank candidate depth (0 disables Stage 3).
    std::size_t rerankTopK = 25;
    /// Stage 3 convex blend weight: (1 - rerankBlend) * stage2 + rerankBlend * stage3.
    float rerankBlend = 0.20f;
    /// Training-free post-retrieval QPP α-adaptation gain γ (0 disables dynamic α).
    float qppAdaptationStrength = 0.20f;
    /// Maximum symmetric shift ±maxDelta applied to α_prior by QPP adaptation.
    float qppMaxAlphaDelta = 0.12f;
};

/// Training-free corpus-type and post-retrieval QPP auto-tuner for SearchEngine V2.
/// Grounded in:
/// - Convex min-max fusion (Bruch et al., TOIS 2024)
/// - Unsupervised QPP-guided configuration (Roitman et al., WWW 2024)
/// - Fusion Tax avoidance via per-query lexical/semantic confidence margins (2026)
class CorpusAutoTuner {
public:
    /// Classify a corpus into one of 5 regimes from cached CorpusStats.
    [[nodiscard]] static CorpusKind classify(const storage::CorpusStats& stats) noexcept;

    /// Derive bounded fusion and Stage 3 reranking priors for the corpus, scaling
    /// vector latitude down smoothly when embeddingCoverage < 0.50.
    [[nodiscard]] static CorpusSearchProfile
    deriveProfile(const storage::CorpusStats& stats) noexcept;

    /// Training-free post-retrieval QPP confidence in [0, 1] from a leg's top-K positive
    /// raw scores (top-1 vs median margin combined with normalized top-K dispersion / NQC).
    /// High confidence indicates a sharp peak above background noise; low confidence indicates
    /// flat/ambiguous retrieval.
    [[nodiscard]] static double computeQppConfidence(std::span<const double> rawScores,
                                                     std::size_t topK = 10) noexcept;

    /// Adapt α_prior per query based on lexical vs semantic QPP confidence:
    ///   α_eff = clamp(α_prior + strength * (lexConf - semConf),
    ///                 clamp(α_prior - maxDelta, 0.30, 0.98),
    ///                 clamp(α_prior + maxDelta, 0.30, 0.98))
    [[nodiscard]] static double adaptAlpha(double priorAlpha, double lexConfidence,
                                           double semConfidence, double strength,
                                           double maxDelta) noexcept;
};

} // namespace yams::search
