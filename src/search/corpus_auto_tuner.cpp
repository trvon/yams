// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/search/corpus_auto_tuner.h>

#include <algorithm>
#include <cmath>
#include <vector>

namespace yams::search {

CorpusKind CorpusAutoTuner::classify(const storage::CorpusStats& stats) noexcept {
    if (stats.docCount <= 0) {
        return CorpusKind::Mixed;
    }
    if (stats.binaryRatio >= 0.50) {
        return CorpusKind::Media;
    }
    if (stats.isScientific()) {
        return CorpusKind::Scientific;
    }
    if (stats.codeRatio >= 0.60) {
        return CorpusKind::Code;
    }
    if (stats.proseRatio >= 0.60) {
        return CorpusKind::Prose;
    }
    return CorpusKind::Mixed;
}

CorpusSearchProfile CorpusAutoTuner::deriveProfile(const storage::CorpusStats& stats) noexcept {
    CorpusSearchProfile profile;
    profile.kind = classify(stats);

    switch (profile.kind) {
        case CorpusKind::Code:
            profile.proseLexicalWeight = 0.88f;
            profile.codeLexicalWeight = 0.94f;
            profile.simeonLexicalBlend = 0.35f;
            profile.rerankTopK = 20;
            profile.rerankBlend = 0.15f;
            profile.qppAdaptationStrength = 0.15f;
            profile.qppMaxAlphaDelta = 0.08f;
            break;
        case CorpusKind::Scientific:
            profile.proseLexicalWeight = 0.90f;
            profile.codeLexicalWeight = 0.92f;
            profile.simeonLexicalBlend = 0.50f;
            profile.rerankTopK = 30;
            profile.rerankBlend = 0.20f;
            profile.qppAdaptationStrength = 0.18f;
            profile.qppMaxAlphaDelta = 0.10f;
            break;
        case CorpusKind::Prose:
            profile.proseLexicalWeight = 0.78f;
            profile.codeLexicalWeight = 0.90f;
            profile.simeonLexicalBlend = 0.50f;
            profile.rerankTopK = 30;
            profile.rerankBlend = 0.25f;
            profile.qppAdaptationStrength = 0.22f;
            profile.qppMaxAlphaDelta = 0.14f;
            break;
        case CorpusKind::Mixed:
            profile.proseLexicalWeight = 0.84f;
            profile.codeLexicalWeight = 0.92f;
            profile.simeonLexicalBlend = 0.45f;
            profile.rerankTopK = 25;
            profile.rerankBlend = 0.20f;
            profile.qppAdaptationStrength = 0.20f;
            profile.qppMaxAlphaDelta = 0.12f;
            break;
        case CorpusKind::Media:
            profile.proseLexicalWeight = 0.65f;
            profile.codeLexicalWeight = 0.80f;
            profile.simeonLexicalBlend = 0.40f;
            profile.rerankTopK = 0;
            profile.rerankBlend = 0.0f;
            profile.qppAdaptationStrength = 0.20f;
            profile.qppMaxAlphaDelta = 0.15f;
            break;
    }

    // Scale semantic weight smoothly down when embedding coverage is partial (<50%)
    // so unembedded documents are never systematically starved.
    if (stats.docCount > 0 && stats.embeddingCoverage < 0.50) {
        const float coverageScale =
            std::clamp(static_cast<float>(stats.embeddingCoverage / 0.50), 0.0f, 1.0f);
        profile.proseLexicalWeight = 1.0f - (1.0f - profile.proseLexicalWeight) * coverageScale;
        profile.codeLexicalWeight = 1.0f - (1.0f - profile.codeLexicalWeight) * coverageScale;
    }

    return profile;
}

double CorpusAutoTuner::computeQppConfidence(std::span<const double> rawScores,
                                             std::size_t topK) noexcept {
    if (rawScores.empty() || topK == 0) {
        return 0.0;
    }

    std::vector<double> positive;
    positive.reserve(rawScores.size());
    for (double s : rawScores) {
        if (std::isfinite(s) && s > 0.0) {
            positive.push_back(s);
        }
    }
    if (positive.empty()) {
        return 0.0;
    }
    if (positive.size() == 1) {
        return 0.5;
    }

    const std::size_t k = std::min(topK, positive.size());
    std::partial_sort(positive.begin(), positive.begin() + static_cast<std::ptrdiff_t>(k),
                      positive.end(), std::greater<double>{});

    const double top1 = positive[0];
    const double median = positive[k / 2];
    const double margin = (top1 > 0.0) ? std::clamp((top1 - median) / top1, 0.0, 1.0) : 0.0;

    double sum = 0.0;
    for (std::size_t i = 0; i < k; ++i) {
        sum += positive[i];
    }
    const double mean = sum / static_cast<double>(k);
    double varSum = 0.0;
    for (std::size_t i = 0; i < k; ++i) {
        const double diff = positive[i] - mean;
        varSum += diff * diff;
    }
    const double stddev = std::sqrt(varSum / static_cast<double>(k));
    const double nqc = (mean > 0.0) ? std::clamp(stddev / mean, 0.0, 1.0) : 0.0;

    return std::clamp(0.5 * margin + 0.5 * nqc, 0.0, 1.0);
}

double CorpusAutoTuner::adaptAlpha(double priorAlpha, double lexConfidence, double semConfidence,
                                   double strength, double maxDelta) noexcept {
    const double base = std::clamp(priorAlpha, 0.0, 1.0);
    if (!std::isfinite(strength) || strength <= 0.0 || !std::isfinite(maxDelta) ||
        maxDelta <= 0.0) {
        return base;
    }
    const double lConf = std::isfinite(lexConfidence) ? std::clamp(lexConfidence, 0.0, 1.0) : 0.0;
    const double sConf = std::isfinite(semConfidence) ? std::clamp(semConfidence, 0.0, 1.0) : 0.0;
    const double delta = std::clamp(strength * (lConf - sConf), -maxDelta, maxDelta);
    const double lo = std::max(0.30, base - maxDelta);
    const double hi = std::min(0.98, base + maxDelta);
    return std::clamp(base + delta, lo, hi);
}

} // namespace yams::search
