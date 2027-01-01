// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/search/search_engine.h>

#include "directory_prior_internal.h"
#include "final_result_order_internal.h"
#include "search_vector_pipeline_internal.h"

#include <spdlog/spdlog.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>
#include <yams/search/corpus_auto_tuner.h>
#include <yams/search/query_router.h>
#include <yams/search/search_execution_context.h>
#include <yams/search/search_tuner.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::search {

namespace {

constexpr int kSnippetPreviewChars = 240;

std::string normalizeExt(std::string_view ext) {
    while (!ext.empty() && ext.front() == '.') {
        ext.remove_prefix(1);
    }
    std::string out;
    out.reserve(ext.size());
    for (unsigned char c : ext) {
        out.push_back(static_cast<char>(std::tolower(c)));
    }
    return out;
}

bool passesHardFilters(const metadata::DocumentInfo& doc, const SearchParams& params) {
    if (params.pathPredicate && !params.pathPredicate(doc.filePath)) {
        return false;
    }
    if (params.extension && !params.extension->empty()) {
        if (normalizeExt(doc.fileExtension) != normalizeExt(*params.extension)) {
            return false;
        }
    }
    if (params.mimeType && !params.mimeType->empty()) {
        if (doc.mimeType != *params.mimeType) {
            return false;
        }
    }
    if (params.modifiedAfter || params.modifiedBefore) {
        const int64_t modSec =
            std::chrono::duration_cast<std::chrono::seconds>(doc.modifiedTime.time_since_epoch())
                .count();
        if (params.modifiedAfter && modSec < *params.modifiedAfter) {
            return false;
        }
        if (params.modifiedBefore && modSec > *params.modifiedBefore) {
            return false;
        }
    }
    return true;
}

std::string trimQuery(std::string_view q) {
    size_t start = 0;
    while (start < q.size() && std::isspace(static_cast<unsigned char>(q[start])) != 0) {
        ++start;
    }
    size_t end = q.size();
    while (end > start && std::isspace(static_cast<unsigned char>(q[end - 1])) != 0) {
        --end;
    }
    return std::string(q.substr(start, end - start));
}

struct FusedEntry {
    metadata::DocumentInfo document;
    std::string snippet;
    std::optional<double> ftsNorm;
    std::optional<double> simeonNorm;
    std::optional<double> vecNorm;
};

template <typename CandidateVec>
void ingestLeg(CandidateVec& candidates, const NormalizedLegScores& norm,
               std::unordered_map<std::string, FusedEntry>& entries,
               std::optional<double> FusedEntry::* field) {
    constexpr bool kCanMove = !std::is_const_v<CandidateVec>;
    for (size_t i = 0; i < candidates.size(); ++i) {
        auto& c = candidates[i];
        const std::string& key = !c.documentHash.empty() ? c.documentHash : c.document.sha256Hash;
        if (key.empty()) {
            continue;
        }
        auto& entry = entries[key];
        if (entry.document.sha256Hash.empty()) {
            if constexpr (kCanMove) {
                entry.document = std::move(c.document);
            } else {
                entry.document = c.document;
            }
            if (entry.document.sha256Hash.empty()) {
                entry.document.sha256Hash = c.documentHash;
            }
            if (entry.document.id == 0) {
                entry.document.id = c.documentId;
            }
        }
        if (entry.snippet.empty() && !c.snippet.empty()) {
            if constexpr (kCanMove) {
                entry.snippet = std::move(c.snippet);
            } else {
                entry.snippet = c.snippet;
            }
        }
        const double score = norm.scores[i];
        auto& slot = entry.*field;
        if (!slot.has_value() || score > *slot) {
            slot = score;
        }
    }
}

std::vector<double> extractRawScores(const std::vector<SearchLegCandidate>& candidates) {
    std::vector<double> out;
    out.reserve(candidates.size());
    for (const auto& c : candidates) {
        out.push_back(c.rawScore);
    }
    return out;
}

std::string formatFloat3(double v) {
    char buf[32];
    int n = std::snprintf(buf, sizeof(buf), "%.3f", v);
    if (n > 0) {
        return std::string(buf, static_cast<size_t>(std::min<int>(n, sizeof(buf) - 1)));
    }
    return "0.000";
}

void populateExtensionFacet(SearchResponse& response) {
    if (response.results.empty()) {
        return;
    }
    std::unordered_map<std::string_view, size_t> extCounts;
    for (const auto& r : response.results) {
        std::string_view path = r.document.filePath;
        const auto pos = path.rfind('.');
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

} // namespace

NormalizedLegScores normalizeLegScores(const std::vector<SearchLegCandidate>& candidates) {
    NormalizedLegScores out;
    if (candidates.empty()) {
        return out;
    }

    out.scores.resize(candidates.size(), 0.0);
    double minVal = std::numeric_limits<double>::infinity();
    double maxVal = -std::numeric_limits<double>::infinity();

    for (size_t i = 0; i < candidates.size(); ++i) {
        const double raw = candidates[i].rawScore;
        const double s = (std::isfinite(raw) && raw > 0.0) ? raw : 0.0;
        out.scores[i] = s;
        minVal = std::min(minVal, s);
        maxVal = std::max(maxVal, s);
    }

    out.minRaw = minVal;
    out.maxRaw = maxVal;

    const double span = maxVal - minVal;
    if (span > 0.0) {
        for (double& score : out.scores) {
            score = std::clamp((score - minVal) / span, 0.0, 1.0);
        }
    } else {
        for (double& score : out.scores) {
            score = score > 0.0 ? 1.0 : 0.0;
        }
    }
    return out;
}

template <typename CandidateVec>
SearchFusionOutput
fuseSearchCandidatesImpl(CandidateVec& ftsCandidates, CandidateVec& simeonCandidates,
                         CandidateVec& vectorCandidates, QueryIntent intent,
                         const CorpusSearchProfile& profile,
                         const SearchEngineConfig::V2Config& config, const SearchParams& params,
                         const std::unordered_set<std::string>* allowedHashes) {
    SearchFusionOutput output;

    const auto ftsNorm =
        params.semanticOnly ? NormalizedLegScores{} : normalizeLegScores(ftsCandidates);
    const auto simeonNorm =
        params.semanticOnly ? NormalizedLegScores{} : normalizeLegScores(simeonCandidates);
    const auto vecNorm = normalizeLegScores(vectorCandidates);

    const bool hasFts = !params.semanticOnly && !ftsCandidates.empty();
    const bool hasSimeon = !params.semanticOnly && !simeonCandidates.empty();
    const bool hasLex = hasFts || hasSimeon;
    const bool hasVec = !vectorCandidates.empty();

    std::unordered_map<std::string, FusedEntry> entries;
    entries.reserve(ftsCandidates.size() + simeonCandidates.size() + vectorCandidates.size());

    if (hasFts) {
        ingestLeg(ftsCandidates, ftsNorm, entries, &FusedEntry::ftsNorm);
    }
    if (hasSimeon) {
        ingestLeg(simeonCandidates, simeonNorm, entries, &FusedEntry::simeonNorm);
    }
    if (hasVec) {
        ingestLeg(vectorCandidates, vecNorm, entries, &FusedEntry::vecNorm);
    }

    const bool isCodeLike = (intent == QueryIntent::Code || intent == QueryIntent::Path);
    const float proseAlpha = config.proseLexicalWeight.value_or(profile.proseLexicalWeight);
    const float codeAlpha = config.codeLexicalWeight.value_or(profile.codeLexicalWeight);
    const double priorAlpha =
        std::clamp(static_cast<double>(isCodeLike ? codeAlpha : proseAlpha), 0.0, 1.0);
    const double beta = std::clamp(
        static_cast<double>(config.simeonLexicalBlend.value_or(profile.simeonLexicalBlend)), 0.0,
        1.0);

    double lexConf = 0.0;
    double semConf = 0.0;
    double effectiveAlpha = priorAlpha;
    if (!params.semanticOnly && hasLex && hasVec && config.enableQppAlpha &&
        profile.qppAdaptationStrength > 0.0f) {
        // Compute lexical QPP from the primary available lexical leg(s).
        if (hasFts && hasSimeon) {
            const double ftsConf =
                CorpusAutoTuner::computeQppConfidence(extractRawScores(ftsCandidates));
            const double simConf =
                CorpusAutoTuner::computeQppConfidence(extractRawScores(simeonCandidates));
            lexConf = (1.0 - beta) * ftsConf + beta * simConf;
        } else if (hasFts) {
            lexConf = CorpusAutoTuner::computeQppConfidence(extractRawScores(ftsCandidates));
        } else if (hasSimeon) {
            lexConf = CorpusAutoTuner::computeQppConfidence(extractRawScores(simeonCandidates));
        }
        semConf = CorpusAutoTuner::computeQppConfidence(extractRawScores(vectorCandidates));
        effectiveAlpha = CorpusAutoTuner::adaptAlpha(
            priorAlpha, lexConf, semConf, profile.qppAdaptationStrength, profile.qppMaxAlphaDelta);
    }

    output.priorAlpha = priorAlpha;
    output.effectiveAlpha = effectiveAlpha;
    output.lexQppConfidence = lexConf;
    output.semQppConfidence = semConf;

    output.results.reserve(entries.size());
    for (auto& [hash, entry] : entries) {
        if (allowedHashes != nullptr && !allowedHashes->contains(hash)) {
            continue;
        }
        if (!passesHardFilters(entry.document, params)) {
            continue;
        }

        double lexScore = 0.0;
        if (hasFts && hasSimeon) {
            lexScore =
                (1.0 - beta) * entry.ftsNorm.value_or(0.0) + beta * entry.simeonNorm.value_or(0.0);
        } else if (hasFts) {
            lexScore = entry.ftsNorm.value_or(0.0);
        } else if (hasSimeon) {
            lexScore = entry.simeonNorm.value_or(0.0);
        }

        const double semScore = entry.vecNorm.value_or(0.0);
        double finalScore = 0.0;
        if (params.semanticOnly) {
            finalScore = semScore;
        } else if (hasLex && hasVec) {
            finalScore = effectiveAlpha * lexScore + (1.0 - effectiveAlpha) * semScore;
        } else if (hasLex) {
            finalScore = lexScore;
        } else if (hasVec) {
            finalScore = semScore;
        }

        SearchResult r;
        r.document = std::move(entry.document);
        r.snippet = std::move(entry.snippet);
        r.score = finalScore;
        r.keywordScore = entry.ftsNorm;
        r.graphTextScore = entry.simeonNorm;
        r.vectorScore = entry.vecNorm;
        output.results.push_back(std::move(r));
    }

    std::sort(output.results.begin(), output.results.end(),
              [&config](const SearchResult& a, const SearchResult& b) {
                  return detail::finalLexicalAwareLess(a, b, config.enableLexicalTieBreak,
                                                       config.lexicalTieBreakEpsilon);
              });

    return output;
}

SearchFusionOutput fuseSearchCandidates(const std::vector<SearchLegCandidate>& ftsCandidates,
                                        const std::vector<SearchLegCandidate>& simeonCandidates,
                                        const std::vector<SearchLegCandidate>& vectorCandidates,
                                        QueryIntent intent, const CorpusSearchProfile& profile,
                                        const SearchEngineConfig::V2Config& config,
                                        const SearchParams& params,
                                        const std::unordered_set<std::string>* allowedHashes) {
    return fuseSearchCandidatesImpl(ftsCandidates, simeonCandidates, vectorCandidates, intent,
                                    profile, config, params, allowedHashes);
}

void applyStage3Rerank(std::vector<SearchResult>& results, std::span<const float> rerankScores,
                       float rerankBlend, bool enableLexicalTieBreak,
                       float lexicalTieBreakEpsilon) {
    const size_t window = std::min(results.size(), rerankScores.size());
    const double blend = std::clamp(static_cast<double>(rerankBlend), 0.0, 1.0);
    if (window == 0 || blend <= 0.0) {
        return;
    }

    double minVal = std::numeric_limits<double>::infinity();
    double maxVal = -std::numeric_limits<double>::infinity();
    std::vector<double> sanitized(window, 0.0);
    for (size_t i = 0; i < window; ++i) {
        const double raw = static_cast<double>(rerankScores[i]);
        const double s = std::isfinite(raw) ? raw : 0.0;
        sanitized[i] = s;
        minVal = std::min(minVal, s);
        maxVal = std::max(maxVal, s);
    }

    const double span = maxVal - minVal;
    if (span <= 0.0) {
        return;
    }

    for (size_t i = 0; i < window; ++i) {
        const double normStage3 = std::clamp((sanitized[i] - minVal) / span, 0.0, 1.0);
        results[i].score = (1.0 - blend) * results[i].score + blend * normStage3;
    }

    std::sort(results.begin(), results.begin() + static_cast<ptrdiff_t>(window),
              [enableLexicalTieBreak, lexicalTieBreakEpsilon](const SearchResult& a,
                                                              const SearchResult& b) {
                  return detail::finalLexicalAwareLess(a, b, enableLexicalTieBreak,
                                                       lexicalTieBreakEpsilon);
              });
}

Result<SearchResponse> executeSearch(
    const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
    const std::shared_ptr<vector::VectorDatabase>& vectorDb,
    const std::shared_ptr<vector::EmbeddingGenerator>& embeddingGen,
    SimeonLexicalBackend* simeonLexical,
    const std::function<Result<std::vector<float>>(const std::string&,
                                                   const std::vector<std::string>&)>& crossReranker,
    const std::string& query, const SearchEngineConfig& config, const SearchParams& params,
    const std::shared_ptr<const detail::DirectoryPriorIndex>& directoryPrior) {
    const auto startTime = std::chrono::steady_clock::now();
    SearchResponse response;
    response.debugStats["pipeline_name"] = "v2";

    const std::string trimmed = trimQuery(query);
    if (trimmed.empty()) {
        return response;
    }

    const auto& cfg = config.v2;

    // Derive corpus-adaptive profile from cached CorpusStats (O(1) read, 60s TTL).
    CorpusSearchProfile profile;
    int64_t corpusTotalDocs = 0;
    if (metadataRepo && (cfg.autoTuneFromCorpus ||
                         (!params.tags.empty() && config.enableSelectiveFilterPushdown))) {
        if (auto statsRes = metadataRepo->getCorpusStats(); statsRes.has_value()) {
            corpusTotalDocs = statsRes.value().docCount;
            if (cfg.autoTuneFromCorpus) {
                profile = CorpusAutoTuner::deriveProfile(statsRes.value());
            }
        }
    }

    const auto intentMatch = IntentRouteFamily::classify(trimmed, {});
    const QueryIntent intent = intentMatch ? intentMatch->label : QueryIntent::Mixed;
    const bool isCodeLike = (intent == QueryIntent::Code || intent == QueryIntent::Path);

    // Pre-filter by tags when requested so direct SearchEngine callers receive filtered results
    // and empty tag intersections short-circuit before running retrieval legs.
    std::optional<std::unordered_set<std::string>> allowedTagHashes;
    std::vector<std::int64_t> allowedTagDocIds;
    if (!params.tags.empty() && metadataRepo) {
        auto taggedRes = metadataRepo->findDocumentsByTags(params.tags, params.matchAllTags);
        if (taggedRes) {
            if (taggedRes.value().empty()) {
                response.executionTimeMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                               std::chrono::steady_clock::now() - startTime)
                                               .count();
                response.debugStats["v2_tag_filter_matched"] = "0";
                return response;
            }
            allowedTagHashes.emplace();
            allowedTagHashes->reserve(taggedRes.value().size());
            allowedTagDocIds.reserve(taggedRes.value().size());
            for (const auto& doc : taggedRes.value()) {
                if (!doc.sha256Hash.empty()) {
                    allowedTagHashes->insert(doc.sha256Hash);
                }
                if (doc.id > 0) {
                    allowedTagDocIds.push_back(doc.id);
                }
            }
            response.debugStats["v2_tag_filter_matched"] = std::to_string(allowedTagHashes->size());
        } else {
            spdlog::debug("[search] tag filter lookup failed: {}", taggedRes.error().message);
        }
    }

    const size_t userLimit = params.limit > 0 ? static_cast<size_t>(params.limit)
                                              : std::max<size_t>(1, config.maxResults);
    const size_t offset = params.offset > 0 ? static_cast<size_t>(params.offset) : 0;
    const size_t rerankTopK = cfg.rerankTopK.value_or(profile.rerankTopK);
    const float rerankBlend = cfg.rerankBlend.value_or(profile.rerankBlend);
    const bool hasHardFilter = !params.tags.empty() || static_cast<bool>(params.pathPredicate) ||
                               (params.extension && !params.extension->empty()) ||
                               (params.mimeType && !params.mimeType->empty()) ||
                               params.modifiedAfter.has_value() ||
                               params.modifiedBefore.has_value();
    size_t poolLimit = std::max({cfg.candidateLimit, userLimit + offset, rerankTopK});
    if (hasHardFilter) {
        constexpr size_t kFilteredMinPool = 400;
        constexpr size_t kFilteredMaxPool = 2000;
        poolLimit = std::min(std::max(poolLimit * 4, kFilteredMinPool), kFilteredMaxPool);
    }

    // Selectivity-gated pushdown: on corpora larger than poolLimit where the tag/directory
    // filter is selective (< poolLimit docs), push the allowed IDs into FTS5 and vector ANN so
    // matching documents cannot be buried beneath global top-poolLimit hits. On small corpora or
    // broad filters, keep the zero-overhead post-filter path.
    const bool pushdownTagFilter = config.enableSelectiveFilterPushdown &&
                                   allowedTagHashes.has_value() && !allowedTagDocIds.empty() &&
                                   corpusTotalDocs > static_cast<int64_t>(poolLimit) &&
                                   allowedTagDocIds.size() < poolLimit;
    if (allowedTagHashes.has_value()) {
        response.debugStats["tag_filter_pushdown"] = pushdownTagFilter ? "1" : "0";
    }

    std::unordered_map<std::int64_t, std::pair<metadata::DocumentInfo, std::string>> docCache;
    std::vector<SearchLegCandidate> ftsCandidates;
    std::vector<SearchLegCandidate> simeonCandidates;
    std::vector<SearchLegCandidate> vectorCandidates;

    // Stage 1A-1: FTS5 BM25 leg
    if (!params.semanticOnly && metadataRepo) {
        YAMS_ZONE_SCOPED_N("search::fts5");
        const auto t0 = std::chrono::steady_clock::now();
        const bool useNlOrFallback = !isCodeLike;
        std::optional<std::vector<std::int64_t>> ftsDocFilter;
        if (pushdownTagFilter) {
            ftsDocFilter = allowedTagDocIds;
        }
        auto ftsRes = metadataRepo->searchCandidates(trimmed, static_cast<int>(poolLimit), 0,
                                                     ftsDocFilter, useNlOrFallback);
        response.componentTimingMicros["text"] =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                  t0)
                .count();

        if (ftsRes) {
            ftsCandidates.reserve(ftsRes.value().results.size());
            for (const auto& row : ftsRes.value().results) {
                SearchLegCandidate c;
                c.documentId = row.document.id;
                c.documentHash = row.document.sha256Hash;
                c.document = row.document;
                c.snippet = row.snippet;
                c.rawScore = std::max(0.0, -row.score);
                if (c.documentId > 0) {
                    docCache.try_emplace(c.documentId, c.document, c.snippet);
                }
                ftsCandidates.push_back(std::move(c));
            }
            if (!ftsCandidates.empty()) {
                response.contributingComponents.push_back("text");
            }
        } else {
            spdlog::debug("[search] FTS5 search failed: {}", ftsRes.error().message);
            response.failedComponents.push_back("text");
        }
    }

    // Stage 1A-2: Simeon in-memory lexical leg (zero neural inference)
    if (!params.semanticOnly && cfg.enableSimeonLexical && simeonLexical &&
        simeonLexical->ready() && metadataRepo) {
        YAMS_ZONE_SCOPED_N("search::simeon_lexical");
        const auto t0 = std::chrono::steady_clock::now();
        SimeonLexicalBackend::QuerySession session(*simeonLexical, trimmed);
        auto topDecision = session.searchTop(poolLimit);
        if (topDecision && !topDecision.value().candidates.empty()) {
            const auto& rawTop = topDecision.value().candidates;
            std::vector<std::int64_t> missingIds;
            missingIds.reserve(rawTop.size());
            for (const auto& cand : rawTop) {
                if (cand.document_id > 0 && !docCache.contains(cand.document_id)) {
                    missingIds.push_back(cand.document_id);
                }
            }
            if (!missingIds.empty()) {
                auto hydrated = metadataRepo->batchGetDocumentsWithContentPreviewByIds(
                    missingIds, kSnippetPreviewChars);
                if (hydrated) {
                    for (auto& [id, pair] : hydrated.value()) {
                        docCache.try_emplace(id, std::move(pair.first), std::move(pair.second));
                    }
                }
            }

            simeonCandidates.reserve(rawTop.size());
            for (const auto& cand : rawTop) {
                auto it = docCache.find(cand.document_id);
                if (it == docCache.end()) {
                    continue;
                }
                SearchLegCandidate c;
                c.documentId = cand.document_id;
                c.documentHash = it->second.first.sha256Hash;
                c.document = it->second.first;
                c.snippet = it->second.second;
                c.rawScore = std::max(0.0, static_cast<double>(cand.score));
                simeonCandidates.push_back(std::move(c));
            }
            if (!simeonCandidates.empty()) {
                response.contributingComponents.push_back("simeon_text");
            }
            response.debugStats["simeon_route"] = topDecision.value().recipe_name;
        }
        response.componentTimingMicros["simeon_text"] =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                  t0)
                .count();
    }

    // Stage 1B: Dense vector leg
    const float activeAlphaPrior =
        isCodeLike ? cfg.codeLexicalWeight.value_or(profile.codeLexicalWeight)
                   : cfg.proseLexicalWeight.value_or(profile.proseLexicalWeight);
    const bool runVector = cfg.enableVector && vectorDb && embeddingGen &&
                           (activeAlphaPrior < 1.0f || params.semanticOnly);
    if (runVector) {
        YAMS_ZONE_SCOPED_N("search::vector");
        const auto t0 = std::chrono::steady_clock::now();
        auto embedding = embeddingGen->generateEmbedding(trimmed);
        if (!embedding.empty()) {
            auto vecRes = pushdownTagFilter
                              ? detail::queryVectorIndexPipeline(
                                    metadataRepo, vectorDb, embedding, config, poolLimit,
                                    *allowedTagHashes, vector::CandidateFilterMode::BackendDefault)
                              : detail::queryVectorIndexPipeline(metadataRepo, vectorDb, embedding,
                                                                 config, poolLimit);
            if (vecRes) {
                const auto& comps = vecRes.value();
                std::vector<std::int64_t> missingIds;
                missingIds.reserve(comps.size());
                for (const auto& comp : comps) {
                    if (comp.documentId > 0 && !docCache.contains(comp.documentId)) {
                        missingIds.push_back(comp.documentId);
                    }
                }
                if (!missingIds.empty() && metadataRepo) {
                    auto hydrated = metadataRepo->batchGetDocumentsWithContentPreviewByIds(
                        missingIds, kSnippetPreviewChars);
                    if (hydrated) {
                        for (auto& [id, pair] : hydrated.value()) {
                            docCache.try_emplace(id, std::move(pair.first), std::move(pair.second));
                        }
                    }
                }

                vectorCandidates.reserve(comps.size());
                for (const auto& comp : comps) {
                    SearchLegCandidate c;
                    c.documentId = comp.documentId;
                    c.documentHash = comp.documentHash;
                    c.rawScore = std::max(0.0, static_cast<double>(comp.score));
                    auto it = docCache.find(comp.documentId);
                    if (it != docCache.end()) {
                        c.document = it->second.first;
                        c.snippet = comp.snippet.value_or(it->second.second);
                    } else {
                        c.document.id = comp.documentId;
                        c.document.sha256Hash = comp.documentHash;
                        c.document.filePath = comp.filePath;
                        c.snippet = comp.snippet.value_or("");
                    }
                    vectorCandidates.push_back(std::move(c));
                }
                if (!vectorCandidates.empty()) {
                    response.contributingComponents.push_back("vector");
                }
            } else {
                spdlog::debug("[search] vector search failed: {}", vecRes.error().message);
                response.failedComponents.push_back("vector");
            }
        }
        response.componentTimingMicros["vector"] =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                  t0)
                .count();
    }

    // Stage 2: Corpus-calibrated + QPP-adaptive convex fusion
    const auto tFuse = std::chrono::steady_clock::now();
    auto fused = [&]() {
        YAMS_ZONE_SCOPED_N("search::fusion");
        return fuseSearchCandidatesImpl(ftsCandidates, simeonCandidates, vectorCandidates, intent,
                                        profile, cfg, params,
                                        allowedTagHashes ? &*allowedTagHashes : nullptr);
    }();
    response.componentTimingMicros["fusion"] =
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                              tFuse)
            .count();

    // Directory-structure prior for unscoped searches (auto-gates off on flat corpora).
    bool dirPriorApplied = false;
    size_t dirPriorDirs = 0;
    const double dirPriorWeight =
        std::clamp(static_cast<double>(config.directoryPriorWeight), 0.0, 1.0);
    if (config.enableDirectoryPrior && dirPriorWeight > 0.0 && params.tags.empty() &&
        !params.pathPredicate && fused.results.size() > 1) {
        YAMS_ZONE_SCOPED_N("search::directory_prior");
        const auto tDirPrior = std::chrono::steady_clock::now();
        std::shared_ptr<const detail::DirectoryPriorIndex> activePrior = directoryPrior;
        if (!activePrior && metadataRepo) {
            activePrior = detail::buildDirectoryPriorIndex(*metadataRepo);
        }
        if (activePrior && activePrior->isActive(config.directoryPriorMinDirs)) {
            dirPriorDirs = activePrior->dirs.size();
            const auto queryTokens = detail::DirectoryPriorIndex::tokenize(trimmed);
            const auto matchedDirScores = activePrior->scoreMatchingDirs(queryTokens);
            if (!matchedDirScores.empty()) {
                std::vector<double> dirScores(fused.results.size(), 0.0);
                bool anyMatch = false;
                for (size_t i = 0; i < fused.results.size(); ++i) {
                    const double s = activePrior->scoreDocument(matchedDirScores,
                                                                fused.results[i].document.filePath);
                    if (s > 0.0) {
                        dirScores[i] = s;
                        anyMatch = true;
                    }
                }
                if (anyMatch) {
                    for (size_t i = 0; i < fused.results.size(); ++i) {
                        fused.results[i].score = (1.0 - dirPriorWeight) * fused.results[i].score +
                                                 dirPriorWeight * dirScores[i];
                    }
                    std::sort(fused.results.begin(), fused.results.end(),
                              [&cfg](const SearchResult& a, const SearchResult& b) {
                                  return detail::finalLexicalAwareLess(
                                      a, b, cfg.enableLexicalTieBreak, cfg.lexicalTieBreakEpsilon);
                              });
                    dirPriorApplied = true;
                    response.contributingComponents.push_back("directory_prior");
                }
            }
        }
        response.componentTimingMicros["directory_prior"] =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                  tDirPrior)
                .count();
    }

    // Stage 3: Optional top-K cross-rerank (when an explicit cross-reranker is wired)
    bool stage3Applied = false;
    size_t stage3Window = 0;
    if (crossReranker && rerankTopK > 0 && rerankBlend > 0.0f && fused.results.size() > 1) {
        YAMS_ZONE_SCOPED_N("search::stage3_rerank");
        const size_t window = std::min(rerankTopK, fused.results.size());
        const auto tRerank = std::chrono::steady_clock::now();
        std::vector<std::string> docs;
        docs.reserve(window);
        for (size_t i = 0; i < window; ++i) {
            docs.push_back(fused.results[i].snippet);
        }
        if (auto rr = crossReranker(trimmed, docs); rr && rr.value().size() == window) {
            applyStage3Rerank(fused.results, rr.value(), rerankBlend, cfg.enableLexicalTieBreak,
                              cfg.lexicalTieBreakEpsilon);
            stage3Applied = true;
            stage3Window = window;
            response.contributingComponents.push_back("stage3_cross_rerank");
            response.componentTimingMicros["stage3_rerank"] =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - tRerank)
                    .count();
        }
    }

    // Apply pagination after Stage 3 rerank.
    if (offset >= fused.results.size()) {
        fused.results.clear();
    } else {
        if (offset > 0) {
            fused.results.erase(fused.results.begin(),
                                fused.results.begin() + static_cast<ptrdiff_t>(offset));
        }
        if (fused.results.size() > userLimit) {
            fused.results.resize(userLimit);
        }
    }
    response.results = std::move(fused.results);

    response.executionTimeMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - startTime)
                                   .count();

    response.debugStats["v2_corpus_kind"] = corpusKindToString(profile.kind);
    response.debugStats["v2_intent"] = queryIntentToString(intent);
    response.debugStats["v2_alpha_prior"] = formatFloat3(fused.priorAlpha);
    response.debugStats["v2_alpha_effective"] = formatFloat3(fused.effectiveAlpha);
    response.debugStats["v2_qpp_lex"] = formatFloat3(fused.lexQppConfidence);
    response.debugStats["v2_qpp_sem"] = formatFloat3(fused.semQppConfidence);
    response.debugStats["v2_fts_hits"] = std::to_string(ftsCandidates.size());
    response.debugStats["v2_simeon_hits"] = std::to_string(simeonCandidates.size());
    response.debugStats["v2_vector_hits"] = std::to_string(vectorCandidates.size());
    response.debugStats["v2_stage3_applied"] = stage3Applied ? "1" : "0";
    response.debugStats["v2_stage3_window"] = std::to_string(stage3Window);
    response.debugStats["dir_prior_active"] = dirPriorApplied ? "1" : "0";
    response.debugStats["dir_prior_dirs"] = std::to_string(dirPriorDirs);
    response.debugStats["dir_prior_weight"] = formatFloat3(dirPriorWeight);

    return response;
}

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
          embeddingGen_(std::move(embeddingGen)), kgStore_(std::move(kgStore)), config_(config) {}

    Result<std::vector<SearchResult>> search(const std::string& query, const SearchParams& params) {
        auto response = searchWithResponse(query, params);
        if (!response) {
            return Error{response.error().code, response.error().message};
        }
        return std::move(response.value().results);
    }

    Result<SearchResponse> searchWithResponse(const std::string& query,
                                              const SearchParams& params) {
        YAMS_ZONE_SCOPED_N("search_engine::execute");
        YAMS_FRAME_MARK();

        const auto startTime = std::chrono::steady_clock::now();
        stats_.totalQueries.fetch_add(1, std::memory_order_relaxed);

        const SearchExecutionContext execCtx = currentSearchExecutionContext();
        if (execCtx.cancellationRequested()) {
            stats_.failedQueries.fetch_add(1, std::memory_order_relaxed);
            return Error{ErrorCode::OperationCancelled, "Search request canceled"};
        }

        std::shared_ptr<const detail::DirectoryPriorIndex> dirPrior;
        if (params.tags.empty() && !params.pathPredicate) {
            dirPrior = getOrRefreshDirectoryPrior();
        }

        auto response = executeSearch(metadataRepo_, vectorDb_, embeddingGen_, simeonLexical_.get(),
                                      crossReranker_, query, config_, params, dirPrior);
        if (!response) {
            stats_.failedQueries.fetch_add(1, std::memory_order_relaxed);
            return response;
        }

        populateExtensionFacet(response.value());

        const auto elapsedMicros = static_cast<uint64_t>(
            std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(
                                     std::chrono::steady_clock::now() - startTime)
                                     .count()));
        const uint64_t completed =
            stats_.successfulQueries.fetch_add(1, std::memory_order_relaxed) + 1;
        const uint64_t totalMicros =
            stats_.totalQueryTimeMicros.fetch_add(elapsedMicros, std::memory_order_relaxed) +
            elapsedMicros;
        stats_.avgQueryTimeMicros.store(totalMicros / completed, std::memory_order_relaxed);

        return response;
    }

    void setConfig(const SearchEngineConfig& config) {
        config_ = config;
        if (tuner_) {
            tuner_->seedRuntimeConfig(config_);
        }
    }

    const SearchEngineConfig& getConfig() const { return config_; }

    Result<bool> prewarmTopologyRouting() { return false; }

    void adoptTopologySnapshotCache(const Impl&) {}

    const SearchEngine::Statistics& getStatistics() const { return stats_; }

    void resetStatistics() {
        stats_.totalQueries.store(0, std::memory_order_relaxed);
        stats_.successfulQueries.store(0, std::memory_order_relaxed);
        stats_.failedQueries.store(0, std::memory_order_relaxed);
        stats_.timedOutQueries.store(0, std::memory_order_relaxed);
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

    Result<void> healthCheck() {
        if (!metadataRepo_) {
            return Error{ErrorCode::InvalidState, "Metadata repository not initialized"};
        }
        return {};
    }

    void setExecutor(std::optional<boost::asio::any_io_executor> executor) {
        executor_ = std::move(executor);
    }

    void setConceptExtractor(EntityExtractionFunc extractor) {
        conceptExtractor_ = std::move(extractor);
    }

    void setSearchTuner(std::shared_ptr<SearchTuner> tuner) { tuner_ = std::move(tuner); }

    std::shared_ptr<SearchTuner> getSearchTuner() const { return tuner_; }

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
        if (status.ready && !status.building) {
            status.fragmentGeometryReady = simeonLexical_->fragmentGeometryReady();
            status.docCount = simeonLexical_->doc_count();
            status.conceptCount = simeonLexical_->concept_count();
        }
        return status;
    }

private:
    std::shared_ptr<const detail::DirectoryPriorIndex> getOrRefreshDirectoryPrior() const {
        if (!metadataRepo_ || !config_.enableDirectoryPrior ||
            config_.directoryPriorWeight <= 0.0f) {
            return nullptr;
        }
        const std::uint64_t seq = metadataRepo_->getChangeSequence();
        {
            std::lock_guard<std::mutex> lock(dirPriorMutex_);
            if (dirPriorCache_ && dirPriorCache_->changeSequence == seq) {
                return dirPriorCache_;
            }
        }
        // Build outside dirPriorMutex_ so SQLite reads never block concurrent search threads.
        auto rebuilt = detail::buildDirectoryPriorIndex(*metadataRepo_);
        {
            std::lock_guard<std::mutex> lock(dirPriorMutex_);
            if (!dirPriorCache_ || dirPriorCache_->changeSequence <= rebuilt->changeSequence) {
                dirPriorCache_ = rebuilt;
            }
            return dirPriorCache_;
        }
    }

    std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<vector::VectorDatabase> vectorDb_;
    std::shared_ptr<vector::EmbeddingGenerator> embeddingGen_;
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore_;
    SearchEngineConfig config_;
    mutable SearchEngine::Statistics stats_;
    std::optional<boost::asio::any_io_executor> executor_;
    EntityExtractionFunc conceptExtractor_;
    std::shared_ptr<SearchTuner> tuner_;
    SearchEngine::CrossRerankScorer crossReranker_;
    std::string crossRerankScoringMode_{"unknown"};
    std::shared_ptr<const simeon::StaticEmbedding> staticEmbedding_;
    std::shared_ptr<SimeonLexicalBackend> simeonLexical_;
    mutable std::mutex dirPriorMutex_;
    mutable std::shared_ptr<const detail::DirectoryPriorIndex> dirPriorCache_;
};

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
