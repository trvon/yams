// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include "search_fanout_executor.h"

#include "search_component_fanout_internal.h"
#include "search_vector_pipeline_internal.h"
#include <yams/app/services/simd_memmem.hpp>
#include <yams/common/string_utils.h>
#include <yams/core/cpp23_features.hpp>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>
#include <yams/search/concept_resolver.h>
#include <yams/search/lexical_scoring.h>
#include <yams/search/query_expansion.h>
#include <yams/search/query_qualifiers.hpp>
#include <yams/search/query_text_utils.h>
#include <yams/search/search_metric_keys.h>
#include <yams/search/search_topology_stage.h>
#include <yams/topology/topology_baseline.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include <spdlog/spdlog.h>
#include <fmt/format.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <exception>
#include <functional>
#include <string_view>
#include <unordered_map>
#include <utility>

#if YAMS_HAS_FLAT_MAP
#include <flat_map>
#endif

namespace yams::search::detail {

namespace {

namespace compat {
#if YAMS_HAS_FLAT_MAP
template <typename Key, typename Value, typename Compare = std::less<Key>,
          typename KeyContainer = std::vector<Key>, typename MappedContainer = std::vector<Value>>
using flat_map = std::flat_map<Key, Value, Compare, KeyContainer, MappedContainer>;

template <typename Map> inline void reserve_if_needed(Map&, size_t) {
    // std::flat_map doesn't have reserve(), do nothing
}
#else
template <typename Key, typename Value, typename Compare = std::less<Key>>
using flat_map = std::unordered_map<Key, Value>;

template <typename Map> inline void reserve_if_needed(Map& m, size_t n) {
    m.reserve(n);
}
#endif
} // namespace compat

[[nodiscard]] bool
isCancellationRequested(const std::shared_ptr<const std::atomic<bool>>& cancellationSignal,
                        const std::shared_ptr<const std::atomic<bool>>& hostCancellationSignal) {
    return (cancellationSignal && cancellationSignal->load(std::memory_order_acquire)) ||
           (hostCancellationSignal && hostCancellationSignal->load(std::memory_order_acquire));
}

// Wait for a background future, giving up once the request or host is canceled. Returns true when
// the future is ready. Only futures whose tasks own their inputs may be abandoned.
template <typename Future>
bool waitUnlessCanceled(Future& future, std::chrono::milliseconds budget,
                        const std::shared_ptr<const std::atomic<bool>>& cancellationSignal,
                        const std::shared_ptr<const std::atomic<bool>>& hostCancellationSignal) {
    constexpr auto kCancellationPollInterval = std::chrono::milliseconds(5);
    const auto deadline = budget.count() > 0 ? std::chrono::steady_clock::now() + budget
                                             : std::chrono::steady_clock::time_point::max();
    while (future.wait_for(kCancellationPollInterval) != std::future_status::ready) {
        if (isCancellationRequested(cancellationSignal, hostCancellationSignal) ||
            std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
    }
    return true;
}

/// Everything the posted vector work reads and writes besides its request. Captured by shared_ptr,
/// so a completion after `componentTimeout` lands here and not in the search frame, which has
/// moved on (or returned). The frame adopts it only once the component has finished.
struct VectorStageState {
    SearchEngineConfig config;
    bool relaxedRetryEnabled{false};
    RelaxedVectorRetryStats relaxedRetry;
    VectorStageOutcome outcome;
};

/// Everything the posted text leg writes as sidecar telemetry. Captured by shared_ptr so a
/// completion after `componentTimeout` or cancellation never writes into the search frame.
struct TextFanoutState {
    QueryExpansionStats expansionStats;
    std::string simeonRouteRecipe;
};

/// Value-only subset of SearchParams consumed by the metadata leg (excludes callable fields such
/// as `pathPredicate` so posted tasks never capture caller lambdas).
struct MetadataFilterParams {
    std::optional<std::string> mimeType;
    std::optional<std::string> extension;
    std::optional<int64_t> modifiedAfter;
    std::optional<int64_t> modifiedBefore;
};

/// Vector query with the relaxed-threshold retry. `config` and `stats` must outlive the returned
/// callable; the repository and vector database are held by value so the callable does not depend
/// on the engine.
auto makeQueryVectorWithRelaxedRetry(
    std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
    std::shared_ptr<vector::VectorDatabase> vectorDb, const SearchEngineConfig& config,
    bool relaxedRetryEnabled, RelaxedVectorRetryStats& stats) {
    return
        [metadataRepo = std::move(metadataRepo), vectorDb = std::move(vectorDb), &config,
         relaxedRetryEnabled, &stats](const std::vector<float>& embedding, size_t limit,
                                      const std::unordered_set<std::string>* candidates = nullptr,
                                      vector::VectorSearchDiagnostics* diagnostics = nullptr,
                                      vector::CandidateFilterMode candidateFilterMode =
                                          vector::CandidateFilterMode::BackendDefault)
            -> Result<std::vector<ComponentResult>> {
            const auto runVectorQuery = [&](const SearchEngineConfig& queryConfig) {
                vector::VectorSearchDiagnostics sample;
                sample.collectVisitedDocumentHashes =
                    diagnostics != nullptr && diagnostics->collectVisitedDocumentHashes;
                auto result =
                    candidates != nullptr
                        ? queryVectorIndexPipeline(metadataRepo, vectorDb, embedding, queryConfig,
                                                   limit, *candidates, candidateFilterMode, &sample)
                        : queryVectorIndexPipeline(metadataRepo, vectorDb, embedding, queryConfig,
                                                   limit, &sample);
                if (diagnostics != nullptr) {
                    mergeVectorSearchDiagnostics(*diagnostics, sample);
                }
                return result;
            };

            auto primary = runVectorQuery(config);
            if (primary) {
                stats.primaryHitCount = static_cast<int>(primary.value().size());
            }
            if (!relaxedRetryEnabled || !primary || !primary.value().empty()) {
                return primary;
            }

            SearchEngineConfig relaxedConfig = config;
            const float relaxedThreshold = std::min(config.similarityThreshold, 0.20f);
            if (!(relaxedThreshold + 1e-6f < config.similarityThreshold)) {
                return primary;
            }

            stats.attempted = true;
            relaxedConfig.similarityThreshold = relaxedThreshold;
            auto retried = runVectorQuery(relaxedConfig);
            if (retried && !retried.value().empty()) {
                stats.applied = true;
                stats.retryThresholdMilli =
                    static_cast<int>(std::lround(static_cast<double>(relaxedThreshold) * 1000.0));
                spdlog::debug(
                    "Vector search retry: relaxed threshold {:.3f} -> {:.3f} yielded {} results",
                    config.similarityThreshold, relaxedThreshold, retried.value().size());
                return retried;
            }

            return primary;
        };
}

std::vector<std::string>
resolveDocumentIdsForTrace(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                           const std::vector<std::string>& documentHashes) {
    if (!metadataRepo || documentHashes.empty()) {
        return {};
    }

    auto documents = metadataRepo->batchGetDocumentsByHash(documentHashes);
    if (!documents) {
        return {};
    }

    std::vector<std::string> documentIds;
    documentIds.reserve(documentHashes.size());
    for (const auto& hash : documentHashes) {
        const auto it = documents.value().find(hash);
        if (it == documents.value().end()) {
            continue;
        }
        documentIds.push_back(documentIdForTrace(it->second.filePath, hash));
    }
    std::ranges::sort(documentIds);
    return documentIds;
}

std::vector<GraphExpansionSeedDoc>
collectGraphSeedDocs(const std::vector<ComponentResult>& componentResults, size_t maxDocs) {
    struct SeedAccumulator {
        std::string documentHash;
        std::string filePath;
        float score = 0.0f;
    };

    std::unordered_map<std::string, SeedAccumulator> bestByDoc;
    bestByDoc.reserve(componentResults.size());
    for (const auto& comp : componentResults) {
        const std::string docKey = documentIdForTrace(comp.filePath, comp.documentHash);
        if (docKey.empty()) {
            continue;
        }

        float sourceBoost = 1.0f;
        switch (comp.source) {
            case ComponentResult::Source::Text:
            case ComponentResult::Source::SimeonText:
            case ComponentResult::Source::GraphText:
            case ComponentResult::Source::Vector:
            case ComponentResult::Source::GraphVector:
            case ComponentResult::Source::EntityVector:
            case ComponentResult::Source::KnowledgeGraph:
                sourceBoost = 1.0f;
                break;
            case ComponentResult::Source::PathTree:
                sourceBoost = 0.70f;
                break;
            case ComponentResult::Source::Tag:
            case ComponentResult::Source::Metadata:
                sourceBoost = 0.60f;
                break;
            case ComponentResult::Source::Unknown:
                sourceBoost = 0.50f;
                break;
        }
        const float weightedScore = comp.score * sourceBoost;

        auto it = bestByDoc.find(docKey);
        if (it == bestByDoc.end() || weightedScore > it->second.score) {
            bestByDoc[docKey] = SeedAccumulator{comp.documentHash, comp.filePath, weightedScore};
        }
    }

    std::vector<GraphExpansionSeedDoc> docs;
    docs.reserve(bestByDoc.size());
    for (const auto& [_, seed] : bestByDoc) {
        docs.push_back({seed.documentHash, seed.filePath, seed.score});
    }
    std::stable_sort(docs.begin(), docs.end(),
                     [](const auto& a, const auto& b) { return a.score > b.score; });
    if (docs.size() > maxDocs) {
        docs.resize(maxDocs);
    }
    return docs;
}

// ── Path-seed helpers (merged from CorpusAdapter) ────────────────────────

bool looksStructured(std::string_view query) {
    return query.find('=') != std::string_view::npos || query.find('/') != std::string_view::npos ||
           query.find('\\') != std::string_view::npos ||
           query.find('.') != std::string_view::npos || query.find('#') != std::string_view::npos;
}

bool isWordChar(unsigned char ch) noexcept {
    return std::isalnum(ch) || ch == '_' || ch == '-' || ch == '.' || ch == '/' || ch == '\\' ||
           ch == '#';
}

const std::unordered_set<std::string_view>& englishStopwords() {
    static const std::unordered_set<std::string_view> kStopwords = {
        "a",    "an",   "and", "are",  "as",    "at",    "be",     "by",    "can", "could", "do",
        "does", "did",  "for", "from", "has",   "have",  "how",    "i",     "in",  "into",  "is",
        "it",   "lets", "of",  "on",   "or",    "our",   "should", "that",  "the", "their", "this",
        "to",   "us",   "we",  "what", "where", "which", "with",   "would", "you", "your"};
    return kStopwords;
}

bool isStopword(std::string_view token) {
    return englishStopwords().contains(token);
}

std::vector<std::string> tokenizeQueryTerms(std::string_view query) {
    std::vector<std::string> terms;
    std::size_t pos = 0;
    while (pos < query.size()) {
        while (pos < query.size() && !isWordChar(static_cast<unsigned char>(query[pos]))) {
            ++pos;
        }
        const std::size_t start = pos;
        while (pos < query.size() && isWordChar(static_cast<unsigned char>(query[pos]))) {
            ++pos;
        }
        if (pos > start) {
            std::string term = yams::common::asciiToLowerCopy(query.substr(start, pos - start));
            while (!term.empty() &&
                   (term.front() == '.' || term.front() == '-' || term.front() == '#')) {
                term.erase(term.begin());
            }
            while (!term.empty() &&
                   (term.back() == '.' || term.back() == '-' || term.back() == '#')) {
                term.pop_back();
            }
            if (term.size() > 1)
                terms.push_back(std::move(term));
        }
    }
    return terms;
}

struct PathQuerySeed {
    std::string text;
    std::string kind;
    float weight{1.0f};
};

void addUniquePathSeed(std::vector<PathQuerySeed>& seeds, std::unordered_set<std::string>& seen,
                       std::string text, std::string kind, float weight) {
    text = yams::common::trimCopy(text);
    if (text.size() < 2)
        return;
    std::string key = yams::common::asciiToLowerCopy(text);
    if (!seen.insert(key).second)
        return;
    seeds.push_back(PathQuerySeed{std::move(text), std::move(kind), weight});
}

std::vector<PathQuerySeed> buildPathSeedsFromQuery(std::string_view query,
                                                   std::size_t maxSeeds = 8) {
    std::vector<PathQuerySeed> seeds;
    std::unordered_set<std::string> seen;
    seeds.reserve(maxSeeds);

    const std::string whole = yams::common::trimCopy(query);
    if ((looksStructured(query) || query.size() <= 64) && !whole.empty()) {
        addUniquePathSeed(seeds, seen, whole, "whole_query", looksStructured(query) ? 1.0f : 0.82f);
    }

    for (const auto& term : tokenizeQueryTerms(query)) {
        if (seeds.size() >= maxSeeds)
            break;
        if (term.find('=') != std::string::npos)
            continue;
        const bool pathish =
            term.find('/') != std::string::npos || term.find('\\') != std::string::npos ||
            term.find('.') != std::string::npos || term.find('_') != std::string::npos ||
            term.find('-') != std::string::npos || term.find('#') != std::string::npos;
        if (pathish && term.size() >= 3) {
            addUniquePathSeed(seeds, seen, term, "structured_token", 0.95f);
        }
    }

    std::vector<std::string> contentTerms;
    for (auto& term : tokenizeQueryTerms(query)) {
        if (term.find('=') != std::string::npos || term.size() < 3 || isStopword(term))
            continue;
        std::size_t start = 0;
        for (std::size_t i = 0; i <= term.size(); ++i) {
            if (i == term.size() || term[i] == '/' || term[i] == '\\' || term[i] == '.' ||
                term[i] == '_' || term[i] == '-') {
                if (i > start + 2)
                    contentTerms.push_back(term.substr(start, i - start));
                start = i + 1;
            }
        }
        contentTerms.push_back(std::move(term));
    }

    for (const auto& term : contentTerms) {
        if (seeds.size() >= maxSeeds)
            break;
        addUniquePathSeed(seeds, seen, term, "content_term", 0.70f);
    }

    for (std::size_t i = 0; i < contentTerms.size() && seeds.size() < maxSeeds; ++i) {
        std::string phrase;
        for (std::size_t j = i; j < std::min(contentTerms.size(), i + 3) && seeds.size() < maxSeeds;
             ++j) {
            if (!phrase.empty())
                phrase.push_back(' ');
            phrase += contentTerms[j];
            if (j > i && phrase.size() <= 48) {
                addUniquePathSeed(seeds, seen, phrase, "content_phrase", 0.62f);
            }
        }
    }

    return seeds;
}

// ── End path-seed helpers ────────────────────────────────────────────────

std::string_view::size_type ci_find(std::string_view haystack, std::string_view needle) {
    if (needle.empty()) {
        return 0;
    }
    if (needle.size() > haystack.size()) {
        return std::string_view::npos;
    }

    // Pre-lowercase the needle once, then use SIMD-accelerated CI memmem.
    std::string needleLower(needle);
    std::transform(needleLower.begin(), needleLower.end(), needleLower.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    size_t pos = yams::app::services::simdMemmemCI(haystack.data(), haystack.size(),
                                                   needleLower.data(), needleLower.size());
    return (pos == yams::app::services::kMemmemNpos) ? std::string_view::npos : pos;
}

Result<std::vector<ComponentResult>>
queryPathTree(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
              const std::string& query, size_t limit) {
    std::vector<ComponentResult> results;
    if (!metadataRepo)
        return results;

    const auto pathSeeds = buildPathSeedsFromQuery(query);
    std::unordered_map<std::string, ComponentResult> byHash;
    byHash.reserve(limit * 2);

    try {
        for (const auto& seed : pathSeeds) {
            if (byHash.size() >= limit * 2)
                break;

            yams::metadata::DocumentQueryOptions options;
            options.containsFragment = seed.text;
            options.containsUsesFts = true;
            options.limit = static_cast<int>(std::max<std::size_t>(8, limit / 2));
            auto docResults = metadataRepo->queryDocuments(options);
            if (!docResults)
                continue;

            const std::string lowerSeed = yams::common::asciiToLowerCopy(seed.text);
            for (std::size_t rank = 0; rank < docResults.value().size(); ++rank) {
                const auto& doc = docResults.value()[rank];
                if (doc.sha256Hash.empty() && doc.filePath.empty())
                    continue;

                ComponentResult item;
                item.documentHash = doc.sha256Hash;
                item.filePath = doc.filePath;
                item.source = ComponentResult::Source::PathTree;
                item.rank = rank;
                item.snippet = doc.filePath;

                const std::string lowerPath = yams::common::asciiToLowerCopy(doc.filePath);
                const auto seedPos = lowerPath.find(lowerSeed);
                float score = 0.48f * seed.weight;
                if (seedPos != std::string::npos && !lowerPath.empty()) {
                    const float position =
                        1.0f - (static_cast<float>(seedPos) / static_cast<float>(lowerPath.size()));
                    const float coverage =
                        static_cast<float>(std::min(lowerSeed.size(), lowerPath.size())) /
                        static_cast<float>(std::max<std::size_t>(1, lowerPath.size()));
                    score = std::clamp(seed.weight * (0.56f + position * 0.18f + coverage * 0.26f),
                                       0.0f, 1.0f);
                }
                item.score = score;
                item.debugInfo["seed"] = seed.text;
                item.debugInfo["seed_kind"] = seed.kind;
                item.debugInfo["path"] = doc.filePath;
                item.debugInfo["path_depth"] = std::to_string(doc.pathDepth);

                const std::string& key = doc.sha256Hash.empty() ? doc.filePath : doc.sha256Hash;
                auto it = byHash.find(key);
                if (it == byHash.end() || item.score > it->second.score) {
                    byHash[key] = std::move(item);
                }
            }
        }

        results.reserve(std::min(limit, byHash.size()));
        for (auto& [_, item] : byHash) {
            results.push_back(std::move(item));
        }
        std::sort(results.begin(), results.end(),
                  [](const ComponentResult& a, const ComponentResult& b) {
                      if (a.score != b.score)
                          return a.score > b.score;
                      return a.rank < b.rank;
                  });
        if (results.size() > limit)
            results.resize(limit);
        for (std::size_t i = 0; i < results.size(); ++i)
            results[i].rank = i;

        spdlog::debug("Path tree query returned {} results for query: {}", results.size(), query);
    } catch (const std::exception& e) {
        spdlog::warn("Path tree query exception: {}", e.what());
    }

    return results;
}

Result<std::vector<ComponentResult>>
queryFullText(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
              const std::shared_ptr<yams::metadata::KnowledgeGraphStore>& kgStore,
              const std::shared_ptr<SimeonLexicalBackend>& simeonLexical, const std::string& query,
              QueryIntent queryIntent, const SearchEngineConfig& config, size_t limit,
              QueryExpansionStats* expansionStats,
              const std::vector<GraphExpansionTerm>* graphExpansionTerms,
              std::string* simeonRouteRecipe) {
    try {
        return queryFullTextPipeline(
            metadataRepo, query, queryIntent, config, limit, expansionStats,
            [&metadataRepo](const std::string& phraseQuery, size_t maxSubPhrases) {
                return generateQuerySubPhrases(metadataRepo, phraseQuery, maxSubPhrases);
            },
            [&metadataRepo](const std::string& clauseQuery, size_t maxClauses) {
                return generateAggressiveFtsFallbackClauses(
                    clauseQuery, maxClauses, lookupQueryTermIdf(metadataRepo, clauseQuery));
            },
            [&kgStore, graphExpansionTerms, &query, &config]() {
                if (graphExpansionTerms != nullptr) {
                    return *graphExpansionTerms;
                }
                return generateGraphExpansionTerms(
                    kgStore, query, {},
                    GraphExpansionConfig{.maxTerms = config.graphExpansionMaxTerms,
                                         .maxSeeds = config.graphExpansionMaxSeeds,
                                         .maxNeighbors = config.graphMaxNeighbors});
            },
            simeonLexical.get(), simeonRouteRecipe);
    } catch (const std::exception& e) {
        spdlog::warn("Full-text query exception: {}", e.what());
        return std::vector<ComponentResult>{};
    }
}

Result<std::vector<ComponentResult>>
queryKnowledgeGraph(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                    const std::shared_ptr<yams::metadata::KnowledgeGraphStore>& kgStore,
                    const std::string& query, size_t limit,
                    const std::vector<QueryConcept>* concepts) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!kgStore || !metadataRepo) {
        return results;
    }

    try {
        std::vector<std::string> queryTerms;
        std::unordered_set<std::string> seenTerms;
        if (concepts != nullptr) {
            for (const auto& queryConcept : *concepts) {
                std::string normalized = normalizeEntityTextForKey(queryConcept.text);
                if (normalized.size() < 3 || !seenTerms.insert(normalized).second) {
                    continue;
                }
                queryTerms.push_back(queryConcept.text);
            }
        }

        // Fall back to token-level alias lookup only when the query was not grounded
        // to any explicit concepts.
        if (queryTerms.empty()) {
            std::vector<std::string> queryTokens = tokenizeKgQuery(query);
            for (const auto& token : queryTokens) {
                if (!seenTerms.insert(token).second) {
                    continue;
                }
                queryTerms.push_back(token);
            }
        }

        if (queryTerms.empty()) {
            return results;
        }

        // Collect aliases from all tokens with score tracking
        std::vector<metadata::AliasResolution> aliases;
        std::unordered_map<int64_t, float> nodeIdToScore; // Track best score per node

        // Limit aliases per token to avoid explosion
        const size_t aliasesPerToken = std::max(size_t(3), limit / queryTerms.size());

        for (const auto& tok : queryTerms) {
            auto aliasResults = kgStore->resolveAliasExact(tok, aliasesPerToken);
            if (!aliasResults || aliasResults.value().empty()) {
                auto labelMatches = kgStore->searchNodesByLabel(tok, aliasesPerToken, 0);
                if (labelMatches && !labelMatches.value().empty()) {
                    for (const auto& node : labelMatches.value()) {
                        const float score = tok.find(' ') != std::string::npos ? 0.90f : 0.75f;
                        auto it = nodeIdToScore.find(node.id);
                        if (it == nodeIdToScore.end()) {
                            metadata::AliasResolution alias;
                            alias.nodeId = node.id;
                            alias.score = score;
                            nodeIdToScore[node.id] = score;
                            aliases.push_back(std::move(alias));
                        } else {
                            it->second = std::min(1.0f, it->second + score * 0.5f);
                        }
                    }
                    continue;
                }

                auto fuzzyResults = kgStore->resolveAliasFuzzy(tok, aliasesPerToken);
                if (fuzzyResults && !fuzzyResults.value().empty()) {
                    for (const auto& alias : fuzzyResults.value()) {
                        const float score = alias.score * 0.8f;
                        auto it = nodeIdToScore.find(alias.nodeId);
                        if (it == nodeIdToScore.end()) {
                            nodeIdToScore[alias.nodeId] = score;
                            aliases.push_back(alias);
                        } else {
                            it->second = std::min(1.0f, it->second + score * 0.5f);
                        }
                    }
                }
                continue;
            }

            for (const auto& alias : aliasResults.value()) {
                const float score = alias.score;
                auto it = nodeIdToScore.find(alias.nodeId);
                if (it == nodeIdToScore.end()) {
                    nodeIdToScore[alias.nodeId] = score;
                    aliases.push_back(alias);
                } else {
                    it->second = std::min(1.0f, it->second + score * 0.5f);
                }
            }
        }

        spdlog::debug("KG: {} terms -> {} unique aliases", queryTerms.size(), aliases.size());
        if (aliases.empty()) {
            return results;
        }

        // Batch fetch all nodes (single DB query instead of N)
        std::vector<std::int64_t> nodeIds;
        nodeIds.reserve(aliases.size());
        for (const auto& alias : aliases) {
            nodeIds.push_back(alias.nodeId);
        }

        auto nodesResult = kgStore->getNodesByIds(nodeIds);
        if (!nodesResult) {
            spdlog::debug("KG batch node fetch failed: {}", nodesResult.error().message);
            return results;
        }

        // Build nodeId -> node map for quick lookup
        compat::flat_map<std::int64_t, size_t> nodeIndexMap;
        compat::reserve_if_needed(nodeIndexMap, nodesResult.value().size());
        for (size_t idx = 0; idx < nodesResult.value().size(); ++idx) {
            nodeIndexMap[nodesResult.value()[idx].id] = idx;
        }

        // Collect search terms and build term -> alias info mapping
        // This allows us to do a single batch FTS5 query instead of N queries
        const size_t maxAliasesToProcess = std::min(aliases.size(), limit);
        std::vector<std::string> searchTerms;
        searchTerms.reserve(maxAliasesToProcess);

        // Map: searchTerm -> (aliasIndex, nodeIndex) for score attribution
        std::unordered_map<std::string, std::vector<std::pair<size_t, size_t>>> termToAliasInfo;

        for (size_t i = 0; i < maxAliasesToProcess; ++i) {
            const auto& aliasRes = aliases[i];
            auto nodeIt = nodeIndexMap.find(aliasRes.nodeId);
            if (nodeIt == nodeIndexMap.end()) {
                continue;
            }

            const auto& node = nodesResult.value()[nodeIt->second];
            std::string searchTerm = node.label.value_or(node.nodeKey);

            // Track which aliases map to this term (for score attribution)
            termToAliasInfo[searchTerm].emplace_back(i, nodeIt->second);

            // Only add unique terms to the search list
            if (termToAliasInfo[searchTerm].size() == 1) {
                searchTerms.push_back(searchTerm);
            }
        }

        if (searchTerms.empty()) {
            return results;
        }

        // Build batch OR query: "term1" OR "term2" OR "term3"
        // Escape each term by wrapping in quotes (handles special chars)
        std::string batchQuery;
        for (size_t i = 0; i < searchTerms.size(); ++i) {
            if (i > 0) {
                batchQuery += " OR ";
            }
            // Quote the term to handle special characters
            batchQuery += '"';
            for (char c : searchTerms[i]) {
                if (c == '"') {
                    batchQuery += "\"\""; // Escape quotes by doubling
                } else {
                    batchQuery += c;
                }
            }
            batchQuery += '"';
        }

        // Single FTS5 query instead of N queries
        // Request more results since we're batching multiple terms
        const size_t batchLimit = std::min(limit * 3, static_cast<size_t>(200));
        auto docResults = metadataRepo->search(batchQuery, static_cast<int>(batchLimit), 0);
        if (!docResults) {
            spdlog::debug("KG batch FTS5 search failed: {}", docResults.error().message);
            return results;
        }

        // Process results and attribute scores back to originating aliases
        std::unordered_map<std::string, size_t> docHashToResultIndex;
        docHashToResultIndex.reserve(limit);

        for (const auto& searchResult : docResults.value().results) {
            if (results.size() >= limit) {
                break;
            }

            const std::string& docHash = searchResult.document.sha256Hash;

            // Find which search term(s) this result likely matched
            // Use the snippet or fall back to first matching term
            float bestScore = 0.0f;
            std::string bestTerm;
            size_t bestNodeIdx = 0;

            for (const auto& term : searchTerms) {
                auto it = termToAliasInfo.find(term);
                if (it == termToAliasInfo.end())
                    continue;

                // Check if this term appears in snippet or path (heuristic for match attribution)
                const bool likelyMatch =
                    (!searchResult.snippet.empty() &&
                     ci_find(searchResult.snippet, term) != std::string::npos) ||
                    ci_find(searchResult.document.filePath, term) != std::string::npos;

                if (likelyMatch || bestScore == 0.0f) {
                    // Use the highest-scoring alias for this term
                    for (const auto& [aliasIdx, nodeIdx] : it->second) {
                        float aliasScore = aliases[aliasIdx].score;
                        if (aliasScore > bestScore) {
                            bestScore = aliasScore;
                            bestTerm = term;
                            bestNodeIdx = nodeIdx;
                        }
                    }
                }
            }

            // If no term matched heuristically, use first alias's score
            if (bestScore == 0.0f && !termToAliasInfo.empty()) {
                const auto& firstTerm = searchTerms[0];
                const auto& firstInfo = termToAliasInfo[firstTerm][0];
                bestScore = aliases[firstInfo.first].score;
                bestTerm = firstTerm;
                bestNodeIdx = firstInfo.second;
            }

            auto existingIt = docHashToResultIndex.find(docHash);
            if (existingIt != docHashToResultIndex.end()) {
                // Boost existing result
                results[existingIt->second].score += bestScore * 0.3f;
                continue;
            }

            const auto& node = nodesResult.value()[bestNodeIdx];

            ComponentResult result;
            result.documentHash = docHash;
            result.filePath = searchResult.document.filePath;
            result.score = bestScore * 0.8f;
            result.source = ComponentResult::Source::KnowledgeGraph;
            result.rank = results.size();
            result.snippet = searchResult.snippet.empty()
                                 ? std::optional<std::string>(bestTerm)
                                 : std::optional<std::string>(searchResult.snippet);
            result.debugInfo["node_id"] = std::to_string(node.id);
            result.debugInfo["node_key"] = node.nodeKey;
            if (node.type.has_value()) {
                result.debugInfo["node_type"] = node.type.value();
            }

            docHashToResultIndex[docHash] = results.size();
            results.push_back(std::move(result));
        }

        spdlog::debug("queryKnowledgeGraph: {} results for query '{}' (batch: {} terms)",
                      results.size(), query.substr(0, 50), searchTerms.size());

    } catch (const std::exception& e) {
        spdlog::warn("KG query exception: {}", e.what());
        return results;
    }

    return results;
}

Result<std::vector<ComponentResult>>
queryTags(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
          const std::vector<std::string>& tags, bool matchAll, size_t limit) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!metadataRepo || tags.empty()) {
        return results;
    }

    try {
        auto tagResults = metadataRepo->findDocumentsByTags(tags, matchAll);
        if (!tagResults) {
            spdlog::debug("Tag search failed: {}", tagResults.error().message);
            return results;
        }

        for (size_t rank = 0; rank < tagResults.value().size() && rank < limit; ++rank) {
            const auto& doc = tagResults.value()[rank];

            ComponentResult result;
            result.documentHash = doc.sha256Hash;
            result.filePath = doc.filePath;

            // Score: matchAll=1.0, matchAny uses position-based decay
            // (avoids N database calls to fetch tags per document)
            result.score = matchAll ? 1.0f : 1.0f / (1.0f + 0.1f * static_cast<float>(rank));

            result.source = ComponentResult::Source::Tag;
            result.rank = rank;
            result.debugInfo["matched_tags"] = std::to_string(tags.size());

            results.push_back(std::move(result));
        }

        spdlog::debug("Tag query returned {} results for {} tags (matchAll={})", results.size(),
                      tags.size(), matchAll);

    } catch (const std::exception& e) {
        spdlog::warn("Tag query exception: {}", e.what());
        return results;
    }

    return results;
}

Result<std::vector<ComponentResult>>
queryMetadata(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
              const std::string& query, const MetadataFilterParams& filters, size_t limit) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!metadataRepo)
        return results;

    const auto queryFilters = yams::search::extractStructuredMetadataQuery(query).filters;
    bool hasStructFilters = filters.mimeType.has_value() || filters.extension.has_value() ||
                            filters.modifiedAfter.has_value() || filters.modifiedBefore.has_value();

    if (!hasStructFilters && queryFilters.empty())
        return results;

    try {
        yams::metadata::DocumentQueryOptions options;
        options.mimeType = filters.mimeType;
        options.extension = filters.extension;
        options.modifiedAfter = filters.modifiedAfter;
        options.modifiedBefore = filters.modifiedBefore;
        options.limit = static_cast<int>(limit);

        for (const auto& kv : queryFilters) {
            options.metadataFilters.push_back(kv);
        }

        auto docResults = metadataRepo->queryDocuments(options);
        if (!docResults) {
            spdlog::debug("Metadata query failed: {}", docResults.error().message);
            return results;
        }

        for (size_t rank = 0; rank < docResults.value().size(); ++rank) {
            const auto& doc = docResults.value()[rank];

            ComponentResult result;
            result.documentHash = doc.sha256Hash;
            result.filePath = doc.filePath;

            int filterCount = 0;
            if (filters.mimeType.has_value())
                filterCount++;
            if (filters.extension.has_value())
                filterCount++;
            if (filters.modifiedAfter.has_value())
                filterCount++;
            if (filters.modifiedBefore.has_value())
                filterCount++;
            filterCount += static_cast<int>(queryFilters.size());

            result.score = 1.0f;
            result.source = ComponentResult::Source::Metadata;
            result.rank = rank;
            result.debugInfo["filter_count"] = std::to_string(filterCount);
            if (filters.mimeType.has_value())
                result.debugInfo["mime_type"] = filters.mimeType.value();
            if (filters.extension.has_value())
                result.debugInfo["extension"] = filters.extension.value();
            for (const auto& kv : queryFilters) {
                result.debugInfo["meta_" + kv.first] = kv.second;
            }

            results.push_back(std::move(result));
        }

        spdlog::debug("Metadata query returned {} results", results.size());
    } catch (const std::exception& e) {
        spdlog::warn("Metadata query exception: {}", e.what());
    }

    return results;
}

} // namespace

void ConceptExtractionSession::materialize(
    const std::string& query, const SearchEngineConfig& workingConfig, bool waitIfConfigured,
    const std::shared_ptr<const std::atomic<bool>>& cancellationSignal,
    const std::shared_ptr<const std::atomic<bool>>& hostCancellationSignal,
    std::map<std::string, int64_t>& componentTiming, std::vector<std::string>& timedOut,
    SearchTraceCollector& traceCollector) {
    if (materialized) {
        return;
    }

    bool conceptTimedOut = false;
    if (future.valid()) {
        std::future_status conceptStatus = std::future_status::deferred;
        if (waitIfConfigured) {
            // componentTimeout == 0 means "no deadline", but the wait still ends when the request
            // or the host (daemon shutdown) is canceled.
            conceptStatus = waitUnlessCanceled(future, workingConfig.componentTimeout,
                                               cancellationSignal, hostCancellationSignal)
                                ? std::future_status::ready
                                : std::future_status::timeout;
        } else {
            conceptStatus = future.wait_for(std::chrono::seconds(0));
        }

        if (conceptStatus == std::future_status::ready) {
            auto conceptEnd = std::chrono::steady_clock::now();
            componentTiming["concepts"] =
                std::chrono::duration_cast<std::chrono::microseconds>(conceptEnd - start).count();
            auto conceptResult = future.get();
            materialized = true;
            if (conceptResult) {
                const auto& extracted = conceptResult.value().concepts;
                concepts.reserve(extracted.size());
                for (const auto& conceptItem : extracted) {
                    if (conceptItem.confidence >= workingConfig.conceptMinConfidence) {
                        concepts.push_back(conceptItem);
                    }
                }
                if (concepts.size() > workingConfig.conceptMaxCount) {
                    concepts.resize(workingConfig.conceptMaxCount);
                }
            }
        } else if (waitIfConfigured && conceptStatus == std::future_status::timeout) {
            timedOut.push_back("concepts");
            materialized = true;
            conceptTimedOut = true;
            traceCollector.markStageTimeout("concepts");
        }
    } else {
        // Concept backend is Fallback — no GLiNER future. Mark as materialized so the fallback
        // enrichment below runs.
        materialized = true;
    }

    if (materialized && concepts.size() < workingConfig.conceptMaxCount) {
        enrichWithFallbackConcepts(query, concepts, workingConfig.conceptMaxCount);
    }

    if (materialized && !conceptTimedOut) {
        traceCollector.markValueStageResult("concepts", !concepts.empty(),
                                            componentTiming["concepts"]);
    }
}

Result<SearchFanoutOutcome> executeSearchFanout(const SearchFanoutRequest& request,
                                                SearchFanoutSinks& sinks) {
    SearchFanoutOutcome outcome;
    const auto& query = request.query;
    const auto& params = request.params;
    const auto& workingConfig = request.workingConfig;
    const auto& executionContext = request.executionContext;
    const auto& freshness = executionContext.freshness;
    const bool semanticBudgetActive =
        executionContext.shortQueryBudgeted || executionContext.pressureBudgeted;

    auto& response = sinks.response;
    auto& componentTiming = sinks.componentTiming;
    auto& contributing = sinks.contributing;
    auto& failed = sinks.failed;
    auto& timedOut = sinks.timedOut;
    auto& skipped = sinks.skipped;
    auto& traceCollector = sinks.traceCollector;
    auto& stats = sinks.stats;

    const auto cancellationRequested = [&executionContext]() noexcept {
        return executionContext.cancellationRequested();
    };

    const MetadataFilterParams metadataFilters{
        .mimeType = params.mimeType,
        .extension = params.extension,
        .modifiedAfter = params.modifiedAfter,
        .modifiedBefore = params.modifiedBefore,
    };

    // Frame-bound variant for the sequential vector path; the parallel vector stage builds its own
    // from VectorStageState so a late completion never touches this frame.
    const auto queryVectorWithRelaxedRetry = makeQueryVectorWithRelaxedRetry(
        request.metadataRepo, request.vectorDb, workingConfig, request.relaxedVectorRetryEnabled,
        outcome.relaxedVectorRetryStats);

    // Embedding generation may be launched eagerly or lazily depending on tiering strategy.
    std::optional<std::vector<float>> queryEmbedding;
    const bool needsEmbedding =
        (workingConfig.vectorWeight > 0.0f || workingConfig.entityVectorWeight > 0.0f);
    std::shared_future<std::pair<std::vector<float>, int64_t>> embeddingFuture;
    std::chrono::steady_clock::time_point embStart;
    bool embeddingStarted = false;
    bool embeddingFailed = false;
    outcome.embeddingStatus = needsEmbedding ? "not_started" : "not_needed";
    outcome.vectorDbEmbeddingDim =
        request.vectorDb ? request.vectorDb->getConfig().embedding_dim : 0;

    auto launchEmbeddingIfNeeded = [&]() {
        if (!embeddingStarted && needsEmbedding && request.embeddingGen) {
            traceCollector.markStageAttempted("embedding");
            embStart = std::chrono::steady_clock::now();
            // The task owns its inputs so a canceled search can stop waiting for it.
            embeddingFuture = postWork(
                                  [generator = request.embeddingGen, queryText = query]() {
                                      YAMS_ZONE_SCOPED_N("embedding::generate_async");
                                      const auto workerStart = std::chrono::steady_clock::now();
                                      auto vec = generator->generateEmbedding(queryText);
                                      const auto elapsedUs = static_cast<int64_t>(
                                          std::chrono::duration_cast<std::chrono::microseconds>(
                                              std::chrono::steady_clock::now() - workerStart)
                                              .count());
                                      return std::make_pair(std::move(vec), elapsedUs);
                                  },
                                  request.executor)
                                  .share();
            embeddingStarted = true;
            outcome.embeddingStatus = "launched";
        }
    };

    // Preserve overlap with the lexical tiers unless daemon-aware budgeting asks us to prove
    // lexical strength before paying semantic costs.
    if (!request.delayEmbeddingUntilTier1) {
        launchEmbeddingIfNeeded();
    }

    std::vector<GraphExpansionTerm> graphExpansionTerms;
    bool graphExpansionMaterialized = false;
    if (request.conceptExtractor && !params.semanticOnly &&
        workingConfig.conceptExtractionBackend ==
            SearchEngineConfig::ConceptExtractionBackend::GlinerWithFallback) {
        outcome.conceptSession.start = std::chrono::steady_clock::now();
        // The task owns its inputs so a canceled search can stop waiting for it.
        outcome.conceptSession.future = postWork(
            [extractor = request.conceptExtractor, queryText = query]() {
                YAMS_ZONE_SCOPED_N("concepts::extract_async");
                return extractor(queryText, {});
            },
            request.executor);
    }

    auto waitForBackgroundPreparation = [&]() {
        if (embeddingFuture.valid()) {
            (void)waitUnlessCanceled(embeddingFuture, std::chrono::milliseconds(0),
                                     executionContext.cancellationSignal,
                                     executionContext.hostCancellationSignal);
        }
        if (outcome.conceptSession.future.valid()) {
            (void)waitUnlessCanceled(outcome.conceptSession.future, std::chrono::milliseconds(0),
                                     executionContext.cancellationSignal,
                                     executionContext.hostCancellationSignal);
        }
    };

    // Helper to await embedding result when needed (called before vector search)
    auto awaitEmbedding = [&]() {
        launchEmbeddingIfNeeded();
        if (embeddingFuture.valid() && !queryEmbedding.has_value()) {
            try {
                while (embeddingFuture.wait_for(std::chrono::milliseconds(5)) !=
                       std::future_status::ready) {
                    if (cancellationRequested()) {
                        outcome.embeddingStatus = "canceled";
                        return;
                    }
                }
                const auto& [embResult, embWorkerUs] = embeddingFuture.get();
                componentTiming["embedding"] = embWorkerUs;
                if (!embResult.empty()) {
                    queryEmbedding = embResult;
                    outcome.hasQueryEmbedding = true;
                    outcome.embeddingStatus = "ready";
                } else {
                    outcome.embeddingStatus = "empty_result";
                }
            } catch (const std::exception& e) {
                spdlog::warn("Failed to generate query embedding: {}", e.what());
                embeddingFailed = true;
                outcome.embeddingStatus = "failed";
                auto embEnd = std::chrono::steady_clock::now();
                componentTiming["embedding"] =
                    std::chrono::duration_cast<std::chrono::microseconds>(embEnd - embStart)
                        .count();
                traceCollector.markStageFailure("embedding", componentTiming["embedding"]);
            }
            if (!embeddingFailed) {
                traceCollector.markValueStageResult("embedding", queryEmbedding.has_value(),
                                                    componentTiming["embedding"]);
            }
        }
    };

    auto hasVectorTierDimMismatch = [&]() {
        if (!queryEmbedding.has_value() || !request.vectorDb) {
            return false;
        }
        outcome.queryEmbeddingDim = queryEmbedding.value().size();
        if (outcome.queryEmbeddingDim == 0 || outcome.vectorDbEmbeddingDim == 0 ||
            outcome.queryEmbeddingDim == outcome.vectorDbEmbeddingDim) {
            return false;
        }
        if (outcome.vectorTierSkipReason.empty()) {
            outcome.vectorTierSkipReason =
                "embedding_dim_mismatch(db=" + std::to_string(outcome.vectorDbEmbeddingDim) +
                ",query=" + std::to_string(outcome.queryEmbeddingDim) + ")";
        }
        return true;
    };

    auto markVectorTierDimMismatch = [&]() {
        if (outcome.vectorTierSkipReason.empty()) {
            return;
        }
        traceCollector.markStageSkipped("vector", outcome.vectorTierSkipReason);
        traceCollector.markStageSkipped("entity_vector", outcome.vectorTierSkipReason);
    };

    // Raw-scale lexical evidence for the semantic-budget KG skip. The fused score is batch
    // normalized (top is always 1.0), so it cannot judge strength.
    auto recordSemanticBudgetLexicalEvidence =
        [&](const std::vector<ComponentResult>& componentResults) {
            const auto signal = classifyTier1TextSignal(
                componentResults, kSemanticBudgetMinTextHits, kSemanticBudgetMinTopTextScore);
            response.debugStats["semantic_budget_lexical_hits"] = std::to_string(signal.textHits);
            response.debugStats["semantic_budget_top_text_score"] =
                fmt::format("{:.4f}", signal.topTextScore);
            return signal.strong;
        };

    auto materializeConcepts = [&](bool waitIfConfigured) {
        outcome.conceptSession.materialize(
            query, workingConfig, waitIfConfigured, executionContext.cancellationSignal,
            executionContext.hostCancellationSignal, componentTiming, timedOut, traceCollector);
    };

    auto materializeGraphExpansionTerms = [&](bool waitForConcepts) {
        if (graphExpansionMaterialized || !workingConfig.enableGraphQueryExpansion) {
            return;
        }
        if (waitForConcepts) {
            materializeConcepts(true);
        }
        graphExpansionTerms = generateGraphExpansionTerms(
            request.kgStore, query, outcome.conceptSession.concepts,
            GraphExpansionConfig{.maxTerms = workingConfig.graphExpansionMaxTerms,
                                 .maxSeeds = workingConfig.graphExpansionMaxSeeds,
                                 .maxNeighbors = workingConfig.graphMaxNeighbors});

        if (request.vectorDb && request.embeddingGen &&
            workingConfig.graphExpansionQueryNeighborK > 0) {
            awaitEmbedding();
            if (queryEmbedding.has_value()) {
                yams::vector::VectorSearchParams vecParams;
                vecParams.k = workingConfig.graphExpansionQueryNeighborK + 6;
                vecParams.similarity_threshold = workingConfig.graphExpansionQueryNeighborMinScore;
                auto neighbors = request.vectorDb->search(queryEmbedding.value(), vecParams);

                std::vector<GraphExpansionSeedDoc> seedDocs;
                seedDocs.reserve(workingConfig.graphExpansionQueryNeighborK);
                std::unordered_set<std::string> seenHashes;
                seenHashes.reserve(workingConfig.graphExpansionQueryNeighborK * 2);
                for (const auto& rec : neighbors) {
                    if (seedDocs.size() >= workingConfig.graphExpansionQueryNeighborK) {
                        break;
                    }
                    if (rec.level != yams::vector::EmbeddingLevel::DOCUMENT ||
                        rec.document_hash.empty() || !seenHashes.insert(rec.document_hash).second) {
                        continue;
                    }
                    auto pathIt = rec.metadata.find("path");
                    seedDocs.push_back(
                        {.documentHash = rec.document_hash,
                         .filePath = pathIt != rec.metadata.end() ? pathIt->second : "",
                         .score = rec.relevance_score});
                }
                outcome.graphQueryNeighborSeedDocCount = seedDocs.size();

                // Only let query-neighbor docs elaborate an already graph-grounded query.
                // Pure vector-neighbor fanout can drift and perturb ranking without any
                // graph/text anchor from the query itself.
                if (!seedDocs.empty() && !graphExpansionTerms.empty()) {
                    auto neighborTerms = generateGraphExpansionTermsFromDocuments(
                        request.kgStore, query, outcome.conceptSession.concepts, seedDocs,
                        GraphExpansionConfig{.maxTerms = workingConfig.graphExpansionMaxTerms,
                                             .maxSeeds = workingConfig.graphExpansionMaxSeeds,
                                             .maxNeighbors = workingConfig.graphMaxNeighbors});
                    std::unordered_map<std::string, size_t> termIndex;
                    termIndex.reserve(graphExpansionTerms.size());
                    for (size_t i = 0; i < graphExpansionTerms.size(); ++i) {
                        termIndex[graphExpansionTerms[i].text] = i;
                    }
                    for (const auto& term : neighborTerms) {
                        if (auto it = termIndex.find(term.text); it != termIndex.end()) {
                            graphExpansionTerms[it->second].score =
                                std::max(graphExpansionTerms[it->second].score, term.score);
                        } else {
                            termIndex[term.text] = graphExpansionTerms.size();
                            graphExpansionTerms.push_back(term);
                        }
                    }
                    std::stable_sort(
                        graphExpansionTerms.begin(), graphExpansionTerms.end(),
                        [](const auto& a, const auto& b) { return a.score > b.score; });
                    if (graphExpansionTerms.size() > workingConfig.graphExpansionMaxTerms) {
                        graphExpansionTerms.resize(workingConfig.graphExpansionMaxTerms);
                    }
                }
            }
        }
        graphExpansionMaterialized = true;
    };

    if (workingConfig.enableGraphQueryExpansion && workingConfig.waitForConceptExtraction) {
        materializeGraphExpansionTerms(true);
    }

    auto& allComponentResults = outcome.allComponentResults;
    const auto configuredTopologyRoutingMode = resolveTopologyRoutingMode(workingConfig);
    const bool topologyFreshnessGatePassed = freshness.topologyRoutingUsable();
    const auto topologyRoutingMode = topologyFreshnessGatePassed
                                         ? configuredTopologyRoutingMode
                                         : SearchEngineConfig::TopologyRoutingMode::Disabled;
    response.debugStats["topology_routing_freshness_gate"] =
        topologyFreshnessGatePassed ? "1" : "0";
    bool topologyWeakQueryNarrowApplied = false;
    std::string topologySkipReason;
    std::vector<std::string> topologyWeakQueryAddedCandidateHashes;
    // Filled by the parallel vector stage (component::vector); default-valued when the stage does
    // not run.
    VectorStageOutcome vectorStage;
    allComponentResults.reserve(request.estimatedCandidateCapacity);

    ComponentFanoutCollector fanoutCollector(
        workingConfig, traceCollector,
        ComponentFanoutSinks{allComponentResults, componentTiming, contributing, failed, timedOut,
                             stats.timedOutQueries},
        executionContext.cancellationSignal, executionContext.hostCancellationSignal);

    if (workingConfig.enableParallelExecution) [[likely]] {
        YAMS_ZONE_SCOPED_N("search_engine::fanout_parallel");
        SearchCandidateFanout fanout;

        auto schedule = [&](const char* name, float weight,
                            [[maybe_unused]] std::atomic<uint64_t>& queryCount,
                            [[maybe_unused]] std::atomic<uint64_t>& avgTime,
                            auto&& fn) -> std::future<Result<std::vector<ComponentResult>>> {
            if (weight <= 0.0f) {
                // A disabled source is skipped, not degraded (SearchObservability).
                skipped.push_back(name);
                traceCollector.markStageSkipped(name, "disabled_by_weight");
            }
            return scheduleComponent(weight, request.executor, std::forward<decltype(fn)>(fn));
        };

        auto collectIf = [&](std::future<Result<std::vector<ComponentResult>>>& future,
                             const char* name, std::atomic<uint64_t>& queryCount,
                             std::atomic<uint64_t>& avgTime) {
            return fanoutCollector.collectAndRecord(future, name, queryCount, avgTime);
        };

        {
            // === TIERED EXECUTION ===
            // Tier 1: Fast text-based components (FTS5 + path_tree)
            // Tier 2: Slower semantic components (vector) - only if Tier 1 insufficient
            YAMS_ZONE_SCOPED_N("search_engine::tiered_execution");

            // --- TIER 1: Text + Path (fast, high precision) ---
            std::shared_ptr<TextFanoutState> textState;
            if (workingConfig.textWeight > 0.0f) {
                textState = std::make_shared<TextFanoutState>();
            }
            fanout.text = schedule(
                "text", workingConfig.textWeight, stats.textQueries, stats.avgTextTimeMicros,
                [repo = request.metadataRepo, kgStore = request.kgStore,
                 simeonLexical = request.simeonLexical, queryText = query, intent = request.intent,
                 config = workingConfig, limit = workingConfig.textMaxResults,
                 graphTerms = graphExpansionTerms, state = textState]() {
                    YAMS_ZONE_SCOPED_N("component::text");
                    return queryFullText(repo, kgStore, simeonLexical, queryText, intent, config,
                                         limit, state ? &state->expansionStats : nullptr,
                                         &graphTerms, state ? &state->simeonRouteRecipe : nullptr);
                });

            // Overlap global vector retrieval with Tier 1 text when vector does not narrow to
            // Tier 1 candidates (Disabled / Shadow / Augment all run the same global vector leg).
            // If weak-query boost changes effectiveVectorMaxResults after Tier 1, Tier 2 falls
            // back to a fresh query so ranking stays bit-identical.
            struct PrefetchedGlobalVector {
                SearchEngineConfig config;
                bool relaxedRetryEnabled{false};
                RelaxedVectorRetryStats relaxedRetry;
                vector::VectorSearchDiagnostics diag;
                Result<std::vector<ComponentResult>> results{std::vector<ComponentResult>{}};
                bool executed{false};
            };
            std::shared_ptr<PrefetchedGlobalVector> prefetchedGlobalVector;
            std::future<void> prefetchedGlobalVectorFuture;
            std::size_t prefetchedVectorLimit = 0;
            const bool canPrefetchGlobalVector =
                request.executor.has_value() && embeddingStarted &&
                !request.delayEmbeddingUntilTier1 && !workingConfig.tieredNarrowVectorSearch &&
                workingConfig.vectorWeight > 0.0f &&
                (workingConfig.textWeight > 0.0f || workingConfig.simeonTextWeight > 0.0f) &&
                request.vectorDb != nullptr &&
                (topologyRoutingMode == SearchEngineConfig::TopologyRoutingMode::Disabled ||
                 workingConfig.topologyVectorPolicy ==
                     SearchEngineConfig::TopologyVectorPolicy::Shadow ||
                 workingConfig.topologyVectorPolicy ==
                     SearchEngineConfig::TopologyVectorPolicy::Augment);
            if (canPrefetchGlobalVector) {
                prefetchedVectorLimit =
                    semanticBudgetActive
                        ? std::min(workingConfig.vectorMaxResults,
                                   std::max<std::size_t>(
                                       1, workingConfig.semanticBudgetVectorMaxResults))
                        : workingConfig.vectorMaxResults;
                prefetchedGlobalVector = std::make_shared<PrefetchedGlobalVector>();
                prefetchedGlobalVector->config = workingConfig;
                prefetchedGlobalVector->relaxedRetryEnabled = request.relaxedVectorRetryEnabled;
                prefetchedGlobalVectorFuture = postWork(
                    [embFuture = embeddingFuture, state = prefetchedGlobalVector,
                     repo = request.metadataRepo, vdb = request.vectorDb,
                     limit = prefetchedVectorLimit, expectedDim = outcome.vectorDbEmbeddingDim]() {
                        YAMS_ZONE_SCOPED_N("component::vector_prefetch");
                        try {
                            const auto& [emb, _] = embFuture.get();
                            if (emb.empty() || (expectedDim > 0 && emb.size() != expectedDim)) {
                                return;
                            }
                            auto queryFn = makeQueryVectorWithRelaxedRetry(
                                repo, vdb, state->config, state->relaxedRetryEnabled,
                                state->relaxedRetry);
                            state->results = queryFn(emb, limit, nullptr, &state->diag,
                                                     vector::CandidateFilterMode::BackendDefault);
                            state->executed = true;
                        } catch (...) {
                            state->executed = false;
                        }
                    },
                    request.executor);
            }

            fanout.path = schedule("path", workingConfig.pathTreeWeight, stats.pathTreeQueries,
                                   stats.avgPathTreeTimeMicros,
                                   [repo = request.metadataRepo, queryText = query,
                                    limit = workingConfig.pathTreeMaxResults]() {
                                       YAMS_ZONE_SCOPED_N("component::path");
                                       return queryPathTree(repo, queryText, limit);
                                   });

            // Tags and metadata are also fast, run in Tier 1
            if (!params.tags.empty()) {
                fanout.tag = schedule(
                    "tag", workingConfig.tagWeight, stats.tagQueries, stats.avgTagTimeMicros,
                    [repo = request.metadataRepo, tags = params.tags,
                     matchAll = params.matchAllTags, limit = workingConfig.tagMaxResults]() {
                        YAMS_ZONE_SCOPED_N("component::tag");
                        return queryTags(repo, tags, matchAll, limit);
                    });
            }

            fanout.metadata =
                schedule("metadata", workingConfig.metadataWeight, stats.metadataQueries,
                         stats.avgMetadataTimeMicros,
                         [repo = request.metadataRepo, queryText = query, filters = metadataFilters,
                          limit = workingConfig.metadataMaxResults]() {
                             YAMS_ZONE_SCOPED_N("component::metadata");
                             return queryMetadata(repo, queryText, filters, limit);
                         });

            // Collect Tier 1 results. Sidecars from `textState` are adopted only once the future
            // finishes (`Success`/`Failed`) so a timed-out or canceled worker never races with
            // this frame.
            const auto textStatus =
                collectIf(fanout.text, "text", stats.textQueries, stats.avgTextTimeMicros);
            if (textState &&
                (textStatus == ComponentStatus::Success || textStatus == ComponentStatus::Failed)) {
                outcome.textExpansionStats = std::move(textState->expansionStats);
                outcome.simeonRouteRecipe = std::move(textState->simeonRouteRecipe);
            }
            collectIf(fanout.path, "path", stats.pathTreeQueries, stats.avgPathTreeTimeMicros);
            collectIf(fanout.tag, "tag", stats.tagQueries, stats.avgTagTimeMicros);
            collectIf(fanout.metadata, "metadata", stats.metadataQueries,
                      stats.avgMetadataTimeMicros);
            if (cancellationRequested()) {
                waitForBackgroundPreparation();
                return Error{ErrorCode::OperationCancelled, "Search request canceled"};
            }

            const bool needTier1Candidates =
                workingConfig.tieredNarrowVectorSearch ||
                topologyRoutingMode != SearchEngineConfig::TopologyRoutingMode::Disabled;
            std::unordered_set<std::string> tier1Candidates;
            std::vector<yams::topology::WeightedDocumentSeed> topologySeedEvidence;
            if (needTier1Candidates) {
                tier1Candidates.reserve(allComponentResults.size());
                for (const auto& r : allComponentResults) {
                    if (!r.documentHash.empty()) {
                        tier1Candidates.insert(r.documentHash);
                    }
                }
                if (topologyRoutingMode != SearchEngineConfig::TopologyRoutingMode::Disabled) {
                    topologySeedEvidence = rankTopologySeedEvidence(
                        allComponentResults, workingConfig.topologyMaxSeedDocuments);
                }
            }

            const size_t tier1CandidateCount = tier1Candidates.size();
            if (needTier1Candidates) {
                spdlog::debug("Tiered search: {} unique candidates from Tier 1",
                              tier1CandidateCount);
            }

            std::unordered_set<std::string> tier2Candidates = tier1Candidates;
            const auto baselineTier2Candidates =
                std::make_shared<const std::unordered_set<std::string>>(tier2Candidates);

            // --- TIER 2: Vector search is a peer retriever; always run when the embedding
            // leg is available. Narrowing to Tier 1 candidates is still an opt-in knob.
            YAMS_ZONE_SCOPED_N("search_engine::tier2_semantic");

            const auto tier1TextSignal =
                classifyTier1TextSignal(allComponentResults, workingConfig.weakQueryMinTextHits,
                                        workingConfig.weakQueryMinTopTextScore);
            const size_t tier1TextHits = tier1TextSignal.textHits;
            const float tier1TopTextScore = tier1TextSignal.topTextScore;

            outcome.effectiveVectorMaxResults = workingConfig.vectorMaxResults;
            outcome.effectiveEntityVectorMaxResults = workingConfig.entityVectorMaxResults;
            const bool weakTier1Query = !tier1TextSignal.strong;
            if (workingConfig.enableWeakQueryFanoutBoost && weakTier1Query) {
                outcome.effectiveVectorMaxResults = static_cast<size_t>(
                    std::ceil(static_cast<double>(workingConfig.vectorMaxResults) *
                              workingConfig.weakQueryVectorFanoutMultiplier));
                outcome.effectiveEntityVectorMaxResults = static_cast<size_t>(
                    std::ceil(static_cast<double>(workingConfig.entityVectorMaxResults) *
                              workingConfig.weakQueryEntityVectorFanoutMultiplier));
                outcome.weakQueryFanoutBoostApplied = true;
                spdlog::debug(
                    "Tiered search: weak-query fanout boost applied (text_hits={}, "
                    "top_text_score={:.3f}, vector_max={} -> {}, entity_vector_max={} -> {})",
                    tier1TextHits, tier1TopTextScore, workingConfig.vectorMaxResults,
                    outcome.effectiveVectorMaxResults, workingConfig.entityVectorMaxResults,
                    outcome.effectiveEntityVectorMaxResults);
            }

            // F3a: G1 "adaptive vector skip" removed. Vector is a peer retriever — it always runs
            // when the embedding leg is available. Budget guards remain (short-query / memory
            // pressure) because they are a resource concern, not a quality gate.
            const bool semanticBudgetCapApplied = semanticBudgetActive;
            if (semanticBudgetCapApplied) {
                outcome.effectiveVectorMaxResults = std::min(
                    outcome.effectiveVectorMaxResults,
                    std::max<std::size_t>(1, workingConfig.semanticBudgetVectorMaxResults));
                outcome.effectiveEntityVectorMaxResults = std::min(
                    outcome.effectiveEntityVectorMaxResults,
                    std::max<std::size_t>(1, workingConfig.semanticBudgetEntityVectorMaxResults));
                response.debugStats["semantic_budget_vector_cap"] =
                    std::to_string(outcome.effectiveVectorMaxResults);
                response.debugStats["semantic_budget_entity_vector_cap"] =
                    std::to_string(outcome.effectiveEntityVectorMaxResults);
                spdlog::debug("Tiered search: semantic budget cap applied (vector_max={}, "
                              "entity_vector_max={}, text_hits={}, top_text_score={:.3f})",
                              outcome.effectiveVectorMaxResults,
                              outcome.effectiveEntityVectorMaxResults, tier1TextHits,
                              tier1TopTextScore);
            }

            // Always materialize the query embedding when semantic search is configured so later
            // post-fusion steps are not blocked by adaptive lexical skipping.
            awaitEmbedding();
            if (cancellationRequested()) {
                waitForBackgroundPreparation();
                return Error{ErrorCode::OperationCancelled, "Search request canceled"};
            }

            // Optional GraphNeighbors seed ANN (config topologyGraphVectorSeedProbe).
            // Product default is 0; k>0 is opt-in / ablation only.
            std::vector<std::string> vectorSeedHashes;
            std::vector<yams::topology::WeightedDocumentSeed> vectorSeedEvidence;
            const std::size_t graphVectorSeedProbe = workingConfig.topologyGraphVectorSeedProbe;
            const bool mayExpandTopology =
                topologyRoutingMayExpand(topologyRoutingMode, weakTier1Query);
            if (mayExpandTopology &&
                workingConfig.topologyExpansionSource ==
                    SearchEngineConfig::TopologyExpansionSource::GraphNeighbors &&
                graphVectorSeedProbe > 0 && queryEmbedding.has_value() && request.vectorDb &&
                !hasVectorTierDimMismatch()) {
                auto probe = queryVectorIndexPipeline(request.metadataRepo, request.vectorDb,
                                                      queryEmbedding.value(), workingConfig,
                                                      graphVectorSeedProbe);
                if (probe) {
                    vectorSeedEvidence =
                        rankTopologyVectorSeedEvidence(probe.value(), graphVectorSeedProbe);
                    vectorSeedHashes.reserve(vectorSeedEvidence.size());
                    for (const auto& seed : vectorSeedEvidence) {
                        vectorSeedHashes.push_back(seed.documentHash);
                    }
                }
            }

            TopologyAssistStageRequest topologyAssistReq;
            topologyAssistReq.query = query;
            topologyAssistReq.config = workingConfig;
            topologyAssistReq.routingMode = topologyRoutingMode;
            topologyAssistReq.weakTier1Query = weakTier1Query;
            topologyAssistReq.tier1SeedEvidence = topologySeedEvidence;
            topologyAssistReq.tier1SeedHashes.reserve(topologySeedEvidence.size());
            for (const auto& seed : topologySeedEvidence) {
                topologyAssistReq.tier1SeedHashes.push_back(seed.documentHash);
            }
            const bool vectorBackendSupportsAllowedSetAnn =
                request.vectorDb && request.vectorDb->getConfig().search_engine ==
                                        vector::VectorSearchEngine::SimeonPqAdc;
            const bool vectorBackendSupportsRoutedCandidates =
                vectorBackendSupportsAllowedSetAnn ||
                (request.vectorDb && request.vectorDb->getConfig().search_engine ==
                                         vector::VectorSearchEngine::ExactScan);
            // RouteOnly serves uncertified routes, so it runs only behind the evaluation gate;
            // without it the policy downgrades to Shadow and the debug stats say so.
            const bool topologyVectorPolicyDowngraded =
                workingConfig.topologyVectorPolicy ==
                    SearchEngineConfig::TopologyVectorPolicy::RouteOnly &&
                !workingConfig.allowUncertifiedRouteOnly;
            const auto topologyVectorPolicy = topologyVectorPolicyDowngraded
                                                  ? SearchEngineConfig::TopologyVectorPolicy::Shadow
                                                  : workingConfig.topologyVectorPolicy;
            const bool topologyVectorRouteOnly =
                topologyVectorPolicy == SearchEngineConfig::TopologyVectorPolicy::RouteOnly;
            const bool deferTopologyMemberLimitToVectorRanker =
                vectorBackendSupportsAllowedSetAnn &&
                (topologyVectorPolicy == SearchEngineConfig::TopologyVectorPolicy::Narrow ||
                 topologyVectorRouteOnly);
            if (deferTopologyMemberLimitToVectorRanker) {
                topologyAssistReq.config.topologyMaxDocs = 0;
            }
            topologyAssistReq.existingCandidateHashes = tier2Candidates;
            topologyAssistReq.queryEmbedding = queryEmbedding;
            topologyAssistReq.queryEmbeddingSpaceIdentity =
                request.embeddingGen ? request.embeddingGen->getEmbeddingSpaceIdentity()
                                     : std::string{};
            topologyAssistReq.metadataRepo = request.metadataRepo;
            topologyAssistReq.kgStore = request.kgStore;
            topologyAssistReq.snapshotCache = request.topologySnapshotCache;
            topologyAssistReq.expectedTopologyEpoch = freshness.topologyEpoch;
            topologyAssistReq.vectorSeedHashes = std::move(vectorSeedHashes);
            topologyAssistReq.vectorSeedEvidence = std::move(vectorSeedEvidence);
            topologyAssistReq.maxVectorSeeds = graphVectorSeedProbe;
            topologyAssistReq.collectGraphDiagnostics = request.stageTraceEnabled;

            auto topologyAssist = runTopologyAssistStage(topologyAssistReq);
            auto& topologySession = topologyAssist.session;
            topologySkipReason =
                topologyFreshnessGatePassed ? topologyAssist.skipReason : "artifacts_not_fresh";
            topologyWeakQueryAddedCandidateHashes = topologySession.addedCandidateHashes;
            const bool topologyVectorShadow =
                topologyVectorPolicy == SearchEngineConfig::TopologyVectorPolicy::Shadow;
            const bool topologyVectorAugment =
                topologyVectorPolicy == SearchEngineConfig::TopologyVectorPolicy::Augment;
            if (!topologyVectorShadow) {
                outcome.topologyCandidateEvidence = deriveTopologyCandidateEvidence(
                    topologySession, workingConfig.topologyEvidenceWeight);
                outcome.topologyMedoidHashes = topologySession.medoidHashes;
            }
            const bool topologyVectorFilterEligible =
                !topologyVectorShadow && topologySession.certificate.eligibleForTrialNarrowing() &&
                topologyVectorPolicy == SearchEngineConfig::TopologyVectorPolicy::Narrow &&
                topologySession.certificate.hasUsefulRoute();
            const bool topologyVectorAllowedSetAnnEligible =
                topologyVectorFilterEligible && vectorBackendSupportsAllowedSetAnn;
            const std::size_t topologyVectorResultLimit =
                topologyVectorShadow || topologyVectorAugment
                    ? workingConfig.resolvedTopologyExpansionOutputLimit(
                          outcome.effectiveVectorMaxResults)
                : deferTopologyMemberLimitToVectorRanker && workingConfig.topologyMaxDocs > 0
                    ? std::min(outcome.effectiveVectorMaxResults, workingConfig.topologyMaxDocs)
                    : outcome.effectiveVectorMaxResults;
            topologyWeakQueryNarrowApplied = false;
            setDebug(response.debugStats, metrics::kTopologyVectorPolicy,
                     SearchEngineConfig::topologyVectorPolicyToString(
                         workingConfig.topologyVectorPolicy));
            if (topologyVectorPolicyDowngraded) {
                setDebug(response.debugStats, metrics::kTopologyVectorPolicyDowngraded,
                         "uncertified");
            }
            setDebug(response.debugStats, metrics::kTopologyExpansionOutputBudget,
                     std::to_string(topologyVectorResultLimit));
            response.debugStats["topology_vector_seed_probe"] =
                std::to_string(graphVectorSeedProbe);
            response.debugStats["topology_graph_weighted_seed_ranking"] =
                workingConfig.topologyGraphWeightedSeedRanking ? "1" : "0";
            if (topologyAssist.vectorSeedsAdded > 0) {
                response.debugStats["topology_vector_seeds_added"] =
                    std::to_string(topologyAssist.vectorSeedsAdded);
            }
            if (!topologyVectorShadow) {
                for (const auto& hash : topologyWeakQueryAddedCandidateHashes) {
                    tier2Candidates.insert(hash);
                }
            }
            // The vector stage reads a snapshot of the certificate; route work observed by the
            // stage is applied to the session after the component is collected.
            auto topologyRouteCertificate =
                std::make_shared<const TopologyRouteCertificate>(topologySession.certificate);
            std::shared_ptr<const std::unordered_set<std::string>> topologyRouteAllowedDocuments(
                topologyRouteCertificate, &topologyRouteCertificate->allowedDocumentHashes);
            std::shared_ptr<const std::vector<std::unordered_set<std::string>>>
                topologyRouteAllowedDocumentGroups(
                    topologyRouteCertificate, &topologyRouteCertificate->allowedDocumentHashGroups);
            auto topologyRouteQuotas = allocateBalancedRouteQuotas(
                *topologyRouteAllowedDocumentGroups, topologyVectorResultLimit);
            // Road-expanded groups ride beside the certificate, never inside it: RouteOnly and
            // Augment query them as extra routes with their own quota share and cap.
            auto topologyRoadDocumentGroups =
                std::make_shared<const std::vector<std::unordered_set<std::string>>>(
                    topologyVectorRouteOnly || topologyVectorAugment
                        ? topologySession.roadExpandedDocumentHashGroups
                        : std::vector<std::unordered_set<std::string>>{});
            auto topologyRoadQuotas =
                allocateBalancedRouteQuotas(*topologyRoadDocumentGroups, topologyVectorResultLimit);

            // Decide whether to narrow vector search to Tier 1 candidates
            // Narrow if: config enabled AND Tier 1 has enough candidates
            const bool shouldNarrow =
                workingConfig.tieredNarrowVectorSearch &&
                baselineTier2Candidates->size() >= workingConfig.tieredMinCandidates;

            std::size_t vectorSearchCandidateBudget = 0;
            std::size_t vectorSearchDistanceEvaluationBudget = vectorSearchCandidateBudget;
            if (request.vectorDb) {
                const auto& vectorConfig = request.vectorDb->getConfig();
                const auto vectorCount = request.vectorDb->getVectorCount();
                switch (vectorConfig.search_engine) {
                    case vector::VectorSearchEngine::Vec0L2:
                        vectorSearchCandidateBudget =
                            vectorConfig.vec0_phss_enabled
                                ? std::min(vectorCount, std::max(outcome.effectiveVectorMaxResults,
                                                                 vectorConfig.vec0_phss_candidates))
                                : vectorCount;
                        vectorSearchDistanceEvaluationBudget =
                            vectorSearchCandidateBudget +
                            std::min(vectorSearchCandidateBudget,
                                     outcome.effectiveVectorMaxResults);
                        break;
                    case vector::VectorSearchEngine::SimeonPqAdc:
                        vectorSearchCandidateBudget = vectorCount;
                        vectorSearchDistanceEvaluationBudget =
                            vectorCount +
                            std::min(vectorCount, outcome.effectiveVectorMaxResults *
                                                      vectorConfig.simeon_pq_rerank_factor);
                        break;
                    case vector::VectorSearchEngine::ExactScan:
                        vectorSearchCandidateBudget = vectorCount;
                        vectorSearchDistanceEvaluationBudget = vectorCount;
                        break;
                }
            }
            setDebug(response.debugStats, metrics::kVectorSearchCandidateBudget,
                     std::to_string(vectorSearchCandidateBudget));
            setDebug(response.debugStats, metrics::kVectorSearchResultBudget,
                     std::to_string(outcome.effectiveVectorMaxResults));
            setDebug(response.debugStats, metrics::kVectorSearchDistanceEvaluationBudget,
                     std::to_string(vectorSearchDistanceEvaluationBudget));

            recordTopologyRoutingDebug(
                response, workingConfig, topologyRoutingMode, topologySession, topologySkipReason,
                tier2Candidates.size(),
                TopologyRoutingDebugOptions{.shadowEvaluation = topologyVectorShadow,
                                            .includeDetailedTrace = request.stageTraceEnabled});
            setDebugBool(response.debugStats, metrics::kTopologyWeakQueryNarrowApplied,
                         topologyWeakQueryNarrowApplied);

            traceCollector.recordStageCounter("vector", "budget_guard_skip", 0);
            traceCollector.recordStageCounter("vector", "budget_guard_cap_applied",
                                              semanticBudgetCapApplied ? 1 : 0);
            traceCollector.recordStageCounter("vector", "should_narrow_applied",
                                              shouldNarrow ? 1 : 0);
            traceCollector.recordStageCounter(
                "vector", "candidate_budget",
                static_cast<std::int64_t>(vectorSearchCandidateBudget));
            traceCollector.recordStageCounter(
                "vector", "distance_evaluation_budget",
                static_cast<std::int64_t>(vectorSearchDistanceEvaluationBudget));
            traceCollector.recordStageCounter(
                "vector", "effective_max_results",
                static_cast<std::int64_t>(outcome.effectiveVectorMaxResults));
            traceCollector.recordStageCounter("vector", "weak_query_fanout_boost_applied",
                                              outcome.weakQueryFanoutBoostApplied ? 1 : 0);
            traceCollector.recordStageCounter("vector", "tier2_candidates_size",
                                              static_cast<std::int64_t>(tier2Candidates.size()));
            traceCollector.recordStageCounter("vector", "tier1_text_hits",
                                              static_cast<std::int64_t>(tier1TextHits));
            traceCollector.recordStageCounter(
                "vector", "tier1_top_text_score_milli",
                static_cast<std::int64_t>(
                    std::llround(static_cast<double>(tier1TopTextScore) * 1000.0)));

            std::size_t topologyVectorGlobalFillCount = 0;
            // Owned by the posted vector work and adopted into `vectorStage` only once the
            // component has finished, so the work never writes into this frame: the request is
            // moved into the lambda, and the query wrapper, its config and its relaxed-retry stats
            // live in the shared state rather than in frame locals or the engine.
            std::shared_ptr<VectorStageState> vectorStageState;
            if (queryEmbedding.has_value() && request.vectorDb && !hasVectorTierDimMismatch()) {
                vectorStageState = std::make_shared<VectorStageState>();
                vectorStageState->config = workingConfig;
                vectorStageState->relaxedRetryEnabled = request.relaxedVectorRetryEnabled;
                VectorStageRequest vectorStageRequest;
                vectorStageRequest.queryEmbedding = queryEmbedding.value();
                auto baseQueryVector = makeQueryVectorWithRelaxedRetry(
                    request.metadataRepo, request.vectorDb, vectorStageState->config,
                    vectorStageState->relaxedRetryEnabled, vectorStageState->relaxedRetry);
                const bool adoptPrefetch =
                    prefetchedGlobalVectorFuture.valid() && prefetchedGlobalVector != nullptr &&
                    outcome.effectiveVectorMaxResults == prefetchedVectorLimit;
                if (adoptPrefetch) {
                    auto sharedPrefetchFuture = std::make_shared<std::future<void>>(
                        std::move(prefetchedGlobalVectorFuture));
                    vectorStageRequest.queryVector =
                        [baseQueryVector = std::move(baseQueryVector),
                         prefetchFuture = std::move(sharedPrefetchFuture),
                         prefetchState = prefetchedGlobalVector, stageState = vectorStageState,
                         prefetchLimit = prefetchedVectorLimit](
                            const std::vector<float>& emb, std::size_t limit,
                            const std::unordered_set<std::string>* candidates,
                            vector::VectorSearchDiagnostics* diagnostics,
                            vector::CandidateFilterMode candidateFilterMode)
                        -> Result<std::vector<ComponentResult>> {
                        if (candidates == nullptr && limit == prefetchLimit &&
                            candidateFilterMode == vector::CandidateFilterMode::BackendDefault &&
                            prefetchFuture && prefetchFuture->valid()) {
                            prefetchFuture->get();
                            if (prefetchState->executed) {
                                stageState->relaxedRetry = prefetchState->relaxedRetry;
                                if (diagnostics != nullptr) {
                                    *diagnostics = prefetchState->diag;
                                }
                                return std::move(prefetchState->results);
                            }
                        }
                        return baseQueryVector(emb, limit, candidates, diagnostics,
                                               candidateFilterMode);
                    };
                } else {
                    vectorStageRequest.queryVector = std::move(baseQueryVector);
                }
                vectorStageRequest.baselineCandidates = baselineTier2Candidates;
                vectorStageRequest.shadow = topologyVectorShadow;
                vectorStageRequest.augment = topologyVectorAugment;
                vectorStageRequest.routeOnly = topologyVectorRouteOnly;
                vectorStageRequest.filterEligible = topologyVectorFilterEligible;
                vectorStageRequest.allowedSetAnnEligible = topologyVectorAllowedSetAnnEligible;
                vectorStageRequest.narrowToBaseline = shouldNarrow;
                vectorStageRequest.stageTraceEnabled = request.stageTraceEnabled;
                vectorStageRequest.backendSupportsRoutedCandidates =
                    vectorBackendSupportsRoutedCandidates;
                vectorStageRequest.backendSupportsAllowedSetAnn =
                    vectorBackendSupportsAllowedSetAnn;
                vectorStageRequest.maxResults = outcome.effectiveVectorMaxResults;
                vectorStageRequest.routedResultLimit = topologyVectorResultLimit;
                vectorStageRequest.routeQuotas = std::move(topologyRouteQuotas);
                vectorStageRequest.routeWorkBudget = workingConfig.topologyRouteWorkBudget;
                vectorStageRequest.certificate = topologyRouteCertificate;
                vectorStageRequest.allowedDocuments = topologyRouteAllowedDocuments;
                vectorStageRequest.allowedDocumentGroups = topologyRouteAllowedDocumentGroups;
                vectorStageRequest.roadDocumentGroups = topologyRoadDocumentGroups;
                vectorStageRequest.roadQuotas = std::move(topologyRoadQuotas);
                vectorStageRequest.roadResultLimit = topologyVectorResultLimit;
                if (topologyVectorRouteOnly || topologyVectorAugment) {
                    vectorStageRequest.roadWalkWindow = topologySession.roadWalkWindowRequested;
                    vectorStageRequest.roadWalkIndex = topologySession.roadWalkIndex;
                }
                // Capture `state` before `stageReq` so `stageReq` (whose `queryVector` holds
                // references into `*state`) destroys before `state`.
                fanout.vector = schedule(
                    "vector", workingConfig.vectorWeight, stats.vectorQueries,
                    stats.avgVectorTimeMicros,
                    [state = vectorStageState, stageReq = std::move(vectorStageRequest)]() {
                        YAMS_ZONE_SCOPED_N("component::vector");
                        state->outcome = runVectorCandidateStage(stageReq);
                        return std::move(state->outcome.results);
                    });

                fanout.entityVector = schedule(
                    "entity_vector", workingConfig.entityVectorWeight, stats.entityVectorQueries,
                    stats.avgEntityVectorTimeMicros,
                    [repo = request.metadataRepo, vdb = request.vectorDb,
                     embedding = queryEmbedding.value(), config = workingConfig,
                     limit = outcome.effectiveEntityVectorMaxResults]() {
                        YAMS_ZONE_SCOPED_N("component::entity_vector");
                        return queryEntityVectorsPipeline(repo, vdb, embedding, config, limit);
                    });
            } else if (hasVectorTierDimMismatch()) {
                markVectorTierDimMismatch();
            }

            if (request.kgStore) {
                if (workingConfig.graphUseQueryConcepts && workingConfig.waitForConceptExtraction) {
                    materializeConcepts(true);
                }
                fanout.kg = schedule(
                    "kg", workingConfig.kgWeight, stats.kgQueries, stats.avgKgTimeMicros,
                    [repo = request.metadataRepo, kgStore = request.kgStore, queryText = query,
                     limit = workingConfig.kgMaxResults,
                     queryConcepts = outcome.conceptSession.concepts]() {
                        YAMS_ZONE_SCOPED_N("component::kg");
                        return queryKnowledgeGraph(repo, kgStore, queryText, limit, &queryConcepts);
                    });
            }

            // Collect Tier 2 results (always collect, never skip)
            const auto vectorStatus =
                collectIf(fanout.vector, "vector", stats.vectorQueries, stats.avgVectorTimeMicros);
            // Adopt the stage state only when the posted work has finished (its future was ready,
            // with a result or an error). After a timeout or cancellation the work may still be
            // running and keeps writing into its own state, which is dropped with the shared_ptr;
            // `vectorStage` then stays default-valued, so the diagnostics merge and the route-work
            // application below are no-ops.
            if (vectorStageState && (vectorStatus == ComponentStatus::Success ||
                                     vectorStatus == ComponentStatus::Failed)) {
                vectorStage = std::move(vectorStageState->outcome);
                outcome.relaxedVectorRetryStats = vectorStageState->relaxedRetry;
            }
            // vector_search_* reports the global queries plus committed (Narrow) or unioned
            // (Augment) routed queries. Shadow's routed query is counterfactual: it feeds the
            // route-work record only.
            if (vectorStage.globalDiag.accumulatedSamples > 0) {
                mergeVectorSearchDiagnostics(outcome.vectorSearchDiagnostics,
                                             vectorStage.globalDiag);
            }
            if (!topologyVectorShadow && vectorStage.routedDiag.accumulatedSamples > 0) {
                mergeVectorSearchDiagnostics(outcome.vectorSearchDiagnostics,
                                             vectorStage.routedDiag);
            }
            if (vectorStage.routeWork.has_value()) {
                topologySession.certificate.work = vectorStage.routeWork->work;
                topologySession.certificate.admission.work = vectorStage.routeWork->admissionWork;
            }
            collectIf(fanout.entityVector, "entity_vector", stats.entityVectorQueries,
                      stats.avgEntityVectorTimeMicros);
            collectIf(fanout.kg, "kg", stats.kgQueries, stats.avgKgTimeMicros);
            if (cancellationRequested()) {
                waitForBackgroundPreparation();
                return Error{ErrorCode::OperationCancelled, "Search request canceled"};
            }
            topologyWeakQueryNarrowApplied = vectorStage.filterApplied;
            recordTopologyRouteAdmissionDebug(response, topologySession);
            // Certification is read after the observed route work has been applied above. The
            // candidate source is the stage's own report; "none" means no vector leg was scheduled.
            setDebugBool(response.debugStats, metrics::kTopologyRouteCertified,
                         topologySession.certificate.action() == TopologyRouteAction::Narrow);
            setDebug(response.debugStats, metrics::kVectorCandidateSourceEffective,
                     queryEmbedding.has_value() && request.vectorDb && !hasVectorTierDimMismatch()
                         ? vectorCandidateSourceToString(vectorStage.candidateSource)
                         : "none");
            setDebugBool(response.debugStats, metrics::kTopologyWeakQueryNarrowApplied,
                         topologyWeakQueryNarrowApplied);
            setDebugBool(response.debugStats, metrics::kTopologyVectorFilterApplied,
                         vectorStage.filterApplied);
            setDebugBool(response.debugStats, metrics::kTopologyVectorFilterFallback,
                         vectorStage.filterFallback);
            setDebug(response.debugStats, metrics::kTopologyVectorFilterMatched,
                     std::to_string(vectorStage.filterMatched));
            setDebug(response.debugStats, metrics::kTopologyVectorFilterRemoved,
                     std::to_string(vectorStage.filterRemoved));
            setDebugBool(response.debugStats, metrics::kTopologyVectorAllowedSetAnnApplied,
                         vectorStage.allowedSetAnnApplied);
            setDebugBool(response.debugStats, metrics::kTopologyVectorAllowedSetAnnFallback,
                         vectorStage.allowedSetAnnFallback);
            setDebug(response.debugStats, metrics::kTopologyVectorGlobalFillCount,
                     std::to_string(topologyVectorGlobalFillCount));
            if (topologySession.roadHopsRequested > 0) {
                setDebug(response.debugStats, metrics::kTopologyRoadCandidatesAdded,
                         std::to_string(vectorStage.roadResultsAdded));
            }
            if (topologySession.roadWalkWindowRequested > 0) {
                setDebug(response.debugStats, metrics::kTopologyRoadWalkWindowApplied,
                         std::to_string(vectorStage.roadWalkWindowApplied));
                setDebug(response.debugStats, metrics::kTopologyRoadWalkAnchors,
                         std::to_string(vectorStage.roadWalkAnchors));
                setDebug(response.debugStats, metrics::kTopologyRoadWalkCandidatesAdded,
                         std::to_string(vectorStage.roadWalkResultsAdded));
            }
            setDebugBool(response.debugStats, metrics::kTopologyCandidateRescueAttempted,
                         vectorStage.rescueAttempted);
            setDebugBool(response.debugStats, metrics::kTopologyCandidateRescueApplied,
                         vectorStage.rescueApplied);
            setDebug(response.debugStats, metrics::kTopologyCandidateRescueAddedCandidates,
                     std::to_string(vectorStage.rescueAdded));
            setDebug(response.debugStats, metrics::kTopologyCandidateRescueNovelCandidates,
                     std::to_string(vectorStage.rescueNovel));
            setDebug(response.debugStats, metrics::kTopologyCandidateRescueEvidenceRescues,
                     std::to_string(vectorStage.evidenceRescues));
            setDebug(response.debugStats, metrics::kTopologyCandidateRescueDuplicateCandidates,
                     std::to_string(vectorStage.rescueDuplicates));
            setDebug(response.debugStats, metrics::kTopologyShadowRetainedCandidates,
                     std::to_string(vectorStage.shadowRetainedCandidates));
            setDebug(response.debugStats, metrics::kTopologyShadowRemovedCandidates,
                     std::to_string(vectorStage.shadowRemovedCandidates));
            if (request.stageTraceEnabled) {
                setDebug(response.debugStats, metrics::kTopologyShadowRetainedCandidateDocIds,
                         joinWithTab(vectorStage.shadowRetainedDocIds));
                setDebug(response.debugStats, metrics::kTopologyShadowRemovedCandidateDocIds,
                         joinWithTab(vectorStage.shadowRemovedDocIds));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueAddedCandidateHashes,
                         joinWithTab(vectorStage.rescueAddedHashes));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueAddedCandidateDocIds,
                         joinWithTab(vectorStage.rescueAddedDocIds));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueNovelCandidateHashes,
                         joinWithTab(vectorStage.rescueNovelHashes));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueNovelCandidateDocIds,
                         joinWithTab(vectorStage.rescueNovelDocIds));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueEvidenceRescueHashes,
                         joinWithTab(vectorStage.evidenceRescueHashes));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueEvidenceRescueDocIds,
                         joinWithTab(vectorStage.evidenceRescueDocIds));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueScoredCandidateDocIds,
                         joinWithTab(vectorStage.rescueScoredDocIds));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactScoredCandidateDocIds,
                         joinWithTab(vectorStage.rescueExactScoredDocIds));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactScoredCandidateRows,
                         vectorStage.rescueExactScoredRows);
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactCandidateHashesRequested,
                         std::to_string(vectorStage.rescueExactCandidateHashesRequested));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactRowsVisitedStatus,
                         vectorStage.rescueExactRowsVisitedObserved ? "observed" : "unavailable");
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueExactRowsVisited,
                         std::to_string(vectorStage.rescueExactRowsVisited));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactDistanceEvaluationsStatus,
                         vectorStage.rescueExactDistanceEvaluationsObserved ? "observed"
                                                                            : "unavailable");
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactDistanceEvaluations,
                         std::to_string(vectorStage.rescueExactDistanceEvaluations));
                setDebug(response.debugStats, metrics::kTopologyCandidateRescueExactReturnedRows,
                         std::to_string(vectorStage.rescueExactReturnedRows));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactMatchedDocuments,
                         std::to_string(vectorStage.rescueExactMatchedDocumentHashes.size()));
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactMatchedDocumentHashes,
                         joinWithTab(vectorStage.rescueExactMatchedDocumentHashes));
                const auto topologyCandidateRescueExactMatchedDocumentDocIds =
                    resolveDocumentIdsForTrace(request.metadataRepo,
                                               vectorStage.rescueExactMatchedDocumentHashes);
                setDebug(response.debugStats,
                         metrics::kTopologyCandidateRescueExactMatchedDocumentDocIds,
                         joinWithTab(topologyCandidateRescueExactMatchedDocumentDocIds));
            }
            traceCollector.recordStageCounter("vector", "topology_filter_applied",
                                              vectorStage.filterApplied ? 1 : 0);
            traceCollector.recordStageCounter("vector", "topology_filter_fallback",
                                              vectorStage.filterFallback ? 1 : 0);
            traceCollector.recordStageCounter("vector", "topology_filter_removed",
                                              static_cast<std::int64_t>(vectorStage.filterRemoved));
            traceCollector.recordStageCounter("vector", "topology_allowed_set_ann_applied",
                                              vectorStage.allowedSetAnnApplied ? 1 : 0);
            traceCollector.recordStageCounter("vector", "topology_allowed_set_ann_fallback",
                                              vectorStage.allowedSetAnnFallback ? 1 : 0);
            traceCollector.recordStageCounter(
                "vector", "topology_global_fill_count",
                static_cast<std::int64_t>(topologyVectorGlobalFillCount));
            traceCollector.recordStageCounter("vector", "topology_candidate_rescue_added",
                                              static_cast<std::int64_t>(vectorStage.rescueAdded));
            traceCollector.recordStageCounter("vector", "topology_candidate_rescue_novel",
                                              static_cast<std::int64_t>(vectorStage.rescueNovel));
            traceCollector.recordStageCounter(
                "vector", "topology_candidate_evidence_rescues",
                static_cast<std::int64_t>(vectorStage.evidenceRescues));
        }
    } else {
        auto runSequential = [&](auto queryFn, const char* name, float weight,
                                 std::atomic<uint64_t>& queryCount,
                                 std::atomic<uint64_t>& avgTime) {
            if (weight <= 0.0f) {
                skipped.push_back(name);
                traceCollector.markStageSkipped(name, "disabled_by_weight");
                return;
            }

            traceCollector.markStageAttempted(name);
            YAMS_ZONE_SCOPED_DYN(name, std::char_traits<char>::length(name));
            auto start = std::chrono::steady_clock::now();
            auto results = queryFn();
            auto end = std::chrono::steady_clock::now();
            auto duration =
                std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();

            componentTiming[name] = duration;

            if (results) {
                traceCollector.markStageResult(name, results.value(), duration,
                                               !results.value().empty());
                if (!results.value().empty()) {
                    allComponentResults.insert(allComponentResults.end(), results.value().begin(),
                                               results.value().end());
                    contributing.push_back(name);
                }
                queryCount.fetch_add(1, std::memory_order_relaxed);
                avgTime.store(duration, std::memory_order_relaxed);
            } else {
                failed.push_back(name);
                traceCollector.markStageFailure(name, duration);
            }
        };

        runSequential(
            [&]() {
                return queryFullText(request.metadataRepo, request.kgStore, request.simeonLexical,
                                     query, request.intent, workingConfig,
                                     workingConfig.textMaxResults, &outcome.textExpansionStats,
                                     &graphExpansionTerms, &outcome.simeonRouteRecipe);
            },
            "text", workingConfig.textWeight, stats.textQueries, stats.avgTextTimeMicros);

        runSequential(
            [&]() {
                return queryPathTree(request.metadataRepo, query, workingConfig.pathTreeMaxResults);
            },
            "path", workingConfig.pathTreeWeight, stats.pathTreeQueries,
            stats.avgPathTreeTimeMicros);

        if (!params.tags.empty()) {
            runSequential(
                [&]() {
                    return queryTags(request.metadataRepo, params.tags, params.matchAllTags,
                                     workingConfig.tagMaxResults);
                },
                "tag", workingConfig.tagWeight, stats.tagQueries, stats.avgTagTimeMicros);
        }

        runSequential(
            [&]() {
                return queryMetadata(request.metadataRepo, query, metadataFilters,
                                     workingConfig.metadataMaxResults);
            },
            "metadata", workingConfig.metadataWeight, stats.metadataQueries,
            stats.avgMetadataTimeMicros);

        const bool strongBudgetLexical =
            semanticBudgetActive && recordSemanticBudgetLexicalEvidence(allComponentResults);
        if (semanticBudgetActive && strongBudgetLexical) {
            const std::string semanticTierSkipReason = "budget_guard_strong_lexical";
            response.debugStats["semantic_budget_skip_reason"] = semanticTierSkipReason;
            skipped.push_back("kg");
            traceCollector.markStageSkipped("kg", semanticTierSkipReason);
        }
        {
            if (request.kgStore && !(semanticBudgetActive && strongBudgetLexical)) {
                if (workingConfig.graphUseQueryConcepts && workingConfig.waitForConceptExtraction) {
                    materializeConcepts(true);
                }
                runSequential(
                    [&]() {
                        return queryKnowledgeGraph(request.metadataRepo, request.kgStore, query,
                                                   workingConfig.kgMaxResults,
                                                   &outcome.conceptSession.concepts);
                    },
                    "kg", workingConfig.kgWeight, stats.kgQueries, stats.avgKgTimeMicros);
            }

            // Await embedding after lexical stages if budgeted, otherwise it may already be ready.
            awaitEmbedding();
            if (queryEmbedding.has_value() && request.vectorDb && !hasVectorTierDimMismatch()) {
                outcome.effectiveVectorMaxResults = workingConfig.vectorMaxResults;
                outcome.effectiveEntityVectorMaxResults = workingConfig.entityVectorMaxResults;
                if (semanticBudgetActive) {
                    outcome.effectiveVectorMaxResults = std::min(
                        outcome.effectiveVectorMaxResults,
                        std::max<std::size_t>(1, workingConfig.semanticBudgetVectorMaxResults));
                    outcome.effectiveEntityVectorMaxResults =
                        std::min(outcome.effectiveEntityVectorMaxResults,
                                 std::max<std::size_t>(
                                     1, workingConfig.semanticBudgetEntityVectorMaxResults));
                    response.debugStats["semantic_budget_vector_cap"] =
                        std::to_string(outcome.effectiveVectorMaxResults);
                    response.debugStats["semantic_budget_entity_vector_cap"] =
                        std::to_string(outcome.effectiveEntityVectorMaxResults);
                }
                runSequential(
                    [&]() {
                        return queryVectorWithRelaxedRetry(
                            queryEmbedding.value(), outcome.effectiveVectorMaxResults, nullptr,
                            &outcome.vectorSearchDiagnostics);
                    },
                    "vector", workingConfig.vectorWeight, stats.vectorQueries,
                    stats.avgVectorTimeMicros);

                runSequential(
                    [&]() {
                        return queryEntityVectorsPipeline(request.metadataRepo, request.vectorDb,
                                                          queryEmbedding.value(), workingConfig,
                                                          outcome.effectiveEntityVectorMaxResults);
                    },
                    "entity_vector", workingConfig.entityVectorWeight, stats.entityVectorQueries,
                    stats.avgEntityVectorTimeMicros);

            } else if (hasVectorTierDimMismatch()) {
                markVectorTierDimMismatch();
            }
            // The sequential path runs the plain global vector query; topology routing never
            // narrows or replaces it here.
            setDebugBool(response.debugStats, metrics::kTopologyRouteCertified, false);
            setDebug(response.debugStats, metrics::kVectorCandidateSourceEffective,
                     queryEmbedding.has_value() && request.vectorDb && !hasVectorTierDimMismatch()
                         ? "ann"
                         : "none");
        }
    }

    if (workingConfig.enableGraphQueryExpansion && request.kgStore && request.metadataRepo &&
        !allComponentResults.empty()) {
        const auto seedDocs =
            collectGraphSeedDocs(allComponentResults, workingConfig.graphExpansionMaxSeeds * 2);
        outcome.docSeedGraphTerms = generateGraphExpansionTermsFromDocuments(
            request.kgStore, query, outcome.conceptSession.concepts, seedDocs,
            GraphExpansionConfig{.maxTerms = workingConfig.graphExpansionMaxTerms,
                                 .maxSeeds = workingConfig.graphExpansionMaxSeeds,
                                 .maxNeighbors = workingConfig.graphMaxNeighbors});
        outcome.graphDocExpansionTermCount = outcome.docSeedGraphTerms.size();

        if (!outcome.docSeedGraphTerms.empty()) {
            std::unordered_set<std::string> existingDocIds;
            existingDocIds.reserve(allComponentResults.size() * 2);
            for (const auto& comp : allComponentResults) {
                const auto docId = documentIdForTrace(comp.filePath, comp.documentHash);
                if (!docId.empty()) {
                    existingDocIds.insert(docId);
                }
            }

            const auto graphDocStats = appendGraphDocumentExpansionTerms(
                request.metadataRepo, workingConfig, outcome.docSeedGraphTerms, existingDocIds,
                allComponentResults, &outcome.textExpansionStats);
            outcome.graphDocExpansionFtsHitCount += graphDocStats.rawHitCount;
            outcome.graphDocExpansionFtsAddedCount += graphDocStats.addedCount;

            if (outcome.graphDocExpansionFtsAddedCount > 0) {
                contributing.push_back("graph_doc_text");
            }
            spdlog::debug(
                "graph_doc_text: seed_docs={} terms={} raw_hits={} added={} for query '{}'",
                seedDocs.size(), outcome.docSeedGraphTerms.size(),
                outcome.graphDocExpansionFtsHitCount, outcome.graphDocExpansionFtsAddedCount,
                query.substr(0, 60));
        }
    }

    // ============================================================================
    // Auxiliary vector expansion: sub-phrases and graph-derived labels both run additional
    // vector searches and merge into the vector component before fusion.
    // ============================================================================
    if ((workingConfig.enableMultiVectorQuery || workingConfig.enableGraphQueryExpansion) &&
        queryEmbedding.has_value() && request.vectorDb && request.embeddingGen) {
        YAMS_ZONE_SCOPED_N("multi_vector::sub_phrase_search");
        auto mvStart = std::chrono::steady_clock::now();

        auto subPhrases = generateQuerySubPhrases(request.metadataRepo, query,
                                                  workingConfig.multiVectorMaxPhrases);
        if (!workingConfig.enableMultiVectorQuery) {
            subPhrases.clear();
        }
        outcome.multiVectorGeneratedPhrases = subPhrases.size();
        if (!graphExpansionMaterialized) {
            materializeGraphExpansionTerms(workingConfig.waitForConceptExtraction);
        }
        auto graphTerms = graphExpansionTerms;
        for (const auto& term : outcome.docSeedGraphTerms) {
            auto it = std::find_if(graphTerms.begin(), graphTerms.end(), [&](const auto& existing) {
                return existing.text == term.text;
            });
            if (it == graphTerms.end()) {
                graphTerms.push_back(term);
            } else {
                it->score = std::max(it->score, term.score);
            }
        }
        std::stable_sort(graphTerms.begin(), graphTerms.end(),
                         [](const auto& a, const auto& b) { return a.score > b.score; });
        if (graphTerms.size() > workingConfig.graphExpansionMaxTerms) {
            graphTerms.resize(workingConfig.graphExpansionMaxTerms);
        }
        if (!workingConfig.enableGraphQueryExpansion ||
            outcome.textExpansionStats.graphExpansionFtsAddedCount == 0) {
            graphTerms.clear();
        }
        outcome.graphVectorGeneratedTerms = graphTerms.size();
        size_t multiVecHits = 0;
        size_t baseVectorCount = 0;

        if (!subPhrases.empty() || !graphTerms.empty()) {
            spdlog::debug("multi_vector: generated {} sub-phrases from query '{}'",
                          subPhrases.size(), query.substr(0, 60));
            spdlog::debug("graph_vector: generated {} graph terms from query '{}'",
                          graphTerms.size(), query.substr(0, 60));

            std::vector<AuxiliaryVectorCandidateBatch> subPhraseCandidates;
            subPhraseCandidates.reserve(subPhrases.size());
            std::vector<AuxiliaryVectorCandidateBatch> graphTermCandidates;
            graphTermCandidates.reserve(graphTerms.size());

            for (size_t pi = 0; pi < subPhrases.size(); ++pi) {
                try {
                    auto subEmbedding = request.embeddingGen->generateEmbedding(subPhrases[pi]);
                    if (subEmbedding.empty()) {
                        continue;
                    }

                    auto subResults = queryVectorIndexPipeline(
                        request.metadataRepo, request.vectorDb, subEmbedding, workingConfig,
                        workingConfig.vectorMaxResults);
                    if (!subResults || subResults.value().empty()) {
                        continue;
                    }
                    subPhraseCandidates.push_back({.query = subPhrases[pi],
                                                   .queryIndex = pi,
                                                   .candidates = std::move(subResults.value())});
                } catch (const std::exception& e) {
                    spdlog::warn("multi_vector: sub-phrase embedding failed for '{}': {}",
                                 subPhrases[pi], e.what());
                }
            }

            for (size_t gi = 0; gi < graphTerms.size(); ++gi) {
                try {
                    auto graphEmbedding =
                        request.embeddingGen->generateEmbedding(graphTerms[gi].text);
                    if (graphEmbedding.empty()) {
                        continue;
                    }
                    auto graphResults = queryVectorIndexPipeline(
                        request.metadataRepo, request.vectorDb, graphEmbedding, workingConfig,
                        workingConfig.vectorMaxResults);
                    if (!graphResults || graphResults.value().empty()) {
                        continue;
                    }
                    graphTermCandidates.push_back({.query = graphTerms[gi].text,
                                                   .queryIndex = gi,
                                                   .weight = graphTerms[gi].score,
                                                   .candidates = std::move(graphResults.value())});
                } catch (const std::exception& e) {
                    spdlog::warn("graph_vector: term embedding failed for '{}': {}",
                                 graphTerms[gi].text, e.what());
                }
            }

            auto merged = mergeAuxiliaryVectorCandidates(
                std::move(allComponentResults), std::move(subPhraseCandidates),
                std::move(graphTermCandidates), workingConfig);
            allComponentResults = std::move(merged.components);
            baseVectorCount = merged.stats.baseVectorCount;
            outcome.multiVectorPhraseHits = merged.stats.multiVectorRawHitCount;
            multiVecHits = merged.stats.multiVectorMergedCount;
            outcome.multiVectorAddedNewCount = merged.stats.multiVectorAddedNewCount;
            outcome.multiVectorReplacedBaseCount = merged.stats.multiVectorReplacedBaseCount;
            outcome.graphVectorRawHitCount = merged.stats.graphVectorRawHitCount;
            outcome.graphVectorAddedNewCount = merged.stats.graphVectorAddedNewCount;
            outcome.graphVectorReplacedBaseCount = merged.stats.graphVectorReplacedBaseCount;
            outcome.graphVectorBlockedUncorroboratedCount =
                merged.stats.graphVectorBlockedUncorroboratedCount;
            outcome.graphVectorBlockedMissingTextAnchorCount =
                merged.stats.graphVectorBlockedMissingTextAnchorCount;
            outcome.graphVectorBlockedMissingBaselineTextAnchorCount =
                merged.stats.graphVectorBlockedMissingBaselineTextAnchorCount;
        }

        auto mvEnd = std::chrono::steady_clock::now();
        auto mvDuration =
            std::chrono::duration_cast<std::chrono::microseconds>(mvEnd - mvStart).count();
        componentTiming["multi_vector"] = mvDuration;
        if (multiVecHits > 0) {
            contributing.push_back("multi_vector");
        }
        if (outcome.graphVectorAddedNewCount > 0 || outcome.graphVectorReplacedBaseCount > 0) {
            contributing.push_back("graph_vector");
        }
        std::vector<ComponentResult> traceMultiVectorResults;
        for (const auto& comp : allComponentResults) {
            if (comp.source == ComponentResult::Source::Vector ||
                comp.source == ComponentResult::Source::EntityVector ||
                comp.source == ComponentResult::Source::GraphVector) {
                traceMultiVectorResults.push_back(comp);
            }
        }
        traceCollector.markStageResult("multi_vector", traceMultiVectorResults, mvDuration,
                                       multiVecHits > 0 || outcome.graphVectorAddedNewCount > 0 ||
                                           outcome.graphVectorReplacedBaseCount > 0);
        spdlog::debug(
            "multi_vector: merged {} vector updates from {} sub-phrases "
            "(raw_hits={}, added={}, replaced={}, base_vectors={}, final_components={}) in {}us",
            multiVecHits, subPhrases.size(), outcome.multiVectorPhraseHits,
            outcome.multiVectorAddedNewCount, outcome.multiVectorReplacedBaseCount, baseVectorCount,
            allComponentResults.size(), mvDuration);
        spdlog::debug(
            "graph_vector: merged graph terms={} raw_hits={} added={} replaced={} in {}us",
            graphTerms.size(), outcome.graphVectorRawHitCount, outcome.graphVectorAddedNewCount,
            outcome.graphVectorReplacedBaseCount, mvDuration);
    }

    return outcome;
}

} // namespace yams::search::detail
