#include "search_lexical_pipeline_internal.h"

#include <spdlog/spdlog.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/lexical_scoring.h>
#include <yams/search/query_expansion.h>
#include <yams/search/query_text_utils.h>
#include <yams/search/search_tracing.h>
#include <yams/search/simeon_lexical_backend.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <optional>

namespace yams::search::detail {

void appendLexicalBatchAtRank(const std::string& query, QueryIntent queryIntent,
                              const SearchEngineConfig& config,
                              const yams::metadata::SearchResults& searchResults,
                              float scorePenalty, bool dedupe,
                              std::unordered_set<std::string>* seenHashes,
                              ComponentResult::Source source, std::vector<ComponentResult>& results,
                              QueryExpansionStats* expansionStats, size_t startRank);

void appendLexicalBatch(const std::string& query, QueryIntent queryIntent,
                        const SearchEngineConfig& config,
                        const yams::metadata::SearchResults& searchResults, float scorePenalty,
                        bool dedupe, std::unordered_set<std::string>* seenHashes,
                        ComponentResult::Source source, std::vector<ComponentResult>& results,
                        QueryExpansionStats* expansionStats) {
    appendLexicalBatchAtRank(query, queryIntent, config, searchResults, scorePenalty, dedupe,
                             seenHashes, source, results, expansionStats, results.size());
}

void appendLexicalBatchAtRank(const std::string& query, QueryIntent queryIntent,
                              const SearchEngineConfig& config,
                              const yams::metadata::SearchResults& searchResults,
                              float scorePenalty, bool dedupe,
                              std::unordered_set<std::string>* seenHashes,
                              ComponentResult::Source source, std::vector<ComponentResult>& results,
                              QueryExpansionStats* expansionStats, size_t startRank) {
    detail::LexicalScoringInputs inputs;
    inputs.candidates = std::span<const yams::metadata::SearchResult>(searchResults.results.data(),
                                                                      searchResults.results.size());
    inputs.query = query;
    inputs.intent = queryIntent;
    inputs.applyIntentAdaptiveWeighting = config.enableIntentAdaptiveWeighting;
    inputs.applyFilenameBoost = true;
    inputs.includeDebugInfo = false;
    inputs.bm25NormDivisor = config.bm25NormDivisor;
    inputs.penalty = scorePenalty;
    inputs.sourceTag = source;
    inputs.startRank = startRank;
    if (source == ComponentResult::Source::GraphText) {
        constexpr float kGraphTextMinAdmissionScore = 0.0010f;
        inputs.admissionMinScore = kGraphTextMinAdmissionScore;
    }

    auto scored = detail::scoreLexicalBatch(inputs);
    if (expansionStats != nullptr && scored.admissionDroppedCount > 0) {
        expansionStats->graphTextBlockedLowScoreCount += scored.admissionDroppedCount;
    }

    for (auto& opt : scored.results) {
        if (!opt) {
            continue;
        }
        if (dedupe && seenHashes != nullptr && seenHashes->contains(opt->documentHash)) {
            continue;
        }
        if (seenHashes != nullptr) {
            seenHashes->insert(opt->documentHash);
        }
        results.push_back(std::move(*opt));
    }
}

std::optional<yams::metadata::SearchResults>
makeSimeonLexicalResults(SimeonLexicalBackend::QuerySession* session,
                         const yams::metadata::SearchResults& searchResults,
                         std::string* lastSimeonRouteRecipe) {
    if (!session || searchResults.results.empty()) {
        return std::nullopt;
    }

    std::vector<std::int64_t> ids;
    ids.reserve(searchResults.results.size());
    for (const auto& r : searchResults.results) {
        ids.push_back(r.document.id);
    }

    auto decision = session->score(ids);
    if (!decision) {
        spdlog::debug("[simeon-lexical] score failed, keeping FTS5 scores: {}",
                      decision.error().message);
        return std::nullopt;
    }

    const auto& values = decision.value().scores;
    if (values.size() != searchResults.results.size()) {
        spdlog::warn("[simeon-lexical] score size mismatch ({} vs {}); keeping FTS5 scores",
                     values.size(), searchResults.results.size());
        return std::nullopt;
    }
    if (lastSimeonRouteRecipe != nullptr) {
        *lastSimeonRouteRecipe = decision.value().recipe_name;
    }
    auto rescored = searchResults;
    for (size_t i = 0; i < values.size(); ++i) {
        rescored.results[i].score = -static_cast<double>(values[i]);
    }
    std::sort(rescored.results.begin(), rescored.results.end(),
              [](const yams::metadata::SearchResult& a, const yams::metadata::SearchResult& b) {
                  return a.score < b.score;
              });
    return rescored;
}

void appendSimeonLexicalBatch(const std::string& query, SimeonLexicalBackend::QuerySession* session,
                              std::string* lastSimeonRouteRecipe, QueryIntent queryIntent,
                              const SearchEngineConfig& config,
                              const yams::metadata::SearchResults& searchResults,
                              float scorePenalty, std::unordered_set<std::string>& simeonSeenHashes,
                              std::vector<ComponentResult>& results,
                              QueryExpansionStats* expansionStats) {
    auto simeonResults = makeSimeonLexicalResults(session, searchResults, lastSimeonRouteRecipe);
    if (!simeonResults) {
        return;
    }
    const size_t simeonRankBase = simeonSeenHashes.size();
    appendLexicalBatchAtRank(query, queryIntent, config, *simeonResults, scorePenalty, true,
                             &simeonSeenHashes, ComponentResult::Source::SimeonText, results,
                             expansionStats, simeonRankBase);
}

std::optional<yams::metadata::SearchResults> makeDirectSimeonLexicalResults(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, SimeonLexicalBackend::QuerySession* session,
    std::string* lastSimeonRouteRecipe, size_t limit, QueryExpansionStats* expansionStats) {
    if (!metadataRepo || !session || limit == 0) {
        return std::nullopt;
    }

    auto decision = session->searchTop(limit);
    if (!decision) {
        spdlog::debug("[simeon-lexical] direct candidate search failed: {}",
                      decision.error().message);
        return std::nullopt;
    }
    if (lastSimeonRouteRecipe != nullptr) {
        *lastSimeonRouteRecipe = decision.value().recipe_name;
    }
    if (expansionStats != nullptr) {
        expansionStats->simeonDirectRawHitCount += decision.value().candidates.size();
    }

    constexpr int kSnippetChars = 240;
    std::vector<int64_t> candidateIds;
    candidateIds.reserve(decision.value().candidates.size());
    for (const auto& candidate : decision.value().candidates) {
        candidateIds.push_back(candidate.document_id);
    }

    auto fetchedResult =
        metadataRepo->batchGetDocumentsWithContentPreviewByIds(candidateIds, kSnippetChars);
    if (!fetchedResult) {
        spdlog::debug("[simeon-lexical] batch candidate hydration failed: {}",
                      fetchedResult.error().message);
        return std::nullopt;
    }
    auto& fetched = fetchedResult.value();

    yams::metadata::SearchResults direct;
    direct.query = query;
    direct.results.reserve(decision.value().candidates.size());
    for (const auto& candidate : decision.value().candidates) {
        auto it = fetched.find(candidate.document_id);
        if (it == fetched.end()) {
            continue;
        }

        yams::metadata::SearchResult row;
        row.document = std::move(it->second.first);
        row.score = -static_cast<double>(candidate.score);
        row.snippet = std::move(it->second.second);
        direct.results.push_back(std::move(row));
    }
    direct.totalCount = static_cast<int64_t>(direct.results.size());
    return direct;
}

void appendDirectSimeonLexicalBatch(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, SimeonLexicalBackend::QuerySession* session,
    std::string* lastSimeonRouteRecipe, QueryIntent queryIntent, const SearchEngineConfig& config,
    size_t limit, std::unordered_set<std::string>& seenHashes,
    std::vector<ComponentResult>& results, QueryExpansionStats* expansionStats,
    size_t startRank = 0) {
    auto directResults = makeDirectSimeonLexicalResults(
        metadataRepo, query, session, lastSimeonRouteRecipe, limit, expansionStats);
    if (!directResults || directResults->results.empty()) {
        return;
    }

    const size_t beforeAppend = results.size();
    appendLexicalBatchAtRank(query, queryIntent, config, *directResults, 1.0f, true, &seenHashes,
                             ComponentResult::Source::SimeonText, results, expansionStats,
                             startRank);
    if (expansionStats != nullptr) {
        expansionStats->simeonDirectAddedCount +=
            results.size() > beforeAppend ? results.size() - beforeAppend : 0;
    }
}

Fts5CandidatePoolStats fetchFts5CandidatePool(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    SimeonLexicalBackend::QuerySession* session, std::string* lastSimeonRouteRecipe,
    const std::string& query, QueryIntent queryIntent, const SearchEngineConfig& config,
    size_t limit, QueryExpansionStats* expansionStats, std::vector<ComponentResult>& results,
    std::unordered_set<std::string>& seenHashes, std::unordered_set<std::string>& simeonSeenHashes,
    const std::function<std::vector<std::string>(const std::string&, size_t)>& subPhraseGenerator) {
    Fts5CandidatePoolStats stats;

    // Natural-language prose and plain short queries (excluding short Code/Path lookups) rarely
    // match every term under strict implicit-AND FTS5; allow BM25 OR fallback when AND hits are
    // sparse so Source::Text stays active alongside SimeonText.
    const bool useNlOrFallback =
        config.textWeight > 0.0f &&
        (queryIntent == QueryIntent::Prose || queryIntent == QueryIntent::Mixed ||
         !isShortQueryBudgeted(queryIntent, query));
    auto fts5Results = metadataRepo->searchCandidates(query, static_cast<int>(limit), 0,
                                                      std::nullopt, useNlOrFallback);
    stats.baseFtsSucceeded = static_cast<bool>(fts5Results);
    if (!stats.baseFtsSucceeded) {
        spdlog::debug("FTS5 search failed, continuing with fallback expansion: {}",
                      fts5Results.error().message);
    }

    if (stats.baseFtsSucceeded) {
        stats.baseFtsHitCount = fts5Results.value().results.size();
        appendLexicalBatchAtRank(query, queryIntent, config, fts5Results.value(), 1.0f, true,
                                 &seenHashes, ComponentResult::Source::Text, results,
                                 expansionStats, seenHashes.size());
    }

    // Populate corpus-wide SimeonText at rank 0..limit-1 using its own dedupe set (independent of
    // FTS5 seenHashes) so FTS5 and SimeonText each preserve their true full-corpus ranks. When
    // full-corpus direct Simeon actually populated candidates, skip redundant FTS5-subset Simeon
    // rescoring (top-limit corpus-wide matches are already populated; tail FTS5 docs outside
    // top-limit can have 0 Simeon score and would only add noise and latency). If searchTop() or
    // hydration fails/returns empty, fall back to rescoring the FTS5 subset.
    bool directSimeonPopulated = false;
    if (session != nullptr && config.simeonTextWeight > 0.0f) {
        const size_t beforeDirect = simeonSeenHashes.size();
        appendDirectSimeonLexicalBatch(metadataRepo, query, session, lastSimeonRouteRecipe,
                                       queryIntent, config, limit, simeonSeenHashes, results,
                                       expansionStats, /*startRank=*/0);
        directSimeonPopulated = simeonSeenHashes.size() > beforeDirect;
    }

    if (stats.baseFtsSucceeded && !directSimeonPopulated) {
        appendSimeonLexicalBatch(query, session, lastSimeonRouteRecipe, queryIntent, config,
                                 fts5Results.value(), 1.0f, simeonSeenHashes, results,
                                 expansionStats);
    }

    if (config.enableSubPhraseExpansion &&
        stats.baseFtsHitCount < config.subPhraseExpansionMinHits) {
        const size_t maxSubPhrases = std::max<size_t>(config.multiVectorMaxPhrases, 3);
        auto subPhrases = subPhraseGenerator(query, maxSubPhrases);
        if (expansionStats != nullptr) {
            expansionStats->generatedSubPhrases = subPhrases.size();
        }

        std::vector<std::string> clauses;
        clauses.reserve(subPhrases.size());
        std::unordered_set<std::string> seenClauses;
        seenClauses.reserve(subPhrases.size());

        for (const auto& phrase : subPhrases) {
            auto tokens = tokenizeQueryTokens(phrase);
            if (tokens.size() < 2) {
                continue;
            }

            std::string clause = "(";
            for (size_t i = 0; i < tokens.size(); ++i) {
                if (i > 0) {
                    clause += " AND ";
                }
                clause += tokens[i].normalized;
            }
            clause += ")";

            if (seenClauses.insert(clause).second) {
                clauses.push_back(std::move(clause));
            }
        }

        if (expansionStats != nullptr) {
            expansionStats->subPhraseClauseCount = clauses.size();
        }

        if (!clauses.empty()) {
            std::string expandedQuery;
            for (size_t i = 0; i < clauses.size(); ++i) {
                if (i > 0) {
                    expandedQuery += " OR ";
                }
                expandedQuery += clauses[i];
            }

            auto expandedResults =
                metadataRepo->searchCandidates(expandedQuery, static_cast<int>(limit), 0);
            if (expandedResults) {
                if (expansionStats != nullptr) {
                    expansionStats->subPhraseFtsHitCount = expandedResults.value().results.size();
                }
                const float penalty = std::clamp(config.subPhraseExpansionPenalty, 0.1f, 1.0f);
                const size_t beforeAppend = results.size();
                appendLexicalBatchAtRank(query, queryIntent, config, expandedResults.value(),
                                         penalty, true, &seenHashes, ComponentResult::Source::Text,
                                         results, expansionStats, seenHashes.size());
                if (!directSimeonPopulated) {
                    appendSimeonLexicalBatch(query, session, lastSimeonRouteRecipe, queryIntent,
                                             config, expandedResults.value(), penalty,
                                             simeonSeenHashes, results, expansionStats);
                }
                if (expansionStats != nullptr) {
                    expansionStats->subPhraseFtsAddedCount =
                        results.size() > beforeAppend ? (results.size() - beforeAppend) : 0;
                }
                spdlog::debug("queryFullText sub-phrase expansion: base_hits={} "
                              "expanded_hits={} query='{}' expanded='{}'",
                              stats.baseFtsHitCount, results.size(), query, expandedQuery);
            }
        }
    }

    return stats;
}

std::unordered_map<std::string, float>
lookupQueryTermIdf(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                   const std::string& query) {
    std::unordered_map<std::string, float> idfByToken;
    if (!metadataRepo) {
        return idfByToken;
    }

    auto tokens = tokenizeQueryTokens(query);
    std::vector<std::string> uniqueTerms;
    uniqueTerms.reserve(tokens.size());
    std::unordered_set<std::string> seen;
    seen.reserve(tokens.size());
    for (const auto& token : tokens) {
        if (token.normalized.size() < 2) {
            continue;
        }
        if (seen.insert(token.normalized).second) {
            uniqueTerms.push_back(token.normalized);
        }
    }

    if (uniqueTerms.empty()) {
        return idfByToken;
    }

    auto idfResult = metadataRepo->getTermIDFBatch(uniqueTerms);
    if (idfResult) {
        idfByToken = std::move(idfResult.value());
    } else {
        spdlog::debug("lookupQueryTermIdf: IDF batch lookup failed: {}", idfResult.error().message);
    }
    return idfByToken;
}

std::vector<std::string>
generateQuerySubPhrases(const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
                        const std::string& query, size_t maxPhrases) {
    if (maxPhrases == 0) {
        return {};
    }

    auto idfByToken = lookupQueryTermIdf(metadataRepo, query);
    return generateAnchoredSubPhrases(query, maxPhrases,
                                      idfByToken.empty() ? nullptr : &idfByToken);
}

void applyAggressiveFtsFallback(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, QueryIntent queryIntent, const SearchEngineConfig& config,
    size_t limit, bool baseFtsSucceeded, size_t baseFtsHitCount,
    const std::vector<FtsFallbackClause>& aggressiveClauses, QueryExpansionStats* expansionStats,
    std::unordered_set<std::string>& seenHashes, std::vector<ComponentResult>& results) {
    if (expansionStats != nullptr) {
        expansionStats->aggressiveClauseCount = aggressiveClauses.size();
    }

    size_t totalAggressiveHits = 0;
    const size_t beforeAggressive = results.size();
    for (const auto& clause : aggressiveClauses) {
        auto clauseResults =
            metadataRepo->searchCandidates(clause.query, static_cast<int>(limit), 0);
        if (!clauseResults) {
            continue;
        }
        totalAggressiveHits += clauseResults.value().results.size();
        appendLexicalBatchAtRank(query, queryIntent, config, clauseResults.value(), clause.penalty,
                                 true, &seenHashes, ComponentResult::Source::Text, results,
                                 expansionStats, seenHashes.size());
    }

    if (expansionStats != nullptr) {
        expansionStats->aggressiveFtsHitCount = totalAggressiveHits;
        expansionStats->aggressiveFtsAddedCount =
            results.size() > beforeAggressive ? (results.size() - beforeAggressive) : 0;
    }

    if (!aggressiveClauses.empty()) {
        spdlog::debug("queryFullText aggressive fallback: base_succeeded={} base_hits={} "
                      "clauses={} added_hits={} query='{}'",
                      baseFtsSucceeded ? 1 : 0, baseFtsHitCount, aggressiveClauses.size(),
                      results.size(), query);
    }
}

void applyGraphExpansionTerms(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, QueryIntent queryIntent, const SearchEngineConfig& config,
    size_t limit, size_t baseFtsHitCount, const std::vector<GraphExpansionTerm>& graphTerms,
    QueryExpansionStats* expansionStats, std::unordered_set<std::string>& seenHashes,
    std::vector<ComponentResult>& results) {
    if (expansionStats != nullptr) {
        expansionStats->graphExpansionTermCount = graphTerms.size();
    }

    size_t totalGraphHits = 0;
    const size_t beforeGraph = results.size();
    size_t graphRankBase = 0;
    for (const auto& term : graphTerms) {
        auto graphResults = metadataRepo->searchCandidates(term.text, static_cast<int>(limit), 0);
        if (!graphResults) {
            continue;
        }
        totalGraphHits += graphResults.value().results.size();
        const float penalty = std::clamp(
            config.graphExpansionFtsPenalty * std::clamp(term.score, 0.2f, 1.0f), 0.1f, 1.0f);
        const size_t beforeTerm = results.size();
        appendLexicalBatchAtRank(query, queryIntent, config, graphResults.value(), penalty, true,
                                 &seenHashes, ComponentResult::Source::GraphText, results,
                                 expansionStats, graphRankBase);
        graphRankBase += results.size() > beforeTerm ? results.size() - beforeTerm : 0;
    }

    if (expansionStats != nullptr) {
        expansionStats->graphExpansionFtsHitCount = totalGraphHits;
        expansionStats->graphExpansionFtsAddedCount =
            results.size() > beforeGraph ? (results.size() - beforeGraph) : 0;
    }

    if (!graphTerms.empty()) {
        spdlog::debug("queryFullText graph expansion: base_hits={} graph_terms={} "
                      "graph_hits={} final_hits={} query='{}'",
                      baseFtsHitCount, graphTerms.size(), totalGraphHits, results.size(), query);
    }
}

void applySubPhraseRescoring(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, const SearchEngineConfig& config, size_t limit,
    std::vector<ComponentResult>& results,
    const std::function<std::vector<std::string>(const std::string&, size_t)>& subPhraseGenerator) {
    if (results.empty()) {
        return;
    }

    std::unordered_map<std::string, size_t> rescoreIndex;
    rescoreIndex.reserve(results.size());
    for (size_t i = 0; i < results.size(); ++i) {
        rescoreIndex.emplace(results[i].documentHash, i);
    }

    const size_t maxPhrases = std::max<size_t>(config.multiVectorMaxPhrases, 4);
    auto subPhrases = subPhraseGenerator(query, maxPhrases);
    const float rescorePenalty = std::clamp(config.subPhraseScoringPenalty, 0.1f, 1.0f);

    for (const auto& phrase : subPhrases) {
        auto phraseTokens = tokenizeQueryTokens(phrase);
        if (phraseTokens.size() < 2) {
            continue;
        }

        std::string clause = "(";
        for (size_t i = 0; i < phraseTokens.size(); ++i) {
            if (i > 0) {
                clause += " AND ";
            }
            clause += phraseTokens[i].normalized;
        }
        clause += ")";

        auto phraseResults = metadataRepo->searchCandidates(clause, static_cast<int>(limit), 0);
        if (!phraseResults || phraseResults.value().results.empty()) {
            continue;
        }

        const auto phRange = detail::computeBm25Range(phraseResults.value().results);

        for (const auto& pr : phraseResults.value().results) {
            auto it = rescoreIndex.find(pr.document.sha256Hash);
            if (it == rescoreIndex.end()) {
                continue;
            }
            float phraseNorm =
                detail::normalizedBm25Score(static_cast<float>(pr.score), config.bm25NormDivisor,
                                            phRange.minScore, phRange.maxScore);
            float boost = std::clamp(phraseNorm * rescorePenalty, 0.0f, 1.0f);
            results[it->second].score = std::max(results[it->second].score, boost);
        }
    }
}

std::vector<ComponentResult> queryFullTextPipeline(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const std::string& query, QueryIntent queryIntent, const SearchEngineConfig& config,
    size_t limit, QueryExpansionStats* expansionStats,
    const std::function<std::vector<std::string>(const std::string&, size_t)>& subPhraseGenerator,
    const std::function<std::vector<FtsFallbackClause>(const std::string&, size_t)>&
        aggressiveClauseGenerator,
    const std::function<std::vector<GraphExpansionTerm>()>& graphTermProvider,
    SimeonLexicalBackend* backend, std::string* lastSimeonRouteRecipe) {
    std::vector<ComponentResult> results;
    results.reserve(limit);

    if (!metadataRepo) {
        return results;
    }

    std::unordered_set<std::string> seenHashes;
    seenHashes.reserve(limit * 2);
    std::unordered_set<std::string> simeonSeenHashes;
    simeonSeenHashes.reserve(limit * 2);

    std::optional<SimeonLexicalBackend::QuerySession> queryScores;
    if (backend && backend->ready()) {
        queryScores.emplace(*backend, query, config.simeonBanditArm);
    }
    auto* session = queryScores ? &*queryScores : nullptr;
    const auto poolStats = fetchFts5CandidatePool(
        metadataRepo, session, lastSimeonRouteRecipe, query, queryIntent, config, limit,
        expansionStats, results, seenHashes, simeonSeenHashes, subPhraseGenerator);
    const size_t baseFtsHitCount = poolStats.baseFtsHitCount;
    const bool baseFtsSucceeded = poolStats.baseFtsSucceeded;

    const bool weakLexicalPool = baseFtsHitCount < config.weakQueryMinTextHits ||
                                 results.size() < config.weakQueryMinTextHits;
    const bool underfilledLexicalPool = session != nullptr && baseFtsHitCount < limit;
    if (session != nullptr && config.simeonTextWeight <= 0.0f &&
        (weakLexicalPool || underfilledLexicalPool)) {
        appendDirectSimeonLexicalBatch(metadataRepo, query, session, lastSimeonRouteRecipe,
                                       queryIntent, config, limit, simeonSeenHashes, results,
                                       expansionStats, /*startRank=*/simeonSeenHashes.size());
    }

    if (config.enableSubPhraseRescoring && !results.empty()) {
        applySubPhraseRescoring(metadataRepo, query, config, limit, results, subPhraseGenerator);
    }

    // Skip aggressive FTS5 fallback clauses when direct Simeon lexical retrieval already
    // populated a strong candidate pool (avoids 3 extra SQLite FTS5 scans per query).
    const bool simeonPopulatedPool =
        session != nullptr && results.size() >= std::max<size_t>(3, config.weakQueryMinTextHits);
    if (!simeonPopulatedPool && (!baseFtsSucceeded || baseFtsHitCount == 0 || results.size() < 3)) {
        const size_t maxAggressiveClauses = (!baseFtsSucceeded || baseFtsHitCount == 0) ? 10 : 6;
        auto aggressiveClauses = aggressiveClauseGenerator(query, maxAggressiveClauses);
        applyAggressiveFtsFallback(metadataRepo, query, queryIntent, config, limit,
                                   baseFtsSucceeded, baseFtsHitCount, aggressiveClauses,
                                   expansionStats, seenHashes, results);
    }

    constexpr std::size_t kGraphExpansionMinHits = 8;
    if (config.enableGraphQueryExpansion && baseFtsHitCount < kGraphExpansionMinHits) {
        auto graphTerms = graphTermProvider();
        applyGraphExpansionTerms(metadataRepo, query, queryIntent, config, limit, baseFtsHitCount,
                                 graphTerms, expansionStats, seenHashes, results);
    }

    spdlog::debug("queryFullText: {} results for query '{}' (limit={})", results.size(),
                  query.substr(0, 50), limit);

    // NOLINTNEXTLINE(concurrency-mt-unsafe) — debug env var; not modified concurrently
    if (const char* env = std::getenv("YAMS_SEARCH_DIAG"); env && std::string(env) == "1") {
        spdlog::warn("[search_diag] text_hits={} limit={} query='{}'", results.size(), limit,
                     query);
    }

    return results;
}

GraphDocumentExpansionStats appendGraphDocumentExpansionTerms(
    const std::shared_ptr<yams::metadata::MetadataRepository>& metadataRepo,
    const SearchEngineConfig& config, const std::vector<GraphExpansionTerm>& graphTerms,
    std::unordered_set<std::string>& existingDocIds, std::vector<ComponentResult>& results,
    QueryExpansionStats* expansionStats) {
    GraphDocumentExpansionStats stats;

    for (const auto& term : graphTerms) {
        auto searchResults =
            metadataRepo->searchCandidates(term.text, static_cast<int>(config.textMaxResults), 0);
        if (!searchResults) {
            continue;
        }
        const auto& rows = searchResults.value().results;
        stats.rawHitCount += rows.size();

        detail::LexicalScoringInputs inputs;
        inputs.candidates = std::span<const yams::metadata::SearchResult>(rows.data(), rows.size());
        inputs.applyFilenameBoost = false;
        inputs.applyIntentAdaptiveWeighting = false;
        inputs.bm25NormDivisor = config.bm25NormDivisor;
        inputs.penalty = config.graphExpansionFtsPenalty * std::clamp(term.score, 0.2f, 1.0f);
        inputs.sourceTag = ComponentResult::Source::GraphText;
        inputs.startRank = results.size();
        constexpr float kGraphTextMinAdmissionScore = 0.0010f;
        inputs.admissionMinScore = kGraphTextMinAdmissionScore;

        auto scored = detail::scoreLexicalBatch(inputs);

        for (size_t rank = 0; rank < rows.size(); ++rank) {
            const auto& sr = rows[rank];
            const auto docId = documentIdForTrace(sr.document.filePath, sr.document.sha256Hash);
            if (!docId.empty() && existingDocIds.contains(docId)) {
                continue;
            }
            auto& opt = scored.results[rank];
            if (!opt) {
                if (expansionStats != nullptr) {
                    ++expansionStats->graphTextBlockedLowScoreCount;
                }
                continue;
            }
            opt->debugInfo["graph_doc_expansion_term"] = term.text;
            results.push_back(std::move(*opt));
            if (!docId.empty()) {
                existingDocIds.insert(docId);
            }
            ++stats.addedCount;
        }
    }

    return stats;
}

} // namespace yams::search::detail
