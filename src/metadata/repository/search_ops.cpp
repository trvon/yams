#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <sstream>

#include <yams/common/utf8_utils.h>
#include <yams/config/detail/config_parse_utils.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>
#include <yams/search/symspell_search.h>

#include "search_query_helpers.hpp"

namespace yams::metadata {

namespace {
float normalizeFuzzySimilarityThreshold(float minSimilarity) {
    if (!(minSimilarity >= 0.0F)) {
        return 0.0F;
    }
    return std::min(minSimilarity, 1.0F);
}

double fuzzyTermSimilarity(std::string_view queryTerm, std::string_view candidateTerm,
                           int editDistance) {
    if (editDistance <= 0) {
        return 1.0;
    }
    const auto width = std::max(queryTerm.size(), candidateTerm.size());
    if (width == 0) {
        return 1.0;
    }
    const auto similarity = 1.0 - (static_cast<double>(editDistance) / static_cast<double>(width));
    return std::max(0.0, similarity);
}

void appendUniqueExpandedTerm(std::vector<std::string>& expandedTerms, std::string term) {
    if (std::ranges::find(expandedTerms, term) == expandedTerms.end()) {
        expandedTerms.push_back(std::move(term));
    }
}
} // namespace

Result<SearchResults>
MetadataRepository::search(const std::string& query, int limit, int offset,
                           const std::optional<std::vector<int64_t>>& docIds) {
    return searchFullText(query, limit, offset, docIds, false, true);
}

Result<SearchResults>
MetadataRepository::searchKeyword(const std::string& query, int limit, int offset,
                                  const std::optional<std::vector<int64_t>>& docIds) {
    return searchFullText(query, limit, offset, docIds, true, true);
}

Result<SearchResults>
MetadataRepository::searchCandidates(const std::string& query, int limit, int offset,
                                     const std::optional<std::vector<int64_t>>& docIds) {
    return searchFullText(query, limit, offset, docIds, false, false);
}

Result<SearchResults>
MetadataRepository::searchCandidates(const std::string& query, int limit, int offset,
                                     const std::optional<std::vector<int64_t>>& docIds,
                                     bool nlOrFallback) {
    return searchFullText(query, limit, offset, docIds, nlOrFallback, false);
}

Result<SearchResults>
MetadataRepository::searchFullText(const std::string& query, int limit, int offset,
                                   const std::optional<std::vector<int64_t>>& docIds,
                                   bool nlOrFallbackByDefault, bool computeTotalCount) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::search");
    if (docIds.has_value() && docIds->empty()) {
        SearchResults empty;
        empty.query = query;
        return empty;
    }
    return executeReadQuery<SearchResults>([&](Database& db) -> Result<SearchResults> {
        YAMS_ZONE_SCOPED_N("MetadataRepo::search::FTS5Query");
        SearchResults results;
        results.query = query;

        constexpr int kMaxSearchLimit = 10000;
        const int effectiveLimit = std::min(limit > 0 ? limit : 100, kMaxSearchLimit);
        if (limit > kMaxSearchLimit) {
            spdlog::debug("Search limit {} exceeds max {}, capping", limit, kMaxSearchLimit);
        }

        const bool cacheable = !docIds.has_value() || docIds->empty();
        std::string cacheKey;
        if (cacheable) {
            cacheKey.reserve(query.size() + 32);
            cacheKey.append(query);
            cacheKey.push_back(':');
            cacheKey.append(std::to_string(limit));
            cacheKey.push_back(':');
            cacheKey.append(std::to_string(offset));
            cacheKey.append(nlOrFallbackByDefault ? (computeTotalCount ? ":kw" : ":cand_or")
                                                  : (computeTotalCount ? ":fts" : ":cand"));

            auto snapshot = queryCacheSnapshot_.load(std::memory_order_acquire);
            if (snapshot) {
                auto it = snapshot->find(cacheKey);
                if (it != snapshot->end() && it->second.results) {
                    auto age = std::chrono::steady_clock::now() - it->second.timestamp;
                    if (age <= kQueryCacheTtl) {
                        return *it->second.results;
                    }
                }
            }
        }

        auto start = std::chrono::high_resolution_clock::now();

        std::string sanitizedQuery = sanitizeFTS5Query(query);
        const auto ftsMode = parseFts5ModeEnv();
        auto parseEnvFlag = [](const char* key, bool defaultValue) {
            const char* env = std::getenv(key); // NOLINT(concurrency-mt-unsafe)
            if (!env || !*env) {
                return defaultValue;
            }
            return yams::config::detail::parseTomlBool(env).value_or(true);
        };

        const bool nlAutoPhrase = parseEnvFlag("YAMS_FTS_NL_AUTO_PHRASE", true);
        const bool nlAutoPrefix = parseEnvFlag("YAMS_FTS_NL_PREFIX", true);
        // Natural-language queries run as an implicit AND first. A sentence-length query rarely
        // has every term in one document, so keyword search and NL-enabled hybrid candidate
        // generation rerun a sparse AND page as a BM25-ranked OR over the same terms. For
        // candidate generation (computeTotalCount == false), cap the threshold at 15 so queries
        // that already have abundant exact AND hits avoid a redundant broad OR scan.
        int nlMinResults = nlOrFallbackByDefault
                               ? (computeTotalCount ? effectiveLimit : std::min(effectiveLimit, 15))
                               : 3;
        if (const char* s = std::getenv("YAMS_FTS_NL_MIN_RESULTS"); // NOLINT(concurrency-mt-unsafe)
            s && *s) {
            nlMinResults = std::max(0, std::atoi(s));
        }
        const bool useNlFallback = parseEnvFlag("YAMS_FTS_NL_OR_FALLBACK", nlOrFallbackByDefault);
        const bool isAdvancedQuery = hasAdvancedFts5Operators(query);
        bool usedNaturalLanguageQuery = false;
        if (!isAdvancedQuery) {
            if (ftsMode == Fts5QueryMode::Natural ||
                (ftsMode == Fts5QueryMode::Smart && isLikelyNaturalLanguageQuery(query))) {
                sanitizedQuery =
                    buildNaturalLanguageFts5Query(query, false, nlAutoPrefix, nlAutoPhrase);
                usedNaturalLanguageQuery = true;
            }
        }

        bool ftsDebug = false;
        if (const char* env = std::getenv("YAMS_FTS_DEBUG_QUERY"); // NOLINT(concurrency-mt-unsafe)
            env && std::string(env) == "1") {
            ftsDebug = true;
            spdlog::warn("[FTS5] raw='{}' sanitized='{}' limit={} offset={} docIds={}", query,
                         sanitizedQuery, limit, offset, (docIds ? docIds->size() : 0));
        }

        std::optional<size_t> diagAltHitCount;
        std::string diagAltQuery;
        if (ftsDebug && !hasAdvancedFts5Operators(query)) {
            std::vector<std::string> diagTokens = splitFTS5Terms(query);
            diagAltQuery = buildDiagnosticAltOrQuery(diagTokens);
            if (!diagAltQuery.empty()) {
                auto diagStmtResult =
                    db.prepare("SELECT 1 FROM documents_fts WHERE documents_fts MATCH ? LIMIT ?");
                if (diagStmtResult) {
                    Statement diagStmt = std::move(diagStmtResult).value();
                    auto bindRes1 = diagStmt.bind(1, diagAltQuery);
                    auto bindRes2 = diagStmt.bind(2, effectiveLimit);
                    if (bindRes1 && bindRes2) {
                        size_t rowCount = 0;
                        while (true) {
                            auto stepRes = diagStmt.step();
                            if (!stepRes) {
                                spdlog::debug("FTS5 diag alt query step failed: {}",
                                              stepRes.error().message);
                                break;
                            }
                            if (!stepRes.value())
                                break;
                            ++rowCount;
                        }
                        diagAltHitCount = rowCount;
                    } else {
                        spdlog::debug("FTS5 diag alt query bind failed");
                    }
                } else {
                    spdlog::debug("FTS5 diag alt query prepare failed: {}",
                                  diagStmtResult.error().message);
                }
            }
        }

        if (ftsDebug && diagAltHitCount.has_value()) {
            spdlog::warn("[FTS5 diag_alt_exec] raw='{}' alt_or='{}' text_hits={}", query,
                         diagAltQuery, *diagAltHitCount);
        }

        const bool includeSnippet = includeSearchSnippets();
        const bool lightweightCandidates = !computeTotalCount;
        auto runFtsQuery = [&](const std::string& queryText, SearchResults& out) -> Result<bool> {
            const bool unfiltered = (!docIds || docIds->empty());
            std::optional<CachedStatement> cachedStmt;
            std::optional<Statement> ownedStmt;
            Statement* stmtPtr = nullptr;

            if (unfiltered) {
                static constexpr const char* kLightNoSnip =
                    "SELECT d.id, bm25(documents_fts, 1.0, 10.0) as score, d.file_path, "
                    "d.file_name, d.sha256_hash "
                    "FROM documents_fts fts JOIN documents d ON d.id = fts.rowid "
                    "WHERE documents_fts MATCH ? ORDER BY score LIMIT ? OFFSET ?";
                static constexpr const char* kLightSnip =
                    "SELECT d.id, snippet(documents_fts, 0, '<b>', '</b>', '...', 16) as snippet, "
                    "bm25(documents_fts, 1.0, 10.0) as score, d.file_path, d.file_name, "
                    "d.sha256_hash "
                    "FROM documents_fts fts JOIN documents d ON d.id = fts.rowid "
                    "WHERE documents_fts MATCH ? ORDER BY score LIMIT ? OFFSET ?";
                static constexpr const char* kFullNoSnip =
                    "SELECT d.id, bm25(documents_fts, 1.0, 10.0) as score, d.file_path, "
                    "d.file_name, d.file_extension, d.file_size, d.sha256_hash, d.mime_type, "
                    "d.created_time, d.modified_time, d.indexed_time, d.content_extracted, "
                    "d.extraction_status, d.extraction_error "
                    "FROM documents_fts fts JOIN documents d ON d.id = fts.rowid "
                    "WHERE documents_fts MATCH ? ORDER BY score LIMIT ? OFFSET ?";
                static constexpr const char* kFullSnip =
                    "SELECT d.id, snippet(documents_fts, 0, '<b>', '</b>', '...', 16) as snippet, "
                    "bm25(documents_fts, 1.0, 10.0) as score, d.file_path, d.file_name, "
                    "d.file_extension, d.file_size, d.sha256_hash, d.mime_type, d.created_time, "
                    "d.modified_time, d.indexed_time, d.content_extracted, d.extraction_status, "
                    "d.extraction_error "
                    "FROM documents_fts fts JOIN documents d ON d.id = fts.rowid "
                    "WHERE documents_fts MATCH ? ORDER BY score LIMIT ? OFFSET ?";
                const char* sql = lightweightCandidates
                                      ? (includeSnippet ? kLightSnip : kLightNoSnip)
                                      : (includeSnippet ? kFullSnip : kFullNoSnip);
                auto cached = db.prepareCached(sql);
                if (!cached) {
                    spdlog::debug("FTS5 search prepareCached failed: {}", cached.error().message);
                    return false;
                }
                cachedStmt.emplace(std::move(cached).value());
                stmtPtr = cachedStmt->operator->();
                if (auto r = stmtPtr->reset(); !r)
                    return r.error();
                if (auto r = stmtPtr->clearBindings(); !r)
                    return r.error();
                if (auto r = stmtPtr->bind(1, queryText); !r)
                    return r.error();
                if (auto r = stmtPtr->bind(2, static_cast<int64_t>(effectiveLimit)); !r)
                    return r.error();
                if (auto r = stmtPtr->bind(3, static_cast<int64_t>(offset)); !r)
                    return r.error();
            } else {
                using yams::metadata::sql::QuerySpec;
                QuerySpec spec{};
                spec.table = "documents_fts";
                spec.from = std::optional<std::string>{"documents_fts fts JOIN documents d ON "
                                                       "d.id = fts.rowid"};
                if (lightweightCandidates) {
                    spec.columns = {"d.id", "bm25(documents_fts, 1.0, 10.0) as score",
                                    "d.file_path", "d.file_name", "d.sha256_hash"};
                } else {
                    spec.columns = {"d.id",
                                    "bm25(documents_fts, 1.0, 10.0) as score",
                                    "d.file_path",
                                    "d.file_name",
                                    "d.file_extension",
                                    "d.file_size",
                                    "d.sha256_hash",
                                    "d.mime_type",
                                    "d.created_time",
                                    "d.modified_time",
                                    "d.indexed_time",
                                    "d.content_extracted",
                                    "d.extraction_status",
                                    "d.extraction_error"};
                }
                if (includeSnippet) {
                    spec.columns.insert(spec.columns.begin() + 1,
                                        "snippet(documents_fts, 0, '<b>', '</b>', '...', 16) as "
                                        "snippet");
                }
                spec.conditions.emplace_back("documents_fts MATCH ?");
                std::string idIn = "d.id IN (";
                for (size_t i = 0; i < docIds->size(); ++i) {
                    if (i > 0)
                        idIn += ',';
                    idIn += '?';
                }
                idIn += ')';
                spec.conditions.push_back(std::move(idIn));
                spec.orderBy = std::optional<std::string>{"score"};
                spec.limit = effectiveLimit;
                spec.offset = offset;
                auto sql = yams::metadata::sql::buildSelect(spec);

                auto stmtResult = db.prepare(sql);
                if (!stmtResult) {
                    spdlog::debug("FTS5 search prepare failed: {}", stmtResult.error().message);
                    return false;
                }
                ownedStmt.emplace(std::move(stmtResult).value());
                stmtPtr = &(*ownedStmt);
                int bindIndex = 1;
                auto b1 = stmtPtr->bind(bindIndex++, queryText);
                if (!b1)
                    return b1.error();
                for (auto id : *docIds) {
                    auto b = stmtPtr->bind(bindIndex++, static_cast<int64_t>(id));
                    if (!b)
                        return b.error();
                }
            }
            Statement& stmt = *stmtPtr;

            const int scoreIndex = includeSnippet ? 2 : 1;
            const int docStartIndex = includeSnippet ? 3 : 2;
            out.results.reserve(static_cast<size_t>(std::min(effectiveLimit, 512)));

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    spdlog::error("FTS5 search step() failed: {}", stepResult.error().message);
                    break;
                }
                if (!stepResult.value()) {
                    break;
                }

                SearchResult result;
                result.document.id = stmt.getInt64(0);
                result.document.filePath = stmt.getString(docStartIndex + 0);
                result.document.fileName = stmt.getString(docStartIndex + 1);
                if (lightweightCandidates) {
                    result.document.sha256Hash = stmt.getString(docStartIndex + 2);
                } else {
                    result.document.fileExtension = stmt.getString(docStartIndex + 2);
                    result.document.fileSize = stmt.getInt64(docStartIndex + 3);
                    result.document.sha256Hash = stmt.getString(docStartIndex + 4);
                    result.document.mimeType = stmt.getString(docStartIndex + 5);
                    result.document.createdTime = stmt.getTime(docStartIndex + 6);
                    result.document.modifiedTime = stmt.getTime(docStartIndex + 7);
                    result.document.indexedTime = stmt.getTime(docStartIndex + 8);
                    result.document.contentExtracted = stmt.getInt(docStartIndex + 9) != 0;
                    result.document.extractionStatus =
                        ExtractionStatusUtils::fromString(stmt.getString(docStartIndex + 10));
                    result.document.extractionError = stmt.getString(docStartIndex + 11);
                }

                if (includeSnippet && !stmt.isNull(1)) {
                    result.snippet = common::sanitizeUtf8(stmt.getString(1));
                }
                result.score = stmt.getDouble(scoreIndex);

                out.results.push_back(std::move(result));
            }

            if (!out.results.empty()) {
                const size_t resultSize = out.results.size();
                const size_t requestedLimit = static_cast<size_t>(effectiveLimit);

                if (!computeTotalCount || resultSize < requestedLimit) {
                    out.totalCount = static_cast<int64_t>(resultSize);
                } else {
                    constexpr int64_t kMaxCountLimit = 10000;
                    std::optional<CachedStatement> cachedCountStmt;
                    std::optional<Statement> ownedCountStmt;
                    Statement* countStmtPtr = nullptr;
                    bool countReady = false;
                    if (unfiltered) {
                        static constexpr const char* kUnfilteredCountSql =
                            "SELECT COUNT(*) FROM ("
                            "SELECT 1 FROM documents_fts fts "
                            "JOIN documents d ON d.id = fts.rowid "
                            "WHERE documents_fts MATCH ? LIMIT ?)";
                        if (auto cached = db.prepareCached(kUnfilteredCountSql); cached) {
                            cachedCountStmt.emplace(std::move(cached).value());
                            countStmtPtr = cachedCountStmt->operator->();
                            if (countStmtPtr->reset() && countStmtPtr->clearBindings() &&
                                countStmtPtr->bind(1, queryText) &&
                                countStmtPtr->bind(2, kMaxCountLimit)) {
                                countReady = true;
                            }
                        }
                    } else {
                        std::string countSql = "SELECT COUNT(*) FROM ("
                                               "SELECT 1 FROM documents_fts fts "
                                               "JOIN documents d ON d.id = fts.rowid "
                                               "WHERE documents_fts MATCH ? AND d.id IN (";
                        for (size_t i = 0; i < docIds->size(); ++i) {
                            if (i > 0) {
                                countSql += ',';
                            }
                            countSql += '?';
                        }
                        countSql += ") LIMIT ? )";
                        if (auto countStmtResult = db.prepare(countSql); countStmtResult) {
                            ownedCountStmt.emplace(std::move(countStmtResult).value());
                            countStmtPtr = &(*ownedCountStmt);
                            int countBindIndex = 1;
                            bool bindOk =
                                countStmtPtr->bind(countBindIndex++, queryText).has_value();
                            if (bindOk) {
                                for (auto id : *docIds) {
                                    if (!countStmtPtr
                                             ->bind(countBindIndex++, static_cast<int64_t>(id))
                                             .has_value()) {
                                        bindOk = false;
                                        break;
                                    }
                                }
                            }
                            if (bindOk &&
                                countStmtPtr->bind(countBindIndex++, kMaxCountLimit).has_value()) {
                                countReady = true;
                            }
                        }
                    }

                    if (countReady && countStmtPtr != nullptr) {
                        auto stepRes = countStmtPtr->step();
                        if (stepRes.has_value() && stepRes.value()) {
                            int64_t boundedCount = countStmtPtr->getInt64(0);
                            out.totalCount = boundedCount;
                            if (boundedCount >= kMaxCountLimit) {
                                spdlog::debug("Search matched >{} results, using approximate count",
                                              kMaxCountLimit);
                            }
                        } else {
                            out.totalCount = static_cast<int64_t>(resultSize);
                        }
                    } else {
                        out.totalCount = static_cast<int64_t>(resultSize);
                        spdlog::debug("Count query failed, using result size as count");
                    }
                }
            }

            return !out.results.empty();
        };

        bool ftsSearchSucceeded = false;
        auto ftsRun = runFtsQuery(sanitizedQuery, results);
        if (!ftsRun) {
            return ftsRun.error();
        }
        ftsSearchSucceeded = ftsRun.value();

        if (usedNaturalLanguageQuery && useNlFallback &&
            static_cast<int>(results.results.size()) < nlMinResults) {
            SearchResults orResults;
            orResults.query = query;
            // No auto-phrase here: a 3-4 term query would otherwise rerun the same phrase.
            std::string orQuery = buildNaturalLanguageFts5Query(query, true, nlAutoPrefix, false);
            auto orRun = runFtsQuery(orQuery, orResults);
            if (!orRun) {
                return orRun.error();
            }
            if (orRun.value()) {
                results = std::move(orResults);
                sanitizedQuery = std::move(orQuery);
                ftsSearchSucceeded = true;
            }
        }

        spdlog::debug("FTS5 search for '{}': succeeded={} results={}", query.substr(0, 50),
                      ftsSearchSucceeded, results.results.size());

        if (!ftsSearchSucceeded) {
            // Keep repository search keyword-only. Fuzzy fallback is orchestrated by the
            // service layer so callers that explicitly requested keyword search do not
            // accidentally fan out into SymSpell. This also avoids nested read-pool acquisition
            // (search() -> fuzzySearch()) while the outer FTS read connection is still held,
            // which can turn concurrent zero-hit searches into connection-pool starvation.
            spdlog::debug("FTS5 search returned no results for query '{}'", query);
        }

        auto end = std::chrono::high_resolution_clock::now();
        results.executionTimeMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();

        if (cacheable) {
            updateQueryCache(cacheKey, results);
        }

        return results;
    });
}

Result<SearchResults>
MetadataRepository::fuzzySearch(const std::string& query, float minSimilarity, int limit,
                                const std::optional<std::vector<int64_t>>& docIds) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::fuzzySearch");
    if (docIds.has_value() && docIds->empty()) {
        SearchResults empty;
        empty.query = query;
        return empty;
    }
    const float similarityThreshold = normalizeFuzzySimilarityThreshold(minSimilarity);

    auto initResult = ensureSymSpellInitialized();
    if (!initResult || !symspellIndex_) {
        SearchResults results;
        results.query = query;
        results.errorMessage = "SymSpell index not available";
        return results;
    }

    return executeReadQuery<SearchResults>([&](Database& db) -> Result<SearchResults> {
        SearchResults results;
        results.query = query;

        spdlog::debug("[FUZZY] fuzzySearch starting for query='{}' minSimilarity={} limit={}",
                      query, similarityThreshold, limit);
        auto totalStart = std::chrono::high_resolution_clock::now();

        std::string ftsQuery;
        const bool advancedQuery = hasAdvancedFts5Operators(query);
        if (!advancedQuery) {
            std::vector<std::string> expandedTerms;
            std::istringstream iss(query);
            std::string term;
            while (iss >> term) {
                std::transform(term.begin(), term.end(), term.begin(), ::tolower);
                term = stripPunctuation(std::move(term));
                if (term.empty())
                    continue;
                if (term.length() < 2)
                    continue;

                search::SymSpellSearch::SearchOptions opts;
                opts.maxEditDistance = 2;
                opts.returnAll = true;
                opts.maxResults = 5;

                appendUniqueExpandedTerm(expandedTerms, term);

                auto suggestions = symspellIndex_->search(term, opts);
                if (!suggestions.empty()) {
                    for (const auto& s : suggestions) {
                        std::string cleaned = stripPunctuation(std::string(s.term));
                        if (cleaned.empty()) {
                            continue;
                        }
                        if (fuzzyTermSimilarity(term, cleaned, s.editDistance) >=
                            similarityThreshold) {
                            appendUniqueExpandedTerm(expandedTerms, std::move(cleaned));
                        }
                    }
                }
            }

            auto symspellEnd = std::chrono::high_resolution_clock::now();
            auto symspellMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(symspellEnd - totalStart)
                    .count();
            spdlog::debug("[FUZZY] SymSpell term expansion took {}ms, expanded to {} terms",
                          symspellMs, expandedTerms.size());

            if (expandedTerms.empty()) {
                results.totalCount = 0;
                results.executionTimeMs = symspellMs;
                return results;
            }

            for (size_t i = 0; i < expandedTerms.size(); ++i) {
                if (i > 0)
                    ftsQuery += " OR ";
                ftsQuery += renderFts5Token(expandedTerms[i], false);
            }
        } else {
            ftsQuery = sanitizeFts5UserQuery(query);
        }

        spdlog::debug("[FUZZY] FTS5 query: {}", ftsQuery);

        constexpr int kMaxSearchLimit = 10000;
        const int effectiveLimit = std::min(limit > 0 ? limit : 100, kMaxSearchLimit);

        const bool includeSnippet = includeSearchSnippets();
        std::string sql = R"(
                 SELECT d.id,
                     bm25(documents_fts, 1.0, 10.0) as score,
                   d.file_path, d.file_name, d.file_extension, d.file_size,
                   d.sha256_hash, d.mime_type, d.created_time, d.modified_time,
                   d.indexed_time, d.content_extracted, d.extraction_status, d.extraction_error
            FROM documents_fts fts
            JOIN documents d ON d.id = fts.rowid
            WHERE documents_fts MATCH ?
        )";
        if (includeSnippet) {
            sql = R"(
                 SELECT d.id,
                     snippet(documents_fts, 0, '<b>', '</b>', '...', 16) as snippet,
                     bm25(documents_fts, 1.0, 10.0) as score,
                   d.file_path, d.file_name, d.file_extension, d.file_size,
                   d.sha256_hash, d.mime_type, d.created_time, d.modified_time,
                   d.indexed_time, d.content_extracted, d.extraction_status, d.extraction_error
            FROM documents_fts fts
            JOIN documents d ON d.id = fts.rowid
            WHERE documents_fts MATCH ?
        )";
        }

        if (docIds && !docIds->empty()) {
            sql += " AND d.id IN (";
            for (size_t i = 0; i < docIds->size(); ++i) {
                if (i > 0)
                    sql += ',';
                sql += '?';
            }
            sql += ')';
        }
        sql += " ORDER BY score LIMIT ?";

        auto stmtResult = db.prepare(sql);
        if (!stmtResult) {
            spdlog::warn("[FUZZY] FTS5 prepare failed: {}", stmtResult.error().message);
            results.errorMessage = "FTS5 query failed: " + stmtResult.error().message;
            auto end = std::chrono::high_resolution_clock::now();
            results.executionTimeMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(end - totalStart).count();
            return results;
        }

        Statement stmt = std::move(stmtResult).value();
        int bindIndex = 1;

        auto b1 = stmt.bind(bindIndex++, ftsQuery);
        if (!b1) {
            results.errorMessage = "Bind failed: " + b1.error().message;
            return results;
        }

        if (docIds && !docIds->empty()) {
            for (auto id : *docIds) {
                auto b = stmt.bind(bindIndex++, static_cast<int64_t>(id));
                if (!b) {
                    results.errorMessage = "Bind doc ID failed: " + b.error().message;
                    return results;
                }
            }
        }

        auto bLimit = stmt.bind(bindIndex++, effectiveLimit);
        if (!bLimit) {
            results.errorMessage = "Bind limit failed: " + bLimit.error().message;
            return results;
        }

        while (true) {
            auto stepResult = stmt.step();
            if (!stepResult) {
                spdlog::warn("[FUZZY] FTS5 step failed: {}", stepResult.error().message);
                break;
            }
            if (!stepResult.value())
                break;

            SearchResult result;
            const int scoreIndex = includeSnippet ? 2 : 1;
            const int docStartIndex = includeSnippet ? 3 : 2;
            result.document.id = stmt.getInt64(0);
            result.document.filePath = stmt.getString(docStartIndex + 0);
            result.document.fileName = stmt.getString(docStartIndex + 1);
            result.document.fileExtension = stmt.getString(docStartIndex + 2);
            result.document.fileSize = stmt.getInt64(docStartIndex + 3);
            result.document.sha256Hash = stmt.getString(docStartIndex + 4);
            result.document.mimeType = stmt.getString(docStartIndex + 5);
            result.document.createdTime = stmt.getTime(docStartIndex + 6);
            result.document.modifiedTime = stmt.getTime(docStartIndex + 7);
            result.document.indexedTime = stmt.getTime(docStartIndex + 8);
            result.document.contentExtracted = stmt.getInt(docStartIndex + 9) != 0;
            result.document.extractionStatus =
                ExtractionStatusUtils::fromString(stmt.getString(docStartIndex + 10));
            result.document.extractionError = stmt.getString(docStartIndex + 11);
            result.snippet = (includeSnippet && !stmt.isNull(1))
                                 ? common::sanitizeUtf8(stmt.getString(1))
                                 : std::string{};
            result.score = stmt.getDouble(scoreIndex);

            results.results.push_back(result);
        }

        results.totalCount = static_cast<int64_t>(results.results.size());

        auto end = std::chrono::high_resolution_clock::now();
        results.executionTimeMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(end - totalStart).count();
        spdlog::debug("[FUZZY] SymSpell+FTS5 returned {} results in {}ms", results.results.size(),
                      results.executionTimeMs);

        return results;
    });
}

} // namespace yams::metadata
