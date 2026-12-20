#include <yams/api/content_store.h>
#include <yams/app/services/grep_regex.hpp>
#include <yams/app/services/literal_extractor.hpp>
#include <yams/app/services/path_projection.hpp>
#include <yams/app/services/retrieval_path_policy.hpp>
#include <yams/app/services/service_utils.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/simd_newline_scanner.hpp>
#include <yams/app/services/verified_blob_cache.hpp>
#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/core/cpp23_features.hpp>
#include <yams/core/magic_numbers.hpp>
#include <yams/metadata/kg_relation_summary.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>
#include <yams/search/query_router.h>
#include <yams/search/search_engine_builder.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <functional>
#include <future>
#include <mutex>
#include <shared_mutex>
#include <thread>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::app::services {

namespace {

std::atomic<int> g_activeGrepRequests{0};

class ActiveGrepRequestGuard {
public:
    explicit ActiveGrepRequestGuard(std::atomic<int>& counter)
        : counter_(counter), active_(counter_.fetch_add(1, std::memory_order_acq_rel) + 1) {}

    ~ActiveGrepRequestGuard() { counter_.fetch_sub(1, std::memory_order_acq_rel); }

    int active() const { return active_; }

private:
    std::atomic<int>& counter_;
    int active_{1};
};

struct PathTreeConfigSettings {
    bool enabled{false};
    std::string mode{"fallback"};
};

static PathTreeConfigSettings loadPathTreeConfigSettings() {
    struct CachedTomlSettings {
        std::shared_mutex mutex;
        bool initialized{false};
        std::filesystem::path path;
        bool exists{false};
        std::filesystem::file_time_type mtime{};
        PathTreeConfigSettings fileDefaults{};
    };
    static CachedTomlSettings s_cache;

    PathTreeConfigSettings cfg;
    const auto cfgPath = yams::config::get_config_path();
    std::error_code mtimeEc;
    const auto currentMtime = std::filesystem::last_write_time(cfgPath, mtimeEc);
    const bool currentExists = !mtimeEc;

    bool cacheHit = false;
    {
        std::shared_lock<std::shared_mutex> lock(s_cache.mutex);
        if (s_cache.initialized && s_cache.path == cfgPath && s_cache.exists == currentExists &&
            (!currentExists || s_cache.mtime == currentMtime)) {
            cfg = s_cache.fileDefaults;
            cacheHit = true;
        }
    }

    if (!cacheHit) {
        PathTreeConfigSettings parsed;
        if (currentExists) {
            auto values = yams::config::parse_simple_toml(cfgPath);
            if (auto it = values.find("search.path_tree.enable"); it != values.end()) {
                auto v = yams::common::asciiToLowerCopy(it->second);
                parsed.enabled = (v == "1" || v == "true" || v == "yes" || v == "on");
            }
            if (auto it = values.find("search.path_tree.mode"); it != values.end()) {
                auto v = yams::common::asciiToLowerCopy(it->second);
                if (v == "preferred" || v == "fallback")
                    parsed.mode = v;
            }
        }
        {
            std::unique_lock<std::shared_mutex> lock(s_cache.mutex);
            s_cache.initialized = true;
            s_cache.path = cfgPath;
            s_cache.exists = currentExists;
            s_cache.mtime = currentMtime;
            s_cache.fileDefaults = parsed;
        }
        cfg = std::move(parsed);
    }

    if (const auto envEnable = yams::config::getenv_optional("YAMS_GREP_PATH_TREE")) {
        auto v = yams::common::asciiToLowerCopy(*envEnable);
        if (v == "0" || v == "false" || v == "off" || v == "no") {
            cfg.enabled = false;
        } else {
            cfg.enabled = true;
            if (v == "preferred" || v == "fallback")
                cfg.mode = v;
        }
    }
    if (const auto envMode = yams::config::getenv_optional("YAMS_GREP_PATH_TREE_MODE")) {
        auto v = yams::common::asciiToLowerCopy(*envMode);
        if (v == "preferred" || v == "fallback")
            cfg.mode = v;
    }
    return cfg;
}

static bool needsLexicalNormalization(std::string_view path) noexcept {
    const std::size_t n = path.size();
    for (std::size_t i = 0; i < n; ++i) {
        const char c = path[i];
        if (c == '\\') {
            return true;
        }
#if defined(_WIN32)
        if (c == ':') {
            return true;
        }
#endif
        if (c == '/' && i + 1 < n && path[i + 1] == '/') {
            return true;
        }
        if (c == '.' && (i == 0 || path[i - 1] == '/')) {
            if (i + 1 == n || path[i + 1] == '/') {
                return true;
            }
            if (path[i + 1] == '.' && (i + 2 == n || path[i + 2] == '/')) {
                return true;
            }
        }
    }
    return false;
}

static std::string normalizePathForCompare(const std::string& path) {
    if (path.empty())
        return {};
    std::string out;
    if (!needsLexicalNormalization(path)) {
        out = path;
    } else {
        std::filesystem::path fs(path);
        auto normalized = fs.lexically_normal();
        out = normalized.generic_string();
        if (out.empty()) {
            out = fs.generic_string();
        }
    }
    out = yams::common::canonicalizeMacPathAlias(std::move(out));
#if defined(_WIN32) || defined(__APPLE__)
    for (char& c : out) {
        if (c >= 'A' && c <= 'Z') {
            c = static_cast<char>(c + ('a' - 'A'));
        }
    }
#endif
    return out;
}

static std::string normalizeForGlobMatch(const std::string& value) {
    std::string out = value;
#if defined(_WIN32)
    std::replace(out.begin(), out.end(), '\\', '/');
#endif
    out = yams::common::canonicalizeMacPathAlias(std::move(out));
#if defined(_WIN32) || defined(__APPLE__)
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
#endif
    return out;
}

using GrepClock = std::chrono::steady_clock;

// The path filter below matches an include pattern without wildcards as a substring of the
// path. The SQL candidate query treats such a pattern as an exact path, so `--include
// init_command.cpp` found nothing; widen it to the same substring match.
static std::vector<std::string>
includePatternsForCandidateQuery(const std::vector<std::string>& patterns) {
    std::vector<std::string> out;
    out.reserve(patterns.size());
    for (const auto& pattern : patterns) {
        if (pattern.empty() || yams::common::hasWildcard(pattern)) {
            out.push_back(pattern);
        } else {
            out.push_back("*" + pattern + "*");
        }
    }
    return out;
}

static void recordPhaseMetric(std::map<std::string, std::int64_t>& phaseTimings,
                              const char* statKey, const char* plotKey,
                              const GrepClock::time_point start) {
    (void)plotKey;
    const auto elapsedMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(GrepClock::now() - start).count();
    phaseTimings[statKey] = elapsedMs;
    YAMS_PLOT(plotKey, elapsedMs);
}

template <typename Fn>
auto retryMetadataOp(Fn&& fn, std::size_t maxAttempts = 4,
                     std::chrono::milliseconds initialDelay = std::chrono::milliseconds(25),
                     MetadataTelemetry* telemetry = nullptr) -> decltype(fn()) {
    if (telemetry)
        telemetry->operations.fetch_add(1, std::memory_order_relaxed);
    auto attempt = fn();
    if (attempt)
        return attempt;

    auto delay = initialDelay;
    bool transient = isTransientMetadataError(attempt.error());
    if (telemetry && transient)
        telemetry->transientFailures.fetch_add(1, std::memory_order_relaxed);

    for (std::size_t i = 1; i < maxAttempts && transient; ++i) {
        if (telemetry)
            telemetry->retries.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::sleep_for(delay);
        delay = std::min(delay * 2, std::chrono::milliseconds(250));
        attempt = fn();
        if (attempt)
            return attempt;
        transient = isTransientMetadataError(attempt.error());
        if (telemetry && transient)
            telemetry->transientFailures.fetch_add(1, std::memory_order_relaxed);
    }
    return attempt;
}

static bool pathFilterMatch(const std::string& filePath, const std::vector<std::string>& filters) {
    if (filters.empty())
        return true;
    const std::string normalizedDoc = normalizePathForCompare(filePath);
    const std::string globDoc = normalizeForGlobMatch(filePath);
    for (const auto& f : filters) {
        if (f.empty())
            continue;
        if (yams::common::hasWildcard(f)) {
            // First try a straight glob match (supports '*' and '?')
            if (yams::app::services::utils::matchGlob(globDoc, normalizeForGlobMatch(f)))
                return true;
            // Extra robustness: support directory-style patterns like "/path/**" by
            // treating the portion before "**" as a normalized directory prefix.
            // This covers cases where a double-star may not be interpreted as intended by
            // the minimal glob matcher.
            auto dd = f.find("**");
            if (dd != std::string::npos) {
                const std::string_view suffix = std::string_view(f).substr(dd);
                if (suffix == "**" || suffix == "**/*") {
                    std::string prefix = f.substr(0, dd);
                    auto normPrefix = normalizePathForCompare(prefix);
                    if (!normPrefix.empty()) {
                        if (normPrefix.back() != '/')
                            normPrefix.push_back('/');
                        if (normalizedDoc.size() >= normPrefix.size() &&
                            normalizedDoc.compare(0, normPrefix.size(), normPrefix) == 0)
                            return true;
                    }
                }
            }
        } else {
            auto normalizedFilter = normalizePathForCompare(f);
            if (normalizedFilter.empty())
                continue;
            if (features::string_contains(normalizedDoc, normalizedFilter))
                return true;
        }
    }
    return false;
}

// Check if pattern is likely to work well with FTS5 tokenization
// FTS5 works best with natural language words, not regex patterns or special chars
static bool isLikelyFtsPattern(const std::string& pattern) {
    if (pattern.empty() || pattern.length() < 3) {
        return false; // Too short for FTS5 to be useful
    }

    // Check for regex metacharacters that indicate this is a regex pattern
    const std::string regexChars = "[](){}*+?|^$\\.";
    for (char c : pattern) {
        if (regexChars.find(c) != std::string::npos) {
            return false; // Contains regex special chars, use regex scan instead
        }
    }

    // Check if pattern contains only word characters, spaces, and basic punctuation
    // This heuristic identifies natural language queries that FTS5 handles well
    for (char c : pattern) {
        if (!std::isalnum(static_cast<unsigned char>(c)) && c != ' ' && c != '_' && c != '-') {
            return false;
        }
    }

    return true; // Looks like a good candidate for FTS5
}

static std::size_t annotateResultRelations(std::vector<GrepFileResult>& results,
                                           metadata::KnowledgeGraphStore* kgStore,
                                           std::size_t maxFiles = 64) {
    if (!kgStore || results.empty()) {
        return 0;
    }

    const std::size_t count = std::min(results.size(), maxFiles);
    std::vector<metadata::FileRelationQuery> queries;
    queries.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        queries.push_back(
            metadata::FileRelationQuery{.path = results[i].file, .hash = std::nullopt});
    }

    const auto summaries = metadata::collectFileRelationSummariesBatch(kgStore, queries);
    std::size_t enriched = 0;
    for (std::size_t i = 0; i < count && i < summaries.size(); ++i) {
        const auto& summary = summaries[i];
        if (!summary.has_value()) {
            continue;
        }
        results[i].metadata["relation_count"] = std::to_string(summary->totalEdges);
        results[i].metadata["relation_types"] =
            metadata::formatRelationSummary(summary->topRelations, false /*humanReadable*/);
        results[i].metadata["relation_summary"] =
            metadata::formatRelationSummary(summary->topRelations, true /*humanReadable*/);
        if (!summary->topRelations.empty()) {
            results[i].metadata["primary_relation"] = summary->topRelations.front().first;
        }
        ++enriched;
    }
    return enriched;
}

} // namespace

class GrepServiceImpl final : public IGrepService {
public:
    explicit GrepServiceImpl(const AppContext& ctx) : ctx_(ctx) {
        auto cfg = loadPathTreeConfigSettings();
        pathTreeEnabled_ = cfg.enabled;
        pathTreeMode_ = std::move(cfg.mode);
        pathTreePreferred_ = pathTreeEnabled_ && pathTreeMode_ == "preferred";
        spdlog::debug("[GrepService] path-tree config: enabled={} mode={}", pathTreeEnabled_,
                      pathTreeMode_);
    }

    Result<GrepResponse> grep(const GrepRequest& req) override {
        YAMS_ZONE_SCOPED_N("grep_service::grep");
        metadata::MetadataOpScope opScope("client_grep");
        ActiveGrepRequestGuard activeGuard(g_activeGrepRequests);
        auto grep_start_time = GrepClock::now();
        YAMS_PLOT("grep::active_requests", activeGuard.active());
        spdlog::debug("[GrepTrace] GrepServiceImpl::grep started.");
        if (!ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
        }
        if (!ctx_.store) {
            return Error{ErrorCode::NotInitialized, "Content store not available"};
        }
        if (req.pattern.empty()) {
            return Error{ErrorCode::InvalidArgument, "Pattern is required"};
        }
        // Shutdown cancellation: checked before the scan and between document batches so a grep
        // over a large corpus releases its worker instead of holding the shutdown join.
        const auto grepCanceled = [this]() { return hostCancellationRequested(ctx_); };
        const auto canceledError = []() {
            return Error{ErrorCode::OperationCancelled, "Grep request canceled: shutting down"};
        };
        if (grepCanceled()) {
            return canceledError();
        }

        std::map<std::string, std::int64_t> phaseTimings;
        const search::QueryRouter queryRouter;
        const auto routeDecision = queryRouter.route(req.pattern);
        const auto retrievalMode = routeDecision.retrievalMode.label;

        const auto patternPrepStart = GrepClock::now();
        const std::string rawPattern = req.pattern;
        std::string regexPattern = req.pattern;
        std::unique_ptr<BMHSearcher> bmhSearcher;
        LiteralExtractor::ExtractionResult literalExtraction;
        {
            YAMS_ZONE_SCOPED_N("grep_service::pattern_prep");
            if (req.literalText) {
                regexPattern = yams::common::escapeRegex(regexPattern);
            }

            // Extract literals for two-phase matching (ripgrep strategy)
            if (!req.literalText) {
                literalExtraction = LiteralExtractor::extract(req.pattern, req.ignoreCase);
                if (literalExtraction.longestLength >= 3) {
                    bmhSearcher =
                        std::make_unique<BMHSearcher>(literalExtraction.longest(), req.ignoreCase);
                    spdlog::debug("[GrepService] Using BMH pre-filter with literal: '{}'",
                                  literalExtraction.longest());
                }
            } else if (rawPattern.size() >= 3 && !req.ignoreCase) {
                bmhSearcher = std::make_unique<BMHSearcher>(rawPattern, false);
                spdlog::debug("[GrepService] Using BMH for literal pattern: '{}'", rawPattern);
            }
        }
        recordPhaseMetric(phaseTimings, "phase_pattern_prep_ms", "grep::phase::pattern_prep_ms",
                          patternPrepStart);

        std::optional<GrepRegex> grepRe;
        const auto regexCompileStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::regex_compile");
            grepRe = GrepRegex::compile(regexPattern, req.ignoreCase);
            if (!grepRe) {
                return Error{ErrorCode::InvalidArgument,
                             std::string("Invalid regex: ") + regexPattern};
            }
            if (!grepRe->fallbackReason().empty()) {
                spdlog::debug("[GrepService] RE2 fallback for '{}': {}", regexPattern,
                              grepRe->fallbackReason());
            }
        }
        recordPhaseMetric(phaseTimings, "phase_regex_compile_ms", "grep::phase::regex_compile_ms",
                          regexCompileStart);

        // Alias for the compiled regex (used by worker lambdas).
        const auto& re = *grepRe;

        // Stage caps and timeouts (env-overridable)
        auto getenv_int = [](const char* key, int defaultValue) -> int {
            if (const auto value = yams::config::read_env_int(key).value) {
                return std::max(0, *value);
            }
            return defaultValue;
        };
        // PERFORMANCE: Lower default limits to prevent timeouts on large repos
        // Users can override with environment variables if needed
        int max_docs_hot = getenv_int("YAMS_GREP_MAX_DOCS_HOT", 500);
        int budget_ms = getenv_int("YAMS_GREP_TIME_BUDGET_MS", 10000);
        const int max_total_results = getenv_int("YAMS_GREP_MAX_RESULTS", 1000);

        if (!req.useSession) {
            max_docs_hot = std::min(max_docs_hot, 128);
            budget_ms = std::min(budget_ms, 3000);
        }

        const int activeRequests = std::clamp(activeGuard.active(), 1, 4);
        if (activeRequests > 1) {
            max_docs_hot = std::max(64, max_docs_hot / activeRequests);
            budget_ms = std::max(2000, budget_ms / activeRequests);
        }
        MetadataTelemetry metadataTelemetry;
        auto start_time = GrepClock::now();

        // --- Candidate Document Discovery ---
        std::vector<metadata::GrepCandidateProjection> docs;
        std::unordered_set<std::string> seenPaths;
        const auto canSkipSeenPathsAfterQuery = [&]() noexcept {
            return ctx_.metadataRepo->supportsDocumentPaths() &&
                   !ctx_.metadataRepo->hasLegacyPathlessDocs();
        };

        auto addDocs = [&](std::vector<metadata::GrepCandidateProjection> newDocs,
                           bool preDeduplicated = false) {
            if (newDocs.empty()) {
                return;
            }
            // Fast-path: when candidate discovery runs a single query over document_path_heads
            // (PRIMARY KEY on normalized file_path, no legacy pathless rows), avoid allocating
            // an unordered_set of thousands of path strings and scanning every path.
            if (docs.empty() && preDeduplicated) {
                docs = std::move(newDocs);
                return;
            }
            if (seenPaths.empty() && !docs.empty()) {
                seenPaths.reserve(docs.size() + newDocs.size());
                for (const auto& existing : docs) {
                    seenPaths.insert(normalizePathForCompare(existing.filePath));
                }
            } else {
                seenPaths.reserve(seenPaths.size() + newDocs.size());
            }
            docs.reserve(docs.size() + newDocs.size());
            for (auto& d : newDocs) {
                if (seenPaths.insert(normalizePathForCompare(d.filePath)).second) {
                    docs.push_back(std::move(d));
                }
            }
        };

        // Project content matches through current locations. Empty references are
        // authoritative and must never resurrect a retired canonical path.
        std::unordered_map<int64_t, std::vector<metadata::DocumentInfo>> locationCache;
        const auto currentLocations = [&](const metadata::DocumentInfo& document)
            -> Result<std::vector<metadata::DocumentInfo>> {
            if (!ctx_.metadataRepo->supportsDocumentPaths()) {
                return std::vector<metadata::DocumentInfo>{document};
            }
            if (const auto found = locationCache.find(document.id); found != locationCache.end()) {
                return found->second;
            }
            auto locations = retryMetadataOp(
                [&]() { return ctx_.metadataRepo->getDocumentPathReferences(document.id); }, 4,
                std::chrono::milliseconds(25), &metadataTelemetry);
            if (!locations) {
                return locations.error();
            }
            locationCache.emplace(document.id, locations.value());
            return locations;
        };
        auto convertToGrepCandidates =
            [&](std::vector<metadata::DocumentInfo> infos,
                bool expandLocations =
                    false) -> Result<std::vector<metadata::GrepCandidateProjection>> {
            std::vector<metadata::GrepCandidateProjection> out;
            for (const auto& document : infos) {
                auto locations = currentLocations(document);
                if (!locations) {
                    return locations.error();
                }
                for (auto& location : locations.value()) {
                    // Legacy hash-wide tags belong to the canonical location only.
                    if (!expandLocations && normalizePathForCompare(location.filePath) !=
                                                normalizePathForCompare(document.filePath)) {
                        continue;
                    }
                    metadata::GrepCandidateProjection p;
                    p.id = location.id;
                    p.filePath = std::move(location.filePath);
                    p.fileSize = location.fileSize;
                    p.sha256Hash = std::move(location.sha256Hash);
                    p.mimeType = std::move(location.mimeType);
                    p.contentExtracted = location.contentExtracted;
                    out.push_back(std::move(p));
                }
            }
            return out;
        };

        bool usedFtsForInitialCandidates = false;
        bool trigramPreFiltered = false;
        std::vector<std::string> trigramRequiredLiterals;
        if (!req.invert && !req.filesWithoutMatch) {
            if (req.literalText) {
                trigramRequiredLiterals.push_back(req.pattern);
            } else {
                trigramRequiredLiterals = literalExtraction.literals;
            }
        }
        // Trigram-first candidate discovery: query grep_trigram_fts and bounded uncovered IDs
        // before enumerating all documents in MetadataRepository. Falls back cleanly to full
        // enumeration when the index is unavailable, cold (>10K uncovered), hit set is huge,
        // or the query cannot be narrowed by required literals.
        constexpr std::size_t kTrigramFastPathMaxCandidates = 10000;
        constexpr std::size_t kUncoveredFallbackLimit = 10000;
        auto tryTrigramCandidateDiscovery = [&]() -> bool {
            if (req.invert || req.filesWithoutMatch || !req.tags.empty() ||
                trigramRequiredLiterals.empty() || !ctx_.metadataRepo->grepTrigramHasCoverage()) {
                return false;
            }
            auto matchesRes = retryMetadataOp(
                [&]() { return ctx_.metadataRepo->grepTrigramMatches(trigramRequiredLiterals); }, 4,
                std::chrono::milliseconds(25), &metadataTelemetry);
            if (!matchesRes || !matchesRes.value().has_value()) {
                return false;
            }
            const auto& hits = *matchesRes.value();
            if (hits.size() > kTrigramFastPathMaxCandidates) {
                return false;
            }
            auto uncoveredRes = retryMetadataOp(
                [&]() {
                    return ctx_.metadataRepo->grepTrigramUncoveredIds(kUncoveredFallbackLimit + 1);
                },
                4, std::chrono::milliseconds(25), &metadataTelemetry);
            if (!uncoveredRes || uncoveredRes.value().size() > kUncoveredFallbackLimit) {
                return false;
            }
            std::vector<int64_t> candidateIds;
            candidateIds.reserve(hits.size() + uncoveredRes.value().size());
            candidateIds.insert(candidateIds.end(), hits.begin(), hits.end());
            candidateIds.insert(candidateIds.end(), uncoveredRes.value().begin(),
                                uncoveredRes.value().end());
            std::sort(candidateIds.begin(), candidateIds.end());
            candidateIds.erase(std::unique(candidateIds.begin(), candidateIds.end()),
                               candidateIds.end());
            if (candidateIds.empty()) {
                trigramPreFiltered = true;
                spdlog::debug("[GrepService] Trigram-first candidate discovery: 0 hits + 0 "
                              "uncovered -> short-circuit empty");
                return true;
            }
            const bool singleChunkCandidates = candidateIds.size() <= 300;
            metadata::DocumentQueryOptions opts;
            opts.usePathLocations = true;
            opts.currentPathsOnly = true;
            opts.excludeBinaryMimeTypes = true;
            opts.documentIds = std::move(candidateIds);
            auto candidatesRes = retryMetadataOp(
                [&]() { return ctx_.metadataRepo->queryDocumentsForGrepCandidates(opts); }, 4,
                std::chrono::milliseconds(25), &metadataTelemetry);
            if (!candidatesRes) {
                return false;
            }
            addDocs(std::move(candidatesRes.value()),
                    singleChunkCandidates && canSkipSeenPathsAfterQuery());
            trigramPreFiltered = true;
            spdlog::debug("[GrepService] Trigram-first candidate discovery: {} hits + {} uncovered "
                          "-> {} candidate docs",
                          hits.size(), uncoveredRes.value().size(), docs.size());
            return true;
        };
        const auto candidateDiscoveryStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::candidate_discovery");
            if (!req.tags.empty()) {
                auto tRes = retryMetadataOp(
                    [&]() {
                        return ctx_.metadataRepo->findDocumentsByTags(req.tags, req.matchAllTags);
                    },
                    4, std::chrono::milliseconds(25), &metadataTelemetry);
                if (!tRes) {
                    return tRes.error();
                }
                auto canonical = convertToGrepCandidates(std::move(tRes.value()));
                if (!canonical) {
                    return canonical.error();
                }
                addDocs(std::move(canonical.value()));
                if (ctx_.metadataRepo->supportsDocumentPaths()) {
                    const auto addTaggedLocations =
                        [&](std::vector<std::string> tags) -> Result<void> {
                        metadata::DocumentQueryOptions options;
                        options.usePathLocations = true;
                        options.currentPathsOnly = true;
                        options.excludeBinaryMimeTypes = true;
                        options.tags = std::move(tags);
                        if (!req.scopePathPrefix.empty()) {
                            options.pathPrefix = req.scopePathPrefix;
                            options.prefixIsDirectory = true;
                            options.includeSubdirectories = true;
                        }
                        auto matches = retryMetadataOp(
                            [&]() {
                                return ctx_.metadataRepo->queryDocumentsForGrepCandidates(options);
                            },
                            4, std::chrono::milliseconds(25), &metadataTelemetry);
                        if (!matches) {
                            return matches.error();
                        }
                        addDocs(std::move(matches.value()));
                        return {};
                    };
                    if (req.matchAllTags) {
                        auto matched = addTaggedLocations(req.tags);
                        if (!matched) {
                            return matched.error();
                        }
                    } else {
                        for (const auto& tag : req.tags) {
                            auto matched = addTaggedLocations({tag});
                            if (!matched) {
                                return matched.error();
                            }
                        }
                    }
                }
            } else if (!req.pattern.empty() && isLikelyFtsPattern(req.pattern) &&
                       retrievalMode != search::QueryRetrievalMode::Literal &&
                       retrievalMode != search::QueryRetrievalMode::Path &&
                       !req.filesWithoutMatch && !req.invert) {
                auto sRes = retryMetadataOp(
                    [&]() { return ctx_.metadataRepo->search(req.pattern, max_docs_hot * 2); }, 4,
                    std::chrono::milliseconds(25), &metadataTelemetry);
                if (sRes && sRes.value().isSuccess() && !sRes.value().results.empty()) {
                    std::vector<metadata::DocumentInfo> ftsHits;
                    ftsHits.reserve(sRes.value().results.size());
                    for (const auto& r : sRes.value().results) {
                        ftsHits.push_back(r.document);
                    }
                    auto locations = convertToGrepCandidates(std::move(ftsHits), true);
                    if (!locations) {
                        return locations.error();
                    }
                    addDocs(std::move(locations.value()));
                    usedFtsForInitialCandidates = true;
                } else if (!req.includePatterns.empty()) {
                    auto patternDocsRes = retryMetadataOp(
                        [&]() {
                            return metadata::queryGrepCandidatesByGlobPatterns(
                                *ctx_.metadataRepo,
                                includePatternsForCandidateQuery(req.includePatterns), 0);
                        },
                        4, std::chrono::milliseconds(25), &metadataTelemetry);
                    if (patternDocsRes) {
                        addDocs(std::move(patternDocsRes.value()));
                    }
                } else if (!tryTrigramCandidateDiscovery()) {
                    auto allDocsRes = retryMetadataOp(
                        [&]() {
                            return metadata::queryGrepCandidatesByPattern(*ctx_.metadataRepo, "%");
                        },
                        4, std::chrono::milliseconds(25), &metadataTelemetry);
                    if (allDocsRes) {
                        addDocs(std::move(allDocsRes.value()), canSkipSeenPathsAfterQuery());
                    }
                }
            } else if (!req.includePatterns.empty()) {
                auto patternDocsRes = retryMetadataOp(
                    [&]() {
                        return metadata::queryGrepCandidatesByGlobPatterns(
                            *ctx_.metadataRepo,
                            includePatternsForCandidateQuery(req.includePatterns), 0);
                    },
                    4, std::chrono::milliseconds(25), &metadataTelemetry);
                if (patternDocsRes) {
                    addDocs(std::move(patternDocsRes.value()));
                    spdlog::debug("[GrepService] Filtered at SQL level by {} include patterns: {} "
                                  "docs",
                                  req.includePatterns.size(), docs.size());
                }
            } else if (!tryTrigramCandidateDiscovery()) {
                auto allDocsRes = retryMetadataOp(
                    [&]() {
                        return metadata::queryGrepCandidatesByPattern(*ctx_.metadataRepo, "%");
                    },
                    4, std::chrono::milliseconds(25), &metadataTelemetry);
                if (allDocsRes) {
                    addDocs(std::move(allDocsRes.value()), canSkipSeenPathsAfterQuery());
                }
            }
        }
        const auto tagAllowedPaths =
            req.tags.empty() ? std::unordered_set<std::string>{} : seenPaths;
        recordPhaseMetric(phaseTimings, "phase_candidate_discovery_ms",
                          "grep::phase::candidate_discovery_ms", candidateDiscoveryStart);

        bool literalFtsFallback = false;
        const auto literalFtsFilterStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::literal_fts_filter");
            if (req.literalText && !req.pattern.empty() && !docs.empty() && !req.invert &&
                !req.filesWithoutMatch && retrievalMode != search::QueryRetrievalMode::Literal &&
                retrievalMode != search::QueryRetrievalMode::Path && !usedFtsForInitialCandidates) {
                auto sRes = retryMetadataOp(
                    [&]() { return ctx_.metadataRepo->search(req.pattern, max_docs_hot); }, 4,
                    std::chrono::milliseconds(25), &metadataTelemetry);

                if (sRes && sRes.value().isSuccess()) {
                    if (!sRes.value().results.empty()) {
                        std::unordered_set<int64_t> ftsDocIds;
                        ftsDocIds.reserve(sRes.value().results.size());
                        for (const auto& r : sRes.value().results) {
                            ftsDocIds.insert(r.document.id);
                        }

                        std::vector<metadata::GrepCandidateProjection> filteredDocs;
                        filteredDocs.reserve(docs.size());
                        for (const auto& doc : docs) {
                            if (ftsDocIds.count(doc.id) > 0) {
                                filteredDocs.push_back(doc);
                            }
                        }
                        docs = std::move(filteredDocs);
                    } else {
                        literalFtsFallback = true;
                    }
                }
            }
        }
        recordPhaseMetric(phaseTimings, "phase_literal_fts_filter_ms",
                          "grep::phase::literal_fts_filter_ms", literalFtsFilterStart);

        const auto pathFilteringStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::path_filtering");
            if (docs.empty()) {
                spdlog::debug("[GrepService] No candidate documents found after initial "
                              "discovery.");
            }

            if (!req.paths.empty() || !req.includePatterns.empty()) {
                std::vector<metadata::GrepCandidateProjection> filtered;
                filtered.reserve(docs.size());

                for (auto& doc : docs) {
                    if (!pathFilterMatch(doc.filePath, req.paths))
                        continue;

                    if (!req.includePatterns.empty()) {
                        bool matches = false;
                        const std::string docGlobPath = normalizeForGlobMatch(doc.filePath);
                        for (const auto& pattern : req.includePatterns) {
                            if (yams::common::hasWildcard(pattern)) {
                                if (yams::app::services::utils::matchGlob(
                                        docGlobPath, normalizeForGlobMatch(pattern))) {
                                    matches = true;
                                    break;
                                }
                            } else {
                                const auto normalizedPattern = normalizeForGlobMatch(pattern);
                                if (!normalizedPattern.empty() &&
                                    features::string_contains(docGlobPath, normalizedPattern)) {
                                    matches = true;
                                    break;
                                }
                            }
                        }
                        if (!matches)
                            continue;
                    }

                    filtered.push_back(std::move(doc));
                }

                docs = std::move(filtered);
                spdlog::debug("[GrepService] After path/include filtering: {} documents remain",
                              docs.size());
            }

            if (docs.empty() && !trigramPreFiltered && pathTreeEnabled_ && !req.paths.empty() &&
                req.tags.empty() && req.includePatterns.empty()) {
                collectDocsFromPathTree(req, addDocs, metadataTelemetry);
                if (!docs.empty()) {
                    spdlog::debug("[GrepService] Path-tree traversal supplied {} candidate docs",
                                  docs.size());
                }
            }
        }
        recordPhaseMetric(phaseTimings, "phase_path_filtering_ms", "grep::phase::path_filtering_ms",
                          pathFilteringStart);

        const auto candidateClassificationStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::candidate_classification");
            const size_t maxFileSize = 100ULL * 1024 * 1024;
            size_t filesSkippedType = 0;
            size_t filesSkippedSize = 0;
            size_t filesSkippedGenerated = 0;
            std::vector<metadata::GrepCandidateProjection> filteredDocs;
            filteredDocs.reserve(docs.size());

            auto shouldSkipFile = [](const metadata::GrepCandidateProjection& doc) -> bool {
                if (doc.mimeType.starts_with("image/") || doc.mimeType.starts_with("video/") ||
                    doc.mimeType.starts_with("audio/") || doc.mimeType == "application/pdf" ||
                    doc.mimeType == "application/zip" || doc.mimeType == "application/x-tar" ||
                    doc.mimeType == "application/x-gzip" || doc.mimeType == "application/x-bzip2" ||
                    doc.mimeType == "application/octet-stream") {
                    return true;
                }

                const std::string_view filePathView(doc.filePath);
                std::string_view ext;
                if (const auto dotPos = filePathView.rfind('.');
                    dotPos != std::string_view::npos && dotPos < filePathView.size() - 1) {
                    ext = filePathView.substr(dotPos + 1);
                }
                // Fast-path common source/text extensions that are never binary build artifacts.
                auto isCommonSourceExt = [](std::string_view e) noexcept -> bool {
                    switch (e.size()) {
                        case 1:
                            return e == "c" || e == "h";
                        case 2:
                            return e == "cc" || e == "hh" || e == "py" || e == "rs" || e == "go" ||
                                   e == "ts" || e == "js" || e == "md" || e == "sh";
                        case 3:
                            return e == "cpp" || e == "hpp" || e == "cxx" || e == "hxx" ||
                                   e == "txt" || e == "yml" || e == "xml" || e == "sql" ||
                                   e == "css" || e == "tsx" || e == "jsx" || e == "lua";
                        case 4:
                            return e == "json" || e == "yaml" || e == "toml" || e == "html" ||
                                   e == "java" || e == "conf";
                        case 5:
                            return e == "build" || e == "meson" || e == "cmake" || e == "swift" ||
                                   e == "proto";
                        default:
                            return false;
                    }
                };
                if (isCommonSourceExt(ext)) {
                    return false;
                }

                std::string_view leafName = filePathView;
                if (const auto slashPos = filePathView.find_last_of("/\\");
                    slashPos != std::string_view::npos) {
                    leafName = filePathView.substr(slashPos + 1);
                }

                const auto isBinaryArtifactCategory = [](yams::magic::PruneCategory category) {
                    return category == yams::magic::PruneCategory::BuildObject ||
                           category == yams::magic::PruneCategory::BuildLibrary ||
                           category == yams::magic::PruneCategory::BuildExecutable ||
                           category == yams::magic::PruneCategory::BuildArchive ||
                           category == yams::magic::PruneCategory::Packages;
                };
                const auto leafCategory = yams::magic::getPruneCategory(leafName, ext);
                if (isBinaryArtifactCategory(leafCategory)) {
                    return true;
                }
                if (!isTextMime(doc.mimeType) && leafName.size() < filePathView.size()) {
                    const auto pathCategory = yams::magic::getPruneCategory(filePathView, ext);
                    if (isBinaryArtifactCategory(pathCategory)) {
                        return true;
                    }
                }

                return false;
            };

            const utils::PathScope scope{req.scopePathPrefix};
            for (auto& d : docs) {
                if (!req.scopePathPrefix.empty() &&
                    (!scope.contains(d.filePath) || utils::isGeneratedWorkspacePath(d.filePath))) {
                    ++filesSkippedGenerated;
                    continue;
                }
                if (shouldSkipFile(d)) {
                    filesSkippedType++;
                    continue;
                }

                if (static_cast<int64_t>(d.fileSize) > static_cast<int64_t>(maxFileSize)) {
                    filesSkippedSize++;
                    continue;
                }

                filteredDocs.push_back(std::move(d));
            }

            if (filesSkippedType > 0 || filesSkippedSize > 0) {
                spdlog::debug("[GrepService] Skipped {} unsuitable files ({} binary/artifacts, {} "
                              "oversized)",
                              filesSkippedType + filesSkippedSize, filesSkippedType,
                              filesSkippedSize);
            }

            docs = std::move(filteredDocs);
            phaseTimings["generated_candidates_rejected"] =
                static_cast<std::int64_t>(filesSkippedGenerated);
        }
        recordPhaseMetric(phaseTimings, "phase_candidate_classification_ms",
                          "grep::phase::candidate_classification_ms", candidateClassificationStart);
        if (grepCanceled()) {
            return canceledError();
        }

        // Trigram pre-filter: a document indexed at its current content that lacks a trigram of a
        // literal every match must contain cannot match, so it is not read. Documents not indexed,
        // or indexed at other content, are scanned as before. An inverted match needs the
        // documents without a match, so it never uses the index.
        std::optional<std::size_t> trigramSkipped;
        const auto trigramStart = GrepClock::now();
        if (ctx_.metadataRepo && !trigramPreFiltered && !req.invert && !req.filesWithoutMatch &&
            !docs.empty()) {
            if (!trigramRequiredLiterals.empty() && ctx_.metadataRepo->grepTrigramHasCoverage()) {
                auto matches = ctx_.metadataRepo->grepTrigramMatches(trigramRequiredLiterals);
                if (matches && matches.value()) {
                    auto coverage = ctx_.metadataRepo->grepTrigramCoverage();
                    if (coverage) {
                        const std::unordered_set<std::int64_t> hits(matches.value()->begin(),
                                                                    matches.value()->end());
                        const auto& covered = coverage.value();
                        const auto before = docs.size();
                        std::erase_if(docs, [&](const metadata::GrepCandidateProjection& doc) {
                            const auto it = covered.find(doc.id);
                            return it != covered.end() && it->second == doc.sha256Hash &&
                                   !hits.contains(doc.id);
                        });
                        trigramSkipped = before - docs.size();
                    }
                }
            }
        }
        recordPhaseMetric(phaseTimings, "phase_trigram_filter_ms", "grep::phase::trigram_filter_ms",
                          trigramStart);

        GrepResponse response;
        if (trigramPreFiltered) {
            response.searchStats["trigram_candidate_discovery"] = "true";
        }
        if (trigramSkipped) {
            response.searchStats["trigram_skipped"] = std::to_string(*trigramSkipped);
        }
        response.searchStats["generated_candidates_rejected"] =
            std::to_string(phaseTimings["generated_candidates_rejected"]);
        if (literalFtsFallback) {
            response.searchStats["fts_literal_fallback"] = "true";
        }
        response.totalMatches = 0;
        response.regexMatches = 0;
        response.semanticMatches = 0;

        response.filesSearched = docs.size();

        spdlog::debug("[GrepService] Using consolidated content scan path (CAS first, "
                      "extracted content fallback)");

        // Dynamic, bounded parallelism: prefer the host-provided governor budget (avoids raw
        // hardware_concurrency() + getloadavg() syscalls per RPC in daemon mode) and scale down
        // intra-request fanout as concurrent grep requests rise.
        size_t rec = 1;
        size_t hw = 1;
        if (ctx_.grepWorkerCapProvider) {
            const uint32_t governedCap = std::max<uint32_t>(1u, ctx_.grepWorkerCapProvider());
            hw = static_cast<size_t>(governedCap);
            rec = hw;
        } else {
            hw = std::max<size_t>(1, std::thread::hardware_concurrency());
            rec = hw > 1 ? (hw - 1) : 1;
#if !defined(_WIN32) && !defined(__ANDROID__)
            double loads[3] = {0, 0, 0};
            if (getloadavg(loads, 3) == 3) {
                double load1 = loads[0];
                double capacity = std::max(0.0, static_cast<double>(hw) - load1);
                rec = static_cast<size_t>(std::clamp(capacity, 1.0, static_cast<double>(hw)));
            }
#endif
        }
        size_t perRequestCap = 4;
        if (activeGuard.active() >= 4) {
            perRequestCap = 1;
        } else if (activeGuard.active() >= 2) {
            perRequestCap = 2;
        }
        size_t workers = std::min<size_t>({rec, hw, perRequestCap});
        workers = std::min(workers, docs.size() > 0 ? docs.size() : size_t{1});

        const int ftsCandidateLimit = std::max(0, max_docs_hot);
        spdlog::debug("[GrepService] starting worker scan: docs={} tags={} paths={} includes={} "
                      "active={} fts_candidate_limit={} budget_ms={}",
                      docs.size(), req.tags.size(), req.paths.size(), req.includePatterns.size(),
                      activeRequests, ftsCandidateLimit, budget_ms);
        const auto workerScanStart = GrepClock::now();
        std::atomic<size_t> next{0};
        std::mutex outMutex;
        std::vector<GrepFileResult> outResults;
        outResults.reserve(docs.size());
        std::unordered_set<std::string> filesWith;
        std::unordered_set<std::string> filesWithout;
        std::atomic<size_t> totalMatches{0};
        std::atomic<size_t> regexMatches{0};
        std::atomic<std::uint64_t> docsScanned{0};
        std::atomic<std::uint64_t> linesScanned{0};
        std::atomic<std::uint64_t> bytesScanned{0};
        std::atomic<std::uint64_t> bmhPrefilterSkips{0};
        std::atomic<std::uint64_t> regexSearchCalls{0};
        std::atomic<std::uint64_t> regexScanNs{0};
        std::atomic<std::uint64_t> matchRenderNs{0};
        std::atomic<std::uint64_t> matchesRendered{0};
        std::atomic<std::uint64_t> contentRetrievalMs{0};
        std::atomic<bool> stop{false};
        // Set only when the time budget ended the scan; `stop` also covers the result cap and
        // cancellation.
        std::atomic<bool> budgetExpired{false};
        std::mutex errorMutex;
        std::vector<Error> workerErrors;
        workerErrors.reserve(workers);

        struct WorkerBreakdown {
            std::uint64_t totalMs{0};
            std::uint64_t retrievalMs{0};
            std::uint64_t regexMs{0};
            std::uint64_t renderMicros{0};
            std::uint64_t otherMs{0};
            std::uint64_t docsScanned{0};
            std::uint64_t linesScanned{0};
        };
        std::mutex workerBreakdownMutex;
        std::vector<WorkerBreakdown> workerBreakdowns;
        workerBreakdowns.reserve(workers);

        constexpr size_t kContentBatchSize = 32;
#ifdef TRACY_ENABLE
        const bool collectDetailedTiming = true;
#else
        const bool collectDetailedTiming = spdlog::should_log(spdlog::level::debug);
#endif
        const auto extractBasename = [](std::string_view p) noexcept -> std::string_view {
            while (!p.empty() && (p.back() == '/' || p.back() == '\\')) {
                p.remove_suffix(1);
            }
            const auto pos = p.find_last_of("/\\");
            return (pos == std::string_view::npos) ? p : p.substr(pos + 1);
        };

        auto worker = [&]() {
            YAMS_ZONE_SCOPED_N("grep_service::worker_thread");
            std::uint64_t localDocsScanned = 0;
            std::uint64_t localLinesScanned = 0;
            std::uint64_t localBytesScanned = 0;
            std::uint64_t localBmhPrefilterSkips = 0;
            std::uint64_t localRegexSearchCalls = 0;
            std::uint64_t localRegexScanNs = 0;
            std::uint64_t localMatchRenderNs = 0;
            std::uint64_t localMatchesRendered = 0;
            std::uint64_t localContentRetrievalMs = 0;
            const auto workerStart = GrepClock::now();
            std::vector<size_t> docBatchIndices;
            std::vector<std::string> localFilesWithout;
            docBatchIndices.reserve(kContentBatchSize);

            while (true) {
                if (stop.load(std::memory_order_relaxed))
                    break;
                if (grepCanceled()) {
                    stop.store(true, std::memory_order_relaxed);
                    break;
                }
                if (budget_ms > 0) {
                    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                        GrepClock::now() - start_time);
                    if (elapsed.count() >= budget_ms) {
                        budgetExpired.store(true, std::memory_order_relaxed);
                        stop.store(true, std::memory_order_relaxed);
                        break;
                    }
                }
                docBatchIndices.clear();
                while (docBatchIndices.size() < kContentBatchSize) {
                    size_t i = next.fetch_add(1);
                    if (i >= docs.size())
                        break;
                    docBatchIndices.push_back(i);
                }
                if (docBatchIndices.empty())
                    break;

                std::unordered_map<int64_t, metadata::DocumentContent> extractedContentBatch;
                bool fetchedExtractedFallback = false;

                for (size_t batchPos = 0; batchPos < docBatchIndices.size(); ++batchPos) {
                    if (stop.load(std::memory_order_relaxed)) {
                        break;
                    }
                    const size_t docIndex = docBatchIndices[batchPos];
                    const auto& doc = docs[docIndex];
                    ++localDocsScanned;

                    // NOTE: path and include-pattern filtering already applied before
                    // docs entered the worker pool (lines ~663-702). No re-check needed.

                    auto isWordCharExtended = [](char c) -> bool {
                        // Treat '-' as part of a word to avoid counting 'foo' in 'foo-bar'
                        return std::isalnum(static_cast<unsigned char>(c)) || c == '-';
                    };
                    auto boundaryOk = [&](const std::string& line, size_t pos, size_t len) -> bool {
                        if (!req.word)
                            return true;
                        bool beforeOk = (pos == 0) || !isWordCharExtended(line[pos - 1]);
                        bool afterOk =
                            (pos + len >= line.size()) || !isWordCharExtended(line[pos + len]);
                        return beforeOk && afterOk;
                    };
                    auto countMatches = [&](const std::string& line) -> size_t {
                        size_t count = 0;

                        // Two-phase matching: BMH literal pre-filter → regex validation
                        if (bmhSearcher && !req.literalText) {
                            if (bmhSearcher->find(line) == std::string::npos) {
                                ++localBmhPrefilterSkips;
                                return 0;
                            }
                        }

                        if (req.literalText && bmhSearcher) {
                            size_t from = 0;
                            while (true) {
                                auto pos = bmhSearcher->find(line, from);
                                if (pos == std::string::npos)
                                    break;
                                if (boundaryOk(line, pos, rawPattern.size()))
                                    ++count;
                                from = pos + 1;
                            }
                            return count;
                        }

                        // Regex path: full pattern matching (after literal pre-filter if
                        // applicable)
                        const char* lineData = line.c_str();
                        const size_t lineLen = line.size();
                        size_t searchOffset = 0;
                        const auto regexScanStart =
                            collectDetailedTiming ? GrepClock::now() : GrepClock::time_point{};
                        while (searchOffset <= lineLen) {
                            ++localRegexSearchCalls;
                            auto m = re.findNext(lineData, lineLen, searchOffset);
                            if (!m)
                                break;
                            if (boundaryOk(line, m->position, m->length))
                                ++count;
                            searchOffset = m->position + std::max<size_t>(m->length, 1);
                        }
                        if (collectDetailedTiming) {
                            localRegexScanNs += static_cast<std::uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    GrepClock::now() - regexScanStart)
                                    .count());
                        }
                        return count;
                    };

                    GrepFileResult fileResult;
                    fileResult.matchCount = 0;
                    size_t ln_counter = 0;
                    const size_t beforeCtx = static_cast<size_t>(
                        std::max(0, req.context > 0 ? req.context : req.beforeContext));
                    const size_t afterCtx = static_cast<size_t>(
                        std::max(0, req.context > 0 ? req.context : req.afterContext));
                    std::deque<std::string> recentBefore;
                    std::vector<size_t> pendingAfterMatchIdx;
                    auto pushBefore = [&](const std::string& sanitizedLine) {
                        if (beforeCtx == 0)
                            return;
                        recentBefore.push_back(sanitizedLine);
                        if (recentBefore.size() > beforeCtx) {
                            recentBefore.pop_front();
                        }
                    };
                    auto onLine = [&](const std::string& line) {
                        if (stop.load(std::memory_order_relaxed))
                            return;
                        ++ln_counter;
                        if (budget_ms > 0 && (ln_counter & 511U) == 0) {
                            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                                GrepClock::now() - start_time);
                            if (elapsed.count() >= budget_ms) {
                                budgetExpired.store(true, std::memory_order_relaxed);
                                stop.store(true, std::memory_order_relaxed);
                                return;
                            }
                        }
                        if (!pendingAfterMatchIdx.empty()) {
                            const std::string sanitized = yams::common::sanitizeUtf8(line);
                            size_t writeIdx = 0;
                            for (size_t idx : pendingAfterMatchIdx) {
                                auto& afterVec = fileResult.matches[idx].after;
                                afterVec.push_back(sanitized);
                                if (afterVec.size() < afterCtx) {
                                    pendingAfterMatchIdx[writeIdx++] = idx;
                                }
                            }
                            pendingAfterMatchIdx.resize(writeIdx);
                        }
                        const bool hitPerFileCap =
                            req.maxCount > 0 &&
                            static_cast<int>(fileResult.matchCount) >= req.maxCount;
                        if (hitPerFileCap) {
                            return;
                        }
                        size_t n = countMatches(line);
                        bool matched = (n > 0);
                        if (req.invert) {
                            matched = !matched;
                            if (matched) {
                                n = 1;
                            }
                        }
                        if (!matched) {
                            if (beforeCtx > 0) {
                                pushBefore(yams::common::sanitizeUtf8(line));
                            }
                            return;
                        }

                        if (max_total_results > 0) {
                            const size_t limit = static_cast<size_t>(max_total_results);
                            size_t prev = totalMatches.fetch_add(n, std::memory_order_relaxed);
                            if (prev >= limit) {
                                totalMatches.fetch_sub(n, std::memory_order_relaxed);
                                stop.store(true, std::memory_order_relaxed);
                                return;
                            }
                            const size_t remaining = limit - prev;
                            if (n > remaining) {
                                const size_t overflow = n - remaining;
                                totalMatches.fetch_sub(overflow, std::memory_order_relaxed);
                                n = remaining;
                            }
                            if (n == 0) {
                                stop.store(true, std::memory_order_relaxed);
                                return;
                            }
                            if ((prev + n) >= limit) {
                                stop.store(true, std::memory_order_relaxed);
                            }
                        }

                        fileResult.matchCount += n;
                        ++fileResult.matchedLines;
                        if (req.count)
                            return;
                        const auto renderFieldsStart =
                            collectDetailedTiming ? GrepClock::now() : GrepClock::time_point{};
                        GrepMatch gm;
                        gm.matchType =
                            req.literalText ? std::string("literal") : std::string("regex");
                        gm.confidence = 1.0;
                        // Always report the real line; lineNumbers only controls display.
                        gm.lineNumber = ln_counter;
                        gm.line = yams::common::sanitizeUtf8(line);
                        if (collectDetailedTiming) {
                            localMatchRenderNs += static_cast<std::uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    GrepClock::now() - renderFieldsStart)
                                    .count());
                        }
                        if (!req.invert && !req.literalText) {
                            const auto regexScanStart =
                                collectDetailedTiming ? GrepClock::now() : GrepClock::time_point{};
                            ++localRegexSearchCalls;
                            auto firstMatch = re.findFirst(line);
                            if (firstMatch) {
                                gm.columnStart = firstMatch->position + 1;
                                gm.columnEnd = gm.columnStart + firstMatch->length;
                            }
                            if (collectDetailedTiming) {
                                localRegexScanNs += static_cast<std::uint64_t>(
                                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        GrepClock::now() - regexScanStart)
                                        .count());
                            }
                        } else if (!req.invert && req.literalText) {
                            auto pos = line.find(rawPattern);
                            if (pos != std::string::npos) {
                                gm.columnStart = pos + 1;
                                gm.columnEnd = gm.columnStart + rawPattern.size();
                            }
                        }
                        const auto renderAppendStart =
                            collectDetailedTiming ? GrepClock::now() : GrepClock::time_point{};
                        if (beforeCtx > 0 && !recentBefore.empty()) {
                            gm.before.assign(recentBefore.begin(), recentBefore.end());
                        }
                        const std::string sanitizedMatchLine = gm.line;
                        const size_t appendedIdx = fileResult.matches.size();
                        fileResult.matches.push_back(std::move(gm));
                        if (afterCtx > 0) {
                            pendingAfterMatchIdx.push_back(appendedIdx);
                        }
                        if (beforeCtx > 0) {
                            pushBefore(sanitizedMatchLine);
                        }
                        if (collectDetailedTiming) {
                            localMatchRenderNs += static_cast<std::uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    GrepClock::now() - renderAppendStart)
                                    .count());
                        }
                        ++localMatchesRendered;
                    };

                    // Consolidated scan path: prefer indexed blob bytes, then fall back to
                    // extracted indexed text if blob retrieval is unavailable.
                    const auto retrievalStart =
                        collectDetailedTiming ? GrepClock::now() : GrepClock::time_point{};
                    std::shared_ptr<const std::vector<std::byte>> cachedBytes;
                    bool fileHasCR = false;
                    bool knownCRStatus = false;
                    if (ctx_.verifiedBlobCache && !doc.sha256Hash.empty()) {
                        if (auto entry = ctx_.verifiedBlobCache->getEntry(doc.sha256Hash)) {
                            cachedBytes = std::move(entry->data);
                            fileHasCR = entry->hasCarriageReturn;
                            knownCRStatus = true;
                        }
                    }
                    std::vector<std::byte> fetchedBytes;
                    const char* data = nullptr;
                    size_t dataSize = 0;
                    bool hasBytes = false;
                    if (cachedBytes) {
                        data = reinterpret_cast<const char*>(cachedBytes->data());
                        dataSize = cachedBytes->size();
                        hasBytes = true;
                    } else {
                        auto bytesResult = ctx_.store->retrieveBytes(doc.sha256Hash);
                        if (bytesResult) {
                            if (ctx_.verifiedBlobCache && !doc.sha256Hash.empty() &&
                                bytesResult.value().size() <=
                                    ctx_.verifiedBlobCache->maxEntryBytes()) {
                                auto shared = std::make_shared<const std::vector<std::byte>>(
                                    std::move(bytesResult).value());
                                ctx_.verifiedBlobCache->put(doc.sha256Hash, shared);
                                cachedBytes = std::move(shared);
                                data = reinterpret_cast<const char*>(cachedBytes->data());
                                dataSize = cachedBytes->size();
                            } else {
                                fetchedBytes = std::move(bytesResult).value();
                                data = reinterpret_cast<const char*>(fetchedBytes.data());
                                dataSize = fetchedBytes.size();
                            }
                            hasBytes = true;
                        }
                    }
                    if (collectDetailedTiming) {
                        localContentRetrievalMs += static_cast<std::uint64_t>(
                            std::chrono::duration_cast<std::chrono::milliseconds>(GrepClock::now() -
                                                                                  retrievalStart)
                                .count());
                    }

                    if (hasBytes) {
                        localBytesScanned += dataSize;
                        if (!knownCRStatus) {
                            fileHasCR = (dataSize > 0 && memchr(data, '\r', dataSize) != nullptr);
                        }

                        // Fast path: when no CR stripping, context lines, or inversion are needed
                        // and we have a required BMH literal, jump directly from match to match
                        // instead of splitting and copying every non-matching line in the file.
                        const bool useMatchJump = !req.invert && beforeCtx == 0 && afterCtx == 0 &&
                                                  bmhSearcher != nullptr && !fileHasCR &&
                                                  rawPattern.find('\n') == std::string::npos;
                        if (useMatchJump) {
                            const std::string_view fileView(data, dataSize);
                            size_t hitPos = bmhSearcher->find(fileView, 0);
                            if (hitPos == std::string::npos) {
                                ++localBmhPrefilterSkips;
                            } else {
                                size_t countedOffset = 0;
                                std::string lineBuffer;
                                while (hitPos != std::string::npos &&
                                       !stop.load(std::memory_order_relaxed)) {
                                    size_t lineStart = hitPos;
                                    while (lineStart > countedOffset &&
                                           data[lineStart - 1] != '\n') {
                                        --lineStart;
                                    }
                                    // Advance ln_counter across skipped non-matching lines.
                                    ln_counter += SimdNewlineScanner::countNewlines(
                                        data + countedOffset, lineStart - countedOffset);
                                    const size_t relNl = SimdNewlineScanner::findNewline(
                                        data + hitPos, dataSize - hitPos);
                                    const size_t lineEnd = hitPos + relNl;
                                    lineBuffer.assign(data + lineStart, lineEnd - lineStart);
                                    onLine(lineBuffer);

                                    if (req.maxCount > 0 &&
                                        static_cast<int>(fileResult.matchCount) >= req.maxCount) {
                                        break;
                                    }

                                    const size_t nextScan =
                                        (lineEnd < dataSize) ? (lineEnd + 1) : dataSize;
                                    countedOffset = nextScan;
                                    if (nextScan >= dataSize) {
                                        break;
                                    }
                                    hitPos = bmhSearcher->find(fileView, nextScan);
                                }
                            }
                        } else {
                            // Whole-buffer literal pre-check: when no '\r' exists to fuse across CR
                            // stripping and the required BMH literal does not appear anywhere in
                            // the file, no line can match.
                            const bool skipWholeFile =
                                !req.invert && bmhSearcher != nullptr && !fileHasCR &&
                                bmhSearcher->find(std::string_view(data, dataSize)) ==
                                    std::string::npos;
                            if (skipWholeFile) {
                                ++localBmhPrefilterSkips;
                            } else {
                                const char* p = data;
                                const char* end = data + dataSize;
                                std::string lineBuffer;
                                while (p < end) {
                                    if (stop.load(std::memory_order_relaxed))
                                        break;
                                    size_t remaining = static_cast<size_t>(end - p);
                                    size_t nlOffset = SimdNewlineScanner::findNewline(p, remaining);

                                    const char* lineEnd =
                                        (nlOffset < remaining) ? (p + nlOffset) : end;
                                    size_t lineLen = static_cast<size_t>(lineEnd - p);

                                    size_t trimLen = lineLen;
                                    if (fileHasCR && trimLen > 0 && p[trimLen - 1] == '\r')
                                        --trimLen;

                                    if (fileHasCR && trimLen > 0 &&
                                        memchr(p, '\r', trimLen) != nullptr) {
                                        lineBuffer.clear();
                                        const char* q = p;
                                        const char* segEnd = p + trimLen;
                                        while (q < segEnd) {
                                            const char* r = static_cast<const char*>(
                                                memchr(q, '\r', static_cast<size_t>(segEnd - q)));
                                            if (!r) {
                                                lineBuffer.append(q, segEnd);
                                                break;
                                            }
                                            lineBuffer.append(q, r);
                                            q = r + 1;
                                        }
                                        onLine(lineBuffer);
                                    } else {
                                        lineBuffer.assign(p, trimLen);
                                        onLine(lineBuffer);
                                    }

                                    if (req.maxCount > 0 &&
                                        static_cast<int>(fileResult.matchCount) >= req.maxCount &&
                                        pendingAfterMatchIdx.empty())
                                        break;

                                    p = (nlOffset < remaining) ? (p + nlOffset + 1) : end;
                                }
                            }
                        }
                    } else {
                        if (!fetchedExtractedFallback && doc.contentExtracted &&
                            ctx_.metadataRepo) {
                            fetchedExtractedFallback = true;
                            std::vector<int64_t> extractedDocIds;
                            extractedDocIds.reserve(docBatchIndices.size() - batchPos);
                            for (size_t j = batchPos; j < docBatchIndices.size(); ++j) {
                                const auto& candidate = docs[docBatchIndices[j]];
                                if (candidate.contentExtracted) {
                                    extractedDocIds.push_back(candidate.id);
                                }
                            }
                            if (!extractedDocIds.empty()) {
                                const auto batchStart = GrepClock::now();
                                auto batchResult = retryMetadataOp(
                                    [&]() {
                                        return ctx_.metadataRepo->batchGetContent(extractedDocIds);
                                    },
                                    4, std::chrono::milliseconds(25), &metadataTelemetry);
                                localContentRetrievalMs += static_cast<std::uint64_t>(
                                    std::chrono::duration_cast<std::chrono::milliseconds>(
                                        GrepClock::now() - batchStart)
                                        .count());
                                if (batchResult) {
                                    extractedContentBatch = std::move(batchResult.value());
                                }
                            }
                        }
                        if (auto extractedIt = extractedContentBatch.find(doc.id);
                            extractedIt != extractedContentBatch.end()) {
                            localBytesScanned += extractedIt->second.contentText.size();
                            std::istringstream iss(extractedIt->second.contentText);
                            std::string line;
                            while (std::getline(iss, line)) {
                                if (!line.empty() && line.back() == '\r')
                                    line.pop_back();
                                onLine(line);
                                if (req.maxCount > 0 &&
                                    static_cast<int>(fileResult.matchCount) >= req.maxCount &&
                                    pendingAfterMatchIdx.empty())
                                    break;
                                if (budget_ms > 0) {
                                    auto e2 = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        GrepClock::now() - start_time);
                                    if (e2.count() >= budget_ms) {
                                        budgetExpired.store(true, std::memory_order_relaxed);
                                        stop.store(true, std::memory_order_relaxed);
                                        break;
                                    }
                                }
                            }
                        } else {
                            continue;
                        }
                    }

                    // Early exit shaping for files-only/paths-only
                    if (req.filesWithMatches || req.pathsOnly || req.filesWithoutMatch) {
                        // Defer formatting to caller; we just track counts and file sets below
                    }

                    localLinesScanned += ln_counter;

                    if (fileResult.matchCount > 0) {
                        fileResult.file = doc.filePath;
                        fileResult.hash = doc.sha256Hash;
                        fileResult.fileName = std::string(extractBasename(doc.filePath));
                        std::lock_guard<std::mutex> lk(outMutex);
                        spdlog::debug("[GrepService] matched '{}' count={}", fileResult.file,
                                      fileResult.matchCount);
                        if (max_total_results <= 0) {
                            totalMatches += static_cast<size_t>(fileResult.matchCount);
                        }
                        regexMatches += static_cast<size_t>(fileResult.matchCount);
                        filesWith.insert(fileResult.file);
                        if (!req.filesWithMatches && !req.pathsOnly)
                            outResults.push_back(std::move(fileResult));

                        // PERFORMANCE: Stop early if we've hit the result limit
                        if (max_total_results > 0 &&
                            totalMatches >= static_cast<size_t>(max_total_results)) {
                            spdlog::info(
                                "[GrepService] Hit result limit ({} matches), stopping early",
                                totalMatches.load());
                            stop.store(true, std::memory_order_relaxed);
                        }
                    } else {
                        localFilesWithout.push_back(doc.filePath);
                    }
                }
            }

            if (!localFilesWithout.empty()) {
                std::lock_guard<std::mutex> lk(outMutex);
                filesWithout.reserve(filesWithout.size() + localFilesWithout.size());
                for (auto& fp : localFilesWithout) {
                    filesWithout.insert(std::move(fp));
                }
            }

            docsScanned.fetch_add(localDocsScanned, std::memory_order_relaxed);
            linesScanned.fetch_add(localLinesScanned, std::memory_order_relaxed);
            bytesScanned.fetch_add(localBytesScanned, std::memory_order_relaxed);
            bmhPrefilterSkips.fetch_add(localBmhPrefilterSkips, std::memory_order_relaxed);
            regexSearchCalls.fetch_add(localRegexSearchCalls, std::memory_order_relaxed);
            regexScanNs.fetch_add(localRegexScanNs, std::memory_order_relaxed);
            matchRenderNs.fetch_add(localMatchRenderNs, std::memory_order_relaxed);
            matchesRendered.fetch_add(localMatchesRendered, std::memory_order_relaxed);
            contentRetrievalMs.fetch_add(localContentRetrievalMs, std::memory_order_relaxed);

            const auto workerTotalMs =
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                               GrepClock::now() - workerStart)
                                               .count());
            const auto workerRegexMs =
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                               std::chrono::nanoseconds(localRegexScanNs))
                                               .count());
            const auto workerRenderMicros =
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                               std::chrono::nanoseconds(localMatchRenderNs))
                                               .count());
            const auto workerRenderMs = workerRenderMicros / 1000;
            const auto accountedMs = workerRegexMs + localContentRetrievalMs + workerRenderMs;
            const auto workerOtherMs =
                (workerTotalMs > accountedMs) ? (workerTotalMs - accountedMs) : 0;

            {
                std::lock_guard<std::mutex> lk(workerBreakdownMutex);
                workerBreakdowns.push_back(WorkerBreakdown{.totalMs = workerTotalMs,
                                                           .retrievalMs = localContentRetrievalMs,
                                                           .regexMs = workerRegexMs,
                                                           .renderMicros = workerRenderMicros,
                                                           .otherMs = workerOtherMs,
                                                           .docsScanned = localDocsScanned,
                                                           .linesScanned = localLinesScanned});
            }
        };

        // Wrap lambda in std::function to avoid C++20 immediate function evaluation issues
        std::function<void()> workerFunc = worker;

        {
            YAMS_ZONE_SCOPED_N("grep_service::worker_scan");
            if (workers <= 1) {
                worker();
            } else {
                std::vector<std::thread> ths;
                ths.reserve(workers - 1);
                for (size_t t = 1; t < workers; ++t)
                    ths.emplace_back(workerFunc);
                worker();
                for (auto& th : ths)
                    th.join();
            }
        }
        if (grepCanceled()) {
            return canceledError();
        }

        auto workers_duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    GrepClock::now() - workerScanStart)
                                    .count();
        recordPhaseMetric(phaseTimings, "phase_worker_scan_ms", "grep::phase::worker_scan_ms",
                          workerScanStart);
        spdlog::debug("[GrepTrace] Regex matching across {} files took {}ms.",
                      response.filesSearched, workers_duration);
        YAMS_PLOT("grep::docs_scanned",
                  static_cast<int64_t>(docsScanned.load(std::memory_order_relaxed)));
        YAMS_PLOT("grep::lines_scanned",
                  static_cast<int64_t>(linesScanned.load(std::memory_order_relaxed)));
        YAMS_PLOT("grep::bytes_scanned",
                  static_cast<int64_t>(bytesScanned.load(std::memory_order_relaxed)));
        YAMS_PLOT("grep::bmh_prefilter_skips",
                  static_cast<int64_t>(bmhPrefilterSkips.load(std::memory_order_relaxed)));
        YAMS_PLOT("grep::regex_search_calls",
                  static_cast<int64_t>(regexSearchCalls.load(std::memory_order_relaxed)));
        const auto regexScanMs = static_cast<int64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::nanoseconds(regexScanNs.load(std::memory_order_relaxed)))
                .count());
        const auto matchRenderUs = static_cast<int64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::nanoseconds(matchRenderNs.load(std::memory_order_relaxed)))
                .count());
        YAMS_PLOT("grep::regex_scan_ms", regexScanMs);
        YAMS_PLOT("grep::match_render_us", matchRenderUs);
        YAMS_PLOT("grep::matches_rendered",
                  static_cast<int64_t>(matchesRendered.load(std::memory_order_relaxed)));
        YAMS_PLOT("grep::content_retrieval_ms",
                  static_cast<int64_t>(contentRetrievalMs.load(std::memory_order_relaxed)));

        WorkerBreakdown criticalWorker;
        std::uint64_t workerTotalSumMs = 0;
        std::uint64_t workerRetrievalSumMs = 0;
        std::uint64_t workerRegexSumMs = 0;
        std::uint64_t workerRenderSumMicros = 0;
        std::uint64_t workerOtherSumMs = 0;
        {
            std::lock_guard<std::mutex> lk(workerBreakdownMutex);
            for (const auto& worker : workerBreakdowns) {
                workerTotalSumMs += worker.totalMs;
                workerRetrievalSumMs += worker.retrievalMs;
                workerRegexSumMs += worker.regexMs;
                workerRenderSumMicros += worker.renderMicros;
                workerOtherSumMs += worker.otherMs;
                if (worker.totalMs > criticalWorker.totalMs) {
                    criticalWorker = worker;
                }
            }
        }

        YAMS_PLOT("grep::phase::worker_critical_total_ms",
                  static_cast<int64_t>(criticalWorker.totalMs));
        YAMS_PLOT("grep::phase::worker_critical_content_retrieval_ms",
                  static_cast<int64_t>(criticalWorker.retrievalMs));
        YAMS_PLOT("grep::phase::worker_critical_regex_scan_ms",
                  static_cast<int64_t>(criticalWorker.regexMs));
        YAMS_PLOT("grep::phase::worker_critical_match_render_us",
                  static_cast<int64_t>(criticalWorker.renderMicros));
        YAMS_PLOT("grep::phase::worker_critical_other_ms",
                  static_cast<int64_t>(criticalWorker.otherMs));

        {
            std::lock_guard<std::mutex> lk(errorMutex);
            if (!workerErrors.empty())
                return workerErrors.front();
        }

        response.results = std::move(outResults);
        response.filesWith = std::vector<std::string>(filesWith.begin(), filesWith.end());
        response.filesWithout = std::vector<std::string>(filesWithout.begin(), filesWithout.end());
        std::sort(response.filesWith.begin(), response.filesWith.end());
        std::sort(response.filesWithout.begin(), response.filesWithout.end());
        if (req.pathsOnly) {
            const auto& source = req.filesWithoutMatch ? response.filesWithout : response.filesWith;
            std::unordered_set<std::string> seen;
            for (const auto& path : source) {
                path_projection::appendUniquePath(response.pathsOnly, seen, path);
            }
        }
        spdlog::debug("[GrepService] filesWith={} filesWithout={} results={} pathsOnly={} "
                      "totalMatches={}",
                      response.filesWith.size(), response.filesWithout.size(),
                      response.results.size(), response.pathsOnly.size(), response.totalMatches);
        response.totalMatches = totalMatches.load();
        response.regexMatches = regexMatches.load();
        response.queryInfo = "grep: parallel regex scan";
        response.searchStats["workers"] = std::to_string(workers);
        response.searchStats["files_scanned"] = std::to_string(response.filesSearched);
        const auto relationEnrichmentStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::relation_enrichment");
            if (!response.results.empty() && ctx_.kgStore) {
                const auto enriched = annotateResultRelations(response.results, ctx_.kgStore.get());
                response.searchStats["relation_results_enriched"] = std::to_string(enriched);
            }
        }
        recordPhaseMetric(phaseTimings, "phase_relation_enrichment_ms",
                          "grep::phase::relation_enrichment_ms", relationEnrichmentStart);

        const auto semanticPhaseStart = GrepClock::now();
        {
            YAMS_ZONE_SCOPED_N("grep_service::semantic_phase");
            if (!req.regexOnly && req.semanticLimit > 0 && !req.invert && !req.filesWithoutMatch &&
                !req.pathsOnly && !req.count &&
                retrievalMode != search::QueryRetrievalMode::Literal &&
                retrievalMode != search::QueryRetrievalMode::Path) {
                try {
                    size_t topk = static_cast<size_t>(std::max(1, req.semanticLimit)) * 3;

                    std::shared_ptr<yams::search::SearchEngine> eng = ctx_.searchEngine;
                    if (!eng) {
                        const auto buildStart = GrepClock::now();
                        yams::search::SearchEngineBuilder builder;
                        builder.withMetadataRepo(ctx_.metadataRepo);
                        if (ctx_.vectorDatabase) {
                            builder.withVectorDatabase(ctx_.vectorDatabase);
                        }
                        auto opts = yams::search::SearchEngineBuilder::BuildOptions::makeDefault();
                        opts.config.maxResults = topk;
                        auto engRes = builder.buildEmbedded(opts);
                        if (engRes) {
                            eng = engRes.value();
                        }
                        const auto buildDuration =
                            std::chrono::duration_cast<std::chrono::milliseconds>(GrepClock::now() -
                                                                                  buildStart)
                                .count();
                        response.searchStats["semantic_engine_build_ms"] =
                            std::to_string(buildDuration);
                        YAMS_PLOT("grep::semantic_engine_build_ms", buildDuration);
                        spdlog::debug("[GrepTrace] Built fresh SearchEngine for semantic search in "
                                      "{}ms.",
                                      buildDuration);
                    }

                    if (eng) {
                        yams::search::SearchParams params;
                        params.limit = static_cast<int>(topk);
                        auto hres = eng->search(req.pattern, params);
                        if (hres) {
                            std::set<std::string> regexFiles;
                            for (const auto& fr : response.results) {
                                regexFiles.insert(fr.file);
                            }
                            std::vector<yams::metadata::SearchResult> sem;
                            for (const auto& hit : hres.value()) {
                                auto locations = currentLocations(hit.document);
                                if (!locations) {
                                    return locations.error();
                                }
                                for (auto& location : locations.value()) {
                                    auto projected = hit;
                                    projected.document = std::move(location);
                                    sem.push_back(std::move(projected));
                                }
                            }
                            int taken = 0;
                            const utils::PathScope semanticScope{req.scopePathPrefix};
                            for (const auto& r : sem) {
                                const std::string& path = r.document.filePath;
                                if (path.empty()) {
                                    continue;
                                }
                                if (!req.scopePathPrefix.empty() &&
                                    (!semanticScope.contains(path) ||
                                     utils::isGeneratedWorkspacePath(path))) {
                                    continue;
                                }
                                if (!req.tags.empty() &&
                                    !tagAllowedPaths.contains(normalizePathForCompare(path))) {
                                    continue;
                                }
                                if (!pathFilterMatch(path, req.paths)) {
                                    continue;
                                }
                                if (!req.includePatterns.empty()) {
                                    bool ok = false;
                                    const std::string pathGlob = normalizeForGlobMatch(path);
                                    for (const auto& p : req.includePatterns) {
                                        if (yams::common::hasWildcard(p)) {
                                            if (yams::app::services::utils::matchGlob(
                                                    pathGlob, normalizeForGlobMatch(p))) {
                                                ok = true;
                                                break;
                                            }
                                            auto dd = p.find("**");
                                            if (!ok && dd != std::string::npos) {
                                                const std::string_view suffix =
                                                    std::string_view(p).substr(dd);
                                                if (suffix == "**" || suffix == "**/*") {
                                                    std::string prefix = p.substr(0, dd);
                                                    auto normPrefix =
                                                        normalizePathForCompare(prefix);
                                                    if (!normPrefix.empty()) {
                                                        if (normPrefix.back() != '/')
                                                            normPrefix.push_back('/');
                                                        auto normDoc =
                                                            normalizePathForCompare(path);
                                                        if (normDoc.size() >= normPrefix.size() &&
                                                            normDoc.compare(0, normPrefix.size(),
                                                                            normPrefix) == 0) {
                                                            ok = true;
                                                            break;
                                                        }
                                                    }
                                                }
                                            }
                                        } else {
                                            const auto normalized = normalizeForGlobMatch(p);
                                            if (!normalized.empty() &&
                                                features::string_contains(pathGlob, normalized)) {
                                                ok = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (!ok)
                                        continue;
                                }
                                if (regexFiles.find(path) != regexFiles.end())
                                    continue;
                                GrepFileResult fr;
                                fr.file = path;
                                fr.hash = r.document.sha256Hash;
                                fr.fileName = std::filesystem::path(path).filename().string();
                                GrepMatch gm;
                                gm.matchType = "semantic";
                                float conf = static_cast<float>(r.score);
                                if (conf < 0.0f)
                                    conf = 0.0f;
                                if (conf > 1.0f)
                                    conf = 1.0f;
                                gm.confidence = conf;
                                gm.lineNumber = 0;
                                if (!r.snippet.empty())
                                    gm.line = yams::common::sanitizeUtf8(r.snippet);
                                fr.matches.push_back(std::move(gm));
                                fr.matchCount = 1;
                                fr.wasSemanticSearch = true;
                                response.results.push_back(std::move(fr));
                                response.semanticMatches += 1;
                                taken++;
                                if (taken >= req.semanticLimit)
                                    break;
                            }
                        }
                    }
                } catch (const std::exception& error) {
                    spdlog::debug("[GrepService] semantic fallback failed: {}", error.what());
                } catch (...) {
                    spdlog::debug("[GrepService] semantic fallback failed with unknown error");
                }
            }
        }
        recordPhaseMetric(phaseTimings, "phase_semantic_ms", "grep::phase::semantic_ms",
                          semanticPhaseStart);

        auto totalElapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(GrepClock::now() - start_time)
                .count();
        response.executionTimeMs = static_cast<std::int64_t>(totalElapsed);
        response.searchStats["latency_ms"] = std::to_string(totalElapsed);
        response.searchStats["docs_scanned"] =
            std::to_string(docsScanned.load(std::memory_order_relaxed));
        response.searchStats["lines_scanned"] =
            std::to_string(linesScanned.load(std::memory_order_relaxed));
        response.searchStats["bytes_scanned"] =
            std::to_string(bytesScanned.load(std::memory_order_relaxed));
        response.searchStats["bmh_prefilter_skips"] =
            std::to_string(bmhPrefilterSkips.load(std::memory_order_relaxed));
        response.searchStats["regex_search_calls"] =
            std::to_string(regexSearchCalls.load(std::memory_order_relaxed));
        if (const auto abandoned = re.budgetExceededCount(); abandoned > 0) {
            // Lines whose backtracking search ran out of budget were reported as non-matching.
            response.searchStats["regex_budget_exceeded"] = std::to_string(abandoned);
            spdlog::warn("[GrepService] regex '{}' exceeded its backtracking budget on {} "
                         "line(s); those lines were treated as non-matching",
                         regexPattern, abandoned);
        }
        response.searchStats["regex_scan_ms"] = std::to_string(regexScanMs);
        response.searchStats["match_render_us"] = std::to_string(matchRenderUs);
        response.searchStats["matches_rendered"] =
            std::to_string(matchesRendered.load(std::memory_order_relaxed));
        response.searchStats["content_retrieval_ms"] =
            std::to_string(contentRetrievalMs.load(std::memory_order_relaxed));
        response.searchStats["worker_critical_total_ms"] = std::to_string(criticalWorker.totalMs);
        response.searchStats["worker_critical_content_retrieval_ms"] =
            std::to_string(criticalWorker.retrievalMs);
        response.searchStats["worker_critical_regex_scan_ms"] =
            std::to_string(criticalWorker.regexMs);
        response.searchStats["worker_critical_match_render_us"] =
            std::to_string(criticalWorker.renderMicros);
        response.searchStats["worker_critical_other_ms"] = std::to_string(criticalWorker.otherMs);
        response.searchStats["worker_critical_docs_scanned"] =
            std::to_string(criticalWorker.docsScanned);
        response.searchStats["worker_critical_lines_scanned"] =
            std::to_string(criticalWorker.linesScanned);
        response.searchStats["worker_total_sum_ms"] = std::to_string(workerTotalSumMs);
        response.searchStats["worker_retrieval_sum_ms"] = std::to_string(workerRetrievalSumMs);
        response.searchStats["worker_regex_sum_ms"] = std::to_string(workerRegexSumMs);
        response.searchStats["worker_render_sum_us"] = std::to_string(workerRenderSumMicros);
        response.searchStats["worker_other_sum_ms"] = std::to_string(workerOtherSumMs);
        response.searchStats["worker_breakdown_threads"] = std::to_string(workerBreakdowns.size());
        response.searchStats["metadata_operations"] =
            std::to_string(metadataTelemetry.operations.load(std::memory_order_relaxed));
        response.searchStats["metadata_retries"] =
            std::to_string(metadataTelemetry.retries.load(std::memory_order_relaxed));
        response.searchStats["metadata_transient_failures"] =
            std::to_string(metadataTelemetry.transientFailures.load(std::memory_order_relaxed));
        response.searchStats["query_intent"] =
            search::queryIntentToString(routeDecision.intent.label);
        response.searchStats["retrieval_mode"] =
            search::queryRetrievalModeToString(routeDecision.retrievalMode.label);
        response.searchStats["retrieval_mode_reason"] = routeDecision.retrievalMode.reason;
        response.searchStats["fts_candidate_mode"] =
            usedFtsForInitialCandidates ? "initial" : "off";
        response.searchStats["fts_literal_filter"] =
            (req.literalText && !req.invert && !req.filesWithoutMatch &&
             retrievalMode != search::QueryRetrievalMode::Literal &&
             retrievalMode != search::QueryRetrievalMode::Path)
                ? "eligible"
                : "off";
        for (const auto& [phaseKey, phaseValue] : phaseTimings) {
            response.searchStats[phaseKey] = std::to_string(phaseValue);
        }
        const auto metadataEnumerationMs = phaseTimings["phase_candidate_discovery_ms"] +
                                           phaseTimings["phase_path_filtering_ms"] +
                                           phaseTimings["phase_candidate_classification_ms"] +
                                           phaseTimings["phase_metadata_batch_fetch_ms"];
        response.searchStats["metadata_enumeration_ms"] = std::to_string(metadataEnumerationMs);
        const auto workerScanMs = phaseTimings["phase_worker_scan_ms"];
        const auto contentRetrievalTotalMs =
            static_cast<int64_t>(contentRetrievalMs.load(std::memory_order_relaxed));
        const auto decodeEstimateMs = std::max<int64_t>(
            0, workerScanMs - contentRetrievalTotalMs - regexScanMs - (matchRenderUs / 1000));
        response.searchStats["content_decode_ms_estimate"] = std::to_string(decodeEstimateMs);
        YAMS_PLOT("grep::latency_ms", totalElapsed);
        if (budget_ms > 0) {
            response.searchStats["budget_ms"] = std::to_string(budget_ms);
            response.searchStats["timeout_triggered"] =
                stop.load(std::memory_order_relaxed) ? "1" : "0";
            response.searchStats["budget_exhausted"] =
                budgetExpired.load(std::memory_order_relaxed) ? "1" : "0";
        }

        auto total_grep_duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                                       GrepClock::now() - grep_start_time)
                                       .count();
        spdlog::debug("[GrepTrace] GrepServiceImpl::grep finished in {}ms.", total_grep_duration);

        return Result<GrepResponse>(std::move(response));
    }

private:
    AppContext ctx_;
    bool pathTreeEnabled_{false};
    std::string pathTreeMode_{"fallback"};
    bool pathTreePreferred_{false};

    template <typename AddFn>
    void collectDocsFromPathTree(const GrepRequest& req, AddFn&& addFn,
                                 MetadataTelemetry& telemetry) {
        if (!pathTreeEnabled_ || !ctx_.metadataRepo)
            return;

        constexpr std::size_t kRootFanout = 32;
        auto repo = ctx_.metadataRepo;

        auto canonicalize = [](std::string path) -> std::string {
            if (path.empty())
                return path;
            try {
                std::filesystem::path p(path);
                if (!p.is_absolute())
                    p = std::filesystem::path("/") / p;
                p = p.lexically_normal();
                std::string norm = p.generic_string();
                if (norm.empty())
                    norm = "/";
                if (norm.size() > 1 && norm.back() == '/')
                    norm.pop_back();
                return norm;
            } catch (...) {
                if (path.front() != '/')
                    path.insert(path.begin(), '/');
                if (path.size() > 1 && path.back() == '/')
                    path.pop_back();
                return path;
            }
        };

        auto fetchPrefix = [&](const std::string& prefix) {
            if (prefix.empty() || prefix == "/") {
                auto res = retryMetadataOp(
                    [&]() { return metadata::queryGrepCandidatesByPattern(*repo, "%"); }, 4,
                    std::chrono::milliseconds(25), &telemetry);
                if (res)
                    addFn(std::move(res.value()));
                return;
            }
            metadata::DocumentQueryOptions opts;
            opts.usePathLocations = true;
            opts.currentPathsOnly = true;
            opts.pathPrefix = prefix;
            opts.prefixIsDirectory = true;
            opts.includeSubdirectories = true;
            opts.orderByNameAsc = true;
            auto res =
                retryMetadataOp([&]() { return repo->queryDocumentsForGrepCandidates(opts); }, 4,
                                std::chrono::milliseconds(25), &telemetry);
            if (res)
                addFn(std::move(res.value()));
        };

        std::vector<std::string> prefixes;
        for (const auto& raw : req.paths) {
            if (yams::common::hasWildcard(raw))
                continue;
            auto norm = canonicalize(raw);
            if (!norm.empty())
                prefixes.push_back(norm);
        }

        if (!prefixes.empty()) {
            for (const auto& prefix : prefixes) {
                auto nodeRes = repo->findPathTreeNodeByFullPath(prefix);
                if ((nodeRes && nodeRes.value()) || pathTreePreferred_) {
                    fetchPrefix(prefix);
                }
            }
            return;
        }

        auto childrenRes = repo->listPathTreeChildren("/", kRootFanout);
        if (!childrenRes) {
            if (pathTreePreferred_)
                fetchPrefix("/");
            return;
        }
        const auto& children = childrenRes.value();
        if (children.empty()) {
            if (pathTreePreferred_)
                fetchPrefix("/");
            return;
        }
        for (const auto& child : children) {
            fetchPrefix(child.fullPath);
        }
    }
};

// Optional separate factory for direct construction (callers may wire this in a factory unit).
std::shared_ptr<IGrepService> makeGrepService(const AppContext& ctx) {
    return std::make_shared<GrepServiceImpl>(ctx);
}

} // namespace yams::app::services
