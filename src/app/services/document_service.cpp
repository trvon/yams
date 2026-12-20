#include <yams/app/services/services.hpp>
#include <yams/common/fs_utils.h>
#include <yams/common/hash_predicates.h>
#include <yams/common/string_utils.h>
#include <yams/common/time_utils.h>
#include <yams/config/schema_profiles.h>
#include <yams/core/assert.hpp>
#include <yams/core/checked_arithmetic.h>
#include <yams/core/uuid.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/WriteBatchCoalescer.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/metadata/versioning_util.h>
// Hot/Cold mode helpers (env-driven)
#include <yams/app/services/hot_cold_utils.h>

#include <spdlog/spdlog.h>
#include <yams/api/content_store.h>
#include <yams/app/services/graph_query_service.hpp>
#include <yams/app/services/path_projection.hpp>
#include <yams/app/services/service_utils.hpp>
#include <yams/app/services/verified_blob_cache.hpp>
#include <yams/compression/compression_header.h>
#include <yams/compression/compression_utils.h>
#include <yams/compression/compressor_interface.h>
#include <yams/compression/framed_payload.h>
#include <yams/detection/file_type_detector.h>
#include <yams/extraction/extraction_util.h>
#include <yams/extraction/format_handlers/format_handler.hpp>
#include <yams/extraction/format_handlers/text_basic_handler.hpp>
#include <yams/extraction/text_extractor.h>

#include <yams/core/cpp23_features.hpp>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_insert_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>
#include <yams/vector/vector_database.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace yams::app::services {

namespace {

daemon::WriteBatchCoalescer& getKgSyncCoalescer() {
    static daemon::WriteBatchCoalescer instance("doc_svc/kg_sync");
    return instance;
}

daemon::WriteBatchCoalescer& getSymSpellCoalescer() {
    static daemon::WriteBatchCoalescer instance("doc_svc/symspell");
    return instance;
}

std::mutex& pathVersioningMutexFor(const std::string& filePath) {
    static constexpr std::size_t kStripes = 64;
    static std::array<std::mutex, kStripes> stripes;
    const std::size_t idx = std::hash<std::string>{}(filePath) % kStripes;
    return stripes[idx];
}

} // namespace

namespace {

struct AtomicDocumentStorePhaseTiming {
    std::atomic<std::uint64_t> calls{0};
    std::atomic<std::uint64_t> totalMs{0};
    std::atomic<std::uint64_t> maxMs{0};
};

constexpr std::array<std::string_view, 9> kDocumentStorePhaseNames{
    "content_store", "metadata_prepare", "metadata_insert",      "versioning", "path_tree",
    "kg_sync",       "fuzzy_enqueue",    "inline_content_index", "store_total"};

std::array<AtomicDocumentStorePhaseTiming, kDocumentStorePhaseNames.size()>&
documentStoreTimings() {
    static std::array<AtomicDocumentStorePhaseTiming, kDocumentStorePhaseNames.size()> timings;
    return timings;
}

std::optional<std::size_t> documentStorePhaseIndex(std::string_view phase) {
    for (std::size_t i = 0; i < kDocumentStorePhaseNames.size(); ++i) {
        if (kDocumentStorePhaseNames[i] == phase) {
            return i;
        }
    }
    return std::nullopt;
}

void updateMaxRelaxed(std::atomic<std::uint64_t>& target, std::uint64_t value) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

void recordDocumentStorePhase(std::string_view phase, std::chrono::steady_clock::time_point start) {
    const auto index = documentStorePhaseIndex(phase);
    if (!index) {
        return;
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    const auto ms = static_cast<std::uint64_t>(std::max<int64_t>(0, elapsed));
    auto& timing = documentStoreTimings()[*index];
    timing.calls.fetch_add(1, std::memory_order_relaxed);
    timing.totalMs.fetch_add(ms, std::memory_order_relaxed);
    updateMaxRelaxed(timing.maxMs, ms);
}

constexpr std::size_t kCentroidPreviewLimit = 16;

// Use project compatibility helpers from cpp23_features.hpp
using yams::features::string_starts_with;

// Extract searchable terms from a document for fuzzy search indexing.
// Extracts: filename stem (without extension) and file extension.
// Terms shorter than 2 characters are skipped to reduce noise.
inline std::vector<std::string>
collectDocumentTermsForFuzzySearch(const metadata::DocumentInfo& info) {
    constexpr size_t kMinTermLength = 2;

    std::vector<std::string> terms;
    auto addTerm = [&](std::string_view term) {
        if (term.length() >= kMinTermLength) {
            terms.emplace_back(term);
        }
    };

    // Add filename without extension
    if (!info.fileName.empty()) {
        std::filesystem::path fp(info.fileName);
        auto stem = fp.stem().string();
        addTerm(stem);

        // Also add extension without the dot (e.g., "cpp", "py")
        auto ext = fp.extension().string();
        if (ext.length() > 1) {     // Has extension beyond just "."
            addTerm(ext.substr(1)); // Skip the leading dot
        }
    }

    return terms;
}

inline void enqueueTermsForFuzzySearch(daemon::WriteCoordinator* writeCoordinator,
                                       std::vector<std::string> terms, bool flushNow = false) {
    if (!writeCoordinator) {
        spdlog::debug("WriteCoordinator unavailable; skipping SymSpell terms");
        return;
    }

    if (terms.empty()) {
        return;
    }

    auto& coalescer = getSymSpellCoalescer();
    coalescer.addOp(daemon::AddSymSpellTermsOp{std::move(terms)}, *writeCoordinator);
    if (flushNow) {
        coalescer.flush(*writeCoordinator);
    }
}

inline void addTagPairsToMap(const std::vector<std::string>& tags,
                             std::unordered_map<std::string, std::string>& out) {
    for (const auto& t : tags) {
        if (t.empty())
            continue;
        // Store tags under a normalized key with value equal to the tag itself.
        // Using key "tag:<name>" enables efficient tag queries and consistent extraction,
        // while setting the value to the tag ensures UI/reporting shows plain names.
        out[std::string("tag:") + t] = t;
    }
}

inline void addMetadataToMap(const std::unordered_map<std::string, std::string>& kv,
                             std::unordered_map<std::string, std::string>& out) {
    for (const auto& [k, v] : kv) {
        if (k == kDirectoryTagsMetadataKey) {
            continue;
        }
        out[k] = v;
    }
}

bool isAutoManagedDocumentMetadataKey(std::string_view key) {
    return metadata::isReservedMetadataKey(key) || key == "snapshot_id" || key == "snapshot_time" ||
           key == "snapshot_label" || key == "mime_type" || key == "no_embeddings" ||
           key == "is_latest" || key == "series_key" || key == "version" || key == "content_hash";
}

Result<void> validateStoreDocumentSchemas(const StoreDocumentRequest& req) {
    auto hasSchemas = yams::config::hasSchemaProfiles();
    if (!hasSchemas) {
        return hasSchemas.error();
    }
    if (!hasSchemas.value()) {
        return Result<void>{};
    }
    yams::config::SchemaValidationInput input;
    input.metadata = req.metadata;
    input.tags = req.tags;
    input.collection = req.collection;
    auto validation = yams::config::validateMetadataAgainstSchemas(input);
    if (!validation) {
        return validation.error();
    }
    return Result<void>{};
}

Result<void> validateUpdateMetadataSchemas(metadata::MetadataRepository& repo, int64_t documentId,
                                           const UpdateMetadataRequest& req) {
    auto hasSchemas = yams::config::hasSchemaProfiles();
    if (!hasSchemas) {
        return hasSchemas.error();
    }
    if (!hasSchemas.value()) {
        return Result<void>{};
    }

    auto existingRes = repo.getAllMetadata(documentId);
    if (!existingRes) {
        return Error{ErrorCode::InternalError,
                     "Failed to load existing metadata for schema validation: " +
                         existingRes.error().message};
    }

    yams::config::SchemaValidationInput input;
    std::unordered_set<std::string> existingTags;
    std::unordered_set<std::string> effectiveTags;

    for (const auto& [key, val] : existingRes.value()) {
        const std::string valueStr = val.asString();
        if (key.starts_with("tag:")) {
            if (!valueStr.empty()) {
                const auto suffix = key.substr(4);
                if (!suffix.empty()) {
                    existingTags.insert(suffix);
                    effectiveTags.insert(suffix);
                }
            }
            continue;
        }
        input.metadata[key] = valueStr;
        if (key == "collection") {
            input.collection = valueStr;
        }
        if (isAutoManagedDocumentMetadataKey(key)) {
            input.ignoredExtraKeys.insert(key);
        }
    }

    const auto applyOverlayEntry = [&](const std::string& key, const std::string& value) {
        if (key.starts_with("tag:")) {
            const auto suffix = key.substr(4);
            if (!value.empty()) {
                if (!suffix.empty()) {
                    effectiveTags.insert(suffix);
                }
                input.metadata[key] = value;
            } else {
                if (!suffix.empty()) {
                    effectiveTags.erase(suffix);
                }
                input.metadata.erase(key);
            }
            return;
        }
        input.metadata[key] = value;
        input.ignoredExtraKeys.erase(key);
        if (key == "collection") {
            input.collection = value;
        }
    };

    for (const auto& [k, v] : req.keyValues) {
        applyOverlayEntry(k, v);
    }
    for (const auto& p : req.pairs) {
        const auto pos = p.find('=');
        if (pos == std::string::npos) {
            continue;
        }
        applyOverlayEntry(p.substr(0, pos), p.substr(pos + 1));
    }
    for (const auto& tag : req.addTags) {
        if (!tag.empty()) {
            effectiveTags.insert(tag);
        }
    }
    // Mirror updateMetadata's currentTagSet check: removeTags only removes tags that already
    // existed on the document, so addTags={"t"} + removeTags={"t"} on a doc without "t"
    // still leaves "t" present.
    for (const auto& tag : req.removeTags) {
        if (!existingTags.contains(tag)) {
            continue;
        }
        effectiveTags.erase(tag);
        input.metadata.erase("tag:" + tag);
    }

    input.tags.assign(effectiveTags.begin(), effectiveTags.end());

    auto validation = yams::config::validateMetadataAgainstSchemas(input);
    if (!validation) {
        return validation.error();
    }
    return Result<void>{};
}

bool canForceCleanupAfterStorageError(const Error& error) {
    return error.code == ErrorCode::CorruptedData || error.code == ErrorCode::ManifestInvalid ||
           error.code == ErrorCode::DataCorruption;
}

// ============================================================================
// DocumentResolver: Unified document resolution with strategy chain
// ============================================================================
// Resolution strategies are tried in priority order:
//   1. FileName - Exact match on file_name column (for --name added documents)
//   2. TreeLookup - Path tree index lookup (PBI-053)
//   3. ExactPath - Exact match on file_path column
//   4. PathSuffix - Pattern matching for relative paths
//   5. HashPrefix - Partial hash matching (only for explicit hash queries)
//
// This class provides two main methods:
//   - resolveToHash(): Returns single hash (errors on ambiguous results)
//   - resolveAll(): Returns all matching documents (for batch operations)
// ============================================================================

template <typename Repo> class DocumentResolver {
public:
    struct ResolveOptions {
        bool oldest = false;        // Return oldest match instead of newest
        bool tryHashPrefix = false; // Whether to attempt hash prefix resolution
    };

    explicit DocumentResolver(Repo& repo) : repo_(repo) {}

    // Single document resolution - returns first/best match or error
    Result<std::string> resolveToHash(const std::string& query, const ResolveOptions& opts = {}) {
        spdlog::info("[RESOLVE] Starting resolution for: '{}'", query);

        const bool hasGlobWildcard =
            query.find('*') != std::string::npos || query.find('?') != std::string::npos;

        // Strategy 1: Exact path / path-head match (authoritative for logical paths and aliases
        // tracked in document_path_heads, unless --oldest explicitly requests historical ordering)
        if (!opts.oldest && !hasGlobWildcard) {
            if (auto hash = tryExactPath(query)) {
                spdlog::info("[RESOLVE] ✓ Resolved via exact path");
                return *hash;
            }
        }

        // Strategy 2: FileName exact match (basename lookups and --oldest ordering)
        if (auto hash = tryFileName(query, opts)) {
            spdlog::info("[RESOLVE] ✓ Resolved via fileName exact match");
            return *hash;
        }

        // Strategy 3: Tree-based lookup (PBI-053)
        if (auto hash = tryTreeLookup(query)) {
            spdlog::info("[RESOLVE] ✓ Resolved via path tree");
            return *hash;
        }

        // Strategy 4: Exact path fallback (when --oldest skipped Strategy 1)
        if (opts.oldest && !hasGlobWildcard) {
            if (auto hash = tryExactPath(query)) {
                spdlog::info("[RESOLVE] ✓ Resolved via exact path");
                return *hash;
            }
        }

        // Strategy 4: Path pattern matching (suffix/relative)
        auto patternMatches = tryPathPatterns(query);
        if (!patternMatches.empty()) {
            if (patternMatches.size() == 1) {
                spdlog::info("[RESOLVE] ✓ Resolved via path pattern (single match)");
                return patternMatches[0].sha256Hash;
            }
            // Multiple matches - sort and return based on opts
            return selectFromMultiple(patternMatches, opts);
        }

        // Strategy 5: Hash prefix (only if explicitly requested)
        if (opts.tryHashPrefix && query.size() != 64 &&
            yams::common::looksLikePartialHashArgument(query)) {
            auto hashMatches = tryHashPrefix(query);
            if (!hashMatches.empty()) {
                if (hashMatches.size() == 1) {
                    spdlog::info("[RESOLVE] ✓ Resolved via hash prefix (single match)");
                    return hashMatches[0].sha256Hash;
                }
                return Error{ErrorCode::InvalidOperation,
                             "Ambiguous hash prefix: " + std::to_string(hashMatches.size()) +
                                 " matches for '" + query + "'"};
            }
        }

        spdlog::warn("[RESOLVE] ❌ No matches found for: '{}'", query);
        return Error{ErrorCode::NotFound, "Document not found: " + query};
    }

    // Multi-document resolution - returns all matches (for delete, batch ops)
    Result<std::vector<metadata::DocumentInfo>> resolveAll(const std::string& query,
                                                           const ResolveOptions& opts = {}) {
        std::vector<metadata::DocumentInfo> results;
        std::unordered_set<std::string> seenKeys;

        auto addUnique = [&](const std::vector<metadata::DocumentInfo>& docs) {
            for (const auto& doc : docs) {
                std::string key =
                    doc.filePath.empty() ? doc.sha256Hash : (doc.filePath + '\0' + doc.sha256Hash);
                if (seenKeys.insert(std::move(key)).second) {
                    results.push_back(doc);
                }
            }
        };

        const bool isPathSelector =
            query.find('/') != std::string::npos || query.find('\\') != std::string::npos;

        // Try exact fileName match even when query contains '/' so slash-qualified logical
        // --name documents (e.g. "r19/swarm12/x") resolve symmetrically across read/update/delete.
        if (auto docs = tryFileNameAll(query); !docs.empty()) {
            addUnique(docs);
        }

        // Try exact path. An exact path selector identifies one concrete location and must not
        // fall through to basename pattern matching that pulls in sibling paths.
        const auto exactRes = repo_.findDocumentByExactPath(query);
        if (exactRes && exactRes.value().has_value()) {
            const bool hadFileNameMatches = !results.empty();
            std::vector<metadata::DocumentInfo> v = {exactRes.value().value()};
            addUnique(v);
            if (!hadFileNameMatches || isPathSelector) {
                return results;
            }
        }

        const bool hasGlobWildcard =
            query.find('*') != std::string::npos || query.find('?') != std::string::npos;
        if (!results.empty() && isPathSelector && !hasGlobWildcard) {
            return results;
        }

        // A non-glob path selector (contains '/' or '\') that missed exact lookup must not fall
        // back to basename-only matching and hit an unrelated sibling with the same basename.
        // Allow relative suffix matching ("%/<query>") to still locate legacy CWD-prefixed rows.
        if (!isPathSelector || hasGlobWildcard) {
            addUnique(tryPathPatterns(query));
        } else {
            std::string normalizedQuery = query;
            std::replace(normalizedQuery.begin(), normalizedQuery.end(), '\\', '/');
            if (!normalizedQuery.empty() && normalizedQuery.front() != '/') {
                if (auto suffixRes =
                        metadata::queryDocumentsByPattern(repo_, "%/" + normalizedQuery);
                    suffixRes && !suffixRes.value().empty()) {
                    const std::string requiredSuffix = "/" + normalizedQuery;
                    std::vector<metadata::DocumentInfo> exactSuffixMatches;
                    exactSuffixMatches.reserve(suffixRes.value().size());
                    for (const auto& doc : suffixRes.value()) {
                        std::string docPath = doc.filePath;
                        std::replace(docPath.begin(), docPath.end(), '\\', '/');
                        const bool matchesPath =
                            doc.fileName == query || docPath == normalizedQuery ||
                            (docPath.size() >= requiredSuffix.size() &&
                             docPath.compare(docPath.size() - requiredSuffix.size(),
                                             requiredSuffix.size(), requiredSuffix) == 0);
                        if (matchesPath) {
                            exactSuffixMatches.push_back(doc);
                        }
                    }
                    if (!exactSuffixMatches.empty()) {
                        addUnique(exactSuffixMatches);
                    }
                }
            }
        }

        // Try hash prefix if requested
        if (opts.tryHashPrefix && query.size() != 64 &&
            yams::common::looksLikePartialHashArgument(query)) {
            addUnique(tryHashPrefix(query));
        }

        if (results.empty()) {
            return Error{ErrorCode::NotFound, "No documents found matching: " + query};
        }

        return results;
    }

private:
    // Strategy implementations

    std::optional<std::string> tryFileName(const std::string& name, const ResolveOptions& opts) {
        metadata::DocumentQueryOptions qopts;
        qopts.fileName = name;
        qopts.currentPathsOnly = true;
        qopts.orderByIndexedDesc = !opts.oldest;
        auto res = repo_.queryDocuments(qopts);
        if (!res || res.value().empty()) {
            qopts.currentPathsOnly = false;
            res = repo_.queryDocuments(qopts);
        }
        if (res && !res.value().empty()) {
            if (res.value().size() == 1) {
                return res.value()[0].sha256Hash;
            }
            auto matches = res.value();
            auto selected = selectFromMultiple(matches, opts);
            if (selected) {
                return selected.value();
            }
            return res.value()[0].sha256Hash;
        }
        return std::nullopt;
    }

    std::vector<metadata::DocumentInfo> tryFileNameAll(const std::string& name) {
        metadata::DocumentQueryOptions opts;
        opts.fileName = name;
        opts.currentPathsOnly = true;
        auto res = repo_.queryDocuments(opts);
        if (res && !res.value().empty()) {
            return res.value();
        }
        opts.currentPathsOnly = false;
        res = repo_.queryDocuments(opts);
        if (res) {
            return res.value();
        }
        return {};
    }

    std::optional<std::string> tryTreeLookup(const std::string& path) {
        std::string normalized = path;
        std::replace(normalized.begin(), normalized.end(), '\\', '/');

        const auto treeNodeRes = repo_.findPathTreeNodeByFullPath(normalized);
        if (!treeNodeRes || !treeNodeRes.value().has_value()) {
            return std::nullopt;
        }

        const auto& node = treeNodeRes.value().value();
        const auto docRes = repo_.findDocumentByExactPath(node.fullPath);
        if (docRes && docRes.value().has_value()) {
            return docRes.value().value().sha256Hash;
        }
        return std::nullopt;
    }

    std::optional<std::string> tryExactPath(const std::string& path) {
        const auto res = repo_.findDocumentByExactPath(path);
        if (res && res.value().has_value()) {
            return res.value().value().sha256Hash;
        }
        return std::nullopt;
    }

    std::vector<metadata::DocumentInfo> tryPathPatterns(const std::string& name) {
        // Glob shortcut: if name contains glob chars, use glob-to-SQL conversion
        if (name.find('*') != std::string::npos || name.find('?') != std::string::npos) {
            std::vector<std::string> patterns = {name};
            // If the glob is relative, also try matching as a suffix of absolute paths
            if (!name.empty() && name[0] != '/') {
                patterns.push_back("**/" + name);
            }
            auto res = metadata::queryDocumentsByGlobPatterns(repo_, patterns);
            if (res)
                return res.value();
            return {};
        }

        std::vector<std::string> patterns;
        const bool isPathSelector =
            name.find('/') != std::string::npos || name.find('\\') != std::string::npos;
        std::string normalizedName = name;
        std::replace(normalizedName.begin(), normalizedName.end(), '\\', '/');
        std::filesystem::path inputPath(normalizedName);
        std::string basename = inputPath.filename().string();

        // Basename patterns strictly for queries without path separators so sibling paths
        // (e.g. a/x vs b/x) are never accidentally matched or deleted.
        if (!isPathSelector && !basename.empty()) {
            patterns.push_back("%/" + basename);
            if (basename != name) {
                patterns.push_back(basename);
            }
        }

        // Full path as suffix (for legacy CWD-prefixed rows like "<old_cwd>/r19/swarm12/x")
        if (isPathSelector && !normalizedName.empty()) {
            if (normalizedName.front() == '/') {
                patterns.push_back("%" + normalizedName);
            } else {
                patterns.push_back("%/" + normalizedName);
            }
        }

        // For absolute paths, try progressive suffix patterns
        if (!name.empty() && (name[0] == '/' || name.find(":\\") != std::string::npos)) {
            std::string pathStr = name;
            std::replace(pathStr.begin(), pathStr.end(), '\\', '/');
            size_t pos = 0;
            while ((pos = pathStr.find('/', pos + 1)) != std::string::npos) {
                std::string suffix = pathStr.substr(pos + 1);
                if (!suffix.empty() && suffix != basename) {
                    patterns.push_back("%" + suffix);
                }
            }
        }

        // Execute patterns and collect results
        std::vector<metadata::DocumentInfo> allMatches;
        std::unordered_set<std::string> seenHashes;

        for (const auto& pattern : patterns) {
            auto res = metadata::queryDocumentsByPattern(repo_, pattern);
            if (res) {
                for (auto& doc : res.value()) {
                    if (isPathSelector) {
                        std::string docPath = doc.filePath;
                        std::replace(docPath.begin(), docPath.end(), '\\', '/');
                        const std::string requiredSuffix =
                            (!normalizedName.empty() && normalizedName.front() == '/')
                                ? normalizedName
                                : ("/" + normalizedName);
                        const bool matchesPath =
                            doc.fileName == name || docPath == normalizedName ||
                            (docPath.size() >= requiredSuffix.size() &&
                             docPath.compare(docPath.size() - requiredSuffix.size(),
                                             requiredSuffix.size(), requiredSuffix) == 0);
                        if (!matchesPath) {
                            continue;
                        }
                    }
                    if (seenHashes.insert(doc.sha256Hash).second) {
                        allMatches.push_back(std::move(doc));
                    }
                }
            }
        }

        return allMatches;
    }

    std::vector<metadata::DocumentInfo> tryHashPrefix(const std::string& prefix) {
        // Use efficient hash prefix search instead of loading all documents
        auto matchResult = repo_.findDocumentsByHashPrefix(prefix, 100);
        if (matchResult) {
            return matchResult.value();
        }
        return {};
    }

    Result<std::string> selectFromMultiple(std::vector<metadata::DocumentInfo>& matches,
                                           const ResolveOptions& opts) {
        const char* strategy = opts.oldest ? "oldest" : "most recent";
        spdlog::warn("[RESOLVE] ⚠️ Ambiguous: {} matches - returning {}", matches.size(), strategy);

        std::sort(matches.begin(), matches.end(),
                  [&opts](const metadata::DocumentInfo& a, const metadata::DocumentInfo& b) {
                      if (a.indexedTime != b.indexedTime) {
                          return opts.oldest ? (a.indexedTime < b.indexedTime)
                                             : (a.indexedTime > b.indexedTime);
                      }
                      return opts.oldest ? (a.id < b.id) : (a.id > b.id);
                  });

        spdlog::info("[RESOLVE] ✓ Selected {}: {} (indexed: {})", strategy, matches[0].fileName,
                     matches[0].indexedTime.time_since_epoch().count());

        return matches[0].sha256Hash;
    }

    Repo& repo_;
};

struct CompressedPayload {
    std::string blob;
    compression::CompressionHeader header;
};

// The transfer format lives in compression/framed_payload so clients decode exactly what is
// encoded here.
Result<CompressedPayload> makeCompressedPayload(std::span<const std::byte> data) {
    auto framed = compression::encodeFramedPayload(data);
    if (!framed) {
        return framed.error();
    }
    auto header = compression::CompressionHeader::parse(
        std::span<const std::byte>(framed.value()).first(compression::CompressionHeader::SIZE));
    if (!header) {
        return header.error();
    }
    CompressedPayload payload;
    payload.blob.assign(reinterpret_cast<const char*>(framed.value().data()),
                        framed.value().size());
    payload.header = header.value();
    return payload;
}

inline void resetCompressionMetadata(RetrievedDocument& doc) {
    doc.compressed = false;
    doc.compressionAlgorithm.reset();
    doc.compressionLevel.reset();
    doc.uncompressedSize.reset();
    doc.compressedCrc32.reset();
    doc.uncompressedCrc32.reset();
    doc.compressionHeader.clear();
}

inline void applyCompressionMetadata(RetrievedDocument& doc,
                                     const compression::CompressionHeader& header) {
    const auto* headerBytes = reinterpret_cast<const std::byte*>(&header);

    uint64_t uncompressedSize = 0;
    uint32_t compressedCrc32 = 0;
    uint32_t uncompressedCrc32 = 0;

    std::memcpy(&uncompressedSize,
                headerBytes + offsetof(compression::CompressionHeader, uncompressedSize),
                sizeof(uncompressedSize));
    std::memcpy(&compressedCrc32,
                headerBytes + offsetof(compression::CompressionHeader, compressedCRC32),
                sizeof(compressedCrc32));
    std::memcpy(&uncompressedCrc32,
                headerBytes + offsetof(compression::CompressionHeader, uncompressedCRC32),
                sizeof(uncompressedCrc32));

    doc.compressed = true;
    doc.compressionAlgorithm = header.algorithm;
    doc.compressionLevel = header.level;
    doc.uncompressedSize = uncompressedSize;
    doc.compressedCrc32 = compressedCrc32;
    doc.uncompressedCrc32 = uncompressedCrc32;
    const auto* bytes = reinterpret_cast<const uint8_t*>(headerBytes);
    doc.compressionHeader.assign(bytes, bytes + sizeof(header));
    doc.size = uncompressedSize;
}

inline void markUncompressed(RetrievedDocument& doc, uint64_t size) {
    doc.compressed = false;
    doc.compressionAlgorithm.reset();
    doc.compressionLevel.reset();
    doc.compressedCrc32.reset();
    doc.uncompressedCrc32.reset();
    doc.compressionHeader.clear();
    doc.uncompressedSize = size;
    doc.size = size;
}

inline std::string makeTempFilePathFor(const std::string& name) {
    namespace fs = std::filesystem;
    auto tmpDir = fs::temp_directory_path();
    // sanitize name
    std::string safe = name;
#ifdef _WIN32
    std::replace(safe.begin(), safe.end(), '\\', '_');
    const auto pid = static_cast<unsigned long long>(_getpid());
#else
    const auto pid = static_cast<unsigned long long>(getpid());
#endif
    std::replace(safe.begin(), safe.end(), '/', '_');
    auto now = std::chrono::high_resolution_clock::now().time_since_epoch().count();
    static std::atomic<uint64_t> tempSeq{0};
    const uint64_t seq = tempSeq.fetch_add(1, std::memory_order_relaxed);
    fs::path tmp = tmpDir / (safe + "." + std::to_string(pid) + "." + std::to_string(now) + "." +
                             std::to_string(seq) + ".yams.tmp");
    return tmp.string();
}

struct StoreInputResolution {
    std::string usePath;
    std::optional<std::filesystem::path> tmpToRemove;
};

Result<StoreInputResolution> resolveStoreInput(const StoreDocumentRequest& req) {
    StoreInputResolution input;

    if (!req.path.empty()) {
        // Defensive: reject directory paths early; callers should use addDirectory.
        if (std::error_code ec; std::filesystem::is_directory(req.path, ec)) {
            return Error{ErrorCode::InvalidArgument,
                         "Path is a directory; use addDirectory/recursive ingestion"};
        }
        input.usePath = req.path;
        return input;
    }

    if (req.content.empty() || req.name.empty()) {
        return Error{ErrorCode::InvalidArgument, "Provide either 'path' or 'content' + 'name'"};
    }

    // Write inline content to a temporary file so the content store and MIME detection paths share
    // the same file-backed behavior. The caller removes tmpToRemove after MIME detection.
    input.usePath = makeTempFilePathFor(req.name);
    input.tmpToRemove = std::filesystem::path(input.usePath);
    std::error_code ec;
    if (!yams::common::ensureDirectories(input.tmpToRemove->parent_path())) {
        return Error{ErrorCode::WriteError, "Failed to create directory for temporary file"};
    }

    std::ofstream ofs(input.usePath, std::ios::binary);
    if (!ofs.good()) {
        return Error{ErrorCode::WriteError, "Failed to create temporary file for content"};
    }
    ofs.write(req.content.data(), static_cast<std::streamsize>(req.content.size()));
    ofs.flush();
    if (!ofs.good()) {
        ofs.close();
        std::filesystem::remove(*input.tmpToRemove, ec);
        return Error{ErrorCode::WriteError, "Failed to write content to temporary file"};
    }

    return input;
}

std::vector<std::pair<std::string, metadata::MetadataValue>>
buildMetadataTagPairs(const api::ContentMetadata& metadata) {
    std::vector<std::pair<std::string, metadata::MetadataValue>> tagPairs;
    tagPairs.reserve(metadata.tags.size());
    for (const auto& [key, value] : metadata.tags) {
        tagPairs.emplace_back(key, metadata::MetadataValue(value));
    }
    return tagPairs;
}

api::ContentMetadata buildStoreContentMetadata(const StoreDocumentRequest& req,
                                               const std::string& snapshotId) {
    api::ContentMetadata metadata;
    if (!req.name.empty()) {
        metadata.name = req.name;
    }
    if (!req.mimeType.empty()) {
        metadata.tags["mime_type"] = req.mimeType;
    }
    addTagPairsToMap(req.tags, metadata.tags);
    addMetadataToMap(req.metadata, metadata.tags);
    if (!req.collection.empty()) {
        metadata.tags["collection"] = req.collection;
    }

    const auto snapshotTime =
        std::to_string(std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::system_clock::now().time_since_epoch())
                           .count());
    // Latest snapshot only. Membership in every snapshot is recorded in document_snapshots by
    // the insert transaction; per-snapshot keys here grew without bound.
    metadata.tags["snapshot_id"] = snapshotId;
    metadata.tags["snapshot_time"] = snapshotTime;
    if (!req.snapshotLabel.empty()) {
        metadata.tags["snapshot_label"] = req.snapshotLabel;
    }
    if (req.noEmbeddings) {
        metadata.tags["tag:no_embeddings"] = "no_embeddings";
        metadata.tags["no_embeddings"] = "true";
    }
    if (!req.sessionId.empty() && !req.bypassSession) {
        metadata.tags["session_id"] = req.sessionId;
    }
    if (!req.precomputedHash.empty()) {
        metadata.contentHash = req.precomputedHash;
        if (req.precomputedFileSize) {
            metadata.size = *req.precomputedFileSize;
        }
        metadata.tags["__yams_trusted_hash_hint"] = "1";
        if (req.precomputedLastWriteTimeNs) {
            metadata.tags["__yams_hash_hint_mtime_ns"] =
                std::to_string(*req.precomputedLastWriteTimeNs);
        }
    }
    return metadata;
}

metadata::TreeSnapshotRecord
buildIngestSnapshotRecord(const StoreDocumentRequest& req, const metadata::DocumentInfo& info,
                          const std::string& snapshotId,
                          std::chrono::system_clock::time_point createdTime) {
    metadata::TreeSnapshotRecord snapshotRecord;
    snapshotRecord.snapshotId = snapshotId;
    // ingestDocumentId is set by insertDocumentWithMetadata.
    snapshotRecord.createdTime = yams::common::timePointToEpochSeconds(createdTime);
    snapshotRecord.fileCount = 1;
    snapshotRecord.totalBytes = info.fileSize;
    snapshotRecord.metadata["directory_path"] = info.filePath;
    if (!req.snapshotLabel.empty()) {
        snapshotRecord.metadata["snapshot_label"] = req.snapshotLabel;
    }
    if (!req.collection.empty()) {
        snapshotRecord.metadata["collection"] = req.collection;
    }
    return snapshotRecord;
}

// Build the DocumentInfo for a store(): path/name/extension, size, MIME detection (extension →
// magic-number → buffer sniff), timestamps, and path-derived fields. Removes the inline temp file
// (if any) after MIME detection, which needs the file to still exist. Behavior-preserving
// extraction of the store() metadata-prepare block.
inline metadata::DocumentInfo
buildDocumentInfo(const StoreDocumentRequest& req, const std::string& usePath,
                  const std::string& hash, const std::optional<std::filesystem::path>& tmpToRemove,
                  std::chrono::system_clock::time_point now) {
    metadata::DocumentInfo info;
    std::filesystem::path p = usePath;
    // When content is provided directly, use the logical name as the canonical path so
    // tree indexing and session diffs work for raw-text documents too.
    if (!req.path.empty()) {
        std::error_code canonEc;
        if (!p.is_absolute() && std::filesystem::exists(p, canonEc) && !canonEc) {
            auto canonical = std::filesystem::weakly_canonical(p, canonEc);
            if (!canonEc && !canonical.empty()) {
                p = std::move(canonical);
            }
        }
        // When an explicit logical name is provided, use it as the canonical filePath
        // (matching stdin/inline adds) so series_key, document_path_heads, is_latest,
        // CAS, list --latest-per-name, diff, and cat --version share a single series.
        // Keep `p` as the real filesystem path for fileSize and FileTypeDetector below.
        const std::string trimmedName = yams::common::trimCopy(req.name);
        if (!trimmedName.empty()) {
            info.filePath = trimmedName;
            info.fileName = trimmedName;
            std::filesystem::path np = trimmedName;
            info.fileExtension = np.extension().string();
        } else {
            info.filePath = p.string();
            info.fileName = p.filename().string();
            info.fileExtension = p.extension().string();
        }
    } else {
        // Prefer the provided document name as both filePath and fileName
        info.filePath = req.name;
        info.fileName = req.name;
        std::filesystem::path np = req.name;
        info.fileExtension = np.extension().string();
    }
    std::error_code ec;
    info.fileSize = static_cast<int64_t>((!usePath.empty() && std::filesystem::exists(p, ec))
                                             ? std::filesystem::file_size(p, ec)
                                             : req.content.size());
    info.sha256Hash = hash;
    // Detect MIME when not provided or generic (unless --no-auto-mime is requested)
    info.mimeType = !req.mimeType.empty() ? req.mimeType : "";
    if (!req.disableAutoMime) {
        if (info.mimeType.empty() || info.mimeType == "application/octet-stream") {
            bool triedDetection = false;
            if (!info.fileExtension.empty()) {
                info.mimeType =
                    yams::detection::FileTypeDetector::getMimeTypeFromExtension(info.fileExtension);
                if (!info.mimeType.empty() && info.mimeType != "application/octet-stream") {
                    triedDetection = true;
                }
            }
            if (!triedDetection && !usePath.empty()) {
                try {
                    (void)yams::detection::FileTypeDetector::initializeWithMagicNumbers();
                    auto& det = yams::detection::FileTypeDetector::instance();
                    if (auto sig = det.detectFromFile(p)) {
                        if (!sig.value().mimeType.empty())
                            info.mimeType = sig.value().mimeType;
                    }
                    if (info.mimeType.empty()) {
                        const auto& extForMime = info.fileExtension.empty() ? p.extension().string()
                                                                            : info.fileExtension;
                        info.mimeType =
                            yams::detection::FileTypeDetector::getMimeTypeFromExtension(extForMime);
                    }
                } catch (const std::exception& e) {
                    spdlog::debug("MIME file detection failed for {}: {}; using fallback",
                                  p.string(), e.what());
                } catch (...) {
                    spdlog::debug("MIME file detection failed for {}; using fallback", p.string());
                }
            }
        }
        if (info.mimeType.empty() || info.mimeType == "application/octet-stream") {
            // For inline content whose extension did not yield a concrete MIME type, sniff the
            // provided bytes in memory instead of round-tripping through a temporary file.
            if (!req.content.empty() && (usePath.empty() || info.fileExtension.empty())) {
                try {
                    (void)yams::detection::FileTypeDetector::initializeWithMagicNumbers();
                    auto& det = yams::detection::FileTypeDetector::instance();
                    auto bytes = std::as_bytes(std::span(req.content.data(), req.content.size()));
                    if (auto sig = det.detectFromBuffer(bytes)) {
                        if (!sig.value().mimeType.empty()) {
                            info.mimeType = sig.value().mimeType;
                        }
                    }
                } catch (const std::exception& e) {
                    spdlog::debug(
                        "MIME buffer detection failed for {}: {}; retaining binary fallback",
                        req.name, e.what());
                    info.mimeType = "application/octet-stream";
                } catch (...) {
                    spdlog::debug("MIME buffer detection failed for {}; retaining binary fallback",
                                  req.name);
                    info.mimeType = "application/octet-stream";
                }
            }
            if (info.mimeType.empty()) {
                info.mimeType = "application/octet-stream";
            }
        }
    } else if (info.mimeType.empty()) {
        info.mimeType = "application/octet-stream";
    }

    // Clean up temp file after MIME detection (needs the file to exist)
    if (tmpToRemove) {
        std::error_code rmEc;
        std::filesystem::remove(*tmpToRemove, rmEc);
    }

    using std::chrono::floor;
    using namespace std::chrono;
    auto now_s = floor<seconds>(now);
    info.createdTime = now_s;
    info.modifiedTime = now_s;
    info.indexedTime = now_s;
    if (req.ttlSeconds.has_value() && *req.ttlSeconds > 0) {
        info.expiresAt = now_s + seconds{*req.ttlSeconds};
    }
    info.contentExtracted = isTextMime(info.mimeType) && !req.skipInlineContentIndexing;
    info.extractionStatus = info.contentExtracted ? metadata::ExtractionStatus::Success
                                                  : metadata::ExtractionStatus::Pending;

    metadata::populatePathDerivedFields(info);
    return info;
}

// Basic "tags" extraction heuristic from metadata rows
inline std::vector<std::string>
extractTags(const std::unordered_map<std::string, yams::metadata::MetadataValue>& all) {
    std::vector<std::string> tags;
    for (const auto& [key, value] : all) {
        if (key == "tag" || string_starts_with(key, "tag:")) {
            const auto s = value.asString();
            if (!s.empty())
                tags.push_back(s);
            else
                tags.push_back(key);
        }
    }
    return tags;
}

} // namespace

class DocumentServiceImpl final : public IDocumentService {
private:
    struct DeleteTarget {
        std::optional<metadata::DocumentInfo> doc;
        std::string hash;
        std::string name;
    };

    using MetadataMap = std::unordered_map<std::string, metadata::MetadataValue>;
    using MetadataCache = std::unordered_map<int64_t, MetadataMap>;
    using SnippetPreviewCache = std::unordered_map<int64_t, std::string>;

    static void addUniqueDeleteTargets(std::vector<DeleteTarget>& targets,
                                       std::unordered_set<std::string>& seenKeys,
                                       const std::vector<metadata::DocumentInfo>& docs) {
        for (const auto& doc : docs) {
            std::string key =
                doc.filePath.empty() ? doc.sha256Hash : (doc.filePath + '\0' + doc.sha256Hash);
            if (seenKeys.insert(std::move(key)).second) {
                DeleteTarget target;
                target.doc = doc;
                target.hash = doc.sha256Hash;
                target.name = doc.fileName.empty() ? doc.filePath : doc.fileName;
                targets.push_back(std::move(target));
            }
        }
    }

    static Result<void>
    addResolvedDeleteTargets(std::vector<DeleteTarget>& targets,
                             std::unordered_set<std::string>& seenHashes,
                             const DeleteByNameRequest& req, const std::string& selector,
                             const Result<std::vector<metadata::DocumentInfo>>& resolved) {
        if (!resolved) {
            return Result<void>();
        }
        if (!req.force && resolved.value().size() > 1) {
            return Error{ErrorCode::InvalidOperation, "Multiple documents match '" + selector +
                                                          "'; use --force to delete all matches "
                                                          "or specify the exact hash"};
        }
        addUniqueDeleteTargets(targets, seenHashes, resolved.value());
        return Result<void>();
    }

    Result<std::vector<DeleteTarget>> resolveDeleteTargets(const DeleteByNameRequest& req) {
        if (req.pathOnly) {
            if (req.name.empty() || !req.hash.empty() || !req.names.empty() ||
                !req.pattern.empty()) {
                return Error{ErrorCode::InvalidArgument,
                             "Path-only deletion requires one exact name and no other selector"};
            }
            if (!ctx_.metadataRepo->supportsDocumentPaths()) {
                return Error{ErrorCode::InvalidState,
                             "Path-only deletion requires the current metadata schema"};
            }
            auto document = ctx_.metadataRepo->findDocumentByExactPath(req.name);
            if (!document)
                return document.error();
            auto& currentDocument = document.value();
            if (!currentDocument)
                return Error{ErrorCode::NotFound, "Document path not indexed: " + req.name};
            DeleteTarget target;
            target.doc = std::move(*currentDocument);
            target.hash = target.doc->sha256Hash;
            target.name = target.doc->filePath;
            return std::vector<DeleteTarget>{std::move(target)};
        }

        if (req.exactPathOnly) {
            if (req.name.empty()) {
                return std::vector<DeleteTarget>{};
            }
            auto document = ctx_.metadataRepo->findDocumentByExactPath(req.name);
            if (!document) {
                return document.error();
            }
            auto& currentDocument = document.value();
            if (!currentDocument) {
                return Error{ErrorCode::NotFound, "Document path not indexed: " + req.name};
            }
            DeleteTarget target;
            target.doc = std::move(*currentDocument);
            target.hash = target.doc->sha256Hash;
            target.name = target.doc->filePath;
            return std::vector<DeleteTarget>{std::move(target)};
        }

        DocumentResolver<metadata::IMetadataRepository> resolver(*ctx_.metadataRepo);
        DocumentResolver<metadata::IMetadataRepository>::ResolveOptions resolveOpts;
        // Hash-prefix matching is only enabled for explicit req.hash selectors above, never for
        // req.name / req.names (which could accidentally match a document whose hex hash starts
        // with a short filename).
        resolveOpts.tryHashPrefix = false;

        std::vector<DeleteTarget> targets;
        std::unordered_set<std::string> seenHashes;
        bool rawFullHashWithoutMetadata = false;

        if (!req.hash.empty()) {
            if (req.hash.size() == 64) {
                const auto docRes = ctx_.metadataRepo->getDocumentByHash(req.hash);
                if (docRes && docRes.value().has_value()) {
                    addUniqueDeleteTargets(targets, seenHashes, {docRes.value().value()});
                } else if (docRes && yams::common::isHexDigits(req.hash)) {
                    rawFullHashWithoutMetadata = true;
                }
            } else {
                auto matchResult = ctx_.metadataRepo->findDocumentsByHashPrefix(req.hash, 100);
                if (matchResult) {
                    addUniqueDeleteTargets(targets, seenHashes, matchResult.value());
                }
            }
        }

        if (!req.pattern.empty()) {
            auto pat = globToSqlLike(req.pattern);
            auto res = metadata::queryDocumentsByPattern(*ctx_.metadataRepo, pat);
            if (res && !res.value().empty()) {
                addUniqueDeleteTargets(targets, seenHashes, res.value());
            }
        }

        for (const auto& n : req.names) {
            auto added = addResolvedDeleteTargets(targets, seenHashes, req, n,
                                                  resolver.resolveAll(n, resolveOpts));
            if (!added) {
                return added.error();
            }
        }

        if (!req.name.empty()) {
            auto added = addResolvedDeleteTargets(targets, seenHashes, req, req.name,
                                                  resolver.resolveAll(req.name, resolveOpts));
            if (!added) {
                return added.error();
            }
        }

        if (rawFullHashWithoutMetadata && !seenHashes.contains(req.hash)) {
            DeleteTarget target;
            target.hash = req.hash;
            target.name = "hash:" + req.hash.substr(0, 8) + "...";
            targets.push_back(std::move(target));
        }

        return targets;
    }

    bool cleanupMetadataForDelete(const metadata::DocumentInfo& doc, DeleteByNameResult& r) {
        if (ctx_.vectorDatabase && ctx_.vectorDatabase->isInitialized()) {
            if (!ctx_.vectorDatabase->deleteVectorsByDocument(doc.sha256Hash)) {
                spdlog::warn("Failed to delete vectors for document {}: {}", doc.sha256Hash,
                             ctx_.vectorDatabase->getLastError());
            }
        }

        if (ctx_.kgStore) {
            // Capture MetadataRepository counters/tags before removeFromIndex and
            // deleteDocumentGraphData remove the FTS, metadata, embedding, and document rows.
            std::optional<metadata::MetadataRepository::ExternalDocumentDeleteSnapshot> deleteSnap;
            if (ctx_.metadataRepo) {
                deleteSnap = ctx_.metadataRepo->snapshotDocumentForExternalDelete(doc.id);
            }
            // documents_fts is a contentless_delete=1 FTS5 virtual table and does not cascade
            // when deleteDocumentGraphData runs DELETE FROM documents WHERE id = ?.
            (void)ctx_.metadataRepo->removeFromIndex(doc.id);
            auto cleanupResult =
                ctx_.kgStore->deleteDocumentGraphData({{.documentHash = doc.sha256Hash,
                                                        .sourceFile = doc.filePath,
                                                        .documentId = doc.id}});
            if (!cleanupResult) {
                r.errorCode = cleanupResult.error().code;
                r.error =
                    "Failed to delete metadata and graph data: " + cleanupResult.error().message;
                return false;
            }
            if (ctx_.metadataRepo) {
                if (cleanupResult.value().documentsDeleted > 0 && deleteSnap) {
                    ctx_.metadataRepo->notifyDocumentDeleted(*deleteSnap, doc.filePath);
                } else {
                    ctx_.metadataRepo->signalCorpusStatsStale();
                }
            }
        } else {
            auto metaResult = ctx_.metadataRepo->deleteDocument(doc.id);
            if (!metaResult) {
                r.errorCode = metaResult.error().code;
                r.error = "Failed to delete metadata: " + metaResult.error().message;
                return false;
            }
        }

        const auto lingering = ctx_.metadataRepo->getDocumentByHash(doc.sha256Hash);
        if (!lingering) {
            r.errorCode = lingering.error().code;
            r.error = "Failed to verify metadata deletion: " + lingering.error().message;
            return false;
        }
        if (lingering.value().has_value() && lingering.value()->id == doc.id) {
            auto retryDelete = ctx_.metadataRepo->deleteDocument(lingering.value()->id);
            if (!retryDelete) {
                r.errorCode = retryDelete.error().code;
                r.error = "Failed to delete lingering metadata: " + retryDelete.error().message;
                return false;
            }
        }
        return true;
    }

    void executeDeleteTarget(const DeleteByNameRequest& req, const DeleteTarget& target,
                             DeleteByNameResponse& resp) {
        DeleteByNameResult r;
        r.name = target.name;
        r.hash = target.hash;

        if (req.dryRun) {
            r.deleted = false;
            resp.deleted.push_back(r);
            return;
        }
        // Reject deleting/retiring active (non-expired) immutable documents.
        if (target.doc && ctx_.metadataRepo) {
            if (req.hash.empty() && ctx_.metadataRepo->supportsDocumentPaths()) {
                auto pathImm = ctx_.metadataRepo->isPathImmutable(target.doc->filePath);
                if (!pathImm) {
                    r.errorCode = pathImm.error().code;
                    r.error = pathImm.error().message;
                    resp.errors.push_back(r);
                    return;
                }
                if (pathImm.value()) {
                    r.errorCode = ErrorCode::PermissionDenied;
                    r.error = "Path '" + target.doc->filePath +
                              "' is immutable and cannot be deleted while active";
                    resp.errors.push_back(r);
                    return;
                }
            } else {
                auto docImm = ctx_.metadataRepo->isDocumentImmutable(target.doc->id);
                if (!docImm) {
                    r.errorCode = docImm.error().code;
                    r.error = docImm.error().message;
                    resp.errors.push_back(r);
                    return;
                }
                if (docImm.value()) {
                    r.errorCode = ErrorCode::PermissionDenied;
                    r.error = "Document '" + target.name +
                              "' is immutable and cannot be deleted while active";
                    resp.errors.push_back(r);
                    return;
                }
            }
        }
        // A name identifies a location, not every reference to its CAS hash.
        // Keep explicit hash deletion and keepRefs' corpus-wide semantics below.
        if (target.doc && req.hash.empty() && ctx_.metadataRepo->supportsDocumentPaths()) {
            const auto current = ctx_.metadataRepo->findDocumentByExactPath(target.doc->filePath);
            if (!current || !current.value() || current.value()->id != target.doc->id) {
                r.errorCode = current ? ErrorCode::NotFound : current.error().code;
                r.error = current ? "Document path is no longer current: " + target.doc->filePath
                                  : current.error().message;
                resp.errors.push_back(r);
                return;
            }
            auto references = ctx_.metadataRepo->getDocumentPathReferences(target.doc->id);
            if (!references) {
                r.errorCode = references.error().code;
                r.error = references.error().message;
                resp.errors.push_back(r);
                return;
            }
            if (req.pathOnly || references.value().size() > 1) {
                auto retired = ctx_.metadataRepo->retireDocumentPath(target.doc->filePath);
                if (!retired) {
                    r.errorCode = retired.error().code;
                    r.error = retired.error().message;
                    resp.errors.push_back(r);
                    return;
                }
                r.deleted = true;
                r.pathOnly = true;
                resp.deleted.push_back(r);
                return; // No CAS removal, hash-wide sync intent, or immutable-history cleanup.
            }
        }

        if (req.beforeDelete) {
            auto staged = req.beforeDelete(target.hash);
            if (!staged) {
                r.deleted = false;
                r.errorCode = staged.error().code;
                r.error = "Failed to stage replicated deletion: " + staged.error().message;
                resp.errors.push_back(r);
                return;
            }
        }

        if (target.doc.has_value()) {
            // Content removal is the only non-transactional, failure-prone external op, so do it
            // first: on failure (and not forced) the document stays fully intact for a clean
            // retry — no partial metadata/KG state to reconcile. The reliable local metadata+KG
            // deletes follow; a failure there leaves a doc referencing a removed blob, which
            // repair's missing-blob orphan cleanup reclaims. (Previously metadata+KG were deleted
            // first and a content-delete failure restored only the document row, not its KG
            // nodes/edges — leaving an inconsistent doc-without-graph.)
            Result<bool> storeResult = false;
            if (!req.keepRefs) {
                storeResult = ctx_.store->remove(target.hash);
            }
            if (!storeResult) {
                const bool canForceMetadataCleanup =
                    req.force && canForceCleanupAfterStorageError(storeResult.error());
                if (!canForceMetadataCleanup) {
                    r.deleted = false;
                    r.errorCode = storeResult.error().code;
                    r.error = storeResult.error().message;
                    resp.errors.push_back(r);
                    return;
                }
                spdlog::warn("Storage data is unreadable for {} ({}). Metadata deletion was "
                             "forced.",
                             target.name, storeResult.error().message);
            } else if (storeResult.value()) {
                r.contentRemoved = true;
                if (ctx_.verifiedBlobCache) {
                    ctx_.verifiedBlobCache->erase(target.hash);
                }
            } else {
                spdlog::debug("Content absent for {}; cleaning metadata/KG", target.name);
            }

            if (!cleanupMetadataForDelete(*target.doc, r)) {
                resp.errors.push_back(r);
                return;
            }

            r.deleted = true;
            resp.deleted.push_back(r);
            return;
        }

        if (req.keepRefs) {
            r.errorCode = ErrorCode::InvalidArgument;
            r.error = "--keep-refs requires a document with metadata";
            resp.errors.push_back(r);
            return;
        }
        auto storeResult = ctx_.store->remove(target.hash);
        if (!storeResult) {
            r.deleted = false;
            r.errorCode = storeResult.error().code;
            r.error = storeResult.error().message;
            resp.errors.push_back(r);
            return;
        }
        if (!storeResult.value()) {
            r.errorCode = ErrorCode::NotFound;
            r.error = "Document not found in store";
            resp.errors.push_back(r);
            return;
        }
        if (ctx_.verifiedBlobCache) {
            ctx_.verifiedBlobCache->erase(target.hash);
        }

        r.contentRemoved = true;
        r.deleted = true;
        resp.deleted.push_back(r);
    }

    static metadata::DocumentInfo
    documentFromProjection(metadata::ListDocumentProjection&& projection) {
        metadata::DocumentInfo doc;
        doc.id = projection.id;
        doc.filePath = std::move(projection.filePath);
        doc.fileName = std::move(projection.fileName);
        doc.fileExtension = std::move(projection.fileExtension);
        doc.fileSize = projection.fileSize;
        doc.sha256Hash = std::move(projection.sha256Hash);
        doc.mimeType = std::move(projection.mimeType);
        doc.createdTime = projection.createdTime;
        doc.modifiedTime = projection.modifiedTime;
        doc.indexedTime = projection.indexedTime;
        doc.extractionStatus = projection.extractionStatus;
        return doc;
    }

    static std::vector<metadata::DocumentInfo>
    documentsFromProjections(std::vector<metadata::ListDocumentProjection>&& projected) {
        std::vector<metadata::DocumentInfo> docs;
        docs.reserve(projected.size());
        for (auto& projection : projected) {
            docs.push_back(documentFromProjection(std::move(projection)));
        }
        return docs;
    }

    static std::vector<std::string> normalizeListExtensions(const std::string& raw) {
        std::vector<std::string> out;
        if (raw.empty()) {
            return out;
        }
        std::stringstream ss(raw);
        std::string item;
        while (std::getline(ss, item, ',')) {
            auto trimmed = yams::common::trimCopy(item);
            if (!trimmed.empty()) {
                out.push_back(normalizeExtension(trimmed));
            }
        }
        return out;
    }

    static std::string canonicalizeListPattern(const std::string& pattern) {
        if (pattern.empty()) {
            return {};
        }

        std::string canonicalPattern = pattern;
        auto wildcardPos = pattern.find_first_of("*?");
        if (wildcardPos != std::string::npos) {
            std::string prefix = pattern.substr(0, wildcardPos);
            std::string suffix = pattern.substr(wildcardPos);
            while (!prefix.empty() && (prefix.back() == '/' || prefix.back() == '\\')) {
                prefix.pop_back();
                suffix = "/" + suffix;
            }
            if (!prefix.empty()) {
                std::error_code ec;
                const auto canonicalPrefix = std::filesystem::canonical(prefix, ec);
                if (!ec) {
                    canonicalPattern = canonicalPrefix.string() + suffix;
                }
            }
            return canonicalPattern;
        }

        std::error_code ec;
        const auto canonicalPath = std::filesystem::canonical(pattern, ec);
        if (!ec) {
            canonicalPattern = canonicalPath.string();
        }
        return canonicalPattern;
    }

    static void configureListPatternQuery(const std::string& pattern,
                                          metadata::DocumentQueryOptions& queryOpts,
                                          bool& useFallback, bool& useTree,
                                          std::string& treePrefix) {
        if (pattern.empty()) {
            return;
        }

        // Basenames use a LIKE pattern without globToSqlLike's path-prefix expansion.
        if (pattern.find_first_of("/\\") == std::string::npos) {
            std::string namePattern;
            namePattern.reserve(pattern.size());
            for (const char c : pattern) {
                if (c == '*') {
                    namePattern += '%';
                } else if (c == '?') {
                    namePattern += '_';
                } else {
                    if (c == '%' || c == '_' || c == '\\') {
                        namePattern += '\\';
                    }
                    namePattern += c;
                }
            }
            queryOpts.fileNamePattern = std::move(namePattern);
            return;
        }
        auto wildcardPos = pattern.find_first_of("*?");
        const bool hasWildcard = wildcardPos != std::string::npos;
        if (!hasWildcard) {
            std::error_code ec;
            std::filesystem::path candidate{pattern};
            if (std::filesystem::exists(candidate, ec) &&
                std::filesystem::is_directory(candidate, ec)) {
                queryOpts.pathPrefix = pattern;
                queryOpts.prefixIsDirectory = true;
                queryOpts.includeSubdirectories = true;
            } else {
                queryOpts.exactPath = pattern;
            }
            return;
        }

        if (pattern.back() == '*') {
            std::string prefix = pattern;
            while (!prefix.empty() && (prefix.back() == '*' || prefix.back() == '?')) {
                prefix.pop_back();
            }
            while (!prefix.empty() && (prefix.back() == '/' || prefix.back() == '\\')) {
                prefix.pop_back();
            }
            if (!prefix.empty()) {
                useTree = true;
                treePrefix = prefix;
            }
            queryOpts.pathPrefix = prefix;
            queryOpts.prefixIsDirectory = true;
            return;
        }

        if (pattern.front() == '*' &&
            pattern.find_first_of("*?", wildcardPos + 1) == std::string::npos) {
            queryOpts.containsFragment = pattern.substr(1);
            queryOpts.containsUsesFts = true;
            return;
        }

        useFallback = true;
    }

    static bool listDocumentMatchesTypeFilters(const metadata::DocumentInfo& doc,
                                               const ListDocumentsRequest& req,
                                               const std::string& requestedType) {
        if (req.text && !isTextMime(doc.mimeType)) {
            return false;
        }
        if (req.binary && isTextMime(doc.mimeType)) {
            return false;
        }
        if (requestedType.empty()) {
            return true;
        }
        if (requestedType == "text") {
            return isTextMime(doc.mimeType);
        }
        if (requestedType == "binary") {
            return !isTextMime(doc.mimeType);
        }
        return utils::classifyFileType(doc.mimeType, doc.fileExtension) == requestedType;
    }

    static std::optional<size_t> listConcurrencyOverride() {
        const char* env = std::getenv("YAMS_LIST_CONCURRENCY"); // NOLINT(concurrency-mt-unsafe)
        if (!env || !*env) {
            return std::nullopt;
        }
        try {
            auto value = static_cast<size_t>(std::stoul(env));
            if (value > 0) {
                return value;
            }
        } catch (const std::exception& e) {
            spdlog::debug("Ignoring invalid YAMS_LIST_CONCURRENCY='{}': {}", env, e.what());
        } catch (...) {
            spdlog::debug("Ignoring invalid YAMS_LIST_CONCURRENCY='{}'", env);
        }
        return std::nullopt;
    }

    static DocumentEntry makeBaseListEntry(const metadata::DocumentInfo& doc) {
        DocumentEntry entry;
        entry.name = doc.fileName;
        entry.fileName = doc.fileName;
        entry.hash = doc.sha256Hash;
        entry.path = doc.filePath;
        entry.extension = doc.fileExtension;
        entry.size = static_cast<uint64_t>(doc.fileSize);
        entry.mimeType = doc.mimeType;
        entry.fileType = utils::classifyFileType(doc.mimeType, doc.fileExtension);
        entry.created = toEpochSeconds(doc.createdTime);
        entry.modified = toEpochSeconds(doc.modifiedTime);
        entry.indexed = toEpochSeconds(doc.indexedTime);
        entry.extractionStatus = metadata::ExtractionStatusUtils::toString(doc.extractionStatus);
        return entry;
    }

    Result<MetadataMap> listMetadataForPath(const metadata::DocumentInfo& doc) {
        auto location = ctx_.metadataRepo->getDocumentPathMetadata(doc.filePath, doc.id);
        if (!location)
            return location.error();
        auto& pathMetadata = location.value();
        if (pathMetadata)
            return std::move(*pathMetadata);
        return ctx_.metadataRepo->getAllMetadata(doc.id);
    }

    void applyFallbackListFilters(std::vector<metadata::DocumentInfo>& docs,
                                  const ListDocumentsRequest& req) {
        if (!req.extension.empty()) {
            const auto wantedExts = normalizeListExtensions(req.extension);
            if (!wantedExts.empty()) {
                docs.erase(std::remove_if(docs.begin(), docs.end(),
                                          [&](const auto& doc) {
                                              const auto docExt =
                                                  normalizeExtension(doc.fileExtension);
                                              return std::find(wantedExts.begin(), wantedExts.end(),
                                                               docExt) == wantedExts.end();
                                          }),
                           docs.end());
            }
        }

        if (!req.tags.empty()) {
            std::vector<metadata::DocumentInfo> filtered;
            for (const auto& doc : docs) {
                auto md = listMetadataForPath(doc);
                if (!md) {
                    continue;
                }
                auto tags = extractTags(md.value());
                auto matchesTag = [&](const auto& tag) {
                    return std::find(tags.begin(), tags.end(), tag) != tags.end();
                };
                const bool hasTag = req.matchAllTags
                                        ? std::all_of(req.tags.begin(), req.tags.end(), matchesTag)
                                        : std::any_of(req.tags.begin(), req.tags.end(), matchesTag);
                if (hasTag) {
                    filtered.push_back(doc);
                }
            }
            docs.swap(filtered);
        }

        if (!req.collection.empty()) {
            std::vector<metadata::DocumentInfo> filtered;
            for (const auto& doc : docs) {
                auto md = listMetadataForPath(doc);
                if (!md) {
                    continue;
                }
                const auto& mdMap = md.value();
                auto it = mdMap.find("collection");
                if (it != mdMap.end() && it->second.asString() == req.collection) {
                    filtered.push_back(doc);
                }
            }
            docs.swap(filtered);
        }

        if (!req.metadataFilters.empty()) {
            std::vector<metadata::DocumentInfo> filtered;
            for (const auto& doc : docs) {
                auto md = listMetadataForPath(doc);
                if (!md) {
                    continue;
                }
                const auto& mdMap = md.value();
                bool match = req.matchAllMetadata;
                for (const auto& [key, expectedValue] : req.metadataFilters) {
                    auto it = mdMap.find(key);
                    const bool keyMatches =
                        (it != mdMap.end() && it->second.asString() == expectedValue);
                    match = req.matchAllMetadata ? (match && keyMatches) : (match || keyMatches);
                }
                if (match) {
                    filtered.push_back(doc);
                }
            }
            docs.swap(filtered);
        }

        if (req.recent && *req.recent > 0) {
            std::sort(docs.begin(), docs.end(),
                      [](const auto& a, const auto& b) { return a.indexedTime > b.indexedTime; });
            const auto recentLimit = static_cast<std::size_t>(*req.recent);
            if (docs.size() > recentLimit) {
                docs.resize(recentLimit);
            }
        }

        sortListDocuments(docs, req);
    }

    static bool isListSortDescending(const ListDocumentsRequest& req) {
        bool desc = (req.sortOrder != "asc");
        if (req.reverse) {
            desc = !desc;
        }
        return desc;
    }

    static void sortListDocuments(std::vector<metadata::DocumentInfo>& docs,
                                  const ListDocumentsRequest& req) {
        const bool desc = isListSortDescending(req);
        if (req.sortBy == "name") {
            std::sort(docs.begin(), docs.end(), [desc](const auto& a, const auto& b) {
                if (a.fileName != b.fileName) {
                    return desc ? (a.fileName > b.fileName) : (a.fileName < b.fileName);
                }
                return a.id < b.id;
            });
        } else if (req.sortBy == "size") {
            std::sort(docs.begin(), docs.end(), [desc](const auto& a, const auto& b) {
                if (a.fileSize != b.fileSize) {
                    return desc ? (a.fileSize > b.fileSize) : (a.fileSize < b.fileSize);
                }
                return a.fileName < b.fileName;
            });
        } else if (req.sortBy == "hash") {
            std::sort(docs.begin(), docs.end(), [desc](const auto& a, const auto& b) {
                if (a.sha256Hash != b.sha256Hash) {
                    return desc ? (a.sha256Hash > b.sha256Hash) : (a.sha256Hash < b.sha256Hash);
                }
                return a.fileName < b.fileName;
            });
        } else if (req.sortBy == "date" || req.sortBy == "indexed" || req.sortBy.empty()) {
            std::sort(docs.begin(), docs.end(), [desc](const auto& a, const auto& b) {
                if (a.indexedTime != b.indexedTime) {
                    return desc ? (a.indexedTime > b.indexedTime) : (a.indexedTime < b.indexedTime);
                }
                return a.id < b.id;
            });
        }
    }

    DocumentEntry buildHydratedListEntry(const ListDocumentsRequest& req,
                                         const metadata::DocumentInfo& doc,
                                         const MetadataCache& metadataCache,
                                         const std::optional<MetadataMap>* prefetchedPathMetadata,
                                         bool pathMetadataFetchFailed,
                                         const SnippetPreviewCache& snippetPreviewCache,
                                         bool snippetFetchFailed) {
        DocumentEntry entry = makeBaseListEntry(doc);
        const MetadataMap* cachedMetadata = nullptr;
        if (auto it = metadataCache.find(doc.id); it != metadataCache.end()) {
            cachedMetadata = &it->second;
        }
        MetadataMap locationMetadata;
        if (req.showMetadata || req.showTags) {
            if (pathMetadataFetchFailed) {
                // Never leak a sibling location's metadata after a failed lookup.
                cachedMetadata = nullptr;
            } else if (prefetchedPathMetadata) {
                if (*prefetchedPathMetadata) {
                    cachedMetadata = &(**prefetchedPathMetadata);
                }
            } else {
                auto location = ctx_.metadataRepo->getDocumentPathMetadata(doc.filePath, doc.id);
                if (location) {
                    auto& pathMetadata = location.value();
                    if (pathMetadata) {
                        locationMetadata = std::move(*pathMetadata);
                        cachedMetadata = &locationMetadata;
                    }
                } else {
                    cachedMetadata = nullptr;
                    spdlog::debug("Failed to hydrate path metadata for {}: {}", doc.filePath,
                                  location.error().message);
                }
            }
        }

        if (req.showSnippets && req.snippetLength > 0) {
            auto sit = snippetPreviewCache.find(doc.id);
            if (sit != snippetPreviewCache.end()) {
                auto snippet =
                    utils::createSnippet(sit->second, static_cast<size_t>(req.snippetLength), true);
                entry.snippet = snippet.empty() ? "[No text content]" : std::move(snippet);
            } else if (snippetFetchFailed) {
                entry.snippet = "[Content extraction failed]";
            } else {
                entry.snippet = "[Content not available]";
            }
        }

        if (cachedMetadata) {
            if (req.showTags) {
                entry.tags = extractTags(*cachedMetadata);
            }
            if (req.showMetadata) {
                for (const auto& [key, value] : *cachedMetadata) {
                    entry.metadata[key] = value.value;
                }
            }
        }
        return entry;
    }

public:
    explicit DocumentServiceImpl(const AppContext& ctx) : ctx_(ctx) {
        // Ensure an insert writer is always available wherever there is a metadata repository.
        // Hosts (ServiceManager / YamsCLI / mobile) inject a shared, long-lived writer so per-task
        // DocumentService instances coalesce together; for any context that did not provide one
        // (tests, embedded callers), lazily create a per-service writer here.
        if (!ctx_.metadataInsertWriter && ctx_.metadataRepo) {
            ctx_.metadataInsertWriter =
                std::make_shared<metadata::MetadataInsertWriter>(ctx_.metadataRepo);
        }
    }

    // Store: accept path or (content + name); apply tags/metadata; update repo entry
    Result<StoreDocumentResponse> store(const StoreDocumentRequest& req) override {
        YAMS_ZONE_SCOPED_N("document_service::store");
        const auto storeTotalStart = std::chrono::steady_clock::now();
        if (!ctx_.store) {
            return Error{ErrorCode::NotInitialized, "Content store not available"};
        }
        // Reject caller writes to the reserved yams:* metadata namespace.
        for (const auto& [k, v] : req.metadata) {
            (void)v;
            if (metadata::isReservedMetadataKey(k)) {
                return Error{ErrorCode::PermissionDenied,
                             "Metadata key '" + k + "' uses reserved '" +
                                 std::string(metadata::kReservedMetadataPrefix) + "' namespace"};
            }
        }
        for (const auto& lockKey : req.lockMetaKeys) {
            if (!metadata::isValidLockMetaKey(lockKey)) {
                return Error{ErrorCode::InvalidArgument,
                             "Invalid --lock-meta key '" + lockKey +
                                 "': must be non-empty, non-reserved, and free of commas/spaces"};
            }
        }
        if (auto schemaCheck = validateStoreDocumentSchemas(req); !schemaCheck) {
            return schemaCheck.error();
        }
        const auto snapshotId =
            req.snapshotId.empty() ? yams::core::generateSnapshotId() : req.snapshotId;
        auto md = buildStoreContentMetadata(req, snapshotId);

        const bool isInlineStore = req.path.empty() && !req.content.empty();
        std::string usePath;
        std::optional<std::filesystem::path> tmpToRemove;
        if (isInlineStore) {
            if (req.name.empty()) {
                return Error{ErrorCode::InvalidArgument,
                             "Provide either 'path' or 'content' + 'name'"};
            }
        } else {
            auto input = resolveStoreInput(req);
            if (!input) {
                return input.error();
            }
            usePath = std::move(input.value().usePath);
            tmpToRemove = std::move(input.value().tmpToRemove);
        }
        struct TempInputGuard {
            std::optional<std::filesystem::path>* path;
            ~TempInputGuard() {
                if (path && path->has_value()) {
                    std::error_code ec;
                    std::filesystem::remove(**path, ec);
                }
            }
        } tmpGuard{&tmpToRemove};

        const auto contentStoreStart = std::chrono::steady_clock::now();
        auto storeRes =
            isInlineStore
                ? ctx_.store->storeBytes(
                      std::as_bytes(std::span(req.content.data(), req.content.size())), md)
                : ctx_.store->store(usePath, md);
        recordDocumentStorePhase("content_store", contentStoreStart);
        if (!storeRes) {
            // Preserve upstream error code when meaningful; enrich FileNotFound with guidance.
            auto err = storeRes.error();
            if (err.code == ErrorCode::FileNotFound || err.code == ErrorCode::NotFound) {
                std::string hint;
                if (usePath.find(',') != std::string::npos) {
                    hint = " (hint: pass multiple files individually or use addDirectory; "
                           "commas are not path separators)";
                }
                return Error{ErrorCode::FileNotFound,
                             std::string("File not found: ") + usePath + hint};
            }
            return err;
        }

        StoreDocumentResponse out;
        out.hash = storeRes.value().contentHash;
        out.bytesStored = storeRes.value().bytesStored;
        out.bytesDeduped = storeRes.value().bytesDeduped;

        // Commit corpus identity before acknowledging an indexed store.
        if (ctx_.metadataRepo) {
            const auto metadataPrepareStart = std::chrono::steady_clock::now();
            auto now = std::chrono::system_clock::now();
            auto info = buildDocumentInfo(req, usePath, out.hash, tmpToRemove, now);
            tmpToRemove.reset();

            auto tagPairs = buildMetadataTagPairs(md);
            if (req.immutable) {
                tagPairs.emplace_back(std::string(metadata::kImmutableMetadataKey),
                                      metadata::MetadataValue("1"));
            }
            if (!req.lockMetaKeys.empty()) {
                tagPairs.emplace_back(
                    std::string(metadata::kLockedKeysMetadataKey),
                    metadata::MetadataValue(metadata::encodeLockedMetadataKeys(req.lockMetaKeys)));
            }
            auto snapshotRecord = buildIngestSnapshotRecord(req, info, snapshotId, now);

            recordDocumentStorePhase("metadata_prepare", metadataPrepareStart);

            // Single-transaction insert (document + metadata + snapshot, one BEGIN IMMEDIATE)
            // routed through the shared MetadataInsertWriter, which coalesces concurrent inserts
            // into batched transactions. submit().get() blocks until this document is committed
            // (immediate-visibility preserved); the writer runs on its own thread so this is
            // deadlock-free even when store() runs on the daemon io_context.
            metadata::MetadataOpScope metadataScope("app_store_document");
            const auto repoInsertStart = std::chrono::steady_clock::now();
            const bool explicitCas = (req.expectHash.has_value() && !req.expectHash->empty()) ||
                                     req.immutable || !req.lockMetaKeys.empty() ||
                                     req.maxActiveLeases > 0;
            bool pathProtected = false;
            if (!explicitCas) {
                auto protRes = ctx_.metadataRepo->hasActivePathProtection(info.filePath);
                if (!protRes) {
                    if (out.bytesStored > 0 && out.bytesDeduped == 0) {
                        (void)ctx_.store->remove(out.hash);
                    }
                    return protRes.error();
                }
                pathProtected = protRes.value();
            }
            const bool useCas = explicitCas || pathProtected;
            if (useCas) {
                Result<int64_t> casIns =
                    Error{ErrorCode::InternalError, "CAS metadata insert did not run"};
                std::optional<metadata::ActiveLeaseCap> leaseCap;
                if (req.maxActiveLeases > 0) {
                    metadata::ActiveLeaseCap cap;
                    cap.maxActive = req.maxActiveLeases;
                    cap.pathPrefix = req.leasePrefix;
                    cap.metadataFilters.reserve(req.leaseMetadataFilters.size());
                    for (const auto& [fk, fv] : req.leaseMetadataFilters) {
                        cap.metadataFilters.emplace_back(fk, fv);
                    }
                    leaseCap = std::move(cap);
                }
                const std::string expectHashVal =
                    (req.expectHash && !req.expectHash->empty()) ? *req.expectHash : std::string{};
                {
                    // Serialize CAS head check + insert against concurrent non-CAS versioning
                    // and path-head updates on the same logical path.
                    std::lock_guard<std::mutex> pathLock(pathVersioningMutexFor(info.filePath));
                    casIns = ctx_.metadataRepo->insertDocumentWithMetadataCas(
                        info, tagPairs, expectHashVal, &snapshotRecord, req.combineMetadataPathTree,
                        /*initializePathSeriesInTransaction=*/true, leaseCap,
                        /*enforcePathProtection=*/pathProtected);
                }
                recordDocumentStorePhase("metadata_insert", repoInsertStart);
                if (!casIns) {
                    if (out.bytesStored > 0 && out.bytesDeduped == 0) {
                        (void)ctx_.store->remove(out.hash);
                    }
                    return casIns.error();
                }
                const int64_t docId = casIns.value();
                out.documentId = docId;
                applyStorePathTree(req, info, docId);
                syncStoreKnowledgeGraph(info, snapshotId);
                enqueueStoreFuzzyTerms(info);
                applyStoreInlineContentIndex(req, info, docId, usePath);
            } else {
                if (!ctx_.metadataInsertWriter) {
                    if (out.bytesStored > 0 && out.bytesDeduped == 0) {
                        (void)ctx_.store->remove(out.hash);
                    }
                    return Error{ErrorCode::InternalError,
                                 "metadata insert writer unavailable in AppContext"};
                }
                auto inlineContent = prepareStoreInlineContent(req, info, usePath);
                metadata::BatchDocumentInsert insertRecord{
                    .info = info,
                    .tags = tagPairs,
                    .snapshot = std::move(snapshotRecord),
                    .updatePathTreeInTransaction = req.combineMetadataPathTree,
                    .initializePathSeriesInTransaction = true,
                    .recordPathHeadInTransaction = true,
                    .inlineContent = std::move(inlineContent)};
                Result<metadata::DocumentInsertOutcome> ins =
                    Error{ErrorCode::InternalError, "uninitialized"};
                {
                    // Hold the per-path stripe lock across the path-head insert and any legacy
                    // versioning update so a concurrent CAS store on the same path cannot
                    // interleave between them.
                    std::lock_guard<std::mutex> pathLock(pathVersioningMutexFor(info.filePath));
                    ins = ctx_.metadataInsertWriter->submit(std::move(insertRecord)).get();
                    recordDocumentStorePhase("metadata_insert", repoInsertStart);
                    if (!ins) {
                        if (out.bytesStored > 0 && out.bytesDeduped == 0) {
                            (void)ctx_.store->remove(out.hash);
                        }
                        return ins.error();
                    }
                    const int64_t docId = ins.value().documentId;
                    out.documentId = docId;

                    if (!ins.value().pathSeriesInitialized) {
                        applyStoreVersioning(info, docId, ins.value().insertedNewDocument);
                    }
                    if (!ins.value().pathHeadRecorded) {
                        auto pathStored =
                            ctx_.metadataRepo->recordDocumentPath(info, docId, tagPairs);
                        if (!pathStored) {
                            if (ins.value().insertedNewDocument) {
                                if (auto deleted = ctx_.metadataRepo->deleteDocument(docId);
                                    deleted) {
                                    if (out.bytesStored > 0 && out.bytesDeduped == 0) {
                                        (void)ctx_.store->remove(out.hash);
                                    }
                                }
                            }
                            return pathStored.error();
                        }
                    }
                }
                {
                    const int64_t docId = out.documentId;
                    applyStorePathTree(req, info, docId);
                    const bool knownNewPath =
                        ins.value().insertedNewDocument && ins.value().pathSeriesInitialized;
                    syncStoreKnowledgeGraph(info, snapshotId, knownNewPath);
                    enqueueStoreFuzzyTerms(info);
                    if (!ins.value().inlineContentIndexed) {
                        applyStoreInlineContentIndex(req, info, docId, usePath);
                    }
                }
            }
        }

        if (isInlineStore && ctx_.verifiedBlobCache && !out.hash.empty() &&
            req.content.size() <= ctx_.verifiedBlobCache->maxEntryBytes()) {
            auto cachedBytes = std::make_shared<std::vector<std::byte>>(req.content.size());
            std::memcpy(cachedBytes->data(), req.content.data(), req.content.size());
            ctx_.verifiedBlobCache->put(out.hash, std::move(cachedBytes));
        }

        recordDocumentStorePhase("store_total", storeTotalStart);
        return out;
    }

    std::vector<Result<StoreDocumentResponse>>
    storeBatch(const std::vector<StoreDocumentRequest>& requests) override {
        if (requests.empty()) {
            return {};
        }
        if (requests.size() == 1) {
            return {store(requests.front())};
        }

        const auto storeTotalStart = std::chrono::steady_clock::now();
        std::vector<std::optional<Result<StoreDocumentResponse>>> outcomes(requests.size());
        if (!ctx_.store) {
            for (auto& outcome : outcomes) {
                outcome = Error{ErrorCode::NotInitialized, "Content store not available"};
            }
        }

        struct PreparedInput {
            std::size_t requestIndex{0};
            api::ContentMetadata metadata;
            std::string snapshotId;
            std::string usePath;
            std::optional<std::filesystem::path> temporaryPath;
        };

        std::vector<PreparedInput> prepared;
        prepared.reserve(requests.size());
        if (ctx_.store) {
            for (std::size_t i = 0; i < requests.size(); ++i) {
                const auto& request = requests[i];
                bool reservedViolation = false;
                for (const auto& [k, v] : request.metadata) {
                    (void)v;
                    if (metadata::isReservedMetadataKey(k)) {
                        outcomes[i] = Error{ErrorCode::PermissionDenied,
                                            "Metadata key '" + k + "' uses reserved '" +
                                                std::string(metadata::kReservedMetadataPrefix) +
                                                "' namespace"};
                        reservedViolation = true;
                        break;
                    }
                }
                if (reservedViolation) {
                    continue;
                }
                bool invalidLockKey = false;
                for (const auto& lockKey : request.lockMetaKeys) {
                    if (!metadata::isValidLockMetaKey(lockKey)) {
                        outcomes[i] = Error{ErrorCode::InvalidArgument,
                                            "Invalid --lock-meta key '" + lockKey +
                                                "': must be non-empty, non-reserved, and free of "
                                                "commas/spaces"};
                        invalidLockKey = true;
                        break;
                    }
                }
                if (invalidLockKey) {
                    continue;
                }
                if (request.immutable || !request.lockMetaKeys.empty() ||
                    request.maxActiveLeases > 0 ||
                    (request.expectHash.has_value() && !request.expectHash->empty())) {
                    outcomes[i] = store(request);
                    continue;
                }
                if (auto schemaCheck = validateStoreDocumentSchemas(request); !schemaCheck) {
                    outcomes[i] = schemaCheck.error();
                    continue;
                }
                const auto snapshotId = request.snapshotId.empty()
                                            ? yams::core::generateSnapshotId()
                                            : request.snapshotId;
                auto input = resolveStoreInput(request);
                if (!input) {
                    outcomes[i] = input.error();
                    continue;
                }
                prepared.push_back({.requestIndex = i,
                                    .metadata = buildStoreContentMetadata(request, snapshotId),
                                    .snapshotId = snapshotId,
                                    .usePath = std::move(input.value().usePath),
                                    .temporaryPath = std::move(input.value().tmpToRemove)});
            }
        }

        std::vector<std::filesystem::path> paths;
        std::vector<api::ContentMetadata> contentMetadata;
        paths.reserve(prepared.size());
        contentMetadata.reserve(prepared.size());
        for (const auto& item : prepared) {
            paths.emplace_back(item.usePath);
            contentMetadata.push_back(item.metadata);
        }

        const auto contentStoreStart = std::chrono::steady_clock::now();
        auto contentResults = ctx_.store ? ctx_.store->storeBatch(paths, contentMetadata)
                                         : std::vector<Result<api::StoreResult>>{};
        recordDocumentStorePhase("content_store", contentStoreStart);
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            const auto& item = prepared[i];
            if (i >= contentResults.size()) {
                outcomes[item.requestIndex] =
                    Error{ErrorCode::InternalError,
                          "content store batch returned an invalid result count"};
                if (item.temporaryPath) {
                    std::error_code ec;
                    std::filesystem::remove(*item.temporaryPath, ec);
                }
                continue;
            }
            if (!contentResults[i]) {
                outcomes[item.requestIndex] = contentResults[i].error();
                if (item.temporaryPath) {
                    std::error_code ec;
                    std::filesystem::remove(*item.temporaryPath, ec);
                }
            }
        }

        struct PendingMetadata {
            std::size_t requestIndex{0};
            metadata::DocumentInfo info;
            std::string snapshotId;
            std::string usePath;
            std::vector<std::pair<std::string, metadata::MetadataValue>> pathMetadata;
        };
        std::vector<PendingMetadata> pendingMetadata;
        pendingMetadata.reserve(prepared.size());
        std::vector<metadata::BatchDocumentInsert> insertRecords;
        insertRecords.reserve(prepared.size());

        metadata::MetadataOpScope metadataScope("app_store_document_batch");
        for (std::size_t i = 0; i < prepared.size(); ++i) {
            auto& item = prepared[i];
            if (outcomes[item.requestIndex]) {
                continue;
            }
            auto& content = contentResults[i].value();
            StoreDocumentResponse response{.hash = content.contentHash,
                                           .bytesStored = content.bytesStored,
                                           .bytesDeduped = content.bytesDeduped};
            outcomes[item.requestIndex] = response;

            if (!ctx_.metadataRepo) {
                if (item.temporaryPath) {
                    std::error_code ec;
                    std::filesystem::remove(*item.temporaryPath, ec);
                }
                continue;
            }
            if (!ctx_.metadataInsertWriter) {
                outcomes[item.requestIndex] = Error{
                    ErrorCode::InternalError, "metadata insert writer unavailable in AppContext"};
                if (item.temporaryPath) {
                    std::error_code ec;
                    std::filesystem::remove(*item.temporaryPath, ec);
                }
                continue;
            }

            const auto metadataPrepareStart = std::chrono::steady_clock::now();
            const auto now = std::chrono::system_clock::now();
            auto info = buildDocumentInfo(requests[item.requestIndex], item.usePath,
                                          content.contentHash, item.temporaryPath, now);
            auto tagPairs = buildMetadataTagPairs(item.metadata);
            auto snapshotRecord =
                buildIngestSnapshotRecord(requests[item.requestIndex], info, item.snapshotId, now);
            recordDocumentStorePhase("metadata_prepare", metadataPrepareStart);

            auto inlineContent =
                prepareStoreInlineContent(requests[item.requestIndex], info, item.usePath);
            insertRecords.push_back(metadata::BatchDocumentInsert{
                .info = info,
                .tags = tagPairs,
                .snapshot = std::move(snapshotRecord),
                .updatePathTreeInTransaction = requests[item.requestIndex].combineMetadataPathTree,
                .initializePathSeriesInTransaction = true,
                .recordPathHeadInTransaction = true,
                .inlineContent = std::move(inlineContent)});
            pendingMetadata.push_back({.requestIndex = item.requestIndex,
                                       .info = std::move(info),
                                       .snapshotId = item.snapshotId,
                                       .usePath = item.usePath,
                                       .pathMetadata = std::move(tagPairs)});
        }

        const auto insertStartedAt = std::chrono::steady_clock::now();
        std::vector<Result<metadata::DocumentInsertOutcome>> insertedResults;
        if (!insertRecords.empty()) {
            auto futures = ctx_.metadataInsertWriter->submitBatch(std::move(insertRecords));
            insertedResults.reserve(futures.size());
            for (auto& fut : futures) {
                insertedResults.push_back(fut.get());
            }
            recordDocumentStorePhase("metadata_insert", insertStartedAt);
        }

        std::vector<std::string> batchFuzzyTerms;
        const auto fuzzyTermCapacity =
            pendingMetadata.size() <= std::numeric_limits<std::size_t>::max() / 2
                ? pendingMetadata.size() * 2
                : pendingMetadata.size();
        batchFuzzyTerms.reserve(fuzzyTermCapacity);
        struct PendingPathRecord {
            std::size_t pendingIndex{0};
            int64_t documentId{0};
        };
        std::vector<PendingPathRecord> pendingPathRecords;
        pendingPathRecords.reserve(pendingMetadata.size());
        std::vector<std::pair<const metadata::DocumentInfo*, int64_t>> pendingPathTreeRecords;
        pendingPathTreeRecords.reserve(pendingMetadata.size());
        std::vector<std::pair<const metadata::DocumentInfo*, std::string>> pendingKgSyncs;
        pendingKgSyncs.reserve(pendingMetadata.size());

        std::unordered_map<std::string, std::size_t> batchPathCounts;
        batchPathCounts.reserve(pendingMetadata.size());
        for (const auto& pending : pendingMetadata) {
            ++batchPathCounts[metadata::computePathDerivedValues(pending.info.filePath)
                                  .normalizedPath];
        }

        std::unordered_set<std::string> retainedBatchHashes;
        retainedBatchHashes.reserve(pendingMetadata.size());
        for (std::size_t idx = 0; idx < pendingMetadata.size(); ++idx) {
            if (insertedResults[idx]) {
                const auto& outcome = outcomes[pendingMetadata[idx].requestIndex];
                if (outcome && *outcome && !outcome->value().hash.empty()) {
                    retainedBatchHashes.insert(outcome->value().hash);
                }
            }
        }

        for (std::size_t idx = 0; idx < pendingMetadata.size(); ++idx) {
            auto& pending = pendingMetadata[idx];
            const auto& inserted = insertedResults[idx];
            if (!inserted) {
                spdlog::warn("Batch metadata insert failed for {}: {}", pending.info.filePath,
                             inserted.error().message);
                auto& priorOutcome = outcomes[pending.requestIndex];
                if (ctx_.store && priorOutcome && *priorOutcome) {
                    const auto& storedResp = priorOutcome->value();
                    if (storedResp.bytesStored > 0 && storedResp.bytesDeduped == 0 &&
                        !storedResp.hash.empty() &&
                        !retainedBatchHashes.contains(storedResp.hash)) {
                        (void)ctx_.store->remove(storedResp.hash);
                    }
                }
                outcomes[pending.requestIndex] = inserted.error();
                continue;
            }

            auto& outcome = outcomes[pending.requestIndex];
            if (!outcome) {
                outcome = Error{ErrorCode::InternalError,
                                "metadata insert completed without a content-store response"};
                continue;
            }
            if (!*outcome) {
                continue;
            }
            auto& response = outcome->value();
            response.documentId = inserted.value().documentId;
            const auto& request = requests[pending.requestIndex];
            const auto normalizedPath =
                metadata::computePathDerivedValues(pending.info.filePath).normalizedPath;
            const bool duplicatePathInBatch = batchPathCounts[normalizedPath] > 1;
            bool pathRecordedInline = inserted.value().pathHeadRecorded;
            if (!inserted.value().pathSeriesInitialized ||
                (!inserted.value().pathHeadRecorded && duplicatePathInBatch)) {
                std::lock_guard<std::mutex> pathLock(pathVersioningMutexFor(pending.info.filePath));
                if (!inserted.value().pathSeriesInitialized) {
                    applyStoreVersioning(pending.info, response.documentId,
                                         inserted.value().insertedNewDocument);
                }
                if (!inserted.value().pathHeadRecorded) {
                    auto pathRes = ctx_.metadataRepo->recordDocumentPath(
                        pending.info, response.documentId, pending.pathMetadata);
                    if (!pathRes) {
                        outcomes[pending.requestIndex] = pathRes.error();
                        continue;
                    }
                    pathRecordedInline = true;
                }
            }
            if (!request.combineMetadataPathTree) {
                pendingPathTreeRecords.emplace_back(&pending.info, response.documentId);
            }
            pendingKgSyncs.emplace_back(&pending.info, pending.snapshotId);
            if (pathRecordedInline) {
                auto documentTerms = collectDocumentTermsForFuzzySearch(pending.info);
                batchFuzzyTerms.insert(batchFuzzyTerms.end(),
                                       std::make_move_iterator(documentTerms.begin()),
                                       std::make_move_iterator(documentTerms.end()));
                if (!inserted.value().inlineContentIndexed) {
                    applyStoreInlineContentIndex(request, pending.info, response.documentId,
                                                 pending.usePath);
                }
            } else {
                pendingPathRecords.push_back({idx, response.documentId});
            }
        }

        if (!pendingKgSyncs.empty()) {
            syncStoreKnowledgeGraphBatch(pendingKgSyncs);
        }

        if (!pendingPathTreeRecords.empty()) {
            const auto pathTreeStart = std::chrono::steady_clock::now();
            try {
                auto treeRes =
                    ctx_.metadataRepo->upsertPathTreeForDocumentsBatch(pendingPathTreeRecords);
                if (!treeRes) {
                    spdlog::debug("Failed to batch update path tree ({} docs): {}",
                                  pendingPathTreeRecords.size(), treeRes.error().message);
                }
            } catch (const std::exception& ex) {
                spdlog::debug("Exception batch updating path tree ({} docs): {}",
                              pendingPathTreeRecords.size(), ex.what());
            } catch (...) {
                spdlog::debug("Unknown exception batch updating path tree ({} docs)",
                              pendingPathTreeRecords.size());
            }
            recordDocumentStorePhase("path_tree", pathTreeStart);
        }

        if (!pendingPathRecords.empty()) {
            std::vector<metadata::MetadataRepository::DocumentPathRecordInput> pathInputs;
            pathInputs.reserve(pendingPathRecords.size());
            for (const auto& rec : pendingPathRecords) {
                const auto& pending = pendingMetadata[rec.pendingIndex];
                pathInputs.push_back({&pending.info, rec.documentId, &pending.pathMetadata});
            }
            auto batchPathRes = ctx_.metadataRepo->recordDocumentPathsBatch(pathInputs);
            for (const auto& rec : pendingPathRecords) {
                auto& pending = pendingMetadata[rec.pendingIndex];
                if (!batchPathRes) {
                    auto singleRes = ctx_.metadataRepo->recordDocumentPath(
                        pending.info, rec.documentId, pending.pathMetadata);
                    if (!singleRes) {
                        outcomes[pending.requestIndex] = singleRes.error();
                        continue;
                    }
                }
                const auto& request = requests[pending.requestIndex];
                auto documentTerms = collectDocumentTermsForFuzzySearch(pending.info);
                batchFuzzyTerms.insert(batchFuzzyTerms.end(),
                                       std::make_move_iterator(documentTerms.begin()),
                                       std::make_move_iterator(documentTerms.end()));
                applyStoreInlineContentIndex(request, pending.info, rec.documentId,
                                             pending.usePath);
            }
        }
        enqueueStoreFuzzyTerms(std::move(batchFuzzyTerms), "document batch", /*flushNow=*/true);

        recordDocumentStorePhase("store_total", storeTotalStart);

        std::vector<Result<StoreDocumentResponse>> results;
        results.reserve(requests.size());
        for (auto& outcome : outcomes) {
            if (outcome) {
                results.push_back(std::move(*outcome));
            } else {
                results.emplace_back(
                    Error{ErrorCode::InternalError, "document batch produced no result"});
            }
        }
        return results;
    }

    // --- store() side-effect helpers (behavior-preserving extractions) ---

    void applyStoreVersioning(const metadata::DocumentInfo& info, int64_t docId,
                              bool insertedNewDocument = true) {
        const auto canonical = ctx_.metadataRepo->getDocument(docId);
        if (!canonical || !canonical.value() || canonical.value()->filePath != info.filePath) {
            // An alias has its own head/revision; never rewrite the canonical
            // content row's series on behalf of a sibling location. Still clear
            // is_latest on any prior canonical row of info.filePath (whether live
            // or previously retired), so the series has no stale is_latest=true row
            // while its head points to an alias.
            int64_t clearedPriorId = 0;
            if (const auto priorDoc = ctx_.metadataRepo->findDocumentByExactPath(info.filePath);
                priorDoc && priorDoc.value().has_value() && priorDoc.value()->id != docId) {
                const auto priorCanon = ctx_.metadataRepo->getDocument(priorDoc.value()->id);
                if (priorCanon && priorCanon.value() &&
                    priorCanon.value()->filePath == info.filePath) {
                    clearedPriorId = priorDoc.value()->id;
                    (void)ctx_.metadataRepo->setMetadata(clearedPriorId, "is_latest",
                                                         metadata::MetadataValue(false));
                }
            }
            metadata::DocumentQueryOptions seriesOpts;
            seriesOpts.metadataFilters.emplace_back("series_key", info.filePath);
            seriesOpts.currentPathsOnly = false;
            if (auto seriesDocs = ctx_.metadataRepo->queryDocuments(seriesOpts);
                seriesDocs && !seriesDocs.value().empty()) {
                std::vector<int64_t> ids;
                ids.reserve(seriesDocs.value().size());
                for (const auto& d : seriesDocs.value()) {
                    if (d.id != docId && d.id != clearedPriorId) {
                        ids.push_back(d.id);
                    }
                }
                if (!ids.empty()) {
                    if (auto metaMap = ctx_.metadataRepo->getMetadataForDocuments(ids); metaMap) {
                        std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>>
                            staleClears;
                        for (const auto& [candId, kv] : metaMap.value()) {
                            if (const auto it = kv.find("is_latest");
                                it != kv.end() &&
                                (it->second.asBoolean() || it->second.asString() == "true")) {
                                staleClears.emplace_back(candId, "is_latest",
                                                         metadata::MetadataValue(false));
                            }
                        }
                        if (!staleClears.empty()) {
                            (void)ctx_.metadataRepo->setMetadataBatch(staleClears);
                        }
                    }
                }
            }
            return;
        }
        // Legacy content-row path-series versioning (best-effort, synchronous so immediate
        // post-store reads like `yams list <name>` and `--version N` see consistent metadata).
        const auto versioningStart = std::chrono::steady_clock::now();
        try {
            const auto priorDoc = ctx_.metadataRepo->findDocumentByExactPath(info.filePath);
            if (priorDoc && priorDoc.value().has_value()) {
                const auto& prior = priorDoc.value().value();
                if (prior.sha256Hash != info.sha256Hash) {
                    const auto priorCanon = ctx_.metadataRepo->getDocument(prior.id);
                    const bool priorIsCanonical = priorCanon && priorCanon.value() &&
                                                  priorCanon.value()->filePath == info.filePath;
                    metadata::applyPathSeriesVersioning(
                        *ctx_.metadataRepo, info.filePath, docId,
                        priorIsCanonical ? std::optional<metadata::DocumentInfo>(prior)
                                         : std::nullopt,
                        insertedNewDocument);
                }
            } else {
                metadata::applyPathSeriesVersioning(*ctx_.metadataRepo, info.filePath, docId,
                                                    std::nullopt, insertedNewDocument);
            }
        } catch (const std::exception& ex) {
            spdlog::debug("Failed to update versioning metadata for {}: {}", info.filePath,
                          ex.what());
        } catch (...) {
            spdlog::debug("Failed to update versioning metadata for {}", info.filePath);
        }
        recordDocumentStorePhase("versioning", versioningStart);
    }

    void applyStorePathTree(const StoreDocumentRequest& req, const metadata::DocumentInfo& info,
                            int64_t docId) {
        // Update path tree for this document (best-effort, separate txn)
        const auto pathTreeStart = std::chrono::steady_clock::now();
        if (!req.combineMetadataPathTree) {
            try {
                auto treeRes = ctx_.metadataRepo->upsertPathTreeForDocument(
                    info, docId, true /* isNewDocument */, std::span<const float>());
                if (!treeRes) {
                    spdlog::debug("Failed to update path tree for {}: {}", info.filePath,
                                  treeRes.error().message);
                }
            } catch (const std::exception& ex) {
                // Non-fatal: path tree update is opportunistic
                spdlog::debug("Exception updating path tree for {}: {}", info.filePath, ex.what());
            } catch (...) {
                // Non-fatal: path tree update is opportunistic
                spdlog::debug("Unknown exception updating path tree for {}", info.filePath);
            }
        }
        recordDocumentStorePhase("path_tree", pathTreeStart);
    }

    // True when the newest snapshot version recorded for this path already points at this
    // content. Re-ingesting unchanged files used to mint a new path:<snapshot>:<path> node plus
    // path_version and has_version edges on every store, so the graph grew without bound.
    bool pathVersionUnchanged(const metadata::DocumentInfo& info) {
        auto latest = ctx_.kgStore->latestPathVersionBlobKey(info.filePath);
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked in the same expression
        return latest && latest.value() && *latest.value() == "blob:" + info.sha256Hash;
    }

    void linkSnapshotPathVersion(const metadata::DocumentInfo& info, const std::string& snapshotId,
                                 std::int64_t blobNodeId) {
        metadata::PathNodeDescriptor pathDesc;
        pathDesc.snapshotId = snapshotId;
        pathDesc.path = info.filePath;
        pathDesc.isDirectory = false;

        auto pathNodeResult = ctx_.kgStore->ensurePathNode(pathDesc);
        if (!pathNodeResult) {
            spdlog::debug("Failed to ensure KG path node for {}: {}", info.filePath,
                          pathNodeResult.error().message);
            return;
        }
        auto linkResult = ctx_.kgStore->linkPathVersion(pathNodeResult.value(), blobNodeId, 0);
        if (!linkResult) {
            spdlog::debug("Failed to link KG path version for {}: {}", info.filePath,
                          linkResult.error().message);
        }
    }

    void syncStoreKnowledgeGraph(const metadata::DocumentInfo& info, const std::string& snapshotId,
                                 bool knownNewPath = false) {
        // Keep the lightweight corpus graph in sync for single-document stores so
        // embedded/mobile graph queries can resolve the stored document immediately.
        const auto kgSyncStart = std::chrono::steady_clock::now();
        if (ctx_.kgStore) {
            try {
                auto* writeCoord = getWriteCoordinator();
                const bool versionUnchanged = knownNewPath ? false : pathVersionUnchanged(info);
                if (writeCoord) {
                    std::string blobNodeKey = std::string("blob:") + info.sha256Hash;
                    std::string docNodeKey = std::string("doc:") + info.sha256Hash;
                    std::string snapshotPathKey =
                        std::string("path:") + snapshotId + ":" + info.filePath;
                    std::string logicalPathKey = std::string("path:logical:") + info.filePath;

                    metadata::KGNode blobNode;
                    blobNode.nodeKey = blobNodeKey;
                    blobNode.label = std::string(info.sha256Hash).substr(0, 16) + "...";
                    blobNode.type = "blob";

                    metadata::KGNode docNode;
                    docNode.nodeKey = docNodeKey;
                    docNode.label = info.filePath;
                    docNode.type = "document";

                    metadata::KGNode snapshotPathNode;
                    snapshotPathNode.nodeKey = snapshotPathKey;
                    snapshotPathNode.label = info.filePath;
                    snapshotPathNode.type = "path";
                    snapshotPathNode.properties = std::string("{\"snapshot_id\":\"") + snapshotId +
                                                  "\",\"path\":\"" + info.filePath +
                                                  "\",\"is_directory\":false}";

                    metadata::KGNode logicalPathNode;
                    logicalPathNode.nodeKey = logicalPathKey;
                    logicalPathNode.label = info.filePath;
                    logicalPathNode.type = "path";
                    logicalPathNode.properties = std::string("{\"path\":\"") + info.filePath +
                                                 "\",\"is_directory\":false,\"logical\":true}";

                    auto& kc = getKgSyncCoalescer();
                    // Unchanged content at this path keeps its existing version: no new
                    // snapshot path node or version edges.
                    std::vector<metadata::KGNode> nodes;
                    nodes.push_back(std::move(blobNode));
                    nodes.push_back(std::move(docNode));
                    if (!versionUnchanged) {
                        nodes.push_back(std::move(snapshotPathNode));
                    }
                    nodes.push_back(std::move(logicalPathNode));
                    kc.addOp(daemon::UpsertNodesOp{std::move(nodes)}, *writeCoord);

                    if (!versionUnchanged) {
                        daemon::DeferredEdgeOp pathVerEdge;
                        pathVerEdge.srcNodeKey = logicalPathKey;
                        pathVerEdge.dstNodeKey = snapshotPathKey;
                        pathVerEdge.relation = "path_version";

                        daemon::DeferredEdgeOp hasVerEdge;
                        hasVerEdge.srcNodeKey = snapshotPathKey;
                        hasVerEdge.dstNodeKey = blobNodeKey;
                        hasVerEdge.relation = "has_version";
                        hasVerEdge.properties = "{\"diff_id\":0}";

                        kc.addOp(daemon::AddDeferredEdgesOp{{std::move(pathVerEdge),
                                                             std::move(hasVerEdge)}},
                                 *writeCoord);
                    }
                } else {
                    auto blobNodeResult = ctx_.kgStore->ensureBlobNode(info.sha256Hash);
                    if (!blobNodeResult) {
                        spdlog::debug("Failed to ensure KG blob node for {}: {}",
                                      info.sha256Hash.substr(0, 8), blobNodeResult.error().message);
                    } else {
                        metadata::KGNode docNode;
                        docNode.nodeKey = "doc:" + info.sha256Hash;
                        docNode.label = info.filePath;
                        docNode.type = "document";
                        auto docNodeIds = ctx_.kgStore->upsertNodes({std::move(docNode)});
                        if (!docNodeIds) {
                            spdlog::debug("Failed to upsert KG doc node for {}: {}",
                                          info.sha256Hash.substr(0, 8), docNodeIds.error().message);
                        }

                        // Unchanged content at this path keeps its existing version.
                        if (!versionUnchanged) {
                            linkSnapshotPathVersion(info, snapshotId, blobNodeResult.value());
                        }
                    }
                }
            } catch (const std::exception& ex) {
                spdlog::warn("Exception syncing KG for {}: {}", info.filePath, ex.what());
            }
        }
        recordDocumentStorePhase("kg_sync", kgSyncStart);
    }

    void syncStoreKnowledgeGraphBatch(
        const std::vector<std::pair<const metadata::DocumentInfo*, std::string>>& items) {
        if (!ctx_.kgStore || items.empty()) {
            return;
        }
        const auto kgSyncStart = std::chrono::steady_clock::now();
        auto* writeCoord = getWriteCoordinator();
        if (!writeCoord) {
            for (const auto& [infoPtr, snapshotId] : items) {
                if (infoPtr) {
                    syncStoreKnowledgeGraph(*infoPtr, snapshotId);
                }
            }
            return;
        }

        try {
            std::vector<metadata::KGNode> allNodes;
            allNodes.reserve(items.size() * 4);
            std::vector<daemon::DeferredEdgeOp> allEdges;
            allEdges.reserve(items.size() * 2);

            for (const auto& [infoPtr, snapshotId] : items) {
                if (!infoPtr) {
                    continue;
                }
                const auto& info = *infoPtr;
                const bool versionUnchanged = pathVersionUnchanged(info);

                std::string blobNodeKey = std::string("blob:") + info.sha256Hash;
                std::string docNodeKey = std::string("doc:") + info.sha256Hash;
                std::string snapshotPathKey =
                    std::string("path:") + snapshotId + ":" + info.filePath;
                std::string logicalPathKey = std::string("path:logical:") + info.filePath;

                metadata::KGNode blobNode;
                blobNode.nodeKey = blobNodeKey;
                blobNode.label = std::string(info.sha256Hash).substr(0, 16) + "...";
                blobNode.type = "blob";
                allNodes.push_back(std::move(blobNode));

                metadata::KGNode docNode;
                docNode.nodeKey = docNodeKey;
                docNode.label = info.filePath;
                docNode.type = "document";
                allNodes.push_back(std::move(docNode));

                if (!versionUnchanged) {
                    metadata::KGNode snapshotPathNode;
                    snapshotPathNode.nodeKey = snapshotPathKey;
                    snapshotPathNode.label = info.filePath;
                    snapshotPathNode.type = "path";
                    snapshotPathNode.properties = std::string("{\"snapshot_id\":\"") + snapshotId +
                                                  "\",\"path\":\"" + info.filePath +
                                                  "\",\"is_directory\":false}";
                    allNodes.push_back(std::move(snapshotPathNode));
                }

                metadata::KGNode logicalPathNode;
                logicalPathNode.nodeKey = logicalPathKey;
                logicalPathNode.label = info.filePath;
                logicalPathNode.type = "path";
                logicalPathNode.properties = std::string("{\"path\":\"") + info.filePath +
                                             "\",\"is_directory\":false,\"logical\":true}";
                allNodes.push_back(std::move(logicalPathNode));

                if (!versionUnchanged) {
                    daemon::DeferredEdgeOp pathVerEdge;
                    pathVerEdge.srcNodeKey = logicalPathKey;
                    pathVerEdge.dstNodeKey = snapshotPathKey;
                    pathVerEdge.relation = "path_version";
                    allEdges.push_back(std::move(pathVerEdge));

                    daemon::DeferredEdgeOp hasVerEdge;
                    hasVerEdge.srcNodeKey = snapshotPathKey;
                    hasVerEdge.dstNodeKey = blobNodeKey;
                    hasVerEdge.relation = "has_version";
                    hasVerEdge.properties = "{\"diff_id\":0}";
                    allEdges.push_back(std::move(hasVerEdge));
                }
            }

            if (!allNodes.empty() || !allEdges.empty()) {
                auto batch = std::make_unique<daemon::WriteBatch>();
                batch->source = "doc_svc/kg_sync";
                if (!allNodes.empty()) {
                    batch->ops.emplace_back(daemon::UpsertNodesOp{std::move(allNodes)});
                }
                if (!allEdges.empty()) {
                    batch->ops.emplace_back(daemon::AddDeferredEdgesOp{std::move(allEdges)});
                }
                if (!writeCoord->tryEnqueue(batch)) {
                    for (const auto& [infoPtr, snapshotId] : items) {
                        if (infoPtr) {
                            syncStoreKnowledgeGraph(*infoPtr, snapshotId);
                        }
                    }
                    return;
                }
            }
        } catch (const std::exception& ex) {
            spdlog::warn("Exception batch-syncing KG ({} docs): {}", items.size(), ex.what());
        }
        recordDocumentStorePhase("kg_sync", kgSyncStart);
    }

    daemon::WriteCoordinator* getWriteCoordinator() const {
        return ctx_.writeCoordinatorProvider ? ctx_.writeCoordinatorProvider() : nullptr;
    }

    void enqueueStoreFuzzyTerms(const metadata::DocumentInfo& info) {
        enqueueStoreFuzzyTerms(collectDocumentTermsForFuzzySearch(info), info.filePath);
    }

    void enqueueStoreFuzzyTerms(std::vector<std::string> terms, std::string_view context,
                                bool flushNow = false) {
        // Index document terms for fuzzy search through the centralized writer lane
        // (best-effort; lookup remains read-only).
        const auto fuzzyStart = std::chrono::steady_clock::now();
        try {
            enqueueTermsForFuzzySearch(getWriteCoordinator(), std::move(terms), flushNow);
        } catch (const std::exception& ex) {
            spdlog::debug("Failed to enqueue SymSpell terms for {}: {}", context, ex.what());
        }
        recordDocumentStorePhase("fuzzy_enqueue", fuzzyStart);
    }

    static std::optional<metadata::BatchContentEntry>
    prepareStoreInlineContent(const StoreDocumentRequest& req, const metadata::DocumentInfo& info,
                              const std::string& usePath) {
        if (req.skipInlineContentIndexing || !isTextMime(info.mimeType)) {
            return std::nullopt;
        }
        std::string extractedText;
        std::string extractionMethod;
        if (!req.content.empty()) {
            extractedText = req.content;
            extractionMethod = "inline_store_sync";
        } else {
            std::ifstream ifs(usePath, std::ios::binary);
            if (!ifs.good()) {
                return std::nullopt;
            }
            std::ostringstream oss;
            oss << ifs.rdbuf();
            extractedText = oss.str();
            extractionMethod = "text_store_sync";
        }
        if (extractedText.empty()) {
            return std::nullopt;
        }
        metadata::BatchContentEntry entry;
        entry.title = info.fileName;
        entry.contentText = std::move(extractedText);
        entry.mimeType = info.mimeType;
        entry.extractionMethod = std::move(extractionMethod);
        return entry;
    }

    void applyStoreInlineContentIndex(const StoreDocumentRequest& req,
                                      const metadata::DocumentInfo& info, int64_t docId,
                                      const std::string& usePath) {
        // Synchronously persist extracted text for direct text adds so sync callers can
        // search immediately without waiting for post-ingest indexing.
        const auto inlineContentStart = std::chrono::steady_clock::now();
        if (!req.skipInlineContentIndexing && isTextMime(info.mimeType)) {
            std::string extractedText;
            std::string extractionMethod;
            bool readOk = true;
            if (!req.content.empty()) {
                extractedText = req.content;
                extractionMethod = "inline_store_sync";
            } else {
                std::ifstream ifs(usePath, std::ios::binary);
                if (ifs.good()) {
                    std::ostringstream oss;
                    oss << ifs.rdbuf();
                    extractedText = oss.str();
                    extractionMethod = "text_store_sync";
                } else {
                    readOk = false;
                }
            }
            bool indexedOk = readOk;
            if (readOk && !extractedText.empty()) {
                auto persistRes = ingest::persist_content_and_index(
                    *ctx_.metadataRepo, docId, info.fileName, extractedText, info.mimeType,
                    extractionMethod);
                if (!persistRes) {
                    indexedOk = false;
                    spdlog::warn("Inline FTS5 indexing failed for doc {} ({}): {}; downgrading to "
                                 "Pending",
                                 docId, info.fileName, persistRes.error().message);
                }
            }
            if (!indexedOk && ctx_.metadataRepo) {
                (void)ctx_.metadataRepo->updateDocumentExtractionStatus(
                    docId, false, metadata::ExtractionStatus::Pending, "inline_index_failed");
            }
        }
        recordDocumentStorePhase("inline_content_index", inlineContentStart);
    }

    // Normalize common prefixed hash forms like "sha256:<hex>"
    static std::string normalizeHashInput(const std::string& in) {
        if (in.size() > 7) {
            // Accept case-insensitive prefix
            auto lower = in;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            const std::string prefix = "sha256:";
            if (lower.rfind(prefix, 0) == 0) {
                return in.substr(prefix.size());
            }
        }
        return in;
    }

    // Retrieve by hash or name (+ optional outputPath) with optional content and simple graph
    Result<RetrieveDocumentResponse> retrieve(const RetrieveDocumentRequest& req) override {
        YAMS_ZONE_SCOPED_N("document_service::retrieve");
        if (!ctx_.store) {
            return Error{ErrorCode::NotInitialized, "Content store not available"};
        }
        if (req.hash.empty() && req.name.empty()) {
            return Error{ErrorCode::InvalidArgument, "Either hash or name is required"};
        }

        metadata::MetadataOpScope metadataScope("client_get");

        RetrieveDocumentResponse resp;
        resp.graphEnabled = false;

        // Explicit hash arguments accept six-character prefixes; bare query tokens do not.
        if (!req.hash.empty()) {
            std::string normalized = normalizeHashInput(req.hash);
            if (!yams::common::looksLikePartialHashArgument(normalized)) {
                return Error{ErrorCode::NotFound,
                             "Document not found for hash: '" + req.hash + "'"};
            }
        }

        // If name is provided but no hash, resolve name to hash first
        std::string resolvedHash = normalizeHashInput(req.hash);
        if (!req.name.empty() && req.hash.empty()) {
            if (req.version > 0) {
                if (!ctx_.metadataRepo) {
                    return Error{ErrorCode::NotInitialized,
                                 "Metadata repository not available for version resolution"};
                }
                auto resolveResult = metadata::resolveDocumentVersionHash(
                    *ctx_.metadataRepo, req.name, static_cast<int64_t>(req.version));
                if (!resolveResult) {
                    return resolveResult.error();
                }
                resolvedHash = normalizeHashInput(resolveResult.value());
            } else {
                auto resolveResult = resolveNameToHash(req.name, req.oldest);
                if (!resolveResult) {
                    return Error{ErrorCode::NotFound, "Document not found with name: " + req.name};
                }
                resolvedHash = resolveResult.value();
                resolvedHash = normalizeHashInput(resolvedHash);
            }
        }

        // Resolve hash (handle partial hashes)
        if (!resolvedHash.empty() && resolvedHash.size() != 64 &&
            yams::common::looksLikePartialHashArgument(resolvedHash)) {
            if (!ctx_.metadataRepo) {
                return Error{ErrorCode::NotInitialized,
                             "Metadata repository not available for partial hash resolution"};
            }

            auto matchResult = ctx_.metadataRepo->findDocumentsByHashPrefix(resolvedHash, 100);
            if (!matchResult) {
                return Error{ErrorCode::InternalError,
                             "Failed to resolve partial hash: " + matchResult.error().message};
            }

            std::vector<std::string> matches;
            for (const auto& d : matchResult.value()) {
                matches.push_back(d.sha256Hash);
            }

            if (matches.empty()) {
                return Error{ErrorCode::NotFound,
                             "No documents found matching hash prefix: " + resolvedHash};
            }
            if (matches.size() > 1) {
                return Error{ErrorCode::InvalidOperation,
                             "Ambiguous hash prefix: " + std::to_string(matches.size()) +
                                 " matches for '" + resolvedHash + "'"};
            }
            resolvedHash = matches[0];
        }

        std::optional<metadata::DocumentInfo> foundDoc;
        if (ctx_.metadataRepo) {
            auto docResult = ctx_.metadataRepo->getDocumentByHash(resolvedHash);
            if (!docResult) {
                return docResult.error();
            }
            if (docResult.value()) {
                foundDoc = docResult.value();
            }
            if (!foundDoc) {
                return Error{ErrorCode::NotFound, "Document not found"};
            }
        }

        RetrievedDocument doc;
        doc.hash = resolvedHash;

        if (foundDoc) {
            doc.path = foundDoc->filePath;
            doc.name = foundDoc->fileName;
            doc.fileName = foundDoc->fileName;
            doc.size = foundDoc->fileSize > 0 ? static_cast<uint64_t>(foundDoc->fileSize) : 0;
            doc.mimeType = foundDoc->mimeType;
            doc.fileType = utils::classifyFileType(foundDoc->mimeType, foundDoc->fileExtension);
            doc.created = toEpochSeconds(foundDoc->createdTime);
            doc.modified = toEpochSeconds(foundDoc->modifiedTime);
            doc.indexed = toEpochSeconds(foundDoc->indexedTime);
            auto metadata = ctx_.metadataRepo->getAllMetadata(foundDoc->id);
            if (!metadata) {
                return metadata.error();
            }
            for (const auto& [key, value] : metadata.value()) {
                doc.metadata.emplace(key, value.asString());
            }
            doc.tags = extractTags(metadata.value());
        } else {
            // Fallback: path unknown; mime default
            doc.path = req.outputPath.empty() ? resolvedHash : req.outputPath;
            doc.name.clear();
            doc.size = 0;
            doc.mimeType = "application/octet-stream";
        }

        if (ctx_.metadataRepo && !doc.path.empty()) {
            auto nodeRes = ctx_.metadataRepo->findPathTreeNodeByFullPath(doc.path);
            if (!nodeRes) {
                spdlog::warn("DocumentService: path tree lookup failed for {}: {}", doc.path,
                             nodeRes.error().message);
            } else if (nodeRes.value()) {
                const auto& node = *nodeRes.value();
                if (node.centroidWeight > 0) {
                    std::uint32_t weight = 0;
                    if (core::narrowOverflow(node.centroidWeight, weight)) {
                        weight = std::numeric_limits<std::uint32_t>::max();
                    }
                    doc.centroidWeight = weight;
                }
                if (!node.centroid.empty()) {
                    if (node.centroid.size() >= std::numeric_limits<std::uint32_t>::max()) {
                        doc.centroidDims = std::numeric_limits<std::uint32_t>::max();
                    } else {
                        doc.centroidDims = static_cast<std::uint32_t>(node.centroid.size());
                    }
                    const std::size_t previewCount =
                        std::min<std::size_t>(node.centroid.size(), kCentroidPreviewLimit);
                    doc.centroidPreview.reserve(previewCount);
                    for (std::size_t index = 0; index < previewCount; ++index) {
                        doc.centroidPreview.push_back(node.centroid[index]);
                    }
                    std::ostringstream oss;
                    oss.setf(std::ios::fixed);
                    oss << std::setprecision(4);
                    for (std::size_t i = 0; i < previewCount; ++i) {
                        if (i != 0)
                            oss << ' ';
                        oss << doc.centroidPreview[i];
                    }
                    if (node.centroid.size() > previewCount) {
                        oss << " ... (dims=" << node.centroid.size() << ")";
                    }
                    doc.metadata.emplace("yams.centroid.preview", oss.str());
                }
                doc.metadata.emplace("yams.centroid.weight", std::to_string(node.centroidWeight));
                doc.metadata.emplace("yams.centroid.dims", std::to_string(node.centroid.size()));
            }
        }

        // If outputPath provided, retrieve to file
        if (!req.outputPath.empty()) {
            auto r = ctx_.store->retrieve(resolvedHash, req.outputPath);
            if (!r) {
                return Error{ErrorCode::InternalError, "Retrieve failed: " + r.error().message};
            }
            // update doc.path/size best-effort
            std::error_code ec;
            if (std::filesystem::exists(req.outputPath, ec)) {
                doc.path = req.outputPath;
                doc.size = static_cast<uint64_t>(std::filesystem::file_size(req.outputPath, ec));
            }
        }

        if (req.outputPath.empty() && !req.includeContent) {
            auto existsResult = ctx_.store->exists(resolvedHash);
            if (!existsResult) {
                return existsResult.error();
            }
            if (!existsResult.value()) {
                return Error{ErrorCode::NotFound, "Document not found"};
            }
        }

        resetCompressionMetadata(doc);
        if (doc.size > 0) {
            doc.uncompressedSize = doc.size;
        }

        // Retrieve actual content from CAS (compressed storage) - the source of truth
        if (req.includeContent) {
            if (req.acceptCompressed) {
                bool handled = false;
                if (auto rawResult = ctx_.store->retrieveRaw(resolvedHash); rawResult) {
                    auto raw = std::move(rawResult.value());
                    std::optional<compression::CompressionHeader> header = raw.header;
                    if (!header && raw.data.size() >= compression::CompressionHeader::SIZE) {
                        if (auto parsed = compression::CompressionHeader::parse(
                                std::span<const std::byte>(raw.data.data(), raw.data.size()));
                            parsed) {
                            header = parsed.value();
                        }
                    }

                    if (header) {
                        const auto& hdr = *header;
                        const bool exactFrameSize =
                            hdr.compressedSize <= std::numeric_limits<std::size_t>::max() -
                                                      compression::CompressionHeader::SIZE &&
                            compression::CompressionHeader::SIZE +
                                    static_cast<std::size_t>(hdr.compressedSize) ==
                                raw.data.size();
                        const bool isPassthroughZstd =
                            hdr.validate() && hdr.flags == 0 &&
                            static_cast<compression::CompressionAlgorithm>(hdr.algorithm) ==
                                compression::CompressionAlgorithm::Zstandard &&
                            exactFrameSize;
                        if (isPassthroughZstd) {
                            doc.content.emplace(reinterpret_cast<const char*>(raw.data.data()),
                                                raw.data.size());
                            applyCompressionMetadata(doc, hdr);
                            handled = true;
                        }
                    } else {
                        // Direct single-chunk uncompressed object: encode once without re-reading.
                        auto payloadResult = makeCompressedPayload(
                            std::span<const std::byte>(raw.data.data(), raw.data.size()));
                        if (!payloadResult) {
                            return payloadResult.error();
                        }
                        auto payload = std::move(payloadResult.value());
                        doc.content.emplace(std::move(payload.blob));
                        applyCompressionMetadata(doc, payload.header);
                        handled = true;
                    }
                }

                if (!handled) {
                    auto bytesResult = ctx_.store->retrieveBytes(resolvedHash);
                    if (!bytesResult) {
                        if (doc.size == 0) {
                            doc.content.emplace();
                            markUncompressed(doc, 0);
                        } else {
                            return Error{bytesResult.error().code, "Document content not found"};
                        }
                    } else {
                        auto data = std::move(bytesResult.value());
                        auto payloadResult = makeCompressedPayload(
                            std::span<const std::byte>(data.data(), data.size()));
                        if (!payloadResult) {
                            return payloadResult.error();
                        }
                        auto payload = std::move(payloadResult.value());
                        doc.content.emplace(std::move(payload.blob));
                        applyCompressionMetadata(doc, payload.header);
                    }
                }
            } else {
                bool servedFromCache = false;
                if (ctx_.verifiedBlobCache) {
                    if (auto cached = ctx_.verifiedBlobCache->getEntry(resolvedHash)) {
                        doc.content.emplace(reinterpret_cast<const char*>(cached->data->data()),
                                            cached->data->size());
                        markUncompressed(doc, static_cast<uint64_t>(cached->data->size()));
                        servedFromCache = true;
                    }
                }
                if (!servedFromCache) {
                    auto bytesResult = ctx_.store->retrieveBytes(resolvedHash);
                    if (!bytesResult) {
                        if (doc.size == 0) {
                            doc.content.emplace();
                            markUncompressed(doc, 0);
                        } else {
                            return Error{bytesResult.error().code, "Document content not found"};
                        }
                    } else {
                        auto data = std::move(bytesResult.value());
                        doc.content.emplace(reinterpret_cast<const char*>(data.data()),
                                            data.size());
                        markUncompressed(doc, static_cast<uint64_t>(data.size()));
                        if (ctx_.verifiedBlobCache &&
                            data.size() <= ctx_.verifiedBlobCache->maxEntryBytes()) {
                            ctx_.verifiedBlobCache->put(
                                resolvedHash,
                                std::make_shared<const std::vector<std::byte>>(std::move(data)));
                        }
                    }
                }
            }
        }

        // Optionally attach extracted text as metadata (from DB, for search/grep context)
        if (req.extract && ctx_.metadataRepo && foundDoc) {
            auto contentResult = ctx_.metadataRepo->getContent(foundDoc->id);
            if (contentResult && contentResult.value().has_value()) {
                const auto& content = contentResult.value().value();
                if (!content.contentText.empty()) {
                    doc.extractedText = content.contentText;
                }
            }
        }
        resp.document = doc;

        // Build knowledge graph relationships via GraphQueryService
        if (req.graph && foundDoc) {
            std::unordered_set<std::string> seenHashes;
            seenHashes.insert(foundDoc->sha256Hash);

            int maxDepth = std::clamp(req.depth, 1, 5);
            // Without a limit: up to 100 graph nodes and 20 same-directory documents.
            constexpr std::size_t kDefaultGraphNodeLimit = 100;
            constexpr std::size_t kDefaultSameDirectoryLimit = 20;
            const std::size_t relatedLimit =
                req.graphLimit > 0 ? req.graphLimit : std::numeric_limits<std::size_t>::max();
            auto relatedFull = [&] { return resp.related.size() >= relatedLimit; };

            if (ctx_.graphQueryService) {
                GraphQueryRequest graphReq;
                graphReq.documentHash = foundDoc->sha256Hash;
                // Start from the document node, as `yams graph --node-key doc:<hash>` does:
                // document-to-document edges hang off it, not off the blob node.
                if (ctx_.kgStore) {
                    auto docNode = ctx_.kgStore->getNodeByKey("doc:" + foundDoc->sha256Hash);
                    if (docNode && docNode.value().has_value()) {
                        graphReq.nodeId = docNode.value()->id;
                    }
                }
                graphReq.maxDepth = maxDepth;
                // Path and blob nodes count toward the node limit, so never ask for fewer
                // nodes than the default; the related list is capped below.
                graphReq.limit = std::max(kDefaultGraphNodeLimit, req.graphLimit);
                graphReq.maxResults = std::max(graphReq.maxResults, graphReq.limit);
                graphReq.maxResultsPerDepth = std::max(graphReq.maxResultsPerDepth, graphReq.limit);
                graphReq.hydrateFully = true;
                // Traverse all outgoing relations so custom typed document-to-document edges
                // (e.g. supports, contradicts, supersedes) surface alongside built-in relations.
                // Non-document nodes (tags, paths, entities) lack documentHash and are skipped
                // below; self-blobs share foundDoc->sha256Hash and are filtered by seenHashes.

                auto graphResult = ctx_.graphQueryService->query(graphReq);
                if (graphResult && !graphResult.value().allConnectedNodes.empty()) {
                    for (const auto& connNode : graphResult.value().allConnectedNodes) {
                        if (relatedFull()) {
                            break;
                        }
                        if (!connNode.nodeMetadata.documentHash.has_value() ||
                            seenHashes.count(connNode.nodeMetadata.documentHash.value()) > 0) {
                            continue;
                        }

                        auto docRes = ctx_.metadataRepo->getDocumentByHash(
                            connNode.nodeMetadata.documentHash.value());
                        if (docRes && docRes.value()) {
                            const auto& doc = docRes.value().value();
                            RelatedDocument rd;
                            rd.hash = doc.sha256Hash;
                            rd.path = doc.filePath;
                            rd.name = doc.fileName;
                            rd.distance = connNode.distance;

                            if (!connNode.connectingEdges.empty()) {
                                const auto& edge = connNode.connectingEdges.front();
                                if (edge.relation == "has_version" ||
                                    edge.relation == "same_content") {
                                    rd.relationship = "same_content";
                                } else if (edge.relation == "renamed_from" ||
                                           edge.relation == "renamed_to") {
                                    rd.relationship = "renamed";
                                } else {
                                    rd.relationship = edge.relation;
                                }
                            } else {
                                rd.relationship = "related";
                            }

                            resp.related.push_back(std::move(rd));
                            seenHashes.insert(doc.sha256Hash);
                        }
                    }
                }

                if (maxDepth >= 1 && ctx_.kgStore) {
                    auto historyRes = ctx_.kgStore->fetchPathHistory(foundDoc->filePath, 100);
                    if (historyRes) {
                        for (const auto& record : historyRes.value()) {
                            if (relatedFull()) {
                                break;
                            }
                            if (record.path != foundDoc->filePath &&
                                seenHashes.count(record.blobHash) == 0) {
                                auto docRes = ctx_.metadataRepo->getDocumentByHash(record.blobHash);
                                if (docRes && docRes.value()) {
                                    const auto& doc = docRes.value().value();
                                    RelatedDocument rd;
                                    rd.hash = doc.sha256Hash;
                                    rd.path = doc.filePath;
                                    rd.name = doc.fileName;
                                    rd.relationship = record.changeType.value_or("renamed");
                                    rd.distance = 1;
                                    resp.related.push_back(std::move(rd));
                                    seenHashes.insert(doc.sha256Hash);
                                }
                            }
                        }
                    }
                }
            }

            if (resp.related.empty() && ctx_.metadataRepo) {
                std::filesystem::path baseDir =
                    std::filesystem::path(foundDoc->filePath).parent_path();
                // Query only documents in the same directory using path prefix
                std::string dirPattern = baseDir.string() + "/%";
                const std::size_t sameDirectoryLimit =
                    req.graphLimit > 0 ? req.graphLimit : kDefaultSameDirectoryLimit;
                auto docsRes = metadata::queryDocumentsByPattern(
                    *ctx_.metadataRepo, dirPattern,
                    static_cast<int>(std::min<std::size_t>(sameDirectoryLimit + 1,
                                                           std::numeric_limits<int>::max())));
                if (docsRes) {
                    std::size_t count = 0;
                    for (const auto& other : docsRes.value()) {
                        if (other.sha256Hash == foundDoc->sha256Hash)
                            continue;
                        if (seenHashes.count(other.sha256Hash) == 0 && count < sameDirectoryLimit) {
                            RelatedDocument rd;
                            rd.hash = other.sha256Hash;
                            rd.path = other.filePath;
                            rd.name = other.fileName;
                            rd.relationship = "same_directory";
                            rd.distance = 1;
                            resp.related.push_back(std::move(rd));
                            seenHashes.insert(other.sha256Hash);
                            count++;
                        }
                    }
                }
            }
            resp.graphEnabled = !resp.related.empty();
        }

        return resp;
    }

    // Cat: by hash or by name -> content + size
    Result<CatDocumentResponse> cat(const CatDocumentRequest& req) override {
        if (!ctx_.store) {
            return Error{ErrorCode::NotInitialized, "Content store not available"};
        }

        metadata::MetadataOpScope metadataScope("client_cat");

        std::string hash;
        std::string name = req.name;

        if (!req.hash.empty()) {
            hash = normalizeHashInput(req.hash);
        } else if (!req.name.empty()) {
            auto h = resolveNameToHash(req.name);
            if (!h)
                return Error{h.error().code, h.error().message};
            hash = normalizeHashInput(h.value());
        } else {
            return Error{ErrorCode::InvalidArgument, "Provide 'hash' or 'name'"};
        }

        // If an extraction query is present, route through the format handler registry
        if (req.extractionQuery.has_value()) {
            // Retrieve raw bytes
            std::vector<std::byte> contentBytes;
            {
                auto rb = ctx_.store->retrieveBytes(hash);
                if (!rb) {
                    return Error{ErrorCode::InternalError,
                                 "Failed to retrieve content bytes: " + rb.error().message};
                }
                contentBytes = std::move(rb.value());
            }

            // Determine mime and extension (best-effort)
            std::string mime;
            std::string ext;
            if (ctx_.metadataRepo) {
                const auto docRes = ctx_.metadataRepo->getDocumentByHash(hash);
                if (docRes && docRes.value().has_value()) {
                    mime = docRes.value()->mimeType;
                    ext = docRes.value()->fileExtension;
                }
            }
            if (ext.empty() && !name.empty()) {
                ext = std::filesystem::path(name).extension().string();
            }

            // Build handler registry with basic text handler for Phase 1
            yams::extraction::format::HandlerRegistry registry;
            yams::extraction::format::registerTextBasicHandler(registry);

            // Map services::ExtractionQuery -> format::ExtractionQuery
            const auto& q = *req.extractionQuery;
            yams::extraction::format::ExtractionQuery fq;
            auto toLower = [](std::string s) {
                std::transform(s.begin(), s.end(), s.begin(),
                               [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
                return s;
            };
            const std::string scope = toLower(q.scope);
            if (scope == "range") {
                fq.scope = yams::extraction::format::Scope::Range;
            } else if (scope == "section") {
                fq.scope = yams::extraction::format::Scope::Section;
            } else if (scope == "selector") {
                fq.scope = yams::extraction::format::Scope::Selector;
            } else {
                fq.scope = yams::extraction::format::Scope::All;
            }
            fq.range = q.range;
            fq.sectionPath = q.sectionPath;
            fq.selector = q.selector;
            fq.search = q.search;
            fq.maxMatches = q.maxMatches;
            fq.includeBBoxes = q.includeBBoxes;
            fq.format = q.format;
            fq.formatOptions = q.formatOptions;

            auto span = std::span<const std::byte>(contentBytes.data(), contentBytes.size());
            auto er = registry.extract(mime, ext, span, fq); // best handler based on mime/ext
            if (!er) {
                return Error{er.error().code, "Extraction failed: " + er.error().message};
            }

            const auto& r = er.value();
            CatDocumentResponse out;
            out.hash = hash;
            out.name = name;

            // Prefer JSON when requested, otherwise text
            if (fq.format == "json" && r.json.has_value()) {
                out.content = *r.json;
            } else if (r.text.has_value()) {
                out.content = *r.text;
            } else {
                // Fallback: raw bytes to string
                out.content.assign(reinterpret_cast<const char*>(contentBytes.data()),
                                   reinterpret_cast<const char*>(contentBytes.data()) +
                                       contentBytes.size());
            }
            out.size = out.content.size();
            return out;
        }

        // Tiered retrieval: hot (metadata text) vs cold (CAS reconstruct)
        // Mode: YAMS_RETRIEVAL_MODE = hot_only|cold_only|auto (default: auto)
        HotColdMode mode = getRetrievalMode();

        // Honor per-document force_cold tag/metadata
        bool forceCold = false;
        std::optional<yams::metadata::DocumentInfo> targetDoc;
        if (ctx_.metadataRepo) {
            // PERFORMANCE: Use direct hash lookup instead of scanning all documents
            const auto docRes = ctx_.metadataRepo->getDocumentByHash(hash);
            if (docRes && docRes.value().has_value()) {
                targetDoc = docRes.value();
            }
            if (targetDoc) {
                auto md = ctx_.metadataRepo->getAllMetadata(targetDoc->id);
                if (md) {
                    auto& all = md.value();
                    auto it = all.find("force_cold");
                    if (it != all.end()) {
                        auto v = it->second.asString();
                        std::string lv = v;
                        std::transform(lv.begin(), lv.end(), lv.begin(), ::tolower);
                        forceCold = (lv == "1" || lv == "true" || lv == "yes");
                    }
                    if (!forceCold && all.find("tag:force_cold") != all.end())
                        forceCold = true;
                }
            }
        }

        if (mode == HotColdMode::HotOnly && !forceCold && ctx_.metadataRepo && targetDoc) {
            const auto c = ctx_.metadataRepo->getContent(targetDoc->id);
            if (c && c.value().has_value()) {
                CatDocumentResponse out;
                out.hash = hash;
                out.name = name;
                out.content = c.value()->contentText;
                out.size = out.content.size();
                return out;
            }
            // if no hot content available, fall through to cold path only when in Auto mode
            if (mode == HotColdMode::HotOnly) {
                return Error{ErrorCode::NotFound, "Hot content not available for document"};
            }
        }

        // Auto: prefer hot content when available; otherwise cold
        if (mode == HotColdMode::Auto && !forceCold && ctx_.metadataRepo && targetDoc) {
            const auto c = ctx_.metadataRepo->getContent(targetDoc->id);
            if (c && c.value().has_value() && !c.value()->contentText.empty()) {
                CatDocumentResponse out;
                out.hash = hash;
                out.name = name;
                out.content = c.value()->contentText;
                out.size = out.content.size();
                return out;
            }
        }

        // Default path (backward compatible): raw content stream
        std::ostringstream oss;
        auto rs = ctx_.store->retrieveStream(hash, oss, nullptr);
        if (!rs) {
            return Error{ErrorCode::InternalError,
                         "Failed to retrieve content: " + rs.error().message};
        }

        CatDocumentResponse out;
        out.hash = hash;
        out.name = name;
        out.content = oss.str();
        out.size = out.content.size();
        return out;
    }

    // List with filters and sorting (minimal parity: pattern, extension, type, tags (presence),
    // recent, sort_by name)
    Result<ListDocumentsResponse> list(const ListDocumentsRequest& req) override {
        YAMS_ZONE_SCOPED_N("document_service::list");
        if (!ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
        }

        metadata::MetadataOpScope metadataScope("client_list");

        // Shutdown cancellation: checked between the query and every hydration step so a list
        // over a large corpus releases its worker instead of holding the shutdown join.
        const auto listCanceled = [this]() { return hostCancellationRequested(ctx_); };
        const auto canceledError = []() {
            return Error{ErrorCode::OperationCancelled, "List request canceled: shutting down"};
        };
        if (listCanceled()) {
            return canceledError();
        }

        std::vector<metadata::DocumentInfo> docs;
        bool usedQuery = false;
        std::size_t totalFoundApprox = 0;

        metadata::DocumentQueryOptions queryOpts;
        queryOpts.usePathLocations = true;
        queryOpts.currentPathsOnly = req.latestPerName;
        queryOpts.limit = req.limit > 0 ? req.limit : 0;
        if (req.recent && *req.recent > 0)
            queryOpts.limit =
                queryOpts.limit > 0 ? std::min(queryOpts.limit, *req.recent) : *req.recent;
        queryOpts.offset = std::max(0, req.offset);
        // Time filters arrive as text (ISO 8601, "7d", "yesterday"). They were carried in the
        // request and never applied, so `list --since 1h` returned everything. A value that
        // cannot be read is an error: an unfiltered list would look like a valid answer.
        {
            const auto bound = [](const std::string& text, std::string_view name,
                                  std::optional<int64_t>& out) -> Result<void> {
                if (text.empty()) {
                    return {};
                }
                // The same parser search uses for its time filters.
                auto parsed = utils::parseTimeExpression(text);
                if (!parsed) {
                    return Error{ErrorCode::InvalidArgument,
                                 "Invalid time for " + std::string(name) + ": '" + text + "' (" +
                                     parsed.error().message + ")"};
                }
                out = parsed.value();
                return {};
            };
            for (const auto& [text, name, out] :
                 {std::tuple<const std::string&, std::string_view, std::optional<int64_t>&>{
                      req.createdAfter, "created-after", queryOpts.createdAfter},
                  {req.createdBefore, "created-before", queryOpts.createdBefore},
                  {req.modifiedAfter, "modified-after", queryOpts.modifiedAfter},
                  {req.modifiedBefore, "modified-before", queryOpts.modifiedBefore},
                  {req.indexedAfter, "indexed-after", queryOpts.indexedAfter},
                  {req.indexedBefore, "indexed-before", queryOpts.indexedBefore},
                  {req.since, "since", queryOpts.changedSince}}) {
                if (auto applied = bound(text, name, out); !applied) {
                    return applied.error();
                }
            }
            if (req.changes && !queryOpts.changedSince.has_value()) {
                const std::string window = req.changeWindow.empty() ? "24h" : req.changeWindow;
                if (auto applied = bound(window, "change-window", queryOpts.changedSince);
                    !applied) {
                    return applied.error();
                }
            }
        }
        queryOpts.pathsOnly = req.pathsOnly;

        if (auto normExts = normalizeListExtensions(req.extension); !normExts.empty()) {
            if (normExts.size() == 1) {
                queryOpts.extension = normExts.front();
            } else {
                queryOpts.extensions = std::move(normExts);
                queryOpts.extensionsCaseInsensitive = true;
            }
        }

        if (!req.mime.empty())
            queryOpts.mimeType = req.mime;

        if (req.text || req.type == "text") {
            queryOpts.textOnly = true;
        } else if (req.binary || req.type == "binary") {
            queryOpts.binaryOnly = true;
        }

        if (!req.tags.empty()) {
            if (req.matchAllTags) {
                queryOpts.tags = req.tags;
            } else {
                queryOpts.metadataAnyTags = req.tags;
            }
        }

        // Session filtering via metadata
        if (!req.sessionId.empty()) {
            queryOpts.metadataFilters.emplace_back("session_id", req.sessionId);
        }

        // Collection filtering via metadata (always ANDed, even when matchAllMetadata is false)
        if (!req.collection.empty()) {
            queryOpts.metadataFilters.emplace_back("collection", req.collection);
        }

        auto& requestMetadataFilters =
            req.matchAllMetadata ? queryOpts.metadataFilters : queryOpts.metadataAnyFilters;
        requestMetadataFilters.insert(requestMetadataFilters.end(), req.metadataFilters.begin(),
                                      req.metadataFilters.end());

        const bool sortDesc = isListSortDescending(req);
        bool needsInMemorySort = false;
        if (req.sortBy == "name") {
            if (!sortDesc) {
                queryOpts.orderByNameAsc = true;
            } else {
                needsInMemorySort = true;
            }
        } else if (req.sortBy == "size" || req.sortBy == "hash") {
            needsInMemorySort = true;
        } else {
            if (sortDesc) {
                queryOpts.orderByIndexedDesc = true;
            } else {
                needsInMemorySort = true;
            }
        }

        if (needsInMemorySort) {
            queryOpts.limit = 0;
            queryOpts.offset = 0;
        }

        bool useFallback = false;
        bool useTree = false;
        std::string treePrefix;
        std::string requestedType = req.type;
        std::transform(requestedType.begin(), requestedType.end(), requestedType.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

        const std::string canonicalPattern = canonicalizeListPattern(req.pattern);
        configureListPatternQuery(canonicalPattern, queryOpts, useFallback, useTree, treePrefix);

        // Try tree-based query for path prefix patterns with full filter support
        if (useTree && !treePrefix.empty()) {
            // Pass full queryOpts to support tags, mime, extension, etc.
            auto treeDocsRes = ctx_.metadataRepo->queryDocumentsForListProjection(queryOpts);
            if (treeDocsRes) {
                docs = documentsFromProjections(std::move(treeDocsRes.value()));
                usedQuery = true;
                totalFoundApprox = docs.size();
            } else {
                // Tree query failed, fall back to SQL glob matching
                spdlog::warn("[LIST] Tree-based query failed: {}, falling back to SQL glob",
                             treeDocsRes.error().message);
                useTree = false;
            }
        }

        if (!useFallback && !useTree) {
            auto docsRes = ctx_.metadataRepo->queryDocumentsForListProjection(queryOpts);
            if (!docsRes) {
                if (listCanceled()) {
                    return canceledError();
                }
                return Error{ErrorCode::InternalError,
                             "Failed to query documents: " + docsRes.error().message};
            }
            docs = documentsFromProjections(std::move(docsRes.value()));
            usedQuery = true;
            totalFoundApprox = static_cast<std::size_t>(queryOpts.offset) + docs.size();
        }

        if (!usedQuery) {
            std::string sqlPattern =
                canonicalPattern.empty() ? "%" : globToSqlLike(canonicalPattern);
            auto fallbackQuery = queryOpts;
            fallbackQuery.limit = 0;
            fallbackQuery.offset = 0;
            // Preserve the legacy fallback's any-tag semantics; the local
            // metadata-aware filter below applies them before pagination.
            fallbackQuery.tags.clear();
            fallbackQuery.likePattern = sqlPattern;
            auto docsRes = ctx_.metadataRepo->queryDocuments(fallbackQuery);
            if (!docsRes) {
                if (listCanceled()) {
                    return canceledError();
                }
                return Error{ErrorCode::InternalError,
                             "Failed to query documents: " + docsRes.error().message};
            }

            docs = std::move(docsRes.value());
            applyFallbackListFilters(docs, req);
        }

        if (req.text || req.binary || !requestedType.empty()) {
            docs.erase(std::remove_if(docs.begin(), docs.end(),
                                      [&](const metadata::DocumentInfo& doc) {
                                          return !listDocumentMatchesTypeFilters(doc, req,
                                                                                 requestedType);
                                      }),
                       docs.end());
        }

        if (usedQuery && needsInMemorySort) {
            sortListDocuments(docs, req);
            usedQuery = false;
        }

        std::size_t totalFound = usedQuery ? totalFoundApprox : docs.size();
        if (usedQuery) {
            if (queryOpts.limit > 0 || queryOpts.offset > 0) {
                auto countOpts = queryOpts;
                countOpts.limit = 0;
                countOpts.offset = 0;
                countOpts.orderByIndexedDesc = false;
                countOpts.orderByNameAsc = false;
                countOpts.orderByIdAsc = false;
                if (auto countRes = ctx_.metadataRepo->countDocuments(countOpts); countRes) {
                    totalFound = static_cast<std::size_t>(std::max<int64_t>(0, countRes.value()));
                } else {
                    totalFound = static_cast<std::size_t>(std::max(0, req.offset)) + docs.size();
                }
            } else {
                totalFound = docs.size();
            }
        }

        // Pagination: offset, limit
        std::vector<metadata::DocumentInfo> page;
        if (usedQuery) {
            page = std::move(docs);
        } else {
            const auto startIndex = static_cast<std::size_t>(std::max(0, req.offset));
            if (startIndex < docs.size()) {
                const auto remaining = docs.size() - startIndex;
                int effectiveLimit = req.limit > 0 ? req.limit : 0;
                if (req.recent && *req.recent > 0) {
                    effectiveLimit =
                        effectiveLimit > 0 ? std::min(effectiveLimit, *req.recent) : *req.recent;
                }
                const auto pageSize =
                    effectiveLimit > 0
                        ? std::min<std::size_t>(static_cast<std::size_t>(effectiveLimit), remaining)
                        : remaining;
                page.reserve(pageSize);
                for (std::size_t index = 0; index < pageSize; ++index) {
                    page.push_back(std::move(docs[startIndex + index]));
                }
            }
        }

        ListDocumentsResponse out;
        out.totalFound = totalFound;
        out.count = page.size();
        out.hasMore =
            (static_cast<std::size_t>(std::max(0, req.offset)) + page.size()) < out.totalFound;
        out.sortBy = req.sortBy;
        out.sortOrder = req.sortOrder;
        if (!req.pattern.empty())
            out.pattern = req.pattern;
        if (!req.tags.empty())
            out.filteredByTags = req.tags;

        // Hot path: minimal listing avoids metadata/snippet hydration entirely.
        // When environment forces hot mode, still hydrate when the request explicitly asks.
        HotColdMode listMode = getListMode();
        bool forceHot = isForceHot(listMode);
        const bool wantsSnippets = req.showSnippets && req.snippetLength > 0;
        const bool wantsMetadata = req.showMetadata || req.showTags;
        const bool wantsHydration = wantsSnippets || wantsMetadata;
        if (req.pathsOnly || (forceHot && !wantsHydration)) {
            out.documents.reserve(page.size());
            std::unordered_set<std::string> seenPaths;
            for (const auto& d : page) {
                DocumentEntry e = makeBaseListEntry(d);
                if (req.pathsOnly) {
                    path_projection::appendUniquePath(
                        out.paths, seenPaths, path_projection::displayPath(e.path, e.fileName),
                        req.limit > 0 ? static_cast<std::size_t>(req.limit) : 0);
                }
                out.documents.push_back(std::move(e));
            }
            if (req.pathsOnly) {
                out.count = out.paths.size();
            }
            return out;
        }

        if (listCanceled()) {
            return canceledError();
        }
        MetadataCache metadataCache;
        std::vector<std::optional<MetadataMap>> pathMetadataCache;
        bool hasPrefetchedPathMetadata = false;
        bool pathMetadataFetchFailed = false;
        SnippetPreviewCache snippetPreviewCache;
        bool snippetFetchFailed = false;
        if ((wantsMetadata || wantsSnippets) && ctx_.metadataRepo && !page.empty()) {
            std::vector<std::pair<std::string, int64_t>> pageKeys;
            pageKeys.reserve(page.size());
            for (const auto& doc : page) {
                pageKeys.emplace_back(doc.filePath, doc.id);
            }
            metadata::MetadataRepository::ListHydrationOptions hydrateOpts;
            hydrateOpts.includeMetadata = wantsMetadata;
            hydrateOpts.tagsOnly = req.showTags && !req.showMetadata;
            hydrateOpts.includeSnippets = wantsSnippets;
            if (wantsSnippets) {
                const int clampedReqLen = std::max(0, req.snippetLength);
                const int scaledSnippetLength =
                    clampedReqLen > (std::numeric_limits<int>::max() / 8)
                        ? std::numeric_limits<int>::max()
                        : (clampedReqLen * 8);
                hydrateOpts.previewMaxChars = std::clamp(scaledSnippetLength, 256, 8192);
            }
            auto batchRes = ctx_.metadataRepo->hydrateListDocumentsBatch(pageKeys, hydrateOpts);
            if (batchRes) {
                auto& hydrated = batchRes.value();
                if (wantsMetadata) {
                    metadataCache = std::move(hydrated.fallbackMetadata);
                    pathMetadataCache = std::move(hydrated.pathMetadata);
                    pathMetadataFetchFailed = hydrated.pathMetadataFailed;
                    hasPrefetchedPathMetadata =
                        !pathMetadataFetchFailed && (pathMetadataCache.size() == page.size());
                }
                if (wantsSnippets) {
                    snippetPreviewCache = std::move(hydrated.contentPreviews);
                    snippetFetchFailed = hydrated.snippetFetchFailed;
                }
            } else {
                pathMetadataFetchFailed = wantsMetadata;
                snippetFetchFailed = wantsSnippets;
                spdlog::debug("Failed to batch-hydrate list page ({} docs): {}", page.size(),
                              batchRes.error().message);
            }
            if (listCanceled()) {
                return canceledError();
            }
        }

        auto buildEntryAt = [&](size_t idx) -> DocumentEntry {
            const auto* pathMetaPtr = hasPrefetchedPathMetadata ? &pathMetadataCache[idx] : nullptr;
            return buildHydratedListEntry(req, page[idx], metadataCache, pathMetaPtr,
                                          pathMetadataFetchFailed, snippetPreviewCache,
                                          snippetFetchFailed);
        };

        // Build entries in parallel when large pages, else sequential.
        const auto concurrencyOverride = listConcurrencyOverride();
        const bool useParallel = page.size() >= 200 || concurrencyOverride.has_value();
        if (useParallel) {
            std::vector<DocumentEntry> tmp(page.size());
            std::atomic<size_t> nextIdx{0};
            size_t workers = concurrencyOverride.value_or(
                std::max<size_t>(1, std::thread::hardware_concurrency()));
            workers = std::min(workers, page.size() > 0 ? page.size() : size_t{1});
            auto buildOne = [&](size_t i) { tmp[i] = buildEntryAt(i); };
            std::vector<std::thread> ths;
            ths.reserve(workers);
            for (size_t t = 0; t < workers; ++t) {
                ths.emplace_back([&]() {
                    while (!listCanceled()) {
                        size_t i = nextIdx.fetch_add(1);
                        if (i >= page.size())
                            break;
                        buildOne(i);
                    }
                });
            }
            for (auto& th : ths)
                th.join();
            if (listCanceled()) {
                return canceledError();
            }
            for (size_t i = 0; i < page.size(); ++i) {
                out.documents.push_back(std::move(tmp[i]));
            }
        } else {
            for (size_t i = 0; i < page.size(); ++i) {
                if (listCanceled()) {
                    return canceledError();
                }
                out.documents.push_back(buildEntryAt(i));
            }
        }

        return out;
    }

    // Update metadata: accept pairs array, and/or keyValues map; return updates_applied and
    // document_id
    Result<UpdateMetadataResponse> updateMetadata(const UpdateMetadataRequest& req) override {
        if (!ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
        }

        std::string hash = req.hash;
        if (hash.empty() && !req.name.empty()) {
            auto r = resolveNameToHash(req.name);
            if (!r)
                return Error{r.error().code, r.error().message};
            hash = r.value();
        }
        if (hash.empty()) {
            return Error{ErrorCode::InvalidArgument, "Provide 'hash' or 'name' to update metadata"};
        }

        // Find target document by hash - use direct lookup instead of scanning all
        const auto docRes = ctx_.metadataRepo->getDocumentByHash(hash);
        if (!docRes) {
            return Error{ErrorCode::InternalError,
                         "Failed to lookup document: " + docRes.error().message};
        }
        if (!docRes.value().has_value()) {
            return Error{ErrorCode::NotFound, "Document not found"};
        }
        auto target = docRes.value().value();

        // Serialize read-validate-write metadata updates per document id so concurrent calls
        // cannot validate against stale snapshots and produce a schema-violating combined state.
        std::lock_guard<std::mutex> docUpdateLock(mutexForDocumentUpdate(target.id));

        YAMS_DCHECK(target.id > 0,
                    "document metadata updates should target a persisted document id");

        // Reject user writes to reserved yams:* metadata keys and active immutable documents
        // BEFORE schema validation, backup blob creation, or content store writes.
        for (const auto& [k, v] : req.keyValues) {
            (void)v;
            if (metadata::isReservedMetadataKey(k)) {
                return Error{ErrorCode::PermissionDenied,
                             "Metadata key '" + k + "' uses reserved '" +
                                 std::string(metadata::kReservedMetadataPrefix) + "' namespace"};
            }
        }
        for (const auto& p : req.pairs) {
            const auto pos = p.find('=');
            if (pos != std::string::npos) {
                const auto k = p.substr(0, pos);
                if (metadata::isReservedMetadataKey(k)) {
                    return Error{ErrorCode::PermissionDenied,
                                 "Metadata key '" + k + "' uses reserved '" +
                                     std::string(metadata::kReservedMetadataPrefix) +
                                     "' namespace"};
                }
            }
        }
        if (auto immRes = ctx_.metadataRepo->isDocumentImmutable(target.id); !immRes) {
            return immRes.error();
        } else if (immRes.value()) {
            return Error{ErrorCode::PermissionDenied,
                         "Document is immutable and cannot be modified while active"};
        }

        if (auto schemaCheck = validateUpdateMetadataSchemas(*ctx_.metadataRepo, target.id, req);
            !schemaCheck) {
            return schemaCheck.error();
        }

        UpdateMetadataResponse resp;
        resp.hash = hash;
        resp.documentId = target.id;

        // Create backup if requested
        if (req.createBackup && ctx_.store) {
            std::ostringstream contentStream;
            auto retrieveResult = ctx_.store->retrieveStream(hash, contentStream);
            if (retrieveResult) {
                // Store backup with timestamp suffix
                auto backupContent = contentStream.str();
                std::istringstream backupStream(backupContent);

                api::ContentMetadata backupMeta;
                backupMeta.name =
                    target.fileName + ".backup_" +
                    std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
                backupMeta.mimeType = target.mimeType;

                auto stored = ctx_.store->storeStream(backupStream, backupMeta);
                if (stored) {
                    resp.backupHash = stored.value().contentHash;
                }
            }
        }

        std::optional<std::string> pendingContentHash;
        std::optional<std::string> newlyStoredContentHash;

        // Handle content update if requested
        if (!req.newContent.empty() && ctx_.store) {
            // Preflight locked content_hash before writing a new blob so PermissionDenied never
            // orphans newly stored content.
            if (auto lockMetaRes = ctx_.metadataRepo->getMetadata(
                    target.id, std::string(metadata::kLockedKeysMetadataKey));
                lockMetaRes && lockMetaRes.value().has_value()) {
                const auto lockedKeys =
                    metadata::parseLockedMetadataKeys(lockMetaRes.value()->asString());
                if (std::find(lockedKeys.begin(), lockedKeys.end(), "content_hash") !=
                    lockedKeys.end()) {
                    return Error{ErrorCode::PermissionDenied,
                                 "Metadata key 'content_hash' is locked and cannot be modified"};
                }
            }

            std::istringstream contentStream(req.newContent);

            api::ContentMetadata contentMeta;
            contentMeta.name = target.fileName;
            contentMeta.mimeType = target.mimeType;

            auto stored = ctx_.store->storeStream(contentStream, contentMeta);
            if (!stored) {
                if (req.atomic) {
                    return Error{ErrorCode::InternalError,
                                 "Failed to update content: " + stored.error().message};
                }
            } else {
                const bool storedFreshBlob =
                    stored.value().bytesStored > 0 && stored.value().bytesDeduped == 0;
                if (req.atomic) {
                    pendingContentHash = stored.value().contentHash;
                    if (storedFreshBlob) {
                        newlyStoredContentHash = stored.value().contentHash;
                    }
                } else {
                    auto updateHash = ctx_.metadataRepo->setMetadataBatchCas(
                        target.id,
                        {{"content_hash", metadata::MetadataValue(stored.value().contentHash)}},
                        {});
                    if (!updateHash) {
                        if (storedFreshBlob) {
                            (void)ctx_.store->remove(stored.value().contentHash);
                        }
                        if (updateHash.error().code == ErrorCode::PermissionDenied ||
                            updateHash.error().code == ErrorCode::Conflict) {
                            return updateHash.error();
                        }
                    } else {
                        resp.contentUpdated = true;
                        resp.hash = stored.value().contentHash;
                    }
                }
            }
        }

        std::size_t count = 0;
        std::vector<std::string> errors;
        bool pathMetadataSyncedInCas = false;

        std::unordered_set<std::string> currentTagSet;
        if (!req.removeTags.empty()) {
            auto currentTags = ctx_.metadataRepo->getDocumentTags(target.id);
            if (currentTags) {
                currentTagSet.insert(currentTags.value().begin(), currentTags.value().end());
            }
        }

        if (req.atomic || !req.expectMetadata.empty()) {
            std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> metadataEntries;
            metadataEntries.reserve(static_cast<std::size_t>(
                req.keyValues.size() + req.pairs.size() + req.addTags.size() +
                req.removeTags.size() + (pendingContentHash ? 1 : 0)));

            if (pendingContentHash.has_value()) {
                metadataEntries.emplace_back(target.id, "content_hash",
                                             metadata::MetadataValue(*pendingContentHash));
            }
            for (const auto& [k, v] : req.keyValues) {
                metadataEntries.emplace_back(target.id, k, metadata::MetadataValue(v));
            }
            for (const auto& p : req.pairs) {
                auto pos = p.find('=');
                if (pos == std::string::npos) {
                    continue;
                }
                metadataEntries.emplace_back(target.id, p.substr(0, pos),
                                             metadata::MetadataValue(p.substr(pos + 1)));
                count++;
            }
            count += req.keyValues.size();
            for (const auto& tag : req.addTags) {
                metadataEntries.emplace_back(target.id, "tag:" + tag, metadata::MetadataValue(tag));
            }
            for (const auto& tag : req.removeTags) {
                if (!currentTagSet.contains(tag)) {
                    continue;
                }
                metadataEntries.emplace_back(target.id, "tag:" + tag, metadata::MetadataValue(""));
                resp.tagsRemoved++;
            }

            if (!req.expectMetadata.empty() || !metadataEntries.empty()) {
                metadata::MetadataOpScope metadataScope("app_document_update_metadata_cas");
                std::vector<std::pair<std::string, metadata::MetadataValue>> casUpdates;
                casUpdates.reserve(metadataEntries.size());
                for (auto& [docId, key, val] : metadataEntries) {
                    (void)docId;
                    casUpdates.emplace_back(std::move(key), std::move(val));
                }
                auto metadataResult = ctx_.metadataRepo->setMetadataBatchCas(target.id, casUpdates,
                                                                             req.expectMetadata);
                if (!metadataResult) {
                    if (newlyStoredContentHash.has_value() && ctx_.store) {
                        (void)ctx_.store->remove(*newlyStoredContentHash);
                    }
                    if (metadataResult.error().code == ErrorCode::Conflict ||
                        metadataResult.error().code == ErrorCode::PermissionDenied) {
                        return metadataResult.error();
                    }
                    return Error{ErrorCode::InternalError, "Failed to apply metadata batch: " +
                                                               metadataResult.error().message};
                }
                pathMetadataSyncedInCas = true;
            }

            resp.tagsAdded = req.addTags.size();
            if (pendingContentHash.has_value()) {
                resp.contentUpdated = true;
                resp.hash = *pendingContentHash;
            }
        } else {
            std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> metadataEntries;
            metadataEntries.reserve(static_cast<std::size_t>(req.keyValues.size() +
                                                             req.pairs.size() + req.addTags.size() +
                                                             req.removeTags.size()));
            std::size_t batchUpdateCount = 0;
            std::size_t batchTagsAdded = 0;
            std::size_t batchTagsRemoved = 0;

            for (const auto& [k, v] : req.keyValues) {
                metadataEntries.emplace_back(target.id, k, metadata::MetadataValue(v));
                batchUpdateCount++;
            }
            for (const auto& p : req.pairs) {
                auto pos = p.find('=');
                if (pos == std::string::npos) {
                    continue;
                }
                metadataEntries.emplace_back(target.id, p.substr(0, pos),
                                             metadata::MetadataValue(p.substr(pos + 1)));
                batchUpdateCount++;
            }
            for (const auto& tag : req.addTags) {
                metadataEntries.emplace_back(target.id, "tag:" + tag, metadata::MetadataValue(tag));
                batchTagsAdded++;
            }
            for (const auto& tag : req.removeTags) {
                if (!currentTagSet.contains(tag)) {
                    continue;
                }
                metadataEntries.emplace_back(target.id, "tag:" + tag, metadata::MetadataValue(""));
                batchTagsRemoved++;
            }

            if (!metadataEntries.empty()) {
                metadata::MetadataOpScope metadataScope("app_document_update_metadata_non_atomic");
                std::vector<std::pair<std::string, metadata::MetadataValue>> casUpdates;
                casUpdates.reserve(metadataEntries.size());
                for (auto& [docId, key, val] : metadataEntries) {
                    (void)docId;
                    casUpdates.emplace_back(std::move(key), std::move(val));
                }
                auto metadataResult =
                    ctx_.metadataRepo->setMetadataBatchCas(target.id, casUpdates, {});
                if (metadataResult) {
                    count += batchUpdateCount;
                    resp.tagsAdded += batchTagsAdded;
                    resp.tagsRemoved += batchTagsRemoved;
                    pathMetadataSyncedInCas = true;
                } else if (metadataResult.error().code == ErrorCode::PermissionDenied ||
                           metadataResult.error().code == ErrorCode::Conflict) {
                    return metadataResult.error();
                } else {
                    // Preserve non-atomic per-entry fallback using the guarded CAS path so
                    // partial updates remain policy-enforced and synced to document_paths.
                    std::size_t appliedEntries = 0;
                    for (const auto& entry : casUpdates) {
                        auto singleRes =
                            ctx_.metadataRepo->setMetadataBatchCas(target.id, {entry}, {});
                        if (singleRes) {
                            ++appliedEntries;
                            if (entry.first.starts_with("tag:")) {
                                if (entry.second.asString().empty()) {
                                    resp.tagsRemoved++;
                                } else {
                                    resp.tagsAdded++;
                                }
                            } else {
                                count++;
                            }
                        } else if (singleRes.error().code == ErrorCode::PermissionDenied ||
                                   singleRes.error().code == ErrorCode::Conflict) {
                            return singleRes.error();
                        } else {
                            errors.push_back("Failed to set '" + entry.first +
                                             "': " + singleRes.error().message);
                        }
                    }
                    pathMetadataSyncedInCas = true;
                    if (appliedEntries == 0 && !errors.empty()) {
                        return Error{ErrorCode::InternalError, errors.front()};
                    }
                }
            }
        }

        // Path-aware tag and metadata filters read each location's own metadata, which is
        // authoritative there; mirror the update onto every live location of the document.
        // When setMetadataBatchCas already synced all updates atomically in-transaction, only
        // unapplied removeTags (absent from canonical metadata) still need location mirroring.
        {
            std::vector<std::pair<std::string, std::optional<std::string>>> locationChanges;
            if (!pathMetadataSyncedInCas) {
                for (const auto& [k, v] : req.keyValues)
                    locationChanges.emplace_back(k, v);
                for (const auto& p : req.pairs) {
                    if (const auto pos = p.find('='); pos != std::string::npos)
                        locationChanges.emplace_back(p.substr(0, pos), p.substr(pos + 1));
                }
                for (const auto& tag : req.addTags)
                    locationChanges.emplace_back("tag:" + tag, tag);
                for (const auto& tag : req.removeTags)
                    locationChanges.emplace_back("tag:" + tag, std::nullopt);
            } else {
                for (const auto& tag : req.removeTags) {
                    if (!currentTagSet.contains(tag)) {
                        locationChanges.emplace_back("tag:" + tag, std::nullopt);
                    }
                }
            }
            if (!locationChanges.empty()) {
                if (auto mirrored =
                        ctx_.metadataRepo->applyDocumentPathMetadata(target.id, locationChanges);
                    !mirrored) {
                    if (mirrored.error().code == ErrorCode::PermissionDenied) {
                        return mirrored.error();
                    }
                    errors.push_back("Failed to update location metadata: " +
                                     mirrored.error().message);
                }
            }
        }

        resp.success = (errors.empty() || !req.atomic);
        resp.updatesApplied = count;
        return resp;
    }

    // Resolve name to hash using unified DocumentResolver
    Result<std::string> resolveNameToHash(const std::string& name, bool oldest = false) override {
        if (!ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
        }

        DocumentResolver<metadata::IMetadataRepository> resolver(*ctx_.metadataRepo);
        DocumentResolver<metadata::IMetadataRepository>::ResolveOptions opts;
        opts.oldest = oldest;
        opts.tryHashPrefix = false; // Name resolution shouldn't try hash prefix

        return resolver.resolveToHash(name, opts);
    }

    // Delete by name(s) or pattern (dry-run supported)
    // Uses DocumentResolver for unified resolution strategy
    Result<DeleteByNameResponse> deleteByName(const DeleteByNameRequest& req) override {
        if (!ctx_.store) {
            return Error{ErrorCode::NotInitialized, "Content store not available"};
        }
        if (!ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Metadata repository not available"};
        }

        DeleteByNameResponse resp;
        resp.dryRun = req.dryRun;

        auto targets = resolveDeleteTargets(req);
        if (!targets) {
            return targets.error();
        }

        for (const auto& target : targets.value()) {
            executeDeleteTarget(req, target, resp);
        }

        resp.count = req.dryRun ? targets.value().size() : resp.deleted.size();
        return resp;
    }

    Result<DeleteByNameResponse> pruneVersions(const PruneVersionsRequest& req) override {
        if (!ctx_.store || !ctx_.metadataRepo) {
            return Error{ErrorCode::NotInitialized, "Document storage is not available"};
        }

        auto candidates = metadata::selectVersionRetentionCandidates(
            *ctx_.metadataRepo, {.keepLatest = req.keepLatest, .seriesKey = req.seriesKey});
        if (!candidates) {
            return candidates.error();
        }

        DeleteByNameResponse response;
        response.dryRun = req.dryRun;
        if (candidates.value().empty()) {
            return response;
        }

        // An older canonical version can still be current content at another location.
        // Batch-query live path references once instead of issuing an N+1 query per candidate.
        std::unordered_set<int64_t> referencedIds;
        if (ctx_.metadataRepo->supportsDocumentPaths()) {
            std::vector<int64_t> candidateIds;
            candidateIds.reserve(candidates.value().size());
            for (const auto& candidate : candidates.value()) {
                candidateIds.push_back(candidate.document.id);
            }
            auto referencedRes = ctx_.metadataRepo->getReferencedDocumentIds(candidateIds);
            if (!referencedRes) {
                return referencedRes.error();
            }
            referencedIds = std::move(referencedRes).value();
        }

        const std::size_t checkInterval = req.batchSize > 0 ? req.batchSize : std::size_t{8};
        std::size_t attempted = 0;

        DeleteByNameRequest deleteRequest;
        deleteRequest.dryRun = req.dryRun;
        deleteRequest.force = true;
        for (const auto& candidate : candidates.value()) {
            if (!referencedIds.empty() && referencedIds.contains(candidate.document.id)) {
                continue;
            }
            if (req.maxDeletions > 0 && attempted >= req.maxDeletions) {
                break;
            }
            if (req.shouldContinue && (attempted == 0 || attempted % checkInterval == 0)) {
                if (!req.shouldContinue()) {
                    break;
                }
            }
            DeleteTarget target;
            target.doc = candidate.document;
            target.hash = candidate.document.sha256Hash;
            target.name = candidate.document.fileName.empty() ? candidate.document.filePath
                                                              : candidate.document.fileName;
            // Retention selects historical content, not the current head at its former path.
            deleteRequest.hash = target.hash;
            executeDeleteTarget(deleteRequest, target, response);
            ++attempted;
        }
        response.count = response.deleted.size() + response.errors.size();
        return response;
    }

private:
    static std::mutex& mutexForDocumentUpdate(int64_t documentId) {
        static constexpr std::size_t kStripes = 64;
        static std::array<std::mutex, kStripes> stripes;
        const std::size_t idx = std::hash<int64_t>{}(documentId) % kStripes;
        return stripes[idx];
    }

    AppContext ctx_;
};

void resetDocumentStorePhaseTimings() {
    for (auto& timing : documentStoreTimings()) {
        timing.calls.store(0, std::memory_order_relaxed);
        timing.totalMs.store(0, std::memory_order_relaxed);
        timing.maxMs.store(0, std::memory_order_relaxed);
    }
}

std::unordered_map<std::string, DocumentStorePhaseTiming> getDocumentStorePhaseTimingsSnapshot() {
    std::unordered_map<std::string, DocumentStorePhaseTiming> snapshot;
    snapshot.reserve(kDocumentStorePhaseNames.size());
    const auto& timings = documentStoreTimings();
    for (std::size_t i = 0; i < kDocumentStorePhaseNames.size(); ++i) {
        snapshot.emplace(
            std::string(kDocumentStorePhaseNames[i]),
            DocumentStorePhaseTiming{timings[i].calls.load(std::memory_order_relaxed),
                                     timings[i].totalMs.load(std::memory_order_relaxed),
                                     timings[i].maxMs.load(std::memory_order_relaxed)});
    }
    return snapshot;
}

// Factory function for document service
std::shared_ptr<IDocumentService> makeDocumentService(const AppContext& ctx) {
    return std::make_shared<DocumentServiceImpl>(ctx);
}

} // namespace yams::app::services
