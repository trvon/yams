#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <concepts>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <shared_mutex>
#include <source_location>
#include <span>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_concepts.h>
#include <yams/profiling.h>
#include <yams/storage/sqlite_retry.h>

namespace yams::search {
class SymSpellSearch; // Forward declaration for SQLite-backed fuzzy search
}

namespace yams::daemon {
class GraphComponent;
}

namespace yams::storage {
struct CorpusStats;
}

namespace yams::metadata {

namespace sql {
struct QuerySpec;
}

struct MetadataInsertPhaseTiming {
    std::uint64_t calls{0};
    std::uint64_t totalUs{0};
    std::uint64_t maxUs{0};
};

void resetMetadataInsertPhaseTimings();
std::unordered_map<std::string, MetadataInsertPhaseTiming> getMetadataInsertPhaseTimingsSnapshot();

namespace detail {
inline thread_local std::string_view metadata_op_tag;

void logPoolAcquireFailure(std::string_view route, std::string_view op, int attempt,
                           long long acquireMs, long long acquireUs, long long totalMs,
                           long long totalUs, bool shutdownAcquire, std::string_view errorMessage);
void logPoolQueryTrace(std::string_view route, std::string_view op, int attempt,
                       long long acquireMs, long long acquireUs, long long queryMs,
                       long long queryUs, long long releaseUs, long long totalMs, long long totalUs,
                       bool ok, std::string_view errorMessage);
void logPoolRetrySuccess(std::string_view route, int attempt);
void logPoolFinalError(std::string_view route, std::string_view op, int attempt, bool isRetryable,
                       std::string_view errorMessage);
void logPoolRetrySleep(std::string_view route, std::string_view op, int attempt, int delayMs,
                       bool isLockError);
void logBestEffortWriteTrace(bool acquireFailed, long long totalMs, bool ok,
                             std::string_view errorMessage);
} // namespace detail

bool metadata_trace_enabled();

inline std::string_view current_metadata_op() {
    return detail::metadata_op_tag;
}

class MetadataOpScope {
public:
    explicit MetadataOpScope(std::string_view tag) : prev_(detail::metadata_op_tag) {
        detail::metadata_op_tag = tag;
    }
    ~MetadataOpScope() { detail::metadata_op_tag = prev_; }
    MetadataOpScope(const MetadataOpScope&) = delete;
    MetadataOpScope& operator=(const MetadataOpScope&) = delete;

private:
    std::string_view prev_;
};

// Forward declarations
class KnowledgeGraphStore;
struct MetadataRepositoryTestAccess;

// -----------------------------------------------------------------------------
// Tree diff records (PBI-043)
// -----------------------------------------------------------------------------

struct TreeSnapshotRecord {
    std::string snapshotId;
    std::string rootTreeHash;
    std::optional<int64_t> ingestDocumentId;
    std::int64_t createdTime = 0; // unix epoch seconds
    std::int64_t fileCount = 0;
    std::int64_t totalBytes = 0;
    std::unordered_map<std::string, std::string> metadata;
};

/// One snapshot a document was stored in (document_snapshots, migration 42).
struct DocumentSnapshotEntry {
    std::string snapshotId;
    std::int64_t snapshotTimeMicros = 0; // unix epoch microseconds; 0 when unknown
};

// Reserved metadata namespace and integrity keys managed by YAMS.
// User-supplied writes to keys starting with "yams:" are rejected at service/CLI boundaries.
inline constexpr std::string_view kReservedMetadataPrefix = "yams:";
inline constexpr std::string_view kImmutableMetadataKey = "yams:immutable";
inline constexpr std::string_view kLockedKeysMetadataKey = "yams:locked_keys";

[[nodiscard]] inline bool isReservedMetadataKey(std::string_view key) noexcept {
    return key.starts_with(kReservedMetadataPrefix);
}

[[nodiscard]] inline bool isNonInheritableSeriesMetadataKey(std::string_view key) noexcept {
    return isReservedMetadataKey(key) || key == "version" || key == "is_latest" ||
           key == "series_key" || key == "content_hash" || key == "snapshot_id" ||
           key == "snapshot_time" || key == "snapshot_label" || key == "mime_type" ||
           key == "no_embeddings";
}

[[nodiscard]] inline bool isValidLockMetaKey(std::string_view key) noexcept {
    if (key.empty() || isReservedMetadataKey(key)) {
        return false;
    }
    for (const char c : key) {
        if (c == ',' || c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\0') {
            return false;
        }
    }
    return true;
}

[[nodiscard]] inline std::vector<std::string> parseLockedMetadataKeys(std::string_view encoded) {
    std::vector<std::string> out;
    std::size_t pos = 0;
    while (pos < encoded.size()) {
        const std::size_t comma = encoded.find(',', pos);
        const std::string_view token = (comma == std::string_view::npos)
                                           ? encoded.substr(pos)
                                           : encoded.substr(pos, comma - pos);
        if (!token.empty()) {
            std::string key(token);
            if (std::find(out.begin(), out.end(), key) == out.end()) {
                out.push_back(std::move(key));
            }
        }
        if (comma == std::string_view::npos) {
            break;
        }
        pos = comma + 1;
    }
    return out;
}

[[nodiscard]] inline std::string encodeLockedMetadataKeys(std::vector<std::string> keys) {
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    std::string out;
    for (std::size_t i = 0; i < keys.size(); ++i) {
        if (i > 0) {
            out.push_back(',');
        }
        out += keys[i];
    }
    return out;
}

/// Optional cooperative active-lease cap enforced atomically during insertDocumentWithMetadataCas.
struct ActiveLeaseCap {
    uint32_t maxActive = 0; // 0 = disabled
    std::string pathPrefix; // Optional normalized path-segment prefix (e.g., "lease/")
    std::vector<std::pair<std::string, std::string>> metadataFilters; // e.g., owner=swarm-2
};

/// Snapshot entries encoded in legacy metadata: the latest snapshot_id/snapshot_time pair and
/// per-snapshot snapshot_id:<id>/snapshot_time:<id> keys. A snapshot's time is its own
/// snapshot_time:<id>, else the latest snapshot_time, else 0. Sorted by snapshot id.
std::vector<DocumentSnapshotEntry>
legacySnapshotEntries(const std::unordered_map<std::string, MetadataValue>& metadata);

struct BatchDocumentInsert {
    DocumentInfo info;
    std::vector<std::pair<std::string, MetadataValue>> tags;
    std::optional<TreeSnapshotRecord> snapshot;
    bool updatePathTreeInTransaction = false;
    bool initializePathSeriesInTransaction = false;
    bool recordPathHeadInTransaction = false;
    std::optional<BatchContentEntry> inlineContent{};
};

struct DocumentInsertOutcome {
    int64_t documentId{0};
    bool insertedNewDocument{false};
    bool pathSeriesInitialized{false};
    bool pathHeadRecorded{false};
    bool inlineContentIndexed{false};
};

/**
 * @brief Derived snapshot info from document metadata (for snapshots not in tree_snapshots)
 *
 * Used when listing snapshots to provide information about snapshots that exist
 * only in the document metadata table (e.g., from daemon file ingestion).
 */
struct SnapshotInfo {
    std::string directoryPath;
    std::string label;
    std::string gitCommit;
    int64_t fileCount = 0;
    int64_t createdTime = 0;
};

struct TreeDiffDescriptor {
    std::string baseSnapshotId;
    std::string targetSnapshotId;
    std::int64_t computedAt = 0;
    std::string status = "pending"; // complete|partial|failed
};

enum class TreeChangeType { Added, Deleted, Modified, Renamed, Moved };

struct TreeChangeRecord {
    TreeChangeType type{TreeChangeType::Modified};
    std::string oldPath;
    std::string newPath;
    std::string oldHash;
    std::string newHash;
    std::optional<int> mode;
    bool isDirectory = false;
    std::optional<std::string> contentDeltaHash;
};

struct TreeDiffQuery {
    std::string baseSnapshotId;
    std::string targetSnapshotId;
    std::optional<std::string> pathPrefix;
    std::optional<TreeChangeType> typeFilter;
    std::size_t limit = 1000;
    std::size_t offset = 0;
};

struct PathTreeNode {
    static constexpr int64_t kNullParent = -1;

    int64_t id{0};
    int64_t parentId{kNullParent};
    std::string pathSegment;
    std::string fullPath;
    int64_t docCount{0};
    int64_t centroidWeight{0};
    std::vector<float> centroid;
};

struct DirectoryTagEntry {
    std::string fullPath;
    int64_t docCount{0};
    std::vector<std::string> tags;
};

struct DocumentQueryOptions {
    std::optional<std::string> exactPath;
    std::optional<std::string> pathPrefix{};
    std::optional<std::string> containsFragment{};
    std::optional<std::string> fileName{}; // Exact match on file_name column
    // SQL LIKE on basename, not parent directories.
    std::optional<std::string> fileNamePattern;
    std::optional<std::string> extension{};
    std::vector<std::string> extensions{};
    bool extensionsCaseInsensitive{false};
    std::optional<std::string> mimeType{};
    std::optional<int64_t> minFileSize{};
    std::optional<int64_t> maxFileSize{};
    bool textOnly{false};
    bool binaryOnly{false};
    std::vector<std::string> tags{};
    std::optional<int64_t> createdAfter{};
    std::optional<int64_t> createdBefore{};
    std::optional<int64_t> modifiedAfter{};
    std::optional<int64_t> modifiedBefore{};
    std::optional<int64_t> indexedAfter{};
    std::optional<int64_t> indexedBefore{};
    std::optional<int64_t> changedSince{};
    /// Cursor pagination helper for long-running maintenance scans.
    /// When set, only documents with id > value are returned.
    std::optional<int64_t> idGreaterThan{};
    int limit{0};
    int offset{0};
    bool orderByIdAsc{false};
    bool orderByNameAsc{false};
    bool orderByIndexedDesc{false};
    bool pathsOnly{false};
    // Local path identity is separate from deduplicated content identity.
    bool usePathLocations{false};
    bool currentPathsOnly{false};
    bool includeExpired{false};
    bool prefixIsDirectory{false};
    bool includeSubdirectories{true};
    bool containsUsesFts{false};
    std::optional<std::string> likePattern{};
    // Generic metadata filtering (replaces findDocumentsByCollection)
    std::vector<std::pair<std::string, std::string>> metadataFilters{};
    // Optional OR group, combined with metadataFilters and all other filters using AND.
    std::vector<std::pair<std::string, std::string>> metadataAnyFilters{};
    /// Optional OR group matching any tag name via normalized `tag:<name>` keys or legacy
    /// `key='tag', value=<name>` rows, case-insensitively on the tag name.
    std::vector<std::string> metadataAnyTags{};

    // --- Repair / health-check filters (added for targeted stuck-doc detection) ---
    /// Filter by extraction status (e.g., Failed, Pending). Multiple values → OR.
    std::vector<ExtractionStatus> extractionStatuses{};
    /// Filter by repair status (e.g., Processing). Multiple values → OR.
    std::vector<RepairStatus> repairStatuses{};
    /// Only return docs whose repair_attempts < this value (0 = no filter).
    int32_t maxRepairAttempts{0};
    /// Filter by embedding status from document_embeddings_status.
    /// true => only docs with has_embedding=1.
    /// false => only docs without a has_embedding=1 row (missing or stale false rows).
    std::optional<bool> hasEmbedding{};
    /// Only return docs that have NO matching row in document_content.
    bool onlyMissingContent{false};
    /// Only return docs indexed/modified before this epoch-seconds value (for stalled detection).
    /// Uses COALESCE(NULLIF(indexed_time,0), modified_time) < stalledBefore.
    std::optional<int64_t> stalledBefore{};
    /// Only return docs whose repair_attempted_at < this epoch-seconds value.
    std::optional<int64_t> repairAttemptedBefore{};

    /// Exclude obviously-ungrepable MIME types (image/*, video/*, audio/*, archives, PDF, etc.)
    /// at the SQL level to reduce candidate set before C++ processing.
    bool excludeBinaryMimeTypes{false};

    /// Restrict results to documents whose `documents.id` is in this set.
    /// Empty means no ID filter (default).
    std::vector<int64_t> documentIds{};
};

struct ListDocumentProjection {
    int64_t id{0};
    std::string filePath;
    std::string fileName;
    std::string fileExtension;
    int64_t fileSize{0};
    std::string sha256Hash;
    std::string mimeType;
    std::chrono::sys_seconds createdTime;
    std::chrono::sys_seconds modifiedTime;
    std::chrono::sys_seconds indexedTime;
    ExtractionStatus extractionStatus{ExtractionStatus::Pending};
};

/// Lightweight projection for grep candidate discovery and the CLI repo freshness check.
/// Only the 7 fields those callers use — avoids fetching 14 unused columns
/// (path_prefix, reverse_path, path_hash, parent_hash, path_depth, repair_status,
/// repair_attempted_at, repair_attempts, extraction_error, file_name, file_extension,
/// created_time, modified_time, extraction_status) per row.
struct GrepCandidateProjection {
    int64_t id{0};
    std::string filePath;
    int64_t fileSize{0};
    std::string sha256Hash;
    std::string mimeType;
    bool contentExtracted{false};
    int64_t indexedTime{0}; ///< Seconds since the epoch, as stored in documents.indexed_time
};

struct MetadataValueCount {
    std::string value;
    int64_t count{0};
};

struct ExtractionStatusUpdate {
    int64_t documentId{0};
    bool contentExtracted{false};
    ExtractionStatus status{ExtractionStatus::Pending};
    std::string error;
};

/**
 * @brief Repository interface for document metadata operations
 */
class IMetadataRepository {
public:
    virtual ~IMetadataRepository() = default;

    // Document CRUD operations
    virtual Result<int64_t> insertDocument(const DocumentInfo& info) = 0;
    virtual Result<std::optional<DocumentInfo>> getDocument(int64_t id) = 0;
    virtual Result<std::optional<DocumentInfo>> getDocumentByHash(const std::string& hash) = 0;
    virtual Result<void> updateDocument(const DocumentInfo& info) = 0;
    virtual Result<void> deleteDocument(int64_t id) = 0;
    /// Batch delete multiple documents by ID in a single transaction (repair optimization)
    virtual Result<size_t> deleteDocumentsBatch(const std::vector<int64_t>& ids) = 0;
    /// Batch update MIME types for multiple documents in a single transaction (repair optimization)
    virtual Result<size_t>
    updateDocumentsMimeBatch(const std::vector<std::pair<int64_t, std::string>>& idMimePairs) = 0;

    // Content operations
    virtual Result<void> insertContent(const DocumentContent& content) = 0;
    virtual Result<std::optional<DocumentContent>> getContent(int64_t documentId) = 0;
    virtual Result<void> updateContent(const DocumentContent& content) = 0;
    virtual Result<void> deleteContent(int64_t documentId) = 0;

    /// Batch insert content and FTS index for multiple documents in a single transaction.
    /// This reduces connection pool contention during bulk ingestion by performing:
    /// 1. Insert/update document_content for all entries
    /// 2. Insert/update documents_fts for all entries
    /// 3. Update extraction status for all entries
    virtual Result<void>
    batchInsertContentAndIndex(const std::vector<BatchContentEntry>& entries) = 0;

    // Metadata operations
    virtual Result<void> setMetadata(int64_t documentId, const std::string& key,
                                     const MetadataValue& value) = 0;
    /// Batch set metadata for multiple documents in a single transaction
    virtual Result<void> setMetadataBatch(
        const std::vector<std::tuple<int64_t, std::string, MetadataValue>>& entries) = 0;
    virtual Result<std::optional<MetadataValue>> getMetadata(int64_t documentId,
                                                             const std::string& key) = 0;
    virtual Result<std::unordered_map<std::string, MetadataValue>>
    getAllMetadata(int64_t documentId) = 0;
    virtual Result<void> removeMetadata(int64_t documentId, const std::string& key) = 0;
    /// Remove several (document, key) rows. Repositories backed by one database override this
    /// to apply all removals in a single transaction; the default removes them one at a time.
    virtual Result<void>
    removeMetadataBatch(const std::vector<std::pair<int64_t, std::string>>& entries) {
        for (const auto& [documentId, key] : entries) {
            if (auto removed = removeMetadata(documentId, key); !removed) {
                return removed.error();
            }
        }
        return {};
    }

    // Relationship operations
    virtual Result<int64_t> insertRelationship(const DocumentRelationship& relationship) = 0;
    virtual Result<std::vector<DocumentRelationship>> getRelationships(int64_t documentId) = 0;
    virtual Result<void> deleteRelationship(int64_t relationshipId) = 0;

    // Semantic duplicate persistence
    virtual Result<int64_t> upsertSemanticDuplicateGroup(const SemanticDuplicateGroup& group) = 0;
    virtual Result<void> replaceSemanticDuplicateGroupMembers(
        int64_t groupId, const std::vector<SemanticDuplicateGroupMember>& members) = 0;
    virtual Result<std::optional<SemanticDuplicateGroup>>
    getSemanticDuplicateGroupByKey(const std::string& groupKey) = 0;
    virtual Result<std::vector<SemanticDuplicateGroup>>
    listSemanticDuplicateGroups(int limit = 100) = 0;
    virtual Result<std::unordered_map<int64_t, SemanticDuplicateGroupDetail>>
    getSemanticDuplicateGroupsForDocuments(std::span<const int64_t> documentIds) = 0;
    virtual Result<void> updateSemanticDuplicateGroupStatus(const std::string& groupKey,
                                                            const std::string& status) = 0;

    // Search history operations
    virtual Result<int64_t> insertSearchHistory(const SearchHistoryEntry& entry) = 0;
    virtual Result<std::vector<SearchHistoryEntry>> getRecentSearches(int limit = 50) = 0;

    // Saved queries operations
    virtual Result<int64_t> insertSavedQuery(const SavedQuery& query) = 0;
    virtual Result<std::optional<SavedQuery>> getSavedQuery(int64_t id) = 0;
    virtual Result<std::vector<SavedQuery>> getAllSavedQueries() = 0;
    virtual Result<void> updateSavedQuery(const SavedQuery& query) = 0;
    virtual Result<void> deleteSavedQuery(int64_t id) = 0;

    // Full-text search operations
    virtual Result<void> indexDocumentContent(int64_t documentId, const std::string& title,
                                              const std::string& content,
                                              const std::string& contentType) = 0;
    virtual Result<void> indexDocumentContentTrusted(int64_t documentId, const std::string& title,
                                                     const std::string& content,
                                                     const std::string& contentType) = 0;
    virtual Result<void> removeFromIndex(int64_t documentId) = 0;

    // Grep trigram index (migration v45). It records, per document, the trigrams of the bytes
    // grep scans, so grep can skip documents that cannot contain a required literal. Defaults
    // report it unavailable; grep then scans every document as before.
    virtual bool grepTrigramIndexAvailable() { return false; }
    virtual bool grepTrigramHasCoverage() { return grepTrigramIndexAvailable(); }
    /// Replace a document's indexed trigrams with those of `bytes` (the content grep scans) and
    /// record `sha256Hash` as the covered content.
    virtual Result<void> indexGrepTrigrams(int64_t /*documentId*/, std::string_view /*sha256Hash*/,
                                           std::string_view /*bytes*/) {
        return Error{ErrorCode::NotSupported, "grep trigram index unavailable"};
    }
    virtual Result<void> removeGrepTrigrams(int64_t /*documentId*/) { return {}; }
    /// A document grep would scan whose bytes are not indexed at their current hash.
    struct GrepTrigramPending {
        int64_t documentId{0};
        std::string sha256Hash;
        int64_t fileSize{0};
    };
    /// Up to `limit` such documents of at most `maxBytes`, smallest first, skipping media and
    /// binary types grep does not scan.
    virtual Result<std::vector<GrepTrigramPending>> grepTrigramPending(std::size_t /*limit*/,
                                                                       int64_t /*maxBytes*/) {
        return std::vector<GrepTrigramPending>{};
    }
    /// Indexed documents and the content hash each was indexed at. A document missing here, or
    /// covered at a different hash, must be scanned.
    virtual Result<std::unordered_map<int64_t, std::string>> grepTrigramCoverage() {
        return std::unordered_map<int64_t, std::string>{};
    }
    /// Indexed documents whose bytes contain every trigram of every literal (case-insensitively).
    /// nullopt when no literal is long enough (3+ characters) to narrow the search.
    virtual Result<std::optional<std::vector<int64_t>>>
    grepTrigramMatches(std::span<const std::string> /*literals*/) {
        return std::optional<std::vector<int64_t>>{};
    }
    /// Up to `limit` non-binary, non-expired document IDs not covered in `grep_trigram_coverage`
    /// at their current `sha256_hash` (including large text files skipped by `grepTrigramPending`).
    virtual Result<std::vector<int64_t>> grepTrigramUncoveredIds(std::size_t /*limit*/) {
        return Error{ErrorCode::NotSupported, "grep trigram uncovered query unavailable"};
    }
    virtual Result<size_t> removeFromIndexByHashBatch(const std::vector<std::string>& hashes) = 0;
    virtual Result<bool> hasFtsEntry(int64_t documentId) = 0;
    virtual Result<std::unordered_set<int64_t>> getFts5IndexedRowIdSet() = 0;
    virtual Result<std::vector<int64_t>> getAllFts5IndexedDocumentIds() = 0;
    virtual Result<SearchResults>
    search(const std::string& query, int limit = 50, int offset = 0,
           const std::optional<std::vector<int64_t>>& docIds = std::nullopt) = 0;

    // Fuzzy search operations
    virtual Result<SearchResults>
    fuzzySearch(const std::string& query, float minSimilarity = 0.7f, int limit = 50,
                const std::optional<std::vector<int64_t>>& docIds = std::nullopt) = 0;
    virtual void addSymSpellTerm(std::string_view term, int64_t frequency = 1) = 0;
    virtual void addSymSpellTerms(const std::vector<std::string>& terms) {
        for (const auto& term : terms) {
            addSymSpellTerm(term);
        }
    }
    virtual void addSymSpellTerms(const std::vector<std::pair<std::string, int64_t>>& terms) {
        for (const auto& [term, frequency] : terms) {
            addSymSpellTerm(term, frequency);
        }
    }
    virtual Result<void> tryAddSymSpellTerms(const std::vector<std::string>& terms) {
        addSymSpellTerms(terms);
        return Result<void>();
    }
    virtual Result<void>
    tryAddSymSpellTerms(const std::vector<std::pair<std::string, int64_t>>& terms) {
        addSymSpellTerms(terms);
        return Result<void>();
    }

    // Bulk operations
    virtual Result<std::optional<DocumentInfo>>
    findDocumentByExactPath(const std::string& path) = 0;
    virtual Result<std::vector<DocumentInfo>>
    queryDocuments(const DocumentQueryOptions& options) = 0;
    /// Count documents matching the given query options (ignoring limit/offset/order).
    /// Defaults to NotSupported so mock implementations do not need to override.
    virtual Result<int64_t> countDocuments(const DocumentQueryOptions& options) {
        (void)options;
        return Error{ErrorCode::NotSupported, "countDocuments not implemented"};
    }
    /// Lightweight grep candidate query — returns only the 7 projected fields
    /// (id, file_path, file_size, sha256_hash, mime_type, content_extracted, indexed_time).
    /// Falls back to queryDocuments() by default for implementations that don't override.
    virtual Result<std::vector<GrepCandidateProjection>>
    queryDocumentsForGrepCandidates(const DocumentQueryOptions& options) {
        auto result = queryDocuments(options);
        if (!result)
            return result.error();
        std::vector<GrepCandidateProjection> out;
        out.reserve(result.value().size());
        for (auto& doc : result.value()) {
            GrepCandidateProjection p;
            p.id = doc.id;
            p.filePath = std::move(doc.filePath);
            p.fileSize = doc.fileSize;
            p.sha256Hash = std::move(doc.sha256Hash);
            p.mimeType = std::move(doc.mimeType);
            p.contentExtracted = doc.contentExtracted;
            p.indexedTime = doc.indexedTime.time_since_epoch().count();
            out.push_back(std::move(p));
        }
        return out;
    }
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsByHashPrefix(const std::string& hashPrefix, std::size_t limit = 100) = 0;
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsByExtension(const std::string& extension) = 0;
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsModifiedSince(std::chrono::system_clock::time_point since) = 0;
    virtual Result<std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>>
    getMetadataForDocuments(std::span<const int64_t> documentIds) = 0;
    virtual Result<std::unordered_map<std::string, std::vector<MetadataValueCount>>>
    getMetadataValueCounts(const std::vector<std::string>& keys,
                           const DocumentQueryOptions& options) = 0;

    // Batch operations for search/grep performance (eliminates N queries → 1 query)
    virtual Result<std::unordered_map<std::string, DocumentInfo>>
    batchGetDocumentsByHash(const std::vector<std::string>& hashes) = 0;

    virtual Result<std::unordered_map<int64_t, DocumentContent>>
    batchGetContent(const std::vector<int64_t>& documentIds) = 0;

    // Snapshot operations (collections use generic metadata query via getMetadataValueCounts)
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsBySnapshot(const std::string& snapshotId) = 0;
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsBySnapshotLabel(const std::string& snapshotLabel) = 0;

    /// Every snapshot the document was stored in, including legacy per-snapshot metadata
    /// keys that the background backfill has not moved yet.
    virtual Result<std::vector<DocumentSnapshotEntry>> getDocumentSnapshots(int64_t documentId) {
        (void)documentId;
        return Error{ErrorCode::NotImplemented, "getDocumentSnapshots"};
    }

    /// Batch variant of getDocumentSnapshots across multiple document IDs (replaces N+1 queries).
    virtual Result<std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>>
    getDocumentSnapshotsBatch(std::span<const int64_t> documentIds) {
        std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>> out;
        out.reserve(documentIds.size());
        for (const int64_t id : documentIds) {
            if (out.contains(id)) {
                continue;
            }
            auto single = getDocumentSnapshots(id);
            if (!single) {
                return single.error();
            }
            out.emplace(id, std::move(single).value());
        }
        return out;
    }

    /// Returns series_key values whose version count exceeds keepLatest using covering index
    /// idx_metadata_key_value without scanning documents. When limit > 0, stops after limit keys.
    virtual Result<std::vector<std::string>> findOverCapVersionSeries(std::size_t keepLatest,
                                                                      std::size_t limit = 0) {
        (void)keepLatest;
        (void)limit;
        return Error{ErrorCode::NotImplemented, "findOverCapVersionSeries"};
    }

    /// Move up to maxSnapshots legacy snapshot_id:<id>/snapshot_time:<id> metadata pairs into
    /// document_snapshots and delete them. Returns how many were moved; 0 means none remain.
    virtual Result<std::size_t> migrateLegacySnapshotKeys(std::size_t maxSnapshots) {
        (void)maxSnapshots;
        return Error{ErrorCode::NotImplemented, "migrateLegacySnapshotKeys"};
    }
    virtual Result<std::vector<std::string>> getSnapshots() = 0;
    virtual Result<std::vector<std::string>> getSnapshotLabels() = 0;

    /// Get derived snapshot info from document metadata for a given snapshot ID
    /// This aggregates info from documents with the specified snapshot_id in their metadata
    virtual Result<SnapshotInfo> getSnapshotInfo(const std::string& snapshotId) = 0;

    /// Batch get snapshot info for multiple IDs (replaces N+1 pattern)
    /// Returns map of snapshotId → SnapshotInfo for all found snapshots
    virtual Result<std::unordered_map<std::string, SnapshotInfo>>
    batchGetSnapshotInfo(const std::vector<std::string>& snapshotIds) = 0;

    // Session operations (PBI-082)
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsBySessionId(const std::string& sessionId) = 0;
    virtual Result<int64_t> countDocumentsBySessionId(const std::string& sessionId) = 0;
    virtual Result<void> removeSessionIdFromDocuments(const std::string& sessionId) = 0;
    virtual Result<int64_t> deleteDocumentsBySessionId(const std::string& sessionId) = 0;

    // Tag operations
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsByTags(const std::vector<std::string>& tags, bool matchAll = false) = 0;
    virtual Result<std::vector<std::string>> getDocumentTags(int64_t documentId) = 0;
    virtual Result<std::unordered_map<int64_t, std::vector<std::string>>>
    batchGetDocumentTags(std::span<const int64_t> documentIds) = 0;
    virtual Result<std::vector<std::string>> getAllTags() = 0;

    // Statistics
    virtual Result<int64_t> getDocumentCount() = 0;
    virtual Result<int64_t> getIndexedDocumentCount() = 0;          // Exact FTS5 row count
    virtual Result<int64_t> getContentExtractedDocumentCount() = 0; // New: content_extracted flag
    virtual Result<std::unordered_map<std::string, int64_t>> getDocumentCountsByExtension() = 0;
    // Count documents by extraction status
    virtual Result<int64_t> getDocumentCountByExtractionStatus(ExtractionStatus status) = 0;

    // Corpus statistics for adaptive search tuning (PBI: Adaptive Tuning Epic)
    virtual Result<storage::CorpusStats> getCorpusStats() = 0;

    /// Signal that corpus stats cache should be invalidated.
    /// Called by PostIngestQueue on batch completion, embedding updates, etc.
    /// This is a lightweight operation that just sets a flag - actual recomputation
    /// is deferred to the next getCorpusStats() call.
    virtual void signalCorpusStatsStale() = 0;

    virtual Result<bool> isDocumentImmutable(int64_t /*documentId*/) { return false; }
    virtual Result<bool> isPathImmutable(const std::string& /*path*/) { return false; }
    virtual Result<bool> hasActivePathProtection(const std::string& /*path*/) { return false; }

    /// Monotonic counter incremented on document/metadata mutations and TTL expiries.
    /// Used for O(1) ETag / conditional list checks.
    virtual uint64_t getChangeSequence() { return 0; }
    /// Lock-free hint indicating whether a known TTL expiry has elapsed and getChangeSequence()
    /// may perform a read query to refresh the next upcoming expiry.
    virtual bool hasElapsedExpiry() const { return false; }
    /// Non-blocking change sequence read that never touches SQLite. Returns std::nullopt when an
    /// elapsed TTL expiry requires an offloaded refresh via getChangeSequence().
    virtual std::optional<uint64_t> tryGetChangeSequence() const { return std::nullopt; }
    /// Returns the earliest known upcoming document expiry epoch (seconds), or 0 if none.
    virtual int64_t getNextExpiryEpoch() const { return 0; }
    /// Register a lightweight callback invoked outside internal locks when change sequence
    /// advances. Returns an opaque listener ID (0 if unsupported).
    virtual uint64_t addChangeListener(std::function<void(uint64_t)> /*callback*/) { return 0; }
    virtual void removeChangeListener(uint64_t /*listenerId*/) {}

    // Repositories without attempt fencing fail closed rather than publishing legacy readiness.
    virtual Result<EmbeddingDerivationToken> beginDocumentEmbeddingDerivation(const std::string&,
                                                                              const std::string&) {
        return Error{ErrorCode::NotImplemented, "Embedding derivation fencing unavailable"};
    }
    virtual Result<std::size_t>
    batchCompleteDocumentEmbeddingDerivations(const std::vector<EmbeddingDerivationToken>&,
                                              const std::string&) {
        return Error{ErrorCode::NotImplemented, "Embedding derivation fencing unavailable"};
    }

    // Embedding status operations
    virtual Result<void> updateDocumentEmbeddingStatus(int64_t documentId, bool hasEmbedding,
                                                       const std::string& modelId = "") = 0;
    virtual Result<void> updateDocumentEmbeddingStatusByHash(const std::string& hash,
                                                             bool hasEmbedding,
                                                             const std::string& modelId = "") = 0;
    virtual Result<void>
    batchUpdateDocumentEmbeddingStatusByHashes(const std::vector<std::string>& hashes,
                                               bool hasEmbedding,
                                               const std::string& modelId = "") = 0;
    virtual Result<void>
    batchCompleteDocumentEmbeddingsByHashes(const std::vector<std::string>& hashes,
                                            const std::string& modelId = "") = 0;
    virtual Result<void>
    reconcileDocumentEmbeddingStatusByHashes(const std::vector<std::string>& embeddedHashes,
                                             const std::string& modelId = "") = 0;
    virtual Result<bool> hasDocumentEmbeddingByHash(const std::string& hash) = 0;

    // Extraction status operations (avoid read-modify-write)
    virtual Result<void> updateDocumentExtractionStatus(int64_t documentId, bool contentExtracted,
                                                        ExtractionStatus status,
                                                        const std::string& error = "") = 0;

    // Repair status operations
    virtual Result<void> updateDocumentRepairStatus(const std::string& hash,
                                                    RepairStatus status) = 0;
    virtual Result<void> batchUpdateDocumentRepairStatuses(const std::vector<std::string>& hashes,
                                                           RepairStatus status) = 0;

    virtual Result<void> checkpointWal() = 0;
    // Path 1b: TRUNCATE-mode checkpoint. Takes exclusive access and blocks
    // readers/writers briefly, but returns the WAL to zero bytes. Use
    // sparingly — e.g., when WAL growth exceeds a watermark, or at shutdown
    // when no readers are expected.
    virtual Result<void> checkpointWalTruncate() = 0;

    // Path tree operations (PBI-051 scaffold)
    virtual Result<std::optional<PathTreeNode>> findPathTreeNode(int64_t parentId,
                                                                 std::string_view pathSegment) = 0;
    virtual Result<PathTreeNode> insertPathTreeNode(int64_t parentId, std::string_view pathSegment,
                                                    std::string_view fullPath) = 0;
    virtual Result<void> incrementPathTreeDocCount(int64_t nodeId, int64_t documentId) = 0;
    virtual Result<void> accumulatePathTreeCentroid(int64_t nodeId,
                                                    std::span<const float> embeddingValues) = 0;
    virtual Result<std::optional<PathTreeNode>>
    findPathTreeNodeByFullPath(std::string_view fullPath) = 0;
    virtual Result<std::vector<PathTreeNode>> listPathTreeChildren(std::string_view fullPath,
                                                                   std::size_t limit = 25) = 0;
    virtual Result<void> upsertPathTreeForDocument(const DocumentInfo& info, int64_t documentId,
                                                   bool isNewDocument,
                                                   std::span<const float> embeddingValues) = 0;
    virtual Result<void> upsertPathTreeForDocumentsBatch(
        std::span<const std::pair<const DocumentInfo*, int64_t>> items) {
        for (const auto& [info, documentId] : items) {
            if (!info) {
                continue;
            }
            auto r = upsertPathTreeForDocument(*info, documentId, true, std::span<const float>());
            if (!r) {
                return r;
            }
        }
        return Result<void>();
    }
    virtual Result<void> removePathTreeForDocument(const DocumentInfo& info, int64_t documentId,
                                                   std::span<const float> embeddingValues) = 0;

    // Tree-based document queries (PBI-043 integration)
    virtual Result<std::vector<DocumentInfo>>
    findDocumentsByPathTreePrefix(std::string_view pathPrefix, bool includeSubdirectories = true,
                                  int limit = 0) = 0;

    /// Attach explicit semantic tags to a directory node in path_tree_nodes (creating ancestor
    /// nodes as needed). Descendant documents inherit these tags without per-document duplication.
    virtual Result<void> setPathTreeNodeTags(std::string_view /*fullPath*/,
                                             const std::vector<std::string>& /*tags*/) {
        return Result<void>{};
    }

    /// Return directory nodes that hold documents or explicit tags along with their attached tags.
    virtual Result<std::vector<DirectoryTagEntry>>
    listPathTreeDirectoriesWithTags(std::size_t /*maxDirs*/ = 4096) {
        return std::vector<DirectoryTagEntry>{};
    }

    /// Resolve documents residing under any path_tree_nodes entry tagged with `tag`.
    virtual Result<std::vector<DocumentInfo>> findDocumentsByDirectoryTag(std::string_view /*tag*/,
                                                                          int /*limit*/ = 0) {
        return std::vector<DocumentInfo>{};
    }
    // Tree diff persistence (PBI-043)
    virtual Result<void> upsertTreeSnapshot(const TreeSnapshotRecord& record) = 0;
    virtual Result<std::optional<TreeSnapshotRecord>>
    getTreeSnapshot(std::string_view snapshotId) = 0;
    virtual Result<std::vector<TreeSnapshotRecord>> listTreeSnapshots(int limit = 100) = 0;
    virtual Result<int64_t> beginTreeDiff(const TreeDiffDescriptor& descriptor) = 0;
    virtual Result<void> appendTreeChanges(int64_t diffId,
                                           const std::vector<TreeChangeRecord>& changes) = 0;
    virtual Result<std::vector<TreeChangeRecord>> listTreeChanges(const TreeDiffQuery& query) = 0;
    virtual Result<void> finalizeTreeDiff(int64_t diffId, std::size_t changeCount,
                                          std::string_view status) = 0;
};

/**
 * @brief SQLite-based implementation of metadata repository
 */
class MetadataRepository : public IMetadataRepository {
public:
    enum class SchemaBootstrapMode {
        EnsureSchema,
        AssumeReady,
    };

    explicit MetadataRepository(ConnectionPool& pool, ConnectionPool* readPool = nullptr,
                                SchemaBootstrapMode schemaMode = SchemaBootstrapMode::EnsureSchema);
    ~MetadataRepository()
        override; // Defined in cpp to allow unique_ptr<CorpusStats> with forward decl
    void shutdown();

    // Document operations
    Result<int64_t> insertDocument(const DocumentInfo& info) override;

    /**
     * @brief Insert a document with metadata and snapshot in a single transaction.
     *
     * Combines insertDocument + setMetadataBatch + upsertTreeSnapshot into ONE
     * BEGIN IMMEDIATE transaction, reducing SQLite lock acquisitions from ~15-20
     * per document down to 1.  This is the primary optimization for multi-client
     * ingestion throughput.
     *
     * @param info          Document info to insert.
     * @param tags          Key-value metadata pairs (may be empty).
     * @param snapshot      Optional snapshot record; its ingestDocumentId is set
     *                      to the newly inserted docId internally.
     * @return The document ID (either newly inserted or existing).
     */
    Result<int64_t> insertDocumentWithMetadata(
        const DocumentInfo& info, const std::vector<std::pair<std::string, MetadataValue>>& tags,
        TreeSnapshotRecord* snapshot = nullptr, bool updatePathTreeInTransaction = false,
        bool initializePathSeriesInTransaction = false);

    /**
     * @brief Atomic compare-and-swap document + metadata + path-head insert in ONE transaction.
     *
     * Checks the current live (unexpired) head for @p info.filePath inside BEGIN IMMEDIATE:
     * - If @p expectHash == "none", fails with ErrorCode::Conflict when a live head exists.
     * - Otherwise fails with ErrorCode::Conflict when no live head exists or its sha256_hash
     *   differs from @p expectHash.
     * On match, inserts/updates the document row (refreshing expires_at even on content dedup),
     * writes metadata, and updates document_path_heads atomically before committing.
     */
    Result<int64_t> insertDocumentWithMetadataCas(
        const DocumentInfo& info, const std::vector<std::pair<std::string, MetadataValue>>& tags,
        const std::string& expectHash, TreeSnapshotRecord* snapshot = nullptr,
        bool updatePathTreeInTransaction = false, bool initializePathSeriesInTransaction = false,
        const std::optional<ActiveLeaseCap>& leaseCap = std::nullopt,
        bool enforcePathProtection = false);

    /**
     * @brief Insert multiple documents (+metadata/+snapshot/+path-tree) in ONE transaction.
     *
     * Coalesces N insertDocumentWithMetadata operations into a single BEGIN IMMEDIATE
     * transaction, amortizing per-document commit cost across the whole batch. All-or-nothing:
     * if any document fails, the entire transaction rolls back and an error is returned.
     *
     * @param items Documents to insert; each item's optional snapshot has its ingestDocumentId
     *              set internally to the corresponding new docId.
     * @return Insert outcomes in the same order as @p items.
     */
    Result<std::vector<DocumentInsertOutcome>>
    batchInsertDocumentsWithMetadata(std::vector<BatchDocumentInsert>& items);

    Result<std::optional<DocumentInfo>> getDocument(int64_t id) override;
    Result<std::optional<DocumentInfo>> getDocumentByHash(const std::string& hash) override;
    Result<void> updateDocument(const DocumentInfo& info) override;
    /// Replace one sync-selected document winner and its complete metadata map atomically.
    /// The document row and metadata keys either commit together or remain unchanged.
    /// Receiver-local extraction and repair status are preserved, not replicated.
    Result<void>
    replaceDocumentAndMetadata(const DocumentInfo& info,
                               const std::vector<std::pair<std::string, MetadataValue>>& metadata);
    Result<void> deleteDocument(int64_t id) override;
    Result<size_t> deleteDocumentsBatch(const std::vector<int64_t>& ids) override;

    /// Pre-delete counter snapshot for callers that delete a `documents` row directly in a
    /// coordinated SQLite transaction (e.g., `KnowledgeGraphStore::deleteDocumentGraphData`).
    struct ExternalDocumentDeleteSnapshot {
        int64_t documentId{0};
        bool found{false};
        uint64_t fileSize{0};
        uint64_t pathDepth{0};
        uint64_t cachedPathDepthMaxBefore{0};
        bool wasExtracted{false};
        bool wasIndexed{false};
        bool wasEmbedded{false};
        std::string fileExtension;
        std::string filePath;
        int64_t tagCountDelta{0};
        int64_t docsWithTagsDelta{0};
    };

    /// Capture document counters/tags before an external SQLite delete commits.
    ExternalDocumentDeleteSnapshot snapshotDocumentForExternalDelete(int64_t id);

    /// Synchronize cached counters, path/query/enumeration caches, and CorpusStats after an
    /// external SQLite transaction has deleted the document row described by @p snapshot.
    void notifyDocumentDeleted(const ExternalDocumentDeleteSnapshot& snapshot,
                               const std::string& fallbackFilePath = {});
    Result<size_t> updateDocumentsMimeBatch(
        const std::vector<std::pair<int64_t, std::string>>& idMimePairs) override;

    // Content operations
    Result<void> insertContent(const DocumentContent& content) override;
    Result<std::optional<DocumentContent>> getContent(int64_t documentId) override;
    /// Index-only existence check for document_content rows (avoids loading text blobs).
    Result<std::unordered_set<int64_t>> batchHasContent(std::span<const int64_t> documentIds);
    Result<void> updateContent(const DocumentContent& content) override;
    Result<void> deleteContent(int64_t documentId) override;
    Result<void> batchInsertContentAndIndex(const std::vector<BatchContentEntry>& entries) override;

    struct ContentCompressionStats {
        std::size_t rowsScanned{0};
        std::size_t rowsCompressed{0};
        std::uint64_t bytesBefore{0};
        std::uint64_t bytesAfter{0};
        bool cancelled{false};
    };

    /// Compress legacy uncompressed document_content rows (content_encoding = 0) in
    /// keyset-paginated batches. Preserves existing embeddings via the v52 trigger guard.
    Result<ContentCompressionStats>
    compressUncompressedContent(std::size_t batchSize = 500,
                                const std::function<bool()>& cancelRequested = {});

    /// Acknowledge actual KG completion only for the matching pending admission token.
    /// False means stale, missing, untracked, or already acknowledged; errors leave it pending.
    Result<bool> completeKnowledgeGraphEnrichment(int64_t documentId, const std::string& token);

    /// Batched KG completion acknowledgement in a single write transaction.
    Result<size_t>
    completeKnowledgeGraphEnrichmentBatch(std::span<const std::pair<int64_t, std::string>> items);

    // Metadata operations
    Result<void> setMetadata(int64_t documentId, const std::string& key,
                             const MetadataValue& value) override;
    Result<void> setMetadataBatch(
        const std::vector<std::tuple<int64_t, std::string, MetadataValue>>& entries) override;
    /**
     * @brief Atomic compare-and-swap metadata batch update inside BEGIN IMMEDIATE.
     *
     * Verifies every (key, expectedValue) pair in @p expectMetadata matches the current
     * metadata table rows for @p documentId before upserting @p updates. Fails with
     * ErrorCode::Conflict and rolls back if any expectation fails.
     */
    Result<void>
    setMetadataBatchCas(int64_t documentId,
                        const std::vector<std::pair<std::string, MetadataValue>>& updates,
                        const std::vector<std::pair<std::string, std::string>>& expectMetadata);
    Result<std::optional<MetadataValue>> getMetadata(int64_t documentId,
                                                     const std::string& key) override;
    Result<std::unordered_map<std::string, MetadataValue>>
    getAllMetadata(int64_t documentId) override;
    Result<void> removeMetadata(int64_t documentId, const std::string& key) override;
    Result<void>
    removeMetadataBatch(const std::vector<std::pair<int64_t, std::string>>& entries) override;

    // Relationship operations
    Result<int64_t> insertRelationship(const DocumentRelationship& relationship) override;
    Result<std::vector<DocumentRelationship>> getRelationships(int64_t documentId) override;
    Result<void> deleteRelationship(int64_t relationshipId) override;

    // Semantic duplicate persistence
    Result<int64_t> upsertSemanticDuplicateGroup(const SemanticDuplicateGroup& group) override;
    Result<void> replaceSemanticDuplicateGroupMembers(
        int64_t groupId, const std::vector<SemanticDuplicateGroupMember>& members) override;
    Result<std::optional<SemanticDuplicateGroup>>
    getSemanticDuplicateGroupByKey(const std::string& groupKey) override;
    Result<std::vector<SemanticDuplicateGroup>>
    listSemanticDuplicateGroups(int limit = 100) override;
    Result<std::unordered_map<int64_t, SemanticDuplicateGroupDetail>>
    getSemanticDuplicateGroupsForDocuments(std::span<const int64_t> documentIds) override;
    Result<void> updateSemanticDuplicateGroupStatus(const std::string& groupKey,
                                                    const std::string& status) override;

    // Search history operations
    Result<int64_t> insertSearchHistory(const SearchHistoryEntry& entry) override;
    /// Append one query to the local query log and keep only the newest `maxEntries` rows.
    /// Best effort: under write contention the entry is dropped rather than delaying the search
    /// that produced it. `maxEntries` of zero records nothing.
    Result<void> recordSearchQuery(const SearchHistoryEntry& entry, std::size_t maxEntries);
    Result<std::vector<SearchHistoryEntry>> getRecentSearches(int limit = 50) override;
    Result<int64_t> insertFeedbackEvent(const FeedbackEvent& event);
    Result<std::vector<FeedbackEvent>> getFeedbackEventsByTrace(const std::string& traceId,
                                                                int limit = 100);
    Result<std::vector<FeedbackEvent>> getRecentFeedbackEvents(int limit = 100);

    // Saved queries operations
    Result<int64_t> insertSavedQuery(const SavedQuery& query) override;
    Result<std::optional<SavedQuery>> getSavedQuery(int64_t id) override;
    Result<std::vector<SavedQuery>> getAllSavedQueries() override;
    Result<void> updateSavedQuery(const SavedQuery& query) override;
    Result<void> deleteSavedQuery(int64_t id) override;

    // Full-text search operations
    Result<void> indexDocumentContent(int64_t documentId, const std::string& title,
                                      const std::string& content,
                                      const std::string& contentType) override;
    Result<void> indexDocumentContentTrusted(int64_t documentId, const std::string& title,
                                             const std::string& content,
                                             const std::string& contentType) override;
    Result<void> removeFromIndex(int64_t documentId) override;
    bool grepTrigramIndexAvailable() override;
    bool grepTrigramHasCoverage() override;
    Result<void> indexGrepTrigrams(int64_t documentId, std::string_view sha256Hash,
                                   std::string_view bytes) override;
    Result<void> removeGrepTrigrams(int64_t documentId) override;
    Result<std::vector<GrepTrigramPending>> grepTrigramPending(std::size_t limit,
                                                               int64_t maxBytes) override;
    Result<std::unordered_map<int64_t, std::string>> grepTrigramCoverage() override;
    Result<std::optional<std::vector<int64_t>>>
    grepTrigramMatches(std::span<const std::string> literals) override;
    Result<std::vector<int64_t>> grepTrigramUncoveredIds(std::size_t limit) override;
    Result<size_t> removeFromIndexByHashBatch(const std::vector<std::string>& hashes) override;
    Result<bool> hasFtsEntry(int64_t documentId) override;
    Result<std::unordered_set<int64_t>> getFts5IndexedRowIdSet() override;
    /// Hashes of documents that have no document_content row (no extracted text).
    Result<std::unordered_set<std::string>> getDocumentHashesWithoutContent();
    Result<std::vector<int64_t>> getAllFts5IndexedDocumentIds() override;
    Result<SearchResults>
    search(const std::string& query, int limit = 50, int offset = 0,
           const std::optional<std::vector<int64_t>>& docIds = std::nullopt) override;

    /// Keyword search entry point. Same as search(), except that a natural-language query whose
    /// implicit-AND match returns less than a full page is rerun as a BM25-ranked OR over the
    /// same terms. YAMS_FTS_NL_OR_FALLBACK=0/1 overrides the default of either entry point.
    Result<SearchResults>
    searchKeyword(const std::string& query, int limit = 50, int offset = 0,
                  const std::optional<std::vector<int64_t>>& docIds = std::nullopt);

    /// Candidate-generation search entry point for internal hybrid/lexical pipelines.
    /// Identical to search(), except it skips the bounded COUNT(*) FTS5+JOIN query when a
    /// full page is returned (callers only consume the top-limit candidate rows).
    Result<SearchResults>
    searchCandidates(const std::string& query, int limit = 50, int offset = 0,
                     const std::optional<std::vector<int64_t>>& docIds = std::nullopt);

    /// Overload of searchCandidates() that explicitly controls whether sparse natural-language
    /// implicit-AND matches fall back to a BM25-ranked OR query (ABI-compatible with the 4-arg
    /// entry point above).
    Result<SearchResults> searchCandidates(const std::string& query, int limit, int offset,
                                           const std::optional<std::vector<int64_t>>& docIds,
                                           bool nlOrFallback);

    // Fuzzy search operations
    Result<SearchResults>
    fuzzySearch(const std::string& query, float minSimilarity = 0.7f, int limit = 50,
                const std::optional<std::vector<int64_t>>& docIds = std::nullopt) override;

    /**
     * @brief Add a term to the SymSpell fuzzy search index
     * Call during document ingest to populate the index incrementally.
     * @param term The term to add (filename, path component, keyword, etc.)
     * @param frequency How many times this term appears (default 1)
     */
    void addSymSpellTerm(std::string_view term, int64_t frequency = 1) override;
    void addSymSpellTerms(const std::vector<std::string>& terms) override;
    void addSymSpellTerms(const std::vector<std::pair<std::string, int64_t>>& terms) override;
    Result<void> tryAddSymSpellTerms(const std::vector<std::string>& terms) override;
    Result<void>
    tryAddSymSpellTerms(const std::vector<std::pair<std::string, int64_t>>& terms) override;

    /**
     * @brief Initialize SymSpell index (creates schema if needed)
     * Called automatically on first use.
     */
    Result<void> ensureSymSpellInitialized();

    // ==========================================================================
    // Term Statistics for IDF (Dense-First Retrieval)
    // ==========================================================================

    /**
     * @brief Get IDF scores for multiple terms in batch
     * More efficient than individual lookups for query processing.
     * @param terms Vector of terms to look up
     * @return Map of term -> IDF score (missing terms have IDF = 0)
     */
    [[nodiscard]] Result<std::unordered_map<std::string, float>>
    getTermIDFBatch(const std::vector<std::string>& terms);

    // Bulk operations
    Result<std::vector<DocumentInfo>> findDocumentsByHashPrefix(const std::string& hashPrefix,
                                                                std::size_t limit = 100) override;
    Result<std::vector<std::string>> findDistinctHashesByPrefix(const std::string& hashPrefix,
                                                                std::size_t limit = 2);
    Result<std::vector<DocumentInfo>>
    findDocumentsByExtension(const std::string& extension) override;
    Result<std::vector<DocumentInfo>>
    findDocumentsModifiedSince(std::chrono::system_clock::time_point since) override;

    // Snapshot operations (collections use generic metadata query via getMetadataValueCounts)
    Result<std::vector<DocumentInfo>>
    findDocumentsBySnapshot(const std::string& snapshotId) override;
    Result<std::vector<DocumentInfo>>
    findDocumentsBySnapshotLabel(const std::string& snapshotLabel) override;
    Result<std::vector<DocumentSnapshotEntry>> getDocumentSnapshots(int64_t documentId) override;
    Result<std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>>
    getDocumentSnapshotsBatch(std::span<const int64_t> documentIds) override;
    Result<std::vector<std::string>> findOverCapVersionSeries(std::size_t keepLatest,
                                                              std::size_t limit = 0) override;
    Result<std::size_t> migrateLegacySnapshotKeys(std::size_t maxSnapshots) override;

    Result<std::optional<DocumentInfo>> findDocumentByExactPath(const std::string& path) override;
    Result<std::vector<DocumentInfo>> queryDocuments(const DocumentQueryOptions& options) override;
    Result<int64_t> countDocuments(const DocumentQueryOptions& options) override;
    Result<std::vector<GrepCandidateProjection>>
    queryDocumentsForGrepCandidates(const DocumentQueryOptions& options) override;
    Result<std::vector<ListDocumentProjection>>
    queryDocumentsForListProjection(const DocumentQueryOptions& options);
    Result<std::vector<std::string>> getSnapshots() override;
    Result<std::vector<std::string>> getSnapshotLabels() override;
    Result<SnapshotInfo> getSnapshotInfo(const std::string& snapshotId) override;
    Result<std::unordered_map<std::string, SnapshotInfo>>
    batchGetSnapshotInfo(const std::vector<std::string>& snapshotIds) override;

    // Session operations (PBI-082)
    Result<std::vector<DocumentInfo>>
    findDocumentsBySessionId(const std::string& sessionId) override;
    Result<int64_t> countDocumentsBySessionId(const std::string& sessionId) override;
    Result<void> removeSessionIdFromDocuments(const std::string& sessionId) override;
    Result<int64_t> deleteDocumentsBySessionId(const std::string& sessionId) override;

    Result<std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>>
    getMetadataForDocuments(std::span<const int64_t> documentIds) override;
    Result<std::unordered_map<std::string, std::vector<MetadataValueCount>>>
    getMetadataValueCounts(const std::vector<std::string>& keys,
                           const DocumentQueryOptions& options) override;

    // Tag operations
    Result<std::vector<DocumentInfo>> findDocumentsByTags(const std::vector<std::string>& tags,
                                                          bool matchAll = false) override;
    Result<std::vector<std::string>> getDocumentTags(int64_t documentId) override;
    Result<std::unordered_map<int64_t, std::vector<std::string>>>
    batchGetDocumentTags(std::span<const int64_t> documentIds) override;
    Result<std::vector<std::string>> getAllTags() override;

    // Statistics
    Result<int64_t> getDocumentCount() override;
    Result<int64_t> getIndexedDocumentCount() override;          // Exact FTS5 indexed docs
    Result<int64_t> getContentExtractedDocumentCount() override; // New
    Result<int64_t> getEmbeddedDocumentCount();
    Result<std::unordered_map<std::string, int64_t>> getDocumentCountsByExtension() override;
    Result<int64_t> getDocumentCountByExtractionStatus(ExtractionStatus status) override;
    Result<storage::CorpusStats> getCorpusStats() override;
    void signalCorpusStatsStale() override;
    Result<bool> isDocumentImmutable(int64_t documentId) override;
    Result<bool> isPathImmutable(const std::string& path) override;
    Result<bool> hasActivePathProtection(const std::string& path) override;
    uint64_t getChangeSequence() override;
    bool hasElapsedExpiry() const override;
    std::optional<uint64_t> tryGetChangeSequence() const override;
    int64_t getNextExpiryEpoch() const override;
    uint64_t addChangeListener(std::function<void(uint64_t)> callback) override;
    void removeChangeListener(uint64_t listenerId) override;

    // Component-owned metrics (lock-free, updated on insert/delete)
    uint64_t getCachedDocumentCount() const noexcept {
        return cachedDocumentCount_.load(std::memory_order_relaxed);
    }
    uint64_t getCachedIndexedCount() const noexcept {
        return cachedIndexedCount_.load(std::memory_order_relaxed);
    }
    uint64_t getCachedExtractedCount() const noexcept {
        return cachedExtractedCount_.load(std::memory_order_relaxed);
    }
    uint64_t getCachedEmbeddedCount() const noexcept {
        return cachedEmbeddedCount_.load(std::memory_order_relaxed);
    }
    void initializeCounters(); // Called once during startup to sync with DB
    /// Lazy hydration: ensures counters reflect the DB before the first
    /// counter-mutating write on instances that never went through the
    /// DatabaseManager startup path (stateless CLI, tests).
    void ensureCountersInitialized() {
        if (!countersInitialized_.load(std::memory_order_acquire)) {
            initializeCounters();
        }
    }

    /// Warm the metadata value counts cache for common keys (best-effort, non-critical path)
    void warmValueCountsCache();

    /// Release idle SQLite page caches across write/read connection pools and SymSpell DB.
    /// Returns the number of SQLite handles whose page cache was released.
    std::size_t releaseIdleMemory();

    // Batch operations for search/grep performance (eliminates N queries → 1 query)
    Result<std::unordered_map<std::string, DocumentInfo>>
    batchGetDocumentsByHash(const std::vector<std::string>& hashes) override;

    Result<std::unordered_set<std::string>>
    getExistingDocumentHashes(const std::vector<std::string>& hashes);

    Result<std::unordered_map<int64_t, DocumentContent>>
    batchGetContent(const std::vector<int64_t>& documentIds) override;

    // Batch fetch content previews for list/snippet hydration without reading full blobs.
    virtual Result<std::unordered_map<int64_t, std::string>>
    batchGetContentPreview(const std::vector<int64_t>& documentIds, int maxChars, int maxDocs = 0);

    // Full-document FTS5 relevance for a fixed set of documents: -bm25(documents_fts, 1, 10) keyed
    // by sha256 hash, for each document matching any of `terms` (OR). Documents without a match
    // are absent. Terms are bare tokens.
    virtual Result<std::unordered_map<std::string, double>>
    bm25ForDocuments(const std::vector<std::string>& terms,
                     const std::vector<std::string>& documentHashes);

    /// Batch fetch documents with content previews in a single JOIN query.
    /// Combines batchGetDocumentsByHash + batchGetContentPreview into one DB round-trip.
    Result<std::unordered_map<std::string, std::pair<DocumentInfo, std::string>>>
    batchGetDocumentsWithContentPreview(const std::vector<std::string>& hashes,
                                        int maxPreviewChars);

    /// Batch fetch documents with content previews keyed by document id in a single JOIN query
    /// (chunked for SQLite bind-parameter limits). Avoids N+1 getDocument + getContent loops.
    Result<std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>>>
    batchGetDocumentsWithContentPreviewByIds(const std::vector<int64_t>& documentIds,
                                             int maxPreviewChars);

    // Embedding status operations
    /// Starts a new local attempt and invalidates previous readiness/tokens.
    /// Call before reading the input snapshot. Recipe must identify the full derivation policy.
    Result<EmbeddingDerivationToken>
    beginDocumentEmbeddingDerivation(const std::string& hash, const std::string& recipe) override;
    /// Returns false for stale, deleted, or already-completed attempts, without changing readiness.
    Result<bool> completeDocumentEmbeddingDerivation(const EmbeddingDerivationToken& token,
                                                     const std::string& modelId);
    Result<std::unordered_map<std::string, EmbeddingDerivationState>>
    batchGetDocumentEmbeddingDerivations(const std::vector<std::string>& hashes);
    /// Batch form of beginDocumentEmbeddingDerivation: one transaction, one token per known
    /// document (unknown or duplicate hashes are skipped), previous readiness invalidated.
    Result<std::vector<EmbeddingDerivationToken>>
    batchBeginDocumentEmbeddingDerivations(const std::vector<std::string>& hashes,
                                           const std::string& recipe);
    /// Classify ready matching recipes or mint new tokens atomically under the writer transaction.
    Result<EmbeddingDerivationAdmission> batchClassifyOrBeginEmbeddingDerivations(
        const std::vector<std::string>& hashes, const std::string& recipe, bool skipExisting,
        EmbeddingAdmissionPolicy policy = EmbeddingAdmissionPolicy::MatchRecipe);
    /// Update only still-pending matching attempts; success uses derivation completion instead.
    Result<std::size_t>
    batchUpdateEmbeddingDerivationRepairStatus(const std::vector<EmbeddingDerivationToken>& tokens,
                                               RepairStatus status);
    /// Batch form of completeDocumentEmbeddingDerivation: one transaction; returns how many
    /// tokens were still current and are now published. Stale tokens are skipped silently.
    Result<std::size_t>
    batchCompleteDocumentEmbeddingDerivations(const std::vector<EmbeddingDerivationToken>& tokens,
                                              const std::string& modelId) override;
    Result<void> updateDocumentEmbeddingStatus(int64_t documentId, bool hasEmbedding,
                                               const std::string& modelId = "") override;
    Result<void> updateDocumentEmbeddingStatusByHash(const std::string& hash, bool hasEmbedding,
                                                     const std::string& modelId = "") override;
    Result<void>
    batchUpdateDocumentEmbeddingStatusByHashes(const std::vector<std::string>& hashes,
                                               bool hasEmbedding,
                                               const std::string& modelId = "") override;
    Result<void> batchCompleteDocumentEmbeddingsByHashes(const std::vector<std::string>& hashes,
                                                         const std::string& modelId = "") override;
    Result<void>
    reconcileDocumentEmbeddingStatusByHashes(const std::vector<std::string>& embeddedHashes,
                                             const std::string& modelId = "") override;
    Result<bool> hasDocumentEmbeddingByHash(const std::string& hash) override;
    /// Hashes of documents whose embedding derivation is open: content changed under an embed,
    /// so any vector rows they still have describe superseded text and need re-embedding.
    Result<std::unordered_set<std::string>> getOpenEmbeddingDerivationHashes();

    // Extraction status operations (avoid read-modify-write)
    Result<void> updateDocumentExtractionStatus(int64_t documentId, bool contentExtracted,
                                                ExtractionStatus status,
                                                const std::string& error = "") override;
    Result<void>
    batchUpdateDocumentExtractionStatuses(const std::vector<ExtractionStatusUpdate>& updates);

    // Repair status operations
    Result<void> updateDocumentRepairStatus(const std::string& hash, RepairStatus status) override;
    Result<void> batchUpdateDocumentRepairStatuses(const std::vector<std::string>& hashes,
                                                   RepairStatus status) override;
    /// Resolve stale Processing embedding rows in one transaction, without consuming retry
    /// budget. Rows whose current derivation completed are reconciled to Completed; unfinished
    /// rows have their derivation generation rotated (invalidating old tokens) and return to
    /// Pending. Returns the number of rows returned to Pending.
    Result<std::size_t> resetStalledEmbeddingRepairs(std::int64_t staleBeforeEpoch);

    Result<void> checkpointWal() override;
    Result<void> checkpointWalTruncate() override;

    // Path tree operations (PBI-051 scaffold)
    Result<std::optional<PathTreeNode>> findPathTreeNode(int64_t parentId,
                                                         std::string_view pathSegment) override;
    Result<PathTreeNode> insertPathTreeNode(int64_t parentId, std::string_view pathSegment,
                                            std::string_view fullPath) override;
    Result<void> incrementPathTreeDocCount(int64_t nodeId, int64_t documentId) override;
    Result<void> accumulatePathTreeCentroid(int64_t nodeId,
                                            std::span<const float> embeddingValues) override;
    Result<std::optional<PathTreeNode>>
    findPathTreeNodeByFullPath(std::string_view fullPath) override;
    Result<std::vector<PathTreeNode>> listPathTreeChildren(std::string_view fullPath,
                                                           std::size_t limit = 25) override;
    Result<void> upsertPathTreeForDocument(const DocumentInfo& info, int64_t documentId,
                                           bool isNewDocument,
                                           std::span<const float> embeddingValues) override;
    Result<void> upsertPathTreeForDocumentsBatch(
        std::span<const std::pair<const DocumentInfo*, int64_t>> items) override;
    Result<void> removePathTreeForDocument(const DocumentInfo& info, int64_t documentId,
                                           std::span<const float> embeddingValues) override;

    // Tree-based document queries (PBI-043 integration)
    Result<std::vector<DocumentInfo>>
    findDocumentsByPathTreePrefix(std::string_view pathPrefix, bool includeSubdirectories = true,
                                  int limit = 0) override;
    Result<void> setPathTreeNodeTags(std::string_view fullPath,
                                     const std::vector<std::string>& tags) override;
    Result<std::vector<DirectoryTagEntry>>
    listPathTreeDirectoriesWithTags(std::size_t maxDirs = 4096) override;
    Result<std::vector<DocumentInfo>> findDocumentsByDirectoryTag(std::string_view tag,
                                                                  int limit = 0) override;

    // Tree diff persistence
    Result<void> upsertTreeSnapshot(const TreeSnapshotRecord& record) override;
    Result<std::optional<TreeSnapshotRecord>> getTreeSnapshot(std::string_view snapshotId) override;
    Result<std::vector<TreeSnapshotRecord>> listTreeSnapshots(int limit = 100) override;
    Result<int64_t> beginTreeDiff(const TreeDiffDescriptor& descriptor) override;
    Result<void> appendTreeChanges(int64_t diffId,
                                   const std::vector<TreeChangeRecord>& changes) override;
    Result<std::vector<TreeChangeRecord>> listTreeChanges(const TreeDiffQuery& query) override;
    Result<void> finalizeTreeDiff(int64_t diffId, std::size_t changeCount,
                                  std::string_view status) override;

    // --- Repair helpers (non-virtual, concrete-class only) ---

    /// One keyset window of the path-tree repair scan.
    ///
    /// A document is missing from the path tree when it is not linked (path_tree_node_documents)
    /// to the leaf node its file path normalizes to: the same leaf upsertPathTreeForDocument
    /// writes ("a//b/" -> "a/b"). A node for the path that only links another document (an
    /// older version) does not count. Documents whose path has no segments are never missing.
    struct PathTreeRepairWindow {
        /// Documents examined (at most the requested window).
        std::uint64_t scanned{0};
        /// Largest document id examined; the next window starts after it. Equals `afterId` when
        /// the window was empty.
        std::int64_t lastScannedId{0};
        /// Examined documents missing from the path tree, in id order.
        std::vector<std::int64_t> missingIds;
        /// Missing documents linked into the path tree (repairPathTreeWindow only).
        std::uint64_t repaired{0};
        /// Missing documents whose upsert failed and was rolled back (repairPathTreeWindow only).
        std::uint64_t failed{0};
        /// repairPathTreeWindow stopped early because `shouldAbort` returned true. `scanned`,
        /// `lastScannedId` and `missingIds` then cover only the documents handled before the
        /// stop, so resuming after `lastScannedId` revisits the rest.
        bool aborted{false};
    };

    /// Examine the next `windowSize` documents with id > `afterId` (in id order) and report the
    /// ones missing from the path tree. Read-only; bounded by the window, not by the number of
    /// misses.
    Result<PathTreeRepairWindow> scanPathTreeWindow(std::int64_t afterId, std::size_t windowSize);

    /// Like scanPathTreeWindow, and link every missing document into the path tree in one
    /// transaction. Each document's upsert runs under its own savepoint, so one failure is
    /// counted in `failed` and rolled back without aborting the rest of the window.
    /// `shouldAbort` is checked before every upsert; when it returns true the documents done so
    /// far are committed and the window is returned with `aborted` set.
    Result<PathTreeRepairWindow>
    repairPathTreeWindow(std::int64_t afterId, std::size_t windowSize,
                         const std::function<bool()>& shouldAbort = {});

    /// Count documents missing from the path tree under the same rule, walking the documents
    /// table window by window (dry runs).
    Result<uint64_t> countDocsMissingPathTree();

    void setKnowledgeGraphStore(std::shared_ptr<KnowledgeGraphStore> kgStore) {
        kgStore_.store(std::move(kgStore), std::memory_order_release);
    }

    using TreeDiffAppliedCallback =
        std::function<Result<void>(int64_t, const std::vector<TreeChangeRecord>&)>;

    void setGraphComponent(std::shared_ptr<yams::daemon::GraphComponent> graphComponent);

    struct DocumentPathRecordInput {
        const DocumentInfo* info{nullptr};
        int64_t documentId{0};
        const std::vector<std::pair<std::string, MetadataValue>>* metadata{nullptr};
    };

    bool supportsDocumentPaths() const { return hasDocumentPaths_; }
    [[nodiscard]] bool hasLegacyPathlessDocs() const noexcept {
        return hasLegacyPathlessDocs_.load(std::memory_order_acquire);
    }
    Result<void>
    recordDocumentPath(const DocumentInfo& info, int64_t documentId,
                       const std::vector<std::pair<std::string, MetadataValue>>& metadata);
    Result<void> recordDocumentPathsBatch(std::span<const DocumentPathRecordInput> entries);
    Result<void> retireDocumentPath(const std::string& path);
    Result<std::optional<int64_t>> getPathHeadRevision(const std::string& path);
    Result<std::vector<DocumentInfo>> getDocumentPathReferences(int64_t documentId);
    /// Batch version of getDocumentPathReferences emptiness check: returns the subset of
    /// `documentIds` that still have at least one live path reference.
    Result<std::unordered_set<int64_t>>
    getReferencedDocumentIds(std::span<const int64_t> documentIds);
    Result<std::optional<std::unordered_map<std::string, MetadataValue>>>
    getDocumentPathMetadata(const std::string& path, int64_t documentId);
    struct ListHydrationOptions {
        bool includeMetadata{false};
        bool tagsOnly{false};
        bool includeSnippets{false};
        int previewMaxChars{256};
    };

    struct ListHydrationBatch {
        std::vector<std::optional<std::unordered_map<std::string, MetadataValue>>> pathMetadata;
        std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>
            fallbackMetadata;
        std::unordered_map<int64_t, std::string> contentPreviews;
        bool pathMetadataFailed{false};
        bool snippetFetchFailed{false};
    };

    Result<ListHydrationBatch>
    hydrateListDocumentsBatch(const std::vector<std::pair<std::string, int64_t>>& items,
                              const ListHydrationOptions& options);

    Result<std::vector<std::optional<std::unordered_map<std::string, MetadataValue>>>>
    getDocumentPathMetadataBatch(const std::vector<std::pair<std::string, int64_t>>& items);
    /// Apply metadata changes to every live location of a document. A location's metadata is
    /// authoritative for path-aware tag and metadata filters, so updates written only to the
    /// metadata table stay invisible there. A value sets the key; nullopt removes it.
    Result<void> applyDocumentPathMetadata(
        int64_t documentId,
        const std::vector<std::pair<std::string, std::optional<std::string>>>& changes);
    /// Set the file name and extension of a document's live location at `path`. Path-aware
    /// listings read these from the location, not from the documents row.
    Result<void> setDocumentPathName(int64_t documentId, const std::string& path,
                                     const std::string& fileName, const std::string& fileExtension);

    std::shared_ptr<KnowledgeGraphStore> getKnowledgeGraphStore() const {
        return kgStore_.load(std::memory_order_acquire);
    }

private:
    friend struct MetadataRepositoryTestAccess;
    class ContentBatchOps;
    class DocumentCommitPipeline;
    struct InlineContentBatchDelta {
        uint64_t newlyExtracted{0};
        uint64_t newlyIndexed{0};
        uint64_t invalidatedEmbeddings{0};
        uint64_t metadataWrites{0};
        std::vector<int64_t> indexedDocIds;
    };
    Result<InlineContentBatchDelta>
    applyInlineContentEntriesInTransaction(Database& db,
                                           const std::vector<BatchContentEntry>& entries);
    void applyInlineContentPostCommit(const InlineContentBatchDelta& delta);

    ConnectionPool& pool_;
    ConnectionPool* readPool_{nullptr};
    bool hasPathIndexing_{false};
    bool hasDocumentPaths_{false};
    bool hasExpiresAt_{false};
    bool pathFtsAvailable_{false};
    // Conservative fast-path flags for documentPathQueryCte(): initialized at startup and latched
    // to true whenever a write inserts a legacy pathless document or creates/advances a historical
    // version at an existing path. While false, empty UNION ALL branches are omitted safely.
    mutable std::atomic<bool> hasLegacyPathlessDocs_{true};
    mutable std::atomic<bool> hasHistoricalPathVersions_{true};
    mutable std::atomic<bool> hasActivePathProtections_{true};
    void noteMetadataKeyWritten(std::string_view key) const noexcept {
        if (key == kImmutableMetadataKey || key == kLockedKeysMetadataKey) {
            hasActivePathProtections_.store(true, std::memory_order_release);
        }
    }
    yams::features::AtomicSharedPtr<KnowledgeGraphStore>
        kgStore_;                                     // PBI-043: tree diff KG integration
    TreeDiffAppliedCallback treeDiffAppliedCallback_; // PBI-009: centralized graph ops hook

    // Component-owned metrics (updated on insert/delete, read by DaemonMetrics)
    // -1 unknown, 0 absent, 1 present: whether the grep trigram table exists in this database.
    std::atomic<int> grepTrigramAvailable_{-1};
    // -1 unknown, 0 empty, 1 non-empty: whether grep_trigram_coverage has at least one row.
    mutable std::atomic<int> grepTrigramHasCoverage_{-1};
    mutable std::atomic<uint64_t> grepTrigramVersion_{0};

    struct GrepCandidatesCache {
        std::mutex mutex;
        uint64_t changeSeq{0};
        bool usePathLocations{false};
        bool currentPathsOnly{false};
        bool excludeBinaryMimeTypes{false};
        std::vector<GrepCandidateProjection> items;
        bool valid{false};
    };
    mutable GrepCandidatesCache grepCandidatesCache_;
    mutable std::mutex grepCandidatesRefreshMutex_;

    struct GrepTrigramUncoveredCache {
        std::mutex mutex;
        std::mutex refreshMutex;
        uint64_t changeSeq{0};
        uint64_t trigramVersion{0};
        std::size_t limit{0};
        std::vector<int64_t> ids;
        bool valid{false};
    };
    mutable GrepTrigramUncoveredCache grepTrigramUncoveredCache_;
    mutable std::atomic<uint64_t> cachedDocumentCount_{0};
    mutable std::atomic<uint64_t> cachedIndexedCount_{0};
    mutable std::atomic<uint64_t> cachedExtractedCount_{0};
    mutable std::atomic<uint64_t> cachedEmbeddedCount_{0};
    mutable std::atomic<uint64_t> cachedTotalSizeBytes_{0};
    mutable std::atomic<uint64_t> cachedTagCount_{0};
    mutable std::atomic<uint64_t> cachedDocsWithTags_{0};
    mutable std::atomic<uint64_t> cachedCodeDocCount_{0};
    mutable std::atomic<uint64_t> cachedProseDocCount_{0};
    mutable std::atomic<uint64_t> cachedBinaryDocCount_{0};
    mutable std::atomic<uint64_t> cachedPathDepthSum_{0};
    mutable std::atomic<uint64_t> cachedPathDepthMax_{0};
    mutable std::mutex extensionStatsMutex_;
    mutable std::unordered_map<std::string, int64_t> cachedExtensionCounts_;
    mutable std::atomic<bool> countersInitialized_{false};

    // Legacy makeSelect removed; callers now use sql::QuerySpec to build SELECTs

    // SymSpell fuzzy search (SQLite-backed)
    // Note: SymSpellSearch stores a raw sqlite3* that must remain valid for its lifetime.
    // Use a dedicated Database handle instead of leasing from the shared pool; holding a pooled
    // connection here can starve tests and single-connection daemon configurations.
    mutable std::mutex symspellInitMutex_;
    mutable std::unique_ptr<Database> symspellDb_;
    mutable std::unique_ptr<search::SymSpellSearch> symspellIndex_;
    mutable std::atomic<bool> symspellInitialized_{false};
    mutable std::atomic<bool> symspellSchemaReady_{false};

    struct PathCacheEntry {
        std::string path;
        DocumentInfo document;
    };

    // Lock-free read-mostly path cache snapshot with approximate LRU metadata
    struct PathCacheSnapshot {
        struct Entry {
            DocumentInfo doc;
            uint64_t lastHitSeq{0};
            uint64_t insertedSeq{0};
        };
        std::unordered_map<std::string, Entry> data;
        std::chrono::steady_clock::time_point timestamp{std::chrono::steady_clock::now()};
        uint64_t buildSeq{0};
    };
    mutable yams::features::AtomicSharedPtr<PathCacheSnapshot> pathCacheSnapshot_{
        std::make_shared<PathCacheSnapshot>()};
    std::size_t pathCacheCapacity_ = 1024;
    struct PathCacheWriteBuffer {
        struct Op {
            DocumentInfo doc;
            std::string erasePath;
            bool erase{false};
        };
        std::vector<Op> pending;
        std::mutex mutex;
        std::atomic<std::size_t> size{0};
    };
    static constexpr std::size_t kPathCacheFlushThreshold = 32;
    mutable PathCacheWriteBuffer pathCacheWriteBuffer_{};

    struct QueryCacheEntry {
        std::shared_ptr<const SearchResults> results;
        std::chrono::steady_clock::time_point timestamp{};
        uint64_t hits{0};
    };
    using QueryCacheMap = std::unordered_map<std::string, QueryCacheEntry>;
    static constexpr std::chrono::seconds kQueryCacheTtl{300};
    static constexpr std::size_t kQueryCacheCapacity = 512;
    mutable yams::features::AtomicSharedPtr<QueryCacheMap> queryCacheSnapshot_{
        std::make_shared<QueryCacheMap>()};
    mutable std::mutex queryCacheMutex_;

    // CorpusStats cache (invalidated on document changes, TTL 30s base)
    mutable std::unique_ptr<storage::CorpusStats> cachedCorpusStats_;
    mutable std::chrono::steady_clock::time_point corpusStatsCachedAt_{};
    mutable uint64_t corpusStatsDocCount_{0}; // docCount at cache time for change detection
    mutable std::shared_mutex corpusStatsMutex_;
    mutable std::atomic<bool> corpusStatsStale_{false}; // Signal-based invalidation flag
    mutable std::atomic<uint64_t> corpusStatsStaleSignals_{0};
    mutable std::atomic<uint64_t> corpusStatsStaleRedundantSignals_{0};
    static constexpr std::chrono::seconds kCorpusStatsTtl{30}; // Base TTL

    // Enumeration cache (snapshots, collections, tags) with signal-based invalidation
    struct EnumerationCache {
        std::vector<std::string> snapshots;
        std::vector<std::string> snapshotLabels;
        std::vector<std::string> collections;
        std::vector<std::string> tags;
        std::chrono::steady_clock::time_point cachedAt{};
        uint64_t metadataChangeCount{0};
    };
    mutable std::unique_ptr<EnumerationCache> cachedEnumerations_;
    mutable std::shared_mutex enumerationCacheMutex_;
    // Starts at 1 so every valid change_seq is non-zero and 0 unambiguously means "unset".
    mutable std::atomic<uint64_t> metadataChangeCounter_{1};
    mutable std::atomic<int64_t> nextExpiryEpoch_{0};
    mutable std::mutex nextExpiryRefreshMutex_;
    mutable std::mutex leaseCapMutex_;
    mutable std::mutex changeListenersMutex_;
    std::unordered_map<uint64_t, std::function<void(uint64_t)>> changeListeners_;
    std::atomic<uint64_t> nextChangeListenerId_{1};
    std::atomic<std::size_t> changeListenerCount_{0};
    void bumpChangeSequence(uint64_t delta = 1) const;
    void noteDocumentExpiry(const std::optional<std::chrono::sys_seconds>& expiresAt) const;
    void refreshNextExpiryEpochLocked(int64_t nowEpoch);
    static constexpr std::chrono::seconds kEnumerationCacheTtl{60};

    // Value counts cache (for getMetadataValueCounts)
    struct MetadataValueCountsCache {
        using CacheValue =
            std::pair<std::chrono::steady_clock::time_point,
                      std::unordered_map<std::string, std::vector<MetadataValueCount>>>;
        std::unordered_map<std::string, CacheValue> entries;
        uint64_t metadataChangeCount{0};
    };
    static constexpr std::chrono::seconds kValueCountsCacheTtl{120};
    mutable std::unique_ptr<MetadataValueCountsCache> cachedValueCounts_;
    mutable std::shared_mutex valueCountsCacheMutex_;

    // Exact cache for unfiltered countDocuments() calls, indexed by
    // (usePathLocations << 2) | (currentPathsOnly << 1) | includeExpired and
    // invalidated on every metadataChangeCounter_ bump (including TTL expiry).
    struct UnfilteredCountCacheEntry {
        uint64_t changeSequence{0};
        int64_t count{0};
        bool valid{false};
    };
    mutable std::array<UnfilteredCountCacheEntry, 8> unfilteredCountCache_{};
    mutable std::mutex unfilteredCountCacheMutex_;
    mutable std::mutex unfilteredCountRefreshMutex_;

    std::string generateValueCountsCacheKey(const std::vector<std::string>& keys,
                                            const DocumentQueryOptions& options) const;

    // Approximate LRU hit recording (lock-free ring of path hashes)
    mutable std::unique_ptr<std::atomic<uint64_t>[]> hitRing_;
    mutable std::once_flag hitRingInitOnce_{};
    mutable std::size_t hitRingSize_{0};
    mutable std::atomic<uint64_t> hitSeq_{0};
    mutable std::size_t hitRingMask_{0};
    mutable std::atomic<uint64_t> globalSeq_{0};

    // Helper methods for row mapping
    DocumentInfo mapDocumentRow(const Statement& stmt) const;
    ListDocumentProjection mapListProjectionRow(const Statement& stmt) const;
    const char* documentColumnList(bool qualified) const;

    Result<std::optional<DocumentInfo>>
    getDocumentByCondition(Database& db, std::string_view condition,
                           const std::function<Result<void>(Statement&)>& binder) const;

    Result<std::vector<DocumentInfo>>
    queryDocumentsBySpec(Database& db, const sql::QuerySpec& spec,
                         const std::function<Result<void>(Statement&)>& binder) const;

    Result<int64_t> queryTotalSizeBytesForInitialization();
    Result<std::unordered_map<std::string, int64_t>> queryExtensionCountsForInitialization();
    Result<std::pair<int64_t, int64_t>> queryPathDepthStatsForInitialization();
    Result<std::pair<int64_t, int64_t>> queryTagStatsForInitialization();
    void applyInitializedExtensionCounts(std::unordered_map<std::string, int64_t> counts);
    void logInitializedCounters() const;
    void debugCheckInitializedCounters() const;

    // Internal helpers that accept an existing Database& to avoid nested connection acquisition
    // These are used within executeQuery lambdas to prevent deadlock when sub-queries are needed
    Result<std::optional<DocumentInfo>> getDocumentInternal(Database& db, int64_t id);
    Result<std::unordered_map<std::string, MetadataValue>>
    getAllMetadataInternal(Database& db, int64_t documentId);

    std::optional<DocumentInfo> lookupPathCache(const std::string& normalizedPath) const;
    void storePathCache(const DocumentInfo& info) const;
    void invalidatePathCache(const std::string& filePath) const;
    void invalidatePathCache(const std::vector<std::string>& filePaths) const;
    void flushPathCacheBuffer() const;
    void recordPathHit(const std::string& normalizedPath) const;
    void ensurePathHitRingInitialized() const;
    void updateQueryCache(const std::string& key, const SearchResults& results) const;
    Result<SearchResults> searchFullText(const std::string& query, int limit, int offset,
                                         const std::optional<std::vector<int64_t>>& docIds,
                                         bool nlOrFallbackByDefault, bool computeTotalCount = true);
    void invalidateQueryCache() const;
    std::optional<std::vector<int64_t>> getCachedFtsIndexedIds() const;
    void setCachedFtsIndexedIds(const std::vector<int64_t>& docIds) const;
    void noteFtsIndexedId(int64_t docId) const;
    void noteFtsIndexedIds(std::span<const int64_t> docIds) const;
    void eraseFtsIndexedId(int64_t docId) const;
    void eraseFtsIndexedIds(std::span<const int64_t> docIds) const;

    mutable std::shared_mutex ftsIndexedIdsCacheMutex_;
    mutable std::vector<int64_t> ftsIndexedIdsCache_;
    mutable std::atomic<bool> ftsIndexedIdsCacheReady_{false};

    // Batched search_history buffer so high-QPS read-only search workloads do not commit a
    // SQLite write transaction on every search RPC (which advances WalIndexHdr and resets
    // every reader's 32 MiB page cache). Flushed on batch/age threshold, getRecentSearches(),
    // and shutdown().
    void flushPendingSearchHistory();
    mutable std::mutex searchHistoryFlushMutex_;
    mutable std::mutex searchHistoryMutex_;
    std::vector<SearchHistoryEntry> pendingSearchHistory_;
    std::size_t pendingSearchHistoryMaxEntries_{0};
    std::chrono::steady_clock::time_point lastSearchHistoryFlush_{std::chrono::steady_clock::now()};

    // Helper method to execute queries on a pool with retry for lock errors.
    // Emits detailed timing when YAMS_METADATA_TRACE=1:
    //   - acquire_ms: pool connection acquisition latency
    //   - query_ms: function execution latency on the acquired connection
    //   - total_ms: attempt total latency
    template <typename T, typename Fn>
    requires std::invocable<Fn&, Database&> &&
             std::convertible_to<std::invoke_result_t<Fn&, Database&>, Result<T>>
    Result<T> executeQueryOnPool(ConnectionPool& pool, std::string_view route, Fn&& func) {
        // Retry lock errors with exponential backoff.
        // IMPORTANT: std::this_thread::sleep_for() blocks the calling worker thread,
        // so aggressive retries cause system-wide starvation when all WorkCoordinator
        // threads are sleeping in retry loops simultaneously.

        // Thread-local RNG for jitter to avoid thundering herd
        thread_local std::mt19937 rng(std::random_device{}());

        const std::string_view opTag = current_metadata_op();
        const auto retryPolicy =
            storage::sqlite_retry::metadataRepositoryQueryRetryPolicy(route, opTag);
        const ConnectionPriority priority = (route == "read" && opTag.starts_with("client_"))
                                                ? ConnectionPriority::High
                                                : ConnectionPriority::Normal;

        for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
            const auto attemptStart = std::chrono::steady_clock::now();
            const auto acquireStart = attemptStart;
            auto connResult = pool.acquire(std::chrono::milliseconds(30000), priority, opTag);
            const auto acquireEnd = std::chrono::steady_clock::now();
            const auto acquireMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(acquireEnd - acquireStart)
                    .count();
            const auto acquireUs =
                std::chrono::duration_cast<std::chrono::microseconds>(acquireEnd - acquireStart)
                    .count();

            if (!connResult) {
                auto op = current_metadata_op();
                const auto& acquireError = connResult.error();
                const bool shutdownAcquire =
                    acquireError.code == ErrorCode::OperationCancelled ||
                    acquireError.code == ErrorCode::SystemShutdown ||
                    (acquireError.code == ErrorCode::InvalidState &&
                     acquireError.message.find("shut down") != std::string::npos);
                const auto now = std::chrono::steady_clock::now();
                const auto totalMs =
                    std::chrono::duration_cast<std::chrono::milliseconds>(now - attemptStart)
                        .count();
                const auto totalUs =
                    std::chrono::duration_cast<std::chrono::microseconds>(now - attemptStart)
                        .count();
                detail::logPoolAcquireFailure(route, op, attempt + 1, acquireMs, acquireUs, totalMs,
                                              totalUs, shutdownAcquire, acquireError.message);
                return Error{acquireError};
            }

            Result<T> result;
            long long queryMs = 0;
            long long queryUs = 0;
            long long releaseUs = 0;
            long long totalMs = 0;
            long long totalUs = 0;
            {
                auto conn = std::move(connResult).value();
                conn->touch();

                const auto queryStart = std::chrono::steady_clock::now();
                try {
                    result = std::invoke(func, **conn);
                } catch (const std::exception& e) {
                    result = Error{ErrorCode::DatabaseError, e.what()};
                }
                const auto queryEnd = std::chrono::steady_clock::now();
                queryMs =
                    std::chrono::duration_cast<std::chrono::milliseconds>(queryEnd - queryStart)
                        .count();
                queryUs =
                    std::chrono::duration_cast<std::chrono::microseconds>(queryEnd - queryStart)
                        .count();
            }
            const auto releaseEnd = std::chrono::steady_clock::now();
            releaseUs =
                std::chrono::duration_cast<std::chrono::microseconds>(releaseEnd - attemptStart)
                    .count() -
                acquireUs - queryUs;
            if (releaseUs < 0) {
                releaseUs = 0;
            }
            totalMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(releaseEnd - attemptStart)
                    .count();
            totalUs =
                std::chrono::duration_cast<std::chrono::microseconds>(releaseEnd - attemptStart)
                    .count();

            // Observability must never discard a committed result or cause the operation to retry.
            try {
                if (metadata_trace_enabled()) {
                    detail::logPoolQueryTrace(
                        route, current_metadata_op(), attempt + 1, acquireMs, acquireUs, queryMs,
                        queryUs, releaseUs, totalMs, totalUs, result.has_value(),
                        result.has_value() ? std::string_view{}
                                           : std::string_view{result.error().message});
                }
            } catch (...) {
                std::fputs("MetadataRepository: query trace unavailable\n", stderr);
            }

            if (result.has_value()) {
                try {
                    if (attempt > 0) {
                        detail::logPoolRetrySuccess(route, attempt);
                    }
                } catch (...) {
                    std::fputs("MetadataRepository: retry success trace unavailable\n", stderr);
                }
                // NRVO / implicit move transfers the payload without an allocating copy.
                return result;
            }

            // The scoped connection above has been returned to the pool before retry backoff.
            // Holding the single write connection while sleeping would serialize unrelated
            // writes behind this failed attempt and amplify WriteCoordinator queue waits.

            // Policy / client precondition errors (PermissionDenied, Conflict, ResourceExhausted,
            // InvalidArgument, NotFound) are deterministic and must never be misclassified as
            // transient SQLite lock contention (e.g., error text mentioning "locked" metadata).
            const auto errCode = result.error().code;
            const bool isDeterministicPolicyError =
                errCode == ErrorCode::PermissionDenied || errCode == ErrorCode::Conflict ||
                errCode == ErrorCode::ResourceExhausted || errCode == ErrorCode::InvalidArgument ||
                errCode == ErrorCode::NotFound;
            bool isLockError = !isDeterministicPolicyError &&
                               storage::sqlite_retry::isBusyOrLockedMessage(result.error().message);
            // Only FOREIGN KEY constraint failures can be transient (a referenced row may
            // not have committed yet on a concurrent connection). UNIQUE / NOT NULL / CHECK /
            // PRIMARY KEY failures are deterministic and never succeed on retry, so retrying
            // them only burns the budget and backs up the WriteCoordinator queue.
            bool isRetryable = !isDeterministicPolicyError &&
                               (isLockError || storage::sqlite_retry::isTransientConstraintMessage(
                                                   result.error().message));

            if (!isRetryable || attempt == retryPolicy.maxRetries - 1) {
                // Non-retryable error or final attempt - report and return error
                if (isLockError) {
                    reportDbLockError();
                }
                // Always log operation context for constraint errors (helps debugging)
                detail::logPoolFinalError(route, current_metadata_op(), attempt + 1, isRetryable,
                                          result.error().message);
                return Error{result.error()};
            }

            // Exponential backoff with jitter (±25%), capped per operation.
            int baseDelayMs =
                std::min(retryPolicy.baseDelayMs * (1 << attempt), retryPolicy.maxDelayMs);
            int jitter = static_cast<int>(baseDelayMs * 0.25);
            std::uniform_int_distribution<int> dist(-jitter, jitter);
            int delayMs = baseDelayMs + dist(rng);
            if (metadata_trace_enabled()) {
                detail::logPoolRetrySleep(route, current_metadata_op(), attempt + 1, delayMs,
                                          isLockError);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        }

        // Should never reach here, but satisfy compiler
        return Error{ErrorCode::DatabaseError, "executeQueryOnPool: unexpected retry loop exit"};
    }

    template <typename T, typename Fn>
    requires std::invocable<Fn&, Database&> &&
             std::convertible_to<std::invoke_result_t<Fn&, Database&>, Result<T>>
    Result<T> executeReadQuery(Fn&& func) {
        ConnectionPool& readPool = (readPool_ != nullptr) ? *readPool_ : pool_;
        if (current_metadata_op().empty()) {
            MetadataOpScope opScope("read_query");
            return executeQueryOnPool<T>(readPool, "read", std::forward<Fn>(func));
        }
        return executeQueryOnPool<T>(readPool, "read", std::forward<Fn>(func));
    }

    // An untagged write is named after its calling method, so pool waits, traces and timeout
    // holder lists say which repository operation queued for the single write connection.
    template <typename T, typename Fn>
    requires std::invocable<Fn&, Database&> &&
             std::convertible_to<std::invoke_result_t<Fn&, Database&>, Result<T>>
    Result<T> executeWriteQuery(Fn&& func,
                                std::source_location caller = std::source_location::current()) {
        ensureCountersInitialized();
        if (current_metadata_op().empty()) {
            MetadataOpScope opScope(caller.function_name());
            return executeQueryOnPool<T>(pool_, "write", std::forward<Fn>(func));
        }
        return executeQueryOnPool<T>(pool_, "write", std::forward<Fn>(func));
    }

    /// Best-effort write: single attempt with no retries. If the database is locked,
    /// the operation is dropped rather than blocking the calling thread. Used for
    /// non-critical telemetry like feedback events where write contention would
    /// otherwise starve worker threads under concurrent load.
    template <typename T, typename Fn>
    requires std::invocable<Fn&, Database&> &&
             std::convertible_to<std::invoke_result_t<Fn&, Database&>, Result<T>>
    Result<T> executeBestEffortWrite(Fn&& func) {
        const bool hasExistingOp = !current_metadata_op().empty();
        std::string_view prevOp{};
        if (!hasExistingOp) {
            prevOp = detail::metadata_op_tag;
            detail::metadata_op_tag = "best_effort_write";
        }

        constexpr auto kBestEffortAcquireTimeout = std::chrono::milliseconds(5);
        const auto start = std::chrono::steady_clock::now();
        auto connResult = pool_.acquire(kBestEffortAcquireTimeout, ConnectionPriority::Normal,
                                        current_metadata_op());
        if (!connResult) {
            if (metadata_trace_enabled()) {
                const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                         std::chrono::steady_clock::now() - start)
                                         .count();
                detail::logBestEffortWriteTrace(true, totalMs, false, connResult.error().message);
            }
            if (!hasExistingOp) {
                detail::metadata_op_tag = prevOp;
            }
            return Error{connResult.error()};
        }

        auto conn = std::move(connResult).value();
        conn->touch();

        Result<T> result;
        try {
            result = std::invoke(func, **conn);
        } catch (const std::exception& e) {
            result = Error{ErrorCode::DatabaseError, e.what()};
        }

        if (metadata_trace_enabled()) {
            const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - start)
                                     .count();
            detail::logBestEffortWriteTrace(
                false, totalMs, result.has_value(),
                result.has_value() ? std::string_view{} : std::string_view{result.error().message});
        }

        if (!hasExistingOp) {
            detail::metadata_op_tag = prevOp;
        }

        if (result.has_value()) {
            if constexpr (std::is_void_v<T>) {
                return Result<void>();
            } else {
                return result.value();
            }
        }
        return Error{result.error()};
    }

    template <typename T, typename Fn>
    requires std::invocable<Fn&, Database&> &&
             std::convertible_to<std::invoke_result_t<Fn&, Database&>, Result<T>>
    Result<T> executeQuery(Fn&& func,
                           std::source_location caller = std::source_location::current()) {
        return executeWriteQuery<T>(std::forward<Fn>(func), caller);
    }
};

namespace test {
std::string buildNaturalLanguageFts5QueryForTest(std::string_view query, bool useOr,
                                                 bool autoPrefix, bool autoPhrase);
bool isLikelyNaturalLanguageQueryForTest(std::string_view query);
} // namespace test

/**
 * @brief Transaction helper for atomic metadata operations
 */
class MetadataTransaction {
public:
    explicit MetadataTransaction(MetadataRepository& repo);
    ~MetadataTransaction();

    // Non-copyable, non-movable
    MetadataTransaction(const MetadataTransaction&) = delete;
    MetadataTransaction& operator=(const MetadataTransaction&) = delete;
    MetadataTransaction(MetadataTransaction&&) = delete;
    MetadataTransaction& operator=(MetadataTransaction&&) = delete;

    /**
     * @brief Get reference to repository for operations within transaction
     */
    MetadataRepository& repository() { return repo_; }

private:
    MetadataRepository& repo_;
};

} // namespace yams::metadata

// Concept compliance check for compile-time guarantees
static_assert(yams::metadata::FullMetadataStore<yams::metadata::MetadataRepository>);
