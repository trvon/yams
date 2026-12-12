#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <random>
#include <span>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <yams/common/time_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/metadata/path_utils.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>
#include <yams/search/symspell_search.h>
#include <yams/storage/corpus_stats.h>
#include <yams/storage/sqlite_retry.h>

// Phase 2: MetadataRepository refactor - ADR-0004
// Using result helpers for reduced error handling boilerplate
#include "repository/result_helpers.hpp"

// Phase 5: CrudOps for generic CRUD operations (ADR-0004)
#include "repository/corpus_stats_ops.hpp"
#include "repository/crud_ops.hpp"
#include "repository/document_paths.h"
#include "repository/document_query_filters.hpp"
#include "repository/metadata_value_count_ops.hpp"
#include "repository/metadata_write_helpers.hpp"
#include "repository/transaction_helpers.hpp"

namespace yams::metadata {

// Import result helpers for cleaner error handling (ADR-0004 Phase 2)
using repository::addIntParam;
using repository::appendDocumentQueryFilters;
using repository::applyCorpusStatsOnlineOverlay;
using repository::beginTransaction;
using repository::beginTransactionWithRetry;
using repository::BindParam;
using repository::calculateExtensionBucketCounts;
using repository::classifyExtensionBucket;
using repository::commitOrRollback;
using repository::CorpusStatsOverlayInput;
using repository::ExtensionBucket;
using repository::rollbackIgnoringErrors;
using repository::runMetadataValueCountQuery;
using repository::scope_exit;

namespace {
std::chrono::sys_seconds nowSysSeconds() {
    return std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
}

Result<int64_t> queryExactFtsIndexedDocumentCount(Database& db) {
    auto stmtResult = db.prepare("SELECT COUNT(*) FROM documents_fts_docsize");
    if (!stmtResult) {
        spdlog::debug("MetadataRepository: documents_fts_docsize unavailable, falling back to "
                      "documents_fts COUNT(*): {}",
                      stmtResult.error().message);
        stmtResult = db.prepare("SELECT COUNT(*) FROM documents_fts");
        if (!stmtResult) {
            return stmtResult.error();
        }
    }

    auto stmt = std::move(stmtResult).value();
    auto stepResult = stmt.step();
    if (!stepResult) {
        return stepResult.error();
    }
    if (!stepResult.value()) {
        return int64_t{0};
    }
    return stmt.getInt64(0);
}

SemanticDuplicateGroup mapSemanticDuplicateGroupRow(const Statement& stmt) {
    SemanticDuplicateGroup group;
    group.id = stmt.getInt64(0);
    group.groupKey = stmt.getString(1);
    group.algorithmVersion = stmt.getString(2);
    group.status = stmt.getString(3);
    group.reviewState = stmt.getString(4);
    if (!stmt.isNull(5))
        group.canonicalDocumentId = stmt.getInt64(5);
    group.memberCount = stmt.getInt64(6);
    group.maxPairScore = stmt.getDouble(7);
    if (!stmt.isNull(8))
        group.threshold = stmt.getDouble(8);
    group.evidenceJson = stmt.isNull(9) ? "" : stmt.getString(9);
    group.setCreatedAt(stmt.getInt64(10));
    group.setUpdatedAt(stmt.getInt64(11));
    group.setLastComputedAt(stmt.getInt64(12));
    return group;
}

SemanticDuplicateGroupMember mapSemanticDuplicateGroupMemberRow(const Statement& stmt) {
    SemanticDuplicateGroupMember member;
    member.id = stmt.getInt64(0);
    member.groupId = stmt.getInt64(1);
    member.documentId = stmt.getInt64(2);
    member.role = stmt.getString(3);
    if (!stmt.isNull(4))
        member.similarityToCanonical = stmt.getDouble(4);
    if (!stmt.isNull(5))
        member.titleOverlap = stmt.getDouble(5);
    if (!stmt.isNull(6))
        member.pathOverlap = stmt.getDouble(6);
    if (!stmt.isNull(7))
        member.pairScore = stmt.getDouble(7);
    member.decision = stmt.getString(8);
    member.reason = stmt.isNull(9) ? "" : stmt.getString(9);
    member.setCreatedAt(stmt.getInt64(10));
    member.setUpdatedAt(stmt.getInt64(11));
    return member;
}

Result<void> bindOptionalInt64(Statement& stmt, int index, const std::optional<int64_t>& value) {
    if (value.has_value()) {
        return stmt.bind(index, *value);
    }
    return stmt.bind(index, nullptr);
}

Result<void> bindOptionalDouble(Statement& stmt, int index, const std::optional<double>& value) {
    if (value.has_value()) {
        return stmt.bind(index, *value);
    }
    return stmt.bind(index, nullptr);
}

Result<void> bindNullableText(Statement& stmt, int index, std::string_view value) {
    if (value.empty()) {
        return stmt.bind(index, nullptr);
    }
    return stmt.bind(index, value);
}

Result<void> bindSemanticDuplicateGroupMemberInsert(Statement& stmt, int64_t groupId,
                                                    const SemanticDuplicateGroupMember& member) {
    YAMS_TRY(stmt.bind(1, groupId));
    YAMS_TRY(stmt.bind(2, member.documentId));
    YAMS_TRY(stmt.bind(3, member.role));
    YAMS_TRY(bindOptionalDouble(stmt, 4, member.similarityToCanonical));
    YAMS_TRY(bindOptionalDouble(stmt, 5, member.titleOverlap));
    YAMS_TRY(bindOptionalDouble(stmt, 6, member.pathOverlap));
    YAMS_TRY(bindOptionalDouble(stmt, 7, member.pairScore));
    YAMS_TRY(stmt.bind(8, member.decision));
    YAMS_TRY(bindNullableText(stmt, 9, member.reason));
    YAMS_TRY(stmt.bind(10, member.createdAt));
    YAMS_TRY(stmt.bind(11, member.updatedAt));
    return Result<void>();
}

constexpr const char* kDocumentColumnListNew =
    "id, file_path, file_name, file_extension, file_size, sha256_hash, mime_type, "
    "created_time, modified_time, indexed_time, content_extracted, extraction_status, "
    "extraction_error, path_prefix, reverse_path, path_hash, parent_hash, path_depth, "
    "repair_status, repair_attempted_at, repair_attempts, expires_at";

constexpr const char* kDocumentColumnListNewNoExpires =
    "id, file_path, file_name, file_extension, file_size, sha256_hash, mime_type, "
    "created_time, modified_time, indexed_time, content_extracted, extraction_status, "
    "extraction_error, path_prefix, reverse_path, path_hash, parent_hash, path_depth, "
    "repair_status, repair_attempted_at, repair_attempts, NULL as expires_at";

constexpr const char* kDocumentColumnListCompat =
    "id, file_path, file_name, file_extension, file_size, sha256_hash, mime_type, "
    "created_time, modified_time, indexed_time, content_extracted, extraction_status, "
    "extraction_error, NULL as path_prefix, '' as reverse_path, '' as path_hash, '' as "
    "parent_hash, 0 as path_depth, 'pending' as repair_status, NULL as repair_attempted_at, "
    "0 as repair_attempts, NULL as expires_at";

constexpr const char* kDocumentColumnListNewQualified =
    "documents.id, documents.file_path, documents.file_name, documents.file_extension, "
    "documents.file_size, documents.sha256_hash, documents.mime_type, documents.created_time, "
    "documents.modified_time, documents.indexed_time, documents.content_extracted, "
    "documents.extraction_status, documents.extraction_error, documents.path_prefix, "
    "documents.reverse_path, documents.path_hash, documents.parent_hash, documents.path_depth, "
    "documents.repair_status, documents.repair_attempted_at, documents.repair_attempts, "
    "documents.expires_at";

constexpr const char* kDocumentColumnListNewQualifiedNoExpires =
    "documents.id, documents.file_path, documents.file_name, documents.file_extension, "
    "documents.file_size, documents.sha256_hash, documents.mime_type, documents.created_time, "
    "documents.modified_time, documents.indexed_time, documents.content_extracted, "
    "documents.extraction_status, documents.extraction_error, documents.path_prefix, "
    "documents.reverse_path, documents.path_hash, documents.parent_hash, documents.path_depth, "
    "documents.repair_status, documents.repair_attempted_at, documents.repair_attempts, "
    "NULL as expires_at";

constexpr const char* kDocumentColumnListCompatQualified =
    "documents.id, documents.file_path, documents.file_name, documents.file_extension, "
    "documents.file_size, documents.sha256_hash, documents.mime_type, documents.created_time, "
    "documents.modified_time, documents.indexed_time, documents.content_extracted, "
    "documents.extraction_status, documents.extraction_error, NULL as path_prefix, '' as "
    "reverse_path, '' as path_hash, '' as parent_hash, 0 as path_depth, 'pending' as "
    "repair_status, NULL as repair_attempted_at, 0 as repair_attempts, NULL as expires_at";

// Qualified with alias "d" for JOIN queries that alias documents as d
constexpr const char* kDocumentColumnListAliasD =
    "d.id, d.file_path, d.file_name, d.file_extension, d.file_size, d.sha256_hash, "
    "d.mime_type, d.created_time, d.modified_time, d.indexed_time, d.content_extracted, "
    "d.extraction_status, d.extraction_error, d.path_prefix, d.reverse_path, d.path_hash, "
    "d.parent_hash, d.path_depth, d.repair_status, d.repair_attempted_at, d.repair_attempts, "
    "d.expires_at";

std::string buildInList(size_t count) {
    std::string list;
    list.reserve(count * 2 + 2);
    list += '(';
    const char* separator = "";
    for (size_t i = 0; i < count; ++i) {
        list += separator;
        separator = ",";
        list += '?';
    }
    list += ')';
    return list;
}

template <typename RowT, typename RowMapper, typename RowVisitor>
Result<std::vector<RowT>> executePreparedVectorQuery(Database& db, const std::string& sql,
                                                     const std::vector<BindParam>& params,
                                                     RowMapper&& mapRow, RowVisitor&& onRow) {
    auto stmtResult = db.prepare(sql);
    if (!stmtResult) {
        return stmtResult.error();
    }

    Statement stmt = std::move(stmtResult).value();
    int index = 1;
    for (const auto& param : params) {
        Result<void> bindResult;
        if (param.type == BindParam::Type::Text) {
            bindResult = stmt.bind(index, param.text);
        } else {
            bindResult = stmt.bind(index, param.integer);
        }
        if (!bindResult) {
            return bindResult.error();
        }
        ++index;
    }

    std::vector<RowT> rows;
    while (true) {
        auto stepResult = stmt.step();
        if (!stepResult) {
            return stepResult.error();
        }
        if (!stepResult.value())
            break;

        RowT row = mapRow(stmt);
        onRow(row);
        rows.push_back(std::move(row));
    }

    return rows;
}

template <typename RowT, typename RowMapper>
Result<std::vector<RowT>> executePreparedVectorQuery(Database& db, const std::string& sql,
                                                     const std::vector<BindParam>& params,
                                                     RowMapper&& mapRow) {
    return executePreparedVectorQuery<RowT>(db, sql, params, std::forward<RowMapper>(mapRow),
                                            [](RowT&) {});
}

uint64_t clampNonNegativeCount(int64_t value) {
    return static_cast<uint64_t>(std::max<int64_t>(value, 0));
}

void storeNonNegativeCount(std::atomic<uint64_t>& target, int64_t value) {
    target.store(clampNonNegativeCount(value), std::memory_order_release);
}

} // namespace

bool metadata_trace_enabled() {
    static std::atomic<int> cached{-1};
    int v = cached.load(std::memory_order_relaxed);
    if (v >= 0) {
        return v == 1;
    }
    static std::mutex envMutex;
    bool enabled = false;
    {
        std::lock_guard<std::mutex> lock(envMutex);
        const char* env = std::getenv("YAMS_METADATA_TRACE"); // NOLINT(concurrency-mt-unsafe)
        enabled = env && *env && std::string_view(env) != "0";
    }
    cached.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

namespace detail {

void logPoolAcquireFailure(std::string_view route, std::string_view op, int attempt,
                           long long acquireMs, long long acquireUs, long long totalMs,
                           long long totalUs, bool shutdownAcquire, std::string_view errorMessage) {
    const std::string_view opLabel = op.empty() ? std::string_view("(unknown)") : op;
    if (metadata_trace_enabled()) {
        spdlog::warn("MetadataRepository::executeQueryOnPool route='{}' op='{}' attempt={} "
                     "acquire_ms={} acquire_us={} query_ms=0 query_us=0 release_us=0 "
                     "total_ms={} total_us={} ok=false error='{}'",
                     route, opLabel, attempt, acquireMs, acquireUs, totalMs, totalUs, errorMessage);
    }
    if (shutdownAcquire) {
        spdlog::debug("MetadataRepository::executeQueryOnPool route='{}' op='{}' "
                      "acquire cancelled during shutdown: {}",
                      route, opLabel, errorMessage);
    } else {
        spdlog::error("MetadataRepository::executeQueryOnPool route='{}' op='{}' "
                      "acquire error: {}",
                      route, opLabel, errorMessage);
    }
}

void logPoolQueryTrace(std::string_view route, std::string_view op, int attempt,
                       long long acquireMs, long long acquireUs, long long queryMs,
                       long long queryUs, long long releaseUs, long long totalMs, long long totalUs,
                       bool ok, std::string_view errorMessage) {
    const std::string_view opLabel = op.empty() ? std::string_view("(unknown)") : op;
    if (ok) {
        spdlog::info("MetadataRepository::executeQueryOnPool route='{}' op='{}' attempt={} "
                     "acquire_ms={} acquire_us={} query_ms={} query_us={} release_us={} "
                     "total_ms={} total_us={} ok=true",
                     route, opLabel, attempt, acquireMs, acquireUs, queryMs, queryUs, releaseUs,
                     totalMs, totalUs);
    } else {
        spdlog::info("MetadataRepository::executeQueryOnPool route='{}' op='{}' attempt={} "
                     "acquire_ms={} acquire_us={} query_ms={} query_us={} release_us={} "
                     "total_ms={} total_us={} ok=false error='{}'",
                     route, opLabel, attempt, acquireMs, acquireUs, queryMs, queryUs, releaseUs,
                     totalMs, totalUs, errorMessage);
    }
}

void logPoolRetrySuccess(std::string_view route, int attempt) {
    spdlog::debug("MetadataRepository::executeQueryOnPool route='{}' succeeded after {} retries",
                  route, attempt);
}

void logPoolFinalError(std::string_view route, std::string_view op, int attempt, bool isRetryable,
                       std::string_view errorMessage) {
    const std::string_view opLabel = op.empty() ? std::string_view("(unknown)") : op;
    if (isRetryable || metadata_trace_enabled()) {
        spdlog::warn("MetadataRepository::executeQueryOnPool route='{}' op='{}' error: {}", route,
                     opLabel, errorMessage);
    }
    spdlog::error("MetadataRepository::executeQueryOnPool route='{}' op='{}' "
                  "attempts={} connection error: {}",
                  route, opLabel, attempt, errorMessage);
}

void logPoolRetrySleep(std::string_view route, std::string_view op, int attempt, int delayMs,
                       bool isLockError) {
    const std::string_view opLabel = op.empty() ? std::string_view("(unknown)") : op;
    spdlog::info("MetadataRepository::executeQueryOnPool retry route='{}' op='{}' attempt={} "
                 "sleep_ms={} retryable=true lock_error={}",
                 route, opLabel, attempt, delayMs, isLockError);
}

void logBestEffortWriteTrace(bool acquireFailed, long long totalMs, bool ok,
                             std::string_view errorMessage) {
    if (acquireFailed) {
        spdlog::warn("MetadataRepository::executeBestEffortWrite acquire_ms={} total_ms={} "
                     "ok=false error='{}'",
                     totalMs, totalMs, errorMessage);
    } else if (ok) {
        spdlog::info("MetadataRepository::executeBestEffortWrite total_ms={} ok=true", totalMs);
    } else {
        spdlog::info("MetadataRepository::executeBestEffortWrite total_ms={} ok=false error='{}'",
                     totalMs, errorMessage);
    }
}

} // namespace detail

const char* MetadataRepository::documentColumnList(bool qualified) const {
    if (qualified) {
        if (!hasPathIndexing_) {
            return kDocumentColumnListCompatQualified;
        }
        return hasExpiresAt_ ? kDocumentColumnListNewQualified
                             : kDocumentColumnListNewQualifiedNoExpires;
    }
    if (!hasPathIndexing_) {
        return kDocumentColumnListCompat;
    }
    return hasExpiresAt_ ? kDocumentColumnListNew : kDocumentColumnListNewNoExpires;
}

Result<std::optional<DocumentInfo>> MetadataRepository::getDocumentByCondition(
    Database& db, std::string_view condition,
    const std::function<Result<void>(Statement&)>& binder) const {
    using yams::metadata::sql::QuerySpec;
    QuerySpec spec{};
    spec.table = "documents";
    spec.columns = {documentColumnList(false)};
    spec.conditions = {std::string(condition)};
    if (hasExpiresAt_) {
        spec.conditions.emplace_back(
            "(expires_at IS NULL OR expires_at > CAST(strftime('%s', 'now') AS INTEGER))");
    }

    YAMS_TRY_UNWRAP(cachedStmt, db.prepareCached(yams::metadata::sql::buildSelect(spec)));
    auto& stmt = *cachedStmt;
    if (binder) {
        YAMS_TRY(binder(stmt));
    }
    YAMS_TRY_UNWRAP(hasRow, stmt.step());

    if (!hasRow) {
        return std::optional<DocumentInfo>{};
    }
    return std::optional<DocumentInfo>{mapDocumentRow(stmt)};
}

Result<std::vector<DocumentInfo>> MetadataRepository::queryDocumentsBySpec(
    Database& db, const sql::QuerySpec& spec,
    const std::function<Result<void>(Statement&)>& binder) const {
    auto stmtResult = db.prepare(sql::buildSelect(spec));
    if (!stmtResult)
        return stmtResult.error();

    Statement stmt = std::move(stmtResult).value();
    if (binder) {
        auto bindResult = binder(stmt);
        if (!bindResult)
            return bindResult.error();
    }

    std::vector<DocumentInfo> result;
    while (true) {
        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();
        if (!stepResult.value())
            break;

        result.push_back(mapDocumentRow(stmt));
    }

    return result;
}

std::optional<DocumentInfo>
MetadataRepository::lookupPathCache(const std::string& normalizedPath) const {
    YAMS_ZONE_SCOPED_N("MetadataRepo::lookupPathCache");
    auto snap = std::atomic_load_explicit(&pathCacheSnapshot_, std::memory_order_acquire);
    if (!snap)
        return std::nullopt;
    if (auto it = snap->data.find(normalizedPath); it != snap->data.end()) {
        if (it->second.doc.expiresAt.has_value()) {
            const auto now = std::chrono::time_point_cast<std::chrono::seconds>(
                std::chrono::system_clock::now());
            if (*it->second.doc.expiresAt <= now) {
                return std::nullopt;
            }
        }
        // Record a hit approximately (lock-free ring), then return copy of doc
        recordPathHit(normalizedPath);
        return it->second.doc;
    }
    return std::nullopt;
}

void MetadataRepository::storePathCache(const DocumentInfo& info) const {
    {
        std::lock_guard<std::mutex> lock(pathCacheWriteBuffer_.mutex);
        pathCacheWriteBuffer_.pending.push_back(
            PathCacheWriteBuffer::Op{.doc = info, .erasePath = {}, .erase = false});
    }
    auto pending = pathCacheWriteBuffer_.size.fetch_add(1, std::memory_order_relaxed) + 1;
    if (pending >= kPathCacheFlushThreshold) {
        flushPathCacheBuffer();
    }
}

void MetadataRepository::invalidatePathCache(const std::string& filePath) const {
    invalidatePathCache(std::vector<std::string>{filePath});
}

void MetadataRepository::invalidatePathCache(const std::vector<std::string>& filePaths) const {
    if (filePaths.empty()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(pathCacheWriteBuffer_.mutex);
        for (const auto& path : filePaths) {
            if (path.empty()) {
                continue;
            }
            pathCacheWriteBuffer_.pending.push_back(
                PathCacheWriteBuffer::Op{.doc = {}, .erasePath = path, .erase = true});
        }
    }
    pathCacheWriteBuffer_.size.fetch_add(filePaths.size(), std::memory_order_relaxed);
    flushPathCacheBuffer();
}

void MetadataRepository::ensurePathHitRingInitialized() const {
    std::call_once(hitRingInitOnce_, [this]() {
        constexpr std::size_t ringSize = 4096; // power of two
        hitRing_ = std::make_unique<std::atomic<uint64_t>[]>(ringSize);
        hitRingSize_ = ringSize;
        hitRingMask_ = ringSize - 1;
        for (std::size_t i = 0; i < ringSize; ++i) {
            hitRing_[i].store(0, std::memory_order_relaxed);
        }
    });
}

void MetadataRepository::recordPathHit(const std::string& normalizedPath) const {
    ensurePathHitRingInitialized();
    uint64_t h = std::hash<std::string>{}(normalizedPath);
    auto idx = hitSeq_.fetch_add(1, std::memory_order_relaxed) & hitRingMask_;
    hitRing_[idx].store(h, std::memory_order_relaxed);
}

void MetadataRepository::flushPathCacheBuffer() const {
    YAMS_ZONE_SCOPED_N("MetadataRepo::flushPathCacheBuffer");
    if (pathCacheWriteBuffer_.size.load(std::memory_order_acquire) == 0)
        return;
    std::vector<PathCacheWriteBuffer::Op> batch;
    {
        std::lock_guard<std::mutex> lock(pathCacheWriteBuffer_.mutex);
        if (pathCacheWriteBuffer_.pending.empty())
            return;
        batch = std::move(pathCacheWriteBuffer_.pending);
        pathCacheWriteBuffer_.pending.clear();
        pathCacheWriteBuffer_.size.store(0, std::memory_order_relaxed);
    }

    ensurePathHitRingInitialized();

    auto old = std::atomic_load_explicit(&pathCacheSnapshot_, std::memory_order_acquire);
    auto updated = std::make_shared<PathCacheSnapshot>(*old);

    const auto endSeq = hitSeq_.load(std::memory_order_relaxed);
    const std::size_t toFold = static_cast<std::size_t>(std::min<uint64_t>(hitRingSize_, endSeq));
    if (toFold > 0 && !updated->data.empty()) {
        std::unordered_map<uint64_t, uint64_t> hitSeqByHash;
        hitSeqByHash.reserve(toFold);
        for (std::size_t i = 0; i < toFold; ++i) {
            const uint64_t h =
                hitRing_[(endSeq - 1 - i) & hitRingMask_].load(std::memory_order_relaxed);
            if (h == 0)
                continue;
            hitSeqByHash.try_emplace(h, endSeq - i);
        }
        if (!hitSeqByHash.empty()) {
            for (auto& kv : updated->data) {
                const uint64_t kh = std::hash<std::string>{}(kv.first);
                if (auto it = hitSeqByHash.find(kh); it != hitSeqByHash.end()) {
                    kv.second.lastHitSeq = it->second;
                }
            }
        }
    }

    uint64_t lastSeq = updated->buildSeq;
    for (const auto& op : batch) {
        const auto gseq = globalSeq_.fetch_add(1, std::memory_order_relaxed);
        lastSeq = gseq;
        if (op.erase) {
            updated->data.erase(op.erasePath);
            continue;
        }
        auto& entry = updated->data[op.doc.filePath];
        entry.doc = op.doc;
        if (entry.insertedSeq == 0)
            entry.insertedSeq = gseq;
    }

    if (updated->data.size() > pathCacheCapacity_) {
        std::vector<std::pair<std::string, PathCacheSnapshot::Entry*>> entries;
        entries.reserve(updated->data.size());
        for (auto& kv : updated->data) {
            entries.emplace_back(kv.first, &kv.second);
        }
        std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) {
            if (a.second->lastHitSeq != b.second->lastHitSeq)
                return a.second->lastHitSeq < b.second->lastHitSeq;
            return a.second->insertedSeq < b.second->insertedSeq;
        });
        const auto need = updated->data.size() - pathCacheCapacity_;
        for (std::size_t i = 0; i < need && i < entries.size(); ++i) {
            updated->data.erase(entries[i].first);
        }
    }

    updated->timestamp = std::chrono::steady_clock::now();
    if (!batch.empty())
        updated->buildSeq = lastSeq;
    std::atomic_store_explicit(&pathCacheSnapshot_, std::move(updated), std::memory_order_release);
}

void MetadataRepository::invalidateQueryCache() const {
    std::lock_guard<std::mutex> lock(queryCacheMutex_);
    std::atomic_store_explicit(&queryCacheSnapshot_, std::make_shared<QueryCacheMap>(),
                               std::memory_order_release);
}

std::optional<std::vector<int64_t>> MetadataRepository::getCachedFtsIndexedIds() const {
    if (!ftsIndexedIdsCacheReady_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }

    std::shared_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    return ftsIndexedIdsCache_;
}

void MetadataRepository::setCachedFtsIndexedIds(const std::vector<int64_t>& docIds) const {
    std::unique_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    ftsIndexedIdsCache_ = docIds;
    std::sort(ftsIndexedIdsCache_.begin(), ftsIndexedIdsCache_.end());
    ftsIndexedIdsCache_.erase(std::unique(ftsIndexedIdsCache_.begin(), ftsIndexedIdsCache_.end()),
                              ftsIndexedIdsCache_.end());
    ftsIndexedIdsCache_.shrink_to_fit();
    ftsIndexedIdsCacheReady_.store(true, std::memory_order_release);
}

void MetadataRepository::noteFtsIndexedId(int64_t docId) const {
    if (!ftsIndexedIdsCacheReady_.load(std::memory_order_acquire)) {
        return;
    }
    std::unique_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    auto it = std::lower_bound(ftsIndexedIdsCache_.begin(), ftsIndexedIdsCache_.end(), docId);
    if (it == ftsIndexedIdsCache_.end() || *it != docId) {
        ftsIndexedIdsCache_.insert(it, docId);
    }
}

void MetadataRepository::noteFtsIndexedIds(std::span<const int64_t> docIds) const {
    if (docIds.empty() || !ftsIndexedIdsCacheReady_.load(std::memory_order_acquire)) {
        return;
    }
    std::vector<int64_t> sorted(docIds.begin(), docIds.end());
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());

    std::unique_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    if (ftsIndexedIdsCache_.empty()) {
        ftsIndexedIdsCache_ = std::move(sorted);
        return;
    }
    if (sorted.front() > ftsIndexedIdsCache_.back()) {
        ftsIndexedIdsCache_.insert(ftsIndexedIdsCache_.end(), sorted.begin(), sorted.end());
        return;
    }
    std::vector<int64_t> merged;
    merged.reserve(ftsIndexedIdsCache_.size() + sorted.size());
    std::set_union(ftsIndexedIdsCache_.begin(), ftsIndexedIdsCache_.end(), sorted.begin(),
                   sorted.end(), std::back_inserter(merged));
    ftsIndexedIdsCache_.swap(merged);
}

void MetadataRepository::eraseFtsIndexedId(int64_t docId) const {
    if (!ftsIndexedIdsCacheReady_.load(std::memory_order_acquire)) {
        return;
    }
    std::unique_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    auto it = std::lower_bound(ftsIndexedIdsCache_.begin(), ftsIndexedIdsCache_.end(), docId);
    if (it != ftsIndexedIdsCache_.end() && *it == docId) {
        ftsIndexedIdsCache_.erase(it);
    }
}

void MetadataRepository::eraseFtsIndexedIds(std::span<const int64_t> docIds) const {
    if (docIds.empty() || !ftsIndexedIdsCacheReady_.load(std::memory_order_acquire)) {
        return;
    }
    std::vector<int64_t> sorted(docIds.begin(), docIds.end());
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());

    std::unique_lock<std::shared_mutex> lock(ftsIndexedIdsCacheMutex_);
    std::size_t write = 0;
    std::size_t dropIdx = 0;
    for (std::size_t read = 0; read < ftsIndexedIdsCache_.size(); ++read) {
        const int64_t id = ftsIndexedIdsCache_[read];
        while (dropIdx < sorted.size() && sorted[dropIdx] < id) {
            ++dropIdx;
        }
        if (dropIdx < sorted.size() && sorted[dropIdx] == id) {
            continue;
        }
        ftsIndexedIdsCache_[write++] = id;
    }
    ftsIndexedIdsCache_.resize(write);
}

std::size_t MetadataRepository::releaseIdleMemory() {
    std::size_t released = pool_.releaseIdleMemory();
    if (readPool_ != nullptr && readPool_ != &pool_) {
        released += readPool_->releaseIdleMemory();
    }
    if (symspellInitialized_.load(std::memory_order_acquire)) {
        std::unique_lock<std::mutex> lock(symspellInitMutex_, std::try_to_lock);
        if (lock.owns_lock() && symspellDb_) {
            if (sqlite3* raw = symspellDb_->rawHandle()) {
                if (sqlite3_db_release_memory(raw) == SQLITE_OK) {
                    ++released;
                }
            }
        }
    }
    return released;
}

void MetadataRepository::updateQueryCache(const std::string& key,
                                          const SearchResults& results) const {
    std::lock_guard<std::mutex> lock(queryCacheMutex_);
    auto snapshot = std::atomic_load_explicit(&queryCacheSnapshot_, std::memory_order_acquire);
    if (!snapshot) {
        snapshot = std::make_shared<QueryCacheMap>();
    }
    auto updated = std::make_shared<QueryCacheMap>(*snapshot);
    QueryCacheEntry entry;
    entry.results = std::make_shared<const SearchResults>(results);
    entry.timestamp = std::chrono::steady_clock::now();
    entry.hits = 0;

    (*updated)[key] = std::move(entry);
    if (updated->size() > kQueryCacheCapacity) {
        auto victim = std::min_element(updated->begin(), updated->end(),
                                       [](const auto& lhs, const auto& rhs) {
                                           auto lhsHits = lhs.second.hits;
                                           auto rhsHits = rhs.second.hits;
                                           if (lhsHits != rhsHits)
                                               return lhsHits < rhsHits;
                                           return lhs.second.timestamp < rhs.second.timestamp;
                                       });
        if (victim != updated->end()) {
            updated->erase(victim);
        }
    }
    std::atomic_store_explicit(&queryCacheSnapshot_, std::move(updated), std::memory_order_release);
}

MetadataRepository::MetadataRepository(ConnectionPool& pool, ConnectionPool* readPool,
                                       SchemaBootstrapMode schemaMode)
    : pool_(pool), readPool_(readPool) {
    if (schemaMode == SchemaBootstrapMode::EnsureSchema) {
        // Ensure database schema is initialized
        auto initResult = pool_.withConnection([](Database& db) -> Result<void> {
            // Create migration manager and apply all migrations
            MigrationManager manager(db);
            auto initResult = manager.initialize();
            if (!initResult) {
                spdlog::error("Failed to initialize migration system: {}",
                              initResult.error().message);
                return initResult;
            }

            // Register all YAMS metadata migrations
            manager.registerMigrations(YamsMetadataMigrations::getAllMigrations());

            auto currentVersionRes = manager.getCurrentVersion();
            if (!currentVersionRes) {
                spdlog::error("Failed to get current DB version: {}",
                              currentVersionRes.error().message);
                return currentVersionRes.error();
            }
            int currentVersion = currentVersionRes.value();
            int latestVersion = manager.getLatestVersion();
            spdlog::info("Database schema version: {}, latest available: {}", currentVersion,
                         latestVersion);

            if (currentVersion < latestVersion) {
                spdlog::info("Pending migrations found. Attempting to upgrade...");
            }

            // Apply migrations
            auto migrateResult = manager.migrate();
            if (!migrateResult) {
                spdlog::error("Failed to run database migrations: {}",
                              migrateResult.error().message);
                return Error{migrateResult.error()};
            }

            auto newVersionRes = manager.getCurrentVersion();
            if (newVersionRes && newVersionRes.value() > currentVersion) {
                spdlog::info("Database successfully migrated to version {}", newVersionRes.value());
            } else if (newVersionRes) {
                spdlog::info("Database schema is up to date at version {}", newVersionRes.value());
            }

            spdlog::info("Database schema initialized successfully");
            return Result<void>();
        });

        if (!initResult.has_value()) {
            spdlog::warn("Failed to initialize database schema: {}", initResult.error().message);
            // Continue anyway - the error will be caught when operations are attempted
        }
    }

    auto featureResult = pool_.withConnection([this](Database& db) -> Result<void> {
        std::unordered_set<std::string> columns;
        if (auto tableInfo = db.prepare("PRAGMA table_info(documents)"); tableInfo) {
            Statement stmt = std::move(tableInfo).value();
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                columns.insert(stmt.getString(1));
            }
        } else {
            return tableInfo.error();
        }

        const bool hasPrefix = columns.count("path_prefix") > 0;
        const bool hasReverse = columns.count("reverse_path") > 0;
        const bool hasHash = columns.count("path_hash") > 0;
        const bool hasParent = columns.count("parent_hash") > 0;
        const bool hasDepth = columns.count("path_depth") > 0;
        hasPathIndexing_ = hasPrefix && hasReverse && hasHash && hasParent && hasDepth;
        hasExpiresAt_ = columns.count("expires_at") > 0;
        if (hasExpiresAt_) {
            const auto nowSec = std::chrono::duration_cast<std::chrono::seconds>(
                                    std::chrono::system_clock::now().time_since_epoch())
                                    .count();
            if (auto expStmt =
                    db.prepare("SELECT MIN(expires_at) FROM documents WHERE expires_at > ?");
                expStmt) {
                // chrono's rep is long long on Android, where int64_t is long.
                if (expStmt.value().bind(1, static_cast<int64_t>(nowSec))) {
                    if (auto stepped = expStmt.value().step();
                        stepped && stepped.value() && !expStmt.value().isNull(0)) {
                        nextExpiryEpoch_.store(expStmt.value().getInt64(0),
                                               std::memory_order_release);
                    }
                }
            }
        }
        if (auto paths = db.tableExists("document_path_heads"); paths)
            hasDocumentPaths_ = paths.value();

        auto ftsResult = db.tableExists("documents_path_fts");
        if (ftsResult) {
            pathFtsAvailable_ = ftsResult.value();
        } else {
            pathFtsAvailable_ = false;
            spdlog::debug("MetadataRepository: failed to detect documents_path_fts table: {}",
                          ftsResult.error().message);
        }

        return Result<void>();
    });

    if (!featureResult) {
        spdlog::warn("MetadataRepository: failed to detect path indexing features: {}",
                     featureResult.error().message);
    }
    spdlog::info("MetadataRepository: hasPathIndexing={} pathFtsAvailable={}", hasPathIndexing_,
                 pathFtsAvailable_);
}

// Destructor must be defined in cpp file because of forward-declared CorpusStats in unique_ptr
MetadataRepository::~MetadataRepository() {
    shutdown();
}

void MetadataRepository::shutdown() {
    std::lock_guard<std::mutex> lock(symspellInitMutex_);
    symspellIndex_.reset();
    symspellDb_.reset();
    symspellInitialized_.store(false, std::memory_order_release);
    treeDiffAppliedCallback_ = {};
    kgStore_.reset();
}

std::string
MetadataRepository::generateValueCountsCacheKey(const std::vector<std::string>& keys,
                                                const DocumentQueryOptions& options) const {
    std::string cacheKey;
    cacheKey.reserve(256);

    // Add keys (sorted for consistency)
    std::vector<std::string> sortedKeys = keys;
    std::sort(sortedKeys.begin(), sortedKeys.end());
    for (const auto& k : sortedKeys) {
        cacheKey += k;
        cacheKey += ';';
    }

    // Add relevant filter params that affect the query
    if (options.exactPath) {
        cacheKey += "ep:";
        cacheKey += *options.exactPath;
        cacheKey += ';';
    }
    if (options.pathPrefix) {
        cacheKey += "pp:";
        cacheKey += *options.pathPrefix;
        cacheKey += ';';
    }
    if (options.containsFragment) {
        cacheKey += "cf:";
        cacheKey += *options.containsFragment;
        cacheKey += ';';
    }
    if (options.fileName) {
        cacheKey += "fn:";
        cacheKey += *options.fileName;
        cacheKey += ';';
    }
    if (options.extension) {
        cacheKey += "ext:";
        cacheKey += *options.extension;
        cacheKey += ';';
    }
    if (!options.extensions.empty()) {
        cacheKey += options.extensionsCaseInsensitive ? "extsci:" : "exts:";
        for (const auto& ext : options.extensions) {
            cacheKey += ext;
            cacheKey += ',';
        }
        cacheKey += ';';
    }
    if (options.minFileSize)
        cacheKey += "minfs:" + std::to_string(*options.minFileSize) + ";";
    if (options.maxFileSize)
        cacheKey += "maxfs:" + std::to_string(*options.maxFileSize) + ";";
    if (options.mimeType) {
        cacheKey += "mt:";
        cacheKey += *options.mimeType;
        cacheKey += ';';
    }
    if (options.textOnly)
        cacheKey += "to;";
    if (options.binaryOnly)
        cacheKey += "bo;";
    if (options.createdAfter)
        cacheKey += "ca:" + std::to_string(*options.createdAfter) + ";";
    if (options.createdBefore)
        cacheKey += "cb:" + std::to_string(*options.createdBefore) + ";";
    if (options.modifiedAfter)
        cacheKey += "ma:" + std::to_string(*options.modifiedAfter) + ";";
    if (options.modifiedBefore)
        cacheKey += "mb:" + std::to_string(*options.modifiedBefore) + ";";
    if (options.indexedAfter)
        cacheKey += "ia:" + std::to_string(*options.indexedAfter) + ";";
    if (options.indexedBefore)
        cacheKey += "ib:" + std::to_string(*options.indexedBefore) + ";";
    if (options.changedSince)
        cacheKey += "cs:" + std::to_string(*options.changedSince) + ";";
    if (!options.tags.empty()) {
        cacheKey += "tags:";
        for (const auto& tag : options.tags) {
            cacheKey += tag;
            cacheKey += ',';
        }
        cacheKey += ';';
    }
    if (options.likePattern) {
        cacheKey += "lp:";
        cacheKey += *options.likePattern;
        cacheKey += ';';
    }
    if (options.fileNamePattern)
        cacheKey += "fnp:" + *options.fileNamePattern + ";";
    if (options.prefixIsDirectory)
        cacheKey += "pid;";
    if (!options.includeSubdirectories)
        cacheKey += "nosd;";
    if (options.containsUsesFts)
        cacheKey += "fts;";

    return cacheKey;
}

// Helper to check if any document-level filter is set (requires JOIN with documents table)
static bool requiresDocumentJoin(const DocumentQueryOptions& options) {
    return options.exactPath.has_value() || options.pathPrefix.has_value() ||
           options.containsFragment.has_value() || options.likePattern.has_value() ||
           options.fileName.has_value() || options.fileNamePattern.has_value() ||
           options.extension.has_value() || !options.extensions.empty() ||
           options.minFileSize.has_value() || options.maxFileSize.has_value() ||
           options.mimeType.has_value() || options.textOnly || options.binaryOnly ||
           options.createdAfter.has_value() || options.createdBefore.has_value() ||
           options.modifiedAfter.has_value() || options.modifiedBefore.has_value() ||
           options.indexedAfter.has_value() || options.indexedBefore.has_value() ||
           options.changedSince.has_value() || !options.tags.empty();
}

Result<std::unordered_map<std::string, std::vector<MetadataValueCount>>>
MetadataRepository::getMetadataValueCounts(const std::vector<std::string>& keys,
                                           const DocumentQueryOptions& options) {
    if (keys.empty()) {
        return std::unordered_map<std::string, std::vector<MetadataValueCount>>{};
    }

    // Generate cache key from parameters
    std::string cacheKey = generateValueCountsCacheKey(keys, options);

    // Check cache under shared lock
    {
        std::shared_lock<std::shared_mutex> lock(valueCountsCacheMutex_);
        if (cachedValueCounts_) {
            auto changeCount = metadataChangeCounter_.load(std::memory_order_acquire);
            if (cachedValueCounts_->metadataChangeCount == changeCount) {
                auto it = cachedValueCounts_->entries.find(cacheKey);
                if (it != cachedValueCounts_->entries.end()) {
                    auto& [cachedAt, cachedResult] = it->second;
                    if (std::chrono::steady_clock::now() - cachedAt < kValueCountsCacheTtl) {
                        spdlog::debug(
                            "MetadataRepository::getMetadataValueCounts cache hit for {} keys",
                            keys.size());
                        return cachedResult; // Cache hit
                    }
                }
            }
        }
    }

    // Cache miss - execute query
    auto queryResult =
        executeReadQuery<std::unordered_map<std::string, std::vector<MetadataValueCount>>>(
            [&](Database& db)
                -> Result<std::unordered_map<std::string, std::vector<MetadataValueCount>>> {
                const bool needsDocumentJoin = requiresDocumentJoin(options);
                const bool joinFtsForContains =
                    needsDocumentJoin && options.containsFragment && options.containsUsesFts &&
                    !options.containsFragment->empty() && pathFtsAvailable_;

                std::string sql;
                auto runResult =
                    runMetadataValueCountQuery(db, keys, options, needsDocumentJoin,
                                               joinFtsForContains, hasPathIndexing_, &sql);
                if (!runResult) {
                    if (joinFtsForContains && options.containsUsesFts) {
                        spdlog::debug("MetadataRepository::getMetadataValueCounts query failed "
                                      "(falling back to without FTS): {}\nSQL: {}",
                                      runResult.error().message, sql);
                        auto fallbackOpts = options;
                        fallbackOpts.containsUsesFts = false;
                        sql.clear();
                        runResult =
                            runMetadataValueCountQuery(db, keys, fallbackOpts, needsDocumentJoin,
                                                       false, hasPathIndexing_, &sql);
                    }
                    if (!runResult) {
                        spdlog::error("MetadataRepository::getMetadataValueCounts query failed: "
                                      "{}\nSQL: {}",
                                      runResult.error().message, sql);
                    }
                }
                return runResult;
            });

    // Update cache on success
    if (queryResult) {
        std::unique_lock<std::shared_mutex> lock(valueCountsCacheMutex_);
        if (!cachedValueCounts_) {
            cachedValueCounts_ = std::make_unique<MetadataValueCountsCache>();
        }
        // Clear cache if metadataChangeCounter changed (data was modified)
        auto currentChangeCount = metadataChangeCounter_.load(std::memory_order_acquire);
        if (cachedValueCounts_->metadataChangeCount != currentChangeCount) {
            cachedValueCounts_->entries.clear();
            cachedValueCounts_->metadataChangeCount = currentChangeCount;
        }
        cachedValueCounts_->entries[cacheKey] = {std::chrono::steady_clock::now(),
                                                 queryResult.value()};
        spdlog::debug("MetadataRepository::getMetadataValueCounts cached result for {} keys",
                      keys.size());
    }

    return queryResult;
}

Result<int64_t>
MetadataRepository::upsertSemanticDuplicateGroup(const SemanticDuplicateGroup& group) {
    return executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto stmtResult = db.prepare(R"(
            INSERT INTO semantic_duplicate_groups (
                group_key, algorithm_version, status, review_state,
                canonical_document_id, member_count, max_pair_score, threshold,
                evidence_json, created_at, updated_at, last_computed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(group_key) DO UPDATE SET
                algorithm_version = excluded.algorithm_version,
                status = excluded.status,
                review_state = excluded.review_state,
                canonical_document_id = excluded.canonical_document_id,
                member_count = excluded.member_count,
                max_pair_score = excluded.max_pair_score,
                threshold = excluded.threshold,
                evidence_json = excluded.evidence_json,
                updated_at = excluded.updated_at,
                last_computed_at = excluded.last_computed_at
        )");
        if (!stmtResult)
            return stmtResult.error();

        Statement stmt = std::move(stmtResult).value();
        YAMS_TRY(stmt.bind(1, group.groupKey));
        YAMS_TRY(stmt.bind(2, group.algorithmVersion));
        YAMS_TRY(stmt.bind(3, group.status));
        YAMS_TRY(stmt.bind(4, group.reviewState));
        YAMS_TRY(bindOptionalInt64(stmt, 5, group.canonicalDocumentId));
        YAMS_TRY(stmt.bind(6, group.memberCount));
        YAMS_TRY(stmt.bind(7, group.maxPairScore));
        YAMS_TRY(bindOptionalDouble(stmt, 8, group.threshold));
        YAMS_TRY(bindNullableText(stmt, 9, group.evidenceJson));
        YAMS_TRY(stmt.bind(10, group.createdAt));
        YAMS_TRY(stmt.bind(11, group.updatedAt));
        YAMS_TRY(stmt.bind(12, group.lastComputedAt));
        YAMS_TRY(stmt.execute());

        auto selectResult =
            db.prepare("SELECT id FROM semantic_duplicate_groups WHERE group_key = ?");
        if (!selectResult)
            return selectResult.error();
        Statement selectStmt = std::move(selectResult).value();
        YAMS_TRY(selectStmt.bind(1, group.groupKey));
        YAMS_TRY_UNWRAP(hasRow, selectStmt.step());
        if (!hasRow) {
            return Error{ErrorCode::NotFound, "Failed to resolve semantic duplicate group id"};
        }
        return selectStmt.getInt64(0);
    });
}

Result<void> MetadataRepository::replaceSemanticDuplicateGroupMembers(
    int64_t groupId, const std::vector<SemanticDuplicateGroupMember>& members) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        YAMS_TRY(beginTransactionWithRetry(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });

        YAMS_TRY_UNWRAP(
            deleteStmt,
            db.prepare("DELETE FROM semantic_duplicate_group_members WHERE group_id = ?"));
        YAMS_TRY(deleteStmt.bind(1, groupId));
        YAMS_TRY(deleteStmt.execute());

        YAMS_TRY_UNWRAP(insertStmt, db.prepare(R"(
            INSERT INTO semantic_duplicate_group_members (
                group_id, document_id, role, similarity_to_canonical,
                title_overlap, path_overlap, pair_score, decision, reason,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        )"));

        for (const auto& member : members) {
            YAMS_TRY(insertStmt.reset());
            YAMS_TRY(bindSemanticDuplicateGroupMemberInsert(insertStmt, groupId, member));
            YAMS_TRY(insertStmt.execute());
        }

        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        return Result<void>();
    });
}

Result<std::optional<SemanticDuplicateGroup>>
MetadataRepository::getSemanticDuplicateGroupByKey(const std::string& groupKey) {
    return executeReadQuery<std::optional<SemanticDuplicateGroup>>(
        [&](Database& db) -> Result<std::optional<SemanticDuplicateGroup>> {
            auto stmtResult = db.prepare(R"(
                SELECT id, group_key, algorithm_version, status, review_state,
                       canonical_document_id, member_count, max_pair_score, threshold,
                       evidence_json, created_at, updated_at, last_computed_at
                FROM semantic_duplicate_groups
                WHERE group_key = ?
            )");
            if (!stmtResult)
                return stmtResult.error();
            Statement stmt = std::move(stmtResult).value();
            YAMS_TRY(stmt.bind(1, groupKey));
            YAMS_TRY_UNWRAP(hasRow, stmt.step());
            if (!hasRow)
                return std::optional<SemanticDuplicateGroup>{};
            return std::optional<SemanticDuplicateGroup>{mapSemanticDuplicateGroupRow(stmt)};
        });
}

Result<std::vector<SemanticDuplicateGroup>>
MetadataRepository::listSemanticDuplicateGroups(int limit) {
    return executeReadQuery<std::vector<SemanticDuplicateGroup>>(
        [&](Database& db) -> Result<std::vector<SemanticDuplicateGroup>> {
            auto stmtResult = db.prepare(R"(
                SELECT id, group_key, algorithm_version, status, review_state,
                       canonical_document_id, member_count, max_pair_score, threshold,
                       evidence_json, created_at, updated_at, last_computed_at
                FROM semantic_duplicate_groups
                ORDER BY updated_at DESC, id DESC
                LIMIT ?
            )");
            if (!stmtResult)
                return stmtResult.error();
            Statement stmt = std::move(stmtResult).value();
            YAMS_TRY(stmt.bind(1, limit));

            std::vector<SemanticDuplicateGroup> groups;
            while (true) {
                YAMS_TRY_UNWRAP(hasRow, stmt.step());
                if (!hasRow)
                    break;
                groups.push_back(mapSemanticDuplicateGroupRow(stmt));
            }
            return groups;
        });
}

Result<std::unordered_map<int64_t, SemanticDuplicateGroupDetail>>
MetadataRepository::getSemanticDuplicateGroupsForDocuments(std::span<const int64_t> documentIds) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, SemanticDuplicateGroupDetail>{};
    }

    return executeReadQuery<std::unordered_map<int64_t, SemanticDuplicateGroupDetail>>(
        [&](Database& db) -> Result<std::unordered_map<int64_t, SemanticDuplicateGroupDetail>> {
            std::string placeholders;
            placeholders.reserve(documentIds.size() * 2);
            for (size_t i = 0; i < documentIds.size(); ++i) {
                if (i > 0)
                    placeholders += ',';
                placeholders += '?';
            }

            auto groupStmtResult = db.prepare(
                "SELECT DISTINCT g.id, g.group_key, g.algorithm_version, g.status, g.review_state, "
                "g.canonical_document_id, g.member_count, g.max_pair_score, g.threshold, "
                "g.evidence_json, g.created_at, g.updated_at, g.last_computed_at "
                "FROM semantic_duplicate_groups g "
                "JOIN semantic_duplicate_group_members m ON m.group_id = g.id "
                "WHERE m.document_id IN (" +
                placeholders + ") ORDER BY g.updated_at DESC, g.id DESC");
            if (!groupStmtResult)
                return groupStmtResult.error();
            Statement groupStmt = std::move(groupStmtResult).value();
            for (size_t i = 0; i < documentIds.size(); ++i) {
                YAMS_TRY(groupStmt.bind(static_cast<int>(i + 1), documentIds[i]));
            }

            std::unordered_map<int64_t, SemanticDuplicateGroupDetail> groupsById;
            while (true) {
                YAMS_TRY_UNWRAP(hasRow, groupStmt.step());
                if (!hasRow)
                    break;
                auto group = mapSemanticDuplicateGroupRow(groupStmt);
                const auto groupId = group.id;
                groupsById.emplace(groupId, SemanticDuplicateGroupDetail{std::move(group), {}});
            }

            if (groupsById.empty()) {
                return groupsById;
            }

            std::string memberPlaceholders;
            memberPlaceholders.reserve(groupsById.size() * 2);
            std::vector<int64_t> groupIds;
            groupIds.reserve(groupsById.size());
            for (const auto& [groupId, _] : groupsById) {
                if (!memberPlaceholders.empty())
                    memberPlaceholders += ',';
                memberPlaceholders += '?';
                groupIds.push_back(groupId);
            }

            auto memberStmtResult = db.prepare(
                "SELECT id, group_id, document_id, role, similarity_to_canonical, title_overlap, "
                "path_overlap, pair_score, decision, reason, created_at, updated_at "
                "FROM semantic_duplicate_group_members WHERE group_id IN (" +
                memberPlaceholders + ") ORDER BY group_id ASC, id ASC");
            if (!memberStmtResult)
                return memberStmtResult.error();
            Statement memberStmt = std::move(memberStmtResult).value();
            for (size_t i = 0; i < groupIds.size(); ++i) {
                YAMS_TRY(memberStmt.bind(static_cast<int>(i + 1), groupIds[i]));
            }

            while (true) {
                YAMS_TRY_UNWRAP(hasRow, memberStmt.step());
                if (!hasRow)
                    break;
                auto member = mapSemanticDuplicateGroupMemberRow(memberStmt);
                auto it = groupsById.find(member.groupId);
                if (it != groupsById.end()) {
                    it->second.members.push_back(std::move(member));
                }
            }

            std::unordered_map<int64_t, SemanticDuplicateGroupDetail> byDocumentId;
            for (auto& [groupId, detail] : groupsById) {
                (void)groupId;
                for (const auto& member : detail.members) {
                    byDocumentId.emplace(member.documentId, detail);
                }
            }
            return byDocumentId;
        });
}

Result<void> MetadataRepository::updateSemanticDuplicateGroupStatus(const std::string& groupKey,
                                                                    const std::string& status) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        auto stmtResult = db.prepare(
            "UPDATE semantic_duplicate_groups SET status = ?, updated_at = ? WHERE group_key = ?");
        if (!stmtResult)
            return stmtResult.error();
        Statement stmt = std::move(stmtResult).value();
        YAMS_TRY(stmt.bind(1, status));
        YAMS_TRY(stmt.bind(2, nowSysSeconds()));
        YAMS_TRY(stmt.bind(3, groupKey));
        YAMS_TRY(stmt.execute());
        return Result<void>();
    });
}

namespace {
struct FtsIndexDelta {
    bool indexed{false};
    bool newlyIndexed{false};
};

Result<void> indexDocumentContentImpl(Database& db, int64_t documentId, const std::string& title,
                                      const std::string& content,
                                      [[maybe_unused]] const std::string& contentType,
                                      bool verifyDocumentExists) {
    // First check if FTS5 is available
    auto fts5Result = db.hasFTS5();
    if (!fts5Result)
        return fts5Result.error();

    if (!fts5Result.value()) {
        spdlog::warn("FTS5 not available, skipping content indexing");
        return {};
    }

    if (verifyDocumentExists) {
        // Verify document exists before indexing (FTS5 doesn't enforce foreign keys)
        auto checkStmt = db.prepare("SELECT COUNT(*) FROM documents WHERE id = ?");
        if (!checkStmt)
            return checkStmt.error();
        Statement checkS = std::move(checkStmt).value();
        auto checkBind = checkS.bind(1, documentId);
        if (!checkBind)
            return checkBind.error();
        auto checkStep = checkS.step();
        if (!checkStep)
            return checkStep.error();
        if (checkS.getInt(0) == 0) {
            return Error{ErrorCode::NotFound,
                         "Document ID " + std::to_string(documentId) +
                             " not found - cannot index content for non-existent document"};
        }
    }

    std::string contentStorage, titleStorage;
    const auto sanitizedContent = common::ensureValidUtf8(content, contentStorage);
    const auto sanitizedTitle = common::ensureValidUtf8(title, titleStorage);

    // Use INSERT OR REPLACE for atomic upsert (avoids race condition in delete-then-insert)
    // Note: content_type removed from FTS5 in migration v18 - never used in MATCH queries
    auto stmtResult = db.prepare(R"(
             INSERT OR REPLACE INTO documents_fts (rowid, content, title)
             VALUES (?, ?, ?)
         )");

    if (!stmtResult)
        return stmtResult.error();

    Statement stmt = std::move(stmtResult).value();
    auto bindResult = stmt.bindAll(documentId, sanitizedContent, sanitizedTitle);
    if (!bindResult)
        return bindResult.error();

    auto execResult = stmt.execute();
    if (execResult) {
        if (spdlog::should_log(spdlog::level::debug)) {
            spdlog::debug("[FTS5 Index] Inserted rowid={} title='{}' contentLen={}", documentId,
                          sanitizedTitle.substr(0, 30), sanitizedContent.size());
        }
    } else {
        spdlog::warn("[FTS5 Index] Insert failed for rowid={}: {}", documentId,
                     execResult.error().message);
    }
    return execResult;
}

Result<FtsIndexDelta> indexDocumentContentWithDelta(Database& db, int64_t documentId,
                                                    const std::string& title,
                                                    const std::string& content,
                                                    const std::string& contentType,
                                                    bool verifyDocumentExists) {
    YAMS_TRY(beginTransactionWithRetry(db));

    auto fts5Result = db.hasFTS5();
    if (!fts5Result) {
        db.execute("ROLLBACK");
        return fts5Result.error();
    }
    if (!fts5Result.value()) {
        db.execute("ROLLBACK");
        return FtsIndexDelta{};
    }

    bool hadFtsEntry = false;
    auto checkStmt = db.prepare("SELECT 1 FROM documents_fts WHERE rowid = ?");
    if (!checkStmt) {
        db.execute("ROLLBACK");
        return checkStmt.error();
    }
    auto& stmt = checkStmt.value();
    if (auto bind = stmt.bind(1, documentId); !bind) {
        db.execute("ROLLBACK");
        return bind.error();
    }
    auto step = stmt.step();
    if (!step) {
        db.execute("ROLLBACK");
        return step.error();
    }
    hadFtsEntry = step.value();

    auto indexResult =
        indexDocumentContentImpl(db, documentId, title, content, contentType, verifyDocumentExists);
    if (!indexResult) {
        db.execute("ROLLBACK");
        return indexResult.error();
    }

    auto commit = db.execute("COMMIT");
    if (!commit) {
        db.execute("ROLLBACK");
        return commit.error();
    }

    return FtsIndexDelta{.indexed = true, .newlyIndexed = !hadFtsEntry};
}
} // namespace

Result<void> MetadataRepository::indexDocumentContent(int64_t documentId, const std::string& title,
                                                      const std::string& content,
                                                      const std::string& contentType) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::indexDocumentContent");
    auto result = executeQuery<FtsIndexDelta>([&](Database& db) -> Result<FtsIndexDelta> {
        return indexDocumentContentWithDelta(db, documentId, title, content, contentType,
                                             /*verifyDocumentExists=*/true);
    });

    if (result) {
        const auto& delta = result.value();
        if (delta.newlyIndexed) {
            cachedIndexedCount_.fetch_add(1, std::memory_order_relaxed);
        }
        if (delta.indexed) {
            noteFtsIndexedId(documentId);
        }
        invalidateQueryCache();
        return Result<void>();
    }
    return result.error();
}

Result<void> MetadataRepository::indexDocumentContentTrusted(int64_t documentId,
                                                             const std::string& title,
                                                             const std::string& content,
                                                             const std::string& contentType) {
    auto result = executeQuery<FtsIndexDelta>([&](Database& db) -> Result<FtsIndexDelta> {
        return indexDocumentContentWithDelta(db, documentId, title, content, contentType,
                                             /*verifyDocumentExists=*/false);
    });

    if (result) {
        const auto& delta = result.value();
        if (delta.newlyIndexed) {
            cachedIndexedCount_.fetch_add(1, std::memory_order_relaxed);
        }
        if (delta.indexed) {
            noteFtsIndexedId(documentId);
        }
        invalidateQueryCache();
        return Result<void>();
    }
    return result.error();
}

Result<bool> MetadataRepository::hasFtsEntry(int64_t documentId) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::hasFtsEntry");
    return executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return false; // FTS5 not available, no entry possible

        auto stmtResult = db.prepare("SELECT rowid FROM documents_fts WHERE rowid = ?");
        if (!stmtResult)
            return stmtResult.error();
        Statement stmt = std::move(stmtResult).value();
        auto bindResult = stmt.bind(1, documentId);
        if (!bindResult)
            return bindResult.error();
        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();
        return stepResult.value(); // true if row was found
    });
}

Result<std::unordered_set<std::string>> MetadataRepository::getDocumentHashesWithoutContent() {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getDocumentHashesWithoutContent");
    return executeReadQuery<std::unordered_set<std::string>>(
        [&](Database& db) -> Result<std::unordered_set<std::string>> {
            auto stmtResult =
                db.prepare("SELECT d.sha256_hash FROM documents d WHERE NOT EXISTS "
                           "(SELECT 1 FROM document_content c WHERE c.document_id = d.id)");
            if (!stmtResult)
                return stmtResult.error();
            Statement stmt = std::move(stmtResult).value();
            std::unordered_set<std::string> hashes;
            for (;;) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;
                hashes.insert(stmt.getString(0));
            }
            return hashes;
        });
}

Result<std::unordered_set<int64_t>> MetadataRepository::getFts5IndexedRowIdSet() {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getFts5IndexedRowIdSet");
    return executeReadQuery<std::unordered_set<int64_t>>(
        [&](Database& db) -> Result<std::unordered_set<int64_t>> {
            auto fts5Result = db.hasFTS5();
            if (!fts5Result)
                return fts5Result.error();
            if (!fts5Result.value())
                return std::unordered_set<int64_t>{}; // FTS5 not available

            auto stmtResult = db.prepare("SELECT rowid FROM documents_fts");
            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::unordered_set<int64_t> ids;

            for (;;) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;
                ids.insert(stmt.getInt64(0));
            }

            return ids;
        });
}

Result<void> MetadataRepository::removeFromIndex(int64_t documentId) {
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        // First check if FTS5 is available
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();

        if (!fts5Result.value()) {
            return {};
        }

        auto stmtResult = db.prepare("DELETE FROM documents_fts WHERE rowid = ?");
        if (!stmtResult)
            return stmtResult.error();

        Statement stmt = std::move(stmtResult).value();
        auto bindResult = stmt.bind(1, documentId);
        if (!bindResult)
            return bindResult.error();

        return stmt.execute();
    });

    if (result) {
        eraseFtsIndexedId(documentId);
        invalidateQueryCache();
    }
    return result;
}

Result<size_t>
MetadataRepository::removeFromIndexByHashBatch(const std::vector<std::string>& hashes) {
    if (hashes.empty()) {
        return Result<size_t>(0);
    }

    std::vector<int64_t> removedDocIds;
    auto result = executeQuery<size_t>([&](Database& db) -> Result<size_t> {
        // Begin transaction for batch operation
        auto beginResult = beginTransactionWithRetry(db);
        if (!beginResult) {
            return beginResult.error();
        }

        // Check if FTS5 is available once
        auto fts5Result = db.hasFTS5();
        if (!fts5Result) {
            rollbackIgnoringErrors(db);
            return fts5Result.error();
        }
        const bool hasFts5 = fts5Result.value();

        if (!hasFts5) {
            rollbackIgnoringErrors(db);
            return Result<size_t>(0);
        }

        // Prepare cached statements for reuse
        auto selectStmtResult = db.prepareCached("SELECT id FROM documents WHERE sha256_hash = ?");
        if (!selectStmtResult) {
            rollbackIgnoringErrors(db);
            return selectStmtResult.error();
        }
        auto& selectStmt = *selectStmtResult.value();

        auto deleteStmtResult = db.prepareCached("DELETE FROM documents_fts WHERE rowid = ?");
        if (!deleteStmtResult) {
            rollbackIgnoringErrors(db);
            return deleteStmtResult.error();
        }
        auto& deleteStmt = *deleteStmtResult.value();

        size_t removed = 0;
        for (const auto& hash : hashes) {
            // Reset and rebind select statement
            if (auto r = selectStmt.reset(); !r) {
                rollbackIgnoringErrors(db);
                return r.error();
            }
            auto bindResult = selectStmt.bind(1, hash);
            if (!bindResult) {
                rollbackIgnoringErrors(db);
                return bindResult.error();
            }

            auto stepResult = selectStmt.step();
            if (!stepResult) {
                rollbackIgnoringErrors(db);
                return stepResult.error();
            }

            if (!stepResult.value()) {
                // Document not found - skip
                continue;
            }

            int64_t docId = selectStmt.getInt64(0);

            // Reset and rebind delete statement
            if (auto r = deleteStmt.reset(); !r) {
                rollbackIgnoringErrors(db);
                return r.error();
            }
            auto delBindResult = deleteStmt.bind(1, docId);
            if (!delBindResult) {
                rollbackIgnoringErrors(db);
                return delBindResult.error();
            }

            auto execResult = deleteStmt.execute();
            if (!execResult) {
                rollbackIgnoringErrors(db);
                return execResult.error();
            }

            if (db.changes() > 0) {
                removedDocIds.push_back(docId);
                ++removed;
            }
        }

        // Commit the transaction
        if (auto commitResult = commitOrRollback(db); !commitResult) {
            return commitResult.error();
        }

        return Result<size_t>(removed);
    });

    if (result) {
        eraseFtsIndexedIds(removedDocIds);
        invalidateQueryCache();
    }
    return result;
}

Result<std::vector<int64_t>> MetadataRepository::getAllFts5IndexedDocumentIds() {
    if (auto cached = getCachedFtsIndexedIds(); cached.has_value()) {
        return cached.value();
    }

    bool allowBackfill = true;
    {
        static std::mutex envMutex;
        std::lock_guard<std::mutex> lock(envMutex);
        const char* env =
            std::getenv("YAMS_FTS5_BACKFILL_INDEX_CACHE"); // NOLINT(concurrency-mt-unsafe)
        if (env && *env) {
            std::string_view value(env);
            allowBackfill = (value != "0" && value != "false" && value != "off" && value != "no");
        }
    }
    if (!allowBackfill) {
        setCachedFtsIndexedIds({});
        return std::vector<int64_t>{};
    }

    return executeReadQuery<std::vector<int64_t>>(
        [&](Database& db) -> Result<std::vector<int64_t>> {
            // First check if FTS5 is available
            auto fts5Result = db.hasFTS5();
            if (!fts5Result)
                return fts5Result.error();

            if (!fts5Result.value()) {
                return std::vector<int64_t>{}; // FTS5 not available, return empty
            }

            // Query all rowids from FTS5 index (rowid corresponds to document.id).
            // DISTINCT is unnecessary for FTS5 rowid and can trigger expensive scan/sort work.
            auto stmtResult = db.prepare("SELECT rowid FROM documents_fts");
            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::vector<int64_t> docIds;

            for (;;) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();

                if (!stepResult.value())
                    break;

                int64_t docId = stmt.getInt64(0);
                docIds.push_back(docId);
            }

            setCachedFtsIndexedIds(docIds);
            return docIds;
        });
}

// Bulk operations
Result<std::optional<DocumentInfo>>
MetadataRepository::findDocumentByExactPath(const std::string& path) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::findDocumentByExactPath");
    auto derived = computePathDerivedValues(path);
    std::vector<std::string> candidatePaths;
    candidatePaths.reserve(4);
    auto addCandidate = [&](std::string candidate) {
        if (candidate.empty()) {
            return;
        }
        if (std::find(candidatePaths.begin(), candidatePaths.end(), candidate) ==
            candidatePaths.end()) {
            candidatePaths.push_back(std::move(candidate));
        }
    };
    addCandidate(derived.normalizedPath);
    addCandidate(path);
    if (!derived.normalizedPath.empty() && derived.normalizedPath.front() != '/') {
        addCandidate("/" + derived.normalizedPath);
    }
    if (!path.empty() && path.front() != '/') {
        addCandidate("/" + path);
    }
    // This lookup is authoritative for a path's version head. A cached document
    // is not a cached head: metadata writes or another process can move the head
    // to an older content hash without changing that document's path/timestamp.
    return executeReadQuery<std::optional<DocumentInfo>>(
        [&](Database& db) -> Result<std::optional<DocumentInfo>> {
            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
            if (hasDocumentPaths_ && hasPathIndexing_) {
                // Fast O(log N) primary-key lookup on document_path_heads avoids materializing
                // documentPathQueryCte(true), which SQLite cannot push path predicates through.
                const char* pathHeadSql =
                    hasExpiresAt_
                        ? "SELECT d.id, h.file_path, h.file_name, h.file_extension, d.file_size, "
                          "d.sha256_hash, d.mime_type, d.created_time, h.modified_time, "
                          "h.indexed_time, d.content_extracted, d.extraction_status, "
                          "d.extraction_error, h.path_prefix, h.reverse_path, h.path_hash, "
                          "h.parent_hash, h.path_depth, d.repair_status, d.repair_attempted_at, "
                          "d.repair_attempts, d.expires_at, h.deleted "
                          "FROM document_path_heads h "
                          "LEFT JOIN main.documents d ON d.id = h.document_id "
                          "WHERE h.file_path = ? LIMIT 1"
                        : "SELECT d.id, h.file_path, h.file_name, h.file_extension, d.file_size, "
                          "d.sha256_hash, d.mime_type, d.created_time, h.modified_time, "
                          "h.indexed_time, d.content_extracted, d.extraction_status, "
                          "d.extraction_error, h.path_prefix, h.reverse_path, h.path_hash, "
                          "h.parent_hash, h.path_depth, d.repair_status, d.repair_attempted_at, "
                          "d.repair_attempts, NULL as expires_at, h.deleted "
                          "FROM document_path_heads h "
                          "LEFT JOIN main.documents d ON d.id = h.document_id "
                          "WHERE h.file_path = ? LIMIT 1";
                for (const auto& candidate : candidatePaths) {
                    YAMS_TRY_UNWRAP(headStmt, db.prepareCached(pathHeadSql));
                    YAMS_TRY(headStmt->bind(1, candidate));
                    YAMS_TRY_UNWRAP(hasHead, headStmt->step());
                    if (hasHead) {
                        if (headStmt->getInt(22) != 0 || headStmt->isNull(0)) {
                            return std::optional<DocumentInfo>{};
                        }
                        if (hasExpiresAt_ && !headStmt->isNull(21) &&
                            headStmt->getInt64(21) <= nowEpoch) {
                            return std::optional<DocumentInfo>{};
                        }
                        auto doc = mapDocumentRow(*headStmt);
                        storePathCache(doc);
                        return std::optional<DocumentInfo>{std::move(doc)};
                    }
                }
            }

            using yams::metadata::sql::QuerySpec;
            const auto lookupInDocuments = [&](const std::string& candidate,
                                               const std::optional<std::string>& pathHash)
                -> Result<std::optional<DocumentInfo>> {
                QuerySpec spec{};
                spec.table = hasDocumentPaths_ ? "main.documents" : "documents";
                spec.columns = {documentColumnList(false)};
                if (pathHash) {
                    spec.conditions = {"path_hash = ?", "file_path = ?"};
                } else {
                    spec.conditions = {"file_path = ?"};
                }
                if (hasExpiresAt_) {
                    spec.conditions.emplace_back("(expires_at IS NULL OR expires_at > ?)");
                }
                spec.orderBy =
                    "COALESCE((SELECT value FROM metadata WHERE document_id = documents.id "
                    "AND key = 'is_latest'), '0') IN ('1', 'true') DESC, "
                    "COALESCE((SELECT CAST(value AS INTEGER) FROM metadata "
                    "WHERE document_id = documents.id AND key = 'version'), 0) DESC, "
                    "indexed_time DESC, id DESC";
                spec.groupBy = std::nullopt;
                spec.having = std::nullopt;
                spec.limit = 1;
                spec.offset = std::nullopt;
                YAMS_TRY_UNWRAP(cachedStmt,
                                db.prepareCached(yams::metadata::sql::buildSelect(spec)));
                auto& stmt = *cachedStmt;
                if (pathHash) {
                    if (hasExpiresAt_) {
                        if (auto bind = stmt.bindAll(*pathHash, candidate, nowEpoch); !bind)
                            return bind.error();
                    } else {
                        if (auto bind = stmt.bindAll(*pathHash, candidate); !bind)
                            return bind.error();
                    }
                } else {
                    if (hasExpiresAt_) {
                        if (auto bind = stmt.bindAll(candidate, nowEpoch); !bind)
                            return bind.error();
                    } else {
                        if (auto bind = stmt.bindAll(candidate); !bind)
                            return bind.error();
                    }
                }

                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    return std::optional<DocumentInfo>{};

                auto doc = mapDocumentRow(stmt);
                storePathCache(doc);
                return std::optional<DocumentInfo>{std::move(doc)};
            };

            for (const auto& candidate : candidatePaths) {
                const std::optional<std::string> pathHash =
                    (candidate == derived.normalizedPath)
                        ? std::optional<std::string>{derived.pathHash}
                        : std::nullopt;
                auto found = lookupInDocuments(candidate, pathHash);
                if (!found) {
                    return found.error();
                }
                if (found.value().has_value()) {
                    return found;
                }
            }
            return std::optional<DocumentInfo>{};
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::queryDocuments(const DocumentQueryOptions& requested) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::queryDocuments");
    auto options = requested;
    options.usePathLocations = requested.usePathLocations && hasDocumentPaths_;
    options.containsUsesFts = requested.containsUsesFts && !options.usePathLocations;
    constexpr std::size_t kMaxDocumentIdChunkSize = 300;
    if (options.documentIds.size() > kMaxDocumentIdChunkSize) {
        std::vector<int64_t> uniqueIds = options.documentIds;
        std::sort(uniqueIds.begin(), uniqueIds.end());
        uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
        if (uniqueIds.size() <= kMaxDocumentIdChunkSize) {
            options.documentIds = std::move(uniqueIds);
        } else {
            std::vector<DocumentInfo> merged;
            merged.reserve(uniqueIds.size());
            for (std::size_t start = 0; start < uniqueIds.size();
                 start += kMaxDocumentIdChunkSize) {
                const std::size_t end = std::min(uniqueIds.size(), start + kMaxDocumentIdChunkSize);
                auto chunkOpts = options;
                chunkOpts.limit = 0;
                chunkOpts.offset = 0;
                chunkOpts.documentIds.assign(uniqueIds.begin() + static_cast<std::ptrdiff_t>(start),
                                             uniqueIds.begin() + static_cast<std::ptrdiff_t>(end));
                auto chunkRes = queryDocuments(chunkOpts);
                if (!chunkRes) {
                    return chunkRes.error();
                }
                merged.insert(merged.end(), std::make_move_iterator(chunkRes.value().begin()),
                              std::make_move_iterator(chunkRes.value().end()));
            }
            if (options.orderByIdAsc) {
                std::sort(merged.begin(), merged.end(),
                          [](const DocumentInfo& a, const DocumentInfo& b) { return a.id < b.id; });
            } else if (options.orderByNameAsc) {
                std::sort(merged.begin(), merged.end(),
                          [](const DocumentInfo& a, const DocumentInfo& b) {
                              return a.fileName < b.fileName;
                          });
            } else if (options.orderByIndexedDesc) {
                std::sort(merged.begin(), merged.end(),
                          [](const DocumentInfo& a, const DocumentInfo& b) {
                              return a.indexedTime > b.indexedTime;
                          });
            }
            if (options.offset > 0) {
                const auto skip =
                    std::min<std::size_t>(merged.size(), static_cast<std::size_t>(options.offset));
                merged.erase(merged.begin(), merged.begin() + static_cast<std::ptrdiff_t>(skip));
            }
            if (options.limit > 0 && merged.size() > static_cast<std::size_t>(options.limit)) {
                merged.resize(static_cast<std::size_t>(options.limit));
            }
            return merged;
        }
    }
    return executeReadQuery<std::vector<DocumentInfo>>([&](Database& db)
                                                           -> Result<std::vector<DocumentInfo>> {
        const auto runOnce = [&](bool useFts) -> Result<std::vector<DocumentInfo>> {
            const bool joinFtsForContains = useFts && options.containsFragment &&
                                            !options.containsFragment->empty() && pathFtsAvailable_;

            std::string sql = "SELECT ";
            if (joinFtsForContains) {
                sql += documentColumnList(true);
            } else {
                sql += documentColumnList(false);
            }
            sql += " FROM documents";
            if (joinFtsForContains)
                sql += " JOIN documents_path_fts ON documents.id = documents_path_fts.rowid";

            auto opts = options;
            opts.containsUsesFts = useFts;
            std::vector<int64_t> pushedDocumentIds;
            if (opts.usePathLocations && !opts.documentIds.empty()) {
                pushedDocumentIds = std::move(opts.documentIds);
                opts.documentIds.clear();
            }
            std::vector<std::string> conditions;
            std::vector<BindParam> params;
            appendDocumentQueryFilters(opts, joinFtsForContains, hasPathIndexing_, conditions,
                                       params, true, hasExpiresAt_);

            if (!conditions.empty()) {
                sql += " WHERE ";
                for (size_t i = 0; i < conditions.size(); ++i) {
                    if (i > 0)
                        sql += " AND ";
                    sql += conditions[i];
                }
            }

            if (opts.orderByIdAsc) {
                sql += " ORDER BY documents.id ASC";
            } else if (opts.orderByNameAsc) {
                sql += " ORDER BY file_name ASC";
            } else if (opts.orderByIndexedDesc) {
                sql += " ORDER BY indexed_time DESC";
            }

            if (opts.limit > 0) {
                sql += " LIMIT ?";
                addIntParam(params, opts.limit);
            }
            if (opts.offset > 0) {
                sql += " OFFSET ?";
                addIntParam(params, opts.offset);
            }

            if (opts.usePathLocations) {
                std::vector<BindParam> cteParams;
                sql.insert(0,
                           repository::documentPathQueryCte(
                               opts.currentPathsOnly, opts.includeExpired, hasExpiresAt_, 0, false,
                               false, nullptr, pushedDocumentIds.empty() ? nullptr : &cteParams,
                               pushedDocumentIds));
                if (!cteParams.empty()) {
                    cteParams.insert(cteParams.end(), std::make_move_iterator(params.begin()),
                                     std::make_move_iterator(params.end()));
                    params = std::move(cteParams);
                }
            }
            auto execResult = executePreparedVectorQuery<DocumentInfo>(
                db, sql, params, [&](const Statement& stmt) { return mapDocumentRow(stmt); },
                [&](const DocumentInfo& doc) { storePathCache(doc); });
            if (!execResult) {
                if (joinFtsForContains) {
                    spdlog::debug("MetadataRepository::queryDocuments prepare failed (falling back "
                                  "to without FTS): {}\nSQL: {}",
                                  execResult.error().message, sql);
                } else {
                    spdlog::error("MetadataRepository::queryDocuments prepare failed: "
                                  "{}\nSQL: {}",
                                  execResult.error().message, sql);
                }
            }
            return execResult;
        };

        const bool tryFts = options.containsFragment && options.containsUsesFts &&
                            !options.containsFragment->empty() && pathFtsAvailable_;
        auto execResult = runOnce(tryFts);
        if (!execResult && tryFts) {
            return runOnce(false);
        }
        return execResult;
    });
}

Result<int64_t> MetadataRepository::countDocuments(const DocumentQueryOptions& requested) {
    YAMS_ZONE_SCOPED_N("MetadataRepository::countDocuments");
    DocumentQueryOptions options = requested;
    options.usePathLocations = requested.usePathLocations && hasDocumentPaths_;
    options.containsUsesFts = requested.containsUsesFts && !options.usePathLocations;
    options.limit = 0;
    options.offset = 0;
    options.orderByIndexedDesc = false;
    options.orderByNameAsc = false;
    options.orderByIdAsc = false;

    constexpr std::size_t kMaxDocumentIdChunkSize = 300;
    if (options.documentIds.size() > kMaxDocumentIdChunkSize) {
        std::vector<int64_t> uniqueIds = options.documentIds;
        std::sort(uniqueIds.begin(), uniqueIds.end());
        uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
        if (uniqueIds.size() <= kMaxDocumentIdChunkSize) {
            options.documentIds = std::move(uniqueIds);
        } else {
            int64_t totalCount = 0;
            for (std::size_t start = 0; start < uniqueIds.size();
                 start += kMaxDocumentIdChunkSize) {
                const std::size_t end = std::min(uniqueIds.size(), start + kMaxDocumentIdChunkSize);
                auto chunkOpts = options;
                chunkOpts.documentIds.assign(uniqueIds.begin() + static_cast<std::ptrdiff_t>(start),
                                             uniqueIds.begin() + static_cast<std::ptrdiff_t>(end));
                auto chunkRes = countDocuments(chunkOpts);
                if (!chunkRes) {
                    return chunkRes.error();
                }
                totalCount += chunkRes.value();
            }
            return totalCount;
        }
    }

    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        const auto runOnce = [&](bool useFts) -> Result<int64_t> {
            const bool joinFtsForContains = useFts && options.containsFragment &&
                                            !options.containsFragment->empty() && pathFtsAvailable_;

            std::string sql = "SELECT COUNT(*) FROM documents";
            if (joinFtsForContains)
                sql += " JOIN documents_path_fts ON documents.id = documents_path_fts.rowid";

            auto opts = options;
            opts.containsUsesFts = useFts;
            std::vector<int64_t> pushedDocumentIds;
            std::vector<std::pair<std::string, std::string>> pushedMetadataFilters;
            if (opts.usePathLocations) {
                if (!opts.documentIds.empty()) {
                    pushedDocumentIds = std::move(opts.documentIds);
                    opts.documentIds.clear();
                }
                if (!opts.metadataFilters.empty()) {
                    pushedMetadataFilters = std::move(opts.metadataFilters);
                    opts.metadataFilters.clear();
                }
            }
            std::vector<std::string> conditions;
            std::vector<BindParam> params;
            appendDocumentQueryFilters(opts, joinFtsForContains, hasPathIndexing_, conditions,
                                       params, false, hasExpiresAt_);

            if (!conditions.empty()) {
                sql += " WHERE ";
                for (size_t i = 0; i < conditions.size(); ++i) {
                    if (i > 0)
                        sql += " AND ";
                    sql += conditions[i];
                }
            }

            if (opts.usePathLocations) {
                std::vector<BindParam> cteParams;
                const bool hasCteParams =
                    !pushedMetadataFilters.empty() || !pushedDocumentIds.empty();
                sql.insert(0, repository::documentPathQueryCte(
                                  opts.currentPathsOnly, opts.includeExpired, hasExpiresAt_, 0,
                                  false, false,
                                  pushedMetadataFilters.empty() ? nullptr : &pushedMetadataFilters,
                                  hasCteParams ? &cteParams : nullptr, pushedDocumentIds));
                if (!cteParams.empty()) {
                    cteParams.insert(cteParams.end(), std::make_move_iterator(params.begin()),
                                     std::make_move_iterator(params.end()));
                    params = std::move(cteParams);
                }
            }

            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }

            Statement stmt = std::move(stmtResult).value();
            int index = 1;
            for (const auto& param : params) {
                Result<void> bindResult;
                if (param.type == BindParam::Type::Text) {
                    bindResult = stmt.bind(index, param.text);
                } else {
                    bindResult = stmt.bind(index, param.integer);
                }
                if (!bindResult) {
                    return bindResult.error();
                }
                ++index;
            }

            auto stepResult = stmt.step();
            if (!stepResult) {
                return stepResult.error();
            }
            if (!stepResult.value()) {
                return int64_t{0};
            }
            return stmt.getInt64(0);
        };

        const bool tryFts = options.containsFragment && options.containsUsesFts &&
                            !options.containsFragment->empty() && pathFtsAvailable_;
        auto execResult = runOnce(tryFts);
        if (!execResult && tryFts) {
            return runOnce(false);
        }
        return execResult;
    });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsByHashPrefix(const std::string& hashPrefix, std::size_t limit) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            if (hashPrefix.empty()) {
                return std::vector<DocumentInfo>{};
            }

            std::string lowered = hashPrefix;
            std::transform(lowered.begin(), lowered.end(), lowered.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

            // Build query via helper
            // Use sha256_hash LIKE ? instead of lower(sha256_hash) LIKE ?
            // The lower() call defeats the idx_documents_hash index causing a full table scan.
            // Hashes are stored lowercase, so a case-insensitive prefix match via LIKE is safe.
            sql::QuerySpec spec{};
            spec.table = "documents";
            spec.columns = {documentColumnList(false)};
            spec.conditions = {"sha256_hash LIKE ?"};
            spec.orderBy = std::optional<std::string>("indexed_time DESC");
            spec.limit = static_cast<int>(limit);
            spec.offset = std::nullopt;
            return queryDocumentsBySpec(
                db, spec, [&](Statement& stmt) { return stmt.bind(1, lowered + "%"); });
        });
}

Result<std::vector<std::string>>
MetadataRepository::findDistinctHashesByPrefix(const std::string& hashPrefix, std::size_t limit) {
    return executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            if (hashPrefix.empty() || limit == 0) {
                return std::vector<std::string>{};
            }

            // SHA-256 hashes are strictly hexadecimal; reject non-hex input so LIKE wildcards
            // ('%', '_') or unexpected characters cannot match unrelated hashes.
            for (unsigned char c : hashPrefix) {
                if (!std::isxdigit(c)) {
                    return std::vector<std::string>{};
                }
            }

            std::string lowered = hashPrefix;
            std::transform(lowered.begin(), lowered.end(), lowered.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

            auto stmtRes =
                db.prepare("SELECT DISTINCT sha256_hash FROM documents WHERE sha256_hash LIKE ? "
                           "ORDER BY sha256_hash ASC LIMIT ?");
            if (!stmtRes) {
                return stmtRes.error();
            }
            auto stmt = std::move(stmtRes.value());
            if (auto bindRes = stmt.bindAll(lowered + "%", static_cast<int64_t>(limit)); !bindRes) {
                return bindRes.error();
            }

            std::vector<std::string> hashes;
            hashes.reserve(std::min<std::size_t>(limit, 16));
            while (true) {
                auto stepRes = stmt.step();
                if (!stepRes) {
                    return stepRes.error();
                }
                if (!stepRes.value()) {
                    break;
                }
                hashes.push_back(stmt.getString(0));
            }
            return hashes;
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsByExtension(const std::string& extension) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            sql::QuerySpec spec{};
            spec.table = "documents";
            spec.columns = {documentColumnList(false)};
            spec.conditions = {"file_extension = ?"};
            spec.orderBy = std::optional<std::string>("file_name");
            spec.limit = std::nullopt;
            spec.offset = std::nullopt;
            return queryDocumentsBySpec(db, spec,
                                        [&](Statement& stmt) { return stmt.bind(1, extension); });
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsModifiedSince(std::chrono::system_clock::time_point since) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            using yams::metadata::sql::QuerySpec;
            const auto sinceUnix = yams::common::timePointToEpochSeconds(since);

            QuerySpec spec{};
            spec.table = "documents";
            spec.columns = {documentColumnList(false)};
            spec.conditions = {"modified_time >= ?"};
            spec.orderBy = std::optional<std::string>("modified_time DESC");
            return queryDocumentsBySpec(db, spec, [&](Statement& stmt) {
                return stmt.bind(1, static_cast<int64_t>(sinceUnix));
            });
        });
}

// Statistics
Result<int64_t> MetadataRepository::getDocumentCount() {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<DocumentInfo> ops;
        return ops.count(db);
    });
}

Result<int64_t> MetadataRepository::getIndexedDocumentCount() {
    return executeReadQuery<int64_t>(
        [&](Database& db) -> Result<int64_t> { return queryExactFtsIndexedDocumentCount(db); });
}

Result<int64_t> MetadataRepository::getContentExtractedDocumentCount() {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<DocumentInfo> ops;
        return ops.count(db, "content_extracted = 1");
    });
}

Result<int64_t> MetadataRepository::queryTotalSizeBytesForInitialization() {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto stmtResult = db.prepare("SELECT COALESCE(SUM(file_size), 0) FROM documents");
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto& stmt = stmtResult.value();
        YAMS_TRY_UNWRAP(hasRow, stmt.step());
        if (!hasRow) {
            return int64_t{0};
        }
        return stmt.getInt64(0);
    });
}

Result<std::unordered_map<std::string, int64_t>>
MetadataRepository::queryExtensionCountsForInitialization() {
    return executeReadQuery<std::unordered_map<std::string, int64_t>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, int64_t>> {
            auto stmtResult = db.prepare(
                "SELECT file_extension, COUNT(*) FROM documents GROUP BY file_extension");
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto stmt = std::move(stmtResult).value();
            std::unordered_map<std::string, int64_t> counts;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }
                counts[stmt.getString(0)] = stmt.getInt64(1);
            }
            return counts;
        });
}

Result<std::pair<int64_t, int64_t>> MetadataRepository::queryPathDepthStatsForInitialization() {
    return executeReadQuery<std::pair<int64_t, int64_t>>(
        [&](Database& db) -> Result<std::pair<int64_t, int64_t>> {
            auto stmtResult = db.prepare(
                "SELECT COALESCE(SUM(path_depth), 0), COALESCE(MAX(path_depth), 0) FROM documents");
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto stmt = std::move(stmtResult).value();
            YAMS_TRY_UNWRAP(hasRow, stmt.step());
            if (!hasRow) {
                return std::pair<int64_t, int64_t>{0, 0};
            }
            return std::pair<int64_t, int64_t>{stmt.getInt64(0), stmt.getInt64(1)};
        });
}

Result<std::pair<int64_t, int64_t>> MetadataRepository::queryTagStatsForInitialization() {
    return executeReadQuery<std::pair<int64_t, int64_t>>(
        [&](Database& db) -> Result<std::pair<int64_t, int64_t>> {
            auto stmtResult = db.prepare(R"(
                SELECT COUNT(DISTINCT document_id), COUNT(*)
                FROM metadata
                WHERE key = 'tag' OR key LIKE 'tag:%'
            )");
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto& stmt = stmtResult.value();
            YAMS_TRY_UNWRAP(hasRow, stmt.step());
            if (!hasRow) {
                return std::pair<int64_t, int64_t>{0, 0};
            }
            return std::pair<int64_t, int64_t>{stmt.getInt64(0), stmt.getInt64(1)};
        });
}

void MetadataRepository::applyInitializedExtensionCounts(
    std::unordered_map<std::string, int64_t> counts) {
    std::lock_guard<std::mutex> lock(extensionStatsMutex_);
    cachedExtensionCounts_ = std::move(counts);
    const auto bucketCounts = calculateExtensionBucketCounts(cachedExtensionCounts_);
    cachedCodeDocCount_.store(bucketCounts.code, std::memory_order_release);
    cachedProseDocCount_.store(bucketCounts.prose, std::memory_order_release);
    cachedBinaryDocCount_.store(bucketCounts.binary, std::memory_order_release);
}

void MetadataRepository::logInitializedCounters() const {
    const auto total = cachedDocumentCount_.load(std::memory_order_relaxed);
    const auto totalBytes = cachedTotalSizeBytes_.load(std::memory_order_relaxed);
    const auto indexed = cachedIndexedCount_.load(std::memory_order_relaxed);
    const auto extracted = cachedExtractedCount_.load(std::memory_order_relaxed);
    const auto embedded = cachedEmbeddedCount_.load(std::memory_order_relaxed);
    const auto docsWithTags = cachedDocsWithTags_.load(std::memory_order_relaxed);
    const auto tagCount = cachedTagCount_.load(std::memory_order_relaxed);
    const auto pathDepthSum = cachedPathDepthSum_.load(std::memory_order_relaxed);
    const auto pathDepthMax = cachedPathDepthMax_.load(std::memory_order_relaxed);
    std::size_t extensionCount = 0;
    {
        std::lock_guard<std::mutex> lock(extensionStatsMutex_);
        extensionCount = cachedExtensionCounts_.size();
    }

    spdlog::info("MetadataRepository: initialized counters - total={}, bytes={}, indexed={}, "
                 "extracted={}, embedded={}, docs_with_tags={}, tag_count={}, exts={}, "
                 "path_sum={}, path_max={}",
                 total, totalBytes, indexed, extracted, embedded, docsWithTags, tagCount,
                 extensionCount, pathDepthSum, pathDepthMax);
}

void MetadataRepository::debugCheckInitializedCounters() const {
    // Runs only at the end of initializeCounters() — a quiescent point where
    // every counter was just hydrated from the DB, so these invariants are
    // race-free here. Stateless-CLI instances now hydrate lazily before the
    // first write (ensureCountersInitialized), which removes the transient
    // mismatch that previously made this a no-op.
    const auto total = cachedDocumentCount_.load(std::memory_order_relaxed);
    const auto indexed = cachedIndexedCount_.load(std::memory_order_relaxed);
    const auto extracted = cachedExtractedCount_.load(std::memory_order_relaxed);
    const auto embedded = cachedEmbeddedCount_.load(std::memory_order_relaxed);
    const auto docsWithTags = cachedDocsWithTags_.load(std::memory_order_relaxed);
    const auto tagCount = cachedTagCount_.load(std::memory_order_relaxed);
    const auto pathDepthSum = cachedPathDepthSum_.load(std::memory_order_relaxed);
    const auto pathDepthMax = cachedPathDepthMax_.load(std::memory_order_relaxed);

    YAMS_DCHECK(indexed <= total,
                "metadata: indexed count must not exceed total after initialization");
    YAMS_DCHECK(extracted <= total,
                "metadata: extracted count must not exceed total after initialization");
    YAMS_DCHECK(embedded <= total,
                "metadata: embedded count must not exceed total after initialization");
    YAMS_DCHECK(docsWithTags <= total,
                "metadata: tagged document count must not exceed total after initialization");
    YAMS_DCHECK(tagCount >= docsWithTags,
                "metadata: tag entry count must cover each tagged document after initialization");
    YAMS_DCHECK(pathDepthMax <= pathDepthSum,
                "metadata: max path depth must not exceed depth sum after initialization");
}

void MetadataRepository::initializeCounters() {
    // Explicit calls always re-sync from the DB; once-only semantics live in
    // ensureCountersInitialized(). Setting the flag before the queries below
    // keeps the lazy write-path hook from recursing into this function.
    countersInitialized_.store(true, std::memory_order_release);

    try {
        // Query actual counts from DB once at startup
        if (auto totalResult = getDocumentCount(); totalResult) {
            storeNonNegativeCount(cachedDocumentCount_, totalResult.value());
        }
        if (auto totalSizeResult = queryTotalSizeBytesForInitialization(); totalSizeResult) {
            storeNonNegativeCount(cachedTotalSizeBytes_, totalSizeResult.value());
        }
        if (auto indexedResult = getIndexedDocumentCount(); indexedResult) {
            storeNonNegativeCount(cachedIndexedCount_, indexedResult.value());
        }
        if (auto extractedResult = getContentExtractedDocumentCount(); extractedResult) {
            storeNonNegativeCount(cachedExtractedCount_, extractedResult.value());
        }
        if (auto embeddedResult = getEmbeddedDocumentCount(); embeddedResult) {
            storeNonNegativeCount(cachedEmbeddedCount_, embeddedResult.value());
        }
        if (auto extensionStatsResult = queryExtensionCountsForInitialization();
            extensionStatsResult) {
            applyInitializedExtensionCounts(std::move(extensionStatsResult.value()));
        }
        if (auto pathStatsResult = queryPathDepthStatsForInitialization(); pathStatsResult) {
            storeNonNegativeCount(cachedPathDepthSum_, pathStatsResult.value().first);
            storeNonNegativeCount(cachedPathDepthMax_, pathStatsResult.value().second);
        }
        if (auto tagStatsResult = queryTagStatsForInitialization(); tagStatsResult) {
            storeNonNegativeCount(cachedDocsWithTags_, tagStatsResult.value().first);
            storeNonNegativeCount(cachedTagCount_, tagStatsResult.value().second);
        }

        logInitializedCounters();
        debugCheckInitializedCounters();
    } catch (const std::exception& e) {
        spdlog::warn("MetadataRepository: failed to initialize counters: {}", e.what());
    }
}

void MetadataRepository::warmValueCountsCache() {
    // Common metadata keys to pre-warm (no filters = baseline cache)
    static const std::vector<std::string> kCommonKeys = {"pbi"};

    DocumentQueryOptions defaultOpts{}; // No filters

    auto result = getMetadataValueCounts(kCommonKeys, defaultOpts);
    if (result) {
        spdlog::info("MetadataRepository: warmed value counts cache for {} keys, {} values",
                     kCommonKeys.size(), result.value().size());
    } else {
        spdlog::warn("MetadataRepository: failed to warm value counts cache: {}",
                     result.error().message);
    }
}

Result<std::unordered_map<std::string, DocumentInfo>>
MetadataRepository::batchGetDocumentsByHash(const std::vector<std::string>& hashes) {
    if (hashes.empty()) {
        return std::unordered_map<std::string, DocumentInfo>{};
    }

    return executeReadQuery<std::unordered_map<std::string, DocumentInfo>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, DocumentInfo>> {
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 1) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a document query"};
            }
            auto uniqueHashes = hashes;
            std::sort(uniqueHashes.begin(), uniqueHashes.end());
            uniqueHashes.erase(std::unique(uniqueHashes.begin(), uniqueHashes.end()),
                               uniqueHashes.end());
            const auto batchSize = std::min<std::size_t>(500, variableLimit);
            auto started = db.execute("SAVEPOINT yams_document_batch_read");
            if (!started)
                return started.error();
            bool released = false;
            auto rollback = scope_exit([&] {
                if (!released) {
                    (void)db.execute("ROLLBACK TO yams_document_batch_read");
                    (void)db.execute("RELEASE yams_document_batch_read");
                }
            });
            std::unordered_map<std::string, DocumentInfo> result;
            for (std::size_t offset = 0; offset < uniqueHashes.size();) {
                const auto count = std::min(batchSize, uniqueHashes.size() - offset);
                std::string sql =
                    "SELECT id, file_path, file_name, file_extension, file_size, "
                    "sha256_hash, mime_type, created_time, modified_time, indexed_time, "
                    "content_extracted, extraction_status, extraction_error "
                    "FROM documents WHERE sha256_hash IN (";
                for (size_t i = 0; i < count; ++i) {
                    if (i > 0)
                        sql += ",";
                    sql += "?";
                }
                sql += ")";

                auto stmtResult = db.prepare(sql);
                if (!stmtResult) {
                    return stmtResult.error();
                }

                Statement stmt = std::move(stmtResult).value();

                // Bind only this chunk; each distinct hash belongs to exactly one chunk.
                for (size_t i = 0; i < count; ++i) {
                    if (auto bindResult =
                            stmt.bind(static_cast<int>(i + 1), uniqueHashes[offset + i]);
                        !bindResult) {
                        return bindResult.error();
                    }
                }

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult) {
                        return stepResult.error();
                    }

                    if (!stepResult.value()) {
                        break;
                    }

                    DocumentInfo info;
                    info.id = stmt.getInt64(0);
                    info.filePath = stmt.getString(1);
                    info.fileName = stmt.getString(2);
                    info.fileExtension = stmt.getString(3);
                    info.fileSize = stmt.getInt64(4);
                    info.sha256Hash = stmt.getString(5);
                    info.mimeType = stmt.getString(6);
                    info.setCreatedTime(stmt.getInt64(7));
                    info.setModifiedTime(stmt.getInt64(8));
                    info.setIndexedTime(stmt.getInt64(9));
                    info.contentExtracted = stmt.getInt(10) != 0;
                    info.extractionStatus = ExtractionStatusUtils::fromString(stmt.getString(11));
                    info.extractionError = stmt.getString(12);

                    auto hash = info.sha256Hash;
                    result.emplace(std::move(hash), std::move(info));
                }
                offset += count;
            }
            auto release = db.execute("RELEASE yams_document_batch_read");
            if (!release)
                return release.error();
            released = true;
            return result;
        });
}

Result<std::unordered_set<std::string>>
MetadataRepository::getExistingDocumentHashes(const std::vector<std::string>& hashes) {
    if (hashes.empty()) {
        return std::unordered_set<std::string>{};
    }

    std::vector<std::string> uniqueHashes = hashes;
    std::sort(uniqueHashes.begin(), uniqueHashes.end());
    uniqueHashes.erase(std::unique(uniqueHashes.begin(), uniqueHashes.end()), uniqueHashes.end());

    return executeQuery<std::unordered_set<std::string>>(
        [&](Database& db) -> Result<std::unordered_set<std::string>> {
            auto beginResult = db.execute("BEGIN");
            if (!beginResult) {
                return beginResult.error();
            }

            auto rollback = [&db](const Error& err) -> Result<std::unordered_set<std::string>> {
                db.execute("ROLLBACK");
                return err;
            };

            if (auto createTemp =
                    db.execute("CREATE TEMP TABLE IF NOT EXISTS temp_existing_document_hashes ("
                               "sha256_hash TEXT PRIMARY KEY)");
                !createTemp) {
                return rollback(createTemp.error());
            }
            if (auto clearTemp = db.execute("DELETE FROM temp_existing_document_hashes");
                !clearTemp) {
                return rollback(clearTemp.error());
            }

            auto insertStmt = db.prepare(
                "INSERT OR IGNORE INTO temp_existing_document_hashes (sha256_hash) VALUES (?)");
            if (!insertStmt) {
                return rollback(insertStmt.error());
            }

            auto& istmt = insertStmt.value();
            for (const auto& hash : uniqueHashes) {
                if (auto reset = istmt.reset(); !reset) {
                    return rollback(reset.error());
                }
                if (auto bind = istmt.bind(1, hash); !bind) {
                    return rollback(bind.error());
                }
                if (auto exec = istmt.execute(); !exec) {
                    return rollback(exec.error());
                }
            }

            auto selectStmt = db.prepare(R"(
                SELECT d.sha256_hash
                FROM documents d
                JOIN temp_existing_document_hashes th ON th.sha256_hash = d.sha256_hash
            )");
            if (!selectStmt) {
                return rollback(selectStmt.error());
            }

            std::unordered_set<std::string> existing;
            auto& sstmt = selectStmt.value();
            while (true) {
                auto step = sstmt.step();
                if (!step) {
                    return rollback(step.error());
                }
                if (!step.value()) {
                    break;
                }
                existing.insert(sstmt.getString(0));
            }

            if (auto clearTemp = db.execute("DELETE FROM temp_existing_document_hashes");
                !clearTemp) {
                return rollback(clearTemp.error());
            }

            auto commitResult = db.execute("COMMIT");
            if (!commitResult) {
                db.execute("ROLLBACK");
                return commitResult.error();
            }

            return existing;
        });
}

Result<std::vector<ListDocumentProjection>>
MetadataRepository::queryDocumentsForListProjection(const DocumentQueryOptions& requested) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::queryDocumentsForListProjection");
    auto options = requested;
    options.usePathLocations = requested.usePathLocations && hasDocumentPaths_;
    options.containsUsesFts = requested.containsUsesFts && !options.usePathLocations;
    YAMS_PLOT("metadata_repo::list_limit", static_cast<int64_t>(options.limit));
    YAMS_PLOT("metadata_repo::list_offset", static_cast<int64_t>(options.offset));
    auto result = executeReadQuery<std::vector<ListDocumentProjection>>(
        [&](Database& db) -> Result<std::vector<ListDocumentProjection>> {
            const auto runOnce = [&](bool useFts) -> Result<std::vector<ListDocumentProjection>> {
                const bool joinFtsForContains = useFts && options.containsFragment &&
                                                !options.containsFragment->empty() &&
                                                pathFtsAvailable_;

                std::string sql =
                    "SELECT documents.id, documents.file_path, documents.file_name, "
                    "documents.file_extension, documents.file_size, documents.sha256_hash, "
                    "documents.mime_type, documents.created_time, documents.modified_time, "
                    "documents.indexed_time, documents.extraction_status FROM documents";
                if (joinFtsForContains)
                    sql += " JOIN documents_path_fts ON documents.id = documents_path_fts.rowid";

                auto opts = options;
                opts.containsUsesFts = useFts;
                std::vector<std::pair<std::string, std::string>> pushedMetadataFilters;
                if (opts.usePathLocations && !opts.metadataFilters.empty()) {
                    pushedMetadataFilters = std::move(opts.metadataFilters);
                    opts.metadataFilters.clear();
                }
                std::vector<std::string> conditions;
                std::vector<BindParam> params;
                appendDocumentQueryFilters(opts, joinFtsForContains, hasPathIndexing_, conditions,
                                           params, false, hasExpiresAt_);

                if (!conditions.empty()) {
                    sql += " WHERE ";
                    for (size_t i = 0; i < conditions.size(); ++i) {
                        if (i > 0)
                            sql += " AND ";
                        sql += conditions[i];
                    }
                }

                if (opts.orderByNameAsc) {
                    sql += " ORDER BY file_name ASC";
                } else if (opts.orderByIndexedDesc) {
                    sql += " ORDER BY indexed_time DESC, id DESC";
                }

                if (opts.limit > 0) {
                    sql += " LIMIT ?";
                    addIntParam(params, opts.limit);
                }
                if (opts.offset > 0) {
                    sql += " OFFSET ?";
                    addIntParam(params, opts.offset);
                }

                if (opts.usePathLocations) {
                    const std::size_t baseConditions =
                        (!opts.includeExpired && hasExpiresAt_) ? 1U : 0U;
                    const bool unfilteredForTopK = (conditions.size() == baseConditions) &&
                                                   !joinFtsForContains &&
                                                   pushedMetadataFilters.empty();
                    int topKLimit = 0;
                    if (unfilteredForTopK && opts.limit > 0 &&
                        (opts.orderByIndexedDesc || opts.orderByNameAsc)) {
                        const int64_t combined = static_cast<int64_t>(opts.limit) +
                                                 static_cast<int64_t>(std::max(0, opts.offset));
                        if (combined > 0 && combined <= std::numeric_limits<int>::max()) {
                            topKLimit = static_cast<int>(combined);
                        }
                    }
                    std::vector<BindParam> cteParams;
                    sql.insert(0,
                               repository::documentPathQueryCte(
                                   opts.currentPathsOnly, opts.includeExpired, hasExpiresAt_,
                                   topKLimit, opts.orderByIndexedDesc, opts.orderByNameAsc,
                                   pushedMetadataFilters.empty() ? nullptr : &pushedMetadataFilters,
                                   pushedMetadataFilters.empty() ? nullptr : &cteParams));
                    if (!cteParams.empty()) {
                        cteParams.insert(cteParams.end(), std::make_move_iterator(params.begin()),
                                         std::make_move_iterator(params.end()));
                        params = std::move(cteParams);
                    }
                }
                return executePreparedVectorQuery<ListDocumentProjection>(
                    db, sql, params,
                    [&](const Statement& stmt) { return mapListProjectionRow(stmt); });
            };

            const bool tryFts = options.containsFragment && options.containsUsesFts &&
                                !options.containsFragment->empty() && pathFtsAvailable_;
            auto execResult = runOnce(tryFts);
            if (!execResult && tryFts) {
                return runOnce(false);
            }
            return execResult;
        });
    if (result) {
        YAMS_PLOT("metadata_repo::list_projection_results",
                  static_cast<int64_t>(result.value().size()));
    }
    return result;
}

Result<std::vector<GrepCandidateProjection>>
MetadataRepository::queryDocumentsForGrepCandidates(const DocumentQueryOptions& requested) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::queryDocumentsForGrepCandidates");
    auto options = requested;
    options.usePathLocations = requested.usePathLocations && hasDocumentPaths_;
    options.containsUsesFts = requested.containsUsesFts && !options.usePathLocations;
    YAMS_PLOT("metadata_repo::grep_candidates_limit", static_cast<int64_t>(options.limit));
    YAMS_PLOT("metadata_repo::grep_candidates_offset", static_cast<int64_t>(options.offset));

    constexpr std::size_t kMaxDocumentIdChunkSize = 300;
    if (options.documentIds.size() > kMaxDocumentIdChunkSize) {
        std::vector<int64_t> uniqueIds = options.documentIds;
        std::sort(uniqueIds.begin(), uniqueIds.end());
        uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
        if (uniqueIds.size() <= kMaxDocumentIdChunkSize) {
            options.documentIds = std::move(uniqueIds);
        } else {
            std::vector<GrepCandidateProjection> merged;
            merged.reserve(uniqueIds.size());
            for (std::size_t start = 0; start < uniqueIds.size();
                 start += kMaxDocumentIdChunkSize) {
                const std::size_t end = std::min(uniqueIds.size(), start + kMaxDocumentIdChunkSize);
                auto chunkOpts = options;
                chunkOpts.limit = 0;
                chunkOpts.offset = 0;
                chunkOpts.documentIds.assign(uniqueIds.begin() + static_cast<std::ptrdiff_t>(start),
                                             uniqueIds.begin() + static_cast<std::ptrdiff_t>(end));
                auto chunkRes = queryDocumentsForGrepCandidates(chunkOpts);
                if (!chunkRes) {
                    return chunkRes.error();
                }
                merged.insert(merged.end(), std::make_move_iterator(chunkRes.value().begin()),
                              std::make_move_iterator(chunkRes.value().end()));
            }
            std::sort(merged.begin(), merged.end(),
                      [](const GrepCandidateProjection& a, const GrepCandidateProjection& b) {
                          if (a.indexedTime != b.indexedTime) {
                              return a.indexedTime > b.indexedTime;
                          }
                          return a.id > b.id;
                      });
            if (options.offset > 0) {
                const auto skip =
                    std::min<std::size_t>(merged.size(), static_cast<std::size_t>(options.offset));
                merged.erase(merged.begin(), merged.begin() + static_cast<std::ptrdiff_t>(skip));
            }
            if (options.limit > 0 && merged.size() > static_cast<std::size_t>(options.limit)) {
                merged.resize(static_cast<std::size_t>(options.limit));
            }
            YAMS_PLOT("metadata_repo::grep_candidates_results",
                      static_cast<int64_t>(merged.size()));
            return merged;
        }
    }

    auto result = executeReadQuery<std::vector<GrepCandidateProjection>>(
        [&](Database& db) -> Result<std::vector<GrepCandidateProjection>> {
            const auto runOnce = [&](bool useFts) -> Result<std::vector<GrepCandidateProjection>> {
                const bool joinFtsForContains = useFts && options.containsFragment &&
                                                !options.containsFragment->empty() &&
                                                pathFtsAvailable_;

                // Lightweight projection: what grep needs for candidate discovery and hot/cold
                // classification, plus the index time the CLI freshness check compares against.
                std::string sql =
                    "SELECT documents.id, documents.file_path, documents.file_size, "
                    "documents.sha256_hash, documents.mime_type, documents.content_extracted, "
                    "documents.indexed_time "
                    "FROM documents";
                if (joinFtsForContains)
                    sql += " JOIN documents_path_fts ON documents.id = documents_path_fts.rowid";

                auto opts = options;
                opts.containsUsesFts = useFts;
                std::vector<int64_t> pushedDocumentIds;
                if (opts.usePathLocations && !opts.documentIds.empty()) {
                    pushedDocumentIds = std::move(opts.documentIds);
                    opts.documentIds.clear();
                }
                std::vector<std::string> conditions;
                std::vector<BindParam> params;
                appendDocumentQueryFilters(opts, joinFtsForContains, hasPathIndexing_, conditions,
                                           params, false, hasExpiresAt_);

                if (!conditions.empty()) {
                    sql += " WHERE ";
                    for (size_t i = 0; i < conditions.size(); ++i) {
                        if (i > 0)
                            sql += " AND ";
                        sql += conditions[i];
                    }
                }

                // Grep should prefer the freshest indexed snapshot when candidate caps apply,
                // especially for path-scoped queries that may have multiple historical versions.
                sql += " ORDER BY documents.indexed_time DESC, documents.id DESC";

                if (opts.limit > 0) {
                    sql += " LIMIT ?";
                    addIntParam(params, opts.limit);
                }
                if (opts.offset > 0) {
                    sql += " OFFSET ?";
                    addIntParam(params, opts.offset);
                }

                if (opts.usePathLocations) {
                    const std::size_t baseConditions =
                        (!opts.includeExpired && hasExpiresAt_) ? 1U : 0U;
                    const bool unfilteredForTopK = (conditions.size() == baseConditions) &&
                                                   !joinFtsForContains && pushedDocumentIds.empty();
                    int topKLimit = 0;
                    if (unfilteredForTopK && opts.limit > 0 &&
                        (opts.orderByIndexedDesc || opts.orderByNameAsc)) {
                        const int64_t combined = static_cast<int64_t>(opts.limit) +
                                                 static_cast<int64_t>(std::max(0, opts.offset));
                        if (combined > 0 && combined <= std::numeric_limits<int>::max()) {
                            topKLimit = static_cast<int>(combined);
                        }
                    }
                    std::vector<BindParam> cteParams;
                    sql.insert(0, repository::documentPathQueryCte(
                                      opts.currentPathsOnly, opts.includeExpired, hasExpiresAt_,
                                      topKLimit, opts.orderByIndexedDesc, opts.orderByNameAsc,
                                      nullptr, pushedDocumentIds.empty() ? nullptr : &cteParams,
                                      pushedDocumentIds));
                    if (!cteParams.empty()) {
                        cteParams.insert(cteParams.end(), std::make_move_iterator(params.begin()),
                                         std::make_move_iterator(params.end()));
                        params = std::move(cteParams);
                    }
                }
                return executePreparedVectorQuery<GrepCandidateProjection>(
                    db, sql, params, [&](const Statement& stmt) {
                        GrepCandidateProjection p;
                        p.id = stmt.getInt64(0);
                        p.filePath = stmt.getString(1);
                        p.fileSize = stmt.getInt64(2);
                        p.sha256Hash = stmt.getString(3);
                        p.mimeType = stmt.getString(4);
                        p.contentExtracted = stmt.getInt(5) != 0;
                        p.indexedTime = stmt.getInt64(6);
                        return p;
                    });
            };

            const bool tryFts = options.containsFragment && options.containsUsesFts &&
                                !options.containsFragment->empty() && pathFtsAvailable_;
            auto execResult = runOnce(tryFts);
            if (!execResult && tryFts) {
                return runOnce(false);
            }
            return execResult;
        });
    if (result) {
        YAMS_PLOT("metadata_repo::grep_candidates_results",
                  static_cast<int64_t>(result.value().size()));
    }
    return result;
}

Result<std::unordered_map<std::string, int64_t>>
MetadataRepository::getDocumentCountsByExtension() {
    return executeReadQuery<std::unordered_map<std::string, int64_t>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, int64_t>> {
            using yams::metadata::sql::QuerySpec;
            QuerySpec spec{};
            spec.table = "documents";
            spec.columns = {"file_extension", "COUNT(*) as count"};
            spec.orderBy = std::optional<std::string>("count DESC");
            spec.groupBy = std::optional<std::string>("file_extension");
            auto stmtResult = db.prepare(yams::metadata::sql::buildSelect(spec));

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::unordered_map<std::string, int64_t> result;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                result[stmt.getString(0)] = stmt.getInt64(1);
            }

            return result;
        });
}

Result<storage::CorpusStats> MetadataRepository::getCorpusStats() {
    constexpr auto kCorpusStatsOverlayTtl = std::chrono::minutes(5);
    const bool countersPrimedForOverlay = countersInitialized_.load(std::memory_order_acquire);
    auto makeOnlineOverlayInput = [&]() {
        CorpusStatsOverlayInput input;
        input.docCount = static_cast<int64_t>(cachedDocumentCount_.load(std::memory_order_relaxed));
        input.embeddedCount =
            static_cast<int64_t>(cachedEmbeddedCount_.load(std::memory_order_relaxed));
        input.totalSizeBytes =
            static_cast<int64_t>(cachedTotalSizeBytes_.load(std::memory_order_relaxed));
        input.docsWithTags =
            static_cast<int64_t>(cachedDocsWithTags_.load(std::memory_order_relaxed));
        input.tagCount = static_cast<int64_t>(cachedTagCount_.load(std::memory_order_relaxed));
        input.codeDocCount =
            static_cast<int64_t>(cachedCodeDocCount_.load(std::memory_order_relaxed));
        input.proseDocCount =
            static_cast<int64_t>(cachedProseDocCount_.load(std::memory_order_relaxed));
        input.binaryDocCount =
            static_cast<int64_t>(cachedBinaryDocCount_.load(std::memory_order_relaxed));
        input.pathDepthSum =
            static_cast<int64_t>(cachedPathDepthSum_.load(std::memory_order_relaxed));
        input.pathDepthMax =
            static_cast<int64_t>(cachedPathDepthMax_.load(std::memory_order_relaxed));
        input.contentExtractedCount =
            static_cast<int64_t>(cachedExtractedCount_.load(std::memory_order_relaxed));
        input.ftsIndexedCount =
            static_cast<int64_t>(cachedIndexedCount_.load(std::memory_order_relaxed));

        const auto kgCounts =
            kgStore_ ? kgStore_->getEntityCountSnapshot() : KGEntityCountSnapshot{};
        input.symbolCount = kgCounts.totalCount;
        input.nativeSymbolCount = kgCounts.nativeSymbolCount;
        input.nerEntityCount = kgCounts.nerEntityCount;
        input.kgEdgeCount = kgCounts.edgeCount;
        input.kgAliasCount = kgCounts.aliasCount;

        {
            std::lock_guard<std::mutex> lock(extensionStatsMutex_);
            input.extensionCounts = cachedExtensionCounts_;
        }
        return input;
    };

    auto mergeOnlineOverlay = [&](storage::CorpusStats stats) {
        return applyCorpusStatsOnlineOverlay(std::move(stats), makeOnlineOverlayInput());
    };

    // Check cache first (reader lock)
    {
        std::shared_lock<std::shared_mutex> readLock(corpusStatsMutex_);
        if (cachedCorpusStats_) {
            auto now = std::chrono::steady_clock::now();
            auto age = std::chrono::duration_cast<std::chrono::seconds>(now - corpusStatsCachedAt_);

            // Check if cache is still valid:
            // 1. Not explicitly marked stale via signalCorpusStatsStale()
            // 2. Within TTL
            // 3. Document count hasn't changed significantly
            bool isStale = corpusStatsStale_.load(std::memory_order_acquire);
            auto currentDocCount = cachedDocumentCount_.load(std::memory_order_relaxed);
            bool docCountUnchanged = (currentDocCount == corpusStatsDocCount_);

            if (!isStale && age < kCorpusStatsTtl && docCountUnchanged) {
                return *cachedCorpusStats_;
            }

            if (countersPrimedForOverlay && age < kCorpusStatsOverlayTtl) {
                // When the cache is explicitly stale, refresh KG entity counters
                // from the DB before merging — in-memory atomics may have drifted
                // from direct DB writes (e.g., addDocEntities via WriteBatch).
                if (isStale && kgStore_) {
                    kgStore_->initializeEntityCountSnapshot();
                }
                auto merged = mergeOnlineOverlay(*cachedCorpusStats_);
                if (isStale || !docCountUnchanged) {
                    return merged;
                }
            }
        }
    }

    // Cold-start shortcut: if live counters are primed (initializeCounters
    // ran during startup) but the cache hasn't been populated yet, synthesize
    // a stats object from the in-memory atomics instead of running the full
    // documents-table reconcile below. On a 32k-doc corpus the reconcile costs
    // ~5s and was previously gating the Search Engine build critical path.
    // The synthesized stats are marked stale so the next call after
    // kCorpusStatsOverlayTtl (5 min) promotes to a reconciled snapshot.
    // Only worthwhile on large corpora: the overlay is lossy (no pathDepthMin,
    // approximated ratios), and below this size the reconcile is cheap, so
    // small corpora (tests, fresh CLI stores) always get exact stats.
    constexpr uint64_t kColdStartOverlayMinDocs = 4096;
    if (countersPrimedForOverlay &&
        cachedDocumentCount_.load(std::memory_order_relaxed) >= kColdStartOverlayMinDocs) {
        storage::CorpusStats baseline;
        auto merged = mergeOnlineOverlay(baseline);
        {
            std::unique_lock<std::shared_mutex> writeLock(corpusStatsMutex_);
            if (!cachedCorpusStats_) {
                cachedCorpusStats_ = std::make_unique<storage::CorpusStats>(merged);
                corpusStatsCachedAt_ = std::chrono::steady_clock::now();
                corpusStatsDocCount_ = cachedDocumentCount_.load(std::memory_order_relaxed);
                corpusStatsStale_.store(true, std::memory_order_release);
            }
        }
        return merged;
    }

    // Cache miss or stale - compute fresh stats
    auto result =
        executeReadQuery<storage::CorpusStats>([&](Database& db) -> Result<storage::CorpusStats> {
            storage::CorpusStats stats;

            // 1. Basic document metrics: count, total size, avg size, path depth
            {
                auto stmtResult = db.prepare(R"(
                    SELECT
                        COUNT(*) as doc_count,
                        COALESCE(SUM(file_size), 0) as total_size,
                        COALESCE(AVG(file_size), 0) as avg_size,
                        COALESCE(AVG(path_depth), 0) as avg_depth,
                        COALESCE(MAX(path_depth), 0) as max_depth,
                        COALESCE(AVG(path_depth) - MIN(path_depth), 0) as relative_depth_avg
                    FROM documents
                )");
                if (!stmtResult)
                    return stmtResult.error();

                auto& stmt = stmtResult.value();
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (stepResult.value()) {
                    stats.docCount = stmt.getInt64(0);
                    stats.totalSizeBytes = stmt.getInt64(1);
                    stats.avgDocLengthBytes = stmt.getDouble(2);
                    stats.pathDepthAvg = stmt.getDouble(3);
                    stats.pathDepthMax = stmt.getDouble(4);
                    stats.pathRelativeDepthAvg = stmt.getDouble(5);
                }
            }

            // Early return if no documents
            if (stats.docCount == 0) {
                stats.computedAtMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                         std::chrono::system_clock::now().time_since_epoch())
                                         .count();
                return stats;
            }

            // 2. Extension counts and content type classification
            {
                auto stmtResult = db.prepare(R"(
                    SELECT file_extension, COUNT(*) as count
                    FROM documents
                    GROUP BY file_extension
                    ORDER BY count DESC
                )");
                if (!stmtResult)
                    return stmtResult.error();

                auto& stmt = stmtResult.value();
                int64_t codeCount = 0;
                int64_t proseCount = 0;
                int64_t binaryCount = 0;

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult)
                        return stepResult.error();
                    if (!stepResult.value())
                        break;

                    std::string ext = stmt.getString(0);
                    int64_t count = stmt.getInt64(1);
                    stats.extensionCounts[ext] = count;

                    // Normalize extension to lowercase with leading dot
                    std::string extLower = ext;
                    std::transform(extLower.begin(), extLower.end(), extLower.begin(),
                                   [](unsigned char c) { return std::tolower(c); });
                    if (!extLower.empty() && extLower[0] != '.') {
                        extLower = "." + extLower;
                    }

                    // Classify by extension
                    if (storage::detail::kCodeExtensions.contains(extLower)) {
                        codeCount += count;
                    } else if (storage::detail::kProseExtensions.contains(extLower)) {
                        proseCount += count;
                    } else if (storage::detail::kBinaryExtensions.contains(extLower)) {
                        binaryCount += count;
                    }
                    // Unknown extensions are not counted (could be either)
                }

                // Calculate ratios
                double total = static_cast<double>(stats.docCount);
                stats.codeRatio = static_cast<double>(codeCount) / total;
                stats.proseRatio = static_cast<double>(proseCount) / total;
                stats.binaryRatio = static_cast<double>(binaryCount) / total;
            }

            // 3. Embedding coverage
            {
                auto stmtResult = db.prepare(R"(
                    SELECT COUNT(*) FROM document_embeddings_status WHERE has_embedding = 1
                )");
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.embeddingCount = stmt.getInt64(0);
                        stats.embeddingCoverage = static_cast<double>(stats.embeddingCount) /
                                                  static_cast<double>(stats.docCount);
                    }
                }
                // If table doesn't exist or query fails, counts stay at 0
            }

            // 4. Tag coverage (metadata keys starting with 'tag')
            {
                auto stmtResult = db.prepare(R"(
                    SELECT COUNT(DISTINCT document_id), COUNT(*)
                    FROM metadata
                    WHERE key = 'tag' OR key LIKE 'tag:%'
                )");
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.docsWithTags = stmt.getInt64(0);
                        stats.tagCount = stmt.getInt64(1);
                        stats.tagCoverage = static_cast<double>(stats.docsWithTags) /
                                            static_cast<double>(stats.docCount);
                    }
                }
            }

            // 5. KG symbol count (check if kg_doc_entities table exists first)
            {
                // Check if table exists
                auto checkResult = db.prepare(R"(
                    SELECT COUNT(*) FROM sqlite_master
                    WHERE type='table' AND name='kg_doc_entities'
                )");
                bool tableExists = false;
                if (checkResult) {
                    auto& stmt = checkResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        tableExists = stmt.getInt64(0) > 0;
                    }
                }

                if (tableExists) {
                    // Total count (all extractors) — preserves hasKnowledgeGraph() behaviour.
                    auto stmtResult = db.prepare("SELECT COUNT(*) FROM kg_doc_entities");
                    if (stmtResult) {
                        auto& stmt = stmtResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.symbolCount = stmt.getInt64(0);
                            stats.symbolDensity = static_cast<double>(stats.symbolCount) /
                                                  static_cast<double>(stats.docCount);
                        }
                    }

                    // Legacy native code symbols (extractor removed in v0.20; zero on new corpora).
                    auto nativeResult = db.prepare("SELECT COUNT(*) FROM kg_doc_entities"
                                                   " WHERE extractor = 'symbol_extractor_v1'");
                    if (nativeResult) {
                        auto& stmt = nativeResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.nativeSymbolCount = stmt.getInt64(0);
                            stats.nativeSymbolDensity =
                                static_cast<double>(stats.nativeSymbolCount) /
                                static_cast<double>(stats.docCount);
                        }
                    }

                    // GLiNER NER annotations.
                    auto nerResult = db.prepare("SELECT COUNT(*) FROM kg_doc_entities"
                                                " WHERE extractor LIKE 'gliner%'");
                    if (nerResult) {
                        auto& stmt = nerResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.nerEntityCount = stmt.getInt64(0);
                            stats.nerEntityDensity = static_cast<double>(stats.nerEntityCount) /
                                                     static_cast<double>(stats.docCount);
                        }
                    }
                }
            }

            // 5a. Content extracted count
            {
                auto stmtResult =
                    db.prepare("SELECT COUNT(*) FROM documents WHERE content_extracted = 1");
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.contentExtractedCount = stmt.getInt64(0);
                        stats.contentExtractedCoverage =
                            static_cast<double>(stats.contentExtractedCount) /
                            static_cast<double>(stats.docCount);
                    }
                }
            }

            // 5b. FTS indexed count (documents with an FTS row)
            {
                auto stmtResult = db.prepare("SELECT COUNT(*) FROM documents_fts_docsize");
                if (!stmtResult) {
                    stmtResult = db.prepare("SELECT COUNT(*) FROM documents_fts");
                }
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.ftsIndexedCount = stmt.getInt64(0);
                        stats.ftsIndexedCoverage = static_cast<double>(stats.ftsIndexedCount) /
                                                   static_cast<double>(stats.docCount);
                    }
                }
            }

            // 5c. Title coverage (metadata key = 'title')
            {
                auto stmtResult = db.prepare(
                    "SELECT COUNT(DISTINCT document_id) FROM metadata WHERE key = 'title'");
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.titleCount = stmt.getInt64(0);
                        stats.titleCoverage = static_cast<double>(stats.titleCount) /
                                              static_cast<double>(stats.docCount);
                    }
                }
            }

            // 5d. Language coverage (document_content.language is non-empty)
            {
                auto stmtResult = db.prepare("SELECT COUNT(*) FROM document_content "
                                             "WHERE language IS NOT NULL AND language != ''");
                if (stmtResult) {
                    auto& stmt = stmtResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        stats.docsWithLanguage = stmt.getInt64(0);
                        stats.languageCoverage = static_cast<double>(stats.docsWithLanguage) /
                                                 static_cast<double>(stats.docCount);
                    }
                }
            }

            // 5e. KG edge density (check if kg_edges table exists first)
            {
                auto checkResult = db.prepare(R"(
                    SELECT COUNT(*) FROM sqlite_master
                    WHERE type='table' AND name='kg_edges'
                )");
                bool edgeTableExists = false;
                if (checkResult) {
                    auto& stmt = checkResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        edgeTableExists = stmt.getInt64(0) > 0;
                    }
                }
                if (edgeTableExists) {
                    auto stmtResult = db.prepare("SELECT COUNT(*) FROM kg_edges");
                    if (stmtResult) {
                        auto& stmt = stmtResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.kgEdgeCount = stmt.getInt64(0);
                            stats.kgEdgeDensity = static_cast<double>(stats.kgEdgeCount) /
                                                  static_cast<double>(stats.docCount);
                        }
                    }
                    // Relational structure only; see CorpusStats::kgRelationalEdgeCount.
                    auto relationalResult = db.prepare(R"(
                        SELECT COUNT(*) FROM kg_edges WHERE relation NOT IN (
                            'semantic_neighbor',
                            'has_version', 'path_version', 'has_blob', 'blob_at_path',
                            'renamed_to', 'moved_to', 'contains', 'has_tag',
                            'contains_segment', 'segment_of',
                            'mentioned_in', 'title_mentions', 'mentioned_in_segment',
                            'primary_topic_of', 'observed_as',
                            'member_of', 'overlaps', 'medoid_of', 'subcluster_of'
                        )
                    )");
                    if (relationalResult) {
                        auto& stmt = relationalResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.kgRelationalEdgeCount = stmt.getInt64(0);
                            stats.kgRelationalEdgeDensity =
                                static_cast<double>(stats.kgRelationalEdgeCount) /
                                static_cast<double>(stats.docCount);
                        }
                    }
                }
            }

            // 5f. KG alias density (check if kg_aliases table exists)
            {
                auto checkResult = db.prepare(R"(
                    SELECT COUNT(*) FROM sqlite_master
                    WHERE type='table' AND name='kg_aliases'
                )");
                bool aliasTableExists = false;
                if (checkResult) {
                    auto& stmt = checkResult.value();
                    auto stepResult = stmt.step();
                    if (stepResult && stepResult.value()) {
                        aliasTableExists = stmt.getInt64(0) > 0;
                    }
                }
                if (aliasTableExists) {
                    auto stmtResult = db.prepare("SELECT COUNT(*) FROM kg_aliases");
                    if (stmtResult) {
                        auto& stmt = stmtResult.value();
                        auto stepResult = stmt.step();
                        if (stepResult && stepResult.value()) {
                            stats.kgAliasCount = stmt.getInt64(0);
                            stats.kgAliasDensity = static_cast<double>(stats.kgAliasCount) /
                                                   static_cast<double>(stats.docCount);
                        }
                    }
                }
            }

            // 6. Set timestamp
            stats.computedAtMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count();
            stats.usedOnlineOverlay = false;
            stats.reconciledComputedAtMs = stats.computedAtMs;
            stats.pathDepthMaxApproximate = false;

            return stats;
        });

    // Cache the result if successful
    if (result.has_value()) {
        std::unique_lock<std::shared_mutex> writeLock(corpusStatsMutex_);
        cachedCorpusStats_ = std::make_unique<storage::CorpusStats>(result.value());
        corpusStatsCachedAt_ = std::chrono::steady_clock::now();
        corpusStatsDocCount_ = cachedDocumentCount_.load(std::memory_order_relaxed);
        // Clear stale flag after successful recomputation
        corpusStatsStale_.store(false, std::memory_order_release);
    }

    return result;
}

void MetadataRepository::signalCorpusStatsStale() {
    // Lightweight signal - just set the flag, don't recompute.
    // Actual recomputation is deferred to next getCorpusStats() call.
    corpusStatsStaleSignals_.fetch_add(1, std::memory_order_relaxed);
    bool expected = false;
    if (!corpusStatsStale_.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
        corpusStatsStaleRedundantSignals_.fetch_add(1, std::memory_order_relaxed);
    }
}

void MetadataRepository::bumpChangeSequence(uint64_t delta) const {
    if (delta == 0) {
        return;
    }
    // seq_cst pairs with addChangeListener()'s seq_cst store of changeListenerCount_ + caller's
    // seq_cst load of metadataChangeCounter_ (Dekker protocol) to prevent lost wakeups.
    const uint64_t nextSeq =
        metadataChangeCounter_.fetch_add(delta, std::memory_order_seq_cst) + delta;
    if (changeListenerCount_.load(std::memory_order_seq_cst) == 0) {
        return;
    }
    std::vector<std::function<void(uint64_t)>> snapshot;
    {
        std::lock_guard<std::mutex> lock(changeListenersMutex_);
        snapshot.reserve(changeListeners_.size());
        for (const auto& [id, cb] : changeListeners_) {
            (void)id;
            if (cb) {
                snapshot.push_back(cb);
            }
        }
    }
    for (const auto& cb : snapshot) {
        try {
            cb(nextSeq);
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
    }
}

uint64_t MetadataRepository::addChangeListener(std::function<void(uint64_t)> callback) {
    if (!callback) {
        return 0;
    }
    const uint64_t id = nextChangeListenerId_.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(changeListenersMutex_);
    changeListeners_.emplace(id, std::move(callback));
    changeListenerCount_.store(changeListeners_.size(), std::memory_order_seq_cst);
    return id;
}

void MetadataRepository::removeChangeListener(uint64_t listenerId) {
    if (listenerId == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(changeListenersMutex_);
    if (changeListeners_.erase(listenerId) > 0) {
        changeListenerCount_.store(changeListeners_.size(), std::memory_order_seq_cst);
    }
}

int64_t MetadataRepository::getNextExpiryEpoch() const {
    return nextExpiryEpoch_.load(std::memory_order_acquire);
}

void MetadataRepository::noteDocumentExpiry(
    const std::optional<std::chrono::sys_seconds>& expiresAt) const {
    if (!expiresAt.has_value()) {
        return;
    }
    const int64_t expEpoch = expiresAt->time_since_epoch().count();
    if (expEpoch <= 0) {
        return;
    }
    // Serialize with refreshNextExpiryEpochLocked() so a concurrent SQLite MIN(expires_at)
    // snapshot refresh cannot clobber a newly committed earlier expiry. Only taken when a
    // document actually has a TTL, keeping normal non-TTL inserts lock-free.
    std::lock_guard<std::mutex> lock(nextExpiryRefreshMutex_);
    const int64_t current = nextExpiryEpoch_.load(std::memory_order_acquire);
    if (current == 0 || expEpoch < current) {
        nextExpiryEpoch_.store(expEpoch, std::memory_order_release);
    }
}

bool MetadataRepository::hasElapsedExpiry() const {
    const int64_t nextExp = nextExpiryEpoch_.load(std::memory_order_acquire);
    if (nextExp <= 0) {
        return false;
    }
    const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                              std::chrono::system_clock::now().time_since_epoch())
                              .count();
    return nowEpoch >= nextExp;
}

void MetadataRepository::refreshNextExpiryEpochLocked(int64_t nowEpoch) {
    if (!hasExpiresAt_) {
        nextExpiryEpoch_.store(0, std::memory_order_release);
        return;
    }
    auto nextRes = executeReadQuery<int64_t>([nowEpoch](Database& db) -> Result<int64_t> {
        YAMS_TRY_UNWRAP(
            stmt, db.prepareCached("SELECT MIN(expires_at) FROM documents WHERE expires_at > ?"));
        YAMS_TRY(stmt->bind(1, nowEpoch));
        YAMS_TRY_UNWRAP(hasRow, stmt->step());
        if (!hasRow || stmt->isNull(0)) {
            return int64_t{0};
        }
        return stmt->getInt64(0);
    });
    if (nextRes) {
        nextExpiryEpoch_.store(nextRes.value(), std::memory_order_release);
    } else {
        // Retry on next read instead of silently disarming expiry invalidation.
        nextExpiryEpoch_.store(nowEpoch, std::memory_order_release);
    }
}

std::optional<uint64_t> MetadataRepository::tryGetChangeSequence() const {
    if (hasElapsedExpiry()) {
        return std::nullopt;
    }
    return metadataChangeCounter_.load(std::memory_order_seq_cst);
}

uint64_t MetadataRepository::getChangeSequence() {
    const int64_t nextExp = nextExpiryEpoch_.load(std::memory_order_acquire);
    if (nextExp > 0) {
        const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();
        if (nowEpoch >= nextExp) {
            bool expired = false;
            {
                std::lock_guard<std::mutex> lock(nextExpiryRefreshMutex_);
                const int64_t lockedNext = nextExpiryEpoch_.load(std::memory_order_acquire);
                if (lockedNext > 0 && nowEpoch >= lockedNext) {
                    // Refresh nextExpiryEpoch_ BEFORE notifying listeners so woken waiters do not
                    // observe a stale elapsed expiry and stampede into SQLite.
                    refreshNextExpiryEpochLocked(nowEpoch);
                    expired = true;
                }
            }
            if (expired) {
                // Invoke change listeners strictly outside nextExpiryRefreshMutex_.
                bumpChangeSequence(1);
            }
        }
    }
    return metadataChangeCounter_.load(std::memory_order_seq_cst);
}

// -----------------------------------------------------------------------------
// SymSpell fuzzy search (SQLite-backed, incremental)
// -----------------------------------------------------------------------------

Result<void> MetadataRepository::ensureSymSpellInitialized() {
    if (symspellInitialized_.load(std::memory_order_acquire)) {
        return {};
    }

    std::lock_guard<std::mutex> lock(symspellInitMutex_);
    if (symspellInitialized_.load(std::memory_order_relaxed)) {
        return {};
    }

    // SymSpellSearch stores a raw sqlite3* pointer and assumes it remains valid
    // for its entire lifetime. Do not satisfy that lifetime by permanently
    // leasing a pooled connection: single-connection pools would be starved for
    // the rest of the process. The persistent lookup handle is read-only; writes
    // are short-lived and routed through WriteCoordinator/addSymSpellTerms().
    auto db = std::make_unique<Database>();
    auto openResult = db->open(pool_.dbPath(), ConnectionMode::ReadOnly);
    if (!openResult) {
        return openResult.error();
    }

    sqlite3* rawDb = db->rawHandle();
    if (!rawDb) {
        return Error{ErrorCode::DatabaseError, "Failed to get raw SQLite handle"};
    }

    (void)db->execute("PRAGMA busy_timeout = 5000");

    // Create the read-only search index instance. Schema creation is a write and
    // stays on the write path below; migrations normally create these tables.
    try {
        symspellDb_ = std::move(db);
        symspellIndex_ = std::make_unique<search::SymSpellSearch>(rawDb, 2, 7, true);
    } catch (const std::exception& ex) {
        symspellDb_.reset();
        symspellIndex_.reset();
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to initialize read-only SymSpell index: ") + ex.what()};
    }
    symspellInitialized_.store(true, std::memory_order_release);

    spdlog::info("SymSpell fuzzy search index initialized");
    return {};
}

void MetadataRepository::addSymSpellTerm(std::string_view term, int64_t frequency) {
    if (term.empty() || frequency <= 0) {
        return;
    }

    std::string ownedTerm(term);
    auto result = executeWriteQuery<void>([&](Database& db) -> Result<void> {
        sqlite3* rawDb = db.rawHandle();
        if (!rawDb) {
            return Error{ErrorCode::DatabaseError, "Failed to get raw SQLite handle"};
        }
        auto schemaResult = search::SymSpellSearch::initializeSchema(rawDb);
        if (!schemaResult) {
            return schemaResult.error();
        }
        search::SymSpellSearch writer(rawDb);
        auto addResult = writer.addTerm(ownedTerm, frequency);
        if (!addResult) {
            return addResult.error();
        }
        return Result<void>();
    });

    if (!result) {
        spdlog::warn("SymSpell term write failed for '{}': {}", ownedTerm, result.error().message);
    }
}

void MetadataRepository::addSymSpellTerms(const std::vector<std::string>& terms) {
    (void)tryAddSymSpellTerms(terms);
}

void MetadataRepository::addSymSpellTerms(
    const std::vector<std::pair<std::string, int64_t>>& terms) {
    (void)tryAddSymSpellTerms(terms);
}

Result<void> MetadataRepository::tryAddSymSpellTerms(const std::vector<std::string>& terms) {
    std::vector<std::pair<std::string, int64_t>> batch;
    batch.reserve(terms.size());
    for (const auto& term : terms) {
        if (!term.empty()) {
            batch.emplace_back(term, 1);
        }
    }
    return tryAddSymSpellTerms(batch);
}

Result<void>
MetadataRepository::tryAddSymSpellTerms(const std::vector<std::pair<std::string, int64_t>>& terms) {
    std::vector<std::pair<std::string, int64_t>> filtered;
    filtered.reserve(terms.size());
    for (const auto& [term, frequency] : terms) {
        if (!term.empty() && frequency > 0) {
            filtered.emplace_back(term, frequency);
        }
    }
    if (filtered.empty()) {
        return Result<void>();
    }

    constexpr std::size_t kTermsPerChunk = 2048;

    auto applyChunk = [&](const std::vector<std::pair<std::string, int64_t>>& chunk) {
        auto result = executeWriteQuery<void>([&](Database& db) -> Result<void> {
            sqlite3* rawDb = db.rawHandle();
            if (!rawDb) {
                return Error{ErrorCode::DatabaseError, "Failed to get raw SQLite handle"};
            }
            if (!symspellSchemaReady_.load(std::memory_order_acquire)) {
                auto schemaResult = search::SymSpellSearch::initializeSchema(rawDb);
                if (!schemaResult) {
                    return schemaResult.error();
                }
                symspellSchemaReady_.store(true, std::memory_order_release);
            }
            search::SymSpellSearch writer(rawDb);
            return writer.addTermsBatch(chunk);
        });

        if (!result) {
            spdlog::warn("SymSpell term batch write failed for {} terms: {}", chunk.size(),
                         result.error().message);
        }
        return result;
    };

    if (filtered.size() <= kTermsPerChunk) {
        return applyChunk(filtered);
    }

    for (std::size_t offset = 0; offset < filtered.size(); offset += kTermsPerChunk) {
        const std::size_t end = std::min(filtered.size(), offset + kTermsPerChunk);
        std::vector<std::pair<std::string, int64_t>> chunk;
        chunk.reserve(end - offset);
        for (std::size_t i = offset; i < end; ++i) {
            chunk.push_back(std::move(filtered[i]));
        }
        if (auto result = applyChunk(chunk); !result) {
            return result.error();
        }
    }
    return Result<void>();
}

// =============================================================================
// Term Statistics for IDF (Dense-First Retrieval)
// =============================================================================

Result<std::unordered_map<std::string, float>>
MetadataRepository::getTermIDFBatch(const std::vector<std::string>& terms) {
    if (terms.empty()) {
        return std::unordered_map<std::string, float>{};
    }

    return executeReadQuery<std::unordered_map<std::string, float>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, float>> {
            std::unordered_map<std::string, float> result;

            // Get total document count
            auto corpusStmt =
                db.prepare("SELECT total_documents FROM corpus_term_stats WHERE id = 1");
            if (!corpusStmt)
                return corpusStmt.error();

            auto& cs = corpusStmt.value();
            auto corpusStep = cs.step();
            if (!corpusStep)
                return corpusStep.error();

            int64_t totalDocs = 0;
            if (corpusStep.value()) {
                totalDocs = cs.getInt64(0);
            }

            if (totalDocs <= 0) {
                // Empty corpus - return zeros for all terms
                for (const auto& term : terms) {
                    result[term] = 0.0f;
                }
                return result;
            }

            // Build IN clause for batch lookup
            std::string sql = "SELECT term, document_frequency FROM term_stats WHERE term IN (";
            for (size_t i = 0; i < terms.size(); ++i) {
                if (i > 0)
                    sql += ',';
                sql += '?';
            }
            sql += ')';

            auto termStmt = db.prepare(sql);
            if (!termStmt)
                return termStmt.error();

            auto& ts = termStmt.value();
            for (size_t i = 0; i < terms.size(); ++i) {
                auto bindResult = ts.bind(static_cast<int>(i + 1), terms[i]);
                if (!bindResult)
                    return bindResult.error();
            }

            // Initialize all terms with 0 (not found)
            for (const auto& term : terms) {
                result[term] = 0.0f;
            }

            // Process results
            double logTotalDocs = std::log(static_cast<double>(totalDocs));
            while (true) {
                auto stepResult = ts.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                std::string term = ts.getString(0);
                int64_t docFreq = ts.getInt64(1);

                if (docFreq > 0) {
                    // IDF = log(N / df) = log(N) - log(df)
                    result[term] =
                        static_cast<float>(logTotalDocs - std::log(static_cast<double>(docFreq)));
                }
            }

            return result;
        });
}

Result<void> MetadataRepository::checkpointWal() {
    auto connRes = pool_.acquire(std::chrono::milliseconds(500));
    if (!connRes) {
        return connRes.error();
    }
    auto& db = **connRes.value();

    // Use PASSIVE checkpoint — non-blocking, only checkpoints pages not
    // held by active readers. When readers hold pages open, PASSIVE silently
    // checkpoints zero frames; we read the return counts and log a warning
    // so the periodic CheckpointManager can escalate to TRUNCATE.
    int nLog = 0;
    int nCkpt = 0;
    int rc = sqlite3_wal_checkpoint_v2(db.rawHandle(), nullptr, SQLITE_CHECKPOINT_PASSIVE, &nLog,
                                       &nCkpt);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, std::string("wal_checkpoint(PASSIVE) failed: ") +
                                                   sqlite3_errmsg(db.rawHandle())};
    }

    if (nCkpt == 0 && nLog > 0) {
        spdlog::warn("[MetadataRepo] PASSIVE checkpoint checked 0 of {} WAL frames "
                     "(readers holding locks — TRUNCATE needed)",
                     nLog);
    } else if (nCkpt > 0) {
        spdlog::debug("[MetadataRepo] PASSIVE checkpoint: {}/{} frames", nCkpt, nLog);
    }

    return db.execute("PRAGMA optimize");
}

// Path 1b: TRUNCATE-mode checkpoint for watermark-triggered or shutdown flushes.
// Unlike the PASSIVE variant, this takes exclusive access — readers/writers
// block until the checkpoint finishes. It returns the WAL file to zero bytes.
// Call sparingly: (a) when WAL size exceeds a watermark (unbounded growth
// stalls query latency anyway, so a brief block is better than the alternative),
// (b) at shutdown when no readers are expected.
// Uses a bounded pool acquire timeout so shutdown never blocks waiting on a
// saturated write pool.
Result<void> MetadataRepository::checkpointWalTruncate() {
    auto connRes = pool_.acquire(std::chrono::milliseconds(500));
    if (!connRes) {
        return connRes.error();
    }
    auto& db = **connRes.value();

    auto result = db.execute("PRAGMA wal_checkpoint(TRUNCATE)");
    if (!result) {
        return result;
    }
    return db.execute("PRAGMA optimize");
}

// -----------------------------------------------------------------------------
// Tree diff persistence stubs (PBI-043)
// -----------------------------------------------------------------------------

Result<void> MetadataRepository::upsertTreeSnapshot(const TreeSnapshotRecord& record) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        // Extract metadata fields from record.metadata map
        static const std::string kEmpty;
        auto field = [&](const char* key) -> const std::string& {
            auto it = record.metadata.find(key);
            return it != record.metadata.end() ? it->second : kEmpty;
        };
        const auto& directoryPath = field("directory_path");
        const auto& snapshotLabel = field("snapshot_label");
        const auto& gitCommit = field("git_commit");
        const auto& gitBranch = field("git_branch");
        const auto& gitRemote = field("git_remote");

        auto stmtResult = db.prepare(R"(
            INSERT INTO tree_snapshots (
                snapshot_id, created_at, directory_path, tree_root_hash,
                snapshot_label, git_commit, git_branch, git_remote, files_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_id) DO UPDATE SET
                created_at = excluded.created_at,
                directory_path = excluded.directory_path,
                tree_root_hash = excluded.tree_root_hash,
                snapshot_label = excluded.snapshot_label,
                git_commit = excluded.git_commit,
                git_branch = excluded.git_branch,
                git_remote = excluded.git_remote,
                files_count = excluded.files_count
        )");

        if (!stmtResult)
            return stmtResult.error();

        Statement stmt = std::move(stmtResult).value();

        // Bind parameters
        stmt.bind(1, record.snapshotId);
        stmt.bind(2, static_cast<int64_t>(record.createdTime));
        stmt.bind(3, directoryPath);
        if (record.rootTreeHash.empty())
            stmt.bind(4, nullptr);
        else
            stmt.bind(4, record.rootTreeHash);
        if (snapshotLabel.empty())
            stmt.bind(5, nullptr);
        else
            stmt.bind(5, snapshotLabel);
        if (gitCommit.empty())
            stmt.bind(6, nullptr);
        else
            stmt.bind(6, gitCommit);
        if (gitBranch.empty())
            stmt.bind(7, nullptr);
        else
            stmt.bind(7, gitBranch);
        if (gitRemote.empty())
            stmt.bind(8, nullptr);
        else
            stmt.bind(8, gitRemote);
        stmt.bind(9, static_cast<int64_t>(record.fileCount));

        auto execResult = stmt.execute();
        if (!execResult)
            return execResult.error();

        return Result<void>();
    });
}

Result<std::optional<TreeSnapshotRecord>>
MetadataRepository::getTreeSnapshot(std::string_view snapshotId) {
    return executeReadQuery<std::optional<TreeSnapshotRecord>>(
        [snapshotId](Database& db) -> Result<std::optional<TreeSnapshotRecord>> {
            const char* sql = R"(
            SELECT snapshot_id, tree_root_hash, directory_path, snapshot_label,
                   git_commit, git_branch, git_remote, files_count, created_at
            FROM tree_snapshots
            WHERE snapshot_id = ?
        )";

            auto stmtResult = db.prepare(sql);
            if (!stmtResult)
                return stmtResult.error();

            auto stmt = std::move(stmtResult).value();
            stmt.bind(1, snapshotId);

            auto stepResult = stmt.step();
            if (!stepResult)
                return stepResult.error();
            if (!stepResult.value()) {
                return std::optional<TreeSnapshotRecord>{std::nullopt};
            }

            TreeSnapshotRecord record;
            record.snapshotId = stmt.getString(0);
            record.rootTreeHash = stmt.isNull(1) ? "" : stmt.getString(1);
            record.metadata["directory_path"] = stmt.getString(2);
            record.metadata["snapshot_label"] = stmt.isNull(3) ? "" : stmt.getString(3);
            record.metadata["git_commit"] = stmt.isNull(4) ? "" : stmt.getString(4);
            record.metadata["git_branch"] = stmt.isNull(5) ? "" : stmt.getString(5);
            record.metadata["git_remote"] = stmt.isNull(6) ? "" : stmt.getString(6);
            record.fileCount = stmt.getInt64(7);
            record.createdTime = stmt.getInt64(8);

            return std::optional<TreeSnapshotRecord>{std::move(record)};
        });
}

Result<std::vector<TreeSnapshotRecord>> MetadataRepository::listTreeSnapshots(int limit) {
    return executeReadQuery<std::vector<TreeSnapshotRecord>>(
        [limit](Database& db) -> Result<std::vector<TreeSnapshotRecord>> {
            const char* sql = R"(
            SELECT snapshot_id, directory_path, snapshot_label, 
                   git_commit, git_branch, git_remote, files_count, created_at
            FROM tree_snapshots
                 ORDER BY created_at DESC, snapshot_id DESC
            LIMIT ?
        )";

            auto stmtResult = db.prepare(sql);
            if (!stmtResult)
                return stmtResult.error();

            auto stmt = std::move(stmtResult).value();
            stmt.bind(1, limit);

            std::vector<TreeSnapshotRecord> snapshots;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break; // No more rows

                TreeSnapshotRecord record;
                record.snapshotId = stmt.getString(0);

                // Store fields in metadata map to match existing structure
                record.metadata["directory_path"] = stmt.getString(1);
                record.metadata["snapshot_label"] = stmt.isNull(2) ? "" : stmt.getString(2);
                record.metadata["git_commit"] = stmt.isNull(3) ? "" : stmt.getString(3);
                record.metadata["git_branch"] = stmt.isNull(4) ? "" : stmt.getString(4);
                record.metadata["git_remote"] = stmt.isNull(5) ? "" : stmt.getString(5);

                record.fileCount = stmt.getInt64(6);
                record.createdTime = stmt.getInt64(7);

                snapshots.push_back(std::move(record));
            }

            return snapshots;
        });
}

namespace {
// Helper to convert TreeChangeType to database TEXT representation
std::string changeTypeToString(TreeChangeType type) {
    switch (type) {
        case TreeChangeType::Added:
            return "added";
        case TreeChangeType::Deleted:
            return "deleted";
        case TreeChangeType::Modified:
            return "modified";
        case TreeChangeType::Renamed:
            return "renamed";
        case TreeChangeType::Moved:
            return "moved";
        default:
            return "unknown";
    }
}

// Helper to convert database TEXT to TreeChangeType
TreeChangeType stringToChangeType(const std::string& str) {
    if (str == "added")
        return TreeChangeType::Added;
    if (str == "deleted")
        return TreeChangeType::Deleted;
    if (str == "modified")
        return TreeChangeType::Modified;
    if (str == "renamed")
        return TreeChangeType::Renamed;
    if (str == "moved")
        return TreeChangeType::Moved;
    return TreeChangeType::Modified; // default fallback
}
} // namespace

Result<int64_t> MetadataRepository::beginTreeDiff(const TreeDiffDescriptor& descriptor) {
    return executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto stmtResult = db.prepare(R"(
            INSERT INTO tree_diffs (
                base_snapshot_id, target_snapshot_id, computed_at, status
            ) VALUES (?, ?, ?, ?)
        )");

        if (!stmtResult) {
            return stmtResult.error();
        }

        Statement stmt = std::move(stmtResult).value();
        stmt.bind(1, descriptor.baseSnapshotId);
        stmt.bind(2, descriptor.targetSnapshotId);
        stmt.bind(3, descriptor.computedAt);
        stmt.bind(4, descriptor.status);

        auto execResult = stmt.execute();
        if (!execResult) {
            return execResult.error();
        }

        int64_t diffId = db.lastInsertRowId();
        spdlog::debug("Created tree diff: id={}, base={}, target={}", diffId,
                      descriptor.baseSnapshotId, descriptor.targetSnapshotId);

        return diffId;
    });
}

Result<void> MetadataRepository::appendTreeChanges(int64_t diffId,
                                                   const std::vector<TreeChangeRecord>& changes) {
    auto sqlResult = executeQuery<void>([&](Database& db) -> Result<void> {
        // Use a transaction for batch inserts
        auto txnResult = db.execute("BEGIN TRANSACTION");
        if (!txnResult) {
            return txnResult.error();
        }

        auto stmtResult = db.prepare(R"(
            INSERT INTO tree_changes (
                diff_id, change_type, old_path, new_path,
                old_hash, new_hash, old_mode, new_mode, is_directory, file_size,
                content_delta_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        )");

        if (!stmtResult) {
            db.execute("ROLLBACK");
            return stmtResult.error();
        }

        Statement stmt = std::move(stmtResult).value();

        for (const auto& change : changes) {
            stmt.reset();
            stmt.bind(1, diffId);
            stmt.bind(2, changeTypeToString(change.type));
            stmt.bind(3, change.oldPath);
            stmt.bind(4, change.newPath);
            stmt.bind(5, change.oldHash);
            stmt.bind(6, change.newHash);

            if (change.mode.has_value()) {
                stmt.bind(7, static_cast<int64_t>(*change.mode));
                stmt.bind(8, static_cast<int64_t>(*change.mode));
            } else {
                stmt.bind(7, nullptr);
                stmt.bind(8, nullptr);
            }

            stmt.bind(9, change.isDirectory ? 1 : 0);
            stmt.bind(10, static_cast<int64_t>(0));

            if (change.contentDeltaHash.has_value()) {
                stmt.bind(11, *change.contentDeltaHash);
            } else {
                stmt.bind(11, nullptr);
            }

            auto execResult = stmt.execute();
            if (!execResult) {
                db.execute("ROLLBACK");
                return Error{execResult.error()};
            }
        }

        auto commitResult = db.execute("COMMIT");
        if (!commitResult) {
            db.execute("ROLLBACK");
            return Error{commitResult.error()};
        }

        spdlog::debug("Appended {} tree changes to diff_id={}", changes.size(), diffId);
        return Result<void>();
    });

    if (!sqlResult) {
        return sqlResult;
    }

    if (treeDiffAppliedCallback_) {
        auto kgResult = treeDiffAppliedCallback_(diffId, changes);
        if (!kgResult) {
            spdlog::warn("GraphComponent tree diff processing failed: {}",
                         kgResult.error().message);
        }
    }

    return Result<void>();
}

Result<std::vector<TreeChangeRecord>>
MetadataRepository::listTreeChanges(const TreeDiffQuery& query) {
    return executeReadQuery<std::vector<TreeChangeRecord>>(
        [&](Database& db) -> Result<std::vector<TreeChangeRecord>> {
            using yams::metadata::sql::QuerySpec;
            QuerySpec spec{};
            spec.from = std::optional<std::string>{
                "tree_changes tc JOIN tree_diffs td ON tc.diff_id = td.diff_id"};
            spec.table = "tree_changes"; // not used when from is set
            spec.columns = {"change_type",  "old_path",          "new_path",
                            "old_hash",     "new_hash",          "COALESCE(new_mode, old_mode)",
                            "is_directory", "content_delta_hash"};
            spec.conditions = {"td.base_snapshot_id = ?", "td.target_snapshot_id = ?"};
            if (query.pathPrefix.has_value()) {
                spec.conditions.emplace_back("(old_path LIKE ? OR new_path LIKE ?)");
            }
            if (query.typeFilter.has_value()) {
                spec.conditions.emplace_back("change_type = ?");
            }
            spec.orderBy = std::optional<std::string>{"tc.change_id"};
            if (query.limit > 0) {
                spec.limit = static_cast<int>(query.limit);
            }
            if (query.offset > 0) {
                spec.offset = static_cast<int>(query.offset);
            }

            auto stmtResult = db.prepare(yams::metadata::sql::buildSelect(spec));
            if (!stmtResult) {
                return stmtResult.error();
            }

            Statement stmt = std::move(stmtResult).value();
            int paramIdx = 1;

            stmt.bind(paramIdx++, query.baseSnapshotId);
            stmt.bind(paramIdx++, query.targetSnapshotId);

            if (query.pathPrefix.has_value()) {
                std::string pattern = *query.pathPrefix + "%";
                stmt.bind(paramIdx++, pattern);
                stmt.bind(paramIdx++, pattern);
            }

            if (query.typeFilter.has_value()) {
                stmt.bind(paramIdx, changeTypeToString(*query.typeFilter));
            }

            std::vector<TreeChangeRecord> results;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }

                TreeChangeRecord record;
                record.type = stringToChangeType(stmt.getString(0));
                record.oldPath = stmt.getString(1);
                record.newPath = stmt.getString(2);
                record.oldHash = stmt.getString(3);
                record.newHash = stmt.getString(4);

                if (!stmt.isNull(5)) {
                    record.mode = static_cast<int>(stmt.getInt64(5));
                }

                record.isDirectory = stmt.getInt(6) != 0;

                if (!stmt.isNull(7)) {
                    record.contentDeltaHash = stmt.getString(7);
                }

                results.push_back(std::move(record));
            }

            spdlog::debug("Listed {} tree changes for base={}, target={}", results.size(),
                          query.baseSnapshotId, query.targetSnapshotId);

            return results;
        });
}

Result<void> MetadataRepository::finalizeTreeDiff(int64_t diffId, std::size_t changeCount,
                                                  std::string_view status) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        // Single-scan aggregation using SUM(CASE ...) instead of 4 correlated subqueries.
        // Each subquery previously scanned tree_changes independently (4x I/O).
        auto stmtResult = db.prepare(R"(
            UPDATE tree_diffs
            SET files_added = (
                    SELECT SUM(CASE WHEN change_type = 'added' THEN 1 ELSE 0 END)
                    FROM tree_changes WHERE diff_id = ? AND is_directory = 0
                ),
                files_deleted = (
                    SELECT SUM(CASE WHEN change_type = 'deleted' THEN 1 ELSE 0 END)
                    FROM tree_changes WHERE diff_id = ? AND is_directory = 0
                ),
                files_modified = (
                    SELECT SUM(CASE WHEN change_type = 'modified' THEN 1 ELSE 0 END)
                    FROM tree_changes WHERE diff_id = ? AND is_directory = 0
                ),
                files_renamed = (
                    SELECT SUM(CASE WHEN change_type IN ('renamed', 'moved') THEN 1 ELSE 0 END)
                    FROM tree_changes WHERE diff_id = ? AND is_directory = 0
                ),
                status = ?
            WHERE diff_id = ?
        )");

        if (!stmtResult) {
            return stmtResult.error();
        }

        Statement stmt = std::move(stmtResult).value();
        stmt.bind(1, diffId);
        stmt.bind(2, diffId);
        stmt.bind(3, diffId);
        stmt.bind(4, diffId);
        stmt.bind(5, std::string(status));
        stmt.bind(6, diffId);

        auto execResult = stmt.execute();
        if (!execResult) {
            return Error{execResult.error()};
        }

        spdlog::debug("Finalized tree diff: id={}, changes={}, status={}", diffId, changeCount,
                      status);

        return Result<void>();
    });
}

// Helper methods for row mapping
DocumentInfo MetadataRepository::mapDocumentRow(const Statement& stmt) const {
    DocumentInfo info;
    info.id = stmt.getInt64(0);
    info.filePath = stmt.getString(1);
    info.fileName = stmt.getString(2);
    info.fileExtension = stmt.getString(3);
    info.fileSize = stmt.getInt64(4);
    info.sha256Hash = stmt.getString(5);
    info.mimeType = stmt.getString(6);
    info.createdTime = stmt.getTime(7);
    info.modifiedTime = stmt.getTime(8);
    info.indexedTime = stmt.getTime(9);
    info.contentExtracted = stmt.getInt(10) != 0;
    info.extractionStatus = ExtractionStatusUtils::fromString(stmt.getString(11));
    info.extractionError = stmt.getString(12);
    info.pathPrefix = stmt.getString(13);
    info.reversePath = stmt.getString(14);
    info.pathHash = stmt.getString(15);
    info.parentHash = stmt.getString(16);
    info.pathDepth = stmt.getInt(17);
    info.repairStatus = RepairStatusUtils::fromString(stmt.getString(18));
    if (!stmt.isNull(19)) {
        info.repairAttemptedAt = std::chrono::sys_seconds{std::chrono::seconds{stmt.getInt64(19)}};
    }
    info.repairAttempts = stmt.getInt(20);
    if (stmt.columnCount() > 21 && !stmt.isNull(21)) {
        info.expiresAt = std::chrono::sys_seconds{std::chrono::seconds{stmt.getInt64(21)}};
    }
    return info;
}

ListDocumentProjection MetadataRepository::mapListProjectionRow(const Statement& stmt) const {
    ListDocumentProjection info;
    info.id = stmt.getInt64(0);
    info.filePath = stmt.getString(1);
    info.fileName = stmt.getString(2);
    info.fileExtension = stmt.getString(3);
    info.fileSize = stmt.getInt64(4);
    info.sha256Hash = stmt.getString(5);
    info.mimeType = stmt.getString(6);
    info.createdTime = stmt.getTime(7);
    info.modifiedTime = stmt.getTime(8);
    info.indexedTime = stmt.getTime(9);
    info.extractionStatus = ExtractionStatusUtils::fromString(stmt.getString(10));
    return info;
}

// MetadataTransaction implementation
MetadataTransaction::MetadataTransaction(MetadataRepository& repo) : repo_(repo) {}

MetadataTransaction::~MetadataTransaction() = default;

// Snapshot operations (collections use generic metadata query via getMetadataValueCounts)
Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsBySnapshot(const std::string& snapshotId) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            // Membership, not the latest snapshot_id: a document stays in every snapshot it was
            // stored in. Legacy snapshot_id keys cover rows the backfill has not moved yet.
            std::string sql = "SELECT ";
            sql += kDocumentColumnListAliasD;
            sql += " FROM documents d WHERE d.id IN ("
                   " SELECT document_id FROM document_snapshots WHERE snapshot_id = ?1"
                   " UNION SELECT document_id FROM metadata"
                   "   WHERE key = 'snapshot_id:' || ?1"
                   " UNION SELECT document_id FROM metadata"
                   "   WHERE key = 'snapshot_id' AND value = ?1)"
                   " ORDER BY d.indexed_time DESC, d.id DESC";
            YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
            YAMS_TRY(stmt.bind(1, snapshotId));

            std::vector<DocumentInfo> documents;
            while (true) {
                YAMS_TRY_UNWRAP(hasRow, stmt.step());
                if (!hasRow)
                    break;
                documents.push_back(mapDocumentRow(stmt));
            }
            return documents;
        });
}

std::vector<DocumentSnapshotEntry>
legacySnapshotEntries(const std::unordered_map<std::string, MetadataValue>& metadata) {
    const auto parseTime = [](const MetadataValue& value) -> std::optional<std::int64_t> {
        try {
            const auto text = value.asString();
            std::size_t used = 0;
            const auto parsed = std::stoll(text, &used);
            return used == text.size() ? std::optional<std::int64_t>(parsed) : std::nullopt;
        } catch (const std::exception&) {
            return std::nullopt;
        }
    };
    static constexpr std::string_view kIdPrefix = "snapshot_id:";
    static constexpr std::string_view kTimePrefix = "snapshot_time:";

    std::optional<std::int64_t> latestTime;
    if (auto it = metadata.find("snapshot_time"); it != metadata.end()) {
        latestTime = parseTime(it->second);
    }
    std::map<std::string, std::int64_t> entries;
    const auto add = [&](const std::string& id) {
        if (id.empty() || entries.contains(id)) {
            return;
        }
        std::optional<std::int64_t> time;
        if (auto it = metadata.find(std::string(kTimePrefix) + id); it != metadata.end()) {
            time = parseTime(it->second);
        }
        entries[id] = time.value_or(latestTime.value_or(0));
    };
    if (auto it = metadata.find("snapshot_id"); it != metadata.end()) {
        add(it->second.asString());
    }
    for (const auto& [key, value] : metadata) {
        if (key.starts_with(kIdPrefix)) {
            const auto id = value.asString();
            add(id.empty() ? key.substr(kIdPrefix.size()) : id);
        }
    }

    std::vector<DocumentSnapshotEntry> out;
    out.reserve(entries.size());
    for (const auto& [id, micros] : entries) {
        out.push_back({.snapshotId = id, .snapshotTimeMicros = micros});
    }
    return out;
}

Result<std::vector<DocumentSnapshotEntry>>
MetadataRepository::getDocumentSnapshots(int64_t documentId) {
    const std::array<int64_t, 1> singleId{documentId};
    auto batch = getDocumentSnapshotsBatch(singleId);
    if (!batch) {
        return batch.error();
    }
    auto it = batch.value().find(documentId);
    if (it == batch.value().end()) {
        return std::vector<DocumentSnapshotEntry>{};
    }
    return std::move(it->second);
}

Result<std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>>
MetadataRepository::getDocumentSnapshotsBatch(std::span<const int64_t> documentIds) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>{};
    }

    std::vector<int64_t> uniqueIds(documentIds.begin(), documentIds.end());
    std::sort(uniqueIds.begin(), uniqueIds.end());
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());

    return executeReadQuery<std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>>(
        [&uniqueIds](Database& db)
            -> Result<std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>>> {
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 1) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a document snapshot batch query"};
            }
            const auto batchSize =
                std::min<std::size_t>(500, static_cast<std::size_t>(variableLimit));

            std::unordered_map<int64_t, std::map<std::string, std::int64_t>> timesByDoc;
            timesByDoc.reserve(uniqueIds.size());
            for (const int64_t id : uniqueIds) {
                timesByDoc.try_emplace(id);
            }

            auto runChunkQuery = [&](const std::string& sql, std::size_t count,
                                     auto&& onStatement) -> Result<void> {
                if (count == 1) {
                    YAMS_TRY_UNWRAP(stmt, db.prepareCached(sql));
                    return onStatement(*stmt);
                }
                YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
                return onStatement(stmt);
            };

            for (std::size_t offset = 0; offset < uniqueIds.size(); offset += batchSize) {
                const auto count = std::min(batchSize, uniqueIds.size() - offset);
                std::string inList;
                inList.reserve(count * 2);
                for (std::size_t i = 0; i < count; ++i) {
                    if (i > 0) {
                        inList += ',';
                    }
                    inList += '?';
                }

                const std::string membersSql =
                    "SELECT document_id, snapshot_id, snapshot_time FROM document_snapshots "
                    "WHERE document_id IN (" +
                    inList + ")";
                YAMS_TRY(runChunkQuery(membersSql, count, [&](Statement& members) -> Result<void> {
                    for (std::size_t i = 0; i < count; ++i) {
                        YAMS_TRY(members.bind(static_cast<int>(i + 1), uniqueIds[offset + i]));
                    }
                    while (true) {
                        YAMS_TRY_UNWRAP(hasRow, members.step());
                        if (!hasRow) {
                            break;
                        }
                        timesByDoc[members.getInt64(0)][members.getString(1)] = members.getInt64(2);
                    }
                    return {};
                }));

                // Legacy keys the background backfill has not moved yet
                // (idx_metadata_doc_key_value / idx_metadata_doc_key).
                const std::string legacySql =
                    "SELECT document_id, key, value FROM metadata "
                    "WHERE document_id IN (" +
                    inList +
                    ") AND (key IN ('snapshot_id', 'snapshot_time')"
                    " OR key GLOB 'snapshot_id:*' OR key GLOB 'snapshot_time:*')";
                std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>
                    legacyKeysByDoc;
                YAMS_TRY(runChunkQuery(legacySql, count, [&](Statement& legacy) -> Result<void> {
                    for (std::size_t i = 0; i < count; ++i) {
                        YAMS_TRY(legacy.bind(static_cast<int>(i + 1), uniqueIds[offset + i]));
                    }
                    while (true) {
                        YAMS_TRY_UNWRAP(hasRow, legacy.step());
                        if (!hasRow) {
                            break;
                        }
                        legacyKeysByDoc[legacy.getInt64(0)].emplace(
                            legacy.getString(1), MetadataValue(legacy.getString(2)));
                    }
                    return {};
                }));
                for (const auto& [docId, legacyKeys] : legacyKeysByDoc) {
                    auto& times = timesByDoc[docId];
                    for (auto& entry : legacySnapshotEntries(legacyKeys)) {
                        times.try_emplace(std::move(entry.snapshotId), entry.snapshotTimeMicros);
                    }
                }
            }

            std::unordered_map<int64_t, std::vector<DocumentSnapshotEntry>> out;
            out.reserve(timesByDoc.size());
            for (auto& [docId, times] : timesByDoc) {
                std::vector<DocumentSnapshotEntry> entries;
                entries.reserve(times.size());
                for (const auto& [snapId, micros] : times) {
                    entries.push_back({.snapshotId = snapId, .snapshotTimeMicros = micros});
                }
                out.emplace(docId, std::move(entries));
            }
            return out;
        });
}

Result<std::vector<std::string>>
MetadataRepository::findOverCapVersionSeries(std::size_t keepLatest, std::size_t limit) {
    if (keepLatest == 0) {
        return Error{ErrorCode::InvalidArgument, "keepLatest must be at least one"};
    }
    return executeReadQuery<std::vector<std::string>>(
        [keepLatest, limit](Database& db) -> Result<std::vector<std::string>> {
            static constexpr const char* kSqlUnbounded = "SELECT value FROM metadata "
                                                         "WHERE key = 'series_key' "
                                                         "GROUP BY value "
                                                         "HAVING value != '' AND COUNT(*) > ?";
            static constexpr const char* kSqlLimited = "SELECT value FROM metadata "
                                                       "WHERE key = 'series_key' "
                                                       "GROUP BY value "
                                                       "HAVING value != '' AND COUNT(*) > ? "
                                                       "LIMIT ?";
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(limit > 0 ? kSqlLimited : kSqlUnbounded));
            const auto clampedKeepLatest = std::min<std::size_t>(
                keepLatest, static_cast<std::size_t>(std::numeric_limits<int64_t>::max()));
            YAMS_TRY(stmt->bind(1, static_cast<int64_t>(clampedKeepLatest)));
            if (limit > 0) {
                const auto clampedLimit = std::min<std::size_t>(
                    limit, static_cast<std::size_t>(std::numeric_limits<int64_t>::max()));
                YAMS_TRY(stmt->bind(2, static_cast<int64_t>(clampedLimit)));
            }
            std::vector<std::string> seriesKeys;
            if (limit > 0) {
                seriesKeys.reserve(std::min<std::size_t>(limit, 1024));
            }
            while (true) {
                YAMS_TRY_UNWRAP(hasRow, stmt->step());
                if (!hasRow) {
                    break;
                }
                if (!stmt->isNull(0)) {
                    seriesKeys.push_back(stmt->getString(0));
                }
            }
            return seriesKeys;
        });
}

Result<std::size_t> MetadataRepository::migrateLegacySnapshotKeys(std::size_t maxSnapshots) {
    if (maxSnapshots == 0) {
        return std::size_t{0};
    }
    return executeQuery<std::size_t>([&](Database& db) -> Result<std::size_t> {
        YAMS_TRY(beginTransactionWithRetry(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });

        // snapshot_id:<id> rows, via idx_metadata_key. Each moves with its snapshot_time:<id>.
        YAMS_TRY_UNWRAP(pick, db.prepare("SELECT document_id, substr(key, 13) FROM metadata"
                                         " WHERE key GLOB 'snapshot_id:*' LIMIT ?"));
        YAMS_TRY(pick.bind(1, static_cast<int64_t>(maxSnapshots)));
        std::vector<std::pair<int64_t, std::string>> batch;
        while (true) {
            YAMS_TRY_UNWRAP(hasRow, pick.step());
            if (!hasRow)
                break;
            batch.emplace_back(pick.getInt64(0), pick.getString(1));
        }

        YAMS_TRY_UNWRAP(move, db.prepare(R"(
            INSERT INTO document_snapshots (document_id, snapshot_id, snapshot_time)
            VALUES (?1, ?2, COALESCE((SELECT CAST(value AS INTEGER) FROM metadata
                                      WHERE document_id = ?1 AND key = 'snapshot_time:' || ?2),
                                     0))
            ON CONFLICT(document_id, snapshot_id) DO NOTHING
        )"));
        YAMS_TRY_UNWRAP(drop, db.prepare("DELETE FROM metadata WHERE document_id = ?1 AND key IN"
                                         " ('snapshot_id:' || ?2, 'snapshot_time:' || ?2)"));
        for (const auto& [documentId, snapshotId] : batch) {
            YAMS_TRY(move.reset());
            YAMS_TRY(move.bind(1, documentId));
            YAMS_TRY(move.bind(2, snapshotId));
            YAMS_TRY(move.execute());
            YAMS_TRY(drop.reset());
            YAMS_TRY(drop.bind(1, documentId));
            YAMS_TRY(drop.bind(2, snapshotId));
            YAMS_TRY(drop.execute());
        }

        std::size_t moved = batch.size();
        if (moved < maxSnapshots) {
            // snapshot_time:<id> rows whose snapshot_id:<id> is gone carry no membership.
            YAMS_TRY_UNWRAP(orphans,
                            db.prepare("DELETE FROM metadata WHERE rowid IN (SELECT rowid FROM"
                                       " metadata WHERE key GLOB 'snapshot_time:*' LIMIT ?)"));
            YAMS_TRY(orphans.bind(1, static_cast<int64_t>(maxSnapshots - moved)));
            YAMS_TRY(orphans.execute());
            moved += static_cast<std::size_t>(db.changes());
        }

        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        return moved;
    });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsBySnapshotLabel(const std::string& snapshotLabel) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            // Use the full 21-column list so mapDocumentRow() can populate all fields
            std::string sql = "SELECT DISTINCT ";
            sql += kDocumentColumnListAliasD;
            sql += " FROM documents d"
                   " JOIN metadata m ON d.id = m.document_id"
                   " WHERE m.key = 'snapshot_label' AND m.value = ?"
                   " ORDER BY d.indexed_time DESC, d.id DESC";
            auto stmtResult = db.prepare(sql);

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            auto bindResult = stmt.bind(1, snapshotLabel);
            if (!bindResult)
                return bindResult.error();

            std::vector<DocumentInfo> documents;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                documents.push_back(mapDocumentRow(stmt));
            }

            return documents;
        });
}

Result<std::vector<std::string>> MetadataRepository::getSnapshots() {
    // Check cache under shared lock first
    {
        std::shared_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (cachedEnumerations_) {
            auto now = std::chrono::steady_clock::now();
            auto changeCount = metadataChangeCounter_.load(std::memory_order_acquire);
            bool cacheValid = (now - cachedEnumerations_->cachedAt < kEnumerationCacheTtl) &&
                              (cachedEnumerations_->metadataChangeCount == changeCount);
            if (cacheValid && !cachedEnumerations_->snapshots.empty()) {
                return cachedEnumerations_->snapshots;
            }
        }
    }

    // Cache miss - query database
    auto result = executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            // Every snapshot, not only those still named by a document's latest snapshot_id.
            // Legacy snapshot_id:<id> keys are left out: scanning them is a full-table read on
            // large corpora, and their snapshots are also recorded in tree_snapshots.
            auto stmtResult = db.prepare(R"(
                SELECT snapshot_id FROM tree_snapshots
                UNION SELECT snapshot_id FROM document_snapshots
                UNION SELECT value FROM metadata WHERE key = 'snapshot_id'
                ORDER BY 1
            )");

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::vector<std::string> snapshots;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                snapshots.push_back(stmt.getString(0));
            }

            return snapshots;
        });

    // Update cache on success
    if (result) {
        std::unique_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (!cachedEnumerations_) {
            cachedEnumerations_ = std::make_unique<EnumerationCache>();
        }
        cachedEnumerations_->snapshots = result.value();
        cachedEnumerations_->cachedAt = std::chrono::steady_clock::now();
        cachedEnumerations_->metadataChangeCount =
            metadataChangeCounter_.load(std::memory_order_acquire);
    }

    return result;
}

Result<std::vector<std::string>> MetadataRepository::getSnapshotLabels() {
    // Check cache under shared lock first
    {
        std::shared_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (cachedEnumerations_) {
            auto now = std::chrono::steady_clock::now();
            auto changeCount = metadataChangeCounter_.load(std::memory_order_acquire);
            bool cacheValid = (now - cachedEnumerations_->cachedAt < kEnumerationCacheTtl) &&
                              (cachedEnumerations_->metadataChangeCount == changeCount);
            if (cacheValid && !cachedEnumerations_->snapshotLabels.empty()) {
                return cachedEnumerations_->snapshotLabels;
            }
        }
    }

    // Cache miss - query database
    auto result = executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            using yams::metadata::sql::QuerySpec;
            QuerySpec spec{};
            spec.table = "metadata";
            spec.columns = {"DISTINCT value"};
            spec.conditions = {"key = 'snapshot_label'"};
            spec.orderBy = std::optional<std::string>{"value"};

            auto stmtResult = db.prepare(yams::metadata::sql::buildSelect(spec));

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::vector<std::string> labels;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                labels.push_back(stmt.getString(0));
            }

            return labels;
        });

    // Update cache on success
    if (result) {
        std::unique_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (!cachedEnumerations_) {
            cachedEnumerations_ = std::make_unique<EnumerationCache>();
        }
        cachedEnumerations_->snapshotLabels = result.value();
        cachedEnumerations_->cachedAt = std::chrono::steady_clock::now();
        cachedEnumerations_->metadataChangeCount =
            metadataChangeCounter_.load(std::memory_order_acquire);
    }

    return result;
}

Result<SnapshotInfo> MetadataRepository::getSnapshotInfo(const std::string& snapshotId) {
    auto batch = batchGetSnapshotInfo({snapshotId});
    if (!batch) {
        return batch.error();
    }
    auto it = batch.value().find(snapshotId);
    return it != batch.value().end() ? it->second : SnapshotInfo{};
}

Result<std::unordered_map<std::string, SnapshotInfo>>
MetadataRepository::batchGetSnapshotInfo(const std::vector<std::string>& snapshotIds) {
    if (snapshotIds.empty()) {
        return std::unordered_map<std::string, SnapshotInfo>{};
    }

    return executeReadQuery<std::unordered_map<std::string, SnapshotInfo>>(
        [&snapshotIds](Database& db) -> Result<std::unordered_map<std::string, SnapshotInfo>> {
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 1) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a snapshot info batch query"};
            }
            std::vector<std::string> uniqueIds = snapshotIds;
            std::sort(uniqueIds.begin(), uniqueIds.end());
            uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
            const auto batchSize =
                std::min<std::size_t>(500, static_cast<std::size_t>(variableLimit));

            std::unordered_map<std::string, SnapshotInfo> results;
            results.reserve(uniqueIds.size());

            // Members of each requested snapshot: document_snapshots rows, legacy
            // snapshot_id:<id> keys not yet moved, and the latest snapshot_id key. Each source
            // is looked up by id through an index. Label and git commit come from
            // tree_snapshots, falling back to the members' metadata.
            for (std::size_t offset = 0; offset < uniqueIds.size(); offset += batchSize) {
                const auto count = std::min(batchSize, uniqueIds.size() - offset);
                std::string values;
                values.reserve(count * 4);
                for (size_t i = 0; i < count; ++i) {
                    values += i > 0 ? ",(?)" : "(?)";
                }
                std::string sql = R"(
                    WITH ids(snapshot_id) AS (VALUES )" +
                                  values + R"(),
                    member(document_id, snapshot_id) AS (
                        SELECT ds.document_id, ds.snapshot_id
                        FROM document_snapshots ds JOIN ids ON ds.snapshot_id = ids.snapshot_id
                        UNION
                        SELECT m.document_id, ids.snapshot_id
                        FROM ids JOIN metadata m ON m.key = 'snapshot_id:' || ids.snapshot_id
                        UNION
                        SELECT m.document_id, ids.snapshot_id
                        FROM ids JOIN metadata m ON m.key = 'snapshot_id' AND m.value = ids.snapshot_id
                    )
                    SELECT
                        member.snapshot_id,
                        COUNT(DISTINCT d.id) AS file_count,
                        MIN(d.indexed_time) AS created_time,
                        COALESCE(
                            (SELECT ts.snapshot_label FROM tree_snapshots ts
                             WHERE ts.snapshot_id = member.snapshot_id),
                            MAX(CASE WHEN m2.key = 'snapshot_label' THEN m2.value END)) AS label,
                        COALESCE(
                            (SELECT ts.git_commit FROM tree_snapshots ts
                             WHERE ts.snapshot_id = member.snapshot_id),
                            MAX(CASE WHEN m2.key = 'git_commit' THEN m2.value END)) AS git_commit,
                        GROUP_CONCAT(DISTINCT SUBSTR(d.file_path, 1,
                                     INSTR(d.file_path || '/', '/') - 1)) AS root_dirs
                    FROM member
                    JOIN documents d ON d.id = member.document_id
                    LEFT JOIN metadata m2
                        ON d.id = m2.document_id AND m2.key IN ('snapshot_label', 'git_commit')
                    GROUP BY member.snapshot_id
                )";

                YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
                for (std::size_t i = 0; i < count; ++i) {
                    YAMS_TRY(stmt.bind(static_cast<int>(i + 1), uniqueIds[offset + i]));
                }

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult)
                        return stepResult.error();
                    if (!stepResult.value())
                        break;

                    SnapshotInfo info;
                    std::string snapshotId = stmt.getString(0);
                    info.fileCount = stmt.getInt64(1);
                    info.createdTime = stmt.isNull(2) ? 0 : stmt.getInt64(2);
                    info.label = stmt.isNull(3) ? "" : stmt.getString(3);
                    info.gitCommit = stmt.isNull(4) ? "" : stmt.getString(4);

                    // Derive directory path from root dirs
                    if (!stmt.isNull(5)) {
                        std::string roots = stmt.getString(5);
                        auto commaPos = roots.find(',');
                        info.directoryPath =
                            commaPos != std::string::npos ? roots.substr(0, commaPos) : roots;
                    }

                    results[snapshotId] = std::move(info);
                }
            }

            return results;
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsBySessionId(const std::string& sessionId) {
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            // Use the full 21-column list so mapDocumentRow() can populate all fields
            std::string sql = "SELECT DISTINCT ";
            sql += kDocumentColumnListAliasD;
            sql += " FROM documents d"
                   " JOIN metadata m ON d.id = m.document_id"
                   " WHERE m.key = 'session_id' AND m.value = ?"
                   " ORDER BY d.indexed_time DESC";
            auto stmtResult = db.prepare(sql);

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            auto bindResult = stmt.bind(1, sessionId);
            if (!bindResult)
                return bindResult.error();

            std::vector<DocumentInfo> documents;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                documents.push_back(mapDocumentRow(stmt));
            }

            return documents;
        });
}

Result<int64_t> MetadataRepository::countDocumentsBySessionId(const std::string& sessionId) {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto stmtResult = db.prepare(R"(
            SELECT COUNT(DISTINCT document_id)
            FROM metadata
            WHERE key = 'session_id' AND value = ?
        )");

        if (!stmtResult)
            return stmtResult.error();

        Statement stmt = std::move(stmtResult).value();
        auto bindResult = stmt.bind(1, sessionId);
        if (!bindResult)
            return bindResult.error();

        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();

        return stmt.getInt64(0);
    });
}

Result<void> MetadataRepository::removeSessionIdFromDocuments(const std::string& sessionId) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        repository::CrudOps<repository::MetadataEntry> ops;
        ops.deleteWhere(db, "key = 'session_id' AND value = ?", sessionId);
        return {};
    });
}

Result<int64_t> MetadataRepository::deleteDocumentsBySessionId(const std::string& sessionId) {
    auto res = executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto countResult = db.prepare(R"(
            SELECT COUNT(DISTINCT document_id)
            FROM metadata
            WHERE key = 'session_id' AND value = ?
        )");
        if (!countResult)
            return countResult.error();

        Statement countStmt = std::move(countResult).value();
        auto bindCount = countStmt.bind(1, sessionId);
        if (!bindCount)
            return bindCount.error();

        auto stepCount = countStmt.step();
        if (!stepCount)
            return stepCount.error();

        int64_t count = countStmt.getInt64(0);
        if (count == 0) {
            return int64_t{0};
        }

        auto beginRes = db.beginTransaction();
        if (!beginRes)
            return beginRes.error();

        // Remove matching FTS5 index entries before deleting documents (which cascades metadata).
        auto ftsDeleteResult = db.prepare(R"(
            DELETE FROM documents_fts
            WHERE rowid IN (
                SELECT DISTINCT document_id
                FROM metadata
                WHERE key = 'session_id' AND value = ?
            )
        )");
        if (ftsDeleteResult) {
            Statement ftsDeleteStmt = std::move(ftsDeleteResult).value();
            if (auto bindFts = ftsDeleteStmt.bind(1, sessionId)) {
                (void)ftsDeleteStmt.execute();
            }
        }

        auto deleteResult = db.prepare(R"(
            DELETE FROM documents
            WHERE id IN (
                SELECT DISTINCT document_id
                FROM metadata
                WHERE key = 'session_id' AND value = ?
            )
        )");
        if (!deleteResult) {
            (void)db.rollback();
            return deleteResult.error();
        }

        Statement deleteStmt = std::move(deleteResult).value();
        auto bindDelete = deleteStmt.bind(1, sessionId);
        if (!bindDelete) {
            (void)db.rollback();
            return bindDelete.error();
        }

        auto execResult = deleteStmt.execute();
        if (!execResult) {
            (void)db.rollback();
            return execResult.error();
        }

        auto commitRes = db.commit();
        if (!commitRes) {
            (void)db.rollback();
            return commitRes.error();
        }

        return count;
    });
    if (res && res.value() > 0) {
        bumpChangeSequence(1);
        invalidateQueryCache();
    }
    return res;
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsByTags(const std::vector<std::string>& tags, bool matchAll) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::findDocumentsByTags");
    YAMS_PLOT("metadata_repo::find_by_tags_count", static_cast<int64_t>(tags.size()));
    if (tags.empty()) {
        return std::vector<DocumentInfo>();
    }

    auto result = executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            // Support both legacy tag storage (key="tag", value="<name>")
            // and normalized storage (key="tag:<name>").
            std::unordered_set<std::string> tagSet;
            for (const auto& t : tags) {
                if (!t.empty())
                    tagSet.insert(t);
            }
            std::vector<std::string> uniqueTags(tagSet.begin(), tagSet.end());
            std::sort(uniqueTags.begin(), uniqueTags.end());
            if (uniqueTags.empty()) {
                return std::vector<DocumentInfo>();
            }

            std::vector<std::string> tagKeys;
            tagKeys.reserve(uniqueTags.size());
            for (const auto& t : uniqueTags) {
                tagKeys.push_back(std::string("tag:") + t);
            }
            std::string inKeys = buildInList(tagKeys.size());
            std::string inTags = buildInList(uniqueTags.size());

            // Use explicit column list instead of d.* to match mapDocumentRow() expectations
            std::string colList = kDocumentColumnListAliasD;
            std::string sql;
            if (matchAll) {
                // Match-all across both "tag:<name>" keys and legacy key="tag" values.
                // Normalize to tag names via CASE so count reflects actual tags.
                sql = "SELECT " + colList +
                      " FROM documents d WHERE d.id IN ("
                      "SELECT document_id FROM metadata WHERE "
                      "(key IN " +
                      inKeys + " OR (key = 'tag' AND value IN " + inTags +
                      ")) "
                      "GROUP BY document_id "
                      "HAVING COUNT(DISTINCT CASE "
                      "WHEN key = 'tag' THEN value "
                      "WHEN key LIKE 'tag:%' THEN substr(key, 5) "
                      "END) = ?"
                      ") ORDER BY d.indexed_time DESC";
            } else {
                sql = "SELECT DISTINCT " + colList +
                      " FROM documents d "
                      "JOIN metadata m ON d.id = m.document_id "
                      "WHERE (m.key IN " +
                      inKeys + " OR (m.key = 'tag' AND m.value IN " + inTags +
                      ")) "
                      "ORDER BY d.indexed_time DESC";
            }

            auto stmtResult = db.prepare(sql);
            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            int paramIndex = 1;
            // Bind keys
            for (const auto& k : tagKeys) {
                auto b = stmt.bind(paramIndex++, k);
                if (!b)
                    return b.error();
            }
            // Bind legacy tag values
            for (const auto& t : uniqueTags) {
                auto b = stmt.bind(paramIndex++, t);
                if (!b)
                    return b.error();
            }
            // Bind N for matchAll HAVING
            if (matchAll) {
                auto b = stmt.bind(paramIndex, static_cast<int64_t>(uniqueTags.size()));
                if (!b)
                    return b.error();
            }

            std::vector<DocumentInfo> documents;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                documents.push_back(mapDocumentRow(stmt));
            }

            return documents;
        });
    if (result) {
        YAMS_PLOT("metadata_repo::find_by_tags_results",
                  static_cast<int64_t>(result.value().size()));
    }
    return result;
}

Result<std::vector<std::string>> MetadataRepository::getDocumentTags(int64_t documentId) {
    return executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            auto stmtResult = db.prepare(R"(
                SELECT key
                FROM metadata
                WHERE document_id = ?
                AND key LIKE 'tag:%'
                ORDER BY key
            )");

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            auto bindResult = stmt.bind(1, documentId);
            if (!bindResult)
                return Error{bindResult.error()};

            std::vector<std::string> tags;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                std::string fullKey = stmt.getString(0);
                // Remove "tag:" prefix
                if (fullKey.starts_with("tag:")) {
                    tags.push_back(fullKey.substr(4));
                }
            }

            return tags;
        });
}

Result<std::unordered_map<int64_t, std::vector<std::string>>>
MetadataRepository::batchGetDocumentTags(std::span<const int64_t> documentIds) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, std::vector<std::string>>{};
    }

    // Match tag-filter semantics for both current and legacy metadata, without
    // repeating tags when the same document occurs in multiple input chunks.
    std::vector<int64_t> uniqueIds(documentIds.begin(), documentIds.end());
    std::sort(uniqueIds.begin(), uniqueIds.end());
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
    return executeReadQuery<std::unordered_map<int64_t, std::vector<std::string>>>(
        [&](Database& db) -> Result<std::unordered_map<int64_t, std::vector<std::string>>> {
            std::unordered_map<int64_t, std::vector<std::string>> out;
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 1) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a tag query"};
            }
            const auto batchSize = std::min<std::size_t>(500, variableLimit);
            const std::span<const int64_t> ids(uniqueIds);
            for (std::size_t offset = 0; offset < ids.size();) {
                const auto chunk = ids.subspan(offset, std::min(batchSize, ids.size() - offset));
                std::string query = "SELECT document_id, key, value FROM metadata "
                                    "WHERE (key = 'tag' OR key LIKE 'tag:%') AND document_id IN (";
                for (std::size_t i = 0; i < chunk.size(); ++i) {
                    if (i)
                        query += ",";
                    query += "?";
                }
                query += ") ORDER BY document_id, key";

                auto stmtResult = db.prepare(query);
                if (!stmtResult)
                    return stmtResult.error();

                Statement stmt = std::move(stmtResult).value();
                int bindIndex = 1;
                for (auto id : chunk) {
                    auto b = stmt.bind(bindIndex++, id);
                    if (!b)
                        return b.error();
                }

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult)
                        return stepResult.error();
                    if (!stepResult.value())
                        break;

                    std::string fullKey = stmt.getString(1);
                    if (fullKey.starts_with("tag:")) {
                        out[stmt.getInt64(0)].push_back(fullKey.substr(4));
                    } else if (fullKey == "tag" && !stmt.isNull(2)) {
                        out[stmt.getInt64(0)].push_back(stmt.getString(2));
                    }
                }
                offset += chunk.size();
            }
            for (auto& [id, tags] : out) {
                std::sort(tags.begin(), tags.end());
                tags.erase(std::unique(tags.begin(), tags.end()), tags.end());
            }

            return out;
        });
}

Result<std::vector<std::string>> MetadataRepository::getAllTags() {
    // Check cache under shared lock first
    {
        std::shared_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (cachedEnumerations_) {
            auto now = std::chrono::steady_clock::now();
            auto changeCount = metadataChangeCounter_.load(std::memory_order_acquire);
            bool cacheValid = (now - cachedEnumerations_->cachedAt < kEnumerationCacheTtl) &&
                              (cachedEnumerations_->metadataChangeCount == changeCount);
            if (cacheValid && !cachedEnumerations_->tags.empty()) {
                return cachedEnumerations_->tags;
            }
        }
    }

    // Cache miss - query database
    auto result = executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            using yams::metadata::sql::QuerySpec;
            QuerySpec spec{};
            spec.table = "metadata";
            spec.columns = {"DISTINCT key"};
            spec.conditions = {"key LIKE 'tag:%'"};
            spec.orderBy = std::optional<std::string>{"key"};

            auto stmtResult = db.prepare(yams::metadata::sql::buildSelect(spec));

            if (!stmtResult)
                return stmtResult.error();

            Statement stmt = std::move(stmtResult).value();
            std::vector<std::string> tags;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                if (!stepResult.value())
                    break;

                std::string fullKey = stmt.getString(0);
                // Remove "tag:" prefix
                if (fullKey.starts_with("tag:")) {
                    tags.push_back(fullKey.substr(4));
                }
            }

            return tags;
        });

    // Update cache on success
    if (result) {
        std::unique_lock<std::shared_mutex> lock(enumerationCacheMutex_);
        if (!cachedEnumerations_) {
            cachedEnumerations_ = std::make_unique<EnumerationCache>();
        }
        cachedEnumerations_->tags = result.value();
        cachedEnumerations_->cachedAt = std::chrono::steady_clock::now();
        cachedEnumerations_->metadataChangeCount =
            metadataChangeCounter_.load(std::memory_order_acquire);
    }

    return result;
}

} // namespace yams::metadata
