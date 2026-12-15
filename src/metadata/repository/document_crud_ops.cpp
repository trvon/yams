// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>

#include "corpus_stats_ops.hpp"
#include "document_paths.h"
#include "metadata_write_helpers.hpp"
#include "path_tree_write.hpp"
#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransaction;
using repository::beginTransactionWithRetry;
using repository::classifyExtensionBucket;
using repository::commitOrRollback;
using repository::ExtensionBucket;
using repository::MetadataTagDelta;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;
using repository::upsertPathTreeForDocumentInTransaction;

namespace {

struct AtomicMetadataInsertPhaseTiming {
    std::atomic<std::uint64_t> calls{0};
    std::atomic<std::uint64_t> totalUs{0};
    std::atomic<std::uint64_t> maxUs{0};
};

constexpr std::array<std::string_view, 12> kMetadataInsertPhaseNames{
    "prepare_writes",    "begin",     "insert_lookup_document", "apply_metadata_writes",
    "upsert_snapshot",   "path_tree", "path_tree_savepoint",    "path_tree_upsert",
    "path_tree_release", "commit",    "cache_update",           "transaction_total"};

std::array<AtomicMetadataInsertPhaseTiming, kMetadataInsertPhaseNames.size()>&
metadataInsertTimings() {
    static std::array<AtomicMetadataInsertPhaseTiming, kMetadataInsertPhaseNames.size()> timings;
    return timings;
}

std::optional<std::size_t> metadataInsertPhaseIndex(std::string_view phase) {
    for (std::size_t i = 0; i < kMetadataInsertPhaseNames.size(); ++i) {
        if (kMetadataInsertPhaseNames[i] == phase) {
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

void recordMetadataInsertPhase(std::string_view phase,
                               std::chrono::steady_clock::time_point start) {
    const auto index = metadataInsertPhaseIndex(phase);
    if (!index) {
        return;
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    const auto us = static_cast<std::uint64_t>(std::max<int64_t>(0, elapsed));
    auto& timing = metadataInsertTimings()[*index];
    timing.calls.fetch_add(1, std::memory_order_relaxed);
    timing.totalUs.fetch_add(us, std::memory_order_relaxed);
    updateMaxRelaxed(timing.maxUs, us);
}

void applyExtensionStatsDelta(std::atomic<uint64_t>& codeCounter,
                              std::atomic<uint64_t>& proseCounter,
                              std::atomic<uint64_t>& binaryCounter, std::string_view ext,
                              std::int64_t delta) {
    auto apply = [&](std::atomic<uint64_t>& counter) {
        if (delta >= 0) {
            counter.fetch_add(static_cast<uint64_t>(delta), std::memory_order_relaxed);
        } else {
            auto current = counter.load(std::memory_order_relaxed);
            const auto subtract = static_cast<uint64_t>(-delta);
            while (true) {
                const auto next = current > subtract ? current - subtract : 0;
                if (counter.compare_exchange_weak(current, next, std::memory_order_acq_rel,
                                                  std::memory_order_relaxed)) {
                    return;
                }
            }
        }
    };
    switch (classifyExtensionBucket(ext)) {
        case ExtensionBucket::Code:
            apply(codeCounter);
            break;
        case ExtensionBucket::Prose:
            apply(proseCounter);
            break;
        case ExtensionBucket::Binary:
            apply(binaryCounter);
            break;
        case ExtensionBucket::Other:
            break;
    }
}

void updateExtensionCountMap(std::unordered_map<std::string, int64_t>& counts, std::string_view ext,
                             std::int64_t delta) {
    if (ext.empty() || delta == 0) {
        return;
    }
    auto key = std::string(ext);
    auto& entry = counts[key];
    entry += delta;
    if (entry <= 0) {
        counts.erase(key);
    }
}

void saturatingSubBytes(std::atomic<uint64_t>& counter, uint64_t bytes) {
    auto current = counter.load(std::memory_order_relaxed);
    while (true) {
        const auto next = current > bytes ? current - bytes : 0;
        if (counter.compare_exchange_weak(current, next, std::memory_order_acq_rel,
                                          std::memory_order_relaxed)) {
            return;
        }
    }
}

void updateCachedPathDepthMax(std::atomic<uint64_t>& cachedPathDepthMax, uint64_t nextDepth) {
    auto currentDepthMax = cachedPathDepthMax.load(std::memory_order_relaxed);
    while (nextDepth > currentDepthMax &&
           !cachedPathDepthMax.compare_exchange_weak(
               currentDepthMax, nextDepth, std::memory_order_acq_rel, std::memory_order_relaxed)) {
    }
}

void reconcileCachedPathDepthMax(std::atomic<uint64_t>& cachedPathDepthMax,
                                 uint64_t expectedBeforeMutation, uint64_t recomputedPathDepthMax) {
    auto currentDepthMax = cachedPathDepthMax.load(std::memory_order_relaxed);
    while (true) {
        if (currentDepthMax == expectedBeforeMutation || currentDepthMax < recomputedPathDepthMax) {
            if (cachedPathDepthMax.compare_exchange_weak(currentDepthMax, recomputedPathDepthMax,
                                                         std::memory_order_acq_rel,
                                                         std::memory_order_relaxed)) {
                return;
            }
            continue;
        }
        return;
    }
}

Result<uint64_t> queryCurrentPathDepthMaxInDb(Database& db) {
    YAMS_TRY_UNWRAP(stmt, db.prepare("SELECT COALESCE(MAX(path_depth), 0) FROM documents"));
    YAMS_TRY_UNWRAP(hasRow, stmt.step());
    if (!hasRow) {
        return uint64_t{0};
    }
    return static_cast<uint64_t>(std::max<int64_t>(stmt.getInt64(0), 0));
}

void applyMetadataTagDelta(std::atomic<uint64_t>& cachedTagCount,
                           std::atomic<uint64_t>& cachedDocsWithTags,
                           const std::atomic<uint64_t>& cachedDocumentCount,
                           const MetadataTagDelta& delta) {
    if (delta.tagCountDelta > 0) {
        cachedTagCount.fetch_add(static_cast<uint64_t>(delta.tagCountDelta),
                                 std::memory_order_relaxed);
    } else if (delta.tagCountDelta < 0) {
        core::saturating_sub(cachedTagCount, static_cast<uint64_t>(-delta.tagCountDelta));
    }

    if (delta.docsWithTagsDelta > 0) {
        cachedDocsWithTags.fetch_add(static_cast<uint64_t>(delta.docsWithTagsDelta),
                                     std::memory_order_relaxed);
    } else if (delta.docsWithTagsDelta < 0) {
        core::saturating_sub(cachedDocsWithTags, static_cast<uint64_t>(-delta.docsWithTagsDelta));
    }

    const auto docsWithTags = cachedDocsWithTags.load(std::memory_order_relaxed);
    const auto docCount = cachedDocumentCount.load(std::memory_order_relaxed);
    const auto tagCount = cachedTagCount.load(std::memory_order_relaxed);
    YAMS_DCHECK(docsWithTags <= docCount,
                "metadata tag counter invariant violated: docsWithTags <= docCount");
    YAMS_DCHECK(tagCount >= docsWithTags,
                "metadata tag counter invariant violated: tagCount >= docsWithTags");
}

Result<MetadataTagDelta> calculateDocumentDeleteTagDelta(Database& db, int64_t documentId) {
    YAMS_TRY_UNWRAP(tagCountStmt, db.prepareCached("SELECT COUNT(*) FROM metadata WHERE "
                                                   "document_id = ? AND (key = 'tag' OR key "
                                                   "LIKE 'tag:%')"));
    YAMS_TRY(tagCountStmt->reset());
    YAMS_TRY(tagCountStmt->bind(1, documentId));
    YAMS_TRY_UNWRAP(hasRow, tagCountStmt->step());

    MetadataTagDelta delta;
    if (!hasRow) {
        return delta;
    }

    const auto priorTagCount = tagCountStmt->getInt64(0);
    if (priorTagCount > 0) {
        delta.tagCountDelta = -priorTagCount;
        delta.docsWithTagsDelta = -1;
    }
    return delta;
}

struct InsertDocumentWithMetadataResult {
    int64_t docId{0};
    bool insertedNewDocument{false};
    bool pathSeriesInitialized{false};
    MetadataTagDelta metadataTagDelta{};
    uint64_t metadataWriteCount{0};
    bool expiryModified{false};
    bool pathHeadRecorded{false};
};

struct DeleteDocumentResult {
    bool deleted{false};
    uint64_t totalSizeBytesRemoved{0};
    uint64_t pathDepthSumRemoved{0};
    bool extractedRemoved{false};
    bool indexedRemoved{false};
    bool embeddedRemoved{false};
    std::string removedExtension;
    std::string removedFilePath;
    MetadataTagDelta metadataTagDelta{};
};

struct DeleteDocumentsBatchResult {
    size_t deletedCount{0};
    uint64_t totalSizeBytesRemoved{0};
    uint64_t pathDepthSumRemoved{0};
    uint64_t extractedRemoved{0};
    uint64_t indexedRemoved{0};
    uint64_t embeddedRemoved{0};
    std::unordered_map<std::string, int64_t> removedExtensionCounts;
    std::vector<std::string> removedFilePaths;
    MetadataTagDelta metadataTagDelta{};
};

Result<std::pair<int64_t, bool>> insertOrLookupDocumentRow(Database& db, const DocumentInfo& info,
                                                           bool hasPathIndexing,
                                                           bool hasExpiresAt) {
    std::string sql = "INSERT OR IGNORE INTO documents (file_path, file_name, file_extension, "
                      "file_size, sha256_hash, mime_type, created_time, modified_time, "
                      "indexed_time, content_extracted, extraction_status, extraction_error, "
                      "repair_status, repair_attempted_at, repair_attempts";
    if (hasPathIndexing) {
        sql += ", path_prefix, reverse_path, path_hash, parent_hash, path_depth";
    }
    if (hasExpiresAt) {
        sql += ", expires_at";
    }
    sql += ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?";
    if (hasPathIndexing) {
        sql += ", ?, ?, ?, ?, ?";
    }
    if (hasExpiresAt) {
        sql += ", ?";
    }
    sql += ")";

    YAMS_TRY_UNWRAP(stmtResult, db.prepareCached(sql));
    auto& stmt = *stmtResult;
    YAMS_TRY(stmt.reset());
    YAMS_TRY(stmt.clearBindings());

    if (hasPathIndexing) {
        YAMS_TRY(stmt.bindAll(info.filePath, info.fileName, info.fileExtension, info.fileSize,
                              info.sha256Hash, info.mimeType, info.createdTime, info.modifiedTime,
                              info.indexedTime, info.contentExtracted ? 1 : 0,
                              ExtractionStatusUtils::toString(info.extractionStatus),
                              info.extractionError, RepairStatusUtils::toString(info.repairStatus),
                              info.repairAttemptedAt, info.repairAttempts, info.pathPrefix,
                              info.reversePath, info.pathHash, info.parentHash, info.pathDepth));
    } else {
        YAMS_TRY(stmt.bindAll(info.filePath, info.fileName, info.fileExtension, info.fileSize,
                              info.sha256Hash, info.mimeType, info.createdTime, info.modifiedTime,
                              info.indexedTime, info.contentExtracted ? 1 : 0,
                              ExtractionStatusUtils::toString(info.extractionStatus),
                              info.extractionError, RepairStatusUtils::toString(info.repairStatus),
                              info.repairAttemptedAt, info.repairAttempts));
    }
    if (hasExpiresAt) {
        const int expiresIdx = hasPathIndexing ? 21 : 16;
        if (info.expiresAt.has_value()) {
            YAMS_TRY(stmt.bind(expiresIdx,
                               static_cast<int64_t>(info.expiresAt->time_since_epoch().count())));
        } else {
            YAMS_TRY(stmt.bind(expiresIdx, nullptr));
        }
    }

    YAMS_TRY(stmt.execute());

    if (db.changes() > 0) {
        const int64_t docId = db.lastInsertRowId();
        spdlog::debug("insertDocumentWithMetadata: inserted hash={} id={}", info.sha256Hash, docId);
        return std::pair<int64_t, bool>{docId, true};
    }

    YAMS_TRY_UNWRAP(checkStmtResult,
                    db.prepareCached("SELECT id FROM documents WHERE sha256_hash = ?"));
    auto& checkStmt = *checkStmtResult;
    YAMS_TRY(checkStmt.reset());
    YAMS_TRY(checkStmt.clearBindings());
    YAMS_TRY(checkStmt.bind(1, info.sha256Hash));
    YAMS_TRY_UNWRAP(stepRes, checkStmt.step());
    if (!stepRes) {
        return Error{ErrorCode::DatabaseError,
                     "Document insert ignored but existing record not found"};
    }
    const int64_t docId = checkStmt.getInt64(0);
    spdlog::debug("insertDocumentWithMetadata: existing hash={} id={}", info.sha256Hash, docId);
    return std::pair<int64_t, bool>{docId, false};
}

Result<bool> mergeExistingDocumentExpiresAt(Database& db, int64_t docId, const DocumentInfo& info) {
    if (!info.expiresAt.has_value()) {
        // Incoming alias is permanent: clear any TTL on the shared row so a permanent document
        // cannot be expired by an earlier TTL alias.
        YAMS_TRY_UNWRAP(expStmt, db.prepareCached("UPDATE documents SET expires_at = NULL "
                                                  "WHERE id = ? AND expires_at IS NOT NULL"));
        YAMS_TRY(expStmt->reset());
        YAMS_TRY(expStmt->clearBindings());
        YAMS_TRY(expStmt->bind(1, docId));
        YAMS_TRY(expStmt->execute());
        return db.changes() > 0;
    }

    // Incoming alias has a TTL: only extend an existing non-NULL TTL; never overwrite a
    // permanent (expires_at IS NULL) document or shorten a longer TTL.
    YAMS_TRY_UNWRAP(expStmt,
                    db.prepareCached("UPDATE documents SET expires_at = MAX(expires_at, ?) "
                                     "WHERE id = ? AND expires_at IS NOT NULL"));
    YAMS_TRY(expStmt->reset());
    YAMS_TRY(expStmt->clearBindings());
    YAMS_TRY(expStmt->bind(1, static_cast<int64_t>(info.expiresAt->time_since_epoch().count())));
    YAMS_TRY(expStmt->bind(2, docId));
    YAMS_TRY(expStmt->execute());
    return db.changes() > 0;
}

Result<bool> hasOtherDocumentAtPath(Database& db, std::string_view filePath, int64_t documentId) {
    YAMS_TRY_UNWRAP(stmtHolder, db.prepareCached("SELECT 1 FROM documents "
                                                 "WHERE file_path = ? AND id <> ? LIMIT 1"));
    auto& stmt = *stmtHolder;
    YAMS_TRY(stmt.reset());
    YAMS_TRY(stmt.clearBindings());
    YAMS_TRY(stmt.bind(1, filePath));
    YAMS_TRY(stmt.bind(2, documentId));
    return stmt.step();
}

Result<MetadataTagDelta> applyDocumentMetadataWrites(
    Database& db, const std::vector<repository::MetadataWriteEntry>& dedupedWrites, int64_t docId,
    const std::string& path, bool insertedNewDocument = false) {
    if (dedupedWrites.empty()) {
        return MetadataTagDelta{};
    }
    if (!insertedNewDocument) {
        YAMS_TRY_UNWRAP(canonical,
                        db.prepareCached("SELECT file_path FROM documents WHERE id = ?"));
        YAMS_TRY(canonical->reset());
        YAMS_TRY(canonical->clearBindings());
        YAMS_TRY(canonical->bind(1, docId));
        YAMS_TRY_UNWRAP(found, canonical->step());
        if (!found)
            return Error{ErrorCode::NotFound, "Content row disappeared before metadata writes"};
        if (computePathDerivedValues(canonical->getString(0)).normalizedPath !=
            computePathDerivedValues(path).normalizedPath) {
            // Reusing CAS bytes must not overwrite another location's metadata.
            // Keep dedupedWrites intact for immutable snapshot membership recording.
            return MetadataTagDelta{};
        }
    }
    auto writesForDoc = dedupedWrites;
    for (auto& [writeDocId, key, value] : writesForDoc) {
        (void)key;
        (void)value;
        writeDocId = docId;
    }
    return repository::upsertMetadataWritesWithTagDelta(db, writesForDoc);
}

// Record that docId was stored in snapshot, in the same transaction as the document row.
// The time comes from the snapshot_time tag (unix microseconds) when present.
Result<void> recordDocumentSnapshotRow(Database& db, int64_t docId,
                                       const TreeSnapshotRecord& snapshot,
                                       const std::vector<repository::MetadataWriteEntry>& writes) {
    if (snapshot.snapshotId.empty()) {
        return Result<void>();
    }
    std::int64_t timeMicros = snapshot.createdTime * 1'000'000;
    for (const auto& [id, key, value] : writes) {
        (void)id;
        if (key == "snapshot_time") {
            try {
                timeMicros = std::stoll(value.asString());
            } catch (const std::exception&) { // NOLINT(bugprone-empty-catch)
            }
        }
    }
    YAMS_TRY_UNWRAP(stmtHandle, db.prepareCached(R"(
        INSERT INTO document_snapshots (document_id, snapshot_id, snapshot_time)
        VALUES (?, ?, ?)
        ON CONFLICT(document_id, snapshot_id) DO UPDATE SET snapshot_time = excluded.snapshot_time
    )"));
    auto& stmt = *stmtHandle;
    YAMS_TRY(stmt.reset());
    YAMS_TRY(stmt.clearBindings());
    YAMS_TRY(stmt.bind(1, docId));
    YAMS_TRY(stmt.bind(2, snapshot.snapshotId));
    YAMS_TRY(stmt.bind(3, timeMicros));
    return stmt.execute();
}

Result<void> upsertTreeSnapshotRow(Database& db, const TreeSnapshotRecord& snapshot) {
    auto metaOrEmpty = [&](const char* key) -> std::string {
        auto it = snapshot.metadata.find(key);
        return it != snapshot.metadata.end() ? it->second : std::string{};
    };

    YAMS_TRY_UNWRAP(snapStmtResult, db.prepareCached(R"(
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
            )"));
    auto& snapStmt = *snapStmtResult;
    YAMS_TRY(snapStmt.reset());
    YAMS_TRY(snapStmt.clearBindings());

    auto bindTextOrNull = [&](int index, const std::string& value) -> Result<void> {
        if (value.empty()) {
            return snapStmt.bind(index, nullptr);
        }
        return snapStmt.bind(index, value);
    };

    YAMS_TRY(snapStmt.bind(1, snapshot.snapshotId));
    YAMS_TRY(snapStmt.bind(2, static_cast<int64_t>(snapshot.createdTime)));
    YAMS_TRY(bindTextOrNull(3, metaOrEmpty("directory_path")));
    YAMS_TRY(bindTextOrNull(4, snapshot.rootTreeHash));
    YAMS_TRY(bindTextOrNull(5, metaOrEmpty("snapshot_label")));
    YAMS_TRY(bindTextOrNull(6, metaOrEmpty("git_commit")));
    YAMS_TRY(bindTextOrNull(7, metaOrEmpty("git_branch")));
    YAMS_TRY(bindTextOrNull(8, metaOrEmpty("git_remote")));
    YAMS_TRY(snapStmt.bind(9, static_cast<int64_t>(snapshot.fileCount)));
    return snapStmt.execute();
}
} // namespace

void resetMetadataInsertPhaseTimings() {
    for (auto& timing : metadataInsertTimings()) {
        timing.calls.store(0, std::memory_order_relaxed);
        timing.totalUs.store(0, std::memory_order_relaxed);
        timing.maxUs.store(0, std::memory_order_relaxed);
    }
}

std::unordered_map<std::string, MetadataInsertPhaseTiming> getMetadataInsertPhaseTimingsSnapshot() {
    std::unordered_map<std::string, MetadataInsertPhaseTiming> snapshot;
    snapshot.reserve(kMetadataInsertPhaseNames.size());
    const auto& timings = metadataInsertTimings();
    for (std::size_t i = 0; i < kMetadataInsertPhaseNames.size(); ++i) {
        snapshot.emplace(
            std::string(kMetadataInsertPhaseNames[i]),
            MetadataInsertPhaseTiming{timings[i].calls.load(std::memory_order_relaxed),
                                      timings[i].totalUs.load(std::memory_order_relaxed),
                                      timings[i].maxUs.load(std::memory_order_relaxed)});
    }
    return snapshot;
}

// Document operations
Result<int64_t> MetadataRepository::insertDocument(const DocumentInfo& info) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::insertDocument");
    bool shouldBumpChangeSeq = false;
    auto res = executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        // Build INSERT OR IGNORE SQL based on whether path indexing columns exist
        std::string sql = "INSERT OR IGNORE INTO documents (file_path, file_name, file_extension, "
                          "file_size, sha256_hash, mime_type, created_time, modified_time, "
                          "indexed_time, content_extracted, extraction_status, extraction_error";

        if (hasPathIndexing_) {
            sql += ", path_prefix, reverse_path, path_hash, parent_hash, path_depth";
        }
        if (hasExpiresAt_) {
            sql += ", expires_at";
        }

        sql += ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?";

        if (hasPathIndexing_) {
            sql += ", ?, ?, ?, ?, ?";
        }
        if (hasExpiresAt_) {
            sql += ", ?";
        }

        sql += ")";

        YAMS_TRY_UNWRAP(stmtHolder, db.prepareCached(sql));
        auto& stmt = *stmtHolder;
        YAMS_TRY(stmt.reset());
        YAMS_TRY(stmt.clearBindings());

        // Bind common columns first
        if (hasPathIndexing_) {
            auto bindResult = stmt.bindAll(
                info.filePath, info.fileName, info.fileExtension, info.fileSize, info.sha256Hash,
                info.mimeType, info.createdTime, info.modifiedTime, info.indexedTime,
                info.contentExtracted ? 1 : 0,
                ExtractionStatusUtils::toString(info.extractionStatus), info.extractionError,
                info.pathPrefix, info.reversePath, info.pathHash, info.parentHash, info.pathDepth);

            if (!bindResult)
                return bindResult.error();
        } else {
            // Compat mode: only bind the 12 columns that exist
            auto bindResult = stmt.bindAll(
                info.filePath, info.fileName, info.fileExtension, info.fileSize, info.sha256Hash,
                info.mimeType, info.createdTime, info.modifiedTime, info.indexedTime,
                info.contentExtracted ? 1 : 0,
                ExtractionStatusUtils::toString(info.extractionStatus), info.extractionError);

            if (!bindResult)
                return bindResult.error();
        }
        if (hasExpiresAt_) {
            const int expiresIdx = hasPathIndexing_ ? 18 : 13;
            auto bindExp =
                info.expiresAt.has_value()
                    ? stmt.bind(expiresIdx,
                                static_cast<int64_t>(info.expiresAt->time_since_epoch().count()))
                    : stmt.bind(expiresIdx, nullptr);
            if (!bindExp)
                return bindExp.error();
        }

        auto execResult = stmt.execute();
        if (!execResult)
            return execResult.error();

        // Check if a row was actually inserted (changes() returns 0 if INSERT was ignored)
        int changes = db.changes();
        int64_t docId = 0;

        if (changes > 0) {
            // New document inserted
            docId = db.lastInsertRowId();

            // Update component-owned metrics
            cachedDocumentCount_.fetch_add(1, std::memory_order_relaxed);
            cachedTotalSizeBytes_.fetch_add(
                static_cast<uint64_t>(std::max<int64_t>(info.fileSize, 0)),
                std::memory_order_relaxed);
            applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_,
                                     cachedBinaryDocCount_, info.fileExtension, 1);
            cachedPathDepthSum_.fetch_add(static_cast<uint64_t>(std::max(info.pathDepth, 0)),
                                          std::memory_order_relaxed);
            updateCachedPathDepthMax(cachedPathDepthMax_,
                                     static_cast<uint64_t>(std::max(info.pathDepth, 0)));
            {
                std::lock_guard<std::mutex> lock(extensionStatsMutex_);
                updateExtensionCountMap(cachedExtensionCounts_, info.fileExtension, 1);
            }
            if (info.contentExtracted) {
                cachedExtractedCount_.fetch_add(1, std::memory_order_relaxed);
            }

            shouldBumpChangeSeq = true;
            spdlog::debug("Inserted new document with hash {} (id={})", info.sha256Hash, docId);
        } else {
            // Document already exists (INSERT was ignored), retrieve existing ID
            YAMS_TRY_UNWRAP(checkStmt,
                            db.prepareCached("SELECT id FROM documents WHERE sha256_hash = ?"));
            auto& stmt2 = *checkStmt;
            YAMS_TRY(stmt2.reset());
            YAMS_TRY(stmt2.clearBindings());
            if (auto bindRes = stmt2.bind(1, info.sha256Hash); !bindRes)
                return bindRes.error();

            auto stepRes = stmt2.step();
            if (!stepRes)
                return stepRes.error();

            if (!stepRes.value())
                return Error{ErrorCode::DatabaseError,
                             "Document insert was ignored but could not find existing document"};

            docId = stmt2.getInt64(0);
            YAMS_TRY(stmt2.reset());
            if (hasExpiresAt_) {
                YAMS_TRY_UNWRAP(expiryChanged, mergeExistingDocumentExpiresAt(db, docId, info));
                if (expiryChanged) {
                    shouldBumpChangeSeq = true;
                }
            }
            spdlog::debug("Document with hash {} already exists (id={}), using existing",
                          info.sha256Hash, docId);
        }

        return docId;
    });
    if (res) {
        // Publish expiry tracking BEFORE bumping change sequence so woken waiters immediately
        // observe the updated nextExpiryEpoch_.
        if (hasExpiresAt_) {
            noteDocumentExpiry(info.expiresAt);
        }
        if (shouldBumpChangeSeq) {
            bumpChangeSequence(1);
        }
    }
    return res;
}

Result<int64_t> MetadataRepository::insertDocumentWithMetadata(
    const DocumentInfo& info, const std::vector<std::pair<std::string, MetadataValue>>& tags,
    TreeSnapshotRecord* snapshot, bool updatePathTreeInTransaction,
    bool initializePathSeriesInTransaction) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::insertDocumentWithMetadata");

    const auto prepareWritesStart = std::chrono::steady_clock::now();
    std::vector<repository::MetadataWriteEntry> metadataWrites;
    metadataWrites.reserve(tags.size());
    for (const auto& [key, value] : tags) {
        metadataWrites.emplace_back(0, key, value);
    }
    recordMetadataInsertPhase("prepare_writes", prepareWritesStart);

    auto result = executeQuery<InsertDocumentWithMetadataResult>(
        [&](Database& db) -> Result<InsertDocumentWithMetadataResult> {
            // Keep retry ownership at executeQueryOnPool and avoid stacking inner BEGIN retries.
            const auto beginStart = std::chrono::steady_clock::now();
            YAMS_TRY(beginTransaction(db));
            recordMetadataInsertPhase("begin", beginStart);
            bool committed = false;
            auto rollback = scope_exit([&] {
                if (!committed) {
                    rollbackIgnoringErrors(db);
                }
            });

            const auto insertLookupStart = std::chrono::steady_clock::now();
            YAMS_TRY_UNWRAP(inserted,
                            insertOrLookupDocumentRow(db, info, hasPathIndexing_, hasExpiresAt_));
            recordMetadataInsertPhase("insert_lookup_document", insertLookupStart);
            const auto [docId, insertedNewDocument] = inserted;

            bool expiryModified = false;
            if (!insertedNewDocument && hasExpiresAt_) {
                YAMS_TRY_UNWRAP(expiryChanged, mergeExistingDocumentExpiresAt(db, docId, info));
                if (expiryChanged) {
                    expiryModified = true;
                }
            }

            bool pathSeriesInitialized = false;
            if (insertedNewDocument && initializePathSeriesInTransaction) {
                YAMS_TRY_UNWRAP(hasPriorPath, hasOtherDocumentAtPath(db, info.filePath, docId));
                pathSeriesInitialized = !hasPriorPath;
            }
            if (pathSeriesInitialized) {
                metadataWrites.emplace_back(0, "version", MetadataValue(int64_t{1}));
                metadataWrites.emplace_back(0, "is_latest", MetadataValue(true));
                metadataWrites.emplace_back(0, "series_key", MetadataValue(info.filePath));
            }
            const auto dedupedMetadataWrites =
                repository::deduplicateMetadataWrites(metadataWrites);

            const auto metadataWritesStart = std::chrono::steady_clock::now();
            YAMS_TRY_UNWRAP(metadataTagDelta,
                            applyDocumentMetadataWrites(db, dedupedMetadataWrites, docId,
                                                        info.filePath, insertedNewDocument));
            recordMetadataInsertPhase("apply_metadata_writes", metadataWritesStart);
            const uint64_t metadataWriteCount = dedupedMetadataWrites.size();

            if (snapshot) {
                const auto snapshotStart = std::chrono::steady_clock::now();
                snapshot->ingestDocumentId = docId;
                YAMS_TRY(upsertTreeSnapshotRow(db, *snapshot));
                YAMS_TRY(recordDocumentSnapshotRow(db, docId, *snapshot, dedupedMetadataWrites));
                recordMetadataInsertPhase("upsert_snapshot", snapshotStart);
            }

            if (updatePathTreeInTransaction) {
                const auto pathTreeStart = std::chrono::steady_clock::now();
                const auto pathTreeSavepointStart = std::chrono::steady_clock::now();
                YAMS_TRY(db.execute("SAVEPOINT yams_inline_path_tree"));
                recordMetadataInsertPhase("path_tree_savepoint", pathTreeSavepointStart);

                const auto pathTreeUpsertStart = std::chrono::steady_clock::now();
                auto pathTreeResult = upsertPathTreeForDocumentInTransaction(db, info, docId);
                recordMetadataInsertPhase("path_tree_upsert", pathTreeUpsertStart);
                const auto pathTreeReleaseStart = std::chrono::steady_clock::now();
                if (pathTreeResult) {
                    YAMS_TRY(db.execute("RELEASE SAVEPOINT yams_inline_path_tree"));
                } else {
                    (void)db.execute("ROLLBACK TO SAVEPOINT yams_inline_path_tree");
                    (void)db.execute("RELEASE SAVEPOINT yams_inline_path_tree");
                    spdlog::debug("Failed to update path tree for {}: {}", info.filePath,
                                  pathTreeResult.error().message);
                }
                recordMetadataInsertPhase("path_tree_release", pathTreeReleaseStart);
                recordMetadataInsertPhase("path_tree", pathTreeStart);
            }

            const auto commitStart = std::chrono::steady_clock::now();
            YAMS_TRY(commitOrRollback(db));
            recordMetadataInsertPhase("commit", commitStart);
            committed = true;

            return InsertDocumentWithMetadataResult{docId,
                                                    insertedNewDocument,
                                                    pathSeriesInitialized,
                                                    metadataTagDelta,
                                                    metadataWriteCount,
                                                    expiryModified};
        });

    if (!result) {
        return result.error();
    }

    const auto cacheUpdateStart = std::chrono::steady_clock::now();
    const auto& update = result.value();
    if (update.insertedNewDocument) {
        cachedDocumentCount_.fetch_add(1, std::memory_order_relaxed);
        cachedTotalSizeBytes_.fetch_add(static_cast<uint64_t>(std::max<int64_t>(info.fileSize, 0)),
                                        std::memory_order_relaxed);
        applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_, cachedBinaryDocCount_,
                                 info.fileExtension, 1);
        cachedPathDepthSum_.fetch_add(static_cast<uint64_t>(std::max(info.pathDepth, 0)),
                                      std::memory_order_relaxed);
        updateCachedPathDepthMax(cachedPathDepthMax_,
                                 static_cast<uint64_t>(std::max(info.pathDepth, 0)));
        {
            std::lock_guard<std::mutex> lock(extensionStatsMutex_);
            updateExtensionCountMap(cachedExtensionCounts_, info.fileExtension, 1);
        }
        if (info.contentExtracted) {
            cachedExtractedCount_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (hasExpiresAt_) {
        noteDocumentExpiry(info.expiresAt);
    }
    if (update.metadataWriteCount > 0) {
        signalCorpusStatsStale();
        if (update.metadataTagDelta.tagCountDelta > 0) {
            cachedTagCount_.fetch_add(static_cast<uint64_t>(update.metadataTagDelta.tagCountDelta),
                                      std::memory_order_relaxed);
        }
        if (update.metadataTagDelta.docsWithTagsDelta > 0) {
            cachedDocsWithTags_.fetch_add(
                static_cast<uint64_t>(update.metadataTagDelta.docsWithTagsDelta),
                std::memory_order_relaxed);
        }
        const auto docsWithTags = cachedDocsWithTags_.load(std::memory_order_relaxed);
        const auto docCount = cachedDocumentCount_.load(std::memory_order_relaxed);
        const auto tagCount = cachedTagCount_.load(std::memory_order_relaxed);
        YAMS_DCHECK(docsWithTags <= docCount,
                    "metadata tag counter invariant violated: docsWithTags <= docCount");
        YAMS_DCHECK(tagCount >= docsWithTags,
                    "metadata tag counter invariant violated: tagCount >= docsWithTags");
        bumpChangeSequence(update.metadataWriteCount);
    } else if (update.insertedNewDocument || update.expiryModified) {
        bumpChangeSequence(1);
    }
    recordMetadataInsertPhase("cache_update", cacheUpdateStart);
    return update.docId;
}

namespace {
std::string normalizeLeasePathForMatch(std::string_view raw, bool preserveTrailingSlash) {
    std::string cleaned;
    cleaned.reserve(raw.size());
    bool prevSlash = false;
    for (char c : raw) {
        if (c == '\\') {
            c = '/';
        }
        if (c == '/') {
            if (!prevSlash) {
                cleaned.push_back('/');
                prevSlash = true;
            }
        } else {
            cleaned.push_back(c);
            prevSlash = false;
        }
    }
    while (!cleaned.empty()) {
        if (cleaned.front() == '/') {
            cleaned.erase(cleaned.begin());
        } else if (cleaned.starts_with("./")) {
            cleaned.erase(0, 2);
        } else {
            break;
        }
    }
    if (!preserveTrailingSlash) {
        while (cleaned.size() > 1 && cleaned.back() == '/') {
            cleaned.pop_back();
        }
    }
    return cleaned;
}

std::string normalizeLeasePrefix(std::string_view raw) {
    return normalizeLeasePathForMatch(raw, /*preserveTrailingSlash=*/true);
}

bool pathMatchesLeasePrefix(std::string_view filePath, std::string_view normalizedPrefix) {
    if (normalizedPrefix.empty()) {
        return true;
    }
    const std::string normPath =
        normalizeLeasePathForMatch(filePath, /*preserveTrailingSlash=*/false);
    if (normalizedPrefix.back() == '/') {
        return normPath.starts_with(normalizedPrefix);
    }
    if (normPath == normalizedPrefix) {
        return true;
    }
    return normPath.size() > normalizedPrefix.size() && normPath.starts_with(normalizedPrefix) &&
           normPath[normalizedPrefix.size()] == '/';
}
} // namespace

Result<int64_t> MetadataRepository::insertDocumentWithMetadataCas(
    const DocumentInfo& info, const std::vector<std::pair<std::string, MetadataValue>>& tags,
    const std::string& expectHash, TreeSnapshotRecord* snapshot, bool updatePathTreeInTransaction,
    bool initializePathSeriesInTransaction, const std::optional<ActiveLeaseCap>& leaseCap,
    bool enforcePathProtection) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::insertDocumentWithMetadataCas");

    if (info.filePath.empty()) {
        return Error{ErrorCode::InvalidArgument, "CAS document insert requires a non-empty path"};
    }
    const bool hasLeaseCap = leaseCap.has_value() && leaseCap->maxActive > 0;
    const bool hasIntegrityTag = std::any_of(tags.begin(), tags.end(), [](const auto& kv) {
        return kv.first == kImmutableMetadataKey || kv.first == kLockedKeysMetadataKey;
    });
    if (expectHash.empty() && !hasLeaseCap && !hasIntegrityTag && !enforcePathProtection) {
        return Error{ErrorCode::InvalidArgument, "CAS document insert requires expectHash"};
    }
    if (hasLeaseCap && !hasDocumentPaths_) {
        return Error{ErrorCode::InvalidState,
                     "Active lease cap requires document_path_heads support"};
    }

    // Serialize active-lease cap enforcement across distinct paths on both SQLite and libSQL MVCC.
    std::unique_lock<std::mutex> leaseCapLock(leaseCapMutex_, std::defer_lock);
    if (hasLeaseCap) {
        leaseCapLock.lock();
    }

    const auto derived = computePathDerivedValues(info.filePath);

    auto result = executeQuery<InsertDocumentWithMetadataResult>(
        [&](Database& db) -> Result<InsertDocumentWithMetadataResult> {
            // Construct fresh per-attempt vectors inside the lambda so SQLite busy retries
            // never inherit mutated entries from a rolled-back attempt.
            std::vector<std::pair<std::string, MetadataValue>> effectivePathTags = tags;
            std::vector<repository::MetadataWriteEntry> metadataWrites;
            metadataWrites.reserve(tags.size() + 4);
            for (const auto& [key, value] : tags) {
                metadataWrites.emplace_back(0, key, value);
            }
            YAMS_TRY(beginTransaction(db));
            bool committed = false;
            auto rollback = scope_exit([&] {
                if (!committed) {
                    rollbackIgnoringErrors(db);
                }
            });

            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();

            std::optional<int64_t> liveDocId;
            std::string liveHash;
            std::optional<std::string> headMetadataJson;
            bool hadPathHeadRow = false;
            repository::ExistingPathHead knownHead{};

            if (hasDocumentPaths_) {
                const char* headSql =
                    hasExpiresAt_
                        ? "SELECT d.id, d.sha256_hash, d.expires_at, h.deleted, h.metadata_json, "
                          "h.document_id, h.revision "
                          "FROM document_path_heads h "
                          "LEFT JOIN main.documents d ON d.id = h.document_id "
                          "WHERE h.file_path = ? LIMIT 1"
                        : "SELECT d.id, d.sha256_hash, NULL, h.deleted, h.metadata_json, "
                          "h.document_id, h.revision "
                          "FROM document_path_heads h "
                          "LEFT JOIN main.documents d ON d.id = h.document_id "
                          "WHERE h.file_path = ? LIMIT 1";
                YAMS_TRY_UNWRAP(headStmt, db.prepareCached(headSql));
                YAMS_TRY(headStmt->reset());
                YAMS_TRY(headStmt->clearBindings());
                YAMS_TRY(headStmt->bind(1, derived.normalizedPath));
                YAMS_TRY_UNWRAP(foundHead, headStmt->step());
                if (foundHead) {
                    hadPathHeadRow = true;
                    const bool deleted = headStmt->getInt(3) != 0;
                    knownHead.exists = true;
                    knownHead.documentId = headStmt->getInt64(5);
                    knownHead.revision = headStmt->getInt64(6);
                    knownHead.deleted = deleted;
                    const bool hasDoc = !headStmt->isNull(0);
                    const bool expired =
                        hasExpiresAt_ && !headStmt->isNull(2) && headStmt->getInt64(2) <= nowEpoch;
                    if (!deleted && hasDoc && !expired) {
                        liveDocId = headStmt->getInt64(0);
                        liveHash = headStmt->getString(1);
                        if (!headStmt->isNull(4)) {
                            headMetadataJson = headStmt->getString(4);
                        }
                    }
                }
            }

            if (!hadPathHeadRow) {
                std::string legacySql = std::string("SELECT id, sha256_hash FROM ") +
                                        (hasDocumentPaths_ ? "main.documents" : "documents") +
                                        " WHERE path_hash = ? AND file_path = ?";
                if (hasExpiresAt_) {
                    legacySql += " AND (expires_at IS NULL OR expires_at > ?)";
                }
                // Superseded historical versions (is_latest = 0/false) are never live heads
                // when document_path_heads has no active row (e.g. after deleting the head).
                legacySql += " AND COALESCE((SELECT value FROM metadata WHERE document_id = "
                             "documents.id AND key = 'is_latest'), '1') NOT IN ('0', 'false')";
                legacySql += " ORDER BY COALESCE((SELECT value FROM metadata WHERE document_id = "
                             "documents.id AND key = 'is_latest'), '0') IN ('1', 'true') DESC, "
                             "COALESCE((SELECT CAST(value AS INTEGER) FROM metadata "
                             "WHERE document_id = documents.id AND key = 'version'), 0) DESC, "
                             "indexed_time DESC, id DESC LIMIT 1";
                YAMS_TRY_UNWRAP(legacyStmt, db.prepareCached(legacySql));
                YAMS_TRY(legacyStmt->reset());
                YAMS_TRY(legacyStmt->clearBindings());
                if (hasExpiresAt_) {
                    YAMS_TRY(
                        legacyStmt->bindAll(derived.pathHash, derived.normalizedPath, nowEpoch));
                } else {
                    YAMS_TRY(legacyStmt->bindAll(derived.pathHash, derived.normalizedPath));
                }
                YAMS_TRY_UNWRAP(foundLegacy, legacyStmt->step());
                if (foundLegacy) {
                    liveDocId = legacyStmt->getInt64(0);
                    liveHash = legacyStmt->getString(1);
                }
            }

            // Enforce path immutability and write-once locked metadata keys on live heads BEFORE
            // CAS/lease checks so immutable paths cannot be overwritten even with a matching hash.
            if (liveDocId.has_value()) {
                nlohmann::json liveMetaObj = nlohmann::json::object();
                if (headMetadataJson && !headMetadataJson->empty()) {
                    const auto parsed = nlohmann::json::parse(*headMetadataJson, nullptr, false);
                    if (parsed.is_object()) {
                        liveMetaObj = parsed;
                    }
                } else {
                    YAMS_TRY_UNWRAP(metaStmt,
                                    db.prepareCached("SELECT key, value FROM metadata WHERE "
                                                     "document_id = ?"));
                    YAMS_TRY(metaStmt->reset());
                    YAMS_TRY(metaStmt->clearBindings());
                    YAMS_TRY(metaStmt->bind(1, *liveDocId));
                    while (true) {
                        YAMS_TRY_UNWRAP(hasMeta, metaStmt->step());
                        if (!hasMeta) {
                            break;
                        }
                        if (!metaStmt->isNull(0)) {
                            liveMetaObj[metaStmt->getString(0)] =
                                metaStmt->isNull(1) ? std::string{} : metaStmt->getString(1);
                        }
                    }
                }
                if (auto immIt = liveMetaObj.find(std::string(kImmutableMetadataKey));
                    immIt != liveMetaObj.end() && immIt->is_string() &&
                    immIt->get<std::string>() == "1") {
                    return Error{ErrorCode::PermissionDenied,
                                 "Path '" + derived.normalizedPath +
                                     "' is immutable and cannot be overwritten while active"};
                }
                if (auto lockIt = liveMetaObj.find(std::string(kLockedKeysMetadataKey));
                    lockIt != liveMetaObj.end() && lockIt->is_string()) {
                    const auto existingLocked = parseLockedMetadataKeys(lockIt->get<std::string>());
                    for (const auto& lockedKey : existingLocked) {
                        std::optional<std::string> incomingVal;
                        for (const auto& [k, v] : effectivePathTags) {
                            if (k == lockedKey) {
                                incomingVal = v.asString();
                            }
                        }
                        auto prevValIt = liveMetaObj.find(lockedKey);
                        if (prevValIt == liveMetaObj.end() || !prevValIt->is_string()) {
                            if (incomingVal.has_value()) {
                                return Error{ErrorCode::PermissionDenied,
                                             "Locked metadata key '" + lockedKey +
                                                 "' cannot be added when overwriting '" +
                                                 derived.normalizedPath + "'"};
                            }
                            continue;
                        }
                        const std::string prevVal = prevValIt->get<std::string>();
                        if (!incomingVal.has_value() || *incomingVal != prevVal) {
                            return Error{ErrorCode::PermissionDenied,
                                         "Locked metadata key '" + lockedKey +
                                             "' cannot be modified or omitted when overwriting '" +
                                             derived.normalizedPath + "'"};
                        }
                    }
                    if (!existingLocked.empty()) {
                        std::vector<std::string> mergedLocked = existingLocked;
                        for (const auto& [k, v] : effectivePathTags) {
                            if (k == kLockedKeysMetadataKey) {
                                auto extra = parseLockedMetadataKeys(v.asString());
                                mergedLocked.insert(mergedLocked.end(), extra.begin(), extra.end());
                            }
                        }
                        const std::string encodedLocked =
                            encodeLockedMetadataKeys(std::move(mergedLocked));
                        bool replacedTag = false;
                        for (auto& [k, v] : effectivePathTags) {
                            if (k == kLockedKeysMetadataKey) {
                                v = MetadataValue(encodedLocked);
                                replacedTag = true;
                            }
                        }
                        if (!replacedTag) {
                            effectivePathTags.emplace_back(std::string(kLockedKeysMetadataKey),
                                                           MetadataValue(encodedLocked));
                        }
                        metadataWrites.emplace_back(0, std::string(kLockedKeysMetadataKey),
                                                    MetadataValue(encodedLocked));
                    }
                }

                // Preserve prior active series metadata & tags when omitted on a new version.
                if (liveMetaObj.is_object()) {
                    std::unordered_set<std::string> incomingKeys;
                    incomingKeys.reserve(effectivePathTags.size());
                    for (const auto& [k, _] : effectivePathTags) {
                        incomingKeys.insert(k);
                    }
                    for (const auto& [key, val] : liveMetaObj.items()) {
                        if (!val.is_string() || isNonInheritableSeriesMetadataKey(key) ||
                            incomingKeys.contains(key)) {
                            continue;
                        }
                        MetadataValue inheritedVal(val.get<std::string>());
                        effectivePathTags.emplace_back(key, inheritedVal);
                        metadataWrites.emplace_back(0, key, std::move(inheritedVal));
                    }
                }
            }

            if (!expectHash.empty()) {
                const bool wantNone = (expectHash == "none");
                const bool conflict = wantNone ? liveDocId.has_value()
                                               : (!liveDocId.has_value() || liveHash != expectHash);
                if (conflict) {
                    nlohmann::json currentMetadata = nlohmann::json::object();
                    std::optional<std::string> owner;
                    if (headMetadataJson && !headMetadataJson->empty()) {
                        const auto parsed =
                            nlohmann::json::parse(*headMetadataJson, nullptr, false);
                        if (parsed.is_object()) {
                            for (const auto& [k, v] : parsed.items()) {
                                if (v.is_string()) {
                                    const auto strVal = v.get<std::string>();
                                    currentMetadata[k] = strVal;
                                    if (k == "owner" && !strVal.empty()) {
                                        owner = strVal;
                                    }
                                } else if (!v.is_null()) {
                                    currentMetadata[k] = v.dump();
                                }
                            }
                        }
                    }
                    if (currentMetadata.empty() && liveDocId.has_value()) {
                        YAMS_TRY_UNWRAP(metaStmt,
                                        db.prepareCached("SELECT key, value FROM metadata WHERE "
                                                         "document_id = ?"));
                        YAMS_TRY(metaStmt->reset());
                        YAMS_TRY(metaStmt->clearBindings());
                        YAMS_TRY(metaStmt->bind(1, *liveDocId));
                        while (true) {
                            YAMS_TRY_UNWRAP(hasMeta, metaStmt->step());
                            if (!hasMeta) {
                                break;
                            }
                            if (!metaStmt->isNull(0)) {
                                const auto k = metaStmt->getString(0);
                                const auto v =
                                    metaStmt->isNull(1) ? std::string{} : metaStmt->getString(1);
                                currentMetadata[k] = v;
                                if (!owner && k == "owner" && !v.empty()) {
                                    owner = v;
                                }
                            }
                        }
                    }

                    const std::string currentHash =
                        liveDocId.has_value() ? liveHash : std::string{};
                    nlohmann::json details{{"current_hash", currentHash},
                                           {"current_version", knownHead.revision},
                                           {"current_metadata", std::move(currentMetadata)}};

                    std::string msg = "conflict: current_hash=" +
                                      (liveDocId.has_value() ? liveHash : std::string("none"));
                    if (owner) {
                        msg += " owner=" + *owner;
                    }
                    return Error{ErrorCode::Conflict, std::move(msg), details.dump()};
                }
            }

            if (hasLeaseCap && hasDocumentPaths_) {
                const std::string normPrefix = normalizeLeasePrefix(leaseCap->pathPrefix);
                const char* activeSql = hasExpiresAt_
                                            ? "SELECT h.file_path, h.metadata_json "
                                              "FROM document_path_heads h "
                                              "JOIN main.documents d ON d.id = h.document_id "
                                              "WHERE h.deleted = 0 AND h.file_path != ? "
                                              "AND (d.expires_at IS NULL OR d.expires_at > ?)"
                                            : "SELECT h.file_path, h.metadata_json "
                                              "FROM document_path_heads h "
                                              "JOIN main.documents d ON d.id = h.document_id "
                                              "WHERE h.deleted = 0 AND h.file_path != ?";
                YAMS_TRY_UNWRAP(capStmt, db.prepareCached(activeSql));
                YAMS_TRY(capStmt->reset());
                YAMS_TRY(capStmt->clearBindings());
                if (hasExpiresAt_) {
                    YAMS_TRY(capStmt->bindAll(derived.normalizedPath, nowEpoch));
                } else {
                    YAMS_TRY(capStmt->bind(1, derived.normalizedPath));
                }
                uint32_t activeCount = 0;
                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, capStmt->step());
                    if (!hasRow) {
                        break;
                    }
                    const std::string rowPath = capStmt->getString(0);
                    if (!pathMatchesLeasePrefix(rowPath, normPrefix)) {
                        continue;
                    }
                    bool metaMatch = true;
                    if (!leaseCap->metadataFilters.empty()) {
                        const std::string metaJsonStr =
                            capStmt->isNull(1) ? std::string{} : capStmt->getString(1);
                        const auto parsed = nlohmann::json::parse(metaJsonStr, nullptr, false);
                        if (!parsed.is_object()) {
                            metaMatch = false;
                        } else {
                            for (const auto& [fk, fv] : leaseCap->metadataFilters) {
                                auto it = parsed.find(fk);
                                if (it == parsed.end() || !it->is_string() ||
                                    it->get<std::string>() != fv) {
                                    metaMatch = false;
                                    break;
                                }
                            }
                        }
                    }
                    if (metaMatch) {
                        ++activeCount;
                        if (activeCount >= leaseCap->maxActive) {
                            nlohmann::json details{{"active_count", activeCount},
                                                   {"max_active", leaseCap->maxActive},
                                                   {"path_prefix", leaseCap->pathPrefix}};
                            if (!leaseCap->metadataFilters.empty()) {
                                nlohmann::json fObj = nlohmann::json::object();
                                for (const auto& [fk, fv] : leaseCap->metadataFilters) {
                                    fObj[fk] = fv;
                                }
                                details["lease_metadata"] = std::move(fObj);
                            }
                            return Error{
                                ErrorCode::ResourceExhausted,
                                "active lease cap reached: active=" + std::to_string(activeCount) +
                                    " max_active=" + std::to_string(leaseCap->maxActive),
                                details.dump()};
                        }
                    }
                }
            }

            YAMS_TRY_UNWRAP(inserted,
                            insertOrLookupDocumentRow(db, info, hasPathIndexing_, hasExpiresAt_));
            const auto [docId, insertedNewDocument] = inserted;

            bool expiryModified = false;
            if (!insertedNewDocument && hasExpiresAt_) {
                YAMS_TRY_UNWRAP(expiryChanged, mergeExistingDocumentExpiresAt(db, docId, info));
                if (expiryChanged) {
                    expiryModified = true;
                }
            }

            bool docIsCanonical = insertedNewDocument;
            if (!insertedNewDocument) {
                YAMS_TRY_UNWRAP(
                    canonStmt,
                    db.prepareCached("SELECT file_path FROM documents WHERE id = ? LIMIT 1"));
                YAMS_TRY(canonStmt->reset());
                YAMS_TRY(canonStmt->clearBindings());
                YAMS_TRY(canonStmt->bind(1, docId));
                YAMS_TRY_UNWRAP(foundCanon, canonStmt->step());
                if (foundCanon && !canonStmt->isNull(0)) {
                    const auto existingPath = canonStmt->getString(0);
                    docIsCanonical = (existingPath == info.filePath ||
                                      computePathDerivedValues(existingPath).normalizedPath ==
                                          derived.normalizedPath);
                }
            }

            const bool isIdenticalHeadReadd = liveDocId.has_value() && *liveDocId == docId;
            std::vector<repository::MetadataWriteEntry> priorLatestUpdates;
            bool pathSeriesInitialized = false;

            if (initializePathSeriesInTransaction) {
                static constexpr const char* kMaxPriorVersionIndexedSql =
                    "WITH series_docs(doc_id) AS ("
                    "  SELECT id FROM documents WHERE file_path = ?"
                    "  UNION"
                    "  SELECT document_id FROM metadata WHERE key = 'series_key' AND value = ?"
                    ") "
                    "SELECT COALESCE(MAX(CAST(m.value AS INTEGER)), 0) "
                    "FROM series_docs "
                    "CROSS JOIN metadata m INDEXED BY idx_metadata_doc_key_value "
                    "  ON m.document_id = series_docs.doc_id "
                    " AND m.key = 'version' "
                    "WHERE series_docs.doc_id != ?";
                static constexpr const char* kMaxPriorVersionFallbackSql =
                    "WITH series_docs(doc_id) AS ("
                    "  SELECT id FROM documents WHERE file_path = ?"
                    "  UNION"
                    "  SELECT document_id FROM metadata WHERE key = 'series_key' AND value = ?"
                    ") "
                    "SELECT COALESCE(MAX(CAST(m.value AS INTEGER)), 0) "
                    "FROM series_docs "
                    "CROSS JOIN metadata m "
                    "  ON m.document_id = series_docs.doc_id "
                    " AND m.key = 'version' "
                    "WHERE series_docs.doc_id != ?";
                static constexpr const char* kPriorLatestIndexedSql =
                    "WITH series_docs(doc_id) AS ("
                    "  SELECT id FROM documents WHERE file_path = ?"
                    "  UNION"
                    "  SELECT document_id FROM metadata WHERE key = 'series_key' AND value = ?"
                    ") "
                    "SELECT m.document_id "
                    "FROM series_docs "
                    "CROSS JOIN metadata m INDEXED BY idx_metadata_doc_key_value "
                    "  ON m.document_id = series_docs.doc_id "
                    " AND m.key = 'is_latest' "
                    " AND m.value IN ('1', 'true') "
                    "WHERE series_docs.doc_id != ?";
                static constexpr const char* kPriorLatestFallbackSql =
                    "WITH series_docs(doc_id) AS ("
                    "  SELECT id FROM documents WHERE file_path = ?"
                    "  UNION"
                    "  SELECT document_id FROM metadata WHERE key = 'series_key' AND value = ?"
                    ") "
                    "SELECT m.document_id "
                    "FROM series_docs "
                    "CROSS JOIN metadata m "
                    "  ON m.document_id = series_docs.doc_id "
                    " AND m.key = 'is_latest' "
                    " AND m.value IN ('1', 'true') "
                    "WHERE series_docs.doc_id != ?";

                auto prepareSeriesQuery = [&](const char* indexedSql, const char* fallbackSql) {
                    auto stmt = db.prepareCached(indexedSql);
                    if (!stmt) {
                        stmt = db.prepareCached(fallbackSql);
                    }
                    return stmt;
                };

                auto collectPriorLatestUpdates = [&]() -> Result<void> {
                    YAMS_TRY_UNWRAP(priorStmt, prepareSeriesQuery(kPriorLatestIndexedSql,
                                                                  kPriorLatestFallbackSql));
                    YAMS_TRY(priorStmt->reset());
                    YAMS_TRY(priorStmt->clearBindings());
                    YAMS_TRY(priorStmt->bindAll(info.filePath, info.filePath, docId));
                    while (true) {
                        YAMS_TRY_UNWRAP(hasPrior, priorStmt->step());
                        if (!hasPrior) {
                            break;
                        }
                        priorLatestUpdates.emplace_back(priorStmt->getInt64(0), "is_latest",
                                                        MetadataValue(false));
                    }
                    return {};
                };

                if (docIsCanonical && !isIdenticalHeadReadd) {
                    int64_t maxPriorVersion = knownHead.exists ? knownHead.revision : int64_t{0};
                    {
                        YAMS_TRY_UNWRAP(maxVerStmt,
                                        prepareSeriesQuery(kMaxPriorVersionIndexedSql,
                                                           kMaxPriorVersionFallbackSql));
                        YAMS_TRY(maxVerStmt->reset());
                        YAMS_TRY(maxVerStmt->clearBindings());
                        YAMS_TRY(maxVerStmt->bindAll(info.filePath, info.filePath, docId));
                        YAMS_TRY_UNWRAP(hasMax, maxVerStmt->step());
                        if (hasMax && !maxVerStmt->isNull(0)) {
                            maxPriorVersion = std::max(maxPriorVersion, maxVerStmt->getInt64(0));
                        }
                    }

                    const int64_t newVersion = maxPriorVersion + 1;
                    if (knownHead.exists && knownHead.revision < maxPriorVersion) {
                        knownHead.revision = maxPriorVersion;
                    }

                    YAMS_TRY(collectPriorLatestUpdates());

                    metadataWrites.emplace_back(0, "version", MetadataValue(newVersion));
                    metadataWrites.emplace_back(0, "is_latest", MetadataValue(true));
                    metadataWrites.emplace_back(0, "series_key", MetadataValue(info.filePath));
                    pathSeriesInitialized = true;
                } else if (docIsCanonical && isIdenticalHeadReadd) {
                    pathSeriesInitialized = true;
                } else if (!docIsCanonical) {
                    // Alias write (overwrite or post-retirement re-creation): clear is_latest on
                    // any prior canonical row of this series, without touching the shared
                    // canonical row's own series metadata.
                    YAMS_TRY(collectPriorLatestUpdates());
                }
            }
            const auto dedupedMetadataWrites =
                repository::deduplicateMetadataWrites(metadataWrites);

            if (!priorLatestUpdates.empty()) {
                YAMS_TRY(repository::upsertMetadataWrites(db, priorLatestUpdates));
            }

            YAMS_TRY_UNWRAP(metadataTagDelta,
                            applyDocumentMetadataWrites(db, dedupedMetadataWrites, docId,
                                                        info.filePath, insertedNewDocument));
            const uint64_t metadataWriteCount =
                dedupedMetadataWrites.size() + priorLatestUpdates.size();

            if (initializePathSeriesInTransaction && insertedNewDocument && liveDocId.has_value() &&
                *liveDocId != docId) {
                YAMS_TRY_UNWRAP(relStmt,
                                db.prepareCached("INSERT OR IGNORE INTO document_relationships "
                                                 "(parent_id, child_id, relationship_type, "
                                                 "created_time) VALUES (?, ?, 'version_of', ?)"));
                YAMS_TRY(relStmt->reset());
                YAMS_TRY(relStmt->clearBindings());
                YAMS_TRY(relStmt->bindAll(*liveDocId, docId, nowEpoch));
                YAMS_TRY(relStmt->execute());
            }

            if (snapshot) {
                snapshot->ingestDocumentId = docId;
                YAMS_TRY(upsertTreeSnapshotRow(db, *snapshot));
                YAMS_TRY(recordDocumentSnapshotRow(db, docId, *snapshot, dedupedMetadataWrites));
            }

            if (updatePathTreeInTransaction) {
                YAMS_TRY(db.execute("SAVEPOINT yams_inline_path_tree"));
                auto pathTreeResult = upsertPathTreeForDocumentInTransaction(db, info, docId);
                if (pathTreeResult) {
                    YAMS_TRY(db.execute("RELEASE SAVEPOINT yams_inline_path_tree"));
                } else {
                    (void)db.execute("ROLLBACK TO SAVEPOINT yams_inline_path_tree");
                    (void)db.execute("RELEASE SAVEPOINT yams_inline_path_tree");
                    spdlog::debug("Failed to update path tree for {}: {}", info.filePath,
                                  pathTreeResult.error().message);
                }
            }

            if (hasDocumentPaths_) {
                YAMS_TRY(repository::upsertDocumentPathHeadInTransaction(
                    db, info, docId, &effectivePathTags, derived, &knownHead,
                    /*skipLegacyVersionLookup=*/!docIsCanonical, hasExpiresAt_));
            }

            YAMS_TRY(commitOrRollback(db));
            committed = true;

            return InsertDocumentWithMetadataResult{docId,
                                                    insertedNewDocument,
                                                    pathSeriesInitialized,
                                                    metadataTagDelta,
                                                    metadataWriteCount,
                                                    expiryModified};
        });

    if (!result) {
        return result.error();
    }

    const auto& update = result.value();
    if (update.insertedNewDocument) {
        cachedDocumentCount_.fetch_add(1, std::memory_order_relaxed);
        cachedTotalSizeBytes_.fetch_add(static_cast<uint64_t>(std::max<int64_t>(info.fileSize, 0)),
                                        std::memory_order_relaxed);
        applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_, cachedBinaryDocCount_,
                                 info.fileExtension, 1);
        cachedPathDepthSum_.fetch_add(static_cast<uint64_t>(std::max(info.pathDepth, 0)),
                                      std::memory_order_relaxed);
        updateCachedPathDepthMax(cachedPathDepthMax_,
                                 static_cast<uint64_t>(std::max(info.pathDepth, 0)));
        {
            std::lock_guard<std::mutex> lock(extensionStatsMutex_);
            updateExtensionCountMap(cachedExtensionCounts_, info.fileExtension, 1);
        }
        if (info.contentExtracted) {
            cachedExtractedCount_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (hasExpiresAt_) {
        noteDocumentExpiry(info.expiresAt);
    }
    if (update.metadataWriteCount > 0 || hasDocumentPaths_) {
        signalCorpusStatsStale();
        if (update.metadataTagDelta.tagCountDelta > 0) {
            cachedTagCount_.fetch_add(static_cast<uint64_t>(update.metadataTagDelta.tagCountDelta),
                                      std::memory_order_relaxed);
        }
        if (update.metadataTagDelta.docsWithTagsDelta > 0) {
            cachedDocsWithTags_.fetch_add(
                static_cast<uint64_t>(update.metadataTagDelta.docsWithTagsDelta),
                std::memory_order_relaxed);
        }
        bumpChangeSequence(std::max<uint64_t>(update.metadataWriteCount, 1));
    } else if (update.insertedNewDocument || update.expiryModified) {
        bumpChangeSequence(1);
    }
    invalidatePathCache(derived.normalizedPath);
    return update.docId;
}

Result<std::vector<DocumentInsertOutcome>>
MetadataRepository::batchInsertDocumentsWithMetadata(std::vector<BatchDocumentInsert>& items) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::batchInsertDocumentsWithMetadata");
    if (items.empty()) {
        return std::vector<DocumentInsertOutcome>{};
    }

    auto result = executeQuery<std::vector<InsertDocumentWithMetadataResult>>(
        [&](Database& db) -> Result<std::vector<InsertDocumentWithMetadataResult>> {
            const auto transactionStart = std::chrono::steady_clock::now();
            auto recordTransaction = scope_exit(
                [&] { recordMetadataInsertPhase("transaction_total", transactionStart); });
            const auto beginStart = std::chrono::steady_clock::now();
            YAMS_TRY(beginTransaction(db));
            recordMetadataInsertPhase("begin", beginStart);
            bool committed = false;
            auto rollback = scope_exit([&] {
                if (!committed) {
                    rollbackIgnoringErrors(db);
                }
            });

            std::vector<InsertDocumentWithMetadataResult> perDoc;
            perDoc.reserve(items.size());
            std::unordered_set<std::string> seenBatchPaths;
            seenBatchPaths.reserve(items.size());
            std::unordered_map<std::string, nlohmann::json> batchPathMeta;
            batchPathMeta.reserve(items.size());

            for (auto& item : items) {
                const auto itemDerived = computePathDerivedValues(item.info.filePath);
                std::vector<std::string> inheritedLockedKeys;
                nlohmann::json inheritedSeriesMeta = nlohmann::json::object();
                if (hasDocumentPaths_ && !itemDerived.normalizedPath.empty()) {
                    nlohmann::json prevJson;
                    if (auto batchIt = batchPathMeta.find(itemDerived.normalizedPath);
                        batchIt != batchPathMeta.end()) {
                        prevJson = batchIt->second;
                    } else {
                        const auto nowEpoch =
                            std::chrono::duration_cast<std::chrono::seconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
                        const char* headProtSql =
                            hasExpiresAt_ ? "SELECT h.deleted, h.metadata_json, d.expires_at "
                                            "FROM document_path_heads h "
                                            "LEFT JOIN main.documents d ON d.id = h.document_id "
                                            "WHERE h.file_path = ? LIMIT 1"
                                          : "SELECT h.deleted, h.metadata_json, NULL "
                                            "FROM document_path_heads h WHERE h.file_path = ? "
                                            "LIMIT 1";
                        YAMS_TRY_UNWRAP(protStmt, db.prepareCached(headProtSql));
                        YAMS_TRY(protStmt->reset());
                        YAMS_TRY(protStmt->clearBindings());
                        YAMS_TRY(protStmt->bind(1, itemDerived.normalizedPath));
                        YAMS_TRY_UNWRAP(hasHead, protStmt->step());
                        if (hasHead && protStmt->getInt(0) == 0) {
                            const bool expired = hasExpiresAt_ && !protStmt->isNull(2) &&
                                                 protStmt->getInt64(2) <= nowEpoch;
                            if (!expired && !protStmt->isNull(1)) {
                                prevJson =
                                    nlohmann::json::parse(protStmt->getString(1), nullptr, false);
                            }
                        }
                    }
                    if (prevJson.is_object()) {
                        inheritedSeriesMeta = prevJson;
                        auto immIt = prevJson.find(std::string(kImmutableMetadataKey));
                        if (immIt != prevJson.end() && immIt->is_string() &&
                            immIt->get<std::string>() == "1") {
                            return Error{ErrorCode::PermissionDenied,
                                         "Path '" + itemDerived.normalizedPath +
                                             "' is immutable and cannot be overwritten while "
                                             "active"};
                        }
                        auto lockIt = prevJson.find(std::string(kLockedKeysMetadataKey));
                        if (lockIt != prevJson.end() && lockIt->is_string()) {
                            const auto existingLocked =
                                parseLockedMetadataKeys(lockIt->get<std::string>());
                            for (const auto& lockedKey : existingLocked) {
                                std::optional<std::string> incomingVal;
                                for (const auto& [k, v] : item.tags) {
                                    if (k == lockedKey) {
                                        incomingVal = v.asString();
                                    }
                                }
                                auto prevValIt = prevJson.find(lockedKey);
                                if (prevValIt == prevJson.end() || !prevValIt->is_string()) {
                                    if (incomingVal.has_value()) {
                                        return Error{ErrorCode::PermissionDenied,
                                                     "Locked metadata key '" + lockedKey +
                                                         "' cannot be added when overwriting '" +
                                                         itemDerived.normalizedPath + "'"};
                                    }
                                    continue;
                                }
                                const std::string prevVal = prevValIt->get<std::string>();
                                if (!incomingVal.has_value() || *incomingVal != prevVal) {
                                    return Error{ErrorCode::PermissionDenied,
                                                 "Locked metadata key '" + lockedKey +
                                                     "' cannot be modified or omitted when "
                                                     "overwriting '" +
                                                     itemDerived.normalizedPath + "'"};
                                }
                            }
                            inheritedLockedKeys = existingLocked;
                        }
                    }
                }

                std::vector<repository::MetadataWriteEntry> metadataWrites;
                metadataWrites.reserve(item.tags.size() + inheritedSeriesMeta.size() + 4);
                if (inheritedSeriesMeta.is_object() && !inheritedSeriesMeta.empty()) {
                    std::unordered_set<std::string> incomingKeys;
                    incomingKeys.reserve(item.tags.size());
                    for (const auto& [k, _] : item.tags) {
                        incomingKeys.insert(k);
                    }
                    for (const auto& [key, val] : inheritedSeriesMeta.items()) {
                        if (!val.is_string() || isNonInheritableSeriesMetadataKey(key) ||
                            incomingKeys.contains(key)) {
                            continue;
                        }
                        metadataWrites.emplace_back(0, key, MetadataValue(val.get<std::string>()));
                    }
                }
                for (const auto& [key, value] : item.tags) {
                    metadataWrites.emplace_back(0, key, value);
                }
                if (!inheritedLockedKeys.empty()) {
                    std::vector<std::string> mergedLocked = std::move(inheritedLockedKeys);
                    for (const auto& [k, v] : item.tags) {
                        if (k == kLockedKeysMetadataKey) {
                            auto extra = parseLockedMetadataKeys(v.asString());
                            mergedLocked.insert(mergedLocked.end(), extra.begin(), extra.end());
                        }
                    }
                    const std::string encodedLocked =
                        encodeLockedMetadataKeys(std::move(mergedLocked));
                    metadataWrites.emplace_back(0, std::string(kLockedKeysMetadataKey),
                                                MetadataValue(encodedLocked));
                }
                if (hasDocumentPaths_ && !itemDerived.normalizedPath.empty()) {
                    nlohmann::json effectiveMeta = nlohmann::json::object();
                    for (const auto& entry : metadataWrites) {
                        effectiveMeta[std::get<1>(entry)] = std::get<2>(entry).asString();
                    }
                    batchPathMeta[itemDerived.normalizedPath] = std::move(effectiveMeta);
                }

                YAMS_TRY_UNWRAP(inserted, insertOrLookupDocumentRow(db, item.info, hasPathIndexing_,
                                                                    hasExpiresAt_));
                const auto [docId, insertedNewDocument] = inserted;

                bool expiryModified = false;
                if (!insertedNewDocument && hasExpiresAt_) {
                    YAMS_TRY_UNWRAP(expiryChanged,
                                    mergeExistingDocumentExpiresAt(db, docId, item.info));
                    if (expiryChanged) {
                        expiryModified = true;
                    }
                }

                const bool seenEarlierInBatch =
                    !seenBatchPaths.insert(itemDerived.normalizedPath).second;

                bool pathSeriesInitialized = false;
                int64_t initialSeriesVersion = 1;
                if (insertedNewDocument && item.initializePathSeriesInTransaction) {
                    bool hasPriorPath = seenEarlierInBatch;
                    if (!hasPriorPath) {
                        YAMS_TRY_UNWRAP(hasOther,
                                        hasOtherDocumentAtPath(db, item.info.filePath, docId));
                        hasPriorPath = hasOther;
                    }
                    if (!hasPriorPath && hasDocumentPaths_) {
                        YAMS_TRY_UNWRAP(headRevStmt,
                                        db.prepareCached("SELECT revision FROM document_path_heads "
                                                         "WHERE file_path = ? LIMIT 1"));
                        YAMS_TRY(headRevStmt->reset());
                        YAMS_TRY(headRevStmt->clearBindings());
                        YAMS_TRY(headRevStmt->bind(1, itemDerived.normalizedPath));
                        YAMS_TRY_UNWRAP(hasHeadRow, headRevStmt->step());
                        if (hasHeadRow && !headRevStmt->isNull(0)) {
                            initialSeriesVersion =
                                std::max<int64_t>(1, headRevStmt->getInt64(0)) + 1;
                        }
                    }
                    pathSeriesInitialized = !hasPriorPath;
                }
                if (pathSeriesInitialized) {
                    metadataWrites.emplace_back(0, "version", MetadataValue(initialSeriesVersion));
                    metadataWrites.emplace_back(0, "is_latest", MetadataValue(true));
                    metadataWrites.emplace_back(0, "series_key", MetadataValue(item.info.filePath));
                }
                const auto dedupedMetadataWrites =
                    repository::deduplicateMetadataWrites(metadataWrites);

                YAMS_TRY_UNWRAP(metadataTagDelta, applyDocumentMetadataWrites(
                                                      db, dedupedMetadataWrites, docId,
                                                      item.info.filePath, insertedNewDocument));
                const uint64_t metadataWriteCount = dedupedMetadataWrites.size();

                if (item.snapshot.has_value()) {
                    item.snapshot->ingestDocumentId = docId;
                    YAMS_TRY(upsertTreeSnapshotRow(db, *item.snapshot));
                    YAMS_TRY(recordDocumentSnapshotRow(db, docId, *item.snapshot,
                                                       dedupedMetadataWrites));
                }

                bool pathHeadRecorded = false;
                if (item.recordPathHeadInTransaction && hasDocumentPaths_ &&
                    !itemDerived.normalizedPath.empty()) {
                    std::vector<std::pair<std::string, MetadataValue>> headTags;
                    headTags.reserve(dedupedMetadataWrites.size());
                    for (const auto& entry : dedupedMetadataWrites) {
                        headTags.emplace_back(std::get<1>(entry), std::get<2>(entry));
                    }
                    YAMS_TRY(repository::upsertDocumentPathHeadInTransaction(
                        db, item.info, docId, &headTags, itemDerived, /*knownHead=*/nullptr,
                        /*skipLegacyVersionLookup=*/pathSeriesInitialized, hasExpiresAt_));
                    pathHeadRecorded = true;
                }

                if (item.updatePathTreeInTransaction) {
                    YAMS_TRY(db.execute("SAVEPOINT yams_inline_path_tree"));
                    auto pathTreeResult =
                        upsertPathTreeForDocumentInTransaction(db, item.info, docId);
                    if (pathTreeResult) {
                        YAMS_TRY(db.execute("RELEASE SAVEPOINT yams_inline_path_tree"));
                    } else {
                        (void)db.execute("ROLLBACK TO SAVEPOINT yams_inline_path_tree");
                        (void)db.execute("RELEASE SAVEPOINT yams_inline_path_tree");
                        spdlog::debug("Failed to update path tree for {}: {}", item.info.filePath,
                                      pathTreeResult.error().message);
                    }
                }

                perDoc.push_back(InsertDocumentWithMetadataResult{
                    docId, insertedNewDocument, pathSeriesInitialized, metadataTagDelta,
                    metadataWriteCount, expiryModified, pathHeadRecorded});
            }

            const auto commitStart = std::chrono::steady_clock::now();
            YAMS_TRY(commitOrRollback(db));
            recordMetadataInsertPhase("commit", commitStart);
            committed = true;
            return perDoc;
        });

    if (!result) {
        return result.error();
    }

    const auto& perDoc = result.value();
    std::vector<DocumentInsertOutcome> outcomes;
    outcomes.reserve(perDoc.size());
    for (std::size_t i = 0; i < perDoc.size(); ++i) {
        const auto& update = perDoc[i];
        const auto& info = items[i].info;
        outcomes.push_back({.documentId = update.docId,
                            .insertedNewDocument = update.insertedNewDocument,
                            .pathSeriesInitialized = update.pathSeriesInitialized,
                            .pathHeadRecorded = update.pathHeadRecorded});
        if (update.insertedNewDocument) {
            cachedDocumentCount_.fetch_add(1, std::memory_order_relaxed);
            cachedTotalSizeBytes_.fetch_add(
                static_cast<uint64_t>(std::max<int64_t>(info.fileSize, 0)),
                std::memory_order_relaxed);
            applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_,
                                     cachedBinaryDocCount_, info.fileExtension, 1);
            cachedPathDepthSum_.fetch_add(static_cast<uint64_t>(std::max(info.pathDepth, 0)),
                                          std::memory_order_relaxed);
            updateCachedPathDepthMax(cachedPathDepthMax_,
                                     static_cast<uint64_t>(std::max(info.pathDepth, 0)));
            {
                std::lock_guard<std::mutex> lock(extensionStatsMutex_);
                updateExtensionCountMap(cachedExtensionCounts_, info.fileExtension, 1);
            }
            if (info.contentExtracted) {
                cachedExtractedCount_.fetch_add(1, std::memory_order_relaxed);
            }
        }
        if (hasExpiresAt_) {
            noteDocumentExpiry(info.expiresAt);
        }
        if (update.metadataWriteCount > 0) {
            signalCorpusStatsStale();
            if (update.metadataTagDelta.tagCountDelta > 0) {
                cachedTagCount_.fetch_add(
                    static_cast<uint64_t>(update.metadataTagDelta.tagCountDelta),
                    std::memory_order_relaxed);
            }
            if (update.metadataTagDelta.docsWithTagsDelta > 0) {
                cachedDocsWithTags_.fetch_add(
                    static_cast<uint64_t>(update.metadataTagDelta.docsWithTagsDelta),
                    std::memory_order_relaxed);
            }
            bumpChangeSequence(update.metadataWriteCount);
        } else if (update.insertedNewDocument || update.expiryModified) {
            bumpChangeSequence(1);
        }
    }
    return outcomes;
}

Result<std::optional<DocumentInfo>> MetadataRepository::getDocument(int64_t id) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getDocument");
    return executeReadQuery<std::optional<DocumentInfo>>(
        [&](Database& db) -> Result<std::optional<DocumentInfo>> {
            return getDocumentByCondition(db, "id = ?",
                                          [&](Statement& stmt) { return stmt.bind(1, id); });
        });
}

// Internal helper that uses an existing connection to avoid nested connection acquisition deadlock
Result<std::optional<DocumentInfo>> MetadataRepository::getDocumentInternal(Database& db,
                                                                            int64_t id) {
    return getDocumentByCondition(db, "id = ?", [&](Statement& stmt) { return stmt.bind(1, id); });
}

// Internal helper that uses an existing connection to avoid nested connection acquisition deadlock
Result<std::unordered_map<std::string, MetadataValue>>
MetadataRepository::getAllMetadataInternal(Database& db, int64_t documentId) {
    using yams::metadata::sql::QuerySpec;
    QuerySpec spec{};
    spec.table = "metadata";
    spec.columns = {"key", "value", "value_type"};
    spec.conditions = {"document_id = ?"};

    YAMS_TRY_UNWRAP(stmt, db.prepare(yams::metadata::sql::buildSelect(spec)));
    YAMS_TRY(stmt.bind(1, documentId));

    std::unordered_map<std::string, MetadataValue> result;
    while (true) {
        YAMS_TRY_UNWRAP(hasRow, stmt.step());
        if (!hasRow)
            break;

        std::string key = stmt.getString(0);
        MetadataValue value;
        value.value = stmt.getString(1);
        value.type = MetadataValueTypeUtils::fromString(stmt.getString(2));
        result[key] = value;
    }

    return result;
}

Result<std::optional<DocumentInfo>> MetadataRepository::getDocumentByHash(const std::string& hash) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getDocumentByHash");
    return executeReadQuery<std::optional<DocumentInfo>>(
        [&](Database& db) -> Result<std::optional<DocumentInfo>> {
            return getDocumentByCondition(db, "sha256_hash = ?",
                                          [&](Statement& stmt) { return stmt.bind(1, hash); });
        });
}

// Sync winner replacement owns one SQLite transaction for row and metadata state.
// Do not update local derivation status: copying a pre-transaction snapshot here
// could overwrite an extraction/repair completion racing the remote apply.
Result<void> MetadataRepository::replaceDocumentAndMetadata(
    const DocumentInfo& info, const std::vector<std::pair<std::string, MetadataValue>>& metadata) {
    std::string priorFilePath;
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        YAMS_TRY_UNWRAP(priorStmt, db.prepare("SELECT file_path FROM documents WHERE id = ?"));
        YAMS_TRY(priorStmt.bind(1, info.id));
        YAMS_TRY_UNWRAP(hasPrior, priorStmt.step());
        if (!hasPrior) {
            return Error{ErrorCode::NotFound, "sync-selected document no longer exists"};
        }
        priorFilePath = priorStmt.getString(0);

        YAMS_TRY_UNWRAP(updateStmt, db.prepare(R"(
            UPDATE documents SET
                file_path = ?, file_name = ?, file_extension = ?,
                file_size = ?, sha256_hash = ?, mime_type = ?,
                created_time = ?, modified_time = ?, indexed_time = ?,
                path_prefix = ?, reverse_path = ?,
                path_hash = ?, parent_hash = ?, path_depth = ?
            WHERE id = ?
        )"));
        YAMS_TRY(updateStmt.bindAll(
            info.filePath, info.fileName, info.fileExtension, info.fileSize, info.sha256Hash,
            info.mimeType, info.createdTime, info.modifiedTime, info.indexedTime, info.pathPrefix,
            info.reversePath, info.pathHash, info.parentHash, info.pathDepth, info.id));
        YAMS_TRY(updateStmt.execute());

        YAMS_TRY_UNWRAP(deleteStmt, db.prepare("DELETE FROM metadata WHERE document_id = ? "
                                               "AND key != 'yams:kg_enrichment'"));
        YAMS_TRY(deleteStmt.bind(1, info.id));
        YAMS_TRY(deleteStmt.execute());

        YAMS_TRY_UNWRAP(insertStmt, db.prepare("INSERT INTO metadata "
                                               "(document_id, key, value, value_type) "
                                               "VALUES (?, ?, ?, ?)"));
        for (const auto& [key, value] : metadata) {
            if (key == "yams:kg_enrichment")
                continue;
            YAMS_TRY(insertStmt.reset());
            YAMS_TRY(insertStmt.clearBindings());
            YAMS_TRY(insertStmt.bindAll(info.id, key, value.value,
                                        MetadataValueTypeUtils::toString(value.type)));
            YAMS_TRY(insertStmt.execute());
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return {};
    });
    if (!result) {
        return result.error();
    }

    invalidatePathCache({priorFilePath, info.filePath});
    signalCorpusStatsStale();
    bumpChangeSequence(1);
    return {};
}

Result<void> MetadataRepository::updateDocument(const DocumentInfo& info) {
    const auto cachedPathDepthMaxBeforeMutation =
        cachedPathDepthMax_.load(std::memory_order_relaxed);
    bool shouldRefreshPathDepthMax = false;
    uint64_t recomputedPathDepthMax = 0;
    std::string priorFilePath;
    std::string priorNormalizedPath;
    std::string nextNormalizedPath;
    bool updated = false;

    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        shouldRefreshPathDepthMax = false;
        recomputedPathDepthMax = 0;
        priorFilePath.clear();
        priorNormalizedPath.clear();
        nextNormalizedPath.clear();
        updated = false;

        int64_t priorFileSize = info.fileSize;
        std::string priorExtension = info.fileExtension;
        int priorPathDepth = info.pathDepth;
        bool priorContentExtracted = info.contentExtracted;
        int effectivePathDepth = info.pathDepth;

        // Keep retry ownership at executeQueryOnPool and reserve the write lock up front so
        // the SELECT -> UPDATE sequence cannot fail on a WAL read-to-write lock upgrade.
        YAMS_TRY(beginTransaction(db));
        repository::ScopedRollbackGuard rollbackGuard(db);

        bool hasPrior = false;
        {
            YAMS_TRY_UNWRAP(
                priorStmt,
                db.prepareCached(
                    "SELECT file_size, file_extension, path_depth, content_extracted, file_path "
                    "FROM documents WHERE id = ?"));
            YAMS_TRY(priorStmt->bind(1, info.id));
            YAMS_TRY_UNWRAP(stepped, priorStmt->step());
            hasPrior = stepped;
            if (hasPrior) {
                priorFileSize = priorStmt->getInt64(0);
                priorExtension = priorStmt->getString(1);
                priorPathDepth = priorStmt->getInt(2);
                priorContentExtracted = priorStmt->getInt(3) != 0;
                priorFilePath = priorStmt->getString(4);
            }
        }

        if (!hasPrior) {
            YAMS_TRY(commitOrRollback(db));
            rollbackGuard.dismiss();
            return Result<void>();
        }

        const auto priorDerived = computePathDerivedValues(priorFilePath);
        const auto nextDerived = computePathDerivedValues(info.filePath);
        priorNormalizedPath = priorDerived.normalizedPath;
        nextNormalizedPath = nextDerived.normalizedPath;
        const bool isUriPath = info.filePath.find("://") != std::string::npos;
        const bool normalizeFilePath =
            !isUriPath && !nextDerived.normalizedPath.empty() && info.filePath != priorFilePath;
        const std::string& effectiveFilePath =
            normalizeFilePath ? nextDerived.normalizedPath : info.filePath;
        const bool pathRenamed = !priorDerived.normalizedPath.empty() &&
                                 priorDerived.normalizedPath != nextDerived.normalizedPath;
        const bool pathNormalizedChanged = effectiveFilePath != info.filePath;
        const bool recomputeDerived =
            pathNormalizedChanged ||
            (pathRenamed && (info.pathHash.empty() || info.pathHash == priorDerived.pathHash));

        const std::string& effectivePathPrefix =
            recomputeDerived ? nextDerived.pathPrefix : info.pathPrefix;
        const std::string& effectiveReversePath =
            recomputeDerived ? nextDerived.reversePath : info.reversePath;
        const std::string& effectivePathHash =
            recomputeDerived ? nextDerived.pathHash : info.pathHash;
        const std::string& effectiveParentHash =
            recomputeDerived ? nextDerived.parentHash : info.parentHash;
        effectivePathDepth = recomputeDerived ? nextDerived.pathDepth : info.pathDepth;

        {
            // Use prepareCached for better performance on repeated updates
            YAMS_TRY_UNWRAP(cachedStmt, db.prepareCached(R"(
                UPDATE documents SET
                    file_path = ?, file_name = ?, file_extension = ?,
                    file_size = ?, sha256_hash = ?, mime_type = ?,
                    created_time = ?, modified_time = ?, indexed_time = ?,
                    content_extracted = ?, extraction_status = ?,
                    extraction_error = ?, repair_status = ?, repair_attempted_at = ?,
                    repair_attempts = ?, path_prefix = ?, reverse_path = ?,
                    path_hash = ?, parent_hash = ?, path_depth = ?
                WHERE id = ?
            )"));

            YAMS_TRY(cachedStmt->bindAll(
                effectiveFilePath, info.fileName, info.fileExtension, info.fileSize,
                info.sha256Hash, info.mimeType, info.createdTime, info.modifiedTime,
                info.indexedTime, info.contentExtracted ? 1 : 0,
                ExtractionStatusUtils::toString(info.extractionStatus), info.extractionError,
                RepairStatusUtils::toString(info.repairStatus), info.repairAttemptedAt,
                info.repairAttempts, effectivePathPrefix, effectiveReversePath, effectivePathHash,
                effectiveParentHash, effectivePathDepth, info.id));

            YAMS_TRY(cachedStmt->execute());
            updated = db.changes() > 0;
        }

        if (updated && hasDocumentPaths_) {
            std::string nextFileName = info.fileName;
            if (nextFileName.empty() && !nextDerived.normalizedPath.empty()) {
                const auto slash = nextDerived.normalizedPath.rfind('/');
                nextFileName = slash == std::string::npos
                                   ? nextDerived.normalizedPath
                                   : nextDerived.normalizedPath.substr(slash + 1);
            }

            if (!pathRenamed) {
                if (!priorDerived.normalizedPath.empty()) {
                    YAMS_TRY_UNWRAP(headStmt, db.prepareCached(R"(
                        UPDATE document_path_heads SET
                            file_name = ?, file_extension = ?, path_prefix = ?, reverse_path = ?,
                            path_hash = ?, parent_hash = ?, path_depth = ?,
                            indexed_time = ?, modified_time = ?
                        WHERE document_id = ? AND file_path = ? AND deleted = 0
                    )"));
                    YAMS_TRY(headStmt->bindAll(
                        nextFileName, info.fileExtension, nextDerived.pathPrefix,
                        nextDerived.reversePath, nextDerived.pathHash, nextDerived.parentHash,
                        nextDerived.pathDepth, info.indexedTime, info.modifiedTime, info.id,
                        priorDerived.normalizedPath));
                    YAMS_TRY(headStmt->execute());
                }
            } else {
                bool sourceRowExists = false;
                bool hasActiveHead = false;
                std::string metadataJson;
                {
                    YAMS_TRY_UNWRAP(
                        selectHead,
                        db.prepareCached("SELECT document_id, deleted, metadata_json "
                                         "FROM document_path_heads WHERE file_path = ?"));
                    YAMS_TRY(selectHead->bind(1, priorDerived.normalizedPath));
                    YAMS_TRY_UNWRAP(stepped, selectHead->step());
                    sourceRowExists = stepped;
                    if (sourceRowExists) {
                        const int64_t sourceDocId = selectHead->getInt64(0);
                        const bool sourceDeleted = selectHead->getInt(1) != 0;
                        if (sourceDocId == info.id && !sourceDeleted) {
                            hasActiveHead = true;
                            metadataJson = selectHead->getString(2);
                        }
                    }
                }

                if (hasActiveHead) {
                    // Tombstone rather than hard-delete so superseded historical rows at the old
                    // path cannot be resurrected by documentPathQueryCte branch2 and revision
                    // numbers remain monotonic if the old path is later recreated.
                    YAMS_TRY_UNWRAP(retireOldHead,
                                    db.prepareCached(
                                        "UPDATE document_path_heads SET deleted = 1 "
                                        "WHERE document_id = ? AND file_path = ? AND deleted = 0"));
                    YAMS_TRY(retireOldHead->bindAll(info.id, priorDerived.normalizedPath));
                    YAMS_TRY(retireOldHead->execute());
                } else if (!sourceRowExists) {
                    // Legacy row without a source head: insert a tombstone at the old path
                    // (without disturbing any other document's active head) so older legacy
                    // versions at that path cannot resurface via documentPathQueryCte branch2.
                    const auto slash = priorDerived.normalizedPath.rfind('/');
                    const std::string priorFileName =
                        slash == std::string::npos ? priorDerived.normalizedPath
                                                   : priorDerived.normalizedPath.substr(slash + 1);
                    YAMS_TRY_UNWRAP(insertOldTombstone, db.prepareCached(R"(
                        INSERT OR IGNORE INTO document_path_heads
                            (file_path, document_id, file_name, file_extension, path_prefix,
                             reverse_path, path_hash, parent_hash, path_depth, revision,
                             indexed_time, modified_time, metadata_json, deleted)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, '{}', 1)
                    )"));
                    YAMS_TRY(insertOldTombstone->bindAll(
                        priorDerived.normalizedPath, info.id, priorFileName, priorExtension,
                        priorDerived.pathPrefix, priorDerived.reversePath, priorDerived.pathHash,
                        priorDerived.parentHash, priorDerived.pathDepth, info.indexedTime,
                        info.modifiedTime));
                    YAMS_TRY(insertOldTombstone->execute());
                }

                if (!nextDerived.normalizedPath.empty()) {
                    bool targetFound = false;
                    int64_t targetDocId = 0;
                    int64_t targetRevision = 0;
                    bool targetDeleted = false;
                    {
                        YAMS_TRY_UNWRAP(
                            targetStmt,
                            db.prepareCached("SELECT document_id, revision, deleted "
                                             "FROM document_path_heads WHERE file_path = ?"));
                        YAMS_TRY(targetStmt->bind(1, nextDerived.normalizedPath));
                        YAMS_TRY_UNWRAP(stepped, targetStmt->step());
                        targetFound = stepped;
                        if (targetFound) {
                            targetDocId = targetStmt->getInt64(0);
                            targetRevision = targetStmt->getInt64(1);
                            targetDeleted = targetStmt->getInt(2) != 0;
                        }
                    }

                    const int64_t nextRevision =
                        targetFound
                            ? ((targetDocId != info.id || targetDeleted) ? (targetRevision + 1)
                                                                         : targetRevision)
                            : int64_t{1};

                    nlohmann::json parsed;
                    if (hasActiveHead) {
                        parsed = nlohmann::json::parse(metadataJson, nullptr, false);
                        if (!parsed.is_object()) {
                            parsed = nlohmann::json::object();
                        }
                    } else {
                        parsed = nlohmann::json::object();
                        YAMS_TRY_UNWRAP(
                            metaStmt, db.prepareCached(
                                          "SELECT key, value FROM metadata WHERE document_id = ?"));
                        YAMS_TRY(metaStmt->bind(1, info.id));
                        while (true) {
                            YAMS_TRY_UNWRAP(hasMetaRow, metaStmt->step());
                            if (!hasMetaRow) {
                                break;
                            }
                            parsed[metaStmt->getString(0)] = metaStmt->getString(1);
                        }
                    }
                    parsed["series_key"] = nextDerived.normalizedPath;
                    parsed["version"] = std::to_string(nextRevision);
                    parsed["is_latest"] = "1";
                    metadataJson = parsed.dump();

                    {
                        YAMS_TRY_UNWRAP(upsertNewHead, db.prepareCached(R"(
                            INSERT INTO document_path_heads
                                (file_path, document_id, file_name, file_extension, path_prefix,
                                 reverse_path, path_hash, parent_hash, path_depth, revision,
                                 indexed_time, modified_time, metadata_json, deleted)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                            ON CONFLICT(file_path) DO UPDATE SET
                                document_id = excluded.document_id,
                                file_name = excluded.file_name,
                                file_extension = excluded.file_extension,
                                path_prefix = excluded.path_prefix,
                                reverse_path = excluded.reverse_path,
                                path_hash = excluded.path_hash,
                                parent_hash = excluded.parent_hash,
                                path_depth = excluded.path_depth,
                                revision = excluded.revision,
                                indexed_time = excluded.indexed_time,
                                modified_time = excluded.modified_time,
                                metadata_json = excluded.metadata_json,
                                deleted = 0
                        )"));
                        YAMS_TRY(upsertNewHead->bindAll(
                            nextDerived.normalizedPath, info.id, nextFileName, info.fileExtension,
                            nextDerived.pathPrefix, nextDerived.reversePath, nextDerived.pathHash,
                            nextDerived.parentHash, nextDerived.pathDepth, nextRevision,
                            info.indexedTime, info.modifiedTime, metadataJson));
                        YAMS_TRY(upsertNewHead->execute());
                    }
                }
            }
        }

        if (updated) {
            const auto priorDepth = static_cast<uint64_t>(std::max(priorPathDepth, 0));
            const auto nextDepth = static_cast<uint64_t>(std::max(effectivePathDepth, 0));
            if (priorDepth == cachedPathDepthMaxBeforeMutation && nextDepth < priorDepth) {
                YAMS_TRY_UNWRAP(recomputedMax, queryCurrentPathDepthMaxInDb(db));
                recomputedPathDepthMax = recomputedMax;
                shouldRefreshPathDepthMax = true;
            }
        }

        YAMS_TRY(commitOrRollback(db));
        rollbackGuard.dismiss();

        if (updated) {
            const auto nextSize = static_cast<uint64_t>(std::max<int64_t>(info.fileSize, 0));
            const auto prevSize = static_cast<uint64_t>(std::max<int64_t>(priorFileSize, 0));
            if (nextSize >= prevSize) {
                cachedTotalSizeBytes_.fetch_add(nextSize - prevSize, std::memory_order_relaxed);
            } else {
                saturatingSubBytes(cachedTotalSizeBytes_, prevSize - nextSize);
            }
            applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_,
                                     cachedBinaryDocCount_, priorExtension, -1);
            applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_,
                                     cachedBinaryDocCount_, info.fileExtension, 1);
            const auto priorDepth = static_cast<uint64_t>(std::max(priorPathDepth, 0));
            const auto nextDepth = static_cast<uint64_t>(std::max(effectivePathDepth, 0));
            saturatingSubBytes(cachedPathDepthSum_, priorDepth);
            cachedPathDepthSum_.fetch_add(nextDepth, std::memory_order_relaxed);
            updateCachedPathDepthMax(cachedPathDepthMax_, nextDepth);
            {
                std::lock_guard<std::mutex> lock(extensionStatsMutex_);
                updateExtensionCountMap(cachedExtensionCounts_, priorExtension, -1);
                updateExtensionCountMap(cachedExtensionCounts_, info.fileExtension, 1);
            }
            if (info.contentExtracted && !priorContentExtracted) {
                cachedExtractedCount_.fetch_add(1, std::memory_order_relaxed);
            } else if (!info.contentExtracted && priorContentExtracted) {
                core::saturating_sub(cachedExtractedCount_, uint64_t{1});
            }

            YAMS_DCHECK(cachedExtractedCount_.load() <= cachedDocumentCount_.load(),
                        "metadata: extracted count must not exceed total document count after "
                        "update");
            if (shouldRefreshPathDepthMax) {
                reconcileCachedPathDepthMax(cachedPathDepthMax_, cachedPathDepthMaxBeforeMutation,
                                            recomputedPathDepthMax);
            }
            signalCorpusStatsStale();
        }
        return Result<void>();
    });
    if (result && updated) {
        bumpChangeSequence(1);
        std::vector<std::string> stale;
        auto addStale = [&](const std::string& p) {
            if (!p.empty() && std::find(stale.begin(), stale.end(), p) == stale.end()) {
                stale.push_back(p);
            }
        };
        addStale(priorFilePath);
        addStale(priorNormalizedPath);
        addStale(info.filePath);
        addStale(nextNormalizedPath);
        invalidatePathCache(stale);
        invalidateQueryCache();
    }
    return result;
}

namespace {

constexpr const char* kSelectDocumentDeleteCountersSql = R"(
    SELECT d.content_extracted,
           d.file_size,
           d.file_extension,
           d.path_depth,
           CASE WHEN EXISTS(
               SELECT 1 FROM documents_fts WHERE rowid = d.id
           ) THEN 1 ELSE 0 END,
           COALESCE(des.has_embedding, 0),
           d.file_path
    FROM documents d
    LEFT JOIN document_embeddings_status des ON des.document_id = d.id
    WHERE d.id = ?
)";

Result<MetadataRepository::ExternalDocumentDeleteSnapshot>
readDocumentDeleteSnapshotInDb(Database& db, int64_t id, uint64_t cachedPathDepthMaxBefore) {
    MetadataRepository::ExternalDocumentDeleteSnapshot snap;
    snap.documentId = id;
    snap.cachedPathDepthMaxBefore = cachedPathDepthMaxBefore;

    YAMS_TRY_UNWRAP(metadataTagDelta, calculateDocumentDeleteTagDelta(db, id));
    snap.tagCountDelta = metadataTagDelta.tagCountDelta;
    snap.docsWithTagsDelta = metadataTagDelta.docsWithTagsDelta;

    auto checkStmt = db.prepareCached(kSelectDocumentDeleteCountersSql);
    if (!checkStmt) {
        return checkStmt.error();
    }
    auto& stmt = *checkStmt.value();
    YAMS_TRY(stmt.bind(1, id));
    YAMS_TRY_UNWRAP(hasRow, stmt.step());
    if (hasRow) {
        snap.found = true;
        snap.wasExtracted = stmt.getInt(0) != 0;
        snap.fileSize = static_cast<uint64_t>(std::max<int64_t>(stmt.getInt64(1), 0));
        snap.fileExtension = stmt.getString(2);
        snap.pathDepth = static_cast<uint64_t>(std::max(stmt.getInt(3), 0));
        snap.wasIndexed = stmt.getInt(4) != 0;
        snap.wasEmbedded = stmt.getInt(5) != 0;
        snap.filePath = stmt.getString(6);
    }
    return snap;
}

} // namespace

MetadataRepository::ExternalDocumentDeleteSnapshot
MetadataRepository::snapshotDocumentForExternalDelete(int64_t id) {
    const auto cachedPathDepthMaxBefore = cachedPathDepthMax_.load(std::memory_order_relaxed);
    auto snapResult = executeReadQuery<ExternalDocumentDeleteSnapshot>(
        [&](Database& db) -> Result<ExternalDocumentDeleteSnapshot> {
            return readDocumentDeleteSnapshotInDb(db, id, cachedPathDepthMaxBefore);
        });
    if (!snapResult) {
        spdlog::warn("Failed to snapshot document {} before external delete: {}", id,
                     snapResult.error().message);
        ExternalDocumentDeleteSnapshot empty;
        empty.documentId = id;
        empty.cachedPathDepthMaxBefore = cachedPathDepthMaxBefore;
        return empty;
    }
    return std::move(snapResult).value();
}

void MetadataRepository::notifyDocumentDeleted(const ExternalDocumentDeleteSnapshot& snapshot,
                                               const std::string& fallbackFilePath) {
    if (snapshot.found) {
        core::saturating_sub(cachedDocumentCount_, uint64_t{1});
        saturatingSubBytes(cachedTotalSizeBytes_, snapshot.fileSize);
        applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_, cachedBinaryDocCount_,
                                 snapshot.fileExtension, -1);
        saturatingSubBytes(cachedPathDepthSum_, snapshot.pathDepth);
        if (snapshot.pathDepth == snapshot.cachedPathDepthMaxBefore) {
            auto maxResult = executeReadQuery<uint64_t>(
                [&](Database& db) -> Result<uint64_t> { return queryCurrentPathDepthMaxInDb(db); });
            if (maxResult) {
                reconcileCachedPathDepthMax(cachedPathDepthMax_, snapshot.cachedPathDepthMaxBefore,
                                            maxResult.value());
            }
        }
        {
            std::lock_guard<std::mutex> lock(extensionStatsMutex_);
            updateExtensionCountMap(cachedExtensionCounts_, snapshot.fileExtension, -1);
        }
        if (snapshot.wasExtracted) {
            core::saturating_sub(cachedExtractedCount_, uint64_t{1});
        }
        if (snapshot.wasIndexed) {
            core::saturating_sub(cachedIndexedCount_, uint64_t{1});
        }
        if (snapshot.wasEmbedded) {
            core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
        }
        MetadataTagDelta tagDelta{.tagCountDelta = snapshot.tagCountDelta,
                                  .docsWithTagsDelta = snapshot.docsWithTagsDelta};
        applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_, tagDelta);
    } else {
        // Pre-delete snapshot missed (e.g., transient read error); force counter re-hydration
        // on the next stats/write path so cached counts self-heal instead of drifting.
        countersInitialized_.store(false, std::memory_order_release);
    }

    std::vector<std::string> stalePaths;
    if (!snapshot.filePath.empty()) {
        stalePaths.push_back(snapshot.filePath);
    }
    if (!fallbackFilePath.empty() && fallbackFilePath != snapshot.filePath) {
        stalePaths.push_back(fallbackFilePath);
    }
    if (!stalePaths.empty()) {
        invalidatePathCache(stalePaths);
    }

    invalidateQueryCache();
    bumpChangeSequence(1);
    signalCorpusStatsStale();
}

Result<void> MetadataRepository::deleteDocument(int64_t id) {
    const auto cachedPathDepthMaxBeforeMutation =
        cachedPathDepthMax_.load(std::memory_order_relaxed);
    bool shouldRefreshPathDepthMax = false;
    uint64_t recomputedPathDepthMax = 0;

    auto result =
        executeQuery<DeleteDocumentResult>([&](Database& db) -> Result<DeleteDocumentResult> {
            YAMS_TRY(beginTransactionWithRetry(db));
            bool committed = false;
            auto rollback = scope_exit([&] {
                if (!committed) {
                    repository::rollbackIgnoringErrors(db);
                }
            });

            // Query document flags before deletion to update counters
            YAMS_TRY_UNWRAP(
                snap, readDocumentDeleteSnapshotInDb(db, id, cachedPathDepthMaxBeforeMutation));

            // The content FTS5 table is a standard (own-content) virtual table that does NOT
            // participate in foreign-key cascade, so its row must be removed explicitly within
            // this transaction; otherwise it leaks and yields stale matches for a deleted id.
            if (snap.wasIndexed) {
                if (auto fts5 = db.hasFTS5(); fts5 && fts5.value()) {
                    auto ftsStmt = db.prepareCached("DELETE FROM documents_fts WHERE rowid = ?");
                    if (!ftsStmt)
                        return ftsStmt.error();
                    auto& fstmt = *ftsStmt.value();
                    if (auto b = fstmt.bind(1, id); !b)
                        return b.error();
                    if (auto e = fstmt.execute(); !e)
                        return e.error();
                }
            }

            // Foreign key constraints will handle cascading deletes
            // Use prepareCached for better performance
            auto stmtResult = db.prepareCached("DELETE FROM documents WHERE id = ?");
            if (!stmtResult)
                return stmtResult.error();

            auto& stmt = *stmtResult.value();
            auto bindResult = stmt.bind(1, id);
            if (!bindResult)
                return bindResult.error();

            auto execResult = stmt.execute();
            if (!execResult)
                return execResult.error();

            DeleteDocumentResult deleteResult;
            if (db.changes() > 0) {
                deleteResult.deleted = true;
                deleteResult.totalSizeBytesRemoved = snap.fileSize;
                deleteResult.pathDepthSumRemoved = snap.pathDepth;
                deleteResult.extractedRemoved = snap.wasExtracted;
                deleteResult.indexedRemoved = snap.wasIndexed;
                deleteResult.embeddedRemoved = snap.wasEmbedded;
                deleteResult.removedExtension = std::move(snap.fileExtension);
                deleteResult.removedFilePath = std::move(snap.filePath);
                deleteResult.metadataTagDelta = {.tagCountDelta = snap.tagCountDelta,
                                                 .docsWithTagsDelta = snap.docsWithTagsDelta};
                if (snap.pathDepth == cachedPathDepthMaxBeforeMutation) {
                    YAMS_TRY_UNWRAP(recomputedMax, queryCurrentPathDepthMaxInDb(db));
                    recomputedPathDepthMax = recomputedMax;
                    shouldRefreshPathDepthMax = true;
                }
            }

            YAMS_TRY(repository::commitOrRollback(db));
            committed = true;
            return deleteResult;
        });

    if (!result) {
        return result.error();
    }

    const auto& deleteResult = result.value();
    if (!deleteResult.deleted) {
        return Result<void>();
    }

    core::saturating_sub(cachedDocumentCount_, uint64_t{1});
    saturatingSubBytes(cachedTotalSizeBytes_, deleteResult.totalSizeBytesRemoved);
    applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_, cachedBinaryDocCount_,
                             deleteResult.removedExtension, -1);
    saturatingSubBytes(cachedPathDepthSum_, deleteResult.pathDepthSumRemoved);
    if (shouldRefreshPathDepthMax) {
        reconcileCachedPathDepthMax(cachedPathDepthMax_, cachedPathDepthMaxBeforeMutation,
                                    recomputedPathDepthMax);
    }
    {
        std::lock_guard<std::mutex> lock(extensionStatsMutex_);
        updateExtensionCountMap(cachedExtensionCounts_, deleteResult.removedExtension, -1);
    }
    if (deleteResult.extractedRemoved) {
        core::saturating_sub(cachedExtractedCount_, uint64_t{1});
    }
    if (deleteResult.indexedRemoved) {
        core::saturating_sub(cachedIndexedCount_, uint64_t{1});
    }
    if (deleteResult.embeddedRemoved) {
        core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
    }
    applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                          deleteResult.metadataTagDelta);

    if (!deleteResult.removedFilePath.empty()) {
        invalidatePathCache(deleteResult.removedFilePath);
    }

    // Signal enumeration & FTS query cache invalidation (document deletion cascades to metadata)
    invalidateQueryCache();
    bumpChangeSequence(1);
    return Result<void>();
}

Result<size_t> MetadataRepository::deleteDocumentsBatch(const std::vector<int64_t>& ids) {
    if (ids.empty()) {
        return size_t{0};
    }

    const auto cachedPathDepthMaxBeforeMutation =
        cachedPathDepthMax_.load(std::memory_order_relaxed);
    bool shouldRefreshPathDepthMax = false;
    uint64_t recomputedPathDepthMax = 0;

    auto result = executeQuery<DeleteDocumentsBatchResult>(
        [&](Database& db) -> Result<DeleteDocumentsBatchResult> {
            // Begin transaction for batch operation
            auto beginResult = beginTransactionWithRetry(db);
            if (!beginResult) {
                return beginResult.error();
            }
            repository::ScopedRollbackGuard txGuard(db);

            DeleteDocumentsBatchResult batchResult;

            // Prepare statement for checking document flags.
            // wasIndexed checks actual FTS row presence; wasEmbedded checks
            // document_embeddings_status.has_embedding.
            auto checkStmtResult = db.prepareCached(R"(
            SELECT d.id, d.content_extracted, d.file_size, d.file_extension, d.path_depth,
                   CASE WHEN EXISTS(
                       SELECT 1 FROM documents_fts WHERE rowid = d.id
                   ) THEN 1 ELSE 0 END,
                   COALESCE(des.has_embedding, 0),
                   d.file_path
            FROM documents d
            LEFT JOIN document_embeddings_status des ON des.document_id = d.id
            WHERE d.id = ?
        )");
            if (!checkStmtResult) {
                return checkStmtResult.error();
            }
            auto& checkStmt = *checkStmtResult.value();

            // Prepare statement for deletion
            auto deleteStmtResult = db.prepareCached("DELETE FROM documents WHERE id = ?");
            if (!deleteStmtResult) {
                return deleteStmtResult.error();
            }
            auto& deleteStmt = *deleteStmtResult.value();

            // documents_fts is an own-content FTS5 virtual table and does not cascade on
            // DELETE FROM documents; remove matching FTS rows explicitly in the same transaction.
            auto deleteFtsStmtResult =
                db.prepareCached("DELETE FROM documents_fts WHERE rowid = ?");
            Statement* deleteFtsStmt =
                deleteFtsStmtResult ? &(*deleteFtsStmtResult.value()) : nullptr;

            // Process each document
            for (int64_t id : ids) {
                // Check flags before deletion
                bool wasExtracted = false;
                bool wasIndexed = false;
                bool wasEmbedded = false;
                uint64_t priorFileSize = 0;
                std::string priorExtension;
                std::string priorFilePath;
                int priorPathDepth = 0;
                YAMS_TRY_UNWRAP(metadataTagDelta, calculateDocumentDeleteTagDelta(db, id));

                if (auto r = checkStmt.reset(); !r) {
                    return r.error();
                }
                if (auto r = checkStmt.bind(1, id); !r) {
                    return r.error();
                }
                auto stepRes = checkStmt.step();
                if (!stepRes) {
                    return stepRes.error();
                }
                if (stepRes.value()) {
                    wasExtracted = checkStmt.getInt(1) != 0;
                    priorFileSize =
                        static_cast<uint64_t>(std::max<int64_t>(checkStmt.getInt64(2), 0));
                    priorExtension = checkStmt.getString(3);
                    priorPathDepth = checkStmt.getInt(4);
                    wasIndexed = checkStmt.getInt(5) != 0;
                    wasEmbedded = checkStmt.getInt(6) != 0;
                    priorFilePath = checkStmt.getString(7);
                }

                // Delete FTS5 row (best-effort if documents_fts exists) before deleting document.
                if (deleteFtsStmt != nullptr) {
                    (void)deleteFtsStmt->reset();
                    if (deleteFtsStmt->bind(1, id)) {
                        (void)deleteFtsStmt->execute();
                    }
                }

                // Delete document
                if (auto r = deleteStmt.reset(); !r) {
                    return r.error();
                }
                if (auto r = deleteStmt.bind(1, id); !r) {
                    return r.error();
                }
                if (auto execRes = deleteStmt.execute(); !execRes) {
                    return execRes.error();
                }

                // Update metrics
                if (db.changes() > 0) {
                    const auto priorDepth = static_cast<uint64_t>(std::max(priorPathDepth, 0));
                    batchResult.deletedCount++;
                    batchResult.totalSizeBytesRemoved += priorFileSize;
                    batchResult.pathDepthSumRemoved += priorDepth;
                    batchResult.metadataTagDelta.tagCountDelta += metadataTagDelta.tagCountDelta;
                    batchResult.metadataTagDelta.docsWithTagsDelta +=
                        metadataTagDelta.docsWithTagsDelta;
                    if (!priorExtension.empty()) {
                        batchResult.removedExtensionCounts[priorExtension] += 1;
                    }
                    if (!priorFilePath.empty()) {
                        batchResult.removedFilePaths.push_back(std::move(priorFilePath));
                    }
                    if (wasExtracted) {
                        batchResult.extractedRemoved += 1;
                    }
                    if (wasIndexed) {
                        batchResult.indexedRemoved += 1;
                    }
                    if (wasEmbedded) {
                        batchResult.embeddedRemoved += 1;
                    }
                    if (priorDepth == cachedPathDepthMaxBeforeMutation) {
                        shouldRefreshPathDepthMax = true;
                    }
                }
            }

            if (shouldRefreshPathDepthMax) {
                YAMS_TRY_UNWRAP(recomputedMax, queryCurrentPathDepthMaxInDb(db));
                recomputedPathDepthMax = recomputedMax;
            }

            // Commit transaction
            auto commitResult = db.execute("COMMIT");
            if (!commitResult) {
                return commitResult.error();
            }
            txGuard.dismiss();

            return batchResult;
        });

    if (result) {
        const auto& batchResult = result.value();
        core::saturating_sub(cachedDocumentCount_, static_cast<uint64_t>(batchResult.deletedCount));
        saturatingSubBytes(cachedTotalSizeBytes_, batchResult.totalSizeBytesRemoved);
        saturatingSubBytes(cachedPathDepthSum_, batchResult.pathDepthSumRemoved);
        if (shouldRefreshPathDepthMax) {
            reconcileCachedPathDepthMax(cachedPathDepthMax_, cachedPathDepthMaxBeforeMutation,
                                        recomputedPathDepthMax);
        }
        for (const auto& [extension, count] : batchResult.removedExtensionCounts) {
            applyExtensionStatsDelta(cachedCodeDocCount_, cachedProseDocCount_,
                                     cachedBinaryDocCount_, extension, -count);
        }
        {
            std::lock_guard<std::mutex> lock(extensionStatsMutex_);
            for (const auto& [extension, count] : batchResult.removedExtensionCounts) {
                updateExtensionCountMap(cachedExtensionCounts_, extension, -count);
            }
        }
        core::saturating_sub(cachedExtractedCount_, batchResult.extractedRemoved);
        core::saturating_sub(cachedIndexedCount_, batchResult.indexedRemoved);
        core::saturating_sub(cachedEmbeddedCount_, batchResult.embeddedRemoved);
        applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                              batchResult.metadataTagDelta);

        invalidatePathCache(batchResult.removedFilePaths);
        invalidateQueryCache();

        // Signal enumeration cache invalidation
        bumpChangeSequence(1);
        return batchResult.deletedCount;
    }
    return result.error();
}

Result<size_t> MetadataRepository::updateDocumentsMimeBatch(
    const std::vector<std::pair<int64_t, std::string>>& idMimePairs) {
    if (idMimePairs.empty()) {
        return size_t{0};
    }

    auto result = executeQuery<size_t>([&](Database& db) -> Result<size_t> {
        // Begin transaction for batch operation
        auto beginResult = beginTransactionWithRetry(db);
        if (!beginResult) {
            return beginResult.error();
        }

        // Prepare cached statement for updates
        auto updateStmtResult = db.prepareCached("UPDATE documents SET mime_type = ? WHERE id = ?");
        if (!updateStmtResult) {
            db.execute("ROLLBACK");
            return updateStmtResult.error();
        }
        auto& updateStmt = *updateStmtResult.value();

        size_t updatedCount = 0;

        for (const auto& [id, mimeType] : idMimePairs) {
            if (auto r = updateStmt.reset(); !r) {
                db.execute("ROLLBACK");
                return r.error();
            }
            if (auto r = updateStmt.bind(1, mimeType); !r) {
                db.execute("ROLLBACK");
                return r.error();
            }
            if (auto r = updateStmt.bind(2, id); !r) {
                db.execute("ROLLBACK");
                return r.error();
            }
            if (auto execRes = updateStmt.execute(); !execRes) {
                db.execute("ROLLBACK");
                return execRes.error();
            }

            if (db.changes() > 0) {
                updatedCount++;
            }
        }

        // Commit transaction
        auto commitResult = db.execute("COMMIT");
        if (!commitResult) {
            db.execute("ROLLBACK");
            return commitResult.error();
        }

        return updatedCount;
    });
    if (result && result.value() > 0) {
        bumpChangeSequence(1);
    }
    return result;
}
} // namespace yams::metadata
