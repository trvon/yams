// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <spdlog/spdlog.h>

#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

namespace {
constexpr const char* kDocumentColumnListAliasD =
    "d.id, d.file_path, d.file_name, d.file_extension, d.file_size, d.sha256_hash, "
    "d.mime_type, d.created_time, d.modified_time, d.indexed_time, d.content_extracted, "
    "d.extraction_status, d.extraction_error, d.path_prefix, d.reverse_path, d.path_hash, "
    "d.parent_hash, d.path_depth, d.repair_status, d.repair_attempted_at, d.repair_attempts, "
    "d.expires_at";
} // namespace

using repository::beginTransactionWithRetry;
using repository::commitOrRollback;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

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

} // namespace yams::metadata
