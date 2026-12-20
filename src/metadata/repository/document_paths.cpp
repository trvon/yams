#include "document_paths.h"
#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

#include <sqlite3.h>
#include <nlohmann/json.hpp>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <unordered_set>

namespace yams::metadata {
namespace repository {

namespace {

template <typename Fn> Result<void> runImmediateTransaction(Database& db, Fn&& fn) {
    YAMS_TRY(beginTransaction(db));
    bool committed = false;
    auto rollback = scope_exit([&] {
        if (!committed) {
            rollbackIgnoringErrors(db);
        }
    });
    auto res = fn();
    if (!res) {
        return res.error();
    }
    YAMS_TRY(commitOrRollback(db));
    committed = true;
    return Result<void>{};
}

void appendJsonMetadataFilter(std::string& sql, std::vector<BindParam>& params,
                              std::string_view jsonExpr, const std::string& key,
                              const std::string& value) {
    if (isSafeJsonPathKey(key)) {
        sql += " AND json_extract(";
        sql += jsonExpr;
        sql += ", ?) = ?";
        addTextParam(params, "$.\"" + key + "\"");
        addTextParam(params, value);
    } else {
        sql += " AND EXISTS (SELECT 1 FROM json_each(";
        sql += jsonExpr;
        sql += ") je WHERE je.key = ? AND je.value = ?)";
        addTextParam(params, key);
        addTextParam(params, value);
    }
}

void appendTableMetadataFilter(std::string& sql, std::vector<BindParam>& params,
                               std::string_view docIdExpr, const std::string& key,
                               const std::string& value) {
    sql += " AND ";
    sql += docIdExpr;
    sql += " IN (SELECT m.document_id FROM metadata m WHERE m.key = ? AND m.value = ?)";
    addTextParam(params, key);
    addTextParam(params, value);
}

} // namespace

std::string
documentPathQueryCte(bool currentOnly, bool includeExpired, bool hasExpiresAt, int topKLimit,
                     bool orderByIndexedDesc, bool orderByNameAsc,
                     const std::vector<std::pair<std::string, std::string>>* metadataFilters,
                     std::vector<BindParam>* cteParams, std::span<const int64_t> documentIds,
                     bool includeLegacyPathless, bool includeHistoricalVersions) {
    // The leading columns intentionally shadow the content row's canonical path
    // columns. Consumers select explicit column names, never SELECT *.
    const bool filterExpired = hasExpiresAt && !includeExpired;
    const bool pushTopK = topKLimit > 0 && (orderByIndexedDesc || orderByNameAsc);
    const bool pushMeta =
        metadataFilters != nullptr && !metadataFilters->empty() && cteParams != nullptr;
    const bool pushDocIds = !documentIds.empty() && cteParams != nullptr;
    const auto appendDocIdFilter = [&](std::string& targetSql, std::string_view colExpr) {
        targetSql += " AND ";
        targetSql += colExpr;
        targetSql += " IN (";
        for (std::size_t i = 0; i < documentIds.size(); ++i) {
            if (i > 0) {
                targetSql += ',';
            }
            targetSql += '?';
            addIntParam(*cteParams, documentIds[i]);
        }
        targetSql += ')';
    };
    const std::string limitStr = pushTopK ? (" LIMIT " + std::to_string(topKLimit)) : std::string{};
    const std::string headOrder =
        !pushTopK ? std::string{}
                  : (orderByNameAsc ? " ORDER BY h.file_name ASC, h.document_id DESC"
                                    : " ORDER BY h.indexed_time DESC, h.document_id DESC");
    const std::string docOrder =
        !pushTopK ? std::string{}
                  : (orderByNameAsc ? " ORDER BY d.file_name ASC, d.id DESC"
                                    : " ORDER BY d.indexed_time DESC, d.id DESC");

    auto wrapBranch = [&](std::string branchSql, const std::string& orderClause) {
        if (!pushTopK) {
            return branchSql;
        }
        return "SELECT * FROM (" + std::move(branchSql) + orderClause + limitStr + ")";
    };

    std::string branch1 = R"(
            SELECT h.file_path AS file_path, h.file_name AS file_name,
                   h.file_extension AS file_extension, h.modified_time AS modified_time,
                   h.indexed_time AS indexed_time, h.path_prefix AS path_prefix,
                   h.reverse_path AS reverse_path, h.path_hash AS path_hash,
                   h.parent_hash AS parent_hash, h.path_depth AS path_depth,
                   h.metadata_json AS location_metadata, 1 AS location_current, d.*
            FROM main.documents d JOIN document_path_heads h ON h.document_id = d.id
            WHERE h.deleted = 0
    )";
    if (filterExpired) {
        branch1 +=
            " AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS INTEGER))";
    }
    if (pushMeta) {
        for (const auto& [key, value] : *metadataFilters) {
            appendJsonMetadataFilter(branch1, *cteParams, "h.metadata_json", key, value);
        }
    }
    if (pushDocIds) {
        appendDocIdFilter(branch1, "h.document_id");
    }

    std::string sql = "WITH documents AS (" + wrapBranch(std::move(branch1), headOrder);

    if (includeLegacyPathless) {
        std::string branch2 = R"(
            SELECT d.file_path, d.file_name, d.file_extension, d.modified_time,
                   d.indexed_time, d.path_prefix, d.reverse_path, d.path_hash,
                   d.parent_hash, d.path_depth, NULL, 1, d.*
            FROM main.documents d
            WHERE NOT EXISTS (SELECT 1 FROM document_path_heads h WHERE h.file_path = d.file_path)
    )";
        if (filterExpired) {
            branch2 += " AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS "
                       "INTEGER))";
        }
        if (pushMeta) {
            for (const auto& [key, value] : *metadataFilters) {
                appendTableMetadataFilter(branch2, *cteParams, "d.id", key, value);
            }
        }
        if (pushDocIds) {
            appendDocIdFilter(branch2, "d.id");
        }
        if (currentOnly) {
            branch2 += R"(
            AND d.id = (SELECT candidate.id FROM main.documents candidate
                        WHERE candidate.path_hash = d.path_hash AND candidate.file_path = d.file_path
        )";
            if (filterExpired) {
                branch2 += " AND (candidate.expires_at IS NULL OR candidate.expires_at > "
                           "CAST(strftime('%s', 'now') AS INTEGER))";
            }
            branch2 += R"(
                        ORDER BY COALESCE((SELECT value FROM metadata WHERE document_id = candidate.id
                                           AND key = 'is_latest'), '0') IN ('1', 'true') DESC,
                                 COALESCE((SELECT CAST(value AS INTEGER) FROM metadata
                                           WHERE document_id = candidate.id AND key = 'version'), 0) DESC,
                                 candidate.indexed_time DESC, candidate.id DESC LIMIT 1)
        )";
        }
        sql += " UNION ALL " + wrapBranch(std::move(branch2), docOrder);
    }

    if (!currentOnly && includeHistoricalVersions) {
        // Preserve the legacy list/history view for canonical historical rows.
        // Retired paths stay retired; immutable snapshot graph history is kept.
        std::string branch3 = R"(
            SELECT d.file_path, d.file_name, d.file_extension, d.modified_time,
                   d.indexed_time, d.path_prefix, d.reverse_path, d.path_hash,
                   d.parent_hash, d.path_depth, NULL, 0, d.*
            FROM main.documents d JOIN document_path_heads h ON h.file_path = d.file_path
            WHERE h.deleted = 0 AND h.document_id <> d.id
        )";
        if (filterExpired) {
            branch3 += " AND (d.expires_at IS NULL OR d.expires_at > CAST(strftime('%s', 'now') AS "
                       "INTEGER))";
        }
        if (pushMeta) {
            for (const auto& [key, value] : *metadataFilters) {
                appendTableMetadataFilter(branch3, *cteParams, "d.id", key, value);
            }
        }
        if (pushDocIds) {
            appendDocIdFilter(branch3, "d.id");
        }
        sql += " UNION ALL " + wrapBranch(std::move(branch3), docOrder);
    }
    sql += ") ";
    return sql;
}

Result<PathProtectionResult> validateAndMergePathProtection(
    const nlohmann::json& prevMeta, std::string_view normalizedPath,
    const std::vector<std::pair<std::string, MetadataValue>>* incomingTags) {
    PathProtectionResult out;
    if (!prevMeta.is_object()) {
        return out;
    }

    if (auto immIt = prevMeta.find(std::string(kImmutableMetadataKey));
        immIt != prevMeta.end() && immIt->is_string() && immIt->get<std::string>() == "1") {
        return Error{ErrorCode::PermissionDenied,
                     "Path '" + std::string(normalizedPath) +
                         "' is immutable and cannot be overwritten while active"};
    }

    if (auto lockIt = prevMeta.find(std::string(kLockedKeysMetadataKey));
        lockIt != prevMeta.end() && lockIt->is_string()) {
        const auto existingLocked = parseLockedMetadataKeys(lockIt->get<std::string>());
        for (const auto& lockedKey : existingLocked) {
            std::optional<std::string> incomingVal;
            if (incomingTags) {
                for (const auto& [k, v] : *incomingTags) {
                    if (k == lockedKey) {
                        incomingVal = v.asString();
                    }
                }
            }
            auto prevValIt = prevMeta.find(lockedKey);
            if (prevValIt == prevMeta.end() || !prevValIt->is_string()) {
                if (incomingVal.has_value()) {
                    return Error{ErrorCode::PermissionDenied,
                                 "Locked metadata key '" + lockedKey +
                                     "' cannot be added when overwriting '" +
                                     std::string(normalizedPath) + "'"};
                }
                continue;
            }
            const std::string prevVal = prevValIt->get<std::string>();
            if (!incomingVal.has_value() || *incomingVal != prevVal) {
                return Error{ErrorCode::PermissionDenied,
                             "Locked metadata key '" + lockedKey +
                                 "' cannot be modified or omitted when overwriting '" +
                                 std::string(normalizedPath) + "'"};
            }
        }
        if (!existingLocked.empty()) {
            out.mergedLockedKeys = existingLocked;
            if (incomingTags) {
                for (const auto& [k, v] : *incomingTags) {
                    if (k == kLockedKeysMetadataKey) {
                        auto extra = parseLockedMetadataKeys(v.asString());
                        out.mergedLockedKeys.insert(out.mergedLockedKeys.end(), extra.begin(),
                                                    extra.end());
                    }
                }
            }
        }
    }

    std::unordered_set<std::string> incomingKeys;
    if (incomingTags) {
        incomingKeys.reserve(incomingTags->size());
        for (const auto& [k, _] : *incomingTags) {
            incomingKeys.insert(k);
        }
    }
    out.inheritedMetadata.reserve(prevMeta.size());
    for (const auto& [key, val] : prevMeta.items()) {
        if (!val.is_string() || isNonInheritableSeriesMetadataKey(key) ||
            incomingKeys.contains(key)) {
            continue;
        }
        out.inheritedMetadata.emplace_back(key, val.get<std::string>());
    }
    return out;
}

Result<void> upsertDocumentPathHeadInTransaction(
    Database& db, const DocumentInfo& info, int64_t documentId,
    const std::vector<std::pair<std::string, MetadataValue>>* metadata,
    const PathDerivedValues& derived, const ExistingPathHead* knownHead,
    bool skipLegacyVersionLookup, bool hasExpiresAt) {
    static constexpr const char* kPrevSqlWithExpiry =
        "SELECT h.document_id, h.revision, h.deleted, h.metadata_json, d.expires_at "
        "FROM document_path_heads h "
        "LEFT JOIN main.documents d ON d.id = h.document_id "
        "WHERE h.file_path = ?";
    static constexpr const char* kPrevSqlNoExpiry =
        "SELECT h.document_id, h.revision, h.deleted, h.metadata_json, NULL "
        "FROM document_path_heads h "
        "WHERE h.file_path = ?";
    static constexpr const char* kLegacySql =
        "SELECT CAST(m.value AS INTEGER) FROM metadata m JOIN documents d "
        "ON d.id = m.document_id WHERE d.id = ? AND d.file_path = ? AND "
        "m.key = 'version'";
    static constexpr const char* kUpsertSql = R"(
        INSERT INTO document_path_heads
            (file_path, document_id, file_name, file_extension, path_prefix, reverse_path,
             path_hash, parent_hash, path_depth, revision, indexed_time, modified_time,
             metadata_json, deleted)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
        ON CONFLICT(file_path) DO UPDATE SET document_id = excluded.document_id,
            file_name = excluded.file_name, file_extension = excluded.file_extension,
            path_prefix = excluded.path_prefix, reverse_path = excluded.reverse_path,
            path_hash = excluded.path_hash, parent_hash = excluded.parent_hash,
            path_depth = excluded.path_depth, revision = excluded.revision,
            indexed_time = excluded.indexed_time, modified_time = excluded.modified_time,
            metadata_json = excluded.metadata_json, deleted = 0
    )";

    int64_t revision = 1;
    bool found = false;
    int64_t prevDocId = 0;
    int64_t prevRevision = 0;
    bool prevDeleted = false;
    PathProtectionResult protection;

    if (knownHead != nullptr) {
        found = knownHead->exists;
        prevDocId = knownHead->documentId;
        prevRevision = knownHead->revision;
        prevDeleted = knownHead->deleted;
    } else {
        const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();
        YAMS_TRY_UNWRAP(prevStmt,
                        db.prepareCached(hasExpiresAt ? kPrevSqlWithExpiry : kPrevSqlNoExpiry));
        prevStmt->reset();
        prevStmt->clearBindings();
        YAMS_TRY(prevStmt->bind(1, derived.normalizedPath));
        YAMS_TRY_UNWRAP(hasRow, prevStmt->step());
        if (hasRow) {
            found = true;
            prevDocId = prevStmt->getInt64(0);
            prevRevision = prevStmt->getInt64(1);
            prevDeleted = prevStmt->getInt(2) != 0;
            const bool prevExpired =
                hasExpiresAt && !prevStmt->isNull(4) && prevStmt->getInt64(4) <= nowEpoch;
            if (!prevDeleted && !prevExpired && !prevStmt->isNull(3)) {
                const auto prevJson = nlohmann::json::parse(prevStmt->getString(3), nullptr, false);
                YAMS_TRY_UNWRAP(prot, validateAndMergePathProtection(
                                          prevJson, derived.normalizedPath, metadata));
                protection = std::move(prot);
            }
        }
    }

    if (found) {
        revision = prevRevision;
        if (prevDocId != documentId || prevDeleted)
            ++revision;
    }
    if (!skipLegacyVersionLookup) {
        // Adopt a canonical series' explicit version so document_path_heads.revision never lags
        // behind the canonical document's version metadata (e.g. after a head delete cascades the
        // path-head row and an intermediate alias re-seeds revision at 1). kLegacySql filters on
        // d.file_path = derived.normalizedPath, so aliases never inherit another path's counter.
        YAMS_TRY_UNWRAP(legacyStmt, db.prepareCached(kLegacySql));
        legacyStmt->reset();
        legacyStmt->clearBindings();
        YAMS_TRY(legacyStmt->bindAll(documentId, derived.normalizedPath));
        YAMS_TRY_UNWRAP(hasLegacyVersion, legacyStmt->step());
        if (hasLegacyVersion)
            revision = std::max(revision, legacyStmt->getInt64(0));
    }

    nlohmann::json values = nlohmann::json::object();
    for (const auto& [key, val] : protection.inheritedMetadata) {
        values[key] = val;
    }
    if (metadata) {
        for (const auto& [key, value] : *metadata)
            values[key] = value.asString();
    }
    if (!protection.mergedLockedKeys.empty()) {
        values[std::string(kLockedKeysMetadataKey)] =
            encodeLockedMetadataKeys(std::move(protection.mergedLockedKeys));
    }
    values["series_key"] = derived.normalizedPath;
    values["version"] = std::to_string(revision);
    values["is_latest"] = "1";
    const auto encoded = values.dump();

    YAMS_TRY_UNWRAP(upsertStmt, db.prepareCached(kUpsertSql));
    upsertStmt->reset();
    upsertStmt->clearBindings();
    YAMS_TRY(upsertStmt->bindAll(
        derived.normalizedPath, documentId,
        info.fileName.empty() ? std::filesystem::path(derived.normalizedPath).filename().string()
                              : info.fileName,
        info.fileExtension, derived.pathPrefix, derived.reversePath, derived.pathHash,
        derived.parentHash, derived.pathDepth, revision,
        info.indexedTime.time_since_epoch().count(), info.modifiedTime.time_since_epoch().count(),
        encoded));
    return upsertStmt->execute();
}

Result<void> applyDocumentPathMetadataInTransaction(
    Database& db, int64_t documentId,
    const std::vector<std::pair<std::string, std::optional<std::string>>>& changes,
    bool hasExpiresAt) {
    if (changes.empty()) {
        return {};
    }
    const char* kSelectSql = hasExpiresAt ? "SELECT h.file_path, h.metadata_json, d.expires_at "
                                            "FROM document_path_heads h "
                                            "LEFT JOIN main.documents d ON d.id = h.document_id "
                                            "WHERE h.document_id = ? AND h.deleted = 0"
                                          : "SELECT h.file_path, h.metadata_json, NULL "
                                            "FROM document_path_heads h "
                                            "WHERE h.document_id = ? AND h.deleted = 0";
    static constexpr const char* kUpdateSql =
        "UPDATE document_path_heads SET metadata_json = ? WHERE file_path = ?";

    const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                              std::chrono::system_clock::now().time_since_epoch())
                              .count();
    YAMS_TRY_UNWRAP(selectStmt, db.prepareCached(kSelectSql));
    YAMS_TRY(selectStmt->reset());
    YAMS_TRY(selectStmt->clearBindings());
    YAMS_TRY(selectStmt->bind(1, documentId));
    struct PathRow {
        std::string path;
        std::string encoded;
        bool expired{false};
    };
    std::vector<PathRow> rows;
    while (true) {
        YAMS_TRY_UNWRAP(row, selectStmt->step());
        if (!row)
            break;
        const bool expired =
            hasExpiresAt && !selectStmt->isNull(2) && selectStmt->getInt64(2) <= nowEpoch;
        rows.push_back(PathRow{selectStmt->getString(0), selectStmt->getString(1), expired});
    }
    if (rows.empty()) {
        return {};
    }
    std::vector<std::pair<std::string, nlohmann::json>> parsedRows;
    parsedRows.reserve(rows.size());
    for (auto& r : rows) {
        auto values = nlohmann::json::parse(r.encoded, nullptr, false);
        if (!values.is_object())
            return Error{ErrorCode::InvalidData, "Invalid per-path metadata for " + r.path};
        if (!r.expired) {
            if (auto immIt = values.find(std::string(kImmutableMetadataKey));
                immIt != values.end() && immIt->is_string() && immIt->get<std::string>() == "1") {
                return Error{ErrorCode::PermissionDenied,
                             "Path '" + r.path +
                                 "' is immutable and cannot be modified while active"};
            }
            if (auto lockIt = values.find(std::string(kLockedKeysMetadataKey));
                lockIt != values.end() && lockIt->is_string()) {
                const auto locked = parseLockedMetadataKeys(lockIt->get<std::string>());
                for (const auto& [key, value] : changes) {
                    (void)value;
                    if (std::find(locked.begin(), locked.end(), key) != locked.end()) {
                        return Error{ErrorCode::PermissionDenied,
                                     "Metadata key '" + key + "' is locked and cannot be modified"};
                    }
                }
            }
        }
        parsedRows.emplace_back(std::move(r.path), std::move(values));
    }
    YAMS_TRY_UNWRAP(updateStmt, db.prepareCached(kUpdateSql));
    for (auto& [path, values] : parsedRows) {
        for (const auto& [key, value] : changes) {
            if (value)
                values[key] = *value;
            else
                values.erase(key);
        }
        YAMS_TRY(updateStmt->reset());
        YAMS_TRY(updateStmt->clearBindings());
        YAMS_TRY(updateStmt->bindAll(values.dump(), path));
        YAMS_TRY(updateStmt->execute());
    }
    return Result<void>{};
}

} // namespace repository

Result<void> MetadataRepository::recordDocumentPath(
    const DocumentInfo& info, int64_t documentId,
    const std::vector<std::pair<std::string, MetadataValue>>& metadata) {
    DocumentPathRecordInput single{&info, documentId, &metadata};
    return recordDocumentPathsBatch(std::span<const DocumentPathRecordInput>{&single, 1});
}

Result<void>
MetadataRepository::recordDocumentPathsBatch(std::span<const DocumentPathRecordInput> entries) {
    if (entries.empty()) {
        return {};
    }
    if (!hasDocumentPaths_) {
        return Error{ErrorCode::InvalidState,
                     "Document path heads require the current metadata schema"};
    }
    std::vector<PathDerivedValues> derivedList;
    derivedList.reserve(entries.size());
    for (const auto& entry : entries) {
        if (!entry.info || entry.info->filePath.empty() || entry.documentId <= 0) {
            return Error{ErrorCode::InvalidArgument,
                         "A document path and valid content id are required"};
        }
        derivedList.push_back(computePathDerivedValues(entry.info->filePath));
    }

    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        return repository::runImmediateTransaction(db, [&]() -> Result<void> {
            for (std::size_t i = 0; i < entries.size(); ++i) {
                YAMS_TRY(repository::upsertDocumentPathHeadInTransaction(
                    db, *entries[i].info, entries[i].documentId, entries[i].metadata,
                    derivedList[i], nullptr, false, hasExpiresAt_));
            }
            return Result<void>{};
        });
    });
    if (result) {
        for (const auto& entry : entries) {
            if (entry.metadata) {
                for (const auto& [k, v] : *entry.metadata) {
                    (void)v;
                    noteMetadataKeyWritten(k);
                }
            }
        }
        hasHistoricalPathVersions_.store(true, std::memory_order_release);
        bumpChangeSequence(1);
    }
    return result;
}

Result<void> MetadataRepository::retireDocumentPath(const std::string& path) {
    auto document = findDocumentByExactPath(path);
    if (!document)
        return document.error();
    if (!document.value())
        return Error{ErrorCode::NotFound, "Document path not indexed: " + path};
    // One atomic upsert: never temporarily reactivate a path or overwrite a
    // concurrently advanced head while establishing a legacy-path tombstone.
    const auto derived = computePathDerivedValues(path);
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    const auto& info = *document.value();
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        return repository::runImmediateTransaction(db, [&]() -> Result<void> {
            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
            const char* checkSql = hasExpiresAt_
                                       ? "SELECT h.deleted, h.metadata_json, d.expires_at "
                                         "FROM document_path_heads h "
                                         "LEFT JOIN main.documents d ON d.id = h.document_id "
                                         "WHERE h.file_path = ? LIMIT 1"
                                       : "SELECT h.deleted, h.metadata_json, NULL "
                                         "FROM document_path_heads h WHERE h.file_path = ? LIMIT 1";
            YAMS_TRY_UNWRAP(checkStmt, db.prepareCached(checkSql));
            YAMS_TRY(checkStmt->reset());
            YAMS_TRY(checkStmt->clearBindings());
            YAMS_TRY(checkStmt->bind(1, derived.normalizedPath));
            YAMS_TRY_UNWRAP(hasHead, checkStmt->step());
            if (hasHead && checkStmt->getInt(0) == 0) {
                const bool expired =
                    hasExpiresAt_ && !checkStmt->isNull(2) && checkStmt->getInt64(2) <= nowEpoch;
                if (!expired && !checkStmt->isNull(1)) {
                    const auto parsed =
                        nlohmann::json::parse(checkStmt->getString(1), nullptr, false);
                    if (parsed.is_object()) {
                        auto it = parsed.find(std::string(kImmutableMetadataKey));
                        if (it != parsed.end() && it->is_string() &&
                            it->get<std::string>() == "1") {
                            return Error{ErrorCode::PermissionDenied,
                                         "Path '" + derived.normalizedPath +
                                             "' is immutable and cannot be retired while active"};
                        }
                    }
                }
            }

            YAMS_TRY_UNWRAP(statement, db.prepareCached(R"(
                INSERT INTO document_path_heads
                    (file_path, document_id, file_name, file_extension, path_prefix, reverse_path,
                     path_hash, parent_hash, path_depth, revision, indexed_time, modified_time,
                     metadata_json, deleted)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, '{}', 1)
                ON CONFLICT(file_path) DO UPDATE SET deleted = 1
            )"));
            YAMS_TRY(statement->bindAll(
                derived.normalizedPath, info.id,
                info.fileName.empty()
                    ? std::filesystem::path(derived.normalizedPath).filename().string()
                    : info.fileName,
                info.fileExtension, derived.pathPrefix, derived.reversePath, derived.pathHash,
                derived.parentHash, derived.pathDepth, info.indexedTime.time_since_epoch().count(),
                info.modifiedTime.time_since_epoch().count()));
            return statement->execute();
        });
    });
    if (result) {
        hasHistoricalPathVersions_.store(true, std::memory_order_release);
        bumpChangeSequence(1);
    }
    return result;
}

Result<std::optional<int64_t>> MetadataRepository::getPathHeadRevision(const std::string& path) {
    if (!hasDocumentPaths_ || path.empty()) {
        return std::optional<int64_t>{std::nullopt};
    }
    const auto derived = computePathDerivedValues(path);
    return executeReadQuery<std::optional<int64_t>>(
        [&](Database& db) -> Result<std::optional<int64_t>> {
            YAMS_TRY_UNWRAP(stmt, db.prepareCached("SELECT revision FROM document_path_heads "
                                                   "WHERE file_path = ? LIMIT 1"));
            YAMS_TRY(stmt->reset());
            YAMS_TRY(stmt->clearBindings());
            YAMS_TRY(stmt->bind(1, derived.normalizedPath));
            YAMS_TRY_UNWRAP(hasRow, stmt->step());
            if (!hasRow || stmt->isNull(0)) {
                return std::optional<int64_t>{std::nullopt};
            }
            return std::optional<int64_t>{stmt->getInt64(0)};
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::getDocumentPathReferences(int64_t documentId) {
    if (!hasDocumentPaths_) {
        auto document = getDocument(documentId);
        if (!document)
            return document.error();
        std::vector<DocumentInfo> result;
        if (document.value())
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            result.push_back(*document.value());
        return result;
    }
    return executeReadQuery<std::vector<DocumentInfo>>(
        [&](Database& db) -> Result<std::vector<DocumentInfo>> {
            auto statement =
                db.prepare(repository::documentPathQueryCte(true, false, hasExpiresAt_) +
                           "SELECT " + documentColumnList(false) + " FROM documents WHERE id = ?");
            if (!statement)
                return statement.error();
            YAMS_TRY(statement.value().bind(1, documentId));
            std::vector<DocumentInfo> result;
            while (true) {
                YAMS_TRY_UNWRAP(row, statement.value().step());
                if (!row)
                    break;
                result.push_back(mapDocumentRow(statement.value()));
            }
            return result;
        });
}

Result<std::unordered_set<int64_t>>
MetadataRepository::getReferencedDocumentIds(std::span<const int64_t> documentIds) {
    if (documentIds.empty()) {
        return std::unordered_set<int64_t>{};
    }

    std::vector<int64_t> uniqueIds(documentIds.begin(), documentIds.end());
    std::sort(uniqueIds.begin(), uniqueIds.end());
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());

    return executeReadQuery<std::unordered_set<int64_t>>(
        [&](Database& db) -> Result<std::unordered_set<int64_t>> {
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 2) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a path reference batch query"};
            }

            std::unordered_set<int64_t> referenced;
            referenced.reserve(uniqueIds.size());

            if (!hasDocumentPaths_) {
                const auto batchSize =
                    std::min<std::size_t>(500, static_cast<std::size_t>(variableLimit));
                for (std::size_t offset = 0; offset < uniqueIds.size(); offset += batchSize) {
                    const auto count = std::min(batchSize, uniqueIds.size() - offset);
                    std::string sql = "SELECT id FROM documents WHERE id IN (";
                    for (std::size_t i = 0; i < count; ++i) {
                        if (i > 0) {
                            sql += ',';
                        }
                        sql += '?';
                    }
                    sql += ')';
                    YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
                    for (std::size_t i = 0; i < count; ++i) {
                        YAMS_TRY(stmt.bind(static_cast<int>(i + 1), uniqueIds[offset + i]));
                    }
                    while (true) {
                        YAMS_TRY_UNWRAP(hasRow, stmt.step());
                        if (!hasRow) {
                            break;
                        }
                        referenced.insert(stmt.getInt64(0));
                    }
                }
                return referenced;
            }

            // documentPathQueryCte(currentOnly=true) binds documentIds in both branch1 and
            // branch2 (2 * count placeholders).
            const auto batchSize =
                std::min<std::size_t>(250, static_cast<std::size_t>(variableLimit / 2));
            for (std::size_t offset = 0; offset < uniqueIds.size(); offset += batchSize) {
                const auto count = std::min(batchSize, uniqueIds.size() - offset);
                std::span<const int64_t> chunk(uniqueIds.data() + offset, count);
                std::vector<repository::BindParam> cteParams;
                const std::string sql = repository::documentPathQueryCte(
                                            /*currentOnly=*/true,
                                            /*includeExpired=*/false, hasExpiresAt_,
                                            /*topKLimit=*/0, /*orderByIndexedDesc=*/false,
                                            /*orderByNameAsc=*/false,
                                            /*metadataFilters=*/nullptr, &cteParams, chunk) +
                                        "SELECT DISTINCT id FROM documents";
                YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
                int paramIndex = 1;
                for (const auto& param : cteParams) {
                    if (param.type == repository::BindParam::Type::Text) {
                        YAMS_TRY(stmt.bind(paramIndex++, param.text));
                    } else {
                        YAMS_TRY(stmt.bind(paramIndex++, param.integer));
                    }
                }
                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, stmt.step());
                    if (!hasRow) {
                        break;
                    }
                    referenced.insert(stmt.getInt64(0));
                }
            }
            return referenced;
        });
}

Result<std::optional<std::unordered_map<std::string, MetadataValue>>>
MetadataRepository::getDocumentPathMetadata(const std::string& path, int64_t documentId) {
    using Metadata = std::unordered_map<std::string, MetadataValue>;
    if (!hasDocumentPaths_)
        return std::optional<Metadata>{};
    return executeReadQuery<std::optional<Metadata>>([&](Database& db)
                                                         -> Result<std::optional<Metadata>> {
        static constexpr const char* kSql =
            "SELECT metadata_json FROM document_path_heads WHERE file_path = ? AND document_id = ? "
            "AND deleted = 0";
        YAMS_TRY_UNWRAP(statement, db.prepareCached(kSql));
        // Stored file_path rows are already normalized; probe directly first to avoid
        // weakly_canonical/realpath syscalls and SHA-256 work on the hot read path.
        YAMS_TRY(statement->bindAll(path, documentId));
        YAMS_TRY_UNWRAP(row, statement->step());
        if (!row) {
            const auto normalized = normalizeStoredPath(path);
            if (normalized != path) {
                YAMS_TRY(statement->reset());
                YAMS_TRY(statement->clearBindings());
                YAMS_TRY(statement->bindAll(normalized, documentId));
                YAMS_TRY_UNWRAP(retryRow, statement->step());
                row = retryRow;
            }
        }
        if (!row)
            return std::optional<Metadata>{};
        const auto values = nlohmann::json::parse(statement->getString(0), nullptr, false);
        if (!values.is_object())
            return Error{ErrorCode::InvalidData, "Invalid per-path metadata for " + path};
        Metadata result;
        result.reserve(values.size());
        for (const auto& [key, value] : values.items()) {
            if (!value.is_string())
                return Error{ErrorCode::InvalidData, "Invalid per-path metadata value for " + path};
            result.emplace(key, MetadataValue(value.get<std::string>()));
        }
        return std::optional<Metadata>{std::move(result)};
    });
}

Result<std::vector<std::optional<std::unordered_map<std::string, MetadataValue>>>>
MetadataRepository::getDocumentPathMetadataBatch(
    const std::vector<std::pair<std::string, int64_t>>& items) {
    using Metadata = std::unordered_map<std::string, MetadataValue>;
    std::vector<std::optional<Metadata>> results(items.size());
    if (!hasDocumentPaths_ || items.empty()) {
        return results;
    }
    return executeReadQuery<std::vector<std::optional<Metadata>>>(
        [&](Database& db) -> Result<std::vector<std::optional<Metadata>>> {
            static constexpr const char* kSql =
                "SELECT metadata_json FROM document_path_heads WHERE file_path = ? AND "
                "document_id = ? AND deleted = 0";
            YAMS_TRY_UNWRAP(statement, db.prepareCached(kSql));
            for (std::size_t i = 0; i < items.size(); ++i) {
                const auto& [path, documentId] = items[i];
                YAMS_TRY(statement->reset());
                YAMS_TRY(statement->clearBindings());
                // Fast path: callers such as DocumentService::list pass stored file_path values
                // that are already normalized, avoiding per-row realpath() syscalls and hashing.
                YAMS_TRY(statement->bindAll(path, documentId));
                YAMS_TRY_UNWRAP(row, statement->step());
                if (!row) {
                    const auto normalized = normalizeStoredPath(path);
                    if (normalized != path) {
                        YAMS_TRY(statement->reset());
                        YAMS_TRY(statement->clearBindings());
                        YAMS_TRY(statement->bindAll(normalized, documentId));
                        YAMS_TRY_UNWRAP(retryRow, statement->step());
                        row = retryRow;
                    }
                }
                if (!row) {
                    continue;
                }
                const auto values = nlohmann::json::parse(statement->getString(0), nullptr, false);
                if (!values.is_object()) {
                    return Error{ErrorCode::InvalidData, "Invalid per-path metadata for " + path};
                }
                Metadata parsed;
                parsed.reserve(values.size());
                for (const auto& [key, value] : values.items()) {
                    if (!value.is_string()) {
                        return Error{ErrorCode::InvalidData,
                                     "Invalid per-path metadata value for " + path};
                    }
                    parsed.emplace(key, MetadataValue(value.get<std::string>()));
                }
                results[i] = std::move(parsed);
            }
            return results;
        });
}

Result<void> MetadataRepository::applyDocumentPathMetadata(
    int64_t documentId,
    const std::vector<std::pair<std::string, std::optional<std::string>>>& changes) {
    if (!hasDocumentPaths_ || changes.empty())
        return {};
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        return repository::runImmediateTransaction(db, [&]() -> Result<void> {
            return repository::applyDocumentPathMetadataInTransaction(db, documentId, changes,
                                                                      hasExpiresAt_);
        });
    });
    if (result) {
        for (const auto& [k, v] : changes) {
            if (v) {
                noteMetadataKeyWritten(k);
            }
        }
        hasHistoricalPathVersions_.store(true, std::memory_order_release);
        bumpChangeSequence(1);
    }
    return result;
}

Result<void> MetadataRepository::setDocumentPathName(int64_t documentId, const std::string& path,
                                                     const std::string& fileName,
                                                     const std::string& fileExtension) {
    if (!hasDocumentPaths_)
        return {};
    const auto normalized = normalizeStoredPath(path);
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        auto update = db.prepare("UPDATE document_path_heads SET file_name = ?, file_extension = ? "
                                 "WHERE document_id = ? AND file_path = ? AND deleted = 0");
        if (!update)
            return update.error();
        YAMS_TRY(update.value().bindAll(fileName, fileExtension, documentId, normalized));
        return update.value().execute();
    });
    if (result) {
        bumpChangeSequence(1);
        invalidatePathCache(normalized);
    }
    return result;
}

Result<bool> MetadataRepository::isDocumentImmutable(int64_t documentId) {
    if (documentId <= 0) {
        return false;
    }
    return executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();
        if (hasExpiresAt_) {
            const char* expSql = hasDocumentPaths_
                                     ? "SELECT expires_at FROM main.documents WHERE id = ? LIMIT 1"
                                     : "SELECT expires_at FROM documents WHERE id = ? LIMIT 1";
            YAMS_TRY_UNWRAP(expStmt, db.prepareCached(expSql));
            YAMS_TRY(expStmt->reset());
            YAMS_TRY(expStmt->clearBindings());
            YAMS_TRY(expStmt->bind(1, documentId));
            YAMS_TRY_UNWRAP(hasDoc, expStmt->step());
            if (hasDoc && !expStmt->isNull(0) && expStmt->getInt64(0) <= nowEpoch) {
                return false;
            }
        }
        if (hasDocumentPaths_) {
            YAMS_TRY_UNWRAP(headStmt,
                            db.prepareCached("SELECT metadata_json FROM document_path_heads "
                                             "WHERE document_id = ? AND deleted = 0"));
            YAMS_TRY(headStmt->reset());
            YAMS_TRY(headStmt->clearBindings());
            YAMS_TRY(headStmt->bind(1, documentId));
            while (true) {
                YAMS_TRY_UNWRAP(hasRow, headStmt->step());
                if (!hasRow) {
                    break;
                }
                if (!headStmt->isNull(0)) {
                    const auto parsed =
                        nlohmann::json::parse(headStmt->getString(0), nullptr, false);
                    if (parsed.is_object()) {
                        auto it = parsed.find(std::string(kImmutableMetadataKey));
                        if (it != parsed.end() && it->is_string() &&
                            it->get<std::string>() == "1") {
                            return true;
                        }
                    }
                }
            }
        }
        YAMS_TRY_UNWRAP(metaStmt,
                        db.prepareCached("SELECT value FROM metadata WHERE document_id = ? AND "
                                         "key = 'yams:immutable' LIMIT 1"));
        YAMS_TRY(metaStmt->reset());
        YAMS_TRY(metaStmt->clearBindings());
        YAMS_TRY(metaStmt->bind(1, documentId));
        YAMS_TRY_UNWRAP(hasMeta, metaStmt->step());
        if (hasMeta && !metaStmt->isNull(0) && metaStmt->getString(0) == "1") {
            return true;
        }
        return false;
    });
}

Result<bool> MetadataRepository::isPathImmutable(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    if (!hasActivePathProtections_.load(std::memory_order_acquire)) {
        return false;
    }
    const auto derived = computePathDerivedValues(path);
    std::vector<std::string> candidatePaths;
    auto addCandidate = [&](std::string c) {
        if (!c.empty() &&
            std::find(candidatePaths.begin(), candidatePaths.end(), c) == candidatePaths.end()) {
            candidatePaths.push_back(std::move(c));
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

    auto headCheck =
        executeReadQuery<std::optional<bool>>([&](Database& db) -> Result<std::optional<bool>> {
            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
            if (hasDocumentPaths_) {
                const char* headSql =
                    hasExpiresAt_ ? "SELECT h.deleted, h.metadata_json, d.expires_at "
                                    "FROM document_path_heads h "
                                    "LEFT JOIN main.documents d ON d.id = h.document_id "
                                    "WHERE h.file_path = ? LIMIT 1"
                                  : "SELECT h.deleted, h.metadata_json, NULL "
                                    "FROM document_path_heads h WHERE h.file_path = ? LIMIT 1";
                YAMS_TRY_UNWRAP(headStmt, db.prepareCached(headSql));
                for (const auto& candidate : candidatePaths) {
                    YAMS_TRY(headStmt->reset());
                    YAMS_TRY(headStmt->clearBindings());
                    YAMS_TRY(headStmt->bind(1, candidate));
                    YAMS_TRY_UNWRAP(hasRow, headStmt->step());
                    if (hasRow) {
                        if (headStmt->getInt(0) != 0) {
                            return std::optional<bool>{false};
                        }
                        if (hasExpiresAt_ && !headStmt->isNull(2) &&
                            headStmt->getInt64(2) <= nowEpoch) {
                            return std::optional<bool>{false};
                        }
                        if (!headStmt->isNull(1)) {
                            const auto parsed =
                                nlohmann::json::parse(headStmt->getString(1), nullptr, false);
                            if (parsed.is_object()) {
                                auto it = parsed.find(std::string(kImmutableMetadataKey));
                                if (it != parsed.end() && it->is_string() &&
                                    it->get<std::string>() == "1") {
                                    return std::optional<bool>{true};
                                }
                            }
                        }
                        return std::optional<bool>{false};
                    }
                }
            }
            return std::optional<bool>{std::nullopt};
        });
    if (!headCheck) {
        return headCheck.error();
    }
    if (headCheck.value().has_value()) {
        return *headCheck.value();
    }
    if (!hasLegacyPathlessDocs_.load(std::memory_order_acquire)) {
        return false;
    }
    auto legacyDoc = findDocumentByExactPath(path);
    if (!legacyDoc) {
        return legacyDoc.error();
    }
    if (!legacyDoc.value().has_value()) {
        return false;
    }
    return isDocumentImmutable(legacyDoc.value()->id);
}

Result<bool> MetadataRepository::hasActivePathProtection(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    if (!hasActivePathProtections_.load(std::memory_order_acquire)) {
        return false;
    }
    const auto derived = computePathDerivedValues(path);
    std::vector<std::string> candidatePaths;
    auto addCandidate = [&](std::string c) {
        if (!c.empty() &&
            std::find(candidatePaths.begin(), candidatePaths.end(), c) == candidatePaths.end()) {
            candidatePaths.push_back(std::move(c));
        }
    };
    addCandidate(derived.normalizedPath);
    addCandidate(path);
    if (!derived.normalizedPath.empty() && derived.normalizedPath.front() != '/') {
        addCandidate("/" + derived.normalizedPath);
    }

    auto headCheck =
        executeReadQuery<std::optional<bool>>([&](Database& db) -> Result<std::optional<bool>> {
            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
            if (hasDocumentPaths_) {
                const char* headSql =
                    hasExpiresAt_ ? "SELECT h.deleted, h.metadata_json, d.expires_at "
                                    "FROM document_path_heads h "
                                    "LEFT JOIN main.documents d ON d.id = h.document_id "
                                    "WHERE h.file_path = ? LIMIT 1"
                                  : "SELECT h.deleted, h.metadata_json, NULL "
                                    "FROM document_path_heads h WHERE h.file_path = ? LIMIT 1";
                YAMS_TRY_UNWRAP(headStmt, db.prepareCached(headSql));
                for (const auto& candidate : candidatePaths) {
                    YAMS_TRY(headStmt->reset());
                    YAMS_TRY(headStmt->clearBindings());
                    YAMS_TRY(headStmt->bind(1, candidate));
                    YAMS_TRY_UNWRAP(hasRow, headStmt->step());
                    if (hasRow) {
                        if (headStmt->getInt(0) != 0) {
                            return std::optional<bool>{false};
                        }
                        if (hasExpiresAt_ && !headStmt->isNull(2) &&
                            headStmt->getInt64(2) <= nowEpoch) {
                            return std::optional<bool>{false};
                        }
                        if (!headStmt->isNull(1)) {
                            const auto parsed =
                                nlohmann::json::parse(headStmt->getString(1), nullptr, false);
                            if (parsed.is_object()) {
                                auto immIt = parsed.find(std::string(kImmutableMetadataKey));
                                if (immIt != parsed.end() && immIt->is_string() &&
                                    immIt->get<std::string>() == "1") {
                                    return std::optional<bool>{true};
                                }
                                auto lockIt = parsed.find(std::string(kLockedKeysMetadataKey));
                                if (lockIt != parsed.end() && lockIt->is_string() &&
                                    !lockIt->get<std::string>().empty()) {
                                    return std::optional<bool>{true};
                                }
                            }
                        }
                        return std::optional<bool>{false};
                    }
                }
            }
            return std::optional<bool>{std::nullopt};
        });
    if (!headCheck) {
        return headCheck.error();
    }
    if (headCheck.value().has_value()) {
        return *headCheck.value();
    }
    if (!hasLegacyPathlessDocs_.load(std::memory_order_acquire)) {
        return false;
    }
    auto legacyDoc = findDocumentByExactPath(path);
    if (!legacyDoc || !legacyDoc.value().has_value()) {
        return false;
    }
    const int64_t docId = legacyDoc.value()->id;
    return executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        YAMS_TRY_UNWRAP(protStmt,
                        db.prepareCached("SELECT 1 FROM metadata WHERE document_id = ? "
                                         "AND ((key = 'yams:immutable' AND value = '1') "
                                         "OR (key = 'yams:locked_keys' AND value != '')) LIMIT 1"));
        YAMS_TRY(protStmt->reset());
        YAMS_TRY(protStmt->clearBindings());
        YAMS_TRY(protStmt->bind(1, docId));
        return protStmt->step();
    });
}

} // namespace yams::metadata
