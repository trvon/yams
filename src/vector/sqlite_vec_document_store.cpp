#include "sqlite_vec_backend_internal.h"

#include <yams/common/time_utils.h>

#include <algorithm>
#include <cstring>

#include <spdlog/spdlog.h>

namespace yams::vector {

Result<void> SqliteVecBackend::Impl::insertVector(const VectorRecord& record) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert vector"); !owner) {
        return owner;
    }

    auto rowid_result = insertVectorUnlocked(record);
    if (!rowid_result) {
        return rowid_result.error();
    }

    int64_t rowid = rowid_result.value();
    (void)rowid;
    const size_t record_dim = record.embedding.size();
    query_dim_counts_[record_dim] += 1;
    if (usesVec0SearchEngine()) {
        markVec0DimDirtyUnlocked(record_dim);
    }
    if (usesSimeonPqSearchEngine()) {
        markSimeonPqDimDirtyUnlocked(record_dim);
    }

    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::insertVectorsBatch(const std::vector<VectorRecord>& records) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert vector batch"); !owner) {
        return owner;
    }
    if (in_transaction_) {
        return Error{ErrorCode::InvalidState,
                     "Batch insertion cannot start inside an explicit transaction"};
    }

    if (records.empty()) {
        return Result<void>{};
    }

    if (!stmt_insert_ || !stmt_get_rowid_ || !stmt_select_by_chunk_id_ ||
        !stmt_delete_by_chunk_id_) {
        prepareStatements();
    }
    if (!stmt_insert_ || !stmt_get_rowid_ || !stmt_select_by_chunk_id_ ||
        !stmt_delete_by_chunk_id_) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare batch insert statements"};
    }

    // Begin transaction with libsql-aware retry logic
    if (!detail::beginTransactionWithRetry(db_)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
    }

    std::vector<int64_t> rowids(records.size(), -1);
    std::vector<std::optional<size_t>> old_dims(records.size(), std::nullopt);
    std::vector<std::optional<int64_t>> old_rowids(records.size(), std::nullopt);
    std::unordered_set<size_t> vec0_affected_dims;

    std::vector<size_t> unique_indices;
    unique_indices.reserve(records.size());
    std::unordered_map<std::string, size_t> chunk_to_pos;
    chunk_to_pos.reserve(records.size());

    size_t skipped_duplicates = 0;
    for (size_t i = 0; i < records.size(); ++i) {
        const auto& record = records[i];
        auto it = chunk_to_pos.find(record.chunk_id);
        if (it == chunk_to_pos.end()) {
            chunk_to_pos.emplace(record.chunk_id, unique_indices.size());
            unique_indices.push_back(i);
        } else {
            unique_indices[it->second] = i; // last write wins
            ++skipped_duplicates;
        }
    }

    size_t skipped_existing = 0;
    size_t inserted_count = 0;
    size_t updated_existing = 0;

    for (size_t idx : unique_indices) {
        const auto& record = records[idx];
        auto existing_rowid = getRowidByChunkIdUnlocked(record.chunk_id);
        if (existing_rowid) {
            if (!detail::updateOnDuplicateEnabled()) {
                ++skipped_existing;
                continue;
            }

            auto old_record = getVectorByChunkIdUnlocked(record.chunk_id);
            if (old_record) {
                old_dims[idx] = !old_record->embedding.empty() ? old_record->embedding.size()
                                                               : old_record->embedding_dim;
                old_rowids[idx] = existing_rowid;
                if (old_dims[idx]) {
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    vec0_affected_dims.insert(*old_dims[idx]);
                }
            }

            if (!stmt_delete_by_chunk_id_) {
                (void)detail::execWithRetry(db_, "ROLLBACK");
                return Error{ErrorCode::DatabaseError,
                             "Delete statement not prepared during batch replacement: " +
                                 std::string(sqlite3_errmsg(db_))};
            }
            {
                sqlite3_reset(stmt_delete_by_chunk_id_);
                detail::StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
                sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, record.chunk_id.c_str(), -1,
                                  SQLITE_TRANSIENT);
                if (const int rc = detail::stepWithRetry(stmt_delete_by_chunk_id_);
                    rc != SQLITE_DONE) {
                    (void)detail::execWithRetry(db_, "ROLLBACK");
                    return Error{ErrorCode::DatabaseError,
                                 "Failed to replace existing vector in batch: " +
                                     std::string(sqlite3_errmsg(db_))};
                }
            }

            auto rowid_result = insertVectorUnlocked(record);
            if (!rowid_result) {
                detail::execWithRetry(db_, "ROLLBACK");
                return rowid_result.error();
            }
            rowids[idx] = rowid_result.value();
            size_t new_dim =
                !record.embedding.empty() ? record.embedding.size() : record.embedding_dim;
            if (new_dim > 0) {
                vec0_affected_dims.insert(new_dim);
            }
            ++updated_existing;
            continue;
        }

        auto rowid_result = insertVectorUnlocked(record);
        if (!rowid_result) {
            detail::execWithRetry(db_, "ROLLBACK");
            return rowid_result.error();
        }
        rowids[idx] = rowid_result.value();
        size_t new_dim = !record.embedding.empty() ? record.embedding.size() : record.embedding_dim;
        if (new_dim > 0) {
            vec0_affected_dims.insert(new_dim);
        }
        ++inserted_count;
    }

    // Commit transaction with retry
    if (!detail::execWithRetry(db_, "COMMIT")) {
        const std::string commitError = sqlite3_errmsg(db_);
        const bool rolledBack = detail::execWithRetry(db_, "ROLLBACK");
        return Error{ErrorCode::DatabaseError,
                     "Failed to commit vector batch transaction: " + commitError +
                         (rolledBack ? "" : "; rollback also failed")};
    }

    if (usesVec0SearchEngine()) {
        markVec0DimsDirtyUnlocked(vec0_affected_dims);
    }
    if (usesSimeonPqSearchEngine()) {
        markSimeonPqDimsDirtyUnlocked(vec0_affected_dims);
    }

    for (size_t idx : unique_indices) {
        if (rowids[idx] >= 0) {
            if (old_dims[idx].has_value()) {
                auto oldIt = query_dim_counts_.find(*old_dims[idx]);
                if (oldIt != query_dim_counts_.end() && oldIt->second > 0) {
                    --oldIt->second;
                }
            }
            const size_t effectiveDim = !records[idx].embedding.empty()
                                            ? records[idx].embedding.size()
                                            : records[idx].embedding_dim;
            if (effectiveDim > 0) {
                query_dim_counts_[effectiveDim] += 1;
            }
        }
    }

    if (skipped_existing > 0 || skipped_duplicates > 0 || updated_existing > 0) {
        spdlog::debug(
            "[VectorDB] Batch summary: inserted={}, updated_existing={}, skipped_existing={}, "
            "skipped_duplicates={}",
            inserted_count, updated_existing, skipped_existing, skipped_duplicates);
    }

    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::updateVector(const std::string& chunk_id,
                                                  const VectorRecord& record) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("update vector"); !owner) {
        return owner;
    }

    if (!stmt_get_rowid_ || !stmt_select_by_chunk_id_ || !stmt_delete_by_chunk_id_ ||
        !stmt_insert_) {
        prepareStatements();
    }
    if (!stmt_get_rowid_ || !stmt_select_by_chunk_id_ || !stmt_delete_by_chunk_id_ ||
        !stmt_insert_) {
        return Error{ErrorCode::DatabaseError,
                     "Update vector statements not prepared: " + std::string(sqlite3_errmsg(db_))};
    }

    // Get existing rowid
    auto rowid_opt = getRowidByChunkIdUnlocked(chunk_id);
    if (!rowid_opt) {
        return Error{ErrorCode::NotFound, "Vector not found: " + chunk_id};
    }

    int64_t old_rowid = *rowid_opt;

    // Get old dimension before deleting (need to know which search index to update).
    // Use embedding_dim when embedding blob is absent (quantized-primary mode).
    std::optional<size_t> old_dim;
    auto old_record = getVectorByChunkIdUnlocked(chunk_id);
    if (old_record) {
        old_dim = !old_record->embedding.empty() ? old_record->embedding.size()
                                                 : old_record->embedding_dim;
    }

    if (!detail::execWithRetry(db_, "SAVEPOINT yams_update_vector")) {
        return Error{ErrorCode::DatabaseError, "Failed to begin atomic vector replacement: " +
                                                   std::string(sqlite3_errmsg(db_))};
    }
    const auto rollbackReplacement = [&] {
        (void)detail::execWithRetry(db_, "ROLLBACK TO yams_update_vector");
        (void)detail::execWithRetry(db_, "RELEASE yams_update_vector");
    };

    // Delete old record inside the savepoint.
    {
        sqlite3_reset(stmt_delete_by_chunk_id_);
        detail::StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
        sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, chunk_id.c_str(), -1, SQLITE_TRANSIENT);
        if (const int rc = detail::stepWithRetry(stmt_delete_by_chunk_id_); rc != SQLITE_DONE) {
            const std::string error = sqlite3_errmsg(db_);
            rollbackReplacement();
            return Error{ErrorCode::DatabaseError,
                         "Failed to delete vector during replacement: " + error};
        }
    }

    // Insert new record
    auto rowid_result = insertVectorUnlocked(record);
    if (!rowid_result) {
        rollbackReplacement();
        return rowid_result.error();
    }
    if (!detail::execWithRetry(db_, "RELEASE yams_update_vector")) {
        const std::string error = sqlite3_errmsg(db_);
        rollbackReplacement();
        return Error{ErrorCode::DatabaseError,
                     "Failed to commit atomic vector replacement: " + error};
    }

    (void)old_rowid;
    (void)rowid_result.value();
    size_t new_dim = !record.embedding.empty()
                         ? record.embedding.size()
                         : (record.embedding_dim > 0 ? record.embedding_dim : 0);

    if (old_dim) {
        auto oldIt = query_dim_counts_.find(*old_dim);
        if (oldIt != query_dim_counts_.end() && oldIt->second > 0) {
            --oldIt->second;
        }
    }
    query_dim_counts_[new_dim] += 1;
    if (usesVec0SearchEngine()) {
        if (old_dim) {
            markVec0DimDirtyUnlocked(*old_dim);
        }
        markVec0DimDirtyUnlocked(new_dim);
    }
    if (usesSimeonPqSearchEngine()) {
        if (old_dim) {
            markSimeonPqDimDirtyUnlocked(*old_dim);
        }
        markSimeonPqDimDirtyUnlocked(new_dim);
    }

    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::deleteVector(const std::string& chunk_id) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("delete vector"); !owner) {
        return owner;
    }

    if (!stmt_get_rowid_ || !stmt_select_by_chunk_id_ || !stmt_delete_by_chunk_id_) {
        prepareStatements();
    }
    if (!stmt_get_rowid_ || !stmt_select_by_chunk_id_ || !stmt_delete_by_chunk_id_) {
        return Error{ErrorCode::DatabaseError,
                     "Delete vector statements not prepared: " + std::string(sqlite3_errmsg(db_))};
    }

    // Get rowid and dimension first
    auto rowid_opt = getRowidByChunkIdUnlocked(chunk_id);
    if (!rowid_opt) {
        return Result<void>{}; // Not found is OK for delete
    }

    int64_t rowid = *rowid_opt;

    // Get dimension before deleting (use embedding_dim when blob is absent)
    std::optional<size_t> dim;
    auto record = getVectorByChunkIdUnlocked(chunk_id);
    if (record) {
        dim = !record->embedding.empty() ? record->embedding.size() : record->embedding_dim;
    }

    // Delete from SQLite
    {
        sqlite3_reset(stmt_delete_by_chunk_id_);
        detail::StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
        sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, chunk_id.c_str(), -1, SQLITE_TRANSIENT);
        if (const int rc = detail::stepWithRetry(stmt_delete_by_chunk_id_); rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to delete vector: " + std::string(sqlite3_errmsg(db_))};
        }
    }

    if (dim && *dim > 0) {
        auto dimIt = query_dim_counts_.find(*dim);
        if (dimIt != query_dim_counts_.end() && dimIt->second > 0) {
            --dimIt->second;
        }
        if (usesVec0SearchEngine()) {
            markVec0DimDirtyUnlocked(*dim);
        }
        if (usesSimeonPqSearchEngine()) {
            markSimeonPqDimDirtyUnlocked(*dim);
        }
    }

    (void)rowid;
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::deleteVectorsByDocument(const std::string& document_hash) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("delete document vectors"); !owner) {
        return owner;
    }

    // Get all rowids and their effective dimensions for this document (falling back to
    // validated BLOB length for legacy rows where embedding_dim IS NULL or <= 0).
    std::vector<std::pair<int64_t, size_t>> rowid_dims; // (rowid, dimension)
    static constexpr const char* kQuerySql =
        "SELECT rowid, "
        "CASE "
        "WHEN embedding_dim IS NOT NULL AND embedding_dim > 0 THEN embedding_dim "
        "WHEN embedding IS NOT NULL AND LENGTH(embedding) >= 4 "
        "AND (LENGTH(embedding) % 4) = 0 THEN LENGTH(embedding) / 4 "
        "ELSE 0 END "
        "FROM vectors WHERE document_hash = ?";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kQuerySql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare document-vector deletion: " +
                                                   std::string(sqlite3_errmsg(db_))};
    }
    int queryRc = SQLITE_OK;
    std::string queryErr;
    {
        detail::StmtFinalizeGuard finalize(stmt);
        sqlite3_bind_text(stmt, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
        while ((queryRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            int64_t rowid = sqlite3_column_int64(stmt, 0);
            int64_t dim = sqlite3_column_int64(stmt, 1);
            if (dim > 0) {
                rowid_dims.emplace_back(rowid, static_cast<size_t>(dim));
            }
        }
        if (queryRc != SQLITE_DONE) {
            queryErr = sqlite3_errmsg(db_);
        }
    }
    if (queryRc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to read document vectors before deletion: " + queryErr};
    }

    // Delete from SQLite
    if (!stmt_delete_by_doc_) {
        prepareStatements();
    }
    if (!stmt_delete_by_doc_) {
        return Error{ErrorCode::DatabaseError, "Delete document vectors statement not prepared: " +
                                                   std::string(sqlite3_errmsg(db_))};
    }
    {
        sqlite3_reset(stmt_delete_by_doc_);
        detail::StmtResetGuard deleteGuard(stmt_delete_by_doc_);
        sqlite3_bind_text(stmt_delete_by_doc_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
        if (const int rc = detail::stepWithRetry(stmt_delete_by_doc_); rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to delete document vectors: " + std::string(sqlite3_errmsg(db_))};
        }
    }

    std::unordered_set<size_t> affectedDims;
    for (const auto& [_, dim] : rowid_dims) {
        auto dimIt = query_dim_counts_.find(dim);
        if (dimIt != query_dim_counts_.end() && dimIt->second > 0) {
            --dimIt->second;
        }
        affectedDims.insert(dim);
    }
    if (usesVec0SearchEngine()) {
        markVec0DimsDirtyUnlocked(affectedDims);
    }
    if (usesSimeonPqSearchEngine()) {
        markSimeonPqDimsDirtyUnlocked(affectedDims);
    }

    return Result<void>{};
}

Result<std::optional<VectorRecord>> SqliteVecBackend::Impl::getVector(const std::string& chunk_id) {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    return getVectorByChunkIdUnlocked(chunk_id);
}

Result<std::map<std::string, VectorRecord>>
SqliteVecBackend::Impl::getVectorsBatch(const std::vector<std::string>& chunk_ids) {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::map<std::string, VectorRecord> results;

    for (const auto& chunk_id : chunk_ids) {
        auto record_opt = getVectorByChunkIdUnlocked(chunk_id);
        if (record_opt) {
            results[chunk_id] = std::move(*record_opt);
        }
    }

    return results;
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::Impl::getVectorsByDocument(const std::string& document_hash) {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::vector<VectorRecord> results;

    if (stmt_select_by_doc_) {
        std::lock_guard stmt_lock(stmt_mutex_);
        sqlite3_reset(stmt_select_by_doc_);
        detail::StmtResetGuard guard(stmt_select_by_doc_);
        sqlite3_bind_text(stmt_select_by_doc_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);

        while (sqlite3_step(stmt_select_by_doc_) == SQLITE_ROW) {
            results.push_back(recordFromStatement(stmt_select_by_doc_));
        }
    }

    return results;
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::Impl::getVectorsPage(std::string_view afterDocumentHash,
                                       std::string_view afterChunkId, std::size_t limit) {
    if (limit == 0) {
        return Error{ErrorCode::InvalidArgument, "vector page limit must be positive"};
    }

    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    static constexpr const char* kSelectPage = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
   start_offset, end_offset, metadata,
   model_id, model_version, embedding_version, content_hash,
   created_at, embedded_at, is_stale, level,
   source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors
WHERE document_hash > ?1 OR (document_hash = ?1 AND chunk_id > ?2)
ORDER BY document_hash ASC, chunk_id ASC
LIMIT ?3
)sql";

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSelectPage, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"prepare getVectorsPage: "} + sqlite3_errmsg(db_)};
    }
    sqlite3_bind_text(stmt, 1, afterDocumentHash.data(), static_cast<int>(afterDocumentHash.size()),
                      SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, afterChunkId.data(), static_cast<int>(afterChunkId.size()),
                      SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 3, static_cast<sqlite3_int64>(limit));

    std::vector<VectorRecord> results;
    int rc = SQLITE_ROW;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        results.push_back(recordFromStatement(stmt));
    }
    sqlite3_finalize(stmt);
    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"getVectorsPage iteration failed: "} + sqlite3_errmsg(db_)};
    }
    return results;
}

Result<std::unordered_map<std::string, VectorRecord>>
SqliteVecBackend::Impl::getDocumentLevelVectorsAll() {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    static constexpr const char* kSelectAllDocLevel = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
   start_offset, end_offset, metadata,
   model_id, model_version, embedding_version, content_hash,
   created_at, embedded_at, is_stale, level,
   source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors WHERE level = ?
)sql";

    std::unordered_map<std::string, VectorRecord> results;

    std::lock_guard stmt_lock(stmt_mutex_);
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSelectAllDocLevel, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"prepare getDocumentLevelVectorsAll: "} + sqlite3_errmsg(db_)};
    }
    sqlite3_bind_int(stmt, 1, static_cast<int>(EmbeddingLevel::DOCUMENT));

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        auto record = recordFromStatement(stmt);
        auto hash = record.document_hash;
        if (!hash.empty()) {
            results.emplace(std::move(hash), std::move(record));
        }
    }
    lock.unlock();
    sqlite3_finalize(stmt);

    return results;
}

Result<size_t> SqliteVecBackend::Impl::forEachDocumentLevelVector(
    const std::function<bool(VectorRecord&&)>& visitor) {
    if (!visitor) {
        return Error{ErrorCode::InvalidArgument, "forEachDocumentLevelVector visitor is empty"};
    }

    // Buffer bounded keyset-paginated pages along idx_vectors_level(level, document_hash)
    // (implicitly (level, document_hash, rowid)) under shared_lock(mutex_) using a local
    // statement (no stmt_mutex_), then release all locks before invoking `visitor`
    // so re-entrant reader/writer/close calls never deadlock.
    static constexpr std::size_t kPageSize = 256;
    static constexpr const char* kSelectDocLevelFirstPage = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
   start_offset, end_offset, metadata,
   model_id, model_version, embedding_version, content_hash,
   created_at, embedded_at, is_stale, level,
   source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors
WHERE level = ?1
ORDER BY document_hash ASC, rowid ASC
LIMIT ?2
)sql";
    static constexpr const char* kSelectDocLevelNextPage = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
   start_offset, end_offset, metadata,
   model_id, model_version, embedding_version, content_hash,
   created_at, embedded_at, is_stale, level,
   source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors
WHERE level = ?1 AND (document_hash, rowid) > (?2, ?3)
ORDER BY document_hash ASC, rowid ASC
LIMIT ?4
)sql";

    size_t delivered = 0;
    std::string lastDocHash;
    int64_t lastRowid = 0;
    bool hasCursor = false;

    while (true) {
        std::vector<VectorRecord> page;
        page.reserve(kPageSize);
        std::size_t rawRowsFetched = 0;

        {
            std::shared_lock lock(mutex_);
            if (!db_) {
                return Error{ErrorCode::NotInitialized, "Database not initialized"};
            }

            const char* sql = hasCursor ? kSelectDocLevelNextPage : kSelectDocLevelFirstPage;
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
                return Error{ErrorCode::DatabaseError,
                             std::string{"prepare forEachDocumentLevelVector: "} +
                                 sqlite3_errmsg(db_)};
            }
            detail::StmtFinalizeGuard finalize(stmt);

            sqlite3_bind_int(stmt, 1, static_cast<int>(EmbeddingLevel::DOCUMENT));
            if (hasCursor) {
                sqlite3_bind_text(stmt, 2, lastDocHash.data(), static_cast<int>(lastDocHash.size()),
                                  SQLITE_TRANSIENT);
                sqlite3_bind_int64(stmt, 3, lastRowid);
                sqlite3_bind_int64(stmt, 4, static_cast<sqlite3_int64>(kPageSize));
            } else {
                sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(kPageSize));
            }

            int rc = SQLITE_OK;
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                const int64_t rowid = sqlite3_column_int64(stmt, 0);
                const char* docHashTxt =
                    reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
                lastDocHash = docHashTxt ? docHashTxt : "";
                lastRowid = rowid;
                hasCursor = true;
                ++rawRowsFetched;

                auto record = recordFromStatement(stmt);
                if (record.document_hash.empty()) {
                    continue;
                }
                page.push_back(std::move(record));
            }
            if (rc != SQLITE_DONE) {
                return Error{ErrorCode::DatabaseError,
                             std::string{"forEachDocumentLevelVector iteration failed: "} +
                                 sqlite3_errmsg(db_)};
            }
        }

        for (auto& record : page) {
            ++delivered;
            if (!visitor(std::move(record))) {
                return delivered;
            }
        }

        if (rawRowsFetched < kPageSize) {
            break;
        }
    }

    return delivered;
}

Result<bool> SqliteVecBackend::Impl::hasEmbedding(const std::string& document_hash) {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    // Lazily prepare statements if not yet done (e.g., when opening existing DB)
    if (!stmt_has_embedding_) {
        lock.unlock();
        std::unique_lock write_lock(mutex_);
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (!stmt_has_embedding_) {
            prepareStatements();
        }
        write_lock.unlock();
        lock.lock();
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
    }

    if (stmt_has_embedding_) {
        std::lock_guard stmt_lock(stmt_mutex_);
        sqlite3_reset(stmt_has_embedding_);
        detail::StmtResetGuard guard(stmt_has_embedding_);
        sqlite3_bind_text(stmt_has_embedding_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);

        return sqlite3_step(stmt_has_embedding_) == SQLITE_ROW;
    }

    return false;
}

Result<std::unordered_set<std::string>> SqliteVecBackend::Impl::getEmbeddedDocumentHashes() {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::unordered_set<std::string> hashes;
    const char* sql = "SELECT DISTINCT document_hash FROM vectors";
    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to prepare getEmbeddedDocumentHashes: ") +
                         sqlite3_errmsg(db_)};
    }

    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char* hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
        if (hash) {
            hashes.emplace(hash);
        }
    }
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     std::string("getEmbeddedDocumentHashes iteration failed: ") +
                         sqlite3_errmsg(db_)};
    }

    return hashes;
}

Result<std::vector<std::string>>
SqliteVecBackend::Impl::getStaleEmbeddings(const std::string& modelId,
                                           const std::string& modelVersion) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    static constexpr const char* kSql = R"sql(
SELECT chunk_id
FROM vectors
WHERE is_stale = 1
  AND (?1 = '' OR model_id = ?1)
  AND (?2 = '' OR model_version = ?2)
ORDER BY embedded_at DESC, rowid ASC
)sql";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare stale embedding query: "} +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, modelId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, modelVersion.c_str(), -1, SQLITE_TRANSIENT);

    std::vector<std::string> chunkIds;
    int rc = SQLITE_OK;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const char* chunkId = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
        if (chunkId != nullptr) {
            chunkIds.emplace_back(chunkId);
        }
    }
    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to read stale embeddings: "} + sqlite3_errmsg(db_)};
    }
    return chunkIds;
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::Impl::getEmbeddingsByVersion(const std::string& modelVersion, size_t limit) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    static constexpr const char* kSql = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
   start_offset, end_offset, metadata,
   model_id, model_version, embedding_version, content_hash,
   created_at, embedded_at, is_stale, level,
   source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors
WHERE model_version = ?1
ORDER BY embedded_at DESC, rowid ASC
LIMIT ?2
)sql";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare embedding version query: "} +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, modelVersion.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(limit));

    std::vector<VectorRecord> records;
    records.reserve(limit);
    int rc = SQLITE_OK;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        records.push_back(recordFromStatement(stmt));
    }
    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to read embeddings by version: "} + sqlite3_errmsg(db_)};
    }
    return records;
}

Result<void> SqliteVecBackend::Impl::markAsStale(const std::string& chunkId) {
    std::unique_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("mark vector as stale"); !owner) {
        return owner;
    }

    sqlite3_stmt* existsStmt = nullptr;
    static constexpr const char* kExistsSql = "SELECT 1 FROM vectors WHERE chunk_id = ? LIMIT 1";
    if (sqlite3_prepare_v2(db_, kExistsSql, -1, &existsStmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare stale existence query: "} +
                         sqlite3_errmsg(db_)};
    }
    {
        detail::StmtFinalizeGuard finalize(existsStmt);
        sqlite3_bind_text(existsStmt, 1, chunkId.c_str(), -1, SQLITE_TRANSIENT);
        const int rc = sqlite3_step(existsStmt);
        if (rc == SQLITE_DONE) {
            return Error{ErrorCode::NotFound, "Vector not found for chunk_id: " + chunkId};
        }
        if (rc != SQLITE_ROW) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to read stale embedding target: "} +
                             sqlite3_errmsg(db_)};
        }
    }

    sqlite3_stmt* updateStmt = nullptr;
    static constexpr const char* kUpdateSql = "UPDATE vectors SET is_stale = 1 WHERE chunk_id = ?";
    if (sqlite3_prepare_v2(db_, kUpdateSql, -1, &updateStmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare stale update statement: "} +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(updateStmt);
    sqlite3_bind_text(updateStmt, 1, chunkId.c_str(), -1, SQLITE_TRANSIENT);
    if (const int rc = detail::stepWithRetry(updateStmt); rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to mark vector as stale: "} + sqlite3_errmsg(db_)};
    }
    return {};
}

Result<size_t> SqliteVecBackend::Impl::getVectorCount() {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::lock_guard stmt_lock(stmt_mutex_);
    if (stmt_count_) {
        sqlite3_reset(stmt_count_);
        detail::StmtResetGuard guard(stmt_count_);
        if (sqlite3_step(stmt_count_) == SQLITE_ROW) {
            return static_cast<size_t>(sqlite3_column_int64(stmt_count_, 0));
        }
    }

    return size_t{0};
}

Result<VectorDatabaseStats> SqliteVecBackend::Impl::getStats() {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    VectorDatabaseStats stats;
    std::lock_guard stmt_lock(stmt_mutex_);

    // Get vector count
    if (stmt_count_) {
        sqlite3_reset(stmt_count_);
        detail::StmtResetGuard countGuard(stmt_count_);
        if (sqlite3_step(stmt_count_) == SQLITE_ROW) {
            stats.total_vectors = static_cast<size_t>(sqlite3_column_int64(stmt_count_, 0));
        }
    }

    // Get unique document count
    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT COUNT(DISTINCT document_hash) FROM vectors";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            stats.total_documents = static_cast<size_t>(sqlite3_column_int64(stmt, 0));
        }
        sqlite3_finalize(stmt);
    }

    return stats;
}

// Insert vector and return rowid (assumes lock held)
Result<int64_t> SqliteVecBackend::Impl::insertVectorUnlocked(const VectorRecord& record) {
    if (!stmt_insert_) {
        prepareStatements();
    }

    if (!stmt_insert_) {
        return Error{ErrorCode::DatabaseError, "Insert statement not prepared"};
    }

    sqlite3_reset(stmt_insert_);
    detail::StmtResetGuard insertGuard(stmt_insert_);

    // Bind parameters with SQLITE_STATIC + explicit lengths (all buffers outlive
    // stepWithRetry(stmt_insert_) below).
    sqlite3_bind_text(stmt_insert_, 1, record.chunk_id.data(),
                      static_cast<int>(record.chunk_id.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt_insert_, 2, record.document_hash.data(),
                      static_cast<int>(record.document_hash.size()), SQLITE_STATIC);

    sqlite3_bind_blob(stmt_insert_, 3, record.embedding.data(),
                      static_cast<int>(record.embedding.size() * sizeof(float)), SQLITE_STATIC);

    size_t effective_dim =
        record.embedding_dim > 0 ? record.embedding_dim : record.embedding.size();
    sqlite3_bind_int64(stmt_insert_, 4, static_cast<int64_t>(effective_dim));

    sqlite3_bind_text(stmt_insert_, 5, record.content.data(),
                      static_cast<int>(record.content.size()), SQLITE_STATIC);
    sqlite3_bind_int64(stmt_insert_, 6, static_cast<int64_t>(record.start_offset));
    sqlite3_bind_int64(stmt_insert_, 7, static_cast<int64_t>(record.end_offset));

    // Metadata as JSON
    std::string metadata_json = detail::serializeMetadata(record.metadata);
    sqlite3_bind_text(stmt_insert_, 8, metadata_json.data(), static_cast<int>(metadata_json.size()),
                      SQLITE_STATIC);

    sqlite3_bind_text(stmt_insert_, 9, record.model_id.data(),
                      static_cast<int>(record.model_id.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt_insert_, 10, record.model_version.data(),
                      static_cast<int>(record.model_version.size()), SQLITE_STATIC);
    sqlite3_bind_int(stmt_insert_, 11, static_cast<int>(record.embedding_version));
    sqlite3_bind_text(stmt_insert_, 12, record.content_hash_at_embedding.data(),
                      static_cast<int>(record.content_hash_at_embedding.size()), SQLITE_STATIC);

    sqlite3_bind_int64(stmt_insert_, 13, yams::common::timePointToEpochSeconds(record.created_at));
    sqlite3_bind_int64(stmt_insert_, 14, yams::common::timePointToEpochSeconds(record.embedded_at));
    sqlite3_bind_int(stmt_insert_, 15, record.is_stale ? 1 : 0);
    sqlite3_bind_int(stmt_insert_, 16, static_cast<int>(record.level));

    // JSON arrays
    std::string source_chunks_json = detail::serializeStringVector(record.source_chunk_ids);
    sqlite3_bind_text(stmt_insert_, 17, source_chunks_json.data(),
                      static_cast<int>(source_chunks_json.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt_insert_, 18, record.parent_document_hash.data(),
                      static_cast<int>(record.parent_document_hash.size()), SQLITE_STATIC);
    std::string child_hashes_json = detail::serializeStringVector(record.child_document_hashes);
    sqlite3_bind_text(stmt_insert_, 19, child_hashes_json.data(),
                      static_cast<int>(child_hashes_json.size()), SQLITE_STATIC);

    int rc = detail::stepWithRetry(stmt_insert_);
    if (rc != SQLITE_DONE) {
        std::string err = sqlite3_errmsg(db_);
        return Error{ErrorCode::DatabaseError, "Failed to insert vector: " + err};
    }

    return sqlite3_last_insert_rowid(db_);
}

// Get rowid by chunk_id (assumes lock held)
std::optional<int64_t>
SqliteVecBackend::Impl::getRowidByChunkIdUnlocked(const std::string& chunk_id) {
    if (!stmt_get_rowid_) {
        return std::nullopt;
    }

    sqlite3_reset(stmt_get_rowid_);
    detail::StmtResetGuard guard(stmt_get_rowid_);
    sqlite3_bind_text(stmt_get_rowid_, 1, chunk_id.data(), static_cast<int>(chunk_id.size()),
                      SQLITE_STATIC);

    if (sqlite3_step(stmt_get_rowid_) == SQLITE_ROW) {
        return sqlite3_column_int64(stmt_get_rowid_, 0);
    }

    return std::nullopt;
}

// Get vector by chunk_id (assumes lock held)
std::optional<VectorRecord>
SqliteVecBackend::Impl::getVectorByChunkIdUnlocked(const std::string& chunk_id) {
    std::lock_guard stmt_lock(stmt_mutex_);
    if (!stmt_select_by_chunk_id_) {
        return std::nullopt;
    }

    sqlite3_reset(stmt_select_by_chunk_id_);
    detail::StmtResetGuard guard(stmt_select_by_chunk_id_);
    sqlite3_bind_text(stmt_select_by_chunk_id_, 1, chunk_id.c_str(), -1, SQLITE_TRANSIENT);

    if (sqlite3_step(stmt_select_by_chunk_id_) == SQLITE_ROW) {
        return recordFromStatement(stmt_select_by_chunk_id_);
    }

    return std::nullopt;
}

// Batch-fetch VectorRecords by rowid in sorted 64-rowid chunks (assumes lock held).
// When snippetOnly is true, fetches only (rowid, chunk_id, document_hash, content snippet,
// level) to avoid reading 4 KB embedding blobs and parsing metadata JSON during search.
std::unordered_map<int64_t, VectorRecord>
SqliteVecBackend::Impl::getVectorsByRowidsUnlocked(const std::vector<int64_t>& rowids,
                                                   bool snippetOnly) const {
    std::unordered_map<int64_t, VectorRecord> results;
    if (rowids.empty()) {
        return results;
    }
    results.reserve(rowids.size());

    std::vector<int64_t> sortedRowids = rowids;
    std::sort(sortedRowids.begin(), sortedRowids.end());
    sortedRowids.erase(std::unique(sortedRowids.begin(), sortedRowids.end()), sortedRowids.end());

    std::lock_guard stmt_lock(stmt_mutex_);
    if (snippetOnly && sortedRowids.size() > 1 && stmt_select_snippet_batch_by_rowid_ != nullptr) {
        for (std::size_t base = 0; base < sortedRowids.size(); base += detail::kRerankBatchSize) {
            const std::size_t end = std::min(sortedRowids.size(), base + detail::kRerankBatchSize);
            sqlite3_reset(stmt_select_snippet_batch_by_rowid_);
            detail::StmtResetGuard guard(stmt_select_snippet_batch_by_rowid_);
            for (std::size_t slot = 0; slot < detail::kRerankBatchSize; ++slot) {
                const int64_t bindRowid = (base + slot < end) ? sortedRowids[base + slot] : -1;
                sqlite3_bind_int64(stmt_select_snippet_batch_by_rowid_, static_cast<int>(slot + 1),
                                   bindRowid);
            }
            while (sqlite3_step(stmt_select_snippet_batch_by_rowid_) == SQLITE_ROW) {
                const int64_t rowid = sqlite3_column_int64(stmt_select_snippet_batch_by_rowid_, 0);
                results.emplace(rowid,
                                snippetRecordFromStatement(stmt_select_snippet_batch_by_rowid_));
            }
        }
        return results;
    }
    if (sortedRowids.size() > 1 && stmt_select_full_batch_by_rowid_ != nullptr) {
        for (std::size_t base = 0; base < sortedRowids.size(); base += detail::kRerankBatchSize) {
            const std::size_t end = std::min(sortedRowids.size(), base + detail::kRerankBatchSize);
            sqlite3_reset(stmt_select_full_batch_by_rowid_);
            detail::StmtResetGuard guard(stmt_select_full_batch_by_rowid_);
            for (std::size_t slot = 0; slot < detail::kRerankBatchSize; ++slot) {
                const int64_t bindRowid = (base + slot < end) ? sortedRowids[base + slot] : -1;
                sqlite3_bind_int64(stmt_select_full_batch_by_rowid_, static_cast<int>(slot + 1),
                                   bindRowid);
            }
            while (sqlite3_step(stmt_select_full_batch_by_rowid_) == SQLITE_ROW) {
                const int64_t rowid = sqlite3_column_int64(stmt_select_full_batch_by_rowid_, 0);
                results.emplace(rowid, recordFromStatement(stmt_select_full_batch_by_rowid_));
            }
        }
        return results;
    }

    if (!stmt_select_by_rowid_) {
        return results;
    }
    for (const int64_t rowid : sortedRowids) {
        sqlite3_reset(stmt_select_by_rowid_);
        detail::StmtResetGuard guard(stmt_select_by_rowid_);
        sqlite3_bind_int64(stmt_select_by_rowid_, 1, rowid);
        if (sqlite3_step(stmt_select_by_rowid_) == SQLITE_ROW) {
            results.emplace(rowid, recordFromStatement(stmt_select_by_rowid_));
        }
    }
    return results;
}

VectorRecord SqliteVecBackend::Impl::snippetRecordFromStatement(sqlite3_stmt* stmt) const {
    VectorRecord record;
    const char* chunk_id_txt = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
    record.chunk_id = chunk_id_txt ? chunk_id_txt : "";
    const char* doc_hash_txt = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
    record.document_hash = doc_hash_txt ? doc_hash_txt : "";
    const char* content = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 3));
    record.content = content ? content : "";
    record.level = static_cast<EmbeddingLevel>(sqlite3_column_int(stmt, 4));
    return record;
}

// Build VectorRecord from statement (current row)
VectorRecord SqliteVecBackend::Impl::recordFromStatement(sqlite3_stmt* stmt) const {
    VectorRecord record;

    // Column indices match SELECT statement
    // 0: rowid, 1: chunk_id, 2: document_hash, 3: embedding, 4: embedding_dim, 5: content, ...

    const char* chunk_id_txt = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
    record.chunk_id = chunk_id_txt ? chunk_id_txt : "";
    const char* doc_hash_txt = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
    record.document_hash = doc_hash_txt ? doc_hash_txt : "";

    // Embedding blob
    const void* blob = sqlite3_column_blob(stmt, 3);
    int blob_size = sqlite3_column_bytes(stmt, 3);
    if (blob && blob_size > 0 && (static_cast<size_t>(blob_size) % sizeof(float)) == 0) {
        size_t num_floats = static_cast<size_t>(blob_size) / sizeof(float);
        record.embedding.resize(num_floats);
        std::memcpy(record.embedding.data(), blob, static_cast<size_t>(blob_size));
        record.embedding_dim = num_floats;
    } else {
        const int64_t stored_dim = sqlite3_column_int64(stmt, 4);
        record.embedding_dim = stored_dim > 0 ? static_cast<size_t>(stored_dim) : 0;
    }

    const char* content = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 5));
    record.content = content ? content : "";

    record.start_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 6));
    record.end_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 7));

    const char* metadata_json = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 8));
    record.metadata = detail::deserializeMetadata(metadata_json ? metadata_json : "");

    const char* model_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 9));
    record.model_id = model_id ? model_id : "";

    const char* model_version = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 10));
    record.model_version = model_version ? model_version : "";

    record.embedding_version = static_cast<uint32_t>(sqlite3_column_int(stmt, 11));

    const char* content_hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 12));
    record.content_hash_at_embedding = content_hash ? content_hash : "";

    record.created_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 13));
    record.embedded_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 14));
    record.is_stale = sqlite3_column_int(stmt, 15) != 0;
    record.level = static_cast<EmbeddingLevel>(sqlite3_column_int(stmt, 16));

    const char* source_chunks = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 17));
    record.source_chunk_ids = detail::deserializeStringVector(source_chunks ? source_chunks : "");

    const char* parent_hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 18));
    record.parent_document_hash = parent_hash ? parent_hash : "";

    const char* child_hashes = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 19));
    record.child_document_hashes =
        detail::deserializeStringVector(child_hashes ? child_hashes : "");

    return record;
}

} // namespace yams::vector
