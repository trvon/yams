#include "sqlite_vec_backend_internal.h"

#include <yams/common/time_utils.h>

#include <algorithm>
#include <cstring>

#include <spdlog/spdlog.h>

namespace yams::vector {

namespace {

size_t effectiveRecordDim(const VectorRecord& record) noexcept {
    return !record.embedding.empty() ? record.embedding.size() : record.embedding_dim;
}

std::string makeVectorSelectSql(std::string_view suffix) {
    std::string sql;
    sql.reserve(8 + detail::kVectorSelectColumns.size() + 14 + suffix.size());
    sql.append("SELECT ");
    sql.append(detail::kVectorSelectColumns);
    sql.append(" FROM vectors ");
    sql.append(suffix);
    return sql;
}

} // namespace

Result<void> SqliteVecBackend::Impl::deleteChunkIdRowUnlocked(const std::string& chunk_id,
                                                              const char* context) {
    if (!stmt_delete_by_chunk_id_) {
        return Error{ErrorCode::DatabaseError,
                     std::string(context) +
                         ": delete statement not prepared: " + sqlite3_errmsg(db_)};
    }
    sqlite3_reset(stmt_delete_by_chunk_id_);
    detail::StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
    sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, chunk_id.data(),
                      static_cast<int>(chunk_id.size()), SQLITE_STATIC);
    if (detail::stepWithRetry(stmt_delete_by_chunk_id_) != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError, std::string(context) + ": " + sqlite3_errmsg(db_)};
    }
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::insertVector(const VectorRecord& record) {
    std::unique_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert vector"); !owner) {
        return owner;
    }

    auto rowidResult = insertVectorUnlocked(record);
    if (!rowidResult) {
        return rowidResult.error();
    }

    const size_t recordDim = record.embedding.size();
    adjustQueryDimCountUnlocked(recordDim, 1);
    markActiveEngineDimDirtyUnlocked(recordDim);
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

    if (!detail::beginTransactionWithRetry(db_)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
    }

    std::vector<int64_t> rowids(records.size(), -1);
    std::vector<std::optional<size_t>> oldDims(records.size(), std::nullopt);
    std::unordered_set<size_t> affectedDims;

    std::vector<size_t> uniqueIndices;
    uniqueIndices.reserve(records.size());
    std::unordered_map<std::string_view, size_t> chunkToPos;
    chunkToPos.reserve(records.size());

    size_t skippedDuplicates = 0;
    for (size_t i = 0; i < records.size(); ++i) {
        auto [it, inserted] = chunkToPos.emplace(records[i].chunk_id, uniqueIndices.size());
        if (inserted) {
            uniqueIndices.push_back(i);
        } else {
            uniqueIndices[it->second] = i; // last write wins
            ++skippedDuplicates;
        }
    }

    size_t skippedExisting = 0;
    size_t insertedCount = 0;
    size_t updatedExisting = 0;

    for (size_t idx : uniqueIndices) {
        const auto& record = records[idx];
        const bool exists = getRowidByChunkIdUnlocked(record.chunk_id).has_value();
        if (exists) {
            if (!detail::updateOnDuplicateEnabled()) {
                ++skippedExisting;
                continue;
            }
            if (auto oldRecord = getVectorByChunkIdUnlocked(record.chunk_id)) {
                const size_t prevDim = effectiveRecordDim(*oldRecord);
                oldDims[idx] = prevDim;
                affectedDims.insert(prevDim);
            }
            if (auto del = deleteChunkIdRowUnlocked(record.chunk_id,
                                                    "Failed to replace existing vector in batch");
                !del) {
                (void)detail::execWithRetry(db_, "ROLLBACK");
                return del;
            }
        }

        auto rowidResult = insertVectorUnlocked(record);
        if (!rowidResult) {
            (void)detail::execWithRetry(db_, "ROLLBACK");
            return rowidResult.error();
        }
        rowids[idx] = rowidResult.value();
        if (const size_t newDim = effectiveRecordDim(record); newDim > 0) {
            affectedDims.insert(newDim);
        }
        ++(exists ? updatedExisting : insertedCount);
    }

    if (!detail::execWithRetry(db_, "COMMIT")) {
        const std::string commitError = sqlite3_errmsg(db_);
        const bool rolledBack = detail::execWithRetry(db_, "ROLLBACK");
        return Error{ErrorCode::DatabaseError,
                     "Failed to commit vector batch transaction: " + commitError +
                         (rolledBack ? "" : "; rollback also failed")};
    }

    markActiveEngineDimsDirtyUnlocked(affectedDims);
    for (size_t idx : uniqueIndices) {
        if (rowids[idx] >= 0) {
            if (oldDims[idx].has_value()) {
                adjustQueryDimCountUnlocked(*oldDims[idx], -1);
            }
            if (const size_t effectiveDim = effectiveRecordDim(records[idx]); effectiveDim > 0) {
                adjustQueryDimCountUnlocked(effectiveDim, 1);
            }
        }
    }

    if (skippedExisting > 0 || skippedDuplicates > 0 || updatedExisting > 0) {
        spdlog::debug(
            "[VectorDB] Batch summary: inserted={}, updated_existing={}, skipped_existing={}, "
            "skipped_duplicates={}",
            insertedCount, updatedExisting, skippedExisting, skippedDuplicates);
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

    if (!getRowidByChunkIdUnlocked(chunk_id)) {
        return Error{ErrorCode::NotFound, "Vector not found: " + chunk_id};
    }

    std::optional<size_t> oldDim;
    if (auto oldRecord = getVectorByChunkIdUnlocked(chunk_id)) {
        oldDim = effectiveRecordDim(*oldRecord);
    }

    if (!detail::execWithRetry(db_, "SAVEPOINT yams_update_vector")) {
        return Error{ErrorCode::DatabaseError, "Failed to begin atomic vector replacement: " +
                                                   std::string(sqlite3_errmsg(db_))};
    }
    const auto rollbackReplacement = [&] {
        (void)detail::execWithRetry(db_, "ROLLBACK TO yams_update_vector");
        (void)detail::execWithRetry(db_, "RELEASE yams_update_vector");
    };

    if (auto del = deleteChunkIdRowUnlocked(chunk_id, "Failed to delete vector during replacement");
        !del) {
        rollbackReplacement();
        return del;
    }

    auto rowidResult = insertVectorUnlocked(record);
    if (!rowidResult) {
        rollbackReplacement();
        return rowidResult.error();
    }
    if (!detail::execWithRetry(db_, "RELEASE yams_update_vector")) {
        const std::string error = sqlite3_errmsg(db_);
        rollbackReplacement();
        return Error{ErrorCode::DatabaseError,
                     "Failed to commit atomic vector replacement: " + error};
    }

    const size_t newDim = effectiveRecordDim(record);
    if (oldDim) {
        adjustQueryDimCountUnlocked(*oldDim, -1);
        markActiveEngineDimDirtyUnlocked(*oldDim);
    }
    adjustQueryDimCountUnlocked(newDim, 1);
    markActiveEngineDimDirtyUnlocked(newDim);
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

    if (!getRowidByChunkIdUnlocked(chunk_id)) {
        return Result<void>{}; // Not found is OK for delete
    }

    std::optional<size_t> dim;
    if (auto record = getVectorByChunkIdUnlocked(chunk_id)) {
        dim = effectiveRecordDim(*record);
    }

    if (auto del = deleteChunkIdRowUnlocked(chunk_id, "Failed to delete vector"); !del) {
        return del;
    }

    if (dim && *dim > 0) {
        adjustQueryDimCountUnlocked(*dim, -1);
        markActiveEngineDimDirtyUnlocked(*dim);
    }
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

    std::vector<size_t> dimsToRemove;
    static constexpr const char* kQuerySql =
        "SELECT "
        "CASE "
        "WHEN embedding_dim IS NOT NULL AND embedding_dim > 0 THEN embedding_dim "
        "WHEN embedding IS NOT NULL AND LENGTH(embedding) >= 4 "
        "AND (LENGTH(embedding) % 4) = 0 THEN LENGTH(embedding) / 4 "
        "ELSE 0 END "
        "FROM vectors WHERE document_hash = ?";
    {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, kQuerySql, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare document-vector deletion: " +
                                                       std::string(sqlite3_errmsg(db_))};
        }
        detail::StmtFinalizeGuard finalize(stmt);
        sqlite3_bind_text(stmt, 1, document_hash.data(), static_cast<int>(document_hash.size()),
                          SQLITE_STATIC);
        int queryRc = SQLITE_OK;
        while ((queryRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            const int64_t dim = sqlite3_column_int64(stmt, 0);
            if (dim > 0) {
                dimsToRemove.push_back(static_cast<size_t>(dim));
            }
        }
        if (queryRc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to read document vectors before deletion: " +
                             std::string(sqlite3_errmsg(db_))};
        }
    }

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
        sqlite3_bind_text(stmt_delete_by_doc_, 1, document_hash.data(),
                          static_cast<int>(document_hash.size()), SQLITE_STATIC);
        if (detail::stepWithRetry(stmt_delete_by_doc_) != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to delete document vectors: " + std::string(sqlite3_errmsg(db_))};
        }
    }

    std::unordered_set<size_t> affectedDims;
    for (const size_t dim : dimsToRemove) {
        adjustQueryDimCountUnlocked(dim, -1);
        affectedDims.insert(dim);
    }
    markActiveEngineDimsDirtyUnlocked(affectedDims);
    return Result<void>{};
}

Result<size_t> SqliteVecBackend::Impl::countVectorsByDocument(const std::string& document_hash) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    static constexpr const char* kCountSql = "SELECT COUNT(*) FROM vectors WHERE document_hash = ?";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kCountSql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare document vector count: " +
                                                   std::string(sqlite3_errmsg(db_))};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, document_hash.data(), static_cast<int>(document_hash.size()),
                      SQLITE_STATIC);
    const int rc = sqlite3_step(stmt);
    if (rc == SQLITE_ROW) {
        const int64_t count = sqlite3_column_int64(stmt, 0);
        return static_cast<size_t>(count > 0 ? count : 0);
    }
    return Error{ErrorCode::DatabaseError,
                 "Failed to count document vectors: " + std::string(sqlite3_errmsg(db_))};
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
    for (const auto& chunkId : chunk_ids) {
        if (auto recordOpt = getVectorByChunkIdUnlocked(chunkId)) {
            results[chunkId] = std::move(*recordOpt);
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
        std::lock_guard stmtLock(stmt_mutex_);
        sqlite3_reset(stmt_select_by_doc_);
        detail::StmtResetGuard guard(stmt_select_by_doc_);
        sqlite3_bind_text(stmt_select_by_doc_, 1, document_hash.data(),
                          static_cast<int>(document_hash.size()), SQLITE_STATIC);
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

    static const std::string kSelectPage =
        makeVectorSelectSql("WHERE document_hash > ?1 OR (document_hash = ?1 AND chunk_id > ?2) "
                            "ORDER BY document_hash ASC, chunk_id ASC LIMIT ?3");

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSelectPage.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"prepare getVectorsPage: "} + sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, afterDocumentHash.data(), static_cast<int>(afterDocumentHash.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 2, afterChunkId.data(), static_cast<int>(afterChunkId.size()),
                      SQLITE_STATIC);
    sqlite3_bind_int64(stmt, 3, static_cast<sqlite3_int64>(limit));

    std::vector<VectorRecord> results;
    int rc = SQLITE_ROW;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        results.push_back(recordFromStatement(stmt));
    }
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

    static const std::string kSelectAllDocLevel = makeVectorSelectSql("WHERE level = ?");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSelectAllDocLevel.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"prepare getDocumentLevelVectorsAll: "} + sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_int(stmt, 1, static_cast<int>(EmbeddingLevel::DOCUMENT));

    std::unordered_map<std::string, VectorRecord> results;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        auto record = recordFromStatement(stmt);
        auto hash = record.document_hash;
        if (!hash.empty()) {
            results.emplace(std::move(hash), std::move(record));
        }
    }
    return results;
}

Result<size_t> SqliteVecBackend::Impl::forEachDocumentLevelVector(
    const std::function<bool(VectorRecord&&)>& visitor) {
    if (!visitor) {
        return Error{ErrorCode::InvalidArgument, "forEachDocumentLevelVector visitor is empty"};
    }

    // Buffer bounded keyset-paginated pages along idx_vectors_level(level, document_hash)
    // under shared_lock(mutex_), then release all locks before invoking `visitor` so
    // re-entrant reader/writer/close calls never deadlock.
    static constexpr std::size_t kPageSize = 256;
    static const std::string kSelectDocLevelFirstPage =
        makeVectorSelectSql("WHERE level = ?1 ORDER BY document_hash ASC, rowid ASC LIMIT ?2");
    static const std::string kSelectDocLevelNextPage =
        makeVectorSelectSql("WHERE level = ?1 AND (document_hash, rowid) > (?2, ?3) "
                            "ORDER BY document_hash ASC, rowid ASC LIMIT ?4");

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

            const std::string& sql = hasCursor ? kSelectDocLevelNextPage : kSelectDocLevelFirstPage;
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
                return Error{ErrorCode::DatabaseError,
                             std::string{"prepare forEachDocumentLevelVector: "} +
                                 sqlite3_errmsg(db_)};
            }
            detail::StmtFinalizeGuard finalize(stmt);

            sqlite3_bind_int(stmt, 1, static_cast<int>(EmbeddingLevel::DOCUMENT));
            if (hasCursor) {
                // The loop below overwrites lastDocHash while the statement is still running.
                sqlite3_bind_text(stmt, 2, lastDocHash.data(), static_cast<int>(lastDocHash.size()),
                                  SQLITE_TRANSIENT);
                sqlite3_bind_int64(stmt, 3, lastRowid);
                sqlite3_bind_int64(stmt, 4, static_cast<sqlite3_int64>(kPageSize));
            } else {
                sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(kPageSize));
            }

            int rc = SQLITE_OK;
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                lastRowid = sqlite3_column_int64(stmt, 0);
                lastDocHash = detail::safeColumnText(stmt, 2);
                hasCursor = true;
                ++rawRowsFetched;

                auto record = recordFromStatement(stmt);
                if (!record.document_hash.empty()) {
                    page.push_back(std::move(record));
                }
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

    if (!stmt_has_embedding_) {
        lock.unlock();
        std::unique_lock writeLock(mutex_);
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (!stmt_has_embedding_) {
            prepareStatements();
        }
        writeLock.unlock();
        lock.lock();
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
    }

    if (stmt_has_embedding_) {
        std::lock_guard stmtLock(stmt_mutex_);
        sqlite3_reset(stmt_has_embedding_);
        detail::StmtResetGuard guard(stmt_has_embedding_);
        sqlite3_bind_text(stmt_has_embedding_, 1, document_hash.data(),
                          static_cast<int>(document_hash.size()), SQLITE_STATIC);
        return sqlite3_step(stmt_has_embedding_) == SQLITE_ROW;
    }
    return false;
}

Result<std::unordered_set<std::string>> SqliteVecBackend::Impl::getEmbeddedDocumentHashes() {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, "SELECT DISTINCT document_hash FROM vectors", -1, &stmt, nullptr) !=
        SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to prepare getEmbeddedDocumentHashes: ") +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);

    std::unordered_set<std::string> hashes;
    int rc = SQLITE_OK;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        if (const auto* hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0))) {
            hashes.emplace(hash);
        }
    }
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
    sqlite3_bind_text(stmt, 1, modelId.data(), static_cast<int>(modelId.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt, 2, modelVersion.data(), static_cast<int>(modelVersion.size()),
                      SQLITE_STATIC);

    std::vector<std::string> chunkIds;
    int rc = SQLITE_OK;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        if (const auto* chunkId = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0))) {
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

    static const std::string kSql = makeVectorSelectSql(
        "WHERE model_version = ?1 ORDER BY embedded_at DESC, rowid ASC LIMIT ?2");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kSql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare embedding version query: "} +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, modelVersion.data(), static_cast<int>(modelVersion.size()),
                      SQLITE_STATIC);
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

    {
        sqlite3_stmt* existsStmt = nullptr;
        if (sqlite3_prepare_v2(db_, "SELECT 1 FROM vectors WHERE chunk_id = ? LIMIT 1", -1,
                               &existsStmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to prepare stale existence query: "} +
                             sqlite3_errmsg(db_)};
        }
        detail::StmtFinalizeGuard finalize(existsStmt);
        sqlite3_bind_text(existsStmt, 1, chunkId.data(), static_cast<int>(chunkId.size()),
                          SQLITE_STATIC);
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
    if (sqlite3_prepare_v2(db_, "UPDATE vectors SET is_stale = 1 WHERE chunk_id = ?", -1,
                           &updateStmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string{"Failed to prepare stale update statement: "} +
                         sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(updateStmt);
    sqlite3_bind_text(updateStmt, 1, chunkId.data(), static_cast<int>(chunkId.size()),
                      SQLITE_STATIC);
    if (detail::stepWithRetry(updateStmt) != SQLITE_DONE) {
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

    std::lock_guard stmtLock(stmt_mutex_);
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
    {
        std::lock_guard stmtLock(stmt_mutex_);
        if (stmt_count_) {
            sqlite3_reset(stmt_count_);
            detail::StmtResetGuard countGuard(stmt_count_);
            if (sqlite3_step(stmt_count_) == SQLITE_ROW) {
                stats.total_vectors = static_cast<size_t>(sqlite3_column_int64(stmt_count_, 0));
            }
        }
    }

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, "SELECT COUNT(DISTINCT document_hash) FROM vectors", -1, &stmt,
                           nullptr) == SQLITE_OK) {
        detail::StmtFinalizeGuard finalize(stmt);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            stats.total_documents = static_cast<size_t>(sqlite3_column_int64(stmt, 0));
        }
    }
    return stats;
}

Result<int64_t> SqliteVecBackend::Impl::insertVectorUnlocked(const VectorRecord& record) {
    if (!stmt_insert_) {
        prepareStatements();
    }
    if (!stmt_insert_) {
        return Error{ErrorCode::DatabaseError, "Insert statement not prepared"};
    }

    sqlite3_reset(stmt_insert_);
    detail::StmtResetGuard insertGuard(stmt_insert_);

    sqlite3_bind_text(stmt_insert_, 1, record.chunk_id.data(),
                      static_cast<int>(record.chunk_id.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt_insert_, 2, record.document_hash.data(),
                      static_cast<int>(record.document_hash.size()), SQLITE_STATIC);
    sqlite3_bind_blob(stmt_insert_, 3, record.embedding.data(),
                      static_cast<int>(record.embedding.size() * sizeof(float)), SQLITE_STATIC);
    const size_t effectiveDim =
        record.embedding_dim > 0 ? record.embedding_dim : record.embedding.size();
    sqlite3_bind_int64(stmt_insert_, 4, static_cast<int64_t>(effectiveDim));
    sqlite3_bind_text(stmt_insert_, 5, record.content.data(),
                      static_cast<int>(record.content.size()), SQLITE_STATIC);
    sqlite3_bind_int64(stmt_insert_, 6, static_cast<int64_t>(record.start_offset));
    sqlite3_bind_int64(stmt_insert_, 7, static_cast<int64_t>(record.end_offset));

    const std::string metadataJson = detail::serializeMetadata(record.metadata);
    sqlite3_bind_text(stmt_insert_, 8, metadataJson.data(), static_cast<int>(metadataJson.size()),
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

    const std::string sourceChunksJson = detail::serializeStringVector(record.source_chunk_ids);
    sqlite3_bind_text(stmt_insert_, 17, sourceChunksJson.data(),
                      static_cast<int>(sourceChunksJson.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt_insert_, 18, record.parent_document_hash.data(),
                      static_cast<int>(record.parent_document_hash.size()), SQLITE_STATIC);
    const std::string childHashesJson = detail::serializeStringVector(record.child_document_hashes);
    sqlite3_bind_text(stmt_insert_, 19, childHashesJson.data(),
                      static_cast<int>(childHashesJson.size()), SQLITE_STATIC);

    if (detail::stepWithRetry(stmt_insert_) != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to insert vector: " + std::string(sqlite3_errmsg(db_))};
    }
    return sqlite3_last_insert_rowid(db_);
}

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

std::optional<VectorRecord>
SqliteVecBackend::Impl::getVectorByChunkIdUnlocked(const std::string& chunk_id) {
    std::lock_guard stmtLock(stmt_mutex_);
    if (!stmt_select_by_chunk_id_) {
        return std::nullopt;
    }
    sqlite3_reset(stmt_select_by_chunk_id_);
    detail::StmtResetGuard guard(stmt_select_by_chunk_id_);
    sqlite3_bind_text(stmt_select_by_chunk_id_, 1, chunk_id.data(),
                      static_cast<int>(chunk_id.size()), SQLITE_STATIC);
    if (sqlite3_step(stmt_select_by_chunk_id_) == SQLITE_ROW) {
        return recordFromStatement(stmt_select_by_chunk_id_);
    }
    return std::nullopt;
}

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

    std::lock_guard stmtLock(stmt_mutex_);
    if (sortedRowids.size() > 1) {
        if (snippetOnly && stmt_select_snippet_batch_by_rowid_ != nullptr) {
            detail::forEachRowidBatchUnlocked(
                stmt_select_snippet_batch_by_rowid_, sortedRowids, [&](sqlite3_stmt* row) {
                    results.emplace(sqlite3_column_int64(row, 0), snippetRecordFromStatement(row));
                });
            return results;
        }
        if (stmt_select_full_batch_by_rowid_ != nullptr) {
            detail::forEachRowidBatchUnlocked(
                stmt_select_full_batch_by_rowid_, sortedRowids, [&](sqlite3_stmt* row) {
                    results.emplace(sqlite3_column_int64(row, 0), recordFromStatement(row));
                });
            return results;
        }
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
    record.chunk_id = detail::safeColumnText(stmt, 1);
    record.document_hash = detail::safeColumnText(stmt, 2);
    record.content = detail::safeColumnText(stmt, 3);
    record.level = static_cast<EmbeddingLevel>(sqlite3_column_int(stmt, 4));
    return record;
}

VectorRecord SqliteVecBackend::Impl::recordFromStatement(sqlite3_stmt* stmt) const {
    VectorRecord record;
    record.chunk_id = detail::safeColumnText(stmt, 1);
    record.document_hash = detail::safeColumnText(stmt, 2);

    const void* blob = sqlite3_column_blob(stmt, 3);
    const int blobSize = sqlite3_column_bytes(stmt, 3);
    if (blob && blobSize > 0 && (static_cast<size_t>(blobSize) % sizeof(float)) == 0) {
        const size_t numFloats = static_cast<size_t>(blobSize) / sizeof(float);
        record.embedding.resize(numFloats);
        std::memcpy(record.embedding.data(), blob, static_cast<size_t>(blobSize));
        record.embedding_dim = numFloats;
    } else {
        const int64_t storedDim = sqlite3_column_int64(stmt, 4);
        record.embedding_dim = storedDim > 0 ? static_cast<size_t>(storedDim) : 0;
    }

    record.content = detail::safeColumnText(stmt, 5);
    record.start_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 6));
    record.end_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 7));
    record.metadata = detail::deserializeMetadata(detail::safeColumnText(stmt, 8));
    record.model_id = detail::safeColumnText(stmt, 9);
    record.model_version = detail::safeColumnText(stmt, 10);
    record.embedding_version = static_cast<uint32_t>(sqlite3_column_int(stmt, 11));
    record.content_hash_at_embedding = detail::safeColumnText(stmt, 12);
    record.created_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 13));
    record.embedded_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 14));
    record.is_stale = sqlite3_column_int(stmt, 15) != 0;
    record.level = static_cast<EmbeddingLevel>(sqlite3_column_int(stmt, 16));
    record.source_chunk_ids = detail::deserializeStringVector(detail::safeColumnText(stmt, 17));
    record.parent_document_hash = detail::safeColumnText(stmt, 18);
    record.child_document_hashes =
        detail::deserializeStringVector(detail::safeColumnText(stmt, 19));
    return record;
}

} // namespace yams::vector
