#include "sqlite_vec_backend_internal.h"

#include <yams/common/time_utils.h>
#include <yams/vector/vector_utils.h>

#include <algorithm>
#include <cstring>

namespace yams::vector {

namespace {

constexpr const char* kInsertEntityVector = R"sql(
INSERT OR REPLACE INTO entity_vectors (
    node_key, embedding_type, embedding, content,
    model_id, model_version, embedded_at, is_stale,
    node_type, qualified_name, file_path, document_hash
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
)sql";

constexpr const char* kSelectEntityByNodeKey = R"sql(
SELECT rowid, node_key, embedding_type, embedding, content,
       model_id, model_version, embedded_at, is_stale,
       node_type, qualified_name, file_path, document_hash
FROM entity_vectors WHERE node_key = ?
)sql";

constexpr const char* kSelectEntityByDocument = R"sql(
SELECT rowid, node_key, embedding_type, embedding, content,
       model_id, model_version, embedded_at, is_stale,
       node_type, qualified_name, file_path, document_hash
FROM entity_vectors WHERE document_hash = ?
)sql";

constexpr const char* kDeleteEntityByNodeKey = "DELETE FROM entity_vectors WHERE node_key = ?";
constexpr const char* kDeleteEntityByDocument =
    "DELETE FROM entity_vectors WHERE document_hash = ?";
constexpr const char* kCountEntityVectors = "SELECT COUNT(*) FROM entity_vectors";
constexpr const char* kHasEntityEmbedding =
    "SELECT 1 FROM entity_vectors WHERE node_key = ? LIMIT 1";
constexpr const char* kMarkEntityStale =
    "UPDATE entity_vectors SET is_stale = 1 WHERE node_key = ?";

} // namespace

Result<void> SqliteVecBackend::Impl::insertEntityVector(const EntityVectorRecord& record) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert entity vector"); !owner) {
        return owner;
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to prepare entity insert: " + std::string(sqlite3_errmsg(db_))};
    }

    // Bind parameters
    sqlite3_bind_text(stmt, 1, record.node_key.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, utils::entityEmbeddingTypeToString(record.embedding_type).c_str(),
                      -1, SQLITE_TRANSIENT);
    sqlite3_bind_blob(stmt, 3, record.embedding.data(),
                      static_cast<int>(record.embedding.size() * sizeof(float)), SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 4, record.content.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 5, record.model_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 6, record.model_version.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 7, yams::common::timePointToEpochSeconds(record.embedded_at));
    sqlite3_bind_int(stmt, 8, record.is_stale ? 1 : 0);
    sqlite3_bind_text(stmt, 9, record.node_type.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 10, record.qualified_name.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 11, record.file_path.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 12, record.document_hash.c_str(), -1, SQLITE_TRANSIENT);

    rc = detail::stepWithRetry(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to insert entity vector: " + std::string(sqlite3_errmsg(db_))};
    }

    return Result<void>{};
}

Result<void>
SqliteVecBackend::Impl::insertEntityVectorsBatch(const std::vector<EntityVectorRecord>& records) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert entity vector batch"); !owner) {
        return owner;
    }
    if (in_transaction_) {
        return Error{ErrorCode::InvalidState,
                     "Entity batch insertion cannot start inside an explicit transaction"};
    }

    if (records.empty()) {
        return Result<void>{};
    }

    // Begin transaction with libsql-aware retry logic
    if (!detail::beginTransactionWithRetry(db_)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        const std::string err = sqlite3_errmsg(db_);
        if (sqlite3_get_autocommit(db_) == 0) {
            (void)detail::execWithRetry(db_, "ROLLBACK");
        }
        return Error{ErrorCode::DatabaseError, "Failed to prepare entity insert: " + err};
    }

    {
        detail::StmtFinalizeGuard finalize(stmt);
        for (const auto& record : records) {
            sqlite3_reset(stmt);
            sqlite3_bind_text(stmt, 1, record.node_key.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2,
                              utils::entityEmbeddingTypeToString(record.embedding_type).c_str(), -1,
                              SQLITE_TRANSIENT);
            sqlite3_bind_blob(stmt, 3, record.embedding.data(),
                              static_cast<int>(record.embedding.size() * sizeof(float)),
                              SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 4, record.content.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 5, record.model_id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 6, record.model_version.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int64(stmt, 7, yams::common::timePointToEpochSeconds(record.embedded_at));
            sqlite3_bind_int(stmt, 8, record.is_stale ? 1 : 0);
            sqlite3_bind_text(stmt, 9, record.node_type.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 10, record.qualified_name.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 11, record.file_path.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 12, record.document_hash.c_str(), -1, SQLITE_TRANSIENT);

            rc = detail::stepWithRetry(stmt);
            if (rc != SQLITE_DONE) {
                const std::string err = sqlite3_errmsg(db_);
                if (sqlite3_get_autocommit(db_) == 0) {
                    (void)detail::execWithRetry(db_, "ROLLBACK");
                }
                return Error{ErrorCode::DatabaseError,
                             "Failed to insert entity vector batch: " + err};
            }
        }
    }

    if (!detail::execWithRetry(db_, "COMMIT")) {
        const std::string commitError = sqlite3_errmsg(db_);
        const bool needsRollback = sqlite3_get_autocommit(db_) == 0;
        const bool rolledBack = !needsRollback || detail::execWithRetry(db_, "ROLLBACK");
        return Error{ErrorCode::DatabaseError,
                     "Failed to commit entity vector batch transaction: " + commitError +
                         (rolledBack ? "" : "; rollback also failed")};
    }

    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::deleteEntityVectorsByNode(const std::string& node_key) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("delete entity vectors by node"); !owner) {
        return owner;
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kDeleteEntityByNodeKey, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare delete statement"};
    }

    sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);
    rc = detail::stepWithRetry(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError, "Failed to delete entity vectors"};
    }

    return Result<void>{};
}

Result<void>
SqliteVecBackend::Impl::deleteEntityVectorsByDocument(const std::string& document_hash) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("delete entity vectors by document"); !owner) {
        return owner;
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kDeleteEntityByDocument, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare delete statement"};
    }

    sqlite3_bind_text(stmt, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
    rc = detail::stepWithRetry(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError, "Failed to delete entity vectors by document"};
    }

    return Result<void>{};
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::getEntityVectorsByNode(const std::string& node_key) {
    std::shared_lock lock(mutex_);
    std::vector<EntityVectorRecord> results;

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kSelectEntityByNodeKey, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }

    sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        results.push_back(parseEntityVectorRow(stmt));
    }

    sqlite3_finalize(stmt);
    return results;
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::getEntityVectorsByDocument(const std::string& document_hash) {
    std::shared_lock lock(mutex_);
    std::vector<EntityVectorRecord> results;

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kSelectEntityByDocument, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }

    sqlite3_bind_text(stmt, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        results.push_back(parseEntityVectorRow(stmt));
    }

    lock.unlock();
    sqlite3_finalize(stmt);
    return results;
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::searchEntities(const std::vector<float>& query_embedding,
                                       const EntitySearchParams& params) {
    std::shared_lock lock(mutex_);
    std::vector<EntityVectorRecord> results;

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (query_embedding.empty()) {
        return results;
    }

    // Build query with optional filters
    std::string sql = R"sql(
        SELECT rowid, node_key, embedding_type, embedding, content,
               model_id, model_version, embedded_at, is_stale,
               node_type, qualified_name, file_path, document_hash
        FROM entity_vectors WHERE 1=1
    )sql";

    if (params.embedding_type) {
        sql += " AND embedding_type = ?";
    }
    if (params.node_type) {
        sql += " AND node_type = ?";
    }
    if (params.document_hash) {
        sql += " AND document_hash = ?";
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }

    // Bind filter parameters
    int bind_idx = 1;
    if (params.embedding_type) {
        sqlite3_bind_text(stmt, bind_idx++,
                          utils::entityEmbeddingTypeToString(*params.embedding_type).c_str(), -1,
                          SQLITE_TRANSIENT);
    }
    if (params.node_type) {
        sqlite3_bind_text(stmt, bind_idx++, params.node_type->c_str(), -1, SQLITE_TRANSIENT);
    }
    if (params.document_hash) {
        sqlite3_bind_text(stmt, bind_idx, params.document_hash->c_str(), -1, SQLITE_TRANSIENT);
    }

    // Collect all rows and compute similarities
    std::vector<std::pair<float, EntityVectorRecord>> scored_results;

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        auto record = parseEntityVectorRow(stmt);

        // Compute cosine similarity
        if (record.embedding.size() == query_embedding.size()) {
            float similarity = static_cast<float>(
                vector_utils::computeCosineSimilarity(query_embedding, record.embedding));

            if (similarity >= params.similarity_threshold) {
                record.relevance_score = similarity;
                scored_results.emplace_back(similarity, std::move(record));
            }
        }
    }

    lock.unlock();
    sqlite3_finalize(stmt);

    // Sort by similarity descending
    std::sort(scored_results.begin(), scored_results.end(),
              [](const auto& a, const auto& b) { return a.first > b.first; });

    // Take top k
    size_t count = std::min(params.k, scored_results.size());
    results.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        if (!params.include_embeddings) {
            scored_results[i].second.embedding.clear();
        }
        results.push_back(std::move(scored_results[i].second));
    }

    return results;
}

Result<bool> SqliteVecBackend::Impl::hasEntityEmbedding(const std::string& node_key) {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kHasEntityEmbedding, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }

    sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);
    bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
    sqlite3_finalize(stmt);

    return exists;
}

Result<size_t> SqliteVecBackend::Impl::getEntityVectorCount() {
    std::shared_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kCountEntityVectors, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }

    size_t count = 0;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        count = static_cast<size_t>(sqlite3_column_int64(stmt, 0));
    }
    sqlite3_finalize(stmt);

    return count;
}

Result<void> SqliteVecBackend::Impl::markEntityAsStale(const std::string& node_key) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("mark entity as stale"); !owner) {
        return owner;
    }

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kMarkEntityStale, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to prepare mark stale statement"};
    }

    sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);
    rc = detail::stepWithRetry(stmt);
    sqlite3_finalize(stmt);

    if (rc != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError, "Failed to mark entity as stale"};
    }

    return Result<void>{};
}

// Helper to parse entity vector row
EntityVectorRecord SqliteVecBackend::Impl::parseEntityVectorRow(sqlite3_stmt* stmt) const {
    EntityVectorRecord record;

    record.rowid = sqlite3_column_int64(stmt, 0);
    record.node_key = detail::safeColumnText(stmt, 1);
    record.embedding_type = utils::stringToEntityEmbeddingType(detail::safeColumnText(stmt, 2));

    // Parse embedding blob
    const void* blob = sqlite3_column_blob(stmt, 3);
    int blob_size = sqlite3_column_bytes(stmt, 3);
    if (blob && blob_size > 0 && (static_cast<size_t>(blob_size) % sizeof(float)) == 0) {
        size_t num_floats = static_cast<size_t>(blob_size) / sizeof(float);
        record.embedding.resize(num_floats);
        std::memcpy(record.embedding.data(), blob, static_cast<size_t>(blob_size));
    }

    record.content = detail::safeColumnText(stmt, 4);
    record.model_id = detail::safeColumnText(stmt, 5);
    record.model_version = detail::safeColumnText(stmt, 6);
    record.embedded_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 7));
    record.is_stale = sqlite3_column_int(stmt, 8) != 0;
    record.node_type = detail::safeColumnText(stmt, 9);
    record.qualified_name = detail::safeColumnText(stmt, 10);
    record.file_path = detail::safeColumnText(stmt, 11);
    record.document_hash = detail::safeColumnText(stmt, 12);

    return record;
}

} // namespace yams::vector
