#include "sqlite_vec_backend_internal.h"

#include <yams/common/time_utils.h>
#include <yams/vector/vector_utils.h>

#include <algorithm>
#include <cmath>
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

constexpr const char* kSelectEntityColumns = "rowid, node_key, embedding_type, embedding, content, "
                                             "model_id, model_version, embedded_at, is_stale, "
                                             "node_type, qualified_name, file_path, document_hash";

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

void bindEntityVectorInsert(sqlite3_stmt* stmt, const EntityVectorRecord& record,
                            const std::string& typeStr) {
    sqlite3_bind_text(stmt, 1, record.node_key.data(), static_cast<int>(record.node_key.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 2, typeStr.data(), static_cast<int>(typeStr.size()), SQLITE_TRANSIENT);
    sqlite3_bind_blob(stmt, 3, record.embedding.data(),
                      static_cast<int>(record.embedding.size() * sizeof(float)), SQLITE_STATIC);
    sqlite3_bind_text(stmt, 4, record.content.data(), static_cast<int>(record.content.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 5, record.model_id.data(), static_cast<int>(record.model_id.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 6, record.model_version.data(),
                      static_cast<int>(record.model_version.size()), SQLITE_STATIC);
    sqlite3_bind_int64(stmt, 7, yams::common::timePointToEpochSeconds(record.embedded_at));
    sqlite3_bind_int(stmt, 8, record.is_stale ? 1 : 0);
    sqlite3_bind_text(stmt, 9, record.node_type.data(), static_cast<int>(record.node_type.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 10, record.qualified_name.data(),
                      static_cast<int>(record.qualified_name.size()), SQLITE_STATIC);
    sqlite3_bind_text(stmt, 11, record.file_path.data(), static_cast<int>(record.file_path.size()),
                      SQLITE_STATIC);
    sqlite3_bind_text(stmt, 12, record.document_hash.data(),
                      static_cast<int>(record.document_hash.size()), SQLITE_STATIC);
}

} // namespace

Result<void> SqliteVecBackend::Impl::execEntitySingleKeyWrite(const char* sql, std::string_view key,
                                                              std::string_view opName,
                                                              const char* prepErr,
                                                              const char* execErr) {
    std::unique_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked(opName); !owner) {
        return owner;
    }

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, prepErr};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, key.data(), static_cast<int>(key.size()), SQLITE_STATIC);
    if (detail::stepWithRetry(stmt) != SQLITE_DONE) {
        return Error{ErrorCode::DatabaseError, execErr};
    }
    return Result<void>{};
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::queryEntitiesBySingleKey(const char* sql, std::string_view key) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
    }
    detail::StmtFinalizeGuard finalize(stmt);
    sqlite3_bind_text(stmt, 1, key.data(), static_cast<int>(key.size()), SQLITE_STATIC);

    std::vector<EntityVectorRecord> results;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        results.push_back(parseEntityVectorRow(stmt));
    }
    return results;
}

Result<void> SqliteVecBackend::Impl::insertEntityVector(const EntityVectorRecord& record) {
    std::unique_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("insert entity vector"); !owner) {
        return owner;
    }

    std::lock_guard stmt_lock(stmt_mutex_);
    if (!stmt_insert_entity_) {
        if (sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt_insert_entity_, nullptr) !=
            SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to prepare entity insert: " + std::string(sqlite3_errmsg(db_))};
        }
    }
    detail::StmtResetGuard resetGuard(stmt_insert_entity_);

    const std::string typeStr = utils::entityEmbeddingTypeToString(record.embedding_type);
    bindEntityVectorInsert(stmt_insert_entity_, record, typeStr);
    if (detail::stepWithRetry(stmt_insert_entity_) != SQLITE_DONE) {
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

    if (!detail::beginTransactionWithRetry(db_)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
    }

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt, nullptr) != SQLITE_OK) {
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
            const std::string typeStr = utils::entityEmbeddingTypeToString(record.embedding_type);
            bindEntityVectorInsert(stmt, record, typeStr);
            if (detail::stepWithRetry(stmt) != SQLITE_DONE) {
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
    return execEntitySingleKeyWrite(
        kDeleteEntityByNodeKey, node_key, "delete entity vectors by node",
        "Failed to prepare delete statement", "Failed to delete entity vectors");
}

Result<void>
SqliteVecBackend::Impl::deleteEntityVectorsByDocument(const std::string& document_hash) {
    return execEntitySingleKeyWrite(
        kDeleteEntityByDocument, document_hash, "delete entity vectors by document",
        "Failed to prepare delete statement", "Failed to delete entity vectors by document");
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::getEntityVectorsByNode(const std::string& node_key) {
    return queryEntitiesBySingleKey(kSelectEntityByNodeKey, node_key);
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::getEntityVectorsByDocument(const std::string& document_hash) {
    return queryEntitiesBySingleKey(kSelectEntityByDocument, document_hash);
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::Impl::searchEntities(const std::vector<float>& query_embedding,
                                       const EntitySearchParams& params) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (query_embedding.empty() || params.k == 0) {
        return std::vector<EntityVectorRecord>{};
    }

    const std::size_t filterMask = (params.embedding_type ? 1u : 0u) |
                                   (params.node_type ? 2u : 0u) | (params.document_hash ? 4u : 0u);

    std::lock_guard stmt_lock(stmt_mutex_);
    sqlite3_stmt*& cachedStmt = stmt_search_entities_[filterMask];
    if (!cachedStmt) {
        std::string sql =
            std::string("SELECT ") + kSelectEntityColumns + " FROM entity_vectors WHERE 1=1";
        if (params.embedding_type) {
            sql += " AND embedding_type = ?";
        }
        if (params.node_type) {
            sql += " AND node_type = ?";
        }
        if (params.document_hash) {
            sql += " AND document_hash = ?";
        }
        if (sqlite3_prepare_v2(db_, sql.c_str(), static_cast<int>(sql.size()), &cachedStmt,
                               nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
        }
    }
    sqlite3_stmt* stmt = cachedStmt;
    detail::StmtResetGuard resetGuard(stmt);

    std::string typeStr;
    int bindIdx = 1;
    if (params.embedding_type) {
        typeStr = utils::entityEmbeddingTypeToString(*params.embedding_type);
        sqlite3_bind_text(stmt, bindIdx++, typeStr.data(), static_cast<int>(typeStr.size()),
                          SQLITE_TRANSIENT);
    }
    if (params.node_type) {
        sqlite3_bind_text(stmt, bindIdx++, params.node_type->data(),
                          static_cast<int>(params.node_type->size()), SQLITE_STATIC);
    }
    if (params.document_hash) {
        sqlite3_bind_text(stmt, bindIdx, params.document_hash->data(),
                          static_cast<int>(params.document_hash->size()), SQLITE_STATIC);
    }

    // Score directly from raw SQLite float BLOBs and materialize EntityVectorRecord rows
    // only for candidates that enter the top-k heap (avoiding ~97% string/vector allocations).
    double queryNormSq = 0.0;
    for (float v : query_embedding) {
        const double dv = static_cast<double>(v);
        queryNormSq += dv * dv;
    }
    const double queryNorm = std::sqrt(queryNormSq);

    struct ScoredEntity {
        float similarity;
        int64_t rowid;
        EntityVectorRecord record;
    };
    const auto worseAtFront = [](const ScoredEntity& a, const ScoredEntity& b) {
        if (a.similarity != b.similarity) {
            return a.similarity > b.similarity;
        }
        return a.rowid < b.rowid;
    };

    std::vector<ScoredEntity> heap;
    heap.reserve(params.k + 1);
    std::vector<float> scratch;

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto embedding = detail::viewFloatBlob(sqlite3_column_blob(stmt, 3),
                                                     sqlite3_column_bytes(stmt, 3), scratch);
        const auto similarity = detail::computeFiniteCosine(query_embedding, queryNorm, embedding);
        if (!similarity || *similarity < params.similarity_threshold) {
            continue;
        }

        const int64_t rowid = sqlite3_column_int64(stmt, 0);
        if (heap.size() < params.k) {
            auto record = parseEntityVectorRow(stmt, params.include_embeddings);
            record.relevance_score = *similarity;
            heap.push_back(ScoredEntity{*similarity, rowid, std::move(record)});
            std::push_heap(heap.begin(), heap.end(), worseAtFront);
        } else if (*similarity > heap.front().similarity ||
                   (*similarity == heap.front().similarity && rowid < heap.front().rowid)) {
            std::pop_heap(heap.begin(), heap.end(), worseAtFront);
            auto record = parseEntityVectorRow(stmt, params.include_embeddings);
            record.relevance_score = *similarity;
            heap.back() = ScoredEntity{*similarity, rowid, std::move(record)};
            std::push_heap(heap.begin(), heap.end(), worseAtFront);
        }
    }

    std::sort_heap(heap.begin(), heap.end(), worseAtFront);
    std::vector<EntityVectorRecord> results;
    results.reserve(heap.size());
    for (auto& item : heap) {
        results.push_back(std::move(item.record));
    }
    return results;
}

Result<bool> SqliteVecBackend::Impl::hasEntityEmbedding(const std::string& node_key) {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::lock_guard stmt_lock(stmt_mutex_);
    if (!stmt_has_entity_) {
        if (sqlite3_prepare_v2(db_, kHasEntityEmbedding, -1, &stmt_has_entity_, nullptr) !=
            SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
        }
    }
    detail::StmtResetGuard resetGuard(stmt_has_entity_);
    sqlite3_bind_text(stmt_has_entity_, 1, node_key.data(), static_cast<int>(node_key.size()),
                      SQLITE_STATIC);
    return sqlite3_step(stmt_has_entity_) == SQLITE_ROW;
}

Result<size_t> SqliteVecBackend::Impl::getEntityVectorCount() {
    std::shared_lock lock(mutex_);
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    std::lock_guard stmt_lock(stmt_mutex_);
    if (!stmt_count_entities_) {
        if (sqlite3_prepare_v2(db_, kCountEntityVectors, -1, &stmt_count_entities_, nullptr) !=
            SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, sqlite3_errmsg(db_)};
        }
    }
    detail::StmtResetGuard resetGuard(stmt_count_entities_);
    return sqlite3_step(stmt_count_entities_) == SQLITE_ROW
               ? static_cast<size_t>(sqlite3_column_int64(stmt_count_entities_, 0))
               : size_t{0};
}

Result<void> SqliteVecBackend::Impl::markEntityAsStale(const std::string& node_key) {
    return execEntitySingleKeyWrite(kMarkEntityStale, node_key, "mark entity as stale",
                                    "Failed to prepare mark stale statement",
                                    "Failed to mark entity as stale");
}

EntityVectorRecord SqliteVecBackend::Impl::parseEntityVectorRow(sqlite3_stmt* stmt,
                                                                bool includeEmbedding) const {
    EntityVectorRecord record;
    record.rowid = sqlite3_column_int64(stmt, 0);
    record.node_key = detail::safeColumnText(stmt, 1);
    record.embedding_type = utils::stringToEntityEmbeddingType(detail::safeColumnText(stmt, 2));

    if (includeEmbedding) {
        const void* blob = sqlite3_column_blob(stmt, 3);
        const int blobSize = sqlite3_column_bytes(stmt, 3);
        if (blob && blobSize > 0 && (static_cast<size_t>(blobSize) % sizeof(float)) == 0) {
            record.embedding.resize(static_cast<size_t>(blobSize) / sizeof(float));
            std::memcpy(record.embedding.data(), blob, static_cast<size_t>(blobSize));
        }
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
