#include "sqlite_vec_backend_internal.h"

#include <yams/config/config_helpers.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/sqlite_retry.h>
#include <yams/vector/vector_schema_migration.h>

#include <cstdio>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <sqlite-vec-cpp/sqlite/registration.hpp>

namespace yams::vector::detail {

void trace_vector_db_lifetime(const char* event, const void* self, std::string_view path,
                              sqlite3* db, int rc, int liveStatements) {
    if (!yams::config::db_lifetime_trace_enabled()) {
        return;
    }
    std::fprintf(stderr, "[VectorDB:%s] this=%p sqlite=%p rc=%d stmts=%d path=%.*s\n", event, self,
                 static_cast<void*>(db), rc, liveStatements, static_cast<int>(path.size()),
                 path.data());
    std::fflush(stderr);
}

int count_live_statements(sqlite3* db) {
    if (!db) {
        return 0;
    }
    int count = 0;
    sqlite3_stmt* stmt = sqlite3_next_stmt(db, nullptr);
    while (stmt) {
        ++count;
        stmt = sqlite3_next_stmt(db, stmt);
    }
    return count;
}

// ============================================================================
// Libsql-aware database helpers
// ============================================================================

// Begin transaction with retry logic and backend-appropriate semantics
bool beginTransactionWithRetry(sqlite3* db) {
    const auto retryPolicy = yams::storage::sqlite_retry::vectorWritePolicy();
    auto backoff = retryPolicy.initialBackoff;

    for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
#if YAMS_LIBSQL_BACKEND
        // libsql MVCC: use regular BEGIN (deferred) for better concurrency
        int rc = sqlite3_exec(db, "BEGIN", nullptr, nullptr, nullptr);
#else
        // SQLite: use BEGIN IMMEDIATE to acquire write lock immediately
        int rc = sqlite3_exec(db, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr);
#endif
        if (rc == SQLITE_OK) {
            return true;
        }
        // Check for transient lock errors
        if (yams::storage::sqlite_retry::canRetry(rc, attempt, retryPolicy)) {
            yams::storage::sqlite_retry::sleepAndBackoff(backoff);
            continue;
        }
        spdlog::warn("[VectorDB] beginTransaction failed: {} (attempt {}/{})", sqlite3_errstr(rc),
                     attempt + 1, retryPolicy.maxRetries);
        break;
    }
    metadata::reportDbLockError(); // Signal contention for adaptive scaling
    return false;
}

// Execute SQL with retry logic for transient lock errors
bool execWithRetry(sqlite3* db, const char* sql) {
    const auto retryPolicy = yams::storage::sqlite_retry::vectorWritePolicy();
    auto backoff = retryPolicy.initialBackoff;

    for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
        int rc = sqlite3_exec(db, sql, nullptr, nullptr, nullptr);
        if (rc == SQLITE_OK) {
            return true;
        }
        if (yams::storage::sqlite_retry::canRetry(rc, attempt, retryPolicy)) {
            yams::storage::sqlite_retry::sleepAndBackoff(backoff);
            continue;
        }
        spdlog::warn("[VectorDB] exec '{}' failed: {} (attempt {}/{})", sql, sqlite3_errstr(rc),
                     attempt + 1, retryPolicy.maxRetries);
        break;
    }
    metadata::reportDbLockError(); // Signal contention for adaptive scaling
    return false;
}

// Step statement with retry logic (for statements expecting SQLITE_DONE)
int stepWithRetry(sqlite3_stmt* stmt) {
    const auto retryPolicy = yams::storage::sqlite_retry::vectorWritePolicy();
    auto backoff = retryPolicy.initialBackoff;

    for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
        int rc = sqlite3_step(stmt);
        if (rc == SQLITE_DONE || rc == SQLITE_ROW) {
            return rc;
        }
        if (yams::storage::sqlite_retry::canRetry(rc, attempt, retryPolicy)) {
            sqlite3_reset(stmt);
            yams::storage::sqlite_retry::sleepAndBackoff(backoff);
            continue;
        }
        return rc; // Non-retryable error
    }
    metadata::reportDbLockError(); // Signal contention for adaptive scaling
    return SQLITE_BUSY;            // Max retries exceeded
}

// Helper: serialize metadata map to JSON
std::string serializeMetadata(const std::map<std::string, std::string>& meta) {
    if (meta.empty())
        return "{}";
    return nlohmann::json(meta).dump();
}

// Helper: deserialize JSON to metadata map
std::map<std::string, std::string> deserializeMetadata(const std::string& json_str) {
    if (json_str.empty() || json_str == "{}" || json_str == "null")
        return {};
    try {
        return nlohmann::json::parse(json_str).get<std::map<std::string, std::string>>();
    } catch (...) {
        spdlog::debug("sqlite_vec_backend: deserializeMetadata JSON parse failed");
        return {};
    }
}

// Helper: serialize string vector to JSON
std::string serializeStringVector(const std::vector<std::string>& vec) {
    if (vec.empty())
        return "[]";
    return nlohmann::json(vec).dump();
}

// Helper: deserialize JSON to string vector
std::vector<std::string> deserializeStringVector(const std::string& json_str) {
    if (json_str.empty() || json_str == "[]" || json_str == "null")
        return {};
    try {
        return nlohmann::json::parse(json_str).get<std::vector<std::string>>();
    } catch (...) {
        spdlog::debug("sqlite_vec_backend: deserializeStringVector JSON parse failed");
        return {};
    }
}

} // namespace yams::vector::detail

namespace yams::vector {

namespace {

// SQL statements
constexpr const char* kCreateVectorsTable = R"sql(
CREATE TABLE IF NOT EXISTS vectors (
    rowid INTEGER PRIMARY KEY,
    chunk_id TEXT UNIQUE NOT NULL,
    document_hash TEXT NOT NULL,
    embedding BLOB,
    embedding_dim INTEGER,
    content TEXT,
    start_offset INTEGER DEFAULT 0,
    end_offset INTEGER DEFAULT 0,
    metadata TEXT,
    model_id TEXT,
    model_version TEXT,
    embedding_version INTEGER DEFAULT 1,
    content_hash TEXT,
    created_at INTEGER,
    embedded_at INTEGER,
    is_stale INTEGER DEFAULT 0,
    level INTEGER DEFAULT 0,
    source_chunk_ids TEXT,
    parent_document_hash TEXT,
    child_document_hashes TEXT
);

CREATE INDEX IF NOT EXISTS idx_vectors_chunk_id ON vectors(chunk_id);
CREATE INDEX IF NOT EXISTS idx_vectors_document_hash ON vectors(document_hash);
CREATE INDEX IF NOT EXISTS idx_vectors_model ON vectors(model_id, model_version);
CREATE INDEX IF NOT EXISTS idx_vectors_embedding_dim ON vectors(embedding_dim);
CREATE INDEX IF NOT EXISTS idx_vectors_level ON vectors(level, document_hash);
)sql";

constexpr const char* kCreateSimeonPqMeta = R"sql(
CREATE TABLE IF NOT EXISTS simeon_pq_meta (
    dim INTEGER PRIMARY KEY,
    format_version INTEGER NOT NULL DEFAULT 2,
    m INTEGER NOT NULL,
    k INTEGER NOT NULL,
    seed INTEGER NOT NULL,
    train_limit INTEGER NOT NULL DEFAULT 0,
    source_generation INTEGER NOT NULL DEFAULT -1,
    rerank_factor INTEGER NOT NULL,
    trained INTEGER NOT NULL DEFAULT 0,
    vector_count INTEGER NOT NULL,
    codebooks_blob BLOB NOT NULL,
    updated_at INTEGER NOT NULL DEFAULT (unixepoch())
))sql";

// `generation` counts every vector mutation. `structural_generation` counts only updates and
// deletes, so an unchanged structural generation proves that the rows an in-memory PQ index
// already holds are intact and only new rows were appended since it was built.
constexpr const char* kCreateVectorIndexGeneration = R"sql(
CREATE TABLE IF NOT EXISTS vector_index_generation (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    generation INTEGER NOT NULL DEFAULT 0,
    structural_generation INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO vector_index_generation (id, generation) VALUES (1, 0);
)sql";

constexpr const char* kAddVectorIndexStructuralGeneration =
    "ALTER TABLE vector_index_generation ADD COLUMN structural_generation INTEGER NOT NULL "
    "DEFAULT 0";

constexpr const char* kCreateVectorIndexGenerationTriggers = R"sql(
CREATE TRIGGER IF NOT EXISTS vectors_index_generation_insert
AFTER INSERT ON vectors BEGIN
    UPDATE vector_index_generation SET generation = generation + 1 WHERE id = 1;
END;
DROP TRIGGER IF EXISTS vectors_index_generation_update;
DROP TRIGGER IF EXISTS vectors_index_generation_update_v2;
CREATE TRIGGER IF NOT EXISTS vectors_index_generation_update_v3
AFTER UPDATE OF chunk_id, document_hash, embedding, embedding_dim ON vectors BEGIN
    UPDATE vector_index_generation
       SET generation = generation + 1,
           structural_generation = structural_generation + 1
     WHERE id = 1;
END;
DROP TRIGGER IF EXISTS vectors_index_generation_delete;
CREATE TRIGGER IF NOT EXISTS vectors_index_generation_delete_v2
AFTER DELETE ON vectors BEGIN
    UPDATE vector_index_generation
       SET generation = generation + 1,
           structural_generation = structural_generation + 1
     WHERE id = 1;
END;
)sql";

constexpr const char* kCreateSimeonPqCodes = R"sql(
CREATE TABLE IF NOT EXISTS simeon_pq_codes (
    dim INTEGER NOT NULL,
    rowid INTEGER NOT NULL,
    code BLOB NOT NULL,
    PRIMARY KEY (dim, rowid)
))sql";

constexpr const char* kInsertVector = R"sql(
INSERT INTO vectors (
    chunk_id, document_hash, embedding, embedding_dim, content,
    start_offset, end_offset, metadata,
    model_id, model_version, embedding_version, content_hash,
    created_at, embedded_at, is_stale, level,
    source_chunk_ids, parent_document_hash, child_document_hashes
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
)sql";

constexpr const char* kSelectByChunkId = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
       start_offset, end_offset, metadata,
       model_id, model_version, embedding_version, content_hash,
       created_at, embedded_at, is_stale, level,
       source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors WHERE chunk_id = ?
)sql";

constexpr const char* kSelectByRowid = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
       start_offset, end_offset, metadata,
       model_id, model_version, embedding_version, content_hash,
       created_at, embedded_at, is_stale, level,
       source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors WHERE rowid = ?
)sql";

constexpr const char* kSelectRerankByRowid =
    "SELECT chunk_id, document_hash, embedding FROM vectors WHERE rowid = ?";

constexpr const char* kSelectRerankBatchByRowid =
    "SELECT rowid, chunk_id, document_hash, embedding FROM vectors WHERE rowid IN ("
    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,"
    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,"
    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,"
    "?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

constexpr const char* kSelectFullBatchByRowid = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
       start_offset, end_offset, metadata,
       model_id, model_version, embedding_version, content_hash,
       created_at, embedded_at, is_stale, level,
       source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors WHERE rowid IN (
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
)sql";

constexpr const char* kSelectSnippetBatchByRowid = R"sql(
SELECT rowid, chunk_id, document_hash, substr(content, 1, 204), level
FROM vectors WHERE rowid IN (
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,
?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
)sql";

constexpr const char* kSelectByDocumentHash = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
       start_offset, end_offset, metadata,
       model_id, model_version, embedding_version, content_hash,
       created_at, embedded_at, is_stale, level,
       source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors WHERE document_hash = ?
)sql";

constexpr const char* kDeleteByChunkId = "DELETE FROM vectors WHERE chunk_id = ?";
constexpr const char* kDeleteByDocumentHash = "DELETE FROM vectors WHERE document_hash = ?";
constexpr const char* kGetRowidByChunkId = "SELECT rowid FROM vectors WHERE chunk_id = ?";
constexpr const char* kCountVectors = "SELECT COUNT(*) FROM vectors";
constexpr const char* kHasEmbedding = "SELECT 1 FROM vectors WHERE document_hash = ? LIMIT 1";
constexpr const char* kTableExists =
    "SELECT name FROM sqlite_master WHERE type='table' AND name='vectors'";

// ============================================================================
// Entity Vectors Table (for symbols, functions, classes, etc.)
// ============================================================================
// NOTE: This table schema exists for future semantic symbol search use cases
// (e.g., "find functions similar to X"). Currently NOT populated during ingestion.
// The Knowledge Graph (KG) + FTS5 symbol index provides precise structural navigation
// (call graphs, inheritance, includes) which is preferred for code navigation.
// Embeddings would add noise where exact matches and graph traversal suffice.
// The CRUD operations below are implemented and tested, ready for when a concrete
// semantic search use case emerges.
// ============================================================================

constexpr const char* kCreateEntityVectorsTable = R"sql(
CREATE TABLE IF NOT EXISTS entity_vectors (
    rowid INTEGER PRIMARY KEY,
    node_key TEXT NOT NULL,
    embedding_type TEXT NOT NULL,
    embedding BLOB NOT NULL,
    content TEXT,
    model_id TEXT,
    model_version TEXT,
    embedded_at INTEGER,
    is_stale INTEGER DEFAULT 0,
    node_type TEXT,
    qualified_name TEXT,
    file_path TEXT,
    document_hash TEXT,
    UNIQUE(node_key, embedding_type)
);
CREATE INDEX IF NOT EXISTS idx_entity_vectors_node_key ON entity_vectors(node_key);
CREATE INDEX IF NOT EXISTS idx_entity_vectors_type ON entity_vectors(embedding_type);
CREATE INDEX IF NOT EXISTS idx_entity_vectors_document ON entity_vectors(document_hash);
CREATE INDEX IF NOT EXISTS idx_entity_vectors_node_type ON entity_vectors(node_type);
)sql";

} // namespace

SqliteVecBackend::Impl::Impl(const Config& config) : config_(config) {}

SqliteVecBackend::Impl::~Impl() {
    close();
}

/// Get raw SQLite handle (for migration/testing only)
sqlite3* SqliteVecBackend::Impl::dbHandle() const {
    return db_;
}

bool SqliteVecBackend::Impl::usesVec0SearchEngine() const {
    return config_.search_engine == VectorSearchEngine::Vec0L2;
}

bool SqliteVecBackend::Impl::usesSimeonPqSearchEngine() const {
    return config_.search_engine == VectorSearchEngine::SimeonPqAdc;
}

bool SqliteVecBackend::Impl::usesExactSearchEngine() const {
    return config_.search_engine == VectorSearchEngine::ExactScan;
}

Result<void> SqliteVecBackend::Impl::initialize(const std::string& db_path) {
    std::unique_lock lock(mutex_);

    if (db_) {
        return Error{ErrorCode::InvalidState, "Already initialized"};
    }

    query_dim_counts_.clear();

    // Embedding workers can concurrently search this one backend while semantic graph
    // ingestion materializes Simeon PQ candidates. Some release configurations link SQLite
    // in multi-thread mode, where sqlite3_open() leaves an individual connection unprotected.
    // Require a serialized connection explicitly so the backend remains safe regardless of
    // the linked SQLite library's process-wide default.
    constexpr int kOpenFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;
    int rc = sqlite3_open_v2(db_path.c_str(), &db_, kOpenFlags, nullptr);
    if (rc != SQLITE_OK) {
        std::string err = db_ ? sqlite3_errmsg(db_) : "Unknown error";
        if (db_) {
            sqlite3_close(db_);
            db_ = nullptr;
        }
        return Error{ErrorCode::DatabaseError, "Failed to open database: " + err};
    }
    if (sqlite3_db_mutex(db_) == nullptr) {
        sqlite3_close(db_);
        db_ = nullptr;
        return Error{ErrorCode::DatabaseError,
                     "Vector backend requires a serialized SQLite connection"};
    }

    // Set busy timeout so lock contention waits rather than failing immediately.
    // 5 seconds matches the retry budget used elsewhere in the vector backend.
    sqlite3_busy_timeout(db_, 5000);

    // Enable WAL mode for better concurrency
    sqlite3_exec(db_, "PRAGMA journal_mode=WAL", nullptr, nullptr, nullptr);
    sqlite3_exec(db_, "PRAGMA synchronous=NORMAL", nullptr, nullptr, nullptr);
    const int cacheSizeKb =
        (config_.sqlite_cache_size_kb.has_value() && *config_.sqlite_cache_size_kb > 0)
            ? *config_.sqlite_cache_size_kb
            : 16384;
    const std::string cachePragma = "PRAGMA cache_size=-" + std::to_string(cacheSizeKb);
    sqlite3_exec(db_, cachePragma.c_str(), nullptr, nullptr, nullptr);
    if (config_.sqlite_wal_autocheckpoint_pages.has_value() &&
        *config_.sqlite_wal_autocheckpoint_pages >= 0) {
        const std::string walPragma =
            "PRAGMA wal_autocheckpoint=" + std::to_string(*config_.sqlite_wal_autocheckpoint_pages);
        sqlite3_exec(db_, walPragma.c_str(), nullptr, nullptr, nullptr);
    }
    if (config_.sqlite_journal_size_limit_bytes.has_value() &&
        *config_.sqlite_journal_size_limit_bytes >= 0) {
        const std::string journalPragma =
            "PRAGMA journal_size_limit=" + std::to_string(*config_.sqlite_journal_size_limit_bytes);
        sqlite3_exec(db_, journalPragma.c_str(), nullptr, nullptr, nullptr);
    }
    sqlite3_exec(db_, "PRAGMA temp_store=MEMORY", nullptr, nullptr, nullptr);
#ifndef _WIN32
    sqlite3_exec(db_, "PRAGMA mmap_size=268435456", nullptr, nullptr, nullptr); // 256MB
#endif
    // No mmap on Windows: while this connection maps vectors.db, SetEndOfFile from any
    // other handle fails with ERROR_USER_MAPPED_FILE, which SQLite's winTruncate ignores.
    // RepairService's idle VACUUM runs on its own connection, so the rewritten file would
    // never shrink on disk.

    // Register all sqlite-vec functions: vec0 module (for V1 migration), distance functions
    // (l2, l1, cosine, hamming), utility functions (vec_length, vec_type, vec_f32, etc.),
    // and enhanced functions (vec_dot, vec_magnitude, vec_scale, vec_mean)
    auto func_result = sqlite_vec_cpp::sqlite::register_yams_minimal_functions(db_);
    if (!func_result) {
        spdlog::warn("[VectorInit] Failed to register sqlite-vec functions: {}",
                     func_result.error().message);
        // Continue anyway - migration will handle this gracefully
    } else {
        spdlog::info("[VectorInit] sqlite-vec functions registered (vec0, l2, cosine)");
    }

    // Check for V1 schema and migrate if needed
    auto schema_version = VectorSchemaMigration::detectVersion(db_);
    if (schema_version == VectorSchemaMigration::SchemaVersion::V1) {
        spdlog::info("Detected V1 vector schema, migrating to V2.1...");
        auto migrate_result = VectorSchemaMigration::migrateV1ToV2(db_, config_.embedding_dim);
        if (!migrate_result) {
            spdlog::error("V1 to V2 migration failed: {}", migrate_result.error().message);
            sqlite3_close(db_);
            db_ = nullptr;
            return Error{ErrorCode::DatabaseError,
                         "Schema migration failed: " + migrate_result.error().message};
        }
        spdlog::info("V1 to V2.1 migration completed successfully");
    } else if (schema_version == VectorSchemaMigration::SchemaVersion::V2) {
        // Upgrade V2 to V2.1 (add embedding_dim column)
        spdlog::info("Detected V2 vector schema, upgrading to V2.1...");
        auto migrate_result = VectorSchemaMigration::migrateV2ToV2_1(db_);
        if (!migrate_result) {
            spdlog::error("V2 to V2.1 migration failed: {}", migrate_result.error().message);
            sqlite3_close(db_);
            db_ = nullptr;
            return Error{ErrorCode::DatabaseError,
                         "Schema migration failed: " + migrate_result.error().message};
        }
        spdlog::info("V2 to V2.1 migration completed successfully");
    } else if (schema_version == VectorSchemaMigration::SchemaVersion::V2_2) {
        spdlog::info("Detected legacy TurboQuant vector schema, retiring unused storage...");
        auto migrate_result = VectorSchemaMigration::migrateV2_2ToV2_3(db_);
        if (!migrate_result) {
            spdlog::error("TurboQuant retirement failed: {}", migrate_result.error().message);
            sqlite3_close(db_);
            db_ = nullptr;
            return migrate_result.error();
        }
    }

    db_path_ = db_path;
    initialized_.store(true, std::memory_order_release);
    refreshQueryDimCountsUnlocked();
    detail::trace_vector_db_lifetime("open", this, db_path_, db_, SQLITE_OK,
                                     detail::count_live_statements(db_));

    // If tables already exist, prepare statements for immediate use
    // (inline check to avoid lock contention - we already hold the lock)
    {
        sqlite3_stmt* check_stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kTableExists, -1, &check_stmt, nullptr);
        if (rc == SQLITE_OK) {
            rc = sqlite3_step(check_stmt);
            bool exists = (rc == SQLITE_ROW);
            sqlite3_finalize(check_stmt);
            if (exists) {
                auto persistenceSchema = ensurePersistenceSchemaUnlocked();
                if (!persistenceSchema) {
                    sqlite3_close_v2(db_);
                    db_ = nullptr;
                    initialized_.store(false, std::memory_order_release);
                    return persistenceSchema.error();
                }
                prepareStatements();
            }
        }
    }

    return Result<void>{};
}

void SqliteVecBackend::Impl::close() {
    std::unique_lock lock(mutex_);
    detail::trace_vector_db_lifetime("close.begin", this, db_path_, db_, SQLITE_OK,
                                     detail::count_live_statements(db_));

    if (db_ && in_transaction_) {
        (void)detail::execWithRetry(db_, "ROLLBACK");
        in_transaction_ = false;
        transaction_owner_ = {};
    }

    // Finalize prepared statements
    finalizeStatements();

    if (db_) {
        sqlite3* db = db_;
        const int liveStatementsBeforeClose = detail::count_live_statements(db);
        int rc = sqlite3_close_v2(db);
        if (rc != SQLITE_OK) {
            spdlog::warn("[VectorDB] close_v2 deferred/failed for '{}': {}", db_path_,
                         sqlite3_errstr(rc));
        }
        detail::trace_vector_db_lifetime("close.sqlite", this, db_path_, db, rc,
                                         liveStatementsBeforeClose);
        db_ = nullptr;
    }

    initialized_.store(false, std::memory_order_release);
    query_dim_counts_.clear();
    vec0_ready_dims_.clear();
    vec0_dirty_dims_.clear();
    simeon_pq_indices_.clear();
    simeon_pq_ready_dims_.clear();
    simeon_pq_dirty_dims_.clear();
    detail::trace_vector_db_lifetime("close.end", this, db_path_, db_);
}

bool SqliteVecBackend::Impl::isInitialized() const noexcept {
    // Lock-free: readiness flag is published with release after init, read with
    // acquire. Prevents status/health paths from blocking on the long-held
    // unique_lock acquired by buildIndex/rebuild paths.
    return initialized_.load(std::memory_order_acquire);
}

Result<void> SqliteVecBackend::Impl::createTables(size_t embedding_dim) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    config_.embedding_dim = embedding_dim;

    char* err_msg = nullptr;
    int rc = sqlite3_exec(db_, kCreateVectorsTable, nullptr, nullptr, &err_msg);
    if (rc != SQLITE_OK) {
        std::string err = err_msg ? err_msg : "Unknown error";
        sqlite3_free(err_msg);
        return Error{ErrorCode::DatabaseError, "Failed to create tables: " + err};
    }

    // Create entity_vectors table for symbol/entity embeddings
    rc = sqlite3_exec(db_, kCreateEntityVectorsTable, nullptr, nullptr, &err_msg);
    if (rc != SQLITE_OK) {
        std::string err = err_msg ? err_msg : "Unknown error";
        sqlite3_free(err_msg);
        return Error{ErrorCode::DatabaseError, "Failed to create entity_vectors table: " + err};
    }

    if (auto er = ensurePersistenceSchemaUnlocked(); !er) {
        return er;
    }

    // NOTE: Legacy vectors_hnsw_meta/vectors_hnsw_nodes and per-dim
    // vectors_{dim}_hnsw_* tables are no longer created. Existing databases
    // may still contain them; a future migration can drop them.

    // Prepare statements
    prepareStatements();

    return Result<void>{};
}

/// Idempotent self-heal for the Simeon PQ persistence tables.
/// Legacy vectors.db files predate kCreateSimeonPqMeta/Codes, so the
/// load+save path silently no-ops on every restart and the PQ index
/// rebuilds from scratch (~16 s @ 280k vectors). Calling this from the
/// existing-tables init branch heals the schema once on next open.
Result<void> SqliteVecBackend::Impl::ensurePersistenceSchema() {
    std::unique_lock lock(mutex_);
    return ensurePersistenceSchemaUnlocked();
}

Result<void> SqliteVecBackend::Impl::ensurePersistenceSchemaUnlocked() {
    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("ensure persistence schema"); !owner) {
        return owner;
    }
    char* err_msg = nullptr;
    int rc = sqlite3_exec(db_, kCreateSimeonPqMeta, nullptr, nullptr, &err_msg);
    if (rc != SQLITE_OK) {
        std::string err = err_msg ? err_msg : "Unknown error";
        sqlite3_free(err_msg);
        return Error{ErrorCode::DatabaseError, "Failed to ensure simeon_pq_meta table: " + err};
    }

    const auto columnExists = [&](const char* column) -> Result<bool> {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, "PRAGMA table_info(simeon_pq_meta)", -1, &stmt, nullptr) !=
            SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to inspect simeon_pq_meta: ") + sqlite3_errmsg(db_)};
        }
        bool found = false;
        int stepRc = SQLITE_OK;
        while ((stepRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            const auto* name = sqlite3_column_text(stmt, 1);
            if (name != nullptr &&
                std::string_view(reinterpret_cast<const char*>(name)) == column) {
                found = true;
                break;
            }
        }
        sqlite3_finalize(stmt);
        if (stepRc != SQLITE_ROW && stepRc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to inspect simeon_pq_meta columns: ") +
                             sqlite3_errmsg(db_)};
        }
        return found;
    };
    const auto ensureColumn = [&](const char* column, const char* ddl) -> Result<void> {
        auto exists = columnExists(column);
        if (!exists) {
            return exists.error();
        }
        if (exists.value()) {
            return Result<void>{};
        }
        char* alterError = nullptr;
        const int alterRc = sqlite3_exec(db_, ddl, nullptr, nullptr, &alterError);
        if (alterRc != SQLITE_OK) {
            std::string error = alterError ? alterError : "Unknown error";
            sqlite3_free(alterError);
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to migrate simeon_pq_meta column ") + column + ": " +
                             error};
        }
        return Result<void>{};
    };
    if (auto result = ensureColumn(
            "train_limit",
            "ALTER TABLE simeon_pq_meta ADD COLUMN train_limit INTEGER NOT NULL DEFAULT 0");
        !result) {
        return result;
    }
    if (auto result =
            ensureColumn("source_generation",
                         "ALTER TABLE simeon_pq_meta ADD COLUMN source_generation INTEGER NOT NULL "
                         "DEFAULT -1");
        !result) {
        return result;
    }
    rc = sqlite3_exec(db_, kCreateSimeonPqCodes, nullptr, nullptr, &err_msg);
    if (rc != SQLITE_OK) {
        std::string err = err_msg ? err_msg : "Unknown error";
        sqlite3_free(err_msg);
        return Error{ErrorCode::DatabaseError, "Failed to ensure simeon_pq_codes table: " + err};
    }
    // Generation state and all mutation triggers form one correctness boundary. Install them
    // under a write transaction so another connection cannot mutate vectors after the row is
    // created but before every trigger is active. Respect a transaction already owned by the
    // caller rather than committing or rolling it back here.
    const bool ownsGenerationSchemaTransaction = sqlite3_get_autocommit(db_) != 0;
    const auto executeGenerationSchemaStep = [&](const char* sql,
                                                 std::string_view action) -> Result<void> {
        char* stepError = nullptr;
        const int stepRc = sqlite3_exec(db_, sql, nullptr, nullptr, &stepError);
        if (stepRc == SQLITE_OK) {
            return Result<void>{};
        }
        std::string detail = stepError ? stepError : "Unknown error";
        sqlite3_free(stepError);
        return Error{ErrorCode::DatabaseError, "Failed to " + std::string(action) + ": " + detail};
    };
    const auto rollbackOwnedGenerationSchemaTransaction = [&] {
        if (ownsGenerationSchemaTransaction) {
            sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
        }
    };

    if (ownsGenerationSchemaTransaction) {
        auto begin = executeGenerationSchemaStep("BEGIN IMMEDIATE", "begin generation schema");
        if (!begin) {
            return begin.error();
        }
    }
    if (auto table = executeGenerationSchemaStep(kCreateVectorIndexGeneration,
                                                 "ensure vector index generation table");
        !table) {
        rollbackOwnedGenerationSchemaTransaction();
        return table.error();
    }
    // Legacy files have the table without the structural counter. Add it before the
    // triggers that maintain it are (re)installed in the same transaction.
    {
        bool hasStructural = false;
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, "PRAGMA table_info(vector_index_generation)", -1, &stmt,
                               nullptr) != SQLITE_OK) {
            rollbackOwnedGenerationSchemaTransaction();
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to inspect vector_index_generation: ") +
                             sqlite3_errmsg(db_)};
        }
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            const auto* name = sqlite3_column_text(stmt, 1);
            if (name != nullptr &&
                std::string_view(reinterpret_cast<const char*>(name)) == "structural_generation") {
                hasStructural = true;
                break;
            }
        }
        sqlite3_finalize(stmt);
        if (!hasStructural) {
            if (auto column =
                    executeGenerationSchemaStep(kAddVectorIndexStructuralGeneration,
                                                "add vector index structural generation column");
                !column) {
                rollbackOwnedGenerationSchemaTransaction();
                return column.error();
            }
        }
    }
    if (auto triggers = executeGenerationSchemaStep(kCreateVectorIndexGenerationTriggers,
                                                    "ensure vector index generation triggers");
        !triggers) {
        rollbackOwnedGenerationSchemaTransaction();
        return triggers.error();
    }
    if (ownsGenerationSchemaTransaction) {
        auto commit = executeGenerationSchemaStep("COMMIT", "commit generation schema");
        if (!commit) {
            rollbackOwnedGenerationSchemaTransaction();
            return commit.error();
        }
    }
    return Result<void>{};
}

bool SqliteVecBackend::Impl::tablesExist() const {
    std::shared_lock lock(mutex_);

    if (!db_)
        return false;

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db_, kTableExists, -1, &stmt, nullptr);
    if (rc != SQLITE_OK) {
        return false;
    }

    rc = sqlite3_step(stmt);
    bool exists = (rc == SQLITE_ROW);
    sqlite3_finalize(stmt);

    return exists;
}

/// Checkpoint vectors.db WAL using PASSIVE mode (non-blocking).
/// If the WAL exceeds a size threshold, escalate to TRUNCATE to reclaim disk.
Result<void> SqliteVecBackend::Impl::checkpointWal() {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    return checkpointWalUnlocked();
}

bool SqliteVecBackend::Impl::releaseIdleMemory() {
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock.owns_lock() || !db_) {
        return false;
    }
    return sqlite3_db_release_memory(db_) == SQLITE_OK;
}

Result<void> SqliteVecBackend::Impl::beginBulkLoad() {
    return beginBulkLoadUnlocked();
}

Result<void> SqliteVecBackend::Impl::finalizeBulkLoad() {
    return finalizeBulkLoadUnlocked();
}

Result<void>
SqliteVecBackend::Impl::requireTransactionOwnerUnlocked(std::string_view operation) const {
    if (in_transaction_ && transaction_owner_ != std::this_thread::get_id()) {
        return Error{ErrorCode::InvalidState,
                     std::string(operation) +
                         " rejected: explicit transaction belongs to another thread"};
    }
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::checkpointWalUnlocked() {
    int walLog = 0, walCkpt = 0;

    // First try PASSIVE (non-blocking, won't interfere with readers)
    int rc = sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &walLog, &walCkpt);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError,
                     std::string("WAL checkpoint failed: ") + sqlite3_errmsg(db_)};
    }

    spdlog::debug("[VectorDB] WAL checkpoint PASSIVE: log={} checkpointed={}", walLog, walCkpt);

    // If significant un-checkpointed pages remain, try TRUNCATE to reclaim disk.
    // Threshold: 50K pages (~200MB at 4KB page size).
    constexpr int kTruncateThreshold = 50000;
    if (walLog > kTruncateThreshold && walLog > walCkpt) {
        spdlog::info("[VectorDB] WAL has {} uncheckpointed pages, attempting TRUNCATE",
                     walLog - walCkpt);
        rc = sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_TRUNCATE, &walLog, &walCkpt);
        if (rc == SQLITE_OK) {
            spdlog::info("[VectorDB] WAL TRUNCATE succeeded");
        } else {
            // TRUNCATE requires exclusive access; PASSIVE fallback is fine
            spdlog::debug("[VectorDB] WAL TRUNCATE not possible (busy): {}", sqlite3_errmsg(db_));
        }
    }

    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::beginTransaction() {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    if (in_transaction_) {
        return Error{ErrorCode::InvalidState, "Already in transaction"};
    }

    // Use libsql-aware transaction begin with retry
    if (!detail::beginTransactionWithRetry(db_)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
    }

    in_transaction_ = true;
    transaction_owner_ = std::this_thread::get_id();
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::commitTransaction() {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    if (!in_transaction_) {
        return Error{ErrorCode::InvalidState, "Not in transaction"};
    }
    if (transaction_owner_ != std::this_thread::get_id()) {
        return Error{ErrorCode::InvalidState,
                     "Only the transaction owner may commit the transaction"};
    }

    if (!detail::execWithRetry(db_, "COMMIT")) {
        return Error{ErrorCode::DatabaseError, "Failed to commit transaction"};
    }

    in_transaction_ = false;
    transaction_owner_ = {};
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::rollbackTransaction() {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }

    if (!in_transaction_) {
        return Error{ErrorCode::InvalidState, "Not in transaction"};
    }
    if (transaction_owner_ != std::this_thread::get_id()) {
        return Error{ErrorCode::InvalidState,
                     "Only the transaction owner may roll back the transaction"};
    }

    if (!detail::execWithRetry(db_, "ROLLBACK")) {
        return Error{ErrorCode::DatabaseError, "Failed to rollback transaction"};
    }

    in_transaction_ = false;
    transaction_owner_ = {};
    refreshQueryDimCountsUnlocked();
    vec0_ready_dims_.clear();
    vec0_dirty_dims_.clear();
    simeon_pq_indices_.clear();
    simeon_pq_ready_dims_.clear();
    simeon_pq_dirty_dims_.clear();
    return Result<void>{};
}

// Get stored embedding dimension from database
// Probes the database to detect dimension from existing vectors
std::optional<size_t> SqliteVecBackend::Impl::getStoredEmbeddingDimension() const {
    std::shared_lock lock(mutex_);
    if (!initialized_ || !db_) {
        return std::nullopt;
    }

    // Probe the database for existing vectors - don't trust config value
    // as it may differ from what's actually stored
    // First check if vectors table exists
    const char* check_table =
        "SELECT name FROM sqlite_master WHERE type='table' AND name='vectors'";
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, check_table, -1, &stmt, nullptr) != SQLITE_OK) {
        return std::nullopt;
    }
    bool table_exists = (sqlite3_step(stmt) == SQLITE_ROW);
    sqlite3_finalize(stmt);

    if (!table_exists) {
        return std::nullopt;
    }

    // Try to get dimension from the embedding_dim column first (V2.1+ schema)
    const char* probe_dim_col = "SELECT embedding_dim FROM vectors WHERE embedding_dim > 0 LIMIT 1";
    if (sqlite3_prepare_v2(db_, probe_dim_col, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            int64_t dim = sqlite3_column_int64(stmt, 0);
            sqlite3_finalize(stmt);
            if (dim > 0) {
                return static_cast<size_t>(dim);
            }
        } else {
            sqlite3_finalize(stmt);
        }
    }

    // Fallback: infer dimension from BLOB size (V2.0 schema without embedding_dim column)
    const char* probe_sql =
        "SELECT LENGTH(embedding) / 4 FROM vectors "
        "WHERE embedding IS NOT NULL AND LENGTH(embedding) >= 4 AND (LENGTH(embedding) % 4) = 0 "
        "LIMIT 1";
    if (sqlite3_prepare_v2(db_, probe_sql, -1, &stmt, nullptr) != SQLITE_OK) {
        return std::nullopt;
    }

    std::optional<size_t> dim;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        int64_t blob_floats = sqlite3_column_int64(stmt, 0);
        if (blob_floats > 0) {
            dim = static_cast<size_t>(blob_floats);
        }
    }
    sqlite3_finalize(stmt);

    return dim;
}

// Drop the selected vector table groups.
Result<void> SqliteVecBackend::Impl::dropTableGroups(VectorTableGroups groups) {
    std::unique_lock lock(mutex_);

    if (!db_) {
        return Error{ErrorCode::NotInitialized, "Database not initialized"};
    }
    if (auto owner = requireTransactionOwnerUnlocked("drop table groups"); !owner) {
        return owner;
    }

    // Finalize all prepared statements
    finalizeStatements();

    // Re-prepare cached statements unless the `vectors` table itself was dropped and committed,
    // so failed/rolled-back drops and partial drops (e.g. simeonPq/entityVectors only) leave
    // cached `vectors` statements ready for readers and writers.
    bool vectorsDropped = false;
    struct RestoreStatementsGuard {
        Impl* self;
        bool& vectorsDropped;
        ~RestoreStatementsGuard() {
            if (!vectorsDropped && self->db_) {
                self->prepareStatements();
            }
        }
    } restoreStatementsGuard{this, vectorsDropped};

    // Vectors group: legacy HNSW shadow tables (orphaned by HNSW removal) and per-dim vec0
    // virtual tables (their shadow tables go with them), then `vectors` itself.
    // SimeonPq group: simeon_pq_meta + simeon_pq_codes. EntityVectors: entity_vectors.
    std::string selection;
    const auto addSelection = [&selection](const char* clause) {
        selection += selection.empty() ? "(" : " OR ";
        selection += clause;
    };
    if (groups.vectors) {
        addSelection("name LIKE 'vectors_%_hnsw_meta' OR name LIKE 'vectors_%_hnsw_nodes' OR "
                     "name = 'vectors_hnsw_meta' OR name = 'vectors_hnsw_nodes' OR "
                     "(name LIKE 'vectors\\_%\\_vec0' ESCAPE '\\' AND "
                     "sql LIKE 'CREATE VIRTUAL TABLE%')");
    }
    if (groups.simeonPq) {
        addSelection("name = 'simeon_pq_meta' OR name = 'simeon_pq_codes'");
    }
    if (groups.entityVectors) {
        addSelection("name = 'entity_vectors'");
    }

    std::vector<std::string> tables_to_drop;
    if (!selection.empty()) {
        const std::string find_tables =
            "SELECT name FROM sqlite_master WHERE type='table' AND " + selection + ")";
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, find_tables.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to list vector tables: ") + sqlite3_errmsg(db_)};
        }
        int rc = SQLITE_ROW;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            const char* table_name = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
            if (table_name) {
                tables_to_drop.push_back(std::string("DROP TABLE IF EXISTS \"") + table_name +
                                         "\"");
            }
        }
        sqlite3_finalize(stmt);
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to list vector tables: ") + sqlite3_errstr(rc)};
        }
    }

    if (groups.vectors) {
        tables_to_drop.push_back("DROP TABLE IF EXISTS vectors");
        // DROP TABLE does not fire the delete trigger. Bump both counters so a holder of an
        // in-memory PQ index sees that the rows it was built from are gone.
        // pragma_table_info yields no rows when the table does not exist.
        bool hasGeneration = false;
        bool hasStructural = false;
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, "SELECT name FROM pragma_table_info('vector_index_generation')",
                               -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to inspect vector_index_generation: ") +
                             sqlite3_errmsg(db_)};
        }
        int rc = SQLITE_ROW;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            const auto* name = sqlite3_column_text(stmt, 0);
            if (name == nullptr)
                continue;
            const std::string_view column(reinterpret_cast<const char*>(name));
            hasGeneration = hasGeneration || column == "generation";
            hasStructural = hasStructural || column == "structural_generation";
        }
        sqlite3_finalize(stmt);
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to inspect vector_index_generation: ") +
                             sqlite3_errstr(rc)};
        }
        if (hasStructural) {
            tables_to_drop.push_back("UPDATE vector_index_generation "
                                     "SET generation = generation + 1, "
                                     "structural_generation = structural_generation + 1 "
                                     "WHERE id = 1");
        } else if (hasGeneration) {
            tables_to_drop.push_back(
                "UPDATE vector_index_generation SET generation = generation + 1 WHERE id = 1");
        }
    }

    // One transaction: a failure leaves the previous schema intact.
    auto exec = [this](const char* sql, std::string& err) {
        char* err_msg = nullptr;
        const int rc = sqlite3_exec(db_, sql, nullptr, nullptr, &err_msg);
        if (rc != SQLITE_OK) {
            err = err_msg ? err_msg : "Unknown error";
            sqlite3_free(err_msg);
            return false;
        }
        return true;
    };
    std::string err;
    if (!exec("BEGIN IMMEDIATE", err)) {
        return Error{ErrorCode::DatabaseError, "Failed to begin drop transaction: " + err};
    }
    for (const auto& sql : tables_to_drop) {
        if (!exec(sql.c_str(), err)) {
            std::string ignored;
            exec("ROLLBACK", ignored);
            return Error{ErrorCode::DatabaseError, "Failed to drop tables: " + err};
        }
    }
    if (!exec("COMMIT", err)) {
        std::string ignored;
        exec("ROLLBACK", ignored);
        return Error{ErrorCode::DatabaseError, "Failed to commit table drop: " + err};
    }
    vectorsDropped = groups.vectors;

    if (groups.vectors) {
        vec0_ready_dims_.clear();
        vec0_dirty_dims_.clear();
        query_dim_counts_.clear();
    }
    if (groups.vectors || groups.simeonPq) {
        simeon_pq_indices_.clear();
        simeon_pq_ready_dims_.clear();
        simeon_pq_dirty_dims_.clear();
    }

    spdlog::info("Dropped {} vector-related tables", tables_to_drop.size());
    return Result<void>{};
}

// Drop all vector tables
Result<void> SqliteVecBackend::Impl::dropTables() {
    return dropTableGroups(VectorTableGroups::all());
}

// Prepare the statements that are not prepared yet. initialize() and createTables() both
// call this on an existing database; preparing over a live handle would leak it, and the
// leaked statements keep the connection alive after sqlite3_close_v2().
void SqliteVecBackend::Impl::prepareStatements() {
    std::lock_guard stmt_lock(stmt_mutex_);
    auto prepare = [this](const char* sql, sqlite3_stmt*& stmt) {
        if (!stmt) {
            sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr);
        }
    };
    prepare(kInsertVector, stmt_insert_);
    prepare(kSelectByChunkId, stmt_select_by_chunk_id_);
    prepare(kSelectByRowid, stmt_select_by_rowid_);
    prepare(kSelectRerankByRowid, stmt_select_rerank_by_rowid_);
    prepare(kSelectRerankBatchByRowid, stmt_select_rerank_batch_by_rowid_);
    prepare(kSelectFullBatchByRowid, stmt_select_full_batch_by_rowid_);
    prepare(kSelectSnippetBatchByRowid, stmt_select_snippet_batch_by_rowid_);
    prepare(kSelectByDocumentHash, stmt_select_by_doc_);
    prepare(kDeleteByChunkId, stmt_delete_by_chunk_id_);
    prepare(kDeleteByDocumentHash, stmt_delete_by_doc_);
    prepare(kGetRowidByChunkId, stmt_get_rowid_);
    prepare(kCountVectors, stmt_count_);
    prepare(kHasEmbedding, stmt_has_embedding_);
}

// Finalize all statements
void SqliteVecBackend::Impl::finalizeStatements() {
    std::lock_guard stmt_lock(stmt_mutex_);
    if (stmt_insert_)
        sqlite3_finalize(stmt_insert_);
    if (stmt_select_by_chunk_id_)
        sqlite3_finalize(stmt_select_by_chunk_id_);
    if (stmt_select_by_rowid_)
        sqlite3_finalize(stmt_select_by_rowid_);
    if (stmt_select_rerank_by_rowid_)
        sqlite3_finalize(stmt_select_rerank_by_rowid_);
    if (stmt_select_rerank_batch_by_rowid_)
        sqlite3_finalize(stmt_select_rerank_batch_by_rowid_);
    if (stmt_select_full_batch_by_rowid_)
        sqlite3_finalize(stmt_select_full_batch_by_rowid_);
    if (stmt_select_snippet_batch_by_rowid_)
        sqlite3_finalize(stmt_select_snippet_batch_by_rowid_);
    if (stmt_select_by_doc_)
        sqlite3_finalize(stmt_select_by_doc_);
    if (stmt_delete_by_chunk_id_)
        sqlite3_finalize(stmt_delete_by_chunk_id_);
    if (stmt_delete_by_doc_)
        sqlite3_finalize(stmt_delete_by_doc_);
    if (stmt_get_rowid_)
        sqlite3_finalize(stmt_get_rowid_);
    if (stmt_count_)
        sqlite3_finalize(stmt_count_);
    if (stmt_has_embedding_)
        sqlite3_finalize(stmt_has_embedding_);

    stmt_insert_ = nullptr;
    stmt_select_by_chunk_id_ = nullptr;
    stmt_select_by_rowid_ = nullptr;
    stmt_select_rerank_by_rowid_ = nullptr;
    stmt_select_rerank_batch_by_rowid_ = nullptr;
    stmt_select_full_batch_by_rowid_ = nullptr;
    stmt_select_snippet_batch_by_rowid_ = nullptr;
    stmt_select_by_doc_ = nullptr;
    stmt_delete_by_chunk_id_ = nullptr;
    stmt_delete_by_doc_ = nullptr;
    stmt_get_rowid_ = nullptr;
    stmt_count_ = nullptr;
    stmt_has_embedding_ = nullptr;
}

// beginBulkLoad/finalizeBulkLoad are kept in the public API for ABI compatibility
// and to gate future bulk-mode optimizations. The active search engine
// (vec0 or Simeon PQ) owns its own index lifecycle.
// state to pause/rebuild here; Vec0 and SimeonPQ indices are maintained lazily.
Result<void> SqliteVecBackend::Impl::beginBulkLoadUnlocked() {
    std::unique_lock lock(mutex_);
    return Result<void>{};
}

Result<void> SqliteVecBackend::Impl::finalizeBulkLoadUnlocked() {
    std::unique_lock lock(mutex_);
    return Result<void>{};
}

// ============================================================================
// SqliteVecBackend public interface
// ============================================================================

SqliteVecBackend::SqliteVecBackend() : impl_(std::make_unique<Impl>(Config{})) {}

SqliteVecBackend::SqliteVecBackend(const Config& config) : impl_(std::make_unique<Impl>(config)) {}

SqliteVecBackend::~SqliteVecBackend() = default;

SqliteVecBackend::SqliteVecBackend(SqliteVecBackend&&) noexcept = default;
SqliteVecBackend& SqliteVecBackend::operator=(SqliteVecBackend&&) noexcept = default;

Result<void> SqliteVecBackend::initialize(const std::string& db_path) {
    return impl_->initialize(db_path);
}

void SqliteVecBackend::close() {
    impl_->close();
}

bool SqliteVecBackend::isInitialized() const {
    return impl_->isInitialized();
}

sqlite3* SqliteVecBackend::getDbHandle() const {
    return impl_->dbHandle();
}

Result<void> SqliteVecBackend::createTables(size_t embedding_dim) {
    return impl_->createTables(embedding_dim);
}

bool SqliteVecBackend::tablesExist() const {
    return impl_->tablesExist();
}

Result<void> SqliteVecBackend::ensurePersistenceSchema() {
    return impl_->ensurePersistenceSchema();
}

SqliteVecBackend::SimeonPqIndexStats SqliteVecBackend::simeonPqIndexStats() const {
    return impl_->simeonPqIndexStats();
}

Result<void> SqliteVecBackend::insertVector(const VectorRecord& record) {
    return impl_->insertVector(record);
}

Result<void> SqliteVecBackend::insertVectorsBatch(const std::vector<VectorRecord>& records) {
    return impl_->insertVectorsBatch(records);
}

Result<void> SqliteVecBackend::updateVector(const std::string& chunk_id,
                                            const VectorRecord& record) {
    return impl_->updateVector(chunk_id, record);
}

Result<void> SqliteVecBackend::deleteVector(const std::string& chunk_id) {
    return impl_->deleteVector(chunk_id);
}

Result<void> SqliteVecBackend::deleteVectorsByDocument(const std::string& document_hash) {
    return impl_->deleteVectorsByDocument(document_hash);
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::searchSimilar(const std::vector<float>& query_embedding, size_t k,
                                float similarity_threshold,
                                const std::optional<std::string>& document_hash,
                                const std::unordered_set<std::string>& candidate_hashes,
                                const std::map<std::string, std::string>& metadata_filters) {
    return impl_->searchSimilar(query_embedding, k, similarity_threshold, document_hash,
                                candidate_hashes, metadata_filters);
}

Result<std::vector<VectorRecord>> SqliteVecBackend::searchSimilarWithDiagnostics(
    const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
    const std::optional<std::string>& document_hash,
    const std::unordered_set<std::string>& candidate_hashes,
    const std::map<std::string, std::string>& metadata_filters,
    VectorSearchDiagnostics& diagnostics) {
    const bool collectVisitedDocumentHashes = diagnostics.collectVisitedDocumentHashes;
    const bool searchSnippetOnly = diagnostics.searchSnippetOnly;
    const bool deduplicateByDocument = diagnostics.deduplicateByDocument;
    diagnostics = {};
    diagnostics.collectVisitedDocumentHashes = collectVisitedDocumentHashes;
    diagnostics.searchSnippetOnly = searchSnippetOnly;
    diagnostics.deduplicateByDocument = deduplicateByDocument;
    return impl_->searchSimilar(query_embedding, k, similarity_threshold, document_hash,
                                candidate_hashes, metadata_filters, &diagnostics);
}

Result<std::vector<VectorRecord>> SqliteVecBackend::searchDocumentCandidatesWithDiagnostics(
    const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
    const std::unordered_set<std::string>& candidate_hashes, VectorSearchDiagnostics& diagnostics) {
    const bool collectVisitedDocumentHashes = diagnostics.collectVisitedDocumentHashes;
    const bool searchSnippetOnly = diagnostics.searchSnippetOnly;
    diagnostics = {};
    diagnostics.collectVisitedDocumentHashes = collectVisitedDocumentHashes;
    diagnostics.searchSnippetOnly = searchSnippetOnly;
    return impl_->searchDocumentCandidates(query_embedding, k, similarity_threshold,
                                           candidate_hashes, &diagnostics);
}

Result<std::vector<VectorRecord>> SqliteVecBackend::searchExactCandidatesWithDiagnostics(
    const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
    const std::unordered_set<std::string>& candidate_hashes, VectorSearchDiagnostics& diagnostics) {
    const bool collectVisitedDocumentHashes = diagnostics.collectVisitedDocumentHashes;
    diagnostics = {};
    diagnostics.collectVisitedDocumentHashes = collectVisitedDocumentHashes;
    return impl_->searchExactCandidates(query_embedding, k, similarity_threshold, candidate_hashes,
                                        &diagnostics);
}

Result<std::vector<VectorRecord>> SqliteVecBackend::searchAllExactCandidateRowsWithDiagnostics(
    const std::vector<float>& query_embedding, float similarity_threshold,
    const std::unordered_set<std::string>& candidate_hashes, VectorSearchDiagnostics& diagnostics) {
    const bool collectVisitedDocumentHashes = diagnostics.collectVisitedDocumentHashes;
    diagnostics = {};
    diagnostics.collectVisitedDocumentHashes = collectVisitedDocumentHashes;
    return impl_->searchAllExactCandidateRows(query_embedding, similarity_threshold,
                                              candidate_hashes, &diagnostics);
}

Result<std::vector<std::vector<VectorRecord>>>
SqliteVecBackend::searchSimilarBatch(const std::vector<std::vector<float>>& query_embeddings,
                                     size_t k, float similarity_threshold, size_t num_threads) {
    return impl_->searchSimilarBatch(query_embeddings, k, similarity_threshold, num_threads);
}

Result<std::optional<VectorRecord>> SqliteVecBackend::getVector(const std::string& chunk_id) {
    return impl_->getVector(chunk_id);
}

Result<std::map<std::string, VectorRecord>>
SqliteVecBackend::getVectorsBatch(const std::vector<std::string>& chunk_ids) {
    return impl_->getVectorsBatch(chunk_ids);
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::getVectorsByDocument(const std::string& document_hash) {
    return impl_->getVectorsByDocument(document_hash);
}

Result<std::unordered_map<std::string, VectorRecord>>
SqliteVecBackend::getDocumentLevelVectorsAll() {
    return impl_->getDocumentLevelVectorsAll();
}

Result<size_t>
SqliteVecBackend::forEachDocumentLevelVector(const std::function<bool(VectorRecord&&)>& visitor) {
    return impl_->forEachDocumentLevelVector(visitor);
}

Result<bool> SqliteVecBackend::hasEmbedding(const std::string& document_hash) {
    return impl_->hasEmbedding(document_hash);
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::getVectorsPage(std::string_view afterDocumentHash, std::string_view afterChunkId,
                                 std::size_t limit) {
    return impl_->getVectorsPage(afterDocumentHash, afterChunkId, limit);
}

Result<std::unordered_set<std::string>> SqliteVecBackend::getEmbeddedDocumentHashes() {
    return impl_->getEmbeddedDocumentHashes();
}

Result<std::vector<std::string>>
SqliteVecBackend::getStaleEmbeddings(const std::string& modelId, const std::string& modelVersion) {
    return impl_->getStaleEmbeddings(modelId, modelVersion);
}

Result<std::vector<VectorRecord>>
SqliteVecBackend::getEmbeddingsByVersion(const std::string& modelVersion, size_t limit) {
    return impl_->getEmbeddingsByVersion(modelVersion, limit);
}

Result<void> SqliteVecBackend::markAsStale(const std::string& chunkId) {
    return impl_->markAsStale(chunkId);
}

Result<size_t> SqliteVecBackend::getVectorCount() {
    return impl_->getVectorCount();
}

Result<VectorDatabaseStats> SqliteVecBackend::getStats() {
    return impl_->getStats();
}

Result<void> SqliteVecBackend::buildIndex() {
    return impl_->buildIndex();
}

Result<void> SqliteVecBackend::prepareSearchIndex() {
    return impl_->prepareSearchIndex();
}

Result<bool> SqliteVecBackend::hasReusablePersistedSearchIndex() {
    return impl_->hasReusablePersistedSearchIndex();
}

Result<void> SqliteVecBackend::optimize() {
    return impl_->optimize();
}

Result<void> SqliteVecBackend::persistIndex() {
    return impl_->persistIndex();
}

Result<void> SqliteVecBackend::checkpointWal() {
    return impl_->checkpointWal();
}

bool SqliteVecBackend::releaseIdleMemory() {
    return impl_->releaseIdleMemory();
}

Result<void> SqliteVecBackend::beginBulkLoad() {
    return impl_->beginBulkLoad();
}

Result<void> SqliteVecBackend::finalizeBulkLoad() {
    return impl_->finalizeBulkLoad();
}

Result<void> SqliteVecBackend::beginTransaction() {
    return impl_->beginTransaction();
}

Result<void> SqliteVecBackend::commitTransaction() {
    return impl_->commitTransaction();
}

Result<void> SqliteVecBackend::rollbackTransaction() {
    return impl_->rollbackTransaction();
}

// ============================================================================
// Backend-specific helpers (compatibility with external code)
// ============================================================================

std::optional<size_t> SqliteVecBackend::getStoredEmbeddingDimension() const {
    return impl_->getStoredEmbeddingDimension();
}

Result<void> SqliteVecBackend::dropTables() {
    return impl_->dropTables();
}

Result<void> SqliteVecBackend::dropTableGroups(VectorTableGroups groups) {
    return impl_->dropTableGroups(groups);
}

Result<void> SqliteVecBackend::ensureEmbeddingRowIdColumn() {
    // No-op for unified schema - no separate rowid sync needed
    return Result<void>{};
}

Result<SqliteVecBackend::OrphanCleanupStats> SqliteVecBackend::cleanupOrphanRows() {
    // No-op for unified schema - no orphans possible
    return OrphanCleanupStats{};
}

Result<void> SqliteVecBackend::ensureVecLoaded() {
    // sqlite-vec-cpp doesn't require extension loading - it's statically linked
    return Result<void>{};
}

// ============================================================================
// Entity Vector Operations
// ============================================================================

Result<void> SqliteVecBackend::insertEntityVector(const EntityVectorRecord& record) {
    return impl_->insertEntityVector(record);
}

Result<void>
SqliteVecBackend::insertEntityVectorsBatch(const std::vector<EntityVectorRecord>& records) {
    return impl_->insertEntityVectorsBatch(records);
}

Result<void> SqliteVecBackend::deleteEntityVectorsByNode(const std::string& node_key) {
    return impl_->deleteEntityVectorsByNode(node_key);
}

Result<void> SqliteVecBackend::deleteEntityVectorsByDocument(const std::string& document_hash) {
    return impl_->deleteEntityVectorsByDocument(document_hash);
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::searchEntities(const std::vector<float>& query_embedding,
                                 const EntitySearchParams& params) {
    return impl_->searchEntities(query_embedding, params);
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::getEntityVectorsByNode(const std::string& node_key) {
    return impl_->getEntityVectorsByNode(node_key);
}

Result<std::vector<EntityVectorRecord>>
SqliteVecBackend::getEntityVectorsByDocument(const std::string& document_hash) {
    return impl_->getEntityVectorsByDocument(document_hash);
}

Result<bool> SqliteVecBackend::hasEntityEmbedding(const std::string& node_key) {
    return impl_->hasEntityEmbedding(node_key);
}

Result<size_t> SqliteVecBackend::getEntityVectorCount() {
    return impl_->getEntityVectorCount();
}

Result<void> SqliteVecBackend::markEntityAsStale(const std::string& node_key) {
    return impl_->markEntityAsStale(node_key);
}

} // namespace yams::vector
