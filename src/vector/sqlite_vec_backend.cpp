#include <yams/config/config_helpers.h>
#include <yams/core/assert.hpp>
#include <yams/profiling.h>
#include <yams/vector/sqlite_vec_backend.h>
#include <yams/vector/vector_schema_migration.h>
#include <yams/vector/vector_utils.h>

#include <yams/common/time_utils.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/sqlite_retry.h>

#include "simeon_pq_persistence.h"

#include <sqlite3.h>
#if defined(__APPLE__)
#include <malloc/malloc.h>
#elif defined(__GLIBC__)
#include <malloc.h>
#endif
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <simeon/pq.hpp>
#include <sqlite-vec-cpp/distances/cosine.hpp>
#include <sqlite-vec-cpp/distances/inner_product.hpp>
#include <sqlite-vec-cpp/distances/l2.hpp>
#include <sqlite-vec-cpp/sqlite/registration.hpp>
#include <sqlite-vec-cpp/sqlite/vec0_module.hpp>

namespace yams::vector {

struct FlatDocumentIndex {
    struct Entry {
        std::uint64_t hash64 = 0;
        std::uint32_t name_offset = 0;
        std::uint32_t name_len = 0;
        std::uint32_t rows_begin = 0;
        std::uint32_t rows_count = 0;
    };

    struct PendingRow {
        std::uint64_t hash64 = 0;
        std::uint32_t name_offset = 0;
        std::uint32_t name_len = 0;
        std::uint32_t row_index = 0;
    };

    struct PendingBatch {
        std::string arena;
        std::vector<PendingRow> rows;

        void reserve(std::size_t rowCount) {
            rows.reserve(rowCount);
            arena.reserve(rowCount * 64);
        }

        void add(std::string_view documentHash, std::size_t rowIndex) {
            const auto offset = static_cast<std::uint32_t>(arena.size());
            const auto len = static_cast<std::uint32_t>(documentHash.size());
            arena.append(documentHash.data(), documentHash.size());
            rows.push_back(PendingRow{
                .hash64 = hashKey(documentHash),
                .name_offset = offset,
                .name_len = len,
                .row_index = static_cast<std::uint32_t>(rowIndex),
            });
        }

        void clear() {
            arena.clear();
            rows.clear();
        }
    };

    static std::uint64_t hashKey(std::string_view value) noexcept {
        std::uint64_t hash = 14695981039346656037ULL;
        for (const unsigned char byte : value) {
            hash ^= byte;
            hash *= 1099511628211ULL;
        }
        return hash;
    }

    std::string hash_arena;
    std::vector<Entry> entries;
    std::vector<std::uint32_t> row_indices;

    void clear() {
        hash_arena.clear();
        entries.clear();
        row_indices.clear();
    }

    [[nodiscard]] std::string_view entryName(const Entry& e) const noexcept {
        return std::string_view(hash_arena.data() + e.name_offset, e.name_len);
    }

    [[nodiscard]] std::span<const std::uint32_t> rowsForEntry(std::size_t entryIdx) const noexcept {
        const auto& e = entries[entryIdx];
        return std::span<const std::uint32_t>(row_indices.data() + e.rows_begin, e.rows_count);
    }

    [[nodiscard]] std::span<const std::uint32_t>
    findRows(std::string_view documentHash) const noexcept {
        const std::uint64_t h = hashKey(documentHash);
        auto it =
            std::lower_bound(entries.begin(), entries.end(), h,
                             [](const Entry& e, std::uint64_t key) { return e.hash64 < key; });
        while (it != entries.end() && it->hash64 == h) {
            if (entryName(*it) == documentHash) {
                return std::span<const std::uint32_t>(row_indices.data() + it->rows_begin,
                                                      it->rows_count);
            }
            ++it;
        }
        return {};
    }

    void buildFromBatch(PendingBatch& batch) {
        clear();
        if (batch.rows.empty()) {
            return;
        }
        auto rowName = [&](const PendingRow& r) noexcept {
            return std::string_view(batch.arena.data() + r.name_offset, r.name_len);
        };
        std::sort(batch.rows.begin(), batch.rows.end(),
                  [&](const PendingRow& a, const PendingRow& b) {
                      if (a.hash64 != b.hash64) {
                          return a.hash64 < b.hash64;
                      }
                      const auto nameA = rowName(a);
                      const auto nameB = rowName(b);
                      if (nameA != nameB) {
                          return nameA < nameB;
                      }
                      return a.row_index < b.row_index;
                  });

        row_indices.reserve(batch.rows.size());
        std::size_t i = 0;
        while (i < batch.rows.size()) {
            const std::uint64_t h = batch.rows[i].hash64;
            const std::string_view name = rowName(batch.rows[i]);
            const auto nameOffset = static_cast<std::uint32_t>(hash_arena.size());
            const auto nameLen = static_cast<std::uint32_t>(name.size());
            hash_arena.append(name.data(), name.size());
            const auto rowsBegin = static_cast<std::uint32_t>(row_indices.size());
            std::size_t j = i;
            while (j < batch.rows.size() && batch.rows[j].hash64 == h &&
                   rowName(batch.rows[j]) == name) {
                row_indices.push_back(batch.rows[j].row_index);
                ++j;
            }
            entries.push_back(Entry{
                .hash64 = h,
                .name_offset = nameOffset,
                .name_len = nameLen,
                .rows_begin = rowsBegin,
                .rows_count = static_cast<std::uint32_t>(j - i),
            });
            i = j;
        }
        hash_arena.shrink_to_fit();
        entries.shrink_to_fit();
        row_indices.shrink_to_fit();
    }

    void mergeBatch(PendingBatch& appended) {
        if (appended.rows.empty()) {
            return;
        }
        if (entries.empty()) {
            buildFromBatch(appended);
            return;
        }
        PendingBatch combined;
        combined.rows.reserve(row_indices.size() + appended.rows.size());
        combined.arena.reserve(hash_arena.size() + appended.arena.size());
        combined.arena.append(hash_arena);
        for (const auto& e : entries) {
            for (std::uint32_t k = 0; k < e.rows_count; ++k) {
                combined.rows.push_back(PendingRow{
                    .hash64 = e.hash64,
                    .name_offset = e.name_offset,
                    .name_len = e.name_len,
                    .row_index = row_indices[e.rows_begin + k],
                });
            }
        }
        const auto baseOffset = static_cast<std::uint32_t>(combined.arena.size());
        combined.arena.append(appended.arena);
        for (const auto& r : appended.rows) {
            combined.rows.push_back(PendingRow{
                .hash64 = r.hash64,
                .name_offset = baseOffset + r.name_offset,
                .name_len = r.name_len,
                .row_index = r.row_index,
            });
        }
        buildFromBatch(combined);
    }

    [[nodiscard]] std::size_t payloadBytes() const noexcept {
        return hash_arena.capacity() + entries.capacity() * sizeof(Entry) +
               row_indices.capacity() * sizeof(std::uint32_t);
    }
};

struct SimeonPqIndexState {
    simeon::ProductQuantizer pq;
    std::vector<std::size_t> rowids;
    std::vector<std::uint64_t> tie_break_keys;
    /// Compact CSR-like document-hash -> row-index lookup (3 contiguous allocations instead of
    /// 3*N heap allocations for unordered_map<string, vector<size_t>>).
    FlatDocumentIndex document_index;
    /// Dense per-row document IDs aligned with `rowids`, rebuilt alongside `document_index`
    /// so global document-deduped PQ selection runs in L1 cache without hash lookups.
    std::vector<std::uint32_t> doc_id_by_row;
    std::size_t num_unique_docs = 0;
    std::vector<std::uint8_t> codes;
    std::size_t rerank_factor = 2;
    std::size_t document_index_payload_bytes = 0;
    std::uint64_t source_generation = 0;
    /// Update/delete counter at the time the codes were last known complete. If it has not
    /// moved, every row in the live table that is missing here was appended later and can be
    /// encoded with the existing codebook.
    std::uint64_t source_structural_generation = 0;
    /// Rows present when the codebook was trained; bounds incremental growth.
    std::size_t trained_vector_count = 0;
    sqlite3_int64 persisted_total_changes = -1;
    sqlite3_int64 persisted_data_version = -1;
    bool exact_fallback = false;
    bool persisted_snapshot = false;

    explicit SimeonPqIndexState(simeon::PQConfig cfg) : pq(cfg) {}

    void updateDocumentIndexPayloadBytes() {
        document_index_payload_bytes = document_index.payloadBytes();
        doc_id_by_row.assign(rowids.size(), std::numeric_limits<std::uint32_t>::max());
        for (std::uint32_t docId = 0; docId < document_index.entries.size(); ++docId) {
            for (const std::uint32_t idx : document_index.rowsForEntry(docId)) {
                if (idx < doc_id_by_row.size()) {
                    doc_id_by_row[idx] = docId;
                }
            }
        }
        num_unique_docs = document_index.entries.size();
    }
};

namespace {

enum class ExactRowSelection {
    TopK,
    AllMatching,
};

enum class SimeonResultSelection {
    VectorTopK,
    DocumentTopK,
};

std::vector<VectorRecord> retainBestRecordPerDocument(std::vector<VectorRecord> records,
                                                      std::size_t limit) {
    std::unordered_map<std::string, VectorRecord> bestByDocument;
    bestByDocument.reserve(records.size());
    for (auto& record : records) {
        if (record.document_hash.empty()) {
            continue;
        }

        const auto found = bestByDocument.find(record.document_hash);
        if (found == bestByDocument.end()) {
            bestByDocument.emplace(record.document_hash, std::move(record));
            continue;
        }
        if (record.relevance_score > found->second.relevance_score ||
            (record.relevance_score == found->second.relevance_score &&
             record.chunk_id < found->second.chunk_id)) {
            found->second = std::move(record);
        }
    }

    records.clear();
    records.reserve(bestByDocument.size());
    for (auto& [_, record] : bestByDocument) {
        records.push_back(std::move(record));
    }
    std::ranges::sort(records, [](const auto& lhs, const auto& rhs) {
        if (lhs.relevance_score != rhs.relevance_score) {
            return lhs.relevance_score > rhs.relevance_score;
        }
        if (lhs.document_hash != rhs.document_hash) {
            return lhs.document_hash < rhs.document_hash;
        }
        return lhs.chunk_id < rhs.chunk_id;
    });
    if (records.size() > limit) {
        records.resize(limit);
    }
    return records;
}

std::uint64_t stableEmbeddingSampleKey(std::span<const float> embedding) noexcept {
    std::uint64_t hash = 1469598103934665603ULL;
    for (const float value : embedding) {
        std::uint32_t bits = 0;
        static_assert(sizeof(bits) == sizeof(value));
        std::memcpy(&bits, &value, sizeof(bits));
        for (std::size_t byte = 0; byte < sizeof(bits); ++byte) {
            hash ^= static_cast<std::uint8_t>((bits >> (byte * 8U)) & 0xFFU);
            hash *= 1099511628211ULL;
        }
    }
    return hash;
}

std::uint64_t stableStringKey(std::string_view value) noexcept {
    std::uint64_t hash = 1469598103934665603ULL;
    for (const unsigned char byte : value) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }
    return hash;
}

void trace_vector_db_lifetime(const char* event, const void* self, std::string_view path,
                              sqlite3* db, int rc = SQLITE_OK, int liveStatements = -1) {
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

// Helper to safely get string from sqlite column (avoids GNU ?: extension)
inline std::string safeColumnText(sqlite3_stmt* stmt, int col) {
    const char* text = reinterpret_cast<const char*>(sqlite3_column_text(stmt, col));
    return text ? text : "";
}

// Zero-norm vectors cannot participate in cosine similarity and become dead-ends
// in approximate search indices.
inline bool isZeroNormEmbedding(const std::vector<float>& embedding) {
    constexpr double kZeroNormThreshold = 1e-10;
    double norm_sq = 0.0;
    for (float val : embedding) {
        norm_sq += static_cast<double>(val) * static_cast<double>(val);
    }
    return norm_sq < kZeroNormThreshold;
}

inline bool normalizeEmbeddingInPlace(std::vector<float>& embedding) {
    double norm_sq = 0.0;
    for (float val : embedding) {
        if (!std::isfinite(val)) {
            return false;
        }
        norm_sq += static_cast<double>(val) * static_cast<double>(val);
    }
    if (!std::isfinite(norm_sq) || norm_sq <= 1e-20) {
        return false;
    }
    const double inv_norm_d = 1.0 / std::sqrt(norm_sq);
    if (!std::isfinite(inv_norm_d) || inv_norm_d <= 0.0) {
        return false;
    }
    const float inv_norm = static_cast<float>(inv_norm_d);
    if (!std::isfinite(inv_norm) || inv_norm <= 0.0f) {
        return false;
    }
    for (float& val : embedding) {
        val *= inv_norm;
    }
    return true;
}

inline bool isUnitNormEmbedding(const std::vector<float>& embedding) {
    constexpr double kUnitNormTolerance = 1e-4;
    double norm_sq = 0.0;
    for (float val : embedding) {
        norm_sq += static_cast<double>(val) * static_cast<double>(val);
    }
    return std::abs(norm_sq - 1.0) < kUnitNormTolerance;
}

inline bool isFiniteEmbedding(const std::vector<float>& embedding) {
    for (float val : embedding) {
        if (!std::isfinite(val)) {
            return false;
        }
    }
    return true;
}

inline bool updateOnDuplicateEnabled() {
    return true; // default: update on duplicate for accuracy
}

// ============================================================================
// Libsql-aware database helpers
// ============================================================================

// Begin transaction with retry logic and backend-appropriate semantics
inline bool beginTransactionWithRetry(sqlite3* db) {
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
inline bool execWithRetry(sqlite3* db, const char* sql) {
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
inline int stepWithRetry(sqlite3_stmt* stmt) {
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

// RAII guard to ensure prepared statements are reset after use.
// Un-reset statements can hold shared WAL read locks, preventing checkpoints.
struct StmtResetGuard {
    sqlite3_stmt* stmt;
    explicit StmtResetGuard(sqlite3_stmt* s) : stmt(s) {}
    ~StmtResetGuard() {
        if (stmt) {
            sqlite3_reset(stmt);
            sqlite3_clear_bindings(stmt);
        }
    }
    StmtResetGuard(const StmtResetGuard&) = delete;
    StmtResetGuard& operator=(const StmtResetGuard&) = delete;
};

struct StmtFinalizeGuard {
    sqlite3_stmt* stmt;
    explicit StmtFinalizeGuard(sqlite3_stmt* s) : stmt(s) {}
    ~StmtFinalizeGuard() {
        if (stmt)
            sqlite3_finalize(stmt);
    }
    StmtFinalizeGuard(const StmtFinalizeGuard&) = delete;
    StmtFinalizeGuard& operator=(const StmtFinalizeGuard&) = delete;
};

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

constexpr std::size_t kRerankBatchSize = 64;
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

} // namespace

// ============================================================================
// Implementation class
// ============================================================================

class SqliteVecBackend::Impl {
public:
    explicit Impl(const Config& config) : config_(config) {}

    ~Impl() { close(); }

    /// Get raw SQLite handle (for migration/testing only)
    sqlite3* dbHandle() const { return db_; }

    bool usesVec0SearchEngine() const {
        return config_.search_engine == VectorSearchEngine::Vec0L2;
    }

    bool usesSimeonPqSearchEngine() const {
        return config_.search_engine == VectorSearchEngine::SimeonPqAdc;
    }

    bool usesExactSearchEngine() const {
        return config_.search_engine == VectorSearchEngine::ExactScan;
    }

    std::uint32_t normalizedSimeonPqSubquantizers(size_t dim) const {
        YAMS_PRECONDITION(config_.simeon_pq_subquantizers <=
                              static_cast<size_t>(std::numeric_limits<std::uint32_t>::max()),
                          "simeon_pq_subquantizers must fit in uint32_t");
        const std::uint32_t requested =
            static_cast<std::uint32_t>(std::max<size_t>(1, config_.simeon_pq_subquantizers));
        if (dim == 0) {
            return requested;
        }
        if (dim % requested == 0) {
            return requested;
        }
        for (std::uint32_t candidate = requested; candidate > 1; --candidate) {
            if (dim % candidate == 0) {
                return candidate;
            }
        }
        return 1;
    }

    std::string vec0TableName(size_t dim) const {
        return "vectors_" + std::to_string(dim) + "_vec0";
    }

    void markVec0DimDirtyUnlocked(size_t dim) {
        if (dim == 0) {
            return;
        }
        vec0_dirty_dims_.insert(dim);
        vec0_ready_dims_.erase(dim);
    }

    void markVec0DimsDirtyUnlocked(const std::unordered_set<size_t>& dims) {
        for (size_t dim : dims) {
            markVec0DimDirtyUnlocked(dim);
        }
    }

    void markSimeonPqDimDirtyUnlocked(size_t dim) {
        if (dim == 0) {
            return;
        }
        simeon_pq_dirty_dims_.insert(dim);
        simeon_pq_ready_dims_.erase(dim);
    }

    void markSimeonPqDimsDirtyUnlocked(const std::unordered_set<size_t>& dims) {
        for (size_t dim : dims) {
            markSimeonPqDimDirtyUnlocked(dim);
        }
    }

    std::optional<sqlite3_int64> sqliteDataVersionUnlocked() const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, "PRAGMA data_version", -1, &stmt, nullptr) != SQLITE_OK) {
            return std::nullopt;
        }
        StmtFinalizeGuard finalize(stmt);
        if (sqlite3_step(stmt) != SQLITE_ROW) {
            return std::nullopt;
        }
        return sqlite3_column_int64(stmt, 0);
    }

    bool stampPersistedBackingStoreUnlocked(SimeonPqIndexState& state) const {
        const auto dataVersion = sqliteDataVersionUnlocked();
        if (!dataVersion) {
            state.persisted_total_changes = -1;
            state.persisted_data_version = -1;
            return false;
        }
        state.persisted_total_changes = sqlite3_total_changes64(db_);
        state.persisted_data_version = *dataVersion;
        return true;
    }

    bool persistedBackingStoreUnchangedUnlocked(const SimeonPqIndexState& state) const {
        if (state.persisted_total_changes < 0 || state.persisted_data_version < 0 ||
            sqlite3_total_changes64(db_) != state.persisted_total_changes) {
            return false;
        }
        const auto dataVersion = sqliteDataVersionUnlocked();
        return dataVersion && *dataVersion == state.persisted_data_version;
    }

    bool hasCurrentSimeonPqStateUnlocked(size_t dim) {
        const auto it = simeon_pq_indices_.find(dim);
        if (it == simeon_pq_indices_.end() || !it->second) {
            return false;
        }
        if (it->second->exact_fallback) {
            return true;
        }
        std::uint64_t currentGeneration = 0;
        return detail::loadVectorIndexGeneration(db_, currentGeneration) &&
               currentGeneration == it->second->source_generation;
    }

    bool hasReadyCurrentSimeonPqStateUnlocked(size_t dim) {
        return simeon_pq_ready_dims_.contains(dim) && !simeon_pq_dirty_dims_.contains(dim) &&
               hasCurrentSimeonPqStateUnlocked(dim);
    }

    SqliteVecBackend::SimeonPqIndexStats simeonPqIndexStats() const {
        std::shared_lock lock(mutex_);
        return simeon_pq_stats_;
    }

    Result<void> initialize(const std::string& db_path) {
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
        constexpr int kOpenFlags =
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;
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
            const std::string walPragma = "PRAGMA wal_autocheckpoint=" +
                                          std::to_string(*config_.sqlite_wal_autocheckpoint_pages);
            sqlite3_exec(db_, walPragma.c_str(), nullptr, nullptr, nullptr);
        }
        if (config_.sqlite_journal_size_limit_bytes.has_value() &&
            *config_.sqlite_journal_size_limit_bytes >= 0) {
            const std::string journalPragma =
                "PRAGMA journal_size_limit=" +
                std::to_string(*config_.sqlite_journal_size_limit_bytes);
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
        trace_vector_db_lifetime("open", this, db_path_, db_, SQLITE_OK,
                                 count_live_statements(db_));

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
                    auto persistenceSchema = ensurePersistenceSchema();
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

    void close() {
        std::unique_lock lock(mutex_);
        trace_vector_db_lifetime("close.begin", this, db_path_, db_, SQLITE_OK,
                                 count_live_statements(db_));

        if (db_ && in_transaction_) {
            (void)execWithRetry(db_, "ROLLBACK");
            in_transaction_ = false;
            transaction_owner_ = {};
        }

        // Finalize prepared statements
        finalizeStatements();

        if (db_) {
            sqlite3* db = db_;
            const int liveStatementsBeforeClose = count_live_statements(db);
            int rc = sqlite3_close_v2(db);
            if (rc != SQLITE_OK) {
                spdlog::warn("[VectorDB] close_v2 deferred/failed for '{}': {}", db_path_,
                             sqlite3_errstr(rc));
            }
            trace_vector_db_lifetime("close.sqlite", this, db_path_, db, rc,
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
        trace_vector_db_lifetime("close.end", this, db_path_, db_);
    }

    bool isInitialized() const noexcept {
        // Lock-free: readiness flag is published with release after init, read with
        // acquire. Prevents status/health paths from blocking on the long-held
        // unique_lock acquired by buildIndex/rebuild paths.
        return initialized_.load(std::memory_order_acquire);
    }

    Result<void> createTables(size_t embedding_dim) {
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

        if (auto er = ensurePersistenceSchema(); !er) {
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
    Result<void> ensurePersistenceSchema() {
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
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
                             std::string("Failed to inspect simeon_pq_meta: ") +
                                 sqlite3_errmsg(db_)};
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
                             std::string("Failed to migrate simeon_pq_meta column ") + column +
                                 ": " + error};
            }
            return Result<void>{};
        };
        if (auto result = ensureColumn(
                "train_limit",
                "ALTER TABLE simeon_pq_meta ADD COLUMN train_limit INTEGER NOT NULL DEFAULT 0");
            !result) {
            return result;
        }
        if (auto result = ensureColumn(
                "source_generation",
                "ALTER TABLE simeon_pq_meta ADD COLUMN source_generation INTEGER NOT NULL "
                "DEFAULT -1");
            !result) {
            return result;
        }
        rc = sqlite3_exec(db_, kCreateSimeonPqCodes, nullptr, nullptr, &err_msg);
        if (rc != SQLITE_OK) {
            std::string err = err_msg ? err_msg : "Unknown error";
            sqlite3_free(err_msg);
            return Error{ErrorCode::DatabaseError,
                         "Failed to ensure simeon_pq_codes table: " + err};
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
            return Error{ErrorCode::DatabaseError,
                         "Failed to " + std::string(action) + ": " + detail};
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
                if (name != nullptr && std::string_view(reinterpret_cast<const char*>(name)) ==
                                           "structural_generation") {
                    hasStructural = true;
                    break;
                }
            }
            sqlite3_finalize(stmt);
            if (!hasStructural) {
                if (auto column = executeGenerationSchemaStep(
                        kAddVectorIndexStructuralGeneration,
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

    bool tablesExist() const {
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

    Result<void> insertVector(const VectorRecord& record) {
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

    Result<void> insertVectorsBatch(const std::vector<VectorRecord>& records) {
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

        // Begin transaction with libsql-aware retry logic
        if (!beginTransactionWithRetry(db_)) {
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
                if (!updateOnDuplicateEnabled()) {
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

                if (stmt_delete_by_chunk_id_) {
                    sqlite3_reset(stmt_delete_by_chunk_id_);
                    StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
                    sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, record.chunk_id.c_str(), -1,
                                      SQLITE_TRANSIENT);
                    if (const int rc = stepWithRetry(stmt_delete_by_chunk_id_); rc != SQLITE_DONE) {
                        (void)execWithRetry(db_, "ROLLBACK");
                        return Error{ErrorCode::DatabaseError,
                                     "Failed to replace existing vector in batch: " +
                                         std::string(sqlite3_errmsg(db_))};
                    }
                }

                auto rowid_result = insertVectorUnlocked(record);
                if (!rowid_result) {
                    execWithRetry(db_, "ROLLBACK");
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
                execWithRetry(db_, "ROLLBACK");
                return rowid_result.error();
            }
            rowids[idx] = rowid_result.value();
            size_t new_dim =
                !record.embedding.empty() ? record.embedding.size() : record.embedding_dim;
            if (new_dim > 0) {
                vec0_affected_dims.insert(new_dim);
            }
            ++inserted_count;
        }

        // Commit transaction with retry
        if (!execWithRetry(db_, "COMMIT")) {
            const std::string commitError = sqlite3_errmsg(db_);
            const bool rolledBack = execWithRetry(db_, "ROLLBACK");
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

    Result<void> updateVector(const std::string& chunk_id, const VectorRecord& record) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (auto owner = requireTransactionOwnerUnlocked("update vector"); !owner) {
            return owner;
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

        if (!execWithRetry(db_, "SAVEPOINT yams_update_vector")) {
            return Error{ErrorCode::DatabaseError, "Failed to begin atomic vector replacement: " +
                                                       std::string(sqlite3_errmsg(db_))};
        }
        const auto rollbackReplacement = [&] {
            (void)execWithRetry(db_, "ROLLBACK TO yams_update_vector");
            (void)execWithRetry(db_, "RELEASE yams_update_vector");
        };

        // Delete old record inside the savepoint.
        if (stmt_delete_by_chunk_id_) {
            sqlite3_reset(stmt_delete_by_chunk_id_);
            StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
            sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, chunk_id.c_str(), -1, SQLITE_TRANSIENT);
            if (const int rc = stepWithRetry(stmt_delete_by_chunk_id_); rc != SQLITE_DONE) {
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
        if (!execWithRetry(db_, "RELEASE yams_update_vector")) {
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

    Result<void> deleteVector(const std::string& chunk_id) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (auto owner = requireTransactionOwnerUnlocked("delete vector"); !owner) {
            return owner;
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
        if (stmt_delete_by_chunk_id_) {
            sqlite3_reset(stmt_delete_by_chunk_id_);
            StmtResetGuard deleteGuard(stmt_delete_by_chunk_id_);
            sqlite3_bind_text(stmt_delete_by_chunk_id_, 1, chunk_id.c_str(), -1, SQLITE_TRANSIENT);
            if (const int rc = stepWithRetry(stmt_delete_by_chunk_id_); rc != SQLITE_DONE) {
                return Error{ErrorCode::DatabaseError,
                             "Failed to delete vector: " + std::string(sqlite3_errmsg(db_))};
            }
        }

        if (dim) {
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

    Result<void> deleteVectorsByDocument(const std::string& document_hash) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (auto owner = requireTransactionOwnerUnlocked("delete document vectors"); !owner) {
            return owner;
        }

        // Get all rowids and their dimensions for this document
        // We need to query rowid and embedding_dim together
        std::vector<std::pair<int64_t, size_t>> rowid_dims; // (rowid, dimension)
        const char* query_sql = "SELECT rowid, embedding_dim FROM vectors WHERE document_hash = ?";
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, query_sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare document-vector deletion: " +
                                                       std::string(sqlite3_errmsg(db_))};
        }
        sqlite3_bind_text(stmt, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
        int queryRc = SQLITE_OK;
        while ((queryRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            int64_t rowid = sqlite3_column_int64(stmt, 0);
            int64_t dim = sqlite3_column_int64(stmt, 1);
            if (dim > 0) {
                rowid_dims.emplace_back(rowid, static_cast<size_t>(dim));
            }
        }
        sqlite3_finalize(stmt);
        if (queryRc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to read document vectors before deletion: " +
                             std::string(sqlite3_errmsg(db_))};
        }

        // Delete from SQLite
        if (stmt_delete_by_doc_) {
            sqlite3_reset(stmt_delete_by_doc_);
            StmtResetGuard deleteGuard(stmt_delete_by_doc_);
            sqlite3_bind_text(stmt_delete_by_doc_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
            if (const int rc = stepWithRetry(stmt_delete_by_doc_); rc != SQLITE_DONE) {
                return Error{ErrorCode::DatabaseError, "Failed to delete document vectors: " +
                                                           std::string(sqlite3_errmsg(db_))};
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

    Result<std::vector<VectorRecord>>
    searchSimilar(const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
                  const std::optional<std::string>& document_hash,
                  const std::unordered_set<std::string>& candidate_hashes,
                  const std::map<std::string, std::string>& metadata_filters,
                  VectorSearchDiagnostics* diagnostics = nullptr,
                  SimeonResultSelection resultSelection = SimeonResultSelection::VectorTopK) {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (resultSelection == SimeonResultSelection::DocumentTopK && !usesSimeonPqSearchEngine()) {
            return Error{ErrorCode::NotSupported,
                         "Document-level candidate selection requires the Simeon PQ engine"};
        }

        if (usesExactSearchEngine()) {
            return bruteForceSearchUnlocked(query_embedding, k, similarity_threshold, document_hash,
                                            candidate_hashes, metadata_filters, diagnostics);
        }

        if (usesVec0SearchEngine()) {
            const size_t query_dim = query_embedding.size();

            if (document_hash || !metadata_filters.empty()) {
                spdlog::debug("[vec0] filtered search falling back to exact cosine scan");
                return bruteForceSearchUnlocked(query_embedding, k, similarity_threshold,
                                                document_hash, candidate_hashes, metadata_filters,
                                                diagnostics);
            }

            for (int attempt = 0; attempt < 2; ++attempt) {
                if (!vec0_ready_dims_.contains(query_dim) || vec0_dirty_dims_.contains(query_dim)) {
                    lock.unlock();
                    std::unique_lock write_lock(mutex_);
                    auto ready = ensureVec0ReadyUnlocked(query_dim);
                    write_lock.unlock();
                    lock.lock();
                    if (!ready) {
                        return ready.error();
                    }
                }
                if (vec0_ready_dims_.contains(query_dim)) {
                    break;
                }
                const auto countIt = query_dim_counts_.find(query_dim);
                if (countIt == query_dim_counts_.end() || countIt->second == 0) {
                    return std::vector<VectorRecord>{};
                }
            }
            if (!vec0_ready_dims_.contains(query_dim)) {
                return std::vector<VectorRecord>{};
            }

            std::vector<int64_t> candidateRowids;
            if (!candidate_hashes.empty()) {
                const auto lookupStart = std::chrono::steady_clock::now();
                auto rowids = lookupCandidateRowidsUnlocked(query_dim, candidate_hashes);
                if (diagnostics != nullptr) {
                    ++diagnostics->candidateLookupCount;
                    diagnostics->candidateLookupNanoseconds += static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - lookupStart)
                            .count());
                }
                if (!rowids) {
                    return rowids.error();
                }
                candidateRowids = std::move(rowids.value());
            }

            auto result = vec0SearchUnlocked(query_embedding, k, similarity_threshold,
                                             candidate_hashes.empty() ? nullptr : &candidateRowids);
            if (diagnostics && result) {
                diagnostics->usedAnn = true;
                diagnostics->annCandidateBudget = config_.vec0_phss_enabled
                                                      ? std::max(k, config_.vec0_phss_candidates)
                                                      : query_dim_counts_[query_dim];
                diagnostics->returnedRows = result.value().size();
            }
            return result;
        }

        if (usesSimeonPqSearchEngine()) {
            const size_t query_dim = query_embedding.size();
            const auto exactFallback = [&]() -> Result<std::vector<VectorRecord>> {
                const bool selectDocuments = resultSelection == SimeonResultSelection::DocumentTopK;
                auto result = bruteForceSearchUnlocked(
                    query_embedding, selectDocuments ? 0 : k, similarity_threshold, document_hash,
                    candidate_hashes, metadata_filters, diagnostics,
                    selectDocuments ? ExactRowSelection::AllMatching : ExactRowSelection::TopK);
                if (!result || !selectDocuments) {
                    return result;
                }
                return retainBestRecordPerDocument(std::move(result.value()), k);
            };

            if (document_hash || !metadata_filters.empty()) {
                spdlog::debug("[SPQ] filtered search falling back to exact cosine scan");
                return exactFallback();
            }

            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                lock.unlock();
                std::unique_lock write_lock(mutex_);
                auto ready = ensureSimeonPqReadyUnlocked(query_dim);
                write_lock.unlock();
                lock.lock();
                if (!ready) {
                    return ready.error();
                }
            }

            // A second backend can commit after the first readiness check. Never serve a stale
            // compressed snapshot; instrumentation profiles that suppress rebuilding retain an
            // authoritative exact-search fallback.
            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                return exactFallback();
            }

            auto result =
                simeonPqSearchUnlocked(query_embedding, k, similarity_threshold,
                                       candidate_hashes.empty() ? nullptr : &candidate_hashes,
                                       diagnostics, resultSelection);
            if (!result) {
                return result.error();
            }
            // The generation may change after readiness validation while ADC candidates are
            // being materialized from the live vectors table. Validate again at the return
            // boundary so a search can be linearized before a concurrent commit, or discard the
            // mixed snapshot and recompute from the authoritative table.
            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                return exactFallback();
            }
            return result;
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    Result<std::vector<VectorRecord>>
    searchDocumentCandidates(const std::vector<float>& query_embedding, size_t k,
                             float similarity_threshold,
                             const std::unordered_set<std::string>& candidate_hashes,
                             VectorSearchDiagnostics* diagnostics) {
        if (candidate_hashes.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Document candidate search requires candidate hashes"};
        }
        return searchSimilar(query_embedding, k, similarity_threshold, std::nullopt,
                             candidate_hashes, {}, diagnostics,
                             SimeonResultSelection::DocumentTopK);
    }

    Result<std::vector<VectorRecord>>
    searchExactCandidates(const std::vector<float>& query_embedding, size_t k,
                          float similarity_threshold,
                          const std::unordered_set<std::string>& candidate_hashes,
                          VectorSearchDiagnostics* diagnostics) {
        std::shared_lock lock(mutex_);
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (candidate_hashes.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Exact candidate search requires candidate hashes"};
        }
        return bruteForceSearchUnlocked(query_embedding, k, similarity_threshold, std::nullopt,
                                        candidate_hashes, {}, diagnostics);
    }

    Result<std::vector<VectorRecord>>
    searchAllExactCandidateRows(const std::vector<float>& query_embedding,
                                float similarity_threshold,
                                const std::unordered_set<std::string>& candidate_hashes,
                                VectorSearchDiagnostics* diagnostics) {
        std::shared_lock lock(mutex_);
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (candidate_hashes.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Exact candidate search requires candidate hashes"};
        }
        return bruteForceSearchUnlocked(query_embedding, 0, similarity_threshold, std::nullopt,
                                        candidate_hashes, {}, diagnostics,
                                        ExactRowSelection::AllMatching);
    }

    Result<std::vector<std::vector<VectorRecord>>>
    searchSimilarBatch(const std::vector<std::vector<float>>& query_embeddings, size_t k,
                       float similarity_threshold, size_t num_threads) {
        if (query_embeddings.empty()) {
            return std::vector<std::vector<VectorRecord>>{};
        }

        // Ensure all queries have the same dimension
        size_t query_dim = query_embeddings[0].size();
        for (const auto& q : query_embeddings) {
            if (q.size() != query_dim) {
                return Error{ErrorCode::InvalidArgument,
                             "All query embeddings must have the same dimension"};
            }
        }
        (void)num_threads;

        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (usesExactSearchEngine()) {
            std::vector<std::vector<VectorRecord>> results;
            results.reserve(query_embeddings.size());
            for (const auto& query_embedding : query_embeddings) {
                auto result = bruteForceSearchUnlocked(query_embedding, k, similarity_threshold,
                                                       std::nullopt, {}, {});
                if (!result) {
                    return result.error();
                }
                results.push_back(std::move(result.value()));
            }
            return results;
        }

        if (usesVec0SearchEngine()) {
            for (int attempt = 0; attempt < 2; ++attempt) {
                if (!vec0_ready_dims_.contains(query_dim) || vec0_dirty_dims_.contains(query_dim)) {
                    lock.unlock();
                    std::unique_lock write_lock(mutex_);
                    auto ready = ensureVec0ReadyUnlocked(query_dim);
                    write_lock.unlock();
                    lock.lock();
                    if (!ready) {
                        return ready.error();
                    }
                }
                if (vec0_ready_dims_.contains(query_dim)) {
                    break;
                }
                const auto countIt = query_dim_counts_.find(query_dim);
                if (countIt == query_dim_counts_.end() || countIt->second == 0) {
                    break;
                }
            }

            std::vector<std::vector<VectorRecord>> results;
            results.reserve(query_embeddings.size());
            if (!vec0_ready_dims_.contains(query_dim)) {
                results.resize(query_embeddings.size());
                return results;
            }
            for (const auto& query_embedding : query_embeddings) {
                auto result = vec0SearchUnlocked(query_embedding, k, similarity_threshold);
                if (!result) {
                    return result.error();
                }
                results.push_back(std::move(result.value()));
            }
            return results;
        }

        if (usesSimeonPqSearchEngine()) {
            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                lock.unlock();
                std::unique_lock write_lock(mutex_);
                auto ready = ensureSimeonPqReadyUnlocked(query_dim);
                write_lock.unlock();
                lock.lock();
                if (!ready) {
                    return ready.error();
                }
            }

            std::vector<std::vector<VectorRecord>> results;
            results.reserve(query_embeddings.size());
            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                for (const auto& query_embedding : query_embeddings) {
                    auto result = bruteForceSearchUnlocked(query_embedding, k, similarity_threshold,
                                                           std::nullopt, {}, {});
                    if (!result) {
                        return result.error();
                    }
                    results.push_back(std::move(result.value()));
                }
                return results;
            }
            for (const auto& query_embedding : query_embeddings) {
                auto result = simeonPqSearchUnlocked(query_embedding, k, similarity_threshold);
                if (!result) {
                    return result.error();
                }
                results.push_back(std::move(result.value()));
            }
            // Keep compressed results within one PQ vector-index generation. A concurrent vector
            // commit during any query invalidates every PQ result in the batch, so discard them and
            // rerun each query coherently against the authoritative table. This does not promise a
            // database-wide snapshot spanning all exact fallback queries.
            if (!hasReadyCurrentSimeonPqStateUnlocked(query_dim)) {
                results.clear();
                for (const auto& query_embedding : query_embeddings) {
                    auto result = bruteForceSearchUnlocked(query_embedding, k, similarity_threshold,
                                                           std::nullopt, {}, {});
                    if (!result) {
                        return result.error();
                    }
                    results.push_back(std::move(result.value()));
                }
            }
            return results;
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    Result<std::optional<VectorRecord>> getVector(const std::string& chunk_id) {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        return getVectorByChunkIdUnlocked(chunk_id);
    }

    Result<std::map<std::string, VectorRecord>>
    getVectorsBatch(const std::vector<std::string>& chunk_ids) {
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

    Result<std::vector<VectorRecord>> getVectorsByDocument(const std::string& document_hash) {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        std::vector<VectorRecord> results;

        if (stmt_select_by_doc_) {
            std::lock_guard stmt_lock(stmt_mutex_);
            sqlite3_reset(stmt_select_by_doc_);
            StmtResetGuard guard(stmt_select_by_doc_);
            sqlite3_bind_text(stmt_select_by_doc_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);

            while (sqlite3_step(stmt_select_by_doc_) == SQLITE_ROW) {
                results.push_back(recordFromStatement(stmt_select_by_doc_));
            }
        }

        return results;
    }

    Result<std::vector<VectorRecord>> getVectorsPage(std::string_view afterDocumentHash,
                                                     std::string_view afterChunkId,
                                                     std::size_t limit) {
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
        sqlite3_bind_text(stmt, 1, afterDocumentHash.data(),
                          static_cast<int>(afterDocumentHash.size()), SQLITE_TRANSIENT);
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

    Result<std::unordered_map<std::string, VectorRecord>> getDocumentLevelVectorsAll() {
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

    Result<size_t> forEachDocumentLevelVector(const std::function<bool(VectorRecord&&)>& visitor) {
        if (!visitor) {
            return Error{ErrorCode::InvalidArgument, "forEachDocumentLevelVector visitor is empty"};
        }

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

        std::lock_guard stmt_lock(stmt_mutex_);
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, kSelectAllDocLevel, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"prepare forEachDocumentLevelVector: "} + sqlite3_errmsg(db_)};
        }

        sqlite3_bind_int(stmt, 1, static_cast<int>(EmbeddingLevel::DOCUMENT));

        size_t delivered = 0;
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            auto record = recordFromStatement(stmt);
            if (record.document_hash.empty()) {
                continue;
            }
            ++delivered;
            if (!visitor(std::move(record))) {
                break;
            }
        }

        lock.unlock();
        sqlite3_finalize(stmt);
        return delivered;
    }

    Result<bool> hasEmbedding(const std::string& document_hash) {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        // Lazily prepare statements if not yet done (e.g., when opening existing DB)
        if (!stmt_has_embedding_) {
            lock.unlock();
            std::unique_lock write_lock(mutex_);
            if (!stmt_has_embedding_) {
                prepareStatements();
            }
            write_lock.unlock();
            lock.lock();
        }

        if (stmt_has_embedding_) {
            std::lock_guard stmt_lock(stmt_mutex_);
            sqlite3_reset(stmt_has_embedding_);
            StmtResetGuard guard(stmt_has_embedding_);
            sqlite3_bind_text(stmt_has_embedding_, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);

            return sqlite3_step(stmt_has_embedding_) == SQLITE_ROW;
        }

        return false;
    }

    Result<std::unordered_set<std::string>> getEmbeddedDocumentHashes() {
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

    Result<std::vector<std::string>> getStaleEmbeddings(const std::string& modelId,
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
        StmtFinalizeGuard finalize(stmt);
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

    Result<std::vector<VectorRecord>> getEmbeddingsByVersion(const std::string& modelVersion,
                                                             size_t limit) {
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
        StmtFinalizeGuard finalize(stmt);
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
                         std::string{"Failed to read embeddings by version: "} +
                             sqlite3_errmsg(db_)};
        }
        return records;
    }

    Result<void> markAsStale(const std::string& chunkId) {
        std::unique_lock lock(mutex_);
        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        sqlite3_stmt* existsStmt = nullptr;
        static constexpr const char* kExistsSql =
            "SELECT 1 FROM vectors WHERE chunk_id = ? LIMIT 1";
        if (sqlite3_prepare_v2(db_, kExistsSql, -1, &existsStmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to prepare stale existence query: "} +
                             sqlite3_errmsg(db_)};
        }
        {
            StmtFinalizeGuard finalize(existsStmt);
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
        static constexpr const char* kUpdateSql =
            "UPDATE vectors SET is_stale = 1 WHERE chunk_id = ?";
        if (sqlite3_prepare_v2(db_, kUpdateSql, -1, &updateStmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to prepare stale update statement: "} +
                             sqlite3_errmsg(db_)};
        }
        StmtFinalizeGuard finalize(updateStmt);
        sqlite3_bind_text(updateStmt, 1, chunkId.c_str(), -1, SQLITE_TRANSIENT);
        if (const int rc = stepWithRetry(updateStmt); rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to mark vector as stale: "} + sqlite3_errmsg(db_)};
        }
        return {};
    }

    Result<size_t> getVectorCount() {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        std::lock_guard stmt_lock(stmt_mutex_);
        if (stmt_count_) {
            sqlite3_reset(stmt_count_);
            StmtResetGuard guard(stmt_count_);
            if (sqlite3_step(stmt_count_) == SQLITE_ROW) {
                return static_cast<size_t>(sqlite3_column_int64(stmt_count_, 0));
            }
        }

        return size_t{0};
    }

    Result<VectorDatabaseStats> getStats() {
        std::shared_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        VectorDatabaseStats stats;
        std::lock_guard stmt_lock(stmt_mutex_);

        // Get vector count
        if (stmt_count_) {
            sqlite3_reset(stmt_count_);
            StmtResetGuard countGuard(stmt_count_);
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

    Result<void> buildIndex() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (config_.suppress_search_index_builds) {
            spdlog::warn("[VectorIndex] buildIndex suppressed by memory instrumentation profile");
            return Result<void>{};
        }

        const auto start = std::chrono::steady_clock::now();
        if (usesExactSearchEngine()) {
            return Result<void>{};
        }
        if (usesVec0SearchEngine()) {
            auto result = rebuildVec0IndicesUnlocked();
            if (!result) {
                return result;
            }
            const auto durMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - start)
                                   .count();
            spdlog::info("[vec0] buildIndex completed in {} ms", durMs);
            return Result<void>{};
        }
        if (usesSimeonPqSearchEngine()) {
            auto result = rebuildSimeonPqIndicesUnlocked();
            if (!result) {
                return result;
            }
            const auto durMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - start)
                                   .count();
            spdlog::info("[SPQ] buildIndex completed in {} ms", durMs);
            return Result<void>{};
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    Result<void> prepareSearchIndex() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }
        if (config_.suppress_search_index_builds) {
            spdlog::warn(
                "[VectorIndex] prepareSearchIndex suppressed by memory instrumentation profile");
            return Result<void>{};
        }

        if (usesExactSearchEngine()) {
            return Result<void>{};
        }

        if (usesVec0SearchEngine()) {
            auto rebuild = rebuildVec0IndicesUnlocked();
            if (!rebuild) {
                return rebuild;
            }
            return warmVec0IndicesUnlocked();
        }
        if (usesSimeonPqSearchEngine()) {
            auto dimsResult = queryVectorDimsUnlocked();
            if (!dimsResult) {
                return dimsResult.error();
            }
            auto dims = std::move(dimsResult.value());
            if (dims.empty()) {
                return Result<void>{};
            }
            for (size_t dim : dims) {
                if (hasReadyCurrentSimeonPqStateUnlocked(dim)) {
                    continue;
                }
                if (simeon_pq_indices_.contains(dim) && !hasCurrentSimeonPqStateUnlocked(dim)) {
                    markSimeonPqDimDirtyUnlocked(dim);
                }
                const auto rebuildAndPersist = [&]() -> Result<void> {
                    auto rebuild = rebuildSimeonPqDimUnlocked(dim);
                    if (!rebuild) {
                        return Error{ErrorCode::InvalidState,
                                     std::string("Simeon PQ index for dim ") + std::to_string(dim) +
                                         " build failed: " + rebuild.error().message};
                    }
                    auto persisted = saveSimeonPqDimUnlocked(dim);
                    if (!persisted) {
                        return Error{
                            persisted.error().code,
                            std::string("Simeon PQ index for dim ") + std::to_string(dim) +
                                " rebuilt but persistence failed: " + persisted.error().message};
                    }
                    return Result<void>{};
                };
                // Dirty means the live vectors have changed since the in-memory or persisted
                // snapshot was built. Rebuild from current rows before considering disk state;
                // loading an older snapshot here would silently omit committed mutations.
                if (simeon_pq_dirty_dims_.contains(dim)) {
                    auto rebuilt = rebuildAndPersist();
                    if (!rebuilt) {
                        return rebuilt;
                    }
                    continue;
                }
                if (loadPersistedSimeonPqDimUnlocked(dim)) {
                    continue;
                }
                // Missing, corrupt, or recipe-incompatible persisted state is not reusable.
                // Rebuild from the authoritative vectors table and save the validated generation
                // so the next clean restart can load it instead of repeating the build.
                auto rebuilt = rebuildAndPersist();
                if (!rebuilt) {
                    return rebuilt;
                }
            }
            return Result<void>{};
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    Result<bool> hasReusablePersistedSearchIndex() {
        // A successful SPQ probe fully validates the persisted snapshot. Retain that state so
        // startup does not immediately repeat the same codebook/code/metadata load in prepare().
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (usesExactSearchEngine()) {
            return Result<bool>(false);
        }

        if (usesVec0SearchEngine()) {
            return Result<bool>(false);
        }
        if (usesSimeonPqSearchEngine()) {
            auto dimsResult = queryVectorDimsUnlocked();
            if (!dimsResult) {
                return dimsResult.error();
            }
            auto dims = std::move(dimsResult.value());
            if (dims.empty()) {
                return Result<bool>(false);
            }
            for (size_t dim : dims) {
                if (!hasReusablePersistedSimeonPqUnlocked(dim)) {
                    return Result<bool>(false);
                }
            }
            return Result<bool>(true);
        }

        return Result<bool>(false);
    }

    Result<void> optimize() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (usesExactSearchEngine()) {
            return checkpointWalUnlocked();
        }

        if (usesVec0SearchEngine()) {
            if (!vec0_dirty_dims_.empty()) {
                if (config_.suppress_search_index_builds) {
                    spdlog::warn(
                        "[vec0] optimize rebuild suppressed by memory instrumentation profile");
                } else {
                    auto rebuild = rebuildVec0IndicesUnlocked();
                    if (!rebuild) {
                        return rebuild;
                    }
                }
            }
            return Result<void>{};
        }
        if (usesSimeonPqSearchEngine()) {
            const std::vector<size_t> readyDims(simeon_pq_ready_dims_.begin(),
                                                simeon_pq_ready_dims_.end());
            for (size_t dim : readyDims) {
                if (!hasCurrentSimeonPqStateUnlocked(dim)) {
                    markSimeonPqDimDirtyUnlocked(dim);
                }
            }
            if (!simeon_pq_dirty_dims_.empty()) {
                if (config_.suppress_search_index_builds) {
                    spdlog::warn(
                        "[SPQ] optimize rebuild suppressed by memory instrumentation profile");
                } else {
                    auto rebuild = rebuildSimeonPqIndicesUnlocked();
                    if (!rebuild) {
                        return rebuild;
                    }
                }
            }
            for (size_t dim : simeon_pq_ready_dims_) {
                auto saved = saveSimeonPqDimUnlocked(dim);
                if (!saved) {
                    return saved;
                }
            }
            return checkpointWalUnlocked();
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    Result<void> persistIndex() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (usesExactSearchEngine()) {
            return checkpointWalUnlocked();
        }

        if (usesVec0SearchEngine()) {
            if (!vec0_dirty_dims_.empty()) {
                if (config_.suppress_search_index_builds) {
                    spdlog::warn(
                        "[vec0] persistIndex rebuild suppressed by memory instrumentation profile");
                } else {
                    auto rebuild = rebuildVec0IndicesUnlocked();
                    if (!rebuild) {
                        return rebuild;
                    }
                }
            }
            return checkpointWalUnlocked();
        }
        if (usesSimeonPqSearchEngine()) {
            const std::vector<size_t> readyDims(simeon_pq_ready_dims_.begin(),
                                                simeon_pq_ready_dims_.end());
            for (size_t dim : readyDims) {
                if (!hasCurrentSimeonPqStateUnlocked(dim)) {
                    markSimeonPqDimDirtyUnlocked(dim);
                }
            }
            if (!simeon_pq_dirty_dims_.empty()) {
                if (config_.suppress_search_index_builds) {
                    spdlog::warn(
                        "[SPQ] persistIndex rebuild suppressed by memory instrumentation profile");
                } else {
                    // Periodic checkpoints run while ingestion appends rows. Dims with a
                    // trained index take the append path; everything else rebuilds as before.
                    auto dimsResult = queryVectorDimsUnlocked();
                    if (!dimsResult) {
                        return dimsResult.error();
                    }
                    for (size_t dim : dimsResult.value()) {
                        if (hasReadyCurrentSimeonPqStateUnlocked(dim)) {
                            continue;
                        }
                        auto refreshed = refreshSimeonPqDimUnlocked(dim);
                        if (!refreshed) {
                            return refreshed;
                        }
                    }
                }
            }
            for (size_t dim : simeon_pq_ready_dims_) {
                auto saved = saveSimeonPqDimUnlocked(dim);
                if (!saved) {
                    return saved;
                }
            }
            return checkpointWalUnlocked();
        }

        return Error{ErrorCode::InvalidOperation, "no search engine configured"};
    }

    /// Checkpoint vectors.db WAL using PASSIVE mode (non-blocking).
    /// If the WAL exceeds a size threshold, escalate to TRUNCATE to reclaim disk.
    Result<void> checkpointWal() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        return checkpointWalUnlocked();
    }

    bool releaseIdleMemory() {
        std::unique_lock lock(mutex_, std::try_to_lock);
        if (!lock.owns_lock() || !db_) {
            return false;
        }
        return sqlite3_db_release_memory(db_) == SQLITE_OK;
    }

    Result<void> beginBulkLoad() { return beginBulkLoadUnlocked(); }

    Result<void> finalizeBulkLoad() { return finalizeBulkLoadUnlocked(); }

private:
    Result<void> requireTransactionOwnerUnlocked(std::string_view operation) const {
        if (in_transaction_ && transaction_owner_ != std::this_thread::get_id()) {
            return Error{ErrorCode::InvalidState,
                         std::string(operation) +
                             " rejected: explicit transaction belongs to another thread"};
        }
        return Result<void>{};
    }

    Result<void> checkpointWalUnlocked() {
        int walLog = 0, walCkpt = 0;

        // First try PASSIVE (non-blocking, won't interfere with readers)
        int rc =
            sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &walLog, &walCkpt);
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
            rc = sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_TRUNCATE, &walLog,
                                           &walCkpt);
            if (rc == SQLITE_OK) {
                spdlog::info("[VectorDB] WAL TRUNCATE succeeded");
            } else {
                // TRUNCATE requires exclusive access; PASSIVE fallback is fine
                spdlog::debug("[VectorDB] WAL TRUNCATE not possible (busy): {}",
                              sqlite3_errmsg(db_));
            }
        }

        return Result<void>{};
    }

public:
    Result<void> beginTransaction() {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (in_transaction_) {
            return Error{ErrorCode::InvalidState, "Already in transaction"};
        }

        // Use libsql-aware transaction begin with retry
        if (!beginTransactionWithRetry(db_)) {
            return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
        }

        in_transaction_ = true;
        transaction_owner_ = std::this_thread::get_id();
        return Result<void>{};
    }

    Result<void> commitTransaction() {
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

        if (!execWithRetry(db_, "COMMIT")) {
            return Error{ErrorCode::DatabaseError, "Failed to commit transaction"};
        }

        in_transaction_ = false;
        transaction_owner_ = {};
        return Result<void>{};
    }

    Result<void> rollbackTransaction() {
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

        if (!execWithRetry(db_, "ROLLBACK")) {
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
    std::optional<size_t> getStoredEmbeddingDimension() const {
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
        const char* probe_dim_col =
            "SELECT embedding_dim FROM vectors WHERE embedding_dim IS NOT NULL LIMIT 1";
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
        const char* probe_sql = "SELECT LENGTH(embedding) / 4 FROM vectors LIMIT 1";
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
    Result<void> dropTableGroups(VectorTableGroups groups) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        // Finalize all prepared statements
        finalizeStatements();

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
                const char* table_name =
                    reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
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
            if (sqlite3_prepare_v2(db_,
                                   "SELECT name FROM pragma_table_info('vector_index_generation')",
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
    Result<void> dropTables() { return dropTableGroups(VectorTableGroups::all()); }

    // =========================================================================
    // Entity Vector Operations
    // =========================================================================

    Result<void> insertEntityVector(const EntityVectorRecord& record) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        sqlite3_stmt* stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to prepare entity insert: " + std::string(sqlite3_errmsg(db_))};
        }

        // Bind parameters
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

        rc = stepWithRetry(stmt);
        sqlite3_finalize(stmt);

        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to insert entity vector: " + std::string(sqlite3_errmsg(db_))};
        }

        return Result<void>{};
    }

    Result<void> insertEntityVectorsBatch(const std::vector<EntityVectorRecord>& records) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        if (records.empty()) {
            return Result<void>{};
        }

        // Begin transaction with libsql-aware retry logic
        if (!beginTransactionWithRetry(db_)) {
            return Error{ErrorCode::DatabaseError, "Failed to begin transaction"};
        }

        sqlite3_stmt* stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kInsertEntityVector, -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            execWithRetry(db_, "ROLLBACK");
            return Error{ErrorCode::DatabaseError, "Failed to prepare entity insert"};
        }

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

            rc = stepWithRetry(stmt);
            if (rc != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                execWithRetry(db_, "ROLLBACK");
                return Error{ErrorCode::DatabaseError, "Failed to insert entity vector batch"};
            }
        }

        sqlite3_finalize(stmt);
        execWithRetry(db_, "COMMIT");

        return Result<void>{};
    }

    Result<void> deleteEntityVectorsByNode(const std::string& node_key) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        sqlite3_stmt* stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kDeleteEntityByNodeKey, -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare delete statement"};
        }

        sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);
        rc = stepWithRetry(stmt);
        sqlite3_finalize(stmt);

        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to delete entity vectors"};
        }

        return Result<void>{};
    }

    Result<void> deleteEntityVectorsByDocument(const std::string& document_hash) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        sqlite3_stmt* stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kDeleteEntityByDocument, -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare delete statement"};
        }

        sqlite3_bind_text(stmt, 1, document_hash.c_str(), -1, SQLITE_TRANSIENT);
        rc = stepWithRetry(stmt);
        sqlite3_finalize(stmt);

        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to delete entity vectors by document"};
        }

        return Result<void>{};
    }

    Result<std::vector<EntityVectorRecord>> getEntityVectorsByNode(const std::string& node_key) {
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
    getEntityVectorsByDocument(const std::string& document_hash) {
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
    searchEntities(const std::vector<float>& query_embedding, const EntitySearchParams& params) {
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
                              utils::entityEmbeddingTypeToString(*params.embedding_type).c_str(),
                              -1, SQLITE_TRANSIENT);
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

    Result<bool> hasEntityEmbedding(const std::string& node_key) {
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

    Result<size_t> getEntityVectorCount() {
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

    Result<void> markEntityAsStale(const std::string& node_key) {
        std::unique_lock lock(mutex_);

        if (!db_) {
            return Error{ErrorCode::NotInitialized, "Database not initialized"};
        }

        sqlite3_stmt* stmt = nullptr;
        int rc = sqlite3_prepare_v2(db_, kMarkEntityStale, -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare mark stale statement"};
        }

        sqlite3_bind_text(stmt, 1, node_key.c_str(), -1, SQLITE_TRANSIENT);
        rc = stepWithRetry(stmt);
        sqlite3_finalize(stmt);

        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to mark entity as stale"};
        }

        return Result<void>{};
    }

private:
    // Helper to parse entity vector row
    EntityVectorRecord parseEntityVectorRow(sqlite3_stmt* stmt) const {
        EntityVectorRecord record;

        record.rowid = sqlite3_column_int64(stmt, 0);
        record.node_key = safeColumnText(stmt, 1);
        record.embedding_type = utils::stringToEntityEmbeddingType(safeColumnText(stmt, 2));

        // Parse embedding blob
        const void* blob = sqlite3_column_blob(stmt, 3);
        int blob_size = sqlite3_column_bytes(stmt, 3);
        if (blob && blob_size > 0 && (static_cast<size_t>(blob_size) % sizeof(float)) == 0) {
            size_t num_floats = static_cast<size_t>(blob_size) / sizeof(float);
            record.embedding.resize(num_floats);
            std::memcpy(record.embedding.data(), blob, static_cast<size_t>(blob_size));
        }

        record.content = safeColumnText(stmt, 4);
        record.model_id = safeColumnText(stmt, 5);
        record.model_version = safeColumnText(stmt, 6);
        record.embedded_at = yams::common::epochSecondsToTimePoint(sqlite3_column_int64(stmt, 7));
        record.is_stale = sqlite3_column_int(stmt, 8) != 0;
        record.node_type = safeColumnText(stmt, 9);
        record.qualified_name = safeColumnText(stmt, 10);
        record.file_path = safeColumnText(stmt, 11);
        record.document_hash = safeColumnText(stmt, 12);

        return record;
    }

private:
    // Insert vector and return rowid (assumes lock held)
    Result<int64_t> insertVectorUnlocked(const VectorRecord& record) {
        if (!stmt_insert_) {
            prepareStatements();
        }

        if (!stmt_insert_) {
            return Error{ErrorCode::DatabaseError, "Insert statement not prepared"};
        }

        sqlite3_reset(stmt_insert_);
        StmtResetGuard insertGuard(stmt_insert_);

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
        std::string metadata_json = serializeMetadata(record.metadata);
        sqlite3_bind_text(stmt_insert_, 8, metadata_json.data(),
                          static_cast<int>(metadata_json.size()), SQLITE_STATIC);

        sqlite3_bind_text(stmt_insert_, 9, record.model_id.data(),
                          static_cast<int>(record.model_id.size()), SQLITE_STATIC);
        sqlite3_bind_text(stmt_insert_, 10, record.model_version.data(),
                          static_cast<int>(record.model_version.size()), SQLITE_STATIC);
        sqlite3_bind_int(stmt_insert_, 11, static_cast<int>(record.embedding_version));
        sqlite3_bind_text(stmt_insert_, 12, record.content_hash_at_embedding.data(),
                          static_cast<int>(record.content_hash_at_embedding.size()), SQLITE_STATIC);

        sqlite3_bind_int64(stmt_insert_, 13,
                           yams::common::timePointToEpochSeconds(record.created_at));
        sqlite3_bind_int64(stmt_insert_, 14,
                           yams::common::timePointToEpochSeconds(record.embedded_at));
        sqlite3_bind_int(stmt_insert_, 15, record.is_stale ? 1 : 0);
        sqlite3_bind_int(stmt_insert_, 16, static_cast<int>(record.level));

        // JSON arrays
        std::string source_chunks_json = serializeStringVector(record.source_chunk_ids);
        sqlite3_bind_text(stmt_insert_, 17, source_chunks_json.data(),
                          static_cast<int>(source_chunks_json.size()), SQLITE_STATIC);
        sqlite3_bind_text(stmt_insert_, 18, record.parent_document_hash.data(),
                          static_cast<int>(record.parent_document_hash.size()), SQLITE_STATIC);
        std::string child_hashes_json = serializeStringVector(record.child_document_hashes);
        sqlite3_bind_text(stmt_insert_, 19, child_hashes_json.data(),
                          static_cast<int>(child_hashes_json.size()), SQLITE_STATIC);

        int rc = stepWithRetry(stmt_insert_);
        if (rc != SQLITE_DONE) {
            std::string err = sqlite3_errmsg(db_);
            return Error{ErrorCode::DatabaseError, "Failed to insert vector: " + err};
        }

        return sqlite3_last_insert_rowid(db_);
    }

    // Get rowid by chunk_id (assumes lock held)
    std::optional<int64_t> getRowidByChunkIdUnlocked(const std::string& chunk_id) {
        if (!stmt_get_rowid_) {
            return std::nullopt;
        }

        sqlite3_reset(stmt_get_rowid_);
        StmtResetGuard guard(stmt_get_rowid_);
        sqlite3_bind_text(stmt_get_rowid_, 1, chunk_id.data(), static_cast<int>(chunk_id.size()),
                          SQLITE_STATIC);

        if (sqlite3_step(stmt_get_rowid_) == SQLITE_ROW) {
            return sqlite3_column_int64(stmt_get_rowid_, 0);
        }

        return std::nullopt;
    }

    // Get vector by chunk_id (assumes lock held)
    std::optional<VectorRecord> getVectorByChunkIdUnlocked(const std::string& chunk_id) {
        std::lock_guard stmt_lock(stmt_mutex_);
        if (!stmt_select_by_chunk_id_) {
            return std::nullopt;
        }

        sqlite3_reset(stmt_select_by_chunk_id_);
        StmtResetGuard guard(stmt_select_by_chunk_id_);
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
    getVectorsByRowidsUnlocked(const std::vector<int64_t>& rowids, bool snippetOnly = false) const {
        std::unordered_map<int64_t, VectorRecord> results;
        if (rowids.empty()) {
            return results;
        }
        results.reserve(rowids.size());

        std::vector<int64_t> sortedRowids = rowids;
        std::sort(sortedRowids.begin(), sortedRowids.end());
        sortedRowids.erase(std::unique(sortedRowids.begin(), sortedRowids.end()),
                           sortedRowids.end());

        std::lock_guard stmt_lock(stmt_mutex_);
        if (snippetOnly && sortedRowids.size() > 1 &&
            stmt_select_snippet_batch_by_rowid_ != nullptr) {
            for (std::size_t base = 0; base < sortedRowids.size(); base += kRerankBatchSize) {
                const std::size_t end = std::min(sortedRowids.size(), base + kRerankBatchSize);
                sqlite3_reset(stmt_select_snippet_batch_by_rowid_);
                StmtResetGuard guard(stmt_select_snippet_batch_by_rowid_);
                for (std::size_t slot = 0; slot < kRerankBatchSize; ++slot) {
                    const int64_t bindRowid = (base + slot < end) ? sortedRowids[base + slot] : -1;
                    sqlite3_bind_int64(stmt_select_snippet_batch_by_rowid_,
                                       static_cast<int>(slot + 1), bindRowid);
                }
                while (sqlite3_step(stmt_select_snippet_batch_by_rowid_) == SQLITE_ROW) {
                    const int64_t rowid =
                        sqlite3_column_int64(stmt_select_snippet_batch_by_rowid_, 0);
                    results.emplace(
                        rowid, snippetRecordFromStatement(stmt_select_snippet_batch_by_rowid_));
                }
            }
            return results;
        }
        if (sortedRowids.size() > 1 && stmt_select_full_batch_by_rowid_ != nullptr) {
            for (std::size_t base = 0; base < sortedRowids.size(); base += kRerankBatchSize) {
                const std::size_t end = std::min(sortedRowids.size(), base + kRerankBatchSize);
                sqlite3_reset(stmt_select_full_batch_by_rowid_);
                StmtResetGuard guard(stmt_select_full_batch_by_rowid_);
                for (std::size_t slot = 0; slot < kRerankBatchSize; ++slot) {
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
            StmtResetGuard guard(stmt_select_by_rowid_);
            sqlite3_bind_int64(stmt_select_by_rowid_, 1, rowid);
            if (sqlite3_step(stmt_select_by_rowid_) == SQLITE_ROW) {
                results.emplace(rowid, recordFromStatement(stmt_select_by_rowid_));
            }
        }
        return results;
    }

    VectorRecord snippetRecordFromStatement(sqlite3_stmt* stmt) const {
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
    VectorRecord recordFromStatement(sqlite3_stmt* stmt) const {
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
            record.embedding_dim = static_cast<size_t>(sqlite3_column_int64(stmt, 4));
        }

        const char* content = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 5));
        record.content = content ? content : "";

        record.start_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 6));
        record.end_offset = static_cast<size_t>(sqlite3_column_int64(stmt, 7));

        const char* metadata_json = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 8));
        record.metadata = deserializeMetadata(metadata_json ? metadata_json : "");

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
        record.source_chunk_ids = deserializeStringVector(source_chunks ? source_chunks : "");

        const char* parent_hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 18));
        record.parent_document_hash = parent_hash ? parent_hash : "";

        const char* child_hashes = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 19));
        record.child_document_hashes = deserializeStringVector(child_hashes ? child_hashes : "");

        return record;
    }

    // Prepare the statements that are not prepared yet. initialize() and createTables() both
    // call this on an existing database; preparing over a live handle would leak it, and the
    // leaked statements keep the connection alive after sqlite3_close_v2().
    void prepareStatements() {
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
    void finalizeStatements() {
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

    Result<std::vector<size_t>> queryVectorDimsUnlocked() {
        std::vector<size_t> dims;
        sqlite3_stmt* stmt = nullptr;
        // Include both float-blob rows and quantized-primary rows (where embedding_dim > 0).
        // embedding_dim is now always populated even when embedding blob is NULL.
        const char* sql = "SELECT DISTINCT embedding_dim FROM vectors WHERE embedding_dim > 0 "
                          "ORDER BY embedding_dim";
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to prepare vector-dimension query: "} +
                             sqlite3_errmsg(db_)};
        }
        StmtFinalizeGuard finalize(stmt);
        int rc = SQLITE_OK;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            int64_t dim = sqlite3_column_int64(stmt, 0);
            if (dim > 0) {
                dims.push_back(static_cast<size_t>(dim));
            }
        }
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         std::string{"Failed to read vector dimensions: "} + sqlite3_errmsg(db_)};
        }
        return dims;
    }

    Result<void> ensureVec0TableUnlocked(size_t dim) {
        const std::string sql = "CREATE VIRTUAL TABLE IF NOT EXISTS \"" + vec0TableName(dim) +
                                "\" USING vec0(embedding float[" + std::to_string(dim) + "])";
        char* err_msg = nullptr;
        int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &err_msg);
        if (rc != SQLITE_OK) {
            std::string err = err_msg ? err_msg : "Unknown error";
            sqlite3_free(err_msg);
            spdlog::warn("[vec0] Failed to create aux table for dim {}: {}", dim, err);
            return Error{ErrorCode::DatabaseError,
                         "Failed to create vec0 table for dim " + std::to_string(dim) + ": " + err};
        }
        return Result<void>{};
    }

    std::optional<std::pair<size_t, std::vector<float>>>
    decodeVectorForDimRowUnlocked(sqlite3_stmt* stmt, size_t dim) const {
        size_t rowid = static_cast<size_t>(sqlite3_column_int64(stmt, 0));
        const void* blob = sqlite3_column_blob(stmt, 1);
        int blob_size = sqlite3_column_bytes(stmt, 1);

        std::vector<float> embedding;
        if (blob && blob_size == static_cast<int>(dim * sizeof(float))) {
            embedding.resize(static_cast<size_t>(blob_size) / sizeof(float));
            std::memcpy(embedding.data(), blob, static_cast<size_t>(blob_size));
        }

        if (embedding.empty() || !isFiniteEmbedding(embedding)) {
            return std::nullopt;
        }
        return std::pair<size_t, std::vector<float>>{rowid, std::move(embedding)};
    }

    /// Visit every finite vector of `dim` in rowid order without materializing the set.
    /// `visit(rowid, embedding)` owns the embedding for the duration of the call and may move
    /// from it.
    template <typename Visitor>
    Result<void> scanVectorsForDimUnlocked(size_t dim, Visitor&& visit) {
        const char* sql =
            "SELECT rowid, embedding FROM vectors WHERE embedding_dim = ? ORDER BY rowid";
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare vector scan for dim " +
                                                       std::to_string(dim) + ": " +
                                                       sqlite3_errmsg(db_)};
        }
        StmtFinalizeGuard finalize(stmt);

        sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(dim));
        int rc = SQLITE_OK;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            if (auto decoded = decodeVectorForDimRowUnlocked(stmt, dim)) {
                visit(decoded->first, decoded->second);
            }
        }
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to scan vectors for dim " +
                                                       std::to_string(dim) + ": " +
                                                       sqlite3_errmsg(db_)};
        }
        return Result<void>{};
    }

    Result<std::vector<std::pair<size_t, std::vector<float>>>>
    queryVectorsForDimUnlocked(size_t dim, std::optional<size_t> afterRowid = std::nullopt) {
        std::vector<std::pair<size_t, std::vector<float>>> rows;
        const char* sql =
            afterRowid ? "SELECT rowid, embedding FROM vectors WHERE embedding_dim = ? AND "
                         "rowid > ? ORDER BY rowid"
                       : "SELECT rowid, embedding FROM vectors WHERE embedding_dim = ? ORDER BY "
                         "rowid";
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare vector scan for dim " +
                                                       std::to_string(dim) + ": " +
                                                       sqlite3_errmsg(db_)};
        }
        StmtFinalizeGuard finalize(stmt);

        sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(dim));
        if (afterRowid) {
            sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(*afterRowid));
        }
        int rc = SQLITE_OK;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            if (auto decoded = decodeVectorForDimRowUnlocked(stmt, dim)) {
                rows.push_back(std::move(*decoded));
            }
        }
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to scan vectors for dim " +
                                                       std::to_string(dim) + ": " +
                                                       sqlite3_errmsg(db_)};
        }
        return rows;
    }

    bool loadSimeonRowMetadataUnlocked(size_t dim, std::span<const std::size_t> rowids,
                                       std::vector<std::uint64_t>& keys,
                                       FlatDocumentIndex& documentIndex) const {
        keys.clear();
        documentIndex.clear();
        FlatDocumentIndex::PendingBatch batch;
        batch.reserve(rowids.size());
        if (!appendSimeonRowMetadataUnlocked(dim, rowids, 0, std::nullopt, keys, batch)) {
            keys.clear();
            return false;
        }
        documentIndex.buildFromBatch(batch);
        return true;
    }

    /// Append tie-break keys and document hash batch for `rowids` (ascending, all > `afterRowid`
    /// when given). Index `i` of `rowids` is recorded as `indexOffset + i`. On failure the
    /// outputs may hold a partial append; the caller discards the state.
    bool appendSimeonRowMetadataUnlocked(size_t dim, std::span<const std::size_t> rowids,
                                         std::size_t indexOffset,
                                         std::optional<std::size_t> afterRowid,
                                         std::vector<std::uint64_t>& keys,
                                         FlatDocumentIndex::PendingBatch& batch) const {
        keys.reserve(keys.size() + rowids.size());
        sqlite3_stmt* stmt = nullptr;
        const char* sql = afterRowid ? "SELECT rowid, chunk_id, document_hash FROM vectors "
                                       "WHERE embedding_dim = ? AND rowid > ? ORDER BY rowid"
                                     : "SELECT rowid, chunk_id, document_hash FROM vectors "
                                       "WHERE embedding_dim = ? ORDER BY rowid";
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return false;
        }
        sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(dim));
        if (afterRowid) {
            sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(*afterRowid));
        }
        std::size_t expected = 0;
        int stepRc = SQLITE_OK;
        while ((stepRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            if (expected >= rowids.size()) {
                sqlite3_finalize(stmt);
                return false;
            }
            const auto rowid = static_cast<std::size_t>(sqlite3_column_int64(stmt, 0));
            if (rowid < rowids[expected]) {
                continue;
            }
            if (rowid != rowids[expected]) {
                sqlite3_finalize(stmt);
                return false;
            }
            const auto* chunkId = sqlite3_column_text(stmt, 1);
            const auto* documentHash = sqlite3_column_text(stmt, 2);
            if (chunkId == nullptr || documentHash == nullptr) {
                sqlite3_finalize(stmt);
                return false;
            }
            keys.push_back(stableStringKey(reinterpret_cast<const char*>(chunkId)));
            batch.add(reinterpret_cast<const char*>(documentHash), indexOffset + expected);
            ++expected;
        }
        sqlite3_finalize(stmt);
        return stepRc == SQLITE_DONE && expected == rowids.size();
    }

    // The vec0 table is a derived ranking index over `vectors.embedding`. vec0 ranks by L2
    // distance, and L2 order equals cosine order only for unit vectors, so it holds the unit
    // direction of each stored row. The source blob keeps its original magnitude for
    // export/sync and exact cosine scoring. Zero rows have no direction: they are left out and
    // never match, as in the exact scan and the Simeon PQ index.
    Result<void> rebuildVec0DimUnlocked(size_t dim) {
        auto table_result = ensureVec0TableUnlocked(dim);
        if (!table_result) {
            return table_result;
        }

        const std::string delete_sql = "DELETE FROM \"" + vec0TableName(dim) + "\"";
        char* err_msg = nullptr;
        int rc = sqlite3_exec(db_, delete_sql.c_str(), nullptr, nullptr, &err_msg);
        if (rc != SQLITE_OK) {
            std::string err = err_msg ? err_msg : "Unknown error";
            sqlite3_free(err_msg);
            spdlog::warn("[vec0] Failed to clear aux table for dim {}: {}", dim, err);
            return Error{ErrorCode::DatabaseError,
                         "Failed to clear vec0 table for dim " + std::to_string(dim) + ": " + err};
        }

        sqlite3_stmt* insert_stmt = nullptr;
        const std::string insert_sql =
            "INSERT INTO \"" + vec0TableName(dim) + "\" (rowid, embedding) VALUES (?, ?)";
        rc = sqlite3_prepare_v2(db_, insert_sql.c_str(), -1, &insert_stmt, nullptr);
        if (rc != SQLITE_OK) {
            spdlog::warn("[vec0] Failed to prepare aux insert for dim {}: {}", dim,
                         sqlite3_errmsg(db_));
            return Error{ErrorCode::DatabaseError,
                         "Failed to prepare vec0 insert for dim " + std::to_string(dim)};
        }

        const char* select_sql =
            "SELECT rowid, embedding FROM vectors "
            "WHERE (CASE WHEN embedding_dim IS NULL OR embedding_dim = 0 "
            "THEN LENGTH(embedding) / 4 ELSE embedding_dim END) = ? ORDER BY rowid";
        sqlite3_stmt* select_stmt = nullptr;
        rc = sqlite3_prepare_v2(db_, select_sql, -1, &select_stmt, nullptr);
        if (rc != SQLITE_OK) {
            sqlite3_finalize(insert_stmt);
            return Error{ErrorCode::DatabaseError,
                         "Failed to prepare vec0 source scan for dim " + std::to_string(dim)};
        }

        sqlite3_bind_int64(select_stmt, 1, static_cast<sqlite3_int64>(dim));
        size_t inserted_count = 0;
        while (sqlite3_step(select_stmt) == SQLITE_ROW) {
            auto decoded = decodeVectorForDimRowUnlocked(select_stmt, dim);
            if (!decoded) {
                continue;
            }

            auto& [rowid, embedding] = *decoded;
            if (isZeroNormEmbedding(embedding) || !normalizeEmbeddingInPlace(embedding)) {
                continue;
            }
            YAMS_DCHECK(isUnitNormEmbedding(embedding), "vec0 rows must be unit length");
            sqlite3_bind_int64(insert_stmt, 1, static_cast<sqlite3_int64>(rowid));
            sqlite3_bind_blob(insert_stmt, 2, embedding.data(),
                              static_cast<int>(embedding.size() * sizeof(float)), SQLITE_TRANSIENT);
            rc = stepWithRetry(insert_stmt);
            if (rc != SQLITE_DONE) {
                std::string err = sqlite3_errmsg(db_);
                sqlite3_finalize(select_stmt);
                sqlite3_finalize(insert_stmt);
                spdlog::warn("[vec0] Failed to populate aux table for dim {} rowid {}: {}", dim,
                             rowid, err);
                return Error{ErrorCode::DatabaseError, "Failed to populate vec0 table for dim " +
                                                           std::to_string(dim) + ": " + err};
            }
            ++inserted_count;
            sqlite3_reset(insert_stmt);
            sqlite3_clear_bindings(insert_stmt);
        }
        sqlite3_finalize(select_stmt);
        sqlite3_finalize(insert_stmt);

        // Reconcile the startup covering-index upper bound to the exact count of valid searchable
        // vec0 rows (excluding any zero-norm, non-finite, or length-mismatched legacy BLOBs).
        vec0_dirty_dims_.erase(dim);
        if (inserted_count > 0) {
            query_dim_counts_[dim] = inserted_count;
            vec0_ready_dims_.insert(dim);
        } else {
            query_dim_counts_.erase(dim);
            vec0_ready_dims_.erase(dim);
        }

        return Result<void>{};
    }

    Result<void> rebuildVec0IndicesUnlocked(std::optional<size_t> focus_dim = std::nullopt) {
        auto dimsResult = queryVectorDimsUnlocked();
        if (!dimsResult) {
            return dimsResult.error();
        }
        auto dims = std::move(dimsResult.value());
        std::unordered_set<size_t> available_dims(dims.begin(), dims.end());

        if (focus_dim) {
            if (!available_dims.contains(*focus_dim)) {
                const std::string drop_sql =
                    "DROP TABLE IF EXISTS \"" + vec0TableName(*focus_dim) + "\"";
                char* err_msg = nullptr;
                if (sqlite3_exec(db_, drop_sql.c_str(), nullptr, nullptr, &err_msg) != SQLITE_OK) {
                    sqlite3_free(err_msg);
                }
                vec0_dirty_dims_.erase(*focus_dim);
                vec0_ready_dims_.erase(*focus_dim);
                return Result<void>{};
            }
            dims = {*focus_dim};
        }

        for (size_t dim : dims) {
            auto result = rebuildVec0DimUnlocked(dim);
            if (!result) {
                return result;
            }
        }

        return Result<void>{};
    }

    Result<void> ensureVec0ReadyUnlocked(size_t dim) {
        if (vec0_ready_dims_.contains(dim) && !vec0_dirty_dims_.contains(dim)) {
            return Result<void>{};
        }
        if (config_.suppress_search_index_builds) {
            if (vec0_ready_dims_.contains(dim)) {
                return Result<void>{};
            }
            return Error{ErrorCode::InvalidOperation,
                         "vec0 search index build suppressed by memory instrumentation profile"};
        }
        return rebuildVec0IndicesUnlocked(dim);
    }

    Result<void> warmVec0DimUnlocked(size_t dim) {
        auto ready = ensureVec0ReadyUnlocked(dim);
        if (!ready) {
            return ready;
        }

        auto count_it = query_dim_counts_.find(dim);
        if (count_it == query_dim_counts_.end() || count_it->second == 0) {
            return Result<void>{};
        }

        sqlite3_stmt* stmt = nullptr;
        const std::string sql = "SELECT rowid FROM \"" + vec0TableName(dim) +
                                "\" WHERE embedding MATCH ?1 AND k = ?2 ORDER BY distance";
        int rc = sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to prepare vec0 warm query for dim " + std::to_string(dim)};
        }

        std::vector<float> zero_query(dim, 0.0f);
        sqlite3_bind_blob(stmt, 1, zero_query.data(),
                          static_cast<int>(zero_query.size() * sizeof(float)), SQLITE_TRANSIENT);
        sqlite3_bind_int64(stmt, 2, 1);
        rc = sqlite3_step(stmt);
        sqlite3_finalize(stmt);
        if (rc != SQLITE_ROW && rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to warm vec0 query path for dim " + std::to_string(dim)};
        }
        return Result<void>{};
    }

    Result<void> warmVec0IndicesUnlocked() {
        auto dimsResult = queryVectorDimsUnlocked();
        if (!dimsResult) {
            return dimsResult.error();
        }
        auto dims = std::move(dimsResult.value());
        for (size_t dim : dims) {
            auto result = warmVec0DimUnlocked(dim);
            if (!result) {
                return result;
            }
        }
        return Result<void>{};
    }

    Result<void> rebuildSimeonPqDimUnlocked(size_t dim) {
        const auto buildStart = std::chrono::steady_clock::now();
        std::uint64_t sourceGeneration = 0;
        std::uint64_t sourceStructuralGeneration = 0;
        if (!detail::loadVectorIndexGenerations(db_, sourceGeneration,
                                                sourceStructuralGeneration)) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to read vector mutation generation before Simeon PQ rebuild"};
        }
        const auto verifySourceGeneration = [&]() -> Result<void> {
            std::uint64_t currentGeneration = 0;
            if (!detail::loadVectorIndexGeneration(db_, currentGeneration)) {
                markSimeonPqDimDirtyUnlocked(dim);
                return Error{ErrorCode::DatabaseError,
                             "Failed to read vector mutation generation after Simeon PQ rebuild"};
            }
            if (currentGeneration != sourceGeneration) {
                markSimeonPqDimDirtyUnlocked(dim);
                return Error{ErrorCode::InvalidState,
                             "Vectors changed while building the Simeon PQ snapshot"};
            }
            return Result<void>{};
        };

        simeon_pq_indices_.erase(dim);

        // No row of a zero dimension can decode, so there is nothing to index.
        if (dim == 0) {
            simeon_pq_dirty_dims_.erase(dim);
            simeon_pq_ready_dims_.insert(dim);
            return Result<void>{};
        }
        YAMS_PRECONDITION(dim <= static_cast<size_t>(std::numeric_limits<std::uint32_t>::max()),
                          "Simeon PQ rebuild dimension must fit in uint32_t");
        const std::uint32_t m = normalizedSimeonPqSubquantizers(dim);
        YAMS_ASSERT(m > 0 && dim % m == 0,
                    "Normalized Simeon PQ subquantizers must evenly divide the dimension");
        const std::uint32_t k = static_cast<std::uint32_t>(
            std::clamp<std::size_t>(config_.simeon_pq_centroids, 2, 256));
        simeon::PQConfig pqConfig{
            .dim = static_cast<std::uint32_t>(dim),
            .m = m,
            .k = k,
            .seed = config_.simeon_pq_seed,
        };

        auto state = std::make_unique<SimeonPqIndexState>(pqConfig);

        // Pass 1: collect rowids and the training sample. The whole vector set is never held:
        // a store of a few hundred thousand 1024-float rows is gigabytes, while training uses at
        // most `simeon_pq_train_limit` of them.
        //
        // SQLite rowids reflect ingestion order, so they must not choose or order the training
        // set: two identical corpora inserted in different orders must build the same codebook
        // and return the same neighbors. The sample is the `trainCap` rows with the smallest
        // content key, ties broken by the embedding itself.
        struct TrainingCandidate {
            std::uint64_t key = 0;
            std::size_t rowIndex = 0;
            std::vector<float> embedding;
        };
        const auto candidateLess = [](const TrainingCandidate& lhs, const TrainingCandidate& rhs) {
            if (lhs.key != rhs.key) {
                return lhs.key < rhs.key;
            }
            return std::lexicographical_compare(lhs.embedding.begin(), lhs.embedding.end(),
                                                rhs.embedding.begin(), rhs.embedding.end());
        };
        const std::size_t trainCap = config_.simeon_pq_train_limit;
        // Max-heap under candidateLess: the front is the largest candidate still kept.
        std::vector<TrainingCandidate> sample;
        sample.reserve(std::min<std::size_t>(trainCap, 4096));

        auto firstPass =
            scanVectorsForDimUnlocked(dim, [&](std::size_t rowid, std::vector<float>& embedding) {
                if (!normalizeEmbeddingInPlace(embedding)) {
                    return;
                }
                const std::size_t rowIndex = state->rowids.size();
                state->rowids.push_back(rowid);
                if (trainCap == 0) {
                    return;
                }
                TrainingCandidate candidate{.key = stableEmbeddingSampleKey(embedding),
                                            .rowIndex = rowIndex,
                                            .embedding = {}};
                if (sample.size() < trainCap) {
                    candidate.embedding = std::move(embedding);
                    sample.push_back(std::move(candidate));
                    std::ranges::push_heap(sample, candidateLess);
                    return;
                }
                // Compare against the kept maximum before taking ownership of the floats.
                const auto& largest = sample.front();
                const bool smaller = candidate.key != largest.key
                                         ? candidate.key < largest.key
                                         : std::lexicographical_compare(
                                               embedding.begin(), embedding.end(),
                                               largest.embedding.begin(), largest.embedding.end());
                if (!smaller) {
                    return;
                }
                candidate.embedding = std::move(embedding);
                std::ranges::pop_heap(sample, candidateLess);
                sample.back() = std::move(candidate);
                std::ranges::push_heap(sample, candidateLess);
            });
        if (!firstPass) {
            return firstPass;
        }

        if (state->rowids.empty()) {
            simeon_pq_dirty_dims_.erase(dim);
            simeon_pq_ready_dims_.insert(dim);
            return Result<void>{};
        }

        std::ranges::sort(sample, candidateLess);
        const auto trainSamples = sample.size();
        const bool canEncodeFromTraining = (trainSamples == state->rowids.size());
        std::vector<std::size_t> trainingRowIndices;
        if (canEncodeFromTraining) {
            trainingRowIndices.reserve(trainSamples);
        }
        std::vector<float> training;
        training.reserve(trainSamples * dim);
        for (auto& candidate : sample) {
            if (canEncodeFromTraining) {
                trainingRowIndices.push_back(candidate.rowIndex);
            }
            training.insert(training.end(), candidate.embedding.begin(), candidate.embedding.end());
            std::vector<float>().swap(candidate.embedding);
        }
        std::vector<TrainingCandidate>().swap(sample);

        bool trained = false;
        if (trainSamples >= k) {
            try {
                state->pq.train(training.data(), static_cast<std::uint32_t>(trainSamples));
                trained = true;
            } catch (const std::exception& e) {
                spdlog::warn("[SPQ] Training failed for dim={}; using exact search: {}", dim,
                             e.what());
            }
        }
        if (!trained) {
            std::vector<float>().swap(training);
            state->exact_fallback = true;
            state->rerank_factor = std::max<std::size_t>(1, config_.simeon_pq_rerank_factor);
            auto generationCurrent = verifySourceGeneration();
            if (!generationCurrent) {
                return generationCurrent;
            }
            state->source_generation = sourceGeneration;
            state->source_structural_generation = sourceStructuralGeneration;
            state->trained_vector_count = state->rowids.size();
            simeon_pq_indices_[dim] = std::move(state);
            simeon_pq_dirty_dims_.erase(dim);
            simeon_pq_ready_dims_.insert(dim);
            spdlog::info("[SPQ] Using exact search for dim={} with {} vectors; PQ needs at least "
                         "{} training samples",
                         dim, simeon_pq_indices_[dim]->rowids.size(), k);
            return Result<void>{};
        }
        const auto trainMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - buildStart)
                                 .count();

        state->codes.resize(state->rowids.size() * state->pq.m());
        if (canEncodeFromTraining) {
            // All normalized vectors from pass 1 fit in the training buffer; encode directly in
            // memory and avoid a second full SQLite scan + normalization pass.
            const std::size_t codeStride = state->pq.m();
            for (std::size_t idx = 0; idx < trainSamples; ++idx) {
                const std::size_t rowIdx = trainingRowIndices[idx];
                state->pq.encode(training.data() + idx * dim,
                                 state->codes.data() + rowIdx * codeStride);
            }
            std::vector<float>().swap(training);
            std::vector<std::size_t>().swap(trainingRowIndices);
        } else {
            std::vector<float>().swap(training);
            // Pass 2: read the rows again and encode each one as it arrives. The rows must be the
            // ones pass 1 saw, in the same order; anything else means the table changed underneath.
            std::size_t encoded = 0;
            bool sameRows = true;
            auto secondPass = scanVectorsForDimUnlocked(dim, [&](std::size_t rowid,
                                                                 std::vector<float>& embedding) {
                if (!sameRows || !normalizeEmbeddingInPlace(embedding)) {
                    return;
                }
                if (encoded >= state->rowids.size() || state->rowids[encoded] != rowid) {
                    sameRows = false;
                    return;
                }
                state->pq.encode(embedding.data(), state->codes.data() + encoded * state->pq.m());
                ++encoded;
            });
            if (!secondPass) {
                return secondPass;
            }
            if (!sameRows || encoded != state->rowids.size()) {
                markSimeonPqDimDirtyUnlocked(dim);
                return Error{ErrorCode::InvalidState,
                             "Vectors changed while building the Simeon PQ snapshot"};
            }
        }
        if (!loadSimeonRowMetadataUnlocked(dim, state->rowids, state->tie_break_keys,
                                           state->document_index)) {
            return Error{ErrorCode::DatabaseError,
                         "Failed to load Simeon PQ row metadata for dim " + std::to_string(dim)};
        }
        state->updateDocumentIndexPayloadBytes();
        state->rerank_factor = std::max<std::size_t>(1, config_.simeon_pq_rerank_factor);
        auto generationCurrent = verifySourceGeneration();
        if (!generationCurrent) {
            return generationCurrent;
        }
        state->source_generation = sourceGeneration;
        state->source_structural_generation = sourceStructuralGeneration;
        state->trained_vector_count = state->rowids.size();
        simeon_pq_indices_[dim] = std::move(state);
        simeon_pq_dirty_dims_.erase(dim);
        simeon_pq_ready_dims_.insert(dim);
        const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - buildStart)
                                 .count();
        simeon_pq_stats_.full_builds += 1;
        simeon_pq_stats_.last_full_build_ms = static_cast<std::uint64_t>(totalMs);
        spdlog::info("[SPQ] Built in-memory PQ index for dim={} with {} vectors m={} k={} "
                     "rerank={} in {} ms (train {} ms, encode {} ms)",
                     dim, simeon_pq_indices_[dim]->rowids.size(), m, k,
                     config_.simeon_pq_rerank_factor, totalMs, trainMs, totalMs - trainMs);
        // Return the training scratch pages to the OS; allocators otherwise keep them parked.
#if defined(__APPLE__)
        ::malloc_zone_pressure_relief(nullptr, 0);
#elif defined(__GLIBC__)
        ::malloc_trim(0);
#endif
        return Result<void>{};
    }

    Result<void> rebuildSimeonPqIndicesUnlocked(std::optional<size_t> focus_dim = std::nullopt) {
        auto dimsResult = queryVectorDimsUnlocked();
        if (!dimsResult) {
            return dimsResult.error();
        }
        auto dims = std::move(dimsResult.value());
        std::unordered_set<size_t> available_dims(dims.begin(), dims.end());
        if (focus_dim) {
            if (!available_dims.contains(*focus_dim)) {
                simeon_pq_dirty_dims_.erase(*focus_dim);
                simeon_pq_ready_dims_.erase(*focus_dim);
                simeon_pq_indices_.erase(*focus_dim);
                return Result<void>{};
            }
            dims = {*focus_dim};
        }
        for (size_t dim : dims) {
            auto result = rebuildSimeonPqDimUnlocked(dim);
            if (!result) {
                return result;
            }
        }
        return Result<void>{};
    }

    std::unique_ptr<SimeonPqIndexState> readReusablePersistedSimeonPqDimUnlocked(size_t dim) {
        const auto dataVersionBefore = sqliteDataVersionUnlocked();
        if (!dataVersionBefore) {
            return nullptr;
        }
        std::uint32_t formatVersion = 0;
        std::uint32_t m = 0;
        std::uint32_t k = 0;
        std::uint64_t seed = 0;
        std::size_t trainLimit = 0;
        std::uint64_t sourceGeneration = 0;
        std::uint64_t currentGeneration = 0;
        std::size_t persistedRerankFactor = 0;
        bool trained = false;
        std::size_t vectorCount = 0;
        std::vector<float> codebooks;
        if (!detail::loadPersistedSimeonPqMeta(
                db_, dim, formatVersion, m, k, seed, trainLimit, sourceGeneration,
                currentGeneration, persistedRerankFactor, trained, vectorCount, codebooks)) {
            return nullptr;
        }
        const auto expectedM = normalizedSimeonPqSubquantizers(dim);
        const auto expectedK = static_cast<std::uint32_t>(
            std::clamp<std::size_t>(config_.simeon_pq_centroids, 2, 256));
        if (formatVersion != detail::kSimeonPqPersistenceFormatVersion || m == 0 || dim % m != 0 ||
            m != expectedM || k != expectedK || seed != config_.simeon_pq_seed ||
            trainLimit != config_.simeon_pq_train_limit || sourceGeneration != currentGeneration) {
            return nullptr;
        }
        simeon::PQConfig pqConfig{
            .dim = static_cast<std::uint32_t>(dim),
            .m = m,
            .k = k,
            .seed = seed,
        };
        auto state = std::make_unique<SimeonPqIndexState>(pqConfig);
        try {
            state->pq.import_codebooks(codebooks, trained);
        } catch (const std::exception&) {
            return nullptr;
        }
        // Rerank depth affects only query-time exact rescoring. It is persisted for
        // backward compatibility, but the current typed configuration is authoritative.
        state->rerank_factor = std::max<std::size_t>(1, config_.simeon_pq_rerank_factor);
        if (!detail::loadPersistedSimeonPqCodes(db_, dim, m, k, state->rowids, state->codes) ||
            state->rowids.size() != vectorCount) {
            return nullptr;
        }
        if (!loadSimeonRowMetadataUnlocked(dim, state->rowids, state->tie_break_keys,
                                           state->document_index)) {
            return nullptr;
        }
        std::uint64_t generationAfterLoad = 0;
        std::uint64_t structuralGenerationAfterLoad = 0;
        if (!detail::loadVectorIndexGenerations(db_, generationAfterLoad,
                                                structuralGenerationAfterLoad) ||
            generationAfterLoad != sourceGeneration) {
            return nullptr;
        }
        const auto dataVersionAfter = sqliteDataVersionUnlocked();
        if (!dataVersionAfter || *dataVersionAfter != *dataVersionBefore) {
            return nullptr;
        }
        state->source_generation = sourceGeneration;
        // The snapshot is only reusable when nothing changed since it was written, so the
        // live structural counter is the one its codes correspond to. The snapshot does not
        // record its training size; treating the loaded size as the baseline bounds growth
        // per process lifetime.
        state->source_structural_generation = structuralGenerationAfterLoad;
        state->trained_vector_count = state->rowids.size();
        state->persisted_snapshot = true;
        state->persisted_total_changes = sqlite3_total_changes64(db_);
        state->persisted_data_version = *dataVersionAfter;
        state->updateDocumentIndexPayloadBytes();
        return state;
    }

    bool loadPersistedSimeonPqDimUnlocked(size_t dim) {
        auto state = readReusablePersistedSimeonPqDimUnlocked(dim);
        if (!state) {
            return false;
        }
        const auto m = state->pq.m();
        const auto k = state->pq.k();
        simeon_pq_indices_[dim] = std::move(state);
        simeon_pq_dirty_dims_.erase(dim);
        simeon_pq_ready_dims_.insert(dim);
        spdlog::info("[SPQ] Loaded persisted PQ index for dim={} with {} vectors m={} k={}", dim,
                     simeon_pq_indices_[dim]->rowids.size(), m, k);
        return true;
    }

    Result<void> saveSimeonPqDimUnlocked(size_t dim) {
        auto it = simeon_pq_indices_.find(dim);
        if (it == simeon_pq_indices_.end() || !it->second) {
            return Result<void>{};
        }
        if (it->second->exact_fallback) {
            return Result<void>{};
        }
        if (it->second->persisted_snapshot && persistedBackingStoreUnchangedUnlocked(*it->second)) {
            return Result<void>{};
        }
        std::string errorMessage;
        if (!detail::savePersistedSimeonPq(db_, dim, it->second->pq, config_.simeon_pq_seed,
                                           config_.simeon_pq_train_limit, it->second->rerank_factor,
                                           it->second->source_generation, it->second->rowids,
                                           it->second->codes, errorMessage)) {
            return Error{ErrorCode::DatabaseError, "Failed to persist Simeon PQ index for dim " +
                                                       std::to_string(dim) + ": " + errorMessage};
        }
        it->second->persisted_snapshot = true;
        (void)stampPersistedBackingStoreUnlocked(*it->second);
        spdlog::info("[SPQ] Persisted PQ index for dim={} with {} vectors", dim,
                     it->second->rowids.size());
        return Result<void>{};
    }

    bool hasReusablePersistedSimeonPqUnlocked(size_t dim) {
        const auto current = simeon_pq_indices_.find(dim);
        if (current != simeon_pq_indices_.end() && current->second &&
            current->second->persisted_snapshot && hasReadyCurrentSimeonPqStateUnlocked(dim) &&
            persistedBackingStoreUnchangedUnlocked(*current->second)) {
            return true;
        }
        if (simeon_pq_dirty_dims_.contains(dim)) {
            return false;
        }
        // Loading validates the persistence recipe, every code width and rowid, live row
        // metadata, and the source generation before and after the scan. Retain that validated
        // state so subsequent probes need only the O(1) generation check above.
        return loadPersistedSimeonPqDimUnlocked(dim);
    }

    /// Bring a stale in-memory index up to date without retraining when only inserts
    /// happened since it was built: encode the new rows with the existing codebook and
    /// append them. Returns false when the fast path does not apply (no trained index, rows
    /// were updated or deleted, the corpus outgrew the codebook, or a read failed); the
    /// caller then rebuilds. On failure any partial append is discarded.
    bool tryAppendSimeonPqDimUnlocked(size_t dim) {
        auto it = simeon_pq_indices_.find(dim);
        if (it == simeon_pq_indices_.end() || !it->second) {
            return false;
        }
        auto& state = *it->second;
        if (state.exact_fallback || !state.pq.is_trained() || state.rowids.empty() ||
            state.trained_vector_count == 0) {
            return false;
        }
        std::uint64_t generation = 0;
        std::uint64_t structuralGeneration = 0;
        if (!detail::loadVectorIndexGenerations(db_, generation, structuralGeneration)) {
            return false;
        }
        if (structuralGeneration != state.source_structural_generation) {
            spdlog::debug("[SPQ] dim={} rows were updated or deleted; retraining", dim);
            return false;
        }
        if (generation == state.source_generation) {
            // Nothing changed for this dim (the flag was set for another reason).
            simeon_pq_dirty_dims_.erase(dim);
            simeon_pq_ready_dims_.insert(dim);
            return true;
        }

        const auto appendStart = std::chrono::steady_clock::now();
        const std::size_t lastRowid = state.rowids.back();
        auto rowsResult = queryVectorsForDimUnlocked(dim, lastRowid);
        if (!rowsResult) {
            return false;
        }
        auto rows = std::move(rowsResult.value());

        std::vector<std::size_t> newRowids;
        newRowids.reserve(rows.size());
        for (auto& [rowid, embedding] : rows) {
            if (!normalizeEmbeddingInPlace(embedding)) {
                embedding.clear();
                continue;
            }
            newRowids.push_back(rowid);
        }

        const double ratio = std::max(0.0, config_.simeon_pq_incremental_growth_ratio);
        const auto growthLimit = static_cast<std::size_t>(
            std::ceil(static_cast<double>(state.trained_vector_count) * (1.0 + ratio)));
        if (state.rowids.size() + newRowids.size() > growthLimit) {
            spdlog::debug("[SPQ] dim={} grew from {} to {} rows (limit {}); retraining", dim,
                          state.trained_vector_count, state.rowids.size() + newRowids.size(),
                          growthLimit);
            return false;
        }

        const std::size_t previousCount = state.rowids.size();
        const std::size_t m = state.pq.m();
        auto discardPartialAppend = [&]() {
            // Keep the pre-append rows and metadata intact. The caller rebuilds.
            state.rowids.resize(previousCount);
            state.codes.resize(previousCount * m);
            state.tie_break_keys.resize(previousCount);
            markSimeonPqDimDirtyUnlocked(dim);
        };

        state.rowids.reserve(previousCount + newRowids.size());
        state.codes.resize((previousCount + newRowids.size()) * m);
        std::size_t codeOffset = previousCount * m;
        for (auto& [rowid, embedding] : rows) {
            if (embedding.empty()) {
                continue;
            }
            state.pq.encode(embedding.data(), state.codes.data() + codeOffset);
            codeOffset += m;
            state.rowids.push_back(rowid);
            std::vector<float>().swap(embedding);
        }
        std::vector<std::pair<size_t, std::vector<float>>>().swap(rows);

        FlatDocumentIndex::PendingBatch appendedDocBatch;
        appendedDocBatch.reserve(newRowids.size());
        if (!appendSimeonRowMetadataUnlocked(dim, newRowids, previousCount, lastRowid,
                                             state.tie_break_keys, appendedDocBatch)) {
            discardPartialAppend();
            return false;
        }
        std::uint64_t generationAfter = 0;
        std::uint64_t structuralAfter = 0;
        if (!detail::loadVectorIndexGenerations(db_, generationAfter, structuralAfter) ||
            generationAfter != generation || structuralAfter != structuralGeneration) {
            // A concurrent commit landed while rows were being read; the rebuild path
            // re-validates against the live table.
            discardPartialAppend();
            return false;
        }
        state.document_index.mergeBatch(appendedDocBatch);
        state.updateDocumentIndexPayloadBytes();
        state.source_generation = generation;
        state.persisted_snapshot = false;
        simeon_pq_dirty_dims_.erase(dim);
        simeon_pq_ready_dims_.insert(dim);
        simeon_pq_stats_.incremental_appends += 1;
        simeon_pq_stats_.appended_vectors += newRowids.size();
        const auto appendMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                  std::chrono::steady_clock::now() - appendStart)
                                  .count();
        if (newRowids.empty()) {
            spdlog::debug("[SPQ] dim={} index current at generation {} (no new rows)", dim,
                          generation);
        } else {
            spdlog::info("[SPQ] Appended {} vectors to PQ index for dim={} ({} total) in {} ms",
                         newRowids.size(), dim, state.rowids.size(), appendMs);
        }
        return true;
    }

    /// Make the index for `dim` current: append when only inserts happened, else rebuild.
    Result<void> refreshSimeonPqDimUnlocked(size_t dim) {
        if (tryAppendSimeonPqDimUnlocked(dim)) {
            return Result<void>{};
        }
        return rebuildSimeonPqIndicesUnlocked(dim);
    }

    Result<void> ensureSimeonPqReadyUnlocked(size_t dim) {
        if (hasReadyCurrentSimeonPqStateUnlocked(dim)) {
            return Result<void>{};
        }
        if (simeon_pq_indices_.contains(dim) && !hasCurrentSimeonPqStateUnlocked(dim)) {
            markSimeonPqDimDirtyUnlocked(dim);
        }
        if (config_.suppress_search_index_builds) {
            if (hasReadyCurrentSimeonPqStateUnlocked(dim)) {
                return Result<void>{};
            }
            if (!simeon_pq_dirty_dims_.contains(dim) && loadPersistedSimeonPqDimUnlocked(dim)) {
                return Result<void>{};
            }
            spdlog::debug("[SPQ] ensure ready skipped: build suppressed by memory instrumentation "
                          "profile");
            return Result<void>{};
        }
        if (!simeon_pq_dirty_dims_.contains(dim) && loadPersistedSimeonPqDimUnlocked(dim)) {
            return Result<void>{};
        }
        return refreshSimeonPqDimUnlocked(dim);
    }

    Result<std::vector<VectorRecord>> simeonPqSearchUnlocked(
        const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
        const std::unordered_set<std::string>* candidateHashes = nullptr,
        VectorSearchDiagnostics* diagnostics = nullptr,
        SimeonResultSelection resultSelection = SimeonResultSelection::VectorTopK) {
        if (!db_ || query_embedding.empty() || k == 0) {
            return std::vector<VectorRecord>{};
        }
        const size_t query_dim = query_embedding.size();
        auto it = simeon_pq_indices_.find(query_dim);
        if (it == simeon_pq_indices_.end() || !it->second || it->second->rowids.empty()) {
            return std::vector<VectorRecord>{};
        }

        if (!isFiniteEmbedding(query_embedding) || isZeroNormEmbedding(query_embedding)) {
            return std::vector<VectorRecord>{};
        }

        if (it->second->exact_fallback) {
            static const std::unordered_set<std::string> kNoCandidateHashes;
            const bool selectDocuments = resultSelection == SimeonResultSelection::DocumentTopK;
            auto result = bruteForceSearchUnlocked(
                query_embedding, selectDocuments ? 0 : k, similarity_threshold, std::nullopt,
                candidateHashes ? *candidateHashes : kNoCandidateHashes, {}, diagnostics,
                selectDocuments ? ExactRowSelection::AllMatching : ExactRowSelection::TopK);
            if (!result || !selectDocuments) {
                return result;
            }
            return retainBestRecordPerDocument(std::move(result.value()), k);
        }

        std::vector<float> normalized_query = query_embedding;
        if (!normalizeEmbeddingInPlace(normalized_query)) {
            return std::vector<VectorRecord>{};
        }

        const auto lutStart = std::chrono::steady_clock::now();
        simeon::PQInnerProductQuery pqQuery(it->second->pq, normalized_query.data());
        if (diagnostics != nullptr) {
            diagnostics->pqLutNanoseconds +=
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                               std::chrono::steady_clock::now() - lutStart)
                                               .count());
        }
        std::vector<std::size_t> candidateIndices;
        if (candidateHashes != nullptr) {
            const auto lookupStart = std::chrono::steady_clock::now();
            for (const auto& documentHash : *candidateHashes) {
                const auto rows = it->second->document_index.findRows(documentHash);
                if (!rows.empty()) {
                    candidateIndices.insert(candidateIndices.end(), rows.begin(), rows.end());
                }
            }
            if (diagnostics != nullptr) {
                diagnostics->usedCandidateIndexCache = true;
                ++diagnostics->candidateLookupCount;
                diagnostics->candidateIndexPayloadBytes = it->second->document_index_payload_bytes;
                diagnostics->candidateLookupNanoseconds +=
                    static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                                   std::chrono::steady_clock::now() - lookupStart)
                                                   .count());
            }
            const auto projectionStart = std::chrono::steady_clock::now();
            std::ranges::sort(candidateIndices);
            if (diagnostics != nullptr) {
                diagnostics->candidateProjectionNanoseconds += static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - projectionStart)
                        .count());
            }
        }

        const size_t candidateCount =
            candidateHashes == nullptr ? it->second->rowids.size() : candidateIndices.size();
        if (diagnostics != nullptr) {
            diagnostics->usedAnn = true;
            diagnostics->rowsVisitedObserved = true;
            diagnostics->exactDistanceEvaluationsObserved = true;
            diagnostics->annCandidateBudgetObserved = true;
            diagnostics->annCandidateBudget = candidateCount;
            diagnostics->rowsVisited = candidateCount;
        }
        if (candidateCount == 0) {
            return std::vector<VectorRecord>{};
        }

        const auto rerankFactor = it->second->rerank_factor;
        const size_t rerankBudget = k > std::numeric_limits<size_t>::max() / rerankFactor
                                        ? std::numeric_limits<size_t>::max()
                                        : k * rerankFactor;
        const size_t approxK = resultSelection == SimeonResultSelection::DocumentTopK
                                   ? candidateCount
                                   : std::min(candidateCount, std::max(k, rerankBudget));
        YAMS_ASSERT(it->second->tie_break_keys.size() == it->second->rowids.size(),
                    "Simeon PQ tie-break keys must align with indexed rowids");

        const bool snippetOnly = diagnostics != nullptr && diagnostics->searchSnippetOnly;
        const bool dedupeGlobalByDoc =
            candidateHashes == nullptr && resultSelection == SimeonResultSelection::VectorTopK &&
            diagnostics != nullptr && diagnostics->deduplicateByDocument &&
            it->second->doc_id_by_row.size() == it->second->rowids.size() &&
            it->second->num_unique_docs > 0;

        std::vector<std::pair<float, std::size_t>> scores;
        scores.reserve(dedupeGlobalByDoc ? it->second->num_unique_docs : candidateCount);
        const auto scoringStart = std::chrono::steady_clock::now();
        // Batched ADC scans are bit-identical to per-code inner_product(), so ranking and
        // tie-breaks are unchanged; they only hide the LUT add-chain latency.
        std::vector<float> approxScores(candidateCount);
        const std::uint8_t* codes = it->second->codes.data();
        if (candidateHashes == nullptr) {
            pqQuery.inner_product_batch(codes, candidateCount, approxScores.data());
            if (dedupeGlobalByDoc) {
                // Keep the highest-scoring PQ chunk per unique document so a single pass yields
                // up to k unique documents without triggering a 2x document-crowding refill scan.
                const std::size_t numDocs = it->second->num_unique_docs;
                std::vector<float> bestDocScore(numDocs, -std::numeric_limits<float>::infinity());
                std::vector<std::size_t> bestDocIdx(numDocs,
                                                    std::numeric_limits<std::size_t>::max());
                const auto* docIds = it->second->doc_id_by_row.data();
                const auto* tieKeys = it->second->tie_break_keys.data();
                for (std::size_t index = 0; index < candidateCount; ++index) {
                    const std::uint32_t docId = docIds[index];
                    if (docId >= numDocs) {
                        continue;
                    }
                    const float sc = approxScores[index];
                    const std::size_t prevIdx = bestDocIdx[docId];
                    if (prevIdx == std::numeric_limits<std::size_t>::max() ||
                        sc > bestDocScore[docId] ||
                        (sc == bestDocScore[docId] && tieKeys[index] < tieKeys[prevIdx])) {
                        bestDocScore[docId] = sc;
                        bestDocIdx[docId] = index;
                    }
                }
                for (std::size_t docId = 0; docId < numDocs; ++docId) {
                    if (bestDocIdx[docId] != std::numeric_limits<std::size_t>::max()) {
                        scores.emplace_back(bestDocScore[docId], bestDocIdx[docId]);
                    }
                }
            } else {
                for (std::size_t index = 0; index < candidateCount; ++index) {
                    scores.emplace_back(approxScores[index], index);
                }
            }
        } else {
            pqQuery.inner_product_gather(codes, candidateIndices.data(), candidateCount,
                                         approxScores.data());
            for (std::size_t i = 0; i < candidateCount; ++i) {
                scores.emplace_back(approxScores[i], candidateIndices[i]);
            }
        }
        if (diagnostics != nullptr) {
            diagnostics->adcScoringNanoseconds +=
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                               std::chrono::steady_clock::now() - scoringStart)
                                               .count());
        }
        const auto cmp = [&](const auto& a, const auto& b) {
            if (a.first != b.first) {
                return a.first > b.first;
            }
            return it->second->tie_break_keys[a.second] < it->second->tie_break_keys[b.second];
        };
        const auto selectionStart = std::chrono::steady_clock::now();
        if (scores.size() > approxK) {
            std::nth_element(scores.begin(), scores.begin() + static_cast<std::ptrdiff_t>(approxK),
                             scores.end(), cmp);
            scores.resize(approxK);
        }
        std::sort(scores.begin(), scores.end(), cmp);
        if (diagnostics != nullptr) {
            diagnostics->topKSelectionNanoseconds +=
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                               std::chrono::steady_clock::now() - selectionStart)
                                               .count());
        }

        // Two-phase exact rerank when approxK > k: score candidates using only (chunk_id,
        // document_hash, embedding) without reading content/metadata/JSON columns, select the
        // winning <= k rowids, and materialize full VectorRecord rows only for the winners.
        // When scores.size() <= k, single-pass materialization avoids a second SQLite lookup.
        if (scores.size() > k && stmt_select_rerank_by_rowid_ != nullptr) {
            YAMS_ZONE_SCOPED_N("SqliteVec::spqTwoPhaseRerank");
            struct RerankCandidate {
                int64_t rowid{0};
                float similarity{0.0f};
                std::string chunk_id;
                std::string document_hash;
            };

            std::vector<RerankCandidate> candidates;
            candidates.reserve(scores.size());
            {
                std::lock_guard stmt_lock(stmt_mutex_);
                std::vector<float> embeddingScratch;
                embeddingScratch.reserve(query_embedding.size());

                if (stmt_select_rerank_batch_by_rowid_ != nullptr) {
                    std::vector<std::pair<int64_t, float>> orderedRowids;
                    orderedRowids.reserve(scores.size());
                    for (const auto& [approxScore, idx] : scores) {
                        orderedRowids.emplace_back(static_cast<int64_t>(it->second->rowids[idx]),
                                                   approxScore);
                    }
                    std::sort(orderedRowids.begin(), orderedRowids.end(),
                              [](const auto& a, const auto& b) { return a.first < b.first; });

                    for (std::size_t base = 0; base < orderedRowids.size();
                         base += kRerankBatchSize) {
                        const std::size_t end =
                            std::min(orderedRowids.size(), base + kRerankBatchSize);
                        const auto fetchStart = std::chrono::steady_clock::now();
                        sqlite3_reset(stmt_select_rerank_batch_by_rowid_);
                        StmtResetGuard guard(stmt_select_rerank_batch_by_rowid_);
                        for (std::size_t slot = 0; slot < kRerankBatchSize; ++slot) {
                            const int64_t bindRowid =
                                (base + slot < end) ? orderedRowids[base + slot].first : -1;
                            sqlite3_bind_int64(stmt_select_rerank_batch_by_rowid_,
                                               static_cast<int>(slot + 1), bindRowid);
                        }

                        std::uint64_t batchExactRerankNs = 0;
                        while (sqlite3_step(stmt_select_rerank_batch_by_rowid_) == SQLITE_ROW) {
                            const int64_t rowid =
                                sqlite3_column_int64(stmt_select_rerank_batch_by_rowid_, 0);
                            const void* blob =
                                sqlite3_column_blob(stmt_select_rerank_batch_by_rowid_, 3);
                            const int blobSize =
                                sqlite3_column_bytes(stmt_select_rerank_batch_by_rowid_, 3);
                            const bool hasEmbedding =
                                (blob != nullptr && blobSize > 0 &&
                                 (static_cast<std::size_t>(blobSize) % sizeof(float)) == 0);
                            float similarity = 0.0f;
                            if (hasEmbedding) {
                                const std::size_t numFloats =
                                    static_cast<std::size_t>(blobSize) / sizeof(float);
                                embeddingScratch.resize(numFloats);
                                std::memcpy(embeddingScratch.data(), blob,
                                            static_cast<std::size_t>(blobSize));
                                if (diagnostics != nullptr) {
                                    const auto rerankStart = std::chrono::steady_clock::now();
                                    similarity =
                                        static_cast<float>(vector_utils::computeCosineSimilarity(
                                            query_embedding, embeddingScratch));
                                    const auto rerankNs = static_cast<std::uint64_t>(
                                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                                            std::chrono::steady_clock::now() - rerankStart)
                                            .count());
                                    batchExactRerankNs += rerankNs;
                                    ++diagnostics->exactDistanceEvaluations;
                                    diagnostics->exactRerankNanoseconds += rerankNs;
                                } else {
                                    similarity =
                                        static_cast<float>(vector_utils::computeCosineSimilarity(
                                            query_embedding, embeddingScratch));
                                }
                            } else {
                                auto foundPair = std::lower_bound(
                                    orderedRowids.begin() + static_cast<std::ptrdiff_t>(base),
                                    orderedRowids.begin() + static_cast<std::ptrdiff_t>(end), rowid,
                                    [](const auto& entry, int64_t target) {
                                        return entry.first < target;
                                    });
                                if (foundPair !=
                                        orderedRowids.begin() + static_cast<std::ptrdiff_t>(end) &&
                                    foundPair->first == rowid) {
                                    similarity = foundPair->second;
                                }
                            }
                            if (!std::isfinite(similarity) || similarity < similarity_threshold) {
                                continue;
                            }
                            const char* chunkIdTxt = reinterpret_cast<const char*>(
                                sqlite3_column_text(stmt_select_rerank_batch_by_rowid_, 1));
                            const char* docHashTxt = reinterpret_cast<const char*>(
                                sqlite3_column_text(stmt_select_rerank_batch_by_rowid_, 2));
                            candidates.push_back(RerankCandidate{rowid, similarity,
                                                                 chunkIdTxt ? chunkIdTxt : "",
                                                                 docHashTxt ? docHashTxt : ""});
                        }
                        if (diagnostics != nullptr) {
                            const auto batchTotalNs = static_cast<std::uint64_t>(
                                std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    std::chrono::steady_clock::now() - fetchStart)
                                    .count());
                            diagnostics->resultMaterializationNanoseconds +=
                                batchTotalNs > batchExactRerankNs
                                    ? (batchTotalNs - batchExactRerankNs)
                                    : 0;
                        }
                    }
                } else {
                    for (const auto& [approxScore, idx] : scores) {
                        const int64_t rowid = static_cast<int64_t>(it->second->rowids[idx]);
                        const auto fetchStart = std::chrono::steady_clock::now();
                        sqlite3_reset(stmt_select_rerank_by_rowid_);
                        StmtResetGuard guard(stmt_select_rerank_by_rowid_);
                        sqlite3_bind_int64(stmt_select_rerank_by_rowid_, 1, rowid);
                        const bool found =
                            (sqlite3_step(stmt_select_rerank_by_rowid_) == SQLITE_ROW);
                        if (!found) {
                            if (diagnostics != nullptr) {
                                diagnostics->resultMaterializationNanoseconds +=
                                    static_cast<std::uint64_t>(
                                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                                            std::chrono::steady_clock::now() - fetchStart)
                                            .count());
                            }
                            continue;
                        }
                        const char* chunkIdTxt = reinterpret_cast<const char*>(
                            sqlite3_column_text(stmt_select_rerank_by_rowid_, 0));
                        const char* docHashTxt = reinterpret_cast<const char*>(
                            sqlite3_column_text(stmt_select_rerank_by_rowid_, 1));
                        const void* blob = sqlite3_column_blob(stmt_select_rerank_by_rowid_, 2);
                        const int blobSize = sqlite3_column_bytes(stmt_select_rerank_by_rowid_, 2);
                        std::string chunkId = chunkIdTxt ? chunkIdTxt : "";
                        std::string docHash = docHashTxt ? docHashTxt : "";
                        const bool hasEmbedding =
                            (blob != nullptr && blobSize > 0 &&
                             (static_cast<std::size_t>(blobSize) % sizeof(float)) == 0);
                        if (hasEmbedding) {
                            const std::size_t numFloats =
                                static_cast<std::size_t>(blobSize) / sizeof(float);
                            embeddingScratch.resize(numFloats);
                            std::memcpy(embeddingScratch.data(), blob,
                                        static_cast<std::size_t>(blobSize));
                        }
                        if (diagnostics != nullptr) {
                            diagnostics->resultMaterializationNanoseconds +=
                                static_cast<std::uint64_t>(
                                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        std::chrono::steady_clock::now() - fetchStart)
                                        .count());
                        }

                        float similarity = approxScore;
                        if (hasEmbedding) {
                            const auto rerankStart = std::chrono::steady_clock::now();
                            similarity = static_cast<float>(vector_utils::computeCosineSimilarity(
                                query_embedding, embeddingScratch));
                            if (diagnostics != nullptr) {
                                ++diagnostics->exactDistanceEvaluations;
                                diagnostics->exactRerankNanoseconds += static_cast<std::uint64_t>(
                                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        std::chrono::steady_clock::now() - rerankStart)
                                        .count());
                            }
                        }
                        if (!std::isfinite(similarity) || similarity < similarity_threshold) {
                            continue;
                        }
                        candidates.push_back(RerankCandidate{rowid, similarity, std::move(chunkId),
                                                             std::move(docHash)});
                    }
                }
            }

            if (resultSelection == SimeonResultSelection::DocumentTopK) {
                std::unordered_map<std::string, RerankCandidate> bestByDocument;
                bestByDocument.reserve(candidates.size());
                for (auto& cand : candidates) {
                    if (cand.document_hash.empty()) {
                        continue;
                    }
                    auto found = bestByDocument.find(cand.document_hash);
                    if (found == bestByDocument.end()) {
                        bestByDocument.emplace(cand.document_hash, std::move(cand));
                    } else if (cand.similarity > found->second.similarity ||
                               (cand.similarity == found->second.similarity &&
                                cand.chunk_id < found->second.chunk_id)) {
                        found->second = std::move(cand);
                    }
                }
                candidates.clear();
                candidates.reserve(bestByDocument.size());
                for (auto& [_, cand] : bestByDocument) {
                    candidates.push_back(std::move(cand));
                }
                std::sort(candidates.begin(), candidates.end(),
                          [](const RerankCandidate& lhs, const RerankCandidate& rhs) {
                              if (lhs.similarity != rhs.similarity) {
                                  return lhs.similarity > rhs.similarity;
                              }
                              if (lhs.document_hash != rhs.document_hash) {
                                  return lhs.document_hash < rhs.document_hash;
                              }
                              return lhs.chunk_id < rhs.chunk_id;
                          });
            } else {
                std::sort(candidates.begin(), candidates.end(),
                          [](const RerankCandidate& lhs, const RerankCandidate& rhs) {
                              if (lhs.similarity != rhs.similarity) {
                                  return lhs.similarity > rhs.similarity;
                              }
                              return lhs.chunk_id < rhs.chunk_id;
                          });
            }
            if (candidates.size() > k) {
                candidates.resize(k);
            }

            std::vector<int64_t> winnerRowids;
            winnerRowids.reserve(candidates.size());
            for (const auto& cand : candidates) {
                winnerRowids.push_back(cand.rowid);
            }
            const auto materializationStart = std::chrono::steady_clock::now();
            auto fetchedRecords = getVectorsByRowidsUnlocked(winnerRowids, snippetOnly);
            if (diagnostics != nullptr) {
                diagnostics->resultMaterializationNanoseconds += static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - materializationStart)
                        .count());
            }

            std::vector<VectorRecord> records;
            records.reserve(candidates.size());
            for (const auto& cand : candidates) {
                auto found = fetchedRecords.find(cand.rowid);
                if (found == fetchedRecords.end()) {
                    continue;
                }
                if (diagnostics != nullptr) {
                    ++diagnostics->materializedRows;
                }
                found->second.relevance_score = cand.similarity;
                records.push_back(std::move(found->second));
            }
            YAMS_DCHECK(records.size() <= k, "SPQ search must not exceed requested top-k");
            if (diagnostics != nullptr) {
                diagnostics->returnedRows = records.size();
            }
            return records;
        }

        std::vector<int64_t> targetRowids;
        targetRowids.reserve(scores.size());
        for (const auto& [_, idx] : scores) {
            targetRowids.push_back(static_cast<int64_t>(it->second->rowids[idx]));
        }
        const auto materializationStart = std::chrono::steady_clock::now();
        auto fetchedRecords = getVectorsByRowidsUnlocked(targetRowids);
        if (diagnostics != nullptr) {
            diagnostics->resultMaterializationNanoseconds += static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - materializationStart)
                    .count());
        }

        std::vector<VectorRecord> records;
        records.reserve(scores.size());
        for (const auto& [approxScore, idx] : scores) {
            const int64_t rowid = static_cast<int64_t>(it->second->rowids[idx]);
            auto found = fetchedRecords.find(rowid);
            if (found == fetchedRecords.end()) {
                continue;
            }
            if (diagnostics != nullptr) {
                ++diagnostics->materializedRows;
            }
            float similarity = approxScore;
            if (!found->second.embedding.empty()) {
                const auto rerankStart = std::chrono::steady_clock::now();
                similarity = static_cast<float>(vector_utils::computeCosineSimilarity(
                    query_embedding, found->second.embedding));
                if (diagnostics != nullptr) {
                    ++diagnostics->exactDistanceEvaluations;
                    diagnostics->exactRerankNanoseconds += static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - rerankStart)
                            .count());
                }
            }
            if (!std::isfinite(similarity) || similarity < similarity_threshold) {
                continue;
            }
            found->second.relevance_score = similarity;
            records.push_back(std::move(found->second));
        }
        std::sort(records.begin(), records.end(), [](const auto& a, const auto& b) {
            if (a.relevance_score != b.relevance_score) {
                return a.relevance_score > b.relevance_score;
            }
            return a.chunk_id < b.chunk_id;
        });
        if (resultSelection == SimeonResultSelection::DocumentTopK) {
            records = retainBestRecordPerDocument(std::move(records), k);
        } else if (records.size() > k) {
            records.resize(k);
        }
        if (diagnostics != nullptr) {
            diagnostics->returnedRows = records.size();
        }
        return records;
    }

    // beginBulkLoad/finalizeBulkLoad are kept in the public API for ABI compatibility
    // and to gate future bulk-mode optimizations. The active search engine
    // (vec0 or Simeon PQ) owns its own index lifecycle.
    // state to pause/rebuild here; Vec0 and SimeonPQ indices are maintained lazily.
    Result<void> beginBulkLoadUnlocked() {
        std::unique_lock lock(mutex_);
        return Result<void>{};
    }

    Result<void> finalizeBulkLoadUnlocked() {
        std::unique_lock lock(mutex_);
        return Result<void>{};
    }

    void refreshQueryDimCountsUnlocked() {
        query_dim_counts_.clear();

        // Fast path: aggregate populated embedding_dim counts directly from the
        // idx_vectors_embedding_dim covering index without scanning float BLOB pages.
        static constexpr const char* kIndexedCountSql =
            "SELECT embedding_dim, COUNT(*) FROM vectors "
            "WHERE embedding_dim > 0 GROUP BY embedding_dim";
        {
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_, kIndexedCountSql, -1, &stmt, nullptr) != SQLITE_OK) {
                return;
            }
            while (sqlite3_step(stmt) == SQLITE_ROW) {
                const int64_t dim = sqlite3_column_int64(stmt, 0);
                const int64_t count = sqlite3_column_int64(stmt, 1);
                if (dim > 0 && count > 0) {
                    query_dim_counts_[static_cast<size_t>(dim)] += static_cast<size_t>(count);
                }
            }
            sqlite3_finalize(stmt);
        }

        // Fallback: infer dimension from BLOB length only for legacy rows missing embedding_dim.
        // SQLite satisfies the predicate via idx_vectors_embedding_dim, touching 0 table pages
        // when all rows carry embedding_dim > 0.
        static constexpr const char* kFallbackCountSql =
            "SELECT LENGTH(embedding) / 4 AS dim, COUNT(*) FROM vectors "
            "WHERE (embedding_dim IS NULL OR embedding_dim <= 0) "
            "AND embedding IS NOT NULL AND LENGTH(embedding) >= 4 AND (LENGTH(embedding) % 4) = 0 "
            "GROUP BY dim";
        {
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_, kFallbackCountSql, -1, &stmt, nullptr) != SQLITE_OK) {
                return;
            }
            while (sqlite3_step(stmt) == SQLITE_ROW) {
                const int64_t dim = sqlite3_column_int64(stmt, 0);
                const int64_t count = sqlite3_column_int64(stmt, 1);
                if (dim > 0 && count > 0) {
                    query_dim_counts_[static_cast<size_t>(dim)] += static_cast<size_t>(count);
                }
            }
            sqlite3_finalize(stmt);
        }
    }

    Result<std::vector<VectorRecord>>
    bruteForceSearchUnlocked(const std::vector<float>& query_embedding, size_t k,
                             float similarity_threshold,
                             const std::optional<std::string>& document_hash,
                             const std::unordered_set<std::string>& candidate_hashes,
                             const std::map<std::string, std::string>& metadata_filters,
                             VectorSearchDiagnostics* diagnostics = nullptr,
                             ExactRowSelection rowSelection = ExactRowSelection::TopK) {
        if (!db_ || query_embedding.empty() ||
            (rowSelection == ExactRowSelection::TopK && k == 0)) {
            return std::vector<VectorRecord>{};
        }
        if (!isFiniteEmbedding(query_embedding) || isZeroNormEmbedding(query_embedding)) {
            return Error{ErrorCode::InvalidArgument,
                         "Exact vector search requires a finite, non-zero query embedding"};
        }
        if (diagnostics) {
            diagnostics->usedExactScan = true;
            diagnostics->rowsVisitedObserved = true;
            diagnostics->exactDistanceEvaluationsObserved = true;
        }

        // Push bounded candidate sets into SQLite so idx_vectors_document_hash avoids a
        // full-table scan. Very large sets retain the in-memory filter fallback
        // when they exceed SQLite's bind-variable limit.
        std::string sql = R"sql(
SELECT rowid, chunk_id, document_hash, embedding, embedding_dim, content,
       start_offset, end_offset, metadata,
       model_id, model_version, embedding_version, content_hash,
       created_at, embedded_at, is_stale, level,
       source_chunk_ids, parent_document_hash, child_document_hashes
FROM vectors
WHERE embedding_dim = ?1
)sql";

        if (document_hash) {
            sql += " AND document_hash = ?2\n";
        }

        std::vector<std::string> orderedCandidateHashes;
        const int bindVariableLimit = sqlite3_limit(db_, SQLITE_LIMIT_VARIABLE_NUMBER, -1);
        const std::size_t reservedBindVariables = document_hash ? 2U : 1U;
        const bool pushDownCandidateHashes =
            !candidate_hashes.empty() && bindVariableLimit > 0 &&
            candidate_hashes.size() <=
                static_cast<std::size_t>(bindVariableLimit) -
                    std::min(static_cast<std::size_t>(bindVariableLimit), reservedBindVariables);
        int candidateBindIndex = document_hash ? 3 : 2;
        if (pushDownCandidateHashes) {
            orderedCandidateHashes.assign(candidate_hashes.begin(), candidate_hashes.end());
            std::sort(orderedCandidateHashes.begin(), orderedCandidateHashes.end());
            sql += " AND document_hash IN (";
            for (std::size_t i = 0; i < orderedCandidateHashes.size(); ++i) {
                if (i != 0) {
                    sql += ',';
                }
                sql += '?' + std::to_string(candidateBindIndex + static_cast<int>(i));
            }
            sql += ")\n";
        }
        sql += "ORDER BY rowid\n";

        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare brute-force vector search"};
        }

        sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(query_embedding.size()));
        if (document_hash) {
            sqlite3_bind_text(stmt, 2, document_hash->c_str(), -1, SQLITE_TRANSIENT);
        }
        for (const auto& hash : orderedCandidateHashes) {
            sqlite3_bind_text(stmt, candidateBindIndex++, hash.c_str(), -1, SQLITE_TRANSIENT);
        }
        const auto collectVisitedDocumentHash = [diagnostics](sqlite3_stmt* row) {
            if (diagnostics == nullptr || !diagnostics->collectVisitedDocumentHashes) {
                return;
            }
            const auto* hashText = sqlite3_column_text(row, 2);
            if (hashText != nullptr) {
                diagnostics->visitedDocumentHashes.emplace(reinterpret_cast<const char*>(hashText));
            }
        };

        // Fast path (no metadata filters): score from the embedding column and retain full
        // records only while they are top-k candidates. Keeping each winner from the same SQLite
        // snapshot as its score prevents a concurrent writer from pairing an old score with a
        // newly materialized embedding. Metadata-filter queries need the parsed record per row, so
        // they keep the slow path.
        if (metadata_filters.empty()) {
            const size_t dim = query_embedding.size();
            double query_norm_sq = 0.0;
            for (size_t i = 0; i < dim; ++i) {
                const double value = static_cast<double>(query_embedding[i]);
                query_norm_sq += value * value;
            }
            const double query_norm = std::sqrt(query_norm_sq);
            // Fixed-size heap keeps the worst retained row at the front. Chunk ID is the stable
            // secondary key so equal scores do not depend on SQLite insertion order.
            struct ScoredRow {
                float similarity;
                VectorRecord record;
            };
            const auto better = [](const ScoredRow& a, const ScoredRow& b) {
                if (a.similarity != b.similarity) {
                    return a.similarity > b.similarity;
                }
                return a.record.chunk_id < b.record.chunk_id;
            };
            std::vector<ScoredRow> scored;
            scored.reserve(rowSelection == ExactRowSelection::AllMatching ? candidate_hashes.size()
                                                                          : k + 1);
            int scanRc = SQLITE_OK;
            while ((scanRc = sqlite3_step(stmt)) == SQLITE_ROW) {
                if (diagnostics) {
                    ++diagnostics->rowsVisited;
                }
                if (!candidate_hashes.empty() && !pushDownCandidateHashes) {
                    const auto* hash_text = sqlite3_column_text(stmt, 2);
                    if (!hash_text ||
                        !candidate_hashes.contains(reinterpret_cast<const char*>(hash_text))) {
                        continue;
                    }
                }
                collectVisitedDocumentHash(stmt);

                const void* blob = sqlite3_column_blob(stmt, 3);
                const int bytes = sqlite3_column_bytes(stmt, 3);
                std::span<const float> embedding;
                if (!blob || bytes != static_cast<int>(dim * sizeof(float))) {
                    continue;
                }
                embedding = std::span<const float>(static_cast<const float*>(blob), dim);

                if (diagnostics) {
                    ++diagnostics->exactDistanceEvaluations;
                }

                double norm_sq = 0.0;
                bool finite = true;
                double dot = 0.0;
                for (size_t i = 0; i < dim; ++i) {
                    const float v = embedding[i];
                    if (!std::isfinite(v)) {
                        finite = false;
                        break;
                    }
                    const double storedValue = static_cast<double>(v);
                    const double queryValue = static_cast<double>(query_embedding[i]);
                    norm_sq += storedValue * storedValue;
                    dot += storedValue * queryValue;
                }
                if (!finite || norm_sq <= 1e-12) {
                    continue;
                }

                const double denom = std::sqrt(norm_sq) * query_norm;
                const double similarityDouble = denom > 0.0 ? dot / denom : 0.0;
                if (!std::isfinite(similarityDouble)) {
                    continue;
                }
                const float similarity = static_cast<float>(similarityDouble);
                if (similarity < similarity_threshold) {
                    continue;
                }
                const auto* chunkIdText = sqlite3_column_text(stmt, 1);
                const std::string_view chunkId =
                    chunkIdText ? reinterpret_cast<const char*>(chunkIdText) : "";
                if (rowSelection == ExactRowSelection::AllMatching) {
                    auto record = recordFromStatement(stmt);
                    if (record.embedding.empty() && !embedding.empty()) {
                        record.embedding.assign(embedding.begin(), embedding.end());
                    }
                    scored.push_back({similarity, std::move(record)});
                } else if (scored.size() < k) {
                    auto record = recordFromStatement(stmt);
                    if (record.embedding.empty() && !embedding.empty()) {
                        record.embedding.assign(embedding.begin(), embedding.end());
                    }
                    scored.push_back({similarity, std::move(record)});
                    std::push_heap(scored.begin(), scored.end(), better);
                } else if (similarity > scored.front().similarity ||
                           (similarity == scored.front().similarity &&
                            chunkId < scored.front().record.chunk_id)) {
                    std::pop_heap(scored.begin(), scored.end(), better);
                    auto record = recordFromStatement(stmt);
                    if (record.embedding.empty() && !embedding.empty()) {
                        record.embedding.assign(embedding.begin(), embedding.end());
                    }
                    scored.back() = {similarity, std::move(record)};
                    std::push_heap(scored.begin(), scored.end(), better);
                }
            }
            if (scanRc != SQLITE_DONE) {
                const std::string detail = sqlite3_errmsg(db_);
                sqlite3_finalize(stmt);
                return Error{ErrorCode::DatabaseError, "Exact vector scan failed: " + detail};
            }
            sqlite3_finalize(stmt);

            if (rowSelection == ExactRowSelection::AllMatching) {
                std::sort(scored.begin(), scored.end(), better);
            } else {
                std::sort_heap(scored.begin(), scored.end(), better);
            }

            std::vector<VectorRecord> records;
            records.reserve(scored.size());
            for (auto& row : scored) {
                row.record.relevance_score = row.similarity;
                records.push_back(std::move(row.record));
            }
            if (diagnostics) {
                diagnostics->returnedRows = records.size();
            }
            return records;
        }

        std::vector<std::pair<float, VectorRecord>> scored_results;
        int scanRc = SQLITE_OK;
        while ((scanRc = sqlite3_step(stmt)) == SQLITE_ROW) {
            if (diagnostics) {
                ++diagnostics->rowsVisited;
            }
            if (!candidate_hashes.empty() && !pushDownCandidateHashes) {
                const auto* hash_text = sqlite3_column_text(stmt, 2);
                if (!hash_text ||
                    !candidate_hashes.contains(reinterpret_cast<const char*>(hash_text))) {
                    continue;
                }
            }
            collectVisitedDocumentHash(stmt);

            auto record = recordFromStatement(stmt);

            bool metadata_match = true;
            for (const auto& [key, value] : metadata_filters) {
                auto it = record.metadata.find(key);
                if (it == record.metadata.end() || it->second != value) {
                    metadata_match = false;
                    break;
                }
            }
            if (!metadata_match) {
                continue;
            }

            if (!record.embedding.empty() && record.embedding.size() != query_embedding.size()) {
                continue;
            }
            if (isZeroNormEmbedding(record.embedding) || !isFiniteEmbedding(record.embedding)) {
                continue;
            }

            if (diagnostics) {
                ++diagnostics->exactDistanceEvaluations;
            }

            float similarity = static_cast<float>(
                vector_utils::computeCosineSimilarity(query_embedding, record.embedding));
            if (similarity < similarity_threshold) {
                continue;
            }

            record.relevance_score = similarity;
            scored_results.emplace_back(similarity, std::move(record));
        }
        if (scanRc != SQLITE_DONE) {
            const std::string detail = sqlite3_errmsg(db_);
            sqlite3_finalize(stmt);
            return Error{ErrorCode::DatabaseError, "Exact vector scan failed: " + detail};
        }
        sqlite3_finalize(stmt);

        std::sort(scored_results.begin(), scored_results.end(), [](const auto& a, const auto& b) {
            if (a.first != b.first) {
                return a.first > b.first;
            }
            return a.second.chunk_id < b.second.chunk_id;
        });

        const size_t count = rowSelection == ExactRowSelection::AllMatching
                                 ? scored_results.size()
                                 : std::min(k, scored_results.size());
        std::vector<VectorRecord> records;
        records.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            records.push_back(std::move(scored_results[i].second));
        }

        if (diagnostics) {
            diagnostics->returnedRows = records.size();
        }

        return records;
    }

    Result<std::vector<int64_t>>
    lookupCandidateRowidsUnlocked(size_t queryDim,
                                  const std::unordered_set<std::string>& candidateHashes) {
        if (candidateHashes.empty()) {
            return std::vector<int64_t>{};
        }

        std::vector<std::string> orderedHashes(candidateHashes.begin(), candidateHashes.end());
        std::sort(orderedHashes.begin(), orderedHashes.end());
        constexpr std::string_view sql = R"sql(
SELECT rowid
FROM vectors
WHERE embedding_dim = ?1
  AND document_hash IN (SELECT value FROM json_each(?2))
ORDER BY rowid
)sql";

        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql.data(), static_cast<int>(sql.size()), &stmt, nullptr) !=
            SQLITE_OK) {
            return Error{ErrorCode::DatabaseError, "Failed to prepare candidate rowid lookup"};
        }
        sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(queryDim));
        const std::string candidateHashesJson = nlohmann::json(orderedHashes).dump();
        sqlite3_bind_text(stmt, 2, candidateHashesJson.c_str(), -1, SQLITE_TRANSIENT);

        std::vector<int64_t> rowids;
        int rc = SQLITE_OK;
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            rowids.push_back(sqlite3_column_int64(stmt, 0));
        }
        sqlite3_finalize(stmt);
        if (rc != SQLITE_DONE) {
            return Error{ErrorCode::DatabaseError, "Failed to query candidate vector rowids"};
        }
        return rowids;
    }

    Result<std::vector<VectorRecord>>
    vec0SearchUnlocked(const std::vector<float>& query_embedding, size_t k,
                       float similarity_threshold,
                       const std::vector<int64_t>* candidateRowids = nullptr) {
        if (!db_ || query_embedding.empty() || k == 0) {
            return std::vector<VectorRecord>{};
        }
        if (candidateRowids != nullptr && candidateRowids->empty()) {
            return std::vector<VectorRecord>{};
        }
        // Rows in the vec0 table are unit length (see rebuildVec0DimUnlocked); rank the unit
        // query against them so L2 order is cosine order. A zero query has no direction and is
        // rejected, as the exact scan rejects it.
        std::vector<float> unit_query = query_embedding;
        if (!isFiniteEmbedding(unit_query) || isZeroNormEmbedding(unit_query) ||
            !normalizeEmbeddingInPlace(unit_query)) {
            return Error{ErrorCode::InvalidArgument,
                         "vec0 vector search requires a finite, non-zero query embedding"};
        }
        YAMS_DCHECK(isUnitNormEmbedding(unit_query), "vec0 query must be unit length");

        const size_t query_dim = query_embedding.size();

        sqlite3_stmt* stmt = nullptr;
        std::string sql = "SELECT rowid, distance FROM \"" + vec0TableName(query_dim) +
                          "\" WHERE embedding MATCH ?1 AND k = ?2";
        if (config_.vec0_phss_enabled) {
            sql += " AND phss = ?3 AND phss_candidates = ?4";
        }
        if (candidateRowids != nullptr) {
            sql += config_.vec0_phss_enabled ? " AND rowid IN (SELECT value FROM json_each(?5))"
                                             : " AND rowid IN (SELECT value FROM json_each(?3))";
        }
        sql += " ORDER BY distance";
        int rc = sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr);
        if (rc != SQLITE_OK) {
            spdlog::warn("[vec0] Failed to prepare search query for dim {}: {}", query_dim,
                         sqlite3_errmsg(db_));
            return Error{ErrorCode::DatabaseError, "Failed to prepare vec0 search query: " +
                                                       std::string(sqlite3_errmsg(db_))};
        }

        sqlite3_bind_blob(stmt, 1, unit_query.data(),
                          static_cast<int>(unit_query.size() * sizeof(float)), SQLITE_TRANSIENT);
        sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(k));
        if (config_.vec0_phss_enabled) {
            sqlite3_bind_int(stmt, 3, 1);
            sqlite3_bind_int64(
                stmt, 4, static_cast<sqlite3_int64>(std::max(k, config_.vec0_phss_candidates)));
        }
        if (candidateRowids != nullptr) {
            const std::string candidateRowidsJson = nlohmann::json(*candidateRowids).dump();
            sqlite3_bind_text(stmt, config_.vec0_phss_enabled ? 5 : 3, candidateRowidsJson.c_str(),
                              -1, SQLITE_TRANSIENT);
        }

        std::vector<int64_t> nodeIds;
        nodeIds.reserve(k);
        while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
            nodeIds.push_back(sqlite3_column_int64(stmt, 0));
        }
        sqlite3_finalize(stmt);

        if (rc != SQLITE_DONE) {
            spdlog::warn("[vec0] Search iteration failed for dim {} rc={} err={}", query_dim, rc,
                         sqlite3_errmsg(db_));
            return Error{ErrorCode::DatabaseError,
                         "vec0 search iteration failed rc=" + std::to_string(rc) + ": " +
                             std::string(sqlite3_errmsg(db_))};
        }

        auto fetchedRecords = getVectorsByRowidsUnlocked(nodeIds);
        std::vector<VectorRecord> records;
        records.reserve(std::min(k, nodeIds.size()));
        for (const int64_t node_id : nodeIds) {
            auto found = fetchedRecords.find(node_id);
            if (found == fetchedRecords.end()) {
                continue;
            }

            float similarity = static_cast<float>(
                vector_utils::computeCosineSimilarity(query_embedding, found->second.embedding));
            if (similarity < similarity_threshold) {
                continue;
            }

            found->second.relevance_score = similarity;
            records.push_back(std::move(found->second));
            if (records.size() >= k) {
                break;
            }
        }

        // Unit L2 order and cosine order agree up to float rounding in vec0's distance; order
        // the returned rows by the cosine score they report, with the PQ path's tie-break.
        std::stable_sort(records.begin(), records.end(), [](const auto& a, const auto& b) {
            if (a.relevance_score != b.relevance_score) {
                return a.relevance_score > b.relevance_score;
            }
            return a.chunk_id < b.chunk_id;
        });
        return records;
    }

    Config config_;
    std::string db_path_;
    sqlite3* db_ = nullptr;
    std::atomic<bool> initialized_{false};
    bool in_transaction_ = false;
    std::thread::id transaction_owner_{};

    std::unordered_map<size_t, std::unique_ptr<SimeonPqIndexState>> simeon_pq_indices_;
    std::unordered_set<size_t> simeon_pq_ready_dims_;
    std::unordered_set<size_t> simeon_pq_dirty_dims_;
    SqliteVecBackend::SimeonPqIndexStats simeon_pq_stats_; // guarded by mutex_
    std::unordered_map<size_t, size_t> query_dim_counts_;
    std::unordered_set<size_t> vec0_ready_dims_;
    std::unordered_set<size_t> vec0_dirty_dims_;

    // Prepared statements
    sqlite3_stmt* stmt_insert_ = nullptr;
    sqlite3_stmt* stmt_select_by_chunk_id_ = nullptr;
    sqlite3_stmt* stmt_select_by_rowid_ = nullptr;
    sqlite3_stmt* stmt_select_rerank_by_rowid_ = nullptr;
    sqlite3_stmt* stmt_select_rerank_batch_by_rowid_ = nullptr;
    sqlite3_stmt* stmt_select_full_batch_by_rowid_ = nullptr;
    sqlite3_stmt* stmt_select_snippet_batch_by_rowid_ = nullptr;
    sqlite3_stmt* stmt_select_by_doc_ = nullptr;
    sqlite3_stmt* stmt_delete_by_chunk_id_ = nullptr;
    sqlite3_stmt* stmt_delete_by_doc_ = nullptr;
    sqlite3_stmt* stmt_get_rowid_ = nullptr;
    sqlite3_stmt* stmt_count_ = nullptr;
    sqlite3_stmt* stmt_has_embedding_ = nullptr;

    // Thread safety
    mutable std::shared_mutex mutex_;
    mutable std::mutex stmt_mutex_;
};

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
