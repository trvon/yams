#pragma once

#include <yams/vector/sqlite_vec_backend.h>

#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <simeon/pq.hpp>

namespace yams::vector::detail {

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
    std::vector<std::uint8_t> packed4_codes;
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

    void rebuildPacked4Codes() {
        if (pq.k() == 16 && (pq.m() & 1u) == 0u && !rowids.empty()) {
            packed4_codes.resize(rowids.size() * (static_cast<std::size_t>(pq.m()) / 2u));
            if (!simeon::pack_pq_codes_4bit(codes.data(), packed4_codes.data(), pq.m(),
                                            rowids.size())) {
                packed4_codes.clear();
            }
        } else {
            packed4_codes.clear();
        }
    }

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

enum class ExactRowSelection {
    TopK,
    AllMatching,
};

enum class SimeonResultSelection {
    VectorTopK,
    DocumentTopK,
};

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

inline constexpr std::size_t kRerankBatchSize = 64;

inline constexpr std::string_view kVectorSelectColumns =
    "rowid, chunk_id, document_hash, embedding, embedding_dim, content, "
    "start_offset, end_offset, metadata, "
    "model_id, model_version, embedding_version, content_hash, "
    "created_at, embedded_at, is_stale, level, "
    "source_chunk_ids, parent_document_hash, child_document_hashes";

/// Tracks per-dimension ready/dirty state while structurally enforcing `ready ∩ dirty == ∅`.
class DimIndexTracker {
public:
    void markDirty(std::size_t dim) {
        if (dim == 0) {
            return;
        }
        dirty_.insert(dim);
        ready_.erase(dim);
    }

    void markDirty(const std::unordered_set<std::size_t>& dims) {
        for (const std::size_t dim : dims) {
            markDirty(dim);
        }
    }

    void markReady(std::size_t dim) {
        dirty_.erase(dim);
        ready_.insert(dim);
    }

    void erase(std::size_t dim) {
        dirty_.erase(dim);
        ready_.erase(dim);
    }

    void clear() {
        dirty_.clear();
        ready_.clear();
    }

    [[nodiscard]] bool isReady(std::size_t dim) const { return ready_.contains(dim); }
    [[nodiscard]] bool isDirty(std::size_t dim) const { return dirty_.contains(dim); }
    [[nodiscard]] bool isReadyAndClean(std::size_t dim) const {
        return ready_.contains(dim) && !dirty_.contains(dim);
    }
    [[nodiscard]] bool hasDirty() const noexcept { return !dirty_.empty(); }
    [[nodiscard]] const std::unordered_set<std::size_t>& readyDims() const noexcept {
        return ready_;
    }

private:
    std::unordered_set<std::size_t> ready_;
    std::unordered_set<std::size_t> dirty_;
};

/// Execute a 64-slot `WHERE rowid IN (?1, ..., ?64)` batch statement over `rowids`.
/// Caller must hold `stmt_mutex_`.
template <typename OnRow>
inline void forEachRowidBatchUnlocked(sqlite3_stmt* stmt, std::span<const int64_t> rowids,
                                      OnRow&& onRow) {
    for (std::size_t base = 0; base < rowids.size(); base += kRerankBatchSize) {
        const std::size_t end = std::min(rowids.size(), base + kRerankBatchSize);
        sqlite3_reset(stmt);
        StmtResetGuard guard(stmt);
        for (std::size_t slot = 0; slot < kRerankBatchSize; ++slot) {
            const int64_t bindRowid = (base + slot < end) ? rowids[base + slot] : -1;
            sqlite3_bind_int64(stmt, static_cast<int>(slot + 1), bindRowid);
        }
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            onRow(stmt);
        }
    }
}

/// View a SQLite float BLOB as a `std::span<const float>`, avoiding copies when naturally aligned.
inline std::span<const float> viewFloatBlob(const void* blob, int bytes,
                                            std::vector<float>& scratch) {
    if (!blob || bytes <= 0 || (static_cast<std::size_t>(bytes) % sizeof(float)) != 0) {
        return {};
    }
    const std::size_t count = static_cast<std::size_t>(bytes) / sizeof(float);
    if ((reinterpret_cast<std::uintptr_t>(blob) % alignof(float)) == 0) {
        return std::span<const float>(static_cast<const float*>(blob), count);
    }
    scratch.resize(count);
    std::memcpy(scratch.data(), blob, static_cast<std::size_t>(bytes));
    return scratch;
}

/// Compute cosine similarity between `query` (with precomputed `queryNorm`) and `stored`,
/// validating finiteness and non-zero stored norm in a single pass.
inline std::optional<float> computeFiniteCosine(std::span<const float> query, double queryNorm,
                                                std::span<const float> stored) noexcept {
    if (query.size() != stored.size() || query.empty() || queryNorm <= 0.0) {
        return std::nullopt;
    }
    double normSq = 0.0;
    double dot = 0.0;
    for (std::size_t i = 0; i < query.size(); ++i) {
        const float v = stored[i];
        if (!std::isfinite(v)) {
            return std::nullopt;
        }
        const double sv = static_cast<double>(v);
        const double qv = static_cast<double>(query[i]);
        normSq += sv * sv;
        dot += sv * qv;
    }
    if (normSq <= 0.0) {
        return std::nullopt;
    }
    const double denom = std::sqrt(normSq) * queryNorm;
    const double sim = denom > 0.0 ? dot / denom : 0.0;
    if (!std::isfinite(sim)) {
        return std::nullopt;
    }
    return static_cast<float>(sim);
}

// Lifetime tracing & SQLite retry / JSON helpers (defined in sqlite_vec_schema_conn.cpp)
void trace_vector_db_lifetime(const char* event, const void* self, std::string_view path,
                              sqlite3* db, int rc = SQLITE_OK, int liveStatements = -1);
int count_live_statements(sqlite3* db);

bool beginTransactionWithRetry(sqlite3* db);
bool execWithRetry(sqlite3* db, const char* sql);
int stepWithRetry(sqlite3_stmt* stmt);

std::string serializeMetadata(const std::map<std::string, std::string>& meta);
std::map<std::string, std::string> deserializeMetadata(const std::string& json_str);
std::string serializeStringVector(const std::vector<std::string>& vec);
std::vector<std::string> deserializeStringVector(const std::string& json_str);

} // namespace yams::vector::detail

namespace yams::vector {

// ============================================================================
// SqliteVecBackend::Impl (shared across 4 internal TUs)
//
// Lock Hierarchy Contract:
//   - `mutex_` (shared_mutex) MUST ALWAYS be acquired BEFORE `stmt_mutex_`.
//     Never acquire `mutex_` while holding `stmt_mutex_`.
//   - Writers and index rebuilders hold `std::unique_lock(mutex_)`.
//   - Readers hold `std::shared_lock(mutex_)` and additionally acquire
//     `std::lock_guard(stmt_mutex_)` whenever accessing cached `sqlite3_stmt*`
//     handles.
//   - `*Unlocked` methods require the caller to hold `mutex_` (`unique_lock`
//     for mutators / index builders, `shared_lock` or `unique_lock` for
//     read-only helpers). Legacy exception: `beginBulkLoadUnlocked()` and
//     `finalizeBulkLoadUnlocked()` acquire `unique_lock(mutex_)` internally.
//   - `initialized_` is published with release/acquire so `isInitialized()`
//     never blocks on long-held `unique_lock` index builds.
//   - `ensurePersistenceSchema()` acquires `unique_lock(mutex_)` and delegates
//     to `ensurePersistenceSchemaUnlocked()`, which is called internally by
//     `initialize()` and `createTables()` while already holding
//     `unique_lock(mutex_)`.
// ============================================================================

class SqliteVecBackend::Impl {
public:
    explicit Impl(const Config& config);
    ~Impl();

    // ---- Connection, schema & transaction lifecycle (sqlite_vec_schema_conn.cpp) ----
    /// Get raw SQLite handle (for migration/testing only)
    sqlite3* dbHandle() const;

    bool usesVec0SearchEngine() const;
    bool usesSimeonPqSearchEngine() const;
    bool usesExactSearchEngine() const;

    Result<void> initialize(const std::string& db_path);
    void close();
    bool isInitialized() const noexcept;
    Result<void> createTables(size_t embedding_dim);
    Result<void> ensurePersistenceSchema();
    bool tablesExist() const;
    Result<void> checkpointWal();
    bool releaseIdleMemory();
    Result<void> beginBulkLoad();
    Result<void> finalizeBulkLoad();
    Result<void> beginTransaction();
    Result<void> commitTransaction();
    Result<void> rollbackTransaction();
    std::optional<size_t> getStoredEmbeddingDimension() const;
    Result<void> dropTableGroups(VectorTableGroups groups);
    Result<void> dropTables();

    // ---- Document vector CRUD, scans & stats (sqlite_vec_document_store.cpp) ----
    Result<void> insertVector(const VectorRecord& record);
    Result<void> insertVectorsBatch(const std::vector<VectorRecord>& records);
    Result<void> updateVector(const std::string& chunk_id, const VectorRecord& record);
    Result<void> deleteVector(const std::string& chunk_id);
    Result<void> deleteVectorsByDocument(const std::string& document_hash);
    Result<size_t> countVectorsByDocument(const std::string& document_hash);
    Result<std::optional<VectorRecord>> getVector(const std::string& chunk_id);
    Result<std::map<std::string, VectorRecord>>
    getVectorsBatch(const std::vector<std::string>& chunk_ids);
    Result<std::vector<VectorRecord>> getVectorsByDocument(const std::string& document_hash);
    Result<std::vector<VectorRecord>> getVectorsPage(std::string_view afterDocumentHash,
                                                     std::string_view afterChunkId,
                                                     std::size_t limit);
    Result<std::unordered_map<std::string, VectorRecord>> getDocumentLevelVectorsAll();
    Result<size_t> forEachDocumentLevelVector(const std::function<bool(VectorRecord&&)>& visitor);
    Result<bool> hasEmbedding(const std::string& document_hash);
    Result<std::unordered_set<std::string>> getEmbeddedDocumentHashes();
    Result<std::vector<std::string>> getStaleEmbeddings(const std::string& modelId,
                                                        const std::string& modelVersion);
    Result<std::vector<VectorRecord>> getEmbeddingsByVersion(const std::string& modelVersion,
                                                             size_t limit);
    Result<void> markAsStale(const std::string& chunkId);
    Result<size_t> getVectorCount();
    Result<VectorDatabaseStats> getStats();

    // ---- Entity vector CRUD & search (sqlite_vec_entity_store.cpp) ----
    Result<void> insertEntityVector(const EntityVectorRecord& record);
    Result<void> insertEntityVectorsBatch(const std::vector<EntityVectorRecord>& records);
    Result<void> deleteEntityVectorsByNode(const std::string& node_key);
    Result<void> deleteEntityVectorsByDocument(const std::string& document_hash);
    Result<std::vector<EntityVectorRecord>> getEntityVectorsByNode(const std::string& node_key);
    Result<std::vector<EntityVectorRecord>>
    getEntityVectorsByDocument(const std::string& document_hash);
    Result<std::vector<EntityVectorRecord>>
    searchEntities(const std::vector<float>& query_embedding, const EntitySearchParams& params);
    Result<bool> hasEntityEmbedding(const std::string& node_key);
    Result<size_t> getEntityVectorCount();
    Result<void> markEntityAsStale(const std::string& node_key);

    // ---- ANN index lifecycle & search (sqlite_vec_ann_index.cpp) ----
    std::uint32_t normalizedSimeonPqSubquantizers(size_t dim) const;
    std::string vec0TableName(size_t dim) const;
    void markActiveEngineDimDirtyUnlocked(size_t dim);
    void markActiveEngineDimsDirtyUnlocked(const std::unordered_set<size_t>& dims);
    void adjustQueryDimCountUnlocked(size_t dim, int64_t delta);
    std::optional<sqlite3_int64> sqliteDataVersionUnlocked() const;
    bool loadCurrentGenerationUnlocked(std::uint64_t& generation) const;
    bool stampPersistedBackingStoreUnlocked(detail::SimeonPqIndexState& state) const;
    bool persistedBackingStoreUnchangedUnlocked(const detail::SimeonPqIndexState& state) const;
    bool hasCurrentSimeonPqStateUnlocked(size_t dim) const;
    bool hasReadyCurrentSimeonPqStateUnlocked(size_t dim) const;
    SqliteVecBackend::SimeonPqIndexStats simeonPqIndexStats() const;

    Result<std::vector<VectorRecord>> searchSimilar(
        const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
        const std::optional<std::string>& document_hash,
        const std::unordered_set<std::string>& candidate_hashes,
        const std::map<std::string, std::string>& metadata_filters,
        VectorSearchDiagnostics* diagnostics = nullptr,
        detail::SimeonResultSelection resultSelection = detail::SimeonResultSelection::VectorTopK);

    Result<std::vector<VectorRecord>>
    searchDocumentCandidates(const std::vector<float>& query_embedding, size_t k,
                             float similarity_threshold,
                             const std::unordered_set<std::string>& candidate_hashes,
                             VectorSearchDiagnostics* diagnostics);

    Result<std::vector<VectorRecord>>
    searchExactCandidates(const std::vector<float>& query_embedding, size_t k,
                          float similarity_threshold,
                          const std::unordered_set<std::string>& candidate_hashes,
                          VectorSearchDiagnostics* diagnostics);

    Result<std::vector<VectorRecord>>
    searchAllExactCandidateRows(const std::vector<float>& query_embedding,
                                float similarity_threshold,
                                const std::unordered_set<std::string>& candidate_hashes,
                                VectorSearchDiagnostics* diagnostics);

    Result<std::vector<std::vector<VectorRecord>>>
    searchSimilarBatch(const std::vector<std::vector<float>>& query_embeddings, size_t k,
                       float similarity_threshold, size_t num_threads);

    Result<void> buildIndex();
    Result<void> prepareSearchIndex();
    Result<bool> hasReusablePersistedSearchIndex();
    Result<void> optimize();
    Result<void> persistIndex();

private:
    // ---- Connection / transaction / statement helpers (sqlite_vec_schema_conn.cpp) ----
    Result<void> ensurePersistenceSchemaUnlocked();
    Result<void> requireTransactionOwnerUnlocked(std::string_view operation) const;
    Result<void> checkpointWalUnlocked();
    void prepareStatements();
    void finalizeStatements();
    void finalizeVec0StatementsForDim(size_t dim);
    Result<void> beginBulkLoadUnlocked();
    Result<void> finalizeBulkLoadUnlocked();

    // ---- Entity helpers (sqlite_vec_entity_store.cpp) ----
    Result<void> execEntitySingleKeyWrite(const char* sql, std::string_view key,
                                          std::string_view opName, const char* prepErr,
                                          const char* execErr);
    Result<std::vector<EntityVectorRecord>> queryEntitiesBySingleKey(const char* sql,
                                                                     std::string_view key);
    EntityVectorRecord parseEntityVectorRow(sqlite3_stmt* stmt, bool includeEmbedding = true) const;

    // ---- Document store helpers (sqlite_vec_document_store.cpp) ----
    Result<int64_t> insertVectorUnlocked(const VectorRecord& record);
    Result<void> deleteChunkIdRowUnlocked(const std::string& chunk_id, const char* context);
    std::optional<int64_t> getRowidByChunkIdUnlocked(const std::string& chunk_id);
    std::optional<VectorRecord> getVectorByChunkIdUnlocked(const std::string& chunk_id);
    std::unordered_map<int64_t, VectorRecord>
    getVectorsByRowidsUnlocked(const std::vector<int64_t>& rowids, bool snippetOnly = false) const;
    VectorRecord snippetRecordFromStatement(sqlite3_stmt* stmt) const;
    VectorRecord recordFromStatement(sqlite3_stmt* stmt) const;

    // ---- ANN / vec0 / Simeon PQ / exact search helpers (sqlite_vec_ann_index.cpp) ----
    bool hasLegacyEmbeddingDimRowsUnlocked() const;
    Result<bool> ensureVec0DimReadyForRead(std::shared_lock<std::shared_mutex>& lock, size_t dim);
    template <typename PqBody, typename ExactFallback>
    auto runLinearizedSimeonPqRead(std::shared_lock<std::shared_mutex>& lock, size_t dim,
                                   PqBody&& pqBody, ExactFallback&& exactFallback);
    Result<std::vector<size_t>> queryVectorDimsUnlocked();
    Result<void> ensureVec0TableUnlocked(size_t dim);
    std::optional<std::pair<size_t, std::vector<float>>>
    decodeVectorForDimRowUnlocked(sqlite3_stmt* stmt, size_t dim) const;
    // Defined and instantiated only in sqlite_vec_ann_index.cpp.
    template <typename Visitor> Result<void> scanVectorsForDimUnlocked(size_t dim, Visitor&& visit);
    Result<std::vector<std::pair<size_t, std::vector<float>>>>
    queryVectorsForDimUnlocked(size_t dim, std::optional<size_t> afterRowid = std::nullopt);
    bool loadSimeonRowMetadataUnlocked(size_t dim, std::span<const std::size_t> rowids,
                                       std::vector<std::uint64_t>& keys,
                                       detail::FlatDocumentIndex& documentIndex) const;
    bool appendSimeonRowMetadataUnlocked(size_t dim, std::span<const std::size_t> rowids,
                                         std::size_t indexOffset,
                                         std::optional<std::size_t> afterRowid,
                                         std::vector<std::uint64_t>& keys,
                                         detail::FlatDocumentIndex::PendingBatch& batch) const;
    Result<void> rebuildVec0DimUnlocked(size_t dim);
    Result<void> rebuildVec0IndicesUnlocked(std::optional<size_t> focus_dim = std::nullopt);
    Result<void> ensureVec0ReadyUnlocked(size_t dim);
    Result<void> warmVec0DimUnlocked(size_t dim);
    Result<void> warmVec0IndicesUnlocked();
    Result<void> rebuildSimeonPqDimUnlocked(size_t dim);
    Result<void> rebuildSimeonPqIndicesUnlocked(std::optional<size_t> focus_dim = std::nullopt);
    std::unique_ptr<detail::SimeonPqIndexState>
    readReusablePersistedSimeonPqDimUnlocked(size_t dim);
    bool loadPersistedSimeonPqDimUnlocked(size_t dim);
    Result<void> saveSimeonPqDimUnlocked(size_t dim);
    bool hasReusablePersistedSimeonPqUnlocked(size_t dim);
    bool tryAppendSimeonPqDimUnlocked(size_t dim);
    Result<void> refreshSimeonPqDimUnlocked(size_t dim);
    Result<void> ensureSimeonPqReadyUnlocked(size_t dim);
    Result<std::vector<VectorRecord>> simeonPqSearchUnlocked(
        const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
        const std::unordered_set<std::string>* candidateHashes = nullptr,
        VectorSearchDiagnostics* diagnostics = nullptr,
        detail::SimeonResultSelection resultSelection = detail::SimeonResultSelection::VectorTopK);
    void refreshQueryDimCountsUnlocked();
    Result<std::vector<VectorRecord>> bruteForceSearchUnlocked(
        const std::vector<float>& query_embedding, size_t k, float similarity_threshold,
        const std::optional<std::string>& document_hash,
        const std::unordered_set<std::string>& candidate_hashes,
        const std::map<std::string, std::string>& metadata_filters,
        VectorSearchDiagnostics* diagnostics = nullptr,
        detail::ExactRowSelection rowSelection = detail::ExactRowSelection::TopK);
    Result<std::vector<int64_t>>
    lookupCandidateRowidsUnlocked(size_t queryDim,
                                  const std::unordered_set<std::string>& candidateHashes);
    Result<std::vector<VectorRecord>>
    vec0SearchUnlocked(const std::vector<float>& query_embedding, size_t k,
                       float similarity_threshold,
                       const std::vector<int64_t>* candidateRowids = nullptr);

    Config config_;
    std::string db_path_;
    sqlite3* db_ = nullptr;
    std::atomic<bool> initialized_{false};
    bool in_transaction_ = false;
    std::thread::id transaction_owner_{};

    std::unordered_map<size_t, std::unique_ptr<detail::SimeonPqIndexState>> simeon_pq_indices_;
    detail::DimIndexTracker spq_dims_;
    SqliteVecBackend::SimeonPqIndexStats simeon_pq_stats_; // guarded by mutex_
    std::unordered_map<size_t, size_t> query_dim_counts_;
    detail::DimIndexTracker vec0_dims_;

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
    mutable sqlite3_stmt* stmt_select_generation_ = nullptr;
    mutable sqlite3_stmt* stmt_has_legacy_dim_ = nullptr;
    mutable sqlite3_stmt* stmt_lookup_candidate_rowids_fast_ = nullptr;
    mutable sqlite3_stmt* stmt_lookup_candidate_rowids_legacy_ = nullptr;
    mutable std::unordered_map<std::uint64_t, sqlite3_stmt*> vec0_search_stmts_;
    mutable std::array<sqlite3_stmt*, 8> stmt_search_entities_{};
    mutable sqlite3_stmt* stmt_insert_entity_ = nullptr;
    mutable sqlite3_stmt* stmt_has_entity_ = nullptr;
    mutable sqlite3_stmt* stmt_count_entities_ = nullptr;

    // Thread safety: acquire `mutex_` before `stmt_mutex_`.
    mutable std::shared_mutex mutex_;
    mutable std::mutex stmt_mutex_;
};

} // namespace yams::vector
