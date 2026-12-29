#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <yams/core/types.h>
#include <yams/vector/vector_backend.h>

// Forward declarations for sqlite-vec-cpp types
struct sqlite3;

namespace yams::vector {

/// Vector table groups that share an embedding dimension and are dropped as a unit.
struct VectorTableGroups {
    /// `vectors` plus its derived per-dimension vec0 and legacy HNSW tables.
    bool vectors = false;
    /// `entity_vectors`.
    bool entityVectors = false;
    /// `simeon_pq_meta` + `simeon_pq_codes`.
    bool simeonPq = false;

    bool any() const noexcept { return vectors || entityVectors || simeonPq; }
    static VectorTableGroups all() noexcept { return {true, true, true}; }
};

/**
 * @brief SQLite-vec backend implementation using sqlite-vec-cpp
 *
 * Search engines: SimeonPqAdc (default, Product-Quantized ADC) or Vec0L2
 * (sqlite-vec native vec0 virtual table with L2 distance). HNSW has been
 * removed from the daemon data plane.
 *
 * Schema:
 *   vectors: rowid, chunk_id, document_hash, embedding, content, metadata, ...
 *   vectors_simeon_pq_*: PQ codebook/codes for SimeonPqAdc.
 *   vectors_vec0_*: sqlite-vec virtual-table shadow tables for Vec0L2.
 */
class SqliteVecBackend : public IVectorBackend,
                         public IEmbeddingLifecycleStore,
                         public IDiagnosticVectorStore,
                         public IDocumentCandidateVectorStore,
                         public IExactCandidateVectorStore,
                         public IAllExactCandidateVectorStore {
public:
    /// Statistics for orphan cleanup operations
    struct OrphanCleanupStats {
        std::size_t metadata_removed = 0;
        std::size_t embeddings_removed = 0;
        std::size_t metadata_backfilled = 0;
    };

    /// Maintenance counters for the in-memory Simeon PQ index (all dims).
    struct SimeonPqIndexStats {
        std::uint64_t full_builds = 0;         ///< codebook trainings with a full re-encode
        std::uint64_t incremental_appends = 0; ///< insert-only refreshes (encode new rows)
        std::uint64_t appended_vectors = 0;    ///< rows encoded by incremental refreshes
        std::uint64_t last_full_build_ms = 0;  ///< wall time of the most recent full build
    };

    /// Configuration for backend
    struct Config {
        size_t embedding_dim = 1024;       ///< Embedding dimensions
        float compaction_threshold = 0.2f; ///< Compact when >20% deleted
        size_t filter_candidate_chunks_per_doc =
            10; ///< Estimated chunks per document for filtering
        VectorSearchEngine search_engine = VectorSearchEngine::SimeonPqAdc;
        bool vec0_phss_enabled = false;
        size_t vec0_phss_candidates = 64;
        std::string vec0_quantization = "none"; ///< "none", "lvq8", "lvq4", "rabitq"
        size_t vec0_rerank_factor = 0;          ///< 0 = vec0 default
        size_t vec0_ef_search = 0;              ///< 0 = vec0 default
        /// PQ subquantizers. Jégou et al. 2011: subvector-dim=dim/m. At 1024d,
        /// m=32 gives subdim=32 → ~50% recall@10 (benchmarks). Literature
        /// suggests subdim 8-16 for recall-sensitive apps. Consider m=64 (subdim=16)
        /// or m=96 (subdim≈10.7) at higher memory cost.
        size_t simeon_pq_subquantizers = 32;
        /// Centroids per subspace. Jégou et al 2011: k=256 is standard (1 byte/code).
        size_t simeon_pq_centroids = 256;
        /// Training corpus size limit (>> k). 4096 provides good convergence.
        size_t simeon_pq_train_limit = 4096;
        /// ADC rerank factor: fetch rerank_factor * k candidates from the
        /// compressed scan, score them exactly, return the exact top-k.
        /// Factor 2 is the conservative product default. Re-run the
        /// decision-grade vector_pq_rerank_quality plan before changing it.
        size_t simeon_pq_rerank_factor = 2;
        /// Inserts since the last codebook training are encoded with the existing
        /// codebook and appended. Once the index has grown past
        /// trained_rows * (1 + ratio), the next refresh retrains instead so the
        /// codebook follows the corpus. Updates and deletes always retrain.
        double simeon_pq_incremental_growth_ratio = 0.5;
        uint64_t simeon_pq_seed = 0xC0FFEE5EED5EEDC0ULL;
        bool suppress_search_index_builds =
            false; ///< Profiling mode: avoid vec0/SPQ rebuild allocation churn
        std::optional<int> sqlite_cache_size_kb;
        std::optional<int> sqlite_wal_autocheckpoint_pages;
        std::optional<int64_t> sqlite_journal_size_limit_bytes;
    };

    SqliteVecBackend();
    explicit SqliteVecBackend(const Config& config);
    ~SqliteVecBackend() override;

    // Non-copyable, movable
    SqliteVecBackend(const SqliteVecBackend&) = delete;
    SqliteVecBackend& operator=(const SqliteVecBackend&) = delete;
    SqliteVecBackend(SqliteVecBackend&&) noexcept;
    SqliteVecBackend& operator=(SqliteVecBackend&&) noexcept;

    // ==================== IVectorBackend Interface ====================

    Result<void> initialize(const std::string& db_path) override;
    void close() override;
    bool isInitialized() const override;

    /// Get raw SQLite handle (for migration/testing only)
    sqlite3* getDbHandle() const;

    Result<void> createTables(size_t embedding_dim) override;
    bool tablesExist() const override;

    Result<void> insertVector(const VectorRecord& record) override;
    Result<void> insertVectorsBatch(const std::vector<VectorRecord>& records) override;
    Result<void> updateVector(const std::string& chunk_id, const VectorRecord& record) override;

    Result<void> deleteVector(const std::string& chunk_id) override;
    Result<void> deleteVectorsByDocument(const std::string& document_hash) override;
    Result<size_t> countVectorsByDocument(const std::string& document_hash) override;

    Result<std::vector<VectorRecord>>
    searchSimilar(const std::vector<float>& query_embedding, size_t k,
                  float similarity_threshold = 0.0f,
                  const std::optional<std::string>& document_hash = std::nullopt,
                  const std::unordered_set<std::string>& candidate_hashes = {},
                  const std::map<std::string, std::string>& metadata_filters = {}) override;

    Result<std::vector<VectorRecord>>
    searchSimilarWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                 float similarity_threshold,
                                 const std::optional<std::string>& document_hash,
                                 const std::unordered_set<std::string>& candidate_hashes,
                                 const std::map<std::string, std::string>& metadata_filters,
                                 VectorSearchDiagnostics& diagnostics) override;

    Result<std::vector<VectorRecord>>
    searchDocumentCandidatesWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                            float similarity_threshold,
                                            const std::unordered_set<std::string>& candidate_hashes,
                                            VectorSearchDiagnostics& diagnostics) override;

    Result<std::vector<VectorRecord>>
    searchExactCandidatesWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                         float similarity_threshold,
                                         const std::unordered_set<std::string>& candidate_hashes,
                                         VectorSearchDiagnostics& diagnostics) override;

    Result<std::vector<VectorRecord>> searchAllExactCandidateRowsWithDiagnostics(
        const std::vector<float>& query_embedding, float similarity_threshold,
        const std::unordered_set<std::string>& candidate_hashes,
        VectorSearchDiagnostics& diagnostics) override;

    Result<std::vector<std::vector<VectorRecord>>>
    searchSimilarBatch(const std::vector<std::vector<float>>& query_embeddings, size_t k,
                       float similarity_threshold = 0.0f, size_t num_threads = 0) override;

    Result<std::optional<VectorRecord>> getVector(const std::string& chunk_id) override;
    Result<std::map<std::string, VectorRecord>>
    getVectorsBatch(const std::vector<std::string>& chunk_ids) override;
    Result<std::vector<VectorRecord>>
    getVectorsByDocument(const std::string& document_hash) override;
    Result<std::vector<VectorRecord>> getVectorsPage(std::string_view afterDocumentHash,
                                                     std::string_view afterChunkId,
                                                     std::size_t limit) override;
    Result<std::unordered_map<std::string, VectorRecord>> getDocumentLevelVectorsAll() override;
    Result<size_t>
    forEachDocumentLevelVector(const std::function<bool(VectorRecord&&)>& visitor) override;

    Result<bool> hasEmbedding(const std::string& document_hash) override;
    Result<std::unordered_set<std::string>> getEmbeddedDocumentHashes() override;
    Result<std::vector<std::string>> getStaleEmbeddings(const std::string& modelId,
                                                        const std::string& modelVersion) override;
    Result<std::vector<VectorRecord>> getEmbeddingsByVersion(const std::string& modelVersion,
                                                             size_t limit) override;
    Result<void> markAsStale(const std::string& chunkId) override;
    Result<size_t> getVectorCount() override;
    Result<VectorDatabaseStats> getStats() override;

    Result<void> buildIndex() override;
    Result<void> prepareSearchIndex() override;
    Result<bool> hasReusablePersistedSearchIndex() override;
    Result<void> optimize() override;
    Result<void> persistIndex() override;

    Result<void> beginTransaction() override;
    Result<void> commitTransaction() override;
    Result<void> rollbackTransaction() override;

    // ==================== Entity Vector Operations ====================

    Result<void> insertEntityVector(const EntityVectorRecord& record) override;
    Result<void> insertEntityVectorsBatch(const std::vector<EntityVectorRecord>& records) override;
    Result<void> deleteEntityVectorsByNode(const std::string& node_key) override;
    Result<void> deleteEntityVectorsByDocument(const std::string& document_hash) override;
    Result<std::vector<EntityVectorRecord>>
    searchEntities(const std::vector<float>& query_embedding,
                   const EntitySearchParams& params = {}) override;
    Result<std::vector<EntityVectorRecord>>
    getEntityVectorsByNode(const std::string& node_key) override;
    Result<std::vector<EntityVectorRecord>>
    getEntityVectorsByDocument(const std::string& document_hash) override;
    Result<bool> hasEntityEmbedding(const std::string& node_key) override;
    Result<size_t> getEntityVectorCount() override;
    Result<void> markEntityAsStale(const std::string& node_key) override;

    // ==================== Backend-specific helpers ====================

    /// Return the embedding dimension from config/schema
    std::optional<size_t> getStoredEmbeddingDimension() const;

    /// Drop vector tables (safe when reinitializing). Same as dropTableGroups(all()).
    Result<void> dropTables();

    /// Drop only the selected table groups, in one transaction (a failure keeps the previous
    /// schema). Dropping the vectors group bumps vector_index_generation (generation and
    /// structural_generation). Call createTables() afterwards to recreate the dropped tables.
    Result<void> dropTableGroups(VectorTableGroups groups);

    /// Checkpoint vectors.db WAL to reclaim disk space
    Result<void> checkpointWal();

    /// Release idle SQLite page cache memory (best-effort, non-blocking).
    bool releaseIdleMemory();

    /// Defer index load/build/checkpoint work during bulk vector regeneration.
    Result<void> beginBulkLoad();

    /// Finish deferred work after bulk vector regeneration and persist the index.
    Result<void> finalizeBulkLoad();

    /// No-op for V2 schema (unified table has no rowid sync issues)
    Result<void> ensureEmbeddingRowIdColumn();

    /// Self-heal: create simeon_pq_meta + simeon_pq_codes if missing.
    /// Idempotent (CREATE TABLE IF NOT EXISTS). Required for legacy
    /// vectors.db files predating the PQ persistence schema.
    Result<void> ensurePersistenceSchema();

    /// No-op for V2 schema (unified table has no orphans)
    Result<OrphanCleanupStats> cleanupOrphanRows();

    /// Snapshot of the Simeon PQ index maintenance counters.
    SimeonPqIndexStats simeonPqIndexStats() const;

    /// Explicitly ensure sqlite-vec module is loaded (for doctor command)
    Result<void> ensureVecLoaded();

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::vector
