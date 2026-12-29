#pragma once

#include <functional>
#include <map>
#include <memory>
#include <optional> // IWYU pragma: keep
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <yams/core/types.h>
#include <yams/vector/vector_types.h>

namespace yams::vector {

/**
 * @brief Narrow interface for vector storage CRUD, search, and lifecycle.
 *
 * Separated from the monolithic IVectorBackend so backends can implement
 * only the surfaces they actually support. Index lifecycle, entity vectors,
 * and quantizer persistence each have their own narrow contracts.
 */
class IVectorStore {
public:
    virtual ~IVectorStore() = default;

    // ---- lifecycle --------------------------------------------------------
    virtual Result<void> initialize(const std::string& db_path) = 0;
    virtual void close() = 0;
    virtual bool isInitialized() const = 0;

    // ---- schema -----------------------------------------------------------
    virtual Result<void> createTables(size_t embedding_dim) = 0;
    virtual bool tablesExist() const = 0;

    // ---- CRUD -------------------------------------------------------------
    virtual Result<void> insertVector(const VectorRecord& record) = 0;
    virtual Result<void> insertVectorsBatch(const std::vector<VectorRecord>& records) = 0;
    virtual Result<void> updateVector(const std::string& chunk_id, const VectorRecord& record) = 0;
    virtual Result<void> deleteVector(const std::string& chunk_id) = 0;
    virtual Result<void> deleteVectorsByDocument(const std::string& document_hash) = 0;

    // ---- search -----------------------------------------------------------
    virtual Result<std::vector<VectorRecord>>
    searchSimilar(const std::vector<float>& query_embedding, size_t k,
                  float similarity_threshold = 0.0f,
                  const std::optional<std::string>& document_hash = std::nullopt,
                  const std::unordered_set<std::string>& candidate_hashes = {},
                  const std::map<std::string, std::string>& metadata_filters = {}) = 0;

    virtual Result<std::vector<std::vector<VectorRecord>>>
    searchSimilarBatch(const std::vector<std::vector<float>>& query_embeddings, size_t k,
                       float similarity_threshold = 0.0f, size_t num_threads = 0) = 0;

    // ---- retrieval --------------------------------------------------------
    virtual Result<std::optional<VectorRecord>> getVector(const std::string& chunk_id) = 0;
    virtual Result<std::map<std::string, VectorRecord>>
    getVectorsBatch(const std::vector<std::string>& chunk_ids) = 0;
    virtual Result<std::vector<VectorRecord>>
    getVectorsByDocument(const std::string& document_hash) = 0;
    virtual Result<size_t> countVectorsByDocument(const std::string& document_hash) {
        auto vectors = getVectorsByDocument(document_hash);
        if (!vectors) {
            return vectors.error();
        }
        return vectors.value().size();
    }
    // Cursor-paged vector reads. This is a capability, not a requirement: it is deliberately not
    // pure so that adding it did not break every existing in-tree and downstream IVectorStore
    // implementation. Backends that support paging override it; the default reports NotSupported,
    // matching the compatibility pattern used for IStorageBackend::listPage.
    virtual Result<std::vector<VectorRecord>> getVectorsPage(std::string_view afterDocumentHash,
                                                             std::string_view afterChunkId,
                                                             std::size_t limit) {
        (void)afterDocumentHash;
        (void)afterChunkId;
        (void)limit;
        return Error{ErrorCode::NotSupported,
                     "vector paging is not supported by this vector store"};
    }
    virtual Result<std::unordered_map<std::string, VectorRecord>> getDocumentLevelVectorsAll() = 0;
    virtual Result<size_t>
    forEachDocumentLevelVector(const std::function<bool(VectorRecord&&)>& visitor) = 0;

    // ---- existence checks -------------------------------------------------
    virtual Result<bool> hasEmbedding(const std::string& document_hash) = 0;
    virtual Result<std::unordered_set<std::string>> getEmbeddedDocumentHashes() = 0;

    // ---- stats ------------------------------------------------------------
    virtual Result<size_t> getVectorCount() = 0;
    virtual Result<VectorDatabaseStats> getStats() = 0;

    // ---- transactions -----------------------------------------------------
    virtual Result<void> beginTransaction() = 0;
    virtual Result<void> commitTransaction() = 0;
    virtual Result<void> rollbackTransaction() = 0;
};

/// Optional lifecycle capability for stores that persist embedding recipe metadata.
/// Keeping it separate from IVectorStore avoids forcing non-SQL backends to emulate
/// version/staleness semantics they do not support.
class IEmbeddingLifecycleStore {
public:
    virtual ~IEmbeddingLifecycleStore() = default;

    virtual Result<std::vector<std::string>>
    getStaleEmbeddings(const std::string& modelId, const std::string& modelVersion) = 0;
    virtual Result<std::vector<VectorRecord>>
    getEmbeddingsByVersion(const std::string& modelVersion, size_t limit) = 0;
    virtual Result<void> markAsStale(const std::string& chunkId) = 0;
};

/// Optional per-call diagnostics seam. Backends implement this when they can
/// report work without global counters or cross-request races.
class IDiagnosticVectorStore {
public:
    virtual ~IDiagnosticVectorStore() = default;
    virtual Result<std::vector<VectorRecord>>
    searchSimilarWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                 float similarity_threshold,
                                 const std::optional<std::string>& document_hash,
                                 const std::unordered_set<std::string>& candidate_hashes,
                                 const std::map<std::string, std::string>& metadata_filters,
                                 VectorSearchDiagnostics& diagnostics) = 0;
};

/// Optional backend-native document candidate scoring. This keeps document-budget semantics
/// explicit without changing the vector-row contract of ordinary nearest-neighbor search.
class IDocumentCandidateVectorStore {
public:
    virtual ~IDocumentCandidateVectorStore() = default;
    virtual Result<std::vector<VectorRecord>>
    searchDocumentCandidatesWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                            float similarity_threshold,
                                            const std::unordered_set<std::string>& candidate_hashes,
                                            VectorSearchDiagnostics& diagnostics) = 0;
};

/// Optional explicit exhaustive candidate-scoring seam. Keeping this separate from searchSimilar
/// prevents filtered ANN backends from silently changing exact rerank/control semantics.
class IExactCandidateVectorStore {
public:
    virtual ~IExactCandidateVectorStore() = default;
    virtual Result<std::vector<VectorRecord>>
    searchExactCandidatesWithDiagnostics(const std::vector<float>& query_embedding, size_t k,
                                         float similarity_threshold,
                                         const std::unordered_set<std::string>& candidate_hashes,
                                         VectorSearchDiagnostics& diagnostics) = 0;
};

class IAllExactCandidateVectorStore {
public:
    virtual ~IAllExactCandidateVectorStore() = default;
    virtual Result<std::vector<VectorRecord>> searchAllExactCandidateRowsWithDiagnostics(
        const std::vector<float>& query_embedding, float similarity_threshold,
        const std::unordered_set<std::string>& candidate_hashes,
        VectorSearchDiagnostics& diagnostics) = 0;
};

} // namespace yams::vector
