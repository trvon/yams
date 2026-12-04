#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace yams::vector {

enum class EmbeddingLevel { CHUNK, DOCUMENT };

// Lightweight search result shared by vector backends and downstream aggregators.
struct SearchResult {
    std::string id;
    float distance = 0.0f;
    float similarity = 0.0f;
    std::map<std::string, std::string> metadata;

    SearchResult() = default;
    SearchResult(std::string id_, float dist, float sim)
        : id(std::move(id_)), distance(dist), similarity(sim) {}

    bool operator<(const SearchResult& other) const { return distance < other.distance; }
    bool operator>(const SearchResult& other) const { return distance > other.distance; }
};

enum class VectorSearchEngine {
    SimeonPqAdc,
    Vec0L2,
    ExactScan,
};

[[nodiscard]] inline const char* vectorSearchEngineName(VectorSearchEngine engine) {
    switch (engine) {
        case VectorSearchEngine::SimeonPqAdc:
            return "simeon_pq_adc";
        case VectorSearchEngine::Vec0L2:
            return "vec0_l2";
        case VectorSearchEngine::ExactScan:
            return "exact_scan";
    }
    return "unknown";
}

[[nodiscard]] inline std::optional<VectorSearchEngine>
parseVectorSearchEngine(std::string_view raw) {
    // Legacy aliases for engines no longer in the default data plane map to SimeonPqAdc.
    if (raw == "hnsw" || raw == "hnsw_cosine" || raw == "cosine") {
        return VectorSearchEngine::SimeonPqAdc;
    }
    if (raw == "simeon_pq_adc" || raw == "pq_adc" || raw == "simeon_pq" ||
        raw == "compressed_primary") {
        return VectorSearchEngine::SimeonPqAdc;
    }
    if (raw == "vec0" || raw == "vec0_l2" || raw == "l2") {
        return VectorSearchEngine::Vec0L2;
    }
    if (raw == "exact" || raw == "exact_scan" || raw == "brute_force") {
        return VectorSearchEngine::ExactScan;
    }
    return std::nullopt;
}

enum class EntityEmbeddingType { SIGNATURE, DOCUMENTATION, ALIAS, CONTEXT };

struct VectorDatabaseConfig {
    std::string database_path = "vectors.db";
    std::string table_name = "document_embeddings";
    size_t embedding_dim = 0;
    bool create_if_missing = true;
    bool enable_checkpoints = true;
    size_t checkpoint_frequency = 1000;
    size_t max_batch_size = 1000;
    float default_similarity_threshold = 0.35f;
    bool use_in_memory = false;
    VectorSearchEngine search_engine = VectorSearchEngine::SimeonPqAdc;
    bool vec0_phss_enabled = false;
    /// PHSS candidate count for vec0: more candidates → higher recall, proportional latency.
    /// 64 is a safe default for typical 10-50K corpus sizes.
    size_t vec0_phss_candidates = 64;
    /// PQ subquantizers (m). Jégou et al. 2011: subvector dim = embedding_dim / m.
    /// For 1024-dim embeddings, m=32 gives subvector dim=32; m=64→16; m=128→8.
    /// Smaller subvector dims improve recall at proportional memory cost.
    /// m=32 is a balanced default; consider 64 for recall-sensitive workloads.
    size_t simeon_pq_subquantizers = 32;
    /// Centroids per PQ subspace (k). Jégou et al. 2011: k=256 is standard
    /// (exactly 1 byte per subquantizer code).
    size_t simeon_pq_centroids = 256;
    /// Training corpus size for PQ k-means. Standard practice: >> k centroids.
    /// 4096 provides good convergence for typical corpus sizes.
    size_t simeon_pq_train_limit = 4096;
    /// ADC rerank factor: fetch rerank_factor * k candidates from the compressed scan,
    /// score them exactly, then return the exact top-k. Factor 2 is the conservative
    /// product default; re-run vector_pq_rerank_quality before changing it.
    size_t simeon_pq_rerank_factor = 2;
    /// Insert-only changes append to the trained PQ index until it has grown past
    /// trained_rows * (1 + ratio); then the next refresh retrains the codebook.
    double simeon_pq_incremental_growth_ratio = 0.5;
    uint64_t simeon_pq_seed = 0xC0FFEE5EED5EEDC0ULL;
    bool suppress_search_index_builds = false;
    /// Optional SQLite page cache size in KiB (applied as PRAGMA cache_size = -N).
    /// When unset, SqliteVecBackend uses its desktop default (-16384 = 16 MiB).
    std::optional<int> sqlite_cache_size_kb;
    /// Optional SQLite WAL auto-checkpoint threshold in pages.
    std::optional<int> sqlite_wal_autocheckpoint_pages;
    /// Optional SQLite journal_size_limit in bytes.
    std::optional<int64_t> sqlite_journal_size_limit_bytes;
};

struct VectorRecord {
    std::string chunk_id;
    std::string document_hash;
    std::vector<float> embedding;
    std::string content;
    size_t start_offset = 0;
    size_t end_offset = 0;
    std::map<std::string, std::string> metadata;
    std::chrono::system_clock::time_point created_at;
    float relevance_score = 0.0f;
    std::string model_id;
    std::string model_version;
    uint32_t embedding_version = 1;
    std::string content_hash_at_embedding;
    std::chrono::system_clock::time_point embedded_at;
    bool is_stale = false;
    size_t embedding_dim = 0;
    EmbeddingLevel level = EmbeddingLevel::CHUNK;
    std::vector<std::string> source_chunk_ids;
    std::string parent_document_hash;
    std::vector<std::string> child_document_hashes;

    VectorRecord() = default;

    VectorRecord(std::string chunk_id_param, std::string document_hash_param,
                 std::vector<float> embedding_param, std::string content_param)
        : chunk_id(std::move(chunk_id_param)), document_hash(std::move(document_hash_param)),
          embedding(std::move(embedding_param)), content(std::move(content_param)),
          created_at(std::chrono::system_clock::now()) {}

    VectorRecord(const VectorRecord&) = default;
    VectorRecord(VectorRecord&&) = default;
    VectorRecord& operator=(const VectorRecord&) = default;
    VectorRecord& operator=(VectorRecord&&) = default;
};

struct EntityVectorRecord {
    int64_t rowid = 0;
    std::string node_key;
    EntityEmbeddingType embedding_type = EntityEmbeddingType::SIGNATURE;
    std::vector<float> embedding;
    std::string content;
    std::string model_id;
    std::string model_version;
    std::chrono::system_clock::time_point embedded_at;
    bool is_stale = false;
    float relevance_score = 0.0f;
    std::string node_type;
    std::string qualified_name;
    std::string file_path;
    std::string document_hash;

    EntityVectorRecord() = default;

    EntityVectorRecord(std::string node_key_param, EntityEmbeddingType type,
                       std::vector<float> embedding_param, std::string content_param)
        : node_key(std::move(node_key_param)), embedding_type(type),
          embedding(std::move(embedding_param)), content(std::move(content_param)),
          embedded_at(std::chrono::system_clock::now()) {}

    EntityVectorRecord(const EntityVectorRecord&) = default;
    EntityVectorRecord(EntityVectorRecord&&) = default;
    EntityVectorRecord& operator=(const EntityVectorRecord&) = default;
    EntityVectorRecord& operator=(EntityVectorRecord&&) = default;
};

struct EntitySearchParams {
    size_t k = 10;
    float similarity_threshold = 0.5f;
    std::optional<EntityEmbeddingType> embedding_type;
    std::optional<std::string> node_type;
    std::optional<std::string> document_hash;
    bool include_embeddings = false;
};

/// Per-call backend work counters. A zero is meaningful only when its matching
/// `*Observed` flag is true; ANN libraries do not always expose internal work.
struct VectorSearchDiagnostics {
    /// Number of samples merged by the search pipeline (zero for a backend sample).
    size_t accumulatedSamples = 0;
    size_t documentRefillAttempts = 0;
    bool usedAnn = false;
    bool usedExactScan = false;
    bool usedCandidateIndexCache = false;
    bool collectVisitedDocumentHashes = false;
    /// Input request hint: materialize only search-snippet fields (chunk_id, document_hash,
    /// truncated content, level), skipping embedding blobs and metadata JSON.
    bool searchSnippetOnly = false;
    /// Input request hint: deduplicate unfiltered ANN selection by document_hash inside the
    /// index so a single pass returns up to k unique documents.
    bool deduplicateByDocument = false;
    bool rowsVisitedObserved = false;
    bool exactDistanceEvaluationsObserved = false;
    bool annCandidateBudgetObserved = false;
    size_t rowsVisited = 0;
    size_t exactDistanceEvaluations = 0;
    size_t annCandidateBudget = 0;
    size_t candidateLookupCount = 0;
    size_t candidateIndexPayloadBytes = 0;
    size_t materializedRows = 0;
    size_t returnedRows = 0;
    std::unordered_set<std::string> visitedDocumentHashes;
    std::uint64_t candidateLookupNanoseconds = 0;
    std::uint64_t candidateProjectionNanoseconds = 0;
    std::uint64_t pqLutNanoseconds = 0;
    std::uint64_t adcScoringNanoseconds = 0;
    std::uint64_t topKSelectionNanoseconds = 0;
    std::uint64_t resultMaterializationNanoseconds = 0;
    std::uint64_t exactRerankNanoseconds = 0;
};

/// Controls how an explicit candidate-document set is evaluated. BackendDefault lets the selected
/// engine use its native filtered-search path. Exact exhaustively scores the candidate set but
/// retains only the requested number of vector rows. ExactDocumentComplete returns every valid row
/// for exact controls that must aggregate and truncate at the document boundary. DocumentTopK asks
/// a supporting backend to retain one best row per candidate document before applying k.
enum class CandidateFilterMode {
    BackendDefault,
    Exact,
    ExactDocumentComplete,
    DocumentTopK,
};

struct VectorSearchParams {
    size_t k = 10;
    float similarity_threshold = 0.7f;
    std::optional<std::string> document_hash;
    std::unordered_set<std::string> candidate_hashes;
    std::map<std::string, std::string> metadata_filters;
    CandidateFilterMode candidate_filter_mode = CandidateFilterMode::BackendDefault;
    bool include_embeddings = false;
    bool search_snippet_only = false;
    bool deduplicate_by_document = false;
    VectorSearchDiagnostics* diagnostics = nullptr;
};

struct VectorDatabaseStats {
    size_t total_vectors = 0;
    size_t total_documents = 0;
    double avg_embedding_magnitude = 0.0;
    size_t index_size_bytes = 0;
    std::chrono::system_clock::time_point last_optimized;
};

namespace utils {

[[nodiscard]] inline std::string entityEmbeddingTypeToString(EntityEmbeddingType type) {
    switch (type) {
        case EntityEmbeddingType::SIGNATURE:
            return "signature";
        case EntityEmbeddingType::DOCUMENTATION:
            return "documentation";
        case EntityEmbeddingType::ALIAS:
            return "alias";
        case EntityEmbeddingType::CONTEXT:
            return "context";
    }
    return "unknown";
}

[[nodiscard]] inline EntityEmbeddingType stringToEntityEmbeddingType(const std::string& str) {
    if (str == "signature") {
        return EntityEmbeddingType::SIGNATURE;
    }
    if (str == "documentation") {
        return EntityEmbeddingType::DOCUMENTATION;
    }
    if (str == "alias") {
        return EntityEmbeddingType::ALIAS;
    }
    if (str == "context") {
        return EntityEmbeddingType::CONTEXT;
    }
    return EntityEmbeddingType::SIGNATURE;
}

} // namespace utils

} // namespace yams::vector
