#pragma once

#include <yams/core/types.h>
#include <yams/search/query_concept_extractor.h>
#include <yams/search/search_models.h>
#include <yams/search/search_statistics.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

#include <boost/asio/any_io_executor.hpp>

namespace simeon {
class StaticEmbedding;
}

namespace yams::metadata {
class MetadataRepository;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::vector {
class EmbeddingGenerator;
class VectorDatabase;
} // namespace yams::vector

namespace yams::search {

class SearchTuner;
class SimeonLexicalBackend;
struct CorpusSearchProfile;
enum class QueryIntent;

namespace detail {
struct DirectoryPriorIndex;
}

/// Single scored candidate emitted by one retrieval leg (FTS5, Simeon, or dense vector).
struct SearchLegCandidate {
    std::int64_t documentId = 0;
    std::string documentHash;
    metadata::DocumentInfo document;
    std::string snippet;
    /// Positive raw score (higher is better).
    double rawScore = 0.0;
};

/// Result of per-query min-max normalization on a single retrieval leg.
struct NormalizedLegScores {
    std::vector<double> scores;
    double minRaw = 0.0;
    double maxRaw = 0.0;
};

/// Output of Stage 2 convex fusion (candidates + QPP / alpha diagnostics).
struct SearchFusionOutput {
    std::vector<SearchResult> results;
    double priorAlpha = 0.90;
    double effectiveAlpha = 0.90;
    double lexQppConfidence = 0.0;
    double semQppConfidence = 0.0;
};

/// Per-query min-max normalize positive raw scores to [0, 1].
/// - Empty -> empty.
/// - Flat (max == min): 1.0 when raw > 0, else 0.0.
/// - Non-finite raw scores clamp to 0.0.
[[nodiscard]] NormalizedLegScores
normalizeLegScores(const std::vector<SearchLegCandidate>& candidates);

/// Fuse up to two lexical sub-legs (FTS5 + Simeon) and one dense vector leg via
/// corpus-calibrated + QPP-adaptive convex fusion (Bruch et al., TOIS 2024; Roitman et al.,
/// WWW 2024):
///   lex(d)   = (1 - beta) * norm_fts(d) + beta * norm_simeon(d)   (when both non-empty)
///   score(d) = alpha_eff * lex(d) + (1 - alpha_eff) * norm_sem(d) (when both lex & sem non-empty)
/// Applies SearchParams hard filters, sorts with the bucketed lexical tie-break comparator,
/// and returns the full filtered sorted list (caller slices after optional Stage 3 rerank).
[[nodiscard]] SearchFusionOutput
fuseSearchCandidates(const std::vector<SearchLegCandidate>& ftsCandidates,
                     const std::vector<SearchLegCandidate>& simeonCandidates,
                     const std::vector<SearchLegCandidate>& vectorCandidates, QueryIntent intent,
                     const CorpusSearchProfile& profile, const SearchEngineConfig::V2Config& config,
                     const SearchParams& params,
                     const std::unordered_set<std::string>* allowedHashes = nullptr);

/// Stage 3 top-K rerank blend: min-max normalizes `rerankScores` over the leading
/// `min(rerankTopK, results.size())` items, convex-blends with `rerankBlend`, and re-sorts
/// only that top-K window with the bucketed lexical tie-break comparator.
void applyStage3Rerank(std::vector<SearchResult>& results, std::span<const float> rerankScores,
                       float rerankBlend, bool enableLexicalTieBreak, float lexicalTieBreakEpsilon);

/// Execute the Stage 1 + Stage 2 (+ optional Stage 3) search pipeline.
[[nodiscard]] Result<SearchResponse> executeSearch(
    const std::shared_ptr<metadata::MetadataRepository>& metadataRepo,
    const std::shared_ptr<vector::VectorDatabase>& vectorDb,
    const std::shared_ptr<vector::EmbeddingGenerator>& embeddingGen,
    SimeonLexicalBackend* simeonLexical,
    const std::function<Result<std::vector<float>>(const std::string&,
                                                   const std::vector<std::string>&)>& crossReranker,
    const std::string& query, const SearchEngineConfig& config, const SearchParams& params,
    const std::shared_ptr<const detail::DirectoryPriorIndex>& directoryPrior = nullptr);

class SearchEngine {
public:
    using CrossRerankScorer = std::function<Result<std::vector<float>>(
        const std::string& query, const std::vector<std::string>& documents)>;

    struct SimeonLexicalStatus {
        bool configured{false};
        bool ready{false};
        bool building{false};
        bool fragmentGeometryReady{false};
        bool conceptMiningEnabled{false};
        std::size_t docCount{0};
        std::size_t conceptCount{0};
    };

    explicit SearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                          std::shared_ptr<vector::VectorDatabase> vectorDb,
                          std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                          std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                          const SearchEngineConfig& config = {});

    ~SearchEngine();

    SearchEngine(const SearchEngine&) = delete;
    SearchEngine& operator=(const SearchEngine&) = delete;
    SearchEngine(SearchEngine&&) noexcept;
    SearchEngine& operator=(SearchEngine&&) noexcept;

    Result<std::vector<SearchResult>> search(const std::string& query,
                                             const SearchParams& params = {});
    Result<SearchResponse> searchWithResponse(const std::string& query,
                                              const SearchParams& params = {});

    void setConfig(const SearchEngineConfig& config);
    const SearchEngineConfig& getConfig() const;

    using Statistics = SearchEngineStatistics;

    const Statistics& getStatistics() const;
    void resetStatistics();
    Result<void> healthCheck();
    /// Load the latest topology routing snapshot and build its route index now, with the
    /// options a routed query uses, so the first routed query after startup or a topology
    /// rebuild does not build it inline. Blocks for the build; call it off the query path.
    /// Returns false when routing is disabled or no snapshot is published.
    Result<bool> prewarmTopologyRouting();
    /// Share the resident topology routing snapshot cache from a prior engine instance
    /// when both engines point at the same metadata repository and KG store, avoiding a
    /// redundant route-index rebuild on SearchEngine swap.
    void adoptTopologySnapshotCache(const SearchEngine& previous);
    void setExecutor(std::optional<boost::asio::any_io_executor> executor);
    void setConceptExtractor(EntityExtractionFunc extractor);
    void setSearchTuner(std::shared_ptr<SearchTuner> tuner);
    void setSimeonLexicalBackend(std::unique_ptr<SimeonLexicalBackend> backend);
    /// @param scoringMode label reported as the `cross_rerank_scoring_mode` debug stat; callers
    ///        that resolve the scorer's mode outside SearchEngineConfig must pass it here.
    void setCrossReranker(CrossRerankScorer scorer, std::string scoringMode = {});
    /// Static-embedding table for the deep rerank's semantic term (nullptr disables it).
    void setStaticEmbedding(std::shared_ptr<const simeon::StaticEmbedding> table);
    std::shared_ptr<SearchTuner> getSearchTuner() const;
    SimeonLexicalStatus getSimeonLexicalStatus() const;
    /// Ask background work owned by the engine (the simeon-lexical index build) to stop at its
    /// next checkpoint. Queries keep working; used when the daemon begins shutting down so engine
    /// destruction does not wait on a corpus scan.
    void requestShutdown() noexcept;

private:
    class Impl;
    std::unique_ptr<Impl> pImpl_;
};

std::unique_ptr<SearchEngine>
createSearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                   std::shared_ptr<vector::VectorDatabase> vectorDb,
                   std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                   std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                   const SearchEngineConfig& config = {});

} // namespace yams::search
