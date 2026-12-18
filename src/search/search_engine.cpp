// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/search/search_engine.h>
#include <yams/search/search_engine_v2.h>

#include "directory_prior_internal.h"

#include <spdlog/spdlog.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_execution_context.h>
#include <yams/search/search_tuner.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include "yams/profiling.h"

#include <algorithm>
#include <chrono>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::search {

namespace {

void populateExtensionFacet(SearchResponse& response) {
    if (response.results.empty()) {
        return;
    }
    std::unordered_map<std::string_view, size_t> extCounts;
    for (const auto& r : response.results) {
        std::string_view path = r.document.filePath;
        const auto pos = path.rfind('.');
        std::string_view ext = (pos != std::string_view::npos) ? path.substr(pos) : "no ext";
        extCounts[ext]++;
    }

    std::vector<std::pair<std::string, size_t>> sortedExts;
    sortedExts.reserve(extCounts.size());
    for (auto& kv : extCounts) {
        sortedExts.emplace_back(std::string(kv.first), kv.second);
    }
    std::sort(sortedExts.begin(), sortedExts.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });

    constexpr size_t kMaxFacetValues = 10;
    SearchFacet facet;
    facet.name = "extension";
    facet.displayName = "File Type";
    for (size_t i = 0; i < std::min(sortedExts.size(), kMaxFacetValues); ++i) {
        SearchFacet::FacetValue fv;
        fv.value = sortedExts[i].first;
        fv.display = sortedExts[i].first;
        fv.count = sortedExts[i].second;
        facet.values.push_back(std::move(fv));
    }
    facet.totalValues = sortedExts.size();
    response.facets.push_back(std::move(facet));
}

} // namespace

// ============================================================================
// SearchEngine::Impl
// ============================================================================

class SearchEngine::Impl {
public:
    Impl(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
         std::shared_ptr<vector::VectorDatabase> vectorDb,
         std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
         std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
         const SearchEngineConfig& config)
        : metadataRepo_(std::move(metadataRepo)), vectorDb_(std::move(vectorDb)),
          embeddingGen_(std::move(embeddingGen)), kgStore_(std::move(kgStore)), config_(config) {}

    Result<std::vector<SearchResult>> search(const std::string& query, const SearchParams& params) {
        auto response = searchWithResponse(query, params);
        if (!response) {
            return Error{response.error().code, response.error().message};
        }
        return std::move(response.value().results);
    }

    Result<SearchResponse> searchWithResponse(const std::string& query,
                                              const SearchParams& params) {
        YAMS_ZONE_SCOPED_N("search_engine::execute");
        YAMS_FRAME_MARK();

        const auto startTime = std::chrono::steady_clock::now();
        stats_.totalQueries.fetch_add(1, std::memory_order_relaxed);

        const SearchExecutionContext execCtx = currentSearchExecutionContext();
        if (execCtx.cancellationRequested()) {
            stats_.failedQueries.fetch_add(1, std::memory_order_relaxed);
            return Error{ErrorCode::OperationCancelled, "Search request canceled"};
        }

        std::shared_ptr<const detail::DirectoryPriorIndex> dirPrior;
        if (params.tags.empty() && !params.pathPredicate) {
            dirPrior = getOrRefreshDirectoryPrior();
        }

        auto response =
            executeSearchV2(metadataRepo_, vectorDb_, embeddingGen_, simeonLexical_.get(),
                            crossReranker_, query, config_, params, dirPrior);
        if (!response) {
            stats_.failedQueries.fetch_add(1, std::memory_order_relaxed);
            return response;
        }

        populateExtensionFacet(response.value());

        const auto elapsedMicros = static_cast<uint64_t>(
            std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(
                                     std::chrono::steady_clock::now() - startTime)
                                     .count()));
        const uint64_t completed =
            stats_.successfulQueries.fetch_add(1, std::memory_order_relaxed) + 1;
        const uint64_t totalMicros =
            stats_.totalQueryTimeMicros.fetch_add(elapsedMicros, std::memory_order_relaxed) +
            elapsedMicros;
        stats_.avgQueryTimeMicros.store(totalMicros / completed, std::memory_order_relaxed);

        return response;
    }

    void setConfig(const SearchEngineConfig& config) {
        config_ = config;
        if (tuner_) {
            tuner_->seedRuntimeConfig(config_);
        }
    }

    const SearchEngineConfig& getConfig() const { return config_; }

    Result<bool> prewarmTopologyRouting() { return false; }

    void adoptTopologySnapshotCache(const Impl&) {}

    const SearchEngine::Statistics& getStatistics() const { return stats_; }

    void resetStatistics() {
        stats_.totalQueries.store(0, std::memory_order_relaxed);
        stats_.successfulQueries.store(0, std::memory_order_relaxed);
        stats_.failedQueries.store(0, std::memory_order_relaxed);
        stats_.timedOutQueries.store(0, std::memory_order_relaxed);
        stats_.textQueries.store(0, std::memory_order_relaxed);
        stats_.pathTreeQueries.store(0, std::memory_order_relaxed);
        stats_.kgQueries.store(0, std::memory_order_relaxed);
        stats_.vectorQueries.store(0, std::memory_order_relaxed);
        stats_.entityVectorQueries.store(0, std::memory_order_relaxed);
        stats_.tagQueries.store(0, std::memory_order_relaxed);
        stats_.metadataQueries.store(0, std::memory_order_relaxed);
        stats_.totalQueryTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgQueryTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgTextTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgPathTreeTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgKgTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgVectorTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgEntityVectorTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgTagTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgMetadataTimeMicros.store(0, std::memory_order_relaxed);
        stats_.avgResultsPerQuery.store(0, std::memory_order_relaxed);
        stats_.avgComponentsPerResult.store(0, std::memory_order_relaxed);
    }

    Result<void> healthCheck() {
        if (!metadataRepo_) {
            return Error{ErrorCode::InvalidState, "Metadata repository not initialized"};
        }
        return {};
    }

    void setExecutor(std::optional<boost::asio::any_io_executor> executor) {
        executor_ = std::move(executor);
    }

    void setConceptExtractor(EntityExtractionFunc extractor) {
        conceptExtractor_ = std::move(extractor);
    }

    void setSearchTuner(std::shared_ptr<SearchTuner> tuner) { tuner_ = std::move(tuner); }

    std::shared_ptr<SearchTuner> getSearchTuner() const { return tuner_; }

    void setCrossReranker(SearchEngine::CrossRerankScorer scorer, std::string scoringMode) {
        crossReranker_ = std::move(scorer);
        crossRerankScoringMode_ = crossReranker_ && !scoringMode.empty() ? std::move(scoringMode)
                                                                         : std::string("unknown");
    }

    void setStaticEmbedding(std::shared_ptr<const simeon::StaticEmbedding> table) {
        staticEmbedding_ = std::move(table);
    }

    void setSimeonLexicalBackend(std::unique_ptr<SimeonLexicalBackend> backend) {
        simeonLexical_ = std::shared_ptr<SimeonLexicalBackend>(std::move(backend));
        if (simeonLexical_ && metadataRepo_) {
            auto build = simeonLexical_->buildAsync(metadataRepo_);
            if (!build) {
                spdlog::warn("[simeon-lexical] buildAsync failed: {}", build.error().message);
            }
        }
    }

    void requestShutdown() noexcept {
        if (simeonLexical_) {
            simeonLexical_->requestStop();
        }
    }

    SearchEngine::SimeonLexicalStatus getSimeonLexicalStatus() const {
        SearchEngine::SimeonLexicalStatus status;
        if (!simeonLexical_) {
            return status;
        }
        status.configured = true;
        status.ready = simeonLexical_->ready();
        status.building = simeonLexical_->building();
        status.conceptMiningEnabled = simeonLexical_->concept_mining_enabled();
        if (status.ready && !status.building) {
            status.fragmentGeometryReady = simeonLexical_->fragmentGeometryReady();
            status.docCount = simeonLexical_->doc_count();
            status.conceptCount = simeonLexical_->concept_count();
        }
        return status;
    }

private:
    std::shared_ptr<const detail::DirectoryPriorIndex> getOrRefreshDirectoryPrior() const {
        if (!metadataRepo_ || !config_.enableDirectoryPrior ||
            config_.directoryPriorWeight <= 0.0f) {
            return nullptr;
        }
        const std::uint64_t seq = metadataRepo_->getChangeSequence();
        {
            std::lock_guard<std::mutex> lock(dirPriorMutex_);
            if (dirPriorCache_ && dirPriorCache_->changeSequence == seq) {
                return dirPriorCache_;
            }
        }
        // Build outside dirPriorMutex_ so SQLite reads never block concurrent search threads.
        auto rebuilt = detail::buildDirectoryPriorIndex(*metadataRepo_);
        {
            std::lock_guard<std::mutex> lock(dirPriorMutex_);
            if (!dirPriorCache_ || dirPriorCache_->changeSequence <= rebuilt->changeSequence) {
                dirPriorCache_ = rebuilt;
            }
            return dirPriorCache_;
        }
    }

    std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<vector::VectorDatabase> vectorDb_;
    std::shared_ptr<vector::EmbeddingGenerator> embeddingGen_;
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore_;
    SearchEngineConfig config_;
    mutable SearchEngine::Statistics stats_;
    std::optional<boost::asio::any_io_executor> executor_;
    EntityExtractionFunc conceptExtractor_;
    std::shared_ptr<SearchTuner> tuner_;
    SearchEngine::CrossRerankScorer crossReranker_;
    std::string crossRerankScoringMode_{"unknown"};
    std::shared_ptr<const simeon::StaticEmbedding> staticEmbedding_;
    std::shared_ptr<SimeonLexicalBackend> simeonLexical_;
    mutable std::mutex dirPriorMutex_;
    mutable std::shared_ptr<const detail::DirectoryPriorIndex> dirPriorCache_;
};

// ============================================================================
// SearchEngine Public API
// ============================================================================

SearchEngine::SearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                           std::shared_ptr<vector::VectorDatabase> vectorDb,
                           std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                           std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                           const SearchEngineConfig& config)
    : pImpl_(std::make_unique<Impl>(std::move(metadataRepo), std::move(vectorDb),
                                    std::move(embeddingGen), std::move(kgStore), config)) {}

SearchEngine::SearchEngine(SearchEngine&&) noexcept = default;
SearchEngine& SearchEngine::operator=(SearchEngine&&) noexcept = default;

Result<std::vector<SearchResult>> SearchEngine::search(const std::string& query,
                                                       const SearchParams& params) {
    if (!pImpl_) {
        return Error{ErrorCode::InvalidState, "SearchEngine not initialized"};
    }
    return pImpl_->search(query, params);
}

Result<SearchResponse> SearchEngine::searchWithResponse(const std::string& query,
                                                        const SearchParams& params) {
    if (!pImpl_) {
        return Error{ErrorCode::InvalidState, "SearchEngine not initialized"};
    }
    return pImpl_->searchWithResponse(query, params);
}

void SearchEngine::setConfig(const SearchEngineConfig& config) {
    pImpl_->setConfig(config);
}

const SearchEngineConfig& SearchEngine::getConfig() const {
    return pImpl_->getConfig();
}

Result<bool> SearchEngine::prewarmTopologyRouting() {
    return pImpl_->prewarmTopologyRouting();
}

void SearchEngine::adoptTopologySnapshotCache(const SearchEngine& previous) {
    if (pImpl_ && previous.pImpl_) {
        pImpl_->adoptTopologySnapshotCache(*previous.pImpl_);
    }
}

const SearchEngine::Statistics& SearchEngine::getStatistics() const {
    return pImpl_->getStatistics();
}

void SearchEngine::resetStatistics() {
    pImpl_->resetStatistics();
}

Result<void> SearchEngine::healthCheck() {
    return pImpl_->healthCheck();
}

void SearchEngine::setExecutor(std::optional<boost::asio::any_io_executor> executor) {
    pImpl_->setExecutor(std::move(executor));
}

void SearchEngine::setConceptExtractor(EntityExtractionFunc extractor) {
    pImpl_->setConceptExtractor(std::move(extractor));
}

void SearchEngine::setSimeonLexicalBackend(std::unique_ptr<SimeonLexicalBackend> backend) {
    pImpl_->setSimeonLexicalBackend(std::move(backend));
}

void SearchEngine::setStaticEmbedding(std::shared_ptr<const simeon::StaticEmbedding> table) {
    pImpl_->setStaticEmbedding(std::move(table));
}

void SearchEngine::setCrossReranker(CrossRerankScorer scorer, std::string scoringMode) {
    pImpl_->setCrossReranker(std::move(scorer), std::move(scoringMode));
}

void SearchEngine::setSearchTuner(std::shared_ptr<SearchTuner> tuner) {
    pImpl_->setSearchTuner(std::move(tuner));
}

std::shared_ptr<SearchTuner> SearchEngine::getSearchTuner() const {
    return pImpl_->getSearchTuner();
}

SearchEngine::SimeonLexicalStatus SearchEngine::getSimeonLexicalStatus() const {
    return pImpl_->getSimeonLexicalStatus();
}

void SearchEngine::requestShutdown() noexcept {
    pImpl_->requestShutdown();
}

std::unique_ptr<SearchEngine>
createSearchEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                   std::shared_ptr<vector::VectorDatabase> vectorDb,
                   std::shared_ptr<vector::EmbeddingGenerator> embeddingGen,
                   std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                   const SearchEngineConfig& config) {
    return std::make_unique<SearchEngine>(std::move(metadataRepo), std::move(vectorDb),
                                          std::move(embeddingGen), std::move(kgStore), config);
}

SearchEngine::~SearchEngine() = default;

} // namespace yams::search
