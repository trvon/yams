#include "embedding_derivation_policy.h"
#include "embedding_input_selection.h"
#include "embedding_job_split.h"
#include "embedding_memory_accounting.h"
#include "semantic_graph_candidate_policy.h"
#include "startup_work_policy.h"
#include <yams/daemon/components/EmbeddingService.h>
#include <yams/daemon/components/WriteCoordinator.h>

#include <spdlog/spdlog.h>
#include <yams/config/config_helpers.h>
#include <yams/core/assert.hpp>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/profiling.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <exception>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <nlohmann/json.hpp>
#include <fmt/format.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/api/content_store.h>
#include <yams/core/types.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/resource/gpu_info.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/daemon/resource/OnnxConcurrencyRegistry.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/vector/document_chunker.h>
#include <yams/vector/vector_database.h>

namespace yams {
namespace daemon {

EmbeddingService::EmbeddingService(std::shared_ptr<api::IContentStore> store,
                                   std::shared_ptr<metadata::MetadataRepository> meta,
                                   WorkCoordinator* coordinator, EmbeddingServiceConfig config)
    : config_(std::move(config)), effectiveConfig_(resolveConcurrencyPolicy(config_)),
      store_(std::move(store)), meta_(std::move(meta)), coordinator_(coordinator),
      strand_(coordinator_->makeStrand()) {}

EmbeddingService::~EmbeddingService() {
    EmbeddingService::shutdown();
}

namespace {
// Prepared payload retained per dispatched job. Chosen to keep selected chunk text small
// relative to the document-count cap's worst case; provider workspace is separate and not
// covered.
constexpr std::size_t kDefaultPreparedPayloadBytes = static_cast<std::size_t>(64) * 1024 * 1024;
} // namespace

EffectiveEmbeddingServiceConfig
EmbeddingService::resolveConcurrencyPolicy(const EmbeddingServiceConfig& config) {
    if (config.coremlUnifiedConcurrency > 0) {
        return EffectiveEmbeddingServiceConfig{config.coremlUnifiedConcurrency,
                                               config.coremlUnifiedConcurrencySource.empty()
                                                   ? std::string{"typed:explicit"}
                                                   : config.coremlUnifiedConcurrencySource};
    }

    const auto compatibility = yams::config::read_env_size("YAMS_EMBED_COREML_SAFE_CONCURRENCY");
    if (compatibility.value && *compatibility.value > 0) {
        return EffectiveEmbeddingServiceConfig{*compatibility.value,
                                               "environment:YAMS_EMBED_COREML_SAFE_CONCURRENCY"};
    }
    return {};
}

EffectiveEmbeddingServiceConfig EmbeddingService::effectiveConcurrencyPolicy() const {
    return effectiveConfig_;
}

Result<void> EmbeddingService::initialize() {
    YAMS_ZONE_SCOPED_N("Embedding::initialize");
    const std::size_t capacity = TuneAdvisor::embedJobChannelCapacity();
    auto channel = InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", capacity);
    std::atomic_store_explicit(&embedChannel_, channel, std::memory_order_release);

    if (!channel) {
        return Error{ErrorCode::InvalidOperation,
                     "Failed to create embedding channel on InternalBus"};
    }

    spdlog::info("EmbeddingService: initialized with channel capacity {}", capacity);
    return Result<void>();
}

void EmbeddingService::start() {
    YAMS_ZONE_SCOPED_N("Embedding::start");
    pollerRunning_.store(false, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(inferTrackerMutex_);
        activeInferSubBatches_.clear();
    }
    {
        std::lock_guard lock(stageActivityMutex_);
        stop_.store(false, std::memory_order_release);
        const bool acquiredActivity = !stageActivityPublished_;
        if (acquiredActivity) {
            stageActivityToken_ =
                TuneAdvisor::acquirePostIngestStageActivity(TuneAdvisor::PostIngestStage::Embed);
            stageActivityPublished_ = true;
        }
        try {
            coordinator_->spawnDetached(strand_, channelPoller());
        } catch (...) {
            if (acquiredActivity) {
                TuneAdvisor::releasePostIngestStageActivity(TuneAdvisor::PostIngestStage::Embed,
                                                            stageActivityToken_);
                stageActivityPublished_ = false;
                stageActivityToken_ = 0;
                stop_.store(true, std::memory_order_release);
            }
            throw;
        }
    }
    spdlog::info("EmbeddingService: started channel poller");
}

void EmbeddingService::recordPhaseTiming(std::string_view phase,
                                         std::chrono::steady_clock::time_point start) {
    auto sink = std::atomic_load_explicit(&phaseTimingSink_, std::memory_order_acquire);
    if (!sink) {
        return;
    }

    const auto elapsed = std::chrono::steady_clock::now() - start;
    const auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
    const auto nonNegativeUs = static_cast<std::uint64_t>(std::max<std::int64_t>(0, elapsedUs));
    try {
        sink->record(phase, nonNegativeUs);
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Instrumentation must never affect embedding or semantic-graph work.
    }
}

void EmbeddingService::enqueueRepairStatusUpdate(
    std::vector<std::string> hashes, metadata::RepairStatus status, std::string source,
    std::vector<metadata::EmbeddingDerivationToken> tokens) {
    // Without an attempt identity this job has no authority to overwrite repair state.
    if (hashes.empty() || !meta_ || tokens.empty()) {
        return;
    }
    if (auto* coord = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr) {
        auto batch = std::make_unique<WriteBatch>();
        batch->source = source.empty() ? "EmbeddingService::repairStatus" : std::move(source);
        batch->ops.emplace_back(UpdateRepairStatusOp{{}, status, std::move(tokens)});
        coord->enqueue(std::move(batch));
        return;
    }
    spdlog::warn("EmbeddingService: WriteCoordinator unavailable; dropping {} repair-status "
                 "updates from {}",
                 hashes.size(), source);
}

void EmbeddingService::shutdown() {
    YAMS_ZONE_SCOPED_N("Embedding::shutdown");
    bool alreadyStopped = false;
    bool hadPoller = false;
    {
        std::lock_guard lock(stageActivityMutex_);
        alreadyStopped = stop_.exchange(true, std::memory_order_acq_rel);
        hadPoller = stageActivityPublished_;
        if (stageActivityPublished_) {
            TuneAdvisor::releasePostIngestStageActivity(TuneAdvisor::PostIngestStage::Embed,
                                                        stageActivityToken_);
            stageActivityPublished_ = false;
            stageActivityToken_ = 0;
        }
    }
    if (alreadyStopped) {
        return;
    }
    spdlog::info("EmbeddingService: shutting down (processed={}, failed={}, inFlight={})",
                 processed_.load(), failed_.load(), inFlight_.load());

    // Best-effort: clear queued jobs promptly so shutdown focuses on already-running work.
    // This runs on the service strand to avoid races with channelPoller's pendingJobs_ access.
    try {
        // Without start(), there is no strand-owned work to drain. In particular, do not
        // leave a closure capturing this queued on a coordinator that may start later.
        if (hadPoller) {
            std::promise<void> drainDone;
            auto drainFuture = drainDone.get_future();
            boost::asio::post(strand_, [this, done = std::move(drainDone)]() mutable {
                std::size_t droppedDocs = 0;
                std::size_t droppedJobs = 0;
                try {
                    for (const auto& pending : pendingJobs_) {
                        droppedDocs += pending.hashes.size();
                        ++droppedJobs;
                    }
                    pendingJobs_.clear();

                    auto channel =
                        std::atomic_load_explicit(&embedChannel_, std::memory_order_acquire);
                    InternalEventBus::EmbedJob queued;
                    while (channel && channel->try_pop(queued)) {
                        droppedDocs += queued.hashes.size();
                        ++droppedJobs;
                    }

                    pendingApprox_.store(0, std::memory_order_relaxed);
                    if (droppedDocs > 0) {
                        failed_.fetch_add(droppedDocs, std::memory_order_relaxed);
                        InternalEventBus::instance().incEmbedDropped(droppedDocs);
                        spdlog::info("EmbeddingService: dropped queued embed jobs={} "
                                     "docs={} during shutdown",
                                     droppedJobs, droppedDocs);
                    }
                } catch (const std::exception& e) {
                    spdlog::debug("EmbeddingService shutdown queue drain failed: {}", e.what());
                } catch (...) {
                    spdlog::debug("EmbeddingService shutdown queue drain failed");
                }
                lifecycleCv_.notify_all();
                try {
                    done.set_value();
                } catch (const std::exception& e) {
                    spdlog::debug("EmbeddingService shutdown promise settlement failed: {}",
                                  e.what());
                } catch (...) {
                    spdlog::debug("EmbeddingService shutdown promise settlement failed");
                }
            });
            (void)drainFuture.wait_for(std::chrono::milliseconds(1500));
        }
    } catch (const std::exception& e) {
        spdlog::debug("EmbeddingService shutdown drain setup failed: {}", e.what());
    } catch (...) {
        spdlog::debug("EmbeddingService shutdown drain setup failed");
    }

    std::chrono::milliseconds maxWait{30000};
    if (auto configured = yams::config::read_env_milliseconds("YAMS_EMBED_SHUTDOWN_WAIT_MS").value;
        configured && configured->count() > 0) {
        maxWait = *configured;
    }

    const auto deadline = std::chrono::steady_clock::now() + maxWait;
    {
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        lifecycleCv_.wait_until(lock, deadline, [&]() {
            return !pollerRunning_.load(std::memory_order_acquire) &&
                   inFlight_.load(std::memory_order_acquire) == 0;
        });
    }

    const auto channel = std::atomic_load_explicit(&embedChannel_, std::memory_order_acquire);
    const auto channelQueued = channel ? channel->size_approx() : 0;
    const auto pendingApprox = pendingApprox_.load(std::memory_order_relaxed);
    const auto inFlight = inFlight_.load(std::memory_order_relaxed);
    const auto pollerRunning = pollerRunning_.load(std::memory_order_relaxed);
    const auto inferActive = activeInferSubBatches();
    const auto inferOldestMs = inferOldestActiveMs();
    std::string lastModel;
    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        lastModel = lastDispatchedModel_;
    }

    if (pollerRunning || inFlight > 0) {
        spdlog::warn("EmbeddingService: shutdown timeout (poller_running={} inFlight={} pending={} "
                     "channel_queued={} infer_active={} infer_oldest_ms={} last_model='{}')",
                     pollerRunning ? 1 : 0, inFlight, pendingApprox, channelQueued, inferActive,
                     inferOldestMs, lastModel.empty() ? "<default>" : lastModel);
    } else {
        spdlog::info("EmbeddingService: shutdown complete (pending={} channel_queued={} "
                     "infer_active={} infer_oldest_ms={} last_model='{}')",
                     pendingApprox, channelQueued, inferActive, inferOldestMs,
                     lastModel.empty() ? "<default>" : lastModel);
    }
    {
        std::lock_guard<std::mutex> lock(semanticCorpusMutex_);
        semanticCorpusCache_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(semanticNodeIdCacheMutex_);
        semanticNodeIdCache_.clear();
    }
    {
        std::lock_guard<std::mutex> lock(semanticGraphPendingMutex_);
        semanticGraphPendingByModel_.clear();
    }
}

void EmbeddingService::setProviders(
    std::function<std::shared_ptr<IModelProvider>()> providerGetter,
    std::function<std::string()> modelNameGetter,
    std::function<std::shared_ptr<yams::vector::VectorDatabase>()> dbGetter,
    std::function<std::shared_ptr<metadata::KnowledgeGraphStore>()> kgGetter,
    std::function<Result<std::string>(const std::string&,
                                      std::function<void(const ModelLoadEvent&)>)>
        ensureModelReady) {
    getModelProvider_ = std::move(providerGetter);
    getPreferredModel_ = std::move(modelNameGetter);
    getVectorDatabase_ = std::move(dbGetter);
    getKgStore_ = std::move(kgGetter);
    ensureModelReady_ = std::move(ensureModelReady);
}

void EmbeddingService::setEmbeddingsCommittedCallback(
    std::function<void(const std::vector<std::string>&)> cb) {
    embeddingsCommittedCallback_ = std::move(cb);
}

void EmbeddingService::setSemanticNeighborsBackfilledCallback(
    std::function<void(const std::vector<std::string>&)> cb) {
    semanticNeighborsBackfilledCallback_ = std::move(cb);
}

bool EmbeddingService::semanticBackfillEligible(bool daemonIdle) const {
    if (!daemonIdle || stop_.load(std::memory_order_acquire) || !getStartupState_) {
        return false;
    }
    return embed::startupMaintenanceEligible(getStartupState_(),
                                             stop_.load(std::memory_order_acquire), daemonIdle);
}

std::size_t EmbeddingService::queuedJobs() const {
    YAMS_ZONE_SCOPED_N("Embedding::queuedJobs");
    const auto chPtr = std::atomic_load_explicit(&embedChannel_, std::memory_order_acquire);
    const std::size_t ch = chPtr ? chPtr->size_approx() : 0;
    const std::size_t pending = this->pendingApprox_.load(std::memory_order_relaxed);
    return ch + pending;
}

std::size_t EmbeddingService::inFlightJobs() const {
    YAMS_ZONE_SCOPED_N("Embedding::inFlightJobs");
    return inFlight_.load();
}

std::size_t EmbeddingService::activeInferSubBatches() const {
    YAMS_ZONE_SCOPED_N("Embedding::activeInferSubBatches");
    std::lock_guard<std::mutex> lock(inferTrackerMutex_);
    return activeInferSubBatches_.size();
}

uint64_t EmbeddingService::inferSubBatchStartedCount() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferSubBatchStartedCount");
    return inferSubBatchStarted_.load(std::memory_order_relaxed);
}

uint64_t EmbeddingService::inferSubBatchCompletedCount() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferSubBatchCompletedCount");
    return inferSubBatchCompleted_.load(std::memory_order_relaxed);
}

uint64_t EmbeddingService::inferSubBatchLastDurationMs() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferSubBatchLastDurationMs");
    return inferSubBatchLastDurationMs_.load(std::memory_order_relaxed);
}

uint64_t EmbeddingService::inferSubBatchMaxDurationMs() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferSubBatchMaxDurationMs");
    return inferSubBatchMaxDurationMs_.load(std::memory_order_relaxed);
}

uint64_t EmbeddingService::inferSubBatchWarnCount() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferSubBatchWarnCount");
    return inferSubBatchWarnCount_.load(std::memory_order_relaxed);
}

uint64_t EmbeddingService::inferOldestActiveMs() const {
    YAMS_ZONE_SCOPED_N("Embedding::inferOldestActiveMs");
    std::lock_guard<std::mutex> lock(inferTrackerMutex_);
    if (activeInferSubBatches_.empty()) {
        return 0;
    }
    const auto now = std::chrono::steady_clock::now();
    auto oldest = now;
    for (const auto& [_, started] : activeInferSubBatches_) {
        if (started < oldest) {
            oldest = started;
        }
    }
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - oldest).count());
}

void EmbeddingService::updateSemanticNeighborGraph(
    const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
    const std::shared_ptr<yams::vector::VectorDatabase>& vdb, const std::string& modelName,
    const std::vector<std::pair<std::string, std::string>>& sourceDocuments, bool sourceAllCorpus) {
    const std::lock_guard lock(semanticGraphMutationMutex_);
    updateSemanticNeighborGraphUnlocked(kgStore, vdb, modelName, sourceDocuments, sourceAllCorpus);
}

void EmbeddingService::updateSemanticNeighborGraphUnlocked(
    const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
    const std::shared_ptr<yams::vector::VectorDatabase>& vdb, const std::string& modelName,
    const std::vector<std::pair<std::string, std::string>>& sourceDocuments, bool sourceAllCorpus,
    std::vector<std::string>* linkedSources) {
    if (!kgStore || !vdb || (!sourceAllCorpus && sourceDocuments.empty())) {
        return;
    }

    // Product default was 4 and left most docs as degree-0, so graph expansion
    // at search time almost always fell back to medoid anchors. 8 keeps the
    // graph sparse enough for CC purity while covering more query seeds.
    constexpr std::size_t kDefaultSemanticNeighborTopK = 8;
    const auto semanticTopK = []() {
        if (const auto env = yams::config::getenv_optional("YAMS_GRAPH_SEMANTIC_TOPK")) {
            try {
                return static_cast<size_t>(std::max(1, std::stoi(*env)));
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_GRAPH_SEMANTIC_TOPK: {}", e.what());
            }
        }
        return kDefaultSemanticNeighborTopK;
    }();
    const auto explicitSemanticThreshold = []() -> std::optional<float> {
        if (const auto env = yams::config::getenv_optional("YAMS_GRAPH_SEMANTIC_THRESHOLD")) {
            try {
                return embed::semanticExplicitThreshold(std::stof(*env));
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_GRAPH_SEMANTIC_THRESHOLD: {}", e.what());
            }
        }
        return std::nullopt;
    }();

    const auto inverseNorm = embed::semanticInverseNorm;
    const auto cosineSimilarity = embed::semanticCosineSimilarity;

    struct CorpusVector {
        std::string hash;
        std::string filePath;
        std::vector<float> embedding;
        float invNorm{0.0f};
    };

    std::unordered_map<std::string, std::string> requestedSourcePaths;
    if (!sourceAllCorpus) {
        requestedSourcePaths.reserve(sourceDocuments.size());
        for (const auto& [hash, filePath] : sourceDocuments) {
            if (!hash.empty()) {
                requestedSourcePaths.emplace(hash, filePath);
            }
        }
        if (requestedSourcePaths.empty()) {
            return;
        }
    }

    if (!sourceAllCorpus) {
        struct SourceDoc {
            std::string hash;
            std::string filePath;
            std::vector<float> embedding;
            float invNorm{0.0f};
        };
        struct StreamNeighborScore {
            std::string hash;
            float similarity{0.0f};
        };
        auto isBetterStreamNeighbor = [](const StreamNeighborScore& left,
                                         const StreamNeighborScore& right) {
            if (left.similarity != right.similarity) {
                return left.similarity > right.similarity;
            }
            return left.hash < right.hash;
        };
        auto isWorseStreamNeighbor = [&](const StreamNeighborScore& left,
                                         const StreamNeighborScore& right) {
            return isBetterStreamNeighbor(right, left);
        };

        std::vector<SourceDoc> sources;
        sources.reserve(requestedSourcePaths.size());
        const auto tSourceLoad = std::chrono::steady_clock::now();
        for (const auto& [hash, requestedPath] : requestedSourcePaths) {
            auto records = vdb->getVectorsByDocument(hash);
            auto recordIt = std::find_if(
                records.begin(), records.end(), [](const yams::vector::VectorRecord& r) {
                    return r.level == yams::vector::EmbeddingLevel::DOCUMENT &&
                           !r.document_hash.empty() && !r.embedding.empty();
                });
            if (recordIt == records.end()) {
                recordIt = std::find_if(records.begin(), records.end(),
                                        [](const yams::vector::VectorRecord& r) {
                                            return !r.document_hash.empty() && !r.embedding.empty();
                                        });
            }
            if (recordIt == records.end()) {
                continue;
            }
            std::string filePath = requestedPath;
            if (filePath.empty()) {
                if (auto it = recordIt->metadata.find("path"); it != recordIt->metadata.end()) {
                    filePath = it->second;
                }
            }
            auto embedding = std::move(recordIt->embedding);
            const float inv = inverseNorm(embedding);
            if (inv <= 0.0f) {
                continue;
            }
            sources.push_back(
                SourceDoc{recordIt->document_hash, std::move(filePath), std::move(embedding), inv});
        }
        recordPhaseTiming("semantic_source_load", tSourceLoad);
        if (sources.empty()) {
            spdlog::debug("EmbeddingService: semantic graph skipped; no source document "
                          "embeddings found (requested={})",
                          requestedSourcePaths.size());
            return;
        }

        std::vector<CorpusVector> cachedCorpus;
        {
            const auto tCorpusSnapshot = std::chrono::steady_clock::now();
            std::lock_guard<std::mutex> lock(semanticCorpusMutex_);
            for (const auto& source : sources) {
                semanticCorpusCache_[source.hash] = SemanticCorpusEntry{
                    source.hash, source.filePath, source.embedding, source.invNorm};
            }
            cachedCorpus.reserve(semanticCorpusCache_.size());
            for (const auto& [_, entry] : semanticCorpusCache_) {
                if (entry.hash.empty() || entry.embedding.empty() || entry.invNorm <= 0.0f) {
                    continue;
                }
                cachedCorpus.push_back(
                    CorpusVector{entry.hash, entry.filePath, entry.embedding, entry.invNorm});
            }
            recordPhaseTiming("semantic_corpus_snapshot", tCorpusSnapshot);
        }

        std::vector<std::vector<StreamNeighborScore>> topBySource(sources.size());
        for (auto& top : topBySource) {
            top.reserve(semanticTopK);
        }

        std::size_t candidateDocs = 0;
        std::size_t similarityPairCount = 0;
        std::size_t candidateNeighborCount = 0;

        const bool useHnswOverride = []() {
            if (const auto env = yams::config::getenv_optional("YAMS_GRAPH_SEMANTIC_USE_HNSW");
                env && !env->empty()) {
                if ((*env)[0] == '0' || (*env)[0] == 'f' || (*env)[0] == 'F' || (*env)[0] == 'n' ||
                    (*env)[0] == 'N') {
                    return false;
                }
            }
            return true;
        }();
        const auto candidateCorpusSize = std::max<std::size_t>(cachedCorpus.size(), sources.size());
        constexpr std::size_t kExactPairBudget = 250'000;
        const bool exactMicroBatch = sources.size() * candidateCorpusSize <= kExactPairBudget;
        const bool useHnsw = useHnswOverride && !exactMicroBatch;

        const auto tPairScoring = std::chrono::steady_clock::now();
        if (useHnsw) {
            const std::size_t hnswK = std::max<std::size_t>(8, semanticTopK * 4);
            const float searchThreshold = explicitSemanticThreshold.value_or(0.0f);
            std::vector<std::vector<float>> queries;
            queries.reserve(sources.size());
            for (const auto& source : sources) {
                queries.push_back(source.embedding);
            }
            yams::vector::VectorSearchParams params;
            params.k = hnswK;
            params.similarity_threshold = searchThreshold;
            params.include_embeddings = false;
            auto hitBatches = vdb->searchSimilarBatch(queries, params);
            if (hitBatches.size() != sources.size()) {
                hitBatches.clear();
                hitBatches.reserve(sources.size());
                for (const auto& source : sources) {
                    hitBatches.push_back(vdb->searchSimilar(source.embedding, params));
                }
            }
            for (std::size_t i = 0; i < sources.size(); ++i) {
                const auto& source = sources[i];
                const auto& hits = hitBatches[i];
                similarityPairCount += hits.size();

                // Dedupe by document_hash; preserve the best per-doc score.
                std::unordered_map<std::string, float> bestPerDoc;
                bestPerDoc.reserve(hits.size());
                for (const auto& hit : hits) {
                    if (hit.document_hash.empty() || hit.document_hash == source.hash) {
                        continue;
                    }
                    auto [it, inserted] =
                        bestPerDoc.try_emplace(hit.document_hash, hit.relevance_score);
                    if (!inserted && hit.relevance_score > it->second) {
                        it->second = hit.relevance_score;
                    }
                }
                candidateNeighborCount += bestPerDoc.size();

                auto& topNeighbors = topBySource[i];
                topNeighbors.reserve(bestPerDoc.size());
                for (auto& [hash, sim] : bestPerDoc) {
                    topNeighbors.push_back(StreamNeighborScore{hash, sim});
                }
                std::sort(topNeighbors.begin(), topNeighbors.end(), isBetterStreamNeighbor);
                if (topNeighbors.size() > semanticTopK) {
                    topNeighbors.resize(semanticTopK);
                }
            }
            candidateDocs = candidateNeighborCount;
        } else {
            for (const auto& candidateDoc : cachedCorpus) {
                if (candidateDoc.hash.empty() || candidateDoc.embedding.empty()) {
                    continue;
                }
                ++candidateDocs;
                for (std::size_t i = 0; i < sources.size(); ++i) {
                    const auto& source = sources[i];
                    if (candidateDoc.hash == source.hash) {
                        continue;
                    }
                    ++similarityPairCount;
                    const float similarity =
                        cosineSimilarity(source.embedding, source.invNorm, candidateDoc.embedding,
                                         candidateDoc.invNorm);
                    if (explicitSemanticThreshold.has_value()) {
                        if (similarity < *explicitSemanticThreshold) {
                            continue;
                        }
                    } else if (similarity <= 0.0f) {
                        continue;
                    }
                    ++candidateNeighborCount;

                    StreamNeighborScore candidate{candidateDoc.hash, similarity};
                    auto& topNeighbors = topBySource[i];
                    if (topNeighbors.size() < semanticTopK) {
                        topNeighbors.push_back(std::move(candidate));
                        continue;
                    }
                    auto worst = std::min_element(
                        topNeighbors.begin(), topNeighbors.end(),
                        [&](const auto& a, const auto& b) { return isWorseStreamNeighbor(a, b); });
                    if (worst != topNeighbors.end() && isBetterStreamNeighbor(candidate, *worst)) {
                        *worst = std::move(candidate);
                    }
                }
            }
        }
        recordPhaseTiming("semantic_pair_scoring", tPairScoring);

        std::size_t retainedNeighbors = 0;
        for (const auto& neighbors : topBySource) {
            retainedNeighbors += neighbors.size();
        }
        const embed::SemanticGraphCandidateCounts candidateCounts{
            sources.size(), candidateDocs, candidateNeighborCount, retainedNeighbors};
        if (!candidateCounts.hasGraphWork()) {
            return;
        }

        std::vector<std::string> nodeKeys;
        nodeKeys.reserve(candidateCounts.nodeCapacity());
        std::unordered_set<std::string> seenNodeKeys;
        seenNodeKeys.reserve(candidateCounts.nodeCapacity());
        auto rememberNodeKey = [&](const std::string& hash) {
            if (hash.empty()) {
                return;
            }
            std::string key = "doc:" + hash;
            if (seenNodeKeys.insert(key).second) {
                nodeKeys.push_back(std::move(key));
            }
        };
        for (const auto& source : sources) {
            rememberNodeKey(source.hash);
        }
        for (const auto& topNeighbors : topBySource) {
            for (const auto& neighbor : topNeighbors) {
                rememberNodeKey(neighbor.hash);
            }
        }

        std::unordered_map<std::string, std::optional<std::int64_t>> nodeIdCache;
        nodeIdCache.reserve(nodeKeys.size());
        std::vector<std::string> missingNodeKeys;
        missingNodeKeys.reserve(nodeKeys.size());
        const auto tNodeLookup = std::chrono::steady_clock::now();
        {
            std::lock_guard<std::mutex> lock(semanticNodeIdCacheMutex_);
            for (const auto& key : nodeKeys) {
                auto cached = semanticNodeIdCache_.find(key);
                if (cached != semanticNodeIdCache_.end()) {
                    nodeIdCache.emplace(key, cached->second);
                } else {
                    missingNodeKeys.push_back(key);
                }
            }
        }
        if (!missingNodeKeys.empty()) {
            auto nodesResult = kgStore->getNodesByKeys(missingNodeKeys);
            if (nodesResult) {
                std::unordered_set<std::string> foundKeys;
                foundKeys.reserve(nodesResult.value().size());
                {
                    std::lock_guard<std::mutex> lock(semanticNodeIdCacheMutex_);
                    for (const auto& node : nodesResult.value()) {
                        nodeIdCache.emplace(node.nodeKey, node.id);
                        semanticNodeIdCache_[node.nodeKey] = node.id;
                        foundKeys.insert(node.nodeKey);
                    }
                    for (const auto& key : missingNodeKeys) {
                        if (!foundKeys.contains(key)) {
                            nodeIdCache.emplace(key, std::nullopt);
                        }
                    }
                }
            } else {
                spdlog::warn("EmbeddingService: batch node lookup for semantic graph failed: {}",
                             nodesResult.error().message);
            }
        }
        recordPhaseTiming("semantic_node_lookup", tNodeLookup);
        auto resolveDocNodeId = [&](const std::string& hash) -> std::optional<std::int64_t> {
            const std::string key = "doc:" + hash;
            auto cached = nodeIdCache.find(key);
            if (cached != nodeIdCache.end()) {
                return cached->second;
            }
            auto node = kgStore->getNodeByKey(key);
            if (node && node.value().has_value()) {
                nodeIdCache.emplace(key, node.value()->id);
                {
                    std::lock_guard<std::mutex> lock(semanticNodeIdCacheMutex_);
                    semanticNodeIdCache_[key] = node.value()->id;
                }
                return node.value()->id;
            }
            nodeIdCache.emplace(key, std::nullopt);
            return std::nullopt;
        };

        std::size_t missingSrcNodeCount = 0;
        std::size_t missingDstNodeCount = 0;
        float minEffectiveThreshold = 1.0f;
        float maxEffectiveThreshold = 0.0f;
        // Edges point from a document to each of its k nearest neighbours and are not
        // mirrored: a reverse edge exists only when the pair is mutual, which is what
        // topology's reciprocalOnly filtering and graph reciprocity measure.
        std::vector<metadata::KGEdge> semanticEdges;
        semanticEdges.reserve(sources.size() * semanticTopK);
        const auto nowSecs = std::chrono::duration_cast<std::chrono::seconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count();

        const auto tEdgeBuild = std::chrono::steady_clock::now();
        for (std::size_t sourceIdx = 0; sourceIdx < sources.size(); ++sourceIdx) {
            const auto& source = sources[sourceIdx];
            semanticDocsProcessed_.fetch_add(1, std::memory_order_relaxed);
            auto srcNodeId = resolveDocNodeId(source.hash);
            if (!srcNodeId.has_value()) {
                ++missingSrcNodeCount;
                continue;
            }
            auto& topNeighbors = topBySource[sourceIdx];
            if (topNeighbors.empty()) {
                continue;
            }
            std::sort(topNeighbors.begin(), topNeighbors.end(), isBetterStreamNeighbor);
            const float effectiveThreshold =
                explicitSemanticThreshold.value_or(topNeighbors.back().similarity);
            minEffectiveThreshold = std::min(minEffectiveThreshold, effectiveThreshold);
            maxEffectiveThreshold = std::max(maxEffectiveThreshold, effectiveThreshold);

            size_t kept = 0;
            for (const auto& neighbor : topNeighbors) {
                if (kept >= semanticTopK || neighbor.similarity < effectiveThreshold) {
                    break;
                }
                auto dstNodeId = resolveDocNodeId(neighbor.hash);
                if (!dstNodeId.has_value()) {
                    ++missingDstNodeCount;
                    continue;
                }

                if (linkedSources && kept == 0) {
                    linkedSources->push_back(source.hash);
                }
                metadata::KGEdge edge;
                edge.srcNodeId = *srcNodeId;
                edge.dstNodeId = *dstNodeId;
                edge.relation = "semantic_neighbor";
                edge.weight = std::clamp(neighbor.similarity, effectiveThreshold, 1.0f);
                edge.createdTime = nowSecs;
                nlohmann::json props;
                props["source"] = "embedding_service";
                props["source_file"] = source.filePath;
                props["document_hash"] = source.hash;
                props["neighbor_hash"] = neighbor.hash;
                props["model"] = modelName;
                props["similarity"] = neighbor.similarity;
                props["rank"] = kept + 1;
                props["layer"] = "semantic";
                edge.properties = props.dump();
                semanticEdges.push_back(std::move(edge));

                ++kept;
            }
        }
        recordPhaseTiming("semantic_edge_build", tEdgeBuild);

        if (semanticEdges.empty()) {
            spdlog::debug(
                "EmbeddingService: streaming semantic neighbor graph produced no edges "
                "(processed_docs={} candidate_docs={} similarity_pairs={} candidate_neighbors={} "
                "missing_src_nodes={} missing_dst_nodes={} threshold_mode={} threshold_min={} "
                "threshold_max={} topk={})",
                sources.size(), candidateDocs, similarityPairCount, candidateNeighborCount,
                missingSrcNodeCount, missingDstNodeCount,
                explicitSemanticThreshold.has_value() ? "explicit" : "adaptive",
                minEffectiveThreshold, maxEffectiveThreshold, semanticTopK);
            return;
        }

        const auto tEdgeUpsert = std::chrono::steady_clock::now();
        if (auto* coord = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "EmbeddingService::semanticNeighborStream";
            const auto enqueuedCount = semanticEdges.size();
            batch->ops.emplace_back(AddEdgesOp{std::move(semanticEdges), /*unique=*/true});
            coord->enqueue(std::move(batch));
            recordPhaseTiming("semantic_edge_upsert", tEdgeUpsert);
            semanticEdgesCreated_.fetch_add(enqueuedCount, std::memory_order_relaxed);
            spdlog::debug(
                "EmbeddingService: streaming semantic neighbor graph added {} edges "
                "(processed_docs={} candidate_docs={} similarity_pairs={} candidate_neighbors={} "
                "missing_src_nodes={} missing_dst_nodes={} threshold_mode={} threshold_min={} "
                "threshold_max={} topk={})",
                enqueuedCount, sources.size(), candidateDocs, similarityPairCount,
                candidateNeighborCount, missingSrcNodeCount, missingDstNodeCount,
                explicitSemanticThreshold.has_value() ? "explicit" : "adaptive",
                minEffectiveThreshold, maxEffectiveThreshold, semanticTopK);
            return;
        }
        recordPhaseTiming("semantic_edge_upsert", tEdgeUpsert);
        semanticUpdateErrors_.fetch_add(1, std::memory_order_relaxed);
        spdlog::warn("EmbeddingService: WriteCoordinator unavailable; dropping {} streaming "
                     "semantic_neighbor edges",
                     semanticEdges.size());
    }

    std::vector<CorpusVector> corpus;
    corpus.reserve(sourceAllCorpus ? 256u
                                   : std::max<std::size_t>(sourceDocuments.size() * 4u, 16u));
    std::unordered_set<std::string> corpusHashes;
    corpusHashes.reserve(sourceAllCorpus ? 256u
                                         : std::max<std::size_t>(sourceDocuments.size() * 8u, 32u));

    const auto tCorpusStream = std::chrono::steady_clock::now();
    auto streamResult = vdb->forEachDocumentLevelVector([&](yams::vector::VectorRecord&& record) {
        if (record.document_hash.empty() || record.embedding.empty()) {
            return true;
        }
        if (!corpusHashes.insert(record.document_hash).second) {
            return true;
        }
        std::string filePath;
        if (auto it = record.metadata.find("path"); it != record.metadata.end()) {
            filePath = it->second;
        }
        const float inv = inverseNorm(record.embedding);
        if (inv <= 0.0f) {
            return true;
        }
        corpus.push_back(CorpusVector{std::move(record.document_hash), std::move(filePath),
                                      std::move(record.embedding), inv});
        return true;
    });
    recordPhaseTiming("semantic_source_load", tCorpusStream);
    if (!streamResult) {
        spdlog::warn(
            "EmbeddingService: failed to stream document-level vectors for semantic graph: {}",
            streamResult.error().message);
    }

    if (corpus.size() < 2) {
        return;
    }

    struct SourceDocRef {
        const std::string* hash;
        const std::string* filePath;
        const std::vector<float>* embedding;
        float invNorm{0.0f};
    };
    std::vector<SourceDocRef> sources;
    sources.reserve(sourceAllCorpus ? corpus.size() : requestedSourcePaths.size());
    for (const auto& item : corpus) {
        if (sourceAllCorpus) {
            if (item.invNorm > 0.0f) {
                sources.push_back(
                    SourceDocRef{&item.hash, &item.filePath, &item.embedding, item.invNorm});
            }
            continue;
        }
        auto requested = requestedSourcePaths.find(item.hash);
        if (requested == requestedSourcePaths.end()) {
            continue;
        }
        const std::string* filePath =
            requested->second.empty() ? &item.filePath : &requested->second;
        if (item.invNorm > 0.0f) {
            sources.push_back(SourceDocRef{&item.hash, filePath, &item.embedding, item.invNorm});
        }
    }
    if (sources.empty()) {
        spdlog::debug(
            "EmbeddingService: semantic graph skipped; no source document embeddings found "
            "in streamed corpus (requested={} corpus={})",
            sourceAllCorpus ? corpus.size() : sourceDocuments.size(), corpus.size());
        return;
    }

    std::unordered_map<std::string, std::optional<std::int64_t>> nodeIdCache;
    nodeIdCache.reserve(corpus.size() + sources.size());
    auto resolveDocNodeId = [&](const std::string& hash) -> std::optional<std::int64_t> {
        const std::string key = "doc:" + hash;
        auto cached = nodeIdCache.find(key);
        if (cached != nodeIdCache.end()) {
            return cached->second;
        }
        auto node = kgStore->getNodeByKey(key);
        if (node && node.value().has_value()) {
            nodeIdCache.emplace(key, node.value()->id);
            return node.value()->id;
        }
        nodeIdCache.emplace(std::move(key), std::nullopt);
        return std::nullopt;
    };

    struct NeighborScore {
        const CorpusVector* doc{nullptr};
        float similarity{0.0f};
    };
    auto isBetterNeighbor = [](const NeighborScore& left, const NeighborScore& right) {
        if (left.similarity != right.similarity) {
            return left.similarity > right.similarity;
        }
        return left.doc && right.doc ? left.doc->hash < right.doc->hash : left.doc != nullptr;
    };
    auto isWorseNeighbor = [&](const NeighborScore& left, const NeighborScore& right) {
        return isBetterNeighbor(right, left);
    };

    std::size_t missingSrcNodeCount = 0;
    std::size_t missingDstNodeCount = 0;
    std::size_t similarityPairCount = 0;
    std::size_t candidateNeighborCount = 0;
    float minEffectiveThreshold = 1.0f;
    float maxEffectiveThreshold = 0.0f;

    std::vector<metadata::KGEdge> semanticEdges;
    semanticEdges.reserve(sources.size() * semanticTopK);
    const auto nowSecs = std::chrono::duration_cast<std::chrono::seconds>(
                             std::chrono::system_clock::now().time_since_epoch())
                             .count();

    const auto tPairAndEdge = std::chrono::steady_clock::now();
    for (const auto& source : sources) {
        semanticDocsProcessed_.fetch_add(1, std::memory_order_relaxed);

        auto srcNodeId = resolveDocNodeId(*source.hash);
        if (!srcNodeId.has_value()) {
            ++missingSrcNodeCount;
            continue;
        }

        std::vector<NeighborScore> topNeighbors;
        topNeighbors.reserve(semanticTopK);
        for (const auto& neighbor : corpus) {
            if (neighbor.hash.empty() || neighbor.hash == *source.hash) {
                continue;
            }
            ++similarityPairCount;
            const float similarity = cosineSimilarity(*source.embedding, source.invNorm,
                                                      neighbor.embedding, neighbor.invNorm);
            if (explicitSemanticThreshold.has_value()) {
                if (similarity < *explicitSemanticThreshold) {
                    continue;
                }
            } else if (similarity <= 0.0f) {
                continue;
            }
            ++candidateNeighborCount;

            NeighborScore candidate{&neighbor, similarity};
            if (topNeighbors.size() < semanticTopK) {
                topNeighbors.push_back(candidate);
                continue;
            }
            auto worst = std::min_element(
                topNeighbors.begin(), topNeighbors.end(),
                [&](const auto& a, const auto& b) { return isWorseNeighbor(a, b); });
            if (worst != topNeighbors.end() && isBetterNeighbor(candidate, *worst)) {
                *worst = candidate;
            }
        }

        if (topNeighbors.empty()) {
            continue;
        }

        std::sort(topNeighbors.begin(), topNeighbors.end(), isBetterNeighbor);
        const float effectiveThreshold =
            explicitSemanticThreshold.value_or(topNeighbors.back().similarity);
        minEffectiveThreshold = std::min(minEffectiveThreshold, effectiveThreshold);
        maxEffectiveThreshold = std::max(maxEffectiveThreshold, effectiveThreshold);

        size_t kept = 0;
        for (const auto& [neighbor, similarity] : topNeighbors) {
            if (kept >= semanticTopK || neighbor == nullptr) {
                break;
            }
            if (similarity < effectiveThreshold) {
                break;
            }

            auto dstNodeId = resolveDocNodeId(neighbor->hash);
            if (!dstNodeId.has_value()) {
                ++missingDstNodeCount;
                continue;
            }

            if (linkedSources && kept == 0) {
                linkedSources->push_back(*source.hash);
            }
            metadata::KGEdge edge;
            edge.srcNodeId = *srcNodeId;
            edge.dstNodeId = *dstNodeId;
            edge.relation = "semantic_neighbor";
            edge.weight = std::clamp(similarity, effectiveThreshold, 1.0f);
            edge.createdTime = nowSecs;

            nlohmann::json props;
            props["source"] = "embedding_service";
            props["source_file"] = *source.filePath;
            props["document_hash"] = *source.hash;
            props["neighbor_hash"] = neighbor->hash;
            props["model"] = modelName;
            props["similarity"] = similarity;
            props["rank"] = kept + 1;
            props["layer"] = "semantic";
            edge.properties = props.dump();
            semanticEdges.push_back(std::move(edge));

            ++kept;
        }
    }
    recordPhaseTiming("semantic_pair_scoring", tPairAndEdge);
    recordPhaseTiming("semantic_edge_build", tPairAndEdge);

    if (semanticEdges.empty()) {
        spdlog::debug(
            "EmbeddingService: semantic neighbor graph produced no edges (processed_docs={} "
            "candidate_docs={} similarity_pairs={} candidate_neighbors={} missing_src_nodes={} "
            "missing_dst_nodes={} threshold_mode={} threshold_min={} threshold_max={} topk={})",
            sources.size(), corpus.size(), similarityPairCount, candidateNeighborCount,
            missingSrcNodeCount, missingDstNodeCount,
            explicitSemanticThreshold.has_value() ? "explicit" : "adaptive", minEffectiveThreshold,
            maxEffectiveThreshold, semanticTopK);
        return;
    }

    const auto tEdgeUpsert = std::chrono::steady_clock::now();
    if (auto* coord = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr) {
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "EmbeddingService::semanticNeighborCorpus";
        const auto enqueuedCount = semanticEdges.size();
        batch->ops.emplace_back(AddEdgesOp{std::move(semanticEdges), /*unique=*/true});
        coord->enqueue(std::move(batch));
        recordPhaseTiming("semantic_edge_upsert", tEdgeUpsert);
        semanticEdgesCreated_.fetch_add(enqueuedCount, std::memory_order_relaxed);
        spdlog::debug(
            "EmbeddingService: semantic neighbor graph added {} edges (processed_docs={} "
            "candidate_docs={} similarity_pairs={} candidate_neighbors={} missing_src_nodes={} "
            "missing_dst_nodes={} threshold_mode={} threshold_min={} threshold_max={} topk={})",
            enqueuedCount, sources.size(), corpus.size(), similarityPairCount,
            candidateNeighborCount, missingSrcNodeCount, missingDstNodeCount,
            explicitSemanticThreshold.has_value() ? "explicit" : "adaptive", minEffectiveThreshold,
            maxEffectiveThreshold, semanticTopK);
        return;
    }
    recordPhaseTiming("semantic_edge_upsert", tEdgeUpsert);
    semanticUpdateErrors_.fetch_add(1, std::memory_order_relaxed);
    spdlog::warn("EmbeddingService: WriteCoordinator unavailable; dropping {} corpus "
                 "semantic_neighbor edges",
                 semanticEdges.size());
}

Result<std::size_t>
EmbeddingService::rebuildSemanticNeighborGraphForCorpus(const std::string& modelName) {
    const std::lock_guard lock(semanticGraphMutationMutex_);
    auto kgStore = getKgStore_ ? getKgStore_() : nullptr;
    auto vdb = getVectorDatabase_ ? getVectorDatabase_() : nullptr;
    if (!kgStore || !vdb) {
        return Error{ErrorCode::InvalidState,
                     "rebuildSemanticNeighborGraphForCorpus: kg store or vector db unavailable"};
    }

    auto* coord = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr;
    if (!coord) {
        return Error{ErrorCode::InvalidState,
                     "rebuildSemanticNeighborGraphForCorpus: WriteCoordinator unavailable"};
    }
    {
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "EmbeddingService::clearSemanticNeighborGraph";
        batch->ops.emplace_back(DeleteEdgesByRelationOp{"semantic_neighbor"});
        coord->enqueue(std::move(batch));
        auto flushRes = coord->flush();
        if (!flushRes) {
            return flushRes.error();
        }
    }
    spdlog::info(
        "EmbeddingService: cleared existing semantic_neighbor edges before corpus rebuild");

    const auto before = semanticEdgesCreated_.load(std::memory_order_relaxed);
    updateSemanticNeighborGraphUnlocked(kgStore, vdb, modelName, {}, true);
    if (auto* coord = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr) {
        auto flushRes = coord->flush();
        if (!flushRes) {
            return flushRes.error();
        }
    }
    const auto after = semanticEdgesCreated_.load(std::memory_order_relaxed);
    return static_cast<std::size_t>(after >= before ? after - before : 0);
}

Result<std::size_t> EmbeddingService::backfillSemanticNeighborGraph(const std::string& modelName,
                                                                    std::size_t batchLimit) {
    if (batchLimit == 0) {
        return std::size_t{0};
    }
    const std::lock_guard lock(semanticGraphMutationMutex_);
    auto kgStore = getKgStore_ ? getKgStore_() : nullptr;
    auto vdb = getVectorDatabase_ ? getVectorDatabase_() : nullptr;
    if (!kgStore || !vdb) {
        return Error{ErrorCode::InvalidState,
                     "backfillSemanticNeighborGraph: kg store or vector db unavailable"};
    }

    auto missing = kgStore->findNodesLackingOutboundEdges(
        std::string_view{"document"}, std::string_view{"semantic_neighbor"}, batchLimit);
    if (!missing) {
        return missing.error();
    }
    // Report documents whose edges were written by earlier passes. Called when a pass adds no
    // edges (the backlog is drained) or enough documents have accumulated. Documents with no
    // qualifying neighbour come back on every pass, so "edges added" is the signal, not "documents
    // returned"; otherwise an idle daemon would request a rebuild on every pass.
    const auto reportBackfilled = [this](bool backlogDrained) {
        if (semanticBackfillUnreported_.empty() ||
            (!backlogDrained &&
             semanticBackfillUnreported_.size() < kSemanticBackfillReportThreshold)) {
            return;
        }
        std::vector<std::string> hashes;
        hashes.swap(semanticBackfillUnreported_);
        if (semanticNeighborsBackfilledCallback_) {
            semanticNeighborsBackfilledCallback_(hashes);
        }
    };

    if (missing.value().empty()) {
        reportBackfilled(/*backlogDrained=*/true);
        return std::size_t{0};
    }

    constexpr std::string_view kDocPrefix{"doc:"};
    std::vector<std::pair<std::string, std::string>> sources;
    sources.reserve(missing.value().size());
    for (const auto& node : missing.value()) {
        if (node.nodeKey.size() <= kDocPrefix.size() ||
            node.nodeKey.compare(0, kDocPrefix.size(), kDocPrefix) != 0) {
            continue;
        }
        sources.emplace_back(node.nodeKey.substr(kDocPrefix.size()), std::string{});
    }
    if (sources.empty()) {
        reportBackfilled(/*backlogDrained=*/true);
        return std::size_t{0};
    }

    // Only documents that gained an edge are reported; the counter guards the case where the
    // edges were built but could not be handed to the write coordinator.
    const auto edgesBefore = semanticEdgesCreated_.load(std::memory_order_relaxed);
    std::vector<std::string> linked;
    updateSemanticNeighborGraphUnlocked(kgStore, vdb, modelName, sources,
                                        /*sourceAllCorpus=*/false, &linked);
    const bool addedEdges = semanticEdgesCreated_.load(std::memory_order_relaxed) != edgesBefore;
    if (addedEdges && semanticNeighborsBackfilledCallback_) {
        semanticBackfillUnreported_.insert(semanticBackfillUnreported_.end(),
                                           std::make_move_iterator(linked.begin()),
                                           std::make_move_iterator(linked.end()));
    }
    reportBackfilled(/*backlogDrained=*/!addedEdges);
    return sources.size();
}

boost::asio::awaitable<void> EmbeddingService::channelPoller() {
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);

    pollerRunning_.store(true, std::memory_order_release);
    struct PollerExitGuard {
        EmbeddingService* self;
        ~PollerExitGuard() {
            self->pendingApprox_.store(0, std::memory_order_relaxed);
            self->pollerRunning_.store(false, std::memory_order_release);
            self->lifecycleCv_.notify_all();
        }
    } pollerExit{this};

    auto idleDelay = std::chrono::milliseconds(5);
    auto maxIdleDelay = []() {
        auto snap = TuningSnapshotRegistry::instance().get();
        if (snap && snap->daemonIdle) {
            return std::chrono::milliseconds(
                std::max<uint32_t>(TuneAdvisor::idleTickMs(), snap->workerPollMs));
        }
        uint32_t pollMs = snap ? snap->workerPollMs : TuneAdvisor::workerPollMs();
        return std::chrono::milliseconds(std::max<uint32_t>(50, pollMs));
    };

    spdlog::info("[EmbeddingService] Parallel poller started");

    const bool poolDebug = []() {
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_DEBUG_POOL")) {
            return *value == "1" || *value == "true" || *value == "yes";
        }
        return false;
    }();
    const bool allowRamp = []() {
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_ALLOW_RAMP")) {
            return *value == "1" || *value == "true" || *value == "yes";
        }
        return false;
    }();

    const auto& gpuInfo = resource::detectGpu();
    const bool coremlUnifiedHardware =
        gpuInfo.detected && gpuInfo.provider == "coreml" && gpuInfo.unifiedMemory;
    const auto concurrencyPolicy = effectiveConcurrencyPolicy();
    const std::size_t coremlUnifiedCap = concurrencyPolicy.coremlUnifiedConcurrency;
    if (coremlUnifiedHardware) {
        spdlog::info(
            "[EmbeddingService] CoreML unified-memory safety mode available: non-Simeon embed "
            "jobs capped at {} (source='{}')",
            coremlUnifiedCap, concurrencyPolicy.coremlUnifiedConcurrencySource);
    }
    auto usesSimeonPreferredModel = [&]() {
        std::string preferred;
        if (getPreferredModel_) {
            try {
                preferred = getPreferredModel_();
            } catch (const std::exception& e) {
                spdlog::debug("EmbeddingService preferred-model lookup failed: {}", e.what());
            } catch (...) {
                spdlog::debug("EmbeddingService preferred-model lookup failed");
            }
        }
        std::transform(preferred.begin(), preferred.end(), preferred.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return preferred.find("simeon") != std::string::npos;
    };

    std::size_t coremlDynamicCap = coremlUnifiedCap;
    uint64_t lastWarnCountObserved = 0;

    std::size_t lastEffectiveConcurrent = 0;
    while (!stop_.load()) {
        bool didWork = false;
        InternalEventBus::EmbedJob job;

        auto channel = std::atomic_load_explicit(&embedChannel_, std::memory_order_acquire);
        const std::size_t channelBacklog = channel ? channel->size_approx() : 0;
        if (this->pendingJobs_.empty() && channelBacklog == 0) {
            if (channel && channel->try_pop(job)) {
                didWork = true;
                this->pendingJobs_.push_back(std::move(job));
            } else {
                this->pendingApprox_.store(0, std::memory_order_relaxed);
                ++semanticBackfillIdleTicks_;
                if (TuneAdvisor::enableSemanticNeighborBackfill() &&
                    semanticBackfillIdleTicks_ >= kSemanticBackfillIdleTickThreshold &&
                    inFlight_.load(std::memory_order_acquire) == 0 &&
                    pendingApprox_.load(std::memory_order_relaxed) == 0) {
                    const auto snap = TuningSnapshotRegistry::instance().get();
                    const bool daemonIdle = snap && snap->daemonIdle;
                    if (semanticBackfillEligible(daemonIdle) && getPreferredModel_ &&
                        ResourceGovernor::instance().admitDeferrable(
                            DeferrableWork::SemanticBackfill)) {
                        std::string model = getPreferredModel_();
                        if (!model.empty()) {
                            auto drained =
                                backfillSemanticNeighborGraph(model, kSemanticBackfillBatchLimit);
                            if (drained && drained.value() > 0) {
                                spdlog::debug("[EmbeddingService] semantic_neighbor backfill "
                                              "drained {} docs",
                                              drained.value());
                            }
                        }
                    }
                    semanticBackfillIdleTicks_ = 0;
                }

                timer.expires_after(idleDelay);
                co_await timer.async_wait(boost::asio::use_awaitable);
                const auto maxIdle = maxIdleDelay();
                if (idleDelay < maxIdle) {
                    idleDelay *= 2;
                    if (idleDelay > maxIdle) {
                        idleDelay = maxIdle;
                    }
                }
                continue;
            }
        }

        const std::size_t baseConcurrent =
            std::max<std::size_t>(1, TuneAdvisor::postEmbedConcurrent());
        const std::size_t hardConcurrentCap =
            std::max<std::size_t>(baseConcurrent, TuneAdvisor::getEmbedMaxConcurrency());
        const std::size_t maxJobDocCap = ResourceGovernor::instance().capEmbedJobDocuments(
            TuneAdvisor::resolvedEmbedJobDocCap());
        const std::size_t bufferedBacklog = channelBacklog + this->pendingJobs_.size();

        std::size_t effectiveMaxConcurrent = baseConcurrent;
        if (allowRamp && hardConcurrentCap > baseConcurrent) {
            const std::size_t rampThreshold =
                std::max<std::size_t>(baseConcurrent * maxJobDocCap, 32u);
            const std::size_t rampStep = std::max<std::size_t>(maxJobDocCap, 16u);
            if (bufferedBacklog > rampThreshold) {
                const std::size_t extra =
                    (bufferedBacklog - rampThreshold + (rampStep - 1)) / rampStep;
                effectiveMaxConcurrent =
                    std::min<std::size_t>(hardConcurrentCap, baseConcurrent + extra);
            }
        }

        try {
            auto snap = OnnxConcurrencyRegistry::instance().snapshot();
            const std::size_t embedLane = static_cast<std::size_t>(OnnxLane::Embedding);
            const std::size_t embedReserved = snap.lanes[embedLane].reserved;
            const std::size_t sharedAvailable = snap.availableSlots;
            const std::size_t onnxBudget =
                std::max<std::size_t>(1u, embedReserved + sharedAvailable);
            effectiveMaxConcurrent = std::min(effectiveMaxConcurrent, onnxBudget);
        } catch (const std::exception& e) {
            spdlog::debug("EmbeddingService ONNX concurrency snapshot failed: {}", e.what());
        } catch (...) {
            spdlog::debug("EmbeddingService ONNX concurrency snapshot failed");
        }
        const bool applyCoremlUnifiedCap = coremlUnifiedHardware && !usesSimeonPreferredModel();
        if (applyCoremlUnifiedCap) {
            const auto lastInferMs = inferSubBatchLastDurationMs_.load(std::memory_order_relaxed);
            const auto oldestInferMs = inferOldestActiveMs();
            const auto warnCount = inferSubBatchWarnCount_.load(std::memory_order_relaxed);

            // Downshift aggressively on signs of pressure/stalls.
            if (warnCount > lastWarnCountObserved || oldestInferMs > 20000 || lastInferMs > 12000) {
                coremlDynamicCap = 1;
            } else {
                // Gradually recover toward configured cap when latency is healthy and backlog
                // exists.
                const std::size_t rampThreshold =
                    std::max<std::size_t>(maxJobDocCap * coremlUnifiedCap, 64u);
                if (bufferedBacklog > rampThreshold && lastInferMs > 0 && lastInferMs < 6000 &&
                    oldestInferMs < 8000 && coremlDynamicCap < coremlUnifiedCap) {
                    coremlDynamicCap++;
                }

                // Reduce cap when work is nearly drained to minimize unified-memory pressure.
                if (bufferedBacklog < maxJobDocCap && coremlDynamicCap > 1) {
                    coremlDynamicCap--;
                }
            }

            lastWarnCountObserved = warnCount;
            effectiveMaxConcurrent = std::min(effectiveMaxConcurrent, coremlDynamicCap);
        }
        const std::size_t maxPendingJobs =
            std::max<std::size_t>(maxJobDocCap, effectiveMaxConcurrent * 2);
        if (effectiveMaxConcurrent != lastEffectiveConcurrent) {
            spdlog::debug(
                "[EmbeddingService] adaptive concurrency: base={} effective={} hard_cap={} "
                "allow_ramp={} backlog={} channel={} pending={}",
                baseConcurrent, effectiveMaxConcurrent, hardConcurrentCap, allowRamp ? 1 : 0,
                bufferedBacklog, channelBacklog, this->pendingJobs_.size());
            lastEffectiveConcurrent = effectiveMaxConcurrent;
        }

        // Pull jobs into pending buffer to allow model-based grouping
        while (channel && channel->try_pop(job)) {
            didWork = true;
            this->pendingJobs_.push_back(std::move(job));
            if (this->pendingJobs_.size() >= maxPendingJobs) {
                break;
            }
        }

        // Keep an approximate pending backlog for status/benchmarks.
        this->pendingApprox_.store(this->pendingJobs_.size(), std::memory_order_relaxed);

        if (inFlight_.load() < effectiveMaxConcurrent && !this->pendingJobs_.empty()) {
            std::string defaultModel;
            if (getPreferredModel_) {
                defaultModel = getPreferredModel_();
            }
            // Group pending jobs by model name to reduce model switching
            std::unordered_map<std::string, InternalEventBus::EmbedJob> grouped;
            grouped.reserve(this->pendingJobs_.size());

            std::vector<InternalEventBus::EmbedJob> deferred;
            deferred.reserve(this->pendingJobs_.size());
            std::vector<InternalEventBus::EmbedJob> passthrough;
            passthrough.reserve(this->pendingJobs_.size());

            for (auto& pending : this->pendingJobs_) {
                if (pending.hashes.empty()) {
                    continue;
                }
                if (pending.monitor) {
                    passthrough.push_back(std::move(pending));
                    continue;
                }
                if (pending.modelName.empty() && !defaultModel.empty()) {
                    pending.modelName.append(defaultModel);
                }
                auto& bucket = grouped[pending.modelName];
                if (bucket.hashes.empty()) {
                    bucket.modelName = pending.modelName;
                    bucket.skipExisting = pending.skipExisting;
                    bucket.updateSemanticGraph = pending.updateSemanticGraph;
                    bucket.fromRepair = pending.fromRepair;
                }
                if (bucket.skipExisting != pending.skipExisting ||
                    bucket.updateSemanticGraph != pending.updateSemanticGraph ||
                    bucket.fromRepair != pending.fromRepair) {
                    deferred.push_back(std::move(pending));
                    continue;
                }
                bucket.hashes.insert(bucket.hashes.end(),
                                     std::make_move_iterator(pending.hashes.begin()),
                                     std::make_move_iterator(pending.hashes.end()));
                bucket.preparedDocs.insert(bucket.preparedDocs.end(),
                                           std::make_move_iterator(pending.preparedDocs.begin()),
                                           std::make_move_iterator(pending.preparedDocs.end()));
            }

            this->pendingJobs_.clear();
            if (!deferred.empty()) {
                this->pendingJobs_.insert(this->pendingJobs_.end(),
                                          std::make_move_iterator(deferred.begin()),
                                          std::make_move_iterator(deferred.end()));
            }

            this->pendingApprox_.store(this->pendingJobs_.size(), std::memory_order_relaxed);

            auto dispatchJob = [this, poolDebug](InternalEventBus::EmbedJob&& dispatch) {
                if (dispatch.hashes.empty()) {
                    return;
                }

                if (stop_.load(std::memory_order_acquire)) {
                    failed_.fetch_add(dispatch.hashes.size(), std::memory_order_relaxed);
                    if (poolDebug) {
                        spdlog::info("[EmbeddingService] drop dispatch during shutdown model='{}' "
                                     "hashes={}",
                                     dispatch.modelName.empty() ? "<default>" : dispatch.modelName,
                                     dispatch.hashes.size());
                    }
                    return;
                }

                dispatch.batchSize = static_cast<uint32_t>(dispatch.hashes.size());
                inFlight_.fetch_add(1, std::memory_order_acq_rel);
                InternalEventBus::instance().incEmbedConsumed(dispatch.batchSize);

                if (poolDebug) {
                    spdlog::info("[EmbeddingService] dispatch model='{}' hashes={} in_flight={}",
                                 dispatch.modelName.empty() ? "<default>" : dispatch.modelName,
                                 dispatch.hashes.size(), inFlight_.load(std::memory_order_relaxed));
                }

                if (!dispatch.modelName.empty()) {
                    std::lock_guard<std::mutex> lock(lifecycleMutex_);
                    lastDispatchedModel_ = dispatch.modelName;
                }

                try {
                    boost::asio::co_spawn(
                        coordinator_->getExecutor(),
                        [this, job = std::move(dispatch),
                         poolDebug]() mutable -> boost::asio::awaitable<void> {
                            const std::size_t jobSize = job.hashes.size();
                            const std::string jobModel = job.modelName.empty()
                                                             ? std::string{"<default>"}
                                                             : std::move(job.modelName);
                            const auto started = std::chrono::steady_clock::now();

                            struct ScopeGuard {
                                EmbeddingService* self;
                                bool poolDebug;
                                std::size_t jobSize;
                                std::string jobModel;
                                std::chrono::steady_clock::time_point started;
                                ~ScopeGuard() {
                                    auto previous =
                                        self->inFlight_.fetch_sub(1, std::memory_order_acq_rel);
                                    std::size_t remaining = (previous > 0) ? (previous - 1) : 0;
                                    self->lifecycleCv_.notify_all();
                                    TuningManager::notifyWakeup();
                                    if (poolDebug) {
                                        const auto durMs =
                                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                                std::chrono::steady_clock::now() - started)
                                                .count();
                                        spdlog::info("[EmbeddingService] complete model='{}' "
                                                     "hashes={} dur_ms={} in_flight={}",
                                                     jobModel, jobSize, durMs, remaining);
                                    }
                                }
                            } guard{this, poolDebug, jobSize, std::move(jobModel), started};

                            try {
                                co_await processEmbedJob(std::move(job));
                            } catch (const std::exception& e) {
                                spdlog::error("[EmbeddingService] Uncaught exception in embed job: "
                                              "{}",
                                              e.what());
                            } catch (...) {
                                spdlog::error("[EmbeddingService] Unknown exception in embed job");
                            }
                        },
                        boost::asio::detached);
                } catch (const std::exception& e) {
                    inFlight_.fetch_sub(1, std::memory_order_acq_rel);
                    failed_.fetch_add(dispatch.batchSize, std::memory_order_relaxed);
                    lifecycleCv_.notify_all();
                    spdlog::error("[EmbeddingService] Failed to post embed job to executor: {}",
                                  e.what());
                } catch (...) {
                    inFlight_.fetch_sub(1, std::memory_order_acq_rel);
                    failed_.fetch_add(dispatch.batchSize, std::memory_order_relaxed);
                    lifecycleCv_.notify_all();
                    spdlog::error("[EmbeddingService] Failed to post embed job to executor");
                }
            };

            std::string lastModel;
            {
                std::lock_guard<std::mutex> lock(lifecycleMutex_);
                lastModel = lastDispatchedModel_;
            }

            struct BucketRef {
                std::string key;
                InternalEventBus::EmbedJob* bucket;
            };
            std::vector<BucketRef> orderedBuckets;
            orderedBuckets.reserve(grouped.size());
            for (auto& [key, bucket] : grouped) {
                orderedBuckets.push_back(BucketRef{key, &bucket});
            }

            std::sort(orderedBuckets.begin(), orderedBuckets.end(),
                      [&](const BucketRef& a, const BucketRef& b) {
                          const bool aNamed = !a.key.empty();
                          const bool bNamed = !b.key.empty();
                          if (aNamed != bNamed) {
                              return aNamed; // Named models first
                          }
                          const bool aSticky = !lastModel.empty() && a.key == lastModel;
                          const bool bSticky = !lastModel.empty() && b.key == lastModel;
                          if (aSticky != bSticky) {
                              return aSticky; // Keep model affinity when possible
                          }
                          return a.bucket->hashes.size() > b.bucket->hashes.size();
                      });

            if (poolDebug && !orderedBuckets.empty()) {
                std::string order;
                for (const auto& item : orderedBuckets) {
                    if (!order.empty()) {
                        order += ",";
                    }
                    order += (item.key.empty() ? std::string{"<default>"} : item.key);
                    order += ":" + std::to_string(item.bucket->hashes.size());
                }
                spdlog::info("[EmbeddingService] dispatch order [{}]", order);
            }

            // Monitored jobs retain the concurrency-bounded, indivisible path: the
            // processor resets counters and publishes done per job, not per split.
            for (auto& job : passthrough) {
                if (stop_.load(std::memory_order_acquire)) {
                    break;
                }
                if (inFlight_.load() >= effectiveMaxConcurrent) {
                    this->pendingJobs_.push_back(std::move(job));
                    continue;
                }
                dispatchJob(std::move(job));
            }

            for (auto& entry : orderedBuckets) {
                auto& bucket = *entry.bucket;
                if (stop_.load(std::memory_order_acquire)) {
                    break;
                }
                const auto preparedIndex = embed::preparedPayloadIndex(bucket);
                const std::size_t preparedByteBudget = config_.maxPreparedPayloadBytes > 0
                                                           ? config_.maxPreparedPayloadBytes
                                                           : kDefaultPreparedPayloadBytes;
                while (!bucket.hashes.empty() && inFlight_.load() < effectiveMaxConcurrent) {
                    const std::size_t bucketDocuments = bucket.hashes.size();
                    auto dispatch = embed::takeJobPrefix(bucket, maxJobDocCap, preparedByteBudget,
                                                         preparedIndex);
                    if (poolDebug) {
                        const std::size_t preparedBytes =
                            embed::preparedPayloadBytes(dispatch.preparedDocs);
                        std::unordered_set<std::string_view> preparedHashes;
                        preparedHashes.reserve(dispatch.preparedDocs.size());
                        for (const auto& prepared : dispatch.preparedDocs) {
                            preparedHashes.emplace(prepared.hash);
                        }
                        const auto missingPrepared = static_cast<std::size_t>(
                            std::count_if(dispatch.hashes.begin(), dispatch.hashes.end(),
                                          [&](const std::string& hash) {
                                              return !preparedHashes.contains(hash);
                                          }));
                        const auto countLimit = std::min(maxJobDocCap, bucketDocuments);
                        const bool byteLimited =
                            !bucket.hashes.empty() && dispatch.hashes.size() < countLimit;
                        spdlog::info(
                            "[EmbeddingService] prepared_dispatch model='{}' dispatched_docs={} "
                            "prepared_docs={} prepared_unique_hashes={} missing_prepared_hashes={} "
                            "prepared_bytes={} remaining_docs={} budget_bytes={} byte_limited={}",
                            entry.key.empty() ? "<default>" : entry.key, dispatch.hashes.size(),
                            dispatch.preparedDocs.size(), preparedHashes.size(), missingPrepared,
                            preparedBytes, bucket.hashes.size(), preparedByteBudget,
                            byteLimited ? 1 : 0);
                        for (const auto hash : preparedHashes) {
                            spdlog::info("[EmbeddingService] prepared_dispatch_hash hash={}", hash);
                        }
                    }
                    dispatchJob(std::move(dispatch));
                }

                if (!bucket.hashes.empty()) {
                    this->pendingJobs_.push_back(std::move(bucket));
                }
            }

            this->pendingApprox_.store(this->pendingJobs_.size(), std::memory_order_relaxed);
        }

        if (didWork) {
            idleDelay = std::chrono::milliseconds(5);
            semanticBackfillIdleTicks_ = 0;
            continue; // Check for more work immediately
        }

        ++semanticBackfillIdleTicks_;
        if (TuneAdvisor::enableSemanticNeighborBackfill() &&
            semanticBackfillIdleTicks_ >= kSemanticBackfillIdleTickThreshold &&
            inFlight_.load(std::memory_order_acquire) == 0 &&
            pendingApprox_.load(std::memory_order_relaxed) == 0) {
            const auto snap = TuningSnapshotRegistry::instance().get();
            const bool daemonIdle = snap && snap->daemonIdle;
            // Idle during startup is not readiness. Check prerequisites BEFORE asking the
            // starvation guard: its forced pass must never bypass initialization or stop.
            if (semanticBackfillEligible(daemonIdle) && getPreferredModel_ &&
                ResourceGovernor::instance().admitDeferrable(DeferrableWork::SemanticBackfill)) {
                std::string model = getPreferredModel_();
                if (!model.empty()) {
                    auto drained =
                        backfillSemanticNeighborGraph(model, kSemanticBackfillBatchLimit);
                    if (drained && drained.value() > 0) {
                        spdlog::debug(
                            "[EmbeddingService] semantic_neighbor backfill drained {} docs",
                            drained.value());
                    }
                }
            }
            semanticBackfillIdleTicks_ = 0;
        }

        // Idle - wait before polling again
        timer.expires_after(idleDelay);
        co_await timer.async_wait(boost::asio::use_awaitable);
        const auto maxIdle = maxIdleDelay();
        if (idleDelay < maxIdle) {
            idleDelay *= 2;
            if (idleDelay > maxIdle) {
                idleDelay = maxIdle;
            }
        }
    }

    spdlog::info("[EmbeddingService] Parallel poller exited");
}

boost::asio::awaitable<void> EmbeddingService::processEmbedJob(InternalEventBus::EmbedJob job) {
    YAMS_ZONE_SYNC_N(processEmbedJobZone, "Embedding::processEmbedJob");
    static const bool timingEnabled = []() {
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_DEBUG_TIMINGS")) {
            return *value == "1" || *value == "true" || *value == "yes";
        }
        return false;
    }();
    static const bool poolDebug = []() {
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_DEBUG_POOL")) {
            return *value == "1" || *value == "true" || *value == "yes";
        }
        return false;
    }();
    static const uint64_t warnMs = []() {
        uint64_t parsed = 5000;
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_TIMING_WARN_MS")) {
            try {
                parsed = static_cast<uint64_t>(std::stoull(*value));
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_EMBED_TIMING_WARN_MS: {}", e.what());
            }
        }
        return parsed;
    }();

    const auto jobTag = [&]() -> std::string {
        if (!job.hashes.empty()) {
            const auto& h = job.hashes.front();
            return h.size() > 12 ? h.substr(0, 12) : h;
        }
        return std::string{"empty"};
    }();

    auto logPhase = [&](const char* phase, std::chrono::steady_clock::time_point start,
                        const std::string& detail) {
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start)
                            .count();
        recordPhaseTiming(phase, start);
        if (timingEnabled || ms >= static_cast<long long>(warnMs)) {
            spdlog::info("[EmbeddingService] job={} phase={} dur_ms={} {}", jobTag, phase, ms,
                         detail);
        }
    };

    auto hnswCheckpointThresholdForLog = [&]() -> std::string {
        if (const auto value = yams::config::getenv_optional("YAMS_HNSW_CHECKPOINT_THRESHOLD")) {
            return *value;
        }
        return "default";
    };

    spdlog::debug(
        "[EmbeddingService] processEmbedJob job={} hashes={} skipExisting={} modelHint='{}'",
        jobTag, job.hashes.size(), job.skipExisting ? "true" : "false", job.modelName);
    auto monitor = job.monitor;
    auto withMonitor = [&](auto&& fn) {
        if (!monitor) {
            return;
        }
        std::lock_guard<std::mutex> lk(monitor->mutex);
        fn(*monitor);
        monitor->cv.notify_all();
    };
    auto updateMonitor = [&](std::string phase, std::string detail) {
        withMonitor([&](InternalEventBus::EmbedJobMonitor& mon) {
            mon.phase = std::move(phase);
            mon.detail = std::move(detail);
        });
    };
    auto updateMonitorCounts =
        [&](const std::function<void(InternalEventBus::EmbedJobMonitor&)>& fn) {
            withMonitor([&](InternalEventBus::EmbedJobMonitor& mon) { fn(mon); });
        };
    bool insideDocumentBoundary = false;
    bool documentBoundaryFailed = false;
    auto finishMonitor = [&](std::string phase, std::string detail) {
        if (insideDocumentBoundary) {
            documentBoundaryFailed |= phase == "failed";
            return;
        }
        withMonitor([&](InternalEventBus::EmbedJobMonitor& mon) {
            mon.phase = std::move(phase);
            mon.detail = std::move(detail);
            mon.processedDocs = mon.succeededDocs + mon.failedDocs + mon.skippedDocs;
            mon.done = true;
        });
    };
    auto approxProcessedDocs = [](const InternalEventBus::EmbedJobMonitor& mon) -> uint64_t {
        const uint64_t terminal = mon.succeededDocs + mon.failedDocs + mon.skippedDocs;
        if (mon.totalChunks == 0 || mon.totalDocs == 0) {
            return terminal;
        }
        const uint64_t approx = std::min<uint64_t>(
            mon.totalDocs,
            (mon.processedChunks * mon.totalDocs + mon.totalChunks - 1) / mon.totalChunks);
        return std::max<uint64_t>(terminal, approx);
    };
    if (monitor) {
        std::lock_guard<std::mutex> lk(monitor->mutex);
        monitor->totalDocs = job.hashes.size();
        monitor->processedDocs = 0;
        monitor->succeededDocs = 0;
        monitor->failedDocs = 0;
        monitor->skippedDocs = 0;
        monitor->totalChunks = 0;
        monitor->processedChunks = 0;
        monitor->done = false;
        monitor->phase = "queued";
        monitor->detail = "queued for embedding";
    }
    // Establish failure authority before provider callbacks and cancellation exits. Keep
    // completed attempts intact until a usable provider identifies the actual recipe.
    if (!meta_) {
        failed_.fetch_add(job.hashes.size(), std::memory_order_relaxed);
        finishMonitor("failed", "embedding metadata repository unavailable");
        co_return;
    }
    auto preparation = meta_->batchClassifyOrBeginEmbeddingDerivations(
        job.hashes, "embedding-preparation-v1", true,
        metadata::EmbeddingAdmissionPolicy::PreserveCompleted);
    if (!preparation) {
        failed_.fetch_add(job.hashes.size(), std::memory_order_relaxed);
        finishMonitor("failed", "embedding admission failed: " + preparation.error().message);
        co_return;
    }
    auto preparationTokens = std::move(preparation.value().tokens);
    std::vector<metadata::EmbeddingDerivationToken> attemptTokens;
    uint64_t acknowledgedDocs = 0;
    uint64_t countedFailureDocs = 0;
    uint64_t terminalSkippedDocs = 0;

    auto cleanupException = [&]() noexcept {
        // Cleanup is best-effort under persistent allocation/metadata/scheduling failures.
        // Neither a secondary failure nor diagnostics may replace the original exception.
        for (auto* tokens : {&preparationTokens, &attemptTokens}) {
            if (tokens->empty()) {
                continue;
            }
            try {
                enqueueRepairStatusUpdate(job.hashes, metadata::RepairStatus::Failed,
                                          "EmbeddingService::exception", std::move(*tokens));
            } catch (...) {
                try {
                    spdlog::error(
                        "EmbeddingService: exception cleanup could not schedule fenced repair; "
                        "unfinished attempts may require repair");
                } catch (...) {
                    std::fputs("EmbeddingService: fenced repair diagnostics unavailable\n", stderr);
                }
            }
        }
        try {
            withMonitor([&](InternalEventBus::EmbedJobMonitor& mon) {
                // Preserve known successes/skips, including admission deduplication. A stale
                // failed attempt counts for this job without changing the newer token's state.
                mon.succeededDocs = acknowledgedDocs;
                mon.skippedDocs = terminalSkippedDocs;
                mon.failedDocs =
                    mon.totalDocs - std::min(mon.totalDocs, mon.succeededDocs + mon.skippedDocs);
                mon.processedDocs = mon.totalDocs;
                mon.done = true;
                mon.phase = "failed";
                mon.detail = "embedding job threw; fenced repair attempted";
            });
        } catch (...) {
            try {
                spdlog::error("EmbeddingService: exception cleanup could not finalize monitor");
            } catch (...) {
                std::fputs("EmbeddingService: monitor cleanup diagnostics unavailable\n", stderr);
            }
        }
        failed_.fetch_add(
            job.hashes.size() -
                std::min<uint64_t>(job.hashes.size(),
                                   acknowledgedDocs + countedFailureDocs + terminalSkippedDocs),
            std::memory_order_relaxed);
    };
    // Declared before callbacks, destroyed after document buffers. Normal returns and
    // cancellation do nothing; only stack unwinding activates the fenced fallback.
    struct ExceptionCleanup {
        decltype(cleanupException)& cleanup;
        int exceptions = std::uncaught_exceptions();
        explicit ExceptionCleanup(decltype(cleanupException)& cleanupFn) : cleanup(cleanupFn) {}
        ExceptionCleanup(const ExceptionCleanup&) = delete;
        ExceptionCleanup& operator=(const ExceptionCleanup&) = delete;
        ~ExceptionCleanup() noexcept {
            if (std::uncaught_exceptions() > exceptions) {
                cleanup();
            }
        }
    } exceptionCleanup(cleanupException);

    std::shared_ptr<IModelProvider> provider;
    std::string modelName;
    std::shared_ptr<yams::vector::VectorDatabase> vdb;

    if (getModelProvider_)
        provider = getModelProvider_();
    if (getPreferredModel_)
        modelName = getPreferredModel_();
    if (getVectorDatabase_)
        vdb = getVectorDatabase_();

    spdlog::debug("[EmbeddingService] Callbacks: provider={} model='{}' vdb={}",
                  provider ? "yes" : "no", modelName, vdb ? "yes" : "no");

    if (!job.modelName.empty()) {
        modelName = job.modelName;
    }

    auto markHashesFailed = [&](std::string_view reason) {
        if (!job.hashes.empty()) {
            enqueueRepairStatusUpdate(job.hashes, metadata::RepairStatus::Failed,
                                      "EmbeddingService::jobFailed", preparationTokens);
        }
        countedFailureDocs += job.hashes.size();
        failed_.fetch_add(job.hashes.size(), std::memory_order_relaxed);
        finishMonitor("failed", std::string(reason));
    };
    auto isJobCanceled = [&]() {
        return monitor && monitor->cancelRequested.load(std::memory_order_relaxed);
    };
    bool modelPreparedByCoordinator = false;

    if (isJobCanceled()) {
        if (!job.hashes.empty()) {
            enqueueRepairStatusUpdate(job.hashes, metadata::RepairStatus::Pending,
                                      "EmbeddingService::jobPending", preparationTokens);
        }
        finishMonitor("cancelled", "embedding job canceled before model preparation");
        co_return;
    }

    if (ensureModelReady_) {
        auto ready = ensureModelReady_(modelName, [&](const ModelLoadEvent& ev) {
            std::string detail = ev.message;
            if (detail.empty()) {
                detail = "model " + (ev.modelName.empty() ? modelName : ev.modelName);
            }
            updateMonitor(ev.phase.empty() ? std::string{"loading"} : ev.phase, std::move(detail));
        });
        if (!ready) {
            markHashesFailed("embedding model not ready: " + ready.error().message);
            co_return;
        }
        modelName = ready.value();
        modelPreparedByCoordinator = true;
        if (getModelProvider_) {
            provider = getModelProvider_();
        }
    }

    if (!provider || modelName.empty() || !vdb) {
        // Common case during ingestion runs with embeddings disabled: PostIngestQueue may still
        // enqueue jobs, but the provider/model/vdb are intentionally unset.
        spdlog::debug("EmbeddingService: providers unavailable for batch of {} documents "
                      "(provider={}, model='{}', vdb={})",
                      job.hashes.size(), provider ? "available" : "null", modelName,
                      vdb ? "available" : "null");
        markHashesFailed("embedding providers unavailable");
        co_return;
    }
    const std::string embeddingSpaceIdentity = provider->getEmbeddingSpaceIdentity(modelName);
    const std::string embeddingProviderVersion = provider->getProviderVersion();

    if (stop_.load(std::memory_order_acquire)) {
        InternalEventBus::instance().incEmbedDropped(job.hashes.size());
        spdlog::info("EmbeddingService: aborting job={} model='{}' docs={} due to shutdown", jobTag,
                     modelName, job.hashes.size());
        markHashesFailed("embedding service shutting down");
        co_return;
    }

    if (isJobCanceled()) {
        if (!job.hashes.empty()) {
            enqueueRepairStatusUpdate(job.hashes, metadata::RepairStatus::Pending,
                                      "EmbeddingService::jobPending", preparationTokens);
        }
        finishMonitor("cancelled", "embedding job canceled before gather");
        co_return;
    }

    auto logPoolState = [&](const char* phase) {
        if (!poolDebug || !provider) {
            return;
        }
        std::size_t loadedCount = 0;
        std::vector<std::string> loadedModels;
        try {
            loadedCount = provider->getLoadedModelCount();
            loadedModels = provider->getLoadedModels();
        } catch (const std::exception& e) {
            spdlog::debug("EmbeddingService model-pool inspection failed: {}", e.what());
        } catch (...) {
            spdlog::debug("EmbeddingService model-pool inspection failed");
        }
        std::string preview;
        const std::size_t limit = std::min<std::size_t>(loadedModels.size(), 4u);
        for (std::size_t i = 0; i < limit; ++i) {
            if (!preview.empty()) {
                preview += ",";
            }
            preview += loadedModels[i];
        }
        if (loadedModels.size() > limit) {
            if (!preview.empty()) {
                preview += ",";
            }
            preview += "...";
        }

        spdlog::info("[EmbeddingService] job={} pool phase={} model='{}' loaded_count={} "
                     "loaded_preview=[{}]",
                     jobTag, phase, modelName, loadedCount, preview);
    };

    spdlog::debug("EmbeddingService: processing batch of {} documents with model '{}'",
                  job.hashes.size(), modelName);
    logPoolState("job_start");
    updateMonitor("gathering", "gathering content for embedding");

    // ============================================================
    // Phase 1: Gather all document content and metadata
    // ============================================================
    const auto tGather = std::chrono::steady_clock::now();
    struct DocData {
        std::string hash;
        std::string text;
        std::string fileName;
        std::string filePath;
        std::string mimeType;
    };
    const auto chunkPolicy = ConfigResolver::resolveEmbeddingChunkingPolicy();
    const auto selectionCfg = ConfigResolver::resolveEmbeddingSelectionPolicy();
    const auto preparationRecipe = embed::embeddingPreparationRecipe(chunkPolicy, selectionCfg);
    const auto derivationRecipe = embed::embeddingDerivationRecipe(
        preparationRecipe, provider->getEmbeddingSpaceIdentity(modelName),
        provider->getProviderVersion(), provider->getEmbeddingDim(modelName));
    const auto selectedInputs = embed::selectEmbeddingInputs(job);
    std::vector<std::pair<std::string, InternalEventBus::EmbedPreparedDoc*>> inputs;
    for (const auto index : selectedInputs.preparedIndices) {
        auto& pd = job.preparedDocs[index];
        inputs.emplace_back(pd.hash, &pd);
    }
    for (const auto& hash : selectedInputs.gatherHashes) {
        inputs.emplace_back(hash, nullptr);
    }
    // Input selection deduplicates work; account those terminal omissions even without a monitor.
    terminalSkippedDocs = job.hashes.size() - std::min(job.hashes.size(), inputs.size());
    updateMonitorCounts(
        [&](InternalEventBus::EmbedJobMonitor& mon) { mon.skippedDocs += terminalSkippedDocs; });
    std::size_t skipped = terminalSkippedDocs;
    std::size_t failedGather = 0;
    std::vector<std::string> completedGatherHashes;
    std::vector<std::string> failedGatherHashes;
    struct GatherCandidate {
        std::string hash;
        metadata::DocumentInfo docInfo;
        InternalEventBus::EmbedPreparedDoc* prepared;
    };
    std::vector<GatherCandidate> candidates;
    candidates.reserve(inputs.size());
    std::vector<std::string> inputHashes;
    inputHashes.reserve(inputs.size());
    for (const auto& [hash, _] : inputs) {
        inputHashes.push_back(hash);
    }
    std::unordered_map<std::string, metadata::DocumentInfo> docsByHash;
    bool batchLookupOk = false;
    try {
        auto batchRes = meta_->batchGetDocumentsByHash(inputHashes);
        if (batchRes) {
            docsByHash = std::move(batchRes.value());
            batchLookupOk = true;
        }
    } catch (const std::exception& e) {
        spdlog::warn("EmbeddingService: batchGetDocumentsByHash threw ({}), falling back per-doc",
                     e.what());
    }
    for (const auto& [hash, prepared] : inputs) {
        try {
            if (batchLookupOk) {
                auto it = docsByHash.find(hash);
                if (it == docsByHash.end()) {
                    spdlog::warn("EmbeddingService: document not found: {}", hash);
                    failedGather++;
                    failedGatherHashes.push_back(hash);
                    continue;
                }
                candidates.push_back({hash, std::move(it->second), prepared});
            } else {
                auto docInfoRes = meta_->getDocumentByHash(hash);
                if (!docInfoRes || !docInfoRes.value().has_value()) {
                    spdlog::warn("EmbeddingService: document not found: {}", hash);
                    failedGather++;
                    failedGatherHashes.push_back(hash);
                    continue;
                }
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                candidates.push_back({hash, std::move(*docInfoRes.value()), prepared});
            }
        } catch (const std::exception& e) {
            spdlog::error("EmbeddingService: exception gathering {}: {}", hash, e.what());
            failedGather++;
            failedGatherHashes.push_back(hash);
        }
    }

    // Mint a derivation token per document before any input snapshot is read: content that
    // changes after this point invalidates the token, and completion is rejected instead of
    // publishing vectors for text the corpus no longer holds.
    embed::EmbeddingDerivationLedger ledger;
    const auto enqueueAttemptRepairStatusUpdate = [&](std::vector<std::string> hashes,
                                                      metadata::RepairStatus status,
                                                      std::string source) {
        auto tokens = ledger.tokensFor(hashes);
        enqueueRepairStatusUpdate(std::move(hashes), status, std::move(source), std::move(tokens));
    };
    if (!candidates.empty()) {
        std::vector<std::string> mintHashes;
        mintHashes.reserve(candidates.size());
        for (const auto& candidate : candidates) {
            mintHashes.push_back(candidate.hash);
        }
        auto minted = meta_->batchClassifyOrBeginEmbeddingDerivations(mintHashes, derivationRecipe,
                                                                      job.skipExisting);
        if (!minted) {
            spdlog::error("EmbeddingService: failed to begin embedding derivations for {} docs: {}",
                          mintHashes.size(), minted.error().message);
            failedGather += candidates.size();
            failedGatherHashes.insert(failedGatherHashes.end(), mintHashes.begin(),
                                      mintHashes.end());
            candidates.clear();
        } else {
            completedGatherHashes = std::move(minted.value().alreadyCompleted);
            acknowledgedDocs += completedGatherHashes.size();
            skipped += completedGatherHashes.size();
            attemptTokens = std::move(minted.value().tokens);
            // Switch authority before the allocating ledger copy. Never remint on failure.
            for (const auto& token : attemptTokens) {
                std::erase_if(preparationTokens,
                              [&](const auto& old) { return old.hash == token.hash; });
            }
            ledger.adopt(attemptTokens);
        }
    }

    const std::unordered_set<std::string> completedAtAdmission(completedGatherHashes.begin(),
                                                               completedGatherHashes.end());
    const bool documentAtATime = job.preparedDocs.empty();
    // One invocation owns all raw/chunk/inference buffers. Admission and attempt tokens
    // remain job-scoped; this is not a recursive singleton job.
    auto processDocuments = [&](std::size_t first,
                                std::size_t last) -> boost::asio::awaitable<void> {
        std::vector<DocData> docsToEmbed;
        docsToEmbed.reserve(job.hashes.size());
        std::vector<std::pair<std::string, std::string>> semanticSourceDocuments;
        semanticSourceDocuments.reserve(job.hashes.size());

        // Phase 2: optional prepared payload from post-ingest.
        std::vector<InternalEventBus::EmbedPreparedDoc*> preparedDocPtr;
        preparedDocPtr.reserve(job.hashes.size());
        std::vector<bool> docHasPreparedChunks;
        docHasPreparedChunks.reserve(job.hashes.size());

        std::vector<std::string> skippedGatherHashes;
        skippedGatherHashes.reserve(job.hashes.size());

        for (std::size_t candidateIndex = first; candidateIndex < last; ++candidateIndex) {
            auto& candidate = candidates[candidateIndex];
            const auto& hash = candidate.hash;
            if (completedAtAdmission.contains(hash)) {
                continue;
            }
            const auto& docInfo = candidate.docInfo;
            auto* prepared = candidate.prepared;
            try {
                if (!ledger.byHash.contains(hash)) {
                    // Deleted between lookup and mint; nothing to embed.
                    spdlog::warn("EmbeddingService: document vanished before derivation: {}", hash);
                    failedGather++;
                    failedGatherHashes.push_back(hash);
                    continue;
                }
                auto contentOpt = meta_->getContent(docInfo.id);
                if (!contentOpt || !contentOpt.value().has_value()) {
                    spdlog::debug("EmbeddingService: no content for document {}", hash);
                    failedGather++;
                    failedGatherHashes.push_back(hash);
                    continue;
                }

                const auto& text = contentOpt.value().value().contentText;
                if (text.empty()) {
                    spdlog::debug("EmbeddingService: empty content for document {}", hash);
                    skipped++;
                    terminalSkippedDocs++;
                    skippedGatherHashes.push_back(hash);
                    continue;
                }

                const bool usePrepared =
                    prepared && embed::preparedEmbeddingMatches(*prepared, text, preparationRecipe);
                docsToEmbed.push_back({hash, usePrepared ? std::string{} : text, docInfo.fileName,
                                       docInfo.filePath, docInfo.mimeType});
                preparedDocPtr.push_back(usePrepared ? prepared : nullptr);
                docHasPreparedChunks.push_back(usePrepared);
            } catch (const std::exception& e) {
                spdlog::error("EmbeddingService: exception gathering {}: {}", hash, e.what());
                failedGather++;
                failedGatherHashes.push_back(hash);
            }
        }

        countedFailureDocs += failedGather;
        failed_.fetch_add(failedGather);

        // A skipped attempt was already complete at admission. Do not enqueue an unfenced
        // completion write that could run after a newer attempt has started.
        if (!skippedGatherHashes.empty()) {
            enqueueAttemptRepairStatusUpdate(skippedGatherHashes, metadata::RepairStatus::Skipped,
                                             "EmbeddingService::gatherSkipped");
            // Scheduling succeeded: these terminal skips no longer belong to exception cleanup.
            // Actual minting already removed their older preparation tokens.
            for (const auto& hash : skippedGatherHashes) {
                ledger.byHash.erase(hash);
                std::erase_if(attemptTokens, [&](const auto& token) { return token.hash == hash; });
            }
        }
        if (!failedGatherHashes.empty()) {
            enqueueAttemptRepairStatusUpdate(failedGatherHashes, metadata::RepairStatus::Failed,
                                             "EmbeddingService::gatherFailed");
        }
        updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
            mon.succeededDocs += completedGatherHashes.size();
            mon.skippedDocs += skippedGatherHashes.size();
            mon.failedDocs += failedGatherHashes.size();
            mon.processedDocs = approxProcessedDocs(mon);
            mon.detail = "gathered docs=" + std::to_string(docsToEmbed.size()) +
                         " skipped=" + std::to_string(skippedGatherHashes.size()) +
                         " failed=" + std::to_string(failedGatherHashes.size());
        });

        if (docsToEmbed.empty()) {
            logPhase(
                "gather", tGather,
                fmt::format("docs_to_embed=0 skipped={} failed_gather={}", skipped, failedGather));
            spdlog::debug("EmbeddingService: no documents to embed after gathering");
            finishMonitor("completed", "no documents left after gather");
            co_return;
        }

        if (isJobCanceled()) {
            std::vector<std::string> pendingHashes;
            pendingHashes.reserve(docsToEmbed.size());
            for (const auto& doc : docsToEmbed) {
                pendingHashes.push_back(doc.hash);
            }
            enqueueAttemptRepairStatusUpdate(std::move(pendingHashes),
                                             metadata::RepairStatus::Pending,
                                             "EmbeddingService::chunkPending");
            finishMonitor("cancelled", "embedding job canceled before chunking");
            co_return;
        }

        if (stop_.load(std::memory_order_acquire)) {
            spdlog::info(
                "EmbeddingService: aborting job={} before chunking (docs={}) due to shutdown",
                jobTag, docsToEmbed.size());
            countedFailureDocs += docsToEmbed.size();
            failed_.fetch_add(docsToEmbed.size(), std::memory_order_relaxed);
            InternalEventBus::instance().incEmbedDropped(docsToEmbed.size());
            std::vector<std::string> failedHashes;
            failedHashes.reserve(docsToEmbed.size());
            for (const auto& doc : docsToEmbed) {
                failedHashes.push_back(doc.hash);
            }
            enqueueAttemptRepairStatusUpdate(std::move(failedHashes),
                                             metadata::RepairStatus::Failed,
                                             "EmbeddingService::chunkFailed");
            finishMonitor("failed", "embedding service shutting down before chunking");
            co_return;
        }

        logPhase(
            "gather", tGather,
            fmt::format("docs_to_embed={} skipped={} failed_gather={} hashes_in_job={} model='{}'",
                        docsToEmbed.size(), skipped, failedGather, job.hashes.size(), modelName));

        spdlog::debug("EmbeddingService: gathered {} documents for embedding", docsToEmbed.size());

        // ============================================================
        // Phase 2: Chunk all documents
        // ============================================================
        updateMonitor("chunking", "chunking gathered documents");
        const auto tChunk = std::chrono::steady_clock::now();
        struct ChunkInfo {
            size_t docIdx;       // Index into docsToEmbed
            std::string chunkId; // Unique chunk ID
            std::string content; // Chunk text
            size_t startOffset;
            size_t endOffset;
            bool prepared;
        };
        std::vector<ChunkInfo> allChunks;
        std::vector<std::string> docPreviews;
        docPreviews.resize(docsToEmbed.size());

        auto strategy = chunkPolicy.strategy;
        const auto& ccfg = chunkPolicy.config;
        const bool chunkCfgOverridden = chunkPolicy.overridden;

        if (timingEnabled && chunkCfgOverridden) {
            spdlog::info("[EmbeddingService] job={} chunk_cfg strategy={} target={} min={} max={} "
                         "overlap_size={} "
                         "overlap_pct={:.3f} preserve_sentences={} use_tokens={}",
                         jobTag, static_cast<int>(strategy), ccfg.target_chunk_size,
                         ccfg.min_chunk_size, ccfg.max_chunk_size, ccfg.overlap_size,
                         ccfg.overlap_percentage, ccfg.preserve_sentences,
                         ccfg.use_token_count ? 1 : 0);
        }
        uint64_t totalDocChars = 0;
        uint64_t totalChunkChars = 0;

        // Pre-fill previews + chunks from prepared payload when available.
        for (size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            const auto* pd = preparedDocPtr[docIdx];
            if (!pd) {
                continue;
            }
            if (!pd->chunks.empty()) {
                const auto& first = pd->chunks.front().content;
                docPreviews[docIdx] = first.size() <= 1000 ? first : first.substr(0, 1000);
            } else {
                docPreviews[docIdx].clear();
            }

            for (auto& c : pd->chunks) {
                totalChunkChars += static_cast<uint64_t>(c.content.size());
                allChunks.push_back({docIdx, std::move(c.chunkId), std::move(c.content),
                                     c.startOffset, c.endOffset, true});
            }
        }

        // Chunk any remaining docs the legacy way.
        const bool needChunker = std::any_of(docHasPreparedChunks.begin(),
                                             docHasPreparedChunks.end(), [](bool v) { return !v; });
        auto markChunkingAborted = [&](bool cancelled) {
            std::vector<std::string> hashesToUpdate;
            hashesToUpdate.reserve(docsToEmbed.size());
            for (const auto& doc : docsToEmbed) {
                hashesToUpdate.push_back(doc.hash);
            }

            if (cancelled) {
                spdlog::info(
                    "EmbeddingService: aborting job={} during chunking (docs={}) due to cancel",
                    jobTag, docsToEmbed.size());
                enqueueAttemptRepairStatusUpdate(std::move(hashesToUpdate),
                                                 metadata::RepairStatus::Pending,
                                                 "EmbeddingService::chunkAbortPending");
                finishMonitor("cancelled", "embedding job canceled during chunking");
                return;
            }

            spdlog::info(
                "EmbeddingService: aborting job={} during chunking (docs={}) due to shutdown",
                jobTag, docsToEmbed.size());
            countedFailureDocs += docsToEmbed.size();
            failed_.fetch_add(docsToEmbed.size(), std::memory_order_relaxed);
            InternalEventBus::instance().incEmbedDropped(docsToEmbed.size());
            enqueueAttemptRepairStatusUpdate(std::move(hashesToUpdate),
                                             metadata::RepairStatus::Failed,
                                             "EmbeddingService::chunkAbortFailed");
            finishMonitor("failed", "embedding service shutting down during chunking");
        };

        struct ChunkBuildResult {
            uint64_t docChars{0};
            uint64_t chunkChars{0};
            std::string preview;
            std::vector<ChunkInfo> chunks;
            std::exception_ptr error;
        };

        std::vector<ChunkBuildResult> chunkResults(docsToEmbed.size());
        bool abortedDuringChunking = false;

        auto buildChunksForDoc = [&](std::size_t docIdx) {
            if (preparedDocPtr[docIdx]) {
                return;
            }
            if (isJobCanceled()) {
                abortedDuringChunking = true;
                return;
            }
            if (stop_.load(std::memory_order_acquire)) {
                abortedDuringChunking = true;
                return;
            }

            auto& result = chunkResults[docIdx];
            const auto& doc = docsToEmbed[docIdx];
            result.docChars = static_cast<uint64_t>(doc.text.size());
            result.preview = doc.text.size() <= 1000 ? doc.text : doc.text.substr(0, 1000);

            if (!needChunker) {
                return;
            }

            auto localChunker = yams::vector::createChunker(strategy, ccfg, nullptr);
            if (!localChunker) {
                return;
            }

            auto chunks = localChunker->chunkDocument(doc.text, doc.hash);
            if (chunks.empty()) {
                result.chunks.push_back({docIdx, yams::vector::utils::generateChunkId(doc.hash, 0),
                                         doc.text, 0, doc.text.size(), false});
                result.chunkChars += static_cast<uint64_t>(doc.text.size());
                return;
            }

            result.chunks.reserve(chunks.size());
            for (std::size_t i = 0; i < chunks.size(); ++i) {
                auto& c = chunks[i];
                std::string chunkId;
                if (c.chunk_id.empty()) {
                    chunkId = yams::vector::utils::generateChunkId(doc.hash, i);
                } else {
                    chunkId = std::move(c.chunk_id);
                }
                result.chunkChars += static_cast<uint64_t>(c.content.size());
                result.chunks.push_back({docIdx, std::move(chunkId), std::move(c.content),
                                         c.start_offset, c.end_offset, false});
            }
        };

        for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            try {
                buildChunksForDoc(docIdx);
            } catch (...) {
                chunkResults[docIdx].error = std::current_exception();
            }
        }

        for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            if (chunkResults[docIdx].error) {
                std::rethrow_exception(chunkResults[docIdx].error);
            }
        }
        if (abortedDuringChunking) {
            markChunkingAborted(isJobCanceled());
            co_return;
        }

        for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            if (preparedDocPtr[docIdx]) {
                continue;
            }
            auto& result = chunkResults[docIdx];
            totalDocChars += result.docChars;
            docPreviews[docIdx] = std::move(result.preview);
            totalChunkChars += result.chunkChars;
            allChunks.insert(allChunks.end(), std::make_move_iterator(result.chunks.begin()),
                             std::make_move_iterator(result.chunks.end()));
            std::string{}.swap(docsToEmbed[docIdx].text);
        }

        spdlog::debug("EmbeddingService: chunked {} documents into {} chunks", docsToEmbed.size(),
                      allChunks.size());
        // Host-side retained bytes for this job. Prepared payload already moved into allChunks;
        // provider workspace is not observable here and is deliberately not estimated as if it
        // were.
        spdlog::debug("EmbeddingService: job={} retained host_bytes={} prepared_bytes={}", jobTag,
                      embed::chunkPayloadBytes(allChunks),
                      embed::preparedPayloadBytes(job.preparedDocs));
        updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
            if (documentAtATime) {
                mon.totalChunks += allChunks.size();
            } else {
                mon.totalChunks = allChunks.size();
            }
            mon.processedDocs = approxProcessedDocs(mon);
            mon.detail = "chunked docs=" + std::to_string(docsToEmbed.size()) +
                         " chunks=" + std::to_string(allChunks.size());
        });

        if (selectionCfg.mode != ConfigResolver::EmbeddingSelectionPolicy::Mode::Full &&
            !allChunks.empty()) {
            auto looksLikeHeading = [](const std::string& text) {
                if (text.empty()) {
                    return false;
                }
                std::size_t lineEnd = text.find('\n');
                if (lineEnd == std::string::npos) {
                    lineEnd = text.size();
                }
                std::string firstLine = text.substr(0, lineEnd);
                firstLine.erase(firstLine.begin(),
                                std::find_if(firstLine.begin(), firstLine.end(),
                                             [](unsigned char ch) { return !std::isspace(ch); }));
                firstLine.erase(std::find_if(firstLine.rbegin(), firstLine.rend(),
                                             [](unsigned char ch) { return !std::isspace(ch); })
                                    .base(),
                                firstLine.end());
                if (firstLine.empty()) {
                    return false;
                }
                if (firstLine.rfind("#", 0) == 0 || firstLine.rfind("##", 0) == 0) {
                    return true;
                }
                if (firstLine.size() <= 120 && firstLine.back() == ':') {
                    return true;
                }
                int alpha = 0;
                int upper = 0;
                for (unsigned char ch : firstLine) {
                    if (std::isalpha(ch)) {
                        ++alpha;
                        if (std::isupper(ch)) {
                            ++upper;
                        }
                    }
                }
                return alpha >= 6 && upper >= (alpha * 8) / 10;
            };

            std::vector<std::vector<std::size_t>> perDocChunkIdx(docsToEmbed.size());
            for (std::size_t idx = 0; idx < allChunks.size(); ++idx) {
                auto docIdx = allChunks[idx].docIdx;
                if (docIdx >= perDocChunkIdx.size()) {
                    continue;
                }
                if (docHasPreparedChunks[docIdx]) {
                    continue;
                }
                perDocChunkIdx[docIdx].push_back(idx);
            }

            std::vector<ChunkInfo> selectedChunks;
            selectedChunks.reserve(allChunks.size());
            std::size_t droppedChunks = 0;
            std::size_t totalSelectedChars = 0;

            // Keep prepared chunks untouched.
            for (const auto& c : allChunks) {
                if (c.prepared) {
                    totalSelectedChars += c.content.size();
                    selectedChunks.push_back(c);
                }
            }

            struct SelectionResult {
                std::vector<ChunkInfo> chunks;
                std::size_t droppedChunks{0};
                std::size_t selectedChars{0};
                std::exception_ptr error;
            };

            std::vector<SelectionResult> selectionResults(perDocChunkIdx.size());
            auto selectChunksForDoc = [&](std::size_t docIdx) {
                const auto& chunkIndexes = perDocChunkIdx[docIdx];
                if (chunkIndexes.empty()) {
                    return;
                }

                auto& out = selectionResults[docIdx];
                std::size_t effectiveMaxChunks = selectionCfg.maxChunksPerDoc;
                std::size_t effectiveMaxChars = selectionCfg.maxCharsPerDoc;
                if (selectionCfg.mode == ConfigResolver::EmbeddingSelectionPolicy::Mode::Adaptive) {
                    const std::size_t localChunkCount = chunkIndexes.size();
                    if (effectiveMaxChunks > 0) {
                        effectiveMaxChunks = std::min<std::size_t>(
                            std::max<std::size_t>(effectiveMaxChunks, 4u),
                            std::max<std::size_t>(effectiveMaxChunks,
                                                  4u + (localChunkCount / 12u)));
                    }
                    if (effectiveMaxChars > 0) {
                        effectiveMaxChars = std::max<std::size_t>(effectiveMaxChars,
                                                                  16000u + localChunkCount * 256u);
                    }
                }

                if (selectionCfg.strategy ==
                    ConfigResolver::EmbeddingSelectionPolicy::Strategy::IntroHeadings) {
                    std::size_t selectedCount = 0;
                    std::size_t selectedChars = 0;
                    bool pickedAny = false;

                    for (std::size_t rank = 0; rank < chunkIndexes.size(); ++rank) {
                        if (effectiveMaxChunks > 0 && selectedCount >= effectiveMaxChunks) {
                            break;
                        }
                        const auto idx = chunkIndexes[rank];
                        const auto& chunk = allChunks[idx];
                        if (rank != 0 && !looksLikeHeading(chunk.content)) {
                            continue;
                        }
                        const auto chunkSize = chunk.content.size();
                        if (effectiveMaxChars > 0 && selectedChars > 0 &&
                            (selectedChars + chunkSize) > effectiveMaxChars) {
                            continue;
                        }
                        out.chunks.push_back(std::move(allChunks[idx]));
                        pickedAny = true;
                        selectedCount += 1;
                        selectedChars += chunkSize;
                    }

                    if (!pickedAny) {
                        const auto fallbackIdx = chunkIndexes.front();
                        selectedChars += allChunks[fallbackIdx].content.size();
                        out.chunks.push_back(std::move(allChunks[fallbackIdx]));
                        selectedCount = 1;
                    }
                    out.selectedChars = selectedChars;
                    out.droppedChunks = chunkIndexes.size() - selectedCount;
                    return;
                }

                struct ScoredChunk {
                    double score;
                    std::size_t idx;
                };
                std::vector<ScoredChunk> scored;
                scored.reserve(chunkIndexes.size());

                for (std::size_t rank = 0; rank < chunkIndexes.size(); ++rank) {
                    const auto idx = chunkIndexes[rank];
                    const auto& chunk = allChunks[idx];
                    const auto chunkSize = chunk.content.size();
                    double score = 1.0 / (1.0 + static_cast<double>(rank));
                    if (rank == 0) {
                        score += selectionCfg.introBoost;
                    }
                    if (looksLikeHeading(chunk.content)) {
                        score += selectionCfg.headingBoost;
                    }
                    if (chunkSize >= 200 && chunkSize <= 1600) {
                        score += 0.25;
                    } else if (chunkSize < 80) {
                        score -= 0.15;
                    }
                    scored.push_back(ScoredChunk{score, idx});
                }

                std::stable_sort(
                    scored.begin(), scored.end(),
                    [](const ScoredChunk& a, const ScoredChunk& b) { return a.score > b.score; });

                std::size_t selectedCount = 0;
                std::size_t selectedChars = 0;
                for (const auto& item : scored) {
                    if (effectiveMaxChunks > 0 && selectedCount >= effectiveMaxChunks) {
                        break;
                    }
                    const auto chunkSize = allChunks[item.idx].content.size();
                    if (effectiveMaxChars > 0 && selectedChars > 0 &&
                        (selectedChars + chunkSize) > effectiveMaxChars) {
                        continue;
                    }
                    out.chunks.push_back(std::move(allChunks[item.idx]));
                    selectedCount += 1;
                    selectedChars += chunkSize;
                }

                if (selectedCount == 0) {
                    const auto fallbackIdx = chunkIndexes.front();
                    selectedChars += allChunks[fallbackIdx].content.size();
                    out.chunks.push_back(std::move(allChunks[fallbackIdx]));
                    selectedCount = 1;
                }

                out.selectedChars = selectedChars;
                out.droppedChunks = chunkIndexes.size() - selectedCount;
            };

            for (std::size_t docIdx = 0; docIdx < perDocChunkIdx.size(); ++docIdx) {
                try {
                    selectChunksForDoc(docIdx);
                } catch (...) {
                    selectionResults[docIdx].error = std::current_exception();
                }
            }

            for (const auto& result : selectionResults) {
                if (result.error) {
                    std::rethrow_exception(result.error);
                }
            }

            for (auto& result : selectionResults) {
                droppedChunks += result.droppedChunks;
                totalSelectedChars += result.selectedChars;
                selectedChunks.insert(selectedChunks.end(),
                                      std::make_move_iterator(result.chunks.begin()),
                                      std::make_move_iterator(result.chunks.end()));
            }

            if (!selectedChunks.empty()) {
                allChunks = std::move(selectedChunks);
                totalChunkChars = totalSelectedChars;
                if (timingEnabled || poolDebug) {
                    spdlog::info("[EmbeddingService] chunk_selection mode={} selected_chunks={} "
                                 "dropped_chunks={} "
                                 "max_chunks_per_doc={} max_chars_per_doc={} selected_chars={}",
                                 selectionCfg.mode ==
                                         ConfigResolver::EmbeddingSelectionPolicy::Mode::Budgeted
                                     ? "budgeted"
                                     : "adaptive",
                                 allChunks.size(), droppedChunks, selectionCfg.maxChunksPerDoc,
                                 selectionCfg.maxCharsPerDoc, totalChunkChars);
                }
            }
        }

        logPhase("chunk", tChunk,
                 fmt::format("docs={} chunks={} avg_chunks_per_doc={:.2f} doc_chars={} "
                             "avg_doc_chars={:.0f} chunk_chars={} avg_chunk_chars={:.0f}",
                             docsToEmbed.size(), allChunks.size(),
                             docsToEmbed.empty() ? 0.0
                                                 : (static_cast<double>(allChunks.size()) /
                                                    static_cast<double>(docsToEmbed.size())),
                             totalDocChars,
                             docsToEmbed.empty() ? 0.0
                                                 : (static_cast<double>(totalDocChars) /
                                                    static_cast<double>(docsToEmbed.size())),
                             totalChunkChars,
                             allChunks.empty() ? 0.0
                                               : (static_cast<double>(totalChunkChars) /
                                                  static_cast<double>(allChunks.size()))));

        auto markAllFailed = [&]() {
            countedFailureDocs += docsToEmbed.size();
            failed_.fetch_add(docsToEmbed.size());
            if (documentAtATime) {
                updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
                    mon.failedDocs += docsToEmbed.size();
                    mon.processedDocs = mon.succeededDocs + mon.failedDocs + mon.skippedDocs;
                });
            }
            std::vector<std::string> failedHashes;
            failedHashes.reserve(docsToEmbed.size());
            for (const auto& doc : docsToEmbed) {
                failedHashes.push_back(doc.hash);
            }
            enqueueAttemptRepairStatusUpdate(std::move(failedHashes),
                                             metadata::RepairStatus::Failed,
                                             "EmbeddingService::chunkFailed");
            finishMonitor("failed", "embedding job failed");
        };

        struct DocEmbeddingAccumulator {
            std::vector<float> sumEmbedding;
            std::vector<std::string> sourceChunkIds;
        };
        std::vector<DocEmbeddingAccumulator> docAccumulators(docsToEmbed.size());
        std::vector<bool> docFailed(docsToEmbed.size(), false);

        // ============================================================
        // Phase 3: Batch embedding call with sub-batching to avoid timeouts
        // ============================================================
        // Model inference can be slow for large batches. Sub-batch to keep response times
        // reasonable.
        std::size_t kMaxBatchSize = TuneAdvisor::resolvedEmbedDocCap();
        if (kMaxBatchSize == 0 || kMaxBatchSize > 64) {
            kMaxBatchSize = 64;
        }
        if (timingEnabled || poolDebug) {
            spdlog::info("[EmbeddingService] job={} infer_cfg max_sub_batch={} job_hashes={} "
                         "docs_to_embed={} chunks={}",
                         jobTag, kMaxBatchSize, job.hashes.size(), docsToEmbed.size(),
                         allChunks.size());
        }
        updateMonitor("inferring", "generating embeddings");

        uint64_t inferWarnMs = 15000;
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_SUBBATCH_WARN_MS")) {
            try {
                inferWarnMs = static_cast<uint64_t>(std::stoull(*value));
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_EMBED_SUBBATCH_WARN_MS: {}", e.what());
            }
        }

        auto toLower = [](std::string value) {
            std::transform(value.begin(), value.end(), value.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            return value;
        };
        auto isLikelyOomError = [&](const std::string& message) {
            const std::string msg = toLower(message);
            return msg.find("out of memory") != std::string::npos ||
                   msg.find("resource exhausted") != std::string::npos ||
                   msg.find("cuda") != std::string::npos ||
                   msg.find("cudnn") != std::string::npos || msg.find("hip") != std::string::npos ||
                   msg.find("migraphx") != std::string::npos;
        };

        const auto& gpuInfo = yams::daemon::resource::detectGpu();
        const bool coremlUnified =
            gpuInfo.detected && gpuInfo.provider == "coreml" && gpuInfo.unifiedMemory;
        const std::size_t defaultAdaptiveStartCap =
            (coremlUnified && !modelPreparedByCoordinator) ? 8u : 16u;
        std::size_t adaptiveBatchCap =
            std::min<std::size_t>(kMaxBatchSize, defaultAdaptiveStartCap);
        const auto safeCapEnv = yams::config::getenv_optional("YAMS_EMBED_GPU_SAFE_BATCH_CAP");
        if (safeCapEnv) {
            try {
                const std::size_t parsed = static_cast<std::size_t>(std::stoull(*safeCapEnv));
                if (parsed == 0) {
                    adaptiveBatchCap = kMaxBatchSize;
                } else {
                    adaptiveBatchCap = std::min<std::size_t>(kMaxBatchSize, parsed);
                }
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_EMBED_GPU_SAFE_BATCH_CAP: {}", e.what());
            }
        }
        std::size_t adaptiveMaxCap = kMaxBatchSize;
        if (!safeCapEnv) {
            // Conservative default ceiling for GPU-heavy paths to avoid long-tail stalls and
            // provider acquire timeouts under contention. CoreML/unified memory is stricter
            // because aggressive growth can exhaust shared system memory.
            adaptiveMaxCap = std::min<std::size_t>(kMaxBatchSize, coremlUnified ? 16u : 32u);
        }
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_ADAPTIVE_MAX_CAP")) {
            try {
                const std::size_t parsed = static_cast<std::size_t>(std::stoull(*value));
                if (parsed > 0) {
                    adaptiveMaxCap = std::min<std::size_t>(kMaxBatchSize, parsed);
                }
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_EMBED_ADAPTIVE_MAX_CAP: {}", e.what());
            }
        }
        adaptiveBatchCap = std::max<std::size_t>(1u, adaptiveBatchCap);
        adaptiveBatchCap = std::min<std::size_t>(adaptiveBatchCap, adaptiveMaxCap);
        std::size_t successfulAdaptiveBatches = 0;
        std::size_t adaptiveGrowthSuccessTarget = coremlUnified ? 6u : 4u;
        if (const auto value = yams::config::getenv_optional("YAMS_EMBED_ADAPTIVE_GROW_SUCCESS")) {
            try {
                const std::size_t parsed = static_cast<std::size_t>(std::stoull(*value));
                adaptiveGrowthSuccessTarget = std::clamp<std::size_t>(parsed, 1u, 16u);
            } catch (const std::exception& e) {
                spdlog::debug("Ignoring invalid YAMS_EMBED_ADAPTIVE_GROW_SUCCESS: {}", e.what());
            }
        }
        if (timingEnabled || poolDebug) {
            spdlog::info("[EmbeddingService] job={} adaptive_sub_batch_start={} default_start={} "
                         "max_sub_batch={} adaptive_max_cap={} grow_after_successes={} "
                         "gpu_provider='{}' memory_model='{}' hnsw_checkpoint_threshold={}",
                         jobTag, adaptiveBatchCap, defaultAdaptiveStartCap, kMaxBatchSize,
                         adaptiveMaxCap, adaptiveGrowthSuccessTarget,
                         gpuInfo.provider.empty() ? "unknown" : gpuInfo.provider,
                         gpuInfo.unifiedMemory ? "unified" : "dedicated",
                         hnswCheckpointThresholdForLog());
        }

        // ============================================================
        // Phase 4: Build VectorRecords and insert incrementally to cap peak memory
        // ============================================================
        const auto tBuild = std::chrono::steady_clock::now();
        const auto tInsert = std::chrono::steady_clock::now();
        const std::size_t insertChunkSize =
            std::clamp<std::size_t>(std::max<std::size_t>(64u, kMaxBatchSize * 2u), 64u, 512u);
        std::vector<yams::vector::VectorRecord> insertBuffer;
        insertBuffer.reserve(insertChunkSize);
        std::unordered_map<std::string, std::pair<std::size_t, std::size_t>> persistedRecordCounts;

        std::size_t insertedChunkRecords = 0;
        std::size_t insertedDocRecords = 0;
        auto flushInsertBuffer = [&]() -> bool {
            if (insertBuffer.empty()) {
                return true;
            }
            if (!vdb->insertVectorsBatch(insertBuffer)) {
                logPhase("vdb_insert", tInsert,
                         fmt::format(
                             "chunk_records={} doc_records={} pending={} chunk_size={} result=fail "
                             "err='{}'",
                             insertedChunkRecords, insertedDocRecords, insertBuffer.size(),
                             insertChunkSize, vdb->getLastError()));
                spdlog::error("EmbeddingService: vector insert failed (pending={}): {}",
                              insertBuffer.size(), vdb->getLastError());
                return false;
            }

            for (const auto& record : insertBuffer) {
                auto& persistedCounts = persistedRecordCounts[record.document_hash];
                if (record.level == yams::vector::EmbeddingLevel::DOCUMENT) {
                    ++insertedDocRecords;
                    ++persistedCounts.second;
                } else {
                    ++insertedChunkRecords;
                    ++persistedCounts.first;
                }
            }

            insertBuffer.clear();
            return true;
        };

        auto dropBufferedRecordsForDocument = [&](std::string_view documentHash) {
            if (insertBuffer.empty()) {
                return;
            }
            insertBuffer.erase(std::remove_if(insertBuffer.begin(), insertBuffer.end(),
                                              [&](const yams::vector::VectorRecord& record) {
                                                  return record.document_hash == documentHash;
                                              }),
                               insertBuffer.end());
        };

        auto advancePastDocumentChunks = [&](std::size_t cursor, std::size_t docIdx) {
            while (cursor < allChunks.size() && allChunks[cursor].docIdx == docIdx) {
                ++cursor;
            }
            return cursor;
        };

        auto markDocumentFailed = [&](std::size_t docIdx, const std::string& reason) {
            if (docIdx >= docsToEmbed.size() || docFailed[docIdx]) {
                return;
            }

            const auto& doc = docsToEmbed[docIdx];
            docFailed[docIdx] = true;
            dropBufferedRecordsForDocument(doc.hash);

            if (auto it = persistedRecordCounts.find(doc.hash); it != persistedRecordCounts.end()) {
                insertedChunkRecords = insertedChunkRecords >= it->second.first
                                           ? insertedChunkRecords - it->second.first
                                           : 0;
                insertedDocRecords = insertedDocRecords >= it->second.second
                                         ? insertedDocRecords - it->second.second
                                         : 0;
                persistedRecordCounts.erase(it);
            }

            // Do not delete by hash: another attempt may already have committed vectors.
            // Begin invalidates readiness; generation-scoped partial-vector cleanup is separate.

            auto& acc = docAccumulators[docIdx];
            acc.sumEmbedding.clear();
            acc.sourceChunkIds.clear();
            docPreviews[docIdx].clear();

            countedFailureDocs += 1;
            failed_.fetch_add(1, std::memory_order_relaxed);
            enqueueAttemptRepairStatusUpdate(std::vector<std::string>{doc.hash},
                                             metadata::RepairStatus::Failed,
                                             "EmbeddingService::embeddingFailed");
            updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
                mon.failedDocs += 1;
                mon.processedDocs = approxProcessedDocs(mon);
                mon.detail = "failed document " +
                             doc.hash.substr(0, std::min<std::size_t>(12, doc.hash.size()));
            });
            spdlog::warn("EmbeddingService: skipping document {} after embedding failure: {}",
                         doc.hash, reason);
        };

        std::vector<std::size_t> subChunkIndices;
        subChunkIndices.reserve(std::max<std::size_t>(1u, kMaxBatchSize));
        std::vector<std::string> subBatch;
        subBatch.reserve(std::max<std::size_t>(1u, kMaxBatchSize));

        std::size_t start = 0;
        while (start < allChunks.size()) {
            if (!documentAtATime && isJobCanceled()) {
                std::vector<std::string> pendingHashes;
                pendingHashes.reserve(docsToEmbed.size());
                for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
                    if (!docFailed[docIdx]) {
                        pendingHashes.push_back(docsToEmbed[docIdx].hash);
                        (void)vdb->deleteVectorsByDocument(docsToEmbed[docIdx].hash);
                    }
                }
                if (!pendingHashes.empty()) {
                    enqueueAttemptRepairStatusUpdate(std::move(pendingHashes),
                                                     metadata::RepairStatus::Pending,
                                                     "EmbeddingService::inferenceCancelledPending");
                }
                finishMonitor("cancelled", "embedding job canceled during inference");
                co_return;
            }
            if (stop_.load(std::memory_order_acquire)) {
                spdlog::info(
                    "EmbeddingService: aborting job={} before infer sub-batch start={} (chunks={} "
                    "docs={}) due to shutdown",
                    jobTag, start, allChunks.size(), docsToEmbed.size());
                if (start == 0) {
                    markAllFailed();
                }
                co_return;
            }
            const std::size_t take = std::min(adaptiveBatchCap, allChunks.size() - start);
            size_t end = start + take;
            // Provider buffer plus host copy for this exact ABI sub-batch, not the whole job.
            spdlog::debug("EmbeddingService: job={} provider_output_bytes={} batch={} dim={}",
                          jobTag,
                          embed::inferenceOutputBytes(take, provider->getEmbeddingDim(modelName)),
                          take, provider->getEmbeddingDim(modelName));
            updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
                mon.detail = "infer chunks=" + std::to_string(start) + "/" +
                             std::to_string(allChunks.size());
            });
            subChunkIndices.clear();
            subBatch.clear();
            subChunkIndices.reserve(take);
            subBatch.reserve(take);
            for (size_t i = start; i < end; ++i) {
                subChunkIndices.push_back(i);
                subBatch.push_back(std::move(allChunks[i].content));
            }

            auto restoreMovedChunkContent = [&]() {
                const std::size_t restoreCount = std::min(subChunkIndices.size(), subBatch.size());
                for (std::size_t local = 0; local < restoreCount; ++local) {
                    allChunks[subChunkIndices[local]].content = std::move(subBatch[local]);
                }
            };

            spdlog::debug("EmbeddingService: generating embeddings for batch {}-{} of {}", start,
                          end, allChunks.size());

            const auto tInfer = std::chrono::steady_clock::now();
            const uint64_t inferToken =
                inferTokenCounter_.fetch_add(1, std::memory_order_relaxed) + 1;
            inferSubBatchStarted_.fetch_add(1, std::memory_order_relaxed);
            {
                std::lock_guard<std::mutex> lock(inferTrackerMutex_);
                activeInferSubBatches_[inferToken] = tInfer;
            }

            uint64_t inferDurMs = 0;
            auto inferFinalize = [&](const char* outcome) {
                const uint64_t durMs =
                    static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                              std::chrono::steady_clock::now() - tInfer)
                                              .count());
                inferDurMs = durMs;

                inferSubBatchLastDurationMs_.store(durMs, std::memory_order_relaxed);
                uint64_t prevMax = inferSubBatchMaxDurationMs_.load(std::memory_order_relaxed);
                while (durMs > prevMax && !inferSubBatchMaxDurationMs_.compare_exchange_weak(
                                              prevMax, durMs, std::memory_order_relaxed)) {
                }

                inferSubBatchCompleted_.fetch_add(1, std::memory_order_relaxed);
                {
                    std::lock_guard<std::mutex> lock(inferTrackerMutex_);
                    activeInferSubBatches_.erase(inferToken);
                }

                if (durMs >= inferWarnMs) {
                    inferSubBatchWarnCount_.fetch_add(1, std::memory_order_relaxed);
                    spdlog::warn("[EmbeddingService] job={} slow infer {} dur_ms={} sub_batch=[{}, "
                                 "{}) size={} "
                                 "total_texts={} model='{}'",
                                 jobTag, outcome, durMs, start, end, subBatch.size(),
                                 allChunks.size(), modelName);
                }
            };

            struct InferFinalizeGuard {
                std::function<void()> fn;
                ~InferFinalizeGuard() {
                    if (fn) {
                        fn();
                    }
                }
            } inferGuard{[&]() { inferFinalize("exit"); }};

            if (timingEnabled || poolDebug) {
                spdlog::info("[EmbeddingService] job={} infer_start sub_batch=[{}, {}) size={} "
                             "total_texts={} model='{}'",
                             jobTag, start, end, subBatch.size(), allChunks.size(), modelName);
            }
            logPoolState("before_infer");
            std::vector<std::vector<float>> fallbackEmbeddings;
            bool usedSingleFallback = false;
            auto embedResult = provider->generateBatchEmbeddingsFor(modelName, subBatch);
            logPoolState("after_infer");
            inferFinalize("done");
            inferGuard.fn = nullptr;
            logPhase("infer", tInfer,
                     fmt::format("sub_batch=[{}, {}) size={} total_texts={} model='{}'", start, end,
                                 subBatch.size(), allChunks.size(), modelName));
            if (!embedResult) {
                if (take > 1 && isLikelyOomError(embedResult.error().message)) {
                    restoreMovedChunkContent();
                    const std::size_t prevCap = adaptiveBatchCap;
                    adaptiveBatchCap =
                        std::max<std::size_t>(1u, std::min(adaptiveBatchCap / 2, take / 2));
                    successfulAdaptiveBatches = 0;
                    spdlog::warn(
                        "EmbeddingService: OOM-like failure for model '{}' at sub-batch [{}-{}) "
                        "size={} (cap {} -> {}), retrying smaller batch: {}",
                        modelName, start, end, take, prevCap, adaptiveBatchCap,
                        embedResult.error().message);
                    continue;
                }
                if (take > 1) {
                    restoreMovedChunkContent();
                    const std::size_t prevCap = adaptiveBatchCap;
                    adaptiveBatchCap =
                        std::max<std::size_t>(1u, std::min(adaptiveBatchCap / 2, take / 2));
                    successfulAdaptiveBatches = 0;
                    spdlog::warn("EmbeddingService: transient batch failure for model '{}' at "
                                 "sub-batch [{}-{}) "
                                 "size={} (cap {} -> {}), retrying smaller batch: {}",
                                 modelName, start, end, take, prevCap, adaptiveBatchCap,
                                 embedResult.error().message);
                    continue;
                }
                auto singleResult = provider->generateEmbeddingFor(modelName, subBatch.front());
                if (singleResult) {
                    fallbackEmbeddings.push_back(std::move(singleResult.value()));
                    usedSingleFallback = true;
                    spdlog::info("EmbeddingService: recovered failed single-item batch via "
                                 "generateEmbeddingFor "
                                 "for model '{}' at sub-batch [{}-{})",
                                 modelName, start, end);
                } else {
                    const auto failedDocIdx = allChunks[start].docIdx;
                    const std::string reason =
                        embedResult.error().message +
                        "; single fallback failed: " + singleResult.error().message;
                    markDocumentFailed(failedDocIdx, reason);
                    start = advancePastDocumentChunks(start, failedDocIdx);
                    continue;
                }
            }

            const uint64_t adaptiveBackoffMs = std::max<uint64_t>(30000, inferWarnMs * 2);
            if (take > 1 && adaptiveBatchCap > 1 && inferDurMs >= adaptiveBackoffMs) {
                const std::size_t prevCap = adaptiveBatchCap;
                adaptiveBatchCap =
                    std::max<std::size_t>(1u, std::min(adaptiveBatchCap / 2, take / 2));
                successfulAdaptiveBatches = 0;
                if (adaptiveBatchCap != prevCap) {
                    spdlog::info("EmbeddingService: reducing adaptive sub-batch cap {} -> {} after "
                                 "slow infer "
                                 "({}ms >= {}ms)",
                                 prevCap, adaptiveBatchCap, inferDurMs, adaptiveBackoffMs);
                }
            }

            if (adaptiveBatchCap < adaptiveMaxCap) {
                successfulAdaptiveBatches++;
                if (successfulAdaptiveBatches >= adaptiveGrowthSuccessTarget) {
                    const std::size_t prevCap = adaptiveBatchCap;
                    adaptiveBatchCap = std::min<std::size_t>(adaptiveMaxCap, adaptiveBatchCap * 2);
                    successfulAdaptiveBatches = 0;
                    if (adaptiveBatchCap != prevCap) {
                        spdlog::info("EmbeddingService: increasing adaptive sub-batch cap {} -> {}",
                                     prevCap, adaptiveBatchCap);
                    }
                }
            }

            auto& batchEmbeddings = usedSingleFallback ? fallbackEmbeddings : embedResult.value();
            if (batchEmbeddings.size() != subBatch.size()) {
                spdlog::error("EmbeddingService: embedding count mismatch in sub-batch ({} vs {})",
                              batchEmbeddings.size(), subBatch.size());
                markAllFailed();
                co_return;
            }

            for (size_t local = 0; local < batchEmbeddings.size(); ++local) {
                const size_t chunkIdx = start + local;
                auto& chunk = allChunks[chunkIdx];
                auto& emb = batchEmbeddings[local];
                const auto& doc = docsToEmbed[chunk.docIdx];

                auto& acc = docAccumulators[chunk.docIdx];
                if (acc.sumEmbedding.empty()) {
                    acc.sumEmbedding.assign(emb.size(), 0.0f);
                }
                const size_t dim = std::min(acc.sumEmbedding.size(), emb.size());
                for (size_t j = 0; j < dim; ++j) {
                    acc.sumEmbedding[j] += emb[j];
                }
                acc.sourceChunkIds.push_back(chunk.chunkId);

                yams::vector::VectorRecord rec;
                rec.document_hash = doc.hash;
                rec.chunk_id = chunk.chunkId;
                rec.embedding = std::move(emb);
                rec.model_id = embeddingSpaceIdentity;
                rec.model_version = embeddingProviderVersion;
                rec.embedding_dim = rec.embedding.size();
                rec.content = std::move(subBatch[local]);
                rec.start_offset = chunk.startOffset;
                rec.end_offset = chunk.endOffset;
                rec.level = yams::vector::EmbeddingLevel::CHUNK;
                rec.metadata["name"] = doc.fileName;
                rec.metadata["mime_type"] = doc.mimeType;
                rec.metadata["path"] = doc.filePath;
                insertBuffer.push_back(std::move(rec));

                if (insertBuffer.size() >= insertChunkSize && !flushInsertBuffer()) {
                    markAllFailed();
                    co_return;
                }
            }

            updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
                mon.processedChunks = documentAtATime ? mon.processedChunks + (end - start)
                                                      : std::min<uint64_t>(allChunks.size(), end);
                mon.processedDocs = approxProcessedDocs(mon);
                mon.detail = "infer chunks=" + std::to_string(mon.processedChunks) + "/" +
                             std::to_string(mon.totalChunks);
            });

            start = end;
        }

        if (!flushInsertBuffer()) {
            markAllFailed();
            co_return;
        }

        std::vector<bool> docInserted(docsToEmbed.size(), false);
        for (size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            auto& acc = docAccumulators[docIdx];
            if (acc.sourceChunkIds.empty() || acc.sumEmbedding.empty()) {
                continue;
            }

            float norm = 0.0f;
            for (float v : acc.sumEmbedding) {
                norm += v * v;
            }
            if (norm > 0.0f) {
                norm = std::sqrt(norm);
                for (float& v : acc.sumEmbedding) {
                    v /= norm;
                }
            }

            const auto& doc = docsToEmbed[docIdx];
            semanticSourceDocuments.emplace_back(doc.hash, doc.filePath);
            yams::vector::VectorRecord docRec;
            docRec.document_hash = doc.hash;
            docRec.chunk_id = yams::vector::utils::generateChunkId(doc.hash, 999999);
            docRec.embedding = std::move(acc.sumEmbedding);
            docRec.model_id = embeddingSpaceIdentity;
            docRec.model_version = embeddingProviderVersion;
            docRec.embedding_dim = docRec.embedding.size();
            docRec.content = std::move(docPreviews[docIdx]);
            docRec.level = yams::vector::EmbeddingLevel::DOCUMENT;
            docRec.source_chunk_ids = std::move(acc.sourceChunkIds);
            docRec.metadata["name"] = doc.fileName;
            docRec.metadata["mime_type"] = doc.mimeType;
            docRec.metadata["path"] = doc.filePath;
            insertBuffer.push_back(std::move(docRec));
            docInserted[docIdx] = true;

            if (insertBuffer.size() >= insertChunkSize && !flushInsertBuffer()) {
                markAllFailed();
                co_return;
            }
        }

        if (!flushInsertBuffer()) {
            markAllFailed();
            co_return;
        }

        logPhase("build_records", tBuild,
                 fmt::format("docs={} chunks={} chunk_records={} doc_records={}",
                             docsToEmbed.size(), allChunks.size(), insertedChunkRecords,
                             insertedDocRecords));

        logPhase(
            "vdb_insert", tInsert,
            fmt::format("chunk_records={} doc_records={} total_records={} chunk_size={} result=ok",
                        insertedChunkRecords, insertedDocRecords,
                        insertedChunkRecords + insertedDocRecords, insertChunkSize));

        // Update metadata and repair status for all succeeded documents (single transaction each).
        // Keep semantic graph timing separate: graph construction is part of post-ingest retrieval
        // quality, but it should not be hidden inside "metadata_update" when diagnosing ingestion
        // throughput.
        const auto tMeta = std::chrono::steady_clock::now();
        std::vector<std::string> successHashes;
        successHashes.reserve(docsToEmbed.size());
        for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
            if (!docFailed[docIdx] && docInserted[docIdx]) {
                successHashes.push_back(docsToEmbed[docIdx].hash);
            }
        }
        const auto successCount = successHashes.size();

        if (!successHashes.empty()) {
            auto* writer = getWriteCoordinator_ ? getWriteCoordinator_() : nullptr;
            if (!writer) {
                markAllFailed();
                co_return;
            }
            // Monitor cancellation only stops the NEXT document. Finish the current vectors
            // and committed fence even when the provider requested cancellation during inference.
            auto acknowledged = co_await writer->asyncCompleteEmbeddingDerivations(
                ledger.tokensFor(successHashes), modelName, "EmbeddingService::documentCompletion");
            if (!acknowledged || (documentAtATime && (acknowledged.value().requested != 1 ||
                                                      acknowledged.value().completed != 1))) {
                markAllFailed();
                co_return;
            }
            // Record actual durable success before any fallible tail work. A partial ACK has
            // no identities: retain all tokens; fenced cleanup rejects completed and newer ones.
            const auto committed = acknowledged.value().completed;
            acknowledgedDocs += committed;
            // Count newly committed documents exactly once, even when tail work throws.
            // Failed inputs, terminal skips, and admission reuse are not new completions.
            processed_.fetch_add(committed, std::memory_order_relaxed);
            if (job.fromRepair && repairEmbeddedCounter_) {
                repairEmbeddedCounter_->fetch_add(committed, std::memory_order_relaxed);
            }
            const bool fullAck =
                acknowledged.value().requested == successCount && committed == successCount;
            if (fullAck) {
                for (const auto& hash : successHashes) {
                    ledger.byHash.erase(hash);
                    std::erase_if(attemptTokens,
                                  [&](const auto& token) { return token.hash == hash; });
                }
            }
            updateMonitorCounts(
                [&](InternalEventBus::EmbedJobMonitor& mon) { mon.succeededDocs += committed; });
            if (!fullAck) {
                const auto unacknowledged = successCount - std::min(successCount, committed);
                countedFailureDocs += unacknowledged;
                failed_.fetch_add(unacknowledged, std::memory_order_relaxed);
                updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
                    mon.failedDocs += unacknowledged;
                });
                enqueueAttemptRepairStatusUpdate(successHashes, metadata::RepairStatus::Failed,
                                                 "EmbeddingService::partialCompletion");
                documentBoundaryFailed = true;
                finishMonitor("failed", "embedding completion partially acknowledged");
                // Do not notify all hashes when the ACK cannot identify the committed subset.
                co_return;
            }
        }

        logPhase("metadata_update", tMeta,
                 fmt::format("docs={} model='{}'", successCount, modelName));

        if (job.updateSemanticGraph && getKgStore_) {
            auto kgStore = getKgStore_();
            if (kgStore) {
                const auto tGraph = std::chrono::steady_clock::now();
                std::vector<std::pair<std::string, std::string>> semanticBatch;
                {
                    std::lock_guard<std::mutex> lock(semanticGraphPendingMutex_);
                    auto& pending = semanticGraphPendingByModel_[modelName];
                    pending.insert(pending.end(), semanticSourceDocuments.begin(),
                                   semanticSourceDocuments.end());
                    const bool flushBySize = pending.size() >= 64;
                    const bool flushTail = pendingApprox_.load(std::memory_order_relaxed) == 0 &&
                                           inFlight_.load(std::memory_order_acquire) <= 1;
                    if (flushBySize || flushTail) {
                        semanticBatch.swap(pending);
                        if (pending.empty()) {
                            semanticGraphPendingByModel_.erase(modelName);
                        }
                    }
                }
                if (!semanticBatch.empty()) {
                    updateSemanticNeighborGraph(kgStore, vdb, modelName, semanticBatch);
                }
                logPhase("semantic_graph_update", tGraph,
                         fmt::format("docs={} flushed={} model='{}'",
                                     semanticSourceDocuments.size(), semanticBatch.size(),
                                     modelName));
            }
        } else if (!job.updateSemanticGraph) {
            spdlog::debug(
                "EmbeddingService: semantic neighbor graph update skipped for job={} model='{}'",
                jobTag, modelName);
        }
        updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
            mon.processedChunks = mon.totalChunks;
            mon.processedDocs = mon.succeededDocs + mon.failedDocs + mon.skippedDocs;
            mon.detail = "completed docs=" + std::to_string(successCount);
        });

        if (embeddingsCommittedCallback_ && !successHashes.empty()) {
            embeddingsCommittedCallback_(successHashes);
        }

        logPoolState("job_end");
        finishMonitor("completed", "embedding job completed");

        spdlog::debug("EmbeddingService: batch complete (succeeded={}, skipped={}, failed={})",
                      successCount, skipped, failedGather + (docsToEmbed.size() - successCount));
        co_return;
    };

    // Account admission once, including documents omitted by skipExisting.
    countedFailureDocs += failedGather;
    failed_.fetch_add(failedGather, std::memory_order_relaxed);
    updateMonitorCounts([&](InternalEventBus::EmbedJobMonitor& mon) {
        mon.succeededDocs += completedGatherHashes.size();
        mon.failedDocs += failedGatherHashes.size();
    });
    completedGatherHashes.clear();
    failedGatherHashes.clear();
    failedGather = 0;
    insideDocumentBoundary = documentAtATime;
    YAMS_ZONE_END(processEmbedJobZone);
    for (std::size_t first = 0; first < candidates.size();) {
        if (isJobCanceled() || stop_.load(std::memory_order_acquire)) {
            std::vector<std::string> pending;
            for (std::size_t i = first; i < candidates.size(); ++i) {
                if (!completedAtAdmission.contains(candidates[i].hash)) {
                    pending.push_back(candidates[i].hash);
                }
            }
            enqueueAttemptRepairStatusUpdate(std::move(pending), metadata::RepairStatus::Pending,
                                             "EmbeddingService::unreadPending");
            break;
        }
        const auto last = documentAtATime ? first + 1 : candidates.size();
        co_await processDocuments(first, last);
        first = last;
        failedGather = 0;
        failedGatherHashes.clear();
    }
    insideDocumentBoundary = false;
    finishMonitor(isJobCanceled()          ? "cancelled"
                  : documentBoundaryFailed ? "failed"
                                           : "completed",
                  isJobCanceled()          ? "embedding job canceled"
                  : documentBoundaryFailed ? "embedding job failed"
                                           : "embedding job completed");
}

} // namespace daemon
} // namespace yams
