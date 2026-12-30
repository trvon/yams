#pragma once

#include <yams/core/cpp23_features.hpp>
#include <yams/core/fsm_helpers.h>
#include <yams/core/thread_annotations.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <yams/daemon/components/embedding_service_config.h>
#include <yams/daemon/components/IComponent.h>
#include <yams/daemon/components/InferBatchTracker.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ServiceManagerFsm.h>
#include <yams/metadata/document_metadata.h>

namespace yams {
namespace api {
class IContentStore;
}
namespace metadata {
class MetadataRepository;
class KnowledgeGraphStore;
} // namespace metadata
namespace vector {
class VectorDatabase;
}
namespace daemon {
class WriteCoordinator;
} // namespace daemon
namespace daemon {

class IModelProvider;
class WorkCoordinator;
struct ModelLoadEvent;

// Supported diagnostic observation seam. The service emits canonical microsecond durations but
// never retains samples or owns percentile aggregation; callers must opt in explicitly. This is
// not a product tuning surface and has zero sample-storage cost when unset.
class EmbeddingPhaseTimingSink {
public:
    virtual ~EmbeddingPhaseTimingSink() = default;

    // May be called concurrently from embedding worker threads. Implementations
    // own aggregation and must provide any required synchronization.
    virtual void record(std::string_view phase, std::uint64_t elapsedUs) = 0;
};

/**
 * @brief Embedding service that processes embed jobs from InternalEventBus
 *
 * The service drains queued embed jobs on its strand, tracks in-flight work, and exposes
 * instrumentation used by tuning and health reporting.
 */
class EmbeddingService : public IComponent {
public:
    EmbeddingService(std::shared_ptr<api::IContentStore> store,
                     std::shared_ptr<metadata::MetadataRepository> meta,
                     WorkCoordinator* coordinator, EmbeddingServiceConfig config = {});
    ~EmbeddingService() override;

    const char* getName() const override { return "EmbeddingService"; }
    Result<void> initialize() override;
    void shutdown() override;

    void setProviders(std::function<std::shared_ptr<IModelProvider>()> providerGetter,
                      std::function<std::string()> modelNameGetter,
                      std::function<std::shared_ptr<yams::vector::VectorDatabase>()> dbGetter,
                      std::function<std::shared_ptr<metadata::KnowledgeGraphStore>()> kgGetter = {},
                      std::function<Result<std::string>(const std::string&,
                                                        std::function<void(const ModelLoadEvent&)>)>
                          ensureModelReady = {});

    // Configure before start(), like providers. Unset means automatic maintenance is
    // ineligible; explicit rebuild/backfill APIs remain usable by standalone callers.
    void setStartupStateGetter(std::function<ServiceManagerState()> getter) {
        getStartupState_ = std::move(getter);
    }

    void setWriteCoordinatorGetter(std::function<WriteCoordinator*()> getter) {
        getWriteCoordinator_ = std::move(getter);
    }

    std::size_t processed() const { return processed_.load(); }
    std::size_t failed() const { return failed_.load(); }
    std::size_t queuedJobs() const;
    std::size_t inFlightJobs() const;
    std::size_t activeInferSubBatches() const;
    uint64_t inferSubBatchStartedCount() const;
    uint64_t inferSubBatchCompletedCount() const;
    uint64_t inferSubBatchLastDurationMs() const;
    uint64_t inferSubBatchMaxDurationMs() const;
    uint64_t inferSubBatchWarnCount() const;
    uint64_t inferOldestActiveMs() const;
    uint64_t semanticEdgesCreated() const {
        return semanticEdgesCreated_.load(std::memory_order_relaxed);
    }
    uint64_t semanticDocsProcessed() const {
        return semanticDocsProcessed_.load(std::memory_order_relaxed);
    }
    uint64_t semanticUpdateErrors() const {
        return semanticUpdateErrors_.load(std::memory_order_relaxed);
    }
    void setPhaseTimingSink(std::shared_ptr<EmbeddingPhaseTimingSink> sink) {
        phaseTimingSink_.store(std::move(sink), std::memory_order_release);
    }

    /// Called with the hashes of the documents a job committed vectors for (new or re-embedded),
    /// after the vector insert and before readiness is published.
    void setEmbeddingsCommittedCallback(std::function<void(const std::vector<std::string>&)> cb);
    /// Called with the hashes of documents whose semantic_neighbor edges the idle backfill wrote,
    /// once the backlog is drained (or enough has accumulated). A topology snapshot built before
    /// those edges existed is stale; this is the signal to rebuild it. Set before start.
    void
    setSemanticNeighborsBackfilledCallback(std::function<void(const std::vector<std::string>&)> cb);
    /// Counter that documents embedded for EmbedJob::fromRepair jobs are added to (the status
    /// field repair_embeddings_generated). Set before start; the counter must outlive the service.
    void setRepairEmbeddedCounter(std::atomic<std::uint64_t>* counter) {
        repairEmbeddedCounter_ = counter;
    }

    // Exposes the immutable effective safeguard and its provenance for status/tests.
    EffectiveEmbeddingServiceConfig effectiveConcurrencyPolicy() const;

    // Wipes semantic_neighbor edges and rebuilds against every vdb doc in one
    // pass. Per-job rebuilds make each doc's top-K depend on job-completion
    // order; a corpus-wide pass is deterministic.
    Result<std::size_t> rebuildSemanticNeighborGraphForCorpus(const std::string& modelName);

    // Bounded backfill: finds up to `batchLimit` document nodes that have no
    // outbound semantic_neighbor edges and runs the per-doc edge-construction
    // path for them. Does NOT wipe existing edges. Returns the number of
    // source docs processed (i.e. how big the next batch should be smaller).
    Result<std::size_t> backfillSemanticNeighborGraph(const std::string& modelName,
                                                      std::size_t batchLimit);

    void start();

private:
    friend class EmbeddingServiceTimingTestAccess;

    static EffectiveEmbeddingServiceConfig
    resolveConcurrencyPolicy(const EmbeddingServiceConfig& config);

    bool semanticBackfillEligible(bool daemonIdle) const;

    // Parallel poller that dispatches jobs to work executor
    boost::asio::awaitable<void> channelPoller();

    // Runs on work executor threads; suspends at document completion fences.
    boost::asio::awaitable<void> processEmbedJob(InternalEventBus::EmbedJob job);
    void updateSemanticNeighborGraph(
        const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
        const std::shared_ptr<yams::vector::VectorDatabase>& vdb, const std::string& modelName,
        const std::vector<std::pair<std::string, std::string>>& sourceDocuments,
        bool sourceAllCorpus = false);
    void updateSemanticNeighborGraphUnlocked(
        const std::shared_ptr<metadata::KnowledgeGraphStore>& kgStore,
        const std::shared_ptr<yams::vector::VectorDatabase>& vdb, const std::string& modelName,
        const std::vector<std::pair<std::string, std::string>>& sourceDocuments,
        bool sourceAllCorpus, std::vector<std::string>* linkedSources = nullptr);
    void recordPhaseTiming(std::string_view phase, std::chrono::steady_clock::time_point start);
    void enqueueRepairStatusUpdate(std::vector<std::string> hashes, metadata::RepairStatus status,
                                   std::string source,
                                   std::vector<metadata::EmbeddingDerivationToken> tokens);

    const EmbeddingServiceConfig config_;
    const EffectiveEmbeddingServiceConfig effectiveConfig_;
    std::shared_ptr<api::IContentStore> store_;
    std::shared_ptr<metadata::MetadataRepository> meta_;
    WorkCoordinator* coordinator_;
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;

    std::function<std::shared_ptr<IModelProvider>()> getModelProvider_;
    std::function<std::string()> getPreferredModel_;
    std::function<std::shared_ptr<yams::vector::VectorDatabase>()> getVectorDatabase_;
    std::function<std::shared_ptr<metadata::KnowledgeGraphStore>()> getKgStore_;
    std::function<WriteCoordinator*()> getWriteCoordinator_;
    std::function<ServiceManagerState()> getStartupState_;
    std::function<Result<std::string>(const std::string&,
                                      std::function<void(const ModelLoadEvent&)>)>
        ensureModelReady_;
    std::function<void(const std::vector<std::string>&)> embeddingsCommittedCallback_;
    std::function<void(const std::vector<std::string>&)> semanticNeighborsBackfilledCallback_;
    // Documents the backfill wrote edges for and has not reported yet. Guarded by
    // semanticGraphMutationMutex_.
    std::vector<std::string> semanticBackfillUnreported_;
    static constexpr std::size_t kSemanticBackfillReportThreshold{4096};

    enum class LifecycleState : std::uint8_t { Idle, Running, Stopping, Stopped };

    [[nodiscard]] bool isStopping() const noexcept {
        const auto s = lifecycle_.load(std::memory_order_acquire);
        return s == LifecycleState::Stopping || s == LifecycleState::Stopped;
    }

    yams::core::AtomicFsm<LifecycleState> lifecycle_{LifecycleState::Idle};
    std::uint64_t stageActivityToken_{0};
    bool pollerActive_{false};
    std::shared_ptr<boost::asio::steady_timer> pollerWakeTimer_;
    std::atomic<std::size_t> processed_{0};
    std::atomic<std::uint64_t>* repairEmbeddedCounter_{nullptr};
    std::atomic<std::size_t> failed_{0};
    std::atomic<std::size_t> inFlight_{0}; // PBI-05b: parallel job tracking
    // pendingJobs_ is owned by the channelPoller coroutine; expose an approximate size
    // for status/benchmarks without cross-thread container access.
    std::atomic<std::size_t> pendingApprox_{0};
    mutable std::mutex lifecycleMutex_;
    std::condition_variable lifecycleCv_;
    std::string lastDispatchedModel_;

    // Infer watchdog/instrumentation
    InferBatchTracker inferTracker_;
    std::atomic<uint64_t> semanticEdgesCreated_{0};
    std::atomic<uint64_t> semanticDocsProcessed_{0};
    std::atomic<uint64_t> semanticUpdateErrors_{0};

    // Idle-tick semantic_neighbor backfill: counts consecutive idle ticks since
    // the last drain attempt. Bounded — not actually unbounded growth, just used
    // to throttle the call frequency.
    std::size_t semanticBackfillIdleTicks_{0};
    static constexpr std::size_t kSemanticBackfillIdleTickThreshold{4};
    static constexpr std::size_t kSemanticBackfillBatchLimit{64};
    yams::features::AtomicSharedPtr<EmbeddingPhaseTimingSink> phaseTimingSink_;
    struct SemanticCorpusEntry {
        std::string hash;
        std::string filePath;
        std::vector<float> embedding;
        float invNorm{0.0f};
    };
    mutable std::mutex semanticCorpusMutex_;
    std::unordered_map<std::string, SemanticCorpusEntry>
        semanticCorpusCache_ YAMS_GUARDED_BY(semanticCorpusMutex_);
    mutable std::mutex semanticNodeIdCacheMutex_;
    std::unordered_map<std::string, std::optional<std::int64_t>>
        semanticNodeIdCache_ YAMS_GUARDED_BY(semanticNodeIdCacheMutex_);
    // Serializes semantic relation writers. Corpus rebuild holds this across
    // clear + reconstruction; backfill holds it across missing-node discovery
    // + write so a stale discovery cannot mutate the rebuilt relation.
    std::mutex semanticGraphMutationMutex_;
    mutable std::mutex semanticGraphPendingMutex_;
    std::unordered_map<std::string, std::vector<std::pair<std::string, std::string>>>
        semanticGraphPendingByModel_ YAMS_GUARDED_BY(semanticGraphPendingMutex_);
    yams::features::AtomicSharedPtr<SpscQueue<InternalEventBus::EmbedJob>> embedChannel_;
    std::vector<InternalEventBus::EmbedJob> pendingJobs_;
};

} // namespace daemon
} // namespace yams
