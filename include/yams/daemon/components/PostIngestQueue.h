// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <variant>
#include <vector>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/steady_timer.hpp>
#include <yams/core/fsm_helpers.h>
#include <yams/core/thread_annotations.h>
#include <yams/daemon/components/ExtractionRouter.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/metadata/document_metadata.h>
#include <yams/search/query_concept_extractor.h>

namespace yams::api {
class IContentStore;
}

namespace yams::metadata {
class MetadataRepository;
class ContentIndexWriter;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::daemon {
class KnowledgeGraphCompletion;
} // namespace yams::daemon

namespace yams::extraction {
class IContentExtractor;
}

namespace yams::daemon {

class ExternalEntityProviderAdapter;
class GraphComponent;
class WorkCoordinator;
struct WriteBatch;
class WriteCoordinator;

/// Clean-room staged post-ingestion pipeline:
///   Stage 0 (Extraction): priority RPC/bulk intake -> batch SQLite metadata+tags fetch ->
///                         content extraction -> ContentIndexWriter FTS5 commit -> downstream
///                         fanout (Embed, KG, Entity, Title).
///   Stage 1 (KnowledgeGraph): graph batch ingest + KG completion barrier.
///   Stage 2 (Symbol): retired in v0.20 (slot retained for stable enum/metrics indices).
///   Stage 3 (Entity): binary entity providers reading shared content buffer in place.
///   Stage 4 (Title): GLiNER title + NL entity graph construction.
///
/// Design invariants:
/// - Event-driven cancellable wake timers per stage (woken on enqueue, completion, resume, stop).
/// - Zero hot-path mutexes (lock-free atomic timing array, lock-free atomic in-flight bounds).
/// - Zero worker-thread sleep_for loops and zero leaked shutdown timers.
/// - ResourceGovernor admission checked on every stage dispatch.
class PostIngestQueue {
public:
    static constexpr double kKgBackpressureThreshold = 0.85;

    struct Timing {
        std::uint64_t calls{0};
        std::uint64_t totalMs{0};
        std::uint64_t maxMs{0};
        std::uint64_t totalUs{0};
        std::uint64_t maxUs{0};
        std::int64_t firstStartMs{0};
        std::int64_t lastEndMs{0};
    };

    struct BatchMetrics {
        std::uint64_t extractionBatches{0};
        std::uint64_t extractionTasks{0};
        std::uint64_t extractionSuccesses{0};
        std::uint64_t extractionFailures{0};
        std::uint64_t embedJobsEmitted{0};
        std::uint64_t embedDocsEmitted{0};
        std::uint64_t embedPreparedDocsEmitted{0};
        std::uint64_t embedHashOnlyDocsEmitted{0};
        std::uint64_t contentIndexCalls{0};
        std::uint64_t contentIndexEntries{0};
        std::uint64_t contentIndexChunks{0};
        std::uint64_t contentIndexMaxEntries{0};
        std::uint64_t contentIndexMaxChunkEntries{0};
    };

    struct MetricsSnapshot {
        std::unordered_map<std::string, Timing> timings;
        BatchMetrics batches;
    };

    struct Task {
        std::string hash;
        std::string mime{};
        int64_t documentId{-1};
        std::string filePath{};
        bool noEmbeddings{false};
    };

    struct PreparedMetadataEntry {
        int64_t documentId = 0;
        std::string hash;
        std::string knowledgeGraphToken;
        std::string fileName;
        std::string filePath;
        std::string title;
        std::string extractedText;
        std::string mimeType;
        std::string extension;
        std::vector<std::string> tags;
        std::string language;
        std::shared_ptr<std::vector<std::byte>> contentBytes;
        bool priorContentExtracted = false;
        metadata::ExtractionStatus priorExtractionStatus = metadata::ExtractionStatus::Pending;

        bool shouldDispatchKg = true;
        bool shouldDispatchEntity = false;
        bool shouldDispatchTitle = false;
        bool preserveTitle = false;
        bool shouldDispatchEmbed = true;
        std::string titleTextSnippet;
    };

    struct ExtractionFailure {
        int64_t documentId = 0;
        std::string hash;
        std::string errorMessage;
    };

    struct DispatchBatchContext {
        std::unordered_map<std::string, std::shared_ptr<std::vector<std::byte>>> contentByHash;
        std::unordered_map<const PreparedMetadataEntry*, std::shared_ptr<KnowledgeGraphCompletion>>
            kgCompletions;
        bool allowEmbed{true};
    };

    using Router = ExtractionRouter<PreparedMetadataEntry, DispatchBatchContext>;

    /// Runtime-modifiable dynamic router governing enrichment stage dispatch.
    /// Callers and plugins may upsert, replace, remove, or toggle routes without locks on the
    /// hot path (RCU immutable snapshots).
    Router& router() noexcept { return router_; }
    const Router& router() const noexcept { return router_; }

    enum class Stage : std::uint8_t {
        Extraction = 0,
        KnowledgeGraph,
        Symbol, // Retired in v0.20; slot kept for stable indices
        Entity,
        Title
    };
    static constexpr std::size_t kStageCount = 5;
    static constexpr std::size_t kLimiterCount = 6;
    static constexpr std::array<const char*, kStageCount> kStageNames = {
        "Extraction", "KnowledgeGraph", "Symbol", "Entity", "Title"};

    PostIngestQueue(std::shared_ptr<api::IContentStore> store,
                    std::shared_ptr<metadata::MetadataRepository> meta,
                    std::vector<std::shared_ptr<extraction::IContentExtractor>> extractors,
                    std::shared_ptr<metadata::KnowledgeGraphStore> kg,
                    std::shared_ptr<GraphComponent> graphComponent, WorkCoordinator* coordinator,
                    WorkCoordinator* entityCoordinator, std::size_t capacity = 1000);
    ~PostIngestQueue();

    void start();
    void stop();

    void enqueue(Task t);
    void enqueueBatch(std::vector<Task> tasks);
    void enqueueRpcBatch(std::vector<Task> tasks);
    bool tryEnqueue(const Task& t);
    bool tryEnqueue(Task&& t);

    std::size_t size() const;
    std::size_t processed() const { return processed_.load(std::memory_order_relaxed); }
    std::size_t failed() const { return failed_.load(std::memory_order_relaxed); }

    std::uint64_t titleNlDocsProcessed() const {
        return titleNlDocsProcessed_.load(std::memory_order_relaxed);
    }
    std::uint64_t titleNlDocsWithEntities() const {
        return titleNlDocsWithEntities_.load(std::memory_order_relaxed);
    }
    std::uint64_t titleNlEntitiesExtracted() const {
        return titleNlEntitiesExtracted_.load(std::memory_order_relaxed);
    }
    std::uint64_t deferredDocEntitiesQueued() const {
        return deferredDocEntitiesQueued_.load(std::memory_order_relaxed);
    }
    std::uint64_t deferredDocEntityQueueFailures() const {
        return deferredDocEntityQueueFailures_.load(std::memory_order_relaxed);
    }
    std::uint64_t segmentNodesCreated() const {
        return segmentNodesCreated_.load(std::memory_order_relaxed);
    }
    std::uint64_t segmentEdgesCreated() const {
        return segmentEdgesCreated_.load(std::memory_order_relaxed);
    }
    std::uint64_t entitySegmentEdgesCreated() const {
        return entitySegmentEdgesCreated_.load(std::memory_order_relaxed);
    }

    /// Wake the extraction stage loop immediately when an external producer (e.g. RepairService
    /// stuck-document recovery) pushes directly to the post-ingest event-bus channel.
    void notifyExtractionReady() { signalWake(Stage::Extraction); }
    std::uint64_t bodySegmentNodesCreated() const {
        return bodySegmentNodesCreated_.load(std::memory_order_relaxed);
    }
    std::uint64_t bodyEntitySegmentEdgesCreated() const {
        return bodyEntitySegmentEdgesCreated_.load(std::memory_order_relaxed);
    }

    // Legacy compatibility accessors (retired counters).
    static constexpr std::uint64_t filesAdded() noexcept { return 0; }
    static constexpr std::uint64_t directoriesAdded() noexcept { return 0; }
    static constexpr std::uint64_t filesProcessed() noexcept { return 0; }
    static constexpr std::uint64_t directoriesProcessed() noexcept { return 0; }
    static constexpr double latencyMsEma() noexcept { return 0.0; }
    static constexpr double ratePerSecEma() noexcept { return 0.0; }

    std::size_t capacity() const { return capacity_.load(std::memory_order_acquire); }
    MetricsSnapshot metricsSnapshot() const;
    void resetMetrics();

#ifdef YAMS_TEST_PROVIDER_CONTROLS
    static void testing_setPreparedEmbedBatchPayloadBytes(std::size_t bytes);
    static void testing_resetPreparedEmbedBatchPayloadBytes();
#endif

    std::uint64_t backpressureRejects() const {
        return backpressureRejects_.load(std::memory_order_relaxed);
    }
    double kgFillRatio(std::size_t* depthOut = nullptr, std::size_t* capacityOut = nullptr) const {
        return kgChannelFillRatio(depthOut, capacityOut);
    }

    [[nodiscard]] bool started() const { return anyStageStarted(); }

    std::size_t extractionInFlight() const {
        return stageInFlight_[0].load(std::memory_order_relaxed);
    }
    std::size_t kgInFlight() const { return stageInFlight_[1].load(std::memory_order_relaxed); }
    std::size_t symbolInFlight() const { return 0; }
    std::size_t entityInFlight() const { return stageInFlight_[3].load(std::memory_order_relaxed); }
    std::size_t titleInFlight() const { return stageInFlight_[4].load(std::memory_order_relaxed); }
    std::size_t totalInFlight() const {
        std::size_t total = 0;
        for (std::size_t i = 0; i < kStageCount; ++i) {
            total += stageInFlight_[i].load(std::memory_order_relaxed);
        }
        return total;
    }

    std::size_t kgQueueDepth() const;
    std::size_t symbolQueueDepth() const { return 0; }
    std::size_t entityQueueDepth() const;
    std::size_t titleQueueDepth() const;

    static std::size_t maxExtractionConcurrent();
    static std::size_t maxKgConcurrent();
    static std::size_t maxEntityConcurrent();
    static std::size_t maxTitleConcurrent();

    void setBatchCoalesceWindow(std::chrono::milliseconds window) {
        constexpr auto kMaxWindow = std::chrono::milliseconds{20};
        const auto bounded = std::clamp(window, std::chrono::milliseconds{0}, kMaxWindow);
        batchCoalesceMs_.store(static_cast<std::uint32_t>(bounded.count()),
                               std::memory_order_relaxed);
    }

    void pauseStage(Stage stage);
    void resumeStage(Stage stage);
    [[nodiscard]] bool isStagePaused(Stage stage) const;
    void setKnowledgeGraphEnabled(bool enabled);
    void pauseAll();
    void resumeAll();

    void setExtractors(std::vector<std::shared_ptr<extraction::IContentExtractor>> extractors) {
        std::lock_guard<std::mutex> lock(configMutex_);
        extractors_ = std::move(extractors);
    }
    void setEntityProviders(std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> providers);
    void setTitleExtractor(search::EntityExtractionFunc extractor);
    void setWriteCoordinator(WriteCoordinator* coord) { writeCoordinator_ = coord; }

    using DrainCallback = std::function<void()>;
    void setDrainCallback(DrainCallback callback) {
        std::lock_guard<std::mutex> lock(configMutex_);
        drainCallback_ = std::move(callback);
    }

    using LexicalDeltaCommittedCallback = std::function<void(std::size_t)>;
    void setLexicalDeltaCommittedCallback(LexicalDeltaCommittedCallback callback) {
        std::lock_guard<std::mutex> lock(configMutex_);
        lexicalDeltaCommittedCallback_ = std::move(callback);
    }

    [[nodiscard]] search::EntityExtractionFunc getTitleExtractor() const;
    [[nodiscard]] bool hasTitleExtractor() const;

#ifdef YAMS_TESTING
    bool testing_commitAndDispatchKg(std::vector<PreparedMetadataEntry>& entries) {
        std::vector<ExtractionFailure> failures;
        commitBatchResults(entries, failures);
        dispatchViaRouter(entries, /*allowEmbed=*/false);
        return failures.empty();
    }
    void testing_commitBatchResults(std::vector<PreparedMetadataEntry>& entries,
                                    std::vector<ExtractionFailure>& failures) {
        commitBatchResults(entries, failures);
    }
    void testing_processEntityExtractionBatch(
        std::vector<InternalEventBus::EntityExtractionJob>&& jobs) {
        processEntityExtractionBatch(std::move(jobs));
    }
    void
    testing_processTitleExtractionBatch(std::vector<InternalEventBus::TitleExtractionJob>&& jobs) {
        processTitleExtractionBatch(std::move(jobs));
    }
    void testing_dispatchNonEmbeddingStages(const PreparedMetadataEntry& entry) {
        std::vector<PreparedMetadataEntry> one{entry};
        dispatchViaRouter(one, /*allowEmbed=*/false);
    }
    void testing_detachKgChannel() { kgChannel_.reset(); }
    void testing_deferKgJob(InternalEventBus::KgJob job) { deferKgJob(std::move(job)); }
    void testing_schedulePendingKgDrain() { schedulePendingKgDrain(); }
    std::size_t testing_pendingKgJobs() const { return pendingKgJobCount(); }
#endif

private:
    enum class TimingPhase : std::size_t {
        ProcessBatch = 0,
        PrepareMetadata,
        CommitBatchResults,
        CommitContentIndex,
        CommitFailures,
        DispatchSuccesses,
        DispatchSetupConfig,
        DispatchSetupChunker,
        DispatchEmbedPrepare,
        DispatchEmbedEnqueue,
        DispatchContentLoad,
        DispatchKgEnqueue,
        DispatchEntityEnqueue,
        DispatchTitleEnqueue,
        KgQueueWait,
        KgMarkConsumed,
        KgBuildContexts,
        KgGraphComponent,
        KgProcessBatch,
        TitleProcess,
        TitleGlinerInfer,
        Count
    };
    static constexpr std::size_t kTimingPhaseCount = static_cast<std::size_t>(TimingPhase::Count);
    static constexpr std::array<const char*, kTimingPhaseCount> kTimingPhaseNames = {
        "process_batch",           "prepare_metadata",       "commit_batch_results",
        "commit_content_index",    "commit_failures",        "dispatch_successes",
        "dispatch_setup_config",   "dispatch_setup_chunker", "dispatch_embed_prepare",
        "dispatch_embed_enqueue",  "dispatch_content_load",  "dispatch_kg_enqueue",
        "dispatch_entity_enqueue", "dispatch_title_enqueue", "kg_queue_wait",
        "kg_mark_consumed",        "kg_build_contexts",      "kg_graph_component",
        "kg_process_batch",        "title_process",          "title_gliner_infer",
    };

    struct AtomicTiming {
        std::atomic<std::uint64_t> calls{0};
        std::atomic<std::uint64_t> totalUs{0};
        std::atomic<std::uint64_t> maxUs{0};
        std::atomic<std::int64_t> firstStartMs{0};
        std::atomic<std::int64_t> lastEndMs{0};
    };

    void registerDefaultRoutes();
    void dispatchEmbedRoute(std::span<PreparedMetadataEntry* const> matched,
                            DispatchBatchContext& ctx);
    void dispatchViaRouter(std::vector<PreparedMetadataEntry>& entries, bool allowEmbed);

    void recordTiming(TimingPhase phase, std::chrono::steady_clock::time_point start) noexcept;
    void recordTimingDuration(TimingPhase phase,
                              std::chrono::steady_clock::duration elapsed) noexcept;
    void recordTimingAggregate(TimingPhase phase, std::uint64_t calls, std::uint64_t totalUs,
                               std::uint64_t maxUs) noexcept;

    void initializeChannels();
    void enqueueBatchToChannel(
        std::vector<Task> tasks,
        const std::shared_ptr<SpscQueue<InternalEventBus::PostIngestTask>>& channel,
        const char* operation);

    template <typename Job, typename PopFn, typename ProcessFn>
    boost::asio::awaitable<void>
    runStageLoop(Stage stage, boost::asio::any_io_executor workerExecutor,
                 std::function<std::size_t()> maxConcurrentFn,
                 std::function<std::size_t()> batchSizeFn, PopFn popBatch, ProcessFn processBatch);

    boost::asio::awaitable<void> extractionLoop();
    boost::asio::awaitable<void> kgLoop();
    boost::asio::awaitable<void> entityLoop();
    boost::asio::awaitable<void> titleLoop();

    void registerWakeTimer(Stage stage, std::shared_ptr<boost::asio::steady_timer> timer);
    void clearWakeTimer(Stage stage);
    void signalWake(Stage stage);
    void signalAllWakes();

    void publishStageActivity(std::size_t index, bool active);
    void refreshStageAvailability();
    void checkDrainAndSignal();
    void notifyLifecycle();

    void deferKgJob(InternalEventBus::KgJob job);
    void schedulePendingKgDrain();
    boost::asio::awaitable<void> drainPendingKgJobs();
    void cancelPendingKgJobs(bool countAsDrop, const char* reason);
    std::size_t pendingKgJobCount() const;

    bool anyStageStarted() const noexcept;
    bool allStagesStopped() const noexcept;
    bool shutdownQuiesced() const noexcept;
    std::size_t resolveChannelCapacity() const;
    double kgChannelFillRatio(std::size_t* depthOut = nullptr,
                              std::size_t* capacityOut = nullptr) const;
    bool isKgChannelBackpressured() const;

    std::variant<PreparedMetadataEntry, ExtractionFailure> prepareMetadataEntry(
        const std::string& hash, const std::string& mime, const metadata::DocumentInfo& info,
        const std::vector<std::string>& tags,
        const std::vector<std::shared_ptr<ExternalEntityProviderAdapter>>& entityProviders);

    void processExtractionBatch(std::vector<InternalEventBus::PostIngestTask>&& tasks);
    void commitBatchResults(std::vector<PreparedMetadataEntry>& successes,
                            std::vector<ExtractionFailure>& failures);
    void dispatchSuccesses(std::vector<PreparedMetadataEntry>& successes);
    std::shared_ptr<std::vector<std::byte>> getOrLoadDispatchContent(
        const std::string& hash,
        std::unordered_map<std::string, std::shared_ptr<std::vector<std::byte>>>& contentByHash);

    void dispatchToKgChannel(const std::string& hash, int64_t docId, const std::string& filePath,
                             std::vector<std::string> tags,
                             std::shared_ptr<std::vector<std::byte>> contentBytes,
                             const std::string& knowledgeGraphToken,
                             std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion);
    void dispatchToEntityChannel(const std::string& hash, int64_t docId,
                                 const std::string& filePath, const std::string& extension,
                                 std::shared_ptr<std::vector<std::byte>> contentBytes);
    void dispatchToTitleChannel(const std::string& hash, int64_t docId,
                                const std::string& textSnippet, const std::string& fallbackTitle,
                                const std::string& filePath, const std::string& language,
                                const std::string& mimeType, bool preserveTitle,
                                const std::string& knowledgeGraphToken,
                                std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion);

    void processKnowledgeGraphBatch(std::vector<InternalEventBus::KgJob>&& jobs);
    void processEntityExtractionBatch(std::vector<InternalEventBus::EntityExtractionJob>&& jobs);
    void processEntityExtractionStage(const std::string& hash, int64_t docId,
                                      const std::string& filePath, const std::string& extension,
                                      const std::vector<std::byte>* contentBytes);
    void processTitleExtractionBatch(std::vector<InternalEventBus::TitleExtractionJob>&& jobs);
    void processTitleExtractionStage(
        const std::string& hash, int64_t docId, const std::string& textSnippet,
        const std::string& fallbackTitle, const std::string& filePath, const std::string& language,
        const std::string& mimeType, bool preserveTitle, const std::string& knowledgeGraphToken,
        const std::shared_ptr<KnowledgeGraphCompletion>& knowledgeGraphCompletion,
        std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>>* pendingTitleUpdates,
        WriteBatch* pendingBatch);
    std::string deriveTitle(const std::string& text, const std::string& fileName,
                            const std::string& mimeType, const std::string& language) const;

    void requeueMissedEntityExtractions();

    std::shared_ptr<api::IContentStore> store_;
    std::shared_ptr<metadata::MetadataRepository> meta_;
    std::unique_ptr<metadata::ContentIndexWriter> contentIndexWriter_;
    std::shared_ptr<metadata::KnowledgeGraphStore> kg_;
    std::shared_ptr<GraphComponent> graphComponent_;
    WorkCoordinator* coordinator_{nullptr};
    WorkCoordinator* entityCoordinator_{nullptr};
    WriteCoordinator* writeCoordinator_{nullptr};

    // Dynamic RCU extraction/enrichment router
    Router router_;

    // Cold-path config mutex (entityProviders_, extractors_, titleExtractor_, callbacks)
    mutable std::mutex configMutex_;
    std::vector<std::shared_ptr<extraction::IContentExtractor>>
        extractors_ YAMS_GUARDED_BY(configMutex_);
    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>>
        entityProviders_ YAMS_GUARDED_BY(configMutex_);
    search::EntityExtractionFunc titleExtractor_ YAMS_GUARDED_BY(configMutex_);
    DrainCallback drainCallback_ YAMS_GUARDED_BY(configMutex_);
    LexicalDeltaCommittedCallback lexicalDeltaCommittedCallback_ YAMS_GUARDED_BY(configMutex_);

    enum class QueueLifecycle : std::uint8_t { Idle, Running, Stopping, Stopped };

    // Lifecycle & stage state
    mutable std::mutex lifecycleMutex_;
    std::condition_variable lifecycleCv_;
    yams::core::AtomicFsm<QueueLifecycle> lifecycle_{QueueLifecycle::Idle};
    std::atomic<bool> stop_{false};
    std::atomic<bool> knowledgeGraphEnabled_{true};
    std::atomic<bool> wasActive_{false};
    std::atomic<std::size_t> capacity_{1000};
    std::atomic<std::uint32_t> batchCoalesceMs_{0};
    std::atomic<std::size_t> callbacksInFlight_{0};

    std::array<std::atomic<bool>, kStageCount> stageStarted_{};
    std::array<std::atomic<bool>, kStageCount> stagePaused_{};
    std::array<std::atomic<std::size_t>, kStageCount> stageInFlight_{};
    std::array<std::uint64_t, kStageCount> stageActivityTokens_{};
    std::array<bool, kStageCount> stageActivityPublished_{};

    // Event-driven wake timers (one per stage, cleared on coroutine exit)
    mutable std::mutex wakeTimerMutex_;
    std::array<std::shared_ptr<boost::asio::steady_timer>, kStageCount>
        wakeTimers_ YAMS_GUARDED_BY(wakeTimerMutex_){};

    // Bounded deferred KG jobs retained when kg_jobs channel is saturated
    mutable std::mutex pendingKgMutex_;
    std::deque<InternalEventBus::KgJob> pendingKgJobs_ YAMS_GUARDED_BY(pendingKgMutex_);
    std::atomic<bool> pendingKgDrainScheduled_{false};

    // Cached EventBus channels (resolved once in constructor / start)
    // Set once in the constructor. Metrics and tuning threads read these without a lock from the
    // moment the queue is published, which is before start().
    std::shared_ptr<SpscQueue<InternalEventBus::PostIngestTask>> postIngestChannel_;
    std::shared_ptr<SpscQueue<InternalEventBus::PostIngestTask>> postIngestRpcChannel_;
    std::shared_ptr<SpscQueue<InternalEventBus::KgJob>> kgChannel_;
    std::shared_ptr<SpscQueue<InternalEventBus::EntityExtractionJob>> entityChannel_;
    std::shared_ptr<SpscQueue<InternalEventBus::TitleExtractionJob>> titleChannel_;
    std::shared_ptr<SpscQueue<InternalEventBus::EmbedJob>> embedChannel_;

    // Lock-free metrics & atomic timing array
    std::array<AtomicTiming, kTimingPhaseCount> timings_{};
    std::atomic<std::size_t> processed_{0};
    std::atomic<std::size_t> failed_{0};
    std::atomic<std::uint64_t> backpressureRejects_{0};
    std::atomic<std::uint64_t> extractionBatches_{0};
    std::atomic<std::uint64_t> extractionTasks_{0};
    std::atomic<std::uint64_t> extractionSuccesses_{0};
    std::atomic<std::uint64_t> extractionFailures_{0};
    std::atomic<std::uint64_t> embedJobsEmitted_{0};
    std::atomic<std::uint64_t> embedDocsEmitted_{0};
    std::atomic<std::uint64_t> embedPreparedDocsEmitted_{0};
    std::atomic<std::uint64_t> embedHashOnlyDocsEmitted_{0};
    std::atomic<std::uint64_t> contentIndexCalls_{0};
    std::atomic<std::uint64_t> contentIndexEntries_{0};
    std::atomic<std::uint64_t> contentIndexChunks_{0};
    std::atomic<std::uint64_t> contentIndexMaxEntries_{0};
    std::atomic<std::uint64_t> contentIndexMaxChunkEntries_{0};
    std::atomic<std::uint64_t> titleNlDocsProcessed_{0};
    std::atomic<std::uint64_t> titleNlDocsWithEntities_{0};
    std::atomic<std::uint64_t> titleNlEntitiesExtracted_{0};
    std::atomic<std::uint64_t> deferredDocEntitiesQueued_{0};
    std::atomic<std::uint64_t> deferredDocEntityQueueFailures_{0};
    std::atomic<std::uint64_t> segmentNodesCreated_{0};
    std::atomic<std::uint64_t> segmentEdgesCreated_{0};
    std::atomic<std::uint64_t> entitySegmentEdgesCreated_{0};
    std::atomic<std::uint64_t> bodySegmentNodesCreated_{0};
    std::atomic<std::uint64_t> bodyEntitySegmentEdgesCreated_{0};
    std::atomic<std::uint64_t> entityDispatched_{0};
};

} // namespace yams::daemon
