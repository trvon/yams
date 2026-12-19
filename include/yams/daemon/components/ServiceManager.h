#pragma once

#include <yams/core/cpp23_features.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "IComponent.h"
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/common/pattern_utils.h>
#include <yams/compat/thread_stop_compat.h>
#include <yams/core/types.h>
#include <yams/daemon/components/AsyncInitOrchestrator.h>
#include <yams/daemon/components/CheckpointManager.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DatabaseManager.h>
#include <yams/daemon/components/EmbeddingLifecycleManager.h>
#include <yams/daemon/components/EmbeddingProviderFsm.h>
#include <yams/daemon/components/EmbeddingService.h>
#include <yams/daemon/components/GrepTrigramIndexer.h>
#include <yams/daemon/components/IngestMetricsPublisher.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/PluginHostFsm.h>
#include <yams/daemon/components/PluginManager.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/RepairServiceHost.h>
#include <yams/daemon/components/RequestExecutor.h>
#include <yams/daemon/components/SearchAdmissionController.h>
#include <yams/daemon/components/SearchComponent.h>
#include <yams/daemon/components/SearchEngineFsm.h>
#include <yams/daemon/components/SearchEngineManager.h>
#include <yams/daemon/components/ServiceManagerFsm.h>
#include <yams/daemon/components/SessionWatcher.h>
#include <yams/daemon/components/startup_phase.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/test_hooks.h>
#include <yams/daemon/components/TopologyManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningConfig.h>
#include <yams/daemon/components/VectorSystemManager.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/retrieval_session.h>
#include <yams/daemon/resource/abi_entity_extractor_adapter.h>
#include <yams/daemon/resource/external_plugin_host.h>
#include <yams/daemon/resource/plugin_host.h>
#include <yams/extraction/content_extractor.h>
#include <yams/memory_sync/apply_health.h>
#include <yams/profiling.h>
#include <yams/search/search_engine.h>
#include <yams/search/search_execution_context.h>
#include <yams/vector/vector_database.h>

// Forward declarations for services
namespace yams::api {
class IContentStore;
}
namespace yams::metadata {
class MetadataInsertWriter;
class Database;
class ConnectionPool;
class MetadataRepository;
} // namespace yams::metadata
namespace yams::memory_sync {
class MemorySyncService;
enum class EraseReadinessProbe : std::uint8_t;
} // namespace yams::memory_sync

namespace yams::daemon::p2p {
class P2pManager;
struct P2pLocalIdentity;
struct P2pSyncResult;
struct PeerRegistryRecord;
} // namespace yams::daemon::p2p
namespace yams::search {
class SearchEngine;
class SearchEngineBuilder;
} // namespace yams::search
namespace yams::vector {
class EmbeddingGenerator;
class VectorDatabase;
} // namespace yams::vector
namespace simeon {
class StaticEmbedding;
}

namespace yams::daemon {

class ExternalPluginHost;
class IModelProvider;
class RetrievalSessionManager;
class TuningManager;
class BackgroundTaskManager;
class VectorIndexCoordinator;
} // namespace yams::daemon

namespace yams::daemon {

class IngestService;
class GraphComponent;
class RepairService;
struct ModelLoadEvent;

class ServiceManager : public IComponent, public std::enable_shared_from_this<ServiceManager> {
public:
    ServiceManager(const DaemonConfig& config, StateComponent& state,
                   DaemonLifecycleFsm& lifecycleFsm);
    ~ServiceManager() override;

    // IComponent interface
    const char* getName() const override { return "ServiceManager"; }

    static int computeEtaRemaining(int expectedSeconds, int progressPercent) {
        if (expectedSeconds <= 0)
            return 0;
        int completed = (expectedSeconds * progressPercent + 99) / 100;
        return std::max(0, expectedSeconds - completed);
    }

    Result<void> initialize() override;

    void startAsyncInit(std::promise<void>* barrierPromise = nullptr,
                        std::atomic<bool>* barrierSet = nullptr);

    bool waitForAsyncInitCompletion(std::chrono::milliseconds timeout) {
        return asyncInit_.waitForCompletion(timeout);
    }

    void shutdown() override;
    /// True when shutdown() kept the request executor alive because WorkCoordinator workers
    /// did not quiesce. Request frames it holds may still own sockets and strands bound to the
    /// daemon's I/O context, so that context must outlive the process too.
    bool requestExecutorRetained() const noexcept {
        return requestExecutorRetained_.load(std::memory_order_acquire);
    }

    void prepareForRestart() {
        serviceFsm_.reset();
        asyncInit_.resetForRestart();
    }

    // Start background task coroutines (must be called after shared_ptr construction)
    void startBackgroundTasks();
    void startDeferredMetadataWarmup();

    std::shared_ptr<api::IContentStore> getContentStore() const {
        if (databaseManager_) {
            auto store = databaseManager_->getContentStore();
            if (store)
                return store;
        }
        return nullptr;
    }
    std::shared_ptr<metadata::MetadataRepository> getMetadataRepo() const {
        return databaseManager_ ? databaseManager_->getMetadataRepo() : nullptr;
    }
    std::shared_ptr<IModelProvider> getModelProvider() const { return loadModelProvider(); }
    Result<std::string>
    ensureEmbeddingModelReadySync(const std::string& requestedModel,
                                  std::function<void(const ModelLoadEvent&)> progress = {},
                                  int timeoutMs = 0, bool keepHot = true, bool warmup = true) {
        return embeddingLifecycle_.ensureModelReadySync(requestedModel, std::move(progress),
                                                        timeoutMs, keepHot, warmup);
    }
    boost::asio::awaitable<Result<std::string>>
    co_ensureEmbeddingModelReady(const std::string& requestedModel,
                                 std::function<void(const ModelLoadEvent&)> progress = {},
                                 int timeoutMs = 0, bool keepHot = true, bool warmup = true);
    bool startEmbeddingWarmupIfConfigured();
    std::shared_ptr<yams::search::SearchEngine> getSearchEngineSnapshot() const;
    const std::string& getEmbeddingModelName() const { return embeddingLifecycle_.modelName(); }
    std::shared_ptr<vector::VectorDatabase> getVectorDatabase() const {
        return vectorSystemManager_ ? vectorSystemManager_->getVectorDatabase() : nullptr;
    }
    WorkCoordinator* getWorkCoordinator() const { return workCoordinator_.get(); }
    boost::asio::any_io_executor getCliExecutor() const;
    boost::asio::any_io_executor getSearchExecutor();
    std::shared_ptr<PostIngestQueue> getPostIngestQueue() const {
        return postIngest_.load(std::memory_order_acquire);
    }

    struct MemorySyncStatus {
        bool started{false};
        std::uint64_t records{0};
        std::uint64_t quarantinedRecords{0};
        std::uint64_t authFailures{0};
        std::uint64_t successfulCycles{0};
        std::uint64_t failedCycles{0};
        std::uint64_t lastSuccessAgeMs{0};
        std::string backend;
        std::string nodeId;
        std::string corpusId;
        std::uint64_t corpusEpoch{0};
        std::string mode;
        std::string trustMode;
        std::uint64_t peerCount{0};
        std::uint64_t inboundSessions{0};
        std::uint64_t inboundFailures{0};
        std::string lastInboundFailureStage;
        std::string lastInboundFailure;
        std::uint64_t lastInboundFailureAgeMs{0};
        /// Apply-path health: deferred records, stage failures, and outbound-publish outcomes.
        /// `failedCycles` counts reconciliation failures; apply.applyFailedCycles counts
        /// reconciled cycles in which an inbound apply stage hard-failed.
        memory_sync::ApplyHealthSnapshot apply;
        /// Writers this node durably quarantined. Session failures are transient and
        /// retried; only a writer whose history contradicts its authenticated commitments is
        /// quarantined, and that stays until an operator re-enrolls a new corpus epoch.
        std::uint64_t quarantinedWriters{0};
        std::uint64_t outboundSessions{0};
        std::uint64_t outboundFailures{0};
        std::string lastOutboundFailure;
        std::uint64_t lastOutboundFailureAgeMs{0};
        /// Error of the current run of failed reconciliation cycles; empty after a success.
        std::string lastSyncError;
        std::uint64_t lastSyncErrorAgeMs{0};
    };
    Result<void> publishMemorySync(const std::string& key, const std::string& value);
    Result<void> deleteMemorySync(const std::string& key);
    Result<std::string> readMemorySyncCached(const std::string& key) const;
    /// Explicit fallible I/O against the committed generation; never starts a corpus sweep.
    /// IPC callers must dispatch this on an admitted worker, not the connection strand.
    Result<std::string> readMemorySyncCommitted(const std::string& key) const;
    Result<MemorySyncStatus> getMemorySyncStatus() const;
    Result<p2p::P2pSyncResult> connectP2p(std::string_view connectionString);
    Result<void> disconnectP2p(std::string_view nodeId);
    Result<void> enrollP2pPeer(std::string_view nodeId, std::string_view spkiPin);
    Result<void> forgetP2pPeer(std::string_view nodeId);
    Result<p2p::P2pLocalIdentity> getP2pIdentity() const;
    Result<std::vector<p2p::PeerRegistryRecord>> listP2pPeers() const;
    Result<void> stageMemorySyncDocumentDelete(std::string_view contentHash,
                                               bool retainContent = false);
    Result<void> publishMemorySyncDocumentDelete(std::string_view contentHash,
                                                 bool retainContent = false);
    /// Called when an embedding job has committed vectors for these documents (new or
    /// re-embedded), so memory sync publishes them without waiting for the vector sweep.
    void notifyMemorySyncEmbeddingsCommitted(const std::vector<std::string>& documentHashes);

    struct SearchLoadMetrics {
        std::uint32_t active{0};
        std::uint32_t queued{0};
        std::uint64_t executed{0};
        double cacheHitRate{0.0};
        std::uint64_t avgLatencyUs{0};
        std::uint32_t concurrencyLimit{0};
    };
    SearchLoadMetrics getSearchLoadMetrics() const;
    std::shared_ptr<metadata::ConnectionPool> getWriteConnectionPool() const {
        if (databaseManager_) {
            return databaseManager_->getConnectionPool();
        }
        return nullptr;
    }
    std::shared_ptr<metadata::ConnectionPool> getReadConnectionPool() const {
        if (databaseManager_) {
            return databaseManager_->getReadConnectionPool();
        }
        return nullptr;
    }
    void onSearchRequestQueued() { searchAdmission_.onQueued(); }
    bool tryStartSearchRequest(std::uint32_t concurrencyCap) {
        return searchAdmission_.tryStart(concurrencyCap);
    }
    void onSearchRequestFinished() { searchAdmission_.onFinished(); }
    void onSearchRequestRejected() { searchAdmission_.onRejected(); }
    void onSnapshotPersisted() { metricsPublisher_.onSnapshotPersisted(); }
    std::uint64_t getSnapshotsPersistedCount() const {
        return metricsPublisher_.snapshotsPersistedCount();
    }
    struct IngestMetricsSnapshot {
        std::size_t queued;
        std::size_t active;
        std::size_t target;
    };

    // Plugin status snapshot structures (PBI-046: non-blocking status)
    struct PluginStatusRecord {
        std::string name;
        bool isProvider{false};
        bool ready{false};
        bool degraded{false};
        std::string error;
        std::uint32_t modelsLoaded{0};
        std::vector<std::string> interfaces;   // Plugin interfaces (e.g., content_extractor_v1)
        std::vector<std::string> capabilities; // Capability categories (e.g., content_extraction)
        std::string healthJson;                // Full health response as JSON string
    };

    struct PluginStatusSnapshot {
        PluginHostSnapshot host;
        std::vector<PluginStatusRecord> records;
    };

    void publishIngestMetrics(std::size_t queued, std::size_t active) {
        metricsPublisher_.publishIngest(queued, active);
    }
    void publishIngestQueued(std::size_t queued) { metricsPublisher_.publishQueued(queued); }
    void setIngestWorkerTarget(std::size_t target) { metricsPublisher_.setWorkerTarget(target); }
    IngestMetricsSnapshot getIngestMetricsSnapshot() const {
        auto s = metricsPublisher_.snapshot();
        return {s.queued, s.active, s.target};
    }
    void enqueuePostIngest(const std::string& hash, const std::string& mime);
    void enqueuePostIngestBatch(const std::vector<std::string>& hashes, const std::string& mime);
    void enqueuePostIngestTasks(std::vector<PostIngestQueue::Task> tasks);
    SearchEngineSnapshot getSearchEngineFsmSnapshot() const {
        return searchEngineManager_.getSnapshot();
    }
    static bool
    isTopologyRoutingReady(const yams::search::IndexFreshnessSnapshot& snapshot) noexcept {
        return snapshot.topologyEpoch > 0 && snapshot.topologyArtifactsFresh &&
               !snapshot.topologyRebuildRunning && snapshot.topologyDirtyDocuments == 0 &&
               snapshot.postIngestQueued == 0 && snapshot.postIngestInFlight == 0;
    }

    yams::search::IndexFreshnessSnapshot getIndexFreshnessSnapshot() const {
        yams::search::IndexFreshnessSnapshot snapshot;
        const auto ingest = getIngestMetricsSnapshot();
        snapshot.ingestQueued = static_cast<std::uint32_t>(
            std::min<std::size_t>(ingest.queued, std::numeric_limits<std::uint32_t>::max()));
        snapshot.ingestInFlight = static_cast<std::uint32_t>(
            std::min<std::size_t>(ingest.active, std::numeric_limits<std::uint32_t>::max()));
        if (auto postIngest = getPostIngestQueue()) {
            snapshot.postIngestQueued = static_cast<std::uint32_t>(std::min<std::size_t>(
                postIngest->size(), std::numeric_limits<std::uint32_t>::max()));
            snapshot.postIngestInFlight = static_cast<std::uint32_t>(std::min<std::size_t>(
                postIngest->totalInFlight(), std::numeric_limits<std::uint32_t>::max()));
        }
        const auto lexicalDelta = searchEngineManager_.getLexicalDeltaSnapshot();
        snapshot.lexicalDeltaQueuedEpoch = lexicalDelta.queuedEpoch;
        snapshot.lexicalDeltaPublishedEpoch = lexicalDelta.publishedEpoch;
        snapshot.lexicalDeltaPendingDocs = static_cast<std::uint32_t>(std::min<std::uint64_t>(
            lexicalDelta.pendingDocs, std::numeric_limits<std::uint32_t>::max()));
        snapshot.lexicalDeltaPublishedDocs = lexicalDelta.publishedDocs;
        snapshot.lexicalDeltaRecentDocs = static_cast<std::uint32_t>(std::min<std::uint64_t>(
            lexicalDelta.recentDocs, std::numeric_limits<std::uint32_t>::max()));
        const auto topology = topologyManager_.getTelemetrySnapshot();
        snapshot.topologyStatusKnown = true;
        snapshot.topologyEpoch = topologyManager_.publishedEpoch();
        snapshot.topologyArtifactsFresh = topology.artifactsFresh;
        snapshot.topologyRebuildRunning = topology.rebuildRunning;
        snapshot.topologyDirtyDocuments = static_cast<std::uint32_t>(std::min<std::uint64_t>(
            topology.dirtyDocumentCount, std::numeric_limits<std::uint32_t>::max()));
        const auto searchSnapshot = searchEngineManager_.getSnapshot();
        snapshot.awaitingDrain = searchSnapshot.state == SearchEngineState::AwaitingDrain;
        snapshot.lexicalReady = searchSnapshot.state == SearchEngineState::Ready;
        snapshot.vectorReady = searchSnapshot.vectorEnabled && snapshot.lexicalReady;
        snapshot.kgReady = snapshot.lexicalReady && snapshot.postIngestQueued == 0 &&
                           snapshot.postIngestInFlight == 0;
        snapshot.topologyReady = isTopologyRoutingReady(snapshot);
        if (auto engine = searchEngineManager_.getCachedEngine()) {
            const auto lexical = engine->getSimeonLexicalStatus();
            snapshot.simeonLexicalConfigured = lexical.configured;
            snapshot.simeonLexicalReady = lexical.ready;
            snapshot.simeonLexicalBuilding = lexical.building;
            snapshot.simeonFragmentGeometryReady = lexical.fragmentGeometryReady;
            snapshot.simeonLexicalConceptMiningEnabled = lexical.conceptMiningEnabled;
            snapshot.simeonLexicalDocCount = lexical.docCount;
            snapshot.simeonLexicalConceptCount = lexical.conceptCount;
        }
        return snapshot;
    }
    std::vector<std::string> getRecentLexicalDeltaHashes() const {
        return searchEngineManager_.getRecentLexicalDeltaHashes();
    }
    std::vector<std::string> getTopologyOverlayHashes(std::size_t limit = 64) const {
        return topologyManager_.getOverlayHashes(limit);
    }
    std::shared_ptr<yams::search::SearchEngine> getCachedSearchEngine() const {
        return searchEngineManager_.getCachedEngine();
    }

    PluginStatusSnapshot getPluginStatusSnapshot() const;
    std::shared_ptr<const PluginStatusSnapshot> getPluginStatusSnapshotPtr() const;
    void refreshPluginStatusSnapshot();
    boost::asio::any_io_executor getWorkerExecutor() const;
    std::function<void(bool)> getWorkerJobSignal();
    std::size_t getWorkerQueueDepth() const;

    // Tuning configuration (no envs): getter/setter with live application where applicable.
    // Return a copy so reload cannot invalidate or race a caller-held reference.
    TuningConfig getTuningConfig() const {
        [[maybe_unused]] auto publication = TuneAdvisor::beginConfiguredOverridePublication();
        std::lock_guard lock(tuningConfigMutex_);
        return tuningConfig_;
    }
    std::map<std::string, std::string> getRuntimeTuningStatus() const {
        [[maybe_unused]] auto publication = TuneAdvisor::beginConfiguredOverridePublication();
        std::lock_guard lock(runtimeTuningStatusMutex_);
        return runtimeTuningStatus_;
    }
    uint32_t getIngestStoreBatchSize() const {
        return ingestStoreBatchSize_.load(std::memory_order_relaxed);
    }
    void releaseTuningLifecycle() noexcept { tuningLifecycleLease_.release(); }
    void setTuningConfig(const TuningConfig& cfg) {
        [[maybe_unused]] auto publication = TuneAdvisor::beginConfiguredOverridePublication();
        auto applied = cfg;
        const auto previous = getTuningConfig();
        auto piq = postIngest_.load(std::memory_order_acquire);
        if (piq) {
            // Channel capacity is construction-time state. Preserve the effective value during a
            // live update so configuration/status cannot claim a resize that did not occur.
            const auto requestedCapacity = applied.postIngestCapacity;
            applied.postIngestCapacity = previous.postIngestCapacity;
            if (requestedCapacity != applied.postIngestCapacity) {
                applied.provenance.insert_or_assign(
                    "tuning.post_ingest_capacity", "runtime:construction-time-post-ingest-channel");
            }
            piq->setBatchCoalesceWindow(std::chrono::milliseconds(applied.postIngestCoalesceMs));
        }
        ingestStoreBatchSize_.store(applied.ingestStoreBatchSize, std::memory_order_relaxed);
        snapshotRuntimeTuningSources(applied, &previous);
        {
            std::lock_guard lock(tuningConfigMutex_);
            tuningConfig_ = applied;
        }
        refreshRuntimeTuningStatus();
    }
    std::vector<std::shared_ptr<yams::extraction::IContentExtractor>> getContentExtractors() const {
        std::lock_guard lock(contentExtractorsMutex_);
        return contentExtractors_;
    }

    // NL Entity extractors (ABI adapters, e.g., Glint) - delegate to PluginManager
    const std::vector<std::shared_ptr<AbiEntityExtractorAdapter>>& getEntityExtractors() const {
        if (pluginManager_) {
            return pluginManager_->getEntityExtractors();
        }
        static const std::vector<std::shared_ptr<AbiEntityExtractorAdapter>> kEmpty;
        return kEmpty;
    }

    bool hasTitleExtractor() const {
        auto piq = postIngest_.load(std::memory_order_acquire);
        return piq && piq->hasTitleExtractor();
    }

    // Total active entity extractors: loaded ABI plugins plus the built-in Simeon extractor
    // when active (i.e. wired into PostIngestQueue or SearchEngine).
    std::size_t entityExtractorCount() const {
        const std::size_t pluginCount = getEntityExtractors().size();
        if (pluginCount > 0) {
            return pluginCount;
        }
        return (hasTitleExtractor() || static_cast<bool>(cachedQueryConceptExtractor_)) ? 1u : 0u;
    }

    // Knowledge Graph Store (PBI-059)
    std::shared_ptr<metadata::KnowledgeGraphStore> getKgStore() const {
        return databaseManager_ ? databaseManager_->getKgStore() : nullptr;
    }

    // Write Coordinator - unified single-writer entry point for all metadata writes
    WriteCoordinator* getWriteCoordinator() const { return writeCoordinator_.get(); }
    // NOLINTBEGIN(bugprone-reserved-identifier): repo test-helper surface intentionally uses
    // historical __test_* names across many suites; rename is tracked separately.
    using SessionWatchTarget = SessionWatcher::Target;
    /// Every directory pinned by a session with watching enabled.
    static std::vector<SessionWatchTarget>
    sessionWatchTargets(const app::services::ISessionService& sessions) {
        return SessionWatcher::targets(sessions);
    }
#ifdef YAMS_TESTING
    void __test_setWriteCoordinator(std::unique_ptr<WriteCoordinator> coordinator) {
        writeCoordinator_ = std::move(coordinator);
    }
    yams::memory_sync::MemorySyncService* testingMemorySyncService() const noexcept {
        return memorySync_.get();
    }
    template <typename ServiceT = yams::memory_sync::MemorySyncService>
    void testingSetMemorySyncService(std::unique_ptr<ServiceT> service) {
        memorySync_ = std::move(service);
    }
    void testingSetMemorySyncStageObserver(std::function<void(std::string_view)> observer) {
        std::lock_guard<std::mutex> lock(memorySyncStageObserverMutex_);
        memorySyncStageObserver_ = std::move(observer);
    }
    void testingSetMemorySyncDeleteOutboxObserver(std::function<void(std::string_view)> observer) {
        std::lock_guard<std::mutex> lock(memorySyncDeleteOutboxObserverMutex_);
        memorySyncDeleteOutboxObserver_ = std::move(observer);
    }
    void testingSetVectorDatabase(std::shared_ptr<vector::VectorDatabase> database) {
        if (vectorSystemManager_) {
            vectorSystemManager_->testingSetVectorDatabase(std::move(database));
        }
    }
    void testingApplyMemorySyncWinners() { applyMemorySyncWinners(); }
    void testingMarkVectorDbReadyAfterCommit(const std::vector<std::string>& hashes) {
        markVectorDbReadyAfterCommit(hashes);
    }
    void testingPublishMemorySyncBackfill() { publishMemorySyncBackfill(); }
    /// Let the next apply cycle reach the rate-limited outbound backfill immediately, so a test
    /// can drive a bounded number of full sync cycles without wall-clock waits.
    void testingExpireMemorySyncBackfillSchedule() {
        {
            std::lock_guard<std::mutex> lock(memorySyncApplyMutex_);
            nextMemorySyncBackfill_ = {};
        }
        std::lock_guard<std::mutex> lock(memorySyncBackfillMutex_);
        for (auto& backoff : memorySyncBackfillState_.domainBackoff) {
            backoff.notBefore = {};
        }
    }
    /// Keep background apply cycles from running the outbound backfill, so a test that drives
    /// backfill by hand sees only its own cycles.
    void testingDeferMemorySyncBackfillSchedule() {
        std::lock_guard<std::mutex> lock(memorySyncApplyMutex_);
        nextMemorySyncBackfill_ = std::chrono::steady_clock::time_point::max();
    }
    /// Make the next apply cycle run a full pass even if its inputs are unchanged.
    void testingExpireMemorySyncFullApply() {
        std::lock_guard<std::mutex> lock(memorySyncApplyMutex_);
        nextMemorySyncFullApply_ = {};
        lastMemorySyncFullApplyStart_.reset();
    }
    /// When the next full apply pass is due.
    std::chrono::steady_clock::time_point testingMemorySyncFullApplyDeadline() {
        std::lock_guard<std::mutex> lock(memorySyncApplyMutex_);
        return nextMemorySyncFullApply_;
    }
    /// Run every inbound stage on every cycle, for tests that observe stages per call. Lock-free,
    /// so it is safe while an apply cycle holds memorySyncApplyMutex_.
    void testingDisableMemorySyncApplySkip() noexcept {
        memorySyncApplySkipDisabled_.store(true, std::memory_order_release);
    }
    std::uint64_t testingMemorySyncApplySkippedCycles() const noexcept {
        return memorySyncApplySkippedCycles_.load(std::memory_order_acquire);
    }
    void testingSetMemorySyncBackfillItemBudget(std::size_t budget) {
        std::lock_guard<std::mutex> lock(memorySyncBackfillMutex_);
        memorySyncBackfillState_.itemBudgetPerCycle = std::max<std::size_t>(budget, 1);
    }
    bool testingMemorySyncApplyLockHeld() {
        std::unique_lock<std::mutex> lock(memorySyncApplyMutex_, std::try_to_lock);
        return !lock.owns_lock();
    }
    std::uint64_t testingMemorySyncApplyAttempts() const noexcept {
        return memorySyncApplyAttempts_.load(std::memory_order_acquire);
    }
    bool testingMemorySyncBackfillLockHeld() {
        std::unique_lock<std::mutex> lock(memorySyncBackfillMutex_, std::try_to_lock);
        return !lock.owns_lock();
    }
    std::uint64_t testingMemorySyncBackfillAttempts() const noexcept {
        return memorySyncBackfillAttempts_.load(std::memory_order_acquire);
    }
    static std::vector<SessionWatchTarget>
    __test_sessionWatchTargets(const app::services::ISessionService& sessions) {
        return sessionWatchTargets(sessions);
    }
    void __test_requestSessionWatcherStop() {
        sessionWatcherStopRequested_.store(true, std::memory_order_release);
    }
    SessionWatcher& __test_sessionWatcher() { return sessionWatcher_; }
    void __test_startSessionWatcherOn(const boost::asio::any_io_executor& executor) {
        startSessionWatcherOn(executor);
    }
    bool __test_sessionWatcherWaiting() const {
        return sessionWatcherWaiting_.load(std::memory_order_acquire);
    }
    /// Runs the shutdown step and reports whether the watcher coroutine had finished.
    bool __test_stopSessionWatcher() {
        stopSessionWatcherForShutdown();
        std::lock_guard lock(sessionWatcherTimerMutex_);
        return sessionWatcherTimer_ == nullptr;
    }
    static bool __test_shouldStartSessionWatcher(std::string_view disableValue) {
        return shouldStartSessionWatcher(disableValue);
    }
    static std::chrono::milliseconds __test_sessionWatcherDelay(bool watchEnabled,
                                                                std::uint32_t intervalMs) {
        return sessionWatcherDelay(watchEnabled, intervalMs);
    }
    static app::services::AddDirectoryRequest
    __test_makeSessionWatchRequest(std::string_view session, const std::filesystem::path& directory,
                                   std::vector<std::string> changed) {
        return makeSessionWatchRequest(session, directory, std::move(changed));
    }
    bool __test_scanSessionWatchDirectory(app::services::IIndexingService& indexingService,
                                          app::services::IDocumentService* documentService,
                                          std::string_view session,
                                          const std::filesystem::path& directory) {
        return scanSessionWatchDirectory(indexingService, documentService, session, directory);
    }
    static bool __test_shouldAutoVacuum(std::uint64_t databaseBytes, std::uint64_t pageCount,
                                        std::uint64_t freePageCount, std::uint64_t pageSize) {
        return shouldAutoVacuum(databaseBytes, pageCount, freePageCount, pageSize);
    }
    bool
    testingEnsureDatabaseIntegrityOrRecover(const std::filesystem::path& path,
                                            const std::shared_ptr<metadata::Database>& database) {
        return ensureDatabaseIntegrityOrRecover(path, database);
    }
#endif

    // Graph Component (PBI-009)
    std::shared_ptr<GraphComponent> getGraphComponent() const { return loadGraphComponent(); }

    // ContentStore diagnostics
    std::string getContentStoreError() const {
        if (databaseManager_) {
            return databaseManager_->getContentStoreError();
        }
        return std::string{};
    }

    std::shared_ptr<RepairService> getRepairServiceShared() const {
        return repairServiceHost_.get();
    }
    void startRepairService(std::function<size_t()> activeConnFn);
    void stopRepairService();

    std::shared_ptr<VectorIndexCoordinator> getVectorIndexCoordinator() const {
        return vectorIndexCoordinator_;
    }

    using TopologyRebuildStats = TopologyManager::RebuildStats;
    using TopologyTelemetrySnapshot = TopologyManager::TelemetrySnapshot;

    Result<TopologyRebuildStats>
    rebuildTopologyArtifacts(const std::string& reason, bool dryRun = false,
                             const std::vector<std::string>& documentHashes = {});

    // Deterministic corpus-wide rebuild of the semantic_neighbor edges in the KG.
    // Clears existing edges then rebuilds against every doc-level vector in vdb.
    // Returns the number of new edges created.
    Result<std::size_t> rebuildSemanticNeighborGraph(const std::string& reason,
                                                     const std::string& modelName = {});
    void requestTopologyRebuild(const std::string& reason,
                                const std::vector<std::string>& documentHashes = {});
    void requestSemanticTopologyMaintenance(const std::string& reason);
    TopologyTelemetrySnapshot getTopologyTelemetrySnapshot() const {
        return topologyManager_.getTelemetrySnapshot();
    }
    TopologyManager& getTopologyManager() { return topologyManager_; }

    // Keeps the directories of watch-enabled sessions indexed (polling).
    SessionWatcher sessionWatcher_;
    bool sessionWatcherConfigured_{false};
    // Not the stop_source: its fallback on platforms without std::stop_source never reports
    // a requested stop, and a pass must be able to see one.
    std::atomic<bool> sessionWatcherStopRequested_{false};
    std::atomic<bool> sessionWatcherWaiting_{false}; // asleep between passes
    // The watcher's wait timer, so shutdown can cancel a wait in progress.
    std::mutex sessionWatcherTimerMutex_;
    std::shared_ptr<boost::asio::steady_timer> sessionWatcherTimer_;
    void configureSessionWatcher(bool forDaemonLoop);

    // Grep trigram indexer: a background sweep that indexes documents' bytes (see
    // GrepTrigramIndexer). Started after the session watcher and stopped beside it.
    std::unique_ptr<GrepTrigramIndexer> grepTrigramIndexer_;
    std::future<void> grepTrigramFuture_;
    std::atomic<bool> grepTrigramStopRequested_{false};
    std::mutex grepTrigramTimerMutex_;
    std::shared_ptr<boost::asio::steady_timer> grepTrigramTimer_;
    void startGrepTrigramIndexerOn(const boost::asio::any_io_executor& executor);
    void stopGrepTrigramIndexerForShutdown();
    boost::asio::awaitable<void> co_runGrepTrigramIndexer();
    std::chrono::milliseconds runGrepTrigramIteration();
    yams::compat::stop_source sessionWatchStopSource_;
    std::future<void> sessionWatcherFuture_;

    // Stop source for cancelling async initialization coroutine during shutdown
    AsyncInitOrchestrator asyncInit_;

    AbiPluginHost* getAbiPluginHost() const { return abiHost_.get(); }
    ExternalPluginHost* getExternalPluginHost() const {
        return pluginManager_ ? pluginManager_->getExternalPluginHost() : nullptr;
    }

    // PBI-088: New component accessors
    PluginManager* getPluginManager() const { return pluginManager_.get(); }
    DatabaseManager* getDatabaseManager() const { return databaseManager_.get(); }
    SearchComponent* getSearchComponent() const { return searchComponent_.get(); }

    std::size_t getWorkerActive() const { return metricsPublisher_.workerActive(); }
    std::size_t getWorkerThreads() const {
        return workCoordinator_ ? workCoordinator_->getWorkerCount() : 0;
    }

    std::size_t getEmbeddingInFlightJobs() const { return embeddingLifecycle_.inFlightJobs(); }
    std::size_t getEmbeddingQueuedJobs() const { return embeddingLifecycle_.queuedJobs(); }
    std::size_t getEmbeddingActiveInferSubBatches() const {
        return embeddingLifecycle_.activeInferSubBatches();
    }
    uint64_t getEmbeddingInferOldestMs() const { return embeddingLifecycle_.inferOldestMs(); }
    uint64_t getEmbeddingInferStartedCount() const {
        return embeddingLifecycle_.inferStartedCount();
    }
    uint64_t getEmbeddingInferCompletedCount() const {
        return embeddingLifecycle_.inferCompletedCount();
    }
    uint64_t getEmbeddingInferLastMs() const { return embeddingLifecycle_.inferLastMs(); }
    uint64_t getEmbeddingInferMaxMs() const { return embeddingLifecycle_.inferMaxMs(); }
    uint64_t getEmbeddingInferWarnCount() const { return embeddingLifecycle_.inferWarnCount(); }
    uint64_t getEmbeddingSemanticEdgesCreated() const {
        return embeddingLifecycle_.semanticEdgesCreated();
    }
    uint64_t getEmbeddingSemanticDocsProcessed() const {
        return embeddingLifecycle_.semanticDocsProcessed();
    }
    uint64_t getEmbeddingSemanticUpdateErrors() const {
        return embeddingLifecycle_.semanticUpdateErrors();
    }
    void setEmbeddingPhaseTimingSink(std::shared_ptr<EmbeddingPhaseTimingSink> sink) {
        if (auto svc = embeddingService_.load(std::memory_order_acquire)) {
            svc->setPhaseTimingSink(std::move(sink));
        }
    }

    RetrievalSessionManager* getRetrievalSessionManager() const { return retrievalSessions_.get(); }

    CheckpointManager* getCheckpointManager() const noexcept;

    // Get AppContext for app services
    app::services::AppContext getAppContext() const;

    // FSM snapshots (read-only) for status/diagnostics
    ServiceManagerSnapshot getServiceManagerFsmSnapshot() const { return serviceFsm_.snapshot(); }

    // Coarse async-init progress. Atomic reads only: never query memory-sync here, whose loop
    // mutex is held for the whole recovery sweep and would block the status path.
    StartupPhase getStartupPhase() const noexcept { return startupPhase_.phase(); }
    std::int64_t getStartupPhaseElapsedMs() const noexcept { return startupPhase_.elapsedMs(); }

    ServiceManagerSnapshot waitForServiceManagerTerminalState(int timeoutSeconds = 60) {
        return serviceFsm_.waitForTerminalState(timeoutSeconds);
    }

    void cancelServiceManagerWait() { serviceFsm_.cancelWait(); }
    ProviderSnapshot getEmbeddingProviderFsmSnapshot() const {
        if (pluginManager_) {
            return pluginManager_->getEmbeddingProviderFsmSnapshot();
        }
        return embeddingLifecycle_.fsmSnapshot();
    }
    PluginHostSnapshot getPluginHostFsmSnapshot() const {
        if (pluginManager_) {
            return pluginManager_->getPluginHostFsmSnapshot();
        }
        // Fallback: return NotInitialized state if PluginManager not available
        return PluginHostSnapshot{};
    }

    // Expose resolved daemon configuration for components that need paths
    const DaemonConfig& getConfig() const { return config_; }
    std::shared_ptr<const ResolvedEmbeddingConfig> getResolvedEmbeddingConfig() const {
        return embeddingConfig_.load(std::memory_order_acquire);
    }
    const StateComponent& getState() const { return state_; }
    /// Owning snapshot: bootstrap/fallback may republish the active root while metrics reads it.
    std::filesystem::path getResolvedDataDir() const {
        std::lock_guard lock(resolvedDataDirMutex_);
        return resolvedDataDir_;
    }

    /// Resolved live daemon log file path (empty when the daemon was not configured with one).
    const std::filesystem::path& getResolvedLogFilePath() const { return config_.logFile; }
    std::string getMetadataDatabasePath() const {
        auto db = database_.load(std::memory_order_acquire);
        return db ? db->path() : std::string{};
    }
    std::string getVectorDatabasePath() const {
        auto vectorDb = getVectorDatabase();
        return vectorDb ? vectorDb->getConfig().database_path : std::string{};
    }
    Result<bool> adoptModelProviderFromHosts(const std::string& preferredName = "");

    boost::asio::awaitable<Result<size_t>> autoloadPluginsNow();
    boost::asio::awaitable<void> preloadPreferredModelIfConfigured();

    std::string resolvePreferredModel() const {
        if (shutdownInvoked_.load(std::memory_order_acquire)) {
            return {};
        }
        return embeddingLifecycle_.resolvePreferredModel();
    }

    bool isModelProviderDegraded() const { return embeddingLifecycle_.isDegraded(); }
    std::string lastModelError() const;
    const std::string& adoptedProviderPluginName() const {
        return embeddingLifecycle_.adoptedPluginName();
    }
    // Clear embedding subsystem degradation
    void clearModelProviderError();

    boost::asio::awaitable<void> co_enableEmbeddingsAndRebuild();

    boost::asio::awaitable<Result<void>> initializeAsyncAwaitable(yams::compat::stop_token token);

#ifdef YAMS_TESTING
    // Test helpers: inject mock provider and tweak provider state/name.
    void testingSetResolvedDataDir(std::filesystem::path dir) {
        publishResolvedDataDir(std::move(dir));
    }
    void testing_setModelProvider(std::shared_ptr<IModelProvider> provider) {
        storeModelProvider(std::move(provider));
    }
    void __test_setMetadataRepo(std::shared_ptr<metadata::MetadataRepository> repo) {
        if (databaseManager_) {
            databaseManager_->setMetadataRepo(std::move(repo));
        }
    }
    void __test_setContentStore(std::shared_ptr<api::IContentStore> store) {
        if (databaseManager_) {
            databaseManager_->setContentStore(std::move(store));
        }
    }
    void testing_setKgStore(std::shared_ptr<metadata::KnowledgeGraphStore> store) {
        if (databaseManager_) {
            databaseManager_->setKgStore(std::move(store));
        }
    }
    void __test_setRetrievalSessionManager(std::unique_ptr<RetrievalSessionManager> sessions) {
        retrievalSessions_ = std::move(sessions);
    }
    void __test_setGraphQueryService(
        std::shared_ptr<app::services::IGraphQueryService> graphQueryService) {
        graphQueryServiceOverride_ = std::move(graphQueryService);
    }
    void __test_setAdoptedProviderPluginName(const std::string& name) {
        embeddingLifecycle_.setAdoptedPluginName(name);
    }
    void __test_setAbiHost(std::unique_ptr<AbiPluginHost> host) {
        abiHost_ = std::move(host);
        if (pluginManager_) {
            pluginManager_->testingSetSharedPluginHost(abiHost_.get());
        }
    }
    void __test_setExternalPluginHost(std::unique_ptr<ExternalPluginHost> host) {
        if (pluginManager_) {
            pluginManager_->testingSetExternalPluginHost(std::move(host));
        }
    }
    void __test_setCachedSearchEngine(const std::shared_ptr<yams::search::SearchEngine>& engine,
                                      bool vectorEnabled) {
        searchEngineManager_.setEngine(engine, vectorEnabled);
    }
    AbiPluginHost* __test_getAbiHost() const { return abiHost_.get(); }
    Result<void> __test_initializeWithPoolConfiguration(std::function<void()> beforeConfigure) {
        return initializeImpl(std::move(beforeConfigure));
    }
#endif

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    YAMS_DAEMON_TEST_HOOK static Result<std::string>
    __test_loadOrCreateP2pPrivateKey(const std::filesystem::path& keyPath);
    YAMS_DAEMON_TEST_HOOK static Result<void>
    __test_writeProtectedP2pPrivateKey(const std::filesystem::path& keyPath,
                                       std::string_view contents);
    YAMS_DAEMON_TEST_HOOK void testing_setModelProviderDegraded(bool degraded,
                                                                const std::string& error = {});
    /// Runs on the direct-P2P recovery thread just before its local op-store scan. Install
    /// before the daemon starts; release it before stopping the daemon.
    YAMS_DAEMON_TEST_HOOK static void testingSetDirectP2pRecoveryGate(std::function<void()> gate);
#endif

#ifdef YAMS_TESTING
    void __test_pluginLoadFailed(const std::string& error) {
        if (pluginManager_) {
            pluginManager_->dispatchPluginLoadFailed(error);
        }
    }
    void __test_pluginScanComplete(std::size_t count) {
        if (pluginManager_) {
            pluginManager_->dispatchAllPluginsLoaded(count);
        }
    }
    void __test_pluginScanStarted(std::size_t directoryCount) {
        if (pluginManager_) {
            pluginManager_->dispatchPluginScanStarted(directoryCount);
        }
    }
    void __test_pluginLoaded(const std::string& name) {
        if (pluginManager_) {
            pluginManager_->dispatchPluginLoaded(name);
        }
    }
#endif
    // NOLINTEND(bugprone-reserved-identifier)

private:
    /// Re-request a topology rebuild after `delay`. At most one retry is armed at a time.
    void scheduleTopologyRebuildRetry(const std::string& reason, std::chrono::milliseconds delay);

    std::shared_ptr<GraphComponent> loadGraphComponent() const {
        return graphComponent_.load(std::memory_order_acquire);
    }

    void storeGraphComponent(std::shared_ptr<GraphComponent> component) {
        graphComponent_.store(std::move(component), std::memory_order_release);
    }

    std::shared_ptr<IModelProvider> loadModelProvider() const {
        return modelProvider_.load(std::memory_order_acquire);
    }

    void storeModelProvider(std::shared_ptr<IModelProvider> provider) {
        modelProvider_.store(std::move(provider), std::memory_order_release);
    }

    size_t getEmbeddingDimension() const { return embeddingLifecycle_.getEmbeddingDimension(); }
    void wireSearchEngineRuntimeAdapters(const std::shared_ptr<search::SearchEngine>& engine,
                                         const char* contextLabel);

    static bool shouldStartSessionWatcher(std::string_view disableValue);
    static std::chrono::milliseconds sessionWatcherDelay(bool watchEnabled,
                                                         std::uint32_t intervalMs);
    static app::services::AddDirectoryRequest
    makeSessionWatchRequest(std::string_view session, const std::filesystem::path& directory,
                            std::vector<std::string> changed);
    bool scanSessionWatchDirectory(app::services::IIndexingService& indexingService,
                                   app::services::IDocumentService* documentService,
                                   std::string_view session,
                                   const std::filesystem::path& directory);
    std::chrono::milliseconds runSessionWatcherIteration();
    boost::asio::awaitable<void> co_runSessionWatcher(const yams::compat::stop_token& token);

    void publishResolvedDataDir(std::filesystem::path dir);
    Result<void> initializeImpl(const std::function<void()>& beforePoolConfigure);
    Result<void> configureResourcePools(const std::function<void()>& beforeConfigure);
    Result<std::filesystem::path> initializeDataDirAndContentStore();
    Result<void> initializeMemorySync(const std::filesystem::path& dataDir);
    /// Recover the local op store and start the listener. Returns null when direct P2P is
    /// not configured. Blocking (corpus-sized scan): run only on the recovery thread.
    Result<std::shared_ptr<yams::daemon::p2p::P2pManager>>
    initializeDirectP2p(const std::filesystem::path& dataDir);
    /// Start direct P2P recovery off the startup path, admitted by the resource governor.
    void startDirectP2pRecovery(std::filesystem::path dataDir);
    /// Cancel and join recovery, then stop any published listener. Idempotent.
    void stopDirectP2pRecovery() noexcept;
    std::shared_ptr<yams::daemon::p2p::P2pManager> p2pManagerSnapshot() const;
    Result<void> configureMemorySyncApply();
    void applyMemorySyncWinners() noexcept;
    bool drainMemorySyncDocumentDeleteOutbox() noexcept;
    Result<bool> memorySyncDeleteLocallyAbsent(std::string_view contentHash,
                                               memory_sync::EraseReadinessProbe probe) const;
    void publishMemorySyncBackfill() noexcept;
    void notifyMemorySyncStage(std::string_view stage) noexcept;
    // Vector DB readiness is "initialized and holding vectors". It is set at init only when rows
    // already exist, so a corpus that starts empty must flip it once its first vectors commit.
    void markVectorDbReadyAfterCommit(const std::vector<std::string>& committedHashes) noexcept {
        if (!committedHashes.empty() &&
            state_.readiness.vectorDbInitAttempted.load(std::memory_order_acquire)) {
            state_.readiness.vectorDbReady.store(true, std::memory_order_release);
        }
    }
    void notifyMemorySyncDeleteOutboxStage(std::string_view stage) noexcept;
    Result<memory_sync::ApplyStagePass> applyMemorySyncContentBlobs();
    /// On failure, sets *failureReason to a user-facing reason when one is known.
    boost::asio::awaitable<bool> initializeMetadataDatabaseAt(const std::filesystem::path& dbPath,
                                                              yams::compat::stop_token token,
                                                              std::string* failureReason = nullptr);
    bool finalizeDatabaseStartup(const std::filesystem::path& dbPath,
                                 const std::shared_ptr<metadata::Database>& database,
                                 yams::compat::stop_token token);
    void runStartupSalvageIfNeeded(const std::filesystem::path& dbPath);
    void schedulePostStartupMaintenance(const std::filesystem::path& dbPath);
    void scheduleRecoveryArtifactCleanup(const std::filesystem::path& dbPath);
    void scheduleSalvageIfNeeded(const std::filesystem::path& dbPath);
    void scheduleVacuumIfUseful(const std::filesystem::path& dbPath);
    void scheduleInitialSearchBuild();

    void setDatabasePhase(std::string_view phase);
    void setMaintenancePhase(std::string_view phase);
    void recoverStaleWalIfPresent(const std::filesystem::path& dbPath);
    bool openDatabaseOnce(const std::filesystem::path& dbPath,
                          const std::shared_ptr<metadata::Database>& database);
    bool ensureDatabaseIntegrityOrRecover(const std::filesystem::path& dbPath,
                                          const std::shared_ptr<metadata::Database>& database);
    static bool shouldAutoVacuum(std::uint64_t databaseBytes, std::uint64_t pageCount,
                                 std::uint64_t freePageCount, std::uint64_t pageSize);
    void maybeAutoVacuumDatabase(const std::filesystem::path& dbPath);
    bool openDatabaseBlocking(const std::filesystem::path& dbPath,
                              const std::shared_ptr<metadata::Database>& database);

    void stopBackgroundTaskManagerForShutdown();
    void startSessionWatcherOn(const boost::asio::any_io_executor& executor);
    void stopSessionWatcherForShutdown();
    void
    quiesceServicesBeforeWorkerShutdown(std::unique_ptr<CheckpointManager>& checkpointManagerHold);
    void stopWorkCoordinatorForShutdown(std::unique_ptr<CheckpointManager>& checkpointManagerHold);
    void clearCachedServiceState();
    void configureTopologyRuntime();
    /// Embeds query texts with the active embedding model for the topology route fit. Fails
    /// when no model is available or it returns fewer vectors than texts.
    Result<std::vector<std::vector<float>>>
    embedTextsForTopology(std::span<const std::string> texts);
    void snapshotRuntimeTuningSources(TuningConfig& tuning, const TuningConfig* previous) const;
    void refreshRuntimeTuningStatus();
    void seedBuiltinContentExtractors();
    void shutdownModelProviderForShutdown();
    void resetRetrievalSessionsForShutdown();
    void unloadPluginsForShutdown();
    void shutdownMetadataRepositoryForShutdown();
    void shutdownRuntimeServices();
    void releaseDatabaseBackedState();
    void releaseRemainingServiceState();
    void shutdownExtractedManagers();
    void releasePluginInfrastructure();

    boost::asio::awaitable<bool>
    co_openDatabase(const std::filesystem::path& dbPath, int timeout_ms,
                    yams::compat::stop_token token,
                    const std::shared_ptr<metadata::Database>& database);
    boost::asio::awaitable<bool>
    co_migrateDatabase(int timeout_ms, yams::compat::stop_token token,
                       const std::shared_ptr<metadata::Database>& database,
                       std::string* failureReason = nullptr);
    bool detectEmbeddingPreloadFlag() const { return embeddingLifecycle_.detectPreloadFlag(); }

    // Declared first so the process-wide compatibility lease outlives all managed services.
    TuneAdvisor::ConfiguredOverrideLifecycleLease tuningLifecycleLease_;
    DaemonConfig config_;
    StateComponent& state_;

    // All the services managed by this component
    yams::features::AtomicSharedPtr<metadata::Database> database_;
    yams::features::AtomicSharedPtr<GraphComponent> graphComponent_;
    std::shared_ptr<app::services::IGraphQueryService> graphQueryServiceOverride_;
    yams::features::AtomicSharedPtr<IModelProvider> modelProvider_;
    std::shared_ptr<IModelProvider> simeonRerankerProvider_;
    // Static-embedding table from <dataDir>/models/static/*.smstat, loaded once (see
    // loadStaticEmbeddingTable()).
    std::shared_ptr<const simeon::StaticEmbedding> staticEmbeddingTable_;
    std::once_flag staticEmbeddingTableOnce_;
    std::shared_ptr<const simeon::StaticEmbedding> loadStaticEmbeddingTable();

    // ServiceManager owns the shared ABI host storage. PluginManager owns its
    // configuration, loading, interface adoption, and one-time shutdown lifecycle.
    std::unique_ptr<AbiPluginHost> abiHost_;
    // NOTE: ExternalPluginHost moved to PluginManager (PBI-093)
    std::unique_ptr<RetrievalSessionManager> retrievalSessions_;
    std::unique_ptr<CheckpointManager> checkpointManager_;
    std::unique_ptr<BackgroundTaskManager> backgroundTaskManager_;

    SearchAdmissionController searchAdmission_;
    IngestMetricsPublisher metricsPublisher_;

    yams::features::AtomicSharedPtr<const ResolvedEmbeddingConfig> embeddingConfig_;
    EmbeddingLifecycleManager embeddingLifecycle_;

    boost::asio::cancellation_signal shutdownSignal_;
    /// Set when shutdown begins; published to request handlers as AppContext::cancellationSignal
    /// so long request loops return OperationCancelled instead of pinning WorkCoordinator workers.
    std::shared_ptr<std::atomic<bool>> shutdownCancellation_ =
        std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<app::services::VerifiedBlobCache> verifiedBlobCache_;

    std::unique_ptr<WorkCoordinator> workCoordinator_;
    /// Dedicated thread pool for blocking I/O (database open, migrations).
    /// Kept separate from the event-loop pool so long-running SQLite ops never stall async work.
    std::unique_ptr<boost::asio::thread_pool> blockingPool_;
    std::unique_ptr<IngestService> ingestService_;
    std::unique_ptr<RequestExecutor> requestExecutor_;

    std::optional<boost::asio::strand<boost::asio::any_io_executor>> initStrand_;
    std::optional<boost::asio::strand<boost::asio::any_io_executor>> pluginStrand_;
    std::optional<boost::asio::strand<boost::asio::any_io_executor>> modelStrand_;
    mutable std::mutex resolvedDataDirMutex_;
    std::filesystem::path resolvedDataDir_;
    yams::features::AtomicSharedPtr<PostIngestQueue> postIngest_;
    yams::features::AtomicSharedPtr<EmbeddingService> embeddingService_;
    std::unique_ptr<WriteCoordinator> writeCoordinator_;
    yams::features::AtomicSharedPtr<metadata::MetadataInsertWriter> metadataInsertWriter_;
    RepairServiceHost repairServiceHost_;
    TopologyManager topologyManager_;
    mutable std::mutex contentExtractorsMutex_;
    std::vector<std::shared_ptr<yams::extraction::IContentExtractor>> contentExtractors_;
    mutable std::mutex tuningConfigMutex_;
    TuningConfig tuningConfig_{};
    mutable std::mutex runtimeTuningStatusMutex_;
    std::map<std::string, std::string> runtimeTuningStatus_;
    // Independent advisory scalar; it does not publish or synchronize other tuning fields.
    std::atomic<uint32_t> ingestStoreBatchSize_{64};

    std::atomic<bool> shutdownInvoked_{false};
    std::atomic<bool> requestExecutorRetained_{false};
    std::atomic<bool> databaseIntegrityStampEligible_{false};
    std::mutex maintenanceMutex_;
    std::atomic<bool> semanticTopologyMaintenanceScheduled_{false};
    std::atomic<bool> topologyRebuildPending_{false};
    std::atomic<bool> topologyRebuildInProgress_{false};
    // A retry is armed for a topology rebuild deferred by host pressure.
    std::atomic<bool> topologyRebuildRetryArmed_{false};

    DaemonLifecycleFsm& lifecycleFsm_;

    ServiceManagerFsm serviceFsm_{};
    StartupPhaseTracker startupPhase_{};

    SearchEngineManager searchEngineManager_;
    std::unique_ptr<SearchComponent> searchComponent_;

    std::unique_ptr<PluginManager> pluginManager_;
    std::unique_ptr<VectorSystemManager> vectorSystemManager_;
    std::shared_ptr<VectorIndexCoordinator> vectorIndexCoordinator_;
    // Serializes late async database finalization against shutdown/reset after a bounded
    // async-init wait expires.
    mutable std::mutex databaseManagerLifecycleMutex_;
    std::unique_ptr<DatabaseManager> databaseManager_;

    // P2P memory-sync service (version-vector + LWW over a shared store).
    // Started after storage/content-store init, stopped during shutdown.
    std::unique_ptr<yams::memory_sync::MemorySyncService> memorySync_;
    // Published by the recovery thread; read by IPC status/peer commands. Guarded by
    // p2pManagerMutex_. Lock order: p2pRecoveryMutex_ before p2pManagerMutex_.
    std::shared_ptr<yams::daemon::p2p::P2pManager> p2pManager_;
    mutable std::mutex p2pManagerMutex_;
    std::thread p2pRecoveryThread_;
    std::mutex p2pRecoveryMutex_;
    std::condition_variable p2pRecoveryCv_;
    bool p2pRecoveryStop_{false}; // guarded by p2pRecoveryMutex_
    std::shared_ptr<std::atomic<bool>> p2pCancelSignal_{std::make_shared<std::atomic<bool>>(false)};
    mutable std::mutex memorySyncDeleteOutboxMutex_;
    mutable std::mutex memorySyncDeleteOutboxObserverMutex_;
    std::function<void(std::string_view)> memorySyncDeleteOutboxObserver_;
    mutable std::mutex memorySyncStageObserverMutex_;
    std::function<void(std::string_view)> memorySyncStageObserver_;
    // Direct sessions may finish concurrently. Serialize the daemon adapter pipeline and its
    // vector rebuild state; backfill has a separate lock so focused maintenance calls are safe.
    mutable std::mutex memorySyncApplyMutex_;
    mutable std::mutex memorySyncBackfillMutex_;
    std::atomic<std::uint64_t> memorySyncApplyAttempts_{0};
    std::atomic<std::uint64_t> memorySyncBackfillAttempts_{0};
    bool memorySyncVectorRebuildDirty_{false};
    // Deferred-record ages, stage failures, and publish outcomes for status; internally locked.
    memory_sync::ApplyHealth memorySyncApplyHealth_;
    // Documents whose vectors an embedding job committed and memory sync has not yet published,
    // in commit order, without duplicates. Bounded: past the cap a commit is left to the vector
    // sweep. Lost on restart, when the sweep starts over anyway.
    static constexpr std::size_t kMemorySyncCommittedVectorDocumentsCap = 4096;
    mutable std::mutex memorySyncCommittedVectorsMutex_;
    std::deque<std::string> memorySyncCommittedVectorDocuments_;
    std::unordered_set<std::string> memorySyncCommittedVectorDocumentSet_;
    std::optional<std::string> takeMemorySyncCommittedVectorDocument();
    struct MemorySyncBackfillState {
        // CommittedVectors publishes the vectors embedding jobs just committed; Vectors and
        // Topology are the catch-up sweeps.
        enum class Domain { Documents, CommittedVectors, Vectors, Topology };

        // A sweep pass runs only while its store's change generation differs from the one the
        // last completed pass began at. Writes behind a running pass's cursor move the
        // generation past the pass's own reading, so the pass after it runs too; with no
        // writes, the sweep costs nothing per cycle.
        struct SweepGeneration {
            std::optional<std::uint64_t> running; // generation the pass in progress began at
            std::optional<std::uint64_t> swept;   // generation the last completed pass began at

            // Start or continue a pass; false when the store is unchanged since the last pass.
            bool begin(std::uint64_t current) {
                if (running) {
                    return true;
                }
                if (swept == current) {
                    return false;
                }
                running = current;
                return true;
            }
            void complete() {
                swept = running;
                running.reset();
            }
        };

        std::int64_t documentIdCursor{0};
        std::string publishTagsSignature;
        // Selective publish rescans selected documents when local metadata changes, using a
        // separate cursor so periodic rescans do not starve the forward document pass.
        std::int64_t selectiveRescanCursor{0};
        bool selectiveRescanPending{false};
        std::uint64_t selectiveChangeSequence{0};
        std::chrono::steady_clock::time_point lastSelectiveRescan{};
        // The committed document being published and the last of its chunks already published.
        std::string committedVectorDocument;
        std::string committedVectorChunkCursor;
        // Vectors are swept in passes in (document_hash, chunk_id) order, so vectors added or
        // re-embedded behind the cursor are published on the pass after the store changed.
        std::string vectorDocumentHashCursor;
        std::string vectorChunkIdCursor;
        std::uint64_t vectorSweepPasses{0};
        SweepGeneration vectorSweep;
        // While both sweeps have work they take turns at the items documents and committed
        // vectors leave: neither can take every item of a cycle.
        Domain nextSweep{Domain::Vectors};
        // Topology is swept in passes: every node, then every edge (each with its endpoints),
        // then this writer's committed topology records, so edges and nodes created or changed
        // after a pass went by are published, and records the local graph dropped are
        // retracted, on the pass after the graph changed. The cursors are keyset positions
        // (AUTOINCREMENT ids, logical keys), so inserts and deletes between items never shift
        // them.
        enum class TopologyPhase { Nodes, Edges, Retractions };
        TopologyPhase topologyPhase{TopologyPhase::Nodes};
        std::int64_t topologyNodeIdCursor{0};
        std::int64_t topologyEdgeIdCursor{0};
        std::string topologyRetractionKeyCursor;
        // Completed topology passes; a record that can never publish is reported on the first.
        std::uint64_t topologySweepPasses{0};
        SweepGeneration topologySweep;
        std::size_t itemBudgetPerCycle{256};
        std::chrono::milliseconds timeBudgetPerCycle{100};
        // A domain that throws sits out until notBefore. The wait doubles with each consecutive
        // failure (from the 5 s cycle up to 10 min) and resets once the domain makes progress or
        // runs out of work, so a failure that is not per-record (backend outage, writer history
        // that needs a bootstrap) is not retried and logged on every cycle.
        struct DomainBackoff {
            std::uint32_t failures{0};
            std::chrono::steady_clock::time_point notBefore{};
            std::string lastError;
        };
        std::array<DomainBackoff, 4> domainBackoff{};
    } memorySyncBackfillState_;
    std::chrono::steady_clock::time_point nextMemorySyncBackfill_{};
    // Inbound apply skips a cycle whose adapter inputs match the last settled pass (complete, no
    // failures, only topology deferrals). A
    // full pass still runs every TuneAdvisor::memorySyncFullApplyInterval(), so local drift (a
    // replicated record deleted or changed locally) is repaired within that bound. Guarded by
    // memorySyncApplyMutex_. Holds the last settled pass's overlay rows (bounded by the
    // merged-cache limit).
    struct SettledMemorySyncApplyInputs;
    std::shared_ptr<SettledMemorySyncApplyInputs> lastSettledMemorySyncApplyInputs_;
    // Graph change generation after the last settled pass, set only when that pass deferred
    // topology edges; a different reading means an endpoint may have appeared locally.
    std::optional<std::uint64_t> lastSettledTopologyDeferredKgGeneration_;
    std::chrono::steady_clock::time_point nextMemorySyncFullApply_{};
    // When the last full pass started and the interval its deadline used, so a profile change
    // can move the pending deadline.
    std::optional<std::chrono::steady_clock::time_point> lastMemorySyncFullApplyStart_;
    std::chrono::minutes memorySyncFullApplyInterval_{0};
    std::atomic<std::uint64_t> memorySyncApplySkippedCycles_{0};
    std::atomic<bool> memorySyncApplySkipDisabled_{false};

    // Cached GLiNER query concept extraction function.
    mutable search::EntityExtractionFunc cachedQueryConceptExtractor_;

    yams::features::AtomicSharedPtr<PluginStatusSnapshot> pluginStatusSnapshot_{};
};

} // namespace yams::daemon
