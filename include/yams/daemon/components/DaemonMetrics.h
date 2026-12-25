#pragma once

#include <yams/core/cpp23_features.hpp>
#include <yams/core/thread_annotations.h>
#include <yams/daemon/components/LifetimeCounters.h>
#include <yams/daemon/components/polling_completion.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

namespace yams::daemon {

class ServiceManager;
class WorkCoordinator;
class DaemonLifecycleFsm;
struct StateComponent;

struct EmbeddingServiceInfo {
    bool available{false};
    int modelsLoaded{0};
    bool onnxRuntimeEnabled{false};
};

struct MetricsSnapshot {
    bool running{true};
    bool ready{false};
    std::string version;
    std::string overallStatus;
    std::string lifecycleState;
    std::string lastError;

    std::size_t uptimeSeconds{0};
    std::size_t requestsProcessed{0};
    std::size_t activeConnections{0};
    std::size_t maxConnections{0};      // Connection slot limit
    std::size_t connectionSlotsFree{0}; // Available connection slots
    uint64_t oldestConnectionAge{0};    // Age of oldest active connection (seconds)
    uint64_t forcedCloseCount{0};       // Connections closed due to lifetime exceeded
    std::size_t proxyActiveConnections{0};
    std::string proxySocketPath;
    std::size_t ipcTasksPending{0}; // IPC handlers spawned but not yet started
    std::size_t ipcTasksActive{0};  // IPC handlers currently executing
    double memoryUsageMb{0.0};
    double cpuUsagePercent{0.0};

    // Optional memory breakdown (bytes) for deeper diagnostics
    // Keys: rss_bytes, pss_bytes (if available), provider_bytes, vector_index_bytes
    std::map<std::string, std::uint64_t> memoryBreakdownBytes;
    // Low-cost instrumentation counters for memory probes and allocator debug modes.
    // Keys use units in the suffix (for example, memory_sample_us, msl_stack_log_bytes).
    std::map<std::string, std::uint64_t> diagnosticCounters;

    // FSM/MUX
    uint64_t fsmTransitions{0};
    uint64_t fsmHeaderReads{0};
    uint64_t fsmPayloadReads{0};
    uint64_t fsmPayloadWrites{0};
    uint64_t fsmBytesSent{0};
    uint64_t fsmBytesReceived{0};
    uint64_t fsmTimeouts{0};
    uint64_t fsmRetries{0};
    uint64_t fsmErrors{0};
    uint64_t muxActiveHandlers{0};
    int64_t muxQueuedBytes{0};
    uint64_t muxWriterBudgetBytes{0};
    uint32_t retryAfterMs{0};
    // Tuning pool sizes (via FSM metrics)
    uint32_t ipcPoolSize{0};
    uint32_t ioPoolSize{0};
    std::uint32_t searchActive{0};
    std::uint32_t searchQueued{0};
    std::uint64_t searchExecuted{0};
    double searchCacheHitRate{0.0};
    std::uint64_t searchAvgLatencyUs{0};
    std::uint32_t searchConcurrencyLimit{0};
    std::uint64_t searchRejected{0};
    std::uint64_t listActive{0};
    std::uint64_t listRejected{0};
    std::uint64_t grepActive{0};
    std::uint64_t grepRejected{0};
    std::uint64_t addDeferred{0};
    std::uint64_t addRejected{0};

    // Worker pool
    std::size_t workerThreads{0};
    std::size_t workerActive{0};
    std::size_t workerQueued{0};

    // Post-ingest queue metrics
    std::size_t postIngestThreads{0};
    std::size_t postIngestQueued{0};
    std::size_t postIngestInflight{0};
    std::size_t postIngestCapacity{0};
    // Post-ingest backpressure (KG saturation)
    std::uint64_t postIngestBackpressureRejects{0};
    std::size_t kgJobsDepth{0};
    std::size_t kgJobsCapacity{0};
    double kgJobsFillRatio{0.0};
    // High-priority post-ingest queue (used for repair/stuck-doc recovery)
    std::size_t postIngestRpcQueued{0};
    std::size_t postIngestRpcCapacity{0};
    std::size_t postIngestRpcMaxPerBatch{0};
    std::size_t postIngestProcessed{0};
    std::size_t postIngestFailed{0};
    // File/directory add tracking
    std::uint64_t filesAdded{0};
    std::uint64_t directoriesAdded{0};
    std::uint64_t filesProcessed{0};
    std::uint64_t directoriesProcessed{0};
    double postIngestLatencyMsEma{0.0};
    double postIngestRateSecEma{0.0};
    // Pipeline stage metrics (extraction → KG → entity → embedding)
    std::size_t extractionInFlight{0};
    std::size_t kgQueued{0};
    std::size_t kgDropped{0};
    std::size_t kgConsumed{0};
    std::size_t kgInFlight{0};
    std::size_t kgQueueDepth{0}; // Current channel queue depth
    // Entity extraction metrics (external plugins like Ghidra)
    std::size_t entityQueued{0};
    std::size_t entityDropped{0};
    std::size_t entityConsumed{0};
    std::size_t entityInFlight{0};
    std::size_t entityQueueDepth{0}; // Current channel queue depth
    // Embedding Service metrics
    std::size_t embedQueued{0};
    std::size_t embedDropped{0};
    std::size_t embedInFlight{0};
    std::uint64_t embedPreparedDocsQueued{0};
    std::uint64_t embedPreparedChunksQueued{0};
    std::uint64_t embedHashOnlyDocsQueued{0};
    double embedPreparedAvgChunksPerDoc{0.0};
    double vectorRowsPerEmbeddedDoc{0.0};
    // Title extraction metrics
    std::size_t titleQueueDepth{0}; // Current channel queue depth
    std::size_t titleInFlight{0};
    std::size_t titleConcurrencyLimit{0};
    // Dynamic concurrency limits (PBI-05a)
    std::size_t postExtractionLimit{4};
    std::size_t postKgLimit{8};
    std::size_t postEntityLimit{2};
    std::size_t postEmbedLimit{0};
    // Combined enrich limit (entity+title)
    std::size_t postEnrichLimit{0};
    std::size_t enrichInflight{0};
    std::size_t enrichQueueDepth{0};

    // Session watch status
    bool watchEnabled{false};
    uint32_t watchIntervalMs{0};
    std::string watchSession;
    std::string watchRoot;

    // Readiness and init progress
    std::map<std::string, bool> readinessStates; // subsystem -> ready
    std::map<std::string, uint8_t> initProgress; // subsystem -> 0-100

    // Vector DB snapshot (best-effort)
    std::size_t vectorDbSizeBytes{0};
    std::size_t vectorRowsExact{0};
    bool vectorDbInitAttempted{false};
    bool vectorDbReady{false};
    uint32_t vectorDbDim{0};

    // Database init phase visibility (surfaced in `yams daemon status`).
    // databasePhase is "" | "opening" | "checking_integrity" | "recovering" | "migrating"
    // | "ready".
    std::string databasePhase;
    std::uint64_t databasePhaseElapsedMs{0};
    // Post-startup maintenance visibility, separate from database readiness.
    std::string maintenancePhase;
    std::uint64_t maintenancePhaseElapsedMs{0};
    std::string databaseRecoveredAt;
    std::string databaseRecoveredFrom;
    std::string storageWarning;

    // Service states (centralized)
    std::string serviceContentStore; // "running"|"unavailable"
    std::string serviceMetadataRepo; // "running"|"unavailable"
    std::string serviceSearchEngine; // "available"|"unavailable"
    std::string searchEngineReason;  // optional reason when unavailable

    // Document counts (cached from metadata repo, avoid live DB queries on hot path)
    std::uint64_t documentsTotal{0};
    std::uint64_t documentsIndexed{0}; // Exact FTS5 row count
    std::uint64_t documentsContentExtracted{0};
    std::uint64_t documentsEmbedded{0}; // Docs with vector embeddings (from VectorDatabase)

    // FTS5 orphan scan metrics (from InternalEventBus)
    std::uint64_t fts5OrphansDetected{0}; // total orphans found since daemon start
    std::uint64_t fts5OrphansRemoved{0};  // total orphans removed since daemon start
    std::string lastOrphanScanTime;       // ISO8601 timestamp of last scan (empty if never)

    // FTS5 indexing failure breakdown (from InternalEventBus)
    std::uint64_t fts5FailNoDoc{0};      // document not found in metadata
    std::uint64_t fts5FailExtraction{0}; // text extraction failed or empty
    std::uint64_t fts5FailIndex{0};      // FTS5 indexing failed (DB error)
    std::uint64_t fts5FailException{0};  // unexpected exceptions

    // Checkpoint manager stats (PBI-090)
    std::uint64_t checkpointVectorCount{0};
    std::uint64_t checkpointErrorCount{0};
    std::string lastVectorCheckpointTime; // ISO8601 timestamp

    // Content store & compression snapshot (best-effort)
    std::uint64_t storeObjects{0};
    std::uint64_t uniqueBlocks{0};
    std::uint64_t deduplicatedBytes{0};
    double compressionRatio{0.0};
    // Storage size summary (best-effort)
    std::uint64_t logicalBytes{0};  // total logical bytes from content store
    std::uint64_t physicalBytes{0}; // on-disk (scanned) bytes for storage dir (TTL-cached)

    // Storage breakdown (best-effort; populated when detailed=true)
    std::uint64_t casPhysicalBytes{0};      // storage/objects (filesystem blocks)
    std::uint64_t casUniqueRawBytes{0};     // sum of unique raw bytes entering CAS
    std::uint64_t casDedupSavedBytes{0};    // bytes avoided via dedup (duplicate chunks)
    std::uint64_t casCompressSavedBytes{0}; // bytes saved via compression (global monitor)
    std::uint64_t metadataPhysicalBytes{0}; // yams.db + WAL/SHM + refs.db
    std::uint64_t metadataWalBytes{0};      // yams.db-wal size (cached; zero-syscall on status)
    std::uint64_t vectorWalBytes{0};        // vectors.db-wal size (cached; zero-syscall on status)
    // No disk scan has finished yet, so the physical sizes are unknown rather than zero.
    bool physicalScanPending{false};
    // Totals across daemon restarts; unset until the saved totals are loaded.
    std::optional<LifetimeTotals> lifetimeTotals;
    // WAL data-system optics (detailed snapshot; best-effort from WalMetricsProvider)
    std::uint64_t walActiveTransactions{0};
    std::uint64_t walPendingEntries{0};
    std::uint64_t walTotalEntries{0};
    std::uint64_t walTotalBytes{0};
    std::uint64_t walLogFileCount{0};
    std::uint64_t indexPhysicalBytes{0};   // text/search index files (if externalized)
    std::uint64_t vectorPhysicalBytes{0};  // vector DB + index files
    std::uint64_t logsTmpPhysicalBytes{0}; // logs + temp files under data dir
    std::uint64_t physicalTotalBytes{0};   // sum of above components
    std::uint64_t volumeUsedBytes{0};      // statvfs/GetDiskFreeSpaceExW used bytes for the mount
    std::uint64_t storageCapacityBytes{0};
    std::uint64_t storageAvailableBytes{0};
    std::uint64_t storageWriteAdmissionBytes{0};
    std::uint64_t storageEmergencyReserveBytes{0};
    std::uint32_t storageWarningFreePercentBp{0};
    std::uint8_t storagePressureLevel{0}; // DiskPressureLevel code; unknown when zero.

    // Resolved data directory
    std::string dataDir;
    std::string logFile; // live daemon log file path (empty when unknown)
    std::string metadataDbPath;
    std::string vectorDbPath;

    // Content store diagnostics
    std::string contentStoreRoot;  // absolute path to storage root
    std::string contentStoreError; // last initialization error (if any)

    // Embedding/model provider snapshot (best-effort)
    bool embeddingAvailable{false};
    std::string embeddingBackend;   // provider|local|unknown
    std::string embeddingModel;     // preferred/active model name if known
    std::string embeddingModelPath; // resolved model path when known
    uint32_t embeddingDim{0};

    // Vector diagnostics (collected in background to avoid blocking status requests)
    bool vectorEmbeddingsAvailable{false};
    bool vectorScoringEnabled{false};
    std::string searchEngineBuildReason; // "initial"|"rebuild"|"degraded"|"unknown"

    // Search tuning state (from SearchTuner FSM - epic yams-7ez4)
    std::string searchTuningState;  // e.g., "SMALL_CODE", "SCIENTIFIC", "MIXED"
    std::string searchTuningReason; // Human-readable explanation of state selection
    std::map<std::string, double> searchTuningParams; // e.g., {"textWeight": 0.55, ...}

    // ResourceGovernor metrics (memory pressure management)
    uint64_t governorRssBytes{0};     // Current process RSS
    uint64_t governorBudgetBytes{0};  // Memory budget limit
    uint8_t governorPressureLevel{0}; // 0=Normal, 1=Warning, 2=Critical, 3=Emergency
    uint8_t governorHeadroomPct{100}; // Scaling headroom (0-100%)

    // Host pressure (other processes on the machine). Negative values mean "not measured".
    std::string hostPressureSource;
    bool hostPressureElevated{false};
    double hostCpuPressurePct{-1.0};
    double hostIoPressurePct{-1.0};
    double hostMemoryPressurePct{-1.0};
    double hostLoadPerCpu{-1.0};
    std::string deferredBackgroundWork; // comma-separated

    // ONNX concurrency metrics
    uint32_t onnxTotalSlots{0};
    uint32_t onnxUsedSlots{0};
    uint32_t onnxGlinerUsed{0};
    uint32_t onnxEmbedUsed{0};
    uint32_t onnxRerankerUsed{0};

    // DatabaseManager metrics
    uint64_t dbOpenDurationMs{0};
    uint64_t dbMigrationDurationMs{0};
    uint64_t dbOpenErrors{0};
    uint64_t dbMigrationErrors{0};
    uint64_t dbRepositoryInitErrors{0};

    // Route-separated DB pool telemetry (write/work vs read)
    bool dbWritePoolAvailable{false};
    std::size_t dbWritePoolTotalConnections{0};
    std::size_t dbWritePoolAvailableConnections{0};
    std::size_t dbWritePoolActiveConnections{0};
    std::size_t dbWritePoolWaitingRequests{0};
    std::size_t dbWritePoolMaxObservedWaiting{0};
    std::uint64_t dbWritePoolTotalWaitMicros{0};
    std::size_t dbWritePoolTimeoutCount{0};
    std::size_t dbWritePoolFailedAcquisitions{0};
    std::uint64_t dbWritePoolSlowHolders{0};
    std::uint64_t dbWritePoolMaxHolderMicros{0};

    bool dbReadPoolAvailable{false};
    std::size_t dbReadPoolTotalConnections{0};
    std::size_t dbReadPoolAvailableConnections{0};
    std::size_t dbReadPoolActiveConnections{0};
    std::size_t dbReadPoolWaitingRequests{0};
    std::size_t dbReadPoolMaxObservedWaiting{0};
    std::uint64_t dbReadPoolTotalWaitMicros{0};
    std::size_t dbReadPoolTimeoutCount{0};
    std::size_t dbReadPoolFailedAcquisitions{0};
    std::uint64_t dbReadPoolSlowHolders{0};
    std::uint64_t dbReadPoolMaxHolderMicros{0};

    // WorkCoordinator metrics
    std::size_t workCoordinatorActiveWorkers{0};
    bool workCoordinatorRunning{false};
    uint64_t workCoordinatorProgressProbesPosted{0};
    uint64_t workCoordinatorProgressProbesCompleted{0};
    bool workCoordinatorProgressProbeInFlight{false};
    uint64_t workCoordinatorLastProgressAgeMs{0};

    // Vector checkpoint metrics
    uint8_t vectorCheckpointPhase{0};
    uint64_t vectorCheckpointRequests{0};
    uint64_t vectorCheckpointCoalesced{0};
    uint64_t vectorCheckpointStarted{0};
    uint64_t vectorCheckpointCompleted{0};
    uint64_t vectorCheckpointTimedOut{0};
    uint64_t vectorCheckpointPostFailures{0};
    uint64_t vectorCheckpointQueuedAgeMs{0};
    uint64_t vectorCheckpointRunningAgeMs{0};

    // Stream metrics (from StreamMetricsRegistry)
    uint64_t streamTotal{0};
    uint64_t streamBatches{0};
    uint64_t streamKeepalives{0};
    uint64_t streamTtfbAvgMs{0};

    // Title extraction metrics (from InternalEventBus)
    uint64_t titleQueued{0};
    uint64_t titleDropped{0};
    uint64_t titleConsumed{0};

    // FTS5 indexing metrics (full picture from InternalEventBus)
    uint64_t fts5Queued{0};
    uint64_t fts5Dropped{0};
    uint64_t fts5Consumed{0};

    // Symbol extraction metrics (from InternalEventBus)

    // GC pipeline metrics (from InternalEventBus)
    uint64_t gcQueued{0};
    uint64_t gcDropped{0};
    uint64_t gcConsumed{0};

    // Entity graph pipeline metrics (from InternalEventBus)
    uint64_t entityGraphQueued{0};
    uint64_t entityGraphDropped{0};
    uint64_t entityGraphConsumed{0};

    // Gradient limiter per-stage metrics (from PostIngestQueue)
    struct GradientLimiterMetrics {
        double limit{0.0};
        double smoothedRtt{0.0};
        double gradient{0.0};
        uint32_t inFlight{0};
        uint64_t acquireCount{0};
        uint64_t rejectCount{0};
    };
    GradientLimiterMetrics glExtraction;
    GradientLimiterMetrics glKg;
    GradientLimiterMetrics glEntity;
    GradientLimiterMetrics glTitle;
    GradientLimiterMetrics glEmbed;
    bool gradientLimitersEnabled{false};

    // Deferred ingestion queue depth (store_document_tasks channel)
    std::size_t deferredQueueDepth{0};

    // Repair service metrics
    bool repairRunning{false};
    bool repairInProgress{false};
    std::uint64_t repairQueueDepth{0};
    std::uint64_t repairBatchesAttempted{0};
    std::uint64_t repairEmbeddingsGenerated{0};
    std::uint64_t repairEmbeddingsSkipped{0};
    std::uint64_t repairFailedOperations{0};
    std::uint64_t repairIdleTicks{0};
    std::uint64_t repairBusyTicks{0};
    std::uint64_t repairTotalBacklog{0};
    std::uint64_t repairProcessed{0};
    std::uint64_t repairPathTreeRepaired{0};
    std::uint64_t repairCurrentOperationCode{0};
    std::uint64_t repairCurrentOperationElapsedMs{0};

    // Topology rebuild telemetry
    bool topologyRebuildRunning{false};
    bool topologyArtifactsFresh{false};
    bool topologyLastRunSucceeded{false};
    bool topologyLastRunSkipped{false};
    bool topologyLastRunFullRebuild{true};
    bool topologyLastRunStored{false};
    std::uint64_t topologyDirtyDocuments{0};
    std::uint64_t topologyLastSuccessAgeMs{0};
    std::uint64_t topologyRebuildLagMs{0};
    std::uint64_t topologyRebuildRunningAgeMs{0};
    std::uint64_t topologyLastDurationMs{0};
    std::uint64_t topologyRebuildsTotal{0};
    std::uint64_t topologyRebuildFailuresTotal{0};
    std::uint64_t topologyLastDocumentsRequested{0};
    std::uint64_t topologyLastDocumentsProcessed{0};
    std::uint64_t topologyLastDocumentsMissingEmbeddings{0};
    std::uint64_t topologyLastDocumentsMissingGraphNodes{0};
    std::uint64_t topologyLastClustersBuilt{0};
    std::uint64_t topologyLastMembershipsBuilt{0};
    std::uint64_t topologyLastDirtySeedCount{0};
    std::uint64_t topologyLastDirtyRegionDocs{0};
    std::uint64_t topologyLastCoalescedDirtySets{0};
    std::uint64_t topologyLastFallbackFullRebuilds{0};
    std::string topologyLastReason;
    std::string topologyLastSnapshotId;
    std::string topologyLastAlgorithm;

    // Freshness metadata for status consumers. The daemon publishes a fast snapshot on a short
    // cadence and an optional detailed enrichment snapshot on a slower cadence. Request-time
    // status calls should return immediately and use these fields to communicate staleness.
    std::uint64_t statusSnapshotAgeMs{0};
    bool statusSnapshotStale{false};
    std::uint64_t statusDetailAgeMs{0};
    bool statusDetailStale{true};
    bool statusDetailAvailable{false};
};

/// Cached proportional-set-size probe. /proc/self/smaps_rollup walks every VMA of the process
/// and costs 10-20 ms of kernel time on a daemon with hundreds of MiB mapped; read on every
/// metrics poll it was most of the daemon's idle CPU. PSS only feeds status (memoryUsageMb,
/// pss_bytes), so it is re-read at most once per `ttl`; RSS (/proc/self/status, O(1)) is read
/// on every poll as before.
struct PssSampleState {
    std::chrono::steady_clock::time_point lastAt{};
    std::uint64_t lastKb{0};
};
std::uint64_t sampleProcessPssKb(PssSampleState& state, std::chrono::steady_clock::time_point now,
                                 std::chrono::milliseconds ttl,
                                 const std::function<std::uint64_t()>& readPss);
/// 5 s while the daemon is busy, 10 s while idle.
std::chrono::milliseconds pssSampleTtl(bool daemonIdle) noexcept;

class SocketServer; // Forward declaration

class DaemonMetrics : public std::enable_shared_from_this<DaemonMetrics> {
public:
    DaemonMetrics(const DaemonLifecycleFsm* lifecycle, const StateComponent* state,
                  const ServiceManager* services, WorkCoordinator* coordinator,
                  const SocketServer* socketServer = nullptr);
    ~DaemonMetrics();

    // Start background polling loop to keep metrics cache hot
    void startPolling();
    // Stop background polling loop
    void stopPolling();
    /// Counts everything up to now and saves the lifetime totals. For shutdown: call it once
    /// requests have stopped and while the ServiceManager is still alive.
    void saveLifetimeCounters();
    [[nodiscard]] bool isPollingActive() const noexcept {
        return pollingActive_.load(std::memory_order_acquire);
    }
    /// Number of completed polling iterations (observability; tests use it to check cadence).
    [[nodiscard]] std::uint64_t pollingIterations() const noexcept {
        return pollingIterations_.load(std::memory_order_acquire);
    }

    // Retrieve metrics snapshot. When detailed is true, include deep store stats
    // (may perform additional I/O) without poisoning the basic cache.
    // Returns a shared_ptr for zero-copy, thread-safe access.
    std::shared_ptr<const MetricsSnapshot> getSnapshot(bool detailed) const;
    // Backward-compatible basic snapshot (no deep store stats)
    std::shared_ptr<const MetricsSnapshot> getSnapshot() const { return getSnapshot(false); }
    // Optional: force refresh cache now (used by periodic ticker)
    void refresh();

    struct SnapshotFreshness {
        std::uint64_t snapshotAgeMs{0};
        bool snapshotStale{false};
        std::uint64_t detailAgeMs{0};
        bool detailStale{true};
        bool detailAvailable{false};
        [[nodiscard]] bool needsSyncRefresh(bool detailedRequest) const {
            return snapshotStale || (detailedRequest && detailStale);
        }
    };

    /// Live atomic counter overlay evaluated on status reads without deep-copying MetricsSnapshot.
    struct LiveCounterOverlay {
        bool populated{false};
        std::uint64_t documentsTotal{0};
        std::uint64_t documentsIndexed{0};
        std::uint64_t documentsContentExtracted{0};
        std::uint64_t documentsEmbedded{0};
        double vectorRowsPerEmbeddedDoc{0.0};
        std::size_t postIngestQueued{0};
        std::size_t postIngestInflight{0};
        std::uint32_t searchActive{0};
        std::uint32_t searchQueued{0};
        std::uint64_t searchExecuted{0};
        std::uint64_t requestsProcessed{0};
        std::size_t postIngestProcessed{0};
        std::size_t postIngestFailed{0};
        std::uint64_t repairBatchesAttempted{0};
        std::uint64_t repairEmbeddingsGenerated{0};
        std::uint64_t casDedupSavedBytes{0};
        std::optional<LifetimeTotals> lifetimeTotals;
        std::uint64_t lifetimeSeq{0};
    };

    /// Zero-copy view of the published snapshot paired with freshly computed staleness and live
    /// atomic counters. Preferred by RequestDispatcher::handleStatusRequest().
    struct SnapshotView {
        std::shared_ptr<const MetricsSnapshot> base;
        SnapshotFreshness freshness;
        LiveCounterOverlay live;
    };

    /// Return a zero-copy view of the cached snapshot plus live atomic overlay without cloning
    /// MetricsSnapshot's maps or strings.
    [[nodiscard]] std::optional<SnapshotView> getSnapshotView(bool detailed) const;

    // Set SocketServer (called after SocketServer is created, which happens after DaemonMetrics)
    void setSocketServer(const SocketServer* socketServer);

private:
    struct CachedSnapshotState {
        std::shared_ptr<const MetricsSnapshot> fast;
        std::shared_ptr<const MetricsSnapshot> detailed;
        // NOLINT(no-bit-fields): false positive — time_point members are not bit-fields.
        std::chrono::steady_clock::time_point fastAt{};
        // NOLINT(no-bit-fields): false positive — time_point members are not bit-fields.
        std::chrono::steady_clock::time_point detailedAt{};
        std::uint64_t generation{0};
    };

    boost::asio::awaitable<void> pollingLoop(); // Background polling loop
    std::shared_ptr<const MetricsSnapshot> buildDecoratedSnapshot(bool detailed) const;
    MetricsSnapshot buildMinimalSnapshot() const;
    MetricsSnapshot collectSnapshot(bool detailed) const;
    void populateCommonSnapshot(MetricsSnapshot& snapshot, bool detailed) const;
    void populateReadinessSnapshot(MetricsSnapshot& snapshot) const;
    void populateLifecycleSnapshot(MetricsSnapshot& snapshot) const;
    void populateWorkerPipelineSnapshot(MetricsSnapshot& snapshot) const;
    void populateRuntimeCounterSnapshot(MetricsSnapshot& snapshot) const;
    void populateResourceVectorSnapshot(MetricsSnapshot& snapshot, bool detailed) const;
    void enrichDetailedSnapshot(MetricsSnapshot& snapshot) const;
    CachedSnapshotState loadCachedSnapshotState() const;
    SnapshotFreshness evaluateSnapshotFreshness(const CachedSnapshotState& state,
                                                std::chrono::steady_clock::time_point now) const;
    void applySnapshotFreshness(MetricsSnapshot& snapshot,
                                const SnapshotFreshness& freshness) const;
    std::shared_ptr<const MetricsSnapshot> collectAndPublishSnapshot(bool detailed) const;
    void publishSnapshotPair(const std::shared_ptr<MetricsSnapshot>& fastSnapshot,
                             const std::shared_ptr<MetricsSnapshot>& detailedSnapshot,
                             std::chrono::steady_clock::time_point publishedAt) const;
    void scheduleBackgroundRefresh(bool detailed) const;

    const DaemonLifecycleFsm* lifecycle_;
    const StateComponent* state_;
    const ServiceManager* services_;
    const SocketServer* socketServer_;
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;

    // Lightweight memoization to avoid repeated /proc reads; 0 disables caching
    uint32_t cacheMs_{250};
    // Shared mutex for concurrent reads, exclusive writes
    mutable std::shared_mutex cacheMutex_;
    mutable std::shared_ptr<MetricsSnapshot> cachedSnapshot_{nullptr};
    mutable std::shared_ptr<MetricsSnapshot> cachedDetailedSnapshot_{nullptr};
    mutable std::chrono::steady_clock::time_point lastUpdate_{};
    mutable std::chrono::steady_clock::time_point lastDetailedUpdate_{};
    // Lock-free published snapshot bundle for zero-contention status reads.
    mutable yams::features::AtomicSharedPtr<const CachedSnapshotState> publishedBundle_;
    mutable std::atomic<std::uint64_t> bundleGeneration_{0};
    std::uint64_t instanceId_{0};
    // Physical storage breakdown (updated separately with TTL, reuses cacheMutex_)
    mutable MetricsSnapshot cached_{}; // Only physical storage breakdown fields used
    mutable std::atomic<bool> refreshQueued_{false};
    mutable std::atomic<bool> detailedRefreshQueued_{false};

    // Background polling control
    std::atomic<bool> pollingActive_{false};
    std::atomic<std::uint64_t> pollingIterations_{0};
    // Poll period for the next iteration: cacheMs_ while the daemon is busy or a status
    // client is reading, the tuning idle tick otherwise. A stale status read cancels the
    // timer (scheduleBackgroundRefresh), so values are never older than one idle tick.
    std::chrono::milliseconds nextPollDelay() const;
    // State the polling loop's frame shares with stopPolling(). Heap-allocated and held by the
    // frame as well: when the WorkCoordinator stops first the frame is abandoned at its co_await
    // and destroyed only with the io_context, possibly after this object, so the frame's exit
    // guard must not touch `this` (lt-safety A2.2).
    struct PollingLifecycle {
        // Timer to cancel from stopPolling()/scheduleBackgroundRefresh(); strand-serialized.
        std::atomic<boost::asio::steady_timer*> timer{nullptr};
        // Shutdown synchronization - signaled when polling loop exits
        detail::PollingCompletion completion;
    };
    std::shared_ptr<PollingLifecycle> polling_ = std::make_shared<PollingLifecycle>();

    // CPU utilization sampling state (Linux): deltas over /proc since last snapshot
    mutable std::uint64_t lastProcJiffies_{0};
    mutable std::uint64_t lastTotalJiffies_{0};

    // TTL cache for physical storage scan.
    // The disk walk can touch millions of CAS objects on large corpora. It is
    // dispatched off the polling strand so a slow walk cannot starve snapshot
    // publishes. At most one walk is in flight at any moment.
    mutable std::chrono::steady_clock::time_point lastPhysicalAt_{};
    mutable std::uint64_t lastPhysicalBytes_{0};
    mutable std::uint64_t lastWalkDurationMs_{0};
    // The last full per-file walk of <data>/storage. While the tree fingerprint is unchanged
    // the walk reuses these totals instead of statting every object again.
    struct StorageWalkTotals {
        std::uint64_t fingerprint{0};
        std::chrono::steady_clock::time_point at{};
        std::uint64_t total{0};
        std::uint64_t casObjects{0};
        std::uint64_t refsDb{0};
        std::uint64_t tmp{0};
    };
    mutable StorageWalkTotals lastStorageWalk_{};
    mutable std::atomic<bool> physicalWalkInFlight_{false};
    mutable std::atomic<bool> detailedCollectInFlight_{false};
    mutable std::atomic<bool> storeStatsCollectInFlight_{false};

    // Totals across restarts, saved in the data directory. Every snapshot observes the
    // counters; the file is read and written off the polling strand. The mutex covers reading a
    // counter together with observing it: a value observed late would look like a restart.
    mutable std::mutex lifetimeObserveMutex_;
    mutable LifetimeCounters lifetime_;
    // Lock-free seqlock cache for LifetimeCounters readouts: avoids taking lifetimeObserveMutex_
    // and LifetimeCounters::mutex_ on concurrent reads when raw counters have not changed.
    mutable std::atomic<std::uint64_t> lifetimeSeq_{0};
    mutable std::array<std::atomic<std::uint64_t>, kLifetimeCounterCount> lastRawObserved_{};
    mutable std::atomic<std::uint8_t> lastRawMask_{0};
    mutable std::array<std::atomic<std::uint64_t>, kLifetimeCounterCount> cachedSinceStart_{};
    mutable std::array<std::atomic<std::uint64_t>, kLifetimeCounterCount> cachedTotals_{};
    mutable std::atomic<bool> cachedLifetimeOpen_{false};
    mutable std::atomic<std::uint64_t> cachedDedupSavedBytes_{0};
    mutable std::atomic<bool> cachedStoreStatsPopulated_{false};
    std::atomic<bool> lifetimeIoInFlight_{false};
    std::chrono::steady_clock::time_point lastLifetimeIoAt_{}; // polling strand only
    void observeLifetimeCounters() const;
    [[nodiscard]] std::shared_ptr<const CachedSnapshotState> loadPublishedBundle() const;
    [[nodiscard]] LifetimeCounters::LifetimeReadout
    readCumulativeCounts(std::uint64_t& outSeq,
                         std::optional<std::uint64_t> preloadedSearchQueries = std::nullopt,
                         bool hasPreloadedSearch = false) const;
    [[nodiscard]] LiveCounterOverlay collectLiveOverlay(const MetricsSnapshot& base) const;
    void populateCumulativeCounts(MetricsSnapshot& snapshot) const;
    void openOrSaveLifetimeCounters();
    void dispatchLifetimeIo(std::chrono::steady_clock::time_point now);
    WorkCoordinator* coordinator_{nullptr};

    // Cached ContentStore::getStats() result. cs->getStats() triggers a
    // full-table aggregate on block_references via ReferenceCounter::getStats()
    // — seconds on large corpora. Refreshed off the polling strand; readers
    // (populateCommonSnapshot) use the cached value.
    struct CachedStoreStats {
        std::uint64_t totalObjects{0};
        std::uint64_t totalBytes{0};
        std::uint64_t totalUncompressedBytes{0};
        std::uint64_t deduplicatedBytes{0};
        std::uint64_t uniqueBlocks{0};
        std::uint64_t compressionSaved{0};
        double dedupRatio{0.0};
        bool populated{false};
    };
    mutable CachedStoreStats cachedStoreStats_{};
    mutable std::chrono::steady_clock::time_point lastStoreStatsAt_{};
    uint32_t storeStatsTtlMs_{5000};

    void dispatchPhysicalWalk() const;
    void dispatchDetailedCollect() const;
    void dispatchStoreStatsRefresh() const;
    void dispatchOffStrand(std::atomic<bool>& guard, const char* name,
                           std::function<void()> op) const;

    // TTL cache for expensive document counts (avoid blocking DB queries on hot path)
    mutable std::chrono::steady_clock::time_point lastDocCountsAt_{};
    mutable std::uint64_t cachedDocumentsTotal_{0};
    mutable std::uint64_t cachedDocumentsIndexed_{0};
    mutable std::uint64_t cachedDocumentsExtracted_{0};
    mutable std::uint64_t cachedDocumentsEmbedded_{0};
    mutable std::uint64_t cachedVectorRows_{0};
    mutable std::uint64_t cachedVectorDbSizeBytes_{0};
    mutable bool hasVectorDbSizeCache_{false};
    mutable std::uint64_t cachedMetadataWalBytes_{0};
    mutable std::uint64_t cachedVectorWalBytes_{0};
    mutable bool hasWalSizeCache_{false};
    uint32_t docCountsTtlMs_{5000}; // 5s TTL for document counts

    // TTL cache for SearchTuner state (avoid re-instantiation on every poll - yams-fbtq)
    mutable std::shared_mutex tunerCacheMutex_; // protects tuner cache state
    mutable std::chrono::steady_clock::time_point lastTunerStateAt_{};
    mutable std::string cachedTuningState_;
    mutable std::string cachedTuningReason_;
    mutable std::map<std::string, double> cachedTuningParams_;
    mutable std::uint64_t cachedTunerDocCount_{0}; // docCount when tuner was cached
    uint32_t tunerStateTtlMs_{30000}; // 30s TTL for tuner state (matches CorpusStats cache)

    // Rate-limited PSS probe (see sampleProcessPssKb); shared by the polling loop and
    // request-time collection, hence the mutex.
    std::uint64_t cachedPssKb() const;
    mutable std::mutex pssMutex_;
    mutable PssSampleState pssState_ YAMS_GUARDED_BY(pssMutex_);
};

std::uint64_t computePhysicalWalkTtl(std::uint64_t lastDurationMs) noexcept;

/// Fingerprint of a content-store tree from directory mtimes only: the root, its child
/// directories and theirs (the object shards). Adding or removing an object changes its shard
/// directory's mtime, so an unchanged fingerprint means a per-file walk would find the same
/// objects. Returns 0 when the root does not exist.
std::uint64_t storageTreeFingerprint(const std::filesystem::path& root) noexcept;

/// How long an unchanged fingerprint may stand in for the full walk. Bounds drift from changes
/// the fingerprint cannot see, such as a file rewritten in place deeper than two levels.
inline constexpr std::chrono::minutes kStorageWalkMaxReuse{30};

} // namespace yams::daemon
