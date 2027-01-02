#pragma once

#include <yams/app/services/session_service.hpp>
#include <yams/core/fsm_helpers.h>
#include <yams/core/repair_fsm.h>
#include <yams/core/types.h>
#include <yams/daemon/components/RepairTaskRegistry.h>
#include <yams/daemon/components/sqlite_vacuum.h>
#include <yams/daemon/components/TopologyManager.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/metadata/path_tree_repair.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>
#include <boost/asio/awaitable.hpp>
#ifdef YAMS_TESTING
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#endif

namespace yams::metadata {
struct DocumentInfo;
class KnowledgeGraphStore;
class MetadataRepository;
class IMetadataRepository;
} // namespace yams::metadata

namespace yams::api {
class IContentStore;
} // namespace yams::api

namespace yams::extraction {
class IContentExtractor;
} // namespace yams::extraction

namespace yams::vector {
class VectorDatabase;
} // namespace yams::vector

namespace yams::daemon {

class WriteCoordinator;
enum class ResourcePressureLevel : std::uint8_t;

class ServiceManager;
struct StateComponent;
class GraphComponent;
class PostIngestQueue;
class IModelProvider;
class VectorIndexCoordinator;

struct P2pEpochRepairResult {
    bool divergenceDetected{false};
    bool repaired{false};
    std::uint64_t previousEpoch{0};
    std::uint64_t nextEpoch{0};
    std::filesystem::path archivedStorePath;
    std::string message;
};

struct P2pEpochRepairSpec {
    std::filesystem::path dataDir;
    std::filesystem::path configFilePath;
    std::filesystem::path writerAuthManifestPath;
    std::string corpusId;
    std::uint64_t configuredEpoch{0};
    bool handshakeWatermarkDiverged{false};
    std::uint64_t quarantinedWriters{0};
    bool dryRun{false};
    bool force{false};
};

/// Inspects direct P2P epoch/watermark state across config.toml, writer_auth_manifest,
/// and p2p/authenticated-store-v1.json, and (when !dryRun and diverged/forced) archives
/// the retired p2p/ op-store and atomically advances corpus_epoch across all files with
/// rollback on write error. Maps 1:1 to formal/tla/P2pWatermarkRepair.tla.
Result<P2pEpochRepairResult> advanceDirectP2pEpochOnDisk(const P2pEpochRepairSpec& spec);

/**
 * @brief Callback-based dependency bundle for RepairService.
 *
 * Decouples RepairService from ServiceManager so the service can be
 * constructed with any set of accessor lambdas. Every field may return
 * nullptr / empty — callers must null-check.
 */
struct RepairServiceContext {
    std::function<std::shared_ptr<metadata::MetadataRepository>()> getMetadataRepo;
    std::function<std::shared_ptr<api::IContentStore>()> getContentStore;
    std::function<std::shared_ptr<vector::VectorDatabase>()> getVectorDatabase;
    std::function<std::shared_ptr<metadata::KnowledgeGraphStore>()> getKgStore;
    std::function<std::shared_ptr<GraphComponent>()> getGraphComponent;
    std::function<std::shared_ptr<PostIngestQueue>()> getPostIngestQueue;
    std::function<std::shared_ptr<IModelProvider>()> getModelProvider;
    std::function<std::size_t()> getEmbeddingQueuedJobs;
    std::function<std::size_t()> getEmbeddingInFlightJobs;
    std::function<std::vector<std::shared_ptr<extraction::IContentExtractor>>()>
        getContentExtractors;
    std::function<std::string()> resolvePreferredModel;
    std::function<std::string()> getEmbeddingModelName;
    std::function<Result<TopologyManager::RebuildStats>(const std::string&, bool,
                                                        const std::vector<std::string>&)>
        rebuildTopologyArtifacts;
    std::function<Result<std::size_t>(const std::string&, const std::string&)>
        rebuildSemanticNeighborGraph;
    std::function<Result<P2pEpochRepairResult>(bool dryRun, bool force)> repairP2pWatermark;
    // Coordinator for vector-index mutations (may be nullptr in tests / CLI contexts).
    VectorIndexCoordinator* vectorIndexCoordinator{nullptr};
    std::function<WriteCoordinator*()> getWriteCoordinator;
};

/**
 * @brief Build a RepairServiceContext that forwards every accessor through
 * a live ServiceManager. Used by the existing constructor shim so callers
 * that still pass a ServiceManager* get identical behavior.
 */
RepairServiceContext makeRepairServiceContext(ServiceManager* services);

/**
 * @brief Centralized repair service that owns all repair logic.
 *
 * Replaces the old RepairCoordinator with a unified daemon-managed
 * repair system.  The CLI sends RepairRequest via RPC; progress is
 * streamed back as RepairEvent messages.
 *
 * Responsibilities:
 *  - Background scan + detect + repair loop (runs continuously)
 *  - On-demand repair triggered by RPC (RepairRequest)
 *  - Stuck-document recovery (failed extraction, ghost success, stalled)
 *  - Delegates to InternalEventBus for embedding / FTS5 jobs
 */
// Progress of the startup repair scan across queue drains. Positions are document ids (the scan
// pages by id, so deletes and inserts never shift it). A scan that stops at the queue cap
// (maxPendingRepairs) resumes after the last id it scanned once the queue drains. A sweep that
// queued work gets up to kMaxRetrySweeps more sweeps, so documents whose embedding failed
// transiently are picked up in the same run. Thread-safe.
class RepairScanCursor {
public:
    static constexpr int kMaxRetrySweeps = 3;

    // True when no scan is running and either none has run yet, the last one was capped, or a
    // retry sweep is due.
    bool shouldStart() const noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        return !inFlight_ && (!started_ || incomplete_);
    }
    // True while a scan is running.
    bool inFlight() const noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        return inFlight_;
    }
    // True when the next scan starts a retry sweep (rather than resuming a capped one).
    bool retryDue() const noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        return started_ && incomplete_ && lastId_ == 0 && retries_ > 0;
    }
    // Marks a scan in flight; returns the last document id already scanned (0: from the start).
    std::int64_t begin() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        inFlight_ = true;
        started_ = true;
        return lastId_;
    }
    void stoppedAt(std::int64_t lastScannedId, bool queuedWork = false) noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        lastId_ = lastScannedId;
        sweepQueued_ = sweepQueued_ || queuedWork;
        incomplete_ = true;
        inFlight_ = false;
    }
    void finished(bool queuedWork = false) noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        lastId_ = 0;
        const bool retry = (sweepQueued_ || queuedWork) && retries_ < kMaxRetrySweeps;
        sweepQueued_ = false;
        if (retry)
            ++retries_;
        incomplete_ = retry;
        inFlight_ = false;
    }
    // The scan ended early (exception, shutdown): retry from the same position.
    void aborted() noexcept {
        std::lock_guard<std::mutex> lk(mu_);
        incomplete_ = true;
        inFlight_ = false;
    }

private:
    mutable std::mutex mu_;
    std::int64_t lastId_ = 0;
    int retries_ = 0;
    bool started_ = false;
    bool incomplete_ = false;
    bool inFlight_ = false;
    bool sweepQueued_ = false;
};

struct RepairScanGovernance {
    bool foreground{false};
    std::atomic<bool>* cancelRequested{nullptr};
    std::optional<bool>* hostAdmittedCache{nullptr};
};

class RepairService {
public:
    struct Config {
        bool enable{false};
        std::filesystem::path dataDir{};
        std::uint32_t maxBatch{16};
        std::uint32_t maintenanceTokens{1};
        bool allowDegraded{true};
        std::uint32_t maxActiveDuringDegraded{1};
        bool autoRebuildOnDimMismatch{false};
        std::int32_t maxRetries{3};
        std::chrono::seconds stalledThreshold{3600}; // 1 hour
        std::size_t maxPendingRepairs{1000};
        std::uint32_t initialScanDeferTicks{50};
        // Corrupt metadata DB copies (yams.db.corrupt-*) are kept at least this long after
        // quarantine, and removed only once every document is confirmed in the live DB.
        std::chrono::hours corruptDbRetention{24 * 7};
        // How often the background loop re-runs recovery-artifact maintenance.
        std::chrono::minutes recoveryArtifactSweepInterval{6 * 60};
        // Clean-shutdown stamp leftovers (yams.db.integrity.tmp / .claim.<pid>.<n>) of a
        // crashed process are removed only when at least this old.
        std::chrono::minutes stampArtifactMinAge{60};
        // Idle maintenance waits this long after startup (and after a VACUUM that had to
        // yield to new work) before its next check.
        std::chrono::minutes maintenanceDelay{15};
        // How often idle maintenance checks whether vectors.db is worth a VACUUM (0 disables).
        std::chrono::hours vectorVacuumInterval{24};
        // Session files nobody has touched for this long are deleted (0 disables).
        std::chrono::days sessionExpiry{30};
        // Session store to expire; empty means the user's session directory.
        std::filesystem::path sessionsDir{};
        // How often idle maintenance re-runs a path-tree repair pass over all documents (0
        // disables). The first pass starts maintenanceDelay after the loop starts.
        std::chrono::hours pathTreeRepairInterval{24};
        // Documents examined per path-tree repair batch; the loop runs one batch per tick.
        std::size_t pathTreeRepairBatch{256};
    };

    /// Longest path-tree repair interval honored (one year); longer values are clamped.
    static constexpr std::chrono::hours kMaxPathTreeRepairInterval{24 * 365};

    struct RecoveryArtifactMaintenanceStats {
        std::size_t corruptDbsRemoved{0};
        std::size_t corruptDbsRetained{0};
        std::size_t stampArtifactsRemoved{0};
        std::vector<std::string> errors;
    };

    /// Everything that decides whether a vectors.db VACUUM may start or must yield.
    struct VectorVacuumSignals {
        bool shuttingDown{false};
        bool maintenanceAllowed{false};
        ResourcePressureLevel pressure{};
        std::size_t embeddingQueued{0};
        std::size_t embeddingInFlight{0};
        bool indexMutating{false};
        bool repairInProgress{false};
        bool hostDeferred{false}; // the host is busy and the governor is holding repair work
    };

    /// VACUUM holds the vectors.db write lock for the whole rewrite, so it only runs while the
    /// daemon is idle: no client connections, no resource pressure, no queued or in-flight
    /// embedding writes, no index rebuild or bulk load, no on-demand repair, and no host
    /// pressure from other processes.
    [[nodiscard]] static bool vectorVacuumAdmitted(const VectorVacuumSignals& signals) noexcept;

    /// Everything that decides whether the next background path-tree repair batch may run.
    struct PathTreeRepairSignals {
        bool shuttingDown{false};
        bool maintenanceAllowed{false};
        ResourcePressureLevel pressure{};
        bool repairInProgress{false};
        bool startupScanInFlight{false}; // the startup repair scan (also RepairScan work) runs
        bool hostDeferred{false};        // the host is busy and the governor is holding repair work
    };

    /// A path-tree repair batch writes the metadata DB, so it runs only while no client is
    /// connected, there is no resource pressure, no on-demand repair is running (which may be
    /// repairing the path tree itself), the startup repair scan is not running, and the
    /// governor admits deferrable repair work.
    [[nodiscard]] static bool pathTreeRepairAdmitted(const PathTreeRepairSignals& signals) noexcept;

    // Event types for document operations (same as old RepairCoordinator)
    struct DocumentAddedEvent {
        std::string hash;
        std::string path;
    };

    struct DocumentRemovedEvent {
        std::string hash;
    };

    using ProgressFn = std::function<void(const RepairEvent&)>;

    struct RepairBudget {
        std::size_t maxDocuments{16};
        std::chrono::milliseconds maxWallTime{250};
    };

    struct RepairSlice {
        std::int64_t cursorDocumentId{0};
        std::size_t processed{0};
        std::chrono::steady_clock::time_point started{std::chrono::steady_clock::now()};

        bool exhausted(const RepairBudget& budget) const noexcept {
            if (budget.maxDocuments > 0 && processed >= budget.maxDocuments)
                return true;
            if (budget.maxWallTime.count() > 0 &&
                std::chrono::steady_clock::now() - started >= budget.maxWallTime)
                return true;
            return false;
        }
    };

    RepairService(ServiceManager* services, StateComponent* state,
                  std::function<size_t()> activeConnFn, Config cfg);
    RepairService(RepairServiceContext ctx, StateComponent* state,
                  std::function<size_t()> activeConnFn, Config cfg);
    virtual ~RepairService();

    // ── Lifecycle ──
    void start();
    void stop();

    // ── Event-driven interface ──
    void onDocumentAdded(const DocumentAddedEvent& event);
    void onDocumentRemoved(const DocumentRemovedEvent& event);
    void enqueueEmbeddingRepair(const std::vector<std::string>& hashes);

    /// Context passed to each dynamically registered on-demand repair operation.
    struct RepairOperationContext {
        const RepairRequest& request;
        const ProgressFn& progress;
        std::atomic<bool>* cancelRequested{nullptr};
        /// Cached host-pressure deferral admission for this repair run so multi-op runs
        /// (e.g. repairAll) consume at most one DeferrableWork::RepairScan pass per run.
        std::optional<bool> scanHostAdmitted{};
    };

    using OperationRegistry =
        RepairOperationRegistry<RepairRequest, RepairOperationContext, RepairOperationResult>;

    /// Access the dynamic on-demand repair operation registry (for runtime extension or tests).
    OperationRegistry& operationRegistry() noexcept { return operationRegistry_; }
    const OperationRegistry& operationRegistry() const noexcept { return operationRegistry_; }

    // ── On-demand repair (from RPC) ──
    RepairResponse executeRepair(const RepairRequest& request, ProgressFn progress,
                                 std::atomic<bool>* cancelRequested = nullptr);
    boost::asio::awaitable<RepairResponse>
    executeRepairAsync(const RepairRequest& request, ProgressFn progress,
                       std::atomic<bool>* cancelRequested = nullptr);

    /// Returns true if an on-demand repair RPC or background maintenance batch holds the gate.
    bool isRepairInProgress() const noexcept {
        return repairGate_.load(std::memory_order_acquire) != RepairGateState::Idle;
    }

    // ── Live tuning hooks ──
    void setMaintenanceTokens(std::uint32_t tokens) {
        tokens_.store(tokens, std::memory_order_relaxed);
    }
    void setMaxBatch(std::uint32_t maxBatch) {
        maxBatch_.store(maxBatch, std::memory_order_relaxed);
    }

    /// Retention cleanup of crash-recovery leftovers in the data directory. Run periodically by
    /// the background loop when maintenance is allowed; never deletes unconfirmed data.
    RecoveryArtifactMaintenanceStats runRecoveryArtifactMaintenance();

    /// Returns Processing embedding rows whose current attempt began before the cutoff to
    /// Pending, so the repair scan can retry work whose cleanup could not be scheduled. Called
    /// only while the embedding consumer is idle. Returns the number of rows reset.
    std::size_t recoverStalledProcessing(std::int64_t cutoffEpoch);

#ifdef YAMS_TESTING
    /// Observes the background loop's RepairFsm transitions. Set before start(); called on the
    /// loop's thread.
    void testing_setRepairStageObserver(std::function<void(core::RepairFsm::State)> observer) {
        repairStageObserver_ = std::move(observer);
    }
    void testing_setVectorVacuumPolicy(const SqliteVacuumPolicy& policy) {
        vectorVacuumPolicy_ = policy;
    }
    std::optional<SqliteVacuumOutcome> testing_runVectorVacuumMaintenance() {
        return runVectorVacuumMaintenance();
    }
    std::optional<app::services::SessionExpiryResult> testing_runSessionExpiryMaintenance() {
        return runSessionExpiryMaintenance();
    }
    std::optional<metadata::PathTreeRepairStats> testing_runPathTreeRepairBatch() {
        return runPathTreeRepairBatch();
    }
    /// Hold or release the on-demand repair gate as an executing RPC repair would.
    bool testing_claimRepairGate() {
        return repairGate_.transition(RepairGateState::Idle, RepairGateState::OnDemand);
    }
    void testing_releaseRepairGate() {
        repairGate_.store(RepairGateState::Idle, std::memory_order_release);
    }
    /// Run the on-demand path-tree repair (`yams repair --path-tree`).
    RepairOperationResult testing_rebuildPathTree(bool dryRun, const ProgressFn& progress,
                                                  std::atomic<bool>* cancelRequested) {
        return rebuildPathTree(dryRun, progress, cancelRequested);
    }
    /// Runs one startup-scan pass to completion, then drains the queue as the embedding consumer
    /// would. Returns the hashes the pass queued, in order.
    std::vector<std::string> testing_runStartupScanPass() {
        running_.store(true);
        recoverOrphanedProcessingOnce();
        boost::asio::io_context io;
        const std::int64_t start = scanCursor_.begin();
        boost::asio::co_spawn(io, spawnInitialScan(start), boost::asio::detached);
        io.run();
        running_.store(false);
        std::vector<std::string> queued;
        std::lock_guard<std::mutex> lk(queueMutex_);
        while (!pendingDocuments_.empty()) {
            queued.push_back(pendingDocuments_.front());
            pendingDocuments_.pop();
        }
        pendingSet_.clear();
        return queued;
    }
    /// Whether the background loop would start another scan once the queue is empty.
    bool testing_startupScanDue() const { return scanCursor_.shouldStart(); }
#endif
    /// Bump when the rules for what counts as extractable text change (e.g. which MIME types
    /// are text), so documents that failed extraction under the old rules get one retry sweep.
    static constexpr std::string_view kExtractionPolicyVersion = "text-mime-2";
    /// Stable identity of a set of content extractors (plugin names; type names otherwise) and
    /// the extraction policy version. Recorded after a finished startup sweep.
    static std::string extractorFingerprint(
        const std::vector<std::shared_ptr<extraction::IContentExtractor>>& extractors);
    /// Default grace period before an unreferenced chunk file is eligible for orphan deletion.
    static constexpr std::chrono::seconds kDefaultOrphanChunkGracePeriod{300};
#if defined(YAMS_TESTING)
    /// Run the orphaned knowledge-graph cleanup; returns {nodesScanned, nodesDeleted, errors}.
    std::tuple<std::uint64_t, std::uint64_t, std::uint64_t> testing_cleanOrphanedKgEntries() {
        const auto stats = cleanOrphanedKgEntries(false, false, {});
        return {stats.nodesScanned, stats.nodesDeleted, stats.errors};
    }
    /// Run the download-path repair (`yams repair --downloads`).
    RepairOperationResult testing_repairDownloads(bool dryRun) {
        return repairDownloads(dryRun, false, {});
    }
    /// Run the orphaned-chunk cleanup (`yams repair --chunks`).
    RepairOperationResult
    testing_cleanOrphanedChunks(bool dryRun,
                                std::chrono::seconds minAge = std::chrono::seconds{0}) {
        return cleanOrphanedChunks(dryRun, false, {}, minAge);
    }
    /// Run the orphaned-metadata cleanup (`yams repair --orphans`).
    RepairOperationResult testing_cleanOrphanedMetadata(bool dryRun) {
        return cleanOrphanedMetadata(dryRun, false, false, {});
    }
    /// Run the MIME repair operation (not a dry run).
    RepairOperationResult testing_repairMimeTypes() { return repairMimeTypes(false, false, {}); }
    /// Run semantic duplicate removal (`yams repair --dedupe`).
    RepairOperationResult testing_applySemanticDedupe(const RepairRequest& req,
                                                      const ProgressFn& progress = {}) {
        return applySemanticDedupe(req, progress);
    }
    /// Count documents as handled, as the drain loop does.
    void testing_noteRepairResolved(std::uint64_t documents) { noteRepairResolved(documents); }
    /// {backlog, processed} as the status counters would show them.
    std::pair<std::uint64_t, std::uint64_t> testing_repairProgress() const {
        const auto backlog = totalBacklog_.load();
        return {backlog, std::min(processed_.load(), backlog)};
    }
#endif

private:
    class RepairExecutionGuard {
    public:
        explicit RepairExecutionGuard(RepairService& owner);
        ~RepairExecutionGuard();
        RepairExecutionGuard(const RepairExecutionGuard&) = delete;
        RepairExecutionGuard& operator=(const RepairExecutionGuard&) = delete;
        [[nodiscard]] explicit operator bool() const noexcept { return owner_ != nullptr; }

    private:
        RepairService* owner_{nullptr};
    };

    class RepairRun {
    public:
        RepairRun(RepairService& owner, ProgressFn progress, std::atomic<bool>* cancelRequested);

        [[nodiscard]] bool begin(std::string_view operation);
        [[nodiscard]] bool complete(std::string_view operation, RepairOperationResult result);
        [[nodiscard]] RepairResponse finish();
        [[nodiscard]] const ProgressFn& progress() const noexcept { return progress_; }

    private:
        [[nodiscard]] bool isCanceled() const noexcept;
        void emitCancellation(std::string_view operation);

        RepairService& owner_;
        ProgressFn progress_;
        std::atomic<bool>* cancelRequested_;
        RepairResponse response_;
        std::vector<RepairOperationResult> results_;
        std::vector<std::string> errors_;
    };

    void registerDefaultOperations();
    OperationRegistry operationRegistry_;

    // ── Shutdown coordination ──
    struct ShutdownState {
        std::atomic<bool> finished{false};
        std::atomic<bool> running{true};
        std::mutex mutex;
        std::condition_variable cv;
        Config config;
    };

    // ── Background loop (absorbs RepairCoordinator::runAsync) ──
    boost::asio::awaitable<void> backgroundLoop(ShutdownState* shutdownState);
    /// Test seam: sees each RepairFsm transition of the background loop. Empty in production.
    std::function<void(core::RepairFsm::State)> repairStageObserver_;
    boost::asio::awaitable<void> spawnInitialScan(std::int64_t startAfterId);
    RepairScanCursor scanCursor_;
    // Fingerprint of the content extractors the last finished startup sweep ran with, persisted
    // in <dataDir>/repair-extractor-set. A change makes documents whose extraction failed
    // retryable for one sweep.
    std::string sweepExtractorFingerprint_;
    bool sweepExtractorsChanged_{false};
    void beginSweepExtractorCheck(
        const std::vector<std::shared_ptr<extraction::IContentExtractor>>& extractors);
    void finishSweepExtractorCheck();
    /// Resets documents a previous daemon run left Processing (it queued them and died). Runs
    /// once, before this run queues anything.
    void recoverOrphanedProcessingOnce();
    std::atomic<bool> orphansRecovered_{false};
    /// Last idle sweep that returned stalled Processing attempts to Pending.
    std::chrono::steady_clock::time_point lastStalledRecovery_{};
    void performVectorCleanup();
    /// Move one batch of legacy per-snapshot metadata keys into document_snapshots.
    /// Returns true once none remain (or the repository cannot do it).
    bool backfillLegacySnapshotKeysBatch();
    bool maintenanceAllowed() const;
    std::uint64_t legacySnapshotKeysMoved_{0};

    // ── vectors.db VACUUM (idle maintenance) ──
    VectorVacuumSignals collectVectorVacuumSignals() const;
    /// Runs one VACUUM check of vectors.db when admitted. Returns nullopt when the check did
    /// not run (not admitted, vectors disabled, or the vector database is not open on disk).
    std::optional<SqliteVacuumOutcome> runVectorVacuumMaintenance();
    SqliteVacuumPolicy vectorVacuumPolicy_{};

    // ── Session store expiry (idle maintenance) ──
    /// Deletes idle session files when maintenance is allowed. Returns nullopt when the check
    /// did not run (disabled, or clients are connected).
    std::optional<app::services::SessionExpiryResult> runSessionExpiryMaintenance();

    // ── Path-tree repair (idle maintenance) ──
    PathTreeRepairSignals collectPathTreeRepairSignals() const;
    /// Runs one batch of the background path-tree repair pass when admitted, resuming from
    /// pathTreeRepairCursor_, and schedules the next batch (soon while the pass is unfinished,
    /// pathTreeRepairInterval once it completes). Returns the running totals of the pass, or
    /// nullopt when no batch ran (not admitted, or no metadata repository).
    std::optional<metadata::PathTreeRepairStats> runPathTreeRepairBatch();
    std::int64_t pathTreeRepairCursor_{0};
    metadata::PathTreeRepairStats pathTreeRepairPass_{};
    std::chrono::steady_clock::time_point nextPathTreeRepair_{};
    // Held for the duration of a background batch and of on-demand `repair --path-tree`, so
    // stop() can wait (bounded) for an in-flight batch. Never held across a co_await.
    std::timed_mutex pathTreeRepairMutex_;
    // Explicit mutual-exclusion gate shared between on-demand `yams repair` RPCs and background
    // path-tree maintenance batches. Replaces the 2-bool race between repairInProgress_ and
    // maintenanceHoldsRepairGate_.
    enum class RepairGateState : std::uint8_t { Idle, OnDemand, Maintenance };
    // Claims repairGate_ for a background batch; false when an on-demand repair holds it.
    bool claimRepairGateForMaintenance() noexcept;
    void releaseRepairGateForMaintenance() noexcept;
    std::string repairBusyMessage() const;

    // ── Detect missing work ──
    struct MissingWorkResult {
        std::vector<std::string> missingEmbeddings;
        std::vector<std::string> missingFts5;
    };
    struct MissingWorkFlags {
        bool missingEmbedding{false};
        bool missingFts5{false};
    };
    MissingWorkResult detectMissingWork(const std::vector<std::string>& batch);
    /// Whether a document needs its text extracted and FTS-indexed again. Shared by the startup
    /// scan and the per-batch check so the scan never queues work the batch would drop.
    /// Skipped extraction needs nothing; a successful one needs only a missing FTS row.
    static bool ftsRepairNeeded(const metadata::DocumentInfo& d,
                                const std::function<bool()>& ftsIndexed,
                                const std::function<bool()>& canExtract);

    MissingWorkFlags analyzeMissingWorkForHash(
        const std::string& hash, bool checkEmbeddings,
        const std::shared_ptr<api::IContentStore>& contentStore,
        const std::shared_ptr<metadata::MetadataRepository>& metaRepo,
        const std::vector<std::shared_ptr<extraction::IContentExtractor>>& customExtractors) const;

    // ── Dependencies (virtual for unit tests) ──
    virtual std::shared_ptr<metadata::IMetadataRepository> getMetadataRepoForRepair() const;

    [[nodiscard]] bool isShuttingDown() const noexcept {
        return shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire);
    }

    // ── Core repair operations (each returns per-op result) ──
    RepairOperationResult cleanOrphanedMetadata(bool dryRun, bool verbose, bool removeCorrupt,
                                                ProgressFn progress,
                                                RepairScanGovernance governance = {});
    RepairOperationResult repairMimeTypes(bool dryRun, bool verbose, ProgressFn progress,
                                          RepairScanGovernance governance = {});
    RepairOperationResult repairDownloads(bool dryRun, bool verbose, const ProgressFn& progress,
                                          RepairScanGovernance governance = {});
    RepairOperationResult rebuildPathTree(bool dryRun, const ProgressFn& progress,
                                          std::atomic<bool>* cancelRequested = nullptr,
                                          RepairScanGovernance governance = {});
    RepairOperationResult
    cleanOrphanedChunks(bool dryRun, bool verbose, const ProgressFn& progress,
                        std::chrono::seconds minAge = kDefaultOrphanChunkGracePeriod,
                        RepairScanGovernance governance = {});
    RepairOperationResult repairBlockReferences(bool dryRun, bool verbose,
                                                const ProgressFn& progress,
                                                std::atomic<bool>* cancelRequested = nullptr,
                                                RepairScanGovernance governance = {});
    RepairOperationResult repairKnowledgeGraph(const RepairRequest& req, const ProgressFn& progress,
                                               std::atomic<bool>* cancelRequested = nullptr,
                                               RepairScanGovernance governance = {});
    RepairOperationResult rebuildTopologyArtifacts(const RepairRequest& req,
                                                   const ProgressFn& progress);
    RepairOperationResult repairP2pWatermark(const RepairRequest& req, const ProgressFn& progress);
    RepairOperationResult applySemanticDedupe(const RepairRequest& req, const ProgressFn& progress,
                                              RepairScanGovernance governance = {});
    RepairOperationResult rebuildFts5Index(const RepairRequest& req, const ProgressFn& progress,
                                           std::atomic<bool>* cancelRequested = nullptr,
                                           RepairScanGovernance governance = {});
    RepairOperationResult generateMissingEmbeddings(const RepairRequest& req,
                                                    const ProgressFn& progress,
                                                    std::atomic<bool>* cancelRequested = nullptr,
                                                    RepairScanGovernance governance = {});
    boost::asio::awaitable<RepairOperationResult>
    generateMissingEmbeddingsAsync(const RepairRequest& req, const ProgressFn& progress,
                                   std::atomic<bool>* cancelRequested = nullptr,
                                   RepairScanGovernance governance = {});
    RepairOperationResult optimizeDatabase(bool dryRun, bool verbose, ProgressFn progress,
                                           std::atomic<bool>* cancelRequested = nullptr);

    // ── NEW: stuck document recovery ──
    RepairOperationResult recoverStuckDocuments(const RepairRequest& req,
                                                const ProgressFn& progress,
                                                RepairScanGovernance governance = {});
    boost::asio::awaitable<RepairOperationResult>
    recoverStuckDocumentsAsync(const RepairRequest& req, const ProgressFn& progress,
                               std::atomic<bool>* cancelRequested = nullptr,
                               int maxQueueRetries = -1, RepairScanGovernance governance = {});

    struct StuckDocumentInfo {
        enum Category { FailedExtraction, GhostSuccess, StalledPending, StalledProcessing };
        Category category;
        int64_t docId{0};
        std::string hash;
        std::string path;
        int repairAttempts{0};
    };
    std::vector<StuckDocumentInfo> detectStuckDocuments(int32_t maxRetries);

    struct KgCleanupStats {
        uint64_t nodesScanned{0};
        uint64_t orphanNodes{0};
        uint64_t nodesDeleted{0};
        uint64_t edgesDeleted{0};
        uint64_t docEntitiesDeleted{0};
        uint64_t skipped{0};
        uint64_t errors{0};
        std::vector<std::string> issues;
    };
    KgCleanupStats cleanOrphanedKgEntries(bool dryRun, bool verbose, const ProgressFn& progress);

    // ── Scheduling accessors ──
    virtual std::shared_ptr<GraphComponent> getGraphComponentForScheduling() const;
    virtual std::shared_ptr<metadata::KnowledgeGraphStore> getKgStoreForScheduling() const;

    // ── Progress helper ──
    // Count documents taken off the queue and handled; published as repairProcessed.
    void noteRepairResolved(std::uint64_t documents);
    // Publish totalBacklog_ / processed_ to the status counters.
    void publishRepairProgress();
    void beginRepairOperation(std::string_view operation);
    void endRepairOperation();

    // ── Members ──
    RepairServiceContext ctx_;
    StateComponent* state_;
    std::function<size_t()> activeConnFn_;
    // Not changed after construction. The tuner changes the two values below while repair runs.
    Config cfg_;
    std::atomic<std::uint32_t> tokens_{cfg_.maintenanceTokens};
    std::atomic<std::uint32_t> maxBatch_{cfg_.maxBatch};

    // Pending-document queue (background loop)
    std::queue<std::string> pendingDocuments_;
    std::unordered_set<std::string> pendingSet_;
    mutable std::mutex queueMutex_;
    std::condition_variable queueCv_;
    std::atomic<bool> running_{false};

    // Progress tracking
    std::atomic<std::uint64_t> totalBacklog_{0};
    std::atomic<std::uint64_t> processed_{0};
    // Set when a startup sweep begins; the first batch it queues restarts the progress count.
    // Guarded by queueMutex_.
    bool progressResetPending_{false};

    std::shared_ptr<ShutdownState> shutdownState_;
    VectorIndexCoordinator* coordinator_{nullptr}; // not owned; injected via context

    // On-demand repair serialization (only one RPC repair or maintenance batch at a time).
    // Serialization uses the atomic FSM gate below (not a mutex) because the async
    // repair coroutine holds the guard across co_await points and may resume on a
    // different thread — a std::mutex unlocked off-thread aborts under MSVC.
    yams::core::AtomicFsm<RepairGateState> repairGate_{RepairGateState::Idle};
    std::mutex activeRepairMutex_;
    std::condition_variable activeRepairCv_;
    std::uint32_t activeRepairExecutions_{0};
    std::mutex activeScanMutex_;
    std::condition_variable activeScanCv_;
    std::uint32_t activeScans_{0};
};

} // namespace yams::daemon
