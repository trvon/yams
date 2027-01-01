#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/types.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/embedding_service_config.h>
#include <yams/daemon/components/InitWaiterOwnership.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuningConfig.h>
#include <yams/daemon/resource/model_provider.h> // For ModelPoolConfig in DaemonConfig
#include <yams/memory_sync/corpus_scope.h>
#include <yams/memory_sync/memory_sync_limits.h>
#include <yams/storage/disk_pressure.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>
#include <yams/compat/thread_stop_compat.h>
//

namespace yams::daemon {

// Forward declarations for components
class LifecycleComponent;
class DaemonLifecycleAdapter;
class ServiceManager;
class RequestDispatcher;
class DaemonMetrics;
class SocketServer;
class IOCoordinator;
class TuningManager; // centralized tuner (moved from ServiceManager)
// Forward decls for GTEST-only accessors are below guarded by YAMS_TESTING

struct DaemonConfig {
    std::filesystem::path dataDir;
    std::filesystem::path socketPath;
    std::filesystem::path pidFile;
    std::filesystem::path logFile;
    std::chrono::milliseconds requestTimeout{5000};
    std::string logLevel = "info";
    bool enableModelProvider = false;
    bool modelProviderRequired = false;
    ModelPoolConfig modelPoolConfig;
    std::filesystem::path pluginDir;
    std::string pluginNamePolicy{"relaxed"};
    bool pluginDirStrict{false};
    std::vector<std::filesystem::path> trustedPluginPaths;
    // Default to disabled to avoid unintended plugin loading in plain daemon
    // invocations and tests that don't explicitly opt in. Tests that rely on
    // plugins (e.g., ONNX embeddings) set this to true in their config.
    bool autoLoadPlugins = false;
    bool enableAutoRepair = true;
    // Fill the grep trigram index in the background ([daemon] grep_trigram_index). Off leaves
    // grep scanning every document, as before the index existed.
    bool enableGrepTrigramIndex = true;
    bool useMockModelProvider = false;
    size_t autoRepairBatchSize = 32;
    bool autoRebuildOnDimMismatch = false;
    // When the training-free embedding space changes dimension (e.g. the static-embedding table
    // replaces the hash encoder), recreate the vector tables at startup and re-embed in the
    // background. Config: daemon.auto_migrate_embeddings.
    bool autoMigrateEmbeddings = true;
    size_t maxPendingRepairs = 1000;
    // Embedded one-shot clients (sandboxed CLIs, Codex) should avoid startup maintenance that can
    // outlive the command and make teardown expensive. Request handlers may still perform explicit
    // writes, but opportunistic reconcile/rebuild work is suppressed.
    bool embeddedOneShot = false;

    // Immutable startup safeguards consumed by EmbeddingService.
    EmbeddingServiceConfig embeddingService;

    // Search maintenance is resolved once at ServiceManager construction. A missing typed value
    // preserves the installed YAMS_DISABLE_SEARCH_REBUILDS compatibility overlay; explicit typed
    // values outrank ambient process state.
    struct SearchMaintenancePolicy {
        std::optional<bool> automaticRebuildsEnabled;
        std::string automaticRebuildsSource;
    } searchMaintenance;

    // Daemon-local disk pressure policy. Resolved from [storage.disk_pressure]; no env overlays.
    storage::DiskPressurePolicy diskPressure{};

    // Opt-in group-commit WAL pack storage policy. Resolved from [storage]; no env overlays.
    struct PackedStoragePolicy {
        bool enabled{false};
        std::size_t maxObjectBytes{256ULL * 1024ULL};
        std::uint64_t segmentBytes{64ULL * 1024ULL * 1024ULL};
    } packedStorage;

    // Typed runtime instrumentation profile. The "memory" profile suppresses
    // opportunistic startup maintenance that creates large transient allocator
    // churn, which is especially expensive under macOS MallocStackLogging.
    struct InstrumentationPolicy {
        // "auto" enables the memory profile when MallocStackLogging is present;
        // "memory" forces it; "normal"/"off" disables it.
        bool memoryProfileActive{false};
        bool suppressAutoRepair{false};
        bool suppressSimeonLexicalBuild{false};
        bool suppressVectorIndexBuild{false};
        std::uint64_t mslStackLogWarnBytes{2ULL * 1024ULL * 1024ULL * 1024ULL};
    } instrumentation;

    // Per-plugin configuration: plugin name -> JSON config string
    // Parsed from [plugins.<name>] sections in config.toml
    std::map<std::string, std::string> pluginConfigs;

    // Adaptive tuning configuration (no envs)
    TuningConfig tuning{};
    // Path to loaded config file for reloads
    std::filesystem::path configFilePath;

    struct GraphPrunePolicy {
        bool enabled{false};
        std::size_t keepLatestPerCanonical{3};
        std::chrono::minutes interval{60};
        std::chrono::minutes initialDelay{10};
    } graphPrune;

    /// Idle maintenance run by the repair service. Resolved from [daemon.maintenance].
    struct MaintenancePolicy {
        /// How often vectors.db is checked for a reclaiming VACUUM; 0 disables.
        std::chrono::hours vectorVacuumInterval{24};
        /// Session files nobody has touched for this long are deleted; 0 disables.
        std::chrono::days sessionExpiry{30};
        /// How often a path-tree repair pass re-scans all documents; 0 disables.
        std::chrono::hours pathTreeRepairInterval{24};
        /// Documents examined per path-tree repair batch (one batch per loop tick).
        std::size_t pathTreeRepairBatch{256};
    } maintenance;

    /// Opt-in document-history retention. Newest versions are always retained;
    /// older versions are removed through DocumentService and then reclaimed by
    /// normal storage GC.
    struct DocumentRetentionPolicy {
        bool enabled{false};
        std::size_t keepLatest{3};
        std::chrono::minutes interval{24 * 60};
        std::chrono::minutes initialDelay{10};
    } documentRetention;

    // Forward decls for GTEST-only accessors are below guarded by YAMS_TESTING
    /// Opt-in P2P memory sync. Runs the version-vector + LWW sync loop against
    /// a shared store (filesystem dir or s3/R2) so multiple daemons converge.
    /// No YAMS_* env knobs.
    struct MemorySyncPolicy {
        bool enabled{false};
        memory_sync::CorpusScope corpusScope{memory_sync::CorpusScope::Personal};
        std::string nodeId;              // explicit stable daemon writer UUID
        std::string corpusId;            // stable replication-domain identifier
        std::uint64_t corpusEpoch{0};    // incompatible reset/migration generation
        std::string transport{"direct"}; // "direct" | legacy "shared-store"
        std::string listen{"127.0.0.1:9721"};
        std::string identityKeyPath; // empty -> <dataDir>/p2p/identity.pem
        bool allowFirstContact{false};
        std::size_t maxPeers{1024};
        std::string backend{"filesystem"}; // shared-store only: "filesystem" | "s3"
        std::string path;                  // shared-store path; direct uses a daemon-local op store
        std::uint32_t syncIntervalMs{5000};
        memory_sync::MemorySyncLimits limits{};
        std::string mode{"persistent"};
        std::string sessionId;
        std::uint32_t temporarySessionTtlMs{0};
        bool writerAuthRequired{false};
        std::string writerAuthManifestPath;
        std::vector<std::string> publishTags{};
        bool publishTagsConfigured{false};
        std::vector<std::string> queryTags{};
        bool queryTagsConfigured{false};
    } memorySync;

    struct DownloadPolicy {
        bool enable{false};                               // feature gate
        std::vector<std::string> allowedHosts{};          // exact or wildcard patterns
        std::vector<std::string> allowedSchemes{"https"}; // schemes to allow (default https)
        bool requireChecksum{true};                       // require algo:hex on requests
        bool storeOnly{true};                     // only write into CAS (no arbitrary paths)
        std::chrono::milliseconds timeout{60000}; // per-request timeout
        std::uint64_t maxFileBytes{0};            // 0 = unlimited
        size_t rateLimitRps{0};                   // 0 = unlimited
        std::string sandbox{"subprocess"};        // future: platform-specific isolation
    } downloadPolicy;
};

class YamsDaemon {
public:
    explicit YamsDaemon(const DaemonConfig& config = {});
    ~YamsDaemon();

    // Lifecycle management
    Result<void> start();
    Result<void> stop();
    bool waitForStopCompletion(std::chrono::milliseconds timeout);
    /// stop(); if another thread already owns the close, wait for it and retry if it failed.
    Result<void> stopOrAwaitClose(std::chrono::milliseconds timeout);
    /// Run the daemon main loop on the calling thread. Call after start().
    /// Returns when stopRequested_ becomes true or requestStop() is called.
    void runLoop();
    /// Checked entry boundary; success does not certify Ready or completed shutdown.
    Result<void> runLoopChecked();
    /// Wait between main-loop ticks: 50 ms while an external shutdown flag is bound and the
    /// daemon is busy; while idle the tuning idle tick, capped at 200 ms when a flag is bound.
    static uint32_t runLoopWaitMs(bool daemonIdle, bool externalShutdownFlag, uint32_t tickMs,
                                  uint32_t idleTickMs) noexcept;
    /// Test helper: trigger deferred async initialization and the init waiter
    /// without entering the long-lived runLoop wait loop.
    void testingStartAsyncInitWithoutRunLoop();
    Result<void> testingStartAsyncInitWithoutRunLoopChecked();
#if defined(YAMS_TESTING)
    // Install before start(); immutable until all daemon callers/waiters have joined.
    bool testingSetBeforeInitOutcomeObserver(std::function<void()> observer) {
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }
        beforeInitOutcomeObserverForTesting_ = std::move(observer);
        return true;
    }
    bool testingSetAfterShutdownAdmissionObserver(std::function<void()> observer) {
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }
        afterShutdownAdmissionObserverForTesting_ = std::move(observer);
        return true;
    }
    bool testingSetBeforeInitWaiterPublicationObserver(std::function<void()> observer) {
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }
        beforeInitWaiterPublicationObserverForTesting_ = std::move(observer);
        return true;
    }
    bool testingSetAdditionalInitWaiterAdmission(std::function<bool()> permission) {
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }
        additionalInitWaiterAdmissionForTesting_ = std::move(permission);
        return true;
    }
    bool testingSetBeforeInitWaiterJoinObserver(std::function<void()> observer) {
        if (running_.load(std::memory_order_acquire)) {
            return false;
        }
        beforeInitWaiterJoinObserverForTesting_ = std::move(observer);
        return true;
    }
    /// Stands in for client requests executing on the IPC handler, which increments this
    /// counter for every non-health request. Tests use it to drive client-demand gating.
    void testingAdjustExecutingRequests(std::int64_t delta) {
        state_.stats.activeNonHealthRequests.fetch_add(static_cast<std::uint64_t>(delta),
                                                       std::memory_order_relaxed);
    }
#endif
    void requestStop() {
        stopRequested_.store(true, std::memory_order_release);
        stop_cv_.notify_all();
    }
    bool isRunning() const { return running_.load(); }
    bool isStopRequested() const { return stopRequested_.load(); }

    const StateComponent& getState() const { return state_; }
    std::size_t activeListWaiterCount() const;
    // Lifecycle FSM accessor
    const DaemonLifecycleFsm& getLifecycle() const { return lifecycleFsm_; }
    // Mark or clear subsystem degradation (sticky until cleared by operator action)
    void setSubsystemDegraded(const std::string& name, bool degraded,
                              const std::string& reason = std::string()) {
        lifecycleFsm_.setSubsystemDegraded(name, degraded, reason);
    }

    // Socket server accessor (for testing)
    SocketServer* getSocketServer() const { return socketServer_.get(); }

    // Document event notifications - forwarded to RepairService via ServiceManager
    void onDocumentAdded(const std::string& hash, const std::string& path);
    void onDocumentRemoved(const std::string& hash);

    // Path resolution helpers
    enum class PathType { Socket, PidFile, LogFile };
    static std::filesystem::path resolveSystemPath(PathType type);
    static bool canWriteToDirectory(const std::filesystem::path& dir);
    DaemonConfig config_;
    StateComponent state_;
    std::unique_ptr<LifecycleComponent> lifecycleManager_;
    std::shared_ptr<ServiceManager> serviceManager_;
    std::unique_ptr<DaemonLifecycleAdapter> lifecycleAdapter_;
    std::unique_ptr<RequestDispatcher> requestDispatcher_;
    // Accessed from multiple threads (runLoop + request handling/shutdown). Guard with mutex.
    mutable std::mutex metricsMutex_;
    // Protects mutable config fields updated after startup (currently tuning reload state).
    mutable std::mutex configMutex_;
    // Serializes parse, aggregate TuneAdvisor publication, config replacement, and status refresh.
    std::mutex tuningReloadMutex_;
    std::shared_ptr<DaemonMetrics> metrics_;
    // Integrated socket server (replaces external yams-socket-server)
    std::unique_ptr<SocketServer> socketServer_;
    // Dedicated I/O thread pool for IPC sockets
    std::unique_ptr<IOCoordinator> ioCoordinator_;
    std::unique_ptr<TuningManager> tuningManager_;

    // Lifecycle FSM (authoritative lifecycle state)
    DaemonLifecycleFsm lifecycleFsm_{};

    // Threading and state
    std::atomic<bool> running_{false};
    std::atomic<bool> stopRequested_{false};
    std::atomic<bool> reloadRequested_{false};
    std::atomic<bool> runLoopStarted_{false};
    // Main loop runs on the calling thread via runLoop().
    std::mutex stop_mutex_;
    std::condition_variable stop_cv_;
    bool stopCompleted_{true};

    std::promise<void> asyncInitStartedPromise_;
    std::shared_future<void> asyncInitStartedFuture_;
    std::atomic<bool> asyncInitBarrierSet_{false};

    std::thread initWaiterThread_;
    InitWaiterOwnership initWaiterOwnership_;
    std::atomic<bool> initHandled_{false};

    std::mutex shutdownThreadMutex_;
    std::thread shutdownThread_;
    std::atomic<bool> shutdownThreadActive_{false};

    struct RuntimeEnvironmentLease {
        std::uint64_t token{0};
    };

    int tuningProfileOverrideBeforeStart_{0};
    bool tuningProfileOverrideSnapshotActive_{false};
    std::map<std::string, RuntimeEnvironmentLease> runtimeEnvironmentLeases_;

    bool modelPreloadSkipped_{false};
    std::chrono::steady_clock::time_point repairBusySince_{};
    std::chrono::steady_clock::time_point repairReadySince_{};

    // Signal check hook for integration with main loop (avoids separate thread)
    std::function<bool()> signalCheckHook_;
    // Always present for identical library/test class layout. Empty in production;
    // invoked outside daemon/FSM locks at initialization lifecycle test seams.
    std::function<void()> beforeInitOutcomeObserverForTesting_;
    std::function<void()> afterShutdownAdmissionObserverForTesting_;
    std::function<void()> beforeInitWaiterPublicationObserverForTesting_;
    // Test-only additive denial: never permits work refused by the real governor.
    std::function<bool()> additionalInitWaiterAdmissionForTesting_;
    std::function<void()> beforeInitWaiterJoinObserverForTesting_;
    bool sampleInitWaiterAdmission() const;
    void runInitWaiterJob(bool withoutRunLoop);

    // External shutdown flag reference for CV predicate wake-up (yams-qe6r fix)
    // When set, the CV predicate in runLoop() also checks this flag, enabling
    // prompt response to SIGTERM even when blocked waiting on the CV.
    // Atomic pointer to avoid data race between setter and runLoop reader.
    std::atomic<std::atomic<bool>*> externalShutdownFlag_{nullptr};

    // On-demand plugin autoload bridge
    Result<size_t> autoloadPluginsNow();
    ServiceManager* getServiceManager() const { return serviceManager_.get(); }
    void reloadTuningConfig();

    void snapshotTuningProfileForRuntime();
    void restoreTuningProfileOverrideSnapshot() noexcept;
    void leaseRuntimeEnvironment(const char* name, const std::string& value);
    void restoreRuntimeEnvironment() noexcept;

    // Set a hook that will be called each iteration of runLoop() to check for signals
    // Returns true if shutdown was requested
    void setSignalCheckHook(std::function<bool()> hook) { signalCheckHook_ = std::move(hook); }

    // Set an external shutdown flag that the CV predicate will also check (yams-qe6r)
    // This enables the runLoop to respond promptly to SIGTERM even when blocked on CV
    void setExternalShutdownFlag(std::atomic<bool>* flag) {
        externalShutdownFlag_.store(flag, std::memory_order_release);
    }

    void spawnShutdownThread(std::function<void()> shutdownFn);

    void reapCompletedShutdownThread();

    // Stop the IPC layer (SocketServer + IOCoordinator) without freeing it; see
    // stopSocketServer(). Free it with releaseIpcLayer() after ServiceManager::shutdown(): the
    // request coroutines it destroys still own sockets and strands bound to the I/O context.
    void shutdownIpcLayer() noexcept;
    void releaseIpcLayer() noexcept;
};

} // namespace yams::daemon
