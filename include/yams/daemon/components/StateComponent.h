#pragma once

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <string>

namespace yams::daemon {

/**
 * @struct DaemonReadiness
 * @brief A passive component holding the readiness state of various daemon subsystems.
 */
struct DaemonReadiness {
    std::atomic<bool> ipcServerReady{false};
    std::atomic<bool> contentStoreReady{false};
    std::atomic<bool> databaseReady{false};
    // True only when startup consumed a matching clean-shutdown stamp and safely
    // bypassed the full SQLite quick_check scan.
    std::atomic<bool> databaseIntegrityFastPath{false};
    std::atomic<bool> metadataRepoReady{false};
    std::atomic<bool> searchEngineReady{false};
    std::atomic<bool> modelProviderReady{false};
    std::atomic<bool> vectorIndexReady{false};
    std::atomic<bool> pluginsReady{false};
    // Vector database guard/health fields
    std::atomic<bool> vectorDbInitAttempted{false};
    std::atomic<bool> vectorDbReady{false};
    std::atomic<uint32_t> vectorDbDim{0};

    // Progress tracking for long-running initializations (0-100)
    std::atomic<int> searchProgress{0};
    std::atomic<int> vectorIndexProgress{0};
    std::atomic<int> modelLoadProgress{0};

    // Track doc count at last search engine build for re-tuning decisions
    std::atomic<uint64_t> searchEngineDocCount{0};

    // Populated when the metadata DB failed integrity_check on startup and was
    // quarantined + recreated. Write-once during init; reads are guarded by
    // recoveryMutex_.
    mutable std::mutex recoveryMutex;
    std::string databaseRecoveredAt;
    std::string databaseRecoveredFrom;
    std::atomic<bool> databaseSalvaged{false};

    // Database init phase visibility. Lets `yams daemon status` show what the
    // daemon is doing during a slow open/migrate/recover instead of a generic
    // "Initializing". Values: "" (unset), "opening", "checking_integrity",
    // "recovering", "migrating", "ready". Updated under recoveryMutex along with
    // phase start time.
    std::string databasePhase;
    std::chrono::steady_clock::time_point databasePhaseSince;

    // Post-startup database maintenance visibility. This is intentionally
    // separate from databasePhase so async salvage/VACUUM work does not make an
    // already-available metadata repository look unavailable.
    // Values: "" (unset), "idle", "recovery_cleanup", "salvaging", "vacuuming".
    std::string maintenancePhase;
    std::chrono::steady_clock::time_point maintenancePhaseSince;

    // Set by the storage preflight when the data dir responded but was slow.
    // Surfaced as a banner in `yams daemon status`.
    std::string storageWarning;

    // Bootstrap-only readiness summary used before lifecycle-backed status is available.
    bool bootstrapReady() const {
        return ipcServerReady && contentStoreReady && databaseReady && metadataRepoReady &&
               searchEngineReady && modelProviderReady && vectorIndexReady && pluginsReady;
    }

    // Bootstrap-only display state used for early status files and fallback paths.
    std::string bootstrapStatus() const {
        if (bootstrapReady())
            return "Ready";
        if (ipcServerReady)
            return "Initializing";
        return "Starting";
    }
};

/**
 * @struct DaemonStats
 * @brief A passive component holding runtime statistics for the daemon.
 */
struct DaemonStats {
    std::chrono::steady_clock::time_point startTime;
    std::atomic<uint64_t> requestsProcessed{0};
    std::atomic<uint64_t> activeConnections{0};
    std::atomic<uint64_t> healthCheckConnections{0}; // Liveness/ping requests in progress
    std::atomic<uint64_t> activeNonHealthRequests{0};
    std::atomic<uint64_t> maxConnections{0};
    std::atomic<uint64_t> connectionSlotsFree{0};
    std::atomic<uint64_t> oldestConnectionAge{0};
    std::atomic<uint64_t> forcedCloseCount{0};
    std::atomic<uint64_t> ipcTasksPending{0};
    std::atomic<uint64_t> ipcTasksActive{0};
    // macOS AF_UNIX acceptor recovery counter
    std::atomic<uint64_t> ipcEinvalRebuilds{0};
    std::atomic<uint64_t> acceptCapacityDelays{0};

    // Background repair metrics (idle-only coordinator)
    std::atomic<uint64_t> repairIdleTicks{0};
    std::atomic<uint64_t> repairBusyTicks{0};
    std::atomic<uint64_t> repairBatchesAttempted{0};
    std::atomic<uint64_t> repairEmbeddingsGenerated{0};
    std::atomic<uint64_t> repairEmbeddingsSkipped{0};
    std::atomic<uint64_t> repairFailedOperations{0};
    std::atomic<uint64_t> repairQueueDepth{0};
    std::atomic<uint64_t> repairTotalBacklog{0};
    std::atomic<uint64_t> repairProcessed{0};
    // Path-tree nodes restored by the background path-tree repair pass (cumulative).
    std::atomic<uint64_t> repairPathTreeRepaired{0};
    std::atomic<uint64_t> repairCurrentOperationCode{0};
    std::atomic<uint64_t> repairCurrentOperationStartedMs{0};
    std::atomic<bool> repairRunning{false};
    std::atomic<bool> repairInProgress{false};

    // Database contention metrics (for adaptive concurrency scaling)
    std::atomic<uint64_t> dbLockErrors{0}; // Total "database is locked" errors

    // Unified request admission metrics
    std::atomic<uint64_t> listRequestsActive{0};
    std::atomic<uint64_t> listRequestsRejected{0};
    std::atomic<uint64_t> grepRequestsActive{0};
    std::atomic<uint64_t> grepRequestsRejected{0};
    std::atomic<uint64_t> searchRequestsRejected{0};
    // Live adaptive concurrency limits published by RequestDispatcher (0 = static/unset).
    std::atomic<uint32_t> searchAdaptiveLimit{0};
    std::atomic<uint32_t> listAdaptiveLimit{0};
    std::atomic<uint32_t> grepAdaptiveLimit{0};
    std::atomic<uint64_t> addRequestsDeferred{0};
    std::atomic<uint64_t> addRequestsRejected{0};
    std::atomic<uint64_t> addDispatchSamples{0};
    std::atomic<uint64_t> addDispatchTotalUs{0};
    std::atomic<uint64_t> addDispatchMaxUs{0};
    std::atomic<uint64_t> addFingerprintTotalUs{0};
    std::atomic<uint64_t> addFingerprintMaxUs{0};
    std::atomic<uint64_t> addEnqueueTotalUs{0};
    std::atomic<uint64_t> addEnqueueMaxUs{0};
};

/**
 * @struct StateComponent
 * @brief A container for all passive state components of the daemon.
 */
struct StateComponent {
    DaemonReadiness readiness;
    DaemonStats stats;
    // Initialization durations (ms since daemon start) per component once ready
    // Example keys: "ipc_server", "content_store", "database", "metadata_repo",
    //               "search_engine", "model_provider", "vector_index", "plugins"
    std::map<std::string, uint64_t> initDurationsMs;
};

} // namespace yams::daemon
