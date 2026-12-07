// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/HostPressure.h>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/steady_timer.hpp>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <vector>

namespace yams::app::services {
struct AppContext;
} // namespace yams::app::services

namespace yams::daemon {

struct DaemonStats;

/**
 * @brief Manages background task consumers (FTS5 indexing, orphan scanning, etc.).
 *
 * Extracts background task orchestration from ServiceManager into a focused component.
 * Owns coroutines that process InternalEventBus job queues and runs periodic maintenance.
 *
 * ## Architecture
 * - **Fts5Job Consumer**: Handles FTS5 full-text indexing and orphan cleanup operations.
 * - **OrphanScan Task**: Periodic scan for orphaned FTS5 index entries.
 * - **AutoRepair Task**: Tiered health checks + targeted repair runs.
 *
 * NOTE: EmbedJob is handled by EmbeddingService (on a strand for proper serialization).
 *
 * ## FSM Integration
 * - Reports subsystem health to `DaemonLifecycleFsm` via `setSubsystemDegraded()`.
 * - Tracks "background_tasks" subsystem status.
 *
 * ## Lifecycle
 * 1. Construct with dependencies via DI
 * 2. Call `start()` to launch all background coroutines
 * 3. Call `stop()` to gracefully shut down all tasks
 *
 * @note Must be constructed after ServiceManager's shared_ptr is available
 *       (required for shared_from_this() in coroutines).
 */
class BackgroundTaskManager {
public:
    /// Whether scheduled auto-repair may run now: no executing non-health request, an empty
    /// repair queue, and no repair in progress. Open connections do not count; agents keep them
    /// open while idle.
    static bool autoRepairMayRun(const DaemonStats& stats, bool repairInProgress) noexcept;

    /// Whether deferrable periodic maintenance (orphan scan, storage GC, graph prune,
    /// document retention, scheduled auto-repair) is admitted by ResourceGovernor.
    static bool
    periodicMaintenanceAdmitted(DeferrableWork kind = DeferrableWork::RepairScan) noexcept;

    /// Execute one bounded document-retention pass: checks `admitBatch` once for the initial
    /// batch (reusing that admission for batch 0 so a ResourceGovernor starvation-guard forced
    /// run is not consumed twice), selects up to `maxCandidatesPerTick` candidates once, and
    /// deletes them in yielded slices of `batchSize`, re-checking `admitBatch` only between
    /// subsequent batches and `stopFlag` before each deletion.
    static boost::asio::awaitable<std::size_t>
    runDocumentRetentionTick(const yams::app::services::AppContext& appCtx, std::size_t keepLatest,
                             const boost::asio::any_io_executor& executor,
                             const std::atomic<bool>& stopFlag,
                             std::function<bool()> admitBatch = {}, std::size_t batchSize = 8,
                             std::size_t maxCandidatesPerTick = 256);

    /**
     * @brief Dependency injection structure for BackgroundTaskManager.
     *
     * All dependencies are passed at construction to enable testability.
     */
    struct Dependencies {
        /// Shared pointer to ServiceManager for accessing services
        /// (required for shared_from_this() in coroutines)
        std::weak_ptr<class ServiceManager> serviceManager;

        /// Lifecycle FSM for degradation reporting
        DaemonLifecycleFsm& lifecycleFsm;

        /// Executor for spawning coroutines
        boost::asio::any_io_executor executor;
    };

    /**
     * @brief Constructs BackgroundTaskManager with required dependencies.
     *
     * @param deps Dependency injection structure
     * @throws std::invalid_argument if executor is invalid
     */
    explicit BackgroundTaskManager(Dependencies deps);

    /**
     * @brief Destructor - ensures all tasks are stopped.
     */
    ~BackgroundTaskManager();

    // Disable copy/move (manages active coroutines)
    BackgroundTaskManager(const BackgroundTaskManager&) = delete;
    BackgroundTaskManager& operator=(const BackgroundTaskManager&) = delete;
    BackgroundTaskManager(BackgroundTaskManager&&) = delete;
    BackgroundTaskManager& operator=(BackgroundTaskManager&&) = delete;

    /**
     * @brief Starts all background task consumers.
     *
     * Launches several coroutines:
     * - Fts5Job consumer (handles full-text indexing)
     * - OrphanScan task (periodic maintenance)
     * - Checkpoint task
     * - StorageGc task
     * - AutoRepair task
     *
     * @note Idempotent - safe to call multiple times (no-op if already running).
     * @throws std::runtime_error if ServiceManager weak_ptr has expired
     */
    void start();

    /**
     * @brief Stops all background tasks gracefully.
     *
     * Requests cancellation of all coroutines and waits for graceful shutdown.
     * @note Idempotent - safe to call multiple times.
     */
    void stop();

    /**
     * @brief Checks if background tasks are currently running.
     *
     * @return true if tasks are active, false otherwise
     */
    bool isRunning() const noexcept { return running_.load(std::memory_order_acquire); }

private:
    /**
     * @brief Launches the Fts5Job consumer coroutine.
     *
     * Subscribes to "fts5_jobs" channel on InternalEventBus and handles:
     * - ExtractAndIndex: Extract text from documents and index in FTS5
     * - RemoveOrphans: Clean up orphaned FTS5 index entries
     *
     * Polls queue at 200ms intervals; tracks detailed failure metrics.
     */
    void launchFts5JobConsumer();

    /**
     * @brief Launches the OrphanScan periodic task.
     *
     * Runs periodic scans (interval configured via TuneAdvisor) to detect
     * orphaned FTS5 index entries (entries for deleted documents).
     *
     * Detected orphans are batched and pushed to the fts5_jobs queue
     * as RemoveOrphans operations.
     *
     * Initial delay: 5 minutes; subsequent runs per TuneAdvisor config.
     */
    void launchOrphanScanTask();

    void launchCheckpointTask();

    /**
     * @brief Launches the Storage GC periodic task.
     *
     * Runs periodic garbage collection to remove unreferenced storage chunks
     * (blocks with ref_count=0 that are not referenced by any manifest).
     *
     * This is critical for reclaiming disk space after document deletions.
     *
     * Initial delay: 10 minutes; runs hourly thereafter.
     */
    void launchStorageGcTask();

    /**
     * @brief Launches the Graph prune periodic task.
     *
     * When enabled via config, prunes older version nodes to keep recent history.
     */
    void launchGraphPruneTask();

    /// Launches opt-in document version retention. Unlike graph pruning this
    /// removes superseded documents and their storage references.
    void launchDocumentRetentionTask();

    /**
     * @brief Launches the auto-repair periodic task.
     *
     * Runs tiered health checks and triggers RepairService operations based on
     * missing FTS5, embeddings, and graph integrity.
     */
    void launchAutoRepairTask();

    void registerTrackedCoroutine();
    void unregisterTrackedCoroutine();
    void registerTrackedTimer(const std::shared_ptr<boost::asio::steady_timer>& timer);
    void cancelTrackedTimers();
    void waitForTrackedCoroutines();
    void requestStopAndQuiesceTrackedCoroutines();

    Dependencies deps_;                ///< Dependency injection container
    std::atomic<bool> running_{false}; ///< Tracks whether tasks are active

    // Shared stop flag that coroutines can safely capture
    // (must outlive coroutines, so use shared_ptr)
    std::shared_ptr<std::atomic<bool>> stopRequested_;

    mutable std::mutex trackedCoroutineMutex_;
    std::condition_variable trackedCoroutineCv_;
    std::size_t trackedCoroutineCount_{0};
    std::vector<std::weak_ptr<boost::asio::steady_timer>> trackedTimers_;
};

} // namespace yams::daemon
