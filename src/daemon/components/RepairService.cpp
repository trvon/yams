#include "RepairServiceInternal.h"

#include <yams/api/content_store.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/db_integrity_stamp.h>
#include <yams/daemon/components/db_recovery.h>
#include <yams/daemon/components/db_salvage.h>
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/repair/repair_plan_builder.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/RepairServiceHost.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/thread_pool_naming.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/daemon/metric_keys.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/daemon/resource/plugin_content_extractor_adapter.h>
#include <yams/detection/file_type_detector.h>
#include <yams/extraction/content_extractor.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/storage/storage_engine.h>
#include <yams/vector/vector_database.h>

#include <spdlog/spdlog.h>
#include <yams/profiling.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>

namespace yams::daemon {

using detail::queueWithBackoff;
using detail::submitRepairStatusUpdate;

namespace {

uint64_t steadyNowMillis() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count());
}

uint64_t repairOperationCode(std::string_view operation) {
    return metrics::repairOperationCodeForName(operation);
}

// Check the shared vector compatibility policy used by search and initialization.
bool vectorsDisabledByEnv() {
    return !yams::config::resolve_vector_environment().enabled;
}

// Shared thread pool for RepairService background coroutines
struct RepairThreadPool {
    std::unique_ptr<boost::asio::thread_pool> pool_;
    std::once_flag init_flag_;

    static RepairThreadPool& instance() {
        static RepairThreadPool inst;
        return inst;
    }

    boost::asio::any_io_executor get_executor() {
        std::call_once(init_flag_, [this]() {
            uint32_t threads = TuneAdvisor::repairTokensIdle();
            if (threads < 1)
                threads = 1;
            threads = std::max(threads + 1, 2u);
            pool_ = std::make_unique<boost::asio::thread_pool>(threads);
            nameThreadPoolWorkers(*pool_, threads, "yams-repair-");
            spdlog::debug("[RepairThreadPool] Initialized with {} threads", threads);
        });
        return pool_->get_executor();
    }

private:
    RepairThreadPool() = default;
};

// Check if a document is extractable based on MIME type, extension, and plugins
bool canExtractDocument(
    const std::string& mimeType, const std::string& extension,
    const std::vector<std::shared_ptr<extraction::IContentExtractor>>& customExtractors,
    const std::shared_ptr<yams::api::IContentStore>& contentStore, const std::string& hash) {
    for (const auto& extractor : customExtractors) {
        if (extractor && extractor->supports(mimeType, extension))
            return true;
    }
    auto& detector = yams::detection::FileTypeDetector::instance();
    if (!mimeType.empty() && detector.isTextMimeType(mimeType))
        return true;
    if (mimeType.empty() || mimeType == "application/octet-stream" ||
        mimeType == "application/x-octet-stream") {
        if (!extension.empty()) {
            auto detectedMime =
                yams::detection::FileTypeDetector::getMimeTypeFromExtension(extension);
            if (!detectedMime.empty() && detector.isTextMimeType(detectedMime))
                return true;
        }
        if (contentStore) {
            auto bytesRes = contentStore->retrieveBytesPrefix(hash, 8192);
            if (bytesRes) {
                const auto& bytes = bytesRes.value();
                std::span<const std::byte> sample(bytes.data(), bytes.size());
                if (!yams::detection::isBinaryData(sample))
                    return true;
            }
        }
    }
    return false;
}

} // namespace

// ============================================================================
// Construction / Destruction / Lifecycle
// ============================================================================

RepairService::RepairService(ServiceManager* services, StateComponent* state,
                             std::function<size_t()> activeConnFn, Config cfg)
    : RepairService(makeRepairServiceContext(services), state, activeConnFn, cfg) {}

RepairService::RepairService(RepairServiceContext ctx, StateComponent* state,
                             std::function<size_t()> activeConnFn, Config cfg)
    : ctx_(ctx), state_(state), activeConnFn_(activeConnFn), cfg_(cfg),
      shutdownState_(std::make_shared<ShutdownState>()) {
    coordinator_ = ctx_.vectorIndexCoordinator;
    registerDefaultOperations();
}

RepairService::~RepairService() {
    stop();
}

std::shared_ptr<metadata::IMetadataRepository> RepairService::getMetadataRepoForRepair() const {
    YAMS_ZONE_SCOPED_N("RepairSvc::getMetadataRepoForRepair");
    if (!ctx_.getMetadataRepo)
        return nullptr;
    return std::static_pointer_cast<metadata::IMetadataRepository>(ctx_.getMetadataRepo());
}

void RepairService::start() {
    YAMS_ZONE_SCOPED_N("RepairSvc::start");
    if (!cfg_.enable || running_.exchange(true))
        return;
    if (state_) {
        state_->stats.repairRunning.store(true, std::memory_order_relaxed);
    }
    shutdownState_->finished.store(false, std::memory_order_relaxed);
    shutdownState_->running.store(true, std::memory_order_relaxed);
    shutdownState_->config = cfg_;
    shutdownState_->config.maintenanceTokens = tokens_.load(std::memory_order_relaxed);
    shutdownState_->config.maxBatch = maxBatch_.load(std::memory_order_relaxed);

    auto exec = RepairThreadPool::instance().get_executor();
    auto shutdownState = shutdownState_;
    auto* self = this;

    boost::asio::co_spawn(
        exec,
        [self, shutdownState]() -> boost::asio::awaitable<void> {
            spdlog::debug("RepairService coroutine starting");
            try {
                if (!shutdownState->running.load(std::memory_order_acquire))
                    co_return;
                co_await self->backgroundLoop(shutdownState.get());
            } catch (const std::exception& e) {
                spdlog::error("RepairService coroutine exception: {}", e.what());
            }
        },
        [shutdownState](const std::exception_ptr& eptr) {
            if (eptr) {
                try {
                    std::rethrow_exception(eptr);
                } catch (const std::exception& e) {
                    spdlog::error("RepairService completion handler exception: {}", e.what());
                }
            }
            {
                std::lock_guard<std::mutex> lock(shutdownState->mutex);
                shutdownState->finished.store(true, std::memory_order_release);
            }
            shutdownState->cv.notify_all();
        });

    spdlog::debug("RepairService started (enable={}, batch={})", cfg_.enable,
                  shutdownState_->config.maxBatch);
}

void RepairService::stop() {
    YAMS_ZONE_SCOPED_N("RepairSvc::stop");
    const bool wasRunning = running_.exchange(false);
    if (state_) {
        state_->stats.repairRunning.store(false, std::memory_order_relaxed);
        state_->stats.repairInProgress.store(false, std::memory_order_relaxed);
    }
    if (shutdownState_) {
        shutdownState_->running.store(false, std::memory_order_release);
    }
    queueCv_.notify_all();
    if (wasRunning && shutdownState_) {
        std::unique_lock<std::mutex> lk(shutdownState_->mutex);
        shutdownState_->cv.wait_for(lk, std::chrono::milliseconds(2000),
                                    [this] { return shutdownState_->finished.load(); });
    }
    {
        std::unique_lock<std::mutex> lk(activeScanMutex_);
        activeScanCv_.wait_for(lk, std::chrono::milliseconds(5000),
                               [this] { return activeScans_ == 0; });
    }
    {
        std::unique_lock<std::mutex> lk(activeRepairMutex_);
        activeRepairCv_.wait_for(lk, std::chrono::milliseconds(5000),
                                 [this] { return activeRepairExecutions_ == 0; });
    }
    {
        // A path-tree batch checks the stop flags before every document, so this wait is
        // short; it is bounded anyway.
        std::unique_lock<std::timed_mutex> lk(pathTreeRepairMutex_, std::defer_lock);
        if (!lk.try_lock_for(std::chrono::milliseconds(5000))) {
            spdlog::warn("RepairService: path-tree repair still running at shutdown");
        }
    }
    spdlog::debug("RepairService stopped");
}

// ============================================================================
// Background Loop (ported from RepairCoordinator::runAsync)
// ============================================================================

boost::asio::awaitable<void> RepairService::backgroundLoop(ShutdownState* shutdownState) {
    using namespace std::chrono_literals;
    auto ex = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer timer(ex);

    core::RepairFsm::Config fsmConfig;
    fsmConfig.enable_online_repair = true;
    fsmConfig.max_repair_concurrency = shutdownState->config.maintenanceTokens;
    fsmConfig.repair_backoff_ms = 250;
    fsmConfig.max_retries = static_cast<uint32_t>(shutdownState->config.maxRetries);

    // One FSM cycle per batch taken off the pending queue: Scan (the batch was collected), Detect
    // (detectMissingWork), Fix (dispatch embedding repair), Reindex (dispatch FTS5 indexing),
    // Complete, then back to Idle. Fix and Reindex are entered only when the batch has that
    // work; periodic maintenance and the startup scan coroutine are outside the cycle.
    core::RepairFsm fsm(fsmConfig);
    fsm.set_on_state_change([this](core::RepairFsm::State state) {
        spdlog::debug("RepairFsm state: {}", core::RepairFsm::to_string(state));
        if (repairStageObserver_)
            repairStageObserver_(state);
    });

    bool initialScanEnqueued = false;
    std::uint32_t deferTicks = 0;
    const std::uint32_t minDeferTicks = shutdownState->config.initialScanDeferTicks;

    const auto startNow = PeriodicMaintenanceScheduler::Clock::now();
    nextPathTreeRepair_ = startNow + cfg_.maintenanceDelay;

    PeriodicMaintenanceScheduler maintenance;
    maintenance.add({
        .name = "vector_cleanup",
        .usesScanSlot = false,
        .nextDue = startNow,
        .enabled = [this]() { return maintenanceAllowed(); },
        .run = [this]() -> PeriodicMaintenanceScheduler::RunOutcome {
            performVectorCleanup();
            return {std::nullopt, true}; // one-shot
        },
    });
    maintenance.add({
        .name = "legacy_snapshot_backfill",
        .usesScanSlot = true,
        .nextDue = startNow,
        .enabled =
            [this]() {
                return maintenanceAllowed() &&
                       ResourceGovernor::instance().getPressureLevel() <
                           ResourcePressureLevel::Warning &&
                       ResourceGovernor::instance().admitDeferrable(DeferrableWork::RepairScan);
            },
        .run = [this]() -> PeriodicMaintenanceScheduler::RunOutcome {
            if (backfillLegacySnapshotKeysBatch()) {
                return {std::nullopt, true}; // backfill complete
            }
            return {std::chrono::milliseconds{200}, true};
        },
    });
    maintenance.add({
        .name = "path_tree_repair",
        .usesScanSlot = true,
        .nextDue = startNow + cfg_.maintenanceDelay,
        .enabled =
            [this]() {
                return cfg_.pathTreeRepairInterval.count() > 0 &&
                       PeriodicMaintenanceScheduler::Clock::now() >= nextPathTreeRepair_;
            },
        .run = [this]() -> PeriodicMaintenanceScheduler::RunOutcome {
            const bool ran = runPathTreeRepairBatch().has_value();
            if (!ran) {
                return {std::chrono::milliseconds{0}, false};
            }
            const auto now = PeriodicMaintenanceScheduler::Clock::now();
            const auto delay = (nextPathTreeRepair_ > now)
                                   ? (nextPathTreeRepair_ - now)
                                   : PeriodicMaintenanceScheduler::Duration{0};
            return {delay, true};
        },
    });
    maintenance.add({
        .name = "recovery_artifacts",
        .usesScanSlot = false,
        .nextDue = startNow,
        .enabled = [this]() { return maintenanceAllowed(); },
        .run = [this, shutdownState]() -> PeriodicMaintenanceScheduler::RunOutcome {
            (void)runRecoveryArtifactMaintenance();
            return {shutdownState->config.recoveryArtifactSweepInterval, true};
        },
    });
    maintenance.add({
        .name = "vector_vacuum",
        .usesScanSlot = true,
        .nextDue = startNow + cfg_.maintenanceDelay,
        .enabled =
            [this]() {
                return cfg_.vectorVacuumInterval.count() > 0 &&
                       vectorVacuumAdmitted(collectVectorVacuumSignals());
            },
        .run = [this]() -> PeriodicMaintenanceScheduler::RunOutcome {
            const auto outcome = runVectorVacuumMaintenance();
            const bool yielded = outcome && (outcome->status == SqliteVacuumStatus::Busy ||
                                             outcome->status == SqliteVacuumStatus::Interrupted);
            return {yielded ? PeriodicMaintenanceScheduler::Duration(cfg_.maintenanceDelay)
                            : PeriodicMaintenanceScheduler::Duration(cfg_.vectorVacuumInterval),
                    true};
        },
    });
    maintenance.add({
        .name = "session_expiry",
        .usesScanSlot = false,
        .nextDue = startNow + cfg_.maintenanceDelay,
        .enabled = [this]() { return cfg_.sessionExpiry.count() > 0 && maintenanceAllowed(); },
        .run = [this]() -> PeriodicMaintenanceScheduler::RunOutcome {
            (void)runSessionExpiryMaintenance();
            return {std::chrono::hours{24}, true};
        },
    });

    while (running_.load(std::memory_order_relaxed) &&
           shutdownState_->running.load(std::memory_order_acquire)) {
        core::RepairFsm::SchedulingHints hints;
        hints.closing = !running_.load(std::memory_order_relaxed) ||
                        !shutdownState_->running.load(std::memory_order_acquire);
        hints.maintenance_allowed = maintenanceAllowed();
        fsm.set_scheduling_hints(hints);

        if (fsm.hints().closing)
            break;

        // Idle backoff: every tick waits one poll interval (longer while the daemon is idle).
        bool sleptIdleTick = false;
        { // scoped so snap/pollMs stay local to the backoff
            auto snap = TuningSnapshotRegistry::instance().get();
            uint32_t pollMs = snap ? snap->workerPollMs : TuneAdvisor::workerPollMs();
            if (snap && snap->daemonIdle) {
                pollMs = std::max<uint32_t>(TuneAdvisor::idleTickMs(), pollMs);
                sleptIdleTick = true;
            }
            timer.expires_after(std::chrono::milliseconds(std::max<uint32_t>(10, pollMs)));
            co_await timer.async_wait(boost::asio::use_awaitable);
        }

        // Run due periodic/one-shot maintenance tasks; at most one RepairScan-class task per tick.
        const bool repairScanWorkThisTick =
            maintenance.runDue(PeriodicMaintenanceScheduler::Clock::now());

        // Deferred initial scan
        bool queueEmpty = false;
        {
            std::lock_guard<std::mutex> lk(queueMutex_);
            queueEmpty = pendingDocuments_.empty();
        }
        // The startup scan runs once, and again each time the queue drains after a capped scan
        // (a full re-embed after an embedding-space migration can exceed maxPendingRepairs).
        // A retry sweep waits until the embedding consumer is idle, so it sees final outcomes
        // instead of re-queueing work still in flight.
        const bool embedIdle =
            (!ctx_.getEmbeddingQueuedJobs || ctx_.getEmbeddingQueuedJobs() == 0) &&
            (!ctx_.getEmbeddingInFlightJobs || ctx_.getEmbeddingInFlightJobs() == 0);
        // A job whose cleanup could not be scheduled leaves a Processing row with an unfinished
        // derivation. Recover it only while the consumer is idle, so no live job owns the row,
        // and only after the configured stall threshold has elapsed.
        if (queueEmpty && embedIdle && maintenanceAllowed()) {
            const auto now = std::chrono::steady_clock::now();
            if (now - lastStalledRecovery_ >= std::chrono::seconds{60}) {
                lastStalledRecovery_ = now;
                const auto cutoff = std::chrono::duration_cast<std::chrono::seconds>(
                                        (std::chrono::system_clock::now() - cfg_.stalledThreshold)
                                            .time_since_epoch())
                                        .count();
                recoverStalledProcessing(cutoff);
            }
        }
        if (queueEmpty && scanCursor_.shouldStart() && (embedIdle || !scanCursor_.retryDue())) {
            if (!initialScanEnqueued && deferTicks < minDeferTicks) {
                ++deferTicks;
            } else if (!repairScanWorkThisTick && maintenanceAllowed() &&
                       ResourceGovernor::instance().admitDeferrable(DeferrableWork::RepairScan)) {
                recoverOrphanedProcessingOnce();
                auto scanExec = RepairThreadPool::instance().get_executor();
                const std::int64_t startAfterId = scanCursor_.begin();
                {
                    std::lock_guard<std::mutex> slk(activeScanMutex_);
                    ++activeScans_;
                }
                boost::asio::co_spawn(
                    scanExec,
                    [this, startAfterId]() -> boost::asio::awaitable<void> {
                        struct ScanGuard {
                            RepairService* self;
                            ~ScanGuard() {
                                std::lock_guard<std::mutex> slk(self->activeScanMutex_);
                                if (self->activeScans_ > 0) {
                                    --self->activeScans_;
                                }
                                if (self->activeScans_ == 0) {
                                    self->activeScanCv_.notify_all();
                                }
                            }
                        } guard{this};
                        co_await spawnInitialScan(startAfterId);
                    },
                    boost::asio::detached);
                initialScanEnqueued = true;
            }
        }

        // Drain pending batch
        const std::size_t maxBatch = std::max<std::size_t>(1, shutdownState->config.maxBatch);
        std::vector<std::string> batch;
        {
            std::lock_guard<std::mutex> lk(queueMutex_);
            while (!pendingDocuments_.empty() && batch.size() < maxBatch) {
                auto hash = std::move(pendingDocuments_.front());
                pendingDocuments_.pop();
                pendingSet_.erase(hash);
                batch.push_back(std::move(hash));
            }
            if (state_)
                state_->stats.repairQueueDepth.store(
                    static_cast<uint64_t>(pendingDocuments_.size()));
        }
        if (batch.empty()) {
            if (state_)
                state_->stats.repairIdleTicks++;
            // On an idle daemon this iteration already slept a full idle tick above; a second
            // wait here only doubled the loop's wakeups. A busy daemon keeps both waits.
            if (!sleptIdleTick) {
                timer.expires_after(100ms);
                co_await timer.async_wait(boost::asio::use_awaitable);
            }
            continue;
        }

        // A cycle exists only for a batch actually taken off the queue, so it is decided from
        // the drained batch itself.
        fsm.start(); // Scan: this cycle's candidates were collected above

        if (!running_.load(std::memory_order_relaxed)) {
            fsm.reset(); // stopping: the cycle is abandoned
            continue;
        }

        if (state_)
            state_->stats.repairBusyTicks++;

        fsm.advance(core::RepairFsm::State::Detect);
        auto [missingEmbeddings, missingFts5] = detectMissingWork(batch);
        auto meta_repo = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;

        // Check ResourceGovernor before queuing repair work.
        // Under elevated pressure the ingestion pipeline is already competing for
        // embed/FTS5 channel capacity; repair should yield to avoid amplifying
        // the pressure that caused the governor to throttle in the first place.
        auto& governor = ResourceGovernor::instance();
        const auto pressureLevel = governor.getPressureLevel();
        if (pressureLevel >= ResourcePressureLevel::Critical) {
            // Re-enqueue the batch so it is not lost; back off and retry later.
            {
                std::lock_guard<std::mutex> lk(queueMutex_);
                for (auto& h : batch) {
                    if (pendingSet_.find(h) == pendingSet_.end()) {
                        pendingSet_.insert(h);
                        pendingDocuments_.push(std::move(h));
                    }
                }
                if (state_)
                    state_->stats.repairQueueDepth.store(
                        static_cast<uint64_t>(pendingDocuments_.size()));
            }
            spdlog::debug("RepairService: deferring batch ({} docs) under {} pressure",
                          batch.size(), pressureLevelName(pressureLevel));
            fsm.reset(); // cycle abandoned; the re-queued batch starts a new one
            timer.expires_after(std::chrono::milliseconds(500));
            co_await timer.async_wait(boost::asio::use_awaitable);
            continue;
        }

        // Under Warning pressure, reduce batch sizes so repair cooperates with
        // the ingestion pipeline instead of competing for channel capacity.
        std::size_t requeued = 0; // pushed back under Warning: not handled yet
        if (pressureLevel >= ResourcePressureLevel::Warning) {
            const size_t reducedCap = std::max<size_t>(1, missingEmbeddings.size() / 2);
            if (missingEmbeddings.size() > reducedCap) {
                requeued = missingEmbeddings.size() - reducedCap;
                // Put excess back into the pending queue for the next iteration.
                std::lock_guard<std::mutex> lk(queueMutex_);
                for (size_t i = reducedCap; i < missingEmbeddings.size(); ++i) {
                    if (pendingSet_.find(missingEmbeddings[i]) == pendingSet_.end()) {
                        pendingSet_.insert(missingEmbeddings[i]);
                        pendingDocuments_.push(missingEmbeddings[i]);
                    }
                }
                missingEmbeddings.resize(reducedCap);
                if (state_)
                    state_->stats.repairQueueDepth.store(
                        static_cast<uint64_t>(pendingDocuments_.size()));
            }
        }

        // Queue FTS5 jobs — also gated by governor admission control.
        // FTS5 indexing is less resource-intensive than embedding but still adds
        // I/O pressure; re-enqueue under Critical/Emergency rather than dropping work.
        bool allowFts5 = (pressureLevel < ResourcePressureLevel::Critical) &&
                         (maintenanceAllowed() ||
                          (shutdownState->config.allowDegraded && activeConnFn_ &&
                           activeConnFn_() <= shutdownState->config.maxActiveDuringDegraded));
        std::size_t requeuedFts5 = 0;
        if (!missingFts5.empty() && !allowFts5) {
            std::lock_guard<std::mutex> lk(queueMutex_);
            for (const auto& hash : missingFts5) {
                if (pendingSet_.insert(hash).second) {
                    pendingDocuments_.push(hash);
                    ++requeuedFts5;
                }
            }
            if (state_)
                state_->stats.repairQueueDepth.store(
                    static_cast<uint64_t>(pendingDocuments_.size()));
        }

        // Every document taken off the queue is handled from here on: dispatched, or found to
        // need nothing.
        noteRepairResolved(batch.size() - std::min(requeued + requeuedFts5, batch.size()));

        // Queue embedding repair jobs
        if (!missingEmbeddings.empty()) {
            fsm.advance(core::RepairFsm::State::Fix);
            if (state_)
                state_->stats.repairBatchesAttempted++;
            submitRepairStatusUpdate(ctx_, meta_repo, missingEmbeddings,
                                     yams::metadata::RepairStatus::Processing,
                                     "RepairService::queueEmbeddings/processing");

            InternalEventBus::EmbedJob job{missingEmbeddings,
                                           static_cast<uint32_t>(maxBatch),
                                           true,
                                           std::string{},
                                           std::vector<InternalEventBus::EmbedPreparedDoc>{},
                                           nullptr};
            job.updateSemanticGraph = false;
            job.fromRepair = true; // counted into repair_embeddings_generated as it commits
            auto embedQ =
                InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
                    "embed_jobs", TuneAdvisor::embedJobChannelCapacity());
            bool queued = co_await queueWithBackoff(embedQ, std::move(job), timer, running_,
                                                    "embed", missingEmbeddings.size(), 50, 1000);
            if (queued) {
                InternalEventBus::instance().incEmbedQueued();
            } else {
                submitRepairStatusUpdate(ctx_, meta_repo, missingEmbeddings,
                                         yams::metadata::RepairStatus::Pending,
                                         "RepairService::queueEmbeddings/rollback");
                InternalEventBus::instance().incEmbedDropped();
                fsm.fail();
            }
        }

        if (!missingFts5.empty() && allowFts5) {
            // Rejected when the embedding dispatch already failed the cycle; the FTS5 dispatch
            // is independent of it and still runs.
            fsm.advance(core::RepairFsm::State::Reindex);
            InternalEventBus::Fts5Job ftsJob{.hashes = missingFts5,
                                             .ids = {},
                                             .batchSize = static_cast<uint32_t>(maxBatch),
                                             .operation =
                                                 InternalEventBus::Fts5Operation::ExtractAndIndex};
            auto fts5Q =
                InternalEventBus::instance().get_or_create_channel<InternalEventBus::Fts5Job>(
                    "fts5_jobs", 512);
            bool queued = co_await queueWithBackoff(fts5Q, std::move(ftsJob), timer, running_,
                                                    "FTS5", missingFts5.size(), 100, 2000);
            if (queued) {
                InternalEventBus::instance().incFts5Queued();
            } else {
                InternalEventBus::instance().incFts5Dropped();
                fsm.fail();
            }
        }

        if (requeuedFts5 > 0 && missingEmbeddings.empty()) {
            fsm.reset();
            timer.expires_after(500ms);
            co_await timer.async_wait(boost::asio::use_awaitable);
            continue;
        }

        fsm.advance(core::RepairFsm::State::Complete); // rejected after a failed dispatch
        fsm.reset();

        timer.expires_after(100ms);
        co_await timer.async_wait(boost::asio::use_awaitable);
    }

    spdlog::debug("RepairService background loop stopped");
    co_return;
}

void RepairService::recoverOrphanedProcessingOnce() {
    if (orphansRecovered_.exchange(true))
        return;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta)
        return;
    // Only RepairService marks documents Processing, and this run has queued nothing yet, so any
    // Processing row belongs to a previous run that died with the work queued.
    metadata::DocumentQueryOptions opts;
    opts.repairStatuses = {metadata::RepairStatus::Processing};
    auto docs = meta->queryDocuments(opts);
    if (!docs || docs.value().empty())
        return;
    std::vector<std::string> hashes;
    hashes.reserve(docs.value().size());
    for (const auto& d : docs.value())
        hashes.push_back(d.sha256Hash);
    if (auto r = meta->batchUpdateDocumentRepairStatuses(hashes, metadata::RepairStatus::Pending);
        r) {
        spdlog::info("RepairService: reset {} documents a previous run left Processing",
                     hashes.size());
    } else {
        spdlog::warn("RepairService: could not reset Processing documents: {}", r.error().message);
    }
}

std::size_t RepairService::recoverStalledProcessing(std::int64_t cutoffEpoch) {
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        return 0;
    }
    // One transaction resolves completed derivations and requeues unfinished stale attempts,
    // conditionally at execution time so a concurrent fresh attempt is never overwritten.
    auto reset = meta->resetStalledEmbeddingRepairs(cutoffEpoch);
    if (!reset) {
        spdlog::warn("RepairService: could not reset stalled Processing documents: {}",
                     reset.error().message);
        return 0;
    }
    if (reset.value() > 0) {
        spdlog::info("RepairService: returned {} stalled Processing documents to Pending",
                     reset.value());
    }
    return reset.value();
}

boost::asio::awaitable<void> RepairService::spawnInitialScan(std::int64_t startAfterId) {
    // How this pass ended, reported to scanCursor_ on every exit path.
    enum class End { Aborted, Finished, Stopped };
    End end = End::Aborted;
    std::int64_t lastId = startAfterId; // last document id fully scanned
    size_t totalEnqueued = 0;
    struct Report {
        RepairScanCursor& cursor;
        const End& end;
        const std::int64_t& lastId;
        const size_t& enqueued;
        ~Report() {
            if (end == End::Finished)
                cursor.finished(enqueued > 0);
            else if (end == End::Stopped)
                cursor.stoppedAt(lastId, enqueued > 0);
            else
                cursor.aborted();
        }
    } report{scanCursor_, end, lastId, totalEnqueued};

    try {
        auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
        if (!meta) {
            // NOLINTNEXTLINE(clang-analyzer-deadcode.DeadStores): read by ~Report via reference
            end = End::Finished;
            co_return;
        }

        const bool vectorsDisabled = vectorsDisabledByEnv();
        const size_t batchSize = TuneAdvisor::repairStartupBatchSize();
        bool queueAtCapacity = false;

        // Preload all FTS5-indexed rowids once for O(1) lookups in the scan loop.
        std::unordered_set<int64_t> ftsRowIds;
        {
            auto ftsRes = meta->getFts5IndexedRowIdSet();
            if (ftsRes)
                ftsRowIds = std::move(ftsRes.value());
        }
        std::unordered_set<std::string> embeddedHashes;
        bool haveEmbeddedSnapshot = false;
        if (!vectorsDisabled) {
            auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
            if (vectorDb) {
                embeddedHashes = vectorDb->getEmbeddedDocumentHashes();
                haveEmbeddedSnapshot = true;
                // Vector rows of a document whose derivation is open describe superseded text:
                // it still needs embedding, as hasDocumentEmbeddingByHash() reports.
                if (auto open = meta->getOpenEmbeddingDerivationHashes(); open) {
                    for (const auto& hash : open.value()) {
                        embeddedHashes.erase(hash);
                    }
                } else {
                    haveEmbeddedSnapshot = false; // fall back to the per-document check
                    embeddedHashes.clear();
                }
            }
        }

        // The same extractors and content store the per-batch check uses, so the scan queues
        // exactly the documents that check would act on.
        const auto extractors = ctx_.getContentExtractors
                                    ? ctx_.getContentExtractors()
                                    : std::vector<std::shared_ptr<extraction::IContentExtractor>>{};
        const auto contentStore = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
        if (startAfterId == 0) {
            beginSweepExtractorCheck(extractors);
            // A sweep starts the progress count over once it queues its first batch. A retry
            // sweep that finds nothing keeps the last sweep's numbers rather than showing 0/0.
            std::lock_guard<std::mutex> ql(queueMutex_);
            progressResetPending_ = true;
        }
        const bool extractorsChanged = sweepExtractorsChanged_;

        while (running_.load(std::memory_order_relaxed) && !queueAtCapacity) {
            if (!maintenanceAllowed()) {
                end = End::Stopped; // resume here once maintenance is allowed again
                break;
            }
            // Keyset paging by id: deletes and inserts behind the cursor never shift it.
            metadata::DocumentQueryOptions opts;
            opts.limit = static_cast<int>(batchSize);
            opts.orderByIdAsc = true;
            if (lastId > 0)
                opts.idGreaterThan = lastId;
            auto batchDocs = meta->queryDocuments(opts);
            if (!batchDocs || batchDocs.value().empty()) {
                end = batchDocs ? End::Finished : End::Aborted;
                break;
            }

            // Decide per document before taking the queue lock: the extractability check can
            // read a blob prefix.
            std::vector<bool> needsWork(batchDocs.value().size(), false);
            for (std::size_t i = 0; i < batchDocs.value().size(); ++i) {
                const auto& d = batchDocs.value()[i];
                // Processing rows from a previous run were reset at startup; these are this
                // run's in-flight jobs.
                if (d.repairStatus == yams::metadata::RepairStatus::Processing) {
                    continue;
                }
                // Extraction ran and produced nothing (a binary blob), or never completed and an
                // embedding attempt already failed for it: there is no content to embed or
                // index, and queuing it again only fails the same way. One failure is
                // conclusive while there is no text (repair_attempts counts status writes, not
                // attempts, so it is not a usable budget here); once extraction produces content
                // the document is retried as usual. Terminal until the extractor set changes, or
                // an explicit repair asks for it.
                const bool embeddingFailedWithoutText =
                    d.repairStatus == yams::metadata::RepairStatus::Failed;
                if (!extractorsChanged && !d.contentExtracted &&
                    (d.extractionStatus == yams::metadata::ExtractionStatus::Failed ||
                     embeddingFailedWithoutText)) {
                    continue;
                }
                bool missingEmb = false;
                if (!vectorsDisabled) {
                    if (haveEmbeddedSnapshot) {
                        missingEmb = embeddedHashes.find(d.sha256Hash) == embeddedHashes.end();
                    } else {
                        auto hasEmbedRes = meta->hasDocumentEmbeddingByHash(d.sha256Hash);
                        missingEmb = !hasEmbedRes || !hasEmbedRes.value();
                    }
                }
                needsWork[i] = missingEmb || ftsRepairNeeded(
                                                 d, [&] { return ftsRowIds.count(d.id) != 0; },
                                                 [&] {
                                                     return canExtractDocument(
                                                         d.mimeType, d.fileExtension, extractors,
                                                         contentStore, d.sha256Hash);
                                                 });
            }

            size_t batchEnqueued = 0;
            bool interrupted = false;
            {
                std::lock_guard<std::mutex> ql(queueMutex_);
                for (std::size_t i = 0; i < batchDocs.value().size(); ++i) {
                    const auto& d = batchDocs.value()[i];
                    if (!running_.load(std::memory_order_relaxed)) {
                        interrupted = true;
                        break;
                    }
                    if (needsWork[i]) {
                        if (cfg_.maxPendingRepairs > 0 &&
                            pendingDocuments_.size() >= cfg_.maxPendingRepairs) {
                            queueAtCapacity = true;
                            end = End::Stopped; // resume at this document after the drain
                            break;
                        }
                        if (pendingSet_.find(d.sha256Hash) == pendingSet_.end()) {
                            pendingSet_.insert(d.sha256Hash);
                            pendingDocuments_.push(d.sha256Hash);
                            ++batchEnqueued;
                        }
                    }
                    lastId = d.id;
                }
                // Still under the queue lock: the drain loop cannot resolve these documents
                // before they are counted in the backlog.
                if (batchEnqueued > 0) {
                    if (progressResetPending_) {
                        progressResetPending_ = false;
                        processed_.store(0, std::memory_order_relaxed);
                        totalBacklog_.store(batchEnqueued, std::memory_order_relaxed);
                    } else {
                        totalBacklog_.fetch_add(batchEnqueued, std::memory_order_relaxed);
                    }
                    publishRepairProgress();
                }
            }

            totalEnqueued += batchEnqueued;
            if (queueAtCapacity || interrupted)
                break;
            co_await boost::asio::post(co_await boost::asio::this_coro::executor,
                                       boost::asio::use_awaitable);
            if (batchDocs.value().size() < batchSize) {
                end = End::Finished;
                break;
            }
        }

        if (end == End::Finished) {
            finishSweepExtractorCheck();
        }
        if (totalEnqueued > 0) {
            spdlog::debug("RepairService: initial scan queued {} documents", totalEnqueued);
        }
    } catch (const std::exception& e) {
        spdlog::warn("RepairService: initial scan exception: {}", e.what());
    }
    co_return;
}

bool RepairService::backfillLegacySnapshotKeysBatch() {
    constexpr std::size_t kSnapshotsPerBatch = 1000;
    auto repo = getMetadataRepoForRepair();
    if (!repo) {
        return false; // not ready yet; try again later
    }
    auto moved = repo->migrateLegacySnapshotKeys(kSnapshotsPerBatch);
    if (!moved) {
        if (moved.error().code == ErrorCode::NotImplemented) {
            return true;
        }
        spdlog::debug("RepairService: legacy snapshot backfill batch failed: {}",
                      moved.error().message);
        return false; // transient (busy); retry on a later tick
    }
    legacySnapshotKeysMoved_ += moved.value();
    if (moved.value() == 0) {
        if (legacySnapshotKeysMoved_ > 0) {
            spdlog::info("RepairService: legacy snapshot history backfill complete ({} snapshot "
                         "entries moved to document_snapshots)",
                         legacySnapshotKeysMoved_);
        }
        return true;
    }
    if ((legacySnapshotKeysMoved_ / kSnapshotsPerBatch) % 100 == 0) {
        spdlog::info("RepairService: legacy snapshot history backfill: {} entries moved so far",
                     legacySnapshotKeysMoved_);
    }
    return false;
}

RepairService::RecoveryArtifactMaintenanceStats RepairService::runRecoveryArtifactMaintenance() {
    YAMS_ZONE_SCOPED_N("RepairSvc::runRecoveryArtifactMaintenance");
    RecoveryArtifactMaintenanceStats stats;
    if (cfg_.dataDir.empty()) {
        return stats;
    }
    const auto dbPath = cfg_.dataDir / kMetadataDbFileName;

    auto corrupt = removeSalvagedCorruptDbs(
        dbPath, std::chrono::duration_cast<std::chrono::seconds>(cfg_.corruptDbRetention));
    stats.corruptDbsRemoved = corrupt.removed.size();
    stats.corruptDbsRetained = corrupt.retained.size();
    for (const auto& path : corrupt.removed) {
        spdlog::info("RepairService: removed salvaged corrupt DB {} (all documents confirmed in "
                     "the live DB, retention {}h elapsed)",
                     path.string(), cfg_.corruptDbRetention.count());
    }
    for (const auto& kept : corrupt.retained) {
        spdlog::debug("RepairService: keeping corrupt DB {}: {}", kept.path.string(), kept.reason);
    }
    for (auto& err : corrupt.errors) {
        spdlog::warn("RepairService: corrupt DB cleanup error: {}", err);
        stats.errors.push_back(std::move(err));
    }

    // Leftovers of a clean-shutdown stamp publish/consume interrupted by a crash. They never
    // affect trust decisions but would otherwise accumulate forever.
    auto stamps = sweepStaleDbIntegrityStampArtifacts(
        dbPath, std::chrono::duration_cast<std::chrono::seconds>(cfg_.stampArtifactMinAge));
    stats.stampArtifactsRemoved = stamps.removed.size();
    for (const auto& path : stamps.removed) {
        spdlog::info("RepairService: removed stale integrity-stamp artifact {}", path);
    }
    for (auto& err : stamps.errors) {
        spdlog::warn("RepairService: integrity-stamp artifact sweep error: {}", err);
        stats.errors.push_back(std::move(err));
    }
    return stats;
}

bool RepairService::vectorVacuumAdmitted(const VectorVacuumSignals& signals) noexcept {
    return !signals.shuttingDown && signals.maintenanceAllowed &&
           signals.pressure < ResourcePressureLevel::Warning && signals.embeddingQueued == 0 &&
           signals.embeddingInFlight == 0 && !signals.indexMutating && !signals.repairInProgress &&
           !signals.hostDeferred;
}

RepairService::VectorVacuumSignals RepairService::collectVectorVacuumSignals() const {
    VectorVacuumSignals signals;
    signals.shuttingDown =
        shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire);
    signals.maintenanceAllowed = maintenanceAllowed();
    signals.pressure = ResourceGovernor::instance().getPressureLevel();
    signals.embeddingQueued = ctx_.getEmbeddingQueuedJobs ? ctx_.getEmbeddingQueuedJobs() : 0;
    signals.embeddingInFlight = ctx_.getEmbeddingInFlightJobs ? ctx_.getEmbeddingInFlightJobs() : 0;
    if (coordinator_ != nullptr) {
        const auto telemetry = coordinator_->snapshot();
        signals.indexMutating = telemetry.rebuilding || telemetry.activeBulkScopes > 0;
    }
    signals.repairInProgress = isRepairInProgress();
    // Ask the host-pressure gate last, and only when nothing else blocks the VACUUM, so the
    // deferral clock measures time the VACUUM actually spent waiting on other processes.
    if (vectorVacuumAdmitted(signals)) {
        signals.hostDeferred =
            !ResourceGovernor::instance().admitDeferrable(DeferrableWork::RepairScan);
    }
    return signals;
}

std::optional<SqliteVacuumOutcome> RepairService::runVectorVacuumMaintenance() {
    YAMS_ZONE_SCOPED_N("RepairSvc::runVectorVacuumMaintenance");
    if (vectorsDisabledByEnv()) {
        return std::nullopt;
    }
    auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
    if (!vectorDb || !vectorDb->isInitialized()) {
        return std::nullopt;
    }
    const auto& vectorConfig = vectorDb->getConfig();
    if (vectorConfig.use_in_memory || vectorConfig.database_path.empty() ||
        vectorConfig.database_path == ":memory:") {
        return std::nullopt;
    }
    if (!vectorVacuumAdmitted(collectVectorVacuumSignals())) {
        return std::nullopt;
    }

    // Poll the admission signals while VACUUM runs (throttled; the progress handler fires
    // far more often than the signals change) and roll back as soon as work arrives.
    auto lastPoll = std::chrono::steady_clock::now();
    const auto shouldAbort = [this, &lastPoll]() {
        const auto now = std::chrono::steady_clock::now();
        if (now - lastPoll < std::chrono::milliseconds(200)) {
            return false;
        }
        lastPoll = now;
        return !vectorVacuumAdmitted(collectVectorVacuumSignals());
    };

    const std::filesystem::path dbPath(vectorConfig.database_path);
    auto outcome = vacuumSqliteFileIfUseful(dbPath, vectorVacuumPolicy_, shouldAbort);
    constexpr std::uint64_t kMiB = 1024ULL * 1024ULL;
    switch (outcome.status) {
        case SqliteVacuumStatus::Vacuumed:
            spdlog::info("RepairService: vectors.db VACUUM complete: {} MB -> {} MB",
                         outcome.bytesBefore / kMiB, outcome.bytesAfter / kMiB);
            break;
        case SqliteVacuumStatus::InsufficientSpace:
            spdlog::info("RepairService: vectors.db has {} MB reclaimable but not enough free "
                         "disk to VACUUM ({})",
                         outcome.reclaimableBytes / kMiB, outcome.detail);
            break;
        case SqliteVacuumStatus::Interrupted:
            spdlog::info("RepairService: vectors.db VACUUM yielded to new work; will retry");
            break;
        case SqliteVacuumStatus::Busy:
        case SqliteVacuumStatus::OpenFailed:
            spdlog::debug("RepairService: vectors.db VACUUM skipped ({}): {}",
                          sqliteVacuumStatusName(outcome.status), outcome.detail);
            break;
        case SqliteVacuumStatus::NotNeeded:
            spdlog::debug("RepairService: vectors.db VACUUM not useful: {} MB, {} MB reclaimable",
                          outcome.bytesBefore / kMiB, outcome.reclaimableBytes / kMiB);
            break;
    }
    return outcome;
}

std::optional<app::services::SessionExpiryResult> RepairService::runSessionExpiryMaintenance() {
    YAMS_ZONE_SCOPED_N("RepairSvc::runSessionExpiryMaintenance");
    if (cfg_.sessionExpiry.count() <= 0 || !maintenanceAllowed()) {
        return std::nullopt;
    }
    const auto sessionsDir =
        cfg_.sessionsDir.empty() ? app::services::sessionsDirectory() : cfg_.sessionsDir;
    app::services::SessionExpiryOptions options;
    options.maxIdle = cfg_.sessionExpiry;
    // A session that still tags documents keeps them reachable through `session merge` or
    // `discard`; without the repository, ownership is unknown and nothing expires.
    options.hasSessionDocuments = [repo = getMetadataRepoForRepair()](const std::string& name) {
        if (!repo) {
            return true;
        }
        auto count = repo->countDocumentsBySessionId(name);
        return !count || count.value() > 0;
    };
    try {
        auto result = app::services::expireIdleSessions(sessionsDir, options);
        if (!result.expired.empty()) {
            spdlog::info("RepairService: removed {} session(s) unused for {} days from {} ({} "
                         "kept)",
                         result.expired.size(), cfg_.sessionExpiry.count(), sessionsDir.string(),
                         result.kept);
        }
        return result;
    } catch (const std::exception& e) {
        spdlog::debug("RepairService: session expiry skipped: {}", e.what());
        return app::services::SessionExpiryResult{};
    }
}

bool RepairService::pathTreeRepairAdmitted(const PathTreeRepairSignals& signals) noexcept {
    return !signals.shuttingDown && signals.maintenanceAllowed &&
           signals.pressure < ResourcePressureLevel::Warning && !signals.repairInProgress &&
           !signals.startupScanInFlight && !signals.hostDeferred;
}

RepairService::PathTreeRepairSignals RepairService::collectPathTreeRepairSignals() const {
    PathTreeRepairSignals signals;
    signals.shuttingDown =
        shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire);
    signals.maintenanceAllowed = maintenanceAllowed();
    signals.pressure = ResourceGovernor::instance().getPressureLevel();
    signals.repairInProgress = isRepairInProgress();
    signals.startupScanInFlight = scanCursor_.inFlight();
    // Ask the host-pressure gate last, and only when nothing else blocks the batch, so the
    // deferral clock measures time spent waiting on other processes.
    if (pathTreeRepairAdmitted(signals)) {
        signals.hostDeferred =
            !ResourceGovernor::instance().admitDeferrable(DeferrableWork::RepairScan);
    }
    return signals;
}

bool RepairService::claimRepairGateForMaintenance() noexcept {
    return repairGate_.transition(RepairGateState::Idle, RepairGateState::Maintenance);
}

void RepairService::releaseRepairGateForMaintenance() noexcept {
    (void)repairGate_.transition(RepairGateState::Maintenance, RepairGateState::Idle);
}

std::string RepairService::repairBusyMessage() const {
    if (repairGate_.load(std::memory_order_acquire) == RepairGateState::Maintenance) {
        return "Background repair maintenance (path-tree repair) is running. Retry in a few "
               "seconds.";
    }
    return "Repair is already in progress. Please wait for the current run to finish.";
}

std::optional<metadata::PathTreeRepairStats> RepairService::runPathTreeRepairBatch() {
    YAMS_ZONE_SCOPED_N("RepairSvc::runPathTreeRepairBatch");
    using namespace std::chrono_literals;
    // A refused admission backs off instead of asking the governor again every tick.
    const auto refusedBackoff = std::max<std::chrono::steady_clock::duration>(
        1s, std::chrono::duration_cast<std::chrono::seconds>(cfg_.maintenanceDelay) / 30);
    if (!pathTreeRepairAdmitted(collectPathTreeRepairSignals())) {
        nextPathTreeRepair_ = std::chrono::steady_clock::now() + refusedBackoff;
        return std::nullopt;
    }
    // Reserve the on-demand repair gate for the batch, so no `yams repair` starts while it
    // writes; such a request is rejected with a retry hint (the batch is one bounded window).
    if (!claimRepairGateForMaintenance()) {
        nextPathTreeRepair_ = std::chrono::steady_clock::now() + refusedBackoff;
        return std::nullopt;
    }
    struct GateRelease {
        RepairService* self;
        ~GateRelease() { self->releaseRepairGateForMaintenance(); }
    } gateRelease{this};
    std::unique_lock<std::timed_mutex> exclusive(pathTreeRepairMutex_, std::try_to_lock);
    if (!exclusive.owns_lock()) {
        nextPathTreeRepair_ = std::chrono::steady_clock::now() + refusedBackoff;
        return std::nullopt;
    }
    auto repo = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!repo) {
        nextPathTreeRepair_ = std::chrono::steady_clock::now() + refusedBackoff;
        return std::nullopt;
    }

    metadata::PathTreeRepairOptions options;
    options.batchSize = std::max<std::size_t>(1, cfg_.pathTreeRepairBatch);
    options.startAfterId = pathTreeRepairCursor_;
    options.maxBatches = 1; // yield to the loop between batches
    // Stop mid-window on shutdown; what is done commits and the cursor resumes after it.
    // stop() clears shutdownState_->running; running_ only says the loop was started, so it is not
    // a stop signal (it is false whenever the batch runs outside the loop).
    options.shouldAbort = [this] {
        return shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire);
    };
    const auto step = metadata::repairMissingPathTree(*repo, options);
    const auto now = std::chrono::steady_clock::now();
    if (step.error) {
        // Keep the cursor; a busy or failing DB is retried after the maintenance delay.
        spdlog::debug("RepairService: path-tree repair batch after document {} failed: {}",
                      pathTreeRepairCursor_, step.error->message);
        nextPathTreeRepair_ = now + cfg_.maintenanceDelay;
        return std::nullopt;
    }

    pathTreeRepairCursor_ = step.lastDocumentId;
    pathTreeRepairPass_.documentsScanned += step.documentsScanned;
    pathTreeRepairPass_.documentsMissing += step.documentsMissing;
    pathTreeRepairPass_.nodesCreated += step.nodesCreated;
    pathTreeRepairPass_.errors += step.errors;
    pathTreeRepairPass_.batches += step.batches;
    pathTreeRepairPass_.lastDocumentId = step.lastDocumentId;
    pathTreeRepairPass_.finished = step.finished;
    if (state_ && step.nodesCreated > 0) {
        state_->stats.repairPathTreeRepaired.fetch_add(step.nodesCreated,
                                                       std::memory_order_relaxed);
    }

    auto pass = pathTreeRepairPass_;
    if (!step.finished) {
        nextPathTreeRepair_ = now + 200ms;
        return pass;
    }

    if (pass.documentsMissing > 0) {
        spdlog::info("RepairService: path-tree repair pass complete: {} documents scanned, {} "
                     "missing, {} restored, {} failed",
                     pass.documentsScanned, pass.documentsMissing, pass.nodesCreated, pass.errors);
    } else {
        spdlog::debug("RepairService: path-tree repair pass complete: {} documents scanned, "
                      "none missing",
                      pass.documentsScanned);
    }
    pathTreeRepairCursor_ = 0;
    pathTreeRepairPass_ = {};
    // The resolver caps the interval at a year; clamp again so a directly built Config cannot
    // overflow steady_clock.
    nextPathTreeRepair_ = now + std::min(cfg_.pathTreeRepairInterval, kMaxPathTreeRepairInterval);
    return pass;
}

void RepairService::performVectorCleanup() {
    YAMS_ZONE_SCOPED_N("RepairSvc::performVectorCleanup");
    if (vectorsDisabledByEnv())
        return;
    try {
        auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
        if (vectorDb) {
            auto cleanup = vectorDb->cleanupOrphanRows();
            if (cleanup)
                spdlog::debug("RepairService: vector orphan cleanup done");
            else
                spdlog::warn("RepairService: vector cleanup failed: {}", cleanup.error().message);
        }
    } catch (const std::exception& e) {
        spdlog::warn("RepairService: vector cleanup exception: {}", e.what());
    }
}

RepairService::MissingWorkFlags RepairService::analyzeMissingWorkForHash(
    const std::string& hash, bool checkEmbeddings,
    const std::shared_ptr<api::IContentStore>& contentStore,
    const std::shared_ptr<metadata::MetadataRepository>& metaRepo,
    const std::vector<std::shared_ptr<extraction::IContentExtractor>>& customExtractors) const {
    MissingWorkFlags flags;
    if (!metaRepo) {
        return flags;
    }

    auto docRes = metaRepo->getDocumentByHash(hash);
    if (!(docRes && docRes.value().has_value())) {
        return flags;
    }

    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    const auto& d = docRes.value().value();
    if (d.repairStatus == yams::metadata::RepairStatus::Processing) {
        return flags;
    }

    if (checkEmbeddings) {
        auto hasEmbedRes = metaRepo->hasDocumentEmbeddingByHash(hash);
        flags.missingEmbedding = !hasEmbedRes || !hasEmbedRes.value();
    }

    flags.missingFts5 = ftsRepairNeeded(
        d,
        [&] {
            auto ftsRes = metaRepo->hasFtsEntry(d.id);
            return !(ftsRes && !ftsRes.value());
        },
        [&] {
            return canExtractDocument(d.mimeType, d.fileExtension, customExtractors, contentStore,
                                      hash);
        });
    return flags;
}

bool RepairService::ftsRepairNeeded(const metadata::DocumentInfo& d,
                                    const std::function<bool()>& ftsIndexed,
                                    const std::function<bool()>& canExtract) {
    if (d.extractionStatus == yams::metadata::ExtractionStatus::Skipped) {
        return false;
    }
    if (d.contentExtracted && d.extractionStatus == yams::metadata::ExtractionStatus::Success) {
        return !ftsIndexed();
    }
    return canExtract();
}

std::string RepairService::extractorFingerprint(
    const std::vector<std::shared_ptr<extraction::IContentExtractor>>& extractors) {
    std::vector<std::string> names;
    names.reserve(extractors.size());
    for (const auto& extractor : extractors) {
        if (!extractor) {
            continue;
        }
        if (const auto* plugin =
                dynamic_cast<const PluginContentExtractorAdapter*>(extractor.get());
            plugin && !plugin->name().empty()) {
            names.push_back("plugin:" + plugin->name());
        } else {
            const auto& self = *extractor;
            names.emplace_back(typeid(self).name());
        }
    }
    std::sort(names.begin(), names.end());
    std::string out = "policy:" + std::string(kExtractionPolicyVersion) + "\n";
    for (const auto& name : names) {
        out += name;
        out += '\n';
    }
    return out;
}

void RepairService::beginSweepExtractorCheck(
    const std::vector<std::shared_ptr<extraction::IContentExtractor>>& extractors) {
    sweepExtractorFingerprint_ = extractorFingerprint(extractors);
    sweepExtractorsChanged_ = false;
    if (cfg_.dataDir.empty()) {
        return;
    }
    const auto path = cfg_.dataDir / "repair-extractor-set";
    std::error_code ec;
    if (!std::filesystem::exists(path, ec)) {
        // No record yet (first run with this file, or a data dir from before it existed):
        // terminal documents get one retry, since the rules they failed under are unknown. The
        // set is recorded only when this sweep finishes, so an interrupted sweep retries again.
        sweepExtractorsChanged_ = true;
        return;
    }
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return; // unreadable: treat as unchanged rather than retry every sweep
    }
    const std::string stored((std::istreambuf_iterator<char>(in)),
                             std::istreambuf_iterator<char>());
    sweepExtractorsChanged_ = stored != sweepExtractorFingerprint_;
}

void RepairService::finishSweepExtractorCheck() {
    if (cfg_.dataDir.empty()) {
        return;
    }
    const auto path = cfg_.dataDir / "repair-extractor-set";
    const auto temp = cfg_.dataDir / "repair-extractor-set.tmp";
    {
        std::ofstream out(temp, std::ios::binary | std::ios::trunc);
        if (!out) {
            return;
        }
        out << sweepExtractorFingerprint_;
        if (!out) {
            return;
        }
    }
    std::error_code ec;
    std::filesystem::rename(temp, path, ec);
#if defined(_WIN32)
    if (ec) {
        // Windows rename does not replace an existing file.
        std::error_code removeEc;
        std::filesystem::remove(path, removeEc);
        ec.clear();
        std::filesystem::rename(temp, path, ec);
    }
#endif
    if (ec) {
        spdlog::debug("RepairService: cannot record extractor set: {}", ec.message());
    }
}

RepairService::MissingWorkResult
RepairService::detectMissingWork(const std::vector<std::string>& batch) {
    MissingWorkResult result;
    auto content = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto meta_repo = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!(content && meta_repo))
        return result;

    const bool checkEmbeddings = !vectorsDisabledByEnv();
    auto customExtractors = ctx_.getContentExtractors
                                ? ctx_.getContentExtractors()
                                : std::vector<std::shared_ptr<extraction::IContentExtractor>>{};

    std::vector<MissingWorkFlags> flags(batch.size());
    std::vector<std::exception_ptr> errors(batch.size());

    for (std::size_t i = 0; i < batch.size(); ++i) {
        try {
            flags[i] = analyzeMissingWorkForHash(batch[i], checkEmbeddings, content, meta_repo,
                                                 customExtractors);
        } catch (...) {
            errors[i] = std::current_exception();
        }
    }

    for (std::size_t i = 0; i < batch.size(); ++i) {
        if (errors[i]) {
            try {
                std::rethrow_exception(errors[i]);
            } catch (const std::exception& e) {
                spdlog::warn("RepairService: detectMissingWork failed for {}: {}", batch[i],
                             e.what());
            } catch (...) {
                spdlog::warn("RepairService: detectMissingWork failed for {}", batch[i]);
            }
            continue;
        }
        if (flags[i].missingEmbedding) {
            result.missingEmbeddings.push_back(batch[i]);
        }
        if (flags[i].missingFts5) {
            result.missingFts5.push_back(batch[i]);
        }
    }

    if (!result.missingEmbeddings.empty()) {
        auto provider = ctx_.getModelProvider ? ctx_.getModelProvider() : nullptr;
        auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
        if (provider && provider->isAvailable()) {
            size_t modelDim = 0;
            if (ctx_.resolvePreferredModel) {
                const auto preferredModel = ctx_.resolvePreferredModel();
                if (!preferredModel.empty())
                    modelDim = provider->getEmbeddingDim(preferredModel);
            }
            if (modelDim == 0)
                modelDim = provider->getEmbeddingDim("");

            size_t storedDim = 0;
            if (vectorDb)
                storedDim = vectorDb->getConfig().embedding_dim;

            if (modelDim > 0 && storedDim > 0 && modelDim != storedDim) {
                static std::atomic<bool> dimMismatchLogged{false};
                if (!dimMismatchLogged.exchange(true)) {
                    spdlog::warn("RepairService: dim mismatch (model={} db={}); "
                                 "skipping automatic vector-table rebuild. Run an explicit "
                                 "foreground vector/embedding repair after choosing the target "
                                 "dimension.",
                                 modelDim, storedDim);
                }
                result.missingEmbeddings.clear();
            }
        }
    }

    return result;
}

void RepairService::noteRepairResolved(std::uint64_t documents) {
    if (documents == 0)
        return;
    // Documents also arrive from ingest and explicit requests, which the scan backlog does not
    // count. Saturate the counter itself at the backlog, so such documents never pre-fill
    // progress for scan documents queued later.
    auto done = processed_.load(std::memory_order_relaxed);
    for (;;) {
        const auto backlog = totalBacklog_.load(std::memory_order_relaxed);
        const auto next = std::min(done + documents, std::max(done, backlog));
        if (processed_.compare_exchange_weak(done, next, std::memory_order_relaxed)) {
            break;
        }
    }
    publishRepairProgress();
}

void RepairService::publishRepairProgress() {
    if (!state_)
        return;
    const auto backlog = totalBacklog_.load(std::memory_order_relaxed);
    state_->stats.repairTotalBacklog.store(backlog, std::memory_order_relaxed);
    state_->stats.repairProcessed.store(
        std::min(processed_.load(std::memory_order_relaxed), backlog), std::memory_order_relaxed);
}

void RepairService::beginRepairOperation(std::string_view operation) {
    YAMS_ZONE_SCOPED_N("RepairSvc::beginRepairOperation");
    if (!state_)
        return;
    state_->stats.repairCurrentOperationCode.store(repairOperationCode(operation),
                                                   std::memory_order_relaxed);
    state_->stats.repairCurrentOperationStartedMs.store(steadyNowMillis(),
                                                        std::memory_order_relaxed);
}

void RepairService::endRepairOperation() {
    YAMS_ZONE_SCOPED_N("RepairSvc::endRepairOperation");
    if (!state_)
        return;
    state_->stats.repairCurrentOperationCode.store(0, std::memory_order_relaxed);
    state_->stats.repairCurrentOperationStartedMs.store(0, std::memory_order_relaxed);
}

// ============================================================================
// Scheduling, Host Lifecycle, and Repair Plan Builder
// ============================================================================

bool RepairService::maintenanceAllowed() const {
    YAMS_ZONE_SCOPED_N("RepairSched::maintenanceAllowed");
    return activeConnFn_ && activeConnFn_() == 0;
}

std::shared_ptr<GraphComponent> RepairService::getGraphComponentForScheduling() const {
    YAMS_ZONE_SCOPED_N("RepairSched::getGraphComponentForScheduling");
    return ctx_.getGraphComponent ? ctx_.getGraphComponent() : nullptr;
}

std::shared_ptr<metadata::KnowledgeGraphStore> RepairService::getKgStoreForScheduling() const {
    YAMS_ZONE_SCOPED_N("RepairSched::getKgStoreForScheduling");
    return ctx_.getKgStore ? ctx_.getKgStore() : nullptr;
}

void RepairService::onDocumentAdded(const DocumentAddedEvent& event) {
    YAMS_ZONE_SCOPED_N("RepairSched::onDocumentAdded");
    if (!cfg_.enable || !running_) {
        return;
    }
    if (ctx_.getPostIngestQueue) {
        auto piq = ctx_.getPostIngestQueue();
        if (piq && piq->started()) {
            spdlog::debug("RepairService: skipping DocumentAdded {} -- handled by PostIngestQueue",
                          event.hash);
            return;
        }
    }
    enqueueEmbeddingRepair(std::vector<std::string>{event.hash});
}

void RepairService::onDocumentRemoved(const DocumentRemovedEvent& event) {
    YAMS_ZONE_SCOPED_N("RepairSched::onDocumentRemoved");
    if (!cfg_.enable || !running_) {
        return;
    }
    spdlog::debug("RepairService: document {} removed", event.hash);
}

void RepairService::enqueueEmbeddingRepair(const std::vector<std::string>& hashes) {
    YAMS_ZONE_SCOPED_N("RepairSched::enqueueEmbeddingRepair");
    if (!cfg_.enable || !running_ || hashes.empty()) {
        return;
    }
    size_t enqueuedCount = 0;
    size_t droppedAtCap = 0;
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        for (const auto& hash : hashes) {
            if (pendingSet_.find(hash) != pendingSet_.end()) {
                continue;
            }
            if (cfg_.maxPendingRepairs > 0 && pendingDocuments_.size() >= cfg_.maxPendingRepairs) {
                ++droppedAtCap;
                continue;
            }
            pendingSet_.insert(hash);
            pendingDocuments_.push(hash);
            ++enqueuedCount;
        }
        if (state_) {
            state_->stats.repairQueueDepth.store(static_cast<uint64_t>(pendingDocuments_.size()));
        }
    }
    if (enqueuedCount > 0) {
        queueCv_.notify_one();
        spdlog::debug("RepairService: queued {} docs for embedding repair", enqueuedCount);
    }
    if (droppedAtCap > 0) {
        spdlog::warn("RepairService: dropped {} embedding-repair hashes -- pending queue at cap {}",
                     droppedAtCap, cfg_.maxPendingRepairs);
    }
}

RepairServiceHost::RepairServiceHost() = default;

RepairServiceHost::~RepairServiceHost() {
    stop();
}

void RepairServiceHost::start(Config cfg, StateComponent* state,
                              std::function<std::size_t()> activeConn, RepairServiceContext ctx) {
    std::lock_guard<std::mutex> lk(mutex_);
    if (service_.load(std::memory_order_acquire)) {
        spdlog::debug("[RepairServiceHost] already started");
        return;
    }
    RepairService::Config rcfg;
    rcfg.enable = cfg.enable;
    rcfg.dataDir = std::move(cfg.dataDir);
    if (cfg.maxBatch > 0) {
        rcfg.maxBatch = cfg.maxBatch;
    }
    rcfg.autoRebuildOnDimMismatch = cfg.autoRebuildOnDimMismatch;
    rcfg.maxPendingRepairs = cfg.maxPendingRepairs;
    rcfg.vectorVacuumInterval = cfg.vectorVacuumInterval;
    rcfg.sessionExpiry = cfg.sessionExpiry;
    rcfg.pathTreeRepairInterval = cfg.pathTreeRepairInterval;
    rcfg.pathTreeRepairBatch = cfg.pathTreeRepairBatch;
    auto rs = std::make_shared<RepairService>(std::move(ctx), state, std::move(activeConn), rcfg);
    service_.store(rs, std::memory_order_release);
    rs->start();
    spdlog::info("[RepairServiceHost] RepairService started");
}

void RepairServiceHost::stop() {
    std::shared_ptr<RepairService> rs;
    {
        std::lock_guard<std::mutex> lk(mutex_);
        rs = service_.load(std::memory_order_acquire);
        if (!rs) {
            return;
        }
        service_.store({}, std::memory_order_release);
    }
    rs->stop();
    spdlog::info("[RepairServiceHost] RepairService stopped");
}

namespace repair {

RepairRequest RepairPlanBuilder::buildFast(const RepairHealthSnapshot& health) {
    YAMS_ZONE_SCOPED_N("RepairPlan::buildFast");
    RepairRequest req;
    req.repairGraph = (!health.graphIntegrityOk || health.graphDocNodeGap > 0);
    return req;
}

RepairRequest RepairPlanBuilder::buildWarm(const RepairHealthSnapshot& health, int32_t maxRetries) {
    YAMS_ZONE_SCOPED_N("RepairPlan::buildWarm");
    RepairRequest req;
    (void)health.missingFts5;
    (void)health.missingEmbeddings;
    req.repairGraph = (!health.graphIntegrityOk || health.graphDocNodeGap > 0);
    req.repairTopology = health.semanticNeighborEdgeGap > 0;
    req.repairStuckDocs = true;
    if (maxRetries > 0) {
        req.maxRetries = maxRetries;
    }
    return req;
}

RepairRequest RepairPlanBuilder::buildCold() {
    YAMS_ZONE_SCOPED_N("RepairPlan::buildCold");
    RepairRequest req;
    req.repairOrphans = true;
    req.repairMime = true;
    req.repairDownloads = true;
    req.repairPathTree = true;
    req.repairChunks = true;
    req.repairBlockRefs = true;
    req.optimizeDb = true;
    return req;
}

bool RepairPlanBuilder::hasWork(const RepairRequest& request) {
    YAMS_ZONE_SCOPED_N("RepairPlan::hasWork");
    return request.repairOrphans || request.repairMime || request.repairDownloads ||
           request.repairPathTree || request.repairChunks || request.repairBlockRefs ||
           request.repairFts5 || request.repairEmbeddings || request.repairStuckDocs ||
           request.repairGraph || request.repairTopology || request.repairP2p ||
           request.repairDedupe || request.optimizeDb;
}

RepairHealthProbe::RepairHealthProbe(std::shared_ptr<metadata::IMetadataRepository> meta,
                                     std::shared_ptr<vector::VectorDatabase> vectorDb,
                                     std::shared_ptr<metadata::KnowledgeGraphStore> kgStore)
    : meta_(std::move(meta)), vectorDb_(std::move(vectorDb)), kgStore_(std::move(kgStore)) {}

bool RepairHealthProbe::vectorsDisabledByEnv() {
    YAMS_ZONE_SCOPED_N("RepairHealth::vectorsDisabledByEnv");
    return !yams::config::resolve_vector_environment().enabled;
}

RepairHealthSnapshot RepairHealthProbe::probe(const RepairHealthOptions& options) const {
    YAMS_ZONE_SCOPED_N("RepairHealth::probe");
    RepairHealthSnapshot snapshot;
    if (!meta_) {
        snapshot.issues.push_back("Metadata repository not available");
        return snapshot;
    }

    bool checkFts5 = options.checkFts5;
    bool checkEmbeddings = options.checkEmbeddings;
    bool checkGraph = options.checkGraph;

    std::unordered_set<int64_t> ftsRowIds;
    if (checkFts5) {
        auto ftsRes = meta_->getFts5IndexedRowIdSet();
        if (!ftsRes) {
            snapshot.issues.push_back("FTS5 index probe failed: " + ftsRes.error().message);
            checkFts5 = false;
        } else {
            ftsRowIds = std::move(ftsRes.value());
        }
    }

    std::unordered_set<std::string> embeddedHashes;
    if (checkEmbeddings) {
        if (vectorsDisabledByEnv()) {
            snapshot.issues.push_back("Embeddings disabled by environment");
            checkEmbeddings = false;
        } else if (!vectorDb_) {
            snapshot.issues.push_back("Vector database not available");
            checkEmbeddings = false;
        } else {
            embeddedHashes = vectorDb_->getEmbeddedDocumentHashes();
        }
    }

    if (checkGraph) {
        if (!kgStore_) {
            snapshot.graphIntegrityOk = false;
            snapshot.issues.push_back("KnowledgeGraphStore not available");
        } else if (auto countRes = kgStore_->countNodesByType("document"); !countRes) {
            snapshot.graphIntegrityOk = false;
            snapshot.issues.push_back("KG node count failed: " + countRes.error().message);
        } else {
            snapshot.graphDocNodes = static_cast<uint64_t>(countRes.value());
        }
    }

    if (checkGraph && snapshot.graphIntegrityOk && kgStore_ &&
        options.semanticNeighborGapProbeLimit > 0) {
        if (auto missing = kgStore_->findNodesLackingOutboundEdges(
                std::string_view{"document"}, std::string_view{"semantic_neighbor"},
                options.semanticNeighborGapProbeLimit)) {
            snapshot.semanticNeighborEdgeGap = static_cast<std::uint64_t>(missing.value().size());
        }
    }

    if (!checkFts5 && !checkEmbeddings && !(checkGraph && options.scanDocuments)) {
        return snapshot;
    }

    auto isEmbeddable = [](const std::string& m) -> bool {
        return m.rfind("text/", 0) == 0 || m == "application/json" || m == "application/xml" ||
               m == "application/x-yaml" || m == "application/yaml";
    };

    constexpr std::size_t kBatchSize = 500;
    std::size_t offset = 0;
    while (true) {
        metadata::DocumentQueryOptions opts;
        opts.limit = static_cast<int>(kBatchSize);
        opts.offset = static_cast<int>(offset);

        auto docsRes = meta_->queryDocuments(opts);
        if (!docsRes) {
            snapshot.issues.push_back("Document scan failed: " + docsRes.error().message);
            break;
        }
        const auto& docs = docsRes.value();
        if (docs.empty()) {
            break;
        }
        for (const auto& d : docs) {
            ++snapshot.documentsScanned;
            if (checkFts5 && d.contentExtracted &&
                d.extractionStatus == metadata::ExtractionStatus::Success) {
                ++snapshot.fts5EligibleDocs;
                if (ftsRowIds.count(d.id) == 0) {
                    ++snapshot.missingFts5;
                }
            }
            if (checkEmbeddings && isEmbeddable(d.mimeType)) {
                ++snapshot.embeddableDocs;
                if (!d.sha256Hash.empty() && embeddedHashes.count(d.sha256Hash) == 0) {
                    ++snapshot.missingEmbeddings;
                }
            }
        }
        offset += docs.size();
        if (docs.size() < kBatchSize) {
            break;
        }
    }

    if (checkGraph && snapshot.graphIntegrityOk &&
        snapshot.documentsScanned > snapshot.graphDocNodes) {
        snapshot.graphDocNodeGap = snapshot.documentsScanned - snapshot.graphDocNodes;
    }
    return snapshot;
}

} // namespace repair

} // namespace yams::daemon
