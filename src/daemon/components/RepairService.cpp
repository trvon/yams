#include <yams/daemon/components/db_integrity_stamp.h>
#include <yams/daemon/components/db_recovery.h>
#include <yams/daemon/components/db_salvage.h>
#include <yams/daemon/components/MetadataWriteFacade.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/repair/repair_plan_builder.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/RepairServiceHost.h>
#include <yams/daemon/components/thread_pool_naming.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/resource/plugin_content_extractor_adapter.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>

#include <yams/common/hash_predicates.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/daemon/metric_keys.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/detection/file_type_detector.h>
#include <yams/extraction/content_extractor.h>
#include <yams/extraction/extraction_util.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/repair/embedding_repair_util.h>
#include <yams/storage/block_reference_repair.h>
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
#include <boost/asio/use_future.hpp>

#include <sqlite3.h>
#include <algorithm>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <mutex>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>

namespace yams::daemon {

namespace {

constexpr size_t kMaxTextToPersistInMetadataBytes =
    16ULL * 1024ULL * 1024ULL; // 16 MiB (best-effort)

template <typename Meta>
inline void submitRepairStatusUpdate(const RepairServiceContext& ctx, Meta& metaRepo,
                                     std::vector<std::string> hashes,
                                     yams::metadata::RepairStatus status, std::string_view source) {
    if (hashes.empty())
        return;
    if (auto* coord = ctx.getWriteCoordinator ? ctx.getWriteCoordinator() : nullptr) {
        auto wb = std::make_unique<WriteBatch>();
        wb->source.assign(source.data(), source.size());
        wb->ops.emplace_back(UpdateRepairStatusOp{hashes, status});
        coord->enqueue(std::unique_ptr<WriteBatch>(wb.release()));
        return;
    }
    if (metaRepo) {
        (void)metaRepo->batchUpdateDocumentRepairStatuses(hashes, status);
    }
}

uint64_t steadyNowMillis() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count());
}

uint64_t repairOperationCode(std::string_view operation) {
    return metrics::repairOperationCodeForName(operation);
}

inline void emitRepairProgress(const RepairService::ProgressFn& progress, const char* operation,
                               std::string phase, std::uint64_t processed, std::uint64_t total,
                               std::uint64_t succeeded, std::uint64_t failed, std::uint64_t skipped,
                               std::string message) {
    if (!progress) {
        return;
    }
    RepairEvent ev;
    ev.phase = std::move(phase);
    ev.operation = operation;
    ev.processed = processed;
    ev.total = total;
    ev.succeeded = succeeded;
    ev.failed = failed;
    ev.skipped = skipped;
    ev.message = std::move(message);
    progress(ev);
}

/// RAII SQLite handle for bounded live-safe maintenance operations (optimize / refs prune).
class SqliteMaintenanceHandle {
public:
    SqliteMaintenanceHandle() = default;
    ~SqliteMaintenanceHandle() { close(); }
    SqliteMaintenanceHandle(const SqliteMaintenanceHandle&) = delete;
    SqliteMaintenanceHandle& operator=(const SqliteMaintenanceHandle&) = delete;

    bool open(const std::filesystem::path& path, const char* label, std::string& failMsg) {
        if (sqlite3_open_v2(path.string().c_str(), &db_, SQLITE_OPEN_READWRITE, nullptr) !=
            SQLITE_OK) {
            failMsg += std::string(label) + ": failed to open; ";
            close();
            return false;
        }
        sqlite3_busy_timeout(db_, 5000);
        return true;
    }

    void close() {
        if (db_) {
            sqlite3_progress_handler(db_, 0, nullptr, nullptr);
            sqlite3_close_v2(db_);
            db_ = nullptr;
        }
    }

    [[nodiscard]] sqlite3* get() const noexcept { return db_; }

    std::optional<std::int64_t> queryInt64(const char* sql) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return std::nullopt;
        }
        std::optional<std::int64_t> out;
        if (sqlite3_step(stmt) == SQLITE_ROW && sqlite3_column_type(stmt, 0) != SQLITE_NULL) {
            out = sqlite3_column_int64(stmt, 0);
        }
        sqlite3_finalize(stmt);
        return out;
    }

    bool tableExists(const char* name) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_,
                               "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
                               -1, &stmt, nullptr) != SQLITE_OK) {
            return false;
        }
        sqlite3_bind_text(stmt, 1, name, -1, SQLITE_STATIC);
        const bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
        return exists;
    }

    bool hasAnyRow(const char* sql) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return false;
        }
        const bool found = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
        return found;
    }

    bool exec(const char* sql, const char* label, std::string& failMsg, bool recordFailure = true,
              const char* errLabel = nullptr) const {
        char* errMsg = nullptr;
        if (sqlite3_exec(db_, sql, nullptr, nullptr, &errMsg) == SQLITE_OK) {
            return true;
        }
        std::string error = errMsg ? errMsg : sqlite3_errmsg(db_);
        sqlite3_free(errMsg);
        if (recordFailure) {
            failMsg += std::string(label) + ": " + (errLabel ? errLabel : sql) +
                       " failed: " + error + "; ";
        }
        return false;
    }

    void checkpointWalPassive(const char* label) const {
        int walLog = 0;
        int walCkpt = 0;
        sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &walLog, &walCkpt);
        spdlog::info("[Optimize] {} WAL checkpoint: log={} checkpointed={}", label, walLog,
                     walCkpt);
    }

    bool runPragmaOptimize(const char* label, std::string& failMsg) const {
        const bool ok = exec("PRAGMA analysis_limit=1000", label, failMsg) &&
                        exec("PRAGMA optimize", label, failMsg);
        if (ok) {
            spdlog::info("[Optimize] {} PRAGMA optimize completed", label);
        }
        return ok;
    }

private:
    sqlite3* db_{nullptr};
};

// Check the shared vector compatibility policy used by search and initialization.
bool vectorsDisabledByEnv() {
    return !yams::config::resolve_vector_environment().enabled;
}

std::string normalizedRepairExtension(const metadata::DocumentInfo& doc) {
    std::string extension = doc.fileExtension;
    if (extension.empty()) {
        auto pos = doc.fileName.rfind('.');
        if (pos != std::string::npos)
            extension = doc.fileName.substr(pos);
    }
    if (extension.empty())
        return {};
    if (extension.front() != '.')
        extension.insert(extension.begin(), '.');
    std::transform(extension.begin(), extension.end(), extension.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return extension;
}

bool shouldRedetectMime(const metadata::DocumentInfo& doc) {
    if (doc.mimeType.empty() || doc.mimeType == "application/octet-stream")
        return true;

    if (doc.mimeType != "text/plain")
        return false;

    const auto extension = normalizedRepairExtension(doc);
    if (extension.empty())
        return true;

    const auto hintedMime = detection::FileTypeDetector::getMimeTypeFromExtension(extension);
    return !hintedMime.empty() && hintedMime != "text/plain";
}

std::string bestEffortMimeForDocument(const metadata::DocumentInfo& doc,
                                      const std::shared_ptr<api::IContentStore>& store) {
    try {
        (void)detection::FileTypeDetector::initializeWithMagicNumbers();
        auto& detector = detection::FileTypeDetector::instance();
        const auto extension = normalizedRepairExtension(doc);
        const auto hintedMime =
            extension.empty() ? std::string{}
                              : detection::FileTypeDetector::getMimeTypeFromExtension(extension);

        if (store) {
            // MIME repair only needs the leading magic bytes. Avoid materializing full objects
            // here: `repair --all` can scan large corpora and full reads can stall streaming
            // progress or exhaust daemon memory, surfacing to the CLI as an IPC EOF if the daemon
            // is killed.
            constexpr std::size_t kMimeSniffBytes = 8192;
            auto bytesResult = store->retrieveBytesPrefix(doc.sha256Hash, kMimeSniffBytes);
            if (bytesResult && !bytesResult.value().empty()) {
                const auto& bytes = bytesResult.value();
                auto detected = detector.detectFromBuffer(
                    std::span<const std::byte>(bytes.data(), bytes.size()));
                if (detected) {
                    std::string mime = detected.value().mimeType;
                    if (!hintedMime.empty() && hintedMime != "application/octet-stream") {
                        const auto detectedType = detector.getFileTypeCategory(mime);
                        const auto hintedType = detector.getFileTypeCategory(hintedMime);
                        if (mime.empty() || mime == "application/octet-stream" ||
                            (mime == "text/plain" && hintedMime != "text/plain") ||
                            (detectedType == "executable" && hintedType == "executable" &&
                             mime != hintedMime)) {
                            mime = hintedMime;
                        }
                    }
                    if (!mime.empty())
                        return mime;
                }
            }
        }

        if (!doc.filePath.empty() && std::filesystem::exists(doc.filePath)) {
            if (auto detected = detector.detectFromFile(doc.filePath)) {
                const auto& mime = detected.value().mimeType;
                if (!mime.empty())
                    return mime;
            }
        }

        if (!extension.empty()) {
            const auto mime = hintedMime;
            if (!mime.empty())
                return mime;
        }
    } catch (const std::exception& e) {
        spdlog::debug("RepairService: MIME sniff failed for {}: {}", doc.sha256Hash, e.what());
    } catch (...) {
        spdlog::debug("RepairService: MIME sniff failed for {}: unknown exception", doc.sha256Hash);
    }

    return "application/octet-stream";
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

// Template helper: queue job with exponential backoff when full
template <typename JobT>
boost::asio::awaitable<bool>
queueWithBackoff(std::shared_ptr<SpscQueue<JobT>> queue, JobT&& job,
                 boost::asio::steady_timer& timer, std::atomic<bool>& running,
                 const std::string& jobTypeName, size_t jobSize, int initialDelayMs = 50,
                 int maxDelayMs = 1000, std::function<bool()> shouldStop = {},
                 std::function<void()> onQueueFull = {}, int maxRetries = -1) {
    const auto queueStart = std::chrono::steady_clock::now();
    uint64_t totalWaitMs = 0;
    int retries = 0;
    // try_push moves `job` only when it returns true.
    // NOLINTNEXTLINE(bugprone-use-after-move)
    while (!queue->try_push(std::forward<JobT>(job))) {
        if (!running.load(std::memory_order_relaxed) || (shouldStop && shouldStop()) ||
            (maxRetries >= 0 && retries >= maxRetries))
            co_return false;
        if (retries == 0 && onQueueFull)
            onQueueFull();
        const int cappedRetries = std::min(retries, 5);
        const int delayMs = std::min(initialDelayMs * (1 << cappedRetries), maxDelayMs);
        totalWaitMs += static_cast<uint64_t>(delayMs);
        const auto queued = queue ? queue->size_approx() : 0;
        const auto capacity = queue ? queue->capacity() : 0;
        spdlog::warn("RepairService: {} queue full, retry={} sleep_ms={} queued={} capacity={} "
                     "batch_size={}",
                     jobTypeName, retries + 1, delayMs, queued, capacity, jobSize);
        timer.expires_after(std::chrono::milliseconds(delayMs));
        co_await timer.async_wait(boost::asio::use_awaitable);
        retries++;
    }
    if (retries > 0) {
        const auto pushLatencyMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                       std::chrono::steady_clock::now() - queueStart)
                                       .count();
        spdlog::info("RepairService: queued {} job after {} retries (batch_size={} wait_ms={} "
                     "push_latency_ms={})",
                     jobTypeName, retries, jobSize, totalWaitMs, pushLatencyMs);
    }
    co_return true;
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
// On-demand Repair (RPC entry point)
// ============================================================================

RepairService::RepairExecutionGuard::RepairExecutionGuard(RepairService& owner) {
    if (!owner.repairGate_.transition(RepairGateState::Idle, RepairGateState::OnDemand)) {
        return;
    }

    try {
        std::lock_guard<std::mutex> lock(owner.activeRepairMutex_);
        ++owner.activeRepairExecutions_;
    } catch (...) {
        (void)owner.repairGate_.transition(RepairGateState::OnDemand, RepairGateState::Idle);
        throw;
    }
    owner_ = &owner;
    if (owner.state_) {
        owner.state_->stats.repairInProgress.store(true, std::memory_order_relaxed);
    }
}

RepairService::RepairExecutionGuard::~RepairExecutionGuard() {
    if (!owner_) {
        return;
    }

    (void)owner_->repairGate_.transition(RepairGateState::OnDemand, RepairGateState::Idle);
    if (owner_->state_) {
        owner_->state_->stats.repairInProgress.store(false, std::memory_order_relaxed);
    }
    owner_->endRepairOperation();
    {
        std::lock_guard<std::mutex> lock(owner_->activeRepairMutex_);
        if (owner_->activeRepairExecutions_ > 0) {
            --owner_->activeRepairExecutions_;
        }
    }
    owner_->activeRepairCv_.notify_all();
}

RepairService::RepairRun::RepairRun(RepairService& owner, ProgressFn progress,
                                    std::atomic<bool>* cancelRequested)
    : owner_(owner), progress_(std::move(progress)), cancelRequested_(cancelRequested) {}

bool RepairService::RepairRun::isCanceled() const noexcept {
    return cancelRequested_ && cancelRequested_->load(std::memory_order_relaxed);
}

void RepairService::RepairRun::emitCancellation(std::string_view operation) {
    errors_.push_back("Repair canceled");
    if (!progress_) {
        return;
    }
    RepairEvent event;
    event.phase = "error";
    event.operation = operation;
    event.message = "Repair canceled";
    progress_(event);
}

bool RepairService::RepairRun::begin(std::string_view operation) {
    if (isCanceled()) {
        emitCancellation(operation);
        return false;
    }
    if (progress_) {
        RepairEvent event;
        event.phase = "repairing";
        event.operation = operation;
        event.message = "Starting " + std::string(operation) + "...";
        progress_(event);
    }
    owner_.beginRepairOperation(operation);
    return true;
}

bool RepairService::RepairRun::complete(std::string_view operation, RepairOperationResult result) {
    owner_.endRepairOperation();
    ++response_.totalOperations;
    response_.totalSucceeded += result.succeeded;
    response_.totalFailed += result.failed;
    response_.totalSkipped += result.skipped;
    if (result.failed > 0 && !result.message.empty()) {
        errors_.push_back(std::string(operation) + ": " + result.message);
    }
    if (progress_) {
        RepairEvent event;
        event.phase = "completed";
        event.operation = operation;
        event.processed = result.processed;
        event.succeeded = result.succeeded;
        event.failed = result.failed;
        event.skipped = result.skipped;
        event.message = result.message;
        progress_(event);
    }
    results_.push_back(std::move(result));
    if (isCanceled()) {
        emitCancellation(operation);
        return false;
    }
    return true;
}

RepairResponse RepairService::RepairRun::finish() {
    response_.success = errors_.empty();
    response_.errors = std::move(errors_);
    response_.operationResults = std::move(results_);
    return std::move(response_);
}

void RepairService::registerDefaultOperations() {
    auto add = [&](std::string name, int priority, OperationRegistry::MatchFn matches,
                   OperationRegistry::SyncRunFn run,
                   OperationRegistry::AsyncRunFn runAsync = nullptr) {
        operationRegistry_.upsert(OperationRegistry::Entry{
            .name = std::move(name),
            .priority = priority,
            .enabled = true,
            .matches = std::move(matches),
            .run = std::move(run),
            .runAsync = std::move(runAsync),
        });
    };

    auto makeGovernance = [](RepairOperationContext& ctx) {
        return RepairScanGovernance{ctx.request.foreground, ctx.cancelRequested,
                                    &ctx.scanHostAdmitted};
    };

    add(
        "stuck_docs", 130, [](const RepairRequest& r) { return r.repairStuckDocs || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return recoverStuckDocuments(ctx.request, ctx.progress, makeGovernance(ctx));
        },
        [this, makeGovernance](
            RepairOperationContext& ctx) -> boost::asio::awaitable<RepairOperationResult> {
            co_return co_await recoverStuckDocumentsAsync(
                ctx.request, ctx.progress, ctx.cancelRequested, -1, makeGovernance(ctx));
        });
    add(
        "orphans", 120, [](const RepairRequest& r) { return r.repairOrphans || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return cleanOrphanedMetadata(ctx.request.dryRun, ctx.request.verbose,
                                         ctx.request.removeCorrupt, ctx.progress,
                                         makeGovernance(ctx));
        });
    add(
        "mime", 110, [](const RepairRequest& r) { return r.repairMime || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairMimeTypes(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                   makeGovernance(ctx));
        });
    add(
        "downloads", 100, [](const RepairRequest& r) { return r.repairDownloads || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairDownloads(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                   makeGovernance(ctx));
        });
    add(
        "path_tree", 90, [](const RepairRequest& r) { return r.repairPathTree || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return rebuildPathTree(ctx.request.dryRun, ctx.progress, ctx.cancelRequested,
                                   makeGovernance(ctx));
        });
    add(
        "dedupe", 80, [](const RepairRequest& r) { return r.repairDedupe || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return applySemanticDedupe(ctx.request, ctx.progress, makeGovernance(ctx));
        });
    add(
        "chunks", 70, [](const RepairRequest& r) { return r.repairChunks || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return cleanOrphanedChunks(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                       kDefaultOrphanChunkGracePeriod, makeGovernance(ctx));
        });
    add(
        "block_refs", 60, [](const RepairRequest& r) { return r.repairBlockRefs || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairBlockReferences(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                         ctx.cancelRequested, makeGovernance(ctx));
        });
    add(
        "graph", 50, [](const RepairRequest& r) { return r.repairGraph || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairKnowledgeGraph(ctx.request, ctx.progress, ctx.cancelRequested,
                                        makeGovernance(ctx));
        });
    add(
        "fts5", 40, [](const RepairRequest& r) { return r.repairFts5 || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return rebuildFts5Index(ctx.request, ctx.progress, ctx.cancelRequested,
                                    makeGovernance(ctx));
        });
    add(
        "embeddings", 30, [](const RepairRequest& r) { return r.repairEmbeddings || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return generateMissingEmbeddings(ctx.request, ctx.progress, ctx.cancelRequested,
                                             makeGovernance(ctx));
        },
        [this, makeGovernance](
            RepairOperationContext& ctx) -> boost::asio::awaitable<RepairOperationResult> {
            co_return co_await generateMissingEmbeddingsAsync(
                ctx.request, ctx.progress, ctx.cancelRequested, makeGovernance(ctx));
        });
    add(
        "topology", 20, [](const RepairRequest& r) { return r.repairTopology; },
        [this](RepairOperationContext& ctx) {
            return rebuildTopologyArtifacts(ctx.request, ctx.progress);
        });
    add(
        "p2p", 15, [](const RepairRequest& r) { return r.repairP2p; },
        [this](RepairOperationContext& ctx) {
            return repairP2pWatermark(ctx.request, ctx.progress);
        });
    add(
        "optimize", 10, [](const RepairRequest& r) { return r.optimizeDb || r.repairAll; },
        [this](RepairOperationContext& ctx) {
            return optimizeDatabase(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                    ctx.cancelRequested);
        });
}

RepairResponse RepairService::executeRepair(const RepairRequest& request, ProgressFn progress,
                                            std::atomic<bool>* cancelRequested) {
    RepairExecutionGuard executionGuard(*this);
    if (!executionGuard) {
        RepairResponse busy;
        busy.success = false;
        busy.errors.push_back(repairBusyMessage());
        spdlog::info("[RepairService] executeRepair rejected: repair already in progress");
        return busy;
    }

    RepairRun run(*this, std::move(progress), cancelRequested);
    RepairOperationContext ctx{request, run.progress(), cancelRequested};
    for (const auto& entry : operationRegistry_.plan(request)) {
        if (!run.begin(entry->name)) {
            break;
        }
        auto result = entry->run(ctx);
        if (!run.complete(entry->name, std::move(result))) {
            break;
        }
    }
    return run.finish();
}

boost::asio::awaitable<RepairResponse>
RepairService::executeRepairAsync(const RepairRequest& request, ProgressFn progress,
                                  std::atomic<bool>* cancelRequested) {
    RepairExecutionGuard executionGuard(*this);
    if (!executionGuard) {
        RepairResponse busy;
        busy.success = false;
        busy.errors.push_back(repairBusyMessage());
        spdlog::info("[RepairService] executeRepairAsync rejected: repair already in progress");
        co_return busy;
    }

    RepairRun run(*this, std::move(progress), cancelRequested);
    RepairOperationContext ctx{request, run.progress(), cancelRequested};
    for (const auto& entry : operationRegistry_.plan(request)) {
        if (!run.begin(entry->name)) {
            break;
        }
        RepairOperationResult result;
        if (!request.foreground && entry->runAsync) {
            result = co_await entry->runAsync(ctx);
        } else {
            result = entry->run(ctx);
        }
        if (!run.complete(entry->name, std::move(result))) {
            break;
        }
    }
    co_return run.finish();
}

// ============================================================================
// Stuck Document Recovery (NEW)
// ============================================================================

std::vector<RepairService::StuckDocumentInfo>
RepairService::detectStuckDocuments(int32_t maxRetries) {
    std::vector<StuckDocumentInfo> stuck;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta)
        return stuck;

    auto now = std::chrono::system_clock::now();
    auto threshold = std::chrono::duration_cast<std::chrono::seconds>(cfg_.stalledThreshold);
    auto cutoffEpoch =
        std::chrono::duration_cast<std::chrono::seconds>((now - threshold).time_since_epoch())
            .count();

    // Use targeted SQL queries for each stuck category instead of loading all docs.
    std::unordered_set<int64_t> seenDocIds;
    auto addUnique = [&](StuckDocumentInfo::Category cat, const metadata::DocumentInfo& d) {
        if (seenDocIds.insert(d.id).second) {
            stuck.push_back({cat, d.id, d.sha256Hash, d.filePath, d.repairAttempts});
        }
    };

    // Category 1: Failed extraction
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Failed};
        opts.maxRepairAttempts = maxRetries;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::FailedExtraction, d);
            }
        }
    }

    // Category 2: Ghost success (Success but no content row)
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Success};
        opts.maxRepairAttempts = maxRetries;
        opts.onlyMissingContent = true;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::GhostSuccess, d);
            }
        }
    }

    // Category 3: Stalled Pending (indexed/modified before cutoff)
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Pending};
        opts.maxRepairAttempts = maxRetries;
        opts.stalledBefore = cutoffEpoch;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::StalledPending, d);
            }
        }
    }

    // Category 4: Stalled Processing (repairStatus stuck in Processing)
    {
        metadata::DocumentQueryOptions opts;
        opts.repairStatuses = {metadata::RepairStatus::Processing};
        opts.maxRepairAttempts = maxRetries;
        opts.repairAttemptedBefore = cutoffEpoch;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::StalledProcessing, d);
            }
        }
    }

    return stuck;
}

namespace {
std::optional<std::string> checkRepairScanEntry(bool shuttingDown, bool foreground,
                                                std::atomic<bool>* cancelRequested,
                                                std::optional<bool>* hostAdmittedCache);
} // namespace

boost::asio::awaitable<RepairOperationResult>
RepairService::recoverStuckDocumentsAsync(const RepairRequest& req, const ProgressFn& progress,
                                          std::atomic<bool>* cancelRequested, int maxQueueRetries,
                                          RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "stuck_docs";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata repository not available";
        co_return result;
    }

    if (auto reason =
            checkRepairScanEntry(isShuttingDown(), governance.foreground,
                                 governance.cancelRequested, governance.hostAdmittedCache)) {
        result.failed = 1;
        result.message = std::move(*reason);
        co_return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto stuckDocs = detectStuckDocuments(req.maxRetries);
    result.processed = stuckDocs.size();

    if (stuckDocs.empty()) {
        result.message = "No stuck documents found";
        co_return result;
    }

    spdlog::info("RepairService: found {} stuck documents", stuckDocs.size());

    if (req.dryRun) {
        result.message = "Would recover " + std::to_string(stuckDocs.size()) + " stuck documents";
        result.skipped = stuckDocs.size();
        co_return result;
    }

    const std::size_t rpcCapacity = static_cast<std::size_t>(TuneAdvisor::postIngestRpcQueueMax());
    const bool useRpcChannel = (rpcCapacity > 0);
    auto postIngestChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            useRpcChannel ? "post_ingest_rpc" : "post_ingest",
            useRpcChannel ? rpcCapacity : std::size_t(4096));
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);

    for (std::size_t i = 0; i < stuckDocs.size(); ++i) {
        if (isCanceled()) {
            result.failed += (stuckDocs.size() - i);
            result.message = "Repair canceled";
            co_return result;
        }

        const auto& s = stuckDocs[i];
        InternalEventBus::PostIngestTask task;
        task.hash = s.hash;
        task.mime = "";

        const std::string jobLabel =
            std::string(useRpcChannel ? "post_ingest_rpc" : "post_ingest") + " stuck-doc " +
            std::to_string(i + 1) + "/" + std::to_string(stuckDocs.size());
        auto notifyQueueFull = [&progress]() {
            if (!progress)
                return;
            RepairEvent event;
            event.phase = "repairing";
            event.operation = "stuck_docs";
            event.message = "Waiting for post-ingest queue capacity";
            progress(event);
        };
        // Reset status before enqueuing so a fast PostIngest worker cannot race ahead and have
        // its ExtractionStatus::Success overwritten back to Pending.
        {
            auto docRes = meta->getDocument(s.docId);
            if (docRes && docRes.value().has_value()) {
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                auto doc = docRes.value().value();
                doc.repairAttempts = s.repairAttempts + 1;
                doc.repairAttemptedAt = std::chrono::time_point_cast<std::chrono::seconds>(
                    std::chrono::system_clock::now());
                metadata::MetadataOpScope opScope("repair_attempt_update");
                (void)meta->updateDocument(doc);
            }
            metaFacade.updateExtractionStatus(s.docId, false, metadata::ExtractionStatus::Pending,
                                              "RepairService: recovery attempt");
            metaFacade.flush();
            submitRepairStatusUpdate(ctx_, meta, std::vector<std::string>{s.hash},
                                     metadata::RepairStatus::Pending,
                                     "RepairService::recovery/single");
        }
        const bool pushed =
            co_await queueWithBackoff(postIngestChannel, std::move(task), timer,
                                      shutdownState_ ? shutdownState_->running : running_, jobLabel,
                                      1, 500, 500, isCanceled, notifyQueueFull, maxQueueRetries);
        if (pushed) {
            TuningManager::notifyWakeup();
            if (ctx_.getPostIngestQueue) {
                if (auto piq = ctx_.getPostIngestQueue()) {
                    piq->notifyExtractionReady();
                }
            }
            ++result.succeeded;
        } else if (isCanceled()) {
            result.failed += (stuckDocs.size() - i);
            result.message = "Repair canceled";
            co_return result;
        } else {
            ++result.failed;
            spdlog::warn("RepairService: PostIngest channel full after retries, could not "
                         "re-enqueue {} (consider increasing YAMS_POST_INGEST_RPC_QUEUE_MAX)",
                         s.hash.substr(0, 12));
        }

        if (progress && ((i + 1) % 10 == 0 || i + 1 == stuckDocs.size())) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "stuck_docs";
            ev.processed = i + 1;
            ev.total = stuckDocs.size();
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            progress(ev);
        }
    }
    metaFacade.flush();

    result.message = "Recovered " + std::to_string(result.succeeded) + " stuck documents";
    if (result.failed > 0) {
        result.message += " (" + std::to_string(result.failed) +
                          " could not be enqueued - re-run repair to retry)";
    }
    co_return result;
}

RepairOperationResult RepairService::recoverStuckDocuments(const RepairRequest& req,
                                                           const ProgressFn& progress,
                                                           RepairScanGovernance governance) {
    boost::asio::io_context io;
    auto fut = boost::asio::co_spawn(
        io, recoverStuckDocumentsAsync(req, progress, nullptr, /*maxQueueRetries=*/20, governance),
        boost::asio::use_future);
    io.run();
    return fut.get();
}

// ============================================================================
// Core Repair Operations
// ============================================================================

namespace {

constexpr std::size_t kRepairScanGovernanceStride = 256;

// Entry admission check for full-corpus repair scans. Defers under Critical/Emergency daemon
// pressure or admission throttling. Host-wide pressure deferral (DeferrableWork::RepairScan)
// applies only to background/non-foreground scans and is admitted at most once per repair run
// when hostAdmittedCache is provided (preventing repairAll from consuming a forced pass on the
// first operation and re-deferring the rest).
std::optional<std::string> checkRepairScanEntry(bool shuttingDown, bool foreground,
                                                std::atomic<bool>* cancelRequested,
                                                std::optional<bool>* hostAdmittedCache) {
    if (shuttingDown) {
        return std::string("Repair scan cancelled: service shutting down");
    }
    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        return std::string("Repair scan canceled");
    }
    auto& governor = ResourceGovernor::instance();
    if (!governor.canAdmitWork()) {
        return std::string("Repair scan deferred: system under resource pressure");
    }
    const auto pressure = governor.getPressureLevel();
    if (pressure >= ResourcePressureLevel::Critical) {
        return std::string("Repair scan deferred: ") + std::string(pressureLevelName(pressure)) +
               " resource pressure";
    }
    if (!foreground) {
        bool admitted = true;
        if (hostAdmittedCache) {
            if (!hostAdmittedCache->has_value()) {
                *hostAdmittedCache = governor.admitDeferrable(DeferrableWork::RepairScan);
            }
            admitted = **hostAdmittedCache;
        } else {
            admitted = governor.admitDeferrable(DeferrableWork::RepairScan);
        }
        if (!admitted) {
            return std::string("Repair scan deferred: host pressure elevated");
        }
    }
    return std::nullopt;
}

// Per-batch continuation check for an already-admitted full-corpus repair scan. Aborts cleanly on
// shutdown, explicit cancellation, or Critical/Emergency daemon pressure, and yields cooperatively
// under Warning pressure (or elevated host pressure for background scans).
std::optional<std::string> checkRepairScanContinue(bool shuttingDown, bool foreground,
                                                   std::atomic<bool>* cancelRequested) {
    if (shuttingDown) {
        return std::string("Repair scan cancelled: service shutting down");
    }
    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        return std::string("Repair scan canceled");
    }
    auto& governor = ResourceGovernor::instance();
    if (!governor.canAdmitWork()) {
        return std::string("Repair scan deferred mid-scan: system under resource pressure");
    }
    const auto pressure = governor.getPressureLevel();
    if (pressure >= ResourcePressureLevel::Critical) {
        return std::string("Repair scan deferred mid-scan: ") +
               std::string(pressureLevelName(pressure)) + " resource pressure";
    }
    if (pressure >= ResourcePressureLevel::Warning ||
        (!foreground && governor.hostPressureElevated())) {
        std::this_thread::yield();
    }
    return std::nullopt;
}

enum class PageScanStatus { Completed, Halted, QueryError };

/// Unified governance, keyset-paginated iteration, and progress harness for RepairService
/// corpus-scan operations. Enforces single-pass host-deferral admission, bounded mid-scan
/// preemption (stride=256), non-silent halt accounting, and monotonic keyset cursors.
class GovernedCorpusScan {
public:
    GovernedCorpusScan(const char* operation, std::function<bool()> isShuttingDown,
                       RepairScanGovernance governance, const RepairService::ProgressFn& progress,
                       std::size_t stride = kRepairScanGovernanceStride)
        : operation_(operation), isShuttingDown_(std::move(isShuttingDown)),
          governance_(governance), progress_(progress), stride_(std::max<std::size_t>(stride, 1)) {}

    [[nodiscard]] bool admit(RepairOperationResult& result) {
        if (auto reason =
                checkRepairScanEntry(isShuttingDown_(), governance_.foreground,
                                     governance_.cancelRequested, governance_.hostAdmittedCache)) {
            haltReason_ = *reason;
            result.failed = 1;
            result.message = std::move(*reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool checkContinue(RepairOperationResult& result,
                                     std::optional<std::uint64_t> processedOverride = std::nullopt,
                                     std::uint64_t extraFailed = 0) {
        if (auto reason = checkRepairScanContinue(isShuttingDown_(), governance_.foreground,
                                                  governance_.cancelRequested)) {
            haltReason_ = *reason;
            if (processedOverride.has_value()) {
                result.processed = *processedOverride;
            }
            result.failed = std::max<std::uint64_t>(result.failed + extraFailed, 1);
            result.message = std::move(*reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool checkStride(std::uint64_t count, RepairOperationResult& result,
                                   std::optional<std::uint64_t> processedOverride = std::nullopt,
                                   std::uint64_t extraFailed = 0) {
        if (count > 0 && (count % stride_) == 0) {
            return checkContinue(result, processedOverride, extraFailed);
        }
        return true;
    }

    [[nodiscard]] bool shouldContinueRaw() {
        if (auto reason = checkRepairScanContinue(isShuttingDown_(), governance_.foreground,
                                                  governance_.cancelRequested)) {
            if (!haltReason_) {
                haltReason_ = std::move(*reason);
            }
            return false;
        }
        return true;
    }

    [[nodiscard]] const std::optional<std::string>& haltReason() const noexcept {
        return haltReason_;
    }

    void emitProgress(const RepairOperationResult& result, std::uint64_t processed,
                      std::uint64_t total, std::string message,
                      std::string phase = "repairing") const {
        emitRepairProgress(progress_, operation_, std::move(phase), processed, total,
                           result.succeeded, result.failed, result.skipped, std::move(message));
    }

    /// Keyset-paginated (`orderByIdAsc`, `idGreaterThan`) document batch iterator.
    /// Avoids both O(N^2) OFFSET scans and full-corpus RAM materialization.
    /// `onBatch` returns `true` to continue to the next page, or `false` if it halted early.
    template <typename BatchFn>
    PageScanStatus forEachDocumentPage(metadata::IMetadataRepository& meta,
                                       metadata::DocumentQueryOptions baseOpts, int pageSize,
                                       RepairOperationResult& result, BatchFn&& onBatch) {
        std::int64_t lastId = 0;
        bool firstPage = true;
        while (true) {
            if (!firstPage && !checkContinue(result)) {
                return PageScanStatus::Halted;
            }
            metadata::DocumentQueryOptions opts = baseOpts;
            opts.orderByIdAsc = true;
            opts.limit = pageSize;
            opts.offset = 0;
            if (!firstPage) {
                opts.idGreaterThan = lastId;
            }
            auto batchResult = meta.queryDocuments(opts);
            if (!batchResult) {
                queryError_ = batchResult.error().message;
                return PageScanStatus::QueryError;
            }
            auto& batch = batchResult.value();
            if (batch.empty()) {
                return PageScanStatus::Completed;
            }
            const bool hasMore = static_cast<int>(batch.size()) >= pageSize;
            lastId = batch.back().id;
            firstPage = false;
            if (!onBatch(batch)) {
                return PageScanStatus::Halted;
            }
            if (!hasMore) {
                return PageScanStatus::Completed;
            }
        }
    }

    [[nodiscard]] const std::string& queryError() const noexcept { return queryError_; }

private:
    const char* operation_;
    std::function<bool()> isShuttingDown_;
    RepairScanGovernance governance_;
    const RepairService::ProgressFn& progress_;
    std::size_t stride_;
    std::optional<std::string> haltReason_;
    std::string queryError_;
};

/// Read, optionally CNRK-decompress, and deserialize a manifest file on disk.
Result<manifest::Manifest> decodeManifestFile(manifest::ManifestManager& manifests,
                                              const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::vector<char> raw((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    if (in.bad()) {
        return Error{ErrorCode::IOError, "read failed"};
    }
    const auto rawBytes = std::as_bytes(std::span(raw));
    std::vector<std::byte> decodedPayload;
    auto manifestBytes = rawBytes;
    if (rawBytes.size() >= compression::CompressionHeader::SIZE &&
        compression::CompressionHeader::parse(rawBytes.first(compression::CompressionHeader::SIZE))
            .has_value()) {
        auto decoded = compression::decodeFramedPayload(rawBytes);
        if (!decoded) {
            return decoded.error();
        }
        decodedPayload = std::move(decoded).value();
        manifestBytes = decodedPayload;
    }
    return manifests.deserialize(manifestBytes);
}

} // namespace

RepairOperationResult RepairService::cleanOrphanedMetadata(bool dryRun, bool verbose,
                                                           bool removeCorrupt, ProgressFn progress,
                                                           RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "orphans";

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!store || !meta) {
        result.message = "Store or metadata not available";
        return result;
    }

    GovernedCorpusScan scan("orphans", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    // Phase 1: Quick-check if salvage is needed, then optionally salvage documents
    // from corrupt metadata DBs before scanning for orphans.  Skip salvage entirely
    // when all corrupt-DB documents are already present in the current DB.
    size_t salvagedCount = 0;
    if (!dryRun) {
        namespace fs = std::filesystem;
        fs::path dbPath = cfg_.dataDir / kMetadataDbFileName;
        if (fs::exists(dbPath)) {
            auto qc = quickCheckSalvageNeeded(cfg_.dataDir, dbPath);
            if (qc.needsSalvage) {
                spdlog::info("[RepairService] Salvage needed: corrupt DB(s) have {} doc(s) "
                             "more than current DB ({})",
                             qc.maxCorruptCount - qc.currentDocCount, qc.currentDocCount);
                SalvageProgressFn salvageProgress;
                if (progress) {
                    salvageProgress = [&progress](const std::string& phase,
                                                  const std::string& message, uint64_t proc,
                                                  uint64_t total) {
                        RepairEvent ev;
                        ev.phase = phase;
                        ev.operation = "orphans";
                        ev.processed = proc;
                        ev.total = total;
                        ev.message = message;
                        progress(ev);
                    };
                }
                auto salvaged = salvageFromAllCorruptDbs(cfg_.dataDir, dbPath, salvageProgress);
                salvagedCount = salvaged.combined.documentsSalvaged;
                if (salvagedCount > 0) {
                    spdlog::info("[RepairService] Salvage recovered {} document(s) "
                                 "from {} corrupt DB(s)",
                                 salvagedCount, salvaged.salvagedPaths.size());
                }
            } else {
                spdlog::info("[RepairService] Salvage not needed "
                             "(all {} docs already in current DB)",
                             qc.currentDocCount);
            }
        }
    }

    // Phase 2: Stream documents in keyset-paginated batches to avoid full-corpus RAM spikes.
    constexpr int kOrphanBatchSize = 5000;
    std::vector<int64_t> orphanedIds;
    std::size_t uncheckable = 0;
    std::size_t scanned = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, metadata::DocumentQueryOptions{}, kOrphanBatchSize, result,
        [&](const std::vector<metadata::DocumentInfo>& batch) {
            for (const auto& doc : batch) {
                if (!scan.checkStride(scanned, result, scanned, uncheckable)) {
                    return false;
                }
                ++scanned;
                auto existsResult = store->exists(doc.sha256Hash);
                if (!existsResult) {
                    // A failed check is not evidence the blob is gone; never delete on it.
                    ++uncheckable;
                    spdlog::warn("[RepairService] Orphan check skipped {}: {}", doc.sha256Hash,
                                 existsResult.error().message);
                    continue;
                }
                if (!existsResult.value())
                    orphanedIds.push_back(doc.id);
            }
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.message = "Failed to query: " + scan.queryError();
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        result.processed = scanned;
        result.failed = std::max<uint64_t>(result.failed + uncheckable, 1);
        return result;
    }
    result.failed += uncheckable;
    result.processed = scanned;

    if (orphanedIds.empty()) {
        result.message = "No orphaned entries";
    } else if (dryRun) {
        result.skipped = orphanedIds.size();
        result.message = "Would clean " + std::to_string(orphanedIds.size()) + " orphans";
    } else {
        metadata::MetadataOpScope opScope("repair_orphan_cleanup");
        auto batchResult = meta->deleteDocumentsBatch(orphanedIds);
        if (batchResult) {
            result.succeeded = batchResult.value();
        } else {
            for (int64_t id : orphanedIds) {
                auto del = meta->deleteDocument(id);
                if (del)
                    result.succeeded++;
                else
                    result.failed++;
            }
        }
        result.message = "Cleaned " + std::to_string(result.succeeded) + " orphans";
    }

    if (uncheckable > 0) {
        result.message +=
            ", " + std::to_string(uncheckable) + " kept because their content could not be checked";
    }
    if (salvagedCount > 0) {
        result.message +=
            ", salvaged " + std::to_string(salvagedCount) + " documents from corrupt DBs";
    }

    // Phase 3: If requested, remove corrupt DB files whose salvage is confirmed. The explicit
    // request waives the retention window but never the evidence that every document is in the
    // live DB; anything else is kept and reported.
    if (!dryRun && removeCorrupt) {
        auto cleanup =
            removeSalvagedCorruptDbs(cfg_.dataDir / kMetadataDbFileName, std::chrono::seconds{0});
        if (!cleanup.removed.empty()) {
            spdlog::info("[RepairService] Removed {} corrupt DB file(s)", cleanup.removed.size());
            result.message +=
                ", removed " + std::to_string(cleanup.removed.size()) + " corrupt DB file(s)";
        }
        if (!cleanup.retained.empty()) {
            result.message += ", kept " + std::to_string(cleanup.retained.size()) +
                              " corrupt DB file(s) whose salvage is not confirmed";
        }
        for (const auto& err : cleanup.errors) {
            spdlog::warn("[RepairService] Corrupt DB removal error: {}", err);
        }
    }

    return result;
}

RepairOperationResult RepairService::repairMimeTypes(bool dryRun, bool verbose, ProgressFn progress,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "mime";

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("mime", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
    (void)detection::FileTypeDetector::initializeWithMagicNumbers();
    auto& detector = detection::FileTypeDetector::instance();

    constexpr int kBatchSize = 5000;
    constexpr uint64_t kProgressStride = 100;

    uint64_t totalScanned = 0;
    uint64_t totalCandidates = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, metadata::DocumentQueryOptions{}, kBatchSize, result,
        [&](const std::vector<metadata::DocumentInfo>& batch) {
            std::vector<std::pair<metadata::DocumentInfo, std::string>> toRepair;
            toRepair.reserve(batch.size());
            for (const auto& doc : batch) {
                if (!scan.checkStride(totalScanned, result, totalScanned)) {
                    metaFacade.flush();
                    return false;
                }
                ++totalScanned;
                if (shouldRedetectMime(doc)) {
                    const auto detectedMime = bestEffortMimeForDocument(doc, store);
                    if (!detectedMime.empty() && detectedMime != doc.mimeType) {
                        toRepair.push_back({doc, detectedMime});
                        ++totalCandidates;
                    }
                }
                if (totalScanned % kProgressStride == 0) {
                    scan.emitProgress(result, totalScanned, 0, "Scanning documents");
                }
            }

            if (dryRun) {
                result.skipped += toRepair.size();
            } else {
                std::size_t repairedInBatch = 0;
                for (auto& [doc, mimeType] : toRepair) {
                    if (!scan.checkStride(repairedInBatch, result, totalScanned)) {
                        metaFacade.flush();
                        return false;
                    }
                    ++repairedInBatch;
                    const int64_t id = doc.id;
                    const bool oldWasText = detector.isTextMimeType(doc.mimeType);
                    const bool newIsText = detector.isTextMimeType(mimeType);
                    doc.mimeType = std::move(mimeType);

                    metadata::MetadataOpScope opScope("repair_mime_update");
                    if (meta->updateDocument(doc)) {
                        if (oldWasText && !newIsText) {
                            (void)meta->deleteContent(id);
                            (void)meta->removeFromIndex(id);
                            // The vectors embed the text just cleared; left behind, vector search
                            // keeps returning a document that has no text.
                            if (vectorDb && !vectorDb->deleteVectorsByDocument(doc.sha256Hash)) {
                                spdlog::warn("RepairService: MIME repair could not delete vectors "
                                             "of {}",
                                             doc.sha256Hash);
                            }
                            metaFacade.updateExtractionStatus(
                                id, false, metadata::ExtractionStatus::Pending,
                                "MIME repaired; stale text content cleared");
                        }
                        result.succeeded++;
                    } else {
                        result.failed++;
                    }
                    if ((result.succeeded + result.failed) % kProgressStride == 0) {
                        scan.emitProgress(result, totalScanned, 0, "Repairing MIME types");
                    }
                }
            }

            scan.emitProgress(result, totalScanned, 0, "Processed batch");
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.message = "Failed to query: " + scan.queryError();
        metaFacade.flush();
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        result.processed = totalScanned;
        metaFacade.flush();
        return result;
    }

    result.processed = totalScanned;

    if (totalCandidates == 0) {
        result.message = "All documents have valid MIME types";
    } else if (dryRun) {
        result.message = "Would repair " + std::to_string(result.skipped) + " MIME types";
    } else {
        result.message = "Repaired " + std::to_string(result.succeeded) + " MIME types";
    }
    metaFacade.flush();
    return result;
}

RepairOperationResult RepairService::repairDownloads(bool dryRun, bool verbose,
                                                     const ProgressFn& progress,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "downloads";

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("downloads", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    const auto downloadOpts = metadata::buildQueryOptionsForSqlLikePattern("%://%");
    auto is_url = [](const std::string& s) { return s.find("://") != std::string::npos; };
    auto extract_host = [](const std::string& url) -> std::string {
        auto p = url.find("://");
        if (p == std::string::npos)
            return {};
        auto rest = url.substr(p + 3);
        auto slash = rest.find('/');
        return (slash == std::string::npos) ? rest : rest.substr(0, slash);
    };
    auto extract_scheme = [](const std::string& url) -> std::string {
        auto p = url.find("://");
        return (p == std::string::npos) ? std::string{} : url.substr(0, p);
    };
    auto filename_from_url = [](std::string url) -> std::string {
        auto lastSlash = url.find_last_of('/');
        if (lastSlash != std::string::npos)
            url = url.substr(lastSlash + 1);
        auto q = url.find('?');
        if (q != std::string::npos)
            url = url.substr(0, q);
        if (url.empty())
            url = "downloaded_file";
        return url;
    };

    constexpr int kDownloadBatchSize = 5000;
    std::size_t scanned = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, downloadOpts, kDownloadBatchSize, result,
        [&](std::vector<metadata::DocumentInfo>& batch) {
            for (auto& doc : batch) {
                if (!scan.checkStride(scanned, result)) {
                    return false;
                }
                ++scanned;
                std::string sourceUrl;
                if (is_url(doc.filePath))
                    sourceUrl = doc.filePath;
                if (sourceUrl.empty())
                    continue;
                // Already repaired: the URL stays the path, so source_url marks a finished
                // document.
                if (auto prior = meta->getMetadata(doc.id, "source_url"); prior && prior.value())
                    continue;

                result.processed++;
                if (dryRun) {
                    result.skipped++;
                    continue;
                }

                std::string filename = filename_from_url(sourceUrl);
                std::string ext;
                auto dotPos = filename.rfind('.');
                if (dotPos != std::string::npos)
                    ext = filename.substr(dotPos);
                // Keep the URL as the path: it is unique and its path-derived columns stay valid.
                // A bare file name would collide across URLs (two report.pdf downloads).
                doc.fileName = std::move(filename);
                doc.fileExtension = std::move(ext);

                {
                    metadata::MetadataOpScope opScope("repair_download_url_update");
                    auto up = meta->updateDocument(doc);
                    if (!up && (up.error().code == ErrorCode::DatabaseError ||
                                up.error().code == ErrorCode::Timeout)) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                        up = meta->updateDocument(doc);
                    }
                    if (!up) {
                        spdlog::warn("RepairService: failed to update download doc {}: {}",
                                     sourceUrl, up.error().message);
                        result.failed++;
                        continue;
                    }
                }
                // Path-aware listings read the name from the live location, not the documents row.
                if (auto named = meta->setDocumentPathName(doc.id, doc.filePath, doc.fileName,
                                                           doc.fileExtension);
                    !named) {
                    spdlog::debug("RepairService: failed to rename download location {}: {}",
                                  sourceUrl, named.error().message);
                    result.failed++;
                    continue;
                }

                // Path-aware tag filters read location metadata, so the tags go there too.
                const auto host = extract_host(sourceUrl);
                const auto scheme = extract_scheme(sourceUrl);
                std::vector<std::pair<std::string, std::optional<std::string>>> pathChanges{
                    {"source_url", sourceUrl}, {"tag:downloaded", std::string("downloaded")}};
                if (!host.empty())
                    pathChanges.emplace_back("tag:host:" + host, "host:" + host);
                if (!scheme.empty())
                    pathChanges.emplace_back("tag:scheme:" + scheme, "scheme:" + scheme);
                if (auto mirrored = meta->applyDocumentPathMetadata(doc.id, pathChanges);
                    !mirrored) {
                    spdlog::debug("RepairService: failed to mirror download tags for {}: {}",
                                  sourceUrl, mirrored.error().message);
                    result.failed++;
                    continue;
                }

                // source_url marks the document repaired, so write all tags + source_url
                // synchronously and verify persistence before counting success.
                std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> batchEntries;
                batchEntries.emplace_back(doc.id, "tag:downloaded",
                                          metadata::MetadataValue("downloaded"));
                if (!host.empty()) {
                    batchEntries.emplace_back(doc.id, "tag:host:" + host,
                                              metadata::MetadataValue("host:" + host));
                }
                if (!scheme.empty()) {
                    batchEntries.emplace_back(doc.id, "tag:scheme:" + scheme,
                                              metadata::MetadataValue("scheme:" + scheme));
                }
                batchEntries.emplace_back(doc.id, "source_url", metadata::MetadataValue(sourceUrl));
                if (auto batchRes = meta->setMetadataBatch(batchEntries); !batchRes) {
                    spdlog::debug("RepairService: failed to persist download metadata for {}: {}",
                                  sourceUrl, batchRes.error().message);
                    result.failed++;
                } else {
                    result.succeeded++;
                }
            }
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.failed = 1;
        result.message = "Failed to query";
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        return result;
    }

    result.message = "Updated " + std::to_string(result.succeeded) + " download documents";
    return result;
}

RepairOperationResult RepairService::applySemanticDedupe(const RepairRequest& req,
                                                         const ProgressFn& progress,
                                                         RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "dedupe";
    governance.foreground = governance.foreground || req.foreground;

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("dedupe", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto groupsResult = meta->listSemanticDuplicateGroups(1000);
    if (!groupsResult) {
        result.failed = 1;
        result.message =
            "Failed to load semantic duplicate groups: " + groupsResult.error().message;
        return result;
    }

    std::vector<metadata::SemanticDuplicateGroup> groups;
    groups.reserve(groupsResult.value().size());
    for (const auto& group : groupsResult.value()) {
        if (group.status == "suggested") {
            groups.push_back(group);
        }
    }

    result.processed = groups.size();
    if (groups.empty()) {
        result.message = "No semantic duplicate suggestions to apply";
        return result;
    }

    std::vector<int64_t> canonicalIds;
    canonicalIds.reserve(groups.size());
    for (const auto& group : groups) {
        if (group.canonicalDocumentId.has_value()) {
            canonicalIds.push_back(*group.canonicalDocumentId);
        }
    }

    auto detailsResult = meta->getSemanticDuplicateGroupsForDocuments(canonicalIds);
    if (!detailsResult) {
        result.failed = 1;
        result.message =
            "Failed to load semantic duplicate members: " + detailsResult.error().message;
        return result;
    }

    for (size_t i = 0; i < groups.size(); ++i) {
        if (i > 0 && !scan.checkContinue(result, i)) {
            return result;
        }
        const auto& group = groups[i];
        if (!group.canonicalDocumentId.has_value()) {
            result.failed++;
            continue;
        }

        auto detailIt = detailsResult.value().find(*group.canonicalDocumentId);
        if (detailIt == detailsResult.value().end()) {
            result.failed++;
            continue;
        }

        std::vector<int64_t> toDelete;
        for (const auto& member : detailIt->second.members) {
            if (member.role != "canonical") {
                toDelete.push_back(member.documentId);
            }
        }

        if (req.dryRun) {
            result.skipped += toDelete.size();
        } else {
            metadata::MetadataOpScope opScope("repair_dedupe_delete");
            bool groupDeleteFailed = false;
            if (!toDelete.empty()) {
                auto batchDelete = meta->deleteDocumentsBatch(toDelete);
                if (batchDelete) {
                    result.succeeded += batchDelete.value();
                    if (batchDelete.value() < toDelete.size()) {
                        result.failed += (toDelete.size() - batchDelete.value());
                        groupDeleteFailed = true;
                    }
                } else {
                    for (int64_t docId : toDelete) {
                        auto del = meta->deleteDocument(docId);
                        if (del)
                            result.succeeded++;
                        else {
                            result.failed++;
                            groupDeleteFailed = true;
                        }
                    }
                }
            }

            if (!groupDeleteFailed) {
                auto statusResult =
                    meta->updateSemanticDuplicateGroupStatus(group.groupKey, "applied");
                if (!statusResult) {
                    result.failed++;
                }
            }
        }

        scan.emitProgress(result, i + 1, groups.size(),
                          req.dryRun ? "Previewing semantic duplicate removals"
                                     : "Removing semantic duplicates");
    }

    if (req.dryRun) {
        result.message =
            "Would remove " + std::to_string(result.skipped) + " semantic duplicate documents";
    } else {
        result.message =
            "Removed " + std::to_string(result.succeeded) + " semantic duplicate documents";
    }
    return result;
}

RepairOperationResult RepairService::rebuildPathTree(bool dryRun, const ProgressFn& progress,
                                                     std::atomic<bool>* cancelRequested,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "path_tree";
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("path_tree", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto concreteRepo = std::dynamic_pointer_cast<metadata::MetadataRepository>(meta);
    if (!concreteRepo) {
        result.message = "Could not get concrete MetadataRepository";
        return result;
    }

    if (dryRun) {
        auto countResult = concreteRepo->countDocsMissingPathTree();
        if (!countResult) {
            result.message = "Failed to count missing path tree entries";
            return result;
        }
        uint64_t missing = countResult.value();
        result.processed = missing;
        result.skipped = missing;
        result.message = "Would rebuild " + std::to_string(missing) + " path tree entries";
        return result;
    }

    // The background batch cannot start while this request holds the repair gate; the lock
    // lets stop() wait for this pass.
    std::lock_guard<std::timed_mutex> exclusive(pathTreeRepairMutex_);

    // The on-demand repair runs a full pass; only the background pass works in slices.
    metadata::PathTreeRepairOptions options;
    options.shouldContinue = [&]() { return scan.shouldContinueRaw(); };
    options.shouldAbort = [&]() { return !scan.shouldContinueRaw(); };
    const auto stats = metadata::repairMissingPathTree(
        *concreteRepo, options, [&progress](const metadata::PathTreeRepairStats& running) {
            emitRepairProgress(progress, "path_tree", "repairing", running.documentsScanned, 0,
                               running.nodesCreated, running.errors, 0, "Rebuilding path tree");
        });
    if (state_ && stats.nodesCreated > 0) {
        state_->stats.repairPathTreeRepaired.fetch_add(stats.nodesCreated,
                                                       std::memory_order_relaxed);
    }
    spdlog::info("Path tree repair: scanned={} missing={} created={} errors={} finished={}",
                 stats.documentsScanned, stats.documentsMissing, stats.nodesCreated, stats.errors,
                 stats.finished);

    result.processed = stats.documentsMissing;
    result.succeeded = stats.nodesCreated;
    result.failed = stats.errors;
    std::string message = "Created " + std::to_string(stats.nodesCreated) + " path tree entries";
    if (stats.error) {
        // Committed batches stay committed; report them alongside the failure.
        result.failed += 1;
        message += "; path tree repair failed after " + std::to_string(stats.documentsScanned) +
                   " documents: " + stats.error->message;
    } else if (!stats.finished) {
        result.failed = std::max<uint64_t>(result.failed, 1);
        if (scan.haltReason()) {
            message += "; " + *scan.haltReason();
        } else {
            message += "; canceled after " + std::to_string(stats.documentsScanned) + " documents";
        }
    }
    result.message = std::move(message);
    return result;
}

RepairOperationResult RepairService::repairKnowledgeGraph(const RepairRequest& req,
                                                          const ProgressFn& progress,
                                                          std::atomic<bool>* cancelRequested,
                                                          RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "graph";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto graphComponent = ctx_.getGraphComponent ? ctx_.getGraphComponent() : nullptr;
    auto kgStore = ctx_.getKgStore ? ctx_.getKgStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!graphComponent || !kgStore || !meta) {
        result.message = "Knowledge graph components not available";
        return result;
    }

    GovernedCorpusScan scan("graph", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto graphProgress = [&progress](uint64_t processed, uint64_t total,
                                     const GraphComponent::RepairStats& snap) {
        if (!progress)
            return;
        RepairEvent ev;
        ev.phase = "repairing";
        ev.operation = "graph";
        ev.processed = processed;
        ev.total = total;
        ev.succeeded = snap.nodesCreated + snap.nodesUpdated + snap.edgesCreated;
        ev.failed = snap.errors;
        ev.message = "graph repair scanning";
        progress(ev);
    };
    auto repairRes = graphComponent->repairGraph(req.dryRun, graphProgress, cancelRequested);
    if (!repairRes) {
        result.failed = 1;
        result.message = "Graph repair failed: " + repairRes.error().message;
        return result;
    }

    const auto& stats = repairRes.value();
    const auto graphOps = stats.nodesCreated + stats.nodesUpdated + stats.edgesCreated;
    result.processed += graphOps;
    if (req.dryRun) {
        result.skipped += graphOps;
    } else {
        result.succeeded += graphOps;
    }
    result.failed += stats.errors;
    for (const auto& issue : stats.issues) {
        spdlog::warn("[RepairService] graph repair issue: {}", issue);
    }

    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        result.message = "Graph repair canceled before orphan cleanup";
        return result;
    }

    auto cleanup = cleanOrphanedKgEntries(req.dryRun, req.verbose, progress);
    result.processed += cleanup.nodesScanned;
    result.succeeded += cleanup.nodesDeleted + cleanup.edgesDeleted + cleanup.docEntitiesDeleted;
    result.skipped += cleanup.skipped;
    result.failed += cleanup.errors;
    for (const auto& issue : cleanup.issues) {
        spdlog::warn("[RepairService] graph cleanup issue: {}", issue);
    }

    std::string message = "Rebuilt graph nodes/edges (nodes=" + std::to_string(stats.nodesCreated) +
                          ", edges=" + std::to_string(stats.edgesCreated) + ")";
    if (cleanup.nodesDeleted > 0 || cleanup.edgesDeleted > 0 || cleanup.docEntitiesDeleted > 0) {
        message += "; cleaned orphans (nodes=" + std::to_string(cleanup.nodesDeleted) +
                   ", edges=" + std::to_string(cleanup.edgesDeleted) +
                   ", doc_entities=" + std::to_string(cleanup.docEntitiesDeleted) + ")";
    }
    // Surface the graph repair summaries (reconciliation counts, orphaned-node removal, skips)
    // to the caller — previously these were only logged, so the CLI showed none of them.
    for (const auto& issue : stats.issues) {
        message += "; " + issue;
    }
    if (req.dryRun) {
        message += " (dry-run: changes were not committed)";
    }
    result.message = std::move(message);
    return result;
}

RepairOperationResult RepairService::rebuildTopologyArtifacts(const RepairRequest& req,
                                                              const ProgressFn& progress) {
    (void)progress;

    RepairOperationResult result;
    result.operation = "topology";

    if (!ctx_.rebuildTopologyArtifacts) {
        result.failed = 1;
        result.message = "Topology rebuild callback unavailable";
        return result;
    }

    auto rebuildResult = ctx_.rebuildTopologyArtifacts(
        req.dryRun ? std::string{"repair.topology.dry_run"} : std::string{"repair.topology"},
        req.dryRun, {});
    if (!rebuildResult) {
        result.failed = 1;
        result.message = "Topology rebuild failed: " + rebuildResult.error().message;
        return result;
    }

    const auto& stats = rebuildResult.value();
    result.processed = stats.documentsProcessed;
    if (stats.skipped || req.dryRun) {
        result.skipped = stats.documentsProcessed;
    } else {
        result.succeeded = stats.documentsProcessed;
    }

    std::string message = (stats.skipped || req.dryRun) ? "Topology rebuild analyzed "
                                                        : "Topology rebuild stored artifacts for ";
    message += std::to_string(stats.documentsProcessed) +
               " docs (clusters=" + std::to_string(stats.clustersBuilt) +
               ", memberships=" + std::to_string(stats.membershipsBuilt) + ")";
    if (!stats.snapshotId.empty()) {
        message += ", snapshot=" + stats.snapshotId;
    }
    if (stats.documentsMissingEmbeddings > 0 || stats.documentsMissingGraphNodes > 0) {
        message += " [missing_embeddings=" + std::to_string(stats.documentsMissingEmbeddings) +
                   ", missing_graph_nodes=" + std::to_string(stats.documentsMissingGraphNodes) +
                   "]";
    }
    if (!stats.issues.empty()) {
        message += ": " + stats.issues.front();
    }
    result.message = std::move(message);
    return result;
}

RepairService::KgCleanupStats RepairService::cleanOrphanedKgEntries(bool dryRun, bool verbose,
                                                                    const ProgressFn& progress) {
    (void)verbose;
    KgCleanupStats stats;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    auto kgStore = ctx_.getKgStore ? ctx_.getKgStore() : nullptr;
    if (!meta || !kgStore) {
        stats.errors = 1;
        stats.issues.push_back("Metadata or KG store unavailable");
        return stats;
    }

    auto emitProgress = [&](const std::string& message) {
        if (!progress)
            return;
        RepairEvent ev;
        ev.phase = "repairing";
        ev.operation = "graph";
        ev.processed = stats.nodesScanned;
        ev.succeeded = stats.nodesDeleted + stats.edgesDeleted + stats.docEntitiesDeleted;
        ev.failed = stats.errors;
        ev.skipped = stats.skipped;
        ev.message = message;
        progress(ev);
    };

    auto scanType = [&](const std::string& type, const std::string& prefix, bool deleteByHash) {
        constexpr std::size_t kBatchSize = 500;
        std::size_t offset = 0;
        std::unique_ptr<WriteBatch> orphanDeleteBatch;
        {
            auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
            if (coord) {
                orphanDeleteBatch = std::make_unique<WriteBatch>();
                orphanDeleteBatch->source = "RepairService::orphanKgNodeDelete";
            }
        }
        while (true) {
            auto nodesRes = kgStore->findNodesByType(type, kBatchSize, offset);
            if (!nodesRes) {
                ++stats.errors;
                stats.issues.push_back("findNodesByType(" + type +
                                       ") failed: " + nodesRes.error().message);
                break;
            }

            const auto& nodes = nodesRes.value();
            if (nodes.empty())
                break;

            std::vector<std::string> pageHashes;
            pageHashes.reserve(nodes.size());
            for (const auto& node : nodes) {
                if (node.nodeKey.compare(0, prefix.size(), prefix) == 0 &&
                    node.nodeKey.size() > prefix.size()) {
                    pageHashes.push_back(node.nodeKey.substr(prefix.size()));
                }
            }
            auto pageDocsRes = meta->batchGetDocumentsByHash(pageHashes);
            const auto* pageDocsByHash = pageDocsRes ? &pageDocsRes.value() : nullptr;

            std::size_t deletedNodesInBatch = 0;
            for (const auto& node : nodes) {
                ++stats.nodesScanned;
                if (node.nodeKey.compare(0, prefix.size(), prefix) != 0)
                    continue;

                std::string hash = node.nodeKey.substr(prefix.size());
                if (hash.empty())
                    continue;

                bool exists = false;
                if (pageDocsByHash != nullptr) {
                    exists = pageDocsByHash->contains(hash);
                } else {
                    auto docRes = meta->getDocumentByHash(hash);
                    if (!docRes) {
                        ++stats.errors;
                        stats.issues.push_back("getDocumentByHash failed for " + hash + ": " +
                                               docRes.error().message);
                        continue;
                    }
                    exists = docRes.value().has_value();
                }
                if (!exists) {
                    ++stats.orphanNodes;
                    if (dryRun) {
                        ++stats.skipped;
                        continue;
                    }
                    if (orphanDeleteBatch) {
                        if (deleteByHash) {
                            orphanDeleteBatch->ops.emplace_back(DeleteNodesForDocumentHashOp{hash});
                        } else {
                            orphanDeleteBatch->ops.emplace_back(DeleteNodeByIdOp{node.id});
                        }
                    } else {
                        auto* coord =
                            ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
                        if (!coord) {
                            ++stats.errors;
                            stats.issues.push_back(
                                "WriteCoordinator unavailable for orphan KG node delete");
                            continue;
                        }
                        auto wb = std::make_unique<WriteBatch>();
                        wb->source = "RepairService::orphanKgNodeDelete";
                        if (deleteByHash) {
                            wb->ops.emplace_back(DeleteNodesForDocumentHashOp{hash});
                        } else {
                            wb->ops.emplace_back(DeleteNodeByIdOp{node.id});
                        }
                        coord->enqueue(std::move(wb));
                        auto flushRes = coord->flush();
                        if (!flushRes) {
                            ++stats.errors;
                            stats.issues.push_back("orphan KG node delete flush failed for " +
                                                   node.nodeKey + ": " + flushRes.error().message);
                            continue;
                        }
                    }
                    if (!orphanDeleteBatch) {
                        ++stats.nodesDeleted;
                    }
                    ++deletedNodesInBatch;
                }

                if (stats.nodesScanned % 200 == 0) {
                    emitProgress("Scanned " + std::to_string(stats.nodesScanned) +
                                 " KG nodes (orphans=" + std::to_string(stats.orphanNodes) + ")");
                }
            }

            if (nodes.size() < kBatchSize)
                break;

            // Advance by remaining non-deleted rows when deletes happened inline; batched deletes
            // are applied after the scan so advance by the full page size.
            offset += (!dryRun && !orphanDeleteBatch) ? (nodes.size() - deletedNodesInBatch)
                                                      : nodes.size();
        }

        // Flush accumulated orphan node deletes as a single batch.
        if (orphanDeleteBatch && !orphanDeleteBatch->ops.empty()) {
            const std::size_t pendingDeletes = orphanDeleteBatch->ops.size();
            auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
            if (coord) {
                coord->enqueue(std::move(orphanDeleteBatch));
                auto flushRes = coord->flush();
                if (!flushRes) {
                    ++stats.errors;
                    stats.issues.push_back("orphan KG node delete batch flush failed: " +
                                           flushRes.error().message);
                } else {
                    stats.nodesDeleted += pendingDeletes;
                }
            } else {
                ++stats.errors;
                stats.issues.push_back(
                    "orphan KG node delete batch skipped: WriteCoordinator unavailable");
            }
        }
    };

    scanType("document", "doc:", true);
    scanType("blob", "blob:", false);

    if (!dryRun) {
        auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
        if (!coord) {
            ++stats.errors;
            stats.issues.push_back(
                "WriteCoordinator unavailable for orphan edge/doc_entities cleanup");
        } else {
            const auto before = coord->getStats();
            auto wb = std::make_unique<WriteBatch>();
            wb->source = "RepairService::kgOrphanCleanup";
            wb->ops.emplace_back(DeleteOrphanedEdgesOp{});
            wb->ops.emplace_back(DeleteOrphanedDocEntitiesOp{});
            coord->enqueue(std::move(wb));
            auto flushRes = coord->flush();
            if (!flushRes) {
                ++stats.errors;
                stats.issues.push_back("orphan edge/doc_entities cleanup flush failed: " +
                                       flushRes.error().message);
            } else {
                // flush() drains the queue, so the coordinator stats now reflect this batch.
                const auto after = coord->getStats();
                if (after.edgesDeleted >= before.edgesDeleted)
                    stats.edgesDeleted += after.edgesDeleted - before.edgesDeleted;
                if (after.docEntitiesDeleted >= before.docEntitiesDeleted)
                    stats.docEntitiesDeleted +=
                        after.docEntitiesDeleted - before.docEntitiesDeleted;
            }
        }
    } else {
        emitProgress("Dry-run: skipped orphan edge/doc_entities cleanup");
    }

    if (stats.edgesDeleted > 0 || stats.docEntitiesDeleted > 0) {
        emitProgress("Cleaned orphan edges=" + std::to_string(stats.edgesDeleted) +
                     ", stale doc_entities=" + std::to_string(stats.docEntitiesDeleted));
    }

    return stats;
}

RepairOperationResult RepairService::cleanOrphanedChunks(bool dryRun, bool verbose,
                                                         const ProgressFn& progress,
                                                         std::chrono::seconds minAge,
                                                         RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "chunks";

    namespace fs = std::filesystem;
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";
    fs::path objectsPath = cfg_.dataDir / "storage" / "objects";
    const auto scanStartTime = fs::file_time_type::clock::now();

    const auto contentStore = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    const auto storage = contentStore ? contentStore->getStorageEngine() : nullptr;

    if (!fs::exists(refsDbPath) || (!storage && !fs::exists(objectsPath))) {
        result.message = "No refs.db or objects directory found";
        return result;
    }

    // Fail closed if packed storage segments (.ypk) exist and we have no pack-capable live
    // IStorageEngine: loose-only scanning would miss manifests stored inside pack segments and
    // could delete live loose chunks referenced only by packed manifests.
    const fs::path packsDir = cfg_.dataDir / "storage" / "packs";
    auto latestPackSegmentMtime = [&packsDir]() -> std::optional<fs::file_time_type> {
        std::error_code packEc;
        std::optional<fs::file_time_type> latest;
        if (fs::exists(packsDir, packEc) && fs::is_directory(packsDir, packEc)) {
            for (const auto& entry : fs::directory_iterator(packsDir, packEc)) {
                if (entry.is_regular_file(packEc) && entry.path().extension() == ".ypk") {
                    std::error_code mEc;
                    const auto mt = entry.last_write_time(mEc);
                    if (!mEc && (!latest || mt > *latest)) {
                        latest = mt;
                    }
                }
            }
        }
        return latest;
    };
    if (!storage || !storage->supportsPackedSegments()) {
        if (latestPackSegmentMtime().has_value()) {
            result.skipped = 1;
            result.message = "Skipped: packed storage segments (.ypk) present without "
                             "pack-capable storage engine; loose-only chunk cleanup disabled";
            spdlog::info("RepairService: {}", result.message);
            return result;
        }
    }

    GovernedCorpusScan scan("chunks", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    sqlite3* db = nullptr;
    if (sqlite3_open(refsDbPath.string().c_str(), &db) != SQLITE_OK) {
        if (db) {
            sqlite3_close(db);
        }
        result.failed = 1;
        result.message = "Failed to open refs.db";
        return result;
    }
    sqlite3_busy_timeout(db, 5000);

    // Get referenced hashes. A failed query leaves the set incomplete, and everything outside it
    // would look orphaned: refuse to delete anything.
    std::set<std::string> referencedHashes;
    {
        sqlite3_stmt* stmt = nullptr;
        const char* sql = "SELECT block_hash FROM block_references WHERE ref_count > 0";
        int rc = sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr);
        if (rc == SQLITE_OK) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                const char* hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
                if (hash)
                    referencedHashes.insert(hash);
            }
            sqlite3_finalize(stmt);
        }
        if (rc != SQLITE_DONE) {
            sqlite3_close(db);
            result.failed = 1;
            result.message = "Refused: could not read block references from refs.db; no chunks "
                             "deleted";
            return result;
        }
    }

    emitRepairProgress(progress, "chunks", "repairing", 0, 0, 0, 0, 0,
                       "Loaded " + std::to_string(referencedHashes.size()) +
                           " referenced hashes, scanning manifests...");

    // Every manifest is a reference to its chunks (and to the whole-file object), even when
    // refs.db has drifted. When a live IStorageEngine is available, enumerate all keys (packed +
    // loose manifests & objects) through it; otherwise fall back to loose filesystem walks.
    std::size_t manifestsRead = 0;
    std::size_t manifestFailures = 0;
    std::vector<std::string> engineObjectKeys;
    std::unordered_set<std::string> seenManifestKeys;

    auto decodeManifestViaEngine = [&](manifest::ManifestManager& manifests,
                                       const std::string& key) -> Result<manifest::Manifest> {
        auto rawRes = storage->retrieve(key);
        if (!rawRes) {
            return rawRes.error();
        }
        auto decoded = yams::storage::bytesForContentHash(rawRes.value());
        if (!decoded) {
            return decoded.error();
        }
        auto parsed = manifests.deserialize(decoded.value());
        if (!parsed || !parsed.value().isValid()) {
            return Error{ErrorCode::CorruptedData, "Invalid manifest " + key};
        }
        return parsed;
    };

    if (storage) {
        auto keysRes = storage->list();
        if (!keysRes) {
            sqlite3_close(db);
            result.failed = 1;
            result.message = "Refused: could not list storage keys (" + keysRes.error().message +
                             "); no chunks deleted";
            return result;
        }
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        for (auto& key : keysRes.value()) {
            if (key.size() > 9 && key.ends_with(".manifest")) {
                seenManifestKeys.insert(key);
                auto parsed = decodeManifestViaEngine(manifests, key);
                if (!parsed) {
                    ++manifestFailures;
                    spdlog::warn("[RepairService] chunks: cannot read manifest {}: {}", key,
                                 parsed.error().message);
                    continue;
                }
                ++manifestsRead;
                referencedHashes.insert(parsed.value().fileHash);
                for (const auto& chunk : parsed.value().chunks) {
                    referencedHashes.insert(chunk.hash);
                }
            } else if (yams::common::isSha256Hex(key)) {
                engineObjectKeys.push_back(std::move(key));
            }
        }
    } else {
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        const auto collect = [&](const fs::path& root) {
            std::error_code ec;
            if (!fs::exists(root, ec))
                return;
            for (fs::recursive_directory_iterator it(root, ec), endIt; !ec && it != endIt;
                 it.increment(ec)) {
                if (!it->is_regular_file(ec) || it->path().extension() != ".manifest")
                    continue;
                auto parsed = decodeManifestFile(manifests, it->path());
                if (!parsed) {
                    ++manifestFailures;
                    spdlog::warn("[RepairService] chunks: cannot read manifest {}: {}",
                                 it->path().string(), parsed.error().message);
                    continue;
                }
                ++manifestsRead;
                referencedHashes.insert(parsed.value().fileHash);
                for (const auto& chunk : parsed.value().chunks)
                    referencedHashes.insert(chunk.hash);
            }
            if (ec)
                ++manifestFailures;
        };
        collect(cfg_.dataDir / "storage" / "manifests");
        collect(objectsPath);
    }
    if (manifestFailures > 0) {
        sqlite3_close(db);
        result.failed = manifestFailures;
        result.message = "Refused: " + std::to_string(manifestFailures) +
                         " manifest(s) could not be read; no chunks deleted";
        return result;
    }

    // Also include live document hashes from yams.db so unmanifested direct blobs (e.g.
    // storeBytes() <= 64 KiB) are never deleted even if refs.db has drifted. Fail closed if
    // yams.db exists and cannot be queried.
    {
        std::error_code metaEc;
        const fs::path metadataDbPath = cfg_.dataDir / "yams.db";
        const bool metaExists = fs::exists(metadataDbPath, metaEc);
        if (metaEc) {
            sqlite3_close(db);
            result.failed = 1;
            result.message =
                "Refused: could not stat yams.db (" + metaEc.message() + "); no chunks deleted";
            return result;
        }
        if (metaExists) {
            sqlite3* metaDb = nullptr;
            int mrc = sqlite3_open_v2(metadataDbPath.string().c_str(), &metaDb,
                                      SQLITE_OPEN_READONLY, nullptr);
            if (mrc != SQLITE_OK) {
                if (metaDb)
                    sqlite3_close(metaDb);
                sqlite3_close(db);
                result.failed = 1;
                result.message = "Refused: could not open yams.db to verify live document "
                                 "references; no chunks deleted";
                return result;
            }
            sqlite3_busy_timeout(metaDb, 5000);
            sqlite3_stmt* mstmt = nullptr;
            const char* msql = "SELECT sha256_hash FROM documents "
                               "WHERE sha256_hash IS NOT NULL AND sha256_hash != ''";
            mrc = sqlite3_prepare_v2(metaDb, msql, -1, &mstmt, nullptr);
            if (mrc == SQLITE_OK) {
                while ((mrc = sqlite3_step(mstmt)) == SQLITE_ROW) {
                    const char* hash = reinterpret_cast<const char*>(sqlite3_column_text(mstmt, 0));
                    if (hash)
                        referencedHashes.insert(hash);
                }
                sqlite3_finalize(mstmt);
            }
            sqlite3_close(metaDb);
            if (mrc != SQLITE_DONE) {
                sqlite3_close(db);
                result.failed = 1;
                result.message = "Refused: could not read live document hashes from yams.db; "
                                 "no chunks deleted";
                return result;
            }
        }
    }

    // Find orphaned chunks
    std::vector<std::pair<std::string, fs::path>> orphanedChunks;
    size_t dirsScanned = 0;
    const auto nowFileTime = fs::file_time_type::clock::now();

    // Conservative latest mtime across pack segments (used for minAge when an object lives in
    // .ypk).
    std::optional<fs::file_time_type> latestPackMtime;
    if (storage && minAge > std::chrono::seconds{0}) {
        latestPackMtime = latestPackSegmentMtime();
    }

    if (storage) {
        for (const auto& fullHash : engineObjectKeys) {
            if (referencedHashes.find(fullHash) != referencedHashes.end()) {
                continue;
            }
            fs::path loosePath;
            if (fullHash.size() > 2) {
                const fs::path candidate = objectsPath / fullHash.substr(0, 2) / fullHash.substr(2);
                std::error_code exEc;
                if (fs::exists(candidate, exEc) && !exEc) {
                    loosePath = candidate;
                }
            }
            if (minAge > std::chrono::seconds{0}) {
                if (!loosePath.empty()) {
                    std::error_code mtimeEc;
                    const auto mtime = fs::last_write_time(loosePath, mtimeEc);
                    if (mtimeEc || mtime + minAge > nowFileTime) {
                        result.skipped++;
                        continue;
                    }
                } else if (!latestPackMtime || *latestPackMtime + minAge > nowFileTime) {
                    result.skipped++;
                    continue;
                }
            }
            orphanedChunks.emplace_back(fullHash, std::move(loosePath));
        }
    } else if (fs::exists(objectsPath)) {
        for (const auto& dirEntry : fs::directory_iterator(objectsPath)) {
            if (!fs::is_directory(dirEntry))
                continue;
            ++dirsScanned;
            // Emit progress every 64 prefix dirs to keep the stream alive
            if (dirsScanned % 64 == 0) {
                emitRepairProgress(progress, "chunks", "repairing", 0, 0, 0, 0, 0,
                                   "Scanning directory " + std::to_string(dirsScanned) + "...");
            }
            std::string dirName = dirEntry.path().filename().string();
            for (const auto& fileEntry : fs::directory_iterator(dirEntry.path())) {
                if (!fs::is_regular_file(fileEntry))
                    continue;
                std::string fn = fileEntry.path().filename().string();
                if (fn.size() > 9 && fn.substr(fn.size() - 9) == ".manifest")
                    continue;
                std::string fullHash = dirName + fn;
                if (referencedHashes.find(fullHash) == referencedHashes.end()) {
                    if (minAge > std::chrono::seconds{0}) {
                        std::error_code mtimeEc;
                        const auto mtime = fileEntry.last_write_time(mtimeEc);
                        if (mtimeEc || mtime + minAge > nowFileTime) {
                            result.skipped++;
                            continue;
                        }
                    }
                    orphanedChunks.push_back({fullHash, fileEntry.path()});
                }
            }
        }
    }

    result.processed = orphanedChunks.size();

    if (orphanedChunks.empty()) {
        result.message = "No orphaned chunks";
        sqlite3_close(db);
        return result;
    }

    if (dryRun) {
        result.skipped += orphanedChunks.size();
        result.message = "Would delete " + std::to_string(orphanedChunks.size()) + " chunks";
        sqlite3_close(db);
        return result;
    }

    // Re-scan any manifest written or updated since the pass started so chunks referenced by a
    // concurrent ingest are never deleted.
    {
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        std::size_t refreshFailures = 0;
        if (storage) {
            auto keysRes = storage->list();
            if (!keysRes) {
                ++refreshFailures;
            } else {
                for (const auto& key : keysRes.value()) {
                    if (key.size() <= 9 || !key.ends_with(".manifest")) {
                        continue;
                    }
                    if (seenManifestKeys.find(key) != seenManifestKeys.end()) {
                        continue;
                    }
                    auto parsed = decodeManifestViaEngine(manifests, key);
                    if (!parsed) {
                        ++refreshFailures;
                        continue;
                    }
                    referencedHashes.insert(parsed.value().fileHash);
                    for (const auto& chunk : parsed.value().chunks) {
                        referencedHashes.insert(chunk.hash);
                    }
                }
            }
        } else {
            const auto refreshCutoff = scanStartTime - std::chrono::seconds{2};
            const auto refreshRecent = [&](const fs::path& root) {
                std::error_code ec;
                if (!fs::exists(root, ec))
                    return;
                for (fs::recursive_directory_iterator it(root, ec), endIt; !ec && it != endIt;
                     it.increment(ec)) {
                    if (!it->is_regular_file(ec) || it->path().extension() != ".manifest")
                        continue;
                    std::error_code mtimeEc;
                    const auto mtime = it->last_write_time(mtimeEc);
                    if (!mtimeEc && mtime < refreshCutoff) {
                        continue;
                    }
                    auto parsed = decodeManifestFile(manifests, it->path());
                    if (!parsed) {
                        ++refreshFailures;
                        continue;
                    }
                    referencedHashes.insert(parsed.value().fileHash);
                    for (const auto& chunk : parsed.value().chunks)
                        referencedHashes.insert(chunk.hash);
                }
                if (ec)
                    ++refreshFailures;
            };
            refreshRecent(cfg_.dataDir / "storage" / "manifests");
            refreshRecent(objectsPath);
        }
        if (refreshFailures > 0) {
            sqlite3_close(db);
            result.failed = refreshFailures;
            result.message = "Refused: " + std::to_string(refreshFailures) +
                             " recent manifest(s) could not be read; no chunks deleted";
            return result;
        }
    }

    sqlite3_stmt* recheckStmt = nullptr;
    const char* recheckSql = "SELECT ref_count FROM block_references WHERE block_hash = ?";
    if (sqlite3_prepare_v2(db, recheckSql, -1, &recheckStmt, nullptr) != SQLITE_OK) {
        sqlite3_close(db);
        result.failed = 1;
        result.message = "Refused: could not prepare refs.db recheck; no chunks deleted";
        return result;
    }

    sqlite3_stmt* delStmt = nullptr;
    const char* delSql = "DELETE FROM block_references WHERE block_hash = ? AND ref_count = 0";
    if (sqlite3_prepare_v2(db, delSql, -1, &delStmt, nullptr) != SQLITE_OK) {
        sqlite3_finalize(recheckStmt);
        sqlite3_close(db);
        result.failed = 1;
        result.message = "Refused: could not prepare refs.db prune; no chunks deleted";
        return result;
    }

    for (const auto& [hash, path] : orphanedChunks) {
        if (referencedHashes.find(hash) != referencedHashes.end()) {
            result.skipped++;
            continue;
        }
        // Serialize re-check, mtime check, unlink, and row prune under BEGIN IMMEDIATE so a
        // concurrent store() committing references on refs.db cannot resurrect this chunk
        // between our ref_count == 0 check and fs::remove(path).
        if (sqlite3_exec(db, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr) != SQLITE_OK) {
            result.failed++;
            continue;
        }
        auto rollbackTxn = [&]() { (void)sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr); };

        sqlite3_reset(recheckStmt);
        sqlite3_clear_bindings(recheckStmt);
        sqlite3_bind_text(recheckStmt, 1, hash.c_str(), static_cast<int>(hash.size()),
                          SQLITE_TRANSIENT);
        const int rc = sqlite3_step(recheckStmt);
        const bool stillReferenced = (rc == SQLITE_ROW && sqlite3_column_int64(recheckStmt, 0) > 0);
        sqlite3_reset(recheckStmt);

        if (stillReferenced) {
            rollbackTxn();
            result.skipped++;
            continue;
        }
        if (rc != SQLITE_ROW && rc != SQLITE_DONE) {
            rollbackTxn();
            result.failed++;
            continue;
        }

        if (minAge > std::chrono::seconds{0}) {
            if (!path.empty()) {
                std::error_code mtimeEc;
                const auto mtime = fs::last_write_time(path, mtimeEc);
                if (mtimeEc || mtime + minAge > fs::file_time_type::clock::now()) {
                    rollbackTxn();
                    result.skipped++;
                    continue;
                }
            } else {
                const auto packMtime = latestPackSegmentMtime();
                if (!packMtime || *packMtime + minAge > fs::file_time_type::clock::now()) {
                    rollbackTxn();
                    result.skipped++;
                    continue;
                }
            }
        }

        bool removed = false;
        if (storage) {
            auto rmRes = storage->remove(hash);
            removed = static_cast<bool>(rmRes) || rmRes.error().code == ErrorCode::ChunkNotFound;
        } else {
            try {
                fs::remove(path);
                removed = true;
            } catch (...) {
                removed = false;
            }
        }
        if (!removed) {
            rollbackTxn();
            result.failed++;
            continue;
        }

        sqlite3_reset(delStmt);
        sqlite3_clear_bindings(delStmt);
        sqlite3_bind_text(delStmt, 1, hash.c_str(), static_cast<int>(hash.size()),
                          SQLITE_TRANSIENT);
        (void)sqlite3_step(delStmt);
        sqlite3_reset(delStmt);

        if (sqlite3_exec(db, "COMMIT", nullptr, nullptr, nullptr) != SQLITE_OK) {
            rollbackTxn();
        }
        result.succeeded++;
    }
    sqlite3_finalize(delStmt);
    sqlite3_finalize(recheckStmt);

    sqlite3_close(db);
    result.message = "Deleted " + std::to_string(result.succeeded) + " chunks";
    return result;
}

RepairOperationResult RepairService::repairBlockReferences(bool dryRun, bool verbose,
                                                           const ProgressFn& progress,
                                                           std::atomic<bool>* cancelRequested,
                                                           RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "block_refs";
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    namespace fs = std::filesystem;
    fs::path objectsPath = cfg_.dataDir / "storage" / "objects";
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";

    const auto contentStore = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    const auto storage = contentStore ? contentStore->getStorageEngine() : nullptr;

    if (!storage && !fs::exists(objectsPath)) {
        result.message = "No objects directory";
        return result;
    }

    // Fail closed if packed storage segments (.ypk) exist and no pack-capable live IStorageEngine
    // is attached.
    if (!storage || !storage->supportsPackedSegments()) {
        std::error_code packEc;
        const fs::path packsDir = cfg_.dataDir / "storage" / "packs";
        if (fs::exists(packsDir, packEc) && fs::is_directory(packsDir, packEc)) {
            for (const auto& entry : fs::directory_iterator(packsDir, packEc)) {
                if (entry.is_regular_file(packEc) && entry.path().extension() == ".ypk") {
                    result.skipped = 1;
                    result.message =
                        "Skipped: packed storage segments (.ypk) present without pack-capable "
                        "storage engine; loose-only block-ref repair disabled";
                    spdlog::info("RepairService: {}", result.message);
                    return result;
                }
            }
        }
    }

    GovernedCorpusScan scan(
        "block_refs", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    const bool refsMissing = !fs::exists(refsDbPath);
    if (refsMissing && dryRun) {
        result.skipped = 1;
        result.message = "refs.db missing; would rebuild from manifests and CAS objects";
        return result;
    }

    yams::storage::BlockRefsRepairOptions options;
    options.dryRun = dryRun;
    options.rebuildIfMissing = true;
    options.manifestsPath = cfg_.dataDir / "storage" / "manifests";
    options.metadataDbPath = cfg_.dataDir / "yams.db";
    options.storageEngine = storage.get();
    options.progress = [&progress](uint64_t processed, uint64_t total) {
        emitRepairProgress(progress, "block_refs", "repairing", processed, total, 0, 0, 0,
                           "Scanning block references");
    };
    options.shouldContinue = [&]() { return scan.shouldContinueRaw(); };

    auto repairResult = yams::storage::repairBlockReferences(objectsPath, refsDbPath, options);
    if (!repairResult && repairResult.error().code == ErrorCode::OperationCancelled) {
        result.message = repairResult.error().message;
        return result;
    }
    if (!repairResult) {
        result.message = "Block refs repair failed: " + repairResult.error().message;
        result.failed = 1;
        return result;
    }

    const auto& stats = repairResult.value();
    result.processed = stats.blocksScanned;
    result.succeeded = stats.blocksUpdated;
    result.skipped = stats.blocksSkipped;
    result.failed = stats.errors;
    if (stats.rebuilt) {
        result.message = "Rebuilt refs.db; scanned " + std::to_string(stats.blocksScanned) +
                         ", updated " + std::to_string(stats.blocksUpdated);
    } else {
        result.message = "Scanned " + std::to_string(stats.blocksScanned) + ", updated " +
                         std::to_string(stats.blocksUpdated);
    }
    return result;
}

RepairOperationResult RepairService::rebuildFts5Index(const RepairRequest& req,
                                                      const ProgressFn& progress,
                                                      std::atomic<bool>* cancelRequested,
                                                      RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "fts5";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    const bool dryRun = req.dryRun;
    const bool force = req.force;

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!store || !meta) {
        result.message = "Store or metadata not available";
        return result;
    }

    GovernedCorpusScan scan("fts5", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto customExtractors = ctx_.getContentExtractors
                                ? ctx_.getContentExtractors()
                                : std::vector<std::shared_ptr<extraction::IContentExtractor>>{};

    // Pre-load all FTS5 rowids so the incremental skip check below is O(1)
    // per document instead of one SQL round-trip each.
    std::unordered_set<int64_t> ftsRowIds;
    if (!force) {
        auto ftsResult = meta->getFts5IndexedRowIdSet();
        if (ftsResult)
            ftsRowIds = std::move(ftsResult.value());
    }

    const RepairBudget budget{std::max<std::size_t>(1, maxBatch_.load()),
                              std::chrono::milliseconds(250)};
    std::int64_t cursorDocumentId = 0;
    std::size_t docsSeen = 0;
    bool finished = false;

    // Cursor pagination avoids materializing the full corpus and gives the daemon
    // regular scheduling/progress boundaries during large FTS5 repairs.
    emitRepairProgress(
        progress, "fts5", "repairing", 0, 0, 0, 0, 0,
        "Rebuilding FTS5 index in slices (batch=" + std::to_string(budget.maxDocuments) + ")");

    while (!finished) {
        if (isCanceled()) {
            metaFacade.flush();
            result.message =
                "FTS5 rebuild canceled after scanning " + std::to_string(docsSeen) + " documents";
            return result;
        }
        if (docsSeen > 0 && !scan.checkContinue(result, docsSeen)) {
            metaFacade.flush();
            return result;
        }

        RepairSlice slice;
        slice.cursorDocumentId = cursorDocumentId;

        while (!slice.exhausted(budget)) {
            metadata::DocumentQueryOptions opts;
            opts.idGreaterThan = cursorDocumentId;
            opts.orderByIdAsc = true;
            const auto remaining = budget.maxDocuments > slice.processed
                                       ? budget.maxDocuments - slice.processed
                                       : std::size_t{1};
            opts.limit = static_cast<int>(std::min<std::size_t>(remaining, 1024));

            auto docs = meta->queryDocuments(opts);
            if (!docs) {
                result.message = "Failed to enumerate after document id " +
                                 std::to_string(cursorDocumentId) + ": " + docs.error().message;
                result.failed++;
                return result;
            }
            if (docs.value().empty()) {
                finished = true;
                break;
            }

            std::vector<int64_t> successDocIds;
            successDocIds.reserve(docs.value().size());
            for (const auto& d : docs.value()) {
                if (d.extractionStatus == metadata::ExtractionStatus::Success) {
                    successDocIds.push_back(d.id);
                }
            }
            auto hasContentBatchRes = meta->batchHasContent(successDocIds);
            const auto* hasContentSet = hasContentBatchRes ? &hasContentBatchRes.value() : nullptr;

            bool brokeEarly = false;
            for (const auto& d : docs.value()) {
                if (isCanceled()) {
                    result.message = "FTS5 rebuild canceled after scanning " +
                                     std::to_string(docsSeen) + " documents";
                    return result;
                }

                cursorDocumentId = std::max(cursorDocumentId, d.id);
                slice.cursorDocumentId = cursorDocumentId;
                ++slice.processed;
                ++docsSeen;
                ++result.processed;

                // Emit progress frequently so the streaming layer has events to send
                // (prevents client read timeouts during large rebuilds).
                if (docsSeen % 25 == 0) {
                    emitRepairProgress(progress, "fts5", "repairing", docsSeen, 0, result.succeeded,
                                       result.failed, result.skipped,
                                       "Rebuilding FTS5 index (scanned " +
                                           std::to_string(docsSeen) + ")");
                }

                auto extractionStatus = d.extractionStatus;
                bool successHasContent = false;
                if (extractionStatus == metadata::ExtractionStatus::Success) {
                    if (hasContentSet != nullptr) {
                        successHasContent = hasContentSet->contains(d.id);
                    } else {
                        auto contentRes = meta->getContent(d.id);
                        successHasContent = contentRes && contentRes.value().has_value();
                    }
                    if (!successHasContent) {
                        if (!dryRun) {
                            metaFacade.updateExtractionStatus(
                                d.id, false, metadata::ExtractionStatus::Pending,
                                "Missing content row; reset by repair");
                        }
                        extractionStatus = metadata::ExtractionStatus::Pending;
                    }
                }

                const std::string extension = normalizedRepairExtension(d);

                // Re-detect MIME for unhelpful or clearly wrong types.
                std::string effectiveMime = d.mimeType;
                if (shouldRedetectMime(d)) {
                    effectiveMime = bestEffortMimeForDocument(d, store);
                    if (!dryRun && effectiveMime != d.mimeType) {
                        auto updated = d;
                        updated.mimeType = effectiveMime;
                        metadata::MetadataOpScope opScope("repair_mime_update");
                        (void)meta->updateDocument(updated);
                    }
                }

                if (dryRun) {
                    result.skipped++;
                    continue;
                }

                // Incremental mode: skip documents that already have successful extraction
                // with a valid content row AND a matching FTS5 index entry. Use --force to
                // unconditionally rebuild everything.
                if (!force && extractionStatus == metadata::ExtractionStatus::Success &&
                    successHasContent && ftsRowIds.count(d.id)) {
                    result.skipped++;
                    continue;
                }

                try {
                    auto extractedOpt = yams::extraction::util::extractDocumentText(
                        store, d.sha256Hash, effectiveMime, extension, customExtractors);
                    if (extractedOpt && !extractedOpt->empty()) {
                        metaFacade.updateExtractionStatus(d.id, false,
                                                          metadata::ExtractionStatus::Pending,
                                                          "repair fts5 processing");

                        metadata::DocumentContent content;
                        content.documentId = d.id;
                        if (extractedOpt->size() > kMaxTextToPersistInMetadataBytes) {
                            content.contentText =
                                extractedOpt->substr(0, kMaxTextToPersistInMetadataBytes);
                        } else {
                            content.contentText = *extractedOpt;
                        }
                        content.extractionMethod = "repair";
                        auto contentResult = meta->insertContent(content);

                        // Cap text for FTS5 indexing too — SQLite cannot bind strings > ~2 GB
                        // and very large documents cause "string or blob too big" errors.
                        const auto& textForIndex =
                            (extractedOpt->size() > kMaxTextToPersistInMetadataBytes)
                                ? content.contentText
                                : *extractedOpt;
                        auto ir = meta->indexDocumentContent(d.id, d.fileName, textForIndex,
                                                             effectiveMime);

                        if (ir && contentResult) {
                            metaFacade.updateExtractionStatus(
                                d.id, true, metadata::ExtractionStatus::Success, "");
                            result.succeeded++;
                        } else {
                            static const std::string kUnknownFailure = "unknown";
                            const std::string& failMsg =
                                !contentResult ? contentResult.error().message
                                               : (!ir ? ir.error().message : kUnknownFailure);
                            metaFacade.updateExtractionStatus(
                                d.id, false, metadata::ExtractionStatus::Failed, failMsg);
                            result.failed++;
                        }
                    } else {
                        metaFacade.updateExtractionStatus(d.id, false,
                                                          metadata::ExtractionStatus::Skipped,
                                                          "No extractable text");
                        result.skipped++;
                    }
                } catch (const std::exception& e) {
                    metaFacade.updateExtractionStatus(d.id, false,
                                                      metadata::ExtractionStatus::Failed, e.what());
                    result.failed++;
                }

                if (slice.exhausted(budget)) {
                    brokeEarly = true;
                    break;
                }
            }

            if (!brokeEarly && docs.value().size() < static_cast<std::size_t>(opts.limit)) {
                finished = true;
                break;
            }
        }

        if (progress && slice.processed > 0) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "fts5";
            ev.processed = docsSeen;
            ev.total = 0;
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            ev.skipped = result.skipped;
            ev.message = "Completed FTS5 repair slice through document id " +
                         std::to_string(slice.cursorDocumentId);
            progress(ev);
        }
        std::this_thread::yield();
    }

    result.message = "FTS5 rebuild: " + std::to_string(result.succeeded) + " ok, " +
                     std::to_string(result.failed) + " failed, " + std::to_string(result.skipped) +
                     " skipped";
    if (!dryRun) {
        metaFacade.flush();
    }
    return result;
}

namespace {
// Without an adopted provider every queued job is marked failed by the embedding service and no
// vector is written. Returns the message to report instead of queueing; a host that supplies no
// provider getter has no provider either.
std::optional<std::string> embeddingProviderUnavailable(const RepairServiceContext& ctx,
                                                        std::size_t documents) {
    std::shared_ptr<IModelProvider> provider;
    if (ctx.getModelProvider) {
        try {
            provider = ctx.getModelProvider();
        } catch (const std::exception& e) {
            spdlog::debug("RepairService: getModelProvider failed: {}", e.what());
        } catch (...) {
            spdlog::debug("RepairService: getModelProvider failed");
        }
    }
    if (provider && provider->isAvailable()) {
        return std::nullopt;
    }
    std::string message = "No embedding provider is available; " + std::to_string(documents) +
                          " documents were not embedded. Check [embeddings] backend/enable and "
                          "[daemon] enable/auto_load_plugins, then `yams daemon status -d`.";
    spdlog::warn("RepairService: {}", message);
    return message;
}

struct PreparedEmbeddingRepair {
    RepairOperationResult result;
    std::shared_ptr<metadata::IMetadataRepository> meta;
    std::vector<std::string> hashes;
    std::string modelName;
    bool ready{false};
};

std::string resolveEmbeddingRepairModelName(const RepairServiceContext& ctx,
                                            const std::string& requestedModel) {
    std::string modelName = requestedModel;
    auto tryResolve = [&](const char* label, const std::function<std::string()>& fn) {
        if (!modelName.empty() || !fn) {
            return;
        }
        try {
            modelName = fn();
        } catch (const std::exception& e) {
            spdlog::debug("RepairService: {} failed: {}", label, e.what());
        } catch (...) {
            spdlog::debug("RepairService: {} failed", label);
        }
    };
    tryResolve("resolvePreferredModel", ctx.resolvePreferredModel);
    tryResolve("getEmbeddingModelName", ctx.getEmbeddingModelName);
    return modelName;
}

PreparedEmbeddingRepair prepareEmbeddingRepairCandidates(const RepairServiceContext& ctx,
                                                         const RepairRequest& req,
                                                         const RepairService::ProgressFn& progress,
                                                         const std::function<bool()>& isCanceled,
                                                         const char* logTag) {
    PreparedEmbeddingRepair prepared;
    prepared.result.operation = "embeddings";

    prepared.meta = ctx.getMetadataRepo ? ctx.getMetadataRepo() : nullptr;
    if (!prepared.meta) {
        prepared.result.message = "Metadata not available";
        return prepared;
    }

    emitRepairProgress(progress, "embeddings", "repairing", 0, 0, 0, 0, 0,
                       "Scanning metadata candidates for missing embeddings");

    auto candidateScanResult =
        yams::repair::selectEmbeddingRepairCandidates(*prepared.meta, req.includeMime, req.force);
    if (!candidateScanResult) {
        prepared.result.message = "Failed to query";
        return prepared;
    }
    auto candidateScan = std::move(candidateScanResult.value());
    prepared.hashes = std::move(candidateScan.documentHashes);

    spdlog::info("RepairService::{} candidates: scanned={} eligible={} "
                 "eligible_by_mime={} eligible_by_extracted_text={} excluded_samples=[{}] "
                 "force={} missing_only_query={}",
                 logTag, candidateScan.documentsScanned, prepared.hashes.size(),
                 candidateScan.eligibleByMime, candidateScan.eligibleByExtractedText,
                 candidateScan.excludedSamples.size(), req.force ? 1 : 0, req.force ? 0 : 1);

    emitRepairProgress(progress, "embeddings", "repairing", 0, prepared.hashes.size(), 0, 0, 0,
                       "Found " + std::to_string(prepared.hashes.size()) +
                           " eligible documents missing embeddings");

    prepared.result.processed = prepared.hashes.size();
    prepared.result.skipped = 0;

    if (prepared.hashes.empty()) {
        prepared.result.message = "No eligible documents";
        return prepared;
    }

    if (req.dryRun) {
        prepared.result.skipped += prepared.hashes.size();
        prepared.result.message =
            "Would generate embeddings for " + std::to_string(prepared.hashes.size()) + " docs";
        return prepared;
    }

    prepared.modelName = resolveEmbeddingRepairModelName(ctx, req.embeddingModel);
    if (req.foreground && prepared.modelName.empty()) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = "No embedding model configured";
        return prepared;
    }
    if (auto unavailable = embeddingProviderUnavailable(ctx, prepared.hashes.size())) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = std::move(*unavailable);
        return prepared;
    }
    if (isCanceled()) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = "Repair canceled";
        return prepared;
    }

    prepared.ready = true;
    return prepared;
}
} // namespace

boost::asio::awaitable<RepairOperationResult>
RepairService::generateMissingEmbeddingsAsync(const RepairRequest& req, const ProgressFn& progress,
                                              std::atomic<bool>* cancelRequested,
                                              RepairScanGovernance governance) {
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }
    {
        RepairOperationResult entryResult;
        entryResult.operation = "embeddings";
        GovernedCorpusScan scan(
            "embeddings", [this] { return isShuttingDown(); }, governance, progress);
        if (!scan.admit(entryResult)) {
            co_return entryResult;
        }
    }
    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto prepared = prepareEmbeddingRepairCandidates(ctx_, req, progress, isCanceled,
                                                     "generateMissingEmbeddingsAsync");
    if (!prepared.ready) {
        co_return prepared.result;
    }
    auto& result = prepared.result;
    auto& meta = prepared.meta;
    const auto& hashes = prepared.hashes;
    const auto& modelName = prepared.modelName;

    const uint32_t embedCap = TuneAdvisor::embedJobChannelCapacity();
    auto embedQ = InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", embedCap);
    const std::size_t batchSize = std::max<std::size_t>(1u, maxBatch_.load());
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);

    for (std::size_t i = 0; i < hashes.size(); i += batchSize) {
        if (isCanceled()) {
            result.failed += (hashes.size() - i);
            result.message = "Repair canceled";
            co_return result;
        }

        const std::size_t end = std::min(i + batchSize, hashes.size());
        std::vector<std::string> batch(hashes.begin() + static_cast<std::ptrdiff_t>(i),
                                       hashes.begin() + static_cast<std::ptrdiff_t>(end));
        const std::size_t batchIndex = (i / batchSize) + 1;
        const std::size_t totalBatches = (hashes.size() + batchSize - 1) / batchSize;

        submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Processing,
                                 "RepairService::executeBatch/processing");

        InternalEventBus::EmbedJob job{batch,
                                       static_cast<uint32_t>(batch.size()),
                                       !req.force,
                                       modelName,
                                       std::vector<InternalEventBus::EmbedPreparedDoc>{},
                                       nullptr};
        // Batch semantic graph maintenance outside the per-job embedding hot path.
        // Per-job corpus scans cause large transient heap spikes during repair.
        job.updateSemanticGraph = false;
        // Nobody waits for these jobs here, so the embedding service counts what they commit.
        // The foreground path below adds its own results and must not set this.
        job.fromRepair = true;

        const std::string jobLabel =
            "embed batch " + std::to_string(batchIndex) + "/" + std::to_string(totalBatches);
        const bool queued = co_await queueWithBackoff(
            embedQ, std::move(job), timer, shutdownState_ ? shutdownState_->running : running_,
            jobLabel, batch.size(), 50, 1000, isCanceled);
        if (!queued) {
            submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Pending,
                                     "RepairService::executeBatch/rollback");
            InternalEventBus::instance().incEmbedDropped(batch.size());
            if (isCanceled()) {
                result.failed += (hashes.size() - i);
                result.message = "Repair canceled";
                co_return result;
            }
            result.failed += batch.size();
            continue;
        }

        InternalEventBus::instance().incEmbedQueued(batch.size());
        TuningManager::notifyWakeup();
        result.succeeded += batch.size();
        result.processed = result.succeeded + result.failed + result.skipped;

        emitRepairProgress(progress, "embeddings", "repairing", std::min(end, hashes.size()),
                           hashes.size(), result.succeeded, result.failed, result.skipped,
                           "queued daemon embed batch " + std::to_string(batchIndex) + "/" +
                               std::to_string(totalBatches));
    }

    result.message = "Queued " + std::to_string(result.succeeded) + " docs for embedding";
    co_return result;
}

RepairOperationResult RepairService::generateMissingEmbeddings(const RepairRequest& req,
                                                               const ProgressFn& progress,
                                                               std::atomic<bool>* cancelRequested,
                                                               RepairScanGovernance governance) {
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }
    if (!req.foreground) {
        boost::asio::io_context io;
        auto fut = boost::asio::co_spawn(
            io, generateMissingEmbeddingsAsync(req, progress, cancelRequested, governance),
            boost::asio::use_future);
        io.run();
        return fut.get();
    }
    {
        RepairOperationResult entryResult;
        entryResult.operation = "embeddings";
        GovernedCorpusScan scan(
            "embeddings", [this] { return isShuttingDown(); }, governance, progress);
        if (!scan.admit(entryResult)) {
            return entryResult;
        }
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto prepared = prepareEmbeddingRepairCandidates(ctx_, req, progress, isCanceled,
                                                     "generateMissingEmbeddings");
    if (!prepared.ready) {
        return prepared.result;
    }
    auto& result = prepared.result;
    auto& meta = prepared.meta;
    const auto& hashes = prepared.hashes;
    const auto& modelName = prepared.modelName;

    const uint32_t embedCap = TuneAdvisor::embedJobChannelCapacity();
    auto embedQ = InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", embedCap);

    const std::size_t batchSize = std::max<std::size_t>(1u, maxBatch_.load());
    const std::size_t totalDocs = hashes.size();
    const std::size_t totalBatches = (hashes.size() + batchSize - 1) / batchSize;
    std::size_t completedDocs = 0;
    std::size_t failedDocs = 0;
    std::size_t skippedDocs = 0;

    for (std::size_t i = 0; i < hashes.size(); i += batchSize) {
        if (isCanceled()) {
            result.failed += (hashes.size() - i);
            result.message = "Repair canceled";
            return result;
        }

        const std::size_t end = std::min(i + batchSize, hashes.size());
        std::vector<std::string> batch(hashes.begin() + static_cast<std::ptrdiff_t>(i),
                                       hashes.begin() + static_cast<std::ptrdiff_t>(end));
        const std::size_t batchIndex = i / batchSize;

        submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Processing,
                                 "RepairService::executeBatchMonitored/processing");

        auto monitor = std::make_shared<InternalEventBus::EmbedJobMonitor>();
        monitor->totalDocs = batch.size();
        monitor->phase = "queued";
        monitor->detail = "queued daemon embed batch";

        InternalEventBus::EmbedJob job{batch,
                                       static_cast<uint32_t>(batch.size()),
                                       !req.force,
                                       modelName,
                                       std::vector<InternalEventBus::EmbedPreparedDoc>{},
                                       monitor};
        // Batch semantic graph maintenance outside the per-job embedding hot path.
        // Per-job corpus scans cause large transient heap spikes during repair.
        job.updateSemanticGraph = false;

        auto isStopping = [&]() {
            return isCanceled() ||
                   (shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire));
        };

        int retries = 0;
        bool pushed = false;
        while (!pushed && retries < 20 && !isStopping()) {
            pushed = embedQ->try_push(job);
            if (!pushed) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(50 * (1 << std::min(retries, 5))));
                retries++;
            }
        }

        if (!pushed) {
            failedDocs += batch.size();
            result.failed += batch.size();
            submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Pending,
                                     "RepairService::executeBatchMonitored/rollback");
            InternalEventBus::instance().incEmbedDropped();
            if (isStopping()) {
                result.message = "Repair canceled";
                return result;
            }
            continue;
        }

        InternalEventBus::instance().incEmbedQueued();
        TuningManager::notifyWakeup();

        std::size_t lastReportedProcessed = static_cast<std::size_t>(-1);
        auto lastReport = std::chrono::steady_clock::time_point{};
        while (true) {
            if (isStopping()) {
                monitor->cancelRequested.store(true, std::memory_order_relaxed);
                monitor->cv.notify_all();
                result.message = "Repair canceled";
                return result;
            }

            std::size_t batchCompleted = 0;
            std::size_t batchFailed = 0;
            std::size_t batchSkipped = 0;
            std::size_t batchProcessed = 0;
            std::string batchPhase = "queued";
            std::string batchDetail;
            bool batchDone = false;
            {
                std::unique_lock<std::mutex> lk(monitor->mutex);
                monitor->cv.wait_for(lk, std::chrono::milliseconds(250));
                batchCompleted = static_cast<std::size_t>(monitor->succeededDocs);
                batchFailed = static_cast<std::size_t>(monitor->failedDocs);
                batchSkipped = static_cast<std::size_t>(monitor->skippedDocs);
                batchProcessed = static_cast<std::size_t>(monitor->processedDocs);
                batchPhase = monitor->phase;
                batchDetail = monitor->detail;
                batchDone = monitor->done;
            }

            const auto now = std::chrono::steady_clock::now();
            if (progress && (batchProcessed != lastReportedProcessed ||
                             lastReport.time_since_epoch().count() == 0 ||
                             (now - lastReport) >= std::chrono::seconds(1))) {
                RepairEvent ev;
                ev.phase = "repairing";
                ev.operation = "embeddings";
                ev.processed = completedDocs + failedDocs + skippedDocs + batchProcessed;
                ev.total = totalDocs;
                ev.succeeded = completedDocs + batchCompleted;
                ev.failed = failedDocs + batchFailed;
                ev.skipped = skippedDocs + batchSkipped;
                if (batchDone) {
                    ev.message = "completed daemon embed batch " + std::to_string(batchIndex + 1) +
                                 "/" + std::to_string(totalBatches);
                } else {
                    ev.message = "daemon embed batch " + std::to_string(batchIndex + 1) + "/" +
                                 std::to_string(totalBatches) + " phase=" + batchPhase;
                    if (!batchDetail.empty()) {
                        ev.message += " " + batchDetail;
                    }
                }
                progress(ev);
                lastReportedProcessed = batchProcessed;
                lastReport = now;
            }

            if (batchDone) {
                completedDocs += batchCompleted;
                failedDocs += batchFailed;
                skippedDocs += batchSkipped;
                result.processed = completedDocs + failedDocs + skippedDocs;
                result.succeeded = completedDocs;
                result.failed = failedDocs;
                result.skipped = skippedDocs;
                break;
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
    }

    // No explicit finalize needed — the coordinator manages the bulk window.
    if (req.repairTopology && result.succeeded > 0 && ctx_.rebuildSemanticNeighborGraph) {
        auto semanticResult =
            ctx_.rebuildSemanticNeighborGraph("repair_service.embedding_batch", modelName);
        if (!semanticResult) {
            spdlog::warn("RepairService: deferred semantic neighbor rebuild failed: {}",
                         semanticResult.error().message);
        } else if (progress) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "embeddings";
            ev.processed = result.processed;
            ev.total = totalDocs;
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            ev.skipped = result.skipped;
            ev.message =
                "rebuilt semantic neighbor graph edges=" + std::to_string(semanticResult.value());
            progress(ev);
        }
    }
    result.message = "Generated " + std::to_string(result.succeeded) + " embeddings";
    if (result.skipped > 0 || result.failed > 0) {
        result.message += ", skipped=" + std::to_string(result.skipped) +
                          ", failed=" + std::to_string(result.failed);
    }
    if (state_) {
        // Add, not overwrite: background repair counts into the same field.
        state_->stats.repairEmbeddingsGenerated.fetch_add(result.succeeded,
                                                          std::memory_order_relaxed);
        state_->stats.repairEmbeddingsSkipped.store(result.skipped, std::memory_order_relaxed);
        state_->stats.repairFailedOperations.store(result.failed, std::memory_order_relaxed);
    }
    return result;
}

RepairOperationResult RepairService::repairP2pWatermark(const RepairRequest& req,
                                                        const ProgressFn& progress) {
    YAMS_ZONE_SCOPED_N("RepairSvc::repairP2pWatermark");
    RepairOperationResult result;
    result.operation = "p2p";
    if (!ctx_.repairP2pWatermark) {
        result.message = "Direct P2P watermark repair is unavailable in this runtime";
        result.skipped = 1;
        return result;
    }

    auto repair = ctx_.repairP2pWatermark(req.dryRun, req.force);
    if (!repair) {
        result.processed = 1;
        result.failed = 1;
        result.message = repair.error().message;
        return result;
    }

    const auto& outcome = repair.value();
    result.processed = 1;
    if (outcome.repaired) {
        result.succeeded = 1;
    } else {
        result.skipped = 1;
    }
    result.message = outcome.message;
    if (progress) {
        RepairEvent ev;
        ev.phase = outcome.repaired ? "completed" : "checked";
        ev.operation = "p2p";
        ev.processed = result.processed;
        ev.total = 1;
        ev.succeeded = result.succeeded;
        ev.failed = result.failed;
        ev.skipped = result.skipped;
        ev.message = outcome.message;
        progress(ev);
    }
    return result;
}

RepairOperationResult RepairService::optimizeDatabase(bool dryRun, bool verbose,
                                                      ProgressFn progress,
                                                      std::atomic<bool>* cancelRequested) {
    (void)verbose;
    RepairOperationResult result;
    result.operation = "optimize";

    namespace fs = std::filesystem;
    fs::path dbPath = cfg_.dataDir / "yams.db";
    fs::path vecDbPath = cfg_.dataDir / "vectors.db";
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";

    int dbCount = 0;
    if (fs::exists(dbPath))
        dbCount++;
    if (fs::exists(vecDbPath))
        dbCount++;
    if (fs::exists(refsDbPath))
        dbCount++;

    if (dbCount == 0) {
        result.message = "No databases found";
        return result;
    }

    result.processed = dbCount;

    if (dryRun) {
        result.skipped = dbCount;
        result.message = "Would optimize " + std::to_string(dbCount) + " database(s)";
        return result;
    }

    int succeeded = 0;
    std::string failMsg;

    // Helper: run live-safe SQLite maintenance for a single database.
    //
    // Avoid VACUUM here. `repair` runs inside the daemon while the same process owns long-lived
    // metadata/vector connections. Keep daemon repair maintenance bounded: checkpoint
    // opportunistically and let SQLite's PRAGMA optimize choose cheap work.
    auto emitOpt = [&](const char* label, std::string message) {
        emitRepairProgress(progress, "optimize", "repairing", result.processed, 0, succeeded,
                           result.failed, 0, std::string(label) + ": " + std::move(message));
    };

    auto optimizeOne = [&](const fs::path& path, const char* label) {
        SqliteMaintenanceHandle conn;
        if (!conn.open(path, label, failMsg)) {
            return false;
        }
        emitOpt(label, "checkpointing WAL");
        conn.checkpointWalPassive(label);
        emitOpt(label, "running PRAGMA optimize");
        const bool ok = conn.runPragmaOptimize(label, failMsg);
        if (ok) {
            emitOpt(label, "optimized");
        }
        return ok;
    };

    auto optimizeRefsDb = [&](const fs::path& path) {
        constexpr const char* label = "storage/refs.db";
        SqliteMaintenanceHandle conn;
        if (!conn.open(path, label, failMsg)) {
            return false;
        }
        auto execSql = [&](const char* sql, bool recordFailure = true,
                           const char* errLabel = nullptr) {
            return conn.exec(sql, label, failMsg, recordFailure, errLabel);
        };

        // 1. Prune bloated ref_audit_log and committed ref_transaction_ops/ref_transactions
        //    via DROP+CREATE inside a transaction (never DELETE over millions of rows).
        const bool hasAuditLog = conn.tableExists("ref_audit_log");
        const bool hasTxns = conn.tableExists("ref_transactions");
        const bool hasTxnOps = conn.tableExists("ref_transaction_ops");

        const bool preHasAudit =
            hasAuditLog && conn.hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1");
        const bool preHasTxns = hasTxns && conn.hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
        const bool preHasOps =
            hasTxnOps && conn.hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
        const bool preHasPending =
            preHasTxns &&
            conn.hasAnyRow("SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");

        bool pruneOk = true;
        if (preHasAudit || (!preHasPending && (preHasTxns || preHasOps))) {
            emitOpt(label, "pruning audit and transaction logs");
            const bool fkWasOn = conn.queryInt64("PRAGMA foreign_keys").value_or(1) != 0;
            struct ForeignKeysRestore {
                sqlite3* handle;
                bool restore;
                ~ForeignKeysRestore() {
                    if (restore && handle) {
                        sqlite3_exec(handle, "PRAGMA foreign_keys = ON", nullptr, nullptr, nullptr);
                    }
                }
            } fkRestore{conn.get(), fkWasOn};

            if (fkWasOn) {
                execSql("PRAGMA foreign_keys = OFF", false);
            }

            if (execSql("BEGIN IMMEDIATE", true, "begin prune transaction")) {
                bool prunedAudit = false;
                bool prunedTxns = false;

                if (hasAuditLog && conn.hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1")) {
                    pruneOk = execSql(
                        R"(
                            DROP TABLE IF EXISTS ref_audit_log;
                            CREATE TABLE ref_audit_log (
                                log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                timestamp INTEGER NOT NULL,
                                operation TEXT NOT NULL,
                                block_hash TEXT,
                                old_value INTEGER,
                                new_value INTEGER,
                                transaction_id INTEGER,
                                details TEXT
                            );
                            CREATE INDEX IF NOT EXISTS idx_audit_timestamp
                                ON ref_audit_log(timestamp);
                            CREATE INDEX IF NOT EXISTS idx_audit_block
                                ON ref_audit_log(block_hash);
                        )",
                        true, "prune ref_audit_log");
                    prunedAudit = pruneOk;
                }

                if (pruneOk && (hasTxns || hasTxnOps)) {
                    const bool txnNonEmpty =
                        hasTxns && conn.hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
                    const bool opsNonEmpty =
                        hasTxnOps && conn.hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
                    const bool hasPending =
                        txnNonEmpty &&
                        conn.hasAnyRow(
                            "SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");
                    if (!hasPending && (txnNonEmpty || opsNonEmpty)) {
                        pruneOk = execSql(
                            R"(
                                DROP TABLE IF EXISTS ref_transaction_ops;
                                DROP TABLE IF EXISTS ref_transactions;
                                CREATE TABLE ref_transactions (
                                    transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                    start_timestamp INTEGER NOT NULL,
                                    commit_timestamp INTEGER,
                                    state TEXT NOT NULL DEFAULT 'PENDING',
                                    description TEXT,
                                    CHECK (state IN ('PENDING', 'COMMITTED', 'ROLLED_BACK'))
                                );
                                CREATE TABLE ref_transaction_ops (
                                    op_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                    transaction_id INTEGER NOT NULL,
                                    block_hash TEXT NOT NULL,
                                    operation TEXT NOT NULL,
                                    delta INTEGER NOT NULL DEFAULT 1,
                                    block_size INTEGER,
                                    timestamp INTEGER NOT NULL,
                                    FOREIGN KEY (transaction_id)
                                        REFERENCES ref_transactions(transaction_id),
                                    CHECK (operation IN ('INCREMENT', 'DECREMENT')),
                                    CHECK (delta > 0)
                                );
                                CREATE INDEX IF NOT EXISTS idx_transaction_ops
                                    ON ref_transaction_ops(transaction_id);
                            )",
                            true, "prune ref_transactions/ref_transaction_ops");
                        prunedTxns = pruneOk;
                    }
                }

                if (pruneOk && execSql("COMMIT", true, "commit prune transaction")) {
                    spdlog::info("[Optimize] {} pruned audit_log={} transaction_logs={}", label,
                                 prunedAudit, prunedTxns);
                } else {
                    if (sqlite3_get_autocommit(conn.get()) == 0) {
                        sqlite3_exec(conn.get(), "ROLLBACK", nullptr, nullptr, nullptr);
                    }
                    pruneOk = false;
                }
            } else {
                pruneOk = false;
            }
        }

        // 2. Reclaim freed space: incremental_vacuum when auto_vacuum == INCREMENTAL (2);
        //    otherwise upgrade to INCREMENTAL + VACUUM when shouldVacuumSqlite & space checks pass.
        const auto autoVacuum = conn.queryInt64("PRAGMA auto_vacuum").value_or(0);
        if (autoVacuum == 2) {
            emitOpt(label, "reclaiming free pages (incremental_vacuum)");
            execSql("PRAGMA incremental_vacuum(4096)", false);
            execSql("PRAGMA wal_checkpoint(TRUNCATE)", false);
            spdlog::info("[Optimize] {} incremental_vacuum + WAL truncate completed", label);
        } else {
            std::error_code sizeEc;
            const auto fileBytes = static_cast<std::uint64_t>(fs::file_size(path, sizeEc));
            const auto pageCount = conn.queryInt64("PRAGMA page_count");
            const auto freePageCount = conn.queryInt64("PRAGMA freelist_count");
            const auto pageSize = conn.queryInt64("PRAGMA page_size");
            const bool canCheckVacuum = !sizeEc && pageCount && freePageCount && pageSize &&
                                        *pageCount > 0 && *freePageCount >= 0 && *pageSize > 0;
            bool vacuumed = false;
            if (canCheckVacuum &&
                shouldVacuumSqlite(fileBytes, static_cast<std::uint64_t>(*pageCount),
                                   static_cast<std::uint64_t>(*freePageCount),
                                   static_cast<std::uint64_t>(*pageSize))) {
                std::error_code spaceEc;
                const auto dirSpace = fs::space(path.parent_path(), spaceEc);
                const std::uint64_t availableBytes =
                    spaceEc ? 0 : static_cast<std::uint64_t>(dirSpace.available);
                const std::uint64_t liveBytes =
                    static_cast<std::uint64_t>(*pageCount - *freePageCount) *
                    static_cast<std::uint64_t>(*pageSize);
                std::error_code tempEc;
                const auto tempDir = fs::temp_directory_path(tempEc);
                const auto tempSpace = tempEc ? dirSpace : fs::space(tempDir, tempEc);
                const std::uint64_t tempAvailable =
                    tempEc ? availableBytes : static_cast<std::uint64_t>(tempSpace.available);

                if (hasSpaceForSqliteVacuum(fileBytes, availableBytes) &&
                    tempAvailable > liveBytes) {
                    emitOpt(label, "enabling incremental auto_vacuum and compacting");
                    execSql("PRAGMA temp_store = FILE", false);
                    execSql("PRAGMA auto_vacuum = INCREMENTAL", false);

                    bool aborted = false;
                    const auto shouldAbort = [this, cancelRequested]() {
                        return (cancelRequested &&
                                cancelRequested->load(std::memory_order_relaxed)) ||
                               (shutdownState_ &&
                                !shutdownState_->running.load(std::memory_order_acquire));
                    };
                    struct AbortContext {
                        const decltype(shouldAbort)* shouldAbortFn;
                        bool* abortedFlag;
                    } abortCtx{&shouldAbort, &aborted};

                    sqlite3_progress_handler(
                        conn.get(), 1000,
                        [](void* raw) -> int {
                            auto* ctx = static_cast<AbortContext*>(raw);
                            if ((*ctx->shouldAbortFn)()) {
                                *ctx->abortedFlag = true;
                                return 1;
                            }
                            return 0;
                        },
                        &abortCtx);

                    char* errMsg = nullptr;
                    const int rc = sqlite3_exec(conn.get(), "VACUUM", nullptr, nullptr, &errMsg);
                    sqlite3_progress_handler(conn.get(), 0, nullptr, nullptr);
                    if (rc == SQLITE_OK) {
                        vacuumed = true;
                        execSql("PRAGMA wal_checkpoint(TRUNCATE)", false);
                        spdlog::info("[Optimize] {} upgraded to auto_vacuum=INCREMENTAL and "
                                     "compacted",
                                     label);
                    } else {
                        std::string error = errMsg ? errMsg : sqlite3_errmsg(conn.get());
                        sqlite3_free(errMsg);
                        if (aborted || rc == SQLITE_INTERRUPT) {
                            spdlog::info("[Optimize] {} VACUUM interrupted by cancellation", label);
                        } else {
                            spdlog::warn("[Optimize] {} VACUUM skipped/failed: {}", label, error);
                        }
                    }
                } else {
                    spdlog::info("[Optimize] {} skipping VACUUM: insufficient free disk space",
                                 label);
                }
            }
            if (!vacuumed) {
                emitOpt(label, "checkpointing WAL");
                conn.checkpointWalPassive(label);
            }
        }

        emitOpt(label, "running PRAGMA optimize");
        const bool ok = pruneOk && conn.runPragmaOptimize(label, failMsg);
        if (ok) {
            emitOpt(label, "optimized");
        }
        return ok;
    };

    if (fs::exists(dbPath)) {
        if (auto metaRepo = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr) {
            emitOpt("yams.db", "compressing legacy document_content rows");
            const auto shouldCancel = [this, cancelRequested]() {
                return (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) ||
                       (shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire));
            };
            auto compressRes = metaRepo->compressUncompressedContent(500, shouldCancel);
            if (!compressRes) {
                spdlog::warn("[Optimize] yams.db content compression backfill failed: {}",
                             compressRes.error().message);
            } else if (compressRes.value().rowsCompressed > 0) {
                const auto& st = compressRes.value();
                spdlog::info("[Optimize] yams.db compressed {}/{} legacy document_content rows "
                             "({} -> {} bytes, cancelled={})",
                             st.rowsCompressed, st.rowsScanned, st.bytesBefore, st.bytesAfter,
                             st.cancelled);
            }
        }
        if (optimizeOne(dbPath, "yams.db")) {
            succeeded++;
        }
    }
    if (fs::exists(vecDbPath) && optimizeOne(vecDbPath, "vectors.db")) {
        succeeded++;
    }
    if (fs::exists(refsDbPath) && optimizeRefsDb(refsDbPath)) {
        succeeded++;
    }

    result.succeeded = succeeded;
    result.failed = dbCount - succeeded;

    if (result.failed == 0) {
        result.message = "All databases optimized";
    } else {
        result.message = "Optimize partially failed: " + failMsg;
    }

    return result;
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
