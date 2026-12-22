#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <chrono>
#include <memory>
#include <string>
#include <unordered_map>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/app/services/services.hpp>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/DocumentRequestMapper.h>
#include <yams/daemon/components/IngestService.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/profiling.h>

namespace yams::daemon {

// Forward declare helper
using PendingPostIngestByMime = std::unordered_map<std::string, std::vector<PostIngestQueue::Task>>;
static PendingPostIngestByMime processTask(ServiceManager* sm,
                                           const InternalEventBus::StoreDocumentTask& task);
static PendingPostIngestByMime
processTaskBatch(ServiceManager* sm, std::vector<InternalEventBus::StoreDocumentTask> tasks);
static boost::asio::awaitable<PendingPostIngestByMime>
dispatchBatchToCoordinator(ServiceManager* sm, WorkCoordinator* coordinator,
                           std::vector<InternalEventBus::StoreDocumentTask> tasks) {
    if (!coordinator || !coordinator->isRunning()) {
        co_return processTaskBatch(sm, std::move(tasks));
    }

    co_return co_await dispatch::offload_to_worker(
        sm, "ingest.store_batch", [sm, tasks = std::move(tasks)]() mutable {
            return processTaskBatch(sm, std::move(tasks));
        });
}

static void mergePendingPostIngest(PendingPostIngestByMime& target,
                                   PendingPostIngestByMime&& source) {
    for (auto& [mime, hashes] : source) {
        if (hashes.empty()) {
            continue;
        }
        auto& dst = target[mime];
        dst.insert(dst.end(), std::make_move_iterator(hashes.begin()),
                   std::make_move_iterator(hashes.end()));
    }
}

static bool getEnvIngestCorrectnessMode() {
    static const bool val = []() {
        if (auto valueOverride = yams::config::getenv_optional("YAMS_INGEST_CORRECTNESS_MODE")) {
            std::string value = *valueOverride;
            std::transform(value.begin(), value.end(), value.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            return !(value == "0" || value == "false" || value == "no" || value == "off");
        }
        return true;
    }();
    return val;
}

static void flushPendingPostIngestBatches(ServiceManager* sm, PendingPostIngestByMime& pending) {
    if (!sm || !sm->getPostIngestQueue() || pending.empty()) {
        pending.clear();
        return;
    }
    for (auto& [mime, tasks] : pending) {
        if (tasks.empty()) {
            continue;
        }
        sm->enqueuePostIngestTasks(std::move(tasks));
    }
    pending.clear();
}

// The poller's idle timer, published while the poller runs so enqueue paths can cancel it.
// Shared by the poller coroutine and posted wake handlers, so a handler that runs after the
// service is destroyed only touches this block. Timer access is serialized by the poller's
// strand; the mutex covers the pointer against the coroutine's exit path.
struct IngestService::WakeState {
    explicit WakeState(boost::asio::strand<boost::asio::io_context::executor_type> s)
        : strand(std::move(s)) {}
    boost::asio::strand<boost::asio::io_context::executor_type> strand;
    std::mutex mutex;
    boost::asio::steady_timer* timer{nullptr};
    std::atomic<bool> running{false};
    std::atomic<bool> wakePosted{false};
};

namespace {
std::mutex gIngestWakeMutex;
std::shared_ptr<IngestService::WakeState> gActiveIngestWake;

void postIngestWake(const std::shared_ptr<IngestService::WakeState>& wake) {
    if (!wake || !wake->running.load(std::memory_order_acquire)) {
        return;
    }
    if (wake->wakePosted.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    boost::asio::post(wake->strand, [wake]() {
        wake->wakePosted.store(false, std::memory_order_release);
        std::lock_guard<std::mutex> lock(wake->mutex);
        if (wake->timer) {
            wake->timer->cancel();
        }
    });
}

// With kPollerExitBudget and the WorkCoordinator joins this stays inside
// shutdown_budget::kDefaultGracefulShutdownWaitTimeout, after which the daemon is killed.
constexpr auto kDrainBudget = std::chrono::seconds(30);
constexpr auto kPollerExitBudget = std::chrono::seconds(15);

using StoreTask = InternalEventBus::StoreDocumentTask;

auto storeTaskChannel() {
    return InternalEventBus::instance().get_or_create_channel<StoreTask>(
        "store_document_tasks",
        static_cast<std::size_t>(TuneAdvisor::storeDocumentChannelCapacity()));
}

std::string taskLabel(const StoreTask& task) {
    return task.request.path.empty() ? task.request.name : task.request.path;
}
} // namespace

IngestService::IngestService(ServiceManager* sm, WorkCoordinator* coordinator)
    : sm_(sm), coordinator_(coordinator), strand_(coordinator_->makeStrand()),
      wake_(std::make_shared<WakeState>(strand_)) {}

// A failed shutdown must not return while coroutines still use this object;
// std::terminate is the safe outcome.
// NOLINTNEXTLINE(bugprone-exception-escape)
IngestService::~IngestService() {
    stop();
}

void IngestService::notifyWakeup() {
    std::shared_ptr<WakeState> wake;
    {
        std::lock_guard<std::mutex> lock(gIngestWakeMutex);
        wake = gActiveIngestWake;
    }
    postIngestWake(wake);
}

void IngestService::start() {
    YAMS_ZONE_SCOPED_N("IngestService::start");
    bool expected = false;
    if (!startGuard_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        spdlog::debug("[IngestService] start() ignored; poller already active or starting");
        return;
    }

    stop_.store(false, std::memory_order_release);
    wake_->wakePosted.store(false, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(gIngestWakeMutex);
        gActiveIngestWake = wake_;
    }
    coordinator_->spawnDetached(strand_, channelPoller());
}

void IngestService::notifyLifecycle() {
    YAMS_ZONE_SCOPED_N("IngestService::notifyLifecycle");
    std::lock_guard<std::mutex> lock(lifecycleMutex_);
    lifecycleCv_.notify_all();
}

void IngestService::stop() {
    YAMS_ZONE_SCOPED_N("IngestService::stop");
    const bool firstStop = !stop_.exchange(true);
    {
        std::lock_guard<std::mutex> lock(gIngestWakeMutex);
        if (gActiveIngestWake == wake_) {
            gActiveIngestWake.reset();
        }
    }
    // The poller checks stop_ once per iteration; wake it so stop does not wait out the
    // idle tick.
    postIngestWake(wake_);
    notifyLifecycle();
    spdlog::info("[IngestService] Stop requested");

    const std::chrono::milliseconds kWaitBudget =
        firstStop ? kDrainBudget + kPollerExitBudget : kPollerExitBudget;
    auto deadline = std::chrono::steady_clock::now() + kWaitBudget;
    bool exited = false;
    {
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        // startGuard_ is set synchronously before spawning: running_ alone
        // cannot distinguish a drained poller from one not scheduled yet.
        exited = lifecycleCv_.wait_until(
            lock, deadline, [this]() { return !startGuard_.load(std::memory_order_acquire); });
    }

    if (!exited) {
        spdlog::warn("[IngestService] Stop timed out after {}ms waiting for channel poller to "
                     "exit",
                     kWaitBudget.count());
        return;
    }
    dropQueued();
}

void IngestService::dropQueued() {
    const auto channel = storeTaskChannel();
    StoreTask task;
    while (channel->try_pop(task)) {
        unsaved_.push_back(taskLabel(task));
    }
    if (unsaved_.empty()) {
        return;
    }
    spdlog::error(
        "[IngestService] {} queued add(s) were not saved before shutdown; add them again:",
        unsaved_.size());
    for (const auto& label : unsaved_) {
        spdlog::error("[IngestService] not saved: {}", label);
    }
    unsaved_.clear();
}

boost::asio::awaitable<void> IngestService::drainQueuedFiles() {
    constexpr std::size_t kDrainBatch = 16;
    const auto channel = storeTaskChannel();
    const auto deadline = std::chrono::steady_clock::now() + kDrainBudget;
    bool more = true;
    while (more && std::chrono::steady_clock::now() < deadline) {
        std::vector<StoreTask> batch;
        StoreTask task;
        while (batch.size() < kDrainBatch && (more = channel->try_pop(task))) {
            // A folder is one task of unknown length that cannot be interrupted.
            std::error_code ec;
            if (task.request.recursive || std::filesystem::is_directory(task.request.path, ec)) {
                unsaved_.push_back(taskLabel(task));
            } else {
                batch.push_back(std::move(task));
            }
        }
        if (batch.empty()) {
            continue;
        }
        try {
            auto pending = co_await dispatchBatchToCoordinator(sm_, coordinator_, std::move(batch));
            flushPendingPostIngestBatches(sm_, pending);
        } catch (const std::exception& e) {
            spdlog::error("[IngestService] task batch failed during shutdown: {}", e.what());
        }
    }
}

std::uint32_t IngestService::resolveStoreBatchLimit(std::uint32_t configuredBatchSize,
                                                    double cpuUsagePercent, bool canAdmitWork,
                                                    bool correctnessMode, bool backlogHigh) {
    const std::uint32_t configuredMaximum = std::clamp(configuredBatchSize, 1u, 256u);
    std::uint32_t batchLimit = configuredMaximum;
    if (cpuUsagePercent > 80.0) {
        batchLimit = std::min(batchLimit, 8u);
    } else if (cpuUsagePercent > 60.0) {
        batchLimit = std::min(batchLimit, 10u);
    } else if (cpuUsagePercent > 40.0) {
        batchLimit = std::min(batchLimit, 12u);
    }
    if (!canAdmitWork) {
        batchLimit = std::min(batchLimit, correctnessMode ? 32u : 4u);
    }
    if (correctnessMode && backlogHigh) {
        batchLimit = std::min(configuredMaximum, 64u);
    }
    return batchLimit;
}

boost::asio::awaitable<void> IngestService::channelPoller() {
    running_.store(true, std::memory_order_release);
    struct RunningGuard {
        std::atomic<bool>& running;
        std::atomic<bool>& startGuard;
        IngestService* self;
        ~RunningGuard() {
            // Publish completion and notify while owning the same mutex as
            // stop(). Releasing it is our final access to the service: a
            // waiter may destroy the service as soon as it observes completion.
            std::lock_guard<std::mutex> lock(self->lifecycleMutex_);
            running.store(false, std::memory_order_release);
            startGuard.store(false, std::memory_order_release);
            self->lifecycleCv_.notify_all();
        }
    } runningGuard{running_, startGuard_, this};

    const auto channel = storeTaskChannel();

    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
    {
        std::lock_guard<std::mutex> lock(wake_->mutex);
        wake_->timer = &timer;
    }
    wake_->running.store(true, std::memory_order_release);
    struct WakeGuard {
        std::shared_ptr<WakeState> wake;
        ~WakeGuard() {
            wake->running.store(false, std::memory_order_release);
            std::lock_guard<std::mutex> lock(wake->mutex);
            wake->timer = nullptr;
        }
    } wakeGuard{wake_};

    auto idleDelay = std::chrono::milliseconds(5);
    const bool correctnessMode = getEnvIngestCorrectnessMode();

    // Idle back-off ceiling. Enqueue paths call notifyWakeup(), which cancels the idle
    // timer on this strand, so the ceiling is a safety net and follows the tuning cadence:
    // the idle tick while the daemon is idle, the worker poll period otherwise. The former
    // 50 ms cap woke this loop 20 times a second on an idle daemon.
    auto maxIdleDelay = []() {
        auto snap = TuningSnapshotRegistry::instance().get();
        if (snap && snap->daemonIdle) {
            return std::chrono::milliseconds(std::max<uint32_t>(1u, TuneAdvisor::idleTickMs()));
        }
        uint32_t pollMs = snap ? snap->workerPollMs : TuneAdvisor::workerPollMs();
        return std::chrono::milliseconds(std::max<uint32_t>(1u, pollMs));
    };

    while (!stop_.load()) {
        double cpuUsagePercent = 0.0;
        try {
            cpuUsagePercent = ResourceGovernor::instance().getSnapshot().cpuUsagePercent;
        } catch (...) {
            cpuUsagePercent = 100.0;
            spdlog::debug(
                "IngestService: pressure snapshot unavailable; using conservative batching");
        }
        const bool canAdmitWork = ResourceGovernor::instance().canAdmitWork();
        const bool underPressure = !canAdmitWork;
        const std::size_t queueDepth = channel->size_approx();
        const std::size_t queueCap = std::max<std::size_t>(1, channel->capacity());
        const std::size_t backlogThreshold =
            (queueCap / 10u) * 7u + (((queueCap % 10u) * 7u + 9u) / 10u);
        const bool backlogHigh = queueDepth >= backlogThreshold;
        const auto configuredBatchSize = sm_ ? sm_->getIngestStoreBatchSize() : std::uint32_t{64};
        const int batchLimit = static_cast<int>(resolveStoreBatchLimit(
            configuredBatchSize, cpuUsagePercent, canAdmitWork, correctnessMode, backlogHigh));

        InternalEventBus::StoreDocumentTask task;
        int processed = 0;
        std::vector<InternalEventBus::StoreDocumentTask> batch;
        batch.reserve(static_cast<std::size_t>(batchLimit));
        while (processed < batchLimit && channel->try_pop(task)) {
            idleDelay = std::chrono::milliseconds(5);
            batch.push_back(std::move(task));
            ++processed;
        }

        PendingPostIngestByMime pendingPostIngest;
        if (!batch.empty()) {
            try {
                mergePendingPostIngest(pendingPostIngest, co_await dispatchBatchToCoordinator(
                                                              sm_, coordinator_, std::move(batch)));
            } catch (const std::exception& e) {
                spdlog::error("[IngestService] task batch failed: {}", e.what());
            } catch (...) {
                spdlog::error("[IngestService] task batch failed: unknown exception");
            }
        }

        if (!pendingPostIngest.empty()) {
            flushPendingPostIngestBatches(sm_, pendingPostIngest);
        }
        if (processed == 0) {
            timer.expires_after(idleDelay);
            boost::system::error_code ec;
            co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, ec));
            if (ec == boost::asio::error::operation_aborted) {
                // notifyWakeup() or stop(): work arrived, restart the back-off.
                idleDelay = std::chrono::milliseconds(5);
                continue;
            }
            const auto maxIdle = maxIdleDelay();
            if (idleDelay < maxIdle) {
                idleDelay *= 2;
                if (idleDelay > maxIdle) {
                    idleDelay = maxIdle;
                }
            }
        } else if (underPressure) {
            if (correctnessMode && backlogHigh) {
                continue;
            }
            timer.expires_after(std::chrono::milliseconds(10));
            boost::system::error_code ec;
            co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, ec));
        }
    }

    co_await drainQueuedFiles();
    spdlog::info("[IngestService] Channel poller exited");
}

static void appendPostIngestTask(ServiceManager* sm, const AddDocumentRequest& request,
                                 const app::services::StoreDocumentResponse& response,
                                 PendingPostIngestByMime& pendingPostIngest) {
    auto postIngestQueue = sm ? sm->getPostIngestQueue() : nullptr;
    if (!postIngestQueue || response.hash.empty()) {
        spdlog::warn("[IngestService] Post-ingest skipped: sm={} piq={} hash_empty={}",
                     sm != nullptr, postIngestQueue != nullptr, response.hash.empty());
        return;
    }

    PostIngestQueue::Task postIngest;
    postIngest.hash = response.hash;
    postIngest.mime = request.mimeType;
    postIngest.documentId = response.documentId;
    postIngest.noEmbeddings = request.noEmbeddings;
    pendingPostIngest[request.mimeType].push_back(std::move(postIngest));
}

static app::services::StoreDocumentRequest
mapStoreTask(const InternalEventBus::StoreDocumentTask& task) {
    auto request = yams::daemon::dispatch::mapStoreDocumentRequest(task.request);
    request.precomputedHash = task.precomputedHash;
    request.precomputedFileSize = task.precomputedFileSize;
    request.precomputedLastWriteTimeNs = task.precomputedLastWriteTimeNs;
    request.skipInlineContentIndexing = true;
    request.combineMetadataPathTree = true;
    return request;
}

static void collectStoreResult(ServiceManager* sm, const AddDocumentRequest& request,
                               const Result<app::services::StoreDocumentResponse>& result,
                               PendingPostIngestByMime& pendingPostIngest) {
    if (!result) {
        spdlog::error("Failed to store document from ingest queue: {}", result.error().message);
        return;
    }

    const auto& response = result.value();
    spdlog::debug("Successfully stored document from ingest queue: {} "
                  "(bytesStored={}, bytesDeduped={})",
                  response.hash, response.bytesStored, response.bytesDeduped);
    appendPostIngestTask(sm, request, response, pendingPostIngest);
}

static PendingPostIngestByMime processTask(ServiceManager* sm,
                                           const InternalEventBus::StoreDocumentTask& task) {
    PendingPostIngestByMime pendingPostIngest;
    const auto& req = task.request;

    try {
        spdlog::debug(
            "[IngestService] task path='{}' name='{}' recursive={} has_content={} noEmbeddings={} "
            "include_count={} exclude_count={} tag_count={} metadata={}",
            req.path, req.name, req.recursive ? 1 : 0, req.content.empty() ? 0 : 1,
            req.noEmbeddings ? 1 : 0, req.includePatterns.size(), req.excludePatterns.size(),
            req.tags.size(), req.metadata.size());
    } catch (...) { // NOLINT(bugprone-empty-catch): logging failures must not interrupt ingest
    }

    bool isDir = (!req.path.empty() && std::filesystem::is_directory(req.path));

    if (!isDir && req.path.empty() && (req.content.empty() || req.name.empty())) {
        spdlog::warn("Failed to store document from ingest queue: {}",
                     "Provide either 'path' or 'content' + 'name'");
        return pendingPostIngest;
    }

    auto appContext = sm->getAppContext();

    if ((req.recursive || isDir) && !req.path.empty() && isDir) {
        auto indexingService = yams::app::services::makeIndexingService(appContext);
        app::services::AddDirectoryRequest serviceReq;
        serviceReq.directoryPath = req.path;
        serviceReq.collection = req.collection;
        serviceReq.tags = req.tags;
        serviceReq.includePatterns = req.includePatterns;
        serviceReq.excludePatterns = req.excludePatterns;
        serviceReq.recursive = true;
        serviceReq.snapshotId = req.snapshotId;
        serviceReq.snapshotLabel = req.snapshotLabel;
        serviceReq.sessionId = req.sessionId; // Session-isolated memory (PBI-082)
        serviceReq.noEmbeddings = req.noEmbeddings;
        serviceReq.noGitignore = req.noGitignore; // Gitignore handling
        for (const auto& [key, value] : req.metadata) {
            if (key == app::services::kDirectoryTagsMetadataKey) {
                serviceReq.directoryTags = app::services::decodeDirectoryTagsMetadata(value);
                continue;
            }
            serviceReq.metadata[key] = value;
        }

        auto result = indexingService->addDirectory(serviceReq);
        if (!result) {
            spdlog::error("Failed to store directory from ingest queue: {}",
                          result.error().message);
        } else {
            spdlog::info("Successfully stored directory from ingest queue: {}", req.path);
            const auto& serviceResp = result.value();
            if (sm && !serviceResp.snapshotId.empty()) {
                sm->onSnapshotPersisted();
            }

            // NOTE: addDirectory() already dispatches successful file hashes into the
            // post-ingest InternalEventBus as each file is stored. Re-enqueueing the full
            // response batch here duplicates post-ingest work (including title/NL extraction)
            // and can make benchmark KG readiness wait on hundreds of redundant jobs.
        }
    } else {
        auto docService = yams::app::services::makeDocumentService(appContext);
        auto result = docService->store(mapStoreTask(task));
        collectStoreResult(sm, req, result, pendingPostIngest);
    }

    return pendingPostIngest;
}

static PendingPostIngestByMime
processTaskBatch(ServiceManager* sm, std::vector<InternalEventBus::StoreDocumentTask> tasks) {
    PendingPostIngestByMime pendingPostIngest;
    if (tasks.size() < 2) {
        if (!tasks.empty()) {
            mergePendingPostIngest(pendingPostIngest, processTask(sm, tasks.front()));
        }
        return pendingPostIngest;
    }

    std::vector<const InternalEventBus::StoreDocumentTask*> documentTasks;
    documentTasks.reserve(tasks.size());
    for (const auto& task : tasks) {
        const auto& request = task.request;
        std::error_code pathError;
        const bool isDirectory = !request.path.empty() &&
                                 std::filesystem::is_directory(request.path, pathError) &&
                                 !pathError;
        const bool validDocument =
            !isDirectory &&
            (!request.path.empty() || (!request.content.empty() && !request.name.empty()));
        if (!pathError && validDocument && !request.recursive) {
            documentTasks.push_back(&task);
        } else {
            try {
                mergePendingPostIngest(pendingPostIngest, processTask(sm, task));
            } catch (const std::exception& error) {
                spdlog::error("[IngestService] task failed: {}", error.what());
            } catch (...) {
                spdlog::error("[IngestService] task failed: unknown exception");
            }
        }
    }

    if (documentTasks.empty()) {
        return pendingPostIngest;
    }
    if (documentTasks.size() == 1) {
        mergePendingPostIngest(pendingPostIngest, processTask(sm, *documentTasks.front()));
        return pendingPostIngest;
    }

    auto appContext = sm->getAppContext();
    auto documentService = yams::app::services::makeDocumentService(appContext);
    std::vector<app::services::StoreDocumentRequest> requests;
    requests.reserve(documentTasks.size());
    for (const auto* task : documentTasks) {
        requests.push_back(mapStoreTask(*task));
    }

    auto results = documentService->storeBatch(requests);
    for (std::size_t i = 0; i < documentTasks.size(); ++i) {
        const auto& request = documentTasks[i]->request;
        if (i >= results.size()) {
            spdlog::error("Failed to store document wave item {}: missing batch result", i);
            continue;
        }
        collectStoreResult(sm, request, results[i], pendingPostIngest);
    }

    return pendingPostIngest;
}

} // namespace yams::daemon
