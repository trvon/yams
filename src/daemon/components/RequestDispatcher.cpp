// pi-lens-ignore: fatal error
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <random>
#include <regex>
#include <sstream>
#include <thread>
#include <type_traits>
#include <yams/daemon/p2p/p2p_manager.h>
#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN 1
#endif
#ifndef NOMINMAX
#define NOMINMAX 1
#endif
// clang-format off
#include <Windows.h>
#include <Psapi.h>
// clang-format on
#endif
#ifdef __APPLE__
#include <mach/mach.h>
#include <mach/task.h>
#include <mach/task_info.h>
#endif
#include <yams/api/content_store.h>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/common/name_resolver.h>
#include <yams/daemon/components/AdaptiveConcurrencyLimiter.h>
#include <yams/daemon/components/admission_wait_queue.hpp>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/daemon_lifecycle.h>
#include <yams/daemon/ipc/fsm_metrics_registry.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/request_context_registry.h>
#include <yams/daemon/ipc/retrieval_session.h>
#include <yams/daemon/ipc/stream_metrics_registry.h>
#include <yams/daemon/resource/abi_plugin_loader.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/daemon/resource/plugin_host.h>
#include <yams/detection/file_type_detector.h>
#include <yams/metadata/document_metadata.h>
#include <yams/profiling.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/extraction/extraction_util.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/repair/embedding_repair_util.h>
#include <yams/search/search_engine_builder.h>
#include <yams/search/search_results.h>
#include <yams/vector/batch_metrics.h>
#include <yams/vector/dynamic_batcher.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/embedding_service.h>
#include <yams/vector/vector_database.h>
#include <yams/version.hpp>

namespace yams::daemon {

// Trait to map request types to their handler methods
template <typename T> struct RequestHandlerTraits;

#define DEFINE_REQUEST_HANDLER(RequestType, HandlerMethod)                                         \
    template <> struct RequestHandlerTraits<RequestType> {                                         \
        static boost::asio::awaitable<Response> handle(RequestDispatcher* dispatcher,              \
                                                       const RequestType& req) {                   \
            return dispatcher->HandlerMethod(req);                                                 \
        }                                                                                          \
    }

DEFINE_REQUEST_HANDLER(StatusRequest, handleStatusRequest);
DEFINE_REQUEST_HANDLER(ShutdownRequest, handleShutdownRequest);
DEFINE_REQUEST_HANDLER(PingRequest, handlePingRequest);
DEFINE_REQUEST_HANDLER(SearchRequest, handleSearchRequest);
DEFINE_REQUEST_HANDLER(GetRequest, handleGetRequest);
DEFINE_REQUEST_HANDLER(GetInitRequest, handleGetInitRequest);
DEFINE_REQUEST_HANDLER(GetChunkRequest, handleGetChunkRequest);
DEFINE_REQUEST_HANDLER(GetEndRequest, handleGetEndRequest);
DEFINE_REQUEST_HANDLER(CatRequest, handleCatRequest);
DEFINE_REQUEST_HANDLER(UseSessionRequest, handleUseSessionRequest);
DEFINE_REQUEST_HANDLER(FileHistoryRequest, handleFileHistoryRequest);
DEFINE_REQUEST_HANDLER(PruneRequest, handlePruneRequest);
// ListCollectionsRequest removed - use getMetadataValueCounts(["collection"], {})
DEFINE_REQUEST_HANDLER(ListSnapshotsRequest, handleListSnapshotsRequest);
DEFINE_REQUEST_HANDLER(RestoreCollectionRequest, handleRestoreCollectionRequest);
DEFINE_REQUEST_HANDLER(RestoreSnapshotRequest, handleRestoreSnapshotRequest);
DEFINE_REQUEST_HANDLER(AddDocumentRequest, handleAddDocumentRequest);
DEFINE_REQUEST_HANDLER(ListRequest, handleListRequest);
DEFINE_REQUEST_HANDLER(DeleteRequest, handleDeleteRequest);
DEFINE_REQUEST_HANDLER(UnlinkPathRequest, handleUnlinkPathRequest);
DEFINE_REQUEST_HANDLER(GetStatsRequest, handleGetStatsRequest);
DEFINE_REQUEST_HANDLER(GenerateEmbeddingRequest, handleGenerateEmbeddingRequest);
DEFINE_REQUEST_HANDLER(BatchEmbeddingRequest, handleBatchEmbeddingRequest);
DEFINE_REQUEST_HANDLER(LoadModelRequest, handleLoadModelRequest);
DEFINE_REQUEST_HANDLER(UnloadModelRequest, handleUnloadModelRequest);
DEFINE_REQUEST_HANDLER(ModelStatusRequest, handleModelStatusRequest);
DEFINE_REQUEST_HANDLER(UpdateDocumentRequest, handleUpdateDocumentRequest);
DEFINE_REQUEST_HANDLER(GrepRequest, handleGrepRequest);
DEFINE_REQUEST_HANDLER(DownloadRequest, handleDownloadRequest);
DEFINE_REQUEST_HANDLER(DownloadStatusRequest, handleDownloadStatusRequest);
DEFINE_REQUEST_HANDLER(CancelDownloadJobRequest, handleCancelDownloadJobRequest);
DEFINE_REQUEST_HANDLER(ListDownloadJobsRequest, handleListDownloadJobsRequest);
DEFINE_REQUEST_HANDLER(PrepareSessionRequest, handlePrepareSessionRequest);
DEFINE_REQUEST_HANDLER(PluginScanRequest, handlePluginScanRequest);
DEFINE_REQUEST_HANDLER(PluginLoadRequest, handlePluginLoadRequest);
DEFINE_REQUEST_HANDLER(PluginUnloadRequest, handlePluginUnloadRequest);
DEFINE_REQUEST_HANDLER(PluginTrustListRequest, handlePluginTrustListRequest);
DEFINE_REQUEST_HANDLER(PluginTrustAddRequest, handlePluginTrustAddRequest);
DEFINE_REQUEST_HANDLER(PluginTrustRemoveRequest, handlePluginTrustRemoveRequest);
DEFINE_REQUEST_HANDLER(CancelRequest, handleCancelRequest);
DEFINE_REQUEST_HANDLER(EmbedDocumentsRequest, handleEmbedDocumentsRequest);
DEFINE_REQUEST_HANDLER(GraphQueryRequest, handleGraphQueryRequest);
DEFINE_REQUEST_HANDLER(GraphExploreRequest, handleGraphExploreRequest);
DEFINE_REQUEST_HANDLER(GraphSymbolLookupRequest, handleGraphSymbolLookupRequest);
DEFINE_REQUEST_HANDLER(GraphTraceRequest, handleGraphTraceRequest);
DEFINE_REQUEST_HANDLER(GraphRepairRequest, handleGraphRepairRequest);
DEFINE_REQUEST_HANDLER(GraphValidateRequest, handleGraphValidateRequest);
DEFINE_REQUEST_HANDLER(KgIngestRequest, handleKgIngestRequest);
DEFINE_REQUEST_HANDLER(KgRemoveRequest, handleKgRemoveRequest);
DEFINE_REQUEST_HANDLER(GraphLinkRequest, handleGraphLinkRequest);
DEFINE_REQUEST_HANDLER(GraphUnlinkRequest, handleGraphUnlinkRequest);
DEFINE_REQUEST_HANDLER(MetadataValueCountsRequest, handleMetadataValueCountsRequest);
DEFINE_REQUEST_HANDLER(MemorySyncRequest, handleMemorySyncRequest);
template <> struct RequestHandlerTraits<RepairRequest> {
    static boost::asio::awaitable<Response> handle(RequestDispatcher*, const RepairRequest&) {
        co_return dispatch::makeErrorResponse(
            ErrorCode::InvalidArgument,
            "RepairRequest is streaming-only; use DaemonClient::callRepair or streaming IPC");
    }
};

#undef DEFINE_REQUEST_HANDLER

namespace {
uint64_t makeDispatcherEtagEpoch() {
    static std::atomic<uint64_t> instanceCounter{1};
    std::random_device rd;
    const uint64_t r0 = static_cast<uint64_t>(rd());
    const uint64_t r1 = static_cast<uint64_t>(rd());
    const uint64_t seq = instanceCounter.fetch_add(1, std::memory_order_relaxed);
    // Mix random bits with monotonic instance id so back-to-back instances never collide.
    const uint64_t mixed = (r0 << 32) ^ r1 ^ (seq * 0x9e3779b97f4a7c15ULL);
    return mixed == 0 ? seq : mixed;
}

void fnv1aMixBytes(uint64_t& h, const void* data, std::size_t len) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    for (std::size_t i = 0; i < len; ++i) {
        h ^= static_cast<uint64_t>(bytes[i]);
        h *= 1099511628211ULL;
    }
}

void fnv1aMixString(uint64_t& h, std::string_view s) {
    const uint64_t len = static_cast<uint64_t>(s.size());
    fnv1aMixBytes(h, &len, sizeof(len));
    if (!s.empty()) {
        fnv1aMixBytes(h, s.data(), s.size());
    }
}

template <typename T> void fnv1aMixPod(uint64_t& h, const T& v) {
    fnv1aMixBytes(h, &v, sizeof(v));
}
} // namespace

struct RequestDispatcher::ListWaitHub
    : std::enable_shared_from_this<RequestDispatcher::ListWaitHub> {
    struct Waiter {
        boost::asio::strand<boost::asio::any_io_executor> strand;
        std::shared_ptr<boost::asio::steady_timer> timer;
        uint64_t targetSeq{0};
        std::atomic<bool> notified{false};
        std::atomic<bool> cancelled{false};
        bool finished{false}; // Accessed strictly on strand

        Waiter(boost::asio::strand<boost::asio::any_io_executor> s, uint64_t target)
            : strand(std::move(s)), timer(std::make_shared<boost::asio::steady_timer>(strand)),
              targetSeq(target) {}
    };

    static constexpr std::size_t kMaxWaiters = 64;

    mutable std::mutex mutex_;
    std::condition_variable drainCv_;
    bool shuttingDown_{false};
    std::size_t activeCalls_{0};
    std::weak_ptr<metadata::IMetadataRepository> repo_;
    uint64_t listenerId_{0};
    std::vector<std::shared_ptr<Waiter>> waiters_;

    bool isShuttingDown() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return shuttingDown_;
    }

    std::size_t activeWaiterCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return waiters_.size();
    }

    bool tryBeginCall() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shuttingDown_) {
            return false;
        }
        ++activeCalls_;
        return true;
    }

    void endCall() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (activeCalls_ > 0) {
            --activeCalls_;
        }
        if (activeCalls_ == 0) {
            drainCv_.notify_all();
        }
    }

    void ensureListener(const std::shared_ptr<metadata::IMetadataRepository>& repo) {
        if (!repo) {
            return;
        }
        std::shared_ptr<metadata::IMetadataRepository> oldRepo;
        uint64_t oldId = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (shuttingDown_) {
                return;
            }
            auto existing = repo_.lock();
            if (existing.get() == repo.get() && listenerId_ != 0) {
                return;
            }
            oldRepo = std::move(existing);
            oldId = listenerId_;
            repo_.reset();
            listenerId_ = 0;
        }
        if (oldRepo && oldId != 0) {
            oldRepo->removeChangeListener(oldId);
        }
        std::weak_ptr<ListWaitHub> weakSelf = shared_from_this();
        const uint64_t newId = repo->addChangeListener([weakSelf](uint64_t newSeq) {
            if (auto self = weakSelf.lock()) {
                self->onSequenceChanged(newSeq);
            }
        });
        std::shared_ptr<metadata::IMetadataRepository> staleRepo;
        uint64_t staleId = 0;
        bool undoNew = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto existing = repo_.lock();
            if (shuttingDown_ || (existing.get() == repo.get() && listenerId_ != 0)) {
                undoNew = true;
            } else {
                if (existing && listenerId_ != 0) {
                    staleRepo = std::move(existing);
                    staleId = listenerId_;
                }
                repo_ = repo;
                listenerId_ = newId;
            }
        }
        if (staleRepo && staleId != 0) {
            staleRepo->removeChangeListener(staleId);
        }
        if (undoNew && newId != 0) {
            repo->removeChangeListener(newId);
        }
    }

    bool registerWaiter(const std::shared_ptr<Waiter>& waiter) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shuttingDown_ || waiters_.size() >= kMaxWaiters) {
            return false;
        }
        waiters_.push_back(waiter);
        return true;
    }

    void unregisterWaiter(const Waiter* waiter) {
        std::lock_guard<std::mutex> lock(mutex_);
        waiters_.erase(std::remove_if(waiters_.begin(), waiters_.end(),
                                      [waiter](const std::shared_ptr<Waiter>& w) {
                                          return w.get() == waiter;
                                      }),
                       waiters_.end());
    }

    void onSequenceChanged(uint64_t newSeq) {
        std::vector<std::shared_ptr<Waiter>> toWake;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = waiters_.begin();
            while (it != waiters_.end()) {
                if (newSeq > (*it)->targetSeq) {
                    (*it)->notified.store(true, std::memory_order_release);
                    toWake.push_back(std::move(*it));
                    it = waiters_.erase(it);
                } else {
                    ++it;
                }
            }
        }
        for (auto& w : toWake) {
            boost::asio::post(w->strand, [w]() {
                if (!w->finished) {
                    w->timer->cancel();
                }
            });
        }
    }

    bool shutdown(std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
        std::vector<std::shared_ptr<Waiter>> toWake;
        std::shared_ptr<metadata::IMetadataRepository> repo;
        uint64_t listenerId = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shuttingDown_ = true;
            toWake.swap(waiters_);
            repo = repo_.lock();
            listenerId = listenerId_;
            repo_.reset();
            listenerId_ = 0;
        }
        if (repo && listenerId != 0) {
            repo->removeChangeListener(listenerId);
        }
        for (auto& w : toWake) {
            w->cancelled.store(true, std::memory_order_release);
            boost::asio::post(w->strand, [w]() {
                if (!w->finished) {
                    w->timer->cancel();
                }
            });
        }
        // Bounded checked drain: wait until active waitForListChange coroutines unwind.
        // Callers observe the return value so shutdown can re-verify after IPC teardown.
        std::unique_lock<std::mutex> lock(mutex_);
        const bool drained =
            drainCv_.wait_for(lock, timeout, [this]() { return activeCalls_ == 0; });
        if (!drained) {
            spdlog::warn("ListWaitHub::shutdown timed out after {}ms with {} active wait call(s)",
                         timeout.count(), activeCalls_);
        }
        return drained;
    }
};

namespace {
std::shared_ptr<AdaptiveConcurrencyLimiter> makeLaneLimiter(uint32_t baseline) {
    const uint32_t hw = std::max<uint32_t>(1u, TuneAdvisor::hardwareConcurrency());
    const uint32_t init = std::max<uint32_t>(1u, baseline);
    const uint32_t maxLim = std::clamp<uint32_t>(std::max(init, hw), init, 16u);
    const uint32_t minLim = std::max<uint32_t>(2u, std::min<uint32_t>(init, (init + 1u) / 2u));
    return std::make_shared<AdaptiveConcurrencyLimiter>(AdaptiveConcurrencyLimiter::Config{
        .initialLimit = init,
        .minLimit = std::min(minLim, init),
        .maxLimit = maxLim,
    });
}

uint32_t computeAdaptiveHardCap(uint32_t governorCap, const AdaptiveConcurrencyLimiter& limiter) {
    if (governorCap == 0) {
        return 0;
    }
    if (ResourceGovernor::instance().getPressureLevel() == ResourcePressureLevel::Normal) {
        return std::max(governorCap, limiter.maxLimit());
    }
    return governorCap;
}
} // namespace

RequestDispatcher::RequestDispatcher(IDaemonLifecycle* lifecycle, ServiceManager* serviceManager,
                                     StateComponent* state)
    : lifecycle_(lifecycle), serviceManager_(serviceManager), state_(state),
      etagEpoch_(makeDispatcherEtagEpoch()), listWaitHub_(std::make_shared<ListWaitHub>()),
      searchWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      listWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      grepWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      searchLimiter_(makeLaneLimiter(TuneAdvisor::searchConcurrencyLimit())),
      listLimiter_(makeLaneLimiter(TuneAdvisor::listInflightLimit())),
      grepLimiter_(makeLaneLimiter(TuneAdvisor::grepInflightLimit())) {}

RequestDispatcher::RequestDispatcher(IDaemonLifecycle* lifecycle, ServiceManager* serviceManager,
                                     StateComponent* state, DaemonMetrics* metrics)
    : lifecycle_(lifecycle), serviceManager_(serviceManager), state_(state), metrics_(metrics),
      etagEpoch_(makeDispatcherEtagEpoch()), listWaitHub_(std::make_shared<ListWaitHub>()),
      searchWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      listWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      grepWaitQueue_(std::make_shared<AdmissionWaitQueue>()),
      searchLimiter_(makeLaneLimiter(TuneAdvisor::searchConcurrencyLimit())),
      listLimiter_(makeLaneLimiter(TuneAdvisor::listInflightLimit())),
      grepLimiter_(makeLaneLimiter(TuneAdvisor::grepInflightLimit())) {}

RequestDispatcher::~RequestDispatcher() {
    (void)cancelPendingWaits();
}

bool RequestDispatcher::cancelPendingWaits(std::chrono::milliseconds timeout) {
    if (searchWaitQueue_) {
        searchWaitQueue_->cancelAll();
    }
    if (listWaitQueue_) {
        listWaitQueue_->cancelAll();
    }
    if (grepWaitQueue_) {
        grepWaitQueue_->cancelAll();
    }
    return listWaitHub_ ? listWaitHub_->shutdown(timeout) : true;
}

std::size_t RequestDispatcher::activeListWaiterCount() const {
    return listWaitHub_ ? listWaitHub_->activeWaiterCount() : 0;
}

boost::asio::awaitable<RequestDispatcher::ListWaitOutcome>
RequestDispatcher::waitForListChange(const std::shared_ptr<metadata::IMetadataRepository>& metaRepo,
                                     uint64_t baselineSeq, uint32_t waitTimeoutMs,
                                     const std::shared_ptr<RequestContext>& requestContext) {
    auto hub = listWaitHub_;
    auto* svcMgr = serviceManager_;
    if (!metaRepo || !hub || waitTimeoutMs == 0) {
        co_return ListWaitOutcome::TimedOut;
    }
    if (requestContext && requestContext->canceled.load(std::memory_order_acquire)) {
        co_return ListWaitOutcome::Canceled;
    }
    if (!hub->tryBeginCall()) {
        co_return ListWaitOutcome::ShuttingDown;
    }
    struct ActiveCallGuard {
        std::shared_ptr<ListWaitHub> hub;
        ~ActiveCallGuard() {
            if (hub) {
                hub->endCall();
            }
        }
    } activeCallGuard{hub};

    if (!ResourceGovernor::instance().canAdmitWork()) {
        co_return ListWaitOutcome::Busy;
    }

    constexpr uint32_t kMaxWaitMs = 60000;
    const uint32_t clampedMs = std::min(waitTimeoutMs, kMaxWaitMs);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(clampedMs);

    hub->ensureListener(metaRepo);
    auto callerExec = co_await boost::asio::this_coro::executor;

    auto fetchSeq = [hub, svcMgr, metaRepo, baselineSeq]() -> boost::asio::awaitable<uint64_t> {
        if (auto fastSeq = metaRepo->tryGetChangeSequence(); fastSeq.has_value()) {
            co_return *fastSeq;
        }
        if (hub->isShuttingDown() || !svcMgr) {
            co_return baselineSeq;
        }
        auto seqRes = co_await yams::daemon::dispatch::offload_to_worker(
            svcMgr, "documents.list.wait_seq",
            [metaRepo]() -> Result<uint64_t> { return metaRepo->getChangeSequence(); });
        if (seqRes) {
            co_return seqRes.value();
        }
        co_return baselineSeq;
    };

    for (;;) {
        if (hub->isShuttingDown()) {
            co_return ListWaitOutcome::ShuttingDown;
        }
        if (requestContext && requestContext->canceled.load(std::memory_order_acquire)) {
            co_return ListWaitOutcome::Canceled;
        }
        const uint64_t currentSeq = co_await fetchSeq();
        if (currentSeq > baselineSeq) {
            co_return ListWaitOutcome::Changed;
        }

        const auto nowSteady = std::chrono::steady_clock::now();
        if (nowSteady >= deadline) {
            co_return ListWaitOutcome::TimedOut;
        }

        const int64_t remainingMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - nowSteady).count();
        if (remainingMs <= 0) {
            co_return ListWaitOutcome::TimedOut;
        }

        // Cap sleep to the nearest TTL document expiry so waiters wake promptly when a lease/TTL
        // expires without any concurrent write. Guard multiplication against int64 overflow.
        int64_t sleepMs = remainingMs;
        const int64_t nextExp = metaRepo->getNextExpiryEpoch();
        if (nextExp > 0) {
            const int64_t nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                         std::chrono::system_clock::now().time_since_epoch())
                                         .count();
            if (nextExp <= nowEpoch) {
                const uint64_t seqAfterExp = co_await fetchSeq();
                if (seqAfterExp > baselineSeq) {
                    co_return ListWaitOutcome::Changed;
                }
                sleepMs = std::min<int64_t>(sleepMs, 100);
            } else {
                const int64_t deltaSec = nextExp - nowEpoch;
                if (deltaSec <= (sleepMs / 1000) + 1) {
                    const int64_t msUntilExp = deltaSec * 1000 + 50;
                    sleepMs = std::min<int64_t>(sleepMs, std::max<int64_t>(50, msUntilExp));
                }
            }
        }

        auto strand = boost::asio::make_strand(callerExec);
        auto waiter = std::make_shared<ListWaitHub::Waiter>(strand, baselineSeq);
        if (!hub->registerWaiter(waiter)) {
            if (hub->isShuttingDown()) {
                co_return ListWaitOutcome::ShuttingDown;
            }
            co_return ListWaitOutcome::Busy;
        }

        if (requestContext) {
            std::weak_ptr<ListWaitHub::Waiter> weakWaiter = waiter;
            requestContext->setCancelCallback([weakWaiter]() {
                if (auto w = weakWaiter.lock()) {
                    w->cancelled.store(true, std::memory_order_release);
                    boost::asio::post(w->strand, [w]() {
                        if (!w->finished) {
                            w->timer->cancel();
                        }
                    });
                }
            });
        }

        struct WaiterCleanup {
            std::shared_ptr<ListWaitHub> hub;
            std::shared_ptr<ListWaitHub::Waiter> waiter;
            std::shared_ptr<RequestContext> reqCtx;
            ~WaiterCleanup() {
                if (reqCtx) {
                    reqCtx->setCancelCallback(nullptr);
                }
                if (hub && waiter) {
                    hub->unregisterWaiter(waiter.get());
                }
            }
        } cleanup{hub, waiter, requestContext};

        // Lost-wakeup guard: re-check sequence after registering in hub.
        if (co_await fetchSeq() > baselineSeq) {
            co_return ListWaitOutcome::Changed;
        }
        if (hub->isShuttingDown()) {
            co_return ListWaitOutcome::ShuttingDown;
        }
        if (requestContext && requestContext->canceled.load(std::memory_order_acquire)) {
            co_return ListWaitOutcome::Canceled;
        }

        auto waitOnStrand = [waiter, sleepMs]() -> boost::asio::awaitable<void> {
            if (waiter->notified.load(std::memory_order_acquire) ||
                waiter->cancelled.load(std::memory_order_acquire)) {
                waiter->finished = true;
                co_return;
            }
            waiter->timer->expires_after(std::chrono::milliseconds(sleepMs));
            boost::system::error_code ec;
            co_await waiter->timer->async_wait(
                boost::asio::redirect_error(boost::asio::use_awaitable, ec));
            waiter->finished = true;
        };
        co_await boost::asio::co_spawn(strand, std::move(waitOnStrand), boost::asio::use_awaitable);
    }
}

bool RequestDispatcher::listRequestHasRelativeTimeFilter(const ListRequest& req) {
    return req.showChanges || !req.sinceTime.empty() || !req.createdAfter.empty() ||
           !req.createdBefore.empty() || !req.modifiedAfter.empty() ||
           !req.modifiedBefore.empty() || !req.indexedAfter.empty() || !req.indexedBefore.empty();
}

uint64_t RequestDispatcher::hashListRequestFilters(const ListRequest& req) {
    uint64_t h = 14695981039346656037ULL;
    fnv1aMixPod(h, req.limit);
    fnv1aMixPod(h, req.offset);
    fnv1aMixPod(h, req.recentCount);
    fnv1aMixPod(h, req.recent);
    fnv1aMixPod(h, req.reverse);
    fnv1aMixPod(h, req.verbose);
    fnv1aMixPod(h, req.showSnippets);
    fnv1aMixPod(h, req.noSnippets);
    fnv1aMixPod(h, req.snippetLength);
    fnv1aMixPod(h, req.showMetadata);
    fnv1aMixPod(h, req.showTags);
    fnv1aMixPod(h, req.groupBySession);
    fnv1aMixPod(h, req.pathsOnly);
    fnv1aMixPod(h, req.binaryOnly);
    fnv1aMixPod(h, req.textOnly);
    fnv1aMixPod(h, req.showDeleted);
    fnv1aMixPod(h, req.matchAllTags);
    fnv1aMixPod(h, req.matchAllMetadata);
    fnv1aMixPod(h, req.latestPerName);
    fnv1aMixString(h, req.sortBy);
    fnv1aMixString(h, req.fileType);
    fnv1aMixString(h, req.mimeType);
    fnv1aMixString(h, req.extensions);
    fnv1aMixString(h, req.filterTags);
    fnv1aMixString(h, req.namePattern);
    fnv1aMixString(h, req.sessionId);
    fnv1aMixString(h, req.collection);
    const uint64_t tagCount = static_cast<uint64_t>(req.tags.size());
    fnv1aMixPod(h, tagCount);
    for (const auto& t : req.tags) {
        fnv1aMixString(h, t);
    }
    const uint64_t metaCount = static_cast<uint64_t>(req.metadataFilters.size());
    fnv1aMixPod(h, metaCount);
    for (const auto& [k, v] : req.metadataFilters) {
        fnv1aMixString(h, k);
        fnv1aMixString(h, v);
    }
    return h;
}

std::string RequestDispatcher::formatListEtag(uint64_t seq, const ListRequest& req) const {
    char buf[64];
    const uint64_t queryHash = hashListRequestFilters(req);
    std::snprintf(buf, sizeof(buf), "%llx-%llx-%llu", static_cast<unsigned long long>(etagEpoch_),
                  static_cast<unsigned long long>(queryHash), static_cast<unsigned long long>(seq));
    return std::string(buf);
}

ServiceManager* RequestDispatcher::getServiceManager() const {
    return serviceManager_;
}

boost::asio::awaitable<Response>
RequestDispatcher::handleMemorySyncRequest(const MemorySyncRequest& req) {
    if (serviceManager_ == nullptr) {
        co_return dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                              "memory sync service manager is unavailable");
    }

    MemorySyncResponse response;
    switch (req.operation) {
        case MemorySyncOperation::Publish: {
            auto published = co_await dispatch::offload_to_worker(
                serviceManager_, "memory_sync.publish",
                [manager = serviceManager_, key = req.key, value = req.value] {
                    return manager->publishMemorySync(key, value);
                });
            if (!published) {
                co_return dispatch::makeErrorResponse(published.error().code,
                                                      published.error().message);
            }
            response.published = true;
            break;
        }
        case MemorySyncOperation::Read: {
            // offload_to_worker has a synchronous fallback for uninitialized services;
            // explicit disk reads must never take that fallback on the IPC strand.
            if (!serviceManager_->getWorkCoordinator()) {
                co_return dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                                      "memory sync read workers are unavailable");
            }
            auto& governor = ResourceGovernor::instance();
            if (governor.hostPressureElevated() || !governor.canAdmitWork()) {
                co_return dispatch::makeErrorResponse(
                    ErrorCode::ResourceBusy, "memory sync read deferred by local pressure");
            }
            auto value = co_await dispatch::offload_to_worker(
                serviceManager_, "memory_sync.read", [manager = serviceManager_, key = req.key] {
                    return manager->readMemorySyncCommitted(key);
                });
            if (!value) {
                co_return dispatch::makeErrorResponse(value.error().code, value.error().message);
            }
            response.value = std::move(value.value());
            break;
        }
        case MemorySyncOperation::Delete: {
            auto deleted = co_await dispatch::offload_to_worker(
                serviceManager_, "memory_sync.delete", [manager = serviceManager_, key = req.key] {
                    return manager->deleteMemorySync(key);
                });
            if (!deleted) {
                co_return dispatch::makeErrorResponse(deleted.error().code,
                                                      deleted.error().message);
            }
            response.published = true;
            break;
        }
        case MemorySyncOperation::Connect: {
            auto connected = co_await dispatch::offload_to_worker(
                serviceManager_, "memory_sync.connect",
                [manager = serviceManager_, connection = req.key] {
                    return manager->connectP2p(connection);
                });
            if (!connected) {
                co_return dispatch::makeErrorResponse(connected.error().code,
                                                      connected.error().message);
            }
            const auto& result = connected.value();
            response.value =
                nlohmann::json{
                    {"peer_node_id", result.peerNodeId}, {"peer_pin", result.peerPin},
                    {"deltas_sent", result.deltasSent},  {"deltas_received", result.deltasReceived},
                    {"merged", result.merged},           {"quarantined", result.quarantined}}
                    .dump();
            break;
        }
        case MemorySyncOperation::Disconnect: {
            auto disconnected =
                co_await dispatch::offload_to_worker(serviceManager_, "memory_sync.disconnect",
                                                     [manager = serviceManager_, nodeId = req.key] {
                                                         return manager->disconnectP2p(nodeId);
                                                     });
            if (!disconnected) {
                co_return dispatch::makeErrorResponse(disconnected.error().code,
                                                      disconnected.error().message);
            }
            response.value = nlohmann::json{{"node_id", req.key}, {"remembered", false}}.dump();
            break;
        }
        case MemorySyncOperation::Forget: {
            auto forgotten =
                co_await dispatch::offload_to_worker(serviceManager_, "memory_sync.forget",
                                                     [manager = serviceManager_, nodeId = req.key] {
                                                         return manager->forgetP2pPeer(nodeId);
                                                     });
            if (!forgotten) {
                co_return dispatch::makeErrorResponse(forgotten.error().code,
                                                      forgotten.error().message);
            }
            response.value = nlohmann::json{{"node_id", req.key}}.dump();
            break;
        }
        case MemorySyncOperation::Peers: {
            auto peers = serviceManager_->listP2pPeers();
            if (!peers) {
                co_return dispatch::makeErrorResponse(peers.error().code, peers.error().message);
            }
            nlohmann::json rows = nlohmann::json::array();
            for (const auto& peer : peers.value()) {
                rows.push_back({{"node_id", peer.nodeId},
                                {"spki_pin", peer.spkiPin},
                                {"corpus_id", peer.corpusId},
                                {"corpus_epoch", peer.corpusEpoch},
                                {"last_seen_version", peer.lastSeenVersion},
                                {"last_connected_ms", peer.lastConnectedMs},
                                {"endpoint", peer.endpoint},
                                {"remembered", peer.remembered},
                                {"pinned_by_operator", peer.pinnedByOperator}});
            }
            response.value = rows.dump();
            break;
        }
        case MemorySyncOperation::Identity: {
            auto identity = serviceManager_->getP2pIdentity();
            if (!identity) {
                co_return dispatch::makeErrorResponse(identity.error().code,
                                                      identity.error().message);
            }
            response.value = nlohmann::json{{"node_id", identity.value().nodeId},
                                            {"spki_pin", identity.value().spkiPin}}
                                 .dump();
            break;
        }
        case MemorySyncOperation::Enroll: {
            auto enrolled = co_await dispatch::offload_to_worker(
                serviceManager_, "memory_sync.enroll",
                [manager = serviceManager_, nodeId = req.key, pin = req.value] {
                    return manager->enrollP2pPeer(nodeId, pin);
                });
            if (!enrolled) {
                co_return dispatch::makeErrorResponse(enrolled.error().code,
                                                      enrolled.error().message);
            }
            response.value = nlohmann::json{
                {"node_id", req.key},
                {"spki_pin", req.value},
                {"pinned_by_operator",
                 true}}.dump();
            break;
        }
        case MemorySyncOperation::Status:
            break;
        default:
            co_return dispatch::makeErrorResponse(ErrorCode::InvalidArgument,
                                                  "invalid memory sync operation");
    }

    auto status = serviceManager_->getMemorySyncStatus();
    if (!status) {
        co_return dispatch::makeErrorResponse(status.error().code, status.error().message);
    }
    response.started = status.value().started;
    response.records = status.value().records;
    response.quarantinedRecords = status.value().quarantinedRecords;
    response.authFailures = status.value().authFailures;
    response.successfulCycles = status.value().successfulCycles;
    response.failedCycles = status.value().failedCycles;
    response.lastSuccessAgeMs = status.value().lastSuccessAgeMs;
    response.backend = std::move(status.value().backend);
    response.nodeId = std::move(status.value().nodeId);
    response.corpusId = std::move(status.value().corpusId);
    response.corpusEpoch = status.value().corpusEpoch;
    response.mode = std::move(status.value().mode);
    response.trustMode = std::move(status.value().trustMode);
    // pi-lens-ignore: clang:no_member -- fields are additive and generated headers lag clangd.
    response.peerCount = status.value().peerCount;
    response.inboundSessions = status.value().inboundSessions;
    response.inboundFailures = status.value().inboundFailures;
    response.lastInboundFailureStage = std::move(status.value().lastInboundFailureStage);
    response.lastInboundFailure = std::move(status.value().lastInboundFailure);
    response.lastInboundFailureAgeMs = status.value().lastInboundFailureAgeMs;
    response.quarantinedWriters = status.value().quarantinedWriters;
    response.outboundSessions = status.value().outboundSessions;
    response.outboundFailures = status.value().outboundFailures;
    response.lastOutboundFailure = std::move(status.value().lastOutboundFailure);
    response.lastOutboundFailureAgeMs = status.value().lastOutboundFailureAgeMs;
    response.lastSyncError = std::move(status.value().lastSyncError);
    response.lastSyncErrorAgeMs = status.value().lastSyncErrorAgeMs;
    using memory_sync::ApplyStage;
    auto& apply = status.value().apply;
    response.applyCycles = apply.applyCycles;
    response.applyFailedCycles = apply.applyFailedCycles;
    response.deferredContent = apply.deferredIn(ApplyStage::Content);
    response.deferredMetadata = apply.deferredIn(ApplyStage::Metadata);
    response.deferredVector = apply.deferredIn(ApplyStage::Vector);
    response.deferredTopology = apply.deferredIn(ApplyStage::Topology);
    response.oldestDeferralAgeMs = apply.oldestDeferralAgeMs;
    response.applyFailuresContent = apply.failuresIn(ApplyStage::Content);
    response.applyFailuresMetadata = apply.failuresIn(ApplyStage::Metadata);
    response.applyFailuresVector = apply.failuresIn(ApplyStage::Vector);
    response.applyFailuresTopology = apply.failuresIn(ApplyStage::Topology);
    response.lastApplyFailureStage = std::move(apply.lastFailureStage);
    response.lastApplyFailure = std::move(apply.lastFailure);
    response.lastApplyFailureAgeMs = apply.lastFailureAgeMs;
    response.publishSkippedCycles = apply.publishSkippedCycles;
    response.publishFailedCycles = apply.publishFailedCycles;
    co_return response;
}

RequestDispatcher::AdmissionGuard::AdmissionGuard(std::atomic<uint64_t>* counter,
                                                  std::shared_ptr<AdmissionWaitQueue> waitQueue)
    : counter_(counter), waitQueue_(std::move(waitQueue)) {}

RequestDispatcher::AdmissionGuard::~AdmissionGuard() {
    release();
}

RequestDispatcher::AdmissionGuard::AdmissionGuard(AdmissionGuard&& other) noexcept {
    move_from(std::move(other));
}

RequestDispatcher::AdmissionGuard&
RequestDispatcher::AdmissionGuard::operator=(AdmissionGuard&& other) noexcept {
    if (this != &other) {
        release();
        move_from(std::move(other));
    }
    return *this;
}

void RequestDispatcher::AdmissionGuard::release() {
    if (counter_ != nullptr) {
        counter_->fetch_sub(1, std::memory_order_acq_rel);
        counter_ = nullptr;
        auto q = std::move(waitQueue_);
        if (q) {
            q->notifyOne();
        }
    } else {
        waitQueue_.reset();
    }
}

void RequestDispatcher::AdmissionGuard::move_from(AdmissionGuard&& other) noexcept {
    counter_ = other.counter_;
    waitQueue_ = std::move(other.waitQueue_);
    other.counter_ = nullptr;
}

RequestDispatcher::SearchAdmissionGuard::SearchAdmissionGuard(
    ServiceManager* serviceManager, bool started, std::shared_ptr<AdmissionWaitQueue> waitQueue)
    : serviceManager_(serviceManager), started_(started), waitQueue_(std::move(waitQueue)) {}

RequestDispatcher::SearchAdmissionGuard::SearchAdmissionGuard(
    SearchAdmissionGuard&& other) noexcept {
    move_from(std::move(other));
}

RequestDispatcher::SearchAdmissionGuard&
RequestDispatcher::SearchAdmissionGuard::operator=(SearchAdmissionGuard&& other) noexcept {
    if (this != &other) {
        release();
        move_from(std::move(other));
    }
    return *this;
}

void RequestDispatcher::SearchAdmissionGuard::release() {
    if (serviceManager_ == nullptr) {
        waitQueue_.reset();
        return;
    }
    const bool wasStarted = started_;
    if (wasStarted) {
        serviceManager_->onSearchRequestFinished();
    } else {
        serviceManager_->onSearchRequestRejected();
    }
    serviceManager_ = nullptr;
    started_ = false;
    auto q = std::move(waitQueue_);
    if (wasStarted && q) {
        q->notifyOne();
    }
}

void RequestDispatcher::SearchAdmissionGuard::move_from(SearchAdmissionGuard&& other) noexcept {
    serviceManager_ = other.serviceManager_;
    started_ = other.started_;
    waitQueue_ = std::move(other.waitQueue_);
    other.serviceManager_ = nullptr;
    other.started_ = false;
}

RequestDispatcher::SearchAdmissionGuard::~SearchAdmissionGuard() {
    release();
}

boost::asio::awaitable<RequestDispatcher::AdmissionGuard>
RequestDispatcher::acquireBoundedAdmission(std::atomic<uint64_t>& activeCounter,
                                           std::atomic<uint64_t>& rejectedCounter, uint32_t limit,
                                           uint32_t maxWaitMs, std::atomic<uint64_t>* testOverride,
                                           std::shared_ptr<AdmissionWaitQueue> waitQueue) {
    if (limit == 0) {
        co_return AdmissionGuard{};
    }

    if (testOverride != nullptr && testOverride->load(std::memory_order_acquire) >= limit) {
        rejectedCounter.fetch_add(1, std::memory_order_acq_rel);
        co_return AdmissionGuard{};
    }

    auto tryAcquire = [&activeCounter, limit]() noexcept -> bool {
        auto current = activeCounter.load(std::memory_order_acquire);
        while (current < limit) {
            if (activeCounter.compare_exchange_weak(current, current + 1, std::memory_order_acq_rel,
                                                    std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    };

    if (waitQueue) {
#ifdef TRACY_ENABLE
        const auto waitStart = std::chrono::steady_clock::now();
#endif
        const bool ok = co_await waitQueue->acquire(
            tryAcquire, std::chrono::milliseconds(std::max<uint32_t>(1, maxWaitMs)));
#ifdef TRACY_ENABLE
        const auto waitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - waitStart)
                                .count();
        YAMS_PLOT("dispatcher::bounded_admission_wait_us", static_cast<int64_t>(waitUs));
#endif
        if (ok) {
            co_return AdmissionGuard{&activeCounter, std::move(waitQueue)};
        }
        rejectedCounter.fetch_add(1, std::memory_order_acq_rel);
        co_return AdmissionGuard{};
    }

    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(std::max<uint32_t>(1, maxWaitMs));
    auto executor = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer timer(executor);

    while (true) {
        if (tryAcquire()) {
            co_return AdmissionGuard{&activeCounter};
        }

        if (std::chrono::steady_clock::now() >= deadline) {
            rejectedCounter.fetch_add(1, std::memory_order_acq_rel);
            co_return AdmissionGuard{};
        }

        timer.expires_after(std::chrono::milliseconds(5));
        co_await timer.async_wait(boost::asio::use_awaitable);
    }
}

void RequestDispatcher::recordRejected(std::atomic<uint64_t>& counter) {
    counter.fetch_add(1, std::memory_order_acq_rel);
}

uint32_t RequestDispatcher::effectiveSearchConcurrencyLimit() const {
    const uint32_t govCap = ResourceGovernor::instance().maxSearchConcurrency();
    if (!searchLimiter_ || TuneAdvisor::hasExplicitSearchConcurrencyOverride()) {
        const uint32_t explicitLim = TuneAdvisor::searchConcurrencyLimit();
        const uint32_t limit = govCap > 0 ? std::min(explicitLim, govCap) : explicitLim;
        if (state_) {
            state_->stats.searchAdaptiveLimit.store(limit, std::memory_order_relaxed);
        }
        return limit;
    }
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *searchLimiter_);
    const uint32_t limit = searchLimiter_->effectiveLimit(hardCap);
    if (state_) {
        state_->stats.searchAdaptiveLimit.store(limit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::search_limit", static_cast<int64_t>(limit));
    return limit;
}

uint32_t RequestDispatcher::effectiveListConcurrencyLimit() const {
    const uint32_t govCap = ResourceGovernor::instance().maxListConcurrency();
    if (!listLimiter_ || TuneAdvisor::hasExplicitListInflightOverride()) {
        const uint32_t explicitLim = TuneAdvisor::listInflightLimit();
        const uint32_t limit = govCap > 0 ? std::min(explicitLim, govCap) : explicitLim;
        if (state_) {
            state_->stats.listAdaptiveLimit.store(limit, std::memory_order_relaxed);
        }
        return limit;
    }
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *listLimiter_);
    const uint32_t limit = listLimiter_->effectiveLimit(hardCap);
    if (state_) {
        state_->stats.listAdaptiveLimit.store(limit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::list_limit", static_cast<int64_t>(limit));
    return limit;
}

uint32_t RequestDispatcher::effectiveGrepConcurrencyLimit() const {
    const uint32_t govCap = ResourceGovernor::instance().maxGrepConcurrency();
    if (!grepLimiter_ || TuneAdvisor::hasExplicitGrepInflightOverride()) {
        const uint32_t explicitLim = TuneAdvisor::grepInflightLimit();
        const uint32_t limit = govCap > 0 ? std::min(explicitLim, govCap) : explicitLim;
        if (state_) {
            state_->stats.grepAdaptiveLimit.store(limit, std::memory_order_relaxed);
        }
        return limit;
    }
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *grepLimiter_);
    const uint32_t limit = grepLimiter_->effectiveLimit(hardCap);
    if (state_) {
        state_->stats.grepAdaptiveLimit.store(limit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::grep_limit", static_cast<int64_t>(limit));
    return limit;
}

void RequestDispatcher::recordSearchLatencySample(uint64_t rttUs, uint32_t inFlight,
                                                  bool contention) {
    if (!searchLimiter_ || TuneAdvisor::hasExplicitSearchConcurrencyOverride()) {
        return;
    }
    const uint32_t govCap = ResourceGovernor::instance().maxSearchConcurrency();
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *searchLimiter_);
    const uint32_t prevLimit = searchLimiter_->effectiveLimit(hardCap);
    searchLimiter_->recordSample(rttUs, inFlight, hardCap, contention);
    const uint32_t nextLimit = searchLimiter_->effectiveLimit(hardCap);
    if (nextLimit > prevLimit && searchWaitQueue_) {
        for (uint32_t i = prevLimit; i < nextLimit; ++i) {
            searchWaitQueue_->notifyOne();
        }
    }
    if (state_) {
        state_->stats.searchAdaptiveLimit.store(nextLimit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::search_limit", static_cast<int64_t>(nextLimit));
}

void RequestDispatcher::recordListLatencySample(uint64_t rttUs, uint32_t inFlight,
                                                bool contention) {
    if (!listLimiter_ || TuneAdvisor::hasExplicitListInflightOverride()) {
        return;
    }
    const uint32_t govCap = ResourceGovernor::instance().maxListConcurrency();
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *listLimiter_);
    const uint32_t prevLimit = listLimiter_->effectiveLimit(hardCap);
    listLimiter_->recordSample(rttUs, inFlight, hardCap, contention);
    const uint32_t nextLimit = listLimiter_->effectiveLimit(hardCap);
    if (nextLimit > prevLimit && listWaitQueue_) {
        for (uint32_t i = prevLimit; i < nextLimit; ++i) {
            listWaitQueue_->notifyOne();
        }
    }
    if (state_) {
        state_->stats.listAdaptiveLimit.store(nextLimit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::list_limit", static_cast<int64_t>(nextLimit));
}

void RequestDispatcher::recordGrepLatencySample(uint64_t rttUs, uint32_t inFlight,
                                                bool contention) {
    if (!grepLimiter_ || TuneAdvisor::hasExplicitGrepInflightOverride()) {
        return;
    }
    const uint32_t govCap = ResourceGovernor::instance().maxGrepConcurrency();
    const uint32_t hardCap = computeAdaptiveHardCap(govCap, *grepLimiter_);
    const uint32_t prevLimit = grepLimiter_->effectiveLimit(hardCap);
    grepLimiter_->recordSample(rttUs, inFlight, hardCap, contention);
    const uint32_t nextLimit = grepLimiter_->effectiveLimit(hardCap);
    if (nextLimit > prevLimit && grepWaitQueue_) {
        for (uint32_t i = prevLimit; i < nextLimit; ++i) {
            grepWaitQueue_->notifyOne();
        }
    }
    if (state_) {
        state_->stats.grepAdaptiveLimit.store(nextLimit, std::memory_order_relaxed);
    }
    YAMS_PLOT("admission::grep_limit", static_cast<int64_t>(nextLimit));
}

boost::asio::awaitable<RequestDispatcher::SearchAdmissionGuard>
RequestDispatcher::acquireSearchAdmission(uint32_t concurrencyCap) {
    if (serviceManager_ == nullptr) {
        co_return SearchAdmissionGuard{};
    }

    serviceManager_->onSearchRequestQueued();
    const auto maxWaitMs = std::max<uint32_t>(1000u, TuneAdvisor::listAdmissionWaitMs());

    if (searchWaitQueue_) {
#ifdef TRACY_ENABLE
        const auto waitStart = std::chrono::steady_clock::now();
#endif
        const bool ok = co_await searchWaitQueue_->acquire(
            [mgr = serviceManager_, concurrencyCap]() {
                return mgr->tryStartSearchRequest(concurrencyCap);
            },
            std::chrono::milliseconds(maxWaitMs));
#ifdef TRACY_ENABLE
        const auto waitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - waitStart)
                                .count();
        YAMS_PLOT("dispatcher::search_admission_wait_us", static_cast<int64_t>(waitUs));
#endif
        if (ok) {
            co_return SearchAdmissionGuard{serviceManager_, true, searchWaitQueue_};
        }
        recordRejected(state_->stats.searchRequestsRejected);
        co_return SearchAdmissionGuard{serviceManager_, false};
    }

    auto executor = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer timer(executor);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(maxWaitMs);

    while (true) {
        if (serviceManager_->tryStartSearchRequest(concurrencyCap)) {
            co_return SearchAdmissionGuard{serviceManager_, true};
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            recordRejected(state_->stats.searchRequestsRejected);
            co_return SearchAdmissionGuard{serviceManager_, false};
        }
        timer.expires_after(std::chrono::milliseconds(5));
        co_await timer.async_wait(boost::asio::use_awaitable);
    }
}

boost::asio::awaitable<Response> RequestDispatcher::dispatch(const Request& req) {
    // Immediately handle status and ping requests for responsiveness, bypassing other checks.
    if (std::holds_alternative<StatusRequest>(req)) {
        co_return co_await handleStatusRequest(std::get<StatusRequest>(req));
    }
    if (std::holds_alternative<PingRequest>(req)) {
        co_return co_await handlePingRequest(std::get<PingRequest>(req));
    }

    // For all other requests, check daemon readiness.
    const bool isAddDocumentRequest = std::holds_alternative<AddDocumentRequest>(req);
    const bool isGetStatsRequest = std::holds_alternative<GetStatsRequest>(req);
    const bool isShutdownRequest = std::holds_alternative<ShutdownRequest>(req);

    auto lifecycleSnapshot = lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
    // Allow GetStatsRequest to bypass the readiness gating so it can return
    // a minimal GetStatsResponse (the handler itself has an early not_ready
    // fast path). Previously this branch caused a StatusResponse to be
    // returned for GetStatsRequest during initialization, breaking the
    // contract that GetStats always yields GetStatsResponse.
    if (lifecycleSnapshot.state != LifecycleState::Ready &&
        lifecycleSnapshot.state != LifecycleState::Degraded && !isGetStatsRequest) {
        // Core services must be ready to proceed. However, for AddDocumentRequest we can
        // accept the request early as long as the content store is ready; the operation is
        // asynchronous and metadata indexing will catch up when the repository is ready.
        bool csReady = state_ && state_->readiness.contentStoreReady.load();
        bool dbReady = state_ && state_->readiness.metadataRepoReady.load();
        bool coreReady = csReady && dbReady;
        if (!coreReady && !(isAddDocumentRequest && csReady)) {
            // Answer with an error, not a StatusResponse: a client waiting for a GetResponse
            // dropped the status and reported "Document content not found" for a document that
            // exists. The wording matches the client's not-ready errors, which add retries on.
            StatusRequest statusReq;
            auto statusResp = co_await handleStatusRequest(statusReq);
            std::string statusText = "initializing";
            std::optional<ErrorResponse::RetryInfo> retry;
            if (const auto* status = std::get_if<StatusResponse>(&statusResp)) {
                if (!status->overallStatus.empty()) {
                    statusText = status->overallStatus;
                }
                if (status->retryAfterMs > 0) {
                    retry = ErrorResponse::RetryInfo{status->retryAfterMs, "initializing"};
                }
            }
            co_return dispatch::makeErrorResponse(
                ErrorCode::InvalidState, "Daemon not ready yet (status=" + statusText + ")",
                std::move(retry));
        } else if (!coreReady && isAddDocumentRequest && csReady) {
            spdlog::debug(
                "Proceeding with AddDocument during initialization (content store ready)");
        } else {
            spdlog::debug("Proceeding with request during initialization (core ready)");
        }
    }

    // For requests that need services, check readiness.
    bool needs_services = !isShutdownRequest && !isGetStatsRequest;
    const bool contentStoreReady = state_ && state_->readiness.contentStoreReady.load();
    const bool metadataRepoReady = state_ && state_->readiness.metadataRepoReady.load();

    if (needs_services) {
        if (!metadataRepoReady) {
            if (isAddDocumentRequest && contentStoreReady) {
                spdlog::debug("Proceeding with AddDocument while metadata repository initializes");
            } else {
                co_return dispatch::makeErrorResponse(
                    ErrorCode::InvalidState,
                    "Metadata repository not ready. Please try again shortly.");
            }
        }
        if (!contentStoreReady) {
            std::string error_detail = "Content store not available. Please try again shortly.";
            if (serviceManager_) {
                const auto& cs_error = serviceManager_->getContentStoreError();
                if (!cs_error.empty()) {
                    error_detail += " Details: " + cs_error;
                }
            }
            co_return dispatch::makeErrorResponse(ErrorCode::InvalidState, error_detail);
        }
    }

    Response out;
    try {
        if (req.valueless_by_exception()) {
            spdlog::warn(
                "RequestDispatcher: received valueless request variant; replying with error");
            co_return dispatch::makeErrorResponse(ErrorCode::InvalidData,
                                                  "Malformed request (variant is valueless)");
        }
    } catch (...) {
        co_return dispatch::makeErrorResponse(ErrorCode::InvalidData,
                                              "Malformed request (variant check failed)");
    }
    const bool countCurrentStatusRequest = std::holds_alternative<StatusRequest>(req);
    try {
        if (state_ && !countCurrentStatusRequest) {
            state_->stats.requestsProcessed.fetch_add(1, std::memory_order_relaxed);
        }
    } catch (...) { // NOLINT(bugprone-empty-catch): stats failures must not interrupt response
    }
    try {
        out = co_await std::visit(
            [this](auto&& arg) -> boost::asio::awaitable<Response> {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, CancelDownloadJobRequest>) {
                    return handleCancelDownloadJobRequest(arg);
                }
                return RequestHandlerTraits<T>::handle(this, arg);
            },
            req);
    } catch (const std::exception& e) {
        spdlog::error("RequestDispatcher::dispatch exception: {}", e.what());
        co_return dispatch::makeErrorResponse(
            ErrorCode::InternalError, std::string("Failed to process request: ") + e.what());
    } catch (...) {
        spdlog::error("RequestDispatcher::dispatch unknown exception");
        co_return dispatch::makeErrorResponse(ErrorCode::InternalError,
                                              "Failed to process request: unknown error");
    }

    co_return out;
}

boost::asio::any_io_executor RequestDispatcher::getWorkerExecutor() const {
    try {
        if (serviceManager_) {
            return serviceManager_->getWorkerExecutor();
        }
    } catch (...) { // NOLINT(bugprone-empty-catch): fall through to throw
    }
    throw std::runtime_error("RequestDispatcher: ServiceManager not available");
}

boost::asio::any_io_executor RequestDispatcher::getCliExecutor() const {
    try {
        if (serviceManager_) {
            return serviceManager_->getCliExecutor();
        }
    } catch (const std::exception& e) {
        spdlog::trace("RequestDispatcher: CLI executor unavailable: {}", e.what());
    } catch (...) {
        spdlog::trace("RequestDispatcher: CLI executor unavailable");
    }
    return getWorkerExecutor();
}

boost::asio::any_io_executor RequestDispatcher::getSearchExecutor() const {
    try {
        if (serviceManager_) {
            return serviceManager_->getSearchExecutor();
        }
    } catch (...) { // NOLINT(bugprone-empty-catch): fall through to throw
    }
    throw std::runtime_error("RequestDispatcher: ServiceManager not available");
}
std::function<void(bool)> RequestDispatcher::getWorkerJobSignal() const {
    try {
        if (serviceManager_)
            return serviceManager_->getWorkerJobSignal();
    } catch (...) { // NOLINT(bugprone-empty-catch): fall through to return empty
    }
    return {};
}

boost::asio::awaitable<Response>
RequestDispatcher::handleShutdownRequest(const ShutdownRequest& req) {
    spdlog::info("Received shutdown request (graceful={})", req.graceful);

    if (lifecycle_) {
        bool graceful = req.graceful;
        // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only test-mode compatibility check.
        bool inTestMode = std::getenv("YAMS_TESTING") != nullptr;
#if defined(YAMS_TESTING) || defined(YAMS_TEST_LIFECYCLE_CONTROLS)
        // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only test-mode compatibility check.
        inTestMode = inTestMode || std::getenv("YAMS_TEST_SAFE_SINGLE_INSTANCE") != nullptr;
#endif
        lifecycle_->requestShutdown(graceful, inTestMode);
    }

    co_return SuccessResponse{"Shutdown initiated"};
}
} // namespace yams::daemon
