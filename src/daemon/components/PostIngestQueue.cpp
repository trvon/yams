// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/components/PostIngestQueue.h>

#include "embedding_derivation_policy.h"
#include "post_ingest_nl_graph_builder.h"
#include "title_enrichment_policy.h"

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <yams/api/content_store.h>
#include <yams/common/log_rate_limiter.h>
#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/core/cpp23_features.hpp>
#include <yams/core/uuid.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/embed_preparer.h>
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/resource/external_entity_provider_adapter.h>
#include <yams/extraction/content_extractor.h>
#include <yams/extraction/extraction_util.h>
#include <yams/extraction/text_extractor.h>
#include <yams/extraction/title_util.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/content_index_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/profiling.h>
#include <yams/search/query_text_utils.h>
#include <yams/vector/document_chunker.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include <boost/asio.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>
#include <future>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

using yams::extraction::util::extractDocumentText;

namespace yams::daemon {

namespace {

constexpr size_t kMaxGlinerChars = 2000;
constexpr float kMinTitleConfidence = 0.55f;
constexpr float kMinNlEntityConfidence = 0.45f;
constexpr std::size_t kDefaultPreparedEmbedBatchPayloadBytes = 16ULL * 1024ULL * 1024ULL;
#ifdef YAMS_TEST_PROVIDER_CONTROLS
std::atomic<std::size_t> gPreparedEmbedBatchPayloadBytes{0};
#endif

std::size_t preparedEmbedBatchPayloadBytes() {
#ifdef YAMS_TEST_PROVIDER_CONTROLS
    const auto overrideBytes = gPreparedEmbedBatchPayloadBytes.load(std::memory_order_relaxed);
    if (overrideBytes > 0) {
        return overrideBytes;
    }
#endif
    return kDefaultPreparedEmbedBatchPayloadBytes;
}

struct PostIngestBatchPolicy {
    // Keep extraction scheduling and content-index DB commit sizing separate. The extraction
    // batch size remains TuneAdvisor-driven and pressure-adaptive; content-index commits keep
    // the existing 128-entry transaction cap until a typed config/tuning change is validated.
    std::size_t minParallelPrepareTasks{4};
    std::size_t maxContentIndexEntriesPerTxn{128};
};

PostIngestBatchPolicy resolvePostIngestBatchPolicy() {
    return {};
}

bool isUsefulNlEntity(const search::QueryConcept& qc) {
    if (qc.text.empty() || qc.confidence < kMinNlEntityConfidence) {
        return false;
    }

    if (qc.text.size() > 160) {
        return false;
    }

    bool hasAlphaNum = false;
    for (char c : qc.text) {
        if (std::isalnum(static_cast<unsigned char>(c))) {
            hasAlphaNum = true;
            break;
        }
    }
    if (!hasAlphaNum) {
        return false;
    }

    const std::string normalizedText = yams::search::normalizeEntityTextForKey(qc.text);
    const std::string normalizedType = yams::search::canonicalizeEntityType(qc.type, qc.text);
    if (yams::search::isLowValueEntityText(normalizedText, normalizedType)) {
        return false;
    }
    return true;
}

// Check if GLiNER title extraction is disabled via environment variable
// Set YAMS_DISABLE_GLINER_TITLES=1 for faster ingestion at the cost of title quality
inline bool isGlinerTitleExtractionDisabled() {
    static const bool disabled = []() {
        return yams::config::read_env_bool("YAMS_DISABLE_GLINER_TITLES").valueOr(false);
    }();
    return disabled;
}

inline bool extensionSupportsEntityProviders(
    const std::vector<std::shared_ptr<ExternalEntityProviderAdapter>>& providers,
    const std::string& extension) {
    for (const auto& provider : providers) {
        if (provider && provider->supports(extension)) {
            return true;
        }
    }
    return false;
}

void enqueueWriteBatch(WriteCoordinator& coordinator, std::unique_ptr<WriteBatch> batch,
                       std::string_view what, const std::atomic_bool& stopRequested) {
    if (stopRequested.load(std::memory_order_acquire) || coordinator.isShuttingDown()) {
        spdlog::debug("[PostIngestQueue] Dropping {} write batch during shutdown", what);
        return;
    }
    if (!coordinator.tryEnqueue(batch)) {
        coordinator.enqueue(std::move(batch));
    }
}

std::size_t adaptiveBatchSize(std::size_t queueDepth, std::size_t baseBatch, std::size_t maxBatch) {
    const std::size_t base = std::max<std::size_t>(1u, baseBatch);
    if (queueDepth <= base) {
        return base;
    }
    return std::min(maxBatch, std::max(base, queueDepth / 2u));
}

} // namespace

#ifdef YAMS_TEST_PROVIDER_CONTROLS
void PostIngestQueue::testing_setPreparedEmbedBatchPayloadBytes(std::size_t bytes) {
    gPreparedEmbedBatchPayloadBytes.store(bytes, std::memory_order_relaxed);
}

void PostIngestQueue::testing_resetPreparedEmbedBatchPayloadBytes() {
    gPreparedEmbedBatchPayloadBytes.store(0, std::memory_order_relaxed);
}
#endif

std::size_t PostIngestQueue::maxExtractionConcurrent() {
    return std::max<std::size_t>(1u, TuneAdvisor::postExtractionConcurrent());
}

std::size_t PostIngestQueue::maxKgConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(
                     TuneAdvisor::PostIngestStage::KnowledgeGraph))) == 0u) {
        return 0;
    }
    return std::max<std::size_t>(1u, TuneAdvisor::postKgConcurrent());
}

std::size_t PostIngestQueue::maxEntityConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Entity))) ==
        0u) {
        return 0;
    }
    return std::max<std::size_t>(1u, TuneAdvisor::postEntityConcurrent());
}

std::size_t PostIngestQueue::maxTitleConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Title))) == 0u) {
        return 0;
    }
    return std::max<std::size_t>(1u, TuneAdvisor::postTitleConcurrent());
}

PostIngestQueue::PostIngestQueue(
    std::shared_ptr<api::IContentStore> store, std::shared_ptr<metadata::MetadataRepository> meta,
    std::vector<std::shared_ptr<extraction::IContentExtractor>> extractors,
    std::shared_ptr<metadata::KnowledgeGraphStore> kg,
    std::shared_ptr<GraphComponent> graphComponent, WorkCoordinator* coordinator,
    WorkCoordinator* entityCoordinator, std::size_t capacity)
    : store_(std::move(store)), meta_(std::move(meta)), kg_(std::move(kg)),
      graphComponent_(std::move(graphComponent)), coordinator_(coordinator),
      entityCoordinator_(entityCoordinator), extractors_(std::move(extractors)) {
    capacity_.store(capacity ? capacity : 1000u, std::memory_order_relaxed);
    if (meta_) {
        contentIndexWriter_ = std::make_unique<metadata::ContentIndexWriter>(meta_);
    }
    initializeChannels();
    registerDefaultRoutes();
    refreshStageAvailability();
}

PostIngestQueue::~PostIngestQueue() {
    stop();
}

void PostIngestQueue::initializeChannels() {
    auto& bus = InternalEventBus::instance();
    const std::size_t cap = resolveChannelCapacity();
    const auto boundedStageCap = [cap](std::size_t maxCap) -> std::size_t {
        return std::max<std::size_t>(2u, std::min(cap, maxCap));
    };
    postIngestChannel_ =
        bus.get_or_create_channel<InternalEventBus::PostIngestTask>("post_ingest", cap);
    if (capacity_.load(std::memory_order_relaxed) == 0) {
        capacity_.store(cap, std::memory_order_release);
    }
    postIngestRpcChannel_ = bus.get_or_create_channel<InternalEventBus::PostIngestTask>(
        "post_ingest_rpc", std::max<std::size_t>(64u, TuneAdvisor::postIngestRpcQueueMax()));
    kgChannel_ =
        bus.get_or_create_channel<InternalEventBus::KgJob>("kg_jobs", boundedStageCap(16384u));
    entityChannel_ = bus.get_or_create_channel<InternalEventBus::EntityExtractionJob>(
        "entity_extraction", boundedStageCap(4096u));
    titleChannel_ = bus.get_or_create_channel<InternalEventBus::TitleExtractionJob>(
        "title_extraction", boundedStageCap(4096u));
    embedChannel_ = bus.get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", std::max<std::size_t>(64u, TuneAdvisor::embedJobChannelCapacity()));
}

std::size_t PostIngestQueue::resolveChannelCapacity() const {
    std::size_t cap = capacity_.load(std::memory_order_relaxed);
    if (cap == 0) {
        cap = static_cast<std::size_t>(TuneAdvisor::postIngestQueueMax());
    }
    if (cap < 2u) {
        cap = 2u;
    }
    return cap;
}

bool PostIngestQueue::anyStageStarted() const noexcept {
    for (const auto& s : stageStarted_) {
        if (s.load(std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

bool PostIngestQueue::allStagesStopped() const noexcept {
    return !anyStageStarted();
}

bool PostIngestQueue::shutdownQuiesced() const noexcept {
    return allStagesStopped() && totalInFlight() == 0 &&
           callbacksInFlight_.load(std::memory_order_acquire) == 0;
}

void PostIngestQueue::publishStageActivity(std::size_t index, bool active) {
    if (index >= kStageCount || index == static_cast<std::size_t>(Stage::Symbol)) {
        return;
    }
    static constexpr std::array<TuneAdvisor::PostIngestStage, kStageCount> kMap = {
        TuneAdvisor::PostIngestStage::Extraction, TuneAdvisor::PostIngestStage::KnowledgeGraph,
        TuneAdvisor::PostIngestStage::Symbol,     TuneAdvisor::PostIngestStage::Entity,
        TuneAdvisor::PostIngestStage::Title,
    };
    std::lock_guard<std::mutex> lock(lifecycleMutex_);
    if (active && !stageActivityPublished_[index]) {
        stageActivityTokens_[index] = TuneAdvisor::acquirePostIngestStageActivity(kMap[index]);
        stageActivityPublished_[index] = true;
    } else if (!active && stageActivityPublished_[index]) {
        TuneAdvisor::releasePostIngestStageActivity(kMap[index], stageActivityTokens_[index]);
        stageActivityTokens_[index] = 0;
        stageActivityPublished_[index] = false;
    }
}

void PostIngestQueue::registerWakeTimer(Stage stage,
                                        std::shared_ptr<boost::asio::steady_timer> timer) {
    const auto idx = static_cast<std::size_t>(stage);
    if (idx < kStageCount) {
        std::lock_guard<std::mutex> lock(wakeTimerMutex_);
        wakeTimers_[idx] = std::move(timer);
    }
}

void PostIngestQueue::clearWakeTimer(Stage stage) {
    const auto idx = static_cast<std::size_t>(stage);
    if (idx < kStageCount) {
        std::lock_guard<std::mutex> lock(wakeTimerMutex_);
        wakeTimers_[idx].reset();
    }
}

void PostIngestQueue::signalWake(Stage stage) {
    const auto idx = static_cast<std::size_t>(stage);
    if (idx >= kStageCount) {
        return;
    }
    std::shared_ptr<boost::asio::steady_timer> timer;
    {
        std::lock_guard<std::mutex> lock(wakeTimerMutex_);
        timer = wakeTimers_[idx];
    }
    if (!timer) {
        return;
    }
    try {
        // Capture executor before moving `timer` into the lambda (MSVC evaluates arguments
        // right-to-left, which would dereference a moved-from shared_ptr).
        auto exec = timer->get_executor();
        boost::asio::post(exec, [timer = std::move(timer)]() {
            try {
                timer->cancel();
            } catch (...) {
            }
        });
    } catch (...) {
    }
}

void PostIngestQueue::signalAllWakes() {
    std::array<std::shared_ptr<boost::asio::steady_timer>, kStageCount> timers;
    {
        std::lock_guard<std::mutex> lock(wakeTimerMutex_);
        timers = wakeTimers_;
    }
    for (auto& timer : timers) {
        if (!timer) {
            continue;
        }
        try {
            auto exec = timer->get_executor();
            boost::asio::post(exec, [timer = std::move(timer)]() {
                try {
                    timer->cancel();
                } catch (...) {
                }
            });
        } catch (...) {
        }
    }
}

void PostIngestQueue::start() {
    if (!coordinator_) {
        spdlog::warn("[PostIngestQueue] Cannot start without WorkCoordinator");
        return;
    }
    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        const auto state = lifecycle_.load(std::memory_order_acquire);
        if (state == QueueLifecycle::Stopping) {
            return;
        }
        if (state == QueueLifecycle::Idle || state == QueueLifecycle::Stopped) {
            stop_.store(false, std::memory_order_release);
            lifecycle_.store(QueueLifecycle::Running, std::memory_order_release);
        }
    }
    refreshStageAvailability();

    auto launch = [this](Stage stage, auto loopFn) {
        const auto idx = static_cast<std::size_t>(stage);
        bool expected = false;
        if (!stageStarted_[idx].compare_exchange_strong(expected, true,
                                                        std::memory_order_acq_rel)) {
            return;
        }
        auto strand = coordinator_->makeStrand();
        coordinator_->spawnDetached(
            strand, [this, idx, loopFn = std::move(loopFn)]() -> boost::asio::awaitable<void> {
                struct ExitGuard {
                    PostIngestQueue* self;
                    std::size_t idx;
                    ~ExitGuard() {
                        self->clearWakeTimer(static_cast<Stage>(idx));
                        self->publishStageActivity(idx, false);
                        {
                            std::lock_guard<std::mutex> lock(self->lifecycleMutex_);
                            self->stageStarted_[idx].store(false, std::memory_order_release);
                            self->lifecycleCv_.notify_all();
                        }
                    }
                } guard{this, idx};
                co_await loopFn();
            });
    };

    launch(Stage::Extraction, [this]() { return extractionLoop(); });
    if (graphComponent_) {
        launch(Stage::KnowledgeGraph, [this]() { return kgLoop(); });
    }
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        if (!entityProviders_.empty()) {
            launch(Stage::Entity, [this]() { return entityLoop(); });
        }
        if (titleExtractor_) {
            launch(Stage::Title, [this]() { return titleLoop(); });
        }
    }
}

void PostIngestQueue::notifyLifecycle() {
    std::lock_guard<std::mutex> lock(lifecycleMutex_);
    lifecycleCv_.notify_all();
}

void PostIngestQueue::stop() {
    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        const auto state = lifecycle_.load(std::memory_order_acquire);
        if (state == QueueLifecycle::Stopping || state == QueueLifecycle::Stopped) {
            return;
        }
        lifecycle_.store(QueueLifecycle::Stopping, std::memory_order_release);
        stop_.store(true, std::memory_order_release);
    }
    for (std::size_t i = 0; i < kStageCount; ++i) {
        publishStageActivity(i, false);
    }
    cancelPendingKgJobs(/*countAsDrop=*/false, "shutdown");
    signalAllWakes();
    {
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        std::size_t waitRounds = 0;
        while (!shutdownQuiesced()) {
            if (lifecycleCv_.wait_for(lock, std::chrono::milliseconds(500),
                                      [this]() { return shutdownQuiesced(); })) {
                break;
            }
            lock.unlock();
            signalAllWakes();
            lock.lock();
            ++waitRounds;
            if (waitRounds % 4 == 0) {
                spdlog::warn("[PostIngestQueue] Waiting for in-flight stage work to quiesce "
                             "(inFlight={}, callbacks={})",
                             totalInFlight(), callbacksInFlight_.load(std::memory_order_acquire));
            }
            if (coordinator_ && !coordinator_->isRunning() && waitRounds >= 4) {
                spdlog::warn("[PostIngestQueue] WorkCoordinator already stopped before "
                             "PostIngestQueue quiesced; exiting stop()");
                break;
            }
        }
        lifecycle_.store(QueueLifecycle::Stopped, std::memory_order_release);
    }
    if (contentIndexWriter_) {
        // ContentIndexWriter has no background thread to stop.
    }
}

void PostIngestQueue::pauseStage(Stage stage) {
    const auto idx = static_cast<std::size_t>(stage);
    if (idx < kStageCount) {
        stagePaused_[idx].store(true, std::memory_order_release);
        refreshStageAvailability();
    }
}

void PostIngestQueue::resumeStage(Stage stage) {
    const auto idx = static_cast<std::size_t>(stage);
    if (idx < kStageCount) {
        stagePaused_[idx].store(false, std::memory_order_release);
        refreshStageAvailability();
        signalWake(stage);
    }
}

bool PostIngestQueue::isStagePaused(Stage stage) const {
    const auto idx = static_cast<std::size_t>(stage);
    return idx < kStageCount && stagePaused_[idx].load(std::memory_order_acquire);
}

void PostIngestQueue::setKnowledgeGraphEnabled(bool enabled) {
    bool wasEnabled = false;
    std::deque<InternalEventBus::KgJob> cancelled;
    {
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        wasEnabled = knowledgeGraphEnabled_.exchange(enabled, std::memory_order_acq_rel);
        if (!enabled) {
            cancelled.swap(pendingKgJobs_);
        }
    }
    router_.setEnabled("kg", enabled);
    for (auto& job : cancelled) {
        if (job.knowledgeGraphCompletion && !job.knowledgeGraphToken.empty() && writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::kgDispatch/disableAcknowledgement";
            batch->ops.emplace_back(AcknowledgeKnowledgeGraphOp{
                job.documentId, job.knowledgeGraphToken, job.knowledgeGraphCompletion});
            enqueueWriteBatch(*writeCoordinator_, std::move(batch), "KG disable acknowledgement",
                              stop_);
        }
    }
    refreshStageAvailability();
    if (enabled && !wasEnabled) {
        signalWake(Stage::KnowledgeGraph);
        if (pendingKgJobCount() > 0) {
            schedulePendingKgDrain();
        }
    }
}

void PostIngestQueue::pauseAll() {
    for (std::size_t i = 0; i < kStageCount; ++i) {
        stagePaused_[i].store(true, std::memory_order_release);
    }
    refreshStageAvailability();
}

void PostIngestQueue::resumeAll() {
    for (std::size_t i = 0; i < kStageCount; ++i) {
        stagePaused_[i].store(false, std::memory_order_release);
    }
    refreshStageAvailability();
    signalAllWakes();
}

void PostIngestQueue::refreshStageAvailability() {
    const bool running = lifecycle_.load(std::memory_order_acquire) == QueueLifecycle::Running;
    const bool extractionActive = running && !stagePaused_[0].load(std::memory_order_acquire);
    publishStageActivity(0, extractionActive);

    const bool kgActive = running && graphComponent_ != nullptr &&
                          knowledgeGraphEnabled_.load(std::memory_order_acquire) &&
                          !stagePaused_[1].load(std::memory_order_acquire);
    publishStageActivity(1, kgActive);

    // The symbol stage was retired in v0.20; its slot stays so stage indices remain stable.
    publishStageActivity(2, false);

    bool entityCapable = false;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        entityCapable = !entityProviders_.empty();
    }
    const bool entityActive =
        running && entityCapable && !stagePaused_[3].load(std::memory_order_acquire);
    publishStageActivity(3, entityActive);

    const bool titleActive =
        running && hasTitleExtractor() && !stagePaused_[4].load(std::memory_order_acquire);
    publishStageActivity(4, titleActive);
}

void PostIngestQueue::setEntityProviders(
    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> providers) {
    bool hasProviders = false;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        entityProviders_ = std::move(providers);
        hasProviders = !entityProviders_.empty();
    }
    refreshStageAvailability();
    if (hasProviders && coordinator_ &&
        lifecycle_.load(std::memory_order_acquire) == QueueLifecycle::Running &&
        !stageStarted_[static_cast<std::size_t>(Stage::Entity)].load(std::memory_order_acquire) &&
        anyStageStarted()) {
        start();
    }
    if (hasProviders) {
        requeueMissedEntityExtractions();
    }
}

void PostIngestQueue::setTitleExtractor(search::EntityExtractionFunc extractor) {
    bool hasExtractor = false;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        titleExtractor_ = std::move(extractor);
        hasExtractor = static_cast<bool>(titleExtractor_);
    }
    refreshStageAvailability();
    if (hasExtractor && coordinator_ &&
        lifecycle_.load(std::memory_order_acquire) == QueueLifecycle::Running &&
        !stageStarted_[static_cast<std::size_t>(Stage::Title)].load(std::memory_order_acquire) &&
        anyStageStarted()) {
        start();
    }
}

search::EntityExtractionFunc PostIngestQueue::getTitleExtractor() const {
    std::lock_guard<std::mutex> lock(configMutex_);
    return titleExtractor_;
}

bool PostIngestQueue::hasTitleExtractor() const {
    std::lock_guard<std::mutex> lock(configMutex_);
    return static_cast<bool>(titleExtractor_);
}

void PostIngestQueue::requeueMissedEntityExtractions() {
    if (!meta_) {
        return;
    }
    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> providers;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        providers = entityProviders_;
    }
    if (providers.empty()) {
        return;
    }

    metadata::DocumentQueryOptions opts;
    auto result = meta_->queryDocuments(opts);
    if (!result) {
        spdlog::warn("[PostIngestQueue] Failed to query documents for entity re-queue: {}",
                     result.error().message);
        return;
    }

    std::size_t dispatched = 0;
    for (const auto& doc : result.value()) {
        bool supported = false;
        for (const auto& prov : providers) {
            if (prov && prov->supports(doc.fileExtension)) {
                supported = true;
                break;
            }
        }
        if (supported) {
            dispatchToEntityChannel(doc.sha256Hash, doc.id, doc.filePath, doc.fileExtension,
                                    nullptr);
            ++dispatched;
        }
    }
    if (dispatched > 0) {
        spdlog::info(
            "[PostIngestQueue] Re-queued {} already-indexed documents for entity extraction",
            dispatched);
    }
}

void PostIngestQueue::enqueue(Task t) {
    if (stop_.load(std::memory_order_acquire) || !postIngestChannel_) {
        return;
    }
    InternalEventBus::PostIngestTask item;
    item.hash = std::move(t.hash);
    item.mime = std::move(t.mime);
    item.documentId = t.documentId;
    item.filePath = std::move(t.filePath);
    item.noEmbeddings = t.noEmbeddings;

    std::size_t attempts = 0;
    while (!stop_.load(std::memory_order_acquire)) {
        if (postIngestChannel_->try_push(item)) {
            wasActive_.store(true, std::memory_order_release);
            InternalEventBus::instance().incPostQueued();
            TuningManager::notifyWakeup();
            signalWake(Stage::Extraction);
            return;
        }
        if (attempts == 0) {
            backpressureRejects_.fetch_add(1, std::memory_order_relaxed);
        }
        ++attempts;
        if (attempts < 4) {
            std::this_thread::yield();
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
}

void PostIngestQueue::enqueueBatch(std::vector<Task> tasks) {
    enqueueBatchToChannel(std::move(tasks), postIngestChannel_, "bulk");
}

void PostIngestQueue::enqueueRpcBatch(std::vector<Task> tasks) {
    enqueueBatchToChannel(std::move(tasks), postIngestRpcChannel_, "rpc");
}

void PostIngestQueue::enqueueBatchToChannel(
    std::vector<Task> tasks,
    const std::shared_ptr<SpscQueue<InternalEventBus::PostIngestTask>>& channel,
    const char* /*operation*/) {
    if (stop_.load(std::memory_order_acquire) || !channel || tasks.empty()) {
        return;
    }
    std::size_t pushed = 0;
    for (auto& t : tasks) {
        InternalEventBus::PostIngestTask item;
        item.hash = std::move(t.hash);
        item.mime = std::move(t.mime);
        item.documentId = t.documentId;
        item.filePath = std::move(t.filePath);
        item.noEmbeddings = t.noEmbeddings;
        std::size_t attempts = 0;
        while (!stop_.load(std::memory_order_acquire)) {
            if (channel->try_push(item)) {
                ++pushed;
                if (pushed == 1) {
                    signalWake(Stage::Extraction);
                }
                break;
            }
            if (attempts == 0) {
                backpressureRejects_.fetch_add(1, std::memory_order_relaxed);
            }
            ++attempts;
            if (attempts < 4) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }
    if (pushed > 0) {
        wasActive_.store(true, std::memory_order_release);
        for (std::size_t i = 0; i < pushed; ++i) {
            InternalEventBus::instance().incPostQueued();
        }
        TuningManager::notifyWakeup();
        signalWake(Stage::Extraction);
    }
}

bool PostIngestQueue::tryEnqueue(const Task& t) {
    return tryEnqueue(Task{t});
}

bool PostIngestQueue::tryEnqueue(Task&& t) {
    if (stop_.load(std::memory_order_acquire) || !postIngestChannel_) {
        return false;
    }
    if (isKgChannelBackpressured()) {
        backpressureRejects_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    InternalEventBus::PostIngestTask item;
    item.hash = std::move(t.hash);
    item.mime = std::move(t.mime);
    item.documentId = t.documentId;
    item.filePath = std::move(t.filePath);
    item.noEmbeddings = t.noEmbeddings;
    if (!postIngestChannel_->try_push(std::move(item))) {
        backpressureRejects_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    wasActive_.store(true, std::memory_order_release);
    InternalEventBus::instance().incPostQueued();
    TuningManager::notifyWakeup();
    signalWake(Stage::Extraction);
    return true;
}

std::size_t PostIngestQueue::size() const {
    const std::size_t normalDepth = postIngestChannel_ ? postIngestChannel_->size_approx() : 0;
    const std::size_t rpcDepth = postIngestRpcChannel_ ? postIngestRpcChannel_->size_approx() : 0;
    return normalDepth + rpcDepth;
}

std::size_t PostIngestQueue::kgQueueDepth() const {
    const std::size_t chDepth = kgChannel_ ? kgChannel_->size_approx() : 0;
    return chDepth + pendingKgJobCount();
}

std::size_t PostIngestQueue::entityQueueDepth() const {
    return entityChannel_ ? entityChannel_->size_approx() : 0;
}

std::size_t PostIngestQueue::titleQueueDepth() const {
    return titleChannel_ ? titleChannel_->size_approx() : 0;
}

double PostIngestQueue::kgChannelFillRatio(std::size_t* depthOut, std::size_t* capacityOut) const {
    const std::size_t depth = kgQueueDepth();
    const std::size_t cap = kgChannel_ ? std::max<std::size_t>(1u, kgChannel_->capacity()) : 1u;
    if (depthOut) {
        *depthOut = depth;
    }
    if (capacityOut) {
        *capacityOut = cap;
    }
    return static_cast<double>(depth) / static_cast<double>(cap);
}

bool PostIngestQueue::isKgChannelBackpressured() const {
    if (!knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
        return false;
    }
    return kgChannelFillRatio() >= kKgBackpressureThreshold;
}

void PostIngestQueue::recordTiming(TimingPhase phase,
                                   std::chrono::steady_clock::time_point start) noexcept {
    const auto now = std::chrono::steady_clock::now();
    const auto us = static_cast<std::uint64_t>(std::max<long long>(
        0, std::chrono::duration_cast<std::chrono::microseconds>(now - start).count()));
    const auto startMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(start.time_since_epoch()).count();
    const auto endMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    auto& slot = timings_[static_cast<std::size_t>(phase)];
    std::int64_t expectedFirst = 0;
    slot.firstStartMs.compare_exchange_strong(expectedFirst, startMs, std::memory_order_relaxed);
    yams::core::atomic_max(slot.lastEndMs, endMs);
    slot.calls.fetch_add(1, std::memory_order_relaxed);
    slot.totalUs.fetch_add(us, std::memory_order_relaxed);
    yams::core::atomic_max(slot.maxUs, us);
}

void PostIngestQueue::recordTimingDuration(TimingPhase phase,
                                           std::chrono::steady_clock::duration elapsed) noexcept {
    const auto us = static_cast<std::uint64_t>(std::max<long long>(
        0, std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count()));
    const auto stampMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now().time_since_epoch())
                             .count();
    auto& slot = timings_[static_cast<std::size_t>(phase)];
    std::int64_t expectedFirst = 0;
    slot.firstStartMs.compare_exchange_strong(expectedFirst, stampMs, std::memory_order_relaxed);
    yams::core::atomic_max(slot.lastEndMs, stampMs);
    slot.calls.fetch_add(1, std::memory_order_relaxed);
    slot.totalUs.fetch_add(us, std::memory_order_relaxed);
    yams::core::atomic_max(slot.maxUs, us);
}

void PostIngestQueue::recordTimingAggregate(TimingPhase phase, std::uint64_t calls,
                                            std::uint64_t totalUs, std::uint64_t maxUs) noexcept {
    if (calls == 0) {
        return;
    }
    const auto stampMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now().time_since_epoch())
                             .count();
    auto& slot = timings_[static_cast<std::size_t>(phase)];
    std::int64_t expectedFirst = 0;
    slot.firstStartMs.compare_exchange_strong(expectedFirst, stampMs, std::memory_order_relaxed);
    yams::core::atomic_max(slot.lastEndMs, stampMs);
    slot.calls.fetch_add(calls, std::memory_order_relaxed);
    slot.totalUs.fetch_add(totalUs, std::memory_order_relaxed);
    yams::core::atomic_max(slot.maxUs, maxUs);
}

PostIngestQueue::MetricsSnapshot PostIngestQueue::metricsSnapshot() const {
    MetricsSnapshot snapshot;
    for (std::size_t i = 0; i < kTimingPhaseCount; ++i) {
        const auto calls = timings_[i].calls.load(std::memory_order_relaxed);
        if (calls == 0) {
            continue;
        }
        const auto totalUs = timings_[i].totalUs.load(std::memory_order_relaxed);
        const auto maxUs = timings_[i].maxUs.load(std::memory_order_relaxed);
        Timing t;
        t.calls = calls;
        t.totalUs = totalUs;
        t.maxUs = maxUs;
        t.totalMs = totalUs / 1000u;
        t.maxMs = maxUs / 1000u;
        t.firstStartMs = timings_[i].firstStartMs.load(std::memory_order_relaxed);
        t.lastEndMs = timings_[i].lastEndMs.load(std::memory_order_relaxed);
        snapshot.timings.emplace(kTimingPhaseNames[i], t);
    }
    snapshot.batches.extractionBatches = extractionBatches_.load(std::memory_order_relaxed);
    snapshot.batches.extractionTasks = extractionTasks_.load(std::memory_order_relaxed);
    snapshot.batches.extractionSuccesses = extractionSuccesses_.load(std::memory_order_relaxed);
    snapshot.batches.extractionFailures = extractionFailures_.load(std::memory_order_relaxed);
    snapshot.batches.embedJobsEmitted = embedJobsEmitted_.load(std::memory_order_relaxed);
    snapshot.batches.embedDocsEmitted = embedDocsEmitted_.load(std::memory_order_relaxed);
    snapshot.batches.embedPreparedDocsEmitted =
        embedPreparedDocsEmitted_.load(std::memory_order_relaxed);
    snapshot.batches.embedHashOnlyDocsEmitted =
        embedHashOnlyDocsEmitted_.load(std::memory_order_relaxed);
    snapshot.batches.contentIndexCalls = contentIndexCalls_.load(std::memory_order_relaxed);
    snapshot.batches.contentIndexEntries = contentIndexEntries_.load(std::memory_order_relaxed);
    snapshot.batches.contentIndexChunks = contentIndexChunks_.load(std::memory_order_relaxed);
    snapshot.batches.contentIndexMaxEntries =
        contentIndexMaxEntries_.load(std::memory_order_relaxed);
    snapshot.batches.contentIndexMaxChunkEntries =
        contentIndexMaxChunkEntries_.load(std::memory_order_relaxed);
    return snapshot;
}

void PostIngestQueue::resetMetrics() {
    for (auto& slot : timings_) {
        slot.calls.store(0, std::memory_order_relaxed);
        slot.totalUs.store(0, std::memory_order_relaxed);
        slot.maxUs.store(0, std::memory_order_relaxed);
        slot.firstStartMs.store(0, std::memory_order_relaxed);
        slot.lastEndMs.store(0, std::memory_order_relaxed);
    }
    extractionBatches_.store(0, std::memory_order_relaxed);
    extractionTasks_.store(0, std::memory_order_relaxed);
    extractionSuccesses_.store(0, std::memory_order_relaxed);
    extractionFailures_.store(0, std::memory_order_relaxed);
    embedJobsEmitted_.store(0, std::memory_order_relaxed);
    embedDocsEmitted_.store(0, std::memory_order_relaxed);
    embedPreparedDocsEmitted_.store(0, std::memory_order_relaxed);
    embedHashOnlyDocsEmitted_.store(0, std::memory_order_relaxed);
    contentIndexCalls_.store(0, std::memory_order_relaxed);
    contentIndexEntries_.store(0, std::memory_order_relaxed);
    contentIndexChunks_.store(0, std::memory_order_relaxed);
    contentIndexMaxEntries_.store(0, std::memory_order_relaxed);
    contentIndexMaxChunkEntries_.store(0, std::memory_order_relaxed);
}

void PostIngestQueue::checkDrainAndSignal() {
    if (stop_.load(std::memory_order_acquire)) {
        return;
    }
    if (totalInFlight() != 0 || size() != 0 || kgQueueDepth() != 0 || entityQueueDepth() != 0 ||
        titleQueueDepth() != 0) {
        return;
    }
    if (!wasActive_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    if (writeCoordinator_) {
        (void)writeCoordinator_->flush(std::chrono::seconds(30));
    }
    if (meta_) {
        meta_->signalCorpusStatsStale();
    }
    DrainCallback cb;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        cb = drainCallback_;
    }
    if (cb) {
        callbacksInFlight_.fetch_add(1, std::memory_order_acq_rel);
        try {
            cb();
        } catch (const std::exception& e) {
            spdlog::warn("[PostIngestQueue] drainCallback threw: {}", e.what());
        }
        {
            std::lock_guard<std::mutex> lock(lifecycleMutex_);
            callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
            lifecycleCv_.notify_all();
        }
    }
}

template <typename Job, typename PopFn, typename ProcessFn>
boost::asio::awaitable<void>
PostIngestQueue::runStageLoop(Stage stage, boost::asio::any_io_executor workerExecutor,
                              std::function<std::size_t()> maxConcurrentFn,
                              std::function<std::size_t()> batchSizeFn, PopFn popBatch,
                              ProcessFn processBatch) {
    const auto idx = static_cast<std::size_t>(stage);
    auto timer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    registerWakeTimer(stage, timer);

    auto idleDelay = std::chrono::milliseconds(5);
    // Idle back-off ceiling. Enqueue paths call signalWake(stage) to cancel this timer on its
    // executor, so active-ingest wakeup latency stays 0ms while idle stages avoid 4x20 = 80
    // timer wakeups/sec on an idle daemon (matches IngestService::channelPoller).
    auto maxIdleDelay = []() {
        auto snap = TuningSnapshotRegistry::instance().get();
        if (snap && snap->daemonIdle) {
            return std::chrono::milliseconds(std::max<uint32_t>(1u, TuneAdvisor::idleTickMs()));
        }
        uint32_t pollMs = snap ? snap->workerPollMs : TuneAdvisor::workerPollMs();
        return std::chrono::milliseconds(std::max<uint32_t>(1u, pollMs));
    };

    while (!stop_.load(std::memory_order_acquire)) {
        if (stagePaused_[idx].load(std::memory_order_acquire) ||
            !ResourceGovernor::instance().canAdmitWork()) {
            timer->expires_after(std::chrono::milliseconds(25));
            auto [ec] =
                co_await timer->async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
            (void)ec;
            continue;
        }

        const std::size_t maxConc = maxConcurrentFn();
        if (maxConc == 0 || stageInFlight_[idx].load(std::memory_order_acquire) >= maxConc) {
            timer->expires_after(std::chrono::milliseconds(10));
            auto [ec] =
                co_await timer->async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
            (void)ec;
            continue;
        }

        const std::size_t batchCap = std::max<std::size_t>(1u, batchSizeFn());
        // Reserve in-flight BEFORE popping so no concurrent stage can observe
        // (channel empty && totalInFlight == 0) in the gap between pop and post/coalesce.
        struct InFlightLease {
            PostIngestQueue* self;
            std::size_t idx;
            bool active{true};
            ~InFlightLease() {
                if (active) {
                    std::lock_guard<std::mutex> lock(self->lifecycleMutex_);
                    self->stageInFlight_[idx].fetch_sub(1, std::memory_order_acq_rel);
                    self->lifecycleCv_.notify_all();
                }
            }
            void release() noexcept { active = false; }
        };
        stageInFlight_[idx].fetch_add(1, std::memory_order_acq_rel);
        InFlightLease lease{this, idx};
        std::vector<Job> batch = popBatch(batchCap);
        if (batch.empty()) {
            lease.release();
            stageInFlight_[idx].fetch_sub(1, std::memory_order_acq_rel);
            // Signal drain BEFORE arming the idle sleep timer so callers reacting to
            // drainCallback (e.g. pauseAll() + tryEnqueue()) cannot race ahead of the loop's
            // top-of-iteration stagePaused_ check.
            checkDrainAndSignal();
            timer->expires_after(idleDelay);
            auto [ec] =
                co_await timer->async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
            if (ec == boost::asio::error::operation_aborted) {
                idleDelay = std::chrono::milliseconds(5);
            } else {
                checkDrainAndSignal();
                const auto cap = maxIdleDelay();
                if (idleDelay < cap) {
                    idleDelay = std::min(cap, idleDelay * 2);
                } else if (idleDelay > cap) {
                    idleDelay = cap;
                }
            }
            continue;
        }

        // Optional short coalesce window to fill partial batches under bursty ingest.
        // Use a dedicated local timer so incoming signalWake() calls do not abort coalescing
        // prematurely and force 1-doc SQLite write transactions.
        const auto baseCoalesceMs = batchCoalesceMs_.load(std::memory_order_relaxed);
        const auto coalesceMs =
            (baseCoalesceMs > 0)
                ? std::max<std::uint32_t>(baseCoalesceMs, stage == Stage::Extraction ? 12u : 16u)
                : 0u;
        if (coalesceMs > 0 && batch.size() < batchCap && !stop_.load(std::memory_order_acquire)) {
            boost::asio::steady_timer coalesceTimer(co_await boost::asio::this_coro::executor);
            coalesceTimer.expires_after(std::chrono::milliseconds(coalesceMs));
            auto [ec] = co_await coalesceTimer.async_wait(
                boost::asio::as_tuple(boost::asio::use_awaitable));
            (void)ec;
            auto extra = popBatch(batchCap - batch.size());
            if (!extra.empty()) {
                batch.insert(batch.end(), std::make_move_iterator(extra.begin()),
                             std::make_move_iterator(extra.end()));
            }
        }

        idleDelay = std::chrono::milliseconds(5);
        try {
            boost::asio::post(workerExecutor, [this, idx, stage, processBatch,
                                               jobs = std::move(batch)]() mutable {
                struct InFlightGuard {
                    PostIngestQueue* self;
                    std::size_t idx;
                    Stage stage;
                    ~InFlightGuard() {
                        self->signalWake(stage);
                        {
                            std::lock_guard<std::mutex> lock(self->lifecycleMutex_);
                            self->stageInFlight_[idx].fetch_sub(1, std::memory_order_acq_rel);
                            self->lifecycleCv_.notify_all();
                        }
                    }
                } guard{this, idx, stage};
                try {
                    processBatch(std::move(jobs));
                } catch (const std::exception& e) {
                    spdlog::error("[PostIngestQueue] Stage {} batch threw: {}", kStageNames[idx],
                                  e.what());
                }
            });
            lease.release();
        } catch (const std::exception& e) {
            spdlog::error("[PostIngestQueue] Failed to post Stage {} batch: {}", kStageNames[idx],
                          e.what());
        } catch (...) {
            spdlog::error("[PostIngestQueue] Failed to post Stage {} batch (unknown error)",
                          kStageNames[idx]);
        }
    }
}

boost::asio::awaitable<void> PostIngestQueue::extractionLoop() {
    auto popFn = [this](std::size_t limit) -> std::vector<InternalEventBus::PostIngestTask> {
        std::vector<InternalEventBus::PostIngestTask> batch;
        batch.reserve(limit);
        InternalEventBus::PostIngestTask item;
        // Priority intake: drain RPC channel before bulk channel using the interactive quota.
        while (batch.size() < limit && postIngestRpcChannel_ &&
               postIngestRpcChannel_->try_pop(item)) {
            batch.push_back(std::move(item));
        }
        if (!batch.empty()) {
            return batch;
        }
        while (batch.size() < limit && postIngestChannel_ && postIngestChannel_->try_pop(item)) {
            batch.push_back(std::move(item));
        }
        return batch;
    };
    auto batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        if (postIngestRpcChannel_ && postIngestRpcChannel_->size_approx() > 0) {
            return std::max<std::size_t>(1u, tuned / 2u);
        }
        return tuned;
    };
    co_await runStageLoop<InternalEventBus::PostIngestTask>(
        Stage::Extraction, coordinator_->getExecutor(), &maxExtractionConcurrent, batchSizeFn,
        popFn, [this](std::vector<InternalEventBus::PostIngestTask>&& tasks) {
            processExtractionBatch(std::move(tasks));
        });
}

boost::asio::awaitable<void> PostIngestQueue::kgLoop() {
    auto popFn = [this](std::size_t limit) -> std::vector<InternalEventBus::KgJob> {
        std::vector<InternalEventBus::KgJob> batch;
        batch.reserve(limit);
        InternalEventBus::KgJob item;
        while (batch.size() < limit && kgChannel_ && kgChannel_->try_pop(item)) {
            batch.push_back(std::move(item));
        }
        return batch;
    };
    auto batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveBatchSize(kgQueueDepth(), tuned, 32u);
    };
    co_await runStageLoop<InternalEventBus::KgJob>(
        Stage::KnowledgeGraph, coordinator_->getExecutor(), &maxKgConcurrent, batchSizeFn, popFn,
        [this](std::vector<InternalEventBus::KgJob>&& jobs) {
            processKnowledgeGraphBatch(std::move(jobs));
        });
}

boost::asio::awaitable<void> PostIngestQueue::entityLoop() {
    auto popFn = [this](std::size_t limit) -> std::vector<InternalEventBus::EntityExtractionJob> {
        std::vector<InternalEventBus::EntityExtractionJob> batch;
        batch.reserve(limit);
        InternalEventBus::EntityExtractionJob item;
        while (batch.size() < limit && entityChannel_ && entityChannel_->try_pop(item)) {
            batch.push_back(std::move(item));
        }
        return batch;
    };
    auto batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveBatchSize(entityQueueDepth(), tuned, 16u);
    };
    auto exec =
        entityCoordinator_ ? entityCoordinator_->getExecutor() : coordinator_->getExecutor();
    co_await runStageLoop<InternalEventBus::EntityExtractionJob>(
        Stage::Entity, exec, &maxEntityConcurrent, batchSizeFn, popFn,
        [this](std::vector<InternalEventBus::EntityExtractionJob>&& jobs) {
            processEntityExtractionBatch(std::move(jobs));
        });
}

boost::asio::awaitable<void> PostIngestQueue::titleLoop() {
    auto popFn = [this](std::size_t limit) -> std::vector<InternalEventBus::TitleExtractionJob> {
        std::vector<InternalEventBus::TitleExtractionJob> batch;
        batch.reserve(limit);
        InternalEventBus::TitleExtractionJob item;
        while (batch.size() < limit && titleChannel_ && titleChannel_->try_pop(item)) {
            batch.push_back(std::move(item));
        }
        return batch;
    };
    auto batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveBatchSize(titleQueueDepth(), tuned, 16u);
    };
    co_await runStageLoop<InternalEventBus::TitleExtractionJob>(
        Stage::Title, coordinator_->getExecutor(), &maxTitleConcurrent, batchSizeFn, popFn,
        [this](std::vector<InternalEventBus::TitleExtractionJob>&& jobs) {
            processTitleExtractionBatch(std::move(jobs));
        });
}

std::shared_ptr<std::vector<std::byte>> PostIngestQueue::getOrLoadDispatchContent(
    const std::string& hash,
    std::unordered_map<std::string, std::shared_ptr<std::vector<std::byte>>>& contentByHash) {
    if (!store_) {
        return nullptr;
    }
    if (auto it = contentByHash.find(hash); it != contentByHash.end()) {
        return it->second;
    }
    auto contentResult = store_->retrieveBytes(hash);
    if (!contentResult) {
        return nullptr;
    }
    auto bytes = std::make_shared<std::vector<std::byte>>(std::move(contentResult.value()));
    contentByHash.emplace(hash, bytes);
    return bytes;
}

void PostIngestQueue::registerDefaultRoutes() {
    router_.upsert(Router::Route{
        .name = "embed",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 40,
        .enabled = true,
        .match = [](const PreparedMetadataEntry& prepared) { return prepared.shouldDispatchEmbed; },
        .run =
            [this](std::span<PreparedMetadataEntry* const> matched, DispatchBatchContext& ctx) {
                if (!ctx.allowEmbed) {
                    return;
                }
                dispatchEmbedRoute(matched, ctx);
            },
    });

    router_.upsert(Router::Route{
        .name = "kg",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 30,
        .enabled = knowledgeGraphEnabled_.load(std::memory_order_acquire),
        .match =
            [this](const PreparedMetadataEntry& prepared) {
                return prepared.shouldDispatchKg &&
                       knowledgeGraphEnabled_.load(std::memory_order_acquire);
            },
        .run =
            [this](std::span<PreparedMetadataEntry* const> matched, DispatchBatchContext& ctx) {
                for (const auto* prepared : matched) {
                    const auto t0 = std::chrono::steady_clock::now();
                    std::shared_ptr<KnowledgeGraphCompletion> completion;
                    if (auto it = ctx.kgCompletions.find(prepared); it != ctx.kgCompletions.end()) {
                        completion = it->second;
                    }
                    dispatchToKgChannel(prepared->hash, prepared->documentId, prepared->filePath,
                                        prepared->tags, prepared->contentBytes,
                                        prepared->knowledgeGraphToken, std::move(completion));
                    recordTimingDuration(TimingPhase::DispatchKgEnqueue,
                                         std::chrono::steady_clock::now() - t0);
                }
            },
    });

    router_.upsert(Router::Route{
        .name = "entity",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 20,
        .enabled = true,
        .match =
            [](const PreparedMetadataEntry& prepared) { return prepared.shouldDispatchEntity; },
        .run =
            [this](std::span<PreparedMetadataEntry* const> matched, DispatchBatchContext& ctx) {
                for (const auto* prepared : matched) {
                    std::shared_ptr<std::vector<std::byte>> contentBytes = prepared->contentBytes;
                    if (!contentBytes) {
                        const auto loadStart = std::chrono::steady_clock::now();
                        contentBytes = getOrLoadDispatchContent(prepared->hash, ctx.contentByHash);
                        recordTimingDuration(TimingPhase::DispatchContentLoad,
                                             std::chrono::steady_clock::now() - loadStart);
                    }
                    const auto t0 = std::chrono::steady_clock::now();
                    dispatchToEntityChannel(prepared->hash, prepared->documentId,
                                            prepared->filePath, prepared->extension,
                                            std::move(contentBytes));
                    recordTimingDuration(TimingPhase::DispatchEntityEnqueue,
                                         std::chrono::steady_clock::now() - t0);
                }
            },
    });

    router_.upsert(Router::Route{
        .name = "title",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 10,
        .enabled = true,
        .match = [](const PreparedMetadataEntry& prepared) { return prepared.shouldDispatchTitle; },
        .run =
            [this](std::span<PreparedMetadataEntry* const> matched, DispatchBatchContext& ctx) {
                for (const auto* prepared : matched) {
                    const auto t0 = std::chrono::steady_clock::now();
                    std::shared_ptr<KnowledgeGraphCompletion> completion;
                    if (auto it = ctx.kgCompletions.find(prepared); it != ctx.kgCompletions.end()) {
                        completion = it->second;
                    }
                    dispatchToTitleChannel(prepared->hash, prepared->documentId,
                                           prepared->titleTextSnippet, prepared->title,
                                           prepared->filePath, prepared->language,
                                           prepared->mimeType, prepared->preserveTitle,
                                           prepared->knowledgeGraphToken, std::move(completion));
                    recordTimingDuration(TimingPhase::DispatchTitleEnqueue,
                                         std::chrono::steady_clock::now() - t0);
                }
            },
    });
}

void PostIngestQueue::dispatchViaRouter(std::vector<PreparedMetadataEntry>& entries,
                                        bool allowEmbed) {
    if (entries.empty()) {
        return;
    }
    DispatchBatchContext ctx;
    ctx.allowEmbed = allowEmbed;
    router_.dispatchBatch(
        ExtractionRoutePhase::Enrich, std::span<PreparedMetadataEntry>(entries), ctx,
        [](const Router::DispatchPlan& plan, DispatchBatchContext& batchCtx) {
            std::unordered_map<const PreparedMetadataEntry*, std::pair<bool, bool>> kgParticipants;
            for (const auto& planned : plan.routes) {
                if (!planned.route) {
                    continue;
                }
                const bool isKg = (planned.route->name == "kg");
                const bool isTitle = (planned.route->name == "title");
                if (!isKg && !isTitle) {
                    continue;
                }
                for (const auto* doc : planned.matched) {
                    if (doc && !doc->knowledgeGraphToken.empty()) {
                        auto& flags = kgParticipants[doc];
                        flags.first = flags.first || isKg;
                        flags.second = flags.second || isTitle;
                    }
                }
            }
            for (const auto& [doc, flags] : kgParticipants) {
                if (flags.first || flags.second) {
                    batchCtx.kgCompletions.emplace(
                        doc, std::make_shared<KnowledgeGraphCompletion>(flags.first, flags.second));
                }
            }
        });
}

std::size_t PostIngestQueue::pendingKgJobCount() const {
    std::lock_guard<std::mutex> lock(pendingKgMutex_);
    return pendingKgJobs_.size();
}

void PostIngestQueue::deferKgJob(InternalEventBus::KgJob job) {
    std::lock_guard<std::mutex> lock(pendingKgMutex_);
    pendingKgJobs_.push_back(std::move(job));
}

void PostIngestQueue::cancelPendingKgJobs(bool countAsDrop, const char* /*reason*/) {
    std::deque<InternalEventBus::KgJob> cancelled;
    {
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        cancelled.swap(pendingKgJobs_);
    }
    for (auto& job : cancelled) {
        if (countAsDrop) {
            InternalEventBus::instance().incKgDropped();
        }
        if (job.knowledgeGraphCompletion && !job.knowledgeGraphToken.empty() && writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::kgDispatch/cancelAcknowledgement";
            batch->ops.emplace_back(AcknowledgeKnowledgeGraphOp{
                job.documentId, job.knowledgeGraphToken, job.knowledgeGraphCompletion});
            enqueueWriteBatch(*writeCoordinator_, std::move(batch), "KG cancel acknowledgement",
                              stop_);
        }
    }
}

boost::asio::awaitable<void> PostIngestQueue::drainPendingKgJobs() {
    auto exec = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer retryTimer(exec);
    while (!stop_.load(std::memory_order_acquire)) {
        bool pushed = false;
        bool done = false;
        {
            std::lock_guard<std::mutex> lock(pendingKgMutex_);
            if (!knowledgeGraphEnabled_.load(std::memory_order_acquire) || pendingKgJobs_.empty()) {
                done = true;
            } else if (kgChannel_ && kgChannel_->try_push(pendingKgJobs_.front())) {
                pendingKgJobs_.pop_front();
                pushed = true;
            }
        }
        if (done) {
            break;
        }
        if (pushed) {
            InternalEventBus::instance().incKgQueued();
            TuningManager::notifyWakeup();
            signalWake(Stage::KnowledgeGraph);
            continue;
        }
        retryTimer.expires_after(std::chrono::milliseconds(10));
        auto [ec] =
            co_await retryTimer.async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
        if (ec) {
            break;
        }
    }
}

void PostIngestQueue::schedulePendingKgDrain() {
    if (!coordinator_ || !coordinator_->isRunning()) {
        const bool countAsDrop = knowledgeGraphEnabled_.load(std::memory_order_acquire);
        cancelPendingKgJobs(countAsDrop, "KG drain scheduler unavailable");
        return;
    }
    bool expected = false;
    if (!pendingKgDrainScheduled_.compare_exchange_strong(expected, true,
                                                          std::memory_order_acq_rel)) {
        return;
    }
    callbacksInFlight_.fetch_add(1, std::memory_order_acq_rel);
    try {
        boost::asio::co_spawn(
            coordinator_->getExecutor(), drainPendingKgJobs(), [this](std::exception_ptr error) {
                pendingKgDrainScheduled_.store(false, std::memory_order_release);
                if (error) {
                    try {
                        std::rethrow_exception(error);
                    } catch (const std::exception& ex) {
                        spdlog::error("[PostIngestQueue] pending KG drain failed: {}", ex.what());
                    } catch (...) {
                        spdlog::error(
                            "[PostIngestQueue] pending KG drain failed with unknown exception");
                    }
                }
                if (pendingKgJobCount() > 0 && !stop_.load(std::memory_order_acquire) &&
                    knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
                    schedulePendingKgDrain();
                }
                {
                    std::lock_guard<std::mutex> lock(lifecycleMutex_);
                    callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
                    lifecycleCv_.notify_all();
                }
            });
    } catch (...) {
        pendingKgDrainScheduled_.store(false, std::memory_order_release);
        cancelPendingKgJobs(knowledgeGraphEnabled_.load(std::memory_order_acquire),
                            "KG drain scheduling failure");
        {
            std::lock_guard<std::mutex> lock(lifecycleMutex_);
            callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
            lifecycleCv_.notify_all();
        }
    }
}

void PostIngestQueue::dispatchToKgChannel(
    const std::string& hash, int64_t docId, const std::string& filePath,
    std::vector<std::string> tags, std::shared_ptr<std::vector<std::byte>> contentBytes,
    const std::string& knowledgeGraphToken,
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion) {
    InternalEventBus::KgJob job;
    job.hash = hash;
    job.documentId = docId;
    job.filePath = filePath;
    job.tags = std::move(tags);
    job.contentBytes = std::move(contentBytes);
    job.enqueuedAt = std::chrono::steady_clock::now();
    job.knowledgeGraphToken = knowledgeGraphToken;
    job.knowledgeGraphCompletion = knowledgeGraphCompletion;

    if (!knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
        if (knowledgeGraphCompletion && !knowledgeGraphToken.empty() && writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::kgDispatch/disableAcknowledgement";
            batch->ops.emplace_back(
                AcknowledgeKnowledgeGraphOp{docId, knowledgeGraphToken, knowledgeGraphCompletion});
            enqueueWriteBatch(*writeCoordinator_, std::move(batch), "KG disable acknowledgement",
                              stop_);
        }
        return;
    }

    if (stop_.load(std::memory_order_acquire) || !kgChannel_) {
        InternalEventBus::instance().incKgDropped();
        if (knowledgeGraphCompletion && !knowledgeGraphToken.empty() && writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::kgDispatch/dropAcknowledgement";
            batch->ops.emplace_back(
                AcknowledgeKnowledgeGraphOp{docId, knowledgeGraphToken, knowledgeGraphCompletion});
            enqueueWriteBatch(*writeCoordinator_, std::move(batch), "KG drop acknowledgement",
                              stop_);
        }
        return;
    }

    {
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        if (!knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
            if (knowledgeGraphCompletion && !knowledgeGraphToken.empty() && writeCoordinator_) {
                auto batch = std::make_unique<WriteBatch>();
                batch->source = "PostIngestQueue::kgDispatch/disableAcknowledgement";
                batch->ops.emplace_back(AcknowledgeKnowledgeGraphOp{docId, knowledgeGraphToken,
                                                                    knowledgeGraphCompletion});
                enqueueWriteBatch(*writeCoordinator_, std::move(batch),
                                  "KG disable acknowledgement", stop_);
            }
            return;
        }
        if (pendingKgJobs_.empty() && kgChannel_->try_push(job)) {
            InternalEventBus::instance().incKgQueued();
            TuningManager::notifyWakeup();
            signalWake(Stage::KnowledgeGraph);
            return;
        }
        pendingKgJobs_.push_back(std::move(job));
    }
    schedulePendingKgDrain();
}

void PostIngestQueue::dispatchToEntityChannel(
    const std::string& hash, int64_t docId, const std::string& filePath,
    const std::string& extension, std::shared_ptr<std::vector<std::byte>> contentBytes) {
    InternalEventBus::EntityExtractionJob job;
    job.hash = hash;
    job.documentId = docId;
    job.filePath = filePath;
    job.extension = extension;
    job.contentBytes = std::move(contentBytes);

    if (stop_.load(std::memory_order_acquire) || !entityChannel_ ||
        !entityChannel_->try_push(std::move(job))) {
        InternalEventBus::instance().incEntityDropped();
        return;
    }
    InternalEventBus::instance().incEntityQueued();
    entityDispatched_.fetch_add(1, std::memory_order_relaxed);
    TuningManager::notifyWakeup();
    signalWake(Stage::Entity);
}

void PostIngestQueue::dispatchToTitleChannel(
    const std::string& hash, int64_t docId, const std::string& textSnippet,
    const std::string& fallbackTitle, const std::string& filePath, const std::string& language,
    const std::string& mimeType, bool preserveTitle, const std::string& knowledgeGraphToken,
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion) {
    InternalEventBus::TitleExtractionJob job;
    job.hash = hash;
    job.documentId = docId;
    job.textSnippet = textSnippet;
    job.fallbackTitle = fallbackTitle;
    job.filePath = filePath;
    job.language = language;
    job.mimeType = mimeType;
    job.preserveTitle = preserveTitle;
    job.knowledgeGraphToken = knowledgeGraphToken;
    job.knowledgeGraphCompletion = knowledgeGraphCompletion;

    if (stop_.load(std::memory_order_acquire) || !titleChannel_ ||
        !titleChannel_->try_push(std::move(job))) {
        InternalEventBus::instance().incTitleDropped();
        if (knowledgeGraphCompletion && !knowledgeGraphToken.empty() && writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::titleDispatch/dropAcknowledgement";
            batch->ops.emplace_back(
                AcknowledgeKnowledgeGraphOp{docId, knowledgeGraphToken, knowledgeGraphCompletion});
            enqueueWriteBatch(*writeCoordinator_, std::move(batch), "title drop acknowledgement",
                              stop_);
        }
        return;
    }
    InternalEventBus::instance().incTitleQueued();
    TuningManager::notifyWakeup();
    signalWake(Stage::Title);
}

void PostIngestQueue::processEntityExtractionBatch(
    std::vector<InternalEventBus::EntityExtractionJob>&& jobs) {
    for (auto& job : jobs) {
        processEntityExtractionStage(job.hash, job.documentId, job.filePath, job.extension,
                                     job.contentBytes.get());
    }
}

void PostIngestQueue::processExtractionBatch(
    std::vector<InternalEventBus::PostIngestTask>&& tasks) {
    if (tasks.empty()) {
        return;
    }
    const auto processStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming(TimingPhase::ProcessBatch, start); }
    } timingGuard{this, processStart};

    extractionBatches_.fetch_add(1, std::memory_order_relaxed);
    extractionTasks_.fetch_add(tasks.size(), std::memory_order_relaxed);

    if (!store_ || !meta_) {
        failed_.fetch_add(tasks.size(), std::memory_order_relaxed);
        return;
    }

    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> entityProvidersSnapshot;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        entityProvidersSnapshot = entityProviders_;
    }

    // Single-task fast path uses cached prepared statements; multi-task batches use IN(?) queries.
    std::unordered_map<std::string, metadata::DocumentInfo> docsByHash;
    std::unordered_map<int64_t, std::vector<std::string>> tagsByDocId;
    if (tasks.size() == 1) {
        if (auto docRes = meta_->getDocumentByHash(tasks[0].hash); docRes && docRes.value()) {
            const auto id = docRes.value()->id;
            docsByHash.emplace(tasks[0].hash, std::move(*docRes.value()));
            if (id > 0) {
                if (auto metaRes = meta_->getAllMetadata(id); metaRes) {
                    std::vector<std::string> tags;
                    for (const auto& [k, v] : metaRes.value()) {
                        if (k.starts_with("tag:")) {
                            tags.push_back(k.substr(4));
                        }
                    }
                    if (!tags.empty()) {
                        tagsByDocId.emplace(id, std::move(tags));
                    }
                }
            }
        }
    } else {
        std::vector<std::string> batchHashes;
        batchHashes.reserve(tasks.size());
        for (const auto& task : tasks) {
            batchHashes.push_back(task.hash);
        }
        if (auto batchRes = meta_->batchGetDocumentsByHash(batchHashes); batchRes) {
            docsByHash = std::move(batchRes.value());
        }
        std::vector<int64_t> docIds;
        docIds.reserve(docsByHash.size());
        for (const auto& [_, doc] : docsByHash) {
            if (doc.id > 0) {
                docIds.push_back(doc.id);
            }
        }
        if (!docIds.empty()) {
            if (auto tagsRes = meta_->batchGetDocumentTags(docIds); tagsRes) {
                tagsByDocId = std::move(tagsRes.value());
            }
        }
    }

    YAMS_ZONE_SCOPED_N("PostIngestQueue::processExtractionBatch");
    const std::vector<std::string> emptyTags;
    std::vector<PreparedMetadataEntry> allSuccesses;
    std::vector<ExtractionFailure> allFailures;
    allSuccesses.reserve(tasks.size());

    const auto prepareStart = std::chrono::steady_clock::now();
    for (const auto& task : tasks) {
        auto docIt = docsByHash.find(task.hash);
        if (docIt == docsByHash.end()) {
            allFailures.push_back(ExtractionFailure{-1, task.hash, "Metadata not found in DB"});
            continue;
        }
        const auto& info = docIt->second;
        auto tagIt = tagsByDocId.find(info.id);
        const auto& tags = (tagIt != tagsByDocId.end()) ? tagIt->second : emptyTags;
        auto result =
            prepareMetadataEntry(task.hash, task.mime, info, tags, entityProvidersSnapshot);
        if (std::holds_alternative<PreparedMetadataEntry>(result)) {
            auto prepared = std::get<PreparedMetadataEntry>(std::move(result));
            if (task.noEmbeddings) {
                prepared.shouldDispatchEmbed = false;
            }
            allSuccesses.push_back(std::move(prepared));
        } else {
            allFailures.push_back(std::get<ExtractionFailure>(std::move(result)));
        }
    }
    recordTiming(TimingPhase::PrepareMetadata, prepareStart);

    // Allow custom runtime-registered Extract routes (e.g. plugin overrides) to transform or
    // enrich extracted text before FTS5 commit and downstream fanout.
    if (!allSuccesses.empty()) {
        DispatchBatchContext extractCtx;
        extractCtx.allowEmbed = false;
        router_.dispatchBatch(ExtractionRoutePhase::Extract,
                              std::span<PreparedMetadataEntry>(allSuccesses), extractCtx);
    }

    processed_.fetch_add(allSuccesses.size(), std::memory_order_relaxed);
    failed_.fetch_add(allFailures.size(), std::memory_order_relaxed);
    extractionSuccesses_.fetch_add(allSuccesses.size(), std::memory_order_relaxed);
    extractionFailures_.fetch_add(allFailures.size(), std::memory_order_relaxed);
    commitBatchResults(allSuccesses, allFailures);
    dispatchSuccesses(allSuccesses);
}

std::variant<PostIngestQueue::PreparedMetadataEntry, PostIngestQueue::ExtractionFailure>
PostIngestQueue::prepareMetadataEntry(
    const std::string& hash, const std::string& mime, const metadata::DocumentInfo& info,
    const std::vector<std::string>& tags,
    const std::vector<std::shared_ptr<ExternalEntityProviderAdapter>>& entityProviders) {
    std::vector<std::shared_ptr<extraction::IContentExtractor>> extractorsSnapshot;
    {
        std::lock_guard<std::mutex> lock(configMutex_);
        extractorsSnapshot = extractors_;
    }
    PreparedMetadataEntry prepared;
    prepared.documentId = info.id;
    prepared.hash = hash;
    prepared.fileName = info.fileName;
    prepared.filePath = info.filePath;
    prepared.mimeType = mime.empty() ? info.mimeType : mime;
    prepared.extension = info.fileExtension;
    prepared.tags = tags;
    prepared.priorContentExtracted = info.contentExtracted;
    prepared.priorExtractionStatus = info.extractionStatus;

    // For known code file extensions, skip NLP-centric enrichment that does not
    // apply to source code (GLiNER title extraction, binary entity providers).
    // KG registration, text extraction, and embeddings all stay enabled so the
    // file remains fully searchable via both keyword and vector paths.
    static const std::unordered_set<std::string> kCodeExtensions = {
        "cpp",   "c",     "cc",  "cxx", "h",     "hpp",  "hh",    "hxx",   "rs",   "go",
        "py",    "js",    "ts",  "tsx", "jsx",   "java", "swift", "kt",    "kts",  "rb",
        "cs",    "scala", "m",   "mm",  "lua",   "zig",  "hs",    "elm",   "dart", "nim",
        "r",     "cob",   "pas", "bas", "asm",   "s",    "S",     "cmake", "make", "mk",
        "bazel", "bzl",   "gn",  "gni", "proto", "idl",  "def",   "inc",   "inl",  "tcc",
    };
    bool isCodeFile = false;
    {
        std::string checkExt = prepared.extension;
        if (!checkExt.empty() && checkExt[0] == '.') {
            checkExt = checkExt.substr(1);
        }
        std::transform(checkExt.begin(), checkExt.end(), checkExt.begin(), ::tolower);
        isCodeFile = kCodeExtensions.count(checkExt) > 0;
    }

    // Respect per-document opt-out (set by StoreDocumentRequest.noEmbeddings).
    // DocumentService persists this as a real tag key "tag:no_embeddings".
    try {
        for (const auto& t : prepared.tags) {
            if (t == "no_embeddings") {
                prepared.shouldDispatchEmbed = false;
                break;
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Failed to inspect document tags for embedding opt-out: {}", e.what());
    } catch (...) {
        spdlog::debug("Failed to inspect document tags for embedding opt-out");
    }

    // Determine dispatch flags that depend only on document metadata (not extracted text).
    prepared.shouldDispatchKg = (graphComponent_ != nullptr) && (info.id >= 0);

    // Entity extraction via binary provider (Ghidra, Zyp). For text-based
    // documents, the title extraction stage already runs GLiNER which
    // produces NL entities and stores them in the KG — no need to dispatch
    // a separate entity extraction job for the same text.
    prepared.shouldDispatchEntity =
        isCodeFile ? false : extensionSupportsEntityProviders(entityProviders, prepared.extension);

    // Extract document text (and metadata when available from plugin extractors).
    // Always use extractDocumentContent so we can grab plugin-provided metadata
    // (e.g. PDF title from zyp) and skip expensive ML-based title inference.
    const bool wantContentBytes = prepared.shouldDispatchEntity;
    auto extracted = yams::extraction::util::extractDocumentContent(
        store_, hash, prepared.mimeType, prepared.extension, extractorsSnapshot);
    if (extracted && !extracted->text.empty()) {
        prepared.extractedText = std::move(extracted->text);
        if (wantContentBytes) {
            prepared.contentBytes = std::move(extracted->bytes);
        }
    } else {
        // Fallback: text-only extraction without metadata
        auto txt = extractDocumentText(store_, hash, prepared.mimeType, prepared.extension,
                                       extractorsSnapshot);
        if (!txt || txt->empty()) {
            spdlog::debug("[PostIngestQueue] no text extracted for {} (mime={}, ext={})", hash,
                          prepared.mimeType, prepared.extension);
            return ExtractionFailure{info.id, hash, "No text extracted"};
        }
        prepared.extractedText = std::move(*txt);
    }

    // If the plugin already provided a title in its metadata (e.g. zyp PDF title),
    // use it directly and skip GLiNER title inference for this document.
    bool pluginProvidedTitle = false;
    if (extracted) {
        auto titleIt = extracted->metadata.find("title");
        if (titleIt != extracted->metadata.end() && !titleIt->second.empty()) {
            prepared.title = titleIt->second;
            pluginProvidedTitle = true;
            spdlog::debug("[PostIngestQueue] using plugin-provided title for {}: {}", hash,
                          prepared.title);
        }
        auto authorIt = extracted->metadata.find("author");
        if (authorIt != extracted->metadata.end() && !authorIt->second.empty()) {
        }
    }

    // Cap extracted text to 16 MiB to avoid SQLite bind limits
    constexpr size_t kMaxTextToPersistInMetadataBytes = size_t{16} * 1024 * 1024;
    if (prepared.extractedText.size() > kMaxTextToPersistInMetadataBytes) {
        spdlog::warn("[PostIngestQueue] Truncating extracted text for {} from {} to {} bytes", hash,
                     prepared.extractedText.size(), kMaxTextToPersistInMetadataBytes);
        prepared.extractedText.resize(kMaxTextToPersistInMetadataBytes);
    }

    // Detect language
    double langConfidence = 0.0;
    prepared.language =
        yams::extraction::LanguageDetector::detectLanguage(prepared.extractedText, &langConfidence);

    if (!pluginProvidedTitle) {
        prepared.title = deriveTitle(prepared.extractedText, prepared.fileName, prepared.mimeType,
                                     prepared.extension);
    }

    // Title+NL extraction: single GLiNER call for both title and NL entities.
    // Skip for code files — GLiNER does not extract meaningful titles from
    // source code, and the deriveTitle heuristic already produces good results.
    // A supplied title suppresses title replacement, not NL entity extraction.
    const auto titlePlan = planTitleEnrichment(isCodeFile, pluginProvidedTitle, hasTitleExtractor(),
                                               isGlinerTitleExtractionDisabled());
    prepared.preserveTitle = titlePlan.preserveTitle;
    if (titlePlan.dispatch) {
        prepared.shouldDispatchTitle = true;
        prepared.titleTextSnippet = prepared.extractedText.size() > kMaxGlinerChars
                                        ? prepared.extractedText.substr(0, kMaxGlinerChars)
                                        : prepared.extractedText;
    }

    return prepared;
}

std::string PostIngestQueue::deriveTitle(const std::string& text, const std::string& fileName,
                                         const std::string& mimeType,
                                         const std::string& extension) const {
    if (text.empty()) {
        return fileName;
    }

    // === FAST PATH: Try cheap heuristics first (no ML inference) ===

    // HTML: extract <title> tag
    const bool isHtml = extension == ".html" || extension == ".htm" || mimeType == "text/html";
    if (isHtml) {
        auto title = yams::extraction::util::extractHtmlTitle(text);
        if (!title.empty()) {
            return title;
        }
    }

    // Markdown: extract first heading
    const bool isMarkdown =
        extension == ".md" || extension == ".markdown" || mimeType == "text/markdown";
    if (isMarkdown) {
        auto title = yams::extraction::util::extractMarkdownHeading(text);
        if (!title.empty()) {
            return title;
        }
    }

    // Code: extract class/function/module signature
    auto codeTitle = yams::extraction::util::extractCodeSignature(text);
    if (!codeTitle.empty()) {
        return codeTitle;
    }

    // NOTE: GLiNER inference moved to async title extraction pipeline (titlePoller)
    // to avoid blocking the main extraction pipeline and competing with embeddings
    // for ONNX resources. Title jobs are dispatched after successful extraction
    // and processed asynchronously.

    // === FALLBACK: First meaningful line ===
    auto lineTitle = yams::extraction::util::extractFirstMeaningfulLine(text);
    if (!lineTitle.empty()) {
        return lineTitle;
    }

    return fileName;
}

void PostIngestQueue::processKnowledgeGraphBatch(std::vector<InternalEventBus::KgJob>&& jobs) {
    if (jobs.empty()) {
        return;
    }

    const auto batchStart = std::chrono::steady_clock::now();
    std::uint64_t queueWaitTotalUs = 0;
    std::uint64_t queueWaitMaxUs = 0;
    const auto dequeueTime = std::chrono::steady_clock::now();
    for (const auto& job : jobs) {
        if (job.enqueuedAt.time_since_epoch().count() == 0) {
            continue;
        }
        const auto waitUs =
            std::chrono::duration_cast<std::chrono::microseconds>(dequeueTime - job.enqueuedAt)
                .count();
        const auto bounded = static_cast<std::uint64_t>(std::max<long long>(0, waitUs));
        queueWaitTotalUs += bounded;
        queueWaitMaxUs = std::max(queueWaitMaxUs, bounded);
    }
    recordTimingAggregate(TimingPhase::KgQueueWait, jobs.size(), queueWaitTotalUs, queueWaitMaxUs);

    const auto consumeStart = std::chrono::steady_clock::now();
    // Count all jobs as consumed for metrics
    for (const auto& job : jobs) {
        (void)job;
        InternalEventBus::instance().incKgConsumed();
    }
    recordTiming(TimingPhase::KgMarkConsumed, consumeStart);

    if (!graphComponent_) {
        if (!jobs.empty()) {
            spdlog::warn("[PostIngestQueue] KG batch skipped ({} jobs) - no graphComponent",
                         jobs.size());
        }
        return;
    }

    auto startTime = std::chrono::steady_clock::now();
    spdlog::debug("[PostIngestQueue] KG batch starting for {} documents", jobs.size());

    // Build DocumentGraphContext objects for batch processing
    const auto buildContextsStart = std::chrono::steady_clock::now();
    std::vector<GraphComponent::DocumentGraphContext> contexts;
    contexts.reserve(jobs.size());

    // Resolve snapshot_id and tree_root_hash for any documents belonging to a snapshot
    std::unordered_map<int64_t, std::string> docSnapshotIds;
    std::unordered_map<std::string, std::optional<std::string>> snapshotRootHashes;
    if (meta_) {
        std::vector<int64_t> docIds;
        docIds.reserve(jobs.size());
        for (const auto& job : jobs) {
            if (job.documentId > 0) {
                docIds.push_back(job.documentId);
            }
        }
        if (!docIds.empty()) {
            auto metaBatch = meta_->getMetadataForDocuments(std::span<const int64_t>(docIds));
            if (metaBatch) {
                for (const auto& [docId, mdMap] : metaBatch.value()) {
                    auto it = mdMap.find("snapshot_id");
                    if (it != mdMap.end()) {
                        std::string sid = it->second.asString();
                        if (!sid.empty()) {
                            docSnapshotIds.emplace(docId, std::move(sid));
                        }
                    }
                }
            }
        }
    }

    for (auto& job : jobs) {
        std::optional<std::string> snapshotId;
        std::optional<std::string> rootTreeHash;
        if (job.documentId > 0) {
            if (auto sit = docSnapshotIds.find(job.documentId); sit != docSnapshotIds.end()) {
                snapshotId = sit->second;
                auto rit = snapshotRootHashes.find(sit->second);
                if (rit == snapshotRootHashes.end() && meta_) {
                    std::optional<std::string> resolvedRoot;
                    auto snapRes = meta_->getTreeSnapshot(sit->second);
                    if (snapRes && snapRes.value().has_value() &&
                        !snapRes.value()->rootTreeHash.empty()) {
                        resolvedRoot = snapRes.value()->rootTreeHash;
                    }
                    rit = snapshotRootHashes.emplace(sit->second, std::move(resolvedRoot)).first;
                }
                if (rit != snapshotRootHashes.end()) {
                    rootTreeHash = rit->second;
                }
            }
        }

        GraphComponent::DocumentGraphContext ctx{
            .documentHash = std::move(job.hash),
            .filePath = std::move(job.filePath),
            .snapshotId = std::move(snapshotId),
            .rootTreeHash = std::move(rootTreeHash),
            .tags = std::move(job.tags),
            .documentDbId = job.documentId,
            .contentBytes = std::move(job.contentBytes),
            .skipEntityExtraction = false,
            .knowledgeGraphToken = std::move(job.knowledgeGraphToken),
            .knowledgeGraphCompletion = std::move(job.knowledgeGraphCompletion)};
        contexts.push_back(std::move(ctx));
    }
    recordTiming(TimingPhase::KgBuildContexts, buildContextsStart);

    // Submit batch to GraphComponent for parallel processing
    const auto graphCallStart = std::chrono::steady_clock::now();
    auto result = graphComponent_->onDocumentsIngestedBatch(contexts);
    recordTiming(TimingPhase::KgGraphComponent, graphCallStart);

    auto duration = std::chrono::steady_clock::now() - startTime;
    recordTiming(TimingPhase::KgProcessBatch, batchStart);
    double ms = std::chrono::duration<double, std::milli>(duration).count();

    if (!result) {
        static yams::common::LogRateLimiter kgBatchFailureLog{std::chrono::seconds(60)};
        if (auto held = kgBatchFailureLog.admit()) {
            spdlog::error("[PostIngestQueue] KG batch failed: {}{}", result.error().message,
                          yams::common::LogRateLimiter::suppressedSuffix(*held));
        }
    } else {
        spdlog::debug("[PostIngestQueue] KG batch submitted {} docs in {:.2f}ms (avg {:.2f}ms/doc)",
                      jobs.size(), ms, ms / static_cast<double>(jobs.size()));
    }
}

void PostIngestQueue::processEntityExtractionStage(const std::string& hash, int64_t docId,
                                                   const std::string& filePath,
                                                   const std::string& extension,
                                                   const std::vector<std::byte>* contentBytes) {
    spdlog::info("[PostIngestQueue] Entity extraction starting for {} ({}) ext={}", filePath,
                 hash.substr(0, 12), extension);

    try {
        auto startTime = std::chrono::steady_clock::now();

        // Find the entity provider that supports this extension
        std::shared_ptr<ExternalEntityProviderAdapter> provider;
        {
            std::lock_guard<std::mutex> lock(configMutex_);
            for (const auto& p : entityProviders_) {
                if (p && p->supports(extension)) {
                    provider = p;
                    break;
                }
            }
        }

        if (!provider) {
            // No binary provider matches this extension. Text-based entity
            // extraction is handled by the title extraction stage (GLiNER),
            // which produces NL entities → KG during title processing.
            // Avoid dispatching duplicate GLiNER work via the entity poller.
            InternalEventBus::instance().incEntityDropped();
            return;
        }

        // Read the dispatched buffer in place: the same bytes are shared with the KG and
        // symbol channels, so moving out of it would starve whichever consumer runs later.
        std::vector<std::byte> ownedFallback;
        const std::vector<std::byte>* contentPtr = contentBytes;
        if (!contentPtr) {
            if (!store_) {
                spdlog::warn("[PostIngestQueue] No content store for entity extraction");
                return;
            }
            auto contentResult = store_->retrieveBytes(hash);
            if (!contentResult) {
                spdlog::warn("[PostIngestQueue] Failed to load content for entity extraction: {}",
                             hash.substr(0, 12));
                return;
            }
            ownedFallback = std::move(contentResult.value());
            contentPtr = &ownedFallback;
        }
        const std::vector<std::byte>& content = *contentPtr;

        if (!kg_) {
            spdlog::warn("[PostIngestQueue] No KG store for entity extraction");
            return;
        }

        size_t totalNodesInserted = 0;
        size_t totalEdgesInserted = 0;
        size_t totalAliasesInserted = 0;
        // Track entity type distribution for diagnostics.
        std::unordered_map<std::string, size_t> entityTypeCounts;
        const std::string snapshotId = hash;

        // NOTE: Entity embeddings (entity_vectors table) are intentionally NOT generated here.
        // The KG nodes/edges/aliases provide precise structural navigation (call graphs,
        // inheritance, containment). Embeddings would add noise for code navigation where
        // exact matches and graph traversal are preferred. The entity_vectors schema exists
        // for future semantic search use cases (e.g., "find similar functions").

        // Use streaming extraction with per-batch KG insertion
        auto result = provider->extractEntitiesStreaming(
            content, filePath,
            [this, &totalNodesInserted, &totalEdgesInserted, &totalAliasesInserted, &hash,
             &snapshotId, &entityTypeCounts,
             &filePath](ExternalEntityProviderAdapter::EntityResult batch,
                        const ExternalEntityProviderAdapter::ExtractionProgress& progress) -> bool {
                if (batch.nodes.empty()) {
                    return true; // Continue to next batch
                }

                const bool hasSnapshot = !snapshotId.empty();
                auto wb = std::make_unique<WriteBatch>();
                wb->source = "PostIngestQueue::entityExtraction/" + hash.substr(0, 12) + "/batch/" +
                             std::to_string(progress.batchNumber);

                std::vector<metadata::KGNode> canonicalNodes;
                std::vector<metadata::KGNode> versionNodes;
                canonicalNodes.reserve(batch.nodes.size());
                versionNodes.reserve(batch.nodes.size());

                for (const auto& node : batch.nodes) {
                    canonicalNodes.push_back(node);

                    if (node.type.has_value() && !node.type->empty()) {
                        entityTypeCounts[yams::search::canonicalizeEntityType(
                            *node.type, node.label.value_or(""))] += 1;
                    } else {
                        entityTypeCounts["unknown"] += 1;
                    }

                    if (hasSnapshot) {
                        metadata::KGNode versionNode = node;
                        std::string baseKey = node.nodeKey;
                        versionNode.nodeKey = baseKey + "@snap:" + snapshotId;
                        if (node.type.has_value()) {
                            versionNode.type = *node.type + "_version";
                        } else {
                            versionNode.type = "entity_version";
                        }

                        nlohmann::json props = nlohmann::json::object();
                        if (node.properties.has_value()) {
                            try {
                                props = nlohmann::json::parse(node.properties.value());
                            } catch (...) {
                                props = nlohmann::json::object();
                            }
                        }
                        props["snapshot_id"] = snapshotId;
                        props["document_hash"] = snapshotId;
                        props["file_path"] = filePath;
                        props["canonical_key"] = baseKey;
                        versionNode.properties = props.dump();
                        versionNodes.push_back(std::move(versionNode));
                    }
                }

                if (!canonicalNodes.empty()) {
                    wb->ops.emplace_back(UpsertNodesOp{std::move(canonicalNodes)});
                }
                if (!versionNodes.empty()) {
                    wb->ops.emplace_back(UpsertNodesOp{std::move(versionNodes)});
                }

                std::vector<DeferredEdge> deferredEdges;
                deferredEdges.reserve(batch.edges.size() + (hasSnapshot ? batch.nodes.size() : 0));

                if (hasSnapshot) {
                    for (const auto& node : batch.nodes) {
                        DeferredEdge edge;
                        edge.srcNodeKey = node.nodeKey;
                        edge.dstNodeKey = node.nodeKey + "@snap:" + snapshotId;
                        edge.relation = "observed_as";
                        edge.weight = 1.0f;
                        nlohmann::json props;
                        props["snapshot_id"] = snapshotId;
                        props["document_hash"] = snapshotId;
                        edge.properties = props.dump();
                        deferredEdges.push_back(std::move(edge));
                    }
                }

                for (auto& edge : batch.edges) {
                    try {
                        if (!edge.properties)
                            continue;
                        auto props = nlohmann::json::parse(*edge.properties);
                        std::string srcKey = props.value("_src_key", "");
                        std::string dstKey = props.value("_dst_key", "");
                        if (srcKey.empty() || dstKey.empty())
                            continue;
                        props.erase("_src_key");
                        props.erase("_dst_key");

                        DeferredEdge deferred;
                        deferred.srcNodeKey = hasSnapshot ? srcKey + "@snap:" + snapshotId : srcKey;
                        deferred.dstNodeKey = hasSnapshot ? dstKey + "@snap:" + snapshotId : dstKey;
                        deferred.relation = edge.relation;
                        deferred.weight = edge.weight;
                        deferred.properties = props.dump();
                        deferredEdges.push_back(std::move(deferred));
                    } catch (const std::exception& e) {
                        spdlog::debug("Skipping unparsable KG edge during deferred resolution: {}",
                                      e.what());
                    } catch (...) {
                        spdlog::debug(
                            "Skipping unparsable KG edge during deferred resolution: unknown "
                            "exception");
                    }
                }

                std::vector<metadata::KGAlias> deferredAliases;
                deferredAliases.reserve(batch.aliases.size());
                for (auto& alias : batch.aliases) {
                    if (alias.source && alias.source->starts_with("_node_key:")) {
                        std::string nodeKey = alias.source->substr(10);
                        alias.nodeId = 0;
                        alias.source = "ghidra|" + nodeKey;
                        deferredAliases.push_back(std::move(alias));
                    }
                }

                const size_t batchNodesInserted =
                    hasSnapshot ? batch.nodes.size() * 2 : batch.nodes.size();
                const size_t batchEdgesQueued = deferredEdges.size();
                const size_t batchAliasesQueued = deferredAliases.size();

                if (!deferredEdges.empty()) {
                    wb->ops.emplace_back(AddDeferredEdgesOp{std::move(deferredEdges)});
                }
                if (!deferredAliases.empty()) {
                    wb->ops.emplace_back(AddAliasesOp{std::move(deferredAliases)});
                }

                if (writeCoordinator_) {
                    enqueueWriteBatch(*writeCoordinator_, std::move(wb),
                                      "entity extraction KG batch", stop_);
                    totalNodesInserted += batchNodesInserted;
                    totalEdgesInserted += batchEdgesQueued;
                    totalAliasesInserted += batchAliasesQueued;
                } else {
                    spdlog::warn("[PostIngestQueue] WriteCoordinator unavailable; dropping entity "
                                 "extraction KG batch for {}",
                                 hash.substr(0, 12));
                }

                spdlog::info("[PostIngestQueue] Batch {}/{} ingested for {} "
                             "(nodes={}, edges={}, aliases={}, elapsed={:.1f}s)",
                             progress.batchNumber, progress.totalBatchesEstimate,
                             hash.substr(0, 12), batchNodesInserted, batchEdgesQueued,
                             batchAliasesQueued, progress.elapsedSeconds);

                return true; // Continue to next batch
            });

        auto duration = std::chrono::steady_clock::now() - startTime;
        double ms = std::chrono::duration<double, std::milli>(duration).count();

        if (result) {
            // Build entity type summary for diagnostics.
            std::string typeSummary;
            for (const auto& [type, count] : entityTypeCounts) {
                if (!typeSummary.empty())
                    typeSummary += ", ";
                typeSummary += type + "=" + std::to_string(count);
            }
            spdlog::info("[PIQ-entity] completed {} in {:.2f}ms "
                         "(batches={}, nodes={}, edges={}, aliases={}, types=[{}])",
                         hash.substr(0, 12), ms, result.value().batchNumber, totalNodesInserted,
                         totalEdgesInserted, totalAliasesInserted, typeSummary);
        } else {
            // Partial success - some batches may have been ingested
            if (totalNodesInserted > 0) {
                spdlog::warn("[PostIngestQueue] Entity extraction partial success for {} "
                             "(nodes={}, edges={}, aliases={}, error={})",
                             hash.substr(0, 12), totalNodesInserted, totalEdgesInserted,
                             totalAliasesInserted, result.error().message);
            } else {
                spdlog::warn("[PostIngestQueue] Entity extraction failed for {}: {}",
                             hash.substr(0, 12), result.error().message);
            }
        }

        InternalEventBus::instance().incEntityConsumed();
    } catch (const std::exception& e) {
        spdlog::error("[PostIngestQueue] Entity extraction failed for {}: {}", hash, e.what());
    }
}

void PostIngestQueue::processTitleExtractionBatch(
    std::vector<InternalEventBus::TitleExtractionJob>&& jobs) {
    if (jobs.empty()) {
        return;
    }
    constexpr std::size_t kMaxNlKgDocsPerWriteBatch = 8;
    std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> pendingTitleUpdates;
    pendingTitleUpdates.reserve(jobs.size());
    auto pendingNlKgBatch = std::make_unique<WriteBatch>();
    pendingNlKgBatch->source = "PostIngestQueue::nlEntityKg/batch";
    std::size_t nlKgDocsInBatch = 0;

    auto flushNlKgBatch = [&]() {
        if (!pendingNlKgBatch || pendingNlKgBatch->ops.empty()) {
            return;
        }
        if (!writeCoordinator_) {
            spdlog::warn("[PostIngestQueue] WriteCoordinator unavailable; dropping {} NL KG ops",
                         pendingNlKgBatch->ops.size());
            pendingNlKgBatch->ops.clear();
            pendingNlKgBatch->extraKnowledgeGraphCompletions.clear();
            nlKgDocsInBatch = 0;
            return;
        }
        try {
            enqueueWriteBatch(*writeCoordinator_, std::move(pendingNlKgBatch),
                              "NL entity KG coalesced batch", stop_);
        } catch (const std::exception& e) {
            std::size_t failedDeferredEntities = 0;
            if (pendingNlKgBatch) {
                for (const auto& op : pendingNlKgBatch->ops) {
                    if (const auto* deferred = std::get_if<AddDeferredDocEntitiesOp>(&op)) {
                        failedDeferredEntities += deferred->entities.size();
                    }
                }
            }
            if (failedDeferredEntities > 0) {
                deferredDocEntityQueueFailures_.fetch_add(failedDeferredEntities,
                                                          std::memory_order_relaxed);
            }
            spdlog::warn("[PostIngestQueue] Failed to queue coalesced NL entity KG batch: {}",
                         e.what());
        }
        pendingNlKgBatch = std::make_unique<WriteBatch>();
        pendingNlKgBatch->source = "PostIngestQueue::nlEntityKg/batch";
        nlKgDocsInBatch = 0;
    };

    for (auto& job : jobs) {
        const std::size_t opsBefore = pendingNlKgBatch->ops.size();
        processTitleExtractionStage(job.hash, job.documentId, job.textSnippet, job.fallbackTitle,
                                    job.filePath, job.language, job.mimeType, job.preserveTitle,
                                    job.knowledgeGraphToken, job.knowledgeGraphCompletion,
                                    &pendingTitleUpdates, pendingNlKgBatch.get());
        if (pendingNlKgBatch->ops.size() > opsBefore) {
            ++nlKgDocsInBatch;
            if (nlKgDocsInBatch >= kMaxNlKgDocsPerWriteBatch) {
                flushNlKgBatch();
            }
        }
    }
    flushNlKgBatch();
    if (!pendingTitleUpdates.empty() && writeCoordinator_) {
        auto wb = std::make_unique<WriteBatch>();
        wb->source = "PostIngestQueue::titleExtraction/title";
        wb->ops.emplace_back(SetMetadataBatchOp{std::move(pendingTitleUpdates)});
        enqueueWriteBatch(*writeCoordinator_, std::move(wb), "title extraction batch update",
                          stop_);
    }
}

void PostIngestQueue::processTitleExtractionStage(
    const std::string& hash, int64_t docId, const std::string& textSnippet,
    const std::string& fallbackTitle, const std::string& filePath, const std::string& language,
    const std::string& /*mimeType*/, bool preserveTitle, const std::string& knowledgeGraphToken,
    const std::shared_ptr<KnowledgeGraphCompletion>& knowledgeGraphCompletion,
    std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>>* pendingTitleUpdates,
    WriteBatch* pendingBatch) {
    const auto stageStart = std::chrono::steady_clock::now();
    struct StageTimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~StageTimingGuard() { self->recordTiming(TimingPhase::TitleProcess, start); }
    } stageTimingGuard{this, stageStart};

    titleNlDocsProcessed_.fetch_add(1, std::memory_order_relaxed);
    auto titleExtractor = getTitleExtractor();
    if (!titleExtractor) {
        spdlog::debug("[PostIngestQueue] Title+NL extraction skipped for {} - no titleExtractor",
                      hash);
        return;
    }

    spdlog::debug("[PostIngestQueue] Title+NL extraction starting for {} (docId={})",
                  hash.substr(0, 12), docId);

    auto acknowledgeSuccessfulNoop = [&]() {
        if (knowledgeGraphToken.empty() || !knowledgeGraphCompletion) {
            return;
        }
        if (!writeCoordinator_) {
            spdlog::warn("[PostIngestQueue] Cannot queue title+NL completion for {}: "
                         "WriteCoordinator unavailable",
                         hash.substr(0, 12));
            return;
        }
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "PostIngestQueue::titleExtraction/noopAcknowledgement";
        batch->ops.emplace_back(
            AcknowledgeKnowledgeGraphOp{docId, knowledgeGraphToken, knowledgeGraphCompletion});
        enqueueWriteBatch(*writeCoordinator_, std::move(batch), "title+NL no-op acknowledgement",
                          stop_);
    };

    try {
        auto startTime = std::chrono::steady_clock::now();

        // Combined entity types: title-related + NL entities (merged GLiNER call)
        // Title types for document title extraction
        // NL types for knowledge graph population
        static const std::vector<std::string> kCombinedEntityTypes = {
            // Title-related types
            "title",
            "heading",
            "function",
            "class",
            "method",
            "module",
            "file",
            "symbol",
            // NL entity types (from Glint plugin defaults)
            "person",
            "organization",
            "location",
            "date",
            "event",
            "product",
            "technology",
            "concept",
            // Biomedical entity types for scientific text
            "protein",
            "gene",
            "cell",
            "disease",
            "chemical",
            "drug",
            "pathway",
            "biological_process",
            "biomarker",
            "anatomy",
            "organism",
        };

        // Title type set for filtering
        static const std::unordered_set<std::string> kTitleTypes = {
            "title", "heading", "function", "class", "method", "module", "file", "symbol"};

        auto result = [&]() {
            const auto inferenceStart = std::chrono::steady_clock::now();
            struct InferenceTimingGuard {
                PostIngestQueue* self;
                std::chrono::steady_clock::time_point start;
                ~InferenceTimingGuard() {
                    self->recordTiming(TimingPhase::TitleGlinerInfer, start);
                }
            } inferenceTimingGuard{this, inferenceStart};
            return titleExtractor(textSnippet, kCombinedEntityTypes);
        }();
        if (!result) {
            spdlog::warn("[PostIngestQueue] GLiNER extraction failed for {}: {}",
                         hash.substr(0, 12), result.error().message);
            InternalEventBus::instance().incTitleConsumed();
            return;
        }
        if (!result.value().usedGliner) {
            spdlog::debug("[PostIngestQueue] GLiNER was not used for {}", hash.substr(0, 12));
            InternalEventBus::instance().incTitleConsumed();
            return;
        }

        // Separate title entities from NL entities
        const search::QueryConcept* bestTitle = nullptr;
        std::unordered_map<std::string, const search::QueryConcept*> nlEntityByKey;
        nlEntityByKey.reserve(result.value().concepts.size());

        for (const auto& qc : result.value().concepts) {
            if (qc.text.empty()) {
                continue;
            }

            if (kTitleTypes.count(qc.type) > 0) {
                // Title candidate
                if (qc.confidence >= kMinTitleConfidence &&
                    (!bestTitle || qc.confidence > bestTitle->confidence)) {
                    bestTitle = &qc;
                }
            } else {
                // NL entity for KG
                if (!isUsefulNlEntity(qc)) {
                    continue;
                }

                std::string key = yams::search::canonicalizeEntityType(qc.type, qc.text);
                key.push_back(':');
                key.append(yams::search::normalizeEntityTextForKey(qc.text));

                auto it = nlEntityByKey.find(key);
                if (it == nlEntityByKey.end() || qc.confidence > it->second->confidence) {
                    nlEntityByKey[std::move(key)] = &qc;
                }
            }
        }

        std::vector<const search::QueryConcept*> orderedNlEntities;
        orderedNlEntities.reserve(nlEntityByKey.size());
        for (const auto& [_, entityPtr] : nlEntityByKey) {
            orderedNlEntities.push_back(entityPtr);
        }
        std::sort(orderedNlEntities.begin(), orderedNlEntities.end(),
                  [](const search::QueryConcept* a, const search::QueryConcept* b) {
                      return a->confidence > b->confidence;
                  });

        std::vector<search::QueryConcept> nlEntities;
        nlEntities.reserve(orderedNlEntities.size());
        for (const auto* entity : orderedNlEntities) {
            nlEntities.push_back(*entity);
        }
        const auto nlEntityCount = nlEntities.size();
        if (!nlEntities.empty()) {
            titleNlDocsWithEntities_.fetch_add(1, std::memory_order_relaxed);
            titleNlEntitiesExtracted_.fetch_add(nlEntityCount, std::memory_order_relaxed);
        }

        // Update title if we found a good candidate
        if (bestTitle && !preserveTitle) {
            auto newTitle = yams::extraction::util::normalizeTitleCandidate(bestTitle->text);
            if (!newTitle.empty() && newTitle != fallbackTitle) {
                if (meta_ && docId >= 0) {
                    Result<void> updateRes;
                    if (writeCoordinator_) {
                        if (pendingTitleUpdates != nullptr) {
                            pendingTitleUpdates->emplace_back(docId, "title",
                                                              metadata::MetadataValue(newTitle));
                        } else {
                            auto wb = std::make_unique<WriteBatch>();
                            wb->source = "PostIngestQueue::titleExtraction/title";
                            wb->ops.emplace_back(SetMetadataBatchOp{
                                {{docId, "title", metadata::MetadataValue(newTitle)}}});
                            enqueueWriteBatch(*writeCoordinator_, std::move(wb),
                                              "title extraction update", stop_);
                        }
                    } else {
                        updateRes = Error{ErrorCode::InvalidState, "WriteCoordinator unavailable"};
                    }
                    if (!updateRes) {
                        spdlog::warn("[PostIngestQueue] Failed to update title for {}: {}",
                                     hash.substr(0, 12), updateRes.error().message);
                    } else {
                        spdlog::debug("[PostIngestQueue] Title updated for {}: \"{}\"",
                                      hash.substr(0, 12), newTitle.substr(0, 50));
                    }
                }
            }
        }

        // Populate KG with NL entities if we have any and the write coordinator is available.
        if (!nlEntities.empty() && writeCoordinator_ && kg_) {
            const auto now = std::chrono::system_clock::now().time_since_epoch().count();
            PostIngestNlGraphContext graphContext{
                .hash = hash,
                .documentId = docId,
                .textSnippet = textSnippet,
                .fallbackTitle = fallbackTitle,
                .filePath = filePath,
                .language = language,
                .titleConfidence =
                    bestTitle ? std::optional<float>{bestTitle->confidence} : std::nullopt,
                .lastSeen = now,
            };
            auto graph = buildPostIngestNlGraph(graphContext, std::move(nlEntities));
            const auto& deltas = graph.metrics;
            segmentNodesCreated_.fetch_add(deltas.segmentNodesCreated, std::memory_order_relaxed);
            segmentEdgesCreated_.fetch_add(deltas.segmentEdgesCreated, std::memory_order_relaxed);
            entitySegmentEdgesCreated_.fetch_add(deltas.entitySegmentEdgesCreated,
                                                 std::memory_order_relaxed);
            bodySegmentNodesCreated_.fetch_add(deltas.bodySegmentNodesCreated,
                                               std::memory_order_relaxed);
            bodyEntitySegmentEdgesCreated_.fetch_add(deltas.bodyEntitySegmentEdgesCreated,
                                                     std::memory_order_relaxed);
            deferredDocEntitiesQueued_.fetch_add(deltas.deferredDocEntitiesQueued,
                                                 std::memory_order_relaxed);

            const auto deferredEntityCount = graph.batch->deferredDocEntities.size();
            try {
                if (pendingBatch != nullptr) {
                    appendDeferredKGBatchOps(*pendingBatch, std::move(graph.batch));
                    if (!knowledgeGraphToken.empty()) {
                        pendingBatch->extraKnowledgeGraphCompletions.push_back(
                            WriteBatch::KnowledgeGraphCompletionRecord{
                                docId, knowledgeGraphToken, KnowledgeGraphCompletionStage::TitleNl,
                                knowledgeGraphCompletion});
                    }
                } else {
                    auto source = "PostIngestQueue::nlEntityKg/" + graph.batch->sourceFile;
                    auto writeBatch = makeWriteBatchFromDeferredKGBatch(std::move(graph.batch),
                                                                        std::move(source));
                    writeBatch->knowledgeGraphDocumentId = docId;
                    writeBatch->knowledgeGraphToken = knowledgeGraphToken;
                    writeBatch->knowledgeGraphCompletionStage =
                        KnowledgeGraphCompletionStage::TitleNl;
                    writeBatch->knowledgeGraphCompletion = knowledgeGraphCompletion;
                    enqueueWriteBatch(*writeCoordinator_, std::move(writeBatch),
                                      "NL entity KG batch", stop_);
                }
                spdlog::debug("[PostIngestQueue] Queued {} NL entities for KG from {}",
                              deltas.entities, hash.substr(0, 12));
            } catch (const std::exception& e) {
                deferredDocEntityQueueFailures_.fetch_add(deferredEntityCount,
                                                          std::memory_order_relaxed);
                spdlog::warn("[PostIngestQueue] Failed to queue NL entities for KG: {}", e.what());
            }
        } else if (nlEntities.empty()) {
            acknowledgeSuccessfulNoop();
        }

        auto duration = std::chrono::steady_clock::now() - startTime;
        double ms = std::chrono::duration<double, std::milli>(duration).count();
        spdlog::debug("[PostIngestQueue] Title+NL extraction for {} in {:.2f}ms (title={}, nl={})",
                      hash.substr(0, 12), ms, bestTitle ? "yes" : "no", nlEntityCount);

        InternalEventBus::instance().incTitleConsumed();
    } catch (const std::exception& e) {
        spdlog::error("[PostIngestQueue] Title+NL extraction failed for {}: {}", hash, e.what());
    }
}

void PostIngestQueue::commitBatchResults(std::vector<PreparedMetadataEntry>& successes,
                                         std::vector<ExtractionFailure>& failures) {
    const auto timingStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming(TimingPhase::CommitBatchResults, start); }
    } timingGuard{this, timingStart};

    if (!successes.empty() && meta_) {
        std::vector<metadata::BatchContentEntry> entries;
        entries.reserve(successes.size());

        for (auto& prepared : successes) {
            if (prepared.shouldDispatchKg && graphComponent_ != nullptr &&
                knowledgeGraphEnabled_.load(std::memory_order_acquire) &&
                prepared.knowledgeGraphToken.empty()) {
                prepared.knowledgeGraphToken = yams::core::generateId("kg");
            }
            metadata::BatchContentEntry entry;
            entry.knowledgeGraphToken = prepared.knowledgeGraphToken;
            entry.documentId = prepared.documentId;
            entry.title = prepared.title.empty() ? prepared.fileName : prepared.title;
            entry.metadataTitle = prepared.title;
            entry.contentText = prepared.extractedText;
            entry.mimeType = prepared.mimeType;
            entry.extractionMethod = "post_ingest";
            entry.language = prepared.language;
            entry.priorStateKnown = true;
            entry.priorContentExtracted = prepared.priorContentExtracted;
            entry.priorExtractionStatus = prepared.priorExtractionStatus;
            entries.push_back(std::move(entry));
        }

        const auto contentWriteStart = std::chrono::steady_clock::now();
        const auto batchPolicy = resolvePostIngestBatchPolicy();
        contentIndexCalls_.fetch_add(1, std::memory_order_relaxed);
        contentIndexEntries_.fetch_add(static_cast<std::uint64_t>(successes.size()),
                                       std::memory_order_relaxed);
        yams::core::atomic_max(contentIndexMaxEntries_,
                               static_cast<std::uint64_t>(successes.size()));
        std::vector<PreparedMetadataEntry> committed;
        committed.reserve(successes.size());
        {
            metadata::MetadataOpScope metadataScope("daemon_post_ingest_batch_content");
            for (std::size_t off = 0; off < entries.size();
                 off += batchPolicy.maxContentIndexEntriesPerTxn) {
                const auto end =
                    std::min(entries.size(), off + batchPolicy.maxContentIndexEntriesPerTxn);
                const auto chunkSize = end - off;
                contentIndexChunks_.fetch_add(1, std::memory_order_relaxed);
                yams::core::atomic_max(contentIndexMaxChunkEntries_,
                                       static_cast<std::uint64_t>(chunkSize));
                std::vector<metadata::BatchContentEntry> chunk(
                    std::make_move_iterator(entries.begin() + static_cast<long>(off)),
                    std::make_move_iterator(entries.begin() + static_cast<long>(end)));
                auto batchResult = contentIndexWriter_
                                       ? contentIndexWriter_->submit(std::move(chunk)).get()
                                       : meta_->batchInsertContentAndIndex(chunk);
                if (!batchResult) {
                    spdlog::error("[PostIngestQueue] Batch DB write failed for {} documents: {}",
                                  chunkSize, batchResult.error().message);
                    if (batchResult.error().message.find("database is locked") !=
                        std::string::npos) {
                        TuneAdvisor::reportDbLockError();
                    }
                    for (std::size_t i = off; i < end; ++i) {
                        failures.push_back(ExtractionFailure{successes[i].documentId,
                                                             successes[i].hash,
                                                             batchResult.error().message});
                    }
                } else {
                    for (std::size_t i = off; i < end; ++i) {
                        committed.push_back(std::move(successes[i]));
                    }
                }
            }
        }
        successes = std::move(committed);
        recordTiming(TimingPhase::CommitContentIndex, contentWriteStart);
        if (!successes.empty()) {
            spdlog::debug("[PostIngestQueue] Batch DB write succeeded for {} documents",
                          successes.size());
        }
    }

    const auto failureWriteStart = std::chrono::steady_clock::now();
    if (!failures.empty() && meta_) {
        if (writeCoordinator_) {
            auto wb = std::make_unique<WriteBatch>();
            wb->source = "PostIngestQueue::extractionFailures";
            std::vector<std::string> failedHashes;
            failedHashes.reserve(failures.size());
            for (const auto& failure : failures) {
                if (failure.documentId >= 0) {
                    wb->ops.emplace_back(UpdateExtractionStatusOp{
                        failure.documentId, false, metadata::ExtractionStatus::Failed,
                        failure.errorMessage});
                }
                if (!failure.hash.empty()) {
                    failedHashes.push_back(failure.hash);
                }
            }
            if (!failedHashes.empty()) {
                wb->ops.emplace_back(
                    UpdateRepairStatusOp{std::move(failedHashes), metadata::RepairStatus::Failed});
            }
            if (!wb->ops.empty()) {
                enqueueWriteBatch(*writeCoordinator_, std::move(wb), "extraction failures", stop_);
            }
        } else {
            spdlog::warn("[PostIngestQueue] WriteCoordinator unavailable; cannot mark {} "
                         "extraction failures",
                         failures.size());
        }
    }
    if (!failures.empty()) {
        recordTiming(TimingPhase::CommitFailures, failureWriteStart);
    }

    const std::size_t completedDocs = successes.size() + failures.size();
    if (completedDocs > 0) {
        LexicalDeltaCommittedCallback cb;
        {
            std::lock_guard<std::mutex> lock(configMutex_);
            cb = lexicalDeltaCommittedCallback_;
        }
        if (cb) {
            cb(completedDocs);
        }
    }
}

void PostIngestQueue::dispatchEmbedRoute(std::span<PreparedMetadataEntry* const> matched,
                                         DispatchBatchContext& /*ctx*/) {
    auto embedQ = embedChannel_;
    const bool embedStageActive =
        (TuneAdvisor::postIngestStageActiveMask() &
         (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Embed))) != 0u;
    if (!embedQ || !embedStageActive || matched.empty()) {
        return;
    }

    std::vector<InternalEventBus::EmbedPreparedDoc> embedPreparedBatch;
    std::vector<std::string> embedHashBatch;
    std::size_t embedPreparedBatchPayloadBytes = 0;
    const std::size_t maxEmbedBatch =
        ResourceGovernor::instance().capEmbedJobDocuments(TuneAdvisor::resolvedEmbedJobDocCap());
    constexpr std::size_t kMaxPreparedEmbedPayloadBytes = 4ULL * 1024ULL * 1024ULL;
    const std::size_t maxPreparedEmbedBatchPayloadBytes = preparedEmbedBatchPayloadBytes();
    const auto dispatchPolicyStart = std::chrono::steady_clock::now();
    const auto dispatchPolicy = ConfigResolver::resolveEmbeddingDispatchPolicy();
    recordTimingDuration(TimingPhase::DispatchSetupConfig,
                         std::chrono::steady_clock::now() - dispatchPolicyStart);
    const auto& selectionCfg = dispatchPolicy.selection;
    embedPreparedBatch.reserve(std::min<std::size_t>(maxEmbedBatch, matched.size()));
    embedHashBatch.reserve(std::min<std::size_t>(maxEmbedBatch, matched.size()));

    auto flushEmbedBatch = [&]() {
        if (!embedQ || (embedPreparedBatch.empty() && embedHashBatch.empty())) {
            embedPreparedBatch.clear();
            embedHashBatch.clear();
            return;
        }

        const std::uint64_t preparedDocsCount = embedPreparedBatch.size();
        std::uint64_t preparedChunksCount = 0;
        for (const auto& d : embedPreparedBatch) {
            preparedChunksCount += static_cast<std::uint64_t>(d.chunks.size());
        }
        const std::uint64_t hashOnlyDocsCount = embedHashBatch.size();

        InternalEventBus::EmbedJob job;
        job.preparedDocs = std::move(embedPreparedBatch);
        job.hashes = std::move(embedHashBatch);
        job.batchSize = static_cast<uint32_t>(job.preparedDocs.size() + job.hashes.size());
        const auto batchSize = job.batchSize;
        job.hashes.reserve(job.hashes.size() + job.preparedDocs.size());
        for (const auto& doc : job.preparedDocs) {
            job.hashes.push_back(doc.hash);
        }
        job.skipExisting = true;
        job.updateSemanticGraph = selectionCfg.updateSemanticGraphDuringIngest;

        constexpr auto kEnqueueTimeout = std::chrono::milliseconds(100);
        constexpr uint32_t kMaxEmbedEnqueueWaits = 50u; // 5s cap to avoid starving WorkCoordinator
        uint32_t waits = 0;
        bool pushed = false;
        const auto enqueueStart = std::chrono::steady_clock::now();
        while (!stop_.load(std::memory_order_acquire) && waits < kMaxEmbedEnqueueWaits) {
            // push_wait moves `job` only when it returns true.
            // NOLINTNEXTLINE(bugprone-use-after-move)
            if (embedQ->push_wait(std::move(job), kEnqueueTimeout)) {
                pushed = true;
                InternalEventBus::instance().incEmbedQueued(batchSize);
                embedJobsEmitted_.fetch_add(1, std::memory_order_relaxed);
                embedDocsEmitted_.fetch_add(batchSize, std::memory_order_relaxed);
                embedPreparedDocsEmitted_.fetch_add(preparedDocsCount, std::memory_order_relaxed);
                embedHashOnlyDocsEmitted_.fetch_add(hashOnlyDocsCount, std::memory_order_relaxed);
                TuningManager::notifyWakeup();
                if (preparedDocsCount > 0) {
                    InternalEventBus::instance().incEmbedPreparedQueued(preparedDocsCount,
                                                                        preparedChunksCount);
                }
                if (hashOnlyDocsCount > 0) {
                    InternalEventBus::instance().incEmbedHashOnlyDocsQueued(hashOnlyDocsCount);
                }
                break;
            }
            ++waits;
            if ((waits % 20u) == 1u) {
                spdlog::warn(
                    "[PostIngestQueue] embed enqueue waiting on full channel (batch={}, waits={})",
                    batchSize, waits);
            }
        }
        recordTimingDuration(TimingPhase::DispatchEmbedEnqueue,
                             std::chrono::steady_clock::now() - enqueueStart);
        if (!pushed) {
            InternalEventBus::instance().incEmbedDropped(batchSize);
        }
        embedPreparedBatch.clear();
        embedHashBatch.clear();
        embedPreparedBatchPayloadBytes = 0;
    };

    const auto& chunkPolicy = dispatchPolicy.chunking;
    const auto chunkerStart = std::chrono::steady_clock::now();
    auto embedChunker =
        yams::vector::createChunker(chunkPolicy.strategy, chunkPolicy.config, nullptr);
    recordTimingDuration(TimingPhase::DispatchSetupChunker,
                         std::chrono::steady_clock::now() - chunkerStart);

    auto makePreparedDoc = [&](const PreparedMetadataEntry& prepared)
        -> std::optional<InternalEventBus::EmbedPreparedDoc> {
        if (!embedChunker) {
            return std::nullopt;
        }
        embed::EmbedSourceDoc src;
        src.hash = prepared.hash;
        src.extractedText = prepared.extractedText;
        src.fileName = prepared.fileName;
        src.filePath = prepared.filePath;
        src.mimeType = prepared.mimeType;
        auto preparedDoc = embed::prepareEmbedPreparedDoc(src, *embedChunker, selectionCfg);
        if (!preparedDoc) {
            return std::nullopt;
        }
        preparedDoc->preparationRecipe =
            embed::embeddingPreparationRecipe(chunkPolicy, selectionCfg);

        std::size_t payloadBytes = 0;
        for (const auto& chunk : preparedDoc->chunks) {
            payloadBytes += chunk.content.size();
            if (payloadBytes > kMaxPreparedEmbedPayloadBytes) {
                spdlog::debug("[PostIngestQueue] prepared embed payload for {} is {} bytes; "
                              "queueing hash-only fallback",
                              prepared.hash, payloadBytes);
                return std::nullopt;
            }
        }
        return preparedDoc;
    };

    for (const auto* preparedPtr : matched) {
        const auto& prepared = *preparedPtr;
        const auto embedPrepareStart = std::chrono::steady_clock::now();
        auto preparedDoc = makePreparedDoc(prepared);
        recordTimingDuration(TimingPhase::DispatchEmbedPrepare,
                             std::chrono::steady_clock::now() - embedPrepareStart);
        if (preparedDoc && !preparedDoc->chunks.empty()) {
            std::size_t docPayloadBytes = 0;
            for (const auto& chunk : preparedDoc->chunks) {
                docPayloadBytes += chunk.content.size();
            }
            if (!embedPreparedBatch.empty() && embedPreparedBatchPayloadBytes + docPayloadBytes >
                                                   maxPreparedEmbedBatchPayloadBytes) {
                flushEmbedBatch();
            }
            embedPreparedBatchPayloadBytes += docPayloadBytes;
            embedPreparedBatch.push_back(std::move(*preparedDoc));
        } else {
            embedHashBatch.push_back(prepared.hash);
        }

        if ((embedPreparedBatch.size() + embedHashBatch.size()) >= maxEmbedBatch) {
            flushEmbedBatch();
        }
    }

    flushEmbedBatch();
}

void PostIngestQueue::dispatchSuccesses(std::vector<PreparedMetadataEntry>& successes) {
    const auto timingStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming(TimingPhase::DispatchSuccesses, start); }
    } timingGuard{this, timingStart};

    dispatchViaRouter(successes, /*allowEmbed=*/true);

    for (std::size_t i = 0; i < successes.size(); ++i) {
        InternalEventBus::instance().incPostConsumed();
    }
}

} // namespace yams::daemon
