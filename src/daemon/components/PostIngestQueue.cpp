#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include "embedding_derivation_policy.h"
#include "post_ingest_nl_graph_builder.h"
#include "title_enrichment_policy.h"
#include <boost/asio.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/api/content_store.h>
#include <yams/common/log_rate_limiter.h>
#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/core/cpp23_features.hpp>
#include <yams/core/uuid.h>
#include <yams/daemon/async_batcher.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/pressure_limited_poller.h>
#include <yams/daemon/resource/external_entity_provider_adapter.h>
#include <yams/extraction/extraction_util.h>
#include <yams/extraction/text_extractor.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/content_index_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/profiling.h>
#include <yams/search/query_text_utils.h>
#include <yams/vector/document_chunker.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include <yams/daemon/components/embed_preparer.h>
#include <yams/extraction/title_util.h>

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

std::string normalizeEntityTextForKey(std::string_view text) {
    return yams::search::normalizeEntityTextForKey(text);
}

std::string canonicalizeNlEntityType(std::string_view rawType, std::string_view rawText) {
    return yams::search::canonicalizeEntityType(rawType, rawText);
}

bool isLowValueNlEntity(std::string_view normalizedText, std::string_view normalizedType) {
    return yams::search::isLowValueEntityText(normalizedText, normalizedType);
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

    const std::string normalizedText = normalizeEntityTextForKey(qc.text);
    const std::string normalizedType = canonicalizeNlEntityType(qc.type, qc.text);
    if (isLowValueNlEntity(normalizedText, normalizedType)) {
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

} // namespace

#ifdef YAMS_TEST_PROVIDER_CONTROLS
void PostIngestQueue::testing_setPreparedEmbedBatchPayloadBytes(std::size_t bytes) {
    gPreparedEmbedBatchPayloadBytes.store(bytes, std::memory_order_relaxed);
}

void PostIngestQueue::testing_resetPreparedEmbedBatchPayloadBytes() {
    gPreparedEmbedBatchPayloadBytes.store(0, std::memory_order_relaxed);
}
#endif

// Dynamic concurrency limits from TuneAdvisor
std::size_t PostIngestQueue::maxExtractionConcurrent() {
    // Use the budget allocator's decision — it already guarantees >=1 when
    // totalBudget>=1.  A hard floor of 4 would consume most of the budget on
    // small-core machines and starve downstream stages (KG, Enrich).
    return std::max<std::size_t>(1u,
                                 static_cast<std::size_t>(TuneAdvisor::postExtractionConcurrent()));
}

std::size_t PostIngestQueue::maxKgConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(
                     TuneAdvisor::PostIngestStage::KnowledgeGraph))) == 0u) {
        return 0;
    }
    // Guarantee forward progress for active KG pollers on low-budget (1-2 core) hosts;
    // pausing KG is controlled by stagePaused_, not a 0 concurrency budget.
    return std::max<std::size_t>(1u, static_cast<std::size_t>(TuneAdvisor::postKgConcurrent()));
}

std::size_t PostIngestQueue::maxEntityConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Entity))) ==
        0u) {
        return 0;
    }
    return std::max<std::size_t>(1u, static_cast<std::size_t>(TuneAdvisor::postEntityConcurrent()));
}

std::size_t PostIngestQueue::maxTitleConcurrent() {
    const uint32_t mask = TuneAdvisor::postIngestStageActiveMask();
    if ((mask & (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Title))) == 0u) {
        return 0;
    }
    // Title extraction shares ONNX resources with embeddings, so limit concurrency
    // to allow both to run in parallel without starving each other
    return std::max<std::size_t>(1u, static_cast<std::size_t>(TuneAdvisor::postTitleConcurrent()));
}

PostIngestQueue::PostIngestQueue(
    std::shared_ptr<api::IContentStore> store, std::shared_ptr<metadata::MetadataRepository> meta,
    std::vector<std::shared_ptr<extraction::IContentExtractor>> extractors,
    std::shared_ptr<metadata::KnowledgeGraphStore> kg,
    std::shared_ptr<GraphComponent> graphComponent, WorkCoordinator* coordinator,
    WorkCoordinator* entityCoordinator, std::size_t capacity)
    : store_(std::move(store)), meta_(std::move(meta)), extractors_(std::move(extractors)),
      kg_(std::move(kg)), graphComponent_(std::move(graphComponent)), coordinator_(coordinator),
      entityCoordinator_(entityCoordinator), capacity_(capacity ? capacity : 1000) {
    if (meta_) {
        contentIndexWriter_ = std::make_unique<metadata::ContentIndexWriter>(meta_);
    }
    initializeChannels();
    spdlog::info("[PostIngestQueue] Created (parallel processing via WorkCoordinator)");
    try {
        refreshStageAvailability();
    } catch (...) {
        for (std::size_t i = 0; i < kStageCount; ++i) {
            publishStageActivity(i, false);
        }
        throw;
    }
}

// Teardown only locks, logs and waits; a throw here means a broken mutex or allocator.
// NOLINTNEXTLINE(bugprone-exception-escape)
PostIngestQueue::~PostIngestQueue() {
    stop_.store(true, std::memory_order_release);
    cancelPendingKgJobs(true, "destructor shutdown");
    for (std::size_t i = 0; i < kStageCount; ++i) {
        publishStageActivity(i, false);
    }
    signalAllWakeTimers();
    notifyLifecycle();

    // Wait for all pollers and in-flight operations to quiesce before
    // destroying members. Otherwise detached coroutines can outlive `this`.
    bool dtorQuiesced = false;
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        dtorQuiesced =
            lifecycleCv_.wait_until(lock, deadline, [this]() { return shutdownQuiesced(); });
    }

    if (!dtorQuiesced) {
        spdlog::critical("[PostIngestQueue] destructor: shutdown not quiesced after 1500ms; "
                         "stages started: extraction={}, kg={}, symbol={}, entity={}, title={}, "
                         "inflight={}, callbacksInFlight={}",
                         stageStarted_[0].load(), stageStarted_[1].load(), stageStarted_[2].load(),
                         stageStarted_[3].load(), stageStarted_[4].load(), totalInFlight(),
                         callbacksInFlight_.load());
        // Second and final window
        auto secondDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
        {
            std::unique_lock<std::mutex> lock(lifecycleMutex_);
            dtorQuiesced = lifecycleCv_.wait_until(lock, secondDeadline,
                                                   [this]() { return shutdownQuiesced(); });
        }
        if (dtorQuiesced) {
            spdlog::info("[PostIngestQueue] destructor: pollers quiesced during second window");
        } else {
            spdlog::critical(
                "[PostIngestQueue] destructor: shutdown still not quiesced after 2000ms total");
        }
    }

    YAMS_ASSERT(dtorQuiesced || shutdownQuiesced(),
                "PostIngestQueue destroyed before pollers and callbacks quiesced");

    // Detach wake timers to prevent use-after-free in steady_timer destructor.
    // The timers hold references to io_context service objects that may be
    // destroyed before PostIngestQueue member destructors run during shutdown.
    // Each new-expression intentionally leaks a moved-from shared_ptr; the
    // try-catch silences the allocation-failure static-analysis warning.
    std::lock_guard<std::mutex> wakeLock(wakeTimerMutex_);
    try {
        if (extractionWakeTimer_) {
            (void)new std::shared_ptr<boost::asio::steady_timer>(std::move(extractionWakeTimer_));
        }
        if (kgWakeTimer_) {
            (void)new std::shared_ptr<boost::asio::steady_timer>(std::move(kgWakeTimer_));
        }
        if (entityWakeTimer_) {
            (void)new std::shared_ptr<boost::asio::steady_timer>(std::move(entityWakeTimer_));
        }
        if (titleWakeTimer_) {
            (void)new std::shared_ptr<boost::asio::steady_timer>(std::move(titleWakeTimer_));
        }
    } catch (...) {
        spdlog::debug("[PostIngestQueue] timer detach allocation failed during shutdown");
    }
}

void PostIngestQueue::setWakeTimer(Stage stage, std::shared_ptr<boost::asio::steady_timer> timer) {
    std::lock_guard<std::mutex> lock(wakeTimerMutex_);
    switch (stage) {
        case Stage::Extraction:
            extractionWakeTimer_ = std::move(timer);
            break;
        case Stage::KnowledgeGraph:
            kgWakeTimer_ = std::move(timer);
            break;
        case Stage::Symbol: // Retired in v0.20: no poller, no wake timer.
            break;
        case Stage::Entity:
            entityWakeTimer_ = std::move(timer);
            break;
        case Stage::Title:
            titleWakeTimer_ = std::move(timer);
            break;
    }
}

void PostIngestQueue::signalWakeTimer(Stage stage) {
    std::shared_ptr<boost::asio::steady_timer> timer;
    {
        std::lock_guard<std::mutex> lock(wakeTimerMutex_);
        switch (stage) {
            case Stage::Extraction:
                timer = extractionWakeTimer_;
                break;
            case Stage::KnowledgeGraph:
                timer = kgWakeTimer_;
                break;
            case Stage::Symbol: // Retired in v0.20: no poller, no wake timer.
                break;
            case Stage::Entity:
                timer = entityWakeTimer_;
                break;
            case Stage::Title:
                timer = titleWakeTimer_;
                break;
        }
    }
    if (timer) {
        // NB: read the executor into a local BEFORE moving `timer` into the
        // handler. Function-argument evaluation order is unspecified in C++,
        // and MSVC evaluates the lambda capture (which moves `timer` to null)
        // before `timer->get_executor()`, dereferencing a moved-from shared_ptr
        // -> read from null+offset -> access violation. Left-to-right compilers
        // (GCC/Clang on Linux) happened to evaluate get_executor() first, which
        // is why this crash was Windows-only.
        auto executor = timer->get_executor();
        boost::asio::post(executor,
                          [timer = std::move(timer)]() mutable { (void)timer->cancel(); });
    }
}

#ifdef _WIN32
// On Windows, destroying a steady_timer while a coroutine is suspended on
// async_wait will SIGSEGV. Detach by moving into a leaked allocation so
// the timer outlives any pending coroutine, matching the destructor path.
static void leakWakeTimer(std::shared_ptr<boost::asio::steady_timer>& t) noexcept {
    if (t) {
        try {
            (void)new std::shared_ptr<boost::asio::steady_timer>(std::move(t));
        } catch (...) {
        }
    }
}
#endif

void PostIngestQueue::signalAllWakeTimers() {
    signalWakeTimer(Stage::Extraction);
    signalWakeTimer(Stage::KnowledgeGraph);
    signalWakeTimer(Stage::Entity);
    signalWakeTimer(Stage::Title);
}

void PostIngestQueue::clearWakeTimers() {
    std::lock_guard<std::mutex> lock(wakeTimerMutex_);
#ifdef _WIN32
    leakWakeTimer(extractionWakeTimer_);
    leakWakeTimer(kgWakeTimer_);
    leakWakeTimer(entityWakeTimer_);
    leakWakeTimer(titleWakeTimer_);
#else
    extractionWakeTimer_.reset();
    kgWakeTimer_.reset();
    entityWakeTimer_.reset();
    titleWakeTimer_.reset();
#endif
}

void PostIngestQueue::start() {
    bool expected = false;
    if (startGuard_.load(std::memory_order_acquire) &&
        !stageStarted_[0].load(std::memory_order_acquire) &&
        !stageStarted_[1].load(std::memory_order_acquire) &&
        !stageStarted_[2].load(std::memory_order_acquire) &&
        !stageStarted_[3].load(std::memory_order_acquire) &&
        !stageStarted_[4].load(std::memory_order_acquire) && totalInFlight() == 0 &&
        callbacksInFlight_.load(std::memory_order_acquire) == 0) {
        startGuard_.store(false, std::memory_order_release);
    }
    if (!startGuard_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        spdlog::debug("[PostIngestQueue] start() ignored; pollers already active or starting");
        return;
    }

    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        stop_.store(false, std::memory_order_release);
        for (auto& spawned : stageSpawned_) {
            spawned.store(false, std::memory_order_release);
        }
    }
    refreshStageAvailability();
    logStageAvailabilitySnapshot();
    initializeGradientLimiters();

    bool startKg = graphComponent_ != nullptr;
    bool startEntity = false;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        startEntity = !entityProviders_.empty();
    }
    const bool startTitle = hasTitleExtractor();

    bool spawnExtraction = false;
    bool spawnKg = false;
    bool spawnEntity = false;
    bool spawnTitle = false;
    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        if (!stop_.load(std::memory_order_acquire)) {
            spawnExtraction = !stageSpawned_[0].exchange(true, std::memory_order_acq_rel);
            if (startKg) {
                spawnKg = !stageSpawned_[1].exchange(true, std::memory_order_acq_rel);
            }
            if (startEntity) {
                spawnEntity = !stageSpawned_[3].exchange(true, std::memory_order_acq_rel);
            }
            if (startTitle) {
                spawnTitle = !stageSpawned_[4].exchange(true, std::memory_order_acq_rel);
            }
        }
    }

    if (spawnExtraction) {
        spdlog::info("[PostIngestQueue] Spawning channelPoller coroutine...");
        coordinator_->spawnDetached(coordinator_->makeStrand(), channelPoller());
    }
    if (spawnKg) {
        spdlog::info("[PostIngestQueue] Spawning kgPoller coroutine...");
        coordinator_->spawnDetached(coordinator_->makeStrand(), kgPoller());
    }
    if (spawnEntity) {
        spdlog::info("[PostIngestQueue] Spawning entityPoller coroutine...");
        auto* entityCoordinator = entityCoordinator_ ? entityCoordinator_ : coordinator_;
        auto entityExec = entityCoordinator->makeStrand();
        entityCoordinator->spawnDetached(entityExec, entityPoller());
    }
    if (spawnTitle) {
        spdlog::info("[PostIngestQueue] Spawning titlePoller coroutine...");
        coordinator_->spawnDetached(coordinator_->makeStrand(), titlePoller());
    }

    const auto startupDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    bool allStarted = false;
    {
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        allStarted = lifecycleCv_.wait_until(
            lock, startupDeadline, [this, startKg, startEntity, startTitle]() {
                return stageStarted_[0].load(std::memory_order_acquire) &&
                       (!startKg || stageStarted_[1].load(std::memory_order_acquire)) &&
                       (!startEntity || stageStarted_[3].load(std::memory_order_acquire)) &&
                       (!startTitle || stageStarted_[4].load(std::memory_order_acquire));
            });
    }

    if (!allStarted) {
        spdlog::warn("[PostIngestQueue] not all required stages started within 100ms; "
                     "extraction={}, kg={}, symbol={}, entity={}, title={}",
                     stageStarted_[0].load(), stageStarted_[1].load(), stageStarted_[2].load(),
                     stageStarted_[3].load(), stageStarted_[4].load());
    }

    spdlog::info("[PostIngestQueue] Pollers started (extraction={}, kg={}, symbol={}, entity={}, "
                 "title={})",
                 stageStarted_[0].load(), stageStarted_[1].load(), stageStarted_[2].load(),
                 stageStarted_[3].load(), stageStarted_[4].load());
}

void PostIngestQueue::stop() {
    {
        // Share lifecycleMutex_ + pendingKgMutex_ so stop() has a strict boundary against both
        // KG admission and late-bind poller spawning.
        std::scoped_lock lock(lifecycleMutex_, pendingKgMutex_);
        stop_.store(true, std::memory_order_release);
    }
    cancelPendingKgJobs(true, "queue shutdown");
    notifyLifecycle();
    signalAllWakeTimers();
    for (std::size_t i = 0; i < kStageCount; ++i) {
        publishStageActivity(i, false);
    }

    spdlog::info("[PostIngestQueue] Stop requested");

    // Wait for all poller coroutines to observe stop_ and exit, plus any
    // in-flight callbacks to drain to zero.  The first deadline is the
    // normal expected path; if a poller is stuck (e.g., the title poller
    // sleeping in its capability-check loop), we log which stages are
    // still alive and grant a second window before proceeding.
    bool quiesced = false;
    {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
        std::unique_lock<std::mutex> lock(lifecycleMutex_);
        quiesced = lifecycleCv_.wait_until(lock, deadline, [this]() { return shutdownQuiesced(); });
    }

    if (!quiesced) {
        // The title poller is the usual suspect — it sits in a 250ms
        // capability-sleep loop when no title extractor is available.
        spdlog::warn("[PostIngestQueue] shutdown not quiesced after 1500ms; stages still started: "
                     "extraction={}, kg={}, symbol={}, entity={}, title={}, inflight={}, "
                     "callbacksInFlight={}",
                     stageStarted_[0].load(), stageStarted_[1].load(), stageStarted_[2].load(),
                     stageStarted_[3].load(), stageStarted_[4].load(), totalInFlight(),
                     callbacksInFlight_.load());

        // Grant one extra window.  The title poller's capability-sleep timer
        // is 250ms, so 500ms gives it at least one full sleep→wake→check cycle.
        auto secondDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
        {
            std::unique_lock<std::mutex> lock(lifecycleMutex_);
            quiesced = lifecycleCv_.wait_until(lock, secondDeadline,
                                               [this]() { return shutdownQuiesced(); });
        }
        if (quiesced) {
            spdlog::info("[PostIngestQueue] pollers quiesced during second window");
        } else {
            spdlog::critical("[PostIngestQueue] shutdown still not quiesced after 2000ms total; "
                             "proceeding with wake-timer cleanup — this may crash on Windows if "
                             "a poller coroutine is still suspended on a wake timer");
        }
    }

    // clearWakeTimers() destroys the shared_ptr<steady_timer> instances.
    // This is safe only when all pollers have exited, because a suspended
    // coroutine referencing a destroyed timer will SIGSEGV.
    {
        std::lock_guard<std::mutex> lock(lifecycleMutex_);
        for (auto& spawned : stageSpawned_) {
            spawned.store(false, std::memory_order_release);
        }
        startGuard_.store(false, std::memory_order_release);
    }
    clearWakeTimers();
}

// ============================================================================
// Pause/Resume Support (for ResourceGovernor pressure response)
// ============================================================================

namespace {
constexpr TuneAdvisor::PostIngestStage kTuneAdvisorStages[] = {
    TuneAdvisor::PostIngestStage::Extraction, TuneAdvisor::PostIngestStage::KnowledgeGraph,
    TuneAdvisor::PostIngestStage::Symbol,     TuneAdvisor::PostIngestStage::Entity,
    TuneAdvisor::PostIngestStage::Title,
};
static_assert(std::size(kTuneAdvisorStages) == 5,
              "kTuneAdvisorStages must stay in sync with PostIngestQueue::Stage");
} // namespace

void PostIngestQueue::publishStageActivity(std::size_t index, bool active) {
    YAMS_PRECONDITION(index < kStageCount,
                      "publishStageActivity requires a valid PostIngestQueue stage index");
    std::lock_guard lock(stageActivityMutex_);
    if (stageActivityPublished_[index] == active) {
        return;
    }
    if (active) {
        stageActivityTokens_[index] =
            TuneAdvisor::acquirePostIngestStageActivity(kTuneAdvisorStages[index]);
        stageActivityPublished_[index] = true;
    } else {
        TuneAdvisor::releasePostIngestStageActivity(kTuneAdvisorStages[index],
                                                    stageActivityTokens_[index]);
        stageActivityPublished_[index] = false;
        stageActivityTokens_[index] = 0;
    }
}

void PostIngestQueue::pauseStage(Stage stage) {
    const auto idx = static_cast<std::size_t>(yams::features::to_underlying(stage));
    YAMS_PRECONDITION(idx < kStageCount, "pauseStage requires a valid PostIngestQueue::Stage");
    stagePaused_[idx].store(true, std::memory_order_release);
    publishStageActivity(idx, false);
    spdlog::info("[PostIngestQueue] Paused {} stage", kStageNames[idx]);
}

void PostIngestQueue::resumeStage(Stage stage) {
    const auto idx = static_cast<std::size_t>(yams::features::to_underlying(stage));
    YAMS_PRECONDITION(idx < kStageCount, "resumeStage requires a valid PostIngestQueue::Stage");
    stagePaused_[idx].store(false, std::memory_order_release);
    refreshStageAvailability();
    signalWakeTimer(stage);
    spdlog::info("[PostIngestQueue] Resumed {} stage", kStageNames[idx]);
}

bool PostIngestQueue::isStagePaused(Stage stage) const {
    const auto idx = static_cast<std::size_t>(yams::features::to_underlying(stage));
    YAMS_PRECONDITION(idx < kStageCount, "isStagePaused requires a valid PostIngestQueue::Stage");
    return stagePaused_[idx].load(std::memory_order_acquire);
}

void PostIngestQueue::setKnowledgeGraphEnabled(bool enabled) {
    std::size_t cancelled = 0;
    bool wasEnabled = false;
    {
        // Serialize enablement changes with KG admission so that no producer can publish a job
        // after disablement returns. Explicit disablement is outside the pipeline and therefore
        // clears deferred jobs without recording pipeline drops.
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        wasEnabled = knowledgeGraphEnabled_.exchange(enabled, std::memory_order_acq_rel);
        if (!enabled) {
            cancelled = pendingKgJobs_.size();
            pendingKgJobs_.clear();
        }
    }
    refreshStageAvailability();
    if (enabled && !wasEnabled) {
        signalWakeTimer(Stage::KnowledgeGraph);
    }
    if (cancelled > 0) {
        spdlog::info(
            "[PostIngestQueue] KnowledgeGraph dispatch disabled (cancelled {} deferred jobs)",
            cancelled);
    } else {
        spdlog::info("[PostIngestQueue] KnowledgeGraph dispatch {}",
                     enabled ? "enabled" : "disabled");
    }
}

void PostIngestQueue::pauseAll() {
    for (std::size_t i = 0; i < kStageCount; ++i) {
        stagePaused_[i].store(true, std::memory_order_release);
        publishStageActivity(i, false);
    }
    spdlog::warn("[PostIngestQueue] All stages paused (emergency mode)");
}

void PostIngestQueue::resumeAll() {
    for (std::size_t i = 0; i < kStageCount; ++i) {
        stagePaused_[i].store(false, std::memory_order_release);
    }
    refreshStageAvailability();
    signalAllWakeTimers();
    spdlog::info("[PostIngestQueue] All stages resumed (normal operation)");
}

void PostIngestQueue::setEntityProviders(
    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> providers) {
    bool hadProviders = false;
    bool hasProviders = false;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        hadProviders = !entityProviders_.empty();
        entityProviders_ = std::move(providers);
        hasProviders = !entityProviders_.empty();
    }
    refreshStageAvailability();
    if (!hadProviders && hasProviders) {
        bool shouldSpawn = false;
        {
            std::lock_guard<std::mutex> lock(lifecycleMutex_);
            if (startGuard_.load(std::memory_order_acquire) &&
                !stop_.load(std::memory_order_acquire) && coordinator_ != nullptr) {
                shouldSpawn = !stageSpawned_[3].exchange(true, std::memory_order_acq_rel);
            }
        }
        if (shouldSpawn) {
            spdlog::info(
                "[PostIngestQueue] Spawning entityPoller coroutine (late provider bind)...");
            auto* entityCoordinator = entityCoordinator_ ? entityCoordinator_ : coordinator_;
            auto entityExec = entityCoordinator->makeStrand();
            entityCoordinator->spawnDetached(entityExec, entityPoller());
        } else {
            signalWakeTimer(Stage::Entity);
        }
    }

    if (!hadProviders && hasProviders && processed_.load(std::memory_order_relaxed) > 0) {
        requeueMissedEntityExtractions();
    }
}

void PostIngestQueue::setTitleExtractor(search::EntityExtractionFunc extractor) {
    bool hadExtractor = false;
    bool hasExtractor = false;
    {
        std::lock_guard<std::mutex> lock(titleExtractorMutex_);
        hadExtractor = static_cast<bool>(titleExtractor_);
        titleExtractor_ = std::move(extractor);
        hasExtractor = static_cast<bool>(titleExtractor_);
    }
    refreshStageAvailability();
    if (!hadExtractor && hasExtractor) {
        bool shouldSpawn = false;
        {
            std::lock_guard<std::mutex> lock(lifecycleMutex_);
            if (startGuard_.load(std::memory_order_acquire) &&
                !stop_.load(std::memory_order_acquire) && coordinator_ != nullptr) {
                shouldSpawn = !stageSpawned_[4].exchange(true, std::memory_order_acq_rel);
            }
        }
        if (shouldSpawn) {
            spdlog::info(
                "[PostIngestQueue] Spawning titlePoller coroutine (late extractor bind)...");
            coordinator_->spawnDetached(coordinator_->makeStrand(), titlePoller());
        } else {
            signalWakeTimer(Stage::Title);
        }
    }
}

search::EntityExtractionFunc PostIngestQueue::getTitleExtractor() const {
    std::lock_guard<std::mutex> lock(titleExtractorMutex_);
    return titleExtractor_;
}

bool PostIngestQueue::hasTitleExtractor() const {
    std::lock_guard<std::mutex> lock(titleExtractorMutex_);
    return static_cast<bool>(titleExtractor_);
}

void PostIngestQueue::refreshStageAvailability() {
    const bool extractionActive = !stagePaused_[0].load(std::memory_order_acquire);
    publishStageActivity(0, extractionActive);

    const bool kgActive = graphComponent_ != nullptr &&
                          knowledgeGraphEnabled_.load(std::memory_order_acquire) &&
                          !stagePaused_[1].load(std::memory_order_acquire);
    publishStageActivity(1, kgActive);

    // The symbol stage was retired in v0.20; its slot stays so stage indices remain stable.
    publishStageActivity(2, false);

    bool entityCapable = false;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        entityCapable = !entityProviders_.empty();
    }
    const bool entityActive = entityCapable && !stagePaused_[3].load(std::memory_order_acquire);
    publishStageActivity(3, entityActive);

    const bool titleActive =
        hasTitleExtractor() && !stagePaused_[4].load(std::memory_order_acquire);
    publishStageActivity(4, titleActive);
}

void PostIngestQueue::logStageAvailabilitySnapshot() const {
    bool entityCapable = false;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        entityCapable = !entityProviders_.empty();
    }

    spdlog::info(
        "[PostIngestQueue] Stage snapshot: active={{extraction={}, kg={}, entity={}, title={}}} "
        "paused={{extraction={}, kg={}, entity={}, title={}}} limits={{extraction={}, kg={}, "
        "entity={}, title={}}}",
        !stagePaused_[0].load(std::memory_order_acquire),
        graphComponent_ != nullptr && knowledgeGraphEnabled_.load(std::memory_order_acquire) &&
            !stagePaused_[1].load(std::memory_order_acquire),
        entityCapable && !stagePaused_[3].load(std::memory_order_acquire),
        hasTitleExtractor() && !stagePaused_[4].load(std::memory_order_acquire),
        stagePaused_[0].load(std::memory_order_acquire),
        stagePaused_[1].load(std::memory_order_acquire),
        stagePaused_[3].load(std::memory_order_acquire),
        stagePaused_[4].load(std::memory_order_acquire), maxExtractionConcurrent(),
        maxKgConcurrent(), maxEntityConcurrent(), maxTitleConcurrent());
}

void PostIngestQueue::requeueMissedEntityExtractions() {
    if (!meta_) {
        return;
    }

    // Snapshot current entity providers to check extension support
    std::vector<std::shared_ptr<ExternalEntityProviderAdapter>> providers;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        providers = entityProviders_;
    }
    if (providers.empty()) {
        return;
    }

    // Query all indexed documents and dispatch eligible ones to the entity channel
    metadata::DocumentQueryOptions opts;
    auto result = meta_->queryDocuments(opts);
    if (!result) {
        spdlog::warn("[PostIngestQueue] Failed to query documents for entity re-queue: {}",
                     result.error().message);
        return;
    }

    size_t dispatched = 0;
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

std::size_t PostIngestQueue::resolveChannelCapacity() const {
    std::size_t cap = capacity_;
    if (cap == 0) {
        cap = static_cast<std::size_t>(TuneAdvisor::postIngestQueueMax());
    }
    if (cap == 0) {
        cap = 1;
    }
    return cap;
}

std::size_t PostIngestQueue::boundedStageChannelCapacity(std::size_t defaultCap) const {
    return std::max<std::size_t>(1u, std::min(defaultCap, resolveChannelCapacity()));
}

double PostIngestQueue::kgChannelFillRatio(std::size_t* depthOut, std::size_t* capacityOut) const {
    auto ch = kgChannel_;
    if (!ch) {
        if (depthOut)
            *depthOut = 0;
        if (capacityOut)
            *capacityOut = 0;
        return 0.0;
    }

    const std::size_t cap = std::max<std::size_t>(1u, ch->capacity());
    std::size_t pending = 0;
    {
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        pending = pendingKgJobs_.size();
    }
    const std::size_t depth = ch->size_approx() + pending;
    if (depthOut)
        *depthOut = depth;
    if (capacityOut)
        *capacityOut = cap;
    return std::min(1.0, static_cast<double>(depth) / static_cast<double>(cap));
}

std::size_t PostIngestQueue::adaptiveExtractionBatchSize(std::size_t baseBatchSize) const {
    baseBatchSize = std::max<std::size_t>(1u, baseBatchSize);
    constexpr std::size_t kExtractionBatchFloor = 4u;
    return std::max(baseBatchSize, kExtractionBatchFloor);
}

std::size_t PostIngestQueue::adaptiveStageBatchSize(std::size_t queueDepth,
                                                    std::size_t baseBatchSize,
                                                    std::size_t batchCap) const {
    const std::size_t tuned = std::max<std::size_t>(1u, std::min(baseBatchSize, batchCap));

    // Keep batches small at low depth for latency, but force larger fan-out under pressure.
    if (queueDepth >= 1024) {
        return std::max<std::size_t>(tuned, std::min<std::size_t>(batchCap, 32u));
    }
    if (queueDepth >= 512) {
        return std::max<std::size_t>(tuned, std::min<std::size_t>(batchCap, 16u));
    }
    if (queueDepth >= 128) {
        return std::max<std::size_t>(tuned, std::min<std::size_t>(batchCap, 8u));
    }
    return tuned;
}

bool PostIngestQueue::isKgChannelBackpressured() const {
    if (!knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
        return false;
    }
    return kgChannelFillRatio() >= PostIngestQueue::kKgBackpressureThreshold;
}

PostIngestQueue::BackpressureStatus PostIngestQueue::getBackpressureStatus() const {
    BackpressureStatus st;
    st.threshold = PostIngestQueue::kKgBackpressureThreshold;
    st.kgFillRatio = kgChannelFillRatio(&st.kgDepth, &st.kgCapacity);
    return st;
}

void PostIngestQueue::checkDrainAndSignal() {
    // Check if queue is now drained (all stages idle)
    const bool channelsEmpty =
        size() == 0 && kgQueueDepth() == 0 && entityQueueDepth() == 0 && titleQueueDepth() == 0;
    if (channelsEmpty && totalInFlight() == 0) {
        // Only signal if we were previously active (had work)
        bool expected = true;
        if (wasActive_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            // Flush pending WriteCoordinator batches before signaling.
            // Ensures entity/edge/alias writes are committed before the
            // search engine rebuild reads corpus stats.
            if (writeCoordinator_) {
                writeCoordinator_->flush(std::chrono::seconds(30));
            }

            // Queue just became drained - signal corpus stats stale
            if (meta_) {
                meta_->signalCorpusStatsStale();
            }

            // Invoke drain callback (for search engine rebuild trigger)
            DrainCallback cb;
            {
                std::lock_guard<std::mutex> lock(drainCallbackMutex_);
                cb = drainCallback_;
            }
            if (cb) {
                cb();
            }

            TuningManager::notifyWakeup();

            spdlog::debug(
                "[PostIngestQueue] Queue drained, signaled corpus stats and drain callback");
        }
    }
}

template <typename Job>
PressureLimitedPollerConfig<Job> PostIngestQueue::makePollerConfig(
    Stage stage, std::string stageName, std::function<GradientLimiter*()> getLimiter,
    std::function<std::size_t()> maxConcurrent, boost::asio::any_io_executor executor,
    std::function<std::string(const Job&)> getHash,
    std::shared_ptr<boost::asio::steady_timer> wakeTimer) {
    const auto index = static_cast<std::size_t>(yams::features::to_underlying(stage));
    PressureLimitedPollerConfig<Job> cfg{};
    cfg.stageName = std::move(stageName);
    cfg.stopFlag = &stop_;
    cfg.startedFlag = &stageStarted_[index];
    cfg.pauseFlag = &stagePaused_[index];
    cfg.wasActiveFlag = &wasActive_;
    cfg.inFlightCounter = &stageInFlight_[index];
    cfg.getLimiterFn = std::move(getLimiter);
    cfg.maxConcurrentFn = std::move(maxConcurrent);
    cfg.tryAcquireFn = [this](GradientLimiter* limiter, const std::string& id,
                              const std::string& stageName) {
        return tryAcquireLimiterSlot(limiter, id, stageName);
    };
    cfg.completeJobFn = [this](const std::string& id, bool ok) { completeJob(id, ok); };
    cfg.checkDrainFn = [this]() { checkDrainAndSignal(); };
    // The frame's exit guard may run after this object is destroyed: notify through the shared
    // lifecycle state and keep it alive from the frame.
    cfg.notifyLifecycleFn = [lifecycle = lifecycle_]() { lifecycle->notify(); };
    cfg.lifecycleKeepAlive = lifecycle_;
    cfg.callbackInFlightCounter = &callbacksInFlight_;
    cfg.executor = std::move(executor);
    cfg.getHashFn = std::move(getHash);
    cfg.wakeTimer = std::move(wakeTimer);
    cfg.wakeTimerMutex = &wakeTimerMutex_;
    return cfg;
}

boost::asio::awaitable<void> PostIngestQueue::channelPoller() {
    spdlog::info("[PostIngestQueue] channelPoller coroutine STARTED");
    auto channel = postIngestChannel_;
    spdlog::info("[PostIngestQueue] channelPoller got channel (cached)");

    auto rpcChannel = postIngestRpcChannel_;
    if (rpcChannel) {
        spdlog::info("[PostIngestQueue] channelPoller got RPC channel (cached)");
    }

    auto extractionWakeTimer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    setWakeTimer(Stage::Extraction, extractionWakeTimer);

    auto cfg = makePollerConfig<InternalEventBus::PostIngestTask>(
        Stage::Extraction, "extraction", [this]() { return extractionLimiter(); },
        &maxExtractionConcurrent, coordinator_->getExecutor(),
        [](const InternalEventBus::PostIngestTask& task) { return task.hash; },
        extractionWakeTimer);
    cfg.batchMode = true;
    cfg.batchLimiterPerTask = false;
    cfg.admissionPausedFn = [this]() { return isKgChannelBackpressured(); };
    cfg.batchSizeFn = [this]() -> std::size_t {
        const std::size_t base = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveExtractionBatchSize(base);
    };
    cfg.highPriorityChannel = std::move(rpcChannel);
    cfg.highPriorityMaxPerBatchFn = [this]() -> std::size_t {
        const std::size_t baseBatchSz =
            std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        const std::size_t batchSz = adaptiveExtractionBatchSize(baseBatchSz);

        const std::size_t tunedHp =
            std::max<std::size_t>(1u, TuneAdvisor::postIngestRpcMaxPerBatch());

        std::size_t kgDepth = 0;
        std::size_t kgCap = 0;
        const double kgFill = kgChannelFillRatio(&kgDepth, &kgCap);
        const bool pressure = (kgFill > 0.70);

        // Under KG pressure, skew batches toward RPC tasks to keep interactive calls snappy.
        // Normal mode preserves TuneAdvisor steering.
        const std::size_t pressureHp = std::max<std::size_t>(1u, (batchSz * 3u) / 4u);
        const std::size_t hp = pressure ? std::max(tunedHp, pressureHp) : tunedHp;
        return std::min(hp, batchSz);
    };
    cfg.batchProcessFn = [this](std::vector<InternalEventBus::PostIngestTask>&& tasks) {
        processBatch(std::move(tasks));
    };
    cfg.batchCoalesceWindowFn = [this]() {
        return std::chrono::milliseconds(batchCoalesceMs_.load(std::memory_order_relaxed));
    };
    // Disable CPU throttling for the extraction poller. Extraction concurrency is
    // already bounded by the poller's batch fan-out and maxExtractionConcurrent(). The
    // CPU throttle adds 2-25ms delays after every productive batch, compounding
    // across hundreds of documents and significantly reducing throughput.
    cfg.enableCpuThrottling = false;
    co_await pressureLimitedPoll(std::move(channel), std::move(cfg));
}

void PostIngestQueue::enqueue(Task t) {
    auto channel = postIngestChannel_;

    InternalEventBus::PostIngestTask task;
    task.hash = std::move(t.hash);
    task.mime = std::move(t.mime);
    task.documentId = t.documentId;
    task.filePath = std::move(t.filePath);
    task.noEmbeddings = t.noEmbeddings;

    constexpr auto kEnqueueTimeout = std::chrono::milliseconds(250);
    uint32_t waits = 0;
    while (!stop_.load(std::memory_order_acquire)) {
        if (channel->push_wait(task, kEnqueueTimeout)) {
            TuningManager::notifyWakeup();
            signalWakeTimer(Stage::Extraction);
            return;
        }
        ++waits;
        if ((waits % 20u) == 1u) {
            spdlog::debug("[PostIngestQueue] enqueue waiting on full channel (hash={}, waits={})",
                          task.hash, waits);
        }
    }
}

void PostIngestQueue::enqueueBatch(std::vector<Task> tasks) {
    enqueueBatchToChannel(std::move(tasks), postIngestChannel_, "enqueueBatch");
}

void PostIngestQueue::enqueueRpcBatch(std::vector<Task> tasks) {
    auto channel = postIngestRpcChannel_ ? postIngestRpcChannel_ : postIngestChannel_;
    enqueueBatchToChannel(std::move(tasks), channel, "enqueueRpcBatch");
}

void PostIngestQueue::enqueueBatchToChannel(
    std::vector<Task> tasks,
    const std::shared_ptr<SpscQueue<InternalEventBus::PostIngestTask>>& channel,
    const char* operation) {
    if (tasks.empty()) {
        return;
    }
    YAMS_ASSERT(channel, "PostIngestQueue batch enqueue requires an initialized channel");

    std::vector<InternalEventBus::PostIngestTask> busTasks;
    busTasks.reserve(tasks.size());
    for (auto& t : tasks) {
        InternalEventBus::PostIngestTask task;
        task.hash = std::move(t.hash);
        task.mime = std::move(t.mime);
        task.documentId = t.documentId;
        task.filePath = std::move(t.filePath);
        task.noEmbeddings = t.noEmbeddings;
        busTasks.push_back(std::move(task));
    }

    constexpr auto kEnqueueTimeout = std::chrono::milliseconds(250);
    std::size_t next = 0;
    uint32_t waits = 0;
    bool queuedAny = false;
    while (!stop_.load(std::memory_order_acquire) && next < busTasks.size()) {
        const std::size_t pushed = channel->try_push_many(busTasks, next);
        next += pushed;
        queuedAny = queuedAny || (pushed > 0);
        if (next >= busTasks.size()) {
            break;
        }
        if (channel->push_wait(busTasks[next], kEnqueueTimeout)) {
            queuedAny = true;
            ++next;
            continue;
        }
        ++waits;
        if ((waits % 20u) == 1u) {
            spdlog::debug("[PostIngestQueue] {} waiting on full channel (remaining={}, waits={})",
                          operation, busTasks.size() - next, waits);
        }
    }
    if (queuedAny) {
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::Extraction);
    }
}

bool PostIngestQueue::tryEnqueue(const Task& t) {
    // KG backpressure: if downstream KG pipeline is saturated, reject upstream work.
    // This prevents unbounded buffering and downstream channel drops.
    if (isKgChannelBackpressured()) {
        const auto n = backpressureRejects_.fetch_add(1, std::memory_order_relaxed) + 1;
        if ((n % 256u) == 1u) {
            const auto st = getBackpressureStatus();
            spdlog::warn(
                "[PostIngestQueue] Backpressure active; rejecting enqueue (kg={}/{} {:.1f}%, "
                "threshold={:.2f}, rejects={})",
                st.kgDepth, st.kgCapacity, st.kgFillRatio * 100.0, st.threshold, n);
        }
        return false;
    }

    auto channel = postIngestChannel_;

    InternalEventBus::PostIngestTask task;
    task.hash = t.hash;
    task.mime = t.mime;
    task.documentId = t.documentId;
    task.filePath = t.filePath;
    task.noEmbeddings = t.noEmbeddings;

    const bool pushed = channel->try_push(task);
    if (pushed) {
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::Extraction);
    }
    return pushed;
}

bool PostIngestQueue::tryEnqueue(Task&& t) {
    if (isKgChannelBackpressured()) {
        const auto n = backpressureRejects_.fetch_add(1, std::memory_order_relaxed) + 1;
        if ((n % 256u) == 1u) {
            const auto st = getBackpressureStatus();
            spdlog::warn(
                "[PostIngestQueue] Backpressure active; rejecting enqueue (kg={}/{} {:.1f}%, "
                "threshold={:.2f}, rejects={})",
                st.kgDepth, st.kgCapacity, st.kgFillRatio * 100.0, st.threshold, n);
        }
        return false;
    }

    auto channel = postIngestChannel_;

    InternalEventBus::PostIngestTask task;
    task.hash = std::move(t.hash);
    task.mime = std::move(t.mime);
    task.documentId = t.documentId;
    task.filePath = std::move(t.filePath);
    task.noEmbeddings = t.noEmbeddings;

    const bool pushed = channel->try_push(std::move(task));
    if (pushed) {
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::Extraction);
    }
    return pushed;
}

std::size_t PostIngestQueue::size() const {
    const std::size_t normalDepth = postIngestChannel_ ? postIngestChannel_->size_approx() : 0;
    const std::size_t rpcDepth = postIngestRpcChannel_ ? postIngestRpcChannel_->size_approx() : 0;
    return normalDepth + rpcDepth;
}

PostIngestQueue::MetricsSnapshot PostIngestQueue::metricsSnapshot() const {
    MetricsSnapshot snapshot;
    {
        std::lock_guard<std::mutex> lock(metricsMutex_);
        snapshot.timings = timings_;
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
    {
        std::lock_guard<std::mutex> lock(metricsMutex_);
        timings_.clear();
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

void PostIngestQueue::recordTiming(const std::string& name,
                                   std::chrono::steady_clock::time_point start) {
    const auto end = std::chrono::steady_clock::now();
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
    const auto elapsedUs = static_cast<std::uint64_t>(std::max<long long>(0, us));
    const auto startMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(start.time_since_epoch()).count();
    const auto endMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(end.time_since_epoch()).count();
    std::lock_guard<std::mutex> lock(metricsMutex_);
    auto& timing = timings_[name];
    if (timing.calls == 0 || startMs < timing.firstStartMs) {
        timing.firstStartMs = startMs;
    }
    timing.lastEndMs = std::max<std::int64_t>(timing.lastEndMs, endMs);
    timing.calls += 1;
    timing.totalUs += elapsedUs;
    timing.maxUs = std::max<std::uint64_t>(timing.maxUs, elapsedUs);
    timing.totalMs = timing.totalUs / 1000u;
    timing.maxMs = timing.maxUs / 1000u;
}

void PostIngestQueue::recordTimingAggregate(const std::string& name, std::uint64_t calls,
                                            std::uint64_t totalUs, std::uint64_t maxUs) {
    if (calls == 0) {
        return;
    }
    const auto stampMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now().time_since_epoch())
                             .count();
    std::lock_guard<std::mutex> lock(metricsMutex_);
    auto& timing = timings_[name];
    if (timing.calls == 0) {
        timing.firstStartMs = stampMs;
    }
    timing.lastEndMs = std::max<std::int64_t>(timing.lastEndMs, stampMs);
    timing.calls += calls;
    timing.totalUs += totalUs;
    timing.maxUs = std::max<std::uint64_t>(timing.maxUs, maxUs);
    timing.totalMs = timing.totalUs / 1000u;
    timing.maxMs = timing.maxUs / 1000u;
}

void PostIngestQueue::DispatchTimingAccumulator::add(std::chrono::steady_clock::duration elapsed) {
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
    const auto bounded = static_cast<std::uint64_t>(std::max<long long>(0, us));
    ++calls;
    totalUs += bounded;
    maxUs = std::max(maxUs, bounded);
}

void PostIngestQueue::recordDispatchTimingSet(const DispatchTimingSet& timings) {
    auto flush = [this](std::string_view phase, const DispatchTimingAccumulator& timing) {
        if (timing.calls == 0) {
            return;
        }
        recordTimingAggregate(std::string(phase), timing.calls, timing.totalUs, timing.maxUs);
    };

    flush("dispatch_setup_config", timings.setupConfig);
    flush("dispatch_setup_chunker", timings.setupChunker);
    flush("dispatch_post_consumed", timings.postConsumed);
    flush("dispatch_embed_prepare", timings.embedPrepare);
    flush("dispatch_embed_enqueue", timings.embedEnqueue);
    flush("dispatch_content_load", timings.contentLoad);
    flush("dispatch_kg_enqueue", timings.kgDispatch);
    flush("dispatch_entity_enqueue", timings.entityDispatch);
    flush("dispatch_title_enqueue", timings.titleDispatch);
}

std::shared_ptr<std::vector<std::byte>> PostIngestQueue::getOrLoadDispatchContent(
    const std::string& hash,
    std::unordered_map<std::string, std::shared_ptr<std::vector<std::byte>>>& contentByHash) {
    if (!store_) {
        return nullptr;
    }
    auto it = contentByHash.find(hash);
    if (it != contentByHash.end()) {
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

void PostIngestQueue::dispatchNonEmbeddingStages(
    const PreparedMetadataEntry& prepared, const PreparedDispatchPlan& plan,
    std::shared_ptr<std::vector<std::byte>> contentBytes, DispatchTimingSet& timings) {
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion;
    if (!prepared.knowledgeGraphToken.empty() && (plan.dispatchKg || plan.dispatchTitle)) {
        knowledgeGraphCompletion =
            std::make_shared<KnowledgeGraphCompletion>(plan.dispatchKg, plan.dispatchTitle);
    }

    if (plan.dispatchKg) {
        const auto dispatchStart = std::chrono::steady_clock::now();
        dispatchToKgChannel(prepared.hash, prepared.documentId, prepared.filePath,
                            std::vector<std::string>(prepared.tags), contentBytes,
                            prepared.knowledgeGraphToken, knowledgeGraphCompletion);
        timings.kgDispatch.add(std::chrono::steady_clock::now() - dispatchStart);
    }
    if (plan.dispatchEntity) {
        const auto dispatchStart = std::chrono::steady_clock::now();
        dispatchToEntityChannel(prepared.hash, prepared.documentId, prepared.filePath,
                                prepared.extension, contentBytes);
        timings.entityDispatch.add(std::chrono::steady_clock::now() - dispatchStart);
    }
    if (plan.dispatchTitle) {
        const auto dispatchStart = std::chrono::steady_clock::now();
        dispatchToTitleChannel(prepared.hash, prepared.documentId, prepared.titleTextSnippet,
                               prepared.title, prepared.filePath, prepared.language,
                               prepared.mimeType, prepared.preserveTitle,
                               prepared.knowledgeGraphToken, knowledgeGraphCompletion);
        timings.titleDispatch.add(std::chrono::steady_clock::now() - dispatchStart);
    }
}

std::size_t PostIngestQueue::kgQueueDepth() const {
    const std::size_t channelDepth = kgChannel_ ? kgChannel_->size_approx() : 0;
    std::lock_guard<std::mutex> lock(pendingKgMutex_);
    return channelDepth + pendingKgJobs_.size();
}

std::size_t PostIngestQueue::symbolQueueDepth() const {
    return 0; // Symbol stage retired in v0.20; kept for status/tuning metric stability.
}

std::size_t PostIngestQueue::entityQueueDepth() const {
    return entityChannel_ ? entityChannel_->size_approx() : 0;
}

std::size_t PostIngestQueue::titleQueueDepth() const {
    return titleChannel_ ? titleChannel_->size_approx() : 0;
}

namespace {

inline bool extensionSupportsEntityProviders(
    const std::vector<std::shared_ptr<yams::daemon::ExternalEntityProviderAdapter>>& providers,
    const std::string& extension) {
    for (const auto& provider : providers) {
        if (provider && provider->supports(extension)) {
            return true;
        }
    }
    return false;
}

void enqueueWithBackpressure(yams::daemon::WriteCoordinator& coordinator,
                             std::unique_ptr<yams::daemon::WriteBatch> batch, std::string_view what,
                             const std::atomic_bool& stopRequested) {
    constexpr int kMaxRetryRounds = 40;
    constexpr auto kRetryDelay = std::chrono::milliseconds(50);
    for (int round = 0; round < kMaxRetryRounds; ++round) {
        if (coordinator.tryEnqueue(batch)) {
            return;
        }
        if (stopRequested.load(std::memory_order_acquire) || coordinator.isShuttingDown()) {
            spdlog::debug("[PostIngestQueue] Dropping {} write batch during shutdown", what);
            return;
        }
        std::this_thread::sleep_for(kRetryDelay);
    }
    if (stopRequested.load(std::memory_order_acquire) || coordinator.isShuttingDown()) {
        spdlog::debug("[PostIngestQueue] Dropping {} write batch during shutdown", what);
        return;
    }
    spdlog::warn("[PostIngestQueue] WriteCoordinator queue full after {}ms backoff; forcing "
                 "enqueue of {}",
                 kMaxRetryRounds * kRetryDelay.count(), what);
    coordinator.enqueue(std::move(batch));
}

} // namespace

std::variant<PostIngestQueue::PreparedMetadataEntry, PostIngestQueue::ExtractionFailure>
PostIngestQueue::prepareMetadataEntry(
    const std::string& hash, const std::string& mime, const metadata::DocumentInfo& info,
    const std::vector<std::string>& tags,
    const std::vector<std::shared_ptr<ExternalEntityProviderAdapter>>& entityProviders) {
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
    prepared.shouldDispatchKg = (info.id >= 0);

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
        store_, hash, prepared.mimeType, prepared.extension, extractors_);
    if (extracted && !extracted->text.empty()) {
        prepared.extractedText = std::move(extracted->text);
        if (wantContentBytes) {
            prepared.contentBytes = std::move(extracted->bytes);
        }
    } else {
        // Fallback: text-only extraction without metadata
        auto txt =
            extractDocumentText(store_, hash, prepared.mimeType, prepared.extension, extractors_);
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
            prepared.fallbackEntities.push_back("author:" + authorIt->second);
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
    recordTimingAggregate("kg_queue_wait", jobs.size(), queueWaitTotalUs, queueWaitMaxUs);

    const auto consumeStart = std::chrono::steady_clock::now();
    // Count all jobs as consumed for metrics
    for (const auto& job : jobs) {
        (void)job;
        InternalEventBus::instance().incKgConsumed();
    }
    recordTiming("kg_mark_consumed", consumeStart);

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
    recordTiming("kg_build_contexts", buildContextsStart);

    // Submit batch to GraphComponent for parallel processing
    const auto graphCallStart = std::chrono::steady_clock::now();
    auto result = graphComponent_->onDocumentsIngestedBatch(contexts);
    recordTiming("kg_graph_component", graphCallStart);

    auto duration = std::chrono::steady_clock::now() - startTime;
    recordTiming("kg_process_batch", batchStart);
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

void PostIngestQueue::dispatchToKgChannel(
    const std::string& hash, int64_t docId, const std::string& filePath,
    std::vector<std::string> tags, std::shared_ptr<std::vector<std::byte>> contentBytes,
    const std::string& knowledgeGraphToken,
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion) {
    // A disabled KG stage is outside the pipeline contract. A temporarily paused or
    // dynamically capped stage remains inside the contract: buffer its work and let channel
    // backpressure bound upstream admission instead of silently dropping enrichment.
    if (!graphComponent_ || !knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
        return;
    }

    auto channel = kgChannel_;

    InternalEventBus::KgJob job;
    job.hash = hash;
    job.documentId = docId;
    job.filePath = filePath;
    job.tags = std::move(tags);
    job.contentBytes = std::move(contentBytes);
    job.enqueuedAt = std::chrono::steady_clock::now();
    job.knowledgeGraphToken = knowledgeGraphToken;
    job.knowledgeGraphCompletion = std::move(knowledgeGraphCompletion);

    enqueueKgJob(std::move(job));
}

void PostIngestQueue::enqueueKgJob(InternalEventBus::KgJob job) {
    // Content is durable before dispatch. GraphComponent reloads it by hash when absent;
    // neither the regular channel nor overflow should pin a potentially huge raw buffer.
    job.contentBytes.reset();
    bool queued = false;
    {
        // This lock also defines the disable boundary: once setKnowledgeGraphEnabled(false)
        // returns, no producer can enqueue or account another KG job from an earlier admission.
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        if (stop_.load(std::memory_order_acquire)) {
            InternalEventBus::instance().incKgDropped();
            return;
        }
        if (!knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
            return;
        }
        if (kgChannel_ && kgChannel_->try_push(job)) {
            InternalEventBus::instance().incKgQueued();
            queued = true;
        } else {
            // Keep full-channel backpressure off WorkCoordinator threads. One coroutine drains the
            // pending FIFO as the KG poller creates capacity; producers only append and return.
            // Bound descriptor count as well as avoiding retained raw content. Variable-length
            // paths/tags still contribute memory; this is not a total byte/RSS limit.
            const std::size_t pendingCap = TuneAdvisor::postIngestPendingKgMax();
            if (pendingKgJobs_.size() >= pendingCap) {
                InternalEventBus::instance().incKgDropped();
                const auto dropped = pendingKgDropped_.fetch_add(1, std::memory_order_relaxed) + 1;
                if (dropped == 1 || (dropped % 1000) == 0) {
                    spdlog::warn("[PostIngestQueue] pending KG overflow full ({}), dropping job "
                                 "for {} (dropped={})",
                                 pendingCap, job.hash.substr(0, 12), dropped);
                }
                return;
            }
            pendingKgJobs_.push_back(std::move(job));
        }
    }

    if (queued) {
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::KnowledgeGraph);
    } else {
        schedulePendingKgDrain();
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

                bool hasPending = false;
                {
                    std::lock_guard<std::mutex> lock(pendingKgMutex_);
                    hasPending = !pendingKgJobs_.empty();
                }
                if (hasPending && !stop_.load(std::memory_order_acquire) &&
                    knowledgeGraphEnabled_.load(std::memory_order_acquire)) {
                    schedulePendingKgDrain();
                }
                // Publish callback completion while holding the lifecycle mutex. A destructor
                // waiter cannot observe zero and destroy this object until the callback's final
                // access to the mutex has completed.
                {
                    std::lock_guard<std::mutex> lock(lifecycleMutex_);
                    callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
                    lifecycleCv_.notify_all();
                }
            });
    } catch (const std::exception& ex) {
        pendingKgDrainScheduled_.store(false, std::memory_order_release);
        cancelPendingKgJobs(knowledgeGraphEnabled_.load(std::memory_order_acquire),
                            "KG drain scheduling failure");
        callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
        notifyLifecycle();
        spdlog::error("[PostIngestQueue] failed to schedule pending KG drain: {}", ex.what());
    } catch (...) {
        pendingKgDrainScheduled_.store(false, std::memory_order_release);
        cancelPendingKgJobs(knowledgeGraphEnabled_.load(std::memory_order_acquire),
                            "KG drain scheduling failure");
        callbacksInFlight_.fetch_sub(1, std::memory_order_acq_rel);
        notifyLifecycle();
    }
}

std::size_t PostIngestQueue::cancelPendingKgJobs(bool countAsDrop, const char* reason) noexcept {
    std::size_t cancelled = 0;
    {
        std::lock_guard<std::mutex> lock(pendingKgMutex_);
        cancelled = pendingKgJobs_.size();
        pendingKgJobs_.clear();
    }
    if (countAsDrop) {
        for (std::size_t i = 0; i < cancelled; ++i) {
            InternalEventBus::instance().incKgDropped();
        }
    }
    if (cancelled > 0) {
        spdlog::warn("[PostIngestQueue] cancelled {} pending KG jobs (reason={}, counted_drop={})",
                     cancelled, reason, countAsDrop);
    }
    return cancelled;
}

boost::asio::awaitable<void> PostIngestQueue::drainPendingKgJobs() {
    boost::asio::steady_timer retryTimer(co_await boost::asio::this_coro::executor);
    constexpr auto kRetryDelay = std::chrono::milliseconds(2);

    for (;;) {
        bool queued = false;
        std::size_t cancelled = 0;
        bool cancellationRequested = false;
        bool cancelledByStop = false;
        {
            std::lock_guard<std::mutex> lock(pendingKgMutex_);
            cancelledByStop = stop_.load(std::memory_order_acquire);
            const bool disabled = !knowledgeGraphEnabled_.load(std::memory_order_acquire);
            cancellationRequested = cancelledByStop || disabled;
            if (cancellationRequested) {
                cancelled = pendingKgJobs_.size();
                pendingKgJobs_.clear();
            } else if (pendingKgJobs_.empty()) {
                co_return;
            } else if (kgChannel_ && kgChannel_->try_push(pendingKgJobs_.front())) {
                pendingKgJobs_.pop_front();
                InternalEventBus::instance().incKgQueued();
                queued = true;
            }
        }

        if (cancellationRequested) {
            if (cancelled > 0) {
                if (cancelledByStop) {
                    for (std::size_t i = 0; i < cancelled; ++i) {
                        InternalEventBus::instance().incKgDropped();
                    }
                    spdlog::warn("[PostIngestQueue] cancelled {} pending KG jobs during shutdown",
                                 cancelled);
                } else {
                    spdlog::info(
                        "[PostIngestQueue] cancelled {} pending KG jobs after KG disablement",
                        cancelled);
                }
            }
            co_return;
        }

        if (queued) {
            TuningManager::notifyWakeup();
            signalWakeTimer(Stage::KnowledgeGraph);
            continue;
        }

        retryTimer.expires_after(kRetryDelay);
        boost::system::error_code error;
        co_await retryTimer.async_wait(
            boost::asio::redirect_error(boost::asio::use_awaitable, error));
        if (error && error != boost::asio::error::operation_aborted) {
            spdlog::warn("[PostIngestQueue] pending KG retry wait failed: {}", error.message());
        }
    }
}

boost::asio::awaitable<void> PostIngestQueue::kgPoller() {
    auto channel = kgChannel_;
    auto kgWakeTimer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    setWakeTimer(Stage::KnowledgeGraph, kgWakeTimer);

    auto cfg = makePollerConfig<InternalEventBus::KgJob>(
        Stage::KnowledgeGraph, "KG", [this]() { return kgLimiter(); }, &maxKgConcurrent,
        coordinator_->getExecutor(), [](const InternalEventBus::KgJob& job) { return job.hash; },
        kgWakeTimer);

    cfg.batchMode = true;
    cfg.batchLimiterPerTask = false;
    cfg.batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveStageBatchSize(kgQueueDepth(), tuned, 32u);
    };
    cfg.batchCoalesceWindowFn = [this]() {
        return std::chrono::milliseconds(batchCoalesceMs_.load(std::memory_order_relaxed));
    };
    cfg.batchProcessFn = [this](std::vector<InternalEventBus::KgJob>&& jobs) {
        processKnowledgeGraphBatch(std::move(jobs));
    };

    co_await pressureLimitedPoll(std::move(channel), std::move(cfg));
}

void PostIngestQueue::dispatchToEntityChannel(
    const std::string& hash, int64_t docId, const std::string& filePath,
    const std::string& extension, std::shared_ptr<std::vector<std::byte>> contentBytes) {
    auto channel = entityChannel_;

    InternalEventBus::EntityExtractionJob job;
    job.hash = hash;
    job.documentId = docId;
    job.filePath = filePath;
    job.extension = extension;
    job.contentBytes = std::move(contentBytes);

    if (!channel->try_push(std::move(job))) {
        static yams::common::LogRateLimiter entityDropLog{std::chrono::seconds(60)};
        if (auto held = entityDropLog.admit()) {
            spdlog::warn("[PostIngestQueue] Entity channel full, dropping job for {}{}", hash,
                         yams::common::LogRateLimiter::suppressedSuffix(*held));
        }
        InternalEventBus::instance().incEntityDropped();
    } else {
        InternalEventBus::instance().incEntityQueued();
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::Entity);

        // Throttled dispatch logging: per-document is too spammy for 5k+ docs.
        const auto nth = entityDispatched_.fetch_add(1, std::memory_order_relaxed) + 1;
        if ((nth % 1000) == 0 || nth == 1) {
            spdlog::info("[PIQ-entity] dispatched n={} ext={} file={} hash={}", nth, extension,
                         filePath, hash.substr(0, 12));
        }
    }
}

boost::asio::awaitable<void> PostIngestQueue::entityPoller() {
    auto channel = entityChannel_;
    auto entityWakeTimer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    setWakeTimer(Stage::Entity, entityWakeTimer);

    auto cfg = makePollerConfig<InternalEventBus::EntityExtractionJob>(
        Stage::Entity, "entity", [this]() { return entityLimiter(); }, &maxEntityConcurrent,
        entityCoordinator_ ? entityCoordinator_->getExecutor() : coordinator_->getExecutor(),
        [](const InternalEventBus::EntityExtractionJob& job) { return job.hash; }, entityWakeTimer);
    cfg.batchMode = true;
    cfg.batchLimiterPerTask = false;
    cfg.batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveStageBatchSize(entityQueueDepth(), tuned, 16u);
    };
    cfg.batchCoalesceWindowFn = [this]() {
        return std::chrono::milliseconds(batchCoalesceMs_.load(std::memory_order_relaxed));
    };
    cfg.batchProcessFn = [this](std::vector<InternalEventBus::EntityExtractionJob>&& jobs) {
        processEntityExtractionBatch(std::move(jobs));
    };

    co_await pressureLimitedPoll(std::move(channel), std::move(cfg));
}

void PostIngestQueue::processEntityExtractionBatch(
    std::vector<InternalEventBus::EntityExtractionJob>&& jobs) {
    if (jobs.empty()) {
        return;
    }

    // Process all entity jobs. Fast-text entities are accumulated into the
    // shared batch by the stage function and written directly to the KG via
    // the metadata repository (bypassing the WriteCoordinator, whose writer
    // loop cap of 8 batches/iteration cannot keep up with 5K+ small writes).
    for (auto& job : jobs) {
        processEntityExtractionStage(job.hash, job.documentId, job.filePath, job.extension,
                                     job.contentBytes.get());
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
            std::lock_guard<std::mutex> lock(entityMutex_);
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
                        entityTypeCounts[canonicalizeNlEntityType(*node.type,
                                                                  node.label.value_or(""))] += 1;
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
                    enqueueWithBackpressure(*writeCoordinator_, std::move(wb),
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

void PostIngestQueue::dispatchToTitleChannel(
    const std::string& hash, int64_t docId, const std::string& textSnippet,
    const std::string& fallbackTitle, const std::string& filePath, const std::string& language,
    const std::string& mimeType, bool preserveTitle, const std::string& knowledgeGraphToken,
    std::shared_ptr<KnowledgeGraphCompletion> knowledgeGraphCompletion) {
    auto channel = titleChannel_;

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
    job.knowledgeGraphCompletion = std::move(knowledgeGraphCompletion);

    // Bounded retry absorbs the titlePoller warmup window (cap=0 until next
    // TuningManager tick) without changing steady-state drop behavior.
    auto jobCopy = job;
    bool pushed = channel->try_push(std::move(job));
    if (!pushed) {
        TuningManager::notifyWakeup();
        constexpr int kMaxRetries = 8;
        constexpr std::chrono::milliseconds kBackoff{4};
        for (int attempt = 0; attempt < kMaxRetries && !pushed; ++attempt) {
            std::this_thread::sleep_for(kBackoff);
            auto retryJob = jobCopy;
            pushed = channel->try_push(std::move(retryJob));
        }
    }
    if (!pushed) {
        spdlog::debug(
            "[PostIngestQueue] Title channel full after retry, dropping async title for {}",
            hash.substr(0, 12));
        InternalEventBus::instance().incTitleDropped();
        if (jobCopy.knowledgeGraphCompletion && !jobCopy.knowledgeGraphToken.empty() &&
            writeCoordinator_) {
            auto batch = std::make_unique<WriteBatch>();
            batch->source = "PostIngestQueue::titleDispatch/dropAcknowledgement";
            batch->ops.emplace_back(AcknowledgeKnowledgeGraphOp{
                jobCopy.documentId, jobCopy.knowledgeGraphToken, jobCopy.knowledgeGraphCompletion});
            enqueueWithBackpressure(*writeCoordinator_, std::move(batch),
                                    "title+NL drop acknowledgement", stop_);
        }
    } else {
        spdlog::debug("[PostIngestQueue] Dispatched title+NL extraction job for {}",
                      hash.substr(0, 12));
        InternalEventBus::instance().incTitleQueued();
        TuningManager::notifyWakeup();
        signalWakeTimer(Stage::Title);
    }
}

boost::asio::awaitable<void> PostIngestQueue::titlePoller() {
    auto channel = titleChannel_;
    auto titleWakeTimer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    setWakeTimer(Stage::Title, titleWakeTimer);

    auto cfg = makePollerConfig<InternalEventBus::TitleExtractionJob>(
        Stage::Title, "title", [this]() { return titleLimiter(); }, &maxTitleConcurrent,
        coordinator_->getExecutor(),
        [](const InternalEventBus::TitleExtractionJob& job) { return job.hash; }, titleWakeTimer);
    cfg.isCapableFn = [this]() -> bool { return hasTitleExtractor(); };
    cfg.batchMode = true;
    cfg.batchLimiterPerTask = false;
    cfg.batchSizeFn = [this]() -> std::size_t {
        const std::size_t tuned = std::max<std::size_t>(1u, TuneAdvisor::postIngestBatchSize());
        return adaptiveStageBatchSize(titleQueueDepth(), tuned, 32u);
    };
    cfg.batchCoalesceWindowFn = [this]() {
        return std::chrono::milliseconds(batchCoalesceMs_.load(std::memory_order_relaxed));
    };
    cfg.batchProcessFn = [this](std::vector<InternalEventBus::TitleExtractionJob>&& jobs) {
        processTitleExtractionBatch(std::move(jobs));
    };

    co_await pressureLimitedPoll(std::move(channel), std::move(cfg));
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
            enqueueWithBackpressure(*writeCoordinator_, std::move(pendingNlKgBatch),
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
        enqueueWithBackpressure(*writeCoordinator_, std::move(wb), "title extraction batch update",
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
        ~StageTimingGuard() { self->recordTiming("title_process", start); }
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
        enqueueWithBackpressure(*writeCoordinator_, std::move(batch),
                                "title+NL no-op acknowledgement", stop_);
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
                ~InferenceTimingGuard() { self->recordTiming("title_gliner_infer", start); }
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

                std::string key = canonicalizeNlEntityType(qc.type, qc.text);
                key.push_back(':');
                key.append(normalizeEntityTextForKey(qc.text));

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
                            enqueueWithBackpressure(*writeCoordinator_, std::move(wb),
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

            // Diagnostic: publish graph-construction statistics from the pure builder.
            const auto nth = gs_processed_.fetch_add(1, std::memory_order_relaxed) + 1;
            gs_totalEntities_ += deltas.entities;
            gs_highValueEntities_ += deltas.highValueEntities;
            gs_totalEdges_ += deltas.coMentionEdges;
            gs_totalPrimaryTopicEdges_ += deltas.primaryTopicEdges;
            if ((nth % 100) == 0 || nth == 1) {
                spdlog::info(
                    "[PIQ-graph] doc={}/{} entities={} high_value={} edges={} primary_topic={} "
                    "(cumulative: docs={} entities={} hv={} edges={} primary={})",
                    hash.substr(0, 12), nth, deltas.entities, deltas.highValueEntities,
                    deltas.coMentionEdges, deltas.primaryTopicEdges, gs_processed_.load(),
                    gs_totalEntities_.load(), gs_highValueEntities_.load(), gs_totalEdges_.load(),
                    gs_totalPrimaryTopicEdges_.load());
            }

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
                    enqueueWithBackpressure(*writeCoordinator_, std::move(writeBatch),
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

// =========================================================================
// Gradient-Based Adaptive Concurrency Limiter Integration
// =========================================================================

void PostIngestQueue::initializeChannels() {
    auto& bus = InternalEventBus::instance();
    postIngestChannel_ = bus.get_or_create_channel<InternalEventBus::PostIngestTask>(
        "post_ingest", resolveChannelCapacity());
    const std::size_t rpcCap = static_cast<std::size_t>(TuneAdvisor::postIngestRpcQueueMax());
    if (rpcCap > 0) {
        postIngestRpcChannel_ =
            bus.get_or_create_channel<InternalEventBus::PostIngestTask>("post_ingest_rpc", rpcCap);
    }
    kgChannel_ = bus.get_or_create_channel<InternalEventBus::KgJob>(
        "kg_jobs", boundedStageChannelCapacity(16384));
    entityChannel_ = bus.get_or_create_channel<InternalEventBus::EntityExtractionJob>(
        "entity_extraction", boundedStageChannelCapacity(4096));
    titleChannel_ = bus.get_or_create_channel<InternalEventBus::TitleExtractionJob>(
        "title_extraction", boundedStageChannelCapacity(4096));
    embedChannel_ = bus.get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", TuneAdvisor::embedJobChannelCapacity());
    spdlog::info("[PostIngestQueue] Cached {} EventBus channel pointers", 7);
}

void PostIngestQueue::initializeGradientLimiters() {
    if (!TuneAdvisor::enableGradientLimiters()) {
        spdlog::info("[PostIngestQueue] Gradient limiters disabled");
        return;
    }

    GradientLimiter::Config cfg;
    cfg.smoothingAlpha = TuneAdvisor::gradientSmoothingAlpha();
    cfg.longWindowAlpha = TuneAdvisor::gradientLongAlpha();
    cfg.warmupSamples = TuneAdvisor::gradientWarmupSamples();
    cfg.tolerance = TuneAdvisor::gradientTolerance();
    cfg.initialLimit = TuneAdvisor::gradientInitialLimit();
    cfg.minLimit = TuneAdvisor::gradientMinLimit();

    // Aggressive profile needs a higher floor to avoid losing too much concurrency on blips
    if (TuneAdvisor::tuningProfile() == TuneAdvisor::Profile::Aggressive) {
        cfg.minGradient = 0.8;
    } else {
        cfg.minGradient = 0.5;
    }

    // Per-stage maxLimit is the smaller of the global gradient max and the stage cap
    const double globalMax = TuneAdvisor::gradientMaxLimit();

    static constexpr const char* kLimiterNames[] = {"extraction", "kg",    "symbol",
                                                    "entity",     "title", "embed"};
    using ConcurrentFn = uint32_t (*)();
    static constexpr ConcurrentFn kConcurrentFns[] = {
        &TuneAdvisor::postKgConcurrent, &TuneAdvisor::postSymbolConcurrent,
        &TuneAdvisor::postEntityConcurrent, &TuneAdvisor::postTitleConcurrent,
        &TuneAdvisor::postEmbedConcurrent};

    std::array<std::unique_ptr<GradientLimiter>, kLimiterCount> newLimiters;

    for (std::size_t i = 0; i < kLimiterCount; ++i) {
        double stageMax = 0.0;
        if (i == 0) {
            // Keep extraction limiter aligned with the effective extraction worker cap.
            stageMax = static_cast<double>(maxExtractionConcurrent());
        } else {
            stageMax = static_cast<double>(kConcurrentFns[i - 1]());
        }

        // Some stage caps use 0 as "unset" (rather than "disabled"). A maxLimit of 0 would
        // invert the clamp bounds (minLimit > maxLimit) and crash in libstdc++ debug builds.
        if (stageMax <= 0.0) {
            stageMax = globalMax;
        }

        cfg.maxLimit = std::min(globalMax, stageMax);

        // Defensive: guarantee valid clamp bounds and a consistent initial limit.
        if (cfg.maxLimit < cfg.minLimit) {
            cfg.maxLimit = cfg.minLimit;
        }
        if (cfg.initialLimit > cfg.maxLimit) {
            cfg.initialLimit = cfg.maxLimit;
        }

        newLimiters[i] = std::make_unique<GradientLimiter>(kLimiterNames[i], cfg);
    }

    {
        std::lock_guard<std::mutex> lock(limiterMutex_);
        for (std::size_t i = 0; i < kLimiterCount; ++i) {
            limiters_[i] = std::move(newLimiters[i]);
            limiterPtrs_[i].store(limiters_[i].get(), std::memory_order_release);
        }
    }

    spdlog::info("[PostIngestQueue] Gradient limiters initialized");
}

GradientLimiter* PostIngestQueue::extractionLimiter() const {
    return limiterPtrs_[0].load(std::memory_order_acquire);
}

GradientLimiter* PostIngestQueue::kgLimiter() const {
    return limiterPtrs_[1].load(std::memory_order_acquire);
}

GradientLimiter* PostIngestQueue::symbolLimiter() const {
    return limiterPtrs_[2].load(std::memory_order_acquire);
}

GradientLimiter* PostIngestQueue::entityLimiter() const {
    return limiterPtrs_[3].load(std::memory_order_acquire);
}

GradientLimiter* PostIngestQueue::titleLimiter() const {
    return limiterPtrs_[4].load(std::memory_order_acquire);
}

GradientLimiter* PostIngestQueue::embedLimiter() const {
    return limiterPtrs_[5].load(std::memory_order_acquire);
}

bool PostIngestQueue::tryAcquireLimiterSlot(GradientLimiter* limiter, const std::string& jobId,
                                            const std::string& stage) {
    if (!limiter) {
        return true; // No limiter configured, allow
    }

    if (!limiter->tryAcquire()) {
        return false; // At limit
    }

    // Track the job
    auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(activeJobsMutex_);
        activeJobs_[jobId] = {now, now, limiter, stage};
    }

    return true;
}

void PostIngestQueue::completeJob(const std::string& jobId, bool success) {
    ActiveJob job;
    {
        std::lock_guard<std::mutex> lock(activeJobsMutex_);
        auto it = activeJobs_.find(jobId);
        if (it == activeJobs_.end()) {
            return; // Job not tracked
        }
        job = it->second;
        activeJobs_.erase(it);
    }

    auto now = std::chrono::steady_clock::now();
    auto latency = now - job.startTime;
    job.limiter->onJobComplete(latency, success);
}

// =========================================================================
// Parallel Processing & Caching (PBI-05a optimizations)
// =========================================================================

std::optional<metadata::DocumentInfo>
PostIngestQueue::getCachedDocumentInfo(const std::string& hash) {
    // Try cache first
    auto cached = metadataCache_.infoCache.get(hash);
    if (cached) {
        return cached;
    }

    // Cache miss - query DB
    if (!meta_) {
        return std::nullopt;
    }

    auto result = meta_->getDocumentByHash(hash);
    if (result && result.value().has_value()) {
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        auto info = *result.value();
        metadataCache_.infoCache.put(hash, info);
        return info;
    }

    return std::nullopt;
}

std::optional<std::vector<std::string>> PostIngestQueue::getCachedDocumentTags(int64_t docId) {
    // Try cache first
    auto cached = metadataCache_.tagsCache.get(docId);
    if (cached) {
        return cached;
    }

    // Cache miss - query DB
    if (!meta_) {
        return std::nullopt;
    }

    auto result = meta_->getDocumentTags(docId);
    if (result) {
        auto tags = result.value();
        metadataCache_.tagsCache.put(docId, tags);
        return tags;
    }

    return std::nullopt;
}

PostIngestQueue::StageConfigSnapshot PostIngestQueue::snapshotStageConfig() {
    StageConfigSnapshot snap;
    {
        std::lock_guard<std::mutex> lock(entityMutex_);
        snap.entityProviders = entityProviders_;
    }
    return snap;
}

void PostIngestQueue::commitBatchResults(std::vector<PreparedMetadataEntry>& successes,
                                         std::vector<ExtractionFailure>& failures) {
    const auto timingStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming("commit_batch_results", start); }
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
        recordTiming("commit_content_index", contentWriteStart);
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
                enqueueWithBackpressure(*writeCoordinator_, std::move(wb), "extraction failures",
                                        stop_);
            }
        } else {
            spdlog::warn("[PostIngestQueue] WriteCoordinator unavailable; cannot mark {} "
                         "extraction failures",
                         failures.size());
        }
    }
    if (!failures.empty()) {
        recordTiming("commit_failures", failureWriteStart);
    }

    const std::size_t completedDocs = successes.size() + failures.size();
    if (completedDocs > 0) {
        LexicalDeltaCommittedCallback cb;
        {
            std::lock_guard<std::mutex> lock(drainCallbackMutex_);
            cb = lexicalDeltaCommittedCallback_;
        }
        if (cb) {
            cb(completedDocs);
        }
    }
}

PostIngestQueue::PreparedDispatchPlan
PostIngestQueue::buildDispatchPlan(const PreparedMetadataEntry& prepared, bool embedStageActive,
                                   bool hasEmbedQueue) const {
    return PreparedDispatchPlan{
        .dispatchKg =
            prepared.shouldDispatchKg && knowledgeGraphEnabled_.load(std::memory_order_acquire),
        .dispatchEntity = prepared.shouldDispatchEntity,
        .dispatchTitle = prepared.shouldDispatchTitle,
        .dispatchEmbed = hasEmbedQueue && embedStageActive && prepared.shouldDispatchEmbed,
        .loadContentForNonEmbedding = !prepared.contentBytes && prepared.shouldDispatchEntity,
    };
}

void PostIngestQueue::dispatchSuccesses(const std::vector<PreparedMetadataEntry>& successes) {
    const auto timingStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming("dispatch_successes", start); }
    } timingGuard{this, timingStart};

    std::unordered_map<std::string, std::shared_ptr<std::vector<std::byte>>> contentByHash;
    DispatchTimingSet dispatchTimings;

    // Opportunistically enqueue embedding jobs for successfully extracted/indexed documents.
    // This is the primary path for generating vector embeddings during normal ingestion.
    auto embedQ = embedChannel_;
    std::vector<InternalEventBus::EmbedPreparedDoc> embedPreparedBatch;
    std::vector<std::string> embedHashBatch;
    std::size_t embedPreparedBatchPayloadBytes = 0;
    const std::size_t maxEmbedBatch =
        ResourceGovernor::instance().capEmbedJobDocuments(TuneAdvisor::resolvedEmbedJobDocCap());
    constexpr std::size_t kMaxPreparedEmbedPayloadBytes = 4ULL * 1024ULL * 1024ULL;
    const std::size_t maxPreparedEmbedBatchPayloadBytes = preparedEmbedBatchPayloadBytes();
    const auto dispatchPolicyStart = std::chrono::steady_clock::now();
    const auto dispatchPolicy = ConfigResolver::resolveEmbeddingDispatchPolicy();
    dispatchTimings.setupConfig.add(std::chrono::steady_clock::now() - dispatchPolicyStart);
    const auto& selectionCfg = dispatchPolicy.selection;
    embedPreparedBatch.reserve(std::min<std::size_t>(maxEmbedBatch, successes.size()));
    embedHashBatch.reserve(std::min<std::size_t>(maxEmbedBatch, successes.size()));
    const bool embedStageActive =
        (TuneAdvisor::postIngestStageActiveMask() &
         (1u << yams::features::to_underlying(TuneAdvisor::PostIngestStage::Embed))) != 0u;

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
        dispatchTimings.embedEnqueue.add(std::chrono::steady_clock::now() - enqueueStart);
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
    dispatchTimings.setupChunker.add(std::chrono::steady_clock::now() - chunkerStart);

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

    for (const auto& prepared : successes) {
        const auto dispatchPlan =
            buildDispatchPlan(prepared, embedStageActive, static_cast<bool>(embedQ));
        if (dispatchPlan.dispatchEmbed) {
            const auto embedPrepareStart = std::chrono::steady_clock::now();
            auto preparedDoc = makePreparedDoc(prepared);
            dispatchTimings.embedPrepare.add(std::chrono::steady_clock::now() - embedPrepareStart);
            if (preparedDoc && !preparedDoc->chunks.empty()) {
                std::size_t docPayloadBytes = 0;
                for (const auto& chunk : preparedDoc->chunks) {
                    docPayloadBytes += chunk.content.size();
                }
                if (!embedPreparedBatch.empty() &&
                    embedPreparedBatchPayloadBytes + docPayloadBytes >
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

        std::shared_ptr<std::vector<std::byte>> contentBytes = prepared.contentBytes;
        if (dispatchPlan.loadContentForNonEmbedding) {
            const auto contentLoadStart = std::chrono::steady_clock::now();
            contentBytes = getOrLoadDispatchContent(prepared.hash, contentByHash);
            dispatchTimings.contentLoad.add(std::chrono::steady_clock::now() - contentLoadStart);
        }
        dispatchNonEmbeddingStages(prepared, dispatchPlan, contentBytes, dispatchTimings);
        const auto postConsumedStart = std::chrono::steady_clock::now();
        InternalEventBus::instance().incPostConsumed();
        dispatchTimings.postConsumed.add(std::chrono::steady_clock::now() - postConsumedStart);
    }

    flushEmbedBatch();
    const auto recordTimingsStart = std::chrono::steady_clock::now();
    recordDispatchTimingSet(dispatchTimings);
    recordTiming("dispatch_record_timings", recordTimingsStart);
}

void PostIngestQueue::processBatch(std::vector<InternalEventBus::PostIngestTask>&& tasks) {
    if (tasks.empty()) {
        return;
    }
    const auto processStart = std::chrono::steady_clock::now();
    struct TimingGuard {
        PostIngestQueue* self;
        std::chrono::steady_clock::time_point start;
        ~TimingGuard() { self->recordTiming("process_batch", start); }
    } timingGuard{this, processStart};
    extractionBatches_.fetch_add(1, std::memory_order_relaxed);
    extractionTasks_.fetch_add(tasks.size(), std::memory_order_relaxed);

    if (!store_ || !meta_) {
        spdlog::warn("[PostIngestQueue] store or metadata unavailable; dropping {} tasks",
                     tasks.size());
        failed_.fetch_add(tasks.size(), std::memory_order_relaxed);
        return;
    }

    auto stageCfg = snapshotStageConfig();
    auto prepareTask = [this, &stageCfg](const InternalEventBus::PostIngestTask& task)
        -> std::variant<PreparedMetadataEntry, ExtractionFailure> {
        auto infoOpt = getCachedDocumentInfo(task.hash);
        if (!infoOpt) {
            return ExtractionFailure{-1, task.hash, "Metadata not found in cache or DB"};
        }

        auto tagsOpt = getCachedDocumentTags(infoOpt->id);
        const std::vector<std::string> emptyTags;
        const auto& tags = tagsOpt ? *tagsOpt : emptyTags;

        auto result =
            prepareMetadataEntry(task.hash, task.mime, *infoOpt, tags, stageCfg.entityProviders);
        if (task.noEmbeddings && std::holds_alternative<PreparedMetadataEntry>(result)) {
            auto& prepared = std::get<PreparedMetadataEntry>(result);
            prepared.shouldDispatchEmbed = false;
        }
        return result;
    };

    // pressureLimitedPoll already fans out independent batches across WorkCoordinator handlers.
    // Preparing child chunks on the same executor and synchronously waiting for their futures can
    // consume every worker with parents that are waiting for queued children. Keep each admitted
    // batch self-contained so executor progress never depends on another handler from this pool.
    YAMS_ZONE_SCOPED_N("PostIngestQueue::processBatch");
    YAMS_DCHECK(totalInFlight() == 0 || !tasks.empty(), "in-flight work without pending tasks");

    std::vector<PreparedMetadataEntry> allSuccesses;
    std::vector<ExtractionFailure> allFailures;
    allSuccesses.reserve(tasks.size());
    allFailures.reserve(tasks.size() / static_cast<std::size_t>(10));

    const auto prepareStart = std::chrono::steady_clock::now();
    for (const auto& task : tasks) {
        auto result = prepareTask(task);
        if (std::holds_alternative<PreparedMetadataEntry>(result)) {
            allSuccesses.push_back(std::get<PreparedMetadataEntry>(std::move(result)));
        } else {
            allFailures.push_back(std::get<ExtractionFailure>(std::move(result)));
        }
    }
    recordTiming("prepare_metadata", prepareStart);

    processed_.fetch_add(allSuccesses.size(), std::memory_order_relaxed);
    failed_.fetch_add(allFailures.size(), std::memory_order_relaxed);
    extractionSuccesses_.fetch_add(allSuccesses.size(), std::memory_order_relaxed);
    extractionFailures_.fetch_add(allFailures.size(), std::memory_order_relaxed);
    commitBatchResults(allSuccesses, allFailures);
    dispatchSuccesses(allSuccesses);
}

} // namespace yams::daemon
