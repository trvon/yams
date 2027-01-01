#include <yams/daemon/components/EntityGraphService.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <boost/asio.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/core/assert.hpp>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>

namespace yams::daemon {

EntityGraphService::EntityGraphService(ServiceManager* services, std::size_t /*workers*/)
    : services_(services) {}

EntityGraphService::~EntityGraphService() {
    stop();
}

void EntityGraphService::start() {
    YAMS_ZONE_SCOPED_N("EntityGraph::start");
    if (!services_)
        return;
    auto* coordinator = services_->getWorkCoordinator();
    if (!coordinator)
        return;

    {
        std::lock_guard<std::mutex> lock(pollerState_->mutex);
        if (pollerState_->active) {
            return;
        }
        pollerState_->stop.store(false, std::memory_order_release);
        pollerState_->active = true;
    }

    auto state = pollerState_;
    // Run on a dedicated strand so signalWake() timer cancellations serialize with
    // expires_after()/async_wait() without data races or lost-wakeup windows.
    coordinator->spawnDetached(coordinator->makeStrand(), channelPoller(std::move(state)));
    spdlog::debug("EntityGraphService: channel poller started");
}

void EntityGraphService::stop() {
    YAMS_ZONE_SCOPED_N("EntityGraph::stop");
    pollerState_->stop.store(true, std::memory_order_release);
    signalWake();

    // Wait for the poller coroutine to exit before ~EntityGraphService() destroys `this`.
    // If WorkCoordinator is already stopped (e.g. ServiceManager::shutdown joins WorkCoordinator
    // before GraphComponent::shutdown), no worker can resume channelPoller() and ActiveGuard only
    // touches refcounted PollerState during ~io_context().
    auto isCoordinatorRunning = [this]() {
        auto* coordinator = services_ ? services_->getWorkCoordinator() : nullptr;
        return coordinator && coordinator->isRunning();
    };
    if (!isCoordinatorRunning()) {
        return;
    }

    std::unique_lock<std::mutex> lock(pollerState_->mutex);
    while (pollerState_->active && isCoordinatorRunning()) {
        if (pollerState_->doneCv.wait_for(lock, std::chrono::milliseconds(200),
                                          [&]() { return !pollerState_->active; })) {
            break;
        }
        lock.unlock();
        signalWake();
        lock.lock();
    }
}

void EntityGraphService::signalWake() {
    if (pollerState_->wakePosted.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    std::shared_ptr<boost::asio::steady_timer> timer;
    {
        std::lock_guard<std::mutex> lock(pollerState_->mutex);
        timer = pollerState_->wakeTimer.lock();
    }
    if (!timer) {
        pollerState_->wakePosted.store(false, std::memory_order_release);
        return;
    }
    auto state = pollerState_;
    boost::asio::post(timer->get_executor(), [timer, state = std::move(state)]() {
        state->wakePosted.store(false, std::memory_order_release);
        boost::system::error_code ec;
        timer->cancel(ec);
    });
}

boost::asio::awaitable<void> EntityGraphService::channelPoller(std::shared_ptr<PollerState> state) {
    struct ActiveGuard {
        std::shared_ptr<PollerState> state;
        ~ActiveGuard() {
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->active = false;
            }
            state->doneCv.notify_all();
        }
    } activeGuard{state};

    constexpr std::size_t kChannelCapacity = 4096;
    auto channel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::EntityGraphJob>(
            "entity_graph_jobs", kChannelCapacity);

    auto timer =
        std::make_shared<boost::asio::steady_timer>(co_await boost::asio::this_coro::executor);
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->wakeTimer = timer;
    }

    constexpr auto kMinIdleDelay = std::chrono::milliseconds(1);
    auto idleDelay = kMinIdleDelay;

    auto maxIdleDelay = []() {
        if (auto snap = TuningSnapshotRegistry::instance().get()) {
            if (snap->daemonIdle) {
                return std::chrono::milliseconds(
                    std::max<uint32_t>(TuneAdvisor::idleTickMs(), snap->workerPollMs));
            }
        }
        return std::chrono::milliseconds(10);
    };

    while (!state->stop.load(std::memory_order_acquire)) {
        bool didWork = false;
        std::size_t batchCount = 0;
        constexpr std::size_t kMaxSyncBatch = 16;
        InternalEventBus::EntityGraphJob busJob;

        while (!state->stop.load(std::memory_order_acquire) && batchCount < kMaxSyncBatch &&
               channel->try_pop(busJob)) {
            didWork = true;
            ++batchCount;

            Job job;
            job.documentHash = std::move(busJob.documentHash);
            job.filePath = std::move(busJob.filePath);
            job.contentUtf8 = std::move(busJob.contentUtf8);
            job.language = std::move(busJob.language);
            job.mimeType = std::move(busJob.mimeType);
            job.documentDbId = busJob.documentDbId;
            job.knowledgeGraphToken = std::move(busJob.knowledgeGraphToken);
            job.knowledgeGraphCompletion = std::move(busJob.knowledgeGraphCompletion);

            try {
                bool success = process(job);
                if (!success)
                    failed_.fetch_add(1, std::memory_order_relaxed);
            } catch (const std::exception& e) {
                spdlog::error("EntityGraphService: exception processing {}: {}", job.filePath,
                              e.what());
                failed_.fetch_add(1, std::memory_order_relaxed);
            } catch (...) {
                spdlog::error("EntityGraphService: unknown exception processing {}", job.filePath);
                failed_.fetch_add(1, std::memory_order_relaxed);
            }
            processed_.fetch_add(1, std::memory_order_relaxed);
            InternalEventBus::instance().incEntityGraphConsumed();
        }

        if (didWork) {
            idleDelay = kMinIdleDelay;
            if (batchCount >= kMaxSyncBatch && !state->stop.load(std::memory_order_acquire)) {
                co_await boost::asio::post(co_await boost::asio::this_coro::executor,
                                           boost::asio::use_awaitable);
            }
            continue;
        }

        timer->expires_after(idleDelay);
        auto [ec] = co_await timer->async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
        if (state->stop.load(std::memory_order_acquire)) {
            break;
        }
        if (ec == boost::asio::error::operation_aborted) {
            idleDelay = kMinIdleDelay;
            continue;
        }
        const auto maxIdle = maxIdleDelay();
        if (idleDelay < maxIdle) {
            idleDelay = std::min(idleDelay * 2, maxIdle);
        } else if (idleDelay > maxIdle) {
            idleDelay = maxIdle;
        }
    }

    spdlog::debug("EntityGraphService: channel poller exited");
}

Result<void> EntityGraphService::submitExtraction(Job job) {
    YAMS_ZONE_SCOPED_N("EntityGraph::submitExtraction");
    if (pollerState_->stop.load(std::memory_order_acquire)) {
        return Error{ErrorCode::InvalidState, "service_stopped"};
    }
    if (!services_) {
        return Error{ErrorCode::InternalError, "no_services"};
    }

    accepted_.fetch_add(1, std::memory_order_relaxed);

    // Route through InternalEventBus for centralized backpressure and observability
    auto& bus = InternalEventBus::instance();
    auto filePath = job.filePath; // capture before move
    InternalEventBus::EntityGraphJob busJob;
    busJob.documentHash = std::move(job.documentHash);
    busJob.filePath = std::move(job.filePath);
    busJob.contentUtf8 = std::move(job.contentUtf8);
    busJob.language = std::move(job.language);
    busJob.mimeType = std::move(job.mimeType);
    busJob.documentDbId = job.documentDbId;
    busJob.knowledgeGraphToken = std::move(job.knowledgeGraphToken);
    busJob.knowledgeGraphCompletion = std::move(job.knowledgeGraphCompletion);

    constexpr std::size_t kChannelCapacity = 4096;
    auto channel = bus.get_or_create_channel<InternalEventBus::EntityGraphJob>("entity_graph_jobs",
                                                                               kChannelCapacity);

    if (channel->try_push(std::move(busJob))) {
        bus.incEntityGraphQueued();
        TuningManager::notifyWakeup();
        signalWake();
    } else {
        bus.incEntityGraphDropped();
        spdlog::debug("EntityGraphService: channel full, dropping job for {}", filePath);
        accepted_.fetch_sub(1, std::memory_order_relaxed);
        return Error{ErrorCode::ResourceExhausted, "entity_graph_jobs channel full"};
    }

    return Result<void>();
}

EntityGraphService::Stats EntityGraphService::getStats() const {
    YAMS_ZONE_SCOPED_N("EntityGraph::getStats");
    YAMS_DCHECK(processed_.load(std::memory_order_relaxed) +
                        failed_.load(std::memory_order_relaxed) <=
                    accepted_.load(std::memory_order_relaxed) + 100,
                "processed+failed exceeds accepted");
    return {accepted_.load(std::memory_order_relaxed), processed_.load(std::memory_order_relaxed),
            failed_.load(std::memory_order_relaxed)};
}

bool EntityGraphService::process(Job& job) {
    YAMS_ZONE_SCOPED_N("EntityGraph::process");
    if (!services_)
        return false;
    if (!services_->getKgStore()) {
        spdlog::debug("EntityGraphService: no KG store available");
        return job.knowledgeGraphToken.empty();
    }

    // Code-symbol extraction was removed in v0.20 and NL entities are written by the
    // PostIngestQueue title+NL stage, so the graph stage only records its own completion.
    if (job.knowledgeGraphToken.empty())
        return true;
    if (job.knowledgeGraphCompletion &&
        !job.knowledgeGraphCompletion->markCommitted(KnowledgeGraphCompletionStage::Graph)) {
        return true;
    }
    auto repo = services_->getMetadataRepo();
    if (!repo)
        return false;
    metadata::MetadataOpScope opScope("entity_graph_kg_acknowledgement");
    return repo->completeKnowledgeGraphEnrichment(job.documentDbId, job.knowledgeGraphToken)
        .has_value();
}

} // namespace yams::daemon
