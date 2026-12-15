#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
#include <yams/daemon/components/TuningManager.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <limits>
#if defined(__APPLE__)
#include <mach/mach.h>
#include <malloc/malloc.h>
#elif defined(__GLIBC__)
#include <malloc.h>
#endif
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <yams/core/cpp23_features.hpp>
#include <yams/daemon/components/GradientLimiter.h>
#include <yams/daemon/components/InternalEventBus.h>

#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningConfig.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/ipc/fsm_metrics_registry.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/resource/onnx_registry_spdlog_sink.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL
#include <yams/daemon/resource/OnnxConcurrencyRegistry.h>
#include <yams/profiling.h>

namespace yams::daemon {

namespace {
std::atomic<uint8_t> gPostIngestScaleTestMode{
    yams::features::to_underlying(TuningManager::PostIngestScaleTestMode::Normal)};

// Active tuning manager used by static wakeup notifications.
std::atomic<TuningManager*> gActiveTuningManager{nullptr};

// Coalesce repeated wakeup notifications while a timer cancel is already queued.
std::atomic<bool> gWakeupPosted{false};

void logIgnoredTuningException(const char* context, const std::exception& e) {
    spdlog::debug("{}: {}", context, e.what());
}

void logIgnoredTuningException(const char* context) {
    spdlog::debug("{}: unknown exception", context);
}

void updateRepairHysteresis(bool isBusy, std::chrono::steady_clock::time_point now,
                            std::chrono::steady_clock::time_point& busySince,
                            std::chrono::steady_clock::time_point& readySince) {
    auto& activeSince = isBusy ? busySince : readySince;
    auto& inactiveSince = isBusy ? readySince : busySince;
    if (activeSince.time_since_epoch().count() == 0) {
        activeSince = now;
    }
    inactiveSince = {};
}

void releaseFreedSlabsToOs() noexcept {
#if defined(__APPLE__)
    vm_address_t* zoneAddrs = nullptr;
    unsigned zoneCount = 0;
    if (malloc_get_all_zones(mach_task_self(), nullptr, &zoneAddrs, &zoneCount) == KERN_SUCCESS &&
        zoneAddrs && zoneCount > 0) {
        for (unsigned i = 0; i < zoneCount; ++i) {
            if (auto* z = reinterpret_cast<malloc_zone_t*>(zoneAddrs[i])) {
                malloc_zone_pressure_relief(z, 0);
            }
        }
    } else if (auto* z = malloc_default_zone()) {
        malloc_zone_pressure_relief(z, 0);
    }
#elif defined(__GLIBC__)
    (void)malloc_trim(0);
#endif
}

struct PoolResizePolicy {
    const char* poolName;
    const char* logLabel;
    int32_t minSize;
    int32_t maxSize;
    int32_t scaleStep;
    double highThreshold;
    double lowThreshold;
    uint32_t hysteresisTicks;
};

void resizeGovernorPool(ResourceGovernor& governor, const PoolResizePolicy& policy,
                        uint32_t currentSize, double util, uint32_t& highTicks,
                        uint32_t& lowTicks) {
    if (util > policy.highThreshold) {
        highTicks++;
        lowTicks = 0;
        if (highTicks >= policy.hysteresisTicks) {
            int32_t target = static_cast<int32_t>(currentSize) + policy.scaleStep;
            int32_t maxSize = policy.maxSize;
            // Check with ResourceGovernor if scaling is allowed
            if (TuneAdvisor::enableResourceGovernor() &&
                !governor.canScaleUp(policy.poolName, policy.scaleStep)) {
                maxSize = static_cast<int32_t>(currentSize); // Don't grow
            }
            target = std::min(target, maxSize);
            int32_t delta = target - static_cast<int32_t>(currentSize);
            if (delta > 0) {
                const auto newSize = governor.applyPoolDelta(
                    {policy.poolName, delta, "tuning_load_grow", TuneAdvisor::poolCooldownMs()});
                spdlog::debug("TuningManager: {} pool grown by {} to {} (util={:.1f}%)",
                              policy.logLabel, delta, newSize, util * 100.0);
            }
            highTicks = 0;
        }
    } else if (util < policy.lowThreshold) {
        lowTicks++;
        highTicks = 0;
        if (lowTicks >= policy.hysteresisTicks) {
            int32_t target = static_cast<int32_t>(currentSize) - policy.scaleStep;
            target = std::max(target, policy.minSize);
            int32_t delta = target - static_cast<int32_t>(currentSize);
            if (delta < 0) {
                const auto newSize = governor.applyPoolDelta(
                    {policy.poolName, delta, "tuning_load_shrink", TuneAdvisor::poolCooldownMs()});
                spdlog::debug("TuningManager: {} pool shrunk by {} to {} (util={:.1f}%)",
                              policy.logLabel, -delta, newSize, util * 100.0);
            }
            lowTicks = 0;
        }
    } else {
        // Reset hysteresis counters when in middle range
        highTicks = 0;
        lowTicks = 0;
    }
}
} // namespace

RepairHoldHints computeRepairHoldHints(ResourcePressureLevel level, std::uint64_t repairBacklog,
                                       uint32_t baseDegradeMs, uint32_t baseReadyMs) noexcept {
    double degradeMult = 1.0;
    double readyMult = 1.0;
    if (level >= ResourcePressureLevel::Critical) {
        degradeMult = 4.0;
        readyMult = 0.5;
    } else if (level >= ResourcePressureLevel::Warning) {
        degradeMult = 2.0;
        readyMult = 0.75;
    }
    if (repairBacklog > 1000) {
        degradeMult *= 1.5;
    } else if (repairBacklog > 100) {
        degradeMult *= 1.25;
    }
    return RepairHoldHints{static_cast<uint32_t>(static_cast<double>(baseDegradeMs) * degradeMult),
                           static_cast<uint32_t>(static_cast<double>(baseReadyMs) * readyMult)};
}

TuningManager::TuningManager(ServiceManager* sm, StateComponent* state,
                             WorkCoordinator* coordinator)
    : sm_(sm), state_(state), coordinator_(coordinator), strand_(coordinator->getExecutor()) {
    // TuningManager drives the ONNX slot budget; send the registry's messages to our log.
    installOnnxRegistrySpdlogSink();
}

// A failed shutdown must not return while coroutines still use this object;
// std::terminate is the safe outcome.
// NOLINTNEXTLINE(bugprone-exception-escape)
TuningManager::~TuningManager() {
    stop();
}

void TuningManager::start() {
    if (running_.exchange(true))
        return;

    gWakeupPosted.store(false, std::memory_order_release);
    gActiveTuningManager.store(this, std::memory_order_release);

    // Issue 3 fix: reset all hysteresis counters on start()
    lastOnnxMax_ = lastOnnxGliner_ = lastOnnxEmbed_ = lastOnnxReranker_ = 0;
    ipcHighTicks_ = ipcLowTicks_ = ioHighTicks_ = ioLowTicks_ = 0;
    slotHighTicks_ = slotLowTicks_ = 0;
    previousAcceptCapacityDelays_ = 0;
    previousForcedCloseCount_ = 0;
    previousPressureLevel_ = 0;
    previousEmbedDropped_ = 0;
    previousPostProcessed_ = 0;
    previousWriteWaitMicros_ = 0;
    previousReadWaitMicros_ = 0;
    previousWriteTimeoutCount_ = 0;
    previousReadTimeoutCount_ = 0;
    previousWriteFailedAcquisitions_ = 0;
    previousReadFailedAcquisitions_ = 0;
    contentionHealthyTicks_ = 0;

    // Seed FsmMetricsRegistry with initial ResourceGovernor data immediately
    // so status requests have valid data before the first async tick completes.
    // This prevents CLI tools from seeing 0 values for governorBudgetBytes.
    try {
        tick_once();
    } catch (const std::exception& e) {
        spdlog::debug("TuningManager initial tick error: {}", e.what());
    } catch (...) {
        logIgnoredTuningException("TuningManager initial tick error");
    }

    // Start seeding is no longer needed: UINT32_MAX sentinel means "unset" and
    // the base budget allocator provides non-zero defaults when no DynamicCap is set.
    // Previously, DynamicCap(0) was the "unset" sentinel so the daemon force-seeded
    // extraction=2 and embed=1 to work around the allocator treating 0 as unset.

    tuningFuture_ = boost::asio::co_spawn(strand_, tuningLoop(), boost::asio::use_future);
}

void TuningManager::stop() {
    if (!running_.exchange(false))
        return;

    TuningManager* expected = this;
    (void)gActiveTuningManager.compare_exchange_strong(expected, nullptr, std::memory_order_acq_rel,
                                                       std::memory_order_acquire);

    auto wakeDrain = std::make_shared<std::promise<void>>();
    auto wakeDrainFuture = wakeDrain->get_future();
    boost::asio::post(strand_, [this, wakeDrain]() mutable {
        gWakeupPosted.store(false, std::memory_order_release);
        if (loopTimer_) {
            loopTimer_->cancel();
        }
        try {
            wakeDrain->set_value();
        } catch (const std::future_error& e) {
            spdlog::debug("TuningManager wake-drain completion error: {}", e.what());
        }
    });
    try {
        wakeDrainFuture.wait();
    } catch (const std::future_error& e) {
        spdlog::debug("TuningManager wake-drain wait error: {}", e.what());
    }

    try {
        if (tuningFuture_.valid()) {
            tuningFuture_.wait();
            tuningFuture_.get();
        }
    } catch (const std::exception& e) {
        spdlog::debug("TuningManager loop stop wait error: {}", e.what());
    } catch (...) {
        logIgnoredTuningException("TuningManager loop stop wait error");
    }
}

void TuningManager::notifyWakeup() {
    TuningManager* manager = gActiveTuningManager.load(std::memory_order_acquire);
    if (!manager || !manager->running_.load(std::memory_order_acquire)) {
        return;
    }
    if (gWakeupPosted.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    boost::asio::post(manager->strand_, [manager]() {
        gWakeupPosted.store(false, std::memory_order_release);
        if (manager->loopTimer_) {
            manager->loopTimer_->cancel();
        }
    });
}

boost::asio::awaitable<void> TuningManager::tuningLoop() {
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
    loopTimer_ = &timer;
    struct LoopTimerGuard {
        TuningManager* self;
        ~LoopTimerGuard() { self->loopTimer_ = nullptr; }
    } loopTimerGuard{this};
    spdlog::debug("TuningManager loop started");

    while (running_.load()) {
        try {
            (void)tick_once();
        } catch (const std::exception& e) {
            spdlog::debug("TuningManager tick error: {}", e.what());
        } catch (...) {
            logIgnoredTuningException("TuningManager tick error");
        }

        // Safety-net timer only. Real responsiveness comes from notifyWakeup()
        // fired by PostIngestQueue watermarks, RepairService, SocketServer,
        // EmbeddingService, ResourceGovernor pressure transitions, etc.
        timer.expires_after(std::chrono::milliseconds(TuneAdvisor::idleTickMs()));

        boost::system::error_code ec;
        co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, ec));
        // operation_aborted means stop() or notifyWakeup() cancelled the wait.
    }

    spdlog::debug("TuningManager loop exiting");
}

void TuningManager::rebalanceTargetsByQueue(std::array<uint32_t, 6>& targets,
                                            const std::array<uint32_t, 6>& floors,
                                            const std::array<std::size_t, 6>& queueDepths,
                                            const std::array<bool, 6>& active) {
    auto pressure = [&](std::size_t i) -> double {
        if (!active[i] || queueDepths[i] == 0) {
            return 0.0;
        }
        const uint32_t denom = std::max<uint32_t>(1u, targets[i]);
        return static_cast<double>(queueDepths[i]) / static_cast<double>(denom);
    };

    constexpr std::size_t kMaxIterations = 24;
    for (std::size_t iter = 0; iter < kMaxIterations; ++iter) {
        std::size_t receiver = 0;
        std::size_t donor = 0;
        double maxPressure = -1.0;
        double minPressure = std::numeric_limits<double>::infinity();

        for (std::size_t i = 0; i < targets.size(); ++i) {
            if (!active[i]) {
                continue;
            }
            const double p = pressure(i);
            if (p > maxPressure) {
                maxPressure = p;
                receiver = i;
            }
        }

        for (std::size_t i = 0; i < targets.size(); ++i) {
            if (!active[i] || targets[i] <= floors[i]) {
                continue;
            }
            const double p = pressure(i);
            if (p < minPressure) {
                minPressure = p;
                donor = i;
            }
        }

        if (maxPressure <= 0.0 || minPressure == std::numeric_limits<double>::infinity() ||
            donor == receiver) {
            break;
        }
        // Stop once the pressure skew is small enough.
        if (maxPressure <= minPressure * 1.15) {
            break;
        }

        targets[donor] -= 1;
        targets[receiver] += 1;
    }
}

void TuningManager::testing_rebalanceTargetsByQueue(std::array<uint32_t, 6>& targets,
                                                    const std::array<uint32_t, 6>& floors,
                                                    const std::array<std::size_t, 6>& queueDepths,
                                                    const std::array<bool, 6>& active) {
    rebalanceTargetsByQueue(targets, floors, queueDepths, active);
}

uint32_t TuningManager::computeEmbedScaleBias(std::size_t embedQueued, uint64_t embedDroppedDelta,
                                              std::size_t postQueued, std::size_t embedInFlight) {
    uint32_t bias = 0;

    if (postQueued >= 500) {
        bias = 1;
    }

    if (embedQueued >= 128) {
        bias = std::max<uint32_t>(bias, 1);
    }
    if (embedQueued >= 384) {
        bias = std::max<uint32_t>(bias, 2);
    }
    if (embedQueued >= 768) {
        bias = std::max<uint32_t>(bias, 3);
    }
    if (embedQueued >= 1280) {
        bias = std::max<uint32_t>(bias, 4);
    }
    if (embedQueued >= 2048) {
        bias = std::max<uint32_t>(bias, 5);
    }

    if (embedDroppedDelta > 0) {
        bias = std::max<uint32_t>(bias, 2);
    }
    if (embedDroppedDelta > 20) {
        bias = std::max<uint32_t>(bias, 3);
    }
    if (embedDroppedDelta > 100) {
        bias = std::max<uint32_t>(bias, 4);
    }

    // When embedding is active and backlog is present, add extra pressure.
    if (embedInFlight > 0 && embedQueued > 0) {
        bias += 1;
    }
    if (postQueued >= 750 && embedQueued >= 250) {
        bias += 1;
    }

    return std::min<uint32_t>(bias, 8u);
}

uint32_t TuningManager::testing_computeEmbedScaleBias(std::size_t embedQueued,
                                                      uint64_t embedDroppedDelta,
                                                      std::size_t postQueued,
                                                      std::size_t embedInFlight) {
    return computeEmbedScaleBias(embedQueued, embedDroppedDelta, postQueued, embedInFlight);
}

int32_t TuningManager::computeContentionBudgetAdjustment(
    std::size_t waitingRequests, std::uint64_t waitMicrosDelta, std::size_t timeoutDelta,
    std::size_t failedDelta, std::size_t processedDelta, std::uint32_t healthyTicks) {
    if (timeoutDelta > 0 || failedDelta > 0) {
        return -2;
    }
    if (waitingRequests >= 2 || waitMicrosDelta >= 20000) {
        return -1;
    }
    if (waitingRequests == 0 && waitMicrosDelta <= 1000 && processedDelta >= 4 &&
        healthyTicks >= 2) {
        return 1;
    }
    return 0;
}

int32_t TuningManager::testing_computeContentionBudgetAdjustment(
    std::size_t waitingRequests, std::uint64_t waitMicrosDelta, std::size_t timeoutDelta,
    std::size_t failedDelta, std::size_t processedDelta, std::uint32_t healthyTicks) {
    return computeContentionBudgetAdjustment(waitingRequests, waitMicrosDelta, timeoutDelta,
                                             failedDelta, processedDelta, healthyTicks);
}

void TuningManager::testing_setPostIngestScaleTestMode(PostIngestScaleTestMode mode) {
    gPostIngestScaleTestMode.store(yams::features::to_underlying(mode), std::memory_order_relaxed);
}

TuningManager::PostIngestScaleTestMode TuningManager::testing_postIngestScaleTestMode() {
    return static_cast<PostIngestScaleTestMode>(
        gPostIngestScaleTestMode.load(std::memory_order_relaxed));
}

bool TuningManager::shouldAllowZeroPostIngestTargets(bool daemonIdle, bool postIngestBusy) {
    const auto mode = testing_postIngestScaleTestMode();
    switch (mode) {
        case PostIngestScaleTestMode::ForceBusy:
            return false;
        case PostIngestScaleTestMode::ForceIdle:
            return true;
        case PostIngestScaleTestMode::Normal:
        default:
            return daemonIdle && !postIngestBusy;
    }
}

bool TuningManager::testing_shouldAllowZeroPostIngestTargets(bool daemonIdle, bool postIngestBusy) {
    return shouldAllowZeroPostIngestTargets(daemonIdle, postIngestBusy);
}

OnnxSlotBudget computeOnnxSlotBudget(uint32_t desiredMax, uint32_t glinerReserved,
                                     uint32_t embedReserved, uint32_t rerankerReserved,
                                     uint32_t pressureCap, bool underPressure) noexcept {
    if (underPressure) {
        desiredMax = std::min(desiredMax, pressureCap);
    } else {
        const auto totalReserved = static_cast<std::uint64_t>(glinerReserved) +
                                   static_cast<std::uint64_t>(embedReserved) +
                                   static_cast<std::uint64_t>(rerankerReserved);
        desiredMax = static_cast<uint32_t>(
            std::min<std::uint64_t>(std::max<std::uint64_t>(desiredMax, totalReserved + 1u), 64u));
    }
    desiredMax = std::clamp(desiredMax, 2u, 64u);

    uint32_t remainingForReserved = desiredMax - 1u;
    const auto consume = [&remainingForReserved](uint32_t requested) {
        const uint32_t granted = std::min(requested, remainingForReserved);
        remainingForReserved -= granted;
        return granted;
    };

    return OnnxSlotBudget{
        .maxSlots = desiredMax,
        .glinerReserved = consume(glinerReserved),
        .embedReserved = consume(embedReserved),
        .rerankerReserved = consume(rerankerReserved),
    };
}

void TuningManager::configureOnnxConcurrencyRegistry() {
    // Configure OnnxConcurrencyRegistry based on TuneAdvisor settings
    // This should only be called once during initialization
    auto& registry = OnnxConcurrencyRegistry::instance();

    // Get profile-aware settings from TuneAdvisor (already scaled for profile)
    const uint32_t maxConcurrent = TuneAdvisor::onnxMaxConcurrent();
    const uint32_t glinerReserved = TuneAdvisor::onnxGlinerReserved();
    const uint32_t embedReserved = TuneAdvisor::onnxEmbedReserved();
    const uint32_t rerankerReserved = TuneAdvisor::onnxRerankerReserved();

    const auto slotBudget =
        computeOnnxSlotBudget(maxConcurrent, glinerReserved, embedReserved, rerankerReserved,
                              /*pressureCap=*/maxConcurrent, /*underPressure=*/false);

    // Apply reserved lanes first, then the total. setReservedSlots() protects accounting by
    // raising a too-small total, so publishing the total first can retain a prior lifecycle's
    // larger reservation floor when a profile scales down.
    registry.setReservedSlots(OnnxLane::Gliner, slotBudget.glinerReserved);
    registry.setReservedSlots(OnnxLane::Embedding, slotBudget.embedReserved);
    registry.setReservedSlots(OnnxLane::Reranker, slotBudget.rerankerReserved);
    registry.setReservedSlots(OnnxLane::Other, 0);
    registry.setMaxSlots(slotBudget.maxSlots);

    spdlog::info(
        "[TuningManager] Configured OnnxConcurrencyRegistry: maxSlots={}, reserved=[gliner={}, "
        "embed={}, reranker={}]",
        slotBudget.maxSlots, slotBudget.glinerReserved, slotBudget.embedReserved,
        slotBudget.rerankerReserved);
}

void TuningManager::reconcileOnnxSlotBudget(ResourceGovernor& governor,
                                            const ResourceSnapshot& snapshot) noexcept {
    try {
        auto& registry = OnnxConcurrencyRegistry::instance();
        const bool underPressure = TuneAdvisor::enableResourceGovernor() &&
                                   snapshot.level >= ResourcePressureLevel::Critical;
        const auto slotBudget = computeOnnxSlotBudget(
            TuneAdvisor::onnxMaxConcurrent(), TuneAdvisor::onnxGlinerReserved(),
            TuneAdvisor::onnxEmbedReserved(), TuneAdvisor::onnxRerankerReserved(),
            governor.maxEmbedConcurrency(), underPressure);

        // Apply reserved first, then maxSlots to avoid transient states where reserved > max.
        if (lastOnnxGliner_ != slotBudget.glinerReserved) {
            registry.setReservedSlots(OnnxLane::Gliner, slotBudget.glinerReserved);
            lastOnnxGliner_ = slotBudget.glinerReserved;
        }
        if (lastOnnxEmbed_ != slotBudget.embedReserved) {
            registry.setReservedSlots(OnnxLane::Embedding, slotBudget.embedReserved);
            lastOnnxEmbed_ = slotBudget.embedReserved;
        }
        if (lastOnnxReranker_ != slotBudget.rerankerReserved) {
            registry.setReservedSlots(OnnxLane::Reranker, slotBudget.rerankerReserved);
            lastOnnxReranker_ = slotBudget.rerankerReserved;
        }
        if (lastOnnxMax_ != slotBudget.maxSlots) {
            registry.setMaxSlots(slotBudget.maxSlots);
            lastOnnxMax_ = slotBudget.maxSlots;
            spdlog::info("[TuningManager] ONNX slots set to {}", slotBudget.maxSlots);
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("ONNX slot tuning failed", e);
    } catch (...) {
        logIgnoredTuningException("ONNX slot tuning failed");
    }
}

bool TuningManager::tick_once() {
    YAMS_ZONE_SCOPED_N("TuningManager::tick_once");
    if (!sm_ || !state_)
        return true; // No services → treat as idle

    // Resource governor must keep running during startup so pressure/readiness
    // state remains current even before all metadata services are ready.
    auto& governor = ResourceGovernor::instance();
    ResourceSnapshot govSnap = governor.tick(sm_);

    // Publish static ONNX policy during the synchronous startup tick so Ready never exposes
    // process-global values retained from an earlier lifecycle. Adaptive tuning remains gated.
    if (!onnxRegistryConfigured_.exchange(true)) {
        configureOnnxConcurrencyRegistry();
    }

    // Don't perform adaptive tuning until services are at least partially ready,
    // to avoid acting on default pool configs.
    if (!state_->readiness.metadataRepoReady.load()) {
        return true; // Not ready yet → treat as idle
    }

    // Phase 1: ResourceGovernor & ONNX cap clamping, tick metrics, ingest & poll cadence
    const TickMetrics metrics = updateGovernorAndMetrics(governor, govSnap);

    // Phase 2: PostIngestQueue dynamic concurrency scaling
    tunePostIngestConcurrency(governor, govSnap, metrics);

    // Phase 3: Writer budget, dynamic IPC/IO pool & connection-slot resizing
    const std::size_t writerBudget = tunePoolsAndConnections(governor, metrics);

    // Phase 4: FSM metrics, TuningSnapshot publish, repair control & idle maintenance
    publishMetricsAndRunMaintenance(governor, govSnap, metrics, writerBudget);

    return metrics.daemonIdle;
}

TuningManager::TickMetrics
TuningManager::updateGovernorAndMetrics(ResourceGovernor& governor,
                                        const ResourceSnapshot& govSnap) {
    // =========================================================================
    // Resource Governor: collect metrics and respond to memory pressure
    // =========================================================================
    // Dynamically clamp ONNX concurrency to governor caps (keeps global pools aligned)
    reconcileOnnxSlotBudget(governor, govSnap);

#if defined(TRACY_ENABLE)
    TracyPlot("governor.rss_mb", static_cast<double>(govSnap.rssBytes) / (1024.0 * 1024.0));
    TracyPlot("governor.budget_mb",
              static_cast<double>(govSnap.memoryBudgetBytes) / (1024.0 * 1024.0));
    TracyPlot("governor.pressure_pct", govSnap.memoryPressure * 100.0);
    TracyPlot("governor.level", static_cast<double>(govSnap.level));
    TracyPlot("governor.headroom_pct", govSnap.scalingHeadroom * 100.0);
#endif

    // Gather minimal metrics
    const std::uint64_t activeConns = state_->stats.activeConnections.load();
    const std::uint64_t activeNonHealthRequests =
        state_->stats.activeNonHealthRequests.load(std::memory_order_relaxed);
    const std::uint64_t workerThreads = sm_->getWorkerThreads();
    const std::uint64_t workerQueued = sm_->getWorkerQueueDepth();
    const auto msnap = MuxMetricsRegistry::instance().snapshot();
    const std::uint64_t muxQueuedBytes =
        (msnap.queuedBytes > 0) ? static_cast<std::uint64_t>(msnap.queuedBytes) : 0ull;
    const auto searchLoad = sm_->getSearchLoadMetrics();

    std::size_t deferredQueued = 0;
    std::size_t fts5Queued = 0;
    std::size_t postIngestQueuedForIdle = 0;
    std::size_t postIngestInFlightForIdle = 0;
    std::size_t kgQueuedForIdle = 0;
    std::size_t symbolQueuedForIdle = 0;
    std::size_t entityQueuedForIdle = 0;
    std::size_t titleQueuedForIdle = 0;
    std::size_t embedQueuedForIdle = sm_->getEmbeddingQueuedJobs();
    std::size_t embedInFlightForIdle = sm_->getEmbeddingInFlightJobs();
    bool repairInProgressForIdle = state_->stats.repairInProgress.load(std::memory_order_relaxed);
    std::size_t repairQueueDepthForIdle =
        static_cast<std::size_t>(state_->stats.repairQueueDepth.load(std::memory_order_relaxed));

    try {
        auto& bus = InternalEventBus::instance();
        if (auto storeDocumentChannel =
                bus.get_channel<InternalEventBus::StoreDocumentTask>("store_document_tasks")) {
            deferredQueued = storeDocumentChannel->size_approx();
        }
        if (auto fts5Channel = bus.get_channel<InternalEventBus::Fts5Job>("fts5_jobs")) {
            fts5Queued = fts5Channel->size_approx();
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Idle queue probe failed", e);
    } catch (...) {
        logIgnoredTuningException("Idle queue probe failed");
    }

    if (auto pqForIdle = sm_->getPostIngestQueue()) {
        postIngestQueuedForIdle = pqForIdle->size();
        postIngestInFlightForIdle = pqForIdle->totalInFlight();
        kgQueuedForIdle = pqForIdle->kgQueueDepth();
        symbolQueuedForIdle = pqForIdle->symbolQueueDepth();
        entityQueuedForIdle = pqForIdle->entityQueueDepth();
        titleQueuedForIdle = pqForIdle->titleQueueDepth();
    }

    const bool daemonIdle =
        (activeNonHealthRequests == 0) && (workerQueued == 0) && (muxQueuedBytes == 0) &&
        (searchLoad.active == 0) && (searchLoad.queued == 0) && (deferredQueued == 0) &&
        (fts5Queued == 0) && (postIngestQueuedForIdle == 0) && (postIngestInFlightForIdle == 0) &&
        (kgQueuedForIdle == 0) && (symbolQueuedForIdle == 0) && (entityQueuedForIdle == 0) &&
        (titleQueuedForIdle == 0) && (embedQueuedForIdle == 0) && (embedInFlightForIdle == 0) &&
        (repairQueueDepthForIdle == 0) && !repairInProgressForIdle;

    // Idle shrink and pressure grow (centralized mirror of ResourceTuner, using TuneAdvisor)

    if (sm_) {
        auto ingestMetrics = sm_->getIngestMetricsSnapshot();
        if (TuneAdvisor::enableParallelIngest()) {
            std::size_t backlog = ingestMetrics.queued;
            std::size_t desired = backlog > 0 ? backlog : 1;
            const auto activeWorkers = ingestMetrics.active;
            if (backlog > 0) {
                const std::size_t perWorker = std::max<std::size_t>(
                    1, static_cast<std::size_t>(TuneAdvisor::ingestBacklogPerWorker()));
                desired = (backlog + perWorker - 1) / perWorker;
            } else if (activeWorkers > 0) {
                desired = activeWorkers;
            }
            std::size_t cap = TuneAdvisor::maxIngestWorkers();
            if (cap == 0)
                cap = static_cast<std::size_t>(TuneAdvisor::recommendedThreads());
            const std::size_t storageCap = TuneAdvisor::storagePoolSize();
            if (storageCap > 0)
                cap = std::min(cap, storageCap);
            // Gate through ResourceGovernor
            if (TuneAdvisor::enableResourceGovernor()) {
                cap = std::min(cap, static_cast<std::size_t>(governor.maxIngestWorkers()));
            }
            if (cap == 0)
                cap = 1;
            if (desired < 1)
                desired = 1;
            if (desired > cap)
                desired = cap;
            sm_->setIngestWorkerTarget(desired);
#if defined(TRACY_ENABLE)
            TracyPlot("ingest.target_workers", static_cast<double>(desired));
            TracyPlot("ingest.queued", static_cast<double>(backlog));
            TracyPlot("ingest.active", static_cast<double>(activeWorkers));
#endif
        } else {
            sm_->setIngestWorkerTarget(1);
        }
    }

    std::uint64_t maxWorkerQ = 0;
    try {
        maxWorkerQ = TuneAdvisor::maxWorkerQueue(static_cast<size_t>(workerThreads));
    } catch (const std::exception& e) {
        logIgnoredTuningException("maxWorkerQueue probe failed", e);
    } catch (...) {
        logIgnoredTuningException("maxWorkerQueue probe failed");
    }

    (void)activeConns;
    (void)workerQueued;
    (void)muxQueuedBytes;

    // Adaptive worker poll cadence: ease off when idle, tighten when busy.
    try {
        if (!TuneAdvisor::workerPollMsPinned()) {
            const uint32_t basePollMs = TuneAdvisor::workerPollMs();
            const uint32_t minPollMs = 50;
            const uint32_t maxPollMs = 1000;
            auto clampMs = [&](uint32_t v) { return std::max(minPollMs, std::min(maxPollMs, v)); };
            const uint32_t currentMs = clampMs(basePollMs);

            bool workerQHigh = (maxWorkerQ > 0) && (workerQueued >= maxWorkerQ);
            bool muxHigh = false;
            try {
                std::uint64_t muxCap = TuneAdvisor::maxMuxBytes();
                muxHigh = (muxCap > 0 && muxQueuedBytes >= muxCap);
            } catch (const std::exception& e) {
                logIgnoredTuningException("maxMuxBytes probe failed", e);
            } catch (...) {
                logIgnoredTuningException("maxMuxBytes probe failed");
            }
            bool busy = (activeNonHealthRequests > 0) || workerQHigh || muxHigh;
            bool idle =
                (activeNonHealthRequests == 0) && (workerQueued == 0) && (muxQueuedBytes == 0);
            if (busy) {
                uint32_t next = clampMs(static_cast<uint32_t>(currentMs * 0.5));
                if (next < currentMs) {
                    TuneAdvisor::setWorkerPollMsDynamic(next);
                }
            } else if (idle) {
                uint32_t next = clampMs(static_cast<uint32_t>(currentMs * 1.25));
                if (next > currentMs) {
                    TuneAdvisor::setWorkerPollMsDynamic(next);
                }
            }
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Adaptive worker poll tuning failed", e);
    } catch (...) {
        logIgnoredTuningException("Adaptive worker poll tuning failed");
    }

    return TickMetrics{
        .activeConns = activeConns,
        .activeNonHealthRequests = activeNonHealthRequests,
        .workerThreads = workerThreads,
        .workerQueued = workerQueued,
        .muxQueuedBytes = muxQueuedBytes,
        .daemonIdle = daemonIdle,
    };
}

void TuningManager::tunePostIngestConcurrency(ResourceGovernor& governor,
                                              const ResourceSnapshot& govSnap,
                                              const TickMetrics& metrics) {
    const std::uint64_t activeNonHealthRequests = metrics.activeNonHealthRequests;
    const std::uint64_t workerQueued = metrics.workerQueued;
    const std::uint64_t muxQueuedBytes = metrics.muxQueuedBytes;

    // PBI-05a: PostIngestQueue dynamic concurrency scaling
    // Scale up when there's a large backlog, scale down when idle
    try {
        auto pq = sm_->getPostIngestQueue();
        if (pq) {
            const std::size_t queuedItems = pq->size();
            [[maybe_unused]] const std::size_t currentInFlight = pq->totalInFlight();
            const std::size_t kgQueued = pq->kgQueueDepth();
            const std::size_t symbolQueued = pq->symbolQueueDepth();
            const std::size_t entityQueued = pq->entityQueueDepth();
            const std::size_t titleQueued = pq->titleQueueDepth();

            auto& bus = InternalEventBus::instance();
            const std::size_t embedQueuedJobs = sm_->getEmbeddingQueuedJobs();
            [[maybe_unused]] const std::size_t embedInFlight = sm_->getEmbeddingInFlightJobs();
            // Prefer document-level backlog pressure over job-count depth.
            // Embed jobs can carry many hashes, so job-depth alone can under-report pressure.
            const uint64_t embedQueuedTotal = bus.embedQueued();
            const uint64_t embedConsumedTotal = bus.embedConsumed();
            const std::size_t embedQueuedDocs = static_cast<std::size_t>(
                (embedQueuedTotal >= embedConsumedTotal) ? (embedQueuedTotal - embedConsumedTotal)
                                                         : embedQueuedTotal);
            const std::size_t embedQueued = std::max(embedQueuedJobs, embedQueuedDocs);
            const uint64_t embedDroppedTotal = bus.embedDropped();
            uint64_t embedDroppedDelta = 0;
            if (embedDroppedTotal >= previousEmbedDropped_) {
                embedDroppedDelta = embedDroppedTotal - previousEmbedDropped_;
            } else {
                // Counter reset/restart: treat current value as delta for this tick.
                embedDroppedDelta = embedDroppedTotal;
            }
            previousEmbedDropped_ = embedDroppedTotal;

            uint32_t baseBudget = TuneAdvisor::postIngestTotalConcurrent();
            uint32_t scaleBias =
                computeEmbedScaleBias(embedQueued, embedDroppedDelta, queuedItems, embedInFlight);
            // Cap scaled budget to hardware concurrency to avoid oversubscription
            uint32_t hwCap = TuneAdvisor::hardwareConcurrency();
            uint32_t totalBudget = std::min<uint32_t>(hwCap, baseBudget + scaleBias);

            std::size_t processedDelta = 0;
            {
                const auto processedNow = pq->processed();
                if (processedNow >= previousPostProcessed_) {
                    processedDelta = processedNow - previousPostProcessed_;
                } else {
                    processedDelta = processedNow;
                }
                previousPostProcessed_ = processedNow;
            }

            std::size_t waitingRequests = 0;
            std::uint64_t waitMicrosDelta = 0;
            std::size_t timeoutDelta = 0;
            std::size_t failedDelta = 0;

            if (auto writePool = sm_->getWriteConnectionPool()) {
                const auto stats = writePool->getStats();
                waitingRequests += stats.waitingRequests;
                waitMicrosDelta += (stats.totalWaitMicros >= previousWriteWaitMicros_)
                                       ? (stats.totalWaitMicros - previousWriteWaitMicros_)
                                       : stats.totalWaitMicros;
                timeoutDelta += (stats.timeoutCount >= previousWriteTimeoutCount_)
                                    ? (stats.timeoutCount - previousWriteTimeoutCount_)
                                    : stats.timeoutCount;
                failedDelta += (stats.failedAcquisitions >= previousWriteFailedAcquisitions_)
                                   ? (stats.failedAcquisitions - previousWriteFailedAcquisitions_)
                                   : stats.failedAcquisitions;
                previousWriteWaitMicros_ = stats.totalWaitMicros;
                previousWriteTimeoutCount_ = stats.timeoutCount;
                previousWriteFailedAcquisitions_ = stats.failedAcquisitions;
            }

            if (auto readPool = sm_->getReadConnectionPool()) {
                const auto stats = readPool->getStats();
                waitingRequests += stats.waitingRequests;
                waitMicrosDelta += (stats.totalWaitMicros >= previousReadWaitMicros_)
                                       ? (stats.totalWaitMicros - previousReadWaitMicros_)
                                       : stats.totalWaitMicros;
                timeoutDelta += (stats.timeoutCount >= previousReadTimeoutCount_)
                                    ? (stats.timeoutCount - previousReadTimeoutCount_)
                                    : stats.timeoutCount;
                failedDelta += (stats.failedAcquisitions >= previousReadFailedAcquisitions_)
                                   ? (stats.failedAcquisitions - previousReadFailedAcquisitions_)
                                   : stats.failedAcquisitions;
                previousReadWaitMicros_ = stats.totalWaitMicros;
                previousReadTimeoutCount_ = stats.timeoutCount;
                previousReadFailedAcquisitions_ = stats.failedAcquisitions;
            }

            const bool healthyWindow =
                (waitingRequests == 0 && waitMicrosDelta <= 1000 && timeoutDelta == 0 &&
                 failedDelta == 0 && processedDelta >= 4);
            contentionHealthyTicks_ =
                healthyWindow ? std::min<std::uint32_t>(contentionHealthyTicks_ + 1, 1000u) : 0;

            const int32_t contentionAdjust = computeContentionBudgetAdjustment(
                waitingRequests, waitMicrosDelta, timeoutDelta, failedDelta, processedDelta,
                contentionHealthyTicks_);
            if (contentionAdjust < 0) {
                const uint32_t drop = static_cast<uint32_t>(-contentionAdjust);
                totalBudget = (totalBudget > 2u) ? std::max<uint32_t>(2u, totalBudget - drop) : 2u;
                contentionHealthyTicks_ = 0;
            } else if (contentionAdjust > 0) {
                totalBudget = std::min<uint32_t>(
                    hwCap, totalBudget + static_cast<uint32_t>(contentionAdjust));
                contentionHealthyTicks_ = 0;
            }

            const uint64_t dbLockErrors = TuneAdvisor::getAndResetDbLockErrors();
            if (state_ != nullptr && dbLockErrors > 0) {
                state_->stats.dbLockErrors.fetch_add(dbLockErrors, std::memory_order_relaxed);
            }
            const uint32_t lockThreshold = TuneAdvisor::dbLockErrorThreshold();

            auto budget = TuneAdvisor::postIngestBudgetAll(/*includeDynamicCaps=*/true);
            uint32_t extractionTarget = budget.extraction;
            uint32_t kgTarget = budget.kg;
            uint32_t symbolTarget = budget.symbol;
            uint32_t entityTarget = budget.entity;
            uint32_t titleTarget = budget.title;
            uint32_t embedTarget = budget.embed;
            uint32_t embedFloor = 0;

            // Keep embed fan-out responsive to backlog growth, especially during model warmup
            // and bursty ingestion where job-depth can lag document-depth.
            if (embedQueued >= 128) {
                embedFloor = 2;
            }
            if (embedQueued >= 512) {
                embedFloor = 4;
            }
            if (embedQueued >= 1024) {
                embedFloor = 6;
            }
            if (embedDroppedDelta > 0) {
                embedFloor = std::max<uint32_t>(embedFloor, 4u);
            }
            if (queuedItems >= 512 && embedQueued >= 128) {
                embedFloor = std::max<uint32_t>(embedFloor, 4u);
            }

            uint32_t kgFloor = 0;
            if (kgQueued >= 32) {
                kgFloor = 4;
            }
            if (kgQueued >= 128) {
                kgFloor = 6;
            }
            if (kgQueued >= 512) {
                kgFloor = 8;
            }

            uint32_t titleFloor = 0;
            if (titleQueued >= 16) {
                titleFloor = 2;
            }
            if (titleQueued >= 64) {
                titleFloor = 4;
            }

            // Override with gradient limiter values if enabled
            if (TuneAdvisor::enableGradientLimiters()) {
                const auto budget = TuneAdvisor::postIngestBudgetAll(/*includeDynamicCaps=*/true);
                auto refreshLimiterMax = [](GradientLimiter* lim, uint32_t cap) {
                    if (lim && cap > 0)
                        lim->setMaxLimit(static_cast<double>(cap));
                };
                refreshLimiterMax(pq->extractionLimiter(), budget.extraction);
                refreshLimiterMax(pq->kgLimiter(), budget.kg);
                refreshLimiterMax(pq->symbolLimiter(), budget.symbol);
                refreshLimiterMax(pq->entityLimiter(), budget.entity);
                refreshLimiterMax(pq->titleLimiter(), budget.title);

                // Propagate governor pressure to limiters before reading
                const auto pressureLevel = yams::features::to_underlying(govSnap.level);
                auto applyPressureToLimiter = [pressureLevel](GradientLimiter* lim) {
                    if (lim)
                        lim->applyPressure(pressureLevel);
                };
                applyPressureToLimiter(pq->extractionLimiter());
                applyPressureToLimiter(pq->kgLimiter());
                applyPressureToLimiter(pq->symbolLimiter());
                applyPressureToLimiter(pq->entityLimiter());
                applyPressureToLimiter(pq->titleLimiter());

                if (auto* extractionLimiter = pq->extractionLimiter()) {
                    extractionTarget = extractionLimiter->effectiveLimit();
                }
                if (auto* kgLimiter = pq->kgLimiter()) {
                    kgTarget = kgLimiter->effectiveLimit();
                }
                if (auto* symbolLimiter = pq->symbolLimiter()) {
                    symbolTarget = symbolLimiter->effectiveLimit();
                }
                if (auto* entityLimiter = pq->entityLimiter()) {
                    entityTarget = entityLimiter->effectiveLimit();
                }
                if (auto* titleLimiter = pq->titleLimiter()) {
                    titleTarget = titleLimiter->effectiveLimit();
                }
                // Embed limiter is not currently driven by embed job RTT/completions, so
                // keep embed target derived from budget/governor instead of stale limiter state.
            }

            if (dbLockErrors > static_cast<std::uint64_t>(lockThreshold) * 2ULL) {
                kgTarget = std::min<uint32_t>(kgTarget, 2);
                embedTarget = std::min<uint32_t>(embedTarget, 1);
                spdlog::debug("TuningManager: DB lock errors ({}) severe; KG/embed reduced",
                              dbLockErrors);
            } else if (dbLockErrors > lockThreshold) {
                kgTarget = std::min<uint32_t>(kgTarget, 4);
                embedTarget = std::min<uint32_t>(embedTarget, 2);
                spdlog::debug("TuningManager: DB lock errors ({}) > threshold; KG/embed reduced",
                              dbLockErrors);
            }

            const bool applyGovernorConcurrencyCaps =
                TuneAdvisor::enableResourceGovernor() &&
                govSnap.level >= ResourcePressureLevel::Critical;
            if (applyGovernorConcurrencyCaps) {
                extractionTarget = std::min(extractionTarget, governor.maxExtractionConcurrency());
                kgTarget = std::min(kgTarget, governor.maxKgConcurrency());
                // PBI-081 Phase 3: governor owns a single shared enrich budget.
                // Symbol+entity+title collectively must not exceed enrichCap.
                const uint32_t enrichCap = governor.maxEnrichConcurrency();
                const uint32_t enrichSum = symbolTarget + entityTarget + titleTarget;
                if (enrichSum > enrichCap && enrichSum > 0) {
                    // Scale each sub-stage proportionally to fit within the shared cap.
                    const double scale =
                        static_cast<double>(enrichCap) / static_cast<double>(enrichSum);
                    symbolTarget = static_cast<uint32_t>(symbolTarget * scale);
                    entityTarget = static_cast<uint32_t>(entityTarget * scale);
                    // Title gets the remainder to avoid rounding loss.
                    titleTarget = enrichCap - symbolTarget - entityTarget;
                }
                const uint32_t embedCap = governor.maxEmbedConcurrency();
                embedTarget = std::min(embedCap, std::max(embedTarget, embedFloor));
            } else {
                embedTarget = std::max(embedTarget, embedFloor);
            }

            // Reconcile per-stage targets to the total budget to avoid oversubscription.
            {
                const uint32_t activeMask = TuneAdvisor::postIngestStageActiveMask();
                auto applyActiveMask = [&](uint32_t bit, uint32_t& target) {
                    if ((activeMask & bit) == 0u) {
                        target = 0;
                    }
                };
                applyActiveMask(1u << 0u, extractionTarget);
                applyActiveMask(1u << 1u, kgTarget);
                applyActiveMask(1u << 2u, symbolTarget);
                applyActiveMask(1u << 3u, entityTarget);
                applyActiveMask(1u << 4u, titleTarget);
                applyActiveMask(1u << 5u, embedTarget);
                const bool daemonIdle =
                    (activeNonHealthRequests == 0) && (workerQueued == 0) && (muxQueuedBytes == 0);
                const bool postIngestBusy = (queuedItems > 0) || (currentInFlight > 0) ||
                                            (kgQueued > 0) || (symbolQueued > 0) ||
                                            (entityQueued > 0) || (titleQueued > 0) ||
                                            (embedQueued > 0) || (embedInFlight > 0);
                const bool allowZeroTargets =
                    shouldAllowZeroPostIngestTargets(daemonIdle, postIngestBusy);

                const std::array<bool, 6> stageAllowed = {
                    (activeMask & (1u << 0u)) != 0u, (activeMask & (1u << 1u)) != 0u,
                    (activeMask & (1u << 2u)) != 0u, (activeMask & (1u << 3u)) != 0u,
                    (activeMask & (1u << 4u)) != 0u, (activeMask & (1u << 5u)) != 0u,
                };

                const uint32_t minExtraction =
                    (totalBudget >= 1 && stageAllowed[0] && !allowZeroTargets) ? 1u : 0u;
                const uint32_t minKg =
                    (stageAllowed[1] && !allowZeroTargets) ? std::max(kgFloor, 1u) : 0u;
                const uint32_t minSymbol = (stageAllowed[2] && !allowZeroTargets) ? 1u : 0u;
                const uint32_t minEntity = (stageAllowed[3] && !allowZeroTargets) ? 1u : 0u;
                const uint32_t minTitle =
                    (stageAllowed[4] && !allowZeroTargets) ? std::max(titleFloor, 1u) : 0u;
                const uint32_t minEmbed =
                    (stageAllowed[5] && !allowZeroTargets) ? std::max(embedFloor, 1u) : 0u;

                if (minExtraction > 0) {
                    extractionTarget = std::max(extractionTarget, minExtraction);
                }
                if (minKg > 0) {
                    kgTarget = std::max(kgTarget, minKg);
                }
                if (minSymbol > 0) {
                    symbolTarget = std::max(symbolTarget, minSymbol);
                }
                if (minEntity > 0) {
                    entityTarget = std::max(entityTarget, minEntity);
                }
                if (minTitle > 0) {
                    titleTarget = std::max(titleTarget, minTitle);
                }
                if (minEmbed > 0) {
                    embedTarget = std::max(embedTarget, minEmbed);
                }

                auto sumTargets = [&]() {
                    return extractionTarget + kgTarget + symbolTarget + entityTarget + titleTarget +
                           embedTarget;
                };

                uint32_t totalTarget = sumTargets();
                if (totalTarget > totalBudget) {
                    struct StageRef {
                        uint32_t* value;
                        uint32_t minValue;
                    };
                    std::array<StageRef, 6> reduceOrder = {
                        StageRef{&entityTarget, minEntity},
                        StageRef{&titleTarget, minTitle},
                        StageRef{&symbolTarget, minSymbol},
                        StageRef{&kgTarget, minKg},
                        StageRef{&extractionTarget, minExtraction},
                        StageRef{&embedTarget, minEmbed}};

                    while (totalTarget > totalBudget) {
                        bool progressed = false;
                        for (auto& stage : reduceOrder) {
                            if (*stage.value == 0 || *stage.value <= stage.minValue) {
                                continue;
                            }
                            *stage.value -= 1;
                            totalTarget -= 1;
                            progressed = true;
                            if (totalTarget <= totalBudget) {
                                break;
                            }
                        }
                        if (!progressed) {
                            break;
                        }
                    }
                }

                // Fill any slack directly to the most backlogged active stages.
                {
                    auto chooseMostBacklogged = [&]() -> int {
                        std::array<std::size_t, 6> depths = {queuedItems,  kgQueued,
                                                             symbolQueued, entityQueued,
                                                             titleQueued,  embedQueued};
                        int best = -1;
                        std::size_t bestDepth = 0;
                        for (std::size_t i = 0; i < depths.size(); ++i) {
                            if (!stageAllowed[i]) {
                                continue;
                            }
                            if (depths[i] > bestDepth) {
                                bestDepth = depths[i];
                                best = static_cast<int>(i);
                            }
                        }
                        return best;
                    };

                    uint32_t totalTarget = sumTargets();
                    while (totalTarget < totalBudget) {
                        const int idx = chooseMostBacklogged();
                        if (idx < 0) {
                            break;
                        }
                        switch (idx) {
                            case 0:
                                ++extractionTarget;
                                break;
                            case 1:
                                ++kgTarget;
                                break;
                            case 2:
                                ++symbolTarget;
                                break;
                            case 3:
                                ++entityTarget;
                                break;
                            case 4:
                                ++titleTarget;
                                break;
                            case 5:
                                ++embedTarget;
                                break;
                            default:
                                break;
                        }
                        ++totalTarget;
                    }
                }

                // Dynamic stage-agnostic rebalance by queue pressure.
                std::array<uint32_t, 6> stageTargets = {extractionTarget, kgTarget,    symbolTarget,
                                                        entityTarget,     titleTarget, embedTarget};
                std::array<uint32_t, 6> stageFloors = {minExtraction, minKg,    minSymbol,
                                                       minEntity,     minTitle, minEmbed};
                std::array<std::size_t, 6> queueDepths = {queuedItems,  kgQueued,    symbolQueued,
                                                          entityQueued, titleQueued, embedQueued};
                rebalanceTargetsByQueue(stageTargets, stageFloors, queueDepths, stageAllowed);
                extractionTarget = stageTargets[0];
                kgTarget = stageTargets[1];
                symbolTarget = stageTargets[2];
                entityTarget = stageTargets[3];
                titleTarget = stageTargets[4];
                embedTarget = stageTargets[5];
            }

            const auto currentPressure = yams::features::to_underlying(govSnap.level);
            if (currentPressure < previousPressureLevel_) {
                // Pressure dropped — clear all DynamicCaps to let base budget through
                TuneAdvisor::beginDynamicCapWrite();
                TuneAdvisor::setPostExtractionConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::setPostKgConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::setPostSymbolConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::setPostEntityConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::setPostTitleConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::setPostEmbedConcurrentDynamicCap(UINT32_MAX);
                TuneAdvisor::endDynamicCapWrite();
            }
            previousPressureLevel_ = currentPressure;

            // Inactive stages: write UINT32_MAX (no cap) so the live mask in
            // postIngestBudgetedConcurrency is the sole gate; avoids a stale-tick
            // window where a newly-active stage stays capped at 0 until next tick.
            const uint32_t maskNow = TuneAdvisor::postIngestStageActiveMask();
            auto capForStage = [&](uint32_t bit, uint32_t computedTarget) -> uint32_t {
                return ((maskNow & bit) == 0u) ? UINT32_MAX : computedTarget;
            };
            TuneAdvisor::beginDynamicCapWrite();
            TuneAdvisor::setPostExtractionConcurrentDynamicCap(
                capForStage(1u << 0u, extractionTarget));
            TuneAdvisor::setPostKgConcurrentDynamicCap(capForStage(1u << 1u, kgTarget));
            TuneAdvisor::setPostSymbolConcurrentDynamicCap(capForStage(1u << 2u, symbolTarget));
            TuneAdvisor::setPostEntityConcurrentDynamicCap(capForStage(1u << 3u, entityTarget));
            TuneAdvisor::setPostTitleConcurrentDynamicCap(capForStage(1u << 4u, titleTarget));
            TuneAdvisor::setPostEmbedConcurrentDynamicCap(capForStage(1u << 5u, embedTarget));
            TuneAdvisor::endDynamicCapWrite();

            // Align EmbeddingGenerator global gate with governor caps
            uint32_t baseEmbedGuard = TuneAdvisor::embedMaxConcurrencyBase();
            uint32_t desiredEmbedGuard = baseEmbedGuard;
            if (applyGovernorConcurrencyCaps) {
                desiredEmbedGuard = std::min(desiredEmbedGuard, governor.maxEmbedConcurrency());
            }
            if (desiredEmbedGuard < baseEmbedGuard) {
                TuneAdvisor::setEmbedMaxConcurrencyDynamicCap(desiredEmbedGuard);
            } else {
                TuneAdvisor::setEmbedMaxConcurrencyDynamicCap(0);
            }

#if defined(TRACY_ENABLE)
            TracyPlot("post.queued", static_cast<double>(queuedItems));
            TracyPlot("post.inflight", static_cast<double>(currentInFlight));
            TracyPlot("post.extraction.limit", static_cast<double>(extractionTarget));
            TracyPlot("post.kg.limit", static_cast<double>(kgTarget));
            TracyPlot("post.embed.limit", static_cast<double>(embedTarget));
            TracyPlot("post.embed.queued", static_cast<double>(embedQueued));
            TracyPlot("post.embed.inflight", static_cast<double>(embedInFlight));
            TracyPlot("post.embed.dropped_delta", static_cast<double>(embedDroppedDelta));
            TracyPlot("db.lock_errors_window", static_cast<double>(dbLockErrors));
#endif
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Post-ingest dynamic scaling failed", e);
    } catch (...) {
        logIgnoredTuningException("Post-ingest dynamic scaling failed");
    }
}

std::size_t TuningManager::tunePoolsAndConnections(ResourceGovernor& governor,
                                                   const TickMetrics& metrics) {
    const std::uint64_t activeConns = metrics.activeConns;
    const std::uint64_t muxQueuedBytes = metrics.muxQueuedBytes;

    // Writer budget observability: ensure a non-zero budget is published
    std::size_t writerBudget = TuneAdvisor::serverWriterBudgetBytesPerTurn();
    if (writerBudget == 0)
        writerBudget = TuneAdvisor::writerBudgetBytesPerTurn();
    if (writerBudget > 0) {
        if (setWriterBudget_) {
            try {
                setWriterBudget_(writerBudget);
            } catch (const std::exception& e) {
                logIgnoredTuningException("Writer budget hook failed", e);
            } catch (...) {
                logIgnoredTuningException("Writer budget hook failed");
            }
        } else {
            MuxMetricsRegistry::instance().setWriterBudget(writerBudget);
        }
    }

    // Dynamic pool resizing based on load and pressure
    // Adjust pool sizes to match demand while respecting ResourceGovernor limits
    try {
        auto ipcStats = governor.poolStats("ipc");
        auto ioStats = governor.poolStats("ipc_io");

        // Calculate pool utilization (active / current size)
        double ipcUtil = (ipcStats.current_size > 0)
                             ? static_cast<double>(activeConns) / ipcStats.current_size
                             : 0.0;
        double ioUtil = (ioStats.current_size > 0)
                            ? static_cast<double>(muxQueuedBytes) / ioStats.current_size
                            : 0.0;

        // Hysteresis: only resize if utilization has been high/low for multiple ticks
        // NOTE: These are member variables (not static locals) so they reset on stop/start.
        // See ipcHighTicks_, ipcLowTicks_, ioHighTicks_, ioLowTicks_ in TuningManager.h
        const double highThreshold = 0.80;  // Grow when >80% utilized
        const double lowThreshold = 0.20;   // Shrink when <20% utilized
        const uint32_t hysteresisTicks = 3; // Require 3 consecutive ticks
        const int32_t scaleStep = static_cast<int32_t>(TuneAdvisor::poolScaleStep());

        resizeGovernorPool(governor,
                           PoolResizePolicy{
                               .poolName = "ipc",
                               .logLabel = "IPC",
                               .minSize = static_cast<int32_t>(TuneAdvisor::poolMinSizeIpc()),
                               .maxSize = static_cast<int32_t>(TuneAdvisor::poolMaxSizeIpc()),
                               .scaleStep = scaleStep,
                               .highThreshold = highThreshold,
                               .lowThreshold = lowThreshold,
                               .hysteresisTicks = hysteresisTicks,
                           },
                           ipcStats.current_size, ipcUtil, ipcHighTicks_, ipcLowTicks_);

        resizeGovernorPool(governor,
                           PoolResizePolicy{
                               .poolName = "ipc_io",
                               .logLabel = "IO",
                               .minSize = static_cast<int32_t>(TuneAdvisor::poolMinSizeIpcIo()),
                               .maxSize = static_cast<int32_t>(TuneAdvisor::poolMaxSizeIpcIo()),
                               .scaleStep = scaleStep,
                               .highThreshold = highThreshold,
                               .lowThreshold = lowThreshold,
                               .hysteresisTicks = hysteresisTicks,
                           },
                           ioStats.current_size, ioUtil, ioHighTicks_, ioLowTicks_);
    } catch (const std::exception& e) {
        logIgnoredTuningException("Dynamic pool resizing failed", e);
    } catch (...) {
        logIgnoredTuningException("Dynamic pool resizing failed");
    }

    // Dynamic connection slot resizing based on utilization (PBI-085)
    // Uses same hysteresis pattern as IPC/IO pools for consistency
    try {
        if (setConnectionSlots_ && state_) {
            // NOTE: slotHighTicks_/slotLowTicks_ are member variables (not static locals)
            // so they reset on stop/start. See TuningManager.h

            const size_t activeConns = state_->stats.activeConnections.load();
            const size_t maxConns = state_->stats.maxConnections.load(std::memory_order_relaxed);
            const size_t freeSlots =
                state_->stats.connectionSlotsFree.load(std::memory_order_relaxed);
            const uint64_t acceptCapacityDelays =
                state_->stats.acceptCapacityDelays.load(std::memory_order_relaxed);
            const uint64_t forcedCloseCount =
                state_->stats.forcedCloseCount.load(std::memory_order_relaxed);
            const uint64_t acceptCapacityDelayDelta =
                (acceptCapacityDelays >= previousAcceptCapacityDelays_)
                    ? (acceptCapacityDelays - previousAcceptCapacityDelays_)
                    : acceptCapacityDelays;
            const uint64_t forcedCloseDelta = (forcedCloseCount >= previousForcedCloseCount_)
                                                  ? (forcedCloseCount - previousForcedCloseCount_)
                                                  : forcedCloseCount;
            previousAcceptCapacityDelays_ = acceptCapacityDelays;
            previousForcedCloseCount_ = forcedCloseCount;
            if (maxConns > 0) {
                double util = static_cast<double>(activeConns) / static_cast<double>(maxConns);

                const double highThreshold = 0.80;  // Grow when >80% utilized
                const double lowThreshold = 0.20;   // Shrink when <20% utilized
                const uint32_t hysteresisTicks = 3; // Require 3 consecutive ticks
                const uint32_t scaleStep = TuneAdvisor::connectionSlotsScaleStep();
                const uint32_t minSlots = TuneAdvisor::connectionSlotsMin();
                const uint32_t maxSlots = TuneAdvisor::connectionSlotsMax();
                const bool saturated = freeSlots == 0 && activeConns >= maxConns;
                const bool shouldGrow = util > highThreshold || saturated;

                if (shouldGrow) {
                    slotHighTicks_++;
                    slotLowTicks_ = 0;
                    if (slotHighTicks_ >= hysteresisTicks) {
                        uint32_t target = static_cast<uint32_t>(maxConns) + scaleStep;
                        // Gate through ResourceGovernor
                        if (TuneAdvisor::enableResourceGovernor() &&
                            !governor.canScaleUp("conn_slots", scaleStep)) {
                            target = static_cast<uint32_t>(maxConns); // Don't grow
                        }
                        target = std::min(target, maxSlots);
                        if (target > maxConns) {
                            setConnectionSlots_(target);
                            spdlog::debug("TuningManager: connection slots grown from {} to {} "
                                          "(util={:.1f}%, active={}, free={}, "
                                          "accept_delay_delta={}, forced_close_delta={})",
                                          maxConns, target, util * 100.0, activeConns, freeSlots,
                                          acceptCapacityDelayDelta, forcedCloseDelta);
                        }
                        slotHighTicks_ = 0;
                    }
                } else if (util < lowThreshold) {
                    // Allow shrink at idle as well as under light load so temporary growth
                    // converges back to the configured floor after contention subsides.
                    slotLowTicks_++;
                    slotHighTicks_ = 0;
                    if (slotLowTicks_ >= hysteresisTicks) {
                        uint32_t target = (maxConns > scaleStep)
                                              ? static_cast<uint32_t>(maxConns - scaleStep)
                                              : static_cast<uint32_t>(maxConns);
                        target = std::max(target, minSlots);
                        if (target < maxConns) {
                            setConnectionSlots_(target);
                            spdlog::debug("TuningManager: connection slots shrunk from {} to {} "
                                          "(util={:.1f}%, active={})",
                                          maxConns, target, util * 100.0, activeConns);
                        }
                        slotLowTicks_ = 0;
                    }
                } else {
                    // Reset hysteresis when in middle range
                    slotHighTicks_ = 0;
                    slotLowTicks_ = 0;
                }
            }
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Connection slot resizing failed", e);
    } catch (...) {
        logIgnoredTuningException("Connection slot resizing failed");
    }

    return writerBudget;
}

void TuningManager::publishMetricsAndRunMaintenance(ResourceGovernor& governor,
                                                    const ResourceSnapshot& govSnap,
                                                    const TickMetrics& metrics,
                                                    std::size_t writerBudget) {
    const std::uint64_t activeConns = metrics.activeConns;
    const std::uint64_t activeNonHealthRequests = metrics.activeNonHealthRequests;
    const std::uint64_t muxQueuedBytes = metrics.muxQueuedBytes;
    const bool daemonIdle = metrics.daemonIdle;

    // Expose pool sizes and writer budget to FSM metrics for downstream visibility
    try {
        auto ipcStats = governor.poolStats("ipc");
        auto ioStats = governor.poolStats("ipc_io");
        FsmMetricsRegistry::instance().setIpcPoolSize(ipcStats.current_size);
        FsmMetricsRegistry::instance().setIoPoolSize(ioStats.current_size);
        FsmMetricsRegistry::instance().setWriterBudgetBytes(writerBudget);
#if defined(TRACY_ENABLE)
        TracyPlot("pool.ipc.size", static_cast<double>(ipcStats.current_size));
        TracyPlot("pool.io.size", static_cast<double>(ioStats.current_size));
        TracyPlot("writer.budget.bytes", static_cast<double>(writerBudget));
        TracyPlot("active.conns", static_cast<double>(activeConns));
        TracyPlot("mux.queued.bytes", static_cast<double>(muxQueuedBytes));
#endif
    } catch (const std::exception& e) {
        logIgnoredTuningException("FSM metrics publish failed", e);
    } catch (...) {
        logIgnoredTuningException("FSM metrics publish failed");
    }

    // Publish a precomputed tuning snapshot for hot-path consumers
    try {
        auto s = std::make_shared<TuningSnapshot>();
        (void)TuneAdvisor::readConfiguredOverridesSnapshot([&] {
            s->workerPollMs = TuneAdvisor::workerPollMs();
            s->backpressureReadPauseMs = TuneAdvisor::backpressureReadPauseMs();
            s->daemonIdle = daemonIdle;
            s->idleCpuPct = TuneAdvisor::idleCpuThresholdPercent();
            s->idleMuxLowBytes = TuneAdvisor::idleMuxLowBytes();
            s->idleShrinkHoldMs = TuneAdvisor::idleShrinkHoldMs();
            s->poolScaleStep = TuneAdvisor::poolScaleStep();
            s->poolCooldownMs = TuneAdvisor::poolCooldownMs();
            s->poolIpcMin = TuneAdvisor::poolMinSizeIpc();
            s->poolIpcMax = TuneAdvisor::poolMaxSizeIpc();
            s->poolIoMin = TuneAdvisor::poolMinSizeIpcIo();
            s->poolIoMax = TuneAdvisor::poolMaxSizeIpcIo();
            s->writerBudgetBytesPerTurn = writerBudget;

            s->serverMaxInflightPerConn = TuneAdvisor::serverMaxInflightPerConn();
            s->serverQueueFramesCap = TuneAdvisor::serverQueueFramesCap();
            s->serverQueueBytesCap = TuneAdvisor::serverQueueBytesCap();
            s->serverWriterBudgetBytesPerTurn = TuneAdvisor::serverWriterBudgetBytesPerTurn();
            s->serverWriterBudgetMaxBytesPerTurn = TuneAdvisor::serverWriterBudgetMaxBytesPerTurn();
            return true;
        });

        const auto repairBacklog = state_->stats.repairQueueDepth.load(std::memory_order_relaxed);
        const auto holdHints = computeRepairHoldHints(govSnap.level, repairBacklog);
        s->repairDegradeHoldMs = holdHints.degradeHoldMs;
        s->repairReadyHoldMs = holdHints.readyHoldMs;

        TuningSnapshotRegistry::instance().set(std::move(s));
    } catch (const std::exception& e) {
        logIgnoredTuningException("Tuning snapshot publish failed", e);
    } catch (...) {
        logIgnoredTuningException("Tuning snapshot publish failed");
    }

    try {
        if (setRepair_) {
            using clock = std::chrono::steady_clock;
            auto now = clock::now();
            const uint32_t busyThresh = TuneAdvisor::repairBusyRequestThreshold();
            const bool isBusy = (activeNonHealthRequests >= busyThresh);
            updateRepairHysteresis(isBusy, now, repairBusySince_, repairReadySince_);
            const uint32_t degradeHold = TuneAdvisor::repairDegradeHoldMs();
            const uint32_t readyHold = TuneAdvisor::repairReadyHoldMs();
            const bool busyHeld =
                isBusy && repairBusySince_.time_since_epoch().count() != 0 &&
                std::chrono::duration_cast<std::chrono::milliseconds>(now - repairBusySince_)
                        .count() >= degradeHold;
            [[maybe_unused]] const bool idleHeld =
                !isBusy && repairReadySince_.time_since_epoch().count() != 0 &&
                std::chrono::duration_cast<std::chrono::milliseconds>(now - repairReadySince_)
                        .count() >= readyHold;

            uint32_t tokens = TuneAdvisor::repairTokensIdle();
            if (busyHeld) {
                // Under Critical/Emergency pressure the governor has already
                // paused stages and blocked admission; halt repair entirely.
                if (govSnap.level >= ResourcePressureLevel::Critical) {
                    tokens = 0;
                } else {
                    tokens = TuneAdvisor::repairTokensBusy();
                }
            }
            uint32_t batch = TuneAdvisor::repairMaxBatch();

            // Under Warning pressure, reduce batch size to slow repair throughput
            // proportionally, giving more bus capacity to the ingestion pipeline.
            if (govSnap.level >= ResourcePressureLevel::Warning && batch > 1) {
                batch = std::max<uint32_t>(1, batch / 2);
            }

            // Rate limiting: cap batches per second; if exceeded, force tokens=0 this window
            uint32_t maxPerSec = TuneAdvisor::repairMaxBatchesPerSec();
            if (maxPerSec > 0) {
                uint64_t curBatches = 0;
                try {
                    curBatches = state_->stats.repairBatchesAttempted.load();
                } catch (const std::exception& e) {
                    logIgnoredTuningException("Repair batch counter read failed", e);
                } catch (...) {
                    logIgnoredTuningException("Repair batch counter read failed");
                }
                if (repairRateWindowStart_.time_since_epoch().count() == 0) {
                    repairRateWindowStart_ = now;
                    repairBatchesAtWindowStart_ = curBatches;
                } else {
                    auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                         now - repairRateWindowStart_)
                                         .count();
                    auto produced = (curBatches >= repairBatchesAtWindowStart_)
                                        ? (curBatches - repairBatchesAtWindowStart_)
                                        : 0;
                    if (elapsedMs < 1000) {
                        if (produced >= maxPerSec)
                            tokens = 0;
                    } else {
                        repairRateWindowStart_ = now;
                        repairBatchesAtWindowStart_ = curBatches;
                    }
                }
            }

            setRepair_(tokens, batch);
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Repair tuning failed", e);
    } catch (...) {
        logIgnoredTuningException("Repair tuning failed");
    }

    // Idle model maintenance: unload models that have been idle past their timeout
    // This runs via evict_under_pressure(0.0) which triggers performMaintenance()
    // Thresholds are profile-aware: Efficient runs more often, Aggressive only when truly idle
    try {
        if (sm_) {
            auto searchMetrics = sm_->getSearchLoadMetrics();
            std::size_t postIngestQueued = 0;
            std::size_t currentInFlight = 0;
            std::size_t embedQueued = 0;
            std::size_t embedInFlight = 0;
            if (auto pq = sm_->getPostIngestQueue()) {
                postIngestQueued = pq->size();
                currentInFlight = pq->totalInFlight();
            }
            embedQueued = sm_->getEmbeddingQueuedJobs();
            embedInFlight = sm_->getEmbeddingInFlightJobs();

            // Profile-aware thresholds: Efficient=permissive, Balanced=moderate, Aggressive=strict
            const uint32_t connThresh = TuneAdvisor::modelMaintenanceConnThreshold();
            const uint32_t searchThresh = TuneAdvisor::modelMaintenanceSearchThreshold();
            const uint32_t queueThresh = TuneAdvisor::modelMaintenanceQueueThreshold();

            bool canDoMaintenance = (activeConns <= connThresh) &&
                                    (searchMetrics.active <= searchThresh) &&
                                    (postIngestQueued <= queueThresh) && (currentInFlight == 0) &&
                                    (embedQueued == 0) && (embedInFlight == 0);

            if (canDoMaintenance) {
                if (auto provider = sm_->getModelProvider()) {
                    provider->releaseUnusedResources();
                }
            } else {
                spdlog::debug("[TuningManager] Skip model maintenance: conns={} search_active={} "
                              "post_q={} post_inflight={} embed_q={} embed_inflight={}",
                              activeConns, searchMetrics.active, postIngestQueued, currentInFlight,
                              embedQueued, embedInFlight);
            }
        }
    } catch (const std::exception& e) {
        logIgnoredTuningException("Model maintenance check failed", e);
    } catch (...) {
        logIgnoredTuningException("Model maintenance check failed");
    }

    if (daemonIdle) {
        static std::atomic<std::int64_t> sLastReleaseAtMs{0};
        constexpr std::int64_t kMinReleaseIntervalMs = 30'000;
        const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now().time_since_epoch())
                               .count();
        std::int64_t last = sLastReleaseAtMs.load(std::memory_order_relaxed);
        if (nowMs - last >= kMinReleaseIntervalMs &&
            sLastReleaseAtMs.compare_exchange_strong(last, nowMs, std::memory_order_acq_rel)) {
            if (sm_) {
                try {
                    if (auto repo = sm_->getMetadataRepo()) {
                        (void)repo->releaseIdleMemory();
                    }
                    if (auto vdb = sm_->getVectorDatabase()) {
                        (void)vdb->releaseIdleMemory();
                    }
                    if (auto store = sm_->getContentStore()) {
                        store->releaseIdleMemory();
                    }
                } catch (const std::exception& e) {
                    logIgnoredTuningException("Idle SQLite memory release failed", e);
                } catch (...) {
                    logIgnoredTuningException("Idle SQLite memory release failed");
                }
            }
            releaseFreedSlabsToOs();
        }
    }
}

} // namespace yams::daemon
