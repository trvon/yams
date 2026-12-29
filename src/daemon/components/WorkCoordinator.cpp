// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2025 YAMS Project Contributors
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

#include "yams/daemon/components/WorkCoordinator.h"

#include <spdlog/spdlog.h>
#include <yams/core/assert.hpp>
#include <yams/core/thread_name.h>
#include <yams/daemon/components/TuneAdvisor.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <new>
#include <stdexcept>

namespace yams::daemon {
namespace {

uint64_t steadyNowNs() noexcept {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count());
}

#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr std::size_t kWorkerSlotCacheLineBytes = 128;
#elif defined(__cpp_lib_hardware_interference_size)
inline constexpr std::size_t kWorkerSlotCacheLineBytes =
    std::hardware_destructive_interference_size;
#else
inline constexpr std::size_t kWorkerSlotCacheLineBytes = 64;
#endif

struct alignas(kWorkerSlotCacheLineBytes) WorkerJobSlot {
    std::atomic<const char*> name{nullptr};
    std::atomic<std::int64_t> startNs{0};
};

// The job slot of the WorkCoordinator worker running on this thread, if any.
thread_local WorkerJobSlot* tlsWorkerJobSlot = nullptr;

} // namespace

struct WorkCoordinator::JobSlots {
    explicit JobSlots(std::size_t count) : slots(count) {}
    std::vector<WorkerJobSlot> slots;
};

WorkCoordinator::JobScope::JobScope(const char* name) noexcept {
    auto* slot = tlsWorkerJobSlot;
    if (slot == nullptr) {
        return;
    }
    slot_ = slot;
    previousName_ = slot->name.load(std::memory_order_relaxed);
    previousStartNs_ = slot->startNs.load(std::memory_order_relaxed);
    slot->startNs.store(static_cast<std::int64_t>(steadyNowNs()), std::memory_order_relaxed);
    slot->name.store(name, std::memory_order_release);
}

WorkCoordinator::JobScope::~JobScope() {
    auto* slot = static_cast<WorkerJobSlot*>(slot_);
    if (slot == nullptr) {
        return;
    }
    slot->name.store(previousName_, std::memory_order_release);
    slot->startNs.store(previousStartNs_, std::memory_order_relaxed);
}

std::vector<WorkCoordinator::ActiveJob> WorkCoordinator::activeJobs() const {
    std::vector<ActiveJob> jobs;
    const auto slots = jobSlots_;
    if (!slots) {
        return jobs;
    }
    const auto nowNs = static_cast<std::int64_t>(steadyNowNs());
    for (std::size_t i = 0; i < slots->slots.size(); ++i) {
        const auto& slot = slots->slots[i];
        const char* name = slot.name.load(std::memory_order_acquire);
        if (name == nullptr) {
            continue;
        }
        const auto startNs = slot.startNs.load(std::memory_order_relaxed);
        const auto ageNs = nowNs > startNs ? nowNs - startNs : 0;
        jobs.push_back(ActiveJob{.workerIndex = i,
                                 .name = name,
                                 .age = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::nanoseconds(ageNs))});
    }
    return jobs;
}

struct WorkCoordinator::DetachedCancellationState {
    mutable std::mutex mutex;
    std::vector<DetachedCancellationRequest> requests;
};

/// Counts the cancellation handlers stop() posted that have not run yet. Shared with the posted
/// handlers, which may outlive stop() (and the coordinator) when their strand never frees up.
struct WorkCoordinator::DetachedCancellationDrain {
    explicit DetachedCancellationDrain(std::size_t count) : pending_(count) {}

    /// Records one handler run. Returns true for the last one.
    bool acknowledge() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (pending_ > 0) {
            --pending_;
        }
        const bool last = pending_ == 0;
        if (last) {
            cv_.notify_all();
        }
        return last;
    }

    /// Waits until every handler has run or `budget` elapses. Returns true when all ran.
    bool waitAll(std::chrono::milliseconds budget) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, budget, [this] { return pending_ == 0; });
    }

    std::size_t pending() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return pending_;
    }

private:
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::size_t pending_;
};

struct WorkCoordinator::ProgressProbeState {
    std::atomic<uint64_t> posted{0};
    std::atomic<uint64_t> completed{0};
    std::atomic<uint64_t> lastProgressAtNs{0};
    std::atomic<bool> inFlight{false};
};

WorkCoordinator::WorkCoordinator()
    : ioContext_(std::make_shared<boost::asio::io_context>()),
      progressProbeState_(std::make_shared<ProgressProbeState>()),
      highPriorityStrand_(ioContext_->get_executor()),
      normalPriorityStrand_(ioContext_->get_executor()),
      backgroundPriorityStrand_(ioContext_->get_executor()),
      detachedCancellationState_(std::make_shared<DetachedCancellationState>()) {
    spdlog::debug("[WorkCoordinator] Constructed (io_context created, not started)");
}

WorkCoordinator::~WorkCoordinator() {
    if (started_) {
        try {
            spdlog::debug("[WorkCoordinator] Destructor called with active threads, stopping...");
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        try {
            stop();
        } catch (...) {
            // A destructor must not throw. stop() may have thrown before releasing the work
            // guard, so stop the context here or the join below would wait forever.
            ioContext_->stop();
            workGuard_.reset();
        }

        // Ensure all worker threads are joined before destruction.
        // The destructor is never executed on a worker thread (the ServiceManager owns the
        // WorkCoordinator), so a full join is safe here.
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                try {
                    worker.join();
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Intentional best-effort path; keep the primary operation unaffected.
                }
            }
        }
        markStoppedBeforeClearingWorkers();
        workers_.clear();
    }
    try {
        spdlog::debug("[WorkCoordinator] Destroyed");
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
}

void WorkCoordinator::start(std::optional<std::size_t> numThreads) {
    YAMS_PRECONDITION(!started_, "WorkCoordinator must not be started twice");

    spdlog::debug("[WorkCoordinator] Starting worker thread pool...");

    // Create work guard to keep io_context alive
    workGuard_.emplace(boost::asio::make_work_guard(*ioContext_));
    spdlog::debug("[WorkCoordinator] Work guard created");

    // Determine thread count
    const std::size_t workerCount =
        numThreads.value_or(std::max<std::size_t>(1, TuneAdvisor::hardwareConcurrency()));

    workers_.reserve(workerCount);
    auto jobSlots = std::make_shared<JobSlots>(workerCount);
    jobSlots_ = jobSlots;
    {
        std::lock_guard<std::mutex> stateLock(workerStateMutex_);
        workerThreadIds_.assign(workerCount, std::thread::id{});
        workerRunStart_.assign(workerCount, std::chrono::steady_clock::time_point{});
        workerRunEnd_.assign(workerCount, std::chrono::steady_clock::time_point{});
        workerExited_.assign(workerCount, false);
        stopRequestedSet_ = false;
    }

    try {
        for (std::size_t i = 0; i < workerCount; ++i) {
            workers_.emplace_back([this, i, jobSlots]() {
                yams::setCurrentThreadName("yams-work-" + std::to_string(i));
                tlsWorkerJobSlot = &jobSlots->slots[i];
                {
                    std::lock_guard<std::mutex> stateLock(workerStateMutex_);
                    if (i < workerThreadIds_.size()) {
                        workerThreadIds_[i] = std::this_thread::get_id();
                    }
                    if (i < workerRunStart_.size()) {
                        workerRunStart_[i] = std::chrono::steady_clock::now();
                    }
                    if (i < workerExited_.size()) {
                        workerExited_[i] = false;
                    }
                }
                activeWorkers_.fetch_add(1, std::memory_order_release);
                try {
                    spdlog::trace("[WorkCoordinator] Worker {} starting io_context.run()", i);
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Intentional best-effort path; keep the primary operation unaffected.
                }
                for (;;) {
                    try {
                        ioContext_->run();
                        break;
                    } catch (const std::exception& e) {
                        try {
                            spdlog::error("[WorkCoordinator] Worker {} exception: {}", i, e.what());
                        } catch (...) { // NOLINT(bugprone-empty-catch)
                            // Intentional best-effort path; keep the primary operation unaffected.
                        }
                    } catch (...) {
                        try {
                            spdlog::error("[WorkCoordinator] Worker {} unknown exception", i);
                        } catch (...) { // NOLINT(bugprone-empty-catch)
                            // Intentional best-effort path; keep the primary operation unaffected.
                        }
                    }

                    if (ioContext_->stopped()) {
                        break;
                    }

                    try {
                        spdlog::debug("[WorkCoordinator] Worker {} restarting after exception", i);
                    } catch (...) { // NOLINT(bugprone-empty-catch)
                        // Intentional best-effort path; keep the primary operation unaffected.
                    }
                }
                try {
                    spdlog::trace("[WorkCoordinator] Worker {} exited io_context.run()", i);
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Intentional best-effort path; keep the primary operation unaffected.
                }
                {
                    std::lock_guard<std::mutex> stateLock(workerStateMutex_);
                    if (i < workerRunEnd_.size()) {
                        workerRunEnd_[i] = std::chrono::steady_clock::now();
                    }
                    if (i < workerExited_.size()) {
                        workerExited_[i] = true;
                    }
                }
                tlsWorkerJobSlot = nullptr;
                activeWorkers_.fetch_sub(1, std::memory_order_release);
                joinCV_.notify_all();
            });
        }
        workerCount_.store(workers_.size(), std::memory_order_release);
        started_.store(true, std::memory_order_release);
        requestProgressProbe();
        spdlog::info("[WorkCoordinator] Started with {} worker threads", workerCount);
    } catch (const std::exception& e) {
        // Cleanup on thread creation failure
        spdlog::error("[WorkCoordinator] Failed to spawn worker thread: {}", e.what());
        spdlog::debug("[WorkCoordinator] Cleaning up {} existing workers", workers_.size());

        ioContext_->stop();
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                try {
                    worker.join();
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Ignore join failures during cleanup
                }
            }
        }
        workers_.clear();
        workGuard_.reset();
        throw std::runtime_error(std::string("Failed to start WorkCoordinator: ") + e.what());
    }
}

void WorkCoordinator::stop(std::chrono::milliseconds cancelDrainBudget) {
    if (!started_) {
        try {
            spdlog::debug("[WorkCoordinator] stop() called but not started (no-op)");
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        return;
    }

    try {
        spdlog::debug("[WorkCoordinator] Stopping...");
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
    {
        std::lock_guard<std::mutex> stateLock(workerStateMutex_);
        stopRequestedAt_ = std::chrono::steady_clock::now();
        stopRequestedSet_ = true;
    }
    auto detachedCancellationRequests = snapshotDetachedCancellationRequests();
    if (detachedCancellationRequests.empty()) {
        ioContext_->stop();
    } else {
        auto drain =
            std::make_shared<DetachedCancellationDrain>(detachedCancellationRequests.size());
        // Weak: a handler stranded on a busy strand is destroyed with the io_context's queue; a
        // strong reference from inside that queue would keep the io_context alive forever.
        std::weak_ptr<boost::asio::io_context> ioContext = ioContext_;
        for (auto& request : detachedCancellationRequests) {
            boost::asio::post(request.executor,
                              [signal = std::move(request.signal), drain, ioContext]() {
                                  signal->emit(boost::asio::cancellation_type::all);
                                  if (drain->acknowledge()) {
                                      if (auto context = ioContext.lock()) {
                                          context->stop();
                                      }
                                  }
                              });
        }
        // Every strand with a suspended coroutine runs its handler almost at once; one that is
        // busy in synchronous work cannot. Do not let it hold the idle workers inside run().
        if (!drain->waitAll(cancelDrainBudget)) {
            logBusyDetachedStrands(drain->pending(), detachedCancellationRequests.size(),
                                   cancelDrainBudget);
            ioContext_->stop();
        }
    }
    workGuard_.reset();
    try {
        spdlog::info("[WorkCoordinator] Cancellation requested and work guard reset");
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
}

void WorkCoordinator::logBusyDetachedStrands(std::size_t pending, std::size_t posted,
                                             std::chrono::milliseconds budget) const noexcept {
    try {
        spdlog::warn("[WorkCoordinator] stop(): {} of {} detached coroutine(s) did not run their "
                     "cancellation within {}ms (strand busy in synchronous work); stopping the "
                     "io_context anyway. Busy workers keep running until their handler returns.",
                     pending, posted, budget.count());
        for (const auto& job : activeJobs()) {
            spdlog::warn("[WorkCoordinator] stop(): busy worker={} job={} job_age={}ms",
                         job.workerIndex, job.name, job.age.count());
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
}

void WorkCoordinator::join() {
    if (workers_.empty()) {
        try {
            spdlog::debug("[WorkCoordinator] join() called with no workers (no-op)");
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        return;
    }

    try {
        spdlog::debug("[WorkCoordinator] Joining {} worker threads...", workers_.size());
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
    for (auto& worker : workers_) {
        if (!worker.joinable()) {
            continue;
        }

        // If join() is called from one of the worker threads, do not attempt to
        // self-join, and leave thread cleanup to the WorkCoordinator destructor.
        if (worker.get_id() == std::this_thread::get_id()) {
            continue;
        }

        try {
            worker.join();
        } catch (const std::exception& e) {
            try {
                spdlog::warn("[WorkCoordinator] join exception: {}", e.what());
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Intentional best-effort path; keep the primary operation unaffected.
            }
        } catch (...) {
            try {
                spdlog::warn("[WorkCoordinator] join unknown exception");
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Intentional best-effort path; keep the primary operation unaffected.
            }
        }
    }
    markStoppedBeforeClearingWorkers();
    workers_.clear();
    try {
        spdlog::info("[WorkCoordinator] All workers joined");
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
}

bool WorkCoordinator::joinWithTimeout(std::chrono::milliseconds timeout,
                                      const std::function<void()>& whileWaiting) {
    if (workers_.empty()) {
        try {
            spdlog::debug("[WorkCoordinator] joinWithTimeout() called with no workers (no-op)");
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        return true;
    }

    try {
        spdlog::debug("[WorkCoordinator] joinWithTimeout({}ms) waiting for {} workers",
                      timeout.count(), activeWorkers_.load());
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }

    auto joinStart = std::chrono::steady_clock::now();
    std::unique_lock<std::mutex> lock(joinMutex_);
    const auto joinDeadline = joinStart + timeout;
    bool completed = false;
    while (true) {
        if (activeWorkers_.load(std::memory_order_acquire) == 0) {
            completed = true;
            break;
        }

        const auto now = std::chrono::steady_clock::now();
        if (now >= joinDeadline) {
            break;
        }

        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(joinDeadline - now);
        const auto slice =
            std::min<std::chrono::milliseconds>(remaining, std::chrono::milliseconds(50));
        joinCV_.wait_for(lock, slice);
        if (whileWaiting && activeWorkers_.load(std::memory_order_acquire) != 0) {
            lock.unlock();
            try {
                whileWaiting();
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Intentional best-effort path; a failing hook must not break the join.
            }
            lock.lock();
        }
    }

    auto joinEnd = std::chrono::steady_clock::now();
    auto joinDurationMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(joinEnd - joinStart).count();

    struct WorkerSnapshot {
        std::size_t index = 0;
        std::size_t tidHash = 0;
        bool exited = false;
        long long runMs = -1;
        long long exitAfterStopMs = -1;
    };

    std::vector<WorkerSnapshot> workersStillRunning;
    WorkerSnapshot slowestExited{};
    bool haveSlowestExited = false;

    {
        std::lock_guard<std::mutex> stateLock(workerStateMutex_);
        for (std::size_t i = 0; i < workers_.size(); ++i) {
            WorkerSnapshot snap;
            snap.index = i;
            if (i < workerThreadIds_.size() && workerThreadIds_[i] != std::thread::id{}) {
                snap.tidHash = std::hash<std::thread::id>{}(workerThreadIds_[i]);
            }
            const auto startTs = i < workerRunStart_.size()
                                     ? workerRunStart_[i]
                                     : std::chrono::steady_clock::time_point{};
            const auto endTs = i < workerRunEnd_.size() ? workerRunEnd_[i]
                                                        : std::chrono::steady_clock::time_point{};
            snap.exited = (i < workerExited_.size()) ? workerExited_[i] : false;

            if (startTs != std::chrono::steady_clock::time_point{}) {
                const auto runUntil =
                    snap.exited && endTs != std::chrono::steady_clock::time_point{} ? endTs
                                                                                    : joinEnd;
                snap.runMs =
                    std::chrono::duration_cast<std::chrono::milliseconds>(runUntil - startTs)
                        .count();
            }

            if (stopRequestedSet_ && snap.exited &&
                endTs != std::chrono::steady_clock::time_point{}) {
                snap.exitAfterStopMs =
                    std::chrono::duration_cast<std::chrono::milliseconds>(endTs - stopRequestedAt_)
                        .count();
                if (!haveSlowestExited || snap.exitAfterStopMs > slowestExited.exitAfterStopMs) {
                    slowestExited = snap;
                    haveSlowestExited = true;
                }
            }

            if (!snap.exited) {
                workersStillRunning.push_back(snap);
            }
        }
    }

    if (!completed || joinDurationMs >= 500) {
        if (haveSlowestExited) {
            spdlog::warn("[WorkCoordinator] joinWithTimeout diagnostics: elapsed={}ms completed={} "
                         "slowest_worker={} tid_hash={} exit_after_stop={}ms run={}ms",
                         joinDurationMs, completed, slowestExited.index, slowestExited.tidHash,
                         slowestExited.exitAfterStopMs, slowestExited.runMs);
        } else {
            spdlog::warn("[WorkCoordinator] joinWithTimeout diagnostics: elapsed={}ms completed={} "
                         "no worker exit samples",
                         joinDurationMs, completed);
        }
    }

    if (!completed) {
        try {
            spdlog::error("[WorkCoordinator] Timeout expired with {} workers still active; "
                          "workers remain joinable for a later retry",
                          activeWorkers_.load());
            const auto jobs = activeJobs();
            for (const auto& snap : workersStillRunning) {
                const auto job = std::find_if(jobs.begin(), jobs.end(), [&snap](const auto& j) {
                    return j.workerIndex == snap.index;
                });
                if (job != jobs.end()) {
                    spdlog::error("[WorkCoordinator] timeout worker detail: worker={} tid_hash={} "
                                  "exited={} run={}ms job={} job_age={}ms",
                                  snap.index, snap.tidHash, snap.exited, snap.runMs, job->name,
                                  job->age.count());
                } else {
                    spdlog::error("[WorkCoordinator] timeout worker detail: worker={} tid_hash={} "
                                  "exited={} run={}ms job=<unnamed handler or idle>",
                                  snap.index, snap.tidHash, snap.exited, snap.runMs);
                }
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }
        lock.unlock();
        return false;
    } else {
        lock.unlock();
        // Join all workers that have exited
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                try {
                    worker.join();
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    // Intentional best-effort path; keep the primary operation unaffected.
                }
            }
        }
    }

    markStoppedBeforeClearingWorkers();
    workers_.clear();
    try {
        spdlog::info("[WorkCoordinator] joinWithTimeout complete (success={})", completed);
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Intentional best-effort path; keep the primary operation unaffected.
    }
    return completed;
}

void WorkCoordinator::registerDetachedCancellationSignal(
    const std::shared_ptr<boost::asio::cancellation_signal>& signal,
    boost::asio::any_io_executor executor) {
    if (!signal || !detachedCancellationState_) {
        return;
    }

    std::lock_guard<std::mutex> lock(detachedCancellationState_->mutex);
    detachedCancellationState_->requests.push_back(
        DetachedCancellationRequest{.signal = signal, .executor = std::move(executor)});
}

std::vector<WorkCoordinator::DetachedCancellationRequest>
WorkCoordinator::snapshotDetachedCancellationRequests() const {
    std::vector<DetachedCancellationRequest> requests;
    if (!detachedCancellationState_) {
        return requests;
    }

    std::lock_guard<std::mutex> lock(detachedCancellationState_->mutex);
    requests = detachedCancellationState_->requests;
    return requests;
}

void WorkCoordinator::cleanupDetachedCancellationState(
    const std::weak_ptr<WorkCoordinator::DetachedCancellationState>& state,
    const boost::asio::cancellation_signal* completedSignal) {
    if (auto locked = state.lock()) {
        std::lock_guard<std::mutex> lock(locked->mutex);
        auto& requests = locked->requests;
        requests.erase(std::remove_if(requests.begin(), requests.end(),
                                      [completedSignal](const auto& request) {
                                          return request.signal.get() == completedSignal;
                                      }),
                       requests.end());
    }
}

void WorkCoordinator::abandonWorkersForShutdown() {
    try {
        spdlog::warn("[WorkCoordinator] Abandoning remaining workers for shutdown");
    } catch (...) {
        const auto ignored = std::current_exception();
        (void)ignored;
    }

    for (auto& worker : workers_) {
        if (worker.joinable()) {
            try {
                worker.detach();
            } catch (...) {
                const auto ignored = std::current_exception();
                (void)ignored;
            }
        }
    }
    markStoppedBeforeClearingWorkers();
    workers_.clear();
}

void WorkCoordinator::requestProgressProbe() noexcept {
    const auto state = progressProbeState_;
    bool expected = false;
    if (!state->inFlight.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        return;
    }

    const uint64_t sequence = state->posted.fetch_add(1, std::memory_order_relaxed) + 1;
    try {
        boost::asio::post(getExecutor(), [state, sequence] {
            state->lastProgressAtNs.store(steadyNowNs(), std::memory_order_relaxed);
            state->completed.store(sequence, std::memory_order_release);
            state->inFlight.store(false, std::memory_order_release);
        });
    } catch (...) {
        state->inFlight.store(false, std::memory_order_release);
    }
}

WorkCoordinator::Stats WorkCoordinator::getStats() const noexcept {
    const auto state = progressProbeState_;
    Stats stats{.workerCount = getWorkerCount(),
                .activeWorkers = getActiveWorkerCount(),
                .isRunning = isRunning(),
                .progressProbesPosted = state->posted.load(std::memory_order_relaxed),
                .progressProbesCompleted = state->completed.load(std::memory_order_acquire),
                .progressProbeInFlight = state->inFlight.load(std::memory_order_acquire)};
    const uint64_t lastProgressAtNs = state->lastProgressAtNs.load(std::memory_order_relaxed);
    const uint64_t nowNs = steadyNowNs();
    if (lastProgressAtNs != 0 && nowNs >= lastProgressAtNs) {
        stats.lastProgressAgeMs = (nowNs - lastProgressAtNs) / 1'000'000;
    }
    return stats;
}

std::shared_ptr<boost::asio::io_context> WorkCoordinator::getIOContext() const noexcept {
    return ioContext_;
}

boost::asio::io_context::executor_type WorkCoordinator::getExecutor() const noexcept {
    return ioContext_->get_executor();
}

boost::asio::any_io_executor WorkCoordinator::getPriorityExecutor(Priority priority) const {
    switch (priority) {
        case Priority::High:
            return highPriorityStrand_;
        case Priority::Background:
            return backgroundPriorityStrand_;
        case Priority::Normal:
        default:
            return normalPriorityStrand_;
    }
}

boost::asio::strand<boost::asio::io_context::executor_type> WorkCoordinator::makeStrand() const {
    return boost::asio::strand<boost::asio::io_context::executor_type>(ioContext_->get_executor());
}

bool WorkCoordinator::isRunning() const noexcept {
    return started_.load(std::memory_order_acquire) &&
           workerCount_.load(std::memory_order_acquire) > 0;
}

void WorkCoordinator::markStoppedBeforeClearingWorkers() noexcept {
    started_.store(false, std::memory_order_release);
    workerCount_.store(0, std::memory_order_release);
}

std::size_t WorkCoordinator::getWorkerCount() const noexcept {
    return workerCount_.load(std::memory_order_acquire);
}

} // namespace yams::daemon
