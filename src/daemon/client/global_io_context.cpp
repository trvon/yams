#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <future>
#include <memory>
#include <new> // IWYU pragma: keep — placement new below constructs private GlobalIOContext
#include <thread>

// pi-lens-ignore: fatal error
#include <boost/asio.hpp>
#include <boost/asio/executor_work_guard.hpp>

#include <spdlog/spdlog.h>

#include <yams/config/config_helpers.h>
#include <yams/daemon/client/asio_connection.h>
#include <yams/daemon/client/asio_connection_pool.h>
#include <yams/daemon/client/global_io_context.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL
#include <yams/daemon/components/TuneAdvisor.h>

namespace {
std::atomic<int> g_nifty_counter{0};
alignas(yams::daemon::GlobalIOContext) char g_global_io_context_storage[sizeof(
    yams::daemon::GlobalIOContext)];
yams::daemon::GlobalIOContext* g_global_io_context_ptr = nullptr;

#if defined(__has_feature)
#if __has_feature(thread_sanitizer)
constexpr bool kTsanBuild = true;
#else
constexpr bool kTsanBuild = false;
#endif
#elif defined(__SANITIZE_THREAD__)
constexpr bool kTsanBuild = true;
#else
constexpr bool kTsanBuild = false;
#endif

unsigned int sanitize_thread_count_for_tsan(unsigned int thread_count) {
    if constexpr (kTsanBuild) {
        // Synchronous bridges need one worker to wait while another advances the coroutine.
        return 2u;
    }
    return thread_count;
}

void log_noexcept_warning(const char* message) noexcept {
    try {
        spdlog::warn("{}", message);
    } catch (...) {
        std::fputs(message, stderr);
        std::fputc('\n', stderr);
    }
}

void log_noexcept_warning(const char* message, const std::exception& e) noexcept {
    try {
        spdlog::warn("{}: {}", message, e.what());
    } catch (...) {
        std::fputs(message, stderr);
        std::fputs(": ", stderr);
        std::fputs(e.what(), stderr);
        std::fputc('\n', stderr);
    }
}

void log_noexcept_error(const char* message) noexcept {
    try {
        spdlog::error("{}", message);
    } catch (...) {
        std::fputs(message, stderr);
        std::fputc('\n', stderr);
    }
}

void log_noexcept_error(const char* message, const std::exception& e) noexcept {
    try {
        spdlog::error("{}: {}", message, e.what());
    } catch (...) {
        std::fputs(message, stderr);
        std::fputs(": ", stderr);
        std::fputs(e.what(), stderr);
        std::fputc('\n', stderr);
    }
}

} // namespace

namespace yams {
namespace daemon {

using WorkGuard = boost::asio::executor_work_guard<boost::asio::io_context::executor_type>;

GlobalIOContextInitializer::GlobalIOContextInitializer() {
    if (g_nifty_counter.fetch_add(1, std::memory_order_acq_rel) == 0) {
        // Statics die in reverse order of construction. The workers log until the destructor below
        // joins them, so spdlog's registry has to exist before this object does.
        (void)spdlog::default_logger_raw();
        g_global_io_context_ptr = new (g_global_io_context_storage) GlobalIOContext();
    }
}

GlobalIOContextInitializer::~GlobalIOContextInitializer() {
    if (g_nifty_counter.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (g_global_io_context_ptr) {
            g_global_io_context_ptr->~GlobalIOContext();
            g_global_io_context_ptr = nullptr;
        }
    }
}

GlobalIOContext& GlobalIOContext::instance() {
    // Schwarz Counter teardown defence: callers that reach `instance()`
    // outside the [first initializer ctor, last initializer dtor] window
    // would otherwise dereference null and hit UB. `is_destroyed()` is the
    // documented null-check helper (line 325); callers that skip it land
    // here. Terminate to make the precondition violation a defined crash
    // rather than UB. (Surfaced by fold null-deref audit, 2026-05-14.)
    if (!g_global_io_context_ptr) {
        log_noexcept_error("[GlobalIOContext] instance() called after static destruction; "
                           "callers must consult is_destroyed() first");
        std::terminate();
    }
    return *g_global_io_context_ptr;
}

void GlobalIOContext::reset() {
    if (is_destroyed()) {
        return;
    }

    if (yams::config::read_env_bool("YAMS_TESTING").valueOr(false)) {
        return;
    }
#if defined(YAMS_TESTING) || defined(YAMS_TEST_LIFECYCLE_CONTROLS)
    if (yams::config::read_env_bool("YAMS_TEST_SAFE_SINGLE_INSTANCE").valueOr(false)) {
        return;
    }
#endif

    auto& ctx = instance();
    // Announce the reset before waiting for the lock, so operations starting on the IO threads
    // fail fast instead of queueing behind it (see try_acquire_operation_guard).
    ctx.resets_in_progress_.fetch_add(1, std::memory_order_acq_rel);
    struct ResetMark {
        std::atomic<int>& count;
        ~ResetMark() { count.fetch_sub(1, std::memory_order_acq_rel); }
    } resetMark{ctx.resets_in_progress_};
    std::unique_lock<std::shared_mutex> op_lock(ctx.operation_mutex_);

    // Close all connections and clear pools
    // Don't restart io_context - strands hold executor references that would become invalid
    ConnectionRegistry::instance().closeAll();
    AsioConnectionPool::shutdown_all();
}

std::shared_lock<std::shared_mutex> GlobalIOContext::acquire_operation_guard() {
    return std::shared_lock<std::shared_mutex>(operation_mutex_);
}

std::shared_lock<std::shared_mutex> GlobalIOContext::try_acquire_operation_guard() {
    // Never block: a shared_mutex may make new readers wait behind a pending writer (libc++,
    // Windows SRW locks), and the writer, reset(), waits for operations that need this thread.
    // Check the announcement before every try_lock_shared: a reader-preferring shared_mutex
    // (glibc) lets readers in while a writer waits, so overlapping operations could otherwise
    // starve reset() (formal/tla/ClientIoReset.tla, _lockfirst_rp_load).
    for (;;) {
        if (resets_in_progress_.load(std::memory_order_acquire) > 0) {
            return {};
        }
        std::shared_lock<std::shared_mutex> lock(operation_mutex_, std::try_to_lock);
        if (lock.owns_lock()) {
            return lock;
        }
        // try_lock_shared may fail spuriously; without a reset pending the lock is free.
        std::this_thread::yield();
    }
}

void GlobalIOContext::restart() {
    if (destroyed_.load(std::memory_order_acquire)) {
        return;
    }

    std::lock_guard<std::mutex> lock(this->restart_mutex_);

    if (destroyed_.load(std::memory_order_acquire)) {
        return;
    }

    // If io_context was never initialized (no client ever used GlobalIOContext),
    // there's nothing to restart
    if (!io_context_) {
        return;
    }

    if (this->work_guard_) {
        this->work_guard_->reset();
        this->work_guard_.reset();
    }

    constexpr auto drain_timeout = std::chrono::milliseconds(2000);
    auto drain_deadline = std::chrono::steady_clock::now() + drain_timeout;

    while (std::chrono::steady_clock::now() < drain_deadline) {
        if (io_context_->stopped()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    if (!io_context_->stopped()) {
        io_context_->stop();
    }

    for (auto& t : this->io_threads_) {
        if (t.joinable()) {
            try {
                t.join();
            } catch (const std::exception& e) {
                log_noexcept_warning("[GlobalIOContext] restart join exception", e);
            } catch (...) {
                log_noexcept_warning("[GlobalIOContext] restart join unknown exception");
            }
        }
    }
    this->io_threads_.clear();

    io_context_->restart();
    this->work_guard_ = std::make_unique<WorkGuard>(io_context_->get_executor());

    unsigned int thread_count = static_cast<unsigned int>(TuneAdvisor::recommendedThreads());
    thread_count = std::max(thread_count, 2u);
    thread_count = std::min(thread_count, 16u);
    // NOLINTNEXTLINE(clang-analyzer-deadcode.DeadStores): read by the TSAN-only log below
    const auto configured_thread_count = thread_count;
    thread_count = sanitize_thread_count_for_tsan(thread_count);
    if constexpr (kTsanBuild) {
        if (configured_thread_count > thread_count) {
            spdlog::info(
                "[GlobalIOContext] TSAN build detected, clamping worker threads from {} to {}",
                configured_thread_count, thread_count);
        }
    }

    this->io_threads_.reserve(thread_count);
    std::vector<std::thread> new_threads;
    new_threads.reserve(thread_count);

    try {
        for (unsigned int i = 0; i < thread_count; ++i) {
            new_threads.emplace_back([this]() {
                try {
                    io_context_->run();
                } catch (const std::exception& e) {
                    log_noexcept_error("GlobalIOContext worker exception", e);
                } catch (...) {
                    log_noexcept_error("GlobalIOContext worker unknown exception");
                }
            });
        }
        this->io_threads_ = std::move(new_threads);

        // Verify the restarted io_context loop is actively dispatching work instead of sleeping
        // a fixed interval.
        auto readyPromise = std::make_shared<std::promise<void>>();
        auto readyFuture = readyPromise->get_future();
        boost::asio::post(*io_context_, [readyPromise]() { readyPromise->set_value(); });
        (void)readyFuture.wait_for(std::chrono::milliseconds(200));
    } catch (...) {
        this->io_context_->stop();
        for (auto& worker : new_threads) {
            if (worker.joinable()) {
                try {
                    worker.join();
                } catch (const std::exception& e) {
                    log_noexcept_warning("[GlobalIOContext] failed to join startup worker", e);
                } catch (...) {
                    log_noexcept_warning("[GlobalIOContext] failed to join startup worker");
                }
            }
        }
        if (this->work_guard_) {
            this->work_guard_->reset();
            this->work_guard_.reset();
        }
        this->io_threads_.clear();
        throw;
    }
}

bool GlobalIOContext::safe_restart() noexcept {
    if (is_destroyed()) {
        return false;
    }
    try {
        instance().restart();
        return true;
    } catch (...) {
        log_noexcept_warning("[GlobalIOContext] safe_restart caught exception");
        return false;
    }
}

boost::asio::io_context& GlobalIOContext::get_io_context() {
    ensure_initialized();
    return *io_context_;
}

void GlobalIOContext::ensure_initialized() {
    std::call_once(init_flag_, [this]() {
        io_context_ = std::make_unique<boost::asio::io_context>();
        work_guard_ = std::make_unique<WorkGuard>(io_context_->get_executor());

        unsigned int thread_count = static_cast<unsigned int>(TuneAdvisor::recommendedThreads());
        thread_count = std::max(thread_count, 2u);
        thread_count = std::min(thread_count, 16u);
        const auto configured_thread_count = thread_count;
        thread_count = sanitize_thread_count_for_tsan(thread_count);
        if constexpr (kTsanBuild) {
            if (configured_thread_count > thread_count) {
                spdlog::info(
                    "[GlobalIOContext] TSAN build detected, clamping worker threads from {} to {}",
                    configured_thread_count, thread_count);
            }
        }

        io_threads_.reserve(thread_count);
        try {
            for (unsigned int i = 0; i < thread_count; ++i) {
                io_threads_.emplace_back([this]() {
                    try {
                        io_context_->run();
                    } catch (const std::exception& e) {
                        log_noexcept_error("GlobalIOContext worker exception", e);
                    } catch (...) {
                        log_noexcept_error("GlobalIOContext worker unknown exception");
                    }
                });
            }
        } catch (...) {
            io_context_->stop();
            for (auto& worker : io_threads_) {
                if (worker.joinable()) {
                    try {
                        worker.join();
                    } catch (const std::exception& e) {
                        log_noexcept_warning("[GlobalIOContext] failed to join init worker", e);
                    } catch (...) {
                        log_noexcept_warning("[GlobalIOContext] failed to join init worker");
                    }
                }
            }
            if (work_guard_) {
                work_guard_->reset();
                work_guard_.reset();
            }
            io_threads_.clear();
            throw;
        }
    });
}

GlobalIOContext::GlobalIOContext() {}

bool GlobalIOContext::is_destroyed() noexcept {
    if (!g_global_io_context_ptr) {
        return true;
    }
    return g_global_io_context_ptr->destroyed_.load(std::memory_order_acquire);
}

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
void GlobalIOContext::testing_begin_reset() {
    auto& ctx = instance();
    ctx.resets_in_progress_.fetch_add(1, std::memory_order_acq_rel);
    ctx.operation_mutex_.lock();
}

void GlobalIOContext::testing_end_reset() noexcept {
    auto& ctx = instance();
    ctx.operation_mutex_.unlock();
    ctx.resets_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
}

void GlobalIOContext::testing_announce_reset() noexcept {
    instance().resets_in_progress_.fetch_add(1, std::memory_order_acq_rel);
}

void GlobalIOContext::testing_withdraw_reset() noexcept {
    instance().resets_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
}

void GlobalIOContext::testing_set_destroyed(bool destroyed) noexcept {
    if (g_global_io_context_ptr) {
        g_global_io_context_ptr->destroyed_.store(destroyed, std::memory_order_release);
    }
}
#endif

GlobalIOContext::~GlobalIOContext() noexcept {
    // Mark as destroyed FIRST to prevent restart() from trying to lock mutex
    destroyed_.store(true, std::memory_order_release);

    // Process teardown must not invoke connection cancellation callbacks. One-shot clients may
    // already have destroyed their coroutine state, while the registry still holds a live socket.
    // The OS closes descriptors as the process exits; only stop and join the I/O workers here.

    // Now safe to stop the io_context
    try {
        if (this->work_guard_) {
            this->work_guard_->reset();
            this->work_guard_.reset();
        }
    } catch (...) {
        log_noexcept_warning("[GlobalIOContext] work_guard reset threw during destruction");
    }

    try {
        if (io_context_) {
            io_context_->stop();
        }
    } catch (...) {
        log_noexcept_warning("[GlobalIOContext] io_context stop threw during destruction");
    }

    for (auto& t : this->io_threads_) {
        if (t.joinable()) {
            try {
                t.join();
            } catch (const std::exception& e) {
                log_noexcept_warning("[GlobalIOContext] destructor join exception", e);
            } catch (...) {
                log_noexcept_warning("[GlobalIOContext] destructor join unknown exception");
            }
        }
    }
}

} // namespace daemon
} // namespace yams
