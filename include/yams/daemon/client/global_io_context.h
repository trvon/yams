#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <vector>
// pi-lens-ignore: fatal error
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <yams/core/thread_annotations.h>
#include <yams/daemon/components/test_hooks.h>

namespace yams::daemon {

class GlobalIOContext {
public:
    static GlobalIOContext& instance();

    boost::asio::io_context& get_io_context();

    static boost::asio::any_io_executor global_executor() {
        return instance().get_io_context().get_executor();
    }

    static void reset();

    std::shared_lock<std::shared_mutex> acquire_operation_guard();

    /// Like acquire_operation_guard(), but returns an unowned lock instead of waiting while a
    /// reset() is in progress. Code running on the IO threads must use this: reset() waits for
    /// in-flight operations that need those threads, so blocking one of them can deadlock.
    std::shared_lock<std::shared_mutex> try_acquire_operation_guard();

    /// Fully restart the io_context threads.
    /// Use this after stopping a daemon to ensure the io_context is ready for new connections.
    /// Unlike reset() which only closes connections, restart() stops and recreates all threads.
    void restart();

    /// Safe version of restart() for use during teardown.
    /// Returns false if singleton is destroyed, true if restart was attempted.
    static bool safe_restart() noexcept;

    /// Returns true if the singleton is being/has been destroyed (static destruction in progress)
    static bool is_destroyed() noexcept;

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    YAMS_DAEMON_TEST_HOOK static void testing_set_destroyed(bool destroyed) noexcept;
    /// Hold the operation lock as reset() does, until testing_end_reset(). The lock crosses the two
    /// calls on purpose, which the analysis cannot follow.
    YAMS_DAEMON_TEST_HOOK static void testing_begin_reset() YAMS_NO_THREAD_SAFETY_ANALYSIS;
    YAMS_DAEMON_TEST_HOOK static void testing_end_reset() noexcept YAMS_NO_THREAD_SAFETY_ANALYSIS;
    /// Announce a reset without taking the lock: the state a reader-preferring shared_mutex
    /// (glibc) leaves while reset() waits behind shared holders. Undo with
    /// testing_withdraw_reset().
    YAMS_DAEMON_TEST_HOOK static void testing_announce_reset() noexcept;
    YAMS_DAEMON_TEST_HOOK static void testing_withdraw_reset() noexcept;
#endif

private:
    friend class GlobalIOContextInitializer;
    GlobalIOContext();
    ~GlobalIOContext() noexcept;

    std::unique_ptr<boost::asio::io_context> io_context_;
    std::unique_ptr<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>
        work_guard_;
    std::vector<std::thread> io_threads_;
    std::mutex restart_mutex_;
    std::shared_mutex operation_mutex_;
    std::atomic<int> resets_in_progress_{0};
    std::once_flag init_flag_;
    std::atomic<bool> destroyed_{false};

    void ensure_initialized();
};

class GlobalIOContextInitializer {
public:
    GlobalIOContextInitializer();
    ~GlobalIOContextInitializer();
};

static GlobalIOContextInitializer g_global_io_context_initializer;

} // namespace yams::daemon
