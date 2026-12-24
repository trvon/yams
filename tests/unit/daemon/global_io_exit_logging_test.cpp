// SPDX-License-Identifier: GPL-3.0-or-later
// A client call that outlives its caller still logs from a GlobalIOContext worker while the process
// exits. spdlog used to be destroyed before the workers were joined, so the worker logged through a
// null logger and crashed. This is a plain main(): the behavior under test starts when it returns.

#include <spdlog/spdlog.h>
#include <atomic>
#include <chrono>
#include <thread>
#include <boost/asio/post.hpp>
#include <yams/daemon/client/global_io_context.h>

namespace {
std::atomic<bool> g_running{false};

// Destroyed after a logger that is first used in main() and before the GlobalIOContext initializer
// from the header above. The pause makes the wrong order crash every time.
struct PauseDuringTeardown {
    ~PauseDuringTeardown() { std::this_thread::sleep_for(std::chrono::milliseconds(200)); }
} g_pause;
} // namespace

int main() {
    boost::asio::post(yams::daemon::GlobalIOContext::global_executor(), [] {
        g_running = true;
        // Bounded, so a teardown that never reaches the workers fails the test instead of hanging.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!yams::daemon::GlobalIOContext::is_destroyed() &&
               std::chrono::steady_clock::now() < deadline) {
            spdlog::debug("still working");
        }
        // Logged after teardown began and before the join.
        spdlog::info("worker finished");
    });
    while (!g_running) {
        std::this_thread::yield();
    }
    return 0;
}
