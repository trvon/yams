#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <memory>
#include <thread>

#include <yams/cli/daemon_helpers.h>
#include <yams/daemon/client/sandbox_probe.h>

#include "../../common/test_helpers_catch2.h"

using namespace std::chrono_literals;

TEST_CASE("DaemonClientPool pruning thread exits promptly on shutdown", "[cli][daemon][pool]") {
    yams::daemon::ClientConfig clientCfg;
    clientCfg.transportMode = yams::daemon::ClientTransportMode::InProcess;

    yams::cli::DaemonClientPool::Config poolCfg;
    poolCfg.min_clients = 1;
    poolCfg.max_clients = 1;
    poolCfg.idle_timeout = std::chrono::seconds(60);
    poolCfg.client_config = clientCfg;

    std::chrono::milliseconds worst{0};
    for (int i = 0; i < 3; ++i) {
        auto pool = std::make_unique<yams::cli::DaemonClientPool>(poolCfg);

        // Let the pruning thread enter its wait state before destruction.
        std::this_thread::sleep_for(80ms);

        const auto start = std::chrono::steady_clock::now();
        pool.reset();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
        worst = std::max(worst, elapsed);
    }

    CHECK(worst < 1100ms);
}

TEST_CASE("DaemonClientPool Lease safely outlives destroyed or replaced pool",
          "[cli][daemon][pool]") {
    yams::daemon::ClientConfig clientCfg;
    clientCfg.transportMode = yams::daemon::ClientTransportMode::InProcess;
    clientCfg.autoStart = false;

    yams::cli::DaemonClientPool::Config poolCfg;
    poolCfg.min_clients = 1;
    poolCfg.max_clients = 2;
    poolCfg.idle_timeout = std::chrono::seconds(60);
    poolCfg.client_config = clientCfg;

    // 1. Direct pool destruction while a Lease is still held must not UAF on release.
    {
        std::optional<yams::cli::DaemonClientPool::Lease> dangling;
        {
            auto pool = std::make_unique<yams::cli::DaemonClientPool>(poolCfg);
            auto acq = pool->acquire();
            REQUIRE(acq.has_value());
            REQUIRE(acq.value().valid());
            dangling.emplace(std::move(acq.value()));
            // Moved-from lease must not double-release.
            CHECK_FALSE(acq.value().valid());
        }
        REQUIRE(dangling.has_value());
        CHECK(dangling->valid());
        dangling.reset();
    }

    // 2. Global pool shutdown while a raw Lease from acquire_cli_daemon_client() is held.
    {
        yams::cli::shutdown_cli_daemon_client_pool();
        auto lease = yams::cli::acquire_cli_daemon_client(clientCfg, 1, 2);
        REQUIRE(lease.has_value());
        REQUIRE(lease.value().valid());
        yams::cli::shutdown_cli_daemon_client_pool();
        CHECK(lease.value().valid());
    }
}

TEST_CASE("is_transport_failure classifies 'Daemon not ready yet' as transport",
          "[cli][daemon][transport]") {
    using yams::Error;
    using yams::ErrorCode;

    yams::Error notReady{ErrorCode::InvalidState,
                         "Daemon not ready yet for list (status=initializing)"};
    CHECK(yams::cli::is_transport_failure(notReady));

    yams::Error timeout{ErrorCode::Timeout, "deadline exceeded"};
    CHECK(yams::cli::is_transport_failure(timeout));

    yams::Error otherInvalid{ErrorCode::InvalidState, "unrelated invalid state"};
    CHECK_FALSE(yams::cli::is_transport_failure(otherInvalid));

    yams::Error notFound{ErrorCode::NotFound, "missing key"};
    CHECK_FALSE(yams::cli::is_transport_failure(notFound));
}

TEST_CASE("Explicit pinned socket bypasses the generic sandbox probe", "[cli][daemon][transport]") {
    struct ProbeReset {
        ~ProbeReset() { yams::daemon::set_unix_socket_probe_for_tests(nullptr); }
    } probeReset;

    yams::daemon::set_unix_socket_probe_for_tests([] { return false; });
    yams::test::ScopedEnvVar embedded("YAMS_EMBEDDED", std::nullopt);
    yams::test::ScopedEnvVar inDaemon("YAMS_IN_DAEMON", std::nullopt);
    yams::test::ScopedEnvVar config(
        "YAMS_CONFIG", std::string("/nonexistent/yams-daemon-helper-test-config.toml"));
    yams::test::ScopedEnvVar socketPath("YAMS_DAEMON_SOCKET_PATH",
                                        std::string("/tmp/yams-pinned-test.sock"));
    yams::test::ScopedEnvVar legacySocket("YAMS_DAEMON_SOCKET", std::nullopt);
    yams::test::ScopedEnvVar noAutoStart("YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::string("1"));

    yams::daemon::ClientConfig configRequest;
    auto plan = yams::cli::prepare_cli_daemon_client_plan(
        configRequest, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);

    REQUIRE(plan);
    const auto& resolved = plan.value();
    CHECK(resolved.resolvedMode == yams::daemon::ClientTransportMode::Socket);
    CHECK(resolved.config.transportMode == yams::daemon::ClientTransportMode::Socket);
    CHECK(resolved.config.socketPath == "/tmp/yams-pinned-test.sock");
    CHECK(resolved.requireSocket);
    CHECK_FALSE(resolved.allowInProcessFallback);
    CHECK_FALSE(resolved.config.autoStart);
}

TEST_CASE("Explicit pinned socket also honors YAMS_DAEMON_AUTO_START=0",
          "[cli][daemon][transport]") {
    yams::test::ScopedEnvVar socketPath("YAMS_DAEMON_SOCKET_PATH", std::nullopt);
    yams::test::ScopedEnvVar legacySocket("YAMS_DAEMON_SOCKET",
                                          std::string("/tmp/yams-pinned-autostart0.sock"));
    yams::test::ScopedEnvVar disableLegacy("YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::nullopt);
    yams::test::ScopedEnvVar autoStart("YAMS_DAEMON_AUTO_START", std::string("0"));

    CHECK(yams::cli::detail::explicit_socket_without_autostart());
}

#ifndef _WIN32
#include <cstring>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

TEST_CASE("is_socket_file_present distinguishes socket files from missing and regular files",
          "[cli][daemon][transport]") {
    using yams::cli::detail::is_socket_file_present;

    const auto missingPath = std::filesystem::path("/tmp") /
                             ("yams_probe_missing_" + std::to_string(::getpid()) + ".sock");
    std::error_code ec;
    std::filesystem::remove(missingPath, ec);
    CHECK_FALSE(is_socket_file_present(missingPath));

    const auto sockPath =
        std::filesystem::path("/tmp") / ("yams_probe_live_" + std::to_string(::getpid()) + ".sock");
    std::filesystem::remove(sockPath, ec);

    int listenFd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    REQUIRE(listenFd >= 0);
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    const std::string sp = sockPath.string();
    REQUIRE(sp.size() < sizeof(addr.sun_path));
    std::memcpy(addr.sun_path, sp.data(), sp.size());
    REQUIRE(::bind(listenFd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);
    REQUIRE(::listen(listenFd, 4) == 0);

    CHECK(is_socket_file_present(sockPath));

    ::close(listenFd);
    std::filesystem::remove(sockPath, ec);
    CHECK_FALSE(is_socket_file_present(sockPath));
}
#endif
