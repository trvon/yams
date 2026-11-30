// CLI Doctor Command tests
// Catch2 migration from GTest (yams-3s4 / yams-cli)
//
// Tests for doctor command subcommands.

#include <catch2/catch_test_macros.hpp>

#include <sqlite3.h>

#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/doctor/repairs/vector_fix.h>
#include <yams/cli/yams_cli.h>
#include <yams/daemon/components/TuneAdvisor.h>

#include <algorithm>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

// Include test helpers for ScopedEnvVar
#include "../../common/test_helpers_catch2.h"

namespace fs = std::filesystem;
using namespace yams::cli;

namespace {

/**
 * RAII helper for CLI tests with proper isolation and cleanup.
 */
struct CliTestHelper {
    fs::path tempDir;
    std::optional<yams::test::ScopedEnvVar> configEnv;
    std::optional<yams::test::ScopedEnvVar> dataEnv;
    std::optional<yams::test::ScopedEnvVar> nonInteractiveEnv;
    std::optional<yams::test::ScopedEnvVar> disableDaemonEnv;

    CliTestHelper() {
        tempDir = yams::test::make_temp_dir("yams_cli_catch2_test_");
        fs::create_directories(tempDir);

        configEnv.emplace("YAMS_CONFIG", (tempDir / "config.toml").string());
        dataEnv.emplace("YAMS_DATA_DIR", (tempDir / "data").string());
        nonInteractiveEnv.emplace(std::string("YAMS_NON_INTERACTIVE"),
                                  std::optional<std::string>("1"));
        // Disable daemon autostart to prevent cleanup crashes
        disableDaemonEnv.emplace(std::string("YAMS_CLI_DISABLE_DAEMON_AUTOSTART"),
                                 std::optional<std::string>("1"));
    }

    ~CliTestHelper() {
        configEnv.reset();
        dataEnv.reset();
        nonInteractiveEnv.reset();
        disableDaemonEnv.reset();

        std::error_code ec;
        fs::remove_all(tempDir, ec);
    }

    std::unique_ptr<YamsCLI> makeCli() const { return std::make_unique<YamsCLI>(); }

    int runCommand(const std::vector<std::string>& args) {
        auto cli = makeCli();
        std::vector<char*> argv;
        argv.reserve(args.size());
        for (const auto& arg : args) {
            argv.push_back(const_cast<char*>(arg.c_str()));
        }
        return cli->run(static_cast<int>(argv.size()), argv.data());
    }
};

/**
 * RAII helper to capture and restore cout.
 */
class CaptureStdout {
public:
    CaptureStdout() : oldCout_(std::cout.rdbuf(buffer_.rdbuf())) {}
    ~CaptureStdout() { std::cout.rdbuf(oldCout_); }

    std::string str() const { return buffer_.str(); }

    CaptureStdout(const CaptureStdout&) = delete;
    CaptureStdout& operator=(const CaptureStdout&) = delete;

private:
    std::ostringstream buffer_;
    std::streambuf* oldCout_;
};

} // namespace

TEST_CASE("DoctorCommand - prune help does not run doctor diagnostics", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    // When running `yams doctor prune` without arguments (help mode),
    // it should NOT execute the default doctor diagnostics (runAll)
    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "prune"};
    cli->run(3, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should show prune help text
    CHECK(output.find("YAMS Doctor Prune") != std::string::npos);
    CHECK(output.find("Composite Categories") != std::string::npos);

    // Should NOT show doctor diagnostics output
    CHECK(output.find("Collecting system information") == std::string::npos);
    CHECK(output.find("Daemon Status") == std::string::npos);
}

TEST_CASE("DoctorCommand - prune with category does not run doctor diagnostics",
          "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    // Parse args: yams doctor prune --category build-artifacts
    const char* argv[] = {"yams", "doctor", "prune", "--category", "build-artifacts"};
    // Note: This will fail if daemon not running, but that's OK for the test
    // We're just checking it doesn't run doctor diagnostics
    cli->run(5, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should NOT show doctor diagnostics output
    CHECK(output.find("Collecting system information") == std::string::npos);
}

// Note: We don't test bare "yams doctor" because it actually runs diagnostics
// which may hang or take a long time. The key fix is ensuring subcommands
// like "prune" don't trigger diagnostics.

TEST_CASE("DoctorCommand - prune help displays without errors", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    // Test that the UI frames are built correctly
    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "prune"};

    // Should not throw
    REQUIRE_NOTHROW(cli->run(3, const_cast<char**>(argv)));

    std::string output = capture.str();

    // Check for proper formatting
    CHECK(output.find("YAMS Doctor Prune") != std::string::npos);
    CHECK(output.find("build-artifacts") != std::string::npos);
    CHECK(output.find("Usage Examples") != std::string::npos);

    // Should not contain error messages (case-insensitive check)
    std::string lowerOutput = output;
    std::transform(lowerOutput.begin(), lowerOutput.end(), lowerOutput.begin(), ::tolower);

    // Allow "error" in words like "stderr" but not standalone
    bool hasError = lowerOutput.find(" error") != std::string::npos ||
                    lowerOutput.find("error ") != std::string::npos ||
                    lowerOutput.find("failed") != std::string::npos;
    CHECK_FALSE(hasError);
}

TEST_CASE("DoctorCommand - dedupe help displays correctly", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "dedupe", "--help"};
    (void)cli->run(4, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should show dedupe options
    CHECK(output.find("--mode") != std::string::npos);
    CHECK(output.find("--strategy") != std::string::npos);
    CHECK(output.find("--apply") != std::string::npos);
    CHECK(output.find("semantic") != std::string::npos);
    CHECK(output.find("--semantic-threshold") != std::string::npos);
}

TEST_CASE("DoctorCommand - repair subcommand help displays correctly", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "repair", "--help"};
    (void)cli->run(4, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should show repair options
    CHECK(output.find("--embeddings") != std::string::npos);
    CHECK(output.find("--fts5") != std::string::npos);
}

TEST_CASE("DoctorCommand - repair with no flags does not fall through to full diagnostics",
          "[cli][doctor][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "doctor", "repair"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("Nothing to repair.") != std::string::npos);
    CHECK(output.find("Collecting system information") == std::string::npos);
}

TEST_CASE("DoctorCommand - validate help displays correctly", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "validate", "--help"};
    (void)cli->run(4, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should show validate options
    CHECK(output.find("--graph") != std::string::npos);
}

TEST_CASE("DoctorCommand - validate with no flags does not run full doctor",
          "[cli][doctor][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "doctor", "validate"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("Nothing to validate. Use --graph.") != std::string::npos);
    CHECK(output.find("Collecting system information") == std::string::npos);
}

TEST_CASE("DoctorCommand - tuning help displays correctly", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "tuning", "--help"};
    (void)cli->run(4, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should show tuning options
    CHECK(output.find("--apply") != std::string::npos);
}

TEST_CASE("DoctorCommand - top-level help displays all subcommands", "[cli][doctor][catch2]") {
    CliTestHelper helper;

    CaptureStdout capture;

    auto cli = helper.makeCli();
    const char* argv[] = {"yams", "doctor", "--help"};
    (void)cli->run(3, const_cast<char**>(argv));

    std::string output = capture.str();

    // Should list available subcommands
    CHECK(output.find("prune") != std::string::npos);
    CHECK(output.find("dedupe") != std::string::npos);
    CHECK(output.find("repair") != std::string::npos);
}

TEST_CASE("DoctorCommand - plugin missing target fails cleanly without full doctor fallback",
          "[cli][doctor][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "doctor", "plugin", "definitely-not-a-real-plugin"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("Plugin Doctor: definitely-not-a-real-plugin") != std::string::npos);
    CHECK(output.find("Not found as path or name in default dirs") != std::string::npos);
    CHECK(output.find("Collecting system information") == std::string::npos);
}

TEST_CASE("DoctorCommand - reports non-vec0 vector schema with fix hint",
          "[cli][doctor][vec0][catch2]") {
    CliTestHelper helper;

    const fs::path dataDir = helper.tempDir / "data";
    fs::create_directories(dataDir);
    const fs::path dbPath = dataDir / "vectors.db";

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
    char* err = nullptr;
    REQUIRE(sqlite3_exec(db,
                         "CREATE TABLE doc_embeddings(rowid INTEGER PRIMARY KEY, embedding BLOB)",
                         nullptr, nullptr, &err) == SQLITE_OK);
    if (err) {
        sqlite3_free(err);
    }
    sqlite3_close(db);

    CaptureStdout capture;
    const int rc = helper.runCommand({"yams", "doctor"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("doc_embeddings table not using vec0 virtual table") != std::string::npos);
    CHECK(output.find("yams doctor --recreate-vectors --stop-daemon") != std::string::npos);
}

TEST_CASE("DoctorCommand - tuning baseline proposes the daemon's own defaults",
          "[cli][doctor][tuning][catch2]") {
    using yams::daemon::TuneAdvisor;
    std::ostringstream os;
    yams::cli::doctor::DoctorContext::applyTuningBaseline(os, false);

    std::map<std::string, std::string> proposed;
    std::istringstream lines(os.str());
    std::string line;
    while (std::getline(lines, line)) {
        const auto eq = line.find(" = ");
        if (line.rfind("  tuning.", 0) == 0 && eq != std::string::npos) {
            proposed[line.substr(2, eq - 2)] = line.substr(eq + 3);
        }
    }
    REQUIRE_FALSE(proposed.empty());
    // A doctor baseline that disagrees with TuneAdvisor rewrites defaults as overrides.
    CHECK(proposed.at("tuning.worker_poll_ms") == std::to_string(TuneAdvisor::workerPollMs()));
    CHECK(proposed.at("tuning.pool_cooldown_ms") == std::to_string(TuneAdvisor::poolCooldownMs()));
    CHECK(proposed.at("tuning.pool_ipc_min") == std::to_string(TuneAdvisor::poolMinSizeIpc()));
    CHECK(proposed.at("tuning.pool_ipc_max") == std::to_string(TuneAdvisor::poolMaxSizeIpc()));
    CHECK(proposed.at("tuning.pool_io_min") == std::to_string(TuneAdvisor::poolMinSizeIpcIo()));
    CHECK(proposed.at("tuning.pool_io_max") == std::to_string(TuneAdvisor::poolMaxSizeIpcIo()));
    CHECK(proposed.at("tuning.idle_shrink_hold_ms") ==
          std::to_string(TuneAdvisor::idleShrinkHoldMs()));
    CHECK(proposed.at("tuning.backpressure_read_pause_ms") ==
          std::to_string(TuneAdvisor::backpressureReadPauseMs()));
}

TEST_CASE("DoctorCommand - ensureDaemonStoppedForRecreate handles stop-daemon flag and timeouts",
          "[cli][doctor][recreate_vectors][catch2]") {
    using yams::Error;
    using yams::ErrorCode;
    using yams::Result;
    using yams::cli::doctor::ensureDaemonStoppedForRecreate;

    SECTION("daemon not running succeeds without calling stop hook") {
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, []() { return false; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Result<void>{};
            });
        CHECK(res.has_value());
        CHECK(stopCalls == 0);
    }

    SECTION("daemon running without --stop-daemon returns actionable error") {
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/false, []() { return true; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Result<void>{};
            });
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::InvalidState);
        CHECK(res.error().message.find("yams daemon stop") != std::string::npos);
        CHECK(res.error().message.find("--stop-daemon") != std::string::npos);
        CHECK(stopCalls == 0);
    }

    SECTION("daemon running with --stop-daemon stops cleanly after polling") {
        int runningChecks = 0;
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, [&]() { return ++runningChecks <= 3; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Result<void>{};
            },
            std::chrono::milliseconds(500), std::chrono::milliseconds(5));
        CHECK(res.has_value());
        CHECK(stopCalls == 1);
        CHECK(runningChecks >= 4);
    }

    SECTION("daemon running with --stop-daemon propagates stop failure when daemon stays up") {
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, []() { return true; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Error{ErrorCode::NetworkError, "connection refused"};
            },
            std::chrono::milliseconds(50), std::chrono::milliseconds(5));
        REQUIRE_FALSE(res.has_value());
        CHECK(stopCalls == 1);
        CHECK(res.error().message.find("failed to stop running daemon") != std::string::npos);
    }

    SECTION("daemon running with --stop-daemon polls after shutdown disconnect until exit") {
        int runningChecks = 0;
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, [&]() { return ++runningChecks <= 3; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Error{ErrorCode::NetworkError, "End of file"};
            },
            std::chrono::milliseconds(500), std::chrono::milliseconds(5));
        CHECK(res.has_value());
        CHECK(stopCalls == 1);
        CHECK(runningChecks >= 4);
    }

    SECTION("daemon running with --stop-daemon returns disconnect error if daemon stays up") {
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, []() { return true; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Error{ErrorCode::NetworkError, "Connection reset by peer"};
            },
            std::chrono::milliseconds(25), std::chrono::milliseconds(5));
        REQUIRE_FALSE(res.has_value());
        CHECK(stopCalls == 1);
        CHECK(res.error().message.find("failed to stop running daemon: Connection reset") !=
              std::string::npos);
    }

    SECTION("daemon running with --stop-daemon times out if daemon does not exit") {
        int stopCalls = 0;
        auto res = ensureDaemonStoppedForRecreate(
            /*stopDaemon=*/true, []() { return true; },
            [&]() -> Result<void> {
                ++stopCalls;
                return Result<void>{};
            },
            std::chrono::milliseconds(25), std::chrono::milliseconds(5));
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::Timeout);
        CHECK(stopCalls == 1);
        CHECK(res.error().message.find("timed out waiting for daemon to stop") !=
              std::string::npos);
    }
}

TEST_CASE("DoctorCommand - --recreate-vectors --dim 1024 --stop-daemon works when daemon stopped",
          "[cli][doctor][recreate_vectors][catch2]") {
    CliTestHelper helper;
    const std::string fakeSocket = (helper.tempDir / "nonexistent.sock").string();
    yams::test::ScopedEnvVar socketEnv("YAMS_DAEMON_SOCKET", fakeSocket);
    yams::test::ScopedEnvVar socketPathEnv("YAMS_DAEMON_SOCKET_PATH", fakeSocket);
    const fs::path dataDir = helper.tempDir / "data";
    fs::create_directories(dataDir);

    CaptureStdout capture;
    const int rc = helper.runCommand(
        {"yams", "doctor", "--recreate-vectors", "--dim", "1024", "--stop-daemon"});
    const std::string output = capture.str();
    INFO(output);

    CHECK(rc == 0);
    CHECK(output.find("Vector tables at dim 1024") != std::string::npos);
    CHECK(fs::exists(dataDir / "vectors.db"));
}
