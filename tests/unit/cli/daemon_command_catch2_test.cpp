// CLI Daemon Command tests
// Catch2 migration from GTest (yams-3s4 / yams-cli)
//
// Tests for daemon command CLI parsing.

#include <catch2/catch_test_macros.hpp>

#include <nlohmann/json.hpp>
#include <CLI/CLI.hpp>

#include <yams/cli/command.h>
#include <yams/cli/yams_cli.h>
#include <yams/daemon/client/process_discovery.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "../../common/isolated_daemon_env.h"
#include "../../common/test_helpers_catch2.h"

#ifndef _WIN32
#include <csignal>
#include <unistd.h>
#include <sys/wait.h>
#endif

// Factory is declared in command registry translation unit
namespace yams::cli {
std::unique_ptr<ICommand> createDaemonCommand();
}

using yams::cli::ICommand;

namespace {

namespace fs = std::filesystem;

struct CliTestHelper {
    fs::path tempDir;
    fs::path socketPath;
    fs::path pidFile;
    std::optional<yams::test::ScopedEnvVar> configEnv;
    std::optional<yams::test::ScopedEnvVar> dataEnv;
    std::optional<yams::test::ScopedEnvVar> nonInteractiveEnv;
    std::optional<yams::test::ScopedEnvVar> disableDaemonEnv;

    CliTestHelper() {
        tempDir = yams::test::make_temp_dir("yd_");
        fs::create_directories(tempDir / "data");
        socketPath = tempDir / "d.sock";
        pidFile = tempDir / "configured-daemon.pid";

        {
            std::ofstream cfg(tempDir / "config.toml");
            cfg << "[version]\n";
            cfg << "config_version = 3\n";
            cfg << "[daemon]\n";
            cfg << "socket_path = \"" << socketPath.string() << "\"\n";
            cfg << "pid_file = \"" << pidFile.string() << "\"\n";
        }

        configEnv.emplace("YAMS_CONFIG", (tempDir / "config.toml").string());
        dataEnv.emplace("YAMS_DATA_DIR", (tempDir / "data").string());
        nonInteractiveEnv.emplace(std::string("YAMS_NON_INTERACTIVE"),
                                  std::optional<std::string>("1"));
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

    int runCommand(const std::vector<std::string>& args) {
        auto cli = std::make_unique<yams::cli::YamsCLI>();
        std::vector<char*> argv;
        argv.reserve(args.size());
        for (const auto& arg : args) {
            argv.push_back(const_cast<char*>(arg.c_str()));
        }
        return cli->run(static_cast<int>(argv.size()), argv.data());
    }
};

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

#ifndef _WIN32
struct ChildGuard {
    pid_t pid{-1};

    ~ChildGuard() {
        if (pid <= 0) {
            return;
        }
        (void)::kill(pid, SIGKILL);
        int status = 0;
        (void)::waitpid(pid, &status, 0);
    }
};

TEST_CASE("DaemonCommand - stale pid identity does not authorize termination",
          "[cli][daemon][lifecycle][catch2]") {
    CliTestHelper helper;
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        for (;;) {
            ::pause();
        }
    }

    ChildGuard childGuard{child};

    nlohmann::json staleIdentity = {
        {"v", 1},
        {"pid", child},
        {"start_ns", std::uint64_t{1}},
        {"token", "stale"},
        {"exe", "/definitely/not/the/live/process"},
    };
    std::ofstream(helper.pidFile) << staleIdentity.dump();

    CHECK_FALSE(yams::daemon::client::pidFileIdentifiesLiveDaemon(helper.pidFile, child));
    CHECK(helper.runCommand({"yams", "daemon", "stop", "--force", "--socket",
                             helper.socketPath.string(), "--pid-file", helper.pidFile.string()}) ==
          0);
    CHECK(::kill(child, 0) == 0);

    std::ofstream(helper.pidFile) << child;
    CHECK_FALSE(yams::daemon::client::pidFileIdentifiesLiveDaemon(helper.pidFile, child));

    std::ofstream(helper.pidFile) << R"({"pid":18446744073709551615})";
    CHECK(helper.runCommand({"yams", "daemon", "stop", "--force", "--socket",
                             helper.socketPath.string(), "--pid-file", helper.pidFile.string()}) ==
          0);

    std::ofstream(helper.pidFile) << "123 trailing";
    CHECK(helper.runCommand({"yams", "daemon", "stop", "--force", "--socket",
                             helper.socketPath.string(), "--pid-file", helper.pidFile.string()}) ==
          0);
}

TEST_CASE("DaemonCommand - data lock metadata does not authorize termination",
          "[cli][daemon][lifecycle][catch2]") {
    CliTestHelper helper;
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        ::execl("/bin/sleep", "yams-daemon", "30", nullptr);
        _exit(127);
    }
    ChildGuard childGuard{child};
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    REQUIRE(::kill(child, 0) == 0);
    CHECK_FALSE(yams::daemon::client::isLiveDaemonProcess(child));

    nlohmann::json staleLock = {
        {"pid", child},
        {"socket", helper.socketPath.string()},
        {"timestamp", 0},
    };
    std::ofstream(helper.tempDir / "data" / ".yams-lock") << staleLock.dump();

    CHECK(helper.runCommand({"yams", "daemon", "stop", "--force", "--socket",
                             helper.socketPath.string(), "--pid-file", helper.pidFile.string()}) ==
          0);
    CHECK(::kill(child, 0) == 0);
}
#endif

TEST_CASE("DaemonCommand - parses unordered flags with help without executing",
          "[cli][daemon][catch2]") {
    CLI::App app{"yams"};
    auto daemonCmd = yams::cli::createDaemonCommand();
    daemonCmd->registerCommand(app, /*cli*/ nullptr);

    std::vector<const char*> argv = {
        "yams",        "daemon",         "start",           "--foreground",
        "--log-level", "debug",          "--socket",        "/tmp/yams-test.sock",
        "--data-dir",  "/tmp/yams-data", "--pid-file",      "/tmp/yams.pid",
        "--config",    "/tmp/yams.toml", "--daemon-binary", "/usr/bin/true",
        "--help" // ensure callback is not executed
    };

    // Expect a help exception; parse should accept all options before emitting help
    bool gotHelp = false;
    bool gotParseError = false;
    std::string parseErrorMsg;

    try {
        app.parse(static_cast<int>(argv.size()), const_cast<char**>(argv.data()));
        FAIL("Expected CLI::CallForHelp to be thrown");
    } catch (const CLI::CallForHelp&) {
        gotHelp = true;
    } catch (const CLI::ParseError& e) {
        gotParseError = true;
        parseErrorMsg = e.what();
    }

    CHECK(gotHelp);
    if (gotParseError) {
        FAIL("Unexpected parse error: " << parseErrorMsg);
    }
}

TEST_CASE("DaemonCommand - status reports non-running daemon cleanly", "[cli][daemon][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc =
        helper.runCommand({"yams", "daemon", "status", "--socket", helper.socketPath.string()});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("YAMS daemon is ") != std::string::npos);
    CHECK(output.find("terminate") == std::string::npos);
}

TEST_CASE("DaemonCommand - doctor shows configured pid file", "[cli][daemon][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "daemon", "doctor"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find(helper.pidFile.string()) != std::string::npos);
}

TEST_CASE("DaemonCommand - doctor prints diagnostics without daemon", "[cli][daemon][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc =
        helper.runCommand({"yams", "daemon", "doctor", "--socket", helper.socketPath.string()});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("=== YAMS Daemon Doctor ===") != std::string::npos);
    CHECK(output.find("IPC & Files:") != std::string::npos);
    CHECK(output.find("PID Check:") != std::string::npos);
}

TEST_CASE("DaemonCommand - parses equals-style flags with help", "[cli][daemon][catch2]") {
    CLI::App app{"yams"};
    auto daemonCmd = yams::cli::createDaemonCommand();
    daemonCmd->registerCommand(app, /*cli*/ nullptr);

    std::vector<const char*> argv = {"yams",
                                     "daemon",
                                     "start",
                                     "--log-level=debug",
                                     "--socket=/tmp/yams-test.sock",
                                     "--data-dir=/tmp/yams-data",
                                     "--pid-file=/tmp/yams.pid",
                                     "--config=/tmp/yams.toml",
                                     "--daemon-binary=/usr/bin/true",
                                     "--foreground",
                                     "--help"};

    bool gotHelp = false;
    bool gotParseError = false;
    std::string parseErrorMsg;

    try {
        app.parse(static_cast<int>(argv.size()), const_cast<char**>(argv.data()));
        FAIL("Expected CLI::CallForHelp to be thrown");
    } catch (const CLI::CallForHelp&) {
        gotHelp = true;
    } catch (const CLI::ParseError& e) {
        gotParseError = true;
        parseErrorMsg = e.what();
    }

    CHECK(gotHelp);
    if (gotParseError) {
        FAIL("Unexpected parse error: " << parseErrorMsg);
    }
}

#if defined(__linux__)
namespace {

std::vector<std::string> readLines(const fs::path& file) {
    std::vector<std::string> lines;
    std::ifstream in(file);
    for (std::string line; std::getline(in, line);) {
        lines.push_back(line);
    }
    return lines;
}

std::optional<std::string> argAfter(const std::vector<std::string>& argv, const std::string& flag) {
    for (std::size_t i = 0; i + 1 < argv.size(); ++i) {
        if (argv[i] == flag) {
            return argv[i + 1];
        }
    }
    return std::nullopt;
}

// A stand-in for yams-daemon that records its arguments and reports a successful start.
fs::path writeRecordingLauncher(const fs::path& dir, const fs::path& argvFile) {
    fs::create_directories(dir);
    const auto script = dir / "record-daemon.sh";
    {
        std::ofstream out(script);
        out << "#!/bin/sh\nprintf '%s\\n' \"$@\" > '" << argvFile.string() << "'\nexit 0\n";
    }
    fs::permissions(script, fs::perms::owner_all, fs::perm_options::add);
    return script;
}

} // namespace

TEST_CASE("DaemonCommand - start with --socket keeps it, its own PID file and log, and leaves "
          "the live default daemon alone",
          "[cli][daemon][start][isolation][catch2]") {
    // Reproduces the 2026-11-22 report in isolation: the user's config names a shared socket
    // and PID file, a live daemon holds that PID file, and YAMS_DAEMON_SOCKET points elsewhere.
    yams::test::IsolatedDaemonEnv env{"yams_cli_iso_"};
    const auto sharedSocket = env.root() / "shared" / "yams-daemon.sock";
    const auto sharedPid = env.root() / "shared" / "yams-daemon.pid";
    env.writeUserConfig(sharedSocket, sharedPid);
    fs::create_directories(sharedPid.parent_path());

    yams::test::FakeLiveDaemon liveDefault(env.root() / "fakebin", sharedSocket);
    const nlohmann::json record = {
        {"v", 1},
        {"pid", liveDefault.pid()},
        {"start_ns", yams::daemon::client::processStartTimeNs(liveDefault.pid())},
        {"token", "live-default"},
        {"exe", fs::weakly_canonical(liveDefault.exe()).string()},
    };
    std::ofstream(sharedPid) << record.dump();
    REQUIRE(yams::daemon::client::pidFileIdentifiesLiveDaemon(sharedPid, liveDefault.pid()));

    const auto scratchSocket = env.root() / "x" / "yft.sock";
    const auto scratchData = env.root() / "scratch";
    fs::create_directories(scratchData);
    env.set("YAMS_DAEMON_SOCKET", env.root() / "env" / "other.sock");

    const auto argvFile = env.root() / "launched-argv.txt";
    const auto launcher = writeRecordingLauncher(env.root() / "bin", argvFile);

    auto cli = std::make_unique<yams::cli::YamsCLI>();
    std::vector<std::string> args = {"yams",
                                     "daemon",
                                     "start",
                                     "--no-wait",
                                     "--socket",
                                     scratchSocket.string(),
                                     "--data-dir",
                                     scratchData.string(),
                                     "--daemon-binary",
                                     launcher.string()};
    std::vector<char*> argv;
    for (auto& a : args) {
        argv.push_back(a.data());
    }
    CHECK(cli->run(static_cast<int>(argv.size()), argv.data()) == 0);

    const auto launched = readLines(argvFile);
    REQUIRE_FALSE(launched.empty());
    // 1. The explicit socket wins over config socket_path, YAMS_DAEMON_SOCKET and discovery.
    CHECK(argAfter(launched, "--socket") == scratchSocket.string());
    // 2. The PID file is derived from that socket, never the shared one.
    CHECK(argAfter(launched, "--pid-file") == (env.root() / "x" / "yft.pid").string());
    CHECK(argAfter(launched, "--pid-file") != sharedPid.string());
    // 5. The log goes under the scratch data dir, not the default state log.
    CHECK(argAfter(launched, "--log-file") == (scratchData / "daemon.log").string());
    CHECK(argAfter(launched, "--data-dir") == scratchData.string());
    // 4. The live daemon of the other store is untouched.
    CHECK(liveDefault.alive());
}
#endif

TEST_CASE("DaemonCommand - parses status detailed UX flags", "[cli][daemon][catch2]") {
    CLI::App app{"yams"};
    auto daemonCmd = yams::cli::createDaemonCommand();
    daemonCmd->registerCommand(app, /*cli*/ nullptr);

    std::vector<const char*> argv = {
        "yams",  "daemon", "status", "--socket=/tmp/yams-test.sock", "-d",
        "--help" // ensure callback is not executed
    };

    bool gotHelp = false;
    bool gotParseError = false;
    std::string parseErrorMsg;

    try {
        app.parse(static_cast<int>(argv.size()), const_cast<char**>(argv.data()));
        FAIL("Expected CLI::CallForHelp to be thrown");
    } catch (const CLI::CallForHelp&) {
        gotHelp = true;
    } catch (const CLI::ParseError& e) {
        gotParseError = true;
        parseErrorMsg = e.what();
    }

    CHECK(gotHelp);
    if (gotParseError) {
        FAIL("Unexpected parse error: " << parseErrorMsg);
    }
}

TEST_CASE("DaemonCommand - parses start --no-wait and --ready-timeout flags",
          "[cli][daemon][catch2]") {
    CLI::App app{"yams"};
    auto daemonCmd = yams::cli::createDaemonCommand();
    daemonCmd->registerCommand(app, /*cli*/ nullptr);

    std::vector<const char*> argv = {"yams",
                                     "daemon",
                                     "start",
                                     "--no-wait",
                                     "--ready-timeout",
                                     "5",
                                     "--socket",
                                     "/tmp/yams-test.sock",
                                     "--help"};

    bool gotHelp = false;
    bool gotParseError = false;
    std::string parseErrorMsg;

    try {
        app.parse(static_cast<int>(argv.size()), const_cast<char**>(argv.data()));
        FAIL("Expected CLI::CallForHelp to be thrown");
    } catch (const CLI::CallForHelp&) {
        gotHelp = true;
    } catch (const CLI::ParseError& e) {
        gotParseError = true;
        parseErrorMsg = e.what();
    }

    CHECK(gotHelp);
    if (gotParseError) {
        FAIL("Unexpected parse error: " << parseErrorMsg);
    }
}

TEST_CASE("DaemonCommand - implicit status injection preserves flags and global options",
          "[cli][daemon][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "daemon", "--socket", helper.socketPath.string()});
    const std::string output = capture.str();
    CHECK(rc == 0);
    CHECK(output.find("YAMS daemon is ") != std::string::npos);
}

#if !defined(_WIN32)
TEST_CASE("DaemonCommand - doctor exits non-zero when socket path exceeds sun_path limit",
          "[cli][daemon][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;
    const std::string overlong = "/tmp/" + std::string(120, 'a') + ".sock";

    const int rc = helper.runCommand({"yams", "daemon", "doctor", "--socket", overlong});
    const std::string output = capture.str();
    CHECK(rc == 1);
    CHECK(output.find("Socket path too long") != std::string::npos);
}
#endif

#if !defined(__linux__)
TEST_CASE("DaemonCommand - install fails fast on non-Linux platforms", "[cli][daemon][catch2]") {
    CliTestHelper helper;
    const int rc = helper.runCommand({"yams", "daemon", "install"});
    CHECK(rc == 1);
}
#endif

TEST_CASE("DaemonCommand - status, doctor, and stop support --json and --quiet",
          "[cli][daemon][cohesiveness][catch2]") {
    CliTestHelper helper;

    SECTION("daemon status --json emits structured stopped JSON") {
        CaptureStdout capture;
        const int rc = helper.runCommand(
            {"yams", "daemon", "status", "--json", "--socket", helper.socketPath.string()});
        CHECK(rc == 0);
        const auto j = nlohmann::json::parse(capture.str());
        CHECK(j.at("running") == false);
        CHECK(j.at("status") == "stopped");
        CHECK(j.at("socket") == helper.socketPath.string());
    }

    SECTION("daemon status human mode emits start hint unless --quiet") {
        {
            CaptureStdout capture;
            const int rc = helper.runCommand(
                {"yams", "daemon", "status", "--socket", helper.socketPath.string()});
            CHECK(rc == 0);
            CHECK(capture.str().find("yams daemon start") != std::string::npos);
        }
        {
            CaptureStdout capture;
            const int rc = helper.runCommand(
                {"yams", "daemon", "status", "-q", "--socket", helper.socketPath.string()});
            CHECK(rc == 0);
            CHECK(capture.str().find("yams daemon start") == std::string::npos);
        }
    }

    SECTION("daemon doctor --json emits structured diagnostics") {
        CaptureStdout capture;
        const int rc = helper.runCommand(
            {"yams", "daemon", "doctor", "--json", "--socket", helper.socketPath.string()});
        CHECK(rc == 0);
        const auto j = nlohmann::json::parse(capture.str());
        CHECK(j.at("ok") == true);
        CHECK(j.at("socket") == helper.socketPath.string());
        CHECK(j.at("pid_file") == helper.pidFile.string());
        CHECK(j.at("hints").is_array());
    }

    SECTION("daemon stop --json emits structured not_running JSON") {
        CaptureStdout capture;
        const int rc = helper.runCommand(
            {"yams", "daemon", "stop", "--json", "--socket", helper.socketPath.string()});
        CHECK(rc == 0);
        const auto j = nlohmann::json::parse(capture.str());
        CHECK(j.at("action") == "stop");
        CHECK(j.at("stopped") == true);
        CHECK(j.at("status") == "not_running");
    }

    SECTION("daemon restart accepts launch options and validates --log-level") {
        CLI::App app{"yams"};
        auto daemonCmd = yams::cli::createDaemonCommand();
        daemonCmd->registerCommand(app, /*cli*/ nullptr);

        std::vector<const char*> okArgv = {
            "yams",        "daemon",     "restart",    "--data-dir",  "/tmp/d", "--config",
            "/tmp/c.toml", "--log-file", "/tmp/d.log", "--log-level", "debug",  "--daemon-binary",
            "/bin/true",   "--json",     "-q",         "--help",
        };
        CHECK_THROWS_AS(
            app.parse(static_cast<int>(okArgv.size()), const_cast<char**>(okArgv.data())),
            CLI::CallForHelp);

        const int badRestartRc =
            helper.runCommand({"yams", "daemon", "restart", "--log-level", "verbose"});
        CHECK(badRestartRc == 2);

        const int badStartRc =
            helper.runCommand({"yams", "daemon", "start", "--log-level", "verbose"});
        CHECK(badStartRc == 2);
    }

    SECTION("daemon log tails last N matching lines across multi-chunk (>64 KiB) files") {
        const fs::path logPath = helper.tempDir / "data" / "daemon.log";
        {
            std::ofstream out(logPath, std::ios::binary);
            // Write >80 KiB of log lines so backward tail crosses a 64 KiB chunk boundary.
            const std::string pad(120, 'x');
            for (int i = 0; i < 700; ++i) {
                const char* level = (i % 100 == 99) ? "error" : "info";
                out << "[2026-01-01 00:00:00.000] [" << level << "] line_" << i << " " << pad
                    << "\n";
            }
        }
        {
            CaptureStdout capture;
            const int rc = helper.runCommand(
                {"yams", "daemon", "log", "--socket", helper.socketPath.string(), "-n", "3"});
            CHECK(rc == 0);
            const std::string out = capture.str();
            CHECK(out.find("line_697 ") != std::string::npos);
            CHECK(out.find("line_698 ") != std::string::npos);
            CHECK(out.find("line_699 ") != std::string::npos);
            CHECK(out.find("line_696 ") == std::string::npos);
        }
        {
            CaptureStdout capture;
            const int rc =
                helper.runCommand({"yams", "daemon", "log", "--socket", helper.socketPath.string(),
                                   "-n", "2", "--level", "error"});
            CHECK(rc == 0);
            const std::string out = capture.str();
            CHECK(out.find("line_599 ") != std::string::npos);
            CHECK(out.find("line_699 ") != std::string::npos);
            CHECK(out.find("line_499 ") == std::string::npos);
        }
    }
}
