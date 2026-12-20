#include <catch2/catch_test_macros.hpp>

#include <yams/cli/daemon_helpers.h>
#include <yams/cli/plugin_helpers.h>
#include <yams/cli/plugin_util.h>
#include <yams/cli/yams_cli.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "../../common/test_helpers_catch2.h"

namespace fs = std::filesystem;

namespace {

struct CliTestHelper {
    fs::path tempDir;
    fs::path dataDir;
    fs::path configPath;
    std::optional<yams::test::ScopedEnvVar> embeddedEnv;
    std::optional<yams::test::ScopedEnvVar> inDaemonEnv;
    std::optional<yams::test::ScopedEnvVar> socketEnv;
    std::optional<yams::test::ScopedEnvVar> socketAliasEnv;
    std::optional<yams::test::ScopedEnvVar> configEnv;
    std::optional<yams::test::ScopedEnvVar> dataEnv;
    std::optional<yams::test::ScopedEnvVar> vectorsEnv;
    std::optional<yams::test::ScopedEnvVar> modelsEnv;
    std::optional<yams::test::ScopedEnvVar> watcherEnv;
    std::optional<yams::test::ScopedEnvVar> nonInteractiveEnv;
    std::optional<yams::test::ScopedEnvVar> disableDaemonEnv;

    CliTestHelper() {
        yams::cli::cli_pool_reset_for_test();
        tempDir = yams::test::make_temp_dir("yams_plugin_catch2_test_");
        dataDir = tempDir / "data";
        configPath = tempDir / "config.toml";
        fs::create_directories(dataDir);

        embeddedEnv.emplace(std::string("YAMS_EMBEDDED"), std::optional<std::string>("1"));
        inDaemonEnv.emplace(std::string("YAMS_IN_DAEMON"), std::nullopt);
        socketEnv.emplace(std::string("YAMS_DAEMON_SOCKET"), std::nullopt);
        socketAliasEnv.emplace(std::string("YAMS_DAEMON_SOCKET_PATH"), std::nullopt);
        configEnv.emplace("YAMS_CONFIG", configPath.string());
        dataEnv.emplace("YAMS_DATA_DIR", dataDir.string());
        vectorsEnv.emplace(std::string("YAMS_DISABLE_VECTORS"), std::optional<std::string>("1"));
        modelsEnv.emplace(std::string("YAMS_SKIP_MODEL_LOADING"), std::optional<std::string>("1"));
        watcherEnv.emplace(std::string("YAMS_DISABLE_SESSION_WATCHER"),
                           std::optional<std::string>("1"));
        nonInteractiveEnv.emplace(std::string("YAMS_NON_INTERACTIVE"),
                                  std::optional<std::string>("1"));
        disableDaemonEnv.emplace(std::string("YAMS_CLI_DISABLE_DAEMON_AUTOSTART"),
                                 std::optional<std::string>("1"));
    }

    ~CliTestHelper() {
        yams::cli::cli_pool_reset_for_test();
        disableDaemonEnv.reset();
        nonInteractiveEnv.reset();
        watcherEnv.reset();
        modelsEnv.reset();
        vectorsEnv.reset();
        dataEnv.reset();
        configEnv.reset();
        socketAliasEnv.reset();
        socketEnv.reset();
        inDaemonEnv.reset();
        embeddedEnv.reset();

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

class CaptureStderr {
public:
    CaptureStderr() : oldCerr_(std::cerr.rdbuf(buffer_.rdbuf())) {}
    ~CaptureStderr() { std::cerr.rdbuf(oldCerr_); }

    std::string str() const { return buffer_.str(); }

    CaptureStderr(const CaptureStderr&) = delete;
    CaptureStderr& operator=(const CaptureStderr&) = delete;

private:
    std::ostringstream buffer_;
    std::streambuf* oldCerr_;
};

} // namespace

TEST_CASE("plugin dedupe roots preserves first lexical identity", "[cli][plugin][catch2]") {
    const fs::path first = fs::path("/tmp") / "yams" / ".." / "yams" / "plugins";
    const fs::path duplicate = fs::path("/tmp") / "yams" / "plugins";
    const fs::path second = fs::path("/tmp") / "other" / "plugins";

    const auto roots = yams::cli::plugin::dedupePluginRoots({first, duplicate, second, first});

    REQUIRE(roots.size() == 2);
    CHECK(roots[0] == first);
    CHECK(roots[1] == second);
}

TEST_CASE("PluginCommand - trust status reports defaults cleanly", "[cli][plugin][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "plugin", "trust", "status"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("Plugin trust/discovery status") != std::string::npos);
    CHECK(output.find("Trust file:") != std::string::npos);
    CHECK(output.find("Effective scan roots") != std::string::npos);
}

TEST_CASE("PluginCommand - list handles temp store without crashing", "[cli][plugin][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const int rc = helper.runCommand({"yams", "plugin", "list"});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("terminate") == std::string::npos);
}

TEST_CASE("PluginCommand - search reads local catalog file", "[cli][plugin][catch2]") {
    CliTestHelper helper;
    CaptureStdout capture;

    const fs::path catalogPath = helper.tempDir / "catalog.json";
    std::ofstream out(catalogPath);
    out << R"({"plugins":[)"
        << R"({"name":"onnx","transport":"native","repo":"https://example.invalid/onnx","interfaces":["model_provider_v1","onnx_request_v1"]},)"
        << R"({"name":"glint","transport":"native","interfaces":["entity_extractor_v2"]})"
        << R"(]})";
    out.close();

    const int rc = helper.runCommand({"yams", "plugin", "search", "--index", catalogPath.string()});
    const std::string output = capture.str();

    CHECK(rc == 0);
    CHECK(output.find("Plugins (2):") != std::string::npos);
    CHECK(output.find("onnx [native]") != std::string::npos);
    CHECK(output.find("entity_extractor_v2") != std::string::npos);
}

TEST_CASE("PluginCommand - search failures write to stderr and exit nonzero",
          "[cli][plugin][catch2][exit-code]") {
    CliTestHelper helper;

    SECTION("missing catalog index fails") {
        CaptureStdout out;
        CaptureStderr err;
        const fs::path missing = helper.tempDir / "missing.json";
        const int rc = helper.runCommand({"yams", "plugin", "search", "--index", missing.string()});
        CHECK(rc != 0);
        CHECK(out.str().empty());
        CHECK(err.str().find("Catalog not found") != std::string::npos);
    }

    SECTION("malformed catalog index fails") {
        const fs::path bad = helper.tempDir / "bad.json";
        std::ofstream f(bad);
        f << "{not valid json";
        f.close();

        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "search", "--index", bad.string()});
        CHECK(rc != 0);
        CHECK(out.str().empty());
        CHECK(err.str().find("Failed to read catalog") != std::string::npos);
    }
}

TEST_CASE("PluginCommand - daemon RPC failures write to stderr and exit nonzero",
          "[cli][plugin][catch2][exit-code]") {
    CliTestHelper helper;
    yams::test::ScopedEnvVar embeddedOff("YAMS_EMBEDDED", std::string("0"));
    const fs::path missingSock = helper.tempDir / "missing-daemon.sock";
    yams::test::ScopedEnvVar pinnedSock("YAMS_DAEMON_SOCKET_PATH", missingSock.string());

    const std::vector<std::vector<std::string>> cmds = {
        {"yams", "plugin", "list"},
        {"yams", "plugin", "info", "foo"},
        {"yams", "plugin", "health"},
        {"yams", "plugin", "scan"},
        {"yams", "plugin", "load", "foo"},
        {"yams", "plugin", "unload", "foo"},
        {"yams", "plugin", "trust", "list"},
        {"yams", "plugin", "trust", "add", "/tmp/x"},
        {"yams", "plugin", "trust", "remove", "/tmp/x"},
        {"yams", "plugin", "trust", "reset"},
    };

    for (const auto& args : cmds) {
        DYNAMIC_SECTION("subcommand fails cleanly: " << args[2]
                                                     << (args.size() > 3 ? " " + args[3] : "")) {
            yams::cli::cli_pool_reset_for_test();
            CaptureStdout out;
            CaptureStderr err;
            const int rc = helper.runCommand(args);
            CHECK(rc != 0);
            CHECK(out.str().empty());
            CHECK_FALSE(err.str().empty());
        }
    }

    SECTION("trust status remains exit 0 even when daemon socket is unreachable") {
        yams::cli::cli_pool_reset_for_test();
        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "trust", "status"});
        CHECK(rc == 0);
        CHECK(out.str().find("Plugin trust/discovery status") != std::string::npos);
        CHECK(err.str().empty());
    }
}

TEST_CASE("PluginCommand - daemon acquire failure writes to stderr and exits nonzero",
          "[cli][plugin][catch2][exit-code]") {
    CliTestHelper helper;
    const fs::path missingSock = helper.tempDir / "acquire-missing.sock";
    std::ofstream cfgOut(helper.configPath);
    cfgOut << "[daemon]\n"
           << "socket_path = \"" << missingSock.generic_string() << "\"\n";
    cfgOut.close();

    yams::test::ScopedEnvVar embeddedOff("YAMS_EMBEDDED", std::string("0"));
    yams::cli::cli_pool_reset_for_test();

    CaptureStdout out;
    CaptureStderr err;
    const int rc = helper.runCommand({"yams", "plugin", "list"});
    CHECK(rc != 0);
    CHECK(out.str().empty());
    CHECK_FALSE(err.str().empty());
}

TEST_CASE("PluginCommand - embedded empty vs not-found exit codes",
          "[cli][plugin][catch2][exit-code]") {
    CliTestHelper helper;

    SECTION("empty list exits 0") {
        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "list"});
        CHECK(rc == 0);
        CHECK(out.str().find("Loaded plugins (0):") != std::string::npos);
        CHECK(err.str().empty());
    }

    SECTION("empty health without name exits 0") {
        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "health"});
        CHECK(rc == 0);
        CHECK(out.str().find("No plugins loaded.") != std::string::npos);
        CHECK(err.str().empty());
    }

    SECTION("info nonexistent exits nonzero on stderr") {
        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "info", "nonexistent"});
        CHECK(rc != 0);
        CHECK(out.str().empty());
        CHECK(err.str().find("Plugin not found: nonexistent") != std::string::npos);
    }

    SECTION("health nonexistent exits nonzero on stderr even when 0 plugins loaded") {
        CaptureStdout out;
        CaptureStderr err;
        const int rc = helper.runCommand({"yams", "plugin", "health", "nonexistent"});
        CHECK(rc != 0);
        CHECK(out.str().empty());
        CHECK(err.str().find("Plugin not found: nonexistent") != std::string::npos);
    }
}

TEST_CASE("plugin::handle_plugin_rpc_error throws CLI::RuntimeError and prints readiness to stderr",
          "[cli][plugin][catch2][exit-code]") {
    yams::daemon::StatusResponse status;
    status.lifecycleState = "Starting";
    status.readinessStates["plugins"] = false;

    CaptureStdout out;
    CaptureStderr err;
    bool threw = false;
    int exitCode = 0;
    try {
        yams::cli::plugin::handle_plugin_rpc_error(
            yams::Error{yams::ErrorCode::InvalidState, "Plugins not ready"},
            [&]() -> yams::cli::plugin::StatusResult { return status; }, "Plugin load");
    } catch (const CLI::RuntimeError& e) {
        threw = true;
        exitCode = e.get_exit_code();
    }

    CHECK(threw);
    CHECK(exitCode == 1);
    CHECK(out.str().empty());
    CHECK(err.str().find("readiness.plugins=false") != std::string::npos);
}

TEST_CASE("PluginCommand - plugin search honors --json", "[cli][plugin][json][catch2]") {
    CliTestHelper helper;
    const fs::path catalogPath = helper.tempDir / "index.json";
    {
        std::ofstream out(catalogPath);
        out << R"({"plugins":[{"name":"demo","transport":"abi","interfaces":["extractor_v1"]}]})";
    }

    CaptureStdout out;
    CaptureStderr err;
    const int rc =
        helper.runCommand({"yams", "--json", "plugin", "search", "--index", catalogPath.string()});
    CHECK(rc == 0);
    CHECK(err.str().empty());
    auto parsed = nlohmann::json::parse(out.str(), nullptr, false);
    REQUIRE_FALSE(parsed.is_discarded());
    REQUIRE(parsed.contains("plugins"));
    REQUIRE(parsed["plugins"].is_array());
    REQUIRE(parsed["plugins"].size() == 1);
    CHECK(parsed["plugins"][0].value("name", "") == "demo");
}
