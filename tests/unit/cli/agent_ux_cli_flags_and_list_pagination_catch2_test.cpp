#include <nlohmann/json.hpp>
#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "../../common/test_helpers_catch2.h"
#include <yams/cli/command.h>
#include <yams/cli/yams_cli.h>

namespace fs = std::filesystem;

namespace yams::cli {
std::unique_ptr<ICommand> createAddCommand();
std::unique_ptr<ICommand> createUpdateCommand();
std::unique_ptr<ICommand> createGetCommand();
std::unique_ptr<ICommand> createDeleteCommand();
std::unique_ptr<ICommand> createSearchCommand();
std::unique_ptr<ICommand> createGrepCommand();
std::unique_ptr<ICommand> createStatusCommand();
std::unique_ptr<ICommand> createCatCommand();
} // namespace yams::cli

namespace {

struct StreamCapture {
    std::ostringstream output;
    std::istringstream input;
    std::streambuf* oldOutput;
    std::streambuf* oldInput;

    explicit StreamCapture(const std::string& payload = {})
        : input(payload), oldOutput(std::cout.rdbuf(output.rdbuf())),
          oldInput(std::cin.rdbuf(input.rdbuf())) {}

    ~StreamCapture() {
        std::cout.rdbuf(oldOutput);
        std::cin.rdbuf(oldInput);
        std::cin.clear();
    }
};

std::pair<int, std::string> runCli(std::vector<std::string> args, const std::string& payload = {}) {
    yams::cli::YamsCLI cli;
    std::vector<char*> argv;
    argv.reserve(args.size());
    for (auto& arg : args) {
        argv.push_back(arg.data());
    }
    StreamCapture capture(payload);
    const int code = cli.run(static_cast<int>(argv.size()), argv.data());
    return {code, capture.output.str()};
}

nlohmann::json parseJsonPayload(const std::string& raw) {
    const auto first = raw.find('{');
    const auto last = raw.rfind('}');
    REQUIRE(first != std::string::npos);
    REQUIRE(last != std::string::npos);
    REQUIRE(last >= first);
    return nlohmann::json::parse(raw.substr(first, last - first + 1));
}

struct TempCliWorkspace {
    fs::path root;
    fs::path dataDir;
    yams::test::ScopedEnvVar embeddedEnv;
    yams::test::ScopedEnvVar inDaemonEnv;
    yams::test::ScopedEnvVar socketEnv;
    yams::test::ScopedEnvVar socketAliasEnv;
    yams::test::ScopedEnvVar configEnv;
    yams::test::ScopedEnvVar dataEnv;
    yams::test::ScopedEnvVar storageEnv;
    yams::test::ScopedEnvVar vectorsEnv;
    yams::test::ScopedEnvVar modelsEnv;
    yams::test::ScopedEnvVar watcherEnv;
    yams::test::ScopedEnvVar nonInteractiveEnv;
    yams::test::ScopedEnvVar disableDaemonEnv;

    TempCliWorkspace()
        : root(fs::temp_directory_path() /
               ("yams_agent_ux_b_" +
                std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()))),
          dataDir(root / "data"), embeddedEnv("YAMS_EMBEDDED", std::optional<std::string>{"1"}),
          inDaemonEnv("YAMS_IN_DAEMON", std::nullopt),
          socketEnv("YAMS_DAEMON_SOCKET", std::nullopt),
          socketAliasEnv("YAMS_DAEMON_SOCKET_PATH", std::nullopt),
          configEnv("YAMS_CONFIG", (root / "config.toml").string()),
          dataEnv("YAMS_DATA_DIR", dataDir.string()), storageEnv("YAMS_STORAGE", dataDir.string()),
          vectorsEnv("YAMS_DISABLE_VECTORS", std::optional<std::string>{"1"}),
          modelsEnv("YAMS_SKIP_MODEL_LOADING", std::optional<std::string>{"1"}),
          watcherEnv("YAMS_DISABLE_SESSION_WATCHER", std::optional<std::string>{"1"}),
          nonInteractiveEnv("YAMS_NON_INTERACTIVE", std::optional<std::string>{"1"}),
          disableDaemonEnv("YAMS_CLI_DISABLE_DAEMON_AUTOSTART", std::optional<std::string>{"1"}) {
        fs::create_directories(dataDir);
    }

    ~TempCliWorkspace() {
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    fs::path writeFile(const std::string& name, const std::string& content) const {
        fs::path p = root / name;
        std::ofstream out(p, std::ios::binary);
        out << content;
        return p;
    }
};

} // namespace

TEST_CASE("CLI subcommands accept --format json consistently", "[cli][format][parser][catch2]") {
    auto parseWith = [](std::unique_ptr<yams::cli::ICommand> cmd, const std::string& subname,
                        const std::string& line) {
        CLI::App app{"yams"};
        cmd->registerCommand(app, nullptr);
        app.get_subcommand(subname)->callback([] {});
        REQUIRE_NOTHROW(app.parse(line));
    };

    const std::string fakeHash(64, 'a');
    parseWith(yams::cli::createAddCommand(), "add", "add --format json file.txt");
    parseWith(yams::cli::createUpdateCommand(), "update",
              "update --hash " + fakeHash + " --format json -m k=v");
    parseWith(yams::cli::createGetCommand(), "get", "get --hash " + fakeHash + " --format json");
    parseWith(yams::cli::createDeleteCommand(), "delete",
              "delete --hash " + fakeHash + " --format json");
    parseWith(yams::cli::createSearchCommand(), "search", "search hello --format json");
    parseWith(yams::cli::createGrepCommand(), "grep", "grep pattern --format json");
    parseWith(yams::cli::createStatusCommand(), "status", "status --format json");
    parseWith(yams::cli::createCatCommand(), "cat", "cat --hash " + fakeHash + " --format json");

    auto rejectFormat = [](std::unique_ptr<yams::cli::ICommand> cmd, const std::string& subname,
                           const std::string& line) {
        CLI::App app{"yams"};
        cmd->registerCommand(app, nullptr);
        app.get_subcommand(subname)->callback([] {});
        REQUIRE_THROWS_AS(app.parse(line), CLI::ParseError);
    };
    rejectFormat(yams::cli::createAddCommand(), "add", "add --format foo file.txt");
    rejectFormat(yams::cli::createUpdateCommand(), "update",
                 "update --hash " + fakeHash + " --format foo -m k=v");
    rejectFormat(yams::cli::createGetCommand(), "get", "get --hash " + fakeHash + " --format foo");
    rejectFormat(yams::cli::createDeleteCommand(), "delete",
                 "delete --hash " + fakeHash + " --format foo");
    rejectFormat(yams::cli::createSearchCommand(), "search", "search hello --format foo");
    rejectFormat(yams::cli::createGrepCommand(), "grep", "grep pattern --format foo");
    rejectFormat(yams::cli::createStatusCommand(), "status", "status --format foo");
    rejectFormat(yams::cli::createCatCommand(), "cat", "cat --hash " + fakeHash + " --format foo");
}

TEST_CASE("AddCommand supports --format json top-level hash, --hash-only, and comma metadata",
          "[cli][add][format][hash-only][metadata][catch2]") {
    TempCliWorkspace ws;
    const auto f1 = ws.writeFile("alpha.txt", "alpha document content");
    const auto f2 = ws.writeFile("beta.txt", "beta document content");

    SECTION("--format json emits top-level hash alongside results and summary") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "add",
                                       f1.string(), "--format", "json", "--no-embeddings"});
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        REQUIRE(j.contains("results"));
        REQUIRE(j["results"].size() == 1);
        REQUIRE(j.contains("summary"));
        REQUIRE(j.contains("hash"));
        CHECK(j["hash"].get<std::string>().size() == 64);
        CHECK(j["hash"] == j["results"][0]["hash"]);
    }

    SECTION("--hash-only prints only the 64-char hash and exits non-zero on missing file") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "add",
                                       f2.string(), "--hash-only", "--no-embeddings"});
        REQUIRE(rc == 0);
        std::string trimmed = out;
        while (!trimmed.empty() && (trimmed.back() == '\n' || trimmed.back() == '\r')) {
            trimmed.pop_back();
        }
        CHECK(trimmed.size() == 64);
        CHECK(trimmed.find(' ') == std::string::npos);
        CHECK(trimmed.find("Summary") == std::string::npos);

        const auto [failRc, failOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "add",
                    (ws.root / "does_not_exist.txt").string(), "--hash-only", "--no-embeddings"});
        CHECK(failRc != 0);
    }

    SECTION("-m preserves commas inside values while splitting next key=value") {
        const auto [addRc, addOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "add", f1.string(), "-m",
                    "note=a,b,k2=v2", "--format", "json", "--no-embeddings"});
        REQUIRE(addRc == 0);
        const auto addJson = parseJsonPayload(addOut);
        REQUIRE(addJson.contains("hash"));

        const auto [listRc, listOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                               "--format", "json", "--show-metadata"});
        REQUIRE(listRc == 0);
        const auto listJson = parseJsonPayload(listOut);
        REQUIRE(listJson["documents"].size() == 1);
        const auto& meta = listJson["documents"][0]["metadata"];
        CHECK(meta.value("note", "") == "a,b");
        CHECK(meta.value("k2", "") == "v2");
    }

    SECTION("cat --format json emits structured JSON") {
        const auto [addRc, addOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "add",
                                             f1.string(), "--hash-only", "--no-embeddings"});
        REQUIRE(addRc == 0);
        std::string hash = addOut;
        while (!hash.empty() && (hash.back() == '\n' || hash.back() == '\r')) {
            hash.pop_back();
        }
        REQUIRE(hash.size() == 64);

        const auto [catRc, catOut] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "cat", "--hash", hash, "--format", "json"});
        REQUIRE(catRc == 0);
        const auto catJson = parseJsonPayload(catOut);
        CHECK(catJson.value("hash", "") == hash);
        CHECK(catJson.value("content", "") == "alpha document content");
        CHECK(catJson.value("size", std::size_t{0}) ==
              std::string("alpha document content").size());
        CHECK(catJson.contains("name"));
    }

    SECTION("cat --raw --format json handles binary bytes without throwing") {
        const std::string binaryPayload("\x00\xff\xfe\x80\x01binary\xff", 12);
        const auto binFile = ws.writeFile("blob.bin", binaryPayload);
        const auto [addRc, addOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "add",
                                             binFile.string(), "--hash-only", "--no-embeddings"});
        REQUIRE(addRc == 0);
        std::string hash = addOut;
        while (!hash.empty() && (hash.back() == '\n' || hash.back() == '\r')) {
            hash.pop_back();
        }
        REQUIRE(hash.size() == 64);

        const auto [catRc, catOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "cat",
                                             "--hash", hash, "--raw", "--format", "json"});
        REQUIRE(catRc == 0);
        const auto catJson = parseJsonPayload(catOut);
        CHECK(catJson.value("hash", "") == hash);
        CHECK(catJson.value("size", std::size_t{0}) == binaryPayload.size());
        CHECK(catJson.contains("content"));
    }
}

TEST_CASE("ListCommand JSON pagination metadata, --compact, and table truncation hint",
          "[cli][list][pagination][compact][catch2]") {
    TempCliWorkspace ws;
    for (int i = 0; i < 5; ++i) {
        const auto f = ws.writeFile("doc_" + std::to_string(i) + ".txt",
                                    "document body number " + std::to_string(i));
        const auto [rc, _] = runCli({"yams", "--data-dir", ws.dataDir.string(), "add", f.string(),
                                     "--hash-only", "--no-embeddings"});
        REQUIRE(rc == 0);
    }

    SECTION("First page reports true total, count, has_more, and next_offset") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                       "--format", "json", "--limit", "2", "--offset", "0"});
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.value("total", 0) == 5);
        CHECK(j.value("count", 0) == 2);
        CHECK(j.value("limit", 0) == 2);
        CHECK(j.value("offset", -1) == 0);
        CHECK(j.value("has_more", false) == true);
        CHECK(j.value("next_offset", -1) == 2);
        CHECK(j["documents"].size() == 2);
    }

    SECTION("Final page reports has_more=false and omits next_offset") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                       "--format", "json", "--limit", "2", "--offset", "4"});
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.value("total", 0) == 5);
        CHECK(j.value("count", 0) == 1);
        CHECK(j.value("offset", -1) == 4);
        CHECK(j.value("has_more", true) == false);
        CHECK_FALSE(j.contains("next_offset"));
        CHECK(j["documents"].size() == 1);
    }

    SECTION("--compact omits empty metadata and snippet keys in JSON") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                       "--format", "json", "--compact", "--limit", "2"});
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        REQUIRE(j["documents"].size() == 2);
        for (const auto& doc : j["documents"]) {
            CHECK_FALSE(doc.contains("metadata"));
            CHECK_FALSE(doc.contains("content_snippet"));
            CHECK_FALSE(doc.contains("language"));
            CHECK_FALSE(doc.contains("extraction_method"));
        }
    }

    SECTION("Table output prints truncation hint when has_more is true") {
        const auto [rc, out] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "--limit", "2"});
        REQUIRE(rc == 0);
        CHECK(out.find("Showing 2 of 5 documents (use --offset 2 or --limit 0 for all)") !=
              std::string::npos);
    }

    SECTION("--limit 0 returns all matching documents with has_more=false") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                       "--format", "json", "--limit", "0"});
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.value("total", 0) == 5);
        CHECK(j.value("count", 0) == 5);
        CHECK(j.value("limit", -1) == 0);
        CHECK(j.value("has_more", true) == false);
        CHECK_FALSE(j.contains("next_offset"));
        CHECK(j["documents"].size() == 5);
    }
}

TEST_CASE("CLI --version parser mutual exclusion on cat and get",
          "[cli][version][parser][catch2]") {
    auto parseOk = [](std::unique_ptr<yams::cli::ICommand> cmd, const std::string& subname,
                      const std::string& line) {
        CLI::App app{"yams"};
        cmd->registerCommand(app, nullptr);
        app.get_subcommand(subname)->callback([] {});
        REQUIRE_NOTHROW(app.parse(line));
    };
    auto parseErr = [](std::unique_ptr<yams::cli::ICommand> cmd, const std::string& subname,
                       const std::string& line) {
        CLI::App app{"yams"};
        cmd->registerCommand(app, nullptr);
        app.get_subcommand(subname)->callback([] {});
        REQUIRE_THROWS_AS(app.parse(line), CLI::ParseError);
    };

    const std::string fakeHash(64, 'a');
    parseOk(yams::cli::createCatCommand(), "cat", "cat r19/swarm12/x --version 2");
    parseOk(yams::cli::createGetCommand(), "get", "get r19/swarm12/x --version 1");

    parseErr(yams::cli::createCatCommand(), "cat", "cat r19/swarm12/x --version 0");
    parseErr(yams::cli::createCatCommand(), "cat", "cat r19/swarm12/x --version 1 --latest");
    parseErr(yams::cli::createCatCommand(), "cat", "cat r19/swarm12/x --version 1 --oldest");
    parseErr(yams::cli::createCatCommand(), "cat", "cat --hash " + fakeHash + " --version 1");

    parseErr(yams::cli::createGetCommand(), "get", "get r19/swarm12/x --version 0");
    parseErr(yams::cli::createGetCommand(), "get", "get r19/swarm12/x --version 1 --latest");
    parseErr(yams::cli::createGetCommand(), "get", "get r19/swarm12/x --version 1 --oldest");
    parseErr(yams::cli::createGetCommand(), "get", "get --hash " + fakeHash + " --version 1");
}

TEST_CASE("CLI list <name>, cat --version N, and get --version N work for slash-qualified keys",
          "[cli][version][history][catch2]") {
    TempCliWorkspace ws;

    // Store v1 (--if-not-exists), v2 (CAS --expect-hash), v3 (non-CAS), plus a same-basename
    // sibling in another logical directory via stdin so logical names are canonical paths.
    const auto [add1Rc, add1Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", "-", "--name", "r19/swarm12/x",
                "--if-not-exists", "--format", "json", "--no-embeddings"},
               "version one content");
    REQUIRE(add1Rc == 0);
    const std::string h1 = parseJsonPayload(add1Out).at("hash").get<std::string>();

    const auto [sibRc, sibOut] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", "-", "--name", "other/dir/x",
                "--format", "json", "--no-embeddings"},
               "unrelated sibling content");
    REQUIRE(sibRc == 0);

    const auto [add2Rc, add2Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", "-", "--name", "r19/swarm12/x",
                "--expect-hash", h1, "--format", "json", "--no-embeddings"},
               "version two content");
    REQUIRE(add2Rc == 0);
    const std::string h2 = parseJsonPayload(add2Out).at("hash").get<std::string>();

    const auto [add3Rc, add3Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", "-", "--name", "r19/swarm12/x",
                "--format", "json", "--no-embeddings"},
               "version three content");
    REQUIRE(add3Rc == 0);
    const std::string h3 = parseJsonPayload(add3Out).at("hash").get<std::string>();

    SECTION("yams list r19/swarm12/x shows all 3 versions in JSON and text without sibling leak") {
        const auto [listJsonRc, listJsonOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "r19/swarm12/x", "--format",
                    "json"});
        REQUIRE(listJsonRc == 0);
        const auto j = parseJsonPayload(listJsonOut);
        CHECK(j.at("found").get<bool>());
        CHECK(j.at("path").get<std::string>() == "r19/swarm12/x");
        CHECK(j.at("total_versions").get<int>() == 3);
        REQUIRE(j.at("documents").size() == 3);
        CHECK(j["documents"][0].at("version").get<int>() == 3);
        CHECK(j["documents"][0].at("hash").get<std::string>() == h3);
        CHECK(j["documents"][1].at("version").get<int>() == 2);
        CHECK(j["documents"][1].at("hash").get<std::string>() == h2);
        CHECK(j["documents"][2].at("version").get<int>() == 1);
        CHECK(j["documents"][2].at("hash").get<std::string>() == h1);

        const auto [listTxtRc, listTxtOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "r19/swarm12/x"});
        REQUIRE(listTxtRc == 0);
        CHECK(listTxtOut.find("v3") != std::string::npos);
        CHECK(listTxtOut.find("v2") != std::string::npos);
        CHECK(listTxtOut.find("v1") != std::string::npos);
    }

    SECTION("yams cat and yams get --version N fetch exact historical versions") {
        const auto [cat1Rc, cat1Out] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "cat", "r19/swarm12/x", "--version", "1"});
        REQUIRE(cat1Rc == 0);
        CHECK(cat1Out == "version one content");

        const auto [cat2Rc, cat2Out] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "cat", "r19/swarm12/x", "--version", "2"});
        REQUIRE(cat2Rc == 0);
        CHECK(cat2Out == "version two content");

        const auto [get1Rc, get1Out] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "get", "r19/swarm12/x", "--version", "1"});
        REQUIRE(get1Rc == 0);
        CHECK(get1Out == "version one content");

        const auto [get2JsonRc, get2JsonOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "get", "r19/swarm12/x", "--version",
                    "2", "--format", "json"});
        REQUIRE(get2JsonRc == 0);
        const auto gj = parseJsonPayload(get2JsonOut);
        CHECK(gj.at("hash").get<std::string>() == h2);
        CHECK(gj.at("content").get<std::string>() == "version two content");

        const auto [missingRc, missingOut] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "get", "r19/swarm12/x", "--version", "99"});
        CHECK(missingRc != 0);

        const auto [filterOnlyRc, filterOnlyOut] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "get", "--type", "text", "--version", "2"});
        CHECK(filterOnlyRc != 0);
    }
}

TEST_CASE("CLI list --snapshot-id, --compare-to, --sort size/hash, and cat --format raw|text",
          "[cli][list][cat][snapshot][sort][catch2]") {
    TempCliWorkspace ws;
    const auto corpusDir = ws.root / "snap_dir";
    std::filesystem::create_directories(corpusDir);

    auto writeFile = [&](const std::string& rel, const std::string& content) {
        const auto p = corpusDir / rel;
        std::filesystem::create_directories(p.parent_path());
        std::ofstream(p, std::ios::binary) << content;
    };

    writeFile("alpha.txt", "short\n");
    writeFile("beta.txt", "line one\nline two\n");
    writeFile("gamma.txt", std::string(120, 'z') + "\n");

    const auto [add1Rc, add1Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", corpusDir.string(), "-r",
                "--snapshot-id", "cli-snap-1", "--no-embeddings"});
    INFO(add1Out);
    REQUIRE(add1Rc == 0);

    // Mutate beta.txt and create second snapshot
    writeFile("beta.txt", "line one\nline two modified\n");
    const auto [add2Rc, add2Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", corpusDir.string(), "-r",
                "--snapshot-id", "cli-snap-2", "--no-embeddings"});
    INFO(add2Out);
    REQUIRE(add2Rc == 0);

    SECTION("list --snapshot-id lists snapshot files in JSON") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                       "--snapshot-id", "cli-snap-1", "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.at("snapshot_id") == "cli-snap-1");
        CHECK(j.at("total").get<int>() == 3);
        REQUIRE(j.at("documents").size() == 3);
    }

    SECTION("list <file> --snapshot-id shows file metadata at snapshot") {
        const auto [rc, out] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "beta.txt", "--snapshot-id",
                    "cli-snap-1", "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.at("snapshot_id") == "cli-snap-1");
        CHECK(j.at("name") == "beta.txt");
        CHECK(j.at("hash").get<std::string>().size() == 64);
    }

    SECTION("list <file> --snapshot-id --compare-to diffs file across snapshots") {
        const auto [rc, out] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "beta.txt", "--snapshot-id",
                    "cli-snap-1", "--compare-to", "cli-snap-2", "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.at("status") == "modified");
        CHECK(j.at("identical") == false);
        CHECK(j.at("additions").get<int>() == 1);
        CHECK(j.at("deletions").get<int>() == 1);
        CHECK(j.at("unified_diff").get<std::string>().find("+line two modified") !=
              std::string::npos);
    }

    SECTION("list --sort size and --sort hash order documents accurately") {
        const auto [sizeRc, sizeOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "--snapshot-id",
                    "cli-snap-1", "--sort", "size", "--format", "json"});
        INFO(sizeOut);
        REQUIRE(sizeRc == 0);
        const auto sj = parseJsonPayload(sizeOut);
        REQUIRE(sj.at("documents").size() == 3);
        CHECK(sj["documents"][0].at("name") == "gamma.txt");
        CHECK(sj["documents"][2].at("name") == "alpha.txt");

        const auto [hashRc, hashOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "--snapshot-id",
                    "cli-snap-1", "--sort", "hash", "--format", "json"});
        INFO(hashOut);
        REQUIRE(hashRc == 0);
        const auto hj = parseJsonPayload(hashOut);
        REQUIRE(hj.at("documents").size() == 3);
        CHECK(hj["documents"][0].at("hash").get<std::string>() <=
              hj["documents"][1].at("hash").get<std::string>());
        CHECK(hj["documents"][1].at("hash").get<std::string>() <=
              hj["documents"][2].at("hash").get<std::string>());
    }

    SECTION("cat --format raw and --format text both retrieve content cleanly") {
        const auto [rawRc, rawOut] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "cat", "alpha.txt", "--format", "raw"});
        INFO(rawOut);
        REQUIRE(rawRc == 0);
        CHECK(rawOut == "short\n");

        const auto [txtRc, txtOut] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "cat", "alpha.txt", "--format", "text"});
        INFO(txtOut);
        REQUIRE(txtRc == 0);
        CHECK(txtOut == "short\n");
    }
}

TEST_CASE("UpdateCommand executeAsync persists --tags/--remove-tags and resolves --name --latest",
          "[cli][update][tags][name][catch2]") {
    TempCliWorkspace ws;
    const auto docFile = ws.writeFile("update_target.txt", "initial content for update cli test");

    const auto [addRc, addOut] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", docFile.string(), "--tags",
                "draft,keep", "--format", "json", "--no-embeddings"});
    INFO(addOut);
    REQUIRE(addRc == 0);
    const auto addJson = parseJsonPayload(addOut);
    const auto docHash = addJson.at("hash").get<std::string>();
    REQUIRE(docHash.size() == 64);

    SECTION("update --hash --tags --remove-tags --format json updates tags and reports counts") {
        const auto [updRc, updOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "update", "--hash", docHash,
                    "--tags", "verified", "--remove-tags", "draft", "--format", "json"});
        INFO(updOut);
        REQUIRE(updRc == 0);
        const auto updJson = parseJsonPayload(updOut);
        CHECK(updJson.at("document_hash") == docHash);
        CHECK(updJson.at("tags_updated") == true);
        CHECK(updJson.at("tags_added").get<int>() == 1);
        CHECK(updJson.at("tags_removed").get<int>() == 1);
        CHECK(updJson.contains("content_updated"));
        CHECK(updJson.contains("metadata_updated"));

        const auto [verifiedRc, verifiedOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "list", "--tags", "verified",
                    "--format", "json"});
        INFO(verifiedOut);
        REQUIRE(verifiedRc == 0);
        const auto verifiedJson = parseJsonPayload(verifiedOut);
        REQUIRE(verifiedJson.at("documents").size() == 1);
        CHECK(verifiedJson["documents"][0].at("hash") == docHash);

        const auto [draftRc, draftOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                                 "--tags", "draft", "--format", "json"});
        INFO(draftOut);
        REQUIRE(draftRc == 0);
        const auto draftJson = parseJsonPayload(draftOut);
        CHECK(draftJson.at("documents").empty());
    }

    SECTION("update --name --latest -m key=val --format json resolves without hanging") {
        const auto [updRc, updOut] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "update", "--name",
                    "update_target.txt", "--latest", "-m", "status=verified", "--format", "json"});
        INFO(updOut);
        REQUIRE(updRc == 0);
        const auto updJson = parseJsonPayload(updOut);
        CHECK(updJson.at("document_hash") == docHash);
        CHECK(updJson.at("metadata_updated") == true);
    }
}

TEST_CASE("Mixing stdin add and file add with the same --name shares one version series",
          "[cli][add][diff][list][versioning][catch2]") {
    TempCliWorkspace ws;
    yams::test::ScopedEnvVar versioningEnv("YAMS_ENABLE_VERSIONING",
                                           std::optional<std::string>{"1"});

    const std::string logicalName = "r25/finding-foo";
    const auto otherFile = ws.writeFile("other.md", "v2 injected\n");

    const auto [add1Rc, add1Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", "-", "--name", logicalName,
                "--no-embeddings", "--format", "json"},
               "v1 canonical\n");
    INFO(add1Out);
    REQUIRE(add1Rc == 0);
    const auto add1Json = parseJsonPayload(add1Out);
    const auto v1Hash = add1Json.at("hash").get<std::string>();
    REQUIRE(v1Hash.size() == 64);

    const auto [add2Rc, add2Out] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "add", otherFile.string(), "--name",
                logicalName, "--no-embeddings", "--format", "json"});
    INFO(add2Out);
    REQUIRE(add2Rc == 0);
    const auto add2Json = parseJsonPayload(add2Out);
    const auto v2Hash = add2Json.at("hash").get<std::string>();
    REQUIRE(v2Hash.size() == 64);
    CHECK(v2Hash != v1Hash);

    const auto [catLatestRc, catLatestOut] =
        runCli({"yams", "--data-dir", ws.dataDir.string(), "cat", logicalName, "--format", "raw"});
    INFO(catLatestOut);
    REQUIRE(catLatestRc == 0);
    CHECK(catLatestOut == "v2 injected\n");

    const auto [catV1Rc, catV1Out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "cat",
                                             logicalName, "--version", "1", "--format", "raw"});
    INFO(catV1Out);
    REQUIRE(catV1Rc == 0);
    CHECK(catV1Out == "v1 canonical\n");

    const auto [diffRc, diffOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                           logicalName, "--from", "1", "--to", "2"});
    INFO(diffOut);
    REQUIRE(diffRc == 0);
    CHECK(diffOut.find("-v1 canonical") != std::string::npos);
    CHECK(diffOut.find("+v2 injected") != std::string::npos);

    const auto [listRc, listOut] = runCli({"yams", "--data-dir", ws.dataDir.string(), "list",
                                           "--latest-per-name", "--format", "json"});
    INFO(listOut);
    REQUIRE(listRc == 0);
    const auto listJson = parseJsonPayload(listOut);
    REQUIRE(listJson.at("documents").size() == 1);
    CHECK(listJson["documents"][0].at("name") == logicalName);
    CHECK(listJson["documents"][0].at("hash") == v2Hash);
}

TEST_CASE("yams add rejects --name when adding multiple files", "[cli][add][catch2]") {
    TempCliWorkspace ws;
    const auto fileA = ws.writeFile("fileA.md", "alpha\n");
    const auto fileB = ws.writeFile("fileB.md", "beta\n");

    std::ostringstream errBuf;
    auto* prevCerr = std::cerr.rdbuf(errBuf.rdbuf());
    const auto [rc, out] = [&]() {
        auto result = runCli({"yams", "--data-dir", ws.dataDir.string(), "add", fileA.string(),
                              fileB.string(), "--name", "shared/doc", "--no-embeddings"});
        std::cerr.rdbuf(prevCerr);
        return result;
    }();
    const std::string combined = out + errBuf.str();
    INFO(combined);
    CHECK(rc != 0);
    CHECK(combined.find("--name") != std::string::npos);
}
