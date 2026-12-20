// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <sqlite3.h>
#include <nlohmann/json.hpp>
#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <random>
#include <span>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "../../common/test_helpers_catch2.h"
#include <yams/api/content_store.h>
#include <yams/cli/yams_cli.h>
#include <yams/diff/unified_diff.h>
#include <yams/metadata/tree_differ.h>

namespace fs = std::filesystem;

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

struct CliRunResult {
    int code = 0;
    std::string out;
    std::string err;
};

CliRunResult runCliFull(std::vector<std::string> args, const std::string& payload = {}) {
    yams::cli::YamsCLI cli;
    std::vector<char*> argv;
    argv.reserve(args.size());
    for (auto& arg : args) {
        argv.push_back(arg.data());
    }
    std::ostringstream errStream;
    auto* oldErr = std::cerr.rdbuf(errStream.rdbuf());
    StreamCapture capture(payload);
    const int code = cli.run(static_cast<int>(argv.size()), argv.data());
    std::cerr.rdbuf(oldErr);
    return {code, capture.output.str(), errStream.str()};
}

void assertDeletesBeforeAddsInAllHunks(const yams::diff::UnifiedDiffResult& diff) {
    using yams::diff::DiffLine;
    for (const auto& hunk : diff.hunks) {
        bool seenAddedInRun = false;
        for (const auto& line : hunk.lines) {
            if (line.kind == DiffLine::Kind::Context) {
                seenAddedInRun = false;
            } else if (line.kind == DiffLine::Kind::Added) {
                seenAddedInRun = true;
            } else if (line.kind == DiffLine::Kind::Removed) {
                REQUIRE_FALSE(seenAddedInRun);
            }
        }
    }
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
        : root(yams::test::make_temp_dir("yams_unified_diff_")), dataDir(root / "data"),
          embeddedEnv("YAMS_EMBEDDED", std::optional<std::string>{"1"}),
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

    std::string addNamed(const std::string& name, const std::string& payload) const {
        const auto [rc, out] = runCli({"yams", "--data-dir", dataDir.string(), "--json", "add", "-",
                                       "--name", name, "--no-embeddings", "--sync"},
                                      payload);
        INFO(out);
        REQUIRE(rc == 0);
        const auto parsed = parseJsonPayload(out);
        if (parsed.contains("hash")) {
            return parsed.at("hash").get<std::string>();
        }
        return parsed.at("results").at(0).at("hash").get<std::string>();
    }
};

std::string generateRandomText(std::mt19937_64& rng, std::size_t lineCount, bool useCrlf,
                               bool trailingNewline) {
    static const char* kTokens[] = {"alpha", "beta", "gamma", "delta", "epsilon", "", "  indent"};
    std::uniform_int_distribution<std::size_t> tokDist(0, std::size(kTokens) - 1);
    std::string out;
    for (std::size_t i = 0; i < lineCount; ++i) {
        out += kTokens[tokDist(rng)];
        if (i + 1 < lineCount || trailingNewline) {
            if (useCrlf) {
                out += "\r\n";
            } else {
                out += '\n';
            }
        }
    }
    return out;
}

} // namespace

TEST_CASE("UnifiedDiff handles identical, empty, CRLF, and missing trailing newline",
          "[diff][unit][catch2]") {
    using namespace yams::diff;

    SECTION("identical text produces empty hunks and unifiedText") {
        const auto res = computeUnifiedDiff("line1\nline2\n", "line1\nline2\n");
        CHECK(res.identical);
        CHECK_FALSE(res.binary);
        CHECK_FALSE(res.truncated);
        CHECK(res.additions == 0);
        CHECK(res.deletions == 0);
        CHECK(res.hunks.empty());
        CHECK(res.unifiedText.empty());
        auto applied = applyUnifiedDiffHunks("line1\nline2\n", res);
        REQUIRE(applied.has_value());
        CHECK(applied.value() == "line1\nline2\n");
    }

    SECTION("empty to non-empty and reverse") {
        const auto addRes = computeUnifiedDiff("", "hello\nworld\n");
        CHECK_FALSE(addRes.identical);
        CHECK(addRes.additions == 2);
        CHECK(addRes.deletions == 0);
        REQUIRE(addRes.hunks.size() == 1);
        CHECK(addRes.hunks[0].oldStart == 0);
        CHECK(addRes.hunks[0].oldCount == 0);
        CHECK(addRes.hunks[0].newStart == 1);
        CHECK(addRes.hunks[0].newCount == 2);
        auto appliedAdd = applyUnifiedDiffHunks("", addRes);
        REQUIRE(appliedAdd.has_value());
        CHECK(appliedAdd.value() == "hello\nworld\n");

        const auto delRes = computeUnifiedDiff("hello\nworld\n", "");
        CHECK(delRes.additions == 0);
        CHECK(delRes.deletions == 2);
        auto appliedDel = applyUnifiedDiffHunks("hello\nworld\n", delRes);
        REQUIRE(appliedDel.has_value());
        CHECK(appliedDel.value().empty());
    }

    SECTION("missing trailing newline emits standard marker and round-trips") {
        const std::string a = "alpha\nbeta\n";
        const std::string b = "alpha\nbeta";
        const auto res = computeUnifiedDiff(a, b);
        CHECK_FALSE(res.identical);
        CHECK(res.unifiedText.find("\\ No newline at end of file\n") != std::string::npos);
        auto applied = applyUnifiedDiffHunks(a, res);
        REQUIRE(applied.has_value());
        CHECK(applied.value() == b);
    }

    SECTION("CRLF line endings round-trip byte-for-byte") {
        const std::string a = "one\r\ntwo\r\nthree\r\n";
        const std::string b = "one\r\nTWO\r\nthree\r\nfour\r\n";
        const auto res = computeUnifiedDiff(a, b);
        CHECK(res.additions == 2);
        CHECK(res.deletions == 1);
        auto applied = applyUnifiedDiffHunks(a, res);
        REQUIRE(applied.has_value());
        CHECK(applied.value() == b);
    }
}

TEST_CASE("UnifiedDiff patch-apply and symmetry invariants over 250 seeded random pairs",
          "[diff][invariants][catch2]") {
    using namespace yams::diff;

    std::mt19937_64 rng(0x59414D535F444946ULL); // "YAMS_DIF"
    std::uniform_int_distribution<std::size_t> lenDist(0, 60);
    std::uniform_int_distribution<std::size_t> ctxDist(0, 5);
    std::uniform_int_distribution<int> boolDist(0, 1);

    for (std::size_t iter = 0; iter < 250; ++iter) {
        const std::string a =
            generateRandomText(rng, lenDist(rng), boolDist(rng) != 0, boolDist(rng) != 0);
        const std::string b =
            generateRandomText(rng, lenDist(rng), boolDist(rng) != 0, boolDist(rng) != 0);

        UnifiedDiffOptions opts;
        opts.contextLines = ctxDist(rng);
        opts.labelA = "a/rand";
        opts.labelB = "b/rand";

        const auto ab = computeUnifiedDiff(a, b, opts);
        const auto ba = computeUnifiedDiff(b, a, opts);

        REQUIRE_FALSE(ab.binary);
        REQUIRE_FALSE(ab.truncated);
        REQUIRE_FALSE(ba.truncated);
        REQUIRE(ab.identical == (a == b));
        REQUIRE(ba.identical == ab.identical);

        // Symmetry invariant
        REQUIRE(ab.additions == ba.deletions);
        REQUIRE(ab.deletions == ba.additions);

        // Hunk readability invariant: every contiguous change block emits '-' before '+'
        assertDeletesBeforeAddsInAllHunks(ab);
        assertDeletesBeforeAddsInAllHunks(ba);

        // Round-trip patch-apply invariant in both directions
        const auto patchedB = applyUnifiedDiffHunks(a, ab);
        REQUIRE(patchedB.has_value());
        REQUIRE(patchedB.value() == b);

        const auto patchedA = applyUnifiedDiffHunks(b, ba);
        REQUIRE(patchedA.has_value());
        REQUIRE(patchedA.value() == a);
    }
}

TEST_CASE("UnifiedDiff handles structured edge cases and 1000-line files",
          "[diff][invariants][catch2]") {
    using namespace yams::diff;

    // Build 1000-line base file with repeated lines and targeted edits at top, middle, bottom
    std::string base;
    std::string modified;
    modified += "inserted-at-top\n";
    for (int i = 0; i < 1000; ++i) {
        const std::string line = (i % 7 == 0) ? "repeated\n" : ("line-" + std::to_string(i) + "\n");
        base += line;
        if (i == 500) {
            modified += "edited-middle-500\n";
        } else if (i < 998) {
            modified += line;
        }
    }

    const auto res = computeUnifiedDiff(base, modified);
    CHECK_FALSE(res.truncated);
    CHECK(res.additions == 2);
    CHECK(res.deletions == 3);
    CHECK(res.hunks.size() == 3);

    const auto applied = applyUnifiedDiffHunks(base, res);
    REQUIRE(applied.has_value());
    CHECK(applied.value() == modified);

    const auto rev = computeUnifiedDiff(modified, base);
    CHECK(rev.additions == res.deletions);
    CHECK(rev.deletions == res.additions);
}

TEST_CASE("UnifiedDiff binary safety and truncation cap invariants", "[diff][safety][catch2]") {
    using namespace yams::diff;

    SECTION("binary detection for NUL bytes in first 8 KiB") {
        std::string binA("hello\0world", 11);
        std::string binB("hello\0there", 11);
        CHECK(isBinaryContent(binA));
        CHECK_FALSE(isBinaryContent("plain text\n"));

        UnifiedDiffOptions opts;
        opts.labelA = "a/bin";
        opts.labelB = "b/bin";
        const auto res = computeUnifiedDiff(binA, binB, opts);
        CHECK(res.binary);
        CHECK_FALSE(res.identical);
        CHECK(res.hunks.empty());
        CHECK(res.unifiedText == "Binary files a/bin and b/bin differ\n");

        const auto sameBin = computeUnifiedDiff(binA, binA, opts);
        CHECK(sameBin.binary);
        CHECK(sameBin.identical);
        CHECK(sameBin.unifiedText.empty());
    }

    SECTION("maxEditDistance cap sets truncated without OOM") {
        std::string a;
        std::string b;
        for (int i = 0; i < 500; ++i) {
            a += "old-" + std::to_string(i) + "\n";
            b += "new-" + std::to_string(i) + "\n";
        }
        UnifiedDiffOptions opts;
        opts.maxEditDistance = 32;
        const auto res = computeUnifiedDiff(a, b, opts);
        CHECK(res.truncated);
        CHECK_FALSE(res.binary);
        CHECK(res.additions == 500);
        CHECK(res.deletions == 500);
    }

    SECTION("maxLines cap sets truncated safely") {
        std::string a;
        std::string b;
        for (int i = 0; i < 200; ++i) {
            a += "a-" + std::to_string(i) + "\n";
            b += "b-" + std::to_string(i) + "\n";
        }
        UnifiedDiffOptions opts;
        opts.maxLines = 50;
        const auto res = computeUnifiedDiff(a, b, opts);
        CHECK(res.truncated);
        CHECK(res.additions <= 50);
        CHECK(res.deletions <= 50);
    }

    SECTION("bounded splitLines truncates large input with small maxLines") {
        std::string a;
        std::string b;
        a.reserve(20000 * 12);
        b.reserve(20000 * 12);
        for (int i = 0; i < 20000; ++i) {
            a += "old-" + std::to_string(i) + "\n";
            b += "new-" + std::to_string(i) + "\n";
        }
        UnifiedDiffOptions opts;
        opts.maxLines = 25;
        const auto res = computeUnifiedDiff(a, b, opts);
        CHECK(res.truncated);
        CHECK(res.additions == 25);
        CHECK(res.deletions == 25);
        assertDeletesBeforeAddsInAllHunks(res);
    }

    SECTION("contiguous change blocks always emit removed lines before added lines") {
        const std::string a = "keep-1\nold-a\nold-b\nold-c\nkeep-2\n";
        const std::string b = "keep-1\nnew-x\nnew-y\nkeep-2\n";
        const auto res = computeUnifiedDiff(a, b);
        REQUIRE_FALSE(res.truncated);
        REQUIRE(res.hunks.size() == 1);
        assertDeletesBeforeAddsInAllHunks(res);
        const auto minusPos = res.unifiedText.find("-old-c\n");
        const auto plusPos = res.unifiedText.find("+new-x\n");
        REQUIRE(minusPos != std::string::npos);
        REQUIRE(plusPos != std::string::npos);
        CHECK(minusPos < plusPos);
        const auto applied = applyUnifiedDiffHunks(a, res);
        REQUIRE(applied.has_value());
        CHECK(applied.value() == b);
    }
}

TEST_CASE("CLI yams diff supports document versions, hash pairs, and JSON output",
          "[cli][diff][catch2]") {
    TempCliWorkspace ws;

    const std::string docName = "r19/swarm12/x";
    const std::string v1Text = "line 1\nline 2\nline 3\n";
    const std::string v2Text = "line 1\nline 2 modified\nline 3\n";
    const std::string v3Text = "line 1\nline 2 modified\nline 3\nline 4 added\n";

    const std::string h1 = ws.addNamed(docName, v1Text);
    const std::string h2 = ws.addNamed(docName, v2Text);
    const std::string h3 = ws.addNamed(docName, v3Text);

    REQUIRE(h1 != h2);
    REQUIRE(h2 != h3);

    SECTION("yams diff <name> diffs previous vs latest version") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName});
        INFO(out);
        REQUIRE(rc == 0);
        CHECK(out.find("--- a/r19/swarm12/x@v2") != std::string::npos);
        CHECK(out.find("+++ b/r19/swarm12/x@v3") != std::string::npos);
        CHECK(out.find("+line 4 added") != std::string::npos);
    }

    SECTION("yams diff <name> --from 1 --to 3 diffs explicit versions") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName,
                                       "--from", "1", "--to", "3"});
        INFO(out);
        REQUIRE(rc == 0);
        CHECK(out.find("--- a/r19/swarm12/x@v1") != std::string::npos);
        CHECK(out.find("+++ b/r19/swarm12/x@v3") != std::string::npos);
        CHECK(out.find("-line 2\n") != std::string::npos);
        CHECK(out.find("+line 2 modified\n") != std::string::npos);
        CHECK(out.find("+line 4 added\n") != std::string::npos);
    }

    SECTION("yams diff <hash1> <hash2> diffs two documents by hash") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", h1, h3});
        INFO(out);
        REQUIRE(rc == 0);
        CHECK(out.find("-line 2\n") != std::string::npos);
        CHECK(out.find("+line 2 modified\n") != std::string::npos);
        CHECK(out.find("+line 4 added\n") != std::string::npos);
    }

    SECTION("yams diff <hash1> <hash2> --format json emits structured document diff JSON") {
        const auto [rc, out] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", h1, h3, "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.at("mode") == "document");
        CHECK(j.at("from").at("hash") == h1);
        CHECK(j.at("to").at("hash") == h3);
        CHECK(j.at("identical") == false);
        CHECK(j.at("binary") == false);
        CHECK(j.at("truncated") == false);
        CHECK(j.at("additions") == 2);
        CHECK(j.at("deletions") == 1);
        REQUIRE(j.at("hunks").is_array());
        CHECK(j.at("hunks").size() == 1);
        CHECK(j.at("unified").get<std::string>().find("+line 4 added") != std::string::npos);
    }

    SECTION("single-version document returns clean error") {
        ws.addNamed("solo/doc", "only one version\n");
        const auto [rc, out] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "solo/doc"});
        CHECK(rc != 0);
    }

    SECTION("pruned version gap rejects missing version instead of ordinal fallback") {
        // Delete v2 row from documents/metadata so only explicit versions [1, 3] remain.
        sqlite3* db = nullptr;
        const fs::path dbPath = ws.dataDir / "yams.db";
        REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
        char* err = nullptr;
        const std::string sql = "DELETE FROM documents WHERE sha256_hash = '" + h2 + "';";
        const int sqRc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
        if (err) {
            INFO(err);
            sqlite3_free(err);
        }
        REQUIRE(sqRc == SQLITE_OK);
        sqlite3_close(db);

        const auto fromRes = runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", docName,
                                         "--from", "2", "--to", "3"});
        const std::string fromCombined = fromRes.out + fromRes.err;
        INFO(fromCombined);
        CHECK(fromRes.code != 0);
        CHECK(fromCombined.find("available versions: 1, 3") != std::string::npos);

        const auto toRes = runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", docName,
                                       "--from", "1", "--to", "2"});
        const std::string toCombined = toRes.out + toRes.err;
        INFO(toCombined);
        CHECK(toRes.code != 0);
        CHECK(toCombined.find("available versions: 1, 3") != std::string::npos);

        // Explicit versions 1 and 3 still diff cleanly.
        const auto okRes = runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", docName,
                                       "--from", "1", "--to", "3"});
        INFO(okRes.out + okRes.err);
        REQUIRE(okRes.code == 0);
        CHECK(okRes.out.find("--- a/r19/swarm12/x@v1") != std::string::npos);
        CHECK(okRes.out.find("+++ b/r19/swarm12/x@v3") != std::string::npos);
    }

    SECTION("basename collision across distinct paths does not merge histories") {
        const fs::path pathA = ws.root / "a" / "foo.txt";
        const fs::path pathB = ws.root / "b" / "foo.txt";
        fs::create_directories(pathA.parent_path());
        fs::create_directories(pathB.parent_path());

        auto writeAndAdd = [&](const fs::path& p, const std::string& content) {
            std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
            ofs << content;
            ofs.close();
            const auto res = runCliFull({"yams", "--data-dir", ws.dataDir.string(), "add",
                                         p.string(), "--no-embeddings", "--sync"});
            INFO(res.out + res.err);
            REQUIRE(res.code == 0);
        };

        writeAndAdd(pathA, "a v1\n");
        writeAndAdd(pathA, "a v2\n");
        writeAndAdd(pathB, "b v1\n");
        writeAndAdd(pathB, "b v2\n");

        const auto ambRes =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "foo.txt"});
        const std::string ambCombined = ambRes.out + ambRes.err;
        INFO(ambCombined);
        std::error_code canonEcA;
        const std::string canonA = fs::weakly_canonical(pathA, canonEcA).generic_string();
        std::error_code canonEcB;
        const std::string canonB = fs::weakly_canonical(pathB, canonEcB).generic_string();
        CHECK(ambRes.code != 0);
        CHECK((ambCombined.find(pathA.generic_string()) != std::string::npos ||
               ambCombined.find(pathA.string()) != std::string::npos ||
               (!canonEcA && ambCombined.find(canonA) != std::string::npos)));
        CHECK((ambCombined.find(pathB.generic_string()) != std::string::npos ||
               ambCombined.find(pathB.string()) != std::string::npos ||
               (!canonEcB && ambCombined.find(canonB) != std::string::npos)));

        const auto exactRes =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", pathA.string()});
        INFO(exactRes.out + exactRes.err);
        REQUIRE(exactRes.code == 0);
        CHECK(exactRes.out.find("-a v1\n") != std::string::npos);
        CHECK(exactRes.out.find("+a v2\n") != std::string::npos);
        CHECK(exactRes.out.find("b v1") == std::string::npos);
        CHECK(exactRes.out.find("b v2") == std::string::npos);
    }
}

TEST_CASE("CLI snapshot diff JSON emits non-empty path for deleted files",
          "[cli][diff][snapshot][regression][catch2]") {
    TempCliWorkspace ws;

    // Initialize storage by adding a dummy file
    const std::string keepHash = ws.addNamed("keep.txt", "keep content\n");
    const std::string goneHash = ws.addNamed("gone.txt", "gone content\n");

    // Open CLI storage in a dedicated scope to store two serialized TreeNodes directly, then
    // release all DB/reference-counter handles before writing tree_snapshots and invoking runCli.
    std::string hashA;
    std::string hashB;
    {
        yams::cli::YamsCLI cli;
        cli.setDataPath(ws.dataDir);
        REQUIRE(cli.ensureStorageInitialized().has_value());
        auto contentStore = cli.getContentStore();
        REQUIRE(contentStore != nullptr);

        yams::metadata::TreeNode treeA;
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", keepHash, false, 13});
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "gone.txt", goneHash, false, 13});
        treeA.computeHash();
        auto bytesA = treeA.serialize();
        std::vector<std::byte> rawA(bytesA.size());
        std::memcpy(rawA.data(), bytesA.data(), bytesA.size());
        auto storeA = contentStore->storeBytes(rawA);
        REQUIRE(storeA.has_value());
        hashA = storeA.value().contentHash;

        yams::metadata::TreeNode treeB;
        treeB.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", keepHash, false, 13});
        treeB.computeHash();
        auto bytesB = treeB.serialize();
        std::vector<std::byte> rawB(bytesB.size());
        std::memcpy(rawB.data(), bytesB.data(), bytesB.size());
        auto storeB = contentStore->storeBytes(rawB);
        REQUIRE(storeB.has_value());
        hashB = storeB.value().contentHash;
    }

    // Insert snapshot rows into yams.db
    sqlite3* db = nullptr;
    const fs::path dbPath = ws.dataDir / "yams.db";
    REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
    auto execSql = [&](const std::string& sql) {
        char* err = nullptr;
        int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
        if (err) {
            INFO(err);
            sqlite3_free(err);
        }
        REQUIRE(rc == SQLITE_OK);
    };
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) "
            "VALUES ('snap-a', 'A', '/tmp/test', '" +
            hashA + "', 1000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) "
            "VALUES ('snap-b', 'B', '/tmp/test', '" +
            hashB + "', 2000);");
    sqlite3_close(db);

    const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "snap-a",
                                   "snap-b", "--format", "json"});
    INFO(out);
    REQUIRE(rc == 0);
    const auto j = parseJsonPayload(out);
    REQUIRE(j.contains("changes"));
    REQUIRE(j.at("changes").size() == 1);
    const auto& change = j.at("changes").at(0);
    CHECK(change.at("type") == "deleted");
    CHECK(change.at("path") == "gone.txt");
    CHECK_FALSE(change.at("path").get<std::string>().empty());
}

TEST_CASE("CLI yams diff covers stats, context lines, identical versions, and hash errors",
          "[cli][diff][stats][catch2]") {
    TempCliWorkspace ws;

    const std::string docName = "notes/multi.txt";
    const std::string v1 = "L1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\n";
    const std::string v2 = "L1\nL2\nL3\nL4-edited\nL5\nL6\nL7\nL8\n";
    const std::string h1 = ws.addNamed(docName, v1);
    const std::string h2 = ws.addNamed(docName, v2);

    const std::string bin1("BIN\0ALPHA", 9);
    const std::string bin2("BIN\0BETA!", 9);
    const std::string bh1 = ws.addNamed("bin/a.dat", bin1);
    const std::string bh2 = ws.addNamed("bin/b.dat", bin2);

    SECTION("--stats output mode for normal, identical, and binary diffs") {
        const auto [rcNormal, outNormal] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName, "--stats"});
        INFO(outNormal);
        REQUIRE(rcNormal == 0);
        CHECK(outNormal.find("Document Comparison:") != std::string::npos);
        CHECK(outNormal.find("Lines added:   +1") != std::string::npos);
        CHECK(outNormal.find("Lines removed: -1") != std::string::npos);
        CHECK(outNormal.find("Hunks:         1") != std::string::npos);

        const auto [rcIdent, outIdent] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                                 docName, "--from", "1", "--to", "1", "--stats"});
        INFO(outIdent);
        REQUIRE(rcIdent == 0);
        CHECK(outIdent.find("Identical (0 changes)") != std::string::npos);

        const auto [rcBinDiff, outBinDiff] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", bh1, bh2, "--stats"});
        INFO(outBinDiff);
        REQUIRE(rcBinDiff == 0);
        CHECK(outBinDiff.find("Binary files differ") != std::string::npos);

        const auto [rcBinSame, outBinSame] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", bh1, bh1, "--stats"});
        INFO(outBinSame);
        REQUIRE(rcBinSame == 0);
        CHECK(outBinSame.find("Binary files are identical") != std::string::npos);
    }

    SECTION("identical document versions in default, verbose, and JSON modes") {
        const auto [rcQuiet, outQuiet] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                                 docName, "--from", "1", "--to", "1"});
        REQUIRE(rcQuiet == 0);
        CHECK(outQuiet.empty());

        const auto [rcVerbose, outVerbose] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName, "--from", "1",
                    "--to", "1", "-v"});
        INFO(outVerbose);
        REQUIRE(rcVerbose == 0);
        CHECK(outVerbose.find("Documents are identical") != std::string::npos);

        const auto [rcJson, outJson] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                               docName, "--from", "1", "--to", "1", "--json"});
        INFO(outJson);
        REQUIRE(rcJson == 0);
        const auto j = parseJsonPayload(outJson);
        CHECK(j.at("identical") == true);
        CHECK(j.at("additions") == 0);
        CHECK(j.at("deletions") == 0);
    }

    SECTION("-U and --context control unified diff context lines") {
        const auto [rc0, out0] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName, "-U", "0"});
        INFO(out0);
        REQUIRE(rc0 == 0);
        CHECK(out0.find("-L4\n") != std::string::npos);
        CHECK(out0.find("+L4-edited\n") != std::string::npos);
        CHECK(out0.find(" L3\n") == std::string::npos);
        CHECK(out0.find(" L5\n") == std::string::npos);

        const auto [rc2, out2] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", docName, "--context", "2"});
        INFO(out2);
        REQUIRE(rc2 == 0);
        CHECK(out2.find(" L2\n") != std::string::npos);
        CHECK(out2.find(" L3\n") != std::string::npos);
        CHECK(out2.find(" L5\n") != std::string::npos);
        CHECK(out2.find(" L6\n") != std::string::npos);
        CHECK(out2.find(" L1\n") == std::string::npos);
        CHECK(out2.find(" L7\n") == std::string::npos);
    }

    SECTION("version validation errors and two-document-name diff") {
        // --from/--to rejected with two positional args
        const auto twoArgVer =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", h1, h2, "--from", "1"});
        CHECK(twoArgVer.code != 0);
        CHECK((twoArgVer.out + twoArgVer.err).find("--from and --to") != std::string::npos);

        // --to 1 without --from has no previous version
        const auto noPrev =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", docName, "--to", "1"});
        CHECK(noPrev.code != 0);
        CHECK((noPrev.out + noPrev.err).find("No previous version") != std::string::npos);

        // Missing document
        const auto missingDoc =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "does/not/exist.txt"});
        CHECK(missingDoc.code != 0);

        // Diff two distinct documents by name
        ws.addNamed("pair/left.txt", "alpha\n");
        ws.addNamed("pair/right.txt", "beta\n");
        const auto [rcPair, outPair] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "diff", "pair/left.txt", "pair/right.txt"});
        INFO(outPair);
        REQUIRE(rcPair == 0);
        CHECK(outPair.find("-alpha\n") != std::string::npos);
        CHECK(outPair.find("+beta\n") != std::string::npos);
    }

    SECTION("hash-prefix resolution, ambiguity error, not-found hash, and raw CAS lookup") {
        // Unique 12-char hash prefix resolves cleanly
        const auto [rcPref, outPref] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                               h1.substr(0, 12), h2.substr(0, 12)});
        INFO(outPref);
        REQUIRE(rcPref == 0);
        CHECK(outPref.find("-L4\n") != std::string::npos);
        CHECK(outPref.find("+L4-edited\n") != std::string::npos);

        // Not-found hash prefix
        const auto missingPrefix =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "deadbeef1234", h2});
        CHECK(missingPrefix.code != 0);
        CHECK((missingPrefix.out + missingPrefix.err).find("not found") != std::string::npos);

        // Not-found 64-char hash
        const std::string missingFullHash(64, 'f');
        const auto missingFull =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", missingFullHash, h2});
        CHECK(missingFull.code != 0);
        CHECK((missingFull.out + missingFull.err).find("not found") != std::string::npos);

        // Ambiguous hash prefix: insert two rows sharing prefix "abcdef01"
        sqlite3* db = nullptr;
        const fs::path dbPath = ws.dataDir / "yams.db";
        REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
        auto execSql = [&](const std::string& sql) {
            char* err = nullptr;
            const int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
            if (err) {
                INFO(err);
                sqlite3_free(err);
            }
            REQUIRE(rc == SQLITE_OK);
        };
        const std::string ambHash1 = "abcdef01" + std::string(56, '1');
        const std::string ambHash2 = "abcdef01" + std::string(56, '2');
        execSql("INSERT INTO documents (file_path, file_name, file_extension, file_size, "
                "sha256_hash, mime_type, created_time, modified_time, indexed_time) "
                "VALUES ('amb/one.txt', 'one.txt', '.txt', 1, '" +
                ambHash1 + "', 'text/plain', 1, 1, 1);");
        execSql("INSERT INTO documents (file_path, file_name, file_extension, file_size, "
                "sha256_hash, mime_type, created_time, modified_time, indexed_time) "
                "VALUES ('amb/two.txt', 'two.txt', '.txt', 1, '" +
                ambHash2 + "', 'text/plain', 1, 1, 1);");
        sqlite3_close(db);

        const auto ambRes =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "abcdef01", h2});
        const std::string ambCombined = ambRes.out + ambRes.err;
        INFO(ambCombined);
        CHECK(ambRes.code != 0);
        CHECK(ambCombined.find("Ambiguous hash prefix") != std::string::npos);

        // Raw CAS object without a documents metadata row
        std::string rawHash;
        {
            yams::cli::YamsCLI rawCli;
            rawCli.setDataPath(ws.dataDir);
            REQUIRE(rawCli.ensureStorageInitialized().has_value());
            const std::string rawText = "raw cas only\n";
            std::vector<std::byte> rawBytes(rawText.size());
            std::memcpy(rawBytes.data(), rawText.data(), rawText.size());
            auto storedRaw = rawCli.getContentStore()->storeBytes(rawBytes);
            REQUIRE(storedRaw.has_value());
            rawHash = storedRaw.value().contentHash;
        }

        const auto [rcRaw, outRaw] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", rawHash, h1});
        INFO(outRaw);
        REQUIRE(rcRaw == 0);
        CHECK(outRaw.find("-raw cas only\n") != std::string::npos);
    }
}

TEST_CASE("CLI snapshot diff covers tree, flat, json, stats, verbose, filters, and errors",
          "[cli][diff][snapshot][formats][catch2]") {
    TempCliWorkspace ws;

    const std::string hKeep = ws.addNamed("keep.txt", "keep\n");
    const std::string hModOld = ws.addNamed("mod_old.cpp", "int x = 1;\n");
    const std::string hModNew = ws.addNamed("mod_new.cpp", "int x = 2;\n");
    const std::string hDel = ws.addNamed("old.log", "gone\n");
    const std::string hAdd = ws.addNamed("new.cpp", "int y = 3;\n");
    const std::string hRename = ws.addNamed("rename.txt", "same bytes moved\n");

    std::string rootA;
    std::string rootB;
    {
        yams::cli::YamsCLI cli;
        cli.setDataPath(ws.dataDir);
        REQUIRE(cli.ensureStorageInitialized().has_value());
        auto contentStore = cli.getContentStore();
        REQUIRE(contentStore != nullptr);

        auto storeTree = [&](yams::metadata::TreeNode& tree) -> std::string {
            tree.computeHash();
            auto bytes = tree.serialize();
            std::vector<std::byte> raw(bytes.size());
            std::memcpy(raw.data(), bytes.data(), bytes.size());
            auto stored = contentStore->storeBytes(raw);
            REQUIRE(stored.has_value());
            return stored.value().contentHash;
        };

        yams::metadata::TreeNode treeA;
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", hKeep, false, 5});
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "mod.cpp", hModOld, false, 11});
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "old.log", hDel, false, 5});
        treeA.addEntry(yams::metadata::TreeEntry{0100644, "before.txt", hRename, false, 17});
        rootA = storeTree(treeA);

        yams::metadata::TreeNode treeB;
        treeB.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", hKeep, false, 5});
        treeB.addEntry(yams::metadata::TreeEntry{0100644, "mod.cpp", hModNew, false, 11});
        treeB.addEntry(yams::metadata::TreeEntry{0100644, "new.cpp", hAdd, false, 11});
        treeB.addEntry(yams::metadata::TreeEntry{0100644, "after.txt", hRename, false, 17});
        rootB = storeTree(treeB);
    }

    sqlite3* db = nullptr;
    const fs::path dbPath = ws.dataDir / "yams.db";
    REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
    auto execSql = [&](const std::string& sql) {
        char* err = nullptr;
        const int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
        if (err) {
            INFO(err);
            sqlite3_free(err);
        }
        REQUIRE(rc == SQLITE_OK);
    };
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('s1', 'S1', '/tmp/s', '" +
            rootA + "', 1000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('s2', 'S2', '/tmp/s', '" +
            rootB + "', 2000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('s-empty', 'SE', '/tmp/s', '', 3000);");
    sqlite3_close(db);

    SECTION("tree format with verbose flag prints added, deleted, modified, renamed, and summary") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1",
                                       "s2", "--format", "tree", "-v"});
        INFO(out);
        REQUIRE(rc == 0);
        CHECK(out.find("Comparing s1") != std::string::npos);
        CHECK(out.find("Added (1 files):") != std::string::npos);
        CHECK(out.find("Deleted (1 files):") != std::string::npos);
        CHECK(out.find("Modified (1 files):") != std::string::npos);
        CHECK(out.find("Renamed (1 files):") != std::string::npos);
        CHECK(out.find("new.cpp") != std::string::npos);
        CHECK(out.find("old.log") != std::string::npos);
        CHECK(out.find("mod.cpp") != std::string::npos);
        CHECK(out.find("before.txt") != std::string::npos);
        CHECK(out.find("after.txt") != std::string::npos);
        CHECK(out.find("Total: 4 changes") != std::string::npos);
    }

    SECTION("flat format and --flat-diff with verbose flag") {
        const auto [rc1, out1] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1",
                                         "s2", "--format", "flat", "-v"});
        INFO(out1);
        REQUIRE(rc1 == 0);
        CHECK(out1.find("A new.cpp") != std::string::npos);
        CHECK(out1.find("D old.log") != std::string::npos);
        CHECK(out1.find("M mod.cpp") != std::string::npos);
        CHECK(out1.find("R after.txt (from before.txt)") != std::string::npos);
        CHECK(out1.find("[old: ") != std::string::npos);
        CHECK(out1.find("[new: ") != std::string::npos);
        CHECK(out1.find("Total changes: 4") != std::string::npos);

        const auto [rc2, out2] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s2", "--flat-diff"});
        REQUIRE(rc2 == 0);
        CHECK(out2.find("Total changes: 4") != std::string::npos);
    }

    SECTION("--stats and --format json on snapshot diffs") {
        const auto [rcStats, outStats] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s2", "--stats"});
        INFO(outStats);
        REQUIRE(rcStats == 0);
        CHECK(outStats.find("Snapshot Comparison: s1") != std::string::npos);
        CHECK(outStats.find("Files added:    1") != std::string::npos);
        CHECK(outStats.find("Files deleted:  1") != std::string::npos);
        CHECK(outStats.find("Files modified: 1") != std::string::npos);
        CHECK(outStats.find("Files renamed:  1") != std::string::npos);
        CHECK(outStats.find("Total changes:  4") != std::string::npos);

        const auto [rcJson, outJson] = runCli(
            {"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s2", "--format", "json"});
        INFO(outJson);
        REQUIRE(rcJson == 0);
        const auto j = parseJsonPayload(outJson);
        CHECK(j.at("summary").at("added") == 1);
        CHECK(j.at("summary").at("deleted") == 1);
        CHECK(j.at("summary").at("modified") == 1);
        CHECK(j.at("summary").at("renamed") == 1);
        CHECK(j.at("summary").at("total") == 4);
    }

    SECTION("--include, --exclude, --type, and --no-renames filters") {
        const auto [rcInc, outInc] =
            runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s2", "--include",
                    "*.cpp,old.?og", "--format", "json"});
        INFO(outInc);
        REQUIRE(rcInc == 0);
        const auto jInc = parseJsonPayload(outInc);
        CHECK(jInc.at("summary").at("total") == 3); // new.cpp, mod.cpp, old.log

        const auto [rcExc, outExc] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                             "s1", "s2", "--exclude", "*.log", "--format", "json"});
        INFO(outExc);
        REQUIRE(rcExc == 0);
        const auto jExc = parseJsonPayload(outExc);
        CHECK(jExc.at("summary").at("deleted") == 0);

        for (const std::string& typeName : {"added", "deleted", "modified", "renamed"}) {
            const auto [rcT, outT] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                             "s1", "s2", "--type", typeName, "--format", "json"});
            INFO(outT);
            REQUIRE(rcT == 0);
            const auto jT = parseJsonPayload(outT);
            CHECK(jT.at("summary").at("total") == 1);
            CHECK(jT.at("changes").at(0).at("type") == typeName);
        }

        const auto [rcNoRen, outNoRen] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                                 "s1", "s2", "--no-renames", "--format", "json"});
        INFO(outNoRen);
        REQUIRE(rcNoRen == 0);
        const auto jNoRen = parseJsonPayload(outNoRen);
        CHECK(jNoRen.at("summary").at("renamed") == 0);
        CHECK(jNoRen.at("summary").at("added") == 2);
        CHECK(jNoRen.at("summary").at("deleted") == 2);
    }

    SECTION("snapshot diff error branches") {
        // --format unified rejected on snapshot diff
        const auto unifiedErr = runCliFull(
            {"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s2", "--format", "unified"});
        CHECK(unifiedErr.code != 0);
        CHECK((unifiedErr.out + unifiedErr.err).find("--format unified is not supported") !=
              std::string::npos);

        // One-sided missing snapshot errors
        const auto missB =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "no-such-snap"});
        CHECK(missB.code != 0);
        CHECK((missB.out + missB.err).find("Snapshot 'no-such-snap' not found") !=
              std::string::npos);

        const auto missA =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "no-such-snap", "s2"});
        CHECK(missA.code != 0);
        CHECK((missA.out + missA.err).find("Snapshot 'no-such-snap' not found") !=
              std::string::npos);

        // Empty tree_root_hash error
        const auto emptyTree =
            runCliFull({"yams", "--data-dir", ws.dataDir.string(), "diff", "s1", "s-empty"});
        CHECK(emptyTree.code != 0);
        CHECK((emptyTree.out + emptyTree.err).find("missing tree metadata") != std::string::npos);
    }
}

namespace yams::cli {
Result<yams::diff::UnifiedDiffResult>
diffDocumentPairFromStore(api::IContentStore& contentStore, const std::string& hashA,
                          std::string_view mimeTypeA, const std::string& hashB,
                          std::string_view mimeTypeB, const yams::diff::UnifiedDiffOptions& opts);
} // namespace yams::cli

namespace {

class CountingMockContentStore final : public yams::api::IContentStore {
public:
    void put(const std::string& hash, std::string_view data) {
        std::vector<std::byte> bytes(data.size());
        if (!data.empty()) {
            std::memcpy(bytes.data(), data.data(), data.size());
        }
        blobs_[hash] = std::move(bytes);
    }

    yams::Result<yams::api::StoreResult> store(const std::filesystem::path&,
                                               const yams::api::ContentMetadata&,
                                               yams::api::ProgressCallback) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<yams::api::RetrieveResult> retrieve(const std::string&,
                                                     const std::filesystem::path&,
                                                     yams::api::ProgressCallback) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<yams::api::StoreResult> storeStream(std::istream&,
                                                     const yams::api::ContentMetadata&,
                                                     yams::api::ProgressCallback) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<yams::api::RetrieveResult> retrieveStream(const std::string&, std::ostream&,
                                                           yams::api::ProgressCallback) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<yams::api::StoreResult> storeBytes(std::span<const std::byte>,
                                                    const yams::api::ContentMetadata&) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<std::vector<std::byte>> retrieveBytes(const std::string& hash) override {
        ++retrieveBytesCalls;
        auto it = blobs_.find(hash);
        if (it == blobs_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "missing blob"};
        }
        return it->second;
    }
    yams::Result<std::vector<std::byte>> retrieveBytesPrefix(const std::string& hash,
                                                             std::size_t maxBytes) override {
        ++retrieveBytesPrefixCalls;
        auto it = blobs_.find(hash);
        if (it == blobs_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "missing blob"};
        }
        const std::size_t take = std::min(maxBytes, it->second.size());
        return std::vector<std::byte>(it->second.begin(),
                                      it->second.begin() + static_cast<std::ptrdiff_t>(take));
    }
    yams::Result<RawContent> retrieveRaw(const std::string&) override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    std::future<yams::Result<RawContent>> retrieveRawAsync(const std::string&) override {
        std::promise<yams::Result<RawContent>> p;
        p.set_value(yams::Error{yams::ErrorCode::NotImplemented, "unused"});
        return p.get_future();
    }
    yams::Result<bool> exists(const std::string& hash) const override {
        return blobs_.find(hash) != blobs_.end();
    }
    yams::Result<bool> remove(const std::string&) override { return false; }
    yams::Result<yams::api::ContentMetadata> getMetadata(const std::string&) const override {
        return yams::Error{yams::ErrorCode::NotImplemented, "unused"};
    }
    yams::Result<void> updateMetadata(const std::string&,
                                      const yams::api::ContentMetadata&) override {
        return {};
    }
    std::vector<yams::Result<yams::api::StoreResult>>
    storeBatch(const std::vector<std::filesystem::path>&,
               const std::vector<yams::api::ContentMetadata>&) override {
        return {};
    }
    std::vector<yams::Result<bool>> removeBatch(const std::vector<std::string>&) override {
        return {};
    }
    yams::api::ContentStoreStats getStats() const override { return {}; }
    yams::api::HealthStatus checkHealth() const override { return {}; }
    yams::Result<void> verify(yams::api::ProgressCallback) override { return {}; }
    yams::Result<void> compact(yams::api::ProgressCallback) override { return {}; }
    yams::Result<void> garbageCollect(yams::api::ProgressCallback) override { return {}; }

    std::size_t retrieveBytesCalls = 0;
    std::size_t retrieveBytesPrefixCalls = 0;

private:
    std::unordered_map<std::string, std::vector<std::byte>> blobs_;
};

} // namespace

TEST_CASE("UnifiedDiff interned-ID Myers handles large common-prefix JSON/log lines and multi-hunk "
          "edits",
          "[diff][interning][catch2]") {
    using namespace yams::diff;

    const std::string longPrefix(200, 'x');
    std::string a;
    std::string b;
    for (int i = 0; i < 400; ++i) {
        const std::string line = "{\"ts\":\"2026-12-07T00:00:00Z\",\"pad\":\"" + longPrefix +
                                 "\",\"seq\":" + std::to_string(i) + "}\n";
        a += line;
        if (i == 50) {
            b += "{\"ts\":\"2026-12-07T00:00:00Z\",\"pad\":\"" + longPrefix +
                 "\",\"seq\":50,\"edited\":true}\n";
        } else if (i == 200) {
            // Deleted line 200
        } else if (i == 350) {
            b += line;
            b += "{\"ts\":\"2026-12-07T00:00:00Z\",\"pad\":\"" + longPrefix +
                 "\",\"seq\":350.5,\"inserted\":true}\n";
        } else {
            b += line;
        }
    }

    const auto res = computeUnifiedDiff(a, b);
    CHECK_FALSE(res.identical);
    CHECK_FALSE(res.binary);
    CHECK_FALSE(res.truncated);
    CHECK(res.additions == 2);
    CHECK(res.deletions == 2);
    CHECK(res.hunks.size() == 3);
    assertDeletesBeforeAddsInAllHunks(res);

    const auto applied = applyUnifiedDiffHunks(a, res);
    REQUIRE(applied.has_value());
    CHECK(applied.value() == b);

    // Line differing only in trailing newline must not collide in interning table
    const auto eofRes = computeUnifiedDiff("same\nlast\n", "same\nlast");
    CHECK_FALSE(eofRes.identical);
    CHECK(eofRes.additions == 1);
    CHECK(eofRes.deletions == 1);
    const auto eofApplied = applyUnifiedDiffHunks("same\nlast\n", eofRes);
    REQUIRE(eofApplied.has_value());
    CHECK(eofApplied.value() == "same\nlast");
}

TEST_CASE("DiffCommand store helpers short-circuit same-hash and binary prefix without full reads",
          "[cli][diff][perf][catch2]") {
    CountingMockContentStore store;
    const std::string hashA(64, 'a');
    const std::string hashB(64, 'b');

    yams::diff::UnifiedDiffOptions opts;
    opts.labelA = "a/doc";
    opts.labelB = "b/doc";

    SECTION("same-hash short-circuits with zero storage reads") {
        auto textRes = yams::cli::diffDocumentPairFromStore(store, hashA, "text/plain", hashA,
                                                            "text/plain", opts);
        REQUIRE(textRes.has_value());
        CHECK(textRes.value().identical);
        CHECK_FALSE(textRes.value().binary);
        CHECK(store.retrieveBytesPrefixCalls == 0);
        CHECK(store.retrieveBytesCalls == 0);

        auto binRes = yams::cli::diffDocumentPairFromStore(store, hashA, "application/octet-stream",
                                                           hashA, "application/octet-stream", opts);
        REQUIRE(binRes.has_value());
        CHECK(binRes.value().identical);
        CHECK(binRes.value().binary);
        CHECK(store.retrieveBytesPrefixCalls == 0);
        CHECK(store.retrieveBytesCalls == 0);

        // Raw CAS hash with empty MIME types probes only the 8 KiB prefix so identical binary
        // blobs are still reported as binary without loading full content.
        std::string largeBin(32768, 'X');
        largeBin[64] = '\0';
        store.put(hashB, largeBin);
        auto rawBinRes = yams::cli::diffDocumentPairFromStore(store, hashB, "", hashB, "", opts);
        REQUIRE(rawBinRes.has_value());
        CHECK(rawBinRes.value().identical);
        CHECK(rawBinRes.value().binary);
        CHECK(store.retrieveBytesPrefixCalls == 1);
        CHECK(store.retrieveBytesCalls == 0);
    }

    SECTION("binary 8 KiB prefix probe never calls retrieveBytes on large blobs") {
        std::string largeBinA(32768, 'A');
        largeBinA[100] = '\0';
        std::string largeBinB(32768, 'B');
        largeBinB[200] = '\0';
        store.put(hashA, largeBinA);
        store.put(hashB, largeBinB);

        auto res = yams::cli::diffDocumentPairFromStore(store, hashA, "", hashB, "", opts);
        REQUIRE(res.has_value());
        CHECK(res.value().binary);
        CHECK_FALSE(res.value().identical);
        CHECK(res.value().unifiedText == "Binary files a/doc and b/doc differ\n");
        CHECK(store.retrieveBytesPrefixCalls == 2);
        CHECK(store.retrieveBytesCalls == 0);
    }

    SECTION("small text files reuse 8 KiB prefix buffer with zero retrieveBytes calls") {
        store.put(hashA, "line1\nline2\n");
        store.put(hashB, "line1\nline2-mod\n");

        auto res = yams::cli::diffDocumentPairFromStore(store, hashA, "text/plain", hashB,
                                                        "text/plain", opts);
        REQUIRE(res.has_value());
        CHECK_FALSE(res.value().binary);
        CHECK(res.value().additions == 1);
        CHECK(res.value().deletions == 1);
        CHECK(store.retrieveBytesPrefixCalls == 2);
        CHECK(store.retrieveBytesCalls == 0);
    }

    SECTION("exact 8192-byte text files fall back to retrieveBytes and diff accurately without "
            "truncation") {
        // Construct two 8192-byte text files differing only in the final line at the boundary.
        std::string exactA;
        std::string exactB;
        exactA.reserve(8192);
        exactB.reserve(8192);
        for (int i = 0; i < 255; ++i) {
            std::string line = "0123456789abcdef0123456789abcde\n"; // 32 bytes
            exactA += line;
            exactB += line;
        }
        exactA += "final-line-aaaaaaaaaaaaaaaaaaaa\n"; // 32 bytes -> total 8192 bytes
        exactB += "final-line-bbbbbbbbbbbbbbbbbbbb\n"; // 32 bytes -> total 8192 bytes
        REQUIRE(exactA.size() == 8192);
        REQUIRE(exactB.size() == 8192);
        store.put(hashA, exactA);
        store.put(hashB, exactB);

        auto res = yams::cli::diffDocumentPairFromStore(store, hashA, "text/plain", hashB,
                                                        "text/plain", opts);
        REQUIRE(res.has_value());
        CHECK_FALSE(res.value().binary);
        CHECK_FALSE(res.value().truncated);
        CHECK(res.value().additions == 1);
        CHECK(res.value().deletions == 1);
        CHECK(res.value().unifiedText.find("-final-line-aaaaaaaaaaaaaaaaaaaa\n") !=
              std::string::npos);
        CHECK(res.value().unifiedText.find("+final-line-bbbbbbbbbbbbbbbbbbbb\n") !=
              std::string::npos);
        CHECK(store.retrieveBytesPrefixCalls == 2);
        CHECK(store.retrieveBytesCalls == 2);
    }

    SECTION("large text files (> 8 KiB) load full bytes via zero-copy view and diff accurately") {
        std::string bigA;
        std::string bigB;
        for (int i = 0; i < 600; ++i) {
            std::string line = "entry-" + std::to_string(i) + "-padding-payload-text\n";
            bigA += line;
            bigB += (i == 550) ? "entry-550-MODIFIED-payload-text\n" : line;
        }
        REQUIRE(bigA.size() > 8192);
        store.put(hashA, bigA);
        store.put(hashB, bigB);

        auto res = yams::cli::diffDocumentPairFromStore(store, hashA, "text/plain", hashB,
                                                        "text/plain", opts);
        REQUIRE(res.has_value());
        CHECK_FALSE(res.value().binary);
        CHECK(res.value().additions == 1);
        CHECK(res.value().deletions == 1);
        CHECK(store.retrieveBytesPrefixCalls == 2);
        CHECK(store.retrieveBytesCalls == 2);
    }
}

TEST_CASE("CLI diff short-circuits identical snapshot roots and recurses nested subtrees",
          "[cli][diff][snapshot][perf][catch2]") {
    TempCliWorkspace ws;
    const std::string hKeep = ws.addNamed("keep.txt", "keep\n");
    const std::string hModOld = ws.addNamed("mod_old.txt", "old\n");
    const std::string hModNew = ws.addNamed("mod_new.txt", "new\n");

    std::string nestedRootA;
    std::string nestedRootB;
    {
        yams::cli::YamsCLI cli;
        cli.setDataPath(ws.dataDir);
        REQUIRE(cli.ensureStorageInitialized().has_value());
        auto contentStore = cli.getContentStore();
        REQUIRE(contentStore != nullptr);

        auto storeTree = [&](yams::metadata::TreeNode& tree) -> std::string {
            auto bytes = tree.serialize();
            std::vector<std::byte> raw(bytes.size());
            std::memcpy(raw.data(), bytes.data(), bytes.size());
            auto stored = contentStore->storeBytes(raw);
            REQUIRE(stored.has_value());
            return stored.value().contentHash;
        };

        yams::metadata::TreeNode subA;
        subA.addEntry(yams::metadata::TreeEntry{0100644, "deep.txt", hModOld, false, 4});
        const std::string subAHash = storeTree(subA);

        yams::metadata::TreeNode subB;
        subB.addEntry(yams::metadata::TreeEntry{0100644, "deep.txt", hModNew, false, 4});
        const std::string subBHash = storeTree(subB);

        yams::metadata::TreeNode rootA;
        rootA.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", hKeep, false, 5});
        rootA.addEntry(yams::metadata::TreeEntry{040000, "sub", subAHash, true, 0});
        nestedRootA = storeTree(rootA);

        yams::metadata::TreeNode rootB;
        rootB.addEntry(yams::metadata::TreeEntry{0100644, "keep.txt", hKeep, false, 5});
        rootB.addEntry(yams::metadata::TreeEntry{040000, "sub", subBHash, true, 0});
        nestedRootB = storeTree(rootB);
    }

    const std::string unstoredRootHash(64, '9');
    sqlite3* db = nullptr;
    const fs::path dbPath = ws.dataDir / "yams.db";
    REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
    auto execSql = [&](const std::string& sql) {
        char* err = nullptr;
        const int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
        if (err) {
            INFO(err);
            sqlite3_free(err);
        }
        REQUIRE(rc == SQLITE_OK);
    };
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('same-1', 'S1', '/tmp/s', '" +
            unstoredRootHash + "', 1000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('same-2', 'S2', '/tmp/s', '" +
            unstoredRootHash + "', 2000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('nested-a', 'NA', '/tmp/s', '" +
            nestedRootA + "', 3000);");
    execSql("INSERT INTO tree_snapshots (snapshot_id, snapshot_label, directory_path, "
            "tree_root_hash, created_at) VALUES ('nested-b', 'NB', '/tmp/s', '" +
            nestedRootB + "', 4000);");
    sqlite3_close(db);

    SECTION("identical tree_root_hash succeeds without loading unstored CAS root") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff", "same-1",
                                       "same-2", "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        CHECK(j.at("summary").at("total") == 0);
        CHECK(j.at("changes").empty());
    }

    SECTION("nested snapshot diff loads child subtrees recursively") {
        const auto [rc, out] = runCli({"yams", "--data-dir", ws.dataDir.string(), "diff",
                                       "nested-a", "nested-b", "--format", "json"});
        INFO(out);
        REQUIRE(rc == 0);
        const auto j = parseJsonPayload(out);
        REQUIRE(j.at("changes").size() == 1);
        CHECK(j.at("changes").at(0).at("type") == "modified");
        CHECK(j.at("changes").at(0).at("path") == "sub/deep.txt");
    }
}
