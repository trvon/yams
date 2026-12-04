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
#include <sstream>
#include <string>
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
