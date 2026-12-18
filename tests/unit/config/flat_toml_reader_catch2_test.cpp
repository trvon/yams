// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>

#include <yams/config/config_helpers.h>

#include "../../common/test_helpers_catch2.h"

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

namespace {

class FlatTomlFixture {
public:
    FlatTomlFixture() : directory_{"yams_flat_toml_"}, path_{directory_.path() / "config.toml"} {}

    std::filesystem::path write(std::string_view content) const {
        std::ofstream stream(path_);
        REQUIRE(stream.good());
        stream << content;
        stream.close();
        return path_;
    }

private:
    yams::test::TempDirGuard directory_;
    std::filesystem::path path_;
};

} // namespace

TEST_CASE_METHOD(FlatTomlFixture, "flat TOML reader preserves ordinary lookup semantics",
                 "[config][flat_toml]") {
    const auto path = write(R"toml(
root = "C:\\Users\\alice\\yams" # platform path
list = ["alpha", "beta#value"] # raw array

[search.path_tree]
mode = 'preferred'
quoted_hash = "# not a comment"
mixed_quote = "O'Brien#docs"
escaped_quote = "quoted \"#\" text" # trailing comment
single_mixed = 'say "hello"#inside' # trailing comment

[embeddings]
runtime.batch_size = 64
)toml");

    const auto values = yams::config::parse_simple_toml(path);
    CHECK((values.at("root") == R"(C:\Users\alice\yams)"));
    CHECK((values.at("list") == R"(["alpha", "beta#value"])"));
    CHECK((values.at("search.path_tree.mode") == "preferred"));
    CHECK((values.at("search.path_tree.quoted_hash") == "# not a comment"));
    CHECK((values.at("search.path_tree.mixed_quote") == "O'Brien#docs"));
    CHECK((values.at("search.path_tree.escaped_quote") == R"(quoted "#" text)"));
    CHECK((values.at("search.path_tree.single_mixed") == "say \"hello\"#inside"));
    CHECK((values.at("embeddings.runtime.batch_size") == "64"));
}

TEST_CASE("path-list decoding preserves quoted commas and platform paths",
          "[config][flat_toml][paths]") {
    const auto paths = yams::config::parse_path_list(R"(["C:\\corpus,old", 'D:\\corpus'])");
    REQUIRE((paths.size() == 2));
    CHECK((paths[0].string() == R"(C:\corpus,old)"));
    // A single-quoted TOML literal string has no escapes; its backslashes are kept as written.
    CHECK((paths[1].string() == R"(D:\\corpus)"));
}

TEST_CASE_METHOD(FlatTomlFixture,
                 "flat TOML reader decodes the escapes YAMS writes and keeps other backslashes",
                 "[config][flat_toml][escapes]") {
    // `yams init` writes `\\` and `\"` escapes; reading them back raw doubled every Windows
    // separator in the data directory. Hand-written Windows paths with single backslashes
    // (not valid TOML, but common) must keep working, so other sequences stay as written.
    const auto path = write(R"toml(
escaped_path = "C:\\Users\\alice\\yams"
unc_path = "\\\\server\\share"
hand_written = "C:\temp\new\Users"
quote_inside = "say \"hi\""
literal = 'C:\\kept\\as\\is'
)toml");

    const auto values = yams::config::parse_simple_toml(path);
    CHECK((values.at("escaped_path") == R"(C:\Users\alice\yams)"));
    CHECK((values.at("unc_path") == R"(\\server\share)"));
    CHECK((values.at("hand_written") == R"(C:\temp\new\Users)"));
    CHECK((values.at("quote_inside") == R"(say "hi")"));
    CHECK((values.at("literal") == R"(C:\\kept\\as\\is)"));
}

TEST_CASE_METHOD(FlatTomlFixture, "single-value lookup delegates to flat TOML semantics",
                 "[config][flat_toml]") {
    const auto path = write(R"toml(
[paths]
quoted_hash = "value#inside" # trailing comment
single_hash = 'single#inside' # trailing comment
)toml");

    CHECK((yams::config::parse_config_value(path, "paths", "quoted_hash") == "value#inside"));
    CHECK((yams::config::parse_config_value(path, "paths", "single_hash") == "single#inside"));
    CHECK(yams::config::parse_config_value(path, "paths", "missing").empty());
}

TEST_CASE_METHOD(FlatTomlFixture, "config path aliases share one documented precedence",
                 "[config][flat_toml][path]") {
    const auto canonical = write("[daemon]\nmode = \"canonical\"\n");
    const auto compatibility = canonical.parent_path() / "compatibility.toml";
    std::ofstream(compatibility) << "[daemon]\nmode = \"compatibility\"\n";

    yams::test::ScopedEnvVar canonicalEnvironment{"YAMS_CONFIG", canonical.string()};
    yams::test::ScopedEnvVar compatibilityEnvironment{"YAMS_CONFIG_PATH", compatibility.string()};
    yams::test::ScopedEnvVar embeddedMode{"YAMS_EMBEDDED", std::nullopt};

    CHECK((yams::config::get_config_path() == compatibility));
    CHECK((yams::config::resolve_daemon_mode_from_config() == "compatibility"));
    CHECK((yams::config::get_config_path("/explicit/config.toml") ==
           std::filesystem::path{"/explicit/config.toml"}));

    std::filesystem::remove(compatibility);
    CHECK((yams::config::get_config_path() == canonical));
    CHECK((yams::config::resolve_daemon_mode_from_config() == "canonical"));
    const auto runtimePaths = yams::config::resolve_runtime_paths();
    REQUIRE(runtimePaths.has_value());
    CHECK((runtimePaths.value().configFile.value == canonical));
    CHECK((runtimePaths.value().configFile.sourceName == "YAMS_CONFIG"));
}

TEST_CASE_METHOD(FlatTomlFixture,
                 "writing config values keeps existing escaped values and escapes new ones",
                 "[config][flat_toml][escapes][write]") {
    // write_config_values edits in place and must re-encode escapes in new values so setting
    // one key never corrupts an init-written path.
    const auto path = write(R"toml(
[core]
data_dir = "C:\\Users\\alice\\yams"
greeting = "say \"hi\""
)toml");

    REQUIRE(yams::config::write_config_values(path, {{"core.added", R"(D:\corpus "new")"}}));

    const auto values = yams::config::parse_simple_toml(path);
    CHECK((values.at("core.data_dir") == R"(C:\Users\alice\yams)"));
    CHECK((values.at("core.greeting") == R"(say "hi")"));
    CHECK((values.at("core.added") == R"(D:\corpus "new")"));

    std::ifstream in(path);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(text.find(R"(data_dir = "C:\\Users\\alice\\yams")") != std::string::npos);
}

TEST_CASE_METHOD(FlatTomlFixture,
                 "write_config_values preserves comments, sections, and TOML types in-place",
                 "[config][flat_toml][write][preserve]") {
    const auto path = write("# Header comment\n"
                            "top_count = 7 # inline top comment\n\n"
                            "[core]\n"
                            "# keep comment\n"
                            "data_dir = \"/tmp/yams\"\n"
                            "enable = true\n"
                            "tags = [\n"
                            "  \"alpha\",\n"
                            "  \"beta\",\n"
                            "]\n"
                            "untouched = [\n"
                            "  \"one\",\n"
                            "  \"two\",\n"
                            "]\n\n"
                            "[storage.s3.r2]\n"
                            "account_id = \"00000000000000000000000000000000\"\n"
                            "ttl_seconds = 900 # existing r2 comment\n\n"
                            "[embeddings]\n"
                            "runtime.batch_size = 32\n");

#ifndef _WIN32
    std::filesystem::permissions(path,
                                 std::filesystem::perms::owner_read |
                                     std::filesystem::perms::owner_write |
                                     std::filesystem::perms::group_read,
                                 std::filesystem::perm_options::replace);
#endif

    REQUIRE(yams::config::write_config_values(
        path, {
                  {"storage.s3.r2.ttl_seconds", "1800"},
                  {"storage.s3.r2.parent_access_key_id", "11111111111111111111111111111111"},
                  {"embeddings.runtime.batch_size", "64"},
                  {"core.tags", R"(["gamma", "delta"])"},
                  {"core.ratio", "0.25"},
                  {"core.neg", "-1"},
                  {"core.zero", "0"},
                  {"core.flag", "false"},
                  {"core.semver", "1.0.0"},
                  {"core.dotprefix", ".part"},
                  {"core.brackets", "[a] [b]"},
                  {"core.empty", ""},
                  {"new_section.sub.key", "true"},
              }));

    std::ifstream in(path);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());

    // Comments, blank lines, and untouched typed values/multiline arrays preserved verbatim.
    CHECK(text.find("# Header comment\n") != std::string::npos);
    CHECK(text.find("top_count = 7 # inline top comment\n") != std::string::npos);
    CHECK(text.find("# keep comment\n") != std::string::npos);
    CHECK(text.find("enable = true\n") != std::string::npos);
    CHECK(text.find("untouched = [\n  \"one\",\n  \"two\",\n]\n") != std::string::npos);
    CHECK(text.find("[storage.s3.r2]\n") != std::string::npos);
    CHECK(text.find("account_id = \"00000000000000000000000000000000\"\n") != std::string::npos);
    CHECK(text.find("ttl_seconds = 1800 # existing r2 comment\n") != std::string::npos);
    CHECK(text.find("parent_access_key_id = \"11111111111111111111111111111111\"\n") !=
          std::string::npos);
    CHECK(text.find("runtime.batch_size = 64\n") != std::string::npos);
    // Multiline array update must remove old continuation lines.
    CHECK(text.find("\"alpha\"") == std::string::npos);
    CHECK(text.find("tags = [\"gamma\", \"delta\"]\n") != std::string::npos);
    // Scalar typing rules.
    CHECK(text.find("ratio = 0.25\n") != std::string::npos);
    CHECK(text.find("neg = -1\n") != std::string::npos);
    CHECK(text.find("zero = 0\n") != std::string::npos);
    CHECK(text.find("flag = false\n") != std::string::npos);
    CHECK(text.find("semver = \"1.0.0\"\n") != std::string::npos);
    CHECK(text.find("dotprefix = \".part\"\n") != std::string::npos);
    CHECK(text.find("brackets = \"[a] [b]\"\n") != std::string::npos);
    CHECK(text.find("empty = \"\"\n") != std::string::npos);
    // Nested new section splits on last dot.
    CHECK(text.find("[new_section.sub]\nkey = true\n") != std::string::npos);

    // No sibling temporary files left behind.
    for (const auto& entry : std::filesystem::directory_iterator(path.parent_path())) {
        CHECK(entry.path().filename().string().find(".tmp") == std::string::npos);
    }

#ifndef _WIN32
    const auto perms = std::filesystem::status(path).permissions();
    CHECK((perms & std::filesystem::perms::group_read) != std::filesystem::perms::none);
    CHECK((perms & std::filesystem::perms::others_read) == std::filesystem::perms::none);
#endif

    // Writing to a directory fails cleanly without creating temp files.
    CHECK_FALSE(yams::config::write_config_value(path.parent_path(), "core.data_dir", "/x"));
}

TEST_CASE_METHOD(FlatTomlFixture, "write_config_values handles files without trailing newline",
                 "[config][flat_toml][write][preserve]") {
    const auto path = write("[core]\ndata_dir = \"/tmp/a\"");
    REQUIRE(yams::config::write_config_values(path, {{"daemon.mode", "embedded"}}));

    const auto parsed = yams::config::parse_simple_toml(path);
    CHECK((parsed.at("core.data_dir") == "/tmp/a"));
    CHECK((parsed.at("daemon.mode") == "embedded"));

    std::ifstream in(path);
    const std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(text.find("data_dir = \"/tmp/a\"\n\n[daemon]\nmode = \"embedded\"\n") !=
          std::string::npos);
}

TEST_CASE_METHOD(FlatTomlFixture,
                 "write_config_values quotes bracketed strings with comments or newlines",
                 "[config][flat_toml][write][preserve]") {
    const auto path = write("[core]\nfollowing = \"keep_me\"\n");
    REQUIRE(yams::config::write_config_values(
        path, {{"core.hash_array", "[a # b]"}, {"core.nl_array", "[\"a\",\n\"b\"]"}}));

    const auto afterFirst = yams::config::parse_simple_toml(path);
    CHECK((afterFirst.at("core.hash_array") == "[a # b]"));
    // parse_simple_toml intentionally preserves \n escape sequences rather than decoding them
    // (to keep Windows paths like C:\temp\new intact); verify raw single-line quoting + round-trip.
    CHECK((afterFirst.at("core.nl_array") == R"(["a",\n"b"])"));
    CHECK((afterFirst.at("core.following") == "keep_me"));

    // Updating the bracketed keys again must not swallow following keys as continuations.
    REQUIRE(yams::config::write_config_values(
        path, {{"core.hash_array", "[c # d]"}, {"core.nl_array", "[\"c\",\n\"d\"]"}}));
    const auto afterSecond = yams::config::parse_simple_toml(path);
    CHECK((afterSecond.at("core.hash_array") == "[c # d]"));
    CHECK((afterSecond.at("core.nl_array") == R"(["c",\n"d"])"));
    CHECK((afterSecond.at("core.following") == "keep_me"));
}
