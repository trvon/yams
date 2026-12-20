// Tests for common glob/wildcard utilities.

#include <catch2/catch_test_macros.hpp>

#include <sstream>
#include <string>

#include <yams/common/gitignore.h>
#include <yams/common/pattern_utils.h>

using yams::common::brace_expand;
using yams::common::glob_match_anchored;
using yams::common::glob_match_path;
using yams::common::glob_to_sql_like;
using yams::common::has_wildcards;
using yams::common::match_segment;
using yams::common::matchesGitignore;
using yams::common::normalize_path;
using yams::common::parseGitignorePatterns;
using yams::common::split_patterns;
using yams::common::wildcard_match;

TEST_CASE("common::wildcard_match basics", "[common][pattern][wildcard][catch2]") {
    CHECK(wildcard_match("", ""));
    CHECK(wildcard_match("a", "a"));
    CHECK_FALSE(wildcard_match("a", "b"));

    CHECK(wildcard_match("abc", "a?c"));
    CHECK_FALSE(wildcard_match("abc", "a?d"));

    CHECK(wildcard_match("abc", "*"));
    CHECK(wildcard_match("abc", "a*"));
    CHECK(wildcard_match("abc", "*c"));
    CHECK(wildcard_match("abc", "a*c"));
    CHECK_FALSE(wildcard_match("abc", "a*d"));

    // Backtracking behavior: star matches varying lengths.
    CHECK(wildcard_match("abbbc", "a*bc"));
    CHECK(wildcard_match("abbbc", "a*b*c"));
}

TEST_CASE("common::glob_match_anchored preserves literal anchored path glob semantics",
          "[common][pattern][glob][catch2]") {
    CHECK(glob_match_anchored("", ""));
    CHECK_FALSE(glob_match_anchored("a", ""));
    CHECK(glob_match_anchored("intro.md", "*.md"));
    CHECK_FALSE(glob_match_anchored("docs/intro.md", "*.md"));
    CHECK(glob_match_anchored("docs/guide/intro.md", "**/*.md"));
    CHECK(glob_match_anchored("src/main.cpp", "src/**/main.cpp"));
    CHECK(glob_match_anchored("src/a/b/main.cpp", "src/**/main.cpp"));
    CHECK_FALSE(glob_match_anchored("src/a/b/main.cpp", "src/*/main.cpp"));
    CHECK(glob_match_anchored("/work/repo/inside.txt", "/work/repo/**/*"));
    CHECK(glob_match_anchored("/work/repo/nested/deeper.txt", "/work/repo/**/*"));
    CHECK_FALSE(glob_match_anchored("/work/repository/other.txt", "/work/repo/**/*"));
    CHECK(glob_match_anchored("file1.txt", "file?.txt"));
    CHECK_FALSE(glob_match_anchored("aXb", "a.b"));

    // Brackets and braces stay literal (no character class or brace expansion).
    CHECK(glob_match_anchored("a/[x].md", "**/[x].md"));
    CHECK_FALSE(glob_match_anchored("x.md", "[x].md"));
    CHECK(glob_match_anchored("a/{b,c}.txt", "**/{b,c}.txt"));
    CHECK_FALSE(glob_match_anchored("a/b.txt", "**/{b,c}.txt"));

    // Edge cases with mixed ** and **/.
    CHECK(glob_match_anchored("", "**/"));
    CHECK(glob_match_anchored("a/b/", "**/"));
    CHECK_FALSE(glob_match_anchored("a/b", "**/"));
    CHECK(glob_match_anchored("abx/bc", "a**b**/c"));
    CHECK(glob_match_anchored("a/b/c", "a**c"));
    CHECK(glob_match_anchored("a/b/c", "a***c"));

    // Long pattern exceeding stack state capacity exercises heap fallback cleanly.
    const std::string longSeg(300, 'a');
    CHECK(glob_match_anchored("x/" + longSeg + ".txt", "**/" + longSeg + ".txt"));
    CHECK_FALSE(glob_match_anchored("x/" + longSeg + ".md", "**/" + longSeg + ".txt"));
}

TEST_CASE("common::normalize_path normalizes separators and slashes",
          "[common][pattern][path][catch2]") {
    CHECK(normalize_path("a/b/c") == "a/b/c");
    CHECK(normalize_path("a\\b\\c") == "a/b/c");
    CHECK(normalize_path("a//b///c/") == "a/b/c");
    CHECK(normalize_path("/") == "/");
}

TEST_CASE("common::brace_expand expands simple and nested sets",
          "[common][pattern][brace][catch2]") {
    {
        const auto out = brace_expand("*.{cpp,hpp}");
        REQUIRE(out.size() == 2);
        CHECK(out[0] == "*.cpp");
        CHECK(out[1] == "*.hpp");
    }
    {
        const auto out = brace_expand("{a,{b,c}}.txt");
        REQUIRE(out.size() == 3);
        CHECK(out[0] == "a.txt");
        CHECK(out[1] == "b.txt");
        CHECK(out[2] == "c.txt");
    }
    {
        const auto out = brace_expand("no_braces");
        REQUIRE(out.size() == 1);
        CHECK(out[0] == "no_braces");
    }
}

TEST_CASE("common::match_segment supports ?, *, and character classes",
          "[common][pattern][segment][catch2]") {
    CHECK(match_segment("main.cpp", "*.cpp"));
    CHECK(match_segment("a", "?"));
    CHECK_FALSE(match_segment("", "?"));

    CHECK(match_segment("a1", "a[0-9]"));
    CHECK_FALSE(match_segment("aa", "a[0-9]"));

    CHECK(match_segment("b", "[!a]"));
    CHECK_FALSE(match_segment("a", "[!a]"));

    CHECK(match_segment("x", "[xyz]"));
    CHECK_FALSE(match_segment("q", "[xyz]"));
}

TEST_CASE("common::glob_match_path supports **, anchors, and brace alternatives",
          "[common][pattern][glob][catch2]") {
    // ** spans segments
    CHECK(glob_match_path("src/main.cpp", "src/**/main.cpp"));
    CHECK(glob_match_path("src/a/b/main.cpp", "src/**/main.cpp"));

    // implicit leading ** when unanchored
    CHECK(glob_match_path("a/b/c.cpp", "c.cpp"));
    CHECK(glob_match_path("a/b/c.cpp", "*.cpp"));

    // anchored patterns match from the beginning
    CHECK_FALSE(glob_match_path("a/src/x.cpp", "^src/*.cpp"));
    CHECK(glob_match_path("src/x.cpp", "^src/*.cpp"));

    // brace expansion
    CHECK(glob_match_path("include/x.hpp", "**/*.{cpp,hpp}"));
    CHECK(glob_match_path("src/x.cpp", "**/*.{cpp,hpp}"));
    CHECK_FALSE(glob_match_path("src/x.c", "**/*.{cpp,hpp}"));

    // path normalization during matching
    CHECK(glob_match_path("src\\a\\b\\x.cpp", "src/**/x.cpp"));

    // unanchored patterns may match in the middle (implicit leading **)
    CHECK(glob_match_path("a/b/x/b/c", "b/c"));
    CHECK(glob_match_path("a/b/x/b/c", "b/*"));
    CHECK_FALSE(glob_match_path("a/b/x/b/c", "^b/c"));

    // ** at end can match zero or more segments
    CHECK(glob_match_path("a/b", "a/**"));
    CHECK(glob_match_path("a/b/c", "a/**"));
    CHECK(glob_match_path("a", "a/**"));

    // consecutive ** behaves the same
    CHECK(glob_match_path("a/b/c", "a/**/**/c"));

    // character classes within a segment
    CHECK(glob_match_path("src/a1/file.txt", "src/a[0-9]/*.txt"));
    CHECK_FALSE(glob_match_path("src/aa/file.txt", "src/a[0-9]/*.txt"));

    // patterns with no path segments
    CHECK_FALSE(glob_match_path("a/b/c.txt", ""));
    CHECK_FALSE(glob_match_path("a/b/c.txt", "^"));
}

TEST_CASE("common::split_patterns trims and skips empties", "[common][pattern][split][catch2]") {
    {
        const auto out = split_patterns("");
        CHECK(out.empty());
    }

    {
        const auto out = split_patterns("  a , , b,,  c  ");
        REQUIRE(out.size() == 3);
        CHECK(out[0] == "a");
        CHECK(out[1] == "b");
        CHECK(out[2] == "c");
    }
}

TEST_CASE("common::glob_to_sql_like converts glob metacharacters",
          "[common][pattern][sql][catch2]") {
    CHECK(glob_to_sql_like("*") == "%");
    CHECK(glob_to_sql_like("?") == "_");
    CHECK(glob_to_sql_like("a*b?c") == "a%b_c");
    CHECK(glob_to_sql_like("no_wildcards") == "no_wildcards");
}

TEST_CASE("common::has_wildcards reports wildcard metacharacters",
          "[common][pattern][wildcards][catch2]") {
    CHECK_FALSE(has_wildcards("abc"));
    CHECK(has_wildcards("a*c"));
    CHECK(has_wildcards("a?c"));
}

TEST_CASE("common::gitignore patterns prune ignored working-tree paths",
          "[common][pattern][gitignore][catch2]") {
    std::istringstream input{"# transient agent state\n"
                             ".claude/\n"
                             "*.tmp\n"
                             "/root-only.txt\n"
                             "config/generated/\n"
                             "!keep.tmp\n"};

    const auto patterns = parseGitignorePatterns(input);

    CHECK(matchesGitignore(".claude", patterns));
    CHECK(matchesGitignore(".claude/worktrees/copy/src/search.cpp", patterns));
    CHECK(matchesGitignore("build/output.tmp", patterns));
    CHECK(matchesGitignore("root-only.txt", patterns));
    CHECK_FALSE(matchesGitignore("nested/root-only.txt", patterns));
    CHECK(matchesGitignore("config/generated/cache.bin", patterns));
    CHECK_FALSE(matchesGitignore("nested/config/generated/cache.bin", patterns));
    CHECK_FALSE(matchesGitignore("src/search.cpp", patterns));
}

TEST_CASE("PathPatternSet answers like matching each pattern in turn", "[common][pattern]") {
    using yams::common::glob_match_path;
    using yams::common::PathPatternSet;

    std::istringstream gitignore("build/\n*.o\n/dist\ndocs/**/*.tmp\n# note\n!keep.o\n"
                                 "third_party/{a,b}/gen\n.cache\n");
    const auto patterns = yams::common::parseGitignorePatterns(gitignore);
    const PathPatternSet prepared(patterns);
    REQUIRE_FALSE(prepared.empty());

    const std::vector<std::string> paths{
        "build",
        "build/x/y.cpp",
        "src/build/x",
        "main.o",
        "src/deep/a.o",
        "dist",
        "src/dist",
        "docs/a/b/c.tmp",
        "docs/c.tmp",
        "third_party/a/gen",
        "third_party/c/gen",
        ".cache",
        "x/.cache/y",
        "src/main.cpp",
        "",
        "a\\b\\main.o",
        "./build/x",
        "dist/file",
    };
    for (const auto& path : paths) {
        bool anyPattern = false;
        for (const auto& pattern : patterns) {
            anyPattern = anyPattern || glob_match_path(path, pattern);
        }
        INFO("path: '" << path << "'");
        CHECK(prepared.matches(path) == anyPattern);
        CHECK(yams::common::matchesGitignore(path, prepared) ==
              yams::common::matchesGitignore(path, patterns));
    }
    CHECK(prepared.matches("build/x/y.cpp"));
    CHECK(prepared.matches("src/deep/a.o"));
    CHECK_FALSE(prepared.matches("src/main.cpp"));
    CHECK_FALSE(PathPatternSet{}.matches("anything"));
}
