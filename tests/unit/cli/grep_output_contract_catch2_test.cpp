// `grep` output must not invent line numbers, hide truncation, or present a
// file from another tree as a path in the current one.
#include "embedded_cli_fixture.h"

#include <filesystem>
#include <fstream>
#include <string>

#include <yams/cli/graph_helpers.h>

using yams::test::EmbeddedCorpus;

TEST_CASE("grep prints real line numbers or none", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_lines_");
    corpus.addText("notes.txt", "first line\nsecond needle line\nthird line\n");

    const auto r = corpus.run({"grep", "needle"});
    INFO(r.out << r.err);
    REQUIRE(r.rc == 0);
    CHECK(r.out.find("second needle line") != std::string::npos);
    CHECK(r.out.find(" 0:") == std::string::npos);
    CHECK(r.out.find("2:") != std::string::npos);
}

TEST_CASE("grep says when the per-file match cap cut output", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_cap_");
    std::string body;
    for (int i = 0; i < 25; ++i)
        body += "needle " + std::to_string(i) + "\n";
    corpus.addText("many.txt", body);

    const auto r = corpus.run({"grep", "needle"});
    INFO(r.out << r.err);
    REQUIRE(r.rc == 0);
    // Default -m is 20 per file; the summary must not read as the full count.
    CHECK((r.out + r.err).find("per file") != std::string::npos);
}

TEST_CASE("grep says when the daemon result window cut output", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_window_");
    std::string body;
    for (int i = 0; i < 15; ++i)
        body += "needle " + std::to_string(i) + "\n";
    corpus.addText("first.txt", body);
    corpus.addText("second.txt", body);

    const auto r = corpus.run({"grep", "needle"});
    INFO(r.out << r.err);
    REQUIRE(r.rc == 0);
    // 30 matching lines, at most 20 returned: the summary must not read as complete.
    CHECK(r.out.find("of 30") != std::string::npos);
}

TEST_CASE("grep --max-results sets the daemon result window; -m stays per file",
          "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_max_results_");
    std::string body;
    for (int i = 0; i < 15; ++i)
        body += "needle " + std::to_string(i) + "\n";
    corpus.addText("first.txt", body);
    corpus.addText("second.txt", body);

    const auto wide = corpus.run({"grep", "needle", "--max-results", "30"});
    INFO(wide.out << wide.err);
    REQUIRE(wide.rc == 0);
    CHECK(wide.out.find("30 matches") != std::string::npos);
    CHECK(wide.out.find("showing the first") == std::string::npos);

    // A larger per-file cap does not widen the cross-file window.
    const auto perFile = corpus.run({"grep", "needle", "-m", "30"});
    INFO(perFile.out << perFile.err);
    REQUIRE(perFile.rc == 0);
    CHECK(perFile.out.find("of 30") != std::string::npos);
}

TEST_CASE("grep -l and -c report what the plain mode found", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_modes_");
    // Two matching lines, one of which holds the pattern twice.
    corpus.addText("two.txt", "needle one needle\nfiller\nneedle two\n");
    corpus.addText("none.txt", "filler only\n");

    const auto plain = corpus.run({"grep", "needle"});
    INFO(plain.out << plain.err);
    REQUIRE(plain.rc == 0);
    REQUIRE(plain.out.find("needle one") != std::string::npos);

    const auto files = corpus.run({"grep", "-l", "needle"});
    INFO(files.out << files.err);
    CHECK(files.out.find("two.txt") != std::string::npos);
    CHECK(files.out.find("none.txt") == std::string::npos);
    CHECK(files.out.find("no results") == std::string::npos);

    const auto count = corpus.run({"grep", "-c", "needle"});
    INFO(count.out << count.err);
    CHECK(count.out.find("2") != std::string::npos);
    CHECK(count.out.find("3") == std::string::npos); // lines, not occurrences
    CHECK(count.out.find("no results") == std::string::npos);
}

TEST_CASE("grep says when it stopped at its time budget", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_budget_");
    // The clock is read every 64 lines, so the scan has to outlast the budget on any
    // machine. A one-line document was scanned in under a millisecond on a fast runner and
    // the budget never triggered. Eight megabytes of lines cannot be.
    std::string body;
    body.reserve(8U << 20U);
    const std::string filler(99, 'x');
    for (int line = 0; line < 80'000; ++line) {
        body += filler;
        body += '\n';
    }
    body += "the needle is on the last line\n";
    corpus.addText("notes.txt", body);
    yams::test::ScopedEnvVar budget{"YAMS_GREP_TIME_BUDGET_MS", std::string("1")};

    const auto r = corpus.run({"grep", "needle"});
    INFO(r.out << r.err);
    // An answer cut short by the clock must not read as "nothing matches".
    CHECK((r.out + r.err).find("time budget") != std::string::npos);
    CHECK((r.out + r.err).find("incomplete") != std::string::npos);

    const auto json = corpus.run({"grep", "needle", "--json"});
    INFO(json.out << json.err);
    CHECK(json.err.find("time budget") != std::string::npos);
}

TEST_CASE("grep does not blame the time budget for a result cap", "[cli][grep][output]") {
    EmbeddedCorpus corpus("yams_grep_cap_not_budget_");
    std::string body;
    for (int i = 0; i < 40; ++i)
        body += "needle " + std::to_string(i) + "\n";
    corpus.addText("many.txt", body);
    // The scan stops at the result cap long before any time budget.
    yams::test::ScopedEnvVar cap{"YAMS_GREP_MAX_RESULTS", std::string("5")};

    const auto r = corpus.run({"grep", "needle"});
    INFO(r.out << r.err);
    REQUIRE(r.rc == 0);
    CHECK((r.out + r.err).find("time budget") == std::string::npos);
}

TEST_CASE("paths outside the working directory display in full", "[cli][grep][output]") {
    const auto cwd = std::filesystem::temp_directory_path() / "yams_display_cwd";
    const auto other =
        (cwd.parent_path() / "yams_display_other" / "src" / "shared.cpp").generic_string();
    const auto presentation = yams::cli::describeFileForCli(other, {}, cwd);
    // "src/shared.cpp" would name a different file under cwd.
    CHECK(presentation.displayPath == other);

    const auto inside = (cwd / "src" / "local.cpp").generic_string();
    CHECK(yams::cli::describeFileForCli(inside, {}, cwd).displayPath == "src/local.cpp");
}

TEST_CASE("grep Phase 1 reachability: -L, context order, (?i:...) and -F literal",
          "[cli][grep][output][reachability]") {
    EmbeddedCorpus corpus("yams_grep_reach_");
    corpus.addText("match.txt", "line_before\nTargetWord_Alpha\nline_after\n");
    corpus.addText("other.txt", "nothing relevant here\n");
    corpus.addText("lit.txt", "contains literal (?i)TargetToken text\n");

    SECTION("-L / --files-without-match lists non-matching files") {
        const auto r = corpus.run({"grep", "-L", "TargetWord_Alpha"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        CHECK(r.out.find("other.txt") != std::string::npos);
        CHECK(r.out.find("match.txt") == std::string::npos);
    }

    SECTION("-C renders contextBefore before the matching line and contextAfter after") {
        const auto r = corpus.run({"grep", "-C", "1", "--minimal", "TargetWord_Alpha"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto posBefore = r.out.find("line_before");
        const auto posMatch = r.out.find("TargetWord_Alpha");
        const auto posAfter = r.out.find("line_after");
        REQUIRE(posBefore != std::string::npos);
        REQUIRE(posMatch != std::string::npos);
        REQUIRE(posAfter != std::string::npos);
        CHECK(posBefore < posMatch);
        CHECK(posMatch < posAfter);
    }

    SECTION("(?i:...) inline flag normalizes cleanly without corrupting the regex") {
        const auto r = corpus.run({"grep", "(?i:targetword_alpha)"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        CHECK(r.out.find("TargetWord_Alpha") != std::string::npos);
    }

    SECTION("-F preserves literal (?i) without mutating pattern") {
        const auto r = corpus.run({"grep", "-F", "(?i)TargetToken"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        CHECK(r.out.find("(?i)TargetToken") != std::string::npos);
    }

    SECTION("--path without pattern does not hijack path as search pattern") {
        const auto r = corpus.run({"grep", "--path", "other.txt"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        CHECK(r.out.find("nothing relevant here") != std::string::npos);
    }

    SECTION("search --tags <command-name> is not rewritten into --query") {
        const auto r = corpus.run({"search", "--tags", "list", "--json", "TargetWord_Alpha"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto j = nlohmann::json::parse(r.out);
        CHECK(j.contains("results"));
    }

    SECTION("Phase 2 cohesiveness: search --json-grouped implies JSON with full metadata") {
        const auto r = corpus.run({"search", "TargetWord_Alpha", "--json-grouped"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto j = nlohmann::json::parse(r.out);
        CHECK(j.contains("groups"));
        CHECK(j.contains("total_results"));
        CHECK(j.contains("execution_time_ms"));
    }

    SECTION("Phase 2 cohesiveness: search --paths-only --json emits valid JSON paths") {
        const auto r = corpus.run({"search", "TargetWord_Alpha", "--paths-only", "--json"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto j = nlohmann::json::parse(r.out);
        REQUIRE(j.contains("paths"));
        CHECK(j.at("paths").is_array());
        CHECK(j.contains("total_results"));
    }

    SECTION("Phase 2 cohesiveness: search validates --type and accepts --tag alias") {
        const auto bad = corpus.run({"search", "TargetWord_Alpha", "--type", "bogus"});
        CHECK(bad.rc == 2);

        const auto ok = corpus.run({"search", "--tag", "alpha", "--json", "TargetWord_Alpha"});
        INFO(ok.out << ok.err);
        REQUIRE(ok.rc == 0);
        CHECK(nlohmann::json::parse(ok.out).contains("results"));
    }

    SECTION("Phase 2 cohesiveness: grep --global, --tag, --lang validation, and JSON telemetry") {
        const auto badLang = corpus.run({"grep", "--lang", "python", "TargetWord_Alpha"});
        CHECK(badLang.rc == 2);

        const auto r =
            corpus.run({"grep", "--global", "--paths-only", "--json", "TargetWord_Alpha"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto j = nlohmann::json::parse(r.out);
        CHECK(j.contains("execution_time_ms"));
        CHECK(j.contains("files_searched"));
        REQUIRE(j.contains("paths"));
        CHECK(j.at("paths").size() == 1);
    }

    SECTION("Phase 2 cohesiveness: list accepts --ext, --tag, --path, and --paths-only --json") {
        const auto r = corpus.run({"list", "--ext", ".txt", "--paths-only", "--json"});
        INFO(r.out << r.err);
        REQUIRE(r.rc == 0);
        const auto j = nlohmann::json::parse(r.out);
        REQUIRE(j.contains("paths"));
        CHECK(j.at("paths").size() >= 2);
        CHECK(j.contains("total"));
    }
}
