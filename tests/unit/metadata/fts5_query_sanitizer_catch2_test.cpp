#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <filesystem>
#include <string>
#include <vector>

#include <yams/metadata/database.h>

namespace yams::metadata {
std::string sanitizeFTS5Query(const std::string& query);
}

TEST_CASE("FTS5 sanitize - simple tokens and reserved operators", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    CHECK(sanitizeFTS5Query("sentence") == "sentence");
    CHECK(sanitizeFTS5Query("hello world") == "hello world");
    CHECK(sanitizeFTS5Query("AND") == "\"AND\"");
    CHECK(sanitizeFTS5Query("and") == "\"and\"");
    CHECK(sanitizeFTS5Query("OR") == "\"OR\"");
    CHECK(sanitizeFTS5Query("or") == "\"or\"");
    CHECK(sanitizeFTS5Query("NOT") == "\"NOT\"");
    CHECK(sanitizeFTS5Query("not") == "\"not\"");
    CHECK(sanitizeFTS5Query("foo*") == "foo*");
}

TEST_CASE("FTS5 sanitize - punctuation and hyphens", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    CHECK(sanitizeFTS5Query("hello-world") == "\"hello-world\"");
    CHECK(sanitizeFTS5Query("hello-world*") == "\"hello-world\"*");
    CHECK(sanitizeFTS5Query("(hello)") == "hello");
    CHECK(sanitizeFTS5Query("hello, world.") == "hello world");
}

TEST_CASE("FTS5 sanitize - preserves UTF-8 terms", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    const std::string cafe = "caf\xC3\xA9";
    const std::string resume = "r\xC3\xA9sum\xC3\xA9";

    CHECK(sanitizeFTS5Query(cafe + ".") == cafe);
    CHECK(sanitizeFTS5Query(cafe + " " + resume + ".") == (cafe + " " + resume));
}

TEST_CASE("FTS5 sanitize - advanced operators passthrough", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    CHECK(sanitizeFTS5Query("title:hello") == "title:hello");
    // FTS5 has no infix NEAR/n (FTS3/4 syntax; FTS5 reports a syntax error), so the token is
    // searched literally. The FTS5 form is NEAR(a b, n).
    CHECK(sanitizeFTS5Query("hello NEAR/2 world") == "hello \"NEAR/2\" world");
    CHECK(sanitizeFTS5Query("NEAR(hello world, 2)") == "NEAR(hello world, 2)");
    CHECK(sanitizeFTS5Query("\"exact phrase\"") == "\"exact phrase\"");
    CHECK(sanitizeFTS5Query("(foo OR bar) NOT baz") == "(foo OR bar) NOT baz");
}

// Test cases derived from BEIR scifact benchmark queries that caused SQL logic errors
TEST_CASE("FTS5 sanitize - benchmark scientific queries", "[unit][metadata][fts5][benchmark]") {
    using yams::metadata::sanitizeFTS5Query;

    SECTION("Parenthetical abbreviations like (DCs)") {
        // Query: "Crosstalk between dendritic cells (DCs) and innate lymphoid cells (ILCs)"
        auto result = sanitizeFTS5Query("dendritic cells (DCs)");
        INFO("Sanitized: " << result);
        // Should not contain unbalanced parens or produce empty tokens
        CHECK(!result.empty());
        CHECK(result.find("()") == std::string::npos); // No empty parens
    }

    SECTION("Single quotes around phrases") {
        // Query: "'Commelina yellow mottle virus' (ComYMV)"
        auto result = sanitizeFTS5Query("'Commelina yellow mottle virus' (ComYMV)");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
        // Should strip single quotes as punctuation
        CHECK(result.find('\'') == std::string::npos);
    }

    SECTION("Complex scientific query with parens and quotes") {
        auto result = sanitizeFTS5Query(
            "Crosstalk between dendritic cells (DCs) and innate lymphoid cells (ILCs)");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Embedded hyphens in scientific terms") {
        // Terms like "sugar-sweetened" should be preserved
        auto result = sanitizeFTS5Query("sugar-sweetened beverages");
        INFO("Sanitized: " << result);
        CHECK(result.find("sugar") != std::string::npos);
    }

    SECTION("Numbers and units") {
        auto result = sanitizeFTS5Query("p53 gene expression BRCA1");
        INFO("Sanitized: " << result);
        CHECK(result.find("p53") != std::string::npos);
        CHECK(result.find("BRCA1") != std::string::npos);
    }

    SECTION("Query with trailing punctuation") {
        auto result = sanitizeFTS5Query("What causes cancer?");
        INFO("Sanitized: " << result);
        // Question mark should be stripped
        CHECK(result.find('?') == std::string::npos);
    }

    SECTION("Query ending with period") {
        auto result = sanitizeFTS5Query("India. is a country.");
        INFO("Sanitized: " << result);
        CHECK(result.find("India") != std::string::npos);
    }

    SECTION("Possessive apostrophe") {
        auto result = sanitizeFTS5Query("Parkinson's disease treatment");
        INFO("Sanitized: " << result);
        // Parkinson's should become Parkinson (stripped apostrophe s)
        // or be quoted to preserve
        CHECK(!result.empty());
    }

    SECTION("Multiple parenthetical groups") {
        auto result = sanitizeFTS5Query("(HSC) differentiation (CD34+) cells");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
        CHECK(result.find("HSC") != std::string::npos);
    }
}

// Test that sanitized queries can actually execute in FTS5 (no SQL errors)
TEST_CASE("FTS5 sanitize - output is valid FTS5 syntax", "[unit][metadata][fts5][benchmark]") {
    using yams::metadata::sanitizeFTS5Query;

    // These are actual queries from BEIR scifact that caused failures
    std::vector<std::string> problematicQueries = {
        "Crosstalk between dendritic cells (DCs) and innate lymphoid cells (ILCs)",
        "'Commelina yellow mottle virus' (ComYMV)",
        "p53 tumor suppressor gene",
        "BRCA1 mutations breast cancer risk",
        "Polymeal nutrition reduces cardiovascular mortality",
        "Gene expression analysis revealed differential markers",
        "The p53 pathway dysregulation leads to tumor progression",
        "(CD34+) hematopoietic stem cells",
        "IL-6 and TNF-alpha cytokines",
        "mRNA vaccine efficacy COVID-19",
    };

    for (const auto& query : problematicQueries) {
        auto result = sanitizeFTS5Query(query);
        INFO("Original: " << query);
        INFO("Sanitized: " << result);

        // Basic validity checks
        CHECK(!result.empty());

        // Count quotes - must be balanced
        int quoteCount = 0;
        for (char c : result) {
            if (c == '"')
                quoteCount++;
        }
        CHECK((quoteCount % 2) == 0); // Even number of quotes

        // No unmatched parentheses in simple output
        // (advanced operators preserve parens, but simple sanitization strips them)
    }
}

// Actually execute sanitized queries against FTS5 to catch SQL errors
TEST_CASE("FTS5 sanitize - execute against real FTS5", "[unit][metadata][fts5][benchmark]") {
    using yams::metadata::sanitizeFTS5Query;
    using namespace yams::metadata;

    // Create temp database
    auto tempDir = std::filesystem::temp_directory_path() / "yams_fts5_sanitize_test";
    std::filesystem::create_directories(tempDir);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto dbPath = tempDir / ("fts5_test_" + std::to_string(ts) + ".db");

    Database db;
    auto openResult = db.open(dbPath.string(), ConnectionMode::Create);
    REQUIRE(openResult.has_value());

    auto hasFts5 = db.hasFTS5();
    if (!hasFts5.has_value() || !hasFts5.value()) {
        std::filesystem::remove_all(tempDir);
        SKIP("FTS5 not available");
    }

    // Create FTS5 table
    auto createResult = db.execute("CREATE VIRTUAL TABLE test_fts USING fts5("
                                   "content, tokenize='porter unicode61')");
    REQUIRE(createResult.has_value());

    // Insert some test content
    auto ins = db.prepare("INSERT INTO test_fts(rowid, content) VALUES (?, ?)");
    REQUIRE(ins.has_value());
    ins.value().bind(1, 1);
    ins.value().bind(2, "BRCA1 mutations increase breast cancer risk. "
                        "The p53 tumor suppressor gene regulates cell cycle. "
                        "Dendritic cells DCs interact with innate lymphoid cells ILCs.");
    REQUIRE(ins.value().execute().has_value());

    // Test queries from benchmark
    std::vector<std::string> testQueries = {
        "Crosstalk between dendritic cells (DCs) and innate lymphoid cells (ILCs)",
        "'Commelina yellow mottle virus' (ComYMV)",
        "p53 tumor suppressor gene",
        "BRCA1 mutations breast cancer risk",
        "(CD34+) hematopoietic stem cells",
        "IL-6 and TNF-alpha cytokines",
        "Parkinson's disease treatment",
        // Hostile inputs from MCP clients / CLI: unbalanced quotes and parens and dangling
        // operators must still produce a valid MATCH expression.
        "foo \"bar",
        "\"",
        "\"unterminated phrase",
        "(foo OR bar",
        "foo OR bar)",
        "foo AND",
        "NOT foo",
        "foo OR OR bar",
        "cells NEAR(",
        "\"a\" \"b",
        "col:value",
        "ratio:2",
        "IL-6 OR TNF-alpha",
        "^foo",
        // Found by fuzz_fts5_query: FTS5 has no implicit AND next to a parenthesized group.
        "(foo OR bar) N owoaz",
        "bar (foo)",
        "NEAR(a b) c",
        "NEAR/\xa4(\x01zN<E<dn;tndi;tic)6*",
    };

    for (const auto& query : testQueries) {
        auto sanitized = sanitizeFTS5Query(query);
        INFO("Original: " << query);
        INFO("Sanitized: " << sanitized);

        // Prepare and execute - should NOT cause SQL error
        auto stmt = db.prepare("SELECT rowid FROM test_fts WHERE test_fts MATCH ?");
        REQUIRE(stmt.has_value());

        auto bindResult = stmt.value().bind(1, sanitized);
        REQUIRE(bindResult.has_value());

        // Execute - this is where SQL errors would occur
        auto stepResult = stmt.value().step();
        REQUIRE(stepResult.has_value()); // Should not be an error
        // We don't require results, just that it doesn't error
    }

    // Cleanup
    std::error_code ec;
    std::filesystem::remove_all(tempDir, ec);
}

// Regression tests for LLM output leaking XML-style tags into search queries.
// Root cause: Pi extensions' buildRetrievalQuery can leak <think>, <system-reminder>,
// and other wrapper tags into YAMS search queries. The FTS5 sanitizer must handle these
// gracefully — producing valid FTS5 MATCH expressions that don't cause SQL logic errors.
TEST_CASE("FTS5 sanitize - XML-style tags from LLM output", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    SECTION("Query starting with <think> tag") {
        // Actual failure case from daemon logs
        auto result = sanitizeFTS5Query("<think>Let me start by reviewing the existing expe");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
        // Must not produce raw angle brackets that could break FTS5
        // Angle brackets should be stripped as punctuation or the term should be quoted
    }

    SECTION("Query with matched <think>...</think> pair") {
        auto result = sanitizeFTS5Query("<think>internal thought</think>visible search text");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Query with </think> closing tag only") {
        auto result = sanitizeFTS5Query("search terms here</think>");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
        CHECK(result.find("search") != std::string::npos);
    }

    SECTION("Query with <system-reminder> tag") {
        auto result =
            sanitizeFTS5Query("fix the bug <system-reminder>check types</system-reminder>");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
        CHECK(result.find("fix") != std::string::npos);
    }

    SECTION("Query with orphaned <system-reminder> tag") {
        auto result = sanitizeFTS5Query("<system-reminder>Always validate inputs carefully");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Query with <antThinking> tag") {
        auto result = sanitizeFTS5Query("<antThinking>reasoning process</antThinking>actual query");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Query that is ONLY a tag") {
        auto result = sanitizeFTS5Query("<think>");
        INFO("Sanitized: " << result);
        // Should produce a valid (possibly empty) FTS5 expression
        CHECK(!result.empty()); // buildSimpleFts5Query returns '""' for empty
    }

    SECTION("Query with multiple angle bracket patterns") {
        auto result = sanitizeFTS5Query(
            "<think>Let me</think> <system-reminder>check</system-reminder> actual query terms");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Query with nested/malformed tags") {
        auto result = sanitizeFTS5Query("<<think>>double brackets<<think>>");
        INFO("Sanitized: " << result);
        CHECK(!result.empty());
    }

    SECTION("Balanced quotes must be even in sanitized output") {
        std::vector<std::string> tagQueries = {
            "<think>Let me start by reviewing the existing expe",
            "<think>internal thought</think>visible text",
            "</think>orphaned close",
            "<system-reminder>Always validate",
            "<antThinking>reasoning</antThinking>query",
            "<think>",
            "hello <world> test",
            "<<nested>>",
        };

        for (const auto& query : tagQueries) {
            auto result = sanitizeFTS5Query(query);
            INFO("Original: " << query);
            INFO("Sanitized: " << result);

            int quoteCount = 0;
            for (char c : result) {
                if (c == '"')
                    quoteCount++;
            }
            CHECK((quoteCount % 2) == 0);
        }
    }
}

// Execute XML-tag queries against real FTS5 to catch SQL errors at runtime
TEST_CASE("FTS5 sanitize - XML tag queries execute against real FTS5",
          "[unit][metadata][fts5][benchmark]") {
    using yams::metadata::sanitizeFTS5Query;
    using namespace yams::metadata;

    // Create temp database
    auto tempDir = std::filesystem::temp_directory_path() / "yams_fts5_xml_tag_test";
    std::filesystem::create_directories(tempDir);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto dbPath = tempDir / ("fts5_xml_test_" + std::to_string(ts) + ".db");

    Database db;
    auto openResult = db.open(dbPath.string(), ConnectionMode::Create);
    REQUIRE(openResult.has_value());

    auto hasFts5 = db.hasFTS5();
    if (!hasFts5.has_value() || !hasFts5.value()) {
        std::filesystem::remove_all(tempDir);
        SKIP("FTS5 not available");
    }

    // Create FTS5 table
    auto createResult = db.execute("CREATE VIRTUAL TABLE test_fts USING fts5("
                                   "content, tokenize='porter unicode61')");
    REQUIRE(createResult.has_value());

    // Insert test content that could match
    auto ins = db.prepare("INSERT INTO test_fts(rowid, content) VALUES (?, ?)");
    REQUIRE(ins.has_value());
    ins.value().bind(1, 1);
    ins.value().bind(2, "Let me start by reviewing the existing extension architecture. "
                        "The system uses event-based hooks for lifecycle management. "
                        "Always validate inputs carefully and check edge cases.");
    REQUIRE(ins.value().execute().has_value());

    // These are actual queries that could come from LLM output leaking into search
    std::vector<std::string> xmlTagQueries = {
        "<think>Let me start by reviewing the existing expe",
        "<think>internal thought</think>visible search text",
        "</think>search terms here",
        "<system-reminder>Always validate inputs carefully",
        "fix the bug <system-reminder>check types</system-reminder>",
        "<antThinking>reasoning process</antThinking>actual query",
        "<think>",
        "hello <world> test",
        "<<nested>> brackets",
        "<think>Let me</think> <system-reminder>check</system-reminder> actual query",
    };

    for (const auto& query : xmlTagQueries) {
        auto sanitized = sanitizeFTS5Query(query);
        INFO("Original: " << query);
        INFO("Sanitized: " << sanitized);

        // Prepare and execute - should NOT cause SQL error
        auto stmt = db.prepare("SELECT rowid FROM test_fts WHERE test_fts MATCH ?");
        REQUIRE(stmt.has_value());

        auto bindResult = stmt.value().bind(1, sanitized);
        REQUIRE(bindResult.has_value());

        // Execute - this is where SQL errors would occur
        auto stepResult = stmt.value().step();
        REQUIRE(stepResult.has_value()); // Should not be an error
    }

    // Cleanup
    std::error_code ec;
    std::filesystem::remove_all(tempDir, ec);
}

#if defined(YAMS_TESTING)
namespace yams::metadata::test {
std::string buildNaturalLanguageFts5QueryForTest(std::string_view query, bool useOr,
                                                 bool autoPrefix, bool autoPhrase);
bool isLikelyNaturalLanguageQueryForTest(std::string_view query);
} // namespace yams::metadata::test

TEST_CASE("FTS5 NL builder - stopwords and phrase", "[unit][metadata][fts5]") {
    using yams::metadata::test::buildNaturalLanguageFts5QueryForTest;
    CHECK(buildNaturalLanguageFts5QueryForTest("the quick brown fox", false, true, true) ==
          "\"quick brown fox\"");
}

TEST_CASE("FTS5 NL builder - prefix gating", "[unit][metadata][fts5]") {
    using yams::metadata::test::buildNaturalLanguageFts5QueryForTest;
    CHECK(buildNaturalLanguageFts5QueryForTest("fast car engine", false, true, false) ==
          "fast* car engine*");
}

TEST_CASE("FTS5 smart mode detection", "[unit][metadata][fts5]") {
    using yams::metadata::test::isLikelyNaturalLanguageQueryForTest;
    CHECK(isLikelyNaturalLanguageQueryForTest("how to install sqlite fts5"));
    CHECK(isLikelyNaturalLanguageQueryForTest("quick brown fox jumps"));
    CHECK(isLikelyNaturalLanguageQueryForTest("caf\xC3\xA9 recipes guide"));
    CHECK_FALSE(isLikelyNaturalLanguageQueryForTest("title:report"));
    CHECK_FALSE(isLikelyNaturalLanguageQueryForTest("path/to/file"));
    CHECK_FALSE(isLikelyNaturalLanguageQueryForTest("foo_bar baz"));
    CHECK_FALSE(isLikelyNaturalLanguageQueryForTest("foo::bar baz"));
    CHECK_FALSE(isLikelyNaturalLanguageQueryForTest("status=200 logs"));
}
#endif

// std::regex backtracking recursed once per character on long tag-bearing input and could
// overflow the stack on queries from MCP clients.
TEST_CASE("FTS5 sanitize - long tag-bearing input does not exhaust the stack",
          "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    const std::string body(200000, 'x');
    const auto unmatched = sanitizeFTS5Query("<a>" + body + "</b>");
    CHECK(unmatched.find(body) != std::string::npos);
    const auto matched = sanitizeFTS5Query("keep <think>" + body + "</think> this");
    CHECK(matched == "keep this");
}

// Matched-pair tag stripping was a backtracking std::regex: every unmatched "<a>" opener rescanned
// the rest of the query, so ~64 KB of "<a>x" from an MCP client took tens of seconds.
TEST_CASE("FTS5 sanitize - unmatched tag openers stay linear", "[unit][metadata][fts5]") {
    using yams::metadata::sanitizeFTS5Query;

    std::string query;
    for (int i = 0; i < 16000; ++i) {
        query += "<a>x";
    }
    const auto start = std::chrono::steady_clock::now();
    const auto sanitized = sanitizeFTS5Query(query);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    CHECK_FALSE(sanitized.empty());
    CHECK(elapsed < std::chrono::seconds(2));

    // Semantics are unchanged: matched pairs drop with their content, orphans drop markup only.
    CHECK(sanitizeFTS5Query("keep <think>drop me</think> this <b>tail") == "keep this tail");
    CHECK(sanitizeFTS5Query("<a>one</a><a>two</b> three") == "two three");
}

TEST_CASE("FTS5 sanitize - fuzz reproducers for NEAR with initial-token and column operators",
          "[unit][metadata][fts5][fuzz-repro]") {
    using namespace yams::metadata;

    Database db;
    REQUIRE(db.open(":memory:", ConnectionMode::Memory).has_value());
    REQUIRE(db.execute("CREATE VIRTUAL TABLE documents_fts USING fts5(content, title, "
                       "content_type, tokenize='unicode61 tokenchars ''_-''');"
                       "INSERT INTO documents_fts VALUES('hello world IL-6 cells', "
                       "'report', 'text/plain');")
                .has_value());

    const auto executesAsMatch = [&](const std::string& query) -> bool {
        auto stmt = db.prepare("SELECT rowid FROM documents_fts WHERE documents_fts MATCH ?");
        if (!stmt) {
            return false;
        }
        if (!stmt.value().bind(1, query)) {
            return false;
        }
        return stmt.value().step().has_value();
    };

    const std::vector<std::string> repros = {
        // crash-27c86967b90bb167d4d453737d9e1ce9ffe8d7ce
        std::string("NEAR(h-l4333333\x03\x94\xde ^O)\"^OT\""),
        // crash-e5ca8c237104e84a69a0e3283de97071f8978567
        std::string("NEAR(h\xff\xff\xff@\xff ^qq el) ^qqqqqqqqqqqquAND"),
        // Column filter and initial-token inside NEAR are invalid FTS5 syntax.
        std::string("NEAR(title:hello world)"),
        std::string("NEAR(^hello world, 3)"),
        // Quoted ')' inside NEAR and huge distance overflow.
        std::string("NEAR(\"a)b\" c)"),
        std::string("NEAR(hello world, 99999999999999999999999)"),
    };

    for (const auto& input : repros) {
        const std::string sanitized = sanitizeFTS5Query(input);
        INFO("Sanitized: " << sanitized);
        CHECK_FALSE(sanitized.empty());
        CHECK(executesAsMatch(sanitized));

        const std::string again = sanitizeFTS5Query(sanitized);
        INFO("Re-sanitized: " << again);
        CHECK_FALSE(again.empty());
        CHECK(executesAsMatch(again));
    }

    // Valid NEAR with bare phrases and optional distance still passes through.
    CHECK(sanitizeFTS5Query("NEAR(hello world, 5)") == "NEAR(hello world, 5)");
    CHECK(executesAsMatch(sanitizeFTS5Query("NEAR(hello world, 5)")));
}
