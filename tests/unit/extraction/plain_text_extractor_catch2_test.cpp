// SPDX-License-Identifier: GPL-3.0-or-later
// PlainTextExtractor unit tests — covers extract(), extractFromBuffer(), and
// supportedExtensions(). Targets the most common extraction path in YAMS
// (any un-specialized MIME hits this).

#include <catch2/catch_test_macros.hpp>
#include <yams/common/utf8_utils.h>
#include <yams/extraction/plain_text_extractor.h>
#include <yams/extraction/title_util.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <span>
#include <string>
#include <vector>

using namespace yams::extraction;

namespace {

std::filesystem::path makeTempDir() {
    static std::atomic<uint64_t> counter{0};
    auto base =
        std::filesystem::temp_directory_path() /
        ("yams_plain_text_extractor_" + std::to_string(reinterpret_cast<std::uintptr_t>(&counter)) +
         "_" + std::to_string(counter.fetch_add(1)));
    std::filesystem::create_directories(base);
    return base;
}

std::filesystem::path writeTempFile(const std::filesystem::path& dir, const std::string& name,
                                    const std::string& content) {
    auto p = dir / name;
    std::ofstream f(p, std::ios::binary);
    f.write(content.data(), static_cast<std::streamsize>(content.size()));
    return p;
}

std::span<const std::byte> asBytes(const std::string& s) {
    return std::span<const std::byte>(reinterpret_cast<const std::byte*>(s.data()), s.size());
}

} // namespace

TEST_CASE("PlainTextExtractor: extracts plain ASCII file", "[extraction][plain-text]") {
    auto dir = makeTempDir();
    auto file = writeTempFile(dir, "hello.txt", "hello world\nsecond line\n");

    PlainTextExtractor ex;
    auto r = ex.extract(file);
    REQUIRE(r);
    auto result = std::move(r).value();
    CHECK(result.isSuccess());
    CHECK(result.text.find("hello world") != std::string::npos);
    CHECK(result.extractionMethod == "plain_text");

    std::filesystem::remove_all(dir);
}

TEST_CASE("PlainTextExtractor: missing file returns failure without exception",
          "[extraction][plain-text]") {
    PlainTextExtractor ex;
    auto r = ex.extract("/nonexistent/path/definitely_not_here.txt");
    REQUIRE(r); // Result-wrapping succeeds; the error is in the ExtractionResult.
    auto result = std::move(r).value();
    CHECK_FALSE(result.isSuccess());
    CHECK(result.error.find("does not exist") != std::string::npos);
}

TEST_CASE("PlainTextExtractor: oversize file is rejected", "[extraction][plain-text]") {
    auto dir = makeTempDir();
    auto file = writeTempFile(dir, "big.txt", std::string(4096, 'a'));

    PlainTextExtractor ex;
    ExtractionConfig cfg;
    cfg.maxFileSize = 1024;
    auto r = ex.extract(file, cfg);
    REQUIRE(r);
    auto result = std::move(r).value();
    CHECK_FALSE(result.isSuccess());
    CHECK(result.error.find("too large") != std::string::npos);

    std::filesystem::remove_all(dir);
}

TEST_CASE("PlainTextExtractor: empty file succeeds with empty text", "[extraction][plain-text]") {
    auto dir = makeTempDir();
    auto file = writeTempFile(dir, "empty.txt", "");

    PlainTextExtractor ex;
    auto r = ex.extract(file);
    REQUIRE(r);
    auto result = std::move(r).value();
    CHECK(result.isSuccess());
    CHECK(result.text.empty());

    std::filesystem::remove_all(dir);
}

TEST_CASE("PlainTextExtractor: extractFromBuffer accepts UTF-8", "[extraction][plain-text]") {
    PlainTextExtractor ex;
    // "café résumé" in UTF-8
    std::string utf8 = "caf\xC3\xA9 r\xC3\xA9sum\xC3\xA9";
    auto r = ex.extractFromBuffer(asBytes(utf8));
    REQUIRE(r);
    auto result = std::move(r).value();
    CHECK(result.isSuccess());
    CHECK(result.text == utf8);
}

TEST_CASE("PlainTextExtractor: extractFromBuffer rejects data with NUL bytes",
          "[extraction][plain-text]") {
    PlainTextExtractor ex;
    std::string binary(64, 'a');
    binary[10] = '\0';
    binary[20] = '\x01';
    binary[30] = '\x02';
    auto r = ex.extractFromBuffer(asBytes(binary));
    REQUIRE(r);
    auto result = std::move(r).value();
    CHECK_FALSE(result.isSuccess());
}

TEST_CASE("PlainTextExtractor: extractFromBuffer handles empty input", "[extraction][plain-text]") {
    PlainTextExtractor ex;
    std::vector<std::byte> empty;
    auto r = ex.extractFromBuffer(std::span<const std::byte>(empty));
    REQUIRE(r);
    // Either a successful empty extraction or a binary-rejection is acceptable here;
    // the contract is that it must not throw and must not return uninitialized text.
    auto result = std::move(r).value();
    if (result.isSuccess()) {
        CHECK(result.text.empty());
    }
}

TEST_CASE("PlainTextExtractor: supportedExtensions covers common source/doc formats",
          "[extraction][plain-text]") {
    PlainTextExtractor ex;
    auto exts = ex.supportedExtensions();
    auto has = [&](std::string_view s) {
        return std::find(exts.begin(), exts.end(), s) != exts.end();
    };
    CHECK(has(".txt"));
    CHECK(has(".md"));
    CHECK(has(".json"));
    CHECK(has(".cpp"));
    CHECK(has(".py"));
    CHECK(has(".yaml"));
    CHECK_FALSE(has(".pdf"));
    CHECK_FALSE(has(".docx"));
}

TEST_CASE("PlainTextExtractor: name() is stable", "[extraction][plain-text]") {
    PlainTextExtractor ex;
    CHECK(ex.name() == "Plain Text Extractor");
}

TEST_CASE("title_util: extracts and normalizes HTML, Markdown, code, and plain titles",
          "[extraction][title-util]") {
    using namespace yams::extraction::util;

    CHECK(normalizeTitleCandidate("   hello   \t\n  world   ") == "hello world");
    CHECK(normalizeTitleCandidate("   ").empty());
    CHECK(normalizeTitleCandidate(std::string(200, 'a')).size() == 120u);

    CHECK(extractHtmlTitle("<html><head><TITLE>  My  Page </title></head></html>") == "My Page");
    CHECK(extractHtmlTitle("<html><body>no title here</body></html>").empty());

    CHECK(extractMarkdownHeading("\n  ##  Release   Notes \nbody") == "Release Notes");
    CHECK(extractMarkdownHeading("plain line\nno heading").empty());

    CHECK(extractCodeSignature("// comment\n  class SearchEngine {\n};") == "class SearchEngine {");
    CHECK(extractCodeSignature("# header\ndef parse_query(x):\n    pass") == "def parse_query(x):");
    CHECK(extractCodeSignature("/* block */\n* fn run() {}\n*/") == "fn run() {}");
    CHECK(extractCodeSignature("-- sql\nSELECT 1;").empty());

    CHECK(extractFirstMeaningfulLine("\n  //   First meaningful line \nsecond") ==
          "First meaningful line");
    CHECK(extractFirstMeaningfulLine("   \n  \t \n").empty());
}

TEST_CASE("title_util: detectDocumentSections handles empty, plain, and sectioned text",
          "[extraction][title-util]") {
    using namespace yams::extraction::util;

    const auto empty = detectDocumentSections("");
    CHECK(empty.title.empty());
    CHECK(empty.body.empty());
    CHECK(empty.sections.empty());

    const auto plain = detectDocumentSections("Single Document Title\nBody paragraph text here.");
    CHECK(plain.title == "Single Document Title");
    CHECK_FALSE(plain.body.empty());

    const std::string sectionedText =
        "Neural Information Retrieval Study\n"
        "   \n"
        "ABSTRACT\n"
        "This study evaluates hybrid lexical and dense retrieval across biomedical corpora.\n"
        "   \n"
        "1. Methods\n"
        "We compare BM25, vector search, and cross-encoder reranking over standard benchmarks.\n";
    const auto sectioned = detectDocumentSections(sectionedText);
    CHECK(sectioned.title == "Neural Information Retrieval Study");
    CHECK(sectioned.sections.size() >= 2u);
    CHECK_FALSE(sectioned.abstract.empty());
    CHECK_FALSE(sectioned.body.empty());
}

TEST_CASE("PlainTextExtractor: extractFromBuffer enforces maxFileSize and strict UTF-8",
          "[extraction][plain-text]") {
    PlainTextExtractor ex;

    SECTION("Oversize buffer is rejected") {
        ExtractionConfig cfg;
        cfg.maxFileSize = 64;
        std::string payload(128, 'a');
        auto r = ex.extractFromBuffer(asBytes(payload), cfg);
        REQUIRE(r);
        CHECK_FALSE(r.value().isSuccess());
        CHECK(r.value().error.find("too large") != std::string::npos);
    }

    SECTION("Overlong and surrogate UTF-8 sequences are rejected") {
        // Overlong encoding of '/': 0xC0 0xAF
        std::string overlong = "hello \xC0\xAF world";
        auto r1 = ex.extractFromBuffer(asBytes(overlong));
        REQUIRE(r1);
        CHECK_FALSE(r1.value().isSuccess());

        // UTF-16 surrogate U+D800 encoded in UTF-8: 0xED 0xA0 0x80
        std::string surrogate = "hello \xED\xA0\x80 world";
        auto r2 = ex.extractFromBuffer(asBytes(surrogate));
        REQUIRE(r2);
        CHECK_FALSE(r2.value().isSuccess());
    }

    SECTION("extract() handles non-ASCII Latin-1 file via convertToUtf8") {
        auto dir = makeTempDir();
        // "café" in ISO-8859-1 (0xE9)
        auto file = writeTempFile(dir, "latin1.TXT", "caf\xE9");
        auto r = ex.extract(file);
        REQUIRE(r);
        CHECK(r.value().isSuccess());
        CHECK(yams::common::isValidUtf8(r.value().text));
        CHECK(r.value().text == "caf\xC3\xA9");
        std::filesystem::remove_all(dir);
    }
}

TEST_CASE("title_util: preserves multi-byte UTF-8 boundaries and clamps long lines",
          "[extraction][title-util]") {
    using namespace yams::extraction::util;

    // 119 ASCII bytes + 3-byte UTF-8 character ("€" = 0xE2 0x82 0xAC) + more text.
    // Truncating at 120 bytes naively would split "€".
    std::string title = std::string(119, 'a') + "\xE2\x82\xAC" + " trailing";
    std::string normalized = normalizeTitleCandidate(title);
    CHECK(normalized.size() == 119u);
    CHECK(yams::common::isValidUtf8(normalized));

    // Repeated 4-byte emoji (🚀 = 0xF0 0x9F 0x9A 0x80): 35 * 4 = 140 bytes -> must truncate to 120
    std::string emojis;
    for (int i = 0; i < 35; ++i) {
        emojis += "\xF0\x9F\x9A\x80";
    }
    std::string normalizedEmoji = normalizeTitleCandidate(emojis);
    CHECK(normalizedEmoji.size() == 120u);
    CHECK(yams::common::isValidUtf8(normalizedEmoji));

    // Single very long line without newlines must respect scan window
    std::string hugeLine(64 * 1024, 'x');
    auto sections = detectDocumentSections(hugeLine);
    CHECK(sections.title.size() <= 120u);
}
