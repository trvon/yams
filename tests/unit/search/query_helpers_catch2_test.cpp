// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <yams/search/query_text_utils.h>
#include <yams/search/search_tracing.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <unordered_map>

using Catch::Approx;

namespace yams::search {

TEST_CASE("query_text_utils normalizes graph and entity surfaces",
          "[search][helpers][query_text][catch2]") {
    CHECK(normalizeGraphSurface("CD3 / plasma-membrane") == "cd3 plasma membrane");
    CHECK(normalizeEntityTextForKey("  Tumor   Necrosis Factor  ") == "tumor necrosis factor");
    CHECK(trimAndCollapseWhitespace("  a\n\tb   c ") == "a b c");
}

TEST_CASE("query_text_utils generates shared surface variants",
          "[search][helpers][query_text][catch2]") {
    auto biomedical =
        generateSurfaceVariants("\xCE\xB1-tocopheryl acetate", SurfaceVariantKind::Biomedical, 12);
    REQUIRE_FALSE(biomedical.empty());
    CHECK(std::find(biomedical.begin(), biomedical.end(), "alpha tocopheryl acetate") !=
          biomedical.end());
    CHECK(std::find(biomedical.begin(), biomedical.end(), "tocopheryl") != biomedical.end());

    auto code = generateSurfaceVariants("MyClass::processTask", SurfaceVariantKind::CodeSymbol, 12);
    REQUIRE_FALSE(code.empty());
    CHECK(std::find(code.begin(), code.end(), "myclass processtask") != code.end());
    CHECK(std::find(code.begin(), code.end(), "process task") != code.end());
}

TEST_CASE("query_text_utils tokenizes lowercase and preserves query token offsets",
          "[search][helpers][query_text][catch2]") {
    auto lowered = tokenizeLower("Foo\\Bar Baz-7");
    REQUIRE(lowered.size() == 4);
    CHECK(lowered[0] == "foo");
    CHECK(lowered[1] == "bar");
    CHECK(lowered[2] == "baz");
    CHECK(lowered[3] == "7");

    auto tokens = tokenizeQueryTokens("TNF-alpha inhibits IL6");
    REQUIRE(tokens.size() == 4);
    CHECK(tokens[0].original == "TNF");
    CHECK(tokens[0].normalized == "tnf");
    CHECK(tokens[3].original == "IL6");
    CHECK(tokens[3].index == 3);
}

TEST_CASE("search_tracing captures stage and fusion contribution summaries",
          "[search][helpers][trace][catch2]") {
    SearchEngineConfig cfg;
    cfg.textWeight = 0.7f;
    cfg.vectorWeight = 0.3f;

    SearchTraceCollector collector(cfg);
    collector.markStageConfigured("text", true);
    collector.markStageAttempted("text");

    std::vector<ComponentResult> textResults = {
        {.documentHash = "doc-a",
         .filePath = "corpus/doc-a.txt",
         .score = 0.9f,
         .source = ComponentResult::Source::Text,
         .rank = 0},
        {.documentHash = "doc-b",
         .filePath = "corpus/doc-b.txt",
         .score = 0.5f,
         .source = ComponentResult::Source::Text,
         .rank = 1},
    };
    collector.markStageResult("text", textResults, 1200, true);
    collector.markStageConfigured("kg", true);
    collector.markStageSkipped("kg", "budget_guard");

    auto stageJson = collector.buildStageSummaryJson();
    CHECK(stageJson["text"]["attempted"].get<bool>());
    CHECK(stageJson["text"]["contributed"].get<bool>());
    CHECK(stageJson["text"]["unique_doc_count"].get<int>() == 2);
    CHECK(stageJson["kg"]["skipped"].get<bool>());
    CHECK(stageJson["kg"]["skip_reason"].get<std::string>() == "budget_guard");

    SearchResult fused;
    fused.document.filePath = "corpus/doc-a.txt";
    fused.document.sha256Hash = "doc-a";
    fused.keywordScore = 0.42;
    fused.vectorScore = 0.11;

    auto fusionJson =
        collector.buildFusionSourceSummaryJson({{.documentHash = "doc-a",
                                                 .filePath = "corpus/doc-a.txt",
                                                 .score = 0.9f,
                                                 .source = ComponentResult::Source::Text,
                                                 .rank = 0},
                                                {.documentHash = "doc-a",
                                                 .filePath = "corpus/doc-a.txt",
                                                 .score = 0.6f,
                                                 .source = ComponentResult::Source::Vector,
                                                 .rank = 0}},
                                               {fused}, 5);
    CHECK(fusionJson["text"]["enabled"].get<bool>());
    CHECK(fusionJson["text"]["contributed_to_final"].get<bool>());
    CHECK(fusionJson["text"]["final_top_doc_count"].get<int>() == 1);
    CHECK(fusionJson["vector"]["final_score_mass"].get<double>() == Approx(0.11));
}

} // namespace yams::search
