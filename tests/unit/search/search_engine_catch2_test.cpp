// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <yams/search/corpus_auto_tuner.h>
#include <yams/search/query_router.h>
#include <yams/search/search_engine.h>

#include <chrono>
#include <limits>
#include <string>
#include <unordered_set>
#include <vector>

using yams::search::applyStage3Rerank;
using yams::search::CorpusAutoTuner;
using yams::search::CorpusKind;
using yams::search::CorpusSearchProfile;
using yams::search::fuseSearchCandidates;
using yams::search::normalizeLegScores;
using yams::search::QueryIntent;
using yams::search::SearchEngineConfig;
using yams::search::SearchLegCandidate;
using yams::search::SearchParams;
using yams::storage::CorpusStats;

namespace {

SearchLegCandidate makeCandidate(std::int64_t id, const std::string& hash, const std::string& path,
                                 double rawScore, const std::string& ext = ".md",
                                 const std::string& mime = "text/markdown",
                                 std::int64_t modifiedSec = 1000) {
    SearchLegCandidate c;
    c.documentId = id;
    c.documentHash = hash;
    c.document.id = id;
    c.document.sha256Hash = hash;
    c.document.filePath = path;
    c.document.fileExtension = ext;
    c.document.mimeType = mime;
    c.document.modifiedTime = std::chrono::sys_seconds{std::chrono::seconds{modifiedSec}};
    c.snippet = "snippet:" + hash;
    c.rawScore = rawScore;
    return c;
}

} // namespace

TEST_CASE("CorpusAutoTuner classifies corpus regimes and scales partial embedding coverage",
          "[search][search_v2][auto_tuner]") {
    SECTION("code corpus favors lexical precision and FTS5 exact matching") {
        CorpusStats s;
        s.docCount = 2000;
        s.codeRatio = 0.85;
        s.proseRatio = 0.15;
        s.embeddingCoverage = 1.0;
        auto p = CorpusAutoTuner::deriveProfile(s);
        CHECK(p.kind == CorpusKind::Code);
        CHECK(p.codeLexicalWeight >= 0.90f);
        CHECK(p.simeonLexicalBlend < 0.50f);
    }

    SECTION("scientific corpus (unstructured prose) enables Stage 3 rerank and balanced lexical") {
        CorpusStats s;
        s.docCount = 5000;
        s.proseRatio = 0.95;
        s.pathRelativeDepthAvg = 0.0;
        s.tagCoverage = 0.0;
        s.embeddingCoverage = 1.0;
        auto p = CorpusAutoTuner::deriveProfile(s);
        CHECK(p.kind == CorpusKind::Scientific);
        CHECK(p.proseLexicalWeight == Catch::Approx(0.90f));
        CHECK(p.simeonLexicalBlend == Catch::Approx(0.50f));
        CHECK(p.rerankTopK > 0);
        CHECK(p.rerankBlend > 0.0f);
    }

    SECTION("structured prose corpus gives higher semantic latitude than scientific") {
        CorpusStats s;
        s.docCount = 1500;
        s.proseRatio = 0.90;
        s.pathRelativeDepthAvg = 2.5;
        s.tagCoverage = 0.30;
        s.embeddingCoverage = 1.0;
        auto p = CorpusAutoTuner::deriveProfile(s);
        CHECK(p.kind == CorpusKind::Prose);
        CHECK(p.proseLexicalWeight < 0.85f);
    }

    SECTION("media corpus disables text rerank and favors semantic weight") {
        CorpusStats s;
        s.docCount = 400;
        s.binaryRatio = 0.70;
        s.embeddingCoverage = 0.90;
        auto p = CorpusAutoTuner::deriveProfile(s);
        CHECK(p.kind == CorpusKind::Media);
        CHECK(p.rerankTopK == 0);
        CHECK(p.proseLexicalWeight < 0.70f);
    }

    SECTION("zero embedding coverage drives lexical weights to 1.0") {
        CorpusStats s;
        s.docCount = 1000;
        s.proseRatio = 0.90;
        s.pathRelativeDepthAvg = 2.0;
        s.tagCoverage = 0.20;
        s.embeddingCoverage = 0.0;
        auto p = CorpusAutoTuner::deriveProfile(s);
        CHECK(p.proseLexicalWeight == Catch::Approx(1.0f));
        CHECK(p.codeLexicalWeight == Catch::Approx(1.0f));
    }
}

TEST_CASE("CorpusAutoTuner QPP confidence and dynamic alpha avoid the Fusion Tax",
          "[search][search_v2][auto_tuner]") {
    const std::vector<double> sharpPeak = {25.0, 4.0, 3.5, 3.0, 2.5, 2.0};
    const std::vector<double> flatNoise = {5.1, 5.0, 4.95, 4.9, 4.85, 4.8};

    const double sharpConf = CorpusAutoTuner::computeQppConfidence(sharpPeak);
    const double flatConf = CorpusAutoTuner::computeQppConfidence(flatNoise);
    CHECK(sharpConf > flatConf + 0.40);

    // Sharp lexical peak vs flat semantic -> alpha shifts UP (protects exact match).
    const double alphaUp = CorpusAutoTuner::adaptAlpha(0.80, sharpConf, flatConf, 0.20, 0.12);
    CHECK(alphaUp > 0.80);
    CHECK(alphaUp <= 0.92);

    // Flat lexical vs sharp semantic -> alpha shifts DOWN (lets dense rescue paraphrase).
    const double alphaDown = CorpusAutoTuner::adaptAlpha(0.80, flatConf, sharpConf, 0.20, 0.12);
    CHECK(alphaDown < 0.80);
    CHECK(alphaDown >= 0.68);
}

TEST_CASE("SearchEngine normalizeLegScores handles edge cases", "[search][search_engine]") {
    CHECK(normalizeLegScores({}).scores.empty());

    std::vector<SearchLegCandidate> single = {makeCandidate(1, "h1", "/a.md", 7.5)};
    auto singleNorm = normalizeLegScores(single);
    REQUIRE(singleNorm.scores.size() == 1);
    CHECK(singleNorm.scores[0] == Catch::Approx(1.0));

    std::vector<SearchLegCandidate> mixed = {
        makeCandidate(1, "h1", "/a.md", 10.0),
        makeCandidate(2, "h2", "/b.md", 6.0),
        makeCandidate(3, "h3", "/c.md", 2.0),
        makeCandidate(4, "h4", "/d.md", std::numeric_limits<double>::quiet_NaN()),
    };
    auto norm = normalizeLegScores(mixed);
    REQUIRE(norm.scores.size() == 4);
    CHECK(norm.scores[0] == Catch::Approx(1.0));
    CHECK(norm.scores[1] == Catch::Approx(0.6));
    CHECK(norm.scores[2] == Catch::Approx(0.2));
    CHECK(norm.scores[3] == Catch::Approx(0.0));
}

TEST_CASE("SearchEngine convex fusion, hard filters, and Stage 3 rerank",
          "[search][search_engine]") {
    CorpusSearchProfile profile;
    profile.proseLexicalWeight = 0.40f;
    profile.codeLexicalWeight = 0.85f;
    profile.simeonLexicalBlend = 0.50f;

    SearchEngineConfig::V2Config cfg;
    cfg.enableQppAlpha = false;

    SearchParams params;
    params.limit = 10;

    std::vector<SearchLegCandidate> fts = {
        makeCandidate(1, "h1", "/src/a.cpp", 12.0, ".cpp", "text/x-c++", 2000),
        makeCandidate(3, "h3", "/src/c.cpp", 2.0, ".cpp", "text/x-c++", 1000),
    };
    std::vector<SearchLegCandidate> vec = {
        makeCandidate(2, "h2", "/src/b.cpp", 0.95, ".cpp", "text/x-c++", 1500),
        makeCandidate(4, "h4", "/docs/d.md", 0.10, ".md", "text/markdown", 500),
    };

    SECTION("intent selects prose vs code weight") {
        auto proseOut =
            fuseSearchCandidates(fts, {}, vec, QueryIntent::Prose, profile, cfg, params);
        REQUIRE(proseOut.results.size() == 4);
        CHECK(proseOut.results[0].document.sha256Hash == "h2");

        auto codeOut = fuseSearchCandidates(fts, {}, vec, QueryIntent::Code, profile, cfg, params);
        REQUIRE(codeOut.results.size() == 4);
        CHECK(codeOut.results[0].document.sha256Hash == "h1");
    }

    SECTION("hard filters exclude non-matching extension/path/modifiedAfter") {
        SearchParams filtered = params;
        filtered.extension = ".cpp";
        filtered.modifiedAfter = 1200;
        filtered.pathPredicate = [](std::string_view p) { return p.rfind("/src/", 0) == 0; };
        auto out = fuseSearchCandidates(fts, {}, vec, QueryIntent::Code, profile, cfg, filtered);
        REQUIRE(out.results.size() == 2);
        const std::unordered_set<std::string> allowed = {"h1", "h2"};
        for (const auto& r : out.results) {
            CHECK(allowed.contains(r.document.sha256Hash));
        }
    }

    SECTION("allowedHashes restricts fused candidates to tag-matched documents") {
        const std::unordered_set<std::string> tagAllowed = {"h2", "h3"};
        auto out = fuseSearchCandidates(fts, {}, vec, QueryIntent::Code, profile, cfg, params,
                                        &tagAllowed);
        REQUIRE(out.results.size() == 2);
        for (const auto& r : out.results) {
            CHECK(tagAllowed.contains(r.document.sha256Hash));
        }
    }

    SECTION("Stage 3 rerank reorders top-K window without touching tail") {
        auto out = fuseSearchCandidates(fts, {}, vec, QueryIntent::Code, profile, cfg, params);
        REQUIRE(out.results.size() == 4);
        REQUIRE(out.results[0].document.sha256Hash == "h1");
        REQUIRE(out.results[1].document.sha256Hash == "h2");
        const std::string tailHash = out.results[3].document.sha256Hash;

        // Rerank top-2 window strongly favoring index 1 (h2) over index 0 (h1).
        const std::vector<float> rerankScores = {0.1f, 0.9f};
        applyStage3Rerank(out.results, rerankScores, 0.90f, true, 0.005f);
        CHECK(out.results[0].document.sha256Hash == "h2");
        CHECK(out.results[1].document.sha256Hash == "h1");
        CHECK(out.results[3].document.sha256Hash == tailHash);
    }
}
