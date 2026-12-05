#include <algorithm>
#include <chrono>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <spdlog/spdlog.h>
#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <yams/config/config_helpers.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/graph_expansion.h>

using namespace yams;
using namespace yams::metadata;
using namespace yams::search;

namespace {

std::filesystem::path tempDbPath(const char* prefix) {
    static std::uint64_t seq = 0;
    const auto t = yams::config::getenv_optional("YAMS_TEST_TMPDIR");
    auto base =
        (t && !t->empty()) ? std::filesystem::path(*t) : std::filesystem::temp_directory_path();
    std::error_code ec;
    std::filesystem::create_directories(base, ec);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto p =
        base / (std::string(prefix) + std::to_string(ts) + "_" + std::to_string(++seq) + ".db");
    std::filesystem::remove(p, ec);
    return p;
}

struct ScopedLogLevel {
    explicit ScopedLogLevel(spdlog::level::level_enum level) : prev_(spdlog::get_level()) {
        spdlog::set_level(level);
    }
    ~ScopedLogLevel() { spdlog::set_level(prev_); }
    ScopedLogLevel(const ScopedLogLevel&) = delete;
    ScopedLogLevel& operator=(const ScopedLogLevel&) = delete;

private:
    spdlog::level::level_enum prev_;
};

struct GraphExpansionFixture {
    GraphExpansionFixture() {
        dbPath = tempDbPath("graph_expansion_catch2_test_");
        KnowledgeGraphStoreConfig cfg{};
        auto storeRes = makeSqliteKnowledgeGraphStore(dbPath.string(), cfg);
        REQUIRE(storeRes.has_value());
        store = std::shared_ptr<KnowledgeGraphStore>(std::move(storeRes.value()));
        REQUIRE(store != nullptr);
    }

    ~GraphExpansionFixture() {
        store.reset();
        std::error_code ec;
        std::filesystem::remove(dbPath, ec);
        std::filesystem::remove(dbPath.string() + "-wal", ec);
        std::filesystem::remove(dbPath.string() + "-shm", ec);
    }

    ScopedLogLevel logLevelGuard{spdlog::level::warn};
    std::shared_ptr<KnowledgeGraphStore> store;
    std::filesystem::path dbPath;
};

struct GraphExpansionDocFixture : GraphExpansionFixture {
    GraphExpansionDocFixture() : GraphExpansionFixture() {
        ConnectionPoolConfig pcfg;
        pool = std::make_unique<ConnectionPool>(dbPath.string(), pcfg);
        auto init = pool->initialize();
        REQUIRE(init.has_value());
        repo = std::make_unique<MetadataRepository>(*pool);
    }

    ~GraphExpansionDocFixture() {
        repo.reset();
        if (pool) {
            pool->shutdown();
            pool.reset();
        }
    }

    std::int64_t insertDocument(const std::string& hash, const std::string& filePath) {
        DocumentInfo d;
        d.filePath = filePath;
        d.fileName = std::filesystem::path(filePath).filename().string();
        d.fileExtension = std::filesystem::path(filePath).extension().string();
        d.fileSize = 64;
        d.sha256Hash = hash;
        d.mimeType = "text/plain";
        d.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        d.modifiedTime = d.createdTime;
        d.indexedTime = d.createdTime;
        auto res = repo->insertDocument(d);
        REQUIRE(res.has_value());
        return res.value();
    }

    std::unique_ptr<ConnectionPool> pool;
    std::unique_ptr<MetadataRepository> repo;
};

std::optional<float> findTermScore(const std::vector<GraphExpansionTerm>& terms,
                                   std::string_view text) {
    for (const auto& t : terms) {
        if (t.text == text) {
            return t.score;
        }
    }
    return std::nullopt;
}

} // namespace

TEST_CASE("Graph expansion ignores path and blob nodes", "[search][graph-expansion]") {
    GraphExpansionFixture fixture;

    std::vector<KGNode> nodes = {
        KGNode{.nodeKey = "path:logical:/corpus/prostate_cancer.txt",
               .label = std::string("prostate cancer"),
               .type = std::string("path")},
        KGNode{.nodeKey = "blob:abc123",
               .label = std::string("prostate cancer"),
               .type = std::string("blob")},
    };
    auto ids = fixture.store->upsertNodes(nodes);
    REQUIRE(ids.has_value());

    auto terms = generateGraphExpansionTerms(
        fixture.store, "prostate cancer", {},
        GraphExpansionConfig{.maxTerms = 8, .maxSeeds = 6, .maxNeighbors = 6});

    CHECK(terms.empty());
}

TEST_CASE("Graph expansion ignores text segment nodes", "[search][graph-expansion]") {
    CHECK(graphNodeExpansionWeight(std::optional<std::string>{"text_segment"},
                                   "long abstract-like segment") == 0.0f);
}

TEST_CASE("Graph expansion suppresses low-signal alias sources", "[search][graph-expansion]") {
    GraphExpansionFixture fixture;

    KGNode node{.nodeKey = "nl_entity:disease:chronic disease",
                .label = std::string("chronic disease"),
                .type = std::string("disease")};
    auto nodeId = fixture.store->upsertNode(node);
    REQUIRE(nodeId.has_value());

    REQUIRE(fixture.store
                ->addAliases({KGAlias{.nodeId = nodeId.value(),
                                      .alias = std::string("chronic disease"),
                                      .source = std::string("gliner.surface"),
                                      .confidence = 1.0f},
                              KGAlias{.nodeId = nodeId.value(),
                                      .alias = std::string("organization chronic disease"),
                                      .source = std::string("gliner.type_qualified"),
                                      .confidence = 0.95f}})
                .has_value());

    auto terms = generateGraphExpansionTerms(
        fixture.store, "chronic disease", {},
        GraphExpansionConfig{.maxTerms = 8, .maxSeeds = 6, .maxNeighbors = 6});

    bool sawSurface = false;
    bool sawTypeQualified = false;
    for (const auto& term : terms) {
        if (term.text == "chronic disease") {
            sawSurface = true;
        }
        if (term.text == "organization chronic disease") {
            sawTypeQualified = true;
        }
    }
    CHECK(sawSurface);
    CHECK_FALSE(sawTypeQualified);
}

// --- Graph expansion term dedup tests ---

TEST_CASE("Graph expansion term merge: max-score-wins for overlapping terms",
          "[search][graph-expansion][dedup]") {
    // Simulate the merge logic from search_engine.cpp
    std::vector<GraphExpansionTerm> existing = {
        {.text = "cancer", .score = 0.8f},
        {.text = "treatment", .score = 0.5f},
        {.text = "unique_a", .score = 0.3f},
    };

    std::vector<GraphExpansionTerm> incoming = {
        {.text = "cancer", .score = 0.6f},    // overlap, lower score
        {.text = "treatment", .score = 0.9f}, // overlap, higher score
        {.text = "unique_b", .score = 0.4f},  // new term
    };

    // O(n) merge using unordered_map (the optimized approach)
    std::unordered_map<std::string, size_t> termIndex;
    termIndex.reserve(existing.size());
    for (size_t i = 0; i < existing.size(); ++i) {
        termIndex[existing[i].text] = i;
    }
    for (const auto& term : incoming) {
        if (auto it = termIndex.find(term.text); it != termIndex.end()) {
            existing[it->second].score = std::max(existing[it->second].score, term.score);
        } else {
            termIndex[term.text] = existing.size();
            existing.push_back(term);
        }
    }

    // Verify max-score-wins
    std::unordered_map<std::string, float> scoreMap;
    for (const auto& t : existing) {
        scoreMap[t.text] = t.score;
    }
    CHECK(scoreMap.at("cancer") == 0.8f);    // kept higher existing score
    CHECK(scoreMap.at("treatment") == 0.9f); // took higher incoming score
    CHECK(scoreMap.at("unique_a") == 0.3f);  // preserved
    CHECK(scoreMap.at("unique_b") == 0.4f);  // added
}

TEST_CASE("Graph expansion term merge: no duplicates in result",
          "[search][graph-expansion][dedup]") {
    std::vector<GraphExpansionTerm> existing = {
        {.text = "alpha", .score = 1.0f},
        {.text = "beta", .score = 0.8f},
    };

    std::vector<GraphExpansionTerm> incoming = {
        {.text = "alpha", .score = 0.5f},
        {.text = "beta", .score = 0.3f},
        {.text = "gamma", .score = 0.7f},
    };

    std::unordered_map<std::string, size_t> termIndex;
    termIndex.reserve(existing.size());
    for (size_t i = 0; i < existing.size(); ++i) {
        termIndex[existing[i].text] = i;
    }
    for (const auto& term : incoming) {
        if (auto it = termIndex.find(term.text); it != termIndex.end()) {
            existing[it->second].score = std::max(existing[it->second].score, term.score);
        } else {
            termIndex[term.text] = existing.size();
            existing.push_back(term);
        }
    }

    // No duplicates
    std::unordered_set<std::string> seen;
    for (const auto& t : existing) {
        CHECK(seen.insert(t.text).second); // insert returns false if already present
    }
    CHECK(existing.size() == 3); // alpha, beta, gamma
}

TEST_CASE("Graph expansion parses edge anchor properties once per distinct string",
          "[search][graph-expansion][anchors]") {
    const auto before = edgeAnchorParseCount();
    const std::optional<std::string> anchored{R"({"region":"body_claim","scope":"body_segment"})"};
    for (int i = 0; i < 100; ++i) {
        const auto& hints = edgeAnchorHints(anchored);
        CHECK(hints.region == "body_claim");
        CHECK(hints.scope == "body_segment");
    }
    CHECK(edgeAnchorParseCount() - before == 1);

    // Properties that cannot carry an anchor are never parsed at all.
    const auto mid = edgeAnchorParseCount();
    const std::optional<std::string> plain{R"({"weight":0.5,"offset":42})"};
    CHECK(edgeAnchorHints(plain).region.empty());
    CHECK(edgeAnchorHints(std::nullopt).scope.empty());
    CHECK(edgeAnchorParseCount() == mid);

    const auto retained = edgeAnchorHints(anchored);
    for (int i = 0; i < 1025; ++i) {
        auto hints = edgeAnchorHints(std::string{"{\"region\":\"title\",\"nonce\":"} +
                                     std::to_string(i) + "}");
        CHECK(hints.region == "title");
    }
    CHECK(retained.region == "body_claim");
    CHECK(edgeAnchorHints(anchored).scope == "body_segment");

    // Malformed JSON degrades to no hints instead of throwing.
    const std::optional<std::string> broken{"{region: nope"};
    CHECK(edgeAnchorHints(broken).region.empty());
    CHECK(edgeAnchorHints(std::string{R"({"reg\u0069on":"title"})"}).region == "title");
    // A wrong-type second field must not leave the first field committed in the cache.
    for (const std::string invalid :
         {R"({"region":"body_claim","scope":42})", R"({"region":false,"scope":"title"})"}) {
        for (int repeat = 0; repeat < 2; ++repeat) {
            auto hints = edgeAnchorHints(invalid);
            CHECK(hints.region.empty());
            CHECK(hints.scope.empty());
        }
    }

    // Empty string properties also short-circuit without parsing.
    const auto beforeEmpty = edgeAnchorParseCount();
    const std::optional<std::string> emptyProps{""};
    CHECK(edgeAnchorHints(emptyProps).region.empty());
    CHECK(edgeAnchorHints(emptyProps).scope.empty());
    CHECK(edgeAnchorParseCount() == beforeEmpty);
}

TEST_CASE("tokenizeKgQuery handles empty, punctuation, alphanumeric splits, n-grams, and cap",
          "[search][graph-expansion][tokenize]") {
    SECTION("Empty and single-character inputs produce no tokens") {
        CHECK(tokenizeKgQuery("").empty());
        CHECK(tokenizeKgQuery("   ---///___!!!  ").empty());
        CHECK(tokenizeKgQuery("a b c 1 2 3").empty());
    }

    SECTION("Separators, case folding, and deduplication") {
        auto tokens = tokenizeKgQuery("Alpha-Beta/gamma_ALPHA");
        // Unique filtered tokens: ["alpha", "beta", "gamma"]
        // 3-gram first, then 2-grams, then unigrams
        REQUIRE(tokens.size() == 6);
        CHECK(tokens[0] == "alpha beta gamma");
        CHECK(tokens[1] == "alpha beta");
        CHECK(tokens[2] == "beta gamma");
        CHECK(tokens[3] == "alpha");
        CHECK(tokens[4] == "beta");
        CHECK(tokens[5] == "gamma");
    }

    SECTION("Mixed letter-digit tokens emit split parts and space-joined variant") {
        auto covid = tokenizeKgQuery("COVID19");
        // rawTokens: "covid19", "covid", "19", "covid 19" -> 4 unique filtered tokens
        CHECK(std::find(covid.begin(), covid.end(), "covid19") != covid.end());
        CHECK(std::find(covid.begin(), covid.end(), "covid") != covid.end());
        CHECK(std::find(covid.begin(), covid.end(), "19") != covid.end());
        CHECK(std::find(covid.begin(), covid.end(), "covid 19") != covid.end());

        // Single-char alpha prefix ("p") is skipped as standalone part, "53" and "p 53" kept
        auto p53 = tokenizeKgQuery("p53");
        CHECK(std::find(p53.begin(), p53.end(), "p53") != p53.end());
        CHECK(std::find(p53.begin(), p53.end(), "53") != p53.end());
        CHECK(std::find(p53.begin(), p53.end(), "p 53") != p53.end());
        CHECK(std::find(p53.begin(), p53.end(), "p") == p53.end());
    }

    SECTION("4-gram ordering precedes 3-gram, 2-gram, and unigrams") {
        auto tokens = tokenizeKgQuery("one two three four");
        REQUIRE(tokens.size() == 10); // 1 4-gram + 2 3-grams + 3 2-grams + 4 unigrams
        CHECK(tokens[0] == "one two three four");
        CHECK(tokens[1] == "one two three");
        CHECK(tokens[2] == "two three four");
        CHECK(tokens[3] == "one two");
        CHECK(tokens[6] == "one");
        CHECK(tokens[9] == "four");
    }

    SECTION("Alias cap (96) truncates inside unigram loop") {
        // 28 distinct tokens => 25 4-grams + 26 3-grams + 27 2-grams = 78 phrases;
        // unigrams push past 96 and break in the unigram loop.
        std::string query;
        for (int i = 0; i < 28; ++i) {
            if (i > 0) {
                query += ' ';
            }
            query += "tok";
            query.push_back(static_cast<char>('a' + (i / 26)));
            query.push_back(static_cast<char>('a' + (i % 26)));
        }
        auto tokens = tokenizeKgQuery(query);
        CHECK(tokens.size() == 96);
    }

    SECTION("Alias cap (96) truncates inside n-gram phrase loop") {
        // 40 distinct tokens => 37 4-grams + 38 3-grams + 39 2-grams = 114 > 96
        std::string query;
        for (int i = 0; i < 40; ++i) {
            if (i > 0) {
                query += ' ';
            }
            query += "w";
            query.push_back(static_cast<char>('a' + (i / 26)));
            query.push_back(static_cast<char>('a' + (i % 26)));
        }
        auto tokens = tokenizeKgQuery(query);
        CHECK(tokens.size() == 96);
    }
}

TEST_CASE("graphNodeExpansionWeight classifies all node types case-insensitively",
          "[search][graph-expansion][weights]") {
    for (const char* zeroType :
         {"document", "DOCUMENT", "file", "path", "directory", "blob", "text_segment",
          "Text_Segment", "date", "time", "duration", "number", "ordinal"}) {
        CHECK(graphNodeExpansionWeight(std::string(zeroType), "ignored") == 0.0f);
    }

    for (const char* bioType : {"protein", "PROTEIN", "gene", "cell", "disease", "drug", "chemical",
                                "pathway", "biological_process", "biomarker"}) {
        CHECK(graphNodeExpansionWeight(std::string(bioType), "ignored") == 1.0f);
    }

    for (const char* entityType : {"location", "LOCATION", "person", "organization"}) {
        CHECK(graphNodeExpansionWeight(std::string(entityType), "ignored") == 0.25f);
    }

    CHECK(graphNodeExpansionWeight(std::nullopt, "ignored") == Catch::Approx(0.60f));
    CHECK(graphNodeExpansionWeight(std::string(""), "ignored") == Catch::Approx(0.60f));
    CHECK(graphNodeExpansionWeight(std::string("concept"), "ignored") == Catch::Approx(0.60f));
    CHECK(graphNodeExpansionWeight(std::string("symbol"), "ignored") == Catch::Approx(0.60f));
}

TEST_CASE("generateGraphExpansionTerms guards and empty/unmatched inputs",
          "[search][graph-expansion]") {
    GraphExpansionFixture fixture;
    const GraphExpansionConfig cfg{.maxTerms = 8, .maxSeeds = 4, .maxNeighbors = 4};

    CHECK(generateGraphExpansionTerms(nullptr, "insulin", {}, cfg).empty());
    CHECK(generateGraphExpansionTerms(
              fixture.store, "insulin", {},
              GraphExpansionConfig{.maxTerms = 0, .maxSeeds = 4, .maxNeighbors = 4})
              .empty());
    CHECK(generateGraphExpansionTerms(fixture.store, "", {}, cfg).empty());

    // Low-confidence (< 0.35) and empty-text concepts are ignored -> queryTerms empty
    std::vector<QueryConcept> ignoredConcepts = {
        QueryConcept{.text = "", .type = "protein", .confidence = 0.9f},
        QueryConcept{.text = "insulin", .type = "protein", .confidence = 0.34f},
    };
    CHECK(generateGraphExpansionTerms(fixture.store, "", ignoredConcepts, cfg).empty());

    // Non-empty query with no matching nodes in KG -> seedScores empty
    CHECK(generateGraphExpansionTerms(fixture.store, "nonexistent biomarker", {}, cfg).empty());

    // maxSeeds == 0 truncates all seeds
    auto nodeId = fixture.store->upsertNode(KGNode{.nodeKey = "nl_entity:protein:insulin",
                                                   .label = std::string("insulin"),
                                                   .type = std::string("protein")});
    REQUIRE(nodeId.has_value());
    REQUIRE(fixture.store
                ->addAlias(KGAlias{.nodeId = nodeId.value(),
                                   .alias = std::string("insulin"),
                                   .source = std::string("gliner.surface"),
                                   .confidence = 1.0f})
                .has_value());
    CHECK(generateGraphExpansionTerms(
              fixture.store, "insulin", {},
              GraphExpansionConfig{.maxTerms = 8, .maxSeeds = 0, .maxNeighbors = 4})
              .empty());
}

TEST_CASE("generateGraphExpansionTerms covers exact, label, fuzzy resolution, and concept seeding",
          "[search][graph-expansion]") {
    GraphExpansionFixture fixture;
    const GraphExpansionConfig cfg{.maxTerms = 16, .maxSeeds = 8, .maxNeighbors = 8};

    SECTION("Label fallback distinguishes multi-word (0.95) vs single-word (0.80) base score") {
        auto ids = fixture.store->upsertNodes({
            KGNode{.nodeKey = "ent:single",
                   .label = std::string("cytokine"),
                   .type = std::string("protein")},
            KGNode{.nodeKey = "ent:multi",
                   .label = std::string("cytokine storm"),
                   .type = std::string("disease")},
        });
        REQUIRE(ids.has_value());

        auto singleTerms = generateGraphExpansionTerms(fixture.store, "cytokine", {}, cfg);
        auto singleScore = findTermScore(singleTerms, "cytokine");
        REQUIRE(singleScore.has_value());
        CHECK(*singleScore == Catch::Approx(0.80f));

        auto multiTerms = generateGraphExpansionTerms(fixture.store, "cytokine storm", {}, cfg);
        auto multiScore = findTermScore(multiTerms, "cytokine storm");
        REQUIRE(multiScore.has_value());
        CHECK(*multiScore == Catch::Approx(0.95f));
    }

    SECTION("Fuzzy alias fallback activates when exact alias and label search miss") {
        auto nodeId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:fuzzy",
                                                       .label = std::string("unrelatedlabel"),
                                                       .type = std::string("protein")});
        REQUIRE(nodeId.has_value());
        REQUIRE(fixture.store
                    ->addAlias(KGAlias{.nodeId = nodeId.value(),
                                       .alias = std::string("interleukin receptor signaling"),
                                       .source = std::string("gliner.surface"),
                                       .confidence = 1.0f})
                    .has_value());

        // "interleukin" is not an exact alias and does not match node label "unrelatedlabel",
        // so it falls through to resolveAliasFuzzy (FTS).
        auto terms = generateGraphExpansionTerms(fixture.store, "interleukin", {}, cfg);
        auto score = findTermScore(terms, "interleukin receptor signaling");
        REQUIRE(score.has_value());
        CHECK(*score > 0.0f);
    }

    SECTION("High-confidence concepts seed expansion with entity-type surface variants") {
        auto nodeId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:concept_seed",
                                                       .label = std::string("brca1"),
                                                       .type = std::string("gene")});
        REQUIRE(nodeId.has_value());
        REQUIRE(fixture.store
                    ->addAlias(KGAlias{.nodeId = nodeId.value(),
                                       .alias = std::string("brca1"),
                                       .source = std::string("symbol_name"),
                                       .confidence = 1.0f})
                    .has_value());

        std::vector<QueryConcept> concepts = {
            QueryConcept{.text = "BRCA1", .type = "gene", .confidence = 0.60f},
        };
        auto terms = generateGraphExpansionTerms(fixture.store, "unrelated query", concepts, cfg);
        auto score = findTermScore(terms, "brca1");
        REQUIRE(score.has_value());
        // concept weight = clamp(0.60 + 0.15, 0.2, 1.0) = 0.75
        CHECK(*score == Catch::Approx(0.75f));
    }
}

TEST_CASE("generateGraphExpansionTerms applies all alias source weights, clamping, and fallbacks",
          "[search][graph-expansion][aliases]") {
    GraphExpansionFixture fixture;
    const GraphExpansionConfig cfg{.maxTerms = 20, .maxSeeds = 4, .maxNeighbors = 4};

    auto nodeId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:alias_weights",
                                                   .label = std::string("aliasroot"),
                                                   .type = std::string("protein")});
    REQUIRE(nodeId.has_value());

    REQUIRE(fixture.store
                ->addAliases({
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("aliasroot"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_ghidra"),
                            .source = std::string("GHIDRA"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_qualified"),
                            .source = std::string("qualified_name"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_variant"),
                            .source = std::string("gliner.variant"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_partial"),
                            .source = std::string("partial_qualified"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_nullopt"),
                            .source = std::nullopt,
                            .confidence = 1.0f},
                    KGAlias{.nodeId = nodeId.value(),
                            .alias = std::string("src_empty"),
                            .source = std::string(""),
                            .confidence = 1.0f},
                })
                .has_value());

    auto terms = generateGraphExpansionTerms(fixture.store, "aliasroot", {}, cfg);
    CHECK(findTermScore(terms, "src ghidra").value_or(0.0f) == Catch::Approx(1.0f));
    CHECK(findTermScore(terms, "src qualified").value_or(0.0f) == Catch::Approx(0.90f));
    CHECK(findTermScore(terms, "src nullopt").value_or(0.0f) == Catch::Approx(0.80f));
    CHECK(findTermScore(terms, "src empty").value_or(0.0f) == Catch::Approx(0.80f));
    CHECK(findTermScore(terms, "src variant").value_or(0.0f) == Catch::Approx(0.70f));
    CHECK(findTermScore(terms, "src partial").value_or(0.0f) == Catch::Approx(0.65f));

    // Equal-score output terms ("src empty" vs "src nullopt", both 0.80) tie-break
    // lexicographically.
    auto emptyPos = std::find_if(terms.begin(), terms.end(),
                                 [](const auto& t) { return t.text == "src empty"; });
    auto nulloptPos = std::find_if(terms.begin(), terms.end(),
                                   [](const auto& t) { return t.text == "src nullopt"; });
    REQUIRE(emptyPos != terms.end());
    REQUIRE(nulloptPos != terms.end());
    CHECK(emptyPos < nulloptPos);

    // Unknown alias source ("manual" -> 0.75), confidence clamping (< 0.20 -> 0.20), and < 3 char
    // filter.
    auto clampNodeId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:alias_clamp",
                                                        .label = std::string("clampnode"),
                                                        .type = std::string("protein")});
    REQUIRE(clampNodeId.has_value());
    REQUIRE(fixture.store
                ->addAliases({
                    KGAlias{.nodeId = clampNodeId.value(),
                            .alias = std::string("clampnode"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = clampNodeId.value(),
                            .alias = std::string("src_other"),
                            .source = std::string("manual"),
                            .confidence = 0.05f}, // clamped to 0.20f
                    KGAlias{.nodeId = clampNodeId.value(),
                            .alias = std::string("ab"), // < 3 chars, filtered out
                            .source = std::string("symbol_name"),
                            .confidence = 1.0f},
                })
                .has_value());

    auto clampTerms = generateGraphExpansionTerms(fixture.store, "clampnode", {}, cfg);
    CHECK(findTermScore(clampTerms, "src other").value_or(0.0f) == Catch::Approx(0.75f * 0.20f));
    CHECK_FALSE(findTermScore(clampTerms, "ab").has_value());

    // Node with only suppressed aliases falls back to nodeKey when label is absent.
    auto fallbackId = fixture.store->upsertNode(
        KGNode{.nodeKey = "fallbackkey", .label = std::nullopt, .type = std::string("protein")});
    REQUIRE(fallbackId.has_value());
    REQUIRE(fixture.store
                ->addAlias(KGAlias{.nodeId = fallbackId.value(),
                                   .alias = std::string("fallbackkey"),
                                   .source = std::string("gliner.type_qualified"),
                                   .confidence = 1.0f})
                .has_value());

    auto fallbackTerms = generateGraphExpansionTerms(fixture.store, "fallbackkey", {}, cfg);
    REQUIRE(findTermScore(fallbackTerms, "fallbackkey").has_value());
}

TEST_CASE("generateGraphExpansionTerms scores all relation types, anchor hints, cycles, and limits",
          "[search][graph-expansion][relations]") {
    GraphExpansionFixture fixture;

    auto seedId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:seed",
                                                   .label = std::string("seedprotein"),
                                                   .type = std::string("protein")});
    REQUIRE(seedId.has_value());
    REQUIRE(fixture.store
                ->addAlias(KGAlias{.nodeId = seedId.value(),
                                   .alias = std::string("seedprotein"),
                                   .source = std::string("gliner.surface"),
                                   .confidence = 1.0f})
                .has_value());

    struct RelCase {
        std::string key;
        std::string label;
        std::string relation;
        std::optional<std::string> props;
        float edgeWeight;
        float expectedScore;
    };

    const std::vector<RelCase> cases = {
        {"n:primary", "relprimary", "primary_topic_of", std::nullopt, 1.0f, 0.95f},
        {"n:title", "reltitle", "title_mentions", R"({"region":"title"})", 1.0f, 0.95f * 1.20f},
        {"n:seg", "relseg", "mentioned_in_segment", R"({"region":"body_claim"})", 1.0f,
         0.90f * 1.25f},
        {"n:segscope", "relsegscope", "contains_segment", R"({"scope":"body_segment"})", 1.0f,
         0.55f * 1.25f},
        {"n:segof", "relsegof", "segment_of", R"({"scope":"title"})", 1.0f, 0.55f * 1.20f},
        {"n:bio", "relbio", "co_occurs_biomedical", R"({"region":"summary"})", 1.0f, 0.80f * 0.90f},
        {"n:pcell", "relpcell", "protein_cell_association", R"({"scope":"summary"})", 1.0f,
         0.80f * 0.90f},
        {"n:pdis", "relpdis", "protein_disease_association", std::nullopt, 1.0f, 0.80f},
        {"n:ddis", "relddis", "drug_disease_association", std::nullopt, 0.5f, 0.80f * 0.5f},
        {"n:comen", "relcomen", "co_mentioned_with", std::nullopt, 0.01f, 0.50f * 0.1f},
        {"n:menin", "relmenin", "mentioned_in", std::nullopt, 2.0f, 0.10f * 1.0f},
        {"n:other", "relother", "custom_relation", std::nullopt, 1.0f, 0.35f},
    };

    for (const auto& rc : cases) {
        auto nid = fixture.store->upsertNode(
            KGNode{.nodeKey = rc.key, .label = rc.label, .type = std::string("protein")});
        REQUIRE(nid.has_value());
        REQUIRE(fixture.store
                    ->addEdge(KGEdge{.srcNodeId = seedId.value(),
                                     .dstNodeId = nid.value(),
                                     .relation = rc.relation,
                                     .weight = rc.edgeWeight,
                                     .properties = rc.props})
                    .has_value());
    }

    // Add a zero-weight neighbor (must be skipped), a self-loop, and a disconnected node.
    auto docNeighbor = fixture.store->upsertNode(KGNode{.nodeKey = "doc:ignored",
                                                        .label = std::string("ignoreddoc"),
                                                        .type = std::string("document")});
    REQUIRE(docNeighbor.has_value());
    REQUIRE(fixture.store
                ->addEdge(KGEdge{.srcNodeId = seedId.value(),
                                 .dstNodeId = docNeighbor.value(),
                                 .relation = std::string("primary_topic_of"),
                                 .weight = 1.0f})
                .has_value());
    // Self-loop on seed
    REQUIRE(fixture.store
                ->addEdge(KGEdge{.srcNodeId = seedId.value(),
                                 .dstNodeId = seedId.value(),
                                 .relation = std::string("co_mentioned_with"),
                                 .weight = 1.0f})
                .has_value());
    // Disconnected node
    REQUIRE(fixture.store
                ->upsertNode(KGNode{.nodeKey = "ent:disconnected",
                                    .label = std::string("isolatednode"),
                                    .type = std::string("protein")})
                .has_value());

    auto terms = generateGraphExpansionTerms(
        fixture.store, "seedprotein", {},
        GraphExpansionConfig{.maxTerms = 32, .maxSeeds = 4, .maxNeighbors = 32});

    for (const auto& rc : cases) {
        auto score = findTermScore(terms, rc.label);
        REQUIRE(score.has_value());
        CHECK(*score == Catch::Approx(rc.expectedScore).margin(1e-4f));
    }
    CHECK_FALSE(findTermScore(terms, "ignoreddoc").has_value());
    CHECK_FALSE(findTermScore(terms, "isolatednode").has_value());

    // Truncation by maxTerms preserves top scores in descending order.
    auto top3 = generateGraphExpansionTerms(
        fixture.store, "seedprotein", {},
        GraphExpansionConfig{.maxTerms = 3, .maxSeeds = 4, .maxNeighbors = 32});
    REQUIRE(top3.size() == 3);
    CHECK(top3[0].score >= top3[1].score);
    CHECK(top3[1].score >= top3[2].score);

    // Truncation by maxNeighbors limits outgoing edges fetched from the seed (ordered by edge
    // weight DESC, so only "relmenin" with edgeWeight=2.0f is selected when maxNeighbors=1).
    auto limitedNeighbors = generateGraphExpansionTerms(
        fixture.store, "seedprotein", {},
        GraphExpansionConfig{.maxTerms = 32, .maxSeeds = 4, .maxNeighbors = 1});
    REQUIRE(limitedNeighbors.size() == 2);
    CHECK(findTermScore(limitedNeighbors, "seedprotein").has_value());
    CHECK(findTermScore(limitedNeighbors, "relmenin").has_value());
    for (const auto& rc : cases) {
        if (rc.label != "relmenin") {
            CHECK_FALSE(findTermScore(limitedNeighbors, rc.label).has_value());
        }
    }
}

TEST_CASE("generateGraphExpansionTerms handles cycles, seed tie-breaks, and maxSeeds cap",
          "[search][graph-expansion]") {
    GraphExpansionFixture fixture;

    auto ids = fixture.store->upsertNodes({
        KGNode{.nodeKey = "ent:cyc_a",
               .label = std::string("cyclealpha"),
               .type = std::string("protein")},
        KGNode{.nodeKey = "ent:cyc_b",
               .label = std::string("cyclebeta"),
               .type = std::string("protein")},
        KGNode{.nodeKey = "ent:cyc_c",
               .label = std::string("cyclegamma"),
               .type = std::string("protein")},
    });
    REQUIRE(ids.has_value());
    const auto a = ids.value()[0];
    const auto b = ids.value()[1];
    const auto c = ids.value()[2];

    // All three share the same exact alias -> identical seed scores -> tie-break by nodeId asc.
    REQUIRE(fixture.store
                ->addAliases({
                    KGAlias{.nodeId = a,
                            .alias = std::string("sharedseed"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = b,
                            .alias = std::string("sharedseed"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = c,
                            .alias = std::string("sharedseed"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                })
                .has_value());
    // Cycle a -> b -> a, and c has no outgoing edges
    REQUIRE(fixture.store
                ->addEdges({
                    KGEdge{.srcNodeId = a,
                           .dstNodeId = b,
                           .relation = std::string("co_occurs_biomedical"),
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = b,
                           .dstNodeId = a,
                           .relation = std::string("co_occurs_biomedical"),
                           .weight = 1.0f},
                })
                .has_value());

    // Add distinct surface aliases so we can observe which seeds were kept
    REQUIRE(fixture.store
                ->addAliases({
                    KGAlias{.nodeId = a,
                            .alias = std::string("onlyalpha"),
                            .source = std::string("gliner.surface"),
                            .confidence = 0.9f},
                    KGAlias{.nodeId = b,
                            .alias = std::string("onlybeta"),
                            .source = std::string("gliner.surface"),
                            .confidence = 0.9f},
                    KGAlias{.nodeId = c,
                            .alias = std::string("onlygamma"),
                            .source = std::string("gliner.surface"),
                            .confidence = 0.9f},
                })
                .has_value());

    auto terms = generateGraphExpansionTerms(
        fixture.store, "sharedseed", {},
        GraphExpansionConfig{.maxTerms = 16, .maxSeeds = 1, .maxNeighbors = 4});

    // Only seed `a` (lowest nodeId) is expanded; `b` is reached via a->b; `c` is truncated by
    // maxSeeds=1.
    CHECK(findTermScore(terms, "onlyalpha").has_value());
    CHECK(findTermScore(terms, "onlybeta").has_value());
    CHECK_FALSE(findTermScore(terms, "onlygamma").has_value());
}

TEST_CASE("generateGraphExpansionTermsFromDocuments guards and document resolution",
          "[search][graph-expansion][documents]") {
    GraphExpansionDocFixture fixture;
    const GraphExpansionConfig cfg{.maxTerms = 8, .maxSeeds = 4, .maxNeighbors = 8};

    CHECK(generateGraphExpansionTermsFromDocuments(nullptr, "insulin", {},
                                                   {GraphExpansionSeedDoc{"h1", "/p1", 1.0f}}, cfg)
              .empty());
    CHECK(generateGraphExpansionTermsFromDocuments(
              fixture.store, "insulin", {}, {GraphExpansionSeedDoc{"h1", "/p1", 1.0f}},
              GraphExpansionConfig{.maxTerms = 0, .maxSeeds = 4, .maxNeighbors = 8})
              .empty());
    CHECK(generateGraphExpansionTermsFromDocuments(fixture.store, "insulin", {}, {}, cfg).empty());
    // Unresolvable seed doc (neither hash nor path in DB)
    CHECK(generateGraphExpansionTermsFromDocuments(
              fixture.store, "insulin", {},
              {GraphExpansionSeedDoc{"missing_hash", "/missing/path.txt", 1.0f}}, cfg)
              .empty());

    // Fallback resolution by filePath when documentHash is empty/not found.
    const auto docId = fixture.insertDocument("hash_by_path", "/corpus/insulin_study.txt");
    auto entId = fixture.store->upsertNode(KGNode{.nodeKey = "ent:insulin_path",
                                                  .label = std::string("insulin"),
                                                  .type = std::string("protein")});
    auto segId = fixture.store->upsertNode(KGNode{.nodeKey = "segment:s1",
                                                  .label = std::string("seg1"),
                                                  .type = std::string("text_segment")});
    REQUIRE(entId.has_value());
    REQUIRE(segId.has_value());
    REQUIRE(fixture.store
                ->addDocEntities({DocEntity{.documentId = docId,
                                            .entityText = std::string("insulin"),
                                            .nodeId = entId.value(),
                                            .confidence = std::nullopt}}) // defaults to 0.5f
                .has_value());
    REQUIRE(fixture.store
                ->addEdge(KGEdge{.srcNodeId = entId.value(),
                                 .dstNodeId = segId.value(),
                                 .relation = std::string("mentioned_in_segment"),
                                 .weight = 1.0f,
                                 .properties = std::string(R"({"region":"body_claim"})")})
                .has_value());

    auto terms = generateGraphExpansionTermsFromDocuments(
        fixture.store, "insulin", {},
        {GraphExpansionSeedDoc{
            .documentHash = "wrong_hash", .filePath = "/corpus/insulin_study.txt", .score = 0.8f}},
        cfg);
    auto score = findTermScore(terms, "insulin");
    REQUIRE(score.has_value());
    // 0.8 * 0.5 (default conf) * 1.0 (protein) * 1.15 (body_claim) * 1.0 (exact match)
    CHECK(*score == Catch::Approx(0.8f * 0.5f * 1.15f));
}

TEST_CASE("generateGraphExpansionTermsFromDocuments anchors, matching, neighbors, and filtering",
          "[search][graph-expansion][documents]") {
    GraphExpansionDocFixture fixture;

    const auto docId = fixture.insertDocument("doc_hash_1", "/corpus/doc1.txt");
    auto docNodeId = fixture.store->upsertNode(KGNode{.nodeKey = "doc:doc_hash_1",
                                                      .label = std::string("doc1"),
                                                      .type = std::string("document")});
    auto segNodeId = fixture.store->upsertNode(KGNode{.nodeKey = "segment:doc1_title",
                                                      .label = std::string("title seg"),
                                                      .type = std::string("text_segment")});
    // Anchored primary_topic_of matching entity (exact via concept)
    auto primaryEnt = fixture.store->upsertNode(KGNode{.nodeKey = "ent:p1",
                                                       .label = std::string("kinase inhibitor"),
                                                       .type = std::string("drug")});
    // Anchored title_mentions entity matched via substring (alias >= 4 chars, single-token
    // candidate)
    auto titleEnt = fixture.store->upsertNode(KGNode{
        .nodeKey = "ent:p2", .label = std::string("melanoma"), .type = std::string("disease")});
    // Anchored mentioned_in_segment(region=title) entity matched via multi-token overlap (>=2
    // tokens)
    auto segTitleEnt =
        fixture.store->upsertNode(KGNode{.nodeKey = "ent:p3",
                                         .label = std::string("alpha beta gamma delta"),
                                         .type = std::string("pathway")});
    // Unanchored entity (only mentioned_in + summary segment) -> must be skipped
    auto unanchoredEnt = fixture.store->upsertNode(KGNode{.nodeKey = "ent:unanchored",
                                                          .label = std::string("kinase inhibitor"),
                                                          .type = std::string("drug")});
    // Low confidence entity (< 0.35) -> skipped
    auto lowConfEnt = fixture.store->upsertNode(KGNode{.nodeKey = "ent:lowconf",
                                                       .label = std::string("lowconfkinase"),
                                                       .type = std::string("protein")});
    // Zero-weight entity (date) -> skipped
    auto dateEnt = fixture.store->upsertNode(KGNode{.nodeKey = "ent:date",
                                                    .label = std::string("kinase inhibitor"),
                                                    .type = std::string("date")});
    // Non-matching anchored entity and punctuation-only label entity -> skipped
    auto nonMatchEnt =
        fixture.store->upsertNode(KGNode{.nodeKey = "ent:nomatch",
                                         .label = std::string("completely unrelated"),
                                         .type = std::string("protein")});
    auto punctEnt = fixture.store->upsertNode(KGNode{
        .nodeKey = "ent:punct", .label = std::string("---"), .type = std::string("protein")});
    // Matching neighbor of primaryEnt + non-matching neighbor + zero-weight neighbor
    auto matchingNeighbor =
        fixture.store->upsertNode(KGNode{.nodeKey = "ent:neighbor_match",
                                         .label = std::string("kinase signaling"),
                                         .type = std::string("pathway")});
    auto nonMatchNeighbor =
        fixture.store->upsertNode(KGNode{.nodeKey = "ent:neighbor_nomatch",
                                         .label = std::string("random unrelated"),
                                         .type = std::string("protein")});

    REQUIRE(docNodeId.has_value());
    REQUIRE(segNodeId.has_value());
    REQUIRE(primaryEnt.has_value());
    REQUIRE(titleEnt.has_value());
    REQUIRE(segTitleEnt.has_value());
    REQUIRE(unanchoredEnt.has_value());
    REQUIRE(lowConfEnt.has_value());
    REQUIRE(dateEnt.has_value());
    REQUIRE(nonMatchEnt.has_value());
    REQUIRE(punctEnt.has_value());
    REQUIRE(matchingNeighbor.has_value());
    REQUIRE(nonMatchNeighbor.has_value());

    // Add both a suppressed alias and a valid alias on primaryEnt to exercise matchScoreForNode
    REQUIRE(fixture.store
                ->addAliases({
                    KGAlias{.nodeId = primaryEnt.value(),
                            .alias = std::string("drug kinase inhibitor"),
                            .source = std::string("gliner.type_qualified"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = primaryEnt.value(),
                            .alias = std::string("kinase inhibitor"),
                            .source = std::string("gliner.surface"),
                            .confidence = 1.0f},
                    KGAlias{.nodeId = matchingNeighbor.value(),
                            .alias = std::string("kinase inhibitor therapy"),
                            .source = std::string("gliner.variant"),
                            .confidence = 0.9f},
                })
                .has_value());

    REQUIRE(fixture.store
                ->addDocEntities({
                    DocEntity{.documentId = docId,
                              .entityText = "kinase inhibitor",
                              .nodeId = primaryEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = docId,
                              .entityText = "melanoma",
                              .nodeId = titleEnt.value(),
                              .confidence = 0.8f},
                    DocEntity{.documentId = docId,
                              .entityText = "alpha beta gamma delta",
                              .nodeId = segTitleEnt.value(),
                              .confidence = 0.8f},
                    DocEntity{.documentId = docId,
                              .entityText = "unanchored",
                              .nodeId = unanchoredEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = docId,
                              .entityText = "lowconfkinase",
                              .nodeId = lowConfEnt.value(),
                              .confidence = 0.2f},
                    DocEntity{.documentId = docId,
                              .entityText = "date",
                              .nodeId = dateEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = docId,
                              .entityText = "nomatch",
                              .nodeId = nonMatchEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = docId,
                              .entityText = "---",
                              .nodeId = punctEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = docId,
                              .entityText = "nullnode",
                              .nodeId = std::nullopt,
                              .confidence = 0.9f},
                })
                .has_value());

    REQUIRE(fixture.store
                ->addEdges({
                    KGEdge{.srcNodeId = primaryEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = primaryEnt.value(),
                           .dstNodeId = matchingNeighbor.value(),
                           .relation = "co_occurs_biomedical",
                           .weight = 0.8f},
                    KGEdge{.srcNodeId = primaryEnt.value(),
                           .dstNodeId = nonMatchNeighbor.value(),
                           .relation = "co_occurs_biomedical",
                           .weight = 0.8f},
                    KGEdge{.srcNodeId = titleEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "title_mentions",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = segTitleEnt.value(),
                           .dstNodeId = segNodeId.value(),
                           .relation = "mentioned_in_segment",
                           .weight = 1.0f,
                           .properties = std::string(R"({"region":"title"})")},
                    KGEdge{.srcNodeId = unanchoredEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "mentioned_in",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = unanchoredEnt.value(),
                           .dstNodeId = segNodeId.value(),
                           .relation = "mentioned_in_segment",
                           .weight = 1.0f,
                           .properties = std::string(R"({"region":"summary"})")},
                    KGEdge{.srcNodeId = nonMatchEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = punctEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = lowConfEnt.value(),
                           .dstNodeId = docNodeId.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                })
                .has_value());

    // Query contains "metastatic melanoma" (substring match for "melanoma") and
    // "alpha beta epsilon" (2-token overlap with "alpha beta gamma delta").
    // Concepts include valid ("kinase inhibitor"), 1-char-token-only ("a b"), and ignored (empty /
    // low conf).
    std::vector<QueryConcept> concepts = {
        QueryConcept{.text = "", .type = "drug", .confidence = 0.9f},
        QueryConcept{.text = "ignored low", .type = "drug", .confidence = 0.2f},
        QueryConcept{.text = "a b", .type = "concept", .confidence = 0.9f},
        QueryConcept{.text = "kinase inhibitor", .type = "drug", .confidence = 0.9f},
    };

    auto terms = generateGraphExpansionTermsFromDocuments(
        fixture.store, "metastatic melanoma alpha beta epsilon", concepts,
        {GraphExpansionSeedDoc{
            .documentHash = "doc_hash_1", .filePath = "/corpus/doc1.txt", .score = 1.0f}},
        GraphExpansionConfig{.maxTerms = 16, .maxSeeds = 4, .maxNeighbors = 8});

    CHECK(findTermScore(terms, "kinase inhibitor").has_value());
    CHECK(findTermScore(terms, "kinase inhibitor therapy").has_value());
    CHECK(findTermScore(terms, "melanoma").has_value());
    CHECK(findTermScore(terms, "alpha beta gamma delta").has_value());
    CHECK_FALSE(findTermScore(terms, "lowconfkinase").has_value());
    CHECK_FALSE(findTermScore(terms, "completely unrelated").has_value());
    CHECK_FALSE(findTermScore(terms, "random unrelated").has_value());
    CHECK_FALSE(findTermScore(terms, "drug kinase inhibitor").has_value());
}

TEST_CASE("generateGraphExpansionTermsFromDocuments expands semantic_neighbor documents and caps",
          "[search][graph-expansion][documents][semantic-neighbor]") {
    GraphExpansionDocFixture fixture;

    const auto doc1Id = fixture.insertDocument("seed_a", "/corpus/seed_a.txt");
    const auto doc2Id = fixture.insertDocument("seed_b", "/corpus/seed_b.txt");
    const auto neighborDocId = fixture.insertDocument("neigh_doc", "/corpus/neigh_doc.txt");

    auto doc1Node = fixture.store->upsertNode(KGNode{
        .nodeKey = "doc:seed_a", .label = std::string("seed_a"), .type = std::string("document")});
    auto doc2Node = fixture.store->upsertNode(KGNode{
        .nodeKey = "doc:seed_b", .label = std::string("seed_b"), .type = std::string("document")});
    auto neighDocNode = fixture.store->upsertNode(KGNode{.nodeKey = "doc:neigh_doc",
                                                         .label = std::string("neigh_doc"),
                                                         .type = std::string("document")});
    // Bad semantic_neighbor targets: non-doc prefix, empty doc hash, and missing DB document
    auto badPrefixNode = fixture.store->upsertNode(KGNode{.nodeKey = "entity:notadoc",
                                                          .label = std::string("notadoc"),
                                                          .type = std::string("concept")});
    auto emptyDocKeyNode = fixture.store->upsertNode(KGNode{
        .nodeKey = "doc:", .label = std::string("emptydoc"), .type = std::string("document")});
    auto missingDocNode = fixture.store->upsertNode(KGNode{.nodeKey = "doc:missing_in_db",
                                                           .label = std::string("missing"),
                                                           .type = std::string("document")});

    auto segNode = fixture.store->upsertNode(KGNode{.nodeKey = "segment:neigh",
                                                    .label = std::string("seg"),
                                                    .type = std::string("text_segment")});

    // Entities in neighborDocId covering every branch of semantic_neighbor expansion
    auto neighPrimary = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_primary",
                                                         .label = std::string("dopamine receptor"),
                                                         .type = std::string("protein")});
    auto neighTitle = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_title",
                                                       .label = std::string("dopamine"),
                                                       .type = std::string("chemical")});
    auto neighBodyClaim =
        fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_body",
                                         .label = std::string("dopamine transporter"),
                                         .type = std::string("protein")});
    auto neighSegTitle = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_segtitle",
                                                          .label = std::string("dopamine beta"),
                                                          .type = std::string("protein")});
    auto neighUnanchored = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_unanchored",
                                                            .label = std::string("dopamine"),
                                                            .type = std::string("protein")});
    auto neighNonMatch = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_nomatch",
                                                          .label = std::string("unrelated entity"),
                                                          .type = std::string("protein")});
    auto neighZeroWeight = fixture.store->upsertNode(KGNode{
        .nodeKey = "ent:n_zero", .label = std::string("dopamine"), .type = std::string("number")});
    auto neighLowConf = fixture.store->upsertNode(KGNode{.nodeKey = "ent:n_lowconf",
                                                         .label = std::string("dopamine lowconf"),
                                                         .type = std::string("protein")});
    // Entity only on doc2Id (which should be truncated when maxSeeds=1, tie-break seed_a < seed_b)
    auto doc2OnlyEnt = fixture.store->upsertNode(KGNode{.nodeKey = "ent:doc2_only",
                                                        .label = std::string("dopamine agonist"),
                                                        .type = std::string("drug")});

    REQUIRE(doc1Node.has_value());
    REQUIRE(doc2Node.has_value());
    REQUIRE(neighDocNode.has_value());
    REQUIRE(badPrefixNode.has_value());
    REQUIRE(emptyDocKeyNode.has_value());
    REQUIRE(missingDocNode.has_value());
    REQUIRE(segNode.has_value());
    REQUIRE(neighPrimary.has_value());
    REQUIRE(neighTitle.has_value());
    REQUIRE(neighBodyClaim.has_value());
    REQUIRE(neighSegTitle.has_value());
    REQUIRE(neighUnanchored.has_value());
    REQUIRE(neighNonMatch.has_value());
    REQUIRE(neighZeroWeight.has_value());
    REQUIRE(neighLowConf.has_value());
    REQUIRE(doc2OnlyEnt.has_value());

    // Also link neighPrimary onto doc1Id so nodeMatchCache is hit on the second lookup!
    REQUIRE(fixture.store
                ->addDocEntities({
                    DocEntity{.documentId = doc1Id,
                              .entityText = "dopamine receptor",
                              .nodeId = neighPrimary.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = doc2Id,
                              .entityText = "dopamine agonist",
                              .nodeId = doc2OnlyEnt.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "nullnode",
                              .nodeId = std::nullopt,
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "zero",
                              .nodeId = neighZeroWeight.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "dopamine receptor",
                              .nodeId = neighPrimary.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "dopamine",
                              .nodeId = neighTitle.value(),
                              .confidence = 0.8f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "dopamine transporter",
                              .nodeId = neighBodyClaim.value(),
                              .confidence = 0.85f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "dopamine beta",
                              .nodeId = neighSegTitle.value(),
                              .confidence = 0.8f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "unanchored",
                              .nodeId = neighUnanchored.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "unrelated",
                              .nodeId = neighNonMatch.value(),
                              .confidence = 0.9f},
                    DocEntity{.documentId = neighborDocId,
                              .entityText = "dopamine lowconf",
                              .nodeId = neighLowConf.value(),
                              .confidence = 0.2f},
                })
                .has_value());

    REQUIRE(fixture.store
                ->addEdges({
                    // Semantic neighbor edges from doc1Node
                    KGEdge{.srcNodeId = doc1Node.value(),
                           .dstNodeId = badPrefixNode.value(),
                           .relation = "semantic_neighbor",
                           .weight = 0.9f},
                    KGEdge{.srcNodeId = doc1Node.value(),
                           .dstNodeId = emptyDocKeyNode.value(),
                           .relation = "semantic_neighbor",
                           .weight = 0.9f},
                    KGEdge{.srcNodeId = doc1Node.value(),
                           .dstNodeId = missingDocNode.value(),
                           .relation = "semantic_neighbor",
                           .weight = 0.9f},
                    KGEdge{.srcNodeId = doc1Node.value(),
                           .dstNodeId = neighDocNode.value(),
                           .relation = "semantic_neighbor",
                           .weight = 0.9f},
                    // Anchors on doc1, doc2, and neighborDoc
                    KGEdge{.srcNodeId = neighPrimary.value(),
                           .dstNodeId = doc1Node.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = doc2OnlyEnt.value(),
                           .dstNodeId = doc2Node.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = neighPrimary.value(),
                           .dstNodeId = neighDocNode.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = neighTitle.value(),
                           .dstNodeId = neighDocNode.value(),
                           .relation = "title_mentions",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = neighBodyClaim.value(),
                           .dstNodeId = segNode.value(),
                           .relation = "mentioned_in_segment",
                           .weight = 1.0f,
                           .properties = std::string(R"({"region":"body_claim"})")},
                    KGEdge{.srcNodeId = neighSegTitle.value(),
                           .dstNodeId = segNode.value(),
                           .relation = "mentioned_in_segment",
                           .weight = 1.0f,
                           .properties = std::string(R"({"region":"title"})")},
                    KGEdge{.srcNodeId = neighNonMatch.value(),
                           .dstNodeId = neighDocNode.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                    KGEdge{.srcNodeId = neighLowConf.value(),
                           .dstNodeId = neighDocNode.value(),
                           .relation = "primary_topic_of",
                           .weight = 1.0f},
                })
                .has_value());

    // Two seedDocs with equal score -> deterministic tie-break picks "seed_a" over "seed_b" when
    // maxSeeds=1.
    const std::vector<GraphExpansionSeedDoc> seedDocs = {
        GraphExpansionSeedDoc{
            .documentHash = "seed_b", .filePath = "/corpus/seed_b.txt", .score = 0.9f},
        GraphExpansionSeedDoc{
            .documentHash = "seed_a", .filePath = "/corpus/seed_a.txt", .score = 0.9f},
    };
    const std::vector<QueryConcept> concepts = {
        QueryConcept{.text = "dopamine receptor", .type = "protein", .confidence = 0.9f},
        QueryConcept{.text = "dopamine transporter", .type = "protein", .confidence = 0.9f},
        QueryConcept{.text = "dopamine beta", .type = "protein", .confidence = 0.9f},
        QueryConcept{.text = "dopamine lowconf", .type = "protein", .confidence = 0.9f},
        QueryConcept{.text = "dopamine", .type = "chemical", .confidence = 0.9f},
    };

    auto terms = generateGraphExpansionTermsFromDocuments(
        fixture.store, "dopamine receptor", concepts, seedDocs,
        GraphExpansionConfig{.maxTerms = 16, .maxSeeds = 1, .maxNeighbors = 8});

    CHECK(findTermScore(terms, "dopamine receptor").has_value());
    CHECK(findTermScore(terms, "dopamine").has_value());
    CHECK(findTermScore(terms, "dopamine transporter").has_value());
    CHECK(findTermScore(terms, "dopamine beta").has_value());
    CHECK_FALSE(
        findTermScore(terms, "dopamine agonist").has_value()); // seed_b truncated by maxSeeds=1
    CHECK_FALSE(findTermScore(terms, "unrelated entity").has_value());
    CHECK_FALSE(findTermScore(terms, "dopamine lowconf").has_value());

    // "dopamine" and "dopamine beta" have identical score (0.8 * 1.20 * neighborDoc.score);
    // verify lexicographical tie-breaking ("dopamine" < "dopamine beta").
    auto dopPos = std::find_if(terms.begin(), terms.end(),
                               [](const auto& t) { return t.text == "dopamine"; });
    auto dopBetaPos = std::find_if(terms.begin(), terms.end(),
                                   [](const auto& t) { return t.text == "dopamine beta"; });
    REQUIRE(dopPos != terms.end());
    REQUIRE(dopBetaPos != terms.end());
    CHECK(dopPos < dopBetaPos);

    // Verify maxTerms truncation on document expansion output
    auto top2 = generateGraphExpansionTermsFromDocuments(
        fixture.store, "dopamine receptor", concepts, seedDocs,
        GraphExpansionConfig{.maxTerms = 2, .maxSeeds = 1, .maxNeighbors = 8});
    REQUIRE(top2.size() == 2);
    CHECK(top2[0].score >= top2[1].score);
}
