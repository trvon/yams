#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/search/simeon_lexical_backend.h>

using namespace yams;
using namespace yams::metadata;
using namespace yams::search;

namespace {

std::filesystem::path tempDbPath(const char* prefix) {
    const char* t = std::getenv("YAMS_TEST_TMPDIR");
    auto base = (t && *t) ? std::filesystem::path(t) : std::filesystem::temp_directory_path();
    std::error_code ec;
    std::filesystem::create_directories(base, ec);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto p = base / (std::string(prefix) + std::to_string(ts) + ".db");
    std::filesystem::remove(p, ec);
    return p;
}

struct TempCorpus {
    std::filesystem::path dbPath;
    std::unique_ptr<ConnectionPool> pool;
    std::shared_ptr<MetadataRepository> repo;
    std::vector<std::int64_t> docIds;
};

TempCorpus makeCorpus(const std::array<std::pair<std::string_view, std::string_view>, 4>& docs) {
    TempCorpus corpus;
    corpus.dbPath = tempDbPath("search_simeon_lex_");
    ConnectionPoolConfig pcfg;
    corpus.pool = std::make_unique<ConnectionPool>(corpus.dbPath.string(), pcfg);
    REQUIRE(corpus.pool->initialize().has_value());
    corpus.repo = std::make_shared<MetadataRepository>(*corpus.pool);

    for (const auto& [hash, content] : docs) {
        DocumentInfo d;
        d.filePath = "/tmp/" + std::string(hash) + ".txt";
        d.fileName = std::string(hash) + ".txt";
        d.fileExtension = ".txt";
        d.fileSize = static_cast<int64_t>(content.size());
        d.sha256Hash = hash;
        d.mimeType = "text/plain";
        d.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        d.modifiedTime = d.createdTime;
        d.indexedTime = d.createdTime;
        auto did = corpus.repo->insertDocument(d);
        REQUIRE(did.has_value());
        corpus.docIds.push_back(did.value());

        REQUIRE(corpus.repo
                    ->indexDocumentContent(did.value(), std::string(hash), std::string(content),
                                           "text/plain")
                    .has_value());

        DocumentContent dc;
        dc.documentId = did.value();
        dc.contentText = content;
        dc.contentLength = static_cast<int64_t>(content.size());
        dc.extractionMethod = "test";
        dc.language = "en";
        REQUIRE(corpus.repo->insertContent(dc).has_value());
    }
    return corpus;
}

SearchEngineConfig makeLexicalOnlyConfig() {
    SearchEngineConfig cfg;
    cfg.textWeight = 1.0f;
    cfg.graphTextWeight = 0.0f;
    cfg.pathTreeWeight = 0.0f;
    cfg.kgWeight = 0.0f;
    cfg.vectorWeight = 0.0f;
    cfg.graphVectorWeight = 0.0f;
    cfg.entityVectorWeight = 0.0f;
    cfg.tagWeight = 0.0f;
    cfg.metadataWeight = 0.0f;
    cfg.enableParallelExecution = false;
    cfg.maxResults = 20;
    return cfg;
}

std::unique_ptr<SearchEngine> makeEngine(const TempCorpus& corpus, const SearchEngineConfig& cfg) {
    return std::make_unique<SearchEngine>(corpus.repo, nullptr, nullptr, nullptr, cfg);
}

std::unordered_set<std::string> hashSet(const std::vector<SearchResult>& rs) {
    std::unordered_set<std::string> out;
    out.reserve(rs.size());
    for (const auto& r : rs) {
        out.insert(r.document.sha256Hash);
    }
    return out;
}

bool waitReady(const SimeonLexicalBackend& backend, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (backend.ready()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    return backend.ready();
}

constexpr std::array<std::pair<std::string_view, std::string_view>, 4> kCorpus{{
    {"hash_a", "alpha beta gamma delta"},
    {"hash_b", "beta gamma epsilon"},
    {"hash_c", "omega sigma tau"},
    {"hash_d", "beta beta beta filler content"},
}};

} // namespace

TEST_CASE("SearchEngine returns lexical results without Simeon backend injected",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    auto engine = makeEngine(corpus, makeLexicalOnlyConfig());

    SearchParams params;
    params.limit = 10;
    auto result = engine->search("beta", params);
    REQUIRE(result.has_value());
    const auto& hits = result.value();
    CHECK_FALSE(hits.empty());

    const auto ids = hashSet(hits);
    CHECK(ids.count("hash_a") == 1u);
    CHECK(ids.count("hash_b") == 1u);
    CHECK(ids.count("hash_d") == 1u);
    CHECK(ids.count("hash_c") == 0u);

    for (const auto& r : hits) {
        CHECK(r.score >= 0.0);
    }
}

// Fused scores are normalised to the top hit, so the score alone cannot say whether anything
// matched. lexical_hits counts the documents a text component matched.
TEST_CASE("SearchEngine reports how many documents matched the query text",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    auto engine = makeEngine(corpus, makeLexicalOnlyConfig());
    SearchParams params;
    params.limit = 10;

    auto present = engine->searchWithResponse("beta", params);
    REQUIRE(present.has_value());
    REQUIRE(present.value().debugStats.count("lexical_hits") == 1);
    CHECK(present.value().debugStats.at("lexical_hits") == "3");

    auto absent = engine->searchWithResponse("zzqxqzzqxq", params);
    REQUIRE(absent.has_value());
    REQUIRE(absent.value().debugStats.count("lexical_hits") == 1);
    CHECK(absent.value().debugStats.at("lexical_hits") == "0");
}

TEST_CASE("SearchEngine injected with Simeon backend returns results while still building",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    auto engine = makeEngine(corpus, makeLexicalOnlyConfig());

    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    engine->setSimeonLexicalBackend(std::move(backend));

    SearchParams params;
    params.limit = 10;
    auto result = engine->search("beta", params);
    REQUIRE(result.has_value());
    CHECK_FALSE(result.value().empty());

    const auto ids = hashSet(result.value());
    CHECK(ids.count("hash_c") == 0u);
    for (const auto& r : result.value()) {
        CHECK(r.score >= 0.0);
    }
}

TEST_CASE("SearchEngine lexical status exposes details only after build publication",
          "[search][simeon][status][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    auto engine = makeEngine(corpus, makeLexicalOnlyConfig());
    engine->setSimeonLexicalBackend(
        std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{}));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    auto status = engine->getSimeonLexicalStatus();
    while (!status.ready && std::chrono::steady_clock::now() < deadline) {
        CHECK(status.configured);
        CHECK(status.docCount == 0);
        CHECK(status.conceptCount == 0);
        CHECK_FALSE(status.fragmentGeometryReady);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        status = engine->getSimeonLexicalStatus();
    }
    REQUIRE(status.ready);
    // ready_ is published before building_ clears; wait for the published status view.
    while (status.building && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        status = engine->getSimeonLexicalStatus();
    }
    REQUIRE_FALSE(status.building);
    CHECK(status.docCount == kCorpus.size());
}

TEST_CASE("SearchEngine with ready Simeon backend rescores the FTS5 candidate pool",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);

    auto baselineEngine = makeEngine(corpus, makeLexicalOnlyConfig());
    SearchParams params;
    params.limit = 10;
    auto baselineResult = baselineEngine->search("beta", params);
    REQUIRE(baselineResult.has_value());
    const auto baselineIds = hashSet(baselineResult.value());

    auto simeonEngine = makeEngine(corpus, makeLexicalOnlyConfig());
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    simeonEngine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    auto simeonResult = simeonEngine->search("beta", params);
    REQUIRE(simeonResult.has_value());
    const auto simeonIds = hashSet(simeonResult.value());

    CHECK(simeonIds == baselineIds);
    for (const auto& r : simeonResult.value()) {
        CHECK(r.score >= 0.0);
    }
}

TEST_CASE("Simeon backend can generate direct top candidates",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    SimeonLexicalBackend backend(SimeonLexicalBackend::Config{});
    REQUIRE(backend.buildAsync(corpus.repo).has_value());
    REQUIRE(waitReady(backend, std::chrono::seconds(5)));

    auto top = backend.searchTop("alpha", 3);
    REQUIRE(top.has_value());
    REQUIRE_FALSE(top.value().candidates.empty());
    CHECK(top.value().candidates.front().document_id == corpus.docIds.front());
    CHECK(top.value().candidates.front().score > 0.0F);
}

TEST_CASE("SearchEngine uses direct Simeon candidates for weak FTS queries",
          "[search][simeon][integration][catch2]") {
    auto corpus = makeCorpus(kCorpus);
    auto cfg = makeLexicalOnlyConfig();
    cfg.includeDebugInfo = true;
    cfg.enableReranking = false;
    cfg.weakQueryMinTextHits = 3;
    cfg.simeonTextWeight = 1.0F;

    auto engine = makeEngine(corpus, cfg);
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    engine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    SearchParams params;
    params.limit = 10;
    auto response = engine->searchWithResponse("alph", params);
    REQUIRE(response.has_value());

    const auto& debug = response.value().debugStats;
    REQUIRE(debug.contains("simeon_direct_raw_hit_count"));
    REQUIRE(debug.contains("simeon_direct_added_count"));
    CHECK(std::stoull(debug.at("simeon_direct_raw_hit_count")) > 0u);
    CHECK(std::stoull(debug.at("simeon_direct_added_count")) > 0u);

    const auto ids = hashSet(response.value().results);
    CHECK(ids.count("hash_a") == 1u);
}

TEST_CASE("SearchEngine surfaces simeon lexical timing and cache statistics",
          "[search][simeon][integration][catch2][instrumentation]") {
    auto corpus = makeCorpus(kCorpus);

    auto cfg = makeLexicalOnlyConfig();
    cfg.includeComponentTiming = true;
    auto engine = makeEngine(corpus, cfg);
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    engine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    SearchParams params;
    params.limit = 10;
    auto response = engine->searchWithResponse("beta", params);
    REQUIRE(response.has_value());
    CHECK(
        response.value().componentTimingMicros.contains(std::string(kSimeonLexicalScoreTimingKey)));

    const auto& stats = engine->getStatistics();
    CHECK(stats.simeonLexicalScoreCalls.load() >= 1);
    CHECK(stats.simeonLexicalScoreMicros.load() >= 1);

    auto cfgNoTiming = makeLexicalOnlyConfig();
    cfgNoTiming.includeComponentTiming = false;
    auto plainEngine = makeEngine(corpus, cfgNoTiming);
    auto plainBackend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* plainBackendRaw = plainBackend.get();
    plainEngine->setSimeonLexicalBackend(std::move(plainBackend));
    REQUIRE(waitReady(*plainBackendRaw, std::chrono::seconds(5)));

    auto plainResponse = plainEngine->searchWithResponse("beta", params);
    REQUIRE(plainResponse.has_value());
    CHECK_FALSE(plainResponse.value().componentTimingMicros.contains(
        std::string(kSimeonLexicalScoreTimingKey)));
}

TEST_CASE("SearchEngine fills underfilled lexical pools via Simeon and skips aggressive FTS5",
          "[search][simeon][integration][catch2]") {
    constexpr std::array<std::pair<std::string_view, std::string_view>, 4> kThreeAlphaCorpus{{
        {"hash_a", "alpha protocol spec one"},
        {"hash_b", "alpha protocol spec two"},
        {"hash_c", "alpha protocol spec three"},
        {"hash_d", "gamma unrelated entry"},
    }};
    auto corpus = makeCorpus(kThreeAlphaCorpus);
    auto cfg = makeLexicalOnlyConfig();
    cfg.includeDebugInfo = true;
    cfg.enableReranking = false;
    cfg.weakQueryMinTextHits = 1; // 3 FTS hits is NOT weak, but IS underfilled (< limit=10)
    cfg.textMaxResults = 10;
    cfg.simeonTextWeight = 1.0F;

    auto engine = makeEngine(corpus, cfg);
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    engine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    SearchParams params;
    params.limit = 10;
    // "alpha" matches 3 docs in FTS5 (>= weakQueryMinTextHits=1, < limit=10), so underfilled
    // pool triggers direct Simeon lexical fill and skips aggressive FTS5 fallback clauses.
    auto response = engine->searchWithResponse("alpha", params);
    REQUIRE(response.has_value());

    const auto& debug = response.value().debugStats;
    REQUIRE(debug.contains("simeon_direct_raw_hit_count"));
    CHECK(std::stoull(debug.at("simeon_direct_raw_hit_count")) >= 3u);
    if (auto it = debug.find("aggressive_fts_clause_count"); it != debug.end()) {
        CHECK(std::stoull(it->second) == 0u);
    }
    const auto ids = hashSet(response.value().results);
    CHECK(ids.count("hash_a") == 1u);
    CHECK(ids.count("hash_b") == 1u);
    CHECK(ids.count("hash_c") == 1u);
}

TEST_CASE("SearchEngine prose query fuses FTS5 NL-OR text and full-corpus SimeonText independently",
          "[search][simeon][integration][catch2]") {
    // No single document contains all query terms ("who should be careful about curcumin"),
    // so strict implicit-AND FTS5 returns 0 hits while FTS5 NL-OR matches hash_a and hash_b.
    // With textMaxResults=2, FTS5 NL-OR fills its page completely (baseFtsHitCount == limit),
    // yet corpus-wide direct SimeonText must STILL run using its own dedupe set and skip
    // redundant SimeonText self-reranking in lexical_rerank.
    constexpr std::array<std::pair<std::string_view, std::string_view>, 4> kProseCorpus{{
        {"hash_a", "curcumin safety careful patients taking anticoagulants"},
        {"hash_b", "curcumin turmeric spice recipe"},
        {"hash_c", "unrelated cardiovascular exercise study"},
        {"hash_d", "unrelated sleep metabolism trial"},
    }};
    auto corpus = makeCorpus(kProseCorpus);
    auto cfg = makeLexicalOnlyConfig();
    cfg.includeDebugInfo = true;
    cfg.enableReranking = false;
    cfg.textWeight = 0.60F;
    cfg.simeonTextWeight = 0.40F;
    cfg.textMaxResults = 2;

    auto engine = makeEngine(corpus, cfg);
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    engine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    SearchParams params;
    params.limit = 4;
    auto response = engine->searchWithResponse("Who should be careful about curcumin", params);
    REQUIRE(response.has_value());
    REQUIRE_FALSE(response.value().results.empty());

    // hash_a has both "curcumin" and "careful" -> must rank #1 via FTS5 NL-OR + SimeonText.
    CHECK(response.value().results.front().document.sha256Hash == "hash_a");

    // Both FTS5 text (keywordScore > 0) AND corpus-wide direct SimeonText (graphTextScore > 0
    // and >=2 direct hits, proving FTS5 seenHashes did not suppress SimeonText) must contribute,
    // even though FTS5 NL-OR filled its 2-doc page.
    CHECK(response.value().results.front().keywordScore > 0.0);
    CHECK(response.value().results.front().graphTextScore.value_or(0.0) > 0.0);
    const auto& debug = response.value().debugStats;
    REQUIRE(debug.contains("simeon_direct_raw_hit_count"));
    CHECK(std::stoull(debug.at("simeon_direct_raw_hit_count")) >= 2u);
    REQUIRE(debug.contains("simeon_direct_added_count"));
    CHECK(std::stoull(debug.at("simeon_direct_added_count")) >= 2u);

    // Redundant SimeonText self-rerank must be explicitly skipped when SimeonText contributed to
    // fusion and neither staticEmbedding nor an explicit lexicalRerank setting is configured.
    REQUIRE(debug.contains("lexical_rerank_applied"));
    CHECK(debug.at("lexical_rerank_applied") == "0");
    REQUIRE(debug.contains("lexical_rerank_skip_reason"));
    CHECK(debug.at("lexical_rerank_skip_reason") == "redundant_simeon_lexical");

    // Explicit lexicalRerankDepthOverride must still run lexical_rerank when requested.
    auto overrideCfg = cfg;
    overrideCfg.lexicalRerankDepth = 4;
    overrideCfg.lexicalRerankDepthOverride = 4;
    auto overrideEngine = makeEngine(corpus, overrideCfg);
    auto overrideBackend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* overrideBackendRaw = overrideBackend.get();
    overrideEngine->setSimeonLexicalBackend(std::move(overrideBackend));
    REQUIRE(waitReady(*overrideBackendRaw, std::chrono::seconds(5)));

    auto overrideResponse =
        overrideEngine->searchWithResponse("Who should be careful about curcumin", params);
    REQUIRE(overrideResponse.has_value());
    REQUIRE(overrideResponse.value().debugStats.contains("lexical_rerank_applied"));
    CHECK(overrideResponse.value().debugStats.at("lexical_rerank_applied") == "1");
}

TEST_CASE("SearchEngine underfilled lexical fallback works cleanly when simeonTextWeight is 0",
          "[search][simeon][integration][catch2]") {
    constexpr std::array<std::pair<std::string_view, std::string_view>, 4> kZeroWeightCorpus{{
        {"hash_a", "alpha protocol spec one"},
        {"hash_b", "alpha protocol spec two"},
        {"hash_c", "alphabetic protocol entry"},
        {"hash_d", "gamma unrelated entry"},
    }};
    auto corpus = makeCorpus(kZeroWeightCorpus);
    auto cfg = makeLexicalOnlyConfig();
    cfg.includeDebugInfo = true;
    cfg.enableReranking = false;
    cfg.textWeight = 1.0F;
    cfg.simeonTextWeight = 0.0F;
    cfg.textMaxResults = 10;

    auto engine = makeEngine(corpus, cfg);
    auto backend = std::make_unique<SimeonLexicalBackend>(SimeonLexicalBackend::Config{});
    auto* backendRaw = backend.get();
    engine->setSimeonLexicalBackend(std::move(backend));
    REQUIRE(waitReady(*backendRaw, std::chrono::seconds(5)));

    SearchParams params;
    params.limit = 10;
    auto response = engine->searchWithResponse("alpha", params);
    REQUIRE(response.has_value());
    const auto ids = hashSet(response.value().results);
    CHECK(ids.count("hash_a") == 1u);
    CHECK(ids.count("hash_b") == 1u);
    REQUIRE(response.value().debugStats.contains("simeon_direct_raw_hit_count"));
    CHECK(std::stoull(response.value().debugStats.at("simeon_direct_raw_hit_count")) >= 2u);
}
