// Catch2 unit tests for VectorDatabase edge cases, error paths, lifecycle,
// persistence/reconciliation, search modes, and entity vector operations.

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

#include <yams/config/config_helpers.h>
#include <yams/vector/vector_database.h>

using namespace yams::vector;
using Catch::Approx;
using Catch::Matchers::ContainsSubstring;

// Catch2 comparison macros trigger false-positive chained-comparison diagnostics in this file.
// NOLINTBEGIN(bugprone-chained-comparison)

namespace {

struct TempDir {
    std::filesystem::path path;

    explicit TempDir(const std::string& prefix) {
        auto base = std::filesystem::temp_directory_path();
        auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        path = base / (prefix + "_" + std::to_string(stamp));
        std::filesystem::create_directories(path);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }

    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
};

struct VectorDbEdgeFixture {
    VectorDbEdgeFixture() {
        if (yams::config::read_env_bool("YAMS_SQLITE_VEC_SKIP_INIT").valueOr(false)) {
            skipReason = "Skipping vector DB test (YAMS_SQLITE_VEC_SKIP_INIT=1)";
        }
        if (yams::config::read_env_bool("YAMS_DISABLE_VECTORS").valueOr(false)) {
            skipReason = "Skipping vector DB test (YAMS_DISABLE_VECTORS=1)";
        }
    }

    void skipIfNeeded() const {
        if (!skipReason.empty()) {
            SKIP(skipReason);
        }
    }

    static VectorDatabaseConfig
    makeInMemoryConfig(size_t dim = 4, VectorSearchEngine engine = VectorSearchEngine::ExactScan) {
        VectorDatabaseConfig cfg;
        cfg.database_path = ":memory:";
        cfg.embedding_dim = dim;
        cfg.create_if_missing = true;
        cfg.use_in_memory = true;
        cfg.search_engine = engine;
        return cfg;
    }

    static VectorRecord makeRecord(std::string chunkId, std::string docHash,
                                   std::vector<float> embedding, std::string content = "sample",
                                   EmbeddingLevel level = EmbeddingLevel::CHUNK) {
        VectorRecord rec;
        rec.chunk_id = std::move(chunkId);
        rec.document_hash = std::move(docHash);
        rec.embedding = std::move(embedding);
        rec.embedding_dim = rec.embedding.size();
        rec.content = std::move(content);
        rec.start_offset = 0;
        rec.end_offset = rec.content.size();
        rec.level = level;
        rec.model_id = "test-model";
        rec.model_version = "v1";
        rec.embedding_version = 1;
        rec.created_at = std::chrono::system_clock::now();
        rec.embedded_at = rec.created_at;
        return rec;
    }

    static EntityVectorRecord makeEntity(std::string nodeKey, std::string docHash,
                                         EntityEmbeddingType type, std::vector<float> embedding,
                                         std::string content = "entity content",
                                         std::string nodeType = "function") {
        EntityVectorRecord rec(std::move(nodeKey), type, std::move(embedding), std::move(content));
        rec.document_hash = std::move(docHash);
        rec.node_type = std::move(nodeType);
        rec.qualified_name = "ns::" + rec.node_key;
        rec.file_path = "src/example.cpp";
        rec.model_id = "entity-model";
        rec.model_version = "v1";
        return rec;
    }

    std::string skipReason;
};

} // namespace

// =============================================================================
// Static & Utility Functions (No DB Required)
// =============================================================================

TEST_CASE("VectorDatabase static validation and cosine similarity utilities",
          "[vector][vectordb][utils][catch2]") {
    SECTION("isValidEmbedding checks dimension and finiteness") {
        CHECK(VectorDatabase::isValidEmbedding({1.0f, -2.5f, 0.0f, 3.0f}, 4));
        CHECK(VectorDatabase::isValidEmbedding({}, 0));
        CHECK_FALSE(VectorDatabase::isValidEmbedding({1.0f, 2.0f}, 4));
        CHECK_FALSE(VectorDatabase::isValidEmbedding({1.0f, 2.0f, 3.0f, 4.0f}, 3));
        CHECK_FALSE(VectorDatabase::isValidEmbedding(
            {1.0f, std::numeric_limits<float>::quiet_NaN(), 0.0f, 0.0f}, 4));
        CHECK_FALSE(VectorDatabase::isValidEmbedding(
            {1.0f, std::numeric_limits<float>::infinity(), 0.0f, 0.0f}, 4));
        CHECK_FALSE(VectorDatabase::isValidEmbedding(
            {1.0f, -std::numeric_limits<float>::infinity(), 0.0f, 0.0f}, 4));
    }

    SECTION("computeCosineSimilarity covers parallel, orthogonal, opposite, zero, and mismatch") {
        CHECK(VectorDatabase::computeCosineSimilarity({1.0f, 0.0f, 0.0f}, {1.0f, 0.0f, 0.0f}) ==
              Approx(1.0).margin(1e-6));
        CHECK(VectorDatabase::computeCosineSimilarity({1.0f, 0.0f, 0.0f}, {0.0f, 1.0f, 0.0f}) ==
              Approx(0.0).margin(1e-6));
        CHECK(VectorDatabase::computeCosineSimilarity({1.0f, 0.0f, 0.0f}, {-1.0f, 0.0f, 0.0f}) ==
              Approx(-1.0).margin(1e-6));
        CHECK(VectorDatabase::computeCosineSimilarity({0.0f, 0.0f, 0.0f}, {1.0f, 0.0f, 0.0f}) ==
              Approx(0.0).margin(1e-6));
        CHECK(VectorDatabase::computeCosineSimilarity({1.0f, 0.0f}, {1.0f, 0.0f, 0.0f}) ==
              Approx(0.0).margin(1e-6));
    }

    SECTION("utils::normalizeVector normalizes non-zero vectors and preserves zero/empty vectors") {
        auto unit = utils::normalizeVector({3.0f, 4.0f});
        REQUIRE(unit.size() == 2);
        CHECK(unit[0] == Approx(0.6f).margin(1e-5f));
        CHECK(unit[1] == Approx(0.8f).margin(1e-5f));

        auto zero = utils::normalizeVector({0.0f, 0.0f, 0.0f});
        REQUIRE(zero.size() == 3);
        CHECK(zero[0] == 0.0f);
        CHECK(zero[1] == 0.0f);
        CHECK(zero[2] == 0.0f);

        auto empty = utils::normalizeVector({});
        CHECK(empty.empty());
    }

    SECTION("utils::generateChunkId formats deterministic zero-padded chunk IDs") {
        CHECK(utils::generateChunkId("abc123", 0) == "abc123_chunk_000000");
        CHECK(utils::generateChunkId("abc123", 42) == "abc123_chunk_000042");
        CHECK(utils::generateChunkId("doc", 1234567) == "doc_chunk_1234567");
    }

    SECTION("utils::validateVectorRecord enforces required fields, embedding, and offsets") {
        VectorRecord valid;
        valid.chunk_id = "c1";
        valid.document_hash = "d1";
        valid.embedding = {1.0f, 0.0f, 0.0f, 0.0f};
        valid.start_offset = 10;
        valid.end_offset = 20;
        CHECK(utils::validateVectorRecord(valid, 4));

        // end_offset == 0 is allowed even when start_offset > 0
        VectorRecord zeroEnd = valid;
        zeroEnd.start_offset = 50;
        zeroEnd.end_offset = 0;
        CHECK(utils::validateVectorRecord(zeroEnd, 4));

        // start_offset == end_offset is allowed
        VectorRecord equalOffsets = valid;
        equalOffsets.start_offset = 15;
        equalOffsets.end_offset = 15;
        CHECK(utils::validateVectorRecord(equalOffsets, 4));

        // start_offset > end_offset with non-zero end_offset is rejected
        VectorRecord invertedOffsets = valid;
        invertedOffsets.start_offset = 30;
        invertedOffsets.end_offset = 10;
        CHECK_FALSE(utils::validateVectorRecord(invertedOffsets, 4));

        // Empty chunk_id / document_hash rejected
        VectorRecord emptyChunk = valid;
        emptyChunk.chunk_id.clear();
        CHECK_FALSE(utils::validateVectorRecord(emptyChunk, 4));

        VectorRecord emptyDoc = valid;
        emptyDoc.document_hash.clear();
        CHECK_FALSE(utils::validateVectorRecord(emptyDoc, 4));

        // Bad embedding rejected
        VectorRecord badDim = valid;
        badDim.embedding = {1.0f, 2.0f};
        CHECK_FALSE(utils::validateVectorRecord(badDim, 4));

        VectorRecord nanEmb = valid;
        nanEmb.embedding[2] = std::numeric_limits<float>::quiet_NaN();
        CHECK_FALSE(utils::validateVectorRecord(nanEmb, 4));
    }
}

// =============================================================================
// Uninitialized / Closed State Error Paths
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase uninitialized operations return structured NotInitialized errors",
                 "[vector][vectordb][uninitialized][catch2]") {
    skipIfNeeded();

    VectorDatabase db(makeInMemoryConfig(4));
    REQUIRE_FALSE(db.isInitialized());
    CHECK_FALSE(db.hasError());
    CHECK(db.getEmbeddingDim() == 4);
    CHECK(db.getConfig().embedding_dim == 4);

    auto rec = makeRecord("c1", "d1", {1.0f, 0.0f, 0.0f, 0.0f});
    auto ent = makeEntity("node_1", "d1", EntityEmbeddingType::SIGNATURE, {1.0f, 0.0f, 0.0f, 0.0f});

    // Empty batch inserts short-circuit to success even before initialization
    CHECK(db.insertVectorsBatch({}));
    CHECK(db.insertVectorsBatchChecked({}).has_value());
    CHECK(db.insertEntityVectorsBatch({}).has_value());

    // Non-empty write operations fail before initialization
    CHECK_FALSE(db.insertVector(rec));
    CHECK(db.hasError());
    CHECK_THAT(db.getLastError(), ContainsSubstring("not initialized"));
    CHECK_FALSE(db.insertVectorChecked(rec).has_value());
    CHECK_FALSE(db.insertVectorsBatch({rec}));
    CHECK_FALSE(db.insertVectorsBatchChecked({rec}).has_value());
    CHECK_FALSE(db.updateVector("c1", rec));
    CHECK_FALSE(db.updateVectorChecked("c1", rec).has_value());
    CHECK_FALSE(db.deleteVector("c1"));
    CHECK_FALSE(db.deleteVectorChecked("c1").has_value());
    CHECK_FALSE(db.deleteVectorsByDocument("d1"));
    CHECK_FALSE(db.deleteVectorsByDocumentChecked("d1").has_value());

    // Search operations fail with NotInitialized
    auto searchRes = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f});
    REQUIRE_FALSE(searchRes.has_value());
    CHECK(searchRes.error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.searchSimilar({1.0f, 0.0f, 0.0f, 0.0f}).empty());

    auto batchSearchRes = db.searchSimilarBatchChecked({{1.0f, 0.0f, 0.0f, 0.0f}});
    REQUIRE_FALSE(batchSearchRes.has_value());
    CHECK(batchSearchRes.error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.searchSimilarBatch({{1.0f, 0.0f, 0.0f, 0.0f}}).empty());

    // Read/query helpers on uninitialized DB
    CHECK(db.getVectorsBatch({"c1"}).empty());
    auto pageRes = db.getVectorsPage("", "", 10);
    REQUIRE_FALSE(pageRes.has_value());
    CHECK(pageRes.error().code == yams::ErrorCode::NotInitialized);

    auto hasEmbRes = db.hasEmbeddingChecked("d1");
    REQUIRE_FALSE(hasEmbRes.has_value());
    CHECK(hasEmbRes.error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.hasEmbedding("d1"));

    auto hashesRes = db.getEmbeddedDocumentHashesChecked();
    REQUIRE_FALSE(hashesRes.has_value());
    CHECK(hashesRes.error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.getEmbeddedDocumentHashes().empty());

    // Maintenance / index / bulk / WAL / memory / orphan APIs
    auto uninitStats = db.getStats();
    CHECK(uninitStats.total_vectors == 0);
    CHECK(uninitStats.total_documents == 0);
    CHECK(uninitStats.index_size_bytes == 0);

    auto orphanRes = db.cleanupOrphanRows();
    REQUIRE_FALSE(orphanRes.has_value());
    CHECK(orphanRes.error().code == yams::ErrorCode::NotInitialized);

    CHECK_FALSE(db.buildIndex());
    CHECK(db.buildIndexChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.prepareSearchIndex());
    CHECK(db.prepareSearchIndexChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.hasReusablePersistedSearchIndex());
    CHECK_FALSE(db.optimizeIndex());
    CHECK(db.optimizeIndexChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.persistIndex());
    CHECK(db.persistIndexChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.beginBulkLoad());
    CHECK(db.beginBulkLoadChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.finalizeBulkLoad());
    CHECK(db.finalizeBulkLoadChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.checkpointWal().error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.releaseIdleMemory());

    // Lifecycle queries before init
    CHECK(db.getStaleEmbeddings("m", "v1").error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.getEmbeddingsByVersion("v1", 10).error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.markAsStale("c1").error().code == yams::ErrorCode::NotInitialized);

    // Entity vector operations before init
    CHECK(db.insertEntityVector(ent).error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.insertEntityVectorsBatch({ent}).error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.updateEntityVector("node_1", EntityEmbeddingType::SIGNATURE, ent).error().code ==
          yams::ErrorCode::NotInitialized);
    CHECK(db.deleteEntityVectorsByNode("node_1").error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.deleteEntityVectorsByDocument("d1").error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.searchEntitiesChecked({1.0f, 0.0f, 0.0f, 0.0f}).error().code ==
          yams::ErrorCode::NotInitialized);
    CHECK(db.searchEntities({1.0f, 0.0f, 0.0f, 0.0f}).empty());
    CHECK(db.getEntityVectorsByNodeChecked("node_1").error().code ==
          yams::ErrorCode::NotInitialized);
    CHECK(db.getEntityVectorsByNode("node_1").empty());
    CHECK(db.getEntityVectorsByDocumentChecked("d1").error().code ==
          yams::ErrorCode::NotInitialized);
    CHECK(db.getEntityVectorsByDocument("d1").empty());
    CHECK(db.hasEntityEmbeddingChecked("node_1").error().code == yams::ErrorCode::NotInitialized);
    CHECK_FALSE(db.hasEntityEmbedding("node_1"));
    CHECK(db.getEntityVectorCountChecked().error().code == yams::ErrorCode::NotInitialized);
    CHECK(db.getEntityVectorCount() == 0);
    CHECK(db.markEntityAsStale("node_1").error().code == yams::ErrorCode::NotInitialized);
}

// =============================================================================
// Initialization, Lifecycle, Move Semantics, and Schema Reconciliation
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase initialization edge cases, create_if_missing, and move semantics",
                 "[vector][vectordb][lifecycle][catch2]") {
    skipIfNeeded();

    SECTION("create_if_missing=false fails when file does not exist") {
        TempDir dir("yams_vdb_missing");
        VectorDatabaseConfig cfg;
        cfg.database_path = (dir.path / "nonexistent.db").string();
        cfg.embedding_dim = 4;
        cfg.create_if_missing = false;
        cfg.use_in_memory = false;

        VectorDatabase db(cfg);
        auto res = db.initializeChecked();
        REQUIRE_FALSE(res.has_value());
        CHECK(db.hasError());
        CHECK_THAT(db.getLastError(), ContainsSubstring("create_if_missing=false"));
        CHECK_FALSE(std::filesystem::exists(cfg.database_path));
    }

    SECTION("create_if_missing=false fails when file exists without vector tables") {
        TempDir dir("yams_vdb_notables");
        auto dbPath = dir.path / "empty.db";
        {
            std::ofstream out(dbPath);
        }

        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath.string();
        cfg.embedding_dim = 4;
        cfg.create_if_missing = false;
        cfg.use_in_memory = false;

        VectorDatabase db(cfg);
        CHECK_FALSE(db.initialize());
        CHECK(db.hasError());
        CHECK_THAT(db.getLastError(), ContainsSubstring("create_if_missing=false"));
    }

    SECTION("double initialize, table helpers, dropTable, move, and reopen") {
        VectorDatabase db1(makeInMemoryConfig(4));
        REQUIRE(db1.initialize());
        REQUIRE(db1.initialize()); // idempotent
        CHECK(db1.tableExists());
        CHECK(db1.createTable());
        CHECK(db1.createTableChecked().has_value());

        auto ent =
            makeEntity("node_m1", "d1", EntityEmbeddingType::SIGNATURE, {1.0f, 0.0f, 0.0f, 0.0f});
        REQUIRE(db1.insertVector(makeRecord("m1", "d1", {1.0f, 0.0f, 0.0f, 0.0f})));
        REQUIRE(db1.insertEntityVector(ent).has_value());
        db1.dropTable(); // intentional safety no-op, preserves schema

        // Move construct and move assign
        VectorDatabase db2(std::move(db1));
        CHECK(db2.isInitialized());
        CHECK(db2.getVector("m1").has_value());

        VectorDatabase db3(makeInMemoryConfig(4));
        db3 = std::move(db2);
        CHECK(db3.isInitialized());
        CHECK(db3.getVector("m1").has_value());
        CHECK(db3.hasEntityEmbedding("node_m1"));

        db3.close();
        CHECK_FALSE(db3.isInitialized());

        // Post-close search error and empty-result paths
        const std::vector<float> query{1.0f, 0.0f, 0.0f, 0.0f};
        auto closedSearchRes = db3.searchSimilarChecked(query);
        REQUIRE_FALSE(closedSearchRes.has_value());
        CHECK(closedSearchRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.searchSimilar(query).empty());
        CHECK(db3.search(query).empty());
        CHECK(db3.searchSimilarToDocument("d1").empty());

        auto closedBatchSearchRes = db3.searchSimilarBatchChecked({query});
        REQUIRE_FALSE(closedBatchSearchRes.has_value());
        CHECK(closedBatchSearchRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.searchSimilarBatch({query}).empty());

        // Post-close pagination and read paths
        auto closedPageRes = db3.getVectorsPage("", "", 10);
        REQUIRE_FALSE(closedPageRes.has_value());
        CHECK(closedPageRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK_FALSE(db3.getVector("m1").has_value());
        CHECK(db3.getVectorsBatch({"m1"}).empty());
        CHECK(db3.getVectorsByDocument("d1").empty());
        CHECK(db3.getDocumentLevelVectorsAll().empty());

        auto closedHasEmbRes = db3.hasEmbeddingChecked("d1");
        REQUIRE_FALSE(closedHasEmbRes.has_value());
        CHECK(closedHasEmbRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK_FALSE(db3.hasEmbedding("d1"));

        auto closedHashesRes = db3.getEmbeddedDocumentHashesChecked();
        REQUIRE_FALSE(closedHashesRes.has_value());
        CHECK(closedHashesRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.getEmbeddedDocumentHashes().empty());

        // Post-close entity error and empty-result paths
        auto closedInsertEntRes = db3.insertEntityVector(ent);
        REQUIRE_FALSE(closedInsertEntRes.has_value());
        CHECK(closedInsertEntRes.error().code == yams::ErrorCode::NotInitialized);

        auto closedUpdateEntRes =
            db3.updateEntityVector("node_m1", EntityEmbeddingType::SIGNATURE, ent);
        REQUIRE_FALSE(closedUpdateEntRes.has_value());
        CHECK(closedUpdateEntRes.error().code == yams::ErrorCode::NotInitialized);

        auto closedDeleteNodeRes = db3.deleteEntityVectorsByNode("node_m1");
        REQUIRE_FALSE(closedDeleteNodeRes.has_value());
        CHECK(closedDeleteNodeRes.error().code == yams::ErrorCode::NotInitialized);

        auto closedDeleteDocRes = db3.deleteEntityVectorsByDocument("d1");
        REQUIRE_FALSE(closedDeleteDocRes.has_value());
        CHECK(closedDeleteDocRes.error().code == yams::ErrorCode::NotInitialized);

        auto closedMarkStaleRes = db3.markEntityAsStale("node_m1");
        REQUIRE_FALSE(closedMarkStaleRes.has_value());
        CHECK(closedMarkStaleRes.error().code == yams::ErrorCode::NotInitialized);

        auto closedSearchEntRes = db3.searchEntitiesChecked(query);
        REQUIRE_FALSE(closedSearchEntRes.has_value());
        CHECK(closedSearchEntRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.searchEntities(query).empty());

        auto closedNodeEntRes = db3.getEntityVectorsByNodeChecked("node_m1");
        REQUIRE_FALSE(closedNodeEntRes.has_value());
        CHECK(closedNodeEntRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.getEntityVectorsByNode("node_m1").empty());

        auto closedDocEntRes = db3.getEntityVectorsByDocumentChecked("d1");
        REQUIRE_FALSE(closedDocEntRes.has_value());
        CHECK(closedDocEntRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.getEntityVectorsByDocument("d1").empty());

        auto closedHasEntRes = db3.hasEntityEmbeddingChecked("node_m1");
        REQUIRE_FALSE(closedHasEntRes.has_value());
        CHECK(closedHasEntRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK_FALSE(db3.hasEntityEmbedding("node_m1"));

        auto closedEntCountRes = db3.getEntityVectorCountChecked();
        REQUIRE_FALSE(closedEntCountRes.has_value());
        CHECK(closedEntCountRes.error().code == yams::ErrorCode::NotInitialized);
        CHECK(db3.getEntityVectorCount() == 0);

        REQUIRE(db3.initialize());
        CHECK(db3.isInitialized());
    }
}

TEST_CASE_METHOD(
    VectorDbEdgeFixture,
    "VectorDatabase persisted dimension reconciliation, sentinel adoption, and counter",
    "[vector][vectordb][persistence][catch2]") {
    skipIfNeeded();

    SECTION("sentinel file adopts stored dimension on reopen") {
        TempDir dir("yams_vdb_sentinel");
        auto dbPath = dir.path / "vectors.db";

        {
            VectorDatabaseConfig cfg;
            cfg.database_path = dbPath.string();
            cfg.embedding_dim = 4;
            cfg.create_if_missing = true;
            VectorDatabase db(cfg);
            REQUIRE(db.initialize());
            REQUIRE(db.insertVector(makeRecord("s1", "doc1", {1.0f, 0.0f, 0.0f, 0.0f})));
            REQUIRE(db.checkpointWal().has_value());
        }

        // Write vectors_sentinel.json matching stored dim=4
        {
            std::ofstream out(dir.path / "vectors_sentinel.json");
            out << R"({"embedding_dim": 4})";
        }

        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath.string();
        cfg.embedding_dim = 8; // differs from stored 4
        cfg.create_if_missing = true;
        VectorDatabase db(cfg);
        REQUIRE(db.initialize());
        CHECK(db.getEmbeddingDim() == 4);

        // initializeCounter loads persisted count once and is idempotent
        CHECK(db.getVectorCount() == 0);
        db.initializeCounter();
        CHECK(db.getVectorCount() == 1);
        REQUIRE(db.insertVector(makeRecord("s2", "doc2", {0.0f, 1.0f, 0.0f, 0.0f})));
        CHECK(db.getVectorCount() == 2);
        db.initializeCounter(); // no-op second call
        CHECK(db.getVectorCount() == 2);
    }

    SECTION("empty DB autofixes schema dimension when reopened with new dimension") {
        TempDir dir("yams_vdb_autofix");
        auto dbPath = dir.path / "vectors.db";

        {
            VectorDatabaseConfig cfg;
            cfg.database_path = dbPath.string();
            cfg.embedding_dim = 4;
            cfg.create_if_missing = true;
            VectorDatabase db(cfg);
            REQUIRE(db.initialize());
        }

        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath.string();
        cfg.embedding_dim = 8;
        cfg.create_if_missing = true;
        VectorDatabase db(cfg);
        REQUIRE(db.initialize());
        CHECK(db.getEmbeddingDim() == 8);
        REQUIRE(db.insertVector(
            makeRecord("af1", "doc_af", {1.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f})));
        CHECK(db.getVector("af1").has_value());
    }

    SECTION("corrupt sentinel JSON is ignored gracefully on reopen") {
        TempDir dir("yams_vdb_bad_sentinel");
        auto dbPath = dir.path / "vectors.db";

        {
            VectorDatabaseConfig cfg;
            cfg.database_path = dbPath.string();
            cfg.embedding_dim = 4;
            cfg.create_if_missing = true;
            VectorDatabase db(cfg);
            REQUIRE(db.initialize());
            REQUIRE(db.insertVector(makeRecord("bs1", "doc_bs", {1.0f, 0.0f, 0.0f, 0.0f})));
        }

        {
            std::ofstream out(dir.path / "vectors_sentinel.json");
            out << "{not valid json";
        }

        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath.string();
        cfg.embedding_dim = 8;
        cfg.create_if_missing = true;
        VectorDatabase db(cfg);
        REQUIRE(db.initialize());
        // Corrupt sentinel is ignored; configured dim remains 8 until reconciled
        CHECK(db.getEmbeddingDim() == 8);
    }

    SECTION("non-empty DB batch insert reconciles config dimension and re-validates batch") {
        TempDir dir("yams_vdb_reconcile");
        auto dbPath = dir.path / "vectors.db";

        {
            VectorDatabaseConfig cfg;
            cfg.database_path = dbPath.string();
            cfg.embedding_dim = 4;
            cfg.create_if_missing = true;
            VectorDatabase db(cfg);
            REQUIRE(db.initialize());
            REQUIRE(db.insertVector(makeRecord("r0", "doc0", {1.0f, 0.0f, 0.0f, 0.0f})));
        }

        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath.string();
        cfg.embedding_dim = 8; // mismatched with non-empty stored dim=4
        cfg.create_if_missing = true;
        VectorDatabase db(cfg);
        REQUIRE(db.initialize());
        CHECK(db.getEmbeddingDim() == 8);

        // Batch containing a 4-dim record triggers reconciliation to stored dim=4,
        // then re-validation catches the second record's invalid 6-dim embedding.
        auto r1 = makeRecord("r1", "doc1", {0.0f, 1.0f, 0.0f, 0.0f});
        auto rBad = makeRecord("rbad", "doc1", {1.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f});
        CHECK_FALSE(db.insertVectorsBatch({r1, rBad}));
        CHECK(db.hasError());
        CHECK_THAT(db.getLastError(), ContainsSubstring("expected_dim=4"));
        CHECK(db.getEmbeddingDim() == 4);

        // Now a valid 4-dim batch succeeds
        auto r2 = makeRecord("r2", "doc2", {0.0f, 0.0f, 1.0f, 0.0f});
        REQUIRE(db.insertVectorsBatch({r1, r2}));
        CHECK(db.getVector("r1").has_value());
        CHECK(db.getVector("r2").has_value());
    }
}

// =============================================================================
// CRUD Validation, Retrieval, Pagination, and Document-Level Streaming
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase CRUD validation, counter saturation, pagination, and streaming",
                 "[vector][vectordb][crud][catch2]") {
    skipIfNeeded();

    VectorDatabase db(makeInMemoryConfig(4));
    REQUIRE(db.initialize());

    // Deleting on empty DB does not underflow cached counter
    CHECK(db.deleteVector("does_not_exist"));
    CHECK(db.getVectorCount() == 0);
    CHECK(db.deleteVectorsByDocument("missing_doc"));
    CHECK(db.getVectorCount() == 0);

    // Invalid update rejected
    auto badRec =
        makeRecord("c1", "d1", {1.0f, std::numeric_limits<float>::quiet_NaN(), 0.0f, 0.0f});
    CHECK_FALSE(db.updateVector("c1", badRec));
    CHECK(db.hasError());

    // Insert mix of CHUNK and DOCUMENT level vectors across multiple docs
    std::vector<VectorRecord> batch = {
        makeRecord("d1_c0", "doc_1", {1.0f, 0.0f, 0.0f, 0.0f}, "d1 chunk 0", EmbeddingLevel::CHUNK),
        makeRecord("d1_c1", "doc_1", {0.9f, 0.1f, 0.0f, 0.0f}, "d1 chunk 1", EmbeddingLevel::CHUNK),
        makeRecord("d1_doc", "doc_1", {0.95f, 0.05f, 0.0f, 0.0f}, "d1 doc",
                   EmbeddingLevel::DOCUMENT),
        makeRecord("d2_doc", "doc_2", {0.0f, 1.0f, 0.0f, 0.0f}, "d2 doc", EmbeddingLevel::DOCUMENT),
        makeRecord("d3_c0", "doc_3", {0.0f, 0.0f, 1.0f, 0.0f}, "d3 chunk 0", EmbeddingLevel::CHUNK),
    };
    REQUIRE(db.insertVectorsBatch(batch));
    CHECK(db.getVectorCount() == 5);

    // getVector miss
    CHECK_FALSE(db.getVector("nonexistent_chunk").has_value());

    // getVectorsBatch with hits and misses
    auto batchMap = db.getVectorsBatch({"d1_c0", "d2_doc", "missing_id"});
    CHECK(batchMap.size() == 2);
    CHECK(batchMap.count("d1_c0") == 1);
    CHECK(batchMap.count("d2_doc") == 1);
    CHECK(db.getVectorsBatch({}).empty());

    // getVectorsByDocument
    auto doc1Vecs = db.getVectorsByDocument("doc_1");
    CHECK(doc1Vecs.size() == 3);
    CHECK(db.getVectorsByDocument("unknown_doc").empty());

    // hasEmbedding / getEmbeddedDocumentHashes
    CHECK(db.hasEmbedding("doc_1"));
    CHECK_FALSE(db.hasEmbedding("unknown_doc"));
    auto hasRes = db.hasEmbeddingChecked("doc_2");
    REQUIRE(hasRes.has_value());
    CHECK(hasRes.value());

    auto hashes = db.getEmbeddedDocumentHashes();
    CHECK(hashes.size() == 3);
    CHECK(hashes.count("doc_1") == 1);
    CHECK(hashes.count("doc_2") == 1);
    CHECK(hashes.count("doc_3") == 1);

    // getVectorsPage cursor pagination
    std::set<std::string> pagedChunkIds;
    std::string afterDoc;
    std::string afterChunk;
    for (int guard = 0; guard < 10; ++guard) {
        auto page = db.getVectorsPage(afterDoc, afterChunk, 2);
        REQUIRE(page.has_value());
        if (page.value().empty()) {
            break;
        }
        for (const auto& rec : page.value()) {
            pagedChunkIds.insert(rec.chunk_id);
        }
        afterDoc = page.value().back().document_hash;
        afterChunk = page.value().back().chunk_id;
    }
    CHECK(pagedChunkIds.size() == 5);

    // getDocumentLevelVectorsAll
    auto docLevelAll = db.getDocumentLevelVectorsAll();
    CHECK(docLevelAll.size() == 2);
    CHECK(docLevelAll.count("doc_1") == 1);
    CHECK(docLevelAll.count("doc_2") == 1);

    // forEachDocumentLevelVector: null visitor, full scan, early stop
    auto nullVisitorRes = db.forEachDocumentLevelVector({});
    REQUIRE_FALSE(nullVisitorRes.has_value());
    CHECK(nullVisitorRes.error().code == yams::ErrorCode::InvalidArgument);

    size_t visitedAll = 0;
    auto fullStreamRes = db.forEachDocumentLevelVector([&](VectorRecord&&) {
        ++visitedAll;
        return true;
    });
    REQUIRE(fullStreamRes.has_value());
    CHECK(visitedAll == 2);

    size_t visitedEarly = 0;
    auto earlyStreamRes = db.forEachDocumentLevelVector([&](VectorRecord&&) {
        ++visitedEarly;
        return false; // stop after first
    });
    REQUIRE(earlyStreamRes.has_value());
    CHECK(visitedEarly == 1);

    // deleteVectorsByDocument decrements by exact count
    REQUIRE(db.deleteVectorsByDocument("doc_1"));
    CHECK(db.getVectorCount() == 2);
    CHECK_FALSE(db.hasEmbedding("doc_1"));
}

// =============================================================================
// Search Modes, Filters, Batch Search, and Document Similarity
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase search modes, filters, batch search, and searchSimilarToDocument",
                 "[vector][vectordb][search][catch2]") {
    skipIfNeeded();

    VectorDatabase db(makeInMemoryConfig(4, VectorSearchEngine::ExactScan));
    REQUIRE(db.initialize());

    auto r1 = makeRecord("c_a1", "doc_a", {1.0f, 0.0f, 0.0f, 0.0f}, "alpha 1");
    r1.metadata["topic"] = "systems";
    auto r2 = makeRecord("c_a2", "doc_a", {0.9f, 0.4359f, 0.0f, 0.0f}, "alpha 2");
    r2.metadata["topic"] = "systems";
    auto r3 = makeRecord("c_b1", "doc_b", {0.0f, 1.0f, 0.0f, 0.0f}, "beta 1");
    r3.metadata["topic"] = "ml";
    auto r4 = makeRecord("c_c1", "doc_c", {0.7071f, 0.7071f, 0.0f, 0.0f}, "gamma 1");
    r4.metadata["topic"] = "systems";
    REQUIRE(db.insertVectorsBatch({r1, r2, r3, r4}));

    SECTION("query dimension mismatch returns InvalidArgument") {
        auto res = db.searchSimilarChecked({1.0f, 0.0f});
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::InvalidArgument);
        CHECK_THAT(res.error().message, ContainsSubstring("dimension mismatch"));
        CHECK(db.searchSimilar({1.0f, 0.0f}).empty());
    }

    SECTION("candidate modes reject empty candidate_hashes") {
        VectorSearchParams params;
        params.k = 2;
        params.similarity_threshold = -1.0f;

        params.candidate_filter_mode = CandidateFilterMode::DocumentTopK;
        auto rDocTopK = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE_FALSE(rDocTopK.has_value());
        CHECK(rDocTopK.error().code == yams::ErrorCode::InvalidArgument);

        params.candidate_filter_mode = CandidateFilterMode::Exact;
        auto rExact = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE_FALSE(rExact.has_value());
        CHECK(rExact.error().code == yams::ErrorCode::InvalidArgument);

        params.candidate_filter_mode = CandidateFilterMode::ExactDocumentComplete;
        auto rComplete = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE_FALSE(rComplete.has_value());
        CHECK(rComplete.error().code == yams::ErrorCode::InvalidArgument);
    }

    SECTION("ExactDocumentComplete returns all rows for allowed documents regardless of k") {
        VectorSearchDiagnostics diag;
        VectorSearchParams params;
        params.k = 1; // intentionally smaller than doc_a's 2 rows
        params.similarity_threshold = -1.0f;
        params.candidate_hashes = {"doc_a"};
        params.candidate_filter_mode = CandidateFilterMode::ExactDocumentComplete;
        params.diagnostics = &diag;

        auto res = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE(res.has_value());
        CHECK(res.value().size() == 2);
        for (const auto& rec : res.value()) {
            CHECK(rec.document_hash == "doc_a");
        }
    }

    SECTION("search_snippet_only routes through diagnostic store without explicit diagnostics") {
        VectorSearchParams params;
        params.k = 3;
        params.similarity_threshold = -1.0f;
        params.search_snippet_only = true;

        auto res = db.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE(res.has_value());
        REQUIRE_FALSE(res.value().empty());
        CHECK(res.value().front().chunk_id == "c_a1");
        CHECK(res.value().front().document_hash == "doc_a");
    }

    SECTION("deduplicate_by_document and search_snippet_only on SimeonPqAdc") {
        VectorDatabaseConfig spqCfg = makeInMemoryConfig(4, VectorSearchEngine::SimeonPqAdc);
        spqCfg.simeon_pq_subquantizers = 2;
        spqCfg.simeon_pq_centroids = 4;
        spqCfg.simeon_pq_train_limit = 16;
        VectorDatabase spqDb(spqCfg);
        REQUIRE(spqDb.initialize());
        REQUIRE(spqDb.insertVectorsBatch({r1, r2, r3, r4}));
        REQUIRE(spqDb.buildIndex());

        VectorSearchParams params;
        params.k = 3;
        params.similarity_threshold = -1.0f;
        params.deduplicate_by_document = true;
        params.search_snippet_only = true;

        auto res = spqDb.searchSimilarChecked({1.0f, 0.0f, 0.0f, 0.0f}, params);
        REQUIRE(res.has_value());
        REQUIRE_FALSE(res.value().empty());
        std::unordered_set<std::string> seenDocs;
        for (const auto& rec : res.value()) {
            CHECK(seenDocs.insert(rec.document_hash).second);
            CHECK_FALSE(rec.chunk_id.empty());
            CHECK_FALSE(rec.content.empty());
        }
    }

    SECTION("default search path with document_hash and metadata_filters") {
        VectorSearchParams params;
        params.k = 5;
        params.similarity_threshold = 0.0f;
        params.metadata_filters["topic"] = "ml";

        auto mlRes = db.search({0.0f, 1.0f, 0.0f, 0.0f}, params);
        REQUIRE(mlRes.size() == 1);
        CHECK(mlRes.front().chunk_id == "c_b1");

        VectorSearchParams docParams;
        docParams.k = 5;
        docParams.similarity_threshold = -1.0f;
        docParams.document_hash = "doc_a";
        auto docRes = db.searchSimilar({1.0f, 0.0f, 0.0f, 0.0f}, docParams);
        REQUIRE(docRes.size() == 2);
        for (const auto& rec : docRes) {
            CHECK(rec.document_hash == "doc_a");
        }
    }

    SECTION("searchSimilarBatch handles empty, valid multi-query, and dimension mismatch") {
        VectorSearchParams params;
        params.k = 2;
        params.similarity_threshold = -1.0f;

        auto emptyRes = db.searchSimilarBatchChecked({}, params);
        REQUIRE(emptyRes.has_value());
        CHECK(emptyRes.value().empty());

        auto badBatch =
            db.searchSimilarBatchChecked({{1.0f, 0.0f, 0.0f, 0.0f}, {1.0f, 0.0f}}, params);
        REQUIRE_FALSE(badBatch.has_value());
        CHECK(badBatch.error().code == yams::ErrorCode::InvalidArgument);
        CHECK(db.searchSimilarBatch({{1.0f, 0.0f}}, params).empty());

        std::vector<std::vector<float>> queries = {
            {1.0f, 0.0f, 0.0f, 0.0f},
            {0.0f, 1.0f, 0.0f, 0.0f},
        };
        auto batchRes = db.searchSimilarBatch(queries, params, 2);
        REQUIRE(batchRes.size() == 2);
        REQUIRE_FALSE(batchRes[0].empty());
        REQUIRE_FALSE(batchRes[1].empty());
        CHECK(batchRes[0].front().chunk_id == "c_a1");
        CHECK(batchRes[1].front().chunk_id == "c_b1");
    }

    SECTION("searchSimilarToDocument handles missing and existing documents") {
        VectorSearchParams params;
        params.k = 3;
        params.similarity_threshold = -1.0f;

        CHECK(db.searchSimilarToDocument("nonexistent_doc", params).empty());

        auto similar = db.searchSimilarToDocument("doc_b", params);
        REQUIRE_FALSE(similar.empty());
        CHECK(similar.front().document_hash == "doc_b");
    }
}

// =============================================================================
// Index, Bulk Load, Persistence, WAL, Memory, Orphan Cleanup, and Stats
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase bulk load, index lifecycle, persistence, WAL, and stats",
                 "[vector][vectordb][maintenance][catch2]") {
    skipIfNeeded();

    TempDir dir("yams_vdb_maint");
    auto dbPath = dir.path / "vectors.db";

    VectorDatabaseConfig cfg;
    cfg.database_path = dbPath.string();
    cfg.embedding_dim = 4;
    cfg.create_if_missing = true;
    cfg.search_engine = VectorSearchEngine::SimeonPqAdc;
    cfg.simeon_pq_subquantizers = 2;
    cfg.simeon_pq_centroids = 4;
    cfg.simeon_pq_train_limit = 16;

    VectorDatabase db(cfg);
    REQUIRE(db.initialize());

    REQUIRE(db.beginBulkLoad());
    std::vector<VectorRecord> records;
    for (int i = 0; i < 8; ++i) {
        float a = static_cast<float>(i + 1);
        records.push_back(makeRecord("bk_" + std::to_string(i), "doc_" + std::to_string(i % 4),
                                     {a, 1.0f, 0.5f, 0.25f}));
    }
    REQUIRE(db.insertVectorsBatch(records));
    REQUIRE(db.finalizeBulkLoad());

    REQUIRE(db.buildIndex());
    REQUIRE(db.prepareSearchIndex());
    REQUIRE(db.optimizeIndex());
    REQUIRE(db.persistIndex());
    CHECK(db.hasReusablePersistedSearchIndex());

    REQUIRE(db.checkpointWal().has_value());
    (void)db.releaseIdleMemory();

    auto orphanRes = db.cleanupOrphanRows();
    REQUIRE(orphanRes.has_value());
    CHECK(orphanRes.value().metadata_removed == 0);
    CHECK(orphanRes.value().embeddings_removed == 0);

    auto stats = db.getStats();
    CHECK(stats.total_vectors == 8);
    CHECK(stats.total_documents == 4);
    CHECK(stats.last_optimized != std::chrono::system_clock::time_point{});
}

// =============================================================================
// Embedding Lifecycle Error Paths
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase updateEmbeddings validates chunk_id and embedding records",
                 "[vector][vectordb][lifecycle][catch2]") {
    skipIfNeeded();

    VectorDatabase db(makeInMemoryConfig(4));
    REQUIRE(db.initialize());
    REQUIRE(db.insertVector(makeRecord("lc_1", "doc_lc", {1.0f, 0.0f, 0.0f, 0.0f})));

    // Empty chunk_id -> InvalidArgument
    VectorRecord emptyId = makeRecord("", "doc_lc", {0.0f, 1.0f, 0.0f, 0.0f});
    auto emptyRes = db.updateEmbeddings({emptyId});
    REQUIRE_FALSE(emptyRes.has_value());
    CHECK(emptyRes.error().code == yams::ErrorCode::InvalidArgument);

    // Wrong dimension -> DatabaseError
    VectorRecord badDim = makeRecord("lc_1", "doc_lc", {0.0f, 1.0f});
    auto badRes = db.updateEmbeddings({badDim});
    REQUIRE_FALSE(badRes.has_value());
    CHECK(badRes.error().code == yams::ErrorCode::DatabaseError);
}

// =============================================================================
// Entity Vector Operations (Full Public API Coverage)
// =============================================================================

TEST_CASE_METHOD(VectorDbEdgeFixture,
                 "VectorDatabase entity vector insert, batch, update, search, stale, and delete",
                 "[vector][vectordb][entity][catch2]") {
    skipIfNeeded();

    VectorDatabase db(makeInMemoryConfig(4));
    REQUIRE(db.initialize());

    CHECK(db.getEntityVectorCount() == 0);
    CHECK_FALSE(db.hasEntityEmbedding("fn_alpha"));

    // Single insert
    auto e1 = makeEntity("fn_alpha", "doc_1", EntityEmbeddingType::SIGNATURE,
                         {1.0f, 0.0f, 0.0f, 0.0f}, "void alpha()", "function");
    REQUIRE(db.insertEntityVector(e1).has_value());
    CHECK(db.getEntityVectorCount() == 1);
    CHECK(db.hasEntityEmbedding("fn_alpha"));
    auto hasChecked = db.hasEntityEmbeddingChecked("fn_alpha");
    REQUIRE(hasChecked.has_value());
    CHECK(hasChecked.value());

    // Batch insert (empty + multi-record)
    REQUIRE(db.insertEntityVectorsBatch({}).has_value());
    auto e2 = makeEntity("cls_beta", "doc_1", EntityEmbeddingType::DOCUMENTATION,
                         {0.0f, 1.0f, 0.0f, 0.0f}, "class Beta docs", "class");
    auto e3 = makeEntity("fn_gamma", "doc_2", EntityEmbeddingType::SIGNATURE,
                         {0.9f, 0.4359f, 0.0f, 0.0f}, "int gamma()", "function");
    REQUIRE(db.insertEntityVectorsBatch({e2, e3}).has_value());

    auto tiny = makeEntity("fn_tiny", "doc_tiny", EntityEmbeddingType::SIGNATURE,
                           {1.0e-7f, 0.0f, 0.0f, 0.0f}, "void tiny()", "function");
    REQUIRE(db.insertEntityVector(tiny).has_value());
    EntitySearchParams tinySearch;
    tinySearch.k = 1;
    tinySearch.similarity_threshold = 0.99f;
    tinySearch.document_hash = "doc_tiny";
    auto tinyHits = db.searchEntitiesChecked({1.0f, 0.0f, 0.0f, 0.0f}, tinySearch);
    REQUIRE(tinyHits.has_value());
    REQUIRE(tinyHits.value().size() == 1);
    REQUIRE(db.deleteEntityVectorsByNode("fn_tiny").has_value());

    auto countChecked = db.getEntityVectorCountChecked();
    REQUIRE(countChecked.has_value());
    CHECK(countChecked.value() == 3);

    // Get by node & by document (checked and unchecked)
    auto byNode = db.getEntityVectorsByNode("fn_alpha");
    REQUIRE(byNode.size() == 1);
    CHECK(byNode.front().content == "void alpha()");

    auto byDoc = db.getEntityVectorsByDocument("doc_1");
    CHECK(byDoc.size() == 2);

    // Update entity vector
    auto e1Updated = makeEntity("fn_alpha", "doc_1", EntityEmbeddingType::SIGNATURE,
                                {0.0f, 0.0f, 1.0f, 0.0f}, "void alpha(int x)", "function");
    REQUIRE(
        db.updateEntityVector("fn_alpha", EntityEmbeddingType::SIGNATURE, e1Updated).has_value());
    auto afterUpdate = db.getEntityVectorsByNodeChecked("fn_alpha");
    REQUIRE(afterUpdate.has_value());
    REQUIRE(afterUpdate.value().size() == 1);
    CHECK(afterUpdate.value().front().content == "void alpha(int x)");

    // Search entities with and without filters
    EntitySearchParams sp;
    sp.k = 5;
    sp.similarity_threshold = 0.0f;
    sp.include_embeddings = true;
    auto allHits = db.searchEntities({0.0f, 0.0f, 1.0f, 0.0f}, sp);
    REQUIRE_FALSE(allHits.empty());
    CHECK(allHits.front().node_key == "fn_alpha");

    EntitySearchParams filtered;
    filtered.k = 5;
    filtered.similarity_threshold = -1.0f;
    filtered.embedding_type = EntityEmbeddingType::DOCUMENTATION;
    filtered.node_type = "class";
    filtered.document_hash = "doc_1";
    auto filteredHits = db.searchEntitiesChecked({0.0f, 1.0f, 0.0f, 0.0f}, filtered);
    REQUIRE(filteredHits.has_value());
    REQUIRE(filteredHits.value().size() == 1);
    CHECK(filteredHits.value().front().node_key == "cls_beta");

    // Mark entity as stale
    REQUIRE(db.markEntityAsStale("fn_alpha").has_value());
    auto staleCheck = db.getEntityVectorsByNode("fn_alpha");
    REQUIRE(staleCheck.size() == 1);
    CHECK(staleCheck.front().is_stale);

    // Delete by node
    REQUIRE(db.deleteEntityVectorsByNode("fn_gamma").has_value());
    CHECK_FALSE(db.hasEntityEmbedding("fn_gamma"));
    CHECK(db.getEntityVectorCount() == 2);

    // Delete by document
    REQUIRE(db.deleteEntityVectorsByDocument("doc_1").has_value());
    CHECK(db.getEntityVectorsByDocument("doc_1").empty());
    CHECK(db.getEntityVectorCount() == 0);
}

// NOLINTEND(bugprone-chained-comparison)
