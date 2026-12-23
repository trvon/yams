// Regression tests for SqliteVecBackend audit hardening:
// 1. insertEntityVectorsBatch COMMIT failure propagation and transaction checks
// 2. rebuildVec0DimUnlocked terminal sqlite3_step() error propagation
// 3. Legacy NULL/0 embedding_dim BLOB-length fallback across query/scan/search/delete
//    + EXPLAIN QUERY PLAN verification that modern DBs stay index-backed
// 4. forEachDocumentLevelVector lock-free visitor callback and keyset cursor pagination
// 5. ensurePersistenceSchema mutex serialization
// 6. Lock-upgrade !db_ re-checks in searchSimilar, searchSimilarBatch, and lazy hasEmbedding

#include <catch2/catch_test_macros.hpp>

#include "../../common/test_helpers_catch2.h"

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <vector>

#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <yams/vector/sqlite_vec_backend.h>
#include <yams/vector/vector_database.h>

using namespace yams::vector;

namespace {

struct CommitHookGuard {
    sqlite3* db = nullptr;
    CommitHookGuard(sqlite3* handle, int (*cb)(void*), void* ctx) : db(handle) {
        sqlite3_commit_hook(db, cb, ctx);
    }
    ~CommitHookGuard() {
        if (db) {
            sqlite3_commit_hook(db, nullptr, nullptr);
        }
    }
    CommitHookGuard(const CommitHookGuard&) = delete;
    CommitHookGuard& operator=(const CommitHookGuard&) = delete;
};

struct TraceAndProgressGuard {
    sqlite3* db = nullptr;
    TraceAndProgressGuard(sqlite3* handle, unsigned traceMask,
                          int (*traceCb)(unsigned, void*, void*, void*), void* traceCtx,
                          int progressOps = 0, int (*progressCb)(void*) = nullptr,
                          void* progressCtx = nullptr)
        : db(handle) {
        if (traceCb) {
            sqlite3_trace_v2(db, traceMask, traceCb, traceCtx);
        }
        if (progressCb && progressOps > 0) {
            sqlite3_progress_handler(db, progressOps, progressCb, progressCtx);
        }
    }
    ~TraceAndProgressGuard() {
        if (db) {
            sqlite3_progress_handler(db, 0, nullptr, nullptr);
            sqlite3_trace_v2(db, 0, nullptr, nullptr);
        }
    }
    TraceAndProgressGuard(const TraceAndProgressGuard&) = delete;
    TraceAndProgressGuard& operator=(const TraceAndProgressGuard&) = delete;
};

std::string explainQueryPlan(sqlite3* db, std::string_view sql) {
    const std::string eqp = "EXPLAIN QUERY PLAN " + std::string(sql);
    sqlite3_stmt* stmt = nullptr;
    REQUIRE(sqlite3_prepare_v2(db, eqp.c_str(), -1, &stmt, nullptr) == SQLITE_OK);
    std::string plan;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto* detail = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 3));
        if (detail != nullptr) {
            if (!plan.empty()) {
                plan += '\n';
            }
            plan += detail;
        }
    }
    sqlite3_finalize(stmt);
    return plan;
}

struct HardeningFixture {
    HardeningFixture() : prevLogLevel(spdlog::get_level()) {
        spdlog::set_level(spdlog::level::err);
    }

    ~HardeningFixture() {
        spdlog::set_level(prevLogLevel);
        for (const auto& p : tempFiles) {
            std::error_code ec;
            std::filesystem::remove(p, ec);
            std::filesystem::remove(p + "-wal", ec);
            std::filesystem::remove(p + "-shm", ec);
        }
    }

    std::string createTempDbPath(const std::string& tag) {
        const auto stamp =
            static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
        auto path = std::filesystem::temp_directory_path() /
                    ("sqlite_vec_hardening_" + tag + "_" + std::to_string(stamp) + "_" +
                     std::to_string(++tempCounter) + ".db");
        tempFiles.push_back(path.string());
        return path.string();
    }

    static std::vector<float> makeUnitVec4(float a, float b, float c, float d) {
        const float norm = std::sqrt(a * a + b * b + c * c + d * d);
        return {a / norm, b / norm, c / norm, d / norm};
    }

    static VectorRecord makeDocVector(const std::string& chunkId, const std::string& docHash,
                                      std::vector<float> embedding,
                                      EmbeddingLevel level = EmbeddingLevel::CHUNK) {
        VectorRecord rec;
        rec.chunk_id = chunkId;
        rec.document_hash = docHash;
        rec.embedding_dim = embedding.size();
        rec.embedding = std::move(embedding);
        rec.content = "content-" + chunkId;
        rec.model_id = "test-model";
        rec.model_version = "1.0";
        rec.level = level;
        return rec;
    }

    static EntityVectorRecord makeEntityVector(const std::string& nodeKey,
                                               const std::string& docHash,
                                               std::vector<float> embedding) {
        EntityVectorRecord rec;
        rec.node_key = nodeKey;
        rec.embedding_type = EntityEmbeddingType::SIGNATURE;
        rec.embedding = std::move(embedding);
        rec.content = "entity-" + nodeKey;
        rec.model_id = "test-model";
        rec.model_version = "1.0";
        rec.node_type = "function";
        rec.qualified_name = "ns::" + nodeKey;
        rec.file_path = "src/test.cpp";
        rec.document_hash = docHash;
        return rec;
    }

    static void insertRawLegacyVector(sqlite3* db, const std::string& chunkId,
                                      const std::string& docHash,
                                      const std::vector<float>& embedding,
                                      std::optional<int64_t> explicitDim) {
        static constexpr const char* kSql =
            "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, content, "
            "model_id, model_version, is_stale, level) "
            "VALUES (?1, ?2, ?3, ?4, ?5, 'legacy-model', '1.0', 0, 0)";
        sqlite3_stmt* stmt = nullptr;
        REQUIRE(sqlite3_prepare_v2(db, kSql, -1, &stmt, nullptr) == SQLITE_OK);
        sqlite3_bind_text(stmt, 1, chunkId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, docHash.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_blob(stmt, 3, embedding.data(),
                          static_cast<int>(embedding.size() * sizeof(float)), SQLITE_TRANSIENT);
        if (explicitDim.has_value()) {
            sqlite3_bind_int64(stmt, 4, *explicitDim);
        } else {
            sqlite3_bind_null(stmt, 4);
        }
        const std::string content = "legacy-" + chunkId;
        sqlite3_bind_text(stmt, 5, content.c_str(), -1, SQLITE_TRANSIENT);
        REQUIRE(sqlite3_step(stmt) == SQLITE_DONE);
        sqlite3_finalize(stmt);
    }

    static void insertRawCorruptBlobVector(sqlite3* db, const std::string& chunkId,
                                           const std::string& docHash) {
        static constexpr const char* kSql =
            "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, content, "
            "model_id, model_version, is_stale, level) "
            "VALUES (?1, ?2, ?3, NULL, 'corrupt', 'legacy-model', '1.0', 0, 0)";
        const unsigned char badBlob[3] = {0x01, 0x02, 0x03};
        sqlite3_stmt* stmt = nullptr;
        REQUIRE(sqlite3_prepare_v2(db, kSql, -1, &stmt, nullptr) == SQLITE_OK);
        sqlite3_bind_text(stmt, 1, chunkId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, docHash.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_blob(stmt, 3, badBlob, sizeof(badBlob), SQLITE_TRANSIENT);
        REQUIRE(sqlite3_step(stmt) == SQLITE_DONE);
        sqlite3_finalize(stmt);
    }

    // CI runs unit tests with vectors disabled and sqlite-vec init skipped. These cases
    // exercise VectorDatabase and SqliteVecBackend directly, so clear vector-disable env vars.
    yams::test::ScopedEnvVar disableVectors{"YAMS_DISABLE_VECTORS", std::nullopt};
    yams::test::ScopedEnvVar disableVector{"YAMS_DISABLE_VECTOR", std::nullopt};
    yams::test::ScopedEnvVar disableVectorDb{"YAMS_DISABLE_VECTOR_DB", std::nullopt};
    yams::test::ScopedEnvVar skipVecInit{"YAMS_SQLITE_VEC_SKIP_INIT", std::nullopt};
    yams::test::ScopedEnvVar inMemory{"YAMS_VDB_IN_MEMORY", std::nullopt};
    spdlog::level::level_enum prevLogLevel{spdlog::level::info};
    std::vector<std::string> tempFiles;
    static inline std::atomic<int> tempCounter{0};
};

} // namespace

TEST_CASE_METHOD(HardeningFixture,
                 "insertEntityVectorsBatch propagates COMMIT failure and checks transaction state",
                 "[unit][vector][hardening][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    SqliteVecBackend backend(cfg);

    REQUIRE(backend.initialize(createTempDbPath("entity_commit")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    std::vector<EntityVectorRecord> batch{
        makeEntityVector("fn_a", "doc_1", makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f)),
        makeEntityVector("fn_b", "doc_1", makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f)),
    };

    SECTION("COMMIT failure returns DatabaseError and leaves zero committed rows") {
        sqlite3* db = backend.getDbHandle();
        REQUIRE(db != nullptr);

        std::atomic<bool> commitHookCalled{false};
        auto abortCommit = [](void* ctx) -> int {
            static_cast<std::atomic<bool>*>(ctx)->store(true);
            return 1; // Non-zero aborts COMMIT and rolls back in SQLite
        };
        yams::Result<void> res;
        {
            CommitHookGuard guard(db, abortCommit, &commitHookCalled);
            res = backend.insertEntityVectorsBatch(batch);
        }

        REQUIRE(commitHookCalled.load());
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::DatabaseError);

        auto countRes = backend.getEntityVectorCount();
        REQUIRE(countRes.has_value());
        CHECK(countRes.value() == 0);
    }

    SECTION("Rejects starting entity batch inside an explicit transaction with InvalidState") {
        REQUIRE(backend.beginTransaction().has_value());

        auto res = backend.insertEntityVectorsBatch(batch);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::InvalidState);

        // Another thread also sees InvalidState while explicit transaction is active.
        yams::Result<void> otherThreadRes;
        std::thread worker([&] { otherThreadRes = backend.insertEntityVectorsBatch(batch); });
        worker.join();
        REQUIRE_FALSE(otherThreadRes.has_value());
        CHECK(otherThreadRes.error().code == yams::ErrorCode::InvalidState);

        REQUIRE(backend.rollbackTransaction().has_value());

        // Succeeds cleanly once transaction is closed.
        REQUIRE(backend.insertEntityVectorsBatch(batch).has_value());
        auto countRes = backend.getEntityVectorCount();
        REQUIRE(countRes.has_value());
        CHECK(countRes.value() == 2);
    }
}

TEST_CASE_METHOD(
    HardeningFixture,
    "rebuildVec0DimUnlocked propagates scan error and does not mark partial vec0 ready",
    "[unit][vector][hardening][vec0][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    cfg.search_engine = VectorSearchEngine::Vec0L2;
    SqliteVecBackend backend(cfg);

    REQUIRE(backend.initialize(createTempDbPath("vec0_step_err")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    constexpr size_t kTotalVectors = 12;
    for (size_t i = 0; i < kTotalVectors; ++i) {
        const float angle = static_cast<float>(i) * 0.1f;
        auto rec = makeDocVector("chunk_" + std::to_string(i), "doc_" + std::to_string(i),
                                 makeUnitVec4(std::cos(angle), std::sin(angle), 0.25f, 0.1f));
        REQUIRE(backend.insertVector(rec).has_value());
    }

    struct InterruptState {
        std::atomic<int> insertDepth{0};
        std::atomic<int> rowsDelivered{0};
        std::atomic<bool> interrupted{false};
    };
    InterruptState state;

    sqlite3* db = backend.getDbHandle();
    REQUIRE(db != nullptr);

    auto traceCb = [](unsigned mask, void* ctx, void* p, void* x) -> int {
        auto* s = static_cast<InterruptState*>(ctx);
        if (mask == SQLITE_TRACE_STMT) {
            const char* sql = static_cast<const char*>(x);
            if (sql != nullptr &&
                std::string_view(sql).find("INSERT INTO") != std::string_view::npos) {
                s->insertDepth.fetch_add(1);
            }
        } else if (mask == SQLITE_TRACE_PROFILE) {
            auto* stmt = static_cast<sqlite3_stmt*>(p);
            const char* sql = stmt ? sqlite3_sql(stmt) : nullptr;
            if (sql != nullptr &&
                std::string_view(sql).find("INSERT INTO") != std::string_view::npos) {
                s->insertDepth.fetch_sub(1);
            }
        } else if (mask == SQLITE_TRACE_ROW) {
            auto* stmt = static_cast<sqlite3_stmt*>(p);
            const char* sql = stmt ? sqlite3_sql(stmt) : nullptr;
            if (sql != nullptr &&
                std::string_view(sql).find("SELECT rowid, embedding FROM vectors") !=
                    std::string_view::npos) {
                s->rowsDelivered.fetch_add(1);
            }
        }
        return 0;
    };
    auto progressCb = [](void* ctx) -> int {
        auto* s = static_cast<InterruptState*>(ctx);
        if (s->rowsDelivered.load() >= 2 && s->insertDepth.load() == 0) {
            s->interrupted.store(true);
            return 1; // Triggers SQLITE_INTERRUPT in select_stmt's sqlite3_step()
        }
        return 0;
    };

    yams::Result<void> buildRes;
    {
        TraceAndProgressGuard guard(db, SQLITE_TRACE_STMT | SQLITE_TRACE_PROFILE | SQLITE_TRACE_ROW,
                                    traceCb, &state, 1, progressCb, &state);
        buildRes = backend.buildIndex();
    }

    REQUIRE(state.interrupted.load());
    REQUIRE_FALSE(buildRes.has_value());
    CHECK(buildRes.error().code == yams::ErrorCode::DatabaseError);
    CHECK(buildRes.error().message.find("Failed to scan vectors") != std::string::npos);

    // After clearing the fault, searchSimilar must NOT serve a partial vec0 index;
    // it must rebuild cleanly and return all 12 rows.
    const auto query = makeUnitVec4(1.0f, 0.0f, 0.25f, 0.1f);
    auto searchRes = backend.searchSimilar(query, kTotalVectors, -1.0f);
    REQUIRE(searchRes.has_value());
    CHECK(searchRes.value().size() == kTotalVectors);
}

TEST_CASE_METHOD(HardeningFixture,
                 "Legacy NULL and zero embedding_dim rows work end-to-end across engines",
                 "[unit][vector][hardening][legacy-dim][catch2]") {
    const std::vector<VectorSearchEngine> engines{
        VectorSearchEngine::ExactScan,
        VectorSearchEngine::Vec0L2,
        VectorSearchEngine::SimeonPqAdc,
    };

    for (const auto engine : engines) {
        DYNAMIC_SECTION("Engine=" << static_cast<int>(engine)) {
            const std::string dbPath = createTempDbPath("legacy_dim");

            // Step 1: Create schema and populate ONLY legacy rows (embedding_dim IS NULL / 0)
            // plus a corrupt 3-byte blob row that must be ignored cleanly.
            {
                SqliteVecBackend::Config cfg;
                cfg.embedding_dim = 4;
                cfg.search_engine = engine;
                cfg.simeon_pq_centroids = 2;
                cfg.simeon_pq_subquantizers = 2;
                SqliteVecBackend writer(cfg);
                REQUIRE(writer.initialize(dbPath).has_value());
                REQUIRE(writer.createTables(4).has_value());

                sqlite3* db = writer.getDbHandle();
                REQUIRE(db != nullptr);

                insertRawLegacyVector(db, "legacy_null_chunk", "legacy_null_doc",
                                      makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f), std::nullopt);
                insertRawLegacyVector(db, "legacy_zero_chunk", "legacy_zero_doc",
                                      makeUnitVec4(0.95f, 0.31f, 0.0f, 0.0f), 0);
                insertRawLegacyVector(db, "legacy_neg_chunk", "legacy_neg_doc",
                                      makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f), -4);
                insertRawCorruptBlobVector(db, "legacy_corrupt_chunk", "legacy_corrupt_doc");
                writer.close();
            }

            // Step 2: Re-open fresh backend so startup dim discovery & index build run on legacy
            // DB.
            SqliteVecBackend::Config cfg;
            cfg.embedding_dim = 4;
            cfg.search_engine = engine;
            cfg.simeon_pq_centroids = 2;
            cfg.simeon_pq_subquantizers = 2;
            SqliteVecBackend backend(cfg);
            REQUIRE(backend.initialize(dbPath).has_value());

            REQUIRE(backend.buildIndex().has_value());

            const auto query = makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f);
            auto res = backend.searchSimilar(query, 10, 0.5f);
            REQUIRE(res.has_value());
            REQUIRE(res.value().size() == 2);

            std::set<std::string> foundDocs;
            for (const auto& r : res.value()) {
                foundDocs.insert(r.document_hash);
            }
            CHECK(foundDocs.contains("legacy_null_doc"));
            CHECK(foundDocs.contains("legacy_zero_doc"));

            // Candidate-filtered search also discovers legacy rows.
            std::unordered_set<std::string> candidates{"legacy_null_doc", "legacy_neg_doc"};
            auto candRes = backend.searchSimilar(query, 10, -1.0f, std::nullopt, candidates);
            REQUIRE(candRes.has_value());
            REQUIRE(candRes.value().size() == 2);

            // Deleting by document hash must infer the legacy dim, dirty the index,
            // and stop returning the deleted row immediately.
            REQUIRE(backend.deleteVectorsByDocument("legacy_null_doc").has_value());
            auto afterDocDelete = backend.searchSimilar(query, 10, 0.5f);
            REQUIRE(afterDocDelete.has_value());
            REQUIRE(afterDocDelete.value().size() == 1);
            CHECK(afterDocDelete.value()[0].document_hash == "legacy_zero_doc");

            // Deleting by chunk_id must also dirty the index and stop returning the row.
            REQUIRE(backend.deleteVector("legacy_zero_chunk").has_value());
            auto afterChunkDelete = backend.searchSimilar(query, 10, 0.5f);
            REQUIRE(afterChunkDelete.has_value());
            CHECK(afterChunkDelete.value().empty());
        }
    }
}

TEST_CASE_METHOD(HardeningFixture,
                 "Modern DB queries use idx_vectors_embedding_dim and idx_vectors_level without "
                 "table scans or temp B-trees",
                 "[unit][vector][hardening][query-plan][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    cfg.search_engine = VectorSearchEngine::ExactScan;
    SqliteVecBackend backend(cfg);

    REQUIRE(backend.initialize(createTempDbPath("eqp_modern")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    std::vector<VectorRecord> rows;
    rows.reserve(300);
    for (int i = 0; i < 300; ++i) {
        rows.push_back(makeDocVector("c_" + std::to_string(i), "d_" + std::to_string(i),
                                     makeUnitVec4(1.0f, static_cast<float>(i + 1), 0.1f, 0.0f),
                                     EmbeddingLevel::DOCUMENT));
    }
    REQUIRE(backend.insertVectorsBatch(rows).has_value());

    sqlite3* db = backend.getDbHandle();
    REQUIRE(db != nullptr);

    // Record the exact SELECT SQL statements executed on `vectors` during search and
    // multi-page forEachDocumentLevelVector on a modern (non-legacy) database.
    std::vector<std::string> executedVectorSelects;
    auto captureTrace = [](unsigned mask, void* ctx, void*, void* x) -> int {
        if (mask == SQLITE_TRACE_STMT && x != nullptr) {
            std::string_view sql(static_cast<const char*>(x));
            if (sql.find("FROM vectors") != std::string_view::npos &&
                sql.find("SELECT") != std::string_view::npos) {
                static_cast<std::vector<std::string>*>(ctx)->emplace_back(sql);
            }
        }
        return 0;
    };

    {
        TraceAndProgressGuard guard(db, SQLITE_TRACE_STMT, captureTrace, &executedVectorSelects);
        const auto query = makeUnitVec4(1.0f, 1.0f, 0.1f, 0.0f);
        auto searchRes = backend.searchSimilar(query, 5, -1.0f);
        REQUIRE(searchRes.has_value());
        REQUIRE(searchRes.value().size() == 5);

        size_t visited = 0;
        auto forEachRes = backend.forEachDocumentLevelVector([&](VectorRecord&&) {
            ++visited;
            return true;
        });
        REQUIRE(forEachRes.has_value());
        REQUIRE(visited == 300);
    }

    REQUIRE_FALSE(executedVectorSelects.empty());

    bool sawDimIndexSearch = false;
    bool sawLevelKeysetFirst = false;
    bool sawLevelKeysetNext = false;
    for (const auto& sql : executedVectorSelects) {
        const std::string plan = explainQueryPlan(db, sql);
        INFO("SQL: " << sql << "\nPLAN:\n" << plan);

        // No query may sort with a temp B-tree.
        CHECK(plan.find("USE TEMP B-TREE FOR ORDER BY") == std::string::npos);

        if (sql.find("ORDER BY embedding_dim ASC LIMIT 1") != std::string::npos) {
            CHECK(plan.find("COVERING INDEX idx_vectors_embedding_dim") != std::string::npos);
        } else if (sql.find("WHERE embedding_dim = ?1") != std::string::npos) {
            sawDimIndexSearch = true;
            CHECK(plan.find("USING INDEX idx_vectors_embedding_dim") != std::string::npos);
            CHECK(plan.find("SCAN vectors") == std::string::npos);
        } else if (sql.find("WHERE level = ?1 AND (document_hash, rowid)") != std::string::npos) {
            sawLevelKeysetNext = true;
            CHECK(plan.find("USING INDEX idx_vectors_level") != std::string::npos);
            CHECK(plan.find("SCAN vectors") == std::string::npos);
        } else if (sql.find("WHERE level = ?1") != std::string::npos) {
            sawLevelKeysetFirst = true;
            CHECK(plan.find("USING INDEX idx_vectors_level") != std::string::npos);
            CHECK(plan.find("SCAN vectors") == std::string::npos);
        }
    }

    CHECK(sawDimIndexSearch);
    CHECK(sawLevelKeysetFirst);
    CHECK(sawLevelKeysetNext);
}

TEST_CASE_METHOD(HardeningFixture,
                 "forEachDocumentLevelVector pages through full-length document hashes",
                 "[unit][vector][hardening][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    SqliteVecBackend backend(cfg);

    REQUIRE(backend.initialize(createTempDbPath("foreach_long_hash")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    // SHA-256-length hashes live on the heap, so the page cursor must not be freed or
    // overwritten while SQLite still reads the bound value.
    constexpr size_t kDocCount = 600;
    std::vector<std::string> expected;
    std::vector<VectorRecord> batch;
    expected.reserve(kDocCount);
    batch.reserve(kDocCount);
    for (size_t i = 0; i < kDocCount; ++i) {
        const auto suffix = std::to_string(1000 + i);
        expected.push_back(std::string(64 - suffix.size(), 'a') + suffix);
        batch.push_back(makeDocVector("chunk_" + suffix, expected.back(),
                                      makeUnitVec4(1.0f, static_cast<float>(i + 1), 0.0f, 0.0f),
                                      EmbeddingLevel::DOCUMENT));
    }
    REQUIRE(backend.insertVectorsBatch(batch).has_value());

    std::vector<std::string> visited;
    auto res = backend.forEachDocumentLevelVector([&](VectorRecord&& rec) {
        visited.push_back(rec.document_hash);
        return visited.size() <= kDocCount;
    });
    REQUIRE(res.has_value());
    CHECK(res.value() == kDocCount);
    CHECK(visited == expected);
}

TEST_CASE_METHOD(HardeningFixture,
                 "forEachDocumentLevelVector invokes visitor unlocked and paginates >256 rows",
                 "[unit][vector][hardening][concurrency][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    SqliteVecBackend backend(cfg);

    REQUIRE(backend.initialize(createTempDbPath("foreach_reentrant")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    constexpr size_t kDocCount = 300;
    std::vector<VectorRecord> batch;
    batch.reserve(kDocCount + 10);
    for (size_t i = 0; i < kDocCount; ++i) {
        batch.push_back(makeDocVector(
            "doc_chunk_" + std::to_string(i), "doc_hash_" + std::to_string(i),
            makeUnitVec4(1.0f, static_cast<float>(i + 1), 0.0f, 0.0f), EmbeddingLevel::DOCUMENT));
    }
    for (size_t i = 0; i < 10; ++i) {
        batch.push_back(makeDocVector("sub_chunk_" + std::to_string(i),
                                      "sub_doc_" + std::to_string(i),
                                      makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f), EmbeddingLevel::CHUNK));
    }
    REQUIRE(backend.insertVectorsBatch(batch).has_value());

    SECTION("Re-entrant reader and writer calls inside visitor do not deadlock") {
        std::atomic<size_t> visited{0};
        std::set<std::string> seenHashes;
        std::mutex seenMutex;

        auto fut = std::async(std::launch::async, [&]() -> yams::Result<size_t> {
            return backend.forEachDocumentLevelVector([&](VectorRecord&& rec) {
                // Re-entrant readers (acquire shared_lock + stmt_mutex_)
                auto cnt = backend.getVectorCount();
                if (!cnt || cnt.value() != kDocCount + 10) {
                    return false;
                }
                auto has = backend.hasEmbedding(rec.document_hash);
                if (!has || !has.value()) {
                    return false;
                }
                // Re-entrant writer (acquires unique_lock(mutex_))
                auto stale = backend.markAsStale(rec.chunk_id);
                if (!stale) {
                    return false;
                }
                {
                    std::lock_guard g(seenMutex);
                    seenHashes.insert(rec.document_hash);
                }
                visited.fetch_add(1);
                return true;
            });
        });

        const auto status = fut.wait_for(std::chrono::seconds(15));
        REQUIRE(status == std::future_status::ready);

        auto res = fut.get();
        REQUIRE(res.has_value());
        CHECK(res.value() == kDocCount);
        CHECK(visited.load() == kDocCount);
        CHECK(seenHashes.size() == kDocCount);

        auto staleIds = backend.getStaleEmbeddings("test-model", "1.0");
        REQUIRE(staleIds.has_value());
        CHECK(staleIds.value().size() == kDocCount);
    }

    SECTION("Visitor returning false stops iteration early") {
        size_t count = 0;
        auto res = backend.forEachDocumentLevelVector([&](VectorRecord&&) {
            ++count;
            return count < 7;
        });
        REQUIRE(res.has_value());
        CHECK(res.value() == 7);
        CHECK(count == 7);
    }

    SECTION("Closing backend inside visitor returns NotInitialized on next page") {
        size_t count = 0;
        auto res = backend.forEachDocumentLevelVector([&](VectorRecord&&) {
            ++count;
            if (count == 1) {
                backend.close();
            }
            return true;
        });
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::NotInitialized);
        // First page (256 rows) was buffered before close; second page sees !db_.
        CHECK(count == 256);
    }
}

TEST_CASE_METHOD(
    HardeningFixture,
    "VectorDatabase::forEachDocumentLevelVector releases facade lock across visitor callbacks",
    "[unit][vector][hardening][concurrency][facade][catch2]") {
    constexpr size_t kDocCount = 300;

    auto makeSeededBatch = [&]() {
        std::vector<VectorRecord> batch;
        batch.reserve(kDocCount + 10);
        for (size_t i = 0; i < kDocCount; ++i) {
            batch.push_back(makeDocVector("vdb_doc_chunk_" + std::to_string(i),
                                          "vdb_doc_hash_" + std::to_string(i),
                                          makeUnitVec4(1.0f, static_cast<float>(i + 1), 0.0f, 0.0f),
                                          EmbeddingLevel::DOCUMENT));
        }
        for (size_t i = 0; i < 10; ++i) {
            batch.push_back(makeDocVector(
                "vdb_sub_chunk_" + std::to_string(i), "vdb_sub_doc_" + std::to_string(i),
                makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f), EmbeddingLevel::CHUNK));
        }
        return batch;
    };

    auto makeConfig = [&](const std::string& dbPath) {
        VectorDatabaseConfig cfg;
        cfg.database_path = dbPath;
        cfg.embedding_dim = 4;
        cfg.create_if_missing = true;
        cfg.use_in_memory = false;
        cfg.search_engine = VectorSearchEngine::ExactScan;
        return cfg;
    };

    SECTION("Re-entrant reader and writer calls through VectorDatabase do not deadlock") {
        VectorDatabase vdb(makeConfig(createTempDbPath("vdb_foreach_reentrant")));
        REQUIRE(vdb.initialize());
        REQUIRE(vdb.insertVectorsBatch(makeSeededBatch()));

        std::atomic<size_t> visited{0};
        std::set<std::string> seenHashes;
        std::mutex seenMutex;

        auto fut = std::async(std::launch::async, [&]() -> yams::Result<size_t> {
            return vdb.forEachDocumentLevelVector([&](VectorRecord&& rec) {
                if (vdb.getVectorCount() != kDocCount + 10) {
                    return false;
                }
                if (!vdb.hasEmbedding(rec.document_hash)) {
                    return false;
                }
                // Re-entrant writer taking facade unique_lock(mutex_)
                auto stale = vdb.markAsStale(rec.chunk_id);
                if (!stale) {
                    return false;
                }
                {
                    std::lock_guard g(seenMutex);
                    seenHashes.insert(rec.document_hash);
                }
                visited.fetch_add(1);
                return true;
            });
        });

        const auto status = fut.wait_for(std::chrono::seconds(15));
        REQUIRE(status == std::future_status::ready);

        auto res = fut.get();
        REQUIRE(res.has_value());
        CHECK(res.value() == kDocCount);
        CHECK(visited.load() == kDocCount);
        CHECK(seenHashes.size() == kDocCount);

        auto staleIds = vdb.getStaleEmbeddings("test-model", "1.0");
        REQUIRE(staleIds.has_value());
        CHECK(staleIds.value().size() == kDocCount);
    }

    SECTION("Closing VectorDatabase inside visitor does not deadlock and returns NotInitialized") {
        VectorDatabase vdb(makeConfig(createTempDbPath("vdb_foreach_close")));
        REQUIRE(vdb.initialize());
        REQUIRE(vdb.insertVectorsBatch(makeSeededBatch()));

        std::atomic<size_t> count{0};
        auto fut = std::async(std::launch::async, [&]() -> yams::Result<size_t> {
            return vdb.forEachDocumentLevelVector([&](VectorRecord&&) {
                if (count.fetch_add(1) == 0) {
                    vdb.close();
                }
                return true;
            });
        });

        const auto status = fut.wait_for(std::chrono::seconds(15));
        REQUIRE(status == std::future_status::ready);

        auto res = fut.get();
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::NotInitialized);
        // First page (256 rows) was buffered before close; second page sees closed backend.
        CHECK(count.load() == 256);
        CHECK_FALSE(vdb.isInitialized());

        auto afterClose = vdb.forEachDocumentLevelVector([](VectorRecord&&) { return true; });
        REQUIRE_FALSE(afterClose.has_value());
        CHECK(afterClose.error().code == yams::ErrorCode::NotInitialized);
    }

    SECTION("Destroying VectorDatabase inside visitor preserves backend lifetime cleanly") {
        auto ownedVdb =
            std::make_unique<VectorDatabase>(makeConfig(createTempDbPath("vdb_foreach_destroy")));
        REQUIRE(ownedVdb->initialize());
        REQUIRE(ownedVdb->insertVectorsBatch(makeSeededBatch()));

        std::atomic<size_t> count{0};
        auto fut = std::async(std::launch::async, [&]() -> yams::Result<size_t> {
            return ownedVdb->forEachDocumentLevelVector([&](VectorRecord&&) {
                if (count.fetch_add(1) == 0) {
                    ownedVdb.reset();
                }
                return true;
            });
        });

        const auto status = fut.wait_for(std::chrono::seconds(15));
        REQUIRE(status == std::future_status::ready);

        auto res = fut.get();
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::NotInitialized);
        CHECK(count.load() == 256);
        CHECK(ownedVdb == nullptr);
    }

    SECTION("Concurrent VectorDatabase::close races safely with forEachDocumentLevelVector") {
        const std::string dbPath = createTempDbPath("vdb_foreach_race_close");
        {
            VectorDatabase seeder(makeConfig(dbPath));
            REQUIRE(seeder.initialize());
            REQUIRE(seeder.insertVectorsBatch(makeSeededBatch()));
            seeder.close();
        }

        for (int iter = 0; iter < 10; ++iter) {
            VectorDatabase vdb(makeConfig(dbPath));
            REQUIRE(vdb.initialize());

            std::atomic<bool> go{false};
            std::atomic<bool> unexpectedErr{false};

            std::thread tIter([&] {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                auto r = vdb.forEachDocumentLevelVector([&](VectorRecord&& rec) {
                    (void)vdb.hasEmbedding(rec.document_hash);
                    auto stale = vdb.markAsStale(rec.chunk_id);
                    if (!stale && stale.error().code != yams::ErrorCode::NotInitialized) {
                        unexpectedErr.store(true);
                        return false;
                    }
                    return true;
                });
                if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                    unexpectedErr.store(true);
                }
            });
            std::thread tClose([&] {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                vdb.close();
            });

            go.store(true, std::memory_order_release);
            tIter.join();
            tClose.join();

            CHECK_FALSE(unexpectedErr.load());
        }
    }
}

TEST_CASE_METHOD(HardeningFixture,
                 "ensurePersistenceSchema serializes safely under concurrent access and close",
                 "[unit][vector][hardening][concurrency][catch2]") {
    SqliteVecBackend::Config cfg;
    cfg.embedding_dim = 4;
    SqliteVecBackend backend(cfg);

    // Closed backend returns NotInitialized.
    auto closedRes = backend.ensurePersistenceSchema();
    REQUIRE_FALSE(closedRes.has_value());
    CHECK(closedRes.error().code == yams::ErrorCode::NotInitialized);

    const std::string dbPath = createTempDbPath("ensure_schema_race");
    for (int iter = 0; iter < 15; ++iter) {
        REQUIRE(backend.initialize(dbPath).has_value());
        if (iter == 0) {
            REQUIRE(backend.createTables(4).has_value());
        }

        std::atomic<bool> start{false};
        std::atomic<bool> unexpectedError{false};

        std::thread tEnsure([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < 4; ++i) {
                auto r = backend.ensurePersistenceSchema();
                if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                    unexpectedError.store(true);
                }
            }
        });
        std::thread tClose([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            backend.close();
        });

        start.store(true, std::memory_order_release);
        tEnsure.join();
        tClose.join();

        CHECK_FALSE(unexpectedError.load());
    }
}

TEST_CASE_METHOD(HardeningFixture,
                 "Lock-upgrade paths in searchSimilar, searchSimilarBatch, and hasEmbedding "
                 "handle concurrent close safely",
                 "[unit][vector][hardening][concurrency][catch2]") {
    const std::vector<VectorSearchEngine> engines{
        VectorSearchEngine::Vec0L2,
        VectorSearchEngine::SimeonPqAdc,
    };

    const auto query = makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f);

    for (const auto engine : engines) {
        DYNAMIC_SECTION("Engine=" << static_cast<int>(engine)) {
            const std::string dbPath = createTempDbPath("lock_upgrade_close");
            {
                SqliteVecBackend::Config seedCfg;
                seedCfg.embedding_dim = 4;
                seedCfg.search_engine = engine;
                SqliteVecBackend seeder(seedCfg);
                REQUIRE(seeder.initialize(dbPath).has_value());
                REQUIRE(seeder.createTables(4).has_value());
                std::vector<VectorRecord> rows;
                for (int i = 0; i < 16; ++i) {
                    rows.push_back(makeDocVector(
                        "c_" + std::to_string(i), "d_" + std::to_string(i),
                        makeUnitVec4(1.0f, static_cast<float>(i) * 0.05f, 0.1f, 0.0f)));
                }
                REQUIRE(seeder.insertVectorsBatch(rows).has_value());
                seeder.close();
            }

            for (int iter = 0; iter < 25; ++iter) {
                SqliteVecBackend::Config cfg;
                cfg.embedding_dim = 4;
                cfg.search_engine = engine;
                cfg.simeon_pq_centroids = 2;
                cfg.simeon_pq_subquantizers = 2;
                SqliteVecBackend backend(cfg);
                REQUIRE(backend.initialize(dbPath).has_value());

                std::atomic<bool> go{false};
                std::atomic<bool> unexpectedErr{false};

                std::thread tSearch([&] {
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    auto r = backend.searchSimilar(query, 5, -1.0f);
                    if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                        unexpectedErr.store(true);
                    }
                });
                std::thread tBatch([&] {
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    auto r = backend.searchSimilarBatch({query, query}, 5, -1.0f);
                    if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                        unexpectedErr.store(true);
                    }
                });
                std::thread tHas([&] {
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    auto r = backend.hasEmbedding("d_0");
                    if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                        unexpectedErr.store(true);
                    }
                });
                std::thread tClose([&] {
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    backend.close();
                });

                go.store(true, std::memory_order_release);
                tSearch.join();
                tBatch.join();
                tHas.join();
                tClose.join();

                CHECK_FALSE(unexpectedErr.load());
            }
        }
    }

    SECTION("Lazy hasEmbedding lock-upgrade branch (stmt_has_embedding_ == nullptr) vs close") {
        // Initialize `backend` on an empty DB file so `tablesExist()` is false during initialize()
        // and `stmt_has_embedding_` stays nullptr, then create the schema and seed a row via a
        // second handle so `hasEmbedding()` genuinely takes its lazy-prepare lock-upgrade path.
        const auto openUnpreparedWithSeededRow = [&](SqliteVecBackend& backend,
                                                     const std::string& tag) {
            const std::string dbPath = createTempDbPath(tag);
            REQUIRE(backend.initialize(dbPath).has_value());
            SqliteVecBackend::Config seedCfg;
            seedCfg.embedding_dim = 4;
            SqliteVecBackend seeder(seedCfg);
            REQUIRE(seeder.initialize(dbPath).has_value());
            REQUIRE(seeder.createTables(4).has_value());
            REQUIRE(seeder.insertVector(makeDocVector("c_0", "d_0", query)).has_value());
            seeder.close();
        };

        // First verify the lazy prepare path works normally when `stmt_has_embedding_` is null.
        {
            SqliteVecBackend backend;
            openUnpreparedWithSeededRow(backend, "has_embedding_lazy_upgrade");
            auto res = backend.hasEmbedding("d_0");
            REQUIRE(res.has_value());
            CHECK(res.value());
        }

        // Race the lazy prepare lock-upgrade branch against concurrent close().
        for (int iter = 0; iter < 25; ++iter) {
            SqliteVecBackend backend;
            openUnpreparedWithSeededRow(backend, "has_embedding_lazy_race_" + std::to_string(iter));

            std::atomic<bool> go{false};
            std::atomic<bool> unexpectedErr{false};

            std::thread tHas([&] {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                auto r = backend.hasEmbedding("d_0");
                if (!r && r.error().code != yams::ErrorCode::NotInitialized) {
                    unexpectedErr.store(true);
                }
            });
            std::thread tClose([&] {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                backend.close();
            });

            go.store(true, std::memory_order_release);
            tHas.join();
            tClose.join();

            CHECK_FALSE(unexpectedErr.load());
        }
    }
}

TEST_CASE_METHOD(HardeningFixture,
                 "dropTableGroups rollback and partial drop preserve working deleteVector and "
                 "deleteVectorsByDocument",
                 "[unit][vector][hardening][rollback][catch2]") {
    const auto seedBackend = [this](SqliteVecBackend& backend, const std::string& tag) {
        REQUIRE(backend.initialize(createTempDbPath(tag)).has_value());
        REQUIRE(backend.createTables(4).has_value());
        REQUIRE(backend
                    .insertVector(
                        makeDocVector("chunk_a1", "doc_a", makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f)))
                    .has_value());
        REQUIRE(backend
                    .insertVector(
                        makeDocVector("chunk_a2", "doc_a", makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f)))
                    .has_value());
        REQUIRE(backend
                    .insertVector(
                        makeDocVector("chunk_b1", "doc_b", makeUnitVec4(0.0f, 0.0f, 1.0f, 0.0f)))
                    .has_value());
        auto countRes = backend.getVectorCount();
        REQUIRE(countRes.has_value());
        REQUIRE(countRes.value() == 3u);
    };

    const auto rawVectorCount = [](sqlite3* db) -> size_t {
        sqlite3_stmt* stmt = nullptr;
        REQUIRE(sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM vectors", -1, &stmt, nullptr) ==
                SQLITE_OK);
        const int stepRc = sqlite3_step(stmt);
        const auto count =
            stepRc == SQLITE_ROW ? static_cast<size_t>(sqlite3_column_int64(stmt, 0)) : 0u;
        sqlite3_finalize(stmt);
        REQUIRE(stepRc == SQLITE_ROW);
        return count;
    };

    const auto assertDeletesWork = [&](SqliteVecBackend& backend) {
        sqlite3* db = backend.getDbHandle();
        REQUIRE(db != nullptr);
        REQUIRE(rawVectorCount(db) == 3u);

        REQUIRE(backend.deleteVector("chunk_a1").has_value());
        CHECK(rawVectorCount(db) == 2u);
        auto afterChunkDelete = backend.getVector("chunk_a1");
        REQUIRE(afterChunkDelete.has_value());
        CHECK_FALSE(afterChunkDelete.value().has_value());

        auto countAfterChunk = backend.getVectorCount();
        REQUIRE(countAfterChunk.has_value());
        CHECK(countAfterChunk.value() == 2u);

        REQUIRE(backend.deleteVectorsByDocument("doc_b").has_value());
        CHECK(rawVectorCount(db) == 1u);
        auto docBRows = backend.getVectorsByDocument("doc_b");
        REQUIRE(docBRows.has_value());
        CHECK(docBRows.value().empty());

        auto countAfterDoc = backend.getVectorCount();
        REQUIRE(countAfterDoc.has_value());
        CHECK(countAfterDoc.value() == 1u);
    };

    SECTION("Failed dropTableGroups inside active explicit transaction restores statements") {
        SqliteVecBackend backend;
        seedBackend(backend, "drop_tx_fail");

        REQUIRE(backend.beginTransaction().has_value());
        auto dropRes = backend.dropTableGroups(VectorTableGroups::all());
        REQUIRE_FALSE(dropRes.has_value());
        CHECK(dropRes.error().code == yams::ErrorCode::DatabaseError);
        REQUIRE(backend.commitTransaction().has_value());

        REQUIRE(backend.tablesExist());
        assertDeletesWork(backend);
    }

    SECTION("Rolled-back dropTableGroups via COMMIT hook restores statements") {
        SqliteVecBackend backend;
        seedBackend(backend, "drop_commit_abort");

        sqlite3* db = backend.getDbHandle();
        REQUIRE(db != nullptr);
        std::atomic<bool> hookFired{false};
        auto abortCommit = [](void* ctx) -> int {
            static_cast<std::atomic<bool>*>(ctx)->store(true);
            return 1;
        };

        yams::Result<void> dropRes;
        {
            CommitHookGuard guard(db, abortCommit, &hookFired);
            dropRes = backend.dropTableGroups(VectorTableGroups::all());
        }
        REQUIRE(hookFired.load());
        REQUIRE_FALSE(dropRes.has_value());
        CHECK(dropRes.error().code == yams::ErrorCode::DatabaseError);
        REQUIRE(backend.tablesExist());

        assertDeletesWork(backend);
    }

    SECTION("Successful non-vectors dropTableGroups restores statements for reads and deletes") {
        SqliteVecBackend backend;
        seedBackend(backend, "drop_partial_restore");

        REQUIRE(backend.dropTableGroups(VectorTableGroups{.simeonPq = true}).has_value());
        REQUIRE(backend.tablesExist());

        // Cached read statements must work immediately before any write/delete call.
        auto countBeforeDelete = backend.getVectorCount();
        REQUIRE(countBeforeDelete.has_value());
        CHECK(countBeforeDelete.value() == 3u);

        auto vecBeforeDelete = backend.getVector("chunk_a1");
        REQUIRE(vecBeforeDelete.has_value());
        CHECK(vecBeforeDelete.value().has_value());

        auto docARowsBeforeDelete = backend.getVectorsByDocument("doc_a");
        REQUIRE(docARowsBeforeDelete.has_value());
        CHECK(docARowsBeforeDelete.value().size() == 2u);

        auto statsBeforeDelete = backend.getStats();
        REQUIRE(statsBeforeDelete.has_value());
        CHECK(statsBeforeDelete.value().total_vectors == 3u);

        assertDeletesWork(backend);
    }
}

TEST_CASE_METHOD(HardeningFixture,
                 "Cross-thread mutations rejected while explicit transaction is owned by another "
                 "thread",
                 "[unit][vector][hardening][transactions][catch2]") {
    SqliteVecBackend backend;
    REQUIRE(backend.initialize(createTempDbPath("tx_owner_symmetry")).has_value());
    REQUIRE(backend.createTables(4).has_value());

    REQUIRE(
        backend
            .insertVector(makeDocVector("chunk_tx", "doc_tx", makeUnitVec4(1.0f, 0.0f, 0.0f, 0.0f)))
            .has_value());
    auto entity = makeEntityVector("fn_tx", "doc_tx", makeUnitVec4(0.0f, 1.0f, 0.0f, 0.0f));
    REQUIRE(backend.insertEntityVector(entity).has_value());

    REQUIRE(backend.beginTransaction().has_value());

    yams::Result<void> markStaleRes;
    yams::Result<void> insertEntityRes;
    yams::Result<void> deleteByNodeRes;
    yams::Result<void> deleteByDocRes;
    yams::Result<void> markEntityStaleRes;
    yams::Result<void> dropGroupsRes;

    std::thread worker([&] {
        markStaleRes = backend.markAsStale("chunk_tx");
        insertEntityRes = backend.insertEntityVector(
            makeEntityVector("fn_other", "doc_other", makeUnitVec4(0.0f, 0.0f, 1.0f, 0.0f)));
        deleteByNodeRes = backend.deleteEntityVectorsByNode("fn_tx");
        deleteByDocRes = backend.deleteEntityVectorsByDocument("doc_tx");
        markEntityStaleRes = backend.markEntityAsStale("fn_tx");
        dropGroupsRes = backend.dropTableGroups(VectorTableGroups{.entityVectors = true});
    });
    worker.join();

    REQUIRE_FALSE(markStaleRes.has_value());
    CHECK(markStaleRes.error().code == yams::ErrorCode::InvalidState);
    REQUIRE_FALSE(insertEntityRes.has_value());
    CHECK(insertEntityRes.error().code == yams::ErrorCode::InvalidState);
    REQUIRE_FALSE(deleteByNodeRes.has_value());
    CHECK(deleteByNodeRes.error().code == yams::ErrorCode::InvalidState);
    REQUIRE_FALSE(deleteByDocRes.has_value());
    CHECK(deleteByDocRes.error().code == yams::ErrorCode::InvalidState);
    REQUIRE_FALSE(markEntityStaleRes.has_value());
    CHECK(markEntityStaleRes.error().code == yams::ErrorCode::InvalidState);
    REQUIRE_FALSE(dropGroupsRes.has_value());
    CHECK(dropGroupsRes.error().code == yams::ErrorCode::InvalidState);

    REQUIRE(backend.commitTransaction().has_value());

    // After transaction closes, operations succeed cleanly on the owner thread.
    REQUIRE(backend.markAsStale("chunk_tx").has_value());
    REQUIRE(backend.markEntityAsStale("fn_tx").has_value());
    REQUIRE(backend
                .insertEntityVector(
                    makeEntityVector("fn_after", "doc_tx", makeUnitVec4(0.0f, 0.0f, 0.0f, 1.0f)))
                .has_value());
    REQUIRE(backend.deleteEntityVectorsByNode("fn_tx").has_value());
    REQUIRE(backend.deleteEntityVectorsByDocument("doc_tx").has_value());
    auto remainingEntities = backend.getEntityVectorCount();
    REQUIRE(remainingEntities.has_value());
    CHECK(remainingEntities.value() == 0u);
}
