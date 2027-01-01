// Idle maintenance run by RepairService: vectors.db VACUUM and session expiry.

#include <catch2/catch_test_macros.hpp>

#include "../../common/metadata_test_db.h"
#include "../../common/test_helpers_catch2.h"

#include <yams/api/content_store_builder.h>
#include <yams/app/services/session_service.hpp>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/repair/repair_plan_builder.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/sqlite_vacuum.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/storage/storage_engine.h>
#include <yams/vector/vector_database.h>

#include <nlohmann/json.hpp>

#include <sqlite3.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using namespace yams::daemon;
namespace fs = std::filesystem;

namespace {

constexpr std::uint64_t kPageSize = 4096;
constexpr std::uint64_t kGiB = 1024ULL * 1024 * 1024;

// A policy small enough for a test file: any file with >= 64 KiB of free pages and a 10%
// free ratio qualifies.
SqliteVacuumPolicy smallFilePolicy() {
    SqliteVacuumPolicy policy;
    policy.minDatabaseBytes = 0;
    policy.minReclaimableBytes = 64 * 1024;
    policy.minReclaimableRatio = 0.10;
    return policy;
}

void execOrFail(sqlite3* db, const char* sql) {
    char* err = nullptr;
    const int rc = sqlite3_exec(db, sql, nullptr, nullptr, &err);
    INFO(sql << " -> " << (err ? err : "ok"));
    sqlite3_free(err);
    REQUIRE(rc == SQLITE_OK);
}

// Keep a few thousand live rows (so VACUUM has real copying to do) and add ~4 MiB of blobs
// that are then deleted, leaving most pages on the freelist.
void addReclaimableFreePages(const fs::path& path) {
    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open_v2(path.string().c_str(), &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                            nullptr) == SQLITE_OK);
    execOrFail(db, "PRAGMA journal_mode=WAL");
    execOrFail(db, "CREATE TABLE IF NOT EXISTS filler(id INTEGER PRIMARY KEY, payload BLOB)");
    execOrFail(db, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < "
                   "1024) INSERT INTO filler(payload) SELECT zeroblob(4096) FROM n");
    execOrFail(db, "CREATE TABLE IF NOT EXISTS live_rows(id INTEGER PRIMARY KEY, label TEXT)");
    execOrFail(db, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < "
                   "4000) INSERT INTO live_rows(label) SELECT 'row-' || i FROM n");
    execOrFail(db, "DELETE FROM filler");
    execOrFail(db, "PRAGMA wal_checkpoint(TRUNCATE)");
    sqlite3_close_v2(db);
}

std::uint64_t fileBytes(const fs::path& path) {
    return static_cast<std::uint64_t>(fs::file_size(path));
}

using namespace std::chrono_literals;

// Overrides the global governor pressure level and restores Normal on scope exit, so a failed
// assertion cannot leak the override into later cases.
class ScopedPressureLevel {
public:
    explicit ScopedPressureLevel(ResourcePressureLevel level) {
        ResourceGovernor::instance().testing_setPressureState(level,
                                                              std::chrono::steady_clock::now());
    }
    ~ScopedPressureLevel() {
        ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                              std::chrono::steady_clock::now());
    }
    ScopedPressureLevel(const ScopedPressureLevel&) = delete;
    ScopedPressureLevel& operator=(const ScopedPressureLevel&) = delete;
};

std::int64_t epochSeconds(std::chrono::system_clock::time_point when) {
    return std::chrono::duration_cast<std::chrono::seconds>(when.time_since_epoch()).count();
}

// Write a session file the way SessionService does, last touched `idle` ago.
void writeSession(const fs::path& dir, const std::string& name, std::chrono::hours idle,
                  nlohmann::json extra = nlohmann::json::object()) {
    const auto touched = std::chrono::system_clock::now() - idle;
    nlohmann::json j = {{"name", name},
                        {"state", "closed"},
                        {"createdTime", epochSeconds(touched)},
                        {"lastOpenedTime", epochSeconds(touched)},
                        {"lastClosedTime", 0},
                        {"selectors", nlohmann::json::array()},
                        {"materialized", nlohmann::json::array()}};
    j.update(extra);
    const auto path = dir / (name + ".json");
    std::ofstream(path) << j.dump(2);
    fs::last_write_time(path, fs::file_time_type::clock::now() - idle);
}

bool contains(const std::vector<std::string>& names, const std::string& name) {
    return std::find(names.begin(), names.end(), name) != names.end();
}

// A session store shaped like the audited machine: per-run tool sessions plus a few that must
// survive expiry.
struct SessionStore {
    yams::test::TempDirGuard tmp{"yams_session_expiry_"};
    fs::path dir{tmp.path() / "sessions"};
    fs::path watchedDir{tmp.path() / "project"};

    SessionStore() {
        fs::create_directories(dir);
        fs::create_directories(watchedDir);
        std::ofstream(dir / "index.json") << R"({"current": "active-now"})";
        fs::last_write_time(dir / "index.json", fs::file_time_type::clock::now() - 24h * 90);

        writeSession(dir, "opencode-1a2b", 24h * 40);
        writeSession(dir, "mcp-grep-hot-7f", 24h * 45);
        writeSession(dir, "active-now", 24h * 60); // current, however old
        writeSession(dir, "used-yesterday", 24h);
        writeSession(dir, "watching-project", 24h * 60,
                     {{"watch", {{"enabled", true}, {"interval_ms", 2000}}},
                      {"selectors", {{{"path", watchedDir.string()}}}}});
        writeSession(dir, "watching-deleted-dir", 24h * 60,
                     {{"watch", {{"enabled", true}, {"interval_ms", 2000}}},
                      {"selectors", {{{"path", (tmp.path() / "gone").string()}}}}});
        writeSession(dir, "owns-documents", 24h * 60);
        std::ofstream(dir / "corrupt.json") << "{ not json";
        fs::last_write_time(dir / "corrupt.json", fs::file_time_type::clock::now() - 24h * 90);
    }
};

} // namespace

TEST_CASE("shouldVacuumSqlite keeps the yams.db thresholds",
          "[daemon][repair][maintenance][vacuum][catch2]") {
    const SqliteVacuumPolicy policy;

    SECTION("large file with mostly free pages is worth it") {
        // The audited install: vectors.db 39.7 GB with 48% free pages.
        const std::uint64_t dbBytes = 397ULL * kGiB / 10;
        const std::uint64_t pages = dbBytes / kPageSize;
        CHECK(shouldVacuumSqlite(dbBytes, pages, pages * 48 / 100, kPageSize, policy));
    }
    SECTION("small files are never vacuumed") {
        CHECK_FALSE(shouldVacuumSqlite(256ULL * 1024 * 1024, 65'536, 60'000, kPageSize, policy));
    }
    SECTION("a low free-page ratio is not worth a rewrite") {
        const std::uint64_t pages = 8ULL * kGiB / kPageSize;
        CHECK_FALSE(shouldVacuumSqlite(8ULL * kGiB, pages, pages / 20, kPageSize, policy));
    }
    SECTION("trailing bytes past the logical end count as reclaimable") {
        CHECK(shouldVacuumSqlite(600ULL * 1024 * 1024, 8, 0, kPageSize, policy));
    }
    SECTION("inconsistent statistics are rejected") {
        CHECK_FALSE(shouldVacuumSqlite(2ULL * kGiB, 10, 11, kPageSize, policy));
        CHECK_FALSE(shouldVacuumSqlite(2ULL * kGiB, 0, 0, kPageSize, policy));
        CHECK_FALSE(shouldVacuumSqlite(2ULL * kGiB, 10, 5, 0, policy));
    }
    SECTION("free disk must exceed the current file size") {
        CHECK(hasSpaceForSqliteVacuum(10 * kGiB, 10 * kGiB + 1));
        CHECK_FALSE(hasSpaceForSqliteVacuum(10 * kGiB, 10 * kGiB));
        CHECK_FALSE(hasSpaceForSqliteVacuum(10 * kGiB, kGiB));
    }
}

TEST_CASE("vacuumSqliteFileIfUseful reclaims free pages and yields to work",
          "[daemon][repair][maintenance][vacuum][catch2]") {
    yams::test::TempDirGuard tmp("yams_sqlite_vacuum_");
    const auto dbPath = tmp.path() / "vectors.db";
    addReclaimableFreePages(dbPath);
    const auto before = fileBytes(dbPath);
    REQUIRE(before > 2ULL * 1024 * 1024);

    SECTION("the default policy leaves a small file alone") {
        const auto outcome = vacuumSqliteFileIfUseful(dbPath, SqliteVacuumPolicy{}, {});
        CHECK(outcome.status == SqliteVacuumStatus::NotNeeded);
        CHECK(fileBytes(dbPath) == before);
    }
    SECTION("a qualifying file is rewritten and shrinks") {
        const auto outcome = vacuumSqliteFileIfUseful(dbPath, smallFilePolicy(), {});
        CHECK(outcome.status == SqliteVacuumStatus::Vacuumed);
        CHECK(outcome.bytesBefore == before);
        CHECK(outcome.bytesAfter < before / 4);
        CHECK(fileBytes(dbPath) == outcome.bytesAfter);
    }
    SECTION("an abort request rolls the VACUUM back") {
        const auto outcome =
            vacuumSqliteFileIfUseful(dbPath, smallFilePolicy(), [] { return true; });
        CHECK(outcome.status == SqliteVacuumStatus::Interrupted);
        CHECK(fileBytes(dbPath) == before);
    }
    SECTION("a live writer makes it back off instead of waiting") {
        sqlite3* writer = nullptr;
        REQUIRE(sqlite3_open_v2(dbPath.string().c_str(), &writer, SQLITE_OPEN_READWRITE, nullptr) ==
                SQLITE_OK);
        execOrFail(writer, "BEGIN IMMEDIATE");
        const auto outcome = vacuumSqliteFileIfUseful(dbPath, smallFilePolicy(), {});
        execOrFail(writer, "ROLLBACK");
        sqlite3_close_v2(writer);
        CHECK(outcome.status == SqliteVacuumStatus::Busy);
        CHECK(fileBytes(dbPath) == before);
    }
    SECTION("a missing file is never created") {
        const auto missing = tmp.path() / "absent.db";
        const auto outcome = vacuumSqliteFileIfUseful(missing, smallFilePolicy(), {});
        CHECK(outcome.status == SqliteVacuumStatus::OpenFailed);
        CHECK_FALSE(fs::exists(missing));
    }
}

TEST_CASE("vectors.db VACUUM is admitted only while the daemon is idle",
          "[daemon][repair][maintenance][vacuum][catch2]") {
    RepairService::VectorVacuumSignals idle;
    idle.maintenanceAllowed = true;
    idle.pressure = ResourcePressureLevel::Normal;
    CHECK(RepairService::vectorVacuumAdmitted(idle));

    auto busy = idle;
    busy.shuttingDown = true;
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.maintenanceAllowed = false; // a client is connected
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.pressure = ResourcePressureLevel::Warning;
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.embeddingQueued = 1;
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.embeddingInFlight = 1;
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.indexMutating = true; // rebuild or bulk load owns the vector connection
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.repairInProgress = true;
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));

    busy = idle;
    busy.hostDeferred = true; // another process is keeping the host busy
    CHECK_FALSE(RepairService::vectorVacuumAdmitted(busy));
}

TEST_CASE("RepairService maintenance vacuums the live vectors.db when idle",
          "[daemon][repair][maintenance][vacuum][catch2]") {
    yams::test::ScopedEnvVar vectorsOn("YAMS_DISABLE_VECTORS", std::nullopt);
    yams::test::ScopedEnvVar vectorsOnAlias("YAMS_DISABLE_VECTOR_DB", std::nullopt);
    yams::test::ScopedEnvVar vectorsOnSingular("YAMS_DISABLE_VECTOR", std::nullopt);
    yams::test::ScopedEnvVar onDisk("YAMS_VDB_IN_MEMORY", std::nullopt);
    // CI runs the unit lanes with sqlite-vec init skipped; this case needs real vector tables.
    yams::test::ScopedEnvVar vecInit("YAMS_SQLITE_VEC_SKIP_INIT", std::nullopt);
    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                          std::chrono::steady_clock::now());

    yams::test::TempDirGuard tmp("yams_repair_vacuum_");
    const auto dbPath = tmp.path() / "vectors.db";

    yams::vector::VectorDatabaseConfig vcfg;
    vcfg.database_path = dbPath.string();
    vcfg.embedding_dim = 8;
    auto vectorDb = std::make_shared<yams::vector::VectorDatabase>(vcfg);
    REQUIRE(vectorDb->initialize());
    addReclaimableFreePages(dbPath);
    const auto before = fileBytes(dbPath);

    std::size_t activeConnections = 0;
    std::size_t queuedEmbeddings = 0;
    RepairServiceContext ctx;
    ctx.getVectorDatabase = [vectorDb] { return vectorDb; };
    ctx.getEmbeddingQueuedJobs = [&queuedEmbeddings] { return queuedEmbeddings; };
    ctx.getEmbeddingInFlightJobs = [] { return std::size_t{0}; };

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.dataDir = tmp.path();
    RepairService service(ctx, nullptr, [&activeConnections] { return activeConnections; }, cfg);
    service.testing_setVectorVacuumPolicy(smallFilePolicy());

    SECTION("a connected client defers it") {
        activeConnections = 1;
        CHECK_FALSE(service.testing_runVectorVacuumMaintenance().has_value());
        CHECK(fileBytes(dbPath) == before);
    }
    SECTION("queued embedding writes defer it") {
        queuedEmbeddings = 3;
        CHECK_FALSE(service.testing_runVectorVacuumMaintenance().has_value());
        CHECK(fileBytes(dbPath) == before);
    }
    SECTION("an idle daemon reclaims the free pages and the database stays usable") {
        const auto outcome = service.testing_runVectorVacuumMaintenance();
        REQUIRE(outcome.has_value());
        CHECK(outcome->status == SqliteVacuumStatus::Vacuumed);
        CHECK(fileBytes(dbPath) < before / 4);

        yams::vector::VectorRecord record;
        record.chunk_id = "chunk-after-vacuum";
        record.document_hash = std::string(64, 'a');
        record.embedding = std::vector<float>(8, 0.5f);
        record.content = "still writable";
        CHECK(vectorDb->insertVector(record));
        CHECK(vectorDb->getVectorCount() == 1);
    }
    SECTION("vectors disabled by configuration leaves the file alone") {
        yams::test::ScopedEnvVar disabled("YAMS_DISABLE_VECTORS", std::string("1"));
        CHECK_FALSE(service.testing_runVectorVacuumMaintenance().has_value());
        CHECK(fileBytes(dbPath) == before);
    }
    vectorDb->close();
}

TEST_CASE("expireIdleSessions deletes only idle, unowned, unwatched sessions",
          "[daemon][repair][maintenance][sessions][catch2]") {
    SessionStore store;
    yams::app::services::SessionExpiryOptions options;
    options.maxIdle = 24h * 30;
    options.hasSessionDocuments = [](const std::string& name) { return name == "owns-documents"; };

    const auto result = yams::app::services::expireIdleSessions(store.dir, options);

    CHECK(contains(result.expired, "opencode-1a2b"));
    CHECK(contains(result.expired, "mcp-grep-hot-7f"));
    CHECK(contains(result.expired, "watching-deleted-dir"));
    CHECK(result.expired.size() == 3);
    CHECK_FALSE(fs::exists(store.dir / "opencode-1a2b.json"));
    CHECK_FALSE(fs::exists(store.dir / "mcp-grep-hot-7f.json"));

    for (const char* kept : {"active-now", "used-yesterday", "watching-project", "owns-documents",
                             "corrupt", "index"}) {
        INFO(kept);
        CHECK(fs::exists(store.dir / (std::string(kept) + ".json")));
    }
    CHECK(result.kept == 5);
}

TEST_CASE("expireIdleSessions keeps everything when ownership cannot be checked",
          "[daemon][repair][maintenance][sessions][catch2]") {
    SessionStore store;
    yams::app::services::SessionExpiryOptions options;
    options.maxIdle = 24h * 30;
    CHECK(yams::app::services::expireIdleSessions(store.dir, options).expired.empty());

    options.hasSessionDocuments = [](const std::string&) { return false; };
    options.maxIdle = std::chrono::system_clock::duration::zero(); // expiry disabled
    CHECK(yams::app::services::expireIdleSessions(store.dir, options).expired.empty());
    CHECK(fs::exists(store.dir / "opencode-1a2b.json"));

    CHECK(yams::app::services::expireIdleSessions(store.tmp.path() / "missing", options)
              .expired.empty());
}

TEST_CASE("RepairService maintenance expires idle sessions using document ownership",
          "[daemon][repair][maintenance][sessions][catch2]") {
    SessionStore store;
    const auto dbPath = store.tmp.path() / "yams.db";
    yams::metadata::ConnectionPoolConfig poolConfig;
    poolConfig.minConnections = 1;
    poolConfig.maxConnections = 2;
    auto pool = std::make_unique<yams::metadata::ConnectionPool>(dbPath.string(), poolConfig);
    REQUIRE(pool->initialize().has_value());
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(*pool);

    yams::metadata::DocumentInfo doc;
    doc.filePath = (store.tmp.path() / "note.md").string();
    doc.fileName = "note.md";
    doc.fileExtension = ".md";
    doc.fileSize = 4;
    doc.sha256Hash = std::string(64, 'b');
    doc.mimeType = "text/markdown";
    auto docId = repo->insertDocument(doc);
    REQUIRE(docId.has_value());
    REQUIRE(repo->setMetadata(docId.value(), "session_id",
                              yams::metadata::MetadataValue(std::string("owns-documents")))
                .has_value());

    std::size_t activeConnections = 0;
    RepairServiceContext ctx;
    ctx.getMetadataRepo = [repo] { return repo; };
    RepairService::Config cfg;
    cfg.enable = true;
    cfg.dataDir = store.tmp.path();
    cfg.sessionsDir = store.dir;
    RepairService service(ctx, nullptr, [&activeConnections] { return activeConnections; }, cfg);

    SECTION("a connected client defers it") {
        activeConnections = 1;
        CHECK_FALSE(service.testing_runSessionExpiryMaintenance().has_value());
        CHECK(fs::exists(store.dir / "opencode-1a2b.json"));
    }
    SECTION("an idle daemon expires the tool sessions but not the one owning documents") {
        const auto result = service.testing_runSessionExpiryMaintenance();
        REQUIRE(result.has_value());
        CHECK(contains(result->expired, "opencode-1a2b"));
        CHECK(contains(result->expired, "mcp-grep-hot-7f"));
        CHECK_FALSE(contains(result->expired, "owns-documents"));
        CHECK(fs::exists(store.dir / "owns-documents.json"));
        CHECK(fs::exists(store.dir / "active-now.json"));
    }

    repo.reset();
    pool->shutdown();
}

TEST_CASE("Background path-tree repair is admitted only while the daemon is idle",
          "[daemon][repair][maintenance][path-tree][catch2]") {
    RepairService::PathTreeRepairSignals idle;
    idle.maintenanceAllowed = true;
    idle.pressure = ResourcePressureLevel::Normal;
    CHECK(RepairService::pathTreeRepairAdmitted(idle));

    auto busy = idle;
    busy.shuttingDown = true;
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));

    busy = idle;
    busy.maintenanceAllowed = false; // a client is connected
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));

    busy = idle;
    busy.pressure = ResourcePressureLevel::Warning;
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));

    busy = idle;
    busy.repairInProgress = true; // `yams repair` may be rebuilding the path tree itself
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));

    busy = idle;
    busy.startupScanInFlight = true; // the startup scan is RepairScan work too
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));

    busy = idle;
    busy.hostDeferred = true;
    CHECK_FALSE(RepairService::pathTreeRepairAdmitted(busy));
}

TEST_CASE("RepairService maintenance restores missing path-tree nodes in batches",
          "[daemon][repair][maintenance][path-tree][catch2]") {
    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                          std::chrono::steady_clock::now());
    const auto dbPath =
        yams::test::migrated_metadata_db_template().clone("yams_repair_path_tree_db_");
    yams::metadata::ConnectionPoolConfig poolConfig;
    poolConfig.minConnections = 1;
    poolConfig.maxConnections = 2;
    auto pool = std::make_unique<yams::metadata::ConnectionPool>(dbPath.string(), poolConfig);
    REQUIRE(pool->initialize().has_value());
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);

    // insertDocument does not write the path tree: these model documents whose upsert was lost.
    for (int i = 0; i < 5; ++i) {
        yams::metadata::DocumentInfo doc;
        doc.filePath = "/notes/note-" + std::to_string(i) + ".md";
        doc.fileName = "note-" + std::to_string(i) + ".md";
        doc.fileExtension = ".md";
        doc.fileSize = 4;
        doc.sha256Hash = std::string(63, 'c') + std::to_string(i);
        doc.mimeType = "text/markdown";
        REQUIRE(repo->insertDocument(doc).has_value());
    }
    auto missing = [&repo] {
        auto count = repo->countDocsMissingPathTree();
        REQUIRE(count.has_value());
        return count.value();
    };
    REQUIRE(missing() == 5);

    std::size_t activeConnections = 0;
    // Set by a section to issue an on-demand repair while the background batch is running.
    RepairService* probeService = nullptr;
    std::optional<RepairResponse> probeResponse;
    RepairServiceContext ctx;
    ctx.getMetadataRepo = [repo, &probeService, &probeResponse] {
        if (probeService && !probeResponse) {
            RepairRequest request;
            request.repairPathTree = true;
            probeResponse = probeService->executeRepair(request, {});
        }
        return repo;
    };
    RepairService::Config cfg;
    cfg.enable = true;
    cfg.pathTreeRepairBatch = 2;
    StateComponent state;
    RepairService service(ctx, &state, [&activeConnections] { return activeConnections; }, cfg);

    SECTION("an on-demand repair holding the gate defers it") {
        REQUIRE(service.testing_claimRepairGate());
        CHECK_FALSE(service.testing_runPathTreeRepairBatch().has_value());
        CHECK(missing() == 5);
        service.testing_releaseRepairGate();
        CHECK(service.testing_runPathTreeRepairBatch().has_value());
        CHECK(missing() == 3);
    }
    SECTION("a running batch holds the gate, so an on-demand repair is told to retry") {
        probeService = &service;
        auto batch = service.testing_runPathTreeRepairBatch();
        REQUIRE(batch.has_value());
        REQUIRE(probeResponse.has_value());
        CHECK_FALSE(probeResponse->success);
        REQUIRE(probeResponse->errors.size() == 1);
        CHECK(probeResponse->errors.front().find("Retry") != std::string::npos);
        CHECK(missing() == 3); // only the background batch wrote
        // The gate is released once the batch returns.
        CHECK_FALSE(service.isRepairInProgress());
    }

    SECTION("a connected client defers it") {
        activeConnections = 1;
        CHECK_FALSE(service.testing_runPathTreeRepairBatch().has_value());
        CHECK(missing() == 5);
    }
    SECTION("resource pressure defers it") {
        ScopedPressureLevel warning(ResourcePressureLevel::Warning);
        CHECK_FALSE(service.testing_runPathTreeRepairBatch().has_value());
        CHECK(missing() == 5);
    }
    SECTION("an idle daemon repairs one batch per call and resumes until the pass completes") {
        auto first = service.testing_runPathTreeRepairBatch();
        REQUIRE(first.has_value());
        CHECK_FALSE(first->finished);
        CHECK(first->nodesCreated == 2);
        CHECK(missing() == 3);

        // A client connecting mid-pass pauses it without losing the cursor.
        activeConnections = 1;
        CHECK_FALSE(service.testing_runPathTreeRepairBatch().has_value());
        CHECK(missing() == 3);
        activeConnections = 0;

        auto second = service.testing_runPathTreeRepairBatch();
        REQUIRE(second.has_value());
        CHECK_FALSE(second->finished);
        CHECK(second->nodesCreated == 4); // running totals of the pass

        auto third = service.testing_runPathTreeRepairBatch();
        REQUIRE(third.has_value());
        CHECK(third->finished);
        CHECK(third->documentsScanned == 5);
        CHECK(third->nodesCreated == 5);
        CHECK(third->errors == 0);
        CHECK(missing() == 0);
        CHECK(state.stats.repairPathTreeRepaired.load() == 5);
    }
    SECTION("on-demand rebuild reports progress, counts, and honors cancellation") {
        std::atomic<bool> cancel{true};
        auto canceled = service.testing_rebuildPathTree(false, {}, &cancel);
        CHECK(canceled.succeeded == 0);
        CHECK(canceled.message.find("canceled") != std::string::npos);
        CHECK(missing() == 5);

        auto dry = service.testing_rebuildPathTree(true, {}, nullptr);
        CHECK(dry.processed == 5);
        CHECK(missing() == 5);

        cancel = false;
        std::vector<RepairEvent> events;
        auto done = service.testing_rebuildPathTree(
            false, [&events](const RepairEvent& ev) { events.push_back(ev); }, &cancel);
        CHECK(done.processed == 5);
        CHECK(done.succeeded == 5);
        CHECK(done.failed == 0);
        REQUIRE(events.size() == 1); // one batch at the default batch size
        CHECK(events.front().operation == "path_tree");
        CHECK(events.front().succeeded == 5);
        CHECK(missing() == 0);
    }

    repo.reset();
    pool->shutdown();
    yams::test::remove_sqlite_artifacts(dbPath);
}

TEST_CASE("RepairService: cleanOrphanedChunks decodes CNRK-compressed manifests and refuses on "
          "corrupt manifests",
          "[daemon][repair][chunks][invariants][catch2]") {
    const auto dir = yams::test::make_temp_dir("yams_repair_chunks_cnrk_");
    struct DirGuard {
        fs::path path;
        ~DirGuard() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } guard{dir};

    const fs::path storageRoot = dir / "storage";
    const fs::path objectsRoot = storageRoot / "objects";
    const fs::path manifestsRoot = storageRoot / "manifests";
    fs::create_directories(objectsRoot / "aa");
    fs::create_directories(objectsRoot / "bb");
    fs::create_directories(objectsRoot / "cc");
    fs::create_directories(manifestsRoot / "11");
    fs::create_directories(manifestsRoot / "22");

    // Empty refs.db with valid schema (simulating refs.db drift so manifests are sole root).
    {
        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open_v2((storageRoot / "refs.db").string().c_str(), &db,
                                SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) == SQLITE_OK);
        execOrFail(db, "CREATE TABLE block_references ("
                       "block_hash TEXT PRIMARY KEY, ref_count INTEGER NOT NULL)");
        sqlite3_close_v2(db);
    }

    const std::string plainChunkHash = "aa" + std::string(62, '1');
    const std::string cnrkChunkHash = "bb" + std::string(62, '2');
    const std::string orphanChunkHash = "cc" + std::string(62, '3');
    const std::string plainFileHash = "11" + std::string(62, 'a');
    const std::string cnrkFileHash = "22" + std::string(62, 'b');

    auto writeBytes = [](const fs::path& p, std::span<const std::byte> data) {
        std::ofstream out(p, std::ios::binary | std::ios::trunc);
        REQUIRE(out.good());
        out.write(reinterpret_cast<const char*>(data.data()),
                  static_cast<std::streamsize>(data.size()));
        REQUIRE(out.good());
    };
    auto writeText = [](const fs::path& p, std::string_view text) {
        std::ofstream out(p, std::ios::binary | std::ios::trunc);
        REQUIRE(out.good());
        out.write(text.data(), static_cast<std::streamsize>(text.size()));
        REQUIRE(out.good());
    };

    const fs::path plainChunkPath = objectsRoot / "aa" / plainChunkHash.substr(2);
    const fs::path cnrkChunkPath = objectsRoot / "bb" / cnrkChunkHash.substr(2);
    const fs::path orphanChunkPath = objectsRoot / "cc" / orphanChunkHash.substr(2);
    writeText(plainChunkPath, "plain-chunk-data");
    writeText(cnrkChunkPath, "cnrk-chunk-data");
    writeText(orphanChunkPath, "orphan-chunk-data");

    yams::manifest::ManifestManager manifests(yams::manifest::ManifestManager::Config{});
    auto buildManifestBytes = [&](const std::string& fileHash, const std::string& chunkHash) {
        yams::manifest::Manifest m;
        m.version = yams::manifest::Manifest::CURRENT_VERSION;
        m.fileHash = fileHash;
        m.fileSize = 16;
        m.originalName = "sample.bin";
        m.mimeType = "application/octet-stream";
        m.chunks.push_back(yams::manifest::ChunkRef{.hash = chunkHash, .offset = 0, .size = 16});
        auto ser = manifests.serialize(m);
        REQUIRE(ser.has_value());
        return std::move(ser).value();
    };

    const auto plainManifestBytes = buildManifestBytes(plainFileHash, plainChunkHash);
    const auto cnrkRawManifestBytes = buildManifestBytes(cnrkFileHash, cnrkChunkHash);
    auto cnrkFramed = yams::compression::encodeFramedPayload(cnrkRawManifestBytes);
    REQUIRE(cnrkFramed.has_value());

    const fs::path plainManifestPath =
        manifestsRoot / "11" / (plainFileHash.substr(2) + ".manifest");
    const fs::path cnrkManifestPath = manifestsRoot / "22" / (cnrkFileHash.substr(2) + ".manifest");
    writeBytes(plainManifestPath, plainManifestBytes);
    writeBytes(cnrkManifestPath, cnrkFramed.value());

    StateComponent state;
    RepairServiceContext ctx{};
    RepairService::Config cfg{};
    cfg.dataDir = dir;
    RepairService service(ctx, &state, []() -> std::size_t { return 0; }, cfg);

    SECTION("decodes CNRK-compressed manifests, preserves referenced chunks, and deletes orphans") {
        auto res = service.testing_cleanOrphanedChunks(false);
        CHECK(res.failed == 0);
        CHECK(res.succeeded == 1);
        CHECK(fs::exists(plainChunkPath));
        CHECK(fs::exists(cnrkChunkPath));
        CHECK_FALSE(fs::exists(orphanChunkPath));
    }

    SECTION("refuses to delete any chunks when a CNRK manifest fails CRC verification") {
        auto corrupted = cnrkFramed.value();
        REQUIRE(!corrupted.empty());
        corrupted.back() ^= std::byte{0xFF};
        writeBytes(cnrkManifestPath, corrupted);

        auto res = service.testing_cleanOrphanedChunks(false);
        CHECK(res.failed == 1);
        CHECK(res.succeeded == 0);
        CHECK(res.message.find("Refused:") != std::string::npos);
        CHECK(fs::exists(plainChunkPath));
        CHECK(fs::exists(cnrkChunkPath));
        CHECK(fs::exists(orphanChunkPath));
    }

    SECTION("preserves freshly written orphan chunks within the mtime grace period") {
        // Fresh orphan chunk should be skipped when minAge is 300s.
        auto freshRes = service.testing_cleanOrphanedChunks(false, std::chrono::seconds{300});
        CHECK(freshRes.failed == 0);
        CHECK(freshRes.succeeded == 0);
        CHECK(freshRes.skipped >= 1);
        CHECK(fs::exists(orphanChunkPath));

        // Once the orphan chunk is older than minAge, it is cleaned up.
        fs::last_write_time(orphanChunkPath, fs::file_time_type::clock::now() - 600s);
        auto agedRes = service.testing_cleanOrphanedChunks(false, std::chrono::seconds{300});
        CHECK(agedRes.failed == 0);
        CHECK(agedRes.succeeded == 1);
        CHECK_FALSE(fs::exists(orphanChunkPath));
        CHECK(fs::exists(plainChunkPath));
        CHECK(fs::exists(cnrkChunkPath));
    }

    SECTION("preserves unmanifested direct blobs referenced in yams.db even when refs.db drifted") {
        const std::string directHash = "dd" + std::string(62, '4');
        fs::create_directories(objectsRoot / "dd");
        const fs::path directBlobPath = objectsRoot / "dd" / directHash.substr(2);
        writeText(directBlobPath, "direct-inline-blob");

        // Create yams.db with a live document referencing directHash (no manifest, not in refs.db).
        {
            sqlite3* mdb = nullptr;
            REQUIRE(sqlite3_open_v2((dir / "yams.db").string().c_str(), &mdb,
                                    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                                    nullptr) == SQLITE_OK);
            execOrFail(mdb, "CREATE TABLE documents (id INTEGER PRIMARY KEY, sha256_hash TEXT)");
            const std::string insertSql =
                "INSERT INTO documents (sha256_hash) VALUES ('" + directHash + "')";
            execOrFail(mdb, insertSql.c_str());
            sqlite3_close_v2(mdb);
        }

        auto res = service.testing_cleanOrphanedChunks(false);
        CHECK(res.failed == 0);
        CHECK(res.succeeded == 1); // only orphanChunkPath deleted
        CHECK(fs::exists(directBlobPath));
        CHECK(fs::exists(plainChunkPath));
        CHECK(fs::exists(cnrkChunkPath));
        CHECK_FALSE(fs::exists(orphanChunkPath));
    }

    SECTION("refuses to delete any chunks when yams.db exists but is corrupt") {
        writeText(dir / "yams.db", "not-a-valid-sqlite-database-header");
        auto res = service.testing_cleanOrphanedChunks(false);
        CHECK(res.failed > 0);
        CHECK(res.succeeded == 0);
        CHECK(res.message.find("Refused:") != std::string::npos);
        CHECK(fs::exists(orphanChunkPath));
    }
}

TEST_CASE("RepairService optimizeDatabase prunes bloated refs.db audit logs and reclaims pages",
          "[daemon][repair][maintenance][optimize][refsdb][catch2]") {
    yams::test::TempDirGuard tmp("yams_repair_optimize_refsdb_");
    const auto storageDir = tmp.path() / "storage";
    fs::create_directories(storageDir);
    const auto refsDbPath = storageDir / "refs.db";

    auto queryCount = [&](const char* sql) -> std::int64_t {
        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open_v2(refsDbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) ==
                SQLITE_OK);
        sqlite3_stmt* stmt = nullptr;
        REQUIRE(sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK);
        REQUIRE(sqlite3_step(stmt) == SQLITE_ROW);
        const auto val = sqlite3_column_int64(stmt, 0);
        sqlite3_finalize(stmt);
        sqlite3_close_v2(db);
        return val;
    };

    {
        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open_v2(refsDbPath.string().c_str(), &db,
                                SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) == SQLITE_OK);
        execOrFail(db, "PRAGMA auto_vacuum = INCREMENTAL");
        execOrFail(db, "PRAGMA journal_mode = WAL");
        execOrFail(db, R"(
            CREATE TABLE block_references (
                block_hash TEXT PRIMARY KEY,
                ref_count INTEGER NOT NULL DEFAULT 0,
                block_size INTEGER NOT NULL,
                uncompressed_size INTEGER,
                created_at INTEGER NOT NULL,
                last_accessed INTEGER NOT NULL,
                metadata TEXT
            );
            CREATE TABLE ref_transactions (
                transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_timestamp INTEGER NOT NULL,
                commit_timestamp INTEGER,
                state TEXT NOT NULL DEFAULT 'PENDING',
                description TEXT
            );
            CREATE TABLE ref_transaction_ops (
                op_id INTEGER PRIMARY KEY AUTOINCREMENT,
                transaction_id INTEGER NOT NULL,
                block_hash TEXT NOT NULL,
                operation TEXT NOT NULL,
                delta INTEGER NOT NULL DEFAULT 1,
                block_size INTEGER,
                timestamp INTEGER NOT NULL,
                FOREIGN KEY (transaction_id) REFERENCES ref_transactions(transaction_id)
            );
            CREATE TABLE ref_audit_log (
                log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp INTEGER NOT NULL,
                operation TEXT NOT NULL,
                block_hash TEXT,
                old_value INTEGER,
                new_value INTEGER,
                transaction_id INTEGER,
                details TEXT
            );
        )");
        execOrFail(db, R"(
            INSERT INTO block_references
                (block_hash, ref_count, block_size, uncompressed_size, created_at, last_accessed)
            VALUES ('hash_live_1', 2, 4096, 4096, 100, 100);
            INSERT INTO ref_transactions (start_timestamp, commit_timestamp, state)
            VALUES (100, 101, 'COMMITTED');
            INSERT INTO ref_transaction_ops
                (transaction_id, block_hash, operation, delta, block_size, timestamp)
            VALUES (1, 'hash_live_1', 'INCREMENT', 1, 4096, 100);
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500)
            INSERT INTO ref_audit_log (timestamp, operation, block_hash, old_value, new_value, details)
            SELECT i, 'UPDATE_REF_COUNT', 'hash_' || i, 0, 1, hex(zeroblob(2048)) FROM n;
            PRAGMA wal_checkpoint(TRUNCATE);
        )");
        sqlite3_close_v2(db);
    }

    const auto sizeBefore = fileBytes(refsDbPath);
    REQUIRE(queryCount("SELECT COUNT(*) FROM ref_audit_log") == 500);
    REQUIRE(queryCount("SELECT COUNT(*) FROM ref_transactions") == 1);
    REQUIRE(queryCount("SELECT COUNT(*) FROM ref_transaction_ops") == 1);

    StateComponent state;
    RepairServiceContext ctx{};
    RepairService::Config cfg{};
    cfg.dataDir = tmp.path();
    RepairService service(ctx, &state, []() -> std::size_t { return 0; }, cfg);

    SECTION("prunes ref_audit_log and committed ref_transactions/ops and shrinks file") {
        RepairRequest req;
        req.optimizeDb = true;
        auto resp = service.executeRepair(req, {});
        REQUIRE(resp.success);
        REQUIRE(resp.operationResults.size() == 1);
        CHECK(resp.operationResults[0].operation == "optimize");
        CHECK(resp.operationResults[0].succeeded == 1);
        CHECK(resp.operationResults[0].failed == 0);

        CHECK(queryCount("SELECT COUNT(*) FROM ref_audit_log") == 0);
        CHECK(queryCount("SELECT COUNT(*) FROM ref_transactions") == 0);
        CHECK(queryCount("SELECT COUNT(*) FROM ref_transaction_ops") == 0);
        CHECK(queryCount("SELECT COUNT(*) FROM block_references") == 1);
        CHECK(queryCount("PRAGMA auto_vacuum") == 2);
        CHECK(fileBytes(refsDbPath) < sizeBefore);
    }

    SECTION("preserves ref_transactions and ops when a PENDING transaction exists") {
        {
            sqlite3* db = nullptr;
            REQUIRE(sqlite3_open_v2(refsDbPath.string().c_str(), &db, SQLITE_OPEN_READWRITE,
                                    nullptr) == SQLITE_OK);
            execOrFail(db, R"(
                INSERT INTO ref_transactions (start_timestamp, state)
                VALUES (200, 'PENDING');
            )");
            sqlite3_close_v2(db);
        }

        RepairRequest req;
        req.optimizeDb = true;
        auto resp = service.executeRepair(req, {});
        REQUIRE(resp.success);
        REQUIRE(resp.operationResults.size() == 1);
        CHECK(resp.operationResults[0].succeeded == 1);
        CHECK(resp.operationResults[0].failed == 0);

        CHECK(queryCount("SELECT COUNT(*) FROM ref_audit_log") == 0);
        CHECK(queryCount("SELECT COUNT(*) FROM ref_transactions WHERE state = 'PENDING'") == 1);
        CHECK(queryCount("SELECT COUNT(*) FROM ref_transactions") == 2);
        CHECK(queryCount("SELECT COUNT(*) FROM ref_transaction_ops") == 1);
        CHECK(queryCount("SELECT COUNT(*) FROM block_references") == 1);
        CHECK(fileBytes(refsDbPath) < sizeBefore);
    }
}

TEST_CASE("RepairPlanBuilder tiers configure optimizeDb and dedupe correctly",
          "[daemon][repair][plan][catch2]") {
    repair::RepairHealthSnapshot health{};
    health.graphIntegrityOk = false;
    health.graphDocNodeGap = 3;
    health.semanticNeighborEdgeGap = 5;

    SECTION("buildFast keeps optimizeDb and repairDedupe disabled") {
        auto req = repair::RepairPlanBuilder::buildFast(health);
        CHECK(req.repairGraph);
        CHECK_FALSE(req.optimizeDb);
        CHECK_FALSE(req.repairDedupe);
        CHECK(repair::RepairPlanBuilder::hasWork(req));
    }

    SECTION("buildWarm keeps optimizeDb and repairDedupe disabled") {
        auto req = repair::RepairPlanBuilder::buildWarm(health, 3);
        CHECK(req.repairGraph);
        CHECK(req.repairTopology);
        CHECK(req.repairStuckDocs);
        CHECK(req.maxRetries == 3);
        CHECK_FALSE(req.optimizeDb);
        CHECK_FALSE(req.repairDedupe);
        CHECK(repair::RepairPlanBuilder::hasWork(req));
    }

    SECTION("buildCold enables optimizeDb while keeping repairDedupe disabled") {
        auto req = repair::RepairPlanBuilder::buildCold();
        CHECK(req.repairOrphans);
        CHECK(req.repairMime);
        CHECK(req.repairDownloads);
        CHECK(req.repairPathTree);
        CHECK(req.repairChunks);
        CHECK(req.repairBlockRefs);
        CHECK(req.optimizeDb);
        CHECK_FALSE(req.repairDedupe);
        CHECK(repair::RepairPlanBuilder::hasWork(req));
    }
}

TEST_CASE("RepairOperationRegistry supports dynamic priority ordering, override, and disable",
          "[daemon][repair][registry][catch2]") {
    using Reg = RepairOperationRegistry<int, std::vector<std::string>, int>;
    Reg reg;
    reg.upsert({.name = "low",
                .priority = 10,
                .matches = [](const int& v) { return v > 0; },
                .run =
                    [](std::vector<std::string>& log) {
                        log.push_back("low");
                        return 1;
                    }});
    reg.upsert({.name = "high",
                .priority = 50,
                .matches = [](const int& v) { return v > 0; },
                .run =
                    [](std::vector<std::string>& log) {
                        log.push_back("high");
                        return 2;
                    }});

    std::vector<std::string> log;
    for (const auto& entry : reg.plan(1)) {
        (void)entry->run(log);
    }
    REQUIRE(log.size() == 2);
    CHECK(log[0] == "high");
    CHECK(log[1] == "low");

    CHECK(reg.setEnabled("high", false));
    log.clear();
    for (const auto& entry : reg.plan(1)) {
        (void)entry->run(log);
    }
    REQUIRE(log.size() == 1);
    CHECK(log[0] == "low");

    // Runtime override via upsert replaces existing handler without changing count.
    reg.upsert({.name = "low",
                .priority = 10,
                .matches = [](const int& v) { return v > 0; },
                .run =
                    [](std::vector<std::string>& logOut) {
                        logOut.push_back("low-v2");
                        return 3;
                    }});
    CHECK(reg.size() == 2);
    log.clear();
    for (const auto& entry : reg.plan(1)) {
        (void)entry->run(log);
    }
    REQUIRE(log.size() == 1);
    CHECK(log[0] == "low-v2");
}

TEST_CASE("PeriodicMaintenanceScheduler enforces single scan slot and one-shot retirement",
          "[daemon][repair][scheduler][catch2]") {
    PeriodicMaintenanceScheduler sched;
    const auto t0 = PeriodicMaintenanceScheduler::Clock::now();
    int oneShotRuns = 0;
    int scanARuns = 0;
    int scanBRuns = 0;

    sched.add({.name = "oneshot",
               .usesScanSlot = false,
               .nextDue = t0,
               .enabled = []() { return true; },
               .run = [&]() -> PeriodicMaintenanceScheduler::RunOutcome {
                   ++oneShotRuns;
                   return {std::nullopt, true};
               }});
    sched.add({.name = "scan_noop",
               .usesScanSlot = true,
               .nextDue = t0,
               .enabled = []() { return true; },
               .run = []() -> PeriodicMaintenanceScheduler::RunOutcome {
                   return {std::chrono::hours{1}, false};
               }});
    sched.add({.name = "scan_a",
               .usesScanSlot = true,
               .nextDue = t0,
               .enabled = []() { return true; },
               .run = [&]() -> PeriodicMaintenanceScheduler::RunOutcome {
                   ++scanARuns;
                   return {std::chrono::hours{1}, true};
               }});
    sched.add({.name = "scan_b",
               .usesScanSlot = true,
               .nextDue = t0,
               .enabled = []() { return true; },
               .run = [&]() -> PeriodicMaintenanceScheduler::RunOutcome {
                   ++scanBRuns;
                   return {std::chrono::hours{1}, true};
               }});

    // First tick: oneshot + scan_a run; scan_b is deferred because scan slot is already taken.
    CHECK(sched.runDue(t0));
    CHECK(oneShotRuns == 1);
    CHECK(scanARuns == 1);
    CHECK(scanBRuns == 0);

    // Second tick immediately after: oneshot retired, scan_a not due yet, scan_b runs now.
    CHECK(sched.runDue(t0 + std::chrono::milliseconds{1}));
    CHECK(oneShotRuns == 1);
    CHECK(scanARuns == 1);
    CHECK(scanBRuns == 1);

    // Third tick: nothing due.
    CHECK_FALSE(sched.runDue(t0 + std::chrono::milliseconds{2}));
}

TEST_CASE("RepairService::cleanOrphanedChunks handles packed .ypk and fails closed when loose-only",
          "[daemon][repair][chunks][packed][catch2]") {
    yams::test::TempDirGuard tmp("yams_repair_packed_chunks_");
    const fs::path dir = tmp.path();
    const fs::path storageDir = dir / "storage";

    yams::api::ContentStoreConfig cfg;
    cfg.storagePath = storageDir;
    cfg.enableCompression = true;
    cfg.enableDeduplication = true;
    cfg.enablePackedStorage = true;
    cfg.packMaxObjectBytes = 64 * 1024;
    cfg.packSegmentBytes = 256 * 1024;
    auto packedStoreRes = yams::api::ContentStoreBuilder().withConfig(cfg).build();
    REQUIRE(packedStoreRes.has_value());
    std::shared_ptr<yams::api::IContentStore> packedStore(packedStoreRes.value().release());

    // Store a referenced packed doc + an unreferenced packed orphan chunk directly via engine.
    std::vector<std::byte> liveBytes(2048, std::byte{'K'});
    auto liveRes =
        packedStore->storeBytes(liveBytes, yams::api::ContentMetadata{.name = "live.txt"});
    REQUIRE(liveRes.has_value());

    std::vector<std::byte> orphanBytes(1024, std::byte{'O'});
    const std::string orphanHash = yams::crypto::SHA256Hasher::hash(orphanBytes);
    REQUIRE(packedStore->getStorageEngine()->store(orphanHash, orphanBytes).has_value());

    // Close packedStore before reopening the same storageDir as loose-only (avoids concurrent
    // ReferenceCounter SQLite lock contention on Linux and mirrors a real config-toggle restart).
    packedStore.reset();

    // 1. Fail-closed when .ypk exists on disk but attached ContentStore is loose-only!
    {
        yams::api::ContentStoreConfig looseCfg;
        looseCfg.storagePath = storageDir;
        looseCfg.enablePackedStorage = false;
        auto looseStoreRes = yams::api::ContentStoreBuilder().withConfig(looseCfg).build();
        INFO((looseStoreRes ? std::string{} : looseStoreRes.error().message));
        REQUIRE(looseStoreRes.has_value());
        std::shared_ptr<yams::api::IContentStore> looseStore(looseStoreRes.value().release());

        StateComponent state;
        RepairServiceContext ctx{};
        ctx.getContentStore = [looseStore]() { return looseStore; };
        RepairService::Config rcfg{};
        rcfg.dataDir = dir;
        RepairService svc(ctx, &state, []() -> std::size_t { return 0; }, rcfg);

        auto res = svc.testing_cleanOrphanedChunks(false, std::chrono::seconds{0});
        CHECK(res.skipped == 1);
        CHECK(res.succeeded == 0);
        CHECK(res.message.find("pack-capable") != std::string::npos);
    }

    // 2. Reopen pack-capable live engine: orphan must still exist from step 1, and cleanup now
    //    deletes the unreferenced packed orphan while preserving the live packed doc.
    {
        auto reopenedRes = yams::api::ContentStoreBuilder().withConfig(cfg).build();
        INFO((reopenedRes ? std::string{} : reopenedRes.error().message));
        REQUIRE(reopenedRes.has_value());
        std::shared_ptr<yams::api::IContentStore> reopenedStore(reopenedRes.value().release());
        REQUIRE(reopenedStore->getStorageEngine()->exists(orphanHash).value());

        StateComponent state;
        RepairServiceContext ctx{};
        ctx.getContentStore = [reopenedStore]() { return reopenedStore; };
        RepairService::Config rcfg{};
        rcfg.dataDir = dir;
        RepairService svc(ctx, &state, []() -> std::size_t { return 0; }, rcfg);

        auto res = svc.testing_cleanOrphanedChunks(false, std::chrono::seconds{0});
        CHECK(res.failed == 0);
        CHECK(res.succeeded == 1);
        CHECK(reopenedStore->getStorageEngine()->exists(liveRes.value().contentHash).value());
        CHECK_FALSE(reopenedStore->getStorageEngine()->exists(orphanHash).value());
    }
}
