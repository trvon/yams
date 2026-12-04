// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <filesystem>
#include <memory>
#include <sstream>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>
#include <yams/metadata/database.h>

#include "../../common/sqlite_corruption.h"

using namespace yams;
using namespace yams::metadata;
using namespace yams::test;

// NOLINTBEGIN(bugprone-chained-comparison)
namespace {

constexpr int kSeedRows = 500;

class SpdlogCaptureGuard {
public:
    explicit SpdlogCaptureGuard(spdlog::level::level_enum level)
        : previousLogger_(spdlog::default_logger()), previousLevel_(spdlog::get_level()) {
        auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(stream_);
        logger_ = std::make_shared<spdlog::logger>("metadata_database_capture", sink);
        logger_->set_level(level);
        logger_->set_pattern("[%l] %v");
        spdlog::set_default_logger(logger_);
        spdlog::set_level(level);
    }

    ~SpdlogCaptureGuard() {
        if (previousLogger_) {
            spdlog::set_default_logger(previousLogger_);
        }
        spdlog::set_level(previousLevel_);
    }

    std::string str() const { return stream_.str(); }

private:
    std::ostringstream stream_;
    std::shared_ptr<spdlog::logger> previousLogger_;
    std::shared_ptr<spdlog::logger> logger_;
    spdlog::level::level_enum previousLevel_;
};

std::filesystem::path makeSeededDb(std::string_view prefix, bool checkpoint = true) {
    auto dbPath = make_temp_sqlite_path(prefix);
    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::Create));
    REQUIRE(db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"));
    REQUIRE(db.execute("BEGIN IMMEDIATE"));
    for (int i = 0; i < kSeedRows; ++i) {
        auto stmt = db.prepare("INSERT INTO t(payload) VALUES(?)");
        REQUIRE(stmt);
        REQUIRE(stmt.value().bind(1, std::string(200, 'a' + (i % 26))));
        REQUIRE(stmt.value().execute());
    }
    REQUIRE(db.execute("COMMIT"));
    if (checkpoint) {
        REQUIRE(db.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
    }
    db.close();
    return dbPath;
}

int64_t countRows(Database& db) {
    auto stmt = db.prepare("SELECT COUNT(*) FROM t");
    REQUIRE(stmt);
    auto row = stmt.value().step();
    REQUIRE(row);
    REQUIRE(row.value());
    return stmt.value().getInt64(0);
}

} // namespace

TEST_CASE("checkIntegrity detects mid-file page corruption as non-transient",
          "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_corrupt_page_");
    ArtifactGuard guard{dbPath};

    const auto rootPage = tableRootPage(dbPath, "t");
    REQUIRE(rootPage > 1);
    corruptPage(dbPath, static_cast<std::uint64_t>(rootPage));

    Database db;
    auto open = db.open(dbPath.string(), ConnectionMode::ReadWrite);
    if (open) {
        auto check = db.checkIntegrity();
        REQUIRE_FALSE(check);
        CHECK(check.error().code != ErrorCode::ResourceBusy);
        db.close();
    }
}

TEST_CASE("checkIntegrity detects file truncation", "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_corrupt_trunc_");
    ArtifactGuard guard{dbPath};

    truncateFile(dbPath, 0.5);

    Database db;
    auto open = db.open(dbPath.string(), ConnectionMode::ReadWrite);
    if (open) {
        auto check = db.checkIntegrity();
        REQUIRE_FALSE(check);
        CHECK(check.error().code != ErrorCode::ResourceBusy);
        db.close();
    }
}

TEST_CASE("open succeeds on page-corrupt DB and error surfaces on first read",
          "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_corrupt_deferred_");
    ArtifactGuard guard{dbPath};

    corruptPage(dbPath, static_cast<std::uint64_t>(tableRootPage(dbPath, "t")));

    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadWrite));

    auto stmt = db.prepare("SELECT COUNT(*) FROM t");
    if (stmt) {
        auto row = stmt.value().step();
        REQUIRE_FALSE(row);
        CHECK(row.error().code == ErrorCode::CorruptedData);
    } else {
        CHECK(stmt.error().code == ErrorCode::CorruptedData);
    }
    db.close();
}

TEST_CASE("writes against corrupt DB fail cleanly", "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_corrupt_write_");
    ArtifactGuard guard{dbPath};

    corruptPage(dbPath, static_cast<std::uint64_t>(tableRootPage(dbPath, "t")));

    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadWrite));
    auto exec = db.execute("INSERT INTO t(payload) VALUES('x')");
    REQUIRE_FALSE(exec);
    db.close();
}

TEST_CASE("corrupt WAL frame drops uncheckpointed commit but keeps prior state",
          "[unit][metadata][corruption]") {
    auto dbPath = make_temp_sqlite_path("yams_corrupt_wal_");
    ArtifactGuard guard{dbPath};

    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::Create));
    REQUIRE(db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"));
    REQUIRE(db.execute("INSERT INTO t(payload) VALUES('committed')"));
    REQUIRE(db.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
    REQUIRE(db.execute("INSERT INTO t(payload) VALUES('in-wal-only')"));

    auto snapshot = copySqliteFiles(dbPath, "yams_corrupt_wal_snap_");
    ArtifactGuard snapGuard{snapshot};
    db.close();

    REQUIRE(std::filesystem::exists(walPath(snapshot)));
    corruptWalFrame(snapshot);

    Database reopened;
    REQUIRE(reopened.open(snapshot.string(), ConnectionMode::ReadWrite));
    REQUIRE(reopened.checkIntegrity());
    auto stmt = reopened.prepare("SELECT COUNT(*) FROM t WHERE payload = 'committed'");
    REQUIRE(stmt);
    auto row = stmt.value().step();
    REQUIRE(row);
    REQUIRE(row.value());
    CHECK(stmt.value().getInt64(0) == 1);

    auto walOnly = reopened.prepare("SELECT COUNT(*) FROM t WHERE payload = 'in-wal-only'");
    REQUIRE(walOnly);
    auto walRow = walOnly.value().step();
    REQUIRE(walRow);
    REQUIRE(walRow.value());
    CHECK(walOnly.value().getInt64(0) == 0);
    reopened.close();
}

TEST_CASE("corrupt -shm does not poison a fresh open", "[unit][metadata][corruption]") {
    auto dbPath = make_temp_sqlite_path("yams_corrupt_shm_");
    ArtifactGuard guard{dbPath};

    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::Create));
    REQUIRE(db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"));
    REQUIRE(db.execute("INSERT INTO t(payload) VALUES('row')"));

    auto snapshot = copySqliteFiles(dbPath, "yams_corrupt_shm_snap_");
    ArtifactGuard snapGuard{snapshot};
    db.close();

    if (std::filesystem::exists(shmPath(snapshot))) {
        corruptShm(snapshot);
    }

    Database reopened;
    REQUIRE(reopened.open(snapshot.string(), ConnectionMode::ReadWrite));
    REQUIRE(reopened.checkIntegrity());
    CHECK(countRows(reopened) == 1);
    reopened.close();
}

TEST_CASE("mid-transaction crash snapshot replays to pre-transaction state",
          "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_corrupt_crash_", false);
    ArtifactGuard guard{dbPath};

    auto snapshot = snapshotMidTransaction(
        dbPath,
        [](Database& db) {
            REQUIRE(db.execute("INSERT INTO t(payload) VALUES('uncommitted')"));
            REQUIRE(db.execute("DELETE FROM t WHERE id <= 10"));
        },
        "yams_corrupt_crash_snap_");
    ArtifactGuard snapGuard{snapshot};

    Database reopened;
    REQUIRE(reopened.open(snapshot.string(), ConnectionMode::ReadWrite));
    REQUIRE(reopened.checkIntegrity());
    CHECK(countRows(reopened) == kSeedRows);

    auto stmt = reopened.prepare("SELECT COUNT(*) FROM t WHERE payload = 'uncommitted'");
    REQUIRE(stmt);
    auto row = stmt.value().step();
    REQUIRE(row);
    REQUIRE(row.value());
    CHECK(stmt.value().getInt64(0) == 0);
    reopened.close();
}

TEST_CASE("checkFullIntegrity passes on healthy indexed DB and detects page corruption",
          "[unit][metadata][corruption]") {
    auto dbPath = makeSeededDb("yams_full_integrity_");
    ArtifactGuard guard{dbPath};

    {
        Database db;
        REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadWrite));
        REQUIRE(db.execute("CREATE INDEX idx_t_payload ON t(payload)"));
        REQUIRE(db.checkFullIntegrity().has_value());
        const auto cancelled = db.checkFullIntegrity([] { return true; });
        REQUIRE_FALSE(cancelled.has_value());
        CHECK(cancelled.error().code == ErrorCode::OperationCancelled);
        db.close();
    }

    const auto rootPage = tableRootPage(dbPath, "t");
    REQUIRE(rootPage > 1);
    corruptPage(dbPath, static_cast<std::uint64_t>(rootPage));

    Database db;
    auto open = db.open(dbPath.string(), ConnectionMode::ReadWrite);
    if (open) {
        auto check = db.checkFullIntegrity();
        REQUIRE_FALSE(check.has_value());
        CHECK(check.error().code != ErrorCode::ResourceBusy);
        db.close();
    }
}

TEST_CASE("interrupted VACUUM does not emit SQL error log",
          "[unit][metadata][corruption][vacuum]") {
    auto dbPath = makeSeededDb("yams_interrupt_vacuum_");
    Database db;
    REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadWrite));

    sqlite3_progress_handler(db.rawHandle(), 1, [](void*) -> int { return 1; }, nullptr);
    SpdlogCaptureGuard capture(spdlog::level::err);
    auto vacuum = db.execute("VACUUM");
    sqlite3_progress_handler(db.rawHandle(), 0, nullptr, nullptr);

    REQUIRE_FALSE(vacuum.has_value());
    CHECK((capture.str().find("SQL exec failed") == std::string::npos));
    CHECK((capture.str().find("VACUUM") == std::string::npos));
    db.close();
}

TEST_CASE("integrity checks support cancellation without poisoning the connection",
          "[unit][metadata][integrity][cancellation]") {
    Database db;
    REQUIRE(db.open(":memory:", ConnectionMode::Memory));
    REQUIRE(db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)"));
    REQUIRE(db.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n "
                       "WHERE x<2000) INSERT INTO t SELECT x, 'payload' FROM n"));

    SECTION("already cancelled") {
        const auto result = db.checkIntegrity([] { return true; });
        REQUIRE_FALSE(result);
        CHECK(result.error().code == ErrorCode::OperationCancelled);
    }
    SECTION("cancel during SQLite execution") {
        int polls = 0;
        const auto result = db.checkIntegrity([&] { return ++polls >= 3; });
        REQUIRE_FALSE(result);
        CHECK(polls >= 3);
        CHECK(result.error().code == ErrorCode::OperationCancelled);
    }
    SECTION("external SQLite interruption is not corruption") {
        sqlite3_progress_handler(db.rawHandle(), 1, [](void*) { return 1; }, nullptr);
        const auto result = db.checkIntegrity();
        sqlite3_progress_handler(db.rawHandle(), 0, nullptr, nullptr);
        REQUIRE_FALSE(result);
        CHECK(result.error().code == ErrorCode::OperationCancelled);
    }
    SECTION("cancellation also preserves FTS validation state") {
        REQUIRE(db.execute("CREATE VIRTUAL TABLE search_text USING fts5(payload)"));
        REQUIRE(db.execute("INSERT INTO search_text SELECT payload FROM t"));
        int polls = 0;
        const auto result = db.checkIntegrity([&] { return ++polls >= 3; });
        REQUIRE_FALSE(result);
        CHECK(result.error().code == ErrorCode::OperationCancelled);
    }
    // No dangling progress callback and no persistent interrupt after return.
    REQUIRE(db.checkIntegrity());
    CHECK(countRows(db) == 2000);
}

TEST_CASE("transient integrity message classification", "[unit][metadata][corruption]") {
    using yams::metadata::testing_isTransientIntegrityCheckMessage;

    CHECK(testing_isTransientIntegrityCheckMessage("database is locked"));
    CHECK(testing_isTransientIntegrityCheckMessage("database table is locked"));
    CHECK(testing_isTransientIntegrityCheckMessage("database is busy"));

    CHECK_FALSE(testing_isTransientIntegrityCheckMessage("database disk image is malformed"));
    CHECK_FALSE(
        testing_isTransientIntegrityCheckMessage("row 3 missing from index idx_documents_path"));
    CHECK_FALSE(testing_isTransientIntegrityCheckMessage("btreeInitPage() returns error code 11"));
    CHECK_FALSE(testing_isTransientIntegrityCheckMessage(
        "unable to validate the inverted index for FTS5 table main.documents_fts: database is "
        "locked"));
    CHECK_FALSE(testing_isTransientIntegrityCheckMessage(""));
}
// NOLINTEND(bugprone-chained-comparison)
