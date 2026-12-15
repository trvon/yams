// pi-lens-ignore: fatal error
#include <catch2/catch_test_macros.hpp>

#include "../../../include/yams/daemon/components/db_integrity_stamp.h"
#include <yams/daemon/components/db_recovery.h>
#include <yams/metadata/database.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <string>
#include <vector>

#if defined(_WIN32)
#include <process.h>
#else
#include <unistd.h>
#endif

#include "../../common/sqlite_corruption.h"

namespace fs = std::filesystem;

namespace {

fs::path makeScratchDir(const std::string& prefix) {
    auto base = fs::temp_directory_path() /
                (prefix + "_" +
                 std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    fs::create_directories(base);
    return base;
}

void writeFile(const fs::path& p, const std::string& content) {
    std::ofstream out(p, std::ios::binary);
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
}

using yams::test::corruptHeader;

void seedTable(const fs::path& dbPath, int rows, bool clearSidecars = true) {
    yams::metadata::Database db;
    REQUIRE(db.open(dbPath.string(), yams::metadata::ConnectionMode::Create));
    REQUIRE(db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)"));
    REQUIRE(db.execute("BEGIN IMMEDIATE"));
    for (int i = 0; i < rows; ++i) {
        auto stmt = db.prepare("INSERT INTO t(payload) VALUES(?)");
        REQUIRE(stmt);
        REQUIRE(stmt.value().bind(1, std::string(200, 'x')));
        REQUIRE(stmt.value().execute());
    }
    REQUIRE(db.execute("COMMIT"));
    REQUIRE(db.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
    db.close();
    if (clearSidecars) {
        REQUIRE(yams::daemon::clearDbCleanShutdownSidecars(dbPath));
    }
}

} // namespace

TEST_CASE("clean shutdown stamp is single-use proof for an unchanged database",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_clean_stamp");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);

    REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
    REQUIRE(fs::exists(yams::daemon::dbIntegrityStampPath(dbPath)));

    const auto first = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
    CHECK(first.trustedCleanShutdown);
    CHECK(first.invalidationPersisted);
    CHECK_FALSE(first.sidecarPresent);

    const auto second = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
    CHECK_FALSE(second.trustedCleanShutdown);
    CHECK(second.invalidationPersisted);

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("clean shutdown stamp has only one consumer",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_single_consumer_stamp");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);
    for (int iteration = 0; iteration < 16; ++iteration) {
        REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));

        std::promise<void> startPromise;
        auto start = startPromise.get_future().share();
        auto consume = [&dbPath, start]() {
            start.wait();
            return yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        };
        auto firstFuture = std::async(std::launch::async, consume);
        auto secondFuture = std::async(std::launch::async, consume);
        startPromise.set_value();

        const auto first = firstFuture.get();
        const auto second = secondFuture.get();
        CAPTURE(iteration, first.reason, second.reason);
        CHECK((first.trustedCleanShutdown != second.trustedCleanShutdown));
        CHECK(first.invalidationPersisted);
        CHECK(second.invalidationPersisted);
    }

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("clean shutdown stamp fails closed for changed or sidecar-contaminated state",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_stale_stamp");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);

    SECTION("database changed after publication") {
        REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        yams::metadata::Database db;
        REQUIRE(db.open(dbPath.string(), yams::metadata::ConnectionMode::ReadWrite));
        REQUIRE(db.execute("INSERT INTO t(payload) VALUES('changed')"));
        REQUIRE(db.execute("PRAGMA wal_checkpoint(TRUNCATE)"));
        db.close();

        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
        CHECK(decision.invalidationPersisted);
    }

    SECTION("WAL sidecar exists") {
        REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        writeFile(fs::path(dbPath.string() + "-wal"), "stale");

        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
        CHECK(decision.invalidationPersisted);
        CHECK(decision.sidecarPresent);
    }

    SECTION("SHM sidecar exists") {
        REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        writeFile(fs::path(dbPath.string() + "-shm"), "stale");

        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
        CHECK(decision.invalidationPersisted);
        CHECK(decision.sidecarPresent);
    }

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("clean shutdown stamp publication refuses SQLite sidecars",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_stamp_publish_sidecar");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);

    SECTION("WAL sidecar exists") {
        writeFile(fs::path(dbPath.string() + "-wal"), "stale");
        CHECK_FALSE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        CHECK_FALSE(fs::exists(yams::daemon::dbIntegrityStampPath(dbPath)));
    }

    SECTION("SHM sidecar exists") {
        writeFile(fs::path(dbPath.string() + "-shm"), "stale");
        CHECK_FALSE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        CHECK_FALSE(fs::exists(yams::daemon::dbIntegrityStampPath(dbPath)));
    }

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("clean sidecar cleanup refuses to unlink remaining WAL or SHM sidecars",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_nonempty_shm");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);
    const fs::path shmPath(dbPath.string() + "-shm");
    writeFile(shmPath, "active-shared-memory");

    auto res = yams::daemon::clearDbCleanShutdownSidecars(dbPath);
    CHECK_FALSE(res.has_value());
    CHECK(res.error().code == yams::ErrorCode::InvalidState);
    CHECK(fs::exists(shmPath));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("clean shutdown stamp rejects missing and malformed state",
          "[unit][daemon][db_recovery][integrity_stamp]") {
    auto dir = makeScratchDir("yams_db_bad_stamp");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 10);

    SECTION("missing stamp") {
        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
        CHECK(decision.invalidationPersisted);
    }

    SECTION("malformed stamp") {
        writeFile(yams::daemon::dbIntegrityStampPath(dbPath), "not-a-stamp\n");
        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
        CHECK(decision.invalidationPersisted);
    }

    SECTION("missing database") {
        fs::remove(dbPath);
        CHECK_FALSE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
        const auto decision = yams::daemon::consumeDbCleanShutdownStamp(dbPath);
        CHECK_FALSE(decision.trustedCleanShutdown);
    }

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("Database::checkIntegrity passes on a fresh DB", "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_ok");
    auto dbPath = dir / "yams.db";

    yams::metadata::Database db;
    auto open = db.open(dbPath.string(), yams::metadata::ConnectionMode::Create);
    REQUIRE(open);

    auto check = db.checkIntegrity();
    REQUIRE(check);

    db.close();
    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("Database::checkIntegrity detects header corruption", "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_corrupt");
    auto dbPath = dir / "yams.db";

    {
        yams::metadata::Database db;
        REQUIRE(db.open(dbPath.string(), yams::metadata::ConnectionMode::Create));
        REQUIRE(db.execute("CREATE TABLE t(x INTEGER)"));
        REQUIRE(db.execute("INSERT INTO t VALUES(1)"));
        db.close();
    }
    corruptHeader(dbPath);

    yams::metadata::Database db;
    auto open = db.open(dbPath.string(), yams::metadata::ConnectionMode::ReadWrite);
    if (!open) {
        SUCCEED("open failed; corruption detected at open time");
    } else {
        auto check = db.checkIntegrity();
        REQUIRE_FALSE(check);
    }
    db.close();
    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("Database::checkIntegrity classifies FTS5 corruption distinctly",
          "[unit][daemon][db_recovery]") {
    using yams::metadata::testing_isTransientIntegrityCheckMessage;

    // FTS5 inverted-index + "locked" is FTS5 corruption, not transient lock.
    CHECK_FALSE(testing_isTransientIntegrityCheckMessage(
        "unable to validate the inverted index for FTS5 table main.documents_fts: database is "
        "locked"));
    // Genuine transient lock messages should still be classified as transient.
    CHECK(testing_isTransientIntegrityCheckMessage("database table is locked"));
    CHECK(testing_isTransientIntegrityCheckMessage("database is busy"));
    // Hard corruption should still be non-transient.
    CHECK_FALSE(testing_isTransientIntegrityCheckMessage("database disk image is malformed"));
}

TEST_CASE("quarantineAndRecreate renames db + sentinel + sibling files",
          "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_quarantine");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, std::string("SQLite format 3\0fakecontent", 27));
    writeFile(fs::path(dbPath.string() + "-wal"), "wal");
    writeFile(fs::path(dbPath.string() + "-shm"), "shm");

    auto res = yams::daemon::quarantineAndRecreate(dbPath);
    REQUIRE(res);

    REQUIRE_FALSE(fs::exists(dbPath));
    REQUIRE(fs::exists(res.value().quarantinedPath));
    REQUIRE(fs::exists(res.value().sentinelPath));
    REQUIRE(fs::exists(fs::path(res.value().quarantinedPath.string() + "-wal")));
    REQUIRE(fs::exists(fs::path(res.value().quarantinedPath.string() + "-shm")));

    auto sentinel = yams::daemon::readLatestRecoverySentinel(dbPath);
    REQUIRE(sentinel.has_value());
    REQUIRE((sentinel->quarantinedPath == res.value().quarantinedPath));
    REQUIRE((sentinel->timestamp == res.value().timestamp));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("quarantineAndRecreate fails cleanly when source is missing",
          "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_missing");
    auto dbPath = dir / "yams.db";

    auto res = yams::daemon::quarantineAndRecreate(dbPath);
    REQUIRE_FALSE(res);

    auto sentinel = yams::daemon::readLatestRecoverySentinel(dbPath);
    REQUIRE_FALSE(sentinel.has_value());

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("Database::checkIntegrity detection matrix", "[unit][daemon][db_recovery][corruption]") {
    auto dir = makeScratchDir("yams_db_recovery_matrix");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 500, false);

    SECTION("truncated file") {
        yams::test::truncateFile(dbPath, 0.5);
    }
    SECTION("corrupt table root page") {
        yams::test::corruptPage(dbPath,
                                static_cast<std::uint64_t>(yams::test::tableRootPage(dbPath, "t")));
    }
    SECTION("corrupt mid-file page") {
        const auto pageCount = yams::test::sqlitePageCount(dbPath);
        REQUIRE((pageCount > 4));
        yams::test::corruptPage(dbPath, pageCount / 2);
    }

    yams::metadata::Database db;
    auto open = db.open(dbPath.string(), yams::metadata::ConnectionMode::ReadWrite);
    if (!open) {
        SUCCEED("open failed; corruption detected at open time");
    } else {
        auto check = db.checkIntegrity();
        REQUIRE_FALSE(check);
        CHECK((check.error().code != yams::ErrorCode::ResourceBusy));
        db.close();
    }

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("Recovery sentinel survives across calls and is idempotent to read",
          "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_sentinel");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, "stub");

    auto first = yams::daemon::quarantineAndRecreate(dbPath);
    REQUIRE(first);

    auto sentinel1 = yams::daemon::readLatestRecoverySentinel(dbPath);
    auto sentinel2 = yams::daemon::readLatestRecoverySentinel(dbPath);
    REQUIRE(sentinel1.has_value());
    REQUIRE(sentinel2.has_value());
    REQUIRE((sentinel1->quarantinedPath == sentinel2->quarantinedPath));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

namespace {

std::string readFile(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

std::vector<fs::path> filesWithPrefix(const fs::path& dir, const std::string& prefix) {
    std::vector<fs::path> out;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().filename().string().rfind(prefix, 0) == 0) {
            out.push_back(entry.path());
        }
    }
    std::sort(out.begin(), out.end());
    return out;
}

} // namespace

TEST_CASE("quarantineSqliteSidecars preserves an unreadable WAL instead of deleting it",
          "[unit][daemon][db_recovery][wal_quarantine]") {
    auto dir = makeScratchDir("yams_db_recovery_wal_quarantine");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, "db");
    writeFile(fs::path(dbPath.string() + "-wal"), "uncheckpointed-transactions");
    writeFile(fs::path(dbPath.string() + "-shm"), "shm-index");

    auto res = yams::daemon::quarantineSqliteSidecars(dbPath);
    REQUIRE(res);

    // SQLite must no longer see the sidecars...
    CHECK_FALSE(fs::exists(dbPath.string() + "-wal"));
    CHECK_FALSE(fs::exists(dbPath.string() + "-shm"));
    // ...but their bytes survive next to the database.
    const auto wal = filesWithPrefix(dir, "yams.db-wal.quarantine-");
    const auto shm = filesWithPrefix(dir, "yams.db-shm.quarantine-");
    REQUIRE((wal.size() == 1));
    REQUIRE((shm.size() == 1));
    CHECK((readFile(wal.front()) == "uncheckpointed-transactions"));
    CHECK((readFile(shm.front()) == "shm-index"));
    REQUIRE((res.value().size() == 2));
    CHECK((res.value().front() == wal.front()));
    CHECK(fs::exists(dbPath));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("quarantineSqliteSidecars never overwrites an earlier quarantine",
          "[unit][daemon][db_recovery][wal_quarantine]") {
    auto dir = makeScratchDir("yams_db_recovery_wal_quarantine_twice");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, "db");

    writeFile(fs::path(dbPath.string() + "-wal"), "first");
    REQUIRE(yams::daemon::quarantineSqliteSidecars(dbPath));
    writeFile(fs::path(dbPath.string() + "-wal"), "second");
    REQUIRE(yams::daemon::quarantineSqliteSidecars(dbPath));

    const auto wal = filesWithPrefix(dir, "yams.db-wal.quarantine-");
    REQUIRE((wal.size() == 2));
    std::vector<std::string> payloads{readFile(wal[0]), readFile(wal[1])};
    std::sort(payloads.begin(), payloads.end());
    CHECK((payloads == std::vector<std::string>{"first", "second"}));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("quarantineAndRecreate never overwrites an earlier corrupt DB copy",
          "[unit][daemon][db_recovery]") {
    auto dir = makeScratchDir("yams_db_recovery_quarantine_twice");
    auto dbPath = dir / "yams.db";

    writeFile(dbPath, "first");
    auto first = yams::daemon::quarantineAndRecreate(dbPath);
    REQUIRE(first);
    writeFile(dbPath, "second");
    auto second = yams::daemon::quarantineAndRecreate(dbPath);
    REQUIRE(second);

    CHECK((first.value().quarantinedPath != second.value().quarantinedPath));
    CHECK((readFile(first.value().quarantinedPath) == "first"));
    CHECK((readFile(second.value().quarantinedPath) == "second"));
    CHECK((yams::daemon::listCorruptDbs(dir).size() == 2));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("quarantineSqliteSidecars is a no-op without sidecars",
          "[unit][daemon][db_recovery][wal_quarantine]") {
    auto dir = makeScratchDir("yams_db_recovery_wal_quarantine_none");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, "db");

    auto res = yams::daemon::quarantineSqliteSidecars(dbPath);
    REQUIRE(res);
    CHECK(res.value().empty());
    CHECK(filesWithPrefix(dir, "yams.db-").empty());

    std::error_code ec;
    fs::remove_all(dir, ec);
}

namespace {

std::uint64_t currentPid() {
#if defined(_WIN32)
    return static_cast<std::uint64_t>(_getpid());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

// Far above any real pid_max; kill()/OpenProcess() report it as not running.
constexpr std::uint64_t kDeadPid = 2147483646;

void ageFile(const fs::path& p, std::chrono::hours age) {
    fs::last_write_time(p, fs::file_time_type::clock::now() - age);
}

} // namespace

TEST_CASE("stamp artifact sweep removes only stale leftovers of dead owners",
          "[unit][daemon][db_recovery][integrity_stamp][stamp_sweep]") {
    using namespace std::chrono_literals;
    auto dir = makeScratchDir("yams_db_stamp_sweep");
    auto dbPath = dir / "yams.db";
    seedTable(dbPath, 1);
    REQUIRE(yams::daemon::publishDbCleanShutdownStamp(dbPath));
    const fs::path stamp = yams::daemon::dbIntegrityStampPath(dbPath);
    const std::string stampText = readFile(stamp);

    const fs::path staleTmp(stamp.string() + ".tmp");
    const fs::path deadClaim(stamp.string() + ".claim." + std::to_string(kDeadPid) + ".0");
    const fs::path liveClaim(stamp.string() + ".claim." + std::to_string(currentPid()) + ".0");
    const fs::path youngDeadClaim(stamp.string() + ".claim." + std::to_string(kDeadPid) + ".1");
    const fs::path opaqueClaim(stamp.string() + ".claim.not-a-pid.0");
    const fs::path unrelated(dir / "yams.db.integrity-notes");
    for (const auto& p : {staleTmp, deadClaim, liveClaim, youngDeadClaim, opaqueClaim, unrelated}) {
        writeFile(p, "version=1\nstate=in_progress\n");
    }
    for (const auto& p : {staleTmp, deadClaim, liveClaim, opaqueClaim, unrelated}) {
        ageFile(p, 3h);
    }
    ageFile(stamp, 3h);

    const auto sweep = yams::daemon::sweepStaleDbIntegrityStampArtifacts(dbPath, 1h);
    CHECK(sweep.errors.empty());
    CHECK((sweep.removed.size() == 2));
    CHECK_FALSE(fs::exists(staleTmp));
    CHECK_FALSE(fs::exists(deadClaim));
    CHECK(fs::exists(liveClaim));      // owner still running
    CHECK(fs::exists(youngDeadClaim)); // too recent to be sure it is abandoned
    CHECK(fs::exists(opaqueClaim));    // owner unknown
    CHECK(fs::exists(unrelated));
    REQUIRE(fs::exists(stamp)); // the live stamp is never touched
    CHECK((readFile(stamp) == stampText));

    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("stamp artifact sweep keeps a fresh temp file of an in-flight publish",
          "[unit][daemon][db_recovery][integrity_stamp][stamp_sweep]") {
    using namespace std::chrono_literals;
    auto dir = makeScratchDir("yams_db_stamp_sweep_fresh");
    auto dbPath = dir / "yams.db";
    writeFile(dbPath, "db");
    const fs::path tmp(yams::daemon::dbIntegrityStampPath(dbPath) + ".tmp");
    writeFile(tmp, "partial");

    const auto sweep = yams::daemon::sweepStaleDbIntegrityStampArtifacts(dbPath, 1h);
    CHECK(sweep.removed.empty());
    CHECK(fs::exists(tmp));

    std::error_code ec;
    fs::remove_all(dir, ec);
}
