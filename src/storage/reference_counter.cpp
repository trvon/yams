#include <yams/common/fs_utils.h>
#include <yams/core/assert.hpp>
#include <yams/storage/reference_counter.h>
#include <yams/storage/reference_counter_writer.h>
#include <yams/storage/reference_db.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <thread>

#ifdef __linux__
#include <unistd.h>
#include <linux/limits.h>
#elif defined(__APPLE__)
#include <mach-o/dyld.h>
#elif defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif

namespace yams::storage {

namespace {

struct AtomicRefCounterCommitPhaseTiming {
    std::atomic<std::uint64_t> calls{0};
    std::atomic<std::uint64_t> totalUs{0};
    std::atomic<std::uint64_t> maxUs{0};
};

constexpr std::array<std::string_view, 8> kRefCounterCommitPhaseNames{
    "db_mutex_wait", "begin",        "apply_ops",    "prune_refs",
    "audit_rows",    "update_state", "update_stats", "sqlite_commit"};

std::array<AtomicRefCounterCommitPhaseTiming, kRefCounterCommitPhaseNames.size()>&
refCounterCommitTimings() {
    static std::array<AtomicRefCounterCommitPhaseTiming, kRefCounterCommitPhaseNames.size()>
        timings;
    return timings;
}

std::optional<std::size_t> refCounterCommitPhaseIndex(std::string_view phase) {
    for (std::size_t i = 0; i < kRefCounterCommitPhaseNames.size(); ++i) {
        if (kRefCounterCommitPhaseNames[i] == phase) {
            return i;
        }
    }
    return std::nullopt;
}

void updateMaxRelaxed(std::atomic<std::uint64_t>& target, std::uint64_t value) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

void recordRefCounterCommitPhase(std::string_view phase,
                                 std::chrono::steady_clock::time_point start) {
    const auto index = refCounterCommitPhaseIndex(phase);
    if (!index) {
        return;
    }
    const auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start)
                               .count();
    const auto us = static_cast<std::uint64_t>(std::max<int64_t>(0, elapsedUs));
    auto& timing = refCounterCommitTimings()[*index];
    timing.calls.fetch_add(1, std::memory_order_relaxed);
    timing.totalUs.fetch_add(us, std::memory_order_relaxed);
    updateMaxRelaxed(timing.maxUs, us);
}

} // namespace

void resetRefCounterCommitPhaseTimings() {
    for (auto& timing : refCounterCommitTimings()) {
        timing.calls.store(0, std::memory_order_relaxed);
        timing.totalUs.store(0, std::memory_order_relaxed);
        timing.maxUs.store(0, std::memory_order_relaxed);
    }
}

std::unordered_map<std::string, RefCounterCommitPhaseTiming>
getRefCounterCommitPhaseTimingsSnapshot() {
    std::unordered_map<std::string, RefCounterCommitPhaseTiming> snapshot;
    snapshot.reserve(kRefCounterCommitPhaseNames.size());
    const auto& timings = refCounterCommitTimings();
    for (std::size_t i = 0; i < kRefCounterCommitPhaseNames.size(); ++i) {
        snapshot.emplace(
            std::string(kRefCounterCommitPhaseNames[i]),
            RefCounterCommitPhaseTiming{timings[i].calls.load(std::memory_order_relaxed),
                                        timings[i].totalUs.load(std::memory_order_relaxed),
                                        timings[i].maxUs.load(std::memory_order_relaxed)});
    }
    return snapshot;
}

// Implementation details
struct ReferenceCounter::Impl {
    Config config;
    std::unique_ptr<Database> db;
    std::unique_ptr<StatementCache> stmtCache;
    mutable std::shared_mutex dbMutex;

    struct StatsGeneration {
        int64_t totalChanges;
        int64_t dataVersion;
        bool operator==(const StatsGeneration&) const = default;
    };
    struct CachedStats {
        StatsGeneration generation;
        RefCountStats value;
    };
    // Only a reconciled returned snapshot is cached; all access is under dbMutex.
    std::optional<CachedStats> statsCache;
    std::atomic<int64_t> nextLocalTxnId_{1};
    std::atomic<uint64_t> dbGeneration_{1};

    std::optional<StatsGeneration> readStatsGeneration() const {
        if (!db) {
            return std::nullopt;
        }
        try {
            // Each local statement is finalized before the next probe/query. SQL probes
            // avoid exposing a raw handle or using changes() (only the last statement).
            const auto readScalar = [&](const char* sql) -> std::optional<int64_t> {
                auto stmt = db->prepare(sql);
                if (!stmt.step() || stmt.columnCount() != 1 || stmt.isNull(0)) {
                    return std::nullopt;
                }
                const auto value = stmt.getInt64(0);
                if (value < 0) {
                    return std::nullopt;
                }
                return value;
            };
            const auto changes = readScalar("SELECT total_changes()");
            if (!changes) {
                return std::nullopt;
            }
            const auto version = readScalar("PRAGMA data_version");
            if (!version) {
                return std::nullopt;
            }
            return StatsGeneration{*changes, *version};
        } catch (const std::exception&) {
            // A failed probe disables reuse, not the authoritative aggregate fallback.
            return std::nullopt;
        }
    }
    // Transaction IDs now managed by database AUTOINCREMENT

    // Prepared statement keys
    static constexpr auto INCREMENT_STMT = "increment";
    static constexpr auto DECREMENT_STMT = "decrement";
    static constexpr auto PRUNE_REF_STMT = "prune_reference";
    static constexpr auto GET_REF_COUNT_STMT = "get_ref_count";
    static constexpr auto GET_UNREFERENCED_STMT = "get_unreferenced";
    static constexpr auto UPDATE_STATS_STMT = "update_stats";
    static constexpr auto INSERT_TRANSACTION_STMT = "insert_transaction";
    static constexpr auto UPDATE_TRANSACTION_STMT = "update_transaction";
    static constexpr auto INSERT_OP_STMT = "insert_op";
    static constexpr auto INCREMENT_MANIFEST_STMT = "increment_manifest";
    static constexpr auto DECREMENT_MANIFEST_STMT = "decrement_manifest";
    static constexpr auto PRUNE_MANIFEST_STMT = "prune_manifest";
    static constexpr auto GET_MANIFEST_REF_COUNT_STMT = "get_manifest_ref_count";

    explicit Impl(Config cfg) : config(std::move(cfg)) {}
};

// Constructor
ReferenceCounter::ReferenceCounter(Config config)
    : pImpl(std::make_unique<Impl>(std::move(config))) {
    auto result = initializeDatabase();
    if (!result) {
        throw std::runtime_error("Failed to initialize reference counter database");
    }
}

// Destructor
ReferenceCounter::~ReferenceCounter() {
    if (!pImpl) {
        return;
    }
    std::unique_lock lock(pImpl->dbMutex);
    pImpl->stmtCache.reset();
    pImpl->db.reset();
}

// Move constructor
ReferenceCounter::ReferenceCounter(ReferenceCounter&&) noexcept = default;

// Move assignment
ReferenceCounter& ReferenceCounter::operator=(ReferenceCounter&&) noexcept = default;

// Helper function to find reference_schema.sql
static std::filesystem::path findReferenceSchemaSql() {
    namespace fs = std::filesystem;

    std::vector<fs::path> searchPaths;

    // 1. Check environment variable
    // NOLINTNEXTLINE(concurrency-mt-unsafe): process config is read during initialization.
    if (const char* dataDir = std::getenv("YAMS_DATA_DIR")) {
        searchPaths.push_back(fs::path(dataDir) / "reference_schema.sql");
        searchPaths.push_back(fs::path(dataDir) / "sql" / "reference_schema.sql");
    }

    // 2. Check relative to executable location (for installed binaries)
    try {
#ifdef __linux__
        char result[PATH_MAX]{};
        ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
        if (count != -1) {
            fs::path exePath(std::string(result, count));
            // Check ../share/yams/sql relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#elif defined(__APPLE__)
        char path[1024]{};
        uint32_t size = sizeof(path);
        if (_NSGetExecutablePath(path, &size) == 0) {
            fs::path exePath(path);
            // Check ../share/yams/sql relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#elif defined(_WIN32)
        wchar_t path[MAX_PATH];
        DWORD len = GetModuleFileNameW(nullptr, path, MAX_PATH);
        if (len > 0 && len < MAX_PATH) {
            fs::path exePath(path);
            // Check relative to binary directory (for development/build)
            searchPaths.push_back(exePath.parent_path() / "sql" / "reference_schema.sql");
            searchPaths.push_back(exePath.parent_path().parent_path() / "sql" /
                                  "reference_schema.sql");
            // Check ../share/yams/sql relative to binary (for installed binaries)
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#endif
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Ignore errors in getting executable path.
    }

    // 3. Check common installation paths
    searchPaths.push_back("/usr/local/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/opt/homebrew/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/usr/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/opt/yams/share/sql/reference_schema.sql");

    // 4. Check relative to current working directory (for development)
    searchPaths.push_back("sql/reference_schema.sql");
    searchPaths.push_back("../sql/reference_schema.sql");
    searchPaths.push_back("../../sql/reference_schema.sql");
    searchPaths.push_back("../../../sql/reference_schema.sql");

    // 5. Check in home directory
    // NOLINTNEXTLINE(concurrency-mt-unsafe): process config is read during initialization.
    if (const char* home = std::getenv("HOME")) {
        searchPaths.push_back(fs::path(home) / ".local" / "share" / "yams" / "sql" /
                              "reference_schema.sql");
    }

    // Search for the file
    for (const auto& path : searchPaths) {
        if (fs::exists(path) && fs::is_regular_file(path)) {
            spdlog::debug("Found reference_schema.sql at: {}", path.string());
            return path;
        }
    }

    spdlog::debug("reference_schema.sql not found in any search path");
    return {};
}

namespace {

constexpr auto kInlineReferenceSchemaSql = R"(
    -- Enable foreign key constraints
    PRAGMA foreign_keys = ON;

    -- Main table for tracking block references
    CREATE TABLE IF NOT EXISTS block_references (
        block_hash TEXT PRIMARY KEY,
        ref_count INTEGER NOT NULL DEFAULT 0,
        block_size INTEGER NOT NULL,
        uncompressed_size INTEGER,
        created_at INTEGER NOT NULL,
        last_accessed INTEGER NOT NULL,
        metadata TEXT,
        CHECK (ref_count >= 0),
        CHECK (block_size > 0),
        CHECK (uncompressed_size IS NULL OR uncompressed_size >= block_size)
    );

    -- Separate manifest reference counts (independent of shared chunk ref counts)
    CREATE TABLE IF NOT EXISTS manifest_references (
        manifest_hash TEXT PRIMARY KEY,
        ref_count INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        last_accessed INTEGER NOT NULL,
        CHECK (ref_count >= 0)
    );

    -- Transaction log for crash recovery and atomicity
    CREATE TABLE IF NOT EXISTS ref_transactions (
        transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
        start_timestamp INTEGER NOT NULL,
        commit_timestamp INTEGER,
        state TEXT NOT NULL DEFAULT 'PENDING',
        description TEXT,
        CHECK (state IN ('PENDING', 'COMMITTED', 'ROLLED_BACK'))
    );

    -- Individual operations within a transaction
    CREATE TABLE IF NOT EXISTS ref_transaction_ops (
        op_id INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_id INTEGER NOT NULL,
        block_hash TEXT NOT NULL,
        operation TEXT NOT NULL,
        delta INTEGER NOT NULL DEFAULT 1,
        block_size INTEGER,
        timestamp INTEGER NOT NULL,
        FOREIGN KEY (transaction_id) REFERENCES ref_transactions(transaction_id),
        CHECK (operation IN ('INCREMENT', 'DECREMENT')),
        CHECK (delta > 0)
    );

    -- Statistics table for monitoring
    CREATE TABLE IF NOT EXISTS ref_statistics (
        stat_name TEXT PRIMARY KEY,
        stat_value INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );

    -- Initialize statistics
    INSERT OR IGNORE INTO ref_statistics (stat_name, stat_value, updated_at) VALUES
        ('total_blocks', 0, strftime('%s', 'now')),
        ('total_references', 0, strftime('%s', 'now')),
        ('total_bytes', 0, strftime('%s', 'now')),
        ('total_uncompressed_bytes', 0, strftime('%s', 'now')),
        ('transactions_completed', 0, strftime('%s', 'now')),
        ('transactions_rolled_back', 0, strftime('%s', 'now')),
        ('gc_runs', 0, strftime('%s', 'now')),
        ('gc_blocks_collected', 0, strftime('%s', 'now')),
        ('gc_bytes_reclaimed', 0, strftime('%s', 'now'));

    -- Audit log for important operations
    CREATE TABLE IF NOT EXISTS ref_audit_log (
        log_id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp INTEGER NOT NULL,
        operation TEXT NOT NULL,
        block_hash TEXT,
        old_value INTEGER,
        new_value INTEGER,
        transaction_id INTEGER,
        details TEXT
    );

    -- Indexes for performance
    CREATE INDEX IF NOT EXISTS idx_ref_count ON block_references(ref_count);
    CREATE INDEX IF NOT EXISTS idx_last_accessed ON block_references(last_accessed);
    CREATE INDEX IF NOT EXISTS idx_block_size ON block_references(block_size);
    CREATE INDEX IF NOT EXISTS idx_transaction_ops ON ref_transaction_ops(transaction_id);
    CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON ref_audit_log(timestamp);
    CREATE INDEX IF NOT EXISTS idx_audit_block ON ref_audit_log(block_hash);

    -- View for unreferenced blocks (garbage collection candidates)
    CREATE VIEW IF NOT EXISTS unreferenced_blocks AS
    SELECT
        block_hash,
        block_size,
        created_at,
        last_accessed,
        (strftime('%s', 'now') - last_accessed) AS age_seconds
    FROM block_references
    WHERE ref_count = 0
    ORDER BY last_accessed ASC;

    -- View for block statistics
    CREATE VIEW IF NOT EXISTS block_statistics AS
    SELECT
        COUNT(*) AS total_blocks,
        SUM(ref_count) AS total_references,
        SUM(block_size) AS total_bytes,
        COUNT(CASE WHEN ref_count = 0 THEN 1 END) AS unreferenced_blocks,
        SUM(CASE WHEN ref_count = 0 THEN block_size ELSE 0 END) AS unreferenced_bytes,
        AVG(ref_count) AS avg_ref_count,
        MAX(ref_count) AS max_ref_count
    FROM block_references;

    -- View for transaction history
    CREATE VIEW IF NOT EXISTS transaction_history AS
    SELECT
        t.transaction_id,
        t.start_timestamp,
        t.commit_timestamp,
        t.state,
        t.description,
        COUNT(o.op_id) AS operation_count,
        SUM(CASE WHEN o.operation = 'INCREMENT' THEN o.delta ELSE 0 END) AS increments,
        SUM(CASE WHEN o.operation = 'DECREMENT' THEN o.delta ELSE 0 END) AS decrements
    FROM ref_transactions t
    LEFT JOIN ref_transaction_ops o ON t.transaction_id = o.transaction_id
    GROUP BY t.transaction_id
    ORDER BY t.start_timestamp DESC;

    -- Composite index to accelerate GC/list operations
    CREATE INDEX IF NOT EXISTS idx_unref_order ON block_references(ref_count, last_accessed);

    -- Triggers to maintain materialized counters in ref_statistics
    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_insert
    AFTER INSERT ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value + 1, updated_at=strftime('%s','now')
          WHERE stat_name='total_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + NEW.block_size, updated_at=strftime('%s','now')
          WHERE stat_name='total_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + COALESCE(NEW.uncompressed_size, NEW.block_size), updated_at=strftime('%s','now')
          WHERE stat_name='total_uncompressed_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + NEW.ref_count, updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN NEW.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN NEW.ref_count=0 THEN NEW.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_update_ref
    AFTER UPDATE OF ref_count ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value + (NEW.ref_count - OLD.ref_count), updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 AND NEW.ref_count>0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 AND NEW.ref_count>0 THEN OLD.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN OLD.ref_count>0 AND NEW.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN OLD.ref_count>0 AND NEW.ref_count=0 THEN NEW.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_delete
    AFTER DELETE ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value - 1, updated_at=strftime('%s','now')
          WHERE stat_name='total_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - OLD.block_size, updated_at=strftime('%s','now')
          WHERE stat_name='total_bytes';
        UPDATE ref_statistics SET stat_value = stat_value - COALESCE(OLD.uncompressed_size, OLD.block_size), updated_at=strftime('%s','now')
          WHERE stat_name='total_uncompressed_bytes';
        UPDATE ref_statistics SET stat_value = stat_value - OLD.ref_count, updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 THEN OLD.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    -- One-time backfill to initialize counters from existing data
    INSERT OR REPLACE INTO ref_statistics(stat_name, stat_value, updated_at)
    VALUES
      ('total_blocks', (SELECT COUNT(*) FROM block_references), strftime('%s','now')),
      ('total_references', (SELECT IFNULL(SUM(ref_count),0) FROM block_references), strftime('%s','now')),
      ('total_bytes', (SELECT IFNULL(SUM(block_size),0) FROM block_references), strftime('%s','now')),
      ('total_uncompressed_bytes', (SELECT IFNULL(SUM(COALESCE(uncompressed_size, block_size)),0) FROM block_references), strftime('%s','now')),
      ('unreferenced_blocks', (SELECT COUNT(*) FROM block_references WHERE ref_count=0), strftime('%s','now')),
      ('unreferenced_bytes', (SELECT IFNULL(SUM(block_size),0) FROM block_references WHERE ref_count=0), strftime('%s','now'));
)";

constexpr auto kReferenceSchemaBootstrapSql = R"(
    CREATE INDEX IF NOT EXISTS idx_unref_order ON block_references(ref_count, last_accessed);

    CREATE TABLE IF NOT EXISTS manifest_references (
        manifest_hash TEXT PRIMARY KEY,
        ref_count INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        last_accessed INTEGER NOT NULL,
        CHECK (ref_count >= 0)
    );

    -- Ensure total_uncompressed_bytes stat exists (for schema upgrades)
    INSERT OR IGNORE INTO ref_statistics (stat_name, stat_value, updated_at)
    VALUES ('total_uncompressed_bytes', 0, strftime('%s', 'now'));
)";

constexpr auto kReferenceSchemaTriggersAndBackfillSql = R"(
    DROP TRIGGER IF EXISTS update_stats_on_insert;
    DROP TRIGGER IF EXISTS update_stats_on_update;
    DROP TRIGGER IF EXISTS update_stats_on_delete;

    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_insert
    AFTER INSERT ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value + 1, updated_at=strftime('%s','now')
          WHERE stat_name='total_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + NEW.block_size, updated_at=strftime('%s','now')
          WHERE stat_name='total_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + COALESCE(NEW.uncompressed_size, NEW.block_size), updated_at=strftime('%s','now')
          WHERE stat_name='total_uncompressed_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + NEW.ref_count, updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN NEW.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN NEW.ref_count=0 THEN NEW.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_update_ref
    AFTER UPDATE OF ref_count ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value + (NEW.ref_count - OLD.ref_count), updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 AND NEW.ref_count>0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 AND NEW.ref_count>0 THEN OLD.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN OLD.ref_count>0 AND NEW.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value + (CASE WHEN OLD.ref_count>0 AND NEW.ref_count=0 THEN NEW.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    CREATE TRIGGER IF NOT EXISTS trg_blocks_after_delete
    AFTER DELETE ON block_references
    BEGIN
        UPDATE ref_statistics SET stat_value = stat_value - 1, updated_at=strftime('%s','now')
          WHERE stat_name='total_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - OLD.block_size, updated_at=strftime('%s','now')
          WHERE stat_name='total_bytes';
        UPDATE ref_statistics SET stat_value = stat_value - COALESCE(OLD.uncompressed_size, OLD.block_size), updated_at=strftime('%s','now')
          WHERE stat_name='total_uncompressed_bytes';
        UPDATE ref_statistics SET stat_value = stat_value - OLD.ref_count, updated_at=strftime('%s','now')
          WHERE stat_name='total_references';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 THEN 1 ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_blocks';
        UPDATE ref_statistics SET stat_value = stat_value - (CASE WHEN OLD.ref_count=0 THEN OLD.block_size ELSE 0 END), updated_at=strftime('%s','now')
          WHERE stat_name='unreferenced_bytes';
    END;

    INSERT OR REPLACE INTO ref_statistics(stat_name, stat_value, updated_at)
    VALUES
      ('total_blocks', (SELECT COUNT(*) FROM block_references), strftime('%s','now')),
      ('total_references', (SELECT IFNULL(SUM(ref_count),0) FROM block_references), strftime('%s','now')),
      ('total_bytes', (SELECT IFNULL(SUM(block_size),0) FROM block_references), strftime('%s','now')),
      ('total_uncompressed_bytes', (SELECT IFNULL(SUM(COALESCE(uncompressed_size, block_size)),0) FROM block_references), strftime('%s','now')),
      ('unreferenced_blocks', (SELECT COUNT(*) FROM block_references WHERE ref_count=0), strftime('%s','now')),
      ('unreferenced_bytes', (SELECT IFNULL(SUM(block_size),0) FROM block_references WHERE ref_count=0), strftime('%s','now'));
)";

void configureReferenceDatabase(Database& db, const ReferenceCounter::Config& config) {
    db.execute("PRAGMA auto_vacuum = INCREMENTAL");
    if (config.enableWAL) {
        db.execute("PRAGMA journal_mode = WAL");
    }

    db.execute(fmt::format("PRAGMA cache_size = {}",
                           config.cacheSize)); // nosemgrep: yams.cpp.dynamic-sql-execute
    db.execute(fmt::format("PRAGMA busy_timeout = {}",
                           config.busyTimeout)); // nosemgrep: yams.cpp.dynamic-sql-execute
    db.execute("PRAGMA synchronous = FULL");
    db.execute("PRAGMA temp_store = MEMORY");
}

void applyReferenceSchema(Database& db) {
    const auto schemaPath = findReferenceSchemaSql();
    if (!schemaPath.empty() && std::filesystem::exists(schemaPath)) {
        spdlog::debug("Loading reference schema from: {}", schemaPath.string());
        db.executeFile(schemaPath);
        return;
    }

    spdlog::warn("reference_schema.sql not found at {}, using inline schema", schemaPath.string());
    db.execute(kInlineReferenceSchemaSql);
}

std::unique_ptr<StatementCache> createReferenceStatementCache(Database& db) {
    auto stmtCache = std::make_unique<StatementCache>(db);

    stmtCache->get("increment", R"(
        INSERT INTO block_references (block_hash, ref_count, block_size, uncompressed_size, created_at, last_accessed)
        VALUES (?, 1, ?, ?, strftime('%s', 'now'), strftime('%s', 'now'))
        ON CONFLICT(block_hash) DO UPDATE SET
            ref_count = ref_count + 1,
            last_accessed = strftime('%s', 'now')
    )");

    stmtCache->get("decrement", R"(
        UPDATE block_references
        SET ref_count = ref_count - 1,
            last_accessed = strftime('%s', 'now')
        WHERE block_hash = ? AND ref_count > 0
    )");

    stmtCache->get("prune_reference", R"(
        DELETE FROM block_references
        WHERE block_hash = ? AND ref_count = 0
    )");

    stmtCache->get("get_ref_count", "SELECT ref_count FROM block_references WHERE block_hash = ?");

    stmtCache->get("get_unreferenced", R"(
        SELECT block_hash, block_size FROM block_references
        WHERE ref_count = 0
        AND (strftime('%s', 'now') - last_accessed) >= ?
        ORDER BY last_accessed ASC
        LIMIT ?
    )");

    stmtCache->get("insert_transaction", R"(
        INSERT INTO ref_transactions (start_timestamp, state)
        VALUES (strftime('%s', 'now'), 'PENDING')
    )");

    stmtCache->get("update_transaction", R"(
        UPDATE ref_transactions
        SET commit_timestamp = strftime('%s', 'now'), state = ?
        WHERE transaction_id = ?
    )");

    stmtCache->get("insert_op", R"(
        INSERT INTO ref_transaction_ops
        (transaction_id, block_hash, operation, delta, block_size, timestamp)
        VALUES (?, ?, ?, ?, ?, strftime('%s', 'now'))
    )");

    stmtCache->get("update_stats", R"(
        UPDATE ref_statistics
        SET stat_value = stat_value + ?,
            updated_at = strftime('%s', 'now')
        WHERE stat_name = ?
    )");

    stmtCache->get("increment_manifest", R"(
        INSERT INTO manifest_references (manifest_hash, ref_count, created_at, last_accessed)
        VALUES (?, 1, strftime('%s', 'now'), strftime('%s', 'now'))
        ON CONFLICT(manifest_hash) DO UPDATE SET
            ref_count = ref_count + 1,
            last_accessed = strftime('%s', 'now')
    )");

    stmtCache->get("decrement_manifest", R"(
        UPDATE manifest_references
        SET ref_count = ref_count - 1,
            last_accessed = strftime('%s', 'now')
        WHERE manifest_hash = ? AND ref_count > 0
    )");

    stmtCache->get("prune_manifest", R"(
        DELETE FROM manifest_references
        WHERE manifest_hash = ? AND ref_count = 0
    )");

    stmtCache->get("get_manifest_ref_count",
                   "SELECT ref_count FROM manifest_references WHERE manifest_hash = ?");

    return stmtCache;
}

// Classify lock contention from the message shapes this layer produces. The storage
// Database::execute path returns void and throws "SQL execution failed: max retries exceeded"
// once its own bounded retries are exhausted, so matching only "database is locked" missed it.
bool isTransientInitLock(const std::string& message) {
    return message.find("database is locked") != std::string::npos ||
           message.find("database table is locked") != std::string::npos ||
           message.find("SQLITE_BUSY") != std::string::npos ||
           message.find("max retries exceeded") != std::string::npos;
}

} // namespace

// Initialize database
Result<void> ReferenceCounter::initializeDatabase() {
    // Constructor-only or called with dbMutex held by restore; generations are connection-local.
    pImpl->statsCache.reset();
    // A concurrent writer (e.g. a prior add command's async batch commit on a slow
    // host) can hold the reference database long enough to exhaust ReferenceDB's
    // short retry budget, failing CLI/daemon startup with "database is locked".
    // Retry the whole init (schema + migrations) with a bounded, growing backoff so
    // transient contention does not fail startup.
    constexpr int kMaxInitLockRetries = 6;
    constexpr int kBaseRetryDelayMs = 250;
    for (int attempt = 0;; ++attempt) {
        try {
            yams::common::ensureDirectories(pImpl->config.databasePath.parent_path());

            pImpl->db = std::make_unique<Database>(pImpl->config.databasePath);
            configureReferenceDatabase(*pImpl->db, pImpl->config);
            applyReferenceSchema(*pImpl->db);

            auto migration = executeSchemaMigrations();
            if (!migration) {
                // Route a Result-based failure through the same classification and backoff path as
                // the throwing ones. Returning it directly is why contention during schema
                // migrations was never retried, even when the error was a locked database.
                if (!isTransientInitLock(migration.error().message)) {
                    return migration;
                }
                throw std::runtime_error(migration.error().message);
            }

            pImpl->stmtCache = createReferenceStatementCache(*pImpl->db);

            spdlog::debug("Reference counter database initialized at {}",
                          pImpl->config.databasePath.string());
            return {};
        } catch (const std::exception& e) {
            // Classify from the message shapes this layer actually produces.
            // executeSchemaMigrations preserves the original text now, and the storage
            // Database::execute path throws "max retries exceeded" once its own bounded retries are
            // exhausted; matching only "database is locked"/"SQLITE_BUSY" missed that case.
            const std::string what = e.what();
            const bool transientLock = isTransientInitLock(what);
            if (transientLock && attempt < kMaxInitLockRetries) {
                const int delayMs = kBaseRetryDelayMs * (1 << std::min(attempt, 4));
                spdlog::warn("Reference counter init hit a transient lock (attempt {}/{}); "
                             "retrying in {}ms",
                             attempt + 1, kMaxInitLockRetries, delayMs);
                // Drop the handle and cached statements so the next attempt reopens cleanly.
                pImpl->db.reset();
                pImpl->stmtCache.reset();
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
                continue;
            }
            spdlog::error("Failed to initialize reference counter database: {}", e.what());
            return Result<void>(ErrorCode::DatabaseError);
        }
    }
}

Result<void> ReferenceCounter::executeSchemaMigrations() {
    try {
        pImpl->db->execute(kReferenceSchemaBootstrapSql);

        try {
            pImpl->db->execute("ALTER TABLE block_references ADD COLUMN uncompressed_size INTEGER");
            spdlog::info("Added uncompressed_size column to block_references table");
        } catch (const std::exception& e) {
            // Only a pre-existing column is expected here. Everything else -- notably lock
            // exhaustion -- must propagate: swallowing it made a locked database look migrated.
            const std::string what = e.what();
            if (what.find("duplicate column") == std::string::npos) {
                throw;
            }
        }

        pImpl->db->execute(kReferenceSchemaTriggersAndBackfillSql);
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to execute reference counter schema migrations: {}", e.what());
        // Preserve the original text so the caller can classify contention. Collapsing this to a
        // bare DatabaseError is what made a lock during migrations unretryable.
        return Error{ErrorCode::DatabaseError, e.what()};
    }
}

// Single increment operation with both compressed and uncompressed sizes
Result<void> ReferenceCounter::increment(std::string_view blockHash, size_t compressedSize,
                                         size_t uncompressedSize) {
    YAMS_DCHECK(compressedSize > 0, "Compressed block size must be positive");
    YAMS_DCHECK(uncompressedSize >= compressedSize, "Uncompressed size must be >= compressed size");
    if (compressedSize == 0) {
        return Error{ErrorCode::InvalidArgument, "Compressed block size must be positive"};
    }
    if (uncompressedSize < compressedSize) {
        return Error{ErrorCode::InvalidArgument, "Uncompressed size must be >= compressed size"};
    }
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<void>(ErrorCode::DatabaseError);
        }

        auto stmt = pImpl->stmtCache->get(Impl::INCREMENT_STMT, "");
        stmt.bind(1, blockHash);
        stmt.bind(2, static_cast<int64_t>(compressedSize));
        stmt.bind(3, static_cast<int64_t>(uncompressedSize));
        stmt.execute();

        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to increment reference count for {}: {}", blockHash, e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

// Single decrement operation
Result<void> ReferenceCounter::decrement(std::string_view blockHash) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<void>(ErrorCode::DatabaseError);
        }

        auto stmt = pImpl->stmtCache->get(Impl::DECREMENT_STMT, "");
        stmt.bind(1, blockHash);
        stmt.execute();

        if (pImpl->db->changes() == 0) {
            // Concurrent decrements may legitimately produce zero changes
            // when ref_count already reached 0 — this is not a bug.
            spdlog::warn("Attempted to decrement non-existent or zero reference count for {}",
                         blockHash);
        }

        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to decrement reference count for {}: {}", blockHash, e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

// Get reference count
Result<uint64_t> ReferenceCounter::getRefCount(std::string_view blockHash) const {
    if (!pImpl) {
        return Result<uint64_t>(ErrorCode::NotInitialized);
    }
    try {
        // Serialize access to the SQLite handle; shared access can race on Windows builds
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<uint64_t>(ErrorCode::DatabaseError);
        }

        auto stmt = pImpl->stmtCache->get(Impl::GET_REF_COUNT_STMT, "");
        stmt.bind(1, blockHash);

        if (stmt.step()) {
            return static_cast<uint64_t>(stmt.getInt64(0));
        }

        return 0; // Block not found
    } catch (const std::exception& e) {
        spdlog::error("Failed to get reference count for {}: {}", blockHash, e.what());
        return Result<uint64_t>(ErrorCode::DatabaseError);
    }
}

// Check if block has references
Result<bool> ReferenceCounter::hasReferences(std::string_view blockHash) const {
    auto result = getRefCount(blockHash);
    if (!result) {
        return Result<bool>(result.error());
    }
    return result.value() > 0;
}

Result<std::optional<uint64_t>>
ReferenceCounter::getManifestRefCount(std::string_view manifestHash) const {
    if (!pImpl) {
        return Result<std::optional<uint64_t>>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<std::optional<uint64_t>>(ErrorCode::DatabaseError);
        }

        auto stmt = pImpl->stmtCache->get(Impl::GET_MANIFEST_REF_COUNT_STMT, "");
        stmt.bind(1, manifestHash);

        if (stmt.step()) {
            return std::optional<uint64_t>{static_cast<uint64_t>(stmt.getInt64(0))};
        }

        return std::optional<uint64_t>{std::nullopt};
    } catch (const std::exception& e) {
        spdlog::error("Failed to get manifest reference count for {}: {}", manifestHash, e.what());
        return Result<std::optional<uint64_t>>(ErrorCode::DatabaseError);
    }
}

Result<void> ReferenceCounter::deleteManifestRef(std::string_view manifestHash) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<void>(ErrorCode::DatabaseError);
        }

        auto stmt = pImpl->stmtCache->get(Impl::PRUNE_MANIFEST_STMT, "");
        stmt.bind(1, manifestHash);
        stmt.execute();
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to delete manifest reference row for {}: {}", manifestHash, e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

Result<bool>
ReferenceCounter::collectIfUnreferenced(std::string_view blockHash,
                                        const std::function<Result<void>()>& removeBlock) {
    if (!pImpl) {
        return Result<bool>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<bool>(ErrorCode::DatabaseError);
        }

        // Acquire SQLite RESERVED write lock before checking ref_count so a concurrent process
        // cannot increment 0 -> 1 between the check and removeBlock().
        pImpl->db->execute("BEGIN IMMEDIATE");
        bool txOpen = true;
        auto rollbackIfOpen = [&]() noexcept {
            if (txOpen) {
                txOpen = false;
                try {
                    pImpl->db->rollback();
                } catch (...) {
                    // Best-effort rollback on error path.
                }
            }
        };

        try {
            auto stmt = pImpl->stmtCache->get(Impl::GET_REF_COUNT_STMT, "");
            stmt.bind(1, blockHash);
            if (!stmt.step()) {
                stmt.reset();
                rollbackIfOpen();
                return false;
            }
            const auto refCount = stmt.getInt64(0);
            stmt.reset();
            if (refCount > 0) {
                rollbackIfOpen();
                return false;
            }

            auto removeRes = removeBlock();
            if (!removeRes) {
                if (removeRes.error().code == ErrorCode::ChunkNotFound) {
                    // File already absent on disk; still prune the zero-ref row to prevent GC
                    // starvation, while returning the missing-block error to the caller.
                    auto pruneStmt = pImpl->stmtCache->get(Impl::PRUNE_REF_STMT, "");
                    pruneStmt.bind(1, blockHash);
                    pruneStmt.execute();
                    pImpl->db->commit();
                    txOpen = false;
                    pImpl->statsCache.reset();
                } else {
                    rollbackIfOpen();
                }
                return Result<bool>(removeRes.error());
            }

            auto pruneStmt = pImpl->stmtCache->get(Impl::PRUNE_REF_STMT, "");
            pruneStmt.bind(1, blockHash);
            pruneStmt.execute();
            pImpl->db->commit();
            txOpen = false;
            pImpl->statsCache.reset();
            return true;
        } catch (...) {
            rollbackIfOpen();
            throw;
        }
    } catch (const std::exception& e) {
        spdlog::error("Failed to collect unreferenced block {}: {}", blockHash, e.what());
        return Result<bool>(ErrorCode::DatabaseError);
    }
}

// Get statistics
Result<RefCountStats> ReferenceCounter::getStats() const {
    try {
        // Serialize reads with writes to avoid SQLite handle reuse races on Windows
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            pImpl->statsCache.reset();
            return Result<RefCountStats>(ErrorCode::DatabaseError);
        }

        const auto before = pImpl->readStatsGeneration();
        if (before && pImpl->statsCache && pImpl->statsCache->generation == *before) {
            const auto after = pImpl->readStatsGeneration();
            if (after && *before == *after) {
                return pImpl->statsCache->value;
            }
        }
        // Never retain stale/uncertain success through a failed refresh.
        pImpl->statsCache.reset();
        RefCountStats stats{};
        bool reconciled = false;

        // Read materialized counters from ref_statistics (single-row result via scalar subselects)
        // Create statement in local scope - destructor will properly finalize
        {
            auto stmt = pImpl->db->prepare(R"(
                SELECT
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='total_blocks'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='total_references'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='total_bytes'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='total_uncompressed_bytes'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='unreferenced_blocks'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='unreferenced_bytes'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='transactions_completed'),
                  (SELECT stat_value FROM ref_statistics WHERE stat_name='transactions_rolled_back')
            )");

            if (stmt.step()) {
                stats.totalBlocks = static_cast<uint64_t>(stmt.getInt64(0));
                stats.totalReferences = static_cast<uint64_t>(stmt.getInt64(1));
                stats.totalBytes = static_cast<uint64_t>(stmt.getInt64(2));
                stats.totalUncompressedBytes = static_cast<uint64_t>(stmt.getInt64(3));
                stats.unreferencedBlocks = static_cast<uint64_t>(stmt.getInt64(4));
                stats.unreferencedBytes = static_cast<uint64_t>(stmt.getInt64(5));
                stats.transactions = static_cast<uint64_t>(stmt.getInt64(6));
                stats.rollbacks = static_cast<uint64_t>(stmt.getInt64(7));
            }
            // stmt destructor called here, finalizes sqlite3_stmt
        }

        // Defensive recomputation: if triggers drift or stats table falls behind, reconcile
        // with authoritative values from block_references.
        {
            auto recalcStmt = pImpl->db->prepare(R"(
                SELECT
                  COUNT(*) AS total_blocks,
                  IFNULL(SUM(ref_count), 0) AS total_references,
                  IFNULL(SUM(block_size), 0) AS total_bytes,
                  IFNULL(SUM(COALESCE(uncompressed_size, block_size)), 0) AS total_uncompressed_bytes,
                  COUNT(CASE WHEN ref_count = 0 THEN 1 END) AS unreferenced_blocks,
                  IFNULL(SUM(CASE WHEN ref_count = 0 THEN block_size ELSE 0 END), 0) AS unreferenced_bytes
                FROM block_references
            )");

            if (recalcStmt.step()) {
                reconciled = true;
                const auto tableBlocks = static_cast<uint64_t>(recalcStmt.getInt64(0));
                const auto tableRefs = static_cast<uint64_t>(recalcStmt.getInt64(1));
                const auto tableBytes = static_cast<uint64_t>(recalcStmt.getInt64(2));
                const auto tableUncompBytes = static_cast<uint64_t>(recalcStmt.getInt64(3));
                const auto tableUnref = static_cast<uint64_t>(recalcStmt.getInt64(4));
                const auto tableUnrefBytes = static_cast<uint64_t>(recalcStmt.getInt64(5));

                if (stats.totalBlocks != tableBlocks || stats.totalReferences != tableRefs ||
                    stats.totalBytes != tableBytes ||
                    stats.totalUncompressedBytes != tableUncompBytes ||
                    stats.unreferencedBlocks != tableUnref ||
                    stats.unreferencedBytes != tableUnrefBytes) {
                    stats.totalBlocks = tableBlocks;
                    stats.totalReferences = tableRefs;
                    stats.totalBytes = tableBytes;
                    stats.totalUncompressedBytes = tableUncompBytes;
                    stats.unreferencedBlocks = tableUnref;
                    stats.unreferencedBytes = tableUnrefBytes;
                }
            }
            // recalcStmt destructor called here, finalizes sqlite3_stmt
        }

        if (reconciled && before) {
            const auto after = pImpl->readStatsGeneration();
            if (after && *before == *after) {
                // Do not stamp a raced aggregate with a newer generation.
                pImpl->statsCache = Impl::CachedStats{*before, stats};
            }
        }
        return stats;
    } catch (const std::exception& e) {
        spdlog::error("Failed to get statistics: {}", e.what());
        return Result<RefCountStats>(ErrorCode::DatabaseError);
    }
}

// Get unreferenced blocks
Result<std::vector<std::string>>
ReferenceCounter::getUnreferencedBlocks(size_t limit, std::chrono::seconds minAge) const {
    if (!pImpl) {
        return Result<std::vector<std::string>>(ErrorCode::NotInitialized);
    }
    try {
        // Serialize access to the single SQLite handle
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || !pImpl->stmtCache) {
            return Result<std::vector<std::string>>(ErrorCode::DatabaseError);
        }

        std::vector<std::string> blocks;
        blocks.reserve(std::min<size_t>(limit, 4096));

        // Get a fresh statement (cache now returns by value)
        auto stmt = pImpl->stmtCache->get(Impl::GET_UNREFERENCED_STMT, "");
        stmt.bind(1, static_cast<int64_t>(minAge.count()));
        stmt.bind(2, static_cast<int64_t>(limit));

        while (stmt.step()) {
            blocks.emplace_back(stmt.getString(0));
        }

        return blocks;
    } catch (const std::exception& e) {
        spdlog::error("Failed to get unreferenced blocks: {}", e.what());
        return Result<std::vector<std::string>>(ErrorCode::DatabaseError);
    }
}

// Begin transaction
std::unique_ptr<IReferenceCounter::ITransaction> ReferenceCounter::beginTransaction() {
    // Transaction ID will be assigned by database AUTOINCREMENT
    return std::unique_ptr<ITransaction>(
        new Transaction(this, -1)); // -1 indicates ID not yet assigned
}

// Transaction implementation
ReferenceCounter::Transaction::Transaction(ReferenceCounter* counter, int64_t id)
    : counter_(counter), transactionId_(id),
      dbGeneration_(counter->pImpl->dbGeneration_.load(std::memory_order_acquire)), active_(true),
      committed_(false) {
    try {
        // Don't start SQLite transaction yet - operations will be batched and applied during commit
        if (counter_->pImpl->config.enableAuditLog) {
            std::unique_lock lock(counter_->pImpl->dbMutex);
            dbGeneration_ = counter_->pImpl->dbGeneration_.load(std::memory_order_acquire);
            auto stmt = counter_->pImpl->stmtCache->get(
                ReferenceCounter::Impl::INSERT_TRANSACTION_STMT, "");
            stmt.execute();

            // Get the assigned transaction ID
            transactionId_ = counter_->pImpl->db->lastInsertRowId();
        } else {
            transactionId_ =
                counter_->pImpl->nextLocalTxnId_.fetch_add(1, std::memory_order_relaxed);
        }

        YAMS_DCHECK(transactionId_ > 0, "Transaction ID must be positive");
        spdlog::debug("Started reference counting transaction {}", transactionId_);
    } catch (const std::exception& e) {
        active_ = false;
        throw std::runtime_error(fmt::format("Failed to start transaction: {}", e.what()));
    }
}

ReferenceCounter::Transaction::~Transaction() {
    try {
        Transaction::rollback();
    } catch (...) { // NOLINT(bugprone-empty-catch)
        // Suppress exceptions in destructor.
    }
}

// Move constructor
ReferenceCounter::Transaction::Transaction(Transaction&& other) noexcept
    : counter_(nullptr), transactionId_(0), dbGeneration_(0), active_(false), committed_(false) {
    std::lock_guard<std::mutex> lock(other.stateMutex_);
    counter_ = other.counter_;
    transactionId_ = other.transactionId_;
    dbGeneration_ = other.dbGeneration_;
    active_ = other.active_;
    committed_ = other.committed_;
    operations_ = std::move(other.operations_);
    prunedHashes_ = std::move(other.prunedHashes_);
    other.active_ = false;
    other.counter_ = nullptr;
}

// Move assignment
ReferenceCounter::Transaction&
ReferenceCounter::Transaction::operator=(Transaction&& other) noexcept {
    if (this != &other) {
        try {
            rollback();
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Move assignment is noexcept; rollback failures are best-effort cleanup here.
        }

        std::scoped_lock lock(stateMutex_, other.stateMutex_);
        counter_ = other.counter_;
        transactionId_ = other.transactionId_;
        dbGeneration_ = other.dbGeneration_;
        active_ = other.active_;
        committed_ = other.committed_;
        operations_ = std::move(other.operations_);
        prunedHashes_ = std::move(other.prunedHashes_);

        other.active_ = false;
        other.counter_ = nullptr;
    }
    return *this;
}

// Increment in transaction with both compressed and uncompressed sizes
void ReferenceCounter::Transaction::increment(std::string_view blockHash, size_t compressedSize,
                                              size_t uncompressedSize) {
    std::lock_guard<std::mutex> lock(stateMutex_);
    YAMS_DCHECK(active_, "Transaction must be active for increment");
    if (!active_) {
        throw std::runtime_error("Transaction is not active");
    }

    operations_.push_back({.type = Operation::Type::Increment,
                           .blockHash = std::string(blockHash),
                           .compressedSize = compressedSize,
                           .uncompressedSize = uncompressedSize,
                           .delta = 1});

    // Operations are recorded only in-memory during queue phase
    // Database writes will occur only during commit() for true atomic behavior
}

// Decrement in transaction
void ReferenceCounter::Transaction::decrement(std::string_view blockHash) {
    std::lock_guard<std::mutex> lock(stateMutex_);
    YAMS_DCHECK(active_, "Transaction must be active for decrement");
    if (!active_) {
        throw std::runtime_error("Transaction is not active");
    }

    operations_.push_back({.type = Operation::Type::Decrement,
                           .blockHash = std::string(blockHash),
                           .compressedSize = 0,
                           .uncompressedSize = 0,
                           .delta = -1});

    // Operations are recorded only in-memory during queue phase
    // Database writes will occur only during commit() for true atomic behavior
}

void ReferenceCounter::Transaction::pruneReference(std::string_view blockHash) {
    std::lock_guard<std::mutex> lock(stateMutex_);
    YAMS_DCHECK(active_, "Transaction must be active for pruneReference");
    if (!active_) {
        throw std::runtime_error("Transaction is not active");
    }
    prunedHashes_.emplace_back(blockHash);
}

void ReferenceCounter::Transaction::incrementManifest(std::string_view manifestHash) {
    std::lock_guard<std::mutex> lock(stateMutex_);
    YAMS_DCHECK(active_, "Transaction must be active for incrementManifest");
    if (!active_) {
        throw std::runtime_error("Transaction is not active");
    }
    operations_.push_back({.type = Operation::Type::IncrementManifest,
                           .blockHash = std::string(manifestHash),
                           .compressedSize = 0,
                           .uncompressedSize = 0,
                           .delta = 1});
}

void ReferenceCounter::Transaction::decrementManifest(std::string_view manifestHash) {
    std::lock_guard<std::mutex> lock(stateMutex_);
    YAMS_DCHECK(active_, "Transaction must be active for decrementManifest");
    if (!active_) {
        throw std::runtime_error("Transaction is not active");
    }
    operations_.push_back({.type = Operation::Type::DecrementManifest,
                           .blockHash = std::string(manifestHash),
                           .compressedSize = 0,
                           .uncompressedSize = 0,
                           .delta = -1});
}

// Commit transaction
Result<void> ReferenceCounter::Transaction::commit() {
    std::lock_guard<std::mutex> stateLock(stateMutex_);
    if (!active_) {
        return Result<void>(ErrorCode::TransactionFailed);
    }

    if (!counter_ || !counter_->pImpl) {
        active_ = false;
        return Result<void>(ErrorCode::TransactionFailed);
    }

    try {
        const auto dbMutexWaitStart = std::chrono::steady_clock::now();
        std::unique_lock lock(counter_->pImpl->dbMutex);
        recordRefCounterCommitPhase("db_mutex_wait", dbMutexWaitStart);

        if (!counter_->pImpl->db || !counter_->pImpl->stmtCache) {
            active_ = false;
            return Result<void>(ErrorCode::TransactionFailed);
        }

        if (counter_->pImpl->dbGeneration_.load(std::memory_order_acquire) != dbGeneration_) {
            active_ = false;
            return Result<void>(ErrorCode::TransactionFailed);
        }

        const bool auditEnabled = counter_->pImpl->config.enableAuditLog;

        // Start SQLite transaction for atomic operation application
        const auto beginStart = std::chrono::steady_clock::now();
        counter_->pImpl->db->beginTransaction();
        recordRefCounterCommitPhase("begin", beginStart);

        try {
            // Apply all queued operations atomically
            const auto applyOpsStart = std::chrono::steady_clock::now();
            for (const auto& op : operations_) {
                switch (op.type) {
                    case Operation::Type::Increment: {
                        if (op.compressedSize == 0) {
                            throw std::invalid_argument("Compressed block size must be positive");
                        }
                        if (op.uncompressedSize < op.compressedSize) {
                            throw std::invalid_argument(
                                "Uncompressed size must be >= compressed size");
                        }
                        auto stmt = counter_->pImpl->stmtCache->get(
                            ReferenceCounter::Impl::INCREMENT_STMT, "");
                        stmt.bind(1, op.blockHash);
                        stmt.bind(2, static_cast<int64_t>(op.compressedSize));
                        stmt.bind(3, static_cast<int64_t>(op.uncompressedSize));
                        stmt.execute();
                        break;
                    }
                    case Operation::Type::Decrement: {
                        auto stmt = counter_->pImpl->stmtCache->get(
                            ReferenceCounter::Impl::DECREMENT_STMT, "");
                        stmt.bind(1, op.blockHash);
                        stmt.execute();
                        break;
                    }
                    case Operation::Type::IncrementManifest: {
                        auto stmt = counter_->pImpl->stmtCache->get(
                            ReferenceCounter::Impl::INCREMENT_MANIFEST_STMT, "");
                        stmt.bind(1, op.blockHash);
                        stmt.execute();
                        break;
                    }
                    case Operation::Type::DecrementManifest: {
                        // Leave ref_count = 0 durably in manifest_references until physical
                        // manifest removal succeeds and calls deleteManifestRef(), so a retry
                        // after failed physical cleanup skips committed chunk decrements.
                        auto stmt = counter_->pImpl->stmtCache->get(
                            ReferenceCounter::Impl::DECREMENT_MANIFEST_STMT, "");
                        stmt.bind(1, op.blockHash);
                        stmt.execute();
                        break;
                    }
                }
            }
            recordRefCounterCommitPhase("apply_ops", applyOpsStart);

            // Prune reference rows for blocks garbage-collected from storage
            const auto pruneRefsStart = std::chrono::steady_clock::now();
            if (!prunedHashes_.empty()) {
                auto pruneStmt =
                    counter_->pImpl->stmtCache->get(ReferenceCounter::Impl::PRUNE_REF_STMT, "");
                for (const auto& hash : prunedHashes_) {
                    pruneStmt.reset();
                    pruneStmt.bind(1, std::string_view{hash});
                    pruneStmt.execute();
                }
            }
            recordRefCounterCommitPhase("prune_refs", pruneRefsStart);

            if (auditEnabled) {
                // Record block operations in audit log during commit
                const auto auditRowsStart = std::chrono::steady_clock::now();
                if (!operations_.empty()) {
                    auto stmt =
                        counter_->pImpl->stmtCache->get(ReferenceCounter::Impl::INSERT_OP_STMT, "");
                    for (const auto& op : operations_) {
                        if (op.type != Operation::Type::Increment &&
                            op.type != Operation::Type::Decrement) {
                            continue;
                        }
                        stmt.reset();
                        stmt.bind(1, transactionId_);
                        stmt.bind(2, op.blockHash);
                        stmt.bind(3, op.type == Operation::Type::Increment
                                         ? std::string_view{"INCREMENT"}
                                         : std::string_view{"DECREMENT"});
                        // Schema requires positive delta; operation type indicates direction.
                        stmt.bind(4, 1);
                        stmt.bind(5, static_cast<int64_t>(op.compressedSize));
                        stmt.execute();
                    }
                }
                recordRefCounterCommitPhase("audit_rows", auditRowsStart);

                // Update transaction state
                const auto updateStateStart = std::chrono::steady_clock::now();
                auto stmt = counter_->pImpl->stmtCache->get(
                    ReferenceCounter::Impl::UPDATE_TRANSACTION_STMT, "");
                stmt.bind(1, std::string_view{"COMMITTED"});
                stmt.bind(2, transactionId_);
                stmt.execute();
                recordRefCounterCommitPhase("update_state", updateStateStart);
            }

            // Update statistics
            const auto updateStatsStart = std::chrono::steady_clock::now();
            counter_->updateStatisticsLocked("transactions_completed", 1);
            recordRefCounterCommitPhase("update_stats", updateStatsStart);

            // Commit SQLite transaction
            const auto sqliteCommitStart = std::chrono::steady_clock::now();
            counter_->pImpl->db->commit();
            recordRefCounterCommitPhase("sqlite_commit", sqliteCommitStart);

            active_ = false;
            committed_ = true;
            YAMS_POSTCONDITION(!active_ && committed_,
                               "Transaction must be committed and inactive after commit");

            spdlog::debug("Committed transaction {} with {} operations", transactionId_,
                          operations_.size());

            return {};

        } catch (const std::exception& e) {
            // Rollback SQLite transaction on any error
            counter_->pImpl->db->rollback();
            throw;
        }

    } catch (const std::exception& e) {
        spdlog::error("Failed to commit transaction {}: {}", transactionId_, e.what());
        // Mark logical transaction as failed
        active_ = false;
        return Result<void>(ErrorCode::TransactionFailed);
    }
}

// Rollback transaction
void ReferenceCounter::Transaction::rollback() {
    std::lock_guard<std::mutex> stateLock(stateMutex_);
    if (!active_) {
        return;
    }

    try {
        std::unique_lock lock(counter_->pImpl->dbMutex);

        if (counter_->pImpl->dbGeneration_.load(std::memory_order_acquire) != dbGeneration_) {
            operations_.clear();
            prunedHashes_.clear();
            active_ = false;
            return;
        }

        if (counter_->pImpl->config.enableAuditLog) {
            // Update transaction state (no SQLite transaction to rollback since operations were
            // queued)
            auto stmt = counter_->pImpl->stmtCache->get(
                ReferenceCounter::Impl::UPDATE_TRANSACTION_STMT, "");
            stmt.bind(1, std::string_view{"ROLLED_BACK"});
            stmt.bind(2, transactionId_);
            stmt.execute();
        }

        // Update statistics
        counter_->updateStatisticsLocked("transactions_rolled_back", 1);

        // Log and clear queued operations, then mark as inactive
        size_t operationCount = operations_.size();
        operations_.clear();
        prunedHashes_.clear();
        active_ = false;

        spdlog::debug("Rolled back transaction {} (cleared {} queued operations)", transactionId_,
                      operationCount);
    } catch (const std::exception& e) {
        spdlog::error("Error during rollback of transaction {}: {}", transactionId_, e.what());
        // Force inactive state even if update failed
        active_ = false;
    }
    YAMS_POSTCONDITION(!active_, "Transaction must be inactive after rollback");
}

bool ReferenceCounter::Transaction::isActive() const {
    std::lock_guard<std::mutex> lock(stateMutex_);
    return active_;
}

// Update statistics (caller must hold pImpl->dbMutex)
Result<void> ReferenceCounter::updateStatisticsLocked(const std::string& statName, int64_t delta) {
    if (!pImpl || !pImpl->stmtCache) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        auto stmt = pImpl->stmtCache->get(ReferenceCounter::Impl::UPDATE_STATS_STMT, "");
        stmt.bind(1, delta);
        stmt.bind(2, statName);
        stmt.execute();

        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to update statistic {}: {}", statName, e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

// Update statistics (public, thread-safe)
Result<void> ReferenceCounter::updateStatistics(const std::string& statName, int64_t delta) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    std::unique_lock lock(pImpl->dbMutex);
    return updateStatisticsLocked(statName, delta);
}

Result<void>
ReferenceCounter::commitTransactionBatches(std::span<const RefTransactionBatch> batches) {
    if (batches.empty()) {
        return {};
    }

    try {
        const auto dbMutexWaitStart = std::chrono::steady_clock::now();
        std::unique_lock lock(pImpl->dbMutex);
        detail::recordRefCounterWriterTiming("batch_db_mutex_wait", dbMutexWaitStart);

        const auto beginStart = std::chrono::steady_clock::now();
        pImpl->db->beginTransaction();
        detail::recordRefCounterWriterTiming("batch_begin", beginStart);

        try {
            const bool auditEnabled = pImpl->config.enableAuditLog;
            std::optional<Statement> insertTxnStmt;
            std::optional<Statement> insertOpStmt;
            std::optional<Statement> updateTxnStmt;
            if (auditEnabled) {
                insertTxnStmt.emplace(pImpl->stmtCache->get(Impl::INSERT_TRANSACTION_STMT, ""));
                insertOpStmt.emplace(pImpl->stmtCache->get(Impl::INSERT_OP_STMT, ""));
                updateTxnStmt.emplace(pImpl->stmtCache->get(Impl::UPDATE_TRANSACTION_STMT, ""));
            }
            auto incrementStmt = pImpl->stmtCache->get(Impl::INCREMENT_STMT, "");
            auto decrementStmt = pImpl->stmtCache->get(Impl::DECREMENT_STMT, "");
            auto pruneStmt = pImpl->stmtCache->get(Impl::PRUNE_REF_STMT, "");
            auto incrementManifestStmt = pImpl->stmtCache->get(Impl::INCREMENT_MANIFEST_STMT, "");
            auto decrementManifestStmt = pImpl->stmtCache->get(Impl::DECREMENT_MANIFEST_STMT, "");
            auto updateStatsStmt = pImpl->stmtCache->get(Impl::UPDATE_STATS_STMT, "");

            for (const auto& batch : batches) {
                int64_t transactionId = 0;
                if (auditEnabled) {
                    insertTxnStmt->reset();
                    insertTxnStmt->execute();
                    transactionId = pImpl->db->lastInsertRowId();
                }

                const auto applyOpsStart = std::chrono::steady_clock::now();
                for (const auto& op : batch.operations) {
                    switch (op.type) {
                        case RefDelta::Type::Increment:
                            incrementStmt.reset();
                            incrementStmt.bind(1, op.blockHash);
                            incrementStmt.bind(2, static_cast<int64_t>(op.compressedSize));
                            incrementStmt.bind(3, static_cast<int64_t>(op.uncompressedSize));
                            incrementStmt.execute();
                            break;
                        case RefDelta::Type::Decrement:
                            decrementStmt.reset();
                            decrementStmt.bind(1, op.blockHash);
                            decrementStmt.execute();
                            break;
                        case RefDelta::Type::Prune:
                            pruneStmt.reset();
                            pruneStmt.bind(1, op.blockHash);
                            pruneStmt.execute();
                            break;
                        case RefDelta::Type::IncrementManifest:
                            incrementManifestStmt.reset();
                            incrementManifestStmt.bind(1, op.blockHash);
                            incrementManifestStmt.execute();
                            break;
                        case RefDelta::Type::DecrementManifest:
                            decrementManifestStmt.reset();
                            decrementManifestStmt.bind(1, op.blockHash);
                            decrementManifestStmt.execute();
                            break;
                    }
                    detail::recordRefCounterWriterValue("committed_ops", 1);
                }
                detail::recordRefCounterWriterTiming("batch_apply_ops", applyOpsStart);

                if (auditEnabled) {
                    const auto auditRowsStart = std::chrono::steady_clock::now();
                    for (const auto& op : batch.operations) {
                        // ref_transaction_ops enforces CHECK (operation IN ('INCREMENT',
                        // 'DECREMENT')). Match Transaction::commit() by recording only block
                        // increments and decrements.
                        if (op.type != RefDelta::Type::Increment &&
                            op.type != RefDelta::Type::Decrement) {
                            continue;
                        }
                        insertOpStmt->reset();
                        insertOpStmt->bind(1, transactionId);
                        insertOpStmt->bind(2, op.blockHash);
                        switch (op.type) {
                            case RefDelta::Type::Increment:
                                insertOpStmt->bind(3, std::string_view{"INCREMENT"});
                                insertOpStmt->bind(4, 1);
                                insertOpStmt->bind(5, static_cast<int64_t>(op.compressedSize));
                                break;
                            case RefDelta::Type::Decrement:
                                insertOpStmt->bind(3, std::string_view{"DECREMENT"});
                                insertOpStmt->bind(4, 1);
                                insertOpStmt->bind(5, static_cast<int64_t>(op.compressedSize));
                                break;
                            case RefDelta::Type::Prune:
                            case RefDelta::Type::IncrementManifest:
                            case RefDelta::Type::DecrementManifest:
                                break;
                        }
                        insertOpStmt->execute();
                    }
                    detail::recordRefCounterWriterTiming("batch_audit_rows", auditRowsStart);

                    const auto updateStateStart = std::chrono::steady_clock::now();
                    updateTxnStmt->reset();
                    updateTxnStmt->bind(1, std::string_view{"COMMITTED"});
                    updateTxnStmt->bind(2, transactionId);
                    updateTxnStmt->execute();
                    detail::recordRefCounterWriterTiming("batch_update_state", updateStateStart);
                }

                const auto updateStatsStart = std::chrono::steady_clock::now();
                updateStatsStmt.reset();
                updateStatsStmt.bind(1, int64_t{1});
                updateStatsStmt.bind(2, std::string_view{"transactions_completed"});
                updateStatsStmt.execute();
                detail::recordRefCounterWriterTiming("batch_update_stats", updateStatsStart);
            }

            const auto sqliteCommitStart = std::chrono::steady_clock::now();
            pImpl->db->commit();
            detail::recordRefCounterWriterTiming("batch_sqlite_commit", sqliteCommitStart);
            return {};
        } catch (const std::exception&) {
            pImpl->db->rollback();
            throw;
        }
    } catch (const std::exception& e) {
        spdlog::error("Failed to commit {} reference transaction batches: {}", batches.size(),
                      e.what());
        return Result<void>(ErrorCode::TransactionFailed);
    }
}

// Maintenance operations
Result<void> ReferenceCounter::vacuum() {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<void>(ErrorCode::DatabaseError);
        }
        pImpl->db->vacuum();
        spdlog::debug("Database vacuum completed");
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to vacuum database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

Result<void> ReferenceCounter::checkpoint() {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<void>(ErrorCode::DatabaseError);
        }
        pImpl->db->checkpoint();
        spdlog::debug("WAL checkpoint completed");
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to checkpoint database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

bool ReferenceCounter::releaseIdleMemory() {
    if (!pImpl) {
        return false;
    }
    std::unique_lock lock(pImpl->dbMutex, std::try_to_lock);
    if (!lock.owns_lock() || !pImpl->db) {
        return false;
    }
    return pImpl->db->releaseMemory();
}

Result<void> ReferenceCounter::analyze() {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<void>(ErrorCode::DatabaseError);
        }
        pImpl->db->analyze();
        spdlog::debug("Database analysis completed");
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to analyze database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

Result<uint64_t> ReferenceCounter::pruneAuditHistory() {
    if (!pImpl) {
        return Result<uint64_t>(ErrorCode::NotInitialized);
    }

    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<uint64_t>(ErrorCode::NotInitialized);
        }

        const auto hasAnyRow = [&](const char* sql) -> bool {
            auto stmt = pImpl->db->prepare(sql);
            return stmt.step();
        };

        const auto queryCount = [&](const char* sql) -> uint64_t {
            auto stmt = pImpl->db->prepare(sql);
            if (!stmt.step() || stmt.columnCount() < 1 || stmt.isNull(0)) {
                return 0;
            }
            const auto raw = stmt.getInt64(0);
            return raw > 0 ? static_cast<uint64_t>(raw) : 0;
        };

        const bool fkWasOn = queryCount("PRAGMA foreign_keys") != 0;

        // O(1) existence pre-check before toggling foreign_keys or taking an immediate write lock.
        const bool preHasAudit = hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1");
        const bool preHasTxns = hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
        const bool preHasOps = hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
        const bool preHasPending =
            preHasTxns &&
            hasAnyRow("SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");
        if (!preHasAudit && (preHasPending || (!preHasTxns && !preHasOps))) {
            return uint64_t{0};
        }

        // PRAGMA foreign_keys is a no-op inside a transaction; toggle outside BEGIN/COMMIT and
        // always restore on scope exit after the transaction has ended.
        struct ForeignKeysGuard {
            Database* db;
            bool restore;
            ~ForeignKeysGuard() {
                if (restore && db) {
                    try {
                        db->execute("PRAGMA foreign_keys = ON");
                    } catch (const std::exception& e) {
                        spdlog::warn("Failed to restore PRAGMA foreign_keys = ON: {}", e.what());
                    }
                }
            }
        } fkGuard{pImpl->db.get(), fkWasOn};

        if (fkWasOn) {
            pImpl->db->execute("PRAGMA foreign_keys = OFF");
        }

        uint64_t totalPruned = 0;
        pImpl->db->beginTransaction();
        try {
            if (hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1")) {
                const uint64_t auditRows = queryCount("SELECT COUNT(*) FROM ref_audit_log");
                pImpl->db->execute(R"(
                    DROP TABLE IF EXISTS ref_audit_log;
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
                    CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON ref_audit_log(timestamp);
                    CREATE INDEX IF NOT EXISTS idx_audit_block ON ref_audit_log(block_hash);
                )");
                totalPruned += auditRows;
            }

            const bool hasTxns = hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
            const bool hasOps = hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
            const bool hasPending =
                hasTxns &&
                hasAnyRow("SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");
            if (!hasPending && (hasTxns || hasOps)) {
                const uint64_t txnRows =
                    hasTxns ? queryCount("SELECT COUNT(*) FROM ref_transactions") : 0;
                const uint64_t opRows =
                    hasOps ? queryCount("SELECT COUNT(*) FROM ref_transaction_ops") : 0;
                pImpl->db->execute(R"(
                    DROP TABLE IF EXISTS ref_transaction_ops;
                    DROP TABLE IF EXISTS ref_transactions;
                    CREATE TABLE ref_transactions (
                        transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        start_timestamp INTEGER NOT NULL,
                        commit_timestamp INTEGER,
                        state TEXT NOT NULL DEFAULT 'PENDING',
                        description TEXT,
                        CHECK (state IN ('PENDING', 'COMMITTED', 'ROLLED_BACK'))
                    );
                    CREATE TABLE ref_transaction_ops (
                        op_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        transaction_id INTEGER NOT NULL,
                        block_hash TEXT NOT NULL,
                        operation TEXT NOT NULL,
                        delta INTEGER NOT NULL DEFAULT 1,
                        block_size INTEGER,
                        timestamp INTEGER NOT NULL,
                        FOREIGN KEY (transaction_id) REFERENCES ref_transactions(transaction_id),
                        CHECK (operation IN ('INCREMENT', 'DECREMENT')),
                        CHECK (delta > 0)
                    );
                    CREATE INDEX IF NOT EXISTS idx_transaction_ops
                        ON ref_transaction_ops(transaction_id);
                )");
                totalPruned += txnRows + opRows;
            }

            pImpl->db->commit();
        } catch (const std::exception&) {
            pImpl->db->rollback();
            throw;
        }

        spdlog::info("Pruned {} audit/transaction rows from reference database", totalPruned);
        return totalPruned;
    } catch (const std::exception& e) {
        spdlog::error("Failed to prune reference database audit history: {}", e.what());
        return Result<uint64_t>(ErrorCode::DatabaseError);
    }
}

// Backup and restore
Result<void> ReferenceCounter::backup(const std::filesystem::path& destPath) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        // Integrity check must be exclusive on this connection
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<void>(ErrorCode::DatabaseError);
        }
        pImpl->db->backup(destPath);
        spdlog::debug("Database backed up to {}", destPath.string());
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to backup database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

Result<void> ReferenceCounter::restore(const std::filesystem::path& srcPath) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);

        // Validate source backup BEFORE closing live DB or touching sidecars.
        std::error_code srcEc;
        if (!std::filesystem::exists(srcPath, srcEc) || srcEc ||
            !std::filesystem::is_regular_file(srcPath, srcEc) || srcEc) {
            return Error{ErrorCode::DatabaseError,
                         "Restore source does not exist or is not a regular file: " +
                             srcPath.string()};
        }

        // Stage backup into a unique sibling temp file and fsync it before swapping.
        auto stagedPath = pImpl->config.databasePath;
        stagedPath += ".restore.tmp." + yams::common::detail::randomTempSuffixHex();
        std::error_code copyEc;
        std::filesystem::copy_file(srcPath, stagedPath,
                                   std::filesystem::copy_options::overwrite_existing, copyEc);
        if (copyEc) {
            std::error_code rmEc;
            std::filesystem::remove(stagedPath, rmEc);
            return Error{ErrorCode::IOError, "Failed to stage restore backup: " + copyEc.message()};
        }
        if (!yams::common::fsyncFile(stagedPath)) {
            std::error_code rmEc;
            std::filesystem::remove(stagedPath, rmEc);
            return Error{ErrorCode::IOError, "Failed to fsync staged restore backup"};
        }

        // Validate the staged SQLite image before discarding the live database and sidecars.
        try {
            Database probeDb(stagedPath);
            if (!probeDb.checkIntegrity()) {
                std::error_code rmEc;
                std::filesystem::remove(stagedPath, rmEc);
                return Error{ErrorCode::InvalidData,
                             "Staged restore backup failed SQLite integrity check"};
            }
        } catch (const std::exception& e) {
            std::error_code rmEc;
            std::filesystem::remove(stagedPath, rmEc);
            return Error{ErrorCode::InvalidData,
                         std::string("Staged restore backup is not a valid SQLite database: ") +
                             e.what()};
        }

        // Invalidate and close live database only after the staged replacement is durable and
        // valid.
        pImpl->dbGeneration_.fetch_add(1, std::memory_order_release);
        pImpl->statsCache.reset();
        pImpl->stmtCache.reset();
        pImpl->db.reset();

        // Remove stale WAL/SHM sidecars so SQLite does not replay old frames onto the backup.
        std::error_code rmEc;
        auto walPath = pImpl->config.databasePath;
        walPath += "-wal";
        auto shmPath = pImpl->config.databasePath;
        shmPath += "-shm";
        for (const auto& sidecar : {walPath, shmPath}) {
            std::error_code scRmEc;
            std::filesystem::remove(sidecar, scRmEc);
            std::error_code scExistsEc;
            const bool stillExists = std::filesystem::exists(sidecar, scExistsEc);
            if (scRmEc && (scExistsEc || stillExists)) {
                std::filesystem::remove(stagedPath, rmEc);
                return Error{ErrorCode::IOError, "Failed to remove stale database sidecar " +
                                                     sidecar.string() + ": " + scRmEc.message()};
            }
        }

        // Atomically swap staged backup into place (Windows-safe replacement).
        if (auto swapRes = yams::common::atomicReplaceFile(stagedPath, pImpl->config.databasePath);
            !swapRes) {
            std::filesystem::remove(stagedPath, rmEc);
            return Error{ErrorCode::IOError, "Failed to replace database with staged backup: " +
                                                 swapRes.error().message};
        }

        if (!yams::common::fsyncDirectory(pImpl->config.databasePath.parent_path())) {
            spdlog::warn("Directory fsync failed after reference database restore at {}",
                         pImpl->config.databasePath.parent_path().string());
        }

        // Re-initialize
        return initializeDatabase();
    } catch (const std::exception& e) {
        spdlog::error("Failed to restore database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

// Verify integrity
Result<bool> ReferenceCounter::verifyIntegrity() const {
    if (!pImpl) {
        return Result<bool>(ErrorCode::NotInitialized);
    }
    try {
        // Exclusive lock: underlying SQLite handle is NOMUTEX
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<bool>(ErrorCode::DatabaseError);
        }
        return pImpl->db->checkIntegrity();
    } catch (const std::exception& e) {
        spdlog::error("Failed to verify database integrity: {}", e.what());
        return Result<bool>(ErrorCode::DatabaseError);
    }
}

#ifdef YAMS_TESTING
Result<int> ReferenceCounter::testing_querySynchronousMode() const {
    if (!pImpl) {
        return Result<int>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db) {
            return Result<int>(ErrorCode::DatabaseError);
        }
        auto stmt = pImpl->db->prepare("PRAGMA synchronous");
        if (!stmt.step()) {
            return Result<int>(ErrorCode::DatabaseError);
        }
        return static_cast<int>(stmt.getInt64(0));
    } catch (const std::exception& e) {
        spdlog::error("Failed to query PRAGMA synchronous: {}", e.what());
        return Result<int>(ErrorCode::DatabaseError);
    }
}
#endif

// Factory function
std::unique_ptr<IReferenceCounter> createReferenceCounter(ReferenceCounter::Config config) {
    try {
        return std::make_unique<ReferenceCounter>(std::move(config));
    } catch (const std::exception& e) {
        spdlog::error("createReferenceCounter failed: {}", e.what());
        return nullptr;
    }
}

} // namespace yams::storage
