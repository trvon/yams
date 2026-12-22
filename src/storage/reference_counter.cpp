#include <yams/common/fs_utils.h>
#include <yams/common/phase_timing_registry.hpp>
#include <yams/core/assert.hpp>
#include <yams/storage/reference_counter.h>
#include <yams/storage/reference_counter_writer.h>
#include <yams/storage/reference_db.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <thread>
#include <utility>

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

auto& refCounterCommitRegistry() {
    static common::AtomicMetricRegistry<8> reg({
        "db_mutex_wait",
        "begin",
        "apply_ops",
        "prune_refs",
        "audit_rows",
        "update_state",
        "update_stats",
        "sqlite_commit",
    });
    return reg;
}

void recordRefCounterCommitPhase(std::string_view phase,
                                 std::chrono::steady_clock::time_point start) {
    refCounterCommitRegistry().recordTiming(phase, start);
}

std::filesystem::path findReferenceSchemaSql() {
    namespace fs = std::filesystem;
    std::vector<fs::path> searchPaths;

    // NOLINTNEXTLINE(concurrency-mt-unsafe): process config is read during initialization.
    if (const char* dataDir = std::getenv("YAMS_DATA_DIR")) {
        searchPaths.push_back(fs::path(dataDir) / "reference_schema.sql");
        searchPaths.push_back(fs::path(dataDir) / "sql" / "reference_schema.sql");
    }

    try {
#ifdef __linux__
        char result[PATH_MAX]{};
        ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
        if (count != -1) {
            fs::path exePath(std::string(result, count));
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#elif defined(__APPLE__)
        char path[1024]{};
        uint32_t size = sizeof(path);
        if (_NSGetExecutablePath(path, &size) == 0) {
            fs::path exePath(path);
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#elif defined(_WIN32)
        wchar_t path[MAX_PATH];
        DWORD len = GetModuleFileNameW(nullptr, path, MAX_PATH);
        if (len > 0 && len < MAX_PATH) {
            fs::path exePath(path);
            searchPaths.push_back(exePath.parent_path() / "sql" / "reference_schema.sql");
            searchPaths.push_back(exePath.parent_path().parent_path() / "sql" /
                                  "reference_schema.sql");
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "sql" /
                                  "reference_schema.sql");
        }
#endif
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }

    searchPaths.push_back("/usr/local/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/opt/homebrew/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/usr/share/yams/sql/reference_schema.sql");
    searchPaths.push_back("/opt/yams/share/sql/reference_schema.sql");
    searchPaths.push_back("sql/reference_schema.sql");
    searchPaths.push_back("../sql/reference_schema.sql");
    searchPaths.push_back("../../sql/reference_schema.sql");
    searchPaths.push_back("../../../sql/reference_schema.sql");

    // NOLINTNEXTLINE(concurrency-mt-unsafe): process config is read during initialization.
    if (const char* home = std::getenv("HOME")) {
        searchPaths.push_back(fs::path(home) / ".local" / "share" / "yams" / "sql" /
                              "reference_schema.sql");
    }

    for (const auto& path : searchPaths) {
        if (fs::exists(path) && fs::is_regular_file(path)) {
            spdlog::debug("Found reference_schema.sql at: {}", path.string());
            return path;
        }
    }
    spdlog::debug("reference_schema.sql not found in any search path");
    return {};
}

// Base tables/views/indexes for fresh DBs; triggers and stats backfill live solely in
// kReferenceSchemaTriggersAndBackfillSql (applied unconditionally by executeSchemaMigrations).
constexpr auto kInlineReferenceSchemaSql = R"(
    PRAGMA foreign_keys = ON;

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

    CREATE TABLE IF NOT EXISTS manifest_references (
        manifest_hash TEXT PRIMARY KEY,
        ref_count INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        last_accessed INTEGER NOT NULL,
        CHECK (ref_count >= 0)
    );

    CREATE TABLE IF NOT EXISTS ref_transactions (
        transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
        start_timestamp INTEGER NOT NULL,
        commit_timestamp INTEGER,
        state TEXT NOT NULL DEFAULT 'PENDING',
        description TEXT,
        CHECK (state IN ('PENDING', 'COMMITTED', 'ROLLED_BACK'))
    );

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

    CREATE TABLE IF NOT EXISTS ref_statistics (
        stat_name TEXT PRIMARY KEY,
        stat_value INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );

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

    CREATE INDEX IF NOT EXISTS idx_ref_count ON block_references(ref_count);
    CREATE INDEX IF NOT EXISTS idx_last_accessed ON block_references(last_accessed);
    CREATE INDEX IF NOT EXISTS idx_block_size ON block_references(block_size);
    CREATE INDEX IF NOT EXISTS idx_transaction_ops ON ref_transaction_ops(transaction_id);
    CREATE INDEX IF NOT EXISTS idx_audit_timestamp ON ref_audit_log(timestamp);
    CREATE INDEX IF NOT EXISTS idx_audit_block ON ref_audit_log(block_hash);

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

// Drops the per-commit WAL sync for the enclosing scope. The caller must hold the exclusive
// connection lock, and any transaction must end before the scope does. Checks the active journal
// mode, not the config: SQLite can decline WAL, and a rollback journal needs FULL.
class RelaxedWalSync {
public:
    explicit RelaxedWalSync(Database& db) {
        {
            auto mode = db.prepare("PRAGMA journal_mode");
            if (!mode.step() || mode.getString(0) != "wal") {
                return;
            }
        }
        db.execute("PRAGMA synchronous = NORMAL");
        db_ = &db;
    }
    ~RelaxedWalSync() {
        if (db_) {
            try {
                db_->execute("PRAGMA synchronous = FULL");
            } catch (const std::exception& e) {
                spdlog::error("Failed to restore PRAGMA synchronous = FULL: {}", e.what());
            }
        }
    }
    RelaxedWalSync(const RelaxedWalSync&) = delete;
    RelaxedWalSync& operator=(const RelaxedWalSync&) = delete;

private:
    Database* db_{nullptr};
};

bool isTransientInitLock(const std::string& message) {
    return message.find("database is locked") != std::string::npos ||
           message.find("database table is locked") != std::string::npos ||
           message.find("SQLITE_BUSY") != std::string::npos ||
           message.find("max retries exceeded") != std::string::npos;
}

} // namespace

void resetRefCounterCommitPhaseTimings() {
    refCounterCommitRegistry().reset();
}

std::unordered_map<std::string, RefCounterCommitPhaseTiming>
getRefCounterCommitPhaseTimingsSnapshot() {
    return refCounterCommitRegistry().snapshot<RefCounterCommitPhaseTiming>();
}

struct ReferenceCounter::Impl {
    struct WriteStatements {
        std::optional<Statement> increment;
        std::optional<Statement> decrement;
        std::optional<Statement> prune;
        std::optional<Statement> incrementManifest;
        std::optional<Statement> decrementManifest;
        std::optional<Statement> updateStats;
        std::optional<Statement> insertTxn;
        std::optional<Statement> insertOp;
        std::optional<Statement> updateTxn;

        void clear() noexcept {
            increment.reset();
            decrement.reset();
            prune.reset();
            incrementManifest.reset();
            decrementManifest.reset();
            updateStats.reset();
            insertTxn.reset();
            insertOp.reset();
            updateTxn.reset();
        }
    };

    Config config;
    std::unique_ptr<Database> db;
    std::unique_ptr<StatementCache> stmtCache;
    // Declared after db/stmtCache so cached sqlite3_stmt handles finalize before sqlite3_close.
    WriteStatements writeStmts;
    mutable std::shared_mutex dbMutex;

    void closeDatabaseLocked() noexcept {
        writeStmts.clear();
        stmtCache.reset();
        db.reset();
    }

    struct StatsGeneration {
        int64_t totalChanges;
        int64_t dataVersion;
        bool operator==(const StatsGeneration&) const = default;
    };
    struct CachedStats {
        StatsGeneration generation;
        RefCountStats value;
    };
    std::optional<CachedStats> statsCache;
    std::atomic<int64_t> nextLocalTxnId_{1};
    std::atomic<uint64_t> dbGeneration_{1};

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

    std::optional<StatsGeneration> readStatsGeneration() const {
        if (!db) {
            return std::nullopt;
        }
        try {
            const auto readScalar = [&](const char* sql) -> std::optional<int64_t> {
                auto stmt = db->prepare(sql);
                if (!stmt.step() || stmt.columnCount() != 1 || stmt.isNull(0)) {
                    return std::nullopt;
                }
                const auto value = stmt.getInt64(0);
                return value >= 0 ? std::optional<int64_t>{value} : std::nullopt;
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
            return std::nullopt;
        }
    }

    // Unified batch applier shared by Transaction::commit() and commitTransactionBatches().
    // Prepares every statement once outside the op loop and reuses via reset().
    void applyBatchesLocked(std::span<const RefTransactionBatch> batches, bool recordWriterMetrics,
                            std::optional<int64_t> existingTxnId = std::nullopt) {
        auto recordPhase = [&](std::string_view commitPhase, std::string_view writerPhase,
                               std::chrono::steady_clock::time_point start) {
            if (recordWriterMetrics) {
                detail::recordRefCounterWriterTiming(writerPhase, start);
            } else {
                recordRefCounterCommitPhase(commitPhase, start);
            }
        };

        const auto beginStart = std::chrono::steady_clock::now();
        db->beginTransaction();
        recordPhase("begin", "batch_begin", beginStart);

        try {
            auto ensureStmt = [&](std::optional<Statement>& slot, const char* key) -> Statement& {
                if (!slot) {
                    slot.emplace(stmtCache->get(key, ""));
                }
                return *slot;
            };
            const bool auditEnabled = config.enableAuditLog;

            for (const auto& batch : batches) {
                int64_t transactionId = existingTxnId.value_or(0);
                if (auditEnabled && !existingTxnId.has_value()) {
                    auto& insertTxnStmt = ensureStmt(writeStmts.insertTxn, INSERT_TRANSACTION_STMT);
                    insertTxnStmt.reset();
                    insertTxnStmt.execute();
                    transactionId = db->lastInsertRowId();
                }

                const auto applyOpsStart = std::chrono::steady_clock::now();
                for (const auto& op : batch.operations) {
                    switch (op.type) {
                        case RefDelta::Type::Increment: {
                            if (op.compressedSize == 0) {
                                throw std::invalid_argument(
                                    "Compressed block size must be positive");
                            }
                            if (op.uncompressedSize < op.compressedSize) {
                                throw std::invalid_argument(
                                    "Uncompressed size must be >= compressed size");
                            }
                            auto& stmt = ensureStmt(writeStmts.increment, INCREMENT_STMT);
                            stmt.reset();
                            stmt.bind(1, op.blockHash);
                            stmt.bind(2, static_cast<int64_t>(op.compressedSize));
                            stmt.bind(3, static_cast<int64_t>(op.uncompressedSize));
                            stmt.execute();
                            break;
                        }
                        case RefDelta::Type::Decrement: {
                            auto& stmt = ensureStmt(writeStmts.decrement, DECREMENT_STMT);
                            stmt.reset();
                            stmt.bind(1, op.blockHash);
                            stmt.execute();
                            break;
                        }
                        case RefDelta::Type::Prune: {
                            auto& stmt = ensureStmt(writeStmts.prune, PRUNE_REF_STMT);
                            stmt.reset();
                            stmt.bind(1, op.blockHash);
                            stmt.execute();
                            break;
                        }
                        case RefDelta::Type::IncrementManifest: {
                            auto& stmt =
                                ensureStmt(writeStmts.incrementManifest, INCREMENT_MANIFEST_STMT);
                            stmt.reset();
                            stmt.bind(1, op.blockHash);
                            stmt.execute();
                            break;
                        }
                        case RefDelta::Type::DecrementManifest: {
                            auto& stmt =
                                ensureStmt(writeStmts.decrementManifest, DECREMENT_MANIFEST_STMT);
                            stmt.reset();
                            stmt.bind(1, op.blockHash);
                            stmt.execute();
                            break;
                        }
                    }
                    if (recordWriterMetrics) {
                        detail::recordRefCounterWriterValue("committed_ops", 1);
                    }
                }
                recordPhase("apply_ops", "batch_apply_ops", applyOpsStart);

                if (auditEnabled) {
                    const auto auditRowsStart = std::chrono::steady_clock::now();
                    auto& insertOpStmt = ensureStmt(writeStmts.insertOp, INSERT_OP_STMT);
                    for (const auto& op : batch.operations) {
                        if (op.type != RefDelta::Type::Increment &&
                            op.type != RefDelta::Type::Decrement) {
                            continue;
                        }
                        insertOpStmt.reset();
                        insertOpStmt.bind(1, transactionId);
                        insertOpStmt.bind(2, op.blockHash);
                        insertOpStmt.bind(3, op.type == RefDelta::Type::Increment
                                                 ? std::string_view{"INCREMENT"}
                                                 : std::string_view{"DECREMENT"});
                        insertOpStmt.bind(4, 1);
                        insertOpStmt.bind(5, static_cast<int64_t>(op.compressedSize));
                        insertOpStmt.execute();
                    }
                    recordPhase("audit_rows", "batch_audit_rows", auditRowsStart);

                    const auto updateStateStart = std::chrono::steady_clock::now();
                    auto& updateTxnStmt = ensureStmt(writeStmts.updateTxn, UPDATE_TRANSACTION_STMT);
                    updateTxnStmt.reset();
                    updateTxnStmt.bind(1, std::string_view{"COMMITTED"});
                    updateTxnStmt.bind(2, transactionId);
                    updateTxnStmt.execute();
                    recordPhase("update_state", "batch_update_state", updateStateStart);
                }

                const auto updateStatsStart = std::chrono::steady_clock::now();
                auto& updateStatsStmt = ensureStmt(writeStmts.updateStats, UPDATE_STATS_STMT);
                updateStatsStmt.reset();
                updateStatsStmt.bind(1, int64_t{1});
                updateStatsStmt.bind(2, std::string_view{"transactions_completed"});
                updateStatsStmt.execute();
                recordPhase("update_stats", "batch_update_stats", updateStatsStart);
            }

            const auto sqliteCommitStart = std::chrono::steady_clock::now();
            db->commit();
            recordPhase("sqlite_commit", "batch_sqlite_commit", sqliteCommitStart);
        } catch (const std::exception&) {
            writeStmts.clear();
            db->rollback();
            throw;
        }
    }
};

namespace {

template <typename RetT, typename ImplPtr, typename Fn>
Result<RetT> withDbLocked(ImplPtr& pImpl, bool requireStmtCache, std::string_view context,
                          Fn&& fn) {
    if (!pImpl) {
        return Result<RetT>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);
        if (!pImpl->db || (requireStmtCache && !pImpl->stmtCache)) {
            return Result<RetT>(ErrorCode::DatabaseError);
        }
        return fn();
    } catch (const std::exception& e) {
        spdlog::error("ReferenceCounter {}: {}", context, e.what());
        return Result<RetT>(ErrorCode::DatabaseError);
    }
}

} // namespace

ReferenceCounter::ReferenceCounter(Config config)
    : pImpl(std::make_unique<Impl>(std::move(config))) {
    if (!initializeDatabase()) {
        throw std::runtime_error("Failed to initialize reference counter database");
    }
}

ReferenceCounter::~ReferenceCounter() {
    if (!pImpl) {
        return;
    }
    std::unique_lock lock(pImpl->dbMutex);
    pImpl->closeDatabaseLocked();
}

ReferenceCounter::ReferenceCounter(ReferenceCounter&&) noexcept = default;
ReferenceCounter& ReferenceCounter::operator=(ReferenceCounter&&) noexcept = default;

Result<void> ReferenceCounter::initializeDatabase() {
    pImpl->statsCache.reset();
    constexpr int kMaxInitLockRetries = 6;
    constexpr int kBaseRetryDelayMs = 250;
    for (int attempt = 0;; ++attempt) {
        try {
            yams::common::ensureDirectories(pImpl->config.databasePath.parent_path());
            pImpl->db = std::make_unique<Database>(pImpl->config.databasePath);
            configureReferenceDatabase(*pImpl->db, pImpl->config);
            applyReferenceSchema(*pImpl->db);

            if (auto migration = executeSchemaMigrations(); !migration) {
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
            const std::string what = e.what();
            if (isTransientInitLock(what) && attempt < kMaxInitLockRetries) {
                const int delayMs = kBaseRetryDelayMs * (1 << std::min(attempt, 4));
                spdlog::warn("Reference counter init hit a transient lock (attempt {}/{}); "
                             "retrying in {}ms",
                             attempt + 1, kMaxInitLockRetries, delayMs);
                pImpl->closeDatabaseLocked();
                std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
                continue;
            }
            spdlog::error("Failed to initialize reference counter database: {}", what);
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
            const std::string what = e.what();
            if (what.find("duplicate column") == std::string::npos) {
                throw;
            }
        }
        pImpl->db->execute(kReferenceSchemaTriggersAndBackfillSql);
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to execute reference counter schema migrations: {}", e.what());
        return Error{ErrorCode::DatabaseError, e.what()};
    }
}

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
    return withDbLocked<void>(pImpl, true, "increment", [&]() -> Result<void> {
        auto stmt = pImpl->stmtCache->get(Impl::INCREMENT_STMT, "");
        stmt.bind(1, blockHash);
        stmt.bind(2, static_cast<int64_t>(compressedSize));
        stmt.bind(3, static_cast<int64_t>(uncompressedSize));
        stmt.execute();
        return {};
    });
}

Result<void> ReferenceCounter::decrement(std::string_view blockHash) {
    return withDbLocked<void>(pImpl, true, "decrement", [&]() -> Result<void> {
        auto stmt = pImpl->stmtCache->get(Impl::DECREMENT_STMT, "");
        stmt.bind(1, blockHash);
        stmt.execute();
        if (pImpl->db->changes() == 0) {
            spdlog::warn("Attempted to decrement non-existent or zero reference count for {}",
                         blockHash);
        }
        return {};
    });
}

Result<uint64_t> ReferenceCounter::getRefCount(std::string_view blockHash) const {
    return withDbLocked<uint64_t>(pImpl, true, "getRefCount", [&]() -> Result<uint64_t> {
        auto stmt = pImpl->stmtCache->get(Impl::GET_REF_COUNT_STMT, "");
        stmt.bind(1, blockHash);
        return stmt.step() ? static_cast<uint64_t>(stmt.getInt64(0)) : uint64_t{0};
    });
}

Result<bool> ReferenceCounter::hasReferences(std::string_view blockHash) const {
    auto result = getRefCount(blockHash);
    if (!result) {
        return Result<bool>(result.error());
    }
    return result.value() > 0;
}

Result<std::optional<uint64_t>>
ReferenceCounter::getManifestRefCount(std::string_view manifestHash) const {
    return withDbLocked<std::optional<uint64_t>>(
        pImpl, true, "getManifestRefCount", [&]() -> Result<std::optional<uint64_t>> {
            auto stmt = pImpl->stmtCache->get(Impl::GET_MANIFEST_REF_COUNT_STMT, "");
            stmt.bind(1, manifestHash);
            if (stmt.step()) {
                return std::optional<uint64_t>{static_cast<uint64_t>(stmt.getInt64(0))};
            }
            return std::optional<uint64_t>{std::nullopt};
        });
}

Result<void> ReferenceCounter::deleteManifestRef(std::string_view manifestHash) {
    return withDbLocked<void>(pImpl, true, "deleteManifestRef", [&]() -> Result<void> {
        auto stmt = pImpl->stmtCache->get(Impl::PRUNE_MANIFEST_STMT, "");
        stmt.bind(1, manifestHash);
        stmt.execute();
        return {};
    });
}

Result<bool>
ReferenceCounter::collectIfUnreferenced(std::string_view blockHash,
                                        const std::function<Result<void>()>& removeBlock) {
    return withDbLocked<bool>(pImpl, true, "collectIfUnreferenced", [&]() -> Result<bool> {
        // The decrement to zero is already durable. Pruning the row is cleanup: if a crash loses
        // it, GC collects the row again, so this WAL commit does not need its own sync.
        const RelaxedWalSync relaxedSync(*pImpl->db);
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

            auto pruneAndCommit = [&]() {
                auto pruneStmt = pImpl->stmtCache->get(Impl::PRUNE_REF_STMT, "");
                pruneStmt.bind(1, blockHash);
                pruneStmt.execute();
                pImpl->db->commit();
                txOpen = false;
                pImpl->statsCache.reset();
            };

            auto removeRes = removeBlock();
            if (!removeRes) {
                if (removeRes.error().code == ErrorCode::ChunkNotFound) {
                    pruneAndCommit();
                } else {
                    rollbackIfOpen();
                }
                return Result<bool>(removeRes.error());
            }

            pruneAndCommit();
            return true;
        } catch (...) {
            rollbackIfOpen();
            throw;
        }
    });
}

Result<RefCountStats> ReferenceCounter::getStats() const {
    return withDbLocked<RefCountStats>(pImpl, false, "getStats", [&]() -> Result<RefCountStats> {
        const auto before = pImpl->readStatsGeneration();
        if (before && pImpl->statsCache && pImpl->statsCache->generation == *before) {
            const auto after = pImpl->readStatsGeneration();
            if (after && *before == *after) {
                return pImpl->statsCache->value;
            }
        }
        pImpl->statsCache.reset();
        RefCountStats stats{};
        bool reconciled = false;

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
        }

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
                stats.totalBlocks = static_cast<uint64_t>(recalcStmt.getInt64(0));
                stats.totalReferences = static_cast<uint64_t>(recalcStmt.getInt64(1));
                stats.totalBytes = static_cast<uint64_t>(recalcStmt.getInt64(2));
                stats.totalUncompressedBytes = static_cast<uint64_t>(recalcStmt.getInt64(3));
                stats.unreferencedBlocks = static_cast<uint64_t>(recalcStmt.getInt64(4));
                stats.unreferencedBytes = static_cast<uint64_t>(recalcStmt.getInt64(5));
            }
        }

        if (reconciled && before) {
            const auto after = pImpl->readStatsGeneration();
            if (after && *before == *after) {
                pImpl->statsCache = Impl::CachedStats{*before, stats};
            }
        }
        return stats;
    });
}

Result<std::vector<std::string>>
ReferenceCounter::getUnreferencedBlocks(size_t limit, std::chrono::seconds minAge) const {
    return withDbLocked<std::vector<std::string>>(
        pImpl, true, "getUnreferencedBlocks", [&]() -> Result<std::vector<std::string>> {
            std::vector<std::string> blocks;
            blocks.reserve(std::min<size_t>(limit, 4096));
            auto stmt = pImpl->stmtCache->get(Impl::GET_UNREFERENCED_STMT, "");
            stmt.bind(1, static_cast<int64_t>(minAge.count()));
            stmt.bind(2, static_cast<int64_t>(limit));
            while (stmt.step()) {
                blocks.emplace_back(stmt.getString(0));
            }
            return blocks;
        });
}

std::unique_ptr<IReferenceCounter::ITransaction> ReferenceCounter::beginTransaction() {
    return std::unique_ptr<ITransaction>(new Transaction(this, -1));
}

// -------------------- Transaction --------------------

ReferenceCounter::Transaction::Transaction(ReferenceCounter* counter, int64_t id)
    : counter_(counter), transactionId_(id),
      dbGeneration_(counter->pImpl->dbGeneration_.load(std::memory_order_acquire)), active_(true),
      committed_(false) {
    try {
        if (counter_->pImpl->config.enableAuditLog) {
            std::unique_lock lock(counter_->pImpl->dbMutex);
            dbGeneration_ = counter_->pImpl->dbGeneration_.load(std::memory_order_acquire);
            auto stmt = counter_->pImpl->stmtCache->get(Impl::INSERT_TRANSACTION_STMT, "");
            stmt.execute();
            transactionId_ = counter_->pImpl->db->lastInsertRowId();
        } else {
            transactionId_ =
                counter_->pImpl->nextLocalTxnId_.fetch_add(1, std::memory_order_relaxed);
        }
        YAMS_DCHECK(transactionId_ > 0, "Transaction ID must be positive");
    } catch (const std::exception& e) {
        active_ = false;
        throw std::runtime_error(fmt::format("Failed to start transaction: {}", e.what()));
    }
}

ReferenceCounter::Transaction::~Transaction() {
    try {
        Transaction::rollback();
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

ReferenceCounter::Transaction::Transaction(Transaction&& other) noexcept
    : counter_(nullptr), transactionId_(0), dbGeneration_(0), active_(false), committed_(false) {
    std::lock_guard<std::mutex> lock(other.stateMutex_);
    counter_ = std::exchange(other.counter_, nullptr);
    transactionId_ = other.transactionId_;
    dbGeneration_ = other.dbGeneration_;
    active_ = std::exchange(other.active_, false);
    committed_ = other.committed_;
    operations_ = std::move(other.operations_);
    prunedHashes_ = std::move(other.prunedHashes_);
}

ReferenceCounter::Transaction&
ReferenceCounter::Transaction::operator=(Transaction&& other) noexcept {
    if (this != &other) {
        try {
            rollback();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        std::scoped_lock lock(stateMutex_, other.stateMutex_);
        counter_ = std::exchange(other.counter_, nullptr);
        transactionId_ = other.transactionId_;
        dbGeneration_ = other.dbGeneration_;
        active_ = std::exchange(other.active_, false);
        committed_ = other.committed_;
        operations_ = std::move(other.operations_);
        prunedHashes_ = std::move(other.prunedHashes_);
    }
    return *this;
}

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
}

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

Result<void> ReferenceCounter::Transaction::commit() {
    std::lock_guard<std::mutex> stateLock(stateMutex_);
    if (!active_ || !counter_ || !counter_->pImpl) {
        active_ = false;
        return Result<void>(ErrorCode::TransactionFailed);
    }

    try {
        const auto dbMutexWaitStart = std::chrono::steady_clock::now();
        std::unique_lock lock(counter_->pImpl->dbMutex);
        recordRefCounterCommitPhase("db_mutex_wait", dbMutexWaitStart);

        if (!counter_->pImpl->db || !counter_->pImpl->stmtCache ||
            counter_->pImpl->dbGeneration_.load(std::memory_order_acquire) != dbGeneration_) {
            active_ = false;
            return Result<void>(ErrorCode::TransactionFailed);
        }

        RefTransactionBatch batch;
        batch.operations.reserve(operations_.size() + prunedHashes_.size());
        for (const auto& op : operations_) {
            RefDelta::Type type = RefDelta::Type::Increment;
            switch (op.type) {
                case Operation::Type::Increment:
                    type = RefDelta::Type::Increment;
                    break;
                case Operation::Type::Decrement:
                    type = RefDelta::Type::Decrement;
                    break;
                case Operation::Type::IncrementManifest:
                    type = RefDelta::Type::IncrementManifest;
                    break;
                case Operation::Type::DecrementManifest:
                    type = RefDelta::Type::DecrementManifest;
                    break;
            }
            batch.operations.push_back({.type = type,
                                        .blockHash = op.blockHash,
                                        .compressedSize = op.compressedSize,
                                        .uncompressedSize = op.uncompressedSize});
        }
        for (const auto& hash : prunedHashes_) {
            batch.operations.push_back({.type = RefDelta::Type::Prune, .blockHash = hash});
        }

        const std::array<RefTransactionBatch, 1> oneBatch{std::move(batch)};
        counter_->pImpl->applyBatchesLocked(oneBatch, /*recordWriterMetrics=*/false,
                                            transactionId_);
        active_ = false;
        committed_ = true;
        YAMS_POSTCONDITION(!active_ && committed_,
                           "Transaction must be committed and inactive after commit");
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to commit transaction {}: {}", transactionId_, e.what());
        active_ = false;
        return Result<void>(ErrorCode::TransactionFailed);
    }
}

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
            auto stmt = counter_->pImpl->stmtCache->get(Impl::UPDATE_TRANSACTION_STMT, "");
            stmt.bind(1, std::string_view{"ROLLED_BACK"});
            stmt.bind(2, transactionId_);
            stmt.execute();
        }
        (void)counter_->updateStatisticsLocked("transactions_rolled_back", 1);
        operations_.clear();
        prunedHashes_.clear();
        active_ = false;
    } catch (const std::exception& e) {
        spdlog::error("Error during rollback of transaction {}: {}", transactionId_, e.what());
        active_ = false;
    }
    YAMS_POSTCONDITION(!active_, "Transaction must be inactive after rollback");
}

bool ReferenceCounter::Transaction::isActive() const {
    std::lock_guard<std::mutex> lock(stateMutex_);
    return active_;
}

Result<void> ReferenceCounter::updateStatisticsLocked(const std::string& statName, int64_t delta) {
    if (!pImpl || !pImpl->stmtCache) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        auto stmt = pImpl->stmtCache->get(Impl::UPDATE_STATS_STMT, "");
        stmt.bind(1, delta);
        stmt.bind(2, statName);
        stmt.execute();
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to update statistic {}: {}", statName, e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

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

        pImpl->applyBatchesLocked(batches, /*recordWriterMetrics=*/true);
        return {};
    } catch (const std::exception& e) {
        spdlog::error("Failed to commit {} reference transaction batches: {}", batches.size(),
                      e.what());
        return Result<void>(ErrorCode::TransactionFailed);
    }
}

Result<void> ReferenceCounter::vacuum() {
    return withDbLocked<void>(pImpl, false, "vacuum", [&]() -> Result<void> {
        pImpl->db->vacuum();
        return {};
    });
}

Result<void> ReferenceCounter::checkpoint() {
    return withDbLocked<void>(pImpl, false, "checkpoint", [&]() -> Result<void> {
        pImpl->db->checkpoint();
        return {};
    });
}

bool ReferenceCounter::releaseIdleMemory() {
    if (!pImpl) {
        return false;
    }
    std::unique_lock lock(pImpl->dbMutex, std::try_to_lock);
    return lock.owns_lock() && pImpl->db && pImpl->db->releaseMemory();
}

Result<void> ReferenceCounter::analyze() {
    return withDbLocked<void>(pImpl, false, "analyze", [&]() -> Result<void> {
        pImpl->db->analyze();
        return {};
    });
}

Result<uint64_t> ReferenceCounter::pruneAuditHistory() {
    return withDbLocked<uint64_t>(pImpl, false, "pruneAuditHistory", [&]() -> Result<uint64_t> {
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
        const bool preHasAudit = hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1");
        const bool preHasTxns = hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
        const bool preHasOps = hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
        const bool preHasPending =
            preHasTxns &&
            hasAnyRow("SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");
        if (!preHasAudit && (preHasPending || (!preHasTxns && !preHasOps))) {
            return uint64_t{0};
        }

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
                totalPruned += queryCount("SELECT COUNT(*) FROM ref_audit_log");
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
    });
}

Result<void> ReferenceCounter::backup(const std::filesystem::path& destPath) {
    return withDbLocked<void>(pImpl, false, "backup", [&]() -> Result<void> {
        pImpl->db->backup(destPath);
        return {};
    });
}

Result<void> ReferenceCounter::restore(const std::filesystem::path& srcPath) {
    if (!pImpl) {
        return Result<void>(ErrorCode::NotInitialized);
    }
    try {
        std::unique_lock lock(pImpl->dbMutex);

        std::error_code srcEc;
        if (!std::filesystem::exists(srcPath, srcEc) || srcEc ||
            !std::filesystem::is_regular_file(srcPath, srcEc) || srcEc) {
            return Error{ErrorCode::DatabaseError,
                         "Restore source does not exist or is not a regular file: " +
                             srcPath.string()};
        }

        auto stagedPath = pImpl->config.databasePath;
        stagedPath += ".restore.tmp." + yams::common::detail::randomTempSuffixHex();
        auto cleanupStaged = [&]() noexcept {
            std::error_code rmEc;
            std::filesystem::remove(stagedPath, rmEc);
        };

        std::error_code copyEc;
        std::filesystem::copy_file(srcPath, stagedPath,
                                   std::filesystem::copy_options::overwrite_existing, copyEc);
        if (copyEc) {
            cleanupStaged();
            return Error{ErrorCode::IOError, "Failed to stage restore backup: " + copyEc.message()};
        }
        if (!yams::common::fsyncFile(stagedPath)) {
            cleanupStaged();
            return Error{ErrorCode::IOError, "Failed to fsync staged restore backup"};
        }

        try {
            Database probeDb(stagedPath);
            if (!probeDb.checkIntegrity()) {
                cleanupStaged();
                return Error{ErrorCode::InvalidData,
                             "Staged restore backup failed SQLite integrity check"};
            }
        } catch (const std::exception& e) {
            cleanupStaged();
            return Error{ErrorCode::InvalidData,
                         std::string("Staged restore backup is not a valid SQLite database: ") +
                             e.what()};
        }

        pImpl->dbGeneration_.fetch_add(1, std::memory_order_release);
        pImpl->statsCache.reset();
        pImpl->closeDatabaseLocked();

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
                cleanupStaged();
                return Error{ErrorCode::IOError, "Failed to remove stale database sidecar " +
                                                     sidecar.string() + ": " + scRmEc.message()};
            }
        }

        if (auto swapRes = yams::common::atomicReplaceFile(stagedPath, pImpl->config.databasePath);
            !swapRes) {
            cleanupStaged();
            return Error{ErrorCode::IOError, "Failed to replace database with staged backup: " +
                                                 swapRes.error().message};
        }

        if (!yams::common::fsyncDirectory(pImpl->config.databasePath.parent_path())) {
            spdlog::warn("Directory fsync failed after reference database restore at {}",
                         pImpl->config.databasePath.parent_path().string());
        }

        return initializeDatabase();
    } catch (const std::exception& e) {
        spdlog::error("Failed to restore database: {}", e.what());
        return Result<void>(ErrorCode::DatabaseError);
    }
}

Result<bool> ReferenceCounter::verifyIntegrity() const {
    return withDbLocked<bool>(pImpl, false, "verifyIntegrity",
                              [&]() -> Result<bool> { return pImpl->db->checkIntegrity(); });
}

#ifdef YAMS_TESTING
Result<int> ReferenceCounter::testing_querySynchronousMode() const {
    return withDbLocked<int>(pImpl, false, "testing_querySynchronousMode", [&]() -> Result<int> {
        auto stmt = pImpl->db->prepare("PRAGMA synchronous");
        if (!stmt.step()) {
            return Result<int>(ErrorCode::DatabaseError);
        }
        return static_cast<int>(stmt.getInt64(0));
    });
}
#endif

std::unique_ptr<IReferenceCounter> createReferenceCounter(ReferenceCounter::Config config) {
    try {
        return std::make_unique<ReferenceCounter>(std::move(config));
    } catch (const std::exception& e) {
        spdlog::error("createReferenceCounter failed: {}", e.what());
        return nullptr;
    }
}

} // namespace yams::storage
