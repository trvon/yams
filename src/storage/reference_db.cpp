#include <sqlite3.h>
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/reference_db.h>
#include <yams/storage/sqlite_retry.h>

#include <algorithm>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace yams::storage {

namespace {

using sqlite_retry::beginTransactionSql;
using sqlite_retry::configureProcessDefaults;
using sqlite_retry::countLiveStatements;
using sqlite_retry::retrySqliteExec;
using sqlite_retry::retrySqliteStep;
using sqlite_retry::traceDbLifetime;
using sqlite_retry::vectorWritePolicy;

void trace_reference_db_lifetime(const char* event, const void* self, std::string_view path,
                                 sqlite3* db, int rc = SQLITE_OK, int liveStatements = -1) {
    traceDbLifetime(yams::config::db_lifetime_trace_enabled(), "ReferenceDB", event, self, path, db,
                    rc, liveStatements);
}

} // namespace

Statement::Statement(sqlite3* db, const std::string& sql) : db_(db) {
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, nullptr) != SQLITE_OK) {
        throw std::runtime_error(
            fmt::format("Failed to prepare statement: {}", sqlite3_errmsg(db)));
    }
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
    }
}

Statement::Statement(Statement&& other) noexcept
    : stmt_(std::exchange(other.stmt_, nullptr)), db_(other.db_) {}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_) {
            sqlite3_finalize(stmt_);
        }
        stmt_ = std::exchange(other.stmt_, nullptr);
        db_ = other.db_;
    }
    return *this;
}

void Statement::bind(int index, int value) {
    if (sqlite3_bind_int(stmt_, index, value) != SQLITE_OK) {
        throw std::runtime_error("Failed to bind int parameter");
    }
}

void Statement::bind(int index, int64_t value) {
    if (sqlite3_bind_int64(stmt_, index, value) != SQLITE_OK) {
        throw std::runtime_error("Failed to bind int64 parameter");
    }
}

void Statement::bind(int index, const std::string& value) {
    if (sqlite3_bind_text(stmt_, index, value.c_str(), -1, SQLITE_TRANSIENT) != SQLITE_OK) {
        throw std::runtime_error("Failed to bind text parameter");
    }
}

void Statement::bind(int index, std::string_view value) {
    // Explicit byte length passed; null termination is not required.
    // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
    if (sqlite3_bind_text(stmt_, index, value.data(), static_cast<int>(value.size()),
                          SQLITE_TRANSIENT) != SQLITE_OK) {
        throw std::runtime_error("Failed to bind text parameter");
    }
}

bool Statement::step() {
    const auto outcome = retrySqliteStep(stmt_, vectorWritePolicy());
    if (outcome.rc == SQLITE_ROW) {
        return true;
    }
    if (outcome.rc == SQLITE_DONE) {
        return false;
    }
    if (outcome.exhausted) {
        metadata::reportDbLockError();
        throw std::runtime_error("Statement execution failed: max retries exceeded");
    }
    throw std::runtime_error(fmt::format("Statement execution failed: {}", sqlite3_errmsg(db_)));
}

void Statement::execute() {
    if (!step()) {
        return;
    }
    throw std::runtime_error("Execute called on query that returns data");
}

void Statement::reset() {
    sqlite3_reset(stmt_);
    sqlite3_clear_bindings(stmt_);
}

int Statement::getInt(int col) const {
    return sqlite3_column_int(stmt_, col);
}

int64_t Statement::getInt64(int col) const {
    return sqlite3_column_int64(stmt_, col);
}

std::string Statement::getString(int col) const {
    const char* text = reinterpret_cast<const char*>(sqlite3_column_text(stmt_, col));
    return text ? std::string(text) : std::string();
}

bool Statement::isNull(int col) const {
    return sqlite3_column_type(stmt_, col) == SQLITE_NULL;
}

int Statement::columnCount() const {
    return sqlite3_column_count(stmt_);
}

Database::Database(const std::filesystem::path& path) : path_(path.string()) {
    (void)configureProcessDefaults();
    constexpr int kFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;

    sqlite3* openedDb = nullptr;
    if (sqlite3_open_v2(path.string().c_str(), &openedDb, kFlags, nullptr) != SQLITE_OK) {
        std::string errMsg = openedDb ? sqlite3_errmsg(openedDb) : "Failed to open database";
        if (openedDb) {
            sqlite3_close(openedDb);
        }
        throw std::runtime_error(fmt::format("Failed to open database: {}", errMsg));
    }
    db_ = openedDb;

    try {
        execute("PRAGMA foreign_keys = ON");
        execute("PRAGMA auto_vacuum = INCREMENTAL");
        sqlite3_busy_timeout(db_, 15000);

        const bool useMemoryJournal = yams::config::read_env_bool("YAMS_TESTING").valueOr(false);
        if (useMemoryJournal) {
            execute("PRAGMA journal_mode = MEMORY");
            spdlog::debug("Reference DB: using MEMORY journal mode (YAMS_TESTING=1)");
        } else {
            execute("PRAGMA journal_mode = WAL");
        }
    } catch (...) {
        sqlite3* db = std::exchange(db_, nullptr);
        sqlite3_close_v2(db);
        throw;
    }

    trace_reference_db_lifetime("open", this, path_, db_, SQLITE_OK, countLiveStatements(db_));
}

Database::~Database() {
    trace_reference_db_lifetime("close.begin", this, path_, db_, SQLITE_OK,
                                countLiveStatements(db_));
    if (db_) {
        sqlite3* db = std::exchange(db_, nullptr);
        const int liveStatementsBeforeClose = countLiveStatements(db);
        const int rc = sqlite3_close_v2(db);
        if (rc != SQLITE_OK) {
            spdlog::warn("ReferenceDB close_v2 deferred/failed for '{}': {}", path_,
                         sqlite3_errstr(rc));
        }
        trace_reference_db_lifetime("close.sqlite", this, path_, db, rc, liveStatementsBeforeClose);
    }
    trace_reference_db_lifetime("close.end", this, path_, db_);
}

void Database::execute(const std::string& sql) {
    const auto outcome = retrySqliteExec(db_, sql.c_str(), vectorWritePolicy());
    if (outcome.rc == SQLITE_OK) {
        return;
    }
    if (outcome.exhausted) {
        metadata::reportDbLockError();
        throw std::runtime_error("SQL execution failed: max retries exceeded");
    }
    throw std::runtime_error(fmt::format("SQL execution failed: {}", outcome.error));
}

void Database::executeFile(const std::filesystem::path& path) {
    std::ifstream file(path);
    if (!file) {
        throw std::runtime_error("Failed to open SQL file: " + path.string());
    }
    std::stringstream buffer;
    buffer << file.rdbuf();
    execute(buffer.str());
}

Statement Database::prepare(const std::string& sql) {
    if (!db_) {
        throw std::runtime_error("Database not initialized");
    }
    return Statement(db_, sql);
}

void Database::beginTransaction() {
    execute(beginTransactionSql());
}

void Database::commit() {
    execute("COMMIT");
}

void Database::rollback() {
    execute("ROLLBACK");
}

int64_t Database::lastInsertRowId() const {
    return sqlite3_last_insert_rowid(db_);
}

int Database::changes() const {
    return sqlite3_changes(db_);
}

void Database::checkpoint() {
    int log = 0;
    int ckpt = 0;
    sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &log, &ckpt);
}

bool Database::releaseMemory() {
    return db_ != nullptr && sqlite3_db_release_memory(db_) == SQLITE_OK;
}

void Database::vacuum() {
    execute("VACUUM");
}

void Database::analyze() {
    execute("ANALYZE");
}

void Database::backup(const std::filesystem::path& destPath) {
    const auto dest = destPath.string();
    sqlite3* destDb = nullptr;
    int rc = sqlite3_open(dest.c_str(), &destDb);
    if (rc != SQLITE_OK) {
        std::string errMsg = destDb ? sqlite3_errmsg(destDb) : "Failed to open backup destination";
        if (destDb) {
            sqlite3_close(destDb);
        }
        throw std::runtime_error(
            fmt::format("Failed to open backup destination '{}': {}", dest, errMsg));
    }

    sqlite3_backup* backup = sqlite3_backup_init(destDb, "main", db_, "main");
    if (!backup) {
        std::string errMsg = sqlite3_errmsg(destDb);
        sqlite3_close(destDb);
        throw std::runtime_error(
            fmt::format("Failed to initialize backup to '{}': {}", dest, errMsg));
    }

    constexpr int kMaxBackupRetries = 50;
    int retries = 0;
    do {
        rc = sqlite3_backup_step(backup, -1);
        if (sqlite_retry::isBusyOrLocked(rc)) {
            sqlite3_sleep(10);
            ++retries;
        }
    } while (sqlite_retry::isBusyOrLocked(rc) && retries < kMaxBackupRetries);

    const int finishRc = sqlite3_backup_finish(backup);
    const std::string errMsg = destDb ? sqlite3_errmsg(destDb) : "unknown error";
    sqlite3_close(destDb);

    if (rc != SQLITE_DONE || finishRc != SQLITE_OK) {
        throw std::runtime_error(fmt::format("Backup to '{}' failed (step={}, finish={}): {}", dest,
                                             rc, finishRc, errMsg));
    }
}

bool Database::checkIntegrity() {
    auto stmt = prepare("PRAGMA integrity_check");
    bool ok = true;
    while (stmt.step()) {
        std::string result = stmt.getString(0);
        if (result != "ok") {
            spdlog::error("Integrity check failed: {}", result);
            ok = false;
        }
    }
    return ok;
}

std::string Database::getVersion() const {
    return sqlite3_libversion();
}

StatementCache::StatementCache(Database& db) : db_(db) {}

Statement StatementCache::get(const std::string& key, const std::string& sql) {
    std::lock_guard lock(mutex_);
    auto it = sqlCache_.find(key);
    if (it != sqlCache_.end()) {
        return db_.prepare(it->second);
    }
    sqlCache_[key] = sql;
    return db_.prepare(sql);
}

void StatementCache::clear() {
    std::lock_guard lock(mutex_);
    sqlCache_.clear();
}

} // namespace yams::storage
