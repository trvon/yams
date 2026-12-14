#include <sqlite3.h>
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/reference_db.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace yams::storage {

namespace {

void trace_reference_db_lifetime(const char* event, const void* self, std::string_view path,
                                 sqlite3* db, int rc = SQLITE_OK, int liveStatements = -1) {
    if (!yams::config::db_lifetime_trace_enabled()) {
        return;
    }
    std::fprintf(stderr, "[ReferenceDB:%s] this=%p sqlite=%p rc=%d stmts=%d path=%.*s\n", event,
                 self, static_cast<void*>(db), rc, liveStatements, static_cast<int>(path.size()),
                 path.data());
    std::fflush(stderr);
}

int count_live_statements(sqlite3* db) {
    if (!db) {
        return 0;
    }
    int count = 0;
    sqlite3_stmt* stmt = sqlite3_next_stmt(db, nullptr);
    while (stmt) {
        ++count;
        stmt = sqlite3_next_stmt(db, stmt);
    }
    return count;
}

// Retry parameters vary by backend:
// - libsql MVCC: fewer retries needed since concurrent writers don't block
// - SQLite: more retries with longer backoff for single-writer model
#if YAMS_LIBSQL_BACKEND
constexpr int kMaxRetries = 3;
constexpr int kInitialBackoffMs = 5;
#else
constexpr int kMaxRetries = 5;
constexpr int kInitialBackoffMs = 10;
#endif

} // namespace

Statement::Statement(sqlite3* db, const std::string& sql) : db_(db) {
    int rc = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, nullptr);
    if (rc != SQLITE_OK) {
        throw std::runtime_error(
            fmt::format("Failed to prepare statement: {}", sqlite3_errmsg(db)));
    }
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
    }
}

Statement::Statement(Statement&& other) noexcept : stmt_(other.stmt_), db_(other.db_) {
    other.stmt_ = nullptr;
}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_) {
            sqlite3_finalize(stmt_);
        }
        stmt_ = other.stmt_;
        db_ = other.db_;
        other.stmt_ = nullptr;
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
    if (sqlite3_bind_text(stmt_, index, value.data(), static_cast<int>(value.size()),
                          SQLITE_TRANSIENT) != SQLITE_OK) {
        throw std::runtime_error("Failed to bind text parameter");
    }
}

// Execute and fetch results with retry for transient lock errors
bool Statement::step() {
    auto backoff = std::chrono::milliseconds(kInitialBackoffMs);

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        int rc = sqlite3_step(stmt_);
        if (rc == SQLITE_ROW) {
            return true;
        } else if (rc == SQLITE_DONE) {
            return false;
        }

        // Check for transient lock errors
        if ((rc == SQLITE_BUSY || rc == SQLITE_LOCKED) && attempt + 1 < kMaxRetries) {
            sqlite3_reset(stmt_);
            std::this_thread::sleep_for(backoff);
            backoff *= 2;
            continue;
        }

        throw std::runtime_error(
            fmt::format("Statement execution failed: {}", sqlite3_errmsg(db_)));
    }

    metadata::reportDbLockError(); // Signal contention for adaptive scaling
    throw std::runtime_error("Statement execution failed: max retries exceeded");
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
    // Use FULLMUTEX for proper thread safety - SQLite will handle internal locking
    int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;

    sqlite3* openedDb = nullptr;
    int rc = sqlite3_open_v2(path.string().c_str(), &openedDb, flags, nullptr);
    if (rc != SQLITE_OK) {
        std::string errMsg = openedDb ? sqlite3_errmsg(openedDb) : "Failed to open database";
        if (openedDb) {
            sqlite3_close(openedDb);
        }
        throw std::runtime_error(fmt::format("Failed to open database: {}", errMsg));
    }
    db_ = openedDb;

    try {
        // Enable foreign keys
        execute("PRAGMA foreign_keys = ON");

        // Enable incremental auto-vacuum on newly created databases before journal_mode
        // writes page 1 (no-op on existing databases until a subsequent VACUUM).
        execute("PRAGMA auto_vacuum = INCREMENTAL");

        // Set busy timeout for concurrent transactions (15 seconds)
        sqlite3_busy_timeout(db_, 15000);

        // WAL mode for better concurrency (unless testing)
        if (auto test_env = yams::config::getenv_optional("YAMS_TESTING")) {
            std::string v = std::move(*test_env);
            std::transform(v.begin(), v.end(), v.begin(),
                           [](unsigned char c) { return (char)std::tolower(c); });
            if (v == "1" || v == "true" || v == "yes" || v == "on") {
                execute("PRAGMA journal_mode = MEMORY");
                spdlog::debug("Reference DB: using MEMORY journal mode (YAMS_TESTING=1)");
            } else {
                execute("PRAGMA journal_mode = WAL");
            }
        } else {
            execute("PRAGMA journal_mode = WAL");
        }
    } catch (...) {
        sqlite3* db = db_;
        db_ = nullptr;
        sqlite3_close_v2(db);
        throw;
    }

    trace_reference_db_lifetime("open", this, path_, db_, SQLITE_OK, count_live_statements(db_));
}

Database::~Database() {
    trace_reference_db_lifetime("close.begin", this, path_, db_, SQLITE_OK,
                                count_live_statements(db_));
    if (db_) {
        // Finalize all cached statements before closing
        sqlite3* db = db_;
        const int liveStatementsBeforeClose = count_live_statements(db);
        int rc = sqlite3_close_v2(db); // v2 allows cleanup of lingering statements
        if (rc != SQLITE_OK) {
            spdlog::warn("ReferenceDB close_v2 deferred/failed for '{}': {}", path_,
                         sqlite3_errstr(rc));
        }
        trace_reference_db_lifetime("close.sqlite", this, path_, db, rc, liveStatementsBeforeClose);
        db_ = nullptr;
    }
    trace_reference_db_lifetime("close.end", this, path_, db_);
}

// Execute SQL without results, with retry for transient lock errors
void Database::execute(const std::string& sql) {
    auto backoff = std::chrono::milliseconds(kInitialBackoffMs);

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        char* errMsg = nullptr;
        int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &errMsg);

        if (rc == SQLITE_OK) {
            return;
        }

        std::string error = errMsg ? errMsg : "Unknown error";
        sqlite3_free(errMsg);

        // Check for transient lock errors
        if ((rc == SQLITE_BUSY || rc == SQLITE_LOCKED) && attempt + 1 < kMaxRetries) {
            spdlog::debug("[ReferenceDB] transient lock, retry {}/{}", attempt + 1, kMaxRetries);
            std::this_thread::sleep_for(backoff);
            backoff *= 2;
            continue;
        }

        throw std::runtime_error(fmt::format("SQL execution failed: {}", error));
    }

    metadata::reportDbLockError(); // Signal contention for adaptive scaling
    throw std::runtime_error("SQL execution failed: max retries exceeded");
}

// Execute SQL from file
void Database::executeFile(const std::filesystem::path& path) {
    std::ifstream file(path);
    if (!file) {
        throw std::runtime_error("Failed to open SQL file: " + path.string());
    }

    std::stringstream buffer;
    buffer << file.rdbuf();
    execute(buffer.str());
}

// Prepare statement - now returns by value (move semantics handle efficiency)
Statement Database::prepare(const std::string& sql) {
    if (!db_) {
        throw std::runtime_error("Database not initialized");
    }
    return Statement(db_, sql);
}

// Transaction control with backend-appropriate semantics
void Database::beginTransaction() {
#if YAMS_LIBSQL_BACKEND
    // libsql MVCC: use regular BEGIN (deferred) for better concurrency
    execute("BEGIN TRANSACTION");
#else
    // SQLite: use BEGIN IMMEDIATE to acquire write lock immediately
    execute("BEGIN IMMEDIATE TRANSACTION");
#endif
}

void Database::commit() {
    execute("COMMIT");
}

void Database::rollback() {
    execute("ROLLBACK");
}

// Get last insert rowid
int64_t Database::lastInsertRowId() const {
    return sqlite3_last_insert_rowid(db_);
}

// Get changes from last statement
int Database::changes() const {
    return sqlite3_changes(db_);
}

// WAL checkpoint
void Database::checkpoint() {
    int log = 0;
    int ckpt = 0;
    sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &log, &ckpt);
}

// Release idle SQLite page cache memory
bool Database::releaseMemory() {
    return db_ != nullptr && sqlite3_db_release_memory(db_) == SQLITE_OK;
}

// Vacuum database
void Database::vacuum() {
    execute("VACUUM");
}

// Analyze database
void Database::analyze() {
    execute("ANALYZE");
}

// Backup database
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

    // Copy entire database, retrying transient lock contention.
    constexpr int kMaxBackupRetries = 50;
    int retries = 0;
    do {
        rc = sqlite3_backup_step(backup, -1);
        if (rc == SQLITE_BUSY || rc == SQLITE_LOCKED) {
            sqlite3_sleep(10);
            ++retries;
        }
    } while ((rc == SQLITE_BUSY || rc == SQLITE_LOCKED) && retries < kMaxBackupRetries);

    const int finishRc = sqlite3_backup_finish(backup);
    const std::string errMsg = destDb ? sqlite3_errmsg(destDb) : "unknown error";
    sqlite3_close(destDb);

    if (rc != SQLITE_DONE || finishRc != SQLITE_OK) {
        throw std::runtime_error(fmt::format("Backup to '{}' failed (step={}, finish={}): {}", dest,
                                             rc, finishRc, errMsg));
    }
}

// Check integrity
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

// Get SQLite version
std::string Database::getVersion() const {
    return sqlite3_libversion();
}

StatementCache::StatementCache(Database& db) : db_(db) {}

// Returns a copy/move of the cached statement with reset bindings
Statement StatementCache::get(const std::string& key, const std::string& sql) {
    std::lock_guard lock(mutex_);

    auto it = sqlCache_.find(key);
    if (it != sqlCache_.end()) {
        // Use cached SQL to create a fresh statement
        return db_.prepare(it->second);
    }

    // Cache the SQL text, not the statement itself
    sqlCache_[key] = sql;
    return db_.prepare(sql);
}

void StatementCache::clear() {
    std::lock_guard lock(mutex_);
    sqlCache_.clear();
}

} // namespace yams::storage
