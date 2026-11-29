#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <limits>
#include <sstream>
#include <string_view>
#include <thread>
#include <yams/metadata/database.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/sqlite_retry.h>

namespace yams::metadata {

namespace {

bool db_lifetime_trace_enabled() {
    static std::atomic<int> cached{-1};
    int cachedValue = cached.load(std::memory_order_relaxed);
    if (cachedValue >= 0) {
        return cachedValue == 1;
    }

    const char* env = std::getenv("YAMS_TRACE_DB_LIFETIME"); // NOLINT(concurrency-mt-unsafe)
    bool enabled = env && *env && std::string_view(env) != "0";
    cached.store(enabled ? 1 : 0, std::memory_order_relaxed);
    return enabled;
}

void trace_db_lifetime(const char* event, const Database* db, std::string_view path,
                       sqlite3* sqliteDb, size_t cacheSize, int rc = SQLITE_OK,
                       int liveStatements = -1) {
    if (!db_lifetime_trace_enabled()) {
        return;
    }
    std::fprintf(stderr, "[Database:%s] this=%p sqlite=%p rc=%d stmts=%d path=%.*s cache=%zu\n",
                 event, static_cast<const void*>(db), static_cast<void*>(sqliteDb), rc,
                 liveStatements, static_cast<int>(path.size()), path.data(), cacheSize);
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

bool is_sqlite_busy_or_locked(int rc) {
    return storage::sqlite_retry::isBusyOrLocked(rc);
}

bool is_sqlite_corrupt(int rc) {
    const int primary = rc & 0xff;
    return primary == SQLITE_CORRUPT || primary == SQLITE_NOTADB;
}

Error make_sqlite_error(int rc, std::string message) {
    if (is_sqlite_corrupt(rc)) {
        return Error{ErrorCode::CorruptedData, std::move(message)};
    }
    return Error{ErrorCode::DatabaseError, std::move(message)};
}

bool is_transient_integrity_check_message(std::string_view message) {
    std::string lower;
    lower.reserve(message.size());
    std::transform(message.begin(), message.end(), std::back_inserter(lower),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });

    // Exclude FTS5 inverted-index validation errors from the transient-lock
    // heuristic.  These errors contain the word "locked" because SQLite
    // FTS5 reports them as "unable to validate the inverted index for FTS5
    // table … : database is locked", but they indicate persistent FTS5
    // index corruption rather than transient SQLite contention.
    // Throwing away the DB would lose metadata; instead we let the error
    // propagate as DatabaseError so the caller can schedule an FTS5 repair.
    if (lower.find("fts5") != std::string::npos &&
        lower.find("inverted index") != std::string::npos) {
        return false;
    }
    return storage::sqlite_retry::isBusyOrLockedMessage(lower);
}

} // namespace

bool testing_isTransientIntegrityCheckMessage(std::string_view message) {
    return is_transient_integrity_check_message(message);
}

// Statement implementation
Statement::Statement(sqlite3* db, const std::string& sql) {
    const char* tail = nullptr;
    int rc = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, &tail);
    if (rc != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare statement: " + std::string(sqlite3_errmsg(db)));
    }
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
    }
}

Statement::Statement(Statement&& other) noexcept : stmt_(other.stmt_) {
    other.stmt_ = nullptr;
}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_) {
            sqlite3_finalize(stmt_);
        }
        stmt_ = other.stmt_;
        other.stmt_ = nullptr;
    }
    return *this;
}

Result<void> Statement::bind(int index, std::nullptr_t) {
    int rc = sqlite3_bind_null(stmt_, index);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to bind null"};
    }
    return {};
}

Result<void> Statement::bind(int index, int value) {
    int rc = sqlite3_bind_int(stmt_, index, value);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to bind int"};
    }
    return {};
}

Result<void> Statement::bind(int index, int64_t value) {
    int rc = sqlite3_bind_int64(stmt_, index, value);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to bind int64"};
    }
    return {};
}

Result<void> Statement::bind(int index, float value) {
    // SQLite doesn't have a specific float bind, so convert to double
    int rc = sqlite3_bind_double(stmt_, index, static_cast<double>(value));
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to bind float"};
    }
    return {};
}

Result<void> Statement::bind(int index, double value) {
    int rc = sqlite3_bind_double(stmt_, index, value);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to bind double"};
    }
    return {};
}

Result<void> Statement::bind(int index, const std::string& value) {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Failed to bind string: statement is null"};
    }

    const size_t len = value.size();
    constexpr size_t kMaxSqliteBindLen = static_cast<size_t>(std::numeric_limits<int>::max());
    if (len > kMaxSqliteBindLen) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to bind string (index=" + std::to_string(index) +
                         ", len=" + std::to_string(len) + "): length exceeds int max"};
    }

    int rc =
        sqlite3_bind_text(stmt_, index, value.c_str(), static_cast<int>(len), SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        sqlite3* db = sqlite3_db_handle(stmt_);
        std::string dbMsg = db ? std::string(sqlite3_errmsg(db)) : std::string("<no db>");
        int limitLen = db ? sqlite3_limit(db, SQLITE_LIMIT_LENGTH, -1) : -1;
        std::string msg = "Failed to bind string (index=" + std::to_string(index) +
                          ", len=" + std::to_string(len);
        if (limitLen >= 0) {
            msg += ", limit=" + std::to_string(limitLen);
        }
        msg += "): " + std::string(sqlite3_errstr(rc)) + ": " + dbMsg;
        return Error{ErrorCode::DatabaseError, msg};
    }
    return {};
}

Result<void> Statement::bind(int index, std::string_view value) {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Failed to bind string_view: statement is null"};
    }

    const size_t len = value.size();
    constexpr size_t kMaxSqliteBindLen = static_cast<size_t>(std::numeric_limits<int>::max());
    if (len > kMaxSqliteBindLen) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to bind string_view (index=" + std::to_string(index) +
                         ", len=" + std::to_string(len) + "): length exceeds int max"};
    }

    // sqlite3_bind_text receives the explicit byte length below; null termination is not required.
    // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
    int rc = sqlite3_bind_text(stmt_, index, value.data(), static_cast<int>(len), SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        sqlite3* db = sqlite3_db_handle(stmt_);
        std::string dbMsg = db ? std::string(sqlite3_errmsg(db)) : std::string("<no db>");
        int limitLen = db ? sqlite3_limit(db, SQLITE_LIMIT_LENGTH, -1) : -1;
        std::string msg = "Failed to bind string_view (index=" + std::to_string(index) +
                          ", len=" + std::to_string(len);
        if (limitLen >= 0) {
            msg += ", limit=" + std::to_string(limitLen);
        }
        msg += "): " + std::string(sqlite3_errstr(rc)) + ": " + dbMsg;
        return Error{ErrorCode::DatabaseError, msg};
    }
    return {};
}

Result<void> Statement::bind(int index, std::span<const std::byte> blob) {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Failed to bind blob: statement is null"};
    }

    const size_t len = blob.size();
    constexpr size_t kMaxSqliteBindLen = static_cast<size_t>(std::numeric_limits<int>::max());
    if (len > kMaxSqliteBindLen) {
        return Error{ErrorCode::DatabaseError,
                     "Failed to bind blob (index=" + std::to_string(index) +
                         ", len=" + std::to_string(len) + "): length exceeds int max"};
    }

    int rc = sqlite3_bind_blob(stmt_, index, blob.data(), static_cast<int>(len), SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        sqlite3* db = sqlite3_db_handle(stmt_);
        std::string dbMsg = db ? std::string(sqlite3_errmsg(db)) : std::string("<no db>");
        int limitLen = db ? sqlite3_limit(db, SQLITE_LIMIT_LENGTH, -1) : -1;
        std::string msg =
            "Failed to bind blob (index=" + std::to_string(index) + ", len=" + std::to_string(len);
        if (limitLen >= 0) {
            msg += ", limit=" + std::to_string(limitLen);
        }
        msg += "): " + std::string(sqlite3_errstr(rc)) + ": " + dbMsg;
        return Error{ErrorCode::DatabaseError, msg};
    }
    return {};
}

// C++20 chrono support
Result<void> Statement::bind(int index, std::chrono::sys_seconds tp) {
    // Store as unix epoch seconds (int64)
    return bind(index, static_cast<int64_t>(tp.time_since_epoch().count()));
}

Result<void> Statement::execute() {
    // Retry logic for transient lock errors (SQLITE_BUSY, SQLITE_LOCKED).
    // Each retry calls sqlite3_step() which blocks for up to busy_timeout ms,
    // so retries must be kept low to avoid starving worker threads.
    const auto retryPolicy = storage::sqlite_retry::metadataStatementPolicy();
    auto backoff = retryPolicy.initialBackoff;

    for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
        int rc = sqlite3_step(stmt_);
        if (rc == SQLITE_DONE) {
            return {};
        }
        // Check for transient lock errors that are worth retrying
        if (storage::sqlite_retry::canRetry(rc, attempt, retryPolicy)) {
            sqlite3_reset(stmt_); // Reset statement for retry
            storage::sqlite_retry::sleepAndBackoff(backoff);
            continue;
        }
        // Non-retryable error or max retries exceeded.
        // Append the sqlite3_errmsg() detail (e.g. "FOREIGN KEY constraint failed",
        // "no such column: t.c") for every failure class, not just constraints, so
        // actionable causes are not masked behind the generic sqlite3_errstr() token
        // (e.g. "SQL logic error"). The generic token is retained for callers that
        // match on it.
        std::string errMsg = "Failed to execute statement: " + std::string(sqlite3_errstr(rc));
        if (stmt_) {
            if (const char* detail = sqlite3_errmsg(sqlite3_db_handle(stmt_));
                detail && *detail && errMsg.find(detail) == std::string::npos) {
                errMsg += " (" + std::string(detail) + ")";
            }
            if (rc == SQLITE_CONSTRAINT) {
                const char* sql = sqlite3_sql(stmt_);
                if (sql) {
                    // Include first 100 chars of SQL for context
                    std::string sqlSnippet(sql, std::min(strlen(sql), size_t{100}));
                    errMsg += " [SQL: " + sqlSnippet + (strlen(sql) > 100 ? "..." : "") + "]";
                }
            }
        }
        return make_sqlite_error(rc, errMsg);
    }
    reportDbLockError(); // Signal contention for adaptive scaling
    return Error{ErrorCode::DatabaseError, "Failed to execute statement: max retries exceeded"};
}

Result<bool> Statement::step() {
    // Retry logic for transient lock errors (SQLITE_BUSY, SQLITE_LOCKED).
    // Each retry calls sqlite3_step() which blocks for up to busy_timeout ms,
    // so retries must be kept low to avoid starving worker threads.
    const auto retryPolicy = storage::sqlite_retry::metadataStatementPolicy();
    auto backoff = retryPolicy.initialBackoff;

    for (int attempt = 0; attempt < retryPolicy.maxRetries; ++attempt) {
        int rc = sqlite3_step(stmt_);
        if (rc == SQLITE_ROW) {
            return true;
        } else if (rc == SQLITE_DONE) {
            return false;
        }
        // Check for transient lock errors that are worth retrying
        if (storage::sqlite_retry::canRetry(rc, attempt, retryPolicy)) {
            sqlite3_reset(stmt_); // Reset statement for retry
            storage::sqlite_retry::sleepAndBackoff(backoff);
            continue;
        }
        // Non-retryable error or max retries exceeded. Attach the sqlite3_errmsg()
        // detail for every failure class (see execute() above).
        std::string errMsg = "Failed to step statement: " + std::string(sqlite3_errstr(rc));
        if (stmt_) {
            if (const char* detail = sqlite3_errmsg(sqlite3_db_handle(stmt_));
                detail && *detail && errMsg.find(detail) == std::string::npos) {
                errMsg += " (" + std::string(detail) + ")";
            }
        }
        return make_sqlite_error(rc, errMsg);
    }
    reportDbLockError(); // Signal contention for adaptive scaling
    return Error{ErrorCode::DatabaseError, "Failed to step statement: max retries exceeded"};
}

int Statement::getInt(int column) const {
    return sqlite3_column_int(stmt_, column);
}

int64_t Statement::getInt64(int column) const {
    return sqlite3_column_int64(stmt_, column);
}

double Statement::getDouble(int column) const {
    return sqlite3_column_double(stmt_, column);
}

std::string Statement::getString(int column) const {
    const char* text = reinterpret_cast<const char*>(sqlite3_column_text(stmt_, column));
    int size = sqlite3_column_bytes(stmt_, column);
    if (!text || size <= 0)
        return "";
    return std::string(text, static_cast<size_t>(size));
}

std::vector<std::byte> Statement::getBlob(int column) const {
    const void* blob = sqlite3_column_blob(stmt_, column);
    int size = sqlite3_column_bytes(stmt_, column);
    if (!blob || size <= 0)
        return {};

    std::vector<std::byte> result(size);
    std::memcpy(result.data(), blob, size);
    return result;
}

bool Statement::isNull(int column) const {
    return sqlite3_column_type(stmt_, column) == SQLITE_NULL;
}

// C++20 chrono support
std::chrono::sys_seconds Statement::getTime(int column) const {
    // Interpret column as unix epoch seconds
    return std::chrono::sys_seconds{std::chrono::seconds{getInt64(column)}};
}

int Statement::columnCount() const {
    return sqlite3_column_count(stmt_);
}

std::string Statement::columnName(int column) const {
    const char* name = sqlite3_column_name(stmt_, column);
    return name ? name : "";
}

Result<void> Statement::reset() {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Statement is null"};
    }
    int rc = sqlite3_reset(stmt_);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to reset statement"};
    }
    return {};
}

Result<void> Statement::clearBindings() {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Statement is null"};
    }
    int rc = sqlite3_clear_bindings(stmt_);
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to clear bindings"};
    }
    return {};
}

// Database implementation
Database::~Database() {
    trace_db_lifetime("dtor.begin", this, path_, db_, statementCache_.size(), SQLITE_OK,
                      count_live_statements(db_));
    close();
    trace_db_lifetime("dtor.end", this, path_, db_, statementCache_.size());
}

Database::Database(Database&& other) noexcept
    : db_(other.db_), path_(std::move(other.path_)), inTransaction_(other.inTransaction_),
      stmtBegin_(other.stmtBegin_), stmtBeginImmediate_(other.stmtBeginImmediate_),
      stmtCommit_(other.stmtCommit_), stmtRollback_(other.stmtRollback_),
      statementCache_(std::move(other.statementCache_)), cacheHits_(other.cacheHits_),
      cacheMisses_(other.cacheMisses_), uncachedPrepares_(other.uncachedPrepares_) {
    other.db_ = nullptr;
    other.inTransaction_ = false;
    other.stmtBegin_ = nullptr;
    other.stmtBeginImmediate_ = nullptr;
    other.stmtCommit_ = nullptr;
    other.stmtRollback_ = nullptr;
    other.cacheHits_ = 0;
    other.cacheMisses_ = 0;
    other.uncachedPrepares_ = 0;
}

Database& Database::operator=(Database&& other) noexcept {
    if (this != &other) {
        close();
        db_ = other.db_;
        path_ = std::move(other.path_);
        inTransaction_ = other.inTransaction_;
        stmtBegin_ = other.stmtBegin_;
        stmtBeginImmediate_ = other.stmtBeginImmediate_;
        stmtCommit_ = other.stmtCommit_;
        stmtRollback_ = other.stmtRollback_;
        statementCache_ = std::move(other.statementCache_);
        cacheHits_ = other.cacheHits_;
        cacheMisses_ = other.cacheMisses_;
        uncachedPrepares_ = other.uncachedPrepares_;
        other.db_ = nullptr;
        other.inTransaction_ = false;
        other.stmtBegin_ = nullptr;
        other.stmtBeginImmediate_ = nullptr;
        other.stmtCommit_ = nullptr;
        other.stmtRollback_ = nullptr;
        other.cacheHits_ = 0;
        other.cacheMisses_ = 0;
        other.uncachedPrepares_ = 0;
    }
    return *this;
}

Result<void> Database::open(const std::string& path, ConnectionMode mode) {
    int flags = 0;
    switch (mode) {
        case ConnectionMode::ReadOnly:
            flags = SQLITE_OPEN_READONLY;
            break;
        case ConnectionMode::ReadWrite:
            flags = SQLITE_OPEN_READWRITE;
            break;
        case ConnectionMode::Create:
            flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
            break;
        case ConnectionMode::Memory:
            flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY;
            break;
    }

    int rc = sqlite3_open_v2(path.c_str(), &db_, flags, nullptr);
    if (rc != SQLITE_OK) {
        std::string error = db_ ? sqlite3_errmsg(db_) : "Unknown error";
        if (db_) {
            sqlite3_close(db_);
            db_ = nullptr;
        }
        return Error{ErrorCode::DatabaseError, "Failed to open database: " + error};
    }

    // Set busy timeout to avoid indefinite blocking
    sqlite3_busy_timeout(db_, 5000); // 5 second timeout

    path_ = path;

    if (mode == ConnectionMode::ReadWrite || mode == ConnectionMode::Create) {
        if (auto wal = enableWAL(); !wal) {
            spdlog::warn("Database::open: WAL not enabled for '{}': {}", path_,
                         wal.error().message);
        }
    }

    trace_db_lifetime("open", this, path_, db_, statementCache_.size(), SQLITE_OK,
                      count_live_statements(db_));
    return {};
}

void Database::finalizeTxStatements() noexcept {
    auto finalizeSlot = [](sqlite3_stmt*& stmt) noexcept {
        if (stmt) {
            sqlite3_finalize(stmt);
            stmt = nullptr;
        }
    };
    finalizeSlot(stmtBegin_);
    finalizeSlot(stmtBeginImmediate_);
    finalizeSlot(stmtCommit_);
    finalizeSlot(stmtRollback_);
}

Result<void> Database::executeCachedTx(sqlite3_stmt*& slot, const char* sql) {
    if (!slot) {
        int rc = sqlite3_prepare_v2(db_, sql, -1, &slot, nullptr);
        if (rc != SQLITE_OK) {
            std::string error = sqlite3_errmsg(db_);
            slot = nullptr;
            spdlog::error("SQL tx prepare failed ({}): {}", error, sql);
            return make_sqlite_error(rc, "Failed to execute SQL: " + error);
        }
    }

    int rc = sqlite3_step(slot);
    if (rc != SQLITE_DONE && rc != SQLITE_ROW) {
        std::string error = sqlite3_errmsg(db_);
        sqlite3_reset(slot);
        if ((rc & 0xff) == SQLITE_INTERRUPT) {
            spdlog::debug("SQL exec interrupted: {}", sql);
        } else {
            spdlog::error("SQL exec failed ({}): {}", error, sql);
        }
        return make_sqlite_error(rc, "Failed to execute SQL: " + error);
    }
    sqlite3_reset(slot);
    return {};
}

void Database::close() {
    trace_db_lifetime("close.begin", this, path_, db_, statementCache_.size(), SQLITE_OK,
                      count_live_statements(db_));
    // Clear statement cache and tx statements before closing (statements must be finalized
    // before db close). Lock to prevent concurrent returnToCache() calls from accessing
    // invalidated cache.
    {
        std::lock_guard<std::mutex> lock(cacheMutex_);
        statementCache_.clear();
    }
    finalizeTxStatements();
    if (db_) {
        sqlite3* db = db_;
        db_ = nullptr;
        const int liveStatementsBeforeClose = count_live_statements(db);
        int rc = sqlite3_close_v2(db);
        if (rc != SQLITE_OK) {
            spdlog::warn("Database::close_v2 deferred/failed for '{}': {}", path_,
                         sqlite3_errstr(rc));
        }
        trace_db_lifetime("close.sqlite", this, path_, db, 0, rc, liveStatementsBeforeClose);
    }
    path_.clear();
    inTransaction_ = false;
    trace_db_lifetime("close.end", this, path_, db_, statementCache_.size());
}

void Database::interrupt() noexcept {
    if (db_) {
        sqlite3_interrupt(db_);
    }
}

Result<Statement> Database::prepare(const std::string& sql) {
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }

    try {
        Statement statement(db_, sql);
        {
            std::lock_guard<std::mutex> lock(cacheMutex_);
            ++uncachedPrepares_;
        }
        return statement;
    } catch (const std::exception& e) {
        return make_sqlite_error(sqlite3_errcode(db_), e.what());
    }
}

Result<CachedStatement> Database::prepareCached(const std::string& sql) {
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }

    // Lock mutex for thread-safe cache access
    // (CachedStatement::returnFunc_ may be called from different threads)
    std::lock_guard<std::mutex> lock(cacheMutex_);

    // Check if statement is in cache
    auto it = statementCache_.find(sql);
    if (it != statementCache_.end()) {
        // Cache hit - extract statement and return wrapped
        cacheHits_++;
        Statement stmt = std::move(it->second);
        statementCache_.erase(it);

        // Reset the statement for reuse
        auto resetResult = stmt.reset();
        if (!resetResult) {
            // Statement is invalid, create a new one
            try {
                return CachedStatement(Statement(db_, sql), [this, sql](Statement&& s) {
                    returnToCache(sql, std::move(s));
                });
            } catch (const std::exception& e) {
                return Error{ErrorCode::DatabaseError, e.what()};
            }
        }

        auto clearResult = stmt.clearBindings();
        if (!clearResult) {
            // Statement is invalid, create a new one
            try {
                return CachedStatement(Statement(db_, sql), [this, sql](Statement&& s) {
                    returnToCache(sql, std::move(s));
                });
            } catch (const std::exception& e) {
                return Error{ErrorCode::DatabaseError, e.what()};
            }
        }

        return CachedStatement(std::move(stmt),
                               [this, sql](Statement&& s) { returnToCache(sql, std::move(s)); });
    }

    // Cache miss - create new statement
    cacheMisses_++;
    try {
        return CachedStatement(Statement(db_, sql),
                               [this, sql](Statement&& s) { returnToCache(sql, std::move(s)); });
    } catch (const std::exception& e) {
        return Error{ErrorCode::DatabaseError, e.what()};
    }
}

void Database::returnToCache(const std::string& sql, Statement&& stmt) {
    // Don't cache if DB is closed
    if (!db_) {
        return;
    }

    // Reset statement before caching
    auto resetResult = stmt.reset();
    if (!resetResult) {
        return; // Statement is invalid, don't cache
    }

    auto clearResult = stmt.clearBindings();
    if (!clearResult) {
        return; // Statement is invalid, don't cache
    }

    // Lock mutex for thread-safe cache access
    // (This may be called from different threads via CachedStatement destructor)
    std::lock_guard<std::mutex> lock(cacheMutex_);

    // Evict oldest entry if cache is full (simple LRU approximation: just clear if full)
    if (statementCache_.size() >= kMaxCacheSize) {
        // Remove one entry (first one found - could be improved with proper LRU)
        if (!statementCache_.empty()) {
            statementCache_.erase(statementCache_.begin());
        }
    }

    statementCache_[sql] = std::move(stmt);
}

void Database::clearStatementCache() {
    std::lock_guard<std::mutex> lock(cacheMutex_);
    statementCache_.clear();
    cacheHits_ = 0;
    cacheMisses_ = 0;
}

Database::CacheStats Database::getStatementCacheStats() const {
    std::lock_guard<std::mutex> lock(cacheMutex_);
    return CacheStats{cacheHits_, cacheMisses_, statementCache_.size(), kMaxCacheSize,
                      uncachedPrepares_};
}

Result<void> Database::execute(const std::string& sql) {
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }

    if (sql == "BEGIN") {
        return executeCachedTx(stmtBegin_, "BEGIN");
    }
    if (sql == "BEGIN IMMEDIATE") {
        return executeCachedTx(stmtBeginImmediate_, "BEGIN IMMEDIATE");
    }
    if (sql == "COMMIT") {
        return executeCachedTx(stmtCommit_, "COMMIT");
    }
    if (sql == "ROLLBACK") {
        return executeCachedTx(stmtRollback_, "ROLLBACK");
    }

    char* errMsg = nullptr;
    int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &errMsg);
    if (rc != SQLITE_OK) {
        std::string error = errMsg ? errMsg : "Unknown error";
        sqlite3_free(errMsg);
        if (rc == SQLITE_INTERRUPT) {
            spdlog::debug("SQL exec interrupted: {}", sql);
        } else {
            spdlog::error("SQL exec failed ({}): {}", error, sql);
        }
        return make_sqlite_error(rc, "Failed to execute SQL: " + error);
    }
    return {};
}

namespace {

Result<void> runIntegrityCheckPragma(sqlite3* db, const char* pragmaSql, std::string_view label,
                                     const std::function<bool()>& shouldCancel) {
    if (!db) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }

    struct ProgressGuard {
        sqlite3* db;
        const std::function<bool()>& predicate;
        bool installed{false};

        static int poll(void* context) noexcept {
            auto& self = *static_cast<ProgressGuard*>(context);
            try {
                return self.predicate() ? 1 : 0;
            } catch (...) {
                // Never unwind through SQLite's C callback frames.
                return 1;
            }
        }
        ~ProgressGuard() {
            if (installed) {
                sqlite3_progress_handler(db, 0, nullptr, nullptr);
            }
        }
    } progress{db, shouldCancel};
    if (shouldCancel) {
        if (ProgressGuard::poll(&progress)) {
            return Error{ErrorCode::OperationCancelled, "integrity check cancelled before scan"};
        }
        sqlite3_progress_handler(db, 1000, &ProgressGuard::poll, &progress);
        progress.installed = true;
    }

    sqlite3_busy_timeout(db, 10000);

    sqlite3_stmt* stmt = nullptr;
    int rc = sqlite3_prepare_v2(db, pragmaSql, -1, &stmt, nullptr);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> statement(stmt, sqlite3_finalize);
    if (rc != SQLITE_OK) {
        std::string err = sqlite3_errmsg(db);
        const std::string prefix = std::string(label) + " prepare ";
        if ((rc & 0xff) == SQLITE_INTERRUPT) {
            return Error{ErrorCode::OperationCancelled, prefix + "interrupted: " + err};
        }
        if (is_sqlite_busy_or_locked(rc) || is_transient_integrity_check_message(err)) {
            return Error{ErrorCode::ResourceBusy, prefix + "failed: " + err};
        }
        return make_sqlite_error(rc, prefix + "failed: " + err);
    }

    std::string firstLine;
    std::string allLines;
    int rowCount = 0;
    int readOnlyValidationRows = 0;
    while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
        const unsigned char* text = sqlite3_column_text(stmt, 0);
        std::string line = text ? reinterpret_cast<const char*>(text) : "";
        if (rowCount == 0) {
            firstLine = line;
        }
        if (line.find("attempt to write a readonly database") != std::string::npos) {
            ++readOnlyValidationRows;
        }
        if (!allLines.empty()) {
            allLines += "; ";
        }
        allLines += line;
        ++rowCount;
        if (rowCount >= 16) {
            break;
        }
    }
    statement.reset();

    if (rc != SQLITE_DONE && rc != SQLITE_ROW) {
        std::string err = sqlite3_errmsg(db);
        const std::string prefix = std::string(label) + " step ";
        if ((rc & 0xff) == SQLITE_INTERRUPT) {
            return Error{ErrorCode::OperationCancelled, prefix + "interrupted: " + err};
        }
        if (is_sqlite_busy_or_locked(rc) || is_transient_integrity_check_message(err)) {
            return Error{ErrorCode::ResourceBusy, prefix + "failed: " + err};
        }
        return make_sqlite_error(rc, prefix + "failed: " + err);
    }

    if (rowCount == 1 && firstLine == "ok") {
        return {};
    }
    // FTS5 inverted-index validation requires write access; on a read-only
    // connection quick_check/integrity_check reports it as unable-to-validate.
    // The structural btree check still ran, so validation-only rows are not corruption.
    if (rowCount > 0 && readOnlyValidationRows == rowCount) {
        return {};
    }
    if (is_transient_integrity_check_message(allLines)) {
        return Error{ErrorCode::ResourceBusy, std::string(label) + " reported: " + allLines};
    }
    return Error{ErrorCode::CorruptedData, std::string(label) + " reported: " + allLines};
}

} // namespace

Result<void> Database::checkIntegrity() {
    return checkIntegrity({});
}

Result<void> Database::checkIntegrity(const std::function<bool()>& shouldCancel) {
    return runIntegrityCheckPragma(db_, "PRAGMA quick_check", "quick_check", shouldCancel);
}

Result<void> Database::checkFullIntegrity() {
    return checkFullIntegrity({});
}

Result<void> Database::checkFullIntegrity(const std::function<bool()>& shouldCancel) {
    return runIntegrityCheckPragma(db_, "PRAGMA integrity_check", "integrity_check", shouldCancel);
}

Result<void> Database::beginTransaction() {
    if (inTransaction_) {
        return Error{ErrorCode::InvalidState, "Already in transaction"};
    }

    auto result = execute("BEGIN");
    if (result) {
        inTransaction_ = true;
    }
    return result;
}

Result<void> Database::commit() {
    if (!inTransaction_) {
        return Error{ErrorCode::InvalidState, "Not in transaction"};
    }

    auto result = execute("COMMIT");
    if (result) {
        inTransaction_ = false;
    }
    return result;
}

Result<void> Database::rollback() {
    const bool sqliteInTx = db_ != nullptr && sqlite3_get_autocommit(db_) == 0;
    if (!inTransaction_ && !sqliteInTx) {
        return Error{ErrorCode::InvalidState, "Not in transaction"};
    }

    auto result = execute("ROLLBACK");
    inTransaction_ = false; // Always clear flag, even on error
    return result;
}

int64_t Database::lastInsertRowId() const {
    return db_ ? sqlite3_last_insert_rowid(db_) : 0;
}

int Database::changes() const {
    return db_ ? sqlite3_changes(db_) : 0;
}

Result<bool> Database::tableExists(const std::string& table) {
    // Probed on hot paths (e.g. optional FTS tables per lookup); keep it cached.
    auto stmtResult = prepareCached("SELECT COUNT(*) FROM sqlite_master "
                                    "WHERE type='table' AND name=?");
    if (!stmtResult)
        return stmtResult.error();

    auto stmt = std::move(stmtResult).value();
    auto bindResult = stmt->bind(1, table);
    if (!bindResult)
        return bindResult.error();

    auto stepResult = stmt->step();
    if (!stepResult)
        return stepResult.error();

    return stmt->getInt(0) > 0;
}

Result<bool> Database::hasFTS5() {
    // Prefer direct C API to avoid relying on the optional SQL function
    // sqlite_compileoption_used() which may be omitted in some builds.
    int enabled = sqlite3_compileoption_used("ENABLE_FTS5");
    return enabled == 1;
}

Result<void> Database::setBusyTimeout(std::chrono::milliseconds timeout) {
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }

    int rc = sqlite3_busy_timeout(db_, static_cast<int>(timeout.count()));
    if (rc != SQLITE_OK) {
        return Error{ErrorCode::DatabaseError, "Failed to set busy timeout"};
    }
    return {};
}

Result<void> Database::enableWAL() {
    return execute("PRAGMA journal_mode=WAL");
}

Result<void> Database::optimize() {
    return execute("PRAGMA optimize");
}

std::string Database::version() {
    return sqlite3_libversion();
}

// QueryBuilder implementation
QueryBuilder& QueryBuilder::select(const std::vector<std::string>& columns) {
    type_ = QueryType::Select;
    selectColumns_ = columns;
    return *this;
}

QueryBuilder& QueryBuilder::from(const std::string& table) {
    table_ = table;
    return *this;
}

QueryBuilder& QueryBuilder::where(const std::string& condition) {
    whereClauses_.clear();
    whereClauses_.push_back(condition);
    return *this;
}

QueryBuilder& QueryBuilder::andWhere(const std::string& condition) {
    whereClauses_.push_back("AND " + condition);
    return *this;
}

QueryBuilder& QueryBuilder::join(const std::string& table, const std::string& on) {
    joinClauses_.push_back("JOIN " + table + " ON " + on);
    return *this;
}

QueryBuilder& QueryBuilder::orderBy(const std::string& column, bool ascending) {
    orderByClause_ = column + (ascending ? " ASC" : " DESC");
    return *this;
}

QueryBuilder& QueryBuilder::limit(int limit) {
    limit_ = limit;
    return *this;
}

QueryBuilder& QueryBuilder::offset(int offset) {
    offset_ = offset;
    return *this;
}

QueryBuilder& QueryBuilder::groupBy(const std::string& column) {
    groupByClause_ = column;
    return *this;
}

QueryBuilder& QueryBuilder::having(const std::string& condition) {
    havingClause_ = condition;
    return *this;
}

QueryBuilder& QueryBuilder::insertInto(const std::string& table) {
    type_ = QueryType::Insert;
    table_ = table;
    return *this;
}

QueryBuilder& QueryBuilder::values(const std::vector<std::string>& columns) {
    insertColumns_ = columns;
    return *this;
}

QueryBuilder& QueryBuilder::update(const std::string& table) {
    type_ = QueryType::Update;
    table_ = table;
    return *this;
}

QueryBuilder& QueryBuilder::set(const std::string& column, const std::string& placeholder) {
    setClauses_.push_back({column, placeholder});
    return *this;
}

std::string QueryBuilder::build() const {
    std::stringstream sql;

    switch (type_) {
        case QueryType::Select: {
            sql << "SELECT ";
            if (selectColumns_.empty()) {
                sql << "*";
            } else {
                for (size_t i = 0; i < selectColumns_.size(); ++i) {
                    if (i > 0)
                        sql << ", ";
                    sql << selectColumns_[i];
                }
            }
            sql << " FROM " << table_;

            for (const auto& join : joinClauses_) {
                sql << " " << join;
            }

            if (!whereClauses_.empty()) {
                sql << " WHERE ";
                for (size_t i = 0; i < whereClauses_.size(); ++i) {
                    if (i > 0)
                        sql << " ";
                    sql << whereClauses_[i];
                }
            }

            if (!groupByClause_.empty()) {
                sql << " GROUP BY " << groupByClause_;
            }

            if (!havingClause_.empty()) {
                sql << " HAVING " << havingClause_;
            }

            if (!orderByClause_.empty()) {
                sql << " ORDER BY " << orderByClause_;
            }

            if (limit_ > 0) {
                sql << " LIMIT " << limit_;
            }

            if (offset_ > 0) {
                sql << " OFFSET " << offset_;
            }
            break;
        }

        case QueryType::Insert: {
            sql << "INSERT INTO " << table_;
            if (!insertColumns_.empty()) {
                sql << " (";
                for (size_t i = 0; i < insertColumns_.size(); ++i) {
                    if (i > 0)
                        sql << ", ";
                    sql << insertColumns_[i];
                }
                sql << ") VALUES (";
                for (size_t i = 0; i < insertColumns_.size(); ++i) {
                    if (i > 0)
                        sql << ", ";
                    sql << "?";
                }
                sql << ")";
            }
            break;
        }

        case QueryType::Update: {
            sql << "UPDATE " << table_ << " SET ";
            for (size_t i = 0; i < setClauses_.size(); ++i) {
                if (i > 0)
                    sql << ", ";
                sql << setClauses_[i].first << " = " << setClauses_[i].second;
            }

            if (!whereClauses_.empty()) {
                sql << " WHERE ";
                for (size_t i = 0; i < whereClauses_.size(); ++i) {
                    if (i > 0)
                        sql << " ";
                    sql << whereClauses_[i];
                }
            }
            break;
        }

        case QueryType::Delete: {
            sql << "DELETE FROM " << table_;

            if (!whereClauses_.empty()) {
                sql << " WHERE ";
                for (size_t i = 0; i < whereClauses_.size(); ++i) {
                    if (i > 0)
                        sql << " ";
                    sql << whereClauses_[i];
                }
            }
            break;
        }

        default:
            break;
    }

    return sql.str();
}

void QueryBuilder::reset() {
    type_ = QueryType::None;
    table_.clear();
    selectColumns_.clear();
    insertColumns_.clear();
    setClauses_.clear();
    whereClauses_.clear();
    joinClauses_.clear();
    groupByClause_.clear();
    havingClause_.clear();
    orderByClause_.clear();
    limit_ = -1;
    offset_ = -1;
}

} // namespace yams::metadata
