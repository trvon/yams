#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstring>
#include <iterator>
#include <limits>
#include <string_view>
#include <utility>
#include <yams/config/config_helpers.h>
#include <yams/metadata/database.h>
#include <yams/storage/sqlite_retry.h>

namespace yams::metadata {

namespace {

using storage::sqlite_retry::countLiveStatements;
using storage::sqlite_retry::isBusyOrLocked;
using storage::sqlite_retry::retrySqliteStep;
using storage::sqlite_retry::traceDbLifetime;

void trace_db_lifetime(const char* event, const Database* db, std::string_view path,
                       sqlite3* sqliteDb, size_t cacheSize, int rc = SQLITE_OK,
                       int liveStatements = -1) {
    traceDbLifetime(yams::config::db_lifetime_trace_enabled(), "Database", event, db, path,
                    sqliteDb, rc, liveStatements, cacheSize);
}

bool is_sqlite_corrupt(int rc) noexcept {
    const int primary = rc & 0xff;
    return primary == SQLITE_CORRUPT || primary == SQLITE_NOTADB;
}

Error make_sqlite_error(int rc, std::string message) {
    if (is_sqlite_corrupt(rc)) {
        return Error{ErrorCode::CorruptedData, std::move(message)};
    }
    return Error{ErrorCode::DatabaseError, std::move(message)};
}

template <typename BindFn>
Result<void> bindSized(sqlite3_stmt* stmt, int index, const char* kind, size_t len,
                       BindFn&& doBind) {
    if (!stmt) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to bind ") + kind + ": statement is null"};
    }
    constexpr size_t kMaxSqliteBindLen = static_cast<size_t>(std::numeric_limits<int>::max());
    if (len > kMaxSqliteBindLen) {
        return Error{ErrorCode::DatabaseError,
                     std::string("Failed to bind ") + kind + " (index=" + std::to_string(index) +
                         ", len=" + std::to_string(len) + "): length exceeds int max"};
    }
    const int rc = doBind(static_cast<int>(len));
    if (rc != SQLITE_OK) {
        sqlite3* db = sqlite3_db_handle(stmt);
        const std::string dbMsg = db ? std::string(sqlite3_errmsg(db)) : std::string("<no db>");
        const int limitLen = db ? sqlite3_limit(db, SQLITE_LIMIT_LENGTH, -1) : -1;
        std::string msg = std::string("Failed to bind ") + kind +
                          " (index=" + std::to_string(index) + ", len=" + std::to_string(len);
        if (limitLen >= 0) {
            msg += ", limit=" + std::to_string(limitLen);
        }
        msg += "): " + std::string(sqlite3_errstr(rc)) + ": " + dbMsg;
        return Error{ErrorCode::DatabaseError, std::move(msg)};
    }
    return {};
}

Error formatStepFailure(sqlite3_stmt* stmt, int rc, const char* action, bool includeConstraintSql) {
    std::string errMsg = std::string("Failed to ") + action + " statement: " + sqlite3_errstr(rc);
    if (stmt) {
        if (const char* detail = sqlite3_errmsg(sqlite3_db_handle(stmt));
            detail && *detail && errMsg.find(detail) == std::string::npos) {
            errMsg += " (" + std::string(detail) + ")";
        }
        if (includeConstraintSql && rc == SQLITE_CONSTRAINT) {
            if (const char* sql = sqlite3_sql(stmt)) {
                const size_t sqlLen = std::strlen(sql);
                errMsg += " [SQL: " + std::string(sql, std::min(sqlLen, size_t{100})) +
                          (sqlLen > 100 ? "..." : "") + "]";
            }
        }
    }
    return make_sqlite_error(rc, std::move(errMsg));
}

bool is_transient_integrity_check_message(std::string_view message) {
    std::string lower;
    lower.reserve(message.size());
    std::transform(message.begin(), message.end(), std::back_inserter(lower),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    // FTS5 inverted-index validation failures contain "locked" but indicate persistent corruption.
    if (lower.find("fts5") != std::string::npos &&
        lower.find("inverted index") != std::string::npos) {
        return false;
    }
    return storage::sqlite_retry::isBusyOrLockedMessage(lower);
}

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
    auto classifyFailure = [&](int errRc, std::string_view stage) -> Error {
        const std::string err = sqlite3_errmsg(db);
        const std::string prefix = std::string(label) + " " + std::string(stage) + " ";
        if ((errRc & 0xff) == SQLITE_INTERRUPT) {
            return Error{ErrorCode::OperationCancelled, prefix + "interrupted: " + err};
        }
        if (isBusyOrLocked(errRc) || is_transient_integrity_check_message(err)) {
            return Error{ErrorCode::ResourceBusy, prefix + "failed: " + err};
        }
        return make_sqlite_error(errRc, prefix + "failed: " + err);
    };

    if (rc != SQLITE_OK) {
        return classifyFailure(rc, "prepare");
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
        return classifyFailure(rc, "step");
    }
    if (rowCount == 1 && firstLine == "ok") {
        return {};
    }
    if (rowCount > 0 && readOnlyValidationRows == rowCount) {
        return {};
    }
    if (is_transient_integrity_check_message(allLines)) {
        return Error{ErrorCode::ResourceBusy, std::string(label) + " reported: " + allLines};
    }
    return Error{ErrorCode::CorruptedData, std::string(label) + " reported: " + allLines};
}

} // namespace

bool testing_isTransientIntegrityCheckMessage(std::string_view message) {
    return is_transient_integrity_check_message(message);
}

// -------------------- Statement --------------------

Statement::Statement(sqlite3* db, const std::string& sql) {
    const char* tail = nullptr;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, &tail) != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare statement: " + std::string(sqlite3_errmsg(db)));
    }
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
    }
}

Statement::Statement(Statement&& other) noexcept : stmt_(std::exchange(other.stmt_, nullptr)) {}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_) {
            sqlite3_finalize(stmt_);
        }
        stmt_ = std::exchange(other.stmt_, nullptr);
    }
    return *this;
}

Result<void> Statement::bind(int index, std::nullptr_t) {
    return sqlite3_bind_null(stmt_, index) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to bind null"};
}

Result<void> Statement::bind(int index, int value) {
    return sqlite3_bind_int(stmt_, index, value) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to bind int"};
}

Result<void> Statement::bind(int index, int64_t value) {
    return sqlite3_bind_int64(stmt_, index, value) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to bind int64"};
}

Result<void> Statement::bind(int index, float value) {
    return sqlite3_bind_double(stmt_, index, static_cast<double>(value)) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to bind float"};
}

Result<void> Statement::bind(int index, double value) {
    return sqlite3_bind_double(stmt_, index, value) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to bind double"};
}

Result<void> Statement::bind(int index, const std::string& value) {
    return bindSized(stmt_, index, "string", value.size(), [&](int n) {
        return sqlite3_bind_text(stmt_, index, value.c_str(), n, SQLITE_TRANSIENT);
    });
}

Result<void> Statement::bind(int index, std::string_view value) {
    return bindSized(stmt_, index, "string_view", value.size(), [&](int n) {
        // Explicit byte length passed; null termination is not required.
        // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
        return sqlite3_bind_text(stmt_, index, value.data(), n, SQLITE_TRANSIENT);
    });
}

Result<void> Statement::bind(int index, std::span<const std::byte> blob) {
    return bindSized(stmt_, index, "blob", blob.size(), [&](int n) {
        return sqlite3_bind_blob(stmt_, index, blob.data(), n, SQLITE_TRANSIENT);
    });
}

Result<void> Statement::bind(int index, std::chrono::sys_seconds tp) {
    return bind(index, static_cast<int64_t>(tp.time_since_epoch().count()));
}

Result<void> Statement::execute() {
    const auto outcome = retrySqliteStep(stmt_, storage::sqlite_retry::metadataStatementPolicy());
    if (outcome.rc == SQLITE_DONE) {
        return {};
    }
    // Outer retry boundaries (e.g. MetadataRepository::executeQueryOnPool) own
    // db_lock_telemetry reporting so inner statement failures are not double-counted.
    return formatStepFailure(stmt_, outcome.rc, "execute", /*includeConstraintSql=*/true);
}

Result<bool> Statement::step() {
    const auto outcome = retrySqliteStep(stmt_, storage::sqlite_retry::metadataStatementPolicy());
    if (outcome.rc == SQLITE_ROW) {
        return true;
    }
    if (outcome.rc == SQLITE_DONE) {
        return false;
    }
    return formatStepFailure(stmt_, outcome.rc, "step", /*includeConstraintSql=*/false);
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
    const int size = sqlite3_column_bytes(stmt_, column);
    if (!text || size <= 0) {
        return "";
    }
    return std::string(text, static_cast<size_t>(size));
}

std::vector<std::byte> Statement::getBlob(int column) const {
    const void* blob = sqlite3_column_blob(stmt_, column);
    const int size = sqlite3_column_bytes(stmt_, column);
    if (!blob || size <= 0) {
        return {};
    }
    std::vector<std::byte> result(static_cast<size_t>(size));
    std::memcpy(result.data(), blob, static_cast<size_t>(size));
    return result;
}

bool Statement::isNull(int column) const {
    return sqlite3_column_type(stmt_, column) == SQLITE_NULL;
}

std::chrono::sys_seconds Statement::getTime(int column) const {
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
    return sqlite3_reset(stmt_) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to reset statement"};
}

Result<void> Statement::clearBindings() {
    if (!stmt_) {
        return Error{ErrorCode::DatabaseError, "Statement is null"};
    }
    return sqlite3_clear_bindings(stmt_) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to clear bindings"};
}

// -------------------- Database --------------------

Database::~Database() {
    trace_db_lifetime("dtor.begin", this, path_, db_, statementCache_.size(), SQLITE_OK,
                      countLiveStatements(db_));
    close();
    trace_db_lifetime("dtor.end", this, path_, db_, statementCache_.size());
}

Database::Database(Database&& other) noexcept
    : db_(std::exchange(other.db_, nullptr)), path_(std::move(other.path_)),
      inTransaction_(std::exchange(other.inTransaction_, false)),
      stmtBegin_(std::exchange(other.stmtBegin_, nullptr)),
      stmtBeginImmediate_(std::exchange(other.stmtBeginImmediate_, nullptr)),
      stmtCommit_(std::exchange(other.stmtCommit_, nullptr)),
      stmtRollback_(std::exchange(other.stmtRollback_, nullptr)),
      statementCache_(std::move(other.statementCache_)),
      cacheHits_(std::exchange(other.cacheHits_, 0)),
      cacheMisses_(std::exchange(other.cacheMisses_, 0)),
      uncachedPrepares_(std::exchange(other.uncachedPrepares_, 0)) {}

Database& Database::operator=(Database&& other) noexcept {
    if (this != &other) {
        close();
        db_ = std::exchange(other.db_, nullptr);
        path_ = std::move(other.path_);
        inTransaction_ = std::exchange(other.inTransaction_, false);
        stmtBegin_ = std::exchange(other.stmtBegin_, nullptr);
        stmtBeginImmediate_ = std::exchange(other.stmtBeginImmediate_, nullptr);
        stmtCommit_ = std::exchange(other.stmtCommit_, nullptr);
        stmtRollback_ = std::exchange(other.stmtRollback_, nullptr);
        statementCache_ = std::move(other.statementCache_);
        cacheHits_ = std::exchange(other.cacheHits_, 0);
        cacheMisses_ = std::exchange(other.cacheMisses_, 0);
        uncachedPrepares_ = std::exchange(other.uncachedPrepares_, 0);
    }
    return *this;
}

bool Database::configureProcessDefaults() noexcept {
    return storage::sqlite_retry::configureProcessDefaults();
}

Result<void> Database::open(const std::string& path, ConnectionMode mode) {
    (void)configureProcessDefaults();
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

    sqlite3* openedDb = nullptr;
    const int rc = sqlite3_open_v2(path.c_str(), &openedDb, flags, nullptr);
    if (rc != SQLITE_OK) {
        std::string error = openedDb ? sqlite3_errmsg(openedDb) : "Unknown error";
        if (openedDb) {
            sqlite3_close(openedDb);
        }
        return Error{ErrorCode::DatabaseError, "Failed to open database: " + error};
    }

    {
        std::lock_guard<std::mutex> lock(cacheMutex_);
        db_ = openedDb;
    }
    sqlite3_busy_timeout(db_, 5000);
    path_ = path;

    if (mode == ConnectionMode::ReadWrite || mode == ConnectionMode::Create) {
        if (auto wal = enableWAL(); !wal) {
            spdlog::warn("Database::open: WAL not enabled for '{}': {}", path_,
                         wal.error().message);
        }
    }

    trace_db_lifetime("open", this, path_, db_, statementCache_.size(), SQLITE_OK,
                      countLiveStatements(db_));
    return {};
}

void Database::finalizeTxStatements() noexcept {
    for (sqlite3_stmt** slot : {&stmtBegin_, &stmtBeginImmediate_, &stmtCommit_, &stmtRollback_}) {
        if (*slot) {
            sqlite3_finalize(*slot);
            *slot = nullptr;
        }
    }
}

Result<void> Database::executeCachedTx(sqlite3_stmt*& slot, const char* sql) {
    if (!slot) {
        const int rc = sqlite3_prepare_v2(db_, sql, -1, &slot, nullptr);
        if (rc != SQLITE_OK) {
            std::string error = sqlite3_errmsg(db_);
            slot = nullptr;
            spdlog::error("SQL tx prepare failed ({}): {}", error, sql);
            return make_sqlite_error(rc, "Failed to execute SQL: " + error);
        }
    }
    const int rc = sqlite3_step(slot);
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
                      countLiveStatements(db_));
    // Atomically publish db_ = nullptr and clear statementCache_ under cacheMutex_ so
    // concurrent returnToCache() calls cannot re-insert statements after close() begins.
    sqlite3* db = nullptr;
    {
        std::lock_guard<std::mutex> lock(cacheMutex_);
        db = std::exchange(db_, nullptr);
        statementCache_.clear();
    }
    finalizeTxStatements();
    if (db) {
        const int liveStatementsBeforeClose = countLiveStatements(db);
        const int rc = sqlite3_close_v2(db);
        if (rc != SQLITE_OK) {
            spdlog::warn("Database::close_v2 deferred/failed for '{}': {}", path_,
                         sqlite3_errstr(rc));
        }
        trace_db_lifetime("close.sqlite", this, path_, db, 0, rc, liveStatementsBeforeClose);
    }
    path_.clear();
    inTransaction_ = false;
    trace_db_lifetime("close.end", this, path_, db_, 0);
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

Result<CachedStatement> Database::prepareCached(std::string_view sql) {
    std::lock_guard<std::mutex> lock(cacheMutex_);
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }
    if (auto it = statementCache_.find(sql); it != statementCache_.end()) {
        cacheHits_++;
        auto node = statementCache_.extract(it);
        return CachedStatement(std::move(node.mapped()), this, std::move(node.key()));
    }
    cacheMisses_++;
    try {
        std::string sqlCopy(sql);
        Statement stmt(db_, sqlCopy);
        return CachedStatement(std::move(stmt), this, std::move(sqlCopy));
    } catch (const std::exception& e) {
        return make_sqlite_error(sqlite3_errcode(db_), e.what());
    }
}

void Database::returnToCache(std::string sql, Statement&& stmt) {
    if (!stmt.reset() || !stmt.clearBindings()) {
        return;
    }
    std::lock_guard<std::mutex> lock(cacheMutex_);
    if (!db_) {
        return; // Database is closing/closed; finalize statement immediately on exit.
    }
    if (statementCache_.size() >= kMaxCacheSize && !statementCache_.empty()) {
        statementCache_.erase(statementCache_.begin());
    }
    statementCache_.insert_or_assign(std::move(sql), std::move(stmt));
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
    if (sql == "BEGIN")
        return executeCachedTx(stmtBegin_, "BEGIN");
    if (sql == "BEGIN IMMEDIATE")
        return executeCachedTx(stmtBeginImmediate_, "BEGIN IMMEDIATE");
    if (sql == "COMMIT")
        return executeCachedTx(stmtCommit_, "COMMIT");
    if (sql == "ROLLBACK")
        return executeCachedTx(stmtRollback_, "ROLLBACK");

    char* errMsg = nullptr;
    const int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &errMsg);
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

Result<void> Database::beginTransaction(bool immediate) {
    if (inTransaction_) {
        return Error{ErrorCode::InvalidState, "Already in transaction"};
    }
    auto result = execute(immediate ? "BEGIN IMMEDIATE" : "BEGIN");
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
    inTransaction_ = false;
    return result;
}

int64_t Database::lastInsertRowId() const {
    return db_ ? sqlite3_last_insert_rowid(db_) : 0;
}

int Database::changes() const {
    return db_ ? sqlite3_changes(db_) : 0;
}

Result<bool> Database::tableExists(const std::string& table) {
    auto stmtResult =
        prepareCached("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?");
    if (!stmtResult)
        return stmtResult.error();
    auto stmt = std::move(stmtResult).value();
    if (auto bindResult = stmt->bind(1, table); !bindResult)
        return bindResult.error();
    if (auto stepResult = stmt->step(); !stepResult)
        return stepResult.error();
    return stmt->getInt(0) > 0;
}

Result<bool> Database::hasFTS5() {
    return sqlite3_compileoption_used("ENABLE_FTS5") == 1;
}

Result<void> Database::setBusyTimeout(std::chrono::milliseconds timeout) {
    if (!db_) {
        return Error{ErrorCode::InvalidState, "Database not open"};
    }
    return sqlite3_busy_timeout(db_, static_cast<int>(timeout.count())) == SQLITE_OK
               ? Result<void>{}
               : Error{ErrorCode::DatabaseError, "Failed to set busy timeout"};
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

} // namespace yams::metadata
