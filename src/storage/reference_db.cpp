#include <sqlite3.h>
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/storage/reference_db.h>
#include <yams/storage/sqlite_retry.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <yams/core/thread_annotations.h>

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

struct Statement::CacheState {
    static constexpr std::size_t kMaxKeys = 64;
    static constexpr std::size_t kMaxStmtsPerKey = 4;

    struct Entry {
        std::string sql;
        uint64_t generation = 0;
        std::array<sqlite3_stmt*, kMaxStmtsPerKey> stmts{};
        std::size_t count = 0;
    };

    mutable std::mutex mutex;
    bool closed YAMS_GUARDED_BY(mutex) = false;
    uint64_t nextGeneration YAMS_GUARDED_BY(mutex) = 1;
    std::unordered_map<std::string, Entry> entries YAMS_GUARDED_BY(mutex);
};

Statement::Statement(sqlite3* db, const std::string& sql) : db_(db) {
    if (sql.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        throw std::runtime_error("Failed to prepare statement: SQL exceeds INT_MAX bytes");
    }
    if (sqlite3_prepare_v2(db, sql.c_str(), static_cast<int>(sql.size()), &stmt_, nullptr) !=
        SQLITE_OK) {
        throw std::runtime_error(
            fmt::format("Failed to prepare statement: {}", sqlite3_errmsg(db)));
    }
}

Statement::Statement(sqlite3* db, sqlite3_stmt* stmt, std::weak_ptr<CacheState> cacheState,
                     std::string cacheKey, uint64_t cacheGen) noexcept
    : stmt_(stmt), db_(db), cacheState_(std::move(cacheState)), cacheKey_(std::move(cacheKey)),
      cacheGen_(cacheGen) {}

void Statement::release() noexcept {
    sqlite3_stmt* s = std::exchange(stmt_, nullptr);
    if (!s) {
        return;
    }

    if (auto state = cacheState_.lock()) {
        if (sqlite3_reset(s) == SQLITE_OK && sqlite3_clear_bindings(s) == SQLITE_OK) {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (!state->closed) {
                auto it = state->entries.find(cacheKey_);
                if (it != state->entries.end() && it->second.generation == cacheGen_ &&
                    it->second.count < CacheState::kMaxStmtsPerKey) {
                    it->second.stmts[it->second.count++] = s;
                    return;
                }
            }
        }
    }

    sqlite3_finalize(s);
}

Statement::~Statement() {
    release();
}

Statement::Statement(Statement&& other) noexcept
    : stmt_(std::exchange(other.stmt_, nullptr)), db_(other.db_),
      cacheState_(std::move(other.cacheState_)), cacheKey_(std::move(other.cacheKey_)),
      cacheGen_(std::exchange(other.cacheGen_, 0)) {}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        release();
        stmt_ = std::exchange(other.stmt_, nullptr);
        db_ = other.db_;
        cacheState_ = std::move(other.cacheState_);
        cacheKey_ = std::move(other.cacheKey_);
        cacheGen_ = std::exchange(other.cacheGen_, 0);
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
    if (sqlite3_bind_text(stmt_, index, value.data(), static_cast<int>(value.size()),
                          SQLITE_TRANSIENT) != SQLITE_OK) {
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
    if (!text) {
        return {};
    }
    const int bytes = sqlite3_column_bytes(stmt_, col);
    return bytes > 0 ? std::string(text, static_cast<std::size_t>(bytes)) : std::string();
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

StatementCache::StatementCache(Database& db)
    : db_(db), state_(std::make_shared<Statement::CacheState>()) {}

StatementCache::~StatementCache() {
    clear();
}

Statement StatementCache::get(const std::string& key, const std::string& sql) {
    if (!db_.db_) {
        throw std::runtime_error("Database not initialized");
    }

    // Pre-copy key outside lock and before any sqlite3_stmt* checkout/prepare so moving it into
    // Statement is strictly noexcept and never leaks a handle on allocation failure.
    std::string keyCopy(key);
    std::string prepareSql;

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        auto it = state_->entries.find(keyCopy);
        if (it != state_->entries.end() && (sql.empty() || it->second.sql == sql)) {
            const uint64_t generation = it->second.generation;
            if (it->second.count > 0) {
                sqlite3_stmt* cached = it->second.stmts[--it->second.count];
                it->second.stmts[it->second.count] = nullptr;
                return Statement(db_.db_, cached, state_, std::move(keyCopy), generation);
            }
            prepareSql = it->second.sql;
        }
    }

    if (prepareSql.empty()) {
        if (sql.empty()) {
            throw std::runtime_error("Failed to prepare statement: empty SQL for uncached key");
        }
        prepareSql = sql;
    }

    if (prepareSql.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        throw std::runtime_error("Failed to prepare statement: SQL exceeds INT_MAX bytes");
    }

    sqlite3_stmt* rawStmt = nullptr;
    if (sqlite3_prepare_v2(db_.db_, prepareSql.c_str(), static_cast<int>(prepareSql.size()),
                           &rawStmt, nullptr) != SQLITE_OK ||
        rawStmt == nullptr) {
        if (rawStmt) {
            sqlite3_finalize(rawStmt);
        }
        throw std::runtime_error(
            fmt::format("Failed to prepare statement: {}", sqlite3_errmsg(db_.db_)));
    }

    using StmtPtr = std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)>;
    StmtPtr stmtGuard(rawStmt, &sqlite3_finalize);

    struct StaleBatch {
        std::array<sqlite3_stmt*, Statement::CacheState::kMaxStmtsPerKey> stmts{};
        std::size_t count = 0;
        ~StaleBatch() {
            for (std::size_t i = 0; i < count; ++i) {
                sqlite3_finalize(stmts[i]);
            }
        }
    } stale;

    uint64_t generation = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->closed = false;
        auto it = state_->entries.find(keyCopy);
        if (it != state_->entries.end()) {
            if (it->second.sql == prepareSql) {
                generation = it->second.generation;
            } else {
                stale.stmts = it->second.stmts;
                stale.count = it->second.count;
                it->second.stmts.fill(nullptr);
                it->second.count = 0;
                it->second.sql = std::move(prepareSql);
                generation = state_->nextGeneration++;
                it->second.generation = generation;
            }
        } else {
            if (state_->entries.size() >= Statement::CacheState::kMaxKeys &&
                !state_->entries.empty()) {
                auto victim = state_->entries.begin();
                stale.stmts = victim->second.stmts;
                stale.count = victim->second.count;
                state_->entries.erase(victim);
            }
            generation = state_->nextGeneration++;
            Statement::CacheState::Entry entry;
            entry.sql = std::move(prepareSql);
            entry.generation = generation;
            state_->entries.emplace(keyCopy, std::move(entry));
        }
    }

    return Statement(db_.db_, stmtGuard.release(), state_, std::move(keyCopy), generation);
}

void StatementCache::clear() {
    std::vector<sqlite3_stmt*> toFinalize;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->closed = true;
        toFinalize.reserve(state_->entries.size() * Statement::CacheState::kMaxStmtsPerKey);
        for (auto& [_, entry] : state_->entries) {
            for (std::size_t i = 0; i < entry.count; ++i) {
                toFinalize.push_back(entry.stmts[i]);
            }
            entry.count = 0;
        }
        state_->entries.clear();
    }
    for (sqlite3_stmt* s : toFinalize) {
        sqlite3_finalize(s);
    }
}

} // namespace yams::storage
