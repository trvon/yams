#pragma once

#include <sqlite3.h>
#include <chrono>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>
#include <yams/common/transparent_hash.h>
#include <yams/core/types.h>

namespace yams::metadata {

/**
 * @brief Database error codes
 */
enum class DatabaseError {
    ConnectionFailed,
    QueryFailed,
    TransactionFailed,
    MigrationFailed,
    Busy,
    Locked,
    Corrupt,
    NotFound,
    ConstraintViolation,
    TypeMismatch,
    Unknown
};

/**
 * @brief Database connection mode
 */
enum class ConnectionMode {
    ReadWrite, ///< Read-write mode (default)
    ReadOnly,  ///< Read-only mode
    Memory,    ///< In-memory database
    Create     ///< Create if not exists
};

/**
 * @brief SQLite statement wrapper with RAII
 */
class Statement {
public:
    Statement() = default;
    Statement(sqlite3* db, const std::string& sql);
    ~Statement();

    // Move-only
    Statement(Statement&& other) noexcept;
    Statement& operator=(Statement&& other) noexcept;
    Statement(const Statement&) = delete;
    Statement& operator=(const Statement&) = delete;

    /**
     * @brief Bind parameters to statement
     */
    Result<void> bind(int index, std::nullptr_t);
    Result<void> bind(int index, int value);
    Result<void> bind(int index, int64_t value);
    Result<void> bind(int index, float value);
    Result<void> bind(int index, double value);
    Result<void> bind(int index, const std::string& value);
    Result<void> bind(int index, std::string_view value);
    Result<void> bind(int index, std::span<const std::byte> blob);
    // C++20 chrono support (seconds precision)
    Result<void> bind(int index, std::chrono::sys_seconds tp);
    Result<void> bind(int index, const char* value) {
        if (value == nullptr) {
            return bind(index, std::nullptr_t{});
        }
        return bind(index, std::string_view{value});
    }

    /**
     * @brief Bind multiple parameters using variadic templates
     */
    template <typename... Args> Result<void> bindAll(Args&&... args) {
        return bindHelper(1, std::forward<Args>(args)...);
    }

    /**
     * @brief Execute statement (for non-SELECT queries)
     */
    Result<void> execute();

    /**
     * @brief Step through results (for SELECT queries)
     * @return true if row available, false if done
     */
    Result<bool> step();

    /**
     * @brief Get column values
     */
    int getInt(int column) const;
    int64_t getInt64(int column) const;
    double getDouble(int column) const;
    std::string getString(int column) const;
    std::vector<std::byte> getBlob(int column) const;
    bool isNull(int column) const;
    // C++20 chrono support (seconds precision)
    std::chrono::sys_seconds getTime(int column) const;

    /**
     * @brief Get column count
     */
    int columnCount() const;

    /**
     * @brief Get column name
     */
    std::string columnName(int column) const;

    /**
     * @brief Reset statement for reuse
     */
    Result<void> reset();

    /**
     * @brief Clear all bindings
     */
    Result<void> clearBindings();

private:
    sqlite3_stmt* stmt_ = nullptr;

    template <typename T> Result<void> bindOne(int index, T&& value) {
        using Decayed = std::remove_cvref_t<T>;
        if constexpr (std::is_enum_v<Decayed>) {
            using Underlying = std::underlying_type_t<Decayed>;
            return bindOne(index, static_cast<Underlying>(value));
        } else if constexpr (std::is_integral_v<Decayed> && !std::is_same_v<Decayed, bool> &&
                             !std::is_same_v<Decayed, int> && !std::is_same_v<Decayed, int64_t>) {
            if constexpr (std::is_signed_v<Decayed>) {
                if constexpr (sizeof(Decayed) <= sizeof(int)) {
                    return bind(index, static_cast<int>(value));
                } else {
                    return bind(index, static_cast<int64_t>(value));
                }
            } else {
                if constexpr (sizeof(Decayed) < sizeof(int)) {
                    return bind(index, static_cast<int>(value));
                } else {
                    using Unsigned64 = std::make_unsigned_t<int64_t>;
                    const auto unsignedValue = static_cast<Unsigned64>(value);
                    if (unsignedValue >
                        static_cast<Unsigned64>(std::numeric_limits<int64_t>::max())) {
                        return Error{ErrorCode::InvalidArgument,
                                     "Unsigned integer too large to bind as SQLite INTEGER"};
                    }
                    return bind(index, static_cast<int64_t>(value));
                }
            }
        } else {
            return bind(index, std::forward<T>(value));
        }
    }

    template <typename T, typename... Rest>
    Result<void> bindHelper(int index, T&& value, Rest&&... rest) {
        auto result = bindOne(index, std::forward<T>(value));
        if (!result)
            return result;
        if constexpr (sizeof...(rest) > 0) {
            return bindHelper(index + 1, std::forward<Rest>(rest)...);
        }
        return {};
    }

    Result<void> bindHelper(int) { return {}; }
};

class Database;

/**
 * @brief RAII wrapper for cached statement access
 *
 * Returns the statement to the cache on destruction (reset + clear bindings).
 * If the statement was invalidated or an error occurred, it won't be returned.
 */
class CachedStatement {
public:
    CachedStatement() = default;
    CachedStatement(Statement&& stmt, Database* owner, std::string sql) noexcept
        : stmt_(std::move(stmt)), owner_(owner), sql_(std::move(sql)) {}
    ~CachedStatement();

    // Move-only
    CachedStatement(CachedStatement&& other) noexcept
        : stmt_(std::move(other.stmt_)), owner_(std::exchange(other.owner_, nullptr)),
          sql_(std::move(other.sql_)) {}
    CachedStatement& operator=(CachedStatement&& other) noexcept;
    CachedStatement(const CachedStatement&) = delete;
    CachedStatement& operator=(const CachedStatement&) = delete;

    Statement* operator->() { return &stmt_; }
    const Statement* operator->() const { return &stmt_; }
    Statement& operator*() { return stmt_; }
    const Statement& operator*() const { return stmt_; }

    /**
     * @brief Release ownership - statement won't be returned to cache
     */
    Statement release() {
        owner_ = nullptr;
        sql_.clear();
        return std::move(stmt_);
    }

private:
    Statement stmt_;
    Database* owner_ = nullptr;
    std::string sql_;
};

/**
 * @brief Database connection wrapper
 */
class Database {
public:
    Database() = default;
    ~Database();

    // Move-only
    Database(Database&& other) noexcept;
    Database& operator=(Database&& other) noexcept;
    Database(const Database&) = delete;
    Database& operator=(const Database&) = delete;

    /**
     * @brief Open database connection
     */
    Result<void> open(const std::string& path, ConnectionMode mode = ConnectionMode::ReadWrite);

    /**
     * @brief Close database connection
     */
    void close();

    /**
     * @brief Check if database is open
     */
    [[nodiscard]] bool isOpen() const { return db_ != nullptr; }

    /**
     * @brief Prepare SQL statement (creates new statement each time)
     */
    Result<Statement> prepare(const std::string& sql);

    /**
     * @brief Get or create a cached prepared statement
     *
     * This is the preferred method for hot paths. The returned CachedStatement
     * automatically returns the statement to the cache when destroyed.
     * Use reset() and clearBindings() are called automatically on return.
     *
     * @param sql The SQL query string (used as cache key)
     * @return CachedStatement wrapper that returns to cache on destruction
     */
    Result<CachedStatement> prepareCached(const std::string& sql);

    /**
     * @brief Clear the statement cache
     *
     * Call this after schema changes or when cache should be invalidated.
     */
    void clearStatementCache();

    /**
     * @brief Get statement cache statistics
     */
    struct CacheStats {
        size_t hits{0};
        size_t misses{0};
        size_t currentSize{0};
        size_t maxSize{0};
        // Statements compiled through prepare(), bypassing the cache. A hot path that
        // re-prepares fixed SQL shows up here; tests pin it to zero after warm-up.
        size_t uncachedPrepares{0};
    };
    [[nodiscard]] CacheStats getStatementCacheStats() const;

    /**
     * @brief Execute SQL directly (for non-SELECT queries)
     */
    Result<void> execute(const std::string& sql);

    /**
     * @brief Run PRAGMA quick_check; fails if SQLite reports corruption.
     * Lock waits use a 10s busy timeout; this does NOT bound scan duration.
     * Suitable for pre-flight before migrations. Transient SQLite lock/busy failures
     * return ErrorCode::ResourceBusy and must not be treated as corruption;
     * corruption reported via quick_check rows or SQLITE_CORRUPT/NOTADB returns
     * ErrorCode::CorruptedData. On read-only connections, FTS5 inverted-index
     * validation cannot run and those rows alone are treated as success.
     */
    Result<void> checkIntegrity();
    // Exclusive connection use required. Temporarily owns the connection's progress
    // handler (no other progress handler may be installed by the caller); the
    // predicate must not access this connection. Interruption is not
    // evidence of corruption. The handler is removed before this call returns.
    Result<void> checkIntegrity(const std::function<bool()>& shouldCancel);

    /**
     * @brief Run full PRAGMA integrity_check (including index-to-table consistency).
     * Same error classification and cancellation semantics as checkIntegrity().
     */
    Result<void> checkFullIntegrity();
    Result<void> checkFullIntegrity(const std::function<bool()>& shouldCancel);

    /**
     * @brief Begin transaction
     */
    Result<void> beginTransaction();

    /**
     * @brief Commit transaction
     */
    Result<void> commit();

    /**
     * @brief Rollback transaction
     */
    Result<void> rollback();

    [[nodiscard]] bool inTransaction() const { return inTransaction_; }

    /**
     * @brief Execute within transaction
     */
    template <typename Func> Result<void> transaction(Func&& func) {
        auto beginResult = beginTransaction();
        if (!beginResult)
            return beginResult;

        try {
            auto result = func();
            if (!result) {
                rollback();
                return result;
            }
            return commit();
        } catch (...) {
            rollback();
            throw;
        }
    }

    /**
     * @brief Get last insert row ID
     */
    int64_t lastInsertRowId() const;

    /**
     * @brief Get number of rows affected by last query
     */
    int changes() const;

    /**
     * @brief Check if a table exists
     */
    Result<bool> tableExists(const std::string& table);

    /**
     * @brief Check if FTS5 is available
     */
    Result<bool> hasFTS5();

    /**
     * @brief Set busy timeout
     */
    Result<void> setBusyTimeout(std::chrono::milliseconds timeout);

    /**
     * @brief Enable WAL mode
     */
    Result<void> enableWAL();

    /**
     * @brief Optimize database
     */
    Result<void> optimize();

    /**
     * @brief Get SQLite version
     */
    static std::string version();

    /**
     * @brief Get database path
     */
    [[nodiscard]] const std::string& path() const { return path_; }

    /**
     * @brief Get raw SQLite handle for low-level operations
     * @warning Use with care - caller must ensure handle remains valid
     */
    [[nodiscard]] sqlite3* rawHandle() const { return db_; }

    /**
     * @brief Abort the statement currently running on this connection (sqlite3_interrupt).
     *
     * Safe to call from another thread while the connection stays open; the running statement
     * fails with SQLITE_INTERRUPT. An interrupt that arrives while no statement is active is
     * cleared by SQLite when the next statement starts.
     */
    void interrupt() noexcept;

private:
    sqlite3* db_ = nullptr;
    std::string path_;
    bool inTransaction_ = false;
    sqlite3_stmt* stmtBegin_ = nullptr;
    sqlite3_stmt* stmtBeginImmediate_ = nullptr;
    sqlite3_stmt* stmtCommit_ = nullptr;
    sqlite3_stmt* stmtRollback_ = nullptr;

    Result<void> executeCachedTx(sqlite3_stmt*& slot, const char* sql);
    void finalizeTxStatements() noexcept;

    // Statement cache for prepared statement reuse
    // Key: SQL string, Value: prepared Statement ready for reuse
    // Protected by cacheMutex_ for thread-safety (CachedStatement destructor may be
    // called from different threads when statements outlive their connection's scope)
    friend class CachedStatement;
    mutable std::mutex cacheMutex_;
    yams::common::StringHashMap<Statement> statementCache_;
    mutable size_t cacheHits_{0};
    mutable size_t cacheMisses_{0};
    mutable size_t uncachedPrepares_{0};
    // 90 cached call sites share a connection when KG and repository work interleave; a
    // small bound with first-found eviction would thrash them against each other.
    static constexpr size_t kMaxCacheSize = 128;

    /**
     * @brief Return a statement to the cache after use
     */
    void returnToCache(std::string sql, Statement&& stmt);
};

inline CachedStatement::~CachedStatement() {
    if (owner_ != nullptr && stmt_.columnCount() >= 0) { // Check if stmt is valid
        owner_->returnToCache(std::move(sql_), std::move(stmt_));
    }
}

inline CachedStatement& CachedStatement::operator=(CachedStatement&& other) noexcept {
    if (this != &other) {
        if (owner_ != nullptr && stmt_.columnCount() >= 0) {
            owner_->returnToCache(std::move(sql_), std::move(stmt_));
        }
        stmt_ = std::move(other.stmt_);
        owner_ = std::exchange(other.owner_, nullptr);
        sql_ = std::move(other.sql_);
    }
    return *this;
}

/**
 * @brief Query builder for constructing SQL queries
 */
class QueryBuilder {
public:
    QueryBuilder() = default;

    // SELECT
    QueryBuilder& select(const std::vector<std::string>& columns = {});
    QueryBuilder& from(const std::string& table);
    QueryBuilder& where(const std::string& condition);
    QueryBuilder& andWhere(const std::string& condition);
    QueryBuilder& join(const std::string& table, const std::string& on);
    QueryBuilder& orderBy(const std::string& column, bool ascending = true);
    QueryBuilder& limit(int limit);
    QueryBuilder& offset(int offset);
    QueryBuilder& groupBy(const std::string& column);
    QueryBuilder& having(const std::string& condition);

    // INSERT
    QueryBuilder& insertInto(const std::string& table);
    QueryBuilder& values(const std::vector<std::string>& columns);

    // UPDATE
    QueryBuilder& update(const std::string& table);
    QueryBuilder& set(const std::string& column, const std::string& placeholder = "?");

    // Build final SQL
    [[nodiscard]] std::string build() const;

    // Reset builder
    void reset();

private:
    enum class QueryType { None, Select, Insert, Update, Delete };

    QueryType type_ = QueryType::None;
    std::string table_;
    std::vector<std::string> selectColumns_;
    std::vector<std::string> insertColumns_;
    std::vector<std::pair<std::string, std::string>> setClauses_;
    std::vector<std::string> whereClauses_;
    std::vector<std::string> joinClauses_;
    std::string groupByClause_;
    std::string havingClause_;
    std::string orderByClause_;
    int limit_ = -1;
    int offset_ = -1;
};

#if defined(YAMS_TESTING)
bool testing_isTransientIntegrityCheckMessage(std::string_view message);
#endif

} // namespace yams::metadata
