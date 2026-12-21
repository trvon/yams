#pragma once

#include <chrono>
#include <cstdio>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

#include <sqlite3.h>

namespace yams::storage::sqlite_retry {

struct BusyRetryPolicy {
    int maxRetries;
    std::chrono::milliseconds initialBackoff;
};

struct QueryRetryPolicy {
    int maxRetries;
    int baseDelayMs;
    int maxDelayMs;
};

inline constexpr BusyRetryPolicy metadataStatementPolicy() {
#if YAMS_LIBSQL_BACKEND
    return {2, std::chrono::milliseconds{5}};
#else
    return {3, std::chrono::milliseconds{10}};
#endif
}

inline constexpr QueryRetryPolicy metadataRepositoryQueryRetryPolicy(std::string_view route,
                                                                     std::string_view opTag) {
    if (route == "read") {
        return {3, 25, 500};
    }

    // Atomic document metadata updates are user-facing app writes: once the competing writer
    // clears, a few faster retry windows beat the default long sleeps and keep p95 lower.
    if (opTag.find("document_update") != std::string_view::npos) {
        return {7, 10, 200};
    }

    // Download metadata fan-out is already best-effort at the service layer: a lock should not
    // hold the whole request hostage when the download and content ingest already succeeded.
    if (opTag.find("download_metadata") != std::string_view::npos) {
        return {2, 5, 10};
    }

    return {5, 25, 500};
}

inline constexpr BusyRetryPolicy vectorWritePolicy() {
#if YAMS_LIBSQL_BACKEND
    return {3, std::chrono::milliseconds{5}};
#else
    return {5, std::chrono::milliseconds{10}};
#endif
}

inline constexpr const char* beginTransactionSql() noexcept {
#if YAMS_LIBSQL_BACKEND
    return "BEGIN";
#else
    return "BEGIN IMMEDIATE";
#endif
}

// Disable SQLite global allocator stats mutex prior to first sqlite3_initialize().
inline bool configureProcessDefaults() noexcept {
    static const bool applied = []() noexcept {
        return sqlite3_config(SQLITE_CONFIG_MEMSTATUS, 0) == SQLITE_OK;
    }();
    return applied;
}

inline int countLiveStatements(sqlite3* db) noexcept {
    if (!db) {
        return 0;
    }
    int count = 0;
    for (sqlite3_stmt* stmt = sqlite3_next_stmt(db, nullptr); stmt != nullptr;
         stmt = sqlite3_next_stmt(db, stmt)) {
        ++count;
    }
    return count;
}

inline void traceDbLifetime(bool enabled, const char* component, const char* event,
                            const void* self, std::string_view path, sqlite3* db,
                            int rc = SQLITE_OK, int liveStatements = -1,
                            std::optional<std::size_t> cacheSize = std::nullopt) noexcept {
    if (!enabled) {
        return;
    }
    if (cacheSize.has_value()) {
        std::fprintf(stderr, "[%s:%s] this=%p sqlite=%p rc=%d stmts=%d path=%.*s cache=%zu\n",
                     component, event, self, static_cast<void*>(db), rc, liveStatements,
                     static_cast<int>(path.size()), path.data(), *cacheSize);
    } else {
        std::fprintf(stderr, "[%s:%s] this=%p sqlite=%p rc=%d stmts=%d path=%.*s\n", component,
                     event, self, static_cast<void*>(db), rc, liveStatements,
                     static_cast<int>(path.size()), path.data());
    }
    std::fflush(stderr);
}

inline bool isBusyOrLocked(int rc) noexcept {
    return rc == SQLITE_BUSY || rc == SQLITE_LOCKED;
}

inline bool isBusyOrLockedMessage(std::string_view message) noexcept {
    return message.find("locked") != std::string_view::npos ||
           message.find("busy") != std::string_view::npos;
}

inline bool isTransientConstraintMessage(std::string_view message) noexcept {
    // FOREIGN KEY violations can be a transient race (a referenced row may not have
    // committed yet on a concurrent connection). UNIQUE / NOT NULL / CHECK / PRIMARY KEY
    // failures are deterministic and never succeed on retry.
    return message.find("FOREIGN KEY constraint failed") != std::string_view::npos;
}

inline bool canRetry(int rc, int attempt, BusyRetryPolicy policy) noexcept {
    return isBusyOrLocked(rc) && attempt + 1 < policy.maxRetries;
}

inline void sleepAndBackoff(std::chrono::milliseconds& backoff) {
    std::this_thread::sleep_for(backoff);
    backoff *= 2;
}

struct StepRetryOutcome {
    int rc{SQLITE_OK};
    bool exhausted{false};
};

// Unified sqlite3_step retry loop with reset + exponential backoff on SQLITE_BUSY/LOCKED.
inline StepRetryOutcome retrySqliteStep(sqlite3_stmt* stmt, BusyRetryPolicy policy) {
    auto backoff = policy.initialBackoff;
    int lastRc = SQLITE_BUSY;
    for (int attempt = 0; attempt < policy.maxRetries; ++attempt) {
        const int rc = sqlite3_step(stmt);
        if (rc == SQLITE_ROW || rc == SQLITE_DONE) {
            return {rc, false};
        }
        lastRc = rc;
        if (canRetry(rc, attempt, policy)) {
            sqlite3_reset(stmt);
            sleepAndBackoff(backoff);
            continue;
        }
        return {rc, isBusyOrLocked(rc)};
    }
    return {lastRc, true};
}

struct ExecRetryOutcome {
    int rc{SQLITE_OK};
    bool exhausted{false};
    int attempts{0};
    std::string error;
};

// Unified sqlite3_exec retry loop with exponential backoff on SQLITE_BUSY/LOCKED.
inline ExecRetryOutcome retrySqliteExec(sqlite3* db, const char* sql, BusyRetryPolicy policy) {
    auto backoff = policy.initialBackoff;
    ExecRetryOutcome out{};
    for (int attempt = 0; attempt < policy.maxRetries; ++attempt) {
        out.attempts = attempt + 1;
        char* errMsg = nullptr;
        const int rc = sqlite3_exec(db, sql, nullptr, nullptr, &errMsg);
        if (rc == SQLITE_OK) {
            out.rc = SQLITE_OK;
            out.exhausted = false;
            return out;
        }
        out.rc = rc;
        out.error = errMsg ? errMsg : sqlite3_errstr(rc);
        sqlite3_free(errMsg);
        if (canRetry(rc, attempt, policy)) {
            sleepAndBackoff(backoff);
            continue;
        }
        out.exhausted = isBusyOrLocked(rc);
        return out;
    }
    out.exhausted = true;
    return out;
}

} // namespace yams::storage::sqlite_retry
