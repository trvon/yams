// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <string>
#include <vector>

#include <yams/metadata/metadata_repository.h>

#include "crud_ops.hpp"

namespace yams::metadata {

// Search history operations (refactored with YAMS_TRY - ADR-0004 Phase 2)
Result<int64_t> MetadataRepository::insertSearchHistory(const SearchHistoryEntry& entry) {
    return executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<SearchHistoryEntry> ops;
        return ops.insert(db, entry);
    });
}

void MetadataRepository::flushPendingSearchHistory() {
    std::lock_guard<std::mutex> flushLock(searchHistoryFlushMutex_);
    std::vector<SearchHistoryEntry> batch;
    std::size_t maxEntries = 0;
    {
        std::lock_guard<std::mutex> lock(searchHistoryMutex_);
        if (pendingSearchHistory_.empty()) {
            return;
        }
        batch.swap(pendingSearchHistory_);
        maxEntries = pendingSearchHistoryMaxEntries_;
        lastSearchHistoryFlush_ = std::chrono::steady_clock::now();
    }

    (void)executeBestEffortWrite<void>([&](Database& db) -> Result<void> {
        YAMS_TRY(db.execute("BEGIN IMMEDIATE"));
        int64_t lastInsertedId = 0;
        repository::CrudOps<SearchHistoryEntry> ops;
        for (const auto& entry : batch) {
            auto inserted = ops.insert(db, entry);
            if (!inserted) {
                (void)db.execute("ROLLBACK");
                return inserted.error();
            }
            lastInsertedId = inserted.value();
        }
        // Ids only grow, so everything at or below (newest - cap) is beyond the retention cap.
        if (maxEntries > 0 && lastInsertedId > 0 &&
            static_cast<std::uint64_t>(lastInsertedId) > maxEntries) {
            auto stmtRes = db.prepareCached("DELETE FROM search_history WHERE id <= ?");
            if (!stmtRes) {
                (void)db.execute("ROLLBACK");
                return stmtRes.error();
            }
            auto& stmt = stmtRes.value();
            auto bindRes = stmt->bind(1, lastInsertedId - static_cast<int64_t>(maxEntries));
            if (!bindRes) {
                (void)db.execute("ROLLBACK");
                return bindRes.error();
            }
            auto stepRes = stmt->step();
            if (!stepRes) {
                (void)db.execute("ROLLBACK");
                return stepRes.error();
            }
        }
        return db.execute("COMMIT");
    });
}

Result<void> MetadataRepository::recordSearchQuery(const SearchHistoryEntry& entry,
                                                   std::size_t maxEntries) {
    if (maxEntries == 0 || entry.query.empty()) {
        return Result<void>();
    }
    constexpr std::size_t kFlushBatchSize = 256;
    constexpr auto kFlushInterval = std::chrono::seconds(2);

    bool shouldFlush = false;
    {
        std::lock_guard<std::mutex> lock(searchHistoryMutex_);
        pendingSearchHistory_.push_back(entry);
        pendingSearchHistoryMaxEntries_ = maxEntries;
        if (pendingSearchHistory_.size() > maxEntries) {
            const auto excess = pendingSearchHistory_.size() - maxEntries;
            pendingSearchHistory_.erase(pendingSearchHistory_.begin(),
                                        pendingSearchHistory_.begin() +
                                            static_cast<std::ptrdiff_t>(excess));
        }
        const auto now = std::chrono::steady_clock::now();
        if (pendingSearchHistory_.size() >= kFlushBatchSize ||
            (now - lastSearchHistoryFlush_) >= kFlushInterval) {
            shouldFlush = true;
        }
    }
    if (shouldFlush) {
        flushPendingSearchHistory();
    }
    return Result<void>();
}

Result<std::vector<SearchHistoryEntry>> MetadataRepository::getRecentSearches(int limit) {
    flushPendingSearchHistory();
    return executeReadQuery<std::vector<SearchHistoryEntry>>(
        [&](Database& db) -> Result<std::vector<SearchHistoryEntry>> {
            repository::CrudOps<SearchHistoryEntry> ops;
            // Timestamps have one-second precision; the id breaks ties newest first.
            return ops.getAllOrdered(db, "query_time DESC, id DESC", limit);
        });
}

Result<int64_t> MetadataRepository::insertFeedbackEvent(const FeedbackEvent& event) {
    // Best-effort: feedback events are telemetry. If the DB is locked by concurrent
    // writes, drop the event rather than blocking the worker thread for 15+ seconds
    // in busy_timeout + retry loops, which causes system-wide starvation.
    return executeBestEffortWrite<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<FeedbackEvent> ops;
        return ops.insert(db, event);
    });
}

Result<std::vector<FeedbackEvent>>
MetadataRepository::getFeedbackEventsByTrace(const std::string& traceId, int limit) {
    return executeReadQuery<std::vector<FeedbackEvent>>(
        [&](Database& db) -> Result<std::vector<FeedbackEvent>> {
            repository::CrudOps<FeedbackEvent> ops;
            return ops.query(db, "trace_id = ? ORDER BY created_at DESC", traceId, limit);
        });
}

Result<std::vector<FeedbackEvent>> MetadataRepository::getRecentFeedbackEvents(int limit) {
    return executeReadQuery<std::vector<FeedbackEvent>>(
        [&](Database& db) -> Result<std::vector<FeedbackEvent>> {
            repository::CrudOps<FeedbackEvent> ops;
            return ops.getAllOrdered(db, "created_at DESC", limit);
        });
}

// Saved queries operations (refactored with YAMS_TRY - ADR-0004 Phase 2)
Result<int64_t> MetadataRepository::insertSavedQuery(const SavedQuery& query) {
    return executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<SavedQuery> ops;
        return ops.insert(db, query);
    });
}

Result<std::optional<SavedQuery>> MetadataRepository::getSavedQuery(int64_t id) {
    return executeReadQuery<std::optional<SavedQuery>>(
        [&](Database& db) -> Result<std::optional<SavedQuery>> {
            repository::CrudOps<SavedQuery> ops;
            return ops.getById(db, id);
        });
}

Result<std::vector<SavedQuery>> MetadataRepository::getAllSavedQueries() {
    return executeReadQuery<std::vector<SavedQuery>>(
        [&](Database& db) -> Result<std::vector<SavedQuery>> {
            repository::CrudOps<SavedQuery> ops;
            return ops.getAllOrdered(db, "use_count DESC, last_used DESC");
        });
}

Result<void> MetadataRepository::updateSavedQuery(const SavedQuery& query) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        repository::CrudOps<SavedQuery> ops;
        return ops.update(db, query);
    });
}

Result<void> MetadataRepository::deleteSavedQuery(int64_t id) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        repository::CrudOps<SavedQuery> ops;
        return ops.deleteById(db, id);
    });
}

// Full-text search operations
} // namespace yams::metadata
