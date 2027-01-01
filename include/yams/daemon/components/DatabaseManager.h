// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/cpp23_features.hpp>
#include <yams/core/thread_annotations.h>

#include <yams/core/types.h>
#include <yams/daemon/components/IComponent.h>

#include <atomic>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>

namespace yams::api {
class IContentStore;
} // namespace yams::api

namespace yams::metadata {
class Database;
class ConnectionPool;
class MetadataRepository;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::daemon {

struct StateComponent;

/**
 * @brief Manages metadata database lifecycle.
 *
 * Extracted from ServiceManager (PBI-088) to centralize database concerns.
 *
 * ## Responsibilities
 * - Database open/close with timeout handling
 * - Schema migration
 * - Connection pool management
 * - MetadataRepository lifecycle
 * - KnowledgeGraphStore lifecycle
 *
 * ## Thread Safety
 * - All operations are awaitable coroutines for async execution
 * - Accessors are thread-safe
 */
class DatabaseManager : public IComponent {
public:
    /**
     * @brief Dependency injection for DatabaseManager.
     */
    struct Dependencies {
        /// State component for readiness tracking
        StateComponent* state{nullptr};
    };

    explicit DatabaseManager(Dependencies deps);
    ~DatabaseManager() override;

    // IComponent interface
    const char* getName() const override { return "DatabaseManager"; }
    Result<void> initialize() override;
    void shutdown() override;

    /**
     * @brief Initialize write + optional read-only connection pools and MetadataRepository.
     *
     * Should be called after the database is open and migrations are complete.
     *
     * @param dbPath Path to database file
     * @return true if initialization succeeded
     */
    bool initializePools(const std::filesystem::path& dbPath);

    // NOTE: initializeRepositories() was removed (orphaned). Pools + repo init is unified
    // in initializePools() which is called by ServiceManager after DB open/migrate.

    // Accessors
    std::shared_ptr<metadata::Database> getDatabase() const {
        return database_.load(std::memory_order_acquire);
    }
    std::shared_ptr<metadata::ConnectionPool> getConnectionPool() const {
        std::lock_guard<std::mutex> lk(poolMutex_);
        return connectionPool_;
    }
    std::shared_ptr<metadata::ConnectionPool> getReadConnectionPool() const {
        std::lock_guard<std::mutex> lk(poolMutex_);
        return readConnectionPool_;
    }
    std::shared_ptr<metadata::MetadataRepository> getMetadataRepo() const {
        return metadataRepo_.load(std::memory_order_acquire);
    }
    std::shared_ptr<metadata::KnowledgeGraphStore> getKgStore() const {
        return kgStore_.load(std::memory_order_acquire);
    }

    /**
     * @brief Publish a ServiceManager-constructed KG store into DatabaseManager.
     * Used when ServiceManager initialization creates the KG store from the
     * shared write pool (outside initializeRepositories/initializePools).
     */
    void setKgStore(std::shared_ptr<metadata::KnowledgeGraphStore> store) {
        kgStore_.store(std::move(store), std::memory_order_release);
    }

    void setMetadataRepo(std::shared_ptr<metadata::MetadataRepository> repo) {
        metadataRepo_.store(std::move(repo), std::memory_order_release);
    }

    /**
     * @brief Adopt an already-open Database handle.
     *
     * ServiceManager currently opens the database directly (Phase 6a was
     * partial). Publishing the handle here lets initializePools() satisfy
     * its "database open" precondition so the MetadataRepository gets
     * constructed.
     */
    void setDatabase(std::shared_ptr<metadata::Database> database) {
        database_.store(std::move(database), std::memory_order_release);
    }

    /** Allow clean shutdown to publish a reusable startup-integrity stamp. */
    void setIntegrityStampEligible(bool eligible) {
        integrityStampEligible_.store(eligible, std::memory_order_release);
    }

    /**
     * @brief Store the content store shared_ptr (atomic release).
     */
    void setContentStore(std::shared_ptr<api::IContentStore> store) {
        contentStore_.store(std::move(store), std::memory_order_release);
    }

    /**
     * @brief Load the content store shared_ptr (atomic acquire).
     */
    std::shared_ptr<api::IContentStore> getContentStore() const {
        return contentStore_.load(std::memory_order_acquire);
    }

    /**
     * @brief Set the content store initialization error diagnostic.
     */
    void setContentStoreError(std::string err) {
        std::lock_guard<std::mutex> lk(contentStoreErrorMutex_);
        contentStoreError_ = std::move(err);
    }

    /**
     * @brief Read the content store initialization error diagnostic.
     */
    std::string getContentStoreError() const {
        std::lock_guard<std::mutex> lk(contentStoreErrorMutex_);
        return contentStoreError_;
    }

    /**
     * @brief Interrupt blocked connection-pool acquires during shutdown.
     *
     * Safe to call multiple times. Existing leased connections are left alone;
     * only pending/future acquire() calls fail fast.
     */
    void interruptPendingConnectionAcquiresForShutdown();

    /**
     * @brief Interrupt statements running on leased metadata connections during shutdown.
     *
     * Calls sqlite3_interrupt on every connection currently leased from the read and write pools
     * so in-flight request handlers return before the WorkCoordinator join budget expires. Safe to
     * call repeatedly; SQLite clears an interrupt on a connection that is between statements.
     *
     * @return number of leased connections interrupted
     */
    std::size_t interruptActiveConnectionsForShutdown();

    /**
     * @brief Check if database is ready for queries.
     */
    bool isReady() const { return getDatabase() != nullptr && getMetadataRepo() != nullptr; }

    /**
     * @brief Database operation statistics.
     */
    struct Stats {
        std::atomic<uint64_t> openDurationMs{0};
        std::atomic<uint64_t> migrationDurationMs{0};
        std::atomic<uint64_t> openErrors{0};
        std::atomic<uint64_t> migrationErrors{0};
        std::atomic<uint64_t> connectionPoolSize{0};
        std::atomic<uint64_t> activeConnections{0};
        std::atomic<uint64_t> repositoryInitErrors{0};
    };

    /**
     * @brief Get database statistics.
     */
    const Stats& getStats() const { return stats_; }

private:
    Dependencies deps_;

    yams::features::AtomicSharedPtr<metadata::Database> database_;
    mutable std::mutex poolMutex_;
    std::shared_ptr<metadata::ConnectionPool> connectionPool_ YAMS_GUARDED_BY(poolMutex_);
    std::shared_ptr<metadata::ConnectionPool> readConnectionPool_ YAMS_GUARDED_BY(poolMutex_);
    yams::features::AtomicSharedPtr<metadata::MetadataRepository> metadataRepo_;
    yams::features::AtomicSharedPtr<metadata::KnowledgeGraphStore> kgStore_;

    yams::features::AtomicSharedPtr<api::IContentStore> contentStore_;
    mutable std::mutex contentStoreErrorMutex_;
    std::string contentStoreError_ YAMS_GUARDED_BY(contentStoreErrorMutex_);

    std::filesystem::path dbPath_;
    std::atomic<bool> integrityStampEligible_{false};

    mutable Stats stats_;
};

} // namespace yams::daemon
