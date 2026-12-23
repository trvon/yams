#include <sqlite3.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <sstream>
#include <unordered_set>
#include <yams/metadata/database.h>
#include <yams/metadata/migration.h>
#include <yams/metadata/path_utils.h>

#include "repository/content_codec.hpp"

namespace yams::metadata {

// MigrationManager implementation
MigrationManager::MigrationManager(Database& db) : db_(db) {}

Result<void> MigrationManager::initialize() {
    return createMigrationTables();
}

void MigrationManager::registerMigration(Migration migration) {
    migrations_[migration.version] = std::move(migration);
}

void MigrationManager::registerMigrations(std::vector<Migration> migrations) {
    for (auto& migration : migrations) {
        registerMigration(std::move(migration));
    }
}

Result<int> MigrationManager::getCurrentVersion() {
    auto stmtResult = db_.prepare("SELECT MAX(version) FROM migration_history WHERE success = 1");
    if (!stmtResult)
        return stmtResult.error();

    Statement stmt = std::move(stmtResult).value();
    auto stepResult = stmt.step();
    if (!stepResult)
        return stepResult.error();

    if (stepResult.value() && !stmt.isNull(0)) {
        return stmt.getInt(0);
    }

    return 0; // No migrations applied yet
}

int MigrationManager::getLatestVersion() const {
    if (migrations_.empty())
        return 0;
    return migrations_.rbegin()->first;
}

Result<bool> MigrationManager::needsMigration() {
    auto currentResult = getCurrentVersion();
    if (!currentResult)
        return currentResult.error();

    return currentResult.value() < getLatestVersion();
}

Result<void> MigrationManager::migrate() {
    auto currentResult = getCurrentVersion();
    if (!currentResult)
        return currentResult.error();

    const int latestVersion = getLatestVersion();
    if (currentResult.value() > latestVersion) {
        return Error{ErrorCode::InvalidState,
                     "Database schema version " + std::to_string(currentResult.value()) +
                         " is newer than the latest version known to this binary (" +
                         std::to_string(latestVersion) +
                         "); refusing implicit rollback. Upgrade yams or use migrateTo() "
                         "explicitly."};
    }
    return migrateTo(latestVersion);
}

Result<void> MigrationManager::migrateTo(int targetVersion) {
    auto currentResult = getCurrentVersion();
    if (!currentResult)
        return currentResult.error();

    int currentVersion = currentResult.value();

    if (currentVersion == targetVersion) {
        spdlog::debug("Already at version {}", targetVersion);
        return {};
    }

    if (currentVersion > targetVersion) {
        return rollbackTo(targetVersion);
    }

    // Apply migrations in order
    int totalMigrations = 0;
    for (const auto& [version, _] : migrations_) {
        if (version > currentVersion && version <= targetVersion) {
            totalMigrations++;
        }
    }

    int appliedMigrations = 0;

    for (const auto& [version, migration] : migrations_) {
        if (version > currentVersion && version <= targetVersion) {
            spdlog::debug("Applying migration {} '{}' ({}/{})", version, migration.name,
                          ++appliedMigrations, totalMigrations);

            if (progressCallback_) {
                progressCallback_(appliedMigrations, totalMigrations, migration.name);
            }

            if (auto result = applyMigration(migration); !result) {
                // Another process may have applied it while this one was trying.
                if (auto stored = getCurrentVersion(); !stored || stored.value() < version) {
                    return result;
                }
            }

            currentVersion = version;
        }
    }

    spdlog::debug("Migration complete. Now at version {}", currentVersion);
    return {};
}

Result<void> MigrationManager::rollbackTo(int targetVersion) {
    auto currentResult = getCurrentVersion();
    if (!currentResult)
        return currentResult.error();

    int currentVersion = currentResult.value();

    if (currentVersion <= targetVersion) {
        return Error{ErrorCode::InvalidData, "Cannot rollback to a higher version"};
    }

    // Rollback migrations in reverse order
    auto it = migrations_.rbegin();
    while (it != migrations_.rend() && it->first > targetVersion) {
        if (it->first <= currentVersion) {
            spdlog::debug("Rolling back migration {} '{}'", it->first, it->second.name);

            auto start = std::chrono::steady_clock::now();

            auto result = rollbackMigration(it->second);

            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start);

            if (!result) {
                auto recordResult = recordMigration(-it->first, "Rollback: " + it->second.name,
                                                    duration, false, result.error().message);
                if (!recordResult) {
                    spdlog::error("Failed to record rollback failure for version {}: {}", it->first,
                                  recordResult.error().message);
                }
                return result;
            }

            auto recordResult =
                recordMigration(-it->first, "Rollback: " + it->second.name, duration, true);
            if (!recordResult)
                return recordResult;

            auto clearStmt = db_.prepare("DELETE FROM migration_history WHERE version = ?");
            if (!clearStmt)
                return clearStmt.error();
            auto clearBind = clearStmt.value().bind(1, it->first);
            if (!clearBind)
                return clearBind;
            auto clearExec = clearStmt.value().execute();
            if (!clearExec)
                return clearExec;
        }
        ++it;
    }

    spdlog::debug("Rollback complete. Now at version {}", targetVersion);
    return {};
}

Result<std::vector<MigrationHistory>> MigrationManager::getHistory() {
    auto stmtResult = db_.prepare("SELECT version, name, applied_at, duration_ms, success, error "
                                  "FROM migration_history ORDER BY applied_at DESC");
    if (!stmtResult)
        return stmtResult.error();

    Statement stmt = std::move(stmtResult).value();
    std::vector<MigrationHistory> history;

    while (true) {
        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();
        if (!stepResult.value())
            break;

        MigrationHistory entry;
        entry.version = stmt.getInt(0);
        entry.name = stmt.getString(1);
        entry.appliedAt =
            std::chrono::system_clock::time_point(std::chrono::seconds(stmt.getInt64(2)));
        entry.duration = std::chrono::milliseconds(stmt.getInt64(3));
        entry.success = stmt.getInt(4) != 0;
        entry.error = stmt.getString(5);

        history.push_back(entry);
    }

    return history;
}

std::string MigrationManager::describePendingFailure() {
    auto current = getCurrentVersion();
    auto history = getHistory();
    if (!current || !history) {
        return {};
    }
    const MigrationHistory* failed = nullptr;
    for (const auto& entry : history.value()) {
        if (!entry.success && entry.version > current.value() &&
            (failed == nullptr || entry.version < failed->version)) {
            failed = &entry;
        }
    }
    if (failed == nullptr) {
        return {};
    }
    std::string text = "migration " + std::to_string(failed->version) + " (" + failed->name +
                       ") failed: " + failed->error;
    // sqlite3_errstr(SQLITE_TOOBIG). A value past SQLITE_LIMIT_LENGTH cannot be read, so any
    // migration that rebuilds an index over that column stops on it.
    if (failed->error.find("string or blob too big") != std::string::npos) {
        text += ". A stored value larger than SQLite's length limit (usually a knowledge-graph "
                "property) blocks this migration; back up yams.db and see \"Metadata migration "
                "failed\" in docs/guide.md";
    }
    return text;
}

Result<void> MigrationManager::verifyIntegrity() {
    auto result = db_.checkIntegrity();
    if (!result)
        return result;

    // Verify FTS5 tables if present
    auto ftsCheck = db_.tableExists("documents_fts");
    if (ftsCheck && ftsCheck.value()) {
        auto ftsResult =
            db_.execute("INSERT INTO documents_fts(documents_fts) VALUES('integrity-check')");
        if (!ftsResult) {
            return Error{ErrorCode::DatabaseError, "FTS5 integrity check failed"};
        }
    }

    return {};
}

void MigrationManager::setProgressCallback(ProgressCallback callback) {
    progressCallback_ = std::move(callback);
}

Result<void> MigrationManager::applyMigration(const Migration& migration) {
    const auto start = std::chrono::steady_clock::now();
    const auto elapsed = [&] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
    };
    auto run = [&]() -> Result<void> {
        // Read again under the write lock: another process may have opened the same store.
        auto stored = getCurrentVersion();
        if (!stored) {
            return stored.error();
        }
        if (stored.value() >= migration.version) {
            return {};
        }
        if (!migration.upSQL.empty()) {
            auto result = db_.execute(migration.upSQL);
            if (!result) {
                return result;
            }
        }
        if (migration.upFunc) {
            auto result = migration.upFunc(db_);
            if (!result) {
                return result;
            }
        }
        if (migration.upSQL.empty() && !migration.upFunc) {
            return Error{ErrorCode::InvalidData, "Migration has no up function or SQL"};
        }
        return recordMigration(migration.version, migration.name, elapsed(), true);
    };

    auto result = migration.wrapInTransaction ? db_.transaction(run, /*immediate=*/true) : run();
    if (!result) {
        auto recordResult = recordMigration(migration.version, migration.name, elapsed(), false,
                                            result.error().message);
        if (!recordResult) {
            spdlog::error("Failed to record migration failure for version {}: {}",
                          migration.version, recordResult.error().message);
        }
    }
    return result;
}

Result<void> MigrationManager::rollbackMigration(const Migration& migration) {
    auto run = [&]() -> Result<void> {
        if (migration.downFunc) {
            auto result = migration.downFunc(db_);
            if (!result) {
                return result;
            }
        }
        if (!migration.downSQL.empty()) {
            auto result = db_.execute(migration.downSQL);
            if (!result) {
                return result;
            }
        }
        if (migration.downSQL.empty() && !migration.downFunc) {
            return Error{ErrorCode::InvalidData, "Migration has no down function or SQL"};
        }
        return {};
    };

    if (migration.wrapInTransaction) {
        return db_.transaction(run);
    }

    return run();
}

Result<void> MigrationManager::recordMigration(int version, const std::string& name,
                                               std::chrono::milliseconds duration, bool success,
                                               const std::string& error) {
    auto stmtResult = db_.prepare(
        "INSERT INTO migration_history (version, name, applied_at, duration_ms, success, error) "
        "VALUES (?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(version) DO UPDATE SET "
        " name=excluded.name, applied_at=excluded.applied_at, duration_ms=excluded.duration_ms,"
        " success=excluded.success, error=excluded.error "
        // A failure never replaces another process's success.
        "WHERE excluded.success = 1 OR migration_history.success = 0");
    if (!stmtResult)
        return stmtResult.error();

    Statement stmt = std::move(stmtResult).value();
    auto now = std::chrono::system_clock::now().time_since_epoch();
    auto seconds = std::chrono::duration_cast<std::chrono::seconds>(now).count();

    auto bindResult = stmt.bindAll(version, name, static_cast<int64_t>(seconds),
                                   static_cast<int64_t>(duration.count()), success ? 1 : 0, error);
    if (!bindResult)
        return bindResult;

    return stmt.execute();
}

Result<void> MigrationManager::createMigrationTables() {
    return db_.execute(R"(
        CREATE TABLE IF NOT EXISTS migration_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            version INTEGER NOT NULL,
            name TEXT NOT NULL,
            applied_at INTEGER NOT NULL,
            duration_ms INTEGER NOT NULL,
            success INTEGER NOT NULL,
            error TEXT,
            UNIQUE(version)
        )
    )");
}

// YamsMetadataMigrations implementation
std::vector<Migration> YamsMetadataMigrations::getAllMigrations() {
    return {createInitialSchema(),
            createFTS5Tables(),
            createMetadataIndexes(),
            createRelationshipTables(),
            createSearchTables(),
            createCollectionIndexes(),
            createKnowledgeGraphSchema(),
            createBinarySignatureSchema(),
            createVectorSearchSchema(),
            upgradeFTS5Tokenization(),
            createTreeSnapshotsSchema(),
            createTreeDiffsSchema(),
            addPathIndexingSchema(),
            chunkedPathIndexingBackfill(),
            createPathTreeSchema(),
            createSymbolMetadataSchema(),
            addFTS5PorterStemmer(),
            removeFTS5ContentType(),
            renameDocEntitiesToKgDocEntities(),
            createSessionIndexes(),
            createRepairTrackingSchema(),
            createSymbolExtractionStateSchema(),
            createMetadataAggregationIndexes(),
            createSymSpellSchema(),
            createTermStatsSchema(),
            repairSymbolMetadataUniqueness(),
            optimizeValueCountsQuery(),
            createFeedbackEventsSchema(),
            addListSortCompositeIndex(),
            migrateLegacyPathNodePrefixes(),
            createSemanticDuplicateSchema(),
            createKgEdgesUniqueIndex(),
            createMetadataCompositeIndexes(),
            createKgEdgesSemanticNeighborOrderIndex(),
            optimizeDocumentsPathFtsUpdateTrigger(),
            createSymbolMetadataTrigramFts(),
            createDocumentGraphCleanupIndexes(),
            createEmbeddingDerivations(),
            invalidateEmbeddingReadinessOnContentChanges(),
            dropSymbolExtractionSubsystem(),
            bypassTopologyMetadataValueCountsTriggers(),
            createDocumentSnapshotMembership(),
            removeLegacyGrammarArtifacts(),
            createDocumentPathHeads(),
            createGrepTrigramIndex(),
            resetGrepTrigramIndex(),
            rebuildUnguardedGraphCleanupIndexes(),
            createGraphNamespaceIndexes(),
            addDocumentExpiresAtColumn(),
            addDocumentPathHeadsSortIndexes(),
            convertDocumentsFtsToContentless(),
            addCompressedDocumentContentColumns(),
            addMetadataDocKeyValueIndex(),
            addPathTreeNodeTagsTable()};
}

Migration YamsMetadataMigrations::createInitialSchema() {
    Migration m;
    m.version = 1;
    m.name = "Create initial schema";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Main documents table with comprehensive metadata
        CREATE TABLE documents (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            file_extension TEXT,
            file_size INTEGER NOT NULL,
            sha256_hash TEXT UNIQUE NOT NULL,
            mime_type TEXT,
            created_time INTEGER,
            modified_time INTEGER,
            indexed_time INTEGER,
            content_extracted BOOLEAN DEFAULT 0,
            extraction_status TEXT DEFAULT 'pending',
            extraction_error TEXT
        );
        
        -- Document content table for extracted text
        CREATE TABLE document_content (
            document_id INTEGER PRIMARY KEY,
            content_text TEXT,
            content_length INTEGER,
            extraction_method TEXT,
            language TEXT,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE
        );
        
        -- Generic metadata key-value store
        CREATE TABLE metadata (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            document_id INTEGER NOT NULL,
            key TEXT NOT NULL,
            value TEXT,
            value_type TEXT DEFAULT 'string',
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE,
            UNIQUE(document_id, key)
        );
        
        -- Basic indexes for performance
        CREATE INDEX idx_documents_path ON documents(file_path);
        CREATE UNIQUE INDEX idx_documents_hash ON documents(sha256_hash);
        CREATE INDEX idx_documents_modified ON documents(modified_time);
        CREATE INDEX idx_documents_indexed ON documents(indexed_time);
        CREATE INDEX idx_documents_filename ON documents(file_name);
        CREATE INDEX idx_documents_extension ON documents(file_extension);
        CREATE INDEX idx_metadata_document ON metadata(document_id);
        CREATE INDEX idx_metadata_key ON metadata(key);
    )";

    m.downSQL = R"(
        DROP TABLE IF EXISTS metadata;
        DROP TABLE IF EXISTS document_content;
        DROP TABLE IF EXISTS documents;
    )";

    return m;
}

Migration YamsMetadataMigrations::createFTS5Tables() {
    Migration m;
    m.version = 2;
    m.name = "Create FTS5 tables";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        // Check if FTS5 is available
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();

        if (!fts5Result.value()) {
            spdlog::warn("FTS5 not available, skipping FTS table creation");
            return {};
        }

        return db.execute(R"(
            -- Full-text search table for document content
            CREATE VIRTUAL TABLE documents_fts USING fts5(
                content,
                title,
                content_type,
                -- Preserve code identifiers and paths by treating '_' and '-' as token characters
                tokenize='unicode61 tokenchars ''_-'''
            );
            
            -- No triggers needed - we'll manually populate FTS when content is extracted
        )");
    };

    m.downFunc = [](Database& db) -> Result<void> {
        return db.execute(R"(
            DROP TABLE IF EXISTS documents_fts;
        )");
    };

    return m;
}

Migration YamsMetadataMigrations::upgradeFTS5Tokenization() {
    Migration m;
    m.version = 10;
    m.name = "Rebuild FTS5 with tokenchars _ and -";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        // Rebuild FTS using the outer migration transaction from MigrationManager.
        // Do not issue explicit BEGIN/COMMIT here to avoid nested transactions.
        Result<void> rc;

        (void)db.execute("DROP TABLE IF EXISTS documents_fts_new;");

        rc = db.execute("DROP TABLE IF EXISTS documents_fts;");
        if (!rc)
            return rc;

        rc = db.execute(R"(
            CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts USING fts5(
                content,
                title,
                content_type,
                tokenize='unicode61 tokenchars ''_-'''
            );
        )");
        if (!rc)
            return rc;

        // Backfill from existing extracted content in chunks to avoid long-running transactions
        // Determine total rows to process
        auto countStmtRes = db.prepare(R"(
            SELECT COUNT(*) FROM documents WHERE content_extracted = 1
        )");
        if (!countStmtRes)
            return countStmtRes.error();
        {
            auto stmt = std::move(countStmtRes).value();
            auto step = stmt.step();
            if (!step)
                return step.error();
            std::int64_t total = 0;
            if (step.value()) {
                total = stmt.getInt64(0);
            }
            const std::int64_t kChunk = 10000; // configurable future
            for (std::int64_t offset = 0; offset < total; offset += kChunk) {
                auto ins = db.prepare(R"(
                    INSERT OR REPLACE INTO documents_fts (rowid, content, title, content_type)
                    SELECT d.id,
                           COALESCE(dc.content_text, ''),
                           d.file_name,
                           COALESCE(d.mime_type, '')
                    FROM documents d
                    LEFT JOIN document_content dc ON dc.document_id = d.id
                    WHERE d.content_extracted = 1
                    ORDER BY d.id
                    LIMIT ? OFFSET ?
                )");
                if (!ins)
                    return ins.error();
                auto q = std::move(ins).value();
                auto b1 = q.bind(1, static_cast<std::int64_t>(kChunk));
                if (!b1)
                    return b1;
                auto b2 = q.bind(2, offset);
                if (!b2)
                    return b2;
                auto ex = q.execute();
                if (!ex)
                    return ex;
                // Periodic progress log (every ~100k rows)
                if ((offset / kChunk) % 10 == 0) {
                    spdlog::info("[FTS5 v10] Backfill progress: {}/{} rows", offset, total);
                }
            }
            spdlog::info("[FTS5 v10] Backfill complete: {} rows", total);
        }

        return rc;
    };

    m.downFunc = [](Database& db) -> Result<void> {
        return db.execute(R"(
            DROP TABLE IF EXISTS documents_fts_new;
        )");
    };

    return m;
}

Migration YamsMetadataMigrations::createMetadataIndexes() {
    Migration m;
    m.version = 3;
    m.name = "Create additional metadata indexes";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Content extraction related indexes
        CREATE INDEX idx_documents_extraction_status ON documents(extraction_status);
        CREATE INDEX idx_documents_content_extracted ON documents(content_extracted);
        CREATE INDEX idx_document_content_method ON document_content(extraction_method);
        CREATE INDEX idx_document_content_language ON document_content(language);
        
        -- Common metadata queries
        CREATE INDEX idx_metadata_tags ON metadata(value) WHERE key = 'tag';
        CREATE INDEX idx_metadata_author ON metadata(value) WHERE key = 'author';
        CREATE INDEX idx_metadata_category ON metadata(value) WHERE key = 'category';
        CREATE INDEX idx_metadata_type ON metadata(value_type);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_metadata_type;
        DROP INDEX IF EXISTS idx_metadata_category;
        DROP INDEX IF EXISTS idx_metadata_author;
        DROP INDEX IF EXISTS idx_metadata_tags;
        DROP INDEX IF EXISTS idx_document_content_language;
        DROP INDEX IF EXISTS idx_document_content_method;
        DROP INDEX IF EXISTS idx_documents_content_extracted;
        DROP INDEX IF EXISTS idx_documents_extraction_status;
    )";

    return m;
}

Migration YamsMetadataMigrations::createRelationshipTables() {
    Migration m;
    m.version = 4;
    m.name = "Create document relationship tables";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Document relationships (parent/child, versions, etc.)
        CREATE TABLE document_relationships (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_id INTEGER,
            child_id INTEGER NOT NULL,
            relationship_type TEXT NOT NULL,
            created_time INTEGER,
            FOREIGN KEY (parent_id) REFERENCES documents(id) ON DELETE CASCADE,
            FOREIGN KEY (child_id) REFERENCES documents(id) ON DELETE CASCADE,
            UNIQUE(parent_id, child_id, relationship_type)
        );
        
        CREATE INDEX idx_relationships_parent ON document_relationships(parent_id);
        CREATE INDEX idx_relationships_child ON document_relationships(child_id);
        CREATE INDEX idx_relationships_type ON document_relationships(relationship_type);
    )";

    m.downSQL = R"(
        DROP TABLE IF EXISTS document_relationships;
    )";

    return m;
}

Migration YamsMetadataMigrations::createSearchTables() {
    Migration m;
    m.version = 5;
    m.name = "Create search history and saved queries";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Search history
        CREATE TABLE search_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            query TEXT NOT NULL,
            query_time INTEGER NOT NULL,
            results_count INTEGER,
            execution_time_ms INTEGER,
            user_context TEXT
        );
        
        CREATE INDEX idx_search_history_time ON search_history(query_time);
        CREATE INDEX idx_search_history_query ON search_history(query);
        
        -- Saved queries
        CREATE TABLE saved_queries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            query TEXT NOT NULL,
            description TEXT,
            created_time INTEGER NOT NULL,
            last_used INTEGER,
            use_count INTEGER DEFAULT 0
        );
    )";

    m.downSQL = R"(
        DROP TABLE IF EXISTS saved_queries;
        DROP TABLE IF EXISTS search_history;
    )";

    return m;
}

// MigrationBuilder implementation
MigrationBuilder::MigrationBuilder(int version, const std::string& name) {
    migration_.version = version;
    migration_.name = name;
    migration_.created = std::chrono::system_clock::now();
}

MigrationBuilder& MigrationBuilder::createTable(const std::string& table) {
    // This is a simplified version - in practice you'd build the full CREATE TABLE
    upStatements_.push_back("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY)");
    downStatements_.push_back("DROP TABLE IF EXISTS " + table);
    return *this;
}

MigrationBuilder& MigrationBuilder::dropTable(const std::string& table) {
    upStatements_.push_back("DROP TABLE IF EXISTS " + table);
    // Can't reliably recreate in down migration
    return *this;
}

MigrationBuilder& MigrationBuilder::renameTable(const std::string& from, const std::string& to) {
    upStatements_.push_back("ALTER TABLE " + from + " RENAME TO " + to);
    downStatements_.push_back("ALTER TABLE " + to + " RENAME TO " + from);
    return *this;
}

MigrationBuilder& MigrationBuilder::addColumn(const std::string& table, const std::string& column,
                                              const std::string& type, bool nullable) {
    std::string sql = "ALTER TABLE " + table + " ADD COLUMN " + column + " " + type;
    if (!nullable)
        sql += " NOT NULL";
    upStatements_.push_back(sql);
    // Can't remove columns in SQLite
    return *this;
}

MigrationBuilder& MigrationBuilder::dropColumn([[maybe_unused]] const std::string& table,
                                               [[maybe_unused]] const std::string& column) {
    // SQLite doesn't support DROP COLUMN directly
    // Would need to recreate table
    return *this;
}

MigrationBuilder& MigrationBuilder::renameColumn(const std::string& table, const std::string& from,
                                                 const std::string& to) {
    upStatements_.push_back("ALTER TABLE " + table + " RENAME COLUMN " + from + " TO " + to);
    downStatements_.push_back("ALTER TABLE " + table + " RENAME COLUMN " + to + " TO " + from);
    return *this;
}

MigrationBuilder& MigrationBuilder::createIndex(const std::string& index, const std::string& table,
                                                const std::vector<std::string>& columns,
                                                bool unique) {
    std::stringstream sql;
    sql << "CREATE ";
    if (unique)
        sql << "UNIQUE ";
    sql << "INDEX " << index << " ON " << table << " (";
    const char* separator = "";
    for (size_t i = 0; i < columns.size(); ++i) {
        sql << separator;
        separator = ", ";
        sql << columns[i];
    }
    sql << ")";

    upStatements_.push_back(sql.str());
    downStatements_.push_back("DROP INDEX IF EXISTS " + index);
    return *this;
}

MigrationBuilder& MigrationBuilder::dropIndex(const std::string& index) {
    upStatements_.push_back("DROP INDEX IF EXISTS " + index);
    return *this;
}

MigrationBuilder& MigrationBuilder::up(const std::string& sql) {
    upStatements_.push_back(sql);
    return *this;
}

MigrationBuilder& MigrationBuilder::down(const std::string& sql) {
    downStatements_.push_back(sql);
    return *this;
}

MigrationBuilder& MigrationBuilder::upFunction(std::function<Result<void>(Database&)> func) {
    migration_.upFunc = std::move(func);
    return *this;
}

MigrationBuilder& MigrationBuilder::wrapInTransaction(bool enabled) {
    migration_.wrapInTransaction = enabled;
    return *this;
}

Migration MigrationBuilder::build() const {
    Migration m = migration_;

    // Combine SQL statements
    if (!upStatements_.empty()) {
        std::stringstream sql;
        for (const auto& stmt : upStatements_) {
            sql << stmt << ";\n";
        }
        m.upSQL = sql.str();
    }

    if (!downStatements_.empty()) {
        std::stringstream sql;
        for (const auto& stmt : downStatements_) {
            sql << stmt << ";\n";
        }
        m.downSQL = sql.str();
    }

    return m;
}

Migration YamsMetadataMigrations::createCollectionIndexes() {
    Migration m;
    m.version = 6;
    m.name = "Add collection and snapshot indexes";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Create indexes for collection and snapshot-related metadata
        -- These improve performance when filtering by collection, snapshot, or path
        CREATE INDEX IF NOT EXISTS idx_metadata_collection 
            ON metadata(key, value) WHERE key = 'collection';
            
        CREATE INDEX IF NOT EXISTS idx_metadata_collection_id 
            ON metadata(key, value) WHERE key = 'collection_id';
            
        CREATE INDEX IF NOT EXISTS idx_metadata_snapshot_id 
            ON metadata(key, value) WHERE key = 'snapshot_id';
            
        CREATE INDEX IF NOT EXISTS idx_metadata_snapshot_label 
            ON metadata(key, value) WHERE key = 'snapshot_label';
            
        CREATE INDEX IF NOT EXISTS idx_metadata_path 
            ON metadata(key, value) WHERE key = 'path';
            
        CREATE INDEX IF NOT EXISTS idx_metadata_source_uri 
            ON metadata(key, value) WHERE key = 'source_uri';
            
        -- Compound index for common filtering patterns
        CREATE INDEX IF NOT EXISTS idx_metadata_collection_snapshot 
            ON metadata(document_id, key, value) 
            WHERE key IN ('collection', 'snapshot_id', 'snapshot_label');
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_metadata_collection;
        DROP INDEX IF EXISTS idx_metadata_collection_id;
        DROP INDEX IF EXISTS idx_metadata_snapshot_id;
        DROP INDEX IF EXISTS idx_metadata_snapshot_label;
        DROP INDEX IF EXISTS idx_metadata_path;
        DROP INDEX IF EXISTS idx_metadata_source_uri;
        DROP INDEX IF EXISTS idx_metadata_collection_snapshot;
    )";

    return m;
}

Migration YamsMetadataMigrations::createKnowledgeGraphSchema() {
    Migration m;
    m.version = 7;
    m.name = "Create knowledge graph schema";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        // Base KG schema (tables + btree indexes)
        auto base = db.execute(R"(
        -- Knowledge Graph core tables
        CREATE TABLE IF NOT EXISTS kg_nodes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            node_key TEXT NOT NULL UNIQUE,
            label TEXT,
            type TEXT,
            created_time INTEGER,
            updated_time INTEGER,
            properties TEXT
        );

        CREATE TABLE IF NOT EXISTS kg_aliases (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            node_id INTEGER NOT NULL,
            alias TEXT NOT NULL,
            source TEXT,
            confidence REAL DEFAULT 1.0,
            FOREIGN KEY (node_id) REFERENCES kg_nodes(id) ON DELETE CASCADE,
            UNIQUE(node_id, alias)
        );

        CREATE TABLE IF NOT EXISTS kg_edges (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            src_node_id INTEGER NOT NULL,
            dst_node_id INTEGER NOT NULL,
            relation TEXT NOT NULL,
            weight REAL DEFAULT 1.0,
            created_time INTEGER,
            properties TEXT,
            FOREIGN KEY (src_node_id) REFERENCES kg_nodes(id) ON DELETE CASCADE,
            FOREIGN KEY (dst_node_id) REFERENCES kg_nodes(id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS kg_node_embeddings (
            node_id INTEGER PRIMARY KEY,
            dim INTEGER NOT NULL,
            vector BLOB NOT NULL,
            model TEXT,
            updated_time INTEGER,
            FOREIGN KEY (node_id) REFERENCES kg_nodes(id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS kg_doc_entities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            document_id INTEGER NOT NULL,
            entity_text TEXT NOT NULL,
            node_id INTEGER,
            start_offset INTEGER,
            end_offset INTEGER,
            confidence REAL,
            extractor TEXT,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE,
            FOREIGN KEY (node_id) REFERENCES kg_nodes(id) ON DELETE SET NULL
        );

        CREATE TABLE IF NOT EXISTS kg_node_stats (
            node_id INTEGER PRIMARY KEY,
            degree INTEGER DEFAULT 0,
            pagerank REAL,
            neighbor_count INTEGER,
            last_computed INTEGER,
            FOREIGN KEY (node_id) REFERENCES kg_nodes(id) ON DELETE CASCADE
        );

        -- Indexes
        CREATE INDEX IF NOT EXISTS idx_kg_nodes_type ON kg_nodes(type);
        CREATE INDEX IF NOT EXISTS idx_kg_aliases_alias ON kg_aliases(alias);
        CREATE INDEX IF NOT EXISTS idx_kg_edges_src ON kg_edges(src_node_id);
        CREATE INDEX IF NOT EXISTS idx_kg_edges_dst ON kg_edges(dst_node_id);
        CREATE INDEX IF NOT EXISTS idx_kg_edges_relation ON kg_edges(relation);
        CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_document ON kg_doc_entities(document_id);
        CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_node ON kg_doc_entities(node_id);
        CREATE INDEX IF NOT EXISTS idx_kg_embeddings_model ON kg_node_embeddings(model);
        )");
        if (!base)
            return base;

        // Optional FTS5 virtual index for fast alias lookup (if available)
        auto fts5 = db.hasFTS5();
        if (!fts5)
            return fts5.error();
        if (fts5.value()) {
            auto r1 = db.execute(R"(
                CREATE VIRTUAL TABLE IF NOT EXISTS kg_aliases_fts USING fts5(
                    alias,
                    content='kg_aliases',
                    content_rowid='id',
                    tokenize='porter unicode61'
                )
            )");
            if (!r1)
                return r1;

            // Initial backfill
            auto r2 = db.execute(R"(
                INSERT INTO kg_aliases_fts(rowid, alias)
                SELECT id, alias FROM kg_aliases
            )");
            if (!r2)
                return r2;

            // Sync triggers
            auto r3 = db.execute(R"(
                CREATE TRIGGER IF NOT EXISTS trg_kg_aliases_ai
                AFTER INSERT ON kg_aliases BEGIN
                    INSERT INTO kg_aliases_fts(rowid, alias)
                    VALUES (new.id, new.alias);
                END
            )");
            if (!r3)
                return r3;

            auto r4 = db.execute(R"(
                CREATE TRIGGER IF NOT EXISTS trg_kg_aliases_ad
                AFTER DELETE ON kg_aliases BEGIN
                    INSERT INTO kg_aliases_fts(kg_aliases_fts, rowid, alias)
                    VALUES ('delete', old.id, old.alias);
                END
            )");
            if (!r4)
                return r4;

            auto r5 = db.execute(R"(
                CREATE TRIGGER IF NOT EXISTS trg_kg_aliases_au
                AFTER UPDATE OF alias ON kg_aliases BEGIN
                    INSERT INTO kg_aliases_fts(kg_aliases_fts, rowid, alias)
                    VALUES ('delete', old.id, old.alias);
                    INSERT INTO kg_aliases_fts(rowid, alias)
                    VALUES (new.id, new.alias);
                END
            )");
            if (!r5)
                return r5;
        }

        return Result<void>();
    };

    m.downSQL = R"(
        -- Drop FTS virtual table and its triggers if they were created
        DROP TRIGGER IF EXISTS trg_kg_aliases_ai;
        DROP TRIGGER IF EXISTS trg_kg_aliases_ad;
        DROP TRIGGER IF EXISTS trg_kg_aliases_au;
        DROP TABLE IF EXISTS kg_aliases_fts;

        DROP INDEX IF EXISTS idx_kg_embeddings_model;
        DROP INDEX IF EXISTS idx_doc_entities_node;
        DROP INDEX IF EXISTS idx_doc_entities_document;
        DROP INDEX IF EXISTS idx_kg_edges_relation;
        DROP INDEX IF EXISTS idx_kg_edges_dst;
        DROP INDEX IF EXISTS idx_kg_edges_src;
        DROP INDEX IF EXISTS idx_kg_aliases_alias;
        DROP INDEX IF EXISTS idx_kg_nodes_type;

        DROP TABLE IF EXISTS kg_node_stats;
        DROP TABLE IF EXISTS kg_doc_entities;
        DROP TABLE IF EXISTS kg_node_embeddings;
        DROP TABLE IF EXISTS kg_edges;
        DROP TABLE IF EXISTS kg_aliases;
        DROP TABLE IF EXISTS kg_nodes;
    )";

    return m;
}

Migration YamsMetadataMigrations::createBinarySignatureSchema() {
    Migration m;
    m.version = 8;
    m.name = "Create binary signature schema";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Table for storing binary file signatures/magic numbers
        CREATE TABLE IF NOT EXISTS document_signatures (
            document_id INTEGER PRIMARY KEY,
            signature BLOB NOT NULL,           -- First 512 bytes of file
            signature_length INTEGER NOT NULL, -- Actual length stored (may be less than 512)
            mime_type_detected TEXT,           -- MIME type detected from signature
            file_type TEXT,                    -- File type classification (e.g., 'executable', 'archive', 'image')
            is_binary BOOLEAN DEFAULT 1,       -- Whether file is binary or text
            magic_number TEXT,                 -- Hex representation of first few bytes (e.g., 'FFD8' for JPEG)
            updated_time INTEGER,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE
        );

        -- Index for fast pattern matching on signatures
        CREATE INDEX IF NOT EXISTS idx_signatures_magic ON document_signatures(magic_number);
        CREATE INDEX IF NOT EXISTS idx_signatures_type ON document_signatures(file_type);
        CREATE INDEX IF NOT EXISTS idx_signatures_mime ON document_signatures(mime_type_detected);
        
        -- Common file patterns table for fast lookup
        CREATE TABLE IF NOT EXISTS file_patterns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pattern BLOB NOT NULL,             -- Binary pattern to match
            pattern_hex TEXT NOT NULL,         -- Hex representation for easier querying
            offset INTEGER DEFAULT 0,          -- Offset in file where pattern should appear
            file_type TEXT NOT NULL,           -- File type this pattern indicates
            mime_type TEXT,                    -- Associated MIME type
            description TEXT,                  -- Human-readable description
            confidence REAL DEFAULT 1.0,       -- Confidence level for this pattern match
            UNIQUE(pattern_hex, offset)
        );
        
        -- Version tracking for pattern database
        CREATE TABLE IF NOT EXISTS file_patterns_version (
            id INTEGER PRIMARY KEY,
            version TEXT NOT NULL,
            updated_time INTEGER NOT NULL,
            source TEXT                        -- Source of patterns (e.g., 'libmagic', 'json', 'custom')
        );
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_signatures_mime;
        DROP INDEX IF EXISTS idx_signatures_type;
        DROP INDEX IF EXISTS idx_signatures_magic;
        DROP TABLE IF EXISTS file_patterns_version;
        DROP TABLE IF EXISTS file_patterns;
        DROP TABLE IF EXISTS document_signatures;
    )";

    return m;
}

Migration YamsMetadataMigrations::createVectorSearchSchema() {
    Migration m;
    m.version = 9;
    m.name = "Create vector search schema";
    m.created = std::chrono::system_clock::now();

    // Use a function to handle sqlite-vec extension loading
    m.upFunc = [](Database& db) -> Result<void> {
        // First, record that vector search is enabled
        auto result = db.execute(R"(
            -- Create or update schema features table
            CREATE TABLE IF NOT EXISTS schema_features (
                feature_name TEXT PRIMARY KEY,
                enabled INTEGER DEFAULT 1,
                config TEXT,  -- JSON configuration
                created_at INTEGER DEFAULT (unixepoch()),
                updated_at INTEGER DEFAULT (unixepoch())
            );
            
            -- Record that vector search is enabled
            INSERT OR REPLACE INTO schema_features (feature_name, enabled, updated_at)
            VALUES ('vector_search', 1, unixepoch());
        )");
        if (!result)
            return result;

        // Create metadata table for vector models
        result = db.execute(R"(
            CREATE TABLE IF NOT EXISTS vector_models (
                model_id TEXT PRIMARY KEY,
                model_name TEXT NOT NULL,
                embedding_dim INTEGER NOT NULL,
                model_type TEXT,  -- 'sentence-transformer', 'openai', etc.
                model_path TEXT,   -- Path to ONNX model file
                config TEXT,       -- JSON configuration
                created_at INTEGER DEFAULT (unixepoch()),
                last_used INTEGER
            );
            
            -- Insert default model configuration
            INSERT OR IGNORE INTO vector_models (
                model_id, 
                model_name, 
                embedding_dim, 
                model_type,
                config
            ) VALUES (
                'all-MiniLM-L6-v2',
                'all-MiniLM-L6-v2',
                384,
                'sentence-transformer',
                '{"max_seq_length": 256, "normalize": true}'
            );
        )");
        if (!result)
            return result;

        // Create tracking table for which documents have embeddings
        result = db.execute(R"(
            CREATE TABLE IF NOT EXISTS document_embeddings_status (
                document_id INTEGER PRIMARY KEY,
                has_embedding BOOLEAN DEFAULT 0,
                model_id TEXT,
                chunk_count INTEGER DEFAULT 0,
                created_at INTEGER DEFAULT (unixepoch()),
                updated_at INTEGER DEFAULT (unixepoch()),
                FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE,
                FOREIGN KEY (model_id) REFERENCES vector_models(model_id)
            );
            
            CREATE INDEX IF NOT EXISTS idx_doc_embed_status 
                ON document_embeddings_status(has_embedding);
            CREATE INDEX IF NOT EXISTS idx_doc_embed_model 
                ON document_embeddings_status(model_id);
        )");
        if (!result)
            return result;

        // Note: The actual vector table (doc_embeddings) is created by
        // SqliteVecBackend::createTables() when the vector database is initialized
        // This migration just sets up the supporting metadata tables

        spdlog::info("Vector search schema migration completed");
        return Result<void>();
    };

    m.downSQL = R"(
        -- Remove vector search metadata
        DELETE FROM schema_features WHERE feature_name = 'vector_search';
        
        -- Drop vector-related tables
        DROP INDEX IF EXISTS idx_doc_embed_model;
        DROP INDEX IF EXISTS idx_doc_embed_status;
        DROP TABLE IF EXISTS document_embeddings_status;
        DROP TABLE IF EXISTS vector_models;
        
        -- Note: The doc_embeddings virtual table would be dropped by the backend
    )";

    return m;
}

Migration YamsMetadataMigrations::createTreeSnapshotsSchema() {
    Migration m;
    m.version = 11;
    m.name = "Create tree snapshots schema";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        // Create tree_snapshots table for storing directory snapshot metadata
        auto result = db.execute(R"(
            CREATE TABLE IF NOT EXISTS tree_snapshots (
                snapshot_id TEXT PRIMARY KEY,           -- ISO 8601 timestamp ID
                created_at INTEGER NOT NULL,            -- Unix timestamp
                directory_path TEXT NOT NULL,           -- Source directory path
                tree_root_hash TEXT,                    -- Merkle tree root hash (future use)
                snapshot_label TEXT,                    -- Optional human-readable label
                git_commit TEXT,                        -- Auto-detected git commit hash
                git_branch TEXT,                        -- Auto-detected git branch name
                git_remote TEXT,                        -- Auto-detected git remote URL
                files_count INTEGER DEFAULT 0,          -- Number of files in snapshot
                CHECK(files_count >= 0)
            );
        )");
        if (!result)
            return result;

        // Create indexes for common query patterns
        result = db.execute(R"(
            CREATE INDEX IF NOT EXISTS idx_snapshot_created 
                ON tree_snapshots(created_at);
            CREATE INDEX IF NOT EXISTS idx_snapshot_label 
                ON tree_snapshots(snapshot_label) WHERE snapshot_label IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_snapshot_git_commit 
                ON tree_snapshots(git_commit) WHERE git_commit IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_snapshot_directory 
                ON tree_snapshots(directory_path);
        )");
        if (!result)
            return result;

        spdlog::info("Tree snapshots schema migration completed");
        return Result<void>();
    };

    m.downSQL = R"(
        -- Drop indexes
        DROP INDEX IF EXISTS idx_snapshot_directory;
        DROP INDEX IF EXISTS idx_snapshot_git_commit;
        DROP INDEX IF EXISTS idx_snapshot_label;
        DROP INDEX IF EXISTS idx_snapshot_created;
        
        -- Drop table
        DROP TABLE IF EXISTS tree_snapshots;
    )";

    return m;
}

Migration YamsMetadataMigrations::createTreeDiffsSchema() {
    Migration m;
    m.version = 12;
    m.name = "Create tree diffs and changes schema";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        // Create tree_diffs table for storing diff metadata
        auto result = db.execute(R"(
            CREATE TABLE IF NOT EXISTS tree_diffs (
                diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
                base_snapshot_id TEXT NOT NULL,
                target_snapshot_id TEXT NOT NULL,
                computed_at INTEGER NOT NULL,                  -- Unix timestamp
                files_added INTEGER DEFAULT 0,
                files_deleted INTEGER DEFAULT 0,
                files_modified INTEGER DEFAULT 0,
                files_renamed INTEGER DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'complete',       -- complete|partial|failed
                delta_blob_hash TEXT,                          -- Optional: compressed diff in CAS
                FOREIGN KEY (base_snapshot_id) REFERENCES tree_snapshots(snapshot_id),
                FOREIGN KEY (target_snapshot_id) REFERENCES tree_snapshots(snapshot_id),
                UNIQUE(base_snapshot_id, target_snapshot_id)
            );
        )");
        if (!result)
            return result;

        // Create tree_changes table for individual file changes
        result = db.execute(R"(
            CREATE TABLE IF NOT EXISTS tree_changes (
                change_id INTEGER PRIMARY KEY AUTOINCREMENT,
                diff_id INTEGER NOT NULL,
                change_type TEXT NOT NULL,                     -- added|deleted|modified|renamed|moved
                old_path TEXT,                                 -- Path in base snapshot (NULL for added)
                new_path TEXT,                                 -- Path in target snapshot (NULL for deleted)
                old_hash TEXT,                                 -- Content hash in base (NULL for added)
                new_hash TEXT,                                 -- Content hash in target (NULL for deleted)
                old_mode INTEGER,                              -- File mode in base
                new_mode INTEGER,                              -- File mode in target
                is_directory INTEGER NOT NULL DEFAULT 0,
                file_size INTEGER DEFAULT 0,
                content_delta_hash TEXT,                       -- Optional: file-level delta in CAS
                FOREIGN KEY (diff_id) REFERENCES tree_diffs(diff_id) ON DELETE CASCADE
            );
        )");
        if (!result)
            return result;

        // Create indexes for efficient queries
        result = db.execute(R"(
            CREATE INDEX IF NOT EXISTS idx_tree_diffs_base 
                ON tree_diffs(base_snapshot_id);
            CREATE INDEX IF NOT EXISTS idx_tree_diffs_target 
                ON tree_diffs(target_snapshot_id);
            CREATE INDEX IF NOT EXISTS idx_tree_diffs_computed 
                ON tree_diffs(computed_at);
            CREATE INDEX IF NOT EXISTS idx_tree_changes_diff 
                ON tree_changes(diff_id);
            CREATE INDEX IF NOT EXISTS idx_tree_changes_old_path 
                ON tree_changes(old_path) WHERE old_path IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_tree_changes_new_path 
                ON tree_changes(new_path) WHERE new_path IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_tree_changes_type 
                ON tree_changes(change_type);
        )");
        if (!result)
            return result;

        spdlog::info("Tree diffs and changes schema migration completed");
        return Result<void>();
    };

    m.downSQL = R"(
        -- Drop indexes
        DROP INDEX IF EXISTS idx_tree_changes_type;
        DROP INDEX IF EXISTS idx_tree_changes_new_path;
        DROP INDEX IF EXISTS idx_tree_changes_old_path;
        DROP INDEX IF EXISTS idx_tree_changes_diff;
        DROP INDEX IF EXISTS idx_tree_diffs_computed;
        DROP INDEX IF EXISTS idx_tree_diffs_target;
        DROP INDEX IF EXISTS idx_tree_diffs_base;
        
        -- Drop tables (cascade will remove tree_changes)
        DROP TABLE IF EXISTS tree_changes;
        DROP TABLE IF EXISTS tree_diffs;
    )";

    return m;
}

Migration YamsMetadataMigrations::addPathIndexingSchema() {
    MigrationBuilder builder(13, "Add path indexing schema");

    // Columns and indexes will be created idempotently inside upFunction.

    // FTS vtable handling is performed in upFunction with hasFTS5() guard.

    // Triggers moved into upFunction after successful FTS creation.

    builder.down(R"(DROP TRIGGER IF EXISTS documents_au;)");
    builder.down(R"(DROP TRIGGER IF EXISTS documents_ad;)");
    builder.down(R"(DROP TRIGGER IF EXISTS documents_ai;)");
    builder.down(R"(DROP TABLE IF EXISTS documents_path_fts;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_documents_parent_hash;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_documents_path_hash;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_documents_reverse_path;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_documents_path_prefix;)");

    builder.upFunction([](Database& db) -> Result<void> {
        // Ensure required columns exist; add missing ones idempotently.
        std::unordered_set<std::string> cols;
        if (auto ti = db.prepare("PRAGMA table_info(documents)"); ti) {
            auto stmt = std::move(ti).value();
            while (true) {
                auto s = stmt.step();
                if (!s)
                    break;
                if (!s.value())
                    break;
                cols.insert(stmt.getString(1));
            }
        }
        auto add_col = [&](const std::string& name, const std::string& ddl) -> Result<void> {
            if (!cols.count(name)) {
                return db.execute("ALTER TABLE documents ADD COLUMN " + ddl);
            }
            return Result<void>();
        };
        if (auto r = add_col("path_prefix", "path_prefix TEXT"); !r)
            return r;
        if (auto r = add_col("reverse_path", "reverse_path TEXT"); !r)
            return r;
        if (auto r = add_col("path_hash", "path_hash TEXT"); !r)
            return r;
        if (auto r = add_col("parent_hash", "parent_hash TEXT"); !r)
            return r;
        if (auto r = add_col("path_depth", "path_depth INTEGER DEFAULT 0"); !r)
            return r;

        // Ensure indexes exist (no-op if already present)
        if (auto r = db.execute(
                "CREATE INDEX IF NOT EXISTS idx_documents_path_prefix ON documents (path_prefix)");
            !r)
            return r;
        if (auto r = db.execute("CREATE INDEX IF NOT EXISTS idx_documents_reverse_path ON "
                                "documents (reverse_path)");
            !r)
            return r;
        if (auto r = db.execute(
                "CREATE INDEX IF NOT EXISTS idx_documents_path_hash ON documents (path_hash)");
            !r)
            return r;
        if (auto r = db.execute(
                "CREATE INDEX IF NOT EXISTS idx_documents_parent_hash ON documents (parent_hash)");
            !r)
            return r;

        auto selectResult = db.prepare("SELECT id, file_path FROM documents");
        if (!selectResult)
            return selectResult.error();

        auto updateResult =
            db.prepare("UPDATE documents SET file_path = ?, path_prefix = ?, reverse_path = ?, "
                       "path_hash = ?, parent_hash = ?, path_depth = ? WHERE id = ?");
        if (!updateResult)
            return updateResult.error();

        Statement selectStmt = std::move(selectResult).value();
        Statement updateStmt = std::move(updateResult).value();

        while (true) {
            auto step = selectStmt.step();
            if (!step)
                return step.error();
            if (!step.value())
                break;

            int64_t id = selectStmt.getInt64(0);
            std::string originalPath = selectStmt.getString(1);
            auto derived = computePathDerivedValues(originalPath);

            updateStmt.reset();
            updateStmt.bind(1, derived.normalizedPath);
            updateStmt.bind(2, derived.pathPrefix);
            updateStmt.bind(3, derived.reversePath);
            updateStmt.bind(4, derived.pathHash);
            updateStmt.bind(5, derived.parentHash);
            updateStmt.bind(6, derived.pathDepth);
            updateStmt.bind(7, id);

            auto exec = updateStmt.execute();
            if (!exec)
                return exec.error();
        }

        // Create/rebuild the path FTS vtable defensively (only if FTS5 is available).
        // If any step fails, swallow it and continue so that column/index migration still
        // completes; path FTS usage will be opportunistic.
        auto fts5 = db.hasFTS5();
        if (!fts5 || !fts5.value()) {
            spdlog::info("v13: FTS5 not available; skipping path FTS vtable creation.");
            return Result<void>();
        }
        auto create = db.execute(R"(
            CREATE VIRTUAL TABLE IF NOT EXISTS documents_path_fts
            USING fts5(file_path, tokenize='unicode61', content='documents', content_rowid='id');
        )");
        if (!create) {
            spdlog::warn("v13: FTS creation failed ({}). Continuing without path FTS.",
                         create.error().message);
            return Result<void>();
        }

        auto rebuild =
            db.execute("INSERT INTO documents_path_fts(documents_path_fts) VALUES('rebuild')");
        if (!rebuild) {
            spdlog::warn("v13: FTS rebuild failed ({}). Attempting full backfill.",
                         rebuild.error().message);
            (void)db.execute("DROP TABLE IF EXISTS documents_path_fts");
            auto recreate = db.execute(R"(
                CREATE VIRTUAL TABLE IF NOT EXISTS documents_path_fts
                USING fts5(file_path, tokenize='unicode61', content='documents', content_rowid='id');
            )");
            if (recreate) {
                auto fill = db.execute(R"(
                    INSERT INTO documents_path_fts(rowid, file_path)
                    SELECT id, file_path FROM documents ORDER BY id
                )");
                if (!fill) {
                    spdlog::warn("v13: FTS backfill failed ({}). Continuing without path FTS.",
                                 fill.error().message);
                }
            } else {
                spdlog::warn("v13: FTS recreate failed ({}). Continuing without path FTS.",
                             recreate.error().message);
            }
        }

        // Best-effort trigger creation (no-fail). If FTS is unavailable, these may fail.
        (void)db.execute(R"(
            CREATE TRIGGER IF NOT EXISTS documents_ai
            AFTER INSERT ON documents BEGIN
                INSERT INTO documents_path_fts(rowid, file_path)
                VALUES (new.id, new.file_path);
            END;
        )");
        (void)db.execute(R"(
            CREATE TRIGGER IF NOT EXISTS documents_ad
            AFTER DELETE ON documents BEGIN
                INSERT INTO documents_path_fts(documents_path_fts, rowid, file_path)
                VALUES('delete', old.id, old.file_path);
            END;
        )");
        (void)db.execute(R"(
            CREATE TRIGGER IF NOT EXISTS documents_au
            AFTER UPDATE ON documents
            WHEN old.file_path IS NOT new.file_path BEGIN
                INSERT INTO documents_path_fts(documents_path_fts, rowid, file_path)
                VALUES('delete', old.id, old.file_path);
                INSERT INTO documents_path_fts(rowid, file_path)
                VALUES(new.id, new.file_path);
            END;
        )");

        return Result<void>();
    });

    return builder.build();
}

Migration YamsMetadataMigrations::chunkedPathIndexingBackfill() {
    // Post-v13 hardening: re-backfill path columns in chunks to avoid long single transactions.
    MigrationBuilder builder(14, "Chunked path indexing backfill");
    // Keep outer migration transaction; chunk logic checks inTransaction().

    builder.upFunction([](Database& db) -> Result<void> {
        // Create a tiny progress KV table; idempotent.
        if (auto r = db.execute(R"(
                CREATE TABLE IF NOT EXISTS yams_migration_progress (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            )");
            !r) {
            return r;
        }

        // Determine starting cursor (last processed id, default 0)
        int64_t lastId = 0;
        if (auto sel = db.prepare(
                "SELECT value FROM yams_migration_progress WHERE key='v14_path_backfill_last_id'");
            sel) {
            auto s = std::move(sel).value();
            if (auto step = s.step(); step && step.value() && !s.isNull(0)) {
                try {
                    lastId = std::stoll(s.getString(0));
                } catch (const std::exception& ex) {
                    spdlog::warn(
                        "v14: failed to parse path backfill progress id ({}); resetting to 0",
                        ex.what());
                    lastId = 0;
                }
            }
        }

        // Chunk size (default 1000); allow override via env.
        int chunk = 1000;
        if (const char* env =
                std::getenv("YAMS_PATH_BACKFILL_CHUNK"); // NOLINT(concurrency-mt-unsafe)
            env && *env) {
            try {
                chunk = std::max(1, std::stoi(env));
            } catch (const std::exception& ex) {
                spdlog::warn("v14: ignoring invalid YAMS_PATH_BACKFILL_CHUNK='{}' ({})", env,
                             ex.what());
            }
        }

        // Prepare SELECT and UPDATE statements reused within chunks.
        auto selStmtRes = db.prepare("SELECT id, file_path, path_hash, path_prefix, reverse_path "
                                     "FROM documents "
                                     "WHERE id > ? AND (path_hash IS NULL OR path_hash='' OR "
                                     "                 path_prefix IS NULL OR path_prefix='' OR "
                                     "                 reverse_path IS NULL OR reverse_path='') "
                                     "ORDER BY id LIMIT ?");
        if (!selStmtRes)
            return selStmtRes.error();
        auto updStmtRes =
            db.prepare("UPDATE documents SET file_path = ?, path_prefix = ?, reverse_path = ?, "
                       "path_hash = ?, parent_hash = ?, path_depth = ? WHERE id = ?");
        if (!updStmtRes)
            return updStmtRes.error();

        Statement selectStmt = std::move(selStmtRes).value();
        Statement updateStmt = std::move(updStmtRes).value();

        int processedTotal = 0;
        while (true) {
            // Bind cursor and chunk
            if (auto r = selectStmt.reset(); !r)
                return r.error();
            if (auto b1 = selectStmt.bind(1, lastId); !b1)
                return b1.error();
            if (auto b2 = selectStmt.bind(2, chunk); !b2)
                return b2.error();

            const bool outerTxn = db.inTransaction();
            if (!outerTxn) {
                if (auto r = db.beginTransaction(); !r)
                    return r;
            }

            int processedThisChunk = 0;
            int64_t maxIdThisChunk = lastId;
            while (true) {
                auto step = selectStmt.step();
                if (!step) {
                    if (!outerTxn)
                        db.rollback();
                    return step.error();
                }
                if (!step.value())
                    break;

                int64_t id = selectStmt.getInt64(0);
                std::string originalPath = selectStmt.getString(1);
                auto derived = computePathDerivedValues(originalPath);

                if (auto r = updateStmt.reset(); !r) {
                    if (!outerTxn)
                        db.rollback();
                    return r.error();
                }
                if (auto r = updateStmt.bindAll(derived.normalizedPath, derived.pathPrefix,
                                                derived.reversePath, derived.pathHash,
                                                derived.parentHash, derived.pathDepth, id);
                    !r) {
                    if (!outerTxn)
                        db.rollback();
                    return r.error();
                }
                if (auto r = updateStmt.execute(); !r) {
                    if (!outerTxn)
                        db.rollback();
                    return r.error();
                }

                maxIdThisChunk = id;
                ++processedThisChunk;
            }

            if (!outerTxn) {
                if (auto r = db.commit(); !r)
                    return r; // commit even if 0 processed
            }

            if (processedThisChunk == 0)
                break; // no more rows to process

            processedTotal += processedThisChunk;
            lastId = maxIdThisChunk;

            // Persist progress (REPLACE ensures idempotency)
            if (auto prog = db.prepare("REPLACE INTO yams_migration_progress(key, value) "
                                       "VALUES('v14_path_backfill_last_id', ?)");
                prog) {
                auto st = std::move(prog).value();
                (void)st.bind(1, std::to_string(lastId));
                (void)st.execute();
            }

            spdlog::info("v14: path backfill processed {} rows (last_id={})", processedThisChunk,
                         lastId);
        }

        spdlog::info("v14: chunked path backfill complete (total processed={})", processedTotal);
        return Result<void>();
    });

    // No-op down migration (data transform)
    return builder.build();
}

Migration YamsMetadataMigrations::createPathTreeSchema() {
    MigrationBuilder builder(15, "Create path tree schema");

    builder.up(R"(
        CREATE TABLE IF NOT EXISTS path_tree_nodes (
            node_id INTEGER PRIMARY KEY AUTOINCREMENT,
            parent_id INTEGER REFERENCES path_tree_nodes(node_id) ON DELETE CASCADE,
            path_segment TEXT NOT NULL,
            full_path TEXT NOT NULL UNIQUE,
            doc_count INTEGER NOT NULL DEFAULT 0,
            centroid BLOB,
            centroid_weight INTEGER NOT NULL DEFAULT 0,
            fts_score REAL,
            diff_stats BLOB,
            last_updated INTEGER NOT NULL DEFAULT (unixepoch())
        );
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_path_tree_nodes_parent
            ON path_tree_nodes(parent_id);
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_path_tree_nodes_segment
            ON path_tree_nodes(path_segment);
    )");

    builder.up(R"(
        CREATE TABLE IF NOT EXISTS path_tree_node_documents (
            node_id INTEGER NOT NULL REFERENCES path_tree_nodes(node_id) ON DELETE CASCADE,
            document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
            PRIMARY KEY (node_id, document_id)
        );
    )");

    builder.down(R"(DROP TABLE IF EXISTS path_tree_node_documents;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_path_tree_nodes_segment;)");
    builder.down(R"(DROP INDEX IF EXISTS idx_path_tree_nodes_parent;)");
    builder.down(R"(DROP TABLE IF EXISTS path_tree_nodes;)");

    return builder.build();
}

Migration YamsMetadataMigrations::createSymbolMetadataSchema() {
    MigrationBuilder builder(16, "Create symbol metadata schema");

    builder.up(R"(
        CREATE TABLE IF NOT EXISTS symbol_metadata (
            symbol_id INTEGER PRIMARY KEY AUTOINCREMENT,
            document_hash TEXT NOT NULL,
            file_path TEXT NOT NULL,
            symbol_name TEXT NOT NULL,
            qualified_name TEXT NOT NULL,
            kind TEXT NOT NULL,
            start_line INTEGER,
            end_line INTEGER,
            start_offset INTEGER,
            end_offset INTEGER,
            return_type TEXT,
            parameters TEXT,
            documentation TEXT,
            FOREIGN KEY (document_hash) REFERENCES documents(sha256_hash) ON DELETE CASCADE,
            UNIQUE(document_hash, qualified_name)
        );
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_symbol_name ON symbol_metadata(symbol_name);
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_symbol_document ON symbol_metadata(document_hash);
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_symbol_file_path ON symbol_metadata(file_path);
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_symbol_kind ON symbol_metadata(kind);
    )");

    builder.up(R"(
        CREATE INDEX IF NOT EXISTS idx_symbol_qualified ON symbol_metadata(qualified_name);
    )");

    builder.down(R"(
        DROP INDEX IF EXISTS idx_symbol_qualified;
    )");
    builder.down(R"(
        DROP INDEX IF EXISTS idx_symbol_kind;
    )");
    builder.down(R"(
        DROP INDEX IF EXISTS idx_symbol_file_path;
    )");
    builder.down(R"(
        DROP INDEX IF EXISTS idx_symbol_document;
    )");
    builder.down(R"(
        DROP INDEX IF EXISTS idx_symbol_name;
    )");
    builder.down(R"(
        DROP TABLE IF EXISTS symbol_metadata;
    )");

    return builder.build();
}

Migration YamsMetadataMigrations::addFTS5PorterStemmer() {
    Migration m;
    m.version = 17;
    m.name = "Enable FTS5 Porter stemmer for better search";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        // Rebuild FTS using the outer migration transaction from MigrationManager.
        Result<void> rc;

        // Drop any leftover temp table from previous failed attempts
        (void)db.execute("DROP TABLE IF EXISTS documents_fts_new;");

        // Create a new FTS5 table with Porter stemmer
        rc = db.execute(R"(
            CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts_new USING fts5(
                content,
                title,
                content_type,
                tokenize='porter unicode61 tokenchars ''_-'''
            );
        )");
        if (!rc)
            return rc;

        // Backfill from existing extracted content in chunks
        auto countStmtRes = db.prepare(R"(
            SELECT COUNT(*) FROM documents WHERE content_extracted = 1
        )");
        if (!countStmtRes)
            return countStmtRes.error();
        {
            auto stmt = std::move(countStmtRes).value();
            auto step = stmt.step();
            if (!step)
                return step.error();
            std::int64_t total = 0;
            if (step.value()) {
                total = stmt.getInt64(0);
            }
            const std::int64_t kChunk = 10000;
            for (std::int64_t offset = 0; offset < total; offset += kChunk) {
                auto ins = db.prepare(R"(
                    INSERT OR REPLACE INTO documents_fts_new (rowid, content, title, content_type)
                    SELECT d.id,
                           COALESCE(dc.content_text, ''),
                           d.file_name,
                           COALESCE(d.mime_type, '')
                    FROM documents d
                    LEFT JOIN document_content dc ON dc.document_id = d.id
                    WHERE d.content_extracted = 1
                    ORDER BY d.id
                    LIMIT ? OFFSET ?
                )");
                if (!ins)
                    return ins.error();
                auto q = std::move(ins).value();
                auto b1 = q.bind(1, static_cast<std::int64_t>(kChunk));
                if (!b1)
                    return b1;
                auto b2 = q.bind(2, offset);
                if (!b2)
                    return b2;
                auto ex = q.execute();
                if (!ex)
                    return ex;
                if ((offset / kChunk) % 10 == 0) {
                    spdlog::info("[FTS5 v17] Porter stemmer backfill progress: {}/{} rows", offset,
                                 total);
                }
            }
            spdlog::info("[FTS5 v17] Porter stemmer backfill complete: {} rows", total);
        }

        // Swap tables
        rc = db.execute(R"(
            DROP TABLE IF EXISTS documents_fts;
            ALTER TABLE documents_fts_new RENAME TO documents_fts;
        )");
        if (!rc)
            return rc;
        return rc;
    };

    m.downFunc = [](Database& db) -> Result<void> {
        return db.execute(R"(
            DROP TABLE IF EXISTS documents_fts_new;
        )");
    };

    return m;
}

Migration YamsMetadataMigrations::removeFTS5ContentType() {
    Migration m;
    m.version = 18;
    m.name = "Remove unused content_type column from FTS5 index";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        Result<void> rc;

        // Drop any leftover temp table from previous failed attempts
        (void)db.execute("DROP TABLE IF EXISTS documents_fts_new;");

        // Create a new FTS5 table WITHOUT content_type column
        // content_type is never queried via FTS MATCH - filtering by mime_type
        // is done via JOIN on documents table. Removing it saves index space.
        rc = db.execute(R"(
            CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts_new USING fts5(
                content,
                title,
                tokenize='porter unicode61 tokenchars ''_-'''
            );
        )");
        if (!rc)
            return rc;

        // Backfill from existing extracted content in chunks
        auto countStmtRes = db.prepare(R"(
            SELECT COUNT(*) FROM documents WHERE content_extracted = 1
        )");
        if (!countStmtRes)
            return countStmtRes.error();
        {
            auto stmt = std::move(countStmtRes).value();
            auto step = stmt.step();
            if (!step)
                return step.error();
            std::int64_t total = 0;
            if (step.value()) {
                total = stmt.getInt64(0);
            }
            const std::int64_t kChunk = 10000;
            for (std::int64_t offset = 0; offset < total; offset += kChunk) {
                // Only insert content and title - no content_type
                auto ins = db.prepare(R"(
                    INSERT OR REPLACE INTO documents_fts_new (rowid, content, title)
                    SELECT d.id,
                           COALESCE(dc.content_text, ''),
                           d.file_name
                    FROM documents d
                    LEFT JOIN document_content dc ON dc.document_id = d.id
                    WHERE d.content_extracted = 1
                    ORDER BY d.id
                    LIMIT ? OFFSET ?
                )");
                if (!ins)
                    return ins.error();
                auto q = std::move(ins).value();
                auto b1 = q.bind(1, static_cast<std::int64_t>(kChunk));
                if (!b1)
                    return b1;
                auto b2 = q.bind(2, offset);
                if (!b2)
                    return b2;
                auto ex = q.execute();
                if (!ex)
                    return ex;
                if ((offset / kChunk) % 10 == 0) {
                    spdlog::info("[FTS5 v18] Removing content_type, progress: {}/{} rows", offset,
                                 total);
                }
            }
            spdlog::info("[FTS5 v18] FTS5 hygiene migration complete: {} rows", total);
        }

        // Swap tables
        rc = db.execute(R"(
            DROP TABLE IF EXISTS documents_fts;
            ALTER TABLE documents_fts_new RENAME TO documents_fts;
        )");
        if (!rc)
            return rc;
        return rc;
    };

    m.downFunc = [](Database& db) -> Result<void> {
        // Rollback: recreate with content_type for backward compatibility
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        Result<void> rc;
        (void)db.execute("DROP TABLE IF EXISTS documents_fts_new;");

        rc = db.execute(R"(
            CREATE VIRTUAL TABLE IF NOT EXISTS documents_fts_new USING fts5(
                content,
                title,
                content_type,
                tokenize='porter unicode61 tokenchars ''_-'''
            );
        )");
        if (!rc)
            return rc;

        auto countStmtRes = db.prepare(R"(
            SELECT COUNT(*) FROM documents WHERE content_extracted = 1
        )");
        if (!countStmtRes)
            return countStmtRes.error();
        {
            auto stmt = std::move(countStmtRes).value();
            auto step = stmt.step();
            if (!step)
                return step.error();
            std::int64_t total = 0;
            if (step.value()) {
                total = stmt.getInt64(0);
            }
            const std::int64_t kChunk = 10000;
            for (std::int64_t offset = 0; offset < total; offset += kChunk) {
                auto ins = db.prepare(R"(
                    INSERT OR REPLACE INTO documents_fts_new (rowid, content, title, content_type)
                    SELECT d.id,
                           COALESCE(dc.content_text, ''),
                           d.file_name,
                           COALESCE(d.mime_type, '')
                    FROM documents d
                    LEFT JOIN document_content dc ON dc.document_id = d.id
                    WHERE d.content_extracted = 1
                    ORDER BY d.id
                    LIMIT ? OFFSET ?
                )");
                if (!ins)
                    return ins.error();
                auto q = std::move(ins).value();
                auto b1 = q.bind(1, static_cast<std::int64_t>(kChunk));
                if (!b1)
                    return b1;
                auto b2 = q.bind(2, offset);
                if (!b2)
                    return b2;
                auto ex = q.execute();
                if (!ex)
                    return ex;
            }
        }

        rc = db.execute(R"(
            DROP TABLE IF EXISTS documents_fts;
            ALTER TABLE documents_fts_new RENAME TO documents_fts;
        )");
        return rc;
    };

    return m;
}

Migration YamsMetadataMigrations::renameDocEntitiesToKgDocEntities() {
    Migration m;
    m.version = 19;
    m.name = "Rename doc_entities to kg_doc_entities";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        // Check if old table exists
        auto oldExists = db.tableExists("doc_entities");
        if (!oldExists)
            return oldExists.error();

        // Check if new table exists
        auto newExists = db.tableExists("kg_doc_entities");
        if (!newExists)
            return newExists.error();

        if (oldExists.value() && !newExists.value()) {
            // Rename old table to new name
            auto rc = db.execute("ALTER TABLE doc_entities RENAME TO kg_doc_entities;");
            if (!rc)
                return rc;

            // Rename indexes
            (void)db.execute("DROP INDEX IF EXISTS idx_doc_entities_document;");
            (void)db.execute("DROP INDEX IF EXISTS idx_doc_entities_node;");
            auto idx1 = db.execute("CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_document ON "
                                   "kg_doc_entities(document_id);");
            if (!idx1)
                return idx1;
            auto idx2 = db.execute(
                "CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_node ON kg_doc_entities(node_id);");
            if (!idx2)
                return idx2;

            spdlog::info("Renamed doc_entities to kg_doc_entities");
        } else if (!oldExists.value() && !newExists.value()) {
            // Neither exists - create the new table (shouldn't happen if v7 ran, but be safe)
            auto rc = db.execute(R"(
                CREATE TABLE IF NOT EXISTS kg_doc_entities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    document_id INTEGER NOT NULL,
                    entity_text TEXT NOT NULL,
                    node_id INTEGER,
                    start_offset INTEGER,
                    end_offset INTEGER,
                    confidence REAL,
                    extractor TEXT,
                    FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE,
                    FOREIGN KEY (node_id) REFERENCES kg_nodes(id) ON DELETE SET NULL
                );
                CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_document ON kg_doc_entities(document_id);
                CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_node ON kg_doc_entities(node_id);
            )");
            if (!rc)
                return rc;
            spdlog::info("Created kg_doc_entities table");
        }
        // If kg_doc_entities already exists, nothing to do

        return Result<void>();
    };

    m.downFunc = [](Database& db) -> Result<void> {
        // Reverse: rename kg_doc_entities back to doc_entities
        auto newExists = db.tableExists("kg_doc_entities");
        if (newExists && newExists.value()) {
            (void)db.execute("DROP INDEX IF EXISTS idx_kg_doc_entities_document;");
            (void)db.execute("DROP INDEX IF EXISTS idx_kg_doc_entities_node;");
            auto rc = db.execute("ALTER TABLE kg_doc_entities RENAME TO doc_entities;");
            if (!rc)
                return rc;
            (void)db.execute("CREATE INDEX IF NOT EXISTS idx_doc_entities_document ON "
                             "doc_entities(document_id);");
            (void)db.execute(
                "CREATE INDEX IF NOT EXISTS idx_doc_entities_node ON doc_entities(node_id);");
        }
        return Result<void>();
    };

    return m;
}

Migration YamsMetadataMigrations::createSessionIndexes() {
    Migration m;
    m.version = 20;
    m.name = "Add session_id index for session-isolated memory";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_metadata_session_id
            ON metadata(key, value) WHERE key = 'session_id';
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_metadata_session_id;
    )";

    return m;
}

Migration YamsMetadataMigrations::createRepairTrackingSchema() {
    Migration m;
    m.version = 21;
    m.name = "Add repair tracking fields to documents";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        std::unordered_set<std::string> cols;
        if (auto ti = db.prepare("PRAGMA table_info(documents)"); ti) {
            auto stmt = std::move(ti).value();
            while (true) {
                auto s = stmt.step();
                if (!s)
                    break;
                if (!s.value())
                    break;
                cols.insert(stmt.getString(1));
            }
        }

        auto add_col = [&](const std::string& name, const std::string& ddl) -> Result<void> {
            if (!cols.count(name)) {
                return db.execute("ALTER TABLE documents ADD COLUMN " + ddl);
            }
            return Result<void>();
        };

        if (auto r = add_col("repair_status", "repair_status TEXT DEFAULT 'pending'"); !r)
            return r;
        if (auto r = add_col("repair_attempted_at", "repair_attempted_at INTEGER"); !r)
            return r;
        if (auto r = add_col("repair_attempts", "repair_attempts INTEGER DEFAULT 0"); !r)
            return r;

        if (auto r = db.execute("CREATE INDEX IF NOT EXISTS idx_documents_repair_status ON "
                                "documents(repair_status)");
            !r)
            return r;

        spdlog::info("v21: Added repair tracking fields to documents table");
        return Result<void>();
    };

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_documents_repair_status;
    )";

    return m;
}

Migration YamsMetadataMigrations::createSymbolExtractionStateSchema() {
    Migration m;
    m.version = 22;
    m.name = "Create symbol extraction state tracking schema";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Tracks symbol extraction state per document to enable versioned dedupe.
        -- This avoids re-extraction when:
        --   1. Extraction already completed (even with 0 symbols)
        --   2. Extractor version hasn't changed
        CREATE TABLE IF NOT EXISTS document_symbol_extraction_state (
            document_id INTEGER PRIMARY KEY,
            extractor_id TEXT NOT NULL,           -- e.g., "symbol_extractor_treesitter:v1"
            extractor_config_hash TEXT,           -- hash of grammar/config versions (optional)
            extracted_at INTEGER NOT NULL,        -- unix timestamp
            status TEXT NOT NULL DEFAULT 'complete',  -- complete|failed|pending
            entity_count INTEGER DEFAULT 0,       -- number of symbols/entities extracted
            error_message TEXT,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE
        );

        CREATE INDEX IF NOT EXISTS idx_symbol_extraction_state_extractor
            ON document_symbol_extraction_state(extractor_id);
        CREATE INDEX IF NOT EXISTS idx_symbol_extraction_state_status
            ON document_symbol_extraction_state(status);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_symbol_extraction_state_status;
        DROP INDEX IF EXISTS idx_symbol_extraction_state_extractor;
        DROP TABLE IF EXISTS document_symbol_extraction_state;
    )";

    return m;
}

Migration YamsMetadataMigrations::createMetadataAggregationIndexes() {
    Migration m;
    m.version = 23;
    m.name = "Add metadata aggregation indexes";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_metadata_key_value
            ON metadata(key, value);
        CREATE INDEX IF NOT EXISTS idx_metadata_key_value_doc
            ON metadata(key, value, document_id);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_metadata_key_value;
        DROP INDEX IF EXISTS idx_metadata_key_value_doc;
    )";

    return m;
}

Migration YamsMetadataMigrations::createSymSpellSchema() {
    Migration m;
    m.version = 24;
    m.name = "Create SymSpell fuzzy search tables";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- SymSpell dictionary terms table
        -- Stores original terms with their frequencies for fuzzy matching
        CREATE TABLE IF NOT EXISTS symspell_terms (
            id INTEGER PRIMARY KEY,
            term TEXT UNIQUE NOT NULL,
            frequency INTEGER DEFAULT 1,
            created_at INTEGER DEFAULT (unixepoch())
        );

        -- SymSpell delete variants table
        -- Maps delete hashes to term IDs for O(1) lookup during fuzzy search
        -- WITHOUT ROWID saves ~30% storage for this lookup-only table
        CREATE TABLE IF NOT EXISTS symspell_deletes (
            delete_hash INTEGER NOT NULL,
            term_id INTEGER NOT NULL,
            FOREIGN KEY (term_id) REFERENCES symspell_terms(id) ON DELETE CASCADE,
            PRIMARY KEY (delete_hash, term_id)
        ) WITHOUT ROWID;

        -- Index for fast hash lookups (the core SymSpell query pattern)
        CREATE INDEX IF NOT EXISTS idx_symspell_deletes_hash 
            ON symspell_deletes(delete_hash);
        
        -- Index for term lookups by text (for frequency updates and exact matches)
        CREATE INDEX IF NOT EXISTS idx_symspell_terms_term 
            ON symspell_terms(term);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_symspell_terms_term;
        DROP INDEX IF EXISTS idx_symspell_deletes_hash;
        DROP TABLE IF EXISTS symspell_deletes;
        DROP TABLE IF EXISTS symspell_terms;
    )";

    return m;
}

Migration YamsMetadataMigrations::createTermStatsSchema() {
    Migration m;
    m.version = 25;
    m.name = "Create term statistics table for IDF computation";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        -- Term statistics table for IDF computation and query term weighting
        -- Populated incrementally during FTS5 indexing
        -- Enables dense-first retrieval with learned sparse term importance
        CREATE TABLE IF NOT EXISTS term_stats (
            term TEXT PRIMARY KEY NOT NULL,
            document_frequency INTEGER DEFAULT 0,  -- Number of documents containing this term
            collection_frequency INTEGER DEFAULT 0, -- Total occurrences across all documents
            last_updated INTEGER DEFAULT (unixepoch())
        ) WITHOUT ROWID;

        -- Index for efficient IDF lookups during query processing
        CREATE INDEX IF NOT EXISTS idx_term_stats_df
            ON term_stats(document_frequency DESC);

        -- Materialized corpus-level statistics for fast IDF computation
        -- Updated via trigger when term_stats changes
        CREATE TABLE IF NOT EXISTS corpus_term_stats (
            id INTEGER PRIMARY KEY CHECK (id = 1),  -- Singleton row
            total_documents INTEGER DEFAULT 0,
            total_terms INTEGER DEFAULT 0,
            avg_document_length REAL DEFAULT 0.0,
            last_updated INTEGER DEFAULT (unixepoch())
        );

        -- Initialize singleton row
        INSERT OR IGNORE INTO corpus_term_stats (id) VALUES (1);
    )";

    m.downSQL = R"(
        DROP TABLE IF EXISTS corpus_term_stats;
        DROP INDEX IF EXISTS idx_term_stats_df;
        DROP TABLE IF EXISTS term_stats;
    )";

    return m;
}

Migration YamsMetadataMigrations::repairSymbolMetadataUniqueness() {
    Migration m;
    m.version = 26;
    m.name = "Repair symbol_metadata uniqueness";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        auto tableExists = db.tableExists("symbol_metadata");
        if (!tableExists)
            return tableExists.error();
        if (!tableExists.value())
            return Result<void>();

        auto dedupeRc = db.execute(R"(
            DELETE FROM symbol_metadata
            WHERE symbol_id NOT IN (
                SELECT symbol_id FROM (
                    SELECT symbol_id,
                           ROW_NUMBER() OVER (
                               PARTITION BY document_hash, qualified_name
                               ORDER BY symbol_id DESC
                           ) AS rn
                    FROM symbol_metadata
                ) AS ranked
                WHERE rn = 1
            )
        )");
        if (!dedupeRc)
            return dedupeRc;

        auto indexRc = db.execute(R"(
            CREATE UNIQUE INDEX IF NOT EXISTS ux_symbol_document_qualified
                ON symbol_metadata(document_hash, qualified_name)
        )");
        if (!indexRc)
            return indexRc;

        return Result<void>();
    };

    m.downSQL = R"(
        DROP INDEX IF EXISTS ux_symbol_document_qualified;
    )";

    return m;
}

Migration YamsMetadataMigrations::optimizeValueCountsQuery() {
    Migration m;
    m.version = 27;
    m.name = "Optimize metadata value counts query";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_metadata_aggregation_filtered
            ON metadata(key, value)
            WHERE value != '';

        CREATE TABLE IF NOT EXISTS metadata_value_counts (
            key TEXT NOT NULL,
            value TEXT NOT NULL,
            count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (key, value)
        );

        CREATE INDEX IF NOT EXISTS idx_metadata_value_counts_key_count
            ON metadata_value_counts(key, count DESC, value);

        INSERT INTO metadata_value_counts (key, value, count)
        SELECT key, value, COUNT(*)
        FROM metadata
        WHERE value IS NOT NULL AND value != ''
        GROUP BY key, value
        ON CONFLICT(key, value) DO UPDATE SET count = excluded.count;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_insert
        AFTER INSERT ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != ''
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_delete
        AFTER DELETE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != ''
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_old
        AFTER UPDATE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != '' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_new
        AFTER UPDATE ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != '' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;
    )";

    m.downSQL = R"(
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_new;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_old;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_delete;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_insert;
        DROP INDEX IF EXISTS idx_metadata_value_counts_key_count;
        DROP TABLE IF EXISTS metadata_value_counts;
        DROP INDEX IF EXISTS idx_metadata_aggregation_filtered;
    )";

    return m;
}

Migration YamsMetadataMigrations::createFeedbackEventsSchema() {
    Migration m;
    m.version = 28;
    m.name = "Create feedback events table for retrieval control loop";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE TABLE IF NOT EXISTS feedback_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            trace_id TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            source TEXT NOT NULL,
            event_type TEXT NOT NULL,
            payload_json TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_feedback_events_trace_id
            ON feedback_events(trace_id);
        CREATE INDEX IF NOT EXISTS idx_feedback_events_event_type_time
            ON feedback_events(event_type, created_at DESC);
        CREATE INDEX IF NOT EXISTS idx_feedback_events_created_at
            ON feedback_events(created_at DESC);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_feedback_events_created_at;
        DROP INDEX IF EXISTS idx_feedback_events_event_type_time;
        DROP INDEX IF EXISTS idx_feedback_events_trace_id;
        DROP TABLE IF EXISTS feedback_events;
    )";

    return m;
}

Migration YamsMetadataMigrations::addListSortCompositeIndex() {
    Migration m;
    m.version = 29;
    m.name = "Add composite index for list sort path";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_documents_indexed_id
            ON documents(indexed_time DESC, id DESC);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_documents_indexed_id;
    )";

    return m;
}

Migration YamsMetadataMigrations::migrateLegacyPathNodePrefixes() {
    Migration m;
    m.version = 30;
    m.name = "Migrate legacy file and dir node key prefixes to path namespace";
    m.created = std::chrono::system_clock::now();

    m.upFunc = [](Database& db) -> Result<void> {
        auto hasKgNodes = db.tableExists("kg_nodes");
        if (!hasKgNodes) {
            return hasKgNodes.error();
        }
        if (!hasKgNodes.value()) {
            return Result<void>();
        }

        auto updateFiles = db.execute(R"(
            UPDATE kg_nodes
               SET node_key = 'path:file:' || substr(node_key, 6)
             WHERE node_key LIKE 'file:%'
        )");
        if (!updateFiles) {
            return updateFiles;
        }

        auto updateDirs = db.execute(R"(
            UPDATE kg_nodes
               SET node_key = 'path:dir:' || substr(node_key, 5)
             WHERE node_key LIKE 'dir:%'
        )");
        if (!updateDirs) {
            return updateDirs;
        }

        spdlog::info("v30: Migrated legacy file:/dir: node keys to path:file:/path:dir:");
        return Result<void>();
    };

    m.downFunc = [](Database& db) -> Result<void> {
        auto hasKgNodes = db.tableExists("kg_nodes");
        if (!hasKgNodes) {
            return hasKgNodes.error();
        }
        if (!hasKgNodes.value()) {
            return Result<void>();
        }

        auto revertFiles = db.execute(R"(
            UPDATE kg_nodes
               SET node_key = 'file:' || substr(node_key, 11)
             WHERE node_key LIKE 'path:file:%'
        )");
        if (!revertFiles) {
            return revertFiles;
        }

        auto revertDirs = db.execute(R"(
            UPDATE kg_nodes
               SET node_key = 'dir:' || substr(node_key, 10)
             WHERE node_key LIKE 'path:dir:%'
        )");
        if (!revertDirs) {
            return revertDirs;
        }

        return Result<void>();
    };

    return m;
}

Migration YamsMetadataMigrations::createSemanticDuplicateSchema() {
    Migration m;
    m.version = 31;
    m.name = "Create semantic duplicate persistence schema";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE TABLE IF NOT EXISTS semantic_duplicate_groups (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_key TEXT NOT NULL UNIQUE,
            algorithm_version TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'suggested',
            review_state TEXT NOT NULL DEFAULT 'pending',
            canonical_document_id INTEGER,
            member_count INTEGER NOT NULL DEFAULT 0,
            max_pair_score REAL DEFAULT 0,
            threshold REAL,
            evidence_json TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            last_computed_at INTEGER NOT NULL,
            FOREIGN KEY (canonical_document_id) REFERENCES documents(id) ON DELETE SET NULL
        );

        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_groups_status
            ON semantic_duplicate_groups(status);
        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_groups_review_state
            ON semantic_duplicate_groups(review_state);
        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_groups_canonical_document
            ON semantic_duplicate_groups(canonical_document_id);
        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_groups_updated_at
            ON semantic_duplicate_groups(updated_at DESC, id DESC);

        CREATE TABLE IF NOT EXISTS semantic_duplicate_group_members (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL,
            document_id INTEGER NOT NULL,
            role TEXT NOT NULL,
            similarity_to_canonical REAL,
            title_overlap REAL,
            path_overlap REAL,
            pair_score REAL,
            decision TEXT NOT NULL DEFAULT 'unknown',
            reason TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            FOREIGN KEY (group_id) REFERENCES semantic_duplicate_groups(id) ON DELETE CASCADE,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE,
            UNIQUE(group_id, document_id)
        );

        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_group_members_group
            ON semantic_duplicate_group_members(group_id);
        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_group_members_document
            ON semantic_duplicate_group_members(document_id);
        CREATE INDEX IF NOT EXISTS idx_semantic_duplicate_group_members_role
            ON semantic_duplicate_group_members(role);
    )";

    m.downSQL = R"(
        DROP TABLE IF EXISTS semantic_duplicate_group_members;
        DROP TABLE IF EXISTS semantic_duplicate_groups;
    )";

    return m;
}

Migration YamsMetadataMigrations::createKgEdgesUniqueIndex() {
    Migration m;
    m.version = 32;
    m.name = "Add unique index on kg_edges (src_node_id, dst_node_id, relation)";
    m.created = std::chrono::system_clock::now();

    // Audit fix B. The legacy `addEdgesUnique` ran `INSERT WHERE NOT EXISTS`
    // per edge, which does an O(E) sub-query per insert. With this index the
    // hot path uses `INSERT OR IGNORE` and SQLite enforces uniqueness via the
    // index probe (O(log E) per edge). Any pre-existing duplicate rows are
    // collapsed by the dedupe DELETE below so the unique index can be created.
    m.upSQL = R"(
        DELETE FROM kg_edges
            WHERE rowid NOT IN (
                SELECT MIN(rowid)
                FROM kg_edges
                GROUP BY src_node_id, dst_node_id, relation
            );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_kg_edges_uq
            ON kg_edges(src_node_id, dst_node_id, relation);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_kg_edges_uq;
    )";

    return m;
}

Migration YamsMetadataMigrations::createMetadataCompositeIndexes() {
    Migration m;
    m.version = 33;
    m.name = "Composite indexes for metadata and kg_doc_entities hot paths";
    m.created = std::chrono::system_clock::now();

    // Audit fixes M2 + M4. Both targets show up in bulk-ingest profiling:
    //   M2: setMetadataBatch's per-doc tag-count check filters by
    //       (document_id, key) — without a composite, SQLite scans the
    //       per-doc partition and applies the key filter post-load.
    //   M4: kg_doc_entities's per-doc COUNT(*) + SUM(CASE) for extractor
    //       categories does the same dance. The composite lets SQLite
    //       evaluate the LIKE 'gliner%' prefix as an indexed range.
    // Both indexes are additive; existing indexes (idx_metadata_document,
    // idx_metadata_key, idx_kg_doc_entities_*) stay in place and continue
    // to serve their narrower lookup paths.
    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_metadata_doc_key
            ON metadata(document_id, key);
        CREATE INDEX IF NOT EXISTS idx_kg_doc_entities_doc_extractor
            ON kg_doc_entities(document_id, extractor);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_kg_doc_entities_doc_extractor;
        DROP INDEX IF EXISTS idx_metadata_doc_key;
    )";

    return m;
}

Migration YamsMetadataMigrations::createKgEdgesSemanticNeighborOrderIndex() {
    Migration m;
    m.version = 34;
    m.name = "Cover ordered semantic neighbor adjacency reads";
    m.created = std::chrono::system_clock::now();

    // Graph-backed search/grep asks for the strongest outgoing semantic neighbors
    // for a seed document. This covering order lets SQLite satisfy
    // WHERE src_node_id=? AND relation=? ORDER BY weight DESC, created_time DESC.
    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_kg_edges_src_rel_weight_time
            ON kg_edges(src_node_id, relation, weight DESC, created_time DESC, id DESC);
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_kg_edges_src_rel_weight_time;
    )";

    return m;
}

Migration YamsMetadataMigrations::optimizeDocumentsPathFtsUpdateTrigger() {
    Migration m;
    m.version = 35;
    m.name = "Avoid path FTS churn on non-path document updates";
    m.created = std::chrono::system_clock::now();

    auto recreateTrigger = [](Database& db, bool restrictToPathChanges) -> Result<void> {
        auto dropResult = db.execute("DROP TRIGGER IF EXISTS documents_au");
        if (!dropResult) {
            return dropResult.error();
        }

        auto ftsExistsResult = db.tableExists("documents_path_fts");
        if (!ftsExistsResult) {
            return ftsExistsResult.error();
        }
        if (!ftsExistsResult.value()) {
            spdlog::info("v35: documents_path_fts absent; skipping documents_au recreation.");
            return Result<void>();
        }

        const char* triggerSql = restrictToPathChanges ? R"(
            CREATE TRIGGER IF NOT EXISTS documents_au
            AFTER UPDATE ON documents
            WHEN old.file_path IS NOT new.file_path BEGIN
                INSERT INTO documents_path_fts(documents_path_fts, rowid, file_path)
                VALUES('delete', old.id, old.file_path);
                INSERT INTO documents_path_fts(rowid, file_path)
                VALUES(new.id, new.file_path);
            END;
        )"
                                                       : R"(
            CREATE TRIGGER IF NOT EXISTS documents_au
            AFTER UPDATE ON documents BEGIN
                INSERT INTO documents_path_fts(documents_path_fts, rowid, file_path)
                VALUES('delete', old.id, old.file_path);
                INSERT INTO documents_path_fts(rowid, file_path)
                VALUES(new.id, new.file_path);
            END;
        )";

        auto createResult = db.execute(triggerSql);
        if (!createResult) {
            return createResult.error();
        }
        return Result<void>();
    };

    m.upFunc = [recreateTrigger](Database& db) -> Result<void> {
        return recreateTrigger(db, true);
    };
    m.downFunc = [recreateTrigger](Database& db) -> Result<void> {
        return recreateTrigger(db, false);
    };

    return m;
}

Migration YamsMetadataMigrations::createSymbolMetadataTrigramFts() {
    Migration m;
    m.version = 36;
    m.name = "Add trigram FTS for symbol metadata lookup";
    m.created = std::chrono::system_clock::now();

    m.upSQL = R"(
        CREATE VIRTUAL TABLE IF NOT EXISTS symbol_metadata_fts USING fts5(
            file_path,
            symbol_name,
            qualified_name,
            content='symbol_metadata',
            content_rowid='symbol_id',
            tokenize='trigram'
        );

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_ai AFTER INSERT ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(rowid, file_path, symbol_name, qualified_name)
            VALUES (new.symbol_id, new.file_path, new.symbol_name, new.qualified_name);
        END;

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_ad AFTER DELETE ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(
                symbol_metadata_fts, rowid, file_path, symbol_name, qualified_name
            ) VALUES (
                'delete', old.symbol_id, old.file_path, old.symbol_name, old.qualified_name
            );
        END;

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_au AFTER UPDATE ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(
                symbol_metadata_fts, rowid, file_path, symbol_name, qualified_name
            ) VALUES (
                'delete', old.symbol_id, old.file_path, old.symbol_name, old.qualified_name
            );
            INSERT INTO symbol_metadata_fts(rowid, file_path, symbol_name, qualified_name)
            VALUES (new.symbol_id, new.file_path, new.symbol_name, new.qualified_name);
        END;

        INSERT INTO symbol_metadata_fts(symbol_metadata_fts) VALUES('rebuild');
    )";

    m.downSQL = R"(
        DROP TRIGGER IF EXISTS symbol_metadata_au;
        DROP TRIGGER IF EXISTS symbol_metadata_ad;
        DROP TRIGGER IF EXISTS symbol_metadata_ai;
        DROP TABLE IF EXISTS symbol_metadata_fts;
    )";

    return m;
}

Migration YamsMetadataMigrations::createDocumentGraphCleanupIndexes() {
    Migration m;
    m.version = 37;
    m.name = "Index document graph cleanup properties";
    m.created = std::chrono::system_clock::now();

    // Graph properties historically accepted opaque plugin text. Guard json_extract so index
    // creation and later writes remain valid for those rows while JSON rows stay indexed.
    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_kg_nodes_document_hash
            ON kg_nodes(
                CASE WHEN json_valid(properties)
                     THEN json_extract(properties, '$.document_hash') END
            )
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.document_hash') END IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_kg_nodes_file_path
            ON kg_nodes(
                CASE WHEN json_valid(properties)
                     THEN json_extract(properties, '$.file_path') END
            )
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.file_path') END IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_kg_nodes_source_file
            ON kg_nodes(
                CASE WHEN json_valid(properties)
                     THEN json_extract(properties, '$.source_file') END
            )
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.source_file') END IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_kg_edges_source_file
            ON kg_edges(
                CASE WHEN json_valid(properties)
                     THEN json_extract(properties, '$.source_file') END
            )
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.source_file') END IS NOT NULL;
    )";

    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_kg_edges_source_file;
        DROP INDEX IF EXISTS idx_kg_nodes_source_file;
        DROP INDEX IF EXISTS idx_kg_nodes_file_path;
        DROP INDEX IF EXISTS idx_kg_nodes_document_hash;
    )";

    return m;
}

Migration YamsMetadataMigrations::createEmbeddingDerivations() {
    Migration m;
    m.version = 38;
    m.name = "Track local embedding derivation attempts";
    m.created = std::chrono::system_clock::now();
    m.upSQL = R"(
        CREATE TABLE document_embedding_derivations (
            document_id INTEGER PRIMARY KEY REFERENCES documents(id) ON DELETE CASCADE,
            generation TEXT NOT NULL,
            recipe TEXT NOT NULL,
            completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0, 1))
        );
        CREATE TRIGGER embedding_derivation_content_insert AFTER INSERT ON document_content
        BEGIN
            UPDATE document_embedding_derivations
            SET generation = lower(hex(randomblob(16))), completed = 0
            WHERE document_id = NEW.document_id;
        END;
        CREATE TRIGGER embedding_derivation_content_update AFTER UPDATE ON document_content
        WHEN OLD.content_text IS NOT NEW.content_text
          OR OLD.extraction_method IS NOT NEW.extraction_method
          OR OLD.language IS NOT NEW.language
          OR OLD.document_id IS NOT NEW.document_id
        BEGIN
            UPDATE document_embedding_derivations
            SET generation = lower(hex(randomblob(16))), completed = 0
            WHERE document_id IN (OLD.document_id, NEW.document_id);
        END;
        CREATE TRIGGER embedding_derivation_content_delete AFTER DELETE ON document_content
        BEGIN
            UPDATE document_embedding_derivations
            SET generation = lower(hex(randomblob(16))), completed = 0
            WHERE document_id = OLD.document_id;
        END;
    )";
    m.downSQL = R"(
        DROP TRIGGER IF EXISTS embedding_derivation_content_delete;
        DROP TRIGGER IF EXISTS embedding_derivation_content_update;
        DROP TRIGGER IF EXISTS embedding_derivation_content_insert;
        DROP TABLE IF EXISTS document_embedding_derivations;
    )";
    return m;
}

Migration YamsMetadataMigrations::invalidateEmbeddingReadinessOnContentChanges() {
    Migration m;
    m.version = 39;
    m.name = "Invalidate embedding readiness with extracted inputs";
    m.created = std::chrono::system_clock::now();
    m.upSQL = R"(
        UPDATE document_embeddings_status
        SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
        WHERE has_embedding = 1 AND EXISTS (
            SELECT 1 FROM document_embedding_derivations a
            WHERE a.document_id = document_embeddings_status.document_id AND a.completed = 0
        );
        CREATE TRIGGER embedding_readiness_content_insert AFTER INSERT ON document_content
        BEGIN
            UPDATE document_embeddings_status
            SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
            WHERE document_id = NEW.document_id AND has_embedding = 1;
        END;
        CREATE TRIGGER embedding_readiness_content_update AFTER UPDATE ON document_content
        WHEN OLD.content_text IS NOT NEW.content_text
          OR OLD.extraction_method IS NOT NEW.extraction_method
          OR OLD.language IS NOT NEW.language
          OR OLD.document_id IS NOT NEW.document_id
        BEGIN
            UPDATE document_embeddings_status
            SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
            WHERE document_id IN (OLD.document_id, NEW.document_id) AND has_embedding = 1;
        END;
        CREATE TRIGGER embedding_readiness_content_delete AFTER DELETE ON document_content
        BEGIN
            UPDATE document_embeddings_status
            SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
            WHERE document_id = OLD.document_id AND has_embedding = 1;
        END;
    )";
    m.downSQL = R"(
        DROP TRIGGER IF EXISTS embedding_readiness_content_delete;
        DROP TRIGGER IF EXISTS embedding_readiness_content_update;
        DROP TRIGGER IF EXISTS embedding_readiness_content_insert;
    )";
    return m;
}

Migration YamsMetadataMigrations::dropSymbolExtractionSubsystem() {
    Migration m;
    m.version = 40;
    m.name = "Drop symbol extraction subsystem tables and graph nodes";
    m.created = std::chrono::system_clock::now();
    m.upSQL = R"(
        -- 1. Drop symbol tables and triggers
        DROP TRIGGER IF EXISTS symbol_metadata_au;
        DROP TRIGGER IF EXISTS symbol_metadata_ad;
        DROP TRIGGER IF EXISTS symbol_metadata_ai;
        DROP TABLE IF EXISTS symbol_metadata_fts;
        DROP TABLE IF EXISTS symbol_metadata;
        DROP TABLE IF EXISTS document_symbol_extraction_state;

        -- 2. Identify what the symbol extractor wrote. Graph ingest (MCP/IPC) accepts any node
        -- type and relation, so type or relation names alone would also delete user data such
        -- as a 'class' node or an 'implements' edge. Extractor nodes are recognised by
        -- provenance or by the key shapes it produced:
        --   <kind>:<qualified>@<file>[@snap:<hash>]   canonical and version symbol nodes
        --   symbol_ref:<name>                          unresolved reference nodes
        -- plus any node its kg_doc_entities rows point at.
        CREATE TEMP TABLE m40_symbol_nodes AS
        SELECT id FROM kg_nodes
        WHERE node_key NOT LIKE 'nl_entity:%' AND (
            (type = 'symbol_reference' AND node_key LIKE 'symbol_ref:%')
            OR (type IN (
                'function', 'function_version', 'field', 'field_version',
                'struct', 'struct_version', 'class', 'class_version',
                'enum', 'enum_version', 'interface', 'interface_version',
                'trait', 'trait_version', 'method', 'method_version',
                'variable', 'variable_version'
            ) AND node_key LIKE (CASE WHEN type LIKE '%\_version' ESCAPE '\'
                                      THEN substr(type, 1, length(type) - 8)
                                      ELSE type END) || ':%@%')
            OR id IN (SELECT node_id FROM kg_doc_entities
                      WHERE node_id IS NOT NULL
                        AND extractor IN ('symbol_extractor_v1', 'treesitter'))
        );

        -- 3. Delete extractor edges: tagged with the extractor, or touching an extractor node.
        DELETE FROM kg_edges
        WHERE (CASE WHEN json_valid(properties)
                    THEN json_extract(properties, '$.extractor') END)
                  IN ('symbol_extractor_v1', 'treesitter')
           OR src_node_id IN (SELECT id FROM m40_symbol_nodes)
           OR dst_node_id IN (SELECT id FROM m40_symbol_nodes);

        -- 4. Delete symbol aliases and orphaned aliases
        DELETE FROM kg_aliases WHERE node_id IN (SELECT id FROM m40_symbol_nodes)
            OR node_id NOT IN (SELECT id FROM kg_nodes);

        -- 5. Delete document entities from symbol extractor
        DELETE FROM kg_doc_entities WHERE extractor IN ('symbol_extractor_v1', 'treesitter');

        -- 6. Delete symbol nodes (NL entity nodes and user-ingested nodes are not in the set)
        DELETE FROM kg_nodes WHERE id IN (SELECT id FROM m40_symbol_nodes);
        DROP TABLE m40_symbol_nodes;

        -- 7. Prune historical topology snapshot nodes, keeping the one the latest pointer names.
        -- Only prune when the pointer is valid JSON and names a snapshot node that exists;
        -- otherwise leave every snapshot in place rather than orphaning the topology.
        DELETE FROM kg_nodes WHERE type = 'topology_snapshot'
          AND node_key != 'topology:snapshot:latest'
          AND EXISTS (
              SELECT 1 FROM kg_nodes AS keep
              WHERE keep.type = 'topology_snapshot'
                AND keep.node_key = (
                    SELECT 'topology:snapshot:' || json_extract(ptr.properties, '$.snapshot_id')
                    FROM kg_nodes AS ptr
                    WHERE ptr.node_key = 'topology:snapshot:latest'
                      AND json_valid(ptr.properties)
                      AND json_type(ptr.properties, '$.snapshot_id') = 'text')
          )
          AND node_key != (
              SELECT 'topology:snapshot:' || json_extract(ptr.properties, '$.snapshot_id')
              FROM kg_nodes AS ptr
              WHERE ptr.node_key = 'topology:snapshot:latest'
                AND json_valid(ptr.properties)
                AND json_type(ptr.properties, '$.snapshot_id') = 'text');
    )";

    m.downSQL = R"(
        CREATE TABLE IF NOT EXISTS symbol_metadata (
            symbol_id INTEGER PRIMARY KEY AUTOINCREMENT,
            document_hash TEXT NOT NULL,
            file_path TEXT NOT NULL,
            symbol_name TEXT NOT NULL,
            qualified_name TEXT NOT NULL,
            kind TEXT NOT NULL,
            start_line INTEGER,
            end_line INTEGER,
            start_offset INTEGER,
            end_offset INTEGER,
            return_type TEXT,
            parameters TEXT,
            documentation TEXT,
            FOREIGN KEY (document_hash) REFERENCES documents(sha256_hash) ON DELETE CASCADE,
            UNIQUE(document_hash, qualified_name)
        );
        CREATE TABLE IF NOT EXISTS document_symbol_extraction_state (
            document_id INTEGER PRIMARY KEY,
            extractor_id TEXT NOT NULL,
            extractor_config_hash TEXT,
            extracted_at INTEGER NOT NULL,
            status TEXT NOT NULL,
            entity_count INTEGER NOT NULL DEFAULT 0,
            error_message TEXT,
            FOREIGN KEY (document_id) REFERENCES documents(id) ON DELETE CASCADE
        );

        CREATE INDEX IF NOT EXISTS idx_symbol_name ON symbol_metadata(symbol_name);
        CREATE INDEX IF NOT EXISTS idx_symbol_document ON symbol_metadata(document_hash);
        CREATE INDEX IF NOT EXISTS idx_symbol_file_path ON symbol_metadata(file_path);
        CREATE INDEX IF NOT EXISTS idx_symbol_kind ON symbol_metadata(kind);
        CREATE INDEX IF NOT EXISTS idx_symbol_qualified ON symbol_metadata(qualified_name);
        CREATE UNIQUE INDEX IF NOT EXISTS ux_symbol_document_qualified ON symbol_metadata(document_hash, qualified_name);
        CREATE INDEX IF NOT EXISTS idx_symbol_extraction_state_extractor ON document_symbol_extraction_state(extractor_id);
        CREATE INDEX IF NOT EXISTS idx_symbol_extraction_state_status ON document_symbol_extraction_state(status);

        CREATE VIRTUAL TABLE IF NOT EXISTS symbol_metadata_fts USING fts5(
            file_path,
            symbol_name,
            qualified_name,
            content='symbol_metadata',
            content_rowid='symbol_id',
            tokenize='trigram'
        );

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_ai AFTER INSERT ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(rowid, file_path, symbol_name, qualified_name)
            VALUES (new.symbol_id, new.file_path, new.symbol_name, new.qualified_name);
        END;

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_ad AFTER DELETE ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(
                symbol_metadata_fts, rowid, file_path, symbol_name, qualified_name
            ) VALUES (
                'delete', old.symbol_id, old.file_path, old.symbol_name, old.qualified_name
            );
        END;

        CREATE TRIGGER IF NOT EXISTS symbol_metadata_au AFTER UPDATE ON symbol_metadata BEGIN
            INSERT INTO symbol_metadata_fts(
                symbol_metadata_fts, rowid, file_path, symbol_name, qualified_name
            ) VALUES (
                'delete', old.symbol_id, old.file_path, old.symbol_name, old.qualified_name
            );
            INSERT INTO symbol_metadata_fts(rowid, file_path, symbol_name, qualified_name)
            VALUES (new.symbol_id, new.file_path, new.symbol_name, new.qualified_name);
        END;
    )";
    return m;
}

Migration YamsMetadataMigrations::bypassTopologyMetadataValueCountsTriggers() {
    Migration m;
    m.version = 41;
    m.name = "Optimize metadata value counts triggers to bypass topology keys and prune legacy "
             "topology metadata";
    m.created = std::chrono::system_clock::now();
    m.upSQL = R"(
        -- 1. Recreate metadata_value_counts triggers to ignore topology keys
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_insert;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_delete;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_old;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_new;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_insert
        AFTER INSERT ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != '' AND NEW.key NOT GLOB 'topology.*'
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_delete
        AFTER DELETE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != '' AND OLD.key NOT GLOB 'topology.*'
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_old
        AFTER UPDATE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != '' AND OLD.key NOT GLOB 'topology.*' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_new
        AFTER UPDATE ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != '' AND NEW.key NOT GLOB 'topology.*' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;

        -- 2. Delete any existing topology keys from metadata_value_counts
        DELETE FROM metadata_value_counts WHERE key GLOB 'topology.*';

        -- 3. Prune redundant continuous/structural float metadata rows from metadata table
        DELETE FROM metadata WHERE key IN (
            'topology.parent_cluster_id',
            'topology.cluster_level',
            'topology.persistence_score',
            'topology.cohesion_score',
            'topology.bridge_score',
            'topology.role',
            'topology.overlap_cluster_ids_json'
        );
    )";

    m.downSQL = R"(
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_insert;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_delete;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_old;
        DROP TRIGGER IF EXISTS trg_metadata_value_counts_update_new;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_insert
        AFTER INSERT ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != ''
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_delete
        AFTER DELETE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != ''
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_old
        AFTER UPDATE ON metadata
        WHEN OLD.value IS NOT NULL AND OLD.value != '' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            UPDATE metadata_value_counts
            SET count = count - 1
            WHERE key = OLD.key AND value = OLD.value;
            DELETE FROM metadata_value_counts
            WHERE key = OLD.key AND value = OLD.value AND count <= 0;
        END;

        CREATE TRIGGER IF NOT EXISTS trg_metadata_value_counts_update_new
        AFTER UPDATE ON metadata
        WHEN NEW.value IS NOT NULL AND NEW.value != '' AND (OLD.key != NEW.key OR OLD.value != NEW.value)
        BEGIN
            INSERT INTO metadata_value_counts (key, value, count)
            VALUES (NEW.key, NEW.value, 1)
            ON CONFLICT(key, value) DO UPDATE SET count = count + 1;
        END;

        -- Restore the topology counts the up migration deleted, from the rows that remain.
        INSERT INTO metadata_value_counts (key, value, count)
        SELECT key, value, COUNT(*) FROM metadata
        WHERE key GLOB 'topology.*' AND value IS NOT NULL AND value != ''
        GROUP BY key, value
        ON CONFLICT(key, value) DO UPDATE SET count = excluded.count;
    )";
    return m;
}

Migration YamsMetadataMigrations::createDocumentSnapshotMembership() {
    Migration m;
    m.version = 42;
    m.name = "Record document snapshot membership in its own table";
    m.created = std::chrono::system_clock::now();
    // Membership was two metadata rows per (document, snapshot), snapshot_id:<id> and
    // snapshot_time:<id>, never pruned. This only creates the table so startup stays fast;
    // the repair service moves the legacy keys over in the background
    // (MetadataRepository::migrateLegacySnapshotKeys).
    m.upSQL = R"(
        CREATE TABLE IF NOT EXISTS document_snapshots (
            document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
            snapshot_id TEXT NOT NULL,
            snapshot_time INTEGER NOT NULL DEFAULT 0, -- unix epoch microseconds
            PRIMARY KEY (document_id, snapshot_id)
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_document_snapshots_snapshot
            ON document_snapshots(snapshot_id);
    )";
    // Rows already moved out of metadata are not restored; downgrade loses that history.
    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_document_snapshots_snapshot;
        DROP TABLE IF EXISTS document_snapshots;
    )";
    return m;
}

namespace {

// File names the removed grammar tooling wrote: libtree-sitter-<lang>.<so|dylib|dll> (plus
// MSVC import/export side files sharing the stem).
bool isLegacyGrammarLibrary(const std::filesystem::path& file) {
    const auto name = file.filename().string();
    return name.starts_with("libtree-sitter-") || name.starts_with("tree-sitter-");
}

void removeLegacyGrammarDirectory(const std::filesystem::path& dbPath) {
    namespace fs = std::filesystem;
    // Only a data directory's metadata database identifies a data directory; scratch or test
    // databases elsewhere must never delete their neighbours.
    if (dbPath.filename() != "yams.db" || dbPath.parent_path().empty()) {
        return;
    }
    const auto grammars = dbPath.parent_path() / "grammars";
    std::error_code ec;
    const auto status = fs::symlink_status(grammars, ec);
    if (ec || !fs::is_directory(status)) {
        // Missing, or a symlink (possibly pointing outside the data directory): leave it.
        return;
    }

    std::size_t removed = 0;
    std::uintmax_t freedBytes = 0;
    std::size_t kept = 0;
    for (fs::directory_iterator it(grammars, ec), end; !ec && it != end; it.increment(ec)) {
        std::error_code entryEc;
        const bool isFile = !it->is_symlink(entryEc) && it->is_regular_file(entryEc);
        if (!isFile || !isLegacyGrammarLibrary(it->path())) {
            ++kept;
            continue;
        }
        const auto bytes = it->file_size(entryEc);
        const auto counted = entryEc ? std::uintmax_t{0} : bytes;
        if (fs::remove(it->path(), entryEc)) {
            ++removed;
            freedBytes += counted;
        } else {
            ++kept;
        }
    }
    if (kept == 0 && !ec) {
        fs::remove(grammars, ec);
    }
    if (removed > 0) {
        spdlog::info("Removed {} unused tree-sitter grammar file(s) ({} KiB) from {}{}", removed,
                     freedBytes / 1024, grammars.string(),
                     kept > 0 ? "; other files there were left in place" : "");
    }
}

} // namespace

Migration YamsMetadataMigrations::createDocumentPathHeads() {
    Migration migration;
    migration.version = 44;
    migration.name = "Separate local path heads from content identity";
    migration.created = std::chrono::system_clock::now();
    // Additive and constant-time at startup: old corpus rows remain a read
    // fallback until explicit ingestion establishes their per-path heads.
    migration.upSQL = R"(
        CREATE TABLE document_path_heads (
            file_path TEXT PRIMARY KEY,
            document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
            file_name TEXT NOT NULL,
            file_extension TEXT NOT NULL,
            path_prefix TEXT NOT NULL,
            reverse_path TEXT NOT NULL,
            path_hash TEXT NOT NULL,
            parent_hash TEXT NOT NULL,
            path_depth INTEGER NOT NULL,
            revision INTEGER NOT NULL DEFAULT 1,
            indexed_time INTEGER NOT NULL,
            modified_time INTEGER NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            deleted INTEGER NOT NULL DEFAULT 0 CHECK(deleted IN (0, 1))
        );
        CREATE INDEX idx_document_path_heads_document ON document_path_heads(document_id, deleted);
        CREATE INDEX idx_document_path_heads_prefix ON document_path_heads(path_prefix, deleted);
    )";
    migration.downSQL = "DROP TABLE IF EXISTS document_path_heads;";
    return migration;
}

Migration YamsMetadataMigrations::createGrepTrigramIndex() {
    Migration m;
    m.version = 45;
    m.name = "Add a trigram index of grep-scanned bytes";
    m.created = std::chrono::system_clock::now();
    // Grep scans each document's stored bytes. This index holds, per document, the set of
    // trigrams in those bytes (no positions: detail=none), so grep can skip documents that
    // cannot contain a required literal. The coverage table records which content was indexed;
    // a document without a current row is always scanned, so a partial index never hides a
    // match. Additive and constant-time here: the index is filled in the background.
    m.upFunc = [](Database& db) -> Result<void> {
        if (auto created = db.execute(R"(
                CREATE TABLE IF NOT EXISTS grep_trigram_coverage (
                    document_id INTEGER PRIMARY KEY REFERENCES documents(id) ON DELETE CASCADE,
                    sha256_hash TEXT NOT NULL,
                    indexed_time INTEGER NOT NULL
                );
            )");
            !created) {
            return created.error();
        }
        auto fts5 = db.hasFTS5();
        if (!fts5) {
            return fts5.error();
        }
        if (!fts5.value()) {
            spdlog::info("[grep-trigram] FTS5 unavailable; grep keeps scanning every document");
            return {};
        }
        // contentless_delete (SQLite 3.43+) lets a contentless table delete rows by rowid; it
        // excludes columnsize=0. An older SQLite or one without the trigram tokenizer leaves the
        // index absent, and grep scans as before.
        if (auto created = db.execute(R"(
                CREATE VIRTUAL TABLE IF NOT EXISTS grep_trigram_fts USING fts5(
                    body, tokenize = 'trigram', detail = none, content = '',
                    contentless_delete = 1
                );
            )");
            !created) {
            spdlog::info("[grep-trigram] trigram index unavailable ({}); grep keeps scanning",
                         created.error().message);
        }
        return {};
    };
    m.downFunc = [](Database& db) -> Result<void> {
        if (auto dropped = db.execute("DROP TABLE IF EXISTS grep_trigram_fts"); !dropped) {
            return dropped.error();
        }
        return db.execute("DROP TABLE IF EXISTS grep_trigram_coverage");
    };
    return m;
}

Migration YamsMetadataMigrations::resetGrepTrigramIndex() {
    Migration m;
    m.version = 46;
    m.name = "Rebuild the grep trigram index past NUL bytes";
    m.created = std::chrono::system_clock::now();
    // The first fill stopped tokenizing each document at its first NUL byte but still recorded
    // the document as covered, so grep could skip binaries that contain a match. Which rows are
    // affected is not recorded, so empty the index; the background indexer refills it, and
    // grep scans every document until it does.
    m.upFunc = [](Database& db) -> Result<void> {
        auto exists = db.tableExists("grep_trigram_fts");
        if (!exists) {
            return exists.error();
        }
        if (exists.value()) {
            if (auto cleared = db.execute(
                    "INSERT INTO grep_trigram_fts(grep_trigram_fts) VALUES('delete-all')");
                !cleared) {
                return cleared.error();
            }
        }
        return db.execute("DELETE FROM grep_trigram_coverage");
    };
    // Nothing to restore: an empty index is valid for v45.
    m.downFunc = [](Database&) -> Result<void> { return {}; };
    return m;
}

namespace {

// Topology payloads larger than this are dropped before v47 rebuilds its indexes. SQLite
// refuses to read a value past SQLITE_LIMIT_LENGTH (1e9 bytes by default), so a snapshot that
// grew past it fails every index build and every UPDATE or DELETE of its row. 256 MiB stays
// well clear of that limit; a snapshot this large is also too slow to load to be useful.
constexpr std::int64_t kOversizedTopologyPayloadBytes = std::int64_t{256} * 1024 * 1024;

// Node keys and types written by src/topology/topology_metadata_store.cpp. Every one is a
// rebuildable cache: the next post-ingest topology build writes them again.
constexpr std::string_view kTopologySnapshotPrefix = "topology:snapshot:";
constexpr std::string_view kTopologyRoadsPrefix = "topology:roads:";
constexpr std::string_view kTopologyRouteFitPrefix = "topology:routefit:";
constexpr std::string_view kTopologyLatestKey = "topology:snapshot:latest";

/// Delete topology snapshots whose payload (or a sidecar's) is too large to read, with their
/// sidecars and the latest pointer when it names one of them. Sizes come from
/// octet_length(properties), which SQLite answers from the record header without loading the
/// value. Deleting a row also maintains every expression index over properties, which does
/// load it, so the kg_nodes indexes in `kgNodeIndexes` are dropped first; the caller recreates
/// them. A store with no oversized payload is left untouched.
Result<void> purgeOversizedTopologyPayloads(Database& db,
                                            const std::vector<const char*>& kgNodeIndexes) {
    std::int64_t threshold = kOversizedTopologyPayloadBytes;
    if (db.rawHandle() != nullptr) {
        // A connection with a lower limit cannot read rows between it and the constant either.
        const int limit = sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_LENGTH, -1);
        if (limit > 0) {
            threshold = std::min<std::int64_t>(threshold, limit);
        }
    }

    std::vector<std::string> snapshotIds;
    bool haveOctetLength = true;
    {
        static constexpr const char* kTopologyRows =
            "SELECT node_key FROM kg_nodes WHERE type IN ('topology_snapshot', "
            "'topology_road_snapshot', 'topology_route_fit_snapshot')";
        auto stmt = db.prepare(std::string(kTopologyRows) + " AND octet_length(properties) > ?");
        if (stmt) {
            if (auto bound = stmt.value().bind(1, threshold); !bound) {
                return bound.error();
            }
        } else {
            // octet_length() needs SQLite 3.43. Without it no size check avoids loading the
            // value, so treat every snapshot as oversized: topology is a cache.
            spdlog::warn("octet_length() unavailable ({}); removing every topology snapshot",
                         stmt.error().message);
            haveOctetLength = false;
            stmt = db.prepare(kTopologyRows);
            if (!stmt) {
                return stmt.error();
            }
        }
        while (true) {
            auto row = stmt.value().step();
            if (!row) {
                return row.error();
            }
            if (!row.value()) {
                break;
            }
            const std::string key = stmt.value().getString(0);
            for (const auto prefix :
                 {kTopologySnapshotPrefix, kTopologyRoadsPrefix, kTopologyRouteFitPrefix}) {
                if (key.size() > prefix.size() && key.compare(0, prefix.size(), prefix) == 0) {
                    snapshotIds.push_back(key.substr(prefix.size()));
                    break;
                }
            }
        }
    }
    if (snapshotIds.empty()) {
        return {};
    }
    std::sort(snapshotIds.begin(), snapshotIds.end());
    snapshotIds.erase(std::unique(snapshotIds.begin(), snapshotIds.end()), snapshotIds.end());

    spdlog::warn("Removing {} topology snapshot(s) with a payload over {} bytes; they are a "
                 "cache and rebuild after the next ingest",
                 snapshotIds.size(), threshold);
    for (const auto* index : kgNodeIndexes) {
        if (auto dropped = db.execute(std::string("DROP INDEX IF EXISTS ") + index); !dropped) {
            return dropped.error();
        }
    }

    // The pointer is a small JSON object; reading it is safe once the indexes are gone.
    std::string latestId;
    {
        auto stmt = db.prepare("SELECT CASE WHEN json_valid(properties) THEN "
                               "json_extract(properties, '$.snapshot_id') END "
                               "FROM kg_nodes WHERE node_key = ?");
        if (!stmt) {
            return stmt.error();
        }
        if (auto bound = stmt.value().bind(1, kTopologyLatestKey); !bound) {
            return bound.error();
        }
        auto row = stmt.value().step();
        if (!row) {
            return row.error();
        }
        if (row.value() && !stmt.value().isNull(0)) {
            latestId = stmt.value().getString(0);
        }
    }

    std::vector<std::string> keys;
    for (const auto& id : snapshotIds) {
        for (const auto prefix :
             {kTopologySnapshotPrefix, kTopologyRoadsPrefix, kTopologyRouteFitPrefix}) {
            keys.push_back(std::string(prefix) + id);
        }
    }
    if (!latestId.empty() && std::binary_search(snapshotIds.begin(), snapshotIds.end(), latestId)) {
        keys.emplace_back(kTopologyLatestKey);
    }

    std::int64_t rows = 0;
    std::int64_t bytes = 0;
    for (const auto& key : keys) {
        std::int64_t size = 0;
        bool found = false;
        {
            auto stmt = db.prepare(haveOctetLength ? "SELECT octet_length(properties) FROM "
                                                     "kg_nodes WHERE node_key = ?"
                                                   : "SELECT 0 FROM kg_nodes WHERE node_key = ?");
            if (!stmt) {
                return stmt.error();
            }
            if (auto bound = stmt.value().bind(1, key); !bound) {
                return bound.error();
            }
            auto row = stmt.value().step();
            if (!row) {
                return row.error();
            }
            if (row.value()) {
                found = true;
                size = stmt.value().isNull(0) ? 0 : stmt.value().getInt64(0);
            }
        }
        if (!found) {
            continue;
        }
        auto stmt = db.prepare("DELETE FROM kg_nodes WHERE node_key = ?");
        if (!stmt) {
            return stmt.error();
        }
        if (auto bound = stmt.value().bind(1, key); !bound) {
            return bound.error();
        }
        if (auto deleted = stmt.value().execute(); !deleted) {
            return deleted.error();
        }
        ++rows;
        bytes += size;
        spdlog::info("Removed topology node {} ({} bytes)", key, size);
    }
    spdlog::warn("Removed {} topology node(s), {} bytes of payload, for {} snapshot(s){}", rows,
                 bytes, snapshotIds.size(),
                 keys.back() == kTopologyLatestKey ? " and the latest pointer" : "");
    return {};
}

} // namespace

Migration YamsMetadataMigrations::rebuildUnguardedGraphCleanupIndexes() {
    Migration m;
    m.version = 47;
    m.name = "Rebuild graph cleanup indexes on the guarded expression";
    m.created = std::chrono::system_clock::now();
    // v37 used CREATE INDEX IF NOT EXISTS, so databases that already held these index names on
    // the bare json_extract() expression kept them. Cleanup queries filter on the guarded
    // CASE WHEN json_valid() expression; SQLite matches expression indexes only on the exact
    // expression, so every document delete scanned kg_nodes and kg_edges in full. The bare
    // indexes also reject inserts of non-JSON properties. Rebuild only indexes that lack the
    // guard; a database created at v37 or later is left untouched.
    struct GuardedIndex {
        const char* name;
        const char* table;
        const char* jsonPath;
    };
    static constexpr std::array<GuardedIndex, 4> kIndexes{{
        {"idx_kg_nodes_document_hash", "kg_nodes", "$.document_hash"},
        {"idx_kg_nodes_file_path", "kg_nodes", "$.file_path"},
        {"idx_kg_nodes_source_file", "kg_nodes", "$.source_file"},
        {"idx_kg_edges_source_file", "kg_edges", "$.source_file"},
    }};
    m.upFunc = [](Database& db) -> Result<void> {
        // A topology snapshot past SQLite's length limit makes every rebuild below fail with
        // "string or blob too big". Remove such snapshots first, without reading them.
        std::vector<const char*> kgNodeIndexes;
        for (const auto& index : kIndexes) {
            if (std::string_view(index.table) == "kg_nodes") {
                kgNodeIndexes.push_back(index.name);
            }
        }
        if (auto purged = purgeOversizedTopologyPayloads(db, kgNodeIndexes); !purged) {
            return purged.error();
        }
        for (const auto& index : kIndexes) {
            std::string definition;
            {
                // Finalize before DROP INDEX: SQLite refuses schema changes while a statement
                // that reads the schema is still active.
                auto stmt =
                    db.prepare("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?");
                if (!stmt) {
                    return stmt.error();
                }
                if (auto bound = stmt.value().bind(1, index.name); !bound) {
                    return bound.error();
                }
                auto row = stmt.value().step();
                if (!row) {
                    return row.error();
                }
                if (row.value() && !stmt.value().isNull(0)) {
                    definition = stmt.value().getString(0);
                }
            }
            if (definition.find("json_valid") != std::string::npos) {
                continue;
            }
            const auto started = std::chrono::steady_clock::now();
            spdlog::info("Rebuilding {} on the guarded expression; this reads all of {} once",
                         index.name, index.table);
            const std::string expr = std::string("CASE WHEN json_valid(properties) THEN "
                                                 "json_extract(properties, '") +
                                     index.jsonPath + "') END";
            const std::string sql = std::string("DROP INDEX IF EXISTS ") + index.name +
                                    "; CREATE INDEX " + index.name + " ON " + index.table + "(" +
                                    expr + ") WHERE " + expr + " IS NOT NULL;";
            if (auto rebuilt = db.execute(sql); !rebuilt) {
                return rebuilt.error();
            }
            spdlog::info("Rebuilt {} in {} ms", index.name,
                         std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - started)
                             .count());
        }
        return {};
    };
    // The guarded indexes are valid for v46.
    m.downFunc = [](Database&) -> Result<void> { return {}; };
    return m;
}

Migration YamsMetadataMigrations::createGraphNamespaceIndexes() {
    Migration m;
    m.version = 48;
    m.name = "Index graph rows by external namespace (properties.ns)";
    m.created = std::chrono::system_clock::now();
    // Namespace removal and its dry run look rows up by properties.ns. Partial indexes on the
    // same guarded expression the queries use keep that a lookup, not a scan of every node and
    // edge, and cost nothing for rows without a namespace.
    m.upFunc = [](Database& db) -> Result<void> {
        static constexpr const char* kExpr =
            "(CASE WHEN json_valid(properties) THEN json_extract(properties, '$.ns') END)";
        const std::string sql = std::string("CREATE INDEX IF NOT EXISTS idx_kg_nodes_ns ON "
                                            "kg_nodes") +
                                kExpr + " WHERE " + kExpr +
                                " IS NOT NULL; CREATE INDEX IF NOT EXISTS idx_kg_edges_ns ON "
                                "kg_edges" +
                                kExpr + " WHERE " + kExpr + " IS NOT NULL;";
        return db.execute(sql);
    };
    m.downFunc = [](Database& db) -> Result<void> {
        return db.execute("DROP INDEX IF EXISTS idx_kg_nodes_ns; "
                          "DROP INDEX IF EXISTS idx_kg_edges_ns;");
    };
    return m;
}

Migration YamsMetadataMigrations::addDocumentExpiresAtColumn() {
    Migration m;
    m.version = 49;
    m.name = "Add optional expires_at TTL column to documents";
    m.created = std::chrono::system_clock::now();
    m.upFunc = [](Database& db) -> Result<void> {
        std::unordered_set<std::string> cols;
        if (auto ti = db.prepare("PRAGMA table_info(documents)"); ti) {
            auto stmt = std::move(ti).value();
            while (true) {
                auto s = stmt.step();
                if (!s)
                    return s.error();
                if (!s.value())
                    break;
                cols.insert(stmt.getString(1));
            }
        } else {
            return ti.error();
        }

        if (!cols.count("expires_at")) {
            if (auto r = db.execute("ALTER TABLE documents ADD COLUMN expires_at INTEGER"); !r) {
                return r;
            }
        }

        if (auto r = db.execute("CREATE INDEX IF NOT EXISTS idx_documents_expires_at "
                                "ON documents(expires_at) WHERE expires_at IS NOT NULL");
            !r) {
            return r;
        }

        spdlog::info("v49: Added expires_at TTL column and partial index to documents table");
        return Result<void>();
    };
    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_documents_expires_at;
    )";
    return m;
}

Migration YamsMetadataMigrations::addDocumentPathHeadsSortIndexes() {
    Migration m;
    m.version = 50;
    m.name = "Add sort indexes on document_path_heads for top-K list queries";
    m.created = std::chrono::system_clock::now();
    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_document_path_heads_indexed
            ON document_path_heads(deleted, indexed_time DESC, document_id DESC);
        CREATE INDEX IF NOT EXISTS idx_document_path_heads_file_name
            ON document_path_heads(deleted, file_name ASC, document_id DESC);
    )";
    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_document_path_heads_indexed;
        DROP INDEX IF EXISTS idx_document_path_heads_file_name;
    )";
    return m;
}

Migration YamsMetadataMigrations::removeLegacyGrammarArtifacts() {
    Migration m;
    m.version = 43;
    m.name = "Remove unused tree-sitter grammars from the data directory";
    m.created = std::chrono::system_clock::now();
    // Filesystem only; nothing to wrap in a transaction and nothing to restore on rollback
    // (the grammars were build artifacts of a feature removed in v0.20).
    m.wrapInTransaction = false;
    m.upFunc = [](Database& db) -> Result<void> {
        try {
            removeLegacyGrammarDirectory(std::filesystem::path(db.path()));
        } catch (const std::exception& e) {
            spdlog::info("Skipping unused grammar cleanup: {}", e.what());
        }
        return Result<void>();
    };
    m.downFunc = [](Database&) -> Result<void> { return Result<void>(); };
    return m;
}

Migration YamsMetadataMigrations::convertDocumentsFtsToContentless() {
    Migration m;
    m.version = 51;
    m.name = "Convert documents_fts to contentless-delete FTS5";
    m.created = std::chrono::system_clock::now();
    m.wrapInTransaction = false;

    m.upFunc = [](Database& db) -> Result<void> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        if (sqlite3_libversion_number() < 3043000) {
            spdlog::warn("[FTS5 v51] SQLite {} < 3.43.0 does not support contentless_delete=1; "
                         "keeping existing documents_fts schema",
                         sqlite3_libversion());
            return {};
        }

        // Idempotency check: skip if documents_fts does not exist or already uses
        // contentless_delete.
        std::string existingSql;
        {
            auto sqlStmtRes = db.prepare(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='documents_fts'");
            if (!sqlStmtRes)
                return sqlStmtRes.error();
            auto sqlStmt = std::move(sqlStmtRes).value();
            auto step = sqlStmt.step();
            if (!step)
                return step.error();
            if (!step.value()) {
                return {};
            }
            existingSql = sqlStmt.getString(0);
        }
        std::string lowerSql = existingSql;
        std::transform(lowerSql.begin(), lowerSql.end(), lowerSql.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (lowerSql.find("contentless_delete") != std::string::npos) {
            return {};
        }

        // Drop any leftover temp table from a previously interrupted attempt.
        if (auto rc = db.execute("DROP TABLE IF EXISTS documents_fts_new;"); !rc) {
            return rc;
        }

        if (auto rc = db.execute(R"(
            CREATE VIRTUAL TABLE documents_fts_new USING fts5(
                content,
                title,
                content='',
                contentless_delete=1,
                tokenize='porter unicode61 tokenchars ''_-'''
            );
        )");
            !rc) {
            return rc;
        }

        // Backfill in keyset-paginated chunks directly from the existing regular documents_fts
        // table so all previously indexed tokens, boosted content, and titles are preserved in
        // O(N) time. Scope statements so they are finalized before the atomic table swap.
        std::int64_t copiedRows = 0;
        {
            constexpr std::int64_t kChunk = 5000;
            std::int64_t lastRowId = std::numeric_limits<std::int64_t>::min();
            std::int64_t chunkIndex = 0;

            auto insStmtRes = db.prepare(R"(
                INSERT OR REPLACE INTO documents_fts_new (rowid, content, title)
                SELECT rowid, COALESCE(content, ''), COALESCE(title, '')
                FROM documents_fts
                WHERE rowid > ? AND rowid <= ?
                ORDER BY rowid
            )");
            if (!insStmtRes)
                return insStmtRes.error();
            auto insStmt = std::move(insStmtRes).value();

            auto maxRowStmtRes = db.prepare(R"(
                SELECT MAX(rowid) FROM (
                    SELECT rowid FROM documents_fts
                    WHERE rowid > ?
                    ORDER BY rowid
                    LIMIT ?
                )
            )");
            if (!maxRowStmtRes)
                return maxRowStmtRes.error();
            auto maxRowStmt = std::move(maxRowStmtRes).value();

            while (true) {
                if (auto r = maxRowStmt.reset(); !r)
                    return r;
                if (auto b1 = maxRowStmt.bind(1, lastRowId); !b1)
                    return b1;
                if (auto b2 = maxRowStmt.bind(2, kChunk); !b2)
                    return b2;
                auto step = maxRowStmt.step();
                if (!step)
                    return step.error();
                if (!step.value() || maxRowStmt.isNull(0)) {
                    break;
                }
                const std::int64_t nextLastRowId = maxRowStmt.getInt64(0);
                // Release read cursor on documents_fts before starting write transaction.
                if (auto r = maxRowStmt.reset(); !r)
                    return r;

                auto chunkRc = db.transaction([&]() -> Result<void> {
                    if (auto r = insStmt.reset(); !r)
                        return r;
                    if (auto b1 = insStmt.bind(1, lastRowId); !b1)
                        return b1;
                    if (auto b2 = insStmt.bind(2, nextLastRowId); !b2)
                        return b2;
                    return insStmt.execute();
                });
                if (!chunkRc) {
                    return chunkRc;
                }

                copiedRows += db.changes();
                lastRowId = nextLastRowId;
                ++chunkIndex;
                if (chunkIndex % 10 == 0) {
                    spdlog::info("[FTS5 v51] Backfill progress: {} rows copied (last rowid={})",
                                 copiedRows, lastRowId);
                }
            }
        }

        // Atomic swap inside a short IMMEDIATE transaction.
        if (auto rc = db.execute("BEGIN IMMEDIATE;"); !rc) {
            return rc;
        }
        auto dropRc = db.execute("DROP TABLE IF EXISTS documents_fts;");
        if (!dropRc) {
            (void)db.execute("ROLLBACK;");
            return dropRc;
        }
        auto renameRc = db.execute("ALTER TABLE documents_fts_new RENAME TO documents_fts;");
        if (!renameRc) {
            (void)db.execute("ROLLBACK;");
            return renameRc;
        }
        if (auto rc = db.execute("COMMIT;"); !rc) {
            (void)db.execute("ROLLBACK;");
            return rc;
        }

        db.clearStatementCache();
        spdlog::info("[FTS5 v51] Converted documents_fts to contentless_delete=1 ({} rows)",
                     copiedRows);
        return {};
    };

    m.downFunc = [](Database& db) -> Result<void> {
        auto fts5Result = db.hasFTS5();
        if (!fts5Result)
            return fts5Result.error();
        if (!fts5Result.value())
            return {};

        if (auto rc = db.execute("DROP TABLE IF EXISTS documents_fts_new;"); !rc) {
            return rc;
        }

        if (auto rc = db.execute(R"(
            CREATE VIRTUAL TABLE documents_fts_new USING fts5(
                content,
                title,
                tokenize='porter unicode61 tokenchars ''_-'''
            );
        )");
            !rc) {
            return rc;
        }

        {
            constexpr std::int64_t kChunk = 5000;
            std::int64_t lastDocId = std::numeric_limits<std::int64_t>::min();

            auto insStmtRes = db.prepare(R"(
                INSERT OR REPLACE INTO documents_fts_new (rowid, content, title)
                SELECT d.id,
                       COALESCE(dc.content_text, ''),
                       COALESCE(d.file_name, '')
                FROM documents d
                JOIN document_content dc ON dc.document_id = d.id
                WHERE d.content_extracted = 1
                  AND dc.content_text IS NOT NULL
                  AND length(dc.content_text) > 0
                  AND d.id > ?
                  AND d.id <= ?
                ORDER BY d.id
            )");
            if (!insStmtRes)
                return insStmtRes.error();
            auto insStmt = std::move(insStmtRes).value();

            auto maxIdStmtRes = db.prepare(R"(
                SELECT MAX(id) FROM (
                    SELECT d.id
                    FROM documents d
                    JOIN document_content dc ON dc.document_id = d.id
                    WHERE d.content_extracted = 1
                      AND dc.content_text IS NOT NULL
                      AND length(dc.content_text) > 0
                      AND d.id > ?
                    ORDER BY d.id
                    LIMIT ?
                )
            )");
            if (!maxIdStmtRes)
                return maxIdStmtRes.error();
            auto maxIdStmt = std::move(maxIdStmtRes).value();

            while (true) {
                if (auto r = maxIdStmt.reset(); !r)
                    return r;
                if (auto b1 = maxIdStmt.bind(1, lastDocId); !b1)
                    return b1;
                if (auto b2 = maxIdStmt.bind(2, kChunk); !b2)
                    return b2;
                auto step = maxIdStmt.step();
                if (!step)
                    return step.error();
                if (!step.value() || maxIdStmt.isNull(0)) {
                    break;
                }
                const std::int64_t nextLastDocId = maxIdStmt.getInt64(0);
                if (auto r = maxIdStmt.reset(); !r)
                    return r;

                auto chunkRc = db.transaction([&]() -> Result<void> {
                    if (auto r = insStmt.reset(); !r)
                        return r;
                    if (auto b1 = insStmt.bind(1, lastDocId); !b1)
                        return b1;
                    if (auto b2 = insStmt.bind(2, nextLastDocId); !b2)
                        return b2;
                    return insStmt.execute();
                });
                if (!chunkRc) {
                    return chunkRc;
                }
                lastDocId = nextLastDocId;
            }
        }

        if (auto rc = db.execute("BEGIN IMMEDIATE;"); !rc) {
            return rc;
        }
        auto dropRc = db.execute("DROP TABLE IF EXISTS documents_fts;");
        if (!dropRc) {
            (void)db.execute("ROLLBACK;");
            return dropRc;
        }
        auto renameRc = db.execute("ALTER TABLE documents_fts_new RENAME TO documents_fts;");
        if (!renameRc) {
            (void)db.execute("ROLLBACK;");
            return renameRc;
        }
        if (auto rc = db.execute("COMMIT;"); !rc) {
            (void)db.execute("ROLLBACK;");
            return rc;
        }

        db.clearStatementCache();
        return {};
    };

    return m;
}

Migration YamsMetadataMigrations::addCompressedDocumentContentColumns() {
    Migration m;
    m.version = 52;
    m.name = "Add Zstd compressed content storage to document_content";
    m.created = std::chrono::system_clock::now();
    m.wrapInTransaction = true;

    m.upFunc = [](Database& db) -> Result<void> {
        bool hasContentBlob = false;
        bool hasContentEncoding = false;
        {
            auto infoStmtRes = db.prepare("PRAGMA table_info(document_content);");
            if (!infoStmtRes) {
                return infoStmtRes.error();
            }
            auto infoStmt = std::move(infoStmtRes).value();
            while (true) {
                auto step = infoStmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                const std::string colName = infoStmt.getString(1);
                if (colName == "content_blob") {
                    hasContentBlob = true;
                } else if (colName == "content_encoding") {
                    hasContentEncoding = true;
                }
            }
        }

        if (!hasContentBlob) {
            if (auto rc = db.execute("ALTER TABLE document_content ADD COLUMN content_blob BLOB;");
                !rc) {
                return rc;
            }
        }
        if (!hasContentEncoding) {
            if (auto rc = db.execute("ALTER TABLE document_content ADD COLUMN content_encoding "
                                     "INTEGER NOT NULL DEFAULT 0;");
                !rc) {
                return rc;
            }
        }

        // Update embedding invalidation triggers so:
        // 1. Edits past the 2048-byte inline preview (which change content_blob without changing
        //    content_text) invalidate existing embeddings.
        // 2. Format-only compression backfill (content_encoding 0 -> 1 with identical length,
        //    preview prefix, extraction_method, language, and document_id) preserves embeddings.
        if (auto rc = db.execute(R"(
            DROP TRIGGER IF EXISTS embedding_derivation_content_update;
            CREATE TRIGGER embedding_derivation_content_update AFTER UPDATE ON document_content
            WHEN (
                  OLD.content_text IS NOT NEW.content_text
               OR OLD.content_blob IS NOT NEW.content_blob
               OR OLD.content_encoding IS NOT NEW.content_encoding
               OR OLD.extraction_method IS NOT NEW.extraction_method
               OR OLD.language IS NOT NEW.language
               OR OLD.document_id IS NOT NEW.document_id
            )
            AND NOT (
                  OLD.content_encoding = 0
              AND NEW.content_encoding = 1
              AND OLD.content_length IS NEW.content_length
              AND OLD.extraction_method IS NEW.extraction_method
              AND OLD.language IS NEW.language
              AND OLD.document_id IS NEW.document_id
              AND substr(OLD.content_text, 1, length(NEW.content_text)) IS NEW.content_text
            )
            BEGIN
                UPDATE document_embedding_derivations
                SET generation = lower(hex(randomblob(16))), completed = 0
                WHERE document_id IN (OLD.document_id, NEW.document_id);
            END;

            DROP TRIGGER IF EXISTS embedding_readiness_content_update;
            CREATE TRIGGER embedding_readiness_content_update AFTER UPDATE ON document_content
            WHEN (
                  OLD.content_text IS NOT NEW.content_text
               OR OLD.content_blob IS NOT NEW.content_blob
               OR OLD.content_encoding IS NOT NEW.content_encoding
               OR OLD.extraction_method IS NOT NEW.extraction_method
               OR OLD.language IS NOT NEW.language
               OR OLD.document_id IS NOT NEW.document_id
            )
            AND NOT (
                  OLD.content_encoding = 0
              AND NEW.content_encoding = 1
              AND OLD.content_length IS NEW.content_length
              AND OLD.extraction_method IS NEW.extraction_method
              AND OLD.language IS NEW.language
              AND OLD.document_id IS NEW.document_id
              AND substr(OLD.content_text, 1, length(NEW.content_text)) IS NEW.content_text
            )
            BEGIN
                UPDATE document_embeddings_status
                SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
                WHERE document_id IN (OLD.document_id, NEW.document_id) AND has_embedding = 1;
            END;
        )");
            !rc) {
            return rc;
        }

        db.clearStatementCache();
        return {};
    };

    m.downFunc = [](Database& db) -> Result<void> {
        // Restore v38/v39 triggers and decompress any Zstd-encoded rows back to plain text.
        if (auto rc = db.execute(R"(
            DROP TRIGGER IF EXISTS embedding_derivation_content_update;
            DROP TRIGGER IF EXISTS embedding_readiness_content_update;
        )");
            !rc) {
            return rc;
        }

        {
            auto selectStmtRes =
                db.prepare("SELECT document_id, content_text, content_blob, content_encoding "
                           "FROM document_content WHERE content_encoding = 1");
            if (!selectStmtRes) {
                return selectStmtRes.error();
            }
            auto selectStmt = std::move(selectStmtRes).value();

            auto updateStmtRes =
                db.prepare("UPDATE document_content "
                           "SET content_text = ?, content_blob = NULL, content_encoding = 0 "
                           "WHERE document_id = ?");
            if (!updateStmtRes) {
                return updateStmtRes.error();
            }
            auto updateStmt = std::move(updateStmtRes).value();

            while (true) {
                auto step = selectStmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                const int64_t docId = selectStmt.getInt64(0);
                const std::string preview = selectStmt.getString(1);
                const auto blob = selectStmt.getBlob(2);
                const int encoding = selectStmt.getInt(3);
                auto decoded = repository::decodeContentFromStorage(preview, blob, encoding);
                if (!decoded) {
                    return decoded.error();
                }
                if (auto r = updateStmt.reset(); !r) {
                    return r;
                }
                if (auto r = updateStmt.clearBindings(); !r) {
                    return r;
                }
                if (auto r = updateStmt.bindAll(decoded.value(), docId); !r) {
                    return r;
                }
                if (auto r = updateStmt.execute(); !r) {
                    return r;
                }
            }
        }

        if (auto rc = db.execute(R"(
            CREATE TRIGGER embedding_derivation_content_update AFTER UPDATE ON document_content
            WHEN OLD.content_text IS NOT NEW.content_text
              OR OLD.extraction_method IS NOT NEW.extraction_method
              OR OLD.language IS NOT NEW.language
              OR OLD.document_id IS NOT NEW.document_id
            BEGIN
                UPDATE document_embedding_derivations
                SET generation = lower(hex(randomblob(16))), completed = 0
                WHERE document_id IN (OLD.document_id, NEW.document_id);
            END;

            CREATE TRIGGER embedding_readiness_content_update AFTER UPDATE ON document_content
            WHEN OLD.content_text IS NOT NEW.content_text
              OR OLD.extraction_method IS NOT NEW.extraction_method
              OR OLD.language IS NOT NEW.language
              OR OLD.document_id IS NOT NEW.document_id
            BEGIN
                UPDATE document_embeddings_status
                SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
                WHERE document_id IN (OLD.document_id, NEW.document_id) AND has_embedding = 1;
            END;
        )");
            !rc) {
            return rc;
        }

        db.clearStatementCache();
        return {};
    };

    return m;
}

Migration YamsMetadataMigrations::addMetadataDocKeyValueIndex() {
    Migration m;
    m.version = 53;
    m.name = "Add covering index on metadata(document_id, key, value)";
    m.created = std::chrono::system_clock::now();
    m.wrapInTransaction = true;
    m.upSQL = R"(
        CREATE INDEX IF NOT EXISTS idx_metadata_doc_key_value
            ON metadata(document_id, key, value);
    )";
    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_metadata_doc_key_value;
    )";
    return m;
}

Migration YamsMetadataMigrations::addPathTreeNodeTagsTable() {
    Migration m;
    m.version = 54;
    m.name = "Add path_tree_node_tags table for per-directory semantic tags";
    m.created = std::chrono::system_clock::now();
    m.wrapInTransaction = true;
    m.upSQL = R"(
        CREATE TABLE IF NOT EXISTS path_tree_node_tags (
            node_id INTEGER NOT NULL REFERENCES path_tree_nodes(node_id) ON DELETE CASCADE,
            tag TEXT NOT NULL,
            PRIMARY KEY (node_id, tag)
        );
        CREATE INDEX IF NOT EXISTS idx_path_tree_node_tags_tag
            ON path_tree_node_tags(tag);
    )";
    m.downSQL = R"(
        DROP INDEX IF EXISTS idx_path_tree_node_tags_tag;
        DROP TABLE IF EXISTS path_tree_node_tags;
    )";
    return m;
}

} // namespace yams::metadata
