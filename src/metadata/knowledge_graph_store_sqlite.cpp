#include "repository/search_query_helpers.hpp"
// pi-lens-ignore: fatal error
#include <yams/core/checked_arithmetic.h>
#include <yams/core/types.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/migration.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <source_location>
#include <sstream>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::metadata {

namespace {

// Map KG store config to a sensible ConnectionPool configuration
inline ConnectionPoolConfig toPoolConfig(const KnowledgeGraphStoreConfig& cfg) {
    ConnectionPoolConfig pcfg;
    pcfg.enableWAL = cfg.enable_wal;
    pcfg.enableForeignKeys = true;
    pcfg.busyTimeout = std::chrono::milliseconds{5000};
    return pcfg;
}

std::int64_t countNativeEntitiesFromDocEntities(const std::vector<DocEntity>& entities) {
    std::int64_t count = 0;
    for (const auto& entity : entities) {
        if (entity.extractor.has_value() && entity.extractor.value() == "symbol_extractor_v1") {
            ++count;
        }
    }
    return count;
}

std::int64_t countNerEntitiesFromDocEntities(const std::vector<DocEntity>& entities) {
    std::int64_t count = 0;
    for (const auto& entity : entities) {
        if (entity.extractor.has_value() && entity.extractor->rfind("gliner", 0) == 0) {
            ++count;
        }
    }
    return count;
}

constexpr auto kKgNodeSelectProjection =
    "id, node_key, label, type, created_time, updated_time, properties";

bool onlyDocumentsFtsMismatch(std::string_view message) {
    constexpr std::string_view kPrefix = "quick_check reported:";
    constexpr std::string_view kAllowed = "fts5: checksum mismatch for table \"documents_fts\"";
    const auto prefix = message.find(kPrefix);
    if (prefix == std::string_view::npos) {
        return false;
    }
    message.remove_prefix(prefix + kPrefix.size());
    bool found = false;
    while (!message.empty()) {
        const auto separator = message.find(';');
        auto item = message.substr(0, separator);
        const auto first = item.find_first_not_of(" \t\r\n");
        const auto last = item.find_last_not_of(" \t\r\n");
        if (first == std::string_view::npos || item.substr(first, last - first + 1) != kAllowed) {
            return false;
        }
        found = true;
        if (separator == std::string_view::npos) {
            break;
        }
        message.remove_prefix(separator + 1);
    }
    return found;
}

constexpr auto kKgNodeUpsertSql = R"(
    INSERT INTO kg_nodes (node_key, label, type, created_time, updated_time, properties)
    VALUES (?, ?, ?, COALESCE(?, unixepoch()), COALESCE(?, unixepoch()), ?)
    ON CONFLICT(node_key) DO UPDATE SET
      label = COALESCE(excluded.label, kg_nodes.label),
      type = COALESCE(excluded.type, kg_nodes.type),
      updated_time = COALESCE(excluded.updated_time, unixepoch()),
      properties = COALESCE(excluded.properties, kg_nodes.properties)
)";

constexpr auto kKgNodeReplaceExactSql = R"(
    INSERT INTO kg_nodes (node_key, label, type, created_time, updated_time, properties)
    VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(node_key) DO UPDATE SET
      label = excluded.label,
      type = excluded.type,
      created_time = excluded.created_time,
      updated_time = excluded.updated_time,
      properties = excluded.properties
)";

// A row is namespaced (owned by an external graph-ingest caller) only when properties.ns is a
// non-empty JSON string. Anything else (absent, "", 5, true, {}, invalid JSON) is not namespaced,
// so it stays subject to document cleanup and can never be pinned out of reach.
constexpr const char* kNotNamespacedSql =
    "NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' "
    "AND json_extract(properties, '$.ns') <> '' END, 0)";

constexpr auto kKgAliasUpsertSql = R"(
    INSERT INTO kg_aliases (node_id, alias, source, confidence) VALUES (?, ?, ?, ?)
    ON CONFLICT(node_id, alias) DO UPDATE SET
      source = COALESCE(excluded.source, kg_aliases.source),
      confidence = MAX(excluded.confidence, kg_aliases.confidence)
)";

std::string buildSqlPlaceholders(std::size_t count) {
    std::string placeholders;
    placeholders.reserve(count);
    const char* separator = "";
    for (std::size_t i = 0; i < count; ++i) {
        placeholders += separator;
        separator = ", ";
        placeholders += "?";
    }
    return placeholders;
}

Result<void> accumulateDeletedRows(std::int64_t& total, std::int64_t count) {
    std::int64_t nextTotal = 0;
    if (count < 0 || core::addOverflow(total, count, nextTotal)) {
        return Error{ErrorCode::DatabaseError, "Invalid accumulated SQLite deletion count"};
    }
    total = nextTotal;
    return Result<void>();
}

Result<void> bindOptionalText(Statement& stmt, int index, const std::optional<std::string>& value) {
    return value.has_value() ? stmt.bind(index, value.value()) : stmt.bind(index, nullptr);
}

Result<void> bindOptionalInt64(Statement& stmt, int index,
                               const std::optional<std::int64_t>& value) {
    return value.has_value() ? stmt.bind(index, value.value()) : stmt.bind(index, nullptr);
}

Result<void> bindKgNodeUpsertParameters(Statement& stmt, const KGNode& node) {
    auto bindResult = stmt.bind(1, node.nodeKey);
    if (!bindResult) {
        return bindResult;
    }
    bindResult = bindOptionalText(stmt, 2, node.label);
    if (!bindResult) {
        return bindResult;
    }
    bindResult = bindOptionalText(stmt, 3, node.type);
    if (!bindResult) {
        return bindResult;
    }
    bindResult = bindOptionalInt64(stmt, 4, node.createdTime);
    if (!bindResult) {
        return bindResult;
    }
    bindResult = bindOptionalInt64(stmt, 5, node.updatedTime);
    if (!bindResult) {
        return bindResult;
    }
    return bindOptionalText(stmt, 6, node.properties);
}

Result<void> bindKGAliasUpsertParameters(Statement& stmt, const KGAlias& alias) {
    auto bindResult = stmt.bind(1, static_cast<std::int64_t>(alias.nodeId));
    if (!bindResult) {
        return bindResult;
    }
    bindResult = stmt.bind(2, alias.alias);
    if (!bindResult) {
        return bindResult;
    }
    bindResult = bindOptionalText(stmt, 3, alias.source);
    if (!bindResult) {
        return bindResult;
    }
    return stmt.bind(4, static_cast<double>(alias.confidence));
}

KGNode hydrateKgNodeRow(const Statement& stmt) {
    KGNode node;
    node.id = stmt.getInt64(0);
    node.nodeKey = stmt.getString(1);
    if (!stmt.isNull(2)) {
        node.label = stmt.getString(2);
    }
    if (!stmt.isNull(3)) {
        node.type = stmt.getString(3);
    }
    if (!stmt.isNull(4)) {
        node.createdTime = stmt.getInt64(4);
    }
    if (!stmt.isNull(5)) {
        node.updatedTime = stmt.getInt64(5);
    }
    if (!stmt.isNull(6)) {
        node.properties = stmt.getString(6);
    }
    return node;
}

// Columns: id, src_node_id, dst_node_id, relation, weight, created_time, properties.
KGEdge hydrateKgEdgeRow(const Statement& stmt) {
    KGEdge edge;
    edge.id = stmt.getInt64(0);
    edge.srcNodeId = stmt.getInt64(1);
    edge.dstNodeId = stmt.getInt64(2);
    edge.relation = stmt.getString(3);
    edge.weight = static_cast<float>(stmt.getDouble(4));
    if (!stmt.isNull(5)) {
        edge.createdTime = stmt.getInt64(5);
    }
    if (!stmt.isNull(6)) {
        edge.properties = stmt.getString(6);
    }
    return edge;
}

constexpr std::string_view kKgEdgeColumns =
    "id, src_node_id, dst_node_id, relation, weight, created_time, properties";

std::string buildKgPathRangePredicate(std::size_t rangeCount) {
    constexpr auto kFilePath = "CASE WHEN properties IS NOT NULL AND json_valid(properties) "
                               "THEN json_extract(properties, '$.file_path') END";
    constexpr auto kSourceFile = "CASE WHEN properties IS NOT NULL AND json_valid(properties) "
                                 "THEN json_extract(properties, '$.source_file') END";
    // Path nodes keyed by snapshot id (path:<snapshot>:<path>) carry the path in $.path.
    constexpr auto kPath = "CASE WHEN properties IS NOT NULL AND json_valid(properties) "
                           "THEN json_extract(properties, '$.path') END";

    std::string predicate{"("};
    const char* separator = "";
    for (std::size_t i = 0; i < rangeCount; ++i) {
        predicate += separator;
        separator = " OR ";
        predicate += "(";
        predicate += kFilePath;
        predicate += " >= ? AND ";
        predicate += kFilePath;
        predicate += " < ?) OR (";
        predicate += kSourceFile;
        predicate += " >= ? AND ";
        predicate += kSourceFile;
        predicate += " < ?) OR (";
        predicate += kPath;
        predicate += " >= ? AND ";
        predicate += kPath;
        // Document nodes (doc:<hash>) carry their path only as the label.
        predicate += " < ?) OR (label >= ? AND label < ?) OR (node_key >= ? AND node_key < ?) OR "
                     "(node_key >= ? AND node_key < ?) OR (node_key >= ? AND node_key < ?) OR "
                     "(instr(node_key, '@' || ?) > 0)";
    }
    predicate += ")";
    return predicate;
}

Result<int> bindKgPathRanges(Statement& stmt, int firstIndex,
                             const std::vector<KGPathRange>& ranges) {
    auto index = firstIndex;
    for (const auto& range : ranges) {
        for (const auto& value :
             {range.lower, range.upper, range.lower, range.upper, range.lower, range.upper,
              range.lower, range.upper, "path:file:" + range.lower, "path:file:" + range.upper,
              "path:dir:" + range.lower, "path:dir:" + range.upper, "path:logical:" + range.lower,
              "path:logical:" + range.upper, range.lower}) {
            auto bindResult = stmt.bind(index++, value);
            if (!bindResult) {
                return bindResult.error();
            }
        }
    }
    return index;
}

Result<std::int64_t> selectKgNodeIdByKey(Database& db, std::string_view nodeKey) {
    auto stmtResult = db.prepareCached("SELECT id FROM kg_nodes WHERE node_key = ? LIMIT 1");
    if (!stmtResult) {
        return stmtResult.error();
    }
    auto stmt = std::move(stmtResult).value();
    auto bindResult = stmt->bind(1, nodeKey);
    if (!bindResult) {
        return bindResult.error();
    }
    auto stepResult = stmt->step();
    if (!stepResult) {
        return stepResult.error();
    }
    if (!stepResult.value()) {
        return Error{ErrorCode::NotFound, "node not found after upsert"};
    }
    return stmt->getInt64(0);
}

} // namespace

class SqliteKnowledgeGraphStore final : public KnowledgeGraphStore {
public:
    friend class SqliteWriteBatch;

    // Construct with an external pool (non-owning)
    SqliteKnowledgeGraphStore(ConnectionPool& pool, KnowledgeGraphStoreConfig cfg)
        : SqliteKnowledgeGraphStore(pool, nullptr, cfg) {}

    SqliteKnowledgeGraphStore(ConnectionPool& pool, ConnectionPool* readPool,
                              KnowledgeGraphStoreConfig cfg)
        : cfg_(cfg), pool_(&pool), readPool_(readPool) {
        initializeEntityCountSnapshot();
    }

    // Construct with owned pool created from dbPath
    static Result<std::unique_ptr<SqliteKnowledgeGraphStore>>
    createWithPath(const std::string& dbPath, const KnowledgeGraphStoreConfig& cfg) {
        // 1) Ensure DB exists and schema is migrated (in case the caller bypasses the CLI init
        // path)
        {
            Database db;
            auto rOpen = db.open(dbPath, ConnectionMode::Create);
            if (!rOpen)
                return rOpen.error();

            // Best-effort config
            if (cfg.enable_wal) {
                auto rWal = db.enableWAL();
                if (!rWal)
                    spdlog::warn("enableWAL failed during KG store init: {}", rWal.error().message);
            }
            auto rFK = db.execute("PRAGMA foreign_keys = ON");
            if (!rFK)
                spdlog::warn("Enabling foreign_keys failed during KG store init: {}",
                             rFK.error().message);

            // Run metadata migrations which include the KG schema (v7)
            MigrationManager mm(db);
            auto rInit = mm.initialize();
            if (!rInit)
                return rInit.error();
            auto migrations = YamsMetadataMigrations::getAllMigrations();
            for (const auto& m : migrations) {
                mm.registerMigration(m);
            }
            auto rMig = mm.migrate();
            if (!rMig)
                return rMig.error();
        }

        // 2) Create and initialize a connection pool for ongoing operations
        auto pool = std::make_unique<ConnectionPool>(dbPath, toPoolConfig(cfg));
        auto rInit = pool->initialize();
        if (!rInit)
            return rInit.error();

        // 3) Create store owning the pool
        auto store =
            std::unique_ptr<SqliteKnowledgeGraphStore>(new SqliteKnowledgeGraphStore(*pool, cfg));
        store->owned_pool_ = std::move(pool);
        return store;
    }

    // KnowledgeGraphStore API

    void setConfig(const KnowledgeGraphStoreConfig& cfg) override { cfg_ = cfg; }

    const KnowledgeGraphStoreConfig& getConfig() const override { return cfg_; }

    void setReadPool(ConnectionPool* readPool) override { readPool_ = readPool; }

    Result<std::unique_ptr<WriteBatch>> beginWriteBatch() override;
    KGEntityCountSnapshot getEntityCountSnapshot() const override {
        return {static_cast<std::int64_t>(entityCount_.load(std::memory_order_relaxed)),
                static_cast<std::int64_t>(nativeEntityCount_.load(std::memory_order_relaxed)),
                static_cast<std::int64_t>(nerEntityCount_.load(std::memory_order_relaxed)),
                static_cast<std::int64_t>(edgeCount_.load(std::memory_order_relaxed)),
                static_cast<std::int64_t>(aliasCount_.load(std::memory_order_relaxed))};
    }

    std::uint64_t changeGeneration() const noexcept override {
        return changeGeneration_.load(std::memory_order_acquire);
    }

    void updateEnqueueCounts(std::int64_t entities, std::int64_t edges,
                             std::int64_t aliases) override {
        entityCount_.fetch_add(static_cast<std::uint64_t>(std::max<std::int64_t>(entities, 0)),
                               std::memory_order_relaxed);
        nerEntityCount_.fetch_add(static_cast<std::uint64_t>(std::max<std::int64_t>(entities, 0)),
                                  std::memory_order_relaxed);
        edgeCount_.fetch_add(static_cast<std::uint64_t>(std::max<std::int64_t>(edges, 0)),
                             std::memory_order_relaxed);
        aliasCount_.fetch_add(static_cast<std::uint64_t>(std::max<std::int64_t>(aliases, 0)),
                              std::memory_order_relaxed);
    }

    // Nodes
    Result<std::int64_t> upsertNode(const KGNode& node) override {
        // Perform an INSERT ... ON CONFLICT(node_key) DO UPDATE to ensure presence
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto trx = db.transaction([&]() -> Result<void> {
                auto stmtResult = db.prepareCached(kKgNodeUpsertSql);
                if (!stmtResult) {
                    return stmtResult.error();
                }
                auto& stmt = *stmtResult.value();
                auto bindResult = bindKgNodeUpsertParameters(stmt, node);
                if (!bindResult) {
                    return bindResult.error();
                }
                auto execResult = stmt.execute();
                if (!execResult) {
                    return execResult.error();
                }
                return Result<void>();
            });
            if (!trx) {
                return trx.error();
            }
            return selectKgNodeIdByKey(db, node.nodeKey);
        });
    }

    Result<std::vector<std::int64_t>> upsertNodes(const std::vector<KGNode>& nodes) override {
        std::vector<std::int64_t> ids;
        ids.reserve(nodes.size());
        for (const auto& n : nodes) {
            auto r = upsertNode(n);
            if (!r)
                return r.error();
            ids.push_back(r.value());
        }
        return ids;
    }

    Result<std::optional<KGNode>> getNodeById(std::int64_t nodeId) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<KGNode>> {
            auto stmtResult = db.prepareCached(std::string("SELECT ") + kKgNodeSelectProjection +
                                               " FROM kg_nodes WHERE id = ? LIMIT 1");
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto stmt = std::move(stmtResult).value();
            auto bindResult = stmt->bind(1, nodeId);
            if (!bindResult) {
                return bindResult.error();
            }
            auto stepResult = stmt->step();
            if (!stepResult) {
                return stepResult.error();
            }
            if (!stepResult.value()) {
                return std::optional<KGNode>{};
            }
            return std::optional<KGNode>{hydrateKgNodeRow(*stmt)};
        });
    }

    Result<std::optional<KGNode>> getNodeByKey(std::string_view nodeKey) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<KGNode>> {
            auto stmtResult = db.prepareCached(std::string("SELECT ") + kKgNodeSelectProjection +
                                               " FROM kg_nodes WHERE node_key = ? LIMIT 1");
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto& stmt = *stmtResult.value();
            auto bindResult = stmt.bind(1, nodeKey);
            if (!bindResult) {
                return bindResult.error();
            }
            auto stepResult = stmt.step();
            if (!stepResult) {
                return stepResult.error();
            }
            if (!stepResult.value()) {
                return std::optional<KGNode>{};
            }
            return std::optional<KGNode>{hydrateKgNodeRow(stmt)};
        });
    }

    // CachedStatement resets and clears bindings on destruction before returning the read
    // connection, releasing SQLite's read snapshot even after a matching first row.
    Result<bool> hasNodeByKey(std::string_view nodeKey) override {
        return readPool()->withConnection([&](Database& db) -> Result<bool> {
            auto prepared = db.prepareCached("SELECT 1 FROM kg_nodes WHERE node_key = ? LIMIT 1");
            if (!prepared) {
                return prepared.error();
            }
            auto& stmt = *prepared.value();
            if (auto bound = stmt.bind(1, nodeKey); !bound) {
                return bound.error();
            }
            return stmt.step();
        });
    }

    Result<bool> hasEdgeByKeys(std::string_view srcNodeKey, std::string_view dstNodeKey,
                               std::string_view relation) override {
        return readPool()->withConnection([&](Database& db) -> Result<bool> {
            auto prepared = db.prepareCached(
                "SELECT 1 FROM kg_edges AS e "
                "JOIN kg_nodes AS src ON src.id = e.src_node_id "
                "JOIN kg_nodes AS dst ON dst.id = e.dst_node_id "
                "WHERE src.node_key = ? AND dst.node_key = ? AND e.relation = ? LIMIT 1");
            if (!prepared) {
                return prepared.error();
            }
            auto& stmt = *prepared.value();
            if (auto bound = stmt.bind(1, srcNodeKey); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(2, dstNodeKey); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(3, relation); !bound) {
                return bound.error();
            }
            return stmt.step();
        });
    }

    Result<std::vector<std::string>> listNodeTypes() override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<std::string>> {
            // Loose index scan over idx_kg_nodes_type: one probe per distinct type instead of a
            // GROUP BY over every node (path nodes alone can number in the millions).
            auto prepared =
                db.prepare("WITH RECURSIVE types(type) AS ("
                           " SELECT MIN(type) FROM kg_nodes WHERE type > ''"
                           " UNION ALL"
                           " SELECT (SELECT MIN(type) FROM kg_nodes WHERE type > types.type)"
                           " FROM types WHERE types.type IS NOT NULL)"
                           " SELECT type FROM types WHERE type IS NOT NULL");
            if (!prepared) {
                return prepared.error();
            }
            auto stmt = std::move(prepared).value();
            std::vector<std::string> types;
            while (true) {
                auto row = stmt.step();
                if (!row) {
                    return row.error();
                }
                if (!row.value()) {
                    break;
                }
                types.push_back(stmt.getString(0));
            }
            return types;
        });
    }

    Result<std::optional<std::string>> latestPathVersionBlobKey(std::string_view path) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<std::string>> {
            // Snapshot path node ids grow with ingest order, so the largest is the newest.
            // Use CROSS JOIN to pin nested-loop order logical -> pv -> hv -> blob; otherwise
            // SQLite can choose idx_kg_edges_relation(relation='has_version') and scan millions
            // of edges per file when sqlite_stat1 is stale or absent.
            auto prepared =
                db.prepare("SELECT blob.node_key FROM kg_nodes AS logical "
                           "CROSS JOIN kg_edges AS pv ON pv.src_node_id = logical.id "
                           "AND pv.relation = 'path_version' "
                           "CROSS JOIN kg_edges AS hv ON hv.src_node_id = pv.dst_node_id "
                           "AND hv.relation = 'has_version' "
                           "CROSS JOIN kg_nodes AS blob ON blob.id = hv.dst_node_id "
                           "WHERE logical.node_key = ? "
                           "ORDER BY pv.dst_node_id DESC, hv.id DESC LIMIT 1");
            if (!prepared) {
                return prepared.error();
            }
            auto stmt = std::move(prepared).value();
            if (auto bound = stmt.bind(1, "path:logical:" + std::string(path)); !bound) {
                return bound.error();
            }
            auto row = stmt.step();
            if (!row) {
                return row.error();
            }
            if (!row.value()) {
                return std::optional<std::string>{};
            }
            return std::optional<std::string>{stmt.getString(0)};
        });
    }

    Result<std::vector<KGNode>> getNodesByKeys(const std::vector<std::string>& nodeKeys) override {
        return getNodesByColumnBatch("node_key", nodeKeys);
    }

    Result<std::vector<KGNode>> getNodesByIds(const std::vector<std::int64_t>& nodeIds) override {
        return getNodesByColumnBatch("id", nodeIds);
    }

private:
    template <typename T>
    Result<std::vector<KGNode>> getNodesByColumnBatch(std::string_view column,
                                                      const std::vector<T>& values) {
        if (values.empty()) {
            return std::vector<KGNode>{};
        }
        // Deduplicate before chunking so a value repeated across chunk boundaries is never
        // hydrated twice, preserving single-query SQL IN (...) semantics.
        auto uniqueValues = values;
        std::sort(uniqueValues.begin(), uniqueValues.end());
        uniqueValues.erase(std::unique(uniqueValues.begin(), uniqueValues.end()),
                           uniqueValues.end());

        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < 1) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a node batch query"};
            }
            constexpr std::size_t kMaxSqlVars = 500;
            const auto batchSize =
                std::min<std::size_t>(kMaxSqlVars, static_cast<std::size_t>(variableLimit));

            // Hold one read snapshot across multiple chunks; a single SELECT already executes
            // against a consistent SQLite snapshot without SAVEPOINT/RELEASE overhead.
            const bool useSavepoint = uniqueValues.size() > batchSize;
            struct Savepoint {
                Database& db;
                bool active{false};
                ~Savepoint() {
                    if (active) {
                        (void)db.execute("ROLLBACK TO yams_node_batch_read");
                        (void)db.execute("RELEASE yams_node_batch_read");
                    }
                }
            } savepoint{db, false};
            if (useSavepoint) {
                auto started = db.execute("SAVEPOINT yams_node_batch_read");
                if (!started) {
                    return started.error();
                }
                savepoint.active = true;
            }

            std::vector<KGNode> out;
            out.reserve(uniqueValues.size());
            for (std::size_t offset = 0; offset < uniqueValues.size();) {
                const auto count = std::min(batchSize, uniqueValues.size() - offset);
                std::string sql = std::string("SELECT ") + kKgNodeSelectProjection +
                                  " FROM kg_nodes WHERE " + std::string(column) + " IN (" +
                                  buildSqlPlaceholders(count) + ")";

                auto stmtResult = db.prepare(sql);
                if (!stmtResult) {
                    return stmtResult.error();
                }
                auto stmt = std::move(stmtResult).value();

                for (std::size_t i = 0; i < count; ++i) {
                    auto bindResult = stmt.bind(static_cast<int>(i + 1), uniqueValues[offset + i]);
                    if (!bindResult) {
                        return bindResult.error();
                    }
                }

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult) {
                        return stepResult.error();
                    }
                    if (!stepResult.value()) {
                        break;
                    }
                    out.push_back(hydrateKgNodeRow(stmt));
                }
                offset += count;
            }

            if (savepoint.active) {
                auto released = db.execute("RELEASE yams_node_batch_read");
                if (!released) {
                    return released.error();
                }
                savepoint.active = false;
            }
            return out;
        });
    }

public:
    Result<std::vector<KGNode>> findNodesByType(std::string_view type, std::size_t limit,
                                                std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            auto stmtR = db.prepare(
                "SELECT id, node_key, label, type, created_time, updated_time, properties "
                "FROM kg_nodes WHERE type = ? LIMIT ? OFFSET ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, type);
            if (!br)
                return br.error();
            br = stmt.bind(2, static_cast<int64_t>(limit));
            if (!br)
                return br.error();
            br = stmt.bind(3, static_cast<int64_t>(offset));
            if (!br)
                return br.error();
            std::vector<KGNode> out;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                KGNode n;
                n.id = stmt.getInt64(0);
                n.nodeKey = stmt.getString(1);
                if (!stmt.isNull(2))
                    n.label = stmt.getString(2);
                if (!stmt.isNull(3))
                    n.type = stmt.getString(3);
                if (!stmt.isNull(4))
                    n.createdTime = stmt.getInt64(4);
                if (!stmt.isNull(5))
                    n.updatedTime = stmt.getInt64(5);
                if (!stmt.isNull(6))
                    n.properties = stmt.getString(6);
                out.push_back(std::move(n));
            }
            return out;
        });
    }

    Result<std::vector<KGNode>> getNodesAfterId(std::int64_t afterNodeId,
                                                std::size_t limit) override {
        if (limit == 0) {
            return std::vector<KGNode>{};
        }
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            auto stmtR = db.prepareCached(
                "SELECT id, node_key, label, type, created_time, updated_time, properties "
                "FROM kg_nodes WHERE id > ? ORDER BY id LIMIT ?");
            if (!stmtR) {
                return stmtR.error();
            }
            auto& stmt = *stmtR.value();
            if (auto bound = stmt.bind(1, afterNodeId); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(2, static_cast<int64_t>(std::min<std::size_t>(
                                              limit, std::numeric_limits<int64_t>::max())));
                !bound) {
                return bound.error();
            }
            std::vector<KGNode> out;
            while (true) {
                auto step = stmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                out.push_back(hydrateKgNodeRow(stmt));
            }
            return out;
        });
    }

    Result<std::size_t> countNodesByType(std::string_view type) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::size_t> {
            auto stmtR = db.prepare("SELECT COUNT(1) FROM kg_nodes WHERE type = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, type);
            if (!br)
                return br.error();
            auto step = stmt.step();
            if (!step)
                return step.error();
            if (!step.value())
                return static_cast<std::size_t>(0);
            return static_cast<std::size_t>(stmt.getInt64(0));
        });
    }

    Result<std::vector<KGNode>> findNodesByTypeInPathRanges(std::string_view type,
                                                            const std::vector<KGPathRange>& ranges,
                                                            std::size_t limit,
                                                            std::size_t offset) override {
        if (ranges.empty()) {
            return std::vector<KGNode>{};
        }
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            std::string sql = "SELECT ";
            sql += kKgNodeSelectProjection;
            sql += " FROM kg_nodes WHERE type = ? AND ";
            sql += buildKgPathRangePredicate(ranges.size());
            sql += " ORDER BY id LIMIT ? OFFSET ?";
            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto stmt = std::move(stmtResult).value();
            auto bindResult = stmt.bind(1, type);
            if (!bindResult) {
                return bindResult.error();
            }
            auto nextIndex = bindKgPathRanges(stmt, 2, ranges);
            if (!nextIndex) {
                return nextIndex.error();
            }
            bindResult = stmt.bind(nextIndex.value(), static_cast<std::int64_t>(limit));
            if (!bindResult) {
                return bindResult.error();
            }
            bindResult = stmt.bind(nextIndex.value() + 1, static_cast<std::int64_t>(offset));
            if (!bindResult) {
                return bindResult.error();
            }

            std::vector<KGNode> nodes;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }
                nodes.push_back(hydrateKgNodeRow(stmt));
            }
            return nodes;
        });
    }

    Result<std::size_t>
    countNodesByTypeInPathRanges(std::string_view type,
                                 const std::vector<KGPathRange>& ranges) override {
        if (ranges.empty()) {
            return std::size_t{0};
        }
        return readPool()->withConnection([&](Database& db) -> Result<std::size_t> {
            std::string sql = "SELECT COUNT(*) FROM kg_nodes WHERE type = ? AND ";
            sql += buildKgPathRangePredicate(ranges.size());
            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto stmt = std::move(stmtResult).value();
            auto bindResult = stmt.bind(1, type);
            if (!bindResult) {
                return bindResult.error();
            }
            auto nextIndex = bindKgPathRanges(stmt, 2, ranges);
            if (!nextIndex) {
                return nextIndex.error();
            }
            auto stepResult = stmt.step();
            if (!stepResult) {
                return stepResult.error();
            }
            if (!stepResult.value()) {
                return Error{ErrorCode::DatabaseError, "Scoped graph node count returned no row"};
            }
            const auto count = stmt.getInt64(0);
            if (count < 0 ||
                static_cast<std::uint64_t>(count) >
                    static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max())) {
                return Error{ErrorCode::InvalidData, "Invalid scoped graph node count"};
            }
            return static_cast<std::size_t>(count);
        });
    }

    Result<void> deleteNodeById(std::int64_t nodeId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto stmtR = db.prepare("DELETE FROM kg_nodes WHERE id = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, nodeId);
            if (!br)
                return br.error();
            return stmt.execute();
        });
    }

    // Aliases
    Result<std::int64_t> addAlias(const KGAlias& alias) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto stmtResult = db.prepareCached(kKgAliasUpsertSql);
            if (!stmtResult) {
                return stmtResult.error();
            }
            auto& stmt = *stmtResult.value();

            auto bindResult = bindKGAliasUpsertParameters(stmt, alias);
            if (!bindResult) {
                return bindResult.error();
            }

            auto execResult = stmt.execute();
            if (!execResult) {
                return execResult.error();
            }

            return db.lastInsertRowId();
        });
    }

    Result<void> addAliases(const std::vector<KGAlias>& aliases) override {
        if (aliases.empty())
            return Result<void>();
        return withWriteConnection([&](Database& db) -> Result<void> {
            return db.transaction([&]() -> Result<void> {
                auto stmtResult = db.prepareCached(kKgAliasUpsertSql);
                if (!stmtResult) {
                    return stmtResult.error();
                }
                auto& stmt = *stmtResult.value();

                for (const auto& alias : aliases) {
                    auto clearResult = stmt.clearBindings();
                    if (!clearResult) {
                        return clearResult.error();
                    }
                    auto bindResult = bindKGAliasUpsertParameters(stmt, alias);
                    if (!bindResult) {
                        return bindResult.error();
                    }
                    auto execResult = stmt.execute();
                    if (!execResult) {
                        return execResult.error();
                    }
                    auto resetResult = stmt.reset();
                    if (!resetResult) {
                        return resetResult;
                    }
                }
                return Result<void>();
            });
        });
    }

    Result<std::vector<AliasResolution>> resolveAliasExact(std::string_view alias,
                                                           std::size_t limit) override {
        return readPool()->withConnection(
            [&](Database& db) -> Result<std::vector<AliasResolution>> {
                auto stmtR =
                    db.prepareCached("SELECT node_id FROM kg_aliases WHERE alias = ? LIMIT ?");
                if (!stmtR)
                    return stmtR.error();
                auto stmt = std::move(stmtR).value();

                auto br = stmt->bind(1, alias);
                if (!br)
                    return br.error();
                br = stmt->bind(2, static_cast<int64_t>(limit));
                if (!br)
                    return br.error();

                std::vector<AliasResolution> out;
                while (true) {
                    auto step = stmt->step();
                    if (!step)
                        return step.error();
                    if (!step.value())
                        break;
                    AliasResolution ar;
                    ar.nodeId = stmt->getInt64(0);
                    ar.score = 1.0f;
                    out.push_back(ar);
                }
                return out;
            });
    }

    Result<std::vector<KGAlias>> getAliasesForNode(std::int64_t nodeId, std::size_t limit,
                                                   std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGAlias>> {
            auto stmtR = db.prepare("SELECT id, node_id, alias, source, confidence "
                                    "FROM kg_aliases WHERE node_id = ? "
                                    "ORDER BY confidence DESC, alias ASC LIMIT ? OFFSET ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            auto br = stmt.bind(1, nodeId);
            if (!br)
                return br.error();
            br = stmt.bind(2, static_cast<int64_t>(limit));
            if (!br)
                return br.error();
            br = stmt.bind(3, static_cast<int64_t>(offset));
            if (!br)
                return br.error();

            std::vector<KGAlias> out;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                KGAlias alias;
                alias.id = stmt.getInt64(0);
                alias.nodeId = stmt.getInt64(1);
                alias.alias = stmt.getString(2);
                alias.source =
                    stmt.isNull(3) ? std::nullopt : std::optional<std::string>(stmt.getString(3));
                alias.confidence = static_cast<float>(stmt.getDouble(4));
                out.push_back(std::move(alias));
            }
            return out;
        });
    }

    Result<std::vector<AliasResolution>> resolveAliasFuzzy(std::string_view aliasQuery,
                                                           std::size_t limit) override {
        if (!cfg_.enable_alias_fts) {
            return resolveAliasExact(aliasQuery, limit);
        }
        bool fallbackToExact = false;
        auto res =
            readPool()->withConnection([&](Database& db) -> Result<std::vector<AliasResolution>> {
                // Use FTS if available; fall back to exact after releasing the connection so
                // single-connection pools cannot self-deadlock on nested acquire.
                auto existsR = db.tableExists("kg_aliases_fts");
                if (!existsR)
                    return existsR.error();
                if (!existsR.value()) {
                    fallbackToExact = true;
                    return std::vector<AliasResolution>{};
                }

                auto stmtR = db.prepareCached("SELECT a.node_id, 1.0 AS score "
                                              "FROM kg_aliases_fts f "
                                              "JOIN kg_aliases a ON a.id = f.rowid "
                                              "WHERE kg_aliases_fts MATCH ? "
                                              "LIMIT ?");
                if (!stmtR)
                    return stmtR.error();
                auto stmt = std::move(stmtR).value();

                // kg_aliases_fts has a single column (alias); FTS field-selector syntax
                // can only fail with "no such column" here. Quote queries containing
                // ':' (C++ qualified names, paths, drive letters) as literal phrases.
                const std::string sanitizedQuery =
                    aliasQuery.find(':') != std::string_view::npos
                        ? quoteFts5Literal(aliasQuery)
                        : sanitizeFts5UserQuery(std::string(aliasQuery));
                auto br = stmt->bind(1, sanitizedQuery);
                if (!br)
                    return br.error();
                br = stmt->bind(2, static_cast<int64_t>(limit));
                if (!br)
                    return br.error();

                std::vector<AliasResolution> out;
                while (true) {
                    auto step = stmt->step();
                    if (!step)
                        return step.error();
                    if (!step.value())
                        break;
                    AliasResolution ar;
                    ar.nodeId = stmt->getInt64(0);
                    ar.score = 1.0f;
                    out.push_back(ar);
                }
                return out;
            });
        if (fallbackToExact) {
            return resolveAliasExact(aliasQuery, limit);
        }
        return res;
    }

    Result<void> removeAliasById(std::int64_t aliasId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto stmtR = db.prepare("DELETE FROM kg_aliases WHERE id = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, aliasId);
            if (!br)
                return br.error();
            return stmt.execute();
        });
    }

    Result<void> removeAliasesForNode(std::int64_t nodeId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto stmtR = db.prepare("DELETE FROM kg_aliases WHERE node_id = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, nodeId);
            if (!br)
                return br.error();
            return stmt.execute();
        });
    }

    // Edges (minimal neighbor support)
    Result<std::int64_t> addEdge(const KGEdge& edge) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto stmtR =
                db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, relation, "
                                 "weight, created_time, properties) "
                                 "VALUES (?, ?, ?, ?, ?, ?)");
            if (!stmtR)
                return stmtR.error();
            auto& stmt = *stmtR.value();

            auto br = stmt.bind(1, edge.srcNodeId);
            if (!br)
                return br.error();
            br = stmt.bind(2, edge.dstNodeId);
            if (!br)
                return br.error();
            br = stmt.bind(3, edge.relation);
            if (!br)
                return br.error();
            br = stmt.bind(4, static_cast<double>(edge.weight));
            if (!br)
                return br.error();
            if (edge.createdTime.has_value()) {
                br = stmt.bind(5, edge.createdTime.value());
            } else {
                br = stmt.bind(5, nullptr);
            }
            if (!br)
                return br.error();
            if (edge.properties.has_value()) {
                br = stmt.bind(6, edge.properties.value());
            } else {
                br = stmt.bind(6, nullptr);
            }
            if (!br)
                return br.error();

            auto ex = stmt.execute();
            if (!ex)
                return ex.error();
            return db.lastInsertRowId();
        });
    }

    Result<void> addEdges(const std::vector<KGEdge>& edges) override {
        if (edges.empty())
            return Result<void>();
        return withWriteConnection([&](Database& db) -> Result<void> {
            return db.transaction([&]() -> Result<void> {
                auto stmtR =
                    db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, relation, "
                                     "weight, created_time, properties) "
                                     "VALUES (?, ?, ?, ?, ?, ?)");
                if (!stmtR)
                    return stmtR.error();
                auto& stmt = *stmtR.value();

                for (const auto& e : edges) {
                    auto br = stmt.clearBindings();
                    if (!br)
                        return br.error();
                    br = stmt.bind(1, e.srcNodeId);
                    if (!br)
                        return br.error();
                    br = stmt.bind(2, e.dstNodeId);
                    if (!br)
                        return br.error();
                    br = stmt.bind(3, e.relation);
                    if (!br)
                        return br.error();
                    br = stmt.bind(4, static_cast<double>(e.weight));
                    if (!br)
                        return br.error();
                    if (e.createdTime.has_value()) {
                        br = stmt.bind(5, e.createdTime.value());
                    } else {
                        br = stmt.bind(5, nullptr);
                    }
                    if (!br)
                        return br;
                    if (e.properties.has_value()) {
                        br = stmt.bind(6, e.properties.value());
                    } else {
                        br = stmt.bind(6, nullptr);
                    }
                    if (!br)
                        return br;

                    auto ex = stmt.execute();
                    if (!ex)
                        return ex.error();
                    auto rr = stmt.reset();
                    if (!rr)
                        return rr;
                }
                return Result<void>();
            });
        });
    }

    Result<void> addEdgesUnique(const std::vector<KGEdge>& edges) override {
        if (edges.empty())
            return Result<void>();
        return withWriteConnection([&](Database& db) -> Result<void> {
            return db.transaction([&]() -> Result<void> {
                // Rely on the unique index `idx_kg_edges_uq` over
                // (src_node_id, dst_node_id, relation) for dedup, but refresh
                // existing semantic/derived edges instead of freezing stale scores.
                auto stmtR = db.prepareCached(
                    "INSERT INTO kg_edges "
                    "(src_node_id, dst_node_id, relation, weight, created_time, "
                    "properties) VALUES (?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(src_node_id, dst_node_id, relation) DO UPDATE SET "
                    "weight = MAX(kg_edges.weight, excluded.weight), "
                    "created_time = COALESCE(excluded.created_time, kg_edges.created_time), "
                    "properties = CASE "
                    "  WHEN excluded.weight >= kg_edges.weight "
                    "  THEN COALESCE(excluded.properties, kg_edges.properties) "
                    "  ELSE kg_edges.properties "
                    "END");
                if (!stmtR)
                    return stmtR.error();
                auto& stmt = *stmtR.value();

                for (const auto& e : edges) {
                    auto br = stmt.clearBindings();
                    if (!br)
                        return br.error();
                    br = stmt.bind(1, e.srcNodeId);
                    if (!br)
                        return br.error();
                    br = stmt.bind(2, e.dstNodeId);
                    if (!br)
                        return br.error();
                    br = stmt.bind(3, e.relation);
                    if (!br)
                        return br.error();
                    br = stmt.bind(4, static_cast<double>(e.weight));
                    if (!br)
                        return br.error();
                    if (e.createdTime.has_value())
                        br = stmt.bind(5, e.createdTime.value());
                    else
                        br = stmt.bind(5, nullptr);
                    if (!br)
                        return br.error();
                    if (e.properties.has_value())
                        br = stmt.bind(6, e.properties.value());
                    else
                        br = stmt.bind(6, nullptr);
                    if (!br)
                        return br.error();
                    auto ex = stmt.execute();
                    if (!ex)
                        return ex.error();
                    auto rr = stmt.reset();
                    if (!rr)
                        return rr;
                }
                return Result<void>();
            });
        });
    }

    Result<std::vector<KGEdge>> getEdgesFrom(std::int64_t srcNodeId,
                                             std::optional<std::string_view> relation,
                                             std::size_t limit, std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGEdge>> {
            std::string sql =
                "SELECT id, src_node_id, dst_node_id, relation, weight, created_time, properties "
                "FROM kg_edges WHERE src_node_id = ?";
            if (relation.has_value()) {
                sql += " AND relation = ?";
            }
            sql += " ORDER BY weight DESC, created_time DESC, id DESC LIMIT ? OFFSET ?";

            auto stmtR = db.prepareCached(sql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            int idx = 1;
            auto br = stmt->bind(idx++, srcNodeId);
            if (!br)
                return br.error();
            if (relation.has_value()) {
                br = stmt->bind(idx++, relation.value());
                if (!br)
                    return br.error();
            }
            br = stmt->bind(idx++, static_cast<int64_t>(limit));
            if (!br)
                return br.error();
            br = stmt->bind(idx, static_cast<int64_t>(offset));
            if (!br)
                return br.error();

            std::vector<KGEdge> out;
            while (true) {
                auto step = stmt->step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                KGEdge e;
                e.id = stmt->getInt64(0);
                e.srcNodeId = stmt->getInt64(1);
                e.dstNodeId = stmt->getInt64(2);
                e.relation = stmt->getString(3);
                e.weight = static_cast<float>(stmt->getDouble(4));
                if (!stmt->isNull(5))
                    e.createdTime = stmt->getInt64(5);
                if (!stmt->isNull(6))
                    e.properties = stmt->getString(6);
                out.push_back(std::move(e));
            }
            return out;
        });
    }

    Result<std::vector<KGEdge>> getEdgesAfterId(std::int64_t afterEdgeId,
                                                std::size_t limit) override {
        if (limit == 0) {
            return std::vector<KGEdge>{};
        }
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGEdge>> {
            auto stmtR = db.prepareCached("SELECT " + std::string(kKgEdgeColumns) +
                                          " FROM kg_edges WHERE id > ? ORDER BY id LIMIT ?");
            if (!stmtR) {
                return stmtR.error();
            }
            auto& stmt = *stmtR.value();
            if (auto bound = stmt.bind(1, afterEdgeId); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(2, static_cast<int64_t>(std::min<std::size_t>(
                                              limit, std::numeric_limits<int64_t>::max())));
                !bound) {
                return bound.error();
            }
            std::vector<KGEdge> out;
            while (true) {
                auto step = stmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                out.push_back(hydrateKgEdgeRow(stmt));
            }
            return out;
        });
    }

    Result<std::vector<KGEdge>> getEdgesBetween(std::int64_t srcNodeId, std::int64_t dstNodeId,
                                                std::string_view relation) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGEdge>> {
            auto stmtR = db.prepareCached(
                "SELECT " + std::string(kKgEdgeColumns) +
                " FROM kg_edges WHERE src_node_id = ? AND dst_node_id = ? AND relation = ? "
                "ORDER BY id");
            if (!stmtR) {
                return stmtR.error();
            }
            auto& stmt = *stmtR.value();
            if (auto bound = stmt.bind(1, srcNodeId); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(2, dstNodeId); !bound) {
                return bound.error();
            }
            if (auto bound = stmt.bind(3, relation); !bound) {
                return bound.error();
            }
            std::vector<KGEdge> out;
            while (true) {
                auto step = stmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                out.push_back(hydrateKgEdgeRow(stmt));
            }
            return out;
        });
    }

    Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesFromBatch(const std::vector<std::int64_t>& srcNodeIds,
                      std::optional<std::string_view> relation, std::size_t limitPerNode) override {
        return getEdgesBatch(srcNodeIds, relation, limitPerNode, false);
    }

private:
    Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesBatch(const std::vector<std::int64_t>& nodeIds,
                  std::optional<std::string_view> relation, std::size_t limitPerNode,
                  bool incoming) {
        using ResultMap = std::unordered_map<std::int64_t, std::vector<KGEdge>>;
        if (nodeIds.empty() || limitPerNode == 0)
            return ResultMap{};
        if (limitPerNode > static_cast<std::size_t>(std::numeric_limits<int64_t>::max())) {
            return Error{ErrorCode::InvalidArgument,
                         "Per-node edge limit exceeds SQLite integer range"};
        }
        auto uniqueIds = nodeIds;
        std::sort(uniqueIds.begin(), uniqueIds.end());
        uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
        return readPool()->withConnection([&](Database& db) -> Result<ResultMap> {
            const int fixedParameters = relation ? 2 : 1;
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit <= fixedParameters) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit an edge query"};
            }
            // Bound SQL size even on connections configured with very large variable limits.
            const auto batchSize = std::min<std::size_t>(512, variableLimit - fixedParameters);
            // Keep the original single-query snapshot across all chunks; savepoints also
            // work when this connection already belongs to a caller-owned transaction.
            auto started = db.execute("SAVEPOINT yams_edge_batch_read");
            if (!started)
                return started.error();
            struct Savepoint {
                Database& db;
                bool active{true};
                ~Savepoint() {
                    if (active) {
                        (void)db.execute("ROLLBACK TO yams_edge_batch_read");
                        (void)db.execute("RELEASE yams_edge_batch_read");
                    }
                }
            } savepoint{db};
            const std::string column = incoming ? "dst_node_id" : "src_node_id";
            // Preserve the two APIs' existing, distinct selection policies.
            const std::string ordering =
                incoming ? "id" : "weight DESC, created_time DESC, id DESC";
            ResultMap out;
            out.reserve(uniqueIds.size());
            for (std::size_t offset = 0; offset < uniqueIds.size();) {
                const auto count = std::min(batchSize, uniqueIds.size() - offset);
                std::string placeholders;
                for (std::size_t i = 0; i < count; ++i) {
                    if (i)
                        placeholders += ',';
                    placeholders += '?';
                }
                std::string sql = "SELECT id, src_node_id, dst_node_id, relation, weight, "
                                  "created_time, properties "
                                  "FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY " +
                                  column + " ORDER BY " + ordering +
                                  ") as rn FROM kg_edges WHERE " + column + " IN (" + placeholders +
                                  ")";
                if (relation)
                    sql += " AND relation = ?";
                sql += ") WHERE rn <= ? ORDER BY " + column + ", rn";
                auto stmtR = db.prepare(sql);
                if (!stmtR)
                    return stmtR.error();
                auto stmt = std::move(stmtR).value();
                int idx = 1;
                for (std::size_t i = 0; i < count; ++i) {
                    auto bound = stmt.bind(idx++, uniqueIds[offset + i]);
                    if (!bound)
                        return bound.error();
                }
                if (relation) {
                    auto bound = stmt.bind(idx++, *relation);
                    if (!bound)
                        return bound.error();
                }
                auto bound = stmt.bind(idx, static_cast<int64_t>(limitPerNode));
                if (!bound)
                    return bound.error();
                while (true) {
                    auto step = stmt.step();
                    if (!step)
                        return step.error();
                    if (!step.value())
                        break;
                    KGEdge edge;
                    edge.id = stmt.getInt64(0);
                    edge.srcNodeId = stmt.getInt64(1);
                    edge.dstNodeId = stmt.getInt64(2);
                    edge.relation = stmt.getString(3);
                    edge.weight = static_cast<float>(stmt.getDouble(4));
                    if (!stmt.isNull(5))
                        edge.createdTime = stmt.getInt64(5);
                    if (!stmt.isNull(6))
                        edge.properties = stmt.getString(6);
                    const auto key = incoming ? edge.dstNodeId : edge.srcNodeId;
                    out[key].push_back(std::move(edge));
                }
                offset += count;
            }
            auto released = db.execute("RELEASE yams_edge_batch_read");
            if (!released)
                return released.error();
            savepoint.active = false;
            return out;
        });
    }

public:
    Result<std::vector<KGEdge>> getEdgesTo(std::int64_t dstNodeId,
                                           std::optional<std::string_view> relation,
                                           std::size_t limit, std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGEdge>> {
            std::string sql =
                "SELECT id, src_node_id, dst_node_id, relation, weight, created_time, properties "
                "FROM kg_edges WHERE dst_node_id = ?";
            if (relation.has_value()) {
                sql += " AND relation = ?";
            }
            sql += " ORDER BY weight DESC, created_time DESC, id DESC LIMIT ? OFFSET ?";

            auto stmtR = db.prepareCached(sql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            int idx = 1;
            auto br = stmt->bind(idx++, dstNodeId);
            if (!br)
                return br.error();
            if (relation.has_value()) {
                br = stmt->bind(idx++, relation.value());
                if (!br)
                    return br.error();
            }
            br = stmt->bind(idx++, static_cast<int64_t>(limit));
            if (!br)
                return br.error();
            br = stmt->bind(idx, static_cast<int64_t>(offset));
            if (!br)
                return br.error();

            std::vector<KGEdge> out;
            while (true) {
                auto step = stmt->step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                KGEdge e;
                e.id = stmt->getInt64(0);
                e.srcNodeId = stmt->getInt64(1);
                e.dstNodeId = stmt->getInt64(2);
                e.relation = stmt->getString(3);
                e.weight = static_cast<float>(stmt->getDouble(4));
                if (!stmt->isNull(5))
                    e.createdTime = stmt->getInt64(5);
                if (!stmt->isNull(6))
                    e.properties = stmt->getString(6);
                out.push_back(std::move(e));
            }
            return out;
        });
    }

    Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesToBatch(const std::vector<std::int64_t>& dstNodeIds,
                    std::optional<std::string_view> relation, std::size_t limitPerNode) override {
        return getEdgesBatch(dstNodeIds, relation, limitPerNode, true);
    }

    Result<std::vector<KGEdge>> getEdgesBidirectional(std::int64_t nodeId,
                                                      std::optional<std::string_view> relation,
                                                      std::size_t limit) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGEdge>> {
            // Single query for both incoming and outgoing edges using UNION
            std::string sql =
                "SELECT id, src_node_id, dst_node_id, relation, weight, created_time, properties "
                "FROM kg_edges WHERE src_node_id = ?";
            if (relation.has_value()) {
                sql += " AND relation = ?";
            }
            sql +=
                " UNION ALL "
                "SELECT id, src_node_id, dst_node_id, relation, weight, created_time, properties "
                "FROM kg_edges WHERE dst_node_id = ?";
            if (relation.has_value()) {
                sql += " AND relation = ?";
            }
            // Strongest edges first, so a LIMIT truncates the weakest rather than the newest.
            sql += " ORDER BY weight DESC, created_time DESC, id DESC LIMIT ?";

            auto stmtR = db.prepare(sql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            int idx = 1;
            // Bind for first SELECT (src_node_id = ?)
            auto br = stmt.bind(idx++, nodeId);
            if (!br)
                return br.error();
            if (relation.has_value()) {
                br = stmt.bind(idx++, relation.value());
                if (!br)
                    return br.error();
            }
            // Bind for second SELECT (dst_node_id = ?)
            br = stmt.bind(idx++, nodeId);
            if (!br)
                return br.error();
            if (relation.has_value()) {
                br = stmt.bind(idx++, relation.value());
                if (!br)
                    return br.error();
            }
            br = stmt.bind(idx, static_cast<int64_t>(limit));
            if (!br)
                return br.error();

            std::vector<KGEdge> out;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                KGEdge e;
                e.id = stmt.getInt64(0);
                e.srcNodeId = stmt.getInt64(1);
                e.dstNodeId = stmt.getInt64(2);
                e.relation = stmt.getString(3);
                e.weight = static_cast<float>(stmt.getDouble(4));
                if (!stmt.isNull(5))
                    e.createdTime = stmt.getInt64(5);
                if (!stmt.isNull(6))
                    e.properties = stmt.getString(6);
                out.push_back(std::move(e));
            }
            return out;
        });
    }

    Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesBidirectionalBatch(const std::vector<std::int64_t>& nodeIds,
                               std::optional<std::string_view> relation,
                               std::size_t limitPerNode) override {
        using ResultMap = std::unordered_map<std::int64_t, std::vector<KGEdge>>;
        if (nodeIds.empty() || limitPerNode == 0) {
            return ResultMap{};
        }
        if (limitPerNode > static_cast<std::size_t>(std::numeric_limits<int64_t>::max())) {
            return Error{ErrorCode::InvalidArgument,
                         "Per-node edge limit exceeds SQLite integer range"};
        }
        auto uniqueIds = nodeIds;
        std::sort(uniqueIds.begin(), uniqueIds.end());
        uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());

        return readPool()->withConnection([&](Database& db) -> Result<ResultMap> {
            // Each nodeId appears twice (src_node_id IN (...) and dst_node_id IN (...)),
            // plus 1 limit parameter and optional 2 relation parameters.
            const int fixedParameters = relation ? 3 : 1;
            const int variableLimit =
                sqlite3_limit(db.rawHandle(), SQLITE_LIMIT_VARIABLE_NUMBER, -1);
            if (variableLimit < fixedParameters + 2) {
                return Error{ErrorCode::InvalidArgument,
                             "SQLite variable limit cannot fit a bidirectional edge batch query"};
            }
            const auto maxNodesForVars =
                static_cast<std::size_t>(variableLimit - fixedParameters) / 2;
            const auto batchSize = std::min<std::size_t>(250, maxNodesForVars);

            const bool useSavepoint = uniqueIds.size() > batchSize;
            struct Savepoint {
                Database& db;
                bool active{false};
                ~Savepoint() {
                    if (active) {
                        (void)db.execute("ROLLBACK TO yams_edge_bidir_batch_read");
                        (void)db.execute("RELEASE yams_edge_bidir_batch_read");
                    }
                }
            } savepoint{db, false};
            if (useSavepoint) {
                auto started = db.execute("SAVEPOINT yams_edge_bidir_batch_read");
                if (!started) {
                    return started.error();
                }
                savepoint.active = true;
            }

            ResultMap out;
            out.reserve(uniqueIds.size());
            for (std::size_t offset = 0; offset < uniqueIds.size();) {
                const auto count = std::min(batchSize, uniqueIds.size() - offset);
                const auto placeholders = buildSqlPlaceholders(count);
                std::string sql =
                    "WITH combined AS ("
                    "SELECT src_node_id AS anchor_id, id, src_node_id, dst_node_id, relation, "
                    "weight, created_time, properties FROM kg_edges WHERE src_node_id IN (" +
                    placeholders + ")";
                if (relation) {
                    sql += " AND relation = ?";
                }
                sql += " UNION ALL "
                       "SELECT dst_node_id AS anchor_id, id, src_node_id, dst_node_id, relation, "
                       "weight, created_time, properties FROM kg_edges WHERE dst_node_id IN (" +
                       placeholders + ")";
                if (relation) {
                    sql += " AND relation = ?";
                }
                sql += "), ranked AS ("
                       "SELECT anchor_id, id, src_node_id, dst_node_id, relation, weight, "
                       "created_time, properties, "
                       "ROW_NUMBER() OVER (PARTITION BY anchor_id "
                       "ORDER BY weight DESC, created_time DESC, id DESC) AS rn "
                       "FROM combined) "
                       "SELECT anchor_id, id, src_node_id, dst_node_id, relation, weight, "
                       "created_time, properties FROM ranked WHERE rn <= ? ORDER BY anchor_id, rn";

                auto stmtR = db.prepare(sql);
                if (!stmtR) {
                    return stmtR.error();
                }
                auto stmt = std::move(stmtR).value();

                int idx = 1;
                for (std::size_t i = 0; i < count; ++i) {
                    if (auto bound = stmt.bind(idx++, uniqueIds[offset + i]); !bound) {
                        return bound.error();
                    }
                }
                if (relation) {
                    if (auto bound = stmt.bind(idx++, *relation); !bound) {
                        return bound.error();
                    }
                }
                for (std::size_t i = 0; i < count; ++i) {
                    if (auto bound = stmt.bind(idx++, uniqueIds[offset + i]); !bound) {
                        return bound.error();
                    }
                }
                if (relation) {
                    if (auto bound = stmt.bind(idx++, *relation); !bound) {
                        return bound.error();
                    }
                }
                if (auto bound = stmt.bind(idx, static_cast<int64_t>(limitPerNode)); !bound) {
                    return bound.error();
                }

                while (true) {
                    auto step = stmt.step();
                    if (!step) {
                        return step.error();
                    }
                    if (!step.value()) {
                        break;
                    }
                    const auto anchorId = stmt.getInt64(0);
                    KGEdge edge;
                    edge.id = stmt.getInt64(1);
                    edge.srcNodeId = stmt.getInt64(2);
                    edge.dstNodeId = stmt.getInt64(3);
                    edge.relation = stmt.getString(4);
                    edge.weight = static_cast<float>(stmt.getDouble(5));
                    if (!stmt.isNull(6)) {
                        edge.createdTime = stmt.getInt64(6);
                    }
                    if (!stmt.isNull(7)) {
                        edge.properties = stmt.getString(7);
                    }
                    out[anchorId].push_back(std::move(edge));
                }
                offset += count;
            }

            if (savepoint.active) {
                auto released = db.execute("RELEASE yams_edge_bidir_batch_read");
                if (!released) {
                    return released.error();
                }
                savepoint.active = false;
            }
            return out;
        });
    }

    Result<void>
    forEachEdgeByRelation(std::string_view relation,
                          const std::function<bool(std::int64_t edgeId, std::int64_t srcNodeId,
                                                   std::int64_t dstNodeId, float weight)>& visitor,
                          std::size_t limit) override {
        if (!visitor) {
            return Error{ErrorCode::InvalidArgument, "edge visitor callback is required"};
        }
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto stmtR = limit > 0 ? db.prepare("SELECT id, src_node_id, dst_node_id, weight "
                                                "FROM kg_edges WHERE relation = ? ORDER BY id "
                                                "LIMIT ?")
                                   : db.prepare("SELECT id, src_node_id, dst_node_id, weight "
                                                "FROM kg_edges WHERE relation = ? ORDER BY id");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            auto br = stmt.bind(1, relation);
            if (!br)
                return br.error();
            if (limit > 0) {
                br = stmt.bind(2, static_cast<int64_t>(limit));
                if (!br)
                    return br.error();
            }

            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                const auto keepGoing = visitor(stmt.getInt64(0), stmt.getInt64(1), stmt.getInt64(2),
                                               static_cast<float>(stmt.getDouble(3)));
                if (!keepGoing) {
                    break;
                }
            }
            return Result<void>();
        });
    }

    Result<std::vector<std::int64_t>> neighbors(std::int64_t nodeId,
                                                std::size_t maxNeighbors) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<std::int64_t>> {
            auto stmtR =
                db.prepareCached("SELECT dst_node_id FROM kg_edges WHERE src_node_id = ? LIMIT ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            auto br = stmt->bind(1, nodeId);
            if (!br)
                return br.error();
            br = stmt->bind(2, static_cast<int64_t>(maxNeighbors));
            if (!br)
                return br.error();

            std::vector<std::int64_t> out;
            while (true) {
                auto step = stmt->step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                out.push_back(stmt->getInt64(0));
            }
            return out;
        });
    }

    Result<void> removeEdgeById(std::int64_t edgeId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto stmtR = db.prepare("DELETE FROM kg_edges WHERE id = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, edgeId);
            if (!br)
                return br.error();
            return stmt.execute();
        });
    }

    // Document Entities
    Result<void> addDocEntities(const std::vector<DocEntity>& entities) override {
        if (entities.empty())
            return Result<void>();
        return withWriteConnection([&](Database& db) -> Result<void> {
            return db.transaction([&]() -> Result<void> {
                auto stmtR =
                    db.prepareCached("INSERT INTO kg_doc_entities (document_id, entity_text, "
                                     "node_id, start_offset, end_offset, confidence, extractor) "
                                     "VALUES (?, ?, ?, ?, ?, ?, ?)");
                if (!stmtR)
                    return stmtR.error();
                auto& stmt = *stmtR.value();

                for (const auto& de : entities) {
                    auto br = stmt.clearBindings();
                    if (!br)
                        return br;
                    br = stmt.bind(1, de.documentId);
                    if (!br)
                        return br;
                    br = stmt.bind(2, de.entityText);
                    if (!br)
                        return br;
                    if (de.nodeId.has_value()) {
                        br = stmt.bind(3, de.nodeId.value());
                    } else {
                        br = stmt.bind(3, nullptr);
                    }
                    if (!br)
                        return br;
                    if (de.startOffset.has_value()) {
                        br = stmt.bind(4, de.startOffset.value());
                    } else {
                        br = stmt.bind(4, nullptr);
                    }
                    if (!br)
                        return br;
                    if (de.endOffset.has_value()) {
                        br = stmt.bind(5, de.endOffset.value());
                    } else {
                        br = stmt.bind(5, nullptr);
                    }
                    if (!br)
                        return br;
                    if (de.confidence.has_value()) {
                        br = stmt.bind(6, static_cast<double>(de.confidence.value()));
                    } else {
                        br = stmt.bind(6, nullptr);
                    }
                    if (!br)
                        return br;
                    if (de.extractor.has_value()) {
                        br = stmt.bind(7, de.extractor.value());
                    } else {
                        br = stmt.bind(7, nullptr);
                    }
                    if (!br)
                        return br;

                    auto ex = stmt.execute();
                    if (!ex)
                        return ex;
                    auto rr = stmt.reset();
                    if (!rr)
                        return rr;
                }
                applyEntityCountDelta(static_cast<std::int64_t>(entities.size()),
                                      countNativeEntitiesFromDocEntities(entities),
                                      countNerEntitiesFromDocEntities(entities));
                return Result<void>();
            });
        });
    }

    Result<std::optional<std::int64_t>> getDocumentIdByHash(std::string_view sha256) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<std::int64_t>> {
            auto stmtR = db.prepareCached("SELECT id FROM documents WHERE sha256_hash = ? LIMIT 1");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt->bind(1, sha256);
            if (!br)
                return br.error();
            auto step = stmt->step();
            if (!step)
                return step.error();
            if (!step.value())
                return std::optional<std::int64_t>{};
            return std::optional<std::int64_t>{stmt->getInt64(0)};
        });
    }

    Result<std::optional<std::int64_t>> getDocumentIdByPath(std::string_view file_path) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<std::int64_t>> {
            auto stmtR = db.prepareCached("SELECT id FROM documents WHERE file_path = ? LIMIT 1");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt->bind(1, file_path);
            if (!br)
                return br.error();
            auto step = stmt->step();
            if (!step)
                return step.error();
            if (!step.value())
                return std::optional<std::int64_t>{};
            return std::optional<std::int64_t>{stmt->getInt64(0)};
        });
    }

    Result<std::optional<std::int64_t>> getDocumentIdByName(std::string_view file_name) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<std::int64_t>> {
            auto stmtR = db.prepare("SELECT id FROM documents WHERE file_name = ? LIMIT 1");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, file_name);
            if (!br)
                return br.error();
            auto step = stmt.step();
            if (!step)
                return step.error();
            if (!step.value())
                return std::optional<std::int64_t>{};
            return std::optional<std::int64_t>{stmt.getInt64(0)};
        });
    }

    Result<std::optional<std::string>> getDocumentHashById(std::int64_t documentId) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::optional<std::string>> {
            auto stmtR = db.prepare("SELECT sha256_hash FROM documents WHERE id = ? LIMIT 1");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, documentId);
            if (!br)
                return br.error();
            auto step = stmt.step();
            if (!step)
                return step.error();
            if (!step.value())
                return std::optional<std::string>{};
            return std::optional<std::string>{stmt.getString(0)};
        });
    }

    Result<std::vector<DocEntity>> getDocEntitiesForDocument(std::int64_t documentId,
                                                             std::size_t limit,
                                                             std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<DocEntity>> {
            auto stmtR =
                db.prepareCached("SELECT id, document_id, entity_text, node_id, start_offset, "
                                 "end_offset, confidence, extractor "
                                 "FROM kg_doc_entities WHERE document_id = ? LIMIT ? OFFSET ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();

            auto br = stmt->bind(1, documentId);
            if (!br)
                return br.error();
            br = stmt->bind(2, static_cast<int64_t>(limit));
            if (!br)
                return br.error();
            br = stmt->bind(3, static_cast<int64_t>(offset));
            if (!br)
                return br.error();

            std::vector<DocEntity> out;
            while (true) {
                auto step = stmt->step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                DocEntity de;
                de.id = stmt->getInt64(0);
                de.documentId = stmt->getInt64(1);
                de.entityText = stmt->getString(2);
                if (!stmt->isNull(3))
                    de.nodeId = stmt->getInt64(3);
                if (!stmt->isNull(4))
                    de.startOffset = stmt->getInt64(4);
                if (!stmt->isNull(5))
                    de.endOffset = stmt->getInt64(5);
                if (!stmt->isNull(6))
                    de.confidence = static_cast<float>(stmt->getDouble(6));
                if (!stmt->isNull(7))
                    de.extractor = stmt->getString(7);
                out.push_back(std::move(de));
            }
            return out;
        });
    }

    Result<void> deleteDocEntitiesForDocument(std::int64_t documentId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            auto priorCounts = queryDocumentEntityCounts(db, documentId);
            if (!priorCounts) {
                return priorCounts.error();
            }
            auto stmtR = db.prepare("DELETE FROM kg_doc_entities WHERE document_id = ?");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, documentId);
            if (!br)
                return br.error();
            auto execResult = stmt.execute();
            if (!execResult) {
                return execResult.error();
            }
            applyEntityCountDelta(-priorCounts.value().totalCount,
                                  -priorCounts.value().nativeSymbolCount,
                                  -priorCounts.value().nerEntityCount);
            return Result<void>();
        });
    }

    // Document/File Cleanup
    Result<std::int64_t> deleteNodesForDocumentHash(std::string_view documentHash) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            std::int64_t totalDeleted = 0;

            // Delete the doc:<hash> node
            std::string docNodeKey = "doc:" + std::string(documentHash);
            auto docStmtR = db.prepare("DELETE FROM kg_nodes WHERE node_key = ?");
            if (!docStmtR)
                return docStmtR.error();
            auto docStmt = std::move(docStmtR).value();
            auto br = docStmt.bind(1, docNodeKey);
            if (!br)
                return br.error();
            auto execR = docStmt.execute();
            if (!execR)
                return execR.error();
            if (auto added = accumulateDeletedRows(totalDeleted, db.changes()); !added)
                return added.error();

            // Delete symbol nodes that have this document_hash in their properties
            auto symStmtR = db.prepare(R"(
                DELETE FROM kg_nodes
                WHERE CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.document_hash') END = ?
                  AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
            )");
            if (!symStmtR)
                return symStmtR.error();
            auto symStmt = std::move(symStmtR).value();
            br = symStmt.bind(1, documentHash);
            if (!br)
                return br.error();
            execR = symStmt.execute();
            if (!execR)
                return execR.error();
            if (auto added = accumulateDeletedRows(totalDeleted, db.changes()); !added)
                return added.error();

            spdlog::debug("deleteNodesForDocumentHash: deleted {} nodes for hash {}", totalDeleted,
                          documentHash);
            return totalDeleted;
        });
    }

    Result<DocumentGraphCleanupResult>
    deleteDocumentGraphData(const std::vector<DocumentGraphCleanupTarget>& targets) override {
        auto batchResult = beginWriteBatch();
        if (!batchResult) {
            return batchResult.error();
        }
        auto batch = std::exchange(batchResult.value(), nullptr);
        auto cleanupResult = batch->deleteDocumentGraphData(targets);
        if (!cleanupResult) {
            return cleanupResult.error();
        }
        if (auto commitResult = batch->commit(); !commitResult) {
            return commitResult.error();
        }
        return cleanupResult.value();
    }

    Result<std::int64_t> deleteNodesForSourceFile(std::string_view filePath) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            // Canonical symbol nodes (kind:qualName@file) carry file_path; unresolved
            // reference nodes carry source_file. Neither has a document_hash, so they are not
            // covered by deleteNodesForDocumentHash. Their edges cascade via FK once removed.
            auto stmtR = db.prepare(R"(
                DELETE FROM kg_nodes
                WHERE (CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.file_path') END = ?
                   OR CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.source_file') END = ?)
                  AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
            )");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            if (auto br = stmt.bind(1, filePath); !br)
                return br.error();
            if (auto br = stmt.bind(2, filePath); !br)
                return br.error();
            if (auto execR = stmt.execute(); !execR)
                return execR.error();
            const auto deleted = static_cast<std::int64_t>(db.changes());
            spdlog::debug("deleteNodesForSourceFile: deleted {} nodes for path {}", deleted,
                          filePath);
            return deleted;
        });
    }

    Result<std::int64_t> deleteOrphanedNodes() override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            // NOT IN subqueries exclude NULLs explicitly (SQL NULL semantics would otherwise
            // make the predicate never match). Edges of deleted nodes cascade via FK.
            // Nodes carrying an `ns` property belong to an external caller (graph ingest) and are
            // never treated as document-bound; only the doc:/blob: key clauses still apply.
            static constexpr const char* kSql = R"SQL(
                DELETE FROM kg_nodes WHERE
                  (node_key LIKE 'doc:%' AND substr(node_key, 5) NOT IN
                     (SELECT sha256_hash FROM documents WHERE sha256_hash IS NOT NULL))
                  OR (node_key LIKE 'blob:%' AND substr(node_key, 6) NOT IN
                     (SELECT sha256_hash FROM documents WHERE sha256_hash IS NOT NULL))
                  OR (NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
                      AND ((CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.document_hash') END IS NOT NULL
                      AND CASE WHEN json_valid(properties)
                               THEN json_extract(properties, '$.document_hash') END NOT IN
                         (SELECT sha256_hash FROM documents WHERE sha256_hash IS NOT NULL))
                  OR (CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.file_path') END IS NOT NULL
                      AND CASE WHEN json_valid(properties)
                               THEN json_extract(properties, '$.file_path') END NOT IN
                         (SELECT file_path FROM documents WHERE file_path IS NOT NULL))
                  OR (CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.source_file') END IS NOT NULL
                      AND CASE WHEN json_valid(properties)
                               THEN json_extract(properties, '$.source_file') END NOT IN
                         (SELECT file_path FROM documents WHERE file_path IS NOT NULL))))
            )SQL";
            auto stmtR = db.prepare(kSql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            if (auto execR = stmt.execute(); !execR)
                return execR.error();
            const auto deleted = static_cast<std::int64_t>(db.changes());
            spdlog::debug("deleteOrphanedNodes: deleted {} orphaned nodes", deleted);
            return deleted;
        });
    }

    Result<std::int64_t> deleteEdgesForSourceFile(std::string_view filePath) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto stmtR = db.prepare(R"(
                DELETE FROM kg_edges
                WHERE CASE WHEN json_valid(properties)
                           THEN json_extract(properties, '$.source_file') END = ?
                  AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
            )");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, filePath);
            if (!br)
                return br.error();
            auto execR = stmt.execute();
            if (!execR)
                return execR.error();
            auto deleted = db.changes();
            spdlog::debug("deleteEdgesForSourceFile: deleted {} edges for path {}", deleted,
                          filePath);
            return deleted;
        });
    }

    Result<std::int64_t> deleteEdgesByRelation(std::string_view relation) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto stmtR = db.prepare(std::string("DELETE FROM kg_edges WHERE relation = ? AND ") +
                                    kNotNamespacedSql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, relation);
            if (!br)
                return br.error();
            auto execR = stmt.execute();
            if (!execR)
                return execR.error();
            auto deleted = db.changes();
            spdlog::debug("deleteEdgesByRelation: deleted {} edges for relation {}", deleted,
                          relation);
            return deleted;
        });
    }

    Result<std::int64_t> deleteOrphanedEdges() override {
        constexpr std::int64_t kBatchSize = 1000;
        std::int64_t totalDeleted = 0;
        std::int64_t lastRowid = 0;
        while (true) {
            auto batchRes = withWriteConnection(
                [&](Database& db) -> Result<std::pair<std::int64_t, std::int64_t>> {
                    std::vector<std::int64_t> batchRowids;
                    batchRowids.reserve(static_cast<std::size_t>(kBatchSize));
                    {
                        auto selectR = db.prepare(R"(
                            SELECT rowid FROM kg_edges
                            WHERE rowid > ?
                              AND (NOT EXISTS (
                                       SELECT 1 FROM kg_nodes n WHERE n.id = kg_edges.src_node_id
                                   ) OR NOT EXISTS (
                                       SELECT 1 FROM kg_nodes n WHERE n.id = kg_edges.dst_node_id
                                   ))
                            ORDER BY rowid
                            LIMIT ?
                        )");
                        if (!selectR)
                            return selectR.error();
                        auto selectStmt = std::move(selectR).value();
                        if (auto br = selectStmt.bind(1, lastRowid); !br)
                            return br.error();
                        if (auto br = selectStmt.bind(2, kBatchSize); !br)
                            return br.error();
                        while (true) {
                            auto stepR = selectStmt.step();
                            if (!stepR)
                                return stepR.error();
                            if (!stepR.value())
                                break;
                            batchRowids.push_back(selectStmt.getInt64(0));
                        }
                    }
                    if (batchRowids.empty()) {
                        return std::pair<std::int64_t, std::int64_t>{0, lastRowid};
                    }
                    const std::int64_t nextCursor = batchRowids.back();
                    auto tx = db.transaction([&]() -> Result<void> {
                        auto delR = db.prepare("DELETE FROM kg_edges WHERE rowid = ?");
                        if (!delR)
                            return delR.error();
                        auto delStmt = std::move(delR).value();
                        for (const auto rid : batchRowids) {
                            if (auto r = delStmt.reset(); !r)
                                return r.error();
                            if (auto b = delStmt.bind(1, rid); !b)
                                return b.error();
                            if (auto e = delStmt.execute(); !e)
                                return e.error();
                        }
                        return {};
                    });
                    if (!tx)
                        return tx.error();
                    return std::pair<std::int64_t, std::int64_t>{
                        static_cast<std::int64_t>(batchRowids.size()), nextCursor};
                });
            if (!batchRes)
                return batchRes.error();
            const auto [deletedCount, nextCursor] = batchRes.value();
            lastRowid = nextCursor;
            if (auto added = accumulateDeletedRows(totalDeleted, deletedCount); !added)
                return added.error();
            if (deletedCount < kBatchSize)
                break;
        }
        spdlog::debug("deleteOrphanedEdges: deleted {} edges", totalDeleted);
        return totalDeleted;
    }

    Result<std::int64_t> deleteOrphanedDocEntities() override {
        constexpr std::int64_t kBatchSize = 1000;
        std::int64_t totalDeleted = 0;
        std::int64_t lastRowid = 0;
        while (true) {
            auto batchRes = withWriteConnection(
                [&](Database& db) -> Result<std::pair<std::int64_t, std::int64_t>> {
                    std::vector<std::int64_t> batchRowids;
                    batchRowids.reserve(static_cast<std::size_t>(kBatchSize));
                    {
                        auto selectR = db.prepare(R"(
                            SELECT rowid FROM kg_doc_entities
                            WHERE rowid > ?
                              AND NOT EXISTS (
                                  SELECT 1 FROM documents d WHERE d.id = kg_doc_entities.document_id
                              )
                            ORDER BY rowid
                            LIMIT ?
                        )");
                        if (!selectR)
                            return selectR.error();
                        auto selectStmt = std::move(selectR).value();
                        if (auto br = selectStmt.bind(1, lastRowid); !br)
                            return br.error();
                        if (auto br = selectStmt.bind(2, kBatchSize); !br)
                            return br.error();
                        while (true) {
                            auto stepR = selectStmt.step();
                            if (!stepR)
                                return stepR.error();
                            if (!stepR.value())
                                break;
                            batchRowids.push_back(selectStmt.getInt64(0));
                        }
                    }
                    if (batchRowids.empty()) {
                        return std::pair<std::int64_t, std::int64_t>{0, lastRowid};
                    }
                    const std::int64_t nextCursor = batchRowids.back();
                    auto tx = db.transaction([&]() -> Result<void> {
                        auto delR = db.prepare("DELETE FROM kg_doc_entities WHERE rowid = ?");
                        if (!delR)
                            return delR.error();
                        auto delStmt = std::move(delR).value();
                        for (const auto rid : batchRowids) {
                            if (auto r = delStmt.reset(); !r)
                                return r.error();
                            if (auto b = delStmt.bind(1, rid); !b)
                                return b.error();
                            if (auto e = delStmt.execute(); !e)
                                return e.error();
                        }
                        return {};
                    });
                    if (!tx)
                        return tx.error();
                    return std::pair<std::int64_t, std::int64_t>{
                        static_cast<std::int64_t>(batchRowids.size()), nextCursor};
                });
            if (!batchRes)
                return batchRes.error();
            const auto [deletedCount, nextCursor] = batchRes.value();
            lastRowid = nextCursor;
            if (auto added = accumulateDeletedRows(totalDeleted, deletedCount); !added)
                return added.error();
            if (deletedCount < kBatchSize)
                break;
        }
        spdlog::debug("deleteOrphanedDocEntities: deleted {} rows", totalDeleted);
        return totalDeleted;
    }

    Result<std::vector<KGNode>> findIsolatedNodes(std::string_view nodeType,
                                                  std::string_view relation,
                                                  std::size_t limit) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            auto stmtR = db.prepare(R"(
                SELECT n.id, n.node_key, n.label, n.type, n.created_time, n.updated_time, n.properties
                FROM kg_nodes n
                WHERE n.type = ?
                  AND NOT EXISTS (
                      SELECT 1 FROM kg_edges e
                      WHERE e.dst_node_id = n.id AND e.relation = ?
                  )
                ORDER BY n.label
                LIMIT ?
            )");
            if (!stmtR)
                return stmtR.error();

            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, nodeType);
            if (!br)
                return br.error();
            br = stmt.bind(2, relation);
            if (!br)
                return br.error();
            br = stmt.bind(3, static_cast<std::int64_t>(limit));
            if (!br)
                return br.error();

            std::vector<KGNode> results;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;

                KGNode node;
                node.id = stmt.getInt64(0);
                node.nodeKey = stmt.getString(1);
                if (!stmt.isNull(2))
                    node.label = stmt.getString(2);
                if (!stmt.isNull(3))
                    node.type = stmt.getString(3);
                if (!stmt.isNull(4))
                    node.createdTime = stmt.getInt64(4);
                if (!stmt.isNull(5))
                    node.updatedTime = stmt.getInt64(5);
                if (!stmt.isNull(6))
                    node.properties = stmt.getString(6);

                results.push_back(std::move(node));
            }
            return results;
        });
    }

    Result<std::vector<KGNode>> findNodesLackingOutboundEdges(std::string_view nodeType,
                                                              std::string_view relation,
                                                              std::size_t limit) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            auto stmtR = db.prepare(R"(
                SELECT n.id, n.node_key, n.label, n.type, n.created_time, n.updated_time, n.properties
                FROM kg_nodes n
                WHERE n.type = ?
                  AND NOT EXISTS (
                      SELECT 1 FROM kg_edges e
                      WHERE e.src_node_id = n.id AND e.relation = ?
                  )
                ORDER BY n.id
                LIMIT ?
            )");
            if (!stmtR)
                return stmtR.error();

            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, nodeType);
            if (!br)
                return br.error();
            br = stmt.bind(2, relation);
            if (!br)
                return br.error();
            br = stmt.bind(3, static_cast<std::int64_t>(limit));
            if (!br)
                return br.error();

            std::vector<KGNode> results;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;

                KGNode node;
                node.id = stmt.getInt64(0);
                node.nodeKey = stmt.getString(1);
                if (!stmt.isNull(2))
                    node.label = stmt.getString(2);
                if (!stmt.isNull(3))
                    node.type = stmt.getString(3);
                if (!stmt.isNull(4))
                    node.createdTime = stmt.getInt64(4);
                if (!stmt.isNull(5))
                    node.updatedTime = stmt.getInt64(5);
                if (!stmt.isNull(6))
                    node.properties = stmt.getString(6);

                results.push_back(std::move(node));
            }
            return results;
        });
    }

    Result<std::vector<std::pair<std::string, std::size_t>>> getNodeTypeCounts() override {
        return readPool()->withConnection(
            [&](Database& db) -> Result<std::vector<std::pair<std::string, std::size_t>>> {
                auto stmtR = db.prepare(R"(
                SELECT type, COUNT(*) as cnt
                FROM kg_nodes
                WHERE type IS NOT NULL AND type != ''
                GROUP BY type
                ORDER BY cnt DESC
            )");
                if (!stmtR)
                    return stmtR.error();

                auto stmt = std::move(stmtR).value();
                std::vector<std::pair<std::string, std::size_t>> results;
                while (true) {
                    auto step = stmt.step();
                    if (!step)
                        return step.error();
                    if (!step.value())
                        break;

                    std::string typeName = stmt.getString(0);
                    std::size_t count = static_cast<std::size_t>(stmt.getInt64(1));
                    results.emplace_back(std::move(typeName), count);
                }
                return results;
            });
    }

    Result<std::vector<std::pair<std::string, std::size_t>>> getRelationTypeCounts() override {
        return readPool()->withConnection(
            [&](Database& db) -> Result<std::vector<std::pair<std::string, std::size_t>>> {
                auto stmtR = db.prepare(R"(
                SELECT relation, COUNT(*) as cnt
                FROM kg_edges
                WHERE relation IS NOT NULL AND relation != ''
                GROUP BY relation
                ORDER BY cnt DESC
            )");
                if (!stmtR)
                    return stmtR.error();

                auto stmt = std::move(stmtR).value();
                std::vector<std::pair<std::string, std::size_t>> results;
                while (true) {
                    auto step = stmt.step();
                    if (!step)
                        return step.error();
                    if (!step.value())
                        break;

                    std::string relationName = stmt.getString(0);
                    std::size_t count = static_cast<std::size_t>(stmt.getInt64(1));
                    results.emplace_back(std::move(relationName), count);
                }
                return results;
            });
    }

    Result<std::vector<KGNode>> searchNodesByLabel(std::string_view pattern, std::size_t limit,
                                                   std::size_t offset) override {
        return readPool()->withConnection([&](Database& db) -> Result<std::vector<KGNode>> {
            // Convert user pattern to SQL LIKE pattern
            // User can use * for wildcard, we convert to %
            std::string sqlPattern;
            sqlPattern.reserve(pattern.size() + 2);
            sqlPattern = "%";
            for (char c : pattern) {
                if (c == '*') {
                    sqlPattern += '%';
                } else if (c == '?') {
                    sqlPattern += '_';
                } else {
                    sqlPattern += c;
                }
            }
            sqlPattern += "%";

            auto stmtR = db.prepareCached(R"(
                SELECT id, node_key, label, type, created_time, updated_time, properties
                FROM kg_nodes
                WHERE label LIKE ? COLLATE NOCASE
                ORDER BY label ASC
                LIMIT ? OFFSET ?
            )");
            if (!stmtR)
                return stmtR.error();

            auto stmt = std::move(stmtR).value();
            auto bindRes = stmt->bindAll(sqlPattern, static_cast<std::int64_t>(limit),
                                         static_cast<std::int64_t>(offset));
            if (!bindRes)
                return bindRes.error();

            std::vector<KGNode> results;
            while (true) {
                auto step = stmt->step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;

                KGNode node;
                node.id = stmt->getInt64(0);
                node.nodeKey = stmt->getString(1);
                if (!stmt->isNull(2))
                    node.label = stmt->getString(2);
                if (!stmt->isNull(3))
                    node.type = stmt->getString(3);
                if (!stmt->isNull(4))
                    node.createdTime = stmt->getInt64(4);
                if (!stmt->isNull(5))
                    node.updatedTime = stmt->getInt64(5);
                if (!stmt->isNull(6))
                    node.properties = stmt->getString(6);

                results.push_back(std::move(node));
            }
            return results;
        });
    }

    // Statistics (not needed for MVP)
    Result<std::optional<KGNodeStats>> getNodeStats(std::int64_t) override {
        return Error{ErrorCode::NotImplemented, "getNodeStats not implemented"};
    }

    Result<void> setNodeStats(const KGNodeStats&) override {
        return Error{ErrorCode::NotImplemented, "setNodeStats not implemented"};
    }

    Result<KGNodeStats> recomputeNodeStats(std::int64_t) override {
        return Error{ErrorCode::NotImplemented, "recomputeNodeStats not implemented"};
    }

    // Tree diff helpers (KG integration for PBI-043)
    Result<std::int64_t> ensureBlobNode(std::string_view sha256) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            // Check if blob node exists
            auto selectStmt =
                db.prepareCached("SELECT id FROM kg_nodes WHERE node_key = ? AND type = 'blob'");
            if (!selectStmt)
                return selectStmt.error();

            auto& stmt = *selectStmt.value();
            std::string nodeKey = std::string("blob:") + std::string(sha256);
            auto bindRes = stmt.bindAll(nodeKey);
            if (!bindRes)
                return bindRes.error();

            auto stepRes = stmt.step();
            if (!stepRes)
                return stepRes.error();

            if (stepRes.value()) {
                // Node exists, return its ID
                return stmt.getInt64(0);
            }

            // Node doesn't exist, create it
            auto insertStmt =
                db.prepareCached("INSERT INTO kg_nodes (node_key, label, type, created_time) "
                                 "VALUES (?, ?, 'blob', unixepoch())");
            if (!insertStmt)
                return insertStmt.error();

            auto& insert = *insertStmt.value();
            std::string label = std::string(sha256).substr(0, 16) + "..."; // Short label
            auto insertBind = insert.bindAll(nodeKey, label);
            if (!insertBind)
                return insertBind.error();

            auto execRes = insert.execute();
            if (!execRes)
                return execRes.error();

            return db.lastInsertRowId();
        });
    }

    Result<std::int64_t> ensureDocumentNode(std::string_view sha256,
                                            std::string_view label = std::string_view{}) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto selectStmt = db.prepareCached(
                "SELECT id, label FROM kg_nodes WHERE node_key = ? AND type = 'document'");
            if (!selectStmt)
                return selectStmt.error();

            auto& stmt = *selectStmt.value();
            std::string nodeKey = std::string("doc:") + std::string(sha256);
            auto bindRes = stmt.bindAll(nodeKey);
            if (!bindRes)
                return bindRes.error();

            auto stepRes = stmt.step();
            if (!stepRes)
                return stepRes.error();

            if (stepRes.value()) {
                const auto nodeId = stmt.getInt64(0);
                const auto existingLabel = stmt.isNull(1) ? std::string{} : stmt.getString(1);
                if (!label.empty() && existingLabel != label) {
                    auto updateStmt = db.prepareCached(
                        "UPDATE kg_nodes SET label = ?, updated_time = unixepoch() WHERE id = ?");
                    if (!updateStmt)
                        return updateStmt.error();
                    auto& update = *updateStmt.value();
                    auto updateBind = update.bindAll(std::string(label), nodeId);
                    if (!updateBind)
                        return updateBind.error();
                    auto updateExec = update.execute();
                    if (!updateExec)
                        return updateExec.error();
                }
                return nodeId;
            }

            auto insertStmt =
                db.prepareCached("INSERT INTO kg_nodes (node_key, label, type, created_time) "
                                 "VALUES (?, ?, 'document', unixepoch())");
            if (!insertStmt)
                return insertStmt.error();

            auto& insert = *insertStmt.value();
            const std::string resolvedLabel =
                label.empty() ? std::string(sha256).substr(0, 16) + "..." : std::string(label);
            auto insertBind = insert.bindAll(nodeKey, resolvedLabel);
            if (!insertBind)
                return insertBind.error();

            auto execRes = insert.execute();
            if (!execRes)
                return execRes.error();

            return db.lastInsertRowId();
        });
    }

    Result<std::int64_t> ensurePathNode(const PathNodeDescriptor& descriptor) override {
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            std::int64_t snapshotNodeId = 0;
            auto txRes = db.transaction([&]() -> Result<void> {
                // Node key: path:<snapshot_id>:<normalized_path>
                std::string nodeKey = "path:" + descriptor.snapshotId + ":" + descriptor.path;

                {
                    // Scope CachedStatement before acquiring the same SQL for logicalKey below.
                    auto selectStmt = db.prepareCached(
                        "SELECT id FROM kg_nodes WHERE node_key = ? AND type = 'path'");
                    if (!selectStmt)
                        return selectStmt.error();

                    auto& stmt = *selectStmt.value();
                    auto bindRes = stmt.bindAll(nodeKey);
                    if (!bindRes)
                        return bindRes.error();

                    auto stepRes = stmt.step();
                    if (!stepRes)
                        return stepRes.error();

                    if (stepRes.value()) {
                        snapshotNodeId = stmt.getInt64(0);
                    }
                }

                if (snapshotNodeId == 0) {
                    // Node doesn't exist, create it with properties JSON
                    auto insertStmt = db.prepareCached(
                        "INSERT INTO kg_nodes (node_key, label, type, created_time, properties) "
                        "VALUES (?, ?, 'path', unixepoch(), ?)");
                    if (!insertStmt)
                        return insertStmt.error();

                    auto& insert = *insertStmt.value();

                    // Build properties JSON
                    std::string properties = "{";
                    properties += "\"snapshot_id\":\"" + descriptor.snapshotId + "\",";
                    properties += "\"path\":\"" + descriptor.path + "\",";
                    properties += "\"is_directory\":" +
                                  std::string(descriptor.isDirectory ? "true" : "false");
                    if (!descriptor.rootTreeHash.empty()) {
                        properties += ",\"root_tree_hash\":\"" + descriptor.rootTreeHash + "\"";
                    }
                    properties += "}";

                    auto insertBind = insert.bindAll(nodeKey, descriptor.path, properties);
                    if (!insertBind)
                        return insertBind.error();

                    auto execRes = insert.execute();
                    if (!execRes)
                        return execRes.error();

                    snapshotNodeId = db.lastInsertRowId();
                }

                // Logical path node to group snapshot path nodes.
                std::string logicalKey = "path:logical:" + descriptor.path;
                std::int64_t logicalNodeId = 0;
                {
                    auto logicalSelect = db.prepareCached(
                        "SELECT id FROM kg_nodes WHERE node_key = ? AND type = 'path'");
                    if (!logicalSelect)
                        return logicalSelect.error();

                    auto& logicalStmt = *logicalSelect.value();
                    auto logicalBind = logicalStmt.bindAll(logicalKey);
                    if (!logicalBind)
                        return logicalBind.error();

                    auto logicalStep = logicalStmt.step();
                    if (!logicalStep)
                        return logicalStep.error();

                    if (logicalStep.value()) {
                        logicalNodeId = logicalStmt.getInt64(0);
                    }
                }

                if (logicalNodeId == 0) {
                    auto logicalInsert = db.prepareCached(
                        "INSERT INTO kg_nodes (node_key, label, type, created_time, properties) "
                        "VALUES (?, ?, 'path', unixepoch(), ?)");
                    if (!logicalInsert)
                        return logicalInsert.error();

                    auto& insert = *logicalInsert.value();
                    std::string properties = "{";
                    properties += "\"path\":\"" + descriptor.path + "\",";
                    properties += "\"is_directory\":" +
                                  std::string(descriptor.isDirectory ? "true" : "false");
                    properties += ",\"logical\":true";
                    properties += "}";
                    auto logicalInsertBind =
                        insert.bindAll(logicalKey, descriptor.path, properties);
                    if (!logicalInsertBind)
                        return logicalInsertBind.error();
                    auto logicalExec = insert.execute();
                    if (!logicalExec)
                        return logicalExec.error();
                    logicalNodeId = db.lastInsertRowId();
                }

                if (logicalNodeId > 0 && snapshotNodeId > 0) {
                    auto edgeStmt =
                        db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, "
                                         "relation, created_time, properties) "
                                         "SELECT ?, ?, 'path_version', unixepoch(), ? "
                                         "WHERE NOT EXISTS ("
                                         "  SELECT 1 FROM kg_edges WHERE src_node_id = ? AND "
                                         "dst_node_id = ? AND relation = 'path_version'"
                                         ")");
                    if (!edgeStmt)
                        return edgeStmt.error();
                    std::string edgeProps = "{\"snapshot_id\":\"" + descriptor.snapshotId + "\"}";
                    auto& edge = *edgeStmt.value();
                    auto edgeBind = edge.bindAll(logicalNodeId, snapshotNodeId, edgeProps,
                                                 logicalNodeId, snapshotNodeId);
                    if (!edgeBind)
                        return edgeBind.error();
                    auto edgeExec = edge.execute();
                    if (!edgeExec)
                        return edgeExec.error();
                }

                return Result<void>{};
            });
            if (!txRes)
                return txRes.error();
            return snapshotNodeId;
        });
    }

    Result<void> linkPathVersion(std::int64_t pathNodeId, std::int64_t blobNodeId,
                                 std::int64_t diffId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            // Create edge: path --[has_version]--> blob
            auto insertStmt = db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, "
                                               "relation, created_time, properties) "
                                               "VALUES (?, ?, 'has_version', unixepoch(), ?)");
            if (!insertStmt)
                return insertStmt.error();

            auto& stmt = *insertStmt.value();
            std::string properties = "{\"diff_id\":" + std::to_string(diffId) + "}";

            auto bindRes = stmt.bindAll(pathNodeId, blobNodeId, properties);
            if (!bindRes)
                return bindRes.error();

            auto execRes = stmt.execute();
            if (!execRes)
                return execRes.error();

            return Result<void>();
        });
    }

    Result<void> recordRenameEdge(std::int64_t fromPathNodeId, std::int64_t toPathNodeId,
                                  std::int64_t diffId) override {
        return withWriteConnection([&](Database& db) -> Result<void> {
            // Create edge: old_path --[renamed_to]--> new_path
            auto insertStmt = db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, "
                                               "relation, created_time, properties) "
                                               "VALUES (?, ?, 'renamed_to', unixepoch(), ?)");
            if (!insertStmt)
                return insertStmt.error();

            auto& stmt = *insertStmt.value();
            std::string properties = "{\"diff_id\":" + std::to_string(diffId) + "}";

            auto bindRes = stmt.bindAll(fromPathNodeId, toPathNodeId, properties);
            if (!bindRes)
                return bindRes.error();

            auto execRes = stmt.execute();
            if (!execRes)
                return execRes.error();

            return Result<void>();
        });
    }

    Result<std::vector<PathHistoryRecord>> fetchPathHistory(std::string_view logicalPath,
                                                            std::size_t limit) override {
        return readPool()->withConnection(
            [&](Database& db) -> Result<std::vector<PathHistoryRecord>> {
                std::vector<PathHistoryRecord> history;

                // Query path nodes that match the logical path across all snapshots
                // Then follow rename edges to find the complete history
                auto queryStmt = db.prepare(R"(
                WITH RECURSIVE rename_chain AS (
                    -- Base case: find all path nodes matching the logical path
                    SELECT 
                        n.id,
                        n.node_key,
                        json_extract(n.properties, '$.snapshot_id') AS snapshot_id,
                        json_extract(n.properties, '$.path') AS path,
                        0 AS depth
                    FROM kg_nodes n
                    WHERE n.type = 'path'
                      AND json_extract(n.properties, '$.path') = ?
                      AND json_extract(n.properties, '$.snapshot_id') IS NOT NULL
                    
                    UNION ALL
                    
                    -- Recursive case: follow renamed_to edges
                    SELECT 
                        dst_node.id,
                        dst_node.node_key,
                        json_extract(dst_node.properties, '$.snapshot_id') AS snapshot_id,
                        json_extract(dst_node.properties, '$.path') AS path,
                        rc.depth + 1
                    FROM rename_chain rc
                    JOIN kg_edges e ON rc.id = e.src_node_id AND e.relation = 'renamed_to'
                    JOIN kg_nodes dst_node ON e.dst_node_id = dst_node.id
                    WHERE rc.depth < 100  -- Safety limit
                )
                SELECT DISTINCT
                    rc.snapshot_id,
                    rc.path,
                    blob_node.node_key AS blob_hash,
                    CAST(json_extract(ver_edge.properties, '$.diff_id') AS INTEGER) AS diff_id
                FROM rename_chain rc
                LEFT JOIN kg_edges ver_edge ON rc.id = ver_edge.src_node_id 
                    AND ver_edge.relation = 'has_version'
                LEFT JOIN kg_nodes blob_node ON ver_edge.dst_node_id = blob_node.id 
                    AND blob_node.type = 'blob'
                ORDER BY rc.snapshot_id DESC
                LIMIT ?
            )");

                if (!queryStmt)
                    return queryStmt.error();

                auto& stmt = queryStmt.value();
                auto bindRes = stmt.bindAll(logicalPath, static_cast<std::int64_t>(limit));
                if (!bindRes)
                    return bindRes.error();

                while (true) {
                    auto stepRes = stmt.step();
                    if (!stepRes)
                        return stepRes.error();

                    if (!stepRes.value())
                        break;

                    PathHistoryRecord record;
                    record.snapshotId = stmt.getString(0);
                    record.path = stmt.getString(1);

                    // blob_hash column (handle NULL)
                    if (!stmt.isNull(2)) {
                        std::string blobNodeKey = stmt.getString(2);
                        // Extract hash from node_key format "blob:hash"
                        if (blobNodeKey.starts_with("blob:")) {
                            record.blobHash = blobNodeKey.substr(5);
                        }
                    }

                    // diff_id column (handle NULL)
                    if (!stmt.isNull(3)) {
                        record.diffId = stmt.getInt64(3);
                    }

                    record.changeType = std::nullopt; // Could be enhanced later

                    history.push_back(record);
                }

                return history;
            });
    }

    // Maintenance
    Result<std::int64_t> pruneVersionNodes(const GraphVersionPruneConfig& cfg) override {
        if (cfg.keepLatestPerCanonical == 0) {
            return 0;
        }
        return withWriteConnection([&](Database& db) -> Result<std::int64_t> {
            auto stmtR = db.prepare(R"(
                WITH ranked AS (
                    SELECT id,
                           ROW_NUMBER() OVER (
                               PARTITION BY json_extract(properties, '$.canonical_key')
                               ORDER BY COALESCE(updated_time, created_time, 0) DESC, id DESC
                           ) AS rn
                    FROM kg_nodes
                    WHERE json_extract(properties, '$.snapshot_id') IS NOT NULL
                      AND json_extract(properties, '$.canonical_key') IS NOT NULL
                      AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
                )
                DELETE FROM kg_nodes
                WHERE id IN (SELECT id FROM ranked WHERE rn > ?)
            )");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, static_cast<std::int64_t>(cfg.keepLatestPerCanonical));
            if (!br)
                return br.error();
            auto execR = stmt.execute();
            if (!execR)
                return execR.error();
            return db.changes();
        });
    }

    Result<void> optimize() override {
        auto res = withWriteConnection(
            [](Database& db) -> Result<void> { return db.execute("PRAGMA optimize"); });
        if (!res) {
            spdlog::warn("KG store optimize failed: {}", res.error().message);
            return res.error();
        }
        return {};
    }

    void clearCaches() override {
        // no-op for now
    }

    Result<void> healthCheck() override {
        // This store can share a database with metadata FTS tables. A whole-database
        // PRAGMA quick_check makes graph health fail on unrelated, transient FTS maintenance.
        // Probe every KG-owned table instead; malformed graph pages still fail prepare/step.
        static constexpr std::array<std::string_view, 6> kGraphTables{
            "kg_nodes",        "kg_edges",           "kg_aliases",
            "kg_doc_entities", "kg_node_embeddings", "kg_node_stats"};
        auto result = readPool()->withConnection([](Database& db) -> Result<void> {
            auto integrity = db.checkIntegrity();
            if (!integrity && !onlyDocumentsFtsMismatch(integrity.error().message)) {
                return integrity.error();
            }
            for (const auto table : kGraphTables) {
                auto statement = db.prepare(
                    "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(rowid AS TEXT))), 0) FROM " +
                    std::string(table));
                if (!statement) {
                    return statement.error();
                }
                auto row = statement.value().step();
                if (!row) {
                    return row.error();
                }
                if (!row.value()) {
                    return Error{ErrorCode::DatabaseError,
                                 "KG health probe returned no row for " + std::string(table)};
                }
            }
            return {};
        });
        if (!result) {
            spdlog::warn("KG store healthCheck failed: {}", result.error().message);
            return result.error();
        }
        return {};
    }

    void initializeEntityCountSnapshot() override {
        if (!pool_) {
            return;
        }
        auto result =
            readPool()->withConnection([&](Database& db) -> Result<KGEntityCountSnapshot> {
                auto stmtR = db.prepare(R"(
                SELECT COUNT(*),
                       SUM(CASE WHEN extractor = 'symbol_extractor_v1' THEN 1 ELSE 0 END),
                       SUM(CASE WHEN extractor LIKE 'gliner%' THEN 1 ELSE 0 END)
                FROM kg_doc_entities
            )");
                if (!stmtR)
                    return stmtR.error();
                auto stmt = std::move(stmtR).value();
                auto stepResult = stmt.step();
                if (!stepResult)
                    return stepResult.error();
                const bool hasRow = stepResult.value();
                if (!hasRow)
                    return KGEntityCountSnapshot{};

                KGEntityCountSnapshot snap{stmt.getInt64(0), stmt.getInt64(1), stmt.getInt64(2)};

                // Edge count
                if (auto eStmtR = db.prepare("SELECT COUNT(*) FROM kg_edges")) {
                    auto eStmt = std::move(eStmtR).value();
                    if (auto eStep = eStmt.step(); eStep && eStep.value())
                        snap.edgeCount = eStmt.getInt64(0);
                }
                // Alias count
                if (auto aStmtR = db.prepare("SELECT COUNT(*) FROM kg_aliases")) {
                    auto aStmt = std::move(aStmtR).value();
                    if (auto aStep = aStmt.step(); aStep && aStep.value())
                        snap.aliasCount = aStmt.getInt64(0);
                }
                return snap;
            });
        if (result) {
            entityCount_.store(
                static_cast<std::uint64_t>(std::max<std::int64_t>(result.value().totalCount, 0)),
                std::memory_order_release);
            nativeEntityCount_.store(static_cast<std::uint64_t>(std::max<std::int64_t>(
                                         result.value().nativeSymbolCount, 0)),
                                     std::memory_order_release);
            nerEntityCount_.store(static_cast<std::uint64_t>(
                                      std::max<std::int64_t>(result.value().nerEntityCount, 0)),
                                  std::memory_order_release);
            edgeCount_.store(
                static_cast<std::uint64_t>(std::max<std::int64_t>(result.value().edgeCount, 0)),
                std::memory_order_release);
            aliasCount_.store(
                static_cast<std::uint64_t>(std::max<std::int64_t>(result.value().aliasCount, 0)),
                std::memory_order_release);
        }
    }

private:
    struct EntityCountDelta {
        std::int64_t totalCount{0};
        std::int64_t nativeSymbolCount{0};
        std::int64_t nerEntityCount{0};
    };

    Result<KGEntityCountSnapshot> queryDocumentEntityCounts(Database& db,
                                                            std::int64_t documentId) const {
        auto stmtR = db.prepare(R"(
            SELECT COUNT(*),
                   SUM(CASE WHEN extractor = 'symbol_extractor_v1' THEN 1 ELSE 0 END),
                   SUM(CASE WHEN extractor LIKE 'gliner%' THEN 1 ELSE 0 END)
            FROM kg_doc_entities WHERE document_id = ?
        )");
        if (!stmtR)
            return stmtR.error();
        auto stmt = std::move(stmtR).value();
        auto bindResult = stmt.bind(1, documentId);
        if (!bindResult) {
            return bindResult.error();
        }
        auto stepResult = stmt.step();
        if (!stepResult) {
            return stepResult.error();
        }
        const bool hasRow = stepResult.value();
        if (!hasRow) {
            return KGEntityCountSnapshot{};
        }
        return KGEntityCountSnapshot{stmt.getInt64(0), stmt.getInt64(1), stmt.getInt64(2)};
    }

    void applyEntityCountDelta(std::int64_t totalDelta, std::int64_t nativeDelta,
                               std::int64_t nerDelta, std::int64_t edgeDelta = 0,
                               std::int64_t aliasDelta = 0) {
        auto apply = [](std::atomic<std::uint64_t>& counter, std::int64_t delta) {
            if (delta >= 0) {
                counter.fetch_add(static_cast<std::uint64_t>(delta), std::memory_order_relaxed);
                return;
            }
            auto current = counter.load(std::memory_order_relaxed);
            const auto subtract = static_cast<std::uint64_t>(-delta);
            while (true) {
                const auto next = current > subtract ? current - subtract : 0;
                if (counter.compare_exchange_weak(current, next, std::memory_order_acq_rel,
                                                  std::memory_order_relaxed)) {
                    return;
                }
            }
        };
        apply(entityCount_, totalDelta);
        apply(nativeEntityCount_, nativeDelta);
        apply(nerEntityCount_, nerDelta);
        apply(edgeCount_, edgeDelta);
        apply(aliasCount_, aliasDelta);
    }

    ConnectionPool* readPool() const noexcept { return readPool_ ? readPool_ : pool_; }

    // Every write goes to the write pool through here, so one successful call is one step of
    // the change generation; write batches step it on commit (see SqliteWriteBatch).
    template <typename Func>
    auto withWriteConnection(Func&& func,
                             std::source_location callerLocation = std::source_location::current())
        -> std::invoke_result_t<Func, Database&> {
        auto result = pool_->withConnection(std::forward<Func>(func), ConnectionPriority::Normal,
                                            {}, callerLocation);
        if (result) {
            noteWrite();
        }
        return result;
    }

    void noteWrite() noexcept { changeGeneration_.fetch_add(1, std::memory_order_acq_rel); }

    KnowledgeGraphStoreConfig cfg_{};
    ConnectionPool* pool_{nullptr};                       // Non-owning
    ConnectionPool* readPool_{nullptr};                   // Non-owning; falls back to pool_
    std::unique_ptr<ConnectionPool> owned_pool_{nullptr}; // Owns pool when created from path
    std::atomic<std::uint64_t> entityCount_{0};
    std::atomic<std::uint64_t> nativeEntityCount_{0};
    std::atomic<std::uint64_t> nerEntityCount_{0};
    std::atomic<std::uint64_t> edgeCount_{0};
    std::atomic<std::uint64_t> aliasCount_{0};
    std::atomic<std::uint64_t> changeGeneration_{0};
};

// -----------------------------------------------------------------------------
// SqliteWriteBatch implementation
// -----------------------------------------------------------------------------

class SqliteWriteBatch final : public KnowledgeGraphStore::WriteBatch {
public:
    SqliteWriteBatch(SqliteKnowledgeGraphStore* owner, std::unique_ptr<PooledConnection> conn,
                     bool transactionAlreadyStarted = false)
        : owner_(owner), conn_(std::move(conn)), transactionStarted_(transactionAlreadyStarted),
          committed_(false) {
        if (!transactionStarted_) {
            // Begin transaction immediately
            auto result = (*conn_)->beginTransaction();
            if (!result) {
                spdlog::error("SqliteWriteBatch: failed to begin transaction: {}",
                              result.error().message);
                transactionStarted_ = false;
            } else {
                transactionStarted_ = true;
            }
        }
    }

    ~SqliteWriteBatch() override {
        if (transactionStarted_ && !committed_) {
            // Rollback uncommitted transaction
            auto result = (*conn_)->rollback();
            if (!result) {
                spdlog::warn("SqliteWriteBatch: rollback failed: {}", result.error().message);
            }
        }
    }

    // Non-copyable, non-movable
    SqliteWriteBatch(const SqliteWriteBatch&) = delete;
    SqliteWriteBatch& operator=(const SqliteWriteBatch&) = delete;
    SqliteWriteBatch(SqliteWriteBatch&&) = delete;
    SqliteWriteBatch& operator=(SqliteWriteBatch&&) = delete;

    Result<std::optional<KGNode>> getNodeByKey(std::string_view nodeKey) override {
        if (!transactionStarted_ || committed_) {
            return Error{ErrorCode::InvalidState, "Transaction is not active"};
        }
        Database& db = **conn_;
        auto stmtResult = db.prepareCached(std::string("SELECT ") + kKgNodeSelectProjection +
                                           " FROM kg_nodes WHERE node_key = ? LIMIT 1");
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto& stmt = *stmtResult.value();
        if (auto bound = stmt.bind(1, nodeKey); !bound) {
            return bound.error();
        }
        auto stepped = stmt.step();
        if (!stepped) {
            return stepped.error();
        }
        std::optional<KGNode> found;
        if (stepped.value()) {
            found = hydrateKgNodeRow(stmt);
        }
        if (auto reset = stmt.reset(); !reset) {
            return reset.error();
        }
        return found;
    }

    Result<std::vector<KGEdge>> getEdgesBetweenPage(std::int64_t srcNodeId, std::int64_t dstNodeId,
                                                    std::optional<std::string_view> relation,
                                                    std::optional<std::int64_t> afterId) override {
        if (!transactionStarted_ || committed_) {
            return Error{ErrorCode::InvalidState, "Transaction is not active"};
        }
        Database& db = **conn_;
        std::string sql = "SELECT " + std::string(kKgEdgeColumns) +
                          " FROM kg_edges WHERE src_node_id = ? AND dst_node_id = ?";
        if (relation) {
            sql += " AND relation = ?";
        }
        if (afterId) {
            sql += " AND id > ?";
        }
        sql += " ORDER BY id LIMIT " + std::to_string(kEdgePageSize);
        auto stmtResult = db.prepare(sql);
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto stmt = std::move(stmtResult).value();
        if (auto bound = stmt.bind(1, srcNodeId); !bound) {
            return bound.error();
        }
        if (auto bound = stmt.bind(2, dstNodeId); !bound) {
            return bound.error();
        }
        int parameter = 3;
        if (relation) {
            if (auto bound = stmt.bind(parameter++, *relation); !bound) {
                return bound.error();
            }
        }
        if (afterId) {
            if (auto bound = stmt.bind(parameter, *afterId); !bound) {
                return bound.error();
            }
        }
        std::vector<KGEdge> page;
        page.reserve(kEdgePageSize);
        while (page.size() < kEdgePageSize) {
            auto stepped = stmt.step();
            if (!stepped) {
                return stepped.error();
            }
            if (!stepped.value()) {
                break;
            }
            page.push_back(hydrateKgEdgeRow(stmt));
        }
        return page;
    }

    Result<std::int64_t> upsertNode(const KGNode& node) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached(kKgNodeUpsertSql);
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();

        auto bindResult = bindKgNodeUpsertParameters(stmt, node);
        if (!bindResult)
            return bindResult.error();

        auto execResult = stmt.execute();
        if (!execResult)
            return execResult.error();

        return selectKgNodeIdByKey(db, node.nodeKey);
    }

    Result<std::int64_t> replaceNodeExact(const KGNode& node) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto stmtResult = db.prepareCached(kKgNodeReplaceExactSql);
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto& stmt = *stmtResult.value();
        if (auto bound = bindKgNodeUpsertParameters(stmt, node); !bound) {
            return bound.error();
        }
        if (auto executed = stmt.execute(); !executed) {
            return executed.error();
        }
        return selectKgNodeIdByKey(db, node.nodeKey);
    }

    Result<std::vector<std::int64_t>> upsertNodes(const std::vector<KGNode>& nodes) override {
        std::vector<std::int64_t> ids;
        ids.reserve(nodes.size());
        for (const auto& n : nodes) {
            auto r = upsertNode(n);
            if (!r)
                return r.error();
            ids.push_back(r.value());
        }
        return ids;
    }

    Result<std::int64_t> addEdge(const KGEdge& edge) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached("INSERT INTO kg_edges (src_node_id, dst_node_id, relation, "
                                      "weight, created_time, properties) "
                                      "VALUES (?, ?, ?, ?, ?, ?)");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();

        auto br = stmt.bind(1, edge.srcNodeId);
        if (!br)
            return br.error();
        br = stmt.bind(2, edge.dstNodeId);
        if (!br)
            return br.error();
        br = stmt.bind(3, edge.relation);
        if (!br)
            return br.error();
        br = stmt.bind(4, static_cast<double>(edge.weight));
        if (!br)
            return br.error();
        br = edge.createdTime.has_value() ? stmt.bind(5, edge.createdTime.value())
                                          : stmt.bind(5, nullptr);
        if (!br)
            return br.error();
        br = edge.properties.has_value() ? stmt.bind(6, edge.properties.value())
                                         : stmt.bind(6, nullptr);
        if (!br)
            return br.error();

        auto ex = stmt.execute();
        if (!ex)
            return ex.error();
        return db.lastInsertRowId();
    }

    Result<void> removeEdgeById(std::int64_t edgeId) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto stmtResult = db.prepare("DELETE FROM kg_edges WHERE id = ?");
        if (!stmtResult) {
            return stmtResult.error();
        }
        auto stmt = std::move(stmtResult).value();
        if (auto bound = stmt.bind(1, edgeId); !bound) {
            return bound.error();
        }
        if (auto executed = stmt.execute(); !executed) {
            return executed.error();
        }
        edgeCountDelta_ -= std::max<std::int64_t>(0, db.changes());
        return {};
    }

    Result<void> addEdgesUnique(const std::vector<KGEdge>& edges) override {
        if (edges.empty())
            return Result<void>();
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached(
            "INSERT INTO kg_edges "
            "(src_node_id, dst_node_id, relation, weight, created_time, properties) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(src_node_id, dst_node_id, relation) DO UPDATE SET "
            "weight = MAX(kg_edges.weight, excluded.weight), "
            "created_time = COALESCE(excluded.created_time, kg_edges.created_time), "
            "properties = CASE "
            "  WHEN excluded.weight >= kg_edges.weight "
            "  THEN COALESCE(excluded.properties, kg_edges.properties) "
            "  ELSE kg_edges.properties "
            "END");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();

        for (const auto& e : edges) {
            auto br = stmt.clearBindings();
            if (!br)
                return br.error();
            br = stmt.bind(1, e.srcNodeId);
            if (!br)
                return br.error();
            br = stmt.bind(2, e.dstNodeId);
            if (!br)
                return br.error();
            br = stmt.bind(3, e.relation);
            if (!br)
                return br.error();
            br = stmt.bind(4, static_cast<double>(e.weight));
            if (!br)
                return br.error();
            br = e.createdTime.has_value() ? stmt.bind(5, e.createdTime.value())
                                           : stmt.bind(5, nullptr);
            if (!br)
                return br.error();
            br = e.properties.has_value() ? stmt.bind(6, e.properties.value())
                                          : stmt.bind(6, nullptr);
            if (!br)
                return br.error();
            auto ex = stmt.execute();
            if (!ex)
                return ex.error();
            edgeCountDelta_ += std::max<std::int64_t>(0, db.changes());
            auto rr = stmt.reset();
            if (!rr)
                return rr;
        }
        return Result<void>();
    }

    Result<void> addAliases(const std::vector<KGAlias>& aliases) override {
        if (aliases.empty())
            return Result<void>();
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached(kKgAliasUpsertSql);
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();

        for (const auto& alias : aliases) {
            auto clearResult = stmt.clearBindings();
            if (!clearResult)
                return clearResult.error();
            auto bindResult = bindKGAliasUpsertParameters(stmt, alias);
            if (!bindResult)
                return bindResult.error();
            auto execResult = stmt.execute();
            if (!execResult)
                return execResult.error();
            aliasCountDelta_ += std::max<std::int64_t>(0, db.changes());
            auto resetResult = stmt.reset();
            if (!resetResult)
                return resetResult;
        }
        return Result<void>();
    }

    Result<void> addDocEntities(const std::vector<DocEntity>& entities) override {
        if (entities.empty())
            return Result<void>();
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached("INSERT INTO kg_doc_entities (document_id, entity_text, "
                                      "node_id, start_offset, end_offset, confidence, extractor) "
                                      "VALUES (?, ?, ?, ?, ?, ?, ?)");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();

        for (const auto& de : entities) {
            auto br = stmt.clearBindings();
            if (!br)
                return br;
            br = stmt.bind(1, de.documentId);
            if (!br)
                return br;
            br = stmt.bind(2, de.entityText);
            if (!br)
                return br;
            br = de.nodeId.has_value() ? stmt.bind(3, de.nodeId.value()) : stmt.bind(3, nullptr);
            if (!br)
                return br;
            br = de.startOffset.has_value() ? stmt.bind(4, de.startOffset.value())
                                            : stmt.bind(4, nullptr);
            if (!br)
                return br;
            br = de.endOffset.has_value() ? stmt.bind(5, de.endOffset.value())
                                          : stmt.bind(5, nullptr);
            if (!br)
                return br;
            br = de.confidence.has_value()
                     ? stmt.bind(6, static_cast<double>(de.confidence.value()))
                     : stmt.bind(6, nullptr);
            if (!br)
                return br;
            br = de.extractor.has_value() ? stmt.bind(7, de.extractor.value())
                                          : stmt.bind(7, nullptr);
            if (!br)
                return br;

            auto ex = stmt.execute();
            if (!ex)
                return ex;
            auto rr = stmt.reset();
            if (!rr)
                return rr;
        }
        entityCountDelta_ += static_cast<std::int64_t>(entities.size());
        nativeEntityCountDelta_ += countNativeEntitiesFromDocEntities(entities);
        nerEntityCountDelta_ += countNerEntitiesFromDocEntities(entities);
        return Result<void>();
    }

    Result<void> deleteNodeById(std::int64_t nodeId) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto stmtR = db.prepareCached("DELETE FROM kg_nodes WHERE id = ?");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        auto br = stmt.bind(1, nodeId);
        if (!br)
            return br.error();
        return stmt.execute();
    }

    Result<bool> deleteNodeByKey(std::string_view nodeKey) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto stmtR = db.prepareCached("DELETE FROM kg_nodes WHERE node_key = ?");
        if (!stmtR) {
            return stmtR.error();
        }
        auto& stmt = *stmtR.value();
        if (auto bound = stmt.bind(1, nodeKey); !bound) {
            return bound.error();
        }
        if (auto executed = stmt.execute(); !executed) {
            return executed.error();
        }
        return db.changes() > 0;
    }

    Result<std::int64_t> deleteNodesByKeyPrefix(std::string_view keyPrefix,
                                                std::string_view label) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        if (keyPrefix.empty()) {
            return Error{ErrorCode::InvalidArgument, "Key prefix must not be empty"};
        }
        // A half-open key range keeps this on the node_key unique index. The upper bound is the
        // prefix with its last byte below 0xFF incremented; a prefix of only 0xFF bytes has no
        // finite bound and scans to the end of the index.
        std::string upper(keyPrefix);
        while (!upper.empty() && static_cast<unsigned char>(upper.back()) == 0xFFU) {
            upper.pop_back();
        }
        if (!upper.empty()) {
            upper.back() = static_cast<char>(static_cast<unsigned char>(upper.back()) + 1U);
        }
        Database& db = **conn_;
        auto stmtR = db.prepareCached(
            upper.empty() ? "DELETE FROM kg_nodes WHERE node_key >= ?1 AND label = ?2"
                          : "DELETE FROM kg_nodes WHERE node_key >= ?1 AND node_key < ?3 "
                            "AND label = ?2");
        if (!stmtR) {
            return stmtR.error();
        }
        auto& stmt = *stmtR.value();
        if (auto bound = stmt.bind(1, keyPrefix); !bound) {
            return bound.error();
        }
        if (auto bound = stmt.bind(2, label); !bound) {
            return bound.error();
        }
        if (!upper.empty()) {
            if (auto bound = stmt.bind(3, std::string_view{upper}); !bound) {
                return bound.error();
            }
        }
        if (auto executed = stmt.execute(); !executed) {
            return executed.error();
        }
        return static_cast<std::int64_t>(db.changes());
    }

    Result<std::int64_t> deleteNodesForDocumentHash(std::string_view documentHash) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        std::int64_t totalDeleted = 0;

        std::string docNodeKey = "doc:" + std::string(documentHash);
        auto docStmtR = db.prepare("DELETE FROM kg_nodes WHERE node_key = ?");
        if (!docStmtR)
            return docStmtR.error();
        auto docStmt = std::move(docStmtR).value();
        auto br = docStmt.bind(1, docNodeKey);
        if (!br)
            return br.error();
        auto execR = docStmt.execute();
        if (!execR)
            return execR.error();
        if (auto added = accumulateDeletedRows(totalDeleted, db.changes()); !added)
            return added.error();

        auto symStmtR = db.prepare(R"(
            DELETE FROM kg_nodes
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.document_hash') END = ?
              AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
        )");
        if (!symStmtR)
            return symStmtR.error();
        auto symStmt = std::move(symStmtR).value();
        br = symStmt.bind(1, documentHash);
        if (!br)
            return br.error();
        execR = symStmt.execute();
        if (!execR)
            return execR.error();
        if (auto added = accumulateDeletedRows(totalDeleted, db.changes()); !added)
            return added.error();

        spdlog::debug("WriteBatch::deleteNodesForDocumentHash: deleted {} nodes for hash {}",
                      totalDeleted, documentHash);
        return totalDeleted;
    }

    Result<DocumentGraphCleanupResult>
    deleteDocumentGraphData(const std::vector<DocumentGraphCleanupTarget>& targets) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        if (targets.empty()) {
            return DocumentGraphCleanupResult{};
        }

        Database& db = **conn_;
        auto edgeStmtResult = db.prepareCached(R"(
            DELETE FROM kg_edges
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.source_file') END = ?
              AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
        )");
        if (!edgeStmtResult) {
            return edgeStmtResult.error();
        }
        auto edgeStmt = std::move(edgeStmtResult).value();

        auto docNodeStmtResult = db.prepareCached("DELETE FROM kg_nodes WHERE node_key = ?");
        if (!docNodeStmtResult) {
            return docNodeStmtResult.error();
        }
        auto docNodeStmt = std::move(docNodeStmtResult).value();

        auto hashNodeStmtResult = db.prepareCached(R"(
            DELETE FROM kg_nodes
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.document_hash') END = ?
              AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
        )");
        if (!hashNodeStmtResult) {
            return hashNodeStmtResult.error();
        }
        auto hashNodeStmt = std::move(hashNodeStmtResult).value();

        auto pathNodeStmtResult = db.prepareCached(R"(
            DELETE FROM kg_nodes
            WHERE (CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.file_path') END = ?
               OR CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.source_file') END = ?)
              AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
        )");
        if (!pathNodeStmtResult) {
            return pathNodeStmtResult.error();
        }
        auto pathNodeStmt = std::move(pathNodeStmtResult).value();

        auto documentStmtResult = db.prepareCached("DELETE FROM documents WHERE id = ?");
        if (!documentStmtResult) {
            return documentStmtResult.error();
        }
        auto documentStmt = std::move(documentStmtResult).value();

        const auto executeDelete = [&](Statement& stmt,
                                       const auto& bindValues) -> Result<std::int64_t> {
            if (auto bindResult = bindValues(stmt); !bindResult) {
                return bindResult.error();
            }
            if (auto executeResult = stmt.execute(); !executeResult) {
                return executeResult.error();
            }
            const auto deleted = static_cast<std::int64_t>(db.changes());
            if (auto resetResult = stmt.reset(); !resetResult) {
                return resetResult.error();
            }
            if (auto clearResult = stmt.clearBindings(); !clearResult) {
                return clearResult.error();
            }
            return deleted;
        };
        const auto accumulate = [](std::int64_t& total, std::int64_t count) -> Result<void> {
            if (count < 0 || total > std::numeric_limits<std::int64_t>::max() - count) {
                return Error{ErrorCode::DatabaseError, "Invalid document graph cleanup count"};
            }
            total += count;
            return Result<void>();
        };

        DocumentGraphCleanupResult result;
        for (const auto& target : targets) {
            if (!target.sourceFile.empty()) {
                auto deletedEdges = executeDelete(
                    *edgeStmt, [&](Statement& stmt) { return stmt.bind(1, target.sourceFile); });
                if (!deletedEdges) {
                    return deletedEdges.error();
                }
                if (auto added = accumulate(result.edgesDeleted, deletedEdges.value()); !added) {
                    return added.error();
                }
            }

            if (!target.documentHash.empty()) {
                const std::string docNodeKey = "doc:" + target.documentHash;
                auto deletedDocNode = executeDelete(
                    *docNodeStmt, [&](Statement& stmt) { return stmt.bind(1, docNodeKey); });
                if (!deletedDocNode) {
                    return deletedDocNode.error();
                }
                if (auto added = accumulate(result.nodesDeleted, deletedDocNode.value()); !added) {
                    return added.error();
                }

                auto deletedHashNodes = executeDelete(*hashNodeStmt, [&](Statement& stmt) {
                    return stmt.bind(1, target.documentHash);
                });
                if (!deletedHashNodes) {
                    return deletedHashNodes.error();
                }
                if (auto added = accumulate(result.nodesDeleted, deletedHashNodes.value());
                    !added) {
                    return added.error();
                }
            }

            if (!target.sourceFile.empty()) {
                auto deletedPathNodes = executeDelete(*pathNodeStmt, [&](Statement& stmt) {
                    auto firstBind = stmt.bind(1, target.sourceFile);
                    if (!firstBind) {
                        return firstBind;
                    }
                    return stmt.bind(2, target.sourceFile);
                });
                if (!deletedPathNodes) {
                    return deletedPathNodes.error();
                }
                if (auto added = accumulate(result.nodesDeleted, deletedPathNodes.value());
                    !added) {
                    return added.error();
                }
            }

            if (target.documentId != 0) {
                auto deletedDocument = executeDelete(*documentStmt, [&](Statement& stmt) {
                    return stmt.bind(1, target.documentId);
                });
                if (!deletedDocument) {
                    return deletedDocument.error();
                }
                if (auto added = accumulate(result.documentsDeleted, deletedDocument.value());
                    !added) {
                    return added.error();
                }
            }
        }
        return result;
    }

    Result<void> deleteDocEntitiesForDocument(std::int64_t documentId) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto priorCounts = owner_->queryDocumentEntityCounts(db, documentId);
        if (!priorCounts) {
            return priorCounts.error();
        }

        auto stmtR = db.prepareCached("DELETE FROM kg_doc_entities WHERE document_id = ?");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        auto br = stmt.bind(1, documentId);
        if (!br)
            return br.error();
        auto execResult = stmt.execute();
        if (!execResult) {
            return execResult.error();
        }
        entityCountDelta_ -= priorCounts.value().totalCount;
        nativeEntityCountDelta_ -= priorCounts.value().nativeSymbolCount;
        nerEntityCountDelta_ -= priorCounts.value().nerEntityCount;
        return Result<void>();
    }

    Result<std::int64_t> deleteEdgesForSourceFile(std::string_view filePath) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached(R"(
            DELETE FROM kg_edges
            WHERE CASE WHEN json_valid(properties)
                       THEN json_extract(properties, '$.source_file') END = ?
              AND NOT COALESCE(CASE WHEN json_valid(properties) THEN json_type(properties, '$.ns') = 'text' AND json_extract(properties, '$.ns') <> '' END, 0)
        )");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        auto br = stmt.bind(1, filePath);
        if (!br)
            return br.error();
        auto execR = stmt.execute();
        if (!execR)
            return execR.error();
        auto deleted = db.changes();
        spdlog::debug("WriteBatch::deleteEdgesForSourceFile: deleted {} edges for path {}", deleted,
                      filePath);
        return deleted;
    }

    Result<std::int64_t> deleteEdgesByRelation(std::string_view relation) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        auto stmtR = db.prepareCached(std::string("DELETE FROM kg_edges WHERE relation = ? AND ") +
                                      kNotNamespacedSql);
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        auto br = stmt.bind(1, relation);
        if (!br)
            return br.error();
        auto execR = stmt.execute();
        if (!execR)
            return execR.error();
        auto deleted = db.changes();
        spdlog::debug("WriteBatch::deleteEdgesByRelation: deleted {} edges for relation {}",
                      deleted, relation);
        return deleted;
    }

    Result<NamespaceRemovalResult> deleteByNamespace(std::string_view ns,
                                                     std::optional<std::string_view> relation,
                                                     bool dryRun,
                                                     bool includeForeignEdges) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        if (ns.empty()) {
            return Error{ErrorCode::InvalidArgument, "Namespace removal requires a namespace"};
        }
        if (relation && relation->empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "Namespace removal relation must not be empty"};
        }
        Database& db = **conn_;

        // Same guarded expression as idx_kg_{nodes,edges}_ns (migration v48), so the
        // namespace lookups use the index instead of scanning.
        static constexpr const char* kOwned =
            "CASE WHEN json_valid(properties) THEN json_extract(properties, '$.ns') END = ?1";
        const std::string nodeIds = std::string("SELECT id FROM kg_nodes WHERE ") + kOwned;
        const std::string incident =
            "(src_node_id IN (" + nodeIds + ") OR dst_node_id IN (" + nodeIds + "))";

        std::string edgeWhere;
        std::string foreignWhere;
        if (relation) {
            edgeWhere = std::string(kOwned) + " AND relation = ?2";
        } else {
            edgeWhere = std::string("(") + kOwned + ") OR " + incident;
            foreignWhere = incident + " AND NOT COALESCE(" + kOwned + ", 0)";
        }
        const std::string nodeWhere = std::string("id IN (") + nodeIds + ")";

        const auto run = [&](const std::string& sql, bool counting) -> Result<std::int64_t> {
            auto stmtR = db.prepare(sql);
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            if (auto bound = stmt.bind(1, ns); !bound)
                return bound.error();
            if (relation && sql.find("?2") != std::string::npos) {
                if (auto bound = stmt.bind(2, *relation); !bound)
                    return bound.error();
            }
            if (!counting) {
                if (auto executed = stmt.execute(); !executed)
                    return executed.error();
                return static_cast<std::int64_t>(db.changes());
            }
            auto stepped = stmt.step();
            if (!stepped)
                return stepped.error();
            return stepped.value() ? stmt.getInt64(0) : std::int64_t{0};
        };

        NamespaceRemovalResult result;
        auto edgeCount = run("SELECT COUNT(*) FROM kg_edges WHERE " + edgeWhere, true);
        if (!edgeCount)
            return edgeCount.error();
        result.edgesDeleted = edgeCount.value();
        if (!relation) {
            auto nodes = run("SELECT COUNT(*) FROM kg_nodes WHERE " + nodeWhere, true);
            if (!nodes)
                return nodes.error();
            result.nodesDeleted = nodes.value();
            auto foreign = run("SELECT COUNT(*) FROM kg_edges WHERE " + foreignWhere, true);
            if (!foreign)
                return foreign.error();
            result.foreignEdges = foreign.value();
        }
        if (dryRun) {
            return result;
        }
        if (result.foreignEdges > 0 && !includeForeignEdges) {
            result.refused = true;
            return result;
        }

        // Delete incident edges explicitly rather than relying on the FK cascade so the edge
        // count is exact and the cached edge total stays consistent.
        auto edges = run("DELETE FROM kg_edges WHERE " + edgeWhere, false);
        if (!edges)
            return edges.error();
        result.edgesDeleted = edges.value();
        edgeCountDelta_ -= std::max<std::int64_t>(0, result.edgesDeleted);
        if (!relation) {
            auto nodes = run("DELETE FROM kg_nodes WHERE " + nodeWhere, false);
            if (!nodes)
                return nodes.error();
            result.nodesDeleted = nodes.value();
        }
        spdlog::debug(
            "WriteBatch::deleteByNamespace: ns={} relation={} nodes={} edges={} foreign={}", ns,
            relation ? *relation : std::string_view{"*"}, result.nodesDeleted, result.edgesDeleted,
            result.foreignEdges);
        return result;
    }

    Result<std::optional<KGEdge>> getEdgeByEndpoints(std::int64_t srcNodeId, std::int64_t dstNodeId,
                                                     std::string_view relation) override {
        if (!transactionStarted_ || committed_) {
            return Error{ErrorCode::InvalidState, "Transaction is not active"};
        }
        Database& db = **conn_;
        auto stmtR = db.prepareCached("SELECT " + std::string(kKgEdgeColumns) +
                                      " FROM kg_edges WHERE src_node_id = ? AND dst_node_id = ? "
                                      "AND relation = ? LIMIT 1");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        if (auto bound = stmt.bind(1, srcNodeId); !bound)
            return bound.error();
        if (auto bound = stmt.bind(2, dstNodeId); !bound)
            return bound.error();
        if (auto bound = stmt.bind(3, relation); !bound)
            return bound.error();
        auto stepped = stmt.step();
        if (!stepped)
            return stepped.error();
        std::optional<KGEdge> found;
        if (stepped.value())
            found = hydrateKgEdgeRow(stmt);
        // Leave no read pending: a savepoint rollback must not race an open cursor.
        if (auto r = stmt.reset(); !r)
            return r.error();
        return found;
    }

    Result<void> upsertEdgeExact(const KGEdge& edge, bool existed) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        auto stmtR = db.prepareCached(
            "INSERT INTO kg_edges (src_node_id, dst_node_id, relation, weight, created_time, "
            "properties) VALUES (?, ?, ?, ?, COALESCE(?, unixepoch()), ?) "
            "ON CONFLICT(src_node_id, dst_node_id, relation) DO UPDATE SET "
            "weight = excluded.weight, properties = excluded.properties");
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        if (auto r = stmt.bind(1, edge.srcNodeId); !r)
            return r.error();
        if (auto r = stmt.bind(2, edge.dstNodeId); !r)
            return r.error();
        if (auto r = stmt.bind(3, edge.relation); !r)
            return r.error();
        if (auto r = stmt.bind(4, static_cast<double>(edge.weight)); !r)
            return r.error();
        if (auto r = edge.createdTime ? stmt.bind(5, *edge.createdTime) : stmt.bind(5, nullptr); !r)
            return r.error();
        if (auto r = edge.properties ? stmt.bind(6, *edge.properties) : stmt.bind(6, nullptr); !r)
            return r.error();
        if (auto r = stmt.execute(); !r)
            return r.error();
        if (!existed) {
            ++edgeCountDelta_;
        }
        return {};
    }

    Result<bool> upsertAliasCounted(const KGAlias& alias) override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;
        bool existed = false;
        {
            auto probeR = db.prepareCached(
                "SELECT 1 FROM kg_aliases WHERE node_id = ? AND alias = ? LIMIT 1");
            if (!probeR)
                return probeR.error();
            auto& probe = *probeR.value();
            if (auto r = probe.bind(1, alias.nodeId); !r)
                return r.error();
            if (auto r = probe.bind(2, alias.alias); !r)
                return r.error();
            auto stepped = probe.step();
            if (!stepped)
                return stepped.error();
            existed = stepped.value();
            if (auto r = probe.reset(); !r)
                return r.error();
        }
        auto stmtR = db.prepareCached(kKgAliasUpsertSql);
        if (!stmtR)
            return stmtR.error();
        auto& stmt = *stmtR.value();
        if (auto r = bindKGAliasUpsertParameters(stmt, alias); !r)
            return r.error();
        if (auto r = stmt.execute(); !r)
            return r.error();
        if (!existed) {
            ++aliasCountDelta_;
        }
        return !existed;
    }

    Result<void> beginSavepoint() override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        if (auto r = (*conn_)->execute("SAVEPOINT yams_kg_op"); !r)
            return r.error();
        savepoints_.push_back(DeltaSnapshot{entityCountDelta_, nativeEntityCountDelta_,
                                            nerEntityCountDelta_, edgeCountDelta_,
                                            aliasCountDelta_});
        return {};
    }

    Result<void> releaseSavepoint() override {
        if (savepoints_.empty()) {
            return Error{ErrorCode::InvalidState, "No savepoint to release"};
        }
        if (auto r = (*conn_)->execute("RELEASE SAVEPOINT yams_kg_op"); !r)
            return r.error();
        savepoints_.pop_back();
        return {};
    }

    Result<void> rollbackToSavepoint() override {
        if (savepoints_.empty()) {
            return Error{ErrorCode::InvalidState, "No savepoint to roll back"};
        }
        // ROLLBACK TO keeps the savepoint open; RELEASE closes it with nothing left in it.
        if (auto r = (*conn_)->execute("ROLLBACK TO SAVEPOINT yams_kg_op; "
                                       "RELEASE SAVEPOINT yams_kg_op");
            !r)
            return r.error();
        const auto snapshot = savepoints_.back();
        savepoints_.pop_back();
        entityCountDelta_ = snapshot.entity;
        nativeEntityCountDelta_ = snapshot.nativeEntity;
        nerEntityCountDelta_ = snapshot.nerEntity;
        edgeCountDelta_ = snapshot.edge;
        aliasCountDelta_ = snapshot.alias;
        return {};
    }

    Result<std::int64_t> deleteOrphanedEdges() override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        constexpr std::int64_t kBatchSize = 1000;
        std::int64_t totalDeleted = 0;
        while (true) {
            auto stmtR = db.prepare(R"(
                DELETE FROM kg_edges WHERE rowid IN (
                    SELECT rowid FROM kg_edges
                    WHERE NOT EXISTS (
                        SELECT 1 FROM kg_nodes n WHERE n.id = kg_edges.src_node_id
                    ) OR NOT EXISTS (
                        SELECT 1 FROM kg_nodes n WHERE n.id = kg_edges.dst_node_id
                    )
                    LIMIT ?
                )
            )");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, kBatchSize);
            if (!br)
                return br.error();
            auto execR = stmt.execute();
            if (!execR)
                return execR.error();
            const auto deleted = static_cast<std::int64_t>(db.changes());
            if (auto added = accumulateDeletedRows(totalDeleted, deleted); !added)
                return added.error();
            if (deleted < kBatchSize)
                break;
        }
        spdlog::debug("WriteBatch::deleteOrphanedEdges: deleted {} edges", totalDeleted);
        return totalDeleted;
    }

    Result<std::int64_t> deleteOrphanedDocEntities() override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        Database& db = **conn_;

        constexpr std::int64_t kBatchSize = 1000;
        std::int64_t totalDeleted = 0;
        while (true) {
            auto stmtR = db.prepare(R"(
                DELETE FROM kg_doc_entities WHERE rowid IN (
                    SELECT rowid FROM kg_doc_entities
                    WHERE NOT EXISTS (
                        SELECT 1 FROM documents d WHERE d.id = kg_doc_entities.document_id
                    )
                    LIMIT ?
                )
            )");
            if (!stmtR)
                return stmtR.error();
            auto stmt = std::move(stmtR).value();
            auto br = stmt.bind(1, kBatchSize);
            if (!br)
                return br.error();
            auto execR = stmt.execute();
            if (!execR)
                return execR.error();
            const auto deleted = static_cast<std::int64_t>(db.changes());
            if (auto added = accumulateDeletedRows(totalDeleted, deleted); !added)
                return added.error();
            if (deleted < kBatchSize)
                break;
        }
        spdlog::debug("WriteBatch::deleteOrphanedDocEntities: deleted {} rows", totalDeleted);
        return totalDeleted;
    }

    Result<void> commit() override {
        if (!transactionStarted_) {
            return Error{ErrorCode::InvalidState, "Transaction not started"};
        }
        if (committed_) {
            return Error{ErrorCode::InvalidState, "Already committed"};
        }

        // Retry logic for write contention (database is locked)
        // Use exponential backoff with jitter to prevent thundering herd
        constexpr int kMaxRetries = 10;
        constexpr int kBaseDelayMs = 50;
        constexpr int kMaxDelayMs = 3000;

        thread_local std::mt19937 rng(std::random_device{}());

        int baseDelayMs = kBaseDelayMs;
        for (int attempt = 1;; ++attempt) {
            auto result = (*conn_)->commit();
            if (result) {
                if (owner_) {
                    owner_->applyEntityCountDelta(entityCountDelta_, nativeEntityCountDelta_,
                                                  nerEntityCountDelta_, edgeCountDelta_,
                                                  aliasCountDelta_);
                    owner_->noteWrite();
                }
                committed_ = true;
                return result;
            }

            // Check if it's a lock error that we should retry
            bool isLockError =
                result.error().message.find("database is locked") != std::string::npos ||
                result.error().message.find("SQLITE_BUSY") != std::string::npos;

            if (!isLockError || attempt >= kMaxRetries) {
                if (isLockError) {
                    spdlog::warn("WriteBatch::commit: lock error after {} attempts: {}", attempt,
                                 result.error().message);
                }
                return result;
            }

            // Exponential backoff with jitter (±25%), capped at kMaxDelayMs.
            const int jitter = baseDelayMs / 4;
            std::uniform_int_distribution<int> dist(-jitter, jitter);
            int delayMs = baseDelayMs;
            const int jittered = dist(rng);
            if (core::addOverflow(baseDelayMs, jittered, delayMs)) {
                delayMs = baseDelayMs;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));

            int doubledDelayMs = kMaxDelayMs;
            if (!core::mulOverflow(baseDelayMs, 2, doubledDelayMs)) {
                baseDelayMs = std::min(doubledDelayMs, kMaxDelayMs);
            } else {
                baseDelayMs = kMaxDelayMs;
            }
        }

        return Error{ErrorCode::DatabaseError, "WriteBatch::commit: max retries exceeded"};
    }

private:
    SqliteKnowledgeGraphStore* owner_{nullptr};
    std::unique_ptr<PooledConnection> conn_;
    bool transactionStarted_ = false;
    bool committed_ = false;
    std::int64_t entityCountDelta_{0};
    std::int64_t nativeEntityCountDelta_{0};
    std::int64_t nerEntityCountDelta_{0};
    std::int64_t edgeCountDelta_{0};
    std::int64_t aliasCountDelta_{0};
    struct DeltaSnapshot {
        std::int64_t entity;
        std::int64_t nativeEntity;
        std::int64_t nerEntity;
        std::int64_t edge;
        std::int64_t alias;
    };
    std::vector<DeltaSnapshot> savepoints_;
};

// Out-of-line implementation of beginWriteBatch (requires SqliteWriteBatch to be defined)
Result<std::unique_ptr<KnowledgeGraphStore::WriteBatch>>
SqliteKnowledgeGraphStore::beginWriteBatch() {
    auto connResult = pool_->acquire(std::chrono::milliseconds(30000), ConnectionPriority::Normal,
                                     "KnowledgeGraphStore::beginWriteBatch");
    if (!connResult) {
        return Error{ErrorCode::ResourceExhausted, "Failed to acquire connection for write batch"};
    }
    auto conn = std::move(connResult).value();
    auto txResult = (*conn)->beginTransaction();
    if (!txResult) {
        spdlog::error("SqliteWriteBatch: failed to begin transaction: {}",
                      txResult.error().message);
        return txResult.error();
    }
    std::unique_ptr<WriteBatch> batch = std::make_unique<SqliteWriteBatch>(
        this, std::move(conn), /*transactionAlreadyStarted=*/true);
    return batch;
}

// Factory: SQLite store using a file path (owns its pool)
Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(const std::string& dbPath, const KnowledgeGraphStoreConfig& cfg) {
    auto s = SqliteKnowledgeGraphStore::createWithPath(dbPath, cfg);
    if (!s)
        return s.error();
    auto raw = std::move(s).value().release();
    return std::unique_ptr<KnowledgeGraphStore>(raw);
}

// Factory: SQLite store using an external ConnectionPool (non-owning)
Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(ConnectionPool& pool, const KnowledgeGraphStoreConfig& cfg) {
    auto store = std::unique_ptr<KnowledgeGraphStore>(new SqliteKnowledgeGraphStore(pool, cfg));
    return store;
}

Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(ConnectionPool& writePool, ConnectionPool& readPool,
                              const KnowledgeGraphStoreConfig& cfg) {
    auto store = std::unique_ptr<KnowledgeGraphStore>(
        new SqliteKnowledgeGraphStore(writePool, &readPool, cfg));
    return store;
}

} // namespace yams::metadata
