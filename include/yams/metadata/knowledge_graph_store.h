#pragma once

#include <yams/core/types.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::metadata {

class ConnectionPool;

/**
 * KnowledgeGraphStoreConfig controls caching and behavior of the KG store.
 * The implementation should treat all caches as best-effort and thread-safe for reads.
 */
struct KnowledgeGraphStoreConfig {
    // LRU cache capacities (0 disables the cache)
    std::size_t node_cache_capacity = 10'000;
    std::size_t alias_cache_capacity = 50'000;
    std::size_t embedding_cache_capacity = 10'000;
    std::size_t neighbor_cache_capacity = 10'000;

    // Enable/disable FTS-backed alias lookup (if available)
    bool enable_alias_fts = true;

    // Use WAL mode on connections where applicable
    bool enable_wal = true;

    // Prefer exact alias match before FTS search
    bool prefer_exact_alias_first = true;

    // Default limit guards for unbounded scans
    std::size_t default_limit = 1000;
};

/**
 * Node representation (kg_nodes).
 */
struct KGNode {
    std::int64_t id = 0;                       // PRIMARY KEY (assigned by DB)
    std::string nodeKey;                       // Unique logical key
    std::optional<std::string> label{};        // Human-readable name
    std::optional<std::string> type{};         // Node type/category
    std::optional<std::int64_t> createdTime{}; // Unix seconds
    std::optional<std::int64_t> updatedTime{}; // Unix seconds
    std::optional<std::string> properties{};   // JSON properties blob
};

/**
 * Alias representation (kg_aliases).
 */
struct KGAlias {
    std::int64_t id = 0;               // PRIMARY KEY (assigned by DB)
    std::int64_t nodeId = 0;           // REFERENCES kg_nodes(id)
    std::string alias;                 // Surface form
    std::optional<std::string> source; // Origin/system of alias
    float confidence = 1.0f;           // [0,1]
};

/**
 * Edge representation (kg_edges).
 */
struct KGEdge {
    std::int64_t id = 0;                       // PRIMARY KEY (assigned by DB)
    std::int64_t srcNodeId = 0;                // REFERENCES kg_nodes(id)
    std::int64_t dstNodeId = 0;                // REFERENCES kg_nodes(id)
    std::string relation;                      // Relation/predicate
    float weight = 1.0f;                       // Optional weight
    std::optional<std::int64_t> createdTime{}; // Unix seconds
    std::optional<std::string> properties{};   // JSON properties blob
};

/**
 * Document entity annotation (doc_entities).
 */
struct DocEntity {
    std::int64_t id = 0;                       // PRIMARY KEY (assigned by DB)
    std::int64_t documentId = 0;               // REFERENCES documents(id)
    std::string entityText;                    // Surface text from document
    std::optional<std::int64_t> nodeId;        // Linked node (nullable)
    std::optional<std::int64_t> startOffset{}; // Byte start (optional)
    std::optional<std::int64_t> endOffset{};   // Byte end (exclusive, optional)
    std::optional<float> confidence{};         // [0,1]
    std::optional<std::string> extractor{};    // Which extractor/linker produced this
};

/**
 * Node statistics (kg_node_stats).
 */
struct KGNodeStats {
    std::int64_t nodeId = 0;                   // PRIMARY KEY, REFERENCES kg_nodes(id)
    std::optional<std::int64_t> degree;        // Total degree
    std::optional<float> pagerank;             // Optional PageRank score
    std::optional<std::int64_t> neighborCount; // Redundant with degree in simple graphs
    std::optional<std::int64_t> lastComputed;  // Unix seconds
};

struct GraphVersionPruneConfig {
    std::size_t keepLatestPerCanonical = 3;
};

struct PathNodeDescriptor {
    std::string snapshotId;
    std::string path; // Normalized path within snapshot
    std::string rootTreeHash{};
    bool isDirectory = false;
};

struct PathHistoryRecord {
    std::string snapshotId;
    std::string path;
    std::string blobHash;
    std::optional<std::int64_t> diffId;
    std::optional<std::string> changeType;
};

/**
 * Alias resolution result item, optionally carrying a score (e.g., from FTS).
 */
struct AliasResolution {
    std::int64_t nodeId = 0;
    float score = 1.0f; // 1.0 for exact, else FTS-derived or heuristic
};

struct KGEntityCountSnapshot {
    std::int64_t totalCount{0};
    std::int64_t nativeSymbolCount{0};
    std::int64_t nerEntityCount{0};
    std::int64_t edgeCount{0};
    std::int64_t aliasCount{0};
};

struct DocumentGraphCleanupTarget {
    std::string documentHash;
    std::string sourceFile;
    std::int64_t documentId{0};
};

struct DocumentGraphCleanupResult {
    std::int64_t documentsDeleted{0};
    std::int64_t nodesDeleted{0};
    std::int64_t edgesDeleted{0};
};

// Property key that marks a node or edge as owned by an external caller (for example
// `{"ns":"paperbridge"}`). Only a non-empty JSON string counts. Document cleanup, orphan repair,
// relation-wide derived-graph resets and snapshot pruning never remove namespaced rows; only
// namespace removal does.
inline constexpr std::string_view kExternalNamespaceProperty = "ns";

// Node-key forms YAMS itself creates (document, blob, path/version, tag, natural-language entity,
// topology and segment nodes, and snapshot-versioned "<key>@snap:<id>" copies). An external
// caller cannot create or adopt such a key under a namespace, so it cannot pre-empt or later
// remove a node YAMS will write. Keys emitted by entity-extractor plugins are plugin-defined and
// are not covered.
inline constexpr std::string_view kYamsReservedNodeKeyPrefixes[] = {
    "doc:", "blob:", "path:", "tag:", "nl_entity:", "topology:", "segment:"};
inline constexpr std::string_view kYamsSnapshotKeyMarker = "@snap:";

inline bool isYamsReservedNodeKey(std::string_view key) {
    for (const auto prefix : kYamsReservedNodeKeyPrefixes) {
        if (key.starts_with(prefix)) {
            return true;
        }
    }
    return key.find(kYamsSnapshotKeyMarker) != std::string_view::npos;
}

struct NamespaceRemovalResult {
    std::int64_t nodesDeleted{0};
    // Every edge removed (or, on a dry run or refusal, that would be removed).
    std::int64_t edgesDeleted{0};
    // Subset of edgesDeleted whose own properties.ns is not the removed namespace: edges of
    // other owners (or un-namespaced) that are incident to a removed node.
    std::int64_t foreignEdges{0};
    // True when foreignEdges > 0 and the caller did not allow removing them; nothing deleted.
    bool refused{false};
};

struct KGPathRange {
    std::string lower;
    std::string upper;
};

/**
 * KnowledgeGraphStore defines the abstract API for reading/writing the local-first KG.
 * Implementations must be thread-safe for concurrent read access; writes should be serialized.
 */
class KnowledgeGraphStore {
public:
    class WriteBatch {
    public:
        virtual ~WriteBatch() = default;
        virtual Result<std::int64_t> upsertNode(const KGNode& node) = 0;
        virtual Result<std::vector<std::int64_t>> upsertNodes(const std::vector<KGNode>& nodes) = 0;
        /// Replace every mutable node field, including clearing absent optional values.
        virtual Result<std::int64_t> replaceNodeExact(const KGNode& /*node*/) {
            return Error{ErrorCode::NotImplemented,
                         "Exact transactional node replacement is not implemented"};
        }
        /// Read this batch's current node state, including pending replacements/deletions.
        virtual Result<std::optional<KGNode>> getNodeByKey(std::string_view /*nodeKey*/) {
            return Error{ErrorCode::NotImplemented, "Transactional node lookup is not implemented"};
        }
        static constexpr std::size_t kEdgePageSize = 64;
        /// Read at most kEdgePageSize edges in ascending ID order on this transaction.
        /// afterId is exclusive; no cursor includes every valid signed ID. An absent
        /// relation selects all relations between the two endpoints. Errors are not EOF.
        virtual Result<std::vector<KGEdge>>
        getEdgesBetweenPage(std::int64_t /*srcNodeId*/, std::int64_t /*dstNodeId*/,
                            std::optional<std::string_view> /*relation*/ = std::nullopt,
                            std::optional<std::int64_t> /*afterId*/ = std::nullopt) {
            return Error{ErrorCode::NotImplemented, "Transactional edge paging is not implemented"};
        }
        virtual Result<std::int64_t> addEdge(const KGEdge& edge) = 0;
        virtual Result<void> removeEdgeById(std::int64_t /*edgeId*/) {
            return Error{ErrorCode::NotImplemented,
                         "Transactional edge removal is not implemented"};
        }
        virtual Result<void> addEdgesUnique(const std::vector<KGEdge>& edges) = 0;
        virtual Result<void> addAliases(const std::vector<KGAlias>& aliases) = 0;
        virtual Result<void> addDocEntities(const std::vector<DocEntity>& entities) = 0;
        virtual Result<void> deleteNodeById(std::int64_t nodeId) = 0;
        /// Delete the node stored under `nodeKey` without reading its properties. Returns true
        /// when a node was removed.
        virtual Result<bool> deleteNodeByKey(std::string_view /*nodeKey*/) {
            return Error{ErrorCode::NotImplemented,
                         "Transactional delete by key is not implemented"};
        }
        /// Delete every node whose key starts with `keyPrefix` and whose label equals `label`,
        /// without reading properties. The label check keeps a prefix that is itself a prefix of
        /// another owner's keys from matching that owner. Returns the number removed.
        virtual Result<std::int64_t> deleteNodesByKeyPrefix(std::string_view /*keyPrefix*/,
                                                            std::string_view /*label*/) {
            return Error{ErrorCode::NotImplemented,
                         "Transactional delete by key prefix is not implemented"};
        }
        virtual Result<std::int64_t> deleteNodesForDocumentHash(std::string_view documentHash) = 0;
        virtual Result<DocumentGraphCleanupResult>
        deleteDocumentGraphData(const std::vector<DocumentGraphCleanupTarget>& /*targets*/) {
            return Error{ErrorCode::NotImplemented,
                         "Transactional document graph cleanup is not implemented"};
        }
        virtual Result<void> deleteDocEntitiesForDocument(std::int64_t documentId) = 0;
        virtual Result<std::int64_t> deleteEdgesForSourceFile(std::string_view filePath) = 0;
        virtual Result<std::int64_t> deleteEdgesByRelation(std::string_view relation) = 0;
        /// Remove rows whose properties.ns equals `ns` (never empty). With a relation, only
        /// edges of that relation carrying the namespace are removed and nodes are kept.
        /// Without one, namespaced edges, namespaced nodes, and every edge incident to a
        /// removed node are removed; incident edges owned by anyone else are counted in
        /// foreignEdges and, unless includeForeignEdges, the call is refused with nothing
        /// deleted. dryRun reports the counts without deleting.
        virtual Result<NamespaceRemovalResult>
        deleteByNamespace(std::string_view /*ns*/, std::optional<std::string_view> /*relation*/,
                          bool /*dryRun*/, bool /*includeForeignEdges*/) {
            return Error{ErrorCode::NotImplemented, "Namespace removal is not implemented"};
        }
        /// The edge with these endpoints and relation on this transaction, if any.
        virtual Result<std::optional<KGEdge>> getEdgeByEndpoints(std::int64_t /*srcNodeId*/,
                                                                 std::int64_t /*dstNodeId*/,
                                                                 std::string_view /*relation*/) {
            return Error{ErrorCode::NotImplemented, "Transactional edge lookup is not implemented"};
        }
        /// Insert or replace weight and properties of one edge exactly (no MAX(weight) merge).
        /// `existed` must reflect this transaction's state; it keeps the cached edge count right.
        virtual Result<void> upsertEdgeExact(const KGEdge& /*edge*/, bool /*existed*/) {
            return Error{ErrorCode::NotImplemented, "Exact edge upsert is not implemented"};
        }
        /// Upsert one alias; returns true when a new row was inserted.
        virtual Result<bool> upsertAliasCounted(const KGAlias& /*alias*/) {
            return Error{ErrorCode::NotImplemented, "Counted alias upsert is not implemented"};
        }
        /// Nested atomic scope inside this batch. rollbackToSavepoint undoes every write since
        /// the matching beginSavepoint and leaves the outer transaction usable.
        virtual Result<void> beginSavepoint() {
            return Error{ErrorCode::NotImplemented, "Savepoints are not implemented"};
        }
        virtual Result<void> releaseSavepoint() {
            return Error{ErrorCode::NotImplemented, "Savepoints are not implemented"};
        }
        virtual Result<void> rollbackToSavepoint() {
            return Error{ErrorCode::NotImplemented, "Savepoints are not implemented"};
        }
        virtual Result<std::int64_t> deleteOrphanedEdges() = 0;
        virtual Result<std::int64_t> deleteOrphanedDocEntities() = 0;
        virtual Result<void> commit() = 0;
    };

    virtual ~KnowledgeGraphStore() = default;

    // Configuration
    virtual void setConfig(const KnowledgeGraphStoreConfig& cfg) = 0;
    virtual const KnowledgeGraphStoreConfig& getConfig() const = 0;

    virtual void setReadPool(ConnectionPool* readPool) { (void)readPool; }

    virtual Result<std::unique_ptr<WriteBatch>> beginWriteBatch() = 0;
    virtual KGEntityCountSnapshot getEntityCountSnapshot() const = 0;

    // Called by the ingest pipeline when entity/edge/alias write batches
    // are enqueued. Updates atomics immediately so online overlay stats
    // reflect dispatched work before the WriteCoordinator commits.
    virtual void updateEnqueueCounts(std::int64_t /*entities*/, std::int64_t /*edges*/,
                                     std::int64_t /*aliases*/) {}

    // Re-sync entity count atomics from the backing database.
    // Useful when the cache is stale and the overlay path needs
    // fresh counts without a full document-table reconcile.
    virtual void initializeEntityCountSnapshot() {}

    // Monotonic per-instance identifier preventing ABA pointer reuse in external caches.
    [[nodiscard]] std::uint64_t instanceId() const noexcept { return instanceId_; }

    // Count of write transactions this store has committed (single writes and write batches).
    // Two equal readings mean no write landed through this store in between, so a scan that
    // completed at one reading has nothing new to find at the other. Reads never move it.
    virtual std::uint64_t changeGeneration() const noexcept = 0;

    // -----------------------------------------------------------------------------
    // Nodes
    // -----------------------------------------------------------------------------

    // Insert a new node; if nodeKey exists, update mutable fields (label/type/properties).
    // Returns the node id.
    virtual Result<std::int64_t> upsertNode(const KGNode& node) = 0;

    // Bulk upsert. Returns vector of assigned/located ids by input order.
    virtual Result<std::vector<std::int64_t>> upsertNodes(const std::vector<KGNode>& nodes) = 0;

    virtual Result<std::optional<KGNode>> getNodeById(std::int64_t nodeId) = 0;
    virtual Result<std::optional<KGNode>> getNodeByKey(std::string_view nodeKey) = 0;

    // Batch node retrieval by stable node keys. Missing keys are omitted.
    // More efficient than calling getNodeByKey N times for semantic graph maintenance.
    virtual Result<std::vector<KGNode>>
    getNodesByKeys(const std::vector<std::string>& nodeKeys) = 0;

    // Batch node retrieval: returns nodes by IDs in a single query
    // More efficient than calling getNodeById N times for BFS hydration
    virtual Result<std::vector<KGNode>> getNodesByIds(const std::vector<std::int64_t>& nodeIds) = 0;

    // Simple scans/filters
    virtual Result<std::vector<KGNode>>
    findNodesByType(std::string_view type, std::size_t limit = 100, std::size_t offset = 0) = 0;
    virtual Result<std::size_t> countNodesByType(std::string_view type) = 0;

    // Keyset scan of every node in ascending id order: up to `limit` nodes whose id is greater
    // than `afterNodeId`. Ids are AUTOINCREMENT and never reused, so a cursor holding the last id
    // returned neither skips nor repeats a node when nodes are inserted or deleted between calls,
    // which an OFFSET scan does.
    virtual Result<std::vector<KGNode>> getNodesAfterId(std::int64_t /*afterNodeId*/,
                                                        std::size_t /*limit*/) {
        return Error{ErrorCode::NotImplemented, "Keyset node scan is not implemented"};
    }
    virtual Result<std::vector<KGNode>>
    findNodesByTypeInPathRanges(std::string_view type, const std::vector<KGPathRange>& ranges,
                                std::size_t limit = 100, std::size_t offset = 0) = 0;
    virtual Result<std::size_t>
    countNodesByTypeInPathRanges(std::string_view type, const std::vector<KGPathRange>& ranges) = 0;

    // Delete node (cascades to aliases/edges/embeddings/doc_entities as per schema)
    virtual Result<void> deleteNodeById(std::int64_t nodeId) = 0;

    // -----------------------------------------------------------------------------
    // Aliases
    // -----------------------------------------------------------------------------

    // Create alias; UNIQUE(node_id, alias) enforced by schema
    virtual Result<std::int64_t> addAlias(const KGAlias& alias) = 0;

    // Bulk insert aliases (best-effort; may short-circuit on first error)
    virtual Result<void> addAliases(const std::vector<KGAlias>& aliases) = 0;

    // Exact alias resolution (case sensitivity depends on storage collation)
    virtual Result<std::vector<AliasResolution>> resolveAliasExact(std::string_view alias,
                                                                   std::size_t limit = 50) = 0;

    // Enumerate aliases for a single node in descending confidence order.
    virtual Result<std::vector<KGAlias>>
    getAliasesForNode(std::int64_t nodeId, std::size_t limit = 64, std::size_t offset = 0) = 0;

    // FTS-assisted alias resolution when enabled; returns node ids with scores
    virtual Result<std::vector<AliasResolution>> resolveAliasFuzzy(std::string_view aliasQuery,
                                                                   std::size_t limit = 50) = 0;

    // Remove specific alias or all aliases for a node
    virtual Result<void> removeAliasById(std::int64_t aliasId) = 0;
    virtual Result<void> removeAliasesForNode(std::int64_t nodeId) = 0;

    // -----------------------------------------------------------------------------
    // Edges
    // -----------------------------------------------------------------------------

    // Insert a new edge (no implicit de-duplication beyond schema constraints).
    virtual Result<std::int64_t> addEdge(const KGEdge& edge) = 0;

    // Bulk edges
    virtual Result<void> addEdges(const std::vector<KGEdge>& edges) = 0;

    // Bulk edges with de-duplication: do not insert edges that already exist with the same
    // (src_node_id, dst_node_id, relation). Implementations should perform this efficiently
    // (e.g., INSERT ... SELECT ... WHERE NOT EXISTS) wrapped in a transaction.
    virtual Result<void> addEdgesUnique(const std::vector<KGEdge>& edges) = 0;

    // Adjacency queries
    virtual Result<std::vector<KGEdge>>
    getEdgesFrom(std::int64_t srcNodeId, std::optional<std::string_view> relation = std::nullopt,
                 std::size_t limit = 200, std::size_t offset = 0) = 0;

    // Batch version of getEdgesFrom: fetch edges for multiple source nodes in one query.
    // Returns a map from source node ID to its outgoing edges.
    // Useful for bounded graph-maintenance regions without full relation scans.
    virtual Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesFromBatch(const std::vector<std::int64_t>& srcNodeIds,
                      std::optional<std::string_view> relation = std::nullopt,
                      std::size_t limitPerNode = 10) = 0;

    virtual Result<std::vector<KGEdge>>
    getEdgesTo(std::int64_t dstNodeId, std::optional<std::string_view> relation = std::nullopt,
               std::size_t limit = 200, std::size_t offset = 0) = 0;

    // Batch version of getEdgesTo: fetch edges for multiple destination nodes in one query
    // Returns a map from destination node ID to its incoming edges
    // Much more efficient than calling getEdgesTo N times (eliminates N+1 query problem)
    virtual Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesToBatch(const std::vector<std::int64_t>& dstNodeIds,
                    std::optional<std::string_view> relation = std::nullopt,
                    std::size_t limitPerNode = 10) = 0;

    // Bidirectional edges: returns both incoming and outgoing edges in a single query
    // More efficient than calling getEdgesFrom + getEdgesTo separately for BFS traversal
    virtual Result<std::vector<KGEdge>>
    getEdgesBidirectional(std::int64_t nodeId,
                          std::optional<std::string_view> relation = std::nullopt,
                          std::size_t limit = 400) = 0;

    // Batch version of getEdgesBidirectional: returns incoming and outgoing edges per anchor node
    // in one query, ordered identically to getEdgesBidirectional (weight DESC, created_time DESC,
    // id DESC) and capped at limitPerNode per anchor node.
    virtual Result<std::unordered_map<std::int64_t, std::vector<KGEdge>>>
    getEdgesBidirectionalBatch(const std::vector<std::int64_t>& nodeIds,
                               std::optional<std::string_view> relation = std::nullopt,
                               std::size_t limitPerNode = 256) {
        std::unordered_map<std::int64_t, std::vector<KGEdge>> out;
        out.reserve(nodeIds.size());
        for (const auto nodeId : nodeIds) {
            if (out.contains(nodeId)) {
                continue;
            }
            auto res = getEdgesBidirectional(nodeId, relation, limitPerNode);
            if (!res) {
                return res.error();
            }
            out.emplace(nodeId, std::move(res.value()));
        }
        return out;
    }

    // Stream lightweight edge tuples for a relation. The callback returns false to stop early.
    // This avoids materializing relation/properties strings for corpus-wide maintenance passes.
    virtual Result<void>
    forEachEdgeByRelation(std::string_view relation,
                          const std::function<bool(std::int64_t edgeId, std::int64_t srcNodeId,
                                                   std::int64_t dstNodeId, float weight)>& visitor,
                          std::size_t limit = 0) = 0;

    // For quick structural scoring: neighbor ids only (fast path)
    virtual Result<std::vector<std::int64_t>> neighbors(std::int64_t nodeId,
                                                        std::size_t maxNeighbors = 256) = 0;

    // Delete an edge
    // Keyset scan of every edge in ascending id order: up to `limit` edges whose id is greater
    // than `afterEdgeId`. An edge added after a scan passed its source node still has a larger id
    // than the cursor, so a resumed scan reaches it.
    virtual Result<std::vector<KGEdge>> getEdgesAfterId(std::int64_t /*afterEdgeId*/,
                                                        std::size_t /*limit*/) {
        return Error{ErrorCode::NotImplemented, "Keyset edge scan is not implemented"};
    }

    // Every edge from `srcNodeId` to `dstNodeId` with `relation`, in ascending id order. Unlike
    // getEdgesFrom, the result is not truncated by a page limit.
    virtual Result<std::vector<KGEdge>> getEdgesBetween(std::int64_t /*srcNodeId*/,
                                                        std::int64_t /*dstNodeId*/,
                                                        std::string_view /*relation*/) {
        return Error{ErrorCode::NotImplemented, "Edge lookup by endpoints is not implemented"};
    }

    virtual Result<void> removeEdgeById(std::int64_t edgeId) = 0;

    // -----------------------------------------------------------------------------
    // Document Entities
    // -----------------------------------------------------------------------------

    // Add (or replace) document entities for a document; common pattern is:
    //   deleteDocEntitiesForDocument(docId); addDocEntities(docId, batch);
    virtual Result<void> addDocEntities(const std::vector<DocEntity>& entities) = 0;

    // Query entities by document
    // Document id resolution helpers
    virtual Result<std::optional<std::int64_t>> getDocumentIdByHash(std::string_view sha256) = 0;
    virtual Result<std::optional<std::int64_t>> getDocumentIdByPath(std::string_view file_path) = 0;
    virtual Result<std::optional<std::int64_t>> getDocumentIdByName(std::string_view file_name) = 0;
    virtual Result<std::optional<std::string>> getDocumentHashById(std::int64_t documentId) = 0;
    virtual Result<std::vector<DocEntity>> getDocEntitiesForDocument(std::int64_t documentId,
                                                                     std::size_t limit = 1000,
                                                                     std::size_t offset = 0) = 0;

    // Remove all entities for a document
    virtual Result<void> deleteDocEntitiesForDocument(std::int64_t documentId) = 0;

    // -----------------------------------------------------------------------------
    // Document/File Cleanup (for cascade on delete and re-indexing)
    // -----------------------------------------------------------------------------

    // Delete KG nodes associated with a document hash (for cascade cleanup on document deletion).
    // This deletes the doc:<hash> node and any nodes with a matching document_hash property.
    // Returns the count of nodes deleted.
    virtual Result<std::int64_t> deleteNodesForDocumentHash(std::string_view documentHash) = 0;

    // Delete all graph data derived from the supplied documents. Implementations can override
    // this to use one transaction/connection; the fallback preserves compatibility for stores
    // that only implement the individual cleanup operations.
    virtual Result<DocumentGraphCleanupResult>
    deleteDocumentGraphData(const std::vector<DocumentGraphCleanupTarget>& targets) {
        const auto accumulate = [](std::int64_t& total, std::int64_t count) -> Result<void> {
            if (count < 0 || total > std::numeric_limits<std::int64_t>::max() - count) {
                return Error{ErrorCode::DatabaseError, "Invalid document graph cleanup count"};
            }
            total += count;
            return Result<void>();
        };

        DocumentGraphCleanupResult result;
        for (const auto& target : targets) {
            if (target.documentId != 0) {
                return Error{ErrorCode::NotImplemented,
                             "Atomic document and graph cleanup is not implemented"};
            }
            if (!target.sourceFile.empty()) {
                auto edges = deleteEdgesForSourceFile(target.sourceFile);
                if (!edges) {
                    return edges.error();
                }
                if (auto added = accumulate(result.edgesDeleted, edges.value()); !added) {
                    return added.error();
                }
            }

            if (!target.documentHash.empty()) {
                auto nodes = deleteNodesForDocumentHash(target.documentHash);
                if (!nodes) {
                    return nodes.error();
                }
                if (auto added = accumulate(result.nodesDeleted, nodes.value()); !added) {
                    return added.error();
                }
            }

            if (!target.sourceFile.empty()) {
                auto nodes = deleteNodesForSourceFile(target.sourceFile);
                if (!nodes) {
                    return nodes.error();
                }
                if (auto added = accumulate(result.nodesDeleted, nodes.value()); !added) {
                    return added.error();
                }
            }
        }
        return result;
    }

    // Delete KG nodes whose properties.file_path or properties.source_file matches the given
    // path. Covers file-bound nodes that carry no document_hash (so deleteNodesForDocumentHash
    // misses them). Edges cascade via FK.
    virtual Result<std::int64_t> deleteNodesForSourceFile(std::string_view filePath) = 0;

    // Delete all edges where properties.source_file matches the given path.
    // Used to clean up stale relationships when re-indexing a file.
    // Returns the count of edges deleted.
    virtual Result<std::int64_t> deleteEdgesForSourceFile(std::string_view filePath) = 0;

    // Delete document-bound nodes whose backing document no longer exists: doc:/blob: nodes,
    // nodes carrying document_hash, and nodes carrying file_path/source_file.
    // Set-based against the documents table (same DB); edges cascade via FK. Returns count.
    virtual Result<std::int64_t> deleteOrphanedNodes() = 0;

    // Delete every edge matching the given relation. Used to clear derived
    // graphs (e.g. semantic_neighbor) before a deterministic corpus-wide rebuild.
    virtual Result<std::int64_t> deleteEdgesByRelation(std::string_view relation) = 0;

    // Delete edges that reference missing nodes. Returns the count of edges deleted.
    virtual Result<std::int64_t> deleteOrphanedEdges() = 0;

    // Delete doc_entities rows referencing missing documents. Returns the count deleted.
    virtual Result<std::int64_t> deleteOrphanedDocEntities() = 0;

    // Find isolated nodes of a given type (nodes with no incoming edges of specified relation).
    // More efficient than N+1 queries - single SQL query with LEFT JOIN.
    virtual Result<std::vector<KGNode>> findIsolatedNodes(std::string_view nodeType,
                                                          std::string_view relation,
                                                          std::size_t limit = 1000) = 0;

    // Find nodes of a given type that have NO outbound edges of the specified relation.
    // Used to drive bounded backfill (e.g. semantic_neighbor edges that were never built
    // for older docs). Result is bounded by `limit`.
    virtual Result<std::vector<KGNode>> findNodesLackingOutboundEdges(std::string_view nodeType,
                                                                      std::string_view relation,
                                                                      std::size_t limit = 1000) = 0;

    // Get all distinct node types with their counts, ordered by count descending.
    // Used for node type discovery in CLI (e.g., `yams graph --list-types`).
    virtual Result<std::vector<std::pair<std::string, std::size_t>>> getNodeTypeCounts() = 0;

    // Get all distinct relation types with their counts, ordered by count descending.
    // Used for relation type discovery in CLI (e.g., `yams graph --relations`).
    virtual Result<std::vector<std::pair<std::string, std::size_t>>> getRelationTypeCounts() = 0;

    // Search nodes by label using LIKE pattern matching.
    // Pattern uses SQL LIKE wildcards: % for any sequence, _ for single char.
    // Returns nodes with labels matching the pattern.
    virtual Result<std::vector<KGNode>> searchNodesByLabel(std::string_view pattern,
                                                           std::size_t limit = 100,
                                                           std::size_t offset = 0) = 0;

    // -----------------------------------------------------------------------------
    // Statistics
    // -----------------------------------------------------------------------------

    virtual Result<std::optional<KGNodeStats>> getNodeStats(std::int64_t nodeId) = 0;
    virtual Result<void> setNodeStats(const KGNodeStats& stats) = 0;

    // Convenience utility to recompute and persist common stats for a node
    virtual Result<KGNodeStats> recomputeNodeStats(std::int64_t nodeId) = 0;

    // -----------------------------------------------------------------------------
    // Tree diff helpers (PBI-043)
    // -----------------------------------------------------------------------------

    virtual Result<std::int64_t> ensureBlobNode(std::string_view sha256) = 0;
    virtual Result<std::int64_t> ensureDocumentNode(std::string_view sha256,
                                                    std::string_view label = {}) = 0;
    virtual Result<std::int64_t> ensurePathNode(const PathNodeDescriptor& descriptor) = 0;
    virtual Result<void> linkPathVersion(std::int64_t pathNodeId, std::int64_t blobNodeId,
                                         std::int64_t diffId) = 0;
    virtual Result<void> recordRenameEdge(std::int64_t fromPathNodeId, std::int64_t toPathNodeId,
                                          std::int64_t diffId) = 0;
    virtual Result<std::vector<PathHistoryRecord>> fetchPathHistory(std::string_view logicalPath,
                                                                    std::size_t limit = 100) = 0;

    // -----------------------------------------------------------------------------
    // Maintenance / Utilities
    // -----------------------------------------------------------------------------

    // Prune versioned nodes (nodes with properties.snapshot_id) to keep only the
    // latest N versions per canonical key. Returns number of nodes deleted.
    virtual Result<std::int64_t> pruneVersionNodes(const GraphVersionPruneConfig& cfg) = 0;

    // Optimize internal indexes/tables if applicable
    virtual Result<void> optimize() = 0;

    // Clear in-memory caches (does not affect persistent data)
    virtual void clearCaches() = 0;

    // Health check (e.g., PRAGMA integrity_check in SQLite backends)
    virtual Result<void> healthCheck() = 0;

    // Ordinary-read presence probes. Implementations must not materialize node/edge
    // properties or collections; false means absent, not an unsupported or failed read.
    // Optional for existing providers: callers propagate NotImplemented, never hydrate
    // full records as a fallback. Kept at the end to preserve existing virtual slots.
    virtual Result<bool> hasNodeByKey(std::string_view /*nodeKey*/) {
        return Error{ErrorCode::NotImplemented, "Payload-free node presence is not implemented"};
    }
    virtual Result<bool> hasEdgeByKeys(std::string_view /*srcNodeKey*/,
                                       std::string_view /*dstNodeKey*/,
                                       std::string_view /*relation*/) {
        return Error{ErrorCode::NotImplemented, "Payload-free edge presence is not implemented"};
    }

    // Blob node key ("blob:<sha256>") of the newest snapshot version recorded for a path:
    // path:logical:<path> --path_version--> path:<snapshot>:<path> --has_version--> blob.
    // nullopt when the path has no recorded version. Ingest uses it to skip minting a new
    // snapshot path node when the content at a path is unchanged.
    virtual Result<std::optional<std::string>> latestPathVersionBlobKey(std::string_view /*path*/) {
        return Error{ErrorCode::NotImplemented, "Path version lookup is not implemented"};
    }

    // Distinct non-empty node types present in the store, without counting nodes. The default
    // derives them from getNodeTypeCounts(); backends with a type index override it to avoid a
    // full scan.
    virtual Result<std::vector<std::string>> listNodeTypes() {
        auto counts = getNodeTypeCounts();
        if (!counts) {
            return counts.error();
        }
        std::vector<std::string> types;
        types.reserve(counts.value().size());
        for (auto& [type, count] : counts.value()) {
            if (count > 0 && !type.empty()) {
                types.push_back(std::move(type));
            }
        }
        return types;
    }

private:
    static std::uint64_t nextInstanceId() noexcept {
        static std::atomic<std::uint64_t> sNext{1};
        return sNext.fetch_add(1, std::memory_order_relaxed);
    }
    std::uint64_t instanceId_{nextInstanceId()};
};

/**
 * Factory helpers (SQLite-backed implementation).
 *
 * These factories are declared here for convenience; their definitions live in the
 * corresponding implementation unit. They will create a new KnowledgeGraphStore
 * bound to the provided configuration and storage path/pool.
 */
class ConnectionPool; // forward declaration

// Create a SQLite-backed store using a file path. The database will be opened/configured
// internally according to the provided config.
Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(const std::string& dbPath, const KnowledgeGraphStoreConfig& cfg = {});

// Create a SQLite-backed store that uses an existing ConnectionPool for connections.
// The store does not own the pool.
Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(ConnectionPool& pool, const KnowledgeGraphStoreConfig& cfg = {});

// Create a SQLite-backed store with distinct write and read pools. The store does not own either
// pool and routes read-only KG/readiness operations through readPool.
Result<std::unique_ptr<KnowledgeGraphStore>>
makeSqliteKnowledgeGraphStore(ConnectionPool& writePool, ConnectionPool& readPool,
                              const KnowledgeGraphStoreConfig& cfg = {});

} // namespace yams::metadata
