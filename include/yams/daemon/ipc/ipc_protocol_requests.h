#pragma once

#include <yams/daemon/ipc/ipc_protocol_common.h>

#include <atomic>
#include <memory>
#include <optional>

namespace yams::daemon {

struct RequestContext;

// ============================================================================
// Request Types
// ============================================================================

struct SearchRequest {
    std::string query;
    size_t limit = 20;
    bool fuzzy = false;
    bool literalText = false;
    double similarity = 0.7;
    std::chrono::milliseconds timeout{5000};

    // Additional fields for feature parity
    std::string searchType = "keyword"; // Search type (keyword/semantic/hybrid)
    bool pathsOnly = false;             // Output only file paths
    bool showHash = false;              // Show document hashes
    bool verbose = false;               // Show detailed info
    bool jsonOutput = false;            // Output as JSON
    bool showLineNumbers = false;       // Show line numbers
    int afterContext = 0;               // Lines after match
    int beforeContext = 0;              // Lines before match
    int context = 0;                    // Lines before and after
    std::string hashQuery = {};         // Search by file hash

    // Engine-level filtering (parity with app::services::SearchRequest)
    std::string pathPattern = {}; // Glob-like filename/path filter (legacy, single pattern)
    std::vector<std::string> pathPatterns =
        {};                             // Multiple glob patterns (preferred over pathPattern)
    std::string scopePathPrefix = {};   // Workspace root for daemon-owned cwd scoping
    std::vector<std::string> tags = {}; // Filter by tags (presence-based)
    bool matchAllTags = false;          // Require all specified tags
    std::string extension = {};         // File extension filter
    std::string mimeType = {};          // MIME type filter
    std::string fileType = {};          // High-level file type
    bool textOnly{false};               // Text-only filter
    bool binaryOnly{false};             // Binary-only filter
    // Time filters
    std::string createdAfter = {};
    std::string createdBefore = {};
    std::string modifiedAfter = {};
    std::string modifiedBefore = {};
    std::string indexedAfter = {};
    std::string indexedBefore = {};

    int vectorStageTimeoutMs{0};
    int keywordStageTimeoutMs{0};
    int snippetHydrationTimeoutMs{0};

    // Session scoping (controls hot/cold path behavior)
    bool useSession = false;
    std::string sessionName = {};
    bool globalSearch = false; // Session-isolated memory (PBI-082): bypass session isolation
    bool symbolRank =
        true; // Ignored since v0.20 (symbol ranking removed); kept for wire compatibility
    std::string instanceId = {}; // Instance-level isolation (UUID of MCP connection)
    std::string collection = {}; // Scope to a named corpus (collection metadata key)

    // Daemon-local runtime state. Deliberately excluded from serialization.
    std::shared_ptr<const std::atomic<bool>> cancellationSignal{};
};

struct GetRequest {
    // Target selection (basic)
    std::string hash;
    std::string name;
    bool byName = false;

    // File type filters
    std::string fileType;    // "image", "document", "archive", etc.
    std::string mimeType;    // MIME type filter
    std::string extension;   // file extension filter
    bool binaryOnly = false; // get only binary files
    bool textOnly = false;   // get only text files

    // Time filters
    std::string createdAfter; // ISO 8601, relative, or natural language
    std::string createdBefore;
    std::string modifiedAfter;
    std::string modifiedBefore;
    std::string indexedAfter;
    std::string indexedBefore;

    // Selection options
    bool latest = false;  // get most recent matching document
    bool oldest = false;  // get oldest matching document
    uint64_t version = 0; // 1-based version number (0 = unset)

    // Output options
    std::string outputPath;      // output file path (empty = stdout)
    bool metadataOnly = false;   // return only metadata, no content
    bool includeContent = true;  // include document content when not metadataOnly
    uint64_t maxBytes = 0;       // max bytes to transfer (0 = unlimited)
    uint32_t chunkSize = 524288; // streaming chunk size in bytes (increased default)

    // Content options
    bool raw = false;     // output raw content without text extraction
    bool extract = false; // force text extraction even when piping

    // Knowledge graph options
    bool showGraph = false;  // show related documents from knowledge graph
    int graphDepth = 1;      // depth of graph traversal (1-5)
    uint32_t graphLimit = 0; // max related documents (0 = default caps)

    // Display options
    bool verbose = false;          // enable verbose output
    bool acceptCompressed = false; // prefer compressed payloads when supported
};

// Chunked Get protocol (for large content)
struct GetInitRequest {
    std::string hash;                // if provided, used directly
    std::string name;                // optional path/name when byName = true
    bool byName = false;             // resolve by path/name when true
    bool metadataOnly = false;       // return only metadata (no content transfer)
    uint64_t maxBytes = 0;           // 0 = unlimited; otherwise cap bytes served
    uint32_t chunkSize = 512 * 1024; // hint for preferred chunk size (increased)
};

struct GetChunkRequest {
    uint64_t transferId = 0;
    uint64_t offset = 0;
    uint32_t length = 0;
};

struct GetEndRequest {
    uint64_t transferId = 0;
};

struct DeleteRequest {
    // Single deletion options
    std::string hash;
    std::string name;

    // Batch deletion options
    std::vector<std::string> names;
    std::string pattern;   // glob pattern
    std::string directory; // directory path

    // Flags
    bool purge = false;     // deprecated legacy field; never implies confirmation bypass
    bool force = false;     // skip confirmation
    bool dryRun = false;    // preview without deleting
    bool keepRefs = false;  // retain CAS content while deleting corpus metadata/graph state
    bool recursive = false; // for directory deletion
    bool verbose = false;

    // Session scoping
    std::string sessionId;
    std::string instanceId; // Instance-level isolation
};

struct ListRequest {
    // Order fields to minimize padding (clang-tidy: performance.Padding)
    // Large/aligned and string-like types first, then ints, then bools.

    // Basic pagination and sorting
    size_t limit = 20;

    // Tag filtering
    std::vector<std::string> tags; // requested tags filter

    // Metadata key-value filters (e.g., {{"pbi", "PBI-080"}, {"task", "hook-export"}})
    std::map<std::string, std::string> metadataFilters;

    // Format and display options
    std::string format = "table"; // "table" | "json" | "csv" | "minimal"
    std::string sortBy = "date";  // "name" | "size" | "date" | "hash"

    // File type filters
    std::string fileType;   // "image" | "document" | "archive" | "audio" | "video" | "text" |
                            // "executable" | "binary"
    std::string mimeType;   // MIME type filter
    std::string extensions; // comma-separated extensions

    // Time filters (ISO 8601, relative, or natural language)
    std::string createdAfter;
    std::string createdBefore;
    std::string modifiedAfter;
    std::string modifiedBefore;
    std::string indexedAfter;
    std::string indexedBefore;

    // Change tracking
    std::string sinceTime;
    std::string changeWindow = "24h";

    // Tag filtering (continued)
    std::string filterTags; // comma-separated tag filter

    // Name pattern filtering
    std::string namePattern; // glob pattern for file name/path matching

    // Session and collection filtering
    std::string sessionId;   // filter by session ID
    std::string collection;  // filter by collection name (always ANDed)
    std::string instanceId;  // Instance-level isolation
    std::string ifNoneMatch; // Optional ETag for 304-equivalent unchanged short-circuit

    // 32-bit / 64-bit integral fields
    uint64_t afterSeq = 0;      // Wait until change sequence advances past afterSeq
    uint32_t waitTimeoutMs = 0; // Long-poll wait timeout in ms (0 = immediate, server-capped 60s)
    int offset = 0;
    int recentCount = 0; // 0 means not set, show all
    int snippetLength = 50;

    // Booleans last
    bool recent = true; // backward compatibility
    bool reverse = false;
    bool verbose = false;
    bool showSnippets = true;
    bool showMetadata = false;
    bool showTags = true;
    bool groupBySession = false;
    bool noSnippets = false;
    bool pathsOnly = false; // Output only file paths
    bool binaryOnly = false;
    bool textOnly = false;
    bool showChanges = false;
    bool showDiffTags = false;
    bool showDeleted = false;
    bool matchAllTags = false;    // require all tags vs any tag
    bool matchAllMetadata = true; // AND vs OR for metadata filters (default AND)
    bool latestPerName = false;   // collapse versions per path to current live head
    // Daemon-internal per-request cancellation context (not serialized over IPC).
    std::shared_ptr<RequestContext> requestContext;
};

struct ShutdownRequest {
    bool graceful = true;
    std::chrono::seconds timeout{10};
};

struct StatusRequest {
    bool detailed = false;
};

struct CancelRequest {
    uint64_t targetRequestId{0};
};

struct PingRequest {
    std::chrono::steady_clock::time_point timestamp;
};

// ============================================================================
// Embedding Request Types
// ============================================================================

struct GenerateEmbeddingRequest {
    std::string text;
    std::string modelName;
    bool normalize = true;
};

struct BatchEmbeddingRequest {
    std::vector<std::string> texts;
    std::string modelName;
    bool normalize = true;
    size_t batchSize = 32;
};

struct EmbedDocumentsRequest {
    std::vector<std::string> documentHashes;
    std::string modelName;
    bool normalize = true;
    size_t batchSize = 32;
    bool skipExisting = true;
};

struct LoadModelRequest {
    std::string modelName;
    bool preload = true;          // Keep in hot pool
    std::string optionsJson = {}; // Optional plugin options (e.g., hf.revision/offline)
};

struct UnloadModelRequest {
    std::string modelName;
    bool force = false; // Unload even if in use
};

struct ModelStatusRequest {
    std::string modelName; // Empty for all models
    bool detailed = false;
};

// ============================================================================
// Additional Request Types
// ============================================================================

struct AddDocumentRequest {
    std::string path;    // File path to add
    std::string content; // Optional content (if not reading from path)
    std::string name;    // Document name
    std::vector<std::string> tags;
    std::map<std::string, std::string> metadata;
    bool recursive = false; // For directories
    bool includeHidden = false;

    // Pattern matching for recursive operations
    std::vector<std::string> includePatterns; // File patterns to include (e.g., "*.cpp")
    std::vector<std::string> excludePatterns; // File patterns to exclude

    // Collection and snapshot options
    std::string collection;    // Collection name for organizing documents
    std::string snapshotId;    // Unique snapshot identifier
    std::string snapshotLabel; // User-friendly snapshot label
    std::string sessionId;     // Session-isolated memory (PBI-082)
    std::string instanceId;    // Instance-level isolation

    // Content handling options
    std::string mimeType;         // MIME type of the document
    bool disableAutoMime = false; // Disable automatic MIME type detection
    bool noEmbeddings = false;    // Disable automatic embedding generation

    // Gitignore handling
    bool noGitignore = false; // Ignore .gitignore patterns when adding files

    // Sync extraction wait options
    bool waitForProcessing = false; // Wait for text extraction to complete before returning
    int waitTimeoutSeconds = 30;    // Max seconds to wait for extraction (0 = no timeout)

    // Scratchpad / TTL / CAS / integrity / lease-cap options
    int64_t ttlSeconds = 0; // Optional TTL in seconds (0 = never expires)
    std::string expectHash; // Optional CAS precondition ("none" or expected head sha256)
    bool immutable = false; // Mark path head as write-once immutable while active
    std::vector<std::string> lockMetaKeys; // Metadata keys locked against modification
    uint32_t maxActiveLeases = 0;          // Atomic active-lease cap (0 = disabled)
    std::string leasePrefix;               // Optional path-prefix scope for maxActiveLeases
    std::map<std::string, std::string> leaseMetadataFilters; // Metadata scope for maxActiveLeases
};

struct GrepRequest {
    std::string pattern;            // Regex pattern
    std::string path;               // Optional path filter (deprecated - use paths)
    std::vector<std::string> paths; // Multiple paths to search (NEW)
    std::string scopePathPrefix;    // Workspace root for daemon-owned cwd scoping
    bool caseInsensitive = false;
    bool invertMatch = false;
    int contextLines = 0;  // Combined context (overrides before/after if > 0)
    size_t maxMatches = 0; // 0 = unlimited per file
    // Cap on match records returned across all files. Unset: the daemon's default window (20).
    // 0: no cap.
    std::optional<size_t> resultLimit;

    // Additional fields for feature parity
    std::vector<std::string> includePatterns; // File patterns to include
    bool recursive = true;                    // Recursive directory search (NEW)
    bool wholeWord = false;                   // Match whole words only
    bool showLineNumbers = false;             // Show line numbers
    bool showFilename = false;                // Show filename with matches
    bool noFilename = false;                  // Never show filename
    bool countOnly = false;                   // Show only count of matching lines
    bool filesOnly = false;                   // Show only filenames with matches
    bool filesWithoutMatch = false;           // Show only filenames without matches
    bool pathsOnly = false;                   // Show only file paths
    bool literalText = false;                 // Treat pattern as literal text
    bool regexOnly = false;                   // Disable semantic search
    size_t semanticLimit = 10;                // Number of semantic results
    std::vector<std::string> filterTags;      // Filter by tags
    bool matchAllTags = false;                // Require all tags
    std::string colorMode = "auto";           // Color output mode
    int beforeContext = 0;                    // Lines before match
    int afterContext = 0;                     // Lines after match
    bool showDiff = false;

    // Session scoping (controls hot/cold path behavior)
    bool useSession = false; // if true, allow hot path optimization
    std::string sessionName; // optional explicit session name
    std::string instanceId;  // Instance-level isolation
};

struct UpdateDocumentRequest {
    std::string hash;       // Document hash or name
    std::string name;       // Alternative to hash
    std::string newContent; // New content (optional)
    std::vector<std::string> addTags;
    std::vector<std::string> removeTags;
    std::map<std::string, std::string> metadata;
    bool atomic{true};
    bool createBackup{false};
    bool verbose{false};
    std::vector<std::pair<std::string, std::string>> expectMetadata{};
};

struct DownloadRequest {
    std::string url;                             // URL to download
    std::string outputPath;                      // Optional output path/name
    std::string checksum;                        // Optional checksum "<algo>:<hex>"
    std::vector<std::string> tags;               // Tags to apply to downloaded file
    std::map<std::string, std::string> metadata; // Metadata to apply
    bool quiet = false;                          // Suppress info logging
};

struct DownloadStatusRequest {
    std::string jobId;
};

struct CancelDownloadJobRequest {
    std::string jobId;
};

struct ListDownloadJobsRequest {
    uint32_t limit{20};
};

struct GetStatsRequest {
    bool detailed = false;        // Include detailed breakdown
    bool includeCache = false;    // Include cache statistics
    bool showFileTypes = false;   // Include file type breakdown
    bool showCompression = false; // Include compression statistics
    bool showDuplicates = false;  // Include duplicate analysis
    bool showDedup = false;       // Include block-level deduplication
    bool showPerformance = false; // Include performance metrics
    bool includeHealth = false;   // Include health status
};

struct PrepareSessionRequest {
    std::string sessionName; // optional; empty = current session
    int cores{-1};
    int memoryGb{-1};
    long timeMs{-1};
    bool aggressive{false};
    std::size_t limit{200};
    std::size_t snippetLen{160};
};

// File history request (PBI-043 enhancement)
struct FileHistoryRequest {
    std::string filepath; // Absolute path to query history for
};

// Prune request (PBI-062)
struct PruneRequest {
    std::vector<std::string> categories;      // build-artifacts, logs, etc.
    std::vector<std::string> extensions;      // Specific extensions
    std::string olderThan;                    // "30d", "2w", etc.
    std::string largerThan;                   // "10MB", etc.
    std::string smallerThan;                  // "1KB", etc.
    std::vector<std::string> excludePatterns; // Paths to exclude
    bool dryRun{true};                        // Preview mode
    bool verbose{false};                      // Detailed output
};

// Snapshot requests (collections use generic metadata query via getMetadataValueCounts)
struct ListSnapshotsRequest {};

struct RestoreCollectionRequest {
    std::string collection;
    std::string outputDirectory;
    std::string layoutTemplate;
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool overwrite{false};
    bool createDirs{true};
    bool dryRun{false};
};

struct RestoreSnapshotRequest {
    std::string snapshotId;
    std::string outputDirectory;
    std::string layoutTemplate;
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool overwrite{false};
    bool createDirs{true};
    bool dryRun{false};
};

// Plugin management requests
struct PluginScanRequest {
    std::string dir;    // optional
    std::string target; // optional file path
};

struct PluginLoadRequest {
    std::string pathOrName;
    std::string configJson;
    bool dryRun{false};
};

struct PluginUnloadRequest {
    std::string name;
};

struct PluginTrustListRequest {};

struct PluginTrustAddRequest {
    std::string path;
};

struct PluginTrustRemoveRequest {
    std::string path;
};

// Graph query requests (PBI-009)
struct GraphQueryRequest {
    // Origin selection (exactly one should be set, unless listByType mode)
    std::string documentHash;
    std::string documentName;
    std::string snapshotId;
    int64_t nodeId{-1}; // -1 means not set

    // List-by-type mode (PBI-093): when true, ignore origin and list nodes by type
    bool listByType{false};
    std::string nodeType; // Node type to filter (e.g., "binary.function", "binary.import")
    std::string nodeKey;  // Direct node key lookup (e.g., "fn:abc123:0x1000")

    // List-types mode (yams-66h): when true, return available node types with counts
    bool listTypes{false};

    // List-relations mode: when true, return relation type statistics
    bool listRelations{false};

    // Search mode: search nodes by label pattern (fuzzy/prefix match)
    bool searchMode{false};
    std::string searchPattern; // Search pattern for node labels

    // Traversal options
    std::vector<std::string> relationFilters; // Empty = all relations
    int32_t maxDepth{1};                      // BFS depth limit (1-4)
    uint32_t maxResults{200};                 // Total result cap
    uint32_t maxResultsPerDepth{100};         // Per-depth cap
    bool reverseTraversal{false};             // Traverse incoming edges instead of outgoing
    bool isolatedMode{false};     // Find isolated nodes (no incoming edges of relationFilters[0])
    std::string isolatedRelation; // Relation to check for isolation (default: "calls")

    // Snapshot context
    std::string scopeToSnapshot;

    // Pagination
    uint32_t offset{0};
    uint32_t limit{100};

    // Output control
    bool includeEdgeProperties{false};
    bool includeNodeProperties{false};
    bool hydrateFully{true};
    std::string scopePathPrefix;
};

struct GraphExploreRequest {
    std::string query;
    std::string scopePathPrefix{};
    uint64_t maxFiles{8};
    uint64_t maxSymbols{32};
    uint64_t maxTotalChars{24000};
    uint64_t maxCharsPerFile{7000};
    uint64_t maxSnippetLines{160};
    bool includeLineNumbers{true};
    bool includeRelationships{true};
    bool includeCode{true};
    bool includeTests{false};
};

struct GraphSymbolLookupRequest {
    std::string symbol;
    bool hasFile{false};
    std::string file;
    bool hasLine{false};
    int32_t line{0};
    uint64_t maxFiles{8};
    uint64_t maxSymbols{32};
    uint64_t maxTotalChars{24000};
    uint64_t maxCharsPerFile{7000};
    uint64_t maxSnippetLines{160};
    bool includeLineNumbers{true};
    bool includeCode{false};
};

struct GraphTraceRequest {
    std::string from;
    std::string to;
    uint64_t maxDepth{6};
    uint64_t maxFiles{8};
    uint64_t maxSymbols{32};
    uint64_t maxTotalChars{24000};
    uint64_t maxCharsPerFile{7000};
    uint64_t maxSnippetLines{160};
    bool includeLineNumbers{true};
};

// ============================================================================
// Graph Maintenance Requests (PBI-009 Phase 4.3)
// ============================================================================

struct GraphRepairRequest {
    bool dryRun{false};
};

struct GraphValidateRequest {
    // No parameters needed for now
};

// ============================================================================
// KG Ingest Request/Response (PBI-093 Phase 2)
// ============================================================================

/**
 * Node for bulk KG ingestion. Matches KGNode structure but uses IPC serialization.
 */
struct KgIngestNode {
    std::string nodeKey;    // Unique logical key (required)
    std::string label;      // Human-readable name
    std::string type;       // Node type (e.g., "binary.function")
    std::string properties; // JSON properties blob
};

/**
 * Edge for bulk KG ingestion. Uses node keys for referencing (resolved by daemon).
 */
struct KgIngestEdge {
    std::string srcNodeKey; // Source node key (resolved to ID by daemon)
    std::string dstNodeKey; // Destination node key (resolved to ID by daemon)
    std::string relation;   // Relation/predicate (e.g., "CALLS", "CONTAINS")
    float weight{1.0f};     // Optional weight
    std::string properties; // JSON properties blob
};

/**
 * Alias for bulk KG ingestion.
 */
struct KgIngestAlias {
    std::string nodeKey;    // Node key to associate alias with
    std::string alias;      // Surface form
    std::string source;     // Origin/system of alias
    float confidence{1.0f}; // [0,1]
};

/**
 * Bulk KG ingest request for ingesting nodes, edges, and aliases from external sources
 * (e.g., Ghidra plugin binary analysis results).
 */
struct KgIngestRequest {
    std::vector<KgIngestNode> nodes;
    std::vector<KgIngestEdge> edges;
    std::vector<KgIngestAlias> aliases;

    // Optional: associate all entities with a document
    std::string documentHash; // If set, links entities to this document

    // Options. Default is upsert: existing nodes/edges are refreshed and counted as updated.
    bool skipExistingNodes{false}; // Leave nodes that already exist (by nodeKey) untouched
    bool skipExistingEdges{false}; // Leave edges that already exist (src/dst/relation) untouched
    // Namespace the request acts for (appended; older peers omit it). Aliases may only be added
    // to nodes owned by this namespace, or to un-namespaced nodes when it is empty.
    std::string ns;
};

// ============================================================================
// Metadata Value Counts Request (generic metadata query for MCP client mode)
// ============================================================================

struct MetadataValueCountsRequest {
    std::vector<std::string> keys; // e.g., ["collection"]
};

// ============================================================================
// Repair Service Request/Response/Event Types
// ============================================================================

/**
 * @brief Request to run one or more repair operations via the daemon.
 *
 * The daemon's RepairService owns all repair logic.  The CLI builds a
 * RepairRequest from its flags and streams RepairEvent progress back.
 */
struct RepairRequest {
    // Operation flags
    bool repairOrphans{false};
    bool repairMime{false};
    bool repairDownloads{false};
    bool repairPathTree{false};
    bool repairChunks{false};
    bool repairBlockRefs{false};
    bool repairFts5{false};
    bool repairEmbeddings{false};
    bool repairStuckDocs{false};
    bool repairGraph{false};
    bool repairTopology{false};
    bool repairP2p{false};
    bool repairDedupe{false};
    bool optimizeDb{false};
    bool repairAll{false};

    // Options
    bool dryRun{false};
    bool verbose{false};
    bool force{false};
    bool removeCorrupt{false};
    bool foreground{false};
    std::string embeddingModel;
    std::vector<std::string> includeMime;
    int32_t maxRetries{3};
};

struct CatRequest {
    std::string hash;
    std::string name;
};

struct UseSessionRequest {
    std::string session_name;
};

// ============================================================================
// Tree Diff Request/Response (PBI-043)
// ============================================================================

// Memory-sync operations are routed to the lifecycle-owned service. The value is
// binary-safe and encoded as a protobuf bytes field by ProtoSerializer.
enum class MemorySyncOperation : std::uint32_t {
    Publish = 0,
    Read = 1,
    Status = 2,
    Delete = 3,
    Connect = 4,
    Disconnect = 5,
    Peers = 6,
    Identity = 7,
    Enroll = 8,
    Forget = 9
};

struct MemorySyncRequest {
    MemorySyncOperation operation{MemorySyncOperation::Status};
    std::string key;
    std::string value;
};

// A distinct operation is required: older daemons may ignore new DeleteRequest fields.
// An unknown unlink operation must fail closed, never become a corpus-wide hash delete.
struct UnlinkPathRequest {
    std::string path;
    bool dryRun{false};
    std::string sessionId;
    std::string instanceId;
};

// Scoped graph removal. A distinct operation, never a KgIngestRequest flag: an older daemon
// would ignore the flag and ingest. The namespace is required; there is no relation-only form.
struct KgRemoveRequest {
    std::string ns;       // Matches properties.ns on nodes and edges. Must not be empty.
    std::string relation; // Optional: only edges with this relation (nodes are kept).
    bool dryRun{false};
    // Also remove other owners' edges incident to the namespace's nodes. Without it a removal
    // that would touch any such edge is refused and deletes nothing.
    bool includeForeignEdges{false};
};

// Typed document/KG link resolved daemon-side. `properties` are key=value pairs; `ns` is applied
// to the edge properties. Empty ns keeps the edge un-namespaced (CLI compatibility).
struct GraphLinkRequest {
    std::string src;
    std::string dst;
    std::string relation;
    float weight{1.0f};
    std::string ns;
    std::string note;
    std::vector<std::pair<std::string, std::string>> properties;
    std::string cwd;
};

// Removes one owned edge by endpoints + relation. `ns` is required and must match the edge's
// properties.ns; namespace ownership is enforced transactionally in WriteCoordinator.
struct GraphUnlinkRequest {
    std::string src;
    std::string dst;
    std::string relation;
    std::string ns;
    bool dryRun{false};
    std::string cwd;
};

// Variant type for all requests
using Request = std::variant<
    SearchRequest, GetRequest, GetInitRequest, GetChunkRequest, GetEndRequest, DeleteRequest,
    ListRequest, ShutdownRequest, StatusRequest, PingRequest, GenerateEmbeddingRequest,
    BatchEmbeddingRequest, LoadModelRequest, UnloadModelRequest, ModelStatusRequest,
    AddDocumentRequest, GrepRequest, UpdateDocumentRequest, DownloadRequest, DownloadStatusRequest,
    CancelDownloadJobRequest, ListDownloadJobsRequest, GetStatsRequest, PrepareSessionRequest,
    EmbedDocumentsRequest, PluginScanRequest, PluginLoadRequest, PluginUnloadRequest,
    PluginTrustListRequest, PluginTrustAddRequest, PluginTrustRemoveRequest, CancelRequest,
    CatRequest, UseSessionRequest, FileHistoryRequest, PruneRequest, ListSnapshotsRequest,
    RestoreCollectionRequest, RestoreSnapshotRequest, GraphQueryRequest, GraphExploreRequest,
    GraphSymbolLookupRequest, GraphTraceRequest, GraphRepairRequest, GraphValidateRequest,
    KgIngestRequest, MetadataValueCountsRequest, MemorySyncRequest, RepairRequest,
    UnlinkPathRequest, KgRemoveRequest, GraphLinkRequest, GraphUnlinkRequest>;

} // namespace yams::daemon
