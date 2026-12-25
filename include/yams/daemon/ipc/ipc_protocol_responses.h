#pragma once

// pi-lens-ignore: fatal error
#include <yams/daemon/ipc/ipc_protocol_common.h>

namespace yams::daemon {

// ============================================================================
// Response Types
// ============================================================================

struct GetInitResponse {
    uint64_t transferId = 0;                     // non-zero when a session is created
    uint64_t totalSize = 0;                      // total content size
    uint32_t chunkSize = 0;                      // agreed chunk size
    std::map<std::string, std::string> metadata; // optional document metadata
};

struct GetChunkResponse {
    std::string data; // raw bytes chunk
    uint64_t bytesRemaining = 0;
};

// Enhanced list response for full feature parity
struct ListEntry {
    // Basic file information
    std::string hash;
    std::string path;
    std::string name{};
    std::string fileName;
    uint64_t size = 0;

    // File type and format information
    std::string mimeType{};
    std::string fileType{}; // "text" | "binary" | "image" | "document" | etc.
    std::string extension{};

    // Timestamps (Unix epoch seconds)
    int64_t created = 0;
    int64_t modified = 0;
    int64_t indexed = 0;

    // Content and metadata
    std::string snippet{};  // content preview
    std::string language{}; // detected language
    std::string extractionMethod{};
    std::vector<std::string> tags{};
    std::map<std::string, std::string> metadata{};

    // Change tracking info
    std::string changeType{}; // "added" | "modified" | "deleted" | ""
    int64_t changeTime = 0;   // when the change was detected

    // Display helpers
    double relevanceScore = 0.0;
    std::string matchReason{}; // why this document matched

    // Extraction status: "pending", "success", "failed", "skipped"
    std::string extractionStatus = "pending";
};

struct ListResponse {
    std::vector<ListEntry> items{};
    uint64_t totalCount = 0;
    std::string queryInfo;
    std::map<std::string, std::string> listStats{};
    uint64_t changeSeq = 0;
    std::string etag{};
    bool unchanged = false;
    bool timedOut = false;
};

struct SearchResult {
    std::string id;
    std::string path;
    std::string title{};
    std::string snippet{};
    double score{};
    std::map<std::string, std::string> metadata{};
};

struct SearchResponse {
    std::vector<SearchResult> results;
    size_t totalCount = 0;
    std::chrono::milliseconds elapsed{0};
    std::string traceId;
    std::string queryInfo;
    std::map<std::string, std::string> searchStats;
};

struct AddResponse {
    std::string hash;
    size_t bytesStored{};
    size_t bytesDeduped{};
    double dedupRatio{};
};

// Related document entry for knowledge graph results
struct RelatedDocumentEntry {
    std::string hash;
    std::string path;
    std::string name;
    std::string relationship;   // type of relationship
    int distance{1};            // distance in graph
    double relevanceScore{0.0}; // relevance score
};

// Enhanced GetResponse supporting rich document information and knowledge graph
struct GetResponse {
    bool compressed{false};
    std::optional<uint8_t> compressionAlgorithm;
    std::optional<uint8_t> compressionLevel;
    std::optional<uint64_t> uncompressedSize;
    std::optional<uint32_t> compressedCrc32;
    std::optional<uint32_t> uncompressedCrc32;
    std::vector<uint8_t> compressionHeader;
    std::optional<uint32_t> centroidWeight;
    std::optional<uint32_t> centroidDims;
    std::vector<float> centroidPreview;
    // Single document result (for hash/name queries)
    std::string hash;
    std::string path;
    std::string name;
    std::string fileName;
    uint64_t size{0};
    std::string mimeType;
    std::string fileType;

    // Time information
    int64_t created{0}; // Unix epoch seconds
    int64_t modified{0};
    int64_t indexed{0};

    // Content (conditionally included)
    std::string content;    // document content (if not metadataOnly)
    bool hasContent{false}; // indicates if content is included

    // Metadata
    std::map<std::string, std::string> metadata;

    // Knowledge graph results (when showGraph=true)
    bool graphEnabled{false};
    std::vector<RelatedDocumentEntry> related;

    // Result information
    uint64_t totalBytes{0};    // total bytes processed
    bool outputWritten{false}; // true if written to output file
};

struct StatusResponse {
    bool running = true;
    bool ready{}; // Overall readiness (backward compatibility)
    size_t uptimeSeconds{};
    size_t requestsProcessed{};
    size_t activeConnections{};
    size_t maxConnections{0};        // Connection slot limit
    size_t connectionSlotsFree{0};   // Available connection slots
    uint64_t oldestConnectionAge{0}; // Age of oldest active connection (seconds)
    uint64_t forcedCloseCount{0};    // Connections closed due to lifetime exceeded
    // Proxy socket metrics
    size_t proxyActiveConnections{0};
    std::string proxySocketPath;
    double memoryUsageMb{};
    double cpuUsagePercent{};
    std::string version;
    // Vector DB health metrics
    bool vectorDbInitAttempted{false};
    bool vectorDbReady{false};
    uint32_t vectorDbDim{0};
    std::string vectorIndexEngine;
    // Database init phase visibility for `yams daemon status` rendering.
    // Empty when not set; otherwise "opening" | "checking_integrity" | "recovering" |
    // "migrating" | "ready".
    std::string databasePhase;
    uint64_t databasePhaseElapsedMs{0};
    // Post-startup maintenance phase, separate from database readiness.
    std::string maintenancePhase;
    uint64_t maintenancePhaseElapsedMs{0};
    std::string databaseRecoveredAt;
    std::string databaseRecoveredFrom;
    std::string storageWarning;
    // FSM metrics (transport state machine), exposed in daemon status
    uint64_t fsmTransitions = 0;
    uint64_t fsmHeaderReads = 0;
    uint64_t fsmPayloadReads = 0;
    uint64_t fsmPayloadWrites = 0;
    uint64_t fsmBytesSent = 0;
    uint64_t fsmBytesReceived = 0;
    // Multiplexing metrics (transport fairness/queues)
    uint64_t muxActiveHandlers = 0;
    int64_t muxQueuedBytes = 0;
    uint64_t muxWriterBudgetBytes = 0;
    uint32_t retryAfterMs = 0; // optional backpressure hint
    // Centralized tuning pool sizes (from FSM metrics via TuningManager)
    uint32_t ipcPoolSize{0};
    uint32_t ioPoolSize{0};
    struct SearchMetrics {
        std::uint32_t active{0};
        std::uint32_t queued{0};
        std::uint64_t executed{0};
        double cacheHitRate{0.0};
        std::uint64_t avgLatencyUs{0};
        std::uint32_t concurrencyLimit{0};
    };
    SearchMetrics searchMetrics{};
    std::map<std::string, size_t> requestCounts;

    // Readiness state tracking (new fields)
    std::map<std::string, bool> readinessStates; // Subsystem -> ready
    std::map<std::string, uint8_t> initProgress; // Subsystem -> progress (0-100)
    std::string overallStatus;                   // "ready", "degraded", "initializing", "starting"
    // Explicit lifecycle fields (preferred by CLI/clients)
    std::string lifecycleState; // mirrors FSM state string when available
    std::string lastError;      // last lifecycle error if any (empty when none)

    // Content store diagnostics
    std::string dataDir;           // absolute daemon-resolved active data dir
    std::string logFile;           // absolute live daemon log file path (empty when unknown)
    std::string metadataDbPath;    // absolute live metadata DB file path
    std::string vectorDbPath;      // absolute live vector DB file path
    std::string contentStoreRoot;  // absolute path to storage root (daemon-resolved)
    std::string contentStoreError; // last initialization error (if any)

    // WAL file sizes (bytes); zero when the file does not exist or is empty.
    uint64_t metadataWalBytes{0};
    uint64_t vectorWalBytes{0};

    // Embedding runtime details (best-effort)
    bool embeddingAvailable{false};
    std::string embeddingBackend;   // provider|daemon|local|hybrid|unknown
    std::string embeddingModel;     // preferred/active model name if known
    std::string embeddingModelPath; // resolved model path, when known
    uint32_t embeddingDim{0};
    int32_t embeddingThreadsIntra{0};
    int32_t embeddingThreadsInter{0};

    // Model information
    struct ModelInfo {
        std::string name;
        std::string type;
        size_t memoryMb{};
        uint64_t requestCount{};
    };
    std::vector<ModelInfo> models;

    // Plugin/model provider details (typed, preferred over JSON snapshots)
    struct ProviderInfo {
        std::string name;
        bool ready{false};
        bool degraded{false};
        std::string error; // if degraded
        uint32_t modelsLoaded{0};
        bool isProvider{false};                // true if this plugin is the adopted model provider
        std::vector<std::string> interfaces{}; // plugin interfaces (e.g., content_extractor_v1)
        std::vector<std::string> capabilities{}; // capability categories (e.g., content_extraction)
    };
    std::vector<ProviderInfo> providers;
    struct PluginSkipInfo {
        std::string path;
        std::string reason;
    };
    std::vector<PluginSkipInfo> skippedPlugins;

    // PBI-040, task 040-1: PostIngestQueue depth for FTS5 readiness checks
    uint32_t postIngestQueueDepth{0};

    // Search tuning state (from SearchTuner FSM - epic yams-7ez4)
    std::string searchTuningState;  // e.g., "SMALL_CODE", "SCIENTIFIC", "MIXED"
    std::string searchTuningReason; // Human-readable explanation of state selection
    std::map<std::string, double> searchTuningParams; // e.g., {"textWeight": 0.55, ...}
    bool searchAutomaticRebuildsEnabled{true};
    std::string searchAutomaticRebuildsSource;
    std::map<std::string, std::string> runtimeTuning;

    // ResourceGovernor metrics (memory pressure management)
    uint64_t governorRssBytes{0};     // Current process RSS
    uint64_t governorBudgetBytes{0};  // Memory budget limit
    uint8_t governorPressureLevel{0}; // 0=Normal, 1=Warning, 2=Critical, 3=Emergency
    uint8_t governorHeadroomPct{100}; // Scaling headroom (0-100%)

    // Host pressure (other processes on the machine). Negative values mean "not measured".
    std::string hostPressureSource; // "psi", "loadavg", "unavailable"; empty = not reported
    bool hostPressureElevated{false};
    double hostCpuPressurePct{-1.0};    // PSI cpu some avg10
    double hostIoPressurePct{-1.0};     // PSI io some avg10
    double hostMemoryPressurePct{-1.0}; // PSI memory some avg10
    double hostLoadPerCpu{-1.0};        // 1-minute load average / online CPUs
    std::string deferredBackgroundWork; // comma-separated deferrable work held back

    // ONNX concurrency metrics
    uint32_t onnxTotalSlots{0};
    uint32_t onnxUsedSlots{0};
    uint32_t onnxGlinerUsed{0};
    uint32_t onnxEmbedUsed{0};
    uint32_t onnxRerankerUsed{0};

    // Older daemons omit this capability. Clients must not infer it from a version string.
    bool supportsPathUnlink{false};
};

struct DeleteResponse {
    bool dryRun = false;
    size_t successCount = 0;
    size_t failureCount = 0;

    struct DeleteResult {
        std::string name;
        std::string hash;
        bool success = false;
        ErrorCode errorCode = ErrorCode::Success;
        std::string error; // if failed
    };

    std::vector<DeleteResult> results;
};

struct SuccessResponse {
    std::string message;
};

struct ErrorResponse {
    struct RetryInfo {
        std::uint32_t retryAfterMs{0};
        std::string reason;
    };

    ErrorCode code;
    std::string message;
    std::optional<RetryInfo> retry;
    std::optional<std::string> detailsJson;
};

struct PongResponse {
    std::chrono::steady_clock::time_point serverTime;
    std::chrono::milliseconds roundTrip{};
};

// ============================================================================
// Embedding Response Types
// ============================================================================

struct EmbeddingResponse {
    std::vector<float> embedding;
    size_t dimensions{};
    std::string modelUsed;
    uint32_t processingTimeMs{};
};

struct BatchEmbeddingResponse {
    std::vector<std::vector<float>> embeddings;
    size_t dimensions{};
    std::string modelUsed;
    uint32_t processingTimeMs{};
    size_t successCount{};
    size_t failureCount{};
};

// ============================================================================
// Streaming Event Types
// ============================================================================

struct EmbedDocumentsResponse {
    size_t requested{0};
    size_t embedded{0};
    size_t skipped{0};
    size_t failed{0};
};

struct EmbeddingEvent {
    std::string modelName;
    size_t processed{0};
    size_t total{0};
    size_t success{0};
    size_t failure{0};
    size_t inserted{0};
    std::string phase;   // started|working|completed|error
    std::string message; // optional status
};

struct ModelLoadEvent {
    std::string modelName;
    std::string phase; // started|downloading|initializing|warming|completed|error
    uint64_t bytesTotal{0};
    uint64_t bytesLoaded{0};
    std::string message;
};

struct ModelLoadResponse {
    bool success{};
    std::string modelName;
    size_t memoryUsageMb{};
    uint32_t loadTimeMs{};
};

struct ModelStatusResponse {
    struct ModelDetails {
        std::string name;
        std::string path;
        bool loaded{};
        bool isHot{}; // Part of hot pool
        size_t memoryMb{};
        size_t embeddingDim{};
        size_t maxSequenceLength{};
        uint64_t requestCount{};
        uint64_t errorCount{};
        std::chrono::system_clock::time_point loadTime;
        std::chrono::steady_clock::time_point lastAccess;
    };

    std::vector<ModelDetails> models;
    size_t totalMemoryMb{};
    size_t maxMemoryMb{};
};

// ============================================================================
// Additional Response Types
// ============================================================================

struct AddDocumentResponse {
    std::string hash;
    std::string path;
    std::string message;
    size_t documentsAdded = 0;
    size_t documentsUpdated = 0;
    size_t documentsSkipped = 0;
    size_t size = 0;
    std::string snapshotId;    // Auto-generated timestamp ID for directory operations
    std::string snapshotLabel; // Optional human-friendly label
    std::string extractionStatus =
        "pending"; // Text extraction status: pending, success, failed, skipped
};

struct GrepMatch {
    std::string file;
    size_t lineNumber = 0;
    std::string line;
    std::vector<std::string> contextBefore;
    std::vector<std::string> contextAfter;
    std::string matchType = "regex"; // "regex" | "semantic" | "hybrid"
    double confidence = 1.0;         // Match confidence (1.0 for regex, variable for semantic)
    std::string diff;

    // Encoded as an additive protobuf field and a GrepResponse legacy trailer,
    // preserving the layout of individual matches in the legacy wire format.
    std::string hash;
};

struct GrepResponse {
    std::vector<GrepMatch> matches;
    uint64_t totalMatches = 0;
    uint64_t filesSearched = 0;
    uint64_t regexMatches = 0;
    uint64_t semanticMatches = 0;
    int64_t executionTimeMs = 0;
    std::string queryInfo;
    std::map<std::string, std::string> searchStats;
    std::vector<std::string> filesWith;
    std::vector<std::string> filesWithout;
    std::vector<std::string> pathsOnly;
};

struct UpdateDocumentResponse {
    std::string hash; // Updated document hash
    bool contentUpdated = false;
    bool metadataUpdated = false;
    bool tagsUpdated = false;
    uint64_t updatesApplied = 0;
    uint64_t tagsAdded = 0;
    uint64_t tagsRemoved = 0;
};

struct GetStatsResponse {
    size_t totalDocuments = 0;
    size_t totalSize = 0;
    size_t indexedDocuments = 0;
    size_t vectorIndexSize = 0;
    double compressionRatio = 0.0;
    std::map<std::string, size_t> documentsByType;
    std::map<std::string, std::string> additionalStats;
};

// File history response (PBI-043 enhancement)
struct FileVersion {
    std::string snapshotId;
    std::string hash;
    uint64_t size = 0;
    int64_t indexedTimestamp = 0; // Unix timestamp in seconds
    int64_t version = 0;          // 1-based version number (0 if unavailable)
};

struct FileHistoryResponse {
    std::string filepath;
    std::vector<FileVersion> versions;
    uint32_t totalVersions = 0;
    bool found = false;
    std::string message; // User-friendly message (e.g., "File not found in any snapshot")
};

// Prune response (PBI-062)
struct PruneResponse {
    uint64_t filesDeleted{0};
    uint64_t filesFailed{0};
    uint64_t totalBytesFreed{0};
    std::unordered_map<std::string, uint64_t> categoryCounts; // Category -> file count
    std::unordered_map<std::string, uint64_t> categorySizes;  // Category -> bytes
    std::vector<std::string> deletedPaths;                    // If verbose
    std::vector<std::string> failedPaths;
    std::string statusMessage;
    std::string errorMessage;
};

// Snapshot responses (collections use generic metadata query via getMetadataValueCounts)
struct SnapshotInfo {
    std::string id;
    std::string label;
    std::string createdAt;
    uint64_t documentCount{0};
};

struct ListSnapshotsResponse {
    std::vector<SnapshotInfo> snapshots;
    uint64_t totalCount{0};
};

struct RestoredFile {
    std::string path;
    std::string hash;
    uint64_t size{0};
    bool skipped{false};
    std::string skipReason;
};

struct RestoreCollectionResponse {
    uint64_t filesRestored{0};
    std::vector<RestoredFile> files;
    bool dryRun{false};
};

struct RestoreSnapshotResponse {
    uint64_t filesRestored{0};
    std::vector<RestoredFile> files;
    bool dryRun{false};
};

// Graph query responses (PBI-009)
struct GraphNode {
    int64_t nodeId{0};
    std::string nodeKey;
    std::string label;
    std::string type;
    std::string documentHash;
    std::string documentPath;
    std::string snapshotId;
    int32_t distance{0};
    std::string properties; // JSON string for node properties (optional)
};

struct GraphEdge {
    int64_t edgeId{0};
    int64_t srcNodeId{0};
    int64_t dstNodeId{0};
    std::string relation;
    float weight{1.0f};
    std::string properties; // JSON string for edge properties (optional)
};

struct GraphQueryResponse {
    GraphNode originNode;
    std::vector<GraphNode> connectedNodes;
    std::vector<GraphEdge> edges;
    uint64_t totalNodesFound{0};
    uint64_t totalEdgesTraversed{0};
    bool truncated{false};
    int32_t maxDepthReached{0};
    int64_t queryTimeMs{0};
    bool kgAvailable{true};
    std::string warning;

    // yams-66h: Node type counts for --list-types mode
    std::vector<std::pair<std::string, uint64_t>> nodeTypeCounts;

    // Relation type counts for --relations mode
    std::vector<std::pair<std::string, uint64_t>> relationTypeCounts;
};

struct GraphExploreSymbol {
    std::string nodeKey;
    std::string label;
    std::string qualifiedName;
    std::string kind;
    std::string filePath;
    std::optional<int32_t> startLine;
    std::optional<int32_t> endLine;
    double score{0.0};
    bool exactMatch{false};
    bool generatedOrCache{false};
    bool testFile{false};
};

struct GraphExploreRelation {
    std::string relation;
    std::string sourceNodeKey;
    std::string sourceLabel;
    std::string targetNodeKey;
    std::string targetLabel;
    float weight{1.0F};
    double confidence{1.0};
    std::string provenance;
};

struct GraphExploreSnippet {
    std::string filePath;
    std::string language;
    std::string mode{"full"};
    std::optional<int32_t> startLine;
    std::optional<int32_t> endLine;
    std::string heading;
    std::string content;
    std::vector<GraphExploreSymbol> symbols;
    bool truncated{false};
};

struct GraphExploreResponse {
    std::string query;
    std::vector<GraphExploreSymbol> entrySymbols{};
    std::vector<GraphExploreSnippet> files{};
    std::vector<GraphExploreRelation> relationships{};
    std::vector<std::string> warnings{};
    uint64_t totalSymbolsConsidered{0};
    uint64_t totalFilesConsidered{0};
    uint64_t emittedChars{0};
    uint64_t snippetRenderMicros{0};
    uint64_t snippetsRendered{0};
    bool kgAvailable{true};
    bool truncated{false};
};

struct GraphSymbolLookupResponse {
    std::string symbol;
    std::vector<GraphExploreSymbol> matches;
    std::vector<GraphExploreSnippet> snippets;
    std::vector<GraphExploreRelation> trail;
    std::vector<std::string> warnings;
    uint64_t snippetRenderMicros{0};
    uint64_t snippetsRendered{0};
    bool ambiguous{false};
    bool truncated{false};
};

struct GraphTraceResponse {
    std::string from;
    std::string to;
    std::vector<GraphExploreRelation> path;
    std::vector<GraphExploreSnippet> snippets;
    std::vector<std::string> warnings;
    uint64_t snippetRenderMicros{0};
    uint64_t snippetsRendered{0};
    bool found{false};
    bool truncated{false};
};

// ============================================================================
// Graph Maintenance Responses (PBI-009 Phase 4.3)
// ============================================================================

struct GraphRepairResponse {
    uint64_t nodesCreated{0};
    uint64_t nodesUpdated{0};
    uint64_t edgesCreated{0};
    uint64_t errors{0};
    std::vector<std::string> issues;
    bool dryRun{false};
};

struct GraphValidateResponse {
    uint64_t totalNodes{0};
    uint64_t totalEdges{0};
    uint64_t orphanedNodes{0};
    uint64_t unreachableNodes{0};
    std::vector<std::string> issues;
};

/**
 * Response for KG ingest request (PBI-093 Phase 2).
 */
struct KgIngestUnresolvedEdge {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    bool srcMissing{false};
    bool dstMissing{false};
};

struct KgIngestNsConflict {
    std::string kind; // "node" | "edge"
    std::string nodeKey;
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    std::string existingNs;
    std::string requestedNs;
    std::string reason; // "ns_change" | "invalid_ns" | "reserved_key"
};

struct KgIngestResponse {
    uint64_t nodesInserted{0}; // New rows
    uint64_t nodesSkipped{0};  // Existing rows left untouched (skip_existing) or invalid keys
    uint64_t edgesInserted{0};
    uint64_t edgesSkipped{0}; // Unresolved endpoints plus skip_existing
    uint64_t aliasesInserted{0};
    uint64_t aliasesSkipped{0};
    std::vector<std::string> errors; // Non-fatal errors/warnings
    bool success{true};
    // Appended tail; older peers omit it.
    uint64_t nodesUpdated{0}; // Existing rows refreshed in place
    uint64_t edgesUpdated{0};
    std::vector<KgIngestUnresolvedEdge> unresolvedEdges; // Edges dropped for a missing endpoint
    uint64_t aliasesUpdated{0};
    std::vector<KgIngestNsConflict> nsConflicts; // Rows refused to protect row ownership
};

struct GraphLinkResponse {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    float weight{1.0f};
    std::string ns;
    bool success{false};
    bool inserted{false};
    bool updated{false};
    bool skipped{false};
    uint64_t nodesInserted{0};
    uint64_t nodesUpdated{0};
    uint64_t nodesSkipped{0};
    std::vector<KgIngestNsConflict> nsConflicts;
    std::vector<KgIngestUnresolvedEdge> unresolvedEdges;
    std::string propertiesJson;
};

struct GraphUnlinkResponse {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    std::string ns;
    bool matched{false};
    bool removed{false};
    bool refused{false};
    std::string refuseReason;
    bool dryRun{false};
};

/**
 * Response for scoped KG removal (KgRemoveRequest).
 */
struct KgRemoveResponse {
    uint64_t nodesRemoved{0};
    uint64_t edgesRemoved{0}; // Includes foreignEdgesRemoved
    bool dryRun{false};
    // Edges not owned by the namespace (other owners or none) incident to its nodes.
    uint64_t foreignEdgesRemoved{0};
    // True when foreign edges exist and the request did not include them: nothing was removed
    // and the counts say what would have been.
    bool refused{false};
};

// ============================================================================
// Metadata Value Counts Response (generic metadata query for MCP client mode)
// ============================================================================

struct MetadataValueCountsResponse {
    // Map: key -> list of {value, count}
    std::unordered_map<std::string, std::vector<std::pair<std::string, size_t>>> valueCounts;
};

// Plugin responses
struct PluginRecord {
    std::string name;
    std::string version;
    uint32_t abiVersion{0};
    std::string path;
    std::string manifestJson;
    std::vector<std::string> interfaces;
};

struct PluginScanResponse {
    std::vector<PluginRecord> plugins;
};

struct PluginLoadResponse {
    bool loaded{false};
    std::string message;
    PluginRecord record;
};

struct PluginTrustListResponse {
    std::vector<std::string> paths;
};

struct DownloadResponse {
    std::string hash;      // Content hash of downloaded file
    std::string localPath; // Local path where file was stored
    std::string url;       // Original URL
    std::string jobId;     // Daemon-assigned job id
    std::string state;     // queued|running|completed|failed
    uint64_t createdAtMs{0};
    uint64_t updatedAtMs{0};
    size_t size = 0;      // File size in bytes
    bool success = false; // Download success status
    std::string error;    // Error message if failed
};

struct ListDownloadJobsResponse {
    std::vector<DownloadResponse> jobs;
};

struct PrepareSessionResponse {
    uint64_t warmedCount{0};
    std::string message;
};

struct CatResponse {
    std::string hash;
    std::string name;
    std::string content;
    uint64_t size = 0;
    bool hasContent = false;
};

/**
 * @brief Per-operation result embedded in the final RepairResponse.
 */
struct RepairOperationResult {
    std::string operation;
    uint64_t processed{0};
    uint64_t succeeded{0};
    uint64_t failed{0};
    uint64_t skipped{0};
    std::string message;
};

/**
 * @brief Streaming progress event emitted during repair.
 */
struct RepairEvent {
    std::string phase;     // scanning | repairing | completed | error
    std::string operation; // orphans | mime | fts5 | embeddings | stuck_docs | ...
    uint64_t processed{0};
    uint64_t total{0};
    uint64_t succeeded{0};
    uint64_t failed{0};
    uint64_t skipped{0};
    std::string message;
};

/**
 * @brief Final response after all requested repair operations complete.
 */
struct RepairResponse {
    bool success{false};
    uint64_t totalOperations{0};
    uint64_t totalSucceeded{0};
    uint64_t totalFailed{0};
    uint64_t totalSkipped{0};
    std::vector<std::string> errors;
    std::vector<RepairOperationResult> operationResults;
};

struct MemorySyncResponse {
    bool published{false};
    bool started{false};
    std::string value;
    std::uint64_t records{0};
    std::uint64_t quarantinedRecords{0};
    std::uint64_t authFailures{0};
    std::uint64_t successfulCycles{0};
    std::uint64_t failedCycles{0};
    std::uint64_t lastSuccessAgeMs{0};
    std::string backend;
    std::string nodeId;
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    std::string mode;
    std::string trustMode;
    std::uint64_t peerCount{0};
    // Inbound p2p sessions: protobuf-only additive fields, like the counters above.
    std::uint64_t inboundSessions{0};
    std::uint64_t inboundFailures{0};
    std::string lastInboundFailureStage;
    std::string lastInboundFailure;
    std::uint64_t lastInboundFailureAgeMs{0};
    // Durable writer quarantines and outbound sessions, also protobuf-only. Inbound and outbound
    // session failures are aborted and retried; quarantinedWriters counts only writers whose
    // history contradicted their authenticated commitments.
    std::uint64_t quarantinedWriters{0};
    std::uint64_t outboundSessions{0};
    std::uint64_t outboundFailures{0};
    std::string lastOutboundFailure;
    std::uint64_t lastOutboundFailureAgeMs{0};
    // Error of the current run of failed reconciliation cycles; empty after a success.
    std::string lastSyncError;
    std::uint64_t lastSyncErrorAgeMs{0};
    // Apply-path health, also protobuf-only. applyFailedCycles counts reconciled cycles in which
    // an inbound apply stage hard-failed; failedCycles keeps meaning reconciliation failures.
    std::uint64_t applyCycles{0};
    std::uint64_t applyFailedCycles{0};
    std::uint64_t deferredContent{0};
    std::uint64_t deferredMetadata{0};
    std::uint64_t deferredVector{0};
    std::uint64_t deferredTopology{0};
    std::uint64_t oldestDeferralAgeMs{0};
    std::uint64_t applyFailuresContent{0};
    std::uint64_t applyFailuresMetadata{0};
    std::uint64_t applyFailuresVector{0};
    std::uint64_t applyFailuresTopology{0};
    std::string lastApplyFailureStage;
    std::string lastApplyFailure;
    std::uint64_t lastApplyFailureAgeMs{0};
    std::uint64_t publishSkippedCycles{0};
    std::uint64_t publishFailedCycles{0};

    std::uint64_t deferredRecords() const noexcept {
        return deferredContent + deferredMetadata + deferredVector + deferredTopology;
    }
    std::uint64_t applyFailures() const noexcept {
        return applyFailuresContent + applyFailuresMetadata + applyFailuresVector +
               applyFailuresTopology;
    }
};

// Variant type for all responses
using Response = std::variant<
    SearchResponse, AddResponse, GetResponse, GetInitResponse, GetChunkResponse, StatusResponse,
    SuccessResponse, ErrorResponse, PongResponse, EmbeddingResponse, BatchEmbeddingResponse,
    ModelLoadResponse, ModelStatusResponse, ListResponse, AddDocumentResponse, GrepResponse,
    UpdateDocumentResponse, GetStatsResponse, DownloadResponse, ListDownloadJobsResponse,
    DeleteResponse, PrepareSessionResponse, EmbedDocumentsResponse, PluginScanResponse,
    PluginLoadResponse, PluginTrustListResponse, CatResponse, FileHistoryResponse, PruneResponse,
    ListSnapshotsResponse, RestoreCollectionResponse, RestoreSnapshotResponse, GraphQueryResponse,
    GraphExploreResponse, GraphSymbolLookupResponse, GraphTraceResponse, GraphRepairResponse,
    GraphValidateResponse, KgIngestResponse, MetadataValueCountsResponse, MemorySyncResponse,
    // Streaming events (progress/heartbeats)
    EmbeddingEvent, ModelLoadEvent,
    // Repair service responses
    RepairResponse, RepairEvent, KgRemoveResponse, GraphLinkResponse, GraphUnlinkResponse>;

} // namespace yams::daemon
