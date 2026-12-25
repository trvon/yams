#pragma once

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/strand.hpp>
#if !defined(YAMS_WASI)
#include <yams/app/services/services.hpp>
#include <yams/daemon/client/client_config.h>
#endif
#if defined(YAMS_TESTING) && !defined(YAMS_WASI)
#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/retrieval_service.h>
#include <yams/cli/daemon_helpers.h>
#endif
#include <yams/core/types.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mode_router.h>
#include <yams/mcp/tool_registry.h>
#include <yams/version.hpp>

#include <nlohmann/json.hpp>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <filesystem>
#include <functional>
#include <iosfwd>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#if !defined(YAMS_WASI)
namespace yams::api {
class IContentStore;
} // namespace yams::api

namespace yams::app::services {
class DocumentIngestionService;
class RetrievalService;
} // namespace yams::app::services

namespace yams::daemon {
class DaemonClient;
struct StatusResponse;
} // namespace yams::daemon

namespace yams::metadata {
class ConnectionPool;
class MetadataRepository;
} // namespace yams::metadata

namespace yams::search {
class SearchEngine;
} // namespace yams::search
#endif

namespace yams::mcp {

using json = nlohmann::json;

// Custom protocol / server-specific error codes
// Reserve a code for unsupported protocol version negotiation failures
static constexpr int kErrUnsupportedProtocolVersion = -32901;

/**
 * Transport interface for MCP communication with modern error handling
 */
class ITransport {
public:
    virtual ~ITransport() = default;
    virtual void send(const json& message) = 0;
    virtual MessageResult receive() = 0;
    virtual bool isConnected() const = 0;
    virtual void close() = 0;
    virtual TransportState getState() const = 0;
};

/**
 * Standard I/O transport (default for MCP) with atomic state management.
 * Implements MCP stdio specification: outputs newline-delimited JSON (NDJSON).
 * Per MCP spec: "Messages are delimited by newlines and MUST NOT contain embedded newlines."
 *
 * For backwards compatibility, can read LSP-style Content-Length framing on input,
 * but always outputs spec-compliant NDJSON.
 */
class StdioTransport : public ITransport {
public:
    StdioTransport();
    ~StdioTransport(); // Ensures writer thread is joined/flushed for clean shutdown
    void send(const json& message) override;
    // NDJSON send - same as send() for stdio (spec-compliant)
    void sendNdjson(const json& message);
    // Enqueue a message for the writer thread (non-blocking for request handlers)
    void sendAsync(json message);
    // Framed send helper for pre-serialized JSON payloads.
    void sendFramedSerialized(const std::string& payload);
    MessageResult receive() override;
    bool isConnected() const override { return state_.load() == TransportState::Connected; }
    void close() override { state_.store(TransportState::Closing); }
    TransportState getState() const override { return state_.load(); }

    // Set external shutdown flag for non-blocking checks
    void setShutdownFlag(std::atomic<bool>* shutdown) { externalShutdown_ = shutdown; }

private:
    // Unified non-blocking sender for all transports. Uses async send when available
    // and falls back to a best-effort synchronous send otherwise.

    std::atomic<TransportState> state_{TransportState::Connected};
    // Moves to Disconnected or Error unless the transport is Closing. close() is terminal: a
    // receive() already past its loop check must not overwrite it.
    void leaveUnlessClosing(TransportState next) noexcept;
    std::atomic<bool>* externalShutdown_{nullptr};
    std::atomic<size_t> errorCount_{0};

    // Receive poll timeout (ms). Default 500ms; configurable via env YAMS_MCP_RECV_TIMEOUT_MS.
    int recvTimeoutMs_{500};

    // Mutex for thread-safe output operations (sending only) - instance member for proper RAII
    mutable std::mutex outMutex_;
    // Outbound writer queue + thread to avoid blocking on stdout writes
    std::mutex queueMutex_;
    std::condition_variable queueCv_;
    std::deque<std::string> outQueue_;
    std::thread writerThread_;
    std::atomic<bool> writerRunning_{false};
    void writerLoop();

    // Helper for non-blocking stdin check
    bool isInputAvailable(int timeoutMs = 100) const;

    void sendSerialized(const std::string& payload);

    // Error recovery and circuit breaker
    bool shouldRetryAfterError() const noexcept;
    void recordError() noexcept;
    void resetErrorCount() noexcept;
};

/**
 * MCP Server implementation
 */
class MCPServer : public std::enable_shared_from_this<MCPServer> {
public:
    MCPServer(std::unique_ptr<ITransport> transport, std::atomic<bool>* externalShutdown = nullptr,
              std::filesystem::path overrideSocket = {},
              const std::optional<boost::asio::any_io_executor>& executor = std::nullopt);
    ~MCPServer();

    void start();
    // Async variant (preferred) when transport supports async stdio
    boost::asio::awaitable<void> startAsync();
    void stop();
    bool isRunning() const { return running_.load(); }

    // Shared ownership is required because MCPServer spawns detached coroutines
    // that capture a shared_ptr to keep the server alive while work is in flight.
    MCPServer(const MCPServer&) = delete;
    MCPServer& operator=(const MCPServer&) = delete;

    // Public wrappers for HTTP mode (bridge to internal handlers)
    MessageResult handleRequestPublic(const nlohmann::json& request) {
        return handleRequest(request);
    }
    nlohmann::json callToolPublic(const std::string& name, const nlohmann::json& arguments) {
        return callTool(name, arguments);
    }

    // HTTP mode: per-request session context to route notifications via SSE
    class SessionContext {
    public:
        SessionContext(MCPServer& server, std::string sessionId,
                       std::function<void(const std::string&, const nlohmann::json&)> publisher)
            : server_(server) {
            server_.beginSessionContext(std::move(sessionId), std::move(publisher));
        }
        ~SessionContext() { server_.endSessionContext(); }

    private:
        MCPServer& server_;
    };

    struct SuggestContextOverride {
        std::string snapshotId;
        std::string label;
        std::string directoryPath;
        std::vector<MCPSearchResponse::Result> supportingResults;
    };

private:
    // Refactored members: No direct backend components
    std::atomic<bool> running_{false};
    std::unique_ptr<ITransport> transport_;
    StdioTransport* cachedStdioTransport_{nullptr}; // Cache to avoid repeated dynamic_cast
    std::unique_ptr<ToolRegistry> toolRegistry_;
    // Internal registry holds all individual tools for dispatch by composite handlers;
    // toolRegistry_ holds the composite tools (query/execute/session) exposed to clients.
    std::unique_ptr<ToolRegistry> internalRegistry_;
    std::atomic<bool>* externalShutdown_;
    std::atomic<bool> exitRequested_{false};     // Set when handling explicit 'exit' request
    std::atomic<bool> shutdownRequested_{false}; // Set when 'shutdown' request received

    // Exposed capability flags (snapshotted during initialize)
    bool cancellationSupported_{true};
    bool progressSupported_{true};
    // --- Handshake / protocol behavior flags ---
    bool strictProtocol_{
        false}; // YAMS_MCP_STRICT_PROTOCOL=1 to require explicit supported protocolVersion or fail
    bool limitToolResultDup_{
        true}; // YAMS_MCP_LIMIT_DUP_CONTENT=0 to allow full data duplication for large tool results
    bool enableYamsExtensions_{true}; // YAMS_DISABLE_EXTENSIONS=1 to disable YAMS-specific features

    // Throttle concurrent MCP add/store operations (event-driven wait queue, no polling)
    std::atomic<int> addInFlight_{0};
    std::mutex addThrottleMutex_;
    std::deque<std::function<void()>> addWaiters_;
    // Handshake state / diagnostics
    std::atomic<int> readyClientCount_{0};
    std::atomic<bool> initializedNotificationSeen_{false};
    std::atomic<bool> earlyFeatureUse_{
        false}; // Set when client invokes feature (tools/list, tools/call) pre-initialized

    // --- MCP Apps Extension Support ---
    std::atomic<bool> mcpAppsSupported_{
        false};                   // Set when client supports io.modelcontextprotocol/ui
    std::string mcpAppsMimeType_; // The negotiated mime type (e.g., "text/html;profile=mcp-app")

    // --- MCP Apps UI Resources ---
    struct UIResource {
        std::string uri;         // ui://...
        std::string name;        // Human-readable
        std::string description; // Optional
        std::string mimeType;    // e.g., text/html;profile=mcp-app
        std::string htmlContent; // HTML template content
        json meta;               // Extension-specific metadata (CSP, permissions, etc.)
    };

    void ensureUiResourcesInitialized();
    bool isUiResourceUri(const std::string& uri) const;
    json uiResourcesAsMcpResources();
    json readUiResource(const std::string& uri);

    std::once_flag uiResourcesInitOnce_{};
    std::unordered_map<std::string, UIResource> uiResources_;

    // Supervised in-flight async requests: cancellation + single-owner settlement + stop drain.
    struct ActiveRequestSlot;
    mutable std::mutex cancelMutex_;
    std::unordered_map<std::string, std::shared_ptr<std::atomic<bool>>> cancelTokens_;
    std::unordered_map<std::string, std::shared_ptr<ActiveRequestSlot>> activeRequestSlots_;
    std::atomic<std::size_t> activeRequestCount_{0};
    std::atomic<bool> stopping_{false};
    std::condition_variable shutdownDrainCv_;
    std::chrono::milliseconds toolCallTimeout_{std::chrono::seconds(30)};
    std::chrono::milliseconds stopDrainTimeout_{std::chrono::seconds(2)};

    // Single multiplexed daemon client instance shared across MCP handlers.
#if !defined(YAMS_WASI)
    std::mutex daemonClientMutex_; // Guards creation of the client and its facades
    std::shared_ptr<yams::daemon::DaemonClient> daemon_client_shared_;
    yams::daemon::DaemonClient* daemon_client_{nullptr};
    yams::daemon::ClientConfig daemon_client_config_{};
    std::filesystem::path daemonSocketOverride_;
    std::function<Result<void>(const yams::daemon::ClientConfig&)> testEnsureDaemonClientHook_{};
    std::vector<SuggestContextOverride> testSuggestContextOverrides_;

    // Service facades sharing daemon_client_shared_
    std::unique_ptr<app::services::RetrievalService> retrieval_svc_;
    std::unique_ptr<app::services::DocumentIngestionService> ingestion_svc_;
#else
    std::filesystem::path daemonSocketOverride_;
#endif
    struct ClientInfo {
        std::string name;
        std::string version;
    };

    // Methods
    MessageResult handleRequest(const nlohmann::json& request);
    boost::asio::awaitable<MessageResult> handleRequestAsync(const nlohmann::json& request);
    std::optional<MessageResult> dispatchCoreMethod(const nlohmann::json& id,
                                                    const std::string& method,
                                                    const nlohmann::json& params);
    nlohmann::json initialize(const nlohmann::json& params);
    nlohmann::json listTools();
    nlohmann::json callTool(const std::string& name, const nlohmann::json& arguments);
    boost::asio::awaitable<nlohmann::json> callToolAsync(const std::string& name,
                                                         const nlohmann::json& arguments);
    nlohmann::json listResources();
    nlohmann::json readResource(const std::string& uri);
    nlohmann::json listPrompts();
    MessageResult handlePromptGet(const nlohmann::json& id, const std::string& name,
                                  const nlohmann::json& args);
    void initializeToolRegistry();
#if !defined(YAMS_WASI)
    void registerDocumentToolRegistry();
    void registerSessionAndGraphToolRegistry();
#endif
    nlohmann::json createResponse(const nlohmann::json& id, const nlohmann::json& result);
    nlohmann::json createError(const nlohmann::json& id, int code, const std::string& message);
    void sendResponse(const nlohmann::json& message);

    // --- Initialization / lifecycle helpers ---
    void markClientInitialized(); // Accept canonical and compatibility initialized notifications
    // Cancellation helpers
    void registerCancelable(const nlohmann::json& id);
    void cancelRequest(const nlohmann::json& id);
    bool isCanceled(const nlohmann::json& id) const;
    // Capability builder
    nlohmann::json buildServerCapabilities() const;
    // Cancel request handler (JSON-RPC "cancel" -> params { "id": <original request id> })
    void handleCancelRequest(const nlohmann::json& params, const nlohmann::json& id);
    // Progress notification helper (emits "notifications/progress" only when token is present)
    static std::optional<nlohmann::json> extractProgressToken(const nlohmann::json& params);
    void sendProgress(const std::string& phase, double percent, const std::string& message = "",
                      std::optional<nlohmann::json> progressToken = std::nullopt);
    void dispatchToolCallSupervised(const nlohmann::json& request, const nlohmann::json& params);
    void finishActiveRequest(const std::string& idKey,
                             const std::shared_ptr<ActiveRequestSlot>& slot);
    // Spec-defined lifecycle placeholders; no automatic ready transition is performed.
    // Record that a feature was used prior to client 'initialized'
    void recordEarlyFeatureUse();

#if !defined(YAMS_WASI)
    Result<void> ensureDaemonClient();
    Result<yams::daemon::DaemonClient*> requireDaemonClient();
#endif

    // YAMS extensions toggle.
    bool areYamsExtensionsEnabled() const { return enableYamsExtensions_; }

    // HTTP session context controls
    void
    beginSessionContext(std::string sessionId,
                        std::function<void(const std::string&, const nlohmann::json&)> publisher);
    void endSessionContext();

    // --- MCP listChanged notification (MCP 2025-06-18 spec) ---
    void notifyToolsListChanged();

    // --- Unified outbound mechanism (strand-like ordering on IO context) ---
    void enqueueOutbound(std::string payload);
    boost::asio::awaitable<void> outboundDrainAsync(std::shared_ptr<MCPServer> keepAlive);

    std::mutex outboundMutex_;
    std::condition_variable outboundDrainCv_;
    std::deque<std::string> outboundQueue_;
    std::atomic<bool> outboundDraining_{false};
    std::unique_ptr<boost::asio::strand<boost::asio::any_io_executor>> outboundStrand_;

    // Notification routing for HTTP mode
    static thread_local std::string tlsSessionId_;
    std::function<void(const std::string&, const nlohmann::json&)> httpPublisher_;

    // Telemetry counters (FSM-integrated)
    std::atomic<uint64_t> telemetrySentBytes_{0};
    std::atomic<uint64_t> telemetryIntegrityFailures_{0};

    // File-backed prompts directory (configurable)
    std::filesystem::path promptsDir_;
#ifdef YAMS_TESTING
public:
    void testSetPromptsDir(const std::filesystem::path& p) { promptsDir_ = p; }
    void testSendResponse(const nlohmann::json& message) { sendResponse(message); }
    void testSetToolCallTimeout(std::chrono::milliseconds timeout) { toolCallTimeout_ = timeout; }
    void testSetStopDrainTimeout(std::chrono::milliseconds timeout) { stopDrainTimeout_ = timeout; }
    std::size_t testActiveRequestCount() const noexcept {
        return activeRequestCount_.load(std::memory_order_acquire);
    }
#endif

#if defined(YAMS_TESTING) && !defined(YAMS_WASI)
public:
    // Testing hooks: allow unit tests to intercept daemon client creation and
    // validate the resolved socket path and dataDir without making a real connection.
    void
    setEnsureDaemonClientHook(std::function<Result<void>(const yams::daemon::ClientConfig&)> fn) {
        testEnsureDaemonClientHook_ = std::move(fn);
    }
    void setDaemonClientSocketPathForTest(const std::filesystem::path& p) {
        daemon_client_config_.socketPath = p;
        daemon_client_shared_.reset();
        daemon_client_ = nullptr;
        yams::cli::cli_pool_reset_for_test();
    }
    void testSetDaemonClientDataDir(const std::filesystem::path& p) {
        std::lock_guard<std::mutex> lock(localServicesMutex_);
        daemon_client_config_.dataDir = p;
        daemon_client_shared_.reset();
        daemon_client_ = nullptr;
        documentService_.reset();
        appContext_ = app::services::AppContext{};
        metadataRepo_.reset();
        store_.reset();
        localMetaPool_.reset();
    }
    void testSetSuggestContextOverrides(std::vector<SuggestContextOverride> overrides) {
        testSuggestContextOverrides_ = std::move(overrides);
    }

    // Public testing interface - only available when building tests
    json testListTools() { return listTools(); }
    json testListInternalTools() {
        return internalRegistry_ ? internalRegistry_->listTools() : listTools();
    }

    boost::asio::awaitable<json> testCallToolAsync(const std::string& name, const json& arguments) {
        return callToolAsync(name, arguments);
    }

    void testShutdown() { stop(); }

    void testConfigureDaemonClient(const yams::daemon::ClientConfig& cfg) {
        daemon_client_config_ = cfg;
        daemon_client_shared_.reset();
        daemon_client_ = nullptr;
        retrieval_svc_.reset();
        ingestion_svc_.reset();
    }

    // Expose modern handle* methods for testing
    // Request types are already in the yams::mcp namespace

    // Test methods for unit testing
    boost::asio::awaitable<Result<MCPSearchResponse>>
    testHandleSearchDocuments(const MCPSearchRequest& req) {
        return handleSearchDocuments(req);
    }
    boost::asio::awaitable<Result<MCPGrepResponse>>
    testHandleGrepDocuments(const MCPGrepRequest& req) {
        return handleGrepDocuments(req);
    }
    boost::asio::awaitable<Result<MCPRetrieveDocumentResponse>>
    testHandleRetrieveDocument(const MCPRetrieveDocumentRequest& req) {
        return handleRetrieveDocument(req);
    }
    boost::asio::awaitable<Result<MCPListDocumentsResponse>>
    testHandleListDocuments(const MCPListDocumentsRequest& req) {
        return handleListDocuments(req);
    }
    boost::asio::awaitable<Result<MCPStatsResponse>>
    testHandleGetStats(const MCPStatsRequest& req) {
        return handleGetStats(req);
    }
    boost::asio::awaitable<Result<MCPSuggestContextResponse>>
    testHandleSuggestContext(const MCPSuggestContextRequest& req) {
        return handleSuggestContext(req);
    }
    boost::asio::awaitable<Result<MCPSemanticDedupeResponse>>
    testHandleSemanticDedupe(const MCPSemanticDedupeRequest& req) {
        return handleSemanticDedupe(req);
    }
    boost::asio::awaitable<Result<MCPRestoreCollectionResponse>>
    testHandleRestoreCollection(const MCPRestoreCollectionRequest& req) {
        return handleRestoreCollection(req);
    }
    boost::asio::awaitable<Result<MCPListCollectionsResponse>>
    testHandleListCollections(const MCPListCollectionsRequest& req) {
        return handleListCollections(req);
    }
    boost::asio::awaitable<Result<MCPSessionPinResponse>>
    testHandleSessionPin(const MCPSessionPinRequest& req) {
        return handleSessionPin(req);
    }
    json testReadResource(const std::string& uri) { return readResource(uri); }

    void testSetEnsureDaemonClientHook(
        std::function<Result<void>(const yams::daemon::ClientConfig&)> hook) {
        testEnsureDaemonClientHook_ = std::move(hook);
    }

    // Code-mode test helpers
    static json testResolvePrevRefs(const json& params, const json& prev) {
        return resolvePrevRefs(params, prev);
    }
    json testDescribeOp(const std::string& target) const { return describeOp(target); }
    json testDescribeAllOps() const { return describeAllOps(); }
#endif

private:
#if defined(YAMS_WASI)
    // WASI profile: only the minimal protocol surface is supported.
    // Keep these as lightweight stubs so we don't pull in the full YAMS stack.
    // NOTE: The generic handlers (listTools/listResources/...) are already declared above.
    // The WASI build provides simplified implementations in the .cpp guarded by YAMS_WASI.
    // (No additional declarations needed here.)
#endif

#if !defined(YAMS_WASI)
    enum class DaemonStatusFetchMode {
        Required,
        BestEffort,
    };

    boost::asio::awaitable<Result<std::optional<yams::daemon::StatusResponse>>>
    fetchDaemonStatus(DaemonStatusFetchMode mode);
#endif

    // Modern C++20 tool handlers (type-safe, clean)
    boost::asio::awaitable<Result<MCPSearchResponse>>
    handleSearchDocuments(const MCPSearchRequest& req);
    boost::asio::awaitable<Result<MCPGrepResponse>> handleGrepDocuments(const MCPGrepRequest& req);
    boost::asio::awaitable<Result<MCPDownloadResponse>>
    handleDownload(const MCPDownloadRequest& req);
    boost::asio::awaitable<Result<MCPDownloadJobsResponse>>
    handleDownloadJobs(const MCPDownloadJobsRequest& req);
    boost::asio::awaitable<Result<MCPStoreDocumentResponse>>
    handleStoreDocument(const MCPStoreDocumentRequest& req);
    boost::asio::awaitable<Result<MCPRetrieveDocumentResponse>>
    handleRetrieveDocument(const MCPRetrieveDocumentRequest& req);
    boost::asio::awaitable<Result<MCPListDocumentsResponse>>
    handleListDocuments(const MCPListDocumentsRequest& req);
    boost::asio::awaitable<Result<MCPFileHistoryResponse>>
    handleFileHistory(const MCPFileHistoryRequest& req);
    boost::asio::awaitable<Result<MCPDiffResponse>> handleDiff(const MCPDiffRequest& req);
    boost::asio::awaitable<Result<MCPStatsResponse>> handleGetStats(const MCPStatsRequest& req);
    boost::asio::awaitable<Result<MCPStatusResponse>> handleGetStatus(const MCPStatusRequest& req);
    boost::asio::awaitable<Result<MCPDoctorResponse>> handleDoctor(const MCPDoctorRequest& req);
    boost::asio::awaitable<Result<MCPAddDirectoryResponse>>
    handleAddDirectory(const MCPAddDirectoryRequest& req);
    boost::asio::awaitable<Result<MCPDeleteByNameResponse>>
    handleDeleteByName(const MCPDeleteByNameRequest& req);
    boost::asio::awaitable<Result<MCPUpdateMetadataResponse>>
    handleUpdateMetadata(const MCPUpdateMetadataRequest& req);
    boost::asio::awaitable<Result<MCPRestoreCollectionResponse>>
    handleRestoreCollection(const MCPRestoreCollectionRequest& req);
    boost::asio::awaitable<Result<MCPRestoreSnapshotResponse>>
    handleRestoreSnapshot(const MCPRestoreSnapshotRequest& req);
    boost::asio::awaitable<Result<MCPRestoreResponse>> handleRestore(const MCPRestoreRequest& req);
    boost::asio::awaitable<Result<MCPListCollectionsResponse>>
    handleListCollections(const MCPListCollectionsRequest& req);
    boost::asio::awaitable<Result<MCPListSnapshotsResponse>>
    handleListSnapshots(const MCPListSnapshotsRequest& req);
    boost::asio::awaitable<Result<MCPSuggestContextResponse>>
    handleSuggestContext(const MCPSuggestContextRequest& req);
    boost::asio::awaitable<Result<MCPSemanticDedupeResponse>>
    handleSemanticDedupe(const MCPSemanticDedupeRequest& req);
    boost::asio::awaitable<Result<MCPGraphResponse>> handleGraphQuery(const MCPGraphRequest& req);
    boost::asio::awaitable<Result<MCPGraphResponse>> handleKgIngest(const MCPGraphRequest& req);
    boost::asio::awaitable<Result<MCPGraphResponse>> handleKgRemove(const MCPGraphRequest& req);

    // Session start/stop (simplified surface)
    boost::asio::awaitable<Result<MCPSessionStartResponse>>
    handleSessionStart(const MCPSessionStartRequest& req);
    boost::asio::awaitable<Result<MCPSessionStopResponse>>
    handleSessionStop(const MCPSessionStopRequest& req);
    boost::asio::awaitable<Result<MCPSessionPinResponse>>
    handleSessionPin(const MCPSessionPinRequest& req);
    boost::asio::awaitable<Result<MCPSessionUnpinResponse>>
    handleSessionUnpin(const MCPSessionUnpinRequest& req);
    boost::asio::awaitable<Result<MCPSessionWatchResponse>>
    handleSessionWatch(const MCPSessionWatchRequest& req);

    // ── Code Mode composite handlers ──
    // Pipeline query: sequential read-only ops with $prev reference resolution
    boost::asio::awaitable<json> handlePipelineQuery(const json& args);
    // Batch execute: sequential write ops with optional continueOnError
    boost::asio::awaitable<json> handleBatchExecute(const json& args);
    // Session action: dispatch to session_start/stop/pin/unpin/watch
    boost::asio::awaitable<json> handleSessionAction(const json& args);

    boost::asio::awaitable<ModeRouterStepResult>
    dispatchPipelineStep(std::string op, json params, std::size_t stepIndex,
                         std::shared_ptr<json> prevResultPtr);
    static void appendExecuteAddHint(json& result, const json& args);

    // Code-mode helpers
    static json resolvePrevRefs(const json& params, const json& prev);
    json describeOp(const std::string& target) const;
    json describeAllOps() const;

#if !defined(YAMS_WASI)
    struct LocalServicesSnapshot {
        std::shared_ptr<api::IContentStore> store;
        std::shared_ptr<metadata::MetadataRepository> metadataRepo;
        app::services::AppContext appContext;

        [[nodiscard]] bool ready() const noexcept {
            return store != nullptr && metadataRepo != nullptr;
        }
    };

    // Lazily initialize local store_/metadataRepo_/appContext_ from resolved dataDir on first
    // local-service call (restore, session pin/unpin, batch update, yams://recent, yams://stats).
    // Returns a value snapshot copied under localServicesMutex_ so concurrent handlers never
    // race on member fields.
    LocalServicesSnapshot ensureLocalServicesInitialized();
    LocalServicesSnapshot ensureLocalServicesInitializedLocked();
    std::shared_ptr<app::services::IDocumentService> ensureLocalDocumentService();

    // Core services — localMetaPool_ MUST be declared before store_, metadataRepo_, appContext_,
    // and documentService_ so C++ reverse-order destruction tears down MetadataRepository (which
    // holds a non-owning ConnectionPool&) before the pool itself.
    std::mutex localServicesMutex_;
    std::shared_ptr<yams::metadata::ConnectionPool> localMetaPool_;
    std::shared_ptr<api::IContentStore> store_;
    std::shared_ptr<metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<search::SearchEngine> searchEngine_;

    // App context and services for business logic
    app::services::AppContext appContext_;
    std::shared_ptr<app::services::ISearchService> searchService_;
    std::shared_ptr<app::services::IGrepService> grepService_;
    std::shared_ptr<app::services::IDocumentService> documentService_;
    std::shared_ptr<app::services::IDownloadService> downloadService_;
    std::shared_ptr<app::services::IIndexingService> indexingService_;
    std::shared_ptr<app::services::IStatsService> statsService_;
#endif

    std::atomic<bool> initialized_{false};
    // Server info
    struct {
        std::string name = "yams-mcp";
        std::string version = YAMS_VERSION_STRING;
    } serverInfo_;

    // Instance ID: unique per MCP connection / server lifetime
    std::string instanceId_;

    // Client info (set during initialize)
    ClientInfo clientInfo_;

    // Negotiated protocol version (set during initialize)
    std::string negotiatedProtocolVersion_{"2025-06-18"};

public:
    // Process a single JSON-RPC message. For requests (with id), returns a JSON-RPC response.
    // For notifications (no id), returns an error for no response expected.
    MessageResult processMessage(const json& message);
};

struct OversizedResponseTrimResult {
    bool trimmed{false};
    std::string serialized;
};

// Pure helper: trims an oversized JSON-RPC response object to fit within maxPayloadBytes
// without turning structured/text tool results into -32603 internal errors.
OversizedResponseTrimResult trimOversizedResponse(nlohmann::json message,
                                                  std::size_t maxPayloadBytes);

} // namespace yams::mcp
