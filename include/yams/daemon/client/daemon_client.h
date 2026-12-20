#pragma once

#include <filesystem>
#include <yams/core/types.h>
#include <yams/daemon/client/client_config.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/ipc/response_of.hpp>

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>

namespace yams::daemon {

class IClientTransport;

class DaemonClient {
public:
    explicit DaemonClient(const ClientConfig& config = {});
    ~DaemonClient();

    // Non-copyable but movable
    DaemonClient(const DaemonClient&) = delete;
    DaemonClient& operator=(const DaemonClient&) = delete;
    DaemonClient(DaemonClient&&) noexcept;
    DaemonClient& operator=(DaemonClient&&) noexcept;

    // Connection management
    boost::asio::awaitable<Result<void>> connect();
    void disconnect();
    bool isConnected() const;

    // Set custom timeouts
    void setHeaderTimeout(std::chrono::milliseconds timeout);

    void setBodyTimeout(std::chrono::milliseconds timeout);

    // High-level request methods
    boost::asio::awaitable<Result<SearchResponse>> search(const SearchRequest& req);
    boost::asio::awaitable<Result<GetResponse>> get(const GetRequest& req);
    boost::asio::awaitable<Result<GetInitResponse>> getInit(const GetInitRequest& req);
    boost::asio::awaitable<Result<GetChunkResponse>> getChunk(const GetChunkRequest& req);
    boost::asio::awaitable<Result<SuccessResponse>> getEnd(const GetEndRequest& req);
    boost::asio::awaitable<Result<ListResponse>> list(const ListRequest& req);
    boost::asio::awaitable<Result<GrepResponse>> grep(const GrepRequest& req);
    boost::asio::awaitable<Result<FileHistoryResponse>> fileHistory(const FileHistoryRequest& req);

    // Snapshot operations (PBI-066) - collections use generic metadata query
    boost::asio::awaitable<Result<ListSnapshotsResponse>>
    listSnapshots(const ListSnapshotsRequest& req);
    boost::asio::awaitable<Result<RestoreSnapshotResponse>>
    restoreSnapshot(const RestoreSnapshotRequest& req);

    // Graph maintenance operations (PBI-009)
    boost::asio::awaitable<Result<GraphRepairResponse>> graphRepair(const GraphRepairRequest& req);
    boost::asio::awaitable<Result<GraphValidateResponse>>
    graphValidate(const GraphValidateRequest& req);

    // Streaming path for AddDocument (header-first, final-only chunk)
    boost::asio::awaitable<Result<AddDocumentResponse>>
    streamingAddDocument(const AddDocumentRequest& req);
    boost::asio::awaitable<Result<GetStatsResponse>> getStats(const GetStatsRequest& req);
    boost::asio::awaitable<Result<UpdateDocumentResponse>>
    updateDocument(const UpdateDocumentRequest& req);
    boost::asio::awaitable<Result<DownloadResponse>>
    downloadStatus(const DownloadStatusRequest& req);
    boost::asio::awaitable<Result<DownloadResponse>>
    cancelDownloadJob(const CancelDownloadJobRequest& req);
    boost::asio::awaitable<Result<ListDownloadJobsResponse>>
    listDownloadJobs(const ListDownloadJobsRequest& req);
    boost::asio::awaitable<Result<PrepareSessionResponse>>
    prepareSession(const PrepareSessionRequest& req);

    // High-level streaming helpers
    boost::asio::awaitable<Result<void>> getToStdout(const GetInitRequest& req);

    // Streaming grep helper method
    boost::asio::awaitable<Result<GrepResponse>> streamingGrep(const GrepRequest& req);

    boost::asio::awaitable<Result<void>> getToFile(const GetInitRequest& req,
                                                   const std::filesystem::path& outputPath);
    boost::asio::awaitable<Result<CatResponse>> cat(const CatRequest& req);
    boost::asio::awaitable<Result<DeleteResponse>> remove(const DeleteRequest& req);
    // Exact location retirement. Never fall back to the legacy hash-delete operation.
    boost::asio::awaitable<Result<DeleteResponse>> unlinkPath(const UnlinkPathRequest& req);
    // Returns a lightweight snapshot; does not request detailed (no heavy scans)
    boost::asio::awaitable<Result<StatusResponse>> status(bool detailed = false);
    boost::asio::awaitable<Result<void>> shutdown(bool graceful = true);
    boost::asio::awaitable<Result<void>> ping();

    // Embedding request methods
    boost::asio::awaitable<Result<EmbeddingResponse>>
    generateEmbedding(const GenerateEmbeddingRequest& req);
    boost::asio::awaitable<Result<BatchEmbeddingResponse>>
    generateBatchEmbeddings(const BatchEmbeddingRequest& req);
    // Streaming progress variants (emit EmbeddingEvent progress, return final response)
    boost::asio::awaitable<Result<BatchEmbeddingResponse>>
    streamingBatchEmbeddings(const BatchEmbeddingRequest& req);
    boost::asio::awaitable<Result<EmbedDocumentsResponse>>
    streamingEmbedDocuments(const EmbedDocumentsRequest& req);
    // Unified call overload for embeddings: uses streaming under the hood
    boost::asio::awaitable<Result<EmbedDocumentsResponse>> call(const EmbedDocumentsRequest& req);

    // Collect progress events for embeddings (no stdout printing)
    boost::asio::awaitable<Result<std::vector<EmbeddingEvent>>>
    callEvents(const EmbedDocumentsRequest& req);

    // Repair: streaming call that collects RepairEvent progress + final RepairResponse
    boost::asio::awaitable<Result<RepairResponse>>
    callRepair(const RepairRequest& req, std::function<void(const RepairEvent&)> onEvent = nullptr,
               std::function<void()> onActivity = nullptr);

    boost::asio::awaitable<Result<ModelLoadResponse>> loadModel(const LoadModelRequest& req);
    boost::asio::awaitable<Result<SuccessResponse>> unloadModel(const UnloadModelRequest& req);
    boost::asio::awaitable<Result<ModelStatusResponse>>
    getModelStatus(const ModelStatusRequest& req);

    // Chunked response handling
    struct ChunkedResponseHandler {
        // Called when header is received
        virtual void onHeaderReceived(const Response&) {}

        // Called for each chunk
        virtual bool onChunkReceived(const Response&, bool) { return true; }

        // Called on error
        virtual void onError(const Error&) {}

        // Called when completed
        virtual void onComplete() {}

        virtual ~ChunkedResponseHandler() = default;
    };

    // Streaming response handlers
    // Streaming search with progressive output
    class StreamingSearchHandler : public ChunkedResponseHandler {
    public:
        explicit StreamingSearchHandler(bool /*pathsOnly*/ = false, size_t limit = 0)
            : limit_(limit), count_(0) {}

        void onHeaderReceived(const Response& headerResponse) override;
        bool onChunkReceived(const Response& chunkResponse, bool isLastChunk) override;
        void onError(const Error& error) override;
        void onComplete() override;

        // Get accumulated results
        Result<SearchResponse> getResults() const;

    private:
        size_t limit_ = 0;
        size_t count_ = 0;
        std::vector<SearchResult> results_;
        std::optional<Error> error_;
        std::chrono::milliseconds elapsed_{0};
        size_t totalCount_ = 0;
        std::string queryInfo_;
        std::map<std::string, std::string> searchStats_;
    };

    // Streaming response handlers for list command
    class StreamingListHandler : public ChunkedResponseHandler {
    public:
        explicit StreamingListHandler(bool pathsOnly = false, size_t limit = 0)
            : pathsOnly_(pathsOnly), limit_(limit), count_(0) {}
        void onHeaderReceived(const Response& headerResponse) override;
        bool onChunkReceived(const Response& chunkResponse, bool isLastChunk) override;
        void onError(const Error& error) override;
        void onComplete() override;

        // Get accumulated results
        Result<ListResponse> getResults() const;

    private:
        bool pathsOnly_ = false;
        size_t limit_ = 0;
        size_t count_ = 0;
        std::vector<ListEntry> items_;
        std::optional<Error> error_;
        uint64_t totalCount_ = 0;
        std::string queryInfo_;
        std::map<std::string, std::string> listStats_;
        uint64_t changeSeq_ = 0;
        std::string etag_;
        bool unchanged_ = false;
        bool timedOut_ = false;
    };

    // Streaming response handler for grep
    class StreamingGrepHandler : public ChunkedResponseHandler {
    public:
        explicit StreamingGrepHandler(bool pathsOnly = false, size_t perFileMax = 0)
            : pathsOnly_(pathsOnly), perFileMax_(perFileMax) {}

        void onHeaderReceived(const Response& headerResponse) override;
        bool onChunkReceived(const Response& chunkResponse, bool isLastChunk) override;
        void onError(const Error& error) override;
        void onComplete() override;

        Result<GrepResponse> getResults() const;

    private:
        bool pathsOnly_ = false;
        size_t perFileMax_ = 0; // If non-zero, stop after N matches per file
        std::vector<GrepMatch> matches_;
        std::optional<Error> error_;
        size_t totalMatches_ = 0;
        size_t filesSearched_ = 0;
        size_t regexMatches_ = 0;
        size_t semanticMatches_ = 0;
        int64_t executionTimeMs_ = 0;
        std::string queryInfo_;
        std::map<std::string, std::string> searchStats_;
        std::vector<std::string> filesWith_;
        std::vector<std::string> filesWithout_;
        std::vector<std::string> pathsOnlyResults_;
        // Track counts per file to enforce perFileMax_
        std::unordered_map<std::string, size_t> perFileCount_;
    };

    // Streaming search helper method
    boost::asio::awaitable<Result<SearchResponse>> unarySearch(const SearchRequest& req);
    boost::asio::awaitable<Result<SearchResponse>> streamingSearch(const SearchRequest& req);

    // Streaming list helper method
    boost::asio::awaitable<Result<ListResponse>> streamingList(const ListRequest& req);

    // Public method to allow generic request sending by helpers
    boost::asio::awaitable<Result<Response>> executeRequest(const Request& req);

    // Generic typed call (templated) – returns ResponseOfT<Req>
    template <class Req> boost::asio::awaitable<Result<ResponseOfT<Req>>> call(const Req& req);

    // Check if daemon is running (without connecting)
    static bool isDaemonRunning(const std::filesystem::path& socketPath = {});

    // Start daemon if not running
    static Result<void> startDaemon(const ClientConfig& config = {});

    // Path resolution helper (matches daemon's path resolution)
    // Config-first path resolution: prefer env/config, then fall back to defaults
    static std::filesystem::path resolveSocketPathConfigFirst();

    // Set whether to use streaming for all operations
    void setStreamingEnabled(bool enabled);

private:
    // Internal implementation
    class Impl;
    std::shared_ptr<Impl> pImpl;
    ClientConfig config_;

    // Generic request sending
    boost::asio::awaitable<Result<Response>> sendRequest(const Request& req);
    boost::asio::awaitable<Result<Response>> sendRequest(Request&& req);

    // Send request with chunked response handling
    boost::asio::awaitable<Result<void>>
    sendRequestStreaming(const Request& req, std::shared_ptr<ChunkedResponseHandler> handler);

    // Auto-start daemon if configured and not running
    Result<void> autoStartDaemonIfNeeded();

    // Legacy POSIX helpers removed; AsioTransportAdapter handles framing.
};

// Explicit template declarations for DaemonClient::call<Req> (instantiated once in
// src/daemon/client/daemon_client_calls.cpp) to avoid emitting 53-alt Request and 48-alt
// Response std::variant visitation tables in every CLI/MCP/service TU.
#define YAMS_DECLARE_DAEMON_CLIENT_CALL(ReqType)                                                   \
    extern template boost::asio::awaitable<Result<ResponseOfT<ReqType>>>                           \
    DaemonClient::call<ReqType>(const ReqType&)

YAMS_DECLARE_DAEMON_CLIENT_CALL(SearchRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GetRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GetInitRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GetChunkRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GetEndRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(DeleteRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(UnlinkPathRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(ListRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(StatusRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PingRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GenerateEmbeddingRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(BatchEmbeddingRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(LoadModelRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(UnloadModelRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(ModelStatusRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(AddDocumentRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GrepRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(FileHistoryRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(UpdateDocumentRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(DownloadRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(DownloadStatusRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(CancelDownloadJobRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(ListDownloadJobsRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GetStatsRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PrepareSessionRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(EmbedDocumentsRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginScanRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginLoadRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginUnloadRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginTrustListRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginTrustAddRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PluginTrustRemoveRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(PruneRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(ListSnapshotsRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(RestoreCollectionRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(RestoreSnapshotRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphRepairRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphValidateRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphQueryRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphExploreRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphSymbolLookupRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphTraceRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(KgIngestRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(KgRemoveRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphLinkRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(GraphUnlinkRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(CatRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(MetadataValueCountsRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(MemorySyncRequest);
YAMS_DECLARE_DAEMON_CLIENT_CALL(RepairRequest);

#undef YAMS_DECLARE_DAEMON_CLIENT_CALL

} // namespace yams::daemon
