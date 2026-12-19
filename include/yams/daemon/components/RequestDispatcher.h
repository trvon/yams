#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <yams/daemon/components/test_hooks.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::daemon {

class IDaemonLifecycle;
class ServiceManager;
class AdaptiveConcurrencyLimiter;
class AdmissionWaitQueue;
struct StateComponent;

} // namespace yams::daemon

namespace yams::metadata {
class IMetadataRepository;
class MetadataRepository;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::api {
class IContentStore;
}

namespace yams::daemon {

// Forward declare trait template for friend declaration
template <typename T> struct RequestHandlerTraits;

class RequestDispatcher {
public:
    class AdmissionGuard {
    public:
        AdmissionGuard() = default;
        explicit AdmissionGuard(std::atomic<uint64_t>* counter,
                                std::shared_ptr<AdmissionWaitQueue> waitQueue = nullptr);
        ~AdmissionGuard();
        AdmissionGuard(const AdmissionGuard&) = delete;
        AdmissionGuard& operator=(const AdmissionGuard&) = delete;
        AdmissionGuard(AdmissionGuard&& other) noexcept;
        AdmissionGuard& operator=(AdmissionGuard&& other) noexcept;
        explicit operator bool() const { return counter_ != nullptr; }

    private:
        void release();
        void move_from(AdmissionGuard&& other) noexcept;

        std::atomic<uint64_t>* counter_{nullptr};
        std::shared_ptr<AdmissionWaitQueue> waitQueue_;
    };

    class SearchAdmissionGuard {
    public:
        SearchAdmissionGuard() = default;
        SearchAdmissionGuard(ServiceManager* serviceManager, bool started,
                             std::shared_ptr<AdmissionWaitQueue> waitQueue = nullptr);
        ~SearchAdmissionGuard();
        SearchAdmissionGuard(const SearchAdmissionGuard&) = delete;
        SearchAdmissionGuard& operator=(const SearchAdmissionGuard&) = delete;
        SearchAdmissionGuard(SearchAdmissionGuard&& other) noexcept;
        SearchAdmissionGuard& operator=(SearchAdmissionGuard&& other) noexcept;
        explicit operator bool() const { return started_; }

    private:
        void release();
        void move_from(SearchAdmissionGuard&& other) noexcept;

        ServiceManager* serviceManager_{nullptr};
        bool started_{false};
        std::shared_ptr<AdmissionWaitQueue> waitQueue_;
    };

    RequestDispatcher(IDaemonLifecycle* lifecycle, ServiceManager* serviceManager,
                      StateComponent* state);
    // Overload with metrics component for centralized status rendering
    RequestDispatcher(IDaemonLifecycle* lifecycle, ServiceManager* serviceManager,
                      StateComponent* state, class DaemonMetrics* metrics);
    ~RequestDispatcher();

    // Wake and cancel any parked reactive list waiters (e.g. during daemon shutdown).
    // Returns true if all active wait calls drained within timeout, false if any remain active.
    bool cancelPendingWaits(std::chrono::milliseconds timeout = std::chrono::seconds(2));
    // Current count of active parked reactive list waiters (for diagnostics & tests).
    std::size_t activeListWaiterCount() const;

    boost::asio::awaitable<Response> dispatch(const Request& req);
    // Expose worker executor so SocketServer can pass it into RequestHandler config
    boost::asio::any_io_executor getWorkerExecutor() const;
    boost::asio::any_io_executor getCliExecutor() const;
    boost::asio::any_io_executor getSearchExecutor() const;
    std::function<void(bool)> getWorkerJobSignal() const;
    // Optional accessor, used internally or by tests
    ServiceManager* getServiceManager() const;
#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    YAMS_DAEMON_TEST_HOOK static void __test_forceRestoreWriteFailureOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_setListInflightRequests(uint32_t value);
    YAMS_DAEMON_TEST_HOOK static void __test_forceListExceptionOnce(const std::string& message);
    YAMS_DAEMON_TEST_HOOK static void __test_forceListUnknownExceptionOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceCatMissingDocumentOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceCatMissingContentOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceCatNativeMissingDocumentOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceCatNativeMissingContentOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceDocumentsHashFailureOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_setDocumentsEnqueueFailuresBeforeSuccess(int count);
    YAMS_DAEMON_TEST_HOOK static void __test_resetDownloadJobs();
    YAMS_DAEMON_TEST_HOOK static void __test_forgetDownloadJobsCache();
    YAMS_DAEMON_TEST_HOOK static void __test_seedDownloadJob(const DownloadResponse& response);
    YAMS_DAEMON_TEST_HOOK static void __test_forceGetResponseDocumentsVectorOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceGetEmptyResultOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceDownloadServiceUnavailableOnce();
    YAMS_DAEMON_TEST_HOOK static void __test_forceDownloadServiceSuccessOnce();
    YAMS_DAEMON_TEST_HOOK static void
    __test_forceDownloadServiceFailureOnce(const std::string& message);
    YAMS_DAEMON_TEST_HOOK static void __test_resetDownloadServiceRequestCapture();
    YAMS_DAEMON_TEST_HOOK static std::optional<bool> __test_lastDownloadServiceFollowRedirects();
#endif

    // PBI-008-11: Session prepare (warming) options and entrypoint
    struct PrepareSessionOptions {
        std::string sessionName;
        int maxCores{-1};
        int maxMemoryGb{-1};
        long maxTimeMs{-1};
        bool aggressive{false};
        std::size_t limit{200};
        std::size_t snippetLen{160};
    };

    // Best-effort synchronous prepare that delegates to ISessionService
    // Returns number of warmed documents or negative on error
    int prepareSession(const PrepareSessionOptions& opts);

private:
    template <typename T> friend struct RequestHandlerTraits;

    // One handler for each request type
    boost::asio::awaitable<Response> handleStatusRequest(const StatusRequest& req);
    boost::asio::awaitable<Response> handleShutdownRequest(const ShutdownRequest& req);
    boost::asio::awaitable<Response> handleCancelRequest(const CancelRequest& req);
    boost::asio::awaitable<Response> handleSearchRequest(const SearchRequest& req);
    boost::asio::awaitable<Response> handleGetRequest(const GetRequest& req);
    boost::asio::awaitable<Response> handleGetInitRequest(const GetInitRequest& req);
    boost::asio::awaitable<Response> handleGetChunkRequest(const GetChunkRequest& req);
    boost::asio::awaitable<Response> handleGetEndRequest(const GetEndRequest& req);
    boost::asio::awaitable<Response> handleCatRequest(const CatRequest& req);
    boost::asio::awaitable<Response> handleAddDocumentRequest(const AddDocumentRequest& req);
    boost::asio::awaitable<Response> handleListRequest(const ListRequest& req);
    boost::asio::awaitable<Response> handleDeleteRequest(const DeleteRequest& req);
    boost::asio::awaitable<Response> handleUnlinkPathRequest(const UnlinkPathRequest& req);
    boost::asio::awaitable<Response> handleGetStatsRequest(const GetStatsRequest& req);
    boost::asio::awaitable<Response> handlePingRequest(const PingRequest& req);
    boost::asio::awaitable<Response> handleUpdateDocumentRequest(const UpdateDocumentRequest& req);
    boost::asio::awaitable<Response> handleGrepRequest(const GrepRequest& req);
    boost::asio::awaitable<Response> handleDownloadRequest(const DownloadRequest& req);
    boost::asio::awaitable<Response> handleDownloadStatusRequest(const DownloadStatusRequest& req);
    boost::asio::awaitable<Response>
    handleCancelDownloadJobRequest(const CancelDownloadJobRequest& req);
    boost::asio::awaitable<Response>
    handleListDownloadJobsRequest(const ListDownloadJobsRequest& req);
    boost::asio::awaitable<Response> handlePrepareSessionRequest(const PrepareSessionRequest& req);

    // Session management handlers
    boost::asio::awaitable<Response> handleUseSessionRequest(const UseSessionRequest& req);

    // File history handler (PBI-043)
    boost::asio::awaitable<Response> handleFileHistoryRequest(const FileHistoryRequest& req);

    // Prune handler (PBI-062)
    boost::asio::awaitable<Response> handlePruneRequest(const PruneRequest& req);

    // Snapshot handlers (PBI-066) - collections use generic metadata query
    boost::asio::awaitable<Response> handleListSnapshotsRequest(const ListSnapshotsRequest& req);
    boost::asio::awaitable<Response>
    handleRestoreCollectionRequest(const RestoreCollectionRequest& req);
    boost::asio::awaitable<Response>
    handleRestoreSnapshotRequest(const RestoreSnapshotRequest& req);

    // Plugin management handlers
    boost::asio::awaitable<Response> handlePluginScanRequest(const PluginScanRequest& req);
    boost::asio::awaitable<Response> handlePluginLoadRequest(const PluginLoadRequest& req);
    boost::asio::awaitable<Response>
    handlePluginUnloadRequest(const PluginUnloadRequest& req) const;
    boost::asio::awaitable<Response>
    handlePluginTrustListRequest(const PluginTrustListRequest& req) const;
    boost::asio::awaitable<Response>
    handlePluginTrustAddRequest(const PluginTrustAddRequest& req) const;
    boost::asio::awaitable<Response>
    handlePluginTrustRemoveRequest(const PluginTrustRemoveRequest& req) const;

    // Embedding/model provider handlers
    boost::asio::awaitable<Response>
    handleGenerateEmbeddingRequest(const GenerateEmbeddingRequest& req);
    boost::asio::awaitable<Response> handleBatchEmbeddingRequest(const BatchEmbeddingRequest& req);
    boost::asio::awaitable<Response> handleEmbedDocumentsRequest(const EmbedDocumentsRequest& req);
    boost::asio::awaitable<Response> handleLoadModelRequest(const LoadModelRequest& req);
    boost::asio::awaitable<Response> handleUnloadModelRequest(const UnloadModelRequest& req);
    boost::asio::awaitable<Response> handleModelStatusRequest(const ModelStatusRequest& req);

    // Graph query handlers (PBI-009)
    boost::asio::awaitable<Response> handleGraphQueryRequest(const GraphQueryRequest& req);
    boost::asio::awaitable<Response> handleGraphExploreRequest(const GraphExploreRequest& req);
    boost::asio::awaitable<Response>
    handleGraphSymbolLookupRequest(const GraphSymbolLookupRequest& req);
    boost::asio::awaitable<Response> handleGraphTraceRequest(const GraphTraceRequest& req);
    // PBI-093: Helper for listByType mode
    boost::asio::awaitable<Response>
    handleGraphQueryListByType(const GraphQueryRequest& req,
                               yams::metadata::KnowledgeGraphStore* kgStore);
    boost::asio::awaitable<Response>
    handleGraphQueryIsolatedMode(const GraphQueryRequest& req,
                                 yams::metadata::KnowledgeGraphStore* kgStore);
    // yams-66h: Helper for listTypes mode
    boost::asio::awaitable<Response>
    handleGraphQueryListTypes(const GraphQueryRequest& req,
                              yams::metadata::KnowledgeGraphStore* kgStore);
    // yams-kt5t: Helper for listRelations mode (relation type statistics)
    boost::asio::awaitable<Response>
    handleGraphQueryListRelations(const GraphQueryRequest& req,
                                  yams::metadata::KnowledgeGraphStore* kgStore);
    // yams-kt5t: Helper for search mode (search nodes by label pattern)
    boost::asio::awaitable<Response>
    handleGraphQuerySearchMode(const GraphQueryRequest& req,
                               yams::metadata::KnowledgeGraphStore* kgStore);

    // Graph maintenance handlers (PBI-009 Phase 4.3)
    boost::asio::awaitable<Response> handleGraphRepairRequest(const GraphRepairRequest& req);
    boost::asio::awaitable<Response> handleGraphValidateRequest(const GraphValidateRequest& req);

    // KG ingest handler (PBI-093 Phase 2)
    boost::asio::awaitable<Response> handleKgIngestRequest(const KgIngestRequest& req);
    boost::asio::awaitable<Response> handleKgRemoveRequest(const KgRemoveRequest& req);
    boost::asio::awaitable<Response> handleGraphLinkRequest(const GraphLinkRequest& req);
    boost::asio::awaitable<Response> handleGraphUnlinkRequest(const GraphUnlinkRequest& req);

    // Generic metadata value counts handler (MCP client mode)
    boost::asio::awaitable<Response>
    handleMetadataValueCountsRequest(const MetadataValueCountsRequest& req);

    // Memory-sync control is deliberately daemon-owned: calls do not construct
    // standalone services or force a reconciliation cycle.
    boost::asio::awaitable<Response> handleMemorySyncRequest(const MemorySyncRequest& req);

    boost::asio::awaitable<AdmissionGuard>
    acquireBoundedAdmission(std::atomic<uint64_t>& activeCounter,
                            std::atomic<uint64_t>& rejectedCounter, uint32_t limit,
                            uint32_t maxWaitMs, std::atomic<uint64_t>* testOverride = nullptr,
                            std::shared_ptr<AdmissionWaitQueue> waitQueue = nullptr);
    boost::asio::awaitable<SearchAdmissionGuard> acquireSearchAdmission(uint32_t concurrencyCap);
    void recordRejected(std::atomic<uint64_t>& counter);
    uint32_t effectiveSearchConcurrencyLimit() const;
    uint32_t effectiveListConcurrencyLimit() const;
    uint32_t effectiveGrepConcurrencyLimit() const;
    void recordSearchLatencySample(uint64_t rttUs, uint32_t inFlight, bool contention = false);
    void recordListLatencySample(uint64_t rttUs, uint32_t inFlight, bool contention = false);
    void recordGrepLatencySample(uint64_t rttUs, uint32_t inFlight, bool contention = false);

    struct ListWaitHub;
    enum class ListWaitOutcome { Changed, TimedOut, ShuttingDown, Busy, Canceled };

    IDaemonLifecycle* lifecycle_;
    ServiceManager* serviceManager_;
    StateComponent* state_;
    class DaemonMetrics* metrics_{nullptr};
    uint64_t etagEpoch_{0};
    std::shared_ptr<ListWaitHub> listWaitHub_;
    std::shared_ptr<AdmissionWaitQueue> searchWaitQueue_;
    std::shared_ptr<AdmissionWaitQueue> listWaitQueue_;
    std::shared_ptr<AdmissionWaitQueue> grepWaitQueue_;
    std::shared_ptr<AdaptiveConcurrencyLimiter> searchLimiter_;
    std::shared_ptr<AdaptiveConcurrencyLimiter> listLimiter_;
    std::shared_ptr<AdaptiveConcurrencyLimiter> grepLimiter_;

    boost::asio::awaitable<ListWaitOutcome>
    waitForListChange(const std::shared_ptr<metadata::IMetadataRepository>& metaRepo,
                      uint64_t baselineSeq, uint32_t waitTimeoutMs,
                      const std::shared_ptr<RequestContext>& requestContext);
    std::string formatListEtag(uint64_t seq, const ListRequest& req) const;
    static bool listRequestHasRelativeTimeFilter(const ListRequest& req);
    static uint64_t hashListRequestFilters(const ListRequest& req);
};

} // namespace yams::daemon
