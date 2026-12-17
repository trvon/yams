#include <yams/daemon/ipc/ipc_protocol.h>

#include <array>

namespace yams::daemon {

// Trait to map request/response types to MessageType
template <typename T> struct MessageTypeTraits {};

// Request type mappings
template <> struct MessageTypeTraits<SearchRequest> {
    static constexpr MessageType value = MessageType::SearchRequest;
    static constexpr const char* name = "Search";
};
template <> struct MessageTypeTraits<GetRequest> {
    static constexpr MessageType value = MessageType::GetRequest;
    static constexpr const char* name = "Get";
};
template <> struct MessageTypeTraits<GetInitRequest> {
    static constexpr MessageType value = MessageType::GetInitRequest;
    static constexpr const char* name = "GetInit";
};
template <> struct MessageTypeTraits<GetChunkRequest> {
    static constexpr MessageType value = MessageType::GetChunkRequest;
    static constexpr const char* name = "GetChunk";
};
template <> struct MessageTypeTraits<GetEndRequest> {
    static constexpr MessageType value = MessageType::GetEndRequest;
    static constexpr const char* name = "GetEnd";
};
template <> struct MessageTypeTraits<DeleteRequest> {
    static constexpr MessageType value = MessageType::DeleteRequest;
    static constexpr const char* name = "Delete";
};
template <> struct MessageTypeTraits<UnlinkPathRequest> {
    static constexpr MessageType value = MessageType::UnlinkPathRequest;
    static constexpr const char* name = "UnlinkPath";
};
template <> struct MessageTypeTraits<KgRemoveRequest> {
    static constexpr MessageType value = MessageType::KgRemoveRequest;
    static constexpr const char* name = "KgRemove";
};
template <> struct MessageTypeTraits<GraphLinkRequest> {
    static constexpr MessageType value = MessageType::GraphLinkRequest;
    static constexpr const char* name = "GraphLink";
};
template <> struct MessageTypeTraits<GraphUnlinkRequest> {
    static constexpr MessageType value = MessageType::GraphUnlinkRequest;
    static constexpr const char* name = "GraphUnlink";
};
template <> struct MessageTypeTraits<ListRequest> {
    static constexpr MessageType value = MessageType::ListRequest;
    static constexpr const char* name = "List";
};
template <> struct MessageTypeTraits<ShutdownRequest> {
    static constexpr MessageType value = MessageType::ShutdownRequest;
    static constexpr const char* name = "Shutdown";
};
template <> struct MessageTypeTraits<StatusRequest> {
    static constexpr MessageType value = MessageType::StatusRequest;
    static constexpr const char* name = "Status";
};
template <> struct MessageTypeTraits<PingRequest> {
    static constexpr MessageType value = MessageType::PingRequest;
    static constexpr const char* name = "Ping";
};
template <> struct MessageTypeTraits<GenerateEmbeddingRequest> {
    static constexpr MessageType value = MessageType::GenerateEmbeddingRequest;
    static constexpr const char* name = "GenerateEmbedding";
};
template <> struct MessageTypeTraits<BatchEmbeddingRequest> {
    static constexpr MessageType value = MessageType::BatchEmbeddingRequest;
    static constexpr const char* name = "BatchEmbedding";
};
template <> struct MessageTypeTraits<LoadModelRequest> {
    static constexpr MessageType value = MessageType::LoadModelRequest;
    static constexpr const char* name = "LoadModel";
};
template <> struct MessageTypeTraits<UnloadModelRequest> {
    static constexpr MessageType value = MessageType::UnloadModelRequest;
    static constexpr const char* name = "UnloadModel";
};
template <> struct MessageTypeTraits<ModelStatusRequest> {
    static constexpr MessageType value = MessageType::ModelStatusRequest;
    static constexpr const char* name = "ModelStatus";
};
template <> struct MessageTypeTraits<AddDocumentRequest> {
    static constexpr MessageType value = MessageType::AddDocumentRequest;
    static constexpr const char* name = "AddDocument";
};
template <> struct MessageTypeTraits<GrepRequest> {
    static constexpr MessageType value = MessageType::GrepRequest;
    static constexpr const char* name = "Grep";
};
template <> struct MessageTypeTraits<UpdateDocumentRequest> {
    static constexpr MessageType value = MessageType::UpdateDocumentRequest;
    static constexpr const char* name = "UpdateDocument";
};
template <> struct MessageTypeTraits<DownloadRequest> {
    static constexpr MessageType value = MessageType::DownloadRequest;
    static constexpr const char* name = "Download";
};
template <> struct MessageTypeTraits<DownloadStatusRequest> {
    static constexpr MessageType value = MessageType::DownloadStatusRequest;
    static constexpr const char* name = "DownloadStatus";
};
template <> struct MessageTypeTraits<CancelDownloadJobRequest> {
    static constexpr MessageType value = MessageType::CancelDownloadJobRequest;
    static constexpr const char* name = "CancelDownloadJob";
};
template <> struct MessageTypeTraits<ListDownloadJobsRequest> {
    static constexpr MessageType value = MessageType::ListDownloadJobsRequest;
    static constexpr const char* name = "ListDownloadJobs";
};
template <> struct MessageTypeTraits<GetStatsRequest> {
    static constexpr MessageType value = MessageType::GetStatsRequest;
    static constexpr const char* name = "GetStats";
};
template <> struct MessageTypeTraits<CancelRequest> {
    static constexpr MessageType value = MessageType::CancelRequest;
    static constexpr const char* name = "Cancel";
};
template <> struct MessageTypeTraits<EmbedDocumentsRequest> {
    static constexpr MessageType value = MessageType::EmbedDocumentsRequest;
    static constexpr const char* name = "EmbedDocuments";
};
template <> struct MessageTypeTraits<CatRequest> {
    static constexpr MessageType value = MessageType::CatRequest;
    static constexpr const char* name = "Cat";
};
template <> struct MessageTypeTraits<UseSessionRequest> {
    static constexpr MessageType value = MessageType::UseSessionRequest;
    static constexpr const char* name = "UseSession";
};
template <> struct MessageTypeTraits<FileHistoryRequest> {
    static constexpr MessageType value = MessageType::FileHistoryRequest;
    static constexpr const char* name = "FileHistory";
};
template <> struct MessageTypeTraits<PruneRequest> {
    static constexpr MessageType value = MessageType::PruneRequest;
    static constexpr const char* name = "Prune";
};
template <> struct MessageTypeTraits<PrepareSessionRequest> {
    static constexpr MessageType value = MessageType::PrepareSessionRequest;
    static constexpr const char* name = "PrepareSession";
};
// ListCollectionsRequest removed - use getMetadataValueCounts(["collection"], {})
template <> struct MessageTypeTraits<ListSnapshotsRequest> {
    static constexpr MessageType value = MessageType::ListSnapshotsRequest;
    static constexpr const char* name = "ListSnapshots";
};
template <> struct MessageTypeTraits<RestoreCollectionRequest> {
    static constexpr MessageType value = MessageType::RestoreCollectionRequest;
    static constexpr const char* name = "RestoreCollection";
};
template <> struct MessageTypeTraits<RestoreSnapshotRequest> {
    static constexpr MessageType value = MessageType::RestoreSnapshotRequest;
    static constexpr const char* name = "RestoreSnapshot";
};
template <> struct MessageTypeTraits<PluginScanRequest> {
    static constexpr MessageType value = MessageType::PluginScanRequest;
    static constexpr const char* name = "PluginScan";
};
template <> struct MessageTypeTraits<PluginLoadRequest> {
    static constexpr MessageType value = MessageType::PluginLoadRequest;
    static constexpr const char* name = "PluginLoad";
};
template <> struct MessageTypeTraits<PluginUnloadRequest> {
    static constexpr MessageType value = MessageType::PluginUnloadRequest;
    static constexpr const char* name = "PluginUnload";
};
template <> struct MessageTypeTraits<PluginTrustListRequest> {
    static constexpr MessageType value = MessageType::PluginTrustListRequest;
    static constexpr const char* name = "PluginTrustList";
};
template <> struct MessageTypeTraits<PluginTrustAddRequest> {
    static constexpr MessageType value = MessageType::PluginTrustAddRequest;
    static constexpr const char* name = "PluginTrustAdd";
};
template <> struct MessageTypeTraits<PluginTrustRemoveRequest> {
    static constexpr MessageType value = MessageType::PluginTrustRemoveRequest;
    static constexpr const char* name = "PluginTrustRemove";
};
template <> struct MessageTypeTraits<GraphQueryRequest> {
    static constexpr MessageType value = MessageType::GraphQueryRequest;
    static constexpr const char* name = "GraphQuery";
};
template <> struct MessageTypeTraits<GraphExploreRequest> {
    static constexpr MessageType value = MessageType::GraphExploreRequest;
    static constexpr const char* name = "GraphExplore";
};
template <> struct MessageTypeTraits<GraphSymbolLookupRequest> {
    static constexpr MessageType value = MessageType::GraphSymbolLookupRequest;
    static constexpr const char* name = "GraphSymbolLookup";
};
template <> struct MessageTypeTraits<GraphTraceRequest> {
    static constexpr MessageType value = MessageType::GraphTraceRequest;
    static constexpr const char* name = "GraphTrace";
};
template <> struct MessageTypeTraits<GraphRepairRequest> {
    static constexpr MessageType value = MessageType::GraphRepairRequest;
    static constexpr const char* name = "GraphRepair";
};
template <> struct MessageTypeTraits<GraphValidateRequest> {
    static constexpr MessageType value = MessageType::GraphValidateRequest;
    static constexpr const char* name = "GraphValidate";
};
template <> struct MessageTypeTraits<KgIngestRequest> {
    static constexpr MessageType value = MessageType::KgIngestRequest;
    static constexpr const char* name = "KgIngest";
};
template <> struct MessageTypeTraits<MetadataValueCountsRequest> {
    static constexpr MessageType value = MessageType::MetadataValueCountsRequest;
    static constexpr const char* name = "MetadataValueCounts";
};
template <> struct MessageTypeTraits<MemorySyncRequest> {
    static constexpr MessageType value = MessageType::MemorySyncRequest;
    static constexpr const char* name = "MemorySync";
};
template <> struct MessageTypeTraits<RepairRequest> {
    static constexpr MessageType value = MessageType::RepairRequest_MsgType;
    static constexpr const char* name = "Repair";
};

// Response type mappings
template <> struct MessageTypeTraits<SearchResponse> {
    static constexpr MessageType value = MessageType::SearchResponse;
};
template <> struct MessageTypeTraits<AddResponse> {
    static constexpr MessageType value = MessageType::AddResponse;
};
template <> struct MessageTypeTraits<GetResponse> {
    static constexpr MessageType value = MessageType::GetResponse;
};
template <> struct MessageTypeTraits<GetInitResponse> {
    static constexpr MessageType value = MessageType::GetInitResponse;
};
template <> struct MessageTypeTraits<GetChunkResponse> {
    static constexpr MessageType value = MessageType::GetChunkResponse;
};
template <> struct MessageTypeTraits<StatusResponse> {
    static constexpr MessageType value = MessageType::StatusResponse;
};
template <> struct MessageTypeTraits<SuccessResponse> {
    static constexpr MessageType value = MessageType::SuccessResponse;
};
template <> struct MessageTypeTraits<ErrorResponse> {
    static constexpr MessageType value = MessageType::ErrorResponse;
};
template <> struct MessageTypeTraits<PongResponse> {
    static constexpr MessageType value = MessageType::PongResponse;
};
template <> struct MessageTypeTraits<EmbeddingResponse> {
    static constexpr MessageType value = MessageType::EmbeddingResponse;
};
template <> struct MessageTypeTraits<BatchEmbeddingResponse> {
    static constexpr MessageType value = MessageType::BatchEmbeddingResponse;
};
template <> struct MessageTypeTraits<ModelLoadResponse> {
    static constexpr MessageType value = MessageType::ModelLoadResponse;
};
template <> struct MessageTypeTraits<ModelStatusResponse> {
    static constexpr MessageType value = MessageType::ModelStatusResponse;
};
template <> struct MessageTypeTraits<ListResponse> {
    static constexpr MessageType value = MessageType::ListResponse;
};
template <> struct MessageTypeTraits<AddDocumentResponse> {
    static constexpr MessageType value = MessageType::AddDocumentResponse;
};
template <> struct MessageTypeTraits<GrepResponse> {
    static constexpr MessageType value = MessageType::GrepResponse;
};
template <> struct MessageTypeTraits<UpdateDocumentResponse> {
    static constexpr MessageType value = MessageType::UpdateDocumentResponse;
};
template <> struct MessageTypeTraits<GetStatsResponse> {
    static constexpr MessageType value = MessageType::GetStatsResponse;
};
template <> struct MessageTypeTraits<DownloadResponse> {
    static constexpr MessageType value = MessageType::DownloadResponse;
};
template <> struct MessageTypeTraits<ListDownloadJobsResponse> {
    static constexpr MessageType value = MessageType::ListDownloadJobsResponse;
};
template <> struct MessageTypeTraits<DeleteResponse> {
    static constexpr MessageType value = MessageType::DeleteResponse;
};
template <> struct MessageTypeTraits<PrepareSessionResponse> {
    static constexpr MessageType value = MessageType::PrepareSessionResponse;
};
template <> struct MessageTypeTraits<EmbedDocumentsResponse> {
    static constexpr MessageType value = MessageType::EmbedDocumentsResponse;
};
template <> struct MessageTypeTraits<CatResponse> {
    static constexpr MessageType value = MessageType::CatResponse;
};
template <> struct MessageTypeTraits<FileHistoryResponse> {
    static constexpr MessageType value = MessageType::FileHistoryResponse;
};
template <> struct MessageTypeTraits<PruneResponse> {
    static constexpr MessageType value = MessageType::PruneResponse;
};
// ListCollectionsResponse removed - use getMetadataValueCounts(["collection"], {})
template <> struct MessageTypeTraits<ListSnapshotsResponse> {
    static constexpr MessageType value = MessageType::ListSnapshotsResponse;
};
template <> struct MessageTypeTraits<RestoreCollectionResponse> {
    static constexpr MessageType value = MessageType::RestoreCollectionResponse;
};
template <> struct MessageTypeTraits<RestoreSnapshotResponse> {
    static constexpr MessageType value = MessageType::RestoreSnapshotResponse;
};
template <> struct MessageTypeTraits<EmbeddingEvent> {
    static constexpr MessageType value = MessageType::EmbeddingEvent;
};
template <> struct MessageTypeTraits<ModelLoadEvent> {
    static constexpr MessageType value = MessageType::ModelLoadEvent;
};
template <> struct MessageTypeTraits<PluginScanResponse> {
    static constexpr MessageType value = MessageType::PluginScanResponse;
};
template <> struct MessageTypeTraits<PluginLoadResponse> {
    static constexpr MessageType value = MessageType::PluginLoadResponse;
};
template <> struct MessageTypeTraits<PluginTrustListResponse> {
    static constexpr MessageType value = MessageType::PluginTrustListResponse;
};
template <> struct MessageTypeTraits<GraphQueryResponse> {
    static constexpr MessageType value = MessageType::GraphQueryResponse;
};
template <> struct MessageTypeTraits<GraphExploreResponse> {
    static constexpr MessageType value = MessageType::GraphExploreResponse;
};
template <> struct MessageTypeTraits<GraphSymbolLookupResponse> {
    static constexpr MessageType value = MessageType::GraphSymbolLookupResponse;
};
template <> struct MessageTypeTraits<GraphTraceResponse> {
    static constexpr MessageType value = MessageType::GraphTraceResponse;
};
template <> struct MessageTypeTraits<GraphRepairResponse> {
    static constexpr MessageType value = MessageType::GraphRepairResponse;
};
template <> struct MessageTypeTraits<GraphValidateResponse> {
    static constexpr MessageType value = MessageType::GraphValidateResponse;
};
template <> struct MessageTypeTraits<KgIngestResponse> {
    static constexpr MessageType value = MessageType::KgIngestResponse;
};
template <> struct MessageTypeTraits<KgRemoveResponse> {
    static constexpr MessageType value = MessageType::KgRemoveResponse;
};
template <> struct MessageTypeTraits<GraphLinkResponse> {
    static constexpr MessageType value = MessageType::GraphLinkResponse;
};
template <> struct MessageTypeTraits<GraphUnlinkResponse> {
    static constexpr MessageType value = MessageType::GraphUnlinkResponse;
};
template <> struct MessageTypeTraits<MetadataValueCountsResponse> {
    static constexpr MessageType value = MessageType::MetadataValueCountsResponse;
};
template <> struct MessageTypeTraits<MemorySyncResponse> {
    static constexpr MessageType value = MessageType::MemorySyncResponse;
};
template <> struct MessageTypeTraits<RepairResponse> {
    static constexpr MessageType value = MessageType::RepairResponse_MsgType;
};
template <> struct MessageTypeTraits<RepairEvent> {
    static constexpr MessageType value = MessageType::RepairEvent_MsgType;
};

static constexpr MessageType kRequestTypeMap[] = {
    MessageType::SearchRequest,              // 0
    MessageType::GetRequest,                 // 1
    MessageType::GetInitRequest,             // 2
    MessageType::GetChunkRequest,            // 3
    MessageType::GetEndRequest,              // 4
    MessageType::DeleteRequest,              // 5
    MessageType::ListRequest,                // 6
    MessageType::ShutdownRequest,            // 7
    MessageType::StatusRequest,              // 8
    MessageType::PingRequest,                // 9
    MessageType::GenerateEmbeddingRequest,   // 10
    MessageType::BatchEmbeddingRequest,      // 11
    MessageType::LoadModelRequest,           // 12
    MessageType::UnloadModelRequest,         // 13
    MessageType::ModelStatusRequest,         // 14
    MessageType::AddDocumentRequest,         // 15
    MessageType::GrepRequest,                // 16
    MessageType::UpdateDocumentRequest,      // 17
    MessageType::DownloadRequest,            // 18
    MessageType::DownloadStatusRequest,      // 19
    MessageType::CancelDownloadJobRequest,   // 20
    MessageType::ListDownloadJobsRequest,    // 21
    MessageType::GetStatsRequest,            // 22
    MessageType::PrepareSessionRequest,      // 23
    MessageType::EmbedDocumentsRequest,      // 24
    MessageType::PluginScanRequest,          // 25
    MessageType::PluginLoadRequest,          // 26
    MessageType::PluginUnloadRequest,        // 27
    MessageType::PluginTrustListRequest,     // 28
    MessageType::PluginTrustAddRequest,      // 29
    MessageType::PluginTrustRemoveRequest,   // 30
    MessageType::CancelRequest,              // 31
    MessageType::CatRequest,                 // 32
    MessageType::UseSessionRequest,          // 33
    MessageType::FileHistoryRequest,         // 34
    MessageType::PruneRequest,               // 35
    MessageType::ListSnapshotsRequest,       // 36
    MessageType::RestoreCollectionRequest,   // 37
    MessageType::RestoreSnapshotRequest,     // 38
    MessageType::GraphQueryRequest,          // 39
    MessageType::GraphExploreRequest,        // 40
    MessageType::GraphSymbolLookupRequest,   // 41
    MessageType::GraphTraceRequest,          // 42
    MessageType::GraphRepairRequest,         // 43
    MessageType::GraphValidateRequest,       // 44
    MessageType::KgIngestRequest,            // 45
    MessageType::MetadataValueCountsRequest, // 46
    MessageType::MemorySyncRequest,          // 47
    MessageType::RepairRequest_MsgType,      // 48 (RepairRequest)
    MessageType::UnlinkPathRequest,          // 49
    MessageType::KgRemoveRequest,            // 50
    MessageType::GraphLinkRequest,           // 51
    MessageType::GraphUnlinkRequest          // 52
};
static_assert(std::size(kRequestTypeMap) == std::variant_size_v<Request>);

// MUST MATCH Request std::variant order in ipc_protocol.h
static constexpr const char* kRequestNameMap[] = {
    "Search",              // 0
    "Get",                 // 1
    "GetInit",             // 2
    "GetChunk",            // 3
    "GetEnd",              // 4
    "Delete",              // 5
    "List",                // 6
    "Shutdown",            // 7
    "Status",              // 8
    "Ping",                // 9
    "GenerateEmbedding",   // 10
    "BatchEmbedding",      // 11
    "LoadModel",           // 12
    "UnloadModel",         // 13
    "ModelStatus",         // 14
    "AddDocument",         // 15
    "Grep",                // 16
    "UpdateDocument",      // 17
    "Download",            // 18
    "DownloadStatus",      // 19
    "CancelDownloadJob",   // 20
    "ListDownloadJobs",    // 21
    "GetStats",            // 22
    "PrepareSession",      // 23
    "EmbedDocuments",      // 24
    "PluginScan",          // 25
    "PluginLoad",          // 26
    "PluginUnload",        // 27
    "PluginTrustList",     // 28
    "PluginTrustAdd",      // 29
    "PluginTrustRemove",   // 30
    "Cancel",              // 31
    "Cat",                 // 32
    "UseSession",          // 33
    "FileHistory",         // 34
    "Prune",               // 35
    "ListSnapshots",       // 36
    "RestoreCollection",   // 37
    "RestoreSnapshot",     // 38
    "GraphQuery",          // 39
    "GraphExplore",        // 40
    "GraphSymbolLookup",   // 41
    "GraphTrace",          // 42
    "GraphRepair",         // 43
    "GraphValidate",       // 44
    "KgIngest",            // 45
    "MetadataValueCounts", // 46
    "MemorySync",          // 47
    "Repair",              // 48
    "UnlinkPath",          // 49
    "KgRemove",            // 50
    "GraphLink",           // 51
    "GraphUnlink"          // 52
};
static_assert(std::size(kRequestNameMap) == std::variant_size_v<Request>);

// MUST MATCH Response std::variant order in ipc_protocol.h
static constexpr MessageType kResponseTypeMap[] = {
    MessageType::SearchResponse,              // 0
    MessageType::AddResponse,                 // 1
    MessageType::GetResponse,                 // 2
    MessageType::GetInitResponse,             // 3
    MessageType::GetChunkResponse,            // 4
    MessageType::StatusResponse,              // 5
    MessageType::SuccessResponse,             // 6
    MessageType::ErrorResponse,               // 7
    MessageType::PongResponse,                // 8
    MessageType::EmbeddingResponse,           // 9
    MessageType::BatchEmbeddingResponse,      // 10
    MessageType::ModelLoadResponse,           // 11
    MessageType::ModelStatusResponse,         // 12
    MessageType::ListResponse,                // 13
    MessageType::AddDocumentResponse,         // 14
    MessageType::GrepResponse,                // 15
    MessageType::UpdateDocumentResponse,      // 16
    MessageType::GetStatsResponse,            // 17
    MessageType::DownloadResponse,            // 18
    MessageType::ListDownloadJobsResponse,    // 19
    MessageType::DeleteResponse,              // 20
    MessageType::PrepareSessionResponse,      // 21
    MessageType::EmbedDocumentsResponse,      // 22
    MessageType::PluginScanResponse,          // 23
    MessageType::PluginLoadResponse,          // 24
    MessageType::PluginTrustListResponse,     // 25
    MessageType::CatResponse,                 // 26
    MessageType::FileHistoryResponse,         // 27
    MessageType::PruneResponse,               // 28
    MessageType::ListSnapshotsResponse,       // 29
    MessageType::RestoreCollectionResponse,   // 30
    MessageType::RestoreSnapshotResponse,     // 31
    MessageType::GraphQueryResponse,          // 32
    MessageType::GraphExploreResponse,        // 33
    MessageType::GraphSymbolLookupResponse,   // 34
    MessageType::GraphTraceResponse,          // 35
    MessageType::GraphRepairResponse,         // 36
    MessageType::GraphValidateResponse,       // 37
    MessageType::KgIngestResponse,            // 38
    MessageType::MetadataValueCountsResponse, // 39
    MessageType::MemorySyncResponse,          // 40
    MessageType::EmbeddingEvent,              // 41
    MessageType::ModelLoadEvent,              // 42
    MessageType::RepairResponse_MsgType,      // 43
    MessageType::RepairEvent_MsgType,         // 44
    MessageType::KgRemoveResponse,            // 45
    MessageType::GraphLinkResponse,           // 46
    MessageType::GraphUnlinkResponse          // 47
};
static_assert(std::size(kResponseTypeMap) == std::variant_size_v<Response>);

// MUST MATCH Response std::variant order in ipc_protocol_responses.h
static constexpr std::array<const char*, 48> kResponseNameMap = {
    "SearchResponse",              // 0
    "AddResponse",                 // 1
    "GetResponse",                 // 2
    "GetInitResponse",             // 3
    "GetChunkResponse",            // 4
    "StatusResponse",              // 5
    "SuccessResponse",             // 6
    "ErrorResponse",               // 7
    "PongResponse",                // 8
    "EmbeddingResponse",           // 9
    "BatchEmbeddingResponse",      // 10
    "ModelLoadResponse",           // 11
    "ModelStatusResponse",         // 12
    "ListResponse",                // 13
    "AddDocumentResponse",         // 14
    "GrepResponse",                // 15
    "UpdateDocumentResponse",      // 16
    "GetStatsResponse",            // 17
    "DownloadResponse",            // 18
    "ListDownloadJobsResponse",    // 19
    "DeleteResponse",              // 20
    "PrepareSessionResponse",      // 21
    "EmbedDocumentsResponse",      // 22
    "PluginScanResponse",          // 23
    "PluginLoadResponse",          // 24
    "PluginTrustListResponse",     // 25
    "CatResponse",                 // 26
    "FileHistoryResponse",         // 27
    "PruneResponse",               // 28
    "ListSnapshotsResponse",       // 29
    "RestoreCollectionResponse",   // 30
    "RestoreSnapshotResponse",     // 31
    "GraphQueryResponse",          // 32
    "GraphExploreResponse",        // 33
    "GraphSymbolLookupResponse",   // 34
    "GraphTraceResponse",          // 35
    "GraphRepairResponse",         // 36
    "GraphValidateResponse",       // 37
    "KgIngestResponse",            // 38
    "MetadataValueCountsResponse", // 39
    "MemorySyncResponse",          // 40
    "EmbeddingEvent",              // 41
    "ModelLoadEvent",              // 42
    "RepairResponse",              // 43
    "RepairEvent",                 // 44
    "KgRemoveResponse",            // 45
    "GraphLinkResponse",           // 46
    "GraphUnlinkResponse"          // 47
};

static_assert(std::size(kResponseNameMap) == std::variant_size_v<Response>);

MessageType getMessageType(const Request& req) {
    const size_t idx = req.index();
    if (idx < std::size(kRequestTypeMap)) {
        return kRequestTypeMap[idx];
    }
    // Fallback should be impossible if tables are kept in sync
    return MessageType(0);
}

MessageType getMessageType(const Response& res) {
    const size_t idx = res.index();
    if (idx < std::size(kResponseTypeMap)) {
        return kResponseTypeMap[idx];
    }
    return MessageType(0);
}

std::string getRequestName(const Request& req) {
    const size_t idx = req.index();
    if (idx < std::size(kRequestNameMap)) {
        return kRequestNameMap[idx];
    }
    return "Unknown";
}

std::string getResponseName(const Response& res) {
    const size_t idx = res.index();
    if (idx < std::size(kResponseNameMap)) {
        return kResponseNameMap[idx];
    }
    return "UnknownResponse";
}

} // namespace yams::daemon
