#include <yams/daemon/ipc/ipc_protocol.h>

#include <array>

namespace yams::daemon {

namespace {

struct MessageMeta {
    MessageType type;
    const char* name;
};

// MUST MATCH Request std::variant order in ipc_protocol_requests.h
constexpr std::array<MessageMeta, std::variant_size_v<Request>> kRequestMeta = {{
    {MessageType::SearchRequest, "Search"},                           // 0
    {MessageType::GetRequest, "Get"},                                 // 1
    {MessageType::GetInitRequest, "GetInit"},                         // 2
    {MessageType::GetChunkRequest, "GetChunk"},                       // 3
    {MessageType::GetEndRequest, "GetEnd"},                           // 4
    {MessageType::DeleteRequest, "Delete"},                           // 5
    {MessageType::ListRequest, "List"},                               // 6
    {MessageType::ShutdownRequest, "Shutdown"},                       // 7
    {MessageType::StatusRequest, "Status"},                           // 8
    {MessageType::PingRequest, "Ping"},                               // 9
    {MessageType::GenerateEmbeddingRequest, "GenerateEmbedding"},     // 10
    {MessageType::BatchEmbeddingRequest, "BatchEmbedding"},           // 11
    {MessageType::LoadModelRequest, "LoadModel"},                     // 12
    {MessageType::UnloadModelRequest, "UnloadModel"},                 // 13
    {MessageType::ModelStatusRequest, "ModelStatus"},                 // 14
    {MessageType::AddDocumentRequest, "AddDocument"},                 // 15
    {MessageType::GrepRequest, "Grep"},                               // 16
    {MessageType::UpdateDocumentRequest, "UpdateDocument"},           // 17
    {MessageType::DownloadRequest, "Download"},                       // 18
    {MessageType::DownloadStatusRequest, "DownloadStatus"},           // 19
    {MessageType::CancelDownloadJobRequest, "CancelDownloadJob"},     // 20
    {MessageType::ListDownloadJobsRequest, "ListDownloadJobs"},       // 21
    {MessageType::GetStatsRequest, "GetStats"},                       // 22
    {MessageType::PrepareSessionRequest, "PrepareSession"},           // 23
    {MessageType::EmbedDocumentsRequest, "EmbedDocuments"},           // 24
    {MessageType::PluginScanRequest, "PluginScan"},                   // 25
    {MessageType::PluginLoadRequest, "PluginLoad"},                   // 26
    {MessageType::PluginUnloadRequest, "PluginUnload"},               // 27
    {MessageType::PluginTrustListRequest, "PluginTrustList"},         // 28
    {MessageType::PluginTrustAddRequest, "PluginTrustAdd"},           // 29
    {MessageType::PluginTrustRemoveRequest, "PluginTrustRemove"},     // 30
    {MessageType::CancelRequest, "Cancel"},                           // 31
    {MessageType::CatRequest, "Cat"},                                 // 32
    {MessageType::UseSessionRequest, "UseSession"},                   // 33
    {MessageType::FileHistoryRequest, "FileHistory"},                 // 34
    {MessageType::PruneRequest, "Prune"},                             // 35
    {MessageType::ListSnapshotsRequest, "ListSnapshots"},             // 36
    {MessageType::RestoreCollectionRequest, "RestoreCollection"},     // 37
    {MessageType::RestoreSnapshotRequest, "RestoreSnapshot"},         // 38
    {MessageType::GraphQueryRequest, "GraphQuery"},                   // 39
    {MessageType::GraphExploreRequest, "GraphExplore"},               // 40
    {MessageType::GraphSymbolLookupRequest, "GraphSymbolLookup"},     // 41
    {MessageType::GraphTraceRequest, "GraphTrace"},                   // 42
    {MessageType::GraphRepairRequest, "GraphRepair"},                 // 43
    {MessageType::GraphValidateRequest, "GraphValidate"},             // 44
    {MessageType::KgIngestRequest, "KgIngest"},                       // 45
    {MessageType::MetadataValueCountsRequest, "MetadataValueCounts"}, // 46
    {MessageType::MemorySyncRequest, "MemorySync"},                   // 47
    {MessageType::RepairRequest_MsgType, "Repair"},                   // 48
    {MessageType::UnlinkPathRequest, "UnlinkPath"},                   // 49
    {MessageType::KgRemoveRequest, "KgRemove"},                       // 50
    {MessageType::GraphLinkRequest, "GraphLink"},                     // 51
    {MessageType::GraphUnlinkRequest, "GraphUnlink"},                 // 52
}};

// MUST MATCH Response std::variant order in ipc_protocol_responses.h
constexpr std::array<MessageMeta, std::variant_size_v<Response>> kResponseMeta = {{
    {MessageType::SearchResponse, "SearchResponse"},                           // 0
    {MessageType::AddResponse, "AddResponse"},                                 // 1
    {MessageType::GetResponse, "GetResponse"},                                 // 2
    {MessageType::GetInitResponse, "GetInitResponse"},                         // 3
    {MessageType::GetChunkResponse, "GetChunkResponse"},                       // 4
    {MessageType::StatusResponse, "StatusResponse"},                           // 5
    {MessageType::SuccessResponse, "SuccessResponse"},                         // 6
    {MessageType::ErrorResponse, "ErrorResponse"},                             // 7
    {MessageType::PongResponse, "PongResponse"},                               // 8
    {MessageType::EmbeddingResponse, "EmbeddingResponse"},                     // 9
    {MessageType::BatchEmbeddingResponse, "BatchEmbeddingResponse"},           // 10
    {MessageType::ModelLoadResponse, "ModelLoadResponse"},                     // 11
    {MessageType::ModelStatusResponse, "ModelStatusResponse"},                 // 12
    {MessageType::ListResponse, "ListResponse"},                               // 13
    {MessageType::AddDocumentResponse, "AddDocumentResponse"},                 // 14
    {MessageType::GrepResponse, "GrepResponse"},                               // 15
    {MessageType::UpdateDocumentResponse, "UpdateDocumentResponse"},           // 16
    {MessageType::GetStatsResponse, "GetStatsResponse"},                       // 17
    {MessageType::DownloadResponse, "DownloadResponse"},                       // 18
    {MessageType::ListDownloadJobsResponse, "ListDownloadJobsResponse"},       // 19
    {MessageType::DeleteResponse, "DeleteResponse"},                           // 20
    {MessageType::PrepareSessionResponse, "PrepareSessionResponse"},           // 21
    {MessageType::EmbedDocumentsResponse, "EmbedDocumentsResponse"},           // 22
    {MessageType::PluginScanResponse, "PluginScanResponse"},                   // 23
    {MessageType::PluginLoadResponse, "PluginLoadResponse"},                   // 24
    {MessageType::PluginTrustListResponse, "PluginTrustListResponse"},         // 25
    {MessageType::CatResponse, "CatResponse"},                                 // 26
    {MessageType::FileHistoryResponse, "FileHistoryResponse"},                 // 27
    {MessageType::PruneResponse, "PruneResponse"},                             // 28
    {MessageType::ListSnapshotsResponse, "ListSnapshotsResponse"},             // 29
    {MessageType::RestoreCollectionResponse, "RestoreCollectionResponse"},     // 30
    {MessageType::RestoreSnapshotResponse, "RestoreSnapshotResponse"},         // 31
    {MessageType::GraphQueryResponse, "GraphQueryResponse"},                   // 32
    {MessageType::GraphExploreResponse, "GraphExploreResponse"},               // 33
    {MessageType::GraphSymbolLookupResponse, "GraphSymbolLookupResponse"},     // 34
    {MessageType::GraphTraceResponse, "GraphTraceResponse"},                   // 35
    {MessageType::GraphRepairResponse, "GraphRepairResponse"},                 // 36
    {MessageType::GraphValidateResponse, "GraphValidateResponse"},             // 37
    {MessageType::KgIngestResponse, "KgIngestResponse"},                       // 38
    {MessageType::MetadataValueCountsResponse, "MetadataValueCountsResponse"}, // 39
    {MessageType::MemorySyncResponse, "MemorySyncResponse"},                   // 40
    {MessageType::EmbeddingEvent, "EmbeddingEvent"},                           // 41
    {MessageType::ModelLoadEvent, "ModelLoadEvent"},                           // 42
    {MessageType::RepairResponse_MsgType, "RepairResponse"},                   // 43
    {MessageType::RepairEvent_MsgType, "RepairEvent"},                         // 44
    {MessageType::KgRemoveResponse, "KgRemoveResponse"},                       // 45
    {MessageType::GraphLinkResponse, "GraphLinkResponse"},                     // 46
    {MessageType::GraphUnlinkResponse, "GraphUnlinkResponse"},                 // 47
}};

} // namespace

MessageType getMessageType(const Request& req) {
    const size_t idx = req.index();
    return idx < kRequestMeta.size() ? kRequestMeta[idx].type : MessageType(0);
}

MessageType getMessageType(const Response& res) {
    const size_t idx = res.index();
    return idx < kResponseMeta.size() ? kResponseMeta[idx].type : MessageType(0);
}

std::string getRequestName(const Request& req) {
    const size_t idx = req.index();
    return idx < kRequestMeta.size() ? kRequestMeta[idx].name : "Unknown";
}

std::string getResponseName(const Response& res) {
    const size_t idx = res.index();
    return idx < kResponseMeta.size() ? kResponseMeta[idx].name : "UnknownResponse";
}

} // namespace yams::daemon
