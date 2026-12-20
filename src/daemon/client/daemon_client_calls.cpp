// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/client/daemon_client.h>

#include <type_traits>
#include <utility>
#include <variant>

namespace yams::daemon {

template <class Req>
boost::asio::awaitable<Result<ResponseOfT<Req>>> DaemonClient::call(const Req& req) {
    static_assert(
        std::disjunction_v<
            std::is_same<Req, SearchRequest>, std::is_same<Req, GetRequest>,
            std::is_same<Req, GetInitRequest>, std::is_same<Req, GetChunkRequest>,
            std::is_same<Req, GetEndRequest>, std::is_same<Req, DeleteRequest>,
            std::is_same<Req, UnlinkPathRequest>, std::is_same<Req, ListRequest>,
            std::is_same<Req, ShutdownRequest>, std::is_same<Req, StatusRequest>,
            std::is_same<Req, PingRequest>, std::is_same<Req, GenerateEmbeddingRequest>,
            std::is_same<Req, BatchEmbeddingRequest>, std::is_same<Req, LoadModelRequest>,
            std::is_same<Req, UnloadModelRequest>, std::is_same<Req, ModelStatusRequest>,
            std::is_same<Req, AddDocumentRequest>, std::is_same<Req, GrepRequest>,
            std::is_same<Req, FileHistoryRequest>, std::is_same<Req, UpdateDocumentRequest>,
            std::is_same<Req, DownloadRequest>, std::is_same<Req, DownloadStatusRequest>,
            std::is_same<Req, CancelDownloadJobRequest>, std::is_same<Req, ListDownloadJobsRequest>,
            std::is_same<Req, GetStatsRequest>, std::is_same<Req, PrepareSessionRequest>,
            std::is_same<Req, EmbedDocumentsRequest>, std::is_same<Req, PluginScanRequest>,
            std::is_same<Req, PluginLoadRequest>, std::is_same<Req, PluginUnloadRequest>,
            std::is_same<Req, PluginTrustListRequest>, std::is_same<Req, PluginTrustAddRequest>,
            std::is_same<Req, PluginTrustRemoveRequest>, std::is_same<Req, PruneRequest>,
            std::is_same<Req, ListSnapshotsRequest>, std::is_same<Req, RestoreCollectionRequest>,
            std::is_same<Req, RestoreSnapshotRequest>, std::is_same<Req, GraphRepairRequest>,
            std::is_same<Req, GraphValidateRequest>, std::is_same<Req, GraphQueryRequest>,
            std::is_same<Req, GraphExploreRequest>, std::is_same<Req, GraphSymbolLookupRequest>,
            std::is_same<Req, GraphTraceRequest>, std::is_same<Req, KgIngestRequest>,
            std::is_same<Req, KgRemoveRequest>, std::is_same<Req, GraphLinkRequest>,
            std::is_same<Req, GraphUnlinkRequest>, std::is_same<Req, CatRequest>,
            std::is_same<Req, MetadataValueCountsRequest>, std::is_same<Req, MemorySyncRequest>,
            std::is_same<Req, RepairRequest>>,
        "Req must be a valid daemon Request alternative");

    // Force streaming for streaming-capable requests
    if constexpr (std::is_same_v<Req, SearchRequest>) {
        co_return co_await streamingSearch(req);
    } else if constexpr (std::is_same_v<Req, ListRequest>) {
        co_return co_await streamingList(req);
    } else if constexpr (std::is_same_v<Req, GrepRequest>) {
        co_return co_await streamingGrep(req);
    } else if constexpr (std::is_same_v<Req, RepairRequest>) {
        co_return co_await callRepair(req);
    }

    Request request{req};
    auto r = co_await sendRequest(std::move(request));
    if (!r)
        co_return r.error();
    auto& payload = r.value();
    if (auto* ok = std::get_if<ResponseOfT<Req>>(&payload))
        co_return *ok;
    if (auto* er = std::get_if<ErrorResponse>(&payload)) {
        Error err{er->code, er->message};
        err.detailsJson = er->detailsJson;
        co_return err;
    }

    const auto requestName = getRequestName(Request{req});
    const auto expectedName = getResponseName(Response{ResponseOfT<Req>{}});
    co_return Error{ErrorCode::InvalidData,
                    "Unexpected response type for " + requestName + ": expected " + expectedName +
                        ", received " + getResponseName(payload) +
                        ". Possible CLI/daemon protocol mismatch; run 'yams daemon restart'"};
}

#define YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(ReqType)                                               \
    template boost::asio::awaitable<Result<ResponseOfT<ReqType>>> DaemonClient::call<ReqType>(     \
        const ReqType&)

YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(SearchRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GetRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GetInitRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GetChunkRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GetEndRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(DeleteRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(UnlinkPathRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(ListRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(StatusRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PingRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GenerateEmbeddingRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(BatchEmbeddingRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(LoadModelRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(UnloadModelRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(ModelStatusRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(AddDocumentRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GrepRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(FileHistoryRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(UpdateDocumentRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(DownloadRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(DownloadStatusRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(CancelDownloadJobRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(ListDownloadJobsRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GetStatsRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PrepareSessionRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(EmbedDocumentsRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginScanRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginLoadRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginUnloadRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginTrustListRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginTrustAddRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PluginTrustRemoveRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(PruneRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(ListSnapshotsRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(RestoreCollectionRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(RestoreSnapshotRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphRepairRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphValidateRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphQueryRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphExploreRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphSymbolLookupRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphTraceRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(KgIngestRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(KgRemoveRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphLinkRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(GraphUnlinkRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(CatRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(MetadataValueCountsRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(MemorySyncRequest);
YAMS_INSTANTIATE_DAEMON_CLIENT_CALL(RepairRequest);

#undef YAMS_INSTANTIATE_DAEMON_CLIENT_CALL

} // namespace yams::daemon
