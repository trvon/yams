// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "../../common/test_helpers_catch2.h"
#include <yams/cli/cli_sync.h>
#include <yams/compression/framed_payload.h>
#include <yams/core/types.h>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>

using namespace yams;
using namespace yams::daemon;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

struct StreamScript {
    std::optional<Response> header;
    std::vector<std::pair<Response, bool>> chunks;
    std::optional<Error> callbackError;
    bool callComplete = true;
    Result<void> returnResult = Result<void>();
};

class ScriptedTransport final : public IClientTransport {
public:
    using UnaryHandler = std::function<Result<Response>(const Request&)>;
    using StreamHandler =
        std::function<Result<void>(const Request&, const HeaderCallback&, const ChunkCallback&,
                                   const ErrorCallback&, const CompleteCallback&)>;

    void enqueueUnary(Result<Response> res) {
        unaryHandlers_.push_back([r = std::move(res)](const Request&) mutable { return r; });
    }

    void enqueueUnaryFn(UnaryHandler fn) { unaryHandlers_.push_back(std::move(fn)); }

    void enqueueStream(StreamScript script) {
        streamHandlers_.push_back(
            [s = std::move(script)](const Request&, const HeaderCallback& onHeader,
                                    const ChunkCallback& onChunk, const ErrorCallback& onError,
                                    const CompleteCallback& onComplete) {
                if (s.header && onHeader) {
                    onHeader(*s.header);
                }
                for (const auto& [chunk, isLast] : s.chunks) {
                    if (onChunk && !onChunk(chunk, isLast)) {
                        break;
                    }
                }
                if (s.callbackError && onError) {
                    onError(*s.callbackError);
                }
                if (s.callComplete && onComplete) {
                    onComplete();
                }
                return s.returnResult;
            });
    }

    void enqueueStreamFn(StreamHandler fn) { streamHandlers_.push_back(std::move(fn)); }

    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request request) override {
        recordedRequests.push_back(request);
        ++unaryCalls;
        if (unaryHandlers_.empty()) {
            co_return Error{ErrorCode::InvalidOperation, "No scripted unary response"};
        }
        auto fn = std::move(unaryHandlers_.front());
        unaryHandlers_.pop_front();
        co_return fn(request);
    }

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request request, const HeaderCallback& onHeader,
                           const ChunkCallback& onChunk, const ErrorCallback& onError,
                           const CompleteCallback& onComplete) override {
        recordedRequests.push_back(request);
        ++streamingCalls;
        if (streamHandlers_.empty()) {
            co_return Error{ErrorCode::InvalidOperation, "No scripted streaming response"};
        }
        auto fn = std::move(streamHandlers_.front());
        streamHandlers_.pop_front();
        co_return fn(request, onHeader, onChunk, onError, onComplete);
    }

    std::size_t unaryCalls = 0;
    std::size_t streamingCalls = 0;
    std::vector<Request> recordedRequests;

private:
    std::deque<UnaryHandler> unaryHandlers_;
    std::deque<StreamHandler> streamHandlers_;
};

DaemonClient makeClient(std::shared_ptr<ScriptedTransport> transport,
                        std::chrono::milliseconds initRetryBudget = 0ms, bool singleUse = false) {
    ClientConfig cfg;
    cfg.transportMode = ClientTransportMode::InProcess;
    cfg.transport = std::move(transport);
    cfg.autoStart = false;
    cfg.initializingRetryBudgetMs = initRetryBudget;
    cfg.singleUseConnections = singleUse;
    return DaemonClient(cfg);
}

struct StdoutCapture {
    std::ostringstream oss;
    std::streambuf* old = nullptr;
    StdoutCapture() : old(std::cout.rdbuf(oss.rdbuf())) {}
    ~StdoutCapture() { std::cout.rdbuf(old); }
};

template <typename Req, typename Resp>
void verifyUnaryCallMatrix(const Req& req, const Resp& okResp) {
    auto transport = std::make_shared<ScriptedTransport>();
    auto client = makeClient(transport);

    // 1. Success
    transport->enqueueUnary(Response{okResp});
    auto ok = yams::cli::run_sync(client.call<Req>(req), 2s);
    REQUIRE(ok.has_value());
    REQUIRE_FALSE(transport->recordedRequests.empty());
    CHECK(std::holds_alternative<Req>(transport->recordedRequests.back()));

    // 2. ErrorResponse with detailsJson
    ErrorResponse errResp;
    errResp.code = ErrorCode::NotFound;
    errResp.message = "missing resource";
    errResp.detailsJson = R"({"reason":"unit"})";
    transport->enqueueUnary(Response{errResp});
    auto err = yams::cli::run_sync(client.call<Req>(req), 2s);
    REQUIRE_FALSE(err.has_value());
    CHECK(err.error().code == ErrorCode::NotFound);
    CHECK(err.error().message == "missing resource");
    CHECK(err.error().detailsJson == R"({"reason":"unit"})");

    // 3. Unexpected response type
    Response wrong =
        std::is_same_v<Resp, PongResponse> ? Response{SuccessResponse{}} : Response{PongResponse{}};
    transport->enqueueUnary(wrong);
    auto mismatch = yams::cli::run_sync(client.call<Req>(req), 2s);
    REQUIRE_FALSE(mismatch.has_value());
    CHECK(mismatch.error().code == ErrorCode::InvalidData);
    CHECK(mismatch.error().message.find("Unexpected response type") != std::string::npos);

    // 4. Transport error propagation
    transport->enqueueUnary(Error{ErrorCode::NetworkError, "transport down"});
    auto netErr = yams::cli::run_sync(client.call<Req>(req), 2s);
    REQUIRE_FALSE(netErr.has_value());
    CHECK(netErr.error().code == ErrorCode::NetworkError);
    CHECK(netErr.error().message == "transport down");
}

} // namespace

TEST_CASE("DaemonClient lifecycle, move semantics, timeouts, and executeRequest",
          "[daemon][client][transport][catch2]") {
    auto transport = std::make_shared<ScriptedTransport>();
    auto client = makeClient(transport);

    CHECK(client.isConnected());
    client.disconnect();
    CHECK_FALSE(client.isConnected());

    auto connRes = yams::cli::run_sync(client.connect(), 2s);
    REQUIRE(connRes.has_value());
    CHECK(client.isConnected());

    client.setHeaderTimeout(5000ms);
    client.setBodyTimeout(10000ms);
    client.setStreamingEnabled(true);
    client.setStreamingEnabled(false);

    // Move constructor and move assignment
    DaemonClient moved(std::move(client));
    CHECK(moved.isConnected());

    auto transport2 = std::make_shared<ScriptedTransport>();
    DaemonClient assigned = makeClient(transport2);
    assigned = std::move(moved);
    CHECK(assigned.isConnected());

    // executeRequest dispatches raw Request through transport
    transport->enqueueUnary(Response{SuccessResponse{.message = "exec-ok"}});
    auto execRes = yams::cli::run_sync(assigned.executeRequest(Request{GetEndRequest{42}}), 2s);
    REQUIRE(execRes.has_value());
    REQUIRE(std::holds_alternative<SuccessResponse>(execRes.value()));
    CHECK(std::get<SuccessResponse>(execRes.value()).message == "exec-ok");
}

TEST_CASE("DaemonClient unary RPC wrappers and templated call<Req> matrix",
          "[daemon][client][transport][unary][catch2]") {
    SECTION("templated call<Req> covers core unary RPC types") {
        verifyUnaryCallMatrix(GetInitRequest{}, GetInitResponse{.transferId = 7, .totalSize = 10});
        verifyUnaryCallMatrix(GetChunkRequest{},
                              GetChunkResponse{.data = "abc", .bytesRemaining = 0});
        verifyUnaryCallMatrix(GetEndRequest{7}, SuccessResponse{.message = "ended"});
        verifyUnaryCallMatrix(CatRequest{}, CatResponse{.content = "hello"});
        verifyUnaryCallMatrix(DeleteRequest{}, DeleteResponse{.successCount = 1});
        verifyUnaryCallMatrix(UnlinkPathRequest{}, DeleteResponse{.successCount = 1});
        verifyUnaryCallMatrix(FileHistoryRequest{}, FileHistoryResponse{.found = true});
        verifyUnaryCallMatrix(ListSnapshotsRequest{}, ListSnapshotsResponse{});
        verifyUnaryCallMatrix(RestoreCollectionRequest{}, RestoreCollectionResponse{});
        verifyUnaryCallMatrix(RestoreSnapshotRequest{}, RestoreSnapshotResponse{});
        verifyUnaryCallMatrix(GraphRepairRequest{}, GraphRepairResponse{});
        verifyUnaryCallMatrix(GraphValidateRequest{}, GraphValidateResponse{});
        verifyUnaryCallMatrix(GraphQueryRequest{}, GraphQueryResponse{});
        verifyUnaryCallMatrix(GraphExploreRequest{}, GraphExploreResponse{});
        verifyUnaryCallMatrix(KgIngestRequest{}, KgIngestResponse{});
        verifyUnaryCallMatrix(KgRemoveRequest{}, KgRemoveResponse{});
        verifyUnaryCallMatrix(GraphLinkRequest{}, GraphLinkResponse{});
        verifyUnaryCallMatrix(GraphUnlinkRequest{}, GraphUnlinkResponse{});
        verifyUnaryCallMatrix(DownloadRequest{}, DownloadResponse{});
        verifyUnaryCallMatrix(DownloadStatusRequest{}, DownloadResponse{});
        verifyUnaryCallMatrix(CancelDownloadJobRequest{}, DownloadResponse{});
        verifyUnaryCallMatrix(ListDownloadJobsRequest{}, ListDownloadJobsResponse{});
        verifyUnaryCallMatrix(PrepareSessionRequest{}, PrepareSessionResponse{});
        verifyUnaryCallMatrix(PluginScanRequest{}, PluginScanResponse{});
        verifyUnaryCallMatrix(PluginLoadRequest{}, PluginLoadResponse{});
        verifyUnaryCallMatrix(PluginUnloadRequest{}, SuccessResponse{});
        verifyUnaryCallMatrix(PluginTrustListRequest{}, PluginTrustListResponse{});
        verifyUnaryCallMatrix(PluginTrustAddRequest{}, SuccessResponse{});
        verifyUnaryCallMatrix(PluginTrustRemoveRequest{}, SuccessResponse{});
        verifyUnaryCallMatrix(MetadataValueCountsRequest{}, MetadataValueCountsResponse{});
        verifyUnaryCallMatrix(MemorySyncRequest{}, MemorySyncResponse{});
        verifyUnaryCallMatrix(PruneRequest{}, PruneResponse{});
    }

    SECTION("named wrapper methods forward to call<Req>") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        transport->enqueueUnary(Response{GetInitResponse{.transferId = 11, .totalSize = 4}});
        CHECK(yams::cli::run_sync(client.getInit(GetInitRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{GetChunkResponse{.data = "data", .bytesRemaining = 0}});
        CHECK(yams::cli::run_sync(client.getChunk(GetChunkRequest{11, 0, 4}), 2s).has_value());

        transport->enqueueUnary(Response{SuccessResponse{.message = "done"}});
        CHECK(yams::cli::run_sync(client.getEnd(GetEndRequest{11}), 2s).has_value());

        transport->enqueueUnary(Response{CatResponse{.content = "body"}});
        auto catRes = yams::cli::run_sync(client.cat(CatRequest{}), 2s);
        REQUIRE(catRes.has_value());
        CHECK(catRes.value().content == "body");

        transport->enqueueUnary(Response{DeleteResponse{.successCount = 2}});
        auto delRes = yams::cli::run_sync(client.remove(DeleteRequest{}), 2s);
        REQUIRE(delRes.has_value());
        CHECK(delRes.value().successCount == 2);

        transport->enqueueUnary(Response{DeleteResponse{.successCount = 1}});
        auto unlinkRes = yams::cli::run_sync(client.unlinkPath(UnlinkPathRequest{}), 2s);
        REQUIRE(unlinkRes.has_value());
        CHECK(unlinkRes.value().successCount == 1);

        transport->enqueueUnary(Response{FileHistoryResponse{.filepath = "a.txt", .found = true}});
        auto fhRes =
            yams::cli::run_sync(client.fileHistory(FileHistoryRequest{.filepath = "a.txt"}), 2s);
        REQUIRE(fhRes.has_value());
        CHECK(fhRes.value().found);

        transport->enqueueUnary(Response{ListSnapshotsResponse{}});
        CHECK(yams::cli::run_sync(client.listSnapshots(ListSnapshotsRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{RestoreSnapshotResponse{}});
        CHECK(
            yams::cli::run_sync(client.restoreSnapshot(RestoreSnapshotRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{GraphRepairResponse{}});
        CHECK(yams::cli::run_sync(client.graphRepair(GraphRepairRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{GraphValidateResponse{}});
        CHECK(yams::cli::run_sync(client.graphValidate(GraphValidateRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{DownloadResponse{}});
        CHECK(yams::cli::run_sync(client.downloadStatus(DownloadStatusRequest{}), 2s).has_value());

        transport->enqueueUnary(Response{DownloadResponse{}});
        CHECK(yams::cli::run_sync(client.cancelDownloadJob(CancelDownloadJobRequest{}), 2s)
                  .has_value());

        transport->enqueueUnary(Response{ListDownloadJobsResponse{}});
        CHECK(yams::cli::run_sync(client.listDownloadJobs(ListDownloadJobsRequest{}), 2s)
                  .has_value());

        transport->enqueueUnary(Response{PrepareSessionResponse{}});
        CHECK(yams::cli::run_sync(client.prepareSession(PrepareSessionRequest{}), 2s).has_value());
    }

    SECTION(
        "unarySearch handles success, ErrorResponse with retry, mismatch, and transport error") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        SearchResponse sr;
        sr.totalCount = 1;
        sr.queryInfo = "unary";
        transport->enqueueUnary(Response{sr});
        auto ok = yams::cli::run_sync(client.unarySearch(SearchRequest{}), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().queryInfo == "unary");

        ErrorResponse er;
        er.code = ErrorCode::InvalidState;
        er.message = "busy";
        er.retry = ErrorResponse::RetryInfo{150, "busy"};
        transport->enqueueUnary(Response{er});
        auto err = yams::cli::run_sync(client.unarySearch(SearchRequest{}), 2s);
        REQUIRE_FALSE(err.has_value());
        CHECK(err.error().message.find("retry in 150ms") != std::string::npos);

        transport->enqueueUnary(Response{PongResponse{}});
        auto mismatch = yams::cli::run_sync(client.unarySearch(SearchRequest{}), 2s);
        REQUIRE_FALSE(mismatch.has_value());
        CHECK(mismatch.error().code == ErrorCode::InvalidData);

        transport->enqueueUnary(Error{ErrorCode::NetworkError, "broken"});
        auto netErr = yams::cli::run_sync(client.unarySearch(SearchRequest{}), 2s);
        REQUIRE_FALSE(netErr.has_value());
        CHECK(netErr.error().code == ErrorCode::NetworkError);
    }

    SECTION("status handles success, ErrorResponse, mismatch, non-transient error, and transient "
            "retry") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        StatusResponse st;
        st.running = true;
        st.ready = true;
        st.overallStatus = "ready";
        transport->enqueueUnary(Response{st});
        auto ok = yams::cli::run_sync(client.status(true), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().ready);
        REQUIRE(std::holds_alternative<StatusRequest>(transport->recordedRequests.back()));
        CHECK(std::get<StatusRequest>(transport->recordedRequests.back()).detailed);

        transport->enqueueUnary(
            Response{ErrorResponse{.code = ErrorCode::InternalError, .message = "fail"}});
        auto er = yams::cli::run_sync(client.status(false), 2s);
        REQUIRE_FALSE(er.has_value());
        CHECK(er.error().code == ErrorCode::InternalError);

        transport->enqueueUnary(Response{PongResponse{}});
        auto mismatch = yams::cli::run_sync(client.status(false), 2s);
        REQUIRE_FALSE(mismatch.has_value());
        CHECK(mismatch.error().code == ErrorCode::InvalidData);

        // Non-transient error returns immediately without retry
        transport->enqueueUnary(Error{ErrorCode::InvalidArgument, "bad request"});
        auto nonTrans = yams::cli::run_sync(client.status(false), 2s);
        REQUIRE_FALSE(nonTrans.has_value());
        CHECK(nonTrans.error().code == ErrorCode::InvalidArgument);

        // Single transient error retries once (25ms) and succeeds
        transport->enqueueUnary(Error{ErrorCode::NetworkError, "Connection reset by peer"});
        transport->enqueueUnary(Response{st});
        auto retried = yams::cli::run_sync(client.status(false), 2s);
        REQUIRE(retried.has_value());
        CHECK(retried.value().ready);
    }
}

TEST_CASE("DaemonClient streaming search, list, and grep handlers",
          "[daemon][client][transport][streaming][catch2]") {
    SECTION("search accumulates header + chunks, enforces limit, and propagates errors") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        SearchResponse hdr;
        hdr.totalCount = 5;
        hdr.elapsed = 12ms;
        hdr.queryInfo = "hdr-query";
        hdr.searchStats["phase"] = "init";
        hdr.results.push_back(SearchResult{.id = "1", .path = "a.txt", .score = 1.0});

        SearchResponse chunk1;
        chunk1.totalCount = 5;
        chunk1.queryInfo = "chunk-query";
        chunk1.searchStats["hits"] = "3";
        chunk1.results.push_back(SearchResult{.id = "2", .path = "b.txt", .score = 0.9});
        chunk1.results.push_back(SearchResult{.id = "3", .path = "c.txt", .score = 0.8});

        SearchRequest req;
        req.limit = 2; // Should cap at 2 results
        transport->enqueueStream(StreamScript{
            .header = Response{hdr},
            .chunks = {{Response{chunk1}, true}},
        });
        auto ok = yams::cli::run_sync(client.call<SearchRequest>(req), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().results.size() == 2);
        CHECK(ok.value().totalCount == 5);
        CHECK(ok.value().queryInfo == "chunk-query");
        CHECK(ok.value().searchStats.at("hits") == "3");

        // Header ErrorResponse
        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::InvalidArgument, .message = "bad q"}},
        });
        auto hdrErr = yams::cli::run_sync(client.search(SearchRequest{}), 2s);
        REQUIRE_FALSE(hdrErr.has_value());
        CHECK(hdrErr.error().code == ErrorCode::InvalidArgument);

        // Chunk ErrorResponse
        transport->enqueueStream(StreamScript{
            .header = Response{SearchResponse{}},
            .chunks = {{Response{
                            ErrorResponse{.code = ErrorCode::Timeout, .message = "chunk timeout"}},
                        true}},
        });
        auto chunkErr = yams::cli::run_sync(client.search(SearchRequest{}), 2s);
        REQUIRE_FALSE(chunkErr.has_value());
        CHECK(chunkErr.error().code == ErrorCode::Timeout);

        // onError callback and transport return error
        transport->enqueueStream(StreamScript{
            .callbackError = Error{ErrorCode::NetworkError, "stream broke"},
        });
        auto cbErr = yams::cli::run_sync(client.search(SearchRequest{}), 2s);
        REQUIRE_FALSE(cbErr.has_value());
        CHECK(cbErr.error().code == ErrorCode::NetworkError);

        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::Timeout, "transport timeout"},
        });
        auto trErr = yams::cli::run_sync(client.search(SearchRequest{}), 2s);
        REQUIRE_FALSE(trErr.has_value());
        CHECK(trErr.error().code == ErrorCode::Timeout);
    }

    SECTION("list accumulates header + chunks, enforces limit, handles StatusResponse and IPC "
            "rewrites") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        ListResponse hdr;
        hdr.totalCount = 4;
        hdr.queryInfo = "list-hdr";
        hdr.listStats["k1"] = "v1";
        hdr.items.push_back(ListEntry{.hash = "h1", .path = "p1"});

        ListResponse chunk;
        chunk.totalCount = 4;
        chunk.queryInfo = "list-chunk";
        chunk.listStats["k2"] = "v2";
        chunk.items.push_back(ListEntry{.hash = "h2", .path = "p2"});
        chunk.items.push_back(ListEntry{.hash = "h3", .path = "p3"});

        ListRequest req;
        req.limit = 2;
        transport->enqueueStream(StreamScript{
            .header = Response{hdr},
            .chunks = {{Response{chunk}, true}},
        });
        auto ok = yams::cli::run_sync(client.call<ListRequest>(req), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().items.size() == 2);
        CHECK(ok.value().queryInfo == "list-chunk");
        CHECK(ok.value().listStats.at("k2") == "v2");

        // Header ErrorResponse
        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::PermissionDenied, .message = "nope"}},
        });
        auto hdrErr = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE_FALSE(hdrErr.has_value());
        CHECK(hdrErr.error().code == ErrorCode::PermissionDenied);

        // Chunk ErrorResponse
        transport->enqueueStream(StreamScript{
            .header = Response{ListResponse{}},
            .chunks = {{Response{
                            ErrorResponse{.code = ErrorCode::InternalError, .message = "boom"}},
                        true}},
        });
        auto chunkErr = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE_FALSE(chunkErr.has_value());
        CHECK(chunkErr.error().code == ErrorCode::InternalError);

        // StatusResponse with empty overallStatus and retryAfterMs == 0
        StatusResponse notReadyStatus;
        notReadyStatus.ready = false;
        notReadyStatus.overallStatus = "";
        notReadyStatus.retryAfterMs = 0;
        transport->enqueueStream(StreamScript{.header = Response{notReadyStatus}});
        auto stErr = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE_FALSE(stErr.has_value());
        CHECK(stErr.error().code == ErrorCode::InvalidState);
        CHECK(stErr.error().message.find("try again shortly") != std::string::npos);

        // IPC failure rewrite on transport return error and handler onError
        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "[ipc:timeout] read timed out"},
        });
        auto rewritten1 = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE_FALSE(rewritten1.has_value());
        CHECK(rewritten1.error().code == ErrorCode::InvalidState);
        CHECK(rewritten1.error().message.find("try again shortly") != std::string::npos);

        transport->enqueueStream(StreamScript{
            .callbackError =
                Error{ErrorCode::NetworkError, "[ipc:reset_or_broken_pipe] peer reset"},
        });
        auto rewritten2 = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE_FALSE(rewritten2.has_value());
        CHECK(rewritten2.error().code == ErrorCode::InvalidState);
    }

    SECTION(
        "grep accumulates header + chunks, enforces per-file maxMatches, and propagates errors") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        GrepResponse hdr;
        hdr.totalMatches = 3;
        hdr.filesSearched = 2;
        hdr.regexMatches = 3;
        hdr.executionTimeMs = 5;
        hdr.queryInfo = "grep-hdr";
        hdr.searchStats["mode"] = "regex";
        hdr.filesWith = {"a.cpp"};
        hdr.pathsOnly = {"a.cpp"};
        hdr.matches.push_back(GrepMatch{.file = "a.cpp", .lineNumber = 1, .line = "hit1"});
        hdr.matches.push_back(GrepMatch{.file = "a.cpp", .lineNumber = 2, .line = "hit2"});

        GrepResponse chunk;
        chunk.totalMatches = 4;
        chunk.filesSearched = 3;
        chunk.regexMatches = 4;
        chunk.semanticMatches = 1;
        chunk.executionTimeMs = 9;
        chunk.queryInfo = "grep-chunk";
        chunk.searchStats["extra"] = "yes";
        chunk.filesWith = {"b.cpp"};
        chunk.filesWithout = {"c.cpp"};
        chunk.pathsOnly = {"b.cpp"};
        chunk.matches.push_back(GrepMatch{.file = "a.cpp", .lineNumber = 3, .line = "hit3"});
        chunk.matches.push_back(GrepMatch{.file = "b.cpp", .lineNumber = 1, .line = "hit4"});

        GrepRequest req;
        req.maxMatches = 1; // Enforce 1 match per file
        transport->enqueueStream(StreamScript{
            .header = Response{hdr},
            .chunks = {{Response{chunk}, true}},
        });
        auto ok = yams::cli::run_sync(client.call<GrepRequest>(req), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().matches.size() == 2); // 1 from a.cpp, 1 from b.cpp
        CHECK(ok.value().totalMatches == 4);
        CHECK(ok.value().filesSearched == 3);
        CHECK(ok.value().semanticMatches == 1);
        CHECK(ok.value().filesWith.size() == 2);
        CHECK(ok.value().filesWithout.size() == 1);
        CHECK(ok.value().pathsOnly.size() == 2);

        // Header and chunk errors
        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::InvalidArgument, .message = "bad regex"}},
        });
        auto hdrErr = yams::cli::run_sync(client.grep(GrepRequest{}), 2s);
        REQUIRE_FALSE(hdrErr.has_value());
        CHECK(hdrErr.error().code == ErrorCode::InvalidArgument);

        transport->enqueueStream(StreamScript{
            .header = Response{GrepResponse{}},
            .chunks = {{Response{ErrorResponse{.code = ErrorCode::InternalError,
                                               .message = "grep fail"}},
                        true}},
        });
        auto chunkErr = yams::cli::run_sync(client.grep(GrepRequest{}), 2s);
        REQUIRE_FALSE(chunkErr.has_value());
        CHECK(chunkErr.error().code == ErrorCode::InternalError);

        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "grep transport err"},
        });
        auto trErr = yams::cli::run_sync(client.grep(GrepRequest{}), 2s);
        REQUIRE_FALSE(trErr.has_value());
        CHECK(trErr.error().code == ErrorCode::NetworkError);
    }
}

TEST_CASE("DaemonClient get, getToStdout, and getToFile",
          "[daemon][client][transport][get][catch2]") {
    SECTION("get accumulates chunks, decodes valid framed payload, and rejects corrupt payload") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport);

        GetResponse hdr;
        hdr.hash = "abc123";
        hdr.content = "hello ";
        GetResponse chunk;
        chunk.content = "world";
        transport->enqueueStream(StreamScript{
            .header = Response{hdr},
            .chunks = {{Response{chunk}, true}},
        });
        auto ok = yams::cli::run_sync(client.get(GetRequest{}), 2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().hash == "abc123");
        CHECK(ok.value().content == "hello world");

        // Compressed valid framed payload
        const std::string plain = "compressed document body for transport test";
        auto encoded = compression::encodeFramedPayload(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(plain.data()), plain.size()));
        REQUIRE(encoded.has_value());
        GetResponse compResp;
        compResp.compressed = true;
        compResp.content.assign(reinterpret_cast<const char*>(encoded.value().data()),
                                encoded.value().size());
        transport->enqueueStream(StreamScript{.header = Response{compResp}});
        auto decoded = yams::cli::run_sync(client.get(GetRequest{}), 2s);
        REQUIRE(decoded.has_value());
        CHECK_FALSE(decoded.value().compressed);
        CHECK(decoded.value().content == plain);

        // Corrupt compressed payload returns decode error
        GetResponse badComp;
        badComp.compressed = true;
        badComp.content = "not-a-valid-frame";
        transport->enqueueStream(StreamScript{.header = Response{badComp}});
        auto badDecoded = yams::cli::run_sync(client.get(GetRequest{}), 2s);
        REQUIRE_FALSE(badDecoded.has_value());
        CHECK(badDecoded.error().message.find("Could not decode document content") !=
              std::string::npos);

        // ErrorResponse in header & chunk + transport error
        transport->enqueueStream(StreamScript{
            .header = Response{ErrorResponse{.code = ErrorCode::NotFound, .message = "no doc"}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.get(GetRequest{}), 2s).has_value());

        transport->enqueueStream(StreamScript{
            .header = Response{GetResponse{}},
            .chunks = {{Response{ErrorResponse{.code = ErrorCode::InternalError,
                                               .message = "chunk err"}},
                        true}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.get(GetRequest{}), 2s).has_value());

        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "get net err"},
        });
        CHECK_FALSE(yams::cli::run_sync(client.get(GetRequest{}), 2s).has_value());
    }

    SECTION("getToStdout and getToFile handle metadataOnly, multi-chunk, maxBytes, and errors") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport, 0ms, /*singleUse=*/true);

        // metadataOnly early exit
        GetInitRequest metaReq;
        metaReq.metadataOnly = true;
        transport->enqueueUnary(Response{GetInitResponse{.transferId = 1, .totalSize = 10}});
        REQUIRE(yams::cli::run_sync(client.getToStdout(metaReq), 2s).has_value());

        // Multi-chunk getToStdout with maxBytes cap + singleUse disconnect
        GetInitRequest stdoutReq;
        stdoutReq.maxBytes = 7;
        stdoutReq.chunkSize = 4;
        transport->enqueueUnary(
            Response{GetInitResponse{.transferId = 9, .totalSize = 100, .chunkSize = 4}});
        transport->enqueueUnary(Response{GetChunkResponse{.data = "abcd", .bytesRemaining = 96}});
        transport->enqueueUnary(Response{GetChunkResponse{.data = "efg", .bytesRemaining = 93}});
        transport->enqueueUnary(Response{SuccessResponse{}});
        {
            StdoutCapture cap;
            auto res = yams::cli::run_sync(client.getToStdout(stdoutReq), 2s);
            REQUIRE(res.has_value());
            CHECK(cap.oss.str() == "abcdefg");
        }

        // getToFile writes chunks to disk
        struct TempDirGuard {
            fs::path path;
            ~TempDirGuard() {
                std::error_code ec;
                fs::remove_all(path, ec);
            }
        } tmpDirGuard{yams::test::make_temp_dir("yams_dc_getfile_")};
        const auto& tmpDir = tmpDirGuard.path;
        const auto outPath = tmpDir / "out.bin";
        GetInitRequest fileReq;
        fileReq.chunkSize = 5;
        transport->enqueueUnary(
            Response{GetInitResponse{.transferId = 10, .totalSize = 8, .chunkSize = 5}});
        transport->enqueueUnary(Response{GetChunkResponse{.data = "hello", .bytesRemaining = 3}});
        transport->enqueueUnary(Response{GetChunkResponse{.data = "!!!", .bytesRemaining = 0}});
        transport->enqueueUnary(Response{SuccessResponse{}});
        auto fileRes = yams::cli::run_sync(client.getToFile(fileReq, outPath), 2s);
        REQUIRE(fileRes.has_value());
        {
            std::ifstream ifs(outPath, std::ios::binary);
            std::string content((std::istreambuf_iterator<char>(ifs)),
                                std::istreambuf_iterator<char>());
            CHECK(content == "hello!!!");
        }

        // getToFile error when output path cannot be opened
        transport->enqueueUnary(Response{GetInitResponse{.transferId = 12, .totalSize = 4}});
        auto badPathRes = yams::cli::run_sync(
            client.getToFile(GetInitRequest{}, tmpDir / "no_dir" / "f.bin"), 2s);
        REQUIRE_FALSE(badPathRes.has_value());
        CHECK(badPathRes.error().code == ErrorCode::WriteError);

        // getToFile metadataOnly
        transport->enqueueUnary(Response{GetInitResponse{.transferId = 13, .totalSize = 4}});
        REQUIRE(yams::cli::run_sync(client.getToFile(metaReq, outPath), 2s).has_value());
    }
}

TEST_CASE("DaemonClient ping, shutdown, and streamingAddDocument",
          "[daemon][client][transport][control][catch2]") {
    auto transport = std::make_shared<ScriptedTransport>();
    auto client = makeClient(transport);

    SECTION("ping handles header Pong, chunk Pong, ErrorResponse, unexpected response, and "
            "transport error") {
        transport->enqueueStream(StreamScript{.header = Response{PongResponse{}}});
        CHECK(yams::cli::run_sync(client.ping(), 2s).has_value());

        transport->enqueueStream(StreamScript{.chunks = {{Response{PongResponse{}}, true}}});
        CHECK(yams::cli::run_sync(client.ping(), 2s).has_value());

        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::InternalError, .message = "no pong"}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.ping(), 2s).has_value());

        transport->enqueueStream(StreamScript{.header = Response{SuccessResponse{}}});
        auto unexpected = yams::cli::run_sync(client.ping(), 2s);
        REQUIRE_FALSE(unexpected.has_value());
        CHECK(unexpected.error().code == ErrorCode::InvalidData);

        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "ping err"},
        });
        CHECK_FALSE(yams::cli::run_sync(client.ping(), 2s).has_value());
    }

    SECTION("shutdown handles success, ErrorResponse, and transport error") {
        transport->enqueueStream(StreamScript{.header = Response{SuccessResponse{}}});
        CHECK(yams::cli::run_sync(client.shutdown(true), 2s).has_value());

        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::PermissionDenied, .message = "denied"}},
        });
        auto err = yams::cli::run_sync(client.shutdown(false), 2s);
        REQUIRE_FALSE(err.has_value());
        CHECK(err.error().code == ErrorCode::PermissionDenied);

        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "shutdown err"},
        });
        CHECK_FALSE(yams::cli::run_sync(client.shutdown(true), 2s).has_value());
    }

    SECTION("streamingAddDocument handles unary header, chunked final, errors, StatusResponse, and "
            "transient retry") {
        // Unary in header
        transport->enqueueStream(
            StreamScript{.header = Response{AddDocumentResponse{.hash = "h-hdr"}}});
        auto hdrOk = yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s);
        REQUIRE(hdrOk.has_value());
        CHECK(hdrOk.value().hash == "h-hdr");

        // Interim chunk ignored, final chunk captured
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{AddDocumentResponse{.hash = "interim"}}, false},
                       {Response{AddDocumentResponse{.hash = "h-final"}}, true}},
        });
        auto chunkOk = yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s);
        REQUIRE(chunkOk.has_value());
        CHECK(chunkOk.value().hash == "h-final");

        // Missing response in stream
        transport->enqueueStream(StreamScript{.header = Response{SuccessResponse{}}});
        auto missing = yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s);
        REQUIRE_FALSE(missing.has_value());
        CHECK(missing.error().code == ErrorCode::InvalidData);

        // Header and chunk ErrorResponse
        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::InvalidArgument, .message = "bad doc"}},
        });
        CHECK_FALSE(
            yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s).has_value());

        transport->enqueueStream(StreamScript{
            .chunks = {{Response{
                            ErrorResponse{.code = ErrorCode::WriteError, .message = "disk full"}},
                        true}},
        });
        CHECK_FALSE(
            yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s).has_value());

        // StatusResponse in header and chunk (initializingRetryBudgetMs == 0)
        transport->enqueueStream(StreamScript{
            .header = Response{StatusResponse{.ready = false, .overallStatus = "starting"}},
        });
        auto stErr = yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s);
        REQUIRE_FALSE(stErr.has_value());
        CHECK(stErr.error().code == ErrorCode::InvalidState);

        // Transient transport failure followed by success (25ms retry)
        transport->enqueueStream(StreamScript{
            .callComplete = false,
            .returnResult = Error{ErrorCode::NetworkError, "Connection closed"},
        });
        transport->enqueueStream(
            StreamScript{.header = Response{AddDocumentResponse{.hash = "h-retry"}}});
        auto retried = yams::cli::run_sync(client.streamingAddDocument(AddDocumentRequest{}), 2s);
        REQUIRE(retried.has_value());
        CHECK(retried.value().hash == "h-retry");
    }
}

TEST_CASE("DaemonClient embeddings, repair, models, stats, and updateDocument streaming RPCs",
          "[daemon][client][transport][embeddings][catch2]") {
    auto transport = std::make_shared<ScriptedTransport>();
    auto client = makeClient(transport);

    SECTION(
        "generateEmbedding handles unary header, streamed progress + final, errors, and missing") {
        EmbeddingResponse er;
        er.embedding = {1.0f, 2.0f};
        er.dimensions = 2;
        transport->enqueueStream(StreamScript{.header = Response{er}});
        auto ok1 = yams::cli::run_sync(client.generateEmbedding(GenerateEmbeddingRequest{}), 2s);
        REQUIRE(ok1.has_value());
        CHECK(ok1.value().dimensions == 2);

        EmbeddingEvent ev;
        ev.modelName = "m1";
        ev.processed = 1;
        ev.total = 1;
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ev}, false}, {Response{er}, true}},
        });
        auto ok2 = yams::cli::run_sync(client.generateEmbedding(GenerateEmbeddingRequest{}), 2s);
        REQUIRE(ok2.has_value());
        CHECK(ok2.value().embedding.size() == 2);

        transport->enqueueStream(StreamScript{
            .header = Response{ErrorResponse{.code = ErrorCode::NotFound, .message = "no model"}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.generateEmbedding(GenerateEmbeddingRequest{}), 2s)
                        .has_value());

        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ErrorResponse{.code = ErrorCode::InternalError, .message = "oom"}},
                        true}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.generateEmbedding(GenerateEmbeddingRequest{}), 2s)
                        .has_value());

        transport->enqueueStream(StreamScript{});
        auto missing =
            yams::cli::run_sync(client.generateEmbedding(GenerateEmbeddingRequest{}), 2s);
        REQUIRE_FALSE(missing.has_value());
        CHECK(missing.error().code == ErrorCode::InvalidData);
    }

    SECTION("generateBatchEmbeddings handles unary, partial chunks, and GetInitResponse download "
            "handle") {
        // Unary in header
        BatchEmbeddingResponse br;
        br.dimensions = 2;
        br.successCount = 1;
        br.embeddings = {{0.5f, 1.5f}};
        transport->enqueueStream(StreamScript{.header = Response{br}});
        auto ok1 = yams::cli::run_sync(client.generateBatchEmbeddings(BatchEmbeddingRequest{}), 2s);
        REQUIRE(ok1.has_value());
        CHECK(ok1.value().embeddings.size() == 1);

        // Streaming partial accumulation + final summary
        BatchEmbeddingResponse part1;
        part1.dimensions = 2;
        part1.embeddings = {{1.0f, 2.0f}};
        BatchEmbeddingResponse finalSummary;
        finalSummary.dimensions = 2;
        finalSummary.modelUsed = "test-model";
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{EmbeddingEvent{.modelName = "test-model"}}, false},
                       {Response{part1}, false},
                       {Response{finalSummary}, true}},
        });
        auto ok2 =
            yams::cli::run_sync(client.streamingBatchEmbeddings(BatchEmbeddingRequest{}), 2s);
        REQUIRE(ok2.has_value());
        CHECK(ok2.value().embeddings.size() == 1);
        CHECK(ok2.value().modelUsed == "test-model");

        // GetInitResponse handle download path (2 vectors of dim 2 = 4 floats = 16 bytes)
        std::vector<float> floats = {1.0f, 2.0f, 3.0f, 4.0f};
        std::string raw(floats.size() * sizeof(float), '\0');
        std::memcpy(raw.data(), floats.data(), raw.size());
        GetInitResponse handle;
        handle.transferId = 77;
        handle.totalSize = raw.size();
        handle.chunkSize = 8;
        handle.metadata["dim"] = "2";
        handle.metadata["count"] = "2";
        handle.metadata["model"] = "blob-model";

        transport->enqueueStream(StreamScript{.chunks = {{Response{handle}, true}}});
        transport->enqueueUnary(
            Response{GetChunkResponse{.data = raw.substr(0, 8), .bytesRemaining = 8}});
        transport->enqueueUnary(
            Response{GetChunkResponse{.data = raw.substr(8, 8), .bytesRemaining = 0}});
        transport->enqueueUnary(Response{SuccessResponse{}});
        auto ok3 =
            yams::cli::run_sync(client.streamingBatchEmbeddings(BatchEmbeddingRequest{}), 2s);
        REQUIRE(ok3.has_value());
        CHECK(ok3.value().dimensions == 2);
        CHECK(ok3.value().successCount == 2);
        CHECK(ok3.value().modelUsed == "blob-model");
        REQUIRE(ok3.value().embeddings.size() == 2);
        CHECK(ok3.value().embeddings[1][1] == 4.0f);

        // Handle error paths: missing metadata & size mismatch
        GetInitResponse badMeta;
        badMeta.transferId = 0;
        badMeta.totalSize = 0;
        transport->enqueueStream(StreamScript{.chunks = {{Response{badMeta}, true}}});
        auto badMetaRes =
            yams::cli::run_sync(client.streamingBatchEmbeddings(BatchEmbeddingRequest{}), 2s);
        REQUIRE_FALSE(badMetaRes.has_value());
        CHECK(badMetaRes.error().code == ErrorCode::InvalidData);

        GetInitResponse shortHandle;
        shortHandle.transferId = 0;
        shortHandle.totalSize = 4;
        shortHandle.metadata["dim"] = "2";
        shortHandle.metadata["count"] = "2";
        transport->enqueueStream(StreamScript{.chunks = {{Response{shortHandle}, true}}});
        transport->enqueueUnary(Response{GetChunkResponse{.data = "1234", .bytesRemaining = 0}});
        auto shortRes =
            yams::cli::run_sync(client.streamingBatchEmbeddings(BatchEmbeddingRequest{}), 2s);
        REQUIRE_FALSE(shortRes.has_value());
        CHECK(shortRes.error().code == ErrorCode::InvalidData);
    }

    SECTION("streamingEmbedDocuments, call(EmbedDocumentsRequest), and callEvents") {
        EmbedDocumentsResponse fin;
        fin.embedded = 3;
        transport->enqueueStream(StreamScript{.header = Response{fin}});
        auto ok1 = yams::cli::run_sync(client.call(EmbedDocumentsRequest{}), 2s);
        REQUIRE(ok1.has_value());
        CHECK(ok1.value().embedded == 3);

        EmbeddingEvent ev;
        ev.modelName = "m2";
        ev.processed = 3;
        ev.total = 3;
        ev.success = 3;
        ev.inserted = 3;
        ev.phase = "completed";
        ev.message = "done";
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ev}, false}, {Response{fin}, true}},
        });
        {
            StdoutCapture cap;
            auto ok2 =
                yams::cli::run_sync(client.streamingEmbedDocuments(EmbedDocumentsRequest{}), 2s);
            REQUIRE(ok2.has_value());
            CHECK(cap.oss.str().find("[embed] model=m2") != std::string::npos);
        }

        // callEvents collects EmbeddingEvents
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ev}, false}, {Response{fin}, true}},
        });
        auto evRes = yams::cli::run_sync(client.callEvents(EmbedDocumentsRequest{}), 2s);
        REQUIRE(evRes.has_value());
        REQUIRE(evRes.value().size() == 1);
        CHECK(evRes.value()[0].modelName == "m2");

        // Error in callEvents
        transport->enqueueStream(StreamScript{
            .header =
                Response{ErrorResponse{.code = ErrorCode::InternalError, .message = "ev err"}},
        });
        CHECK_FALSE(
            yams::cli::run_sync(client.callEvents(EmbedDocumentsRequest{}), 2s).has_value());
    }

    SECTION("callRepair streams RepairEvents, invokes callbacks, and synthesizes empty response") {
        int eventCount = 0;
        int activityCount = 0;
        RepairEvent rev;
        rev.phase = "check";
        rev.message = "scanning";
        RepairResponse rfin;
        rfin.success = true;
        rfin.totalFailed = 0;
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{rev}, false}, {Response{rfin}, true}},
        });
        auto ok =
            yams::cli::run_sync(client.callRepair(
                                    RepairRequest{}, [&](const RepairEvent&) { ++eventCount; },
                                    [&]() { ++activityCount; }),
                                2s);
        REQUIRE(ok.has_value());
        CHECK(ok.value().success);
        CHECK(eventCount == 1);
        CHECK(activityCount == 2);

        // Empty stream synthesizes RepairResponse{.success = true}
        transport->enqueueStream(StreamScript{});
        auto synth = yams::cli::run_sync(client.call<RepairRequest>(RepairRequest{}), 2s);
        REQUIRE(synth.has_value());
        CHECK(synth.value().success);

        // Error in chunk
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ErrorResponse{.code = ErrorCode::InternalError,
                                               .message = "repair err"}},
                        true}},
        });
        CHECK_FALSE(yams::cli::run_sync(client.callRepair(RepairRequest{}), 2s).has_value());
    }

    SECTION("loadModel, unloadModel, getModelStatus, getStats, and updateDocument") {
        // loadModel unary + streaming with ModelLoadEvent
        ModelLoadResponse mlr{};
        mlr.success = true;
        mlr.modelName = "e5";
        transport->enqueueStream(StreamScript{.header = Response{mlr}});
        auto ml1 = yams::cli::run_sync(client.loadModel(LoadModelRequest{}), 2s);
        REQUIRE(ml1.has_value());
        CHECK(ml1.value().success);

        ModelLoadEvent ev1{
            .modelName = "e5", .phase = "loading", .bytesTotal = 100, .bytesLoaded = 50};
        ModelLoadEvent ev2{.modelName = "e5", .phase = "ready", .bytesTotal = 0, .bytesLoaded = 0};
        transport->enqueueStream(StreamScript{
            .chunks = {{Response{ev1}, false}, {Response{ev2}, false}, {Response{mlr}, true}},
        });
        auto ml2 = yams::cli::run_sync(client.loadModel(LoadModelRequest{}), 2s);
        REQUIRE(ml2.has_value());
        CHECK(ml2.value().modelName == "e5");

        transport->enqueueStream(StreamScript{});
        CHECK_FALSE(yams::cli::run_sync(client.loadModel(LoadModelRequest{}), 2s).has_value());

        // unloadModel
        transport->enqueueStream(
            StreamScript{.header = Response{SuccessResponse{.message = "unloaded"}}});
        REQUIRE(yams::cli::run_sync(client.unloadModel(UnloadModelRequest{}), 2s).has_value());
        transport->enqueueStream(StreamScript{});
        CHECK_FALSE(yams::cli::run_sync(client.unloadModel(UnloadModelRequest{}), 2s).has_value());

        // getModelStatus
        transport->enqueueStream(StreamScript{.header = Response{ModelStatusResponse{}}});
        REQUIRE(yams::cli::run_sync(client.getModelStatus(ModelStatusRequest{}), 2s).has_value());
        transport->enqueueStream(StreamScript{
            .header = Response{ErrorResponse{.code = ErrorCode::NotFound, .message = "no status"}},
        });
        CHECK_FALSE(
            yams::cli::run_sync(client.getModelStatus(ModelStatusRequest{}), 2s).has_value());

        // getStats
        GetStatsResponse statsResp;
        statsResp.totalDocuments = 42;
        transport->enqueueStream(StreamScript{.header = Response{statsResp}});
        auto stRes = yams::cli::run_sync(client.getStats(GetStatsRequest{}), 2s);
        REQUIRE(stRes.has_value());
        CHECK(stRes.value().totalDocuments == 42);
        transport->enqueueStream(StreamScript{});
        CHECK_FALSE(yams::cli::run_sync(client.getStats(GetStatsRequest{}), 2s).has_value());

        // updateDocument
        UpdateDocumentResponse updResp;
        updResp.hash = "upd-hash";
        transport->enqueueStream(StreamScript{.header = Response{updResp}});
        auto updRes = yams::cli::run_sync(client.updateDocument(UpdateDocumentRequest{}), 2s);
        REQUIRE(updRes.has_value());
        CHECK(updRes.value().hash == "upd-hash");
        transport->enqueueStream(StreamScript{});
        CHECK_FALSE(
            yams::cli::run_sync(client.updateDocument(UpdateDocumentRequest{}), 2s).has_value());
    }
}

TEST_CASE("DaemonClient initializing retry budget works for unary and streaming requests",
          "[daemon][client][transport][retry][catch2]") {
    SECTION("unary sendRequest retries initializing ErrorResponse and succeeds") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport, /*initRetryBudget=*/1000ms);

        ErrorResponse initErr;
        initErr.code = ErrorCode::InvalidState;
        initErr.message = "Daemon not ready yet";
        initErr.retry = ErrorResponse::RetryInfo{10, "initializing"};
        transport->enqueueUnary(Response{initErr});
        transport->enqueueUnary(Response{CatResponse{.content = "ready-now"}});

        auto res = yams::cli::run_sync(client.cat(CatRequest{}), 2s);
        REQUIRE(res.has_value());
        CHECK(res.value().content == "ready-now");
        CHECK(transport->unaryCalls == 2);
    }

    SECTION("streaming sendRequestStreaming retries StatusResponse and succeeds") {
        auto transport = std::make_shared<ScriptedTransport>();
        auto client = makeClient(transport, /*initRetryBudget=*/1000ms);

        StatusResponse initStatus;
        initStatus.ready = false;
        initStatus.overallStatus = "initializing";
        initStatus.retryAfterMs = 10;
        transport->enqueueStream(StreamScript{.header = Response{initStatus}});
        transport->enqueueStream(
            StreamScript{.header = Response{ListResponse{.totalCount = 3, .queryInfo = "ok"}}});

        auto res = yams::cli::run_sync(client.list(ListRequest{}), 2s);
        REQUIRE(res.has_value());
        CHECK(res.value().totalCount == 3);
        CHECK(transport->streamingCalls == 2);
    }
}
