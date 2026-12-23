// SPDX-License-Identifier: GPL-3.0-or-later
// Clean-room Slice 2 benchmark: DaemonClient streaming collectors/RPCs,
// StreamingRequestProcessor paged cursors, and MCPServer tool dispatch/sendResponse.

#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/request_handler.h>
#include <yams/daemon/ipc/streaming_processor.h>
#include <yams/mcp/mcp_server.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <typeindex>
#include <unordered_map>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;
using namespace yams;
using namespace yams::daemon;
using namespace yams::mcp;

double usSince(Clock::time_point start) {
    return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

// ---------------------------------------------------------------------------
// Fixture data builders (deterministic)
// ---------------------------------------------------------------------------

ListResponse makeListPage(std::size_t pageIdx, std::size_t count, std::size_t total) {
    ListResponse r;
    r.totalCount = total;
    if (pageIdx == 0) {
        r.queryInfo = "list:all";
        r.listStats["engine"] = "metadata";
        r.changeSeq = 42;
        r.etag = "etag-42";
    }
    r.items.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        ListEntry e;
        const std::size_t idx = pageIdx * count + i;
        e.path =
            "/corpus/dir_" + std::to_string(idx % 16) + "/file_" + std::to_string(idx) + ".cpp";
        e.name = "file_" + std::to_string(idx) + ".cpp";
        e.hash = "hash_" + std::to_string(idx);
        e.size = 1024 + idx;
        r.items.push_back(std::move(e));
    }
    return r;
}

SearchResponse makeSearchPage(std::size_t pageIdx, std::size_t count, std::size_t total) {
    SearchResponse r;
    r.totalCount = total;
    r.elapsed = std::chrono::milliseconds(7);
    if (pageIdx == 0) {
        r.traceId = "trace-bench-0";
        r.queryInfo = "hybrid:bench";
        r.searchStats["hits"] = std::to_string(total);
    }
    r.results.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        SearchResult s;
        const std::size_t idx = pageIdx * count + i;
        s.id = "doc-" + std::to_string(idx);
        s.path = "/corpus/doc_" + std::to_string(idx) + ".md";
        s.title = "Doc " + std::to_string(idx);
        s.score = 1.0 / (1.0 + static_cast<double>(idx));
        s.snippet = "deterministic snippet payload for doc " + std::to_string(idx);
        r.results.push_back(std::move(s));
    }
    return r;
}

GrepResponse makeGrepPage(std::size_t pageIdx, std::size_t count, std::size_t total) {
    GrepResponse r;
    r.totalMatches = total;
    r.filesSearched = 32;
    r.regexMatches = total;
    r.executionTimeMs = 5;
    if (pageIdx == 0) {
        r.queryInfo = "grep:pattern";
        r.searchStats["mode"] = "regex";
    }
    r.matches.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        GrepMatch m;
        const std::size_t idx = pageIdx * count + i;
        m.file = "/corpus/src_" + std::to_string(idx % 16) + ".cpp";
        m.lineNumber = idx + 1;
        m.line = "int match_" + std::to_string(idx) + " = 42;";
        r.matches.push_back(std::move(m));
    }
    return r;
}

// ---------------------------------------------------------------------------
// Bench 1: Client streaming collectors (List / Search / Grep)
// ---------------------------------------------------------------------------
struct CollectorBenchResult {
    double usPerOp{0.0};
    std::uint64_t checksum{0};
};

CollectorBenchResult benchClientCollectors(std::size_t iters) {
    constexpr std::size_t kPages = 8;
    constexpr std::size_t kPerPage = 32;
    constexpr std::size_t kTotal = kPages * kPerPage;

    std::vector<Response> listPages;
    std::vector<Response> searchPages;
    std::vector<Response> grepPages;
    listPages.reserve(kPages);
    searchPages.reserve(kPages);
    grepPages.reserve(kPages);
    for (std::size_t p = 0; p < kPages; ++p) {
        listPages.emplace_back(makeListPage(p, kPerPage, kTotal));
        searchPages.emplace_back(makeSearchPage(p, kPerPage, kTotal));
        grepPages.emplace_back(makeGrepPage(p, kPerPage, kTotal));
    }

    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    for (std::size_t it = 0; it < iters; ++it) {
        DaemonClient::StreamingListHandler lh(false, 200);
        lh.onError(Error{ErrorCode::NetworkError, "transient eof"});
        lh.onHeaderReceived(listPages[0]);
        for (std::size_t p = 1; p < kPages; ++p) {
            if (!lh.onChunkReceived(listPages[p], p + 1 == kPages)) {
                break;
            }
        }
        lh.onComplete();
        auto lr = lh.getResults();
        if (lr) {
            acc += lr.value().items.size() + lr.value().changeSeq + lr.value().listStats.size();
        }

        DaemonClient::StreamingSearchHandler sh(false, 180);
        sh.onError(Error{ErrorCode::NetworkError, "transient eof"});
        sh.onHeaderReceived(searchPages[0]);
        for (std::size_t p = 1; p < kPages; ++p) {
            if (!sh.onChunkReceived(searchPages[p], p + 1 == kPages)) {
                break;
            }
        }
        sh.onComplete();
        auto sr = sh.getResults();
        if (sr) {
            acc += sr.value().results.size() + sr.value().searchStats.size();
        }

        DaemonClient::StreamingGrepHandler gh(false, 8);
        gh.onError(Error{ErrorCode::NetworkError, "transient eof"});
        gh.onHeaderReceived(grepPages[0]);
        for (std::size_t p = 1; p < kPages; ++p) {
            if (!gh.onChunkReceived(grepPages[p], p + 1 == kPages)) {
                break;
            }
        }
        gh.onComplete();
        auto gr = gh.getResults();
        if (gr) {
            acc += gr.value().matches.size() + gr.value().filesSearched;
        }
    }
    const double elapsedUs = usSince(t0);
    return {elapsedUs / static_cast<double>(iters), acc};
}

// ---------------------------------------------------------------------------
// Bench 2: Server-side StreamingRequestProcessor paged cursors
// ---------------------------------------------------------------------------
class BenchDelegateProcessor final : public RequestProcessor {
public:
    SearchResponse searchResp;
    ListResponse listResp;
    GrepResponse grepResp;

    BenchDelegateProcessor()
        : searchResp(makeSearchPage(0, 128, 128)), listResp(makeListPage(0, 128, 128)),
          grepResp(makeGrepPage(0, 128, 128)) {}

    boost::asio::awaitable<Response> process(const Request& req) override {
        if (std::holds_alternative<SearchRequest>(req)) {
            co_return Response{searchResp};
        }
        if (std::holds_alternative<ListRequest>(req)) {
            co_return Response{listResp};
        }
        if (std::holds_alternative<GrepRequest>(req)) {
            co_return Response{grepResp};
        }
        co_return Response{SuccessResponse{"ok"}};
    }
};

struct SrpBenchResult {
    double usPerOp{0.0};
    std::uint64_t checksum{0};
};

SrpBenchResult benchStreamingProcessor(std::size_t iters) {
    boost::asio::io_context io;
    auto delegate = std::make_shared<BenchDelegateProcessor>();
    RequestHandler::Config cfg;
    cfg.worker_executor = io.get_executor();
    cfg.chunk_size = 2048; // Force deterministic multi-page cursoring
    StreamingRequestProcessor proc(delegate, cfg);

    auto driveRequest = [&](Request req) -> std::uint64_t {
        std::uint64_t totalItems = 0;
        auto fut = boost::asio::co_spawn(io, proc.process_streaming(std::move(req)),
                                         boost::asio::use_future);
        io.run();
        io.restart();
        auto imm = fut.get();
        if (imm.has_value()) {
            if (auto* s = std::get_if<SearchResponse>(&*imm))
                return s->results.size();
            if (auto* l = std::get_if<ListResponse>(&*imm))
                return l->items.size();
            if (auto* g = std::get_if<GrepResponse>(&*imm))
                return g->matches.size();
            return 0;
        }
        for (;;) {
            auto cfut = boost::asio::co_spawn(io, proc.next_chunk(), boost::asio::use_future);
            io.run();
            io.restart();
            auto ch = cfut.get();
            if (auto* s = std::get_if<SearchResponse>(&ch.data)) {
                totalItems += s->results.size();
            } else if (auto* l = std::get_if<ListResponse>(&ch.data)) {
                totalItems += l->items.size();
            } else if (auto* g = std::get_if<GrepResponse>(&ch.data)) {
                totalItems += g->matches.size();
            }
            if (ch.is_last_chunk) {
                break;
            }
        }
        return totalItems;
    };

    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    for (std::size_t it = 0; it < iters; ++it) {
        acc += driveRequest(Request{SearchRequest{}});
        acc += driveRequest(Request{ListRequest{}});
        acc += driveRequest(Request{GrepRequest{}});
    }
    const double elapsedUs = usSince(t0);
    return {elapsedUs / static_cast<double>(iters), acc};
}

// ---------------------------------------------------------------------------
// Bench 3 & 4: ScriptedDaemonTransport for DaemonClient RPCs + MCPServer
// ---------------------------------------------------------------------------
class ScriptedBenchTransport final : public IClientTransport {
public:
    ScriptedBenchTransport()
        : listResp_(makeListPage(0, 32, 32)), searchResp_(makeSearchPage(0, 32, 32)),
          grepResp_(makeGrepPage(0, 32, 32)), payloadBytes_(4096, 'Z') {}

    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request request) override {
        co_return dispatchUnary(request);
    }

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request request, const HeaderCallback& onHeader,
                           const ChunkCallback& onChunk, const ErrorCallback& onError,
                           const CompleteCallback& onComplete) override {
        if (std::holds_alternative<AddDocumentRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            AddDocumentResponse fin{};
            fin.hash = "deadbeef";
            fin.path = "/tmp/doc.txt";
            fin.size = 128;
            if (onChunk)
                (void)onChunk(Response{std::move(fin)}, true);
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }
        if (std::holds_alternative<GenerateEmbeddingRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            EmbeddingResponse fin{};
            fin.dimensions = 4;
            fin.embedding = {0.1f, 0.2f, 0.3f, 0.4f};
            fin.modelUsed = "bench-model";
            if (onChunk)
                (void)onChunk(Response{std::move(fin)}, true);
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }
        if (std::holds_alternative<BatchEmbeddingRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            BatchEmbeddingResponse p1{};
            p1.dimensions = 4;
            p1.embeddings = {{1.0f, 2.0f, 3.0f, 4.0f}};
            BatchEmbeddingResponse p2{};
            p2.dimensions = 4;
            p2.modelUsed = "bench-model";
            p2.embeddings = {{5.0f, 6.0f, 7.0f, 8.0f}};
            if (onChunk) {
                (void)onChunk(Response{std::move(p1)}, false);
                (void)onChunk(Response{std::move(p2)}, true);
            }
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }
        if (std::holds_alternative<EmbedDocumentsRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            EmbeddingEvent ev{};
            ev.modelName = "bench-model";
            ev.phase = "running";
            ev.processed = 1;
            ev.total = 1;
            EmbedDocumentsResponse fin{};
            fin.requested = 1;
            fin.embedded = 1;
            if (onChunk) {
                (void)onChunk(Response{std::move(ev)}, false);
                (void)onChunk(Response{std::move(fin)}, true);
            }
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }
        if (std::holds_alternative<RepairRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            RepairEvent ev{};
            ev.phase = "scan";
            ev.processed = 10;
            ev.total = 10;
            RepairResponse fin{};
            fin.success = true;
            if (onChunk) {
                (void)onChunk(Response{std::move(ev)}, false);
                (void)onChunk(Response{std::move(fin)}, true);
            }
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }
        if (std::holds_alternative<LoadModelRequest>(request)) {
            if (onHeader)
                onHeader(Response{SuccessResponse{"started"}});
            ModelLoadResponse fin{};
            fin.success = true;
            fin.modelName = "bench-model";
            if (onChunk)
                (void)onChunk(Response{std::move(fin)}, true);
            if (onComplete)
                onComplete();
            co_return Result<void>();
        }

        auto res = dispatchUnary(request);
        if (!res) {
            if (onError)
                onError(res.error());
            co_return res.error();
        }
        if (onHeader)
            onHeader(res.value());
        if (onComplete)
            onComplete();
        co_return Result<void>();
    }

private:
    Result<Response> dispatchUnary(const Request& request) {
        if (std::holds_alternative<ListRequest>(request))
            return Response{listResp_};
        if (std::holds_alternative<SearchRequest>(request))
            return Response{searchResp_};
        if (std::holds_alternative<GrepRequest>(request))
            return Response{grepResp_};
        if (std::holds_alternative<GetInitRequest>(request)) {
            GetInitResponse ir{};
            ir.transferId = 7;
            ir.totalSize = payloadBytes_.size();
            ir.chunkSize = 1024;
            return Response{std::move(ir)};
        }
        if (auto* gcr = std::get_if<GetChunkRequest>(&request)) {
            GetChunkResponse cr{};
            const std::size_t off = static_cast<std::size_t>(gcr->offset);
            const std::size_t len = std::min<std::size_t>(gcr->length, payloadBytes_.size() - off);
            cr.data = payloadBytes_.substr(off, len);
            cr.bytesRemaining = payloadBytes_.size() - (off + len);
            return Response{std::move(cr)};
        }
        if (std::holds_alternative<GetEndRequest>(request)) {
            return Response{SuccessResponse{"ended"}};
        }
        if (std::holds_alternative<StatusRequest>(request)) {
            StatusResponse sr{};
            sr.running = true;
            sr.ready = true;
            sr.overallStatus = "ready";
            return Response{std::move(sr)};
        }
        return Response{SuccessResponse{"ok"}};
    }

    ListResponse listResp_;
    SearchResponse searchResp_;
    GrepResponse grepResp_;
    std::string payloadBytes_;
};

struct RpcBenchResult {
    double usPerOp{0.0};
    std::uint64_t checksum{0};
};

RpcBenchResult benchDaemonStreamingRpcs(std::size_t iters) {
    auto transport = std::make_shared<ScriptedBenchTransport>();
    ClientConfig cfg;
    cfg.transport = transport;
    cfg.autoStart = false;
    cfg.enableChunkedResponses = true;
    cfg.socketPath = "/tmp/yams-bench-no-socket.sock";
    DaemonClient client(cfg);

    const auto tmpOut = std::filesystem::temp_directory_path() / "yams_slice2_bench_get_out.bin";

    auto runAll = [&]() -> boost::asio::awaitable<std::uint64_t> {
        std::uint64_t acc = 0;
        for (std::size_t it = 0; it < iters; ++it) {
            if (auto r = co_await client.streamingList(ListRequest{}))
                acc += r.value().items.size();
            if (auto r = co_await client.streamingSearch(SearchRequest{}))
                acc += r.value().results.size();
            if (auto r = co_await client.streamingGrep(GrepRequest{}))
                acc += r.value().matches.size();
            if (auto r = co_await client.streamingAddDocument(AddDocumentRequest{}))
                acc += r.value().size;
            if (auto r = co_await client.generateEmbedding(GenerateEmbeddingRequest{}))
                acc += r.value().dimensions;
            if (auto r = co_await client.streamingBatchEmbeddings(BatchEmbeddingRequest{}))
                acc += r.value().successCount;
            if (auto r = co_await client.callEvents(EmbedDocumentsRequest{}))
                acc += r.value().size();
            std::size_t repEvents = 0;
            if (auto r = co_await client.callRepair(RepairRequest{},
                                                    [&](const RepairEvent&) { ++repEvents; })) {
                acc += repEvents + (r.value().success ? 1 : 0);
            }
            if (auto r = co_await client.loadModel(LoadModelRequest{}))
                acc += r.value().success ? 1 : 0;
            if (auto r = co_await client.getToFile(GetInitRequest{}, tmpOut))
                acc += 4096;
        }
        co_return acc;
    };

    const auto t0 = Clock::now();
    auto fut = boost::asio::co_spawn(GlobalIOContext::global_executor(), runAll(),
                                     boost::asio::use_future);
    const std::uint64_t acc = fut.get();
    const double elapsedUs = usSince(t0);
    std::error_code ec;
    std::filesystem::remove(tmpOut, ec);
    return {elapsedUs / static_cast<double>(iters), acc};
}

class NullBenchMcpTransport final : public ITransport {
public:
    void send(const json&) override {}
    MessageResult receive() override {
        return Error{ErrorCode::NotImplemented, "NullBenchMcpTransport"};
    }
    bool isConnected() const override { return false; }
    void close() override {}
    TransportState getState() const override { return TransportState::Disconnected; }
};

struct McpBenchResult {
    double dispatchUsPerOp{0.0};
    double concurrentUsPerBatch{0.0};
    std::uint64_t checksum{0};
};

McpBenchResult benchMcpDispatch(std::size_t iters, std::size_t concurrentBatches) {
    auto daemonTransport = std::make_shared<ScriptedBenchTransport>();
    auto server = std::make_shared<MCPServer>(std::make_unique<NullBenchMcpTransport>());
    ClientConfig cfg;
    cfg.transport = daemonTransport;
    cfg.autoStart = false;
    cfg.socketPath = "/tmp/yams-bench-mcp-no-socket.sock";
    cfg.requestTimeout = std::chrono::milliseconds(2000);
    server->testConfigureDaemonClient(cfg);

    const json searchReq = {
        {"jsonrpc", "2.0"},
        {"id", 1},
        {"method", "tools/call"},
        {"params", {{"name", "search"}, {"arguments", {{"query", "bench"}, {"limit", 10}}}}}};
    const json listReq = {{"jsonrpc", "2.0"},
                          {"id", 2},
                          {"method", "tools/call"},
                          {"params", {{"name", "list"}, {"arguments", {{"limit", 10}}}}}};

    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    for (std::size_t i = 0; i < iters; ++i) {
        auto r1 = server->processMessage(searchReq);
        if (r1 && r1.value().contains("result"))
            acc += 1;
        auto r2 = server->processMessage(listReq);
        if (r2 && r2.value().contains("result"))
            acc += 1;
    }
    const double dispatchUs = usSince(t0) / static_cast<double>(iters * 2);

    // Concurrent coroutine fanout on GlobalIOContext
    constexpr std::size_t kConc = 16;
    const std::string searchToolName = "search";
    const json searchArgs = {{"query", "bench"}, {"limit", 10}};
    const auto t1 = Clock::now();
    for (std::size_t b = 0; b < concurrentBatches; ++b) {
        std::vector<std::future<json>> futs;
        futs.reserve(kConc);
        for (std::size_t c = 0; c < kConc; ++c) {
            futs.push_back(boost::asio::co_spawn(
                GlobalIOContext::global_executor(),
                server->testCallToolAsync(searchToolName, searchArgs), boost::asio::use_future));
        }
        for (auto& f : futs) {
            auto res = f.get();
            if (res.is_object() && !res.contains("error")) {
                acc += 1;
            }
        }
    }
    const double concUs = usSince(t1) / static_cast<double>(concurrentBatches);

    server->testShutdown();
    return {dispatchUs, concUs, acc};
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);

    std::size_t collectorIters = 2000;
    std::size_t srpIters = 500;
    std::size_t rpcIters = 300;
    std::size_t mcpIters = 250;
    std::size_t concBatches = 40;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--scale" && i + 1 < argc) {
            const std::size_t s = static_cast<std::size_t>(std::stoul(argv[++i]));
            collectorIters *= s;
            srpIters *= s;
            rpcIters *= s;
            mcpIters *= s;
            concBatches *= s;
        }
    }

    const auto col = benchClientCollectors(collectorIters);
    const auto srp = benchStreamingProcessor(srpIters);
    const auto rpc = benchDaemonStreamingRpcs(rpcIters);
    const auto mcp = benchMcpDispatch(mcpIters, concBatches);

    std::ostringstream oracle;
    oracle << "col=" << col.checksum << ";srp=" << srp.checksum << ";rpc=" << rpc.checksum
           << ";mcp=" << mcp.checksum;

    json out = {
        {"stream_collectors_us_per_op", col.usPerOp},
        {"srp_paged_us_per_op", srp.usPerOp},
        {"daemon_streaming_rpc_us_per_op", rpc.usPerOp},
        {"mcp_dispatch_us_per_op", mcp.dispatchUsPerOp},
        {"mcp_concurrent_batch_us", mcp.concurrentUsPerBatch},
        {"oracle", oracle.str()},
    };
    std::cout << out.dump() << "\n";
    return 0;
}
