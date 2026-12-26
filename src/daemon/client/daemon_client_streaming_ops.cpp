// SPDX-License-Identifier: GPL-3.0-or-later
// Split from daemon_client.cpp: streaming response handlers, streaming RPCs, and thin RPC wrappers
#include "daemon_client_helpers.hpp"

#include <yams/common/fs_utils.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/ipc_failure.h>
#include <yams/daemon/client/streaming_handlers.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace yams::daemon {

namespace {

using detail::makeErrorFromResponse;
using detail::makeNotReadyErrorFromStatus;

// Uniform error/not-ready decoder shared by every streaming collector so no RPC
// silently drops ErrorResponse or StatusResponse frames during startup/degradation.
bool consumeErrorOrStatus(const Response& r, std::string_view operation,
                          std::optional<Error>& outError) {
    if (const auto* err = std::get_if<ErrorResponse>(&r)) {
        outError = makeErrorFromResponse(*err);
        return true;
    }
    if (const auto* status = std::get_if<StatusResponse>(&r)) {
        outError = makeNotReadyErrorFromStatus(*status, operation);
        return true;
    }
    return false;
}

template <typename VecT, typename SrcVecT>
bool appendCapped(VecT& dest, const SrcVecT& src, size_t limit, size_t& count) {
    if (limit == 0) {
        dest.insert(dest.end(), src.begin(), src.end());
        count += src.size();
        return true;
    }
    if (count >= limit) {
        return src.empty();
    }
    const size_t avail = limit - count;
    const size_t take = std::min(src.size(), avail);
    dest.insert(dest.end(), src.begin(), src.begin() + static_cast<std::ptrdiff_t>(take));
    count += take;
    return take == src.size();
}

template <typename VecT> void reserveForHeader(VecT& dest, uint64_t totalCount, size_t limit) {
    if (totalCount > 0 && limit > 0) {
        dest.reserve(static_cast<size_t>(std::min<uint64_t>(totalCount, limit)));
    } else if (totalCount > 0) {
        dest.reserve(static_cast<size_t>(totalCount));
    } else {
        dest.reserve(100);
    }
}

void appendGrepMatches(std::vector<GrepMatch>& dest, const std::vector<GrepMatch>& src,
                       size_t perFileMax, std::unordered_map<std::string, size_t>& perFileCount) {
    for (const auto& m : src) {
        if (perFileMax > 0) {
            auto& cnt = perFileCount[m.file];
            if (cnt >= perFileMax) {
                continue;
            }
            ++cnt;
        }
        dest.push_back(m);
    }
}

// Generic event/final-frame streaming collector replacing per-RPC local Handler structs.
template <typename FinalRespT, typename OnChunkFn = std::nullptr_t>
class StreamCollector final : public DaemonClient::ChunkedResponseHandler {
public:
    explicit StreamCollector(std::string_view operation, OnChunkFn onChunk = nullptr,
                             bool requireLastFlag = true)
        : operation_(operation), onChunk_(std::move(onChunk)), requireLastFlag_(requireLastFlag) {}

    void onHeaderReceived(const Response& r) override {
        if constexpr (!std::is_void_v<FinalRespT>) {
            if (const auto* fin = std::get_if<FinalRespT>(&r)) {
                error_.reset();
                value_ = *fin;
                return;
            }
        }
        (void)consumeErrorOrStatus(r, operation_, error_);
    }

    bool onChunkReceived(const Response& r, bool isLast) override {
        if (consumeErrorOrStatus(r, operation_, error_)) {
            return false;
        }
        if constexpr (!std::is_same_v<OnChunkFn, std::nullptr_t>) {
            if (!onChunk_(r, isLast, value_)) {
                return false;
            }
        }
        if constexpr (!std::is_void_v<FinalRespT>) {
            if (const auto* fin = std::get_if<FinalRespT>(&r)) {
                if (!requireLastFlag_ || isLast) {
                    error_.reset();
                    value_ = *fin;
                }
            }
        }
        return true;
    }

    void onError(const Error& e) override { error_ = e; }

    const std::optional<Error>& error() const noexcept { return error_; }
    const std::optional<FinalRespT>& value() const noexcept
    requires(!std::is_void_v<FinalRespT>)
    {
        return value_;
    }

private:
    std::string_view operation_;
    OnChunkFn onChunk_;
    bool requireLastFlag_{true};
    std::optional<Error> error_;
    std::conditional_t<std::is_void_v<FinalRespT>, std::monostate, std::optional<FinalRespT>>
        value_;
};

template <typename FinalRespT, typename SendStreamFn>
boost::asio::awaitable<Result<FinalRespT>> executeUnaryStream(SendStreamFn sendStream, Request req,
                                                              std::string_view operation,
                                                              const char* missingMsg) {
    auto handler = std::make_shared<StreamCollector<FinalRespT>>(operation);
    auto r = co_await sendStream(req, handler);
    if (!r) {
        co_return r.error();
    }
    if (handler->error().has_value()) {
        co_return *handler->error();
    }
    if (handler->value().has_value()) {
        co_return *handler->value();
    }
    co_return Error{ErrorCode::InvalidData, missingMsg};
}

template <typename WriteFn>
boost::asio::awaitable<Result<void>>
downloadChunkedTransfer(DaemonClient& client, const GetInitResponse& ir, uint64_t maxBytes,
                        uint32_t fallbackChunkSize, WriteFn writeChunk) {
    uint64_t remaining = ir.totalSize;
    if (maxBytes > 0 && maxBytes < remaining) {
        remaining = maxBytes;
    }
    uint64_t offset = 0;
    const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : fallbackChunkSize;
    while (remaining > 0) {
        const auto ask = static_cast<uint32_t>(std::min<uint64_t>(remaining, step));
        auto cres =
            co_await client.call<GetChunkRequest>(GetChunkRequest{ir.transferId, offset, ask});
        if (!cres) {
            co_return cres.error();
        }
        const auto& chunk = cres.value();
        if (!chunk.data.empty()) {
            if (auto w = writeChunk(chunk.data); !w) {
                co_return w.error();
            }
        }
        const uint64_t wrote = chunk.data.size();
        if (wrote == 0 && chunk.bytesRemaining == remaining) {
            break;
        }
        offset += wrote;
        remaining = (remaining >= wrote) ? (remaining - wrote) : 0;
        if (chunk.bytesRemaining < remaining) {
            remaining = chunk.bytesRemaining;
        }
    }
    if (ir.transferId != 0) {
        (void)co_await client.call<GetEndRequest>(GetEndRequest{ir.transferId});
    }
    co_return Result<void>();
}

std::optional<Error> rewriteListTransportError(const Error& err) {
    auto kindOpt = yams::daemon::parseIpcFailureKind(err.message);
    if (!kindOpt) {
        return std::nullopt;
    }
    switch (*kindOpt) {
        case IpcFailureKind::Eof:
        case IpcFailureKind::ResetOrBrokenPipe:
        case IpcFailureKind::Timeout:
            return Error{ErrorCode::InvalidState,
                         "Daemon is still processing startup/background work for list; try again "
                         "shortly"};
        default:
            return std::nullopt;
    }
}

bool isTransientAddError(const Error& err) {
    const std::string& msg = err.message;
    if (auto kindOpt = yams::daemon::parseIpcFailureKind(msg)) {
        return yams::daemon::isTransient(*kindOpt);
    }
    return (err.code == ErrorCode::NetworkError) &&
           (msg.find("Connection closed") != std::string::npos ||
            msg.find("Connection reset") != std::string::npos ||
            msg.find("ECONNRESET") != std::string::npos || msg.find("EPIPE") != std::string::npos ||
            msg.find("Broken pipe") != std::string::npos ||
            msg.find("read header failed") != std::string::npos ||
            msg.find("read payload failed") != std::string::npos ||
            msg.find("Read failed") != std::string::npos);
}

} // namespace

// -------------------- StreamingListHandler --------------------

void DaemonClient::StreamingListHandler::onHeaderReceived(const Response& headerResponse) {
    if (const auto* listRes = std::get_if<ListResponse>(&headerResponse)) {
        error_.reset();
        items_.clear();
        count_ = 0;
        totalCount_ = listRes->totalCount;
        queryInfo_ = listRes->queryInfo;
        listStats_ = listRes->listStats;
        changeSeq_ = listRes->changeSeq;
        etag_ = listRes->etag;
        unchanged_ = listRes->unchanged;
        timedOut_ = listRes->timedOut;
        reserveForHeader(items_, totalCount_, limit_);
        (void)appendCapped(items_, listRes->items, limit_, count_);
        return;
    }
    (void)consumeErrorOrStatus(headerResponse, "list", error_);
}

bool DaemonClient::StreamingListHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool /*isLastChunk*/) {
    if (const auto* listRes = std::get_if<ListResponse>(&chunkResponse)) {
        if (listRes->totalCount > 0)
            totalCount_ = listRes->totalCount;
        if (!listRes->queryInfo.empty())
            queryInfo_ = listRes->queryInfo;
        if (!listRes->listStats.empty())
            listStats_.insert(listRes->listStats.begin(), listRes->listStats.end());
        if (listRes->changeSeq > 0)
            changeSeq_ = listRes->changeSeq;
        if (!listRes->etag.empty())
            etag_ = listRes->etag;
        if (listRes->unchanged)
            unchanged_ = true;
        if (listRes->timedOut)
            timedOut_ = true;
        return appendCapped(items_, listRes->items, limit_, count_);
    }
    return !consumeErrorOrStatus(chunkResponse, "list", error_);
}

void DaemonClient::StreamingListHandler::onError(const Error& error) {
    error_ = error;
    spdlog::debug("StreamingListHandler: error received: {}", error.message);
}

void DaemonClient::StreamingListHandler::onComplete() {
    if (!error_ && !pathsOnly_) {
        spdlog::debug("List complete: found {} items (of {} total)", count_, totalCount_);
    }
}

Result<ListResponse> DaemonClient::StreamingListHandler::getResults() const {
    if (error_)
        return *error_;
    ListResponse response;
    response.items = items_;
    response.totalCount = totalCount_;
    response.queryInfo = queryInfo_;
    response.listStats = listStats_;
    response.changeSeq = changeSeq_;
    response.etag = etag_;
    response.unchanged = unchanged_;
    response.timedOut = timedOut_;
    return response;
}

boost::asio::awaitable<Result<ListResponse>> DaemonClient::streamingList(const ListRequest& req) {
    auto handler = std::make_shared<StreamingListHandler>(req.pathsOnly, req.limit);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        if (auto rewritten = rewriteListTransportError(result.error()))
            co_return *rewritten;
        co_return result.error();
    }
    auto finalResult = handler->getResults();
    if (!finalResult) {
        if (auto rewritten = rewriteListTransportError(finalResult.error()))
            co_return *rewritten;
        co_return finalResult.error();
    }
    co_return finalResult.value();
}

// -------------------- StreamingSearchHandler --------------------

void DaemonClient::StreamingSearchHandler::onHeaderReceived(const Response& headerResponse) {
    if (const auto* searchRes = std::get_if<SearchResponse>(&headerResponse)) {
        error_.reset();
        results_.clear();
        count_ = 0;
        spdlog::debug("StreamingSearchHandler: header received (totalCount={}, elapsed={}ms)",
                      searchRes->totalCount, searchRes->elapsed.count());
        totalCount_ = searchRes->totalCount;
        elapsed_ = searchRes->elapsed;
        queryInfo_ = searchRes->queryInfo;
        searchStats_ = searchRes->searchStats;
        reserveForHeader(results_, totalCount_, limit_);
        (void)appendCapped(results_, searchRes->results, limit_, count_);
        return;
    }
    (void)consumeErrorOrStatus(headerResponse, "search", error_);
}

bool DaemonClient::StreamingSearchHandler::onChunkReceived(const Response& chunkResponse,
                                                           bool /*isLastChunk*/) {
    if (const auto* searchRes = std::get_if<SearchResponse>(&chunkResponse)) {
        if (searchRes->totalCount > 0)
            totalCount_ = searchRes->totalCount;
        if (!searchRes->queryInfo.empty())
            queryInfo_ = searchRes->queryInfo;
        if (!searchRes->searchStats.empty())
            searchStats_.insert(searchRes->searchStats.begin(), searchRes->searchStats.end());
        return appendCapped(results_, searchRes->results, limit_, count_);
    }
    return !consumeErrorOrStatus(chunkResponse, "search", error_);
}

void DaemonClient::StreamingSearchHandler::onError(const Error& error) {
    error_ = error;
    spdlog::debug("StreamingSearchHandler: error received: {}", error.message);
}

void DaemonClient::StreamingSearchHandler::onComplete() {
    if (!error_) {
        spdlog::debug("Search complete: found {} results (of {} total) in {}ms", count_,
                      totalCount_, elapsed_.count());
    }
}

Result<SearchResponse> DaemonClient::StreamingSearchHandler::getResults() const {
    if (error_)
        return *error_;
    SearchResponse response;
    response.results = results_;
    response.totalCount = totalCount_;
    response.elapsed = elapsed_;
    response.queryInfo = queryInfo_;
    response.searchStats = searchStats_;
    return response;
}

// -------------------- StreamingGrepHandler --------------------

void DaemonClient::StreamingGrepHandler::onHeaderReceived(const Response& headerResponse) {
    if (const auto* grepRes = std::get_if<GrepResponse>(&headerResponse)) {
        error_.reset();
        matches_.clear();
        perFileCount_.clear();
        searchStats_ = grepRes->searchStats;
        filesWith_ = grepRes->filesWith;
        filesWithout_ = grepRes->filesWithout;
        pathsOnlyResults_ = grepRes->pathsOnly;
        totalMatches_ = grepRes->totalMatches;
        filesSearched_ = grepRes->filesSearched;
        regexMatches_ = grepRes->regexMatches;
        semanticMatches_ = grepRes->semanticMatches;
        executionTimeMs_ = grepRes->executionTimeMs;
        queryInfo_ = grepRes->queryInfo;
        if (totalMatches_ > 0) {
            const size_t hint = perFileMax_ > 0 && filesSearched_ > 0
                                    ? std::min(totalMatches_, filesSearched_ * perFileMax_)
                                    : totalMatches_;
            matches_.reserve(std::min<size_t>(hint, 4096));
        }
        if (perFileMax_ > 0 && filesSearched_ > 0) {
            perFileCount_.reserve(std::min<size_t>(filesSearched_, 1024));
        }
        appendGrepMatches(matches_, grepRes->matches, perFileMax_, perFileCount_);
        return;
    }
    (void)consumeErrorOrStatus(headerResponse, "grep", error_);
}

bool DaemonClient::StreamingGrepHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool /*isLastChunk*/) {
    if (const auto* grepRes = std::get_if<GrepResponse>(&chunkResponse)) {
        if (grepRes->totalMatches > 0)
            totalMatches_ = grepRes->totalMatches;
        if (grepRes->filesSearched > 0)
            filesSearched_ = grepRes->filesSearched;
        if (grepRes->regexMatches > 0)
            regexMatches_ = grepRes->regexMatches;
        if (grepRes->semanticMatches > 0)
            semanticMatches_ = grepRes->semanticMatches;
        if (grepRes->executionTimeMs > 0)
            executionTimeMs_ = grepRes->executionTimeMs;
        if (!grepRes->queryInfo.empty())
            queryInfo_ = grepRes->queryInfo;
        if (!grepRes->searchStats.empty())
            searchStats_.insert(grepRes->searchStats.begin(), grepRes->searchStats.end());
        if (!grepRes->filesWith.empty())
            filesWith_.insert(filesWith_.end(), grepRes->filesWith.begin(),
                              grepRes->filesWith.end());
        if (!grepRes->filesWithout.empty())
            filesWithout_.insert(filesWithout_.end(), grepRes->filesWithout.begin(),
                                 grepRes->filesWithout.end());
        if (!grepRes->pathsOnly.empty())
            pathsOnlyResults_.insert(pathsOnlyResults_.end(), grepRes->pathsOnly.begin(),
                                     grepRes->pathsOnly.end());
        appendGrepMatches(matches_, grepRes->matches, perFileMax_, perFileCount_);
        return true;
    }
    return !consumeErrorOrStatus(chunkResponse, "grep", error_);
}

void DaemonClient::StreamingGrepHandler::onError(const Error& error) {
    error_ = error;
    spdlog::debug("StreamingGrepHandler: error received: {}", error.message);
}

void DaemonClient::StreamingGrepHandler::onComplete() {
    if (!error_ && !pathsOnly_) {
        spdlog::debug("Grep complete: {} matches across {} files", totalMatches_, filesSearched_);
    }
}

Result<GrepResponse> DaemonClient::StreamingGrepHandler::getResults() const {
    if (error_)
        return *error_;
    GrepResponse r;
    r.matches = matches_;
    r.totalMatches = totalMatches_;
    r.filesSearched = filesSearched_;
    r.regexMatches = regexMatches_;
    r.semanticMatches = semanticMatches_;
    r.executionTimeMs = executionTimeMs_;
    r.queryInfo = queryInfo_;
    r.searchStats = searchStats_;
    r.filesWith = filesWith_;
    r.filesWithout = filesWithout_;
    r.pathsOnly = pathsOnlyResults_;
    return r;
}

boost::asio::awaitable<Result<GrepResponse>> DaemonClient::streamingGrep(const GrepRequest& req) {
    const size_t perFileCap = req.maxMatches > 0 ? req.maxMatches : 0;
    auto handler =
        std::make_shared<StreamingGrepHandler>(req.pathsOnly || req.filesOnly, perFileCap);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    co_return handler->getResults();
}

// -------------------- Event & Unary Streaming RPCs --------------------

boost::asio::awaitable<Result<AddDocumentResponse>>
DaemonClient::streamingAddDocument(const AddDocumentRequest& req) {
    static constexpr int kMaxRetries = 3;
    static constexpr std::array<int, kMaxRetries> kRetryDelaysMs = {25, 50, 100};
    Error lastErr{ErrorCode::InvalidData, "Missing AddDocumentResponse in stream"};

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto res = co_await executeUnaryStream<AddDocumentResponse>(
            [this](const Request& r, std::shared_ptr<ChunkedResponseHandler> h) {
                return sendRequestStreaming(r, std::move(h));
            },
            Request{req}, "add", "Missing AddDocumentResponse in stream");
        if (res) {
            co_return std::move(res).value();
        }
        lastErr = res.error();
        if (!isTransientAddError(lastErr) || attempt == (kMaxRetries - 1)) {
            co_return lastErr;
        }
        boost::asio::steady_timer t(co_await boost::asio::this_coro::executor);
        t.expires_after(std::chrono::milliseconds(kRetryDelaysMs[attempt]));
        co_await t.async_wait(boost::asio::use_awaitable);
    }
    co_return lastErr;
}

boost::asio::awaitable<Result<EmbeddingResponse>>
DaemonClient::generateEmbedding(const GenerateEmbeddingRequest& req) {
    auto onChunk = [](const Response& r, bool /*isLast*/, std::optional<EmbeddingResponse>&) {
        if (const auto* ev = std::get_if<EmbeddingEvent>(&r)) {
            spdlog::info("[embed] model={} processed={} total={} success={} failure={} {}",
                         ev->modelName, ev->processed, ev->total, ev->success, ev->failure,
                         ev->message);
        }
        return true;
    };
    auto handler =
        std::make_shared<StreamCollector<EmbeddingResponse, decltype(onChunk)>>("embed", onChunk);
    spdlog::info("DaemonClient::generateEmbedding sending request model='{}'", req.modelName);
    auto r = co_await sendRequestStreaming(req, handler);
    spdlog::info("DaemonClient::generateEmbedding sendRequestStreaming done ok={} error?{}",
                 r.has_value(), r ? 0 : 1);
    if (!r)
        co_return r.error();
    if (handler->error().has_value())
        co_return *handler->error();
    if (handler->value().has_value())
        co_return *handler->value();
    co_return Error{ErrorCode::InvalidData, "Missing EmbeddingResponse in stream"};
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::generateBatchEmbeddings(const BatchEmbeddingRequest& req) {
    co_return co_await streamingBatchEmbeddings(req);
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::streamingBatchEmbeddings(const BatchEmbeddingRequest& req) {
    std::optional<GetInitResponse> initResp;
    auto onChunk = [&initResp](const Response& r, bool isLast,
                               std::optional<BatchEmbeddingResponse>& value) {
        if (const auto* fin = std::get_if<BatchEmbeddingResponse>(&r)) {
            if (!isLast) {
                if (!value)
                    value = BatchEmbeddingResponse{};
                if (value->dimensions == 0 && fin->dimensions > 0)
                    value->dimensions = fin->dimensions;
                value->embeddings.reserve(value->embeddings.size() + fin->embeddings.size());
                for (const auto& v : fin->embeddings)
                    value->embeddings.push_back(v);
                value->successCount += fin->embeddings.size();
            } else if (!value) {
                value = *fin;
            } else {
                value->modelUsed = fin->modelUsed;
                if (value->dimensions == 0)
                    value->dimensions = fin->dimensions;
            }
            return true;
        }
        if (const auto* init = std::get_if<GetInitResponse>(&r)) {
            initResp = *init;
        }
        return true;
    };
    // Partial/final BatchEmbeddingResponse is managed inside onChunk; requireLastFlag=false
    // is overridden by storing via custom collector that doesn't overwrite accumulated chunks.
    struct BatchHandler final : public ChunkedResponseHandler {
        explicit BatchHandler(decltype(onChunk) fn) : fn_(std::move(fn)) {}
        void onHeaderReceived(const Response& r) override {
            if (const auto* fin = std::get_if<BatchEmbeddingResponse>(&r)) {
                error_.reset();
                value_ = *fin;
                return;
            }
            (void)consumeErrorOrStatus(r, "batch_embed", error_);
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (consumeErrorOrStatus(r, "batch_embed", error_))
                return false;
            return fn_(r, isLast, value_);
        }
        void onError(const Error& e) override { error_ = e; }
        decltype(onChunk) fn_;
        std::optional<Error> error_;
        std::optional<BatchEmbeddingResponse> value_;
    };

    auto handler = std::make_shared<BatchHandler>(onChunk);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error_.has_value())
        co_return *handler->error_;
    if (handler->value_.has_value())
        co_return *handler->value_;
    if (initResp.has_value()) {
        const auto& ir = *initResp;
        std::string data;
        data.reserve(static_cast<size_t>(ir.totalSize));
        auto dl = co_await downloadChunkedTransfer(*this, ir, /*maxBytes=*/0, 256 * 1024,
                                                   [&](const std::string& chunk) -> Result<void> {
                                                       data.append(chunk);
                                                       return Result<void>();
                                                   });
        if (!dl)
            co_return dl.error();

        size_t dim = 0, count = 0;
        try {
            if (auto it = ir.metadata.find("dim"); it != ir.metadata.end())
                dim = static_cast<size_t>(std::stoul(it->second));
            if (auto it = ir.metadata.find("count"); it != ir.metadata.end())
                count = static_cast<size_t>(std::stoul(it->second));
        } catch (const std::exception& e) {
            spdlog::debug("streamingBatchEmbeddings: failed to parse metadata: {}", e.what());
            dim = 0;
            count = 0;
        }
        if (dim == 0 || count == 0)
            co_return Error{ErrorCode::InvalidData, "Missing embedding metadata"};
        const size_t bytesNeeded = dim * count * sizeof(float);
        if (data.size() < bytesNeeded)
            co_return Error{ErrorCode::InvalidData, "Downloaded size mismatch"};

        BatchEmbeddingResponse out;
        out.dimensions = dim;
        if (auto it = ir.metadata.find("model"); it != ir.metadata.end())
            out.modelUsed = it->second;
        out.processingTimeMs = 0;
        out.successCount = count;
        out.failureCount = 0;
        out.embeddings.resize(count);
        const char* ptr = data.data();
        for (size_t i = 0; i < count; ++i) {
            out.embeddings[i].resize(dim);
            std::memcpy(out.embeddings[i].data(), ptr + i * dim * sizeof(float),
                        dim * sizeof(float));
        }
        co_return out;
    }
    co_return Error{ErrorCode::InvalidData, "Missing BatchEmbeddingResponse or handle in stream"};
}

boost::asio::awaitable<Result<EmbedDocumentsResponse>>
DaemonClient::streamingEmbedDocuments(const EmbedDocumentsRequest& req) {
    auto onChunk = [](const Response& r, bool /*isLast*/, std::optional<EmbedDocumentsResponse>&) {
        if (const auto* e = std::get_if<EmbeddingEvent>(&r)) {
            try {
                std::cout << "[embed] model=" << e->modelName;
                if (e->total > 0)
                    std::cout << " " << e->processed << "/" << e->total;
                std::cout << " phase=" << e->phase;
                if (e->phase == "completed" || e->success > 0 || e->failure > 0 ||
                    e->inserted > 0) {
                    std::cout << " success=" << e->success << " failure=" << e->failure
                              << " inserted=" << e->inserted;
                }
                if (!e->message.empty())
                    std::cout << " " << e->message;
                std::cout << "\n";
                std::cout.flush();
            } catch (const std::exception& ex) {
                spdlog::debug("streamingEmbedDocuments: progress output failed: {}", ex.what());
            }
        }
        return true;
    };
    auto handler = std::make_shared<StreamCollector<EmbedDocumentsResponse, decltype(onChunk)>>(
        "embed_docs", onChunk);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error().has_value())
        co_return *handler->error();
    if (handler->value().has_value())
        co_return *handler->value();
    co_return Error{ErrorCode::InvalidData, "Missing EmbedDocumentsResponse in stream"};
}

boost::asio::awaitable<Result<std::vector<EmbeddingEvent>>>
DaemonClient::callEvents(const EmbedDocumentsRequest& req) {
    std::vector<EmbeddingEvent> events;
    auto onChunk = [&events](const Response& r, bool /*isLast*/, std::monostate&) {
        if (const auto* e = std::get_if<EmbeddingEvent>(&r)) {
            try {
                events.push_back(*e);
            } catch (const std::exception& ex) {
                spdlog::debug("callEvents: failed to push event: {}", ex.what());
            }
        }
        return true;
    };
    auto handler =
        std::make_shared<StreamCollector<void, decltype(onChunk)>>("embed_events", onChunk);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error().has_value())
        co_return *handler->error();
    co_return events;
}

boost::asio::awaitable<Result<RepairResponse>>
DaemonClient::callRepair(const RepairRequest& req, std::function<void(const RepairEvent&)> onEvent,
                         std::function<void()> onActivity) {
    auto onChunk = [onEvent = std::move(onEvent), onActivity = std::move(onActivity)](
                       const Response& r, bool /*isLast*/, std::optional<RepairResponse>&) {
        if (onActivity)
            onActivity();
        if (const auto* ev = std::get_if<RepairEvent>(&r)) {
            if (onEvent)
                onEvent(*ev);
        }
        return true;
    };
    auto handler = std::make_shared<StreamCollector<RepairResponse, decltype(onChunk)>>(
        "repair", std::move(onChunk), /*requireLastFlag=*/false);
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error().has_value())
        co_return *handler->error();
    if (handler->value().has_value())
        co_return *handler->value();
    RepairResponse empty;
    empty.success = true;
    co_return empty;
}

boost::asio::awaitable<Result<ModelLoadResponse>>
DaemonClient::loadModel(const LoadModelRequest& req) {
    auto onChunk = [](const Response& r, bool /*isLast*/, std::optional<ModelLoadResponse>&) {
        if (const auto* ev = std::get_if<ModelLoadEvent>(&r)) {
            if (ev->bytesTotal > 0) {
                spdlog::info("[model] {} {} {}/{} bytes {}", ev->modelName, ev->phase,
                             ev->bytesLoaded, ev->bytesTotal, ev->message);
            } else {
                spdlog::info("[model] {} {} {}", ev->modelName, ev->phase, ev->message);
            }
        }
        return true;
    };
    auto handler = std::make_shared<StreamCollector<ModelLoadResponse, decltype(onChunk)>>(
        "load_model", onChunk);
    auto r = co_await sendRequestStreaming(req, handler);
    if (!r)
        co_return r.error();
    if (handler->error().has_value())
        co_return *handler->error();
    if (handler->value().has_value())
        co_return *handler->value();
    co_return Error{ErrorCode::InvalidData, "Missing ModelLoadResponse in stream"};
}

boost::asio::awaitable<Result<SuccessResponse>>
DaemonClient::unloadModel(const UnloadModelRequest& req) {
    co_return co_await executeUnaryStream<SuccessResponse>(
        [this](const Request& r, std::shared_ptr<ChunkedResponseHandler> h) {
            return sendRequestStreaming(r, std::move(h));
        },
        Request{req}, "unload_model", "Missing SuccessResponse in stream");
}

boost::asio::awaitable<Result<ModelStatusResponse>>
DaemonClient::getModelStatus(const ModelStatusRequest& req) {
    co_return co_await executeUnaryStream<ModelStatusResponse>(
        [this](const Request& r, std::shared_ptr<ChunkedResponseHandler> h) {
            return sendRequestStreaming(r, std::move(h));
        },
        Request{req}, "model_status", "Missing ModelStatusResponse in stream");
}

boost::asio::awaitable<Result<GetStatsResponse>>
DaemonClient::getStats(const GetStatsRequest& req) {
    co_return co_await executeUnaryStream<GetStatsResponse>(
        [this](const Request& r, std::shared_ptr<ChunkedResponseHandler> h) {
            return sendRequestStreaming(r, std::move(h));
        },
        Request{req}, "stats", "Missing GetStatsResponse in stream");
}

boost::asio::awaitable<Result<UpdateDocumentResponse>>
DaemonClient::updateDocument(const UpdateDocumentRequest& req) {
    co_return co_await executeUnaryStream<UpdateDocumentResponse>(
        [this](const Request& r, std::shared_ptr<ChunkedResponseHandler> h) {
            return sendRequestStreaming(r, std::move(h));
        },
        Request{req}, "update", "Missing UpdateDocumentResponse in stream");
}

// -------------------- Thin RPC Wrappers --------------------

boost::asio::awaitable<Result<DeleteResponse>> DaemonClient::remove(const DeleteRequest& req) {
    co_return co_await call<DeleteRequest>(req);
}

boost::asio::awaitable<Result<DeleteResponse>>
DaemonClient::unlinkPath(const UnlinkPathRequest& req) {
    co_return co_await call<UnlinkPathRequest>(req);
}

boost::asio::awaitable<Result<GetInitResponse>> DaemonClient::getInit(const GetInitRequest& req) {
    return call<GetInitRequest>(req);
}

boost::asio::awaitable<Result<GetChunkResponse>>
DaemonClient::getChunk(const GetChunkRequest& req) {
    return call<GetChunkRequest>(req);
}

boost::asio::awaitable<Result<SuccessResponse>> DaemonClient::getEnd(const GetEndRequest& req) {
    return call<GetEndRequest>(req);
}

boost::asio::awaitable<Result<ListSnapshotsResponse>>
DaemonClient::listSnapshots(const ListSnapshotsRequest& req) {
    return call<ListSnapshotsRequest>(req);
}

boost::asio::awaitable<Result<RestoreSnapshotResponse>>
DaemonClient::restoreSnapshot(const RestoreSnapshotRequest& req) {
    return call<RestoreSnapshotRequest>(req);
}

boost::asio::awaitable<Result<GraphRepairResponse>>
DaemonClient::graphRepair(const GraphRepairRequest& req) {
    return call<GraphRepairRequest>(req);
}

boost::asio::awaitable<Result<GraphValidateResponse>>
DaemonClient::graphValidate(const GraphValidateRequest& req) {
    return call<GraphValidateRequest>(req);
}

boost::asio::awaitable<Result<DownloadResponse>>
DaemonClient::downloadStatus(const DownloadStatusRequest& req) {
    return call<DownloadStatusRequest>(req);
}

boost::asio::awaitable<Result<DownloadResponse>>
DaemonClient::cancelDownloadJob(const CancelDownloadJobRequest& req) {
    return call<CancelDownloadJobRequest>(req);
}

boost::asio::awaitable<Result<ListDownloadJobsResponse>>
DaemonClient::listDownloadJobs(const ListDownloadJobsRequest& req) {
    return call<ListDownloadJobsRequest>(req);
}

boost::asio::awaitable<Result<PrepareSessionResponse>>
DaemonClient::prepareSession(const PrepareSessionRequest& req) {
    return call<PrepareSessionRequest>(req);
}

boost::asio::awaitable<Result<CatResponse>> DaemonClient::cat(const CatRequest& req) {
    return call<CatRequest>(req);
}

boost::asio::awaitable<Result<EmbedDocumentsResponse>>
DaemonClient::call(const EmbedDocumentsRequest& req) {
    co_return co_await streamingEmbedDocuments(req);
}

// -------------------- Unified Get Transfer Sinks --------------------

namespace {

template <typename WriteFn>
boost::asio::awaitable<Result<void>> streamGetToSink(DaemonClient& client, const ClientConfig& cfg,
                                                     const GetInitRequest& req,
                                                     WriteFn writeChunk) {
    if (auto c = co_await client.connect(); !c)
        co_return c.error();
    auto init = co_await client.call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly)
        co_return Result<void>();
    auto dl = co_await downloadChunkedTransfer(client, ir, req.maxBytes, req.chunkSize,
                                               std::move(writeChunk));
    if (!dl)
        co_return dl.error();
    if (cfg.singleUseConnections)
        client.disconnect();
    co_return Result<void>();
}

} // namespace

boost::asio::awaitable<Result<void>> DaemonClient::getToStdout(const GetInitRequest& req) {
    co_return co_await streamGetToSink(
        *this, clientConfig(), req, [](const std::string& data) -> Result<void> {
            std::cout.write(data.data(), static_cast<std::streamsize>(data.size()));
            return Result<void>();
        });
}

boost::asio::awaitable<Result<void>>
DaemonClient::getToFile(const GetInitRequest& req, const std::filesystem::path& outputPath) {
    if (auto c = co_await connect(); !c)
        co_return c.error();
    auto init = co_await call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly)
        co_return Result<void>();
    std::ofstream out(outputPath, std::ios::binary);
    if (!out)
        co_return Error{ErrorCode::WriteError, "Failed to open output path"};
    auto dl = co_await downloadChunkedTransfer(
        *this, ir, req.maxBytes, req.chunkSize, [&out](const std::string& data) -> Result<void> {
            out.write(data.data(), static_cast<std::streamsize>(data.size()));
            if (!out)
                return Error{ErrorCode::WriteError, "Failed writing chunk to output file"};
            return Result<void>();
        });
    out.close();
    if (!dl)
        co_return dl.error();
    if (!out)
        co_return Error{ErrorCode::WriteError, "Failed closing output file"};
    if (clientConfig().singleUseConnections)
        disconnect();
    co_return Result<void>();
}

} // namespace yams::daemon
