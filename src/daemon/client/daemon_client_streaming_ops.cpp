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
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace yams::daemon {

namespace {

using detail::makeErrorFromResponse;
using detail::makeNotReadyErrorFromStatus;

std::optional<Error> rewriteListTransportError(const Error& err) {
    auto kindOpt = yams::daemon::parseIpcFailureKind(err.message);
    if (!kindOpt) {
        return std::nullopt;
    }

    using yams::daemon::IpcFailureKind;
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

} // namespace

// StreamingListHandler implementation
void DaemonClient::StreamingListHandler::onHeaderReceived(const Response& headerResponse) {
    // Parse header information from response
    if (auto* listRes = std::get_if<ListResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        items_.clear();
        count_ = 0;
        queryInfo_.clear();
        listStats_.clear();
        changeSeq_ = 0;
        etag_.clear();
        unchanged_ = false;
        timedOut_ = false;

        // Store total count from header
        totalCount_ = listRes->totalCount;
        queryInfo_ = listRes->queryInfo;
        listStats_ = listRes->listStats;
        changeSeq_ = listRes->changeSeq;
        etag_ = listRes->etag;
        unchanged_ = listRes->unchanged;
        timedOut_ = listRes->timedOut;

        // Pre-allocate results vector if we know the size
        if (totalCount_ > 0 && limit_ > 0) {
            items_.reserve(static_cast<size_t>(
                std::min<uint64_t>(totalCount_, static_cast<uint64_t>(limit_))));
        } else if (totalCount_ > 0) {
            items_.reserve(totalCount_);
        } else {
            items_.reserve(100); // Default reservation
        }

        // Add any items that might be in the header
        for (const auto& item : listRes->items) {
            if (limit_ > 0 && count_ >= limit_) {
                break;
            }

            items_.push_back(item);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
    } else if (auto* statusRes = std::get_if<StatusResponse>(&headerResponse)) {
        error_ = makeNotReadyErrorFromStatus(*statusRes, "list");
    }
}

// StreamingSearchHandler implementation
void DaemonClient::StreamingSearchHandler::onHeaderReceived(const Response& headerResponse) {
    // Parse header information from response
    if (auto* searchRes = std::get_if<SearchResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        results_.clear();
        count_ = 0;
        queryInfo_.clear();
        searchStats_.clear();

        spdlog::debug("StreamingSearchHandler: header received (totalCount={}, elapsed={}ms)",
                      searchRes->totalCount, searchRes->elapsed.count());
        // Store total count and elapsed time from header
        totalCount_ = searchRes->totalCount;
        elapsed_ = searchRes->elapsed;
        queryInfo_ = searchRes->queryInfo;
        searchStats_ = searchRes->searchStats;

        // Pre-allocate results vector if we know the size
        if (totalCount_ > 0 && limit_ > 0) {
            results_.reserve(static_cast<size_t>(
                std::min<uint64_t>(totalCount_, static_cast<uint64_t>(limit_))));
        } else if (totalCount_ > 0) {
            results_.reserve(totalCount_);
        } else {
            results_.reserve(100); // Default reservation
        }

        // Add any results that might be in the header
        for (const auto& result : searchRes->results) {
            if (limit_ > 0 && count_ >= limit_) {
                break;
            }

            results_.push_back(result);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
    }
}

bool DaemonClient::StreamingListHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool isLastChunk) {
    (void)isLastChunk;
    // Process chunk data
    if (auto* listRes = std::get_if<ListResponse>(&chunkResponse)) {
        // Update totals if they changed
        if (listRes->totalCount > 0) {
            totalCount_ = listRes->totalCount;
        }
        if (!listRes->queryInfo.empty()) {
            queryInfo_ = listRes->queryInfo;
        }
        if (!listRes->listStats.empty()) {
            listStats_.insert(listRes->listStats.begin(), listRes->listStats.end());
        }
        if (listRes->changeSeq > 0) {
            changeSeq_ = listRes->changeSeq;
        }
        if (!listRes->etag.empty()) {
            etag_ = listRes->etag;
        }
        if (listRes->unchanged) {
            unchanged_ = true;
        }
        if (listRes->timedOut) {
            timedOut_ = true;
        }

        // Process items in this chunk
        for (const auto& item : listRes->items) {
            if (limit_ > 0 && count_ >= limit_) {
                return false; // Stop processing if we reached the limit
            }

            items_.push_back(item);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
        return false; // Stop processing on error
    } else if (auto* statusRes = std::get_if<StatusResponse>(&chunkResponse)) {
        error_ = makeNotReadyErrorFromStatus(*statusRes, "list");
        return false; // Stop processing on error
    }

    return true; // Continue processing next chunks
}

bool DaemonClient::StreamingSearchHandler::onChunkReceived(const Response& chunkResponse,
                                                           bool isLastChunk) {
    (void)isLastChunk;
    // Process chunk data
    if (auto* searchRes = std::get_if<SearchResponse>(&chunkResponse)) {
        // Update totals if they changed
        if (searchRes->totalCount > 0) {
            totalCount_ = searchRes->totalCount;
        }
        if (!searchRes->queryInfo.empty()) {
            queryInfo_ = searchRes->queryInfo;
        }
        if (!searchRes->searchStats.empty()) {
            searchStats_.insert(searchRes->searchStats.begin(), searchRes->searchStats.end());
        }

        // Process results in this chunk
        for (const auto& result : searchRes->results) {
            if (limit_ > 0 && count_ >= limit_) {
                return false; // Stop processing if we reached the limit
            }

            results_.push_back(result);
            count_++;
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        // Store error
        error_ = makeErrorFromResponse(*errRes);
        return false; // Stop processing on error
    }

    return true; // Continue processing next chunks
}

void DaemonClient::StreamingListHandler::onError(const Error& error) {
    error_ = error;

    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingListHandler: error received: {}", error.message);
}

void DaemonClient::StreamingListHandler::onComplete() {
    // Final processing when all chunks have been received
    if (!error_ && !pathsOnly_) {
        spdlog::debug("List complete: found {} items (of {} total)", count_, totalCount_);
    }
}

Result<ListResponse> DaemonClient::StreamingListHandler::getResults() const {
    if (error_) {
        return *error_;
    }

    // Construct complete response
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

void DaemonClient::StreamingSearchHandler::onError(const Error& error) {
    error_ = error;

    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingSearchHandler: error received: {}", error.message);
}

void DaemonClient::StreamingSearchHandler::onComplete() {
    // Final processing when all chunks have been received
    // Note: All output rendering is handled by the CLI layer (search_command.cpp)
    // to avoid duplicate output and ensure consistent formatting
    if (!error_) {
        spdlog::debug("Search complete: found {} results (of {} total) in {}ms", count_,
                      totalCount_, elapsed_.count());
    }
}

Result<SearchResponse> DaemonClient::StreamingSearchHandler::getResults() const {
    if (error_) {
        return *error_;
    }

    // Construct complete response
    SearchResponse response;
    response.results = results_;
    response.totalCount = totalCount_;
    response.elapsed = elapsed_;
    response.queryInfo = queryInfo_;
    response.searchStats = searchStats_;

    return response;
}

// Streaming list helper method
boost::asio::awaitable<Result<ListResponse>> DaemonClient::streamingList(const ListRequest& req) {
    auto handler = std::make_shared<StreamingListHandler>(req.pathsOnly, req.limit);

    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        if (auto rewritten = rewriteListTransportError(result.error())) {
            co_return *rewritten;
        }
        co_return result.error();
    }

    auto finalResult = handler->getResults();
    if (!finalResult) {
        if (auto rewritten = rewriteListTransportError(finalResult.error())) {
            co_return *rewritten;
        }
        co_return finalResult.error();
    }

    co_return finalResult.value();
}

// Streaming Grep handler methods
void DaemonClient::StreamingGrepHandler::onHeaderReceived(const Response& headerResponse) {
    if (auto* grepRes = std::get_if<GrepResponse>(&headerResponse)) {
        // Clear any stale error from a previous failed attempt (e.g. retry after EOF).
        // Also reset accumulated data so we don't mix results across attempts.
        error_.reset();
        matches_.clear();
        perFileCount_.clear();
        searchStats_.clear();
        filesWith_.clear();
        filesWithout_.clear();
        pathsOnlyResults_.clear();

        totalMatches_ = grepRes->totalMatches;
        filesSearched_ = grepRes->filesSearched;
        regexMatches_ = grepRes->regexMatches;
        semanticMatches_ = grepRes->semanticMatches;
        executionTimeMs_ = grepRes->executionTimeMs;
        queryInfo_ = grepRes->queryInfo;
        if (!grepRes->searchStats.empty()) {
            searchStats_ = grepRes->searchStats;
        }
        filesWith_.insert(filesWith_.end(), grepRes->filesWith.begin(), grepRes->filesWith.end());
        filesWithout_.insert(filesWithout_.end(), grepRes->filesWithout.begin(),
                             grepRes->filesWithout.end());
        pathsOnlyResults_.insert(pathsOnlyResults_.end(), grepRes->pathsOnly.begin(),
                                 grepRes->pathsOnly.end());

        // Process any matches included in the header
        for (const auto& m : grepRes->matches) {
            // Enforce per-file cap if set
            if (perFileMax_ > 0) {
                auto& cnt = perFileCount_[m.file];
                if (cnt >= perFileMax_) {
                    continue;
                }
                cnt++;
            }
            matches_.push_back(m);
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&headerResponse)) {
        error_ = makeErrorFromResponse(*errRes);
    }
}

bool DaemonClient::StreamingGrepHandler::onChunkReceived(const Response& chunkResponse,
                                                         bool /*isLastChunk*/) {
    if (auto* grepRes = std::get_if<GrepResponse>(&chunkResponse)) {
        // Update totals if present
        if (grepRes->totalMatches > 0) {
            totalMatches_ = grepRes->totalMatches;
        }
        if (grepRes->filesSearched > 0) {
            filesSearched_ = grepRes->filesSearched;
        }
        if (grepRes->regexMatches > 0) {
            regexMatches_ = grepRes->regexMatches;
        }
        if (grepRes->semanticMatches > 0) {
            semanticMatches_ = grepRes->semanticMatches;
        }
        if (grepRes->executionTimeMs > 0) {
            executionTimeMs_ = grepRes->executionTimeMs;
        }
        if (!grepRes->queryInfo.empty()) {
            queryInfo_ = grepRes->queryInfo;
        }
        if (!grepRes->searchStats.empty()) {
            searchStats_.insert(grepRes->searchStats.begin(), grepRes->searchStats.end());
        }
        if (!grepRes->filesWith.empty()) {
            filesWith_.insert(filesWith_.end(), grepRes->filesWith.begin(),
                              grepRes->filesWith.end());
        }
        if (!grepRes->filesWithout.empty()) {
            filesWithout_.insert(filesWithout_.end(), grepRes->filesWithout.begin(),
                                 grepRes->filesWithout.end());
        }
        if (!grepRes->pathsOnly.empty()) {
            pathsOnlyResults_.insert(pathsOnlyResults_.end(), grepRes->pathsOnly.begin(),
                                     grepRes->pathsOnly.end());
        }

        for (const auto& m : grepRes->matches) {
            if (perFileMax_ > 0) {
                auto& cnt = perFileCount_[m.file];
                if (cnt >= perFileMax_) {
                    continue;
                }
                cnt++;
            }
            matches_.push_back(m);
        }
    } else if (auto* errRes = std::get_if<ErrorResponse>(&chunkResponse)) {
        error_ = makeErrorFromResponse(*errRes);
        return false;
    }
    return true;
}

void DaemonClient::StreamingGrepHandler::onError(const Error& error) {
    error_ = error;
    // Log at debug level since this may be a transient error that gets cleared
    // on retry (e.g. stale pooled connection EOF followed by successful reconnect).
    spdlog::debug("StreamingGrepHandler: error received: {}", error.message);
}

void DaemonClient::StreamingGrepHandler::onComplete() {
    if (!error_ && !pathsOnly_) {
        spdlog::debug("Grep complete: {} matches across {} files", totalMatches_, filesSearched_);
    }
}

Result<GrepResponse> DaemonClient::StreamingGrepHandler::getResults() const {
    if (error_) {
        return *error_;
    }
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

// Streaming grep helper method
boost::asio::awaitable<Result<GrepResponse>> DaemonClient::streamingGrep(const GrepRequest& req) {
    // If pathsOnly or filesOnly/countOnly, we can progressively print in handler
    size_t perFileCap = 0;
    if (req.maxMatches > 0) {
        perFileCap = req.maxMatches;
    }
    auto handler =
        std::make_shared<StreamingGrepHandler>(req.pathsOnly || req.filesOnly, perFileCap);

    auto result = co_await sendRequestStreaming(req, handler);
    if (!result) {
        co_return result.error();
    }

    co_return handler->getResults();
}

// Streaming AddDocument helper: header-first then final chunk contains full response
boost::asio::awaitable<Result<AddDocumentResponse>>
DaemonClient::streamingAddDocument(const AddDocumentRequest& req) {
    struct AddDocHandler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            // In unary (non-streaming) server paths, the full AddDocumentResponse may arrive here.
            if (auto* add = std::get_if<AddDocumentResponse>(&headerResponse)) {
                // The transport can retry on a fresh connection after EOF using the same
                // handler. A valid response from that retry supersedes the prior attempt's
                // transport error.
                error.reset();
                value = *add;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
            if (auto* st = std::get_if<StatusResponse>(&headerResponse)) {
                std::string statusStr = st->overallStatus.empty()
                                            ? (st->ready ? "ready" : "initializing")
                                            : st->overallStatus;
                error = Error{ErrorCode::InvalidState,
                              std::string("Daemon not ready yet (status=") + statusStr + ")"};
                return;
            }
        }
        bool onChunkReceived(const Response& chunkResponse, bool isLastChunk) override {
            if (auto* err = std::get_if<ErrorResponse>(&chunkResponse)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* st = std::get_if<StatusResponse>(&chunkResponse)) {
                // When daemon is not ready, dispatcher returns StatusResponse instead of
                // processing the request. Surface a friendly message and stop.
                std::string statusStr = st->overallStatus.empty()
                                            ? (st->ready ? "ready" : "initializing")
                                            : st->overallStatus;
                error = Error{ErrorCode::InvalidState,
                              std::string("Daemon not ready yet (status=") + statusStr + ")"};
                return false;
            }
            if (auto* add = std::get_if<AddDocumentResponse>(&chunkResponse)) {
                if (!isLastChunk) {
                    // We expect the full response as the last chunk; ignore interim
                    return true;
                }
                error.reset();
                value = *add;
                return true;
            }
            // Ignore other chunk types
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<AddDocumentResponse> value;
    };

    static constexpr int kMaxRetries = 3;
    static constexpr std::array<int, kMaxRetries> kRetryDelaysMs = {25, 50, 100};

    auto isTransientAddError = [](const Error& err) {
        const std::string& msg = err.message;
        if (auto kindOpt = yams::daemon::parseIpcFailureKind(msg)) {
            return yams::daemon::isTransient(*kindOpt);
        }

        return (err.code == ErrorCode::NetworkError) &&
               (msg.find("Connection closed") != std::string::npos ||
                msg.find("Connection reset") != std::string::npos ||
                msg.find("ECONNRESET") != std::string::npos ||
                msg.find("EPIPE") != std::string::npos ||
                msg.find("Broken pipe") != std::string::npos ||
                msg.find("read header failed") != std::string::npos ||
                msg.find("read payload failed") != std::string::npos ||
                msg.find("Read failed") != std::string::npos);
    };

    Error lastErr{ErrorCode::InvalidData, "Missing AddDocumentResponse in stream"};

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto handler = std::make_shared<AddDocHandler>();
        auto result = co_await sendRequestStreaming(req, handler);
        if (result) {
            if (handler->error.has_value()) {
                lastErr = *handler->error;
            } else if (handler->value.has_value()) {
                co_return *handler->value;
            } else {
                lastErr = Error{ErrorCode::InvalidData, "Missing AddDocumentResponse in stream"};
            }
        } else {
            lastErr = result.error();
        }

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
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& r) override {
            if (auto* fin = std::get_if<EmbeddingResponse>(&r))
                value = *fin;
            if (auto* er = std::get_if<ErrorResponse>(&r))
                error = makeErrorFromResponse(*er);
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* ev = std::get_if<EmbeddingEvent>(&r)) {
                spdlog::info("[embed] model={} processed={} total={} success={} failure={} {}",
                             ev->modelName, ev->processed, ev->total, ev->success, ev->failure,
                             ev->message);
                (void)isLast;
                return true;
            }
            if (auto* er = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*er);
                return false;
            }
            if (auto* fin = std::get_if<EmbeddingResponse>(&r)) {
                if (isLast)
                    value = *fin;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        std::optional<Error> error;
        std::optional<EmbeddingResponse> value;
    };
    auto h = std::make_shared<Handler>();
    spdlog::info("DaemonClient::generateEmbedding sending request model='{}'", req.modelName);
    auto r = co_await sendRequestStreaming(req, h);
    spdlog::info("DaemonClient::generateEmbedding sendRequestStreaming done ok={} error?{}",
                 r.has_value(), r ? 0 : 1);
    if (!r)
        co_return r.error();
    if (h->error.has_value())
        co_return *h->error;
    if (h->value.has_value())
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing EmbeddingResponse in stream"};
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::generateBatchEmbeddings(const BatchEmbeddingRequest& req) {
    // Route through streaming path even for batch for progress events
    co_return co_await streamingBatchEmbeddings(req);
}

boost::asio::awaitable<Result<BatchEmbeddingResponse>>
DaemonClient::streamingBatchEmbeddings(const BatchEmbeddingRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        Handler() {}
        void onHeaderReceived(const Response& headerResponse) override {
            // Support unary (non-chunked) server responses: final may arrive as header
            if (auto* fin = std::get_if<BatchEmbeddingResponse>(&headerResponse)) {
                // Treat as final; no partials were sent
                value = *fin;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                // Progress only; continue
                (void)e;
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<BatchEmbeddingResponse>(&r)) {
                if (!isLast) {
                    // Partial chunk – accumulate embeddings client-side
                    if (fin->dimensions > 0 && dim == 0)
                        dim = fin->dimensions;
                    if (!value)
                        value = BatchEmbeddingResponse{};
                    if (value->dimensions == 0 && fin->dimensions > 0)
                        value->dimensions = fin->dimensions;
                    value->embeddings.reserve(value->embeddings.size() + fin->embeddings.size());
                    for (auto& v : fin->embeddings)
                        value->embeddings.push_back(std::move(v));
                    value->successCount += fin->embeddings.size();
                    return true;
                }
                // Last chunk – may be summary only; ensure value is set
                if (!value)
                    value = *fin; // fallback if server sent full final
                else {
                    value->modelUsed = fin->modelUsed;
                    if (value->dimensions == 0)
                        value->dimensions = fin->dimensions;
                }
                return true;
            }
            if (auto* init = std::get_if<GetInitResponse>(&r)) {
                // Store handle to download after stream completes
                initResp = *init;
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<BatchEmbeddingResponse> value;
        size_t dim{0};
        std::optional<GetInitResponse> initResp;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->value.has_value())
        co_return *handler->value;
    if (handler->initResp.has_value()) {
        // Download to memory, reconstruct BatchEmbeddingResponse
        const auto& ir = *handler->initResp;
        // Fetch bytes
        std::string data;
        data.reserve(static_cast<size_t>(ir.totalSize));
        uint64_t remaining = ir.totalSize;
        uint64_t offset = 0;
        const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : 256 * 1024;
        while (remaining > 0) {
            GetChunkRequest creq{ir.transferId, offset,
                                 static_cast<uint32_t>(std::min<uint64_t>(remaining, step))};
            Request chunk_req{creq};
            auto cres = co_await sendRequest(std::move(chunk_req));
            if (!cres)
                co_return cres.error();
            auto* chunk = std::get_if<GetChunkResponse>(&cres.value());
            if (!chunk)
                co_return Error{ErrorCode::InvalidData, "Invalid chunk response"};
            if (!chunk->data.empty())
                data.append(chunk->data);
            const uint64_t wrote = chunk->data.size();
            if (wrote == 0 && chunk->bytesRemaining == remaining)
                break;
            offset += wrote;
            remaining = chunk->bytesRemaining;
        }
        if (ir.transferId != 0) {
            GetEndRequest ereq{ir.transferId};
            Request end_req{ereq};
            (void)co_await sendRequest(std::move(end_req));
        }
        // Parse metadata
        size_t dim = 0, count = 0;
        try {
            auto it = ir.metadata.find("dim");
            if (it != ir.metadata.end())
                dim = static_cast<size_t>(std::stoul(it->second));
            it = ir.metadata.find("count");
            if (it != ir.metadata.end())
                count = static_cast<size_t>(std::stoul(it->second));
        } catch (const std::exception& e) {
            spdlog::debug("streamingBatchEmbeddings: failed to parse metadata: {}", e.what());
            dim = 0;
            count = 0;
        }
        if (dim == 0 || count == 0)
            co_return Error{ErrorCode::InvalidData, "Missing embedding metadata"};
        // Reconstruct embeddings from little-endian f32
        const size_t bytes_needed = dim * count * sizeof(float);
        if (data.size() < bytes_needed)
            co_return Error{ErrorCode::InvalidData, "Downloaded size mismatch"};
        BatchEmbeddingResponse out;
        out.dimensions = dim;
        if (auto it = ir.metadata.find("model"); it != ir.metadata.end()) {
            out.modelUsed.append(it->second);
        }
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
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            // Support unary (non-chunked) server responses: final may arrive as header
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&headerResponse)) {
                value = *fin;
                return;
            }
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
                return;
            }
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                try {
                    std::cout << "[embed] model=" << e->modelName;
                    if (e->total > 0) {
                        std::cout << " " << e->processed << "/" << e->total;
                    }
                    std::cout << " phase=" << e->phase;
                    if (e->phase == "completed" || e->success > 0 || e->failure > 0 ||
                        e->inserted > 0) {
                        std::cout << " success=" << e->success << " failure=" << e->failure
                                  << " inserted=" << e->inserted;
                    }
                    if (!e->message.empty()) {
                        std::cout << " " << e->message;
                    }
                    std::cout << "\n";
                    std::cout.flush();
                } catch (const std::exception& ex) {
                    spdlog::debug("streamingEmbedDocuments: progress output failed: {}", ex.what());
                }
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&r)) {
                if (!isLast)
                    return true;
                value = *fin;
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::optional<EmbedDocumentsResponse> value;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->value.has_value())
        co_return *handler->value;
    co_return Error{ErrorCode::InvalidData, "Missing EmbedDocumentsResponse in stream"};
}

boost::asio::awaitable<Result<std::vector<EmbeddingEvent>>>
DaemonClient::callEvents(const EmbedDocumentsRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& headerResponse) override {
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
            }
        }
        bool onChunkReceived(const Response& r, bool /*isLast*/) override {
            if (auto* e = std::get_if<EmbeddingEvent>(&r)) {
                try {
                    events.push_back(*e);
                } catch (const std::exception& ex) {
                    spdlog::debug("callEvents: failed to push event: {}", ex.what());
                }
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            if (auto* fin = std::get_if<EmbedDocumentsResponse>(&r)) {
                (void)fin; // final stats are implied by events; keep API lean
                return true;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::optional<Error> error;
        std::vector<EmbeddingEvent> events;
    };

    auto handler = std::make_shared<Handler>();
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    co_return handler->events;
}

boost::asio::awaitable<Result<RepairResponse>>
DaemonClient::callRepair(const RepairRequest& req, std::function<void(const RepairEvent&)> onEvent,
                         std::function<void()> onActivity) {
    struct Handler : public ChunkedResponseHandler {
        explicit Handler(std::function<void(const RepairEvent&)> cb, std::function<void()> activity)
            : onEvent_(std::move(cb)), onActivity_(std::move(activity)) {}
        void onHeaderReceived(const Response& headerResponse) override {
            if (auto* err = std::get_if<ErrorResponse>(&headerResponse)) {
                error = makeErrorFromResponse(*err);
            }
        }
        bool onChunkReceived(const Response& r, bool /*isLast*/) override {
            if (onActivity_)
                onActivity_();
            if (auto* ev = std::get_if<RepairEvent>(&r)) {
                if (onEvent_)
                    onEvent_(*ev);
                return true;
            }
            if (auto* fin = std::get_if<RepairResponse>(&r)) {
                finalResponse = *fin;
                return true;
            }
            if (auto* err = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*err);
                return false;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        void onComplete() override {}
        std::function<void(const RepairEvent&)> onEvent_;
        std::function<void()> onActivity_;
        std::optional<Error> error;
        std::optional<RepairResponse> finalResponse;
    };

    auto handler = std::make_shared<Handler>(std::move(onEvent), std::move(onActivity));
    auto result = co_await sendRequestStreaming(req, handler);
    if (!result)
        co_return result.error();
    if (handler->error.has_value())
        co_return *handler->error;
    if (handler->finalResponse.has_value())
        co_return *handler->finalResponse;
    // If no final response was captured, synthesize an empty one
    RepairResponse empty;
    empty.success = true;
    co_return empty;
}

boost::asio::awaitable<Result<ModelLoadResponse>>
DaemonClient::loadModel(const LoadModelRequest& req) {
    struct Handler : public ChunkedResponseHandler {
        void onHeaderReceived(const Response& r) override {
            if (auto* fin = std::get_if<ModelLoadResponse>(&r))
                value = *fin;
            if (auto* er = std::get_if<ErrorResponse>(&r))
                error = makeErrorFromResponse(*er);
        }
        bool onChunkReceived(const Response& r, bool isLast) override {
            if (auto* ev = std::get_if<ModelLoadEvent>(&r)) {
                if (ev->bytesTotal > 0) {
                    spdlog::info("[model] {} {} {}/{} bytes {}", ev->modelName, ev->phase,
                                 ev->bytesLoaded, ev->bytesTotal, ev->message);
                } else {
                    spdlog::info("[model] {} {} {}", ev->modelName, ev->phase, ev->message);
                }
                (void)isLast;
                return true;
            }
            if (auto* er = std::get_if<ErrorResponse>(&r)) {
                error = makeErrorFromResponse(*er);
                return false;
            }
            if (auto* fin = std::get_if<ModelLoadResponse>(&r)) {
                if (isLast)
                    value = *fin;
            }
            return true;
        }
        void onError(const Error& e) override { error = e; }
        std::optional<Error> error;
        std::optional<ModelLoadResponse> value;
    };
    auto h = std::make_shared<Handler>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->error.has_value())
        co_return *h->error;
    if (h->value.has_value())
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing ModelLoadResponse in stream"};
}

boost::asio::awaitable<Result<SuccessResponse>>
DaemonClient::unloadModel(const UnloadModelRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<SuccessResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing SuccessResponse in stream"};
}

boost::asio::awaitable<Result<ModelStatusResponse>>
DaemonClient::getModelStatus(const ModelStatusRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<ModelStatusResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing ModelStatusResponse in stream"};
}

boost::asio::awaitable<Result<GetStatsResponse>>
DaemonClient::getStats(const GetStatsRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<GetStatsResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing GetStatsResponse in stream"};
}

boost::asio::awaitable<Result<UpdateDocumentResponse>>
DaemonClient::updateDocument(const UpdateDocumentRequest& req) {
    auto h = std::make_shared<daemon::client::UnaryHandler<UpdateDocumentResponse>>();
    auto r = co_await sendRequestStreaming(req, h);
    if (!r)
        co_return r.error();
    if (h->hasError())
        co_return h->error();
    if (h->value)
        co_return *h->value;
    co_return Error{ErrorCode::InvalidData, "Missing UpdateDocumentResponse in stream"};
}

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

boost::asio::awaitable<Result<void>> DaemonClient::getToStdout(const GetInitRequest& req) {
    if (auto c = co_await connect(); !c)
        co_return c.error();
    auto init = co_await call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly) {
        co_return Result<void>();
    }
    uint64_t remaining = ir.totalSize;
    if (req.maxBytes > 0 && req.maxBytes < remaining)
        remaining = req.maxBytes;
    uint64_t offset = 0;
    const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : req.chunkSize;
    while (remaining > 0) {
        uint32_t ask = static_cast<uint32_t>(std::min<uint64_t>(remaining, step));
        GetChunkRequest creq{ir.transferId, offset, ask};
        auto cres = co_await call<GetChunkRequest>(creq);
        if (!cres)
            co_return cres.error();
        auto& chunk = cres.value();
        if (!chunk.data.empty()) {
            std::cout.write(chunk.data.data(), static_cast<std::streamsize>(chunk.data.size()));
        }
        uint64_t wrote = chunk.data.size();
        if (wrote == 0 && chunk.bytesRemaining == remaining)
            break;
        offset += wrote;
        if (remaining >= wrote)
            remaining -= wrote;
        else
            remaining = 0;
        if (chunk.bytesRemaining < remaining)
            remaining = chunk.bytesRemaining;
    }
    if (ir.transferId != 0) {
        GetEndRequest ereq{ir.transferId};
        (void)co_await call<GetEndRequest>(ereq);
    }
    if (config_.singleUseConnections) {
        disconnect();
    }
    co_return Result<void>();
}

boost::asio::awaitable<Result<void>>
DaemonClient::getToFile(const GetInitRequest& req, const std::filesystem::path& outputPath) {
    if (auto c = co_await connect(); !c)
        co_return c.error();
    auto init = co_await call<GetInitRequest>(req);
    if (!init)
        co_return init.error();
    const auto& ir = init.value();
    if (req.metadataOnly) {
        co_return Result<void>();
    }
    std::ofstream out(outputPath, std::ios::binary);
    if (!out)
        co_return Error{ErrorCode::WriteError, "Failed to open output path"};
    uint64_t remaining = ir.totalSize;
    if (req.maxBytes > 0 && req.maxBytes < remaining)
        remaining = req.maxBytes;
    uint64_t offset = 0;
    const uint32_t step = ir.chunkSize > 0 ? ir.chunkSize : req.chunkSize;
    while (remaining > 0) {
        uint32_t ask = static_cast<uint32_t>(std::min<uint64_t>(remaining, step));
        GetChunkRequest creq{ir.transferId, offset, ask};
        auto cres = co_await call<GetChunkRequest>(creq);
        if (!cres)
            co_return cres.error();
        auto& chunk = cres.value();
        if (!chunk.data.empty()) {
            out.write(chunk.data.data(), static_cast<std::streamsize>(chunk.data.size()));
        }
        uint64_t wrote = chunk.data.size();
        if (wrote == 0 && chunk.bytesRemaining == remaining)
            break;
        offset += wrote;
        if (remaining >= wrote)
            remaining -= wrote;
        else
            remaining = 0;
        if (chunk.bytesRemaining < remaining)
            remaining = chunk.bytesRemaining;
    }
    out.close();
    if (ir.transferId != 0) {
        GetEndRequest ereq{ir.transferId};
        (void)co_await call<GetEndRequest>(ereq);
    }
    if (config_.singleUseConnections) {
        disconnect();
    }
    co_return Result<void>();
}

} // namespace yams::daemon
