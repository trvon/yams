#include <yams/daemon/ipc/streaming_processor.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <boost/asio/use_awaitable.hpp>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/proto_serializer.h>
#include <yams/profiling.h>

namespace {

bool response_fits_single_chunk(const yams::daemon::Response& response,
                                std::size_t chunk_size_bytes) {
    if (chunk_size_bytes == 0) {
        return false;
    }
    yams::daemon::Message probe{};
    probe.version = yams::daemon::PROTOCOL_VERSION;
    probe.requestId = 0;
    probe.timestamp = std::chrono::steady_clock::now();
    probe.payload = response;
    auto encoded = yams::daemon::ProtoSerializer::encode_payload(probe);
    return encoded && encoded.value().size() <= chunk_size_bytes;
}

} // namespace

namespace yams::daemon {

void StreamingRequestProcessor::reset_state() {
    pending_request_.reset();
    pending_final_.reset();
    cursor_ = std::monostate{};
    mode_ = Mode::None;
    heartbeat_sent_ = false;
    pending_total_ = 0;
}

std::size_t
StreamingRequestProcessor::compute_item_chunk_count(std::size_t approx_bytes_per_item) const {
    YAMS_ZONE_SCOPED_N("SRP::compute_item_chunk_count");
    std::size_t target = cfg_.chunk_size > 0
                             ? (cfg_.chunk_size / std::max<std::size_t>(approx_bytes_per_item, 1))
                             : 256;
    const auto snap = MuxMetricsRegistry::instance().snapshot();
    const int64_t q = snap.queuedBytes;
    if (q > static_cast<int64_t>(TuneAdvisor::streamMuxVeryHighBytes())) {
        target = static_cast<std::size_t>(static_cast<double>(target) *
                                          TuneAdvisor::streamPageFactorVeryHighDiv());
    } else if (q > static_cast<int64_t>(TuneAdvisor::streamMuxHighBytes())) {
        target = static_cast<std::size_t>(static_cast<double>(target) *
                                          TuneAdvisor::streamPageFactorHighDiv());
    } else if (q < static_cast<int64_t>(TuneAdvisor::streamMuxLight1Bytes())) {
        target = static_cast<std::size_t>(static_cast<double>(target) *
                                          TuneAdvisor::streamPageFactorLight1Mul());
    } else if (q < static_cast<int64_t>(TuneAdvisor::streamMuxLight2Bytes())) {
        target = static_cast<std::size_t>(static_cast<double>(target) *
                                          TuneAdvisor::streamPageFactorLight2Mul());
    } else if (q < static_cast<int64_t>(TuneAdvisor::streamMuxLight3Bytes())) {
        target = static_cast<std::size_t>(static_cast<double>(target) *
                                          TuneAdvisor::streamPageFactorLight3Mul());
    }
    return std::clamp<std::size_t>(target, TuneAdvisor::streamPageClampMin(),
                                   TuneAdvisor::streamPageClampMax());
}

template <typename RespT, auto ItemsMember, std::size_t ApproxBytesPerItem, typename CopyMetaFn>
RequestProcessor::ResponseChunk
StreamingRequestProcessor::emit_paged_chunk(PagedCursor<RespT>& cursor, CopyMetaFn&& populateMeta) {
    auto& allItems = cursor.full.*ItemsMember;
    const std::size_t total = allItems.size();
    const std::size_t start = cursor.pos;
    const std::size_t end = std::min(start + compute_item_chunk_count(ApproxBytesPerItem), total);

    RespT chunk{};
    populateMeta(chunk, cursor.full, start == 0);
    auto& chunkItems = chunk.*ItemsMember;
    chunkItems.reserve(end - start);
    for (std::size_t i = start; i < end; ++i) {
        chunkItems.push_back(std::move(allItems[i]));
    }
    cursor.pos = end;
    const bool isLast = (end >= total);
    if (isLast) {
        reset_state();
    }
    return RequestProcessor::ResponseChunk{.data = Response{std::move(chunk)},
                                           .is_last_chunk = isLast};
}

boost::asio::awaitable<Response> StreamingRequestProcessor::process(const Request& request) {
    co_return co_await delegate_->process(request);
}

boost::asio::awaitable<std::optional<Response>>
StreamingRequestProcessor::process_streaming_impl(Request request) {
    reset_state();
    Request& req = request;
    try {
        if (std::holds_alternative<BatchEmbeddingRequest>(req)) {
            mode_ = Mode::BatchEmbed;
            auto final = co_await delegate_->process(req);
            if (auto* r = std::get_if<BatchEmbeddingResponse>(&final)) {
                pending_total_ = r->successCount;
            }
            pending_final_ = std::move(final);
            co_return std::nullopt;
        }

        if (auto* ed = std::get_if<EmbedDocumentsRequest>(&req)) {
            mode_ = Mode::EmbedDocs;
            pending_total_ = ed->documentHashes.size();
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        if (std::holds_alternative<SearchRequest>(req)) {
            auto final = co_await delegate_->process(req);
            if (!std::holds_alternative<SearchResponse>(final) ||
                response_fits_single_chunk(final, cfg_.chunk_size)) {
                co_return final;
            }
            mode_ = Mode::Search;
            cursor_.emplace<PagedCursor<SearchResponse>>(
                PagedCursor<SearchResponse>{std::move(std::get<SearchResponse>(final)), 0});
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        if (std::holds_alternative<ListRequest>(req)) {
            auto final = co_await delegate_->process(req);
            if (!std::holds_alternative<ListResponse>(final) ||
                response_fits_single_chunk(final, cfg_.chunk_size)) {
                co_return final;
            }
            mode_ = Mode::List;
            cursor_.emplace<PagedCursor<ListResponse>>(
                PagedCursor<ListResponse>{std::move(std::get<ListResponse>(final)), 0});
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        if (std::holds_alternative<GrepRequest>(req)) {
            mode_ = Mode::Grep;
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        if (std::holds_alternative<RepairRequest>(req)) {
            mode_ = Mode::Repair;
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        if (std::holds_alternative<AddDocumentRequest>(req) ||
            std::holds_alternative<GenerateEmbeddingRequest>(req) ||
            std::holds_alternative<LoadModelRequest>(req)) {
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
            co_return std::nullopt;
        }

        co_return co_await delegate_->process(request);
    } catch (...) {
        if (!pending_request_.has_value()) {
            pending_request_.emplace(std::make_unique<Request>(std::move(request)));
        }
        co_return std::nullopt;
    }
}

boost::asio::awaitable<std::optional<Response>>
StreamingRequestProcessor::process_streaming(const Request& request) {
    co_return co_await process_streaming_impl(Request{request});
}

boost::asio::awaitable<std::optional<Response>>
StreamingRequestProcessor::process_streaming(Request&& request) {
    co_return co_await process_streaming_impl(std::move(request));
}

bool StreamingRequestProcessor::supports_streaming(const Request& request) const {
    if (std::holds_alternative<SearchRequest>(request) ||
        std::holds_alternative<ListRequest>(request) ||
        std::holds_alternative<GrepRequest>(request) ||
        std::holds_alternative<AddDocumentRequest>(request) ||
        std::holds_alternative<BatchEmbeddingRequest>(request) ||
        std::holds_alternative<EmbedDocumentsRequest>(request) ||
        std::holds_alternative<GenerateEmbeddingRequest>(request) ||
        std::holds_alternative<LoadModelRequest>(request) ||
        std::holds_alternative<RepairRequest>(request)) {
        return true;
    }
    return delegate_->supports_streaming(request);
}

boost::asio::awaitable<RequestProcessor::ResponseChunk> StreamingRequestProcessor::next_chunk() {
#if defined(TRACY_ENABLE)
    YAMS_FIBER_ENTER("srp_chunk");
    struct FiberGuard {
        ~FiberGuard() { YAMS_FIBER_LEAVE(); }
    } _fg;
#endif
    try {
        // 1) Initial typed starter/heartbeat chunk (never last).
        if ((pending_request_.has_value() || pending_final_.has_value()) && !heartbeat_sent_) {
            heartbeat_sent_ = true;
            if (mode_ == Mode::BatchEmbed || mode_ == Mode::EmbedDocs) {
                co_return ResponseChunk{.data = Response{SuccessResponse{"embedding started"}},
                                        .is_last_chunk = false};
            }
            if (mode_ == Mode::Search) {
                SearchResponse r{};
                r.totalCount = 0;
                r.elapsed = std::chrono::milliseconds(0);
                co_return ResponseChunk{.data = Response{std::move(r)}, .is_last_chunk = false};
            }
            if (mode_ == Mode::List) {
                ListResponse r{};
                r.totalCount = 0;
                co_return ResponseChunk{.data = Response{std::move(r)}, .is_last_chunk = false};
            }
            if (mode_ == Mode::Grep) {
                GrepResponse r{};
                r.totalMatches = 0;
                r.filesSearched = 0;
                co_return ResponseChunk{.data = Response{std::move(r)}, .is_last_chunk = false};
            }
            if (pending_request_.has_value()) {
                const auto& req = **pending_request_;
                if (std::holds_alternative<GenerateEmbeddingRequest>(req)) {
                    co_return ResponseChunk{.data = Response{SuccessResponse{"embedding started"}},
                                            .is_last_chunk = false};
                }
                if (const auto* lmr = std::get_if<LoadModelRequest>(&req)) {
                    ModelLoadEvent mev{};
                    mev.phase = "started";
                    mev.message = "load started";
                    mev.modelName = lmr->modelName;
                    co_return ResponseChunk{.data = Response{std::move(mev)},
                                            .is_last_chunk = false};
                }
            }
            co_return ResponseChunk{.data = Response{SuccessResponse{"Streaming started"}},
                                    .is_last_chunk = false};
        }

        // 2) Single-shot deferred responses (BatchEmbed, EmbedDocs, Add/Embed/LoadModel).
        if (mode_ == Mode::BatchEmbed || mode_ == Mode::EmbedDocs) {
            if (pending_final_.has_value()) {
                auto final = std::move(*pending_final_);
                reset_state();
                co_return ResponseChunk{.data = std::move(final), .is_last_chunk = true};
            }
            if (mode_ == Mode::EmbedDocs && pending_request_.has_value()) {
                auto final = co_await delegate_->process(**pending_request_);
                reset_state();
                co_return ResponseChunk{.data = std::move(final), .is_last_chunk = true};
            }
            auto err = dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                   "Missing final response for embedding");
            reset_state();
            co_return ResponseChunk{.data = Response{std::move(err)}, .is_last_chunk = true};
        }

        if (pending_request_.has_value()) {
            const auto& req = **pending_request_;
            if (std::holds_alternative<GenerateEmbeddingRequest>(req) ||
                std::holds_alternative<LoadModelRequest>(req) ||
                std::holds_alternative<AddDocumentRequest>(req)) {
                auto final = co_await delegate_->process(req);
                reset_state();
                co_return ResponseChunk{.data = std::move(final), .is_last_chunk = true};
            }

            // Lazily materialize Search/List/Grep cursor on first post-heartbeat chunk if needed.
            if (std::holds_alternative<std::monostate>(cursor_) &&
                (mode_ == Mode::Search || mode_ == Mode::List || mode_ == Mode::Grep)) {
                auto r = co_await delegate_->process(req);
                if (mode_ == Mode::Search && std::holds_alternative<SearchResponse>(r)) {
                    cursor_.emplace<PagedCursor<SearchResponse>>(
                        PagedCursor<SearchResponse>{std::move(std::get<SearchResponse>(r)), 0});
                } else if (mode_ == Mode::List && std::holds_alternative<ListResponse>(r)) {
                    cursor_.emplace<PagedCursor<ListResponse>>(
                        PagedCursor<ListResponse>{std::move(std::get<ListResponse>(r)), 0});
                } else if (mode_ == Mode::Grep && std::holds_alternative<GrepResponse>(r)) {
                    cursor_.emplace<PagedCursor<GrepResponse>>(
                        PagedCursor<GrepResponse>{std::move(std::get<GrepResponse>(r)), 0});
                } else {
                    reset_state();
                    co_return ResponseChunk{.data = std::move(r), .is_last_chunk = true};
                }
            }
        }

        // 3) Paged cursor emission (Search / List / Grep).
        if (auto* sc = std::get_if<PagedCursor<SearchResponse>>(&cursor_)) {
            co_return emit_paged_chunk<SearchResponse, &SearchResponse::results, 512>(
                *sc, [](SearchResponse& chunk, SearchResponse& full, bool isFirst) {
                    chunk.totalCount = full.totalCount;
                    chunk.elapsed = full.elapsed;
                    if (isFirst) {
                        chunk.traceId = std::move(full.traceId);
                        chunk.queryInfo = std::move(full.queryInfo);
                        chunk.searchStats = std::move(full.searchStats);
                    }
                });
        }
        if (auto* lc = std::get_if<PagedCursor<ListResponse>>(&cursor_)) {
            co_return emit_paged_chunk<ListResponse, &ListResponse::items, 2048>(
                *lc, [](ListResponse& chunk, ListResponse& full, bool isFirst) {
                    chunk.totalCount = full.totalCount;
                    if (isFirst) {
                        chunk.queryInfo = std::move(full.queryInfo);
                        chunk.listStats = std::move(full.listStats);
                        chunk.changeSeq = full.changeSeq;
                        chunk.etag = std::move(full.etag);
                        chunk.unchanged = full.unchanged;
                        chunk.timedOut = full.timedOut;
                    }
                });
        }
        if (auto* gc = std::get_if<PagedCursor<GrepResponse>>(&cursor_)) {
            co_return emit_paged_chunk<GrepResponse, &GrepResponse::matches, 1024>(
                *gc, [](GrepResponse& chunk, GrepResponse& full, bool isFirst) {
                    chunk.totalMatches = full.totalMatches;
                    chunk.filesSearched = full.filesSearched;
                    chunk.regexMatches = full.regexMatches;
                    chunk.semanticMatches = full.semanticMatches;
                    chunk.executionTimeMs = full.executionTimeMs;
                    if (isFirst) {
                        chunk.queryInfo = std::move(full.queryInfo);
                        chunk.searchStats = std::move(full.searchStats);
                        chunk.filesWith = std::move(full.filesWith);
                        chunk.filesWithout = std::move(full.filesWithout);
                        chunk.pathsOnly = std::move(full.pathsOnly);
                    }
                });
        }

        reset_state();
        co_return ResponseChunk{.data = Response{SuccessResponse{"End of stream"}},
                                .is_last_chunk = true};
    } catch (const std::exception& e) {
        spdlog::error("StreamingRequestProcessor::next_chunk() exception: {}", e.what());
        auto err = dispatch::makeErrorResponse(ErrorCode::InternalError,
                                               std::string("Streaming error: ") + e.what());
        co_return ResponseChunk{.data = Response{std::move(err)}, .is_last_chunk = true};
    }
}

} // namespace yams::daemon
