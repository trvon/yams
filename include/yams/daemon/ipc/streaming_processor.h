#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <variant>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/request_handler.h>

namespace yams::daemon {

// StreamingRequestProcessor decorates another RequestProcessor and provides
// first-class streaming for common response types by chunking logical payloads
// (SearchResponse.results, ListResponse.items, GrepResponse.matches) rather
// than raw framed bytes.
class StreamingRequestProcessor : public RequestProcessor {
public:
    StreamingRequestProcessor(std::shared_ptr<RequestProcessor> delegate,
                              RequestHandler::Config cfg)
        : delegate_(std::move(delegate)), cfg_(std::move(cfg)) {}

    [[nodiscard]] boost::asio::awaitable<Response> process(const Request& request) override;

    // Returns std::nullopt to signal chunked streaming; stores internal state
    // and serves chunks from next_chunk(). When not recognized, delegates.
    [[nodiscard]] boost::asio::awaitable<std::optional<Response>>
    process_streaming(const Request& request) override;

    // Prefer this overload for rvalues to take ownership into the coroutine
    // frame and avoid lifetime pitfalls when callers pass temporaries.
    [[nodiscard]] boost::asio::awaitable<std::optional<Response>>
    process_streaming(Request&& request);

    [[nodiscard]] bool supports_streaming(const Request& request) const override;

    [[nodiscard]] boost::asio::awaitable<RequestProcessor::ResponseChunk> next_chunk() override;

#ifdef YAMS_TESTING
    static int _test_get_batch_embed_steps();
    static int _test_get_embed_docs_steps();
    static int _test_get_final_emits();
#endif

private:
    template <typename RespT> struct PagedCursor {
        RespT full{};
        std::size_t pos{0};
    };

    using CursorVariant = std::variant<std::monostate, PagedCursor<SearchResponse>,
                                       PagedCursor<ListResponse>, PagedCursor<GrepResponse>>;

    enum class Mode { None, Search, List, Grep, BatchEmbed, EmbedDocs, Repair };

    [[nodiscard]] boost::asio::awaitable<std::optional<Response>>
    process_streaming_impl(Request request);

    std::size_t compute_item_chunk_count(std::size_t approx_bytes_per_item) const;
    void reset_state();

    template <typename RespT, auto ItemsMember, std::size_t ApproxBytesPerItem, typename CopyMetaFn>
    RequestProcessor::ResponseChunk emit_paged_chunk(PagedCursor<RespT>& cursor,
                                                     CopyMetaFn&& populateMeta);

    std::shared_ptr<RequestProcessor> delegate_;
    RequestHandler::Config cfg_;
    std::optional<std::unique_ptr<Request>> pending_request_;
    std::optional<Response> pending_final_;
    CursorVariant cursor_;
    Mode mode_{Mode::None};
    bool heartbeat_sent_{false};
    std::size_t pending_total_{0};
};

} // namespace yams::daemon
