#include <yams/daemon/client/in_process_transport.h>

#include <memory>
#include <optional>
#include <utility>

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/ipc/request_handler.h>
#include <yams/daemon/ipc/streaming_processor.h>

namespace yams::daemon {
namespace {

class DispatcherAdapter final : public RequestProcessor {
public:
    explicit DispatcherAdapter(RequestDispatcher* dispatcher) : dispatcher_(dispatcher) {}

    boost::asio::awaitable<Response> process(const Request& request) override {
        co_return co_await dispatcher_->dispatch(request);
    }

    boost::asio::awaitable<std::optional<Response>>
    process_streaming(const Request& request) override {
        co_return co_await dispatcher_->dispatch(request);
    }

    bool supports_streaming(const Request& request) const override {
        if (std::holds_alternative<SearchRequest>(request) ||
            std::holds_alternative<ListRequest>(request) ||
            std::holds_alternative<GrepRequest>(request) ||
            std::holds_alternative<AddDocumentRequest>(request) ||
            std::holds_alternative<BatchEmbeddingRequest>(request) ||
            std::holds_alternative<EmbedDocumentsRequest>(request) ||
            std::holds_alternative<RepairRequest>(request) ||
            std::holds_alternative<GenerateEmbeddingRequest>(request) ||
            std::holds_alternative<LoadModelRequest>(request)) {
            return true;
        }
        if (std::holds_alternative<GetInitRequest>(request) ||
            std::holds_alternative<GetChunkRequest>(request) ||
            std::holds_alternative<GetEndRequest>(request)) {
            return false;
        }
        return false;
    }

private:
    RequestDispatcher* dispatcher_;
};

Response make_stream_header(const Request& request) {
    if (std::holds_alternative<SearchRequest>(request)) {
        SearchResponse r;
        r.totalCount = 0;
        r.elapsed = std::chrono::milliseconds(0);
        return r;
    }
    if (std::holds_alternative<ListRequest>(request)) {
        ListResponse r;
        r.totalCount = 0;
        return r;
    }
    if (std::holds_alternative<GrepRequest>(request)) {
        GrepResponse r;
        r.totalMatches = 0;
        r.filesSearched = 0;
        return r;
    }
    return SuccessResponse{"Streaming response"};
}

// Runs `work` on the host's executor and resumes the caller with its result. Cancelling the caller
// does not reach the work: a signal may only be emitted on the executor that runs the coroutine,
// and streaming callbacks may use caller state until the work ends.
template <typename T, typename Work>
boost::asio::awaitable<Result<T>> runOnHost(boost::asio::any_io_executor hostExecutor, Work work) {
    co_return co_await boost::asio::co_spawn(
        std::move(hostExecutor), std::move(work),
        boost::asio::bind_cancellation_slot(boost::asio::cancellation_slot{},
                                            boost::asio::use_awaitable));
}

} // namespace

Result<std::shared_ptr<IClientTransport>>
makeInProcessTransport(const std::filesystem::path& dataDir) {
    EmbeddedServiceHost::Options options;
    options.dataDir = dataDir;
    auto host = EmbeddedServiceHost::getOrCreate(options);
    if (!host) {
        return host.error();
    }
    return std::static_pointer_cast<IClientTransport>(
        std::make_shared<InProcessTransport>(std::move(host.value())));
}

boost::asio::awaitable<Result<Response>> InProcessTransport::send_request(Request request) {
    Request ownedReq = std::move(request);

    if (!host_) {
        co_return Error{ErrorCode::NotInitialized, "Embedded service host unavailable"};
    }

    auto* dispatcher = host_->getDispatcher();
    if (!dispatcher) {
        co_return Error{ErrorCode::NotInitialized, "Embedded request dispatcher unavailable"};
    }

    co_return co_await runOnHost<Response>(
        host_->getExecutor(),
        [dispatcher,
         request = std::move(ownedReq)]() mutable -> boost::asio::awaitable<Result<Response>> {
            try {
                co_return co_await dispatcher->dispatch(request);
            } catch (const std::exception& e) {
                co_return Error{ErrorCode::InternalError, e.what()};
            } catch (...) {
                co_return Error{ErrorCode::InternalError, "In-process request dispatch failed"};
            }
        });
}

boost::asio::awaitable<Result<void>> InProcessTransport::send_request_streaming(
    Request request, const HeaderCallback& onHeader, const ChunkCallback& onChunk,
    const ErrorCallback& onError, const CompleteCallback& onComplete) {
    if (!host_) {
        co_return Error{ErrorCode::NotInitialized, "Embedded service host unavailable"};
    }

    auto* dispatcher = host_->getDispatcher();
    if (!dispatcher) {
        co_return Error{ErrorCode::NotInitialized, "Embedded request dispatcher unavailable"};
    }

    co_return co_await runOnHost<void>(
        host_->getExecutor(),
        [dispatcher, request = std::move(request), onHeader, onChunk, onError,
         onComplete]() mutable -> boost::asio::awaitable<Result<void>> {
            try {
                auto adapter = std::make_shared<DispatcherAdapter>(dispatcher);
                RequestHandler::Config cfg;
                auto processor = std::make_shared<StreamingRequestProcessor>(adapter, cfg);

                auto immediate = co_await processor->process_streaming(request);
                if (immediate.has_value()) {
                    // Match the socket transport's non-chunked response contract:
                    // the header carries the complete response, followed by completion.
                    // Sending it again as a chunk duplicates content/results in collectors.
                    if (onHeader) {
                        onHeader(immediate.value());
                    }
                    if (onComplete) {
                        onComplete();
                    }
                    co_return Result<void>();
                }

                if (onHeader) {
                    onHeader(make_stream_header(request));
                }

                bool done = false;
                while (!done) {
                    auto chunk = co_await processor->next_chunk();
                    if (onChunk) {
                        bool keepGoing = onChunk(chunk.data, chunk.is_last_chunk);
                        if (!keepGoing) {
                            done = true;
                        }
                    }
                    if (chunk.is_last_chunk) {
                        done = true;
                    }
                }

                if (onComplete) {
                    onComplete();
                }
                co_return Result<void>();
            } catch (const std::exception& e) {
                Error err{ErrorCode::InternalError, e.what()};
                if (onError) {
                    onError(err);
                }
                co_return err;
            } catch (...) {
                Error err{ErrorCode::InternalError, "In-process streaming dispatch failed"};
                if (onError) {
                    onError(err);
                }
                co_return err;
            }
        });
}

} // namespace yams::daemon
