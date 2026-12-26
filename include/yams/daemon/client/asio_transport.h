#pragma once

#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#if __has_include(<boost/asio/awaitable.hpp>)
#include <boost/asio/awaitable.hpp>
#else
#include "boost/asio/awaitable.hpp"
#endif
#if __has_include(<boost/asio/local/stream_protocol.hpp>)
#include <boost/asio/local/stream_protocol.hpp>
#else
#include "boost/asio/local/stream_protocol.hpp"
#endif
#include <yams/core/types.h>
#include <yams/daemon/client/asio_connection.h>
#include <yams/daemon/client/client_transport.h>
#include <yams/daemon/client/transport_options.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::daemon {

// A minimal transport that uses native boost::asio to send framed requests
// and receive framed responses (unary and streaming).
class AsioTransportAdapter : public IClientTransport {
public:
    using Connection = AsioConnection;
    using Options = TransportOptions;

    explicit AsioTransportAdapter(const Options& opts);

    boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request req) override;

    using HeaderCallback = IClientTransport::HeaderCallback;
    using ChunkCallback = IClientTransport::ChunkCallback;
    using ErrorCallback = IClientTransport::ErrorCallback;
    using CompleteCallback = IClientTransport::CompleteCallback;

    boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request req, const HeaderCallback& onHeader,
                           const ChunkCallback& onChunk, const ErrorCallback& onError,
                           const CompleteCallback& onComplete) override;

private:
    // Multiplexing: per-socket connection shared across requests
    // Awaitable to allow async creation/connection path
    static boost::asio::awaitable<Result<std::shared_ptr<Connection>>>
    get_or_create_connection(const Options& opts);

    Options opts_;
};

} // namespace yams::daemon
