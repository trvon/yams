#pragma once

#include <functional>

namespace boost {
namespace asio {
class any_io_executor;
template <typename T, typename Executor> class awaitable;
} // namespace asio
} // namespace boost

#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::daemon {

class IClientTransport {
public:
    using HeaderCallback = std::function<void(const Response&)>;
    using ChunkCallback = std::function<bool(const Response&, bool)>;
    using ErrorCallback = std::function<void(const Error&)>;
    using CompleteCallback = std::function<void()>;

    virtual ~IClientTransport() = default;

    virtual boost::asio::awaitable<Result<Response>, boost::asio::any_io_executor>
    send_request(Request req) = 0;

    virtual boost::asio::awaitable<Result<void>, boost::asio::any_io_executor>
    send_request_streaming(Request req, const HeaderCallback& onHeader,
                           const ChunkCallback& onChunk, const ErrorCallback& onError,
                           const CompleteCallback& onComplete) = 0;
};

} // namespace yams::daemon
