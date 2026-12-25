#pragma once

#include <yams/mcp/mcp_server.h>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

#include <atomic>
#include <memory>

namespace yams::mcp {

struct MCPServer::ActiveRequestSlot {
    boost::asio::strand<boost::asio::any_io_executor> strand;
    std::shared_ptr<boost::asio::cancellation_signal> cancelSignal;
    std::shared_ptr<boost::asio::steady_timer> deadlineTimer;
    std::atomic<bool> settled{false};

    explicit ActiveRequestSlot(boost::asio::any_io_executor exec)
        : strand(boost::asio::make_strand(std::move(exec))),
          cancelSignal(std::make_shared<boost::asio::cancellation_signal>()),
          deadlineTimer(std::make_shared<boost::asio::steady_timer>(strand)) {}

    // Cancel deadline timer and emit terminal cancellation on the slot's strand
    // (must be called without holding cancelMutex_).
    void cancelAll() const {
        boost::asio::post(strand, [timer = deadlineTimer, sig = cancelSignal]() {
            if (timer) {
                timer->cancel();
            }
            if (sig) {
                sig->emit(boost::asio::cancellation_type::terminal);
            }
        });
    }

    void cancelTimerOnly() const {
        boost::asio::post(strand, [timer = deadlineTimer]() {
            if (timer) {
                timer->cancel();
            }
        });
    }
};

} // namespace yams::mcp
