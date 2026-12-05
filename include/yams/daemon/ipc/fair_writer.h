// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

// FairWriter: per-request frame queues and round-robin scheduler for the
// multiplexed daemon IPC writer path. Extracted verbatim from RequestHandler;
// behavior is characterized by
// tests/unit/daemon/request_handler_mux_writer_catch2_test.cpp and
// tests/unit/daemon/request_handler_writer_drain_cleanup_catch2_test.cpp.

#include <yams/core/types.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/local/stream_protocol.hpp>

namespace yams::daemon {

// Full type needed only by callers (fair_writer.cpp calls the FSM hooks).
class ConnectionFsm;

// Multiplexed fair writer: fairly interleaves the response frames of multiple
// in-flight requests on one persistent connection, enforces per-request and
// total byte caps, and accounts backpressure through ConnectionFsm.
//
// Ownership contract:
// - connection_closing is owned by RequestHandler; FairWriter reads it (drain
//   guard) and latches it true on socket write failure.
// - on_write_activity is invoked after every successful frame write.
// - The caller kicks drain() when enqueue() returns should_start == true; only
//   the caller that flipped writer_running_ false->true drains.
class FairWriter {
public:
    struct Config {
        std::size_t per_request_queue_cap = 1024;
        std::size_t total_queued_bytes_cap = 256ULL * 1024 * 1024;
        std::size_t writer_budget_bytes_per_turn = 256ULL * 1024;
        std::shared_ptr<std::atomic<std::size_t>> writer_budget_ref{};
    };

    struct FrameItem {
        std::vector<uint8_t> data; // unqualified: matches the original FrameItem verbatim
        bool last{false};
    };

    struct Snapshot {
        std::size_t active{0};
        std::size_t queues{0};
        std::size_t total_queued_bytes{0};
        bool writer_running{false};
    };

    FairWriter(Config config, std::atomic<bool>& connection_closing,
               std::function<void()> on_write_activity = {});

    // Enqueue one frame for request_id. Returns should_start: true when the
    // caller must kick drain() (the first enqueue while the writer is idle
    // flips writer_running_ under rr_mutex_). Cap violations return typed
    // errors (RateLimited / ResourceExhausted) and enqueue nothing.
    [[nodiscard]] Result<bool> enqueue(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                       bool last, ConnectionFsm* fsm = nullptr);

    // Drain queued frames round-robin until the queues empty or a write fails;
    // on failure the connection_closing flag is latched and all queued state is
    // dropped. Must run on the io_context that owns socket.
    boost::asio::awaitable<void> drain(boost::asio::local::stream_protocol::socket& socket,
                                       ConnectionFsm* fsm = nullptr);

    [[nodiscard]] Snapshot snapshot() const;

private:
    Config config_;
    std::atomic<bool>& connection_closing_;
    std::function<void()> on_write_activity_;

    // Protects everything below. Deliberately never nested with
    // RequestHandler's context lock (that pairing died with the extraction).
    mutable std::mutex rr_mutex_;
    std::unordered_map<std::uint64_t, std::deque<FrameItem>> rr_queues_; // reqId -> frames
    std::deque<std::uint64_t> rr_active_; // rotation of active reqIds
    bool writer_running_{false};
    std::size_t total_queued_bytes_{0};
};

} // namespace yams::daemon
