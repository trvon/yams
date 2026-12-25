// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

// FairWriter: unified per-request frame queues and round-robin scheduler for
// daemon IPC writes (both multiplexed and sequential/proxy connections).
// Behavior is characterized by
// tests/unit/daemon/request_handler_mux_writer_catch2_test.cpp and
// tests/unit/daemon/request_handler_writer_drain_cleanup_catch2_test.cpp.

#include <yams/core/types.h>

#include <atomic>
#include <chrono>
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

// Unified fair writer: interleaves response frames of concurrent in-flight
// requests round-robin on multiplexed connections and flushes frames inline on
// sequential connections, enforces per-request / total byte caps and per-frame
// write timeouts, and accounts backpressure 1:1 through ConnectionFsm.
//
// Ownership contract:
// - connection_closing is owned by RequestHandler; FairWriter reads it (drain
//   guard) and latches it true on socket write failure or timeout.
// - on_frame_written is invoked outside rr_mutex_ after every successful frame
//   write with the number of bytes written on the wire.
// - on_write_failed is invoked outside rr_mutex_ after a fatal write error or
//   timeout latches connection_closing and drops queued state, allowing the
//   owner to schedule reader cancellation on its own strand (never calling
//   socket.cancel()/shutdown() off-strand from FairWriter).
// - The caller kicks drain() when enqueue() or enqueue_priority() returns
//   should_start == true; only the caller that flipped writer_running_
//   false->true drains.
class FairWriter {
public:
    // Safety cap on priority error frames bypassing normal saturation caps.
    static constexpr std::size_t kMaxPriorityFrames = 64;

    struct Config {
        std::size_t per_request_queue_cap = 1024;
        std::size_t total_queued_bytes_cap = 256ULL * 1024 * 1024;
        std::size_t writer_budget_bytes_per_turn = 256ULL * 1024;
        std::shared_ptr<std::atomic<std::size_t>> writer_budget_ref{};
        std::chrono::milliseconds write_timeout{std::chrono::seconds{30}};
    };

    struct FrameItem {
        std::vector<uint8_t> data; // unqualified: matches the original FrameItem verbatim
        bool last{false};
    };

    struct Snapshot {
        std::size_t active{0};
        std::size_t queues{0};
        std::size_t priority_frames{0};
        std::size_t total_queued_bytes{0};
        bool writer_running{false};
    };

    FairWriter(Config config, std::atomic<bool>& connection_closing,
               std::function<void(std::size_t)> on_frame_written = {},
               std::function<void()> on_write_failed = {});

    // Enqueue one frame for request_id. Returns should_start: true when the
    // caller must kick drain() (the first enqueue while the writer is idle
    // flips writer_running_ under rr_mutex_). Cap violations return typed
    // errors (RateLimited / ResourceExhausted) and enqueue nothing.
    [[nodiscard]] Result<bool> enqueue(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                       bool last, ConnectionFsm* fsm = nullptr);

    // Enqueue a high-priority error frame that bypasses per-request and
    // total-byte saturation caps (bounded by kMaxPriorityFrames) and drains
    // ahead of normal round-robin frames on the same serialized drain().
    // Returns should_start: true when the caller must kick drain().
    [[nodiscard]] Result<bool> enqueue_priority(std::uint64_t request_id,
                                                std::vector<std::uint8_t> frame,
                                                ConnectionFsm* fsm = nullptr);

    // Enqueue the connection's last frame. It is written next; drain() then latches
    // connection_closing, drops everything still queued and returns, so the caller is not
    // kept writing for requests that are still streaming.
    [[nodiscard]] Result<bool> enqueue_final(std::uint64_t request_id,
                                             std::vector<std::uint8_t> frame,
                                             ConnectionFsm* fsm = nullptr);

    // Drain queued frames round-robin until the queues empty or a write fails /
    // times out; on failure the connection_closing flag is latched, all queued
    // state is dropped, and every queued byte is flushed from fsm. Must run on
    // the io_context that owns socket.
    [[nodiscard]] boost::asio::awaitable<Result<void>>
    drain(boost::asio::local::stream_protocol::socket& socket, ConnectionFsm* fsm = nullptr);

    [[nodiscard]] Snapshot snapshot() const;

private:
    struct PriorityFrameItem {
        std::uint64_t request_id{0};
        std::vector<std::uint8_t> data;
        bool final{false};
    };

    // Requires rr_mutex_. Returns should_start.
    bool push_priority_locked(PriorityFrameItem item, ConnectionFsm* fsm);

    void drop_all_queued(ConnectionFsm* fsm, std::size_t extra_unflushed = 0);

    Config config_;
    std::atomic<bool>& connection_closing_;
    std::function<void(std::size_t)> on_frame_written_;
    std::function<void()> on_write_failed_;

    // Protects everything below. Deliberately never nested with
    // RequestHandler's context lock (that pairing died with the extraction).
    mutable std::mutex rr_mutex_;
    std::unordered_map<std::uint64_t, std::deque<FrameItem>> rr_queues_; // reqId -> frames
    std::deque<std::uint64_t> rr_active_; // rotation of active reqIds
    std::deque<PriorityFrameItem> priority_queue_;
    bool writer_running_{false};
    std::size_t total_queued_bytes_{0};
};

} // namespace yams::daemon
