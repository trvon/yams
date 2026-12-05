// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/ipc/fair_writer.h>

// Server tuning knobs (writer budget chain + adaptive scaling)
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/connection_fsm.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>

namespace yams::daemon {

FairWriter::FairWriter(Config config, std::atomic<bool>& connection_closing,
                       std::function<void()> on_write_activity)
    : config_(std::move(config)), connection_closing_(connection_closing),
      on_write_activity_(std::move(on_write_activity)) {}

Result<bool> FairWriter::enqueue(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                 bool last, ConnectionFsm* fsm) {
    std::lock_guard<std::mutex> lock(rr_mutex_);

    // Enforce caps with typed errors
    auto& q = rr_queues_[request_id];
    if (q.size() >= config_.per_request_queue_cap) {
        return Error{ErrorCode::RateLimited, "per-request queue full"};
    }
    if (total_queued_bytes_ + frame.size() > config_.total_queued_bytes_cap) {
        return Error{ErrorCode::ResourceExhausted, "connection queue bytes cap"};
    }
    bool was_empty = q.empty();
    auto sz = frame.size();
    if (fsm)
        fsm->on_write_queued(sz);
    q.push_back(FrameItem{.data = std::move(frame), .last = last});
    total_queued_bytes_ += sz;
    MuxMetricsRegistry::instance().addQueuedBytes(static_cast<int64_t>(sz));
    if (was_empty) {
        rr_active_.push_back(request_id);
    }
    // Per-request context counters (frames_enqueued / bytes_enqueued) are
    // RequestHandler state; the caller updates them after this returns. The
    // pre-extraction code bumped them here under a nested ctx_mtx_ lock, but
    // no reader observes that pairing, and FairWriter knows nothing about
    // contexts_.

    // Check if we should start writer (atomically under lock)
    bool should_start = !writer_running_;
    if (should_start) {
        writer_running_ = true;
        spdlog::debug("[ENQ_SYNC] req_id={} STARTING writer (was=false)", request_id);
    } else {
        spdlog::debug("[ENQ_SYNC] req_id={} SKIPPING writer (already running)", request_id);
    }
    return should_start;
}

FairWriter::Snapshot FairWriter::snapshot() const {
    std::lock_guard<std::mutex> lock(rr_mutex_);
    return Snapshot{
        .active = rr_active_.size(),
        .queues = rr_queues_.size(),
        .total_queued_bytes = total_queued_bytes_,
        .writer_running = writer_running_,
    };
}

boost::asio::awaitable<void> FairWriter::drain(boost::asio::local::stream_protocol::socket& socket,
                                               ConnectionFsm* fsm) {
    using boost::asio::use_awaitable;

    // Guard: if connection is already closing, don't attempt writes on a dead socket.
    // This prevents the SIGSEGV when a concurrent request coroutine restarts drain
    // after a previous drain cleared queues on write failure.
    if (connection_closing_.load(std::memory_order_acquire)) {
        {
            std::lock_guard<std::mutex> guard(rr_mutex_);
            writer_running_ = false;
        }
        co_return;
    }

    while (true) {
        uint64_t rid = 0;
        std::vector<FrameItem> frames_to_write;
        frames_to_write.reserve(
            std::min<std::size_t>(config_.per_request_queue_cap, std::size_t{32}));
        size_t budget = 0;

        // Extract work under lock
        {
            std::lock_guard<std::mutex> lock(rr_mutex_);

            if (rr_active_.empty()) {
                writer_running_ = false;
                break;
            }

            rid = rr_active_.front();
            rr_active_.pop_front();

            auto it = rr_queues_.find(rid);
            if (it == rr_queues_.end() || it->second.empty()) {
                continue;
            }

            // Calculate budget
            size_t base_budget = config_.writer_budget_bytes_per_turn;
            if (config_.writer_budget_ref)
                base_budget = config_.writer_budget_ref->load(std::memory_order_relaxed);
            {
                auto snap = MuxMetricsRegistry::instance().snapshot();
                if (snap.writerBudgetBytes > 0)
                    base_budget = static_cast<size_t>(snap.writerBudgetBytes);
            }
            if (base_budget == 0)
                base_budget = TuneAdvisor::writerBudgetBytesPerTurn();
            if (base_budget == 0)
                base_budget = 256ULL * 1024;

            budget = base_budget;
            const size_t active = rr_active_.size();
            const size_t queued_bytes = total_queued_bytes_;
            const size_t queued_cap = config_.total_queued_bytes_cap;

            // Adaptive scaling
            if (active <= TuneAdvisor::writerActiveLow1Threshold() &&
                queued_bytes < (queued_cap / 8)) {
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleActiveLow1Mul());
            } else if (active <= TuneAdvisor::writerActiveLow2Threshold() &&
                       queued_bytes < (queued_cap / 4)) {
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleActiveLow2Mul());
            }
            if (active > TuneAdvisor::writerActiveHigh1Threshold())
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleActiveHigh1Mul());
            if (active > TuneAdvisor::writerActiveHigh2Threshold())
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleActiveHigh2Mul());
            const double halfFrac = TuneAdvisor::writerQueuedHalfThresholdFraction();
            const double threeQFrac = TuneAdvisor::writerQueuedThreeQuarterThresholdFraction();
            if (queued_bytes > static_cast<size_t>(static_cast<double>(queued_cap) * threeQFrac))
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleQueuedThreeQuarterMul());
            else if (queued_bytes > static_cast<size_t>(static_cast<double>(queued_cap) * halfFrac))
                budget = static_cast<size_t>(static_cast<double>(budget) *
                                             TuneAdvisor::writerScaleQueuedHalfMul());

            size_t max_budget = TuneAdvisor::serverWriterBudgetMaxBytesPerTurn();
            if (budget > max_budget)
                budget = max_budget;

            MuxMetricsRegistry::instance().setWriterBudget(budget);

            // Extract frames up to budget
            size_t current_budget = budget;
            while (current_budget > 0 && !it->second.empty()) {
                FrameItem item = std::move(it->second.front());
                it->second.pop_front();
                total_queued_bytes_ -= item.data.size();
                MuxMetricsRegistry::instance().addQueuedBytes(
                    -static_cast<int64_t>(item.data.size()));

                if (item.data.size() >= current_budget)
                    current_budget = 0;
                else
                    current_budget -= item.data.size();

                bool is_last = item.last;
                frames_to_write.push_back(std::move(item));

                if (is_last && it->second.empty()) {
                    rr_queues_.erase(it);
                    it = rr_queues_.end();
                    break;
                }
            }

            // Re-enqueue if still has frames
            if (it != rr_queues_.end() && !it->second.empty()) {
                rr_active_.push_back(rid);
            }
        } // Release lock

        // Write frames outside the lock
        spdlog::debug("[DRAIN] req_id={} writing {} frames", rid, frames_to_write.size());
        for (auto& frame : frames_to_write) {
            // No on_write_queued here: backpressure accounting happens once at
            // enqueue (FairWriter::enqueue). Re-queuing at drain double-counted
            // every frame, ratcheting an attached FSM's write_bytes to its cap
            // (when non-null). See mux_writer characterization test.
            boost::system::error_code ec;
            co_await boost::asio::async_write(socket, boost::asio::buffer(frame.data),
                                              boost::asio::redirect_error(use_awaitable, ec));

            if (fsm)
                fsm->on_write_flushed(frame.data.size());

            if (ec) {
                spdlog::warn("[DRAIN] req_id={} write error: {}", rid, ec.message());
                // Mark connection as broken to prevent new drain cycles on dead socket
                connection_closing_.store(true, std::memory_order_release);
                size_t dropped_bytes = 0;
                {
                    std::lock_guard<std::mutex> guard(rr_mutex_);
                    // Socket writes failed. This connection is effectively broken, so drop any
                    // remaining queued frames/bytes to avoid stranding rr_queues_ (which can
                    // permanently exhaust caps because future enqueues for non-empty queues do not
                    // re-activate rr_active_).
                    for (auto& [qid, q] : rr_queues_) {
                        for (auto& item : q) {
                            dropped_bytes += item.data.size();
                        }
                    }
                    // total_queued_bytes_ should already equal dropped_bytes here, but reset
                    // defensively and keep metrics consistent.
                    total_queued_bytes_ = 0;
                    rr_queues_.clear();
                    rr_active_.clear();
                    writer_running_ = false;
                }
                if (dropped_bytes > 0) {
                    MuxMetricsRegistry::instance().addQueuedBytes(
                        -static_cast<int64_t>(dropped_bytes));
                }
                co_return;
            }
            if (on_write_activity_) {
                on_write_activity_();
            }
            spdlog::debug("[DRAIN] req_id={} wrote {} bytes successfully", rid, frame.data.size());
        }
    }

    co_return;
}

} // namespace yams::daemon
