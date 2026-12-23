// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/ipc/fair_writer.h>

// Server tuning knobs (writer budget chain + adaptive scaling)
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/connection_fsm.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <optional>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>

namespace yams::daemon {

namespace {

struct TimedWriteOutcome {
    boost::system::error_code ec;
    bool timed_out{false};
};

// Write a frame with a per-frame deadline. Buffer ownership moves into the
// shared operation state so a timed-out write cannot dangle, and both
// async_write and the timer share a strand so cancellation_signal::emit() is
// race-free.
boost::asio::awaitable<TimedWriteOutcome>
write_frame_with_timeout(boost::asio::local::stream_protocol::socket& socket,
                         const boost::asio::strand<boost::asio::any_io_executor>& strand,
                         std::vector<std::uint8_t> data, std::chrono::milliseconds timeout) {
    auto caller_exec = co_await boost::asio::this_coro::executor;
    co_return co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable),
                                                   void(std::exception_ptr, TimedWriteOutcome)>(
        [&socket, strand, buf = std::move(data), caller_exec, timeout](auto handler) mutable {
            using HandlerT = std::decay_t<decltype(handler)>;
            struct State {
                boost::asio::steady_timer timer;
                boost::asio::cancellation_signal cancel_sig;
                std::vector<std::uint8_t> data;
                std::optional<HandlerT> handler;
                boost::asio::any_io_executor completion_exec;
                bool done{false};
                bool timed_out{false};

                State(const boost::asio::strand<boost::asio::any_io_executor>& s,
                      std::vector<std::uint8_t>&& d, HandlerT&& h,
                      boost::asio::any_io_executor comp_ex)
                    : timer(s), data(std::move(d)), handler(std::move(h)),
                      completion_exec(std::move(comp_ex)) {}
            };

            auto completion_exec = boost::asio::get_associated_executor(handler, caller_exec);
            auto state = std::make_shared<State>(strand, std::move(buf), std::move(handler),
                                                 std::move(completion_exec));

            boost::asio::dispatch(strand, [&socket, strand, state, timeout]() mutable {
                boost::asio::async_write(
                    socket, boost::asio::buffer(state->data),
                    boost::asio::bind_cancellation_slot(
                        state->cancel_sig.slot(),
                        boost::asio::bind_executor(strand, [state](
                                                               const boost::system::error_code& ec,
                                                               std::size_t /*bytes*/) mutable {
                            state->done = true;
                            state->timer.cancel();
                            const bool was_timeout =
                                state->timed_out && ec == boost::asio::error::operation_aborted;
                            auto exec = std::move(state->completion_exec);
                            auto h = std::move(*state->handler);
                            state->handler.reset();
                            state->data.clear();
                            state.reset();
                            boost::asio::post(exec, [h = std::move(h), ec, was_timeout]() mutable {
                                std::move(h)(std::exception_ptr{},
                                             TimedWriteOutcome{.ec = ec, .timed_out = was_timeout});
                            });
                        })));

                state->timer.expires_after(timeout);
                state->timer.async_wait(boost::asio::bind_executor(
                    strand, [state](const boost::system::error_code& timer_ec) mutable {
                        if (timer_ec == boost::asio::error::operation_aborted || state->done) {
                            return;
                        }
                        state->timed_out = true;
                        state->cancel_sig.emit(boost::asio::cancellation_type::terminal);
                    }));
            });
        },
        boost::asio::use_awaitable);
}

} // namespace

FairWriter::FairWriter(Config config, std::atomic<bool>& connection_closing,
                       std::function<void(std::size_t)> on_frame_written,
                       std::function<void()> on_write_failed)
    : config_(std::move(config)), connection_closing_(connection_closing),
      on_frame_written_(std::move(on_frame_written)), on_write_failed_(std::move(on_write_failed)) {
}

Result<bool> FairWriter::enqueue(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                 bool last, ConnectionFsm* fsm) {
    std::lock_guard<std::mutex> lock(rr_mutex_);

    // Enforce caps with typed errors before inserting a map entry.
    auto it = rr_queues_.find(request_id);
    const std::size_t current_q_size = (it != rr_queues_.end()) ? it->second.size() : 0;
    if (current_q_size >= config_.per_request_queue_cap) {
        return Error{ErrorCode::RateLimited, "per-request queue full"};
    }
    if (frame.size() > config_.total_queued_bytes_cap ||
        total_queued_bytes_ > config_.total_queued_bytes_cap - frame.size()) {
        return Error{ErrorCode::ResourceExhausted, "connection queue bytes cap"};
    }
    auto& q = (it != rr_queues_.end()) ? it->second : rr_queues_[request_id];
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

Result<bool> FairWriter::enqueue_priority(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                          ConnectionFsm* fsm) {
    std::lock_guard<std::mutex> lock(rr_mutex_);

    if (priority_queue_.size() >= kMaxPriorityFrames) {
        return Error{ErrorCode::ResourceExhausted, "priority error queue full"};
    }

    return push_priority_locked(
        PriorityFrameItem{.request_id = request_id, .data = std::move(frame)}, fsm);
}

Result<bool> FairWriter::enqueue_final(std::uint64_t request_id, std::vector<std::uint8_t> frame,
                                       ConnectionFsm* fsm) {
    std::lock_guard<std::mutex> lock(rr_mutex_);
    return push_priority_locked(
        PriorityFrameItem{.request_id = request_id, .data = std::move(frame), .final = true}, fsm);
}

bool FairWriter::push_priority_locked(PriorityFrameItem item, ConnectionFsm* fsm) {
    const auto request_id = item.request_id;
    const auto sz = item.data.size();
    if (fsm) {
        fsm->on_write_queued(sz);
    }
    if (item.final) {
        priority_queue_.push_front(std::move(item));
    } else {
        priority_queue_.push_back(std::move(item));
    }
    total_queued_bytes_ += sz;
    MuxMetricsRegistry::instance().addQueuedBytes(static_cast<int64_t>(sz));

    const bool should_start = !writer_running_;
    writer_running_ = true;
    spdlog::debug("[ENQ_PRIO] req_id={} {} writer", request_id,
                  should_start ? "STARTING" : "SKIPPING (already running)");
    return should_start;
}

FairWriter::Snapshot FairWriter::snapshot() const {
    std::lock_guard<std::mutex> lock(rr_mutex_);
    return Snapshot{
        .active = rr_active_.size(),
        .queues = rr_queues_.size(),
        .priority_frames = priority_queue_.size(),
        .total_queued_bytes = total_queued_bytes_,
        .writer_running = writer_running_,
    };
}

void FairWriter::drop_all_queued(ConnectionFsm* fsm, std::size_t extra_unflushed) {
    std::size_t dropped_bytes = 0;
    {
        std::lock_guard<std::mutex> guard(rr_mutex_);
        // Socket writes failed or connection is closing. Drop any remaining
        // queued frames/bytes to avoid stranding rr_queues_ or priority_queue_
        // (which can permanently exhaust caps because future enqueues for
        // non-empty queues do not re-activate rr_active_).
        for (auto& entry : rr_queues_) {
            for (auto& item : entry.second) {
                dropped_bytes += item.data.size();
            }
        }
        for (auto& item : priority_queue_) {
            dropped_bytes += item.data.size();
        }
        // total_queued_bytes_ should already equal dropped_bytes here, but reset
        // defensively and keep metrics consistent.
        total_queued_bytes_ = 0;
        rr_queues_.clear();
        rr_active_.clear();
        priority_queue_.clear();
        writer_running_ = false;
    }
    if (dropped_bytes > 0) {
        MuxMetricsRegistry::instance().addQueuedBytes(-static_cast<int64_t>(dropped_bytes));
    }
    const std::size_t total_unflushed = extra_unflushed + dropped_bytes;
    if (fsm && total_unflushed > 0) {
        fsm->on_write_flushed(total_unflushed);
    }
}

boost::asio::awaitable<Result<void>>
FairWriter::drain(boost::asio::local::stream_protocol::socket& socket, ConnectionFsm* fsm) {
    using boost::asio::use_awaitable;

    // Ensure writer_running_ cannot leak true if the coroutine is destroyed
    // while suspended (e.g., io_context teardown). Disarmed on every normal
    // exit once writer_running_ has already been cleared under rr_mutex_.
    struct DrainRunningGuard {
        FairWriter* self;
        bool armed{true};
        ~DrainRunningGuard() {
            if (armed && self) {
                std::lock_guard<std::mutex> guard(self->rr_mutex_);
                self->writer_running_ = false;
            }
        }
    } running_guard{this};

    // Guard: if connection is already closing, don't attempt writes on a dead socket.
    // This prevents the SIGSEGV when a concurrent request coroutine restarts drain
    // after a previous drain cleared queues on write failure.
    if (connection_closing_.load(std::memory_order_acquire)) {
        drop_all_queued(fsm);
        running_guard.armed = false;
        co_return Error{ErrorCode::NetworkError, "Connection closing"};
    }

    const bool use_timeout = config_.write_timeout.count() > 0;
    std::optional<boost::asio::strand<boost::asio::any_io_executor>> timeout_strand;

    while (true) {
        uint64_t rid = 0;
        std::vector<FrameItem> frames_to_write;
        frames_to_write.reserve(
            std::min<std::size_t>(config_.per_request_queue_cap, std::size_t{32}));
        size_t budget = 0;
        bool final_frame = false;

        // Extract work under lock
        {
            std::lock_guard<std::mutex> lock(rr_mutex_);

            if (!priority_queue_.empty()) {
                // Drain priority error frames ahead of normal round-robin frames.
                auto item = std::move(priority_queue_.front());
                priority_queue_.pop_front();
                const auto sz = item.data.size();
                total_queued_bytes_ -= sz;
                MuxMetricsRegistry::instance().addQueuedBytes(-static_cast<int64_t>(sz));
                rid = item.request_id;
                final_frame = item.final;
                frames_to_write.push_back(FrameItem{.data = std::move(item.data), .last = true});
            } else if (rr_active_.empty()) {
                writer_running_ = false;
                running_guard.armed = false;
                break;
            } else {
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
                if (queued_bytes >
                    static_cast<size_t>(static_cast<double>(queued_cap) * threeQFrac))
                    budget = static_cast<size_t>(static_cast<double>(budget) *
                                                 TuneAdvisor::writerScaleQueuedThreeQuarterMul());
                else if (queued_bytes >
                         static_cast<size_t>(static_cast<double>(queued_cap) * halfFrac))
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
            }
        } // Release lock

        // Write frames outside the lock
        spdlog::debug("[DRAIN] req_id={} writing {} frames", rid, frames_to_write.size());
        for (std::size_t idx = 0; idx < frames_to_write.size(); ++idx) {
            if (connection_closing_.load(std::memory_order_acquire)) {
                std::size_t remaining_batch = 0;
                for (std::size_t rem = idx; rem < frames_to_write.size(); ++rem) {
                    remaining_batch += frames_to_write[rem].data.size();
                }
                drop_all_queued(fsm, remaining_batch);
                running_guard.armed = false;
                co_return Error{ErrorCode::NetworkError, "Connection closing"};
            }

            auto& frame = frames_to_write[idx];
            const std::size_t frame_bytes = frame.data.size();

            // No on_write_queued here: backpressure accounting happens once at
            // enqueue (FairWriter::enqueue). Re-queuing at drain double-counted
            // every frame, ratcheting an attached FSM's write_bytes to its cap
            // (when non-null). See mux_writer characterization test.
            boost::system::error_code ec;
            bool timed_out = false;
            if (use_timeout) {
                if (!timeout_strand) {
                    timeout_strand.emplace(
                        boost::asio::make_strand(co_await boost::asio::this_coro::executor));
                }
                auto outcome = co_await write_frame_with_timeout(
                    socket, *timeout_strand, std::move(frame.data), config_.write_timeout);
                ec = outcome.ec;
                timed_out = outcome.timed_out;
            } else {
                co_await boost::asio::async_write(socket, boost::asio::buffer(frame.data),
                                                  boost::asio::redirect_error(use_awaitable, ec));
            }

            if (timed_out || ec) {
                if (timed_out) {
                    spdlog::warn("[DRAIN] req_id={} write timeout after {}ms", rid,
                                 config_.write_timeout.count());
                } else {
                    spdlog::warn("[DRAIN] req_id={} write error: {}", rid, ec.message());
                }
                // Mark connection as broken to prevent new drain cycles on dead socket
                connection_closing_.store(true, std::memory_order_release);
                std::size_t unflushed_batch = frame_bytes;
                for (std::size_t rem = idx + 1; rem < frames_to_write.size(); ++rem) {
                    unflushed_batch += frames_to_write[rem].data.size();
                }
                drop_all_queued(fsm, unflushed_batch);
                running_guard.armed = false;
                // Notify the owner so an active read loop can cancel on its own strand.
                // Never call socket.shutdown()/cancel() directly off-strand here.
                if (on_write_failed_) {
                    on_write_failed_();
                }
                if (timed_out) {
                    co_return Error{ErrorCode::Timeout, "Write timeout"};
                }
                co_return Error{ErrorCode::NetworkError, ec.message()};
            }

            if (fsm) {
                fsm->on_write_flushed(frame_bytes);
            }
            if (on_frame_written_) {
                on_frame_written_(frame_bytes);
            }
            spdlog::debug("[DRAIN] req_id={} wrote {} bytes successfully", rid, frame_bytes);
        }

        if (final_frame) {
            connection_closing_.store(true, std::memory_order_release);
            drop_all_queued(fsm);
            running_guard.armed = false;
            break;
        }
    }

    co_return Result<void>{};
}

} // namespace yams::daemon
