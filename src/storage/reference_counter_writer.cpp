#include <yams/common/phase_timing_registry.hpp>
#include <yams/metadata/coalesced_batch_lane.h>
#include <yams/storage/reference_counter_writer.h>

#include <array>
#include <chrono>
#include <stdexcept>
#include <utility>
#include <vector>

namespace yams::storage {

namespace {

auto& writerTimingRegistry() {
    static common::AtomicMetricRegistry<10> reg({
        "queue_wait",
        "batch_delay_wait",
        "commit_batches_total",
        "batch_db_mutex_wait",
        "batch_begin",
        "batch_apply_ops",
        "batch_audit_rows",
        "batch_update_state",
        "batch_update_stats",
        "batch_sqlite_commit",
    });
    return reg;
}

auto& writerValueRegistry() {
    static common::AtomicMetricRegistry<5> reg({
        "submitted_batches",
        "submitted_ops",
        "writer_batch_size",
        "writer_batch_ops",
        "committed_ops",
    });
    return reg;
}

struct QueuedRefBatch {
    std::chrono::steady_clock::time_point enqueuedAt{};
    RefTransactionBatch batch;
};

using RefBatchLane = yams::metadata::CoalescedBatchLane<QueuedRefBatch, void>;

} // namespace

void resetRefCounterWriterMetrics() {
    writerTimingRegistry().reset();
    writerValueRegistry().reset();
}

std::unordered_map<std::string, RefCounterWriterTiming> getRefCounterWriterTimingsSnapshot() {
    return writerTimingRegistry().snapshot<RefCounterWriterTiming>();
}

std::unordered_map<std::string, RefCounterWriterValueMetric>
getRefCounterWriterValueMetricsSnapshot() {
    return writerValueRegistry().snapshot<RefCounterWriterValueMetric>();
}

namespace detail {

void recordRefCounterWriterTiming(std::string_view phase,
                                  std::chrono::steady_clock::time_point start) {
    writerTimingRegistry().recordTiming(phase, start);
}

void recordRefCounterWriterTimingUs(std::string_view phase, std::uint64_t elapsedUs) {
    writerTimingRegistry().recordValue(phase, elapsedUs);
}

void recordRefCounterWriterValue(std::string_view metric, std::uint64_t value) {
    writerValueRegistry().recordValue(metric, value);
}

} // namespace detail

struct RefCounterWriter::Impl {
    std::shared_ptr<ReferenceCounter> counter;
    RefBatchLane lane;

    Impl(std::shared_ptr<ReferenceCounter> c, Options options)
        : counter(std::move(c)),
          lane(RefBatchLane::Options{.maxBatchCount =
                                         std::max<std::size_t>(1, options.maxBatchCount),
                                     .maxDelay = options.maxDelay,
                                     .threadName = "yams-refcount",
                                     .adaptiveCoalescing = true},
               [this](std::vector<QueuedRefBatch>& items) -> Result<void> {
                   const auto now = std::chrono::steady_clock::now();
                   std::uint64_t opCount = 0;
                   std::vector<RefTransactionBatch> batches;
                   batches.reserve(items.size());
                   for (auto& item : items) {
                       if (item.enqueuedAt.time_since_epoch().count() > 0) {
                           const auto waitUs =
                               std::chrono::duration_cast<std::chrono::microseconds>(
                                   now - item.enqueuedAt)
                                   .count();
                           detail::recordRefCounterWriterTimingUs(
                               "queue_wait",
                               static_cast<std::uint64_t>(std::max<std::int64_t>(0, waitUs)));
                       }
                       opCount += static_cast<std::uint64_t>(item.batch.operations.size());
                       batches.push_back(std::move(item.batch));
                   }
                   detail::recordRefCounterWriterValue("writer_batch_size",
                                                       static_cast<std::uint64_t>(batches.size()));
                   detail::recordRefCounterWriterValue("writer_batch_ops", opCount);

                   const auto commitStart = std::chrono::steady_clock::now();
                   Result<void> result = Result<void>();
                   try {
                       result = counter->commitTransactionBatches(
                           std::span<const RefTransactionBatch>(batches.data(), batches.size()));
                   } catch (const std::exception& ex) {
                       result = Error{ErrorCode::InternalError, ex.what()};
                   } catch (...) {
                       result = Error{ErrorCode::InternalError,
                                      "ref counter commit threw unknown exception"};
                   }
                   detail::recordRefCounterWriterTiming("commit_batches_total", commitStart);
                   return result;
               }) {}
};

RefCounterWriter::RefCounterWriter(std::shared_ptr<ReferenceCounter> counter)
    : RefCounterWriter(std::move(counter), Options{}) {}

RefCounterWriter::RefCounterWriter(std::shared_ptr<ReferenceCounter> counter, Options options) {
    if (!counter) {
        throw std::invalid_argument("RefCounterWriter requires a ReferenceCounter");
    }
    impl_ = std::make_unique<Impl>(std::move(counter), options);
}

RefCounterWriter::~RefCounterWriter() {
    shutdown();
}

std::future<Result<void>> RefCounterWriter::submit(RefTransactionBatch batch) {
    if (batch.operations.empty()) {
        return RefBatchLane::readyFuture(Result<void>{});
    }

    // Validate and normalize Increment sizes up front so an invalid caller fails individually
    // instead of aborting a coalesced multi-caller SQLite transaction on a CHECK violation.
    for (auto& op : batch.operations) {
        if (op.type == RefDelta::Type::Increment) {
            if (op.compressedSize == 0) {
                return RefBatchLane::readyFuture(Result<void>(ErrorCode::InvalidArgument));
            }
            if (op.uncompressedSize == 0) {
                op.uncompressedSize = op.compressedSize;
            } else if (op.uncompressedSize < op.compressedSize) {
                return RefBatchLane::readyFuture(Result<void>(ErrorCode::InvalidArgument));
            }
        }
    }

    detail::recordRefCounterWriterValue("submitted_batches", 1);
    detail::recordRefCounterWriterValue("submitted_ops",
                                        static_cast<std::uint64_t>(batch.operations.size()));
    return impl_->lane.submit(QueuedRefBatch{std::chrono::steady_clock::now(), std::move(batch)});
}

Result<void> RefCounterWriter::flush() {
    return impl_->lane.flush();
}

void RefCounterWriter::shutdown() {
    if (impl_) {
        impl_->lane.shutdown();
    }
}

} // namespace yams::storage
