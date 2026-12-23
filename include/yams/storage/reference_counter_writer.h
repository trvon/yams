#pragma once

#include <yams/core/types.h>
#include <yams/storage/reference_counter.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

namespace yams::storage {

struct RefCounterWriterTiming {
    std::uint64_t calls{0};
    std::uint64_t totalUs{0};
    std::uint64_t maxUs{0};
};

struct RefCounterWriterValueMetric {
    std::uint64_t calls{0};
    std::uint64_t total{0};
    std::uint64_t max{0};
};

void resetRefCounterWriterMetrics();
std::unordered_map<std::string, RefCounterWriterTiming> getRefCounterWriterTimingsSnapshot();
std::unordered_map<std::string, RefCounterWriterValueMetric>
getRefCounterWriterValueMetricsSnapshot();

namespace detail {
void recordRefCounterWriterTiming(std::string_view phase,
                                  std::chrono::steady_clock::time_point start);
void recordRefCounterWriterTimingUs(std::string_view phase, std::uint64_t elapsedUs);
void recordRefCounterWriterValue(std::string_view metric, std::uint64_t value);
} // namespace detail

class RefCounterWriter {
public:
    struct Options {
        size_t maxBatchCount{64};
        std::chrono::microseconds maxDelay{std::chrono::microseconds{100}};
    };

    explicit RefCounterWriter(std::shared_ptr<ReferenceCounter> counter);
    RefCounterWriter(std::shared_ptr<ReferenceCounter> counter, Options options);
    ~RefCounterWriter();

    RefCounterWriter(const RefCounterWriter&) = delete;
    RefCounterWriter& operator=(const RefCounterWriter&) = delete;

    std::future<Result<void>> submit(RefTransactionBatch batch);
    Result<void> flush();
    /// Stops the worker and joins it. Single-owner contract: shutdown() and the destructor must be
    /// invoked by the one owning thread, not called concurrently from multiple threads.
    void shutdown();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::storage
