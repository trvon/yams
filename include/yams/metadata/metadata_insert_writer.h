// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/types.h>
#include <yams/metadata/coalesced_batch_lane.h>
#include <yams/metadata/metadata_repository.h>

#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <vector>

namespace yams::metadata {

/// Dedicated-thread batching writer for document inserts, backed by `CoalescedBatchLane`.
class MetadataInsertWriter {
public:
    using Lane = CoalescedBatchLane<BatchDocumentInsert, DocumentInsertOutcome>;
    using MetricsSnapshot = Lane::MetricsSnapshot;

    struct Options {
        std::size_t maxBatchCount{64};
        std::chrono::microseconds maxDelay{std::chrono::microseconds{100}};
    };

    explicit MetadataInsertWriter(std::shared_ptr<MetadataRepository> repo);
    MetadataInsertWriter(std::shared_ptr<MetadataRepository> repo, Options options);
    ~MetadataInsertWriter();

    MetadataInsertWriter(const MetadataInsertWriter&) = delete;
    MetadataInsertWriter& operator=(const MetadataInsertWriter&) = delete;

    std::future<Result<DocumentInsertOutcome>> submit(BatchDocumentInsert record);
    std::vector<std::future<Result<DocumentInsertOutcome>>>
    submitBatch(std::vector<BatchDocumentInsert> records);
    Result<void> flush();
    [[nodiscard]] MetricsSnapshot metricsSnapshot() const noexcept;
    void resetMetrics() noexcept;
    /// Stops the worker and joins it. Single-owner contract: shutdown() and the destructor must be
    /// invoked by the one owning thread, not called concurrently from multiple threads.
    void shutdown();

private:
    std::shared_ptr<MetadataRepository> repo_;
    Lane lane_;
};

} // namespace yams::metadata
