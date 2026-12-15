// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/core/types.h>
#include <yams/metadata/coalesced_batch_lane.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>

#include <future>
#include <memory>
#include <vector>

namespace yams::metadata {

/// Dedicated-thread writer for content-index commits, backed by `CoalescedBatchLane`.
class ContentIndexWriter {
public:
    using Lane = CoalescedBatchLane<std::vector<BatchContentEntry>, void>;

    explicit ContentIndexWriter(std::shared_ptr<MetadataRepository> repo);
    ~ContentIndexWriter();

    ContentIndexWriter(const ContentIndexWriter&) = delete;
    ContentIndexWriter& operator=(const ContentIndexWriter&) = delete;

    std::future<Result<void>> submit(std::vector<BatchContentEntry> entries);
    /// Stops the worker and joins it. Single-owner contract: shutdown() and the destructor must be
    /// invoked by the one owning thread, not called concurrently from multiple threads.
    void shutdown();

private:
    std::shared_ptr<MetadataRepository> repo_;
    Lane lane_;
};

} // namespace yams::metadata
