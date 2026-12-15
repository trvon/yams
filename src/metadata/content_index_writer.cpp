// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/metadata/content_index_writer.h>

#include <stdexcept>
#include <utility>

namespace yams::metadata {

namespace {

std::shared_ptr<MetadataRepository> requireContentRepo(std::shared_ptr<MetadataRepository> repo) {
    if (!repo) {
        throw std::invalid_argument("ContentIndexWriter requires a MetadataRepository");
    }
    return repo;
}

ContentIndexWriter::Lane::Options contentLaneOptions() {
    ContentIndexWriter::Lane::Options opts;
    opts.maxBatchCount = 1;
    opts.maxDelay = std::chrono::microseconds{0};
    opts.threadName = "yams-fts-writer";
    opts.adaptiveCoalescing = false;
    return opts;
}

} // namespace

ContentIndexWriter::ContentIndexWriter(std::shared_ptr<MetadataRepository> repo)
    : repo_(requireContentRepo(std::move(repo))),
      lane_(contentLaneOptions(),
            [repo = repo_](std::vector<std::vector<BatchContentEntry>>& chunks) -> Result<void> {
                for (const auto& chunk : chunks) {
                    auto res = repo->batchInsertContentAndIndex(chunk);
                    if (!res) {
                        return res.error();
                    }
                }
                return Result<void>{};
            }) {}

ContentIndexWriter::~ContentIndexWriter() = default;

std::future<Result<void>> ContentIndexWriter::submit(std::vector<BatchContentEntry> entries) {
    if (entries.empty()) {
        return Lane::readyFuture(Result<void>{});
    }
    return lane_.submit(std::move(entries));
}

void ContentIndexWriter::shutdown() {
    lane_.shutdown();
}

} // namespace yams::metadata
