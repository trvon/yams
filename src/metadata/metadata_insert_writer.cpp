// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/metadata/metadata_insert_writer.h>

#include <stdexcept>
#include <utility>

namespace yams::metadata {

namespace {

MetadataInsertWriter::Lane::Options toLaneOptions(MetadataInsertWriter::Options options) {
    MetadataInsertWriter::Lane::Options laneOpts;
    laneOpts.maxBatchCount = options.maxBatchCount;
    laneOpts.maxDelay = options.maxDelay;
    laneOpts.threadName = "yams-meta-writer";
    laneOpts.adaptiveCoalescing = true;
    return laneOpts;
}

std::shared_ptr<MetadataRepository> requireRepo(std::shared_ptr<MetadataRepository> repo) {
    if (!repo) {
        throw std::invalid_argument("MetadataInsertWriter requires a MetadataRepository");
    }
    return repo;
}

} // namespace

MetadataInsertWriter::MetadataInsertWriter(std::shared_ptr<MetadataRepository> repo)
    : MetadataInsertWriter(std::move(repo), Options{}) {}

MetadataInsertWriter::MetadataInsertWriter(std::shared_ptr<MetadataRepository> repo,
                                           Options options)
    : repo_(requireRepo(std::move(repo))),
      lane_(
          toLaneOptions(options),
          [repo = repo_](std::vector<BatchDocumentInsert>& records) {
              return repo->batchInsertDocumentsWithMetadata(records);
          },
          [repo = repo_](BatchDocumentInsert& record) -> Result<DocumentInsertOutcome> {
              std::vector<BatchDocumentInsert> single;
              single.reserve(1);
              single.push_back(record);
              auto inserted = repo->batchInsertDocumentsWithMetadata(single);
              if (!inserted) {
                  return inserted.error();
              }
              if (inserted.value().size() != 1) {
                  return Error{ErrorCode::InternalError,
                               "single-document fallback produced no outcome"};
              }
              return inserted.value().front();
          }) {}

MetadataInsertWriter::~MetadataInsertWriter() = default;

std::future<Result<DocumentInsertOutcome>>
MetadataInsertWriter::submit(BatchDocumentInsert record) {
    return lane_.submit(std::move(record));
}

std::vector<std::future<Result<DocumentInsertOutcome>>>
MetadataInsertWriter::submitBatch(std::vector<BatchDocumentInsert> records) {
    return lane_.submitBatch(std::move(records));
}

Result<void> MetadataInsertWriter::flush() {
    return lane_.flush();
}

MetadataInsertWriter::MetricsSnapshot MetadataInsertWriter::metricsSnapshot() const noexcept {
    return lane_.metricsSnapshot();
}

void MetadataInsertWriter::resetMetrics() noexcept {
    lane_.resetMetrics();
}

void MetadataInsertWriter::shutdown() {
    lane_.shutdown();
}

} // namespace yams::metadata
