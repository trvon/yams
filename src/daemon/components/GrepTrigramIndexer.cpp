// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/components/GrepTrigramIndexer.h>

#include <spdlog/spdlog.h>

#include <string_view>
#include <utility>

namespace yams::daemon {

GrepTrigramIndexer::GrepTrigramIndexer(std::shared_ptr<metadata::IMetadataRepository> repository,
                                       Options options)
    : repository_(std::move(repository)), options_(std::move(options)) {}

bool GrepTrigramIndexer::available() const {
    return repository_ && options_.fetchBytes && repository_->grepTrigramIndexAvailable();
}

GrepTrigramIndexer::PassResult GrepTrigramIndexer::runPass() {
    PassResult result;
    if (!available()) {
        return result;
    }
    // Enough to fill a batch past the skip list, plus one to tell whether more are waiting.
    auto pending = repository_->grepTrigramPending(options_.batchSize + skipped_.size() + 1,
                                                   options_.maxDocumentBytes);
    if (!pending) {
        spdlog::debug("[grep-trigram] pending query failed: {}", pending.error().message);
        return result;
    }
    struct FetchedDoc {
        int64_t documentId{0};
        std::string sha256Hash;
        std::vector<std::byte> bytes;
    };
    std::vector<FetchedDoc> fetched;
    fetched.reserve(options_.batchSize);

    std::size_t attempted = 0;
    for (const auto& doc : pending.value()) {
        if (skipped_.contains(doc.documentId)) {
            continue;
        }
        if (attempted == options_.batchSize) {
            result.morePending = true;
            break;
        }
        if ((options_.stopRequested && options_.stopRequested()) ||
            (options_.admit && !options_.admit())) {
            result.interrupted = true;
            break;
        }
        ++attempted;
        auto bytes = options_.fetchBytes(doc.sha256Hash);
        if (!bytes) {
            spdlog::debug("[grep-trigram] cannot read {}: {}", doc.sha256Hash,
                          bytes.error().message);
            skipped_.insert(doc.documentId);
            ++result.failed;
            continue;
        }
        fetched.push_back(FetchedDoc{doc.documentId, doc.sha256Hash, std::move(bytes.value())});
    }

    if (!fetched.empty()) {
        std::vector<metadata::IMetadataRepository::GrepTrigramBatchEntry> batch;
        batch.reserve(fetched.size());
        for (const auto& item : fetched) {
            batch.push_back(metadata::IMetadataRepository::GrepTrigramBatchEntry{
                item.documentId, item.sha256Hash,
                std::string_view(reinterpret_cast<const char*>(item.bytes.data()),
                                 item.bytes.size())});
        }
        if (auto indexed = repository_->indexGrepTrigramsBatch(batch); indexed) {
            result.indexed += indexed.value();
        } else {
            // Fall back per-document so one failing row is isolated and skipped instead of
            // discarding the rest of the batch.
            for (const auto& entry : batch) {
                if (options_.stopRequested && options_.stopRequested()) {
                    result.interrupted = true;
                    break;
                }
                if (auto single = repository_->indexGrepTrigrams(entry.documentId, entry.sha256Hash,
                                                                 entry.bytes);
                    !single) {
                    spdlog::debug("[grep-trigram] cannot index {}: {}", entry.sha256Hash,
                                  single.error().message);
                    skipped_.insert(entry.documentId);
                    ++result.failed;
                } else {
                    ++result.indexed;
                }
            }
        }
    }
    return result;
}

} // namespace yams::daemon
