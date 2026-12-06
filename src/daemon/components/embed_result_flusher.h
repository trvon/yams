// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <cstddef>
#include <functional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <yams/core/types.h>
#include <yams/vector/vector_types.h>

namespace yams::daemon::embed {

/// Document metadata copied into a stack-scoped `EmbedResultFlusher` for one slice.
struct EmbedResultDocMeta {
    std::string hash;
    std::string fileName;
    std::string filePath;
    std::string mimeType;
};

struct EmbedResultFlusherConfig {
    std::size_t insertChunkSize{64};
    std::string embeddingSpaceIdentity;
    std::string embeddingProviderVersion;
};

struct ChunkEmbeddingInput {
    std::size_t docIdx{0};
    std::string chunkId;
    std::string content;
    std::size_t startOffset{0};
    std::size_t endOffset{0};
    std::vector<float> embedding;
};

struct DocRollbackResult {
    bool newlyFailed{false};
    std::string docHash;
};

/// Stack-scoped, strictly synchronous, lock-free incremental `VectorRecord` flusher and
/// per-document rollback accumulator for one slice of `EmbeddingService::processEmbedJob`.
///
/// Ownership and invariants:
/// - Owns per-slice chunk/document accumulators, pending `VectorRecord` buffer, persisted record
///   counters, `docFailed_` flags, `docInserted_` flags, and moved `docPreviews_`.
/// - Has zero daemon, DB, monitor, ledger, or Boost.Asio dependencies; persists only through the
///   injected `BatchInsertSink`.
/// - `rollbackDocument()` intentionally NEVER deletes vectors by document hash from VDB
///   (generation-fence rollback invariant: another attempt may already have committed vectors).
class EmbedResultFlusher {
public:
    using BatchInsertSink =
        std::function<Result<void>(const std::vector<yams::vector::VectorRecord>&)>;

    EmbedResultFlusher(EmbedResultFlusherConfig config, std::vector<EmbedResultDocMeta> docs,
                       std::vector<std::string> docPreviews, BatchInsertSink insertSink);

    /// Accumulate a chunk embedding for `input.docIdx`, enqueue its chunk-level `VectorRecord`,
    /// and flush through the sink whenever the buffer reaches `insertChunkSize`.
    [[nodiscard]] Result<void> appendChunkEmbedding(ChunkEmbeddingInput input);

    /// Mark `docIdx` failed, drop any buffered records for its document hash, adjust persisted
    /// record counts, and clear its accumulator and preview without deleting from VDB.
    /// Idempotent: subsequent calls for the same `docIdx` return `{newlyFailed = false}`.
    DocRollbackResult rollbackDocument(std::size_t docIdx);

    /// Flush remaining buffered chunk records, emit L2-normalized document-level `VectorRecord`s
    /// for all non-failed documents with accumulated chunks, populate `semanticSourceDocumentsOut`,
    /// and flush all remaining records.
    [[nodiscard]] Result<void>
    finalizeDocuments(std::vector<std::pair<std::string, std::string>>& semanticSourceDocumentsOut);

    /// Flush all buffered records through `insertSink_`. Counters are updated only on success;
    /// on error, the pending buffer and persisted counters remain untouched for caller diagnostics.
    [[nodiscard]] Result<void> flush();

    [[nodiscard]] bool isDocumentFailed(std::size_t docIdx) const noexcept;
    [[nodiscard]] bool isDocumentInserted(std::size_t docIdx) const noexcept;
    [[nodiscard]] std::size_t insertedChunkRecords() const noexcept {
        return insertedChunkRecords_;
    }
    [[nodiscard]] std::size_t insertedDocRecords() const noexcept { return insertedDocRecords_; }
    [[nodiscard]] std::size_t pendingBufferSize() const noexcept { return insertBuffer_.size(); }
    [[nodiscard]] std::size_t insertChunkSize() const noexcept { return insertChunkSize_; }

    /// Return hashes of documents that were inserted and not marked failed.
    [[nodiscard]] std::vector<std::string> succeededDocumentHashes() const;

private:
    struct DocEmbeddingAccumulator {
        std::vector<float> sumEmbedding;
        std::vector<std::string> sourceChunkIds;
    };

    EmbedResultFlusherConfig config_;
    std::size_t insertChunkSize_{1};
    std::vector<EmbedResultDocMeta> docs_;
    std::vector<std::string> docPreviews_;
    BatchInsertSink insertSink_;

    std::vector<DocEmbeddingAccumulator> docAccumulators_;
    std::vector<bool> docFailed_;
    std::vector<bool> docInserted_;
    std::unordered_map<std::string, std::size_t> docIdxByHash_;
    std::vector<yams::vector::VectorRecord> insertBuffer_;
    std::unordered_map<std::string, std::pair<std::size_t, std::size_t>> persistedRecordCounts_;
    std::size_t insertedChunkRecords_{0};
    std::size_t insertedDocRecords_{0};
};

} // namespace yams::daemon::embed
