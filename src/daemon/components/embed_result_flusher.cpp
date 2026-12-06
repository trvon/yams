// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include "embed_result_flusher.h"

#include <algorithm>
#include <cmath>
#include <utility>

#include <yams/core/assert.hpp>
#include <yams/vector/vector_database.h>

namespace yams::daemon::embed {

namespace {
constexpr std::size_t kDocumentSummaryChunkIndex = 999999;
} // namespace

EmbedResultFlusher::EmbedResultFlusher(EmbedResultFlusherConfig config,
                                       std::vector<EmbedResultDocMeta> docs,
                                       std::vector<std::string> docPreviews,
                                       BatchInsertSink insertSink)
    : config_(std::move(config)),
      insertChunkSize_(std::max<std::size_t>(1u, config_.insertChunkSize)), docs_(std::move(docs)),
      docPreviews_(std::move(docPreviews)), insertSink_(std::move(insertSink)),
      docAccumulators_(docs_.size()), docFailed_(docs_.size(), false),
      docInserted_(docs_.size(), false) {
    YAMS_PRECONDITION(docPreviews_.size() == docs_.size(), "docPreviews must be parallel to docs");
    YAMS_PRECONDITION(static_cast<bool>(insertSink_),
                      "EmbedResultFlusher requires a valid insertSink");
    docIdxByHash_.reserve(docs_.size());
    for (std::size_t docIdx = 0; docIdx < docs_.size(); ++docIdx) {
        docIdxByHash_[docs_[docIdx].hash] = docIdx;
    }
    insertBuffer_.reserve(insertChunkSize_);
}

Result<void> EmbedResultFlusher::appendChunkEmbedding(ChunkEmbeddingInput input) {
    if (input.docIdx >= docs_.size()) {
        return Error{ErrorCode::InvalidArgument, "EmbedResultFlusher: docIdx out of range"};
    }
    if (docFailed_[input.docIdx]) {
        return Result<void>();
    }

    auto& acc = docAccumulators_[input.docIdx];
    if (acc.sumEmbedding.empty()) {
        acc.sumEmbedding.assign(input.embedding.size(), 0.0f);
    }
    const std::size_t dim = std::min(acc.sumEmbedding.size(), input.embedding.size());
    for (std::size_t j = 0; j < dim; ++j) {
        acc.sumEmbedding[j] += input.embedding[j];
    }
    acc.sourceChunkIds.push_back(input.chunkId);

    const auto& doc = docs_[input.docIdx];
    yams::vector::VectorRecord rec;
    rec.document_hash = doc.hash;
    rec.chunk_id = std::move(input.chunkId);
    rec.embedding = std::move(input.embedding);
    rec.model_id = config_.embeddingSpaceIdentity;
    rec.model_version = config_.embeddingProviderVersion;
    rec.embedding_dim = rec.embedding.size();
    rec.content = std::move(input.content);
    rec.start_offset = input.startOffset;
    rec.end_offset = input.endOffset;
    rec.level = yams::vector::EmbeddingLevel::CHUNK;
    rec.metadata["name"] = doc.fileName;
    rec.metadata["mime_type"] = doc.mimeType;
    rec.metadata["path"] = doc.filePath;
    insertBuffer_.push_back(std::move(rec));

    if (insertBuffer_.size() >= insertChunkSize_) {
        return flush();
    }
    return Result<void>();
}

DocRollbackResult EmbedResultFlusher::rollbackDocument(std::size_t docIdx) {
    if (docIdx >= docs_.size()) {
        return DocRollbackResult{false, {}};
    }
    if (docFailed_[docIdx]) {
        return DocRollbackResult{false, docs_[docIdx].hash};
    }

    const auto& doc = docs_[docIdx];
    docFailed_[docIdx] = true;
    docInserted_[docIdx] = false;

    if (!insertBuffer_.empty()) {
        insertBuffer_.erase(std::remove_if(insertBuffer_.begin(), insertBuffer_.end(),
                                           [&](const yams::vector::VectorRecord& record) {
                                               return record.document_hash == doc.hash;
                                           }),
                            insertBuffer_.end());
    }

    if (auto it = persistedRecordCounts_.find(doc.hash); it != persistedRecordCounts_.end()) {
        insertedChunkRecords_ = insertedChunkRecords_ >= it->second.first
                                    ? insertedChunkRecords_ - it->second.first
                                    : 0;
        insertedDocRecords_ =
            insertedDocRecords_ >= it->second.second ? insertedDocRecords_ - it->second.second : 0;
        persistedRecordCounts_.erase(it);
    }

    // Do not delete by hash: another attempt may already have committed vectors.
    // Begin invalidates readiness; generation-scoped partial-vector cleanup is separate.
    auto& acc = docAccumulators_[docIdx];
    acc.sumEmbedding.clear();
    acc.sourceChunkIds.clear();
    docPreviews_[docIdx].clear();

    return DocRollbackResult{true, doc.hash};
}

Result<void> EmbedResultFlusher::finalizeDocuments(
    std::vector<std::pair<std::string, std::string>>& semanticSourceDocumentsOut) {
    if (auto res = flush(); !res) {
        return res;
    }

    for (std::size_t docIdx = 0; docIdx < docs_.size(); ++docIdx) {
        if (docFailed_[docIdx]) {
            continue;
        }
        auto& acc = docAccumulators_[docIdx];
        if (acc.sourceChunkIds.empty() || acc.sumEmbedding.empty()) {
            continue;
        }

        float norm = 0.0f;
        for (float v : acc.sumEmbedding) {
            norm += v * v;
        }
        if (norm > 0.0f) {
            norm = std::sqrt(norm);
            for (float& v : acc.sumEmbedding) {
                v /= norm;
            }
        }

        const auto& doc = docs_[docIdx];
        semanticSourceDocumentsOut.emplace_back(doc.hash, doc.filePath);

        yams::vector::VectorRecord docRec;
        docRec.document_hash = doc.hash;
        docRec.chunk_id =
            yams::vector::utils::generateChunkId(doc.hash, kDocumentSummaryChunkIndex);
        docRec.embedding = std::move(acc.sumEmbedding);
        docRec.model_id = config_.embeddingSpaceIdentity;
        docRec.model_version = config_.embeddingProviderVersion;
        docRec.embedding_dim = docRec.embedding.size();
        docRec.content = std::move(docPreviews_[docIdx]);
        docRec.level = yams::vector::EmbeddingLevel::DOCUMENT;
        docRec.source_chunk_ids = std::move(acc.sourceChunkIds);
        docRec.metadata["name"] = doc.fileName;
        docRec.metadata["mime_type"] = doc.mimeType;
        docRec.metadata["path"] = doc.filePath;
        insertBuffer_.push_back(std::move(docRec));

        if (insertBuffer_.size() >= insertChunkSize_) {
            if (auto res = flush(); !res) {
                return res;
            }
        }
    }

    return flush();
}

Result<void> EmbedResultFlusher::flush() {
    if (insertBuffer_.empty()) {
        return Result<void>();
    }

    auto res = insertSink_(insertBuffer_);
    if (!res) {
        return res;
    }

    for (const auto& record : insertBuffer_) {
        auto& persistedCounts = persistedRecordCounts_[record.document_hash];
        if (record.level == yams::vector::EmbeddingLevel::DOCUMENT) {
            ++insertedDocRecords_;
            ++persistedCounts.second;
            if (auto it = docIdxByHash_.find(record.document_hash); it != docIdxByHash_.end()) {
                docInserted_[it->second] = true;
            }
        } else {
            ++insertedChunkRecords_;
            ++persistedCounts.first;
        }
    }

    insertBuffer_.clear();
    return Result<void>();
}

bool EmbedResultFlusher::isDocumentFailed(std::size_t docIdx) const noexcept {
    return docIdx < docFailed_.size() && docFailed_[docIdx];
}

bool EmbedResultFlusher::isDocumentInserted(std::size_t docIdx) const noexcept {
    return docIdx < docInserted_.size() && docInserted_[docIdx];
}

std::vector<std::string> EmbedResultFlusher::succeededDocumentHashes() const {
    std::vector<std::string> hashes;
    hashes.reserve(docs_.size());
    for (std::size_t docIdx = 0; docIdx < docs_.size(); ++docIdx) {
        if (!docFailed_[docIdx] && docInserted_[docIdx]) {
            hashes.push_back(docs_[docIdx].hash);
        }
    }
    return hashes;
}

} // namespace yams::daemon::embed
