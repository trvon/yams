// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <cstdint>
#include <optional>

#include <yams/common/utf8_utils.h>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>

#include "content_codec.hpp"
#include "crud_ops.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {
namespace {

// Observe the trigger's readiness change under the same write transaction as the
// mutation. Identical writes and rollbacks must not decrement the advisory counter.
template <typename Mutation>
Result<bool> mutateContent(Database& db, int64_t documentId, Mutation&& mutation) {
    YAMS_TRY(repository::beginTransaction(db));
    auto rollback = repository::scope_exit([&] { repository::rollbackIgnoringErrors(db); });
    const auto ready = [&]() -> Result<bool> {
        YAMS_TRY_UNWRAP(
            stmt,
            db.prepareCached(
                "SELECT has_embedding FROM document_embeddings_status WHERE document_id = ?"));
        YAMS_TRY(stmt->bind(1, documentId));
        YAMS_TRY_UNWRAP(found, stmt->step());
        return found && stmt->getInt(0) != 0;
    };
    YAMS_TRY_UNWRAP(wasReady, ready());
    YAMS_TRY(mutation());
    bool invalidated = false;
    if (wasReady) {
        YAMS_TRY_UNWRAP(isReady, ready());
        invalidated = !isReady;
    }
    YAMS_TRY(repository::commitOrRollback(db));
    rollback.dismiss();
    return invalidated;
}

// A same-length tail edit past byte 2048 on a legacy (content_encoding = 0) row transitioning
// to content_encoding = 1 can match the v52 trigger's backfill-preservation guard. Explicitly
// invalidate both embedding tables when the existing legacy plain text differs from the new text.
Result<void> invalidateLegacyPlainContentChange(Database& db, int64_t documentId,
                                                std::string_view newFullText,
                                                std::string_view extractionMethod,
                                                std::string_view language) {
    YAMS_TRY_UNWRAP(derivationStmt, db.prepareCached(R"(
        UPDATE document_embedding_derivations
        SET generation = lower(hex(randomblob(16))), completed = 0
        WHERE document_id = ?
          AND EXISTS (
            SELECT 1 FROM document_content
            WHERE document_id = document_embedding_derivations.document_id
              AND content_encoding = 0
              AND (content_text IS NOT ? OR extraction_method IS NOT ? OR language IS NOT ?)
          )
    )"));
    YAMS_TRY(derivationStmt->bind(1, documentId));
    YAMS_TRY(derivationStmt->bind(2, newFullText));
    YAMS_TRY(derivationStmt->bind(3, extractionMethod));
    YAMS_TRY(derivationStmt->bind(4, language));
    YAMS_TRY(derivationStmt->execute());

    YAMS_TRY_UNWRAP(readinessStmt, db.prepareCached(R"(
        UPDATE document_embeddings_status
        SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
        WHERE document_id = ? AND has_embedding = 1
          AND EXISTS (
            SELECT 1 FROM document_content
            WHERE document_id = document_embeddings_status.document_id
              AND content_encoding = 0
              AND (content_text IS NOT ? OR extraction_method IS NOT ? OR language IS NOT ?)
          )
    )"));
    YAMS_TRY(readinessStmt->bind(1, documentId));
    YAMS_TRY(readinessStmt->bind(2, newFullText));
    YAMS_TRY(readinessStmt->bind(3, extractionMethod));
    YAMS_TRY(readinessStmt->bind(4, language));
    return readinessStmt->execute();
}

} // namespace

// Content operations
Result<void> MetadataRepository::insertContent(const DocumentContent& content) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::insertContent");
    YAMS_PLOT("metadata_repo::insert_content_bytes",
              static_cast<int64_t>(content.contentText.size()));
    std::string sanitizedText = common::sanitizeUtf8(content.contentText);
    const int64_t contentLength = static_cast<int64_t>(sanitizedText.length());
    const auto encoded = repository::encodeContentForStorage(sanitizedText);
    auto result = executeWriteQuery<bool>([&](Database& db) -> Result<bool> {
        return mutateContent(db, content.documentId, [&]() -> Result<void> {
            if (encoded.encoding != repository::kContentEncodingPlain) {
                YAMS_TRY(invalidateLegacyPlainContentChange(db, content.documentId, sanitizedText,
                                                            content.extractionMethod,
                                                            content.language));
            }
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                INSERT INTO document_content (
                    document_id, content_text, content_length,
                    extraction_method, language, content_blob, content_encoding
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(document_id) DO UPDATE SET
                    content_text = excluded.content_text,
                    content_length = excluded.content_length,
                    extraction_method = excluded.extraction_method,
                    language = excluded.language,
                    content_blob = excluded.content_blob,
                    content_encoding = excluded.content_encoding
            )"));
            YAMS_TRY(stmt->bind(1, content.documentId));
            YAMS_TRY(stmt->bind(2, encoded.contentText));
            YAMS_TRY(stmt->bind(3, contentLength));
            YAMS_TRY(stmt->bind(4, content.extractionMethod));
            YAMS_TRY(stmt->bind(5, content.language));
            if (encoded.contentBlob.empty()) {
                YAMS_TRY(stmt->bind(6, nullptr));
            } else {
                YAMS_TRY(stmt->bind(6, std::span<const std::byte>(encoded.contentBlob)));
            }
            YAMS_TRY(stmt->bind(7, encoded.encoding));
            return stmt->execute();
        });
    });
    if (!result) {
        return result.error();
    }
    if (result.value()) {
        core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
        signalCorpusStatsStale();
    }
    return {};
}

Result<std::optional<DocumentContent>> MetadataRepository::getContent(int64_t documentId) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getContent");
    auto result = executeReadQuery<std::optional<DocumentContent>>(
        [&](Database& db) -> Result<std::optional<DocumentContent>> {
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                SELECT document_id, content_text, content_length,
                       extraction_method, language, content_blob, content_encoding
                FROM document_content
                WHERE document_id = ?
            )"));
            YAMS_TRY(stmt->bind(1, documentId));
            YAMS_TRY_UNWRAP(hasRow, stmt->step());
            if (!hasRow) {
                return std::optional<DocumentContent>{};
            }

            DocumentContent content;
            content.documentId = stmt->getInt64(0);
            std::string storedText = stmt->getString(1);
            content.contentLength = stmt->getInt64(2);
            content.extractionMethod = stmt->getString(3);
            content.language = stmt->getString(4);
            const int encoding = stmt->getInt(6);
            if (encoding != repository::kContentEncodingPlain) {
                const auto blob = stmt->getBlob(5);
                YAMS_TRY_UNWRAP(decoded,
                                repository::decodeContentFromStorage(storedText, blob, encoding));
                content.contentText = std::move(decoded);
            } else {
                content.contentText = std::move(storedText);
            }
            return std::optional<DocumentContent>{std::move(content)};
        });
    if (result && result.value().has_value()) {
        YAMS_PLOT("metadata_repo::get_content_bytes",
                  static_cast<int64_t>(result.value()->contentText.size()));
    }
    return result;
}

Result<std::unordered_set<int64_t>>
MetadataRepository::batchHasContent(std::span<const int64_t> documentIds) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::batchHasContent");
    if (documentIds.empty()) {
        return std::unordered_set<int64_t>{};
    }
    return executeReadQuery<std::unordered_set<int64_t>>(
        [&](Database& db) -> Result<std::unordered_set<int64_t>> {
            std::unordered_set<int64_t> present;
            present.reserve(documentIds.size());
            constexpr std::size_t kChunkSize = 500;
            for (std::size_t offset = 0; offset < documentIds.size(); offset += kChunkSize) {
                const auto chunkSize = std::min(kChunkSize, documentIds.size() - offset);
                std::string sql = "SELECT document_id FROM document_content WHERE document_id IN (";
                sql.reserve(sql.size() + chunkSize * 2 + 2);
                for (std::size_t i = 0; i < chunkSize; ++i) {
                    if (i > 0) {
                        sql += ',';
                    }
                    sql += '?';
                }
                sql += ')';
                YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
                for (std::size_t i = 0; i < chunkSize; ++i) {
                    YAMS_TRY(stmt.bind(static_cast<int>(i + 1), documentIds[offset + i]));
                }
                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, stmt.step());
                    if (!hasRow) {
                        break;
                    }
                    present.insert(stmt.getInt64(0));
                }
            }
            return present;
        });
}

Result<void> MetadataRepository::updateContent(const DocumentContent& content) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::updateContent");
    YAMS_PLOT("metadata_repo::update_content_bytes",
              static_cast<int64_t>(content.contentText.size()));
    std::string sanitizedText = common::sanitizeUtf8(content.contentText);
    const int64_t contentLength = static_cast<int64_t>(sanitizedText.length());
    const auto encoded = repository::encodeContentForStorage(sanitizedText);
    auto result = executeWriteQuery<bool>([&](Database& db) -> Result<bool> {
        return mutateContent(db, content.documentId, [&]() -> Result<void> {
            if (encoded.encoding != repository::kContentEncodingPlain) {
                YAMS_TRY(invalidateLegacyPlainContentChange(db, content.documentId, sanitizedText,
                                                            content.extractionMethod,
                                                            content.language));
            }
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                UPDATE document_content
                SET content_text = ?,
                    content_length = ?,
                    extraction_method = ?,
                    language = ?,
                    content_blob = ?,
                    content_encoding = ?
                WHERE document_id = ?
            )"));
            YAMS_TRY(stmt->bind(1, encoded.contentText));
            YAMS_TRY(stmt->bind(2, contentLength));
            YAMS_TRY(stmt->bind(3, content.extractionMethod));
            YAMS_TRY(stmt->bind(4, content.language));
            if (encoded.contentBlob.empty()) {
                YAMS_TRY(stmt->bind(5, nullptr));
            } else {
                YAMS_TRY(stmt->bind(5, std::span<const std::byte>(encoded.contentBlob)));
            }
            YAMS_TRY(stmt->bind(6, encoded.encoding));
            YAMS_TRY(stmt->bind(7, content.documentId));
            return stmt->execute();
        });
    });
    if (!result) {
        return result.error();
    }
    if (result.value()) {
        core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
        signalCorpusStatsStale();
    }
    return {};
}

Result<void> MetadataRepository::deleteContent(int64_t documentId) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::deleteContent");
    auto result = executeWriteQuery<bool>([&](Database& db) -> Result<bool> {
        return mutateContent(db, documentId, [&]() {
            repository::CrudOps<DocumentContent> ops;
            return ops.deleteById(db, documentId);
        });
    });
    if (!result) {
        return result.error();
    }
    if (result.value()) {
        core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
        signalCorpusStatsStale();
    }
    return {};
}
} // namespace yams::metadata
