// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <yams/common/utf8_utils.h>
#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/profiling.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "content_codec.hpp"
#include "metadata_write_helpers.hpp"
#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransaction;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

class MetadataRepository::ContentBatchOps {
public:
    struct Delta {
        uint64_t newlyExtracted{0};
        uint64_t newlyIndexed{0};
        uint64_t invalidatedEmbeddings{0};
        uint64_t metadataWrites{0};
        std::vector<int64_t> indexedDocIds;
    };

    struct PreparedEntry {
        int64_t documentId = 0;
        std::string sanitizedTitle;
        std::string sanitizedContent;
        std::string storedContentText;
        std::vector<std::byte> storedContentBlob;
        int contentEncoding{repository::kContentEncodingPlain};
        int64_t contentLength{0};
        std::string boostedContent;
        std::string extractionMethod;
        std::string language;
        std::string metadataTitle;
        std::string knowledgeGraphToken;
    };

    struct PhaseTimings {
        int64_t prepareInputUs{0};
        int64_t transactionUs{0};
        int64_t beginUs{0};
        int64_t detectFtsUs{0};
        int64_t prepareStatementsUs{0};
        int64_t precheckUs{0};
        int64_t contentUpsertUs{0};
        int64_t ftsUpsertUs{0};
        int64_t ftsUpsertMaxUs{0};
        std::size_t ftsUpsertSlowCount{0};
        std::size_t ftsUpsertBoostedBytes{0};
        int64_t statusUpdateUs{0};
        int64_t commitUs{0};
        int64_t executeQueryUs{0};
        int64_t postResultUs{0};
        int64_t invalidateQueryCacheUs{0};
        int64_t signalCorpusStatsStaleUs{0};
        int64_t counterUpdateUs{0};
        int64_t noteFtsIndexedUs{0};
        std::size_t prechecks{0};
        std::size_t ftsPrecheckCacheHits{0};
        std::size_t ftsPrecheckCacheMisses{0};
        uint64_t corpusStatsSignals{0};
        uint64_t corpusStatsRedundantSignals{0};
        std::size_t contentUpserts{0};
        std::size_t ftsUpserts{0};
        std::size_t statusUpdates{0};
        std::size_t staleSkipped{0};
    };

    struct ExistingContentState {
        bool contentExtracted{false};
        bool ftsIndexed{false};
    };
    using ExistingStateMap = std::unordered_map<int64_t, ExistingContentState>;

    struct PendingWrites {
        Delta delta;
        std::vector<int64_t> statusUpdateIds;
        bool hasDuplicateStatusIds{false};
    };

    static void addElapsedUs(int64_t& target, std::chrono::steady_clock::time_point start,
                             bool collectTiming) {
        if (collectTiming) {
            target += std::chrono::duration_cast<std::chrono::microseconds>(
                          std::chrono::steady_clock::now() - start)
                          .count();
        }
    }

    static std::vector<PreparedEntry> prepareEntries(const std::vector<BatchContentEntry>& entries,
                                                     PhaseTimings& phaseTimings,
                                                     bool collectTiming) {
        constexpr size_t kMaxTextBytes = size_t{16} * 1024 * 1024;
        constexpr std::size_t kMaxBoostedBytes = kMaxTextBytes;
        std::vector<PreparedEntry> preparedEntries;
        preparedEntries.reserve(entries.size());
        const auto prepareStart = std::chrono::steady_clock::now();
        YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentPrepare");
        for (const auto& entry : entries) {
            YAMS_DCHECK(entry.documentId != 0,
                        "batch content entry should target a persisted document");

            std::string_view contentView = entry.contentText;
            if (contentView.size() > kMaxTextBytes) {
                contentView = contentView.substr(0, kMaxTextBytes);
            }

            preparedEntries.emplace_back();
            auto& prepared = preparedEntries.back();
            prepared.documentId = entry.documentId;
            prepared.extractionMethod = entry.extractionMethod;
            prepared.language = entry.language;
            prepared.metadataTitle = entry.metadataTitle;
            prepared.knowledgeGraphToken = entry.knowledgeGraphToken;

            std::string contentStorage;
            prepared.sanitizedContent = common::ensureValidUtf8(contentView, contentStorage);
            std::string titleStorage;
            prepared.sanitizedTitle = common::ensureValidUtf8(entry.title, titleStorage);

            prepared.boostedContent.reserve(
                std::min<std::size_t>(prepared.sanitizedContent.size() + 512, kMaxBoostedBytes));
            auto appendRepeated = [&](std::string_view text, int times) {
                if (text.empty()) {
                    return;
                }
                for (int repeat = 0; repeat < times; ++repeat) {
                    if (prepared.boostedContent.size() >= kMaxBoostedBytes) {
                        break;
                    }
                    if (!prepared.boostedContent.empty() && prepared.boostedContent.back() != ' ') {
                        prepared.boostedContent.push_back(' ');
                    }
                    const auto available = kMaxBoostedBytes - prepared.boostedContent.size();
                    if (available < text.size() + 1) {
                        prepared.boostedContent.append(
                            text.substr(0, std::min(text.size(), available)));
                        break;
                    }
                    prepared.boostedContent.append(text);
                }
            };

            appendRepeated(prepared.sanitizedTitle, 3);
            if (!entry.abstract.empty()) {
                std::string abstractStorage;
                const auto sanitizedAbstract =
                    common::ensureValidUtf8(entry.abstract, abstractStorage);
                appendRepeated(sanitizedAbstract, 2);
            }
            if (!prepared.boostedContent.empty() && prepared.boostedContent.back() != ' ') {
                prepared.boostedContent.push_back(' ');
            }
            const auto bodySpace = kMaxBoostedBytes > prepared.boostedContent.size()
                                       ? kMaxBoostedBytes - prepared.boostedContent.size()
                                       : 0;
            prepared.boostedContent.append(prepared.sanitizedContent.substr(
                0, std::min(bodySpace, prepared.sanitizedContent.size())));

            prepared.contentLength = static_cast<int64_t>(prepared.sanitizedContent.size());
            auto encoded = repository::encodeContentForStorage(prepared.sanitizedContent);
            prepared.storedContentText = std::move(encoded.contentText);
            prepared.storedContentBlob = std::move(encoded.contentBlob);
            prepared.contentEncoding = encoded.encoding;
        }
        addElapsedUs(phaseTimings.prepareInputUs, prepareStart, collectTiming);
        return preparedEntries;
    }

    static Result<ExistingStateMap> precheckExistingState(Database& db,
                                                          std::span<const PreparedEntry> entries,
                                                          bool hasFts5, PhaseTimings& phaseTimings,
                                                          bool collectTiming) {
        ExistingStateMap existingStates;
        if (entries.empty()) {
            return existingStates;
        }

        // The database is authoritative inside this transaction. A warmed negative cache can lag
        // a concurrent commit until that writer publishes its post-commit delta.
        const bool queryFtsState = hasFts5;
        YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentPrecheckBatch");
        const auto phaseStart = std::chrono::steady_clock::now();
        std::string placeholders;
        placeholders.reserve(entries.size() * 2);
        std::unordered_map<int64_t, std::size_t> firstPreparedIndexById;
        firstPreparedIndexById.reserve(entries.size());
        for (std::size_t i = 0; i < entries.size(); ++i) {
            if (i > 0) {
                placeholders += ',';
            }
            placeholders += '?';
            firstPreparedIndexById.emplace(entries[i].documentId, i);
        }

        std::string sql = "SELECT id, COALESCE(content_extracted, 0)";
        if (queryFtsState) {
            sql += ", CASE WHEN EXISTS(SELECT 1 FROM documents_fts WHERE rowid = documents.id) "
                   "THEN 1 ELSE 0 END";
        }
        sql += " FROM documents WHERE id IN (";
        sql += placeholders;
        sql += ')';
        YAMS_TRY_UNWRAP(checkStmt, db.prepare(sql));
        for (std::size_t i = 0; i < entries.size(); ++i) {
            YAMS_TRY(checkStmt.bind(static_cast<int>(i + 1), entries[i].documentId));
        }

        existingStates.reserve(entries.size());
        while (true) {
            YAMS_TRY_UNWRAP(hasRow, checkStmt.step());
            if (!hasRow) {
                break;
            }
            const auto documentId = checkStmt.getInt64(0);
            const auto indexIt = firstPreparedIndexById.find(documentId);
            if (indexIt == firstPreparedIndexById.end()) {
                continue;
            }
            int column = 1;
            ExistingContentState state;
            state.contentExtracted = checkStmt.getInt(column++) == 1;
            state.ftsIndexed = hasFts5 ? checkStmt.getInt(column++) == 1 : true;
            existingStates.emplace(documentId, state);
            ++phaseTimings.prechecks;
        }
        addElapsedUs(phaseTimings.precheckUs, phaseStart, collectTiming);
        return existingStates;
    }

    static Result<PendingWrites> upsertContentAndFts(Database& db,
                                                     std::span<const PreparedEntry> entries,
                                                     const ExistingStateMap& existingStates,
                                                     bool hasFts5, PhaseTimings& phaseTimings,
                                                     bool collectTiming) {
        const auto prepareStatementsStart = std::chrono::steady_clock::now();
        YAMS_TRY_UNWRAP(contentStmtResult, db.prepareCached(R"(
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
        auto& contentStmt = *contentStmtResult;

        // Compare the persisted input before replacing it, in the same transaction.
        // This prevents skipExisting from reusing embeddings of an older extraction.
        // It does not fence completion of an already-running embedding job.
        YAMS_TRY_UNWRAP(invalidateStmtResult, db.prepareCached(R"(
            UPDATE document_embeddings_status
            SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
            WHERE document_id = ? AND has_embedding = 1
              AND NOT EXISTS (
                SELECT 1 FROM document_content
                WHERE document_id = document_embeddings_status.document_id
                  AND content_text IS ?
                  AND content_blob IS ?
                  AND content_encoding IS ?
                  AND extraction_method IS ?
                  AND language IS ?
              )
        )"));
        auto& invalidateStmt = *invalidateStmtResult;

        YAMS_TRY_UNWRAP(invalidateLegacyDerivationStmtResult, db.prepareCached(R"(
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
        auto& invalidateLegacyDerivationStmt = *invalidateLegacyDerivationStmtResult;

        std::optional<CachedStatement> ftsStmtOpt;
        if (hasFts5) {
            YAMS_TRY_UNWRAP(ftsStmtResult, db.prepareCached(R"(
                    INSERT OR REPLACE INTO documents_fts (rowid, content, title)
                    VALUES (?, ?, ?)
                )"));
            ftsStmtOpt = std::move(ftsStmtResult);
        }
        addElapsedUs(phaseTimings.prepareStatementsUs, prepareStatementsStart, collectTiming);

        PendingWrites writes;
        writes.delta.indexedDocIds.reserve(entries.size());
        writes.statusUpdateIds.reserve(entries.size());
        std::unordered_set<int64_t> uniqueStatusIds;
        std::unordered_set<int64_t> newlyExtractedIds;
        std::unordered_set<int64_t> newlyIndexedIds;
        uniqueStatusIds.reserve(entries.size());
        newlyExtractedIds.reserve(entries.size());
        newlyIndexedIds.reserve(entries.size());
        std::vector<repository::MetadataWriteEntry> metadataWrites;
        metadataWrites.reserve(entries.size());

        for (const auto& entry : entries) {
            const auto stateIt = existingStates.find(entry.documentId);
            if (stateIt == existingStates.end()) {
                spdlog::debug("MetadataRepository: skipping stale batch content entry for "
                              "missing document id {}",
                              entry.documentId);
                ++phaseTimings.staleSkipped;
                continue;
            }

            {
                YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentUpsertContent");
                const auto phaseStart = std::chrono::steady_clock::now();
                YAMS_TRY(invalidateStmt.reset());
                YAMS_TRY(invalidateStmt.clearBindings());
                YAMS_TRY(invalidateStmt.bind(1, entry.documentId));
                YAMS_TRY(invalidateStmt.bind(2, entry.storedContentText));
                if (entry.storedContentBlob.empty()) {
                    YAMS_TRY(invalidateStmt.bind(3, nullptr));
                } else {
                    YAMS_TRY(invalidateStmt.bind(
                        3, std::span<const std::byte>(entry.storedContentBlob)));
                }
                YAMS_TRY(invalidateStmt.bind(4, entry.contentEncoding));
                YAMS_TRY(invalidateStmt.bind(5, entry.extractionMethod));
                YAMS_TRY(invalidateStmt.bind(6, entry.language));
                YAMS_TRY(invalidateStmt.execute());
                writes.delta.invalidatedEmbeddings += static_cast<uint64_t>(db.changes());
                if (entry.contentEncoding != repository::kContentEncodingPlain) {
                    YAMS_TRY(invalidateLegacyDerivationStmt.reset());
                    YAMS_TRY(invalidateLegacyDerivationStmt.clearBindings());
                    YAMS_TRY(invalidateLegacyDerivationStmt.bind(1, entry.documentId));
                    YAMS_TRY(invalidateLegacyDerivationStmt.bind(2, entry.sanitizedContent));
                    YAMS_TRY(invalidateLegacyDerivationStmt.bind(3, entry.extractionMethod));
                    YAMS_TRY(invalidateLegacyDerivationStmt.bind(4, entry.language));
                    YAMS_TRY(invalidateLegacyDerivationStmt.execute());
                }
                YAMS_TRY(contentStmt.reset());
                YAMS_TRY(contentStmt.clearBindings());
                YAMS_TRY(contentStmt.bind(1, entry.documentId));
                YAMS_TRY(contentStmt.bind(2, entry.storedContentText));
                YAMS_TRY(contentStmt.bind(3, entry.contentLength));
                YAMS_TRY(contentStmt.bind(4, entry.extractionMethod));
                YAMS_TRY(contentStmt.bind(5, entry.language));
                if (entry.storedContentBlob.empty()) {
                    YAMS_TRY(contentStmt.bind(6, nullptr));
                } else {
                    YAMS_TRY(
                        contentStmt.bind(6, std::span<const std::byte>(entry.storedContentBlob)));
                }
                YAMS_TRY(contentStmt.bind(7, entry.contentEncoding));
                YAMS_TRY(contentStmt.execute());
                ++phaseTimings.contentUpserts;
                addElapsedUs(phaseTimings.contentUpsertUs, phaseStart, collectTiming);
            }

            if (hasFts5 && ftsStmtOpt) {
                YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentUpsertFts");
                const auto phaseStart = std::chrono::steady_clock::now();
                auto& ftsStmt = **ftsStmtOpt;
                YAMS_TRY(ftsStmt.reset());
                YAMS_TRY(ftsStmt.clearBindings());
                YAMS_TRY(
                    ftsStmt.bindAll(entry.documentId, entry.boostedContent, entry.sanitizedTitle));
                YAMS_TRY(ftsStmt.execute());
                const auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - phaseStart)
                                           .count();
                const auto boundedUs = std::max<int64_t>(0, elapsedUs);
                writes.delta.indexedDocIds.push_back(entry.documentId);
                ++phaseTimings.ftsUpserts;
                phaseTimings.ftsUpsertUs += boundedUs;
                phaseTimings.ftsUpsertMaxUs = std::max(phaseTimings.ftsUpsertMaxUs, boundedUs);
                phaseTimings.ftsUpsertBoostedBytes += entry.boostedContent.size();
                constexpr int64_t kSlowFtsUpsertUs = 1000;
                if (boundedUs >= kSlowFtsUpsertUs) {
                    ++phaseTimings.ftsUpsertSlowCount;
                }
            }

            writes.statusUpdateIds.push_back(entry.documentId);
            if (!uniqueStatusIds.insert(entry.documentId).second) {
                writes.hasDuplicateStatusIds = true;
            }
            if (!stateIt->second.contentExtracted) {
                newlyExtractedIds.insert(entry.documentId);
            }
            if (!stateIt->second.ftsIndexed) {
                newlyIndexedIds.insert(entry.documentId);
            }
            if (!entry.metadataTitle.empty()) {
                metadataWrites.emplace_back(entry.documentId, "title",
                                            MetadataValue(entry.metadataTitle));
            }
            if (!entry.knowledgeGraphToken.empty()) {
                metadataWrites.emplace_back(entry.documentId, "yams:kg_enrichment",
                                            MetadataValue("pending:" + entry.knowledgeGraphToken));
            }
        }

        writes.delta.newlyExtracted = newlyExtractedIds.size();
        writes.delta.newlyIndexed = newlyIndexedIds.size();
        writes.delta.metadataWrites = metadataWrites.size();
        YAMS_TRY(repository::upsertMetadataWrites(db, metadataWrites));
        return writes;
    }

    static Result<void> updateSharedStatus(Database& db, const std::vector<int64_t>& documentIds,
                                           bool hasDuplicateIds, PhaseTimings& phaseTimings,
                                           bool collectTiming) {
        if (documentIds.empty()) {
            return {};
        }
        YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentStatusUpdate");
        const auto phaseStart = std::chrono::steady_clock::now();
        if (hasDuplicateIds) {
            YAMS_TRY_UNWRAP(statusStmtResult, db.prepareCached(R"(
                    UPDATE documents
                    SET content_extracted = 1,
                        extraction_status = 'success',
                        extraction_error = NULL,
                        repair_status = 'completed',
                        repair_attempted_at = unixepoch(),
                        repair_attempts = repair_attempts + 1
                    WHERE id = ?
                )"));
            auto& statusStmt = *statusStmtResult;
            for (const auto documentId : documentIds) {
                YAMS_TRY(statusStmt.reset());
                YAMS_TRY(statusStmt.clearBindings());
                YAMS_TRY(statusStmt.bind(1, documentId));
                YAMS_TRY(statusStmt.execute());
            }
        } else {
            constexpr std::size_t kMaxStatusIdsPerUpdate = 400;
            for (std::size_t offset = 0; offset < documentIds.size();
                 offset += kMaxStatusIdsPerUpdate) {
                const auto chunkSize =
                    std::min(kMaxStatusIdsPerUpdate, documentIds.size() - offset);
                std::string placeholders;
                placeholders.reserve(chunkSize * 2);
                for (std::size_t i = 0; i < chunkSize; ++i) {
                    if (i > 0) {
                        placeholders += ',';
                    }
                    placeholders += '?';
                }
                std::string sql;
                sql.reserve(placeholders.size() + 256);
                sql += "UPDATE documents SET content_extracted = 1, ";
                sql += "extraction_status = 'success', extraction_error = NULL, ";
                sql += "repair_status = 'completed', repair_attempted_at = unixepoch(), ";
                sql += "repair_attempts = repair_attempts + 1 WHERE id IN (";
                sql += placeholders;
                sql += ')';

                YAMS_TRY_UNWRAP(statusStmt, db.prepare(sql));
                YAMS_TRY(statusStmt.reset());
                YAMS_TRY(statusStmt.clearBindings());
                for (std::size_t i = 0; i < chunkSize; ++i) {
                    YAMS_TRY(statusStmt.bind(static_cast<int>(i + 1), documentIds[offset + i]));
                }
                YAMS_TRY(statusStmt.execute());
            }
        }
        phaseTimings.statusUpdates += documentIds.size();
        addElapsedUs(phaseTimings.statusUpdateUs, phaseStart, collectTiming);
        return {};
    }

    // Commit only: the transaction-owner scope guard is the sole rollback authority.
    static Result<void> commitTransaction(Database& db) { return db.execute("COMMIT"); }

    static void applyPostCommit(MetadataRepository& repository, const Delta& delta,
                                PhaseTimings& phaseTimings, bool collectTiming) {
        const auto phaseStart = collectTiming ? std::chrono::steady_clock::now()
                                              : std::chrono::steady_clock::time_point{};
        repository.invalidateQueryCache();
        addElapsedUs(phaseTimings.invalidateQueryCacheUs, phaseStart, collectTiming);

        const auto signalCountBefore =
            repository.corpusStatsStaleSignals_.load(std::memory_order_relaxed);
        const auto redundantCountBefore =
            repository.corpusStatsStaleRedundantSignals_.load(std::memory_order_relaxed);
        const auto signalStart = collectTiming ? std::chrono::steady_clock::now()
                                               : std::chrono::steady_clock::time_point{};
        repository.signalCorpusStatsStale();
        addElapsedUs(phaseTimings.signalCorpusStatsStaleUs, signalStart, collectTiming);
        phaseTimings.corpusStatsSignals =
            repository.corpusStatsStaleSignals_.load(std::memory_order_relaxed) - signalCountBefore;
        phaseTimings.corpusStatsRedundantSignals =
            repository.corpusStatsStaleRedundantSignals_.load(std::memory_order_relaxed) -
            redundantCountBefore;

        const auto counterStart = collectTiming ? std::chrono::steady_clock::now()
                                                : std::chrono::steady_clock::time_point{};
        if (delta.newlyExtracted > 0) {
            repository.cachedExtractedCount_.fetch_add(delta.newlyExtracted,
                                                       std::memory_order_relaxed);
        }
        if (delta.newlyIndexed > 0) {
            repository.cachedIndexedCount_.fetch_add(delta.newlyIndexed, std::memory_order_relaxed);
        }
        if (delta.invalidatedEmbeddings > 0) {
            core::saturating_sub(repository.cachedEmbeddedCount_, delta.invalidatedEmbeddings);
        }
        if (delta.metadataWrites > 0) {
            repository.bumpChangeSequence(delta.metadataWrites);
        } else if (delta.newlyExtracted > 0 || delta.newlyIndexed > 0) {
            repository.bumpChangeSequence(1);
        }
        addElapsedUs(phaseTimings.counterUpdateUs, counterStart, collectTiming);

        const auto ftsCacheStart = collectTiming ? std::chrono::steady_clock::now()
                                                 : std::chrono::steady_clock::time_point{};
        repository.noteFtsIndexedIds(delta.indexedDocIds);
        addElapsedUs(phaseTimings.noteFtsIndexedUs, ftsCacheStart, collectTiming);
    }
};

Result<MetadataRepository::InlineContentBatchDelta>
MetadataRepository::applyInlineContentEntriesInTransaction(
    Database& db, const std::vector<BatchContentEntry>& entries) {
    InlineContentBatchDelta out;
    if (entries.empty()) {
        return out;
    }
    ContentBatchOps::PhaseTimings phaseTimings;
    auto preparedEntries = ContentBatchOps::prepareEntries(entries, phaseTimings, false);
    if (preparedEntries.empty()) {
        return out;
    }
    YAMS_TRY_UNWRAP(hasFts5, db.hasFTS5());
    YAMS_TRY_UNWRAP(existingStates, ContentBatchOps::precheckExistingState(
                                        db, preparedEntries, hasFts5, phaseTimings, false));
    YAMS_TRY_UNWRAP(pendingWrites,
                    ContentBatchOps::upsertContentAndFts(db, preparedEntries, existingStates,
                                                         hasFts5, phaseTimings, false));
    YAMS_TRY(ContentBatchOps::updateSharedStatus(db, pendingWrites.statusUpdateIds,
                                                 pendingWrites.hasDuplicateStatusIds, phaseTimings,
                                                 false));
    out.newlyExtracted = pendingWrites.delta.newlyExtracted;
    out.newlyIndexed = pendingWrites.delta.newlyIndexed;
    out.invalidatedEmbeddings = pendingWrites.delta.invalidatedEmbeddings;
    out.metadataWrites = pendingWrites.delta.metadataWrites;
    out.indexedDocIds = std::move(pendingWrites.delta.indexedDocIds);
    return out;
}

void MetadataRepository::applyInlineContentPostCommit(const InlineContentBatchDelta& delta) {
    ContentBatchOps::Delta opsDelta;
    opsDelta.newlyExtracted = delta.newlyExtracted;
    opsDelta.newlyIndexed = delta.newlyIndexed;
    opsDelta.invalidatedEmbeddings = delta.invalidatedEmbeddings;
    opsDelta.metadataWrites = delta.metadataWrites;
    opsDelta.indexedDocIds = delta.indexedDocIds;
    ContentBatchOps::PhaseTimings phaseTimings;
    ContentBatchOps::applyPostCommit(*this, opsDelta, phaseTimings, false);
}

// Document operations
Result<void>
MetadataRepository::batchInsertContentAndIndex(const std::vector<BatchContentEntry>& entries) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::batchInsertContentAndIndex");
    YAMS_PLOT("metadata_repo::batch_content_entries", static_cast<int64_t>(entries.size()));
    if (entries.empty()) {
        return Result<void>();
    }

    using BatchContentDelta = ContentBatchOps::Delta;
    using BatchContentPhaseTimings = ContentBatchOps::PhaseTimings;

    const bool traceBatchContent = metadata_trace_enabled();
#ifdef TRACY_ENABLE
    constexpr bool kCollectBatchContentTimingForTracy = true;
#else
    constexpr bool kCollectBatchContentTimingForTracy = false;
#endif
    const bool collectBatchContentTiming = traceBatchContent || kCollectBatchContentTimingForTracy;
    BatchContentPhaseTimings phaseTimings;
    auto addElapsedUs = [&](int64_t& target, std::chrono::steady_clock::time_point start) {
        ContentBatchOps::addElapsedUs(target, start, collectBatchContentTiming);
    };
    auto nowForBatchTiming = [&]() {
        return collectBatchContentTiming ? std::chrono::steady_clock::now()
                                         : std::chrono::steady_clock::time_point{};
    };

    // Expensive UTF-8 cleanup and FTS payload construction stay outside the write transaction.
    auto preparedEntries =
        ContentBatchOps::prepareEntries(entries, phaseTimings, collectBatchContentTiming);

    const auto executeQueryStart = nowForBatchTiming();
    auto result = executeQuery<BatchContentDelta>([&](Database& db) -> Result<BatchContentDelta> {
        YAMS_ZONE_SCOPED_N("MetadataRepo::batchContentTransaction");
        const auto transactionStart = std::chrono::steady_clock::now();
        // Track counter deltas per attempt. executeQueryOnPool may retry the lambda
        // after lock/constraint races; deltas from failed attempts must not leak into
        // the final cache update.
        BatchContentDelta delta;
        delta.indexedDocIds.reserve(preparedEntries.size());
        const auto beginStart = std::chrono::steady_clock::now();
        YAMS_TRY(beginTransaction(db));
        addElapsedUs(phaseTimings.beginUs, beginStart);
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        // Check if FTS5 is available once
        const auto ftsDetectStart = std::chrono::steady_clock::now();
        YAMS_TRY_UNWRAP(hasFts5, db.hasFTS5());
        addElapsedUs(phaseTimings.detectFtsUs, ftsDetectStart);

        if (hasFts5) {
            // Write-side correctness requires a transactional DB read. Keep the existing metric
            // explicit: these entries intentionally bypass the advisory warmed-ID cache.
            phaseTimings.ftsPrecheckCacheMisses += preparedEntries.size();
        }

        // Every retry re-reads committed state inside its new transaction before deriving deltas.
        YAMS_TRY_UNWRAP(existingStates,
                        ContentBatchOps::precheckExistingState(
                            db, preparedEntries, hasFts5, phaseTimings, collectBatchContentTiming));
        YAMS_TRY_UNWRAP(pendingWrites, ContentBatchOps::upsertContentAndFts(
                                           db, preparedEntries, existingStates, hasFts5,
                                           phaseTimings, collectBatchContentTiming));
        YAMS_TRY(ContentBatchOps::updateSharedStatus(db, pendingWrites.statusUpdateIds,
                                                     pendingWrites.hasDuplicateStatusIds,
                                                     phaseTimings, collectBatchContentTiming));
        delta = std::move(pendingWrites.delta);

        const auto commitStart = std::chrono::steady_clock::now();
        YAMS_TRY(ContentBatchOps::commitTransaction(db));
        addElapsedUs(phaseTimings.commitUs, commitStart);
        committed = true;
        rollback.dismiss();
        addElapsedUs(phaseTimings.transactionUs, transactionStart);

        return delta;
    });

    addElapsedUs(phaseTimings.executeQueryUs, executeQueryStart);

    if (result) {
        const auto postResultStart = nowForBatchTiming();
        const auto& delta = result.value();
        ContentBatchOps::applyPostCommit(*this, delta, phaseTimings, collectBatchContentTiming);
        addElapsedUs(phaseTimings.postResultUs, postResultStart);
        YAMS_PLOT("metadata_repo::batch_content_newly_extracted",
                  static_cast<int64_t>(delta.newlyExtracted));
        YAMS_PLOT("metadata_repo::batch_content_newly_indexed",
                  static_cast<int64_t>(delta.newlyIndexed));
        YAMS_PLOT("metadata_repo::batch_content_prepare_us", phaseTimings.prepareInputUs);
        YAMS_PLOT("metadata_repo::batch_content_transaction_us", phaseTimings.transactionUs);
        YAMS_PLOT("metadata_repo::batch_content_precheck_us", phaseTimings.precheckUs);
        YAMS_PLOT("metadata_repo::batch_content_content_upsert_us", phaseTimings.contentUpsertUs);
        YAMS_PLOT("metadata_repo::batch_content_fts_upsert_us", phaseTimings.ftsUpsertUs);
        YAMS_PLOT("metadata_repo::batch_content_fts_upsert_max_us", phaseTimings.ftsUpsertMaxUs);
        YAMS_PLOT("metadata_repo::batch_content_fts_upsert_slow_count",
                  static_cast<int64_t>(phaseTimings.ftsUpsertSlowCount));
        YAMS_PLOT("metadata_repo::batch_content_fts_upsert_boosted_bytes",
                  static_cast<int64_t>(phaseTimings.ftsUpsertBoostedBytes));
        YAMS_PLOT("metadata_repo::batch_content_status_update_us", phaseTimings.statusUpdateUs);
        YAMS_PLOT("metadata_repo::batch_content_execute_query_us", phaseTimings.executeQueryUs);
        YAMS_PLOT("metadata_repo::batch_content_post_result_us", phaseTimings.postResultUs);
        YAMS_PLOT("metadata_repo::batch_content_invalidate_query_cache_us",
                  phaseTimings.invalidateQueryCacheUs);
        YAMS_PLOT("metadata_repo::batch_content_signal_corpus_stats_stale_us",
                  phaseTimings.signalCorpusStatsStaleUs);
        YAMS_PLOT("metadata_repo::batch_content_counter_update_us", phaseTimings.counterUpdateUs);
        YAMS_PLOT("metadata_repo::batch_content_note_fts_indexed_us",
                  phaseTimings.noteFtsIndexedUs);
        YAMS_PLOT("metadata_repo::batch_content_fts_precheck_cache_hits",
                  static_cast<int64_t>(phaseTimings.ftsPrecheckCacheHits));
        YAMS_PLOT("metadata_repo::batch_content_fts_precheck_cache_misses",
                  static_cast<int64_t>(phaseTimings.ftsPrecheckCacheMisses));
        YAMS_PLOT("metadata_repo::batch_content_corpus_stats_signals",
                  static_cast<int64_t>(phaseTimings.corpusStatsSignals));
        YAMS_PLOT("metadata_repo::batch_content_corpus_stats_redundant_signals",
                  static_cast<int64_t>(phaseTimings.corpusStatsRedundantSignals));
        if (traceBatchContent) {
            spdlog::info(
                "MetadataRepository::batchInsertContentAndIndex phases entries={} "
                "prepare_us={} transaction_us={} begin_us={} fts_detect_us={} "
                "stmt_prepare_us={} precheck_us={} content_upsert_us={} "
                "fts_upsert_us={} fts_upsert_max_us={} fts_upsert_slow_count={} "
                "fts_upsert_boosted_bytes={} status_update_us={} commit_us={} execute_query_us={} "
                "post_result_us={} invalidate_query_cache_us={} "
                "signal_corpus_stats_stale_us={} counter_update_us={} "
                "note_fts_indexed_us={} prechecks={} fts_precheck_cache_hits={} "
                "fts_precheck_cache_misses={} corpus_stats_signals={} "
                "corpus_stats_redundant_signals={} content_upserts={} fts_upserts={} "
                "status_updates={} stale_skipped={}",
                entries.size(), phaseTimings.prepareInputUs, phaseTimings.transactionUs,
                phaseTimings.beginUs, phaseTimings.detectFtsUs, phaseTimings.prepareStatementsUs,
                phaseTimings.precheckUs, phaseTimings.contentUpsertUs, phaseTimings.ftsUpsertUs,
                phaseTimings.ftsUpsertMaxUs, phaseTimings.ftsUpsertSlowCount,
                phaseTimings.ftsUpsertBoostedBytes, phaseTimings.statusUpdateUs,
                phaseTimings.commitUs, phaseTimings.executeQueryUs, phaseTimings.postResultUs,
                phaseTimings.invalidateQueryCacheUs, phaseTimings.signalCorpusStatsStaleUs,
                phaseTimings.counterUpdateUs, phaseTimings.noteFtsIndexedUs, phaseTimings.prechecks,
                phaseTimings.ftsPrecheckCacheHits, phaseTimings.ftsPrecheckCacheMisses,
                phaseTimings.corpusStatsSignals, phaseTimings.corpusStatsRedundantSignals,
                phaseTimings.contentUpserts, phaseTimings.ftsUpserts, phaseTimings.statusUpdates,
                phaseTimings.staleSkipped);
        }

        const auto cachedIndexed = cachedIndexedCount_.load(std::memory_order_relaxed);
        const auto cachedDocuments = cachedDocumentCount_.load(std::memory_order_relaxed);
        if (cachedIndexed > cachedDocuments) {
            spdlog::warn("MetadataRepository: batch counter drift docs={} indexed={} "
                         "delta_extracted={} delta_indexed={} entries={}",
                         cachedDocuments, cachedIndexed, delta.newlyExtracted, delta.newlyIndexed,
                         entries.size());
        }
        YAMS_DCHECK(
            cachedIndexed <= cachedDocuments,
            "metadata: indexed count must not exceed total document count after batch insert");
        YAMS_DCHECK(
            cachedExtractedCount_.load() <= cachedDocumentCount_.load(),
            "metadata: extracted count must not exceed total document count after batch insert");
    }
    if (!result) {
        return result.error();
    }
    return Result<void>();
}

namespace {

std::string buildPlaceholderList(size_t count) {
    std::string list;
    list.reserve(count * 2 + 2);
    list += '(';
    for (size_t i = 0; i < count; ++i) {
        if (i)
            list += ',';
        list += '?';
    }
    list += ')';
    return list;
}

Result<void> bindDocumentIdList(Statement& stmt, int startIndex, const std::vector<int64_t>& ids) {
    for (size_t i = 0; i < ids.size(); ++i) {
        if (auto bindResult = stmt.bind(static_cast<int>(i + startIndex), ids[i]); !bindResult) {
            return bindResult.error();
        }
    }
    return {};
}

} // namespace

Result<std::unordered_map<int64_t, DocumentContent>>
MetadataRepository::batchGetContent(const std::vector<int64_t>& documentIds) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, DocumentContent>{};
    }

    return executeReadQuery<std::unordered_map<int64_t, DocumentContent>>(
        [&](Database& db) -> Result<std::unordered_map<int64_t, DocumentContent>> {
            std::string sql = "SELECT document_id, content_text, content_length, "
                              "extraction_method, language, content_blob, content_encoding "
                              "FROM document_content WHERE document_id IN ";
            sql += buildPlaceholderList(documentIds.size());

            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }

            Statement stmt = std::move(stmtResult).value();

            if (auto bindResult = bindDocumentIdList(stmt, 1, documentIds); !bindResult) {
                return bindResult.error();
            }

            std::unordered_map<int64_t, DocumentContent> result;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }

                if (!stepResult.value()) {
                    break;
                }

                DocumentContent content;
                int64_t docId = stmt.getInt64(0);
                content.documentId = docId;
                std::string storedText = stmt.getString(1);
                content.contentLength = stmt.getInt64(2);
                content.extractionMethod = stmt.getString(3);
                content.language = stmt.getString(4);
                const int encoding = stmt.getInt(6);
                if (encoding != repository::kContentEncodingPlain) {
                    const auto blob = stmt.getBlob(5);
                    YAMS_TRY_UNWRAP(
                        decoded, repository::decodeContentFromStorage(storedText, blob, encoding));
                    content.contentText = std::move(decoded);
                } else {
                    content.contentText = std::move(storedText);
                }
                result[docId] = std::move(content);
            }

            return result;
        });
}

Result<std::unordered_map<int64_t, std::string>>
MetadataRepository::batchGetContentPreview(const std::vector<int64_t>& documentIds, int maxChars,
                                           int maxDocs) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, std::string>{};
    }

    const int effectiveMaxChars = std::max(1, maxChars);
    (void)maxDocs;
    const std::vector<int64_t>& effectiveIds = documentIds;
    // Every valid UTF-8 code point is at most 4 bytes, so <= kContentInlinePreviewBytes / 4 chars
    // is guaranteed to fit inside the inline preview without ever touching content_blob.
    const bool useInlinePreviewFastPath =
        static_cast<std::size_t>(effectiveMaxChars) <= (repository::kContentInlinePreviewBytes / 4);

    return executeReadQuery<std::unordered_map<int64_t, std::string>>(
        [&](Database& db) -> Result<std::unordered_map<int64_t, std::string>> {
            if (useInlinePreviewFastPath) {
                std::string sql = "SELECT document_id, substr(content_text, 1, ?) "
                                  "FROM document_content WHERE document_id IN ";
                sql += buildPlaceholderList(effectiveIds.size());

                auto stmtResult = db.prepare(sql);
                if (!stmtResult) {
                    return stmtResult.error();
                }

                Statement stmt = std::move(stmtResult).value();

                if (auto bindResult = stmt.bind(1, effectiveMaxChars); !bindResult) {
                    return bindResult.error();
                }

                if (auto bindResult = bindDocumentIdList(stmt, 2, effectiveIds); !bindResult) {
                    return bindResult.error();
                }

                std::unordered_map<int64_t, std::string> result;

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult) {
                        return stepResult.error();
                    }

                    if (!stepResult.value()) {
                        break;
                    }

                    int64_t docId = stmt.getInt64(0);
                    result[docId] = stmt.getString(1);
                }

                return result;
            }

            std::string sql = "SELECT document_id, substr(content_text, 1, ?), "
                              "CASE WHEN content_encoding != 0 AND length(content_text) < ? "
                              "     THEN content_blob ELSE NULL END, "
                              "content_encoding "
                              "FROM document_content WHERE document_id IN ";
            sql += buildPlaceholderList(effectiveIds.size());

            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }

            Statement stmt = std::move(stmtResult).value();
            if (auto bindResult = stmt.bind(1, effectiveMaxChars); !bindResult) {
                return bindResult.error();
            }
            if (auto bindResult = stmt.bind(2, effectiveMaxChars); !bindResult) {
                return bindResult.error();
            }
            if (auto bindResult = bindDocumentIdList(stmt, 3, effectiveIds); !bindResult) {
                return bindResult.error();
            }

            std::unordered_map<int64_t, std::string> result;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }

                const int64_t docId = stmt.getInt64(0);
                std::string preview = stmt.getString(1);
                const int encoding = stmt.getInt(3);
                if (encoding != repository::kContentEncodingPlain && !stmt.isNull(2)) {
                    const auto blob = stmt.getBlob(2);
                    YAMS_TRY_UNWRAP(decoded,
                                    repository::decodeContentFromStorage(preview, blob, encoding));
                    preview = std::string(repository::truncateUtf8Chars(
                        decoded, static_cast<std::size_t>(effectiveMaxChars)));
                }
                result[docId] = std::move(preview);
            }

            return result;
        });
}

Result<MetadataRepository::ListHydrationBatch> MetadataRepository::hydrateListDocumentsBatch(
    const std::vector<std::pair<std::string, int64_t>>& items,
    const ListHydrationOptions& options) {
    ListHydrationBatch out;
    if (items.empty() || (!options.includeMetadata && !options.includeSnippets)) {
        return out;
    }
    if (options.includeMetadata) {
        out.pathMetadata.resize(items.size());
    }

    return executeReadQuery<ListHydrationBatch>([&](Database& db) -> Result<ListHydrationBatch> {
        // Step 1: Hydrate per-path metadata from document_path_heads via prepareCached,
        // collecting only missing (legacy/historical) document IDs for metadata-table fallback.
        if (options.includeMetadata) {
            std::vector<int64_t> missingDocIds;
            if (hasDocumentPaths_) {
                static constexpr const char* kPathMetaSql =
                    "SELECT metadata_json FROM document_path_heads "
                    "WHERE file_path = ? AND document_id = ? AND deleted = 0";
                auto pathStmtRes = db.prepareCached(kPathMetaSql);
                if (!pathStmtRes) {
                    out.pathMetadataFailed = true;
                } else {
                    auto& statement = *pathStmtRes.value();
                    for (std::size_t i = 0; i < items.size(); ++i) {
                        const auto& [path, documentId] = items[i];
                        if (!statement.reset() || !statement.clearBindings() ||
                            !statement.bindAll(path, documentId)) {
                            out.pathMetadataFailed = true;
                            break;
                        }
                        auto rowRes = statement.step();
                        if (!rowRes) {
                            out.pathMetadataFailed = true;
                            break;
                        }
                        bool row = rowRes.value();
                        if (!row) {
                            const auto normalized = normalizeStoredPath(path);
                            if (normalized != path) {
                                if (!statement.reset() || !statement.clearBindings() ||
                                    !statement.bindAll(normalized, documentId)) {
                                    out.pathMetadataFailed = true;
                                    break;
                                }
                                auto retryRes = statement.step();
                                if (!retryRes) {
                                    out.pathMetadataFailed = true;
                                    break;
                                }
                                row = retryRes.value();
                            }
                        }
                        if (!row) {
                            missingDocIds.push_back(documentId);
                            continue;
                        }
                        const std::string rawJson = statement.getString(0);
                        // Fast path: when caller only wants tags (showTags && !showMetadata) and
                        // metadata_json contains no tag key, skip nlohmann::json::parse completely.
                        if (options.tagsOnly && rawJson.find("\"tag") == std::string::npos) {
                            out.pathMetadata[i] = std::unordered_map<std::string, MetadataValue>{};
                            continue;
                        }
                        const auto values = nlohmann::json::parse(rawJson, nullptr, false);
                        if (!values.is_object()) {
                            out.pathMetadataFailed = true;
                            break;
                        }
                        std::unordered_map<std::string, MetadataValue> parsed;
                        bool valid = true;
                        if (options.tagsOnly) {
                            for (const auto& [key, value] : values.items()) {
                                if (!value.is_string()) {
                                    valid = false;
                                    break;
                                }
                                if (key == "tag" || key.rfind("tag:", 0) == 0) {
                                    parsed.emplace(key, MetadataValue(value.get<std::string>()));
                                }
                            }
                        } else {
                            parsed.reserve(values.size());
                            for (const auto& [key, value] : values.items()) {
                                if (!value.is_string()) {
                                    valid = false;
                                    break;
                                }
                                parsed.emplace(key, MetadataValue(value.get<std::string>()));
                            }
                        }
                        if (!valid) {
                            out.pathMetadataFailed = true;
                            break;
                        }
                        out.pathMetadata[i] = std::move(parsed);
                    }
                }
            } else {
                missingDocIds.reserve(items.size());
                for (const auto& [path, documentId] : items) {
                    (void)path;
                    missingDocIds.push_back(documentId);
                }
            }

            // Step 2: Query metadata table ONLY for rows without an active path-head row.
            if (!out.pathMetadataFailed && !missingDocIds.empty()) {
                std::sort(missingDocIds.begin(), missingDocIds.end());
                missingDocIds.erase(std::unique(missingDocIds.begin(), missingDocIds.end()),
                                    missingDocIds.end());
                static constexpr const char* kFallbackMetaSql =
                    "SELECT key, value, value_type FROM metadata "
                    "INDEXED BY idx_metadata_doc_key "
                    "WHERE document_id = ? "
                    "AND key NOT GLOB 'snapshot_id:*' "
                    "AND key NOT GLOB 'snapshot_time:*'";
                static constexpr const char* kFallbackMetaUnhintedSql =
                    "SELECT key, value, value_type FROM metadata "
                    "WHERE document_id = ? "
                    "AND key NOT GLOB 'snapshot_id:*' "
                    "AND key NOT GLOB 'snapshot_time:*'";
                auto metaStmtRes = db.prepareCached(kFallbackMetaSql);
                if (!metaStmtRes) {
                    metaStmtRes = db.prepareCached(kFallbackMetaUnhintedSql);
                }
                if (!metaStmtRes) {
                    out.pathMetadataFailed = true;
                } else {
                    auto& metaStmt = *metaStmtRes.value();
                    for (int64_t docId : missingDocIds) {
                        if (!metaStmt.reset() || !metaStmt.clearBindings() ||
                            !metaStmt.bind(1, docId)) {
                            out.pathMetadataFailed = true;
                            break;
                        }
                        auto& docMap = out.fallbackMetadata[docId];
                        while (true) {
                            auto stepRes = metaStmt.step();
                            if (!stepRes) {
                                out.pathMetadataFailed = true;
                                break;
                            }
                            if (!stepRes.value()) {
                                break;
                            }
                            std::string key = metaStmt.getString(0);
                            std::string val = metaStmt.getString(1);
                            std::string typeStr = metaStmt.getString(2);
                            MetadataValue mv(val);
                            if (typeStr == "integer") {
                                try {
                                    mv = MetadataValue(static_cast<int64_t>(std::stoll(val)));
                                } catch (...) {
                                }
                            } else if (typeStr == "real") {
                                try {
                                    mv = MetadataValue(std::stod(val));
                                } catch (...) {
                                }
                            } else if (typeStr == "boolean") {
                                mv = MetadataValue(val == "true" || val == "1");
                            }
                            docMap.emplace(std::move(key), std::move(mv));
                        }
                    }
                }
            }
        }

        // Step 3: Hydrate content previews via prepareCached on the same read connection.
        if (options.includeSnippets) {
            const int effectiveMaxChars = std::max(1, options.previewMaxChars);
            const bool useInlineFastPath = static_cast<std::size_t>(effectiveMaxChars) <=
                                           (repository::kContentInlinePreviewBytes / 4);
            std::vector<int64_t> uniqueIds;
            uniqueIds.reserve(items.size());
            for (const auto& [path, documentId] : items) {
                (void)path;
                uniqueIds.push_back(documentId);
            }
            std::sort(uniqueIds.begin(), uniqueIds.end());
            uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());

            if (useInlineFastPath) {
                static constexpr const char* kInlinePreviewSql =
                    "SELECT substr(content_text, 1, ?) FROM document_content "
                    "WHERE document_id = ?";
                auto stmtRes = db.prepareCached(kInlinePreviewSql);
                if (!stmtRes) {
                    out.snippetFetchFailed = true;
                } else {
                    auto& stmt = *stmtRes.value();
                    out.contentPreviews.reserve(uniqueIds.size());
                    for (int64_t docId : uniqueIds) {
                        if (!stmt.reset() || !stmt.clearBindings() ||
                            !stmt.bind(1, effectiveMaxChars) || !stmt.bind(2, docId)) {
                            out.snippetFetchFailed = true;
                            break;
                        }
                        auto stepRes = stmt.step();
                        if (!stepRes) {
                            out.snippetFetchFailed = true;
                            break;
                        }
                        if (stepRes.value()) {
                            out.contentPreviews.emplace(docId, stmt.getString(0));
                        }
                    }
                }
            } else {
                static constexpr const char* kFullPreviewSql =
                    "SELECT substr(content_text, 1, ?), "
                    "CASE WHEN content_encoding != 0 AND length(content_text) < ? "
                    "     THEN content_blob ELSE NULL END, "
                    "content_encoding "
                    "FROM document_content WHERE document_id = ?";
                auto stmtRes = db.prepareCached(kFullPreviewSql);
                if (!stmtRes) {
                    out.snippetFetchFailed = true;
                } else {
                    auto& stmt = *stmtRes.value();
                    out.contentPreviews.reserve(uniqueIds.size());
                    for (int64_t docId : uniqueIds) {
                        if (!stmt.reset() || !stmt.clearBindings() ||
                            !stmt.bind(1, effectiveMaxChars) || !stmt.bind(2, effectiveMaxChars) ||
                            !stmt.bind(3, docId)) {
                            out.snippetFetchFailed = true;
                            break;
                        }
                        auto stepRes = stmt.step();
                        if (!stepRes) {
                            out.snippetFetchFailed = true;
                            break;
                        }
                        if (!stepRes.value()) {
                            continue;
                        }
                        std::string preview = stmt.getString(0);
                        const int encoding = stmt.getInt(2);
                        if (encoding != repository::kContentEncodingPlain && !stmt.isNull(1)) {
                            const auto blob = stmt.getBlob(1);
                            auto decoded =
                                repository::decodeContentFromStorage(preview, blob, encoding);
                            if (!decoded) {
                                out.snippetFetchFailed = true;
                                break;
                            }
                            preview = std::string(repository::truncateUtf8Chars(
                                decoded.value(), static_cast<std::size_t>(effectiveMaxChars)));
                        }
                        out.contentPreviews.emplace(docId, std::move(preview));
                    }
                }
            }
        }
        return out;
    });
}

Result<std::unordered_map<std::string, double>>
MetadataRepository::bm25ForDocuments(const std::vector<std::string>& terms,
                                     const std::vector<std::string>& documentHashes) {
    std::string match;
    for (const auto& term : terms) {
        if (term.empty()) {
            continue;
        }
        if (!match.empty()) {
            match += " OR ";
        }
        match.push_back('"');
        for (char c : term) {
            if (c == '"') {
                match.push_back('"');
            }
            match.push_back(c);
        }
        match.push_back('"');
    }
    if (match.empty() || documentHashes.empty()) {
        return std::unordered_map<std::string, double>{};
    }

    return executeReadQuery<std::unordered_map<std::string, double>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, double>> {
            // rowid IN keeps FTS5 scoring to the given documents.
            std::string sql =
                "SELECT d.sha256_hash, bm25(documents_fts, 1.0, 10.0) FROM documents_fts "
                "JOIN documents d ON d.id = documents_fts.rowid "
                "WHERE documents_fts MATCH ? AND documents_fts.rowid IN "
                "(SELECT id FROM documents WHERE sha256_hash IN ";
            sql += buildPlaceholderList(documentHashes.size());
            sql += ")";

            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }
            Statement stmt = std::move(stmtResult).value();
            if (auto bindResult = stmt.bind(1, match); !bindResult) {
                return bindResult.error();
            }
            int index = 2;
            for (const auto& hash : documentHashes) {
                if (auto bindResult = stmt.bind(index++, hash); !bindResult) {
                    return bindResult.error();
                }
            }

            std::unordered_map<std::string, double> result;
            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }
                result[stmt.getString(0)] = -stmt.getDouble(1);
            }
            return result;
        });
}

Result<std::unordered_map<std::string, std::pair<DocumentInfo, std::string>>>
MetadataRepository::batchGetDocumentsWithContentPreview(const std::vector<std::string>& hashes,
                                                        int maxPreviewChars) {
    if (hashes.empty()) {
        return std::unordered_map<std::string, std::pair<DocumentInfo, std::string>>{};
    }

    const int effectiveMaxChars = std::max(1, maxPreviewChars);
    const bool useInlinePreviewFastPath =
        static_cast<std::size_t>(effectiveMaxChars) <= (repository::kContentInlinePreviewBytes / 4);

    return executeReadQuery<std::unordered_map<std::string, std::pair<DocumentInfo, std::string>>>(
        [&](Database& db)
            -> Result<std::unordered_map<std::string, std::pair<DocumentInfo, std::string>>> {
            std::string sql =
                "SELECT d.id, d.file_path, d.file_name, d.file_extension, d.file_size, "
                "d.sha256_hash, d.mime_type, d.created_time, d.modified_time, d.indexed_time, "
                "d.content_extracted, d.extraction_status, d.extraction_error, ";
            if (useInlinePreviewFastPath) {
                sql += "COALESCE(substr(dc.content_text, 1, ?), '') ";
            } else {
                sql += "COALESCE(substr(dc.content_text, 1, ?), ''), "
                       "CASE WHEN COALESCE(dc.content_encoding, 0) != 0 "
                       "          AND length(COALESCE(dc.content_text, '')) < ? "
                       "     THEN dc.content_blob ELSE NULL END, "
                       "COALESCE(dc.content_encoding, 0) ";
            }
            sql += "FROM documents d "
                   "LEFT JOIN document_content dc ON dc.document_id = d.id "
                   "WHERE d.sha256_hash IN ";
            sql += buildPlaceholderList(hashes.size());

            auto stmtResult = db.prepare(sql);
            if (!stmtResult) {
                return stmtResult.error();
            }

            Statement stmt = std::move(stmtResult).value();

            if (auto bindResult = stmt.bind(1, effectiveMaxChars); !bindResult) {
                return bindResult.error();
            }
            int bindOffset = 2;
            if (!useInlinePreviewFastPath) {
                if (auto bindResult = stmt.bind(2, effectiveMaxChars); !bindResult) {
                    return bindResult.error();
                }
                bindOffset = 3;
            }
            for (size_t i = 0; i < hashes.size(); ++i) {
                if (auto bindResult = stmt.bind(static_cast<int>(i) + bindOffset, hashes[i]);
                    !bindResult) {
                    return bindResult.error();
                }
            }

            std::unordered_map<std::string, std::pair<DocumentInfo, std::string>> result;

            while (true) {
                auto stepResult = stmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value()) {
                    break;
                }

                DocumentInfo info;
                info.id = stmt.getInt64(0);
                info.filePath = stmt.getString(1);
                info.fileName = stmt.getString(2);
                info.fileExtension = stmt.getString(3);
                info.fileSize = stmt.getInt64(4);
                info.sha256Hash = stmt.getString(5);
                info.mimeType = stmt.getString(6);
                info.setCreatedTime(stmt.getInt64(7));
                info.setModifiedTime(stmt.getInt64(8));
                info.setIndexedTime(stmt.getInt64(9));
                info.contentExtracted = stmt.getInt(10) != 0;
                info.extractionStatus = ExtractionStatusUtils::fromString(stmt.getString(11));
                info.extractionError = stmt.getString(12);

                std::string preview = stmt.getString(13);
                if (!useInlinePreviewFastPath) {
                    const int encoding = stmt.getInt(15);
                    if (encoding != repository::kContentEncodingPlain && !stmt.isNull(14)) {
                        const auto blob = stmt.getBlob(14);
                        YAMS_TRY_UNWRAP(
                            decoded, repository::decodeContentFromStorage(preview, blob, encoding));
                        preview = std::string(repository::truncateUtf8Chars(
                            decoded, static_cast<std::size_t>(effectiveMaxChars)));
                    }
                }
                std::string hashKey = info.sha256Hash;
                result[hashKey] = std::make_pair(std::move(info), std::move(preview));
            }

            return result;
        });
}

Result<std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>>>
MetadataRepository::batchGetDocumentsWithContentPreviewByIds(
    const std::vector<int64_t>& documentIds, int maxPreviewChars) {
    if (documentIds.empty()) {
        return std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>>{};
    }

    const int effectiveMaxChars = std::max(1, maxPreviewChars);
    const bool useInlinePreviewFastPath =
        static_cast<std::size_t>(effectiveMaxChars) <= (repository::kContentInlinePreviewBytes / 4);
    constexpr size_t kChunkSize = 500; // Well below SQLite's 999 bind-parameter limit.

    return executeReadQuery<std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>>>(
        [&](Database& db)
            -> Result<std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>>> {
            std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>> result;
            result.reserve(documentIds.size());

            for (size_t offset = 0; offset < documentIds.size(); offset += kChunkSize) {
                const size_t count = std::min(kChunkSize, documentIds.size() - offset);
                std::string sql =
                    "SELECT d.id, d.file_path, d.file_name, d.file_extension, d.file_size, "
                    "d.sha256_hash, d.mime_type, d.created_time, d.modified_time, d.indexed_time, "
                    "d.content_extracted, d.extraction_status, d.extraction_error, ";
                if (useInlinePreviewFastPath) {
                    sql += "COALESCE(substr(dc.content_text, 1, ?), '') ";
                } else {
                    sql += "COALESCE(substr(dc.content_text, 1, ?), ''), "
                           "CASE WHEN COALESCE(dc.content_encoding, 0) != 0 "
                           "          AND length(COALESCE(dc.content_text, '')) < ? "
                           "     THEN dc.content_blob ELSE NULL END, "
                           "COALESCE(dc.content_encoding, 0) ";
                }
                sql += "FROM documents d "
                       "LEFT JOIN document_content dc ON dc.document_id = d.id "
                       "WHERE d.id IN ";
                sql += buildPlaceholderList(count);

                auto stmtResult = db.prepare(sql);
                if (!stmtResult) {
                    return stmtResult.error();
                }

                Statement stmt = std::move(stmtResult).value();
                if (auto bindResult = stmt.bind(1, effectiveMaxChars); !bindResult) {
                    return bindResult.error();
                }
                int bindOffset = 2;
                if (!useInlinePreviewFastPath) {
                    if (auto bindResult = stmt.bind(2, effectiveMaxChars); !bindResult) {
                        return bindResult.error();
                    }
                    bindOffset = 3;
                }
                for (size_t i = 0; i < count; ++i) {
                    if (auto bindResult =
                            stmt.bind(static_cast<int>(i) + bindOffset, documentIds[offset + i]);
                        !bindResult) {
                        return bindResult.error();
                    }
                }

                while (true) {
                    auto stepResult = stmt.step();
                    if (!stepResult) {
                        return stepResult.error();
                    }
                    if (!stepResult.value()) {
                        break;
                    }

                    DocumentInfo info;
                    info.id = stmt.getInt64(0);
                    info.filePath = stmt.getString(1);
                    info.fileName = stmt.getString(2);
                    info.fileExtension = stmt.getString(3);
                    info.fileSize = stmt.getInt64(4);
                    info.sha256Hash = stmt.getString(5);
                    info.mimeType = stmt.getString(6);
                    info.setCreatedTime(stmt.getInt64(7));
                    info.setModifiedTime(stmt.getInt64(8));
                    info.setIndexedTime(stmt.getInt64(9));
                    info.contentExtracted = stmt.getInt(10) != 0;
                    info.extractionStatus = ExtractionStatusUtils::fromString(stmt.getString(11));
                    info.extractionError = stmt.getString(12);

                    std::string preview = stmt.getString(13);
                    if (!useInlinePreviewFastPath) {
                        const int encoding = stmt.getInt(15);
                        if (encoding != repository::kContentEncodingPlain && !stmt.isNull(14)) {
                            const auto blob = stmt.getBlob(14);
                            YAMS_TRY_UNWRAP(decoded, repository::decodeContentFromStorage(
                                                         preview, blob, encoding));
                            preview = std::string(repository::truncateUtf8Chars(
                                decoded, static_cast<std::size_t>(effectiveMaxChars)));
                        }
                    }
                    const int64_t idKey = info.id;
                    result[idKey] = std::make_pair(std::move(info), std::move(preview));
                }
            }

            return result;
        });
}

Result<MetadataRepository::ContentCompressionStats>
MetadataRepository::compressUncompressedContent(std::size_t batchSize,
                                                const std::function<bool()>& cancelRequested) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::compressUncompressedContent");
    const std::size_t effectiveBatchSize = std::max<std::size_t>(1, batchSize);
    ContentCompressionStats stats;

    struct RowCandidate {
        int64_t documentId{0};
        std::string contentText;
    };

    struct EncodedUpdate {
        int64_t documentId{0};
        std::string originalContentText;
        std::uint64_t rawBytes{0};
        repository::EncodedContent encoded;
    };

    struct BatchDelta {
        std::size_t rowsCompressed{0};
        std::uint64_t bytesBefore{0};
        std::uint64_t bytesAfter{0};
    };

    int64_t lastDocId = std::numeric_limits<int64_t>::min();
    while (true) {
        if (cancelRequested && cancelRequested()) {
            stats.cancelled = true;
            break;
        }

        auto batchRes = executeReadQuery<std::vector<RowCandidate>>(
            [&](Database& db) -> Result<std::vector<RowCandidate>> {
                YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                    SELECT document_id, content_text
                    FROM document_content
                    WHERE document_id > ?
                      AND content_encoding = 0
                      AND length(CAST(content_text AS BLOB)) > ?
                    ORDER BY document_id
                    LIMIT ?
                )"));
                YAMS_TRY(stmt->bind(1, lastDocId));
                YAMS_TRY(
                    stmt->bind(2, static_cast<int64_t>(repository::kContentInlinePreviewBytes)));
                YAMS_TRY(stmt->bind(3, static_cast<int64_t>(effectiveBatchSize)));

                std::vector<RowCandidate> rows;
                rows.reserve(effectiveBatchSize);
                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, stmt->step());
                    if (!hasRow) {
                        break;
                    }
                    RowCandidate row;
                    row.documentId = stmt->getInt64(0);
                    row.contentText = stmt->getString(1);
                    rows.push_back(std::move(row));
                }
                return rows;
            });
        if (!batchRes) {
            return batchRes.error();
        }
        auto& rows = batchRes.value();
        if (rows.empty()) {
            break;
        }

        lastDocId = rows.back().documentId;
        stats.rowsScanned += rows.size();

        std::vector<EncodedUpdate> updates;
        updates.reserve(rows.size());
        for (auto& row : rows) {
            if (cancelRequested && cancelRequested()) {
                stats.cancelled = true;
                break;
            }
            auto encoded = repository::encodeContentForStorage(row.contentText);
            if (encoded.encoding == repository::kContentEncodingZstd) {
                EncodedUpdate upd;
                upd.documentId = row.documentId;
                upd.rawBytes = static_cast<std::uint64_t>(row.contentText.size());
                upd.originalContentText = std::move(row.contentText);
                upd.encoded = std::move(encoded);
                updates.push_back(std::move(upd));
            }
        }

        if (!updates.empty()) {
            auto writeRes = executeWriteQuery<BatchDelta>([&](Database& db) -> Result<BatchDelta> {
                YAMS_TRY(beginTransaction(db));
                bool committed = false;
                auto rollback = scope_exit([&] {
                    if (!committed) {
                        rollbackIgnoringErrors(db);
                    }
                });

                YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                    UPDATE document_content
                    SET content_text = ?,
                        content_blob = ?,
                        content_encoding = 1
                    WHERE document_id = ?
                      AND content_encoding = 0
                      AND content_text IS ?
                )"));

                BatchDelta delta;
                for (const auto& upd : updates) {
                    YAMS_TRY(stmt->reset());
                    YAMS_TRY(stmt->clearBindings());
                    YAMS_TRY(stmt->bind(1, upd.encoded.contentText));
                    YAMS_TRY(stmt->bind(2, std::span<const std::byte>(upd.encoded.contentBlob)));
                    YAMS_TRY(stmt->bind(3, upd.documentId));
                    YAMS_TRY(stmt->bind(4, upd.originalContentText));
                    YAMS_TRY(stmt->execute());
                    if (db.changes() > 0) {
                        ++delta.rowsCompressed;
                        delta.bytesBefore += upd.rawBytes;
                        delta.bytesAfter += static_cast<std::uint64_t>(
                            upd.encoded.contentText.size() + upd.encoded.contentBlob.size());
                    }
                }

                YAMS_TRY(ContentBatchOps::commitTransaction(db));
                committed = true;
                rollback.dismiss();
                return delta;
            });
            if (!writeRes) {
                return writeRes.error();
            }
            stats.rowsCompressed += writeRes.value().rowsCompressed;
            stats.bytesBefore += writeRes.value().bytesBefore;
            stats.bytesAfter += writeRes.value().bytesAfter;
        }

        if (stats.cancelled || rows.size() < effectiveBatchSize) {
            break;
        }
    }

    return stats;
}

} // namespace yams::metadata
