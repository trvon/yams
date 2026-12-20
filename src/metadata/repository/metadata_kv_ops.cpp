// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <atomic>
#include <chrono>
#include <cstdint>
#include <span>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/profiling.h>

#include "crud_ops.hpp"
#include "document_paths.h"
#include "metadata_write_helpers.hpp"
#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransactionWithRetry;
using repository::commitOrRollback;
using repository::MetadataTagDelta;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

namespace {
constexpr std::size_t kMaxMetadataBatchQueryIds = 900;

void applyMetadataTagDelta(std::atomic<uint64_t>& cachedTagCount,
                           std::atomic<uint64_t>& cachedDocsWithTags,
                           const std::atomic<uint64_t>& cachedDocumentCount,
                           const MetadataTagDelta& delta) {
    if (delta.tagCountDelta > 0) {
        cachedTagCount.fetch_add(static_cast<uint64_t>(delta.tagCountDelta),
                                 std::memory_order_relaxed);
    } else if (delta.tagCountDelta < 0) {
        core::saturating_sub(cachedTagCount, static_cast<uint64_t>(-delta.tagCountDelta));
    }

    if (delta.docsWithTagsDelta > 0) {
        cachedDocsWithTags.fetch_add(static_cast<uint64_t>(delta.docsWithTagsDelta),
                                     std::memory_order_relaxed);
    } else if (delta.docsWithTagsDelta < 0) {
        core::saturating_sub(cachedDocsWithTags, static_cast<uint64_t>(-delta.docsWithTagsDelta));
    }

    const auto docsWithTags = cachedDocsWithTags.load(std::memory_order_relaxed);
    const auto docCount = cachedDocumentCount.load(std::memory_order_relaxed);
    const auto tagCount = cachedTagCount.load(std::memory_order_relaxed);
    YAMS_DCHECK(docsWithTags <= docCount,
                "metadata tag counter invariant violated: docsWithTags <= docCount");
    YAMS_DCHECK(tagCount >= docsWithTags,
                "metadata tag counter invariant violated: tagCount >= docsWithTags");
}
} // namespace

Result<bool> MetadataRepository::completeKnowledgeGraphEnrichment(int64_t documentId,
                                                                  const std::string& token) {
    if (token.empty())
        return false;
    auto result = executeWriteQuery<bool>([&](Database& db) -> Result<bool> {
        YAMS_TRY_UNWRAP(stmt,
                        db.prepareCached("UPDATE metadata SET value = ? WHERE document_id = ? "
                                         "AND key = 'yams:kg_enrichment' AND value = ?"));
        YAMS_TRY(stmt->bind(1, "complete:" + token));
        YAMS_TRY(stmt->bind(2, documentId));
        YAMS_TRY(stmt->bind(3, "pending:" + token));
        YAMS_TRY(stmt->execute());
        return db.changes() == 1;
    });
    if (result && result.value()) {
        bumpChangeSequence(1);
    }
    return result;
}

Result<size_t> MetadataRepository::completeKnowledgeGraphEnrichmentBatch(
    std::span<const std::pair<int64_t, std::string>> items) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::completeKnowledgeGraphEnrichmentBatch");
    if (items.empty()) {
        return size_t{0};
    }
    auto result = executeWriteQuery<size_t>([&](Database& db) -> Result<size_t> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });
        YAMS_TRY_UNWRAP(stmt,
                        db.prepareCached("UPDATE metadata SET value = ? WHERE document_id = ? "
                                         "AND key = 'yams:kg_enrichment' AND value = ?"));
        size_t updated = 0;
        for (const auto& [documentId, token] : items) {
            if (token.empty()) {
                continue;
            }
            stmt->reset();
            stmt->clearBindings();
            YAMS_TRY(stmt->bind(1, "complete:" + token));
            YAMS_TRY(stmt->bind(2, documentId));
            YAMS_TRY(stmt->bind(3, "pending:" + token));
            YAMS_TRY(stmt->execute());
            if (db.changes() == 1) {
                ++updated;
            }
        }
        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return updated;
    });
    if (result && result.value() > 0) {
        bumpChangeSequence(1);
    }
    return result;
}

// Metadata operations
Result<void> MetadataRepository::setMetadata(int64_t documentId, const std::string& key,
                                             const MetadataValue& value) {
    std::vector<repository::MetadataWriteEntry> entries;
    entries.emplace_back(documentId, key, value);
    const auto pendingTagKeysByDoc = repository::collectPendingTagKeysByDoc(entries);

    auto result = executeQuery<MetadataTagDelta>([&](Database& db) -> Result<MetadataTagDelta> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        YAMS_TRY_UNWRAP(
            delta, repository::upsertMetadataWritesWithTagDelta(db, entries, pendingTagKeysByDoc));
        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return delta;
    });

    if (!result) {
        return result.error();
    }

    signalCorpusStatsStale();
    noteMetadataKeyWritten(key);
    applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                          result.value());
    bumpChangeSequence(1);
    return {};
}

Result<void> MetadataRepository::setMetadataBatch(
    const std::vector<std::tuple<int64_t, std::string, MetadataValue>>& entries) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::setMetadataBatch");
    YAMS_PLOT("metadata_repo::set_metadata_batch_entries", static_cast<int64_t>(entries.size()));
    if (entries.empty()) {
        return Result<void>();
    }

    const bool traceMetadataBatch = metadata_trace_enabled();
    const auto overallStart = std::chrono::steady_clock::now();
    auto phaseStart = overallStart;
    const auto dedupedEntries = repository::deduplicateMetadataWrites(entries);
    const auto dedupUs = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - phaseStart)
                             .count();
    phaseStart = std::chrono::steady_clock::now();
    for (const auto& entry : dedupedEntries) {
        noteMetadataKeyWritten(std::get<1>(entry));
    }
    const auto pendingTagKeysByDoc = repository::collectPendingTagKeysByDoc(dedupedEntries);
    const auto collectTagsUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - phaseStart)
                                   .count();

    int64_t beginUs = 0;
    int64_t upsertUs = 0;
    int64_t commitUs = 0;
    const auto executeStart = std::chrono::steady_clock::now();
    auto result = executeQuery<MetadataTagDelta>([&](Database& db) -> Result<MetadataTagDelta> {
        auto txnPhaseStart = std::chrono::steady_clock::now();
        YAMS_TRY(repository::beginTransaction(db));
        beginUs = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - txnPhaseStart)
                      .count();
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                repository::rollbackIgnoringErrors(db);
            }
        });

        txnPhaseStart = std::chrono::steady_clock::now();
        YAMS_TRY_UNWRAP(delta, repository::upsertMetadataWritesWithTagDelta(db, dedupedEntries,
                                                                            pendingTagKeysByDoc));
        upsertUs = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - txnPhaseStart)
                       .count();
        txnPhaseStart = std::chrono::steady_clock::now();
        YAMS_TRY(repository::commitOrRollback(db));
        commitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - txnPhaseStart)
                       .count();
        committed = true;
        return delta;
    });
    const auto executeUs = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - executeStart)
                               .count();

    if (!result) {
        return result.error();
    }

    signalCorpusStatsStale();
    applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                          result.value());
    bumpChangeSequence(dedupedEntries.size());
    if (traceMetadataBatch) {
        const auto totalUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - overallStart)
                                 .count();
        spdlog::info("MetadataRepository::setMetadataBatch phases entries={} deduped={} tags={} "
                     "dedup_us={} collect_tags_us={} execute_us={} begin_us={} upsert_us={} "
                     "commit_us={} total_us={}",
                     entries.size(), dedupedEntries.size(), pendingTagKeysByDoc.size(), dedupUs,
                     collectTagsUs, executeUs, beginUs, upsertUs, commitUs, totalUs);
    }
    return {};
}

Result<void> MetadataRepository::setMetadataBatchCas(
    int64_t documentId, const std::vector<std::pair<std::string, MetadataValue>>& updates,
    const std::vector<std::pair<std::string, std::string>>& expectMetadata) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::setMetadataBatchCas");

    std::vector<repository::MetadataWriteEntry> entries;
    entries.reserve(updates.size());
    for (const auto& [key, value] : updates) {
        entries.emplace_back(documentId, key, value);
    }
    const auto dedupedEntries = repository::deduplicateMetadataWrites(entries);
    for (const auto& entry : dedupedEntries) {
        noteMetadataKeyWritten(std::get<1>(entry));
    }
    const auto pendingTagKeysByDoc = repository::collectPendingTagKeysByDoc(dedupedEntries);

    for (const auto& [entryDocId, key, val] : dedupedEntries) {
        (void)entryDocId;
        (void)val;
        if (isReservedMetadataKey(key)) {
            return Error{ErrorCode::PermissionDenied, "Metadata key '" + key + "' uses reserved '" +
                                                          std::string(kReservedMetadataPrefix) +
                                                          "' namespace"};
        }
    }

    auto result = executeQuery<MetadataTagDelta>([&](Database& db) -> Result<MetadataTagDelta> {
        YAMS_TRY(repository::beginTransaction(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                repository::rollbackIgnoringErrors(db);
            }
        });

        // Enforce immutability and locked metadata keys on active (non-expired) documents
        // atomically inside the write transaction.
        bool docExpired = false;
        if (hasExpiresAt_) {
            const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
            const char* expSql = hasDocumentPaths_
                                     ? "SELECT expires_at FROM main.documents WHERE id = ? LIMIT 1"
                                     : "SELECT expires_at FROM documents WHERE id = ? LIMIT 1";
            YAMS_TRY_UNWRAP(expStmt, db.prepareCached(expSql));
            YAMS_TRY(expStmt->reset());
            YAMS_TRY(expStmt->clearBindings());
            YAMS_TRY(expStmt->bind(1, documentId));
            YAMS_TRY_UNWRAP(hasDoc, expStmt->step());
            if (hasDoc && !expStmt->isNull(0) && expStmt->getInt64(0) <= nowEpoch) {
                docExpired = true;
            }
        }
        if (!docExpired) {
            std::unordered_set<std::string> lockedKeys;
            bool isImmutable = false;
            if (hasDocumentPaths_) {
                YAMS_TRY_UNWRAP(headStmt,
                                db.prepareCached("SELECT metadata_json FROM document_path_heads "
                                                 "WHERE document_id = ? AND deleted = 0"));
                YAMS_TRY(headStmt->reset());
                YAMS_TRY(headStmt->clearBindings());
                YAMS_TRY(headStmt->bind(1, documentId));
                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, headStmt->step());
                    if (!hasRow) {
                        break;
                    }
                    if (!headStmt->isNull(0)) {
                        const auto parsed =
                            nlohmann::json::parse(headStmt->getString(0), nullptr, false);
                        if (parsed.is_object()) {
                            auto immIt = parsed.find(std::string(kImmutableMetadataKey));
                            if (immIt != parsed.end() && immIt->is_string() &&
                                immIt->get<std::string>() == "1") {
                                isImmutable = true;
                                break;
                            }
                            auto lockIt = parsed.find(std::string(kLockedKeysMetadataKey));
                            if (lockIt != parsed.end() && lockIt->is_string()) {
                                for (auto& k :
                                     parseLockedMetadataKeys(lockIt->get<std::string>())) {
                                    lockedKeys.insert(std::move(k));
                                }
                            }
                        }
                    }
                }
            }
            if (!isImmutable) {
                YAMS_TRY_UNWRAP(
                    protStmt,
                    db.prepareCached("SELECT key, value FROM metadata WHERE document_id = ? "
                                     "AND key IN ('yams:immutable', 'yams:locked_keys')"));
                YAMS_TRY(protStmt->reset());
                YAMS_TRY(protStmt->clearBindings());
                YAMS_TRY(protStmt->bind(1, documentId));
                while (true) {
                    YAMS_TRY_UNWRAP(hasProt, protStmt->step());
                    if (!hasProt) {
                        break;
                    }
                    if (!protStmt->isNull(0) && !protStmt->isNull(1)) {
                        const auto k = protStmt->getString(0);
                        const auto v = protStmt->getString(1);
                        if (k == kImmutableMetadataKey && v == "1") {
                            isImmutable = true;
                            break;
                        }
                        if (k == kLockedKeysMetadataKey) {
                            for (auto& lk : parseLockedMetadataKeys(v)) {
                                lockedKeys.insert(std::move(lk));
                            }
                        }
                    }
                }
            }
            if (isImmutable) {
                return Error{ErrorCode::PermissionDenied,
                             "Document is immutable and cannot be modified while active"};
            }
            if (!lockedKeys.empty()) {
                for (const auto& [entryDocId, key, val] : dedupedEntries) {
                    (void)entryDocId;
                    (void)val;
                    if (lockedKeys.contains(key)) {
                        return Error{ErrorCode::PermissionDenied,
                                     "Metadata key '" + key + "' is locked and cannot be modified"};
                    }
                }
            }
        }

        auto buildConflictError = [&](std::string msg) -> Error {
            std::string currentHash;
            int64_t currentVersion = 0;
            nlohmann::json currentMetadata = nlohmann::json::object();

            const char* docHashSql =
                hasDocumentPaths_ ? "SELECT sha256_hash FROM main.documents WHERE id = ? LIMIT 1"
                                  : "SELECT sha256_hash FROM documents WHERE id = ? LIMIT 1";
            if (auto docStmtRes = db.prepareCached(docHashSql); docStmtRes) {
                auto& docStmt = docStmtRes.value();
                (void)docStmt->reset();
                (void)docStmt->clearBindings();
                if (docStmt->bind(1, documentId)) {
                    if (auto hasDoc = docStmt->step();
                        hasDoc && hasDoc.value() && !docStmt->isNull(0)) {
                        currentHash = docStmt->getString(0);
                    }
                }
                (void)docStmt->reset();
            }

            if (hasDocumentPaths_) {
                if (auto revStmtRes = db.prepareCached(
                        "SELECT revision FROM document_path_heads WHERE document_id = ? LIMIT 1");
                    revStmtRes) {
                    auto& revStmt = revStmtRes.value();
                    (void)revStmt->reset();
                    (void)revStmt->clearBindings();
                    if (revStmt->bind(1, documentId)) {
                        if (auto hasRev = revStmt->step();
                            hasRev && hasRev.value() && !revStmt->isNull(0)) {
                            currentVersion = revStmt->getInt64(0);
                        }
                    }
                    (void)revStmt->reset();
                }
            }

            if (auto metaStmtRes =
                    db.prepareCached("SELECT key, value FROM metadata WHERE document_id = ?");
                metaStmtRes) {
                auto& metaStmt = metaStmtRes.value();
                (void)metaStmt->reset();
                (void)metaStmt->clearBindings();
                if (metaStmt->bind(1, documentId)) {
                    while (true) {
                        auto hasMeta = metaStmt->step();
                        if (!hasMeta || !hasMeta.value()) {
                            break;
                        }
                        if (!metaStmt->isNull(0)) {
                            const auto k = metaStmt->getString(0);
                            const auto v =
                                metaStmt->isNull(1) ? std::string{} : metaStmt->getString(1);
                            currentMetadata[k] = v;
                        }
                    }
                }
                (void)metaStmt->reset();
            }

            nlohmann::json details{{"current_hash", std::move(currentHash)},
                                   {"current_version", currentVersion},
                                   {"current_metadata", std::move(currentMetadata)}};
            return Error{ErrorCode::Conflict, std::move(msg), details.dump()};
        };

        YAMS_TRY_UNWRAP(checkStmt, db.prepareCached("SELECT value FROM metadata WHERE "
                                                    "document_id = ? AND key = ? LIMIT 1"));
        for (const auto& [key, expectedVal] : expectMetadata) {
            YAMS_TRY(checkStmt->reset());
            YAMS_TRY(checkStmt->clearBindings());
            YAMS_TRY(checkStmt->bind(1, documentId));
            YAMS_TRY(checkStmt->bind(2, key));
            YAMS_TRY_UNWRAP(hasRow, checkStmt->step());
            if (!hasRow || checkStmt->isNull(0)) {
                (void)checkStmt->reset();
                return buildConflictError("conflict: metadata key '" + key +
                                          "' is missing (expected '" + expectedVal + "')");
            }
            const std::string actualVal = checkStmt->getString(0);
            if (actualVal != expectedVal) {
                (void)checkStmt->reset();
                return buildConflictError("conflict: metadata key '" + key + "' has value '" +
                                          actualVal + "' (expected '" + expectedVal + "')");
            }
        }
        (void)checkStmt->reset();

        MetadataTagDelta delta{};
        if (!dedupedEntries.empty()) {
            YAMS_TRY_UNWRAP(d, repository::upsertMetadataWritesWithTagDelta(db, dedupedEntries,
                                                                            pendingTagKeysByDoc));
            delta = d;
            if (hasDocumentPaths_) {
                std::vector<std::pair<std::string, std::optional<std::string>>> locationChanges;
                locationChanges.reserve(dedupedEntries.size());
                for (const auto& [entryDocId, key, val] : dedupedEntries) {
                    (void)entryDocId;
                    const auto strVal = val.asString();
                    if (key.starts_with("tag:") && strVal.empty()) {
                        locationChanges.emplace_back(key, std::nullopt);
                    } else {
                        locationChanges.emplace_back(key, strVal);
                    }
                }
                YAMS_TRY(repository::applyDocumentPathMetadataInTransaction(
                    db, documentId, locationChanges, hasExpiresAt_));
            }
        }

        YAMS_TRY(repository::commitOrRollback(db));
        committed = true;
        return delta;
    });

    if (!result) {
        return result.error();
    }

    if (!dedupedEntries.empty()) {
        signalCorpusStatsStale();
        applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                              result.value());
        bumpChangeSequence(dedupedEntries.size());
    }
    return {};
}

Result<std::optional<MetadataValue>> MetadataRepository::getMetadata(int64_t documentId,
                                                                     const std::string& key) {
    return executeReadQuery<std::optional<MetadataValue>>(
        [&](Database& db) -> Result<std::optional<MetadataValue>> {
            repository::CrudOps<repository::MetadataEntry> ops;
            YAMS_TRY_UNWRAP(entry,
                            ops.queryOne(db, "document_id = ? AND key = ?", documentId, key));
            if (!entry) {
                return std::optional<MetadataValue>{};
            }
            MetadataValue value;
            value.value = entry->value;
            value.type = MetadataValueTypeUtils::fromString(entry->valueType);
            return std::optional<MetadataValue>{std::move(value)};
        });
}

Result<std::unordered_map<std::string, MetadataValue>>
MetadataRepository::getAllMetadata(int64_t documentId) {
    return executeReadQuery<std::unordered_map<std::string, MetadataValue>>(
        [&](Database& db) -> Result<std::unordered_map<std::string, MetadataValue>> {
            repository::CrudOps<repository::MetadataEntry> ops;
            YAMS_TRY_UNWRAP(entries, ops.query(db, "document_id = ?", documentId));

            std::unordered_map<std::string, MetadataValue> result;
            for (const auto& entry : entries) {
                MetadataValue value;
                value.value = entry.value;
                value.type = MetadataValueTypeUtils::fromString(entry.valueType);
                result[entry.key] = value;
            }
            return result;
        });
}

Result<std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>>
MetadataRepository::getMetadataForDocuments(std::span<const int64_t> documentIds) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::getMetadataForDocuments");
    YAMS_PLOT("metadata_repo::metadata_batch_requested", static_cast<int64_t>(documentIds.size()));
    if (documentIds.empty())
        return std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>{};

    auto result = executeReadQuery<
        std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>>(
        [&](Database& db)
            -> Result<std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>> {
            using yams::metadata::sql::QuerySpec;
            std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>> result;

            for (std::size_t offset = 0; offset < documentIds.size();
                 offset += kMaxMetadataBatchQueryIds) {
                const auto chunkSize =
                    std::min(kMaxMetadataBatchQueryIds, documentIds.size() - offset);
                const auto chunkIds = documentIds.subspan(offset, chunkSize);

                std::string inList;
                inList.reserve(chunkIds.size() * 2);
                inList += '(';
                for (std::size_t i = 0; i < chunkIds.size(); ++i) {
                    if (i > 0)
                        inList += ',';
                    inList += '?';
                }
                inList += ')';

                // Legacy per-snapshot history keys (snapshot_id:<id>, snapshot_time:<id>) are
                // not document metadata and can number tens of thousands per document; they
                // move to document_snapshots in the background. Filtering them through
                // idx_metadata_doc_key skips them without reading their rows.
                QuerySpec spec{};
                spec.table = "metadata INDEXED BY idx_metadata_doc_key";
                spec.columns = {"document_id", "key", "value", "value_type"};
                spec.conditions = {"document_id IN " + inList, "key NOT GLOB 'snapshot_id:*'",
                                   "key NOT GLOB 'snapshot_time:*'"};

                auto prepared = db.prepare(yams::metadata::sql::buildSelect(spec));
                if (!prepared) {
                    spec.table = "metadata"; // index missing on an unmigrated database
                    prepared = db.prepare(yams::metadata::sql::buildSelect(spec));
                }
                YAMS_TRY_UNWRAP(stmt, std::move(prepared));
                int index = 1;
                for (auto id : chunkIds) {
                    YAMS_TRY(stmt.bind(index++, id));
                }

                while (true) {
                    YAMS_TRY_UNWRAP(hasRow, stmt.step());
                    if (!hasRow)
                        break;

                    const int64_t docId = stmt.getInt64(0);
                    MetadataValue value;
                    value.value = stmt.getString(2);
                    value.type = MetadataValueTypeUtils::fromString(stmt.getString(3));
                    result[docId][stmt.getString(1)] = value;
                }
            }

            return result;
        });
    if (result) {
        YAMS_PLOT("metadata_repo::metadata_batch_docs",
                  static_cast<int64_t>(result.value().size()));
    }
    return result;
}

Result<void> MetadataRepository::removeMetadata(int64_t documentId, const std::string& key) {
    auto result = executeQuery<MetadataTagDelta>([&](Database& db) -> Result<MetadataTagDelta> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        YAMS_TRY_UNWRAP(delta, repository::calculateMetadataTagDeltaForDelete(db, documentId, key));

        repository::CrudOps<repository::MetadataEntry> ops;
        YAMS_TRY_UNWRAP(deletedRows,
                        ops.deleteWhere(db, "document_id = ? AND key = ?", documentId, key));
        if (deletedRows == 0) {
            YAMS_TRY(commitOrRollback(db));
            committed = true;
            return MetadataTagDelta{};
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return delta;
    });

    if (!result) {
        return result.error();
    }

    signalCorpusStatsStale();
    noteMetadataKeyWritten(key);
    applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                          result.value());
    bumpChangeSequence(1);
    return {};
}

Result<void> MetadataRepository::removeMetadataBatch(
    const std::vector<std::pair<int64_t, std::string>>& entries) {
    YAMS_ZONE_SCOPED_N("MetadataRepo::removeMetadataBatch");
    if (entries.empty()) {
        return {};
    }
    std::size_t removedRows = 0;
    auto result = executeQuery<MetadataTagDelta>([&](Database& db) -> Result<MetadataTagDelta> {
        removedRows = 0;
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        MetadataTagDelta total;
        repository::CrudOps<repository::MetadataEntry> ops;
        for (const auto& [documentId, key] : entries) {
            // Each delta is computed before its own delete so later entries see earlier removals.
            YAMS_TRY_UNWRAP(delta,
                            repository::calculateMetadataTagDeltaForDelete(db, documentId, key));
            YAMS_TRY_UNWRAP(deleted,
                            ops.deleteWhere(db, "document_id = ? AND key = ?", documentId, key));
            if (deleted > 0) {
                total.tagCountDelta += delta.tagCountDelta;
                total.docsWithTagsDelta += delta.docsWithTagsDelta;
                removedRows += static_cast<std::size_t>(deleted);
            }
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return total;
    });

    if (!result) {
        return result.error();
    }
    if (removedRows == 0) {
        return {};
    }
    signalCorpusStatsStale();
    applyMetadataTagDelta(cachedTagCount_, cachedDocsWithTags_, cachedDocumentCount_,
                          result.value());
    bumpChangeSequence(removedRows);
    return {};
}
} // namespace yams::metadata
