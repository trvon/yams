// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <yams/core/assert.hpp>
#include <yams/core/atomic_utils.h>
#include <yams/metadata/db_lock_telemetry.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/storage/sqlite_retry.h>

#include "crud_ops.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransaction;
using repository::beginTransactionWithRetry;
using repository::commitOrRollback;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

Result<int64_t> MetadataRepository::getEmbeddedDocumentCount() {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        auto stmtResult = db.prepareCached(
            "SELECT COUNT(*) FROM document_embeddings_status WHERE has_embedding = 1");
        if (!stmtResult)
            return stmtResult.error();
        auto& stmt = *stmtResult.value();
        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();
        return stepResult.value() ? stmt.getInt64(0) : int64_t{0};
    });
}

Result<int64_t> MetadataRepository::getDocumentCountByExtractionStatus(ExtractionStatus status) {
    return executeReadQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        repository::CrudOps<DocumentInfo> ops;
        return ops.count(db, "extraction_status = ?", ExtractionStatusUtils::toString(status));
    });
}

Result<void> MetadataRepository::updateDocumentEmbeddingStatus(int64_t documentId,
                                                               bool hasEmbedding,
                                                               const std::string& modelId) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        if (auto beginRes = beginTransactionWithRetry(db); !beginRes)
            return beginRes.error();
        repository::ScopedRollbackGuard txGuard(db);

        // Check current embedding status to track changes
        bool hadEmbedding = false;
        {
            auto checkStmt = db.prepareCached("SELECT COALESCE(has_embedding, 0) FROM "
                                              "document_embeddings_status WHERE document_id = ?");
            if (checkStmt) {
                auto stmtHolder = std::move(checkStmt).value();
                auto& stmt = *stmtHolder;
                stmt.bind(1, documentId);
                if (auto stepRes = stmt.step(); stepRes && stepRes.value()) {
                    hadEmbedding = stmt.getInt(0) != 0;
                }
                stmtHolder->reset();
            }
        }

        // Ensure the document exists
        {
            auto docCheckStmt = db.prepareCached("SELECT 1 FROM documents WHERE id = ?");
            if (!docCheckStmt)
                return docCheckStmt.error();

            auto stmtHolder = std::move(docCheckStmt).value();
            auto& stmt = *stmtHolder;
            if (auto r = stmt.bind(1, documentId); !r)
                return r.error();

            auto stepResult = stmt.step();
            if (!stepResult)
                return stepResult.error();
            if (!stepResult.value()) {
                return Error{ErrorCode::NotFound, "Document not found"};
            }
            stmtHolder->reset();
        }

        // Ensure model_id exists in vector_models (FK constraint)
        if (!modelId.empty()) {
            auto ensureModelStmt = db.prepareCached(R"(
                INSERT OR IGNORE INTO vector_models (model_id, model_name, embedding_dim)
                VALUES (?, ?, 0)
            )");
            if (ensureModelStmt) {
                auto mstmtHolder = std::move(ensureModelStmt).value();
                auto& mstmt = *mstmtHolder;
                mstmt.bind(1, modelId);
                mstmt.bind(2, modelId); // Use model_id as name if not registered
                (void)mstmt.execute();
                mstmtHolder->reset();
            }
        }

        // Insert or update the embedding status
        {
            auto updateStmt = db.prepareCached(R"(
                INSERT INTO document_embeddings_status (document_id, has_embedding, model_id, updated_at)
                VALUES (?, ?, ?, unixepoch())
                ON CONFLICT(document_id) DO UPDATE SET
                    has_embedding = excluded.has_embedding,
                    model_id = excluded.model_id,
                    updated_at = excluded.updated_at
            )");
            if (!updateStmt)
                return updateStmt.error();

            auto ustmtHolder = std::move(updateStmt).value();
            auto& ustmt = *ustmtHolder;
            if (auto r = ustmt.bind(1, documentId); !r)
                return r.error();
            if (auto r = ustmt.bind(2, hasEmbedding ? 1 : 0); !r)
                return r.error();
            if (auto r = ustmt.bind(3, modelId.empty() ? nullptr : modelId.c_str()); !r)
                return r.error();

            auto execResult = ustmt.execute();
            if (!execResult)
                return execResult.error();
            ustmtHolder->reset();
        }

        if (auto commitRes = commitOrRollback(db); !commitRes)
            return commitRes.error();
        txGuard.dismiss();

        // Note: cachedIndexedCount_ now tracks actual FTS5 rows, not extraction success or
        // embedding status. Embedding status is tracked separately via
        // VectorDatabase::getVectorCount()

        // Update component-owned embedded-doc counter only on state transition.
        if (!hadEmbedding && hasEmbedding) {
            cachedEmbeddedCount_.fetch_add(1, std::memory_order_relaxed);
            signalCorpusStatsStale();
        } else if (hadEmbedding && !hasEmbedding) {
            core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
            signalCorpusStatsStale();
        }

        YAMS_DCHECK(cachedEmbeddedCount_.load(std::memory_order_relaxed) <=
                        cachedDocumentCount_.load(std::memory_order_relaxed),
                    "metadata: embedded count must not exceed total document count after "
                    "embedding status update");
        return Result<void>();
    });
}

Result<void> MetadataRepository::updateDocumentEmbeddingStatusByHash(const std::string& hash,
                                                                     bool hasEmbedding,
                                                                     const std::string& modelId) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        if (auto beginRes = beginTransactionWithRetry(db); !beginRes)
            return beginRes.error();
        repository::ScopedRollbackGuard txGuard(db);

        int64_t documentId = 0;
        bool hadEmbedding = false;
        // Get document ID and previous embedding status in one query.
        {
            auto getIdStmt = db.prepareCached(R"(
                SELECT d.id, COALESCE(des.has_embedding, 0)
                FROM documents d
                LEFT JOIN document_embeddings_status des ON d.id = des.document_id
                WHERE d.sha256_hash = ?
            )");
            if (!getIdStmt)
                return getIdStmt.error();

            auto stmtHolder = std::move(getIdStmt).value();
            auto& stmt = *stmtHolder;
            if (auto r = stmt.bind(1, hash); !r)
                return r.error();

            auto stepResult = stmt.step();
            if (!stepResult)
                return stepResult.error();
            if (!stepResult.value()) {
                return Error{ErrorCode::NotFound, "Document with hash not found"};
            }

            documentId = stmt.getInt64(0);
            hadEmbedding = stmt.getInt(1) != 0;
            stmtHolder->reset();
        }

        // Ensure model_id exists in vector_models (FK constraint)
        if (!modelId.empty()) {
            auto ensureModelStmt = db.prepareCached(R"(
                INSERT OR IGNORE INTO vector_models (model_id, model_name, embedding_dim)
                VALUES (?, ?, 0)
            )");
            if (ensureModelStmt) {
                auto mstmtHolder = std::move(ensureModelStmt).value();
                auto& mstmt = *mstmtHolder;
                mstmt.bind(1, modelId);
                mstmt.bind(2, modelId); // Use model_id as name if not registered
                (void)mstmt.execute();
                mstmtHolder->reset();
            }
        }

        // Insert or update the embedding status
        {
            auto updateStmt = db.prepareCached(R"(
                INSERT INTO document_embeddings_status (document_id, has_embedding, model_id, updated_at)
                VALUES (?, ?, ?, unixepoch())
                ON CONFLICT(document_id) DO UPDATE SET
                    has_embedding = excluded.has_embedding,
                    model_id = excluded.model_id,
                    updated_at = excluded.updated_at
            )");
            if (!updateStmt)
                return updateStmt.error();

            auto ustmtHolder = std::move(updateStmt).value();
            auto& ustmt = *ustmtHolder;
            if (auto r = ustmt.bind(1, documentId); !r)
                return r.error();
            if (auto r = ustmt.bind(2, hasEmbedding ? 1 : 0); !r)
                return r.error();
            if (auto r = ustmt.bind(3, modelId.empty() ? nullptr : modelId.c_str()); !r)
                return r.error();

            auto execResult = ustmt.execute();
            if (!execResult)
                return execResult.error();
            ustmtHolder->reset();
        }

        if (auto commitRes = commitOrRollback(db); !commitRes)
            return commitRes.error();
        txGuard.dismiss();

        // Update component-owned embedded-doc counter only on state transition.
        if (!hadEmbedding && hasEmbedding) {
            cachedEmbeddedCount_.fetch_add(1, std::memory_order_relaxed);
            signalCorpusStatsStale();
        } else if (hadEmbedding && !hasEmbedding) {
            core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
            signalCorpusStatsStale();
        }

        YAMS_DCHECK(cachedEmbeddedCount_.load(std::memory_order_relaxed) <=
                        cachedDocumentCount_.load(std::memory_order_relaxed),
                    "metadata: embedded count must not exceed total document count after "
                    "embedding hash update");
        return Result<void>();
    });
}

Result<void> MetadataRepository::batchUpdateDocumentEmbeddingStatusByHashes(
    const std::vector<std::string>& hashes, bool hasEmbedding, const std::string& modelId) {
    if (hashes.empty())
        return Result<void>();

    constexpr int kMaxRetries = 7; // Increased for heavy concurrent load
    constexpr int kBaseDelayMs = 50;

    // Thread-local RNG for jitter to avoid thundering herd
    thread_local std::mt19937 rng(std::random_device{}());

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto result = executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
            YAMS_TRY(beginTransactionWithRetry(db));
            auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });

            // Ensure model_id exists in vector_models (FK constraint) - once per batch
            if (!modelId.empty()) {
                auto ensureModelStmt = db.prepareCached(R"(
                    INSERT OR IGNORE INTO vector_models (model_id, model_name, embedding_dim)
                    VALUES (?, ?, 0)
                )");
                if (ensureModelStmt) {
                    auto& mstmt = *ensureModelStmt.value();
                    mstmt.bind(1, modelId);
                    mstmt.bind(2, modelId); // Use model_id as name if not registered
                    (void)mstmt.execute();
                }
            }

            auto lookupStmt = db.prepareCached(R"(
                SELECT d.id, COALESCE(des.has_embedding, 0)
                FROM documents d
                LEFT JOIN document_embeddings_status des ON d.id = des.document_id
                WHERE d.sha256_hash = ?
            )");
            if (!lookupStmt) {
                return lookupStmt.error();
            }

            auto updateStmt = db.prepareCached(R"(
                INSERT INTO document_embeddings_status (document_id, has_embedding, model_id, updated_at)
                VALUES (?, ?, ?, unixepoch())
                ON CONFLICT(document_id) DO UPDATE SET
                    has_embedding = excluded.has_embedding,
                    model_id = excluded.model_id,
                    updated_at = excluded.updated_at
            )");
            if (!updateStmt) {
                return updateStmt.error();
            }

            auto& lstmt = *lookupStmt.value();
            auto& ustmt = *updateStmt.value();
            int64_t embeddedDelta = 0;

            for (const auto& hash : hashes) {
                lstmt.reset();
                if (auto r = lstmt.bind(1, hash); !r) {
                    return r.error();
                }

                auto stepResult = lstmt.step();
                if (!stepResult) {
                    return stepResult.error();
                }
                if (!stepResult.value())
                    continue;

                int64_t documentId = lstmt.getInt64(0);
                bool hadEmbedding = lstmt.getInt(1) != 0;

                ustmt.reset();
                if (auto r = ustmt.bind(1, documentId); !r) {
                    return r.error();
                }
                if (auto r = ustmt.bind(2, hasEmbedding ? 1 : 0); !r) {
                    return r.error();
                }
                if (auto r = ustmt.bind(3, modelId.empty() ? nullptr : modelId.c_str()); !r) {
                    return r.error();
                }

                auto execResult = ustmt.execute();
                if (!execResult) {
                    return execResult.error();
                }

                if (!hadEmbedding && hasEmbedding) {
                    ++embeddedDelta;
                } else if (hadEmbedding && !hasEmbedding) {
                    --embeddedDelta;
                }
            }

            YAMS_TRY(commitOrRollback(db));
            rollback.dismiss();
            return embeddedDelta;
        });

        if (result) {
            if (result.value() > 0) {
                cachedEmbeddedCount_.fetch_add(static_cast<uint64_t>(result.value()),
                                               std::memory_order_relaxed);
            } else if (result.value() < 0) {
                core::saturating_sub(cachedEmbeddedCount_, static_cast<uint64_t>(-result.value()));
            }
            signalCorpusStatsStale();
            YAMS_DCHECK(cachedEmbeddedCount_.load(std::memory_order_relaxed) <=
                            cachedDocumentCount_.load(std::memory_order_relaxed),
                        "metadata: embedded count must not exceed total document count after "
                        "embedding batch update");
            return Result<void>();
        }

        if (!storage::sqlite_retry::isBusyOrLockedMessage(result.error().message))
            return result.error();

        // Exponential backoff with jitter (±25%) to prevent thundering herd
        int baseDelayMs = kBaseDelayMs * (1 << attempt);
        int jitter = static_cast<int>(baseDelayMs * 0.25);
        std::uniform_int_distribution<int> dist(-jitter, jitter);
        int delayMs = baseDelayMs + dist(rng);
        std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
    }

    reportDbLockError();
    return Error{ErrorCode::DatabaseError,
                 "batchUpdateDocumentEmbeddingStatusByHashes: max retries exceeded"};
}

Result<void>
MetadataRepository::batchCompleteDocumentEmbeddingsByHashes(const std::vector<std::string>& hashes,
                                                            const std::string& modelId) {
    if (hashes.empty()) {
        return Result<void>();
    }

    const std::string completedStatus = RepairStatusUtils::toString(RepairStatus::Completed);
    auto result = executeQuery<int64_t>([&](Database& db) -> Result<int64_t> {
        YAMS_TRY(beginTransaction(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        if (!modelId.empty()) {
            YAMS_TRY_UNWRAP(modelStmt, db.prepareCached(R"(
                INSERT OR IGNORE INTO vector_models (model_id, model_name, embedding_dim)
                VALUES (?, ?, 0)
            )"));
            YAMS_TRY(modelStmt->bindAll(modelId, modelId));
            YAMS_TRY(modelStmt->execute());
        }

        YAMS_TRY_UNWRAP(lookupStmt, db.prepareCached(R"(
            SELECT d.id, COALESCE(des.has_embedding, 0)
            FROM documents d
            LEFT JOIN document_embeddings_status des ON d.id = des.document_id
            WHERE d.sha256_hash = ?
              AND NOT EXISTS (SELECT 1 FROM document_embedding_derivations a
                              WHERE a.document_id = d.id)
        )"));
        YAMS_TRY_UNWRAP(embeddingStmt, db.prepareCached(R"(
            INSERT INTO document_embeddings_status
                (document_id, has_embedding, model_id, updated_at)
            VALUES (?, 1, ?, unixepoch())
            ON CONFLICT(document_id) DO UPDATE SET
                has_embedding = 1,
                model_id = excluded.model_id,
                updated_at = excluded.updated_at
        )"));
        YAMS_TRY_UNWRAP(repairStmt, db.prepareCached(R"(
            UPDATE documents
            SET repair_status = ?,
                repair_attempted_at = unixepoch(),
                repair_attempts = repair_attempts + 1
            WHERE id = ?
        )"));

        int64_t embeddedDelta = 0;
        for (const auto& hash : hashes) {
            if (hash.empty()) {
                continue;
            }

            YAMS_TRY(lookupStmt->reset());
            YAMS_TRY(lookupStmt->clearBindings());
            YAMS_TRY(lookupStmt->bind(1, hash));
            YAMS_TRY_UNWRAP(hasRow, lookupStmt->step());
            if (!hasRow) {
                continue;
            }

            const auto documentId = lookupStmt->getInt64(0);
            const bool hadEmbedding = lookupStmt->getInt(1) != 0;

            YAMS_TRY(embeddingStmt->reset());
            YAMS_TRY(embeddingStmt->clearBindings());
            YAMS_TRY(embeddingStmt->bind(1, documentId));
            YAMS_TRY(embeddingStmt->bind(2, modelId.empty() ? nullptr : modelId.c_str()));
            YAMS_TRY(embeddingStmt->execute());

            YAMS_TRY(repairStmt->reset());
            YAMS_TRY(repairStmt->clearBindings());
            YAMS_TRY(repairStmt->bindAll(completedStatus, documentId));
            YAMS_TRY(repairStmt->execute());

            if (!hadEmbedding) {
                ++embeddedDelta;
            }
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        rollback.dismiss();
        return embeddedDelta;
    });

    if (!result) {
        if (storage::sqlite_retry::isBusyOrLockedMessage(result.error().message)) {
            reportDbLockError();
        }
        return result.error();
    }

    if (result.value() > 0) {
        cachedEmbeddedCount_.fetch_add(static_cast<uint64_t>(result.value()),
                                       std::memory_order_relaxed);
    }
    signalCorpusStatsStale();
    YAMS_DCHECK(cachedEmbeddedCount_.load(std::memory_order_relaxed) <=
                    cachedDocumentCount_.load(std::memory_order_relaxed),
                "metadata: embedded count must not exceed total document count after "
                "embedding completion batch");
    return Result<void>();
}

Result<std::unordered_map<std::string, EmbeddingDerivationState>>
MetadataRepository::batchGetDocumentEmbeddingDerivations(const std::vector<std::string>& hashes) {
    using States = std::unordered_map<std::string, EmbeddingDerivationState>;
    if (hashes.empty()) {
        return States{};
    }
    return executeReadQuery<States>([&](Database& db) -> Result<States> {
        States states;
        constexpr std::size_t kChunkSize = 200;
        for (std::size_t offset = 0; offset < hashes.size(); offset += kChunkSize) {
            const auto count = std::min(kChunkSize, hashes.size() - offset);
            std::string sql = R"(
                SELECT d.sha256_hash, a.generation, a.recipe,
                       a.completed AND COALESCE(s.has_embedding, 0)
                FROM document_embedding_derivations a
                JOIN documents d ON d.id = a.document_id
                LEFT JOIN document_embeddings_status s ON s.document_id = d.id
                WHERE d.sha256_hash IN (
            )";
            for (std::size_t i = 0; i < count; ++i) {
                sql += i == 0 ? "?" : ",?";
            }
            sql += ')';
            YAMS_TRY_UNWRAP(stmt, db.prepare(sql));
            for (std::size_t i = 0; i < count; ++i) {
                YAMS_TRY(stmt.bind(static_cast<int>(i + 1), hashes[offset + i]));
            }
            while (true) {
                YAMS_TRY_UNWRAP(row, stmt.step());
                if (!row) {
                    break;
                }
                auto hash = stmt.getString(0);
                states.emplace(
                    hash, EmbeddingDerivationState{{hash, stmt.getString(1), stmt.getString(2)},
                                                   stmt.getInt(3) != 0});
            }
        }
        return states;
    });
}

Result<EmbeddingDerivationToken>
MetadataRepository::beginDocumentEmbeddingDerivation(const std::string& hash,
                                                     const std::string& recipe) {
    if (hash.empty() || recipe.empty()) {
        return Error{ErrorCode::InvalidArgument, "Embedding derivation requires hash and recipe"};
    }
    auto result = executeQuery<std::pair<EmbeddingDerivationToken, bool>>(
        [&](Database& db) -> Result<std::pair<EmbeddingDerivationToken, bool>> {
            YAMS_TRY(beginTransaction(db));
            auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
            YAMS_TRY_UNWRAP(doc, db.prepareCached(R"(
                SELECT d.id, COALESCE(s.has_embedding, 0), lower(hex(randomblob(16)))
                FROM documents d LEFT JOIN document_embeddings_status s ON s.document_id = d.id
                WHERE d.sha256_hash = ?
            )"));
            YAMS_TRY(doc->bind(1, hash));
            YAMS_TRY_UNWRAP(found, doc->step());
            if (!found) {
                return Error{ErrorCode::NotFound, "Embedding derivation document not found"};
            }
            const auto id = doc->getInt64(0);
            const bool wasReady = doc->getInt(1) != 0;
            EmbeddingDerivationToken token{hash, doc->getString(2), recipe};
            YAMS_TRY_UNWRAP(attempt, db.prepareCached(R"(
                INSERT INTO document_embedding_derivations(document_id, generation, recipe)
                VALUES (?, ?, ?)
                ON CONFLICT(document_id) DO UPDATE SET
                    generation = excluded.generation, recipe = excluded.recipe, completed = 0
            )"));
            YAMS_TRY(attempt->bindAll(id, token.generation, recipe));
            YAMS_TRY(attempt->execute());
            YAMS_TRY_UNWRAP(status, db.prepareCached(R"(
                UPDATE document_embeddings_status
                SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
                WHERE document_id = ?
            )"));
            YAMS_TRY(status->bind(1, id));
            YAMS_TRY(status->execute());
            YAMS_TRY(commitOrRollback(db));
            rollback.dismiss();
            return std::make_pair(std::move(token), wasReady);
        });
    if (!result) {
        return result.error();
    }
    if (result.value().second) {
        core::saturating_sub(cachedEmbeddedCount_, uint64_t{1});
    }
    signalCorpusStatsStale();
    return std::move(result.value().first);
}

Result<bool>
MetadataRepository::completeDocumentEmbeddingDerivation(const EmbeddingDerivationToken& token,
                                                        const std::string& modelId) {
    if (token.hash.empty() || token.generation.empty() || token.recipe.empty() || modelId.empty()) {
        return Error{ErrorCode::InvalidArgument, "Embedding completion requires token and model"};
    }
    auto result =
        executeQuery<std::pair<bool, bool>>([&](Database& db) -> Result<std::pair<bool, bool>> {
            YAMS_TRY(beginTransaction(db));
            auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
            YAMS_TRY_UNWRAP(doc, db.prepareCached(R"(
                SELECT d.id, COALESCE(s.has_embedding, 0)
                FROM documents d
                JOIN document_embedding_derivations a ON a.document_id = d.id
                LEFT JOIN document_embeddings_status s ON s.document_id = d.id
                WHERE d.sha256_hash = ? AND a.generation = ? AND a.recipe = ? AND a.completed = 0
            )"));
            YAMS_TRY(doc->bindAll(token.hash, token.generation, token.recipe));
            YAMS_TRY_UNWRAP(found, doc->step());
            if (!found) {
                return std::make_pair(false, false);
            }
            const auto id = doc->getInt64(0);
            const bool wasReady = doc->getInt(1) != 0;
            YAMS_TRY_UNWRAP(attempt, db.prepareCached(R"(
                UPDATE document_embedding_derivations SET completed = 1
                WHERE document_id = ? AND generation = ? AND recipe = ? AND completed = 0
            )"));
            YAMS_TRY(attempt->bindAll(id, token.generation, token.recipe));
            YAMS_TRY(attempt->execute());
            if (db.changes() != 1) {
                return std::make_pair(false, false);
            }
            YAMS_TRY_UNWRAP(model, db.prepareCached(R"(
                INSERT OR IGNORE INTO vector_models(model_id, model_name, embedding_dim)
                VALUES (?, ?, 0)
            )"));
            YAMS_TRY(model->bindAll(modelId, modelId));
            YAMS_TRY(model->execute());
            YAMS_TRY_UNWRAP(status, db.prepareCached(R"(
                INSERT INTO document_embeddings_status(document_id, has_embedding, model_id, updated_at)
                VALUES (?, 1, ?, unixepoch())
                ON CONFLICT(document_id) DO UPDATE SET
                    has_embedding = 1, model_id = excluded.model_id, updated_at = excluded.updated_at
            )"));
            YAMS_TRY(status->bindAll(id, modelId));
            YAMS_TRY(status->execute());
            YAMS_TRY_UNWRAP(repair, db.prepareCached(R"(
                UPDATE documents SET repair_status = 'completed', repair_attempted_at = unixepoch(),
                    repair_attempts = repair_attempts + 1 WHERE id = ?
            )"));
            YAMS_TRY(repair->bind(1, id));
            YAMS_TRY(repair->execute());
            YAMS_TRY(commitOrRollback(db));
            rollback.dismiss();
            return std::make_pair(true, !wasReady);
        });
    if (!result) {
        return result.error();
    }
    if (result.value().second) {
        cachedEmbeddedCount_.fetch_add(1, std::memory_order_relaxed);
    }
    if (result.value().first) {
        signalCorpusStatsStale();
    }
    return result.value().first;
}

Result<std::vector<EmbeddingDerivationToken>>
MetadataRepository::batchBeginDocumentEmbeddingDerivations(const std::vector<std::string>& hashes,
                                                           const std::string& recipe) {
    auto result = batchClassifyOrBeginEmbeddingDerivations(hashes, recipe, false);
    if (!result) {
        return result.error();
    }
    return std::move(result.value().tokens);
}

Result<EmbeddingDerivationAdmission> MetadataRepository::batchClassifyOrBeginEmbeddingDerivations(
    const std::vector<std::string>& hashes, const std::string& recipe, bool skipExisting,
    EmbeddingAdmissionPolicy policy) {
    if (recipe.empty()) {
        return Error{ErrorCode::InvalidArgument, "Embedding derivation requires a recipe"};
    }
    if (hashes.empty()) {
        return EmbeddingDerivationAdmission{};
    }
    auto result = executeWriteQuery<std::pair<EmbeddingDerivationAdmission, uint64_t>>(
        [&](Database& db) -> Result<std::pair<EmbeddingDerivationAdmission, uint64_t>> {
            YAMS_TRY(beginTransaction(db));
            auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
            YAMS_TRY_UNWRAP(doc, db.prepareCached(R"(
                SELECT d.id, COALESCE(s.has_embedding, 0), lower(hex(randomblob(16))),
                       COALESCE(a.completed, 0), a.recipe
                FROM documents d LEFT JOIN document_embeddings_status s ON s.document_id = d.id
                LEFT JOIN document_embedding_derivations a ON a.document_id = d.id
                WHERE d.sha256_hash = ?
            )"));
            YAMS_TRY_UNWRAP(attempt, db.prepareCached(R"(
                INSERT INTO document_embedding_derivations(document_id, generation, recipe)
                VALUES (?, ?, ?)
                ON CONFLICT(document_id) DO UPDATE SET
                    generation = excluded.generation, recipe = excluded.recipe, completed = 0
            )"));
            YAMS_TRY_UNWRAP(status, db.prepareCached(R"(
                UPDATE document_embeddings_status
                SET has_embedding = 0, model_id = NULL, updated_at = unixepoch()
                WHERE document_id = ?
            )"));
            EmbeddingDerivationAdmission admission;
            admission.tokens.reserve(hashes.size());
            uint64_t previouslyReady = 0;
            std::unordered_set<std::string> seen;
            seen.reserve(hashes.size());
            for (const auto& hash : hashes) {
                if (hash.empty() || !seen.insert(hash).second) {
                    continue;
                }
                YAMS_TRY(doc->reset());
                YAMS_TRY(doc->clearBindings());
                YAMS_TRY(doc->bind(1, hash));
                YAMS_TRY_UNWRAP(found, doc->step());
                if (!found) {
                    continue;
                }
                const auto id = doc->getInt64(0);
                const bool wasReady = doc->getInt(1) != 0;
                if (skipExisting && wasReady && doc->getInt(3) != 0 &&
                    (policy == EmbeddingAdmissionPolicy::PreserveCompleted ||
                     doc->getString(4) == recipe)) {
                    admission.alreadyCompleted.push_back(hash);
                    continue;
                }
                EmbeddingDerivationToken token{hash, doc->getString(2), recipe};
                YAMS_TRY(attempt->reset());
                YAMS_TRY(attempt->clearBindings());
                YAMS_TRY(attempt->bindAll(id, token.generation, recipe));
                YAMS_TRY(attempt->execute());
                YAMS_TRY(status->reset());
                YAMS_TRY(status->clearBindings());
                YAMS_TRY(status->bind(1, id));
                YAMS_TRY(status->execute());
                if (wasReady) {
                    ++previouslyReady;
                }
                admission.tokens.push_back(std::move(token));
            }
            YAMS_TRY(commitOrRollback(db));
            rollback.dismiss();
            return std::make_pair(std::move(admission), previouslyReady);
        });
    if (!result) {
        return result.error();
    }
    if (result.value().second > 0) {
        core::saturating_sub(cachedEmbeddedCount_, result.value().second);
        signalCorpusStatsStale();
    }
    return std::move(result.value().first);
}

Result<std::size_t> MetadataRepository::batchUpdateEmbeddingDerivationRepairStatus(
    const std::vector<EmbeddingDerivationToken>& tokens, RepairStatus status) {
    if (status == RepairStatus::Completed) {
        return Error{ErrorCode::InvalidArgument, "Use derivation completion to publish success"};
    }
    if (tokens.empty()) {
        return std::size_t{0};
    }
    return executeWriteQuery<std::size_t>([&](Database& db) -> Result<std::size_t> {
        YAMS_TRY(beginTransaction(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
        YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
            UPDATE documents SET repair_status = ?, repair_attempted_at = unixepoch(),
                repair_attempts = repair_attempts + 1
            WHERE sha256_hash = ? AND EXISTS (
                SELECT 1 FROM document_embedding_derivations a
                WHERE a.document_id = documents.id AND a.generation = ?
                  AND a.recipe = ? AND a.completed = 0
            )
        )"));
        std::size_t changed = 0;
        const auto statusText = RepairStatusUtils::toString(status);
        for (const auto& token : tokens) {
            YAMS_TRY(stmt->reset());
            YAMS_TRY(stmt->clearBindings());
            YAMS_TRY(stmt->bindAll(statusText, token.hash, token.generation, token.recipe));
            YAMS_TRY(stmt->execute());
            changed += static_cast<std::size_t>(db.changes());
        }
        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        return changed;
    });
}

Result<std::size_t> MetadataRepository::batchCompleteDocumentEmbeddingDerivations(
    const std::vector<EmbeddingDerivationToken>& tokens, const std::string& modelId) {
    if (modelId.empty()) {
        return Error{ErrorCode::InvalidArgument, "Embedding completion requires a model"};
    }
    if (tokens.empty()) {
        return std::size_t{0};
    }
    using Outcome = std::pair<std::size_t, uint64_t>; // completed, newly ready
    auto result = executeQuery<Outcome>([&](Database& db) -> Result<Outcome> {
        YAMS_TRY(beginTransaction(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
        YAMS_TRY_UNWRAP(doc, db.prepareCached(R"(
            SELECT d.id, COALESCE(s.has_embedding, 0)
            FROM documents d
            JOIN document_embedding_derivations a ON a.document_id = d.id
            LEFT JOIN document_embeddings_status s ON s.document_id = d.id
            WHERE d.sha256_hash = ? AND a.generation = ? AND a.recipe = ? AND a.completed = 0
        )"));
        YAMS_TRY_UNWRAP(attempt, db.prepareCached(R"(
            UPDATE document_embedding_derivations SET completed = 1
            WHERE document_id = ? AND generation = ? AND recipe = ? AND completed = 0
        )"));
        YAMS_TRY_UNWRAP(model, db.prepareCached(R"(
            INSERT OR IGNORE INTO vector_models(model_id, model_name, embedding_dim)
            VALUES (?, ?, 0)
        )"));
        YAMS_TRY_UNWRAP(status, db.prepareCached(R"(
            INSERT INTO document_embeddings_status(document_id, has_embedding, model_id, updated_at)
            VALUES (?, 1, ?, unixepoch())
            ON CONFLICT(document_id) DO UPDATE SET
                has_embedding = 1, model_id = excluded.model_id, updated_at = excluded.updated_at
        )"));
        YAMS_TRY_UNWRAP(repair, db.prepareCached(R"(
            UPDATE documents SET repair_status = 'completed', repair_attempted_at = unixepoch(),
                repair_attempts = repair_attempts + 1 WHERE id = ?
        )"));
        YAMS_TRY(model->bindAll(modelId, modelId));
        YAMS_TRY(model->execute());
        std::size_t completed = 0;
        uint64_t newlyReady = 0;
        for (const auto& token : tokens) {
            if (token.hash.empty() || token.generation.empty() || token.recipe.empty()) {
                continue;
            }
            YAMS_TRY(doc->reset());
            YAMS_TRY(doc->clearBindings());
            YAMS_TRY(doc->bindAll(token.hash, token.generation, token.recipe));
            YAMS_TRY_UNWRAP(found, doc->step());
            if (!found) {
                continue;
            }
            const auto id = doc->getInt64(0);
            const bool wasReady = doc->getInt(1) != 0;
            YAMS_TRY(attempt->reset());
            YAMS_TRY(attempt->clearBindings());
            YAMS_TRY(attempt->bindAll(id, token.generation, token.recipe));
            YAMS_TRY(attempt->execute());
            if (db.changes() != 1) {
                continue;
            }
            YAMS_TRY(status->reset());
            YAMS_TRY(status->clearBindings());
            YAMS_TRY(status->bindAll(id, modelId));
            YAMS_TRY(status->execute());
            YAMS_TRY(repair->reset());
            YAMS_TRY(repair->clearBindings());
            YAMS_TRY(repair->bind(1, id));
            YAMS_TRY(repair->execute());
            ++completed;
            if (!wasReady) {
                ++newlyReady;
            }
        }
        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        return std::make_pair(completed, newlyReady);
    });
    if (!result) {
        return result.error();
    }
    if (result.value().second > 0) {
        cachedEmbeddedCount_.fetch_add(result.value().second, std::memory_order_relaxed);
    }
    if (result.value().first > 0) {
        signalCorpusStatsStale();
    }
    return result.value().first;
}

Result<void> MetadataRepository::reconcileDocumentEmbeddingStatusByHashes(
    const std::vector<std::string>& embeddedHashes, const std::string& modelId) {
    constexpr int kMaxRetries = 5;
    constexpr int kBaseDelayMs = 50;

    std::vector<std::string> uniqueHashes = embeddedHashes;
    std::sort(uniqueHashes.begin(), uniqueHashes.end());
    uniqueHashes.erase(std::unique(uniqueHashes.begin(), uniqueHashes.end()), uniqueHashes.end());

    thread_local std::mt19937 rng(std::random_device{}());

    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        auto result = executeQuery<std::size_t>([&](Database& db) -> Result<std::size_t> {
            YAMS_TRY(beginTransactionWithRetry(db));
            auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });

            if (auto createTemp =
                    db.execute("CREATE TEMP TABLE IF NOT EXISTS temp_embedding_reconcile_hashes ("
                               "sha256_hash TEXT PRIMARY KEY)");
                !createTemp) {
                return createTemp.error();
            }
            if (auto clearTemp = db.execute("DELETE FROM temp_embedding_reconcile_hashes");
                !clearTemp) {
                return clearTemp.error();
            }

            if (!modelId.empty()) {
                auto ensureModelStmt = db.prepare(R"(
                    INSERT OR IGNORE INTO vector_models (model_id, model_name, embedding_dim)
                    VALUES (?, ?, 0)
                )");
                if (!ensureModelStmt) {
                    return ensureModelStmt.error();
                }
                auto& mstmt = ensureModelStmt.value();
                if (auto r = mstmt.bind(1, modelId); !r) {
                    return r.error();
                }
                if (auto r = mstmt.bind(2, modelId); !r) {
                    return r.error();
                }
                if (auto exec = mstmt.execute(); !exec) {
                    return exec.error();
                }
            }

            if (!uniqueHashes.empty()) {
                auto insertHashStmt = db.prepare(
                    "INSERT OR IGNORE INTO temp_embedding_reconcile_hashes (sha256_hash) "
                    "VALUES (?)");
                if (!insertHashStmt) {
                    return insertHashStmt.error();
                }
                auto& hstmt = insertHashStmt.value();
                for (const auto& hash : uniqueHashes) {
                    hstmt.reset();
                    if (auto r = hstmt.bind(1, hash); !r) {
                        return r.error();
                    }
                    if (auto exec = hstmt.execute(); !exec) {
                        return exec.error();
                    }
                }
            }

            std::size_t reconciledEmbeddedDocs = 0;
            auto countStmt = db.prepare(R"(
                SELECT COUNT(*)
                FROM documents d
                JOIN temp_embedding_reconcile_hashes th ON th.sha256_hash = d.sha256_hash
                LEFT JOIN document_embedding_derivations ded ON ded.document_id = d.id
                WHERE ded.completed IS NOT 0
                  AND EXISTS (SELECT 1 FROM document_content c WHERE c.document_id = d.id)
            )");
            if (!countStmt) {
                return countStmt.error();
            }
            if (auto step = countStmt.value().step(); !step) {
                return step.error();
            } else if (step.value()) {
                reconciledEmbeddedDocs = static_cast<std::size_t>(countStmt.value().getInt64(0));
            }

            auto reconcileStmt = db.prepare(R"(
                INSERT INTO document_embeddings_status (
                    document_id, has_embedding, model_id, chunk_count, updated_at
                )
                SELECT d.id,
                       CASE WHEN th.sha256_hash IS NOT NULL AND ded.completed IS NOT 0
                                 AND dc.document_id IS NOT NULL
                            THEN 1 ELSE 0 END,
                       CASE WHEN th.sha256_hash IS NOT NULL AND ded.completed IS NOT 0
                                 AND dc.document_id IS NOT NULL
                            THEN ? ELSE NULL END,
                       CASE WHEN th.sha256_hash IS NOT NULL AND ded.completed IS NOT 0
                                 AND dc.document_id IS NOT NULL
                            THEN 1 ELSE 0 END,
                       unixepoch()
                FROM documents d
                LEFT JOIN temp_embedding_reconcile_hashes th ON th.sha256_hash = d.sha256_hash
                -- Vectors without text are not an embedding of anything current: an old build's
                -- vectors can outlive content that MIME repair or re-extraction removed.
                LEFT JOIN document_content dc ON dc.document_id = d.id
                -- A document whose derivation is open (content changed under an in-flight
                -- embed) keeps has_embedding = 0 even though vector rows exist for it: the
                -- rows describe superseded text and the next embed pass replaces them.
                LEFT JOIN document_embedding_derivations ded ON ded.document_id = d.id
                ON CONFLICT(document_id) DO UPDATE SET
                    has_embedding = excluded.has_embedding,
                    model_id = CASE
                        WHEN excluded.has_embedding = 0 THEN NULL
                        WHEN excluded.model_id IS NOT NULL THEN excluded.model_id
                        ELSE document_embeddings_status.model_id
                    END,
                    chunk_count = CASE
                        WHEN excluded.has_embedding = 0 THEN 0
                        WHEN document_embeddings_status.chunk_count > 0
                            THEN document_embeddings_status.chunk_count
                        ELSE excluded.chunk_count
                    END,
                    updated_at = excluded.updated_at
            )");
            if (!reconcileStmt) {
                return reconcileStmt.error();
            }
            auto& rstmt = reconcileStmt.value();
            if (auto r = rstmt.bind(1, modelId.empty() ? nullptr : modelId.c_str()); !r) {
                return r.error();
            }
            if (auto exec = rstmt.execute(); !exec) {
                return exec.error();
            }

            if (auto clearTemp = db.execute("DELETE FROM temp_embedding_reconcile_hashes");
                !clearTemp) {
                return clearTemp.error();
            }

            YAMS_TRY(commitOrRollback(db));
            rollback.dismiss();
            return reconciledEmbeddedDocs;
        });

        if (result) {
            cachedEmbeddedCount_.store(static_cast<uint64_t>(result.value()),
                                       std::memory_order_relaxed);
            signalCorpusStatsStale();
            YAMS_DCHECK(cachedEmbeddedCount_.load(std::memory_order_relaxed) <=
                            cachedDocumentCount_.load(std::memory_order_relaxed),
                        "metadata: embedded count must not exceed total document count after "
                        "embedding reconciliation");
            return Result<void>();
        }

        if (!storage::sqlite_retry::isBusyOrLockedMessage(result.error().message)) {
            return result.error();
        }

        int baseDelayMs = kBaseDelayMs * (1 << attempt);
        int jitter = static_cast<int>(baseDelayMs * 0.25);
        std::uniform_int_distribution<int> dist(-jitter, jitter);
        int delayMs = baseDelayMs + dist(rng);
        std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
    }

    reportDbLockError();
    return Error{ErrorCode::DatabaseError,
                 "reconcileDocumentEmbeddingStatusByHashes: max retries exceeded"};
}

Result<bool> MetadataRepository::hasDocumentEmbeddingByHash(const std::string& hash) {
    return executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        auto stmtResult = db.prepareCached(R"(
            SELECT COALESCE(des.has_embedding, 0)
            FROM documents d
            LEFT JOIN document_embeddings_status des ON d.id = des.document_id
            WHERE d.sha256_hash = ?
        )");
        if (!stmtResult)
            return stmtResult.error();

        auto& stmt = *stmtResult.value();
        if (auto r = stmt.bind(1, hash); !r)
            return r.error();

        auto stepResult = stmt.step();
        if (!stepResult)
            return stepResult.error();

        if (!stepResult.value()) {
            // Document not found - treat as no embedding
            return false;
        }

        return stmt.getInt(0) != 0;
    });
}

Result<std::unordered_set<std::string>> MetadataRepository::getOpenEmbeddingDerivationHashes() {
    return executeReadQuery<std::unordered_set<std::string>>(
        [&](Database& db) -> Result<std::unordered_set<std::string>> {
            auto stmtResult = db.prepareCached(R"(
            SELECT d.sha256_hash
            FROM documents d
            JOIN document_embedding_derivations ded ON ded.document_id = d.id
            WHERE ded.completed = 0
        )");
            if (!stmtResult)
                return stmtResult.error();
            auto& stmt = *stmtResult.value();
            std::unordered_set<std::string> hashes;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                hashes.insert(stmt.getString(0));
            }
            return hashes;
        });
}

Result<void> MetadataRepository::updateDocumentExtractionStatus(int64_t documentId,
                                                                bool contentExtracted,
                                                                ExtractionStatus status,
                                                                const std::string& error) {
    YAMS_DCHECK(documentId != 0, "extraction status update should not target document id 0");
    if (documentId < 0) {
        return Result<void>();
    }

    struct ExtractionDelta {
        std::uint64_t newlyExtracted = 0;
        std::uint64_t newlyUnextracted = 0;
        std::uint64_t rowsUpdated = 0;
    };

    const std::string statusStr = ExtractionStatusUtils::toString(status);
    auto result = executeQuery<ExtractionDelta>([&](Database& db) -> Result<ExtractionDelta> {
        // Keep retry ownership at executeQueryOnPool so singleton extraction updates do not
        // stack inner BEGIN retry/backoff with the outer write retry loop.
        YAMS_TRY(beginTransaction(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        ExtractionDelta delta;

        YAMS_TRY_UNWRAP(deltaStmtResult, db.prepareCached(R"(
            SELECT
                COALESCE(SUM(CASE WHEN COALESCE(content_extracted, 0) = 0 AND ? = 1 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN COALESCE(content_extracted, 0) = 1 AND ? = 0 THEN 1 ELSE 0 END), 0),
                COUNT(*)
            FROM documents
            WHERE id = ?
        )"));
        auto& deltaStmt = *deltaStmtResult;
        YAMS_TRY(deltaStmt.reset());
        YAMS_TRY(deltaStmt.clearBindings());
        YAMS_TRY(deltaStmt.bind(1, contentExtracted ? 1 : 0));
        YAMS_TRY(deltaStmt.bind(2, contentExtracted ? 1 : 0));
        YAMS_TRY(deltaStmt.bind(3, documentId));
        YAMS_TRY_UNWRAP(deltaStep, deltaStmt.step());
        YAMS_DCHECK(deltaStep, "singleton extraction delta query should always return one row");
        if (deltaStep) {
            delta.newlyExtracted = static_cast<std::uint64_t>(deltaStmt.getInt64(0));
            delta.newlyUnextracted = static_cast<std::uint64_t>(deltaStmt.getInt64(1));
            delta.rowsUpdated = static_cast<std::uint64_t>(deltaStmt.getInt64(2));
        }

        if (delta.rowsUpdated > 0) {
            YAMS_TRY_UNWRAP(updateStmtResult, db.prepareCached(R"(
                UPDATE documents
                SET content_extracted = ?,
                    extraction_status = ?,
                    extraction_error = ?
                WHERE id = ?
            )"));
            auto& updateStmt = *updateStmtResult;
            YAMS_TRY(updateStmt.reset());
            YAMS_TRY(updateStmt.clearBindings());
            YAMS_TRY(updateStmt.bind(1, contentExtracted ? 1 : 0));
            YAMS_TRY(updateStmt.bind(2, statusStr));
            if (error.empty()) {
                YAMS_TRY(updateStmt.bind(3, nullptr));
            } else {
                YAMS_TRY(updateStmt.bind(3, error));
            }
            YAMS_TRY(updateStmt.bind(4, documentId));
            YAMS_TRY(updateStmt.execute());
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return delta;
    });

    if (!result) {
        return result.error();
    }

    const auto& delta = result.value();
    if (delta.newlyExtracted > 0) {
        cachedExtractedCount_.fetch_add(delta.newlyExtracted, std::memory_order_relaxed);
    }
    if (delta.newlyUnextracted > 0) {
        core::saturating_sub(cachedExtractedCount_, delta.newlyUnextracted);
    }
    // Note: cachedExtractedCount_ and cachedDocumentCount_ are independent relaxed atomics
    // updated outside a shared lock; a concurrent deleteDocument() decrements
    // cachedDocumentCount_ before cachedExtractedCount_, so a pointwise cross-atomic check
    // or clamp here would either false-fire or undercount.
    if (delta.rowsUpdated > 0) {
        bumpChangeSequence(1);
        signalCorpusStatsStale();
    }

    return Result<void>();
}

Result<void> MetadataRepository::batchUpdateDocumentExtractionStatuses(
    const std::vector<ExtractionStatusUpdate>& updates) {
    if (updates.empty())
        return Result<void>();

    struct EffectiveExtractionStatusUpdate {
        std::int64_t documentId = 0;
        bool contentExtracted = false;
        std::string status;
        std::string error;
    };
    struct ExtractionDelta {
        std::uint64_t newlyExtracted = 0;
        std::uint64_t newlyUnextracted = 0;
        std::uint64_t rowsUpdated = 0;
    };

    std::vector<EffectiveExtractionStatusUpdate> effectiveUpdates;
    effectiveUpdates.reserve(updates.size());
    std::unordered_map<std::int64_t, std::size_t> updateIndexByDocumentId;
    updateIndexByDocumentId.reserve(updates.size());

    for (const auto& item : updates) {
        YAMS_DCHECK(item.documentId != 0,
                    "extraction status batch should not contain document id 0");
        if (item.documentId < 0) {
            continue;
        }

        const auto it = updateIndexByDocumentId.find(item.documentId);
        if (it == updateIndexByDocumentId.end()) {
            updateIndexByDocumentId.emplace(item.documentId, effectiveUpdates.size());
            effectiveUpdates.push_back(EffectiveExtractionStatusUpdate{
                .documentId = item.documentId,
                .contentExtracted = item.contentExtracted,
                .status = ExtractionStatusUtils::toString(item.status),
                .error = item.error,
            });
            continue;
        }

        auto& effective = effectiveUpdates[it->second];
        effective.contentExtracted = item.contentExtracted;
        effective.status = ExtractionStatusUtils::toString(item.status);
        effective.error = item.error;
    }

    if (effectiveUpdates.empty()) {
        return Result<void>();
    }

    constexpr std::size_t kMaxBatchRows = 200;
    auto makeBatchValuesSql = [](std::size_t rowCount) {
        std::string sql;
        sql.reserve(rowCount * 18);
        for (std::size_t i = 0; i < rowCount; ++i) {
            if (i > 0) {
                sql += ',';
            }
            sql += "(?, ?, ?, ?)";
        }
        return sql;
    };
    auto bindBatchParams =
        [](Statement& stmt,
           std::span<const EffectiveExtractionStatusUpdate> chunk) -> Result<void> {
        int bindIndex = 1;
        for (const auto& item : chunk) {
            YAMS_TRY(stmt.bind(bindIndex++, item.documentId));
            YAMS_TRY(stmt.bind(bindIndex++, item.contentExtracted ? 1 : 0));
            YAMS_TRY(stmt.bind(bindIndex++, item.status));
            if (item.error.empty()) {
                YAMS_TRY(stmt.bind(bindIndex++, nullptr));
            } else {
                YAMS_TRY(stmt.bind(bindIndex++, item.error));
            }
        }
        return Result<void>();
    };

    auto result = executeQuery<ExtractionDelta>([&](Database& db) -> Result<ExtractionDelta> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        ExtractionDelta delta;
        for (std::size_t offset = 0; offset < effectiveUpdates.size(); offset += kMaxBatchRows) {
            const auto remaining = effectiveUpdates.size() - offset;
            const auto chunkSize = std::min(kMaxBatchRows, remaining);
            std::span<const EffectiveExtractionStatusUpdate> chunk{effectiveUpdates.data() + offset,
                                                                   chunkSize};
            const std::string valuesSql = makeBatchValuesSql(chunk.size());

            auto deltaStmtResult =
                db.prepare("WITH batch(document_id, content_extracted, extraction_status, "
                           "extraction_error) AS "
                           "(VALUES " +
                           valuesSql +
                           ") "
                           "SELECT "
                           "COALESCE(SUM(CASE WHEN COALESCE(d.content_extracted, 0) = 0 AND "
                           "b.content_extracted = 1 THEN 1 ELSE 0 END), 0), "
                           "COALESCE(SUM(CASE WHEN COALESCE(d.content_extracted, 0) = 1 AND "
                           "b.content_extracted = 0 THEN 1 ELSE 0 END), 0), "
                           "COUNT(*) "
                           "FROM documents d "
                           "JOIN batch b ON d.id = b.document_id");
            if (!deltaStmtResult) {
                return deltaStmtResult.error();
            }
            Statement deltaStmt = std::move(deltaStmtResult).value();
            YAMS_TRY(bindBatchParams(deltaStmt, chunk));
            auto deltaStep = deltaStmt.step();
            if (!deltaStep) {
                return deltaStep.error();
            }
            YAMS_DCHECK(deltaStep.value(),
                        "extraction status aggregate query should always return one row");
            if (deltaStep.value()) {
                delta.newlyExtracted += static_cast<std::uint64_t>(deltaStmt.getInt64(0));
                delta.newlyUnextracted += static_cast<std::uint64_t>(deltaStmt.getInt64(1));
                delta.rowsUpdated += static_cast<std::uint64_t>(deltaStmt.getInt64(2));
            }

            auto updateStmtResult = db.prepare("WITH batch(document_id, content_extracted, "
                                               "extraction_status, extraction_error) AS "
                                               "(VALUES " +
                                               valuesSql +
                                               ") "
                                               "UPDATE documents "
                                               "SET content_extracted = batch.content_extracted, "
                                               "extraction_status = batch.extraction_status, "
                                               "extraction_error = batch.extraction_error "
                                               "FROM batch "
                                               "WHERE documents.id = batch.document_id");
            if (!updateStmtResult) {
                return updateStmtResult.error();
            }
            Statement updateStmt = std::move(updateStmtResult).value();
            YAMS_TRY(bindBatchParams(updateStmt, chunk));
            YAMS_TRY(updateStmt.execute());
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return delta;
    });

    if (!result) {
        return result.error();
    }

    const auto& delta = result.value();
    if (delta.newlyExtracted > 0) {
        cachedExtractedCount_.fetch_add(delta.newlyExtracted, std::memory_order_relaxed);
    }
    if (delta.newlyUnextracted > 0) {
        core::saturating_sub(cachedExtractedCount_, delta.newlyUnextracted);
    }
    // Note: cachedExtractedCount_ and cachedDocumentCount_ are independent relaxed atomics
    // updated outside a shared lock; a concurrent deleteDocument() decrements
    // cachedDocumentCount_ before cachedExtractedCount_, so a pointwise cross-atomic check
    // or clamp here would either false-fire or undercount.
    if (delta.rowsUpdated > 0) {
        bumpChangeSequence(1);
        signalCorpusStatsStale();
    }

    return Result<void>();
}

Result<void> MetadataRepository::updateDocumentRepairStatus(const std::string& hash,
                                                            RepairStatus status) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        auto updateStmt = db.prepareCached(R"(
            UPDATE documents
            SET repair_status = ?, repair_attempted_at = unixepoch(), repair_attempts = repair_attempts + 1
            WHERE sha256_hash = ?
        )");
        if (!updateStmt)
            return updateStmt.error();

        auto& stmt = *updateStmt.value();
        if (auto r = stmt.bind(1, RepairStatusUtils::toString(status)); !r)
            return r.error();
        if (auto r = stmt.bind(2, hash); !r)
            return r.error();

        auto execResult = stmt.execute();
        if (!execResult)
            return execResult.error();

        return Result<void>();
    });
}

Result<void>
MetadataRepository::batchUpdateDocumentRepairStatuses(const std::vector<std::string>& hashes,
                                                      RepairStatus status) {
    if (hashes.empty())
        return Result<void>();

    const std::string statusStr = RepairStatusUtils::toString(status);
    auto result = executeQuery<void>([&](Database& db) -> Result<void> {
        // Keep retry ownership at executeQueryOnPool so one repair batch does not
        // sleep both inside BEGIN retry/backoff and again in the outer write retry loop.
        YAMS_TRY(beginTransaction(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        auto updateStmt = db.prepareCached(R"(
            UPDATE documents
            SET repair_status = ?, repair_attempted_at = unixepoch(), repair_attempts = repair_attempts + 1
            WHERE sha256_hash = ?
        )");
        if (!updateStmt) {
            return updateStmt.error();
        }

        auto& stmt = *updateStmt.value();
        for (const auto& hash : hashes) {
            YAMS_DCHECK(!hash.empty(), "repair status batch should not contain empty hashes");
            if (hash.empty()) {
                continue;
            }
            YAMS_TRY(stmt.reset());
            if (auto r = stmt.bind(1, statusStr); !r) {
                return r.error();
            }
            if (auto r = stmt.bind(2, hash); !r) {
                return r.error();
            }

            auto execResult = stmt.execute();
            if (!execResult) {
                return execResult.error();
            }
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        rollback.dismiss();
        return Result<void>();
    });

    if (!result && storage::sqlite_retry::isBusyOrLockedMessage(result.error().message)) {
        reportDbLockError();
    }
    return result;
}

Result<std::size_t>
MetadataRepository::resetStalledEmbeddingRepairs(std::int64_t staleBeforeEpoch) {
    return executeWriteQuery<std::size_t>([&](Database& db) -> Result<std::size_t> {
        YAMS_TRY(beginTransaction(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });

        // Reconcile a stale Processing row whose current derivation already completed.
        YAMS_TRY_UNWRAP(reconcile, db.prepareCached(R"(
            UPDATE documents SET repair_status = 'completed'
            WHERE repair_status = 'processing' AND repair_attempted_at < ?
              AND EXISTS (
                  SELECT 1 FROM document_embedding_derivations a
                  WHERE a.document_id = documents.id AND a.completed = 1
              )
        )"));
        YAMS_TRY(reconcile->bind(1, staleBeforeEpoch));
        YAMS_TRY(reconcile->execute());

        // Invalidate old tokens for the still-unfinished stale attempts before requeueing them.
        YAMS_TRY_UNWRAP(rotate, db.prepareCached(R"(
            UPDATE document_embedding_derivations
            SET generation = lower(hex(randomblob(16))), completed = 0
            WHERE completed = 0 AND document_id IN (
                SELECT id FROM documents
                WHERE repair_status = 'processing' AND repair_attempted_at < ?
            )
        )"));
        YAMS_TRY(rotate->bind(1, staleBeforeEpoch));
        YAMS_TRY(rotate->execute());

        // Preserve repair_attempts and repair_attempted_at: no attempt was consumed.
        // A row whose job died before minting a derivation has no row at all and must be
        // requeued too; only a completed derivation disqualifies it (handled above).
        YAMS_TRY_UNWRAP(requeue, db.prepareCached(R"(
            UPDATE documents SET repair_status = 'pending'
            WHERE repair_status = 'processing' AND repair_attempted_at < ?
              AND NOT EXISTS (
                  SELECT 1 FROM document_embedding_derivations a
                  WHERE a.document_id = documents.id AND a.completed = 1
              )
        )"));
        YAMS_TRY(requeue->bind(1, staleBeforeEpoch));
        YAMS_TRY(requeue->execute());
        const auto reset = static_cast<std::size_t>(db.changes());

        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        return reset;
    });
}

} // namespace yams::metadata
