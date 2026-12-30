// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <spdlog/spdlog.h>

#include <yams/core/assert.hpp>
#include <yams/metadata/metadata_repository.h>

#include "path_tree_write.hpp"
#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransactionWithRetry;
using repository::commitOrRollback;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

namespace {
constexpr int64_t kPathTreeNullParent = PathTreeNode::kNullParent;

std::vector<float> blobToFloatVector(const std::vector<std::byte>& blob) {
    if (blob.empty() || (blob.size() % sizeof(float)) != 0)
        return {};
    std::vector<float> out(blob.size() / sizeof(float));
    std::memcpy(out.data(), blob.data(), blob.size());
    return out;
}

PathTreeNode mapPathTreeNodeRow(const Statement& stmt) {
    PathTreeNode node;
    node.id = stmt.getInt64(0);
    node.parentId = stmt.isNull(1) ? kPathTreeNullParent : stmt.getInt64(1);
    node.pathSegment = stmt.getString(2);
    node.fullPath = stmt.getString(3);
    node.docCount = stmt.getInt64(4);
    node.centroidWeight = stmt.getInt64(5);
    if (!stmt.isNull(6)) {
        node.centroid = blobToFloatVector(stmt.getBlob(6));
    }
    return node;
}

Result<void> bindParentId(Statement& stmt, int index, int64_t parentId) {
    if (parentId == kPathTreeNullParent) {
        return stmt.bind(index, nullptr);
    }
    return stmt.bind(index, parentId);
}

std::vector<std::string> splitPathSegments(const std::string& normalizedPath) {
    std::vector<std::string> segments;
    std::string segment;
    for (char ch : normalizedPath) {
        if (ch == '/') {
            if (!segment.empty()) {
                segments.push_back(segment);
                segment.clear();
            }
        } else {
            segment.push_back(ch);
        }
    }
    if (!segment.empty())
        segments.push_back(segment);
    return segments;
}

Result<std::optional<PathTreeNode>> findPathTreeNodeInDb(Database& db, int64_t parentId,
                                                         std::string_view pathSegment) {
    const bool parentIsNull = parentId == kPathTreeNullParent;
    const char* sql = parentIsNull
                          ? "SELECT node_id, parent_id, path_segment, full_path, doc_count, "
                            "centroid_weight, centroid FROM path_tree_nodes "
                            "WHERE parent_id IS NULL AND path_segment = ?"
                          : "SELECT node_id, parent_id, path_segment, full_path, doc_count, "
                            "centroid_weight, centroid FROM path_tree_nodes "
                            "WHERE parent_id = ? AND path_segment = ?";

    auto stmtResult = db.prepareCached(sql);
    if (!stmtResult)
        return stmtResult.error();

    auto& stmt = *stmtResult.value();
    int bindIndex = 1;

    if (!parentIsNull) {
        if (auto bindResult = stmt.bind(bindIndex++, parentId); !bindResult)
            return bindResult.error();
    }
    if (auto bindResult = stmt.bind(bindIndex, pathSegment); !bindResult)
        return bindResult.error();

    auto stepResult = stmt.step();
    if (!stepResult)
        return stepResult.error();
    if (!stepResult.value())
        return std::optional<PathTreeNode>{};

    return std::optional<PathTreeNode>{mapPathTreeNodeRow(stmt)};
}

Result<std::optional<PathTreeNode>> findPathTreeNodeByFullPathInDb(Database& db,
                                                                   std::string_view fullPath) {
    if (fullPath.empty())
        return std::optional<PathTreeNode>{};

    auto stmtResult = db.prepareCached("SELECT node_id, parent_id, path_segment, full_path, "
                                       "doc_count, centroid_weight, centroid "
                                       "FROM path_tree_nodes WHERE full_path = ?");
    if (!stmtResult)
        return stmtResult.error();

    auto& stmt = *stmtResult.value();
    if (auto bindRes = stmt.bind(1, fullPath); !bindRes)
        return bindRes.error();

    auto stepRes = stmt.step();
    if (!stepRes)
        return stepRes.error();
    if (!stepRes.value())
        return std::optional<PathTreeNode>{};

    return std::optional<PathTreeNode>{mapPathTreeNodeRow(stmt)};
}

} // namespace

Result<std::optional<PathTreeNode>>
MetadataRepository::findPathTreeNode(int64_t parentId, std::string_view pathSegment) {
    return executeReadQuery<std::optional<PathTreeNode>>(
        [&](Database& db) -> Result<std::optional<PathTreeNode>> {
            return findPathTreeNodeInDb(db, parentId, pathSegment);
        });
}

Result<PathTreeNode> MetadataRepository::insertPathTreeNode(int64_t parentId,
                                                            std::string_view pathSegment,
                                                            std::string_view fullPath) {
    return executeQuery<PathTreeNode>([&](Database& db) -> Result<PathTreeNode> {
        auto insertStmtResult =
            db.prepareCached("INSERT OR IGNORE INTO path_tree_nodes "
                             "(parent_id, path_segment, full_path) VALUES (?, ?, ?)");
        if (!insertStmtResult)
            return insertStmtResult.error();

        auto& insertStmt = *insertStmtResult.value();
        if (auto bindParent = bindParentId(insertStmt, 1, parentId); !bindParent)
            return bindParent.error();
        if (auto bindSeg = insertStmt.bind(2, pathSegment); !bindSeg)
            return bindSeg.error();
        if (auto bindFull = insertStmt.bind(3, fullPath); !bindFull)
            return bindFull.error();

        if (auto execResult = insertStmt.execute(); !execResult)
            return execResult.error();

        auto selectStmtResult = db.prepareCached(
            "SELECT node_id, parent_id, path_segment, full_path, doc_count, centroid_weight "
            "FROM path_tree_nodes WHERE full_path = ?");
        if (!selectStmtResult)
            return selectStmtResult.error();

        auto& selectStmt = *selectStmtResult.value();
        if (auto bindPath = selectStmt.bind(1, fullPath); !bindPath)
            return bindPath.error();

        auto stepResult = selectStmt.step();
        if (!stepResult)
            return stepResult.error();
        if (!stepResult.value())
            return Error{ErrorCode::Unknown, "Failed to fetch inserted path tree node"};

        return mapPathTreeNodeRow(selectStmt);
    });
}

Result<void> MetadataRepository::incrementPathTreeDocCount(int64_t nodeId, int64_t documentId) {
    return executeQuery<void>([&](Database& db) -> Result<void> {
        auto beginResult = beginTransactionWithRetry(db);
        if (!beginResult)
            return beginResult.error();
        repository::ScopedRollbackGuard txGuard(db);

        // Use INSERT OR IGNORE to handle concurrent inserts atomically.
        // This avoids the race condition in check-then-insert pattern.
        auto insertStmtResult = db.prepareCached(
            "INSERT OR IGNORE INTO path_tree_node_documents (node_id, document_id) VALUES (?, ?)");
        if (!insertStmtResult)
            return insertStmtResult.error();
        auto& insertStmt = *insertStmtResult.value();
        if (auto bindNode = insertStmt.bind(1, nodeId); !bindNode)
            return bindNode.error();
        if (auto bindDoc = insertStmt.bind(2, documentId); !bindDoc)
            return bindDoc.error();
        if (auto execResult = insertStmt.execute(); !execResult)
            return execResult.error();

        // Only increment doc_count if a new row was actually inserted
        // (changes() returns 0 if INSERT was ignored due to conflict)
        if (db.changes() == 0) {
            auto commitRes = db.execute("COMMIT");
            if (!commitRes)
                return commitRes.error();
            txGuard.dismiss();
            return Result<void>(); // Already associated, nothing to update
        }

        auto updateStmtResult =
            db.prepareCached("UPDATE path_tree_nodes "
                             "SET doc_count = doc_count + 1, last_updated = unixepoch() "
                             "WHERE node_id = ?");
        if (!updateStmtResult)
            return updateStmtResult.error();
        auto& updateStmt = *updateStmtResult.value();
        if (auto bindNode = updateStmt.bind(1, nodeId); !bindNode)
            return bindNode.error();
        if (auto execUpdate = updateStmt.execute(); !execUpdate)
            return execUpdate.error();

        auto commitRes = db.execute("COMMIT");
        if (!commitRes)
            return commitRes.error();
        txGuard.dismiss();
        return Result<void>();
    });
}

Result<void>
MetadataRepository::accumulatePathTreeCentroid(int64_t nodeId,
                                               std::span<const float> embeddingValues) {
    if (embeddingValues.empty())
        return Result<void>();

    return executeQuery<void>([&](Database& db) -> Result<void> {
        if (auto beginRes = repository::beginTransactionWithRetry(db); !beginRes)
            return beginRes.error();
        repository::ScopedRollbackGuard txGuard(db);

        auto selectStmtResult = db.prepareCached(
            "SELECT centroid, centroid_weight FROM path_tree_nodes WHERE node_id = ?");
        if (!selectStmtResult)
            return selectStmtResult.error();

        auto selectStmtHolder = std::move(selectStmtResult).value();
        auto& selectStmt = *selectStmtHolder;
        if (auto bindNode = selectStmt.bind(1, nodeId); !bindNode)
            return bindNode.error();

        auto stepResult = selectStmt.step();
        if (!stepResult)
            return stepResult.error();
        if (!stepResult.value())
            return Error{ErrorCode::NotFound, "Path tree node not found"};

        std::vector<float> centroid;
        centroid.reserve(embeddingValues.size());
        int64_t currentWeight = selectStmt.getInt64(1);

        auto existingBlob = selectStmt.isNull(0) ? std::vector<std::byte>() : selectStmt.getBlob(0);
        if (!existingBlob.empty() &&
            existingBlob.size() == embeddingValues.size() * sizeof(float) && currentWeight > 0) {
            centroid.resize(embeddingValues.size());
            std::memcpy(centroid.data(), existingBlob.data(), existingBlob.size());
        } else {
            centroid.assign(embeddingValues.begin(), embeddingValues.end());
            currentWeight = 0;
        }
        // Reset the SELECT cursor before executing the UPDATE/COMMIT (avoids holding WAL read
        // mark).
        selectStmtHolder->reset();

        int64_t newWeight = currentWeight + 1;
        if (currentWeight > 0) {
            const double weightFactor = static_cast<double>(currentWeight);
            for (std::size_t i = 0; i < embeddingValues.size(); ++i) {
                double updated = (centroid[i] * weightFactor + embeddingValues[i]) /
                                 static_cast<double>(newWeight);
                centroid[i] = static_cast<float>(updated);
            }
        } else {
            centroid.assign(embeddingValues.begin(), embeddingValues.end());
        }

        auto updateStmtResult =
            db.prepareCached("UPDATE path_tree_nodes "
                             "SET centroid = ?, centroid_weight = ?, last_updated = unixepoch() "
                             "WHERE node_id = ?");
        if (!updateStmtResult)
            return updateStmtResult.error();

        auto updateStmtHolder = std::move(updateStmtResult).value();
        auto& updateStmt = *updateStmtHolder;

        std::span<const std::byte> blob(reinterpret_cast<const std::byte*>(centroid.data()),
                                        centroid.size() * sizeof(float));
        if (auto bindBlob = updateStmt.bind(1, blob); !bindBlob)
            return bindBlob.error();
        if (auto bindWeight = updateStmt.bind(2, newWeight); !bindWeight)
            return bindWeight.error();
        if (auto bindNode = updateStmt.bind(3, nodeId); !bindNode)
            return bindNode.error();

        if (auto execRes = updateStmt.execute(); !execRes)
            return execRes.error();
        updateStmtHolder->reset();

        if (auto commitRes = db.execute("COMMIT"); !commitRes)
            return commitRes.error();
        txGuard.dismiss();
        return Result<void>();
    });
}

Result<std::optional<PathTreeNode>>
MetadataRepository::findPathTreeNodeByFullPath(std::string_view fullPath) {
    return executeReadQuery<std::optional<PathTreeNode>>(
        [&](Database& db) -> Result<std::optional<PathTreeNode>> {
            return findPathTreeNodeByFullPathInDb(db, fullPath);
        });
}

// ---------------------------------------------------------------------------
// Repair helpers (concrete-class only)
// ---------------------------------------------------------------------------

namespace {

struct PathTreeWindowDoc {
    int64_t id{0};
    std::string filePath;
    std::uint64_t position{0}; // documents examined before this one in the window
};

// Reads the window and fills `window`; `missing` receives the missing documents' paths.
Result<void> scanPathTreeWindowInDb(Database& db, int64_t afterId, std::size_t windowSize,
                                    MetadataRepository::PathTreeRepairWindow& window,
                                    std::vector<PathTreeWindowDoc>* missing) {
    window.lastScannedId = afterId;
    std::vector<PathTreeWindowDoc> docs;
    {
        YAMS_TRY_UNWRAP(stmtHolder, db.prepareCached("SELECT id, file_path FROM documents "
                                                     "WHERE id > ? ORDER BY id LIMIT ?"));
        auto& stmt = *stmtHolder;
        YAMS_TRY(stmt.reset());
        YAMS_TRY(stmt.bind(1, afterId));
        YAMS_TRY(stmt.bind(2, static_cast<int64_t>(windowSize)));
        while (true) {
            YAMS_TRY_UNWRAP(hasRow, stmt.step());
            if (!hasRow)
                break;
            docs.push_back({stmt.getInt64(0), stmt.isNull(1) ? std::string{} : stmt.getString(1)});
        }
    }
    if (docs.empty())
        return Result<void>();
    window.scanned = docs.size();
    window.lastScannedId = docs.back().id;

    YAMS_TRY_UNWRAP(linkHolder,
                    db.prepareCached("SELECT 1 FROM path_tree_nodes p "
                                     "JOIN path_tree_node_documents l ON l.node_id = p.node_id "
                                     "WHERE p.full_path = ? AND l.document_id = ? LIMIT 1"));
    auto& linkStmt = *linkHolder;
    for (std::size_t i = 0; i < docs.size(); ++i) {
        auto& doc = docs[i];
        doc.position = i;
        const auto leaf = repository::pathTreeLeafPath(doc.filePath);
        if (leaf.empty())
            continue; // no segments: nothing to link
        YAMS_TRY(linkStmt.reset());
        YAMS_TRY(linkStmt.bind(1, leaf));
        YAMS_TRY(linkStmt.bind(2, doc.id));
        YAMS_TRY_UNWRAP(linked, linkStmt.step());
        if (linked)
            continue;
        window.missingIds.push_back(doc.id);
        if (missing)
            missing->push_back(std::move(doc));
    }
    return Result<void>();
}

} // namespace

Result<MetadataRepository::PathTreeRepairWindow>
MetadataRepository::scanPathTreeWindow(std::int64_t afterId, std::size_t windowSize) {
    if (windowSize == 0)
        return Error{ErrorCode::InvalidArgument, "path tree scan window must be positive"};
    return executeReadQuery<PathTreeRepairWindow>(
        [&](Database& db) -> Result<PathTreeRepairWindow> {
            PathTreeRepairWindow window;
            YAMS_TRY(scanPathTreeWindowInDb(db, afterId, windowSize, window, nullptr));
            return window;
        });
}

Result<MetadataRepository::PathTreeRepairWindow>
MetadataRepository::repairPathTreeWindow(std::int64_t afterId, std::size_t windowSize,
                                         const std::function<bool()>& shouldAbort) {
    if (windowSize == 0)
        return Error{ErrorCode::InvalidArgument, "path tree scan window must be positive"};
    return executeQuery<PathTreeRepairWindow>([&](Database& db) -> Result<PathTreeRepairWindow> {
        if (auto begin = beginTransactionWithRetry(db); !begin)
            return begin.error();
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed)
                rollbackIgnoringErrors(db);
        });

        PathTreeRepairWindow window;
        std::vector<PathTreeWindowDoc> missing;
        YAMS_TRY(scanPathTreeWindowInDb(db, afterId, windowSize, window, &missing));

        for (std::size_t k = 0; k < missing.size(); ++k) {
            const auto& doc = missing[k];
            if (shouldAbort && shouldAbort()) {
                // Report only what was handled; the next window starts at this document.
                window.aborted = true;
                window.scanned = doc.position;
                window.lastScannedId = doc.id - 1;
                window.missingIds.resize(k);
                break;
            }
            YAMS_TRY(db.execute("SAVEPOINT yams_path_tree_repair"));
            DocumentInfo info;
            info.id = doc.id;
            info.filePath = doc.filePath;
            auto upsert = repository::upsertPathTreeForDocumentInTransaction(db, info, doc.id);
            if (upsert) {
                YAMS_TRY(db.execute("RELEASE SAVEPOINT yams_path_tree_repair"));
                ++window.repaired;
            } else {
                (void)db.execute("ROLLBACK TO SAVEPOINT yams_path_tree_repair");
                (void)db.execute("RELEASE SAVEPOINT yams_path_tree_repair");
                ++window.failed;
                spdlog::warn("Path tree repair: failed for '{}': {}", doc.filePath,
                             upsert.error().message);
            }
        }

        if (auto commit = commitOrRollback(db); !commit)
            return commit.error();
        committed = true;
        return window;
    });
}

Result<uint64_t> MetadataRepository::countDocsMissingPathTree() {
    constexpr std::size_t kCountWindow = 1000;
    return executeReadQuery<uint64_t>([&](Database& db) -> Result<uint64_t> {
        uint64_t missing = 0;
        int64_t cursor = 0;
        while (true) {
            PathTreeRepairWindow window;
            YAMS_TRY(scanPathTreeWindowInDb(db, cursor, kCountWindow, window, nullptr));
            missing += window.missingIds.size();
            if (window.scanned < kCountWindow)
                return missing;
            cursor = window.lastScannedId;
        }
    });
}

Result<std::vector<PathTreeNode>>
MetadataRepository::listPathTreeChildren(std::string_view fullPath, std::size_t limit) {
    return executeReadQuery<std::vector<PathTreeNode>>(
        [&](Database& db) -> Result<std::vector<PathTreeNode>> {
            bool isRoot = fullPath.empty() || fullPath == "/";
            int64_t parentId = kPathTreeNullParent;

            if (!isRoot) {
                auto parentRes = findPathTreeNodeByFullPathInDb(db, fullPath);
                if (!parentRes)
                    return parentRes.error();
                const auto& parentOpt = parentRes.value();
                if (!parentOpt)
                    return std::vector<PathTreeNode>{};
                parentId = parentOpt->id;
            }

            std::string sql = "SELECT node_id, parent_id, path_segment, full_path, doc_count, "
                              "centroid_weight, centroid "
                              "FROM path_tree_nodes ";
            if (isRoot) {
                sql += "WHERE parent_id IS NULL ";
            } else {
                sql += "WHERE parent_id = ? ";
            }
            sql += "ORDER BY doc_count DESC, path_segment ASC ";
            if (limit > 0)
                sql += "LIMIT ?";

            auto stmtResult = db.prepare(sql);
            if (!stmtResult)
                return stmtResult.error();

            auto stmt = std::move(stmtResult).value();
            int bindIndex = 1;
            if (!isRoot) {
                if (auto bindParent = stmt.bind(bindIndex++, parentId); !bindParent)
                    return bindParent.error();
            }
            if (limit > 0) {
                if (auto bindLimit = stmt.bind(bindIndex, static_cast<int64_t>(limit)); !bindLimit)
                    return bindLimit.error();
            }

            std::vector<PathTreeNode> children;
            while (true) {
                auto step = stmt.step();
                if (!step)
                    return step.error();
                if (!step.value())
                    break;
                children.push_back(mapPathTreeNodeRow(stmt));
            }
            return children;
        });
}

Result<void> MetadataRepository::upsertPathTreeForDocumentsBatch(
    std::span<const std::pair<const DocumentInfo*, int64_t>> items) {
    if (items.empty()) {
        return Result<void>();
    }
    return executeQuery<void>([&](Database& db) -> Result<void> {
        YAMS_TRY(beginTransactionWithRetry(db));
        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        for (const auto& [info, docId] : items) {
            if (!info || info->filePath.empty()) {
                continue;
            }
            YAMS_TRY(db.execute("SAVEPOINT yams_batch_path_tree"));
            auto upsert = repository::upsertPathTreeForDocumentInTransaction(db, *info, docId);
            if (upsert) {
                YAMS_TRY(db.execute("RELEASE SAVEPOINT yams_batch_path_tree"));
            } else {
                (void)db.execute("ROLLBACK TO SAVEPOINT yams_batch_path_tree");
                (void)db.execute("RELEASE SAVEPOINT yams_batch_path_tree");
                spdlog::debug("Failed to update path tree for {}: {}", info->filePath,
                              upsert.error().message);
            }
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return Result<void>();
    });
}

Result<void> MetadataRepository::upsertPathTreeForDocument(const DocumentInfo& info,
                                                           int64_t documentId, bool isNewDocument,
                                                           std::span<const float> embeddingValues) {
    if (info.filePath.empty())
        return Result<void>();

    auto segments = splitPathSegments(info.filePath);
    if (segments.empty())
        return Result<void>();

    return executeQuery<void>([&](Database& db) -> Result<void> {
        auto beginResult = beginTransactionWithRetry(db);
        if (!beginResult) {
            return beginResult.error();
        }

        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        const bool isAbsolute = !info.filePath.empty() && info.filePath.front() == '/';

        auto findStmtRes =
            db.prepareCached("SELECT node_id, parent_id, path_segment, full_path, doc_count, "
                             "centroid_weight, centroid FROM path_tree_nodes "
                             "WHERE parent_id IS ? AND path_segment = ?");
        if (!findStmtRes)
            return findStmtRes.error();
        auto findStmtHolder = std::move(findStmtRes).value();
        auto& findStmt = *findStmtHolder;

        auto insertStmtRes =
            db.prepareCached("INSERT OR IGNORE INTO path_tree_nodes "
                             "(parent_id, path_segment, full_path) VALUES (?, ?, ?)");
        if (!insertStmtRes)
            return insertStmtRes.error();
        auto insertStmtHolder = std::move(insertStmtRes).value();
        auto& insertStmt = *insertStmtHolder;

        auto selectStmtRes = db.prepareCached("SELECT node_id, parent_id, path_segment, full_path, "
                                              "doc_count, centroid_weight, centroid "
                                              "FROM path_tree_nodes WHERE full_path = ?");
        if (!selectStmtRes)
            return selectStmtRes.error();
        auto selectStmtHolder = std::move(selectStmtRes).value();
        auto& selectStmt = *selectStmtHolder;

        auto assocInsertRes = db.prepareCached(
            "INSERT OR IGNORE INTO path_tree_node_documents (node_id, document_id) "
            "VALUES (?, ?)");
        if (!assocInsertRes)
            return assocInsertRes.error();
        auto assocStmtHolder = std::move(assocInsertRes).value();
        auto& assocStmt = *assocStmtHolder;

        auto docCountRes =
            db.prepareCached("UPDATE path_tree_nodes "
                             "SET doc_count = doc_count + 1, last_updated = unixepoch() "
                             "WHERE node_id = ?");
        if (!docCountRes)
            return docCountRes.error();
        auto docCountStmtHolder = std::move(docCountRes).value();
        auto& docCountStmt = *docCountStmtHolder;

        auto centroidSelectRes = db.prepareCached(
            "SELECT centroid, centroid_weight FROM path_tree_nodes WHERE node_id = ?");
        if (!centroidSelectRes)
            return centroidSelectRes.error();
        auto centroidSelStmtHolder = std::move(centroidSelectRes).value();
        auto& centroidSelStmt = *centroidSelStmtHolder;

        auto centroidUpdateRes =
            db.prepareCached("UPDATE path_tree_nodes "
                             "SET centroid = ?, centroid_weight = ?, last_updated = unixepoch() "
                             "WHERE node_id = ?");
        if (!centroidUpdateRes)
            return centroidUpdateRes.error();
        auto centroidUpdStmtHolder = std::move(centroidUpdateRes).value();
        auto& centroidUpdStmt = *centroidUpdStmtHolder;

        int64_t parentNodeId = kPathTreeNullParent;
        std::string currentPath = isAbsolute ? std::string("/") : std::string{};

        for (const auto& part : segments) {
            if (!currentPath.empty() && currentPath.back() != '/')
                currentPath.push_back('/');
            currentPath += part;

            findStmt.reset();
            if (parentNodeId == kPathTreeNullParent) {
                if (auto b = findStmt.bind(1, nullptr); !b)
                    return b.error();
            } else {
                if (auto b = findStmt.bind(1, parentNodeId); !b)
                    return b.error();
            }
            if (auto b = findStmt.bind(2, part); !b)
                return b.error();

            auto stepRes = findStmt.step();
            if (!stepRes)
                return stepRes.error();

            int64_t nodeId = 0;
            bool found = stepRes.value();
            if (found) {
                nodeId = findStmt.getInt64(0);
            } else {
                insertStmt.reset();
                if (auto b = bindParentId(insertStmt, 1, parentNodeId); !b)
                    return b.error();
                if (auto b = insertStmt.bind(2, part); !b)
                    return b.error();
                if (auto b = insertStmt.bind(3, currentPath); !b)
                    return b.error();
                if (auto execRes = insertStmt.execute(); !execRes)
                    return execRes.error();

                selectStmt.reset();
                if (auto b = selectStmt.bind(1, currentPath); !b)
                    return b.error();
                auto selRes = selectStmt.step();
                if (!selRes)
                    return selRes.error();
                if (!selRes.value())
                    return Error{ErrorCode::Unknown, "Failed to fetch inserted path tree node"};
                nodeId = selectStmt.getInt64(0);
            }

            if (isNewDocument) {
                assocStmt.reset();
                if (auto b = assocStmt.bind(1, nodeId); !b)
                    return b.error();
                if (auto b = assocStmt.bind(2, documentId); !b)
                    return b.error();
                if (auto execRes = assocStmt.execute(); !execRes)
                    return execRes.error();

                if (db.changes() > 0) {
                    docCountStmt.reset();
                    if (auto b = docCountStmt.bind(1, nodeId); !b)
                        return b.error();
                    if (auto execRes = docCountStmt.execute(); !execRes)
                        return execRes.error();
                }
            }

            if (!embeddingValues.empty()) {
                centroidSelStmt.reset();
                if (auto b = centroidSelStmt.bind(1, nodeId); !b)
                    return b.error();
                auto cStepRes = centroidSelStmt.step();
                if (!cStepRes)
                    return cStepRes.error();
                if (!cStepRes.value())
                    return Error{ErrorCode::NotFound, "Path tree node not found"};

                int64_t currentWeight = centroidSelStmt.getInt64(1);
                bool hasBlob = !centroidSelStmt.isNull(0);

                std::size_t dimCount = embeddingValues.size();
                std::vector<float> centroid;
                centroid.reserve(dimCount);

                if (hasBlob && currentWeight > 0) {
                    auto blob = centroidSelStmt.getBlob(0);
                    if (blob.size() == dimCount * sizeof(float)) {
                        centroid.resize(dimCount);
                        std::memcpy(centroid.data(), blob.data(), blob.size());
                    } else {
                        centroid.assign(embeddingValues.begin(), embeddingValues.end());
                        currentWeight = 0;
                    }
                } else {
                    centroid.assign(embeddingValues.begin(), embeddingValues.end());
                    currentWeight = 0;
                }

                int64_t newWeight = currentWeight + 1;
                if (currentWeight > 0) {
                    const double weightFactor = static_cast<double>(currentWeight);
                    for (std::size_t i = 0; i < dimCount; ++i) {
                        double updated = (centroid[i] * weightFactor + embeddingValues[i]) /
                                         static_cast<double>(newWeight);
                        centroid[i] = static_cast<float>(updated);
                    }
                }

                centroidUpdStmt.reset();
                std::span<const std::byte> blob(reinterpret_cast<const std::byte*>(centroid.data()),
                                                centroid.size() * sizeof(float));
                if (auto b = centroidUpdStmt.bind(1, blob); !b)
                    return b.error();
                if (auto b = centroidUpdStmt.bind(2, newWeight); !b)
                    return b.error();
                if (auto b = centroidUpdStmt.bind(3, nodeId); !b)
                    return b.error();
                if (auto execRes = centroidUpdStmt.execute(); !execRes)
                    return execRes.error();
            }

            parentNodeId = nodeId;
        }

        YAMS_TRY(commitOrRollback(db));
        committed = true;
        return Result<void>();
    });
}

Result<void> MetadataRepository::removePathTreeForDocument(const DocumentInfo& info,
                                                           int64_t documentId,
                                                           std::span<const float> embeddingValues) {
    if (info.filePath.empty())
        return Result<void>();

    auto segments = splitPathSegments(info.filePath);
    if (segments.empty())
        return Result<void>();

    return executeQuery<void>([&](Database& db) -> Result<void> {
        auto beginResult = beginTransactionWithRetry(db);
        if (!beginResult) {
            return beginResult.error();
        }

        bool committed = false;
        auto rollback = scope_exit([&] {
            if (!committed) {
                rollbackIgnoringErrors(db);
            }
        });

        int64_t parentNodeId = kPathTreeNullParent;
        std::vector<int64_t> pathNodeIds;
        pathNodeIds.reserve(segments.size());

        for (const auto& part : segments) {
            auto nodeResult = findPathTreeNodeInDb(db, parentNodeId, part);
            if (!nodeResult)
                return nodeResult.error();

            if (!nodeResult.value()) {
                return Result<void>();
            }

            pathNodeIds.push_back(nodeResult.value()->id);
            parentNodeId = nodeResult.value()->id;
        }

        auto deleteAssocStmtResult = db.prepareCached(
            "DELETE FROM path_tree_node_documents WHERE node_id = ? AND document_id = ?");
        if (!deleteAssocStmtResult)
            return deleteAssocStmtResult.error();
        auto& deleteAssocStmt = *deleteAssocStmtResult.value();

        auto decrementStmtResult =
            db.prepareCached("UPDATE path_tree_nodes "
                             "SET doc_count = MAX(0, doc_count - 1), last_updated = unixepoch() "
                             "WHERE node_id = ?");
        if (!decrementStmtResult)
            return decrementStmtResult.error();
        auto& decrementStmt = *decrementStmtResult.value();

        std::optional<CachedStatement> selectCentroidCached;
        std::optional<CachedStatement> clearCentroidCached;
        std::optional<CachedStatement> updateCentroidCached;
        if (!embeddingValues.empty()) {
            auto selectCentroidStmtResult = db.prepareCached(
                "SELECT centroid, centroid_weight FROM path_tree_nodes WHERE node_id = ?");
            if (!selectCentroidStmtResult)
                return selectCentroidStmtResult.error();
            selectCentroidCached.emplace(std::move(selectCentroidStmtResult).value());

            auto clearCentroidStmtResult = db.prepareCached(
                "UPDATE path_tree_nodes "
                "SET centroid = NULL, centroid_weight = 0, last_updated = unixepoch() "
                "WHERE node_id = ?");
            if (!clearCentroidStmtResult)
                return clearCentroidStmtResult.error();
            clearCentroidCached.emplace(std::move(clearCentroidStmtResult).value());

            auto updateCentroidStmtResult = db.prepareCached(
                "UPDATE path_tree_nodes "
                "SET centroid = ?, centroid_weight = ?, last_updated = unixepoch() "
                "WHERE node_id = ?");
            if (!updateCentroidStmtResult)
                return updateCentroidStmtResult.error();
            updateCentroidCached.emplace(std::move(updateCentroidStmtResult).value());
        }

        auto checkDeleteStmtResult = db.prepareCached(
            "SELECT doc_count, "
            "(SELECT COUNT(*) FROM path_tree_nodes WHERE parent_id = ?) as child_count "
            "FROM path_tree_nodes WHERE node_id = ?");
        if (!checkDeleteStmtResult)
            return checkDeleteStmtResult.error();
        auto& checkDeleteStmt = *checkDeleteStmtResult.value();

        auto deleteNodeStmtResult =
            db.prepareCached("DELETE FROM path_tree_nodes WHERE node_id = ?");
        if (!deleteNodeStmtResult)
            return deleteNodeStmtResult.error();
        auto& deleteNodeStmt = *deleteNodeStmtResult.value();

        for (auto it = pathNodeIds.rbegin(); it != pathNodeIds.rend(); ++it) {
            const int64_t nodeId = *it;

            if (auto resetResult = deleteAssocStmt.reset(); !resetResult)
                return resetResult.error();
            if (auto bindNode = deleteAssocStmt.bind(1, nodeId); !bindNode)
                return bindNode.error();
            if (auto bindDoc = deleteAssocStmt.bind(2, documentId); !bindDoc)
                return bindDoc.error();
            if (auto execResult = deleteAssocStmt.execute(); !execResult)
                return execResult.error();

            const bool removedAssociation = db.changes() > 0;
            if (!removedAssociation) {
                return Error{ErrorCode::DatabaseError,
                             "path-tree: resolved node on a document path lost its document "
                             "association before removal"};
            }

            if (auto resetResult = decrementStmt.reset(); !resetResult)
                return resetResult.error();
            if (auto bindNode = decrementStmt.bind(1, nodeId); !bindNode)
                return bindNode.error();
            if (auto execResult = decrementStmt.execute(); !execResult)
                return execResult.error();

            if (embeddingValues.empty()) {
                continue;
            }

            auto& selectCentroidStmt = **selectCentroidCached;
            auto& clearCentroidStmt = **clearCentroidCached;
            auto& updateCentroidStmt = **updateCentroidCached;

            if (auto resetResult = selectCentroidStmt.reset(); !resetResult)
                return resetResult.error();
            if (auto bindNode = selectCentroidStmt.bind(1, nodeId); !bindNode)
                return bindNode.error();

            auto stepRes = selectCentroidStmt.step();
            if (!stepRes)
                return stepRes.error();
            if (!stepRes.value()) {
                continue;
            }

            std::vector<float> centroid;
            const int64_t currentWeight = selectCentroidStmt.getInt64(1);
            if (!selectCentroidStmt.isNull(0)) {
                centroid = blobToFloatVector(selectCentroidStmt.getBlob(0));
            }

            if (currentWeight <= 1) {
                if (auto resetResult = clearCentroidStmt.reset(); !resetResult)
                    return resetResult.error();
                if (auto bindNode = clearCentroidStmt.bind(1, nodeId); !bindNode)
                    return bindNode.error();
                if (auto execResult = clearCentroidStmt.execute(); !execResult)
                    return execResult.error();
                continue;
            }

            YAMS_DCHECK(centroid.size() == embeddingValues.size(),
                        "path-tree: centroid dimension must match removed embedding dimension");
            if (centroid.size() != embeddingValues.size()) {
                continue;
            }

            const int64_t newWeight = currentWeight - 1;
            const double oldWeightFactor = static_cast<double>(currentWeight);
            const double newWeightFactor = static_cast<double>(newWeight);
            for (std::size_t i = 0; i < embeddingValues.size(); ++i) {
                double updated =
                    (centroid[i] * oldWeightFactor - embeddingValues[i]) / newWeightFactor;
                centroid[i] = static_cast<float>(updated);
            }

            if (auto resetResult = updateCentroidStmt.reset(); !resetResult)
                return resetResult.error();
            std::span<const std::byte> blob(reinterpret_cast<const std::byte*>(centroid.data()),
                                            centroid.size() * sizeof(float));
            if (auto bindBlob = updateCentroidStmt.bind(1, blob); !bindBlob)
                return bindBlob.error();
            if (auto bindWeight = updateCentroidStmt.bind(2, newWeight); !bindWeight)
                return bindWeight.error();
            if (auto bindNode = updateCentroidStmt.bind(3, nodeId); !bindNode)
                return bindNode.error();
            if (auto execResult = updateCentroidStmt.execute(); !execResult)
                return execResult.error();
        }

        for (size_t i = 0; i < pathNodeIds.size(); ++i) {
            const size_t reverseIdx = pathNodeIds.size() - 1 - i;
            const int64_t nodeId = pathNodeIds[reverseIdx];
            const bool isFirstLevel = (reverseIdx == 0);
            if (isFirstLevel) {
                continue;
            }

            if (auto resetResult = checkDeleteStmt.reset(); !resetResult)
                return resetResult.error();
            if (auto bind1 = checkDeleteStmt.bind(1, nodeId); !bind1)
                return bind1.error();
            if (auto bind2 = checkDeleteStmt.bind(2, nodeId); !bind2)
                return bind2.error();

            auto stepRes = checkDeleteStmt.step();
            if (!stepRes)
                return stepRes.error();
            if (!stepRes.value()) {
                continue;
            }

            const int64_t docCount = checkDeleteStmt.getInt64(0);
            const int64_t childCount = checkDeleteStmt.getInt64(1);
            if (docCount != 0 || childCount != 0) {
                continue;
            }

            if (auto resetResult = deleteNodeStmt.reset(); !resetResult)
                return resetResult.error();
            if (auto bindNode = deleteNodeStmt.bind(1, nodeId); !bindNode)
                return bindNode.error();
            if (auto execResult = deleteNodeStmt.execute(); !execResult)
                return execResult.error();
        }

        auto commitResult = db.execute("COMMIT");
        if (!commitResult) {
            return commitResult.error();
        }

        committed = true;
        return Result<void>();
    });
}

// -----------------------------------------------------------------------------
// Tree-based document queries (PBI-043 integration)
// -----------------------------------------------------------------------------

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsByPathTreePrefix(std::string_view pathPrefix,
                                                  bool includeSubdirectories, int limit) {
    DocumentQueryOptions opts;
    if (!pathPrefix.empty())
        opts.pathPrefix = std::string(pathPrefix);
    opts.includeSubdirectories = includeSubdirectories;
    opts.limit = limit;
    return queryDocuments(opts);
}

namespace {

std::string normalizeDirectoryFullPath(std::string_view raw) {
    if (raw.empty()) {
        return {};
    }
    std::string normalized;
    normalized.reserve(raw.size());
    for (char ch : raw) {
        normalized.push_back(ch == '\\' ? '/' : ch);
    }
    while (normalized.size() > 1 && normalized.back() == '/') {
        normalized.pop_back();
    }
    return normalized;
}

} // namespace

Result<void> MetadataRepository::setPathTreeNodeTags(std::string_view fullPath,
                                                     const std::vector<std::string>& tags) {
    if (fullPath.empty() || tags.empty()) {
        return Result<void>{};
    }

    std::vector<std::string> cleanTags;
    cleanTags.reserve(tags.size());
    std::unordered_set<std::string> seen;
    for (const auto& rawTag : tags) {
        std::size_t start = 0;
        while (start < rawTag.size() &&
               std::isspace(static_cast<unsigned char>(rawTag[start])) != 0) {
            ++start;
        }
        std::size_t end = rawTag.size();
        while (end > start && std::isspace(static_cast<unsigned char>(rawTag[end - 1])) != 0) {
            --end;
        }
        if (end > start) {
            std::string trimmed = rawTag.substr(start, end - start);
            if (seen.insert(trimmed).second) {
                cleanTags.push_back(std::move(trimmed));
            }
        }
    }
    if (cleanTags.empty()) {
        return Result<void>{};
    }

    const std::string normalizedPath = normalizeDirectoryFullPath(fullPath);
    const auto segments = splitPathSegments(normalizedPath);
    if (segments.empty()) {
        return Result<void>{};
    }
    const bool isAbsolute = !normalizedPath.empty() && normalizedPath.front() == '/';

    auto res = executeQuery<void>([&](Database& db) -> Result<void> {
        auto beginRes = beginTransactionWithRetry(db);
        if (!beginRes) {
            return beginRes.error();
        }
        repository::ScopedRollbackGuard txGuard(db);

        int64_t parentId = kPathTreeNullParent;
        int64_t leafNodeId = 0;
        std::string curPath = isAbsolute ? std::string("/") : std::string{};
        for (const auto& seg : segments) {
            if (!curPath.empty() && curPath.back() != '/') {
                curPath.push_back('/');
            }
            curPath += seg;

            auto insStmtRes = db.prepareCached(
                "INSERT OR IGNORE INTO path_tree_nodes (parent_id, path_segment, full_path) "
                "VALUES (?, ?, ?)");
            if (!insStmtRes) {
                return insStmtRes.error();
            }
            auto& insStmt = *insStmtRes.value();
            if (auto b = bindParentId(insStmt, 1, parentId); !b) {
                return b.error();
            }
            if (auto b = insStmt.bind(2, seg); !b) {
                return b.error();
            }
            if (auto b = insStmt.bind(3, curPath); !b) {
                return b.error();
            }
            if (auto ex = insStmt.execute(); !ex) {
                return ex.error();
            }

            auto selStmtRes =
                db.prepareCached("SELECT node_id FROM path_tree_nodes WHERE full_path = ?");
            if (!selStmtRes) {
                return selStmtRes.error();
            }
            auto& selStmt = *selStmtRes.value();
            if (auto b = selStmt.bind(1, curPath); !b) {
                return b.error();
            }
            auto stepRes = selStmt.step();
            if (!stepRes || !stepRes.value()) {
                return stepRes ? Error{ErrorCode::Unknown, "Failed to resolve path_tree_nodes row"}
                               : stepRes.error();
            }
            parentId = selStmt.getInt64(0);
            leafNodeId = parentId;
        }

        auto tagStmtRes = db.prepareCached(
            "INSERT OR IGNORE INTO path_tree_node_tags (node_id, tag) VALUES (?, ?)");
        if (!tagStmtRes) {
            return tagStmtRes.error();
        }
        auto& tagStmt = *tagStmtRes.value();
        for (const auto& tag : cleanTags) {
            tagStmt.reset();
            if (auto b = tagStmt.bind(1, leafNodeId); !b) {
                return b.error();
            }
            if (auto b = tagStmt.bind(2, tag); !b) {
                return b.error();
            }
            if (auto ex = tagStmt.execute(); !ex) {
                return ex.error();
            }
        }

        if (auto commitRes = db.execute("COMMIT"); !commitRes) {
            return commitRes.error();
        }
        txGuard.dismiss();
        return Result<void>{};
    });

    if (res) {
        bumpChangeSequence(1);
        invalidateQueryCache();
    }
    return res;
}

Result<std::vector<DirectoryTagEntry>>
MetadataRepository::listPathTreeDirectoriesWithTags(std::size_t maxDirs) {
    return executeReadQuery<std::vector<DirectoryTagEntry>>(
        [&](Database& db) -> Result<std::vector<DirectoryTagEntry>> {
            std::unordered_map<int64_t, std::size_t> idToIndex;
            std::vector<DirectoryTagEntry> entries;

            std::string sql =
                "SELECT n.node_id, n.full_path, n.doc_count "
                "FROM path_tree_nodes n "
                "WHERE n.node_id IN ("
                "    SELECT DISTINCT parent_id FROM path_tree_nodes WHERE parent_id IS NOT NULL "
                "    UNION "
                "    SELECT node_id FROM path_tree_node_tags"
                ") "
                "ORDER BY n.doc_count DESC, n.full_path ASC";
            if (maxDirs > 0) {
                sql += " LIMIT ?";
            }

            auto nodeStmtRes = db.prepare(sql);
            if (!nodeStmtRes) {
                return nodeStmtRes.error();
            }
            auto nodeStmt = std::move(nodeStmtRes).value();
            if (maxDirs > 0) {
                if (auto b = nodeStmt.bind(1, static_cast<int64_t>(maxDirs)); !b) {
                    return b.error();
                }
            }
            while (true) {
                auto step = nodeStmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                const int64_t nodeId = nodeStmt.getInt64(0);
                DirectoryTagEntry e;
                e.fullPath = nodeStmt.getString(1);
                e.docCount = nodeStmt.getInt64(2);
                idToIndex.emplace(nodeId, entries.size());
                entries.push_back(std::move(e));
            }

            if (entries.empty()) {
                return entries;
            }

            auto tagStmtRes =
                db.prepare("SELECT node_id, tag FROM path_tree_node_tags ORDER BY node_id, tag");
            if (!tagStmtRes) {
                return entries; // Older DB without v54 table degrades gracefully
            }
            auto tagStmt = std::move(tagStmtRes).value();
            while (true) {
                auto step = tagStmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                const int64_t nodeId = tagStmt.getInt64(0);
                if (auto it = idToIndex.find(nodeId); it != idToIndex.end()) {
                    entries[it->second].tags.push_back(tagStmt.getString(1));
                }
            }
            return entries;
        });
}

Result<std::vector<DocumentInfo>>
MetadataRepository::findDocumentsByDirectoryTag(std::string_view tag, int limit) {
    if (tag.empty()) {
        return std::vector<DocumentInfo>{};
    }

    auto dirPathsRes = executeReadQuery<std::vector<std::string>>(
        [&](Database& db) -> Result<std::vector<std::string>> {
            auto stmtRes = db.prepare("SELECT n.full_path FROM path_tree_nodes n "
                                      "JOIN path_tree_node_tags t ON t.node_id = n.node_id "
                                      "WHERE t.tag = ? ORDER BY n.full_path ASC");
            if (!stmtRes) {
                return std::vector<std::string>{};
            }
            auto stmt = std::move(stmtRes).value();
            if (auto b = stmt.bind(1, tag); !b) {
                return b.error();
            }
            std::vector<std::string> paths;
            while (true) {
                auto step = stmt.step();
                if (!step) {
                    return step.error();
                }
                if (!step.value()) {
                    break;
                }
                paths.push_back(stmt.getString(0));
            }
            return paths;
        });
    if (!dirPathsRes) {
        return dirPathsRes.error();
    }
    if (dirPathsRes.value().empty()) {
        return std::vector<DocumentInfo>{};
    }

    std::vector<DocumentInfo> out;
    std::unordered_set<int64_t> seenDocIds;
    for (const auto& dirPath : dirPathsRes.value()) {
        auto docsRes = findDocumentsByPathTreePrefix(dirPath, true, limit);
        if (!docsRes) {
            return docsRes.error();
        }
        for (auto& doc : docsRes.value()) {
            if (seenDocIds.insert(doc.id).second) {
                out.push_back(std::move(doc));
                if (limit > 0 && static_cast<int>(out.size()) >= limit) {
                    return out;
                }
            }
        }
    }
    return out;
}

} // namespace yams::metadata
