#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>
#include <yams/core/types.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/path_utils.h>

namespace yams::metadata {
class Database;

namespace repository {

// A read projection, not a second content store. Explicit local path heads
// override canonical document paths; legacy rows remain readable until indexed.
// When topKLimit > 0 and an ordering flag is set (and the outer query has no
// additional filtering beyond expiry), each UNION ALL branch pushes down its
// own ORDER BY + LIMIT so SQLite avoids full-table scans and temp B-tree sorts.
std::string documentPathQueryCte(bool currentOnly, bool includeExpired = false,
                                 bool hasExpiresAt = true, int topKLimit = 0,
                                 bool orderByIndexedDesc = false, bool orderByNameAsc = false);

// Upsert a single document_path_heads row inside an already-active write transaction.
Result<void> upsertDocumentPathHeadInTransaction(
    Database& db, const DocumentInfo& info, int64_t documentId,
    const std::vector<std::pair<std::string, MetadataValue>>* metadata,
    const PathDerivedValues& derived);

} // namespace repository
} // namespace yams::metadata
