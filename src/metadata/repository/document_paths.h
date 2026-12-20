#pragma once

#include <nlohmann/json_fwd.hpp>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yams/core/types.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/path_utils.h>

#include "document_query_filters.hpp"

namespace yams::metadata {
class Database;

namespace repository {

struct ExistingPathHead {
    bool exists{false};
    int64_t documentId{0};
    int64_t revision{0};
    bool deleted{false};
};

struct PathProtectionResult {
    std::vector<std::string> mergedLockedKeys;
    std::vector<std::pair<std::string, std::string>> inheritedMetadata;
};

/// Canonical path-protection evaluator: validates yams:immutable and yams:locked_keys on an
/// active head's metadata JSON, merges locked keys, and collects inheritable series metadata
/// omitted by incomingTags.
Result<PathProtectionResult> validateAndMergePathProtection(
    const nlohmann::json& prevMeta, std::string_view normalizedPath,
    const std::vector<std::pair<std::string, MetadataValue>>* incomingTags);

// A read projection, not a second content store. Explicit local path heads
// override canonical document paths; legacy rows remain readable until indexed.
// When topKLimit > 0 and an ordering flag is set (and the outer query has no
// additional filtering beyond expiry / pushed metadata filters), each UNION ALL
// branch pushes down its own ORDER BY + LIMIT so SQLite avoids full-table scans
// and temp B-tree sorts.
std::string documentPathQueryCte(
    bool currentOnly, bool includeExpired = false, bool hasExpiresAt = true, int topKLimit = 0,
    bool orderByIndexedDesc = false, bool orderByNameAsc = false,
    const std::vector<std::pair<std::string, std::string>>* metadataFilters = nullptr,
    std::vector<BindParam>* cteParams = nullptr, std::span<const int64_t> documentIds = {},
    bool includeLegacyPathless = true, bool includeHistoricalVersions = true);

// Upsert a single document_path_heads row inside an already-active write transaction.
Result<void> upsertDocumentPathHeadInTransaction(
    Database& db, const DocumentInfo& info, int64_t documentId,
    const std::vector<std::pair<std::string, MetadataValue>>* metadata,
    const PathDerivedValues& derived, const ExistingPathHead* knownHead = nullptr,
    bool skipLegacyVersionLookup = false, bool hasExpiresAt = true);

// Apply metadata key updates/removals to every live document_path_heads row for documentId
// inside an already-active write transaction.
Result<void> applyDocumentPathMetadataInTransaction(
    Database& db, int64_t documentId,
    const std::vector<std::pair<std::string, std::optional<std::string>>>& changes,
    bool hasExpiresAt = true);

} // namespace repository
} // namespace yams::metadata
