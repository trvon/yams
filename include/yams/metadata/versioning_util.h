#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>
#include <yams/metadata/document_metadata.h>

namespace yams::metadata {

class IMetadataRepository;
class MetadataRepository;

/// Retains the newest versions in each document series. A value of one always
/// preserves the current version, even if version metadata is malformed.
struct VersionRetentionPolicy {
    std::size_t keepLatest{1};
    std::optional<std::string> seriesKey{};
    /// Optional cap on candidates returned (0 = unlimited). When set, limits the
    /// over-cap series SQL lookup and stops hydrating further series once reached.
    std::size_t maxCandidates{0};
};

struct VersionRetentionCandidate {
    DocumentInfo document;
    int64_t version{0};
    std::string seriesKey;
};

struct DocumentVersionEntry {
    DocumentInfo document;
    int64_t version{0}; // 0 when legacy row lacks explicit version metadata
};

/// Returns superseded document versions that are safe to remove. This is
/// selection only; callers must delete through DocumentService so all derived
/// indexes and content references are cleaned up consistently.
Result<std::vector<VersionRetentionCandidate>>
selectVersionRetentionCandidates(IMetadataRepository& repo, const VersionRetentionPolicy& policy);

/// Collects all indexed versions matching a logical name, file name, or exact path
/// (with currentPathsOnly = false, without cross-directory LIKE '%basename' fallback).
/// Returned entries are sorted ascending by (version, indexedTime, id).
Result<std::vector<DocumentVersionEntry>>
collectDocumentVersionHistory(IMetadataRepository& repo, const std::string& nameOrPath);

/// Resolves a 1-based version number for a logical name, file name, or exact path.
/// Prefers explicit `version` metadata == requestedVersion; falls back to 1-based ordinal
/// index when legacy rows lack `version` metadata.
Result<std::string> resolveDocumentVersionHash(IMetadataRepository& repo,
                                               const std::string& nameOrPath,
                                               int64_t requestedVersion);

int64_t applyPathSeriesVersioning(MetadataRepository& repo, const std::string& filePath,
                                  int64_t newDocumentId,
                                  std::optional<DocumentInfo> prevLatestHint = std::nullopt,
                                  bool insertVersionEdge = true);

} // namespace yams::metadata
