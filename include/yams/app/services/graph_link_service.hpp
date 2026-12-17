#pragma once

#include <yams/core/types.h>

#include <filesystem>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace yams::app::services {

// Endpoint classification for `yams graph link <src> --rel <relation> <dst>` and the daemon
// GraphLink/GraphUnlink RPCs.
enum class GraphLinkRefKind {
    KnownNodeKey,
    HashCandidate,
    DocumentNameOrPath,
};

// True for Windows drive-letter paths like "C:\foo", "c:/foo", or "C:".
bool isWindowsDrivePath(std::string_view value);

// True when `ref` starts with a known YAMS KG node key prefix (doc:, blob:, path:, tag:, entity:,
// nl_entity:, topology:, segment:) with a non-empty suffix, and is not a Windows drive path.
bool hasKnownGraphNodeKeyPrefix(std::string_view ref);

// True when `ref` looks like an arbitrary `<prefix>:<suffix>` KG node key suitable for fallback
// lookup after document resolution returns NotFound (guards Windows drive paths and path strings).
bool isFallbackGraphNodeKeyCandidate(std::string_view ref);

GraphLinkRefKind classifyGraphLinkEndpoint(std::string_view ref);

// Normalize a relation via yams::metadata::normalizeRelationName; fails when empty.
Result<std::string> normalizeGraphLinkRelation(std::string_view relation);

// Validate that an edge weight is finite and non-negative (>= 0.0).
Result<float> validateGraphLinkWeight(float weight);

// Build edge properties JSON from optional namespace, note, and repeatable key=value pairs.
// Returns empty string when no properties are present (keeping the edge un-namespaced).
Result<std::string> buildGraphLinkPropertiesJson(std::string_view ns, std::string_view note,
                                                 const std::vector<std::string>& propPairs);
Result<std::string> buildGraphLinkPropertiesJsonFromPairs(
    std::string_view ns, std::string_view note,
    const std::vector<std::pair<std::string, std::string>>& properties);

// Resolve the effective edge namespace: explicit `ns` wins, otherwise an `ns` entry in the
// built properties JSON (e.g. --prop ns=audit) is used.
Result<std::string> effectiveGraphLinkNamespace(std::string_view ns,
                                                std::string_view propertiesJson);

// Names to try, in order, for document endpoint lookup: the path as ingestion stores it
// (absolute, resolved against cwd), then the name as given for file-name and suffix matches.
std::vector<std::string> buildGraphDocumentNameCandidates(const std::string& name,
                                                          const std::filesystem::path& cwd);

} // namespace yams::app::services
