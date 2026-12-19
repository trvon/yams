#pragma once

#include <string>

#include <yams/metadata/document_metadata.h>

namespace yams::metadata {

struct PathDerivedValues {
    std::string normalizedPath;
    std::string pathPrefix;
    std::string reversePath;
    std::string pathHash;
    std::string parentHash;
    int pathDepth{0};
};

/**
 * @brief Normalize a path using the same slash/canonicalization rules as
 * computePathDerivedValues() without computing SHA-256 hashes or depth.
 */
std::string normalizeStoredPath(const std::string& filePath);

/**
 * @brief Compute normalized path metadata used for fast lookup.
 */
PathDerivedValues computePathDerivedValues(const std::string& filePath);

/**
 * @brief Populate DocumentInfo path-derived fields from filePath.
 *
 * Updates filePath to the normalized path and fills pathPrefix, reversePath, pathHash,
 * parentHash, and pathDepth using the same derivation as computePathDerivedValues().
 */
void populatePathDerivedFields(DocumentInfo& info);

} // namespace yams::metadata
