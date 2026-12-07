// Copyright 2025 YAMS Project
// SPDX-License-Identifier: GPL-3.0-or-later

#include <spdlog/spdlog.h>
#include <algorithm>
#include <unordered_map>
#include <unordered_set>
#include <yams/metadata/tree_differ.h>

namespace yams::metadata {

namespace {

/**
 * @brief Simple glob pattern matcher (supports * wildcard)
 */
bool matchesPattern(std::string_view path, std::string_view pattern) {
    // Simple implementation: * matches any sequence
    // For production, consider using std::regex or fnmatch
    if (pattern.empty())
        return false;
    if (pattern == "*")
        return true;

    // Check for prefix/suffix patterns
    if (pattern.back() == '*') {
        std::string_view prefix = pattern.substr(0, pattern.size() - 1);
        return path.substr(0, prefix.size()) == prefix;
    }
    if (pattern.front() == '*') {
        std::string_view suffix = pattern.substr(1);
        if (path.size() >= suffix.size()) {
            return path.substr(path.size() - suffix.size()) == suffix;
        }
        return false;
    }

    // Exact match
    return path == pattern;
}

struct ScopedHashGuard {
    std::unordered_set<std::string>& set;
    std::string key;
    bool active = false;

    ScopedHashGuard(std::unordered_set<std::string>& s, std::string k) : set(s), key(std::move(k)) {
        active = set.insert(key).second;
    }

    ~ScopedHashGuard() {
        if (active) {
            set.erase(key);
        }
    }

    ScopedHashGuard(const ScopedHashGuard&) = delete;
    ScopedHashGuard& operator=(const ScopedHashGuard&) = delete;
};

} // anonymous namespace

Result<DiffResult> TreeDiffer::computeDiff(const TreeNode& baseTree, const TreeNode& targetTree,
                                           const DiffOptions& options) {
    DiffResult result;

    try {
        // Optimization: if tree hashes are identical, no changes
        if (options.compareSubtrees) {
            std::string baseHash = baseTree.computeHash();
            std::string targetHash = targetTree.computeHash();
            if (baseHash == targetHash) {
                spdlog::debug("Tree hashes match, no changes detected");
                return result;
            }
        }

        // Recursively diff trees via O(N+M) sorted merge
        std::unordered_set<std::string> activeBaseHashes;
        std::unordered_set<std::string> activeTargetHashes;
        auto diffStatus = diffTrees(baseTree, targetTree, "", result, options, 0, activeBaseHashes,
                                    activeTargetHashes);
        if (!diffStatus) {
            return diffStatus.error();
        }

        // Detect renames if enabled
        if (options.detectRenames) {
            detectRenames(result);
        }

        // Compute summary statistics
        for (const auto& change : result.changes) {
            switch (change.type) {
                case ChangeType::Added:
                    if (change.isDirectory) {
                        result.dirsAdded++;
                    } else {
                        result.filesAdded++;
                    }
                    break;
                case ChangeType::Deleted:
                    if (change.isDirectory) {
                        result.dirsDeleted++;
                    } else {
                        result.filesDeleted++;
                    }
                    break;
                case ChangeType::Modified:
                    result.filesModified++;
                    break;
                case ChangeType::Renamed:
                case ChangeType::Moved:
                    result.filesRenamed++;
                    break;
            }
        }

        spdlog::debug("Diff computed: +{} -{} ~{} renamed:{}", result.filesAdded,
                      result.filesDeleted, result.filesModified, result.filesRenamed);

        return result;
    } catch (const std::exception& e) {
        return Error{ErrorCode::Unknown, fmt::format("Failed to compute diff: {}", e.what())};
    }
}

Result<DiffResult> TreeDiffer::computeDiffFromData(std::span<const uint8_t> baseData,
                                                   std::span<const uint8_t> targetData,
                                                   const DiffOptions& options) {
    // Deserialize base tree
    auto baseResult = TreeNode::deserialize(baseData);
    if (!baseResult.has_value()) {
        return Error{baseResult.error().code, fmt::format("Failed to deserialize base tree: {}",
                                                          baseResult.error().message)};
    }

    // Deserialize target tree
    auto targetResult = TreeNode::deserialize(targetData);
    if (!targetResult.has_value()) {
        return Error{targetResult.error().code, fmt::format("Failed to deserialize target tree: {}",
                                                            targetResult.error().message)};
    }

    return computeDiff(baseResult.value(), targetResult.value(), options);
}

Result<void> TreeDiffer::collectSubtreeEntries(const TreeEntry& dirEntry,
                                               const std::string& fullPath, ChangeType changeType,
                                               DiffResult& result, const DiffOptions& options,
                                               std::size_t depth,
                                               std::unordered_set<std::string>& activeHashes) {
    auto emitDirSelf = [&]() {
        if (changeType == ChangeType::Added) {
            result.changes.emplace_back(ChangeType::Added, "", fullPath, "", dirEntry.hash,
                                        dirEntry.mode, true, dirEntry.size);
        } else {
            result.changes.emplace_back(ChangeType::Deleted, fullPath, "", dirEntry.hash, "",
                                        dirEntry.mode, true, dirEntry.size);
        }
    };

    if (!options.subtreeLoader) {
        emitDirSelf();
        return {};
    }

    if (depth >= options.maxDepth || dirEntry.hash.empty()) {
        spdlog::warn("TreeDiffer: stopping subtree expansion at '{}' (depth={}, maxDepth={})",
                     fullPath, depth, options.maxDepth);
        emitDirSelf();
        return {};
    }

    ScopedHashGuard guard(activeHashes, dirEntry.hash);
    if (!guard.active) {
        spdlog::warn("TreeDiffer: cycle detected expanding subtree '{}' ({})", fullPath,
                     dirEntry.hash);
        emitDirSelf();
        return {};
    }

    auto subRes = options.subtreeLoader(dirEntry.hash);
    if (!subRes) {
        return subRes.error();
    }

    const auto& subTree = subRes.value();
    if (subTree.empty()) {
        emitDirSelf();
        return {};
    }

    // Account for this expanded directory in summary counts while emitting only descendant
    // changes so recursive snapshot diffs do not duplicate directory rows alongside their files.
    if (changeType == ChangeType::Added) {
        result.dirsAdded++;
    } else if (changeType == ChangeType::Deleted) {
        result.dirsDeleted++;
    }

    for (const auto& child : subTree.entries()) {
        const std::string childPath = fullPath.empty() ? child.name : fullPath + "/" + child.name;
        if (shouldExclude(childPath, options.excludePatterns)) {
            continue;
        }
        if (child.isDirectory) {
            auto status = collectSubtreeEntries(child, childPath, changeType, result, options,
                                                depth + 1, activeHashes);
            if (!status) {
                return status;
            }
        } else if (changeType == ChangeType::Added) {
            result.changes.emplace_back(ChangeType::Added, "", childPath, "", child.hash,
                                        child.mode, false, child.size);
        } else {
            result.changes.emplace_back(ChangeType::Deleted, childPath, "", child.hash, "",
                                        child.mode, false, child.size);
        }
    }

    return {};
}

Result<void> TreeDiffer::diffTrees(const TreeNode& baseTree, const TreeNode& targetTree,
                                   const std::string& basePath, DiffResult& result,
                                   const DiffOptions& options, std::size_t depth,
                                   std::unordered_set<std::string>& activeBaseHashes,
                                   std::unordered_set<std::string>& activeTargetHashes) {
    // Both TreeNode::entries() vectors are canonically sorted lexicographically by name.
    const auto& baseEntries = baseTree.entries();
    const auto& targetEntries = targetTree.entries();

    auto joinPath = [&basePath](const std::string& name) {
        return basePath.empty() ? name : basePath + "/" + name;
    };

    auto handleDeleted = [&](const TreeEntry& baseEntry) -> Result<void> {
        const std::string fullPath = joinPath(baseEntry.name);
        if (shouldExclude(fullPath, options.excludePatterns)) {
            return {};
        }
        if (baseEntry.isDirectory) {
            return collectSubtreeEntries(baseEntry, fullPath, ChangeType::Deleted, result, options,
                                         depth, activeBaseHashes);
        }
        result.changes.emplace_back(ChangeType::Deleted, fullPath, "", baseEntry.hash, "",
                                    baseEntry.mode, false, baseEntry.size);
        return {};
    };

    auto handleAdded = [&](const TreeEntry& targetEntry) -> Result<void> {
        const std::string fullPath = joinPath(targetEntry.name);
        if (shouldExclude(fullPath, options.excludePatterns)) {
            return {};
        }
        if (targetEntry.isDirectory) {
            return collectSubtreeEntries(targetEntry, fullPath, ChangeType::Added, result, options,
                                         depth, activeTargetHashes);
        }
        result.changes.emplace_back(ChangeType::Added, "", fullPath, "", targetEntry.hash,
                                    targetEntry.mode, false, targetEntry.size);
        return {};
    };

    std::size_t i = 0;
    std::size_t j = 0;

    while (i < baseEntries.size() && j < targetEntries.size()) {
        const auto& baseEntry = baseEntries[i];
        const auto& targetEntry = targetEntries[j];
        const int cmp = baseEntry.name.compare(targetEntry.name);

        if (cmp < 0) {
            if (auto status = handleDeleted(baseEntry); !status) {
                return status;
            }
            ++i;
            continue;
        }
        if (cmp > 0) {
            if (auto status = handleAdded(targetEntry); !status) {
                return status;
            }
            ++j;
            continue;
        }

        // Same entry name in both trees
        const std::string fullPath = joinPath(baseEntry.name);
        if (!shouldExclude(fullPath, options.excludePatterns)) {
            const bool hashesDiffer = baseEntry.hash != targetEntry.hash;
            const bool typesDiffer = baseEntry.isDirectory != targetEntry.isDirectory;

            if (hashesDiffer || typesDiffer) {
                if (baseEntry.isDirectory && targetEntry.isDirectory) {
                    if (options.subtreeLoader && depth < options.maxDepth &&
                        !baseEntry.hash.empty() && !targetEntry.hash.empty()) {
                        ScopedHashGuard baseGuard(activeBaseHashes, baseEntry.hash);
                        ScopedHashGuard targetGuard(activeTargetHashes, targetEntry.hash);
                        if (baseGuard.active && targetGuard.active) {
                            auto baseSub = options.subtreeLoader(baseEntry.hash);
                            if (!baseSub) {
                                return baseSub.error();
                            }
                            auto targetSub = options.subtreeLoader(targetEntry.hash);
                            if (!targetSub) {
                                return targetSub.error();
                            }
                            auto status =
                                diffTrees(baseSub.value(), targetSub.value(), fullPath, result,
                                          options, depth + 1, activeBaseHashes, activeTargetHashes);
                            if (!status) {
                                return status;
                            }
                        } else {
                            spdlog::warn("TreeDiffer: cycle detected diffing directory '{}'",
                                         fullPath);
                            result.changes.emplace_back(ChangeType::Modified, fullPath, fullPath,
                                                        baseEntry.hash, targetEntry.hash,
                                                        targetEntry.mode, true, -1);
                        }
                    } else {
                        // Backwards-compatible non-recursive mode or depth limit reached
                        result.changes.emplace_back(ChangeType::Modified, fullPath, fullPath,
                                                    baseEntry.hash, targetEntry.hash,
                                                    targetEntry.mode, true, -1);
                    }
                } else if (options.subtreeLoader && typesDiffer) {
                    // Entry switched between file and directory at the same path
                    if (baseEntry.isDirectory) {
                        if (auto status =
                                collectSubtreeEntries(baseEntry, fullPath, ChangeType::Deleted,
                                                      result, options, depth, activeBaseHashes);
                            !status) {
                            return status;
                        }
                        result.changes.emplace_back(ChangeType::Added, "", fullPath, "",
                                                    targetEntry.hash, targetEntry.mode, false,
                                                    targetEntry.size);
                    } else {
                        result.changes.emplace_back(ChangeType::Deleted, fullPath, "",
                                                    baseEntry.hash, "", baseEntry.mode, false,
                                                    baseEntry.size);
                        if (auto status =
                                collectSubtreeEntries(targetEntry, fullPath, ChangeType::Added,
                                                      result, options, depth, activeTargetHashes);
                            !status) {
                            return status;
                        }
                    }
                } else {
                    // File modified
                    result.changes.emplace_back(ChangeType::Modified, fullPath, fullPath,
                                                baseEntry.hash, targetEntry.hash, targetEntry.mode,
                                                false, targetEntry.size);
                }
            } else if (options.includeUnchanged) {
                // Include unchanged entry for completeness
                // (not adding to changes list for now)
            }
        }

        ++i;
        ++j;
    }

    while (i < baseEntries.size()) {
        if (auto status = handleDeleted(baseEntries[i++]); !status) {
            return status;
        }
    }

    while (j < targetEntries.size()) {
        if (auto status = handleAdded(targetEntries[j++]); !status) {
            return status;
        }
    }

    return {};
}

void TreeDiffer::detectRenames(DiffResult& result) const {
    // Build hash -> path maps for deleted and added entries
    std::unordered_multimap<std::string, size_t> deletedByHash;
    std::unordered_multimap<std::string, size_t> addedByHash;

    for (size_t i = 0; i < result.changes.size(); ++i) {
        const auto& change = result.changes[i];
        if (change.type == ChangeType::Deleted && !change.oldHash.empty()) {
            deletedByHash.emplace(change.oldHash, i);
        } else if (change.type == ChangeType::Added && !change.newHash.empty()) {
            addedByHash.emplace(change.newHash, i);
        }
    }

    // Find matches: hash appears in both deleted and added
    std::unordered_set<size_t> processedIndices;

    for (const auto& [hash, deletedIdx] : deletedByHash) {
        if (processedIndices.count(deletedIdx))
            continue;

        auto range = addedByHash.equal_range(hash);
        for (auto it = range.first; it != range.second; ++it) {
            size_t addedIdx = it->second;
            if (processedIndices.count(addedIdx))
                continue;

            // Found a rename: same hash, same entry kind, different paths
            auto& deletedChange = result.changes[deletedIdx];
            auto& addedChange = result.changes[addedIdx];
            if (deletedChange.isDirectory != addedChange.isDirectory) {
                continue;
            }

            // Create rename entry
            TreeChange rename(ChangeType::Renamed,
                              deletedChange.oldPath, // oldPath
                              addedChange.newPath,   // newPath
                              hash,                  // oldHash (same)
                              hash,                  // newHash (same)
                              addedChange.mode, addedChange.isDirectory, addedChange.size);

            // Mark original changes as processed
            processedIndices.insert(deletedIdx);
            processedIndices.insert(addedIdx);

            // Replace one, remove the other
            deletedChange = rename;
            addedChange.type = ChangeType::Renamed; // Mark for removal
            addedChange.oldPath = "";               // Signal this is a duplicate

            break; // Process only first match per deleted entry
        }
    }

    // Remove duplicate rename entries
    result.changes.erase(std::remove_if(result.changes.begin(), result.changes.end(),
                                        [](const TreeChange& change) {
                                            return change.type == ChangeType::Renamed &&
                                                   change.oldPath.empty();
                                        }),
                         result.changes.end());
}

bool TreeDiffer::shouldExclude(const std::string& path,
                               const std::vector<std::string>& patterns) const {
    for (const auto& pattern : patterns) {
        if (matchesPattern(path, pattern)) {
            return true;
        }
    }
    return false;
}

} // namespace yams::metadata
