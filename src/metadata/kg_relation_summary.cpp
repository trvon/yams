#include <yams/metadata/kg_relation_summary.h>

#include <yams/metadata/knowledge_graph_store.h>

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::metadata {

namespace {

void appendFileNodeKeys(std::string_view path, std::vector<std::string>& nodeKeys) {
    if (path.empty()) {
        return;
    }

    constexpr std::string_view kPathFilePrefix = "path:file:";
    constexpr std::string_view kLegacyFilePrefix = "file:";

    if (path.rfind(kPathFilePrefix, 0) == 0) {
        nodeKeys.emplace_back(path);
        auto rawPath = path.substr(kPathFilePrefix.size());
        if (!rawPath.empty()) {
            nodeKeys.emplace_back(std::string(kLegacyFilePrefix) + std::string(rawPath));
        }
        return;
    }

    if (path.rfind(kLegacyFilePrefix, 0) == 0) {
        auto rawPath = path.substr(kLegacyFilePrefix.size());
        if (!rawPath.empty()) {
            nodeKeys.emplace_back(std::string(kPathFilePrefix) + std::string(rawPath));
        }
        nodeKeys.emplace_back(path);
        return;
    }

    nodeKeys.emplace_back(std::string(kPathFilePrefix) + std::string(path));
    nodeKeys.emplace_back(std::string(kLegacyFilePrefix) + std::string(path));
}

void appendHashNodeKeys(std::string_view hash, std::vector<std::string>& nodeKeys) {
    if (hash.empty()) {
        return;
    }

    constexpr std::string_view kDocPrefix = "doc:";
    constexpr std::string_view kBlobPrefix = "blob:";

    if (hash.rfind(kDocPrefix, 0) == 0) {
        nodeKeys.emplace_back(hash);
        auto rawHash = hash.substr(kDocPrefix.size());
        if (!rawHash.empty()) {
            nodeKeys.emplace_back(std::string(kBlobPrefix) + std::string(rawHash));
        }
        return;
    }

    if (hash.rfind(kBlobPrefix, 0) == 0) {
        nodeKeys.emplace_back(hash);
        auto rawHash = hash.substr(kBlobPrefix.size());
        if (!rawHash.empty()) {
            nodeKeys.emplace_back(std::string(kDocPrefix) + std::string(rawHash));
        }
        return;
    }

    nodeKeys.emplace_back(std::string(kDocPrefix) + std::string(hash));
    nodeKeys.emplace_back(std::string(kBlobPrefix) + std::string(hash));
}

} // namespace

std::string normalizeRelationName(std::string relation) {
    auto trimLeft = std::find_if_not(relation.begin(), relation.end(), [](unsigned char c) {
        return static_cast<bool>(std::isspace(c));
    });
    auto trimRight = std::find_if_not(relation.rbegin(), relation.rend(), [](unsigned char c) {
        return static_cast<bool>(std::isspace(c));
    });

    if (trimLeft >= trimRight.base()) {
        return {};
    }

    relation = std::string(trimLeft, trimRight.base());
    std::transform(relation.begin(), relation.end(), relation.begin(), [](unsigned char c) {
        if (c == '-' || std::isspace(c)) {
            return '_';
        }
        return static_cast<char>(std::tolower(c));
    });

    // Canonical aliases accepted by CLI, daemon IPC, and app-service graph callers.
    if (relation == "call")
        return "calls";
    if (relation == "include")
        return "includes";
    if (relation == "inherit")
        return "inherits";
    if (relation == "implement")
        return "implements";
    if (relation == "reference")
        return "references";
    if (relation == "rename_to")
        return "renamed_to";
    if (relation == "rename_from")
        return "renamed_from";
    if (relation == "move_to")
        return "moved_to";
    if (relation == "move_from")
        return "moved_from";
    if (relation == "version" || relation == "blob_version")
        return "has_version";

    return relation;
}

namespace {

std::optional<KGRelationSummary>
summarizeEdgesForNodeIds(const std::vector<std::int64_t>& nodeIds,
                         const std::unordered_map<std::int64_t, std::vector<KGEdge>>& edgesByNode,
                         std::size_t topLimit) {
    if (nodeIds.empty()) {
        return std::nullopt;
    }

    std::unordered_set<std::int64_t> seenEdgeIds;
    std::unordered_set<std::string> seenSyntheticEdges;
    std::unordered_map<std::string, std::size_t> relationCounts;
    std::size_t totalEdges = 0;

    for (const auto nodeId : nodeIds) {
        auto it = edgesByNode.find(nodeId);
        if (it == edgesByNode.end()) {
            continue;
        }
        for (const auto& edge : it->second) {
            if (edge.id > 0) {
                if (!seenEdgeIds.insert(edge.id).second) {
                    continue;
                }
            } else {
                std::string synthetic = std::to_string(edge.srcNodeId) + ":" +
                                        std::to_string(edge.dstNodeId) + ":" + edge.relation;
                if (!seenSyntheticEdges.insert(std::move(synthetic)).second) {
                    continue;
                }
            }

            const auto normalized = normalizeRelationName(edge.relation);
            if (normalized.empty()) {
                continue;
            }

            relationCounts[normalized] += 1;
            totalEdges += 1;
        }
    }

    if (totalEdges == 0 || relationCounts.empty()) {
        return std::nullopt;
    }

    std::vector<std::pair<std::string, std::size_t>> sorted(relationCounts.begin(),
                                                            relationCounts.end());
    std::sort(sorted.begin(), sorted.end(), [](const auto& a, const auto& b) {
        if (a.second != b.second) {
            return a.second > b.second;
        }
        return a.first < b.first;
    });

    if (sorted.size() > topLimit) {
        sorted.resize(topLimit);
    }

    KGRelationSummary summary;
    summary.totalEdges = totalEdges;
    summary.topRelations = std::move(sorted);
    return summary;
}

struct StoreRelationCache {
    std::uint64_t generation{0};
    std::unordered_map<std::string, std::optional<KGRelationSummary>> entries;
};

struct RelationSummaryCacheRegistry {
    static constexpr std::size_t kMaxStores = 8;
    static constexpr std::size_t kMaxEntriesPerStore = 4096;

    std::shared_mutex mutex;
    std::unordered_map<std::uint64_t, StoreRelationCache> stores;
};

RelationSummaryCacheRegistry& relationSummaryCache() {
    static RelationSummaryCacheRegistry registry;
    return registry;
}

std::string makeRelationCacheKey(const FileRelationQuery& q, std::size_t edgeLimit,
                                 std::size_t topLimit) {
    std::string key;
    key.reserve(q.path.size() + (q.hash ? q.hash->size() : 0) + 32);
    key.append(std::to_string(edgeLimit));
    key.push_back(':');
    key.append(std::to_string(topLimit));
    key.push_back(':');
    key.append(q.path);
    key.push_back('\0');
    if (q.hash.has_value()) {
        key.append(*q.hash);
    }
    return key;
}

} // namespace

std::vector<std::optional<KGRelationSummary>>
collectFileRelationSummariesBatch(KnowledgeGraphStore* kgStore,
                                  const std::vector<FileRelationQuery>& queries,
                                  std::size_t edgeLimit, std::size_t topLimit) {
    std::vector<std::optional<KGRelationSummary>> results(queries.size());
    if (!kgStore || queries.empty()) {
        return results;
    }

    const std::uint64_t storeId = kgStore->instanceId();
    const std::uint64_t generation = kgStore->changeGeneration();
    std::vector<std::string> cacheKeys;
    cacheKeys.reserve(queries.size());
    for (const auto& q : queries) {
        cacheKeys.push_back(makeRelationCacheKey(q, edgeLimit, topLimit));
    }

    std::vector<std::size_t> missIndices;
    missIndices.reserve(queries.size());
    {
        auto& reg = relationSummaryCache();
        std::shared_lock<std::shared_mutex> lk(reg.mutex);
        auto storeIt = reg.stores.find(storeId);
        if (storeIt != reg.stores.end() && storeIt->second.generation == generation) {
            const auto& entries = storeIt->second.entries;
            for (std::size_t i = 0; i < queries.size(); ++i) {
                if (auto it = entries.find(cacheKeys[i]); it != entries.end()) {
                    results[i] = it->second;
                } else {
                    missIndices.push_back(i);
                }
            }
        } else {
            for (std::size_t i = 0; i < queries.size(); ++i) {
                missIndices.push_back(i);
            }
        }
    }

    if (missIndices.empty()) {
        return results;
    }

    std::vector<std::vector<std::string>> perQueryKeys(missIndices.size());
    std::vector<std::string> allNodeKeys;
    allNodeKeys.reserve(missIndices.size() * 4);

    for (std::size_t m = 0; m < missIndices.size(); ++m) {
        const auto& query = queries[missIndices[m]];
        auto& keys = perQueryKeys[m];
        keys.reserve(4);
        appendFileNodeKeys(query.path, keys);
        if (query.hash.has_value()) {
            appendHashNodeKeys(*query.hash, keys);
        }
        for (const auto& key : keys) {
            allNodeKeys.push_back(key);
        }
    }

    bool lookupSucceeded = true;
    if (!allNodeKeys.empty()) {
        auto nodesResult = kgStore->getNodesByKeys(allNodeKeys);
        if (!nodesResult) {
            lookupSucceeded = false;
        } else if (!nodesResult.value().empty()) {
            std::unordered_map<std::string, std::int64_t> keyToNodeId;
            keyToNodeId.reserve(nodesResult.value().size());
            for (const auto& node : nodesResult.value()) {
                keyToNodeId.emplace(node.nodeKey, node.id);
            }

            std::vector<std::vector<std::int64_t>> perQueryNodeIds(missIndices.size());
            std::vector<std::int64_t> allNodeIds;
            allNodeIds.reserve(nodesResult.value().size());

            for (std::size_t m = 0; m < missIndices.size(); ++m) {
                auto& nodeIds = perQueryNodeIds[m];
                std::unordered_set<std::int64_t> seenNodeIds;
                for (const auto& key : perQueryKeys[m]) {
                    auto it = keyToNodeId.find(key);
                    if (it == keyToNodeId.end()) {
                        continue;
                    }
                    if (seenNodeIds.insert(it->second).second) {
                        nodeIds.push_back(it->second);
                        allNodeIds.push_back(it->second);
                    }
                }
            }

            if (!allNodeIds.empty()) {
                auto edgesResult =
                    kgStore->getEdgesBidirectionalBatch(allNodeIds, std::nullopt, edgeLimit);
                if (!edgesResult) {
                    lookupSucceeded = false;
                } else {
                    const auto& edgesByNode = edgesResult.value();
                    for (std::size_t m = 0; m < missIndices.size(); ++m) {
                        results[missIndices[m]] =
                            summarizeEdgesForNodeIds(perQueryNodeIds[m], edgesByNode, topLimit);
                    }
                }
            }
        }
    }

    // Only publish into cache if the KG generation did not advance during our read.
    if (lookupSucceeded && kgStore->changeGeneration() == generation) {
        auto& reg = relationSummaryCache();
        std::unique_lock<std::shared_mutex> lk(reg.mutex);
        if (kgStore->changeGeneration() != generation) {
            return results;
        }
        if (reg.stores.size() >= RelationSummaryCacheRegistry::kMaxStores &&
            reg.stores.find(storeId) == reg.stores.end()) {
            reg.stores.clear();
        }
        auto& bucket = reg.stores[storeId];
        if (bucket.generation > generation) {
            return results;
        }
        if (bucket.generation != generation ||
            bucket.entries.size() + missIndices.size() >
                RelationSummaryCacheRegistry::kMaxEntriesPerStore) {
            bucket.entries.clear();
            bucket.generation = generation;
        }
        for (std::size_t idx : missIndices) {
            bucket.entries.emplace(cacheKeys[idx], results[idx]);
        }
    }

    return results;
}

std::optional<KGRelationSummary> collectFileRelationSummary(KnowledgeGraphStore* kgStore,
                                                            std::string_view path,
                                                            std::optional<std::string_view> hash,
                                                            std::size_t edgeLimit,
                                                            std::size_t topLimit) {
    if (!kgStore) {
        return std::nullopt;
    }

    std::vector<FileRelationQuery> queries;
    queries.push_back(FileRelationQuery{.path = path, .hash = hash});
    auto batch = collectFileRelationSummariesBatch(kgStore, queries, edgeLimit, topLimit);
    return batch.empty() ? std::nullopt : std::move(batch.front());
}

std::string formatRelationSummary(const std::vector<std::pair<std::string, std::size_t>>& pairs,
                                  bool humanReadable) {
    std::string out;
    const char* separator = "";
    const char* delimiter = humanReadable ? ", " : ",";
    for (const auto& [relation, count] : pairs) {
        out += separator;
        separator = delimiter;
        out += relation;
        if (humanReadable) {
            out += "(" + std::to_string(count) + ")";
        } else {
            out += ":" + std::to_string(count);
        }
    }
    return out;
}

} // namespace yams::metadata
