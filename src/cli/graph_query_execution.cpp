#include <yams/cli/graph_query_execution.h>

#include <yams/cli/graph_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/metadata/kg_relation_summary.h>

#include <algorithm>
#include <limits>
#include <unordered_map>
#include <unordered_set>

namespace yams::cli {

namespace {

std::vector<std::string> canonicalRelationFilters(const std::string& relationFilter) {
    if (relationFilter.empty()) {
        return {};
    }

    std::vector<std::string> filters;
    auto canonicalRelation = yams::metadata::normalizeRelationName(relationFilter);
    if (!canonicalRelation.empty()) {
        filters.push_back(std::move(canonicalRelation));
    }
    return filters;
}

yams::daemon::GraphQueryRequest makeTraversalRequest(const GraphTraversalQueryOptions& options) {
    yams::daemon::GraphQueryRequest req;
    req.maxDepth = options.depth;
    const auto limit = static_cast<std::uint32_t>(options.limit);
    req.maxResults = limit;
    req.maxResultsPerDepth = std::max<std::uint32_t>(100, limit);
    req.offset = static_cast<std::uint32_t>(options.offset);
    req.limit = limit;
    req.includeNodeProperties = options.verbose;
    req.includeEdgeProperties = options.verbose;
    req.relationFilters = canonicalRelationFilters(options.relationFilter);
    return req;
}

boost::asio::awaitable<Result<yams::daemon::GetResponse>>
fetchDocumentByNameCandidates(yams::daemon::DaemonClient& client, yams::daemon::GetRequest req,
                              const std::string& name, const std::filesystem::path& cwd) {
    // The daemon may run in another directory, so send a relative path as the absolute path
    // ingestion stored, then fall back to the name as given (file name or suffix match).
    req.byName = true;
    const auto candidates = buildGraphDocumentNameCandidates(name, cwd);
    Result<yams::daemon::GetResponse> result =
        Error{ErrorCode::NotFound, "Document not found with name: " + name};
    for (const auto& candidate : candidates) {
        req.name = candidate;
        result = co_await client.get(req);
        // Retry only when the name did not resolve; a resolved document's errors are final.
        if (result || result.error().code != ErrorCode::NotFound ||
            result.error().message.find("Document not found with name") == std::string::npos) {
            break;
        }
    }
    co_return result;
}

boost::asio::awaitable<Result<bool>> graphNodeExists(yams::daemon::DaemonClient& client,
                                                     std::string_view nodeKey) {
    yams::daemon::GraphQueryRequest req;
    req.nodeKey = std::string(nodeKey);
    req.maxDepth = 0;
    req.maxResults = 0;
    req.maxResultsPerDepth = 0;
    req.limit = 0;
    auto res = co_await client.call(req);
    if (!res) {
        if (res.error().code == ErrorCode::NotFound) {
            co_return false;
        }
        co_return res.error();
    }
    if (!res.value().kgAvailable) {
        co_return Error{ErrorCode::NotInitialized, "Knowledge graph not available"};
    }
    co_return !res.value().originNode.nodeKey.empty() || res.value().originNode.nodeId > 0;
}

Result<GraphLinkResolvedEndpoint> makeDocumentEndpoint(const yams::daemon::GetResponse& doc,
                                                       std::string_view endpointLabel,
                                                       std::string_view ref) {
    if (doc.hash.empty()) {
        return Error{ErrorCode::InvalidData, "Resolved link " + std::string(endpointLabel) + " '" +
                                                 std::string(ref) + "' has no content hash"};
    }
    GraphLinkResolvedEndpoint endpoint;
    endpoint.nodeKey = "doc:" + doc.hash;
    yams::daemon::KgIngestNode node;
    node.nodeKey = endpoint.nodeKey;
    node.label = !doc.path.empty() ? doc.path : (!doc.name.empty() ? doc.name : doc.fileName);
    node.type = "document";
    endpoint.ensureDocumentNode = std::move(node);
    return endpoint;
}

} // namespace

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListTypesQuery(yams::daemon::DaemonClient& client) {
    yams::daemon::GraphQueryRequest req;
    req.listTypes = true;
    co_return co_await client.call(req);
}

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListRelationsQuery(yams::daemon::DaemonClient& client) {
    yams::daemon::GraphQueryRequest req;
    req.listRelations = true;
    co_return co_await client.call(req);
}

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphSearchQuery(yams::daemon::DaemonClient& client,
                        const GraphSearchQueryOptions& options) {
    yams::daemon::GraphQueryRequest req;
    req.searchMode = true;
    req.searchPattern = options.pattern;
    req.limit = static_cast<std::uint32_t>(options.limit);
    req.offset = static_cast<std::uint32_t>(options.offset);
    req.includeNodeProperties = options.verbose;
    co_return co_await client.call(req);
}

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListByTypeQuery(yams::daemon::DaemonClient& client,
                            const GraphListByTypeQueryOptions& options) {
    yams::daemon::GraphQueryRequest req;
    req.listByType = true;
    req.nodeType = options.nodeType;
    req.limit = static_cast<std::uint32_t>(options.limit);
    req.offset = static_cast<std::uint32_t>(options.offset);
    req.includeNodeProperties = options.verbose;
    req.scopePathPrefix = options.scopePathPrefix;
    co_return co_await client.call(req);
}

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphTraversalByNode(yams::daemon::DaemonClient& client,
                            const GraphTraversalQueryOptions& options, const std::string& nodeKey,
                            std::optional<std::int64_t> nodeId) {
    auto req = makeTraversalRequest(options);
    req.nodeKey = nodeKey;
    req.nodeId = nodeId.value_or(-1);
    co_return co_await client.call(req);
}

boost::asio::awaitable<Result<yams::daemon::GetResponse>>
executeDocumentGraphLookup(yams::daemon::DaemonClient& client,
                           const DocumentGraphLookupOptions& options) {
    const auto normalizedRelation = yams::metadata::normalizeRelationName(options.relationFilter);

    yams::daemon::GetRequest req;
    req.hash = options.hash;
    req.metadataOnly = true;
    req.showGraph = normalizedRelation.empty();
    req.graphDepth = options.depth;
    req.graphLimit = static_cast<std::uint32_t>(
        std::min<std::size_t>(options.limit, std::numeric_limits<std::uint32_t>::max()));
    req.verbose = options.verbose;

    auto docRes =
        options.name.empty()
            ? co_await client.get(req)
            : co_await fetchDocumentByNameCandidates(client, req, options.name, options.cwd);
    if (!docRes || normalizedRelation.empty()) {
        co_return docRes;
    }

    auto docResp = std::move(docRes.value());
    docResp.related.clear();
    if (docResp.hash.empty()) {
        docResp.graphEnabled = false;
        co_return docResp;
    }

    // Hydrate node metadata (includeNodeProperties=true -> hydrateFully=true) so connected
    // doc:/blob: nodes carry documentHash and documentPath for RelatedDocumentEntry projection.
    constexpr std::size_t kMinGraphNodeLimit = 100;
    const GraphTraversalQueryOptions traversalOpts{.depth = options.depth,
                                                   .limit =
                                                       std::max(kMinGraphNodeLimit, options.limit),
                                                   .offset = 0,
                                                   .verbose = true,
                                                   .relationFilter = normalizedRelation};

    auto graphRes =
        co_await executeGraphTraversalByNode(client, traversalOpts, "doc:" + docResp.hash);
    if (!graphRes && graphRes.error().code == ErrorCode::NotFound) {
        graphRes =
            co_await executeGraphTraversalByNode(client, traversalOpts, "blob:" + docResp.hash);
        if (!graphRes && graphRes.error().code == ErrorCode::NotFound) {
            docResp.graphEnabled = true;
            co_return docResp;
        }
    }
    if (!graphRes) {
        co_return graphRes.error();
    }

    const auto& graphResp = graphRes.value();
    docResp.graphEnabled = graphResp.kgAvailable;

    std::unordered_map<std::int64_t, std::string> relationByDst;
    relationByDst.reserve(graphResp.edges.size());
    for (const auto& edge : graphResp.edges) {
        if (!edge.relation.empty()) {
            relationByDst.try_emplace(edge.dstNodeId, edge.relation);
        }
    }

    std::unordered_set<std::string> seenHashes;
    seenHashes.insert(docResp.hash);
    const std::size_t relatedLimit =
        options.limit > 0 ? options.limit : std::numeric_limits<std::size_t>::max();

    for (const auto& node : graphResp.connectedNodes) {
        if (docResp.related.size() >= relatedLimit) {
            break;
        }
        std::string nodeHash = node.documentHash;
        if (nodeHash.empty() && node.nodeKey.starts_with("doc:")) {
            nodeHash = node.nodeKey.substr(4);
        }
        if (nodeHash.empty() || !seenHashes.insert(nodeHash).second) {
            continue;
        }

        yams::daemon::RelatedDocumentEntry entry;
        entry.hash = std::move(nodeHash);
        entry.path = node.documentPath;
        if (!node.documentPath.empty()) {
            auto fileName = std::filesystem::path(node.documentPath).filename().string();
            entry.name = fileName.empty() ? node.documentPath : std::move(fileName);
        } else {
            entry.name = !node.label.empty() ? node.label : node.nodeKey;
        }
        entry.distance = node.distance;
        if (auto it = relationByDst.find(node.nodeId); it != relationByDst.end()) {
            entry.relationship = it->second;
        } else {
            entry.relationship = normalizedRelation;
        }
        docResp.related.push_back(std::move(entry));
    }

    co_return docResp;
}

boost::asio::awaitable<Result<GraphLinkResolvedEndpoint>>
resolveGraphLinkEndpoint(yams::daemon::DaemonClient& client, std::string_view ref,
                         std::string_view endpointLabel, const std::filesystem::path& cwd) {
    if (ref.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "Link " + std::string(endpointLabel) + " endpoint must not be empty"};
    }

    const auto kind = classifyGraphLinkEndpoint(ref);

    if (kind == GraphLinkRefKind::KnownNodeKey) {
        auto exists = co_await graphNodeExists(client, ref);
        if (!exists) {
            co_return exists.error();
        }
        if (exists.value()) {
            co_return GraphLinkResolvedEndpoint{.nodeKey = std::string(ref),
                                                .ensureDocumentNode = std::nullopt};
        }
        if (ref.starts_with("doc:")) {
            yams::daemon::GetRequest docReq;
            docReq.hash = std::string(ref.substr(4));
            docReq.metadataOnly = true;
            auto docRes = co_await client.get(docReq);
            if (docRes) {
                co_return makeDocumentEndpoint(docRes.value(), endpointLabel, ref);
            }
            if (docRes.error().code != ErrorCode::NotFound) {
                co_return Error{docRes.error().code,
                                "Failed to resolve link " + std::string(endpointLabel) + " '" +
                                    std::string(ref) + "': " + docRes.error().message};
            }
        }
        co_return Error{ErrorCode::NotFound, "Link " + std::string(endpointLabel) +
                                                 " endpoint not found in knowledge graph: '" +
                                                 std::string(ref) + "'"};
    }

    if (kind == GraphLinkRefKind::HashCandidate) {
        yams::daemon::GetRequest docReq;
        docReq.hash = std::string(ref);
        docReq.metadataOnly = true;
        auto docRes = co_await client.get(docReq);
        if (docRes) {
            co_return makeDocumentEndpoint(docRes.value(), endpointLabel, ref);
        }
        if (docRes.error().code != ErrorCode::NotFound) {
            co_return Error{docRes.error().code,
                            "Failed to resolve link " + std::string(endpointLabel) + " '" +
                                std::string(ref) + "': " + docRes.error().message};
        }
        // NotFound as hash: fall through to logical document name / path lookup.
    }

    yams::daemon::GetRequest nameReq;
    nameReq.metadataOnly = true;
    auto nameRes = co_await fetchDocumentByNameCandidates(client, nameReq, std::string(ref), cwd);
    if (nameRes) {
        co_return makeDocumentEndpoint(nameRes.value(), endpointLabel, ref);
    }
    if (nameRes.error().code != ErrorCode::NotFound) {
        co_return Error{nameRes.error().code,
                        "Failed to resolve link " + std::string(endpointLabel) + " '" +
                            std::string(ref) + "': " + nameRes.error().message};
    }

    if (isFallbackGraphNodeKeyCandidate(ref)) {
        auto exists = co_await graphNodeExists(client, ref);
        if (!exists) {
            co_return exists.error();
        }
        if (exists.value()) {
            co_return GraphLinkResolvedEndpoint{.nodeKey = std::string(ref),
                                                .ensureDocumentNode = std::nullopt};
        }
    }

    co_return Error{ErrorCode::NotFound,
                    "Link " + std::string(endpointLabel) + " endpoint not found: '" +
                        std::string(ref) +
                        "' (provide a stored document name/path/hash or an existing KG node key)"};
}

} // namespace yams::cli
