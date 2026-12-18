#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/core/uuid.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#if !defined(YAMS_WASI)
#include "mcp_retrieval_options.h"

#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/graph_helpers.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/compressor_interface.h>
#include <yams/config/config_helpers.h>
#include <yams/core/task.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/socket_utils.h>
#include <yams/diff/unified_diff.h>
#include <yams/downloader/downloader.hpp>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/migration.h>
#endif

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#if !defined(YAMS_WASI)
#include <boost/asio/local/stream_protocol.hpp>
#endif
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/this_coro.hpp>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <regex>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

namespace yams::mcp {

#if !defined(YAMS_WASI)

namespace {
std::unordered_map<int64_t, std::string>
buildTraversalRelationHints(const yams::daemon::GraphQueryResponse& resp) {
    std::unordered_map<int64_t, std::string> hints;
    if (resp.connectedNodes.empty() || resp.edges.empty()) {
        return hints;
    }

    std::unordered_set<int64_t> connectedIds;
    connectedIds.reserve(resp.connectedNodes.size());

    std::unordered_map<int64_t, int32_t> distanceByNode;
    distanceByNode.reserve(resp.connectedNodes.size() + 1);
    for (const auto& node : resp.connectedNodes) {
        connectedIds.insert(node.nodeId);
        distanceByNode[node.nodeId] = node.distance;
    }
    distanceByNode[resp.originNode.nodeId] = 0;

    std::unordered_map<int64_t, std::unordered_map<std::string, std::size_t>> preferred;
    std::unordered_map<int64_t, std::unordered_map<std::string, std::size_t>> fallback;

    auto accumulate = [&](int64_t nodeId, int64_t otherNodeId, const std::string& relationLabel) {
        if (connectedIds.find(nodeId) == connectedIds.end()) {
            return;
        }

        fallback[nodeId][relationLabel] += 1;

        auto distIt = distanceByNode.find(nodeId);
        auto otherDistIt = distanceByNode.find(otherNodeId);
        if (distIt == distanceByNode.end() || otherDistIt == distanceByNode.end()) {
            return;
        }
        if (distIt->second > 0 && otherDistIt->second == distIt->second - 1) {
            preferred[nodeId][relationLabel] += 1;
        }
    };

    for (const auto& edge : resp.edges) {
        static const std::string kDefaultEdge = "edge";
        const std::string& relationLabel = edge.relation.empty() ? kDefaultEdge : edge.relation;
        accumulate(edge.srcNodeId, edge.dstNodeId, relationLabel);
        accumulate(edge.dstNodeId, edge.srcNodeId, relationLabel);
    }

    hints.reserve(resp.connectedNodes.size());
    for (const auto& node : resp.connectedNodes) {
        if (auto it = preferred.find(node.nodeId); it != preferred.end() && !it->second.empty()) {
            hints[node.nodeId] = yams::cli::formatRelationCounts(it->second);
            continue;
        }
        if (auto it = fallback.find(node.nodeId); it != fallback.end() && !it->second.empty()) {
            hints[node.nodeId] = yams::cli::formatRelationCounts(it->second);
            continue;
        }
        hints[node.nodeId] = "-";
    }

    return hints;
}
} // namespace

boost::asio::awaitable<Result<MCPSessionStartResponse>>
MCPServer::handleSessionStart(const MCPSessionStartRequest& req) {
    // Initialize or select session using JSON-backed service
    auto sessionSvc = app::services::makeSessionService(nullptr);
    if (!req.name.empty()) {
        if (!sessionSvc->exists(req.name)) {
            sessionSvc->init(req.name, req.description);
        } else {
            sessionSvc->use(req.name);
        }
    }

    uint64_t warmed = 0;
    if (req.warm) {
        // Prefer daemon offload
        yams::daemon::PrepareSessionRequest dreq;
        dreq.sessionName = req.name; // empty ok => current
        dreq.cores = req.cores;
        dreq.memoryGb = req.memoryGb;
        dreq.timeMs = req.timeMs;
        dreq.aggressive = req.aggressive;
        dreq.limit = static_cast<std::size_t>(req.limit);
        dreq.snippetLen = static_cast<std::size_t>(req.snippetLen);
        bool needFallback = true;
        if (auto ensure = ensureDaemonClient(); ensure) {
            auto resp = co_await daemon_client_->call<yams::daemon::PrepareSessionRequest>(dreq);
            if (resp) {
                warmed = resp.value().warmedCount;
                needFallback = false;
            }
        }
        if (needFallback) {
            // Fallback to local prepare (will be no-op without app context)
            app::services::PrepareBudget b{req.cores, req.memoryGb, req.timeMs, req.aggressive};
            warmed = sessionSvc->prepare(b, static_cast<std::size_t>(req.limit),
                                         static_cast<std::size_t>(req.snippetLen));
        }
    }

    MCPSessionStartResponse out;
    out.name = !req.name.empty() ? req.name : sessionSvc->current().value_or("");
    out.warmedCount = warmed;
    co_return out;
}

boost::asio::awaitable<Result<MCPSessionStopResponse>>
MCPServer::handleSessionStop(const MCPSessionStopRequest& req) {
    auto sessionSvc = app::services::makeSessionService(nullptr);
    if (!req.name.empty()) {
        if (sessionSvc->exists(req.name))
            sessionSvc->use(req.name);
    }
    if (req.clear)
        sessionSvc->clearMaterialized();
    MCPSessionStopResponse out;
    out.name = !req.name.empty() ? req.name : sessionSvc->current().value_or("");
    out.cleared = req.clear;
    co_return out;
}

boost::asio::awaitable<Result<MCPSessionPinResponse>>
MCPServer::handleSessionPin(const MCPSessionPinRequest& req) {
    // Validate inputs
    if (req.path.empty()) {
        co_return Error{ErrorCode::InvalidArgument, "path is required"};
    }
    // Create a document service bound to the MCP app context
    (void)ensureLocalServicesInitialized();
    auto docService = app::services::makeDocumentService(appContext_);
    if (!docService) {
        co_return Error{ErrorCode::NotInitialized, "Document service not available"};
    }

    // List documents matching the provided pattern
    app::services::ListDocumentsRequest lreq;
    lreq.pattern = req.path;
    lreq.limit = 10000; // reasonable safeguard
    auto lres = docService->list(lreq);
    if (!lres) {
        co_return lres.error();
    }

    // Update each matched document: add 'pinned' tag and provided tags/metadata
    std::size_t updated = 0;
    for (const auto& d : lres.value().documents) {
        app::services::UpdateMetadataRequest u;
        u.name = d.name;

        // Add 'pinned' tag plus any user-specified tags
        u.addTags = req.tags;
        if (std::find(u.addTags.begin(), u.addTags.end(), "pinned") == u.addTags.end()) {
            u.addTags.push_back("pinned");
        }

        // Metadata: copy string values as-is; non-strings are serialized
        if (req.metadata.is_object()) {
            for (auto it = req.metadata.begin(); it != req.metadata.end(); ++it) {
                if (it->is_string()) {
                    u.keyValues[it.key()] = it->get<std::string>();
                } else {
                    u.keyValues[it.key()] = it->dump();
                }
            }
        }
        // Explicitly set pinned=true metadata for discoverability
        u.keyValues["pinned"] = "true";

        auto ur = docService->updateMetadata(u);
        if (ur && ur.value().success) {
            ++updated;
        }
    }

    MCPSessionPinResponse out;
    out.updated = updated;
    co_return out;
}

boost::asio::awaitable<Result<MCPSessionUnpinResponse>>
MCPServer::handleSessionUnpin(const MCPSessionUnpinRequest& req) {
    // Validate inputs
    if (req.path.empty()) {
        co_return Error{ErrorCode::InvalidArgument, "path is required"};
    }
    // Create a document service bound to the MCP app context
    (void)ensureLocalServicesInitialized();
    auto docService = app::services::makeDocumentService(appContext_);
    if (!docService) {
        co_return Error{ErrorCode::NotInitialized, "Document service not available"};
    }

    // List documents matching the provided pattern
    app::services::ListDocumentsRequest lreq;
    lreq.pattern = req.path;
    lreq.limit = 10000; // reasonable safeguard
    auto lres = docService->list(lreq);
    if (!lres) {
        co_return lres.error();
    }

    // Update each matched document: remove 'pinned' tag and set pinned=false metadata
    std::size_t updated = 0;
    for (const auto& d : lres.value().documents) {
        app::services::UpdateMetadataRequest u;
        u.name = d.name;

        u.removeTags.push_back("pinned");
        u.keyValues["pinned"] = "false";

        auto ur = docService->updateMetadata(u);
        if (ur && ur.value().success) {
            ++updated;
        }
    }

    MCPSessionUnpinResponse out;
    out.updated = updated;
    co_return out;
}

boost::asio::awaitable<Result<MCPSessionWatchResponse>>
MCPServer::handleSessionWatch(const MCPSessionWatchRequest& req) {
    auto sessionSvc = app::services::makeSessionService(nullptr);
    std::error_code ec;
    std::filesystem::path cwd = std::filesystem::current_path(ec);
    if (ec) {
        co_return Error{ErrorCode::InvalidArgument, "Failed to resolve current working directory"};
    }

    std::filesystem::path root;
    if (!req.root.empty()) {
        root = std::filesystem::path(req.root);
    } else {
        root = yams::common::findGitRoot(cwd);
        if (root.empty())
            root = std::move(cwd);
    }
    auto absRoot = std::filesystem::absolute(root, ec);
    if (!ec)
        root = std::move(absRoot);
    const std::string rootStr = root.string();

    std::string targetSession;
    if (!req.session.empty()) {
        targetSession = req.session;
    } else if (auto cur = sessionSvc->current(); cur && !cur->empty()) {
        targetSession = *cur;
    } else {
        std::string base = root.filename().string();
        if (base.empty())
            base = "project";
        targetSession = "proj-" + yams::common::sanitizeProjectName(base) + "-" +
                        yams::core::shortHash(rootStr);
    }

    bool created = false;
    if (!sessionSvc->exists(targetSession)) {
        if (!req.allowCreate) {
            co_return Error{ErrorCode::NotFound, "Session not found: " + targetSession};
        }
        sessionSvc->init(targetSession, "auto: " + rootStr);
        created = true;
    }

    std::optional<std::string> previousSession;
    bool changedCurrent = false;
    auto ensureCurrent = [&]() {
        if (req.setCurrent) {
            sessionSvc->use(targetSession);
            changedCurrent = true;
            return;
        }
        previousSession = sessionSvc->current();
        if (!previousSession || *previousSession != targetSession) {
            sessionSvc->use(targetSession);
            changedCurrent = true;
        }
    };

    bool selectorAdded = false;
    if (req.addSelector) {
        ensureCurrent();
        auto selectors = sessionSvc->listPathSelectors(targetSession);
        if (std::find(selectors.begin(), selectors.end(), rootStr) == selectors.end()) {
            sessionSvc->addPathSelector(rootStr, {}, {});
            selectorAdded = true;
        }
    } else if (req.setCurrent) {
        ensureCurrent();
    }

    if (req.intervalMs > 0)
        sessionSvc->setWatchIntervalMs(req.intervalMs, targetSession);
    sessionSvc->enableWatch(req.enable, targetSession);

    if (!req.setCurrent && changedCurrent) {
        if (previousSession && *previousSession != targetSession) {
            sessionSvc->use(*previousSession);
        } else if (!previousSession) {
            sessionSvc->close();
        }
    }

    MCPSessionWatchResponse out;
    out.session = targetSession;
    out.root = rootStr;
    out.enabled = sessionSvc->watchEnabled(targetSession);
    out.intervalMs = sessionSvc->watchIntervalMs(targetSession);
    out.created = created;
    out.selectorAdded = selectorAdded;
    co_return out;
}

boost::asio::awaitable<Result<MCPGraphResponse>>
MCPServer::handleGraphQuery(const MCPGraphRequest& req) {
    // Dispatch ingest action to the dedicated handler
    if (req.action == "ingest") {
        co_return co_await handleKgIngest(req);
    }
    if (req.action == "remove") {
        co_return Error{ErrorCode::InvalidArgument,
                        "graph no longer removes rows; use the graph_remove tool (or the "
                        "execute op graph_remove)"};
    }

    const auto symbolToJson = [](const auto& s) {
        json sj{{"node_key", s.nodeKey},
                {"label", s.label},
                {"qualified_name", s.qualifiedName},
                {"kind", s.kind},
                {"file_path", s.filePath}};
        if (s.startLine.has_value())
            sj["start_line"] = *s.startLine;
        if (s.endLine.has_value())
            sj["end_line"] = *s.endLine;
        return sj;
    };
    const auto relationToJson = [](const auto& r) {
        return json{{"relation", r.relation},
                    {"source", r.sourceLabel},
                    {"source_node_key", r.sourceNodeKey},
                    {"target", r.targetLabel},
                    {"target_node_key", r.targetNodeKey}};
    };

    if (req.action == "lookup") {
        auto clientRes = requireDaemonClient();
        if (!clientRes)
            co_return clientRes.error();
        yams::daemon::GraphSymbolLookupRequest dreq;
        dreq.symbol = req.symbol.empty() ? req.name : req.symbol;
        if (!req.file.empty()) {
            dreq.hasFile = true;
            dreq.file = req.file;
        }
        if (req.line >= 0) {
            dreq.hasLine = true;
            dreq.line = req.line;
        }
        auto res = co_await clientRes.value()->call<yams::daemon::GraphSymbolLookupRequest>(dreq);
        if (!res)
            co_return res.error();
        const auto& resp = res.value();
        MCPGraphResponse out;
        out.action = "lookup";
        json nav;
        nav["symbol"] = resp.symbol;
        nav["ambiguous"] = resp.ambiguous;
        nav["truncated"] = resp.truncated;
        nav["matches"] = json::array();
        for (const auto& m : resp.matches)
            nav["matches"].push_back(symbolToJson(m));
        nav["trail"] = json::array();
        for (const auto& r : resp.trail)
            nav["trail"].push_back(relationToJson(r));
        nav["warnings"] = resp.warnings;
        out.navResult = std::move(nav);
        co_return out;
    }

    if (req.action == "trace") {
        auto clientRes = requireDaemonClient();
        if (!clientRes)
            co_return clientRes.error();
        yams::daemon::GraphTraceRequest dreq;
        dreq.from = req.fromSymbol;
        dreq.to = req.toSymbol;
        if (req.depth > 1) {
            dreq.maxDepth = static_cast<uint64_t>(req.depth);
        }
        auto res = co_await clientRes.value()->call<yams::daemon::GraphTraceRequest>(dreq);
        if (!res)
            co_return res.error();
        const auto& resp = res.value();
        MCPGraphResponse out;
        out.action = "trace";
        json nav;
        nav["from"] = resp.from;
        nav["to"] = resp.to;
        nav["found"] = resp.found;
        nav["truncated"] = resp.truncated;
        nav["path"] = json::array();
        for (const auto& r : resp.path)
            nav["path"].push_back(relationToJson(r));
        nav["warnings"] = resp.warnings;
        out.navResult = std::move(nav);
        co_return out;
    }

    if (!req.action.empty() && req.action != "query") {
        co_return Error{ErrorCode::InvalidArgument, "Unknown graph action: " + req.action};
    }

    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();

    // Build daemon GraphQueryRequest from MCPGraphRequest
    yams::daemon::GraphQueryRequest dreq;
    dreq.documentHash = req.hash;
    dreq.documentName = req.name;
    dreq.nodeKey = req.nodeKey;
    dreq.nodeId = req.nodeId;

    // Mode flags
    dreq.listTypes = req.listTypes;
    // list_type doubles as the node type for isolated mode; the dispatcher checks list-by-type
    // first, so it must not also switch the request into listing when isolated is set.
    dreq.isolatedMode = req.isolated;
    dreq.listByType = !req.listType.empty() && !req.isolated;
    dreq.nodeType = req.listType;
    if (!req.relationFilters.empty()) {
        dreq.isolatedRelation = req.relationFilters.front();
    }

    // Traversal options
    dreq.relationFilters = req.relationFilters;
    if (!req.relation.empty() && dreq.relationFilters.empty()) {
        dreq.relationFilters.push_back(req.relation);
    }
    dreq.maxDepth = req.depth;
    dreq.limit = static_cast<uint32_t>(req.limit);
    dreq.offset = static_cast<uint32_t>(req.offset);
    dreq.reverseTraversal = req.reverse;

    // Output control
    dreq.includeNodeProperties = req.includeNodeProperties;
    dreq.includeEdgeProperties = req.includeEdgeProperties;
    dreq.hydrateFully = req.hydrateFully;

    // Snapshot scoping
    dreq.scopeToSnapshot = req.scopeSnapshot;

    // Send the request
    auto res = co_await clientRes.value()->call<yams::daemon::GraphQueryRequest>(dreq);
    if (!res) {
        co_return res.error();
    }

    const auto& resp = res.value();
    const auto traversalHints = buildTraversalRelationHints(resp);

    // Build MCP response
    MCPGraphResponse out;

    // Convert origin node to JSON
    out.origin = json::object();
    out.origin["nodeId"] = resp.originNode.nodeId;
    out.origin["type"] = resp.originNode.type;
    out.origin["nodeKey"] = resp.originNode.nodeKey;
    out.origin["documentHash"] = resp.originNode.documentHash;
    out.origin["documentPath"] = resp.originNode.documentPath;
    if (!resp.originNode.label.empty()) {
        out.origin["label"] = resp.originNode.label;
    }
    if (!resp.originNode.snapshotId.empty()) {
        out.origin["snapshotId"] = resp.originNode.snapshotId;
    }
    if (!resp.originNode.properties.empty()) {
        out.origin["properties"] = json::parse(resp.originNode.properties, nullptr, false);
    }

    // Convert connected nodes to JSON array
    out.connectedNodes = json::array();
    for (const auto& node : resp.connectedNodes) {
        json jnode;
        jnode["nodeId"] = node.nodeId;
        jnode["type"] = node.type;
        jnode["nodeKey"] = node.nodeKey;
        jnode["documentHash"] = node.documentHash;
        jnode["documentPath"] = node.documentPath;
        jnode["distance"] = node.distance;
        if (auto hintIt = traversalHints.find(node.nodeId); hintIt != traversalHints.end()) {
            jnode["via"] = hintIt->second;
        }
        if (!node.label.empty()) {
            jnode["label"] = node.label;
        }
        if (!node.snapshotId.empty()) {
            jnode["snapshotId"] = node.snapshotId;
        }
        if (!node.properties.empty()) {
            jnode["properties"] = json::parse(node.properties, nullptr, false);
        }
        out.connectedNodes.push_back(std::move(jnode));
    }

    // Convert node type counts
    out.nodeTypeCounts = json::object();
    for (const auto& [type, count] : resp.nodeTypeCounts) {
        out.nodeTypeCounts[type] = count;
    }

    // Copy statistics
    out.totalNodesFound = resp.totalNodesFound;
    out.totalEdgesTraversed = resp.totalEdgesTraversed;
    out.truncated = resp.truncated;
    out.maxDepthReached = resp.maxDepthReached;
    out.queryTimeMs = resp.queryTimeMs;
    out.kgAvailable = resp.kgAvailable;
    out.warning = resp.warning;

    co_return out;
}

boost::asio::awaitable<Result<MCPGraphResponse>>
MCPServer::handleKgIngest(const MCPGraphRequest& req) {
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();

    // Translate MCP DTO → daemon KgIngestRequest
    yams::daemon::KgIngestRequest dreq;
    dreq.documentHash = req.documentHash;
    dreq.skipExistingNodes = req.skipExistingNodes;
    dreq.skipExistingEdges = req.skipExistingEdges;
    dreq.ns = req.ns;

    dreq.nodes.reserve(req.nodes.size());
    for (const auto& n : req.nodes) {
        yams::daemon::KgIngestNode dn;
        dn.nodeKey = n.nodeKey;
        dn.label = n.label;
        dn.type = n.type;
        if (!n.properties.is_null())
            dn.properties = n.properties.dump();
        dreq.nodes.push_back(std::move(dn));
    }

    dreq.edges.reserve(req.edges.size());
    for (const auto& e : req.edges) {
        yams::daemon::KgIngestEdge de;
        de.srcNodeKey = e.srcNodeKey;
        de.dstNodeKey = e.dstNodeKey;
        de.relation = e.relation;
        de.weight = e.weight;
        if (!e.properties.is_null())
            de.properties = e.properties.dump();
        dreq.edges.push_back(std::move(de));
    }

    dreq.aliases.reserve(req.aliases.size());
    for (const auto& a : req.aliases) {
        yams::daemon::KgIngestAlias da;
        da.nodeKey = a.nodeKey;
        da.alias = a.alias;
        da.source = a.source;
        da.confidence = a.confidence;
        dreq.aliases.push_back(std::move(da));
    }

    auto res = co_await clientRes.value()->call<yams::daemon::KgIngestRequest>(dreq);
    if (!res) {
        co_return res.error();
    }

    const auto& resp = res.value();

    MCPGraphResponse out;
    out.action = "ingest";
    out.nodesInserted = resp.nodesInserted;
    out.nodesSkipped = resp.nodesSkipped;
    out.edgesInserted = resp.edgesInserted;
    out.edgesSkipped = resp.edgesSkipped;
    out.aliasesInserted = resp.aliasesInserted;
    out.aliasesSkipped = resp.aliasesSkipped;
    out.nodesUpdated = resp.nodesUpdated;
    out.edgesUpdated = resp.edgesUpdated;
    out.unresolvedEdges = json::array();
    for (const auto& edge : resp.unresolvedEdges) {
        out.unresolvedEdges.push_back(json{{"src_node_key", edge.srcNodeKey},
                                           {"dst_node_key", edge.dstNodeKey},
                                           {"relation", edge.relation},
                                           {"src_missing", edge.srcMissing},
                                           {"dst_missing", edge.dstMissing}});
    }
    out.aliasesUpdated = resp.aliasesUpdated;
    out.nsConflicts = json::array();
    for (const auto& c : resp.nsConflicts) {
        out.nsConflicts.push_back(json{{"kind", c.kind},
                                       {"node_key", c.nodeKey},
                                       {"src_node_key", c.srcNodeKey},
                                       {"dst_node_key", c.dstNodeKey},
                                       {"relation", c.relation},
                                       {"existing_ns", c.existingNs},
                                       {"requested_ns", c.requestedNs},
                                       {"reason", c.reason}});
    }
    out.errors = resp.errors;
    out.success = resp.success;
    // strict: a request that left anything unwritten for ownership or a missing endpoint is a
    // failure for the caller. The rows that were written stay written.
    if (req.strict && out.success && (!resp.nsConflicts.empty() || !resp.unresolvedEdges.empty())) {
        out.success = false;
        out.errors.push_back("strict: " + std::to_string(resp.nsConflicts.size()) +
                             " ns conflicts, " + std::to_string(resp.unresolvedEdges.size()) +
                             " unresolved edges");
    }

    co_return out;
}

boost::asio::awaitable<Result<MCPGraphResponse>>
MCPServer::handleKgRemove(const MCPGraphRequest& req) {
    // Fail closed before contacting the daemon: removal is always namespace-scoped.
    if (req.ns.empty()) {
        co_return Error{ErrorCode::InvalidArgument,
                        "graph_remove requires 'ns' (the properties.ns namespace); removal by "
                        "relation alone is not supported"};
    }
    auto clientRes = requireDaemonClient();
    if (!clientRes)
        co_return clientRes.error();

    yams::daemon::KgRemoveRequest dreq;
    dreq.ns = req.ns;
    dreq.relation = req.relation;
    dreq.dryRun = req.dryRun;
    dreq.includeForeignEdges = req.includeForeignEdges;
    auto res = co_await clientRes.value()->call<yams::daemon::KgRemoveRequest>(dreq);
    if (!res) {
        co_return res.error();
    }

    MCPGraphResponse out;
    out.action = "remove";
    out.nodesRemoved = res.value().nodesRemoved;
    out.edgesRemoved = res.value().edgesRemoved;
    out.foreignEdgesRemoved = res.value().foreignEdgesRemoved;
    out.refused = res.value().refused;
    out.dryRun = res.value().dryRun;
    out.success = !out.refused;
    if (out.refused) {
        out.errors.push_back("refused: " + std::to_string(out.foreignEdgesRemoved) +
                             " incident edges are not owned by '" + req.ns +
                             "'; nothing was removed. Pass include_foreign_edges=true to "
                             "remove them too");
    }
    co_return out;
}

#endif

} // namespace yams::mcp
