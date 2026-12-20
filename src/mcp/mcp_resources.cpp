#include <yams/mcp/mcp_server.h>

#if !defined(YAMS_WASI)
#include <yams/api/content_store.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#endif

#include <chrono>
#include <stdexcept>
#include <string>

namespace yams::mcp {

#if !defined(YAMS_WASI)
namespace {

json makeTextResourceResult(const std::string& uri, const std::string& mimeType, std::string text) {
    json content{{"uri", uri}, {"mimeType", mimeType}, {"text", std::move(text)}};
    return json{{"contents", json::array({std::move(content)})}};
}

json makeJsonResourceResult(const std::string& uri, json payload) {
    return makeTextResourceResult(uri, "application/json", payload.dump());
}

json daemonStatusToJson(const yams::daemon::StatusResponse& s) {
    json j;
    j["running"] = s.running;
    j["ready"] = s.ready;
    j["uptimeSeconds"] = s.uptimeSeconds;
    j["requestsProcessed"] = s.requestsProcessed;
    j["activeConnections"] = s.activeConnections;
    j["memoryUsageMb"] = s.memoryUsageMb;
    j["cpuUsagePercent"] = s.cpuUsagePercent;
    j["version"] = s.version;
    j["overallStatus"] = s.overallStatus;
    j["lifecycleState"] = s.lifecycleState;
    j["lastError"] = s.lastError;
    j["readinessStates"] = s.readinessStates;
    j["initProgress"] = s.initProgress;
    j["counters"] = s.requestCounts;
    j["counters"]["mcp_worker_threads"] = 0;
    j["counters"]["mcp_worker_active"] = false;
    j["counters"]["mcp_worker_queued"] = 0;
    j["counters"]["mcp_worker_processed"] = 0;
    j["counters"]["mcp_worker_failed"] = 0;
    return j;
}

} // namespace
#endif

json MCPServer::listResources() {
#if defined(YAMS_WASI)
    // WASI profile: no file-backed resources.
    return json{{"resources", json::array()}};
#else
    json resources = json::array();

    // MCP Apps: include UI resources only when negotiated.
    if (mcpAppsSupported_.load()) {
        json ui = uiResourcesAsMcpResources();
        if (ui.is_array()) {
            for (auto& item : ui) {
                resources.push_back(std::move(item));
            }
        }
    }

    // Add a resource for the YAMS storage statistics
    resources.push_back({{"uri", "yams://stats"},
                         {"name", "Storage Statistics"},
                         {"description", "Current YAMS storage statistics and health status"},
                         {"mimeType", "application/json"}});

    // Daemon status (symmetry with stats)
    resources.push_back({{"uri", "yams://status"},
                         {"name", "Daemon Status"},
                         {"description", "YAMS daemon status and readiness metrics"},
                         {"mimeType", "application/json"}});

    // Add a resource for recent documents
    resources.push_back({{"uri", "yams://recent"},
                         {"name", "Recent Documents"},
                         {"description", "Recently added documents in YAMS storage"},
                         {"mimeType", "application/json"}});

    return {{"resources", resources}};
#endif
}

json MCPServer::readResource(const std::string& uri) {
#if defined(YAMS_WASI)
    (void)uri;
    throw std::runtime_error("Resources not supported in WASI build");
#else
    if (mcpAppsSupported_.load() && isUiResourceUri(uri)) {
        return readUiResource(uri);
    }

    if (uri == "yams://stats") {
        // Get storage statistics
        auto local = ensureLocalServicesInitialized();
        if (!local.store) {
            return makeJsonResourceResult(uri, json{{"error", "Storage not initialized"}});
        }
        auto stats = local.store->getStats();
        auto health = local.store->checkHealth();

        return makeJsonResourceResult(uri, json{{"storage",
                                                 {{"totalObjects", stats.totalObjects},
                                                  {"totalBytes", stats.totalBytes},
                                                  {"uniqueBlocks", stats.uniqueBlocks},
                                                  {"deduplicatedBytes", stats.deduplicatedBytes}}},
                                                {"health",
                                                 {{"isHealthy", health.isHealthy},
                                                  {"status", health.status},
                                                  {"warnings", health.warnings},
                                                  {"errors", health.errors}}}});
    } else if (uri == "yams://status") {
        try {
            auto st = yams::cli::run_result(fetchDaemonStatus(DaemonStatusFetchMode::BestEffort),
                                            std::chrono::seconds(3));
            if (!st) {
                return makeJsonResourceResult(
                    uri, json{{"error", std::string("status error: ") + st.error().message}});
            }
            if (!st.value().has_value()) {
                return makeJsonResourceResult(uri, json{{"error", "status unavailable"}});
            }
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            return makeJsonResourceResult(uri, daemonStatusToJson(*st.value()));
        } catch (...) {
            return makeJsonResourceResult(uri, json{{"error", "status exception"}});
        }
    } else if (uri == "yams://recent") {
        // Get recent documents
        auto local = ensureLocalServicesInitialized();
        if (!local.metadataRepo) {
            return makeJsonResourceResult(uri,
                                          json{{"error", "Metadata repository not initialized"}});
        }
        auto docsResult = metadata::queryDocumentsByPattern(*local.metadataRepo, "%");
        if (!docsResult) {
            return makeJsonResourceResult(uri, json{{"error", "Failed to list documents"}});
        }
        auto docs = docsResult.value();
        // Limit to 20 most recent
        if (docs.size() > 20) {
            docs.resize(20);
        }

        json docList = json::array();
        for (const auto& doc : docs) {
            docList.push_back({{"hash", doc.sha256Hash},
                               {"name", doc.fileName},
                               {"size", doc.fileSize},
                               {"mimeType", doc.mimeType}});
        }

        return makeJsonResourceResult(uri, json{{"documents", std::move(docList)}});
    } else {
        throw std::runtime_error("Unknown resource URI: " + uri);
    }
#endif
}

} // namespace yams::mcp
