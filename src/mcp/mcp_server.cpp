#include <yams/common/fs_utils.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>
#include <yams/profiling.h>

#if !defined(YAMS_WASI)
#include "mcp_retrieval_options.h"

#include <yams/app/services/services.hpp>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/metadata_repository.h>
#endif

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/use_future.hpp>

#include <cmath>
#include <future>
#include <iomanip>
#include <mutex>
#include <thread>

#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <errno.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <random>
#include <regex>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

// Platform-specific includes for non-blocking I/O
#if defined(_WIN32)
#include <conio.h>
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#elif !defined(YAMS_WASI)
#include <poll.h>
#include <unistd.h>
#endif

namespace yams::mcp {

namespace {
#if !defined(YAMS_WASI)
std::string normalizedTokenString(std::string value) {
    for (char& c : value) {
        if (!std::isalnum(static_cast<unsigned char>(c))) {
            c = ' ';
        } else {
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        }
    }

    std::ostringstream out;
    std::istringstream in(value);
    std::string token;
    bool first = true;
    while (in >> token) {
        if (!first) {
            out << ' ';
        }
        out << token;
        first = false;
    }
    return out.str();
}

bool containsNormalizedToken(std::string_view haystack, std::string_view needle) {
    if (needle.empty()) {
        return false;
    }
    if (haystack == needle) {
        return true;
    }
    std::string paddedHaystack;
    paddedHaystack.reserve(haystack.size() + 2);
    paddedHaystack.push_back(' ');
    paddedHaystack.append(haystack);
    paddedHaystack.push_back(' ');

    std::string paddedNeedle;
    paddedNeedle.reserve(needle.size() + 2);
    paddedNeedle.push_back(' ');
    paddedNeedle.append(needle);
    paddedNeedle.push_back(' ');
    return paddedHaystack.find(paddedNeedle) != std::string::npos;
}

struct SuggestContextSuppressionState {
    std::unordered_set<std::string> snapshotIds;
    std::unordered_set<std::string> resultIds;
};

SuggestContextSuppressionState
loadSuggestContextSuppressionState(metadata::MetadataRepository& repo, std::string_view sessionName,
                                   std::string_view normalizedQuery) {
    SuggestContextSuppressionState state;
    if (sessionName.empty() || normalizedQuery.empty()) {
        return state;
    }

    auto recent = repo.getRecentFeedbackEvents(25);
    if (!recent) {
        return state;
    }

    for (const auto& event : recent.value()) {
        if (event.eventType != "suggest_context_served") {
            continue;
        }

        auto payload = nlohmann::json::parse(event.payloadJson, nullptr, false);
        if (payload.is_discarded() || !payload.is_object()) {
            continue;
        }

        if (payload.value("session_name", std::string{}) != sessionName) {
            continue;
        }

        const auto payloadQuery = normalizedTokenString(
            payload.value("normalized_query", payload.value("query", std::string{})));
        if (payloadQuery != normalizedQuery) {
            continue;
        }

        if (auto it = payload.find("snapshot_ids"); it != payload.end() && it->is_array()) {
            for (const auto& snapshotId : *it) {
                if (snapshotId.is_string()) {
                    state.snapshotIds.insert(snapshotId.get<std::string>());
                }
            }
        }
        if (auto it = payload.find("served_result_ids"); it != payload.end() && it->is_array()) {
            for (const auto& resultId : *it) {
                if (resultId.is_string()) {
                    state.resultIds.insert(resultId.get<std::string>());
                }
            }
        }
        break;
    }

    return state;
}

#endif

// Async variant to be used once MCP handlers become coroutine-based.

// No-op async bridge here; MCP dispatch below uses a detached thread
// to run yams::Task<> to completion off the io thread.

} // namespace

MessageResult MCPServer::handleRequest(const json& request) {
    YAMS_ZONE_SCOPED_N("mcp::handle_request");
#ifdef TRACY_ENABLE
    const auto reqStart = std::chrono::steady_clock::now();
    struct PlotGuard {
        std::chrono::steady_clock::time_point start;
        ~PlotGuard() {
            const auto elapsedUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - start)
                                       .count();
            YAMS_PLOT("mcp::request_us", static_cast<double>(elapsedUs));
        }
    } plotGuard{reqStart};
#endif
    auto id = request.value("id", json{});
    registerCancelable(id);
    struct CancelableGuard {
        MCPServer* server;
        const json* idPtr;
        ~CancelableGuard() { server->unregisterCancelable(*idPtr); }
    } cancelGuard{this, &id};
    try {
        // Extract method and params without deep-copying params DOM
        std::string method = request.value("method", "");
        static const json kEmptyParams = json::object();
        const auto paramsIt = request.find("params");
        const json& params =
            (paramsIt != request.end() && !paramsIt->is_null()) ? *paramsIt : kEmptyParams;
        const auto& id2 = id; // Reuse already extracted id

        if (spdlog::should_log(spdlog::level::debug)) {
            spdlog::debug("MCP server handling method: '{}' with id: {}", method, id.dump());
        }

        if (auto routed = dispatchCoreMethod(id2, method, params); routed.has_value()) {
            return std::move(*routed);
        }

        // Unknown method - return proper JSON-RPC error
        return json{{"jsonrpc", protocol::JSONRPC_VERSION},
                    {"error", {{"code", -32601}, {"message", "Method not found: " + method}}},
                    {"id", id}};
    } catch (const json::exception& e) {
        return Error{ErrorCode::InvalidArgument, std::string("JSON error: ") + e.what()};
    } catch (const std::exception& e) {
        return Error{ErrorCode::InternalError, std::string("Internal error: ") + e.what()};
    }
}

boost::asio::awaitable<MessageResult> MCPServer::handleRequestAsync(const json& request) {
#ifdef TRACY_ENABLE
    const auto reqStart = std::chrono::steady_clock::now();
#endif
    auto id = request.value("id", json{});
    registerCancelable(id);
    struct CancelableGuard {
        MCPServer* server;
        const json* idPtr;
        ~CancelableGuard() { server->unregisterCancelable(*idPtr); }
    } cancelGuard{this, &id};
    try {
        std::string method = request.value("method", "");
        static const json kEmptyParams = json::object();
        const auto paramsIt = request.find("params");
        const json& params =
            (paramsIt != request.end() && !paramsIt->is_null()) ? *paramsIt : kEmptyParams;

        if (spdlog::should_log(spdlog::level::debug)) {
            spdlog::debug("MCP server handling async method: '{}' with id: {}", method, id.dump());
        }

        if (method == "tools/call") {
            recordEarlyFeatureUse();
            const auto toolName = params.value("name", "");
            static const json kEmptyArgs = json::object();
            const auto argsIt = params.find("arguments");
            const json& toolArgs =
                (argsIt != params.end() && !argsIt->is_null()) ? *argsIt : kEmptyArgs;
            const auto progressToken = extractProgressToken(params);
            if (spdlog::should_log(spdlog::level::debug)) {
                spdlog::debug("MCP async tool call: '{}' with args: {}", toolName, toolArgs.dump());
            }
            sendProgress("tool", 0.0, std::string("calling ") + toolName, progressToken);

#ifdef TRACY_ENABLE
            const auto toolStart = std::chrono::steady_clock::now();
#endif
            json raw = co_await callToolAsync(toolName, toolArgs);
#ifdef TRACY_ENABLE
            const auto toolUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - toolStart)
                                    .count();
            YAMS_PLOT("mcp::tool_call_us", static_cast<double>(toolUs));
            YAMS_PLOT("mcp::request_us",
                      static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(
                                              std::chrono::steady_clock::now() - reqStart)
                                              .count()));
#endif
            if (raw.is_object() && raw.contains("error")) {
                const auto& err = raw["error"];
                sendProgress("tool", 100.0, std::string("completed ") + toolName, progressToken);
                co_return json{{"jsonrpc", protocol::JSONRPC_VERSION}, {"error", err}, {"id", id}};
            }

            sendProgress("tool", 100.0, std::string("completed ") + toolName, progressToken);
            co_return createResponse(id, raw);
        }

        if (auto routed = dispatchCoreMethod(id, method, params); routed.has_value()) {
            co_return std::move(*routed);
        }

        co_return json{{"jsonrpc", protocol::JSONRPC_VERSION},
                       {"error", {{"code", -32601}, {"message", "Method not found: " + method}}},
                       {"id", id}};
    } catch (const json::exception& e) {
        co_return Error{ErrorCode::InvalidArgument, std::string("JSON error: ") + e.what()};
    } catch (const std::exception& e) {
        co_return Error{ErrorCode::InternalError, std::string("Internal error: ") + e.what()};
    }
}

json MCPServer::listTools() {
    if (!toolRegistry_) {
        return json{{"tools", json::array()}};
    }

    json out = toolRegistry_->listTools();

    // Protocol-aware shaping for interoperability with strict clients.
    // - annotations were introduced in 2024-11-05
    // - title in tool metadata became available in 2025-03-26
    const bool supportsAnnotations = negotiatedProtocolVersion_ >= "2024-11-05";
    const bool supportsTitle = negotiatedProtocolVersion_ >= "2025-03-26";

    if (out.is_object() && out.contains("tools") && out["tools"].is_array()) {
        json shapedTools = json::array();
        shapedTools.get_ref<json::array_t&>().reserve(out["tools"].size());

        for (auto& tool : out["tools"]) {
            if (!tool.is_object()) {
                continue;
            }
            if (!supportsAnnotations) {
                tool.erase("annotations");
            }
            if (!supportsTitle) {
                tool.erase("title");
            }

            shapedTools.push_back(std::move(tool));
        }

        out["tools"] = std::move(shapedTools);
    }

    // MCP Apps: when UI is negotiated, link select tools to UI resources.
    // Tests currently expect nested `_meta.ui.resourceUri`.
    if (mcpAppsSupported_.load() && out.is_object() && out.contains("tools") &&
        out["tools"].is_array()) {
        // Ensure UI resources exist before we reference their URIs.
        ensureUiResourcesInitialized();

        for (auto& tool : out["tools"]) {
            if (!tool.is_object() || !tool.contains("name") || !tool["name"].is_string()) {
                continue;
            }
            const std::string name = tool["name"].get<std::string>();

            // Minimal Phase 1 linkage: provide at least one tool with an app UI.
            // Keep this conservative: the tool remains callable from the model.
            // In code mode, "query" is the composite tool covering search/grep/graph.
            if (name == "search" || name == "grep" || name == "graph" || name == "query") {
                // Compatibility: tests expect `_meta.ui.resourceUri`.
                tool["_meta"]["ui"]["resourceUri"] = "ui://yams/dashboard";
                tool["_meta"]["ui"]["visibility"] = json::array({"model", "app"});

                // Spec-style keys are often expressed as a single string key containing '/'.
                // Emit these too so hosts that key off the canonical extension path still work.
                tool["_meta"]["ui/resourceUri"] = "ui://yams/dashboard";
                tool["_meta"]["ui/visibility"] = json::array({"model", "app"});
            }
        }
    }

    return out;
}

// Tool calls live in mcp_tool_calls.cpp

// Code Mode composite tool helpers/handlers live in src/mcp/mcp_code_mode.cpp

json MCPServer::createResponse(const json& id, const json& result) {
    return json{{"jsonrpc", "2.0"}, {"id", id}, {"result", result}};
}

json MCPServer::createError(const json& id, int code, const std::string& message) {
    spdlog::warn("MCP server creating error response: code={}, message='{}'", code, message);
    return json{{"jsonrpc", "2.0"}, {"id", id}, {"error", {{"code", code}, {"message", message}}}};
}

void MCPServer::recordEarlyFeatureUse() {
    if (!initializedNotificationSeen_.load(std::memory_order_acquire)) {
        earlyFeatureUse_.store(true, std::memory_order_relaxed);
    }
}

// Helper: create a structured MCP logging notification (optional, in-band logging)
// Removed duplicate unused createLogNotification overload (previously: level + data +
// logger)

/* Removed misplaced logging/setLevel block (should reside inside MCPServer::handleRequest)
 */

boost::asio::awaitable<Result<MCPSuggestContextResponse>>
MCPServer::handleSuggestContext(const MCPSuggestContextRequest& req) {
#if defined(YAMS_WASI)
    (void)req;
    co_return Error{ErrorCode::NotSupported, "suggest_context is not supported on WASI build"};
#else
    auto query = normalizedTokenString(req.query);
    if (query.empty()) {
        co_return Error{ErrorCode::InvalidArgument, "query is required"};
    }

    MCPSuggestContextResponse response;
    response.query = req.query;

    std::shared_ptr<metadata::ConnectionPool> suggestContextPool;
    std::unique_ptr<metadata::MetadataRepository> suggestContextRepo;
    auto ensureSuggestContextRepo = [&](bool required) -> Result<metadata::MetadataRepository*> {
        if (suggestContextRepo) {
            return suggestContextRepo.get();
        }

        auto dataDir = daemon_client_config_.dataDir;
        if (dataDir.empty()) {
            dataDir = yams::config::get_data_dir();
        }
        metadata::ConnectionPoolConfig poolConfig;
        poolConfig.minConnections = 1;
        poolConfig.maxConnections = 2;
        poolConfig.readOnly = false;
        suggestContextPool =
            std::make_shared<metadata::ConnectionPool>((dataDir / "yams.db").string(), poolConfig);
        auto init = suggestContextPool->initialize();
        if (!init) {
            if (!required) {
                suggestContextPool.reset();
                return static_cast<metadata::MetadataRepository*>(nullptr);
            }
            return Error{ErrorCode::DatabaseError,
                         "Failed to initialize metadata pool: " + init.error().message};
        }

        suggestContextRepo = std::make_unique<metadata::MetadataRepository>(*suggestContextPool);
        return suggestContextRepo.get();
    };

    const auto suppressionQuery = query;

    if (!testSuggestContextOverrides_.empty()) {
        SuggestContextSuppressionState suppression;
        if (!req.sessionName.empty()) {
            auto repoResult = ensureSuggestContextRepo(false);
            if (repoResult && repoResult.value() != nullptr) {
                suppression = loadSuggestContextSuppressionState(*repoResult.value(),
                                                                 req.sessionName, suppressionQuery);
            }
        }

        for (const auto& overrideEntry : testSuggestContextOverrides_) {
            if (suppression.snapshotIds.contains(overrideEntry.snapshotId)) {
                continue;
            }

            MCPSuggestContextResponse::Suggestion suggestion;
            suggestion.snapshotId = overrideEntry.snapshotId;
            suggestion.label = overrideEntry.label;
            suggestion.directoryPath = overrideEntry.directoryPath;
            for (const auto& supporting : overrideEntry.supportingResults) {
                if (suppression.resultIds.contains(supporting.id)) {
                    continue;
                }
                suggestion.score += supporting.score;
                suggestion.supportingResults.push_back(MCPSuggestContextResponse::SupportingResult{
                    supporting.id, supporting.hash, supporting.title, supporting.path,
                    supporting.score, supporting.snippet});
            }
            suggestion.supportingResultCount = suggestion.supportingResults.size();
            if (suggestion.supportingResultCount == 0) {
                continue;
            }
            response.suggestions.push_back(std::move(suggestion));
        }
        std::sort(response.suggestions.begin(), response.suggestions.end(),
                  [](const auto& lhs, const auto& rhs) { return lhs.score > rhs.score; });
        if (response.suggestions.size() > req.limit) {
            response.suggestions.resize(req.limit);
        }
        response.total = response.suggestions.size();

        co_return response;
    }

    MCPSearchRequest searchReq;
    searchReq.query = req.query;
    searchReq.limit = std::max<size_t>(req.limit * 8, size_t{20});
    searchReq.type = "hybrid";
    searchReq.useSession = req.useSession;
    searchReq.sessionName = req.sessionName;

    auto searchResult = co_await handleSearchDocuments(searchReq);
    if (!searchResult) {
        co_return searchResult.error();
    }

    struct SnapshotAccumulator {
        std::string snapshotId;
        std::string label;
        std::string directoryPath;
        double score{0.0};
        std::vector<MCPSuggestContextResponse::SupportingResult> supportingResults;
    };

    std::vector<std::string> hashes;
    hashes.reserve(searchResult.value().results.size());
    for (const auto& result : searchResult.value().results) {
        if (!result.hash.empty()) {
            hashes.push_back(result.hash);
        }
    }

    std::unordered_map<std::string, metadata::DocumentInfo> docsByHash;
    std::unordered_map<int64_t, std::unordered_map<std::string, metadata::MetadataValue>>
        metadataById;
    SuggestContextSuppressionState suppression;
    if (!hashes.empty() || !req.sessionName.empty()) {
        auto repoResult = ensureSuggestContextRepo(!hashes.empty());
        if (!repoResult) {
            co_return repoResult.error();
        }
        auto* repo = repoResult.value();
        if (repo != nullptr && !req.sessionName.empty()) {
            suppression =
                loadSuggestContextSuppressionState(*repo, req.sessionName, suppressionQuery);
        }
        if (repo == nullptr || hashes.empty()) {
            goto suggest_context_metadata_loaded;
        }

        auto docsResult = repo->batchGetDocumentsByHash(hashes);
        if (!docsResult) {
            co_return Error{ErrorCode::DatabaseError,
                            "Failed to load documents for suggest_context: " +
                                docsResult.error().message};
        }
        docsByHash = std::move(docsResult.value());

        std::vector<int64_t> docIds;
        docIds.reserve(docsByHash.size());
        for (const auto& [hash, doc] : docsByHash) {
            (void)hash;
            docIds.push_back(doc.id);
        }
        auto mdResult = repo->getMetadataForDocuments(docIds);
        if (!mdResult) {
            co_return Error{ErrorCode::DatabaseError,
                            "Failed to load metadata for suggest_context: " +
                                mdResult.error().message};
        }
        metadataById = std::move(mdResult.value());
    }

suggest_context_metadata_loaded:

    std::unordered_map<std::string, SnapshotAccumulator> accumulators;
    for (const auto& result : searchResult.value().results) {
        if (suppression.resultIds.contains(result.id)) {
            continue;
        }

        std::string snapshotId;
        std::string snapshotLabel;
        std::string directoryPath;

        if (!result.hash.empty()) {
            auto docIt = docsByHash.find(result.hash);
            if (docIt != docsByHash.end()) {
                auto mdIt = metadataById.find(docIt->second.id);
                if (mdIt != metadataById.end()) {
                    auto snapshotIt = mdIt->second.find("snapshot_id");
                    if (snapshotIt != mdIt->second.end()) {
                        snapshotId = snapshotIt->second.asString();
                    }
                    auto labelIt = mdIt->second.find("snapshot_label");
                    if (labelIt != mdIt->second.end()) {
                        snapshotLabel = labelIt->second.asString();
                    }
                    auto dirIt = mdIt->second.find("directory_path");
                    if (dirIt != mdIt->second.end()) {
                        directoryPath = dirIt->second.asString();
                    }
                }
                if (directoryPath.empty()) {
                    directoryPath = docIt->second.filePath;
                }
            }
        }

        if (snapshotId.empty()) {
            continue;
        }
        if (suppression.snapshotIds.contains(snapshotId)) {
            continue;
        }

        auto& acc = accumulators[snapshotId];
        if (acc.snapshotId.empty()) {
            acc.snapshotId = snapshotId;
        }
        if (acc.label.empty()) {
            acc.label = snapshotLabel;
        }
        if (acc.directoryPath.empty()) {
            acc.directoryPath = directoryPath;
        }

        double score = static_cast<double>(result.score);
        const auto labelNorm = normalizedTokenString(acc.label);
        const auto dirNorm = normalizedTokenString(acc.directoryPath);
        if (containsNormalizedToken(labelNorm, query)) {
            score += 0.35;
        }
        if (containsNormalizedToken(dirNorm, query)) {
            score += 0.2;
        }
        if (!result.title.empty() &&
            containsNormalizedToken(normalizedTokenString(result.title), query)) {
            score += 0.15;
        }
        if (!std::isfinite(score)) {
            score = 0.0;
        }

        acc.score += score;
        if (acc.supportingResults.size() < 3) {
            acc.supportingResults.push_back(MCPSuggestContextResponse::SupportingResult{
                result.id, result.hash, result.title, result.path, static_cast<float>(score),
                result.snippet});
        }
    }

    std::vector<MCPSuggestContextResponse::Suggestion> suggestions;
    suggestions.reserve(accumulators.size());
    for (auto& [snapshotId, acc] : accumulators) {
        (void)snapshotId;
        std::sort(acc.supportingResults.begin(), acc.supportingResults.end(),
                  [](const auto& lhs, const auto& rhs) { return lhs.score > rhs.score; });
        suggestions.push_back(MCPSuggestContextResponse::Suggestion{
            acc.snapshotId, acc.label, acc.directoryPath, acc.score, acc.supportingResults.size(),
            std::move(acc.supportingResults)});
    }

    std::sort(suggestions.begin(), suggestions.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.score > rhs.score; });
    if (suggestions.size() > req.limit) {
        suggestions.resize(req.limit);
    }

    response.total = suggestions.size();
    response.suggestions = std::move(suggestions);
    co_return response;
#endif
}

boost::asio::awaitable<Result<MCPSemanticDedupeResponse>>
MCPServer::handleSemanticDedupe(const MCPSemanticDedupeRequest& req) {
#if defined(YAMS_WASI)
    (void)req;
    co_return Error{ErrorCode::NotSupported, "semantic_dedupe is not supported on WASI build"};
#else
    auto dataDir = daemon_client_config_.dataDir;
    if (dataDir.empty()) {
        dataDir = yams::config::get_data_dir();
    }
    metadata::ConnectionPoolConfig poolConfig;
    poolConfig.minConnections = 1;
    poolConfig.maxConnections = 2;
    poolConfig.readOnly = true;
    auto pool =
        std::make_shared<metadata::ConnectionPool>((dataDir / "yams.db").string(), poolConfig);
    auto init = pool->initialize();
    if (!init) {
        co_return Error{ErrorCode::DatabaseError,
                        "Failed to initialize metadata pool: " + init.error().message};
    }

    metadata::MetadataRepository repo(*pool);
    MCPSemanticDedupeResponse response;

    std::vector<metadata::SemanticDuplicateGroupDetail> details;
    if (!req.groupKey.empty()) {
        auto groupResult = repo.getSemanticDuplicateGroupByKey(req.groupKey);
        if (!groupResult) {
            co_return Error{ErrorCode::DatabaseError, "Failed to load semantic duplicate group: " +
                                                          groupResult.error().message};
        }
        if (groupResult.value().has_value()) {
            std::vector<int64_t> docIds;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            if (groupResult.value()->canonicalDocumentId.has_value()) {
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                docIds.push_back(*groupResult.value()->canonicalDocumentId);
            }
            auto grouped = repo.getSemanticDuplicateGroupsForDocuments(docIds);
            if (!grouped) {
                co_return Error{ErrorCode::DatabaseError,
                                "Failed to load semantic duplicate members: " +
                                    grouped.error().message};
            }
            auto it = grouped.value().find(docIds.empty() ? 0 : docIds.front());
            if (it != grouped.value().end()) {
                details.push_back(it->second);
            } else {
                details.push_back(
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    metadata::SemanticDuplicateGroupDetail{std::move(*groupResult.value()), {}});
            }
        }
    } else if (!req.documentIds.empty()) {
        auto grouped = repo.getSemanticDuplicateGroupsForDocuments(req.documentIds);
        if (!grouped) {
            co_return Error{ErrorCode::DatabaseError,
                            "Failed to load semantic duplicate groups: " + grouped.error().message};
        }
        std::unordered_set<std::string> seen;
        for (auto& [docId, detail] : grouped.value()) {
            (void)docId;
            if (seen.insert(detail.group.groupKey).second) {
                details.push_back(std::move(detail));
            }
        }
    } else {
        auto groupsResult = repo.listSemanticDuplicateGroups(static_cast<int>(req.limit));
        if (!groupsResult) {
            co_return Error{ErrorCode::DatabaseError, "Failed to list semantic duplicate groups: " +
                                                          groupsResult.error().message};
        }
        std::vector<int64_t> canonicalIds;
        canonicalIds.reserve(groupsResult.value().size());
        for (const auto& group : groupsResult.value()) {
            if (group.canonicalDocumentId.has_value()) {
                canonicalIds.push_back(*group.canonicalDocumentId);
            }
        }
        auto grouped = repo.getSemanticDuplicateGroupsForDocuments(canonicalIds);
        if (!grouped) {
            co_return Error{ErrorCode::DatabaseError,
                            "Failed to load semantic duplicate group members: " +
                                grouped.error().message};
        }
        std::unordered_set<std::string> seen;
        for (const auto& group : groupsResult.value()) {
            if (group.canonicalDocumentId.has_value()) {
                auto it = grouped.value().find(*group.canonicalDocumentId);
                if (it != grouped.value().end() && seen.insert(it->second.group.groupKey).second) {
                    details.push_back(it->second);
                    continue;
                }
            }
            if (seen.insert(group.groupKey).second) {
                details.push_back(metadata::SemanticDuplicateGroupDetail{group, {}});
            }
        }
    }

    std::sort(details.begin(), details.end(), [](const auto& lhs, const auto& rhs) {
        return lhs.group.groupKey < rhs.group.groupKey;
    });
    if (details.size() > req.limit) {
        details.resize(req.limit);
    }

    response.total = details.size();
    response.groups.reserve(details.size());
    for (const auto& detail : details) {
        MCPSemanticDedupeResponse::Group group;
        group.groupKey = detail.group.groupKey;
        group.algorithmVersion = detail.group.algorithmVersion;
        group.status = detail.group.status;
        group.reviewState = detail.group.reviewState;
        group.canonicalDocumentId = detail.group.canonicalDocumentId.value_or(0);
        group.memberCount = detail.group.memberCount;
        group.maxPairScore = detail.group.maxPairScore;
        group.threshold = detail.group.threshold.value_or(0.0);
        group.evidenceJson = detail.group.evidenceJson;
        for (const auto& member : detail.members) {
            group.members.push_back(MCPSemanticDedupeResponse::Member{
                member.documentId, member.role, member.decision, member.reason,
                member.similarityToCanonical.value_or(0.0), member.titleOverlap.value_or(0.0),
                member.pathOverlap.value_or(0.0), member.pairScore.value_or(0.0)});
        }
        response.groups.push_back(std::move(group));
    }

    co_return response;
#endif
}

// ---------------- Lifecycle helper implementations ----------------

void MCPServer::markClientInitialized() {
    spdlog::info("MCP marking client as initialized");
    initializedNotificationSeen_.store(true);
    initialized_.store(true);
}

json MCPServer::buildServerCapabilities() const {
    // Per MCP 2025-06-18 spec: advertise listChanged:true since we support the notification
    // even though tools are primarily static (registered at startup)
    json caps = {{"tools", {{"listChanged", true}}},
                 {"prompts", {{"listChanged", false}}},
                 {"resources", {{"subscribe", false}, {"listChanged", false}}},
                 {"logging", json::object()},
                 {"experimental", json::object()}};

    // OpenCode validates `capabilities.experimental.*` against a schema.
    // In practice it expects these entries to be objects (not booleans).
    // We support cancel + progress (when tokens are supplied), so advertise as empty
    // objects.
    if (cancellationSupported_) {
        caps["experimental"]["cancellation"] = json::object();
    }
    if (progressSupported_) {
        caps["experimental"]["progress"] = json::object();
    }

    // Add MCP Apps extension capability if supported by client
    if (mcpAppsSupported_.load()) {
        caps["extensions"] = {
            {"io.modelcontextprotocol/ui", {{"mimeTypes", json::array({mcpAppsMimeType_})}}}};
    }

    return caps;
}

MessageResult MCPServer::processMessage(const json& message) {
    auto result = json_utils::validate_jsonrpc_message(message);
    if (!result) {
        return result.error();
    }

    auto& request = result.value();
    if (request.is_object() && request.value("method", std::string{}) == "tools/call") {
        // Capture id before moving request into the coroutine frame so a 30s timeout cannot
        // leave `handleRequestAsync` holding a dangling reference to a destroyed local.
        const json requestId = request.value("id", json(nullptr));
        auto runAsync = [this,
                         req = std::move(request)]() -> boost::asio::awaitable<MessageResult> {
            co_return co_await handleRequestAsync(req);
        };
#if defined(YAMS_WASI)
        auto future = boost::asio::co_spawn(boost::asio::system_executor(), std::move(runAsync),
                                            boost::asio::use_future);
#else
        auto future = boost::asio::co_spawn(yams::daemon::GlobalIOContext::global_executor(),
                                            std::move(runAsync), boost::asio::use_future);
#endif
        auto status = future.wait_for(std::chrono::seconds(30));
        if (status != std::future_status::ready) {
            return json{{"jsonrpc", "2.0"},
                        {"error", {{"code", -32603}, {"message", "Tool call timed out after 30s"}}},
                        {"id", requestId}};
        }
        return future.get();
    }

    return handleRequest(request);
}

} // namespace yams::mcp
