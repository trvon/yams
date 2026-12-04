#include <yams/mcp/mcp_server.h>
#include <yams/mcp/mode_router.h>

#include <boost/asio/awaitable.hpp>

#include <nlohmann/json.hpp>

#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

namespace yams::mcp {

namespace {

json extractCompositeStepParams(const json& step) {
    json params = step.value("params", json::object());
    if (!params.is_object()) {
        params = json::object();
    }

    if (!step.is_object()) {
        return params;
    }

    for (const auto& [key, value] : step.items()) {
        if (key == "op" || key == "params") {
            continue;
        }
        if (!params.contains(key)) {
            params[key] = value;
        }
    }

    return params;
}

json extractToolResultData(json&& toolResult) {
    if (toolResult.contains("structuredContent") &&
        toolResult["structuredContent"].contains("data")) {
        return std::move(toolResult["structuredContent"]["data"]);
    }
    if (toolResult.contains("content") && toolResult["content"].is_array() &&
        !toolResult["content"].empty()) {
        auto& firstContent = toolResult["content"][0];
        if (firstContent.contains("text")) {
            try {
                if (firstContent["text"].is_string()) {
                    return json::parse(firstContent["text"].get_ref<const std::string&>());
                }
            } catch (...) {
                return json{{"text", firstContent["text"]}};
            }
            return json{{"text", firstContent["text"]}};
        }
    }
    return json::object();
}

std::optional<std::string> extractToolPrimaryError(const json& toolResult) {
    if (!toolResult.value("isError", false)) {
        return std::nullopt;
    }
    if (toolResult.contains("content") && toolResult["content"].is_array() &&
        !toolResult["content"].empty()) {
        const auto& first = toolResult["content"][0];
        if (first.contains("text") && first["text"].is_string()) {
            return first["text"].get<std::string>();
        }
    }
    return std::nullopt;
}

bool hasNonEmptyStringField(const json& object, std::string_view key) {
    auto it = object.find(std::string(key));
    return it != object.end() && it->is_string() && !it->get_ref<const std::string&>().empty();
}

bool hasGraphNodeIdField(const json& object) {
    auto it = object.find("node_id");
    if (it == object.end() || it->is_null()) {
        return false;
    }
    if (it->is_number_integer() || it->is_number_unsigned()) {
        return true;
    }
    return it->is_string() && !it->get_ref<const std::string&>().empty();
}

std::optional<std::string> normalizeQueryParamsForOp(const std::string& op, json& params) {
    if (!params.is_object()) {
        params = json::object();
    }

    if (op == "search") {
        if (!hasNonEmptyStringField(params, "query") && hasNonEmptyStringField(params, "q")) {
            params["query"] = params["q"];
        }
        if (!params.contains("paths_only") && params.contains("pathsOnly")) {
            params["paths_only"] = params["pathsOnly"];
        }
        if (!hasNonEmptyStringField(params, "path_pattern") &&
            hasNonEmptyStringField(params, "pathPattern")) {
            params["path_pattern"] = params["pathPattern"];
        }

        if (!hasNonEmptyStringField(params, "query") && !hasNonEmptyStringField(params, "hash")) {
            return "Provide 'query' for search text, or 'hash' for a direct hash lookup. If "
                   "you used 'q', rename it to 'query' or place it under step.params.";
        }
    }

    if (op == "get") {
        if (!hasNonEmptyStringField(params, "name") && hasNonEmptyStringField(params, "path")) {
            params["name"] = params["path"];
        }
        if (!params.contains("include_content") && params.contains("includeContent")) {
            params["include_content"] = params["includeContent"];
        }

        if (!hasNonEmptyStringField(params, "hash") && !hasNonEmptyStringField(params, "name")) {
            if (hasNonEmptyStringField(params, "query")) {
                return "Provide 'hash' or 'name' for get. If you want text lookup, use op "
                       "'search' with 'query'.";
            }
            if (hasNonEmptyStringField(params, "id")) {
                return "Provide 'hash' or 'name' for get. If this identifier is a document "
                       "hash, pass it as 'hash'.";
            }
            return "Provide 'hash' or 'name' for get. Use 'name' for a stored path/name "
                   "lookup.";
        }
    }

    if (op == "graph") {
        if (!hasNonEmptyStringField(params, "node_key") &&
            hasNonEmptyStringField(params, "nodeKey")) {
            params["node_key"] = params["nodeKey"];
        }
        if (!params.contains("node_id") && params.contains("nodeId")) {
            params["node_id"] = params["nodeId"];
        }
        if (!params.contains("list_types") && params.contains("listTypes")) {
            params["list_types"] = params["listTypes"];
        }

        const std::string action = params.value("action", std::string{"query"});
        if (action == "ingest" || action == "remove") {
            // The query tool is advertised read-only; graph writes go through execute.
            return "graph action '" + action +
                   "' is a write; use the execute tool with op 'graph_ingest' or "
                   "'graph_remove'";
        }
        {
            const bool hasTarget =
                hasNonEmptyStringField(params, "hash") || hasNonEmptyStringField(params, "name") ||
                hasNonEmptyStringField(params, "node_key") || hasGraphNodeIdField(params);
            const bool listTypes = params.value("list_types", false);
            const bool listByType = hasNonEmptyStringField(params, "list_type");
            if (!hasTarget && !listTypes && !listByType) {
                return "Provide one of 'hash', 'name', 'node_key', or 'node_id' for graph "
                       "queries, or set 'list_types': true.";
            }
        }
    }

    return std::nullopt;
}

} // namespace

// ── Code Mode helpers ──

// Resolve $prev references in a params object using the previous step's result.
// Supports: $prev, $prev.field, $prev.field[N], $prev.field[N].subfield
json MCPServer::resolvePrevRefs(const json& params, const json& prev) {
    if (!params.is_object()) {
        return params;
    }

    json resolved = params;
    for (auto& [key, val] : resolved.items()) {
        if (!val.is_string())
            continue;
        auto s = val.get<std::string>();
        if (!s.starts_with("$prev"))
            continue;

        // Parse the path after "$prev"
        std::string_view path(s);
        path.remove_prefix(5); // strip "$prev"

        const json* current = &prev;

        while (!path.empty() && current != nullptr) {
            if (path.starts_with('.')) {
                path.remove_prefix(1);
                // Read field name until next . or [
                auto end = path.find_first_of(".[");
                auto field = std::string(path.substr(0, end));
                if (current->is_object() && current->contains(field)) {
                    current = &(*current)[field];
                } else {
                    current = nullptr;
                }
                path.remove_prefix(end == std::string_view::npos ? path.size() : end);
            } else if (path.starts_with('[')) {
                path.remove_prefix(1);
                auto close = path.find(']');
                if (close == std::string_view::npos) {
                    current = nullptr;
                    break;
                }
                auto idxStr = std::string(path.substr(0, close));
                path.remove_prefix(close + 1);
                try {
                    auto idx = std::stoull(idxStr);
                    if (current->is_array() && idx < current->size()) {
                        current = &(*current)[idx];
                    } else {
                        current = nullptr;
                    }
                } catch (...) {
                    current = nullptr;
                }
            } else {
                current = nullptr;
            }
        }

        if (current != nullptr) {
            resolved[key] = *current;
        } else {
            resolved[key] = nullptr;
        }
    }

    return resolved;
}

// Describe a single operation or all operations
json MCPServer::describeOp(const std::string& target) const {
    struct OpMeta {
        std::string_view registryTool;
        std::string_view category; // "query", "execute", "session"
        bool readOnly;
    };

    static const std::unordered_map<std::string_view, OpMeta> kOpMeta = {
        {"search", {"search", "query", true}},
        {"grep", {"grep", "query", true}},
        {"list", {"list", "query", true}},
        {"file_history", {"file_history", "query", true}},
        {"diff", {"diff", "query", true}},
        {"get", {"get", "query", true}},
        {"status", {"status", "query", true}},
        {"list_collections", {"list_collections", "query", true}},
        {"list_snapshots", {"list_snapshots", "query", true}},
        {"suggest_context", {"suggest_context", "query", true}},
        {"semantic_dedupe", {"semantic_dedupe", "query", true}},
        {"graph", {"graph", "query", true}},
        {"download_jobs", {"download_jobs", "query", true}},
        {"add", {"add", "execute", false}},
        {"update", {"update", "execute", false}},
        {"delete", {"delete_by_name", "execute", false}},
        {"graph_ingest", {"graph", "execute", false}},
        {"graph_remove", {"graph_remove", "execute", false}},
        {"restore", {"restore", "execute", false}},
        {"download", {"download", "execute", false}},
        {"session_start", {"session_start", "session", false}},
        {"session_stop", {"session_stop", "session", false}},
        {"session_pin", {"session_pin", "session", false}},
        {"session_unpin", {"session_unpin", "session", false}},
        {"session_watch", {"watch", "session", false}},
    };

    auto it = kOpMeta.find(target);
    if (it == kOpMeta.end()) {
        return json{{"error", "Unknown operation: " + target}, {"available", describeAllOps()}};
    }

    const ToolRegistry* registry =
        internalRegistry_ ? internalRegistry_.get() : toolRegistry_.get();
    json toolDescriptor;
    if (registry != nullptr) {
        const auto listed = registry->listTools();
        if (listed.contains("tools") && listed["tools"].is_array()) {
            for (const auto& tool : listed["tools"]) {
                if (tool.is_object() &&
                    tool.value("name", std::string{}) == it->second.registryTool) {
                    toolDescriptor = tool;
                    break;
                }
            }
        }
    }

    if (toolDescriptor.is_null()) {
        return json{{"error", "Operation not registered: " + target},
                    {"available", describeAllOps()}};
    }

    std::string description = toolDescriptor.value("description", std::string{});
    json paramsSchema = toolDescriptor.value("inputSchema", json{{"type", "object"}});

    static const std::unordered_set<std::string> kGraphIngestKeys = {
        "nodes", "edges", "aliases", "skip_existing_nodes", "skip_existing_edges", "ns", "strict",
    };

    if (target == "graph_ingest") {
        description =
            "Upsert knowledge-graph nodes, edges and aliases. Returns rows inserted, updated "
            "and skipped, and unresolved_edges for edges whose endpoints do not exist. Mark "
            "rows with properties.ns to keep them out of document cleanup.";
        json filteredProps = json::object();
        if (paramsSchema.contains("properties") && paramsSchema["properties"].is_object()) {
            for (const auto& [k, v] : paramsSchema["properties"].items()) {
                if (kGraphIngestKeys.contains(k)) {
                    filteredProps[k] = v;
                }
            }
        }
        paramsSchema = json{{"type", "object"}, {"properties", std::move(filteredProps)}};
    } else if (target == "graph") {
        if (paramsSchema.contains("properties") && paramsSchema["properties"].is_object()) {
            auto& props = paramsSchema["properties"];
            for (const auto& k : kGraphIngestKeys) {
                props.erase(k);
            }
            if (props.contains("action") && props["action"].is_object() &&
                props["action"].contains("enum") && props["action"]["enum"].is_array()) {
                json readActions = json::array();
                for (const auto& v : props["action"]["enum"]) {
                    if (v != "ingest") {
                        readActions.push_back(v);
                    }
                }
                props["action"]["enum"] = std::move(readActions);
            }
        }
    }

    return json{{"op", target},
                {"description", std::move(description)},
                {"paramsSchema", std::move(paramsSchema)},
                {"category", std::string(it->second.category)},
                {"readOnly", it->second.readOnly}};
}

json MCPServer::describeAllOps() const {
    return json{
        {"query_ops", json::array({"search", "grep", "list", "file_history", "diff",
                                   "list_collections", "list_snapshots", "suggest_context",
                                   "semantic_dedupe", "graph", "get", "status", "describe"})},
        {"execute_ops", json::array({"add", "update", "delete", "restore", "download",
                                     "graph_ingest", "graph_remove"})},
        {"session_ops", json::array({"start", "stop", "pin", "unpin", "watch"})}};
}

namespace {
const std::unordered_map<std::string, std::string>& queryOpTable() {
    static const std::unordered_map<std::string, std::string> table = {
        {"search", "search"},
        {"grep", "grep"},
        {"list", "list"},
        {"file_history", "file_history"},
        {"diff", "diff"},
        {"list_collections", "list_collections"},
        {"list_snapshots", "list_snapshots"},
        {"suggest_context", "suggest_context"},
        {"semantic_dedupe", "semantic_dedupe"},
        {"graph", "graph"},
        {"get", "get"},
        {"status", "status"},
        {"describe", "describe"},
    };
    return table;
}
} // namespace

boost::asio::awaitable<ModeRouterStepResult>
MCPServer::dispatchPipelineStep(std::string op, json params, std::size_t stepIndex,
                                std::shared_ptr<json> prevResultPtr) {
    ModeRouterStepResult step;
    step.stepIndex = stepIndex;
    step.op = op;

    auto fail = [&step](std::string message) {
        step.isError = true;
        step.primaryError = message;
        step.data = json{{"error", std::move(message)}};
    };

    if (op == "describe") {
        const auto target = params.value("target", std::string{});
        step.data = target.empty() ? describeAllOps() : describeOp(target);
    } else if (op == "search") {
        auto req = MCPSearchRequest::fromJson(params);
        auto result = co_await handleSearchDocuments(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "grep") {
        auto req = MCPGrepRequest::fromJson(params);
        auto result = co_await handleGrepDocuments(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "list") {
        auto req = MCPListDocumentsRequest::fromJson(params);
        auto result = co_await handleListDocuments(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "file_history") {
        auto req = MCPFileHistoryRequest::fromJson(params);
        auto result = co_await handleFileHistory(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "diff") {
        auto req = MCPDiffRequest::fromJson(params);
        auto result = co_await handleDiff(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "list_collections") {
        auto req = MCPListCollectionsRequest::fromJson(params);
        auto result = co_await handleListCollections(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "list_snapshots") {
        auto req = MCPListSnapshotsRequest::fromJson(params);
        auto result = co_await handleListSnapshots(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "suggest_context") {
        auto req = MCPSuggestContextRequest::fromJson(params);
        auto result = co_await handleSuggestContext(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "semantic_dedupe") {
        auto req = MCPSemanticDedupeRequest::fromJson(params);
        auto result = co_await handleSemanticDedupe(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "graph" && (params.value("action", std::string{}) == "ingest" ||
                                 params.value("action", std::string{}) == "remove")) {
        // The query tool is advertised read-only; graph writes go through execute.
        fail("graph action '" + params.value("action", std::string{}) +
             "' is a write; use the execute tool with op 'graph_ingest' or 'graph_remove'");
    } else if (op == "graph") {
        auto req = MCPGraphRequest::fromJson(params);
        auto result = co_await handleGraphQuery(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "get") {
        auto req = MCPRetrieveDocumentRequest::fromJson(params);
        auto result = co_await handleRetrieveDocument(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else if (op == "status") {
        auto req = MCPStatusRequest::fromJson(params);
        auto result = co_await handleGetStatus(req);
        if (!result) {
            fail(result.error().message);
        } else {
            step.data = result.value().toJson();
        }
    } else {
        auto toolResult = co_await internalRegistry_->callTool(op, params);
        step.isError = toolResult.value("isError", false);
        if (step.isError) {
            step.primaryError = extractToolPrimaryError(toolResult);
        }
        step.data = extractToolResultData(std::move(toolResult));
    }

    *prevResultPtr = step.data;
    co_return step;
}

boost::asio::awaitable<json> MCPServer::handlePipelineQuery(const json& args) {
    auto prevResultPtr = std::make_shared<json>(json::object());
    const auto& opTable = queryOpTable();

    if (args.contains("steps") && args["steps"].is_array()) {
        for (const auto& step : args["steps"]) {
            if (!step.is_object() || !step.contains("op")) {
                continue;
            }
            const auto op = step["op"].get<std::string>();
            if (!opTable.contains(op)) {
                co_return wrapToolResultStructured(
                    json::array({content::text(
                        "Error: '" + op +
                        "' is not a read operation. Use the 'execute' tool for write operations "
                        "(add, update, delete, restore, download).")}),
                    std::nullopt, true);
            }
        }
    }

    ModeRouterConfig cfg;
    cfg.kind = "read";
    cfg.stepsKey = "steps";
    cfg.summaryPrefix = "Pipeline";
    cfg.invalidOpHint =
        "Use the 'execute' tool for write operations (add, update, delete, restore, download).";
    cfg.opTable = opTable;
    cfg.stepProjector = projections::queryStepProjection;
    cfg.finalResultBuilder = projections::queryFinalResult;
    cfg.dispatchErrorsAreFatal = false;
    cfg.singleStepUnwrap = true;

    cfg.normalize = [prevResultPtr](const std::string& op,
                                    const json& params) -> ModeRouterNormalizeResult {
        json resolved = resolvePrevRefs(params, *prevResultPtr);
        if (op == "describe") {
            return ModeRouterNormalizeResult{std::move(resolved), std::nullopt};
        }
        auto err = normalizeQueryParamsForOp(op, resolved);
        return ModeRouterNormalizeResult{std::move(resolved), std::move(err)};
    };

    cfg.dispatch = [this, prevResultPtr](
                       std::string op, std::string /*target*/, json params,
                       std::size_t stepIndex) -> boost::asio::awaitable<ModeRouterStepResult> {
        co_return co_await dispatchPipelineStep(std::move(op), std::move(params), stepIndex,
                                                prevResultPtr);
    };

    ModeRouter router(std::move(cfg));
    co_return co_await router.handle(args, negotiatedProtocolVersion_, limitToolResultDup_);
}

boost::asio::awaitable<json> MCPServer::handleBatchExecute(const json& args) {
    ModeRouterConfig cfg;
    cfg.kind = "write";
    cfg.stepsKey = "operations";
    cfg.summaryPrefix = "Execute";
    cfg.invalidOpHint = "Use the 'query' tool for read operations (search, grep, list, etc).";
    cfg.opTable = {
        {"add", "add"},
        {"update", "update"},
        {"delete", "delete_by_name"},
        {"restore", "restore"},
        {"download", "download"},
        {"download_jobs", "download_jobs"},
        {"graph_ingest", "graph"},
        {"graph_remove", "graph_remove"},
    };
    cfg.stepProjector = projections::executeStepProjection;
    cfg.finalResultBuilder = projections::executeFinalResult;

    cfg.normalize = [](const std::string& op, json params) -> ModeRouterNormalizeResult {
        if (op == "add") {
            auto normalized = detail::normalizeAddParams(params);
            return ModeRouterNormalizeResult{std::move(normalized.params),
                                             std::move(normalized.error)};
        }
        if (op == "graph_ingest") {
            if (!params.is_object()) {
                params = json::object();
            }
            params["action"] = "ingest";
        }
        return ModeRouterNormalizeResult{std::move(params), std::nullopt};
    };

    cfg.dispatch = [this](std::string op, std::string target, json params,
                          std::size_t stepIndex) -> boost::asio::awaitable<ModeRouterStepResult> {
        auto toolResult = co_await internalRegistry_->callTool(target, params);
        ModeRouterStepResult step;
        step.stepIndex = stepIndex;
        step.op = std::move(op);
        step.isError = toolResult.value("isError", false);
        if (step.isError) {
            step.primaryError = extractToolPrimaryError(toolResult);
        }
        step.data = extractToolResultData(std::move(toolResult));
        co_return step;
    };

    ModeRouter router(std::move(cfg));
    json result = co_await router.handle(args, negotiatedProtocolVersion_, limitToolResultDup_);
    appendExecuteAddHint(result, args);
    co_return result;
}

void MCPServer::appendExecuteAddHint(json& result, const json& args) {
    if (!result.value("isError", false) || !args.contains("operations") ||
        !args["operations"].is_array()) {
        return;
    }
    bool sawAddWithUrl = false;
    bool sawAddWithTitleOrDesc = false;
    for (const auto& op : args["operations"]) {
        if (!op.is_object()) {
            continue;
        }
        if (op.value("op", std::string{}) != "add") {
            continue;
        }
        const auto params = extractCompositeStepParams(op);
        if (!params.is_object()) {
            continue;
        }
        if (params.contains("url")) {
            sawAddWithUrl = true;
        }
        if (params.contains("title") || params.contains("description")) {
            sawAddWithTitleOrDesc = true;
        }
    }
    if ((sawAddWithUrl || sawAddWithTitleOrDesc) && result.contains("content") &&
        result["content"].is_array()) {
        result["content"].push_back(content::text(
            "Hint: execute op 'add' expects {path} or {content}+{name} (optional: "
            "mime_type, tags, metadata, collection, snapshot_id). If you're trying to "
            "fetch a URL, use op 'download' with {url} and optional {post_index:true}."));
    }
}

boost::asio::awaitable<json> MCPServer::handleSessionAction(const json& args) {
    try {
        if (!args.contains("action") || !args["action"].is_string()) {
            co_return wrapToolResultStructured(
                json::array({content::text("Error: 'action' string is required")}), std::nullopt,
                true);
        }

        auto action = args["action"].get<std::string>();
        auto params = args.value("params", json::object());

        // Map action names to tool names
        static const std::unordered_map<std::string, std::string> actionToTool = {
            {"start", "session_start"}, {"stop", "session_stop"}, {"pin", "session_pin"},
            {"unpin", "session_unpin"}, {"watch", "watch"},
        };

        auto toolIt = actionToTool.find(action);
        if (toolIt == actionToTool.end()) {
            co_return wrapToolResultStructured(
                json::array({content::text("Error: Unknown session action '" + action +
                                           "'. Valid actions: start, stop, pin, unpin, watch")}),
                std::nullopt, true);
        }

        // Dispatch via the internal registry
        co_return co_await internalRegistry_->callTool(toolIt->second, params);
    } catch (const json::exception& e) {
        co_return wrapToolResultStructured(
            json::array({content::text(std::string("JSON error: ") + e.what())}), std::nullopt,
            true);
    } catch (const std::exception& e) {
        co_return wrapToolResultStructured(
            json::array({content::text(std::string("Error: ") + e.what())}), std::nullopt, true);
    }
}

} // namespace yams::mcp
