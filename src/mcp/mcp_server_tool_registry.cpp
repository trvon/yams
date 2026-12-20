// SPDX-License-Identifier: GPL-3.0-or-later
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#include <spdlog/spdlog.h>
#include <memory>
#include <optional>
#include <sstream>
#include <string>

namespace yams::mcp {

void MCPServer::initializeToolRegistry() {
    toolRegistry_ = std::make_unique<ToolRegistry>();

    // Define annotation presets for different tool categories (MCP 2024-11-05)
    ToolAnnotation readOnlyAnnotation{.readOnlyHint = true,
                                      .destructiveHint = false,
                                      .idempotentHint = true,
                                      .openWorldHint = false};
#if !defined(YAMS_WASI)
    ToolAnnotation sessionAnnotation{.readOnlyHint = false,
                                     .destructiveHint = false,
                                     .idempotentHint = false,
                                     .openWorldHint = false};
#endif

    // Non-daemon tool used for protocol feature validation.
    // This stays fully in-process so unit tests can exercise tool result shaping
    // (content + structuredContent gating by negotiated protocol version).
    auto makeEchoHandler = [this]() {
        return [this](const json& args) mutable -> boost::asio::awaitable<json> {
            try {
                std::string text;
                if (args.is_object() && args.contains("text") && args["text"].is_string()) {
                    text = args["text"].get<std::string>();
                }

                json data = json{{"text", text}, {"length", text.size()}};

                std::optional<json> structured;
                if (negotiatedProtocolVersion_ >= "2024-11-05") {
                    structured = json{{"type", "tool_result"}, {"data", data}};
                }

                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("echo: ") + text)}),
                    std::move(structured),
                    /*is_error=*/false);
            } catch (const json::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("JSON error: ") + e.what())}),
                    std::nullopt, true);
            } catch (const std::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("Error: ") + e.what())}), std::nullopt,
                    true);
            }
        };
    };

    toolRegistry_->registerRawTool(
        "mcp.echo", makeEchoHandler(),
        json{{"type", "object"}, {"properties", {{"text", json{{"type", "string"}}}}}},
        "Echo input for MCP protocol testing", "Echo", readOnlyAnnotation);

#if defined(YAMS_WASI)
    // WASI builds currently don't support the daemon-backed tool surface.
    // Keep the server usable for MCP handshake + tool discovery.
    toolRegistry_->registerTool<MCPStatusRequest, MCPStatusResponse>(
        "status", [this](const MCPStatusRequest& req) { return handleGetStatus(req); },
        json{{"type", "object"},
             {"properties",
              {{"detailed",
                {{"type", "boolean"},
                 {"description", "Include verbose metrics"},
                 {"default", false}}}}}},
        "Get status for the in-process WASI MCP server", "Get Status", readOnlyAnnotation);
#else
    // Always register standard MCP tools
    toolRegistry_->registerRawTool(
        "search",
        [this](const json& args) mutable -> boost::asio::awaitable<json> {
            try {
                auto req = MCPSearchRequest::fromJson(args);
                auto result = co_await handleSearchDocuments(req);

                if (!result) {
                    co_return yams::mcp::wrapToolResultStructured(
                        json::array(
                            {content::text(std::string("Error: ") + result.error().message)}),
                        std::nullopt, true);
                }

                const auto& out = result.value();

                std::ostringstream summary;
                summary << "Search";
                if (!req.query.empty()) {
                    summary << " for '" << req.query << "'";
                }
                if (!req.type.empty()) {
                    summary << " (type=" << req.type << ")";
                }
                summary << ": total=" << out.total;
                if (!out.paths.empty()) {
                    summary << ", paths=" << out.paths.size();
                } else {
                    summary << ", results=" << out.results.size();
                }
                if (out.executionTimeMs > 0) {
                    summary << ", time=" << out.executionTimeMs << "ms";
                }

                std::optional<json> structured;
                if (negotiatedProtocolVersion_ >= "2024-11-05") {
                    structured = json{{"type", "tool_result"}, {"data", out.toJson()}};
                }
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(summary.str())}), std::move(structured),
                    /*is_error=*/false);
            } catch (const json::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("JSON error: ") + e.what())}),
                    std::nullopt, true);
            } catch (const std::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("Error: ") + e.what())}), std::nullopt,
                    true);
            }
        },
        json{
            {"type", "object"},
            {"properties",
             {{"query", {{"type", "string"}, {"description", "Search query"}}},
              {"limit", {{"type", "integer"}, {"description", "Maximum results"}, {"default", 10}}},
              {"fuzzy",
               {{"type", "boolean"}, {"description", "Enable fuzzy search"}, {"default", false}}},
              {"similarity",
               {{"type", "number"}, {"description", "Similarity threshold"}, {"default", 0.7}}},
              {"type", {{"type", "string"}, {"description", "Search type"}, {"default", "hybrid"}}},
              {"paths_only",
               {{"type", "boolean"}, {"description", "Return only paths"}, {"default", false}}},
              {"path_pattern",
               {{"type", "string"},
                {"description", "Single path pattern (glob) to filter results"}}},
              {"include_patterns",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "Multiple path patterns (glob) to filter results (OR logic). "
                                "Preferred over path_pattern for multiple patterns."}}},
              {"tags",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "Filter by tags (YAMS extension)"}}},
              {"match_all_tags",
               {{"type", "boolean"},
                {"description", "Require all tags to match (AND logic)"},
                {"default", false}}},
              {"cwd",
               {{"type", "string"},
                {"description",
                 "Scope search to files under this directory path (absolute or relative)"}}}}},
            {"required", json::array({"query"})}},
        "Search documents using hybrid search (vector + full-text + knowledge graph)",
        "Search Documents", readOnlyAnnotation);

    toolRegistry_->registerRawTool(
        "grep",
        [this](const json& args) mutable -> boost::asio::awaitable<json> {
            try {
                auto req = MCPGrepRequest::fromJson(args);
                auto result = co_await handleGrepDocuments(req);

                if (!result) {
                    co_return yams::mcp::wrapToolResultStructured(
                        json::array(
                            {content::text(std::string("Error: ") + result.error().message)}),
                        std::nullopt, true);
                }

                const auto& out = result.value();
                std::ostringstream summary;
                summary << "Grep";
                if (!req.pattern.empty()) {
                    summary << " for '" << req.pattern << "'";
                }
                summary << ": matches=" << out.matchCount << ", files=" << out.fileCount;

                std::optional<json> structured;
                if (negotiatedProtocolVersion_ >= "2024-11-05") {
                    structured = json{{"type", "tool_result"}, {"data", out.toJson()}};
                }
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(summary.str())}), std::move(structured),
                    /*is_error=*/false);
            } catch (const json::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("JSON error: ") + e.what())}),
                    std::nullopt, true);
            } catch (const std::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("Error: ") + e.what())}), std::nullopt,
                    true);
            }
        },
        json{{"type", "object"},
             {"properties",
              {{"pattern", {{"type", "string"}, {"description", "Regex pattern to search"}}},
               {"name",
                {{"type", "string"},
                 {"description", "Optional file name or subpath to scope search"}}},
               {"paths",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Paths to search"}}},
               {"include_patterns",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "File include globs (e.g., '*.md')"}}},
               {"subpath",
                {{"type", "boolean"},
                 {"description", "Allow suffix match for path-like names"},
                 {"default", true}}},
               {"ignore_case",
                {{"type", "boolean"},
                 {"description", "Case insensitive search"},
                 {"default", false}}},
               {"line_numbers",
                {{"type", "boolean"}, {"description", "Show line numbers"}, {"default", false}}},
               {"context", {{"type", "integer"}, {"description", "Context lines"}, {"default", 0}}},
               {"fast_first",
                {{"type", "boolean"},
                 {"description", "Return a fast semantic-first burst"},
                 {"default", false}}},
               {"tags",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Filter by tags"}}},
               {"match_all_tags",
                {{"type", "boolean"},
                 {"description", "Require all tags to match (AND logic)"},
                 {"default", false}}},
               {"cwd",
                {{"type", "string"},
                 {"description",
                  "Scope grep to files under this directory path (absolute or relative)"}}}}},
             {"required", json::array({"pattern"})}},
        "Search documents using regular expressions with grep-like functionality", "Grep Search",
        readOnlyAnnotation);

    registerDocumentToolRegistry();
    registerSessionAndGraphToolRegistry();

    // ── Code Mode: composite tool surface ──
    // Replace individual tools with 3 composite tools (query/execute/session).
    // Individual tools remain in internalRegistry_ for dispatch by the composite handlers.
    {
        spdlog::info("MCP: registering composite query/execute/session tools");

        // Save a reference to the fully-populated registry for internal dispatch
        auto fullRegistry = std::move(toolRegistry_);
        toolRegistry_ = std::make_unique<ToolRegistry>();

        // Re-register mcp.echo (always available)
        toolRegistry_->registerRawTool(
            "mcp.echo",
            [fullReg =
                 fullRegistry.get()](const json& args) mutable -> boost::asio::awaitable<json> {
                co_return co_await fullReg->callTool("mcp.echo", args);
            },
            json{{"type", "object"}, {"properties", {{"text", json{{"type", "string"}}}}}},
            "Echo input for MCP protocol testing", "Echo", readOnlyAnnotation);

        // Re-register doctor (always available in code mode)
        toolRegistry_->registerRawTool(
            "doctor",
            [fullReg =
                 fullRegistry.get()](const json& args) mutable -> boost::asio::awaitable<json> {
                co_return co_await fullReg->callTool("doctor", args);
            },
            json{{"type", "object"},
                 {"properties",
                  {{"verbose",
                    {{"type", "boolean"},
                     {"description", "Include detailed subsystem diagnostics"},
                     {"default", true}}}}}},
            "Diagnose daemon IPC connectivity, socket path, and readiness", "Doctor",
            readOnlyAnnotation);

        // 1. query — read-only pipeline
        toolRegistry_->registerRawTool(
            "query",
            [this](const json& args) mutable -> boost::asio::awaitable<json> {
                co_return co_await handlePipelineQuery(args);
            },
            json{{"type", "object"},
                 {"properties",
                  {{"steps",
                    {{"type", "array"},
                     {"description",
                      "Ordered pipeline steps. Each step's result is available as $prev in "
                      "subsequent steps."},
                     {"items",
                      {{"type", "object"},
                       {"properties",
                        {{"op",
                          {{"type", "string"},
                           {"enum", json::array({"search", "grep", "list", "file_history", "diff",
                                                 "list_collections", "list_snapshots",
                                                 "suggest_context", "semantic_dedupe", "graph",
                                                 "get", "status", "describe"})}}},
                         {"params",
                          {{"type", "object"},
                           {"description",
                            "Operation-specific parameters. Use describe op to discover "
                            "schemas."}}}}},
                       {"required", json::array({"op"})}}}}}}},
                 {"required", json::array({"steps"})}},
            "Read-only operations: search, grep, list, file_history, diff, list_collections, "
            "list_snapshots, suggest_context, semantic_dedupe, graph, get, status. Supports "
            "multi-step pipelines where each step can reference $prev results. Use "
            "{\"op\":\"describe\"} to discover available operations and their parameter schemas.",
            "Query YAMS", readOnlyAnnotation);

        // 2. execute — write batch
        toolRegistry_->registerRawTool(
            "execute",
            [this](const json& args) mutable -> boost::asio::awaitable<json> {
                co_return co_await handleBatchExecute(args);
            },
            json{{"type", "object"},
                 {"properties",
                  {{"operations",
                    {{"type", "array"},
                     {"description", "Ordered write operations. Executed sequentially; "
                                     "stops on first error "
                                     "unless continueOnError is true."},
                     {"items",
                      {{"type", "object"},
                       {"properties",
                        {{"op",
                          {{"type", "string"},
                           {"enum", json::array({"add", "update", "delete", "restore", "download",
                                                 "graph_ingest", "graph_remove"})}}},
                         {"params",
                          {{"type", "object"},
                           {"description",
                            "Operation-specific parameters. Use query tool's describe op to "
                            "discover schemas."}}}}},
                       {"required", json::array({"op", "params"})}}}}},
                   {"continueOnError",
                    {{"type", "boolean"},
                     {"description",
                      "If true, continue executing remaining operations after a failure."},
                     {"default", false}}}}},
                 {"required", json::array({"operations"})}},
            "Write operations: add, update, delete, restore, download, graph_ingest, "
            "graph_remove. Supports batching multiple operations in a single call.",
            "Execute YAMS Operations",
            ToolAnnotation{.readOnlyHint = false,
                           .destructiveHint = true,
                           .idempotentHint = false,
                           .openWorldHint = false});

        // 3. session — session lifecycle
        if (areYamsExtensionsEnabled()) {
            toolRegistry_->registerRawTool(
                "session",
                [this](const json& args) mutable -> boost::asio::awaitable<json> {
                    co_return co_await handleSessionAction(args);
                },
                json{{"type", "object"},
                     {"properties",
                      {{"action",
                        {{"type", "string"},
                         {"enum", json::array({"start", "stop", "pin", "unpin", "watch"})}}},
                       {"params",
                        {{"type", "object"},
                         {"description", "Action-specific parameters. Use query tool's "
                                         "describe op to discover "
                                         "schemas."}}}}},
                     {"required", json::array({"action"})}},
                "Session lifecycle: start, stop, pin, unpin, watch.", "Manage Sessions",
                sessionAnnotation);
        }

        // Transfer ownership: keep fullRegistry alive as internalRegistry_ for dispatch
        internalRegistry_ = std::move(fullRegistry);
    }
#endif
}
} // namespace yams::mcp
