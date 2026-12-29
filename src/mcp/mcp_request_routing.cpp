#include <yams/mcp/mcp_server.h>
#include <yams/profiling.h>

#include <spdlog/spdlog.h>
#include <chrono>

namespace yams::mcp {

namespace {

spdlog::level::level_enum parseMcpLogLevel(const std::string& level) {
    if (level == "trace")
        return spdlog::level::trace;
    if (level == "debug")
        return spdlog::level::debug;
    if (level == "info" || level == "notice")
        return spdlog::level::info;
    if (level == "warning" || level == "warn")
        return spdlog::level::warn;
    if (level == "error")
        return spdlog::level::err;
    if (level == "critical" || level == "alert" || level == "emergency")
        return spdlog::level::critical;
    return spdlog::level::info;
}

} // namespace

std::optional<MessageResult>
MCPServer::dispatchCoreMethod(const json& id, const std::string& method, const json& params) {
    if (lifecycle_.load(std::memory_order_acquire) == LifecycleState::ShutdownRequested &&
        method != "exit" && method != "notifications/cancelled") {
        return MessageResult{createError(id, protocol::INVALID_REQUEST, "Server is shutting down")};
    }

    if (method == "initialize") {
        if (spdlog::should_log(spdlog::level::debug)) {
            spdlog::debug("MCP handling initialize request with params: {}", params.dump());
        }
        auto initResult = initialize(params);

        spdlog::debug("MCP initialize returned: is_null={}, is_object={}, empty={}, size={}",
                      initResult.is_null(), initResult.is_object(), initResult.empty(),
                      initResult.size());

        if (initResult.contains("_initialize_error")) {
            spdlog::error("MCP initialize failed with error");
            return MessageResult{json{{"jsonrpc", "2.0"},
                                      {"id", id},
                                      {"error",
                                       {{"code", initResult["code"]},
                                        {"message", initResult["message"]},
                                        {"data", initResult["data"]}}}}};
        }

        spdlog::debug("MCP initialize successful, protocol version: {}",
                      initResult.value("protocolVersion", "unknown"));
        auto response = createResponse(id, initResult);
        spdlog::debug("MCP createResponse returned: is_null={}, is_object={}, size={}",
                      response.is_null(), response.is_object(), response.size());
        return MessageResult{std::move(response)};
    }

    if (method == "notifications/cancelled") {
        nlohmann::json cancelId;
        if (params.contains("id")) {
            cancelId = params["id"];
        } else if (params.contains("requestId")) {
            cancelId = params["requestId"];
        } else {
            spdlog::warn("notifications/cancelled missing id/requestId");
            return MessageResult{Error{ErrorCode::InvalidArgument, "Missing id/requestId"}};
        }
        cancelRequest(cancelId);
        return MessageResult{Error{ErrorCode::Success, "notification"}};
    }

    if (method == "notifications/initialized") {
        markClientInitialized();
        return MessageResult{Error{ErrorCode::Success, "notification"}};
    }

    if (method == "ping") {
        return MessageResult{createResponse(id, json::object())};
    }

    if (method == "shutdown") {
        spdlog::debug("Shutdown request received, preparing for exit");
        (void)lifecycle_.transitionIf(
            [](LifecycleState s) {
                return s == LifecycleState::Idle || s == LifecycleState::Running;
            },
            LifecycleState::ShutdownRequested);
        return MessageResult{createResponse(id, json::object())};
    }

    if (method == "exit") {
        spdlog::debug("Exit request received");
        if (externalShutdown_) {
            // externalShutdown_ uses keep-running polarity (true = keep running, false = stop).
            externalShutdown_->store(false, std::memory_order_release);
        }
        lifecycle_.store(LifecycleState::Stopping, std::memory_order_release);
        return MessageResult{Error{ErrorCode::Success, "notification"}};
    }

    if (method == "tools/list") {
        recordEarlyFeatureUse();
        return MessageResult{createResponse(id, listTools())};
    }

    if (method == "tools/call") {
        YAMS_ZONE_SCOPED_N("mcp::tool_call");
#ifdef TRACY_ENABLE
        const auto toolStart = std::chrono::steady_clock::now();
#endif
        recordEarlyFeatureUse();
        const auto toolName = params.value("name", "");
        static const json kEmptyArgs = json::object();
        const auto argsIt = params.find("arguments");
        const json& toolArgs =
            (argsIt != params.end() && !argsIt->is_null()) ? *argsIt : kEmptyArgs;
        const auto progressToken = extractProgressToken(params);
        if (spdlog::should_log(spdlog::level::debug)) {
            spdlog::debug("MCP tool call: '{}' with args: {}", toolName, toolArgs.dump());
        }
        sendProgress("tool", 0.0, std::string("calling ") + toolName, progressToken);
        json raw = callTool(toolName, toolArgs);
#ifdef TRACY_ENABLE
        const auto toolUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - toolStart)
                                .count();
        YAMS_PLOT("mcp::tool_call_us", static_cast<double>(toolUs));
#endif

        if (raw.is_object() && raw.contains("error")) {
            json err = raw["error"];
            return MessageResult{
                json{{"jsonrpc", protocol::JSONRPC_VERSION}, {"error", err}, {"id", id}}};
        }

        sendProgress("tool", 100.0, std::string("completed ") + toolName, progressToken);
        return MessageResult{createResponse(id, raw)};
    }

    if (method == "resources/list") {
        return MessageResult{createResponse(id, listResources())};
    }

    if (method == "resources/read") {
#if defined(YAMS_WASI)
        return MessageResult{
            Error{ErrorCode::NotSupported, "Resources are not supported on WASI build"}};
#else
        YAMS_ZONE_SCOPED_N("mcp::resource_read");
#ifdef TRACY_ENABLE
        const auto resStart = std::chrono::steady_clock::now();
#endif
        std::string uri = params.value("uri", "");
        auto res = createResponse(id, readResource(uri));
#ifdef TRACY_ENABLE
        YAMS_PLOT("mcp::resource_read_us",
                  static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(
                                          std::chrono::steady_clock::now() - resStart)
                                          .count()));
#endif
        return MessageResult{std::move(res)};
#endif
    }

    if (method == "prompts/list") {
        return MessageResult{createResponse(id, listPrompts())};
    }

    if (method == "prompts/get") {
#if defined(YAMS_WASI)
        return MessageResult{
            Error{ErrorCode::NotSupported, "Prompts are not supported on WASI build"}};
#else
        std::string name = params.value("name", "");
        json args = params.value("arguments", json::object());
        return MessageResult{handlePromptGet(id, name, args)};
#endif
    }

    if (method == "logging/setLevel") {
        if (!areYamsExtensionsEnabled()) {
            return MessageResult{
                json{{"jsonrpc", protocol::JSONRPC_VERSION},
                     {"error",
                      {{"code", -32601},
                       {"message", "Method not available (extensions disabled): " + method}}},
                     {"id", id}}};
        }
        const auto level = params.value("level", "info");
        spdlog::set_level(parseMcpLogLevel(level));
        return MessageResult{createResponse(id, json::object())};
    }

    return std::nullopt;
}

} // namespace yams::mcp
