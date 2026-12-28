#include "mcp_request_slot.hpp"

#include <spdlog/spdlog.h>

#include <atomic>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace yams::mcp {

thread_local std::string MCPServer::tlsSessionId_;
thread_local std::function<void(const std::string&, const nlohmann::json&)>
    MCPServer::tlsHttpPublisher_;

namespace {
std::string requestIdKey(const nlohmann::json& id) {
    return id.is_string() ? id.get<std::string>() : id.dump();
}
} // namespace

std::optional<nlohmann::json> MCPServer::extractProgressToken(const nlohmann::json& params) {
    try {
        if (params.is_object() && params.contains("_meta") && params["_meta"].is_object()) {
            const auto& meta = params["_meta"];
            if (meta.contains("progressToken") && !meta["progressToken"].is_null()) {
                return meta["progressToken"];
            }
        }
    } catch (const std::exception& error) {
        spdlog::debug("MCP progress token parse failed: {}", error.what());
    } catch (...) {
        spdlog::debug("MCP progress token parse failed with unknown error");
    }
    return std::nullopt;
}

void MCPServer::registerCancelable(const nlohmann::json& id) {
    if (id.is_null())
        return;
    std::lock_guard<std::mutex> lk(cancelMutex_);
    std::string key = requestIdKey(id);
    if (cancelTokens_.find(key) == cancelTokens_.end()) {
        cancelTokens_[key] = std::make_shared<std::atomic<bool>>(false);
    }
}

void MCPServer::unregisterCancelable(const nlohmann::json& id) {
    if (id.is_null())
        return;
    std::lock_guard<std::mutex> lk(cancelMutex_);
    const std::string key = requestIdKey(id);
    if (activeRequestSlots_.find(key) == activeRequestSlots_.end()) {
        cancelTokens_.erase(key);
    }
}

void MCPServer::cancelRequest(const nlohmann::json& id) {
    if (id.is_null())
        return;
    std::shared_ptr<ActiveRequestSlot> slot;
    {
        std::lock_guard<std::mutex> lk(cancelMutex_);
        const std::string key = requestIdKey(id);
        if (auto it = cancelTokens_.find(key); it != cancelTokens_.end()) {
            it->second->store(true, std::memory_order_release);
        } else {
            cancelTokens_[key] = std::make_shared<std::atomic<bool>>(true);
        }
        if (auto sit = activeRequestSlots_.find(key); sit != activeRequestSlots_.end()) {
            slot = sit->second;
            slot->settled.store(true, std::memory_order_release);
        }
    }
    if (slot) {
        slot->cancelAll();
    }
}

bool MCPServer::isCanceled(const nlohmann::json& id) const {
    if (id.is_null())
        return false;
    std::lock_guard<std::mutex> lk(cancelMutex_);
    auto it = cancelTokens_.find(requestIdKey(id));
    if (it == cancelTokens_.end())
        return false;
    return it->second->load(std::memory_order_acquire);
}

void MCPServer::handleCancelRequest(const nlohmann::json& params,
                                    [[maybe_unused]] const nlohmann::json& id) {
    nlohmann::json target;
    if (params.contains("id")) {
        target = params["id"];
    } else if (params.contains("requestId")) {
        target = params["requestId"];
    } else {
        spdlog::warn("cancel: missing id/requestId field");
        return;
    }
    cancelRequest(target);
    spdlog::info("Cancel requested for original id '{}'", requestIdKey(target));
    sendProgress("cancel", 100.0, "Cancellation acknowledged", extractProgressToken(params));
}

void MCPServer::sendProgress(const std::string& /*phase*/, double percent,
                             const std::string& message,
                             std::optional<nlohmann::json> progressToken) {
    // Per MCP spec, notifications/progress MUST carry the request's explicit progressToken.
    // Never read thread_local state here: coroutines suspend/resume across worker threads.
    if (!progressToken.has_value() || progressToken->is_null()) {
        return;
    }

    double clamped = percent;
    if (clamped < 0.0)
        clamped = 0.0;
    if (clamped > 100.0)
        clamped = 100.0;

    json p = {{"progressToken", *progressToken}, {"progress", clamped}, {"total", 100.0}};
    if (!message.empty())
        p["message"] = message;
    sendResponse({{"jsonrpc", "2.0"}, {"method", "notifications/progress"}, {"params", p}});
}

void MCPServer::beginSessionContext(
    std::string sessionId,
    std::function<void(const std::string&, const nlohmann::json&)> publisher) {
    tlsSessionId_ = std::move(sessionId);
    tlsHttpPublisher_ = std::move(publisher);
}

void MCPServer::endSessionContext() {
    tlsSessionId_.clear();
    tlsHttpPublisher_ = nullptr;
}

void MCPServer::notifyToolsListChanged() {
    json notification = {{"jsonrpc", "2.0"},
                         {"method", "notifications/tools/list_changed"},
                         {"params", json::object()}};
    sendResponse(notification);
    spdlog::debug("Sent notifications/tools/list_changed");
}

} // namespace yams::mcp
