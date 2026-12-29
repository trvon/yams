#include "mcp_request_slot.hpp"

#include <yams/common/fs_utils.h>
#include <yams/core/uuid.h>
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#if !defined(YAMS_WASI)
#include <yams/api/content_store.h>
#include <yams/api/content_store_builder.h>
#include <yams/app/services/document_ingestion_service.h>
#include <yams/app/services/factory.hpp>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/cli/daemon_helpers.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/global_io_context.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/socket_utils.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#endif

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/this_coro.hpp>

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
#include <string_view>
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

// In-band logging helper (level + message variant) - YAMS extension, not standard MCP
static nlohmann::json createLogNotification(const std::string& level, const std::string& message) {
    // NOTE: This is a YAMS-specific extension. Standard MCP only supports notifications/log from
    // client->server Wrap simple textual message inside a data object for consistency with the
    // (level,data,logger) overload
    nlohmann::json params = {{"level", level}, {"data", nlohmann::json{{"message", message}}}};
    return {{"jsonrpc", "2.0"}, {"method", "notifications/message"}, {"params", params}};
}

namespace {

constexpr std::string_view kTruncatedSuffix = "...[truncated]";

std::size_t jsonEscapedCharBytes(unsigned char c) noexcept {
    switch (c) {
        case '"':
        case '\\':
        case '\b':
        case '\f':
        case '\n':
        case '\r':
        case '\t':
            return 2;
        default:
            return (c < 0x20) ? 6 : 1;
    }
}

std::string truncateStringForJsonBytes(const std::string& input,
                                       std::size_t maxJsonSerializedContentBytes) {
    if (maxJsonSerializedContentBytes == 0) {
        return {};
    }

    const std::size_t contentBudget =
        (maxJsonSerializedContentBytes > kTruncatedSuffix.size())
            ? (maxJsonSerializedContentBytes - kTruncatedSuffix.size())
            : 0;
    std::size_t usedEscapedBytes = 0;
    std::size_t cutRawBytes = 0;
    std::size_t i = 0;
    const std::size_t n = input.size();

    while (i < n) {
        const auto c = static_cast<unsigned char>(input[i]);
        std::size_t cpLen = 1;
        std::size_t cpEscapedBytes = 0;

        if (c < 0x80) {
            cpEscapedBytes = jsonEscapedCharBytes(c);
        } else {
            if ((c & 0xE0) == 0xC0) {
                cpLen = 2;
            } else if ((c & 0xF0) == 0xE0) {
                cpLen = 3;
            } else if ((c & 0xF8) == 0xF0) {
                cpLen = 4;
            } else {
                break; // invalid lead byte; stop cleanly at valid UTF-8 boundary
            }
            if (i + cpLen > n) {
                break;
            }
            bool validCont = true;
            for (std::size_t k = 1; k < cpLen; ++k) {
                if ((static_cast<unsigned char>(input[i + k]) & 0xC0) != 0x80) {
                    validCont = false;
                    break;
                }
            }
            if (!validCont) {
                break;
            }
            cpEscapedBytes = cpLen;
        }

        if (usedEscapedBytes + cpEscapedBytes > maxJsonSerializedContentBytes) {
            break;
        }
        usedEscapedBytes += cpEscapedBytes;
        i += cpLen;
        if (usedEscapedBytes <= contentBudget) {
            cutRawBytes = i;
        }
    }

    if (i == n) {
        return input;
    }
    if (maxJsonSerializedContentBytes <= kTruncatedSuffix.size()) {
        return std::string("...").substr(0, maxJsonSerializedContentBytes);
    }
    return input.substr(0, cutRawBytes) + std::string(kTruncatedSuffix);
}

bool shrinkLargeStringsInObject(nlohmann::json& obj, std::size_t targetObjBytes) {
    if (!obj.is_object()) {
        return false;
    }
    std::size_t currentSize = obj.dump().size();
    if (currentSize <= targetObjBytes) {
        return false;
    }

    bool changed = false;
    auto shrinkKey = [&](const std::string& key) {
        if (currentSize <= targetObjBytes) {
            return;
        }
        auto it = obj.find(key);
        if (it == obj.end() || !it->is_string()) {
            return;
        }
        const auto& val = it->get_ref<const std::string&>();
        const std::size_t fieldSerialized = it->dump().size();
        const std::size_t overhead =
            currentSize > fieldSerialized ? (currentSize - fieldSerialized) : 0;
        const std::size_t innerBudget =
            targetObjBytes > (overhead + 2) ? (targetObjBytes - overhead - 2) : 0;
        std::string next = truncateStringForJsonBytes(val, innerBudget);
        if (next != val) {
            *it = std::move(next);
            changed = true;
            currentSize = obj.dump().size();
        }
    };

    for (const char* key : {"content", "output", "diff", "text", "snippet", "line"}) {
        shrinkKey(key);
    }

    if (currentSize > targetObjBytes) {
        std::vector<std::pair<std::size_t, std::string>> stringKeys;
        for (auto it = obj.begin(); it != obj.end(); ++it) {
            if (it.value().is_string() && it.key() != "truncated") {
                stringKeys.emplace_back(it.value().get_ref<const std::string&>().size(), it.key());
            }
        }
        std::sort(stringKeys.begin(), stringKeys.end(),
                  [](const auto& a, const auto& b) { return a.first > b.first; });
        for (const auto& [_, key] : stringKeys) {
            shrinkKey(key);
            if (currentSize <= targetObjBytes) {
                break;
            }
        }
    }
    return changed;
}

bool trimJsonArrayToBudget(nlohmann::json& arr, std::size_t maxArraySerializedBytes) {
    if (!arr.is_array() || arr.empty()) {
        return false;
    }
    const std::size_t originalSize = arr.size();
    std::size_t used = 2; // "[]"
    std::size_t kept = 0;
    for (std::size_t i = 0; i < originalSize; ++i) {
        const std::size_t elemBytes = arr[i].dump().size() + (i > 0 ? 1 : 0);
        if (used + elemBytes > maxArraySerializedBytes) {
            break;
        }
        used += elemBytes;
        ++kept;
    }

    bool modified = false;
    if (kept == 0) {
        const std::size_t elemBudget =
            maxArraySerializedBytes > 2 ? (maxArraySerializedBytes - 2) : 0;
        if (arr[0].is_object()) {
            if (shrinkLargeStringsInObject(arr[0], elemBudget)) {
                modified = true;
            }
            if (2 + arr[0].dump().size() <= maxArraySerializedBytes) {
                kept = 1;
            }
        } else if (arr[0].is_string()) {
            const auto& val = arr[0].get_ref<const std::string&>();
            const std::size_t innerBudget = elemBudget > 2 ? (elemBudget - 2) : 0;
            std::string next = truncateStringForJsonBytes(val, innerBudget);
            if (next != val) {
                arr[0] = std::move(next);
                modified = true;
            }
            if (2 + arr[0].dump().size() <= maxArraySerializedBytes) {
                kept = 1;
            }
        }
    }

    if (kept < originalSize) {
        arr.erase(arr.begin() + static_cast<std::ptrdiff_t>(kept), arr.end());
        modified = true;
    }
    return modified;
}

bool trimDataObject(nlohmann::json& data, std::size_t maxObjectBytes, int depth = 0) {
    if (!data.is_object()) {
        return false;
    }
    std::size_t curDataSize = data.dump().size();
    if (curDataSize <= maxObjectBytes) {
        return false;
    }

    bool modified = false;
    constexpr std::size_t kTruncatedFlagReserve = 24;

    // 1) For multi-step query/execute payloads, trim oversized inner step payloads before dropping
    // steps.
    if (depth < 2) {
        for (const char* listKey : {"steps", "results"}) {
            if (curDataSize <= maxObjectBytes) {
                break;
            }
            auto listIt = data.find(listKey);
            if (listIt == data.end() || !listIt->is_array() || listIt->empty()) {
                continue;
            }
            const bool looksLikeStepList =
                std::any_of(listIt->begin(), listIt->end(), [](const nlohmann::json& item) {
                    return item.is_object() && (item.contains("result") || item.contains("data"));
                });
            if (!looksLikeStepList) {
                continue;
            }

            const std::size_t stepCount = listIt->size();
            const std::size_t listSize = listIt->dump().size();
            const std::size_t listOverhead = curDataSize > listSize ? (curDataSize - listSize) : 0;
            const std::size_t listBudget =
                maxObjectBytes > (listOverhead + kTruncatedFlagReserve)
                    ? (maxObjectBytes - listOverhead - kTruncatedFlagReserve)
                    : 2;
            const std::size_t perStepBudget =
                std::max<std::size_t>(128, listBudget / std::max<std::size_t>(1, stepCount));

            for (auto& step : *listIt) {
                if (curDataSize <= maxObjectBytes) {
                    break;
                }
                if (!step.is_object()) {
                    continue;
                }
                const std::size_t stepSize = step.dump().size();
                if (stepSize <= perStepBudget) {
                    continue;
                }
                for (const char* innerKey : {"result", "data"}) {
                    auto innerIt = step.find(innerKey);
                    if (innerIt == step.end() || !innerIt->is_object()) {
                        continue;
                    }
                    const std::size_t innerSize = innerIt->dump().size();
                    const std::size_t stepShell = stepSize > innerSize ? (stepSize - innerSize) : 0;
                    const std::size_t innerBudget =
                        perStepBudget > (stepShell + kTruncatedFlagReserve)
                            ? (perStepBudget - stepShell - kTruncatedFlagReserve)
                            : 32;
                    if (trimDataObject(*innerIt, innerBudget, depth + 1)) {
                        (*innerIt)["truncated"] = true;
                        step["truncated"] = true;
                        modified = true;
                        curDataSize = data.dump().size();
                    }
                }
            }
        }
    }

    // 1.5) If data carries structured collection arrays alongside huge text fields (e.g.
    // MCPGrepResponse has both a 16 KiB `output` string and `matches`), cap oversized text fields
    // to a fair share first so they do not starve the primary structured array down to empty.
    if (curDataSize > maxObjectBytes) {
        const bool hasNonEmptyArray =
            std::any_of(data.begin(), data.end(),
                        [](const nlohmann::json& v) { return v.is_array() && !v.empty(); });
        if (hasNonEmptyArray) {
            const std::size_t stringFairBudget = std::max<std::size_t>(128, maxObjectBytes / 3);
            bool cappedString = false;
            for (const char* strKey : {"output", "content", "diff", "text"}) {
                auto it = data.find(strKey);
                if (it == data.end() || !it->is_string()) {
                    continue;
                }
                if (it->dump().size() > stringFairBudget) {
                    const auto& val = it->get_ref<const std::string&>();
                    std::string next = truncateStringForJsonBytes(
                        val, stringFairBudget > 2 ? (stringFairBudget - 2) : 0);
                    if (next != val) {
                        *it = std::move(next);
                        data["truncated"] = true;
                        modified = true;
                        cappedString = true;
                    }
                }
            }
            if (cappedString) {
                curDataSize = data.dump().size();
            }
        }
    }

    // 2) Trim collection arrays (priority order, then any remaining oversized array).
    auto trimArrayKey = [&](const std::string& key) {
        if (curDataSize <= maxObjectBytes) {
            return;
        }
        auto it = data.find(key);
        if (it == data.end() || !it->is_array() || it->empty()) {
            return;
        }
        const std::size_t arrSize = it->dump().size();
        const std::size_t otherBytes = curDataSize > arrSize ? (curDataSize - arrSize) : 0;
        const std::size_t reserve = data.contains("truncated") ? 0 : kTruncatedFlagReserve;
        const std::size_t arrBudget =
            maxObjectBytes > (otherBytes + reserve) ? (maxObjectBytes - otherBytes - reserve) : 2;
        if (trimJsonArrayToBudget(*it, arrBudget)) {
            data["truncated"] = true;
            modified = true;
            curDataSize = data.dump().size();
        }
    };

    for (const char* key :
         {"results", "matches", "documents", "nodes", "edges", "related", "versions", "history",
          "suggestions", "groups", "collections", "snapshots", "steps", "items", "entries"}) {
        trimArrayKey(key);
    }

    if (curDataSize > maxObjectBytes) {
        std::vector<std::pair<std::size_t, std::string>> arrayKeys;
        for (auto it = data.begin(); it != data.end(); ++it) {
            if (it.value().is_array() && !it.value().empty()) {
                arrayKeys.emplace_back(it.value().dump().size(), it.key());
            }
        }
        std::sort(arrayKeys.begin(), arrayKeys.end(),
                  [](const auto& a, const auto& b) { return a.first > b.first; });
        for (const auto& [_, key] : arrayKeys) {
            trimArrayKey(key);
        }
    }

    // 3) Trim oversized string fields on data itself.
    if (curDataSize > maxObjectBytes) {
        const std::size_t reserve = data.contains("truncated") ? 0 : kTruncatedFlagReserve;
        const std::size_t strTarget =
            maxObjectBytes > reserve ? (maxObjectBytes - reserve) : maxObjectBytes;
        if (shrinkLargeStringsInObject(data, strTarget)) {
            data["truncated"] = true;
            modified = true;
        }
    }

    return modified;
}

std::vector<std::size_t> indicesByTextSizeDesc(const nlohmann::json& items) {
    std::vector<std::pair<std::size_t, std::size_t>> ranked;
    ranked.reserve(items.size());
    for (std::size_t i = 0; i < items.size(); ++i) {
        std::size_t len = 0;
        if (items[i].is_object() && items[i].contains("text") && items[i]["text"].is_string()) {
            len = items[i]["text"].get_ref<const std::string&>().size();
        }
        ranked.emplace_back(len, i);
    }
    std::sort(ranked.begin(), ranked.end(),
              [](const auto& a, const auto& b) { return a.first > b.first; });
    std::vector<std::size_t> order;
    order.reserve(ranked.size());
    for (const auto& [_, idx] : ranked) {
        order.push_back(idx);
    }
    return order;
}

} // namespace

OversizedResponseTrimResult trimOversizedResponse(nlohmann::json message,
                                                  std::size_t maxPayloadBytes) {
    std::string serialized = message.dump();
    if (serialized.size() <= maxPayloadBytes || !message.is_object()) {
        return {false, std::move(serialized)};
    }

    constexpr std::size_t kMarkerReserve = 48;

    if (message.contains("result") && message["result"].is_object()) {
        auto& result = message["result"];
        bool dataTruncated = false;

        // 1) Drop duplicate pretty-printed JSON content[1..] before truncating data.
        if (result.contains("structuredContent") && result["structuredContent"].is_object() &&
            result.contains("content") && result["content"].is_array() &&
            result["content"].size() > 1) {
            result["content"].erase(result["content"].begin() + 1, result["content"].end());
            serialized = message.dump();
            if (serialized.size() <= maxPayloadBytes) {
                return {true, std::move(serialized)};
            }
        }

        // 2) Trim structuredContent.data structurally.
        if (result.contains("structuredContent") && result["structuredContent"].is_object() &&
            result["structuredContent"].contains("data") &&
            result["structuredContent"]["data"].is_object()) {
            auto& data = result["structuredContent"]["data"];
            const std::size_t envOverhead = serialized.size() - data.dump().size();
            const std::size_t targetDataBytes =
                maxPayloadBytes > (envOverhead + kMarkerReserve)
                    ? (maxPayloadBytes - envOverhead - kMarkerReserve)
                    : 32;
            if (trimDataObject(data, targetDataBytes)) {
                dataTruncated = true;
            }
            if (data.contains("truncated") && data["truncated"].is_boolean() &&
                data["truncated"].get<bool>()) {
                dataTruncated = true;
            }
        }

        // 3) Trim result.content text items largest-first (JSON string or plain text).
        serialized = message.dump();
        if (serialized.size() > maxPayloadBytes && result.contains("content") &&
            result["content"].is_array()) {
            for (const std::size_t idx : indicesByTextSizeDesc(result["content"])) {
                if (serialized.size() <= maxPayloadBytes) {
                    break;
                }
                auto& item = result["content"][idx];
                if (!item.is_object() || !item.contains("text") || !item["text"].is_string()) {
                    continue;
                }
                const auto text = item["text"].get<std::string>();
                const std::size_t textSerialized = item["text"].dump().size();
                const std::size_t nonTextOverhead =
                    serialized.size() > textSerialized ? (serialized.size() - textSerialized) : 0;

                auto parsedInner = nlohmann::json::parse(text, nullptr, false);
                if (!parsedInner.is_discarded() && parsedInner.is_object()) {
                    std::size_t innerBudget =
                        maxPayloadBytes > (nonTextOverhead + kMarkerReserve + 16)
                            ? (maxPayloadBytes - nonTextOverhead - kMarkerReserve - 16)
                            : 32;
                    for (int attempt = 0; attempt < 6; ++attempt) {
                        nlohmann::json candidate = parsedInner;
                        (void)trimDataObject(candidate, innerBudget);
                        candidate["truncated"] = true;
                        item["text"] = candidate.dump();
                        result["truncated"] = true;
                        serialized = message.dump();
                        if (serialized.size() <= maxPayloadBytes) {
                            break;
                        }
                        const std::size_t overshoot = serialized.size() - maxPayloadBytes;
                        innerBudget = (innerBudget > overshoot + 16)
                                          ? (innerBudget - overshoot - 16)
                                          : (innerBudget / 2);
                        if (innerBudget < 32) {
                            break;
                        }
                    }
                    dataTruncated = true;
                } else {
                    const std::size_t rawBudget =
                        maxPayloadBytes > (nonTextOverhead + kMarkerReserve)
                            ? (maxPayloadBytes - nonTextOverhead - kMarkerReserve)
                            : 0;
                    std::string next = truncateStringForJsonBytes(text, rawBudget);
                    if (next != text) {
                        item["text"] = std::move(next);
                        dataTruncated = true;
                        serialized = message.dump();
                    }
                }
            }
        }

        // 3b) Trim resources/read result.contents items largest-first.
        serialized = message.dump();
        if (serialized.size() > maxPayloadBytes && result.contains("contents") &&
            result["contents"].is_array()) {
            for (const std::size_t idx : indicesByTextSizeDesc(result["contents"])) {
                if (serialized.size() <= maxPayloadBytes) {
                    break;
                }
                auto& item = result["contents"][idx];
                if (!item.is_object() || !item.contains("text") || !item["text"].is_string()) {
                    continue;
                }
                const auto text = item["text"].get<std::string>();
                const std::size_t textSerialized = item["text"].dump().size();
                const std::size_t nonTextOverhead =
                    serialized.size() > textSerialized ? (serialized.size() - textSerialized) : 0;
                const std::size_t rawBudget =
                    maxPayloadBytes > (nonTextOverhead + kMarkerReserve)
                        ? (maxPayloadBytes - nonTextOverhead - kMarkerReserve)
                        : 0;
                std::string next = truncateStringForJsonBytes(text, rawBudget);
                if (next != text) {
                    item["text"] = std::move(next);
                    dataTruncated = true;
                    serialized = message.dump();
                }
            }
        }

        if (dataTruncated) {
            result["truncated"] = true;
            if (result.contains("structuredContent") && result["structuredContent"].is_object() &&
                result["structuredContent"].contains("data") &&
                result["structuredContent"]["data"].is_object()) {
                result["structuredContent"]["data"]["truncated"] = true;
            }
        }

        serialized = message.dump();
        // 4) Guaranteed convergence fallback if result still exceeds maxPayloadBytes.
        if (serialized.size() > maxPayloadBytes) {
            nlohmann::json minimalData = {{"truncated", true}};
            if (result.contains("structuredContent") && result["structuredContent"].is_object() &&
                result["structuredContent"].contains("data") &&
                result["structuredContent"]["data"].is_object()) {
                const auto& oldData = result["structuredContent"]["data"];
                for (const char* scalarKey :
                     {"total", "total_matches", "totalOps", "totalSteps", "completedSteps"}) {
                    if (oldData.contains(scalarKey) && oldData[scalarKey].is_number()) {
                        minimalData[scalarKey] = oldData[scalarKey];
                    }
                }
            }
            nlohmann::json minimalResult = {
                {"content", nlohmann::json::array({nlohmann::json{
                                {"type", "text"},
                                {"text", "Result truncated to fit MCP response size limit"}}})},
                {"truncated", true}};
            if (result.contains("structuredContent")) {
                minimalResult["structuredContent"] = {{"type", "tool_result"},
                                                      {"data", std::move(minimalData)}};
            }
            if (result.contains("isError")) {
                minimalResult["isError"] = result["isError"];
            }
            message["result"] = std::move(minimalResult);
            serialized = message.dump();
        }

        if (serialized.size() <= maxPayloadBytes) {
            return {true, std::move(serialized)};
        }
    } else if (message.contains("error") && message["error"].is_object()) {
        auto& err = message["error"];
        if (err.contains("data")) {
            err["data"] = {{"truncated", true}};
        }
        serialized = message.dump();
        if (serialized.size() > maxPayloadBytes && err.contains("message") &&
            err["message"].is_string()) {
            const auto errMsg = err["message"].get<std::string>();
            const std::size_t msgSerialized = err["message"].dump().size();
            const std::size_t overhead =
                serialized.size() > msgSerialized ? (serialized.size() - msgSerialized) : 0;
            const std::size_t budget =
                maxPayloadBytes > (overhead + 2) ? (maxPayloadBytes - overhead - 2) : 0;
            err["message"] = truncateStringForJsonBytes(errMsg, budget);
            serialized = message.dump();
        }
        if (serialized.size() <= maxPayloadBytes) {
            return {true, std::move(serialized)};
        }
    }

    nlohmann::json fallbackErr = {
        {"jsonrpc", protocol::JSONRPC_VERSION},
        {"id", message.value("id", nlohmann::json(nullptr))},
        {"error",
         {{"code", protocol::INTERNAL_ERROR}, {"message", "response too large; truncated"}}}};
    return {true, fallbackErr.dump()};
}

void MCPServer::sendResponse(const nlohmann::json& message) {
    if (message.is_array()) {
        for (const auto& entry : message) {
            if (entry.is_object()) {
                sendResponse(entry);
            }
        }
        return;
    }

    // Serialize once for both logging, telemetry and transport
    std::string payload;
    try {
        payload = message.dump();
    } catch (const std::exception& e) {
        spdlog::error("sendResponse: serialization failed: {}", e.what());
        return;
    }

    constexpr size_t kDefaultMaxPayloadBytes = 64ULL * 1024;
    size_t maxPayloadBytes = kDefaultMaxPayloadBytes;
#if !defined(YAMS_WASI)
    if (const auto configured = yams::config::read_env_size("YAMS_MCP_MAX_OUTPUT_BYTES").value) {
        maxPayloadBytes = std::max<size_t>(4096, *configured);
    }
#endif

    if (payload.size() > maxPayloadBytes && message.is_object()) {
        nlohmann::json adjusted = message;
        bool legacyChunked = false;

        try {
            if (adjusted.contains("result") && adjusted["result"].is_object()) {
                auto& result = adjusted["result"];
                if (result.contains("output") && result["output"].is_string() &&
                    !result.contains("content") && !result.contains("structuredContent")) {
                    const auto& output = result["output"].get_ref<const std::string&>();
                    const size_t chunkSize = std::max<size_t>(1024, maxPayloadBytes / 4);
                    const size_t total = (output.size() + chunkSize - 1) / chunkSize;

                    for (size_t i = 0; i < total; ++i) {
                        const size_t start = i * chunkSize;
                        const size_t len = std::min(chunkSize, output.size() - start);
                        nlohmann::json notif = createLogNotification(
                            "info", "mcp output chunk " + std::to_string(i + 1) + "/" +
                                        std::to_string(total));
                        notif["params"]["data"]["chunk_index"] = i + 1;
                        notif["params"]["data"]["chunk_total"] = total;
                        notif["params"]["data"]["output_chunk"] = output.substr(start, len);
                        try {
                            auto chunkPayload = notif.dump();
                            if (cachedStdioTransport_) {
                                cachedStdioTransport_->sendFramedSerialized(chunkPayload);
                            } else if (auto* stdio =
                                           dynamic_cast<StdioTransport*>(transport_.get())) {
                                cachedStdioTransport_ = stdio;
                                stdio->sendFramedSerialized(chunkPayload);
                            } else {
                                enqueueOutbound(std::move(chunkPayload));
                            }
                        } catch (const std::exception& error) {
                            spdlog::debug("MCP output chunk delivery failed: {}", error.what());
                            break;
                        } catch (...) {
                            spdlog::debug("MCP output chunk delivery failed with unknown error");
                            break;
                        }
                    }

                    result["output"] = "[truncated: output sent via notifications/message chunks]";
                    result["truncated"] = true;
                    result["chunk_count"] = total;
                    legacyChunked = true;
                }
            }
        } catch (const std::exception& error) {
            spdlog::debug("MCP oversized response adjustment failed: {}", error.what());
        } catch (...) {
            spdlog::debug("MCP oversized response adjustment failed with unknown error");
        }

        if (legacyChunked) {
            try {
                payload = adjusted.dump();
            } catch (const std::exception& error) {
                spdlog::debug("MCP adjusted response serialization failed: {}", error.what());
            } catch (...) {
                spdlog::debug("MCP adjusted response serialization failed with unknown error");
            }
        }

        if (payload.size() > maxPayloadBytes) {
            try {
                payload = trimOversizedResponse(std::move(adjusted), maxPayloadBytes).serialized;
            } catch (const std::exception& error) {
                spdlog::debug("MCP response trimming failed: {}", error.what());
                nlohmann::json errorResp =
                    createError(message.value("id", nlohmann::json(nullptr)),
                                protocol::INTERNAL_ERROR, "response too large; truncated");
                payload = errorResp.dump();
            } catch (...) {
                spdlog::debug("MCP response trimming failed with unknown error");
                nlohmann::json errorResp =
                    createError(message.value("id", nlohmann::json(nullptr)),
                                protocol::INTERNAL_ERROR, "response too large; truncated");
                payload = errorResp.dump();
            }
        }
    }

    spdlog::debug("MCP server sending response: {}", payload);

    // HTTP publish path (notifications). Do not short-circuit stdio delivery.
    if (!tlsSessionId_.empty() && tlsHttpPublisher_) {
        try {
            if (message.is_object() && message.contains("method")) {
                tlsHttpPublisher_(tlsSessionId_, message);
            }
        } catch (const std::exception& error) {
            spdlog::debug("MCP HTTP notification publish failed: {}", error.what());
        } catch (...) {
            spdlog::debug("MCP HTTP notification publish failed with unknown error");
        }
    }

    telemetrySentBytes_.fetch_add(static_cast<uint64_t>(payload.size()));

    // Fast corruption check - look for null values in key fields
    // This is faster than string searching for specific patterns
    if (message.is_object()) {
        auto it = message.find("jsonrpc");
        if (it != message.end() && it->is_null()) {
            spdlog::error("MCP CORRUPTION SUSPECTED BEFORE SEND: {}", payload);
            telemetryIntegrityFailures_.fetch_add(1);
        }
    }

    // Prefer immediate synchronous flush for stdio transport; fallback to queue
    // Cache the stdio transport pointer to avoid repeated dynamic_cast
    if (cachedStdioTransport_) {
        cachedStdioTransport_->sendFramedSerialized(payload);
        return;
    }

    if (auto* stdio = dynamic_cast<StdioTransport*>(transport_.get())) {
        cachedStdioTransport_ = stdio;
        stdio->sendFramedSerialized(payload);
        return;
    }

    enqueueOutbound(std::move(payload));
}

// Enqueue payload and start drain coroutine if idle
void MCPServer::enqueueOutbound(std::string payload) {
    {
        std::lock_guard<std::mutex> lk(outboundMutex_);
        outboundQueue_.push_back(std::move(payload));
        bool expected = false;
        if (!outboundDraining_.compare_exchange_strong(expected, true)) {
            return; // drain already active
        }
    }
    auto keepAlive = weak_from_this().lock();
    if (outboundStrand_) {
        boost::asio::co_spawn(*outboundStrand_, outboundDrainAsync(std::move(keepAlive)),
                              boost::asio::detached);
    } else {
#if defined(YAMS_WASI)
        boost::asio::co_spawn(boost::asio::system_executor(),
                              outboundDrainAsync(std::move(keepAlive)), boost::asio::detached);
#else
        boost::asio::co_spawn(yams::daemon::GlobalIOContext::global_executor(),
                              outboundDrainAsync(std::move(keepAlive)), boost::asio::detached);
#endif
    }
}

// Drain queue sequentially; notify shutdown waiter when drained.
boost::asio::awaitable<void> MCPServer::outboundDrainAsync(std::shared_ptr<MCPServer> keepAlive) {
    (void)keepAlive;
    for (;;) {
        std::string next;
        {
            std::lock_guard<std::mutex> lk(outboundMutex_);
            if (outboundQueue_.empty()) {
                outboundDraining_.store(false, std::memory_order_release);
                if (outboundQueue_.empty()) {
                    outboundDrainCv_.notify_all();
                    break;
                }
                outboundDraining_.store(true, std::memory_order_release);
            }
            next = std::move(outboundQueue_.front());
            outboundQueue_.pop_front();
        }

        if (auto* stdio = dynamic_cast<StdioTransport*>(transport_.get())) {
            stdio->sendFramedSerialized(next);
        } else if (transport_ && transport_->isConnected()) {
            try {
                transport_->send(nlohmann::json::parse(next));
            } catch (const std::exception& e) {
                spdlog::debug("outboundDrainAsync: custom transport send failed: {}", e.what());
            }
        } else {
            spdlog::debug("outboundDrainAsync: dropping frame on disconnected non-stdio transport");
        }
    }
    co_return;
}

void MCPServer::finishActiveRequest(const std::string& idKey,
                                    const std::shared_ptr<ActiveRequestSlot>& slot) {
    if (slot) {
        slot->cancelTimerOnly();
    }
    bool notifyDrain = false;
    {
        std::lock_guard<std::mutex> lk(cancelMutex_);
        if (auto it = activeRequestSlots_.find(idKey);
            it != activeRequestSlots_.end() && it->second == slot) {
            activeRequestSlots_.erase(it);
        }
        cancelTokens_.erase(idKey);
        if (activeRequestCount_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            notifyDrain = true;
        }
    }
    if (notifyDrain) {
        shutdownDrainCv_.notify_all();
    }
}

void MCPServer::dispatchToolCallSupervised(const nlohmann::json& request,
                                           const nlohmann::json& params) {
    if (isStopping()) {
        return;
    }
    const auto toolName = params.value("name", "");
    const auto toolArgs = params.value("arguments", json::object());
    auto idCopy = request.value("id", json{});
    const std::string idKey = idCopy.is_string() ? idCopy.get<std::string>() : idCopy.dump();
    auto progressToken = extractProgressToken(params);
    sendProgress("tool", 0.0, std::string("calling ") + toolName, progressToken);

    auto self = shared_from_this();
#if defined(YAMS_WASI)
    boost::asio::any_io_executor exec = boost::asio::system_executor();
#else
    boost::asio::any_io_executor exec = yams::daemon::GlobalIOContext::global_executor();
#endif
    auto slot = std::make_shared<ActiveRequestSlot>(exec);
    {
        std::lock_guard<std::mutex> lk(cancelMutex_);
        if (isStopping()) {
            return;
        }
        activeRequestSlots_[idKey] = slot;
        activeRequestCount_.fetch_add(1, std::memory_order_acq_rel);
        if (cancelTokens_.find(idKey) == cancelTokens_.end()) {
            cancelTokens_[idKey] = std::make_shared<std::atomic<bool>>(false);
        }
    }

    const auto timeout = toolCallTimeout_;
    slot->deadlineTimer->expires_after(timeout);
    slot->deadlineTimer->async_wait(boost::asio::bind_executor(
        slot->strand, [self, slot, toolName, idCopy, timeout](const boost::system::error_code& ec) {
            if (ec) {
                return; // Timer cancelled on normal completion, client cancel, or stop().
            }
            if (!slot->settled.exchange(true, std::memory_order_acq_rel)) {
                if (slot->cancelSignal) {
                    slot->cancelSignal->emit(boost::asio::cancellation_type::terminal);
                }
                const auto secs = std::chrono::duration_cast<std::chrono::seconds>(timeout).count();
                const std::string msg =
                    secs > 0 ? (std::string("Tool '") + toolName + "' timed out after " +
                                std::to_string(secs) + "s deadline")
                             : (std::string("Tool '") + toolName + "' timed out after " +
                                std::to_string(timeout.count()) + "ms deadline");
                json err = {{"code", -32603}, {"message", msg}};
                self->sendResponse(
                    {{"jsonrpc", protocol::JSONRPC_VERSION}, {"error", err}, {"id", idCopy}});
            }
        }));

    boost::asio::co_spawn(
        slot->strand,
        [self, slot, idKey, toolName, toolArgs, idCopy,
         progressToken]() -> boost::asio::awaitable<void> {
            struct SlotCleanupGuard {
                std::shared_ptr<MCPServer> server;
                std::string key;
                std::shared_ptr<ActiveRequestSlot> activeSlot;
                ~SlotCleanupGuard() { server->finishActiveRequest(key, activeSlot); }
            } cleanup{self, idKey, slot};

            try {
                json raw = co_await self->callToolAsync(toolName, toolArgs);
                if (!self->isCanceled(idCopy) &&
                    !slot->settled.exchange(true, std::memory_order_acq_rel)) {
                    if (raw.is_object() && raw.contains("error")) {
                        self->sendResponse({{"jsonrpc", protocol::JSONRPC_VERSION},
                                            {"error", raw["error"]},
                                            {"id", idCopy}});
                    } else {
                        self->sendResponse(self->createResponse(idCopy, raw));
                    }
                    self->sendProgress("tool", 100.0, std::string("completed ") + toolName,
                                       progressToken);
                }
            } catch (const std::exception& e) {
                if (!self->isCanceled(idCopy) &&
                    !slot->settled.exchange(true, std::memory_order_acq_rel)) {
                    json err = {{"code", -32603}, {"message", e.what()}};
                    self->sendResponse({{"jsonrpc", protocol::JSONRPC_VERSION},
                                        {"error", std::move(err)},
                                        {"id", idCopy}});
                }
            } catch (...) {
                if (!self->isCanceled(idCopy) &&
                    !slot->settled.exchange(true, std::memory_order_acq_rel)) {
                    json err = {{"code", -32603}, {"message", "Tool call failed"}};
                    self->sendResponse({{"jsonrpc", protocol::JSONRPC_VERSION},
                                        {"error", std::move(err)},
                                        {"id", idCopy}});
                }
            }
            co_return;
        },
        boost::asio::bind_cancellation_slot(slot->cancelSignal->slot(), boost::asio::detached));
}

#if !defined(YAMS_WASI)
MCPServer::LocalServicesSnapshot MCPServer::ensureLocalServicesInitialized() {
    std::lock_guard<std::mutex> lock(localServicesMutex_);
    return ensureLocalServicesInitializedLocked();
}

MCPServer::LocalServicesSnapshot MCPServer::ensureLocalServicesInitializedLocked() {
    if (store_ && metadataRepo_) {
        return LocalServicesSnapshot{store_, metadataRepo_, appContext_};
    }

    yams::config::RuntimePathOverrides overrides;
    if (!daemon_client_config_.dataDir.empty()) {
        overrides.dataDir = daemon_client_config_.dataDir;
    }
    auto runtimePaths = yams::config::resolve_runtime_paths(overrides);
    if (!runtimePaths) {
        spdlog::warn("[MCP] Failed to resolve runtime paths for local services: {}",
                     runtimePaths.error().message);
        return LocalServicesSnapshot{store_, metadataRepo_, appContext_};
    }
    const auto& dataDir = runtimePaths.value().dataDir.value;
    if (dataDir.empty() || !std::filesystem::exists(dataDir)) {
        return LocalServicesSnapshot{store_, metadataRepo_, appContext_};
    }

    bool updated = false;
    if (!store_) {
        auto storeRes = api::ContentStoreBuilder()
                            .withStoragePath(dataDir)
                            .withChunkSize(65536)
                            .withCompression(true)
                            .withDeduplication(true)
                            .build();
        if (storeRes) {
            store_ = std::shared_ptr<api::IContentStore>(std::move(storeRes).value());
            updated = true;
        } else {
            spdlog::warn("[MCP] Failed to open local content store at '{}': {}", dataDir.string(),
                         storeRes.error().message);
        }
    }

    if (!metadataRepo_) {
        const auto dbPath = dataDir / "yams.db";
        if (std::filesystem::exists(dbPath)) {
            metadata::ConnectionPoolConfig poolCfg{};
            poolCfg.minConnections = 1;
            poolCfg.maxConnections = 4;
            auto pool = std::make_shared<metadata::ConnectionPool>(dbPath.string(), poolCfg);
            if (auto initRes = pool->initialize(); initRes) {
                // Keep ConnectionPool alive for at least as long as any shared_ptr copy of
                // MetadataRepository (including copies held by detached coroutines or snapshots).
                struct LocalMetadataBundle {
                    std::shared_ptr<metadata::ConnectionPool> pool;
                    metadata::MetadataRepository repo;
                    explicit LocalMetadataBundle(std::shared_ptr<metadata::ConnectionPool> p)
                        : pool(std::move(p)), repo(*pool) {}
                };
                auto bundle = std::make_shared<LocalMetadataBundle>(std::move(pool));
                localMetaPool_ = bundle->pool;
                metadataRepo_ =
                    std::shared_ptr<metadata::MetadataRepository>(bundle, &bundle->repo);
                updated = true;
            } else {
                spdlog::warn("[MCP] Failed to initialize local metadata pool at '{}': {}",
                             dbPath.string(), initRes.error().message);
            }
        }
    }

    if (updated) {
        appContext_.store = store_;
        appContext_.metadataRepo = metadataRepo_;
    }
    return LocalServicesSnapshot{store_, metadataRepo_, appContext_};
}

std::shared_ptr<app::services::IDocumentService> MCPServer::ensureLocalDocumentService() {
    std::lock_guard<std::mutex> lock(localServicesMutex_);
    auto local = ensureLocalServicesInitializedLocked();
    if (documentService_) {
        return documentService_;
    }
    auto docService = app::services::makeDocumentService(local.appContext);
    if (docService && local.ready()) {
        documentService_ = docService;
    }
    return docService;
}
#endif

// MCPServer implementation
MCPServer::MCPServer(std::unique_ptr<ITransport> transport, std::atomic<bool>* externalShutdown,
                     std::filesystem::path overrideSocket,
                     const std::optional<boost::asio::any_io_executor>& executor)
    : transport_(std::move(transport)), externalShutdown_(externalShutdown), strictProtocol_(false),
      limitToolResultDup_(true), daemonSocketOverride_(std::move(overrideSocket)) {
    (void)executor; // Reserved for future use
    // Generate unique instance ID for this MCP server connection
    instanceId_ = yams::core::generateUUID();
    // Ensure logging goes to stderr to keep stdout clean for MCP framing.
    // Only rebind default logger for stdio transport; in-process test transports
    // should not mutate the global logger from arbitrary worker threads.
    if (dynamic_cast<StdioTransport*>(transport_.get()) != nullptr) {
        if (auto existing = spdlog::get("yams-mcp")) {
            spdlog::set_default_logger(std::move(existing));
        } else {
            auto logger = spdlog::stderr_color_mt("yams-mcp");
            spdlog::set_default_logger(std::move(logger));
        }
    }
    // Set external shutdown flag on StdioTransport if applicable
    if (auto* stdioTransport = dynamic_cast<StdioTransport*>(transport_.get())) {
        stdioTransport->setShutdownFlag(externalShutdown_);
    }

    // Initialize a single multiplexed daemon client; rely on DaemonClient defaults for dataDir
    {
#if !defined(YAMS_WASI)
        yams::daemon::ClientConfig cfg;
        // Use override socket if provided, otherwise resolve from config
        if (!daemonSocketOverride_.empty()) {
            cfg.socketPath = daemonSocketOverride_;
        } else {
            cfg.socketPath = yams::daemon::socket_utils::resolve_socket_path_config_first();
        }
        cfg.enableChunkedResponses = true;
        cfg.singleUseConnections = false;
        cfg.requestTimeout = std::chrono::milliseconds(15000);
        cfg.headerTimeout = std::chrono::milliseconds(10000);
        cfg.bodyTimeout = std::chrono::milliseconds(60000);
        cfg.maxInflight = 128;
        cfg.autoStart = false; // MCP server should not be responsible for starting the daemon
        daemon_client_config_ = cfg;
        daemon_client_shared_ = std::make_shared<yams::daemon::DaemonClient>(cfg);
        daemon_client_ = daemon_client_shared_.get();
        retrieval_svc_ = std::make_unique<app::services::RetrievalService>(daemon_client_shared_);
        ingestion_svc_ =
            std::make_unique<app::services::DocumentIngestionService>(daemon_client_shared_);
#endif
    }
    // Legacy pool config removed

    // Initialize the tool registry with modern handlers
    initializeToolRegistry();

    // Set default handshake behavior from environment variables when the platform provides the
    // normal configuration layer. The minimal WASI profile retains the constructor defaults.
    enableYamsExtensions_ = true;
#if !defined(YAMS_WASI)
    if (const auto value = yams::config::read_env_bool("YAMS_DISABLE_EXTENSIONS").value) {
        enableYamsExtensions_ = !*value;
    }
    if (const auto value = yams::config::read_env_bool("YAMS_MCP_STRICT_PROTOCOL").value) {
        strictProtocol_ = *value;
    }

    if (const auto value = yams::config::read_env_bool("YAMS_MCP_LIMIT_DUP_CONTENT").value) {
        limitToolResultDup_ = *value;
    }
#endif

    // Initialize outbound strand for serialized writes.
    // For WASI builds we don't have the daemon global IO context.
    {
#if defined(YAMS_WASI)
        outboundStrand_ = std::make_unique<boost::asio::strand<boost::asio::any_io_executor>>(
            boost::asio::system_executor());
#else
        outboundStrand_ = std::make_unique<boost::asio::strand<boost::asio::any_io_executor>>(
            yams::daemon::GlobalIOContext::global_executor());
#endif
    }

#if !defined(YAMS_WASI)
    // Resolve prompts directory (file-backed templates).
    try {
        const auto runtimePaths = yams::config::resolve_runtime_paths();
        if (const auto explicitPrompts = yams::config::getenv_nonempty("YAMS_MCP_PROMPTS_DIR")) {
            promptsDir_ = yams::config::expand_tilde(*explicitPrompts);
        }
        if (promptsDir_.empty()) {
            const auto configPath = runtimePaths ? runtimePaths.value().configFile.value
                                                 : yams::config::get_config_path();
            const auto toml = yams::config::parse_simple_toml(configPath);
            if (const auto it = toml.find("mcp_server.prompts_dir");
                it != toml.end() && !it->second.empty()) {
                promptsDir_ = yams::config::expand_tilde(it->second);
            }
        }
        if (promptsDir_.empty() && runtimePaths) {
            promptsDir_ = runtimePaths.value().dataDir.value / "prompts";
        }
        // Last: local docs/prompts (useful for dev runs from the repo root).
        if (!std::filesystem::exists(promptsDir_)) {
            auto localDocs = std::filesystem::current_path() / "docs" / "prompts";
            if (std::filesystem::exists(localDocs)) {
                promptsDir_ = std::move(localDocs);
            }
        }
        if (!promptsDir_.empty()) {
            spdlog::info("MCP prompts directory resolved to: {}", promptsDir_.string());
        }
    } catch (const std::exception& error) {
        spdlog::debug("MCP prompt directory resolution failed: {}", error.what());
    } catch (...) {
        spdlog::debug("MCP prompt directory resolution failed with unknown error");
    }
#endif
}

#if !defined(YAMS_WASI)
Result<void> MCPServer::ensureDaemonClient() {
    if (testEnsureDaemonClientHook_) {
        auto hookResult = testEnsureDaemonClientHook_(daemon_client_config_);
        if (!hookResult) {
            return hookResult;
        }
    }
    // Concurrent first tool calls must not each create, and overwrite, the shared client.
    std::lock_guard<std::mutex> lock(daemonClientMutex_);
    if (daemon_client_ && daemon_client_shared_)
        return Result<void>();
    daemon_client_shared_ = std::make_shared<yams::daemon::DaemonClient>(daemon_client_config_);
    daemon_client_ = daemon_client_shared_.get();

    // Initialize service facades sharing the daemon client
    if (!retrieval_svc_) {
        retrieval_svc_ = std::make_unique<app::services::RetrievalService>(daemon_client_shared_);
        ingestion_svc_ =
            std::make_unique<app::services::DocumentIngestionService>(daemon_client_shared_);
    }

    return Result<void>();
}

Result<yams::daemon::DaemonClient*> MCPServer::requireDaemonClient() {
    if (auto ensure = ensureDaemonClient(); !ensure) {
        return ensure.error();
    }
    return daemon_client_;
}

boost::asio::awaitable<Result<std::optional<yams::daemon::StatusResponse>>>
MCPServer::fetchDaemonStatus(DaemonStatusFetchMode mode) {
    if (auto ensure = ensureDaemonClient(); !ensure) {
        if (mode == DaemonStatusFetchMode::BestEffort) {
            co_return std::optional<yams::daemon::StatusResponse>{};
        }
        co_return ensure.error();
    }

    auto sres = co_await daemon_client_->status();
    if (!sres) {
        if (mode == DaemonStatusFetchMode::BestEffort) {
            co_return std::optional<yams::daemon::StatusResponse>{};
        }
        co_return sres.error();
    }

    co_return std::optional<yams::daemon::StatusResponse>{std::move(sres.value())};
}
#endif

MCPServer::~MCPServer() {
    stop();
#if !defined(YAMS_WASI)
    std::lock_guard<std::mutex> lock(localServicesMutex_);
    documentService_.reset();
    appContext_ = app::services::AppContext{};
    metadataRepo_.reset();
    store_.reset();
    localMetaPool_.reset();
#endif
}

void MCPServer::start() {
    if (!lifecycle_.transitionIf(
            [](LifecycleState s) {
                return s == LifecycleState::Idle || s == LifecycleState::Stopped;
            },
            LifecycleState::Running)) {
        return; // Already running or stopping
    }

    // Ensure stdout is not buffered for real-time communication
    std::cout.setf(std::ios::unitbuf);

    spdlog::info("MCP server started");

    // Main message loop with modern error handling
    try {
        int loopCount = 0;
        while (isRunning() && (externalShutdown_ == nullptr || *externalShutdown_)) {
            loopCount++;
            if (loopCount <= 5 || loopCount % 100 == 0) {
                spdlog::debug("MCP server loop iteration {}, running={}", loopCount, isRunning());
            }

            auto messageResult = transport_->receive();

            if (!messageResult) {
                const auto& error = messageResult.error();
                spdlog::debug("MCP server receive error: code={}, message='{}'",
                              static_cast<int>(error.code), error.message);

                // Handle different error types
                switch (error.code) {
                    case ErrorCode::NetworkError:
                        spdlog::debug("Transport network error (may be transient): {}",
                                      error.message);
                        // Only exit on persistent network errors, not initial "no data" states
                        if (error.message.find("EOF") != std::string::npos ||
                            error.message.find("Disconnected") != std::string::npos) {
                            spdlog::info("Transport closed permanently: {}", error.message);
                            lifecycle_.store(LifecycleState::Stopping, std::memory_order_release);
                        }
                        break;

                    case ErrorCode::InvalidData:
                        spdlog::debug("Invalid JSON received: {}", error.message);
                        // Per JSON-RPC 2.0, respond with Parse error and id=null
                        sendResponse(
                            createError(json(nullptr), protocol::PARSE_ERROR, error.message));
                        // Continue processing - client may send valid messages
                        continue;

                    default:
                        spdlog::error("Unexpected transport error: {}", error.message);
                        continue;
                }
                continue;
            }

            // Process valid message (object or array batch)
            auto message = std::move(messageResult).value();
            auto processRequest = [this](const json& request) {
                if (!request.is_object()) {
                    spdlog::warn("MCP server received non-object entry in JSON-RPC batch");
                    this->sendResponse(createError(json(nullptr), protocol::INVALID_REQUEST,
                                                   "Batch entries must be JSON objects"));
                    return;
                }

                if (spdlog::should_log(spdlog::level::debug)) {
                    spdlog::debug("MCP server received message: {}", request.dump());
                }
                const bool isNotification = !request.contains("id");
                auto id_val = request.value("id", json{});
                if (!isNotification && this->isCanceled(id_val)) {
                    if (spdlog::should_log(spdlog::level::debug)) {
                        spdlog::debug("Dropping response for cancelled request id={}",
                                      id_val.dump());
                    }
                    return;
                }

                std::string method = request.value("method", "");
                static const json kEmptyParams = json::object();
                const auto paramsIt = request.find("params");
                const json& params =
                    (paramsIt != request.end() && !paramsIt->is_null()) ? *paramsIt : kEmptyParams;

                if (isNotification) {
                    (void)this->handleRequest(request);
                    return;
                }

                // Critical handshake methods must be handled synchronously to ensure
                // response is sent before the transport closes (fixes race condition
                // with MCP clients like OpenCode that may close stdin quickly).
                static const std::unordered_set<std::string> syncMethods = {
                    "initialize",
                    "tools/list",
                    "resources/list",
                    "prompts/list",
                    "notifications/initialized",
                    "ping"};

                if (syncMethods.count(method)) {
                    spdlog::debug("Handling '{}' synchronously on main thread", method);
                    auto response = this->handleRequest(request);
                    if (response) {
                        this->sendResponse(response.value());
                    } else {
                        const auto& error = response.error();
                        json errorResponse = {
                            {"jsonrpc", protocol::JSONRPC_VERSION},
                            {"error",
                             {{"code", protocol::INVALID_REQUEST}, {"message", error.message}}},
                            {"id", request.value("id", nullptr)}};
                        this->sendResponse(errorResponse);
                    }
                    return;
                }

                if (method == "tools/call") {
                    this->dispatchToolCallSupervised(request, params);
                    return;
                }

                // All other methods - handle directly (WASI: sync, non-WASI: async)
#if defined(YAMS_WASI)
                // WASI: Run synchronously on main thread
                auto response = this->handleRequest(request);
                if (response) {
                    this->sendResponse(response.value());
                } else {
                    const auto& error = response.error();
                    json errorResponse = {
                        {"jsonrpc", protocol::JSONRPC_VERSION},
                        {"error",
                         {{"code", protocol::INVALID_REQUEST}, {"message", error.message}}},
                        {"id", request.value("id", nullptr)}};
                    this->sendResponse(errorResponse);
                }
#else
                // Non-WASI: Use async coroutines
                // Keep the server alive while the detached coroutine runs.
                auto self = this->shared_from_this();

                boost::asio::co_spawn(
                    yams::daemon::GlobalIOContext::global_executor(),
                    [self, req = request]() -> boost::asio::awaitable<void> {
                        auto response = co_await self->handleRequestAsync(req);
                        if (response) {
                            self->sendResponse(response.value());
                        } else {
                            const auto& error = response.error();
                            json errorResponse = {
                                {"jsonrpc", protocol::JSONRPC_VERSION},
                                {"error",
                                 {{"code", protocol::INVALID_REQUEST}, {"message", error.message}}},
                                {"id", req.value("id", nullptr)}};
                            self->sendResponse(errorResponse);
                        }
                    },
                    boost::asio::detached);
#endif
            };

            if (message.is_array()) {
                spdlog::debug("MCP server received JSON-RPC batch with {} entries", message.size());

                // JSON-RPC batch requests should be answered with a single JSON array response.
                // Some MCP clients (including OpenCode) rely on strict batch semantics during
                // initialization/tool discovery.
                json batchResponses = json::array();

                for (const auto& entry : message) {
                    if (!entry.is_object()) {
                        batchResponses.push_back(createError(json(nullptr),
                                                             protocol::INVALID_REQUEST,
                                                             "Batch entries must be JSON objects"));
                        continue;
                    }

                    const bool isNotification = !entry.contains("id");
                    if (isNotification) {
                        (void)this->handleRequest(entry);
                        continue;
                    }

                    auto resp = this->handleRequest(entry);
                    // handleRequest returns MessageResult; if it errors, map to a JSON-RPC error
                    // response.
                    if (resp) {
                        batchResponses.push_back(resp.value());
                    } else {
                        const auto& error = resp.error();
                        batchResponses.push_back(json{
                            {"jsonrpc", protocol::JSONRPC_VERSION},
                            {"error",
                             {{"code", protocol::INVALID_REQUEST}, {"message", error.message}}},
                            {"id", entry.value("id", nullptr)}});
                    }
                }

                if (!batchResponses.empty()) {
                    sendResponse(batchResponses);
                }
            } else {
                processRequest(message);
            }
        }
    } catch (const std::exception& e) {
        spdlog::critical("Fatal exception in MCPServer::start: {}", e.what());
    } catch (...) {
        spdlog::critical("Fatal unknown exception in MCPServer::start");
    }

    lifecycle_.store(LifecycleState::Stopped, std::memory_order_release);
    spdlog::info("MCP server stopped");
}

// Async stdio-driven loop removed; startAsync delegates to start()
boost::asio::awaitable<void> MCPServer::startAsync() {
    start();
    co_return;
}

void MCPServer::stop() {
    lifecycle_.store(LifecycleState::Stopping, std::memory_order_release);

    if (transport_) {
        transport_->close();
    }

    // Cancel all supervised in-flight requests outside cancelMutex_.
    std::vector<std::shared_ptr<ActiveRequestSlot>> toCancel;
    {
        std::lock_guard<std::mutex> lk(cancelMutex_);
        toCancel.reserve(activeRequestSlots_.size());
        for (auto& [key, slot] : activeRequestSlots_) {
            slot->settled.store(true, std::memory_order_release);
            if (auto cit = cancelTokens_.find(key); cit != cancelTokens_.end()) {
                cit->second->store(true, std::memory_order_release);
            }
            toCancel.push_back(slot);
        }
    }
    for (const auto& slot : toCancel) {
        slot->cancelAll();
    }

    // Bounded drain of supervised requests and outbound frame queue.
    const auto deadline = std::chrono::steady_clock::now() + stopDrainTimeout_;
    {
        std::unique_lock<std::mutex> lk(cancelMutex_);
        shutdownDrainCv_.wait_until(lk, deadline, [this]() {
            return activeRequestCount_.load(std::memory_order_acquire) == 0;
        });
    }
    {
        std::unique_lock<std::mutex> lk(outboundMutex_);
        outboundDrainCv_.wait_until(lk, deadline, [this]() {
            return !outboundDraining_.load(std::memory_order_acquire) && outboundQueue_.empty();
        });
    }
}
} // namespace yams::mcp
