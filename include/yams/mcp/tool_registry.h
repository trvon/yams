#pragma once

#include <nlohmann/json.hpp>
#include <cctype>
#include <chrono>
#include <concepts>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <iterator>
#include <map>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>
#include <boost/asio/awaitable.hpp>
#include <yams/core/types.h>

namespace yams::mcp {

using json = nlohmann::json;

namespace detail {

inline bool mcp_perf_trace_enabled() {
    const char* raw = std::getenv("YAMS_MCP_PERF_TRACE"); // NOLINT(concurrency-mt-unsafe)
    if (raw == nullptr || *raw == '\0') {
        return false;
    }
    std::string value(raw);
    for (auto& ch : value) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return value == "1" || value == "true" || value == "on" || value == "yes";
}

inline void mcp_perf_trace(std::string_view tool, std::string_view stage,
                           std::chrono::microseconds elapsed) {
    if (!mcp_perf_trace_enabled()) {
        return;
    }
    std::fprintf(stderr, "[yams-mcp-perf] tool=%.*s stage=%.*s elapsed_us=%lld\n",
                 static_cast<int>(tool.size()), tool.data(), static_cast<int>(stage.size()),
                 stage.data(), static_cast<long long>(elapsed.count()));
    std::fflush(stderr);
}

inline json makeTextContent(std::string text) {
    return json::array({json{{"type", "text"}, {"text", std::move(text)}}});
}

[[nodiscard]] inline json makeErrorResponse(std::string message) {
    return json{{"content", makeTextContent(std::move(message))}, {"isError", true}};
}

[[nodiscard]] inline json makeErrorResponse(std::string_view message) {
    return makeErrorResponse(std::string(message));
}

template <typename T>
[[nodiscard]] auto jsonValueOr(const json& j, std::string_view key, T&& defaultValue)
    -> std::decay_t<T> {
    if (const auto it = j.find(key); it != j.end() && !it->is_null()) {
        return it->get<std::decay_t<T>>();
    }
    return std::forward<T>(defaultValue);
}

template <typename Container>
concept StringPushBackContainer = requires(Container& c, std::string value) {
    { c.push_back(std::move(value)) } -> std::same_as<void>;
};

template <StringPushBackContainer Container>
void readStringArray(const json& j, std::string_view key, Container& out) {
    if (const auto it = j.find(key); it != j.end() && !it->is_null()) {
        if (it->is_array()) {
            if constexpr (requires(Container& cont, std::size_t size) { cont.reserve(size); }) {
                out.reserve(out.size() + it->size());
            }
            for (const auto& element : *it) {
                if (element.is_string()) {
                    out.push_back(element.template get<std::string>());
                }
            }
        } else if (it->is_string()) {
            out.push_back(it->template get<std::string>());
        }
    }
}

[[nodiscard]] inline bool hasNonEmptyString(const json& j, std::string_view key) {
    if (const auto it = j.find(key); it != j.end() && it->is_string()) {
        return !it->template get_ref<const std::string&>().empty();
    }
    return false;
}

[[nodiscard]] inline std::vector<std::string> collectStringValues(const json& value) {
    std::vector<std::string> values;
    if (value.is_string()) {
        const auto& str = value.template get_ref<const std::string&>();
        if (!str.empty()) {
            values.push_back(str);
        }
        return values;
    }
    if (!value.is_array()) {
        return values;
    }

    values.reserve(value.size());
    for (const auto& item : value) {
        if (!item.is_string()) {
            continue;
        }
        const auto& str = item.template get_ref<const std::string&>();
        if (!str.empty()) {
            values.push_back(str);
        }
    }
    return values;
}

inline void copyAliasIfMissing(json& j, std::string_view canonicalKey, std::string_view aliasKey) {
    if (!j.is_object() || j.contains(canonicalKey)) {
        return;
    }
    if (const auto it = j.find(aliasKey); it != j.end()) {
        j.emplace(std::string(canonicalKey), it.value());
    }
}

struct NormalizedAddParams {
    json params = json::object();
    std::optional<std::string> error;
};

[[nodiscard]] inline NormalizedAddParams normalizeAddParams(const json& raw) {
    if (!raw.is_object()) {
        return {json::object(), "add expects params to be an object."};
    }

    NormalizedAddParams out;
    out.params = raw;
    auto& params = out.params;

    if (params.contains("url")) {
        out.error = "add stores local files or inline content. To fetch a URL, use 'download' "
                    "with {url}.";
        return out;
    }

    copyAliasIfMissing(params, "mime_type", "mimeType");
    copyAliasIfMissing(params, "snapshot_id", "snapshotId");
    copyAliasIfMissing(params, "snapshot_label", "snapshotLabel");
    copyAliasIfMissing(params, "disable_auto_mime", "disableAutoMime");
    copyAliasIfMissing(params, "no_embeddings", "noEmbeddings");
    copyAliasIfMissing(params, "include", "include_patterns");
    copyAliasIfMissing(params, "exclude", "exclude_patterns");
    copyAliasIfMissing(params, "expect_hash", "expectHash");
    copyAliasIfMissing(params, "if_not_exists", "ifNotExists");

    if (!hasNonEmptyString(params, "path")) {
        if (hasNonEmptyString(params, "directory_path")) {
            params["path"] = params["directory_path"];
            if (!params.contains("recursive")) {
                params["recursive"] = true;
            }
        } else if (hasNonEmptyString(params, "directoryPath")) {
            params["path"] = params["directoryPath"];
            if (!params.contains("recursive")) {
                params["recursive"] = true;
            }
        }
    }

    if (!hasNonEmptyString(params, "path") && params.contains("paths")) {
        auto paths = collectStringValues(params["paths"]);
        if (paths.size() == 1) {
            params["path"] = paths.front();
        } else {
            out.error = "add accepts one 'path' per call, not 'paths'. Split this into multiple "
                        "add calls, or pass a directory 'path' with 'recursive': true.";
            return out;
        }
    }

    if (params.contains("path") && params["path"].is_array()) {
        out.error = "add expects 'path' to be a string. Use one add call per path, not an "
                    "array.";
        return out;
    }

    if (hasNonEmptyString(params, "content") && !hasNonEmptyString(params, "name")) {
        out.error = "add requires 'name' when providing inline 'content'.";
    }

    return out;
}

} // namespace detail

// MCP 1.x requires textual responses wrapped in a content array. Retain this format until the
// protocol relaxes the constraint; callers rely on the text payload today.
[[maybe_unused]] inline nlohmann::json wrapToolResult(const nlohmann::json& structured,
                                                      bool /*isError*/ = false) {
    nlohmann::json result;
    result["content"] = detail::makeTextContent(structured.dump());
    return result;
}

// MCP 2024-11-05: Enhanced tool result with structured content
// This supports both legacy content array and new structuredContent field
[[maybe_unused]] inline nlohmann::json
wrapToolResultStructured(nlohmann::json content_items, // Array of content items (text, image, etc.)
                         std::optional<nlohmann::json> structured_content = std::nullopt,
                         bool is_error = false) {
    nlohmann::json result;
    result["content"] = std::move(content_items);
    if (structured_content.has_value()) {
        result["structuredContent"] = std::move(*structured_content);
    }
    if (is_error) {
        result["isError"] = true;
    }
    return result;
}

// MCP 2024-11-05: Structured content support
// Creates a content item for different types
namespace content {

inline nlohmann::json text(const std::string& text_content) {
    return nlohmann::json{{"type", "text"}, {"text", text_content}};
}

// Convenience helper: represent JSON as a text content item.
// (The MCP content array is primarily for human-readable text; structured JSON should go in
// structuredContent.)
inline nlohmann::json json(const nlohmann::json& json_content, int indent = -1) {
    return text(json_content.dump(indent));
}

inline nlohmann::json image(const std::string& base64_data,
                            const std::string& mime_type = "image/png") {
    return nlohmann::json{{"type", "image"}, {"data", base64_data}, {"mimeType", mime_type}};
}

inline nlohmann::json resource(const std::string& uri, const std::string& mime_type = "",
                               const std::optional<std::string>& text_content = std::nullopt) {
    nlohmann::json res{{"type", "resource"}, {"resource", {{"uri", uri}}}};
    if (!mime_type.empty()) {
        res["resource"]["mimeType"] = mime_type;
    }
    if (text_content.has_value()) {
        res["resource"]["text"] = *text_content;
    }
    return res;
}

} // namespace content

// C++20 concepts for tool system
template <typename T>
concept ToolRequest = requires {
    typename T::RequestType;
    requires std::same_as<T, typename T::RequestType>;
};

template <typename T>
concept ToolResponse = requires {
    typename T::ResponseType;
    requires std::same_as<T, typename T::ResponseType>;
};

template <typename T>
concept ToolSerializable = requires(const T& t, const json& j) {
    { T::fromJson(j) } -> std::same_as<T>;
    { t.toJson() } -> std::same_as<json>;
};

namespace detail {

template <typename Handler, typename Request, typename Response>
concept SyncToolHandler =
    std::invocable<Handler&, const Request&> &&
    std::same_as<std::invoke_result_t<Handler&, const Request&>, Result<Response>>;

template <typename Handler, typename Request, typename Response>
concept AsyncToolHandler = std::invocable<Handler&, const Request&> &&
                           std::same_as<std::invoke_result_t<Handler&, const Request&>,
                                        boost::asio::awaitable<Result<Response>>>;

} // namespace detail

#define YAMS_MCP_FROM_JSON_FIELDS(Type, ...)                                                       \
    static Type fromJson(const json& j) {                                                          \
        Type r;                                                                                    \
        auto _add = [&](auto& value, std::string_view key) {                                       \
            using T = std::decay_t<decltype(value)>;                                               \
            if constexpr (std::is_same_v<T, bool>)                                                 \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
            else if constexpr (std::is_same_v<T, int> || std::is_same_v<T, int64_t>)               \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
            else if constexpr (std::is_same_v<T, unsigned int> || std::is_same_v<T, uint64_t>)     \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
            else if constexpr (std::is_same_v<T, float> || std::is_same_v<T, double>)              \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
            else if constexpr (std::is_same_v<T, std::string>)                                     \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
            else if constexpr (std::is_same_v<T, std::vector<std::string>>)                        \
                yams::mcp::detail::readStringArray(j, key, value);                                 \
            else if constexpr (std::is_same_v<T, json>)                                            \
                value = yams::mcp::detail::jsonValueOr(j, key, value);                             \
        };                                                                                         \
        _add(r.running, "running");                                                                \
        _add(r.ready, "ready");                                                                    \
        _add(r.overallStatus, "overallStatus");                                                    \
        _add(r.lifecycleState, "lifecycleState");                                                  \
        _add(r.lastError, "lastError");                                                            \
        _add(r.version, "version");                                                                \
        _add(r.uptimeSeconds, "uptimeSeconds");                                                    \
        _add(r.requestsProcessed, "requestsProcessed");                                            \
        _add(r.activeConnections, "activeConnections");                                            \
        _add(r.memoryUsageMb, "memoryUsageMb");                                                    \
        _add(r.cpuUsagePercent, "cpuUsagePercent");                                                \
        _add(r.counters, "counters");                                                              \
        _add(r.readinessStates, "readinessStates");                                                \
        _add(r.initProgress, "initProgress");                                                      \
        return r;                                                                                  \
    }

#define YAMS_MCP_TO_JSON_FIELDS(...)                                                               \
    json toJson() const {                                                                          \
        json j;                                                                                    \
        j["running"] = running;                                                                    \
        j["ready"] = ready;                                                                        \
        j["overallStatus"] = overallStatus;                                                        \
        j["lifecycleState"] = lifecycleState;                                                      \
        j["lastError"] = lastError;                                                                \
        j["version"] = version;                                                                    \
        j["uptimeSeconds"] = uptimeSeconds;                                                        \
        j["requestsProcessed"] = requestsProcessed;                                                \
        j["activeConnections"] = activeConnections;                                                \
        j["memoryUsageMb"] = memoryUsageMb;                                                        \
        j["cpuUsagePercent"] = cpuUsagePercent;                                                    \
        j["counters"] = counters;                                                                  \
        j["readinessStates"] = readinessStates;                                                    \
        j["initProgress"] = initProgress;                                                          \
        return j;                                                                                  \
    }

#define YAMS_MCP_FIELD(field) _add(r.field, #field)
#define YAMS_MCP_FIELD_ALIAS(field, alias) _add(r.field, alias)
#define YAMS_MCP_SET(field) _set(field, #field)
#define YAMS_MCP_SET_ALIAS(field, alias) _set(field, alias)

// Tool request/response DTOs
struct MCPSearchRequest {
    using RequestType = MCPSearchRequest;

    std::string query;
    size_t limit = 10;
    bool fuzzy = false;
    float similarity = 0.7f;
    std::string hash;
    std::string type = "hybrid";
    bool verbose = false;
    bool pathsOnly = false;
    bool lineNumbers = false;
    int beforeContext = 0;
    int afterContext = 0;
    int context = 0;
    std::string colorMode = "never";
    std::string pathPattern;
    std::vector<std::string> includePatterns; // Multiple include patterns (OR logic)
    std::vector<std::string> tags;
    bool matchAllTags = false;
    bool includeDiff = false; // include structured diff when pathPattern refers to a local file
    // Session scoping
    bool useSession = false; // default: global scope unless explicitly requested
    std::string sessionName; // optional: target a specific session

    // Symbol ranking

    // CWD scoping
    std::string cwd; // optional: scope search to files under this directory

    static MCPSearchRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPSearchResponse {
    using ResponseType = MCPSearchResponse;

    size_t total = 0;
    std::string type;
    uint64_t executionTimeMs = 0;
    std::string traceId;
    std::string queryInfo;
    std::map<std::string, std::string> searchStats;
    bool pathsOnly = false;
    std::vector<std::string> paths;

    struct Result {
        std::string id;
        std::string hash;
        std::string title;
        std::string path;
        float score = 0.0f;
        std::string snippet;
        std::optional<uint64_t> lineStart;
        std::optional<uint64_t> lineEnd;
        std::optional<uint64_t> charStart;
        std::optional<uint64_t> charEnd;
        bool snippetTruncated = false;
        std::optional<float> vectorScore;
        std::optional<float> keywordScore;
        std::optional<float> kgEntityScore;
        std::optional<float> structuralScore;
        std::optional<json> diff;                  // structured diff (added/removed/truncated)
        std::optional<std::string> localInputFile; // absolute local path (when diff produced)
    };
    std::vector<Result> results;

    static MCPSearchResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPGrepRequest {
    using RequestType = MCPGrepRequest;

    std::string pattern;
    std::vector<std::string> paths;
    std::vector<std::string> includePatterns; // file globs
    std::string name;                         // optional path-like name to scope grep
    bool subpath = true;                      // allow suffix-style subpath expansion
    bool ignoreCase = false;
    bool word = false;
    bool invert = false;
    bool lineNumbers = false;
    bool withFilename = true;
    bool count = false;
    bool filesWithMatches = false;
    bool filesWithoutMatch = false;
    int afterContext = 0;
    int beforeContext = 0;
    int context = 0;
    std::optional<int> maxCount;
    std::string color = "auto";
    bool fastFirst = false;
    // Session scoping
    bool useSession = false;
    std::string sessionName;

    // Tag filtering
    std::vector<std::string> tags;
    bool matchAllTags = false;

    // CWD scoping
    std::string cwd; // optional: scope grep to files under this directory

    static MCPGrepRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPGrepResponse {
    using ResponseType = MCPGrepResponse;

    struct Match {
        std::string file;
        size_t lineNumber = 0;
        std::string lineText;
        std::vector<std::string> contextBefore;
        std::vector<std::string> contextAfter;
        std::string matchType = "regex";
        double confidence = 1.0;
        std::string matchId;
        size_t fileMatches = 0;
        std::string hash;
    };

    std::string output;
    size_t matchCount = 0;
    size_t fileCount = 0;
    size_t regexMatches = 0;
    size_t semanticMatches = 0;
    int64_t executionTimeMs = 0;
    std::string queryInfo;
    std::map<std::string, std::string> searchStats;
    bool outputTruncated = false;
    size_t outputMaxBytes = 0;
    std::vector<Match> matches;

    static MCPGrepResponse fromJson(const json& j);
    json toJson() const;
};

// Download tool DTOs
struct MCPDownloadRequest {
    using RequestType = MCPDownloadRequest;

    // Download parameters
    std::string url;
    std::vector<std::string> headers;
    std::string checksum;
    int concurrency = 4;
    size_t chunkSizeBytes = 8'388'608;
    int timeoutMs = 60'000;
    bool resume = true;
    std::string proxy;
    bool followRedirects = true;
    bool storeOnly = true;
    std::string exportPath;
    std::string overwrite = "never";

    // Optional post-indexing parameters (when true, index downloaded artifact)
    bool postIndex = true;
    std::vector<std::string> tags;
    std::map<std::string, std::string> metadata;
    std::string collection;
    std::string snapshotId;
    std::string snapshotLabel;

    static MCPDownloadRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPDownloadResponse {
    using ResponseType = MCPDownloadResponse;

    std::string url;
    std::string hash;
    std::string storedPath;
    uint64_t sizeBytes = 0;
    bool success = false;
    bool indexed = false;
    std::optional<int> httpStatus;
    std::optional<std::string> etag;
    std::optional<std::string> lastModified;
    std::optional<bool> checksumOk;
    // Exposed HTTP-derived metadata for clients
    std::optional<std::string> contentType;   // e.g., "application/pdf"
    std::optional<std::string> suggestedName; // from Content-Disposition filename

    static MCPDownloadResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPDownloadJobRequest {
    using RequestType = MCPDownloadJobRequest;

    std::string jobId;

    static MCPDownloadJobRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPDownloadJobResponse {
    using ResponseType = MCPDownloadJobResponse;

    std::string jobId;
    std::string state;
    bool success = false;
    std::string url;
    std::string hash;
    std::string storedPath;
    uint64_t sizeBytes = 0;
    uint64_t createdAtMs = 0;
    uint64_t updatedAtMs = 0;
    std::string error;

    static MCPDownloadJobResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPListDownloadJobsRequest {
    using RequestType = MCPListDownloadJobsRequest;

    static MCPListDownloadJobsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPListDownloadJobsResponse {
    using ResponseType = MCPListDownloadJobsResponse;

    std::vector<MCPDownloadJobResponse> jobs;

    static MCPListDownloadJobsResponse fromJson(const json& j);
    json toJson() const;
};

// Unified download_jobs request (replaces download_status/list_jobs/cancel)
struct MCPDownloadJobsRequest {
    using RequestType = MCPDownloadJobsRequest;

    std::string action; // "status", "list", or "cancel"
    std::string jobId;  // required for status/cancel

    static MCPDownloadJobsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPDownloadJobsResponse {
    using ResponseType = MCPDownloadJobsResponse;

    std::string action;
    MCPDownloadJobResponse job;               // single job (status/cancel)
    std::vector<MCPDownloadJobResponse> jobs; // multiple jobs (list)

    static MCPDownloadJobsResponse fromJson(const json& j);
    json toJson() const;
};

// Store document DTOs
struct MCPStoreDocumentRequest {
    using RequestType = MCPStoreDocumentRequest;

    std::string path;
    std::string content;
    std::string name;
    std::string mimeType;
    // Collection/snapshot and directory options to mirror CLI 'add'
    std::string collection;
    std::string snapshotId;
    std::string snapshotLabel;
    bool recursive = false;
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool disableAutoMime = false;
    bool noEmbeddings = false;
    std::vector<std::string> tags;
    json metadata;
    std::optional<std::string> expectHash;
    bool ifNotExists = false;
    std::string inputError;

    static MCPStoreDocumentRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPStoreDocumentResponse {
    using ResponseType = MCPStoreDocumentResponse;

    std::string hash;
    uint64_t bytesStored = 0;
    uint64_t bytesDeduped = 0;

    static MCPStoreDocumentResponse fromJson(const json& j);
    json toJson() const;
};

// Retrieve document DTOs
struct MCPRetrieveDocumentRequest {
    using RequestType = MCPRetrieveDocumentRequest;

    std::string hash;
    std::string name; // optional: retrieve by name
    std::string outputPath;
    bool graph = false;
    int depth = 1;
    bool includeContent = false;
    // Session scoping for name resolution
    bool useSession = false;
    std::string sessionName;
    std::optional<int64_t> version; // 1-based version number (unset = latest)

    static MCPRetrieveDocumentRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPRetrieveDocumentResponse {
    using ResponseType = MCPRetrieveDocumentResponse;

    std::string hash;
    std::string path;
    std::string name;
    uint64_t size = 0;
    std::string mimeType;
    bool compressed = false;
    std::optional<uint8_t> compressionAlgorithm;
    std::optional<uint8_t> compressionLevel;
    std::optional<uint64_t> uncompressedSize;
    std::optional<uint32_t> compressedCrc32;
    std::optional<uint32_t> uncompressedCrc32;
    std::optional<std::string> compressionHeader;
    std::optional<std::string> content;
    bool contentTruncated = false;
    uint64_t contentBytes = 0;
    uint64_t contentMaxBytes = 0;
    std::map<std::string, std::string> metadata;
    bool graphEnabled = false;
    std::vector<json> related;

    static MCPRetrieveDocumentResponse fromJson(const json& j);
    json toJson() const;
};

// List documents DTOs
struct MCPListDocumentsRequest {
    using RequestType = MCPListDocumentsRequest;

    std::string pattern;
    std::string name;
    std::vector<std::string> tags;
    bool matchAllTags = false;
    std::string type;
    std::string mime;
    std::string extension;
    bool binary = false;
    bool text = false;
    int recent = 0;
    int limit = 100;
    int offset = 0;
    std::string sortBy = "modified";
    std::string sortOrder = "desc";
    bool pathsOnly = false;
    bool includeDiff = false;     // include structured diff when name is a local file
    bool includeMetadata = false; // include document metadata in response items
    // Session scoping
    bool useSession = true;
    std::string sessionName;
    // Collection & change tracking & metadata filtering
    std::string collection;
    bool changes = false;
    std::string changeWindow;
    std::string since;
    std::map<std::string, std::string> metadataFilters;

    static MCPListDocumentsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPListDocumentsResponse {
    using ResponseType = MCPListDocumentsResponse;

    std::vector<json> documents;
    size_t total = 0;
    std::string queryInfo;
    std::map<std::string, std::string> listStats;

    static MCPListDocumentsResponse fromJson(const json& j);
    json toJson() const;
};

// File history DTOs
struct MCPFileHistoryRequest {
    using RequestType = MCPFileHistoryRequest;

    std::string filepath;

    static MCPFileHistoryRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPFileHistoryResponse {
    using ResponseType = MCPFileHistoryResponse;

    struct VersionEntry {
        int64_t version = 0;
        std::string hash;
        std::string snapshotId;
        uint64_t size = 0;
        int64_t indexed = 0;
    };

    std::string filepath;
    bool found = false;
    uint32_t totalVersions = 0;
    std::string message;
    std::vector<VersionEntry> versions;

    static MCPFileHistoryResponse fromJson(const json& j);
    json toJson() const;
};

// Unified diff DTOs
struct MCPDiffRequest {
    using RequestType = MCPDiffRequest;

    std::string name;
    std::optional<int64_t> fromVersion;
    std::optional<int64_t> toVersion;
    std::string hashA;
    std::string hashB;
    int contextLines = 3;
    int64_t maxBytes = 32768;

    static MCPDiffRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPDiffResponse {
    using ResponseType = MCPDiffResponse;

    std::string mode; // "hash" or "version"
    json from = json::object();
    json to = json::object();
    bool identical = false;
    bool binary = false;
    size_t additions = 0;
    size_t deletions = 0;
    bool truncated = false;
    std::string unified;
    std::vector<json> hunks;

    static MCPDiffResponse fromJson(const json& j);
    json toJson() const;
};

// Stats DTOs
struct MCPStatsRequest {
    using RequestType = MCPStatsRequest;

    bool fileTypes = false;
    bool verbose = false;

    static MCPStatsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPStatsResponse {
    using ResponseType = MCPStatsResponse;

    uint64_t totalObjects = 0;
    uint64_t totalBytes = 0;
    uint64_t uniqueHashes = 0;
    uint64_t deduplicationSavings = 0;
    std::vector<json> fileTypes;
    json additionalStats;

    static MCPStatsResponse fromJson(const json& j);
    json toJson() const;
};

// Status DTOs
struct MCPStatusRequest {
    using RequestType = MCPStatusRequest;
    bool detailed = false;
    static MCPStatusRequest fromJson(const json& j) {
        MCPStatusRequest r;
        r.detailed = detail::jsonValueOr(j, "detailed", r.detailed);
        return r;
    }
    json toJson() const {
        json j;
        j["detailed"] = detailed;
        return j;
    }
};

struct MCPStatusResponse {
    using ResponseType = MCPStatusResponse;
    bool running = false;
    bool ready = false;
    std::string overallStatus;
    std::string lifecycleState;
    std::string lastError;
    std::string version;
    uint64_t uptimeSeconds = 0;
    uint64_t requestsProcessed = 0;
    uint64_t activeConnections = 0;
    double memoryUsageMb = 0.0;
    double cpuUsagePercent = 0.0;
    json counters;        // flattened requestCounts
    json readinessStates; // subsystem readiness map
    json initProgress;    // subsystem init progress map

    static MCPStatusResponse fromJson(const json& j) {
        MCPStatusResponse r;
        r.running = detail::jsonValueOr(j, "running", r.running);
        r.ready = detail::jsonValueOr(j, "ready", r.ready);
        r.overallStatus = detail::jsonValueOr(j, "overallStatus", r.overallStatus);
        r.lifecycleState = detail::jsonValueOr(j, "lifecycleState", r.lifecycleState);
        r.lastError = detail::jsonValueOr(j, "lastError", r.lastError);
        r.version = detail::jsonValueOr(j, "version", r.version);
        r.uptimeSeconds = detail::jsonValueOr(j, "uptimeSeconds", r.uptimeSeconds);
        r.requestsProcessed = detail::jsonValueOr(j, "requestsProcessed", r.requestsProcessed);
        r.activeConnections = detail::jsonValueOr(j, "activeConnections", r.activeConnections);
        r.memoryUsageMb = detail::jsonValueOr(j, "memoryUsageMb", r.memoryUsageMb);
        r.cpuUsagePercent = detail::jsonValueOr(j, "cpuUsagePercent", r.cpuUsagePercent);
        r.counters = detail::jsonValueOr(j, "counters", r.counters);
        r.readinessStates = detail::jsonValueOr(j, "readinessStates", r.readinessStates);
        r.initProgress = detail::jsonValueOr(j, "initProgress", r.initProgress);
        return r;
    }
    json toJson() const {
        json j;
        j["running"] = running;
        j["ready"] = ready;
        j["overallStatus"] = overallStatus;
        j["lifecycleState"] = lifecycleState;
        j["lastError"] = lastError;
        j["version"] = version;
        j["uptimeSeconds"] = uptimeSeconds;
        j["requestsProcessed"] = requestsProcessed;
        j["activeConnections"] = activeConnections;
        j["memoryUsageMb"] = memoryUsageMb;
        j["cpuUsagePercent"] = cpuUsagePercent;
        j["counters"] = counters;
        j["readinessStates"] = readinessStates;
        j["initProgress"] = initProgress;
        return j;
    }
};

// Doctor tool
struct MCPDoctorRequest {
    using RequestType = MCPDoctorRequest;
    bool verbose = true;
    static MCPDoctorRequest fromJson(const json& j) {
        MCPDoctorRequest r;
        r.verbose = detail::jsonValueOr(j, "verbose", r.verbose);
        return r;
    }
    json toJson() const {
        json j;
        j["verbose"] = verbose;
        return j;
    }
};

struct MCPDoctorResponse {
    using ResponseType = MCPDoctorResponse;
    std::string summary;
    std::vector<std::string> issues;
    json details;
    static MCPDoctorResponse fromJson(const json& j) {
        MCPDoctorResponse r;
        r.summary = detail::jsonValueOr(j, "summary", r.summary);
        r.issues = detail::jsonValueOr(j, "issues", r.issues);
        r.details = detail::jsonValueOr(j, "details", r.details);
        return r;
    }
    json toJson() const {
        json j;
        j["summary"] = summary;
        j["issues"] = issues;
        j["details"] = details;
        return j;
    }
};

// Add directory DTOs
struct MCPAddDirectoryRequest {
    using RequestType = MCPAddDirectoryRequest;

    std::string directoryPath;
    std::string collection;
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    json metadata;
    bool recursive = true;
    bool followSymlinks = false;
    std::string snapshotId;
    std::string snapshotLabel;
    std::vector<std::string> tags;

    static MCPAddDirectoryRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPAddDirectoryResponse {
    using ResponseType = MCPAddDirectoryResponse;

    std::string directoryPath;
    std::string collection;
    size_t filesProcessed = 0;
    size_t filesIndexed = 0;
    size_t filesSkipped = 0;
    size_t filesFailed = 0;
    std::vector<json> results;

    static MCPAddDirectoryResponse fromJson(const json& j);
    json toJson() const;
};

// Tool annotations per MCP 2024-11-05 spec
struct ToolAnnotation {
    std::optional<bool> readOnlyHint;
    std::optional<bool> destructiveHint;
    std::optional<bool> idempotentHint;
    std::optional<bool> openWorldHint;
};

// Tool descriptor for registry
struct ToolDescriptor {
    std::string name;
    std::function<json(const json&)> handler;
    json schema;
    std::string description;
    std::optional<ToolAnnotation> annotations;

    ToolDescriptor(std::string n, std::function<json(const json&)> h, json s = {},
                   std::string d = {}, std::optional<ToolAnnotation> ann = std::nullopt)
        : name(std::move(n)), handler(std::move(h)), schema(std::move(s)),
          description(std::move(d)), annotations(std::move(ann)) {}
};

// Get by name DTOs
struct MCPGetByNameRequest {
    using RequestType = MCPGetByNameRequest;

    std::string name;
    // New: explicit path-based resolution (supports subpath suffix)
    std::string path;        // if set, prefer exact path match; fallback to suffix
    bool subpath = true;     // allow suffix match when exact not found
    bool rawContent = false; // Return raw content without processing
    bool extractText = true; // Apply text extraction for HTML/supported formats
    bool latest = false;     // When ambiguous, select newest
    bool oldest = false;     // When ambiguous, select oldest

    static MCPGetByNameRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPGetByNameResponse {
    using ResponseType = MCPGetByNameResponse;

    std::string hash;
    std::string name;
    std::string path;
    uint64_t size = 0;
    std::string mimeType;
    std::string content;

    static MCPGetByNameResponse fromJson(const json& j);
    json toJson() const;
};

// Delete by name DTOs
struct MCPDeleteByNameRequest {
    using RequestType = MCPDeleteByNameRequest;

    std::string name;
    std::vector<std::string> names;
    std::string pattern;
    bool dryRun = false;

    static MCPDeleteByNameRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPDeleteByNameResponse {
    using ResponseType = MCPDeleteByNameResponse;

    std::vector<std::string> deleted;
    size_t count = 0;
    bool dryRun = false;

    static MCPDeleteByNameResponse fromJson(const json& j);
    json toJson() const;
};

// Cat document DTOs
struct MCPCatDocumentRequest {
    using RequestType = MCPCatDocumentRequest;

    std::string hash;
    std::string name;
    bool rawContent = false; // Return raw content without processing
    bool extractText = true; // Apply text extraction for HTML/supported formats
    bool latest = false;     // When ambiguous, select newest
    bool oldest = false;     // When ambiguous, select oldest

    static MCPCatDocumentRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPCatDocumentResponse {
    using ResponseType = MCPCatDocumentResponse;

    std::string content;
    std::string hash;
    std::string name;
    uint64_t size = 0;

    static MCPCatDocumentResponse fromJson(const json& j);
    json toJson() const;
};

// Update metadata DTOs
struct MCPUpdateMetadataRequest {
    using RequestType = MCPUpdateMetadataRequest;

    std::string hash;
    std::string name;
    // Extended selectors and options (parity with get-by-name use)
    std::string path;               // explicit absolute/relative path
    std::vector<std::string> names; // batch by names
    std::string pattern;            // glob-like pattern for batch
    bool latest = false;            // disambiguation when multiple match
    bool oldest = false;            // disambiguation when multiple match
    json metadata;
    std::vector<std::string> tags;       // tags to add
    std::vector<std::string> removeTags; // tags to remove
    bool dryRun = false;
    // Session scoping
    bool useSession = true;
    std::string sessionName;

    static MCPUpdateMetadataRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPUpdateMetadataResponse {
    using ResponseType = MCPUpdateMetadataResponse;

    bool success = false;
    std::string message;
    // Aggregated details for batch updates
    std::size_t matched = 0;
    std::size_t updated = 0;
    std::vector<std::string> updatedHashes;

    static MCPUpdateMetadataResponse fromJson(const json& j);
    json toJson() const;
};

// Collection/Snapshot DTOs
struct MCPRestoreCollectionRequest {
    using RequestType = MCPRestoreCollectionRequest;

    std::string collection;
    std::string outputDirectory;
    std::string layoutTemplate = "{path}";
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool overwrite = false;
    bool createDirs = true;
    bool dryRun = false;

    static MCPRestoreCollectionRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPRestoreCollectionResponse {
    using ResponseType = MCPRestoreCollectionResponse;

    size_t filesRestored = 0;
    std::vector<std::string> restoredPaths;
    bool dryRun = false;

    static MCPRestoreCollectionResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPRestoreSnapshotRequest {
    using RequestType = MCPRestoreSnapshotRequest;

    std::string snapshotId;
    std::string snapshotLabel;
    std::string outputDirectory;
    std::string layoutTemplate = "{path}";
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool overwrite = false;
    bool createDirs = true;
    bool dryRun = false;

    static MCPRestoreSnapshotRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPRestoreSnapshotResponse {
    using ResponseType = MCPRestoreSnapshotResponse;

    size_t filesRestored = 0;
    std::vector<std::string> restoredPaths;
    bool dryRun = false;

    static MCPRestoreSnapshotResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPRestoreRequest {
    using RequestType = MCPRestoreRequest;

    std::string collection;
    std::string snapshotId;
    std::string snapshotLabel;
    std::string outputDirectory;
    std::string layoutTemplate = "{path}";
    std::vector<std::string> includePatterns;
    std::vector<std::string> excludePatterns;
    bool overwrite = false;
    bool createDirs = true;
    bool dryRun = false;

    static MCPRestoreRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPRestoreResponse {
    using ResponseType = MCPRestoreResponse;
    size_t filesRestored = 0;
    std::vector<std::string> restoredPaths;
    bool dryRun = false;

    static MCPRestoreResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPListCollectionsRequest {
    using RequestType = MCPListCollectionsRequest;

    static MCPListCollectionsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPListCollectionsResponse {
    using ResponseType = MCPListCollectionsResponse;

    std::vector<std::string> collections;

    static MCPListCollectionsResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPListSnapshotsRequest {
    using RequestType = MCPListSnapshotsRequest;

    std::string collection;
    bool withLabels = true;

    static MCPListSnapshotsRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPListSnapshotsResponse {
    using ResponseType = MCPListSnapshotsResponse;

    std::vector<json> snapshots;

    static MCPListSnapshotsResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPSuggestContextRequest {
    using RequestType = MCPSuggestContextRequest;

    std::string query;
    size_t limit = 5;
    bool useSession = false;
    std::string sessionName;
    bool globalSearch = false;

    static MCPSuggestContextRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPSuggestContextResponse {
    using ResponseType = MCPSuggestContextResponse;

    struct SupportingResult {
        std::string id;
        std::string hash;
        std::string title;
        std::string path;
        float score = 0.0f;
        std::string snippet;
    };

    struct Suggestion {
        std::string snapshotId;
        std::string label;
        std::string directoryPath;
        double score = 0.0;
        size_t supportingResultCount = 0;
        std::vector<SupportingResult> supportingResults;
    };

    std::string query;
    size_t total = 0;
    std::vector<Suggestion> suggestions;

    static MCPSuggestContextResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPSemanticDedupeRequest {
    using RequestType = MCPSemanticDedupeRequest;

    std::string groupKey;
    std::vector<int64_t> documentIds;
    size_t limit = 25;

    static MCPSemanticDedupeRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPSemanticDedupeResponse {
    using ResponseType = MCPSemanticDedupeResponse;

    struct Member {
        int64_t documentId = 0;
        std::string role;
        std::string decision;
        std::string reason;
        double similarityToCanonical = 0.0;
        double titleOverlap = 0.0;
        double pathOverlap = 0.0;
        double pairScore = 0.0;
    };

    struct Group {
        std::string groupKey;
        std::string algorithmVersion;
        std::string status;
        std::string reviewState;
        int64_t canonicalDocumentId = 0;
        int64_t memberCount = 0;
        double maxPairScore = 0.0;
        double threshold = 0.0;
        std::string evidenceJson;
        std::vector<Member> members;
    };

    size_t total = 0;
    std::vector<Group> groups;

    static MCPSemanticDedupeResponse fromJson(const json& j);
    json toJson() const;
};

// KG ingest sub-types (used by MCPGraphRequest when action == "ingest")
struct MCPKgIngestNodeInput {
    std::string nodeKey;
    std::string label;
    std::string type;
    json properties; // arbitrary JSON (serialised to string for IPC)
};

struct MCPKgIngestEdgeInput {
    std::string srcNodeKey;
    std::string dstNodeKey;
    std::string relation;
    float weight{1.0f};
    json properties;
};

struct MCPKgIngestAliasInput {
    std::string nodeKey;
    std::string alias;
    std::string source;
    float confidence{1.0f};
};

struct MCPGraphRequest {
    using RequestType = MCPGraphRequest;

    // Action discriminator: "query" (default) | "ingest". Removal is the graph_remove tool.
    std::string action{"query"};

    // ── Query fields ──────────────────────────────────────────
    // Target selection (match CLI graph)
    std::string hash;
    std::string name;
    std::string nodeKey;
    int64_t nodeId{-1};

    // Modes
    bool listTypes{false};
    std::string listType;
    bool isolated{false};

    // Traversal options
    std::vector<std::string> relationFilters;
    std::string relation;
    int depth{1};
    size_t limit{100};
    size_t offset{0};
    bool reverse{false};

    // Output control
    bool includeNodeProperties{false};
    bool includeEdgeProperties{false};
    bool hydrateFully{true};

    // Snapshot scoping
    std::string scopeSnapshot;

    // ── Navigation fields (lookup/trace actions) ──
    std::string symbol;
    std::string file;
    int32_t line{-1};
    std::string fromSymbol;
    std::string toSymbol;

    // ── Ingest fields (used when action == "ingest") ─────────
    std::vector<MCPKgIngestNodeInput> nodes;
    std::vector<MCPKgIngestEdgeInput> edges;
    std::vector<MCPKgIngestAliasInput> aliases;
    std::string documentHash; // associate ingested entities with a document
    // Default is upsert; true leaves existing rows untouched and counts them as skipped.
    bool skipExistingNodes{false};
    bool skipExistingEdges{false};

    // ── Removal fields (used when action == "remove") ────────
    // Required caller namespace (properties.ns). `relation` narrows removal to those edges.
    std::string ns;
    bool dryRun{false};
    bool includeForeignEdges{false};
    // action=ingest: report failure when any ns conflict or unresolved edge was returned.
    bool strict{false};

    static MCPGraphRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPGraphResponse {
    using ResponseType = MCPGraphResponse;

    // ── Query result fields ───────────────────────────────────
    json origin;
    json connectedNodes;
    json nodeTypeCounts;

    uint64_t totalNodesFound{0};
    uint64_t totalEdgesTraversed{0};
    bool truncated{false};
    int maxDepthReached{0};
    int64_t queryTimeMs{0};
    bool kgAvailable{true};
    std::string warning;

    // ── Navigation result (populated for lookup/trace) ──
    json navResult;

    // ── Ingest result fields (populated when action == "ingest") ──
    std::string action{"query"}; // echoes the action for clarity
    uint64_t nodesInserted{0};
    uint64_t nodesSkipped{0};
    uint64_t edgesInserted{0};
    uint64_t edgesSkipped{0};
    uint64_t aliasesInserted{0};
    uint64_t aliasesSkipped{0};
    std::vector<std::string> errors;
    bool success{true};
    uint64_t nodesUpdated{0};
    uint64_t edgesUpdated{0};
    json unresolvedEdges = json::array();

    // ── Removal result fields (populated when action == "remove") ──
    uint64_t nodesRemoved{0};
    uint64_t edgesRemoved{0};
    uint64_t foreignEdgesRemoved{0};
    bool refused{false};
    bool dryRun{false};
    uint64_t aliasesUpdated{0};
    json nsConflicts = json::array();

    static MCPGraphResponse fromJson(const json& j);
    json toJson() const;
};

// Session start/stop (simplified)
struct MCPSessionStartRequest {
    using RequestType = MCPSessionStartRequest;
    std::string name;        // optional; empty means use existing
    std::string description; // optional
    bool warm = true;        // warm after starting
    int limit = 200;         // docs per selector
    int snippetLen = 160;    // snippet length
    int cores = -1;
    int memoryGb = -1;
    long timeMs = -1;
    bool aggressive = false;

    static MCPSessionStartRequest fromJson(const json& j) {
        MCPSessionStartRequest r;
        r.name = detail::jsonValueOr(j, "name", r.name);
        r.description = detail::jsonValueOr(j, "description", r.description);
        r.warm = detail::jsonValueOr(j, "warm", r.warm);
        r.limit = detail::jsonValueOr(j, "limit", r.limit);
        r.snippetLen = detail::jsonValueOr(j, "snippet_len", r.snippetLen);
        r.cores = detail::jsonValueOr(j, "cores", r.cores);
        r.memoryGb = detail::jsonValueOr(j, "memory_gb", r.memoryGb);
        r.timeMs = detail::jsonValueOr(j, "time_ms", r.timeMs);
        r.aggressive = detail::jsonValueOr(j, "aggressive", r.aggressive);
        return r;
    }
    json toJson() const {
        return json{
            {"name", name},          {"description", description}, {"warm", warm},
            {"limit", limit},        {"snippet_len", snippetLen},  {"cores", cores},
            {"memory_gb", memoryGb}, {"time_ms", timeMs},          {"aggressive", aggressive}};
    }
};

struct MCPSessionStartResponse {
    using ResponseType = MCPSessionStartResponse;
    std::string name;
    uint64_t warmedCount = 0;
    static MCPSessionStartResponse fromJson(const json& j) {
        MCPSessionStartResponse r;
        r.name = detail::jsonValueOr(j, "name", r.name);
        r.warmedCount = detail::jsonValueOr(j, "warmed_count", r.warmedCount);
        return r;
    }
    json toJson() const { return json{{"name", name}, {"warmed_count", warmedCount}}; }
};

struct MCPSessionStopRequest {
    using RequestType = MCPSessionStopRequest;
    std::string name;  // optional; empty = current
    bool clear = true; // clear materialized cache
    static MCPSessionStopRequest fromJson(const json& j) {
        MCPSessionStopRequest r;
        r.name = detail::jsonValueOr(j, "name", r.name);
        r.clear = detail::jsonValueOr(j, "clear", r.clear);
        return r;
    }
    json toJson() const { return json{{"name", name}, {"clear", clear}}; }
};

struct MCPSessionStopResponse {
    using ResponseType = MCPSessionStopResponse;
    std::string name;
    bool cleared = false;
    static MCPSessionStopResponse fromJson(const json& j) {
        MCPSessionStopResponse r;
        r.name = detail::jsonValueOr(j, "name", r.name);
        r.cleared = detail::jsonValueOr(j, "cleared", r.cleared);
        return r;
    }
    json toJson() const { return json{{"name", name}, {"cleared", cleared}}; }
};

// Session pin/unpin DTOs
struct MCPSessionPinRequest {
    using RequestType = MCPSessionPinRequest;

    std::string path;
    std::vector<std::string> tags;
    json metadata;

    static MCPSessionPinRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPSessionPinResponse {
    using ResponseType = MCPSessionPinResponse;

    size_t updated = 0;

    static MCPSessionPinResponse fromJson(const json& j);
    json toJson() const;
};

struct MCPSessionUnpinRequest {
    using RequestType = MCPSessionUnpinRequest;

    std::string path;

    static MCPSessionUnpinRequest fromJson(const json& j);
    json toJson() const;
};

struct MCPSessionUnpinResponse {
    using ResponseType = MCPSessionUnpinResponse;

    size_t updated = 0;

    static MCPSessionUnpinResponse fromJson(const json& j);
    json toJson() const;
};

// Session watch DTOs
struct MCPSessionWatchRequest {
    using RequestType = MCPSessionWatchRequest;

    std::string session;
    std::string root;
    uint32_t intervalMs = 0;
    bool enable = true;
    bool addSelector = true;
    bool setCurrent = true;
    bool allowCreate = true;

    static MCPSessionWatchRequest fromJson(const json& j) {
        MCPSessionWatchRequest r;
        r.session = detail::jsonValueOr(j, "session", r.session);
        r.root = detail::jsonValueOr(j, "root", r.root);
        r.intervalMs = detail::jsonValueOr(j, "interval_ms", r.intervalMs);
        if (r.intervalMs == 0 && j.contains("interval")) {
            r.intervalMs = detail::jsonValueOr(j, "interval", r.intervalMs);
        }
        r.enable = detail::jsonValueOr(j, "enable", r.enable);
        r.enable = detail::jsonValueOr(j, "enabled", r.enable);
        if (j.contains("stop") && detail::jsonValueOr(j, "stop", false))
            r.enable = false;
        if (j.contains("disable") && detail::jsonValueOr(j, "disable", false))
            r.enable = false;
        r.addSelector = detail::jsonValueOr(j, "add_selector", r.addSelector);
        if (j.contains("no_selector") && detail::jsonValueOr(j, "no_selector", false))
            r.addSelector = false;
        r.setCurrent = detail::jsonValueOr(j, "set_current", r.setCurrent);
        if (j.contains("no_use") && detail::jsonValueOr(j, "no_use", false))
            r.setCurrent = false;
        r.allowCreate = detail::jsonValueOr(j, "allow_create", r.allowCreate);
        return r;
    }
    json toJson() const {
        return json{{"session", session},          {"root", root},
                    {"interval_ms", intervalMs},   {"enable", enable},
                    {"add_selector", addSelector}, {"set_current", setCurrent},
                    {"allow_create", allowCreate}};
    }
};

struct MCPSessionWatchResponse {
    using ResponseType = MCPSessionWatchResponse;

    std::string session;
    std::string root;
    bool enabled = false;
    uint32_t intervalMs = 0;
    bool created = false;
    bool selectorAdded = false;

    static MCPSessionWatchResponse fromJson(const json& j) {
        MCPSessionWatchResponse r;
        r.session = detail::jsonValueOr(j, "session", r.session);
        r.root = detail::jsonValueOr(j, "root", r.root);
        r.enabled = detail::jsonValueOr(j, "enabled", r.enabled);
        r.intervalMs = detail::jsonValueOr(j, "interval_ms", r.intervalMs);
        r.created = detail::jsonValueOr(j, "created", r.created);
        r.selectorAdded = detail::jsonValueOr(j, "selector_added", r.selectorAdded);
        return r;
    }
    json toJson() const {
        return json{{"session", session}, {"root", root},
                    {"enabled", enabled}, {"interval_ms", intervalMs},
                    {"created", created}, {"selector_added", selectorAdded}};
    }
};

template <ToolRequest RequestType, ToolResponse ResponseType>
requires ToolSerializable<RequestType> && ToolSerializable<ResponseType>
class ToolWrapper {
public:
    using HandlerFn = std::function<Result<ResponseType>(const RequestType&)>;

    template <typename Handler>
    requires detail::SyncToolHandler<std::decay_t<Handler>, RequestType, ResponseType>
    explicit ToolWrapper(std::string toolName, Handler&& handler)
        : toolName_(std::move(toolName)), handler_(HandlerFn(std::forward<Handler>(handler))) {}

    json operator()(const json& args) {
        const auto totalStart = std::chrono::steady_clock::now();
        try {
            const auto parseStart = std::chrono::steady_clock::now();
            auto req = RequestType::fromJson(args);
            detail::mcp_perf_trace(toolName_, "parse",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - parseStart));

            const auto handlerStart = std::chrono::steady_clock::now();
            auto result = handler_(req);
            detail::mcp_perf_trace(toolName_, "handler",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - handlerStart));

            if (!result) {
                detail::mcp_perf_trace(toolName_, "total",
                                       std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - totalStart));
                return detail::makeErrorResponse(std::string("Error: ") + result.error().message);
            }

            const auto wrapStart = std::chrono::steady_clock::now();
            auto payload = result.value().toJson();
            auto wrapped = wrapToolResult(payload);
            detail::mcp_perf_trace(toolName_, "wrap",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - wrapStart));
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            return wrapped;

        } catch (const json::exception& e) {
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            return detail::makeErrorResponse(std::string("JSON error: ") + e.what());
        } catch (const std::exception& e) {
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            return detail::makeErrorResponse(std::string("Error: ") + e.what());
        }
    }

private:
    std::string toolName_;
    HandlerFn handler_;
};
// Async tool wrapper template for coroutine-based handlers
template <ToolRequest RequestType, ToolResponse ResponseType>
requires ToolSerializable<RequestType> && ToolSerializable<ResponseType>
class AsyncToolWrapper {
public:
    using AsyncHandlerFn =
        std::function<boost::asio::awaitable<Result<ResponseType>>(const RequestType&)>;

    template <typename Handler>
    requires detail::AsyncToolHandler<std::decay_t<Handler>, RequestType, ResponseType>
    explicit AsyncToolWrapper(std::string toolName, Handler&& handler)
        : toolName_(std::move(toolName)), handler_(AsyncHandlerFn(std::forward<Handler>(handler))) {
    }

    boost::asio::awaitable<json> operator()(const json& args) {
        const auto totalStart = std::chrono::steady_clock::now();
        try {
            const auto parseStart = std::chrono::steady_clock::now();
            auto req = RequestType::fromJson(args);
            detail::mcp_perf_trace(toolName_, "parse",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - parseStart));

            const auto handlerStart = std::chrono::steady_clock::now();
            auto result = co_await handler_(req);
            detail::mcp_perf_trace(toolName_, "handler",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - handlerStart));

            if (!result) {
                detail::mcp_perf_trace(toolName_, "total",
                                       std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - totalStart));
                co_return detail::makeErrorResponse(std::string("Error: ") +
                                                    result.error().message);
            }

            const auto wrapStart = std::chrono::steady_clock::now();
            auto payload = result.value().toJson();
            auto wrapped = wrapToolResult(payload);
            detail::mcp_perf_trace(toolName_, "wrap",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - wrapStart));
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            co_return wrapped;

        } catch (const json::exception& e) {
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            co_return detail::makeErrorResponse(std::string("JSON error: ") + e.what());
        } catch (const std::exception& e) {
            detail::mcp_perf_trace(toolName_, "total",
                                   std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - totalStart));
            co_return detail::makeErrorResponse(std::string("Error: ") + e.what());
        }
    }

private:
    std::string toolName_;
    AsyncHandlerFn handler_;
};

// Async tool registry for coroutine-based handlers
class ToolRegistry {
public:
    using AsyncHandlerMap =
        std::unordered_map<std::string, std::function<boost::asio::awaitable<json>(const json&)>>;

    ToolRegistry() {
        handlers_.reserve(32); // Pre-allocate for performance
        descriptors_.reserve(32);
    }

    template <ToolRequest RequestType, ToolResponse ResponseType, typename Handler>
    requires ToolSerializable<RequestType> && ToolSerializable<ResponseType> &&
             detail::AsyncToolHandler<std::decay_t<Handler>, RequestType, ResponseType>
    void registerTool(std::string_view name, Handler&& handler, json schema = {},
                      std::string description = {}, std::string title = {},
                      std::optional<ToolAnnotation> annotations = std::nullopt) {
        // IMPORTANT: don't move handlerFn into emplace() before we know whether insertion will
        // happen. unordered_map::emplace may still consume/move arguments even on duplicate keys,
        // leaving handlerFn moved-from (and thus the stored handler empty).
        const std::string key(name);
        auto wrapper =
            AsyncToolWrapper<RequestType, ResponseType>(key, std::forward<Handler>(handler));
        auto handlerFn = [wrapper](const json& args) mutable -> boost::asio::awaitable<json> {
            return wrapper(args);
        };
        auto it = handlers_.find(key);
        if (it == handlers_.end()) {
            auto [nit, inserted] = handlers_.emplace(key, std::move(handlerFn));
            (void)inserted;
            descriptors_.push_back({nit->first, std::move(schema), std::move(description),
                                    std::move(title), std::move(annotations)});
            return;
        }

        // Tool already registered: keep handler map current and patch descriptor metadata.
        // This avoids losing newly-added annotations when a tool is registered more than once.
        it->second = std::move(handlerFn);

        // Should be unreachable (handled above), but keep behavior safe.
        auto dit = std::ranges::find_if(
            descriptors_, [&](const AsyncToolDescriptor& d) { return d.name == it->first; });
        if (dit == descriptors_.end()) {
            descriptors_.push_back({it->first, std::move(schema), std::move(description),
                                    std::move(title), std::move(annotations)});
            return;
        }

        if (!schema.empty()) {
            dit->schema = std::move(schema);
        }
        if (!description.empty()) {
            dit->description = std::move(description);
        }
        if (!title.empty()) {
            dit->title = std::move(title);
        }
        if (annotations.has_value()) {
            dit->annotations = std::move(annotations);
        }
    }

    // Register a tool handler that already returns a fully-formed MCP CallToolResult payload
    // (content array, optional structuredContent, isError).
    void registerRawTool(std::string_view name,
                         std::function<boost::asio::awaitable<json>(const json&)> handler,
                         json schema = {}, std::string description = {}, std::string title = {},
                         std::optional<ToolAnnotation> annotations = std::nullopt) {
        const std::string key(name);

        if (auto it = handlers_.find(key); it != handlers_.end()) {
            // Tool already registered: keep handler map current and patch descriptor metadata.
            it->second = std::move(handler);

            auto dit = std::ranges::find_if(
                descriptors_, [&](const AsyncToolDescriptor& d) { return d.name == it->first; });
            if (dit == descriptors_.end()) {
                descriptors_.push_back({it->first, std::move(schema), std::move(description),
                                        std::move(title), std::move(annotations)});
                return;
            }

            if (!schema.empty()) {
                dit->schema = std::move(schema);
            }
            if (!description.empty()) {
                dit->description = std::move(description);
            }
            if (!title.empty()) {
                dit->title = std::move(title);
            }
            if (annotations.has_value()) {
                dit->annotations = std::move(annotations);
            }
            return;
        }

        auto [it, inserted] = handlers_.emplace(key, std::move(handler));
        if (inserted) {
            descriptors_.push_back({it->first, std::move(schema), std::move(description),
                                    std::move(title), std::move(annotations)});
            return;
        }

        auto dit = std::ranges::find_if(
            descriptors_, [&](const AsyncToolDescriptor& d) { return d.name == it->first; });
        if (dit == descriptors_.end()) {
            descriptors_.push_back({it->first, std::move(schema), std::move(description),
                                    std::move(title), std::move(annotations)});
            return;
        }

        if (!schema.empty()) {
            dit->schema = std::move(schema);
        }
        if (!description.empty()) {
            dit->description = std::move(description);
        }
        if (!title.empty()) {
            dit->title = std::move(title);
        }
        if (annotations.has_value()) {
            dit->annotations = std::move(annotations);
        }
    }

    bool hasTool(std::string_view name) const {
        return handlers_.find(std::string(name)) != handlers_.end();
    }

    boost::asio::awaitable<json> callTool(std::string_view name, const json& arguments) {
        if (auto it = handlers_.find(std::string(name)); it != handlers_.end()) {
            co_return co_await it->second(arguments);
        }
        co_return detail::makeErrorResponse(std::string("Unknown tool: ") + std::string(name));
    }

    json listTools() const {
        json tools = json::array();
        std::ranges::transform(descriptors_, std::back_inserter(tools), [](const auto& desc) {
            json tool;
            tool["name"] = desc.name;
            if (!desc.title.empty()) {
                tool["title"] = desc.title;
            }
            tool["description"] = desc.description;
            tool["inputSchema"] = desc.schema.empty() ? json{{"type", "object"}} : desc.schema;
            // Always include annotations field per MCP 2024-11-05 (even if empty, clients
            // expect it)
            json ann = json::object();
            if (desc.annotations) {
                if (desc.annotations->readOnlyHint.has_value()) {
                    ann["readOnlyHint"] = desc.annotations->readOnlyHint.value();
                }
                if (desc.annotations->destructiveHint.has_value()) {
                    ann["destructiveHint"] = desc.annotations->destructiveHint.value();
                }
                if (desc.annotations->idempotentHint.has_value()) {
                    ann["idempotentHint"] = desc.annotations->idempotentHint.value();
                }
                if (desc.annotations->openWorldHint.has_value()) {
                    ann["openWorldHint"] = desc.annotations->openWorldHint.value();
                }
            }
            tool["annotations"] = std::move(ann);
            return tool;
        });
        return json{{"tools", std::move(tools)}};
    }

private:
    struct AsyncToolDescriptor {
        std::string name;
        json schema;
        std::string description;
        std::string title;
        std::optional<ToolAnnotation> annotations;
    };

    AsyncHandlerMap handlers_;
    std::vector<AsyncToolDescriptor> descriptors_;
};

} // namespace yams::mcp
