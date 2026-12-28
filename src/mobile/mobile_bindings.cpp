#include <yams/api/mobile_bindings.h>

#include "mobile_sync.h"
#include "pdf_layout.h"

#include <yams/api/content_store_builder.h>
#include <yams/app/services/factory.hpp>
#include <yams/app/services/graph_query_service.hpp>
#include <yams/app/services/services.hpp>
#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/common/time_utils.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/diff/unified_diff.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_insert_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/metadata/query_helpers.h>
#include <yams/metadata/versioning_util.h>
#include <yams/profiling.h>
#include <yams/search/search_engine_builder.h>
#include <yams/storage/corpus_stats.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>
#include <yams/vector/vector_types.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <new>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <process.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace {

using yams::ErrorCode;
using yams::Result;
using yams::app::services::AppContext;
using yams::app::services::DeleteByNameRequest;
using yams::app::services::DeleteByNameResponse;
using yams::app::services::DocumentEntry;
using yams::app::services::DownloadServiceRequest;
using yams::app::services::DownloadServiceResponse;
using yams::app::services::GraphNodeMetadata;
using yams::app::services::GraphQueryRequest;
using yams::app::services::GraphQueryResponse;
using yams::app::services::GrepRequest;
using yams::app::services::GrepResponse;
using yams::app::services::ListDocumentsRequest;
using yams::app::services::ListDocumentsResponse;
using yams::app::services::RelatedDocument;
using yams::app::services::RetrievedDocument;
using yams::app::services::RetrieveDocumentRequest;
using yams::app::services::RetrieveDocumentResponse;
using yams::app::services::StoreDocumentRequest;
using yams::app::services::StoreDocumentResponse;
using yams::app::services::UpdateMetadataRequest;
using yams::app::services::UpdateMetadataResponse;
using yams::metadata::ConnectionMode;
using yams::metadata::ConnectionPool;
using yams::metadata::ConnectionPoolConfig;
using yams::metadata::Database;
using yams::metadata::MetadataRepository;
using yams::metadata::MigrationManager;
using yams::metadata::queryDocumentsByPattern;
using yams::metadata::YamsMetadataMigrations;
using SearchResponseResult = Result<yams::app::services::SearchResponse>;

void set_last_error(const std::string& message) noexcept;
void set_last_error_nothrow(const char* message) noexcept;

constexpr std::size_t kMaxRequestArrayCount = 4096U;
constexpr std::uint64_t kMaxPdfFileBytes = std::uint64_t{64} * 1024 * 1024;

std::string safe_json_dump(const nlohmann::json& j) {
    return j.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

template <typename Fn> yams_mobile_status ffi_guard(Fn&& fn) noexcept {
    try {
        return fn();
    } catch (const std::bad_alloc&) {
        set_last_error_nothrow("out of memory");
        return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
    } catch (const std::exception& ex) {
        set_last_error_nothrow(ex.what());
        return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
    } catch (...) { // NOLINT(bugprone-empty-catch)
        set_last_error_nothrow("unexpected internal error");
        return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
    }
}

template <typename Fn> yams_mobile_string_view ffi_guard_view(Fn&& fn) noexcept {
    try {
        return fn();
    } catch (const std::bad_alloc&) {
        set_last_error_nothrow("out of memory");
        return {nullptr, 0};
    } catch (const std::exception& ex) {
        set_last_error_nothrow(ex.what());
        return {nullptr, 0};
    } catch (...) { // NOLINT(bugprone-empty-catch)
        set_last_error_nothrow("unexpected internal error");
        return {nullptr, 0};
    }
}

template <typename Fn> void ffi_guard_void(Fn&& fn) noexcept {
    try {
        fn();
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

template <typename Pointer>
bool validate_array_count(std::size_t count, Pointer ptr, const char* field_name) {
    if (count > kMaxRequestArrayCount) {
        set_last_error(std::string(field_name) + " exceeds maximum allowed count");
        return false;
    }
    if (count > 0 && ptr == nullptr) {
        set_last_error(std::string(field_name) + " pointer is null while count > 0");
        return false;
    }
    return true;
}

constexpr yams_mobile_version_info kVersion{
    YAMS_MOBILE_API_VERSION_MAJOR, YAMS_MOBILE_API_VERSION_MINOR, YAMS_MOBILE_API_VERSION_PATCH};

constexpr std::uint32_t pack_version(std::uint16_t major, std::uint16_t minor,
                                     std::uint16_t patch) {
    return (static_cast<std::uint32_t>(major) << 16U) | (static_cast<std::uint32_t>(minor) << 8U) |
           static_cast<std::uint32_t>(patch);
}

constexpr std::uint32_t pack_version(const yams_mobile_version_info& info) {
    return pack_version(info.major, info.minor, info.patch);
}

constexpr std::uint32_t kPackedVersion = pack_version(kVersion);

struct VersionTriplet {
    std::uint16_t major;
    std::uint16_t minor;
    std::uint16_t patch;
};

constexpr VersionTriplet unpack_version(std::uint32_t encoded) {
    return VersionTriplet{static_cast<std::uint16_t>((encoded >> 16U) & 0xFFFFU),
                          static_cast<std::uint16_t>((encoded >> 8U) & 0x00FFU),
                          static_cast<std::uint16_t>(encoded & 0x00FFU)};
}

std::string version_to_string(std::uint32_t encoded) {
    auto v = unpack_version(encoded);
    std::ostringstream oss;
    oss << v.major << '.' << v.minor << '.' << v.patch;
    return oss.str();
}

bool is_version_supported(std::uint32_t encoded) {
    if (encoded == 0U)
        return true;
    auto version = unpack_version(encoded);
    if (version.major > kVersion.major)
        return false;
    return true;
}

template <typename T> bool ensure_struct_size(std::uint32_t size, const char* name) {
    if (size == 0U)
        return true;
    if (size < sizeof(T)) {
        std::ostringstream oss;
        oss << name << " struct_size=" << size << " is smaller than expected " << sizeof(T);
        set_last_error(oss.str());
        return false;
    }
    return true;
}

yams_mobile_status validate_config_header(const yams_mobile_context_config* config) {
    if (!ensure_struct_size<yams_mobile_context_config>(config->struct_size,
                                                        "yams_mobile_context_config"))
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    if (!is_version_supported(config->version)) {
        std::ostringstream oss;
        oss << "unsupported mobile ABI version " << version_to_string(config->version)
            << "; expected <= " << version_to_string(kPackedVersion);
        set_last_error(oss.str());
        return YAMS_MOBILE_STATUS_UNAVAILABLE;
    }
    if (config->reserved != 0U) {
        set_last_error("yams_mobile_context_config.reserved must be zero");
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    }
    constexpr uint32_t kSupportedContextFlags = YAMS_MOBILE_FLAG_PACKED_STORAGE;
    if ((config->flags & ~kSupportedContextFlags) != 0U) {
        set_last_error("yams_mobile_context_config.flags uses unsupported bits");
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    }
    if (config->backend_mode != YAMS_MOBILE_BACKEND_EMBEDDED &&
        config->backend_mode != YAMS_MOBILE_BACKEND_DAEMON) {
        set_last_error("yams_mobile_context_config.backend_mode must be embedded or daemon");
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    }
    if (config->backend_mode == YAMS_MOBILE_BACKEND_DAEMON &&
        (config->flags & YAMS_MOBILE_FLAG_PACKED_STORAGE) != 0U) {
        set_last_error("YAMS_MOBILE_FLAG_PACKED_STORAGE is only supported in embedded mode");
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    }
    return YAMS_MOBILE_STATUS_OK;
}

yams_mobile_status validate_request_header(const yams_mobile_request_header* header,
                                           const char* api_name) {
    if (!header)
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    if (!ensure_struct_size<yams_mobile_request_header>(header->struct_size,
                                                        "yams_mobile_request_header"))
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    if (!is_version_supported(header->version)) {
        std::ostringstream oss;
        oss << api_name << " request targets unsupported ABI version "
            << version_to_string(header->version)
            << " (runtime=" << version_to_string(kPackedVersion) << ")";
        set_last_error(oss.str());
        return YAMS_MOBILE_STATUS_UNAVAILABLE;
    }
    if (header->flags != 0U) {
        std::ostringstream oss;
        oss << api_name << " request uses unsupported flag bits (" << header->flags << ")";
        set_last_error(oss.str());
        return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
    }
    return YAMS_MOBILE_STATUS_OK;
}

enum class TelemetrySinkType { None, Console, Stderr, File };

struct MobileState;
Result<void> daemon_connect(MobileState& state);

template <typename T> std::shared_ptr<T> to_shared(std::unique_ptr<T>&& ptr) {
    return std::shared_ptr<T>(ptr.release());
}

thread_local std::string g_last_error;
thread_local std::string g_last_hash;

void set_last_error(const std::string& message) noexcept {
    try {
        g_last_error = message;
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

void set_last_error_nothrow(const char* message) noexcept {
    try {
        g_last_error = message ? message : "";
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

std::string iso_timestamp_now() {
    using clock = std::chrono::system_clock;
    auto now = clock::now();
    std::time_t t = clock::to_time_t(now);
#ifdef _WIN32
    std::tm tm{};
    gmtime_s(&tm, &t);
#else
    std::tm tm{};
    gmtime_r(&t, &tm);
#endif
    std::ostringstream oss;
    oss << std::put_time(&tm, "%FT%TZ");
    return oss.str();
}

nlohmann::json stats_map_to_json(const std::unordered_map<std::string, std::string>& stats) {
    nlohmann::json obj = nlohmann::json::object();
    for (const auto& [key, value] : stats) {
        obj[key] = value;
    }
    return obj;
}

bool is_truthy_string(std::string_view value) {
    return value == "1" || value == "true" || value == "yes";
}

nlohmann::json make_empty_corpus_stats_json() {
    nlohmann::json stats;
    stats["doc_count"] = 0;
    stats["embedding_count"] = 0;
    stats["embedding_coverage"] = 0.0;
    stats["symbol_count"] = 0;
    stats["tag_count"] = 0;
    stats["docs_with_tags"] = 0;
    stats["tag_coverage"] = 0.0;
    stats["path_depth_avg"] = 0.0;
    stats["path_depth_max"] = 0.0;
    stats["top_extensions"] = nlohmann::json::object();
    stats["classification"] = {
        {"has_embeddings", false}, {"has_kg", false},           {"has_tags", false},
        {"has_paths", false},      {"is_minimal", true},        {"is_small", true},
        {"is_large", false},       {"is_code_dominant", false}, {"is_prose_dominant", false},
        {"is_mixed", false},       {"is_scientific", false}};
    return stats;
}

nlohmann::json parse_corpus_stats_or_default(const std::string* serialized) {
    if (!serialized || serialized->empty()) {
        return make_empty_corpus_stats_json();
    }

    try {
        auto parsed = nlohmann::json::parse(*serialized);
        if (parsed.is_object()) {
            return parsed;
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }

    return make_empty_corpus_stats_json();
}

nlohmann::json build_corpus_status_json(uint64_t documents, uint64_t indexedDocuments,
                                        uint64_t storageBytes, uint64_t dedupBytes,
                                        uint64_t vectorIndexBytes, double compressionRatio,
                                        const nlohmann::json& corpusStats, bool corpusReady,
                                        bool indexReady, bool warmupRequested,
                                        std::string_view backendMode) {
    const auto classification =
        corpusStats.contains("classification") && corpusStats["classification"].is_object()
            ? corpusStats["classification"]
            : nlohmann::json::object();

    nlohmann::json j;
    j["statusType"] = "corpus";
    j["backendMode"] = backendMode;
    j["documents"] = documents;
    j["indexedDocuments"] = indexedDocuments;
    j["storageBytes"] = storageBytes;
    j["dedupBytes"] = dedupBytes;
    j["vectorIndexBytes"] = vectorIndexBytes;
    j["compressionRatio"] = compressionRatio;
    j["corpusReady"] = corpusReady;
    j["indexReady"] = indexReady;
    j["embeddingDocuments"] = corpusStats.value("embedding_count", 0);
    j["embeddingCoverage"] = corpusStats.value("embedding_coverage", 0.0);
    j["symbolCount"] = corpusStats.value("symbol_count", 0);
    j["supportsWarmup"] = false;
    j["warmupRequested"] = warmupRequested;
    j["warmupIgnored"] = warmupRequested;
    j["hasEmbeddings"] = classification.value("has_embeddings", false);
    j["hasKnowledgeGraph"] = classification.value("has_kg", false);
    j["hasTags"] = classification.value("has_tags", false);
    j["hasPaths"] = classification.value("has_paths", false);
    j["corpusStats"] = corpusStats;
    return j;
}

void emit_telemetry(MobileState& state, const nlohmann::json& payload);

nlohmann::json document_entry_to_json(const DocumentEntry& entry) {
    nlohmann::json j;
    j["name"] = entry.name;
    j["fileName"] = entry.fileName;
    j["hash"] = entry.hash;
    j["path"] = entry.path;
    j["extension"] = entry.extension;
    j["size"] = entry.size;
    j["mimeType"] = entry.mimeType;
    j["fileType"] = entry.fileType;
    j["created"] = entry.created;
    j["modified"] = entry.modified;
    j["indexed"] = entry.indexed;
    if (!entry.tags.empty())
        j["tags"] = entry.tags;
    if (!entry.metadata.empty())
        j["metadata"] = entry.metadata;
    if (entry.snippet)
        j["snippet"] = *entry.snippet;
    if (entry.changeType)
        j["changeType"] = *entry.changeType;
    if (entry.changeTime)
        j["changeTime"] = *entry.changeTime;
    if (entry.matchReason)
        j["matchReason"] = *entry.matchReason;
    if (entry.relevanceScore != 0.0)
        j["relevanceScore"] = entry.relevanceScore;
    return j;
}

nlohmann::json related_document_to_json(const RelatedDocument& rel) {
    nlohmann::json j;
    j["hash"] = rel.hash;
    j["path"] = rel.path;
    j["name"] = rel.name;
    if (rel.relationship)
        j["relationship"] = *rel.relationship;
    j["distance"] = rel.distance;
    j["relevanceScore"] = rel.relevanceScore;
    return j;
}

nlohmann::json retrieved_document_to_json(const RetrievedDocument& doc, bool includeExtractedText) {
    nlohmann::json j;
    j["hash"] = doc.hash;
    j["path"] = doc.path;
    j["name"] = doc.name;
    j["fileName"] = doc.fileName;
    j["mimeType"] = doc.mimeType;
    j["fileType"] = doc.fileType;
    j["size"] = doc.size;
    j["created"] = doc.created;
    j["modified"] = doc.modified;
    j["indexed"] = doc.indexed;
    if (!doc.metadata.empty())
        j["metadata"] = doc.metadata;
    if (!doc.tags.empty())
        j["tags"] = doc.tags;
    if (includeExtractedText && doc.extractedText)
        j["extractedText"] = *doc.extractedText;
    if (doc.content)
        j["contentLength"] = doc.content->size();
    j["isStreaming"] = doc.isStreaming;
    j["bytesTransferred"] = doc.bytesTransferred;
    return j;
}

nlohmann::json graph_node_metadata_to_json(const GraphNodeMetadata& node, int distance) {
    nlohmann::json result;
    result["nodeId"] = node.node.nodeId;
    result["nodeKey"] = node.node.nodeKey;
    result["label"] = node.node.label.value_or("");
    result["type"] = node.node.type.value_or("");
    result["documentHash"] = node.documentHash.value_or("");
    result["documentPath"] = node.documentPath.value_or("");
    result["snapshotId"] = node.snapshotId.value_or("");
    result["distance"] = distance;
    if (!node.metadata.empty()) {
        result["properties"] = node.metadata;
    }
    return result;
}

nlohmann::json graph_query_response_to_json(const GraphQueryResponse& response) {
    nlohmann::json root;
    root["totalNodesFound"] = response.totalNodesFound;
    root["totalEdgesTraversed"] = response.totalEdgesTraversed;
    root["truncated"] = response.truncated;
    root["maxDepthReached"] = response.maxDepthReached;
    root["queryTimeMs"] = response.queryTimeMs;
    root["kgAvailable"] = response.kgAvailable;
    if (response.warning.has_value()) {
        root["warning"] = response.warning.value();
    }

    root["originNode"] = graph_node_metadata_to_json(response.originNode, 0);

    nlohmann::json nodes = nlohmann::json::array();
    nlohmann::json edges = nlohmann::json::array();
    std::unordered_set<std::int64_t> seenEdgeIds;

    for (const auto& node : response.allConnectedNodes) {
        nodes.push_back(graph_node_metadata_to_json(node.nodeMetadata, node.distance));
        for (const auto& edge : node.connectingEdges) {
            if (!seenEdgeIds.insert(edge.edgeId).second) {
                continue;
            }
            nlohmann::json e;
            e["edgeId"] = edge.edgeId;
            e["srcNodeId"] = edge.srcNodeId;
            e["dstNodeId"] = edge.dstNodeId;
            e["relation"] = edge.relation;
            e["weight"] = edge.weight;
            if (edge.properties.has_value()) {
                e["properties"] = edge.properties.value();
            }
            edges.push_back(std::move(e));
        }
    }

    root["connectedNodes"] = std::move(nodes);
    root["edges"] = std::move(edges);
    return root;
}

nlohmann::json list_response_to_json(const ListDocumentsResponse& resp) {
    nlohmann::json root;
    root["count"] = static_cast<std::uint64_t>(resp.count);
    root["totalFound"] = static_cast<std::uint64_t>(resp.totalFound);
    root["hasMore"] = resp.hasMore;
    root["executionTimeMs"] = resp.executionTimeMs;
    if (!resp.queryInfo.empty())
        root["queryInfo"] = resp.queryInfo;
    if (!resp.appliedFormat.empty())
        root["format"] = resp.appliedFormat;
    if (resp.pattern)
        root["pattern"] = *resp.pattern;
    if (!resp.filteredByTags.empty())
        root["filteredByTags"] = resp.filteredByTags;

    nlohmann::json docs = nlohmann::json::array();
    for (const auto& entry : resp.documents)
        docs.push_back(document_entry_to_json(entry));
    root["documents"] = std::move(docs);

    if (!resp.paths.empty())
        root["paths"] = resp.paths;
    if (!resp.addedDocuments.empty()) {
        nlohmann::json added = nlohmann::json::array();
        for (const auto& entry : resp.addedDocuments)
            added.push_back(document_entry_to_json(entry));
        root["addedDocuments"] = std::move(added);
    }
    if (!resp.modifiedDocuments.empty()) {
        nlohmann::json modified = nlohmann::json::array();
        for (const auto& entry : resp.modifiedDocuments)
            modified.push_back(document_entry_to_json(entry));
        root["modifiedDocuments"] = std::move(modified);
    }
    if (!resp.deletedDocuments.empty()) {
        nlohmann::json deleted = nlohmann::json::array();
        for (const auto& entry : resp.deletedDocuments)
            deleted.push_back(document_entry_to_json(entry));
        root["deletedDocuments"] = std::move(deleted);
    }

    if (!resp.groupedResults.empty()) {
        nlohmann::json grouped = nlohmann::json::object();
        for (const auto& [key, docsVec] : resp.groupedResults) {
            nlohmann::json arr = nlohmann::json::array();
            for (const auto& entry : docsVec)
                arr.push_back(document_entry_to_json(entry));
            grouped[key] = std::move(arr);
        }
        root["groupedResults"] = std::move(grouped);
    }

    if (!resp.sortBy.empty())
        root["sortBy"] = resp.sortBy;
    if (!resp.sortOrder.empty())
        root["sortOrder"] = resp.sortOrder;

    return root;
}

nlohmann::json build_update_result_json(const std::string& hash, bool contentUpdated,
                                        bool metadataUpdated, bool tagsUpdated,
                                        std::size_t metadataUpdatesApplied, std::size_t tagsAdded,
                                        std::size_t tagsRemoved,
                                        std::optional<std::int64_t> documentId = std::nullopt,
                                        std::string backupHash = {}) {
    nlohmann::json root;
    root["success"] = contentUpdated || metadataUpdated || tagsUpdated;
    root["hash"] = hash;
    root["contentUpdated"] = contentUpdated;
    root["metadataUpdated"] = metadataUpdated;
    root["tagsUpdated"] = tagsUpdated;
    root["updatesApplied"] = static_cast<std::uint64_t>(metadataUpdatesApplied);
    root["tagsAdded"] = static_cast<std::uint64_t>(tagsAdded);
    root["tagsRemoved"] = static_cast<std::uint64_t>(tagsRemoved);
    if (documentId)
        root["documentId"] = *documentId;
    if (!backupHash.empty())
        root["backupHash"] = backupHash;
    return root;
}

nlohmann::json build_delete_result_json(bool dryRun, std::size_t count, nlohmann::json deleted,
                                        nlohmann::json errors) {
    nlohmann::json root;
    root["dryRun"] = dryRun;
    root["count"] = static_cast<std::uint64_t>(count);
    root["deleted"] = std::move(deleted);
    root["errors"] = std::move(errors);
    return root;
}

nlohmann::json daemon_search_response_to_json(const yams::daemon::SearchResponse& resp,
                                              const std::string& requestedType) {
    std::string effectiveType = requestedType;
    if (const auto it = resp.searchStats.find("effective_type");
        it != resp.searchStats.end() && !it->second.empty()) {
        effectiveType = it->second;
    }

    nlohmann::json root;
    root["total"] = static_cast<std::uint64_t>(resp.totalCount);
    root["type"] = effectiveType;
    root["executionTimeMs"] = resp.elapsed.count();
    root["usedHybrid"] = effectiveType == "hybrid";
    if (!resp.queryInfo.empty())
        root["queryInfo"] = resp.queryInfo;
    if (!resp.traceId.empty())
        root["traceId"] = resp.traceId;
    if (!resp.searchStats.empty())
        root["stats"] = resp.searchStats;

    nlohmann::json arr = nlohmann::json::array();
    for (const auto& item : resp.results) {
        nlohmann::json entry;
        entry["id"] = item.id;
        entry["hash"] = "";
        entry["title"] = item.title;
        entry["path"] = item.path;
        entry["fileName"] = std::filesystem::path(item.path).filename().string();
        entry["score"] = item.score;
        entry["mimeType"] = "";
        entry["fileType"] = "";
        entry["size"] = 0;
        entry["created"] = "";
        entry["modified"] = "";
        entry["indexed"] = false;
        if (!item.snippet.empty())
            entry["snippet"] = item.snippet;
        if (!item.metadata.empty())
            entry["metadata"] = item.metadata;
        arr.push_back(std::move(entry));
    }
    root["results"] = std::move(arr);
    return root;
}

nlohmann::json daemon_list_response_to_json(const yams::daemon::ListResponse& resp,
                                            const yams_mobile_list_request* request) {
    nlohmann::json root;
    root["count"] = static_cast<std::uint64_t>(resp.items.size());
    root["totalFound"] = resp.totalCount;
    root["hasMore"] = resp.items.size() < resp.totalCount;
    if (const auto it = resp.listStats.find("service_execution_time_ms");
        it != resp.listStats.end()) {
        try {
            root["executionTimeMs"] = std::stoll(it->second);
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
    }
    if (!resp.queryInfo.empty())
        root["queryInfo"] = resp.queryInfo;
    if (request != nullptr) {
        if (request->pattern && *request->pattern)
            root["pattern"] = request->pattern;
        if (request->tags != nullptr && request->tag_count > 0) {
            nlohmann::json tags = nlohmann::json::array();
            for (size_t i = 0; i < request->tag_count; ++i) {
                if (request->tags[i] != nullptr)
                    tags.push_back(request->tags[i]);
            }
            if (!tags.empty())
                root["filteredByTags"] = std::move(tags);
        }
    }

    nlohmann::json docs = nlohmann::json::array();
    nlohmann::json paths = nlohmann::json::array();
    for (const auto& item : resp.items) {
        nlohmann::json entry;
        entry["name"] = item.name;
        entry["fileName"] = item.fileName;
        entry["hash"] = item.hash;
        entry["path"] = item.path;
        entry["extension"] = item.extension;
        entry["size"] = item.size;
        entry["mimeType"] = item.mimeType;
        entry["fileType"] = item.fileType;
        entry["created"] = item.created;
        entry["modified"] = item.modified;
        entry["indexed"] = item.indexed;
        if (!item.tags.empty())
            entry["tags"] = item.tags;
        if (!item.metadata.empty())
            entry["metadata"] = item.metadata;
        if (!item.snippet.empty())
            entry["snippet"] = item.snippet;
        if (!item.changeType.empty())
            entry["changeType"] = item.changeType;
        if (item.changeTime != 0)
            entry["changeTime"] = item.changeTime;
        if (!item.matchReason.empty())
            entry["matchReason"] = item.matchReason;
        if (item.relevanceScore != 0.0)
            entry["relevanceScore"] = item.relevanceScore;
        docs.push_back(std::move(entry));
        if (!item.path.empty())
            paths.push_back(item.path);
    }
    root["documents"] = std::move(docs);

    if (request != nullptr && request->paths_only != 0 && !paths.empty())
        root["paths"] = std::move(paths);

    return root;
}

nlohmann::json retrieve_response_to_json(const RetrieveDocumentResponse& resp,
                                         bool includeExtractedText) {
    nlohmann::json root;
    root["totalFound"] = static_cast<std::uint64_t>(resp.totalFound);
    root["hasMore"] = resp.hasMore;
    root["graphEnabled"] = resp.graphEnabled;
    root["totalBytes"] = resp.totalBytes;
    if (resp.outputPath)
        root["outputPath"] = *resp.outputPath;

    if (resp.document)
        root["document"] = retrieved_document_to_json(*resp.document, includeExtractedText);

    if (!resp.documents.empty()) {
        nlohmann::json arr = nlohmann::json::array();
        for (const auto& doc : resp.documents)
            arr.push_back(retrieved_document_to_json(doc, includeExtractedText));
        root["documents"] = std::move(arr);
    }

    if (!resp.related.empty()) {
        nlohmann::json relArr = nlohmann::json::array();
        for (const auto& rel : resp.related)
            relArr.push_back(related_document_to_json(rel));
        root["related"] = std::move(relArr);
    }

    return root;
}

std::filesystem::path make_temp_directory() {
    auto created = yams::common::createTempDirectory("yams_mobile_");
    if (!created.empty()) {
        return created;
    }
    std::error_code ec;
    auto tempRoot = std::filesystem::temp_directory_path(ec);
    if (ec || tempRoot.empty() || !tempRoot.is_absolute()) {
        return {};
    }
    auto fallback = tempRoot / "yams_mobile_fallback";
    if (!yams::common::ensureDirectories(fallback, ec) || ec) {
        return {};
    }
    return fallback;
}

yams_mobile_status map_error_code(ErrorCode code) {
    switch (code) {
        case ErrorCode::Success:
            return YAMS_MOBILE_STATUS_OK;
        case ErrorCode::InvalidArgument:
        case ErrorCode::ValidationError:
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        case ErrorCode::NotInitialized:
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        case ErrorCode::Timeout:
            return YAMS_MOBILE_STATUS_TIMEOUT;
        case ErrorCode::NotFound:
            return YAMS_MOBILE_STATUS_NOT_FOUND;
        case ErrorCode::ResourceBusy:
        case ErrorCode::OperationInProgress:
        case ErrorCode::OperationCancelled:
        case ErrorCode::NotSupported:
        case ErrorCode::Unauthorized:
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        default:
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
    }
}

struct MobileContextConfig {
    std::filesystem::path working_directory;
    std::filesystem::path cache_directory;
    std::filesystem::path storage_directory;
    std::filesystem::path daemon_socket_path;
    uint32_t max_worker_threads = 0;
    uint32_t flags = 0;
    uint32_t backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;
    std::uint32_t api_version = kPackedVersion;
    TelemetrySinkType telemetry_sink = TelemetrySinkType::None;
    std::string telemetry_file_path;
};

struct MobileState;
void shutdown_state(MobileState& state) noexcept;

struct MobileState {
    MobileContextConfig config;
    std::unique_ptr<boost::asio::thread_pool> worker_pool;
    std::unique_ptr<Database> database;
    std::unique_ptr<ConnectionPool> connection_pool;
    std::shared_ptr<MetadataRepository> metadata_repo;
    std::shared_ptr<yams::api::IContentStore> content_store;
    std::shared_ptr<yams::vector::EmbeddingGenerator> embedding_generator;
    std::string search_engine_detail;
    AppContext app_context;
    std::shared_ptr<yams::app::services::IDocumentService> document_service;
    std::shared_ptr<yams::app::services::ISearchService> search_service;
    std::shared_ptr<yams::app::services::IGrepService> grep_service;
    std::shared_ptr<yams::app::services::IDownloadService> download_service;
    std::shared_ptr<yams::daemon::DaemonClient> daemon_client;
    std::mutex daemon_connect_mutex;
    std::unique_ptr<yams::mobile::sync::MobileSyncStore> sync_store;
    TelemetrySinkType telemetry_sink = TelemetrySinkType::None;
    std::ofstream telemetry_stream;
    std::mutex telemetry_mutex;

    ~MobileState() { shutdown_state(*this); }
};

struct OwnedStringViewRegistry {
    struct Entry {
        std::unique_ptr<char[]> buffer;
        const void* owner = nullptr;
    };

    std::mutex mutex;
    std::unordered_map<const char*, Entry> entries;

    yams_mobile_string_view allocate(const void* owner, const std::string& value) {
        auto buf = std::make_unique<char[]>(value.size() + 1);
        if (!value.empty()) {
            std::memcpy(buf.get(), value.data(), value.size());
        }
        buf[value.size()] = '\0';
        const char* ptr = buf.get();
        {
            std::lock_guard<std::mutex> lock(mutex);
            entries.emplace(ptr, Entry{std::move(buf), owner});
        }
        return yams_mobile_string_view{ptr, value.size()};
    }

    void release(const char* ptr) {
        if (!ptr) {
            return;
        }
        std::unique_ptr<char[]> to_free;
        {
            std::lock_guard<std::mutex> lock(mutex);
            auto it = entries.find(ptr);
            if (it != entries.end()) {
                to_free = std::move(it->second.buffer);
                entries.erase(it);
            }
        }
    }

    void releaseAllForOwner(const void* owner) {
        std::vector<std::unique_ptr<char[]>> to_free;
        {
            std::lock_guard<std::mutex> lock(mutex);
            for (auto it = entries.begin(); it != entries.end();) {
                if (it->second.owner == owner) {
                    to_free.push_back(std::move(it->second.buffer));
                    it = entries.erase(it);
                } else {
                    ++it;
                }
            }
        }
    }

    std::size_t countForOwner(const void* owner) {
        std::lock_guard<std::mutex> lock(mutex);
        std::size_t count = 0;
        for (const auto& [_, entry] : entries) {
            if (entry.owner == owner) {
                ++count;
            }
        }
        return count;
    }
};

OwnedStringViewRegistry& owned_string_views() {
    static OwnedStringViewRegistry registry;
    return registry;
}

void shutdown_state(MobileState& state) noexcept {
    // Close daemon connections while the worker pool that runs their handlers is alive.
    // Isolate each step so a throwing disconnect never skips joining worker threads or
    // releasing owned string views.
    if (state.daemon_client) {
        try {
            state.daemon_client->disconnect();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        try {
            state.daemon_client.reset();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
    }
    if (state.worker_pool) {
        try {
            state.worker_pool->join();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        try {
            state.worker_pool.reset();
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
    }
    try {
        owned_string_views().releaseAllForOwner(&state);
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
}

template <typename Req>
Result<yams::daemon::ResponseOfT<Req>> daemon_call(MobileState& state, Req req) {
    if (!state.daemon_client || !state.worker_pool) {
        return yams::Error{ErrorCode::NotInitialized, "daemon client not initialized"};
    }

    using Resp = yams::daemon::ResponseOfT<Req>;
    Req retryReq = req;
    auto promise = std::make_shared<std::promise<Result<Resp>>>();
    auto future = promise->get_future();
    auto client = state.daemon_client;

    boost::asio::co_spawn(
        state.worker_pool->get_executor(),
        [client, req = std::move(req), promise]() mutable -> boost::asio::awaitable<void> {
            try {
                auto result = co_await client->call<Req>(req);
                promise->set_value(std::move(result));
            } catch (...) { // NOLINT(bugprone-empty-catch)
                try {
                    promise->set_exception(std::current_exception());
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
            }
            co_return;
        },
        boost::asio::detached);

    auto result = future.get();
    if (result) {
        return result;
    }

    const auto& err = result.error();
    const bool shouldRetry = err.message.empty() || err.code == ErrorCode::InvalidState ||
                             err.code == ErrorCode::NetworkError ||
                             err.code == ErrorCode::Timeout || err.code == ErrorCode::InternalError;
    if (!shouldRetry) {
        return result;
    }

    auto reconnect = daemon_connect(state);
    if (!reconnect) {
        return result;
    }

    auto retryPromise = std::make_shared<std::promise<Result<Resp>>>();
    auto retryFuture = retryPromise->get_future();
    boost::asio::co_spawn(
        state.worker_pool->get_executor(),
        [client, req = std::move(retryReq),
         retryPromise]() mutable -> boost::asio::awaitable<void> {
            try {
                auto retryResult = co_await client->call<Req>(req);
                retryPromise->set_value(std::move(retryResult));
            } catch (...) { // NOLINT(bugprone-empty-catch)
                try {
                    retryPromise->set_exception(std::current_exception());
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
            }
            co_return;
        },
        boost::asio::detached);

    return retryFuture.get();
}

Result<void> daemon_connect(MobileState& state) {
    std::lock_guard<std::mutex> connectLock(state.daemon_connect_mutex);
    if (!state.daemon_client || !state.worker_pool) {
        return yams::Error{ErrorCode::NotInitialized, "daemon client not initialized"};
    }

    auto promise = std::make_shared<std::promise<Result<void>>>();
    auto future = promise->get_future();
    auto client = state.daemon_client;

    boost::asio::co_spawn(
        state.worker_pool->get_executor(),
        [client, promise]() mutable -> boost::asio::awaitable<void> {
            try {
                auto result = co_await client->connect();
                promise->set_value(std::move(result));
            } catch (...) { // NOLINT(bugprone-empty-catch)
                try {
                    promise->set_exception(std::current_exception());
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
            }
            co_return;
        },
        boost::asio::detached);

    return future.get();
}

void emit_telemetry(MobileState& state, const nlohmann::json& payload) {
    if (state.telemetry_sink == TelemetrySinkType::None)
        return;
    std::string line = safe_json_dump(payload);
    std::lock_guard<std::mutex> lock(state.telemetry_mutex);
    switch (state.telemetry_sink) {
        case TelemetrySinkType::Console:
            std::cout << line << '\n';
            break;
        case TelemetrySinkType::Stderr:
            std::cerr << line << '\n';
            break;
        case TelemetrySinkType::File:
            if (state.telemetry_stream.is_open()) {
                state.telemetry_stream << line << '\n';
                state.telemetry_stream.flush();
            }
            break;
        case TelemetrySinkType::None:
        default:
            break;
    }
}

} // namespace

struct yams_mobile_context_t {
    MobileState state;
};

struct yams_mobile_grep_result_t {
    yams::app::services::GrepResponse response;
    mutable std::once_flag json_once;
    mutable std::once_flag stats_once;
    mutable std::string json;
    mutable std::string stats_json;
    bool pre_serialized = false;
};

struct yams_mobile_search_result_t {
    yams::app::services::SearchResponse response;
    mutable std::once_flag json_once;
    mutable std::once_flag stats_once;
    mutable std::string json;
    mutable std::string stats_json;
    bool pre_serialized = false;
};

struct yams_mobile_metadata_result_t {
    std::string json;
};

struct yams_mobile_vector_status_result_t {
    std::string json;
};

struct yams_mobile_list_result_t {
    std::string json;
};

struct yams_mobile_document_get_result_t {
    std::string json;
    std::string content;
};

struct yams_mobile_update_result_t {
    std::string json;
};

struct yams_mobile_delete_result_t {
    std::string json;
};

struct yams_mobile_graph_query_result_t {
    std::string json;
};

YAMS_MOBILE_API yams_mobile_version_info yams_mobile_get_version(void) {
    return kVersion;
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_context_create(
    const yams_mobile_context_config* config, yams_mobile_context_t** out_context) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::context_create");
        if (out_context == nullptr) {
            set_last_error("out_context pointer is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        *out_context = nullptr;
        if (config == nullptr) {
            set_last_error("config pointer is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        if (auto status = validate_config_header(config); status != YAMS_MOBILE_STATUS_OK)
            return status;

        auto ctx = std::make_unique<yams_mobile_context_t>();

        // Paths
        ctx->state.config.working_directory =
            config->working_directory && *config->working_directory
                ? std::filesystem::path(config->working_directory)
                : make_temp_directory();
        if (ctx->state.config.working_directory.empty()) {
            set_last_error("failed to resolve or create temporary working directory");
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }
        ctx->state.config.cache_directory = config->cache_directory && *config->cache_directory
                                                ? std::filesystem::path(config->cache_directory)
                                                : (ctx->state.config.working_directory / "cache");
        ctx->state.config.storage_directory = ctx->state.config.working_directory / "storage";
        ctx->state.config.max_worker_threads = config->max_worker_threads;
        ctx->state.config.flags = config->flags;
        ctx->state.config.backend_mode = config->backend_mode;
        ctx->state.config.api_version = config->version != 0U ? config->version : kPackedVersion;
        if (config->daemon_socket_path && *config->daemon_socket_path) {
            ctx->state.config.daemon_socket_path =
                std::filesystem::path(config->daemon_socket_path);
        }

        if (config->telemetry_sink && *config->telemetry_sink) {
            std::string sink = config->telemetry_sink;
            auto lower = yams::common::asciiToLowerCopy(sink);
            if (lower == "console") {
                ctx->state.config.telemetry_sink = TelemetrySinkType::Console;
            } else if (lower == "stderr") {
                ctx->state.config.telemetry_sink = TelemetrySinkType::Stderr;
            } else if (lower == "noop" || lower == "none") {
                ctx->state.config.telemetry_sink = TelemetrySinkType::None;
            } else if (lower.rfind("file:", 0) == 0) {
                std::string path = sink.substr(5);
                if (path.empty()) {
                    set_last_error("telemetry sink file path is empty");
                    return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
                }
                ctx->state.config.telemetry_sink = TelemetrySinkType::File;
                ctx->state.config.telemetry_file_path = path;
            } else {
                set_last_error("unsupported telemetry sink");
                return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
            }
        }

        std::error_code ec;
        if (!yams::common::ensureDirectories(ctx->state.config.working_directory, ec)) {
            set_last_error("failed to create working directory: " + ec.message());
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }
        if (!yams::common::ensureDirectories(ctx->state.config.cache_directory, ec)) {
            set_last_error("failed to create cache directory: " + ec.message());
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }
        if (ctx->state.config.backend_mode == YAMS_MOBILE_BACKEND_EMBEDDED &&
            !yams::common::ensureDirectories(ctx->state.config.storage_directory, ec)) {
            set_last_error("failed to create storage directory: " + ec.message());
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }
        ctx->state.sync_store = std::make_unique<yams::mobile::sync::MobileSyncStore>(
            ctx->state.config.working_directory);

        // Thread pool / executor — cap mobile default to 2 workers to avoid
        // spawning 8+ idle stacks on high-core phones/foldables.
        auto threads = ctx->state.config.max_worker_threads;
        if (threads == 0) {
            const auto hw = std::max<uint32_t>(1, std::thread::hardware_concurrency());
            threads = std::min<uint32_t>(2, hw);
        }
        ctx->state.worker_pool = std::make_unique<boost::asio::thread_pool>(threads);

        if (ctx->state.config.backend_mode == YAMS_MOBILE_BACKEND_DAEMON) {
            yams::daemon::ClientConfig clientConfig;
            clientConfig.autoStart = false;
            clientConfig.executor = ctx->state.worker_pool->get_executor();
            // The default pool is process-wide and keyed by socket path, so it would keep
            // sockets bound to this context's worker_pool after the context is destroyed,
            // and a later context would reuse them. Keep every connection context-owned.
            clientConfig.singleUseConnections = true;
            if (!ctx->state.config.daemon_socket_path.empty()) {
                clientConfig.socketPath = ctx->state.config.daemon_socket_path;
            }

            ctx->state.daemon_client = std::make_shared<yams::daemon::DaemonClient>(clientConfig);
            auto connectRes = daemon_connect(ctx->state);
            if (!connectRes) {
                set_last_error(connectRes.error().message);
                return map_error_code(connectRes.error().code);
            }
        } else {
            // Metadata database
            auto db = std::make_unique<Database>();
            auto dbPath = ctx->state.config.working_directory / "yams_mobile.db";
            auto open = db->open(dbPath.string(), ConnectionMode::Create);
            if (!open) {
                set_last_error(open.error().message);
                return map_error_code(open.error().code);
            }

            // Mobile / low-storage SQLite tuning: keep WAL and page cache bounded.
            (void)db->execute("PRAGMA auto_vacuum = INCREMENTAL");
            (void)db->execute("PRAGMA journal_size_limit = 1048576");
            (void)db->execute("PRAGMA wal_autocheckpoint = 250");
            (void)db->execute("PRAGMA cache_size = -2000");

            ctx->state.database = std::move(db);
            ConnectionPoolConfig poolCfg;
            poolCfg.minConnections = 1;
            poolCfg.maxConnections = 2;
            poolCfg.idleTimeout = std::chrono::seconds{60};
            poolCfg.cacheSizeKb = 2000;
            poolCfg.walAutocheckpointPages = 250;
            poolCfg.journalSizeLimitBytes = 1048576;
            ctx->state.connection_pool = std::make_unique<ConnectionPool>(dbPath.string(), poolCfg);
            ctx->state.metadata_repo =
                std::make_shared<MetadataRepository>(*ctx->state.connection_pool);
            auto kgStoreRes =
                yams::metadata::makeSqliteKnowledgeGraphStore(*ctx->state.connection_pool);
            if (!kgStoreRes) {
                set_last_error(kgStoreRes.error().message);
                return map_error_code(kgStoreRes.error().code);
            }
            auto kgStore = to_shared(std::move(kgStoreRes.value()));
            ctx->state.metadata_repo->setKnowledgeGraphStore(kgStore);

            MigrationManager migrator(*ctx->state.database);
            auto initRes = migrator.initialize();
            if (!initRes) {
                set_last_error(initRes.error().message);
                return map_error_code(initRes.error().code);
            }
            migrator.registerMigrations(YamsMetadataMigrations::getAllMigrations());
            auto migrateRes = migrator.migrate();
            if (!migrateRes) {
                set_last_error(migrateRes.error().message);
                return map_error_code(migrateRes.error().code);
            }

            // Content store — enable Zstd level 5 + deduplication for mobile storage efficiency.
            const bool packedStorage =
                (ctx->state.config.flags & YAMS_MOBILE_FLAG_PACKED_STORAGE) != 0U;
            yams::api::ContentStoreBuilder builder;
            auto storeRes = builder.withStoragePath(ctx->state.config.storage_directory)
                                .withCompression(true)
                                .withCompressionType("zstd")
                                .withCompressionLevel(5)
                                .withDeduplication(true)
                                .withPackedStorage(packedStorage)
                                .build();
            if (!storeRes) {
                set_last_error(storeRes.error().message);
                return map_error_code(storeRes.error().code);
            }
            ctx->state.content_store = to_shared(std::move(storeRes.value()));

            // App context wiring
            ctx->state.app_context.store = ctx->state.content_store;
            ctx->state.app_context.metadataRepo = ctx->state.metadata_repo;
            if (ctx->state.sync_store) {
                ctx->state.sync_store->setStorage(ctx->state.content_store,
                                                  ctx->state.metadata_repo);
            }
            if (ctx->state.metadata_repo) {
                ctx->state.app_context.metadataInsertWriter =
                    std::make_shared<yams::metadata::MetadataInsertWriter>(
                        ctx->state.metadata_repo);
            }
            ctx->state.app_context.kgStore = std::move(kgStore);
            ctx->state.app_context.graphQueryService =
                yams::app::services::makeGraphQueryService(ctx->state.app_context);
            ctx->state.app_context.workerExecutor = ctx->state.worker_pool->get_executor();

            // Initialize in-process Simeon SIMD embeddings (model-free, 384-dim, zero ONNX).
            try {
                yams::vector::EmbeddingConfig embCfg;
                embCfg.backend = yams::vector::EmbeddingConfig::Backend::Simeon;
                embCfg.backend_is_resolved = true;
                embCfg.simeon_encoder_profile =
                    yams::vector::EmbeddingConfig::SimeonEncoderProfile::FixedHash384;
                embCfg.model_name = "simeon-v1-384";
                embCfg.embedding_dim = 384;
                embCfg.normalize_embeddings = true;
                auto embGen = std::make_shared<yams::vector::EmbeddingGenerator>(embCfg);
                if (embGen->initialize()) {
                    yams::vector::VectorDatabaseConfig vdbCfg;
                    vdbCfg.database_path =
                        (ctx->state.config.working_directory / "vectors.db").string();
                    vdbCfg.embedding_dim = embGen->getEmbeddingDimension();
                    vdbCfg.create_if_missing = true;
                    vdbCfg.search_engine = yams::vector::VectorSearchEngine::SimeonPqAdc;
                    vdbCfg.sqlite_cache_size_kb = 2000;
                    vdbCfg.sqlite_wal_autocheckpoint_pages = 250;
                    vdbCfg.sqlite_journal_size_limit_bytes = 1048576;
                    auto vdb = std::make_shared<yams::vector::VectorDatabase>(vdbCfg);
                    if (vdb->initialize()) {
                        ctx->state.embedding_generator = std::move(embGen);
                        ctx->state.app_context.vectorDatabase = std::move(vdb);
                    } else {
                        spdlog::warn("Mobile VectorDatabase initialization failed: {}",
                                     vdb->getLastError());
                    }
                } else {
                    spdlog::warn("Mobile Simeon EmbeddingGenerator initialization failed: {}",
                                 embGen->getLastError());
                }
            } catch (const std::exception& e) {
                spdlog::warn("Mobile Simeon embedding initialization error: {}", e.what());
            }

            // Build embedded SearchEngine with Simeon hybrid vector+lexical when available,
            // falling back cleanly to lexical/KG if vector initialization failed.
            try {
                yams::search::SearchEngineBuilder builder;
                builder.withMetadataRepo(ctx->state.metadata_repo)
                    .withKGStore(ctx->state.app_context.kgStore);
                const bool hasSimeonVectors = ctx->state.embedding_generator != nullptr &&
                                              ctx->state.app_context.vectorDatabase != nullptr;
                auto opts = yams::search::SearchEngineBuilder::BuildOptions::makeDefault();
                opts.autoTune = false;
                if (hasSimeonVectors) {
                    builder.withVectorDatabase(ctx->state.app_context.vectorDatabase)
                        .withEmbeddingGenerator(ctx->state.embedding_generator);
                    if (opts.config.vectorWeight <= 0.0f) {
                        opts.config.vectorWeight = 0.35f;
                    }
                    if (opts.config.semanticRescueSlots == 0) {
                        opts.config.semanticRescueSlots = 5;
                    }
                    opts.config.graphVectorWeight = 0.0f;
                    opts.config.entityVectorWeight = 0.0f;
                } else {
                    opts.config.vectorWeight = 0.0f;
                    opts.config.graphVectorWeight = 0.0f;
                    opts.config.entityVectorWeight = 0.0f;
                    opts.config.semanticRescueSlots = 0;
                }
                opts.config.conceptExtractionBackend =
                    yams::search::SearchEngineConfig::ConceptExtractionBackend::Fallback;
                auto engRes = builder.buildEmbedded(opts);
                if (engRes) {
                    ctx->state.app_context.searchEngine = engRes.value();
                    ctx->state.search_engine_detail =
                        hasSimeonVectors ? "hybrid ready (simeon-v1-384)"
                                         : "lexical hybrid ready; vector search disabled";
                } else {
                    ctx->state.app_context.searchRepairInProgress = true;
                    ctx->state.app_context.searchRepairDetails = engRes.error().message;
                    ctx->state.search_engine_detail = engRes.error().message;
                    spdlog::warn("Mobile SearchEngine initialization failed: {}",
                                 engRes.error().message);
                }
            } catch (const std::exception& e) {
                ctx->state.app_context.searchRepairInProgress = true;
                ctx->state.app_context.searchRepairDetails = e.what();
                ctx->state.search_engine_detail = e.what();
                spdlog::warn("Mobile SearchEngine initialization error: {}", e.what());
            }

            // Services
            ctx->state.document_service =
                yams::app::services::makeDocumentService(ctx->state.app_context);
            ctx->state.search_service =
                yams::app::services::makeSearchService(ctx->state.app_context);
            ctx->state.grep_service = yams::app::services::makeGrepService(ctx->state.app_context);
            // Keep downloaded objects under the directory the host gave us. The service default
            // ($YAMS_STORAGE, else ~/yams) would write outside an embedding app's data directory.
            yams::app::services::DownloadServiceOptions downloadOptions;
            downloadOptions.storageRoot = ctx->state.config.working_directory / "downloads";
            ctx->state.download_service =
                yams::app::services::makeDownloadService(ctx->state.app_context, downloadOptions);
        }

        ctx->state.telemetry_sink = ctx->state.config.telemetry_sink;
        if (ctx->state.telemetry_sink == TelemetrySinkType::File) {
            ctx->state.telemetry_stream.open(ctx->state.config.telemetry_file_path,
                                             std::ios::app | std::ios::out);
            if (!ctx->state.telemetry_stream.is_open()) {
                set_last_error("failed to open telemetry sink file");
                return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
            }
        }

        *out_context = ctx.release();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_context_destroy(yams_mobile_context_t* ctx) {
    ffi_guard_void([&]() {
        if (!ctx)
            return;
        shutdown_state(ctx->state);
        yams::mobile::pdf::closeCached();
        delete ctx;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_grep_execute(yams_mobile_context_t* ctx, const yams_mobile_grep_request* request,
                         yams_mobile_grep_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "grep");
            status != YAMS_MOBILE_STATUS_OK)
            return status;

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::GrepRequest dreq;
            dreq.pattern = request->pattern ? request->pattern : "";
            dreq.literalText = request->literal != 0;
            dreq.caseInsensitive = request->ignore_case != 0;
            dreq.wholeWord = request->word_boundary != 0;
            dreq.maxMatches = request->max_matches;

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            nlohmann::json root;
            root["totalMatches"] = resp.totalMatches;
            root["filesSearched"] = resp.filesSearched;
            root["regexMatches"] = resp.regexMatches;
            root["semanticMatches"] = resp.semanticMatches;
            root["executionTimeMs"] = resp.executionTimeMs;
            if (!resp.queryInfo.empty())
                root["queryInfo"] = resp.queryInfo;
            if (!resp.searchStats.empty())
                root["stats"] = resp.searchStats;

            // Group matches by file for consistent JSON format
            std::unordered_map<std::string, nlohmann::json> fileMap;
            for (const auto& m : resp.matches) {
                auto& entry = fileMap[m.file];
                if (!entry.contains("file")) {
                    entry["file"] = m.file;
                    entry["fileName"] = m.file;
                    entry["matchCount"] = 0;
                    entry["matches"] = nlohmann::json::array();
                }
                nlohmann::json mj;
                mj["lineNumber"] = m.lineNumber;
                mj["line"] = m.line;
                if (!m.contextBefore.empty())
                    mj["before"] = m.contextBefore;
                if (!m.contextAfter.empty())
                    mj["after"] = m.contextAfter;
                if (!m.matchType.empty())
                    mj["matchType"] = m.matchType;
                mj["confidence"] = m.confidence;
                entry["matches"].push_back(std::move(mj));
                entry["matchCount"] = entry["matches"].size();
            }
            nlohmann::json files = nlohmann::json::array();
            for (auto& [_, entry] : fileMap)
                files.push_back(std::move(entry));
            root["files"] = std::move(files);
            if (!resp.filesWith.empty())
                root["filesWith"] = resp.filesWith;
            if (!resp.filesWithout.empty())
                root["filesWithout"] = resp.filesWithout;
            if (!resp.pathsOnly.empty())
                root["pathsOnly"] = resp.pathsOnly;

            nlohmann::json statsJson;
            statsJson["executionTimeMs"] = resp.executionTimeMs;
            statsJson["totalMatches"] = resp.totalMatches;
            statsJson["filesSearched"] = resp.filesSearched;
            if (!resp.searchStats.empty())
                statsJson["stats"] = resp.searchStats;

            if (out_result) {
                auto wrapper = std::make_unique<yams_mobile_grep_result_t>();
                wrapper->json = safe_json_dump(root);
                wrapper->stats_json = safe_json_dump(statsJson);
                wrapper->pre_serialized = true;
                *out_result = wrapper.release();
            }

            nlohmann::json telemetry;
            telemetry["event"] = "grep";
            telemetry["timestamp"] = iso_timestamp_now();
            telemetry["executionTimeMs"] = resp.executionTimeMs;
            telemetry["totalMatches"] = resp.totalMatches;
            telemetry["filesSearched"] = resp.filesSearched;
            emit_telemetry(ctx->state, telemetry);

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.grep_service;
        if (!service) {
            set_last_error("grep service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        GrepRequest req;
        req.pattern = request->pattern ? request->pattern : "";
        req.literalText = request->literal != 0;
        req.ignoreCase = request->ignore_case != 0;
        req.word = request->word_boundary != 0;
        req.maxCount = request->max_matches;

        auto result = service->grep(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto response = std::move(result.value());

        nlohmann::json telemetry;
        telemetry["event"] = "grep";
        telemetry["timestamp"] = iso_timestamp_now();
        telemetry["executionTimeMs"] = response.executionTimeMs;
        telemetry["totalMatches"] = static_cast<std::int64_t>(response.totalMatches);
        telemetry["filesSearched"] = static_cast<std::int64_t>(response.filesSearched);
        telemetry["stats"] = stats_map_to_json(response.searchStats);

        if (out_result) {
            auto wrapper = std::make_unique<yams_mobile_grep_result_t>();
            wrapper->response = std::move(response);
            *out_result = wrapper.release();
        }

        emit_telemetry(ctx->state, telemetry);
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_grep_result_destroy(yams_mobile_grep_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_search_execute(yams_mobile_context_t* ctx, const yams_mobile_search_request* request,
                           yams_mobile_search_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "search");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if (!validate_array_count(request->tag_count, request->tags, "search.tags"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::SearchRequest dreq;
            dreq.query = request->query ? request->query : "";
            dreq.limit = request->limit;
            dreq.pathsOnly = request->paths_only != 0;
            dreq.searchType = request->semantic ? "semantic" : "hybrid";
            if (request->tags && request->tag_count > 0) {
                for (size_t i = 0; i < request->tag_count; ++i) {
                    if (request->tags[i])
                        dreq.tags.emplace_back(request->tags[i]);
                }
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            const std::string requestedType = request->semantic ? "semantic" : "hybrid";
            nlohmann::json root = daemon_search_response_to_json(resp, requestedType);

            nlohmann::json statsJson;
            statsJson["executionTimeMs"] = resp.elapsed.count();
            statsJson["total"] = static_cast<std::uint64_t>(resp.totalCount);
            statsJson["type"] = requestedType;
            statsJson["usedHybrid"] = requestedType == "hybrid";
            if (!resp.searchStats.empty())
                statsJson["stats"] = resp.searchStats;

            if (out_result) {
                auto wrapper = std::make_unique<yams_mobile_search_result_t>();
                wrapper->json = safe_json_dump(root);
                wrapper->stats_json = safe_json_dump(statsJson);
                wrapper->pre_serialized = true;
                *out_result = wrapper.release();
            }

            nlohmann::json telemetry;
            telemetry["event"] = "search";
            telemetry["timestamp"] = iso_timestamp_now();
            telemetry["executionTimeMs"] = resp.elapsed.count();
            telemetry["total"] = resp.totalCount;
            emit_telemetry(ctx->state, telemetry);

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.search_service;
        if (!service) {
            set_last_error("search service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        yams::app::services::SearchRequest req;
        req.query = request->query ? request->query : "";
        req.limit = request->limit;
        req.pathsOnly = request->paths_only != 0;
        req.type = request->semantic ? "semantic" : "hybrid";
        if (request->tags && request->tag_count > 0) {
            for (size_t i = 0; i < request->tag_count; ++i) {
                if (request->tags[i])
                    req.tags.emplace_back(request->tags[i]);
            }
        }

        auto promise = std::make_shared<std::promise<SearchResponseResult>>();
        auto future = promise->get_future();
        boost::asio::co_spawn(
            ctx->state.worker_pool->get_executor(),
            [svc = service, req, promise]() mutable -> boost::asio::awaitable<void> {
                try {
                    auto result = co_await svc->search(req);
                    promise->set_value(std::move(result));
                } catch (...) { // NOLINT(bugprone-empty-catch)
                    try {
                        promise->set_exception(std::current_exception());
                    } catch (...) { // NOLINT(bugprone-empty-catch)
                    }
                }
                co_return;
            },
            boost::asio::detached);

        auto result = future.get();
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto response = std::move(result.value());

        nlohmann::json telemetry;
        telemetry["event"] = "search";
        telemetry["timestamp"] = iso_timestamp_now();
        telemetry["executionTimeMs"] = response.executionTimeMs;
        telemetry["total"] = static_cast<std::int64_t>(response.total);
        telemetry["type"] = response.type;
        telemetry["stats"] = stats_map_to_json(response.searchStats);

        if (out_result) {
            auto wrapper = std::make_unique<yams_mobile_search_result_t>();
            wrapper->response = std::move(response);
            *out_result = wrapper.release();
        }

        emit_telemetry(ctx->state, telemetry);
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_search_result_destroy(yams_mobile_search_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

namespace {
// Defined with the other mobile extensions below.
Result<std::size_t> index_pdf_text(MobileState& state, const std::string& hash,
                                   const std::string& path_hint, bool force);
} // namespace

YAMS_MOBILE_API yams_mobile_status yams_mobile_store_document(
    yams_mobile_context_t* ctx, const yams_mobile_document_store_request* request,
    yams_mobile_string_view* out_hash) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::store_document");
        if (out_hash) {
            out_hash->data = nullptr;
            out_hash->length = 0;
        }
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "store_document");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if (!validate_array_count(request->tag_count, request->tags, "store_document.tags"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::AddDocumentRequest dreq;
            if (request->path)
                dreq.path = request->path;
            if (request->tags && request->tag_count > 0) {
                for (size_t i = 0; i < request->tag_count; ++i) {
                    if (request->tags[i])
                        dreq.tags.emplace_back(request->tags[i]);
                }
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            if (out_hash) {
                g_last_hash = result.value().hash;
                out_hash->data = g_last_hash.c_str();
                out_hash->length = g_last_hash.size();
            }
            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.document_service;
        if (!service) {
            set_last_error("document service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        StoreDocumentRequest req;
        if (request->path)
            req.path = request->path;
        if (request->tags && request->tag_count > 0) {
            for (size_t i = 0; i < request->tag_count; ++i) {
                if (request->tags[i])
                    req.tags.emplace_back(request->tags[i]);
            }
        }

        auto result = service->store(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        // Index a PDF's text so it is searchable and embeddable like a text file.
        // Best effort: a PDF that cannot be read is still stored.
        if (!result.value().hash.empty() && yams::mobile::pdf::available()) {
            try {
                auto indexed = index_pdf_text(ctx->state, result.value().hash, req.path, false);
                if (!indexed && indexed.error().code != ErrorCode::InvalidArgument)
                    spdlog::warn("PDF text indexing failed for {}: {}", result.value().hash,
                                 indexed.error().message);
            } catch (const std::exception& e) {
                spdlog::warn("PDF text indexing failed: {}", e.what());
            }
        }

        // Generate and persist on-device Simeon embedding for text documents.
        // Guarded so binary files or transient errors never fail document storage.
        if (ctx->state.embedding_generator && ctx->state.embedding_generator->isInitialized() &&
            ctx->state.app_context.vectorDatabase &&
            ctx->state.app_context.vectorDatabase->isInitialized() &&
            !result.value().hash.empty()) {
            try {
                const std::string& docHash = result.value().hash;
                std::string text;
                if (ctx->state.metadata_repo) {
                    if (auto docRes = ctx->state.metadata_repo->getDocumentByHash(docHash);
                        docRes && docRes.value().has_value()) {
                        if (auto contentRes =
                                ctx->state.metadata_repo->getContent(docRes.value()->id);
                            contentRes && contentRes.value().has_value()) {
                            text = contentRes.value()->contentText;
                        }
                    }
                }
                if (text.empty() && !req.path.empty()) {
                    std::ifstream in(req.path, std::ios::binary);
                    if (in.is_open()) {
                        constexpr size_t kMaxEmbedBytes = 16384;
                        text.resize(kMaxEmbedBytes);
                        in.read(text.data(), static_cast<std::streamsize>(kMaxEmbedBytes));
                        text.resize(static_cast<size_t>(in.gcount()));
                        const size_t probeLen = std::min<size_t>(text.size(), 1024);
                        if (text.find('\0', 0) < probeLen) {
                            text.clear(); // Skip binary files
                        }
                    }
                }
                if (text.size() > 16384) {
                    text.resize(16384);
                }
                const bool hasNonSpace = std::any_of(
                    text.begin(), text.end(), [](unsigned char c) { return !std::isspace(c); });
                if (hasNonSpace) {
                    auto embedding = ctx->state.embedding_generator->generateEmbedding(text);
                    if (embedding.size() ==
                        ctx->state.embedding_generator->getEmbeddingDimension()) {
                        yams::vector::VectorRecord rec;
                        rec.chunk_id = yams::vector::utils::generateChunkId(docHash, 0);
                        rec.document_hash = docHash;
                        rec.embedding = std::move(embedding);
                        rec.content = text.substr(0, std::min<size_t>(text.size(), 1024));
                        rec.start_offset = 0;
                        rec.end_offset = text.size();
                        rec.model_id = ctx->state.embedding_generator->getConfig().model_name;
                        rec.model_version =
                            ctx->state.embedding_generator->getConfig().model_version;
                        rec.embedding_dim = rec.embedding.size();
                        rec.level = yams::vector::EmbeddingLevel::DOCUMENT;
                        rec.created_at = std::chrono::system_clock::now();
                        rec.embedded_at = rec.created_at;
                        (void)ctx->state.app_context.vectorDatabase->insertVector(rec);
                    }
                }
            } catch (const std::exception& e) {
                spdlog::debug("Mobile Simeon embedding skipped: {}", e.what());
            }
        }

        if (out_hash) {
            g_last_hash = result.value().hash;
            out_hash->data = g_last_hash.c_str();
            out_hash->length = g_last_hash.size();
        }
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_remove_document(yams_mobile_context_t* ctx,
                                                               const char* document_hash) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::remove_document");
        if (!ctx || !document_hash || *document_hash == '\0') {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::DeleteRequest dreq;
            dreq.hash = document_hash;

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            if (result.value().failureCount > 0) {
                std::string errMsg = "delete failed";
                if (!result.value().results.empty() && !result.value().results[0].error.empty())
                    errMsg = result.value().results[0].error;
                set_last_error(errMsg);
                if (result.value().successCount == 0 &&
                    (result.value().results.empty() ||
                     errMsg.find("not found") != std::string::npos ||
                     errMsg.find("Not found") != std::string::npos)) {
                    return YAMS_MOBILE_STATUS_NOT_FOUND;
                }
                return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
            }

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto repo = ctx->state.metadata_repo;
        auto store = ctx->state.content_store;
        if (!repo || !store) {
            set_last_error("context not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        auto doc = repo->getDocumentByHash(document_hash);
        if (!doc) {
            set_last_error(doc.error().message);
            return map_error_code(doc.error().code);
        }
        if (!doc.value().has_value()) {
            set_last_error("document not found");
            return YAMS_MOBILE_STATUS_NOT_FOUND;
        }

        auto info = *doc.value();
        auto removeContent = store->remove(info.sha256Hash);
        if (!removeContent) {
            set_last_error(removeContent.error().message);
            return map_error_code(removeContent.error().code);
        }

        auto deleteMeta = repo->deleteDocument(info.id);
        if (!deleteMeta) {
            set_last_error(deleteMeta.error().message);
            return map_error_code(deleteMeta.error().code);
        }
        if (ctx->state.app_context.vectorDatabase &&
            ctx->state.app_context.vectorDatabase->isInitialized()) {
            (void)ctx->state.app_context.vectorDatabase->deleteVectorsByDocument(info.sha256Hash);
        }

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_download(yams_mobile_context_t* ctx,
                                                        const yams_mobile_download_request* request,
                                                        yams_mobile_string_view* out_hash) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::download");
        if (out_hash) {
            out_hash->data = nullptr;
            out_hash->length = 0;
        }
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "download");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if (!request->url || *request->url == '\0') {
            set_last_error("download url is required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!validate_array_count(request->tag_count, request->tags, "download.tags"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        if (request->metadata_count > kMaxRequestArrayCount) {
            set_last_error("download.metadata_count exceeds maximum allowed count");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (request->metadata_count > 0 && (!request->metadata_keys || !request->metadata_values)) {
            set_last_error("metadata keys and values are required when metadata_count > 0");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::DownloadRequest dreq;
            dreq.url = request->url;
            if (request->tags && request->tag_count > 0) {
                dreq.tags.reserve(request->tag_count);
                for (size_t i = 0; i < request->tag_count; ++i) {
                    if (request->tags[i])
                        dreq.tags.emplace_back(request->tags[i]);
                }
            }
            for (size_t i = 0; i < request->metadata_count; ++i) {
                const char* key = request->metadata_keys[i];
                const char* value = request->metadata_values[i];
                if (!key || *key == '\0')
                    continue;
                dreq.metadata[std::string(key)] = value ? std::string(value) : std::string();
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            if (!result.value().success) {
                set_last_error(result.value().error.empty() ? "download failed"
                                                            : result.value().error);
                return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
            }

            if (out_hash) {
                g_last_hash = result.value().hash;
                out_hash->data = g_last_hash.c_str();
                out_hash->length = g_last_hash.size();
            }

            nlohmann::json telemetry;
            telemetry["event"] = "download";
            telemetry["timestamp"] = iso_timestamp_now();
            telemetry["url"] = result.value().url;
            telemetry["hash"] = result.value().hash;
            telemetry["success"] = result.value().success;
            telemetry["sizeBytes"] = result.value().size;
            emit_telemetry(ctx->state, telemetry);

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.download_service;
        if (!service) {
            set_last_error("download service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        DownloadServiceRequest req;
        req.url = request->url;
        if (request->timeout_ms > 0) {
            req.timeout = std::chrono::milliseconds(request->timeout_ms);
        }
        req.overwrite = request->overwrite != 0 ? yams::downloader::OverwritePolicy::Always
                                                : yams::downloader::OverwritePolicy::Never;

        if (request->tags && request->tag_count > 0) {
            req.tags.reserve(request->tag_count);
            for (size_t i = 0; i < request->tag_count; ++i) {
                if (request->tags[i])
                    req.tags.emplace_back(request->tags[i]);
            }
        }

        for (size_t i = 0; i < request->metadata_count; ++i) {
            const char* key = request->metadata_keys[i];
            const char* value = request->metadata_values[i];
            if (!key || *key == '\0')
                continue;
            req.metadata[std::string(key)] = value ? std::string(value) : std::string();
        }

        auto result = service->download(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        if (out_hash) {
            g_last_hash = result.value().hash;
            out_hash->data = g_last_hash.c_str();
            out_hash->length = g_last_hash.size();
        }

        nlohmann::json telemetry;
        telemetry["event"] = "download";
        telemetry["timestamp"] = iso_timestamp_now();
        telemetry["url"] = result.value().url;
        telemetry["hash"] = result.value().hash;
        telemetry["success"] = result.value().success;
        telemetry["sizeBytes"] = result.value().sizeBytes;
        emit_telemetry(ctx->state, telemetry);

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_update_document(yams_mobile_context_t* ctx, const yams_mobile_update_request* request,
                            yams_mobile_update_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "update_document");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if ((!request->hash || *request->hash == '\0') &&
            (!request->name || *request->name == '\0')) {
            set_last_error("hash or name is required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!validate_array_count(request->add_tag_count, request->add_tags,
                                  "update_document.add_tags"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        if (!validate_array_count(request->remove_tag_count, request->remove_tags,
                                  "update_document.remove_tags"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        if (request->metadata_count > kMaxRequestArrayCount) {
            set_last_error("update_document.metadata_count exceeds maximum allowed count");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (request->metadata_count > 0 && (!request->metadata_keys || !request->metadata_values)) {
            set_last_error("metadata keys and values are required when metadata_count > 0");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode
        if (ctx->state.daemon_client) {
            yams::daemon::UpdateDocumentRequest dreq;
            if (request->hash)
                dreq.hash = request->hash;
            if (request->name)
                dreq.name = request->name;
            if (request->add_tags && request->add_tag_count > 0) {
                dreq.addTags.reserve(request->add_tag_count);
                for (size_t i = 0; i < request->add_tag_count; ++i) {
                    if (request->add_tags[i])
                        dreq.addTags.emplace_back(request->add_tags[i]);
                }
            }
            if (request->remove_tags && request->remove_tag_count > 0) {
                dreq.removeTags.reserve(request->remove_tag_count);
                for (size_t i = 0; i < request->remove_tag_count; ++i) {
                    if (request->remove_tags[i])
                        dreq.removeTags.emplace_back(request->remove_tags[i]);
                }
            }
            for (size_t i = 0; i < request->metadata_count; ++i) {
                const char* key = request->metadata_keys[i];
                const char* value = request->metadata_values[i];
                if (!key || *key == '\0')
                    continue;
                dreq.metadata[std::string(key)] = value ? std::string(value) : std::string();
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            auto wrapper = std::make_unique<yams_mobile_update_result_t>();
            wrapper->json = safe_json_dump(build_update_result_json(
                resp.hash, resp.contentUpdated, resp.metadataUpdated, resp.tagsUpdated,
                static_cast<std::size_t>(resp.updatesApplied),
                static_cast<std::size_t>(resp.tagsAdded),
                static_cast<std::size_t>(resp.tagsRemoved)));
            if (out_result)
                *out_result = wrapper.release();

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.document_service;
        if (!service) {
            set_last_error("document service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        UpdateMetadataRequest req;
        if (request->hash)
            req.hash = request->hash;
        if (request->name)
            req.name = request->name;

        if (request->add_tags && request->add_tag_count > 0) {
            req.addTags.reserve(request->add_tag_count);
            for (size_t i = 0; i < request->add_tag_count; ++i) {
                if (request->add_tags[i])
                    req.addTags.emplace_back(request->add_tags[i]);
            }
        }

        if (request->remove_tags && request->remove_tag_count > 0) {
            req.removeTags.reserve(request->remove_tag_count);
            for (size_t i = 0; i < request->remove_tag_count; ++i) {
                if (request->remove_tags[i])
                    req.removeTags.emplace_back(request->remove_tags[i]);
            }
        }

        for (size_t i = 0; i < request->metadata_count; ++i) {
            const char* key = request->metadata_keys[i];
            const char* value = request->metadata_values[i];
            if (!key || *key == '\0')
                continue;
            req.keyValues[std::string(key)] = value ? std::string(value) : std::string();
        }

        auto result = service->updateMetadata(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto wrapper = std::make_unique<yams_mobile_update_result_t>();
        wrapper->json = safe_json_dump(build_update_result_json(
            result.value().hash, result.value().contentUpdated, result.value().updatesApplied > 0,
            (result.value().tagsAdded > 0) || (result.value().tagsRemoved > 0),
            result.value().updatesApplied, result.value().tagsAdded, result.value().tagsRemoved,
            result.value().documentId, result.value().backupHash));

        if (out_result)
            *out_result = wrapper.release();

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_update_result_destroy(yams_mobile_update_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_update_result_json(const yams_mobile_update_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_delete_by_name(yams_mobile_context_t* ctx, const yams_mobile_delete_request* request,
                           yams_mobile_delete_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "delete_by_name");
            status != YAMS_MOBILE_STATUS_OK)
            return status;

        // Daemon mode - uses DeleteRequest with name/hash/pattern
        if (ctx->state.daemon_client) {
            yams::daemon::DeleteRequest dreq;
            if (request->hash)
                dreq.hash = request->hash;
            if (request->name)
                dreq.name = request->name;
            if (request->pattern)
                dreq.pattern = request->pattern;
            dreq.dryRun = request->dry_run != 0;

            if (dreq.hash.empty() && dreq.name.empty() && dreq.pattern.empty()) {
                set_last_error("hash, name, or pattern is required");
                return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                if (result.error().code == ErrorCode::NotFound) {
                    auto wrapper = std::make_unique<yams_mobile_delete_result_t>();
                    wrapper->json = safe_json_dump(
                        build_delete_result_json(request->dry_run != 0, 0U, nlohmann::json::array(),
                                                 nlohmann::json::array()));
                    if (out_result)
                        *out_result = wrapper.release();
                    set_last_error("");
                    return YAMS_MOBILE_STATUS_OK;
                }
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            auto wrapper = std::make_unique<yams_mobile_delete_result_t>();
            nlohmann::json deleted = nlohmann::json::array();
            nlohmann::json errors = nlohmann::json::array();
            for (const auto& entry : resp.results) {
                nlohmann::json item;
                item["name"] = entry.name;
                item["hash"] = entry.hash;
                item["deleted"] = entry.success;
                if (!entry.error.empty())
                    item["error"] = entry.error;
                if (entry.success)
                    deleted.push_back(std::move(item));
                else
                    errors.push_back(std::move(item));
            }
            wrapper->json = safe_json_dump(build_delete_result_json(
                resp.dryRun, resp.successCount, std::move(deleted), std::move(errors)));
            if (out_result)
                *out_result = wrapper.release();

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.document_service;
        if (!service) {
            set_last_error("document service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        DeleteByNameRequest req;
        if (request->hash)
            req.hash = request->hash;
        if (request->name)
            req.name = request->name;
        if (request->pattern)
            req.pattern = request->pattern;
        req.dryRun = request->dry_run != 0;

        if (req.hash.empty() && req.name.empty() && req.pattern.empty()) {
            set_last_error("hash, name, or pattern is required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        auto result = service->deleteByName(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto wrapper = std::make_unique<yams_mobile_delete_result_t>();
        nlohmann::json j;
        j["dryRun"] = result.value().dryRun;
        j["count"] = static_cast<std::uint64_t>(result.value().count);

        nlohmann::json deleted = nlohmann::json::array();
        for (const auto& entry : result.value().deleted) {
            if (!result.value().dryRun && entry.deleted && !entry.hash.empty() &&
                ctx->state.app_context.vectorDatabase &&
                ctx->state.app_context.vectorDatabase->isInitialized()) {
                (void)ctx->state.app_context.vectorDatabase->deleteVectorsByDocument(entry.hash);
            }
            nlohmann::json item;
            item["name"] = entry.name;
            item["hash"] = entry.hash;
            item["deleted"] = entry.deleted;
            if (entry.error)
                item["error"] = *entry.error;
            deleted.push_back(std::move(item));
        }
        j["deleted"] = std::move(deleted);

        nlohmann::json errors = nlohmann::json::array();
        for (const auto& entry : result.value().errors) {
            nlohmann::json item;
            item["name"] = entry.name;
            item["hash"] = entry.hash;
            item["deleted"] = entry.deleted;
            if (entry.error)
                item["error"] = *entry.error;
            errors.push_back(std::move(item));
        }
        j["errors"] = std::move(errors);

        wrapper->json = safe_json_dump(j);
        if (out_result)
            *out_result = wrapper.release();

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_delete_result_destroy(yams_mobile_delete_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_delete_result_json(const yams_mobile_delete_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_graph_query(yams_mobile_context_t* ctx, const yams_mobile_graph_query_request* request,
                        yams_mobile_graph_query_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request) {
            set_last_error("invalid arguments");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "graph_query");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if (!validate_array_count(request->relation_filter_count, request->relation_filters,
                                  "graph_query.relation_filters"))
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;

        nlohmann::json root;
        if (ctx->state.daemon_client) {
            yams::daemon::GraphQueryRequest req;
            if (request->document_hash)
                req.documentHash = request->document_hash;
            if (request->document_name)
                req.documentName = request->document_name;
            if (request->snapshot_id)
                req.snapshotId = request->snapshot_id;
            req.nodeId = request->node_id;
            req.maxDepth = request->max_depth > 0 ? request->max_depth : 1;
            req.maxResults = request->max_results > 0 ? request->max_results : 200;
            req.offset = request->offset;
            req.limit = request->limit > 0 ? request->limit : 100;
            req.reverseTraversal = request->reverse_traversal != 0;
            req.includeEdgeProperties = request->include_edge_properties != 0;
            req.includeNodeProperties = request->include_node_properties != 0;

            if (request->relation_filters && request->relation_filter_count > 0) {
                req.relationFilters.reserve(request->relation_filter_count);
                for (size_t i = 0; i < request->relation_filter_count; ++i) {
                    if (request->relation_filters[i])
                        req.relationFilters.emplace_back(request->relation_filters[i]);
                }
            }

            auto result = daemon_call(ctx->state, std::move(req));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            root["totalNodesFound"] = result.value().totalNodesFound;
            root["totalEdgesTraversed"] = result.value().totalEdgesTraversed;
            root["truncated"] = result.value().truncated;
            root["maxDepthReached"] = result.value().maxDepthReached;
            root["queryTimeMs"] = result.value().queryTimeMs;
            root["kgAvailable"] = result.value().kgAvailable;
            if (!result.value().warning.empty())
                root["warning"] = result.value().warning;

            nlohmann::json origin;
            origin["nodeId"] = result.value().originNode.nodeId;
            origin["nodeKey"] = result.value().originNode.nodeKey;
            origin["label"] = result.value().originNode.label;
            origin["type"] = result.value().originNode.type;
            origin["documentHash"] = result.value().originNode.documentHash;
            origin["documentPath"] = result.value().originNode.documentPath;
            origin["snapshotId"] = result.value().originNode.snapshotId;
            origin["distance"] = result.value().originNode.distance;
            if (!result.value().originNode.properties.empty())
                origin["properties"] = result.value().originNode.properties;
            root["originNode"] = std::move(origin);

            nlohmann::json nodes = nlohmann::json::array();
            for (const auto& node : result.value().connectedNodes) {
                nlohmann::json n;
                n["nodeId"] = node.nodeId;
                n["nodeKey"] = node.nodeKey;
                n["label"] = node.label;
                n["type"] = node.type;
                n["documentHash"] = node.documentHash;
                n["documentPath"] = node.documentPath;
                n["snapshotId"] = node.snapshotId;
                n["distance"] = node.distance;
                if (!node.properties.empty())
                    n["properties"] = node.properties;
                nodes.push_back(std::move(n));
            }
            root["connectedNodes"] = std::move(nodes);

            nlohmann::json edges = nlohmann::json::array();
            for (const auto& edge : result.value().edges) {
                nlohmann::json e;
                e["edgeId"] = edge.edgeId;
                e["srcNodeId"] = edge.srcNodeId;
                e["dstNodeId"] = edge.dstNodeId;
                e["relation"] = edge.relation;
                e["weight"] = edge.weight;
                if (!edge.properties.empty())
                    e["properties"] = edge.properties;
                edges.push_back(std::move(e));
            }
            root["edges"] = std::move(edges);

            if (!result.value().nodeTypeCounts.empty()) {
                nlohmann::json counts = nlohmann::json::array();
                for (const auto& [type, count] : result.value().nodeTypeCounts) {
                    counts.push_back({{"type", type}, {"count", count}});
                }
                root["nodeTypeCounts"] = std::move(counts);
            }

            if (!result.value().relationTypeCounts.empty()) {
                nlohmann::json counts = nlohmann::json::array();
                for (const auto& [relation, count] : result.value().relationTypeCounts) {
                    counts.push_back({{"relation", relation}, {"count", count}});
                }
                root["relationTypeCounts"] = std::move(counts);
            }
        } else {
            auto graphService = ctx->state.app_context.graphQueryService;
            if (!graphService) {
                set_last_error("graph query service not initialized");
                return YAMS_MOBILE_STATUS_UNAVAILABLE;
            }

            GraphQueryRequest req;
            if (request->document_hash && *request->document_hash)
                req.documentHash = std::string(request->document_hash);
            if (request->document_name && *request->document_name)
                req.documentName = std::string(request->document_name);
            if (request->snapshot_id && *request->snapshot_id)
                req.snapshotId = std::string(request->snapshot_id);
            if (request->node_id > 0)
                req.nodeId = static_cast<std::int64_t>(request->node_id);
            req.maxDepth = request->max_depth > 0 ? request->max_depth : 1;
            req.maxResults = request->max_results > 0 ? request->max_results : 200;
            req.offset = request->offset;
            req.limit = request->limit > 0 ? request->limit : 100;
            req.reverseTraversal = request->reverse_traversal != 0;
            req.includeEdgeProperties = request->include_edge_properties != 0;
            req.includeNodeProperties = request->include_node_properties != 0;
            req.hydrateFully = true;

            if (request->relation_filters && request->relation_filter_count > 0) {
                req.relationNames.reserve(request->relation_filter_count);
                for (size_t i = 0; i < request->relation_filter_count; ++i) {
                    if (request->relation_filters[i] && *request->relation_filters[i]) {
                        req.relationNames.emplace_back(request->relation_filters[i]);
                    }
                }
            }

            auto result = graphService->query(req);
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }
            root = graph_query_response_to_json(result.value());
        }

        auto wrapper = std::make_unique<yams_mobile_graph_query_result_t>();
        wrapper->json = safe_json_dump(root);
        if (out_result)
            *out_result = wrapper.release();

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void
yams_mobile_graph_query_result_destroy(yams_mobile_graph_query_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_graph_query_result_json(const yams_mobile_graph_query_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_get_metadata(yams_mobile_context_t* ctx, const yams_mobile_metadata_request* request,
                         yams_mobile_metadata_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx) {
            set_last_error("context is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode — use GetRequest with metadataOnly or ListRequest for pattern
        if (ctx->state.daemon_client) {
            if (request) {
                if (auto status = validate_request_header(&request->header, "get_metadata");
                    status != YAMS_MOBILE_STATUS_OK)
                    return status;
            }

            if (request && request->document_hash && *request->document_hash) {
                // Single document by hash
                yams::daemon::GetRequest dreq;
                dreq.hash = request->document_hash;
                dreq.metadataOnly = true;

                auto result = daemon_call(ctx->state, std::move(dreq));
                if (!result) {
                    set_last_error(result.error().message);
                    return map_error_code(result.error().code);
                }

                auto& resp = result.value();
                nlohmann::json root = nlohmann::json::array();
                if (!resp.hash.empty()) {
                    nlohmann::json entry;
                    entry["id"] = 0;
                    entry["path"] = resp.path;
                    entry["name"] = resp.name;
                    entry["hash"] = resp.hash;
                    entry["size"] = resp.size;
                    entry["mime"] = resp.mimeType;
                    if (!resp.metadata.empty())
                        entry["metadata"] = resp.metadata;
                    root.push_back(std::move(entry));
                }

                if (out_result) {
                    auto res = std::make_unique<yams_mobile_metadata_result_t>();
                    res->json = safe_json_dump(root);
                    *out_result = res.release();
                }
                set_last_error("");
                return YAMS_MOBILE_STATUS_OK;
            } else {
                // Pattern-based listing
                yams::daemon::ListRequest dreq;
                dreq.showMetadata = true;
                dreq.showTags = true;
                dreq.limit = 1000;
                if (request && request->path && *request->path)
                    dreq.namePattern = request->path;

                auto result = daemon_call(ctx->state, std::move(dreq));
                if (!result) {
                    set_last_error(result.error().message);
                    return map_error_code(result.error().code);
                }

                auto& resp = result.value();
                nlohmann::json root = nlohmann::json::array();
                for (const auto& item : resp.items) {
                    nlohmann::json entry;
                    entry["id"] = 0;
                    entry["path"] = item.path;
                    entry["name"] = item.name;
                    entry["hash"] = item.hash;
                    entry["size"] = item.size;
                    entry["mime"] = item.mimeType;
                    if (!item.tags.empty())
                        entry["tags"] = item.tags;
                    if (!item.metadata.empty())
                        entry["metadata"] = item.metadata;
                    root.push_back(std::move(entry));
                }

                if (out_result) {
                    auto res = std::make_unique<yams_mobile_metadata_result_t>();
                    res->json = safe_json_dump(root);
                    *out_result = res.release();
                }
                set_last_error("");
                return YAMS_MOBILE_STATUS_OK;
            }
        }

        // Embedded mode
        auto repo = ctx->state.metadata_repo;
        if (!repo) {
            set_last_error("metadata repository not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        if (request) {
            if (auto status = validate_request_header(&request->header, "get_metadata");
                status != YAMS_MOBILE_STATUS_OK)
                return status;
        }

        std::vector<yams::metadata::DocumentInfo> docs;
        if (request && request->document_hash && *request->document_hash) {
            auto doc = repo->getDocumentByHash(request->document_hash);
            if (!doc) {
                set_last_error(doc.error().message);
                return map_error_code(doc.error().code);
            }
            if (doc.value().has_value())
                docs.push_back(*doc.value());
        } else {
            std::string pattern = "%";
            if (request && request->path && *request->path)
                pattern = request->path;
            auto list = queryDocumentsByPattern(*repo, pattern);
            if (!list) {
                set_last_error(list.error().message);
                return map_error_code(list.error().code);
            }
            docs = std::move(list.value());
        }

        nlohmann::json root = nlohmann::json::array();
        for (const auto& doc : docs) {
            nlohmann::json entry;
            entry["id"] = doc.id;
            entry["path"] = doc.filePath;
            entry["name"] = doc.fileName;
            entry["hash"] = doc.sha256Hash;
            entry["size"] = doc.fileSize;
            entry["mime"] = doc.mimeType;
            entry["contentExtracted"] = doc.contentExtracted;
            entry["extractionStatus"] = static_cast<int>(doc.extractionStatus);

            auto tags = repo->getDocumentTags(doc.id);
            if (tags)
                entry["tags"] = tags.value();

            auto meta = repo->getAllMetadata(doc.id);
            if (meta) {
                nlohmann::json metaJson = nlohmann::json::object();
                for (const auto& [k, v] : meta.value()) {
                    metaJson[k] = v.asString();
                }
                entry["metadata"] = std::move(metaJson);
            }

            root.push_back(std::move(entry));
        }

        if (out_result) {
            auto res = std::make_unique<yams_mobile_metadata_result_t>();
            res->json = safe_json_dump(root);
            *out_result = res.release();
        }
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_metadata_result_destroy(yams_mobile_metadata_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_get_vector_status(
    yams_mobile_context_t* ctx, const yams_mobile_vector_status_request* request,
    yams_mobile_vector_status_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::get_vector_status");
        if (out_result)
            *out_result = nullptr;
        if (!ctx) {
            set_last_error("context is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode — use GetStatsRequest
        if (ctx->state.daemon_client) {
            if (request) {
                if (auto status = validate_request_header(&request->header, "get_vector_status");
                    status != YAMS_MOBILE_STATUS_OK)
                    return status;
            }

            yams::daemon::GetStatsRequest dreq;
            dreq.detailed = true;
            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            const bool warmupRequested = request && request->warmup != 0;
            const auto corpusStatsIt = resp.additionalStats.find("corpus_stats");
            const auto corpusStats = parse_corpus_stats_or_default(
                corpusStatsIt != resp.additionalStats.end() ? &corpusStatsIt->second : nullptr);
            const auto effectiveDocuments = static_cast<uint64_t>(
                std::max<uint64_t>(static_cast<uint64_t>(resp.totalDocuments),
                                   static_cast<uint64_t>(std::max<std::int64_t>(
                                       corpusStats.value("doc_count", 0), 0))));
            const auto effectiveIndexedDocuments = static_cast<uint64_t>(std::max<uint64_t>(
                static_cast<uint64_t>(resp.indexedDocuments), effectiveDocuments));
            const bool notReady =
                is_truthy_string(resp.additionalStats.contains("not_ready")
                                     ? std::string_view(resp.additionalStats.at("not_ready"))
                                     : std::string_view{});
            const bool indexReady = !notReady && (effectiveDocuments == 0 ||
                                                  effectiveIndexedDocuments >= effectiveDocuments);
            std::uint64_t dedupBytes = 0;
            if (std::isfinite(resp.compressionRatio) && resp.compressionRatio > 0.0) {
                const double scaled = static_cast<double>(resp.totalSize) * resp.compressionRatio;
                if (std::isfinite(scaled) && scaled >= 0.0) {
                    constexpr double kMaxU64 =
                        static_cast<double>(std::numeric_limits<std::uint64_t>::max());
                    dedupBytes = scaled >= kMaxU64 ? std::numeric_limits<std::uint64_t>::max()
                                                   : static_cast<std::uint64_t>(scaled);
                }
            }
            nlohmann::json j = build_corpus_status_json(
                effectiveDocuments, effectiveIndexedDocuments,
                static_cast<uint64_t>(resp.totalSize), dedupBytes,
                static_cast<uint64_t>(resp.vectorIndexSize), resp.compressionRatio, corpusStats,
                !notReady, indexReady, warmupRequested, "daemon");

            if (out_result) {
                auto res = std::make_unique<yams_mobile_vector_status_result_t>();
                res->json = safe_json_dump(j);
                *out_result = res.release();
            }
            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto repo = ctx->state.metadata_repo;
        auto store = ctx->state.content_store;
        if (!repo || !store) {
            set_last_error("context not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        if (request) {
            if (auto status = validate_request_header(&request->header, "get_vector_status");
                status != YAMS_MOBILE_STATUS_OK)
                return status;
        }

        std::uint64_t docCount = 0;
        nlohmann::json corpusStats = make_empty_corpus_stats_json();
        if (auto corpusStatsRes = repo->getCorpusStats(); corpusStatsRes) {
            corpusStats = corpusStatsRes.value().toJson();
            docCount = static_cast<std::uint64_t>(corpusStatsRes.value().docCount);
        } else if (auto countRes = repo->getDocumentCount(); countRes) {
            docCount = static_cast<std::uint64_t>(countRes.value());
            corpusStats["doc_count"] = docCount;
        }

        auto stats = store->getStats();
        const bool warmupRequested = request && request->warmup != 0;
        std::uint64_t vectorCount = 0;
        std::uint64_t vectorIndexBytes = 0;
        if (ctx->state.app_context.vectorDatabase &&
            ctx->state.app_context.vectorDatabase->isInitialized()) {
            vectorCount =
                static_cast<std::uint64_t>(ctx->state.app_context.vectorDatabase->getVectorCount());
            std::error_code fsEc;
            const auto vdbPath = ctx->state.config.working_directory / "vectors.db";
            if (std::filesystem::exists(vdbPath, fsEc) && !fsEc) {
                const auto sz = std::filesystem::file_size(vdbPath, fsEc);
                if (!fsEc) {
                    vectorIndexBytes = static_cast<std::uint64_t>(sz);
                }
            }
        }
        if (vectorCount > 0) {
            corpusStats["embedding_count"] = vectorCount;
            corpusStats["embedding_coverage"] =
                docCount > 0 ? std::min(1.0, static_cast<double>(vectorCount) /
                                                 static_cast<double>(docCount))
                             : 0.0;
            if (!corpusStats.contains("classification") ||
                !corpusStats["classification"].is_object()) {
                corpusStats["classification"] = nlohmann::json::object();
            }
            corpusStats["classification"]["has_embeddings"] = true;
        }

        nlohmann::json j = build_corpus_status_json(
            docCount, docCount, stats.totalBytes, stats.deduplicatedBytes, vectorIndexBytes, 0.0,
            corpusStats, true, true, warmupRequested, "embedded");
        const bool searchReady = ctx->state.app_context.searchEngine != nullptr;
        const bool generatorReady = ctx->state.embedding_generator != nullptr &&
                                    ctx->state.embedding_generator->isInitialized();
        const bool hasEmbeddings = vectorCount > 0 || j.value("hasEmbeddings", false);
        j["vectorCount"] = vectorCount;
        if (generatorReady) {
            j["embeddingModel"] = ctx->state.embedding_generator->getConfig().model_name;
            j["embeddingDim"] = ctx->state.embedding_generator->getEmbeddingDimension();
        }
        j["searchEngineReady"] = searchReady;
        j["hybridAvailable"] = searchReady;
        j["semanticAvailable"] = searchReady && hasEmbeddings && generatorReady &&
                                 ctx->state.app_context.vectorDatabase != nullptr;
        j["searchEngineDetail"] = ctx->state.search_engine_detail;
        j["readiness"] = {
            {"corpus", true},
            {"index", true},
            {"search_engine", searchReady},
            {"hybrid_search", searchReady},
            {"semantic_search", j["semanticAvailable"]},
            {"embeddings", hasEmbeddings},
        };

        if (out_result) {
            auto res = std::make_unique<yams_mobile_vector_status_result_t>();
            res->json = safe_json_dump(j);
            *out_result = res.release();
        }

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void
yams_mobile_vector_status_result_destroy(yams_mobile_vector_status_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_documents(yams_mobile_context_t* ctx, const yams_mobile_list_request* request,
                           yams_mobile_list_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        if (out_result)
            *out_result = nullptr;
        if (!ctx) {
            set_last_error("context is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (request &&
            !validate_array_count(request->tag_count, request->tags, "list_documents.tags")) {
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        constexpr uint32_t kMaxListInt = static_cast<uint32_t>(std::numeric_limits<int>::max());

        // Daemon mode
        if (ctx->state.daemon_client) {
            if (request) {
                if (auto status = validate_request_header(&request->header, "list_documents");
                    status != YAMS_MOBILE_STATUS_OK)
                    return status;
            }

            yams::daemon::ListRequest dreq;
            dreq.limit = 100;
            dreq.offset = 0;
            if (request) {
                if (request->pattern && *request->pattern)
                    dreq.namePattern = request->pattern;
                if (request->limit > 0)
                    dreq.limit = static_cast<int>(std::min<uint32_t>(request->limit, kMaxListInt));
                if (request->offset > 0)
                    dreq.offset =
                        static_cast<int>(std::min<uint32_t>(request->offset, kMaxListInt));
                dreq.pathsOnly = request->paths_only != 0;
                dreq.matchAllTags = request->match_all_tags != 0;
                if (request->tags && request->tag_count > 0) {
                    for (size_t i = 0; i < request->tag_count; ++i) {
                        if (request->tags[i])
                            dreq.tags.emplace_back(request->tags[i]);
                    }
                }
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            auto wrapper = std::make_unique<yams_mobile_list_result_t>();
            wrapper->json = safe_json_dump(daemon_list_response_to_json(resp, request));
            if (out_result)
                *out_result = wrapper.release();

            nlohmann::json telemetry;
            telemetry["event"] = "list";
            telemetry["timestamp"] = iso_timestamp_now();
            telemetry["count"] = resp.items.size();
            telemetry["totalFound"] = resp.totalCount;
            emit_telemetry(ctx->state, telemetry);

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.document_service;
        if (!service) {
            set_last_error("document service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        ListDocumentsRequest req;
        req.limit = 100;
        req.offset = 0;
        req.pathsOnly = false;
        req.matchAllTags = false;

        if (request) {
            if (auto status = validate_request_header(&request->header, "list_documents");
                status != YAMS_MOBILE_STATUS_OK)
                return status;
            if (request->pattern && *request->pattern)
                req.pattern = request->pattern;
            if (request->limit > 0)
                req.limit = static_cast<int>(std::min<uint32_t>(request->limit, kMaxListInt));
            if (request->offset > 0)
                req.offset = static_cast<int>(std::min<uint32_t>(request->offset, kMaxListInt));
            req.pathsOnly = request->paths_only != 0;
            req.matchAllTags = request->match_all_tags != 0;
            if (request->tags && request->tag_count > 0) {
                req.tags.reserve(request->tag_count);
                for (size_t i = 0; i < request->tag_count; ++i) {
                    if (request->tags[i])
                        req.tags.emplace_back(request->tags[i]);
                }
            }
        }

        auto result = service->list(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto wrapper = std::make_unique<yams_mobile_list_result_t>();
        wrapper->json = safe_json_dump(list_response_to_json(result.value()));

        if (out_result)
            *out_result = wrapper.release();

        nlohmann::json telemetry;
        telemetry["event"] = "list";
        telemetry["timestamp"] = iso_timestamp_now();
        telemetry["count"] = static_cast<std::uint64_t>(result.value().count);
        telemetry["totalFound"] = static_cast<std::uint64_t>(result.value().totalFound);
        emit_telemetry(ctx->state, telemetry);

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_list_result_destroy(yams_mobile_list_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_get_document(
    yams_mobile_context_t* ctx, const yams_mobile_document_get_request* request,
    yams_mobile_document_get_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::get_document");
        if (out_result)
            *out_result = nullptr;
        if (!ctx) {
            set_last_error("context is null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        // Daemon mode
        if (ctx->state.daemon_client) {
            if (request) {
                if (auto status = validate_request_header(&request->header, "get_document");
                    status != YAMS_MOBILE_STATUS_OK)
                    return status;
            }

            yams::daemon::GetRequest dreq;
            if (request) {
                if (request->document_hash && *request->document_hash)
                    dreq.hash = request->document_hash;
                else if (request->name && *request->name) {
                    dreq.name = request->name;
                    dreq.byName = true;
                }
                dreq.metadataOnly = request->metadata_only != 0;
                dreq.includeContent = request->include_content != 0 && !dreq.metadataOnly;
                dreq.raw = request->raw != 0;
                dreq.extract = request->include_extracted_text != 0 && !dreq.raw;
                dreq.latest = request->latest != 0;
                dreq.oldest = request->oldest != 0;
                if (request->max_bytes > 0)
                    dreq.maxBytes = request->max_bytes;
                if (dreq.metadataOnly) {
                    dreq.includeContent = false;
                    dreq.raw = false;
                }
            }

            auto result = daemon_call(ctx->state, std::move(dreq));
            if (!result) {
                set_last_error(result.error().message);
                return map_error_code(result.error().code);
            }

            auto& resp = result.value();
            nlohmann::json root;
            root["totalFound"] = 1;
            root["hasMore"] = false;
            root["graphEnabled"] = resp.graphEnabled;
            root["totalBytes"] = resp.totalBytes;
            if (resp.outputWritten)
                root["outputWritten"] = true;

            nlohmann::json doc;
            doc["hash"] = resp.hash;
            doc["path"] = resp.path;
            doc["name"] = resp.name;
            doc["fileName"] = resp.fileName;
            doc["mimeType"] = resp.mimeType;
            doc["fileType"] = resp.fileType;
            doc["size"] = resp.size;
            doc["created"] = resp.created;
            doc["modified"] = resp.modified;
            doc["indexed"] = resp.indexed;
            if (!resp.metadata.empty())
                doc["metadata"] = resp.metadata;
            root["document"] = std::move(doc);

            if (!resp.related.empty()) {
                nlohmann::json relArr = nlohmann::json::array();
                for (const auto& rel : resp.related) {
                    nlohmann::json r;
                    r["hash"] = rel.hash;
                    r["path"] = rel.path;
                    r["name"] = rel.name;
                    r["distance"] = rel.distance;
                    r["relevanceScore"] = rel.relevanceScore;
                    relArr.push_back(std::move(r));
                }
                root["related"] = std::move(relArr);
            }

            auto wrapper = std::make_unique<yams_mobile_document_get_result_t>();
            wrapper->json = safe_json_dump(root);
            if (resp.hasContent && !resp.content.empty())
                wrapper->content = resp.content;
            if (out_result)
                *out_result = wrapper.release();

            nlohmann::json telemetry;
            telemetry["event"] = "get";
            telemetry["timestamp"] = iso_timestamp_now();
            telemetry["hasDocument"] = !resp.hash.empty();
            emit_telemetry(ctx->state, telemetry);

            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        // Embedded mode
        auto service = ctx->state.document_service;
        if (!service) {
            set_last_error("document service not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        RetrieveDocumentRequest req;
        req.includeContent = false;
        req.raw = false;
        req.extract = true;
        req.metadataOnly = false;

        if (request) {
            if (auto status = validate_request_header(&request->header, "get_document");
                status != YAMS_MOBILE_STATUS_OK)
                return status;
            if (request->document_hash && *request->document_hash)
                req.hash = request->document_hash;
            else if (request->name && *request->name)
                req.name = request->name;

            req.metadataOnly = request->metadata_only != 0;
            req.includeContent = request->include_content != 0 && !req.metadataOnly;
            req.raw = request->raw != 0;
            req.extract = request->include_extracted_text != 0 && !req.raw;
            req.latest = request->latest != 0;
            req.oldest = request->oldest != 0;
            if (request->max_bytes > 0)
                req.maxBytes = request->max_bytes;
            if (req.metadataOnly)
                req.includeContent = false;
        }

        auto result = service->retrieve(req);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }

        auto response = std::move(result.value());
        auto wrapper = std::make_unique<yams_mobile_document_get_result_t>();

        const bool includeExtractedText = request ? (request->include_extracted_text != 0) : true;
        wrapper->json = safe_json_dump(retrieve_response_to_json(response, includeExtractedText));

        if (response.document && req.includeContent && response.document->content) {
            wrapper->content = *response.document->content;
        }

        if (out_result)
            *out_result = wrapper.release();

        nlohmann::json telemetry;
        telemetry["event"] = "get";
        telemetry["timestamp"] = iso_timestamp_now();
        telemetry["hasDocument"] = response.document.has_value();
        telemetry["documents"] = static_cast<std::uint64_t>(response.documents.size());
        emit_telemetry(ctx->state, telemetry);

        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void
yams_mobile_document_get_result_destroy(yams_mobile_document_get_result_t* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_metadata_result_json(const yams_mobile_metadata_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_vector_status_result_json(const yams_mobile_vector_status_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_grep_result_stats_json(const yams_mobile_grep_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        if (!result->pre_serialized) {
            std::call_once(result->stats_once, [&]() {
                nlohmann::json j;
                j["executionTimeMs"] = result->response.executionTimeMs;
                j["totalMatches"] = result->response.totalMatches;
                j["filesSearched"] = result->response.filesSearched;
                j["stats"] = result->response.searchStats;
                result->stats_json = safe_json_dump(j);
            });
        }
        return {result->stats_json.c_str(), result->stats_json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_search_result_stats_json(const yams_mobile_search_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        if (!result->pre_serialized) {
            std::call_once(result->stats_once, [&]() {
                nlohmann::json j;
                j["executionTimeMs"] = result->response.executionTimeMs;
                j["total"] = result->response.total;
                j["type"] = result->response.type;
                j["usedHybrid"] = result->response.usedHybrid;
                j["stats"] = result->response.searchStats;
                result->stats_json = safe_json_dump(j);
            });
        }
        return {result->stats_json.c_str(), result->stats_json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_search_result_json(const yams_mobile_search_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        if (!result->pre_serialized) {
            std::call_once(result->json_once, [&]() {
                nlohmann::json root;
                root["total"] = result->response.total;
                root["type"] = result->response.type;
                root["executionTimeMs"] = result->response.executionTimeMs;
                root["usedHybrid"] = result->response.usedHybrid;
                if (!result->response.detectedHashQuery.empty())
                    root["detectedHashQuery"] = result->response.detectedHashQuery;
                if (!result->response.appliedFormat.empty())
                    root["appliedFormat"] = result->response.appliedFormat;
                if (!result->response.queryInfo.empty())
                    root["queryInfo"] = result->response.queryInfo;

                nlohmann::json arr = nlohmann::json::array();
                for (const auto& item : result->response.results) {
                    nlohmann::json entry;
                    entry["id"] = item.id;
                    entry["hash"] = item.hash;
                    entry["title"] = item.title;
                    entry["path"] = item.path;
                    entry["fileName"] = item.fileName;
                    entry["score"] = item.score;
                    if (!item.snippet.empty())
                        entry["snippet"] = item.snippet;
                    entry["mimeType"] = item.mimeType;
                    entry["fileType"] = item.fileType;
                    entry["size"] = item.size;
                    entry["created"] = item.created;
                    entry["modified"] = item.modified;
                    entry["indexed"] = item.indexed;
                    if (!item.tags.empty())
                        entry["tags"] = item.tags;
                    if (!item.metadata.empty())
                        entry["metadata"] = item.metadata;
                    if (item.vectorScore)
                        entry["vectorScore"] = *item.vectorScore;
                    if (item.keywordScore)
                        entry["keywordScore"] = *item.keywordScore;
                    if (item.kgEntityScore)
                        entry["kgEntityScore"] = *item.kgEntityScore;
                    if (item.structuralScore)
                        entry["structuralScore"] = *item.structuralScore;
                    if (item.matchReason)
                        entry["matchReason"] = *item.matchReason;
                    if (item.searchMethod)
                        entry["searchMethod"] = *item.searchMethod;

                    if (!item.matches.empty()) {
                        nlohmann::json matches = nlohmann::json::array();
                        for (const auto& m : item.matches) {
                            nlohmann::json mJson;
                            mJson["lineNumber"] = static_cast<std::uint64_t>(m.lineNumber);
                            mJson["line"] = m.line;
                            mJson["columnStart"] = static_cast<std::uint64_t>(m.columnStart);
                            mJson["columnEnd"] = static_cast<std::uint64_t>(m.columnEnd);
                            if (!m.beforeLines.empty())
                                mJson["beforeLines"] = m.beforeLines;
                            if (!m.afterLines.empty())
                                mJson["afterLines"] = m.afterLines;
                            matches.push_back(std::move(mJson));
                        }
                        entry["matches"] = std::move(matches);
                    }

                    arr.push_back(std::move(entry));
                }
                root["results"] = std::move(arr);

                if (!result->response.paths.empty())
                    root["paths"] = result->response.paths;
                if (!result->response.searchStats.empty())
                    root["stats"] = result->response.searchStats;

                result->json = safe_json_dump(root);
            });
        }
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_grep_result_json(const yams_mobile_grep_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        if (!result->pre_serialized) {
            std::call_once(result->json_once, [&]() {
                nlohmann::json root;
                root["totalMatches"] = static_cast<std::uint64_t>(result->response.totalMatches);
                root["filesSearched"] = static_cast<std::uint64_t>(result->response.filesSearched);
                root["regexMatches"] = static_cast<std::uint64_t>(result->response.regexMatches);
                root["semanticMatches"] =
                    static_cast<std::uint64_t>(result->response.semanticMatches);
                root["executionTimeMs"] = result->response.executionTimeMs;
                if (!result->response.queryInfo.empty())
                    root["queryInfo"] = result->response.queryInfo;
                if (!result->response.searchStats.empty())
                    root["stats"] = result->response.searchStats;

                nlohmann::json files = nlohmann::json::array();
                for (const auto& fr : result->response.results) {
                    nlohmann::json entry;
                    entry["file"] = fr.file;
                    entry["fileName"] = fr.fileName;
                    entry["matchCount"] = static_cast<std::uint64_t>(fr.matchCount);
                    entry["mimeType"] = fr.mimeType;
                    entry["fileType"] = fr.fileType;
                    entry["size"] = fr.size;
                    if (!fr.tags.empty())
                        entry["tags"] = fr.tags;
                    if (!fr.metadata.empty())
                        entry["metadata"] = fr.metadata;
                    if (!fr.searchMethod.empty())
                        entry["searchMethod"] = fr.searchMethod;
                    entry["wasSemanticSearch"] = fr.wasSemanticSearch;

                    if (!fr.matches.empty()) {
                        nlohmann::json matches = nlohmann::json::array();
                        for (const auto& match : fr.matches) {
                            nlohmann::json mJson;
                            mJson["lineNumber"] = static_cast<std::uint64_t>(match.lineNumber);
                            mJson["line"] = match.line;
                            mJson["columnStart"] = static_cast<std::uint64_t>(match.columnStart);
                            mJson["columnEnd"] = static_cast<std::uint64_t>(match.columnEnd);
                            if (!match.before.empty())
                                mJson["before"] = match.before;
                            if (!match.after.empty())
                                mJson["after"] = match.after;
                            if (!match.matchText.empty())
                                mJson["match"] = match.matchText;
                            if (!match.matchType.empty())
                                mJson["matchType"] = match.matchType;
                            mJson["confidence"] = match.confidence;
                            matches.push_back(std::move(mJson));
                        }
                        entry["matches"] = std::move(matches);
                    }

                    files.push_back(std::move(entry));
                }
                root["files"] = std::move(files);

                if (!result->response.filesWith.empty())
                    root["filesWith"] = result->response.filesWith;
                if (!result->response.filesWithout.empty())
                    root["filesWithout"] = result->response.filesWithout;
                if (!result->response.pathsOnly.empty())
                    root["pathsOnly"] = result->response.pathsOnly;
                root["format"] = result->response.format;

                result->json = safe_json_dump(root);
            });
        }
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_list_result_json(const yams_mobile_list_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_document_get_result_json(const yams_mobile_document_get_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result)
            return {nullptr, 0};
        return {result->json.c_str(), result->json.size()};
    });
}

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_document_get_result_content(const yams_mobile_document_get_result_t* result) {
    return ffi_guard_view([&]() -> yams_mobile_string_view {
        if (!result || result->content.empty())
            return {nullptr, 0};
        return {result->content.c_str(), result->content.size()};
    });
}

YAMS_MOBILE_API const char* yams_mobile_last_error_message(void) {
    return g_last_error.c_str();
}

// --- Mobile extensions: repair, diff, cat, restore, model, doctor ---

namespace {

// Fetch a document's stored bytes through the document service. Content comes
// back uncompressed because the request leaves acceptCompressed unset.
Result<std::string> retrieve_document_bytes(yams::app::services::IDocumentService& service,
                                            const char* hash) {
    RetrieveDocumentRequest req;
    req.hash = hash;
    req.includeContent = true;
    req.raw = true;
    req.extract = false;
    auto result = service.retrieve(req);
    if (!result)
        return result.error();
    auto& response = result.value();
    if (!response.document || !response.document->content)
        return yams::Error{ErrorCode::NotFound, "document content not found"};
    return std::move(*response.document->content);
}

// PDF text indexed for search; persist_content_and_index caps what it stores.
constexpr std::size_t kMaxPdfIndexTextBytes = std::size_t{16} * 1024 * 1024;

bool is_pdf_document(const yams::metadata::DocumentInfo& doc) {
    std::string ext = doc.fileExtension;
    if (!ext.empty() && ext.front() == '.')
        ext.erase(0, 1);
    return doc.mimeType == "application/pdf" || yams::common::asciiToLowerCopy(ext) == "pdf";
}

yams_mobile_status pdf_status(const yams::Error& e) {
    switch (e.code) {
        case ErrorCode::NotSupported:
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        case ErrorCode::FileNotFound:
        case ErrorCode::NotFound:
            return YAMS_MOBILE_STATUS_NOT_FOUND;
        case ErrorCode::InvalidArgument:
        case ErrorCode::InvalidData:
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        default:
            return map_error_code(e.code);
    }
}

bool has_text(const std::string& s) {
    return std::any_of(s.begin(), s.end(),
                       [](unsigned char c) { return !std::isspace(c) && c != '\f'; });
}

// Extracts a stored PDF's text and indexes it. Reads `path_hint` when it
// holds the same file (the store request's source), else the stored bytes.
// Returns the indexed text length; 0 when the PDF has no text layer.
Result<std::size_t> index_pdf_text(MobileState& state, const std::string& hash,
                                   const std::string& path_hint, bool force) {
    if (!yams::mobile::pdf::available())
        return yams::Error{ErrorCode::NotSupported, "PDF text needs a build with zpdf"};
    auto repo = state.metadata_repo;
    if (!repo || !state.document_service)
        return yams::Error{ErrorCode::NotInitialized, "metadata repository not initialized"};
    auto docRes = repo->getDocumentByHash(hash);
    if (!docRes)
        return docRes.error();
    if (!docRes.value().has_value())
        return yams::Error{ErrorCode::NotFound, "document not found"};
    const auto doc = *docRes.value();
    if (!is_pdf_document(doc))
        return yams::Error{ErrorCode::InvalidArgument, "document is not a PDF"};
    if (!force) {
        if (auto content = repo->getContent(doc.id);
            content && content.value().has_value() && has_text(content.value()->contentText))
            return content.value()->contentText.size();
    }
    if (doc.fileSize > 0 && static_cast<std::uint64_t>(doc.fileSize) > kMaxPdfFileBytes)
        return yams::Error{ErrorCode::InvalidArgument, "PDF exceeds maximum supported size"};
    std::string bytes;
    std::error_code ec;
    if (!path_hint.empty() && doc.fileSize > 0 &&
        static_cast<std::uint64_t>(doc.fileSize) <= kMaxPdfFileBytes &&
        static_cast<std::uint64_t>(doc.fileSize) <= std::numeric_limits<std::size_t>::max()) {
        const auto diskSize = std::filesystem::file_size(path_hint, ec);
        if (!ec && diskSize == static_cast<std::uintmax_t>(doc.fileSize)) {
            std::ifstream in(path_hint, std::ios::binary);
            if (in) {
                bytes.resize(static_cast<std::size_t>(doc.fileSize));
                if (!in.read(bytes.data(), static_cast<std::streamsize>(bytes.size())) ||
                    static_cast<std::size_t>(in.gcount()) != bytes.size()) {
                    bytes.clear();
                }
            }
        }
    }
    if (bytes.empty()) {
        auto stored = retrieve_document_bytes(*state.document_service, hash.c_str());
        if (!stored)
            return stored.error();
        if (stored.value().size() > kMaxPdfFileBytes)
            return yams::Error{ErrorCode::InvalidArgument, "PDF exceeds maximum supported size"};
        bytes = std::move(stored.value());
    }
    auto text = yams::mobile::pdf::extractText(bytes, kMaxPdfIndexTextBytes);
    if (!text)
        return text.error();
    if (!has_text(text.value()))
        return std::size_t{0};
    auto persisted = yams::ingest::persist_content_and_index(
        *repo, doc.id, doc.fileName, text.value(), "application/pdf", "zpdf_mobile");
    if (!persisted)
        return persisted.error();
    return text.value().size();
}

} // namespace

YAMS_MOBILE_API yams_mobile_status yams_mobile_repair(yams_mobile_context_t* ctx,
                                                      const yams_mobile_repair_request* request,
                                                      yams_mobile_repair_result** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::repair");
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request || !out_result) {
            set_last_error("context, request, and out_result are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "repair");
            status != YAMS_MOBILE_STATUS_OK)
            return status;

        auto res = std::make_unique<yams_mobile_repair_result>();
        res->header = yams_mobile_request_header_default();

        if (ctx->state.config.backend_mode == YAMS_MOBILE_BACKEND_DAEMON) {
            yams::daemon::RepairRequest dreq;
            dreq.repairEmbeddings = request->repair_embeddings;
            dreq.repairFts5 = request->repair_fts5;
            dreq.repairGraph = request->repair_graph;
            dreq.repairOrphans = request->repair_orphans;
            dreq.repairAll = request->repair_all;
            dreq.dryRun = request->dry_run;
            if (request->max_retries > 0)
                dreq.maxRetries = request->max_retries;
            if (request->embedding_model)
                dreq.embeddingModel = request->embedding_model;
            auto dres = daemon_call(ctx->state, std::move(dreq));
            if (!dres) {
                set_last_error(dres.error().message);
                return map_error_code(dres.error().code);
            }
            for (const auto& op : dres.value().operationResults) {
                if (op.operation == "embeddings") {
                    res->embeddings_generated += op.succeeded;
                    res->embeddings_skipped += op.skipped;
                } else if (op.operation == "fts5") {
                    res->fts5_cleaned += op.succeeded;
                } else if (op.operation == "graph") {
                    res->graph_repaired += op.succeeded;
                } else if (op.operation == "orphans") {
                    res->orphans_removed += op.succeeded;
                }
            }
            res->operation_count = static_cast<std::uint32_t>(dres.value().operationResults.size());
        } else {
            set_last_error("repair requires daemon backend");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }

        *out_result = res.release();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_repair_result_destroy(yams_mobile_repair_result* result) {
    ffi_guard_void([&]() { delete result; });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_versions(yams_mobile_context_t* ctx, const yams_mobile_versions_request* request,
                          yams_mobile_metadata_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::list_versions");
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !request || !out_result) {
            set_last_error("context, request and out_result are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "list_versions");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        const bool hasPath = request->path && *request->path;
        const bool hasHash = request->document_hash && *request->document_hash;
        if (!hasPath && !hasHash) {
            set_last_error("path or document_hash is required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (ctx->state.daemon_client) {
            set_last_error("list_versions is only available in embedded mode");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }
        auto repo = ctx->state.metadata_repo;
        if (!repo) {
            set_last_error("metadata repository not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        std::string path = hasPath ? std::string(request->path) : std::string();
        if (path.empty()) {
            auto doc = repo->getDocumentByHash(request->document_hash);
            if (!doc) {
                set_last_error(doc.error().message);
                return map_error_code(doc.error().code);
            }
            if (!doc.value().has_value()) {
                set_last_error("document not found");
                return YAMS_MOBILE_STATUS_NOT_FOUND;
            }
            path = doc.value()->filePath;
        }
        auto history = yams::metadata::collectDocumentVersionHistory(*repo, path);
        if (!history) {
            set_last_error(history.error().message);
            return map_error_code(history.error().code);
        }
        const std::size_t limit = request->limit > 0 ? request->limit : 200U;
        const auto& entries = history.value();
        const std::size_t start = entries.size() > limit ? entries.size() - limit : 0U;
        std::vector<int64_t> docIds;
        docIds.reserve(entries.size() - start);
        for (std::size_t i = start; i < entries.size(); ++i) {
            docIds.push_back(entries[i].document.id);
        }
        auto batchMeta = repo->getMetadataForDocuments(docIds);

        nlohmann::json root = nlohmann::json::array();
        for (std::size_t i = start; i < entries.size(); ++i) {
            const auto& doc = entries[i].document;
            nlohmann::json entry;
            entry["id"] = doc.id;
            entry["path"] = doc.filePath;
            entry["name"] = doc.fileName;
            entry["hash"] = doc.sha256Hash;
            entry["size"] = doc.fileSize;
            entry["mime"] = doc.mimeType;
            entry["version"] =
                entries[i].version > 0 ? entries[i].version : static_cast<std::int64_t>(i + 1);
            entry["indexedTime"] = yams::common::timePointToEpochSeconds(doc.indexedTime);
            bool isLatest = i + 1 == entries.size();
            if (batchMeta) {
                if (auto docIt = batchMeta.value().find(doc.id); docIt != batchMeta.value().end()) {
                    if (auto it = docIt->second.find("is_latest"); it != docIt->second.end()) {
                        const auto v = it->second.asString();
                        isLatest = v == "1" || v == "true";
                    }
                }
            }
            entry["isLatest"] = isLatest;
            root.push_back(std::move(entry));
        }
        auto res = std::make_unique<yams_mobile_metadata_result_t>();
        res->json = safe_json_dump(root);
        *out_result = res.release();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_pdf_layout(yams_mobile_context_t* ctx, const yams_mobile_pdf_layout_request* request,
                       yams_mobile_metadata_result_t** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::pdf_layout");
        if (out_result)
            *out_result = nullptr;
        // ctx is unused: layout reads only the file, so a reader can call this
        // from its own thread without waiting on the store.
        (void)ctx;
        if (!request || !out_result || !request->path || !*request->path) {
            set_last_error("request.path and out_result are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "pdf_layout");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        auto json = yams::mobile::pdf::layoutJson(request->path, request->page);
        if (!json) {
            set_last_error(json.error().message);
            return pdf_status(json.error());
        }
        auto res = std::make_unique<yams_mobile_metadata_result_t>();
        res->json = std::move(json.value());
        *out_result = res.release();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_pdf_index_text(yams_mobile_context_t* ctx, const yams_mobile_pdf_index_request* request,
                           uint64_t* out_text_bytes) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::pdf_index_text");
        if (out_text_bytes)
            *out_text_bytes = 0;
        if (!ctx || !request || !request->document_hash || !*request->document_hash) {
            set_last_error("context and request.document_hash are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "pdf_index_text");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        if (ctx->state.daemon_client) {
            set_last_error("pdf_index_text is only available in embedded mode");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }
        auto indexed =
            index_pdf_text(ctx->state, request->document_hash, std::string(), request->force != 0);
        if (!indexed) {
            set_last_error(indexed.error().message);
            return pdf_status(indexed.error());
        }
        if (out_text_bytes)
            *out_text_bytes = indexed.value();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_diff(yams_mobile_context_t* ctx,
                                                    const yams_mobile_diff_request* request,
                                                    yams_mobile_string_view* out_diff) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::diff");
        if (out_diff)
            *out_diff = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request || !out_diff || !request->hash_a || *request->hash_a == '\0') {
            set_last_error("context, request, out_diff, and non-empty hash_a are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "diff");
            status != YAMS_MOBILE_STATUS_OK)
            return status;

        if (!ctx->state.document_service) {
            set_last_error("document service not available");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }
        auto content_a = retrieve_document_bytes(*ctx->state.document_service, request->hash_a);
        if (!content_a) {
            set_last_error("hash_a: " + content_a.error().message);
            return map_error_code(content_a.error().code);
        }

        std::string resolved_hash_b;
        std::string content_b;
        if (request->hash_b && *request->hash_b != '\0') {
            resolved_hash_b = request->hash_b;
            auto result_b =
                retrieve_document_bytes(*ctx->state.document_service, resolved_hash_b.c_str());
            if (!result_b) {
                set_last_error("hash_b: " + result_b.error().message);
                return map_error_code(result_b.error().code);
            }
            content_b = std::move(result_b.value());
        } else {
            auto repo = ctx->state.metadata_repo;
            if (!repo) {
                set_last_error("hash_b is required when metadata repository is unavailable");
                return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
            }
            auto doc_a = repo->getDocumentByHash(request->hash_a);
            if (!doc_a) {
                set_last_error("hash_a: " + doc_a.error().message);
                return map_error_code(doc_a.error().code);
            }
            if (!doc_a.value().has_value()) {
                set_last_error("hash_a: document not found");
                return YAMS_MOBILE_STATUS_NOT_FOUND;
            }
            auto history =
                yams::metadata::collectDocumentVersionHistory(*repo, doc_a.value()->filePath);
            if (!history) {
                set_last_error("hash_b: " + history.error().message);
                return map_error_code(history.error().code);
            }
            if (history.value().empty()) {
                resolved_hash_b = request->hash_a;
                content_b = content_a.value();
            } else {
                resolved_hash_b = history.value().back().document.sha256Hash;
                if (resolved_hash_b == request->hash_a) {
                    content_b = content_a.value();
                } else {
                    auto result_b = retrieve_document_bytes(*ctx->state.document_service,
                                                            resolved_hash_b.c_str());
                    if (!result_b) {
                        set_last_error("hash_b: " + result_b.error().message);
                        return map_error_code(result_b.error().code);
                    }
                    content_b = std::move(result_b.value());
                }
            }
        }

        yams::diff::UnifiedDiffOptions opts{};
        opts.contextLines = 3;
        opts.maxLines = 50000;
        opts.maxEditDistance = 8192;
        const std::string_view hash_a_sv(request->hash_a);
        if (!hash_a_sv.empty()) {
            opts.labelA = std::string(hash_a_sv.substr(0, 12));
        }
        if (!resolved_hash_b.empty()) {
            opts.labelB = resolved_hash_b.substr(0, 12);
        }

        const auto diff_res = yams::diff::computeUnifiedDiff(content_a.value(), content_b, opts);
        if (diff_res.identical) {
            *out_diff = yams_mobile_string_view{"", 0};
            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }
        if (diff_res.binary) {
            const std::string notice =
                diff_res.unifiedText.empty()
                    ? ("Binary files " + opts.labelA + " and " + opts.labelB + " differ\n")
                    : diff_res.unifiedText;
            *out_diff = owned_string_views().allocate(&ctx->state, notice);
            set_last_error("");
            return YAMS_MOBILE_STATUS_OK;
        }

        *out_diff = owned_string_views().allocate(&ctx->state, diff_res.unifiedText);
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_cat(yams_mobile_context_t* ctx,
                                                   const yams_mobile_cat_request* request,
                                                   yams_mobile_string_view* out_content) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::cat");
        if (out_content)
            *out_content = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request || !out_content || !request->hash || *request->hash == '\0') {
            set_last_error("context, request, out_content, and non-empty hash are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "cat");
            status != YAMS_MOBILE_STATUS_OK)
            return status;

        if (!ctx->state.document_service) {
            set_last_error("document service not available");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }
        auto result = retrieve_document_bytes(*ctx->state.document_service, request->hash);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_content = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_export_document_to_file(yams_mobile_context_t* ctx,
                                                                       const char* hash,
                                                                       const char* dest_path) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::export_document_to_file");
        if (!ctx || !hash || hash[0] == '\0' || !dest_path || dest_path[0] == '\0') {
            set_last_error_nothrow("context, hash, and dest_path must be non-null and non-empty");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (ctx->state.daemon_client) {
            set_last_error_nothrow("export_document_to_file is only available in embedded mode");
            return YAMS_MOBILE_STATUS_UNAVAILABLE;
        }
        if (!ctx->state.content_store) {
            set_last_error_nothrow("content store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }

        const std::filesystem::path destPath(
            std::u8string_view(reinterpret_cast<const char8_t*>(dest_path)));
        if (!destPath.has_filename() || destPath.filename() == "." || destPath.filename() == "..") {
            set_last_error("dest_path must name a file");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        std::error_code fsEc;
        if (std::filesystem::is_directory(destPath, fsEc)) {
            set_last_error("dest_path refers to an existing directory");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }

        const std::filesystem::path parentDir = destPath.parent_path();
        if (!parentDir.empty()) {
            std::error_code parentEc;
            if (!std::filesystem::is_directory(parentDir, parentEc)) {
                set_last_error("destination parent directory does not exist: " +
                               parentDir.string());
                return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
            }
        }

        static std::atomic<std::uint64_t> exportTempCounter{0};
#ifdef _WIN32
        const auto pid = static_cast<unsigned long>(_getpid());
#else
        const auto pid = static_cast<unsigned long>(::getpid());
#endif
        std::random_device rd;
        std::mt19937_64 rng((static_cast<std::uint64_t>(rd()) << 32) ^
                            static_cast<std::uint64_t>(rd()));

        struct TempFileGuard {
            std::filesystem::path path;
            bool active = false;
            ~TempFileGuard() {
                if (active && !path.empty()) {
                    std::error_code ec;
                    std::filesystem::remove(path, ec);
                }
            }
            void arm(std::filesystem::path p) {
                path = std::move(p);
                active = true;
            }
            void dismiss() noexcept { active = false; }
        } tempGuard;

        // Exclusively create a sibling temp file with an unpredictable name and no symlink
        // traversal. This prevents symlink-following attacks and verifies directory writability
        // before streaming so I/O failures are not conflated with missing content.
        std::filesystem::path tempPath;
        bool createdTemp = false;
        for (int attempt = 0; attempt < 8; ++attempt) {
            const std::uint64_t counter = exportTempCounter.fetch_add(1, std::memory_order_relaxed);
            std::ostringstream suffix;
            suffix << ".tmp." << pid << "." << counter << "." << std::hex << rng();
            tempPath = destPath;
            tempPath += suffix.str();

#ifdef _WIN32
            HANDLE h = ::CreateFileW(tempPath.wstring().c_str(), GENERIC_WRITE, 0, nullptr,
                                     CREATE_NEW, FILE_ATTRIBUTE_NORMAL, nullptr);
            if (h != INVALID_HANDLE_VALUE) {
                ::CloseHandle(h);
                tempGuard.arm(tempPath);
                createdTemp = true;
                break;
            }
            if (::GetLastError() == ERROR_FILE_EXISTS) {
                continue;
            }
            break;
#else
            const std::string tempPathStr = tempPath.string();
            const int fd = ::open(tempPathStr.c_str(),
                                  O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
            if (fd >= 0) {
                ::close(fd);
                tempGuard.arm(tempPath);
                createdTemp = true;
                break;
            }
            if (errno == EEXIST) {
                continue;
            }
            break;
#endif
        }
        if (!createdTemp) {
            set_last_error("failed to create temporary export file: " + tempPath.string());
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }

        // Stream directly from the content store into the sibling temp file without
        // buffering the full document in memory.
        auto retrieveRes = ctx->state.content_store->retrieve(std::string(hash), tempPath);
        if (!retrieveRes) {
            const auto code = retrieveRes.error().code;
            set_last_error(retrieveRes.error().message);
            if (code == ErrorCode::FileNotFound || code == ErrorCode::ChunkNotFound ||
                code == ErrorCode::NotFound) {
                return YAMS_MOBILE_STATUS_NOT_FOUND;
            }
            return map_error_code(code);
        }
        if (!retrieveRes.value().found) {
            set_last_error("document not found");
            return YAMS_MOBILE_STATUS_NOT_FOUND;
        }

        if (!yams::common::fsyncFile(tempPath)) {
            set_last_error("failed to fsync temporary export file: " + tempPath.string());
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }
        if (auto replaceRes = yams::common::atomicReplaceFile(tempPath, destPath); !replaceRes) {
            set_last_error("failed to replace exported file into destination: " +
                           replaceRes.error().message);
            return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
        }

        tempGuard.dismiss();
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_restore(yams_mobile_context_t* ctx,
                                                       const yams_mobile_restore_request* request,
                                                       yams_mobile_string_view* out_summary) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::restore");
        if (out_summary)
            *out_summary = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request || !out_summary || !request->output_directory ||
            *request->output_directory == '\0') {
            set_last_error("context, request, out_summary, and output_directory are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (auto status = validate_request_header(&request->header, "restore");
            status != YAMS_MOBILE_STATUS_OK)
            return status;
        set_last_error("restore is not supported in mobile bindings");
        return YAMS_MOBILE_STATUS_UNAVAILABLE;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_models(yams_mobile_context_t* ctx, yams_mobile_model_list_result** out_result) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::list_models");
        if (out_result)
            *out_result = nullptr;
        if (!ctx || !out_result) {
            set_last_error("context and out_result are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        auto res = std::make_unique<yams_mobile_model_list_result>();
        res->models = nullptr;
        res->count = 0;
        if (ctx->state.embedding_generator && ctx->state.embedding_generator->isInitialized()) {
            const auto& cfg = ctx->state.embedding_generator->getConfig();
            const std::string name = cfg.model_name.empty() ? "simeon-v1-384" : cfg.model_name;
            const std::string path = "builtin://" + name;

            using FreeDeleter = decltype(&std::free);
            std::unique_ptr<yams_mobile_model_info, FreeDeleter> info(
                static_cast<yams_mobile_model_info*>(std::malloc(sizeof(yams_mobile_model_info))),
                &std::free);
            if (!info) {
                set_last_error_nothrow("out of memory allocating model info");
                return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
            }
            std::unique_ptr<char, FreeDeleter> nameDup(::strdup(name.c_str()), &std::free);
            std::unique_ptr<char, FreeDeleter> pathDup(::strdup(path.c_str()), &std::free);
            if (!nameDup || !pathDup) {
                set_last_error_nothrow("out of memory duplicating model info strings");
                return YAMS_MOBILE_STATUS_INTERNAL_ERROR;
            }

            info->name = nameDup.release();
            info->path = pathDup.release();
            info->dim =
                static_cast<uint32_t>(ctx->state.embedding_generator->getEmbeddingDimension());
            info->is_loaded = 1;
            res->models = info.release();
            res->count = 1;
        }
        *out_result = res.release();
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API void yams_mobile_model_list_result_destroy(yams_mobile_model_list_result* result) {
    ffi_guard_void([&]() {
        if (result) {
            for (uint32_t i = 0; i < result->count; ++i) {
                std::free(const_cast<char*>(result->models[i].name));
                std::free(const_cast<char*>(result->models[i].path));
            }
            std::free(result->models);
            delete result;
        }
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_set_model(yams_mobile_context_t* ctx,
                                                         const char* model_name) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::set_model");
        if (!ctx || !model_name || *model_name == '\0') {
            set_last_error("context and non-empty model_name are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        set_last_error("model switching is not supported in mobile bindings");
        return YAMS_MOBILE_STATUS_UNAVAILABLE;
    });
}

YAMS_MOBILE_API yams_mobile_status
yams_mobile_get_embedding_info(yams_mobile_context_t* ctx, yams_mobile_embedding_info* out_info) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::get_embedding_info");
        if (out_info)
            std::memset(out_info, 0, sizeof(*out_info));
        if (!ctx || !out_info) {
            set_last_error("context and out_info are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (ctx->state.embedding_generator && ctx->state.embedding_generator->isInitialized()) {
            out_info->available = 1;
            out_info->dim =
                static_cast<uint32_t>(ctx->state.embedding_generator->getEmbeddingDimension());
        }
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_doctor(yams_mobile_context_t* ctx,
                                                      yams_mobile_string_view* out_report) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::doctor");
        if (out_report)
            *out_report = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !out_report) {
            set_last_error("context and out_report are required");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        nlohmann::json doctor;
        doctor["version"] = std::to_string(kVersion.major) + "." + std::to_string(kVersion.minor) +
                            "." + std::to_string(kVersion.patch);
        doctor["backend"] =
            ctx->state.config.backend_mode == YAMS_MOBILE_BACKEND_DAEMON ? "daemon" : "embedded";
        doctor["status"] = "ok";
        doctor["activeStringViews"] = owned_string_views().countForOwner(&ctx->state);

        if (ctx->state.connection_pool) {
            nlohmann::json sqliteInfo = nlohmann::json::object();
            auto queryPragmaInt64 = [](Database& db, const char* sql) -> std::optional<int64_t> {
                auto stmtRes = db.prepare(sql);
                if (!stmtRes) {
                    return std::nullopt;
                }
                auto stmt = std::move(stmtRes).value();
                auto stepRes = stmt.step();
                if (!stepRes || !stepRes.value()) {
                    return std::nullopt;
                }
                return stmt.getInt64(0);
            };
            (void)ctx->state.connection_pool->withConnection([&](Database& db) -> Result<void> {
                if (auto v = queryPragmaInt64(db, "PRAGMA cache_size")) {
                    sqliteInfo["cacheSize"] = *v;
                }
                if (auto v = queryPragmaInt64(db, "PRAGMA wal_autocheckpoint")) {
                    sqliteInfo["walAutocheckpoint"] = *v;
                }
                if (auto v = queryPragmaInt64(db, "PRAGMA journal_size_limit")) {
                    sqliteInfo["journalSizeLimit"] = *v;
                }
                return {};
            });
            doctor["sqlite"] = std::move(sqliteInfo);
        }

        if (ctx->state.app_context.vectorDatabase) {
            const auto& vcfg = ctx->state.app_context.vectorDatabase->getConfig();
            nlohmann::json vecInfo = nlohmann::json::object();
            if (vcfg.sqlite_cache_size_kb) {
                vecInfo["sqliteCacheSizeKb"] = *vcfg.sqlite_cache_size_kb;
            }
            if (vcfg.sqlite_wal_autocheckpoint_pages) {
                vecInfo["sqliteWalAutocheckpointPages"] = *vcfg.sqlite_wal_autocheckpoint_pages;
            }
            if (vcfg.sqlite_journal_size_limit_bytes) {
                vecInfo["sqliteJournalSizeLimitBytes"] = *vcfg.sqlite_journal_size_limit_bytes;
            }
            doctor["vectorDb"] = std::move(vecInfo);
        }

        const std::string report = safe_json_dump(doctor);
        *out_report = owned_string_views().allocate(&ctx->state, report);
        set_last_error("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

// Views returned by diff/cat/restore/doctor are tracked in a mutex-protected registry
// so yams_mobile_string_view_destroy immediately frees each payload, while any
// un-destroyed views are cleaned up on yams_mobile_context_destroy.
YAMS_MOBILE_API void yams_mobile_string_view_destroy(yams_mobile_string_view* sv) {
    ffi_guard_void([&]() {
        if (sv) {
            owned_string_views().release(sv->data);
            sv->data = nullptr;
            sv->length = 0;
        }
    });
}

YAMS_MOBILE_API void yams_mobile_cat_result_destroy(yams_mobile_string_view* content) {
    yams_mobile_string_view_destroy(content);
}

YAMS_MOBILE_API void yams_mobile_restore_result_destroy(yams_mobile_string_view* summary) {
    yams_mobile_string_view_destroy(summary);
}

YAMS_MOBILE_API void yams_mobile_doctor_result_destroy(yams_mobile_string_view* report) {
    yams_mobile_string_view_destroy(report);
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_status(yams_mobile_context_t* ctx,
                                                           yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_status");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !out_json) {
            set_last_error_nothrow("ctx and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->statusJson();
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_generate_invite(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_generate_invite");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->generateInviteJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_accept_invite(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_accept_invite");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->acceptInviteJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_revoke_peer(yams_mobile_context_t* ctx,
                                                                const char* request_json,
                                                                yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_revoke_peer");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->revokePeerJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_trigger(yams_mobile_context_t* ctx,
                                                            const char* request_json,
                                                            yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_trigger");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->triggerJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_remote_search(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_remote_search");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->remoteSearchJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}

YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_remote_fetch(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json) {
    return ffi_guard([&]() -> yams_mobile_status {
        YAMS_ZONE_SCOPED_N("mobile::sync_remote_fetch");
        if (out_json)
            *out_json = yams_mobile_string_view{nullptr, 0};
        if (!ctx || !request_json || !out_json) {
            set_last_error_nothrow("ctx, request_json, and out_json must be non-null");
            return YAMS_MOBILE_STATUS_INVALID_ARGUMENT;
        }
        if (!ctx->state.sync_store) {
            set_last_error_nothrow("sync store not initialized");
            return YAMS_MOBILE_STATUS_NOT_INITIALIZED;
        }
        auto result = ctx->state.sync_store->remoteFetchJson(request_json);
        if (!result) {
            set_last_error(result.error().message);
            return map_error_code(result.error().code);
        }
        *out_json = owned_string_views().allocate(&ctx->state, result.value());
        set_last_error_nothrow("");
        return YAMS_MOBILE_STATUS_OK;
    });
}
