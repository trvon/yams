// Templated, trait-driven serializer to minimize if/else and ease extension
// Use the in-tree protocol header even when a standalone analyzer omits Meson's include root.
#include <yams/daemon/ipc/proto_serializer.h>

#include <yams/common/utf8_utils.h>
#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/proto/ipc_envelope.pb.h>
#include <yams/daemon/metric_keys.h>
#include <yams/profiling.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>
#include <google/protobuf/arena.h>
#include <google/protobuf/repeated_field.h>

namespace yams {
namespace daemon {

using Envelope = yams::daemon::ipc::Envelope;
namespace pb = yams::daemon::ipc;

static_assert(static_cast<int>(pb::MemorySyncRequest_Operation_Operation_MAX) >=
                  static_cast<int>(MemorySyncOperation::Forget),
              "protobuf MemorySyncRequest.Operation must preserve all C++ wire values");

// (bindings inserted later, after ProtoBinding primary template)

// Fast-path UTF-8 setter: avoids temporary std::string heap allocation when `str` is valid UTF-8
// (the 99.99% case for IPC paths, hashes, and JSON), and skips empty proto3 defaults.
#define YAMS_SET_UTF8(pb_obj, field, str)                                                          \
    do {                                                                                           \
        const auto& yams_utf8_val_ = (str);                                                        \
        if (!yams_utf8_val_.empty()) {                                                             \
            if (yams::common::isValidUtf8(yams_utf8_val_)) {                                       \
                (pb_obj)->set_##field(yams_utf8_val_);                                             \
            } else {                                                                               \
                (pb_obj)->set_##field(yams::common::sanitizeUtf8(yams_utf8_val_));                 \
            }                                                                                      \
        }                                                                                          \
    } while (0)

namespace {

constexpr std::size_t proto_size_to_size(int size) noexcept {
    return size > 0 ? static_cast<std::size_t>(size) : std::size_t{0};
}

template <typename Container> void reserve_from_proto_size(Container& out, int size) {
    // Protobuf repeated-field size accessors are non-negative int values. Keep the conversion in
    // one place so vector/map reserve calls do not each rely on implicit signed/unsigned casts.
    out.reserve(proto_size_to_size(size));
}

std::int64_t size_to_proto_int64(std::size_t value, const char* fieldName) {
    constexpr auto max = static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max());
    if (value <= max) {
        return static_cast<std::int64_t>(value);
    }
    try {
        spdlog::warn("clamping {} from {} to INT64_MAX for protobuf serialization", fieldName,
                     value);
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
    return std::numeric_limits<std::int64_t>::max();
}

int size_to_proto_reserve(std::size_t value) noexcept {
    constexpr auto max = static_cast<std::size_t>(std::numeric_limits<int>::max());
    return value > max ? std::numeric_limits<int>::max() : static_cast<int>(value);
}

} // namespace

// Map helpers for common structures
static void to_kv_pairs(const std::map<std::string, std::string>& in,
                        google::protobuf::RepeatedPtrField<pb::KvPair>* out) {
    out->Clear();
    if (in.empty()) {
        return;
    }
    out->Reserve(size_to_proto_reserve(in.size()));
    for (const auto& [k, v] : in) {
        auto* kv = out->Add();
        YAMS_SET_UTF8(kv, key, k);
        YAMS_SET_UTF8(kv, value, v);
    }
}

static std::map<std::string, std::string>
from_kv_pairs(const google::protobuf::RepeatedPtrField<pb::KvPair>& in) {
    std::map<std::string, std::string> out;
    for (const auto& kv : in)
        out[kv.key()] = kv.value();
    return out;
}

// Repeated string helpers (common in many messages)
static void set_string_list(const std::vector<std::string>& in,
                            google::protobuf::RepeatedPtrField<std::string>* out) {
    out->Clear();
    if (in.empty()) {
        return;
    }
    out->Reserve(size_to_proto_reserve(in.size()));
    for (const auto& s : in) {
        if (yams::common::isValidUtf8(s)) {
            *out->Add() = s;
        } else {
            *out->Add() = yams::common::sanitizeUtf8(s);
        }
    }
}

static std::vector<std::string>
get_string_list(const google::protobuf::RepeatedPtrField<std::string>& in) {
    std::vector<std::string> out;
    reserve_from_proto_size(out, in.size());
    for (const auto& s : in)
        out.emplace_back(s);
    return out;
}

// Primary template for per-type protobuf bindings. Specialize for each supported type.
template <typename T, typename = void> struct ProtoBinding; // no default implementation

// Concept to detect if a binding is available for T (C++20)
template <typename T>
concept HasProtoBinding = requires(Envelope& e, const Envelope& ce, const T& t) {
    { ProtoBinding<T>::set(e, t) } -> std::same_as<void>;
    { ProtoBinding<T>::case_v } -> std::convertible_to<Envelope::PayloadCase>;
    { ProtoBinding<T>::get(ce) } -> std::same_as<T>;
};

// Core request/response bindings always present
template <> struct ProtoBinding<PingRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPingRequest;
    static void set(Envelope& env, const PingRequest& pr) {
        auto* ping = env.mutable_ping_request();
        ping->set_timestamp_ns(static_cast<uint64_t>(pr.timestamp.time_since_epoch().count()));
    }
    static PingRequest get(const Envelope& env) {
        PingRequest pr{};
        pr.timestamp = std::chrono::steady_clock::time_point(
            std::chrono::steady_clock::duration(env.ping_request().timestamp_ns()));
        return pr;
    }
};

template <> struct ProtoBinding<PongResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPongResponse;
    static void set(Envelope& env, const PongResponse& pr) {
        auto* pong = env.mutable_pong_response();
        pong->set_server_time_ns(static_cast<uint64_t>(pr.serverTime.time_since_epoch().count()));
        pong->set_round_trip_ms(static_cast<int64_t>(pr.roundTrip.count()));
    }
    static PongResponse get(const Envelope& env) {
        PongResponse pr{};
        pr.serverTime = std::chrono::steady_clock::time_point(
            std::chrono::steady_clock::duration(env.pong_response().server_time_ns()));
        pr.roundTrip = std::chrono::milliseconds(env.pong_response().round_trip_ms());
        return pr;
    }
};

template <> struct ProtoBinding<ErrorResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kError;
    static void set(Envelope& env, const ErrorResponse& er) {
        auto* pe = env.mutable_error();
        pe->set_code(static_cast<uint32_t>(er.code));
        YAMS_SET_UTF8(pe, message, er.message);
        if (er.retry.has_value()) {
            auto* retry = pe->mutable_retry();
            retry->set_retry_after_ms(er.retry->retryAfterMs);
            YAMS_SET_UTF8(retry, reason, er.retry->reason);
        }
        if (er.detailsJson.has_value() && !er.detailsJson->empty()) {
            YAMS_SET_UTF8(pe, details_json, *er.detailsJson);
        }
    }
    static ErrorResponse get(const Envelope& env) {
        ErrorResponse er{};
        er.code = static_cast<ErrorCode>(env.error().code());
        er.message = env.error().message();
        if (env.error().has_retry()) {
            er.retry = ErrorResponse::RetryInfo{env.error().retry().retry_after_ms(),
                                                env.error().retry().reason()};
        }
        if (!env.error().details_json().empty()) {
            er.detailsJson = env.error().details_json();
        }
        return er;
    }
};

template <> struct ProtoBinding<MemorySyncRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kMemorySyncRequest;
    static void set(Envelope& env, const MemorySyncRequest& request) {
        auto* out = env.mutable_memory_sync_request();
        out->set_operation(static_cast<pb::MemorySyncRequest_Operation>(request.operation));
        YAMS_SET_UTF8(out, key, request.key);
        out->set_value(request.value);
    }
    static MemorySyncRequest get(const Envelope& env) {
        const auto& in = env.memory_sync_request();
        return MemorySyncRequest{static_cast<MemorySyncOperation>(in.operation()), in.key(),
                                 in.value()};
    }
};

template <> struct ProtoBinding<MemorySyncResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kMemorySyncResponse;
    static void set(Envelope& env, const MemorySyncResponse& response) {
        auto* out = env.mutable_memory_sync_response();
        out->set_published(response.published);
        out->set_started(response.started);
        out->set_value(response.value);
        out->set_records(response.records);
        out->set_quarantined_records(response.quarantinedRecords);
        out->set_auth_failures(response.authFailures);
        out->set_successful_cycles(response.successfulCycles);
        out->set_failed_cycles(response.failedCycles);
        out->set_last_success_age_ms(response.lastSuccessAgeMs);
        YAMS_SET_UTF8(out, backend, response.backend);
        YAMS_SET_UTF8(out, node_id, response.nodeId);
        YAMS_SET_UTF8(out, corpus_id, response.corpusId);
        out->set_corpus_epoch(response.corpusEpoch);
        YAMS_SET_UTF8(out, mode, response.mode);
        YAMS_SET_UTF8(out, trust_mode, response.trustMode);
        out->set_peer_count(response.peerCount);
        out->set_inbound_sessions(response.inboundSessions);
        out->set_inbound_failures(response.inboundFailures);
        YAMS_SET_UTF8(out, last_inbound_failure_stage, response.lastInboundFailureStage);
        YAMS_SET_UTF8(out, last_inbound_failure, response.lastInboundFailure);
        out->set_last_inbound_failure_age_ms(response.lastInboundFailureAgeMs);
        out->set_apply_cycles(response.applyCycles);
        out->set_apply_failed_cycles(response.applyFailedCycles);
        out->set_deferred_content(response.deferredContent);
        out->set_deferred_metadata(response.deferredMetadata);
        out->set_deferred_vector(response.deferredVector);
        out->set_deferred_topology(response.deferredTopology);
        out->set_oldest_deferral_age_ms(response.oldestDeferralAgeMs);
        out->set_apply_failures_content(response.applyFailuresContent);
        out->set_apply_failures_metadata(response.applyFailuresMetadata);
        out->set_apply_failures_vector(response.applyFailuresVector);
        out->set_apply_failures_topology(response.applyFailuresTopology);
        YAMS_SET_UTF8(out, last_apply_failure_stage, response.lastApplyFailureStage);
        YAMS_SET_UTF8(out, last_apply_failure, response.lastApplyFailure);
        out->set_last_apply_failure_age_ms(response.lastApplyFailureAgeMs);
        out->set_publish_skipped_cycles(response.publishSkippedCycles);
        out->set_publish_failed_cycles(response.publishFailedCycles);
        out->set_quarantined_writers(response.quarantinedWriters);
        out->set_outbound_sessions(response.outboundSessions);
        out->set_outbound_failures(response.outboundFailures);
        YAMS_SET_UTF8(out, last_outbound_failure, response.lastOutboundFailure);
        out->set_last_outbound_failure_age_ms(response.lastOutboundFailureAgeMs);
        YAMS_SET_UTF8(out, last_sync_error, response.lastSyncError);
        out->set_last_sync_error_age_ms(response.lastSyncErrorAgeMs);
    }
    static MemorySyncResponse get(const Envelope& env) {
        const auto& in = env.memory_sync_response();
        MemorySyncResponse response;
        response.published = in.published();
        response.started = in.started();
        response.value = in.value();
        response.records = in.records();
        response.quarantinedRecords = in.quarantined_records();
        response.authFailures = in.auth_failures();
        response.successfulCycles = in.successful_cycles();
        response.failedCycles = in.failed_cycles();
        response.lastSuccessAgeMs = in.last_success_age_ms();
        response.backend = in.backend();
        response.nodeId = in.node_id();
        response.corpusId = in.corpus_id();
        response.corpusEpoch = in.corpus_epoch();
        response.mode = in.mode();
        response.trustMode = in.trust_mode();
        response.peerCount = in.peer_count();
        response.inboundSessions = in.inbound_sessions();
        response.inboundFailures = in.inbound_failures();
        response.lastInboundFailureStage = in.last_inbound_failure_stage();
        response.lastInboundFailure = in.last_inbound_failure();
        response.lastInboundFailureAgeMs = in.last_inbound_failure_age_ms();
        response.applyCycles = in.apply_cycles();
        response.applyFailedCycles = in.apply_failed_cycles();
        response.deferredContent = in.deferred_content();
        response.deferredMetadata = in.deferred_metadata();
        response.deferredVector = in.deferred_vector();
        response.deferredTopology = in.deferred_topology();
        response.oldestDeferralAgeMs = in.oldest_deferral_age_ms();
        response.applyFailuresContent = in.apply_failures_content();
        response.applyFailuresMetadata = in.apply_failures_metadata();
        response.applyFailuresVector = in.apply_failures_vector();
        response.applyFailuresTopology = in.apply_failures_topology();
        response.lastApplyFailureStage = in.last_apply_failure_stage();
        response.lastApplyFailure = in.last_apply_failure();
        response.lastApplyFailureAgeMs = in.last_apply_failure_age_ms();
        response.publishSkippedCycles = in.publish_skipped_cycles();
        response.publishFailedCycles = in.publish_failed_cycles();
        response.quarantinedWriters = in.quarantined_writers();
        response.outboundSessions = in.outbound_sessions();
        response.outboundFailures = in.outbound_failures();
        response.lastOutboundFailure = in.last_outbound_failure();
        response.lastOutboundFailureAgeMs = in.last_outbound_failure_age_ms();
        response.lastSyncError = in.last_sync_error();
        response.lastSyncErrorAgeMs = in.last_sync_error_age_ms();
        return response;
    }
};

// Minimal mapping for GetResponse (proto schema is simplified vs C++)
template <> struct ProtoBinding<GetResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetResponse;
    static void set(Envelope& env, const GetResponse& r) {
        auto* o = env.mutable_get_response();
        YAMS_SET_UTF8(o, hash, r.hash);
        YAMS_SET_UTF8(o, name, r.name);
        YAMS_SET_UTF8(o, path, r.path);
        o->set_compressed(r.compressed);
        if (r.compressionAlgorithm)
            o->set_compression_algorithm(*r.compressionAlgorithm);
        if (r.compressionLevel)
            o->set_compression_level(*r.compressionLevel);
        if (r.uncompressedSize)
            o->set_uncompressed_size(*r.uncompressedSize);
        if (r.compressedCrc32)
            o->set_compressed_crc32(*r.compressedCrc32);
        if (r.uncompressedCrc32)
            o->set_uncompressed_crc32(*r.uncompressedCrc32);
        if (!r.compressionHeader.empty())
            o->set_compression_header(r.compressionHeader.data(),
                                      static_cast<int>(r.compressionHeader.size()));
        if (r.centroidWeight)
            o->set_centroid_weight(*r.centroidWeight);
        if (r.centroidDims)
            o->set_centroid_dims(*r.centroidDims);
        if (!r.centroidPreview.empty()) {
            o->clear_centroid_preview();
            for (float v : r.centroidPreview)
                o->add_centroid_preview(v);
        }
        o->set_has_content(r.hasContent);
        if (r.hasContent)
            o->set_content(r.content);
        to_kv_pairs(r.metadata, o->mutable_metadata());
        YAMS_SET_UTF8(o, file_name, r.fileName);
        o->set_size(r.size);
        YAMS_SET_UTF8(o, mime_type, r.mimeType);
        YAMS_SET_UTF8(o, file_type, r.fileType);
        o->set_created(r.created);
        o->set_modified(r.modified);
        o->set_indexed(r.indexed);
        o->set_total_bytes(r.totalBytes);
        o->set_output_written(r.outputWritten);
        o->set_graph_enabled(r.graphEnabled);
        for (const auto& rel : r.related) {
            auto* e = o->add_related();
            YAMS_SET_UTF8(e, hash, rel.hash);
            YAMS_SET_UTF8(e, path, rel.path);
            YAMS_SET_UTF8(e, name, rel.name);
            YAMS_SET_UTF8(e, relationship, rel.relationship);
            e->set_distance(rel.distance);
            e->set_relevance_score(rel.relevanceScore);
        }
    }
    static GetResponse get(const Envelope& env) {
        const auto& i = env.get_response();
        GetResponse r{};
        r.hash = i.hash();
        r.name = i.name();
        r.path = i.path();
        r.compressed = i.compressed();
        if (i.has_compression_algorithm())
            r.compressionAlgorithm = static_cast<uint8_t>(i.compression_algorithm());
        if (i.has_compression_level())
            r.compressionLevel = static_cast<uint8_t>(i.compression_level());
        if (i.has_uncompressed_size())
            r.uncompressedSize = i.uncompressed_size();
        if (i.has_compressed_crc32())
            r.compressedCrc32 = i.compressed_crc32();
        if (i.has_uncompressed_crc32())
            r.uncompressedCrc32 = i.uncompressed_crc32();
        if (!i.compression_header().empty())
            r.compressionHeader.assign(i.compression_header().begin(),
                                       i.compression_header().end());
        if (i.has_centroid_weight())
            r.centroidWeight = i.centroid_weight();
        if (i.has_centroid_dims())
            r.centroidDims = i.centroid_dims();
        if (!i.centroid_preview().empty()) {
            r.centroidPreview.assign(i.centroid_preview().begin(), i.centroid_preview().end());
        }
        r.content = i.content();
        r.hasContent = i.has_content(); // Use explicit protobuf field
        r.metadata = from_kv_pairs(i.metadata());
        r.fileName = i.file_name();
        r.size = i.size();
        r.mimeType = i.mime_type();
        r.fileType = i.file_type();
        r.created = i.created();
        r.modified = i.modified();
        r.indexed = i.indexed();
        r.totalBytes = i.total_bytes();
        r.outputWritten = i.output_written();
        r.graphEnabled = i.graph_enabled();
        r.related.reserve(static_cast<std::size_t>(i.related_size()));
        for (const auto& e : i.related()) {
            RelatedDocumentEntry rel;
            rel.hash = e.hash();
            rel.path = e.path();
            rel.name = e.name();
            rel.relationship = e.relationship();
            rel.distance = e.distance();
            rel.relevanceScore = e.relevance_score();
            r.related.push_back(std::move(rel));
        }
        return r;
    }
};

// --------------------------- Requests ---------------------------
template <> struct ProtoBinding<SearchRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kSearchRequest;
    static void set(Envelope& env, const SearchRequest& r) {
        auto* o = env.mutable_search_request();
        YAMS_SET_UTF8(o, query, r.query);
        o->set_limit(static_cast<uint32_t>(r.limit));
        o->set_fuzzy(r.fuzzy);
        o->set_literal_text(r.literalText);
        o->set_similarity(r.similarity);
        o->set_timeout_ms(static_cast<int64_t>(r.timeout.count()));
        YAMS_SET_UTF8(o, search_type, r.searchType);
        o->set_paths_only(r.pathsOnly);
        o->set_show_hash(r.showHash);
        o->set_verbose(r.verbose);
        o->set_json_output(r.jsonOutput);
        o->set_show_line_numbers(r.showLineNumbers);
        o->set_after_context(r.afterContext);
        o->set_before_context(r.beforeContext);
        o->set_context(r.context);
        YAMS_SET_UTF8(o, hash_query, r.hashQuery);
        YAMS_SET_UTF8(o, path_pattern, r.pathPattern);
        set_string_list(r.pathPatterns, o->mutable_path_patterns());
        YAMS_SET_UTF8(o, scope_path_prefix, r.scopePathPrefix);
        set_string_list(r.tags, o->mutable_tags());
        o->set_match_all_tags(r.matchAllTags);
        YAMS_SET_UTF8(o, extension, r.extension);
        YAMS_SET_UTF8(o, mime_type, r.mimeType);
        YAMS_SET_UTF8(o, file_type, r.fileType);
        o->set_text_only(r.textOnly);
        o->set_binary_only(r.binaryOnly);
        YAMS_SET_UTF8(o, created_after, r.createdAfter);
        YAMS_SET_UTF8(o, created_before, r.createdBefore);
        YAMS_SET_UTF8(o, modified_after, r.modifiedAfter);
        YAMS_SET_UTF8(o, modified_before, r.modifiedBefore);
        YAMS_SET_UTF8(o, indexed_after, r.indexedAfter);
        YAMS_SET_UTF8(o, indexed_before, r.indexedBefore);
        o->set_vector_stage_timeout_ms(r.vectorStageTimeoutMs);
        o->set_keyword_stage_timeout_ms(r.keywordStageTimeoutMs);
        o->set_snippet_hydration_timeout_ms(r.snippetHydrationTimeoutMs);
        if (r.useSession && !r.sessionName.empty()) {
            YAMS_SET_UTF8(o, session_id, r.sessionName);
        }
        if (!r.instanceId.empty()) {
            YAMS_SET_UTF8(o, instance_id, r.instanceId);
        }
        if (!r.collection.empty()) {
            YAMS_SET_UTF8(o, collection, r.collection);
        }
    }
    static SearchRequest get(const Envelope& env) {
        const auto& i = env.search_request();
        SearchRequest r{};
        r.query = i.query();
        r.limit = i.limit();
        r.fuzzy = i.fuzzy();
        r.literalText = i.literal_text();
        r.similarity = i.similarity();
        r.timeout = std::chrono::milliseconds{i.timeout_ms()};
        r.searchType = i.search_type();
        r.pathsOnly = i.paths_only();
        r.showHash = i.show_hash();
        r.verbose = i.verbose();
        r.jsonOutput = i.json_output();
        r.showLineNumbers = i.show_line_numbers();
        r.afterContext = i.after_context();
        r.beforeContext = i.before_context();
        r.context = i.context();
        r.hashQuery = i.hash_query();
        r.pathPattern = i.path_pattern();
        r.pathPatterns = get_string_list(i.path_patterns());
        r.scopePathPrefix = i.scope_path_prefix();
        r.tags = get_string_list(i.tags());
        r.matchAllTags = i.match_all_tags();
        r.extension = i.extension();
        r.mimeType = i.mime_type();
        r.fileType = i.file_type();
        r.textOnly = i.text_only();
        r.binaryOnly = i.binary_only();
        r.createdAfter = i.created_after();
        r.createdBefore = i.created_before();
        r.modifiedAfter = i.modified_after();
        r.modifiedBefore = i.modified_before();
        r.indexedAfter = i.indexed_after();
        r.indexedBefore = i.indexed_before();
        r.vectorStageTimeoutMs = i.vector_stage_timeout_ms();
        r.keywordStageTimeoutMs = i.keyword_stage_timeout_ms();
        r.snippetHydrationTimeoutMs = i.snippet_hydration_timeout_ms();
        if (!i.session_id().empty()) {
            r.useSession = true;
            r.sessionName = i.session_id();
        }
        r.instanceId = i.instance_id();
        r.collection = i.collection();
        return r;
    }
};

template <> struct ProtoBinding<GetRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetRequest;
    static void set(Envelope& env, const GetRequest& r) {
        auto* o = env.mutable_get_request();
        YAMS_SET_UTF8(o, hash, r.hash);
        o->set_accept_compressed(r.acceptCompressed);
        YAMS_SET_UTF8(o, name, r.name);
        o->set_by_name(r.byName);
        YAMS_SET_UTF8(o, file_type, r.fileType);
        YAMS_SET_UTF8(o, mime_type, r.mimeType);
        YAMS_SET_UTF8(o, extension, r.extension);
        o->set_binary_only(r.binaryOnly);
        o->set_text_only(r.textOnly);
        YAMS_SET_UTF8(o, created_after, r.createdAfter);
        YAMS_SET_UTF8(o, created_before, r.createdBefore);
        YAMS_SET_UTF8(o, modified_after, r.modifiedAfter);
        YAMS_SET_UTF8(o, modified_before, r.modifiedBefore);
        YAMS_SET_UTF8(o, indexed_after, r.indexedAfter);
        YAMS_SET_UTF8(o, indexed_before, r.indexedBefore);
        o->set_latest(r.latest);
        o->set_oldest(r.oldest);
        o->set_version(r.version);
        YAMS_SET_UTF8(o, output_path, r.outputPath);
        o->set_metadata_only(r.metadataOnly);
        o->set_include_content(r.includeContent);
        o->set_max_bytes(r.maxBytes);
        o->set_chunk_size(r.chunkSize);
        o->set_raw(r.raw);
        o->set_extract(r.extract);
        o->set_show_graph(r.showGraph);
        o->set_graph_depth(r.graphDepth);
        o->set_graph_limit(r.graphLimit);
        o->set_verbose(r.verbose);
    }
    static GetRequest get(const Envelope& env) {
        const auto& i = env.get_request();
        GetRequest r{};
        r.hash = i.hash();
        r.name = i.name();
        r.byName = i.by_name();
        r.fileType = i.file_type();
        r.mimeType = i.mime_type();
        r.extension = i.extension();
        r.binaryOnly = i.binary_only();
        r.textOnly = i.text_only();
        r.createdAfter = i.created_after();
        r.createdBefore = i.created_before();
        r.modifiedAfter = i.modified_after();
        r.modifiedBefore = i.modified_before();
        r.indexedAfter = i.indexed_after();
        r.indexedBefore = i.indexed_before();
        r.latest = i.latest();
        r.oldest = i.oldest();
        r.version = i.version();
        r.outputPath = i.output_path();
        r.metadataOnly = i.metadata_only();
        r.includeContent = i.include_content();
        r.maxBytes = i.max_bytes();
        r.chunkSize = i.chunk_size();
        r.raw = i.raw();
        r.extract = i.extract();
        r.showGraph = i.show_graph();
        r.graphDepth = i.graph_depth();
        r.graphLimit = i.graph_limit();
        r.verbose = i.verbose();
        r.acceptCompressed = i.accept_compressed();
        return r;
    }
};

template <> struct ProtoBinding<GetInitRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetInitRequest;
    static void set(Envelope& env, const GetInitRequest& r) {
        auto* o = env.mutable_get_init_request();
        o->set_hash(r.hash);
        o->set_name(r.name);
        o->set_by_name(r.byName);
        o->set_metadata_only(r.metadataOnly);
        o->set_max_bytes(r.maxBytes);
        o->set_chunk_size(r.chunkSize);
    }
    static GetInitRequest get(const Envelope& env) {
        const auto& i = env.get_init_request();
        GetInitRequest r{};
        r.hash = i.hash();
        r.name = i.name();
        r.byName = i.by_name();
        r.metadataOnly = i.metadata_only();
        r.maxBytes = i.max_bytes();
        r.chunkSize = i.chunk_size();
        return r;
    }
};

template <> struct ProtoBinding<GetChunkRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetChunkRequest;
    static void set(Envelope& env, const GetChunkRequest& r) {
        auto* o = env.mutable_get_chunk_request();
        o->set_transfer_id(r.transferId);
        o->set_offset(r.offset);
        o->set_length(r.length);
    }
    static GetChunkRequest get(const Envelope& env) {
        const auto& i = env.get_chunk_request();
        GetChunkRequest r{};
        r.transferId = i.transfer_id();
        r.offset = i.offset();
        r.length = i.length();
        return r;
    }
};

template <> struct ProtoBinding<GetEndRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetEndRequest;
    static void set(Envelope& env, const GetEndRequest& r) {
        auto* o = env.mutable_get_end_request();
        o->set_transfer_id(r.transferId);
    }
    static GetEndRequest get(const Envelope& env) {
        const auto& i = env.get_end_request();
        GetEndRequest r{};
        r.transferId = i.transfer_id();
        return r;
    }
};

template <> struct ProtoBinding<DeleteRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kDeleteRequest;
    static void set(Envelope& env, const DeleteRequest& r) {
        auto* o = env.mutable_delete_request();
        o->set_hash(r.hash);
        o->set_name(r.name);
        set_string_list(r.names, o->mutable_names());
        o->set_pattern(r.pattern);
        o->set_directory(r.directory);
        o->set_purge(r.purge);
        o->set_force(r.force);
        o->set_dry_run(r.dryRun);
        o->set_keep_refs(r.keepRefs);
        o->set_recursive(r.recursive);
        o->set_verbose(r.verbose);
        o->set_session_id(r.sessionId);
        if (!r.instanceId.empty()) {
            o->set_instance_id(r.instanceId);
        }
    }
    static DeleteRequest get(const Envelope& env) {
        const auto& i = env.delete_request();
        DeleteRequest r{};
        r.hash = i.hash();
        r.name = i.name();
        r.names = get_string_list(i.names());
        r.pattern = i.pattern();
        r.directory = i.directory();
        r.purge = i.purge();
        r.force = i.force();
        r.dryRun = i.dry_run();
        r.keepRefs = i.keep_refs();
        r.recursive = i.recursive();
        r.verbose = i.verbose();
        r.sessionId = i.session_id();
        r.instanceId = i.instance_id();
        return r;
    }
};

template <> struct ProtoBinding<UnlinkPathRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kUnlinkPathRequest;
    static void set(Envelope& env, const UnlinkPathRequest& request) {
        auto* wire = env.mutable_unlink_path_request();
        wire->set_path(request.path);
        wire->set_dry_run(request.dryRun);
        wire->set_session_id(request.sessionId);
        wire->set_instance_id(request.instanceId);
    }
    static UnlinkPathRequest get(const Envelope& env) {
        const auto& wire = env.unlink_path_request();
        UnlinkPathRequest request;
        request.path = wire.path();
        request.dryRun = wire.dry_run();
        request.sessionId = wire.session_id();
        request.instanceId = wire.instance_id();
        return request;
    }
};

template <> struct ProtoBinding<ListRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListRequest;
    static void set(Envelope& env, const ListRequest& r) {
        auto* o = env.mutable_list_request();
        o->set_limit(static_cast<uint32_t>(r.limit));
        o->set_offset(r.offset);
        o->set_recent_count(r.recentCount);
        o->set_recent(r.recent);
        YAMS_SET_UTF8(o, format, r.format);
        YAMS_SET_UTF8(o, sort_by, r.sortBy);
        o->set_reverse(r.reverse);
        o->set_verbose(r.verbose);
        o->set_show_snippets(r.showSnippets);
        o->set_show_metadata(r.showMetadata);
        o->set_show_tags(r.showTags);
        o->set_group_by_session(r.groupBySession);
        o->set_snippet_length(r.snippetLength);
        o->set_no_snippets(r.noSnippets);
        YAMS_SET_UTF8(o, file_type, r.fileType);
        YAMS_SET_UTF8(o, mime_type, r.mimeType);
        YAMS_SET_UTF8(o, extensions, r.extensions);
        o->set_binary_only(r.binaryOnly);
        o->set_text_only(r.textOnly);
        YAMS_SET_UTF8(o, created_after, r.createdAfter);
        YAMS_SET_UTF8(o, created_before, r.createdBefore);
        YAMS_SET_UTF8(o, modified_after, r.modifiedAfter);
        YAMS_SET_UTF8(o, modified_before, r.modifiedBefore);
        YAMS_SET_UTF8(o, indexed_after, r.indexedAfter);
        YAMS_SET_UTF8(o, indexed_before, r.indexedBefore);
        o->set_show_changes(r.showChanges);
        YAMS_SET_UTF8(o, since_time, r.sinceTime);
        o->set_show_diff_tags(r.showDiffTags);
        o->set_show_deleted(r.showDeleted);
        YAMS_SET_UTF8(o, change_window, r.changeWindow);
        set_string_list(r.tags, o->mutable_tags());
        YAMS_SET_UTF8(o, filter_tags, r.filterTags);
        o->set_match_all_tags(r.matchAllTags);
        YAMS_SET_UTF8(o, name_pattern, r.namePattern);
        o->set_paths_only(r.pathsOnly);
        // Metadata key-value filters
        to_kv_pairs(r.metadataFilters, o->mutable_metadata_filters());
        o->set_match_all_metadata(r.matchAllMetadata);
        o->set_latest_per_name(r.latestPerName);
        if (!r.collection.empty()) {
            YAMS_SET_UTF8(o, collection, r.collection);
        }
        if (!r.ifNoneMatch.empty()) {
            YAMS_SET_UTF8(o, if_none_match, r.ifNoneMatch);
        }
        if (r.waitTimeoutMs > 0) {
            o->set_wait_timeout_ms(r.waitTimeoutMs);
        }
        if (r.afterSeq > 0) {
            o->set_after_seq(r.afterSeq);
        }
        if (!r.sessionId.empty()) {
            YAMS_SET_UTF8(o, session_id, r.sessionId);
        }
        if (!r.instanceId.empty()) {
            YAMS_SET_UTF8(o, instance_id, r.instanceId);
        }
    }
    static ListRequest get(const Envelope& env) {
        const auto& i = env.list_request();
        ListRequest r{};
        r.limit = i.limit();
        r.offset = i.offset();
        r.recentCount = i.recent_count();
        r.recent = i.recent();
        r.format = i.format();
        r.sortBy = i.sort_by();
        r.reverse = i.reverse();
        r.verbose = i.verbose();
        r.showSnippets = i.show_snippets();
        r.showMetadata = i.show_metadata();
        r.showTags = i.show_tags();
        r.groupBySession = i.group_by_session();
        r.snippetLength = i.snippet_length();
        r.noSnippets = i.no_snippets();
        r.fileType = i.file_type();
        r.mimeType = i.mime_type();
        r.extensions = i.extensions();
        r.binaryOnly = i.binary_only();
        r.textOnly = i.text_only();
        r.createdAfter = i.created_after();
        r.createdBefore = i.created_before();
        r.modifiedAfter = i.modified_after();
        r.modifiedBefore = i.modified_before();
        r.indexedAfter = i.indexed_after();
        r.indexedBefore = i.indexed_before();
        r.showChanges = i.show_changes();
        r.sinceTime = i.since_time();
        r.showDiffTags = i.show_diff_tags();
        r.showDeleted = i.show_deleted();
        r.changeWindow = i.change_window();
        r.tags = get_string_list(i.tags());
        r.filterTags = i.filter_tags();
        r.matchAllTags = i.match_all_tags();
        r.namePattern = i.name_pattern();
        r.pathsOnly = i.paths_only();
        // Metadata key-value filters
        r.metadataFilters = from_kv_pairs(i.metadata_filters());
        r.matchAllMetadata = i.match_all_metadata();
        r.latestPerName = i.latest_per_name();
        r.collection = i.collection();
        r.ifNoneMatch = i.if_none_match();
        r.waitTimeoutMs = i.wait_timeout_ms();
        r.afterSeq = i.after_seq();
        r.sessionId = i.session_id();
        r.instanceId = i.instance_id();
        return r;
    }
};

template <> struct ProtoBinding<ShutdownRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kShutdownRequest;
    static void set(Envelope& env, const ShutdownRequest& r) {
        auto* o = env.mutable_shutdown_request();
        o->set_graceful(r.graceful);
        o->set_timeout_s(static_cast<int64_t>(r.timeout.count()));
    }
    static ShutdownRequest get(const Envelope& env) {
        const auto& i = env.shutdown_request();
        ShutdownRequest r{};
        r.graceful = i.graceful();
        r.timeout = std::chrono::seconds{i.timeout_s()};
        return r;
    }
};

template <> struct ProtoBinding<StatusRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kStatusRequest;
    static void set(Envelope& env, const StatusRequest& r) {
        env.mutable_status_request()->set_detailed(r.detailed);
    }
    static StatusRequest get(const Envelope& env) {
        StatusRequest r{};
        r.detailed = env.status_request().detailed();
        return r;
    }
};

template <> struct ProtoBinding<GenerateEmbeddingRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGenerateEmbeddingRequest;
    static void set(Envelope& env, const GenerateEmbeddingRequest& r) {
        auto* o = env.mutable_generate_embedding_request();
        o->set_text(r.text);
        o->set_model_name(r.modelName);
        o->set_normalize(r.normalize);
    }
    static GenerateEmbeddingRequest get(const Envelope& env) {
        const auto& i = env.generate_embedding_request();
        GenerateEmbeddingRequest r{};
        r.text = i.text();
        r.modelName = i.model_name();
        r.normalize = i.normalize();
        return r;
    }
};

template <> struct ProtoBinding<BatchEmbeddingRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kBatchEmbeddingRequest;
    static void set(Envelope& env, const BatchEmbeddingRequest& r) {
        auto* o = env.mutable_batch_embedding_request();
        set_string_list(r.texts, o->mutable_texts());
        o->set_model_name(r.modelName);
        o->set_normalize(r.normalize);
        o->set_batch_size(static_cast<uint32_t>(r.batchSize));
    }
    static BatchEmbeddingRequest get(const Envelope& env) {
        const auto& i = env.batch_embedding_request();
        BatchEmbeddingRequest r{};
        r.texts = get_string_list(i.texts());
        r.modelName = i.model_name();
        r.normalize = i.normalize();
        r.batchSize = i.batch_size();
        return r;
    }
};

// EmbedDocumentsRequest (daemon-side embedding/persist)
template <> struct ProtoBinding<EmbedDocumentsRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kEmbedDocumentsRequest;
    static void set(Envelope& env, const EmbedDocumentsRequest& r) {
        auto* o = env.mutable_embed_documents_request();
        set_string_list(r.documentHashes, o->mutable_document_hashes());
        o->set_model_name(r.modelName);
        o->set_normalize(r.normalize);
        o->set_batch_size(static_cast<uint32_t>(r.batchSize));
        o->set_skip_existing(r.skipExisting);
    }
    static EmbedDocumentsRequest get(const Envelope& env) {
        const auto& i = env.embed_documents_request();
        EmbedDocumentsRequest r{};
        r.documentHashes = get_string_list(i.document_hashes());
        r.modelName = i.model_name();
        r.normalize = i.normalize();
        r.batchSize = static_cast<size_t>(i.batch_size());
        r.skipExisting = i.skip_existing();
        return r;
    }
};

template <> struct ProtoBinding<LoadModelRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kLoadModelRequest;
    static void set(Envelope& env, const LoadModelRequest& r) {
        auto* o = env.mutable_load_model_request();
        o->set_model_name(r.modelName);
        o->set_preload(r.preload);
        o->set_options_json(r.optionsJson);
    }
    static LoadModelRequest get(const Envelope& env) {
        const auto& i = env.load_model_request();
        LoadModelRequest r{};
        r.modelName = i.model_name();
        r.preload = i.preload();
        r.optionsJson = i.options_json();
        return r;
    }
};

template <> struct ProtoBinding<UnloadModelRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kUnloadModelRequest;
    static void set(Envelope& env, const UnloadModelRequest& r) {
        auto* o = env.mutable_unload_model_request();
        o->set_model_name(r.modelName);
        o->set_force(r.force);
    }
    static UnloadModelRequest get(const Envelope& env) {
        const auto& i = env.unload_model_request();
        UnloadModelRequest r{};
        r.modelName = i.model_name();
        r.force = i.force();
        return r;
    }
};

template <> struct ProtoBinding<ModelStatusRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kModelStatusRequest;
    static void set(Envelope& env, const ModelStatusRequest& r) {
        auto* o = env.mutable_model_status_request();
        o->set_model_name(r.modelName);
        o->set_detailed(r.detailed);
    }
    static ModelStatusRequest get(const Envelope& env) {
        const auto& i = env.model_status_request();
        ModelStatusRequest r{};
        r.modelName = i.model_name();
        r.detailed = i.detailed();
        return r;
    }
};

template <> struct ProtoBinding<AddDocumentRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kAddDocumentRequest;
    static void set(Envelope& env, const AddDocumentRequest& r) {
        auto* o = env.mutable_add_document_request();
        YAMS_SET_UTF8(o, path, r.path);
        YAMS_SET_UTF8(o, content, r.content);
        YAMS_SET_UTF8(o, name, r.name);
        set_string_list(r.tags, o->mutable_tags());
        to_kv_pairs(r.metadata, o->mutable_metadata());
        o->set_recursive(r.recursive);
        o->set_include_hidden(r.includeHidden);
        set_string_list(r.includePatterns, o->mutable_include_patterns());
        set_string_list(r.excludePatterns, o->mutable_exclude_patterns());
        YAMS_SET_UTF8(o, collection, r.collection);
        YAMS_SET_UTF8(o, snapshot_id, r.snapshotId);
        YAMS_SET_UTF8(o, snapshot_label, r.snapshotLabel);
        YAMS_SET_UTF8(o, mime_type, r.mimeType);
        o->set_disable_auto_mime(r.disableAutoMime);
        o->set_no_embeddings(r.noEmbeddings);
        o->set_wait_for_processing(r.waitForProcessing);
        o->set_wait_timeout_seconds(r.waitTimeoutSeconds);
        o->set_ttl_seconds(r.ttlSeconds);
        if (!r.expectHash.empty()) {
            YAMS_SET_UTF8(o, expect_hash, r.expectHash);
        }
        if (r.immutable) {
            o->set_immutable(true);
        }
        set_string_list(r.lockMetaKeys, o->mutable_lock_meta_keys());
        if (r.maxActiveLeases > 0) {
            o->set_max_active_leases(r.maxActiveLeases);
        }
        if (!r.leasePrefix.empty()) {
            YAMS_SET_UTF8(o, lease_prefix, r.leasePrefix);
        }
        to_kv_pairs(r.leaseMetadataFilters, o->mutable_lease_metadata_filters());
        if (!r.sessionId.empty()) {
            YAMS_SET_UTF8(o, session_id, r.sessionId);
        }
        if (!r.instanceId.empty()) {
            YAMS_SET_UTF8(o, instance_id, r.instanceId);
        }
    }
    static AddDocumentRequest get(const Envelope& env) {
        const auto& i = env.add_document_request();
        AddDocumentRequest r{};
        r.path = i.path();
        r.content = i.content();
        r.name = i.name();
        r.tags = get_string_list(i.tags());
        r.metadata = from_kv_pairs(i.metadata());
        r.recursive = i.recursive();
        r.includeHidden = i.include_hidden();
        r.includePatterns = get_string_list(i.include_patterns());
        r.excludePatterns = get_string_list(i.exclude_patterns());
        r.collection = i.collection();
        r.snapshotId = i.snapshot_id();
        r.snapshotLabel = i.snapshot_label();
        r.mimeType = i.mime_type();
        r.disableAutoMime = i.disable_auto_mime();
        r.noEmbeddings = i.no_embeddings();
        r.waitForProcessing = i.wait_for_processing();
        r.waitTimeoutSeconds = i.wait_timeout_seconds();
        r.ttlSeconds = i.ttl_seconds();
        r.expectHash = i.expect_hash();
        r.immutable = i.immutable();
        r.lockMetaKeys = get_string_list(i.lock_meta_keys());
        r.maxActiveLeases = i.max_active_leases();
        r.leasePrefix = i.lease_prefix();
        r.leaseMetadataFilters = from_kv_pairs(i.lease_metadata_filters());
        r.sessionId = i.session_id();
        r.instanceId = i.instance_id();
        return r;
    }
};

template <> struct ProtoBinding<GrepRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGrepRequest;
    static void set(Envelope& env, const GrepRequest& r) {
        auto* o = env.mutable_grep_request();
        YAMS_SET_UTF8(o, pattern, r.pattern);
        YAMS_SET_UTF8(o, path, r.path);
        set_string_list(r.paths, o->mutable_paths());
        o->set_case_insensitive(r.caseInsensitive);
        o->set_invert_match(r.invertMatch);
        o->set_context_lines(static_cast<int32_t>(r.contextLines));
        o->set_max_matches(static_cast<uint64_t>(r.maxMatches));
        set_string_list(r.includePatterns, o->mutable_include_patterns());
        o->set_recursive(r.recursive);
        o->set_whole_word(r.wholeWord);
        o->set_show_line_numbers(r.showLineNumbers);
        o->set_show_filename(r.showFilename);
        o->set_no_filename(r.noFilename);
        o->set_count_only(r.countOnly);
        o->set_files_only(r.filesOnly);
        o->set_files_without_match(r.filesWithoutMatch);
        o->set_paths_only(r.pathsOnly);
        o->set_literal_text(r.literalText);
        o->set_regex_only(r.regexOnly);
        o->set_semantic_limit(static_cast<uint64_t>(r.semanticLimit));
        set_string_list(r.filterTags, o->mutable_filter_tags());
        o->set_match_all_tags(r.matchAllTags);
        YAMS_SET_UTF8(o, color_mode, r.colorMode);
        o->set_before_context(r.beforeContext);
        o->set_after_context(r.afterContext);
        o->set_show_diff(r.showDiff);
        YAMS_SET_UTF8(o, scope_path_prefix, r.scopePathPrefix);
        if (r.resultLimit) {
            o->set_result_limit(static_cast<uint64_t>(*r.resultLimit));
        }
        if (r.useSession && !r.sessionName.empty()) {
            YAMS_SET_UTF8(o, session_id, r.sessionName);
        }
        if (!r.instanceId.empty()) {
            YAMS_SET_UTF8(o, instance_id, r.instanceId);
        }
    }
    static GrepRequest get(const Envelope& env) {
        const auto& i = env.grep_request();
        GrepRequest r{};
        r.pattern = i.pattern();
        r.path = i.path();
        r.paths = get_string_list(i.paths());
        r.caseInsensitive = i.case_insensitive();
        r.invertMatch = i.invert_match();
        r.contextLines = i.context_lines();
        r.maxMatches = i.max_matches();
        r.includePatterns = get_string_list(i.include_patterns());
        r.recursive = i.recursive();
        r.wholeWord = i.whole_word();
        r.showLineNumbers = i.show_line_numbers();
        r.showFilename = i.show_filename();
        r.noFilename = i.no_filename();
        r.countOnly = i.count_only();
        r.filesOnly = i.files_only();
        r.filesWithoutMatch = i.files_without_match();
        r.pathsOnly = i.paths_only();
        r.literalText = i.literal_text();
        r.regexOnly = i.regex_only();
        r.semanticLimit = i.semantic_limit();
        r.filterTags = get_string_list(i.filter_tags());
        r.matchAllTags = i.match_all_tags();
        r.colorMode = i.color_mode();
        r.beforeContext = i.before_context();
        r.afterContext = i.after_context();
        r.showDiff = i.show_diff();
        r.scopePathPrefix = i.scope_path_prefix();
        if (i.has_result_limit()) {
            r.resultLimit = static_cast<size_t>(i.result_limit());
        }
        if (!i.session_id().empty()) {
            r.useSession = true;
            r.sessionName = i.session_id();
        }
        r.instanceId = i.instance_id();
        return r;
    }
};

template <> struct ProtoBinding<UpdateDocumentRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kUpdateDocumentRequest;
    static void set(Envelope& env, const UpdateDocumentRequest& r) {
        auto* o = env.mutable_update_document_request();
        YAMS_SET_UTF8(o, hash, r.hash);
        YAMS_SET_UTF8(o, name, r.name);
        YAMS_SET_UTF8(o, new_content, r.newContent);
        set_string_list(r.addTags, o->mutable_add_tags());
        set_string_list(r.removeTags, o->mutable_remove_tags());
        to_kv_pairs(r.metadata, o->mutable_metadata());
        o->set_atomic(r.atomic);
        o->set_create_backup(r.createBackup);
        o->set_verbose(r.verbose);
        for (const auto& [key, value] : r.expectMetadata) {
            auto* kv = o->add_expect_metadata();
            YAMS_SET_UTF8(kv, key, key);
            YAMS_SET_UTF8(kv, value, value);
        }
    }
    static UpdateDocumentRequest get(const Envelope& env) {
        const auto& i = env.update_document_request();
        UpdateDocumentRequest r{};
        r.hash = i.hash();
        r.name = i.name();
        r.newContent = i.new_content();
        r.addTags = get_string_list(i.add_tags());
        r.removeTags = get_string_list(i.remove_tags());
        r.metadata = from_kv_pairs(i.metadata());
        r.atomic = i.atomic();
        r.createBackup = i.create_backup();
        r.verbose = i.verbose();
        r.expectMetadata.reserve(static_cast<std::size_t>(i.expect_metadata_size()));
        for (const auto& kv : i.expect_metadata()) {
            r.expectMetadata.emplace_back(kv.key(), kv.value());
        }
        return r;
    }
};

template <> struct ProtoBinding<DownloadRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kDownloadRequest;
    static void set(Envelope& env, const DownloadRequest& r) {
        auto* o = env.mutable_download_request();
        YAMS_SET_UTF8(o, url, r.url);
        YAMS_SET_UTF8(o, output_path, r.outputPath);
        YAMS_SET_UTF8(o, checksum, r.checksum);
        set_string_list(r.tags, o->mutable_tags());
        to_kv_pairs(r.metadata, o->mutable_metadata());
        o->set_quiet(r.quiet);
    }
    static DownloadRequest get(const Envelope& env) {
        const auto& i = env.download_request();
        DownloadRequest r{};
        r.url = i.url();
        r.outputPath = i.output_path();
        r.checksum = i.checksum();
        r.tags = get_string_list(i.tags());
        r.metadata = from_kv_pairs(i.metadata());
        r.quiet = i.quiet();
        return r;
    }
};

template <> struct ProtoBinding<DownloadStatusRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kDownloadStatusRequest;
    static void set(Envelope& env, const DownloadStatusRequest& r) {
        auto* o = env.mutable_download_status_request();
        YAMS_SET_UTF8(o, job_id, r.jobId);
    }
    static DownloadStatusRequest get(const Envelope& env) {
        const auto& i = env.download_status_request();
        DownloadStatusRequest r{};
        r.jobId = i.job_id();
        return r;
    }
};

template <> struct ProtoBinding<CancelDownloadJobRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kCancelDownloadJobRequest;
    static void set(Envelope& env, const CancelDownloadJobRequest& r) {
        auto* o = env.mutable_cancel_download_job_request();
        YAMS_SET_UTF8(o, job_id, r.jobId);
    }
    static CancelDownloadJobRequest get(const Envelope& env) {
        const auto& i = env.cancel_download_job_request();
        CancelDownloadJobRequest r{};
        r.jobId = i.job_id();
        return r;
    }
};

template <> struct ProtoBinding<ListDownloadJobsRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListDownloadJobsRequest;
    static void set(Envelope& env, const ListDownloadJobsRequest& r) {
        auto* o = env.mutable_list_download_jobs_request();
        o->set_limit(r.limit);
    }
    static ListDownloadJobsRequest get(const Envelope& env) {
        const auto& i = env.list_download_jobs_request();
        ListDownloadJobsRequest r{};
        r.limit = i.limit();
        return r;
    }
};

template <> struct ProtoBinding<GetStatsRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetStatsRequest;
    static void set(Envelope& env, const GetStatsRequest& r) {
        auto* o = env.mutable_get_stats_request();
        o->set_detailed(r.detailed);
        o->set_include_cache(r.includeCache);
        o->set_show_file_types(r.showFileTypes);
        o->set_show_compression(r.showCompression);
        o->set_show_duplicates(r.showDuplicates);
        o->set_show_dedup(r.showDedup);
        o->set_show_performance(r.showPerformance);
        o->set_include_health(r.includeHealth);
    }
    static GetStatsRequest get(const Envelope& env) {
        const auto& i = env.get_stats_request();
        GetStatsRequest r{};
        r.detailed = i.detailed();
        r.includeCache = i.include_cache();
        r.showFileTypes = i.show_file_types();
        r.showCompression = i.show_compression();
        r.showDuplicates = i.show_duplicates();
        r.showDedup = i.show_dedup();
        r.showPerformance = i.show_performance();
        r.includeHealth = i.include_health();
        return r;
    }
};

template <> struct ProtoBinding<PrepareSessionRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPrepareSessionRequest;
    static void set(Envelope& env, const PrepareSessionRequest& r) {
        auto* o = env.mutable_prepare_session_request();
        o->set_session_name(r.sessionName);
        o->set_cores(r.cores);
        o->set_memory_gb(r.memoryGb);
        o->set_time_ms(r.timeMs);
        o->set_aggressive(r.aggressive);
        o->set_limit(static_cast<uint64_t>(r.limit));
        o->set_snippet_len(static_cast<uint32_t>(r.snippetLen));
    }
    static PrepareSessionRequest get(const Envelope& env) {
        const auto& i = env.prepare_session_request();
        PrepareSessionRequest r{};
        r.sessionName = i.session_name();
        r.cores = static_cast<int>(i.cores());
        r.memoryGb = static_cast<int>(i.memory_gb());
        r.timeMs = static_cast<long>(i.time_ms());
        r.aggressive = i.aggressive();
        r.limit = static_cast<size_t>(i.limit());
        r.snippetLen = static_cast<size_t>(i.snippet_len());
        return r;
    }
};

// --------------------------- Plugin: Requests ---------------------------
template <> struct ProtoBinding<PluginScanRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginScanRequest;
    static void set(Envelope& env, const PluginScanRequest& r) {
        auto* o = env.mutable_plugin_scan_request();
        o->set_dir(r.dir);
        o->set_target(r.target);
    }
    static PluginScanRequest get(const Envelope& env) {
        const auto& i = env.plugin_scan_request();
        PluginScanRequest r{};
        r.dir = i.dir();
        r.target = i.target();
        return r;
    }
};

template <> struct ProtoBinding<PluginLoadRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginLoadRequest;
    static void set(Envelope& env, const PluginLoadRequest& r) {
        auto* o = env.mutable_plugin_load_request();
        o->set_path_or_name(r.pathOrName);
        o->set_config_json(r.configJson);
        o->set_dry_run(r.dryRun);
    }
    static PluginLoadRequest get(const Envelope& env) {
        const auto& i = env.plugin_load_request();
        PluginLoadRequest r{};
        r.pathOrName = i.path_or_name();
        r.configJson = i.config_json();
        r.dryRun = i.dry_run();
        return r;
    }
};

template <> struct ProtoBinding<PluginUnloadRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginUnloadRequest;
    static void set(Envelope& env, const PluginUnloadRequest& r) {
        auto* o = env.mutable_plugin_unload_request();
        o->set_name(r.name);
    }
    static PluginUnloadRequest get(const Envelope& env) {
        const auto& i = env.plugin_unload_request();
        PluginUnloadRequest r{};
        r.name = i.name();
        return r;
    }
};

template <> struct ProtoBinding<PluginTrustListRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginTrustListRequest;
    static void set(Envelope& env, const PluginTrustListRequest&) {
        (void)env.mutable_plugin_trust_list_request();
    }
    static PluginTrustListRequest get(const Envelope&) { return PluginTrustListRequest{}; }
};

template <> struct ProtoBinding<PluginTrustAddRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginTrustAddRequest;
    static void set(Envelope& env, const PluginTrustAddRequest& r) {
        auto* o = env.mutable_plugin_trust_add_request();
        o->set_path(r.path);
    }
    static PluginTrustAddRequest get(const Envelope& env) {
        const auto& i = env.plugin_trust_add_request();
        PluginTrustAddRequest r{};
        r.path = i.path();
        return r;
    }
};

template <> struct ProtoBinding<PluginTrustRemoveRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginTrustRemoveRequest;
    static void set(Envelope& env, const PluginTrustRemoveRequest& r) {
        auto* o = env.mutable_plugin_trust_remove_request();
        o->set_path(r.path);
    }
    static PluginTrustRemoveRequest get(const Envelope& env) {
        const auto& i = env.plugin_trust_remove_request();
        PluginTrustRemoveRequest r{};
        r.path = i.path();
        return r;
    }
};

// --------------------------- Responses ---------------------------
template <> struct ProtoBinding<SuccessResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kSuccessResponse;
    static void set(Envelope& env, const SuccessResponse& r) {
        env.mutable_success_response()->set_message(r.message);
    }
    static SuccessResponse get(const Envelope& env) {
        SuccessResponse r{};
        r.message = env.success_response().message();
        return r;
    }
};

template <> struct ProtoBinding<PrepareSessionResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPrepareSessionResponse;
    static void set(Envelope& env, const PrepareSessionResponse& r) {
        auto* o = env.mutable_prepare_session_response();
        o->set_warmed_count(r.warmedCount);
        o->set_message(r.message);
    }
    static PrepareSessionResponse get(const Envelope& env) {
        const auto& i = env.prepare_session_response();
        PrepareSessionResponse r{};
        r.warmedCount = i.warmed_count();
        r.message = i.message();
        return r;
    }
};

template <> struct ProtoBinding<SearchResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kSearchResponse;
    static void set(Envelope& env, const SearchResponse& r) {
        auto* o = env.mutable_search_response();
        o->set_total_count(static_cast<uint64_t>(r.totalCount));
        o->set_elapsed_ms(static_cast<int64_t>(r.elapsed.count()));
        YAMS_SET_UTF8(o, trace_id, r.traceId);
        YAMS_SET_UTF8(o, query_info, r.queryInfo);
        to_kv_pairs(r.searchStats, o->mutable_search_stats());
        o->mutable_results()->Reserve(size_to_proto_reserve(r.results.size()));
        for (const auto& s : r.results) {
            auto* pr = o->add_results();
            YAMS_SET_UTF8(pr, id, s.id);
            YAMS_SET_UTF8(pr, path, s.path);
            YAMS_SET_UTF8(pr, title, s.title);
            YAMS_SET_UTF8(pr, snippet, s.snippet);
            pr->set_score(s.score);
            to_kv_pairs(s.metadata, pr->mutable_metadata());
        }
    }
    static SearchResponse get(const Envelope& env) {
        SearchResponse r{};
        const auto& i = env.search_response();
        r.totalCount = i.total_count();
        r.elapsed = std::chrono::milliseconds{i.elapsed_ms()};
        r.traceId = i.trace_id();
        r.queryInfo = i.query_info();
        r.searchStats = from_kv_pairs(i.search_stats());
        reserve_from_proto_size(r.results, i.results_size());
        for (const auto& pr : i.results()) {
            SearchResult sr{};
            sr.id = pr.id();
            sr.path = pr.path();
            sr.title = pr.title();
            sr.snippet = pr.snippet();
            sr.score = pr.score();
            sr.metadata = from_kv_pairs(pr.metadata());
            r.results.emplace_back(std::move(sr));
        }
        return r;
    }
};

template <> struct ProtoBinding<AddResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kAddResponse;
    static void set(Envelope& env, const AddResponse& r) {
        auto* o = env.mutable_add_response();
        o->set_hash(r.hash);
        o->set_bytes_stored(static_cast<uint64_t>(r.bytesStored));
        o->set_bytes_deduped(static_cast<uint64_t>(r.bytesDeduped));
        o->set_dedup_ratio(r.dedupRatio);
    }
    static AddResponse get(const Envelope& env) {
        const auto& i = env.add_response();
        AddResponse r{};
        r.hash = i.hash();
        r.bytesStored = i.bytes_stored();
        r.bytesDeduped = i.bytes_deduped();
        r.dedupRatio = i.dedup_ratio();
        return r;
    }
};

template <> struct ProtoBinding<GetInitResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetInitResponse;
    static void set(Envelope& env, const GetInitResponse& r) {
        auto* o = env.mutable_get_init_response();
        o->set_transfer_id(r.transferId);
        o->set_total_size(r.totalSize);
        o->set_chunk_size(r.chunkSize);
        to_kv_pairs(r.metadata, o->mutable_metadata());
    }
    static GetInitResponse get(const Envelope& env) {
        const auto& i = env.get_init_response();
        GetInitResponse r{};
        r.transferId = i.transfer_id();
        r.totalSize = i.total_size();
        r.chunkSize = i.chunk_size();
        r.metadata = from_kv_pairs(i.metadata());
        return r;
    }
};

template <> struct ProtoBinding<GetChunkResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetChunkResponse;
    static void set(Envelope& env, const GetChunkResponse& r) {
        auto* o = env.mutable_get_chunk_response();
        o->set_data(r.data);
        o->set_bytes_remaining(r.bytesRemaining);
    }
    static GetChunkResponse get(const Envelope& env) {
        const auto& i = env.get_chunk_response();
        GetChunkResponse r{};
        r.data = i.data();
        r.bytesRemaining = i.bytes_remaining();
        return r;
    }
};

template <> struct ProtoBinding<ListResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListResponse;
    static void set(Envelope& env, const ListResponse& r) {
        auto* o = env.mutable_list_response();
        YAMS_SET_UTF8(o, query_info, r.queryInfo);
        to_kv_pairs(r.listStats, o->mutable_list_stats());
        o->mutable_items()->Reserve(size_to_proto_reserve(r.items.size()));
        for (const auto& e : r.items) {
            auto* le = o->add_items();
            le->set_hash(e.hash);
            le->set_path(e.path);
            le->set_name(e.name);
            le->set_file_name(e.fileName);
            le->set_size(static_cast<uint64_t>(e.size));
            le->set_mime_type(e.mimeType);
            le->set_file_type(e.fileType);
            le->set_extension(e.extension);
            le->set_created(e.created);
            le->set_modified(e.modified);
            le->set_indexed(e.indexed);
            le->set_snippet(e.snippet);
            le->set_language(e.language);
            le->set_extraction_method(e.extractionMethod);
            set_string_list(e.tags, le->mutable_tags());
            to_kv_pairs(e.metadata, le->mutable_metadata());
            le->set_change_type(e.changeType);
            le->set_change_time(e.changeTime);
            le->set_relevance_score(e.relevanceScore);
            le->set_match_reason(e.matchReason);
            le->set_extraction_status(e.extractionStatus);
        }
        o->set_total_count(static_cast<uint64_t>(r.totalCount));
        if (r.changeSeq > 0) {
            o->set_change_seq(r.changeSeq);
        }
        if (!r.etag.empty()) {
            YAMS_SET_UTF8(o, etag, r.etag);
        }
        if (r.unchanged) {
            o->set_unchanged(true);
        }
        if (r.timedOut) {
            o->set_timed_out(true);
        }
    }
    static ListResponse get(const Envelope& env) {
        const auto& i = env.list_response();
        ListResponse r{};
        r.totalCount = i.total_count();
        r.queryInfo = i.query_info();
        r.listStats = from_kv_pairs(i.list_stats());
        r.changeSeq = i.change_seq();
        r.etag = i.etag();
        r.unchanged = i.unchanged();
        r.timedOut = i.timed_out();
        reserve_from_proto_size(r.items, i.items_size());
        for (const auto& le : i.items()) {
            ListEntry e{};
            e.hash = le.hash();
            e.path = le.path();
            e.name = le.name();
            e.fileName = le.file_name();
            e.size = le.size();
            e.mimeType = le.mime_type();
            e.fileType = le.file_type();
            e.extension = le.extension();
            e.created = le.created();
            e.modified = le.modified();
            e.indexed = le.indexed();
            e.snippet = le.snippet();
            e.language = le.language();
            e.extractionMethod = le.extraction_method();
            e.tags = get_string_list(le.tags());
            e.metadata = from_kv_pairs(le.metadata());
            e.changeType = le.change_type();
            e.changeTime = le.change_time();
            e.relevanceScore = le.relevance_score();
            e.matchReason = le.match_reason();
            e.extractionStatus = le.extraction_status();
            r.items.emplace_back(std::move(e));
        }
        return r;
    }
};

namespace {

bool parse_bool_flag(std::string_view raw) noexcept {
    if (raw == "1") {
        return true;
    }
    if (raw.size() == 4) {
        return (std::tolower(static_cast<unsigned char>(raw[0])) == 't' &&
                std::tolower(static_cast<unsigned char>(raw[1])) == 'r' &&
                std::tolower(static_cast<unsigned char>(raw[2])) == 'u' &&
                std::tolower(static_cast<unsigned char>(raw[3])) == 'e');
    }
    if (raw.size() == 3) {
        return (std::tolower(static_cast<unsigned char>(raw[0])) == 'y' &&
                std::tolower(static_cast<unsigned char>(raw[1])) == 'e' &&
                std::tolower(static_cast<unsigned char>(raw[2])) == 's');
    }
    return false;
}

template <typename MemberT> struct StatusKvField {
    std::string_view key;
    MemberT StatusResponse::* member;
};

constexpr std::array<StatusKvField<std::string>, 19> kStatusStringFields = {{
    {"last_error", &StatusResponse::lastError},
    {"data_dir", &StatusResponse::dataDir},
    {"log_file", &StatusResponse::logFile},
    {"metadata_db_path", &StatusResponse::metadataDbPath},
    {"vector_db_path", &StatusResponse::vectorDbPath},
    {"content_store_root", &StatusResponse::contentStoreRoot},
    {"content_store_error", &StatusResponse::contentStoreError},
    {"embedding_backend", &StatusResponse::embeddingBackend},
    {"embedding_model", &StatusResponse::embeddingModel},
    {"embedding_model_path", &StatusResponse::embeddingModelPath},
    {"search_tuning_state", &StatusResponse::searchTuningState},
    {"search_tuning_reason", &StatusResponse::searchTuningReason},
    {"search_automatic_rebuilds_source", &StatusResponse::searchAutomaticRebuildsSource},
    {"proxy_socket_path", &StatusResponse::proxySocketPath},
    {status_keys::kDatabasePhase, &StatusResponse::databasePhase},
    {status_keys::kMaintenancePhase, &StatusResponse::maintenancePhase},
    {status_keys::kDatabaseRecoveredAt, &StatusResponse::databaseRecoveredAt},
    {status_keys::kDatabaseRecoveredFrom, &StatusResponse::databaseRecoveredFrom},
    {status_keys::kStorageWarning, &StatusResponse::storageWarning},
}};

constexpr std::array<StatusKvField<bool>, 4> kStatusAlwaysBoolFields = {{
    {"embedding_available", &StatusResponse::embeddingAvailable},
    {"vector_db_init_attempted", &StatusResponse::vectorDbInitAttempted},
    {"vector_db_ready", &StatusResponse::vectorDbReady},
    {"search_automatic_rebuilds_enabled", &StatusResponse::searchAutomaticRebuildsEnabled},
}};

constexpr std::array<StatusKvField<uint32_t>, 2> kStatusPosUint32Fields = {{
    {"embedding_dim", &StatusResponse::embeddingDim},
    {"vector_db_dim", &StatusResponse::vectorDbDim},
}};

constexpr std::array<StatusKvField<int32_t>, 2> kStatusNonZeroInt32Fields = {{
    {"embedding_threads_intra", &StatusResponse::embeddingThreadsIntra},
    {"embedding_threads_inter", &StatusResponse::embeddingThreadsInter},
}};

constexpr std::array<StatusKvField<uint64_t>, 2> kStatusPosUint64Fields = {{
    {status_keys::kDatabasePhaseElapsedMs, &StatusResponse::databasePhaseElapsedMs},
    {status_keys::kMaintenancePhaseElapsedMs, &StatusResponse::maintenancePhaseElapsedMs},
}};

constexpr std::array<StatusKvField<double>, 4> kStatusHostPressureDoubleFields = {{
    {status_keys::kHostCpuPressurePct, &StatusResponse::hostCpuPressurePct},
    {status_keys::kHostIoPressurePct, &StatusResponse::hostIoPressurePct},
    {status_keys::kHostMemoryPressurePct, &StatusResponse::hostMemoryPressurePct},
    {status_keys::kHostLoadPerCpu, &StatusResponse::hostLoadPerCpu},
}};

} // namespace

template <> struct ProtoBinding<StatusResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kStatusResponse;
    static void set(Envelope& env, const StatusResponse& r) {
        auto* o = env.mutable_status_response();
        auto putCount = [o](std::string_view key, std::string value) {
            auto* kv = o->add_request_counts();
            kv->set_key(std::string(key));
            kv->set_value(std::move(value));
        };

        // Preserve textual summary for legacy clients
        o->set_state(r.overallStatus.empty() ? (r.running ? "ready" : "stopped") : r.overallStatus);
        // Populate extended runtime fields (proto v2+)
        o->set_running(r.running);
        o->set_ready(r.ready);
        o->set_uptime_seconds(static_cast<uint64_t>(r.uptimeSeconds));
        o->set_requests_processed(static_cast<uint64_t>(r.requestsProcessed));
        o->set_active_connections(static_cast<uint64_t>(r.activeConnections));
        o->set_memory_mb(r.memoryUsageMb);
        o->set_cpu_pct(r.cpuUsagePercent);
        o->set_version(r.version);
        // v3 additions: readiness/progress/overall/request_counts
        o->set_overall_status(r.overallStatus);

        for (const auto& [k, v] : r.requestCounts) {
            putCount(k, std::to_string(static_cast<uint64_t>(v)));
        }
        for (const auto& f : kStatusStringFields) {
            if (!(r.*(f.member)).empty()) {
                putCount(f.key, r.*(f.member));
            }
        }
        for (const auto& f : kStatusAlwaysBoolFields) {
            putCount(f.key, (r.*(f.member)) ? "1" : "0");
        }
        for (const auto& f : kStatusPosUint32Fields) {
            if (r.*(f.member) > 0) {
                putCount(f.key, std::to_string(r.*(f.member)));
            }
        }
        for (const auto& f : kStatusNonZeroInt32Fields) {
            if (r.*(f.member) != 0) {
                putCount(f.key, std::to_string(r.*(f.member)));
            }
        }
        for (const auto& f : kStatusPosUint64Fields) {
            if (r.*(f.member) > 0) {
                putCount(f.key, std::to_string(r.*(f.member)));
            }
        }
        putCount("proxy_active_connections",
                 std::to_string(static_cast<uint64_t>(r.proxyActiveConnections)));
        for (const auto& [key, value] : r.searchTuningParams) {
            putCount("search_tuning_param:" + key, std::to_string(value));
        }
        for (const auto& [key, value] : r.runtimeTuning) {
            putCount("runtime_tuning:" + key, value);
        }
        if (r.supportsPathUnlink) {
            putCount(status_keys::kSupportsPathUnlink, "1");
        }
        if (!r.hostPressureSource.empty()) {
            putCount(status_keys::kHostPressureSource, r.hostPressureSource);
            putCount(status_keys::kHostPressureElevated, r.hostPressureElevated ? "1" : "0");
            for (const auto& f : kStatusHostPressureDoubleFields) {
                putCount(f.key, std::to_string(r.*(f.member)));
            }
            if (!r.deferredBackgroundWork.empty()) {
                putCount(status_keys::kDeferredBackgroundWork, r.deferredBackgroundWork);
            }
        }

        for (const auto& [k, v] : r.readinessStates) {
            auto* kv = o->add_readiness();
            kv->set_key(k);
            kv->set_value(v ? "true" : "false");
        }
        for (const auto& [k, v] : r.initProgress) {
            auto* kv = o->add_progress();
            kv->set_key(k);
            kv->set_value(std::to_string(static_cast<uint32_t>(v)));
        }
        for (const auto& p : r.providers) {
            auto* po = o->add_providers();
            po->set_name(p.name);
            po->set_ready(p.ready);
            po->set_degraded(p.degraded);
            po->set_error(p.error);
            po->set_models_loaded(p.modelsLoaded);
            po->set_is_provider(p.isProvider);
            for (const auto& iface : p.interfaces) {
                po->add_interfaces(iface);
            }
            for (const auto& cap : p.capabilities) {
                po->add_capabilities(cap);
            }
        }
        for (const auto& s : r.skippedPlugins) {
            auto* sp = o->add_skipped();
            sp->set_path(s.path);
            sp->set_reason(s.reason);
        }
        o->set_post_ingest_queue_depth(r.postIngestQueueDepth);
    }

    static StatusResponse get(const Envelope& env) {
        StatusResponse r{};
        const auto& i = env.status_response();
        r.overallStatus = i.state();
        r.running = i.running();
        r.ready = i.ready();
        r.uptimeSeconds = i.uptime_seconds();
        r.requestsProcessed = i.requests_processed();
        r.activeConnections = i.active_connections();
        r.memoryUsageMb = i.memory_mb();
        r.cpuUsagePercent = i.cpu_pct();
        r.version = i.version();
        if (!i.overall_status().empty()) {
            r.overallStatus = i.overall_status();
        }
        r.lifecycleState = r.overallStatus;

        auto applyReservedKv = [&](std::string_view key, const std::string& val) -> bool {
            for (const auto& f : kStatusStringFields) {
                if (key == f.key) {
                    r.*(f.member) = val;
                    return true;
                }
            }
            for (const auto& f : kStatusAlwaysBoolFields) {
                if (key == f.key) {
                    r.*(f.member) = parse_bool_flag(val);
                    return true;
                }
            }
            for (const auto& f : kStatusPosUint32Fields) {
                if (key == f.key) {
                    try {
                        r.*(f.member) = static_cast<uint32_t>(std::stoul(val));
                    } catch (...) { // NOLINT(bugprone-empty-catch)
                    }
                    return true;
                }
            }
            for (const auto& f : kStatusNonZeroInt32Fields) {
                if (key == f.key) {
                    try {
                        r.*(f.member) = static_cast<int32_t>(std::stol(val));
                    } catch (...) { // NOLINT(bugprone-empty-catch)
                    }
                    return true;
                }
            }
            for (const auto& f : kStatusPosUint64Fields) {
                if (key == f.key) {
                    try {
                        r.*(f.member) = std::stoull(val);
                    } catch (...) {
                        r.*(f.member) = 0;
                    }
                    return true;
                }
            }
            for (const auto& f : kStatusHostPressureDoubleFields) {
                if (key == f.key) {
                    try {
                        r.*(f.member) = std::stod(val);
                    } catch (...) {
                        r.*(f.member) = -1.0;
                    }
                    return true;
                }
            }
            if (key == "proxy_active_connections") {
                try {
                    r.proxyActiveConnections = static_cast<size_t>(std::stoull(val));
                } catch (...) {
                    r.proxyActiveConnections = 0;
                }
                return true;
            }
            if (key == status_keys::kHostPressureSource) {
                r.hostPressureSource = val;
                return true;
            }
            if (key == status_keys::kHostPressureElevated) {
                r.hostPressureElevated = (val == "1");
                return true;
            }
            if (key == status_keys::kSupportsPathUnlink) {
                r.supportsPathUnlink = (val == "1");
                return true;
            }
            if (key == status_keys::kDeferredBackgroundWork) {
                r.deferredBackgroundWork = val;
                return true;
            }
            constexpr std::string_view kRuntimeTuningPrefix = "runtime_tuning:";
            if (key.starts_with(kRuntimeTuningPrefix)) {
                r.runtimeTuning[std::string(key.substr(kRuntimeTuningPrefix.size()))] = val;
                return true;
            }
            constexpr std::string_view kSearchTuningPrefix = "search_tuning_param:";
            if (key.starts_with(kSearchTuningPrefix)) {
                try {
                    r.searchTuningParams[std::string(key.substr(kSearchTuningPrefix.size()))] =
                        std::stod(val);
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
                return true;
            }
            return false;
        };

        for (const auto& kv : i.request_counts()) {
            if (applyReservedKv(kv.key(), kv.value())) {
                continue;
            }
            try {
                r.requestCounts[kv.key()] = static_cast<uint64_t>(std::stoull(kv.value()));
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        for (const auto& kv : i.readiness()) {
            r.readinessStates[kv.key()] = parse_bool_flag(kv.value());
        }
        for (const auto& kv : i.progress()) {
            try {
                const uint64_t n = std::min<uint64_t>(100, std::stoull(kv.value()));
                r.initProgress[kv.key()] = static_cast<uint8_t>(n);
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        for (const auto& po : i.providers()) {
            StatusResponse::ProviderInfo p;
            p.name = po.name();
            p.ready = po.ready();
            p.degraded = po.degraded();
            p.error = po.error();
            p.modelsLoaded = po.models_loaded();
            p.isProvider = po.is_provider();
            p.interfaces.assign(po.interfaces().begin(), po.interfaces().end());
            p.capabilities.assign(po.capabilities().begin(), po.capabilities().end());
            r.providers.push_back(std::move(p));
        }
        for (const auto& sp : i.skipped()) {
            r.skippedPlugins.push_back(StatusResponse::PluginSkipInfo{sp.path(), sp.reason()});
        }
        r.postIngestQueueDepth = i.post_ingest_queue_depth();
        if (r.version.empty() && r.uptimeSeconds == 0 && r.memoryUsageMb == 0 &&
            r.cpuUsagePercent == 0) {
            r.running = (r.overallStatus != "stopped");
            r.ready = (r.overallStatus == "ready");
        }
        return r;
    }
};

template <> struct ProtoBinding<EmbeddingResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kEmbeddingResponse;
    static void set(Envelope& env, const EmbeddingResponse& r) {
        auto* o = env.mutable_embedding_response();
        for (float f : r.embedding)
            o->add_embedding(f);
        o->set_dimensions(static_cast<uint64_t>(r.dimensions));
        o->set_model_used(r.modelUsed);
        o->set_processing_time_ms(r.processingTimeMs);
    }
    static EmbeddingResponse get(const Envelope& env) {
        const auto& i = env.embedding_response();
        EmbeddingResponse r{};
        reserve_from_proto_size(r.embedding, i.embedding_size());
        for (float f : i.embedding())
            r.embedding.push_back(f);
        r.dimensions = i.dimensions();
        r.modelUsed = i.model_used();
        r.processingTimeMs = i.processing_time_ms();
        return r;
    }
};

template <> struct ProtoBinding<BatchEmbeddingResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kBatchEmbeddingResponse;
    static void set(Envelope& env, const BatchEmbeddingResponse& r) {
        auto* o = env.mutable_batch_embedding_response();
        o->set_dimensions(static_cast<uint64_t>(r.dimensions));
        o->set_model_used(r.modelUsed);
        o->set_processing_time_ms(r.processingTimeMs);
        o->set_success_count(static_cast<uint64_t>(r.successCount));
        o->set_failure_count(static_cast<uint64_t>(r.failureCount));
        for (const auto& emb : r.embeddings) {
            auto* pe = o->add_embeddings();
            for (float f : emb)
                pe->add_embedding(f);
            pe->set_dimensions(static_cast<uint64_t>(r.dimensions));
            pe->set_model_used(r.modelUsed);
            pe->set_processing_time_ms(r.processingTimeMs);
        }
    }
    static BatchEmbeddingResponse get(const Envelope& env) {
        const auto& i = env.batch_embedding_response();
        BatchEmbeddingResponse r{};
        r.dimensions = i.dimensions();
        r.modelUsed = i.model_used();
        r.processingTimeMs = i.processing_time_ms();
        r.successCount = i.success_count();
        r.failureCount = i.failure_count();
        reserve_from_proto_size(r.embeddings, i.embeddings_size());
        for (const auto& pe : i.embeddings()) {
            std::vector<float> v;
            reserve_from_proto_size(v, pe.embedding_size());
            for (float f : pe.embedding())
                v.push_back(f);
            r.embeddings.emplace_back(std::move(v));
        }
        return r;
    }
};

// Streaming events
template <> struct ProtoBinding<EmbeddingEvent> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kEmbedEvent;
    static void set(Envelope& env, const EmbeddingEvent& r) {
        auto* o = env.mutable_embed_event();
        o->set_model_name(r.modelName);
        o->set_processed(static_cast<uint64_t>(r.processed));
        o->set_total(static_cast<uint64_t>(r.total));
        o->set_success(static_cast<uint64_t>(r.success));
        o->set_failure(static_cast<uint64_t>(r.failure));
        o->set_inserted(static_cast<uint64_t>(r.inserted));
        o->set_phase(r.phase);
        o->set_message(r.message);
    }
    static EmbeddingEvent get(const Envelope& env) {
        const auto& i = env.embed_event();
        EmbeddingEvent r{};
        r.modelName = i.model_name();
        r.processed = i.processed();
        r.total = i.total();
        r.success = i.success();
        r.failure = i.failure();
        r.inserted = i.inserted();
        r.phase = i.phase();
        r.message = i.message();
        return r;
    }
};

template <> struct ProtoBinding<ModelLoadEvent> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kModelLoadEvent;
    static void set(Envelope& env, const ModelLoadEvent& r) {
        auto* o = env.mutable_model_load_event();
        o->set_model_name(r.modelName);
        o->set_phase(r.phase);
        o->set_bytes_total(r.bytesTotal);
        o->set_bytes_loaded(r.bytesLoaded);
        o->set_message(r.message);
    }
    static ModelLoadEvent get(const Envelope& env) {
        const auto& i = env.model_load_event();
        ModelLoadEvent r{};
        r.modelName = i.model_name();
        r.phase = i.phase();
        r.bytesTotal = i.bytes_total();
        r.bytesLoaded = i.bytes_loaded();
        r.message = i.message();
        return r;
    }
};

template <> struct ProtoBinding<ModelLoadResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kModelLoadResponse;
    static void set(Envelope& env, const ModelLoadResponse& r) {
        auto* o = env.mutable_model_load_response();
        o->set_loaded(r.success);
        o->set_message(r.modelName);
    }
    static ModelLoadResponse get(const Envelope& env) {
        const auto& i = env.model_load_response();
        ModelLoadResponse r{};
        r.success = i.loaded();
        r.modelName = i.message();
        r.memoryUsageMb = 0;
        r.loadTimeMs = 0;
        return r;
    }
};

template <> struct ProtoBinding<ModelStatusResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kModelStatusResponse;
    static void set(Envelope& env, const ModelStatusResponse& r) {
        auto* o = env.mutable_model_status_response();
        if (!r.models.empty()) {
            o->set_model_name(r.models.front().name);
            o->set_status(r.models.front().loaded ? "loaded" : "unloaded");
        }
    }
    static ModelStatusResponse get(const Envelope& env) {
        const auto& i = env.model_status_response();
        ModelStatusResponse r{};
        if (!i.model_name().empty()) {
            ModelStatusResponse::ModelDetails d{};
            d.name = i.model_name();
            d.loaded = (i.status() == "loaded");
            r.models.push_back(std::move(d));
        }
        r.totalMemoryMb = 0;
        r.maxMemoryMb = 0;
        return r;
    }
};

// EmbedDocumentsResponse
template <> struct ProtoBinding<EmbedDocumentsResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kEmbedDocumentsResponse;
    static void set(Envelope& env, const EmbedDocumentsResponse& r) {
        auto* o = env.mutable_embed_documents_response();
        o->set_requested(static_cast<uint64_t>(r.requested));
        o->set_embedded(static_cast<uint64_t>(r.embedded));
        o->set_skipped(static_cast<uint64_t>(r.skipped));
        o->set_failed(static_cast<uint64_t>(r.failed));
    }
    static EmbedDocumentsResponse get(const Envelope& env) {
        const auto& i = env.embed_documents_response();
        EmbedDocumentsResponse r{};
        r.requested = i.requested();
        r.embedded = i.embedded();
        r.skipped = i.skipped();
        r.failed = i.failed();
        return r;
    }
};
template <> struct ProtoBinding<AddDocumentResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kAddDocumentResponse;
    static void set(Envelope& env, const AddDocumentResponse& r) {
        auto* o = env.mutable_add_document_response();
        o->set_hash(r.hash);
        o->set_message(r.message);
        o->set_path(r.path);
        o->set_documents_added(static_cast<uint64_t>(r.documentsAdded));
        o->set_documents_updated(static_cast<uint64_t>(r.documentsUpdated));
        o->set_documents_skipped(static_cast<uint64_t>(r.documentsSkipped));
        o->set_size(static_cast<uint64_t>(r.size));
        o->set_snapshot_id(r.snapshotId);
        o->set_snapshot_label(r.snapshotLabel);
    }
    static AddDocumentResponse get(const Envelope& env) {
        const auto& i = env.add_document_response();
        AddDocumentResponse r{};
        r.hash = i.hash();
        r.message = i.message();
        r.path = i.path();
        r.documentsAdded = i.documents_added();
        r.documentsUpdated = i.documents_updated();
        r.documentsSkipped = i.documents_skipped();
        r.size = i.size();
        r.snapshotId = i.snapshot_id();
        r.snapshotLabel = i.snapshot_label();
        return r;
    }
};

template <> struct ProtoBinding<GrepResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGrepResponse;
    static void set(Envelope& env, const GrepResponse& r) {
        auto* o = env.mutable_grep_response();
        o->mutable_matches()->Reserve(size_to_proto_reserve(r.matches.size()));
        for (const auto& match : r.matches) {
            auto* m = o->add_matches();
            m->set_file(match.file);
            m->set_line_number(size_to_proto_int64(match.lineNumber, "grep.match.line_number"));
            // Use bytes setter to support binary/non-UTF-8 content
            m->set_line(match.line.data(), match.line.size());
            for (const auto& before : match.contextBefore) {
                m->add_context_before(before.data(), before.size());
            }
            for (const auto& after : match.contextAfter) {
                m->add_context_after(after.data(), after.size());
            }
            m->set_match_type(match.matchType);
            m->set_confidence(match.confidence);
            m->set_hash(match.hash);
        }
        o->set_total_matches(r.totalMatches);
        o->set_files_searched(r.filesSearched);
        o->set_regex_matches(r.regexMatches);
        o->set_semantic_matches(r.semanticMatches);
        o->set_execution_time_ms(r.executionTimeMs);
        o->set_query_info(r.queryInfo);
        to_kv_pairs(r.searchStats, o->mutable_search_stats());
        set_string_list(r.filesWith, o->mutable_files_with());
        set_string_list(r.filesWithout, o->mutable_files_without());
        set_string_list(r.pathsOnly, o->mutable_paths_only());
    }
    static GrepResponse get(const Envelope& env) {
        const auto& i = env.grep_response();
        GrepResponse r{};
        reserve_from_proto_size(r.matches, i.matches_size());
        for (const auto& m : i.matches()) {
            GrepMatch match{};
            match.file = m.file();
            match.lineNumber = m.line_number();
            // Preserve raw bytes for binary-safe output
            match.line.assign(m.line().data(), m.line().size());
            for (const auto& before : m.context_before()) {
                match.contextBefore.emplace_back(before.data(), before.size());
            }
            for (const auto& after : m.context_after()) {
                match.contextAfter.emplace_back(after.data(), after.size());
            }
            match.matchType = m.match_type();
            match.confidence = m.confidence();
            match.hash = m.hash();
            r.matches.push_back(std::move(match));
        }
        r.totalMatches = i.total_matches();
        r.filesSearched = i.files_searched();
        r.regexMatches = i.regex_matches();
        r.semanticMatches = i.semantic_matches();
        r.executionTimeMs = i.execution_time_ms();
        r.queryInfo = i.query_info();
        r.searchStats = from_kv_pairs(i.search_stats());
        r.filesWith = get_string_list(i.files_with());
        r.filesWithout = get_string_list(i.files_without());
        r.pathsOnly = get_string_list(i.paths_only());
        return r;
    }
};

// --------------------------- Plugin: Responses ---------------------------
template <> struct ProtoBinding<PluginScanResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginScanResponse;
    static void set(Envelope& env, const PluginScanResponse& r) {
        auto* o = env.mutable_plugin_scan_response();
        for (const auto& pr : r.plugins) {
            auto* rec = o->add_plugins();
            rec->set_name(pr.name);
            rec->set_version(pr.version);
            rec->set_abi_version(pr.abiVersion);
            rec->set_path(pr.path);
            rec->set_manifest_json(pr.manifestJson);
            set_string_list(pr.interfaces, rec->mutable_interfaces());
        }
    }
    static PluginScanResponse get(const Envelope& env) {
        const auto& i = env.plugin_scan_response();
        PluginScanResponse r{};
        reserve_from_proto_size(r.plugins, i.plugins_size());
        for (const auto& rec : i.plugins()) {
            PluginRecord pr{};
            pr.name = rec.name();
            pr.version = rec.version();
            pr.abiVersion = rec.abi_version();
            pr.path = rec.path();
            pr.manifestJson = rec.manifest_json();
            pr.interfaces = get_string_list(rec.interfaces());
            r.plugins.emplace_back(std::move(pr));
        }
        return r;
    }
};

template <> struct ProtoBinding<PluginLoadResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginLoadResponse;
    static void set(Envelope& env, const PluginLoadResponse& r) {
        auto* o = env.mutable_plugin_load_response();
        o->set_loaded(r.loaded);
        o->set_message(r.message);
        auto* rec = o->mutable_record();
        rec->set_name(r.record.name);
        rec->set_version(r.record.version);
        rec->set_abi_version(r.record.abiVersion);
        rec->set_path(r.record.path);
        rec->set_manifest_json(r.record.manifestJson);
        set_string_list(r.record.interfaces, rec->mutable_interfaces());
    }
    static PluginLoadResponse get(const Envelope& env) {
        const auto& i = env.plugin_load_response();
        PluginLoadResponse r{};
        r.loaded = i.loaded();
        r.message = i.message();
        const auto& rec = i.record();
        r.record.name = rec.name();
        r.record.version = rec.version();
        r.record.abiVersion = rec.abi_version();
        r.record.path = rec.path();
        r.record.manifestJson = rec.manifest_json();
        r.record.interfaces = get_string_list(rec.interfaces());
        return r;
    }
};

template <> struct ProtoBinding<PluginTrustListResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPluginTrustListResponse;
    static void set(Envelope& env, const PluginTrustListResponse& r) {
        auto* o = env.mutable_plugin_trust_list_response();
        set_string_list(r.paths, o->mutable_paths());
    }
    static PluginTrustListResponse get(const Envelope& env) {
        const auto& i = env.plugin_trust_list_response();
        PluginTrustListResponse r{};
        r.paths = get_string_list(i.paths());
        return r;
    }
};

template <> struct ProtoBinding<UpdateDocumentResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kUpdateDocumentResponse;
    static void set(Envelope& env, const UpdateDocumentResponse& r) {
        auto* o = env.mutable_update_document_response();
        YAMS_SET_UTF8(o, hash, r.hash);
        o->set_updated(r.contentUpdated || r.metadataUpdated || r.tagsUpdated);
        o->set_content_updated(r.contentUpdated);
        o->set_metadata_updated(r.metadataUpdated);
        o->set_tags_updated(r.tagsUpdated);
        o->set_updates_applied(r.updatesApplied);
        o->set_tags_added(r.tagsAdded);
        o->set_tags_removed(r.tagsRemoved);
    }
    static UpdateDocumentResponse get(const Envelope& env) {
        UpdateDocumentResponse r{};
        const auto& i = env.update_document_response();
        r.hash = i.hash();
        r.contentUpdated = i.content_updated();
        r.metadataUpdated = i.metadata_updated();
        r.tagsUpdated = i.tags_updated();
        r.updatesApplied = i.updates_applied();
        r.tagsAdded = i.tags_added();
        r.tagsRemoved = i.tags_removed();
        if (!r.contentUpdated && !r.metadataUpdated && !r.tagsUpdated) {
            r.contentUpdated = i.updated();
        }
        return r;
    }
};

template <> struct ProtoBinding<GetStatsResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGetStatsResponse;
    static void set(Envelope& env, const GetStatsResponse& r) {
        auto* o = env.mutable_get_stats_response();
        // Best-effort: provide JSON string and preserve additionalStats keys inside it
        std::string jstr = "{}";
        if (auto it = r.additionalStats.find("json"); it != r.additionalStats.end())
            jstr = it->second;
        nlohmann::json j = nlohmann::json::parse(jstr, nullptr, false);
        if (j.is_discarded())
            j = nlohmann::json::object();
        for (const auto& [key, value] : r.additionalStats) {
            if (key == "json")
                continue;
            if (key == "plugins_json") {
                // Preserve historical behavior: embed plugin list as JSON when possible.
                nlohmann::json pj = nlohmann::json::parse(value, nullptr, false);
                if (!pj.is_discarded())
                    j[key] = pj;
                else
                    j[key] = value;
                continue;
            }
            j[key] = value;
        }
        o->set_json(j.dump());
        // Populate numeric fields alongside JSON so non-JSON clients don't see zeros
        o->set_total_documents(static_cast<uint64_t>(r.totalDocuments));
        o->set_total_size(static_cast<uint64_t>(r.totalSize));
        o->set_indexed_documents(static_cast<uint64_t>(r.indexedDocuments));
        o->set_vector_index_size(static_cast<uint64_t>(r.vectorIndexSize));
        o->set_compression_ratio(r.compressionRatio);
    }
    static GetStatsResponse get(const Envelope& env) {
        GetStatsResponse r{};
        const auto& g = env.get_stats_response();
        if (!g.json().empty()) {
            r.additionalStats["json"] = g.json();
            // Extract all embedded additional stats
            nlohmann::json j = nlohmann::json::parse(g.json(), nullptr, false);
            if (!j.is_discarded() && j.is_object()) {
                for (auto it = j.begin(); it != j.end(); ++it) {
                    const auto& key = it.key();
                    const auto& value = it.value();
                    if (value.is_string())
                        r.additionalStats[key] = value.get<std::string>();
                    else
                        r.additionalStats[key] = value.dump();
                }
            }
        }
        // Also hydrate numeric fields for non-JSON consumers
        r.totalDocuments = static_cast<size_t>(g.total_documents());
        r.totalSize = static_cast<size_t>(g.total_size());
        r.indexedDocuments = static_cast<size_t>(g.indexed_documents());
        r.vectorIndexSize = static_cast<size_t>(g.vector_index_size());
        r.compressionRatio = g.compression_ratio();
        return r;
    }
};

template <> struct ProtoBinding<DownloadResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kDownloadResponse;
    static void set(Envelope& env, const DownloadResponse& r) {
        auto* o = env.mutable_download_response();
        YAMS_SET_UTF8(o, url, r.url);
        YAMS_SET_UTF8(o, path, r.localPath);
        YAMS_SET_UTF8(o, hash, r.hash);
        YAMS_SET_UTF8(o, job_id, r.jobId);
        YAMS_SET_UTF8(o, state, r.state);
        o->set_created_at_ms(r.createdAtMs);
        o->set_updated_at_ms(r.updatedAtMs);
        o->set_size(static_cast<uint64_t>(r.size));
        o->set_success(r.success);
        YAMS_SET_UTF8(o, error, r.error);
    }
    static DownloadResponse get(const Envelope& env) {
        const auto& i = env.download_response();
        DownloadResponse r{};
        r.url = i.url();
        r.localPath = i.path();
        r.hash = i.hash();
        r.jobId = i.job_id();
        r.state = i.state();
        r.createdAtMs = i.created_at_ms();
        r.updatedAtMs = i.updated_at_ms();
        r.size = i.size();
        r.success = i.success();
        r.error = i.error();
        return r;
    }
};

template <> struct ProtoBinding<ListDownloadJobsResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListDownloadJobsResponse;
    static void set(Envelope& env, const ListDownloadJobsResponse& r) {
        auto* o = env.mutable_list_download_jobs_response();
        for (const auto& job : r.jobs) {
            auto* item = o->add_jobs();
            YAMS_SET_UTF8(item, url, job.url);
            YAMS_SET_UTF8(item, path, job.localPath);
            YAMS_SET_UTF8(item, hash, job.hash);
            YAMS_SET_UTF8(item, job_id, job.jobId);
            YAMS_SET_UTF8(item, state, job.state);
            item->set_created_at_ms(job.createdAtMs);
            item->set_updated_at_ms(job.updatedAtMs);
            item->set_size(static_cast<uint64_t>(job.size));
            item->set_success(job.success);
            YAMS_SET_UTF8(item, error, job.error);
        }
    }
    static ListDownloadJobsResponse get(const Envelope& env) {
        const auto& i = env.list_download_jobs_response();
        ListDownloadJobsResponse r{};
        reserve_from_proto_size(r.jobs, i.jobs_size());
        for (const auto& item : i.jobs()) {
            DownloadResponse job{};
            job.url = item.url();
            job.localPath = item.path();
            job.hash = item.hash();
            job.jobId = item.job_id();
            job.state = item.state();
            job.createdAtMs = item.created_at_ms();
            job.updatedAtMs = item.updated_at_ms();
            job.size = item.size();
            job.success = item.success();
            job.error = item.error();
            r.jobs.push_back(std::move(job));
        }
        return r;
    }
};

template <> struct ProtoBinding<DeleteResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kDeleteResponse;
    static void set(Envelope& env, const DeleteResponse& r) {
        auto* o = env.mutable_delete_response();
        o->set_success(r.successCount > 0);
        o->set_count(static_cast<uint64_t>(r.successCount));
        o->set_dry_run(r.dryRun);
        o->set_failure_count(static_cast<uint64_t>(r.failureCount));
        for (const auto& result : r.results) {
            auto* item = o->add_results();
            item->set_name(result.name);
            item->set_hash(result.hash);
            item->set_success(result.success);
            item->set_error(result.error);
            item->set_error_code(static_cast<std::int32_t>(result.errorCode));
        }
    }
    static DeleteResponse get(const Envelope& env) {
        const auto& i = env.delete_response();
        DeleteResponse r{};
        r.dryRun = i.dry_run();
        r.successCount = i.count();
        r.failureCount = i.failure_count();
        r.results.reserve(static_cast<std::size_t>(i.results_size()));
        for (const auto& item : i.results()) {
            DeleteResponse::DeleteResult result;
            result.name = item.name();
            result.hash = item.hash();
            result.success = item.success();
            result.error = item.error();
            result.errorCode = static_cast<ErrorCode>(item.error_code());
            r.results.push_back(result);
        }
        return r;
    }
};

// --- Session / Cat bindings (must appear after ProtoBinding primary template) ---
template <> struct ProtoBinding<CatRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kCatRequest;
    static void set(Envelope& env, const CatRequest& r) {
        auto* o = env.mutable_cat_request();
        o->set_hash(r.hash);
        o->set_name(r.name);
    }
    static CatRequest get(const Envelope& env) {
        const auto& i = env.cat_request();
        CatRequest r{};
        r.hash = i.hash();
        r.name = i.name();
        return r;
    }
};

template <> struct ProtoBinding<CatResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kCatResponse;
    static void set(Envelope& env, const CatResponse& r) {
        auto* o = env.mutable_cat_response();
        o->set_hash(r.hash);
        o->set_name(r.name);
        o->set_content(r.content);
        o->set_size(r.size);
        o->set_has_content(r.hasContent);
    }
    static CatResponse get(const Envelope& env) {
        const auto& i = env.cat_response();
        CatResponse r{};
        r.hash = i.hash();
        r.name = i.name();
        r.content = i.content();
        r.size = i.size();
        r.hasContent = i.has_content();
        return r;
    }
};

template <> struct ProtoBinding<UseSessionRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kUseSessionRequest;
    static void set(Envelope& env, const UseSessionRequest& r) {
        auto* o = env.mutable_use_session_request();
        o->set_session_name(r.session_name);
    }
    static UseSessionRequest get(const Envelope& env) {
        const auto& i = env.use_session_request();
        UseSessionRequest r{};
        r.session_name = i.session_name();
        return r;
    }
};

template <> struct ProtoBinding<FileHistoryRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kFileHistoryRequest;
    static void set(Envelope& env, const FileHistoryRequest& r) {
        auto* o = env.mutable_file_history_request();
        o->set_filepath(r.filepath);
    }
    static FileHistoryRequest get(const Envelope& env) {
        const auto& i = env.file_history_request();
        FileHistoryRequest r{};
        r.filepath = i.filepath();
        return r;
    }
};

template <> struct ProtoBinding<FileHistoryResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kFileHistoryResponse;
    static void set(Envelope& env, const FileHistoryResponse& r) {
        auto* o = env.mutable_file_history_response();
        o->set_filepath(r.filepath);
        for (const auto& version : r.versions) {
            auto* v = o->add_versions();
            v->set_snapshot_id(version.snapshotId);
            v->set_hash(version.hash);
            v->set_size(version.size);
            v->set_indexed_timestamp(version.indexedTimestamp);
            v->set_version(version.version);
        }
        o->set_total_versions(r.totalVersions);
        o->set_found(r.found);
        o->set_message(r.message);
    }
    static FileHistoryResponse get(const Envelope& env) {
        const auto& i = env.file_history_response();
        FileHistoryResponse r{};
        r.filepath = i.filepath();
        reserve_from_proto_size(r.versions, i.versions_size());
        for (const auto& v : i.versions()) {
            FileVersion fv;
            fv.snapshotId = v.snapshot_id();
            fv.hash = v.hash();
            fv.size = v.size();
            fv.indexedTimestamp = v.indexed_timestamp();
            fv.version = v.version();
            r.versions.push_back(std::move(fv));
        }
        r.totalVersions = i.total_versions();
        r.found = i.found();
        r.message = i.message();
        return r;
    }
};

template <> struct ProtoBinding<PruneRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPruneRequest;
    static void set(Envelope& env, const PruneRequest& r) {
        auto* o = env.mutable_prune_request();
        set_string_list(r.categories, o->mutable_categories());
        set_string_list(r.extensions, o->mutable_extensions());
        o->set_older_than(r.olderThan);
        o->set_larger_than(r.largerThan);
        o->set_smaller_than(r.smallerThan);
        set_string_list(r.excludePatterns, o->mutable_exclude_patterns());
        o->set_dry_run(r.dryRun);
        o->set_verbose(r.verbose);
    }
    static PruneRequest get(const Envelope& env) {
        const auto& i = env.prune_request();
        PruneRequest r{};
        r.categories = get_string_list(i.categories());
        r.extensions = get_string_list(i.extensions());
        r.olderThan = i.older_than();
        r.largerThan = i.larger_than();
        r.smallerThan = i.smaller_than();
        r.excludePatterns = get_string_list(i.exclude_patterns());
        r.dryRun = i.dry_run();
        r.verbose = i.verbose();
        return r;
    }
};

template <> struct ProtoBinding<PruneResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kPruneResponse;
    static void set(Envelope& env, const PruneResponse& r) {
        auto* o = env.mutable_prune_response();
        o->set_files_deleted(r.filesDeleted);
        o->set_files_failed(r.filesFailed);
        o->set_total_bytes_freed(r.totalBytesFreed);
        for (const auto& [cat, count] : r.categoryCounts) {
            (*o->mutable_category_counts())[cat] = count;
        }
        for (const auto& [cat, size] : r.categorySizes) {
            (*o->mutable_category_sizes())[cat] = size;
        }
        set_string_list(r.deletedPaths, o->mutable_deleted_paths());
        set_string_list(r.failedPaths, o->mutable_failed_paths());
        o->set_error_message(r.errorMessage);
        o->set_status_message(r.statusMessage);
    }
    static PruneResponse get(const Envelope& env) {
        const auto& i = env.prune_response();
        PruneResponse r{};
        r.filesDeleted = i.files_deleted();
        r.filesFailed = i.files_failed();
        r.totalBytesFreed = i.total_bytes_freed();
        for (const auto& [cat, count] : i.category_counts()) {
            r.categoryCounts[cat] = count;
        }
        for (const auto& [cat, size] : i.category_sizes()) {
            r.categorySizes[cat] = size;
        }
        r.deletedPaths = get_string_list(i.deleted_paths());
        r.failedPaths = get_string_list(i.failed_paths());
        r.errorMessage = i.error_message();
        r.statusMessage = i.status_message();
        return r;
    }
};

template <> struct ProtoBinding<GraphRepairRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphRepairRequest;
    static void set(Envelope& env, const GraphRepairRequest& r) {
        auto* o = env.mutable_graph_repair_request();
        o->set_dry_run(r.dryRun);
    }
    static GraphRepairRequest get(const Envelope& env) {
        const auto& i = env.graph_repair_request();
        GraphRepairRequest r{};
        r.dryRun = i.dry_run();
        return r;
    }
};

template <> struct ProtoBinding<GraphRepairResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphRepairResponse;
    static void set(Envelope& env, const GraphRepairResponse& r) {
        auto* o = env.mutable_graph_repair_response();
        o->set_nodes_created(r.nodesCreated);
        o->set_nodes_updated(r.nodesUpdated);
        o->set_edges_created(r.edgesCreated);
        o->set_errors(r.errors);
        set_string_list(r.issues, o->mutable_issues());
        o->set_dry_run(r.dryRun);
    }
    static GraphRepairResponse get(const Envelope& env) {
        const auto& i = env.graph_repair_response();
        GraphRepairResponse r{};
        r.nodesCreated = i.nodes_created();
        r.nodesUpdated = i.nodes_updated();
        r.edgesCreated = i.edges_created();
        r.errors = i.errors();
        r.issues = get_string_list(i.issues());
        r.dryRun = i.dry_run();
        return r;
    }
};

// KG ingest and scoped removal. KgIngest had a protobuf schema but no binding, so it could
// not cross the socket transport.
template <> struct ProtoBinding<KgIngestRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kKgIngestRequest;
    static void set(Envelope& env, const KgIngestRequest& r) {
        auto* o = env.mutable_kg_ingest_request();
        o->mutable_nodes()->Reserve(static_cast<int>(r.nodes.size()));
        for (const auto& n : r.nodes) {
            auto* wire = o->add_nodes();
            wire->set_node_key(n.nodeKey);
            wire->set_label(n.label);
            wire->set_type(n.type);
            wire->set_properties(n.properties);
        }
        o->mutable_edges()->Reserve(static_cast<int>(r.edges.size()));
        for (const auto& e : r.edges) {
            auto* wire = o->add_edges();
            wire->set_src_node_key(e.srcNodeKey);
            wire->set_dst_node_key(e.dstNodeKey);
            wire->set_relation(e.relation);
            wire->set_weight(e.weight);
            wire->set_properties(e.properties);
        }
        o->mutable_aliases()->Reserve(static_cast<int>(r.aliases.size()));
        for (const auto& a : r.aliases) {
            auto* wire = o->add_aliases();
            wire->set_node_key(a.nodeKey);
            wire->set_alias(a.alias);
            wire->set_source(a.source);
            wire->set_confidence(a.confidence);
        }
        o->set_document_hash(r.documentHash);
        o->set_skip_existing_nodes(r.skipExistingNodes);
        o->set_skip_existing_edges(r.skipExistingEdges);
        o->set_ns(r.ns);
    }
    static KgIngestRequest get(const Envelope& env) {
        const auto& i = env.kg_ingest_request();
        KgIngestRequest r{};
        r.nodes.reserve(static_cast<std::size_t>(i.nodes_size()));
        for (const auto& n : i.nodes()) {
            r.nodes.push_back(KgIngestNode{n.node_key(), n.label(), n.type(), n.properties()});
        }
        r.edges.reserve(static_cast<std::size_t>(i.edges_size()));
        for (const auto& e : i.edges()) {
            r.edges.push_back(KgIngestEdge{e.src_node_key(), e.dst_node_key(), e.relation(),
                                           e.weight(), e.properties()});
        }
        r.aliases.reserve(static_cast<std::size_t>(i.aliases_size()));
        for (const auto& a : i.aliases()) {
            r.aliases.push_back(KgIngestAlias{a.node_key(), a.alias(), a.source(), a.confidence()});
        }
        r.documentHash = i.document_hash();
        r.skipExistingNodes = i.skip_existing_nodes();
        r.skipExistingEdges = i.skip_existing_edges();
        r.ns = i.ns();
        return r;
    }
};

template <> struct ProtoBinding<KgIngestResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kKgIngestResponse;
    static void set(Envelope& env, const KgIngestResponse& r) {
        auto* o = env.mutable_kg_ingest_response();
        o->set_nodes_inserted(r.nodesInserted);
        o->set_nodes_skipped(r.nodesSkipped);
        o->set_edges_inserted(r.edgesInserted);
        o->set_edges_skipped(r.edgesSkipped);
        o->set_aliases_inserted(r.aliasesInserted);
        o->set_aliases_skipped(r.aliasesSkipped);
        set_string_list(r.errors, o->mutable_errors());
        o->set_success(r.success);
        o->set_nodes_updated(r.nodesUpdated);
        o->set_edges_updated(r.edgesUpdated);
        for (const auto& edge : r.unresolvedEdges) {
            auto* wire = o->add_unresolved_edges();
            wire->set_src_node_key(edge.srcNodeKey);
            wire->set_dst_node_key(edge.dstNodeKey);
            wire->set_relation(edge.relation);
            wire->set_src_missing(edge.srcMissing);
            wire->set_dst_missing(edge.dstMissing);
        }
        o->set_aliases_updated(r.aliasesUpdated);
        for (const auto& c : r.nsConflicts) {
            auto* wire = o->add_ns_conflicts();
            wire->set_kind(c.kind);
            wire->set_node_key(c.nodeKey);
            wire->set_src_node_key(c.srcNodeKey);
            wire->set_dst_node_key(c.dstNodeKey);
            wire->set_relation(c.relation);
            wire->set_existing_ns(c.existingNs);
            wire->set_requested_ns(c.requestedNs);
            wire->set_reason(c.reason);
        }
    }
    static KgIngestResponse get(const Envelope& env) {
        const auto& i = env.kg_ingest_response();
        KgIngestResponse r{};
        r.nodesInserted = i.nodes_inserted();
        r.nodesSkipped = i.nodes_skipped();
        r.edgesInserted = i.edges_inserted();
        r.edgesSkipped = i.edges_skipped();
        r.aliasesInserted = i.aliases_inserted();
        r.aliasesSkipped = i.aliases_skipped();
        r.errors = get_string_list(i.errors());
        r.success = i.success();
        r.nodesUpdated = i.nodes_updated();
        r.edgesUpdated = i.edges_updated();
        r.unresolvedEdges.reserve(static_cast<std::size_t>(i.unresolved_edges_size()));
        for (const auto& edge : i.unresolved_edges()) {
            r.unresolvedEdges.push_back(
                KgIngestUnresolvedEdge{edge.src_node_key(), edge.dst_node_key(), edge.relation(),
                                       edge.src_missing(), edge.dst_missing()});
        }
        r.aliasesUpdated = i.aliases_updated();
        r.nsConflicts.reserve(static_cast<std::size_t>(i.ns_conflicts_size()));
        for (const auto& c : i.ns_conflicts()) {
            r.nsConflicts.push_back(
                KgIngestNsConflict{c.kind(), c.node_key(), c.src_node_key(), c.dst_node_key(),
                                   c.relation(), c.existing_ns(), c.requested_ns(), c.reason()});
        }
        return r;
    }
};

template <> struct ProtoBinding<KgRemoveRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kKgRemoveRequest;
    static void set(Envelope& env, const KgRemoveRequest& r) {
        auto* o = env.mutable_kg_remove_request();
        o->set_ns(r.ns);
        o->set_relation(r.relation);
        o->set_dry_run(r.dryRun);
        o->set_include_foreign_edges(r.includeForeignEdges);
    }
    static KgRemoveRequest get(const Envelope& env) {
        const auto& i = env.kg_remove_request();
        KgRemoveRequest r{};
        r.ns = i.ns();
        r.relation = i.relation();
        r.dryRun = i.dry_run();
        r.includeForeignEdges = i.include_foreign_edges();
        return r;
    }
};

template <> struct ProtoBinding<KgRemoveResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kKgRemoveResponse;
    static void set(Envelope& env, const KgRemoveResponse& r) {
        auto* o = env.mutable_kg_remove_response();
        o->set_nodes_removed(r.nodesRemoved);
        o->set_edges_removed(r.edgesRemoved);
        o->set_dry_run(r.dryRun);
        o->set_foreign_edges_removed(r.foreignEdgesRemoved);
        o->set_refused(r.refused);
    }
    static KgRemoveResponse get(const Envelope& env) {
        const auto& i = env.kg_remove_response();
        KgRemoveResponse r{};
        r.nodesRemoved = i.nodes_removed();
        r.edgesRemoved = i.edges_removed();
        r.dryRun = i.dry_run();
        r.foreignEdgesRemoved = i.foreign_edges_removed();
        r.refused = i.refused();
        return r;
    }
};

template <> struct ProtoBinding<GraphLinkRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphLinkRequest;
    static void set(Envelope& env, const GraphLinkRequest& r) {
        auto* o = env.mutable_graph_link_request();
        YAMS_SET_UTF8(o, src, r.src);
        YAMS_SET_UTF8(o, dst, r.dst);
        YAMS_SET_UTF8(o, relation, r.relation);
        o->set_weight(r.weight);
        YAMS_SET_UTF8(o, ns, r.ns);
        YAMS_SET_UTF8(o, note, r.note);
        o->mutable_properties()->Reserve(static_cast<int>(r.properties.size()));
        for (const auto& [key, value] : r.properties) {
            auto* kv = o->add_properties();
            YAMS_SET_UTF8(kv, key, key);
            YAMS_SET_UTF8(kv, value, value);
        }
        YAMS_SET_UTF8(o, cwd, r.cwd);
    }
    static GraphLinkRequest get(const Envelope& env) {
        const auto& i = env.graph_link_request();
        GraphLinkRequest r{};
        r.src = i.src();
        r.dst = i.dst();
        r.relation = i.relation();
        r.weight = i.has_weight() ? i.weight() : 1.0f;
        r.ns = i.ns();
        r.note = i.note();
        reserve_from_proto_size(r.properties, i.properties_size());
        for (const auto& kv : i.properties()) {
            r.properties.emplace_back(kv.key(), kv.value());
        }
        r.cwd = i.cwd();
        return r;
    }
};

template <> struct ProtoBinding<GraphLinkResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphLinkResponse;
    static void set(Envelope& env, const GraphLinkResponse& r) {
        auto* o = env.mutable_graph_link_response();
        YAMS_SET_UTF8(o, src_node_key, r.srcNodeKey);
        YAMS_SET_UTF8(o, dst_node_key, r.dstNodeKey);
        YAMS_SET_UTF8(o, relation, r.relation);
        o->set_weight(r.weight);
        YAMS_SET_UTF8(o, ns, r.ns);
        o->set_success(r.success);
        o->set_inserted(r.inserted);
        o->set_updated(r.updated);
        o->set_skipped(r.skipped);
        o->set_nodes_inserted(r.nodesInserted);
        o->set_nodes_updated(r.nodesUpdated);
        o->set_nodes_skipped(r.nodesSkipped);
        for (const auto& c : r.nsConflicts) {
            auto* wire = o->add_ns_conflicts();
            YAMS_SET_UTF8(wire, kind, c.kind);
            YAMS_SET_UTF8(wire, node_key, c.nodeKey);
            YAMS_SET_UTF8(wire, src_node_key, c.srcNodeKey);
            YAMS_SET_UTF8(wire, dst_node_key, c.dstNodeKey);
            YAMS_SET_UTF8(wire, relation, c.relation);
            YAMS_SET_UTF8(wire, existing_ns, c.existingNs);
            YAMS_SET_UTF8(wire, requested_ns, c.requestedNs);
            YAMS_SET_UTF8(wire, reason, c.reason);
        }
        for (const auto& edge : r.unresolvedEdges) {
            auto* wire = o->add_unresolved_edges();
            YAMS_SET_UTF8(wire, src_node_key, edge.srcNodeKey);
            YAMS_SET_UTF8(wire, dst_node_key, edge.dstNodeKey);
            YAMS_SET_UTF8(wire, relation, edge.relation);
            wire->set_src_missing(edge.srcMissing);
            wire->set_dst_missing(edge.dstMissing);
        }
        YAMS_SET_UTF8(o, properties_json, r.propertiesJson);
    }
    static GraphLinkResponse get(const Envelope& env) {
        const auto& i = env.graph_link_response();
        GraphLinkResponse r{};
        r.srcNodeKey = i.src_node_key();
        r.dstNodeKey = i.dst_node_key();
        r.relation = i.relation();
        r.weight = i.weight();
        r.ns = i.ns();
        r.success = i.success();
        r.inserted = i.inserted();
        r.updated = i.updated();
        r.skipped = i.skipped();
        r.nodesInserted = i.nodes_inserted();
        r.nodesUpdated = i.nodes_updated();
        r.nodesSkipped = i.nodes_skipped();
        reserve_from_proto_size(r.nsConflicts, i.ns_conflicts_size());
        for (const auto& c : i.ns_conflicts()) {
            r.nsConflicts.push_back(
                KgIngestNsConflict{c.kind(), c.node_key(), c.src_node_key(), c.dst_node_key(),
                                   c.relation(), c.existing_ns(), c.requested_ns(), c.reason()});
        }
        reserve_from_proto_size(r.unresolvedEdges, i.unresolved_edges_size());
        for (const auto& edge : i.unresolved_edges()) {
            r.unresolvedEdges.push_back(
                KgIngestUnresolvedEdge{edge.src_node_key(), edge.dst_node_key(), edge.relation(),
                                       edge.src_missing(), edge.dst_missing()});
        }
        r.propertiesJson = i.properties_json();
        return r;
    }
};

template <> struct ProtoBinding<GraphUnlinkRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphUnlinkRequest;
    static void set(Envelope& env, const GraphUnlinkRequest& r) {
        auto* o = env.mutable_graph_unlink_request();
        YAMS_SET_UTF8(o, src, r.src);
        YAMS_SET_UTF8(o, dst, r.dst);
        YAMS_SET_UTF8(o, relation, r.relation);
        YAMS_SET_UTF8(o, ns, r.ns);
        o->set_dry_run(r.dryRun);
        YAMS_SET_UTF8(o, cwd, r.cwd);
    }
    static GraphUnlinkRequest get(const Envelope& env) {
        const auto& i = env.graph_unlink_request();
        GraphUnlinkRequest r{};
        r.src = i.src();
        r.dst = i.dst();
        r.relation = i.relation();
        r.ns = i.ns();
        r.dryRun = i.dry_run();
        r.cwd = i.cwd();
        return r;
    }
};

template <> struct ProtoBinding<GraphUnlinkResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphUnlinkResponse;
    static void set(Envelope& env, const GraphUnlinkResponse& r) {
        auto* o = env.mutable_graph_unlink_response();
        YAMS_SET_UTF8(o, src_node_key, r.srcNodeKey);
        YAMS_SET_UTF8(o, dst_node_key, r.dstNodeKey);
        YAMS_SET_UTF8(o, relation, r.relation);
        YAMS_SET_UTF8(o, ns, r.ns);
        o->set_matched(r.matched);
        o->set_removed(r.removed);
        o->set_refused(r.refused);
        YAMS_SET_UTF8(o, refuse_reason, r.refuseReason);
        o->set_dry_run(r.dryRun);
    }
    static GraphUnlinkResponse get(const Envelope& env) {
        const auto& i = env.graph_unlink_response();
        GraphUnlinkResponse r{};
        r.srcNodeKey = i.src_node_key();
        r.dstNodeKey = i.dst_node_key();
        r.relation = i.relation();
        r.ns = i.ns();
        r.matched = i.matched();
        r.removed = i.removed();
        r.refused = i.refused();
        r.refuseReason = i.refuse_reason();
        r.dryRun = i.dry_run();
        return r;
    }
};

template <> struct ProtoBinding<GraphValidateRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphValidateRequest;
    static void set(Envelope& env, const GraphValidateRequest& /*r*/) {
        env.mutable_graph_validate_request();
    }
    static GraphValidateRequest get(const Envelope& /*env*/) { return GraphValidateRequest{}; }
};

template <> struct ProtoBinding<GraphValidateResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphValidateResponse;
    static void set(Envelope& env, const GraphValidateResponse& r) {
        auto* o = env.mutable_graph_validate_response();
        o->set_total_nodes(r.totalNodes);
        o->set_total_edges(r.totalEdges);
        o->set_orphaned_nodes(r.orphanedNodes);
        o->set_unreachable_nodes(r.unreachableNodes);
        set_string_list(r.issues, o->mutable_issues());
    }
    static GraphValidateResponse get(const Envelope& env) {
        const auto& i = env.graph_validate_response();
        GraphValidateResponse r{};
        r.totalNodes = i.total_nodes();
        r.totalEdges = i.total_edges();
        r.orphanedNodes = i.orphaned_nodes();
        r.unreachableNodes = i.unreachable_nodes();
        r.issues = get_string_list(i.issues());
        return r;
    }
};

// --------------------------- Graph Query Bindings (PBI-009/093) ---------------------------
template <> struct ProtoBinding<GraphQueryRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphQueryRequest;
    static void set(Envelope& env, const GraphQueryRequest& r) {
        auto* o = env.mutable_graph_query_request();
        o->set_document_hash(r.documentHash);
        o->set_document_name(r.documentName);
        o->set_snapshot_id(r.snapshotId);
        o->set_node_id(r.nodeId);
        o->set_list_by_type(r.listByType);
        o->set_node_type(r.nodeType);
        o->set_node_key(r.nodeKey);
        o->set_list_types(r.listTypes);         // yams-66h
        o->set_list_relations(r.listRelations); // yams-kt5t
        o->set_search_mode(r.searchMode);       // yams-kt5t
        o->set_search_pattern(r.searchPattern); // yams-kt5t
        set_string_list(r.relationFilters, o->mutable_relation_filters());
        o->set_max_depth(r.maxDepth);
        o->set_max_results(r.maxResults);
        o->set_max_results_per_depth(r.maxResultsPerDepth);
        o->set_reverse_traversal(r.reverseTraversal);
        o->set_isolated_mode(r.isolatedMode);
        o->set_isolated_relation(r.isolatedRelation);
        o->set_scope_to_snapshot(r.scopeToSnapshot);
        o->set_offset(r.offset);
        o->set_limit(r.limit);
        o->set_include_edge_properties(r.includeEdgeProperties);
        o->set_include_node_properties(r.includeNodeProperties);
        o->set_hydrate_fully(r.hydrateFully);
        o->set_scope_path_prefix(r.scopePathPrefix);
    }
    static GraphQueryRequest get(const Envelope& env) {
        const auto& i = env.graph_query_request();
        GraphQueryRequest r{};
        r.documentHash = i.document_hash();
        r.documentName = i.document_name();
        r.snapshotId = i.snapshot_id();
        r.nodeId = i.node_id();
        r.listByType = i.list_by_type();
        r.nodeType = i.node_type();
        r.nodeKey = i.node_key();
        r.listTypes = i.list_types();         // yams-66h
        r.listRelations = i.list_relations(); // yams-kt5t
        r.searchMode = i.search_mode();       // yams-kt5t
        r.searchPattern = i.search_pattern(); // yams-kt5t
        r.relationFilters = get_string_list(i.relation_filters());
        r.maxDepth = i.max_depth();
        r.maxResults = i.max_results();
        r.maxResultsPerDepth = i.max_results_per_depth();
        r.reverseTraversal = i.reverse_traversal();
        r.isolatedMode = i.isolated_mode();
        r.isolatedRelation = i.isolated_relation();
        r.scopeToSnapshot = i.scope_to_snapshot();
        r.offset = i.offset();
        r.limit = i.limit();
        r.includeEdgeProperties = i.include_edge_properties();
        r.includeNodeProperties = i.include_node_properties();
        r.hydrateFully = i.hydrate_fully();
        r.scopePathPrefix = i.scope_path_prefix();
        return r;
    }
};

static void setGraphNodeMsg(pb::GraphNode* n, const GraphNode& node) {
    n->set_node_id(node.nodeId);
    n->set_node_key(node.nodeKey);
    n->set_label(node.label);
    n->set_type(node.type);
    n->set_document_hash(node.documentHash);
    n->set_document_path(node.documentPath);
    n->set_snapshot_id(node.snapshotId);
    n->set_distance(node.distance);
    n->set_properties(node.properties);
}

static GraphNode getGraphNodeMsg(const pb::GraphNode& node) {
    GraphNode n{};
    n.nodeId = node.node_id();
    n.nodeKey = node.node_key();
    n.label = node.label();
    n.type = node.type();
    n.documentHash = node.document_hash();
    n.documentPath = node.document_path();
    n.snapshotId = node.snapshot_id();
    n.distance = node.distance();
    n.properties = node.properties();
    return n;
}

template <> struct ProtoBinding<GraphQueryResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphQueryResponse;
    static void set(Envelope& env, const GraphQueryResponse& r) {
        auto* o = env.mutable_graph_query_response();
        setGraphNodeMsg(o->mutable_origin_node(), r.originNode);
        for (const auto& node : r.connectedNodes) {
            setGraphNodeMsg(o->add_connected_nodes(), node);
        }
        for (const auto& edge : r.edges) {
            auto* e = o->add_edges();
            e->set_edge_id(edge.edgeId);
            e->set_src_node_id(edge.srcNodeId);
            e->set_dst_node_id(edge.dstNodeId);
            e->set_relation(edge.relation);
            e->set_weight(edge.weight);
            e->set_properties(edge.properties);
        }
        o->set_total_nodes_found(r.totalNodesFound);
        o->set_total_edges_traversed(r.totalEdgesTraversed);
        o->set_truncated(r.truncated);
        o->set_max_depth_reached(r.maxDepthReached);
        o->set_query_time_ms(r.queryTimeMs);
        o->set_kg_available(r.kgAvailable);
        o->set_warning(r.warning);
        for (const auto& [type, count] : r.nodeTypeCounts) {
            auto* tc = o->add_node_type_counts();
            tc->set_type(type);
            tc->set_count(count);
        }
        for (const auto& [relation, count] : r.relationTypeCounts) {
            auto* rc = o->add_relation_type_counts();
            rc->set_relation(relation);
            rc->set_count(count);
        }
    }
    static GraphQueryResponse get(const Envelope& env) {
        const auto& i = env.graph_query_response();
        GraphQueryResponse r{};
        r.originNode = getGraphNodeMsg(i.origin_node());
        reserve_from_proto_size(r.connectedNodes, i.connected_nodes_size());
        for (const auto& node : i.connected_nodes()) {
            r.connectedNodes.push_back(getGraphNodeMsg(node));
        }
        reserve_from_proto_size(r.edges, i.edges_size());
        for (const auto& edge : i.edges()) {
            GraphEdge e{};
            e.edgeId = edge.edge_id();
            e.srcNodeId = edge.src_node_id();
            e.dstNodeId = edge.dst_node_id();
            e.relation = edge.relation();
            e.weight = edge.weight();
            e.properties = edge.properties();
            r.edges.push_back(std::move(e));
        }
        r.totalNodesFound = i.total_nodes_found();
        r.totalEdgesTraversed = i.total_edges_traversed();
        r.truncated = i.truncated();
        r.maxDepthReached = i.max_depth_reached();
        r.queryTimeMs = i.query_time_ms();
        r.kgAvailable = i.kg_available();
        r.warning = i.warning();
        reserve_from_proto_size(r.nodeTypeCounts, i.node_type_counts_size());
        for (const auto& tc : i.node_type_counts()) {
            r.nodeTypeCounts.emplace_back(tc.type(), tc.count());
        }
        reserve_from_proto_size(r.relationTypeCounts, i.relation_type_counts_size());
        for (const auto& rc : i.relation_type_counts()) {
            r.relationTypeCounts.emplace_back(rc.relation(), rc.count());
        }
        return r;
    }
};

template <> struct ProtoBinding<GraphExploreRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphExploreRequest;
    static void set(Envelope& env, const GraphExploreRequest& r) {
        auto* o = env.mutable_graph_explore_request();
        o->set_query(r.query);
        o->set_max_files(r.maxFiles);
        o->set_max_symbols(r.maxSymbols);
        o->set_max_total_chars(r.maxTotalChars);
        o->set_max_chars_per_file(r.maxCharsPerFile);
        o->set_max_snippet_lines(r.maxSnippetLines);
        o->set_include_line_numbers(r.includeLineNumbers);
        o->set_include_relationships(r.includeRelationships);
        o->set_include_code(r.includeCode);
        o->set_include_tests(r.includeTests);
        o->set_scope_path_prefix(r.scopePathPrefix);
    }
    static GraphExploreRequest get(const Envelope& env) {
        const auto& i = env.graph_explore_request();
        GraphExploreRequest r{};
        r.query = i.query();
        r.maxFiles = i.max_files();
        r.maxSymbols = i.max_symbols();
        r.maxTotalChars = i.max_total_chars();
        r.maxCharsPerFile = i.max_chars_per_file();
        r.maxSnippetLines = i.max_snippet_lines();
        r.includeLineNumbers = i.include_line_numbers();
        r.includeRelationships = i.include_relationships();
        r.includeCode = i.include_code();
        r.includeTests = i.include_tests();
        r.scopePathPrefix = i.scope_path_prefix();
        return r;
    }
};

// Shared helpers for the graph navigation bindings (reuse GraphExplore sub-messages).
static void setGraphSymbolMsg(pb::GraphExploreSymbol* o, const GraphExploreSymbol& r) {
    o->set_node_key(r.nodeKey);
    o->set_label(r.label);
    o->set_qualified_name(r.qualifiedName);
    o->set_kind(r.kind);
    o->set_file_path(r.filePath);
    o->set_has_start_line(r.startLine.has_value());
    if (r.startLine)
        o->set_start_line(*r.startLine);
    o->set_has_end_line(r.endLine.has_value());
    if (r.endLine)
        o->set_end_line(*r.endLine);
    o->set_score(r.score);
    o->set_exact_match(r.exactMatch);
    o->set_generated_or_cache(r.generatedOrCache);
    o->set_test_file(r.testFile);
}

static GraphExploreSymbol getGraphSymbolMsg(const pb::GraphExploreSymbol& i) {
    GraphExploreSymbol r{};
    r.nodeKey = i.node_key();
    r.label = i.label();
    r.qualifiedName = i.qualified_name();
    r.kind = i.kind();
    r.filePath = i.file_path();
    if (i.has_start_line())
        r.startLine = i.start_line();
    if (i.has_end_line())
        r.endLine = i.end_line();
    r.score = i.score();
    r.exactMatch = i.exact_match();
    r.generatedOrCache = i.generated_or_cache();
    r.testFile = i.test_file();
    return r;
}

static void setGraphSnippetMsg(pb::GraphExploreSnippet* o, const GraphExploreSnippet& r) {
    o->set_file_path(r.filePath);
    o->set_language(r.language);
    o->set_mode(r.mode);
    o->set_has_start_line(r.startLine.has_value());
    if (r.startLine)
        o->set_start_line(*r.startLine);
    o->set_has_end_line(r.endLine.has_value());
    if (r.endLine)
        o->set_end_line(*r.endLine);
    o->set_heading(r.heading);
    o->set_content(r.content);
    for (const auto& symbol : r.symbols) {
        setGraphSymbolMsg(o->add_symbols(), symbol);
    }
    o->set_truncated(r.truncated);
}

static GraphExploreSnippet getGraphSnippetMsg(const pb::GraphExploreSnippet& i) {
    GraphExploreSnippet r{};
    r.filePath = i.file_path();
    r.language = i.language();
    r.mode = i.mode();
    if (i.has_start_line())
        r.startLine = i.start_line();
    if (i.has_end_line())
        r.endLine = i.end_line();
    r.heading = i.heading();
    r.content = i.content();
    reserve_from_proto_size(r.symbols, i.symbols_size());
    for (const auto& symbol : i.symbols()) {
        r.symbols.push_back(getGraphSymbolMsg(symbol));
    }
    r.truncated = i.truncated();
    return r;
}

static void setGraphRelationMsg(pb::GraphExploreRelation* o, const GraphExploreRelation& r) {
    o->set_relation(r.relation);
    o->set_source_node_key(r.sourceNodeKey);
    o->set_source_label(r.sourceLabel);
    o->set_target_node_key(r.targetNodeKey);
    o->set_target_label(r.targetLabel);
    o->set_weight(r.weight);
    o->set_confidence(r.confidence);
    o->set_provenance(r.provenance);
}

static GraphExploreRelation getGraphRelationMsg(const pb::GraphExploreRelation& i) {
    GraphExploreRelation r{};
    r.relation = i.relation();
    r.sourceNodeKey = i.source_node_key();
    r.sourceLabel = i.source_label();
    r.targetNodeKey = i.target_node_key();
    r.targetLabel = i.target_label();
    r.weight = i.weight();
    r.confidence = i.confidence();
    r.provenance = i.provenance();
    return r;
}

template <> struct ProtoBinding<GraphExploreResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphExploreResponse;

    static void set(Envelope& env, const GraphExploreResponse& r) {
        auto* o = env.mutable_graph_explore_response();
        o->set_query(r.query);
        for (const auto& symbol : r.entrySymbols) {
            setGraphSymbolMsg(o->add_entry_symbols(), symbol);
        }
        for (const auto& file : r.files) {
            setGraphSnippetMsg(o->add_files(), file);
        }
        for (const auto& relation : r.relationships) {
            setGraphRelationMsg(o->add_relationships(), relation);
        }
        set_string_list(r.warnings, o->mutable_warnings());
        o->set_total_symbols_considered(r.totalSymbolsConsidered);
        o->set_total_files_considered(r.totalFilesConsidered);
        o->set_emitted_chars(r.emittedChars);
        o->set_kg_available(r.kgAvailable);
        o->set_truncated(r.truncated);
        o->set_snippet_render_us(r.snippetRenderMicros);
        o->set_snippets_rendered(r.snippetsRendered);
    }

    static GraphExploreResponse get(const Envelope& env) {
        const auto& i = env.graph_explore_response();
        GraphExploreResponse r{};
        r.query = i.query();
        reserve_from_proto_size(r.entrySymbols, i.entry_symbols_size());
        for (const auto& symbol : i.entry_symbols()) {
            r.entrySymbols.push_back(getGraphSymbolMsg(symbol));
        }
        reserve_from_proto_size(r.files, i.files_size());
        for (const auto& file : i.files()) {
            r.files.push_back(getGraphSnippetMsg(file));
        }
        reserve_from_proto_size(r.relationships, i.relationships_size());
        for (const auto& relation : i.relationships()) {
            r.relationships.push_back(getGraphRelationMsg(relation));
        }
        r.warnings = get_string_list(i.warnings());
        r.totalSymbolsConsidered = i.total_symbols_considered();
        r.totalFilesConsidered = i.total_files_considered();
        r.emittedChars = i.emitted_chars();
        r.kgAvailable = i.kg_available();
        r.truncated = i.truncated();
        r.snippetRenderMicros = i.snippet_render_us();
        r.snippetsRendered = i.snippets_rendered();
        return r;
    }
};

template <> struct ProtoBinding<GraphSymbolLookupRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphSymbolLookupRequest;
    static void set(Envelope& env, const GraphSymbolLookupRequest& r) {
        auto* o = env.mutable_graph_symbol_lookup_request();
        o->set_symbol(r.symbol);
        o->set_has_file(r.hasFile);
        o->set_file(r.file);
        o->set_has_line(r.hasLine);
        o->set_line(r.line);
        o->set_max_files(r.maxFiles);
        o->set_max_symbols(r.maxSymbols);
        o->set_max_total_chars(r.maxTotalChars);
        o->set_max_chars_per_file(r.maxCharsPerFile);
        o->set_max_snippet_lines(r.maxSnippetLines);
        o->set_include_line_numbers(r.includeLineNumbers);
        o->set_include_code(r.includeCode);
    }
    static GraphSymbolLookupRequest get(const Envelope& env) {
        const auto& i = env.graph_symbol_lookup_request();
        GraphSymbolLookupRequest r{};
        r.symbol = i.symbol();
        r.hasFile = i.has_file();
        r.file = i.file();
        r.hasLine = i.has_line();
        r.line = i.line();
        r.maxFiles = i.max_files();
        r.maxSymbols = i.max_symbols();
        r.maxTotalChars = i.max_total_chars();
        r.maxCharsPerFile = i.max_chars_per_file();
        r.maxSnippetLines = i.max_snippet_lines();
        r.includeLineNumbers = i.include_line_numbers();
        r.includeCode = i.include_code();
        return r;
    }
};

template <> struct ProtoBinding<GraphSymbolLookupResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphSymbolLookupResponse;
    static void set(Envelope& env, const GraphSymbolLookupResponse& r) {
        auto* o = env.mutable_graph_symbol_lookup_response();
        o->set_symbol(r.symbol);
        for (const auto& match : r.matches) {
            setGraphSymbolMsg(o->add_matches(), match);
        }
        for (const auto& snippet : r.snippets) {
            setGraphSnippetMsg(o->add_snippets(), snippet);
        }
        for (const auto& relation : r.trail) {
            setGraphRelationMsg(o->add_trail(), relation);
        }
        set_string_list(r.warnings, o->mutable_warnings());
        o->set_ambiguous(r.ambiguous);
        o->set_truncated(r.truncated);
        o->set_snippet_render_us(r.snippetRenderMicros);
        o->set_snippets_rendered(r.snippetsRendered);
    }
    static GraphSymbolLookupResponse get(const Envelope& env) {
        const auto& i = env.graph_symbol_lookup_response();
        GraphSymbolLookupResponse r{};
        r.symbol = i.symbol();
        reserve_from_proto_size(r.matches, i.matches_size());
        for (const auto& match : i.matches()) {
            r.matches.push_back(getGraphSymbolMsg(match));
        }
        reserve_from_proto_size(r.snippets, i.snippets_size());
        for (const auto& snippet : i.snippets()) {
            r.snippets.push_back(getGraphSnippetMsg(snippet));
        }
        reserve_from_proto_size(r.trail, i.trail_size());
        for (const auto& relation : i.trail()) {
            r.trail.push_back(getGraphRelationMsg(relation));
        }
        r.warnings = get_string_list(i.warnings());
        r.ambiguous = i.ambiguous();
        r.truncated = i.truncated();
        r.snippetRenderMicros = i.snippet_render_us();
        r.snippetsRendered = i.snippets_rendered();
        return r;
    }
};

template <> struct ProtoBinding<GraphTraceRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphTraceRequest;
    static void set(Envelope& env, const GraphTraceRequest& r) {
        auto* o = env.mutable_graph_trace_request();
        o->set_from(r.from);
        o->set_to(r.to);
        o->set_max_depth(r.maxDepth);
        o->set_max_files(r.maxFiles);
        o->set_max_symbols(r.maxSymbols);
        o->set_max_total_chars(r.maxTotalChars);
        o->set_max_chars_per_file(r.maxCharsPerFile);
        o->set_max_snippet_lines(r.maxSnippetLines);
        o->set_include_line_numbers(r.includeLineNumbers);
    }
    static GraphTraceRequest get(const Envelope& env) {
        const auto& i = env.graph_trace_request();
        GraphTraceRequest r{};
        r.from = i.from();
        r.to = i.to();
        r.maxDepth = i.max_depth();
        r.maxFiles = i.max_files();
        r.maxSymbols = i.max_symbols();
        r.maxTotalChars = i.max_total_chars();
        r.maxCharsPerFile = i.max_chars_per_file();
        r.maxSnippetLines = i.max_snippet_lines();
        r.includeLineNumbers = i.include_line_numbers();
        return r;
    }
};

template <> struct ProtoBinding<GraphTraceResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kGraphTraceResponse;
    static void set(Envelope& env, const GraphTraceResponse& r) {
        auto* o = env.mutable_graph_trace_response();
        o->set_from(r.from);
        o->set_to(r.to);
        for (const auto& relation : r.path) {
            setGraphRelationMsg(o->add_path(), relation);
        }
        for (const auto& snippet : r.snippets) {
            setGraphSnippetMsg(o->add_snippets(), snippet);
        }
        set_string_list(r.warnings, o->mutable_warnings());
        o->set_found(r.found);
        o->set_truncated(r.truncated);
        o->set_snippet_render_us(r.snippetRenderMicros);
        o->set_snippets_rendered(r.snippetsRendered);
    }
    static GraphTraceResponse get(const Envelope& env) {
        const auto& i = env.graph_trace_response();
        GraphTraceResponse r{};
        r.from = i.from();
        r.to = i.to();
        reserve_from_proto_size(r.path, i.path_size());
        for (const auto& relation : i.path()) {
            r.path.push_back(getGraphRelationMsg(relation));
        }
        reserve_from_proto_size(r.snippets, i.snippets_size());
        for (const auto& snippet : i.snippets()) {
            r.snippets.push_back(getGraphSnippetMsg(snippet));
        }
        r.warnings = get_string_list(i.warnings());
        r.found = i.found();
        r.truncated = i.truncated();
        r.snippetRenderMicros = i.snippet_render_us();
        r.snippetsRendered = i.snippets_rendered();
        return r;
    }
};

template <> struct ProtoBinding<MetadataValueCountsRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kMetadataValueCountsRequest;
    static void set(Envelope& env, const MetadataValueCountsRequest& r) {
        auto* o = env.mutable_metadata_value_counts_request();
        for (const auto& key : r.keys) {
            o->add_keys(key);
        }
    }
    static MetadataValueCountsRequest get(const Envelope& env) {
        const auto& i = env.metadata_value_counts_request();
        MetadataValueCountsRequest r{};
        reserve_from_proto_size(r.keys, i.keys_size());
        for (const auto& key : i.keys()) {
            r.keys.push_back(key);
        }
        return r;
    }
};

template <> struct ProtoBinding<MetadataValueCountsResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kMetadataValueCountsResponse;
    static void set(Envelope& env, const MetadataValueCountsResponse& r) {
        auto* o = env.mutable_metadata_value_counts_response();
        for (const auto& [key, values] : r.valueCounts) {
            auto* list = (*o->mutable_value_counts())[key].mutable_items();
            for (const auto& [value, count] : values) {
                auto* item = list->Add();
                item->set_value(value);
                item->set_count(static_cast<uint64_t>(count));
            }
        }
    }
    static MetadataValueCountsResponse get(const Envelope& env) {
        const auto& i = env.metadata_value_counts_response();
        MetadataValueCountsResponse r{};
        for (const auto& [key, valueList] : i.value_counts()) {
            auto& vec = r.valueCounts[key];
            reserve_from_proto_size(vec, valueList.items_size());
            for (const auto& item : valueList.items()) {
                vec.emplace_back(item.value(), static_cast<size_t>(item.count()));
            }
        }
        return r;
    }
};

// --------------------------- Snapshot/Restore Bindings ---------------------------
template <> struct ProtoBinding<ListSnapshotsRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListSnapshotsRequest;
    static void set(Envelope& env, const ListSnapshotsRequest&) {
        (void)env.mutable_list_snapshots_request();
    }
    static ListSnapshotsRequest get(const Envelope&) { return ListSnapshotsRequest{}; }
};

template <> struct ProtoBinding<ListSnapshotsResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kListSnapshotsResponse;
    static void set(Envelope& env, const ListSnapshotsResponse& r) {
        auto* o = env.mutable_list_snapshots_response();
        for (const auto& s : r.snapshots) {
            auto* snap = o->add_snapshots();
            snap->set_id(s.id);
            snap->set_label(s.label);
            snap->set_created_at(s.createdAt);
            snap->set_document_count(s.documentCount);
        }
        o->set_total_count(r.totalCount);
    }
    static ListSnapshotsResponse get(const Envelope& env) {
        ListSnapshotsResponse r{};
        const auto& i = env.list_snapshots_response();
        for (const auto& s : i.snapshots()) {
            SnapshotInfo info;
            info.id = s.id();
            info.label = s.label();
            info.createdAt = s.created_at();
            info.documentCount = s.document_count();
            r.snapshots.push_back(std::move(info));
        }
        r.totalCount = i.total_count();
        return r;
    }
};

template <> struct ProtoBinding<RestoreCollectionRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRestoreCollectionRequest;
    static void set(Envelope& env, const RestoreCollectionRequest& r) {
        auto* o = env.mutable_restore_collection_request();
        o->set_collection(r.collection);
        o->set_output_directory(r.outputDirectory);
        o->set_layout_template(r.layoutTemplate);
        set_string_list(r.includePatterns, o->mutable_include_patterns());
        set_string_list(r.excludePatterns, o->mutable_exclude_patterns());
        o->set_overwrite(r.overwrite);
        o->set_create_dirs(r.createDirs);
        o->set_dry_run(r.dryRun);
    }
    static RestoreCollectionRequest get(const Envelope& env) {
        RestoreCollectionRequest r{};
        const auto& i = env.restore_collection_request();
        r.collection = i.collection();
        r.outputDirectory = i.output_directory();
        r.layoutTemplate = i.layout_template();
        r.includePatterns = get_string_list(i.include_patterns());
        r.excludePatterns = get_string_list(i.exclude_patterns());
        r.overwrite = i.overwrite();
        r.createDirs = i.create_dirs();
        r.dryRun = i.dry_run();
        return r;
    }
};

template <> struct ProtoBinding<RestoreCollectionResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRestoreCollectionResponse;
    static void set(Envelope& env, const RestoreCollectionResponse& r) {
        auto* o = env.mutable_restore_collection_response();
        o->set_files_restored(r.filesRestored);
        o->set_dry_run(r.dryRun);
        for (const auto& f : r.files) {
            auto* rf = o->add_files();
            rf->set_path(f.path);
            rf->set_hash(f.hash);
            rf->set_size(f.size);
            rf->set_skipped(f.skipped);
            rf->set_skip_reason(f.skipReason);
        }
    }
    static RestoreCollectionResponse get(const Envelope& env) {
        RestoreCollectionResponse r{};
        const auto& i = env.restore_collection_response();
        r.filesRestored = i.files_restored();
        r.dryRun = i.dry_run();
        for (const auto& f : i.files()) {
            RestoredFile rf;
            rf.path = f.path();
            rf.hash = f.hash();
            rf.size = f.size();
            rf.skipped = f.skipped();
            rf.skipReason = f.skip_reason();
            r.files.push_back(std::move(rf));
        }
        return r;
    }
};

template <> struct ProtoBinding<RestoreSnapshotRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRestoreSnapshotRequest;
    static void set(Envelope& env, const RestoreSnapshotRequest& r) {
        auto* o = env.mutable_restore_snapshot_request();
        o->set_snapshot_id(r.snapshotId);
        o->set_output_directory(r.outputDirectory);
        o->set_layout_template(r.layoutTemplate);
        set_string_list(r.includePatterns, o->mutable_include_patterns());
        set_string_list(r.excludePatterns, o->mutable_exclude_patterns());
        o->set_overwrite(r.overwrite);
        o->set_create_dirs(r.createDirs);
        o->set_dry_run(r.dryRun);
    }
    static RestoreSnapshotRequest get(const Envelope& env) {
        RestoreSnapshotRequest r{};
        const auto& i = env.restore_snapshot_request();
        r.snapshotId = i.snapshot_id();
        r.outputDirectory = i.output_directory();
        r.layoutTemplate = i.layout_template();
        r.includePatterns = get_string_list(i.include_patterns());
        r.excludePatterns = get_string_list(i.exclude_patterns());
        r.overwrite = i.overwrite();
        r.createDirs = i.create_dirs();
        r.dryRun = i.dry_run();
        return r;
    }
};

template <> struct ProtoBinding<RestoreSnapshotResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRestoreSnapshotResponse;
    static void set(Envelope& env, const RestoreSnapshotResponse& r) {
        auto* o = env.mutable_restore_snapshot_response();
        o->set_files_restored(r.filesRestored);
        o->set_dry_run(r.dryRun);
        for (const auto& f : r.files) {
            auto* rf = o->add_files();
            rf->set_path(f.path);
            rf->set_hash(f.hash);
            rf->set_size(f.size);
            rf->set_skipped(f.skipped);
            rf->set_skip_reason(f.skipReason);
        }
    }
    static RestoreSnapshotResponse get(const Envelope& env) {
        RestoreSnapshotResponse r{};
        const auto& i = env.restore_snapshot_response();
        r.filesRestored = i.files_restored();
        r.dryRun = i.dry_run();
        for (const auto& f : i.files()) {
            RestoredFile rf;
            rf.path = f.path();
            rf.hash = f.hash();
            rf.size = f.size();
            rf.skipped = f.skipped();
            rf.skipReason = f.skip_reason();
            r.files.push_back(std::move(rf));
        }
        return r;
    }
};

// --------------------------- Repair Service Bindings ---------------------------
template <> struct ProtoBinding<RepairRequest> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRepairRequest;
    static void set(Envelope& env, const RepairRequest& r) {
        auto* o = env.mutable_repair_request();
        o->set_repair_orphans(r.repairOrphans);
        o->set_repair_mime(r.repairMime);
        o->set_repair_downloads(r.repairDownloads);
        o->set_repair_path_tree(r.repairPathTree);
        o->set_repair_chunks(r.repairChunks);
        o->set_repair_block_refs(r.repairBlockRefs);
        o->set_repair_fts5(r.repairFts5);
        o->set_repair_embeddings(r.repairEmbeddings);
        o->set_repair_stuck_docs(r.repairStuckDocs);
        o->set_repair_graph(r.repairGraph);
        o->set_repair_topology(r.repairTopology);
        o->set_repair_p2p(r.repairP2p);
        o->set_repair_dedupe(r.repairDedupe);
        o->set_optimize_db(r.optimizeDb);
        o->set_repair_all(r.repairAll);
        o->set_dry_run(r.dryRun);
        o->set_verbose(r.verbose);
        o->set_force(r.force);
        o->set_foreground(r.foreground);
        o->set_embedding_model(r.embeddingModel);
        set_string_list(r.includeMime, o->mutable_include_mime());
        o->set_max_retries(r.maxRetries);
        o->set_remove_corrupt(r.removeCorrupt);
    }
    static RepairRequest get(const Envelope& env) {
        const auto& i = env.repair_request();
        RepairRequest r{};
        r.repairOrphans = i.repair_orphans();
        r.repairMime = i.repair_mime();
        r.repairDownloads = i.repair_downloads();
        r.repairPathTree = i.repair_path_tree();
        r.repairChunks = i.repair_chunks();
        r.repairBlockRefs = i.repair_block_refs();
        r.repairFts5 = i.repair_fts5();
        r.repairEmbeddings = i.repair_embeddings();
        r.repairStuckDocs = i.repair_stuck_docs();
        r.repairGraph = i.repair_graph();
        r.repairTopology = i.repair_topology();
        r.repairP2p = i.repair_p2p();
        r.repairDedupe = i.repair_dedupe();
        r.optimizeDb = i.optimize_db();
        r.repairAll = i.repair_all();
        r.dryRun = i.dry_run();
        r.verbose = i.verbose();
        r.force = i.force();
        r.foreground = i.foreground();
        r.embeddingModel = i.embedding_model();
        r.includeMime = get_string_list(i.include_mime());
        r.maxRetries = i.max_retries();
        r.removeCorrupt = i.remove_corrupt();
        return r;
    }
};

template <> struct ProtoBinding<RepairEvent> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRepairEvent;
    static void set(Envelope& env, const RepairEvent& r) {
        auto* o = env.mutable_repair_event();
        YAMS_SET_UTF8(o, phase, r.phase);
        YAMS_SET_UTF8(o, operation, r.operation);
        o->set_processed(r.processed);
        o->set_total(r.total);
        o->set_succeeded(r.succeeded);
        o->set_failed(r.failed);
        o->set_skipped(r.skipped);
        YAMS_SET_UTF8(o, message, r.message);
    }
    static RepairEvent get(const Envelope& env) {
        const auto& i = env.repair_event();
        RepairEvent r{};
        r.phase = i.phase();
        r.operation = i.operation();
        r.processed = i.processed();
        r.total = i.total();
        r.succeeded = i.succeeded();
        r.failed = i.failed();
        r.skipped = i.skipped();
        r.message = i.message();
        return r;
    }
};

template <> struct ProtoBinding<RepairResponse> {
    static constexpr Envelope::PayloadCase case_v = Envelope::kRepairResponse;
    static void set(Envelope& env, const RepairResponse& r) {
        auto* o = env.mutable_repair_response();
        o->set_success(r.success);
        o->set_total_operations(r.totalOperations);
        o->set_total_succeeded(r.totalSucceeded);
        o->set_total_failed(r.totalFailed);
        o->set_total_skipped(r.totalSkipped);
        set_string_list(r.errors, o->mutable_errors());
        for (const auto& op : r.operationResults) {
            auto* op_pb = o->add_operation_results();
            YAMS_SET_UTF8(op_pb, operation, op.operation);
            op_pb->set_processed(op.processed);
            op_pb->set_succeeded(op.succeeded);
            op_pb->set_failed(op.failed);
            op_pb->set_skipped(op.skipped);
            YAMS_SET_UTF8(op_pb, message, op.message);
        }
    }
    static RepairResponse get(const Envelope& env) {
        const auto& i = env.repair_response();
        RepairResponse r{};
        r.success = i.success();
        r.totalOperations = i.total_operations();
        r.totalSucceeded = i.total_succeeded();
        r.totalFailed = i.total_failed();
        r.totalSkipped = i.total_skipped();
        r.errors = get_string_list(i.errors());
        for (const auto& op_pb : i.operation_results()) {
            RepairOperationResult op{};
            op.operation = op_pb.operation();
            op.processed = op_pb.processed();
            op.succeeded = op_pb.succeeded();
            op.failed = op_pb.failed();
            op.skipped = op_pb.skipped();
            op.message = op_pb.message();
            r.operationResults.push_back(std::move(op));
        }
        return r;
    }
};

// Helper to encode Request/Response variants using bindings
template <typename Variant>
static Result<void> encode_variant_into(Envelope& env, const Variant& v) {
    bool encoded = false;
    std::visit(
        [&](const auto& x) {
            using T = std::decay_t<decltype(x)>;
            if constexpr (HasProtoBinding<T>) {
                ProtoBinding<T>::set(env, x);
                encoded = true;
            }
        },
        v);
    if (!encoded) {
        return Error{ErrorCode::InvalidArgument, "Unsupported message type for proto"};
    }
    return Result<void>();
}

namespace {

// Thread-local initial buffer backing temporary protobuf Arenas in encode_payload_into() and
// decode_payload(). Using TLS avoids 16 KiB stack frames and avoids per-call zero-initialization
// under -ftrivial-auto-var-init=zero, while Arena handles overflow allocations and O(1) teardown.
constexpr std::size_t kProtoArenaInitialBytes = 16384;

struct ScopedProtoArena {
    alignas(8) static thread_local std::array<char, kProtoArenaInitialBytes> tlBuffer;
    static thread_local bool tlInUse;

    bool ownsTl{false};
    std::optional<google::protobuf::Arena> arena;

    ScopedProtoArena() {
        if (!tlInUse) {
            tlInUse = true;
            ownsTl = true;
            arena.emplace(tlBuffer.data(), tlBuffer.size());
        } else {
            arena.emplace();
        }
    }

    ~ScopedProtoArena() {
        arena.reset();
        if (ownsTl) {
            tlInUse = false;
        }
    }

    ScopedProtoArena(const ScopedProtoArena&) = delete;
    ScopedProtoArena& operator=(const ScopedProtoArena&) = delete;

    google::protobuf::Arena* get() noexcept { return &*arena; }
};

alignas(8) thread_local std::array<char, kProtoArenaInitialBytes> ScopedProtoArena::tlBuffer{};
thread_local bool ScopedProtoArena::tlInUse{false};

Result<void> populate_envelope(Envelope& env, const Message& msg) {
    env.set_version(PROTOCOL_VERSION);
    env.set_request_id(msg.requestId);
    if (msg.sessionId)
        env.set_session_id(*msg.sessionId);
    if (msg.clientVersion)
        env.set_client_version(*msg.clientVersion);
    env.set_expects_streaming_response(msg.expectsStreamingResponse);
    const bool debugLog = spdlog::should_log(spdlog::level::debug);
    if (debugLog) {
        spdlog::debug("encode_payload: payload={} expects_streaming_response={} request_id={}",
                      (std::holds_alternative<Request>(msg.payload)
                           ? static_cast<int>(getMessageType(std::get<Request>(msg.payload)))
                           : static_cast<int>(getMessageType(std::get<Response>(msg.payload)))),
                      msg.expectsStreamingResponse, msg.requestId);
    }

    if (std::holds_alternative<Request>(msg.payload)) {
        const auto& req = std::get<Request>(msg.payload);
        if (debugLog) {
            spdlog::debug("encode_payload: request type={} request_id={}",
                          static_cast<int>(getMessageType(req)), msg.requestId);
        }
        return encode_variant_into(env, req);
    }
    const auto& res = std::get<Response>(msg.payload);
    if (debugLog) {
        spdlog::debug("encode_payload: response type={} request_id={}",
                      static_cast<int>(getMessageType(res)), msg.requestId);
    }
    return encode_variant_into(env, res);
}

template <typename... Ts> consteval std::size_t max_payload_case_for(std::variant<Ts...>*) {
    std::size_t maxVal = 0;
    auto update = [&]<typename T>() {
        if constexpr (HasProtoBinding<T>) {
            const auto v = static_cast<std::size_t>(ProtoBinding<T>::case_v);
            if (v > maxVal) {
                maxVal = v;
            }
        }
    };
    (update.template operator()<Ts>(), ...);
    return maxVal;
}

constexpr std::size_t kMaxPayloadCase =
    std::max(max_payload_case_for(static_cast<Request*>(nullptr)),
             max_payload_case_for(static_cast<Response*>(nullptr)));

using DecodeEntryFn = void (*)(const Envelope&, std::variant<Request, Response>&);

template <typename Variant, typename... Ts>
consteval void fill_decode_table(std::array<DecodeEntryFn, kMaxPayloadCase + 1>& table,
                                 std::variant<Ts...>*) {
    auto add = [&]<typename T>() {
        if constexpr (HasProtoBinding<T>) {
            const auto idx = static_cast<std::size_t>(ProtoBinding<T>::case_v);
            table[idx] = [](const Envelope& env, std::variant<Request, Response>& out) {
                out = Variant{std::in_place_type<T>, ProtoBinding<T>::get(env)};
            };
        }
    };
    (add.template operator()<Ts>(), ...);
}

consteval std::array<DecodeEntryFn, kMaxPayloadCase + 1> build_decode_table() {
    std::array<DecodeEntryFn, kMaxPayloadCase + 1> table{};
    fill_decode_table<Request>(table, static_cast<Request*>(nullptr));
    fill_decode_table<Response>(table, static_cast<Response*>(nullptr));
    return table;
}

constexpr auto kDecodeTable = build_decode_table();

} // namespace

Result<void> ProtoSerializer::encode_payload_into(const Message& msg,
                                                  std::vector<uint8_t>& buffer) {
    YAMS_ZONE_SCOPED_N("ipc::proto::encode");
    ScopedProtoArena arena;
    auto* env = google::protobuf::Arena::Create<Envelope>(arena.get());

    if (auto populated = populate_envelope(*env, msg); !populated) {
        return populated.error();
    }

    const auto size = env->ByteSizeLong();
    if (size > MAX_MESSAGE_SIZE) {
        return Error{ErrorCode::InvalidData, "Serialized payload exceeds MAX_MESSAGE_SIZE"};
    }

    const auto base = buffer.size();
    buffer.resize(base + static_cast<std::size_t>(size));
    auto dest = std::span<uint8_t>(buffer).subspan(base);
    if (!env->SerializeToArray(dest.data(), static_cast<int>(size))) {
        buffer.resize(base);
        return Error{ErrorCode::SerializationError, "Failed to serialize protobuf Envelope"};
    }

    return Result<void>();
}

Result<std::vector<uint8_t>> ProtoSerializer::encode_payload(const Message& msg) {
    std::vector<uint8_t> out;
    auto r = encode_payload_into(msg, out);
    if (!r) {
        return r.error();
    }
    return out;
}

Result<Message> ProtoSerializer::decode_payload(std::span<const uint8_t> bytes) {
    YAMS_ZONE_SCOPED_N("ipc::proto::decode");
    if (bytes.size() > MAX_MESSAGE_SIZE) {
        return Error{ErrorCode::InvalidData, "Payload exceeds MAX_MESSAGE_SIZE"};
    }
    ScopedProtoArena arena;
    auto* env = google::protobuf::Arena::Create<Envelope>(arena.get());
    if (!env->ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
        return Error{ErrorCode::SerializationError, "Failed to parse protobuf Envelope"};
    }
    if (spdlog::should_log(spdlog::level::debug)) {
        spdlog::debug(
            "decode_payload: payload_case={} request_id={} size={}B expects_streaming_response={}",
            static_cast<int>(env->payload_case()), env->request_id(), bytes.size(),
            env->expects_streaming_response());
    }

    Message m;
    m.version = env->version();
    m.timestamp = std::chrono::steady_clock::now();
    m.requestId = env->request_id();
    if (!env->session_id().empty())
        m.sessionId = env->session_id();
    if (!env->client_version().empty())
        m.clientVersion = env->client_version();
    m.expectsStreamingResponse = env->expects_streaming_response();

    const auto caseIdx = static_cast<std::size_t>(env->payload_case());
    if (caseIdx == 0 || caseIdx >= kDecodeTable.size() || kDecodeTable[caseIdx] == nullptr) {
        return Error{ErrorCode::InvalidData, "Unsupported or empty Envelope payload"};
    }
    kDecodeTable[caseIdx](*env, m.payload);

    return m;
}

} // namespace daemon
} // namespace yams
