// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/compression/compressor_interface.h>
#include <yams/core/assert.hpp>
#include <yams/crypto/encoding.h>
#include <yams/profiling.h>
#include <yams/topology/topology_codec.h>
#include <yams/topology/topology_member_order.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::topology {

namespace {

using json = nlohmann::json;

inline uint32_t toU32(size_t n) {
    YAMS_ASSERT(n <= std::numeric_limits<uint32_t>::max(), "size exceeds uint32_t range");
    return static_cast<uint32_t>(n);
}

constexpr uint32_t kTopologyBinaryMagic = 0x59414D54; // 'Y','A','M','T'
constexpr uint32_t kTopologyBinaryVersion = 1;
constexpr uint32_t kNullStringId = 0xFFFFFFFF;

// Lower bounds on encoded record sizes, used to validate counts before reserving.
constexpr size_t kMinStringBytes = 4;    // length prefix
constexpr size_t kMinStringRefBytes = 4; // string-table index
constexpr size_t kMinFloatBytes = 4;
constexpr size_t kMinRoutingRepBytes = 4 + 4; // hash index + embedding dim
constexpr size_t kMinClusterBytes = 4 * 4 + 8 * 4 + 4 * 2 + 1 + 4 * 4;
constexpr size_t kMinMembershipBytes = 4 * 4 + 8 * 3 + 1 + 4;

// Upper bound on a decompressed topology snapshot; also bounded by a compression-ratio cap.
constexpr size_t kMaxSnapshotUncompressedBytes = size_t{1} << 30; // 1 GiB
constexpr size_t kMaxSnapshotCompressionRatio = 1000;

constexpr uint32_t kTopologyRoadMagic = 0x524D4159; // 'Y','A','M','R'
constexpr uint32_t kTopologyRoadVersion = 3;
constexpr uint32_t kTopologyRoadVersionProvenance = 2;
constexpr uint32_t kTopologyRoadVersionMemberOrders = 3;
constexpr uint32_t kTopologyRoadMinVersion = 1;
constexpr std::string_view kTopologyRoadEnvelopeFormat = "topology_roads_zstd_v1";
constexpr size_t kMinRoadBytes = 4 + 4 + 8;        // from index + to index + weight
constexpr size_t kMinMemberOrderBytes = 4 + 4 + 4; // cluster index + kind + length
constexpr size_t kMinMemberOrderIndexBytes = 4;    // one permutation entry

constexpr uint32_t kTopologyRouteFitMagic = 0x464D4159; // 'Y','A','M','F'
constexpr uint32_t kTopologyRouteFitVersion = 1;
constexpr std::string_view kTopologyRouteFitEnvelopeFormat = "topology_route_fit_zstd_v1";

DocumentTopologyRole roleFromString(std::string_view value) {
    if (value == "bridge") {
        return DocumentTopologyRole::Bridge;
    }
    if (value == "medoid") {
        return DocumentTopologyRole::Medoid;
    }
    if (value == "outlier") {
        return DocumentTopologyRole::Outlier;
    }
    return DocumentTopologyRole::Core;
}

TopologyInputKind inputKindFromString(std::string_view value) {
    if (value == "semantic_neighbor_graph") {
        return TopologyInputKind::SemanticNeighborGraph;
    }
    if (value == "embedding_neighborhood") {
        return TopologyInputKind::EmbeddingNeighborhood;
    }
    return TopologyInputKind::Hybrid;
}

Result<uint64_t> jsonUnsigned(const json& obj, const char* key) {
    auto it = obj.find(key);
    if (it == obj.end()) {
        return uint64_t{0};
    }
    if (it->is_number_unsigned()) {
        return it->get<uint64_t>();
    }
    if (it->is_number_integer()) {
        const auto signedVal = it->get<int64_t>();
        if (signedVal >= 0) {
            return static_cast<uint64_t>(signedVal);
        }
    }
    return Error{ErrorCode::InvalidData,
                 std::string("Topology JSON field '") + key + "' must be a non-negative integer"};
}

Result<std::size_t> jsonSizeT(const json& obj, const char* key) {
    auto val = jsonUnsigned(obj, key);
    if (!val) {
        return val.error();
    }
    if (val.value() > std::numeric_limits<std::size_t>::max()) {
        return Error{ErrorCode::InvalidData,
                     std::string("Topology JSON field '") + key + "' exceeds size_t range"};
    }
    return static_cast<std::size_t>(val.value());
}

Result<std::vector<float>> jsonFloatArray(const json& arr, const char* key) {
    std::vector<float> out;
    out.reserve(arr.size());
    for (const auto& elem : arr) {
        if (!elem.is_number()) {
            return Error{ErrorCode::InvalidData,
                         std::string("Topology JSON array '") + key + "' element must be numeric"};
        }
        const double d = elem.get<double>();
        if (!std::isfinite(d) ||
            std::fabs(d) > static_cast<double>(std::numeric_limits<float>::max())) {
            return Error{ErrorCode::InvalidData,
                         std::string("Topology JSON array '") + key + "' value out of float range"};
        }
        out.push_back(static_cast<float>(d));
    }
    return out;
}

#define TOPO_READ(name, expression)                                                                \
    auto name##Read_ = (expression);                                                               \
    if (!name##Read_) {                                                                            \
        return name##Read_.error();                                                                \
    }                                                                                              \
    auto name = std::move(name##Read_.value())

Result<DocumentClusterMembership> membershipFromJson(const json& j) {
    if (!j.is_object()) {
        return Error{ErrorCode::InvalidData, "topology membership JSON must be an object"};
    }
    DocumentClusterMembership membership;
    membership.documentHash = j.value("document_hash", "");
    membership.clusterId = j.value("cluster_id", "");
    if (j.contains("parent_cluster_id") && !j["parent_cluster_id"].is_null()) {
        membership.parentClusterId = j["parent_cluster_id"].get<std::string>();
    }
    TOPO_READ(clusterLevel, jsonSizeT(j, "cluster_level"));
    membership.clusterLevel = clusterLevel;
    membership.persistenceScore = j.value("persistence_score", 0.0);
    membership.cohesionScore = j.value("cohesion_score", 0.0);
    membership.bridgeScore = j.value("bridge_score", 0.0);
    membership.role = roleFromString(j.value("role", std::string{"core"}));
    if (j.contains("overlap_cluster_ids") && j["overlap_cluster_ids"].is_array()) {
        membership.overlapClusterIds = j["overlap_cluster_ids"].get<std::vector<std::string>>();
    }
    return membership;
}

ClusterRepresentative representativeFromJson(const json& j) {
    ClusterRepresentative representative;
    representative.clusterId = j.value("cluster_id", "");
    representative.documentHash = j.value("document_hash", "");
    representative.filePath = j.value("file_path", "");
    representative.representativeScore = j.value("representative_score", 0.0);
    return representative;
}

Result<ClusterRoutingRepresentative> routingRepresentativeFromJson(const json& j) {
    ClusterRoutingRepresentative representative;
    representative.documentHash = j.value("document_hash", "");
    if (j.contains("embedding") && j["embedding"].is_array()) {
        TOPO_READ(emb, jsonFloatArray(j["embedding"], "embedding"));
        representative.embedding = std::move(emb);
    }
    return representative;
}

Result<ClusterArtifact> clusterFromJson(const json& j) {
    if (!j.is_object()) {
        return Error{ErrorCode::InvalidData, "topology cluster JSON must be an object"};
    }
    ClusterArtifact cluster;
    cluster.clusterId = j.value("cluster_id", "");
    if (j.contains("parent_cluster_id") && !j["parent_cluster_id"].is_null()) {
        cluster.parentClusterId = j["parent_cluster_id"].get<std::string>();
    }
    TOPO_READ(level, jsonSizeT(j, "level"));
    TOPO_READ(memberCount, jsonSizeT(j, "member_count"));
    TOPO_READ(protectedPairCount, jsonSizeT(j, "protected_pair_count"));
    TOPO_READ(preservedProtectedPairCount, jsonSizeT(j, "preserved_protected_pair_count"));
    cluster.level = level;
    cluster.memberCount = memberCount;
    cluster.persistenceScore = j.value("persistence_score", 0.0);
    cluster.cohesionScore = j.value("cohesion_score", 0.0);
    cluster.densityScore = j.value("density_score", 0.0);
    cluster.bridgeMass = j.value("bridge_mass", 0.0);
    cluster.protectedPairCount = protectedPairCount;
    cluster.preservedProtectedPairCount = preservedProtectedPairCount;
    if (j.contains("medoid") && j["medoid"].is_object()) {
        cluster.medoid = representativeFromJson(j["medoid"]);
    }
    if (j.contains("member_document_hashes") && j["member_document_hashes"].is_array()) {
        cluster.memberDocumentHashes = j["member_document_hashes"].get<std::vector<std::string>>();
    }
    if (j.contains("overlap_cluster_ids") && j["overlap_cluster_ids"].is_array()) {
        cluster.overlapClusterIds = j["overlap_cluster_ids"].get<std::vector<std::string>>();
    }
    if (j.contains("centroid_embedding") && j["centroid_embedding"].is_array()) {
        TOPO_READ(centroid, jsonFloatArray(j["centroid_embedding"], "centroid_embedding"));
        cluster.centroidEmbedding = std::move(centroid);
    }
    if (j.contains("routing_representatives") && j["routing_representatives"].is_array()) {
        for (const auto& representative : j["routing_representatives"]) {
            if (representative.is_object()) {
                TOPO_READ(rep, routingRepresentativeFromJson(representative));
                cluster.routingRepresentatives.push_back(std::move(rep));
            }
        }
    }
    return cluster;
}

Result<TopologyArtifactBatch> legacyBatchFromJson(const json& j) {
    if (!j.is_object()) {
        return Error{ErrorCode::InvalidData, "topology batch JSON must be an object"};
    }
    TopologyArtifactBatch batch;
    batch.snapshotId = j.value("snapshot_id", "");
    batch.algorithm = j.value("algorithm", "");
    batch.inputKind = inputKindFromString(j.value("input_kind", std::string{"hybrid"}));
    batch.representativeRule =
        parseRepresentativeRule(j.value("representative_rule", std::string{"degree"}))
            .value_or(RepresentativeRule::Degree);
    batch.embeddingSpaceIdentity = j.value("embedding_space_identity", "");
    batch.protectedRelationIdentity = j.value("protected_relation_identity", "");
    TOPO_READ(generatedAt, jsonUnsigned(j, "generated_at_unix_seconds"));
    TOPO_READ(topologyEpoch, jsonUnsigned(j, "topology_epoch"));
    batch.generatedAtUnixSeconds = generatedAt;
    batch.topologyEpoch = topologyEpoch;
    if (j.contains("clusters") && j["clusters"].is_array()) {
        for (const auto& clusterJson : j["clusters"]) {
            TOPO_READ(cluster, clusterFromJson(clusterJson));
            batch.clusters.push_back(std::move(cluster));
        }
    }
    if (j.contains("memberships") && j["memberships"].is_array()) {
        for (const auto& membershipJson : j["memberships"]) {
            TOPO_READ(membership, membershipFromJson(membershipJson));
            batch.memberships.push_back(std::move(membership));
        }
    }
    return batch;
}

// Bounds-safe, endian-portable little-endian binary writer using std::bit_cast & std::span.
class ByteWriter {
public:
    void writeU8(uint8_t v) { buf_.push_back(static_cast<std::byte>(v)); }

    void writeU32(uint32_t v) {
        const size_t pos = buf_.size();
        buf_.resize(pos + 4);
        buf_[pos] = static_cast<std::byte>(v & 0xFFU);
        buf_[pos + 1] = static_cast<std::byte>((v >> 8) & 0xFFU);
        buf_[pos + 2] = static_cast<std::byte>((v >> 16) & 0xFFU);
        buf_[pos + 3] = static_cast<std::byte>((v >> 24) & 0xFFU);
    }

    void writeU64(uint64_t v) {
        const size_t pos = buf_.size();
        buf_.resize(pos + 8);
        for (size_t i = 0; i < 8; ++i) {
            buf_[pos + i] = static_cast<std::byte>((v >> (i * 8)) & 0xFFU);
        }
    }

    void writeFloat(float v) { writeU32(std::bit_cast<uint32_t>(v)); }
    void writeDouble(double v) { writeU64(std::bit_cast<uint64_t>(v)); }

    void writeFloatSpan(std::span<const float> values) {
        if (values.empty()) {
            return;
        }
        const size_t pos = buf_.size();
        const size_t byteCount = values.size() * sizeof(float);
        buf_.resize(pos + byteCount);
        auto dst = std::span<std::byte>(buf_).subspan(pos, byteCount);
        if constexpr (std::endian::native == std::endian::little) {
            const auto src = std::as_bytes(values);
            std::ranges::copy(src, dst.begin());
        } else {
            for (size_t i = 0; i < values.size(); ++i) {
                const uint32_t raw = std::bit_cast<uint32_t>(values[i]);
                const size_t base = i * 4;
                dst[base] = static_cast<std::byte>(raw & 0xFFU);
                dst[base + 1] = static_cast<std::byte>((raw >> 8) & 0xFFU);
                dst[base + 2] = static_cast<std::byte>((raw >> 16) & 0xFFU);
                dst[base + 3] = static_cast<std::byte>((raw >> 24) & 0xFFU);
            }
        }
    }

    void writeString(std::string_view s) {
        writeU32(toU32(s.size()));
        if (s.empty()) {
            return;
        }
        const size_t pos = buf_.size();
        buf_.resize(pos + s.size());
        const auto src = std::as_bytes(std::span<const char>(s));
        std::ranges::copy(src, std::span<std::byte>(buf_).subspan(pos, s.size()).begin());
    }

    std::vector<std::byte> take() { return std::move(buf_); }
    void reserve(size_t n) { buf_.reserve(n); }

private:
    std::vector<std::byte> buf_;
};

// Bounds-safe, endian-portable little-endian binary reader using std::bit_cast & std::span.
class ByteReader {
public:
    explicit ByteReader(std::span<const std::byte> data) : data_(data), pos_(0) {}

    bool hasRemaining(size_t bytes) const noexcept { return bytes <= data_.size() - pos_; }
    bool atEnd() const noexcept { return pos_ == data_.size(); }

    // Reject counts that cannot fit in the remaining bytes before reserve().
    Result<uint32_t> readCount(size_t minElementBytes, std::string_view what) {
        TOPO_READ(count, readU32());
        const size_t remaining = data_.size() - pos_;
        if (minElementBytes > 0 && count > remaining / minElementBytes) {
            return Error{ErrorCode::InvalidData, "Topology binary " + std::string(what) +
                                                     " count exceeds remaining payload"};
        }
        return count;
    }

    Result<uint8_t> readU8() {
        if (!hasRemaining(1)) {
            return Error{ErrorCode::InvalidData, "Truncated U8 in topology binary"};
        }
        return static_cast<uint8_t>(data_[pos_++]);
    }

    Result<uint32_t> readU32() {
        if (!hasRemaining(4)) {
            return Error{ErrorCode::InvalidData, "Truncated U32 in topology binary"};
        }
        const uint32_t v =
            static_cast<uint32_t>(std::to_integer<uint8_t>(data_[pos_])) |
            (static_cast<uint32_t>(std::to_integer<uint8_t>(data_[pos_ + 1])) << 8) |
            (static_cast<uint32_t>(std::to_integer<uint8_t>(data_[pos_ + 2])) << 16) |
            (static_cast<uint32_t>(std::to_integer<uint8_t>(data_[pos_ + 3])) << 24);
        pos_ += 4;
        return v;
    }

    Result<uint64_t> readU64() {
        if (!hasRemaining(8)) {
            return Error{ErrorCode::InvalidData, "Truncated U64 in topology binary"};
        }
        uint64_t v = 0;
        for (size_t i = 0; i < 8; ++i) {
            v |= (static_cast<uint64_t>(std::to_integer<uint8_t>(data_[pos_ + i])) << (i * 8));
        }
        pos_ += 8;
        return v;
    }

    Result<float> readFloat() {
        TOPO_READ(raw, readU32());
        return std::bit_cast<float>(raw);
    }

    Result<double> readDouble() {
        TOPO_READ(raw, readU64());
        return std::bit_cast<double>(raw);
    }

    Result<std::vector<float>> readFloatVector(uint32_t count) {
        const size_t byteCount = size_t{count} * sizeof(float);
        if (!hasRemaining(byteCount)) {
            return Error{ErrorCode::InvalidData, "Truncated float vector in topology binary"};
        }
        std::vector<float> out(count);
        if (count == 0) {
            return out;
        }
        const auto src = data_.subspan(pos_, byteCount);
        pos_ += byteCount;
        if constexpr (std::endian::native == std::endian::little) {
            auto dst = std::as_writable_bytes(std::span<float>(out));
            std::ranges::copy(src, dst.begin());
        } else {
            for (uint32_t i = 0; i < count; ++i) {
                const size_t base = size_t{i} * 4;
                const uint32_t raw =
                    static_cast<uint32_t>(std::to_integer<uint8_t>(src[base])) |
                    (static_cast<uint32_t>(std::to_integer<uint8_t>(src[base + 1])) << 8) |
                    (static_cast<uint32_t>(std::to_integer<uint8_t>(src[base + 2])) << 16) |
                    (static_cast<uint32_t>(std::to_integer<uint8_t>(src[base + 3])) << 24);
                out[i] = std::bit_cast<float>(raw);
            }
        }
        return out;
    }

    Result<std::string> readString() {
        TOPO_READ(len, readU32());
        if (!hasRemaining(len)) {
            return Error{ErrorCode::InvalidData, "Truncated string in topology binary"};
        }
        const auto slice = data_.subspan(pos_, len);
        pos_ += len;
        std::string s(len, '\0');
        if (len > 0) {
            std::ranges::copy(slice, std::as_writable_bytes(std::span<char>(s)).begin());
        }
        return s;
    }

private:
    std::span<const std::byte> data_;
    size_t pos_;
};

// Zero-copy string interning table for binary serializers (borrowed views outlive serialization).
class StringTableBuilder {
public:
    uint32_t intern(std::string_view s) {
        if (auto it = stringToId_.find(s); it != stringToId_.end()) {
            return it->second;
        }
        const uint32_t id = toU32(idToString_.size());
        stringToId_.emplace(s, id);
        idToString_.push_back(s);
        return id;
    }

    uint32_t internOptional(const std::optional<std::string>& opt) {
        return opt.has_value() ? intern(*opt) : kNullStringId;
    }

    void writeTo(ByteWriter& writer) const {
        writer.writeU32(toU32(idToString_.size()));
        for (const auto s : idToString_) {
            writer.writeString(s);
        }
    }

private:
    std::unordered_map<std::string_view, uint32_t> stringToId_;
    std::vector<std::string_view> idToString_;
};

// Bounds-checked string table reader shared across batch & road sidecar decoders.
class StringTableReader {
public:
    static Result<StringTableReader> readFrom(ByteReader& reader, std::string_view tableLabel,
                                              std::string_view oobPrefix) {
        TOPO_READ(count, reader.readCount(kMinStringBytes, tableLabel));
        StringTableReader table;
        table.oobPrefix_ = oobPrefix;
        table.strings_.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            TOPO_READ(s, reader.readString());
            table.strings_.push_back(std::move(s));
        }
        return table;
    }

    Result<const std::string*> resolve(uint32_t idx) const {
        if (idx >= strings_.size()) {
            return Error{ErrorCode::InvalidData,
                         std::string(oobPrefix_) + ": " + std::to_string(idx)};
        }
        return &strings_[idx];
    }

    Result<std::string> readRef(ByteReader& reader) const {
        TOPO_READ(idx, reader.readU32());
        TOPO_READ(ptr, resolve(idx));
        return *ptr;
    }

    Result<std::optional<std::string>> readOptionalRef(ByteReader& reader) const {
        TOPO_READ(idx, reader.readU32());
        if (idx == kNullStringId) {
            return std::optional<std::string>{std::nullopt};
        }
        TOPO_READ(ptr, resolve(idx));
        return std::optional<std::string>{*ptr};
    }

    Result<std::vector<std::string>> readRefList(ByteReader& reader, std::string_view what) const {
        TOPO_READ(count, reader.readCount(kMinStringRefBytes, what));
        std::vector<std::string> out;
        out.reserve(count);
        for (uint32_t i = 0; i < count; ++i) {
            TOPO_READ(val, readRef(reader));
            out.push_back(std::move(val));
        }
        return out;
    }

private:
    std::string_view oobPrefix_{"String table index out of bounds"};
    std::vector<std::string> strings_;
};

Result<json> compressToEnvelope(std::span<const std::byte> binaryBytes, int compressionLevel,
                                std::string_view format) {
    auto compressor = compression::CompressionRegistry::instance().createCompressor(
        compression::CompressionAlgorithm::Zstandard);
    if (!compressor) {
        return Error{ErrorCode::InternalError, "Failed to create Zstandard compressor"};
    }

    TOPO_READ(compResult,
              compressor->compress(binaryBytes, static_cast<uint8_t>(compressionLevel)));
    const bool isZstd = (compResult.algorithm == compression::CompressionAlgorithm::Zstandard);

    json envelope;
    envelope["format"] = std::string(format);
    envelope["compression"] = isZstd ? "zstd" : "none";
    envelope["uncompressed_bytes"] = binaryBytes.size();
    envelope["compressed_bytes"] = compResult.data.size();
    envelope["data_b64"] = encodeBase64(compResult.data);
    return envelope;
}

Result<std::string> envelopeString(const json& envelope, const char* key, std::string fallback) {
    auto it = envelope.find(key);
    if (it == envelope.end()) {
        return fallback;
    }
    if (!it->is_string()) {
        return Error{ErrorCode::InvalidData, std::string("Topology snapshot envelope field '") +
                                                 key + "' must be a string"};
    }
    return it->get<std::string>();
}

Result<size_t> envelopeUnsigned(const json& envelope, const char* key) {
    auto it = envelope.find(key);
    if (it == envelope.end()) {
        return size_t{0};
    }
    if (!it->is_number_unsigned()) {
        return Error{ErrorCode::InvalidData, std::string("Topology snapshot envelope field '") +
                                                 key + "' must be an unsigned integer"};
    }
    const auto value = it->get<uint64_t>();
    if (value > std::numeric_limits<size_t>::max()) {
        return Error{ErrorCode::InvalidData,
                     std::string("Topology snapshot envelope field '") + key + "' is too large"};
    }
    return static_cast<size_t>(value);
}

bool startsWithMagic(std::span<const std::byte> bytes, uint32_t expectedMagic) {
    if (bytes.size() < 4) {
        return false;
    }
    const uint32_t magic = static_cast<uint32_t>(std::to_integer<uint8_t>(bytes[0])) |
                           (static_cast<uint32_t>(std::to_integer<uint8_t>(bytes[1])) << 8) |
                           (static_cast<uint32_t>(std::to_integer<uint8_t>(bytes[2])) << 16) |
                           (static_cast<uint32_t>(std::to_integer<uint8_t>(bytes[3])) << 24);
    return magic == expectedMagic;
}

Result<std::vector<std::byte>> decompressEnvelopeBytes(const json& envelope, uint32_t magic) {
    TOPO_READ(b64, envelopeString(envelope, "data_b64", ""));
    if (b64.empty()) {
        return Error{ErrorCode::InvalidData, "Compressed topology snapshot missing data_b64"};
    }
    TOPO_READ(compAlgo, envelopeString(envelope, "compression", "zstd"));
    TOPO_READ(expectedSize, envelopeUnsigned(envelope, "uncompressed_bytes"));
    TOPO_READ(compressed, decodeBase64(b64));

    if (compAlgo == "none" || startsWithMagic(compressed, magic)) {
        return compressed;
    }
    if (compAlgo != "zstd") {
        return Error{ErrorCode::InvalidData,
                     "Unsupported topology snapshot compression: " + compAlgo};
    }

    const size_t maxByRatio =
        compressed.size() > kMaxSnapshotUncompressedBytes / kMaxSnapshotCompressionRatio
            ? kMaxSnapshotUncompressedBytes
            : compressed.size() * kMaxSnapshotCompressionRatio;
    if (expectedSize > std::min(kMaxSnapshotUncompressedBytes, maxByRatio)) {
        return Error{ErrorCode::InvalidData,
                     "Topology snapshot uncompressed_bytes exceeds the allowed bound"};
    }

    auto compressor = compression::CompressionRegistry::instance().createCompressor(
        compression::CompressionAlgorithm::Zstandard);
    if (!compressor) {
        return Error{ErrorCode::InternalError, "Failed to create Zstandard compressor"};
    }
    TOPO_READ(decompressed, compressor->decompress(compressed, expectedSize));
    if (expectedSize != 0 && decompressed.size() != expectedSize) {
        return Error{ErrorCode::InvalidData,
                     "Topology snapshot decompressed size does not match uncompressed_bytes"};
    }
    return decompressed;
}

Result<std::vector<std::byte>> parseEnvelopePayload(std::string_view payload,
                                                    std::string_view expectedFormat,
                                                    uint32_t expectedMagic,
                                                    std::string_view label) {
    if (payload.empty()) {
        return Error{ErrorCode::InvalidArgument, "Empty " + std::string(label) + " payload"};
    }
    auto parsed = json::parse(payload, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return Error{ErrorCode::SerializationError,
                     "Failed to parse " + std::string(label) + " JSON"};
    }
    TOPO_READ(format, envelopeString(parsed, "format", ""));
    if (format != expectedFormat) {
        return Error{ErrorCode::InvalidData,
                     "Unsupported " + std::string(label) + " format: " + format};
    }
    return decompressEnvelopeBytes(parsed, expectedMagic);
}

} // namespace

std::string encodeBase64(std::span<const std::byte> bytes) {
    return yams::crypto::base64Encode(bytes);
}

Result<std::vector<std::byte>> decodeBase64(std::string_view s) {
    auto decoded = yams::crypto::base64Decode(s);
    if (!decoded) {
        return Error{ErrorCode::InvalidData, "Invalid base64 encoding"};
    }
    return std::move(*decoded);
}

Result<std::vector<std::byte>> serializeTopologyBatchBinary(const TopologyArtifactBatch& batch) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeBinary");
    ByteWriter writer;
    writer.reserve(1024 + batch.clusters.size() * 128 + batch.memberships.size() * 64);

    // 1. Header
    writer.writeU32(kTopologyBinaryMagic);
    writer.writeU32(kTopologyBinaryVersion);
    writer.writeU8(static_cast<uint8_t>(batch.inputKind));
    writer.writeU8(static_cast<uint8_t>(batch.representativeRule));
    writer.writeU8(0);
    writer.writeU8(0);
    writer.writeU64(batch.generatedAtUnixSeconds);
    writer.writeU64(batch.topologyEpoch);

    // 2. Batch-level metadata strings
    writer.writeString(batch.snapshotId);
    writer.writeString(batch.algorithm);
    writer.writeString(batch.embeddingSpaceIdentity);
    writer.writeString(batch.protectedRelationIdentity);

    // 3. String Table (interning repeated hashes and cluster IDs)
    StringTableBuilder strings;
    for (const auto& cluster : batch.clusters) {
        strings.intern(cluster.clusterId);
        strings.internOptional(cluster.parentClusterId);
        if (cluster.medoid.has_value()) {
            strings.intern(cluster.medoid->clusterId);
            strings.intern(cluster.medoid->documentHash);
            strings.intern(cluster.medoid->filePath);
        }
        for (const auto& hash : cluster.memberDocumentHashes) {
            strings.intern(hash);
        }
        for (const auto& overlapId : cluster.overlapClusterIds) {
            strings.intern(overlapId);
        }
        for (const auto& rep : cluster.routingRepresentatives) {
            strings.intern(rep.documentHash);
        }
    }
    for (const auto& membership : batch.memberships) {
        strings.intern(membership.documentHash);
        strings.intern(membership.clusterId);
        strings.internOptional(membership.parentClusterId);
        for (const auto& overlapId : membership.overlapClusterIds) {
            strings.intern(overlapId);
        }
    }
    strings.writeTo(writer);

    // 4. Clusters
    writer.writeU32(toU32(batch.clusters.size()));
    for (const auto& cluster : batch.clusters) {
        writer.writeU32(strings.intern(cluster.clusterId));
        writer.writeU32(strings.internOptional(cluster.parentClusterId));
        writer.writeU32(toU32(cluster.level));
        writer.writeU32(toU32(cluster.memberCount));
        writer.writeDouble(cluster.persistenceScore);
        writer.writeDouble(cluster.cohesionScore);
        writer.writeDouble(cluster.densityScore);
        writer.writeDouble(cluster.bridgeMass);
        writer.writeU32(toU32(cluster.protectedPairCount));
        writer.writeU32(toU32(cluster.preservedProtectedPairCount));

        if (cluster.medoid.has_value()) {
            writer.writeU8(1);
            writer.writeU32(strings.intern(cluster.medoid->clusterId));
            writer.writeU32(strings.intern(cluster.medoid->documentHash));
            writer.writeU32(strings.intern(cluster.medoid->filePath));
            writer.writeDouble(cluster.medoid->representativeScore);
        } else {
            writer.writeU8(0);
        }

        writer.writeU32(toU32(cluster.memberDocumentHashes.size()));
        for (const auto& hash : cluster.memberDocumentHashes) {
            writer.writeU32(strings.intern(hash));
        }

        writer.writeU32(toU32(cluster.overlapClusterIds.size()));
        for (const auto& overlapId : cluster.overlapClusterIds) {
            writer.writeU32(strings.intern(overlapId));
        }

        writer.writeU32(toU32(cluster.centroidEmbedding.size()));
        writer.writeFloatSpan(cluster.centroidEmbedding);

        writer.writeU32(toU32(cluster.routingRepresentatives.size()));
        for (const auto& rep : cluster.routingRepresentatives) {
            writer.writeU32(strings.intern(rep.documentHash));
            writer.writeU32(toU32(rep.embedding.size()));
            writer.writeFloatSpan(rep.embedding);
        }
    }

    // 5. Memberships
    writer.writeU32(toU32(batch.memberships.size()));
    for (const auto& membership : batch.memberships) {
        writer.writeU32(strings.intern(membership.documentHash));
        writer.writeU32(strings.intern(membership.clusterId));
        writer.writeU32(strings.internOptional(membership.parentClusterId));
        writer.writeU32(toU32(membership.clusterLevel));
        writer.writeDouble(membership.persistenceScore);
        writer.writeDouble(membership.cohesionScore);
        writer.writeDouble(membership.bridgeScore);
        writer.writeU8(static_cast<uint8_t>(membership.role));
        writer.writeU32(toU32(membership.overlapClusterIds.size()));
        for (const auto& overlapId : membership.overlapClusterIds) {
            writer.writeU32(strings.intern(overlapId));
        }
    }

    return writer.take();
}

Result<TopologyArtifactBatch> deserializeTopologyBatchBinary(std::span<const std::byte> bytes) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeBinary");
    ByteReader reader(bytes);

    TOPO_READ(magic, reader.readU32());
    if (magic != kTopologyBinaryMagic) {
        return Error{ErrorCode::InvalidData, "Invalid magic in topology binary"};
    }
    TOPO_READ(version, reader.readU32());
    if (version != kTopologyBinaryVersion) {
        return Error{ErrorCode::InvalidData,
                     "Unsupported topology binary version: " + std::to_string(version)};
    }
    TOPO_READ(inputKindRaw, reader.readU8());
    TOPO_READ(pad0, reader.readU8());
    TOPO_READ(pad1, reader.readU8());
    TOPO_READ(pad2, reader.readU8());
    (void)pad1;
    (void)pad2;
    if (pad0 > static_cast<uint8_t>(RepresentativeRule::Medoid)) {
        return Error{ErrorCode::InvalidData,
                     "Unknown topology representative rule: " + std::to_string(pad0)};
    }
    TOPO_READ(genAt, reader.readU64());
    TOPO_READ(epoch, reader.readU64());

    TopologyArtifactBatch batch;
    batch.inputKind = static_cast<TopologyInputKind>(inputKindRaw);
    batch.representativeRule = static_cast<RepresentativeRule>(pad0);
    batch.generatedAtUnixSeconds = genAt;
    batch.topologyEpoch = epoch;

    TOPO_READ(snapId, reader.readString());
    TOPO_READ(algo, reader.readString());
    TOPO_READ(embSpace, reader.readString());
    TOPO_READ(protRel, reader.readString());
    batch.snapshotId = std::move(snapId);
    batch.algorithm = std::move(algo);
    batch.embeddingSpaceIdentity = std::move(embSpace);
    batch.protectedRelationIdentity = std::move(protRel);

    TOPO_READ(strings, StringTableReader::readFrom(reader, "string table",
                                                   "String table index out of bounds"));

    // 4. Clusters
    TOPO_READ(clusterCount, reader.readCount(kMinClusterBytes, "cluster"));
    batch.clusters.reserve(clusterCount);
    for (uint32_t i = 0; i < clusterCount; ++i) {
        ClusterArtifact cluster;
        TOPO_READ(clusterId, strings.readRef(reader));
        TOPO_READ(parentClusterId, strings.readOptionalRef(reader));
        TOPO_READ(level, reader.readU32());
        TOPO_READ(memberCount, reader.readU32());
        TOPO_READ(persistence, reader.readDouble());
        TOPO_READ(cohesion, reader.readDouble());
        TOPO_READ(density, reader.readDouble());
        TOPO_READ(bridgeMass, reader.readDouble());
        TOPO_READ(protectedPairCount, reader.readU32());
        TOPO_READ(preservedProtectedPairCount, reader.readU32());
        TOPO_READ(hasMedoid, reader.readU8());

        cluster.clusterId = std::move(clusterId);
        cluster.parentClusterId = std::move(parentClusterId);
        cluster.level = level;
        cluster.memberCount = memberCount;
        cluster.persistenceScore = persistence;
        cluster.cohesionScore = cohesion;
        cluster.densityScore = density;
        cluster.bridgeMass = bridgeMass;
        cluster.protectedPairCount = protectedPairCount;
        cluster.preservedProtectedPairCount = preservedProtectedPairCount;

        if (hasMedoid == 1) {
            TOPO_READ(mcId, strings.readRef(reader));
            TOPO_READ(mdHash, strings.readRef(reader));
            TOPO_READ(mfPath, strings.readRef(reader));
            TOPO_READ(mScore, reader.readDouble());
            cluster.medoid = ClusterRepresentative{
                .clusterId = std::move(mcId),
                .documentHash = std::move(mdHash),
                .filePath = std::move(mfPath),
                .representativeScore = mScore,
            };
        }

        TOPO_READ(memberHashes, strings.readRefList(reader, "member hash"));
        TOPO_READ(overlapIds, strings.readRefList(reader, "overlap cluster"));
        TOPO_READ(centroidDim, reader.readCount(kMinFloatBytes, "centroid dimension"));
        TOPO_READ(centroidEmbedding, reader.readFloatVector(centroidDim));
        cluster.memberDocumentHashes = std::move(memberHashes);
        cluster.overlapClusterIds = std::move(overlapIds);
        cluster.centroidEmbedding = std::move(centroidEmbedding);

        TOPO_READ(routingRepCount, reader.readCount(kMinRoutingRepBytes, "routing representative"));
        cluster.routingRepresentatives.reserve(routingRepCount);
        for (uint32_t j = 0; j < routingRepCount; ++j) {
            TOPO_READ(rHash, strings.readRef(reader));
            TOPO_READ(rDim, reader.readCount(kMinFloatBytes, "routing embedding dimension"));
            TOPO_READ(rEmb, reader.readFloatVector(rDim));
            cluster.routingRepresentatives.push_back(ClusterRoutingRepresentative{
                .documentHash = std::move(rHash),
                .embedding = std::move(rEmb),
            });
        }
        batch.clusters.push_back(std::move(cluster));
    }

    // 5. Memberships
    TOPO_READ(membershipCount, reader.readCount(kMinMembershipBytes, "membership"));
    batch.memberships.reserve(membershipCount);
    for (uint32_t i = 0; i < membershipCount; ++i) {
        TOPO_READ(docHash, strings.readRef(reader));
        TOPO_READ(cId, strings.readRef(reader));
        TOPO_READ(parentId, strings.readOptionalRef(reader));
        TOPO_READ(clusterLevel, reader.readU32());
        TOPO_READ(persistence, reader.readDouble());
        TOPO_READ(cohesion, reader.readDouble());
        TOPO_READ(bridge, reader.readDouble());
        TOPO_READ(role, reader.readU8());
        TOPO_READ(overlaps, strings.readRefList(reader, "overlap cluster"));

        DocumentClusterMembership membership;
        membership.documentHash = std::move(docHash);
        membership.clusterId = std::move(cId);
        membership.parentClusterId = std::move(parentId);
        membership.clusterLevel = clusterLevel;
        membership.persistenceScore = persistence;
        membership.cohesionScore = cohesion;
        membership.bridgeScore = bridge;
        membership.role = static_cast<DocumentTopologyRole>(role);
        membership.overlapClusterIds = std::move(overlaps);
        batch.memberships.push_back(std::move(membership));
    }

    if (!reader.atEnd()) {
        return Error{ErrorCode::InvalidData, "Trailing bytes after topology binary payload"};
    }
    return batch;
}

Result<std::string> serializeTopologyBatchCompressed(const TopologyArtifactBatch& batch,
                                                     int compressionLevel) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeCompressed");
    TOPO_READ(binary, serializeTopologyBatchBinary(batch));
    TOPO_READ(envelope, compressToEnvelope(binary, compressionLevel, "zstd_binary_v1"));
    envelope["snapshot_id"] = batch.snapshotId;
    envelope["algorithm"] = batch.algorithm;
    envelope["topology_epoch"] = batch.topologyEpoch;
    envelope["cluster_count"] = batch.clusters.size();
    envelope["membership_count"] = batch.memberships.size();
    envelope["generated_at_unix_seconds"] = batch.generatedAtUnixSeconds;
    return envelope.dump();
}

Result<TopologyArtifactBatch> deserializeTopologyBatchCompressed(std::string_view payload) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeCompressed");
    if (payload.empty()) {
        return Error{ErrorCode::InvalidArgument, "Empty topology snapshot payload"};
    }
    auto parsed = json::parse(payload, nullptr, false);
    if (parsed.is_discarded()) {
        return Error{ErrorCode::SerializationError, "Failed to parse topology snapshot JSON"};
    }
    if (parsed.is_object() && parsed.contains("format")) {
        TOPO_READ(format, envelopeString(parsed, "format", ""));
        if (format != "zstd_binary_v1") {
            return Error{ErrorCode::InvalidData, "Unsupported topology snapshot format: " + format};
        }
        TOPO_READ(bytes, decompressEnvelopeBytes(parsed, kTopologyBinaryMagic));
        return deserializeTopologyBatchBinary(bytes);
    }
    try {
        return legacyBatchFromJson(parsed);
    } catch (const json::exception& e) {
        return Error{ErrorCode::InvalidData,
                     std::string("Malformed legacy topology snapshot JSON: ") + e.what()};
    }
}

// ---------------------------------------------------------------------------------------------
// Road sidecar
// ---------------------------------------------------------------------------------------------

std::vector<ClusterMemberOrder> collectTopologyMemberOrders(const TopologyArtifactBatch& batch) {
    std::vector<ClusterMemberOrder> orders;
    for (const auto& cluster : batch.clusters) {
        if (cluster.orderKind == RoadOrderKind::None || cluster.orderedMembers.empty()) {
            continue;
        }
        orders.push_back(ClusterMemberOrder{.clusterId = cluster.clusterId,
                                            .kind = cluster.orderKind,
                                            .permutation = cluster.orderedMembers});
    }
    std::ranges::sort(orders, {}, &ClusterMemberOrder::clusterId);
    return orders;
}

Result<std::vector<std::byte>>
serializeTopologyRoadSidecarBinary(const TopologyRoadSidecar& sidecar) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeRoadSidecarBinary");
    ByteWriter writer;
    writer.reserve(64 + sidecar.snapshotId.size() + sidecar.roads.size() * 48 +
                   sidecar.memberOrders.size() * 32);
    const uint32_t version = sidecar.memberOrders.empty() ? kTopologyRoadVersionProvenance
                                                          : kTopologyRoadVersionMemberOrders;

    writer.writeU32(kTopologyRoadMagic);
    writer.writeU32(version);
    writer.writeU32(toU32(sidecar.maxPerCluster));
    writer.writeU32(0);
    writer.writeString(sidecar.snapshotId);
    writer.writeU64(sidecar.roadsFullBuildEpoch);
    writer.writeU32(sidecar.roadsIncrementalPasses);

    StringTableBuilder strings;
    for (const auto& road : sidecar.roads) {
        strings.intern(road.fromClusterId);
        strings.intern(road.toClusterId);
    }
    for (const auto& order : sidecar.memberOrders) {
        strings.intern(order.clusterId);
    }
    strings.writeTo(writer);

    writer.writeU32(toU32(sidecar.roads.size()));
    for (const auto& road : sidecar.roads) {
        writer.writeU32(strings.intern(road.fromClusterId));
        writer.writeU32(strings.intern(road.toClusterId));
        writer.writeDouble(road.weight);
    }

    if (version >= kTopologyRoadVersionMemberOrders) {
        writer.writeU32(toU32(sidecar.memberOrders.size()));
        for (const auto& order : sidecar.memberOrders) {
            writer.writeU32(strings.intern(order.clusterId));
            writer.writeU32(static_cast<uint32_t>(order.kind));
            writer.writeU32(toU32(order.permutation.size()));
            for (const uint32_t index : order.permutation) {
                writer.writeU32(index);
            }
        }
    }
    return writer.take();
}

Result<TopologyRoadSidecar> deserializeTopologyRoadSidecarBinary(std::span<const std::byte> bytes) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeRoadSidecarBinary");
    ByteReader reader(bytes);

    TOPO_READ(magic, reader.readU32());
    if (magic != kTopologyRoadMagic) {
        return Error{ErrorCode::InvalidData, "Invalid magic in topology road sidecar"};
    }
    TOPO_READ(version, reader.readU32());
    if (version < kTopologyRoadMinVersion || version > kTopologyRoadVersion) {
        return Error{ErrorCode::InvalidData,
                     "Unsupported topology road sidecar version: " + std::to_string(version)};
    }
    TOPO_READ(maxPerCluster, reader.readU32());
    TOPO_READ(reserved, reader.readU32());
    (void)reserved;

    TopologyRoadSidecar sidecar;
    sidecar.maxPerCluster = maxPerCluster;
    TOPO_READ(snapshotId, reader.readString());
    sidecar.snapshotId = std::move(snapshotId);
    if (version >= kTopologyRoadVersionProvenance) {
        TOPO_READ(fullBuildEpoch, reader.readU64());
        TOPO_READ(incrementalPasses, reader.readU32());
        sidecar.roadsFullBuildEpoch = fullBuildEpoch;
        sidecar.roadsIncrementalPasses = incrementalPasses;
    }

    TOPO_READ(strings, StringTableReader::readFrom(reader, "road cluster-id table",
                                                   "Road cluster-id index out of bounds"));

    TOPO_READ(roadCount, reader.readCount(kMinRoadBytes, "road"));
    sidecar.roads.reserve(roadCount);
    for (uint32_t i = 0; i < roadCount; ++i) {
        TOPO_READ(from, strings.readRef(reader));
        TOPO_READ(to, strings.readRef(reader));
        TOPO_READ(weight, reader.readDouble());
        sidecar.roads.push_back(ClusterRoad{
            .fromClusterId = std::move(from), .toClusterId = std::move(to), .weight = weight});
    }

    if (version >= kTopologyRoadVersionMemberOrders) {
        TOPO_READ(orderCount, reader.readCount(kMinMemberOrderBytes, "member order"));
        sidecar.memberOrders.reserve(orderCount);
        for (uint32_t i = 0; i < orderCount; ++i) {
            TOPO_READ(clusterId, strings.readRef(reader));
            TOPO_READ(kindWire, reader.readU32());
            const auto kind = roadOrderKindFromWire(kindWire);
            if (!kind.has_value()) {
                return Error{ErrorCode::InvalidData,
                             "Unknown topology member order kind: " + std::to_string(kindWire)};
            }
            TOPO_READ(length,
                      reader.readCount(kMinMemberOrderIndexBytes, "member order permutation"));
            ClusterMemberOrder order;
            order.clusterId = std::move(clusterId);
            order.kind = *kind;
            order.permutation.reserve(length);
            for (uint32_t j = 0; j < length; ++j) {
                TOPO_READ(index, reader.readU32());
                order.permutation.push_back(index);
            }
            sidecar.memberOrders.push_back(std::move(order));
        }
    }

    if (!reader.atEnd()) {
        return Error{ErrorCode::InvalidData, "Trailing bytes after topology road sidecar"};
    }
    return sidecar;
}

Result<std::string> serializeTopologyRoadSidecarCompressed(const TopologyRoadSidecar& sidecar,
                                                           int compressionLevel) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeRoadSidecarCompressed");
    TOPO_READ(binary, serializeTopologyRoadSidecarBinary(sidecar));
    TOPO_READ(envelope, compressToEnvelope(binary, compressionLevel, kTopologyRoadEnvelopeFormat));
    envelope["snapshot_id"] = sidecar.snapshotId;
    envelope["road_count"] = sidecar.roads.size();
    envelope["max_per_cluster"] = sidecar.maxPerCluster;
    envelope["roads_full_build_epoch"] = sidecar.roadsFullBuildEpoch;
    envelope["roads_incremental_passes"] = sidecar.roadsIncrementalPasses;
    envelope["member_order_count"] = sidecar.memberOrders.size();
    return envelope.dump();
}

Result<TopologyRoadSidecar> deserializeTopologyRoadSidecarCompressed(std::string_view payload) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeRoadSidecarCompressed");
    TOPO_READ(bytes, parseEnvelopePayload(payload, kTopologyRoadEnvelopeFormat, kTopologyRoadMagic,
                                          "topology road sidecar"));
    return deserializeTopologyRoadSidecarBinary(bytes);
}

std::optional<std::string> validateTopologyRoadSidecar(const TopologyArtifactBatch& batch,
                                                       const TopologyRoadSidecar& sidecar) {
    if (sidecar.roads.empty()) {
        return std::nullopt;
    }
    if (sidecar.snapshotId != batch.snapshotId) {
        return "road_snapshot_mismatch";
    }
    std::unordered_set<std::string_view> clusterIds;
    clusterIds.reserve(batch.clusters.size());
    for (const auto& cluster : batch.clusters) {
        clusterIds.insert(cluster.clusterId);
    }
    std::unordered_map<std::string_view, size_t> perSource;
    perSource.reserve(batch.clusters.size());
    for (const auto& road : sidecar.roads) {
        if (!clusterIds.contains(road.fromClusterId) || !clusterIds.contains(road.toClusterId)) {
            return "road_endpoint_not_cluster";
        }
        if (road.fromClusterId == road.toClusterId) {
            return "road_self_loop";
        }
        if (!std::isfinite(road.weight) || road.weight < 0.0) {
            return "road_weight_invalid";
        }
        if (++perSource[road.fromClusterId] > sidecar.maxPerCluster) {
            return "road_count_exceeds_max_per_cluster";
        }
    }
    return std::nullopt;
}

std::size_t attachTopologyMemberOrders(TopologyArtifactBatch& batch,
                                       const TopologyRoadSidecar& sidecar) {
    YAMS_ZONE_SCOPED_N("topology::codec::attachMemberOrders");
    for (auto& cluster : batch.clusters) {
        cluster.orderKind = RoadOrderKind::None;
        cluster.orderedMembers.clear();
    }
    batch.orderUnavailableReason.clear();
    if (sidecar.memberOrders.empty()) {
        return 0;
    }
    auto report = [&](std::string_view token, std::string_view clusterId) {
        if (!batch.orderUnavailableReason.empty()) {
            batch.orderUnavailableReason.push_back(';');
        }
        batch.orderUnavailableReason.append(token);
        if (!clusterId.empty()) {
            batch.orderUnavailableReason.push_back(':');
            batch.orderUnavailableReason.append(clusterId);
        }
    };
    if (sidecar.snapshotId != batch.snapshotId) {
        report("order_snapshot_mismatch", {});
        return 0;
    }

    std::unordered_map<std::string_view, ClusterArtifact*> clustersById;
    clustersById.reserve(batch.clusters.size());
    for (auto& cluster : batch.clusters) {
        clustersById.emplace(cluster.clusterId, &cluster);
    }
    std::size_t attached = 0;
    for (const auto& order : sidecar.memberOrders) {
        const auto it = clustersById.find(order.clusterId);
        if (it == clustersById.end()) {
            report("order_cluster_not_found", order.clusterId);
            continue;
        }
        ClusterArtifact& cluster = *it->second;
        if (order.kind == RoadOrderKind::None) {
            report("order_kind_invalid", order.clusterId);
            continue;
        }
        if (cluster.orderKind != RoadOrderKind::None) {
            report("order_duplicate_cluster", order.clusterId);
            continue;
        }
        if (auto invalid =
                validateMemberPermutation(order.permutation, cluster.memberDocumentHashes.size());
            invalid.has_value()) {
            report(*invalid, order.clusterId);
            continue;
        }
        cluster.orderKind = order.kind;
        cluster.orderedMembers = order.permutation;
        ++attached;
    }
    return attached;
}

// ---------------------------------------------------------------------------------------------
// Route-fit sidecar
// ---------------------------------------------------------------------------------------------

TopologyRouteFitSidecar collectTopologyRouteFit(const TopologyArtifactBatch& batch) {
    TopologyRouteFitSidecar sidecar;
    sidecar.snapshotId = batch.snapshotId;
    sidecar.embeddingSpaceIdentity = batch.embeddingSpaceIdentity;
    sidecar.provenance = batch.routeFit;
    for (const auto& cluster : batch.clusters) {
        if (cluster.fittedRouteVector.empty()) {
            continue;
        }
        if (sidecar.dim == 0) {
            sidecar.dim = toU32(cluster.fittedRouteVector.size());
        }
        if (cluster.fittedRouteVector.size() == sidecar.dim) {
            sidecar.vectors.push_back({cluster.clusterId, cluster.fittedRouteVector});
        }
    }
    std::ranges::sort(sidecar.vectors, {}, &TopologyRouteFitSidecar::Entry::clusterId);
    return sidecar;
}

Result<std::vector<std::byte>>
serializeTopologyRouteFitSidecarBinary(const TopologyRouteFitSidecar& sidecar) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeRouteFitSidecarBinary");
    for (const auto& entry : sidecar.vectors) {
        if (entry.vector.size() != sidecar.dim) {
            return Error{ErrorCode::InvalidArgument,
                         "route-fit vector does not match the sidecar dimension"};
        }
    }
    ByteWriter writer;
    writer.reserve(64 + sidecar.vectors.size() * (32 + sidecar.dim * sizeof(float)));
    writer.writeU32(kTopologyRouteFitMagic);
    writer.writeU32(kTopologyRouteFitVersion);
    writer.writeString(sidecar.snapshotId);
    writer.writeString(sidecar.embeddingSpaceIdentity);
    writer.writeU32(sidecar.dim);
    writer.writeDouble(sidecar.provenance.chosenStrength);
    writer.writeDouble(sidecar.provenance.centroidHoldoutRecall);
    writer.writeDouble(sidecar.provenance.fittedHoldoutRecall);
    writer.writeU32(sidecar.provenance.fitQueries);
    writer.writeU32(sidecar.provenance.holdoutQueries);
    writer.writeU32(sidecar.provenance.loggedQueries);
    writer.writeU32(sidecar.provenance.generatedQueries);
    writer.writeU64(sidecar.provenance.fittedAtEpoch);
    writer.writeU32(toU32(sidecar.vectors.size()));
    for (const auto& entry : sidecar.vectors) {
        writer.writeString(entry.clusterId);
        writer.writeFloatSpan(entry.vector);
    }
    return writer.take();
}

Result<TopologyRouteFitSidecar>
deserializeTopologyRouteFitSidecarBinary(std::span<const std::byte> bytes) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeRouteFitSidecarBinary");
    ByteReader reader(bytes);
    TOPO_READ(magic, reader.readU32());
    if (magic != kTopologyRouteFitMagic) {
        return Error{ErrorCode::InvalidData, "Invalid magic in topology route-fit sidecar"};
    }
    TOPO_READ(version, reader.readU32());
    if (version != kTopologyRouteFitVersion) {
        return Error{ErrorCode::InvalidData,
                     "Unsupported topology route-fit sidecar version: " + std::to_string(version)};
    }
    TopologyRouteFitSidecar sidecar;
    TOPO_READ(snapshotId, reader.readString());
    TOPO_READ(spaceIdentity, reader.readString());
    TOPO_READ(dim, reader.readU32());
    TOPO_READ(strength, reader.readDouble());
    TOPO_READ(centroidRecall, reader.readDouble());
    TOPO_READ(fittedRecall, reader.readDouble());
    TOPO_READ(fitQueries, reader.readU32());
    TOPO_READ(holdoutQueries, reader.readU32());
    TOPO_READ(loggedQueries, reader.readU32());
    TOPO_READ(generatedQueries, reader.readU32());
    TOPO_READ(fittedAtEpoch, reader.readU64());
    sidecar.snapshotId = std::move(snapshotId);
    sidecar.embeddingSpaceIdentity = std::move(spaceIdentity);
    sidecar.dim = dim;
    sidecar.provenance = RouteFitProvenance{.chosenStrength = strength,
                                            .centroidHoldoutRecall = centroidRecall,
                                            .fittedHoldoutRecall = fittedRecall,
                                            .fitQueries = fitQueries,
                                            .holdoutQueries = holdoutQueries,
                                            .loggedQueries = loggedQueries,
                                            .generatedQueries = generatedQueries,
                                            .fittedAtEpoch = fittedAtEpoch};

    const std::size_t minEntryBytes = sizeof(uint32_t) + std::size_t{sidecar.dim} * sizeof(float);
    TOPO_READ(count, reader.readCount(minEntryBytes, "route-fit vector"));
    sidecar.vectors.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
        TOPO_READ(clusterId, reader.readString());
        TOPO_READ(vec, reader.readFloatVector(sidecar.dim));
        sidecar.vectors.push_back(TopologyRouteFitSidecar::Entry{.clusterId = std::move(clusterId),
                                                                 .vector = std::move(vec)});
    }
    if (!reader.atEnd()) {
        return Error{ErrorCode::InvalidData, "Trailing bytes in topology route-fit sidecar"};
    }
    return sidecar;
}

#undef TOPO_READ

Result<std::string>
serializeTopologyRouteFitSidecarCompressed(const TopologyRouteFitSidecar& sidecar,
                                           int compressionLevel) {
    YAMS_ZONE_SCOPED_N("topology::codec::serializeRouteFitSidecarCompressed");
    auto binary = serializeTopologyRouteFitSidecarBinary(sidecar);
    if (!binary) {
        return binary.error();
    }
    auto envelope =
        compressToEnvelope(binary.value(), compressionLevel, kTopologyRouteFitEnvelopeFormat);
    if (!envelope) {
        return envelope.error();
    }
    envelope.value()["snapshot_id"] = sidecar.snapshotId;
    envelope.value()["fitted_clusters"] = sidecar.vectors.size();
    envelope.value()["dim"] = sidecar.dim;
    return envelope.value().dump();
}

Result<TopologyRouteFitSidecar>
deserializeTopologyRouteFitSidecarCompressed(std::string_view payload) {
    YAMS_ZONE_SCOPED_N("topology::codec::deserializeRouteFitSidecarCompressed");
    auto bytes = parseEnvelopePayload(payload, kTopologyRouteFitEnvelopeFormat,
                                      kTopologyRouteFitMagic, "topology route-fit sidecar");
    if (!bytes) {
        return bytes.error();
    }
    return deserializeTopologyRouteFitSidecarBinary(bytes.value());
}

std::size_t attachTopologyRouteFit(TopologyArtifactBatch& batch,
                                   const TopologyRouteFitSidecar& sidecar) {
    YAMS_ZONE_SCOPED_N("topology::codec::attachRouteFit");
    for (auto& cluster : batch.clusters) {
        cluster.fittedRouteVector.clear();
    }
    batch.routeFit = RouteFitProvenance{};
    batch.routeFitUnavailableReason.clear();
    if (sidecar.vectors.empty()) {
        return 0;
    }
    if (sidecar.snapshotId != batch.snapshotId) {
        batch.routeFitUnavailableReason = "route_fit_snapshot_mismatch";
        return 0;
    }
    if (sidecar.embeddingSpaceIdentity != batch.embeddingSpaceIdentity) {
        batch.routeFitUnavailableReason = "route_fit_space_mismatch";
        return 0;
    }
    if (sidecar.dim == 0) {
        batch.routeFitUnavailableReason = "route_fit_dim_invalid";
        return 0;
    }
    std::unordered_map<std::string_view, ClusterArtifact*> byId;
    byId.reserve(batch.clusters.size());
    for (auto& cluster : batch.clusters) {
        byId.emplace(cluster.clusterId, &cluster);
    }
    std::size_t attached = 0;
    std::size_t skipped = 0;
    for (const auto& entry : sidecar.vectors) {
        const auto it = byId.find(entry.clusterId);
        const bool usable =
            it != byId.end() && it->second->fittedRouteVector.empty() &&
            entry.vector.size() == sidecar.dim &&
            it->second->centroidEmbedding.size() == sidecar.dim &&
            std::ranges::all_of(entry.vector, [](float value) { return std::isfinite(value); });
        if (!usable) {
            ++skipped;
            continue;
        }
        it->second->fittedRouteVector = entry.vector;
        ++attached;
    }
    if (attached > 0) {
        batch.routeFit = sidecar.provenance;
    }
    if (skipped > 0) {
        batch.routeFitUnavailableReason = "route_fit_entries_skipped:" + std::to_string(skipped);
    }
    return attached;
}

} // namespace yams::topology
