// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// pi-lens-ignore: fatal error
#include <yams/daemon/p2p/p2p_delta.h>
#include <yams/profiling.h>

#include "p2p_json.h"
#include "p2p_session_internal.h"

// pi-lens-ignore: fatal error
#include <yams/memory_sync/key_policy.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

namespace yams::daemon::p2p {

namespace {

using detail::FrameSource;
using detail::Json;
using detail::readJson;
using detail::readJsonFrame;
using detail::writeJson;

constexpr std::size_t kMaxDeltaErrorStageBytes = 64;
constexpr std::size_t kMaxDeltaErrorMessageBytes = 512;

Json deltaErrorJson(std::string_view stage, const Error& error) {
    std::string safeStage(stage.substr(0, kMaxDeltaErrorStageBytes));
    std::string safeMessage(error.message.substr(0, kMaxDeltaErrorMessageBytes));
    return {{"type", "delta_error"},
            {"stage", std::move(safeStage)},
            {"error", std::move(safeMessage)}};
}

struct DeltaErrorPayload {
    std::string stage;
    std::string message;
};

std::optional<std::string_view> jsonStringField(const Json& json, std::string_view key) {
    if (!json.is_object()) {
        return std::nullopt;
    }
    const auto it = json.find(key);
    if (it == json.end() || !it->is_string()) {
        return std::nullopt;
    }
    return it->get_ref<const std::string&>();
}

Result<DeltaErrorPayload> parseDeltaError(const Json& json) {
    if (jsonStringField(json, "type") != "delta_error") {
        return Error{ErrorCode::ValidationError, "invalid p2p delta_error frame"};
    }
    const auto stage = jsonStringField(json, "stage");
    const auto message = jsonStringField(json, "error");
    if (!stage || !message || stage->empty() || stage->size() > kMaxDeltaErrorStageBytes ||
        message->empty() || message->size() > kMaxDeltaErrorMessageBytes) {
        return Error{ErrorCode::ValidationError, "p2p delta_error frame violates field bounds"};
    }
    return DeltaErrorPayload{.stage = std::string(*stage), .message = std::string(*message)};
}

Result<Json> readControlJson(FrameSource& frames, std::chrono::milliseconds timeout) {
    auto json = readJson(frames, timeout);
    if (!json) {
        return json.error();
    }
    if (!json.value().is_object()) {
        return Error{ErrorCode::ValidationError, "p2p control frame must be a JSON object"};
    }
    const auto type = jsonStringField(json.value(), "type");
    if (!type) {
        return Error{ErrorCode::ValidationError, "p2p control frame missing string type"};
    }
    if (*type == "delta_error") {
        auto parsed = parseDeltaError(json.value());
        if (!parsed) {
            return parsed.error();
        }
        return Error{ErrorCode::Unauthorized,
                     "peer rejected " + parsed.value().stage + ": " + parsed.value().message};
    }
    return json;
}

Result<detail::JsonFrame> readControlJsonFrame(FrameSource& frames,
                                               std::chrono::milliseconds timeout) {
    auto frame = readJsonFrame(frames, timeout);
    if (!frame) {
        return frame.error();
    }
    if (!frame.value().json.is_object()) {
        return Error{ErrorCode::ValidationError, "p2p control frame must be a JSON object"};
    }
    const auto type = jsonStringField(frame.value().json, "type");
    if (!type) {
        return Error{ErrorCode::ValidationError, "p2p control frame missing string type"};
    }
    if (*type == "delta_error") {
        auto parsed = parseDeltaError(frame.value().json);
        if (!parsed) {
            return parsed.error();
        }
        return Error{ErrorCode::Unauthorized,
                     "peer rejected " + parsed.value().stage + ": " + parsed.value().message};
    }
    return frame;
}

bool isTransportCloseError(ErrorCode code) noexcept {
    return code == ErrorCode::NetworkError || code == ErrorCode::NotFound ||
           code == ErrorCode::Timeout || code == ErrorCode::OperationCancelled;
}

struct DeltaAcknowledgement {
    memory_sync::VersionVector version;
    std::size_t quarantined{0};
};

Result<void> validateOptions(const DeltaExchangeOptions& options) {
    constexpr std::size_t kMaxBatchesPerSession = 4096;
    constexpr std::size_t kMaxWireBytes = std::size_t{64} * 1024 * 1024;
    if (options.maxDeltasPerBatch == 0 || options.maxDeltasPerBatch > kMaxP2pWriterAdvance ||
        options.maxBatches == 0 || options.maxBatches > kMaxBatchesPerSession ||
        options.maxDeltasPerSession == 0 || options.maxDeltasPerSession > kMaxP2pWriterAdvance ||
        options.maxWireBytesPerSession == 0 || options.maxWireBytesPerSession > kMaxWireBytes ||
        options.maxSnapshotRecords == 0 || options.maxSnapshotRecords > kMaxP2pWriterAdvance ||
        options.maxSnapshotWireBytes == 0 || options.maxSnapshotWireBytes > kMaxWireBytes ||
        options.timeout <= std::chrono::milliseconds::zero() ||
        options.timeout > kP2pMaxOperationTimeout) {
        return Error{ErrorCode::InvalidArgument, "invalid p2p delta exchange limits"};
    }
    return {};
}

Json batchJson(const memory_sync::MemoryDeltaBatch& batch) {
    return {{"type", "delta_batch"}, {"count", batch.deltas.size()}, {"has_more", batch.hasMore}};
}

Result<std::size_t> estimatedWireBytes(const memory_sync::MemoryDeltaBatch& batch) {
    constexpr std::size_t kFramePrefixBytes = 4;
    std::size_t total = batchJson(batch).dump().size() + kFramePrefixBytes;
    for (const auto& delta : batch.deltas) {
        Json recordJson;
        try {
            recordJson = {{"type", "delta_record"},
                          {"logical_key", delta.logicalKey},
                          {"record", delta.record},
                          {"payload_size", delta.payload.size()}};
        } catch (const std::exception& error) {
            return Error{ErrorCode::SerializationError, error.what()};
        }
        const auto controlBytes = recordJson.dump().size() + kFramePrefixBytes;
        const auto payloadBytes =
            delta.payload.empty() ? 0 : delta.payload.size() + kFramePrefixBytes;
        if (controlBytes > std::numeric_limits<std::size_t>::max() - total ||
            payloadBytes > std::numeric_limits<std::size_t>::max() - total - controlBytes) {
            return Error{ErrorCode::ResourceExhausted, "p2p delta wire size overflow"};
        }
        total += controlBytes + payloadBytes;
    }
    return total;
}

Result<void> admitBatch(const memory_sync::MemoryDeltaBatch& batch,
                        const DeltaExchangeOptions& options, std::size_t acceptedDeltas,
                        std::size_t acceptedBytes, std::size_t& batchBytes) {
    if (acceptedDeltas > options.maxDeltasPerSession ||
        batch.deltas.size() > options.maxDeltasPerSession - acceptedDeltas) {
        return Error{ErrorCode::ResourceExhausted,
                     "p2p delta exchange exceeded aggregate delta limit"};
    }
    auto estimated = estimatedWireBytes(batch);
    if (!estimated) {
        return estimated.error();
    }
    batchBytes = estimated.value();
    if (acceptedBytes > options.maxWireBytesPerSession ||
        batchBytes > options.maxWireBytesPerSession - acceptedBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "p2p delta exchange exceeded aggregate byte limit"};
    }
    return {};
}

Result<void> sendBatch(FrameSource& frames, const memory_sync::MemoryDeltaBatch& batch,
                       std::chrono::milliseconds timeout) {
    if (auto written = writeJson(frames, batchJson(batch), timeout); !written) {
        return written.error();
    }
    for (const auto& delta : batch.deltas) {
        Json recordJson;
        try {
            recordJson = {{"type", "delta_record"},
                          {"logical_key", delta.logicalKey},
                          {"record", delta.record},
                          {"payload_size", delta.payload.size()}};
        } catch (const std::exception& error) {
            return Error{ErrorCode::SerializationError, error.what()};
        }
        if (auto written = writeJson(frames, recordJson, timeout); !written) {
            return written.error();
        }
        if (!delta.payload.empty()) {
            if (auto written = frames.writeFrame(delta.payload, timeout, kP2pMaxValuePayloadBytes);
                !written) {
                return written.error();
            }
        }
    }
    return {};
}

struct BatchHeader {
    std::size_t count{0};
    bool hasMore{false};
};

Result<BatchHeader> parseBatchHeader(const Json& control, const DeltaExchangeOptions& options) {
    try {
        if (!control.is_object() || control.value("type", std::string{}) != "delta_batch") {
            return Error{ErrorCode::ValidationError, "unexpected p2p delta batch message"};
        }
        BatchHeader header{.count = detail::unsignedField<std::size_t>(control, "count"),
                           .hasMore = control.at("has_more").get<bool>()};
        if (header.count > options.maxDeltasPerBatch || (header.hasMore && header.count == 0)) {
            return Error{ErrorCode::ValidationError, "p2p delta batch violates configured limits"};
        }
        return header;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p delta batch: ") + error.what()};
    }
}

struct DeltaRecordControl {
    memory_sync::MemoryDelta delta;
    std::size_t payloadSize{0};
};

Result<DeltaRecordControl> parseDeltaRecordControl(const Json& control) {
    try {
        if (!control.is_object() || control.value("type", std::string{}) != "delta_record") {
            return Error{ErrorCode::ValidationError, "unexpected p2p delta record message"};
        }
        DeltaRecordControl parsed;
        parsed.delta.logicalKey = control.at("logical_key").get<std::string>();
        parsed.delta.record = control.at("record").get<memory_sync::MemoryIndexRecord>();
        parsed.payloadSize = detail::unsignedField<std::size_t>(control, "payload_size");
        if (parsed.delta.logicalKey.empty() ||
            parsed.delta.logicalKey.size() > memory_sync::kMaxLogicalKeyBytes ||
            parsed.payloadSize > kP2pMaxValuePayloadBytes ||
            (parsed.delta.record.isTombstone() && parsed.payloadSize != 0)) {
            return Error{ErrorCode::ValidationError,
                         "p2p delta record control violates protocol bounds"};
        }
        return parsed;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p delta record: ") + error.what()};
    }
}

struct ReceivedDelta {
    memory_sync::MemoryDelta delta;
    std::size_t wireBytes{0};
};

Result<ReceivedDelta> receiveDeltaRecord(FrameSource& frames, const DeltaExchangeOptions& options,
                                         std::size_t remainingBytes) {
    constexpr std::size_t kFramePrefixBytes = 4;
    auto control = readControlJsonFrame(frames, options.timeout);
    if (!control) {
        return control.error();
    }
    auto parsed = parseDeltaRecordControl(control.value().json);
    if (!parsed) {
        return parsed.error();
    }
    auto delta = std::move(parsed.value().delta);
    const auto payloadSize = parsed.value().payloadSize;
    const auto controlBytes = control.value().payloadBytes + kFramePrefixBytes;
    const auto payloadBytes = payloadSize == 0 ? 0 : payloadSize + kFramePrefixBytes;
    if (controlBytes > remainingBytes || payloadBytes > remainingBytes - controlBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "p2p delta exchange exceeded aggregate byte limit"};
    }
    if (payloadSize != 0) {
        auto payload = frames.readFrame(options.timeout, kP2pMaxValuePayloadBytes);
        if (!payload) {
            return payload.error();
        }
        if (payload.value().size() != payloadSize) {
            return Error{ErrorCode::ValidationError,
                         "p2p delta payload length does not match its record"};
        }
        delta.payload = std::move(payload.value());
    }
    return ReceivedDelta{.delta = std::move(delta), .wireBytes = controlBytes + payloadBytes};
}

using ReceivedBatch = detail::ReceivedDeltaBatch;

Result<ReceivedBatch> receiveBatch(FrameSource& frames, const DeltaExchangeOptions& options,
                                   std::size_t remainingDeltas, std::size_t remainingBytes) {
    constexpr std::size_t kFramePrefixBytes = 4;
    auto control = readControlJsonFrame(frames, options.timeout);
    if (!control) {
        return control.error();
    }
    auto header = parseBatchHeader(control.value().json, options);
    if (!header) {
        return header.error();
    }
    const auto headerBytes = control.value().payloadBytes + kFramePrefixBytes;
    if (header.value().count > remainingDeltas) {
        return Error{ErrorCode::ResourceExhausted,
                     "p2p delta exchange exceeded aggregate delta limit"};
    }
    if (headerBytes > remainingBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "p2p delta exchange exceeded aggregate byte limit"};
    }
    ReceivedBatch received;
    received.batch.hasMore = header.value().hasMore;
    received.batch.deltas.reserve(header.value().count);
    received.wireBytes = headerBytes;
    for (std::size_t index = 0; index < header.value().count; ++index) {
        auto delta = receiveDeltaRecord(frames, options, remainingBytes - received.wireBytes);
        if (!delta) {
            return delta.error();
        }
        received.wireBytes += delta.value().wireBytes;
        received.batch.deltas.push_back(std::move(delta.value().delta));
    }
    return received;
}

Json acknowledgementJson(const memory_sync::DeltaApplyResult& result) {
    return {{"type", "delta_ack"},
            {"received", result.received},
            {"merged", result.merged},
            {"replayed", result.replayed},
            {"quarantined", result.quarantined},
            {"vv", result.version}};
}

Result<DeltaAcknowledgement> parseAcknowledgement(const Json& json) {
    try {
        if (!json.is_object() || json.value("type", std::string{}) != "delta_ack") {
            return Error{ErrorCode::ValidationError, "unexpected p2p delta acknowledgement"};
        }
        const auto version = json.at("vv").get<memory_sync::VersionVector>();
        const auto quarantined = json.at("quarantined").get<std::map<std::string, std::string>>();
        if (version.counters().size() > kMaxP2pReplicationWriters ||
            quarantined.size() > kMaxP2pReplicationWriters ||
            std::ranges::any_of(version.counters(),
                                [](const auto& entry) {
                                    return entry.first.empty() ||
                                           entry.first.size() > kMaxP2pIdentityBytes;
                                }) ||
            std::ranges::any_of(quarantined, [](const auto& entry) {
                return entry.first.empty() || entry.first.size() > kMaxP2pIdentityBytes ||
                       entry.second.size() > kMaxP2pIdentityBytes;
            })) {
            return Error{ErrorCode::ValidationError,
                         "p2p delta acknowledgement violates writer bounds"};
        }
        return DeltaAcknowledgement{.version = version, .quarantined = quarantined.size()};
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p delta acknowledgement: ") + error.what()};
    }
}

Result<DeltaAcknowledgement> receiveAcknowledgement(FrameSource& frames,
                                                    std::chrono::milliseconds timeout) {
    auto json = readControlJson(frames, timeout);
    if (!json) {
        return json.error();
    }
    return parseAcknowledgement(json.value());
}

using BootstrapPhaseResult = detail::BootstrapPhaseResult;

Json commitmentArray(
    const std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment>& commitments) {
    Json result = Json::array();
    for (const auto& [writer, commitment] : commitments) {
        result.push_back({{"writer_id", writer},
                          {"counter", commitment.counter},
                          {"digest", commitment.digest}});
    }
    return result;
}

Result<std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment>>
parseCommitments(const Json& entries) {
    try {
        if (!entries.is_array() || entries.size() > kMaxP2pReplicationWriters) {
            return Error{ErrorCode::ValidationError,
                         "cold bootstrap commitment list violates bounds"};
        }
        std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment> result;
        for (const auto& entry : entries) {
            auto writer = entry.at("writer_id").get<std::string>();
            memory_sync::WriterHistoryCommitment commitment{
                .counter = detail::unsignedField<std::uint64_t>(entry, "counter"),
                .digest = entry.at("digest").get<std::string>()};
            if (writer.empty() || writer.size() > kMaxP2pIdentityBytes || commitment.counter == 0 ||
                !memory_sync::isSha256Digest(commitment.digest) ||
                !result.emplace(std::move(writer), std::move(commitment)).second) {
                return Error{ErrorCode::ValidationError, "cold bootstrap commitment is invalid"};
            }
        }
        return result;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid cold bootstrap commitments: ") + error.what()};
    }
}

Result<std::string> parseReplicationMode(const Json& json) {
    try {
        if (!json.is_object() || json.value("type", std::string{}) != "replication_mode") {
            return Error{ErrorCode::ValidationError, "missing p2p replication mode"};
        }
        auto mode = json.at("mode").get<std::string>();
        if (mode != "delta" && mode != "snapshot") {
            return Error{ErrorCode::ValidationError, "unknown p2p replication mode"};
        }
        return mode;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p replication mode: ") + error.what()};
    }
}

struct SnapshotBeginControl {
    std::string witness;
    memory_sync::VersionVector frontier;
    std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment> commitments;
    std::size_t recordCount{0};
    std::size_t payloadBytes{0};
    std::string rootDigest;
    memory_sync::DetachedWriterSignature witnessSignature;
};

Result<SnapshotBeginControl> parseSnapshotBegin(const Json& json,
                                                const DeltaExchangeOptions& options) {
    try {
        if (!json.is_object() || json.value("type", std::string{}) != "snapshot_begin") {
            return Error{ErrorCode::ValidationError, "missing cold bootstrap manifest"};
        }
        SnapshotBeginControl control;
        control.witness = json.at("witness").get<std::string>();
        control.frontier = json.at("frontier").get<memory_sync::VersionVector>();
        auto commitments = parseCommitments(json.at("commitments"));
        if (!commitments) {
            return commitments.error();
        }
        control.commitments = std::move(commitments.value());
        control.recordCount = detail::unsignedField<std::size_t>(json, "record_count");
        control.payloadBytes = detail::unsignedField<std::size_t>(json, "payload_bytes");
        control.rootDigest = json.at("root_digest").get<std::string>();
        control.witnessSignature = memory_sync::DetachedWriterSignature{
            .writerId = control.witness,
            .keyId = json.at("witness_key_id").get<std::string>(),
            .algorithm = json.at("witness_algorithm").get<std::string>(),
            .signature = json.at("witness_signature").get<std::string>()};
        if (control.witness.empty() || control.witness.size() > kMaxP2pIdentityBytes ||
            control.frontier.counters().size() > kMaxP2pReplicationWriters ||
            std::ranges::any_of(control.frontier.counters(),
                                [](const auto& entry) {
                                    return entry.first.empty() ||
                                           entry.first.size() > kMaxP2pIdentityBytes;
                                }) ||
            control.recordCount > options.maxSnapshotRecords ||
            control.payloadBytes > options.maxSnapshotWireBytes ||
            !memory_sync::isSha256Digest(control.rootDigest) ||
            control.witnessSignature.keyId.empty() ||
            control.witnessSignature.keyId.size() > kMaxP2pIdentityBytes ||
            control.witnessSignature.algorithm.empty() ||
            control.witnessSignature.algorithm.size() > kMaxP2pIdentityBytes ||
            control.witnessSignature.signature.empty() ||
            control.witnessSignature.signature.size() > kMaxP2pIdentityBytes * 4) {
            return Error{ErrorCode::ValidationError,
                         "cold bootstrap manifest violates protocol bounds"};
        }
        for (const auto& [writer, commitment] : control.commitments) {
            if (control.frontier.get(writer) != commitment.counter) {
                return Error{ErrorCode::ValidationError,
                             "cold bootstrap commitment differs from frontier"};
            }
        }
        return control;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid cold bootstrap manifest: ") + error.what()};
    }
}

struct SnapshotAcknowledgement {
    std::string rootDigest;
    memory_sync::VersionVector version;
};

Result<SnapshotAcknowledgement> parseSnapshotAcknowledgement(const Json& json) {
    try {
        if (!json.is_object() || json.value("type", std::string{}) != "snapshot_ack") {
            return Error{ErrorCode::ValidationError, "unexpected cold bootstrap acknowledgement"};
        }
        SnapshotAcknowledgement acknowledgement{
            .rootDigest = json.at("root_digest").get<std::string>(),
            .version = json.at("vv").get<memory_sync::VersionVector>()};
        if (!memory_sync::isSha256Digest(acknowledgement.rootDigest) ||
            acknowledgement.version.counters().size() > kMaxP2pReplicationWriters ||
            std::ranges::any_of(acknowledgement.version.counters(), [](const auto& entry) {
                return entry.first.empty() || entry.first.size() > kMaxP2pIdentityBytes;
            })) {
            return Error{ErrorCode::ValidationError,
                         "cold bootstrap acknowledgement violates protocol bounds"};
        }
        return acknowledgement;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid cold bootstrap acknowledgement: ") + error.what()};
    }
}

Result<BootstrapPhaseResult> sendBootstrapPhase(FrameSource& frames, const std::string& localNodeId,
                                                memory_sync::MemorySyncService& service,
                                                const PeerHandshakeResult& handshake,
                                                const DeltaExchangeOptions& options) {
    YAMS_ZONE_SCOPED_N("p2p.delta.bootstrap_send");
    BootstrapPhaseResult result{.peerVersion = handshake.peerVersion};
    const bool hasForeignWriter =
        std::ranges::any_of(handshake.localVersion.counters(), [&](const auto& entry) {
            return entry.first != localNodeId && entry.second != 0;
        });
    const bool offer = handshake.peerVersion.empty() && hasForeignWriter;
    if (auto written = writeJson(
            frames, Json{{"type", "replication_mode"}, {"mode", offer ? "snapshot" : "delta"}},
            options.timeout);
        !written) {
        return written.error();
    }
    if (!offer) {
        return result;
    }
    if (!handshake.pinnedByOperator) {
        return Error{ErrorCode::Unauthorized,
                     "cold bootstrap requires explicit operator enrollment"};
    }
    const auto current = service.replicationState();
    memory_sync::ReplicationState frozen{.version = handshake.localVersion,
                                         .commitments = current.commitments,
                                         .quarantinedWriters = current.quarantinedWriters};
    auto snapshot = service.exportColdBootstrap(frozen, options.maxSnapshotRecords,
                                                options.maxSnapshotWireBytes);
    if (!snapshot) {
        return snapshot.error();
    }
    std::size_t payloadBytes = 0;
    for (const auto& winner : snapshot.value().winners) {
        if (payloadBytes > std::numeric_limits<std::size_t>::max() - winner.payload.size()) {
            return Error{ErrorCode::ResourceExhausted, "cold bootstrap payload total overflow"};
        }
        payloadBytes += winner.payload.size();
    }
    const Json beginJson{{"type", "snapshot_begin"},
                         {"witness", localNodeId},
                         {"frontier", snapshot.value().frontier},
                         {"commitments", commitmentArray(snapshot.value().commitments)},
                         {"record_count", snapshot.value().winners.size()},
                         {"payload_bytes", payloadBytes},
                         {"root_digest", snapshot.value().rootDigest},
                         {"witness_key_id", snapshot.value().witnessSignature.keyId},
                         {"witness_algorithm", snapshot.value().witnessSignature.algorithm},
                         {"witness_signature", snapshot.value().witnessSignature.signature}};
    constexpr std::size_t kFramePrefixBytes = 4;
    std::size_t wireBytes = beginJson.dump().size() + kFramePrefixBytes;
    for (const auto& delta : snapshot.value().winners) {
        memory_sync::MemoryDeltaBatch one{.deltas = {delta}};
        auto estimated = estimatedWireBytes(one);
        if (!estimated || wireBytes > options.maxSnapshotWireBytes ||
            estimated.value() > options.maxSnapshotWireBytes - wireBytes) {
            return Error{ErrorCode::ResourceExhausted,
                         "cold bootstrap snapshot exceeds aggregate wire bound"};
        }
        wireBytes += estimated.value();
    }
    if (auto written = writeJson(frames, beginJson, options.timeout); !written) {
        return written.error();
    }
    for (const auto& delta : snapshot.value().winners) {
        memory_sync::MemoryDeltaBatch one{.deltas = {delta}};
        if (auto sent = sendBatch(frames, one, options.timeout); !sent) {
            return sent.error();
        }
    }
    auto ack = readControlJson(frames, options.timeout);
    if (!ack) {
        return ack.error();
    }
    auto acknowledged = parseSnapshotAcknowledgement(ack.value());
    if (!acknowledged) {
        return acknowledged.error();
    }
    if (acknowledged.value().rootDigest != snapshot.value().rootDigest) {
        return Error{ErrorCode::ValidationError, "cold bootstrap acknowledgement mismatch"};
    }
    if (acknowledged.value().version.counters() != snapshot.value().frontier.counters()) {
        return Error{ErrorCode::ValidationError,
                     "cold bootstrap acknowledgement frontier mismatch"};
    }
    result.peerVersion = std::move(acknowledged.value().version);
    result.stats.snapshotsSent = 1;
    return result;
}

Result<BootstrapPhaseResult> receiveBootstrapPhase(FrameSource& frames,
                                                   memory_sync::MemorySyncService& service,
                                                   const PeerHandshakeResult& handshake,
                                                   const DeltaExchangeOptions& options) {
    YAMS_ZONE_SCOPED_N("p2p.delta.bootstrap_recv");
    BootstrapPhaseResult result{.peerVersion = handshake.localVersion};
    auto mode = readControlJson(frames, options.timeout);
    if (!mode) {
        return mode.error();
    }
    auto selectedMode = parseReplicationMode(mode.value());
    if (!selectedMode) {
        return selectedMode.error();
    }
    if (selectedMode.value() == "delta") {
        return result;
    }
    if (!handshake.localVersion.empty() || !service.currentVersion().empty() ||
        !handshake.pinnedByOperator) {
        return Error{ErrorCode::Unauthorized,
                     "cold bootstrap requires a durable zero state and explicit operator "
                     "enrollment"};
    }
    auto begin = readControlJsonFrame(frames, options.timeout);
    if (!begin) {
        return begin.error();
    }
    auto manifest = parseSnapshotBegin(begin.value().json, options);
    if (!manifest) {
        return manifest.error();
    }
    if (manifest.value().witness != handshake.peerNodeId) {
        return Error{ErrorCode::Unauthorized, "cold bootstrap witness mismatch"};
    }
    if (manifest.value().frontier.counters() != handshake.peerVersion.counters() ||
        manifest.value().commitments != handshake.peerCommitments) {
        return Error{ErrorCode::ValidationError,
                     "cold bootstrap manifest differs from authenticated frontier"};
    }
    try {
        const auto count = manifest.value().recordCount;
        const auto declaredPayload = manifest.value().payloadBytes;
        const auto root = manifest.value().rootDigest;
        memory_sync::ColdBootstrapSnapshot snapshot{
            .frontier = std::move(manifest.value().frontier),
            .commitments = std::move(manifest.value().commitments),
            .rootDigest = root,
            .witnessSignature = std::move(manifest.value().witnessSignature)};
        snapshot.winners.reserve(count);
        constexpr std::size_t kFramePrefixBytes = 4;
        std::size_t wireBytes = begin.value().payloadBytes + kFramePrefixBytes;
        if (wireBytes > options.maxSnapshotWireBytes) {
            return Error{ErrorCode::ResourceExhausted,
                         "cold bootstrap manifest exceeds aggregate wire bound"};
        }
        std::size_t payloadBytes = 0;
        for (std::size_t index = 0; index < count; ++index) {
            auto received =
                receiveBatch(frames, options, 1, options.maxSnapshotWireBytes - wireBytes);
            if (!received || received.value().batch.deltas.size() != 1 ||
                received.value().batch.hasMore) {
                return Error{ErrorCode::ValidationError,
                             "cold bootstrap record framing is invalid"};
            }
            wireBytes += received.value().wireBytes;
            const auto payloadSize = received.value().batch.deltas.front().payload.size();
            if (payloadBytes > std::numeric_limits<std::size_t>::max() - payloadSize) {
                return Error{ErrorCode::ResourceExhausted, "cold bootstrap payload total overflow"};
            }
            payloadBytes += payloadSize;
            snapshot.winners.push_back(std::move(received.value().batch.deltas.front()));
        }
        if (payloadBytes != declaredPayload) {
            return Error{ErrorCode::ValidationError,
                         "cold bootstrap payload total differs from manifest"};
        }
        auto applied =
            service.applyColdBootstrap(snapshot, handshake.peerNodeId, options.maxSnapshotRecords,
                                       options.maxSnapshotWireBytes);
        if (!applied) {
            return applied.error();
        }
        if (auto written = writeJson(frames,
                                     Json{{"type", "snapshot_ack"},
                                          {"root_digest", root},
                                          {"vv", applied.value().version}},
                                     options.timeout);
            !written) {
            return written.error();
        }
        result.peerVersion = applied.value().version;
        result.stats.snapshotsReceived = 1;
        result.stats.merged = applied.value().merged;
        return result;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid cold bootstrap manifest: ") + error.what()};
    }
}

Result<DeltaExchangeStats> sendAll(FrameSource& frames, const std::string& localNodeId,
                                   memory_sync::MemorySyncService& service,
                                   memory_sync::VersionVector peerVersion,
                                   const memory_sync::VersionVector& localFrontier,
                                   const DeltaExchangeOptions& options) {
    YAMS_ZONE_SCOPED_N("p2p.delta.send");
    DeltaExchangeStats stats;
    std::size_t sessionBytes = 0;
    const auto maxWriterCounter = localFrontier.get(localNodeId);
    for (std::size_t batchIndex = 0; batchIndex < options.maxBatches; ++batchIndex) {
        auto batch = options.allowThirdPartyForwarding
                         ? service.exportAllDeltasAfter(peerVersion, options.maxDeltasPerBatch,
                                                        localFrontier.counters())
                         : service.exportLocalDeltasAfter(peerVersion, options.maxDeltasPerBatch,
                                                          maxWriterCounter);
        if (!batch) {
            return batch.error();
        }
        std::size_t batchBytes = 0;
        if (auto admitted =
                admitBatch(batch.value(), options, stats.deltasSent, sessionBytes, batchBytes);
            !admitted) {
            return admitted.error();
        }
        if (auto sent = sendBatch(frames, batch.value(), options.timeout); !sent) {
            return sent.error();
        }
        ++stats.batchesSent;
        stats.deltasSent += batch.value().deltas.size();
        sessionBytes += batchBytes;
        auto acknowledgement = receiveAcknowledgement(frames, options.timeout);
        if (!acknowledgement) {
            return acknowledgement.error();
        }
        stats.peerQuarantined += acknowledgement.value().quarantined;
        bool madeProgress = false;
        if (options.allowThirdPartyForwarding) {
            for (const auto& [writerId, counter] : acknowledgement.value().version.counters()) {
                if (counter > peerVersion.get(writerId)) {
                    madeProgress = true;
                    break;
                }
            }
        } else {
            madeProgress =
                acknowledgement.value().version.get(localNodeId) > peerVersion.get(localNodeId);
        }
        if (!batch.value().deltas.empty() && !madeProgress) {
            return Error{ErrorCode::ValidationError,
                         "p2p peer made no causal progress applying direct deltas"};
        }
        peerVersion = std::move(acknowledgement.value().version);
        if (!batch.value().hasMore) {
            return stats;
        }
    }
    return Error{ErrorCode::ResourceExhausted, "p2p delta exchange exceeded batch limit"};
}

Result<DeltaExchangeStats> receiveAll(FrameSource& frames, const std::string& localNodeId,
                                      memory_sync::MemorySyncService& service,
                                      const PeerHandshakeResult& handshake,
                                      const DeltaExchangeOptions& options) {
    YAMS_ZONE_SCOPED_N("p2p.delta.apply");
    DeltaExchangeStats stats;
    std::size_t sessionBytes = 0;
    std::vector<memory_sync::MemoryDelta> staged;
    staged.reserve(options.maxDeltasPerSession);
    auto projectedVersion = service.currentVersion();
    for (std::size_t batchIndex = 0; batchIndex < options.maxBatches; ++batchIndex) {
        auto batch =
            receiveBatch(frames, options, options.maxDeltasPerSession - stats.deltasReceived,
                         options.maxWireBytesPerSession - sessionBytes);
        if (!batch) {
            return batch.error();
        }
        if (!options.allowThirdPartyForwarding) {
            const bool forgedOrigin = std::ranges::any_of(
                batch.value().batch.deltas, [&](const memory_sync::MemoryDelta& delta) {
                    return delta.record.origin != handshake.peerNodeId;
                });
            if (forgedOrigin) {
                return Error{ErrorCode::Unauthorized,
                             "p2p delta origin does not match authenticated peer"};
            }
        }
        ++stats.batchesReceived;
        stats.deltasReceived += batch.value().batch.deltas.size();
        sessionBytes += batch.value().wireBytes;
        for (auto& delta : batch.value().batch.deltas) {
            projectedVersion.merge(delta.record.vv);
            staged.push_back(std::move(delta));
        }
        if (batch.value().batch.hasMore) {
            memory_sync::DeltaApplyResult stagedAck;
            stagedAck.received = stats.deltasReceived;
            stagedAck.version = projectedVersion;
            if (auto acknowledged =
                    writeJson(frames, acknowledgementJson(stagedAck), options.timeout);
                !acknowledged) {
                return acknowledged.error();
            }
            continue;
        }
        if (!options.allowThirdPartyForwarding) {
            const auto expected = handshake.peerCommitments.find(handshake.peerNodeId);
            const auto expectedCounter = handshake.peerVersion.get(handshake.peerNodeId);
            memory_sync::WriterHistoryCommitment frontier;
            if (expectedCounter != 0) {
                if (expected == handshake.peerCommitments.end() ||
                    expected->second.counter != expectedCounter) {
                    return Error{ErrorCode::ValidationError,
                                 "authenticated peer frontier commitment is unavailable"};
                }
                frontier = expected->second;
            } else if (!staged.empty()) {
                return Error{ErrorCode::ValidationError,
                             "authenticated peer frontier commitment is unavailable"};
            }
            // Validate against durable history, not a snapshot: a concurrent session with this
            // peer may have advanced its writer since the handshake froze this window.
            auto verdict = service.validateHistoryExtension(handshake.peerNodeId, staged, frontier);
            if (!verdict) {
                return verdict.error(); // Local or racy: abort this session and retry next cycle.
            }
            if (verdict.value()) {
                // quarantineWriter logs the quarantine with the local counters; add the session's.
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                const auto reason = verdict.value()->reason +
                                    " (p2p session frontier=" + std::to_string(expectedCounter) +
                                    " staged=" + std::to_string(staged.size()) + ")";
                auto quarantined =
                    service.quarantineWriter(handshake.peerNodeId, localNodeId, reason);
                if (!quarantined) {
                    return quarantined.error();
                }
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                return Error{verdict.value()->code, verdict.value()->reason};
            }
        } else {
            // Group staged deltas by writer in-place (moving MemoryDeltas instead of deep-copying
            // payloads) so each writer can be validated via a contiguous span. applyDeltas()
            // recomputes causalTopologicalOrder() internally.
            std::stable_sort(
                staged.begin(), staged.end(),
                [](const memory_sync::MemoryDelta& a, const memory_sync::MemoryDelta& b) {
                    return a.record.origin < b.record.origin;
                });

            std::vector<std::pair<std::string_view, std::span<const memory_sync::MemoryDelta>>>
                writerSlices;
            for (std::size_t i = 0; i < staged.size();) {
                const std::string_view origin = staged[i].record.origin;
                std::size_t j = i + 1;
                while (j < staged.size() && staged[j].record.origin == origin) {
                    ++j;
                }
                writerSlices.emplace_back(
                    origin, std::span<const memory_sync::MemoryDelta>(staged.data() + i, j - i));
                i = j;
            }

            const auto validateWriterWindow =
                [&](const memory_sync::NodeId& writerId,
                    std::span<const memory_sync::MemoryDelta> writerDeltas,
                    bool requireCommitment) -> Result<void> {
                const auto expected = handshake.peerCommitments.find(writerId);
                const auto expectedCounter = handshake.peerVersion.get(writerId);
                memory_sync::WriterHistoryCommitment frontier;
                if (expectedCounter != 0) {
                    if (expected == handshake.peerCommitments.end() ||
                        expected->second.counter != expectedCounter) {
                        if (requireCommitment) {
                            return Error{ErrorCode::ValidationError,
                                         "authenticated peer frontier commitment is unavailable"};
                        }
                        return {};
                    }
                    frontier = expected->second;
                } else if (!writerDeltas.empty()) {
                    if (requireCommitment) {
                        return Error{ErrorCode::ValidationError,
                                     "authenticated peer frontier commitment is unavailable"};
                    }
                    return {};
                }
                auto verdict = service.validateHistoryExtension(writerId, writerDeltas, frontier);
                if (!verdict) {
                    return verdict.error();
                }
                if (verdict.value()) {
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    const auto reason = verdict.value()->reason + " (p2p session frontier=" +
                                        std::to_string(expectedCounter) +
                                        " staged=" + std::to_string(writerDeltas.size()) + ")";
                    auto quarantined = service.quarantineWriter(writerId, localNodeId, reason);
                    if (!quarantined) {
                        return quarantined.error();
                    }
                    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                    return Error{verdict.value()->code, verdict.value()->reason};
                }
                return {};
            };

            std::span<const memory_sync::MemoryDelta> peerSlice;
            for (const auto& [origin, slice] : writerSlices) {
                if (origin == handshake.peerNodeId) {
                    peerSlice = slice;
                    break;
                }
            }
            if (auto checked = validateWriterWindow(handshake.peerNodeId, peerSlice,
                                                    /*requireCommitment=*/true);
                !checked) {
                return checked.error();
            }
            for (const auto& [origin, slice] : writerSlices) {
                if (origin == handshake.peerNodeId) {
                    continue;
                }
                if (auto checked = validateWriterWindow(memory_sync::NodeId(origin), slice,
                                                        /*requireCommitment=*/true);
                    !checked) {
                    return checked.error();
                }
            }
        }
        if (staged.empty()) {
            memory_sync::DeltaApplyResult emptyAck;
            emptyAck.version = projectedVersion;
            if (auto acknowledged =
                    writeJson(frames, acknowledgementJson(emptyAck), options.timeout);
                !acknowledged) {
                return acknowledged.error();
            }
            return stats;
        }
        auto applied = service.applyDeltas(staged);
        if (!applied) {
            return applied.error();
        }
        if (auto acknowledged =
                writeJson(frames, acknowledgementJson(applied.value()), options.timeout);
            !acknowledged) {
            return acknowledged.error();
        }
        stats.merged += applied.value().merged;
        stats.replayed += applied.value().replayed;
        stats.quarantined += applied.value().quarantined.size();
        return stats;
    }
    return Error{ErrorCode::ResourceExhausted, "p2p delta exchange exceeded batch limit"};
}

DeltaExchangeStats combine(DeltaExchangeStats first, const DeltaExchangeStats& second) {
    first.batchesSent += second.batchesSent;
    first.batchesReceived += second.batchesReceived;
    first.deltasSent += second.deltasSent;
    first.deltasReceived += second.deltasReceived;
    first.merged += second.merged;
    first.replayed += second.replayed;
    first.quarantined += second.quarantined;
    first.peerQuarantined += second.peerQuarantined;
    first.snapshotsSent += second.snapshotsSent;
    first.snapshotsReceived += second.snapshotsReceived;
    return first;
}

enum class ExchangeRole : std::uint8_t { Initiator, Acceptor };

Result<DeltaExchangeStats> runDeltaExchange(FrameSource& frames, const std::string& localNodeId,
                                            memory_sync::MemorySyncService& service,
                                            const PeerHandshakeResult& handshake,
                                            const DeltaExchangeOptions& options,
                                            ExchangeRole role) {
    YAMS_ZONE_SCOPED_N("p2p.delta.exchange");
    const auto fail = [&](Error error) -> Result<DeltaExchangeStats> {
        if (!isTransportCloseError(error.code)) {
            detail::sendDeltaError(frames, "delta_exchange", error,
                                   std::min(options.timeout, std::chrono::milliseconds(1000)));
        }
        frames.close();
        return error;
    };
    if (auto valid = validateOptions(options); !valid) {
        return fail(valid.error());
    }
    const auto localState = service.replicationState();
    if (!handshake.peerPrefixVerified || !handshake.peerPrefixMatches ||
        localState.quarantinedWriters.contains(handshake.peerNodeId)) {
        return fail(Error{ErrorCode::InvalidData,
                          "p2p delta exchange rejected unverified or quarantined peer history"});
    }
    auto quarantine =
        requiresPeerWriterQuarantine(localState, handshake, [&](std::uint64_t counter) {
            return service.historyCommitmentAt(handshake.peerNodeId, counter);
        });
    if (!quarantine) {
        return fail(quarantine.error());
    }
    if (quarantine.value()) {
        return fail(
            Error{ErrorCode::InvalidData, "p2p delta exchange rejected forked peer history"});
    }
    DeltaExchangeStats total;
    if (role == ExchangeRole::Initiator) {
        auto bootstrapSent = sendBootstrapPhase(frames, localNodeId, service, handshake, options);
        if (!bootstrapSent) {
            return fail(bootstrapSent.error());
        }
        total = combine(total, bootstrapSent.value().stats);
        auto sent = sendAll(frames, localNodeId, service, bootstrapSent.value().peerVersion,
                            handshake.localVersion, options);
        if (!sent) {
            return fail(sent.error());
        }
        total = combine(total, sent.value());
        auto bootstrapReceived = receiveBootstrapPhase(frames, service, handshake, options);
        if (!bootstrapReceived) {
            return fail(bootstrapReceived.error());
        }
        total = combine(total, bootstrapReceived.value().stats);
        auto received = receiveAll(frames, localNodeId, service, handshake, options);
        if (!received) {
            return fail(received.error());
        }
        return combine(total, received.value());
    }

    auto bootstrapReceived = receiveBootstrapPhase(frames, service, handshake, options);
    if (!bootstrapReceived) {
        return fail(bootstrapReceived.error());
    }
    total = combine(total, bootstrapReceived.value().stats);
    auto received = receiveAll(frames, localNodeId, service, handshake, options);
    if (!received) {
        return fail(received.error());
    }
    total = combine(total, received.value());
    auto bootstrapSent = sendBootstrapPhase(frames, localNodeId, service, handshake, options);
    if (!bootstrapSent) {
        return fail(bootstrapSent.error());
    }
    total = combine(total, bootstrapSent.value().stats);
    auto sent = sendAll(frames, localNodeId, service, bootstrapSent.value().peerVersion,
                        handshake.localVersion, options);
    if (!sent) {
        return fail(sent.error());
    }
    return combine(total, sent.value());
}

} // namespace

Result<void> detail::validateDeltaControlFrame(std::span<const std::byte> frame,
                                               const DeltaExchangeOptions& options) {
    if (auto validOptions = validateOptions(options); !validOptions) {
        return validOptions.error();
    }
    auto parsed = parseJsonFrame(frame);
    if (!parsed) {
        return parsed.error();
    }
    try {
        const auto type = parsed.value().value("type", std::string{});
        if (type == "delta_batch") {
            auto batch = parseBatchHeader(parsed.value(), options);
            return batch ? Result<void>{} : Result<void>{batch.error()};
        }
        if (type == "delta_record") {
            auto record = parseDeltaRecordControl(parsed.value());
            return record ? Result<void>{} : Result<void>{record.error()};
        }
        if (type == "delta_ack") {
            auto acknowledgement = parseAcknowledgement(parsed.value());
            return acknowledgement ? Result<void>{} : Result<void>{acknowledgement.error()};
        }
        if (type == "replication_mode") {
            auto mode = parseReplicationMode(parsed.value());
            return mode ? Result<void>{} : Result<void>{mode.error()};
        }
        if (type == "snapshot_begin") {
            auto manifest = parseSnapshotBegin(parsed.value(), options);
            return manifest ? Result<void>{} : Result<void>{manifest.error()};
        }
        if (type == "snapshot_ack") {
            auto acknowledgement = parseSnapshotAcknowledgement(parsed.value());
            return acknowledgement ? Result<void>{} : Result<void>{acknowledgement.error()};
        }
        if (type == "delta_error") {
            auto err = parseDeltaError(parsed.value());
            return err ? Result<void>{} : Result<void>{err.error()};
        }
        return Error{ErrorCode::ValidationError, "unknown p2p delta control message"};
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p delta control message: ") + error.what()};
    }
}

Result<detail::ReceivedDeltaBatch> detail::receiveDeltaBatch(FrameSource& frames,
                                                             const DeltaExchangeOptions& options,
                                                             std::size_t remainingDeltas,
                                                             std::size_t remainingBytes) {
    return receiveBatch(frames, options, remainingDeltas, remainingBytes);
}

Result<detail::BootstrapPhaseResult>
detail::receiveColdBootstrapPhase(FrameSource& frames, memory_sync::MemorySyncService& service,
                                  const PeerHandshakeResult& handshake,
                                  const DeltaExchangeOptions& options) {
    return receiveBootstrapPhase(frames, service, handshake, options);
}

Result<DeltaExchangeStats> detail::receiveAllDeltas(FrameSource& frames,
                                                    const std::string& localNodeId,
                                                    memory_sync::MemorySyncService& service,
                                                    const PeerHandshakeResult& handshake,
                                                    const DeltaExchangeOptions& options) {
    return receiveAll(frames, localNodeId, service, handshake, options);
}

Result<DeltaExchangeStats> detail::initiateDeltaExchange(FrameSource& frames,
                                                         const std::string& localNodeId,
                                                         memory_sync::MemorySyncService& service,
                                                         const PeerHandshakeResult& handshake,
                                                         const DeltaExchangeOptions& options) {
    return runDeltaExchange(frames, localNodeId, service, handshake, options,
                            ExchangeRole::Initiator);
}

Result<DeltaExchangeStats> detail::acceptDeltaExchange(FrameSource& frames,
                                                       const std::string& localNodeId,
                                                       memory_sync::MemorySyncService& service,
                                                       const PeerHandshakeResult& handshake,
                                                       const DeltaExchangeOptions& options) {
    return runDeltaExchange(frames, localNodeId, service, handshake, options,
                            ExchangeRole::Acceptor);
}

void detail::sendDeltaError(FrameSource& frames, std::string_view stage, const Error& error,
                            std::chrono::milliseconds timeout) {
    if (isTransportCloseError(error.code)) {
        return;
    }
    const auto clamped =
        timeout > std::chrono::milliseconds::zero() ? timeout : std::chrono::milliseconds(1000);
    if (writeJson(frames, deltaErrorJson(stage, error), clamped)) {
        // Allow the peer to read the error frame before closing the socket so loopback/LAN
        // stacks do not tear down the stream with TCP RST while the error frame is in flight.
        const auto drainTimeout = std::min(clamped, std::chrono::milliseconds(250));
        for (int i = 0; i < 4; ++i) {
            auto drained = frames.readFrame(drainTimeout, kP2pMaxControlFrameBytes);
            if (!drained) {
                break;
            }
        }
    }
}

Result<DeltaExchangeStats> initiateDeltaExchange(P2pConnection& connection,
                                                 memory_sync::MemorySyncService& service,
                                                 const PeerHandshakeResult& handshake,
                                                 const DeltaExchangeOptions& options) {
    detail::ConnectionFrameSource frames(connection);
    return runDeltaExchange(frames, connection.localNodeId(), service, handshake, options,
                            ExchangeRole::Initiator);
}

Result<DeltaExchangeStats> acceptDeltaExchange(P2pConnection& connection,
                                               memory_sync::MemorySyncService& service,
                                               const PeerHandshakeResult& handshake,
                                               const DeltaExchangeOptions& options) {
    detail::ConnectionFrameSource frames(connection);
    return runDeltaExchange(frames, connection.localNodeId(), service, handshake, options,
                            ExchangeRole::Acceptor);
}

} // namespace yams::daemon::p2p
