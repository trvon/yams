// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// pi-lens-ignore: fatal error
#include <yams/daemon/p2p/p2p_delta.h>
#include <yams/memory_sync/key_policy.h>
#include <yams/profiling.h>

#include "p2p_json.h"
#include "p2p_session_internal.h"
#include "p2p_wire_codec.h"

#include <algorithm>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

namespace yams::daemon::p2p {

namespace {

using detail::decodeCommitments;
using detail::encodeCommitments;
using detail::FrameSource;
using detail::Json;
using detail::JsonFrame;
using detail::kFrameLengthPrefixBytes;
using detail::readJsonFrame;
using detail::stringFieldView;
using detail::validVersionVectorBounds;
using detail::writeJson;

constexpr std::size_t kMaxDeltaErrorStageBytes = 64;
constexpr std::size_t kMaxDeltaErrorMessageBytes = 512;

Json deltaErrorJson(std::string_view stage, const Error& error) {
    return {{"type", "delta_error"},
            {"stage", std::string(stage.substr(0, kMaxDeltaErrorStageBytes))},
            {"error", std::string(error.message.substr(0, kMaxDeltaErrorMessageBytes))}};
}

struct DeltaErrorPayload {
    std::string stage;
    std::string message;
};

Result<DeltaErrorPayload> parseDeltaError(const Json& json) {
    if (stringFieldView(json, "type") != "delta_error") {
        return Error{ErrorCode::ValidationError, "invalid p2p delta_error frame"};
    }
    const auto stage = stringFieldView(json, "stage");
    const auto message = stringFieldView(json, "error");
    if (!stage || !message || stage->empty() || stage->size() > kMaxDeltaErrorStageBytes ||
        message->empty() || message->size() > kMaxDeltaErrorMessageBytes) {
        return Error{ErrorCode::ValidationError, "p2p delta_error frame violates field bounds"};
    }
    return DeltaErrorPayload{.stage = std::string(*stage), .message = std::string(*message)};
}

Result<JsonFrame> readControlJsonFrame(FrameSource& frames, std::chrono::milliseconds timeout) {
    auto frame = readJsonFrame(frames, timeout);
    if (!frame) {
        return frame.error();
    }
    if (!frame.value().json.is_object()) {
        return Error{ErrorCode::ValidationError, "p2p control frame must be a JSON object"};
    }
    const auto type = stringFieldView(frame.value().json, "type");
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

Result<Json> readControlJson(FrameSource& frames, std::chrono::milliseconds timeout) {
    auto frame = readControlJsonFrame(frames, timeout);
    if (!frame) {
        return frame.error();
    }
    return std::move(frame.value().json);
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

/// Pre-encoded batch: serializes each control JSON frame once for BOTH exact byte admission
/// and wire transmission (eliminating double nlohmann::json::dump() per delta).
struct EncodedDeltaBatch {
    std::string headerJson;
    std::vector<std::string> recordJsons;
    std::size_t wireBytes{0};
};

Result<EncodedDeltaBatch> encodeBatch(const memory_sync::MemoryDeltaBatch& batch) {
    EncodedDeltaBatch encoded;
    try {
        encoded.headerJson = Json{
            {"type", "delta_batch"},
            {"count", batch.deltas.size()},
            {"has_more",
             batch.hasMore}}.dump();
        encoded.wireBytes = encoded.headerJson.size() + kFrameLengthPrefixBytes;
        encoded.recordJsons.reserve(batch.deltas.size());
        for (const auto& delta : batch.deltas) {
            std::string recordText = Json{
                {"type", "delta_record"},
                {"logical_key", delta.logicalKey},
                {"record", delta.record},
                {"payload_size",
                 delta.payload.size()}}.dump();
            const std::size_t controlBytes = recordText.size() + kFrameLengthPrefixBytes;
            const std::size_t payloadBytes =
                delta.payload.empty() ? 0 : delta.payload.size() + kFrameLengthPrefixBytes;
            if (controlBytes > std::numeric_limits<std::size_t>::max() - encoded.wireBytes ||
                payloadBytes >
                    std::numeric_limits<std::size_t>::max() - encoded.wireBytes - controlBytes) {
                return Error{ErrorCode::ResourceExhausted, "p2p delta wire size overflow"};
            }
            encoded.wireBytes += controlBytes + payloadBytes;
            encoded.recordJsons.push_back(std::move(recordText));
        }
    } catch (const std::exception& error) {
        return Error{ErrorCode::SerializationError, error.what()};
    }
    return encoded;
}

Result<void> writeRawControl(FrameSource& frames, std::string_view text,
                             std::chrono::milliseconds timeout) {
    return frames.writeFrame(
        std::span<const std::byte>(reinterpret_cast<const std::byte*>(text.data()), text.size()),
        timeout, kP2pMaxControlFrameBytes);
}

Result<void> sendEncodedBatch(FrameSource& frames, const memory_sync::MemoryDeltaBatch& batch,
                              const EncodedDeltaBatch& encoded, std::chrono::milliseconds timeout) {
    if (auto written = writeRawControl(frames, encoded.headerJson, timeout); !written) {
        return written.error();
    }
    for (std::size_t i = 0; i < batch.deltas.size(); ++i) {
        if (auto written = writeRawControl(frames, encoded.recordJsons[i], timeout); !written) {
            return written.error();
        }
        if (!batch.deltas[i].payload.empty()) {
            if (auto written =
                    frames.writeFrame(batch.deltas[i].payload, timeout, kP2pMaxValuePayloadBytes);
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
        if (stringFieldView(control, "type") != "delta_batch") {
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
        if (stringFieldView(control, "type") != "delta_record") {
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
    const auto controlBytes = control.value().payloadBytes + kFrameLengthPrefixBytes;
    const auto payloadBytes = payloadSize == 0 ? 0 : payloadSize + kFrameLengthPrefixBytes;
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
    auto control = readControlJsonFrame(frames, options.timeout);
    if (!control) {
        return control.error();
    }
    auto header = parseBatchHeader(control.value().json, options);
    if (!header) {
        return header.error();
    }
    const auto headerBytes = control.value().payloadBytes + kFrameLengthPrefixBytes;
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
        if (stringFieldView(json, "type") != "delta_ack") {
            return Error{ErrorCode::ValidationError, "unexpected p2p delta acknowledgement"};
        }
        const auto version = json.at("vv").get<memory_sync::VersionVector>();
        const auto quarantined = json.at("quarantined").get<std::map<std::string, std::string>>();
        if (!validVersionVectorBounds(version) || quarantined.size() > kMaxP2pReplicationWriters ||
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

using BootstrapPhaseResult = detail::BootstrapPhaseResult;

Result<std::string> parseReplicationMode(const Json& json) {
    if (stringFieldView(json, "type") != "replication_mode") {
        return Error{ErrorCode::ValidationError, "missing p2p replication mode"};
    }
    const auto mode = stringFieldView(json, "mode");
    if (!mode || (*mode != "delta" && *mode != "snapshot")) {
        return Error{ErrorCode::ValidationError, "unknown p2p replication mode"};
    }
    return std::string(*mode);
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
        if (stringFieldView(json, "type") != "snapshot_begin") {
            return Error{ErrorCode::ValidationError, "missing cold bootstrap manifest"};
        }
        SnapshotBeginControl control;
        control.witness = json.at("witness").get<std::string>();
        control.frontier = json.at("frontier").get<memory_sync::VersionVector>();
        auto commitments = decodeCommitments(json.at("commitments"), &control.frontier);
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
            !validVersionVectorBounds(control.frontier) ||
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
        if (stringFieldView(json, "type") != "snapshot_ack") {
            return Error{ErrorCode::ValidationError, "unexpected cold bootstrap acknowledgement"};
        }
        SnapshotAcknowledgement acknowledgement{
            .rootDigest = json.at("root_digest").get<std::string>(),
            .version = json.at("vv").get<memory_sync::VersionVector>()};
        if (!memory_sync::isSha256Digest(acknowledgement.rootDigest) ||
            !validVersionVectorBounds(acknowledgement.version)) {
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
    const bool hasThirdPartyWriter =
        std::ranges::any_of(handshake.localVersion.counters(), [&](const auto& entry) {
            return entry.first != localNodeId && entry.first != handshake.peerNodeId &&
                   entry.second != 0;
        });
    // When rehydrating a pinned peer's own wiped op-store without third-party writers, stream
    // full signed delta history instead of requiring an operator-enrolled cold bootstrap snapshot.
    const bool offer =
        handshake.peerVersion.empty() &&
        (hasThirdPartyWriter || (hasForeignWriter && !handshake.peerRehydrationNeeded));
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
    const std::string beginText =
        Json{{"type", "snapshot_begin"},
             {"witness", localNodeId},
             {"frontier", snapshot.value().frontier},
             {"commitments", encodeCommitments(snapshot.value().commitments)},
             {"record_count", snapshot.value().winners.size()},
             {"payload_bytes", payloadBytes},
             {"root_digest", snapshot.value().rootDigest},
             {"witness_key_id", snapshot.value().witnessSignature.keyId},
             {"witness_algorithm", snapshot.value().witnessSignature.algorithm},
             {"witness_signature", snapshot.value().witnessSignature.signature}}
            .dump();
    std::size_t wireBytes = beginText.size() + kFrameLengthPrefixBytes;
    std::vector<EncodedDeltaBatch> encodedWinners;
    encodedWinners.reserve(snapshot.value().winners.size());
    for (const auto& delta : snapshot.value().winners) {
        memory_sync::MemoryDeltaBatch one{.deltas = {delta}};
        auto encoded = encodeBatch(one);
        if (!encoded || wireBytes > options.maxSnapshotWireBytes ||
            encoded.value().wireBytes > options.maxSnapshotWireBytes - wireBytes) {
            return Error{ErrorCode::ResourceExhausted,
                         "cold bootstrap snapshot exceeds aggregate wire bound"};
        }
        wireBytes += encoded.value().wireBytes;
        encodedWinners.push_back(std::move(encoded.value()));
    }
    if (auto written = writeRawControl(frames, beginText, options.timeout); !written) {
        return written.error();
    }
    for (std::size_t i = 0; i < snapshot.value().winners.size(); ++i) {
        memory_sync::MemoryDeltaBatch one{.deltas = {snapshot.value().winners[i]}};
        if (auto sent = sendEncodedBatch(frames, one, encodedWinners[i], options.timeout); !sent) {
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
    const auto count = manifest.value().recordCount;
    const auto declaredPayload = manifest.value().payloadBytes;
    const auto root = manifest.value().rootDigest;
    memory_sync::ColdBootstrapSnapshot snapshot{
        .frontier = std::move(manifest.value().frontier),
        .commitments = std::move(manifest.value().commitments),
        .rootDigest = root,
        .witnessSignature = std::move(manifest.value().witnessSignature)};
    snapshot.winners.reserve(count);
    std::size_t wireBytes = begin.value().payloadBytes + kFrameLengthPrefixBytes;
    if (wireBytes > options.maxSnapshotWireBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "cold bootstrap manifest exceeds aggregate wire bound"};
    }
    std::size_t payloadBytes = 0;
    for (std::size_t index = 0; index < count; ++index) {
        auto received = receiveBatch(frames, options, 1, options.maxSnapshotWireBytes - wireBytes);
        if (!received || received.value().batch.deltas.size() != 1 ||
            received.value().batch.hasMore) {
            return Error{ErrorCode::ValidationError, "cold bootstrap record framing is invalid"};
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
    auto applied = service.applyColdBootstrap(
        snapshot, handshake.peerNodeId, options.maxSnapshotRecords, options.maxSnapshotWireBytes);
    if (!applied) {
        return applied.error();
    }
    if (auto written = writeJson(
            frames,
            Json{{"type", "snapshot_ack"}, {"root_digest", root}, {"vv", applied.value().version}},
            options.timeout);
        !written) {
        return written.error();
    }
    result.peerVersion = applied.value().version;
    result.stats.snapshotsReceived = 1;
    result.stats.merged = applied.value().merged;
    return result;
}

Result<void> validateAndQuarantineWriter(memory_sync::MemorySyncService& service,
                                         const std::string& localNodeId,
                                         const PeerHandshakeResult& handshake,
                                         const memory_sync::NodeId& writerId,
                                         std::span<const memory_sync::MemoryDelta> writerDeltas) {
    const auto expected = handshake.peerCommitments.find(writerId);
    const auto expectedCounter = handshake.peerVersion.get(writerId);
    memory_sync::WriterHistoryCommitment frontier;
    if (expectedCounter != 0) {
        if (expected == handshake.peerCommitments.end() ||
            expected->second.counter != expectedCounter) {
            return Error{ErrorCode::ValidationError,
                         "authenticated peer frontier commitment is unavailable"};
        }
        frontier = expected->second;
    } else if (!writerDeltas.empty()) {
        return Error{ErrorCode::ValidationError,
                     "authenticated peer frontier commitment is unavailable"};
    }
    auto verdict = service.validateHistoryExtension(writerId, writerDeltas, frontier);
    if (!verdict) {
        return verdict.error();
    }
    if (verdict.value()) {
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        const auto reason = verdict.value()->reason +
                            " (p2p session frontier=" + std::to_string(expectedCounter) +
                            " staged=" + std::to_string(writerDeltas.size()) + ")";
        auto quarantined = service.quarantineWriter(writerId, localNodeId, reason);
        if (!quarantined) {
            return quarantined.error();
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        return Error{verdict.value()->code, verdict.value()->reason};
    }
    return {};
}

Result<void> validateSelfRehydrationDeltas(memory_sync::MemorySyncService& service,
                                           const std::string& localNodeId,
                                           const PeerHandshakeResult& handshake,
                                           std::span<const memory_sync::MemoryDelta> selfDeltas,
                                           bool peerMadeCausalProgress) {
    const auto expected = handshake.peerCommitments.find(localNodeId);
    const auto expectedCounter = handshake.peerVersion.get(localNodeId);
    if (expectedCounter == 0) {
        if (!selfDeltas.empty()) {
            return Error{ErrorCode::ValidationError,
                         "authenticated peer self-rehydration commitment is unavailable"};
        }
        return {};
    }
    if (expected == handshake.peerCommitments.end() ||
        expected->second.counter != expectedCounter) {
        return Error{ErrorCode::ValidationError,
                     "authenticated peer self-rehydration commitment is unavailable"};
    }
    const auto localCounter = service.currentVersion().get(localNodeId);
    if (selfDeltas.empty()) {
        if (peerMadeCausalProgress) {
            // Peer delivered its own causal-dependency ops in this bounded session to unlock
            // later self ops in the next session.
            return {};
        }
        return Error{ErrorCode::ValidationError,
                     "self-history rehydration received no self operations from peer"};
    }
    std::uint64_t maxReceivedCounter = localCounter;
    for (const auto& delta : selfDeltas) {
        const auto c = delta.record.vv.get(localNodeId);
        if (c > maxReceivedCounter) {
            maxReceivedCounter = c;
        }
    }
    if (maxReceivedCounter < expectedCounter) {
        // Bounded multi-session rehydration: verify strict contiguity (L+1..M). Per-op Ed25519
        // signatures and payload hashes are verified by applyDeltas(); the full commitment at
        // expectedCounter is verified on the final session when maxReceivedCounter ==
        // expectedCounter.
        std::vector<std::uint64_t> counters;
        counters.reserve(selfDeltas.size());
        for (const auto& delta : selfDeltas) {
            counters.push_back(delta.record.vv.get(localNodeId));
        }
        std::ranges::sort(counters);
        std::uint64_t cursor = localCounter;
        for (const auto c : counters) {
            if (c != cursor + 1) {
                return Error{ErrorCode::ValidationError,
                             "bounded self-history rehydration prefix is not contiguous"};
            }
            cursor = c;
        }
        return {};
    }
    auto verdict = service.validateHistoryExtension(localNodeId, selfDeltas, expected->second);
    if (!verdict) {
        return verdict.error();
    }
    if (verdict.value()) {
        // TLA+ NeverSelfQuarantine: reject tampered peer-supplied self ops without
        // quarantining localNodeId.
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        return Error{verdict.value()->code,
                     "self-history rehydration rejected tampered peer ops: " +
                         verdict.value()->reason};
    }
    return {};
}

Result<DeltaExchangeStats> sendAll(FrameSource& frames, const std::string& localNodeId,
                                   memory_sync::MemorySyncService& service,
                                   memory_sync::VersionVector peerVersion,
                                   const PeerHandshakeResult& handshake,
                                   const DeltaExchangeOptions& options) {
    YAMS_ZONE_SCOPED_N("p2p.delta.send");
    DeltaExchangeStats stats;
    std::size_t sessionBytes = 0;
    const auto& localFrontier = handshake.localVersion;
    const auto maxWriterCounter = localFrontier.get(localNodeId);
    std::map<memory_sync::NodeId, std::uint64_t> rehydrationFrontiers;
    if (!options.allowThirdPartyForwarding && handshake.peerRehydrationNeeded) {
        // Reserve the Round 3 local writer advance first (unlocks causal dependencies of
        // rehydrated self ops), and give the remaining session budget to peer self-rehydration.
        const auto localCurrent = peerVersion.get(localNodeId);
        const auto localAdvance =
            maxWriterCounter > localCurrent ? (maxWriterCounter - localCurrent) : 0;
        const auto localBudget = std::min<std::uint64_t>(localAdvance, options.maxDeltasPerSession);
        if (localBudget > 0) {
            rehydrationFrontiers[localNodeId] = localCurrent + localBudget;
        }
        const auto peerRemainingBudget =
            options.maxDeltasPerSession > localBudget
                ? static_cast<std::uint64_t>(options.maxDeltasPerSession - localBudget)
                : 0;
        const auto peerCurrent = peerVersion.get(handshake.peerNodeId);
        const auto peerTarget = localFrontier.get(handshake.peerNodeId);
        if (peerTarget > peerCurrent && peerRemainingBudget > 0) {
            rehydrationFrontiers[handshake.peerNodeId] =
                std::min(peerTarget, peerCurrent + peerRemainingBudget);
        }
    }
    for (std::size_t batchIndex = 0; batchIndex < options.maxBatches; ++batchIndex) {
        const auto remainingSessionDeltas = options.maxDeltasPerSession - stats.deltasSent;
        const auto batchLimit = handshake.peerRehydrationNeeded
                                    ? std::min(options.maxDeltasPerBatch,
                                               std::max<std::size_t>(1, remainingSessionDeltas))
                                    : options.maxDeltasPerBatch;
        auto batch =
            options.allowThirdPartyForwarding
                ? service.exportAllDeltasAfter(peerVersion, batchLimit, localFrontier.counters())
                : (handshake.peerRehydrationNeeded
                       ? service.exportAllDeltasAfter(peerVersion, batchLimit, rehydrationFrontiers)
                       : service.exportLocalDeltasAfter(peerVersion, batchLimit, maxWriterCounter));
        if (!batch) {
            return batch.error();
        }
        if (stats.deltasSent > options.maxDeltasPerSession ||
            batch.value().deltas.size() > options.maxDeltasPerSession - stats.deltasSent) {
            return Error{ErrorCode::ResourceExhausted,
                         "p2p delta exchange exceeded aggregate delta limit"};
        }
        if (handshake.peerRehydrationNeeded &&
            (batchIndex + 1 == options.maxBatches ||
             stats.deltasSent + batch.value().deltas.size() >= options.maxDeltasPerSession)) {
            batch.value().hasMore = false;
        }
        auto encoded = encodeBatch(batch.value());
        if (!encoded) {
            return encoded.error();
        }
        if (sessionBytes > options.maxWireBytesPerSession ||
            encoded.value().wireBytes > options.maxWireBytesPerSession - sessionBytes) {
            return Error{ErrorCode::ResourceExhausted,
                         "p2p delta exchange exceeded aggregate byte limit"};
        }
        if (auto sent = sendEncodedBatch(frames, batch.value(), encoded.value(), options.timeout);
            !sent) {
            return sent.error();
        }
        ++stats.batchesSent;
        stats.deltasSent += batch.value().deltas.size();
        sessionBytes += encoded.value().wireBytes;
        auto ackJson = readControlJson(frames, options.timeout);
        if (!ackJson) {
            return ackJson.error();
        }
        auto acknowledgement = parseAcknowledgement(ackJson.value());
        if (!acknowledgement) {
            return acknowledgement.error();
        }
        stats.peerQuarantined += acknowledgement.value().quarantined;
        bool madeProgress = false;
        if (options.allowThirdPartyForwarding) {
            madeProgress =
                std::ranges::any_of(acknowledgement.value().version.counters(), [&](const auto& e) {
                    return e.second > peerVersion.get(e.first);
                });
        } else if (handshake.peerRehydrationNeeded) {
            madeProgress =
                acknowledgement.value().version.get(localNodeId) > peerVersion.get(localNodeId) ||
                acknowledgement.value().version.get(handshake.peerNodeId) >
                    peerVersion.get(handshake.peerNodeId);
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
    const auto preApplyLocalCounter = service.currentVersion().get(localNodeId);
    const auto preApplyPeerCounter = service.currentVersion().get(handshake.peerNodeId);
    auto projectedVersion = service.currentVersion();
    for (std::size_t batchIndex = 0; batchIndex < options.maxBatches; ++batchIndex) {
        auto batch =
            receiveBatch(frames, options, options.maxDeltasPerSession - stats.deltasReceived,
                         options.maxWireBytesPerSession - sessionBytes);
        if (!batch) {
            return batch.error();
        }
        // TLA+ NeverSelfQuarantine: reject any peer-delivered delta claiming origin == localNodeId
        // unless self-history rehydration was authenticated in the handshake (even when third-party
        // forwarding is enabled).
        if (!handshake.selfRehydrationNeeded &&
            std::ranges::any_of(batch.value().batch.deltas, [&](const memory_sync::MemoryDelta& d) {
                return d.record.origin == localNodeId;
            })) {
            return Error{ErrorCode::Unauthorized,
                         "p2p peer delivered local writer delta outside self-rehydration"};
        }
        if (!options.allowThirdPartyForwarding &&
            std::ranges::any_of(batch.value().batch.deltas, [&](const memory_sync::MemoryDelta& d) {
                const bool isPeer = d.record.origin == handshake.peerNodeId;
                const bool isSelfRehydrate =
                    handshake.selfRehydrationNeeded && d.record.origin == localNodeId;
                return !isPeer && !isSelfRehydrate;
            })) {
            return Error{ErrorCode::Unauthorized,
                         "p2p delta origin does not match authenticated peer"};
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
            if (auto ack = writeJson(frames, acknowledgementJson(stagedAck), options.timeout);
                !ack) {
                return ack.error();
            }
            continue;
        }
        std::uint64_t expectedSelfCounterAfterApply = preApplyLocalCounter;
        std::uint64_t expectedPeerCounterAfterApply = preApplyPeerCounter;
        if (!options.allowThirdPartyForwarding && !handshake.selfRehydrationNeeded) {
            if (auto checked = validateAndQuarantineWriter(service, localNodeId, handshake,
                                                           handshake.peerNodeId, staged);
                !checked) {
                return checked.error();
            }
        } else {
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
            std::span<const memory_sync::MemoryDelta> peerSlice;
            std::span<const memory_sync::MemoryDelta> selfSlice;
            for (const auto& [origin, slice] : writerSlices) {
                if (origin == handshake.peerNodeId) {
                    peerSlice = slice;
                } else if (origin == localNodeId) {
                    selfSlice = slice;
                }
            }
            const auto peerExpectedCounter = handshake.peerVersion.get(handshake.peerNodeId);
            auto peerMaxReceived = service.currentVersion().get(handshake.peerNodeId);
            for (const auto& delta : peerSlice) {
                const auto c = delta.record.vv.get(handshake.peerNodeId);
                if (c > peerMaxReceived) {
                    peerMaxReceived = c;
                }
            }
            const bool boundedPeerPartialDuringRehydration = handshake.selfRehydrationNeeded &&
                                                             !selfSlice.empty() &&
                                                             peerMaxReceived < peerExpectedCounter;
            if (!boundedPeerPartialDuringRehydration) {
                if (auto checked = validateAndQuarantineWriter(service, localNodeId, handshake,
                                                               handshake.peerNodeId, peerSlice);
                    !checked) {
                    return checked.error();
                }
            } else if (!peerSlice.empty()) {
                // Bounded multi-session rehydration: peer's later ops may causally depend on
                // still-rehydrating self ops; verify strict contiguity here while applyDeltas()
                // enforces Ed25519 signatures and hash-chain links.
                std::vector<std::uint64_t> counters;
                counters.reserve(peerSlice.size());
                for (const auto& delta : peerSlice) {
                    counters.push_back(delta.record.vv.get(handshake.peerNodeId));
                }
                std::ranges::sort(counters);
                std::uint64_t cursor = service.currentVersion().get(handshake.peerNodeId);
                for (const auto c : counters) {
                    if (c != cursor + 1) {
                        return Error{ErrorCode::ValidationError,
                                     "bounded peer delta prefix during rehydration is not "
                                     "contiguous"};
                    }
                    cursor = c;
                }
                expectedPeerCounterAfterApply = peerMaxReceived;
            }
            if (handshake.selfRehydrationNeeded) {
                if (auto checked = validateSelfRehydrationDeltas(service, localNodeId, handshake,
                                                                 selfSlice, !peerSlice.empty());
                    !checked) {
                    return checked.error();
                }
                for (const auto& delta : selfSlice) {
                    const auto c = delta.record.vv.get(localNodeId);
                    if (c > expectedSelfCounterAfterApply) {
                        expectedSelfCounterAfterApply = c;
                    }
                }
            }
            for (const auto& [origin, slice] : writerSlices) {
                if (origin == handshake.peerNodeId || origin == localNodeId) {
                    continue;
                }
                if (auto checked = validateAndQuarantineWriter(service, localNodeId, handshake,
                                                               memory_sync::NodeId(origin), slice);
                    !checked) {
                    return checked.error();
                }
            }
        }
        if (staged.empty()) {
            memory_sync::DeltaApplyResult emptyAck;
            emptyAck.version = projectedVersion;
            if (auto ack = writeJson(frames, acknowledgementJson(emptyAck), options.timeout);
                !ack) {
                return ack.error();
            }
            return stats;
        }
        auto applied = service.applyDeltas(staged);
        if (!applied) {
            return applied.error();
        }
        if (handshake.selfRehydrationNeeded &&
            (applied.value().version.get(localNodeId) < expectedSelfCounterAfterApply ||
             applied.value().version.get(handshake.peerNodeId) < expectedPeerCounterAfterApply ||
             !applied.value().quarantined.empty() ||
             (expectedSelfCounterAfterApply == preApplyLocalCounter &&
              applied.value().version.get(handshake.peerNodeId) <= preApplyPeerCounter))) {
            return Error{ErrorCode::Unauthorized,
                         "self-history rehydration failed to verify all peer-delivered ops"};
        }
        if (auto ack = writeJson(frames, acknowledgementJson(applied.value()), options.timeout);
            !ack) {
            return ack.error();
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

    const auto runSendPhase = [&]() -> Result<DeltaExchangeStats> {
        auto boot = sendBootstrapPhase(frames, localNodeId, service, handshake, options);
        if (!boot) {
            return boot.error();
        }
        auto sent =
            sendAll(frames, localNodeId, service, boot.value().peerVersion, handshake, options);
        if (!sent) {
            return sent.error();
        }
        return combine(boot.value().stats, sent.value());
    };
    const auto runReceivePhase = [&]() -> Result<DeltaExchangeStats> {
        auto boot = receiveBootstrapPhase(frames, service, handshake, options);
        if (!boot) {
            return boot.error();
        }
        auto received = receiveAll(frames, localNodeId, service, handshake, options);
        if (!received) {
            return received.error();
        }
        return combine(boot.value().stats, received.value());
    };

    auto first = role == ExchangeRole::Initiator ? runSendPhase() : runReceivePhase();
    if (!first) {
        return fail(first.error());
    }
    auto second = role == ExchangeRole::Initiator ? runReceivePhase() : runSendPhase();
    if (!second) {
        return fail(second.error());
    }
    return combine(first.value(), second.value());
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
    const auto type = stringFieldView(parsed.value(), "type");
    if (!type) {
        return Error{ErrorCode::ValidationError, "unknown p2p delta control message"};
    }
    if (*type == "delta_batch") {
        auto r = parseBatchHeader(parsed.value(), options);
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "delta_record") {
        auto r = parseDeltaRecordControl(parsed.value());
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "delta_ack") {
        auto r = parseAcknowledgement(parsed.value());
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "replication_mode") {
        auto r = parseReplicationMode(parsed.value());
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "snapshot_begin") {
        auto r = parseSnapshotBegin(parsed.value(), options);
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "snapshot_ack") {
        auto r = parseSnapshotAcknowledgement(parsed.value());
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    if (*type == "delta_error") {
        auto r = parseDeltaError(parsed.value());
        return r ? Result<void>{} : Result<void>{r.error()};
    }
    return Error{ErrorCode::ValidationError, "unknown p2p delta control message"};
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
        const auto drainTimeout = std::min(clamped, std::chrono::milliseconds(250));
        for (int i = 0; i < 4; ++i) {
            if (!frames.readFrame(drainTimeout, kP2pMaxControlFrameBytes)) {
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
