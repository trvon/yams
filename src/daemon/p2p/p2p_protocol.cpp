// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// pi-lens-ignore: fatal error
#include <yams/crypto/hasher.h>
#include <yams/daemon/p2p/p2p_protocol.h>

#include "p2p_json.h"
#include "p2p_session_internal.h"
#include "p2p_wire_codec.h"

#include <algorithm>
#include <cctype>
#include <utility>

namespace yams::daemon::p2p {

namespace {

using detail::ChannelIdentity;
using detail::decodeCommitments;
using detail::encodeCommitments;
using detail::FrameSource;
using detail::Json;
using detail::readJson;
using detail::readQueryJson;
using detail::stringFieldView;
using detail::validVersionVectorBounds;
using detail::writeJson;
using detail::writeQueryJson;

struct WireHello {
    std::uint32_t protocol{0};
    std::uint32_t schemaVersion{0};
    std::string nodeId;
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    std::size_t maxWriterAdvance{0};
    std::size_t maxWriterWindowBytes{0};
    std::string mode{"sync"};
};

struct WireState {
    memory_sync::VersionVector version;
    std::map<memory_sync::NodeId, std::uint64_t> seen;
    std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment> commitments{};
    std::set<memory_sync::NodeId> quarantinedWriters{};
};

/// Shared wire tuple for both `writer_window` and `history_proof` frames.
struct WireWriterPoint {
    std::string writerId;
    std::uint64_t counter{0};
    std::string digest{};
};

struct ValidatedHistoryProof {
    WireWriterPoint proof;
    bool matchesLocalPrefix{false};
};

enum class HandshakeRole : std::uint8_t { Initiator, Acceptor };

Result<void> validateConfig(const PeerHandshakeConfig& config) {
    if (config.nodeId.empty() || config.nodeId == "default" || config.corpusId.empty() ||
        config.nodeId.size() > kMaxP2pIdentityBytes ||
        config.corpusId.size() > kMaxP2pIdentityBytes || config.corpusEpoch == 0) {
        return Error{ErrorCode::InvalidArgument,
                     "p2p handshake requires node, corpus, and epoch identity"};
    }
    if (config.timeout <= std::chrono::milliseconds::zero() ||
        config.timeout > kP2pMaxOperationTimeout || config.maxWriterAdvance == 0 ||
        config.maxWriterAdvance > kMaxP2pWriterAdvance || config.maxWriterWindowBytes == 0 ||
        config.maxWriterWindowBytes > kMaxP2pWriterWindowBytes) {
        return Error{ErrorCode::InvalidArgument,
                     "p2p handshake timeout or writer-window bound is invalid"};
    }
    if (!isValidP2pSessionMode(config.mode)) {
        return Error{ErrorCode::InvalidArgument, "p2p handshake mode must be sync or query"};
    }
    if (config.localVersion.get(config.nodeId) != 0 && !config.resolveLocalWindow) {
        return Error{ErrorCode::InvalidArgument,
                     "p2p local writer requires a bounded window resolver"};
    }
    if (config.localVersion.counters().size() > kMaxP2pReplicationWriters ||
        config.localCommitments.size() > kMaxP2pReplicationWriters ||
        config.localQuarantinedWriters.size() > kMaxP2pReplicationWriters) {
        return Error{ErrorCode::ResourceExhausted, "p2p replication state exceeds writer limit"};
    }
    for (const auto& [writer, commitment] : config.localCommitments) {
        if (writer.empty() || writer.size() > kMaxP2pIdentityBytes || commitment.counter == 0 ||
            commitment.counter != config.localVersion.get(writer) ||
            !memory_sync::isSha256Digest(commitment.digest)) {
            return Error{ErrorCode::InvalidArgument, "p2p local history commitment is invalid"};
        }
    }
    return {};
}

Json encodeHello(const PeerHandshakeConfig& config, std::string_view type = "hello",
                 std::optional<bool> accepted = std::nullopt, std::string_view reason = {},
                 std::string_view modeOverride = {}) {
    Json json{{"type", std::string(type)},
              {"protocol", kP2pProtocolVersion},
              {"schema_version", kP2pEnvelopeSchemaVersion},
              {"node_id", config.nodeId},
              {"corpus_id", config.corpusId},
              {"corpus_epoch", config.corpusEpoch},
              {"max_writer_advance", config.maxWriterAdvance},
              {"max_writer_window_bytes", config.maxWriterWindowBytes}};
    if (accepted.has_value()) {
        json["accepted"] = *accepted;
    }
    const std::string_view effectiveMode =
        !modeOverride.empty() ? modeOverride : std::string_view(config.mode);
    if (!effectiveMode.empty() && effectiveMode != "sync") {
        json["mode"] = std::string(effectiveMode);
    }
    if (!reason.empty()) {
        json["reason"] = reason;
        if (accepted.has_value() && !*accepted) {
            json["error"] = reason;
        }
    }
    return json;
}

Result<WireHello> parseHello(const Json& json, std::string_view expectedType) {
    try {
        if (stringFieldView(json, "type") != expectedType) {
            return Error{ErrorCode::ValidationError, "unexpected p2p handshake message type"};
        }
        std::string mode = "sync";
        if (const auto modeIt = json.find("mode"); modeIt != json.end()) {
            if (!modeIt->is_string()) {
                return Error{ErrorCode::ValidationError, "p2p hello mode must be a string"};
            }
            mode = modeIt->get<std::string>();
        }
        if (!isValidP2pSessionMode(mode)) {
            return Error{ErrorCode::ValidationError, "unsupported p2p hello mode"};
        }
        return WireHello{
            .protocol = detail::unsignedField<std::uint32_t>(json, "protocol"),
            .schemaVersion = detail::unsignedField<std::uint32_t>(json, "schema_version"),
            .nodeId = json.at("node_id").get<std::string>(),
            .corpusId = json.at("corpus_id").get<std::string>(),
            .corpusEpoch = detail::unsignedField<std::uint64_t>(json, "corpus_epoch"),
            .maxWriterAdvance = detail::unsignedField<std::size_t>(json, "max_writer_advance"),
            .maxWriterWindowBytes =
                detail::unsignedField<std::size_t>(json, "max_writer_window_bytes"),
            .mode = std::move(mode)};
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError, std::string("invalid p2p hello: ") + error.what()};
    }
}

Result<void> validatePeerHello(const WireHello& peer, const PeerHandshakeConfig& local,
                               std::string_view peerCertCn) {
    if (peer.protocol != kP2pProtocolVersion) {
        return Error{ErrorCode::NotSupported, "p2p protocol version mismatch"};
    }
    if (peer.schemaVersion != kP2pEnvelopeSchemaVersion) {
        return Error{ErrorCode::NotSupported, "p2p envelope schema version mismatch"};
    }
    if (!isValidP2pSessionMode(peer.mode)) {
        return Error{ErrorCode::ValidationError, "unsupported p2p hello mode"};
    }
    if (peer.nodeId.empty() || peer.nodeId.size() > kMaxP2pIdentityBytes ||
        peer.corpusId.size() > kMaxP2pIdentityBytes || peer.nodeId != peerCertCn ||
        peer.maxWriterAdvance == 0 || peer.maxWriterAdvance > kMaxP2pWriterAdvance ||
        peer.maxWriterWindowBytes == 0 || peer.maxWriterWindowBytes > kMaxP2pWriterWindowBytes) {
        return Error{ErrorCode::Unauthorized, "p2p claimed node id does not match TLS certificate"};
    }
    if (peer.corpusId != local.corpusId) {
        return Error{ErrorCode::ValidationError, "p2p corpus id mismatch"};
    }
    if (peer.corpusEpoch != local.corpusEpoch) {
        return Error{ErrorCode::ValidationError, "p2p corpus epoch mismatch"};
    }
    return {};
}

Json stateJson(const PeerHandshakeConfig& config) {
    return {{"type", "state"},
            {"vv", config.localVersion},
            {"seen", config.localVersion.counters()},
            {"commitments", encodeCommitments(config.localCommitments)},
            {"quarantined_writers", config.localQuarantinedWriters}};
}

Result<WireState> parseState(const Json& json) {
    try {
        if (stringFieldView(json, "type") != "state") {
            return Error{ErrorCode::ValidationError, "unexpected p2p state message type"};
        }
        WireState state{.version = json.at("vv").get<memory_sync::VersionVector>(),
                        .seen =
                            json.at("seen").get<std::map<memory_sync::NodeId, std::uint64_t>>()};
        if (state.seen != state.version.counters()) {
            return Error{ErrorCode::ValidationError,
                         "p2p state watermark does not match version vector"};
        }
        if (!validVersionVectorBounds(state.version)) {
            return Error{ErrorCode::ValidationError, "p2p version vector violates writer bounds"};
        }
        const auto& quarantined = json.at("quarantined_writers");
        if (!quarantined.is_array() || quarantined.size() > kMaxP2pReplicationWriters) {
            return Error{ErrorCode::ValidationError,
                         "p2p replication state violates writer bounds"};
        }
        auto commitments = decodeCommitments(json.at("commitments"), &state.version);
        if (!commitments) {
            return commitments.error();
        }
        state.commitments = std::move(commitments.value());
        for (const auto& entry : quarantined) {
            auto writer = entry.get<std::string>();
            if (writer.empty() || writer.size() > kMaxP2pIdentityBytes ||
                !state.quarantinedWriters.insert(std::move(writer)).second) {
                return Error{ErrorCode::ValidationError, "p2p writer quarantine set is invalid"};
            }
        }
        return state;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError, std::string("invalid p2p state: ") + error.what()};
    }
}

Json writerPointJson(std::string_view type, const WireWriterPoint& point) {
    return {{"type", std::string(type)},
            {"writer_id", point.writerId},
            {"counter", point.counter},
            {"digest", point.digest}};
}

Result<WireWriterPoint> parseWriterPoint(const Json& json, std::string_view expectedType) {
    try {
        if (stringFieldView(json, "type") != expectedType) {
            return Error{ErrorCode::ValidationError, std::string("unexpected p2p ") +
                                                         std::string(expectedType) +
                                                         " message type"};
        }
        WireWriterPoint point{.writerId = json.at("writer_id").get<std::string>(),
                              .counter = detail::unsignedField<std::uint64_t>(json, "counter"),
                              .digest = json.at("digest").get<std::string>()};
        if (point.writerId.empty() || point.writerId.size() > kMaxP2pIdentityBytes ||
            (point.counter == 0 ? !point.digest.empty()
                                : !memory_sync::isSha256Digest(point.digest))) {
            return Error{ErrorCode::ValidationError,
                         std::string("p2p ") + std::string(expectedType) + " is invalid"};
        }
        return point;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p ") + std::string(expectedType) + ": " + error.what()};
    }
}

bool requiresFullBootstrapWindow(const WireState& source, const WireState& receiver,
                                 std::string_view sourceNodeId,
                                 std::string_view receiverNodeId = {},
                                 bool allowRehydrationWithoutBootstrap = false) {
    return receiver.version.empty() &&
           std::ranges::any_of(source.version.counters(), [&](const auto& entry) {
               if (entry.first == sourceNodeId || entry.second == 0) {
                   return false;
               }
               if (allowRehydrationWithoutBootstrap && !receiverNodeId.empty() &&
                   entry.first == receiverNodeId) {
                   return false;
               }
               return true;
           });
}

std::uint64_t boundedWriterCounter(std::uint64_t receiverCounter, std::uint64_t sourceCounter,
                                   std::size_t maxAdvance, bool fullBootstrap) {
    if (fullBootstrap || sourceCounter <= receiverCounter) {
        return sourceCounter;
    }
    const auto remaining = sourceCounter - receiverCounter;
    return remaining <= maxAdvance ? sourceCounter
                                   : receiverCounter + static_cast<std::uint64_t>(maxAdvance);
}

Result<memory_sync::WriterHistoryCommitment>
resolveLocalWriterCommitment(const PeerHandshakeConfig& config, std::uint64_t counter,
                             std::uint64_t localCounter, std::string_view context) {
    memory_sync::WriterHistoryCommitment commitment;
    if (counter == localCounter) {
        const auto current = config.localCommitments.find(config.nodeId);
        if (current == config.localCommitments.end()) {
            return Error{ErrorCode::InvalidState,
                         std::string("local writer commitment is unavailable for ") +
                             std::string(context)};
        }
        commitment = current->second;
    } else {
        if (!config.resolveLocalCommitment) {
            return Error{ErrorCode::InvalidState,
                         "historical writer commitment resolver is unavailable"};
        }
        auto resolved = config.resolveLocalCommitment(counter);
        if (!resolved) {
            return resolved.error();
        }
        commitment = std::move(resolved.value());
    }
    if (commitment.counter != counter || !memory_sync::isSha256Digest(commitment.digest)) {
        return Error{ErrorCode::InvalidState,
                     std::string("local writer commitment is inconsistent for ") +
                         std::string(context)};
    }
    return commitment;
}

Result<WireWriterPoint> makeLocalWindowFrontier(const PeerHandshakeConfig& config,
                                                const WireState& peerState,
                                                const WireHello& peerHello,
                                                bool allowSelfRehydration = false,
                                                bool allowPeerRehydration = false) {
    const auto localCounter = config.localVersion.get(config.nodeId);
    const auto peerCounter = peerState.version.get(config.nodeId);
    if (peerCounter > localCounter) {
        if (!allowSelfRehydration) {
            return Error{ErrorCode::ValidationError,
                         "peer writer watermark is ahead of authenticated local history"};
        }
        if (localCounter == 0) {
            return WireWriterPoint{.writerId = config.nodeId};
        }
        auto commitment = resolveLocalWriterCommitment(config, localCounter, localCounter,
                                                       "self-rehydration window");
        if (!commitment) {
            return commitment.error();
        }
        return WireWriterPoint{.writerId = config.nodeId,
                               .counter = localCounter,
                               .digest = std::move(commitment.value().digest)};
    }
    WireState localState{.version = config.localVersion,
                         .seen = config.localVersion.counters(),
                         .commitments = config.localCommitments,
                         .quarantinedWriters = config.localQuarantinedWriters};
    const bool peerNeedsRehydration =
        allowPeerRehydration &&
        peerState.version.get(peerHello.nodeId) < config.localVersion.get(peerHello.nodeId);
    const bool fullBootstrap = requiresFullBootstrapWindow(localState, peerState, config.nodeId,
                                                           peerHello.nodeId, peerNeedsRehydration);
    const auto negotiatedRecords = std::min(config.maxWriterAdvance, peerHello.maxWriterAdvance);
    const auto negotiatedBytes =
        std::min(config.maxWriterWindowBytes, peerHello.maxWriterWindowBytes);
    const auto rehydrateRemaining =
        peerNeedsRehydration
            ? (config.localVersion.get(peerHello.nodeId) - peerState.version.get(peerHello.nodeId))
            : 0;
    const auto effectiveRecords = [&]() -> std::size_t {
        if (!peerNeedsRehydration) {
            return negotiatedRecords;
        }
        if (rehydrateRemaining < negotiatedRecords) {
            return negotiatedRecords - rehydrateRemaining;
        }
        // Reserve half the session budget (at least 1 when negotiatedRecords >= 2) for local
        // writer ops so causally-dependent rehydrated self ops are always unlocked.
        return negotiatedRecords >= 2 ? (negotiatedRecords / 2) : 0;
    }();
    auto counter = boundedWriterCounter(peerCounter, localCounter, effectiveRecords, fullBootstrap);
    if (!fullBootstrap && counter > peerCounter) {
        const auto frozenRecords = static_cast<std::size_t>(counter - peerCounter);
        auto selected = config.resolveLocalWindow(peerCounter, frozenRecords, negotiatedBytes);
        if (!selected) {
            return selected.error();
        }
        if (selected.value().counter <= peerCounter || selected.value().counter > counter ||
            !memory_sync::isSha256Digest(selected.value().digest)) {
            return Error{ErrorCode::InvalidState,
                         "local writer-window resolver violated negotiated bounds"};
        }
        counter = selected.value().counter;
    }
    if (counter == 0) {
        return WireWriterPoint{.writerId = config.nodeId};
    }
    auto commitment =
        resolveLocalWriterCommitment(config, counter, localCounter, "bounded handshake");
    if (!commitment) {
        return commitment.error();
    }
    return WireWriterPoint{.writerId = config.nodeId,
                           .counter = counter,
                           .digest = std::move(commitment.value().digest)};
}

WireState replaceWriterFrontier(WireState state, const WireWriterPoint& frontier) {
    memory_sync::VersionVector version;
    for (const auto& [writer, counter] : state.version.counters()) {
        if (writer != frontier.writerId) {
            version.observe(writer, counter);
        }
    }
    if (frontier.counter != 0) {
        version.observe(frontier.writerId, frontier.counter);
        state.commitments[frontier.writerId] = memory_sync::WriterHistoryCommitment{
            .counter = frontier.counter, .digest = frontier.digest};
    } else {
        state.commitments.erase(frontier.writerId);
    }
    state.version = std::move(version);
    state.seen = state.version.counters();
    return state;
}

Result<WireState> validatePeerWindowFrontier(const PeerHandshakeConfig& config,
                                             const WireState& peerState, const WireHello& peerHello,
                                             const WireWriterPoint& frontier,
                                             bool allowPeerRehydration = false,
                                             bool allowSelfRehydration = false) {
    if (frontier.writerId != peerHello.nodeId) {
        return Error{ErrorCode::Unauthorized, "p2p writer-window identity differs from TLS peer"};
    }
    const auto sourceCounter = peerState.version.get(peerHello.nodeId);
    const auto receiverCounter = config.localVersion.get(peerHello.nodeId);
    if (receiverCounter > sourceCounter) {
        if (!allowPeerRehydration) {
            return Error{ErrorCode::ValidationError,
                         "peer writer frontier rolls back local durable history"};
        }
        if (frontier.counter != sourceCounter) {
            return Error{ErrorCode::ValidationError,
                         "rehydrating peer writer-window must match its advertised watermark"};
        }
        if (sourceCounter != 0) {
            const auto full = peerState.commitments.find(peerHello.nodeId);
            if (full == peerState.commitments.end() || full->second.digest != frontier.digest) {
                return Error{ErrorCode::HashMismatch,
                             "rehydrating peer writer-window differs from its advertised state"};
            }
        }
        return replaceWriterFrontier(peerState, frontier);
    }
    WireState receiver{.version = config.localVersion,
                       .seen = config.localVersion.counters(),
                       .commitments = config.localCommitments,
                       .quarantinedWriters = config.localQuarantinedWriters};
    const bool selfNeedsRehydration =
        allowSelfRehydration &&
        config.localVersion.get(config.nodeId) < peerState.version.get(config.nodeId);
    const bool fullBootstrap = requiresFullBootstrapWindow(peerState, receiver, peerHello.nodeId,
                                                           config.nodeId, selfNeedsRehydration);
    const auto negotiatedRecords = std::min(config.maxWriterAdvance, peerHello.maxWriterAdvance);
    const auto rehydrateRemaining =
        selfNeedsRehydration
            ? (peerState.version.get(config.nodeId) - config.localVersion.get(config.nodeId))
            : 0;
    const auto effectiveRecords = [&]() -> std::size_t {
        if (!selfNeedsRehydration) {
            return negotiatedRecords;
        }
        if (rehydrateRemaining < negotiatedRecords) {
            return negotiatedRecords - rehydrateRemaining;
        }
        return negotiatedRecords >= 2 ? (negotiatedRecords / 2) : 0;
    }();
    const auto maximumCounter =
        boundedWriterCounter(receiverCounter, sourceCounter, effectiveRecords, fullBootstrap);
    const bool exactRequired =
        fullBootstrap || sourceCounter <= receiverCounter || effectiveRecords == 0;
    if ((exactRequired && frontier.counter != maximumCounter) ||
        (!exactRequired &&
         (frontier.counter <= receiverCounter || frontier.counter > maximumCounter))) {
        return Error{ErrorCode::ValidationError,
                     "peer writer-window counter violates the negotiated bound"};
    }
    if (frontier.counter == sourceCounter && sourceCounter != 0) {
        const auto full = peerState.commitments.find(peerHello.nodeId);
        if (full == peerState.commitments.end() || full->second.digest != frontier.digest) {
            return Error{ErrorCode::HashMismatch,
                         "peer writer-window differs from its full frontier"};
        }
    }
    return replaceWriterFrontier(peerState, frontier);
}

Result<WireWriterPoint> makeLocalHistoryProof(const PeerHandshakeConfig& config,
                                              const WireState& peerState,
                                              bool allowSelfRehydration = false) {
    const auto requestedCounter = peerState.version.get(config.nodeId);
    if (requestedCounter == 0) {
        return WireWriterPoint{.writerId = config.nodeId};
    }
    const auto localCounter = config.localVersion.get(config.nodeId);
    if (requestedCounter > localCounter) {
        if (!allowSelfRehydration) {
            return Error{ErrorCode::ValidationError,
                         "peer history is ahead of the authenticated local writer"};
        }
        if (localCounter == 0) {
            return WireWriterPoint{.writerId = config.nodeId};
        }
        auto commitment = resolveLocalWriterCommitment(config, localCounter, localCounter,
                                                       "self-rehydration prefix proof");
        if (!commitment) {
            return commitment.error();
        }
        return WireWriterPoint{.writerId = config.nodeId,
                               .counter = localCounter,
                               .digest = std::move(commitment.value().digest)};
    }
    auto commitment =
        resolveLocalWriterCommitment(config, requestedCounter, localCounter, "history proof");
    if (!commitment) {
        return commitment.error();
    }
    return WireWriterPoint{.writerId = config.nodeId,
                           .counter = requestedCounter,
                           .digest = std::move(commitment.value().digest)};
}

Result<ValidatedHistoryProof>
validatePeerHistoryProof(const Json& json, const PeerHandshakeConfig& config,
                         std::string_view peerNodeId,
                         std::optional<std::uint64_t> peerSourceCounter = std::nullopt,
                         bool allowPeerRehydration = false) {
    auto proof = parseWriterPoint(json, "history_proof");
    if (!proof) {
        return proof.error();
    }
    const auto localCounter = config.localVersion.get(std::string(peerNodeId));
    const bool rehydratingPeer =
        allowPeerRehydration && peerSourceCounter.has_value() && *peerSourceCounter < localCounter;
    const auto expectedCounter = rehydratingPeer ? *peerSourceCounter : localCounter;
    if (proof.value().writerId != peerNodeId || proof.value().counter != expectedCounter) {
        return Error{ErrorCode::ValidationError,
                     "peer history proof does not match authenticated writer prefix"};
    }
    if (expectedCounter == 0) {
        return ValidatedHistoryProof{.proof = std::move(proof.value()), .matchesLocalPrefix = true};
    }
    if (rehydratingPeer) {
        if (!config.resolveWriterCommitment) {
            return Error{ErrorCode::InvalidState,
                         "historical peer commitment resolver is unavailable for rehydration"};
        }
        auto expectedAtPrefix = config.resolveWriterCommitment(peerNodeId, expectedCounter);
        if (!expectedAtPrefix) {
            return expectedAtPrefix.error();
        }
        if (expectedAtPrefix.value().counter != expectedCounter ||
            !memory_sync::isSha256Digest(expectedAtPrefix.value().digest)) {
            return Error{ErrorCode::InvalidState,
                         "local historical peer prefix commitment is inconsistent"};
        }
        const bool matches = expectedAtPrefix.value().digest == proof.value().digest;
        return ValidatedHistoryProof{.proof = std::move(proof.value()),
                                     .matchesLocalPrefix = matches};
    }
    const auto expected = config.localCommitments.find(std::string(peerNodeId));
    if (expected == config.localCommitments.end() || expected->second.counter != expectedCounter ||
        !memory_sync::isSha256Digest(expected->second.digest)) {
        return Error{ErrorCode::InvalidState, "local peer prefix commitment is unavailable"};
    }
    const bool matches = expected->second.digest == proof.value().digest;
    return ValidatedHistoryProof{.proof = std::move(proof.value()), .matchesLocalPrefix = matches};
}

Result<PeerTrustDecision> preflightTrust(IPeerTrustStore& trustStore, std::string_view nodeId,
                                         std::string_view spkiPin, bool allowFirstContact) {
    auto verified = trustStore.verifyOrPin(nodeId, spkiPin, false);
    if (verified) {
        return verified.value();
    }
    if (verified.error().code != ErrorCode::Unauthorized) {
        return verified.error();
    }
    if (trustStore.pinnedPin(nodeId) || !allowFirstContact) {
        return verified.error();
    }
    return PeerTrustDecision{.firstContactPinned = true, .pinnedByOperator = false};
}

Result<void> validateLocalHandshake(const ChannelIdentity& identity,
                                    const PeerHandshakeConfig& config) {
    if (auto valid = validateConfig(config); !valid) {
        return valid.error();
    }
    if (config.nodeId != identity.localNodeId) {
        return Error{ErrorCode::InvalidState, "p2p local node id does not match TLS identity"};
    }
    return {};
}

template <HandshakeRole Role, typename SendFn, typename RecvFn>
Result<void> exchangeRound(SendFn&& sendFn, RecvFn&& recvFn) {
    if constexpr (Role == HandshakeRole::Initiator) {
        if (auto s = sendFn(); !s) {
            return s.error();
        }
        return recvFn();
    } else {
        if (auto r = recvFn(); !r) {
            return r.error();
        }
        return sendFn();
    }
}

/// Role-parameterized 4-round sync handshake (modeled in formal/tla/P2pSessionProtocol.tla):
///   1. hello / hello_ack + deferred TOFU preflight
///   2. state exchange
///   3. bounded writer_window exchange
///   4. history_proof exchange + deferred TOFU commit ONLY after prefix matches
template <HandshakeRole Role>
Result<PeerHandshakeResult> runSyncHandshake(FrameSource& frames, const ChannelIdentity& identity,
                                             const PeerHandshakeConfig& config,
                                             IPeerTrustStore& trustStore,
                                             const Json* inboundHelloJson) {
    const auto fail = [&](Error error) -> Result<PeerHandshakeResult> {
        frames.close();
        return error;
    };
    const auto reject = [&](Error error) -> Result<PeerHandshakeResult> {
        if constexpr (Role == HandshakeRole::Acceptor) {
            (void)writeJson(frames, encodeHello(config, "hello_ack", false, error.message),
                            config.timeout);
        }
        return fail(std::move(error));
    };
    if (auto valid = validateLocalHandshake(identity, config); !valid) {
        return fail(valid.error());
    }

    // Round 1: hello / hello_ack + trust preflight.
    WireHello peerHello;
    if constexpr (Role == HandshakeRole::Initiator) {
        if (auto written = writeJson(frames, encodeHello(config), config.timeout); !written) {
            return fail(written.error());
        }
        auto ackRes = readJson(frames, config.timeout);
        if (!ackRes) {
            return fail(ackRes.error());
        }
        const auto& ack = ackRes.value();
        if (stringFieldView(ack, "type") != "hello_ack") {
            return fail(Error{ErrorCode::ValidationError, "unexpected p2p hello acknowledgement"});
        }
        const auto acceptedIt = ack.find("accepted");
        if (acceptedIt == ack.end() || !acceptedIt->is_boolean()) {
            return fail(Error{ErrorCode::ValidationError, "invalid p2p hello acknowledgement"});
        }
        if (!acceptedIt->get<bool>()) {
            const auto reason = stringFieldView(ack, "reason").value_or("p2p handshake rejected");
            return fail(Error{ErrorCode::Unauthorized, std::string(reason)});
        }
        auto parsed = parseHello(ack, "hello_ack");
        if (!parsed) {
            return fail(parsed.error());
        }
        peerHello = std::move(parsed.value());
    } else {
        auto parsed = parseHello(*inboundHelloJson, "hello");
        if (!parsed) {
            return reject(parsed.error());
        }
        if (parsed.value().mode != "sync") {
            return reject(Error{ErrorCode::ValidationError, "unexpected p2p hello mode for sync"});
        }
        peerHello = std::move(parsed.value());
    }

    if (auto validPeer = validatePeerHello(peerHello, config, identity.peerCertCn); !validPeer) {
        return reject(validPeer.error());
    }
    auto pendingTrust = preflightTrust(trustStore, peerHello.nodeId, identity.peerSpkiPin,
                                       config.allowFirstContact);
    if (!pendingTrust) {
        return reject(pendingTrust.error());
    }
    if constexpr (Role == HandshakeRole::Acceptor) {
        if (auto written =
                writeJson(frames, encodeHello(config, "hello_ack", true), config.timeout);
            !written) {
            return fail(written.error());
        }
    }

    // Round 2: replication state exchange.
    WireState peerState;
    auto stateRound = exchangeRound<Role>(
        [&]() -> Result<void> { return writeJson(frames, stateJson(config), config.timeout); },
        [&]() -> Result<void> {
            auto json = readJson(frames, config.timeout);
            if (!json) {
                return json.error();
            }
            auto parsed = parseState(json.value());
            if (!parsed) {
                return parsed.error();
            }
            peerState = std::move(parsed.value());
            return {};
        });
    if (!stateRound) {
        return fail(stateRound.error());
    }

    // Signed self-history rehydration is restricted strictly to already-pinned, non-quarantined
    // peers (TLA+ NoFirstContactRollback).
    const bool isPinnedPeer = !pendingTrust.value().firstContactPinned;
    const bool peerNotQuarantined = !config.localQuarantinedWriters.contains(peerHello.nodeId) &&
                                    !peerState.quarantinedWriters.contains(peerHello.nodeId) &&
                                    !peerState.quarantinedWriters.contains(config.nodeId);
    const bool allowSelfRehydration = isPinnedPeer && peerNotQuarantined &&
                                      !config.localQuarantinedWriters.contains(config.nodeId);
    const bool allowPeerRehydration = isPinnedPeer && peerNotQuarantined;

    // Round 3: bounded writer_window frontier exchange.
    WireWriterPoint localWindow;
    WireState boundedPeer;
    auto windowRound = exchangeRound<Role>(
        [&]() -> Result<void> {
            auto lw = makeLocalWindowFrontier(config, peerState, peerHello, allowSelfRehydration,
                                              allowPeerRehydration);
            if (!lw) {
                return lw.error();
            }
            localWindow = std::move(lw.value());
            return writeJson(frames, writerPointJson("writer_window", localWindow), config.timeout);
        },
        [&]() -> Result<void> {
            auto json = readJson(frames, config.timeout);
            if (!json) {
                return json.error();
            }
            auto pw = parseWriterPoint(json.value(), "writer_window");
            if (!pw) {
                return pw.error();
            }
            auto bp = validatePeerWindowFrontier(config, peerState, peerHello, pw.value(),
                                                 allowPeerRehydration, allowSelfRehydration);
            if (!bp) {
                return bp.error();
            }
            boundedPeer = std::move(bp.value());
            return {};
        });
    if (!windowRound) {
        return fail(windowRound.error());
    }

    WireState localState{.version = config.localVersion,
                         .seen = config.localVersion.counters(),
                         .commitments = config.localCommitments,
                         .quarantinedWriters = config.localQuarantinedWriters};
    auto boundedLocal = replaceWriterFrontier(std::move(localState), localWindow);

    // Round 4: history_proof exchange. First-contact peers failing prefix verification are
    // rejected BEFORE TOFU trust is committed.
    ValidatedHistoryProof peerProof;
    const auto peerSourceCounter = peerState.version.get(peerHello.nodeId);
    auto proofRound = exchangeRound<Role>(
        [&]() -> Result<void> {
            auto lp = makeLocalHistoryProof(config, peerState, allowSelfRehydration);
            if (!lp) {
                return lp.error();
            }
            return writeJson(frames, writerPointJson("history_proof", lp.value()), config.timeout);
        },
        [&]() -> Result<void> {
            auto json = readJson(frames, config.timeout);
            if (!json) {
                return json.error();
            }
            auto pp = validatePeerHistoryProof(json.value(), config, peerHello.nodeId,
                                               peerSourceCounter, allowPeerRehydration);
            if (!pp) {
                return pp.error();
            }
            if (!pp.value().matchesLocalPrefix && pendingTrust.value().firstContactPinned) {
                return Error{ErrorCode::Unauthorized,
                             "first-contact peer failed writer prefix verification"};
            }
            peerProof = std::move(pp.value());
            return {};
        });
    if (!proofRound) {
        return fail(proofRound.error());
    }

    auto trust = pendingTrust.value().firstContactPinned
                     ? trustStore.verifyOrPin(peerHello.nodeId, identity.peerSpkiPin, true)
                     : Result<PeerTrustDecision>{pendingTrust.value()};
    if (!trust) {
        return fail(trust.error());
    }
    const bool selfRehydrationNeeded =
        allowSelfRehydration &&
        config.localVersion.get(config.nodeId) < peerState.version.get(config.nodeId);
    const bool peerRehydrationNeeded =
        allowPeerRehydration &&
        peerState.version.get(peerHello.nodeId) < config.localVersion.get(peerHello.nodeId);
    return PeerHandshakeResult{.peerNodeId = identity.peerCertCn,
                               .peerSpkiPin = identity.peerSpkiPin,
                               .localVersion = std::move(boundedLocal.version),
                               .peerVersion = std::move(boundedPeer.version),
                               .peerSeen = std::move(boundedPeer.seen),
                               .peerCommitments = std::move(boundedPeer.commitments),
                               .peerQuarantinedWriters = std::move(boundedPeer.quarantinedWriters),
                               .peerPrefixCounter = peerProof.proof.counter,
                               .peerPrefixVerified = true,
                               .peerPrefixMatches = peerProof.matchesLocalPrefix,
                               .firstContactPinned = trust.value().firstContactPinned,
                               .pinnedByOperator = trust.value().pinnedByOperator,
                               .selfRehydrationNeeded = selfRehydrationNeeded,
                               .peerRehydrationNeeded = peerRehydrationNeeded};
}

ErrorCode classifyRemoteQueryError(std::string_view error, ErrorCode defaultCode) {
    if (error.find("max_bytes") != std::string_view::npos ||
        error.find("maxBytes") != std::string_view::npos ||
        error.find("invalid") != std::string_view::npos ||
        error.find("must be") != std::string_view::npos) {
        return ErrorCode::InvalidArgument;
    }
    if (error.find("scope") != std::string_view::npos ||
        error.find("allowed") != std::string_view::npos ||
        error.find("unauthorized") != std::string_view::npos) {
        return ErrorCode::Unauthorized;
    }
    if (error.find("cancel") != std::string_view::npos) {
        return ErrorCode::OperationCancelled;
    }
    return defaultCode;
}

} // namespace

Result<void> detail::validateHandshakeControlFrame(std::span<const std::byte> frame) {
    auto parsed = parseJsonFrame(frame);
    if (!parsed) {
        return parsed.error();
    }
    const auto type = stringFieldView(parsed.value(), "type");
    if (!type) {
        return Error{ErrorCode::ValidationError, "unknown p2p handshake control message"};
    }
    if (*type == "hello" || *type == "hello_ack") {
        auto hello = parseHello(parsed.value(), *type);
        if (!hello) {
            return hello.error();
        }
        if (hello.value().protocol != kP2pProtocolVersion ||
            hello.value().schemaVersion != kP2pEnvelopeSchemaVersion) {
            return Error{ErrorCode::NotSupported, "p2p protocol or schema version mismatch"};
        }
        if (hello.value().nodeId.empty() || hello.value().corpusId.empty() ||
            hello.value().nodeId.size() > kMaxP2pIdentityBytes ||
            hello.value().corpusId.size() > kMaxP2pIdentityBytes ||
            hello.value().corpusEpoch == 0 || hello.value().maxWriterAdvance == 0 ||
            hello.value().maxWriterAdvance > kMaxP2pWriterAdvance ||
            hello.value().maxWriterWindowBytes == 0 ||
            hello.value().maxWriterWindowBytes > kMaxP2pWriterWindowBytes) {
            return Error{ErrorCode::ValidationError, "p2p hello violates protocol bounds"};
        }
        if (*type == "hello_ack") {
            const auto acc = parsed.value().find("accepted");
            if (acc == parsed.value().end() || !acc->is_boolean()) {
                return Error{ErrorCode::ValidationError, "invalid p2p handshake control message"};
            }
            if (const auto reasonIt = parsed.value().find("reason");
                reasonIt != parsed.value().end()) {
                if (!reasonIt->is_string() ||
                    reasonIt->get_ref<const std::string&>().size() > kMaxP2pIdentityBytes) {
                    return Error{ErrorCode::ValidationError,
                                 "p2p acknowledgement reason exceeds bound"};
                }
            }
        }
        return {};
    }
    if (*type == "state") {
        auto state = parseState(parsed.value());
        return state ? Result<void>{} : Result<void>{state.error()};
    }
    if (*type == "writer_window" || *type == "history_proof") {
        auto point = parseWriterPoint(parsed.value(), *type);
        return point ? Result<void>{} : Result<void>{point.error()};
    }
    return Error{ErrorCode::ValidationError, "unknown p2p handshake control message"};
}

Result<void> detail::validatePeerHelloFrame(std::span<const std::byte> frame,
                                            std::string_view expectedType,
                                            const PeerHandshakeConfig& local,
                                            std::string_view peerCertCn) {
    auto parsed = parseJsonFrame(frame);
    if (!parsed) {
        return parsed.error();
    }
    auto hello = parseHello(parsed.value(), expectedType);
    if (!hello) {
        return hello.error();
    }
    return validatePeerHello(hello.value(), local, peerCertCn);
}

Result<detail::BoundedPeerWindow> detail::validatePeerWindowFrames(
    std::span<const std::byte> helloFrame, std::span<const std::byte> stateFrame,
    std::span<const std::byte> windowFrame, const PeerHandshakeConfig& local) {
    auto helloJsonValue = parseJsonFrame(helloFrame);
    if (!helloJsonValue) {
        return helloJsonValue.error();
    }
    auto hello = parseHello(helloJsonValue.value(), "hello");
    if (!hello) {
        return hello.error();
    }
    auto stateJsonValue = parseJsonFrame(stateFrame);
    if (!stateJsonValue) {
        return stateJsonValue.error();
    }
    auto state = parseState(stateJsonValue.value());
    if (!state) {
        return state.error();
    }
    auto windowJson = parseJsonFrame(windowFrame);
    if (!windowJson) {
        return windowJson.error();
    }
    auto window = parseWriterPoint(windowJson.value(), "writer_window");
    if (!window) {
        return window.error();
    }
    auto bounded = validatePeerWindowFrontier(local, state.value(), hello.value(), window.value());
    if (!bounded) {
        return bounded.error();
    }
    return BoundedPeerWindow{.version = std::move(bounded.value().version),
                             .commitments = std::move(bounded.value().commitments)};
}

Result<bool> detail::validatePeerHistoryProofFrame(std::span<const std::byte> frame,
                                                   const PeerHandshakeConfig& local,
                                                   std::string_view peerNodeId) {
    auto parsed = parseJsonFrame(frame);
    if (!parsed) {
        return parsed.error();
    }
    auto proof = validatePeerHistoryProof(parsed.value(), local, peerNodeId);
    if (!proof) {
        return proof.error();
    }
    return proof.value().matchesLocalPrefix;
}

Result<std::string> normalizePeerSpkiPin(std::string_view spkiPin) {
    if (!memory_sync::isSha256Digest(spkiPin)) {
        return Error{ErrorCode::InvalidArgument, "p2p SPKI pin must be a SHA-256 digest"};
    }
    std::string normalizedPin(spkiPin);
    std::ranges::transform(normalizedPin, normalizedPin.begin(),
                           [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    return normalizedPin;
}

Result<PeerTrustDecision> evaluatePeerPin(const std::optional<std::string>& existingPin,
                                          std::string_view normalizedPin, bool allowFirstContact) {
    if (!existingPin) {
        return allowFirstContact
                   ? Result<PeerTrustDecision>{PeerTrustDecision{.firstContactPinned = true}}
                   : Result<PeerTrustDecision>{
                         Error{ErrorCode::Unauthorized,
                               "p2p peer is unknown and first-contact trust is disabled"}};
    }
    return *existingPin == normalizedPin
               ? Result<PeerTrustDecision>{PeerTrustDecision{}}
               : Result<PeerTrustDecision>{
                     Error{ErrorCode::Unauthorized, "p2p peer certificate pin changed"}};
}

Result<PeerTrustDecision> InMemoryPeerTrustStore::verifyOrPin(std::string_view nodeId,
                                                              std::string_view spkiPin,
                                                              bool allowFirstContact) {
    if (nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "p2p trust node id is empty"};
    }
    auto normalized = normalizePeerSpkiPin(spkiPin);
    if (!normalized) {
        return normalized.error();
    }
    const auto& normalizedPin = normalized.value();
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = pins_.find(nodeId);
    const std::optional<std::string> existing =
        found == pins_.end() ? std::nullopt : std::optional<std::string>{found->second};
    auto decision = evaluatePeerPin(existing, normalizedPin, allowFirstContact);
    if (!decision) {
        return decision.error();
    }
    if (decision.value().firstContactPinned) {
        pins_.emplace(std::string(nodeId), normalizedPin);
    } else {
        decision.value().pinnedByOperator = operatorPinnedNodes_.contains(nodeId);
    }
    return decision;
}

Result<void> InMemoryPeerTrustStore::enrollOperatorPeer(std::string_view nodeId,
                                                        std::string_view spkiPin) {
    if (nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "p2p enrollment node id is empty"};
    }
    auto normalized = normalizePeerSpkiPin(spkiPin);
    if (!normalized) {
        return normalized.error();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = pins_.find(nodeId);
    if (found != pins_.end() && found->second != normalized.value()) {
        return Error{ErrorCode::Unauthorized, "P2P peer pin replacement requires explicit removal"};
    }
    pins_.insert_or_assign(std::string(nodeId), normalized.value());
    operatorPinnedNodes_.insert(std::string(nodeId));
    return {};
}

std::optional<std::string> InMemoryPeerTrustStore::pinnedPin(std::string_view nodeId) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto found = pins_.find(nodeId);
    return found == pins_.end() ? std::optional<std::string>{}
                                : std::optional<std::string>{found->second};
}

std::uint64_t PeerHandshakeResult::peerWatermark(std::string_view writerId) const {
    const auto found = peerSeen.find(std::string(writerId));
    return found == peerSeen.end() ? 0 : found->second;
}

Result<bool> requiresPeerWriterQuarantine(const memory_sync::ReplicationState& local,
                                          const PeerHandshakeResult& peer,
                                          const PeerPrefixResolver& resolveLocalPrefix) {
    if (peer.peerNodeId.empty()) {
        return Error{ErrorCode::ValidationError, "authenticated peer writer identity is empty"};
    }
    if (peer.peerQuarantinedWriters.contains(peer.peerNodeId)) {
        return true;
    }
    if (peer.peerPrefixVerified && !peer.peerPrefixMatches) {
        return true;
    }
    const auto localCounter = local.version.get(peer.peerNodeId);
    const auto peerCounter = peer.peerVersion.get(peer.peerNodeId);
    const auto peerCommitment = peer.peerCommitments.find(peer.peerNodeId);
    if (localCounter > peerCounter) {
        if (peerCounter == 0) {
            return false;
        }
        if (!resolveLocalPrefix) {
            return Error{ErrorCode::ValidationError,
                         "authenticated peer writer rolled back below the local prefix"};
        }
        if (peerCommitment == peer.peerCommitments.end() ||
            peerCommitment->second.counter != peerCounter ||
            !memory_sync::isSha256Digest(peerCommitment->second.digest)) {
            return Error{ErrorCode::ValidationError,
                         "authenticated peer frontier commitment is missing or invalid"};
        }
        auto localAtFrontier = resolveLocalPrefix(peerCounter);
        if (!localAtFrontier) {
            return localAtFrontier.error();
        }
        return localAtFrontier.value() != peerCommitment->second;
    }
    if (localCounter < peerCounter) {
        if (!peer.peerPrefixVerified || localCounter < peer.peerPrefixCounter) {
            return Error{ErrorCode::ValidationError,
                         "authenticated peer writer prefix was not verified"};
        }
        return false;
    }
    if (localCounter == 0) {
        return false;
    }
    const auto localCommitment = local.commitments.find(peer.peerNodeId);
    if (localCommitment == local.commitments.end() ||
        peerCommitment == peer.peerCommitments.end() ||
        localCommitment->second.counter != localCounter ||
        peerCommitment->second.counter != peerCounter ||
        !memory_sync::isSha256Digest(localCommitment->second.digest) ||
        !memory_sync::isSha256Digest(peerCommitment->second.digest)) {
        return Error{ErrorCode::ValidationError,
                     "equal-counter peer history commitment is missing or invalid"};
    }
    return localCommitment->second.digest != peerCommitment->second.digest;
}

Result<PeerHandshakeResult> detail::initiatePeerHandshake(FrameSource& frames,
                                                          const ChannelIdentity& identity,
                                                          const PeerHandshakeConfig& config,
                                                          IPeerTrustStore& trustStore) {
    return runSyncHandshake<HandshakeRole::Initiator>(frames, identity, config, trustStore,
                                                      nullptr);
}

Result<PeerHandshakeResult> detail::acceptPeerHandshakeWithHello(FrameSource& frames,
                                                                 const ChannelIdentity& identity,
                                                                 const PeerHandshakeConfig& config,
                                                                 IPeerTrustStore& trustStore,
                                                                 const nlohmann::json& helloJson) {
    return runSyncHandshake<HandshakeRole::Acceptor>(frames, identity, config, trustStore,
                                                     &helloJson);
}

Result<std::string>
detail::acceptQueryHandshakeWithHello(FrameSource& frames, const ChannelIdentity& identity,
                                      const PeerHandshakeConfig& config,
                                      IPeerTrustStore& trustStore, const nlohmann::json& helloJson,
                                      bool handlersConfigured, bool peerQuarantined) {
    const auto fail = [&](Error error) -> Result<std::string> {
        frames.close();
        return error;
    };
    const auto reject = [&](Error error) -> Result<std::string> {
        (void)writeJson(frames, encodeHello(config, "hello_ack", false, error.message, "query"),
                        config.timeout);
        return fail(std::move(error));
    };
    if (auto valid = validateLocalHandshake(identity, config); !valid) {
        return fail(valid.error());
    }
    auto hello = parseHello(helloJson, "hello");
    if (!hello) {
        return reject(hello.error());
    }
    if (hello.value().mode != "query") {
        return reject(Error{ErrorCode::ValidationError, "expected p2p query session mode"});
    }
    if (auto validPeer = validatePeerHello(hello.value(), config, identity.peerCertCn);
        !validPeer) {
        return reject(validPeer.error());
    }
    // Query sessions never permit TOFU first-contact or quarantined peers.
    auto trust = trustStore.verifyOrPin(hello.value().nodeId, identity.peerSpkiPin,
                                        /*allowFirstContact=*/false);
    if (!trust) {
        return reject(trust.error());
    }
    if (trust.value().firstContactPinned) {
        return reject(Error{ErrorCode::Unauthorized, "query sessions require a pinned peer"});
    }
    if (peerQuarantined) {
        return reject(Error{ErrorCode::Unauthorized, "peer writer is durably quarantined"});
    }
    if (!handlersConfigured) {
        return reject(Error{ErrorCode::NotSupported, "remote query handlers are not configured"});
    }
    if (auto written =
            writeJson(frames, encodeHello(config, "hello_ack", true, {}, "query"), config.timeout);
        !written) {
        return fail(written.error());
    }
    return hello.value().nodeId;
}

Result<PeerHandshakeResult> detail::acceptPeerHandshake(FrameSource& frames,
                                                        const ChannelIdentity& identity,
                                                        const PeerHandshakeConfig& config,
                                                        IPeerTrustStore& trustStore) {
    auto helloJsonValue = readJson(frames, config.timeout);
    if (!helloJsonValue) {
        frames.close();
        return helloJsonValue.error();
    }
    return acceptPeerHandshakeWithHello(frames, identity, config, trustStore,
                                        helloJsonValue.value());
}

Result<PeerHandshakeResult> initiatePeerHandshake(P2pConnection& connection,
                                                  const PeerHandshakeConfig& config,
                                                  IPeerTrustStore& trustStore) {
    detail::ConnectionFrameSource frames(connection);
    return detail::initiatePeerHandshake(frames, detail::channelIdentity(connection), config,
                                         trustStore);
}

Result<PeerHandshakeResult> acceptPeerHandshake(P2pConnection& connection,
                                                const PeerHandshakeConfig& config,
                                                IPeerTrustStore& trustStore) {
    detail::ConnectionFrameSource frames(connection);
    return detail::acceptPeerHandshake(frames, detail::channelIdentity(connection), config,
                                       trustStore);
}

// --- P2pQueryClient ---------------------------------------------------------------------------

P2pQueryClient::P2pQueryClient(P2pConnection connection, std::string peerNodeId,
                               std::chrono::milliseconds byeTimeout)
    : connection_(std::move(connection)), peerNodeId_(std::move(peerNodeId)),
      byeTimeout_(byeTimeout) {}

P2pQueryClient::~P2pQueryClient() {
    close();
}

void P2pQueryClient::close() noexcept {
    if (!connection_) {
        return;
    }
    try {
        detail::ConnectionFrameSource frames(*connection_);
        (void)writeQueryJson(frames, Json{{"type", "bye"}}, byeTimeout_);
    } catch (...) {
    }
    connection_->close();
    connection_.reset();
}

Result<P2pQueryClient> P2pQueryClient::connect(const P2pQueryClientOptions& options) {
    auto pinRes = computeSpkiPinFromPublicKeyPem(options.peerPublicKeyPem);
    if (!pinRes) {
        return pinRes.error();
    }
    auto identityRes =
        TlsIdentity::fromPrivateKeyPem(options.localNodeId, options.localPrivateKeyPem);
    if (!identityRes) {
        return identityRes.error();
    }
    const auto sessionTimeout = std::max(options.timeout, options.minSessionTimeout);
    auto connRes = p2pConnect(P2pClientOptions{
        .host = options.host,
        .port = options.port,
        .identity = std::move(identityRes.value()),
        .expectedPeerPin = pinRes.value(),
        .allowUnpinnedPeer = false,
        .connectTimeout = options.timeout,
        .handshakeTimeout = options.timeout,
        .sessionTimeout = sessionTimeout,
    });
    if (!connRes) {
        return connRes.error();
    }
    auto conn = std::move(connRes.value());
    detail::ConnectionFrameSource frames(conn);

    PeerHandshakeConfig helloCfg;
    helloCfg.nodeId = options.localNodeId;
    helloCfg.corpusId = options.corpusId;
    helloCfg.corpusEpoch = options.corpusEpoch;
    helloCfg.mode = "query";
    helloCfg.timeout = options.timeout;

    if (auto written = writeJson(frames, encodeHello(helloCfg), options.timeout); !written) {
        conn.close();
        return written.error();
    }
    auto ackRes = readJson(frames, options.timeout);
    if (!ackRes) {
        conn.close();
        return ackRes.error();
    }
    const auto& ack = ackRes.value();
    if (stringFieldView(ack, "type") != "hello_ack") {
        conn.close();
        return Error{ErrorCode::ValidationError, "unexpected P2P query handshake response"};
    }
    const auto acceptedIt = ack.find("accepted");
    if (acceptedIt == ack.end() || !acceptedIt->is_boolean()) {
        conn.close();
        return Error{ErrorCode::ValidationError, "P2P query handshake acceptance must be boolean"};
    }
    if (!acceptedIt->get<bool>()) {
        conn.close();
        std::string_view reason = "P2P query handshake rejected";
        if (const auto err = stringFieldView(ack, "error")) {
            reason = *err;
        } else if (const auto r = stringFieldView(ack, "reason")) {
            reason = *r;
        }
        const bool unsupported = reason.find("not configured") != std::string_view::npos ||
                                 reason.find("not supported") != std::string_view::npos;
        return Error{unsupported ? ErrorCode::NotSupported : ErrorCode::Unauthorized,
                     std::string(reason)};
    }
    if (stringFieldView(ack, "mode") != "query") {
        conn.close();
        return Error{ErrorCode::NotSupported, "peer does not support query mode"};
    }
    if (stringFieldView(ack, "node_id") != options.peerNodeId ||
        conn.peerCertCn() != options.peerNodeId) {
        conn.close();
        return Error{ErrorCode::Unauthorized, "P2P query peer identity mismatch"};
    }
    if (const auto protocol = ack.find("protocol"); protocol != ack.end()) {
        if (!protocol->is_number_unsigned() ||
            protocol->get<std::uint32_t>() != kP2pProtocolVersion) {
            conn.close();
            return Error{ErrorCode::NotSupported, "P2P query protocol version mismatch"};
        }
    }
    if (const auto schema = ack.find("schema_version"); schema != ack.end()) {
        if (!schema->is_number_unsigned() ||
            schema->get<std::uint32_t>() != kP2pEnvelopeSchemaVersion) {
            conn.close();
            return Error{ErrorCode::NotSupported, "P2P query schema version mismatch"};
        }
    }
    if (const auto corpus = ack.find("corpus_id"); corpus != ack.end()) {
        if (!corpus->is_string()) {
            conn.close();
            return Error{ErrorCode::ValidationError, "P2P query corpus id must be a string"};
        }
        if (corpus->get<std::string>() != options.corpusId) {
            conn.close();
            return Error{ErrorCode::Unauthorized, "P2P query corpus mismatch"};
        }
    }
    if (const auto epoch = ack.find("corpus_epoch"); epoch != ack.end()) {
        if (!epoch->is_number_unsigned()) {
            conn.close();
            return Error{ErrorCode::ValidationError, "P2P query corpus epoch must be unsigned"};
        }
        if (epoch->get<std::uint64_t>() != options.corpusEpoch) {
            conn.close();
            return Error{ErrorCode::Unauthorized, "P2P query corpus epoch mismatch"};
        }
    }
    const auto byeTimeout = std::min(options.timeout, std::chrono::milliseconds(500));
    return P2pQueryClient(std::move(conn), options.peerNodeId, byeTimeout);
}

Result<std::string> P2pQueryClient::remoteSearchJson(const P2pRemoteSearchRequest& request,
                                                     std::chrono::milliseconds timeout) {
    if (!connection_) {
        return Error{ErrorCode::InvalidState, "P2P query client is closed"};
    }
    detail::ConnectionFrameSource frames(*connection_);
    Json searchFrame{
        {"type", "remote_search"},
        {"query", request.query},
        {"limit", request.limit},
        {"tags", request.tags},
        {"search_type", request.searchType},
    };
    if (auto written = writeQueryJson(frames, searchFrame, timeout); !written) {
        close();
        return written.error();
    }
    auto respRes = readQueryJson(frames, timeout);
    if (!respRes) {
        close();
        return respRes.error();
    }
    auto resp = std::move(respRes.value());
    if (stringFieldView(resp, "type") != "remote_search_result") {
        return Error{ErrorCode::ValidationError, "unexpected remote_search response type"};
    }
    const auto okIt = resp.find("ok");
    if (okIt == resp.end() || !okIt->is_boolean()) {
        return Error{ErrorCode::ValidationError, "remote_search ok must be boolean"};
    }
    if (!okIt->get<bool>()) {
        std::string_view error = "remote search failed";
        if (const auto errIt = resp.find("error"); errIt != resp.end()) {
            if (!errIt->is_string()) {
                return Error{ErrorCode::ValidationError, "remote_search error must be a string"};
            }
            error = errIt->get_ref<const std::string&>();
        }
        return Error{classifyRemoteQueryError(error, ErrorCode::InternalError), std::string(error)};
    }
    if (!resp.contains("results") || !resp["results"].is_array()) {
        return Error{ErrorCode::ValidationError, "remote_search response missing results array"};
    }
    resp["peerNodeId"] = peerNodeId_;
    return resp.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

Result<P2pRemoteFetchResult> P2pQueryClient::remoteFetch(const P2pRemoteFetchRequest& request,
                                                         std::chrono::milliseconds timeout) {
    if (!connection_) {
        return Error{ErrorCode::InvalidState, "P2P query client is closed"};
    }
    detail::ConnectionFrameSource frames(*connection_);
    Json fetchFrame{
        {"type", "remote_fetch"},
        {"hash", request.hash},
        {"max_bytes", request.maxBytes},
    };
    if (auto written = writeQueryJson(frames, fetchFrame, timeout); !written) {
        close();
        return written.error();
    }
    auto metaRes = readQueryJson(frames, timeout);
    if (!metaRes) {
        close();
        return metaRes.error();
    }
    const auto& meta = metaRes.value();
    if (stringFieldView(meta, "type") != "remote_fetch_meta") {
        close();
        return Error{ErrorCode::ValidationError, "unexpected remote_fetch response type"};
    }
    const auto okIt = meta.find("ok");
    if (okIt == meta.end() || !okIt->is_boolean()) {
        close();
        return Error{ErrorCode::ValidationError, "remote_fetch ok must be boolean"};
    }
    if (!okIt->get<bool>()) {
        std::string_view error = "remote fetch failed";
        if (const auto errIt = meta.find("error"); errIt != meta.end()) {
            if (!errIt->is_string()) {
                close();
                return Error{ErrorCode::ValidationError, "remote_fetch error must be a string"};
            }
            error = errIt->get_ref<const std::string&>();
        }
        return Error{classifyRemoteQueryError(error, ErrorCode::NotFound), std::string(error)};
    }
    const std::size_t frameCap = std::min<std::size_t>(request.maxBytes, kP2pMaxValuePayloadBytes);
    auto payloadRes = connection_->readFrame(timeout, frameCap);
    if (!payloadRes) {
        close();
        return payloadRes.error();
    }
    auto payload = std::move(payloadRes.value());
    if (payload.size() > request.maxBytes) {
        return Error{ErrorCode::InvalidData, "remote fetch payload exceeded max_bytes"};
    }
    const std::string computedHash =
        yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(payload));
    if (computedHash != request.hash) {
        return Error{ErrorCode::InvalidData, "remote fetch SHA-256 digest mismatch"};
    }
    return P2pRemoteFetchResult{
        .metadataJson = meta.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace),
        .payload = std::move(payload),
    };
}

} // namespace yams::daemon::p2p
