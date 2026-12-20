// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/common/transparent_hash.h>
#include <yams/core/types.h>
#include <yams/daemon/p2p/p2p_transport.h>
#include <yams/memory_sync/memory_sync.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>

namespace yams::daemon::p2p {

inline constexpr std::uint32_t kP2pProtocolVersion = 4;
inline constexpr std::uint32_t kP2pEnvelopeSchemaVersion =
    memory_sync::kAuthenticatedMemoryIndexSchemaVersion;
inline constexpr std::size_t kMaxP2pReplicationWriters = 256;
inline constexpr std::size_t kMaxP2pIdentityBytes = 256;
inline constexpr std::size_t kMaxP2pWriterAdvance = 1024;
inline constexpr std::size_t kMaxP2pWriterWindowBytes = std::size_t{64} * 1024 * 1024;
inline constexpr std::size_t kMaxP2pQueryOpsPerSession = 16;
inline constexpr std::size_t kMaxP2pQuerySessionBytes = std::size_t{32} * 1024 * 1024;
inline constexpr std::size_t kMaxP2pQueryResultBytes = std::size_t{400} * 1024;
inline constexpr std::size_t kMaxP2pRemoteSearchQueryBytes = 1024;
inline constexpr std::size_t kMaxP2pRemoteSearchLimit = 50;
inline constexpr std::size_t kMaxP2pRemoteSearchTags = 32;

[[nodiscard]] inline bool isValidP2pSessionMode(std::string_view mode) noexcept {
    return mode == "sync" || mode == "query";
}

/// Deadline and cancellation state propagated into read-only remote query handlers.
struct P2pQueryContext {
    std::chrono::steady_clock::time_point deadline{};
    std::shared_ptr<const std::atomic<bool>> cancellationSignal{};
    std::function<bool()> isCancelled{};

    [[nodiscard]] bool cancelled() const noexcept {
        if (cancellationSignal && cancellationSignal->load(std::memory_order_acquire)) {
            return true;
        }
        if (isCancelled) {
            try {
                if (isCancelled()) {
                    return true;
                }
            } catch (...) {
                return true;
            }
        }
        return deadline != std::chrono::steady_clock::time_point{} &&
               std::chrono::steady_clock::now() >= deadline;
    }
};

struct PeerTrustDecision {
    bool firstContactPinned{false};
    bool pinnedByOperator{false};
};

/// Validate and lowercase a SHA-256 SPKI pin for stable storage/comparison.
Result<std::string> normalizePeerSpkiPin(std::string_view spkiPin);
/// Shared trust decision for in-memory and persistent stores.
Result<PeerTrustDecision> evaluatePeerPin(const std::optional<std::string>& existingPin,
                                          std::string_view normalizedPin, bool allowFirstContact);

/// Trust-store seam. #43 uses InMemoryPeerTrustStore; #45 supplies persistent
/// daemon metadata storage without changing handshake semantics.
class IPeerTrustStore {
public:
    virtual ~IPeerTrustStore() = default;

    /// Verify `nodeId -> spkiPin`; pin unknown peers only when `allowFirstContact`
    /// is explicit. Existing-node pin mismatch always fails closed.
    virtual Result<PeerTrustDecision> verifyOrPin(std::string_view nodeId, std::string_view spkiPin,
                                                  bool allowFirstContact) = 0;
    [[nodiscard]] virtual std::optional<std::string> pinnedPin(std::string_view nodeId) const = 0;
};

class InMemoryPeerTrustStore final : public IPeerTrustStore {
public:
    Result<PeerTrustDecision> verifyOrPin(std::string_view nodeId, std::string_view spkiPin,
                                          bool allowFirstContact) override;
    /// Test/in-process equivalent of explicit operator enrollment.
    Result<void> enrollOperatorPeer(std::string_view nodeId, std::string_view spkiPin);
    [[nodiscard]] std::optional<std::string> pinnedPin(std::string_view nodeId) const override;

private:
    mutable std::mutex mutex_;
    yams::common::StringHashMap<std::string> pins_;
    yams::common::StringHashSet operatorPinnedNodes_;
};

struct PeerHandshakeConfig {
    std::string nodeId;
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    memory_sync::VersionVector localVersion;
    // pi-lens-ignore: no-bit-fields
    std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment>
        localCommitments{}; // NOLINT
    std::set<memory_sync::NodeId> localQuarantinedWriters{};
    std::function<Result<memory_sync::WriterHistoryCommitment>(std::uint64_t)>
        resolveLocalCommitment{};
    std::function<Result<memory_sync::WriterHistoryCommitment>(std::uint64_t, std::size_t,
                                                               std::size_t)>
        resolveLocalWindow{};
    /// Negotiated caps for one handshake-frozen local-writer delta window.
    std::size_t maxWriterAdvance{kMaxP2pWriterAdvance};
    std::size_t maxWriterWindowBytes{kMaxP2pWriterWindowBytes};
    bool allowFirstContact{false};
    std::string mode{"sync"};
    std::chrono::milliseconds timeout{std::chrono::seconds(5)};
};

struct PeerHandshakeResult {
    std::string peerNodeId;
    std::string peerSpkiPin;
    memory_sync::VersionVector localVersion;
    memory_sync::VersionVector peerVersion;
    // pi-lens-ignore: no-bit-fields
    std::map<memory_sync::NodeId, std::uint64_t> peerSeen; // NOLINT(no-bit-fields)
    // pi-lens-ignore: no-bit-fields
    std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment> peerCommitments; // NOLINT
    std::set<memory_sync::NodeId> peerQuarantinedWriters;
    std::uint64_t peerPrefixCounter{0};
    bool peerPrefixVerified{false};
    bool peerPrefixMatches{false};
    bool firstContactPinned{false};
    bool pinnedByOperator{false};

    [[nodiscard]] std::uint64_t peerWatermark(std::string_view writerId) const;
};

/// Resolves the local durable commitment of the authenticated peer writer at a counter.
using PeerPrefixResolver =
    std::function<Result<memory_sync::WriterHistoryCommitment>(std::uint64_t counter)>;

/// Decide whether the TLS-authenticated peer writer's history contradicts local history.
/// `true` is evidence for durable quarantine; an Error means the comparison is not possible
/// now (a transient state) and the session should abort without quarantine. `local` is live
/// state, so another session with the same peer may have advanced it past the handshake:
/// a local prefix between the verified proof and the frozen frontier is still consistent,
/// and one beyond the frontier is compared at the frontier through `resolveLocalPrefix`.
/// Missing or malformed equal-counter commitments fail closed.
Result<bool> requiresPeerWriterQuarantine(const memory_sync::ReplicationState& local,
                                          const PeerHandshakeResult& peer,
                                          const PeerPrefixResolver& resolveLocalPrefix = {});

/// Client role: hello -> hello_ack -> state -> peer state.
Result<PeerHandshakeResult> initiatePeerHandshake(P2pConnection& connection,
                                                  const PeerHandshakeConfig& config,
                                                  IPeerTrustStore& trustStore);

/// Server role: receive hello -> hello_ack -> receive state -> state.
Result<PeerHandshakeResult> acceptPeerHandshake(P2pConnection& connection,
                                                const PeerHandshakeConfig& config,
                                                IPeerTrustStore& trustStore);

} // namespace yams::daemon::p2p
