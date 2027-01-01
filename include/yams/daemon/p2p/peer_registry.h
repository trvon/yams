// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/thread_annotations.h>
#include <yams/daemon/p2p/p2p_protocol.h>
#include <yams/metadata/database.h>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace yams::daemon::p2p {

struct PeerRegistryRecord {
    std::string nodeId;
    std::string spkiPin;
    std::string publicKeyPem;
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    memory_sync::VersionVector lastSeenVersion;
    std::int64_t lastConnectedMs{0};
    std::string endpoint;
    bool remembered{false};
    bool pinnedByOperator{false};
};

/// SQLite-backed peer trust + resume registry stored in the daemon metadata DB.
/// One dedicated connection is serialized by mutex; statements are per-call RAII
/// objects, so bind/step/reset state is never shared across threads.
class PeerRegistry final : public IPeerTrustStore {
public:
    static Result<std::unique_ptr<PeerRegistry>> open(const std::filesystem::path& databasePath,
                                                      std::size_t maxPeers = 1024);
    ~PeerRegistry() override;

    PeerRegistry(const PeerRegistry&) = delete;
    PeerRegistry& operator=(const PeerRegistry&) = delete;

    Result<PeerTrustDecision> verifyOrPin(std::string_view nodeId, std::string_view spkiPin,
                                          bool allowFirstContact) override;
    /// Persist an operator-approved node/SPKI binding before any network exchange.
    Result<void> enrollOperatorPeer(std::string_view nodeId, std::string_view spkiPin);
    [[nodiscard]] std::optional<std::string> pinnedPin(std::string_view nodeId) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto pin = findPinLocked(nodeId);
        return pin ? pin.value() : std::optional<std::string>{};
    }

    Result<void> updatePeerState(std::string_view nodeId, std::string_view corpusId,
                                 std::uint64_t corpusEpoch,
                                 const memory_sync::VersionVector& lastSeenVersion,
                                 std::int64_t lastConnectedMs, std::string_view endpoint = {},
                                 bool remembered = false);
    /// Atomically update peer sync state for an inbound session without modifying
    /// persisted `endpoint` or `remembered` fields.
    Result<void> updateInboundPeerState(std::string_view nodeId, std::string_view corpusId,
                                        std::uint64_t corpusEpoch,
                                        const memory_sync::VersionVector& lastSeenVersion,
                                        std::int64_t lastConnectedMs);
    /// Persist the peer's TLS-verified Ed25519 public key PEM so record-level
    /// writer verification survives daemon restarts without static writers.json.
    Result<void> updatePeerPublicKey(std::string_view nodeId, std::string_view publicKeyPem);
    Result<std::vector<PeerRegistryRecord>> listPeers() const;
    Result<void> removePeer(std::string_view nodeId);

private:
    PeerRegistry(std::unique_ptr<metadata::Database> database, std::size_t maxPeers);
    Result<void> initializeSchema();
    Result<std::optional<std::string>> findPinLocked(std::string_view nodeId) const
        YAMS_REQUIRES(mutex_);
    Result<bool> operatorPinnedLocked(std::string_view nodeId) const YAMS_REQUIRES(mutex_);
    Result<std::size_t> peerCountLocked() const YAMS_REQUIRES(mutex_);

    mutable std::mutex mutex_;
    std::unique_ptr<metadata::Database> database_ YAMS_GUARDED_BY(mutex_);
    std::size_t maxPeers_{1024};
};

} // namespace yams::daemon::p2p
