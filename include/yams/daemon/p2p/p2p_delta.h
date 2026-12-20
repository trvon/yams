// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/daemon/p2p/p2p_protocol.h>
#include <yams/memory_sync/memory_sync_service.h>

#include <chrono>
#include <cstddef>

namespace yams::daemon::p2p {

struct DeltaExchangeOptions {
    std::size_t maxDeltasPerBatch{128};
    std::size_t maxBatches{4096};
    std::size_t maxDeltasPerSession{1024};
    std::size_t maxWireBytesPerSession{std::size_t{64} * 1024 * 1024};
    std::size_t maxSnapshotRecords{1024};
    std::size_t maxSnapshotWireBytes{std::size_t{64} * 1024 * 1024};
    std::chrono::milliseconds timeout{std::chrono::seconds(10)};
    /// Opt-in multi-writer relay mode. When false (default), direct delta exchange
    /// exports only the local writer and rejects third-party origins whose
    /// `record.origin != handshake.peerNodeId`. When true, hubs may relay verified
    /// third-party signed deltas whose original writer signatures pass
    /// `WriterAuthenticator` and trust-manifest checks.
    bool allowThirdPartyForwarding{false};
};

struct DeltaExchangeStats {
    std::size_t batchesSent{0};
    std::size_t batchesReceived{0};
    std::size_t deltasSent{0};
    std::size_t deltasReceived{0};
    std::size_t merged{0};
    std::size_t replayed{0};
    std::size_t quarantined{0};
    std::size_t peerQuarantined{0};
    std::size_t snapshotsSent{0};
    std::size_t snapshotsReceived{0};
};

/// Client role: send one bounded local delta window, then receive one peer window.
Result<DeltaExchangeStats> initiateDeltaExchange(P2pConnection& connection,
                                                 memory_sync::MemorySyncService& service,
                                                 const PeerHandshakeResult& handshake,
                                                 const DeltaExchangeOptions& options = {});

/// Server role: receive one bounded client window, then send one local window.
Result<DeltaExchangeStats> acceptDeltaExchange(P2pConnection& connection,
                                               memory_sync::MemorySyncService& service,
                                               const PeerHandshakeResult& handshake,
                                               const DeltaExchangeOptions& options = {});

} // namespace yams::daemon::p2p
