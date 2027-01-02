// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/types.h>
#include <yams/daemon/p2p/p2p_admission.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace yams::daemon::p2p {

/// Configuration for a standalone, daemon-free client-only P2P sync host.
/// Intended for embedded and mobile stores that perform one-shot outbound sync
/// against a paired hub without instantiating ServiceManager or ResourceGovernor.
struct EmbeddedSyncClientOptions {
    std::string nodeId;
    std::string corpusId;
    std::uint64_t corpusEpoch{1};
    std::string privateKeyPem;
    std::filesystem::path databasePath;
    /// Local filesystem directory for the direct op-store backend (used when `backend` is null).
    std::filesystem::path storagePath;
    /// Optional custom storage backend; takes precedence over `storagePath` when non-null.
    std::unique_ptr<storage::IStorageBackend> backend;
    std::shared_ptr<const memory_sync::WriterAuthenticator> writerAuth;
    /// Optional runtime trust store for verifying incoming peer deltas against enrolled Ed25519
    /// public keys using each record's signingKeyId instead of a hardcoded "<nodeId>-v1" keyId.
    std::shared_ptr<memory_sync::RuntimeTrustStore> runtimeTrust;
    memory_sync::SyncRole localRole{memory_sync::SyncRole::Writer};
    std::string controlScope;
    memory_sync::MemorySyncLimits syncLimits{};
    bool allowFirstContact{false};
    bool onDeviceOnly{false};
    std::size_t maxPeers{1024};
    std::chrono::milliseconds timeout{std::chrono::seconds(10)};
    std::chrono::milliseconds sessionTimeout{std::chrono::minutes(5)};
    std::chrono::milliseconds progressIdleTimeout{std::chrono::seconds(30)};
    /// Optional admission callback checked before remote/outbound sync work.
    /// Unset defaults to allow-all.
    P2pAdmissionCallback canAdmitWork{};
    /// Optional cancellation callback checked before opening outbound sockets.
    std::function<bool()> isCancelled{};
};

/// Thin, daemon-free client-only sync host wrapping MemorySyncService (owning
/// MemorySyncLoop) and a ClientOnly P2pManager. Never binds a listening socket.
class EmbeddedSyncClient {
public:
    static Result<std::unique_ptr<EmbeddedSyncClient>> create(EmbeddedSyncClientOptions options);
    ~EmbeddedSyncClient();

    EmbeddedSyncClient(const EmbeddedSyncClient&) = delete;
    EmbeddedSyncClient& operator=(const EmbeddedSyncClient&) = delete;

    [[nodiscard]] bool isListening() const noexcept;
    [[nodiscard]] std::uint16_t boundPort() const noexcept;
    [[nodiscard]] bool onDeviceOnly() const noexcept;
    void setOnDeviceOnly(bool enabled) noexcept;

    [[nodiscard]] memory_sync::MemorySyncService& syncService() noexcept;
    [[nodiscard]] const memory_sync::MemorySyncService& syncService() const noexcept;
    [[nodiscard]] P2pManager& p2pManager() noexcept;
    [[nodiscard]] const P2pManager& p2pManager() const noexcept;

    Result<void> publish(std::string_view logicalKey, std::span<const std::byte> content);
    Result<std::vector<std::byte>> readCommitted(std::string_view logicalKey);

    Result<void> enrollPeer(std::string_view nodeId, std::string_view spkiPin);
    Result<void> forgetPeer(std::string_view nodeId);
    Result<P2pLocalIdentity> localIdentity() const;
    Result<std::vector<PeerRegistryRecord>> peers() const;

    /// Run one bounded outbound sync session against `connectionString`.
    /// Enforces onDeviceOnly, cancellation, and admission callbacks before opening any socket.
    Result<P2pSyncResult> syncWithPeerOnce(std::string_view connectionString);

    /// Run one bounded outbound sync pass across all remembered peers.
    /// Enforces onDeviceOnly, cancellation, and admission callbacks before opening any socket.
    Result<std::vector<P2pSyncResult>> syncAllPeersOnce();

    [[nodiscard]] P2pOutboundStats outboundStats() const;

private:
    EmbeddedSyncClient(std::unique_ptr<memory_sync::MemorySyncService> syncService,
                       std::unique_ptr<P2pManager> p2pManager);

    std::unique_ptr<memory_sync::MemorySyncService> syncService_;
    std::unique_ptr<P2pManager> p2pManager_;
};

} // namespace yams::daemon::p2p
