// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/p2p/embedded_sync_client.h>

#include <yams/memory_sync/memory_sync_config.h>

#include <utility>

namespace yams::daemon::p2p {

Result<std::unique_ptr<EmbeddedSyncClient>>
EmbeddedSyncClient::create(EmbeddedSyncClientOptions options) {
    if (options.nodeId.empty() || !memory_sync::isCanonicalCorpusId(options.corpusId) ||
        options.corpusEpoch == 0 || options.privateKeyPem.empty() || options.databasePath.empty() ||
        !options.writerAuth || !options.writerAuth->required()) {
        return Error{ErrorCode::InvalidArgument, "invalid embedded sync client configuration"};
    }
    if (!options.backend && options.storagePath.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "embedded sync client requires either a storage backend or storagePath"};
    }

    std::unique_ptr<storage::IStorageBackend> backend = std::move(options.backend);
    if (!backend) {
        storage::BackendConfig backendConfig;
        backendConfig.type = "filesystem";
        backendConfig.localPath = options.storagePath;
        auto fsBackend = std::make_unique<storage::FilesystemBackend>();
        if (auto init = fsBackend->initialize(backendConfig); !init) {
            return init.error();
        }
        backend = std::move(fsBackend);
    }

    std::string controlScope = std::move(options.controlScope);
    if (controlScope.empty()) {
        controlScope = options.corpusId + ":" + std::to_string(options.corpusEpoch);
    }

    memory_sync::MemorySyncConfig syncConfig(
        options.nodeId, 5000, options.corpusId, options.corpusEpoch, options.syncLimits, false,
        std::move(options.writerAuth), std::move(controlScope));
    syncConfig.exclusiveBackend = true;

    auto syncService = std::make_unique<memory_sync::MemorySyncService>(
        std::move(backend), std::move(syncConfig), options.canAdmitWork, false);

    if (options.runtimeTrust) {
        syncService->setRuntimeTrust(std::move(options.runtimeTrust), options.localRole);
    } else if (auto restored =
                   restorePeerWriterKeys(options.databasePath, options.maxPeers, *syncService);
               !restored) {
        return restored.error();
    }

    if (auto recovered = syncService->syncFully(); !recovered) {
        return Error{recovered.error().code,
                     "embedded sync client local op-store recovery failed: " +
                         recovered.error().message};
    }
    if (syncService->legacyUnauthenticatedHistoryObserved()) {
        return Error{ErrorCode::InvalidState,
                     "embedded sync client op-store contains unsigned legacy history"};
    }

    P2pManagerOptions managerOptions{
        .nodeId = std::move(options.nodeId),
        .corpusId = std::move(options.corpusId),
        .corpusEpoch = options.corpusEpoch,
        .privateKeyPem = std::move(options.privateKeyPem),
        .databasePath = std::move(options.databasePath),
        .listenHost = "127.0.0.1",
        .listenPort = 0,
        .allowFirstContact = options.allowFirstContact,
        .maxPeers = options.maxPeers,
        .reconnectInterval = std::chrono::seconds(60),
        .timeout = options.timeout,
        .sessionTimeout = options.sessionTimeout,
        .progressIdleTimeout = std::min(options.progressIdleTimeout, options.sessionTimeout),
        .roleMode = P2pRoleMode::ClientOnly,
        .clientOnly = true,
        .onDeviceOnly = options.onDeviceOnly,
        .canAdmitWork = std::move(options.canAdmitWork),
        .isCancelled = std::move(options.isCancelled),
    };

    auto manager = P2pManager::create(std::move(managerOptions), *syncService);
    if (!manager) {
        return manager.error();
    }

    return std::unique_ptr<EmbeddedSyncClient>{
        new EmbeddedSyncClient(std::move(syncService), std::move(manager.value()))};
}

EmbeddedSyncClient::EmbeddedSyncClient(std::unique_ptr<memory_sync::MemorySyncService> syncService,
                                       std::unique_ptr<P2pManager> p2pManager)
    : syncService_(std::move(syncService)), p2pManager_(std::move(p2pManager)) {}

EmbeddedSyncClient::~EmbeddedSyncClient() {
    if (p2pManager_) {
        p2pManager_->stop();
    }
    if (syncService_) {
        syncService_->stop();
    }
}

bool EmbeddedSyncClient::isListening() const noexcept {
    return p2pManager_ && p2pManager_->isListening();
}

std::uint16_t EmbeddedSyncClient::boundPort() const noexcept {
    return p2pManager_ ? p2pManager_->boundPort() : 0;
}

bool EmbeddedSyncClient::onDeviceOnly() const noexcept {
    return p2pManager_ && p2pManager_->onDeviceOnly();
}

void EmbeddedSyncClient::setOnDeviceOnly(bool enabled) noexcept {
    if (p2pManager_) {
        p2pManager_->setOnDeviceOnly(enabled);
    }
}

memory_sync::MemorySyncService& EmbeddedSyncClient::syncService() noexcept {
    return *syncService_;
}

const memory_sync::MemorySyncService& EmbeddedSyncClient::syncService() const noexcept {
    return *syncService_;
}

P2pManager& EmbeddedSyncClient::p2pManager() noexcept {
    return *p2pManager_;
}

const P2pManager& EmbeddedSyncClient::p2pManager() const noexcept {
    return *p2pManager_;
}

Result<void> EmbeddedSyncClient::publish(std::string_view logicalKey,
                                         std::span<const std::byte> content) {
    return syncService_->publish(logicalKey, content);
}

Result<std::vector<std::byte>> EmbeddedSyncClient::readCommitted(std::string_view logicalKey) {
    return syncService_->readCommitted(logicalKey);
}

Result<void> EmbeddedSyncClient::enrollPeer(std::string_view nodeId, std::string_view spkiPin) {
    return p2pManager_->enrollPeer(nodeId, spkiPin);
}

Result<void> EmbeddedSyncClient::forgetPeer(std::string_view nodeId) {
    return p2pManager_->forget(nodeId);
}

Result<P2pLocalIdentity> EmbeddedSyncClient::localIdentity() const {
    return p2pManager_->localIdentity();
}

Result<std::vector<PeerRegistryRecord>> EmbeddedSyncClient::peers() const {
    return p2pManager_->peers();
}

Result<P2pSyncResult> EmbeddedSyncClient::syncWithPeerOnce(std::string_view connectionString) {
    return p2pManager_->syncWithPeerOnce(connectionString);
}

Result<std::vector<P2pSyncResult>> EmbeddedSyncClient::syncAllPeersOnce() {
    return p2pManager_->syncAllPeersOnce();
}

P2pOutboundStats EmbeddedSyncClient::outboundStats() const {
    return p2pManager_->outboundStats();
}

} // namespace yams::daemon::p2p
