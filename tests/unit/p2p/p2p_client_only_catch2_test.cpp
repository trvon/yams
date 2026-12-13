// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/p2p/embedded_sync_client.h>
#include <yams/daemon/p2p/p2p_admission.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

using yams::ErrorCode;
using yams::daemon::p2p::EmbeddedSyncClient;
using yams::daemon::p2p::EmbeddedSyncClientOptions;
using yams::daemon::p2p::P2pManager;
using yams::daemon::p2p::P2pManagerOptions;
using yams::daemon::p2p::P2pRoleMode;
using yams::memory_sync::MemorySyncConfig;
using yams::memory_sync::MemorySyncService;

namespace {

struct ScopedTempDir {
    std::filesystem::path path;

    explicit ScopedTempDir(std::string_view prefix) {
        std::random_device rd;
        const auto suffix =
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" +
            std::to_string(rd());
        path = std::filesystem::temp_directory_path() / (std::string(prefix) + "-" + suffix);
        std::filesystem::create_directories(path);
    }

    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }

    ScopedTempDir(const ScopedTempDir&) = delete;
    ScopedTempDir& operator=(const ScopedTempDir&) = delete;
};

std::vector<std::byte> asBytes(std::string_view text) {
    std::vector<std::byte> out;
    out.reserve(text.size());
    for (char ch : text) {
        out.push_back(static_cast<std::byte>(static_cast<unsigned char>(ch)));
    }
    return out;
}

std::string asString(std::span<const std::byte> bytes) {
    std::string out;
    out.reserve(bytes.size());
    for (std::byte b : bytes) {
        out.push_back(static_cast<char>(std::to_integer<unsigned char>(b)));
    }
    return out;
}

struct TestKeys {
    yams::memory_sync::WriterKeyPair client;
    yams::memory_sync::WriterKeyPair hub;
};

const TestKeys& testKeys() {
    static const TestKeys keys = [] {
        auto gen = [] {
            auto res = yams::memory_sync::generateWriterKeyPair();
            if (!res) {
                throw std::runtime_error(res.error().message);
            }
            return res.value();
        };
        return TestKeys{gen(), gen()};
    }();
    return keys;
}

std::shared_ptr<const yams::memory_sync::WriterAuthenticator>
makeAuthenticator(const std::string& localWriterId, const std::string& corpusId,
                  std::uint64_t corpusEpoch) {
    const auto& keys = testKeys();
    const auto& selfKey = (localWriterId == "hub-node") ? keys.hub : keys.client;

    yams::memory_sync::WriterAuthConfig cfg;
    cfg.required = true;
    cfg.localWriterId = localWriterId;
    cfg.localKeyId = localWriterId + "-v1";
    cfg.localPrivateKeyPem = selfKey.privateKeyPem;
    cfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{"client-node", "client-node-v1",
                                                                  keys.client.publicKeyPem, false});
    cfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{"hub-node", "hub-node-v1",
                                                                  keys.hub.publicKeyPem, false});

    auto auth =
        yams::memory_sync::WriterAuthenticator::create(std::move(cfg), corpusId, corpusEpoch);
    if (!auth) {
        throw std::runtime_error(auth.error().message);
    }
    return auth.value();
}

std::unique_ptr<yams::storage::FilesystemBackend> makeBackend(const std::filesystem::path& path) {
    std::filesystem::create_directories(path);
    yams::storage::BackendConfig cfg;
    cfg.type = "filesystem";
    cfg.localPath = path;
    auto backend = std::make_unique<yams::storage::FilesystemBackend>();
    REQUIRE(backend->initialize(cfg).has_value());
    return backend;
}

struct TestHub {
    std::unique_ptr<MemorySyncService> service;
    std::unique_ptr<P2pManager> manager;
    std::string endpoint;

    TestHub(std::unique_ptr<MemorySyncService> s, std::unique_ptr<P2pManager> m, std::string ep)
        : service(std::move(s)), manager(std::move(m)), endpoint(std::move(ep)) {}

    static TestHub create(const std::filesystem::path& root, const std::string& corpusId,
                          std::uint64_t corpusEpoch) {
        MemorySyncConfig syncCfg("hub-node", 5000, corpusId, corpusEpoch, {}, false,
                                 makeAuthenticator("hub-node", corpusId, corpusEpoch),
                                 "p2p-client-only-test-scope");
        syncCfg.exclusiveBackend = true;
        auto service = std::make_unique<MemorySyncService>(makeBackend(root / "hub-store"),
                                                           std::move(syncCfg));
        REQUIRE(service->syncFully().has_value());

        auto manager =
            P2pManager::create(P2pManagerOptions{.nodeId = "hub-node",
                                                 .corpusId = corpusId,
                                                 .corpusEpoch = corpusEpoch,
                                                 .privateKeyPem = testKeys().hub.privateKeyPem,
                                                 .databasePath = root / "hub.db",
                                                 .listenHost = "127.0.0.1",
                                                 .listenPort = 0,
                                                 .allowFirstContact = true,
                                                 .maxPeers = 8,
                                                 .reconnectInterval = std::chrono::seconds(60),
                                                 .timeout = std::chrono::seconds(5),
                                                 .sessionTimeout = std::chrono::seconds(15),
                                                 .roleMode = P2pRoleMode::Hub},
                               *service);
        REQUIRE(manager.has_value());
        REQUIRE(manager.value()->start().has_value());
        REQUIRE(manager.value()->isListening());
        REQUIRE(manager.value()->boundPort() != 0);

        auto id = manager.value()->localIdentity();
        REQUIRE(id.has_value());
        std::string endpoint = "yams://127.0.0.1:" + std::to_string(manager.value()->boundPort()) +
                               "?pin=" + id.value().spkiPin;
        return TestHub{std::move(service), std::move(manager.value()), std::move(endpoint)};
    }

    ~TestHub() {
        if (manager) {
            manager->stop();
        }
        if (service) {
            service->stop();
        }
    }

    TestHub(TestHub&&) noexcept = default;
    TestHub& operator=(TestHub&&) noexcept = default;
    TestHub(const TestHub&) = delete;
    TestHub& operator=(const TestHub&) = delete;
};

} // namespace

TEST_CASE("P2pManager ClientOnly mode never binds a listening socket", "[p2p][client-only]") {
    ScopedTempDir tmp("yams-p2p-client-only-nolisten");
    const std::string corpusId = "client-only-corpus";
    constexpr std::uint64_t corpusEpoch = 1;

    MemorySyncConfig syncCfg("client-node", 5000, corpusId, corpusEpoch, {}, false,
                             makeAuthenticator("client-node", corpusId, corpusEpoch),
                             "p2p-client-only-test-scope");
    syncCfg.exclusiveBackend = true;
    MemorySyncService service(makeBackend(tmp.path / "client-store"), std::move(syncCfg));
    REQUIRE(service.syncFully().has_value());

    // Even with a non-zero listenPort configured, ClientOnly must ignore it and never bind.
    auto manager =
        P2pManager::create(P2pManagerOptions{.nodeId = "client-node",
                                             .corpusId = corpusId,
                                             .corpusEpoch = corpusEpoch,
                                             .privateKeyPem = testKeys().client.privateKeyPem,
                                             .databasePath = tmp.path / "client.db",
                                             .listenHost = "127.0.0.1",
                                             .listenPort = 19876,
                                             .allowFirstContact = false,
                                             .maxPeers = 8,
                                             .reconnectInterval = std::chrono::seconds(60),
                                             .timeout = std::chrono::seconds(5),
                                             .sessionTimeout = std::chrono::seconds(15),
                                             .clientOnly = true},
                           service);
    REQUIRE(manager.has_value());
    CHECK(manager.value()->roleMode() == P2pRoleMode::ClientOnly);
    CHECK_FALSE(manager.value()->isListening());
    CHECK(manager.value()->boundPort() == 0);

    REQUIRE(manager.value()->start().has_value());
    CHECK(manager.value()->started());
    CHECK_FALSE(manager.value()->isListening());
    CHECK(manager.value()->boundPort() == 0);

    manager.value()->stop();
    CHECK_FALSE(manager.value()->started());
    CHECK_FALSE(manager.value()->isListening());
    CHECK(manager.value()->boundPort() == 0);
}

TEST_CASE("P2pAdmissionCallback and cancellation gate outbound sync without ResourceGovernor",
          "[p2p][client-only][admission]") {
    ScopedTempDir tmp("yams-p2p-client-only-admission");
    const std::string corpusId = "admission-corpus";
    constexpr std::uint64_t corpusEpoch = 1;

    auto hub = TestHub::create(tmp.path, corpusId, corpusEpoch);
    REQUIRE(hub.service->publish("doc/from-hub", asBytes("hub-payload")).has_value());

    std::atomic<bool> admit{false};
    std::atomic<bool> cancelled{false};
    std::atomic<int> admitCalls{0};

    MemorySyncConfig syncCfg("client-node", 5000, corpusId, corpusEpoch, {}, false,
                             makeAuthenticator("client-node", corpusId, corpusEpoch),
                             "p2p-client-only-test-scope");
    syncCfg.exclusiveBackend = true;
    MemorySyncService service(makeBackend(tmp.path / "client-store"), std::move(syncCfg));
    REQUIRE(service.syncFully().has_value());

    auto client = P2pManager::create(
        P2pManagerOptions{
            .nodeId = "client-node",
            .corpusId = corpusId,
            .corpusEpoch = corpusEpoch,
            .privateKeyPem = testKeys().client.privateKeyPem,
            .databasePath = tmp.path / "client.db",
            .allowFirstContact = true,
            .maxPeers = 8,
            .reconnectInterval = std::chrono::seconds(60),
            .timeout = std::chrono::seconds(5),
            .sessionTimeout = std::chrono::seconds(15),
            .roleMode = P2pRoleMode::ClientOnly,
            .canAdmitWork =
                [&admit, &admitCalls]() {
                    admitCalls.fetch_add(1, std::memory_order_relaxed);
                    return admit.load(std::memory_order_acquire);
                },
            .isCancelled = [&cancelled]() { return cancelled.load(std::memory_order_acquire); }},
        service);
    REQUIRE(client.has_value());
    CHECK_FALSE(client.value()->isListening());
    CHECK(client.value()->boundPort() == 0);

    // Admission callback returning false cleanly defers outbound sync without opening a socket.
    auto deferred = client.value()->syncWithPeerOnce(hub.endpoint);
    REQUIRE_FALSE(deferred.has_value());
    CHECK(deferred.error().code == ErrorCode::ResourceExhausted);
    CHECK(admitCalls.load(std::memory_order_relaxed) >= 1);
    CHECK(hub.manager->inboundStats().sessions == 0);
    CHECK(client.value()->outboundStats().sessions == 0);

    auto deferredAll = client.value()->syncAllPeersOnce();
    REQUIRE_FALSE(deferredAll.has_value());
    CHECK(deferredAll.error().code == ErrorCode::ResourceExhausted);
    CHECK(hub.manager->inboundStats().sessions == 0);

    // Cancellation takes precedence before opening any outbound socket.
    admit.store(true, std::memory_order_release);
    cancelled.store(true, std::memory_order_release);
    auto blockedByCancel = client.value()->syncWithPeerOnce(hub.endpoint);
    REQUIRE_FALSE(blockedByCancel.has_value());
    CHECK(blockedByCancel.error().code == ErrorCode::OperationCancelled);
    CHECK(hub.manager->inboundStats().sessions == 0);

    // Once admitted and not cancelled, one-shot outbound sync succeeds and pulls hub deltas.
    cancelled.store(false, std::memory_order_release);
    auto synced = client.value()->syncWithPeerOnce(hub.endpoint);
    REQUIRE(synced.has_value());
    CHECK(synced.value().peerNodeId == "hub-node");
    CHECK(synced.value().merged >= 1);

    auto payload = service.readCommitted("doc/from-hub");
    REQUIRE(payload.has_value());
    CHECK(asString(payload.value()) == "hub-payload");
}

TEST_CASE("EmbeddedSyncClient runs daemon-free and enforces onDeviceOnly hard-blocking",
          "[p2p][client-only][embedded]") {
    ScopedTempDir tmp("yams-p2p-embedded-client");
    const std::string corpusId = "embedded-corpus";
    constexpr std::uint64_t corpusEpoch = 1;

    auto hub = TestHub::create(tmp.path, corpusId, corpusEpoch);
    REQUIRE(hub.service->publish("note/hub-initial", asBytes("from-hub")).has_value());

    std::atomic<bool> allowWork{true};

    auto embedded = EmbeddedSyncClient::create(EmbeddedSyncClientOptions{
        .nodeId = "client-node",
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .privateKeyPem = testKeys().client.privateKeyPem,
        .databasePath = tmp.path / "embedded.db",
        .storagePath = tmp.path / "embedded-store",
        .writerAuth = makeAuthenticator("client-node", corpusId, corpusEpoch),
        .controlScope = "p2p-client-only-test-scope",
        .allowFirstContact = true,
        .onDeviceOnly = true,
        .maxPeers = 8,
        .timeout = std::chrono::seconds(5),
        .sessionTimeout = std::chrono::seconds(15),
        .canAdmitWork = [&allowWork]() { return allowWork.load(std::memory_order_acquire); },
    });
    REQUIRE(embedded.has_value());

    auto& client = *embedded.value();
    CHECK_FALSE(client.isListening());
    CHECK(client.boundPort() == 0);
    CHECK(client.onDeviceOnly());

    // Local store operations work normally while onDeviceOnly is enabled.
    REQUIRE(client.publish("note/local-1", asBytes("from-mobile")).has_value());
    auto localRead = client.readCommitted("note/local-1");
    REQUIRE(localRead.has_value());
    CHECK(asString(localRead.value()) == "from-mobile");

    // Outbound sync is hard-blocked before any socket is opened.
    auto blockedOnce = client.syncWithPeerOnce(hub.endpoint);
    REQUIRE_FALSE(blockedOnce.has_value());
    CHECK(blockedOnce.error().code == ErrorCode::PermissionDenied);
    CHECK(hub.manager->inboundStats().sessions == 0);
    CHECK(client.outboundStats().sessions == 0);

    auto blockedAll = client.syncAllPeersOnce();
    REQUIRE_FALSE(blockedAll.has_value());
    CHECK(blockedAll.error().code == ErrorCode::PermissionDenied);
    CHECK(hub.manager->inboundStats().sessions == 0);

    // Disabling onDeviceOnly permits one-shot bidirectional sync with the hub.
    client.setOnDeviceOnly(false);
    CHECK_FALSE(client.onDeviceOnly());
    auto firstSync = client.syncWithPeerOnce(hub.endpoint);
    REQUIRE(firstSync.has_value());
    CHECK(firstSync.value().peerNodeId == "hub-node");
    CHECK(firstSync.value().deltasSent >= 1);
    CHECK(firstSync.value().deltasReceived >= 1);
    CHECK_FALSE(client.isListening());
    CHECK(client.boundPort() == 0);

    auto hubGotLocal = hub.service->readCommitted("note/local-1");
    REQUIRE(hubGotLocal.has_value());
    CHECK(asString(hubGotLocal.value()) == "from-mobile");

    auto clientGotHub = client.readCommitted("note/hub-initial");
    REQUIRE(clientGotHub.has_value());
    CHECK(asString(clientGotHub.value()) == "from-hub");

    // Publish another record and sync via syncAllPeersOnce() against the remembered hub.
    REQUIRE(client.publish("note/local-2", asBytes("second-mobile-write")).has_value());
    auto batchSync = client.syncAllPeersOnce();
    REQUIRE(batchSync.has_value());
    REQUIRE(batchSync.value().size() == 1);
    CHECK(batchSync.value()[0].peerNodeId == "hub-node");

    auto hubGotSecond = hub.service->readCommitted("note/local-2");
    REQUIRE(hubGotSecond.has_value());
    CHECK(asString(hubGotSecond.value()) == "second-mobile-write");

    // Denying admission via canAdmitWork blocks outbound sync before opening any socket.
    allowWork.store(false, std::memory_order_release);
    const auto inboundBeforeAdmission = hub.manager->inboundStats().sessions;
    auto admissionDenied = client.syncWithPeerOnce(hub.endpoint);
    REQUIRE_FALSE(admissionDenied.has_value());
    CHECK(hub.manager->inboundStats().sessions == inboundBeforeAdmission);
    allowWork.store(true, std::memory_order_release);

    // Re-enabling onDeviceOnly immediately hard-blocks subsequent syncAllPeersOnce() calls.
    client.setOnDeviceOnly(true);
    const auto inboundBefore = hub.manager->inboundStats().sessions;
    auto blockedAgain = client.syncAllPeersOnce();
    REQUIRE_FALSE(blockedAgain.has_value());
    CHECK(blockedAgain.error().code == ErrorCode::PermissionDenied);
    CHECK(hub.manager->inboundStats().sessions == inboundBefore);
}
