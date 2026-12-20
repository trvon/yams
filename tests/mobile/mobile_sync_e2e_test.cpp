// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include <nlohmann/json.hpp>
#include <catch2/catch_test_macros.hpp>

#include "../../src/mobile/mobile_sync.h"

#include <yams/api/content_store_builder.h>
#include <yams/api/mobile_bindings.h>
#include <yams/config/config_migration.h>
#include <yams/crypto/ed25519.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/daemon/p2p/p2p_protocol.h>
#include <yams/daemon/p2p/p2p_transport.h>
#include <yams/memory_sync/content_blob_sync.h>
#include <yams/memory_sync/memory_sync_config.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/pairing_uri.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/metadata_sync_adapter.h>
#include <yams/metadata/migration.h>
#include <yams/storage/storage_backend.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <vector>

namespace {

std::filesystem::path makeUniqueTempDir(std::string_view prefix) {
    auto base = std::filesystem::temp_directory_path();
    std::random_device rd;
    std::mt19937_64 rng(rd());
    std::filesystem::path candidate;
    do {
        candidate = base / (std::string(prefix) + "-" + std::to_string(rng()));
    } while (std::filesystem::exists(candidate));
    std::filesystem::create_directories(candidate);
    return candidate;
}

struct TempDirGuard {
    std::filesystem::path path;
    explicit TempDirGuard(std::filesystem::path p) : path(std::move(p)) {}
    ~TempDirGuard() {
        if (!path.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    }
};

struct LocalStorageHarness {
    std::filesystem::path rootDir;
    std::unique_ptr<yams::metadata::Database> database;
    std::unique_ptr<yams::metadata::ConnectionPool> pool;
    std::shared_ptr<yams::metadata::MetadataRepository> repo;
    std::shared_ptr<yams::api::IContentStore> store;

    explicit LocalStorageHarness(std::filesystem::path dir) : rootDir(std::move(dir)) {
        std::filesystem::create_directories(rootDir / "storage");
        auto dbPath = rootDir / "yams.db";
        database = std::make_unique<yams::metadata::Database>();
        REQUIRE(
            database->open(dbPath.string(), yams::metadata::ConnectionMode::Create).has_value());

        yams::metadata::MigrationManager migrator(*database);
        REQUIRE(migrator.initialize().has_value());
        migrator.registerMigrations(yams::metadata::YamsMetadataMigrations::getAllMigrations());
        REQUIRE(migrator.migrate().has_value());

        yams::metadata::ConnectionPoolConfig poolCfg;
        poolCfg.minConnections = 1;
        poolCfg.maxConnections = 2;
        pool = std::make_unique<yams::metadata::ConnectionPool>(dbPath.string(), poolCfg);
        repo = std::make_shared<yams::metadata::MetadataRepository>(*pool);

        yams::api::ContentStoreBuilder builder;
        auto built = builder.withStoragePath(rootDir / "storage")
                         .withCompression(false)
                         .withDeduplication(true)
                         .build();
        REQUIRE(built.has_value());
        store = std::shared_ptr<yams::api::IContentStore>(std::move(built.value()));
    }

    yams::metadata::DocumentInfo insertNote(const std::string& fileName,
                                            const std::string& content) {
        const auto filePath = rootDir / fileName;
        {
            std::ofstream out(filePath, std::ios::binary | std::ios::trunc);
            out.write(content.data(), static_cast<std::streamsize>(content.size()));
        }
        auto storeRes = store->store(filePath);
        REQUIRE(storeRes.has_value());

        yams::metadata::DocumentInfo doc;
        doc.filePath = filePath.string();
        doc.fileName = fileName;
        doc.fileExtension = ".txt";
        doc.fileSize = static_cast<std::int64_t>(content.size());
        doc.sha256Hash = storeRes.value().contentHash;
        doc.mimeType = "text/plain";
        doc.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        doc.modifiedTime = doc.createdTime;
        doc.indexedTime = doc.createdTime;
        doc.contentExtracted = true;
        doc.extractionStatus = yams::metadata::ExtractionStatus::Success;

        auto insertedId = repo->insertDocument(doc);
        REQUIRE(insertedId.has_value());
        doc.id = insertedId.value();
        return doc;
    }
};

std::string buildSignedInviteUri(const std::string& host, std::uint16_t port,
                                 const std::string& corpusId, std::uint64_t epoch,
                                 const std::string& nodeId, const std::string& privateKeyPem,
                                 const std::string& publicKeyPem) {
    yams::memory_sync::SyncInviteToken token;
    token.version = yams::memory_sync::SyncInviteToken::kCurrentVersion;
    token.corpusId = corpusId;
    token.epoch = epoch;
    token.role = yams::memory_sync::SyncRole::Writer;
    token.inviterNodeId = nodeId;
    token.inviterPubKey = publicKeyPem;
    token.expiresAtUnixSec = std::chrono::duration_cast<std::chrono::seconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count() +
                             600;
    REQUIRE(yams::crypto::randomBytes(token.nonce).has_value());
    auto sig = yams::crypto::signEd25519Hex(privateKeyPem, token.canonicalPayload());
    REQUIRE(sig.has_value());
    token.signatureHex = std::move(sig).value();

    auto tokStr = token.toTokenString();
    REQUIRE(tokStr.has_value());

    yams::memory_sync::PairingUri uri;
    uri.host = host;
    uri.port = port;
    uri.ring = corpusId;
    uri.epoch = epoch;
    uri.nodeId = nodeId;
    uri.token = std::move(tokStr).value();
    uri.role = yams::memory_sync::SyncRole::Writer;
    auto formatted = yams::memory_sync::formatPairingUri(uri);
    REQUIRE(formatted.has_value());
    return formatted.value();
}

} // namespace

TEST_CASE("MobileSyncStore E2E LAN sync: non-v1 keyId auth, bidirectional materialization, and "
          "structured error persistence",
          "[mobile][sync][p2p][e2e]") {
    const auto tempRoot = makeUniqueTempDir("yams-mobile-sync-e2e");
    TempDirGuard guard(tempRoot);

    const std::string corpusId = "team-sync";
    const std::uint64_t corpusEpoch = 2;

    // 1. Desktop responder harness with a seeded document.
    LocalStorageHarness desktopStorage(tempRoot / "desktop_data");
    const std::string desktopBody = "hello from desktop responder sync corpus";
    const auto desktopDoc = desktopStorage.insertNote("desktop_note.txt", desktopBody);

    auto desktopKpRes = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(desktopKpRes.has_value());
    const auto& desktopKp = desktopKpRes.value();
    const std::string desktopNodeId = "desktop-hub-1";
    // Deliberately use a non-"<nodeId>-v1" keyId to verify RuntimeTrustStore verification
    // during direct delta_exchange without writer quarantine.
    const std::string desktopKeyId = "desktop-custom-key-2026";

    // 2. Mobile store harness (initialized first so we know its nodeId & public key).
    LocalStorageHarness mobileStorage(tempRoot / "mobile_data");
    yams::mobile::sync::MobileSyncStore mobileSync(tempRoot / "mobile_sync", mobileStorage.store,
                                                   mobileStorage.repo);
    auto initStatusRes = mobileSync.statusJson();
    REQUIRE(initStatusRes.has_value());
    auto initStatus = nlohmann::json::parse(initStatusRes.value());
    const std::string mobileNodeId = initStatus.at("localNodeId").get<std::string>();
    CHECK(initStatus.at("lastError").get<std::string>().empty());
    CHECK(initStatus.at("lastErrorStage").get<std::string>().empty());

    // Read mobile public key from sync_state.json so the responder trusts mobile as a writer.
    std::string mobilePubKeyPem;
    {
        std::ifstream in(tempRoot / "mobile_sync" / "sync_state.json");
        auto persisted = nlohmann::json::parse(in);
        mobilePubKeyPem = persisted.at("localPublicKeyPem").get<std::string>();
        REQUIRE(!mobilePubKeyPem.empty());
    }

    // 3. First exercise failure persistence against an unreachable peer, then revoke it.
    {
        auto deadKp = yams::crypto::generateEd25519KeyPairPem();
        REQUIRE(deadKp.has_value());
        const std::string deadUri =
            buildSignedInviteUri("127.0.0.1", 1, corpusId, corpusEpoch, "dead-peer-1",
                                 deadKp.value().privateKeyPem, deadKp.value().publicKeyPem);
        auto prevRes = mobileSync.acceptInviteJson(
            nlohmann::json{{"uri", deadUri}, {"confirm", false}}.dump());
        REQUIRE(prevRes.has_value());
        const auto sas = nlohmann::json::parse(prevRes.value()).at("sasCode").get<std::string>();
        auto confRes = mobileSync.acceptInviteJson(
            nlohmann::json{{"uri", deadUri}, {"confirm", true}, {"confirmedSas", sas}}.dump());
        REQUIRE(confRes.has_value());

        auto failTrigRes =
            mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}, {"timeoutMs", 1500}}.dump());
        REQUIRE(failTrigRes.has_value());
        auto failTrig = nlohmann::json::parse(failTrigRes.value());
        CHECK(failTrig.at("triggered") == false);
        CHECK(failTrig.at("reachable") == false);
        CHECK(!failTrig.at("error").get<std::string>().empty());
        CHECK(failTrig.at("stage").get<std::string>() == "lan_sync");

        auto errStatusRes = mobileSync.statusJson();
        REQUIRE(errStatusRes.has_value());
        auto errStatus = nlohmann::json::parse(errStatusRes.value());
        CHECK(!errStatus.at("lastError").get<std::string>().empty());
        CHECK(errStatus.at("lastErrorStage").get<std::string>() == "lan_sync");

        REQUIRE(mobileSync.revokePeerJson(nlohmann::json{{"nodeId", "dead-peer-1"}}.dump())
                    .has_value());
    }

    // 4. Start desktop responder MemorySyncService + P2pManager on 127.0.0.1:0.
    yams::memory_sync::WriterAuthConfig desktopAuthCfg;
    desktopAuthCfg.required = true;
    desktopAuthCfg.localWriterId = desktopNodeId;
    desktopAuthCfg.localKeyId = desktopKeyId;
    desktopAuthCfg.localPrivateKeyPem = desktopKp.privateKeyPem;
    desktopAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = desktopNodeId,
        .keyId = desktopKeyId,
        .publicKeyPem = desktopKp.publicKeyPem,
        .revoked = false,
    });
    auto desktopWriterAuth = yams::memory_sync::WriterAuthenticator::create(
        std::move(desktopAuthCfg), corpusId, corpusEpoch);
    REQUIRE(desktopWriterAuth.has_value());

    auto desktopTrust = std::make_shared<yams::memory_sync::RuntimeTrustStore>();
    REQUIRE(
        desktopTrust
            ->enrollPeer(desktopNodeId, desktopKp.publicKeyPem, yams::memory_sync::SyncRole::Writer)
            .has_value());
    REQUIRE(
        desktopTrust->enrollPeer(mobileNodeId, mobilePubKeyPem, yams::memory_sync::SyncRole::Writer)
            .has_value());

    const auto desktopOpStore = tempRoot / "desktop_op_store";
    std::filesystem::create_directories(desktopOpStore);
    auto desktopBackend = std::make_unique<yams::storage::FilesystemBackend>();
    yams::storage::BackendConfig backendCfg;
    backendCfg.type = "filesystem";
    backendCfg.localPath = desktopOpStore;
    REQUIRE(desktopBackend->initialize(backendCfg).has_value());

    yams::memory_sync::MemorySyncConfig desktopSyncCfg(
        desktopNodeId, 5000, corpusId, corpusEpoch, {}, false, desktopWriterAuth.value(),
        corpusId + ":" + std::to_string(corpusEpoch));
    desktopSyncCfg.exclusiveBackend = true;

    yams::memory_sync::MemorySyncService desktopSync(std::move(desktopBackend),
                                                     std::move(desktopSyncCfg), {}, false);
    desktopSync.setRuntimeTrust(desktopTrust, yams::memory_sync::SyncRole::Writer);
    REQUIRE(desktopSync.syncFully().has_value());

    // Publish seeded desktop document into desktopSync.
    {
        yams::memory_sync::ContentBlobSyncAdapter blobAdapter{*desktopStorage.store, desktopSync};
        auto blobPub = blobAdapter.publishExisting(desktopDoc.sha256Hash);
        REQUIRE(blobPub.has_value());
        yams::metadata::MetadataSyncAdapter metaAdapter{*desktopStorage.repo, desktopSync};
        REQUIRE(metaAdapter.publish(desktopDoc, {}).has_value());
    }

    yams::daemon::p2p::P2pManagerOptions responderOpts{
        .nodeId = desktopNodeId,
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .privateKeyPem = desktopKp.privateKeyPem,
        .databasePath = tempRoot / "desktop_p2p_peers.db",
        .listenHost = "127.0.0.1",
        .listenPort = 0,
        .allowFirstContact = true,
        .timeout = std::chrono::seconds(10),
        .sessionTimeout = std::chrono::seconds(30),
        .roleMode = yams::daemon::p2p::P2pRoleMode::Hub,
    };
    auto responderRes =
        yams::daemon::p2p::P2pManager::create(std::move(responderOpts), desktopSync);
    REQUIRE(responderRes.has_value());
    auto& responder = *responderRes.value();
    REQUIRE(responder.start().has_value());
    const std::uint16_t responderPort = responder.boundPort();
    REQUIRE(responderPort > 0);

    // 5. Pair mobile with the live desktop responder and trigger LAN sync.
    const std::string liveUri =
        buildSignedInviteUri("127.0.0.1", responderPort, corpusId, corpusEpoch, desktopNodeId,
                             desktopKp.privateKeyPem, desktopKp.publicKeyPem);
    auto previewRes =
        mobileSync.acceptInviteJson(nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump());
    REQUIRE(previewRes.has_value());
    const auto liveSas = nlohmann::json::parse(previewRes.value()).at("sasCode").get<std::string>();
    auto confirmRes = mobileSync.acceptInviteJson(
        nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", liveSas}}.dump());
    REQUIRE(confirmRes.has_value());
    CHECK(nlohmann::json::parse(confirmRes.value()).at("enrolled") == true);

    auto syncRes1 = mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}}.dump());
    REQUIRE(syncRes1.has_value());
    auto syncJson1 = nlohmann::json::parse(syncRes1.value());
    INFO("First LAN sync response: " << syncJson1.dump());
    CHECK(syncJson1.at("triggered") == true);
    CHECK(syncJson1.at("reachable") == true);
    CHECK(syncJson1.at("connected_peers").get<std::size_t>() == 1U);
    CHECK(syncJson1.at("pulled_deltas").get<std::size_t>() >= 2U);
    CHECK(syncJson1.at("appliedDocs").get<std::size_t>() >= 1U);

    // Verify lastError / lastErrorStage were cleared on success.
    auto postStatusRes = mobileSync.statusJson();
    REQUIRE(postStatusRes.has_value());
    auto postStatus = nlohmann::json::parse(postStatusRes.value());
    CHECK(postStatus.at("lastError").get<std::string>().empty());
    CHECK(postStatus.at("lastErrorStage").get<std::string>().empty());

    // Verify the desktop document materialized into mobile ContentStore + MetadataRepository.
    auto mobileExists = mobileStorage.store->exists(desktopDoc.sha256Hash);
    REQUIRE(mobileExists.has_value());
    CHECK(mobileExists.value() == true);

    auto mobileBytes = mobileStorage.store->retrieveBytes(desktopDoc.sha256Hash);
    REQUIRE(mobileBytes.has_value());
    std::string materializedText(reinterpret_cast<const char*>(mobileBytes.value().data()),
                                 mobileBytes.value().size());
    CHECK(materializedText == desktopBody);

    yams::metadata::DocumentQueryOptions mobileQuery;
    mobileQuery.limit = 50;
    auto mobileDocs = mobileStorage.repo->queryDocuments(mobileQuery);
    REQUIRE(mobileDocs.has_value());
    bool foundDesktopDocOnMobile = false;
    for (const auto& d : mobileDocs.value()) {
        if (d.sha256Hash == desktopDoc.sha256Hash) {
            foundDesktopDocOnMobile = true;
            break;
        }
    }
    CHECK(foundDesktopDocOnMobile);

    // 6. Create a new note on mobile and verify bidirectional push back to desktop responder.
    const std::string mobileBody = "note created on mobile device for desktop sync";
    const auto mobileDoc = mobileStorage.insertNote("mobile_note.txt", mobileBody);

    auto syncRes2 = mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}}.dump());
    REQUIRE(syncRes2.has_value());
    auto syncJson2 = nlohmann::json::parse(syncRes2.value());
    INFO("Second LAN sync response: " << syncJson2.dump());
    CHECK(syncJson2.at("triggered") == true);
    CHECK(syncJson2.at("publishedDocs").get<std::size_t>() >= 1U);
    CHECK(syncJson2.at("pushed_deltas").get<std::size_t>() >= 2U);
    CHECK(desktopSync.quarantinedRecordCount() == 0U);

    // Materialize the pushed mobile document on the desktop responder and verify it appears.
    {
        yams::memory_sync::ContentBlobSyncAdapter blobAdapter{*desktopStorage.store, desktopSync};
        auto blobPass = blobAdapter.applyCommitted();
        REQUIRE(blobPass.has_value());
        yams::metadata::MetadataSyncAdapter metaAdapter{
            *desktopStorage.repo, desktopSync,
            [&](std::string_view hash) { return desktopStorage.store->exists(std::string(hash)); }};
        auto metaApplied = metaAdapter.apply();
        REQUIRE(metaApplied.has_value());
        CHECK(metaApplied.value() >= 1U);
    }

    auto desktopHasMobile = desktopStorage.repo->getDocumentByHash(mobileDoc.sha256Hash);
    REQUIRE(desktopHasMobile.has_value());
    CHECK(desktopHasMobile.value().has_value());

    responder.stop();
}

TEST_CASE("Desktop P2pManager auto-enrolls first-contact mobile writer key and sends structured "
          "delta_error on quarantine",
          "[mobile][sync][p2p][e2e]") {
    const auto tempRoot = makeUniqueTempDir("yams-mobile-sync-first-contact");
    TempDirGuard guard(tempRoot);

    const std::string corpusId = "desktop-ring";
    const std::uint64_t corpusEpoch = 1;

    // Desktop responder with writer_auth_required = true, NO pre-configured RuntimeTrustStore,
    // and NO mobile key pre-listed in static trustedKeys (matching real yams-daemon startup).
    LocalStorageHarness desktopStorage(tempRoot / "desktop_data");
    const std::string desktopBody = "seeded desktop note for first-contact mobile writer";
    const auto desktopDoc = desktopStorage.insertNote("desktop_seed.txt", desktopBody);

    auto desktopKpRes = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(desktopKpRes.has_value());
    const auto& desktopKp = desktopKpRes.value();
    const std::string desktopNodeId = "desktop-daemon-1";

    yams::memory_sync::WriterAuthConfig desktopAuthCfg;
    desktopAuthCfg.required = true;
    desktopAuthCfg.localWriterId = desktopNodeId;
    desktopAuthCfg.localKeyId = "desktop-k1";
    desktopAuthCfg.localPrivateKeyPem = desktopKp.privateKeyPem;
    desktopAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = desktopNodeId,
        .keyId = "desktop-k1",
        .publicKeyPem = desktopKp.publicKeyPem,
        .revoked = false,
    });
    auto desktopWriterAuth = yams::memory_sync::WriterAuthenticator::create(
        std::move(desktopAuthCfg), corpusId, corpusEpoch);
    REQUIRE(desktopWriterAuth.has_value());

    const auto desktopOpStore = tempRoot / "desktop_op_store";
    std::filesystem::create_directories(desktopOpStore);
    auto desktopBackend = std::make_unique<yams::storage::FilesystemBackend>();
    yams::storage::BackendConfig backendCfg;
    backendCfg.type = "filesystem";
    backendCfg.localPath = desktopOpStore;
    REQUIRE(desktopBackend->initialize(backendCfg).has_value());

    yams::memory_sync::MemorySyncConfig desktopSyncCfg(
        desktopNodeId, 5000, corpusId, corpusEpoch, {}, false, desktopWriterAuth.value(),
        corpusId + ":" + std::to_string(corpusEpoch));
    desktopSyncCfg.exclusiveBackend = true;

    yams::memory_sync::MemorySyncService desktopSync(std::move(desktopBackend),
                                                     std::move(desktopSyncCfg), {}, false);
    REQUIRE(desktopSync.syncFully().has_value());

    {
        yams::memory_sync::ContentBlobSyncAdapter blobAdapter{*desktopStorage.store, desktopSync};
        REQUIRE(blobAdapter.publishExisting(desktopDoc.sha256Hash).has_value());
        yams::metadata::MetadataSyncAdapter metaAdapter{*desktopStorage.repo, desktopSync};
        REQUIRE(metaAdapter.publish(desktopDoc, {}).has_value());
    }

    yams::daemon::p2p::P2pManagerOptions responderOpts{
        .nodeId = desktopNodeId,
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .privateKeyPem = desktopKp.privateKeyPem,
        .databasePath = tempRoot / "desktop_p2p_peers.db",
        .listenHost = "127.0.0.1",
        .listenPort = 0,
        .allowFirstContact = true,
        .timeout = std::chrono::seconds(10),
        .sessionTimeout = std::chrono::seconds(30),
        .roleMode = yams::daemon::p2p::P2pRoleMode::Hub,
    };
    auto responderRes =
        yams::daemon::p2p::P2pManager::create(std::move(responderOpts), desktopSync);
    REQUIRE(responderRes.has_value());
    auto& responder = *responderRes.value();
    REQUIRE(responder.start().has_value());
    const std::uint16_t responderPort = responder.boundPort();
    REQUIRE(responderPort > 0);

    // Mobile store pairs via signed invite and pulls desktop doc.
    LocalStorageHarness mobileStorage(tempRoot / "mobile_data");
    yams::mobile::sync::MobileSyncStore mobileSync(tempRoot / "mobile_sync", mobileStorage.store,
                                                   mobileStorage.repo);
    auto initStatus = nlohmann::json::parse(mobileSync.statusJson().value());
    const std::string mobileNodeId = initStatus.at("localNodeId").get<std::string>();

    const std::string liveUri =
        buildSignedInviteUri("127.0.0.1", responderPort, corpusId, corpusEpoch, desktopNodeId,
                             desktopKp.privateKeyPem, desktopKp.publicKeyPem);
    auto previewRes =
        mobileSync.acceptInviteJson(nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump());
    REQUIRE(previewRes.has_value());
    const auto sas = nlohmann::json::parse(previewRes.value()).at("sasCode").get<std::string>();
    REQUIRE(
        mobileSync
            .acceptInviteJson(
                nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", sas}}.dump())
            .has_value());

    // 1. First sync: mobile pulls desktop doc.
    auto pullRes = mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}}.dump());
    REQUIRE(pullRes.has_value());
    auto pullJson = nlohmann::json::parse(pullRes.value());
    CHECK(pullJson.at("triggered") == true);
    CHECK(pullJson.at("appliedDocs").get<std::size_t>() >= 1U);
    CHECK(mobileStorage.repo->getDocumentByHash(desktopDoc.sha256Hash).value().has_value());

    // 2. Mobile creates a local note and pushes it back to desktop WITHOUT being quarantined.
    const auto mobileDoc =
        mobileStorage.insertNote("mobile_outbound.txt", "mobile note pushed to desktop daemon");
    auto pushRes = mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}}.dump());
    REQUIRE(pushRes.has_value());
    auto pushJson = nlohmann::json::parse(pushRes.value());
    INFO("Mobile -> Desktop push response: " << pushJson.dump());
    CHECK(pushJson.at("triggered") == true);
    CHECK(pushJson.at("publishedDocs").get<std::size_t>() >= 1U);
    CHECK(pushJson.at("pushed_deltas").get<std::size_t>() >= 2U);
    CHECK(desktopSync.quarantinedRecordCount() == 0U);
    CHECK_FALSE(desktopSync.replicationState().quarantinedWriters.contains(mobileNodeId));

    // Materialize on desktop and confirm the mobile note arrived in desktop's MetadataRepository.
    {
        yams::memory_sync::ContentBlobSyncAdapter blobAdapter{*desktopStorage.store, desktopSync};
        auto blobPass = blobAdapter.applyCommitted();
        REQUIRE(blobPass.has_value());
        CHECK_FALSE(blobPass.value().failure.has_value());
        yams::metadata::MetadataSyncAdapter metaAdapter{
            *desktopStorage.repo, desktopSync,
            [&](std::string_view hash) { return desktopStorage.store->exists(std::string(hash)); }};
        auto metaApplied = metaAdapter.apply();
        REQUIRE(metaApplied.has_value());
        CHECK(metaApplied.value() >= 1U);
    }
    auto desktopHasMobile = desktopStorage.repo->getDocumentByHash(mobileDoc.sha256Hash);
    REQUIRE(desktopHasMobile.has_value());
    CHECK(desktopHasMobile.value().has_value());

    // 3. Quarantine the mobile writer on desktop and verify mobile receives a structured
    //    error message instead of "stream truncated".
    REQUIRE(desktopSync.quarantineWriter(mobileNodeId, desktopNodeId, "manual quarantine test")
                .has_value());
    auto rejectedRes = mobileSync.triggerJson(nlohmann::json{{"mode", "lan"}}.dump());
    REQUIRE(rejectedRes.has_value());
    auto rejectedJson = nlohmann::json::parse(rejectedRes.value());
    INFO("Quarantined rejection response: " << rejectedJson.dump());
    CHECK(rejectedJson.at("triggered") == false);
    const std::string errMsg = rejectedJson.at("error").get<std::string>();
    CHECK(errMsg.find("quarantined") != std::string::npos);
    CHECK(errMsg.find("stream truncated") == std::string::npos);

    auto statusAfterReject = nlohmann::json::parse(mobileSync.statusJson().value());
    CHECK(statusAfterReject.at("lastError").get<std::string>().find("quarantined") !=
          std::string::npos);

    responder.stop();
}

TEST_CASE("P2P mode=query E2E: authenticated remote_search, remote_fetch SHA-256 verification, "
          "stream preview vs saveOffline, strict unpinned rejection, and onDeviceOnly gate",
          "[mobile][sync][p2p][query][e2e]") {
    const auto tempRoot = makeUniqueTempDir("yams-mobile-remote-query-e2e");
    TempDirGuard guard(tempRoot);

    const std::string corpusId = "remote-query-ring";
    const std::uint64_t corpusEpoch = 1;

    // 1. Seed desktop corpus with searchable notes (NOT published into MemorySyncService so we
    //    prove mode="query" works purely read-only without any sync/delta exchange).
    LocalStorageHarness desktopStorage(tempRoot / "desktop_data");
    const std::string quantumBody =
        "Quantum entanglement telemetry notes for orbital relay calibration";
    const auto quantumDoc = desktopStorage.insertNote("quantum_relay.txt", quantumBody);
    REQUIRE(
        desktopStorage.repo
            ->indexDocumentContent(quantumDoc.id, quantumDoc.fileName, quantumBody, "text/plain")
            .has_value());
    REQUIRE(desktopStorage.repo
                ->setMetadata(quantumDoc.id, "tag:mobile", yams::metadata::MetadataValue("mobile"))
                .has_value());

    const std::string archiveBody = "Deep desktop archive reference manual not synced to mobile";
    const auto archiveDoc = desktopStorage.insertNote("desktop_archive.txt", archiveBody);
    REQUIRE(
        desktopStorage.repo
            ->indexDocumentContent(archiveDoc.id, archiveDoc.fileName, archiveBody, "text/plain")
            .has_value());

    auto desktopKpRes = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(desktopKpRes.has_value());
    const auto& desktopKp = desktopKpRes.value();
    const std::string desktopNodeId = "desktop-query-hub";

    // 2. Initialize mobile store and capture its public key & SPKI pin.
    LocalStorageHarness mobileStorage(tempRoot / "mobile_data");
    yams::mobile::sync::MobileSyncStore mobileSync(tempRoot / "mobile_sync", mobileStorage.store,
                                                   mobileStorage.repo);
    auto initStatus = nlohmann::json::parse(mobileSync.statusJson().value());
    const std::string mobileNodeId = initStatus.at("localNodeId").get<std::string>();

    std::string mobilePrivKeyPem;
    std::string mobilePubKeyPem;
    {
        std::ifstream in(tempRoot / "mobile_sync" / "sync_state.json");
        auto persisted = nlohmann::json::parse(in);
        mobilePrivKeyPem = persisted.at("localPrivateKeyPem").get<std::string>();
        mobilePubKeyPem = persisted.at("localPublicKeyPem").get<std::string>();
        REQUIRE(!mobilePrivKeyPem.empty());
        REQUIRE(!mobilePubKeyPem.empty());
    }
    auto mobileTlsIdRes =
        yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(mobileNodeId, mobilePrivKeyPem);
    REQUIRE(mobileTlsIdRes.has_value());
    const std::string mobileSpkiPin = mobileTlsIdRes.value().spkiPin();

    // 3. Start desktop MemorySyncService + P2pManager with allowFirstContact = true
    //    (to verify that mode="query" STILL rejects unpinned peers!).
    yams::memory_sync::WriterAuthConfig desktopAuthCfg;
    desktopAuthCfg.required = true;
    desktopAuthCfg.localWriterId = desktopNodeId;
    desktopAuthCfg.localKeyId = "desktop-k1";
    desktopAuthCfg.localPrivateKeyPem = desktopKp.privateKeyPem;
    desktopAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = desktopNodeId,
        .keyId = "desktop-k1",
        .publicKeyPem = desktopKp.publicKeyPem,
        .revoked = false,
    });
    auto desktopWriterAuth = yams::memory_sync::WriterAuthenticator::create(
        std::move(desktopAuthCfg), corpusId, corpusEpoch);
    REQUIRE(desktopWriterAuth.has_value());

    const auto desktopOpStore = tempRoot / "desktop_op_store";
    std::filesystem::create_directories(desktopOpStore);
    auto desktopBackend = std::make_unique<yams::storage::FilesystemBackend>();
    yams::storage::BackendConfig backendCfg;
    backendCfg.type = "filesystem";
    backendCfg.localPath = desktopOpStore;
    REQUIRE(desktopBackend->initialize(backendCfg).has_value());

    yams::memory_sync::MemorySyncConfig desktopSyncCfg(
        desktopNodeId, 5000, corpusId, corpusEpoch, {}, false, desktopWriterAuth.value(),
        corpusId + ":" + std::to_string(corpusEpoch));
    desktopSyncCfg.exclusiveBackend = true;

    yams::memory_sync::MemorySyncService desktopSync(std::move(desktopBackend),
                                                     std::move(desktopSyncCfg), {}, false);
    REQUIRE(desktopSync.syncFully().has_value());

    std::atomic<bool> tamperNextFetch{false};
    auto onRemoteSearch =
        [&desktopStorage](
            const nlohmann::json& req,
            const yams::daemon::p2p::P2pQueryContext& /*context*/) -> yams::Result<nlohmann::json> {
        const std::string query = req.value("query", std::string{});
        const int limit = static_cast<int>(req.value("limit", std::size_t{20}));
        auto res = desktopStorage.repo->search(query, limit, 0);
        if (!res) {
            return res.error();
        }
        nlohmann::json resultsArr = nlohmann::json::array();
        for (const auto& hit : res.value().results) {
            nlohmann::json tagsArr = nlohmann::json::array();
            if (auto allMeta = desktopStorage.repo->getAllMetadata(hit.document.id); allMeta) {
                for (const auto& [k, v] : allMeta.value()) {
                    if (k.starts_with("tag:") && !v.value.empty()) {
                        tagsArr.push_back(v.value);
                    }
                }
            }
            resultsArr.push_back(nlohmann::json{
                {"hash", hit.document.sha256Hash},
                {"title", hit.document.fileName},
                {"path", hit.document.filePath},
                {"mime_type", hit.document.mimeType},
                {"size", static_cast<std::uint64_t>(hit.document.fileSize)},
                {"score", hit.score},
                {"snippet", hit.snippet},
                {"tags", std::move(tagsArr)},
                {"modified_unix_sec", std::uint64_t{1700000000}},
            });
        }
        return nlohmann::json{
            {"type", "remote_search_result"},
            {"ok", true},
            {"query", query},
            {"total", resultsArr.size()},
            {"results", std::move(resultsArr)},
        };
    };

    auto onRemoteFetch = [&desktopStorage,
                          &tamperNextFetch](const nlohmann::json& req,
                                            const yams::daemon::p2p::P2pQueryContext& /*context*/)
        -> yams::Result<std::pair<nlohmann::json, std::vector<std::byte>>> {
        const std::string hash = req.value("hash", std::string{});
        auto docRes = desktopStorage.repo->getDocumentByHash(hash);
        if (!docRes || !docRes.value().has_value()) {
            return yams::Error{yams::ErrorCode::NotFound, "document not found"};
        }
        const auto& doc = *docRes.value();
        auto bytesRes = desktopStorage.store->retrieveBytes(hash);
        if (!bytesRes) {
            return bytesRes.error();
        }
        auto payload = std::move(bytesRes.value());
        if (tamperNextFetch.exchange(false, std::memory_order_acq_rel) && !payload.empty()) {
            payload[0] ^= std::byte{0xFF};
        }
        nlohmann::json tagsArr = nlohmann::json::array();
        if (auto allMeta = desktopStorage.repo->getAllMetadata(doc.id); allMeta) {
            for (const auto& [k, v] : allMeta.value()) {
                if (k.starts_with("tag:") && !v.value.empty()) {
                    tagsArr.push_back(v.value);
                }
            }
        }
        nlohmann::json meta{
            {"type", "remote_fetch_meta"},
            {"ok", true},
            {"hash", doc.sha256Hash},
            {"title", doc.fileName},
            {"path", doc.filePath},
            {"mime_type", doc.mimeType},
            {"size", payload.size()},
            {"tags", std::move(tagsArr)},
            {"modified_unix_sec", std::uint64_t{1700000000}},
        };
        return std::make_pair(std::move(meta), std::move(payload));
    };

    yams::daemon::p2p::P2pManagerOptions responderOpts{
        .nodeId = desktopNodeId,
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .privateKeyPem = desktopKp.privateKeyPem,
        .databasePath = tempRoot / "desktop_p2p_peers.db",
        .listenHost = "127.0.0.1",
        .listenPort = 0,
        .allowFirstContact = true, // Deliberately true: mode="query" MUST still reject unpinned!
        .timeout = std::chrono::seconds(10),
        .sessionTimeout = std::chrono::seconds(30),
        .roleMode = yams::daemon::p2p::P2pRoleMode::Hub,
        .onRemoteSearch = std::move(onRemoteSearch),
        .onRemoteFetch = std::move(onRemoteFetch),
    };
    auto responderRes =
        yams::daemon::p2p::P2pManager::create(std::move(responderOpts), desktopSync);
    REQUIRE(responderRes.has_value());
    auto& responder = *responderRes.value();
    REQUIRE(responder.start().has_value());
    const std::uint16_t responderPort = responder.boundPort();
    REQUIRE(responderPort > 0);

    // Pair mobile with desktop via signed invite (desktop has NOT pinned mobile yet).
    const std::string liveUri =
        buildSignedInviteUri("127.0.0.1", responderPort, corpusId, corpusEpoch, desktopNodeId,
                             desktopKp.privateKeyPem, desktopKp.publicKeyPem);
    auto previewRes =
        mobileSync.acceptInviteJson(nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump());
    REQUIRE(previewRes.has_value());
    const auto sas = nlohmann::json::parse(previewRes.value()).at("sasCode").get<std::string>();
    REQUIRE(
        mobileSync
            .acceptInviteJson(
                nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", sas}}.dump())
            .has_value());

    // 4. Unpinned peer MUST be rejected on mode="query" even though allowFirstContact=true!
    {
        auto unpinnedRes = mobileSync.remoteSearchJson(nlohmann::json{{"query", "quantum"}}.dump());
        CHECK_FALSE(unpinnedRes.has_value());
        CHECK(unpinnedRes.error().code == yams::ErrorCode::Unauthorized);
        // Responder's peer registry must remain untouched (0 peers pinned).
        auto peersAfterReject = responder.peers();
        REQUIRE(peersAfterReject.has_value());
        CHECK(peersAfterReject.value().empty());
    }

    // 5. Explicitly pin mobile on responder, then run authenticated remote_search.
    REQUIRE(responder.enrollPeer(mobileNodeId, mobileSpkiPin).has_value());
    const auto mergedBefore = desktopSync.mergedRecordCount();

    {
        auto searchRes =
            mobileSync.remoteSearchJson(nlohmann::json{{"query", "quantum"}, {"limit", 10}}.dump());
        REQUIRE(searchRes.has_value());
        auto searchJson = nlohmann::json::parse(searchRes.value());
        INFO("Remote search response: " << searchJson.dump());
        CHECK(searchJson.at("ok") == true);
        CHECK(searchJson.at("peerNodeId") == desktopNodeId);
        REQUIRE(searchJson.at("results").is_array());
        REQUIRE(searchJson.at("results").size() == 1U);
        const auto& hit = searchJson.at("results")[0];
        CHECK(hit.at("hash") == quantumDoc.sha256Hash);
        CHECK(hit.at("title") == "quantum_relay.txt");
        CHECK(hit.at("mime_type") == "text/plain");
        CHECK(hit.at("tags").size() == 1U);
        CHECK(hit.at("tags")[0] == "mobile");
    }

    // Verify mode="query" was strictly read-only on MemorySyncService (no sync/delta exchange).
    CHECK(desktopSync.mergedRecordCount() == mergedBefore);

    // 6. remoteFetchJson with saveOffline: false -> stream-preview only, NOT persisted locally.
    {
        auto fetchRes = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", archiveDoc.sha256Hash}, {"saveOffline", false}}.dump());
        REQUIRE(fetchRes.has_value());
        auto fetchJson = nlohmann::json::parse(fetchRes.value());
        CHECK(fetchJson.at("hash") == archiveDoc.sha256Hash);
        CHECK(fetchJson.at("savedOffline") == false);
        CHECK(fetchJson.at("text") == archiveBody);
        CHECK(mobileStorage.store->exists(archiveDoc.sha256Hash).value() == false);
        CHECK_FALSE(
            mobileStorage.repo->getDocumentByHash(archiveDoc.sha256Hash).value().has_value());
    }

    // 7. remoteFetchJson with tampered payload MUST fail SHA-256 verification with InvalidData.
    {
        tamperNextFetch.store(true, std::memory_order_release);
        auto tamperedRes = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", archiveDoc.sha256Hash}, {"saveOffline", true}}.dump());
        CHECK_FALSE(tamperedRes.has_value());
        CHECK(tamperedRes.error().code == yams::ErrorCode::InvalidData);
        CHECK(mobileStorage.store->exists(archiveDoc.sha256Hash).value() == false);
    }

    // 8. remoteFetchJson with saveOffline: true -> persists into ContentStore + MetadataRepository
    // + FTS.
    {
        auto saveRes = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", quantumDoc.sha256Hash}, {"saveOffline", true}}.dump());
        REQUIRE(saveRes.has_value());
        auto saveJson = nlohmann::json::parse(saveRes.value());
        CHECK(saveJson.at("hash") == quantumDoc.sha256Hash);
        CHECK(saveJson.at("savedOffline") == true);
        CHECK(saveJson.at("text") == quantumBody);
        CHECK(mobileStorage.store->exists(quantumDoc.sha256Hash).value() == true);
        auto localDoc = mobileStorage.repo->getDocumentByHash(quantumDoc.sha256Hash);
        REQUIRE(localDoc.has_value());
        REQUIRE(localDoc.value().has_value());
        auto ftsRes = mobileStorage.repo->search("entanglement", 10, 0);
        REQUIRE(ftsRes.has_value());
        CHECK(ftsRes.value().results.size() >= 1U);
    }

    // 9. onDeviceOnly blocks remoteSearchJson and remoteFetchJson with Unauthorized.
    {
        auto blockedSearch = mobileSync.remoteSearchJson(
            nlohmann::json{{"query", "quantum"}, {"onDeviceOnly", true}}.dump());
        CHECK_FALSE(blockedSearch.has_value());
        CHECK(blockedSearch.error().code == yams::ErrorCode::Unauthorized);

        auto blockedFetch = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", quantumDoc.sha256Hash}, {"onDeviceOnly", true}}.dump());
        CHECK_FALSE(blockedFetch.has_value());
        CHECK(blockedFetch.error().code == yams::ErrorCode::Unauthorized);

        auto blockedSearchAlias = mobileSync.remoteSearchJson(
            nlohmann::json{{"query", "quantum"}, {"on_device_only", true}}.dump());
        CHECK_FALSE(blockedSearchAlias.has_value());
        CHECK(blockedSearchAlias.error().code == yams::ErrorCode::Unauthorized);

        auto blockedFetchAlias = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", quantumDoc.sha256Hash}, {"on_device_only", true}}.dump());
        CHECK_FALSE(blockedFetchAlias.has_value());
        CHECK(blockedFetchAlias.error().code == yams::ErrorCode::Unauthorized);

        // Invalid option types and values fail with InvalidArgument before any network I/O.
        auto badSearch =
            mobileSync.remoteSearchJson(nlohmann::json{{"query", "quantum"}, {"limit", 0}}.dump());
        CHECK_FALSE(badSearch.has_value());
        CHECK(badSearch.error().code == yams::ErrorCode::InvalidArgument);

        auto badSearchType = mobileSync.remoteSearchJson(
            nlohmann::json{{"query", "quantum"}, {"searchType", "bogus"}}.dump());
        CHECK_FALSE(badSearchType.has_value());
        CHECK(badSearchType.error().code == yams::ErrorCode::InvalidArgument);

        auto badBoolAlias = mobileSync.remoteSearchJson(
            nlohmann::json{{"query", "quantum"}, {"on_device_only", "true"}}.dump());
        CHECK_FALSE(badBoolAlias.has_value());
        CHECK(badBoolAlias.error().code == yams::ErrorCode::InvalidArgument);

        auto badSaveOffline = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", quantumDoc.sha256Hash}, {"saveOffline", "true"}}.dump());
        CHECK_FALSE(badSaveOffline.has_value());
        CHECK(badSaveOffline.error().code == yams::ErrorCode::InvalidArgument);
    }

    // Daemon-backed contexts have no local storage: saveOffline must fail before connecting.
    {
        yams::mobile::sync::MobileSyncStore noStorage(tempRoot / "no_storage_sync");
        auto noStorageRes = noStorage.remoteFetchJson(
            nlohmann::json{{"hash", quantumDoc.sha256Hash}, {"saveOffline", true}}.dump());
        CHECK_FALSE(noStorageRes.has_value());
        CHECK(noStorageRes.error().code == yams::ErrorCode::NotInitialized);
    }

    responder.stop();
}

TEST_CASE("Selective desktop sync: publish_tags and query_tags config parsing, OR-tag filtering, "
          "and late-tagged document sweep",
          "[mobile][sync][p2p][publish_tags]") {
    // 1. ConfigResolver::applyMemorySync parses TOML arrays/strings, preserves mixed case, and
    //    distinguishes an explicitly configured empty list from an unset key.
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["publish_tags"] = R"(["Mobile", " Starred ", "Mobile", 'Pinned'])";
        sections["memory_sync"]["query_tags"] = R"(["Work", "Personal"])";
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTags ==
              std::vector<std::string>{"Mobile", "Starred", "Pinned"});
        CHECK(cfg.memorySync.publishTagsConfigured);
        CHECK(cfg.memorySync.queryTags == std::vector<std::string>{"Work", "Personal"});
        CHECK(cfg.memorySync.queryTagsConfigured);
    }
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["publish_tags"] = " mobile , SYNC-NOW , , mobile ";
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTags == std::vector<std::string>{"mobile", "SYNC-NOW"});
        CHECK(cfg.memorySync.publishTagsConfigured);
    }
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["publish_tags"] = "[]";
        sections["memory_sync"]["query_tags"] = R"(["a,b", 'c'])";
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTagsConfigured);
        CHECK(cfg.memorySync.publishTags.empty());
        CHECK(cfg.memorySync.queryTags == std::vector<std::string>{"a,b", "c"});
    }
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["enabled"] = "true";
        sections["memory_sync"]["publish_tags"] = "[\"broken\"";
        REQUIRE_FALSE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK_FALSE(cfg.memorySync.enabled);
    }

    // 1b. The real config-file reader handles inline comments, multiline arrays, and quoted commas.
    {
        const auto tempDir = makeUniqueTempDir("yams-publish-tags-toml");
        TempDirGuard tempGuard(tempDir);
        const auto configPath = tempDir / "config.toml";
        {
            std::ofstream out(configPath, std::ios::binary | std::ios::trunc);
            out << "[memory_sync]\n"
                   "publish_tags = [\n"
                   "  \"Mobile\", # phone\n"
                   "  'Starred',\n"
                   "  \"a,b\",\n"
                   "]\n"
                   "query_tags = [\"Work\", \"Personal\"] # keep access narrow\n";
        }
        yams::config::ConfigMigrator migrator;
        auto parsed = migrator.parseTomlConfig(configPath);
        REQUIRE(parsed.has_value());
        auto sections = parsed.value();
        yams::daemon::DaemonConfig cfg;
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTags == std::vector<std::string>{"Mobile", "Starred", "a,b"});
        CHECK(cfg.memorySync.queryTags == std::vector<std::string>{"Work", "Personal"});
    }

    // 2. metadataAnyTags matches normalized and legacy tags case-insensitively with OR semantics,
    //    and discovers late-tagged documents after a rescan.
    const auto tempRoot = makeUniqueTempDir("yams-publish-tags-filter");
    TempDirGuard guard(tempRoot);
    LocalStorageHarness storage(tempRoot / "data");

    const auto docLate = storage.insertNote("late.txt", "tagged later after initial sweep");
    const auto docMobile = storage.insertNote("m.txt", "tagged mobile");
    REQUIRE(storage.repo
                ->setMetadata(docMobile.id, "tag:mobile", yams::metadata::MetadataValue("mobile"))
                .has_value());
    const auto docMixed = storage.insertNote("mixed.txt", "tagged mixed case");
    REQUIRE(
        storage.repo
            ->setMetadata(docMixed.id, "tag:Mobile", yams::metadata::MetadataValue("ignored value"))
            .has_value());
    const auto docLegacy = storage.insertNote("legacy.txt", "tagged legacy");
    REQUIRE(storage.repo->setMetadata(docLegacy.id, "tag", yams::metadata::MetadataValue("starred"))
                .has_value());
    const auto docOther = storage.insertNote("o.txt", "tagged archive only");
    REQUIRE(storage.repo
                ->setMetadata(docOther.id, "tag:archive", yams::metadata::MetadataValue("archive"))
                .has_value());

    std::int64_t cursor = 0;
    std::vector<std::string> firstPassHashes;
    auto runSelectiveStep = [&]() -> bool {
        yams::metadata::DocumentQueryOptions opts;
        opts.idGreaterThan = cursor;
        opts.limit = 1;
        opts.orderByIdAsc = true;
        opts.metadataAnyTags = {"MOBILE", "Starred"};
        auto res = storage.repo->queryDocuments(opts);
        REQUIRE(res.has_value());
        if (res.value().empty()) {
            if (cursor > 0) {
                cursor = 0;
            }
            return false;
        }
        cursor = std::max(cursor, res.value().front().id);
        firstPassHashes.push_back(res.value().front().sha256Hash);
        return true;
    };
    while (runSelectiveStep()) {
    }
    REQUIRE(firstPassHashes.size() == 3U);
    CHECK(firstPassHashes[0] == docMobile.sha256Hash);
    CHECK(firstPassHashes[1] == docMixed.sha256Hash);
    CHECK(firstPassHashes[2] == docLegacy.sha256Hash);
    CHECK(cursor == 0);

    REQUIRE(
        storage.repo->setMetadata(docLate.id, "tag:mobile", yams::metadata::MetadataValue("mobile"))
            .has_value());
    firstPassHashes.clear();
    while (runSelectiveStep()) {
    }
    REQUIRE(firstPassHashes.size() == 4U);
    CHECK(firstPassHashes[0] == docLate.sha256Hash);
    CHECK(firstPassHashes[1] == docMobile.sha256Hash);
    CHECK(firstPassHashes[2] == docMixed.sha256Hash);
    CHECK(firstPassHashes[3] == docLegacy.sha256Hash);
}

TEST_CASE("P2P mode=query hardening: legacy hello_ack without mode, >400 KiB search truncation, "
          "query_tags scope enforcement, and invalid search_type rejection",
          "[mobile][sync][p2p][query][hardening]") {
    const auto tempRoot = makeUniqueTempDir("yams-mobile-query-hardening");
    TempDirGuard guard(tempRoot);

    const std::string corpusId = "hardening-ring";
    const std::uint64_t corpusEpoch = 1;

    // 1. Pre-#838 peer returning hello_ack without "mode" -> client returns
    // ErrorCode::NotSupported.
    {
        auto legacyKpRes = yams::crypto::generateEd25519KeyPairPem();
        REQUIRE(legacyKpRes.has_value());
        const auto& legacyKp = legacyKpRes.value();
        const std::string legacyNodeId = "legacy-daemon-1";

        LocalStorageHarness mobileStorage(tempRoot / "mobile_legacy_data");
        yams::mobile::sync::MobileSyncStore mobileSync(tempRoot / "mobile_legacy_sync",
                                                       mobileStorage.store, mobileStorage.repo);
        REQUIRE(mobileSync.statusJson().has_value());

        auto legacyIdentity =
            yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(legacyNodeId, legacyKp.privateKeyPem);
        REQUIRE(legacyIdentity.has_value());

        yams::daemon::p2p::P2pListener listener(yams::daemon::p2p::P2pListener::Options{
            .host = "127.0.0.1",
            .port = 0,
            .identity = std::move(legacyIdentity.value()),
            .allowedPeerPins = {},
            .allowUnpinnedPeers = true,
            .handshakeTimeout = std::chrono::seconds(5),
            .sessionTimeout = std::chrono::seconds(10),
        });
        listener.setHandler([&](yams::daemon::p2p::P2pConnection conn) {
            auto helloBytes = conn.readFrame(std::chrono::seconds(5));
            if (!helloBytes) {
                return;
            }
            // Pre-#838 daemon omits "mode" in hello_ack.
            nlohmann::json ack{
                {"type", "hello_ack"},
                {"accepted", true},
                {"protocol", yams::daemon::p2p::kP2pProtocolVersion},
                {"schema_version", yams::daemon::p2p::kP2pEnvelopeSchemaVersion},
                {"node_id", legacyNodeId},
                {"corpus_id", corpusId},
                {"corpus_epoch", corpusEpoch},
                {"max_writer_advance", yams::daemon::p2p::kMaxP2pWriterAdvance},
                {"max_writer_window_bytes", yams::daemon::p2p::kMaxP2pWriterWindowBytes},
            };
            const std::string text = ack.dump();
            (void)conn.writeFrame(std::span<const std::byte>(
                                      reinterpret_cast<const std::byte*>(text.data()), text.size()),
                                  std::chrono::seconds(5));
            conn.close();
        });
        REQUIRE(listener.start().has_value());
        const std::uint16_t legacyPort = listener.boundPort();
        REQUIRE(legacyPort > 0);

        const std::string legacyUri =
            buildSignedInviteUri("127.0.0.1", legacyPort, corpusId, corpusEpoch, legacyNodeId,
                                 legacyKp.privateKeyPem, legacyKp.publicKeyPem);
        auto prevRes = mobileSync.acceptInviteJson(
            nlohmann::json{{"uri", legacyUri}, {"confirm", false}}.dump());
        REQUIRE(prevRes.has_value());
        const auto sas = nlohmann::json::parse(prevRes.value()).at("sasCode").get<std::string>();
        REQUIRE(mobileSync
                    .acceptInviteJson(
                        nlohmann::json{{"uri", legacyUri}, {"confirm", true}, {"confirmedSas", sas}}
                            .dump())
                    .has_value());

        auto searchRes = mobileSync.remoteSearchJson(nlohmann::json{{"query", "hello"}}.dump());
        CHECK_FALSE(searchRes.has_value());
        CHECK(searchRes.error().code == yams::ErrorCode::NotSupported);
        listener.stop();
    }

    // 2. Oversized (>400 KiB) search results truncated safely under 512 KiB control frame,
    //    query_tags enforcement on search + fetch, and invalid search_type rejection.
    {
        LocalStorageHarness desktopStorage(tempRoot / "desktop_data");
        const auto allowedDoc = desktopStorage.insertNote("allowed.txt", "alpha beacon signal");
        REQUIRE(desktopStorage.repo
                    ->indexDocumentContent(allowedDoc.id, allowedDoc.fileName,
                                           "alpha beacon signal", "text/plain")
                    .has_value());
        REQUIRE(desktopStorage.repo
                    ->setMetadata(allowedDoc.id, "tag:Allowed",
                                  yams::metadata::MetadataValue("Allowed"))
                    .has_value());

        const auto secretDoc = desktopStorage.insertNote("secret.txt", "alpha secret payload");
        REQUIRE(desktopStorage.repo
                    ->indexDocumentContent(secretDoc.id, secretDoc.fileName, "alpha secret payload",
                                           "text/plain")
                    .has_value());

        auto desktopKpRes = yams::crypto::generateEd25519KeyPairPem();
        REQUIRE(desktopKpRes.has_value());
        const auto& desktopKp = desktopKpRes.value();
        const std::string desktopNodeId = "desktop-hardened-hub";

        LocalStorageHarness mobileStorage(tempRoot / "mobile_data");
        yams::mobile::sync::MobileSyncStore mobileSync(tempRoot / "mobile_sync",
                                                       mobileStorage.store, mobileStorage.repo);
        const std::string mobileNodeId =
            nlohmann::json::parse(mobileSync.statusJson().value()).at("localNodeId");
        std::string mobilePrivKeyPem;
        {
            std::ifstream in(tempRoot / "mobile_sync" / "sync_state.json");
            mobilePrivKeyPem = nlohmann::json::parse(in).at("localPrivateKeyPem");
        }
        const std::string mobileSpkiPin =
            yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(mobileNodeId, mobilePrivKeyPem)
                .value()
                .spkiPin();

        yams::memory_sync::WriterAuthConfig desktopAuthCfg;
        desktopAuthCfg.required = true;
        desktopAuthCfg.localWriterId = desktopNodeId;
        desktopAuthCfg.localKeyId = "desktop-k1";
        desktopAuthCfg.localPrivateKeyPem = desktopKp.privateKeyPem;
        desktopAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
            .writerId = desktopNodeId,
            .keyId = "desktop-k1",
            .publicKeyPem = desktopKp.publicKeyPem,
            .revoked = false,
        });
        auto desktopWriterAuth = yams::memory_sync::WriterAuthenticator::create(
            std::move(desktopAuthCfg), corpusId, corpusEpoch);
        REQUIRE(desktopWriterAuth.has_value());

        const auto desktopOpStore = tempRoot / "desktop_op_store";
        std::filesystem::create_directories(desktopOpStore);
        auto desktopBackend = std::make_unique<yams::storage::FilesystemBackend>();
        yams::storage::BackendConfig backendCfg;
        backendCfg.type = "filesystem";
        backendCfg.localPath = desktopOpStore;
        REQUIRE(desktopBackend->initialize(backendCfg).has_value());

        yams::memory_sync::MemorySyncConfig desktopSyncCfg(
            desktopNodeId, 5000, corpusId, corpusEpoch, {}, false, desktopWriterAuth.value(),
            corpusId + ":" + std::to_string(corpusEpoch));
        desktopSyncCfg.exclusiveBackend = true;
        yams::memory_sync::MemorySyncService desktopSync(std::move(desktopBackend),
                                                         std::move(desktopSyncCfg), {}, false);
        REQUIRE(desktopSync.syncFully().has_value());

        const std::vector<std::string> queryTags = {"allowed"};
        auto hasAllowedTag = [&](std::int64_t docId) -> bool {
            auto meta = desktopStorage.repo->getAllMetadata(docId);
            if (!meta) {
                return false;
            }
            for (const auto& [k, v] : meta.value()) {
                if (!k.starts_with("tag:")) {
                    continue;
                }
                std::string lowered = v.value;
                std::transform(
                    lowered.begin(), lowered.end(), lowered.begin(),
                    [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
                if (lowered == queryTags.front()) {
                    return true;
                }
            }
            return false;
        };

        auto onRemoteSearch = [&](const nlohmann::json& req,
                                  const yams::daemon::p2p::P2pQueryContext& /*context*/)
            -> yams::Result<nlohmann::json> {
            const std::string query = req.value("query", std::string{});
            if (query == "__oversized__") {
                // Emit ~600 KiB of results to verify runInboundQuerySession truncates <= 400 KiB.
                nlohmann::json huge = nlohmann::json::array();
                const std::string bigSnippet(12000, 'x');
                for (int i = 0; i < 50; ++i) {
                    huge.push_back(nlohmann::json{
                        {"hash", allowedDoc.sha256Hash},
                        {"title", "big_" + std::to_string(i)},
                        {"path", "/huge/" + std::to_string(i)},
                        {"mime_type", "text/plain"},
                        {"size", std::uint64_t{12000}},
                        {"score", 1.0},
                        {"snippet", bigSnippet},
                        {"tags", nlohmann::json::array({"Allowed"})},
                        {"modified_unix_sec", std::uint64_t{1700000000}},
                    });
                }
                return nlohmann::json{
                    {"type", "remote_search_result"},
                    {"ok", true},
                    {"query", query},
                    {"total", huge.size()},
                    {"results", std::move(huge)},
                };
            }
            auto res = desktopStorage.repo->search(query, 20, 0);
            if (!res) {
                return res.error();
            }
            nlohmann::json resultsArr = nlohmann::json::array();
            for (const auto& hit : res.value().results) {
                if (!hasAllowedTag(hit.document.id)) {
                    continue;
                }
                resultsArr.push_back(nlohmann::json{
                    {"hash", hit.document.sha256Hash},
                    {"title", hit.document.fileName},
                    {"path", hit.document.filePath},
                    {"mime_type", hit.document.mimeType},
                    {"size", static_cast<std::uint64_t>(hit.document.fileSize)},
                    {"score", hit.score},
                    {"snippet", hit.snippet},
                    {"tags", nlohmann::json::array({"Allowed"})},
                    {"modified_unix_sec", std::uint64_t{1700000000}},
                });
            }
            return nlohmann::json{
                {"type", "remote_search_result"},
                {"ok", true},
                {"query", query},
                {"total", resultsArr.size()},
                {"results", std::move(resultsArr)},
            };
        };

        auto onRemoteFetch = [&](const nlohmann::json& req,
                                 const yams::daemon::p2p::P2pQueryContext& /*context*/)
            -> yams::Result<std::pair<nlohmann::json, std::vector<std::byte>>> {
            const std::string hash = req.value("hash", std::string{});
            auto docRes = desktopStorage.repo->getDocumentByHash(hash);
            if (!docRes || !docRes.value().has_value()) {
                return yams::Error{yams::ErrorCode::NotFound, "document not found"};
            }
            if (!hasAllowedTag(docRes.value()->id)) {
                return yams::Error{yams::ErrorCode::Unauthorized,
                                   "document is outside allowed query_tags scope"};
            }
            auto bytesRes = desktopStorage.store->retrieveBytesPrefix(
                hash, req.value("max_bytes", yams::daemon::p2p::kP2pMaxValuePayloadBytes) + 1U);
            if (!bytesRes) {
                return bytesRes.error();
            }
            nlohmann::json meta{
                {"type", "remote_fetch_meta"},
                {"ok", true},
                {"hash", docRes.value()->sha256Hash},
                {"title", docRes.value()->fileName},
                {"path", docRes.value()->filePath},
                {"mime_type", docRes.value()->mimeType},
                {"size", bytesRes.value().size()},
                {"tags", nlohmann::json::array({"Allowed"})},
                {"modified_unix_sec", std::uint64_t{1700000000}},
            };
            return std::make_pair(std::move(meta), std::move(bytesRes.value()));
        };

        yams::daemon::p2p::P2pManagerOptions responderOpts{
            .nodeId = desktopNodeId,
            .corpusId = corpusId,
            .corpusEpoch = corpusEpoch,
            .privateKeyPem = desktopKp.privateKeyPem,
            .databasePath = tempRoot / "desktop_p2p_peers.db",
            .listenHost = "127.0.0.1",
            .listenPort = 0,
            .allowFirstContact = false,
            .timeout = std::chrono::seconds(10),
            .sessionTimeout = std::chrono::seconds(30),
            .roleMode = yams::daemon::p2p::P2pRoleMode::Hub,
            .onRemoteSearch = std::move(onRemoteSearch),
            .onRemoteFetch = std::move(onRemoteFetch),
        };
        auto responderRes =
            yams::daemon::p2p::P2pManager::create(std::move(responderOpts), desktopSync);
        REQUIRE(responderRes.has_value());
        auto& responder = *responderRes.value();
        REQUIRE(responder.enrollPeer(mobileNodeId, mobileSpkiPin).has_value());
        REQUIRE(responder.start().has_value());

        const std::string liveUri =
            buildSignedInviteUri("127.0.0.1", responder.boundPort(), corpusId, corpusEpoch,
                                 desktopNodeId, desktopKp.privateKeyPem, desktopKp.publicKeyPem);
        auto prevRes = mobileSync.acceptInviteJson(
            nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump());
        REQUIRE(prevRes.has_value());
        const auto sas = nlohmann::json::parse(prevRes.value()).at("sasCode").get<std::string>();
        REQUIRE(mobileSync
                    .acceptInviteJson(
                        nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", sas}}
                            .dump())
                    .has_value());

        // a) >400 KiB search result is safely truncated under 512 KiB control frame.
        {
            auto bigRes = mobileSync.remoteSearchJson(
                nlohmann::json{{"query", "__oversized__"}, {"limit", 50}}.dump());
            REQUIRE(bigRes.has_value());
            CHECK(bigRes.value().size() <= yams::daemon::p2p::kP2pMaxControlFrameBytes);
            auto bigJson = nlohmann::json::parse(bigRes.value());
            CHECK(bigJson.at("truncated") == true);
            CHECK(bigJson.at("results").size() < 50U);
            CHECK(bigJson.at("results").size() > 0U);
        }

        // b) query_tags excludes untagged secretDoc on both search and fetch.
        {
            auto searchRes = mobileSync.remoteSearchJson(nlohmann::json{{"query", "alpha"}}.dump());
            REQUIRE(searchRes.has_value());
            auto searchJson = nlohmann::json::parse(searchRes.value());
            REQUIRE(searchJson.at("results").size() == 1U);
            CHECK(searchJson.at("results")[0].at("hash") == allowedDoc.sha256Hash);

            auto deniedFetch =
                mobileSync.remoteFetchJson(nlohmann::json{{"hash", secretDoc.sha256Hash}}.dump());
            CHECK_FALSE(deniedFetch.has_value());

            auto okFetch =
                mobileSync.remoteFetchJson(nlohmann::json{{"hash", allowedDoc.sha256Hash}}.dump());
            REQUIRE(okFetch.has_value());
            CHECK(nlohmann::json::parse(okFetch.value()).at("text") == "alpha beacon signal");
        }

        // c) Unknown search_type is rejected cleanly.
        {
            auto badTypeRes = mobileSync.remoteSearchJson(
                nlohmann::json{{"query", "alpha"}, {"searchType", "bogus_mode"}}.dump());
            CHECK_FALSE(badTypeRes.has_value());
            CHECK(badTypeRes.error().code == yams::ErrorCode::InvalidArgument);
            CHECK(badTypeRes.error().message.find("searchType") != std::string::npos);
        }

        responder.stop();
    }
}

namespace {

class FailingTagMetadataRepository final : public yams::metadata::MetadataRepository {
public:
    using yams::metadata::MetadataRepository::MetadataRepository;

    std::string failOnKey;

    yams::Result<void> setMetadata(int64_t documentId, const std::string& key,
                                   const yams::metadata::MetadataValue& value) override {
        if (!failOnKey.empty() && key == failOnKey) {
            return yams::Error{yams::ErrorCode::WriteError, "injected tag write failure"};
        }
        return yams::metadata::MetadataRepository::setMetadata(documentId, key, value);
    }
};

} // namespace

TEST_CASE("Mobile sync C ABI remote search/fetch, mixed-case tags, and existing-doc offline "
          "save rollback",
          "[mobile][sync][p2p][abi][offline]") {
    TempDirGuard guard(makeUniqueTempDir("yams-mobile-audit-fixes"));
    const auto& tempRoot = guard.path;

    const std::string corpusId = "audit-corpus";
    const std::uint64_t corpusEpoch = 1;
    const std::string desktopNodeId = "desktop-audit-node";

    // 1. Desktop storage with a mixed-case tagged document.
    LocalStorageHarness desktopStorage(tempRoot / "desktop");
    const std::string docBody = "mixed case beacon payload for c abi and offline rollback";
    const auto desktopDoc = desktopStorage.insertNote("mixed.md", docBody);
    REQUIRE(desktopStorage.repo
                ->indexDocumentContent(desktopDoc.id, desktopDoc.fileName, docBody, "text/plain")
                .has_value());
    REQUIRE(desktopStorage.repo
                ->setMetadata(desktopDoc.id, "tag:Mobile", yams::metadata::MetadataValue("Mobile"))
                .has_value());
    REQUIRE(desktopStorage.repo
                ->setMetadata(desktopDoc.id, "tag:Review", yams::metadata::MetadataValue("Review"))
                .has_value());

    // Verify metadataAnyTags SQL matches mixed-case tags case-insensitively.
    {
        yams::metadata::DocumentQueryOptions opts;
        opts.metadataAnyTags = {"mObIlE"};
        auto res = desktopStorage.repo->queryDocuments(opts);
        REQUIRE(res.has_value());
        REQUIRE(res.value().size() == 1U);
        CHECK(res.value().front().sha256Hash == desktopDoc.sha256Hash);
    }

    auto desktopKpRes = yams::crypto::generateEd25519KeyPairPem();
    REQUIRE(desktopKpRes.has_value());
    const auto& desktopKp = desktopKpRes.value();

    yams::memory_sync::WriterAuthConfig desktopAuthCfg;
    desktopAuthCfg.required = true;
    desktopAuthCfg.localWriterId = desktopNodeId;
    desktopAuthCfg.localKeyId = "desktop-k1";
    desktopAuthCfg.localPrivateKeyPem = desktopKp.privateKeyPem;
    desktopAuthCfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = desktopNodeId,
        .keyId = "desktop-k1",
        .publicKeyPem = desktopKp.publicKeyPem,
        .revoked = false,
    });
    auto desktopWriterAuth = yams::memory_sync::WriterAuthenticator::create(
        std::move(desktopAuthCfg), corpusId, corpusEpoch);
    REQUIRE(desktopWriterAuth.has_value());

    const auto desktopOpStore = tempRoot / "desktop_ops";
    std::filesystem::create_directories(desktopOpStore);
    auto desktopBackend = std::make_unique<yams::storage::FilesystemBackend>();
    yams::storage::BackendConfig desktopCfg;
    desktopCfg.type = "filesystem";
    desktopCfg.localPath = desktopOpStore;
    REQUIRE(desktopBackend->initialize(desktopCfg).has_value());
    yams::memory_sync::MemorySyncConfig desktopSyncCfg(desktopNodeId, 60'000, corpusId, corpusEpoch,
                                                       {}, false, desktopWriterAuth.value(),
                                                       "desktop-audit-gen");
    desktopSyncCfg.exclusiveBackend = true;
    yams::memory_sync::MemorySyncService desktopSync(std::move(desktopBackend),
                                                     std::move(desktopSyncCfg), {}, false);
    REQUIRE(desktopSync.syncFully().has_value());

    const auto asciiLower = [](std::string_view value) {
        std::string out(value);
        std::ranges::transform(
            out, out.begin(), [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        return out;
    };
    const auto containsTagCi = [&](const std::vector<std::string>& tags, std::string_view needle) {
        const std::string lowered = asciiLower(needle);
        return std::ranges::any_of(tags,
                                   [&](const std::string& t) { return asciiLower(t) == lowered; });
    };

    const std::vector<std::string> queryTags = {"MOBILE"};
    auto onRemoteSearch =
        [&](const nlohmann::json& req,
            const yams::daemon::p2p::P2pQueryContext&) -> yams::Result<nlohmann::json> {
        std::vector<std::string> filterTags;
        if (const auto it = req.find("tags"); it != req.end() && it->is_array()) {
            for (const auto& t : *it) {
                if (t.is_string() && !t.get_ref<const std::string&>().empty()) {
                    filterTags.push_back(t.get<std::string>());
                }
            }
        }
        auto tagsRes = desktopStorage.repo->batchGetDocumentTags(
            std::span<const std::int64_t>(&desktopDoc.id, 1));
        REQUIRE(tagsRes.has_value());
        const auto docTags = tagsRes.value().at(desktopDoc.id);
        nlohmann::json results = nlohmann::json::array();
        const bool queryOk = std::ranges::any_of(
            docTags, [&](const std::string& t) { return containsTagCi(queryTags, t); });
        const bool filterOk =
            filterTags.empty() || std::ranges::any_of(docTags, [&](const std::string& t) {
                return containsTagCi(filterTags, t);
            });
        if (queryOk && filterOk) {
            results.push_back(nlohmann::json{
                {"hash", desktopDoc.sha256Hash},
                {"title", desktopDoc.fileName},
                {"path", desktopDoc.filePath},
                {"mime_type", desktopDoc.mimeType},
                {"size", static_cast<std::uint64_t>(desktopDoc.fileSize)},
                {"score", 1.0},
                {"snippet", docBody},
                {"tags", nlohmann::json::array({"Mobile", "FailingTag"})},
                {"modified_unix_sec", std::uint64_t{1700000000}},
            });
        }
        return nlohmann::json{
            {"type", "remote_search_result"},
            {"ok", true},
            {"query", req.value("query", std::string{})},
            {"total", results.size()},
            {"results", std::move(results)},
        };
    };
    auto onRemoteFetch = [&](const nlohmann::json& req, const yams::daemon::p2p::P2pQueryContext&)
        -> yams::Result<std::pair<nlohmann::json, std::vector<std::byte>>> {
        const std::string hash = req.value("hash", std::string{});
        if (hash != desktopDoc.sha256Hash) {
            return yams::Error{yams::ErrorCode::NotFound, "not found"};
        }
        auto bytesRes = desktopStorage.store->retrieveBytes(hash);
        if (!bytesRes) {
            return bytesRes.error();
        }
        nlohmann::json meta{
            {"type", "remote_fetch_meta"},
            {"ok", true},
            {"hash", desktopDoc.sha256Hash},
            {"title", desktopDoc.fileName},
            {"path", desktopDoc.filePath},
            {"mime_type", desktopDoc.mimeType},
            {"size", bytesRes.value().size()},
            {"tags", nlohmann::json::array({"Mobile", "FailingTag"})},
            {"modified_unix_sec", std::uint64_t{1700000000}},
        };
        return std::make_pair(std::move(meta), std::move(bytesRes.value()));
    };

    yams::daemon::p2p::P2pManagerOptions responderOpts{
        .nodeId = desktopNodeId,
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .privateKeyPem = desktopKp.privateKeyPem,
        .databasePath = tempRoot / "desktop_p2p.db",
        .listenHost = "127.0.0.1",
        .listenPort = 0,
        .allowFirstContact = false,
        .timeout = std::chrono::seconds(10),
        .sessionTimeout = std::chrono::seconds(30),
        .roleMode = yams::daemon::p2p::P2pRoleMode::Hub,
        .onRemoteSearch = std::move(onRemoteSearch),
        .onRemoteFetch = std::move(onRemoteFetch),
    };
    auto responderRes =
        yams::daemon::p2p::P2pManager::create(std::move(responderOpts), desktopSync);
    REQUIRE(responderRes.has_value());
    auto& responder = *responderRes.value();
    REQUIRE(responder.start().has_value());

    // 2. C ABI coverage for yams_mobile_sync_remote_search & yams_mobile_sync_remote_fetch.
    {
        const auto abiDir = tempRoot / "mobile_abi";
        std::filesystem::create_directories(abiDir);
        const std::string abiDirStr = abiDir.string();

        yams_mobile_context_config cfg = yams_mobile_context_config_default();
        cfg.working_directory = abiDirStr.c_str();
        cfg.cache_directory = abiDirStr.c_str();
        yams_mobile_context_t* ctx = nullptr;
        REQUIRE(yams_mobile_context_create(&cfg, &ctx) == YAMS_MOBILE_STATUS_OK);
        REQUIRE(ctx != nullptr);

        // Reject null arguments cleanly.
        yams_mobile_string_view outView{};
        CHECK(yams_mobile_sync_remote_search(nullptr, "{}", &outView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);
        CHECK(yams_mobile_sync_remote_fetch(nullptr, "{}", &outView) ==
              YAMS_MOBILE_STATUS_INVALID_ARGUMENT);

        // Fetch local node identity via C ABI status and enroll it on the desktop responder.
        yams_mobile_string_view statusView{};
        REQUIRE(yams_mobile_sync_status(ctx, &statusView) == YAMS_MOBILE_STATUS_OK);
        const auto statusJson =
            nlohmann::json::parse(std::string(statusView.data, statusView.length));
        yams_mobile_string_view_destroy(&statusView);
        const std::string abiNodeId = statusJson.at("localNodeId").get<std::string>();
        std::string abiPrivKeyPem;
        {
            std::ifstream in(abiDir / "sync_state.json");
            if (!in.is_open()) {
                in.open(abiDir / "sync" / "sync_state.json");
            }
            REQUIRE(in.is_open());
            abiPrivKeyPem = nlohmann::json::parse(in).at("localPrivateKeyPem").get<std::string>();
        }
        const std::string abiSpkiPin =
            yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(abiNodeId, abiPrivKeyPem)
                .value()
                .spkiPin();
        REQUIRE(responder.enrollPeer(abiNodeId, abiSpkiPin).has_value());

        const std::string liveUri =
            buildSignedInviteUri("127.0.0.1", responder.boundPort(), corpusId, corpusEpoch,
                                 desktopNodeId, desktopKp.privateKeyPem, desktopKp.publicKeyPem);
        yams_mobile_string_view previewView{};
        const std::string previewReq = nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump();
        REQUIRE(yams_mobile_sync_accept_invite(ctx, previewReq.c_str(), &previewView) ==
                YAMS_MOBILE_STATUS_OK);
        const auto previewJson =
            nlohmann::json::parse(std::string(previewView.data, previewView.length));
        yams_mobile_string_view_destroy(&previewView);
        const std::string sas = previewJson.at("sasCode").get<std::string>();

        yams_mobile_string_view enrollView{};
        const std::string enrollReq =
            nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", sas}}.dump();
        REQUIRE(yams_mobile_sync_accept_invite(ctx, enrollReq.c_str(), &enrollView) ==
                YAMS_MOBILE_STATUS_OK);
        yams_mobile_string_view_destroy(&enrollView);

        // C ABI remote search with mixed-case tag filter ("rEvIeW" matches "Review").
        yams_mobile_string_view searchView{};
        const std::string searchReq =
            nlohmann::json{{"query", "beacon"}, {"tags", nlohmann::json::array({"rEvIeW"})}}.dump();
        REQUIRE(yams_mobile_sync_remote_search(ctx, searchReq.c_str(), &searchView) ==
                YAMS_MOBILE_STATUS_OK);
        const auto searchJson =
            nlohmann::json::parse(std::string(searchView.data, searchView.length));
        yams_mobile_string_view_destroy(&searchView);
        REQUIRE(searchJson.at("results").size() == 1U);
        CHECK(searchJson.at("results")[0].at("hash") == desktopDoc.sha256Hash);

        // C ABI remote fetch.
        yams_mobile_string_view fetchView{};
        const std::string fetchReq =
            nlohmann::json{{"hash", desktopDoc.sha256Hash}, {"saveOffline", false}}.dump();
        REQUIRE(yams_mobile_sync_remote_fetch(ctx, fetchReq.c_str(), &fetchView) ==
                YAMS_MOBILE_STATUS_OK);
        const auto fetchJson = nlohmann::json::parse(std::string(fetchView.data, fetchView.length));
        yams_mobile_string_view_destroy(&fetchView);
        CHECK(fetchJson.at("hash") == desktopDoc.sha256Hash);
        CHECK(fetchJson.at("text") == docBody);
        CHECK(fetchJson.at("savedOffline") == false);

        yams_mobile_context_destroy(ctx);
    }

    // 3. Existing-document offline save rollback & duplicate-content refcount hygiene.
    {
        const auto mobileDir = tempRoot / "mobile_rollback";
        std::filesystem::create_directories(mobileDir);
        auto pool =
            std::make_shared<yams::metadata::ConnectionPool>((mobileDir / "yams.db").string());
        REQUIRE(pool->initialize().has_value());
        {
            auto initRes =
                pool->withConnection([](yams::metadata::Database& db) -> yams::Result<void> {
                    yams::metadata::MigrationManager mm(db);
                    if (auto r = mm.initialize(); !r) {
                        return r.error();
                    }
                    mm.registerMigrations(
                        yams::metadata::YamsMetadataMigrations::getAllMigrations());
                    return mm.migrate();
                });
            REQUIRE(initRes.has_value());
        }
        auto failingRepo = std::make_shared<FailingTagMetadataRepository>(*pool);
        auto storeRes = yams::api::ContentStoreBuilder::createDefault(mobileDir / "storage");
        REQUIRE(storeRes.has_value());
        std::shared_ptr<yams::api::IContentStore> mobileStore(std::move(storeRes).value());

        // Pre-populate an existing document with identical hash and an existing tag.
        const auto bodyBytes = std::as_bytes(std::span<const char>(docBody.data(), docBody.size()));
        REQUIRE(mobileStore->storeBytes(bodyBytes).has_value());
        yams::metadata::DocumentInfo existingDoc;
        existingDoc.filePath = "/local/existing.md";
        existingDoc.fileName = "existing.md";
        existingDoc.fileExtension = ".md";
        existingDoc.fileSize = static_cast<std::int64_t>(docBody.size());
        existingDoc.sha256Hash = desktopDoc.sha256Hash;
        existingDoc.mimeType = "text/markdown";
        const auto nowSec =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        existingDoc.createdTime = nowSec;
        existingDoc.modifiedTime = nowSec;
        existingDoc.indexedTime = nowSec;
        yams::metadata::populatePathDerivedFields(existingDoc);
        auto inserted = failingRepo->insertDocument(existingDoc);
        REQUIRE(inserted.has_value());
        const std::int64_t existingDocId = inserted.value();
        REQUIRE(
            failingRepo
                ->setMetadata(existingDocId, "tag:KeepMe", yams::metadata::MetadataValue("KeepMe"))
                .has_value());

        yams::mobile::sync::MobileSyncStore mobileSync(mobileDir / "sync", mobileStore,
                                                       failingRepo);
        auto statusRes = mobileSync.statusJson();
        REQUIRE(statusRes.has_value());
        const auto statusJson = nlohmann::json::parse(statusRes.value());
        const std::string mNodeId = statusJson.at("localNodeId").get<std::string>();
        std::string mPrivKeyPem;
        {
            std::ifstream in(mobileDir / "sync" / "sync_state.json");
            REQUIRE(in.is_open());
            mPrivKeyPem = nlohmann::json::parse(in).at("localPrivateKeyPem").get<std::string>();
        }
        const std::string mSpkiPin =
            yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(mNodeId, mPrivKeyPem)
                .value()
                .spkiPin();
        REQUIRE(responder.enrollPeer(mNodeId, mSpkiPin).has_value());

        const std::string liveUri =
            buildSignedInviteUri("127.0.0.1", responder.boundPort(), corpusId, corpusEpoch,
                                 desktopNodeId, desktopKp.privateKeyPem, desktopKp.publicKeyPem);
        auto prevRes = mobileSync.acceptInviteJson(
            nlohmann::json{{"uri", liveUri}, {"confirm", false}}.dump());
        REQUIRE(prevRes.has_value());
        const auto sas = nlohmann::json::parse(prevRes.value()).at("sasCode").get<std::string>();
        REQUIRE(mobileSync
                    .acceptInviteJson(
                        nlohmann::json{{"uri", liveUri}, {"confirm", true}, {"confirmedSas", sas}}
                            .dump())
                    .has_value());

        // Inject failure on the second tag ("tag:FailingTag"): offline save must fail,
        // keep the existing document intact, NOT delete it, and roll back "tag:Mobile".
        failingRepo->failOnKey = "tag:FailingTag";
        auto failedSave = mobileSync.remoteFetchJson(
            nlohmann::json{{"hash", desktopDoc.sha256Hash}, {"saveOffline", true}}.dump());
        CHECK_FALSE(failedSave.has_value());

        auto stillThere = failingRepo->getDocumentByHash(desktopDoc.sha256Hash);
        REQUIRE(stillThere.has_value());
        REQUIRE(stillThere.value().has_value());
        CHECK(stillThere.value()->id == existingDocId);

        auto keepTag = failingRepo->getMetadata(existingDocId, "tag:KeepMe");
        REQUIRE(keepTag.has_value());
        CHECK(keepTag.value().has_value());
        auto rolledBackTag = failingRepo->getMetadata(existingDocId, "tag:Mobile");
        REQUIRE(rolledBackTag.has_value());
        CHECK_FALSE(rolledBackTag.value().has_value());

        // Content blob was NOT refcount-leaked: a single remove() cleanly deletes it.
        auto existsBefore = mobileStore->exists(desktopDoc.sha256Hash);
        REQUIRE(existsBefore.has_value());
        CHECK(existsBefore.value());
        REQUIRE(mobileStore->remove(desktopDoc.sha256Hash).has_value());
        auto existsAfter = mobileStore->exists(desktopDoc.sha256Hash);
        REQUIRE(existsAfter.has_value());
        CHECK_FALSE(existsAfter.value());
    }

    responder.stop();
}
