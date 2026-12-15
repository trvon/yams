// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include <nlohmann/json.hpp>
#include <catch2/catch_test_macros.hpp>

#include "../../src/mobile/mobile_sync.h"

#include <yams/api/content_store_builder.h>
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

    bool tamperNextFetch = false;
    auto onRemoteSearch =
        [&desktopStorage](const nlohmann::json& req) -> yams::Result<nlohmann::json> {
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

    auto onRemoteFetch = [&desktopStorage, &tamperNextFetch](const nlohmann::json& req)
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
        if (tamperNextFetch && !payload.empty()) {
            payload[0] ^= std::byte{0xFF};
            tamperNextFetch = false;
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
        tamperNextFetch = true;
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
    }

    responder.stop();
}

TEST_CASE("Selective desktop sync: publish_tags config parsing and OR-tag query filtering",
          "[mobile][sync][p2p][publish_tags]") {
    // 1. ConfigResolver::applyMemorySync parses TOML array and comma-separated string,
    //    trimming whitespace, stripping quotes, lowercasing, and deduplicating.
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["publish_tags"] = R"(["Mobile", " Starred ", "mobile", 'Pinned'])";
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTags ==
              std::vector<std::string>{"mobile", "starred", "pinned"});
    }
    {
        yams::daemon::DaemonConfig cfg;
        yams::daemon::ConfigResolver::ConfigSections sections;
        sections["memory_sync"]["publish_tags"] = " Mobile , SYNC-NOW , , mobile ";
        REQUIRE(yams::daemon::ConfigResolver::applyMemorySync(sections, cfg));
        CHECK(cfg.memorySync.publishTags == std::vector<std::string>{"mobile", "sync-now"});
    }

    // 2. Verify DocumentQueryOptions::metadataAnyFilters gives OR semantics across publish_tags.
    const auto tempRoot = makeUniqueTempDir("yams-publish-tags-filter");
    TempDirGuard guard(tempRoot);
    LocalStorageHarness storage(tempRoot / "data");

    const auto docMobile = storage.insertNote("m.txt", "tagged mobile");
    REQUIRE(storage.repo
                ->setMetadata(docMobile.id, "tag:mobile", yams::metadata::MetadataValue("mobile"))
                .has_value());

    const auto docStarred = storage.insertNote("s.txt", "tagged starred");
    REQUIRE(
        storage.repo
            ->setMetadata(docStarred.id, "tag:starred", yams::metadata::MetadataValue("starred"))
            .has_value());

    const auto docOther = storage.insertNote("o.txt", "tagged archive only");
    REQUIRE(storage.repo
                ->setMetadata(docOther.id, "tag:archive", yams::metadata::MetadataValue("archive"))
                .has_value());

    const auto docUntagged = storage.insertNote("u.txt", "untagged");
    (void)docUntagged;

    yams::metadata::DocumentQueryOptions opts;
    opts.orderByIdAsc = true;
    opts.metadataAnyFilters = {{"tag:mobile", "mobile"}, {"tag:starred", "starred"}};
    auto matched = storage.repo->queryDocuments(opts);
    REQUIRE(matched.has_value());
    REQUIRE(matched.value().size() == 2U);
    CHECK(matched.value()[0].sha256Hash == docMobile.sha256Hash);
    CHECK(matched.value()[1].sha256Hash == docStarred.sha256Hash);
}
