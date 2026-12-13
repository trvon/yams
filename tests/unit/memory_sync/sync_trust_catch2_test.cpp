// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

using namespace yams;
using namespace yams::memory_sync;

namespace {

WriterKeyPair makeKeyPair() {
    auto pair = generateWriterKeyPair();
    REQUIRE(pair.has_value());
    return std::move(pair.value());
}

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    std::memcpy(out.data(), text.data(), text.size());
    return out;
}

class TempDir {
public:
    TempDir() {
        const auto suffix =
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
        path_ = std::filesystem::temp_directory_path() / ("yams-sync-trust-test-" + suffix);
        std::filesystem::create_directories(path_);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
};

} // namespace

TEST_CASE("SyncInviteToken issue, serialize, verify, and enforce single-use replay rejection",
          "[memory_sync][sync_trust][invite]") {
    const auto inviter = makeKeyPair();
    std::atomic<std::int64_t> fakeNow{1700000000};
    InviteRegistry registry("team-corpus", 3, std::chrono::minutes{10},
                            [&] { return fakeNow.load(); });

    auto issued = registry.issue("11111111-1111-4111-8111-111111111111", inviter.privateKeyPem,
                                 inviter.publicKeyPem, SyncRole::Writer);
    REQUIRE(issued.has_value());
    CHECK(registry.activeCount() == 1);
    CHECK(issued.value().corpusId == "team-corpus");
    CHECK(issued.value().epoch == 3);
    CHECK(issued.value().role == SyncRole::Writer);
    CHECK(issued.value().expiresAtUnixSec == 1700000600);
    CHECK(issued.value().verifySignature());

    auto wire = issued.value().toTokenString();
    REQUIRE(wire.has_value());
    CHECK(wire.value().starts_with(SyncInviteToken::kWirePrefix));

    auto parsed = SyncInviteToken::fromTokenString(wire.value());
    REQUIRE(parsed.has_value());
    CHECK(parsed.value().corpusId == issued.value().corpusId);
    CHECK(parsed.value().epoch == issued.value().epoch);
    CHECK(parsed.value().role == issued.value().role);
    CHECK(parsed.value().inviterNodeId == issued.value().inviterNodeId);
    CHECK(parsed.value().inviterPubKey == issued.value().inviterPubKey);
    CHECK(parsed.value().expiresAtUnixSec == issued.value().expiresAtUnixSec);
    CHECK(parsed.value().nonce == issued.value().nonce);
    CHECK(parsed.value().signatureHex == issued.value().signatureHex);

    // First redemption succeeds.
    auto redeemed = registry.verifyAndConsume(wire.value());
    REQUIRE(redeemed.has_value());
    CHECK(redeemed.value().role == SyncRole::Writer);
    CHECK(registry.activeCount() == 0);

    // Second redemption with the same nonce is rejected as Unauthorized.
    auto replay = registry.verifyAndConsume(wire.value());
    REQUIRE_FALSE(replay.has_value());
    CHECK(replay.error().code == ErrorCode::Unauthorized);
}

TEST_CASE("SyncInviteToken rejects expired, revoked, and tampered tokens",
          "[memory_sync][sync_trust][invite]") {
    const auto inviter = makeKeyPair();
    std::atomic<std::int64_t> fakeNow{1700000000};
    InviteRegistry registry("team-corpus", 7, std::chrono::seconds{60},
                            [&] { return fakeNow.load(); });

    SECTION("Expired token is rejected and pruned") {
        auto issued = registry.issue("11111111-1111-4111-8111-111111111111", inviter.privateKeyPem,
                                     inviter.publicKeyPem, SyncRole::Reader);
        REQUIRE(issued.has_value());
        CHECK(registry.activeCount() == 1);

        fakeNow.store(1700000060); // exact expiry boundary
        auto res = registry.verifyAndConsume(issued.value());
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::Unauthorized);
        CHECK(registry.activeCount() == 0);
        CHECK(registry.pruneExpired() == 1);
    }

    SECTION("Explicitly revoked token cannot be redeemed") {
        auto issued = registry.issue("11111111-1111-4111-8111-111111111111", inviter.privateKeyPem,
                                     inviter.publicKeyPem, SyncRole::Writer);
        REQUIRE(issued.has_value());
        CHECK(registry.revoke(issued.value().nonce));
        CHECK_FALSE(registry.revoke(issued.value().nonce)); // already revoked
        CHECK(registry.activeCount() == 0);

        auto res = registry.verifyAndConsume(issued.value());
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::Unauthorized);
    }

    SECTION("Tampered role, epoch, or corpus is rejected") {
        auto issued = registry.issue("11111111-1111-4111-8111-111111111111", inviter.privateKeyPem,
                                     inviter.publicKeyPem, SyncRole::Reader);
        REQUIRE(issued.has_value());

        auto tamperedRole = issued.value();
        tamperedRole.role = SyncRole::Writer;
        CHECK_FALSE(tamperedRole.verifySignature());
        auto roleRes = registry.verifyAndConsume(tamperedRole);
        REQUIRE_FALSE(roleRes.has_value());
        CHECK(roleRes.error().code == ErrorCode::Unauthorized);

        auto tamperedEpoch = issued.value();
        tamperedEpoch.epoch = 8;
        CHECK_FALSE(tamperedEpoch.verifySignature());
        auto epochRes = registry.verifyAndConsume(tamperedEpoch);
        REQUIRE_FALSE(epochRes.has_value());
        CHECK(epochRes.error().code == ErrorCode::Unauthorized);

        auto tamperedCorpus = issued.value();
        tamperedCorpus.corpusId = "other-corpus";
        CHECK_FALSE(tamperedCorpus.verifySignature());
        auto corpusRes = registry.verifyAndConsume(tamperedCorpus);
        REQUIRE_FALSE(corpusRes.has_value());
        CHECK(corpusRes.error().code == ErrorCode::Unauthorized);

        // Original unmodified token is still valid and unconsumed.
        auto ok = registry.verifyAndConsume(issued.value());
        REQUIRE(ok.has_value());
    }
}

TEST_CASE("deriveConfirmationCode produces deterministic 6-digit SAS code",
          "[memory_sync][sync_trust][sas]") {
    const auto inviter = makeKeyPair();
    const auto joiner = makeKeyPair();
    const auto mitm = makeKeyPair();

    InviteRegistry registry("sas-corpus", 1);
    auto issued = registry.issue("11111111-1111-4111-8111-111111111111", inviter.privateKeyPem,
                                 inviter.publicKeyPem, SyncRole::Writer);
    REQUIRE(issued.has_value());

    auto inviterSide = deriveConfirmationCode(issued.value(), joiner.publicKeyPem);
    auto joinerSide = deriveConfirmationCode(issued.value(), joiner.publicKeyPem);
    REQUIRE(inviterSide.has_value());
    REQUIRE(joinerSide.has_value());
    CHECK(inviterSide.value() == joinerSide.value());
    CHECK(inviterSide.value().size() == 6);
    CHECK(std::all_of(inviterSide.value().begin(), inviterSide.value().end(),
                      [](unsigned char ch) { return std::isdigit(ch) != 0; }));

    // A substituted public key (MITM) derives a different SAS code.
    auto mitmCode = deriveConfirmationCode(issued.value(), mitm.publicKeyPem);
    REQUIRE(mitmCode.has_value());
    CHECK(mitmCode.value() != inviterSide.value());
}

TEST_CASE("RuntimeTrustStore enrollment, JSON round-trip, and revocation by counter",
          "[memory_sync][sync_trust][trust_store]") {
    const auto writerKey = makeKeyPair();
    const auto readerKey = makeKeyPair();
    const NodeId writerId = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const NodeId readerId = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    const NodeId unknownId = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";

    RuntimeTrustStore store;
    REQUIRE(store.enrollPeer(writerId, writerKey.publicKeyPem, SyncRole::Writer).has_value());
    REQUIRE(store.enrollPeer(readerId, readerKey.publicKeyPem, SyncRole::Reader).has_value());

    CHECK(store.authorizeRecord(unknownId, 1) == TrustDecision::Unauthorized);
    CHECK(store.authorizeRecord(writerId, 1) == TrustDecision::Allowed);
    CHECK(store.authorizeRecord(writerId, 50) == TrustDecision::Allowed);
    CHECK(store.authorizeRecord(readerId, 1) == TrustDecision::ReaderWriteRejected);

    // Revoke writer after counter 42: historical counters <= 42 stay valid, > 42 blocked.
    REQUIRE(store.revokePeer(writerId, 42).has_value());
    CHECK(store.authorizeRecord(writerId, 1) == TrustDecision::Allowed);
    CHECK(store.authorizeRecord(writerId, 42) == TrustDecision::Allowed);
    CHECK(store.authorizeRecord(writerId, 43) == TrustDecision::Revoked);
    CHECK(store.authorizeRecord(writerId, 100) == TrustDecision::Revoked);

    // Persist to JSON and reload into a fresh RuntimeTrustStore.
    const std::string serialized = store.toJsonString();
    auto reloaded = RuntimeTrustStore::fromJsonString(serialized);
    REQUIRE(reloaded.has_value());

    CHECK(reloaded.value().listPeers().size() == 2);
    CHECK(reloaded.value().authorizeRecord(unknownId, 1) == TrustDecision::Unauthorized);
    CHECK(reloaded.value().authorizeRecord(readerId, 1) == TrustDecision::ReaderWriteRejected);
    CHECK(reloaded.value().authorizeRecord(writerId, 42) == TrustDecision::Allowed);
    CHECK(reloaded.value().authorizeRecord(writerId, 43) == TrustDecision::Revoked);

    const auto persistedWriter = reloaded.value().getPeer(writerId);
    REQUIRE(persistedWriter.has_value());
    CHECK(persistedWriter->revoked);
    CHECK(persistedWriter->revokedAfterCounter == 42);
    CHECK(persistedWriter->role == SyncRole::Writer);
}

TEST_CASE("Reader role blocks local publish and rejects remote writes without quarantine",
          "[memory_sync][sync_trust][reader_role]") {
    CHECK_FALSE(RuntimeTrustStore::canLocalPublish(SyncRole::Reader));
    CHECK(RuntimeTrustStore::canLocalPublish(SyncRole::Writer));

    const auto writerKey = makeKeyPair();
    const auto readerKey = makeKeyPair();
    const NodeId writerId = "11111111-1111-4111-8111-111111111111";
    const NodeId readerId = "22222222-2222-4222-8222-222222222222";

    auto trust = std::make_shared<RuntimeTrustStore>();
    REQUIRE(trust->enrollPeer(writerId, writerKey.publicKeyPem, SyncRole::Writer).has_value());
    REQUIRE(trust->enrollPeer(readerId, readerKey.publicKeyPem, SyncRole::Reader).has_value());

    TempDir readerDir;
    storage::FilesystemBackend readerBackend;
    storage::BackendConfig readerCfg;
    readerCfg.type = "filesystem";
    readerCfg.localPath = readerDir.path();
    REQUIRE(readerBackend.initialize(readerCfg).has_value());

    // Reader cannot publish locally.
    MemorySyncLoop readerLoop(readerBackend, readerId, "reader-corpus", 1);
    readerLoop.setRuntimeTrust(trust, SyncRole::Reader);
    auto blockedPublish = readerLoop.publish("note/from-reader", toBytes("should not publish"));
    REQUIRE_FALSE(blockedPublish.has_value());
    CHECK(blockedPublish.error().code == ErrorCode::Unauthorized);

    // Construct a remote delta claiming origin = readerId and feed it into a Writer loop.
    TempDir writerDir;
    storage::FilesystemBackend writerBackend;
    storage::BackendConfig writerCfg;
    writerCfg.type = "filesystem";
    writerCfg.localPath = writerDir.path();
    REQUIRE(writerBackend.initialize(writerCfg).has_value());

    MemorySyncLoop writerLoop(writerBackend, writerId, "reader-corpus", 1);
    writerLoop.setRuntimeTrust(trust, SyncRole::Writer);

    MemoryDelta rogueDelta;
    rogueDelta.logicalKey = "note/rogue-reader";
    rogueDelta.payload = toBytes("unauthorized reader write");
    rogueDelta.record.corpusId = "reader-corpus";
    rogueDelta.record.corpusEpoch = 1;
    rogueDelta.record.logicalKey = rogueDelta.logicalKey;
    rogueDelta.record.origin = readerId;
    rogueDelta.record.vv.increment(readerId);
    rogueDelta.record.operationId = readerId + ":1";

    std::vector<MemoryDelta> batch{rogueDelta};
    auto applyRes = writerLoop.applyDeltas(batch);
    REQUIRE(applyRes.has_value());
    CHECK(applyRes.value().received == 1);
    CHECK(applyRes.value().merged == 0);
    CHECK(applyRes.value().readerWritesRejected == 1);
    // Crucially: reader write rejection does NOT quarantine the peer or corpus.
    CHECK(applyRes.value().quarantined.empty());
    CHECK(writerLoop.quarantinedRecordCount() == 0);
    CHECK_FALSE(writerLoop.writerQuarantined(readerId));
    CHECK(writerLoop.replicationState().quarantinedWriters.empty());
}
