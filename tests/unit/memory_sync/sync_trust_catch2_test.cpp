// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include "../../common/test_helpers_catch2.h"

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

#include <yams/crypto/encoding.h>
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

using TempDir = yams::test::TempDirGuard;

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

    SECTION("Unknown nonce and self-signed forged tokens are rejected") {
        const auto attacker = makeKeyPair();
        InviteRegistry attackerRegistry("team-corpus", 7, std::chrono::seconds{60},
                                        [&] { return fakeNow.load(); });
        auto forged =
            attackerRegistry.issue("99999999-9999-4999-8999-999999999999", attacker.privateKeyPem,
                                   attacker.publicKeyPem, SyncRole::Writer);
        REQUIRE(forged.has_value());
        CHECK(forged.value().verifySignature());

        auto res = registry.verifyAndConsume(forged.value());
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::Unauthorized);
    }

    SECTION("Trusted inviter allowlist binds issuance and verification") {
        const auto trusted = makeKeyPair();
        const auto untrusted = makeKeyPair();
        InviteRegistry gated("team-corpus", 7, std::chrono::seconds{60},
                             [&] { return fakeNow.load(); });
        REQUIRE(
            gated.addTrustedInviter("11111111-1111-4111-8111-111111111111", trusted.publicKeyPem)
                .has_value());

        auto rejectedIssue =
            gated.issue("22222222-2222-4222-8222-222222222222", untrusted.privateKeyPem,
                        untrusted.publicKeyPem, SyncRole::Writer);
        REQUIRE_FALSE(rejectedIssue.has_value());
        CHECK(rejectedIssue.error().code == ErrorCode::Unauthorized);

        auto okIssue = gated.issue("11111111-1111-4111-8111-111111111111", trusted.privateKeyPem,
                                   trusted.publicKeyPem, SyncRole::Writer);
        REQUIRE(okIssue.has_value());
        CHECK(gated.verifyAndConsume(okIssue.value()).has_value());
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

    // Revocation is monotonic: raising cutoff to 100 cannot re-allow 43..100.
    REQUIRE(store.revokePeer(writerId, 100).has_value());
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

    // Reader cannot publish or erase locally.
    MemorySyncLoop readerLoop(readerBackend, readerId, "reader-corpus", 1);
    readerLoop.setRuntimeTrust(trust, SyncRole::Reader);
    auto blockedPublish = readerLoop.publish("note/from-reader", toBytes("should not publish"));
    REQUIRE_FALSE(blockedPublish.has_value());
    CHECK(blockedPublish.error().code == ErrorCode::Unauthorized);

    auto blockedErase = readerLoop.erase("note/from-reader");
    REQUIRE_FALSE(blockedErase.has_value());
    CHECK(blockedErase.error().code == ErrorCode::Unauthorized);

    auto blockedStage = readerLoop.stageErase("note/from-reader", "");
    REQUIRE_FALSE(blockedStage.has_value());
    CHECK(blockedStage.error().code == ErrorCode::Unauthorized);

    std::vector<EraseStageRequest> stageBatch{
        EraseStageRequest{.logicalKey = "note/from-reader", .tombstonePayload = ""}};
    auto blockedBatch = readerLoop.stageErases(stageBatch);
    REQUIRE_FALSE(blockedBatch.has_value());
    CHECK(blockedBatch.error().code == ErrorCode::Unauthorized);

    auto blockedPubErase = readerLoop.publishStagedErase("note/from-reader");
    REQUIRE_FALSE(blockedPubErase.has_value());
    CHECK(blockedPubErase.error().code == ErrorCode::Unauthorized);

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

    // Unsigned/forged delta claiming an enrolled writer's origin must be rejected when
    // RuntimeTrustStore is configured even without a separate WriterAuthenticator.
    MemoryDelta forgedWriterDelta;
    forgedWriterDelta.logicalKey = "note/forged-writer";
    forgedWriterDelta.payload = toBytes("unsigned forged write");
    forgedWriterDelta.record.corpusId = "reader-corpus";
    forgedWriterDelta.record.corpusEpoch = 1;
    forgedWriterDelta.record.logicalKey = forgedWriterDelta.logicalKey;
    forgedWriterDelta.record.origin = writerId;
    forgedWriterDelta.record.vv.increment(writerId);
    forgedWriterDelta.record.operationId = writerId + ":1";
    forgedWriterDelta.record.recordKind = std::string(kMemoryValueRecordKind);

    std::vector<MemoryDelta> forgedBatch{forgedWriterDelta};
    auto forgedRes = writerLoop.applyDeltas(forgedBatch);
    REQUIRE(forgedRes.has_value());
    CHECK(forgedRes.value().merged == 0);
    CHECK(forgedRes.value().quarantined.size() == 1);

    // Shared-store sync() also enforces runtime trust (skips rogue reader record without
    // quarantining and accepts a properly signed enrolled writer record).
    TempDir sharedDir;
    storage::FilesystemBackend sharedBackend;
    storage::BackendConfig sharedCfg;
    sharedCfg.type = "filesystem";
    sharedCfg.localPath = sharedDir.path();
    REQUIRE(sharedBackend.initialize(sharedCfg).has_value());

    MemorySyncLoop roguePublisher(sharedBackend, readerId, "reader-corpus", 1);
    REQUIRE(roguePublisher.publish("note/rogue-shared", toBytes("rogue shared")).has_value());

    WriterAuthConfig writerAuthCfg;
    writerAuthCfg.required = false;
    writerAuthCfg.localWriterId = writerId;
    writerAuthCfg.localKeyId = "k1";
    writerAuthCfg.localPrivateKeyPem = writerKey.privateKeyPem;
    writerAuthCfg.trustedKeys.push_back(TrustedWriterKey{
        .writerId = writerId,
        .keyId = "k1",
        .publicKeyPem = writerKey.publicKeyPem,
    });
    auto writerAuth = WriterAuthenticator::create(writerAuthCfg, "reader-corpus", 1);
    REQUIRE(writerAuth.has_value());

    MemorySyncLoop legitimatePublisher(sharedBackend, writerId, "reader-corpus", 1, false, {}, {},
                                       {}, writerAuth.value());
    REQUIRE(legitimatePublisher.publish("note/legit-shared", toBytes("signed shared")).has_value());

    MemorySyncLoop sharedObserver(sharedBackend, readerId, "reader-corpus", 1);
    sharedObserver.setRuntimeTrust(trust, SyncRole::Reader);
    auto synced = sharedObserver.sync();
    REQUIRE(synced.has_value());
    CHECK_FALSE(synced.value().contains("note/rogue-shared"));
    CHECK(synced.value().contains("note/legit-shared"));
    CHECK(sharedObserver.quarantinedRecordCount() == 0);
}

TEST_CASE("SyncInviteToken rejects invalid UTF-8 without throwing",
          "[memory_sync][sync_trust][utf8]") {
    const auto inviterKey = makeKeyPair();
    const auto joinerKey = makeKeyPair();
    const std::string badUtf8 = std::string("corpus-\xBA\xFF-bad");

    // Direct struct with invalid UTF-8 must never throw from canonicalPayload() or
    // verifySignature().
    SyncInviteToken badToken;
    badToken.version = SyncInviteToken::kCurrentVersion;
    badToken.corpusId = badUtf8;
    badToken.epoch = 1;
    badToken.role = SyncRole::Writer;
    badToken.inviterNodeId = "11111111-1111-4111-8111-111111111111";
    badToken.inviterPubKey = inviterKey.publicKeyPem;
    badToken.expiresAtUnixSec = 2000000000;
    badToken.signatureHex = std::string(128, 'a');

    CHECK_NOTHROW(badToken.canonicalPayload());
    CHECK_FALSE(badToken.canonicalPayload().empty());
    CHECK_FALSE(badToken.verifySignature());

    auto wireRes = badToken.toTokenString();
    REQUIRE_FALSE(wireRes.has_value());
    CHECK(wireRes.error().code == ErrorCode::InvalidArgument);

    auto sasRes = deriveConfirmationCode(badToken, joinerKey.publicKeyPem);
    REQUIRE_FALSE(sasRes.has_value());
    CHECK(sasRes.error().code == ErrorCode::InvalidArgument);

    // InviteRegistry with non-UTF-8 corpusId or inviterNodeId returns InvalidArgument instead of
    // throwing.
    InviteRegistry badCorpusRegistry(badUtf8, 1);
    auto issueBadCorpus =
        badCorpusRegistry.issue("11111111-1111-4111-8111-111111111111", inviterKey.privateKeyPem,
                                inviterKey.publicKeyPem, SyncRole::Writer);
    REQUIRE_FALSE(issueBadCorpus.has_value());
    CHECK(issueBadCorpus.error().code == ErrorCode::InvalidArgument);

    InviteRegistry okRegistry("valid-corpus", 1);
    auto issueBadInviter = okRegistry.issue(badUtf8, inviterKey.privateKeyPem,
                                            inviterKey.publicKeyPem, SyncRole::Reader);
    REQUIRE_FALSE(issueBadInviter.has_value());
    CHECK(issueBadInviter.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("WriterAuthenticator::sign leaves record untouched on failure and signDigest rejects "
          "invalid UTF-8",
          "[memory_sync][writer_auth]") {
    const auto writerKey = makeKeyPair();
    const NodeId writerId = "22222222-2222-4222-8222-222222222222";

    WriterAuthConfig cfg;
    cfg.required = true;
    cfg.localWriterId = writerId;
    cfg.localKeyId = "k-sign";
    cfg.localPrivateKeyPem = writerKey.privateKeyPem;
    cfg.trustedKeys.push_back(TrustedWriterKey{
        .writerId = writerId,
        .keyId = "k-sign",
        .publicKeyPem = writerKey.publicKeyPem,
    });
    auto authRes = WriterAuthenticator::create(std::move(cfg), "test-corpus", 1);
    REQUIRE(authRes.has_value());
    const auto& auth = *authRes.value();

    // Invalid record (empty logicalKey fails hasValidIdentity) must not be partially mutated.
    MemoryIndexRecord invalidRecord;
    invalidRecord.schemaVersion = 1;
    invalidRecord.corpusId = "test-corpus";
    invalidRecord.corpusEpoch = 1;
    invalidRecord.origin = writerId;
    invalidRecord.logicalKey = "";
    invalidRecord.signatureAlgorithm = "old-alg";
    invalidRecord.signingKeyId = "old-key";
    invalidRecord.signature = "old-sig";

    auto signRes = auth.sign(invalidRecord);
    REQUIRE_FALSE(signRes.has_value());
    CHECK(signRes.error().code == ErrorCode::InvalidData);
    CHECK(invalidRecord.schemaVersion == 1);
    CHECK(invalidRecord.signatureAlgorithm == "old-alg");
    CHECK(invalidRecord.signingKeyId == "old-key");
    CHECK(invalidRecord.signature == "old-sig");

    // Invalid UTF-8 domain in signDigest must return InvalidArgument instead of throwing.
    const std::string badDomain = std::string("domain-\xFF\xFE");
    const std::string validSha256(64, 'a');
    auto digestRes = auth.signDigest(badDomain, validSha256);
    REQUIRE_FALSE(digestRes.has_value());
    CHECK(digestRes.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("sync_trust rejects oversized JSON floats and out-of-range integers without UB",
          "[memory_sync][sync_trust][fuzz_regression]") {
    const auto writerKey = makeKeyPair();
    const NodeId writerId = "11111111-1111-4111-8111-111111111111";

    // Exact fuzz_p2p_invite_trust reproducer: oversized double in schema_version (1.66667e+112).
    const std::string badSchemaText = R"({"schema_version":1.66667e+112,"peers":[]})";
    auto badSchemaRes = RuntimeTrustStore::fromJsonString(badSchemaText);
    REQUIRE_FALSE(badSchemaRes.has_value());
    CHECK(badSchemaRes.error().code == ErrorCode::InvalidData);

    // Negative and >UINT32_MAX schema_version values must also be rejected cleanly.
    CHECK_FALSE(
        RuntimeTrustStore::fromJsonString(R"({"schema_version":-1,"peers":[]})").has_value());
    CHECK_FALSE(RuntimeTrustStore::fromJsonString(R"({"schema_version":4294967296,"peers":[]})")
                    .has_value());

    // Oversized double and negative integer in revoked_after_counter.
    const nlohmann::json badCounterJson{
        {"schema_version", 1},
        {"peers", nlohmann::json::array({{
                      {"node_id", writerId},
                      {"public_key_pem", writerKey.publicKeyPem},
                      {"role", "writer"},
                      {"revoked", true},
                      {"revoked_after_counter", 1.66667e+112},
                  }})},
    };
    CHECK_FALSE(RuntimeTrustStore::fromJson(badCounterJson).has_value());

    auto negCounterJson = badCounterJson;
    negCounterJson["peers"][0]["revoked_after_counter"] = -5;
    CHECK_FALSE(RuntimeTrustStore::fromJson(negCounterJson).has_value());

    // Oversized doubles in SyncInviteToken::fromTokenString (v, epoch, expires_at).
    const auto encodeTokenJson = [](const std::string& rawJson) {
        return std::string(SyncInviteToken::kWirePrefix) + yams::crypto::base64UrlEncode(rawJson);
    };
    const std::string baseFields =
        R"("corpus_id":"c","role":"writer","inviter_node_id":"n","inviter_pub_key":"p","nonce":")" +
        std::string(32, 'a') + R"(","sig":")" + std::string(128, 'b') + R"(")";

    CHECK_FALSE(
        SyncInviteToken::fromTokenString(
            encodeTokenJson(R"({"v":1.66667e+112,"epoch":1,"expires_at":100,)" + baseFields + "}"))
            .has_value());
    CHECK_FALSE(
        SyncInviteToken::fromTokenString(
            encodeTokenJson(R"({"v":1,"epoch":1.66667e+112,"expires_at":100,)" + baseFields + "}"))
            .has_value());
    CHECK_FALSE(
        SyncInviteToken::fromTokenString(
            encodeTokenJson(R"({"v":1,"epoch":1,"expires_at":1.66667e+112,)" + baseFields + "}"))
            .has_value());
    CHECK_FALSE(SyncInviteToken::fromTokenString(
                    encodeTokenJson(R"({"v":1,"epoch":1,"expires_at":18446744073709551615,)" +
                                    baseFields + "}"))
                    .has_value());
}
