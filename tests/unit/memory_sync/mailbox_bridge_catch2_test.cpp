// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <yams/memory_sync/mailbox_bridge.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/storage_backend.h>

using namespace yams::memory_sync;

namespace {

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

std::string fromBytes(const std::vector<std::byte>& data) {
    return std::string(reinterpret_cast<const char*>(data.data()), data.size());
}

struct TestWriterKey {
    std::string privatePem;
    std::string publicPem;
};

TestWriterKey generateKey() {
    auto generated = generateWriterKeyPair();
    REQUIRE(generated.has_value());
    return TestWriterKey{std::move(generated.value().privateKeyPem),
                         std::move(generated.value().publicKeyPem)};
}

std::shared_ptr<const WriterAuthenticator> makeAuth(std::string writerId, std::string keyId,
                                                    const TestWriterKey& localKey,
                                                    std::vector<TrustedWriterKey> trusted,
                                                    std::string corpusId = "bridge-corpus",
                                                    std::uint64_t epoch = 1) {
    WriterAuthConfig config;
    config.required = true;
    config.localWriterId = std::move(writerId);
    config.localKeyId = std::move(keyId);
    config.localPrivateKeyPem = localKey.privatePem;
    config.trustedKeys = std::move(trusted);
    auto auth = WriterAuthenticator::create(std::move(config), std::move(corpusId), epoch);
    REQUIRE(auth.has_value());
    return auth.value();
}

/// Thread-safe in-memory IStorageBackend with call counters for mailbox assertions.
class CountingMemoryBackend final : public yams::storage::IStorageBackend {
public:
    explicit CountingMemoryBackend(bool remote = true) : remote_(remote) {}

    yams::Result<void> initialize(const yams::storage::BackendConfig&) override { return {}; }

    yams::Result<void> store(std::string_view key, std::span<const std::byte> data) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (key == "head" && failHeadStores_) {
            return yams::Error{yams::ErrorCode::NetworkError, "injected head store failure"};
        }
        objects_[std::string(key)] = std::vector<std::byte>(data.begin(), data.end());
        ++totalStores_;
        if (key.starts_with("index/")) {
            ++indexStores_;
        } else if (key.starts_with("blob/")) {
            ++blobStores_;
        } else if (key == "head") {
            ++headStores_;
        }
        return {};
    }

    yams::Result<std::vector<std::byte>> retrieve(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (key == "head") {
            ++headRetrieves_;
        }
        const auto it = objects_.find(std::string(key));
        if (it == objects_.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "object not found"};
        }
        return it->second;
    }

    yams::Result<bool> exists(std::string_view key) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return objects_.contains(std::string(key));
    }

    yams::Result<void> remove(std::string_view key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        objects_.erase(std::string(key));
        return {};
    }

    yams::Result<std::vector<std::string>> list(std::string_view prefix = "") const override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<std::string> out;
        for (const auto& [k, _] : objects_) {
            if (prefix.empty() || k.starts_with(prefix)) {
                out.push_back(k);
            }
        }
        return out;
    }

    yams::Result<yams::storage::ObjectListPage> listPage(std::string_view prefix,
                                                         std::optional<std::string_view> cursor,
                                                         std::size_t limit) const override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (prefix.starts_with("index/")) {
            ++listPageIndexCalls_;
        }
        yams::storage::ObjectListPage page;
        auto it = cursor && !cursor->empty() ? objects_.upper_bound(std::string(*cursor))
                                             : objects_.lower_bound(std::string(prefix));
        for (; it != objects_.end(); ++it) {
            if (!prefix.empty() && !it->first.starts_with(prefix)) {
                break;
            }
            if (page.keys.size() == limit) {
                page.nextCursor = page.keys.back();
                break;
            }
            page.keys.push_back(it->first);
        }
        return page;
    }

    yams::Result<yams::StorageStats> getStats() const override { return yams::StorageStats{}; }

    std::future<yams::Result<void>> storeAsync(std::string_view key,
                                               std::span<const std::byte> data) override {
        std::promise<yams::Result<void>> p;
        p.set_value(store(key, data));
        return p.get_future();
    }

    std::future<yams::Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view key) const override {
        std::promise<yams::Result<std::vector<std::byte>>> p;
        p.set_value(retrieve(key));
        return p.get_future();
    }

    std::string getType() const override { return "counting-memory"; }
    bool isRemote() const override { return remote_; }
    yams::Result<void> flush() override { return {}; }

    std::size_t indexStores() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return indexStores_;
    }
    std::size_t blobStores() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return blobStores_;
    }
    std::size_t headStores() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return headStores_;
    }
    std::size_t headRetrieves() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return headRetrieves_;
    }
    std::size_t listPageIndexCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return listPageIndexCalls_;
    }
    void setFailHeadStores(bool fail) {
        std::lock_guard<std::mutex> lock(mutex_);
        failHeadStores_ = fail;
    }

private:
    bool remote_{true};
    bool failHeadStores_{false};
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<std::byte>> objects_;
    std::size_t totalStores_{0};
    std::size_t indexStores_{0};
    std::size_t blobStores_{0};
    std::size_t headStores_{0};
    mutable std::size_t headRetrieves_{0};
    mutable std::size_t listPageIndexCalls_{0};
};

} // namespace

TEST_CASE("MailboxBridge bridges Direct Peer A <-> Hub H <-> Mailbox M <-> Offline Peer B",
          "[memory_sync][mailbox_bridge]") {
    const auto keyH = generateKey();
    const auto keyA = generateKey();
    const auto keyB = generateKey();

    const std::vector<TrustedWriterKey> trusted = {
        TrustedWriterKey{.writerId = "hub-H", .keyId = "kH", .publicKeyPem = keyH.publicPem},
        TrustedWriterKey{.writerId = "peer-A", .keyId = "kA", .publicKeyPem = keyA.publicPem},
        TrustedWriterKey{.writerId = "peer-B", .keyId = "kB", .publicKeyPem = keyB.publicPem},
    };

    auto authH = makeAuth("hub-H", "kH", keyH, trusted);
    auto authA = makeAuth("peer-A", "kA", keyA, trusted);
    auto authB = makeAuth("peer-B", "kB", keyB, trusted);

    CountingMemoryBackend storeH(/*remote=*/false);
    CountingMemoryBackend storeA(/*remote=*/false);
    CountingMemoryBackend storeB(/*remote=*/false);
    auto mailboxM = std::make_shared<CountingMemoryBackend>(/*remote=*/true);

    MemorySyncControl exclusiveControl;
    exclusiveControl.exclusiveBackend = true;

    MemorySyncLoop loopH(storeH, "hub-H", "bridge-corpus", 1, false, {}, exclusiveControl, {},
                         authH);
    MemorySyncLoop loopA(storeA, "peer-A", "bridge-corpus", 1, false, {}, exclusiveControl, {},
                         authA);
    MemorySyncLoop loopB(storeB, "peer-B", "bridge-corpus", 1, false, {}, exclusiveControl, {},
                         authB);

    MailboxBridge bridgeH(loopH, mailboxM);
    MailboxBridge bridgeB(loopB, mailboxM);

    // Step 1: Offline Peer B writes R_B and pushes to Mailbox M.
    REQUIRE(loopB.publish("document/from-b", toBytes("hello from offline peer B")).has_value());
    auto pushB1 = bridgeB.pushToMailbox();
    REQUIRE(pushB1.has_value());
    CHECK(pushB1.value().deltasUploaded == 1);
    CHECK(pushB1.value().blobsUploaded == 1);
    CHECK(pushB1.value().headUpdated);
    CHECK(mailboxM->indexStores() == 1);

    auto headAfterB = mailboxM->retrieve("head");
    REQUIRE(headAfterB.has_value());
    CHECK(headAfterB.value().size() <= 128);

    // Capture Peer B's original Ed25519 signature for verbatim verification later.
    auto exportBOriginal = loopB.exportLocalDeltasAfter(VersionVector{}, 16);
    REQUIRE(exportBOriginal.has_value());
    REQUIRE(exportBOriginal.value().deltas.size() == 1);
    const std::string originalSigB = exportBOriginal.value().deltas[0].record.signature;
    REQUIRE_FALSE(originalSigB.empty());

    // Step 2: Hub H pulls R_B from Mailbox M, then pushes — must produce 0 re-uploads!
    auto pullH1 = bridgeH.pullFromMailbox();
    REQUIRE(pullH1.has_value());
    CHECK_FALSE(pullH1.value().headFastPathHit);
    CHECK(pullH1.value().deltasFetched == 1);
    CHECK(pullH1.value().deltasApplied == 1);
    CHECK(pullH1.value().deltasQuarantined == 0);
    CHECK(loopH.currentVersion().get("peer-B") == 1);

    const std::string hashRB = MemorySyncLoop::hashContent(
        MemorySyncLoop::serialize(exportBOriginal.value().deltas[0].record));
    CHECK(bridgeH.ingressSourceOf(hashRB) == IngressSource::Mailbox);

    auto pushH1 = bridgeH.pushToMailbox();
    REQUIRE(pushH1.has_value());
    CHECK(pushH1.value().deltasUploaded == 0);
    CHECK_FALSE(pushH1.value().headUpdated);
    CHECK(mailboxM->indexStores() == 1);

    // Step 3: Hub H exports R_B to Direct Peer A (preserving Peer B's original signature, 0
    // re-signs).
    auto hubToA = loopH.exportAllDeltasAfter(loopA.currentVersion(), 16);
    REQUIRE(hubToA.has_value());
    REQUIRE(hubToA.value().deltas.size() == 1);
    CHECK(hubToA.value().deltas[0].record.origin == "peer-B");
    CHECK(hubToA.value().deltas[0].record.signingKeyId == "kB");
    CHECK(hubToA.value().deltas[0].record.signature == originalSigB);

    auto applyA1 = loopA.applyDeltas(hubToA.value().deltas);
    REQUIRE(applyA1.has_value());
    CHECK(applyA1.value().merged == 1);
    CHECK(applyA1.value().quarantined.empty());
    CHECK(loopA.currentVersion().get("peer-B") == 1);
    auto readAFromB = loopA.readCached("document/from-b");
    REQUIRE(readAFromB.has_value());
    CHECK(fromBytes(readAFromB.value()) == "hello from offline peer B");

    // Post-LAN Hub push must still produce 0 re-uploads of R_B to M.
    auto pushH2 = bridgeH.pushToMailbox();
    REQUIRE(pushH2.has_value());
    CHECK(pushH2.value().deltasUploaded == 0);
    CHECK(mailboxM->indexStores() == 1);

    // Step 4: Direct Peer A writes R_A (causally depends on R_B: vv={peer-A:1, peer-B:1})
    // and sends it to Hub H; Hub H pushes R_A to Mailbox M.
    REQUIRE(
        loopA.publish("document/from-a", toBytes("reply from peer A depending on B")).has_value());
    auto aToHub = loopA.exportAllDeltasAfter(loopH.currentVersion(), 16);
    REQUIRE(aToHub.has_value());
    REQUIRE(aToHub.value().deltas.size() == 1);
    CHECK(aToHub.value().deltas[0].record.origin == "peer-A");
    CHECK(aToHub.value().deltas[0].record.vv.get("peer-A") == 1);
    CHECK(aToHub.value().deltas[0].record.vv.get("peer-B") == 1);
    const std::string originalSigA = aToHub.value().deltas[0].record.signature;

    auto applyH2 = loopH.applyDeltas(aToHub.value().deltas);
    REQUIRE(applyH2.has_value());
    CHECK(applyH2.value().merged == 1);
    CHECK(applyH2.value().quarantined.empty());

    auto pushH3 = bridgeH.pushToMailbox();
    REQUIRE(pushH3.has_value());
    CHECK(pushH3.value().deltasUploaded == 1);
    CHECK(pushH3.value().blobsUploaded == 1);
    CHECK(pushH3.value().headUpdated);
    CHECK(mailboxM->indexStores() == 2); // Only R_B and R_A — zero duplicates.

    // Step 5: Offline Peer B wakes, pulls R_A from Mailbox M, and converges on {R_A, R_B}.
    auto pullB2 = bridgeB.pullFromMailbox();
    REQUIRE(pullB2.has_value());
    CHECK_FALSE(pullB2.value().headFastPathHit);
    CHECK(pullB2.value().deltasFetched == 1);
    CHECK(pullB2.value().deltasApplied == 1);
    CHECK(pullB2.value().deltasQuarantined == 0);
    CHECK(loopB.currentVersion().get("peer-A") == 1);
    CHECK(loopB.currentVersion().get("peer-B") == 1);

    auto readBFromA = loopB.readCached("document/from-a");
    REQUIRE(readBFromA.has_value());
    CHECK(fromBytes(readBFromA.value()) == "reply from peer A depending on B");

    // Verify Peer B preserves Peer A's original signature without re-signing.
    auto exportedFromB = loopB.exportAllDeltasAfter(VersionVector{}, 16);
    REQUIRE(exportedFromB.has_value());
    REQUIRE(exportedFromB.value().deltas.size() == 2);
    CHECK(exportedFromB.value().deltas[0].record.origin == "peer-B");
    CHECK(exportedFromB.value().deltas[0].record.signature == originalSigB);
    CHECK(exportedFromB.value().deltas[1].record.origin == "peer-A");
    CHECK(exportedFromB.value().deltas[1].record.signature == originalSigA);

    // Peer B push produces 0 re-uploads.
    auto pushB2 = bridgeB.pushToMailbox();
    REQUIRE(pushB2.has_value());
    CHECK(pushB2.value().deltasUploaded == 0);
    CHECK(mailboxM->indexStores() == 2);

    // Step 6: 3 idle pull ticks on BOTH Hub H and Peer B execute 0 listPage("index/") calls.
    const std::size_t listCallsBeforeIdle = mailboxM->listPageIndexCalls();
    for (int tick = 0; tick < 3; ++tick) {
        auto idleH = bridgeH.pullFromMailbox();
        REQUIRE(idleH.has_value());
        CHECK(idleH.value().headFastPathHit);
        CHECK(idleH.value().indexKeysScanned == 0);

        auto idleB = bridgeB.pullFromMailbox();
        REQUIRE(idleB.has_value());
        CHECK(idleB.value().headFastPathHit);
        CHECK(idleB.value().indexKeysScanned == 0);
    }
    CHECK(mailboxM->listPageIndexCalls() == listCallsBeforeIdle);
}

TEST_CASE("Multi-writer applyDeltas and exportAllDeltasAfter preserve causal topological order",
          "[memory_sync][mailbox_bridge]") {
    const auto keyA = generateKey();
    const auto keyM = generateKey();
    const auto keyZ = generateKey();
    const auto keyReader = generateKey();

    const std::vector<TrustedWriterKey> trusted = {
        TrustedWriterKey{.writerId = "peer-A", .keyId = "kA", .publicKeyPem = keyA.publicPem},
        TrustedWriterKey{.writerId = "peer-M", .keyId = "kM", .publicKeyPem = keyM.publicPem},
        TrustedWriterKey{.writerId = "peer-Z", .keyId = "kZ", .publicKeyPem = keyZ.publicPem},
        TrustedWriterKey{.writerId = "peer-R", .keyId = "kR", .publicKeyPem = keyReader.publicPem},
    };

    CountingMemoryBackend storeA(false), storeM(false), storeZ(false), storeR(false);
    MemorySyncControl ctrl;
    ctrl.exclusiveBackend = true;

    MemorySyncLoop loopA(storeA, "peer-A", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-A", "kA", keyA, trusted));
    MemorySyncLoop loopM(storeM, "peer-M", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-M", "kM", keyM, trusted));
    MemorySyncLoop loopZ(storeZ, "peer-Z", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-Z", "kZ", keyZ, trusted));
    MemorySyncLoop loopR(storeR, "peer-R", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-R", "kR", keyReader, trusted));

    // Build reverse-lexicographic causal chain: peer-Z -> peer-M -> peer-A
    // ("peer-A" < "peer-M" < "peer-Z", so naive lexicographic sort would fail!)
    REQUIRE(loopZ.publish("document/step-1", toBytes("from Z")).has_value());
    auto dZ = loopZ.exportLocalDeltasAfter(VersionVector{}, 16);
    REQUIRE(dZ.has_value());
    REQUIRE(loopM.applyDeltas(dZ.value().deltas).has_value());

    REQUIRE(loopM.publish("document/step-2", toBytes("from M after Z")).has_value());
    auto dM = loopM.exportLocalDeltasAfter(VersionVector{}, 16);
    REQUIRE(dM.has_value());
    REQUIRE(loopA.applyDeltas(dZ.value().deltas).has_value());
    REQUIRE(loopA.applyDeltas(dM.value().deltas).has_value());

    REQUIRE(loopA.publish("document/step-3", toBytes("from A after M and Z")).has_value());
    auto dA = loopA.exportLocalDeltasAfter(VersionVector{}, 16);
    REQUIRE(dA.has_value());

    // Pass batch to fresh replica loopR in strictly reverse causal order: [A, M, Z].
    std::vector<MemoryDelta> reversedBatch = {dA.value().deltas[0], dM.value().deltas[0],
                                              dZ.value().deltas[0]};
    auto applied = loopR.applyDeltas(reversedBatch);
    REQUIRE(applied.has_value());
    CHECK(applied.value().merged == 3);
    CHECK(applied.value().quarantined.empty());
    CHECK(loopR.currentVersion().get("peer-Z") == 1);
    CHECK(loopR.currentVersion().get("peer-M") == 1);
    CHECK(loopR.currentVersion().get("peer-A") == 1);

    // Paginated exportAllDeltasAfter(maxDeltas=1) must emit causally closed prefixes: Z, then M,
    // then A.
    VersionVector peerVv;
    auto page1 = loopR.exportAllDeltasAfter(peerVv, 1);
    REQUIRE(page1.has_value());
    REQUIRE(page1.value().deltas.size() == 1);
    CHECK(page1.value().hasMore);
    CHECK(page1.value().deltas[0].record.origin == "peer-Z");
    peerVv.observe("peer-Z", 1);

    auto page2 = loopR.exportAllDeltasAfter(peerVv, 1);
    REQUIRE(page2.has_value());
    REQUIRE(page2.value().deltas.size() == 1);
    CHECK(page2.value().hasMore);
    CHECK(page2.value().deltas[0].record.origin == "peer-M");
    peerVv.observe("peer-M", 1);

    auto page3 = loopR.exportAllDeltasAfter(peerVv, 1);
    REQUIRE(page3.has_value());
    REQUIRE(page3.value().deltas.size() == 1);
    CHECK_FALSE(page3.value().hasMore);
    CHECK(page3.value().deltas[0].record.origin == "peer-A");
}

TEST_CASE("MailboxBridge bounds pull batches by record count and byte budget",
          "[memory_sync][mailbox_bridge]") {
    const auto keyA = generateKey();
    const auto keyB = generateKey();
    const auto keyC = generateKey();
    const std::vector<TrustedWriterKey> trusted = {
        TrustedWriterKey{.writerId = "peer-A", .keyId = "kA", .publicKeyPem = keyA.publicPem},
        TrustedWriterKey{.writerId = "peer-B", .keyId = "kB", .publicKeyPem = keyB.publicPem},
        TrustedWriterKey{.writerId = "peer-C", .keyId = "kC", .publicKeyPem = keyC.publicPem},
    };

    CountingMemoryBackend storeA(false), storeB(false), storeC(false);
    auto mailboxM = std::make_shared<CountingMemoryBackend>(true);
    MemorySyncControl ctrl;
    ctrl.exclusiveBackend = true;

    MemorySyncLoop loopA(storeA, "peer-A", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-A", "kA", keyA, trusted));
    MemorySyncLoop loopB(storeB, "peer-B", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-B", "kB", keyB, trusted));
    MemorySyncLoop loopC(storeC, "peer-C", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-C", "kC", keyC, trusted));

    MailboxBridge bridgeA(loopA, mailboxM);
    for (int i = 0; i < 4; ++i) {
        REQUIRE(loopA
                    .publish("document/item-" + std::to_string(i),
                             toBytes(std::string(128, static_cast<char>('a' + i))))
                    .has_value());
    }
    auto pushA = bridgeA.pushToMailbox();
    REQUIRE(pushA.has_value());
    CHECK(pushA.value().deltasUploaded == 4);

    // Count-bounded pull: maxDeltasPerPull=2 must pull 2 per cycle without latching head early.
    MailboxBridgeConfig countBoundedCfg;
    countBoundedCfg.maxDeltasPerPull = 2;
    MailboxBridge bridgeB(loopB, mailboxM, countBoundedCfg);

    auto pullB1 = bridgeB.pullFromMailbox();
    REQUIRE(pullB1.has_value());
    CHECK_FALSE(pullB1.value().headFastPathHit);
    CHECK(pullB1.value().deltasFetched == 2);
    CHECK(pullB1.value().deltasApplied == 2);

    auto pullB2 = bridgeB.pullFromMailbox();
    REQUIRE(pullB2.has_value());
    CHECK_FALSE(pullB2.value().headFastPathHit);
    CHECK(pullB2.value().deltasFetched == 2);
    CHECK(pullB2.value().deltasApplied == 2);

    // Now that all 4 records are pulled cleanly, the next poll takes the head fast-path.
    auto pullB3 = bridgeB.pullFromMailbox();
    REQUIRE(pullB3.has_value());
    CHECK(pullB3.value().headFastPathHit);
    CHECK(loopB.currentVersion().get("peer-A") == 4);

    // Byte-bounded pull: small maxPullBytes forces incremental multi-cycle catch-up.
    MailboxBridgeConfig byteBoundedCfg;
    byteBoundedCfg.maxDeltasPerPull = 16;
    byteBoundedCfg.maxPullBytes = 256;
    MailboxBridge bridgeC(loopC, mailboxM, byteBoundedCfg);

    std::size_t cycles = 0;
    std::size_t totalApplied = 0;
    while (totalApplied < 4 && cycles < 10) {
        auto pull = bridgeC.pullFromMailbox();
        REQUIRE(pull.has_value());
        CHECK_FALSE(pull.value().headFastPathHit);
        CHECK(pull.value().deltasFetched <= 1);
        totalApplied += pull.value().deltasApplied;
        ++cycles;
    }
    CHECK(totalApplied == 4);
    CHECK(cycles >= 4);
    CHECK(loopC.currentVersion().get("peer-A") == 4);
}

TEST_CASE("MailboxBridge retries deferred head update after transient head write failure",
          "[memory_sync][mailbox_bridge]") {
    const auto keyA = generateKey();
    const std::vector<TrustedWriterKey> trusted = {
        TrustedWriterKey{.writerId = "peer-A", .keyId = "kA", .publicKeyPem = keyA.publicPem},
    };

    CountingMemoryBackend storeA(false);
    auto mailboxM = std::make_shared<CountingMemoryBackend>(true);
    MemorySyncControl ctrl;
    ctrl.exclusiveBackend = true;

    MemorySyncLoop loopA(storeA, "peer-A", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-A", "kA", keyA, trusted));
    MailboxBridge bridgeA(loopA, mailboxM);

    REQUIRE(loopA.publish("document/retry-head", toBytes("payload")).has_value());

    // Fail the head write after index/blob upload succeeds.
    mailboxM->setFailHeadStores(true);
    auto failedPush = bridgeA.pushToMailbox();
    REQUIRE_FALSE(failedPush.has_value());
    CHECK(mailboxM->indexStores() == 1);
    CHECK(mailboxM->headStores() == 0);
    auto headExistsBefore = mailboxM->exists("head");
    REQUIRE(headExistsBefore.has_value());
    CHECK_FALSE(headExistsBefore.value());

    // Next push with no new local writes must retry and succeed in writing head without
    // re-uploading the index object.
    mailboxM->setFailHeadStores(false);
    auto retryPush = bridgeA.pushToMailbox();
    REQUIRE(retryPush.has_value());
    CHECK(retryPush.value().deltasUploaded == 0);
    CHECK(retryPush.value().headUpdated);
    CHECK(mailboxM->indexStores() == 1);
    CHECK(mailboxM->headStores() == 1);
    auto headExistsAfter = mailboxM->exists("head");
    REQUIRE(headExistsAfter.has_value());
    CHECK(headExistsAfter.value());
}

TEST_CASE("MailboxBridge periodic full-scan fallback and remote-ahead head protection",
          "[memory_sync][mailbox_bridge]") {
    const auto keyA = generateKey();
    const auto keyB = generateKey();
    const std::vector<TrustedWriterKey> trusted = {
        TrustedWriterKey{.writerId = "peer-A", .keyId = "kA", .publicKeyPem = keyA.publicPem},
        TrustedWriterKey{.writerId = "peer-B", .keyId = "kB", .publicKeyPem = keyB.publicPem},
    };

    CountingMemoryBackend storeA(false), storeB(false);
    auto mailboxM = std::make_shared<CountingMemoryBackend>(true);
    MemorySyncControl ctrl;
    ctrl.exclusiveBackend = true;

    MemorySyncLoop loopA(storeA, "peer-A", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-A", "kA", keyA, trusted));
    MemorySyncLoop loopB(storeB, "peer-B", "bridge-corpus", 1, false, {}, ctrl, {},
                         makeAuth("peer-B", "kB", keyB, trusted));

    MailboxBridge bridgeA(loopA, mailboxM);
    MailboxBridgeConfig periodicCfg;
    periodicCfg.headFastPathMaxConsecutive = 3;
    MailboxBridge bridgeB(loopB, mailboxM, periodicCfg);

    // Initial record pushed by A and pulled by B.
    REQUIRE(loopA.publish("document/first", toBytes("one")).has_value());
    REQUIRE(bridgeA.pushToMailbox().has_value());
    auto pull1 = bridgeB.pullFromMailbox();
    REQUIRE(pull1.has_value());
    CHECK(pull1.value().deltasApplied == 1);

    // Save the stale head, publish a second record via A, then overwrite head back to the stale
    // value to simulate a concurrent bridge clobbering head.
    auto staleHead = mailboxM->retrieve("head");
    REQUIRE(staleHead.has_value());

    REQUIRE(loopA.publish("document/second", toBytes("two")).has_value());
    REQUIRE(bridgeA.pushToMailbox().has_value());
    REQUIRE(mailboxM->store("head", staleHead.value()).has_value());

    // First 3 polls hit the head fast-path.
    for (int i = 0; i < 3; ++i) {
        auto fastPull = bridgeB.pullFromMailbox();
        REQUIRE(fastPull.has_value());
        CHECK(fastPull.value().headFastPathHit);
        CHECK(fastPull.value().deltasApplied == 0);
    }

    // 4th poll triggers the periodic full-scan fallback and discovers the hidden record.
    auto fallbackPull = bridgeB.pullFromMailbox();
    REQUIRE(fallbackPull.has_value());
    CHECK_FALSE(fallbackPull.value().headFastPathHit);
    CHECK(fallbackPull.value().deltasFetched == 1);
    CHECK(fallbackPull.value().deltasApplied == 1);
    auto recovered = loopB.readCached("document/second");
    REQUIRE(recovered.has_value());
    CHECK(fromBytes(recovered.value()) == "two");

    // Remote-ahead protection: if mailbox head advertises a larger record count, push must not
    // clobber it with a smaller local view.
    const std::string aheadHead = R"({"v":1,"d":")" + std::string(64, 'a') + R"(","n":99})";
    REQUIRE(mailboxM->store("head", toBytes(aheadHead)).has_value());
    REQUIRE(loopA.publish("document/third", toBytes("three")).has_value());
    auto pushWithAheadHead = bridgeA.pushToMailbox();
    REQUIRE(pushWithAheadHead.has_value());
    CHECK(pushWithAheadHead.value().deltasUploaded == 1);
    CHECK_FALSE(pushWithAheadHead.value().headUpdated);
    auto currentHead = mailboxM->retrieve("head");
    REQUIRE(currentHead.has_value());
    CHECK(fromBytes(currentHead.value()) == aheadHead);
}
