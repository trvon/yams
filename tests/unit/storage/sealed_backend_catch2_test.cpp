// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/memory_sync/key_policy.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/storage/mailbox_http_backend.h>
#include <yams/storage/sealed_backend.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace yams;
using namespace yams::storage;

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

std::string fromBytes(std::span<const std::byte> bytes) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

class InMemoryBackend final : public IStorageBackend {
public:
    Result<void> initialize(const BackendConfig&) override { return {}; }

    Result<void> store(std::string_view key, std::span<const std::byte> data) override {
        std::lock_guard lock(mu_);
        objects_[std::string(key)] = std::vector<std::byte>(data.begin(), data.end());
        return {};
    }

    Result<std::vector<std::byte>> retrieve(std::string_view key) const override {
        std::lock_guard lock(mu_);
        ++retrieveCount_;
        auto it = objects_.find(std::string(key));
        if (it == objects_.end()) {
            return Error{ErrorCode::NotFound, "not found"};
        }
        return it->second;
    }

    Result<bool> exists(std::string_view key) const override {
        std::lock_guard lock(mu_);
        return objects_.contains(std::string(key));
    }

    Result<void> remove(std::string_view key) override {
        std::lock_guard lock(mu_);
        objects_.erase(std::string(key));
        return {};
    }

    Result<std::vector<std::string>> list(std::string_view prefix = "") const override {
        std::lock_guard lock(mu_);
        std::vector<std::string> out;
        for (const auto& [k, _] : objects_) {
            if (k.starts_with(prefix)) {
                out.push_back(k);
            }
        }
        return out;
    }

    Result<ObjectListPage> listPage(std::string_view prefix, std::optional<std::string_view> cursor,
                                    std::size_t limit) const override {
        std::lock_guard lock(mu_);
        ObjectListPage page;
        const std::size_t effectiveLimit = std::max<std::size_t>(limit, 1);
        for (const auto& [k, _] : objects_) {
            if (!k.starts_with(prefix)) {
                continue;
            }
            if (cursor && !cursor->empty() && k <= *cursor) {
                continue;
            }
            if (page.keys.size() < effectiveLimit) {
                page.keys.push_back(k);
            } else {
                page.nextCursor = page.keys.back();
                break;
            }
        }
        return page;
    }

    Result<::yams::StorageStats> getStats() const override {
        std::lock_guard lock(mu_);
        ::yams::StorageStats stats{};
        stats.totalObjects = objects_.size();
        for (const auto& [_, v] : objects_) {
            stats.totalBytes += v.size();
        }
        return stats;
    }

    std::future<Result<void>> storeAsync(std::string_view key,
                                         std::span<const std::byte> data) override {
        std::promise<Result<void>> p;
        p.set_value(store(key, data));
        return p.get_future();
    }

    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view key) const override {
        std::promise<Result<std::vector<std::byte>>> p;
        p.set_value(retrieve(key));
        return p.get_future();
    }

    std::string getType() const override { return "in-memory"; }
    bool isRemote() const override { return false; }
    Result<void> flush() override { return {}; }

    // Test inspection helpers
    std::map<std::string, std::vector<std::byte>> snapshot() const {
        std::lock_guard lock(mu_);
        return objects_;
    }

    bool flipBit(const std::string& rawKey, std::size_t offset) {
        std::lock_guard lock(mu_);
        auto it = objects_.find(rawKey);
        if (it == objects_.end() || offset >= it->second.size()) {
            return false;
        }
        it->second[offset] ^= std::byte{0x01};
        return true;
    }

    std::size_t retrieveCount() const {
        std::lock_guard lock(mu_);
        return retrieveCount_;
    }

    void resetRetrieveCount() {
        std::lock_guard lock(mu_);
        retrieveCount_ = 0;
    }

private:
    mutable std::mutex mu_;
    mutable std::size_t retrieveCount_{0};
    std::map<std::string, std::vector<std::byte>> objects_;
};

SealedBackendConfig makeTestConfig() {
    SealedBackendConfig cfg;
    for (std::size_t i = 0; i < cfg.nameKey.size(); ++i) {
        cfg.nameKey[i] = static_cast<std::uint8_t>(0x10 + i);
    }
    for (std::size_t i = 0; i < cfg.mailboxId.size(); ++i) {
        cfg.mailboxId[i] = static_cast<std::uint8_t>(0xa0 + i);
    }
    for (std::size_t i = 0; i < cfg.initialChainKey.size(); ++i) {
        cfg.initialChainKey[i] = static_cast<std::uint8_t>(0x50 + i);
    }
    cfg.keyEpoch = 7;
    return cfg;
}

} // namespace

TEST_CASE("SealedBackend round-trip store/retrieve/exists/remove and Padme padding",
          "[storage][sealed]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    const auto indexPayload = toBytes("short index record");
    REQUIRE(sealed.store("index/doc-alpha/abcdef1234", indexPayload).has_value());
    REQUIRE(sealed.exists("index/doc-alpha/abcdef1234").value());

    const auto fetched = sealed.retrieve("index/doc-alpha/abcdef1234");
    REQUIRE(fetched.has_value());
    CHECK(fromBytes(fetched.value()) == "short index record");

    // Verify 1 KiB Padme floor is applied to index/ keys in the raw inner backend.
    const auto sealedIndexKey = sealed.sealKey("index/doc-alpha/abcdef1234");
    REQUIRE(sealedIndexKey.has_value());
    const auto rawIndex = inner->retrieve(sealedIndexKey.value());
    REQUIRE(rawIndex.has_value());
    CHECK(rawIndex.value().size() >=
          SealedBackend::kHeaderSize + 16 + SealedBackend::kIndexFloorBytes);

    // Verify empty payload and larger blob payload (<=12% Padme overhead).
    REQUIRE(sealed.store("blob/empty", {}).has_value());
    const auto emptyOut = sealed.retrieve("blob/empty");
    REQUIRE(emptyOut.has_value());
    CHECK(emptyOut.value().empty());

    std::string largeText(5000, 'Z');
    REQUIRE(sealed.storeAsync("blob/large", toBytes(largeText)).get().has_value());
    const auto largeOut = sealed.retrieveAsync("blob/large").get();
    REQUIRE(largeOut.has_value());
    CHECK(fromBytes(largeOut.value()) == largeText);

    const auto sealedLargeKey = sealed.sealKey("blob/large");
    REQUIRE(sealedLargeKey.has_value());
    const auto rawLarge = inner->retrieve(sealedLargeKey.value());
    REQUIRE(rawLarge.has_value());
    const std::size_t paddedPayloadBytes =
        rawLarge.value().size() - SealedBackend::kHeaderSize - 16;
    CHECK(paddedPayloadBytes >= largeText.size());
    CHECK(paddedPayloadBytes <= (largeText.size() * 112) / 100);

    // Remove and verify absence.
    REQUIRE(sealed.remove("blob/empty").has_value());
    CHECK_FALSE(sealed.exists("blob/empty").value());
    CHECK(sealed.retrieve("blob/empty").error().code == ErrorCode::NotFound);
}

TEST_CASE("SealedBackend preserves prefix pagination in listPage", "[storage][sealed]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    const std::set<std::string> expectedIndexKeys = {
        "index/k1/hash1", "index/k2/hash2", "index/k3/hash3", "index/k4/hash4", "index/k5/hash5",
    };
    for (const auto& k : expectedIndexKeys) {
        REQUIRE(sealed.store(k, toBytes("envelope-" + k)).has_value());
    }
    REQUIRE(sealed.store("blob/b1", toBytes("blob-1")).has_value());
    REQUIRE(sealed.store("checkpoint/peer-a", toBytes("cp-1")).has_value());

    std::set<std::string> seen;
    std::optional<std::string> cursor;
    int pages = 0;
    do {
        auto pageRes = sealed.listPage(
            "index/", cursor ? std::optional<std::string_view>{*cursor} : std::nullopt, 2);
        REQUIRE(pageRes.has_value());
        CHECK(pageRes.value().keys.size() <= 2);
        for (const auto& k : pageRes.value().keys) {
            CHECK(k.starts_with("index/"));
            seen.insert(k);
        }
        cursor = pageRes.value().nextCursor;
        ++pages;
        REQUIRE(pages <= 10);
    } while (cursor.has_value());

    CHECK(pages == 3);
    CHECK(seen == expectedIndexKeys);
}

TEST_CASE("SealedBackend seals worst-case 1024-byte logical keys within S3 limit",
          "[storage][sealed]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    // 1,024-byte user key: "user/" (5) + 1,019-byte segment (>256 -> MAC-compacted).
    const std::string maxUserKey =
        "user/" + std::string(yams::memory_sync::kMaxLogicalKeyBytes - 5, 'x');
    REQUIRE(maxUserKey.size() == yams::memory_sync::kMaxLogicalKeyBytes);

    const auto sealedUserKey = sealed.sealKey(maxUserKey);
    REQUIRE(sealedUserKey.has_value());
    CHECK(sealedUserKey.value().size() <= SealedBackend::kMaxSealedKeyBytes);

    REQUIRE(sealed.store(maxUserKey, toBytes("max-key-payload")).has_value());
    const auto fetched = sealed.retrieve(maxUserKey);
    REQUIRE(fetched.has_value());
    CHECK(fromBytes(fetched.value()) == "max-key-payload");

    const auto listed = sealed.list("user/");
    REQUIRE(listed.has_value());
    REQUIRE(listed.value().size() == 1);
    CHECK(listed.value()[0] == maxUserKey);

    // 1,024-byte index key: "index/" (6) + 953-byte logical segment + "/" (1) + 64-byte sha256.
    const std::string maxIndexKey = "index/" + std::string(953, 'y') + "/" + std::string(64, 'a');
    REQUIRE(maxIndexKey.size() == yams::memory_sync::kMaxLogicalKeyBytes);
    const auto sealedIndexKey = sealed.sealKey(maxIndexKey);
    REQUIRE(sealedIndexKey.has_value());
    CHECK(sealedIndexKey.value().size() <= SealedBackend::kMaxSealedKeyBytes);

    // Pathological key with many short segments that would exceed 1,024 bytes when sealed.
    std::string tooManySegments;
    for (int i = 0; i < 60; ++i) {
        if (i > 0) {
            tooManySegments.push_back('/');
        }
        tooManySegments += "seg";
    }
    const auto oversized = sealed.sealKey(tooManySegments);
    REQUIRE_FALSE(oversized.has_value());
    CHECK(oversized.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("SealedBackend rejects cross-depth segment swaps and tampered ciphertext",
          "[storage][sealed][security]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    const auto sk = sealed.sealKey("index/doc-1");
    REQUIRE(sk.has_value());

    // Split <mbox>/<seg0>/<seg1> and swap seg0 <-> seg1.
    const std::string& full = sk.value();
    const std::size_t firstSlash = full.find('/');
    const std::size_t secondSlash = full.find('/', firstSlash + 1);
    REQUIRE(firstSlash != std::string::npos);
    REQUIRE(secondSlash != std::string::npos);

    const std::string mbox = full.substr(0, firstSlash + 1);
    const std::string seg0 = full.substr(firstSlash + 1, secondSlash - (firstSlash + 1));
    const std::string seg1 = full.substr(secondSlash + 1);
    const std::string swapped = mbox + seg1 + "/" + seg0;

    const auto unsealedSwapped = sealed.unsealKey(swapped);
    REQUIRE_FALSE(unsealedSwapped.has_value());
    CHECK(unsealedSwapped.error().code == ErrorCode::InvalidData);

    // Store an object, flip 1 bit in its raw ciphertext, and verify retrieval fails.
    REQUIRE(sealed.store("blob/integrity-test", toBytes("authentic-data")).has_value());
    const auto rawKey = sealed.sealKey("blob/integrity-test").value();
    REQUIRE(inner->flipBit(rawKey, SealedBackend::kHeaderSize + 2));

    const auto tampered = sealed.retrieve("blob/integrity-test");
    REQUIRE_FALSE(tampered.has_value());
    CHECK(tampered.error().code == ErrorCode::InvalidData);
}

TEST_CASE("SealedBackend HKDF forward-secure ratchet advances, rewrites checkpoints, and rejects "
          "retired steps",
          "[storage][sealed][security]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    CHECK(sealed.writeRatchetStep() == 0);
    REQUIRE(sealed.store("index/old/0001", toBytes("old-step-0")).has_value());
    CHECK(sealed.writeRatchetStep() == 1);

    REQUIRE(sealed.store("checkpoint/peer-a", toBytes("checkpoint-v1")).has_value());
    CHECK(sealed.writeRatchetStep() == 2);

    // Rewritable checkpoint advances ratchet step again.
    REQUIRE(sealed.store("checkpoint/peer-a", toBytes("checkpoint-v2")).has_value());
    CHECK(sealed.writeRatchetStep() == 3);

    // Reading checkpoint-v2 (step 2) advances read ratchet through steps 0, 1, 2.
    const auto cp = sealed.retrieve("checkpoint/peer-a");
    REQUIRE(cp.has_value());
    CHECK(fromBytes(cp.value()) == "checkpoint-v2");
    CHECK(sealed.readRatchetStep() == 3);

    // Explicitly retire steps < 2 (zeroizing cached MK_0 and MK_1).
    sealed.retireReadRatchetBelow(2);

    // Step 2 object remains readable; retired step 0 object MUST fail decryption.
    CHECK(fromBytes(sealed.retrieve("checkpoint/peer-a").value()) == "checkpoint-v2");
    const auto retiredRead = sealed.retrieve("index/old/0001");
    REQUIRE_FALSE(retiredRead.has_value());
    CHECK(retiredRead.error().code == ErrorCode::InvalidData);
}

TEST_CASE("SealedBackend leaks zero plaintext key segments or payload substrings",
          "[storage][sealed][security]") {
    auto inner = std::make_shared<InMemoryBackend>();
    SealedBackend sealed(inner, makeTestConfig());

    REQUIRE(sealed.store("index/secret-doc-name/deadbeef", toBytes("TOP-SECRET-MEMORY-PAYLOAD"))
                .has_value());
    REQUIRE(sealed.store("checkpoint/peer-alpha", toBytes("PRIVATE-CHECKPOINT-STATE")).has_value());

    const auto snap = inner->snapshot();
    REQUIRE(snap.size() == 2);

    const std::vector<std::string> forbidden = {
        "index",
        "checkpoint",
        "secret-doc-name",
        "deadbeef",
        "peer-alpha",
        "TOP-SECRET-MEMORY-PAYLOAD",
        "PRIVATE-CHECKPOINT-STATE",
    };

    for (const auto& [rawKey, rawVal] : snap) {
        CHECK(rawKey.starts_with(sealed.mailboxPrefix()));
        const std::string rawValStr = fromBytes(rawVal);
        for (const auto& needle : forbidden) {
            CHECK(rawKey.find(needle) == std::string::npos);
            CHECK(rawValStr.find(needle) == std::string::npos);
        }
    }
}

TEST_CASE("MailboxHttpBackend SigV4 canonical request and signature are deterministic",
          "[storage][mailbox]") {
    const auto payload = toBytes("hello-mailbox");
    const std::vector<std::pair<std::string, std::string>> query = {
        {"prefix", "mbox/index/"},
        {"list-type", "2"},
        {"max-keys", "100"},
    };

    const auto s1Res = MailboxHttpBackend::signSigV4Request(
        "GET", "/yams-bucket", query, "127.0.0.1:9000", payload, "us-east-1",
        "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20260412T120000Z",
        "20260412");
    REQUIRE(s1Res.has_value());
    const auto& s1 = s1Res.value();

    const auto s2Res = MailboxHttpBackend::signSigV4Request(
        "GET", "/yams-bucket", query, "127.0.0.1:9000", payload, "us-east-1",
        "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20260412T120000Z",
        "20260412");
    REQUIRE(s2Res.has_value());
    const auto& s2 = s2Res.value();

    CHECK(s1.canonicalQuery == "list-type=2&max-keys=100&prefix=mbox%2Findex%2F");
    CHECK(s1.canonicalRequest == s2.canonicalRequest);
    CHECK(s1.stringToSign == s2.stringToSign);
    CHECK(s1.signature == s2.signature);
    CHECK(s1.signature.size() == 64);
    CHECK(s1.authorizationHeader ==
          "Authorization: AWS4-HMAC-SHA256 "
          "Credential=AKIAIOSFODNN7EXAMPLE/20260412/us-east-1/s3/aws4_request, "
          "SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" +
              s1.signature);

    // Changing payload or secret key must produce a different signature.
    const auto sDifferentPayloadRes = MailboxHttpBackend::signSigV4Request(
        "GET", "/yams-bucket", query, "127.0.0.1:9000", toBytes("other-mailbox"), "us-east-1",
        "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20260412T120000Z",
        "20260412");
    REQUIRE(sDifferentPayloadRes.has_value());
    CHECK(sDifferentPayloadRes.value().signature != s1.signature);

    const auto sDifferentSecretRes = MailboxHttpBackend::signSigV4Request(
        "GET", "/yams-bucket", query, "127.0.0.1:9000", payload, "us-east-1",
        "AKIAIOSFODNN7EXAMPLE", "different-secret", "20260412T120000Z", "20260412");
    REQUIRE(sDifferentSecretRes.has_value());
    CHECK(sDifferentSecretRes.value().signature != s1.signature);
}

TEST_CASE("MailboxHttpBackend ListObjectsV2 XML parser handles pagination and escaping",
          "[storage][mailbox]") {
    constexpr std::string_view kTruncatedXml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>yams-bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok-page-2&amp;more</NextContinuationToken>
  <Contents><Key>mbox/a&amp;b</Key></Contents>
  <Contents><Key>mbox/c&lt;d&gt;</Key></Contents>
</ListBucketResult>)";

    const auto page1 = MailboxHttpBackend::parseListObjectsV2Xml(kTruncatedXml);
    REQUIRE(page1.has_value());
    REQUIRE(page1.value().keys.size() == 2);
    CHECK(page1.value().keys[0] == "mbox/a&b");
    CHECK(page1.value().keys[1] == "mbox/c<d>");
    REQUIRE(page1.value().nextCursor.has_value());
    CHECK(*page1.value().nextCursor == "tok-page-2&more");

    constexpr std::string_view kFinalXml = R"(<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>yams-bucket</Name>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>mbox/last</Key></Contents>
</ListBucketResult>)";

    const auto page2 = MailboxHttpBackend::parseListObjectsV2Xml(kFinalXml);
    REQUIRE(page2.has_value());
    REQUIRE(page2.value().keys.size() == 1);
    CHECK(page2.value().keys[0] == "mbox/last");
    CHECK_FALSE(page2.value().nextCursor.has_value());

    const auto bad =
        MailboxHttpBackend::parseListObjectsV2Xml("<Error><Code>AccessDenied</Code></Error>");
    REQUIRE_FALSE(bad.has_value());
    CHECK(bad.error().code == ErrorCode::InvalidData);
}

TEST_CASE("MemorySyncLoop over SealedBackend skips redundant index retrieves on resync",
          "[storage][sealed][memory-sync]") {
    auto inner = std::make_shared<InMemoryBackend>();
    const auto cfg = makeTestConfig();
    SealedBackend writerBackend(inner, cfg);
    SealedBackend readerBackend(inner, cfg);

    yams::memory_sync::MemorySyncLoop writer{writerBackend, "writer-node"};
    for (int i = 0; i < 5; ++i) {
        REQUIRE(
            writer
                .publish("user/item-" + std::to_string(i), toBytes("payload-" + std::to_string(i)))
                .has_value());
    }

    // Exclusive backend: no external writer can overwrite keys between sweeps, so
    // already-verified content-addressed envelopes can be served from the bounded cache.
    yams::memory_sync::MemorySyncLoop reader{
        readerBackend,
        "reader-node",
        "local-test-corpus",
        1,
        false,
        {},
        yams::memory_sync::MemorySyncControl{.exclusiveBackend = true}};

    // Initial sync fetches all 5 index envelopes + 5 blobs.
    inner->resetRetrieveCount();
    auto merged1 = reader.syncFully();
    REQUIRE(merged1.has_value());
    CHECK(merged1.value().size() == 5);
    const std::size_t initialRetrieves = inner->retrieveCount();
    CHECK(initialRetrieves >= 10);

    // Second sync with no remote changes skips all 5 already-verified index retrieves.
    inner->resetRetrieveCount();
    auto merged2 = reader.syncFully();
    REQUIRE(merged2.has_value());
    CHECK(merged2.value().size() == 5);
    CHECK(inner->retrieveCount() == 0);

    // Publishing 1 new key through the exclusive loop updates its state without
    // re-fetching any of the 5 prior index envelopes.
    inner->resetRetrieveCount();
    REQUIRE(reader.publish("user/item-5", toBytes("payload-5")).has_value());
    auto merged3 = reader.syncFully();
    REQUIRE(merged3.has_value());
    CHECK(merged3.value().size() == 6);
    CHECK(inner->retrieveCount() <= 3);

    // Shared (non-exclusive) backend must NOT skip retrieve on subsequent sweeps, so
    // overwrites or corruption at an existing key cannot bypass digest/auth checks.
    yams::memory_sync::MemorySyncLoop sharedReader{
        readerBackend,
        "shared-reader-node",
        "local-test-corpus",
        1,
        false,
        {},
        yams::memory_sync::MemorySyncControl{.exclusiveBackend = false}};
    REQUIRE(sharedReader.syncFully().has_value());
    inner->resetRetrieveCount();
    REQUIRE(sharedReader.syncFully().has_value());
    CHECK(inner->retrieveCount() >= 6);
}

TEST_CASE("SealedBackend compacted segments (>256 bytes) remain discoverable across restarts",
          "[storage][sealed]") {
    auto inner = std::make_shared<InMemoryBackend>();
    const std::string longSegment(300, 'x');
    const std::string logicalKey = "index/" + longSegment + "/entry-1";

    {
        SealedBackend writer(inner, makeTestConfig());
        REQUIRE(writer.store(logicalKey, toBytes("long-key-payload")).has_value());
    }

    // Fresh SealedBackend instance (simulating process restart) has an empty in-memory
    // compactedSegments map and must recover the long segment from the persisted segmap.
    SealedBackend reader(inner, makeTestConfig());
    auto listed = reader.list("index/");
    REQUIRE(listed.has_value());
    REQUIRE(listed.value().size() == 1);
    CHECK(listed.value()[0] == logicalKey);

    auto paged = reader.listPage("index/", std::nullopt, 10);
    REQUIRE(paged.has_value());
    REQUIRE(paged.value().keys.size() == 1);
    CHECK(paged.value().keys[0] == logicalKey);

    auto loaded = reader.retrieve(logicalKey);
    REQUIRE(loaded.has_value());
    CHECK(fromBytes(loaded.value()) == "long-key-payload");
}

TEST_CASE("MailboxHttpBackend rejects zero listPage limit", "[storage][mailbox]") {
    MailboxHttpBackend::Config cfg;
    cfg.endpoint = "http://127.0.0.1:1";
    cfg.bucket = "test-bucket";
    MailboxHttpBackend backend(cfg);

    auto res = backend.listPage("", std::nullopt, 0);
    REQUIRE_FALSE(res.has_value());
    CHECK(res.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("SealedBackend forged high-ratchetStep ciphertext does not advance read ratchet",
          "[storage][sealed][security]") {
    auto inner = std::make_shared<InMemoryBackend>();
    const auto cfg = makeTestConfig();
    SealedBackend sealed(inner, cfg);

    REQUIRE(sealed.store("blob/legit-0", toBytes("authentic-step-0")).has_value());
    CHECK(sealed.readRatchetStep() == 0);

    auto makeForgedPayload = [&](std::uint32_t forgedStep) {
        std::vector<std::byte> forged(SealedBackend::kHeaderSize + 32, std::byte{0xAB});
        forged[0] = std::byte{SealedBackend::kFormatVersion};
        forged[1] = static_cast<std::byte>((cfg.keyEpoch >> 24) & 0xffu);
        forged[2] = static_cast<std::byte>((cfg.keyEpoch >> 16) & 0xffu);
        forged[3] = static_cast<std::byte>((cfg.keyEpoch >> 8) & 0xffu);
        forged[4] = static_cast<std::byte>(cfg.keyEpoch & 0xffu);
        forged[5] = static_cast<std::byte>((forgedStep >> 24) & 0xffu);
        forged[6] = static_cast<std::byte>((forgedStep >> 16) & 0xffu);
        forged[7] = static_cast<std::byte>((forgedStep >> 8) & 0xffu);
        forged[8] = static_cast<std::byte>(forgedStep & 0xffu);
        forged[21] = std::byte{0};
        forged[22] = std::byte{0};
        forged[23] = std::byte{0};
        forged[24] = std::byte{16};
        return forged;
    };

    const auto forgedKey = sealed.sealKey("blob/forged-high-step");
    REQUIRE(forgedKey.has_value());
    REQUIRE(inner->store(forgedKey.value(), makeForgedPayload(2500)).has_value());

    auto bad = sealed.retrieve("blob/forged-high-step");
    REQUIRE_FALSE(bad.has_value());
    CHECK(bad.error().code == ErrorCode::InvalidData);
    CHECK(sealed.readRatchetStep() == 0);

    REQUIRE(
        inner
            ->store(forgedKey.value(), makeForgedPayload(std::numeric_limits<std::uint32_t>::max()))
            .has_value());
    auto maxStepBad = sealed.retrieve("blob/forged-high-step");
    REQUIRE_FALSE(maxStepBad.has_value());
    CHECK(maxStepBad.error().code == ErrorCode::InvalidData);
    CHECK(sealed.readRatchetStep() == 0);

    // Authentic step-0 object must still decrypt cleanly and advance readRatchetStep to 1.
    auto legit = sealed.retrieve("blob/legit-0");
    REQUIRE(legit.has_value());
    CHECK(fromBytes(legit.value()) == "authentic-step-0");
    CHECK(sealed.readRatchetStep() == 1);
}
