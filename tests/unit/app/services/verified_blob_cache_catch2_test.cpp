// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/app/services/verified_blob_cache.hpp>

#include <atomic>
#include <cstddef>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using yams::app::services::VerifiedBlobCache;

namespace {

std::shared_ptr<const std::vector<std::byte>> makeBlob(std::size_t n, std::byte fill) {
    return std::make_shared<const std::vector<std::byte>>(n, fill);
}

} // namespace

TEST_CASE("VerifiedBlobCache enforces byte budget and LRU eviction order",
          "[services][cache][grep]") {
    // 16 shards * 64 bytes/shard = 1024 bytes total; keys starting with 'a' map to shard 10.
    VerifiedBlobCache cache(/*maxTotalBytes=*/1024, /*maxEntryBytes=*/64);

    auto b1 = makeBlob(32, std::byte{1});
    auto b2 = makeBlob(32, std::byte{2});
    auto b3 = makeBlob(32, std::byte{3});

    cache.put("a001", b1);
    cache.put("a002", b2);
    REQUIRE(cache.stats().entryCount == 2);
    REQUIRE(cache.stats().currentBytes == 64);

    // Promote a001 so a002 becomes LRU victim.
    auto hit = cache.get("a001");
    REQUIRE(hit != nullptr);
    REQUIRE(hit.get() == b1.get()); // Zero-copy shared_ptr hit

    // Inserting a003 (32 bytes) into shard 10 (budget 64 bytes) must evict a002, keeping a001.
    cache.put("a003", b3);
    REQUIRE(cache.get("a002") == nullptr);
    REQUIRE(cache.get("a001") != nullptr);
    REQUIRE(cache.get("a003") != nullptr);
    REQUIRE(cache.stats().evictions == 1);
    REQUIRE(cache.stats().currentBytes == 64);
    REQUIRE(cache.stats().entryCount == 2);
}

TEST_CASE("VerifiedBlobCache skips oversized entries and supports erase/clear",
          "[services][cache][grep]") {
    VerifiedBlobCache cache(/*maxTotalBytes=*/4096, /*maxEntryBytes=*/128);

    cache.put("0001", makeBlob(256, std::byte{9}));
    REQUIRE(cache.get("0001") == nullptr);
    REQUIRE(cache.stats().entryCount == 0);

    cache.put("0002", makeBlob(64, std::byte{7}));
    cache.put("f003", makeBlob(64, std::byte{8}));
    REQUIRE(cache.stats().entryCount == 2);

    cache.erase("0002");
    REQUIRE(cache.get("0002") == nullptr);
    REQUIRE(cache.stats().entryCount == 1);
    REQUIRE(cache.stats().currentBytes == 64);

    cache.clear();
    REQUIRE(cache.stats().entryCount == 0);
    REQUIRE(cache.stats().currentBytes == 0);
    REQUIRE(cache.get("f003") == nullptr);
}

TEST_CASE("VerifiedBlobCache is thread-safe under concurrent read/write/evict/clear",
          "[services][cache][concurrency]") {
    VerifiedBlobCache cache(/*maxTotalBytes=*/16 * 1024, /*maxEntryBytes=*/512);
    constexpr int kThreads = 12;
    constexpr int kOpsPerThread = 400;
    constexpr char kHex[] = "0123456789abcdef";

    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    std::atomic<int> completed{0};

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kOpsPerThread; ++i) {
                std::string key;
                key.push_back(kHex[(t + i) & 0x0F]);
                key += "_doc_";
                key += std::to_string(i % 64);
                if ((i % 7) == 0) {
                    cache.put(key, makeBlob(128, static_cast<std::byte>(t & 0xFF)));
                } else if ((i % 19) == 0) {
                    cache.erase(key);
                } else if (t == 0 && (i % 100) == 0) {
                    cache.clear();
                } else {
                    auto blob = cache.get(key);
                    if (blob) {
                        REQUIRE(blob->size() == 128);
                    }
                }
            }
            completed.fetch_add(1, std::memory_order_release);
        });
    }

    for (auto& th : threads) {
        th.join();
    }

    REQUIRE(completed.load(std::memory_order_acquire) == kThreads);
    const auto st = cache.stats();
    REQUIRE(st.currentBytes <= st.maxTotalBytes);
}
