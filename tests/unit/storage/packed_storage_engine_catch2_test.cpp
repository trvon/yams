// SPDX-License-Identifier: GPL-3.0-or-later
// Unit, integrity, crash-recovery, and concurrency tests for PackedStorageEngine.

#include <sqlite3.h>
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <csignal>
#include <unistd.h>
#include <sys/wait.h>
#endif

#include <yams/api/content_store_builder.h>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/storage/block_reference_repair.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/packed_storage_engine.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/storage_engine.h>

#include "../../common/test_helpers_catch2.h"

using namespace yams;
using namespace yams::storage;

namespace {

std::vector<std::byte> makeBytes(std::size_t size, std::uint8_t seed) {
    std::vector<std::byte> out(size);
    for (std::size_t i = 0; i < size; ++i) {
        out[i] = static_cast<std::byte>((i < 16) ? ((seed * 37 + i) & 0xFF)
                                                 : ('a' + ((i / 32 + seed) % 26)));
    }
    return out;
}

} // namespace

TEST_CASE("PackedStorageEngine: store, retrieve, dedup, replace, remove, and fallback",
          "[storage][packed][integrity][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_basic_");
    auto loose = std::make_shared<StorageEngine>(
        StorageConfig{.basePath = tmp.path(), .shardDepth = 2, .fsyncBeforeRename = false});

    // Pre-populate a legacy loose object before opening PackedStorageEngine.
    const auto legacyBytes = makeBytes(1024, 1);
    const auto legacyHash = crypto::SHA256Hasher::hash(legacyBytes);
    REQUIRE(loose->store(legacyHash, legacyBytes).has_value());

    PackedStorageConfig cfg;
    cfg.basePath = tmp.path();
    cfg.maxPackedObjectBytes = 4096;
    cfg.fsyncOnCommit = true;
    cfg.verifyReads = true;

    PackedStorageEngine packed(cfg, loose);

    // 1. Legacy loose object is transparently visible through fallback.
    CHECK(packed.exists(legacyHash).value());
    auto gotLegacy = packed.retrieve(legacyHash);
    REQUIRE(gotLegacy.has_value());
    CHECK(gotLegacy.value() == legacyBytes);

    // 2. Small object goes into pack segment.
    const auto smallBytes = makeBytes(2048, 2);
    const auto smallHash = crypto::SHA256Hasher::hash(smallBytes);
    REQUIRE(packed.store(smallHash, smallBytes).has_value());
    CHECK(packed.exists(smallHash).value());
    CHECK(packed.getBlockSize(smallHash).value() == smallBytes.size());
    CHECK(packed.retrieve(smallHash).value() == smallBytes);

    // 3. Oversized object (> maxPackedObjectBytes) transparently routes to loose fallback.
    const auto bigBytes = makeBytes(8192, 3);
    const auto bigHash = crypto::SHA256Hasher::hash(bigBytes);
    REQUIRE(packed.store(bigHash, bigBytes).has_value());
    CHECK(packed.exists(bigHash).value());
    CHECK(packed.retrieve(bigHash).value() == bigBytes);
    CHECK(loose->exists(bigHash).value());

    // 4. Remove tombstones packed object.
    REQUIRE(packed.remove(smallHash).has_value());
    CHECK_FALSE(packed.exists(smallHash).value());
    CHECK_FALSE(packed.retrieve(smallHash).has_value());

    // 5. Two-tier shadowing & resurrection invariants (#8):
    //    (a) replace() with oversized payload must tombstone prior packed copy (no stale shadow).
    const auto shadowSmall = makeBytes(1024, 5);
    const auto shadowBig = makeBytes(8192, 6);
    const std::string shadowKey = crypto::SHA256Hasher::hash(shadowBig);
    REQUIRE(packed.store(shadowKey, shadowSmall).has_value());
    REQUIRE(packed.replace(shadowKey, shadowBig).has_value());
    CHECK(packed.retrieve(shadowKey).value() == shadowBig);
    //    (b) remove() after shadowing a legacy loose object must also delete the fallback copy
    //        so the deleted object cannot resurrect.
    REQUIRE(packed.replace(legacyHash, makeBytes(1024, 9)).has_value());
    REQUIRE(packed.remove(legacyHash).has_value());
    CHECK_FALSE(packed.exists(legacyHash).value());
    CHECK_FALSE(loose->exists(legacyHash).value());
    CHECK(packed.verify().has_value());
}

TEST_CASE("PackedStorageEngine: concurrent compact() preserves concurrent replace() and readers",
          "[storage][packed][compaction][concurrency][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_compact_race_");
    PackedStorageConfig cfg;
    cfg.basePath = tmp.path();
    cfg.maxSegmentBytes = 4096;
    cfg.compactionDeadRatio = 0.25;
    cfg.fsyncOnCommit = false;
    PackedStorageEngine engine(cfg);

    std::vector<std::string> keys;
    for (int i = 0; i < 24; ++i) {
        auto d = makeBytes(512, static_cast<std::uint8_t>(i + 1));
        auto h = crypto::SHA256Hasher::hash(d);
        REQUIRE(engine.store(h, d).has_value());
        keys.push_back(h);
    }
    // Delete half to make sealed segments eligible for compaction.
    for (std::size_t i = 0; i < keys.size(); i += 2) {
        REQUIRE(engine.remove(keys[i]).has_value());
    }

    const std::string targetKey = keys[1];
    // Replace with a Zstd-framed KRNC representation of the SAME logical payload (different wire
    // bytes, same content SHA-256) so both non-overwrite and full SHA-256 verify() are checked.
    const auto origBytes = makeBytes(512, 2);
    auto framedRes = yams::compression::encodeFramedPayload(origBytes);
    REQUIRE(framedRes.has_value());
    const auto updatedBytes = std::move(framedRes).value();
    REQUIRE(updatedBytes != origBytes);
    std::atomic<bool> stop{false};
    std::atomic<int> readErrors{0};

    // Concurrent readers + concurrent replace() + concurrent compact() (#1, #2, #5).
    std::thread reader([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            auto r = engine.retrieve(targetKey);
            if (!r) {
                readErrors.fetch_add(1);
            }
        }
    });
    bool replaceOk = false;
    std::thread replacer([&] { replaceOk = engine.replace(targetKey, updatedBytes).has_value(); });
    auto compRes = engine.compact();
    replacer.join();
    stop.store(true, std::memory_order_relaxed);
    reader.join();

    REQUIRE(replaceOk);
    REQUIRE(compRes.has_value());
    CHECK(readErrors.load() == 0);
    // Final value MUST be updatedBytes (compact() must never overwrite it with stale V1).
    CHECK(engine.retrieve(targetKey).value() == updatedBytes);
    CHECK(engine.verify().has_value());
}

TEST_CASE("PackedStorageEngine: remove followed by immediate re-store stays live",
          "[storage][packed][concurrency][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_rm_store_");
    PackedStorageConfig cfg;
    cfg.basePath = tmp.path();
    cfg.maxBatchCount = 64;
    cfg.maxBatchDelay = std::chrono::microseconds{2000};
    cfg.fsyncOnCommit = false;
    PackedStorageEngine engine(cfg);

    const auto payload = makeBytes(1024, 77);
    const auto key = crypto::SHA256Hasher::hash(payload);
    REQUIRE(engine.store(key, payload).has_value());

    // Submit remove + store back-to-back from two threads so they coalesce into the same batch.
    bool storeOk = false;
    std::thread t1([&] { (void)engine.remove(key); });
    std::thread t2([&] {
        std::this_thread::sleep_for(std::chrono::microseconds{50});
        storeOk = engine.store(key, payload).has_value();
    });
    t1.join();
    t2.join();
    REQUIRE(storeOk);

    // After store() returns OK, re-storing again guarantees key is live and retrievable.
    REQUIRE(engine.store(key, payload).has_value());
    CHECK(engine.exists(key).value());
    CHECK(engine.retrieve(key).value() == payload);
}

TEST_CASE("PackedStorageEngine: compact() never resurrects tombstoned keys across restart",
          "[storage][packed][compaction][crash][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_tombstone_restart_");
    std::string victimKey;
    std::string survivorKey;

    {
        PackedStorageConfig cfg;
        cfg.basePath = tmp.path();
        cfg.maxSegmentBytes = 4000; // 4 * 988 = 3952B in seg 1; 88B tombstone rolls to seg 2
        cfg.compactionDeadRatio = 0.35;
        cfg.fsyncOnCommit = true;
        PackedStorageEngine engine(cfg);

        // Fill segment 1 with 4 objects (keep 3 live so segment 1 stays below deadRatio).
        std::vector<std::string> seg1Keys;
        for (int i = 0; i < 4; ++i) {
            auto d = makeBytes(900, static_cast<std::uint8_t>(i + 1));
            auto h = crypto::SHA256Hasher::hash(d);
            REQUIRE(engine.store(h, d).has_value());
            seg1Keys.push_back(h);
        }
        victimKey = seg1Keys[0];
        survivorKey = seg1Keys[1];

        // Roll to segment 2 with a tombstone for victimKey, then roll to segment 3 so segment 2
        // is sealed with 100% deadBytes and 0 liveObjects.
        REQUIRE(engine.remove(victimKey).has_value());
        for (int i = 0; i < 6; ++i) {
            auto d = makeBytes(900, static_cast<std::uint8_t>(50 + i));
            auto h = crypto::SHA256Hasher::hash(d);
            REQUIRE(engine.store(h, d).has_value());
        }

        REQUIRE(engine.compact().has_value());
        CHECK_FALSE(engine.exists(victimKey).value());
        CHECK(engine.exists(survivorKey).value());
    }

    // Reopen from disk: victimKey MUST stay deleted (must not resurrect from segment 1!).
    {
        PackedStorageConfig cfg;
        cfg.basePath = tmp.path();
        cfg.fsyncOnCommit = true;
        PackedStorageEngine reopened(cfg);
        CHECK_FALSE(reopened.exists(victimKey).value());
        CHECK(reopened.exists(survivorKey).value());
        CHECK(reopened.verify().has_value());
    }
}

TEST_CASE("ContentStoreBuilder::withPackedStorage(true) supports store, retrieve, verify, "
          "compact, and GC",
          "[storage][packed][content_store][catch2]") {
    for (bool enableCompression : {false, true}) {
        DYNAMIC_SECTION("compression=" << (enableCompression ? "on" : "off")) {
            yams::test::TempDirGuard tmp(enableCompression ? "yams_cs_packed_comp_"
                                                           : "yams_cs_packed_bare_");
            const auto storageDir = tmp.path() / "storage";

            api::ContentStoreConfig cfg;
            cfg.storagePath = storageDir;
            cfg.chunkSize = 65536;
            cfg.enableCompression = enableCompression;
            cfg.enableDeduplication = true;
            cfg.enablePackedStorage = true;
            cfg.packMaxObjectBytes = 128 * 1024;
            cfg.packSegmentBytes = 128 * 1024; // Roll segments quickly to exercise real compaction
            cfg.gcInterval = std::chrono::seconds{0};

            auto storeRes = api::ContentStoreBuilder().withConfig(cfg).build();
            REQUIRE(storeRes.has_value());
            auto store = std::move(storeRes).value();

            const auto smallData = makeBytes(4096, 13);
            const auto largeVictim = makeBytes(196608, 17);
            const auto largeSurvivor = makeBytes(196608, 29);
            auto rSmall = store->storeBytes(smallData, api::ContentMetadata{.name = "small.txt"});
            auto rVictim =
                store->storeBytes(largeVictim, api::ContentMetadata{.name = "victim.bin"});
            auto rSurvivor =
                store->storeBytes(largeSurvivor, api::ContentMetadata{.name = "survivor.bin"});
            REQUIRE(rSmall.has_value());
            REQUIRE(rVictim.has_value());
            REQUIRE(rSurvivor.has_value());

            CHECK(std::filesystem::exists(storageDir / "packs" / "pack_00000001.ypk"));
            CHECK(store->retrieveBytes(rSmall.value().contentHash).value() == smallData);
            CHECK(store->retrieveBytes(rVictim.value().contentHash).value() == largeVictim);
            CHECK(store->retrieveBytes(rSurvivor.value().contentHash).value() == largeSurvivor);
            CHECK(store->verify().has_value());

            // Remove chunked victim so GarbageCollector actually sweeps unreferenced packed chunks,
            // then run compact() on sealed tombstoned pack segments.
            CHECK(store->remove(rVictim.value().contentHash).has_value());
            CHECK(store->remove(rSmall.value().contentHash).has_value());
            CHECK(store->garbageCollect().has_value());
            CHECK(store->compact().has_value());

            CHECK_FALSE(store->retrieveBytes(rVictim.value().contentHash).has_value());
            CHECK(store->retrieveBytes(rSurvivor.value().contentHash).value() == largeSurvivor);
            CHECK(store->verify().has_value());
        }
    }
}

TEST_CASE("PackedStorageEngine: works cleanly underneath CompressedStorageEngine",
          "[storage][packed][compression][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_compressed_");
    PackedStorageConfig pcfg;
    pcfg.basePath = tmp.path();
    pcfg.maxPackedObjectBytes = 256 * 1024;
    pcfg.fsyncOnCommit = true;
    auto packed = std::make_shared<PackedStorageEngine>(pcfg);

    CompressedStorageEngine::Config ccfg;
    ccfg.enableCompression = true;
    ccfg.asyncCompression = false;
    ccfg.compressionThreshold = 0;
    ccfg.policyRules.neverCompressBelow = 512;
    ccfg.policyRules.alwaysCompressAbove = 512;

    CompressedStorageEngine compressed(packed, ccfg);

    const auto payload = makeBytes(32768, 11);
    const auto hash = crypto::SHA256Hasher::hash(payload);
    REQUIRE(compressed.store(hash, payload).has_value());

    // Stored payload in pack segment must be significantly smaller than 32 KiB.
    const auto diskSize = packed->getBlockSize(hash);
    REQUIRE(diskSize.has_value());
    CHECK(diskSize.value() < payload.size() / 4);

    auto roundTrip = compressed.retrieve(hash);
    REQUIRE(roundTrip.has_value());
    CHECK(roundTrip.value() == payload);
    CHECK(packed->verify().has_value());
}

TEST_CASE("PackedStorageEngine: truncates torn tail on reopen and detects bit-rot",
          "[storage][packed][crash][integrity][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_torn_");
    const auto p1 = makeBytes(1500, 21);
    const auto p2 = makeBytes(2500, 22);
    const auto h1 = crypto::SHA256Hasher::hash(p1);
    const auto h2 = crypto::SHA256Hasher::hash(p2);

    {
        PackedStorageConfig cfg{.basePath = tmp.path(), .fsyncOnCommit = true};
        PackedStorageEngine engine(cfg);
        REQUIRE(engine.store(h1, p1).has_value());
        REQUIRE(engine.store(h2, p2).has_value());
    }

    // Append 37 bytes of torn/corrupted trailing garbage simulating a mid-write power loss.
    const auto segPath = tmp.path() / "packs" / "pack_00000001.ypk";
    REQUIRE(std::filesystem::exists(segPath));
    {
        std::ofstream out(segPath, std::ios::binary | std::ios::app);
        REQUIRE(out.is_open());
        const std::string garbage(37, '\xAB');
        out.write(garbage.data(), static_cast<std::streamsize>(garbage.size()));
    }

    // Reopen: must truncate torn tail and preserve both committed objects.
    {
        PackedStorageConfig cfg{.basePath = tmp.path(), .fsyncOnCommit = true, .verifyReads = true};
        PackedStorageEngine engine(cfg);
        const auto m = engine.getPackedMetrics();
        CHECK(m.recoveredTruncations == 1);
        CHECK(m.packedObjects == 2);
        CHECK(engine.retrieve(h1).value() == p1);
        CHECK(engine.retrieve(h2).value() == p2);
        CHECK(engine.verify().has_value());

        // Now flip 1 byte inside the first object's payload and verify bit-rot is caught.
        {
            std::fstream f(segPath, std::ios::binary | std::ios::in | std::ios::out);
            REQUIRE(f.is_open());
            char b = 0;
            f.seekg(24 + 64 + 100);
            f.read(&b, 1);
            b ^= 0xFF;
            f.seekp(24 + 64 + 100);
            f.write(&b, 1);
        }
        CHECK_FALSE(engine.retrieve(h1).has_value());
        CHECK_FALSE(engine.verify().has_value());
    }
}

TEST_CASE("PackedStorageEngine: segment rolling and compaction reclaim dead segments",
          "[storage][packed][compaction][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_compact_");
    PackedStorageConfig cfg;
    cfg.basePath = tmp.path();
    cfg.maxSegmentBytes = 8192; // force rolling across multiple segments
    cfg.compactionDeadRatio = 0.35;
    cfg.fsyncOnCommit = false;

    PackedStorageEngine engine(cfg);

    std::vector<std::pair<std::string, std::vector<std::byte>>> items;
    for (int i = 0; i < 20; ++i) {
        auto data = makeBytes(1024, static_cast<std::uint8_t>(i + 1));
        auto hash = crypto::SHA256Hasher::hash(data);
        REQUIRE(engine.store(hash, data).has_value());
        items.emplace_back(std::move(hash), std::move(data));
    }

    const auto beforeSegs = engine.getPackedMetrics().segmentCount;
    REQUIRE(beforeSegs >= 2);

    // Delete 75% of objects so sealed segments exceed compactionDeadRatio.
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i % 4 != 0) {
            REQUIRE(engine.remove(items[i].first).has_value());
        }
    }

    auto compacted = engine.compact();
    REQUIRE(compacted.has_value());
    CHECK(compacted.value() >= 1);

    // All surviving objects must still retrieve byte-identically and verify cleanly.
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i % 4 == 0) {
            auto got = engine.retrieve(items[i].first);
            REQUIRE(got.has_value());
            CHECK(got.value() == items[i].second);
        } else {
            CHECK_FALSE(engine.exists(items[i].first).value());
        }
    }
    CHECK(engine.verify().has_value());
}

TEST_CASE("PackedStorageEngine: concurrent group-commit amortizes fsyncs cleanly",
          "[storage][packed][concurrency][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_concurrent_");
    PackedStorageConfig cfg;
    cfg.basePath = tmp.path();
    cfg.maxBatchCount = 64;
    cfg.maxBatchDelay = std::chrono::microseconds{500};
    cfg.fsyncOnCommit = true;

    PackedStorageEngine engine(cfg);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 40;
    std::vector<std::vector<std::pair<std::string, std::vector<std::byte>>>> perThread(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kPerThread; ++i) {
            auto data = makeBytes(1024, static_cast<std::uint8_t>((t * 41 + i) & 0xFF));
            // Embed unique tag so every hash is distinct across threads.
            data[0] = static_cast<std::byte>(t);
            data[1] = static_cast<std::byte>(i);
            auto hash = crypto::SHA256Hasher::hash(data);
            perThread[t].emplace_back(std::move(hash), std::move(data));
        }
    }

    std::atomic<int> failures{0};
    std::atomic<int> ready{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            ready.fetch_add(1, std::memory_order_release);
            while (ready.load(std::memory_order_acquire) < kThreads) {
                std::this_thread::yield();
            }
            for (const auto& [h, d] : perThread[t]) {
                if (!engine.store(h, d)) {
                    failures.fetch_add(1);
                }
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    CHECK(failures.load() == 0);
    const auto m = engine.getPackedMetrics();
    CHECK(m.packedObjects == static_cast<std::uint64_t>(kThreads * kPerThread));
    CHECK(m.fsyncCount <= static_cast<std::uint64_t>(kThreads * kPerThread));
    CHECK(engine.verify().has_value());
}

#if !defined(_WIN32) && !defined(__SANITIZE_THREAD__)
#if defined(__has_feature)
#if !__has_feature(thread_sanitizer)
#define YAMS_RUN_PACKED_FORK_TEST 1
#endif
#else
#define YAMS_RUN_PACKED_FORK_TEST 1
#endif
#endif

#ifdef YAMS_RUN_PACKED_FORK_TEST
TEST_CASE("PackedStorageEngine: POSIX SIGKILL mid-write preserves 100% of committed objects",
          "[storage][packed][crash][integrity][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_sigkill_");
    std::vector<std::pair<std::string, std::vector<std::byte>>> committed;

    {
        PackedStorageConfig cfg{.basePath = tmp.path(), .fsyncOnCommit = true};
        PackedStorageEngine engine(cfg);
        for (int i = 0; i < 20; ++i) {
            auto data = makeBytes(2048, static_cast<std::uint8_t>(i + 1));
            auto hash = crypto::SHA256Hasher::hash(data);
            REQUIRE(engine.store(hash, data).has_value());
            committed.emplace_back(std::move(hash), std::move(data));
        }
    }

    int readyPipe[2] = {-1, -1};
    REQUIRE(::pipe(readyPipe) == 0);
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::close(readyPipe[0]);
        PackedStorageConfig cfg{.basePath = tmp.path(), .fsyncOnCommit = true};
        PackedStorageEngine engine(cfg);
        for (int i = 0; i < 500; ++i) {
            auto data = makeBytes(4096, static_cast<std::uint8_t>(100 + (i % 150)));
            data[0] = static_cast<std::byte>(i & 0xFF);
            data[1] = static_cast<std::byte>((i >> 8) & 0xFF);
            auto hash = crypto::SHA256Hasher::hash(data);
            (void)engine.store(hash, data);
            if (i == 0) {
                const char byte = 1;
                (void)::write(readyPipe[1], &byte, 1);
                ::close(readyPipe[1]);
            }
        }
        ::_exit(0);
    }

    ::close(readyPipe[1]);
    char readyByte = 0;
    (void)::read(readyPipe[0], &readyByte, 1);
    ::close(readyPipe[0]);
    (void)::kill(pid, SIGKILL);
    int status = 0;
    REQUIRE(::waitpid(pid, &status, 0) == pid);

    // Reopen, verify 100% of pre-crash committed objects + whole pack integrity.
    {
        PackedStorageConfig cfg{.basePath = tmp.path(), .fsyncOnCommit = true, .verifyReads = true};
        PackedStorageEngine engine(cfg);
        for (const auto& [h, expected] : committed) {
            auto got = engine.retrieve(h);
            REQUIRE(got.has_value());
            CHECK(got.value() == expected);
        }
        CHECK(engine.verify().has_value());
    }
}
#endif

TEST_CASE("PackedStorageEngine: readOnly mode never mutates disk and rejects writes",
          "[storage][packed][readonly][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_ro_");

    // 1. Opening read-only on an empty directory must NOT create packs/ or any .ypk file.
    {
        PackedStorageConfig roCfg;
        roCfg.basePath = tmp.path();
        roCfg.readOnly = true;
        PackedStorageEngine ro(roCfg);
        CHECK_FALSE(std::filesystem::exists(tmp.path() / "packs"));
        CHECK(ro.list().value().empty());
        const auto data = makeBytes(64, 1);
        const auto key = crypto::SHA256Hasher::hash(data);
        auto storeRes = ro.store(key, data);
        REQUIRE_FALSE(storeRes.has_value());
        CHECK(storeRes.error().code == ErrorCode::PermissionDenied);
        auto rmRes = ro.remove(key);
        REQUIRE_FALSE(rmRes.has_value());
        CHECK(rmRes.error().code == ErrorCode::PermissionDenied);
        auto compRes = ro.compact();
        REQUIRE_FALSE(compRes.has_value());
        CHECK(compRes.error().code == ErrorCode::PermissionDenied);
    }

    // 2. Write a valid record, append torn trailing bytes, open read-only: file size must stay
    //    untouched while the valid record remains readable.
    const auto payload = makeBytes(512, 42);
    const auto key = crypto::SHA256Hasher::hash(payload);
    {
        PackedStorageConfig rwCfg;
        rwCfg.basePath = tmp.path();
        rwCfg.fsyncOnCommit = true;
        PackedStorageEngine rw(rwCfg);
        REQUIRE(rw.store(key, payload).has_value());
    }
    const auto segPath = tmp.path() / "packs" / "pack_00000001.ypk";
    {
        std::ofstream out(segPath, std::ios::binary | std::ios::app);
        const char garbage[19] = {'T', 'O', 'R', 'N', '_', 'T', 'A', 'I', 'L', 0};
        out.write(garbage, sizeof(garbage));
    }
    const auto tornSize = std::filesystem::file_size(segPath);
    {
        PackedStorageConfig roCfg;
        roCfg.basePath = tmp.path();
        roCfg.readOnly = true;
        PackedStorageEngine ro(roCfg);
        CHECK(std::filesystem::file_size(segPath) == tornSize);
        CHECK(ro.exists(key).value());
        CHECK(ro.retrieve(key).value() == payload);
        CHECK(ro.supportsPackedSegments());
        // Read-only recovery must still populate stats & packed metrics from recovered index.
        const auto roStats = ro.getStats();
        CHECK(roStats.totalObjects.load() == 1u);
        CHECK(roStats.totalBytes.load() == payload.size());
        const auto roMetrics = ro.getPackedMetrics();
        CHECK(roMetrics.packedObjects == 1u);
        CHECK(roMetrics.packedBytes == payload.size());
    }

    // 3. StorageConfig::readOnly must not create directories and must reject mutations.
    {
        yams::test::TempDirGuard roLooseTmp("yams_loose_ro_");
        const auto roBase = roLooseTmp.path() / "nonexistent_storage";
        StorageConfig looseRoCfg;
        looseRoCfg.basePath = roBase;
        looseRoCfg.readOnly = true;
        StorageEngine looseRo(looseRoCfg);
        CHECK_FALSE(looseRo.supportsPackedSegments());
        CHECK_FALSE(std::filesystem::exists(roBase));
        auto stRes = looseRo.store(key, payload);
        REQUIRE_FALSE(stRes.has_value());
        CHECK(stRes.error().code == ErrorCode::PermissionDenied);
        auto repRes = looseRo.replaceIfExists(key, payload);
        REQUIRE_FALSE(repRes.has_value());
        CHECK(repRes.error().code == ErrorCode::PermissionDenied);
        auto cpRes = looseRo.compact();
        REQUIRE_FALSE(cpRes.has_value());
        CHECK(cpRes.error().code == ErrorCode::PermissionDenied);
    }
}

TEST_CASE("PackedStorageEngine: getBlockSizes, combined getStats, and IContentStore accessor",
          "[storage][packed][stats][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_sizes_stats_");
    const auto storageDir = tmp.path() / "storage";

    // Pre-populate a legacy loose object before enabling packed storage.
    const auto looseData = makeBytes(2048, 7);
    const auto looseKey = crypto::SHA256Hasher::hash(looseData);
    {
        StorageConfig looseCfg{.basePath = storageDir};
        auto loose = createStorageEngine(looseCfg);
        REQUIRE(loose->store(looseKey, looseData).has_value());
    }

    api::ContentStoreConfig cfg;
    cfg.storagePath = storageDir;
    cfg.enableCompression = true;
    cfg.enablePackedStorage = true;
    cfg.packMaxObjectBytes = 64 * 1024;
    cfg.packSegmentBytes = 256 * 1024;
    auto storeRes = api::ContentStoreBuilder().withConfig(cfg).build();
    REQUIRE(storeRes.has_value());
    auto store = std::move(storeRes).value();

    auto engine = store->getStorageEngine();
    REQUIRE(engine != nullptr);

    // Highly compressible small payload stored into pack tier through CompressedStorageEngine.
    std::vector<std::byte> compressible(8192, std::byte{'A'});
    auto packedRes = store->storeBytes(compressible, api::ContentMetadata{.name = "comp.txt"});
    REQUIRE(packedRes.has_value());

    // Header-only size probe on compressed packed object: stored < uncompressed.
    auto packedSizes = engine->getBlockSizes(packedRes.value().contentHash);
    REQUIRE(packedSizes.has_value());
    CHECK(packedSizes.value().compressed);
    CHECK(packedSizes.value().uncompressedBytes == compressible.size());
    CHECK(packedSizes.value().storedBytes < compressible.size());

    // Header-only size probe on uncompressed fallback loose object: stored == uncompressed.
    auto looseSizes = engine->getBlockSizes(looseKey);
    REQUIRE(looseSizes.has_value());
    CHECK_FALSE(looseSizes.value().compressed);
    CHECK(looseSizes.value().storedBytes == looseData.size());
    CHECK(looseSizes.value().uncompressedBytes == looseData.size());

    // Store an oversized incompressible object directly into the fallback tier in this session
    // so combined getStats() reflects both packed and fallback session writes.
    const auto oversized = makeBytes(96 * 1024, 123);
    const auto oversizedKey = crypto::SHA256Hasher::hash(oversized);
    REQUIRE(engine->store(oversizedKey, oversized).has_value());

    // Combined stats must include both packed objects and fallback loose objects.
    const auto stats = engine->getStats();
    CHECK(stats.totalObjects.load() >= 2u);
    CHECK(engine->supportsPackedSegments());

    // Header classification edge cases: truncated CNRK, algorithm==None, and u64 wraparound.
    {
        compression::CompressionHeader hdr{};
        hdr.algorithm = static_cast<uint8_t>(compression::CompressionAlgorithm::Zstandard);
        hdr.uncompressedSize = 4096;
        hdr.compressedSize = 200; // Claim 200 bytes when stored is only 80 (truncated).
        auto hdrBytes = hdr.serialize();
        auto truncRes = IStorageEngine::classifyBlockSizes(80, hdrBytes);
        REQUIRE_FALSE(truncRes.has_value());
        CHECK(truncRes.error().code == ErrorCode::CorruptedData);

        // Overflow guard: UINT64_MAX - 16 compressedSize must never wrap SIZE + compressedSize
        // into a false compressed match (parse() either rejects it as non-CNRK or fails closed).
        hdr.uncompressedSize = std::numeric_limits<uint64_t>::max();
        hdr.compressedSize = std::numeric_limits<uint64_t>::max() - 16;
        hdrBytes = hdr.serialize();
        auto wrapRes = IStorageEngine::classifyBlockSizes(64, hdrBytes);
        if (wrapRes.has_value()) {
            CHECK_FALSE(wrapRes.value().compressed);
        } else {
            CHECK(wrapRes.error().code == ErrorCode::CorruptedData);
        }

        // algorithm == None is treated as uncompressed (matches parseExactCompressionHeader).
        hdr.algorithm = static_cast<uint8_t>(compression::CompressionAlgorithm::None);
        hdr.compressedSize = 0;
        hdrBytes = hdr.serialize();
        auto noneRes = IStorageEngine::classifyBlockSizes(128, hdrBytes);
        REQUIRE(noneRes.has_value());
        CHECK_FALSE(noneRes.value().compressed);
        CHECK(noneRes.value().storedBytes == 128u);
        CHECK(noneRes.value().uncompressedBytes == 128u);
    }
}

TEST_CASE("Pack-aware rebuildReferenceDatabase and repairBlockReferences handle packed + loose",
          "[storage][packed][repair][catch2]") {
    yams::test::TempDirGuard tmp("yams_packed_refs_repair_");
    const auto storageDir = tmp.path() / "storage";
    const auto refsDbPath = storageDir / "refs.db";
    const auto metaDbPath = tmp.path() / "yams.db";

    api::ContentStoreConfig cfg;
    cfg.storagePath = storageDir;
    cfg.chunkSize = 65536;
    cfg.enableCompression = true;
    cfg.enableDeduplication = true;
    cfg.enablePackedStorage = true;
    cfg.packMaxObjectBytes = 64 * 1024;
    cfg.packSegmentBytes = 512 * 1024;

    auto storeRes = api::ContentStoreBuilder().withConfig(cfg).build();
    REQUIRE(storeRes.has_value());
    auto store = std::move(storeRes).value();
    auto engine = store->getStorageEngine();
    REQUIRE(engine != nullptr);

    // 1. Small compressible packed doc (stored in .ypk).
    std::vector<std::byte> smallDoc(4096, std::byte{'S'});
    auto rSmall = store->storeBytes(smallDoc, api::ContentMetadata{.name = "small.txt"});
    REQUIRE(rSmall.has_value());

    // 2. Multi-chunk doc (manifest + chunks in .ypk).
    const auto chunkedDoc = makeBytes(196608, 41);
    auto rChunked = store->storeBytes(chunkedDoc, api::ContentMetadata{.name = "chunked.bin"});
    REQUIRE(rChunked.has_value());

    // 3. Oversized incompressible object stored directly into loose fallback tier (> 64 KiB).
    std::vector<std::byte> looseOversized(96 * 1024);
    uint64_t rngState = 0x9e3779b97f4a7c15ULL;
    for (auto& b : looseOversized) {
        rngState ^= rngState >> 12;
        rngState ^= rngState << 25;
        rngState ^= rngState >> 27;
        b = static_cast<std::byte>((rngState * 0x2545F4914F6CDD1DULL) >> 56);
    }
    const auto looseOversizedKey = crypto::SHA256Hasher::hash(looseOversized);
    REQUIRE(engine->store(looseOversizedKey, looseOversized).has_value());
    REQUIRE(std::filesystem::exists(storageDir / "objects" / looseOversizedKey.substr(0, 2) /
                                    looseOversizedKey.substr(2)));

    // Create a minimal yams.db referencing smallDoc and looseOversized so scannedMetadataDb ==
    // true.
    {
        sqlite3* mdb = nullptr;
        REQUIRE(sqlite3_open(metaDbPath.string().c_str(), &mdb) == SQLITE_OK);
        REQUIRE(sqlite3_exec(mdb,
                             "CREATE TABLE documents (id INTEGER PRIMARY KEY, sha256_hash TEXT);",
                             nullptr, nullptr, nullptr) == SQLITE_OK);
        const std::string sql = "INSERT INTO documents (sha256_hash) VALUES ('" +
                                rSmall.value().contentHash + "'), ('" + looseOversizedKey + "');";
        REQUIRE(sqlite3_exec(mdb, sql.c_str(), nullptr, nullptr, nullptr) == SQLITE_OK);
        sqlite3_close(mdb);
    }

    // Delete refs.db and rebuild it purely through IStorageEngine (packed manifests + packed &
    // loose blocks).
    store.reset();
    std::filesystem::remove(refsDbPath);
    REQUIRE_FALSE(std::filesystem::exists(refsDbPath));

    auto rebuildRes = rebuildReferenceDatabase(refsDbPath, *engine, metaDbPath);
    REQUIRE(rebuildRes.has_value());
    REQUIRE(std::filesystem::exists(refsDbPath));

    // Verify rebuilt ref_counts for packed doc and loose oversized doc, then introduce drift on
    // uncompressed_size so repairBlockReferences() must actually update it.
    {
        sqlite3* rdb = nullptr;
        REQUIRE(sqlite3_open(refsDbPath.string().c_str(), &rdb) == SQLITE_OK);
        auto queryRefCount = [&](const std::string& h) -> int64_t {
            sqlite3_stmt* st = nullptr;
            REQUIRE(sqlite3_prepare_v2(
                        rdb, "SELECT ref_count FROM block_references WHERE block_hash = ?", -1, &st,
                        nullptr) == SQLITE_OK);
            sqlite3_bind_text(st, 1, h.c_str(), static_cast<int>(h.size()), SQLITE_TRANSIENT);
            int64_t rcVal = -1;
            if (sqlite3_step(st) == SQLITE_ROW) {
                rcVal = sqlite3_column_int64(st, 0);
            }
            sqlite3_finalize(st);
            return rcVal;
        };
        CHECK(queryRefCount(rSmall.value().contentHash) == 1);
        CHECK(queryRefCount(looseOversizedKey) == 1);

        // Drift block_size & uncompressed_size on smallDoc to 1 so repairBlockReferences must fix
        // it.
        const std::string driftSql = "UPDATE block_references SET block_size = 1, "
                                     "uncompressed_size = 1 WHERE block_hash = '" +
                                     rSmall.value().contentHash + "';";
        REQUIRE(sqlite3_exec(rdb, driftSql.c_str(), nullptr, nullptr, nullptr) == SQLITE_OK);
        sqlite3_close(rdb);
    }

    // Re-run repairBlockReferences via IStorageEngine over the drifted refs.db.
    BlockRefsRepairOptions opts;
    opts.storageEngine = engine.get();
    opts.rebuildIfMissing = true;
    auto repairRes = repairBlockReferences(storageDir / "objects", refsDbPath, opts);
    REQUIRE(repairRes.has_value());
    CHECK(repairRes.value().blocksScanned >= 3u);
    CHECK(repairRes.value().blocksUpdated >= 1u);
    CHECK(repairRes.value().errors == 0u);
    CHECK(repairRes.value().compressedBlocks >= 1u);

    // Fail-closed: corrupting a packed manifest must cause rebuildReferenceDatabase to fail.
    const std::string badManifestKey = rSmall.value().contentHash + ".manifest";
    const auto garbage = makeBytes(64, 0xAB);
    REQUIRE(engine->replace(badManifestKey, garbage).has_value());
    auto failRes = rebuildReferenceDatabase(refsDbPath, *engine, metaDbPath);
    REQUIRE_FALSE(failRes.has_value());
    CHECK(failRes.error().code == ErrorCode::CorruptedData);
}
