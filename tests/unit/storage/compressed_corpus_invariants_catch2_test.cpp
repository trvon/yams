// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Invariant and regression tests for storage/compression integrity:
// - ContentStore::verify() and compact() delegation through CompressedStorageEngine
// - CNRK corruption matrix under StorageEngine::verify()
// - Concurrent retrieve() during compressExisting()/decompressExisting()
// - CompressedStorageEngine::replace() transparent compression
// - repairBlockReferences() exact-size CNRK header validation
// - StorageEngine::retrieve(verifyReads=true) CNRK awareness
// - Deterministic malformed-input regressions for decodeFramedPayload() and ManifestManager

#include <catch2/catch_test_macros.hpp>

#include <sqlite3.h>
#include <yams/api/content_store.h>
#include <yams/api/content_store_builder.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/compression_utils.h>
#include <yams/compression/compressor_interface.h>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/storage/block_reference_repair.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/storage_engine.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace yams;
using namespace yams::storage;
using yams::compression::CompressionAlgorithm;
using yams::compression::CompressionHeader;

namespace {

struct TempDirGuard {
    fs::path path;

    explicit TempDirGuard(const char* prefix) {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        const auto rnd = std::random_device{}();
        path = fs::temp_directory_path() /
               (std::string(prefix) + std::to_string(stamp) + "_" + std::to_string(rnd));
        fs::create_directories(path);
    }

    ~TempDirGuard() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }

    TempDirGuard(const TempDirGuard&) = delete;
    TempDirGuard& operator=(const TempDirGuard&) = delete;
};

std::vector<std::byte> makeCompressible(size_t size, uint8_t seed = 0) {
    std::vector<std::byte> data(size);
    const std::string pattern =
        "yams-storage-integrity-invariant-corpus-line-" + std::to_string(seed) + "\n";
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<std::byte>(pattern[i % pattern.size()]);
    }
    return data;
}

std::vector<std::byte> makeHighEntropy(size_t size, uint64_t seed = 0x9e3779b97f4a7c15ULL) {
    std::vector<std::byte> data(size);
    uint64_t state = seed;
    for (size_t i = 0; i < size; ++i) {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        data[i] = static_cast<std::byte>((state * 0x2545F4914F6CDD1DULL) >> 56);
    }
    return data;
}

std::vector<std::byte> makeCnrkBlob(std::span<const std::byte> content,
                                    CompressionHeader* outHeader = nullptr) {
    auto compressor = compression::CompressionRegistry::instance().createCompressor(
        CompressionAlgorithm::Zstandard);
    REQUIRE(compressor != nullptr);
    auto compressed = compressor->compress(content, 3);
    REQUIRE(compressed.has_value());
    const auto& payload = compressed.value().data;

    CompressionHeader header{};
    header.magic = CompressionHeader::MAGIC;
    header.version = CompressionHeader::VERSION;
    header.algorithm = static_cast<uint8_t>(CompressionAlgorithm::Zstandard);
    header.level = 3;
    header.uncompressedSize = content.size();
    header.compressedSize = payload.size();
    header.uncompressedCRC32 = compression::calculateCRC32(content);
    header.compressedCRC32 = compression::calculateCRC32(payload);
    if (outHeader != nullptr) {
        *outHeader = header;
    }

    auto headerBytes = header.serialize();
    std::vector<std::byte> blob;
    blob.reserve(headerBytes.size() + payload.size());
    blob.insert(blob.end(), headerBytes.begin(), headerBytes.end());
    blob.insert(blob.end(), payload.begin(), payload.end());
    return blob;
}

void writeFileBytes(const fs::path& path, std::span<const std::byte> bytes) {
    fs::create_directories(path.parent_path());
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    REQUIRE(out.good());
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
    out.close();
    REQUIRE(out.good());
}

std::vector<std::byte> readFileBytes(const fs::path& path) {
    std::ifstream in(path, std::ios::binary | std::ios::ate);
    REQUIRE(in.good());
    const auto sz = in.tellg();
    REQUIRE(sz >= 0);
    in.seekg(0, std::ios::beg);
    std::vector<std::byte> out(static_cast<size_t>(sz));
    in.read(reinterpret_cast<char*>(out.data()), sz);
    REQUIRE(in.good());
    return out;
}

fs::path objectPathFor(const fs::path& storageRoot, std::string_view hash) {
    return storageRoot / "objects" / std::string(hash.substr(0, 2)) / std::string(hash.substr(2));
}

} // namespace

TEST_CASE("ContentStore verify and compact delegate through CompressedStorageEngine",
          "[storage][integrity][compression][catch2]") {
    TempDirGuard tmp("yams_corpus_invariants_");
    const auto storageDir = tmp.path / "storage";

    auto built = api::ContentStoreBuilder()
                     .withStoragePath(storageDir)
                     .withChunkSize(32768)
                     .withCompression(true)
                     .withDeduplication(true)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    const auto tiny = makeCompressible(800, 1);
    const auto mediumCompressed = makeCompressible(16 * 1024, 2);
    const auto multiChunk = makeCompressible(128 * 1024, 3);
    const auto highEntropy = makeHighEntropy(16 * 1024);

    auto tinyRes = store->storeBytes(tiny);
    auto medRes = store->storeBytes(mediumCompressed);
    auto multiRes = store->storeBytes(multiChunk);
    auto entropyRes = store->storeBytes(highEntropy);
    REQUIRE(tinyRes.has_value());
    REQUIRE(medRes.has_value());
    REQUIRE(multiRes.has_value());
    REQUIRE(entropyRes.has_value());

    // Confirm round-trip of all four classes (tiny uncompressed, single compressed,
    // multi-chunk compressed, high-entropy uncompressed).
    REQUIRE(store->retrieveBytes(tinyRes.value().contentHash).value() == tiny);
    REQUIRE(store->retrieveBytes(medRes.value().contentHash).value() == mediumCompressed);
    REQUIRE(store->retrieveBytes(multiRes.value().contentHash).value() == multiChunk);
    REQUIRE(store->retrieveBytes(entropyRes.value().contentHash).value() == highEntropy);

    // Confirm medium object is genuinely CNRK-compressed on disk.
    auto medRaw = store->retrieveRaw(medRes.value().contentHash);
    REQUIRE(medRaw.has_value());
    REQUIRE(medRaw.value().header.has_value());

    // Intact store verifies cleanly (exercises streaming SHA-256 on multi-chunk + storage verify).
    REQUIRE(store->verify().has_value());

    // compact() must delegate to the real storageDir, pruning stale temp files & empty shard dirs.
    const auto staleTemp = storageDir / "temp" / "stale_delegation_check.tmp";
    const auto emptyShard = storageDir / "objects" / "zz";
    fs::create_directories(emptyShard);
    writeFileBytes(staleTemp, std::span<const std::byte>(tiny));
    const auto twoHoursAgo = fs::file_time_type::clock::now() - std::chrono::hours(2);
    fs::last_write_time(staleTemp, twoHoursAgo);

    REQUIRE(store->compact().has_value());
    CHECK_FALSE(fs::exists(staleTemp));
    CHECK_FALSE(fs::exists(emptyShard));

    // Corrupting the on-disk compressed blob must cause ContentStore::verify() to fail.
    const auto medPath = objectPathFor(storageDir, medRes.value().contentHash);
    REQUIRE(fs::exists(medPath));
    auto onDisk = readFileBytes(medPath);
    REQUIRE(onDisk.size() > CompressionHeader::SIZE);
    onDisk.back() ^= std::byte{0x5A};
    writeFileBytes(medPath, onDisk);

    auto verifyAfterCorruption = store->verify();
    CHECK_FALSE(verifyAfterCorruption.has_value());
}

TEST_CASE("CompressedStorageEngine::verify delegates directly through StorageEngine base",
          "[storage][integrity][compression][catch2]") {
    TempDirGuard tmp("yams_compressed_verify_direct_");
    const auto storageDir = tmp.path / "storage";

    StorageConfig cfg{.basePath = storageDir, .shardDepth = 2, .mutexPoolSize = 16};
    std::shared_ptr<IStorageEngine> underlying = std::make_shared<StorageEngine>(std::move(cfg));

    CompressedStorageEngine::Config compCfg{};
    compCfg.enableCompression = true;
    compCfg.asyncCompression = false;
    compCfg.compressionThreshold = 1024;
    compCfg.policyRules.neverCompressBelow = 1024;
    compCfg.policyRules.enforceCpuUsageLimit = false;
    compCfg.policyRules.enforceConcurrentCompressionLimit = false;
    compCfg.policyRules.enforceFreeSpaceLimit = false;

    auto compressed = std::make_shared<CompressedStorageEngine>(underlying, compCfg);
    const auto payload = makeCompressible(16 * 1024, 5);
    const auto hash = crypto::SHA256Hasher::hash(payload);
    REQUIRE(compressed->store(hash, payload).has_value());

    StorageEngine& base = *compressed;
    REQUIRE(base.verify().has_value());

    // Corrupt the on-disk compressed blob and verify direct StorageEngine::verify() catches it.
    const auto objPath = objectPathFor(storageDir, hash);
    auto onDisk = readFileBytes(objPath);
    REQUIRE(onDisk.size() > CompressionHeader::SIZE);
    onDisk.back() ^= std::byte{0x3C};
    writeFileBytes(objPath, onDisk);

    auto verifyRes = base.verify();
    CHECK_FALSE(verifyRes.has_value());
    if (!verifyRes) {
        CHECK(verifyRes.error().code == ErrorCode::CorruptedData);
    }
}

TEST_CASE("StorageEngine verify detects full CNRK corruption matrix",
          "[storage][integrity][compression][catch2]") {
    const auto content = makeCompressible(8192, 7);
    const auto hash = crypto::SHA256Hasher::hash(content);

    auto runCase =
        [&](const std::function<void(CompressionHeader&, std::vector<std::byte>&)>& mutate) {
            TempDirGuard tmp("yams_cnrk_matrix_");
            StorageConfig cfg{.basePath = tmp.path, .shardDepth = 2, .mutexPoolSize = 16};
            StorageEngine engine(std::move(cfg));

            CompressionHeader header{};
            auto blob = makeCnrkBlob(content, &header);
            auto payload =
                std::vector<std::byte>(blob.begin() + CompressionHeader::SIZE, blob.end());

            mutate(header, payload);

            auto headerBytes = header.serialize();
            std::vector<std::byte> mutated;
            mutated.reserve(headerBytes.size() + payload.size());
            mutated.insert(mutated.end(), headerBytes.begin(), headerBytes.end());
            mutated.insert(mutated.end(), payload.begin(), payload.end());

            writeFileBytes(objectPathFor(tmp.path, hash), mutated);
            auto res = engine.verify();
            REQUIRE_FALSE(res.has_value());
            CHECK(res.error().code == ErrorCode::CorruptedData);
        };

    SECTION("1-byte truncation") {
        runCase([](CompressionHeader&, std::vector<std::byte>& payload) {
            REQUIRE(!payload.empty());
            payload.pop_back();
        });
    }

    SECTION("trailing garbage byte") {
        runCase([](CompressionHeader&, std::vector<std::byte>& payload) {
            payload.push_back(std::byte{0xAA});
        });
    }

    SECTION("flipped compressedSize") {
        runCase([](CompressionHeader& header, std::vector<std::byte>&) {
            header.compressedSize ^= 1ULL;
        });
    }

    SECTION("flipped compressedCRC32") {
        runCase([](CompressionHeader& header, std::vector<std::byte>&) {
            header.compressedCRC32 ^= 0x00010000U;
        });
    }

    SECTION("flipped uncompressedCRC32") {
        runCase([](CompressionHeader& header, std::vector<std::byte>&) {
            header.uncompressedCRC32 ^= 0x00000001U;
        });
    }

    SECTION("flipped payload bit") {
        runCase([](CompressionHeader&, std::vector<std::byte>& payload) {
            REQUIRE(!payload.empty());
            payload[payload.size() / 2] ^= std::byte{0x04};
        });
    }
}

TEST_CASE("Concurrent retrieve during compressExisting and decompressExisting has no corrupt reads",
          "[storage][integrity][compression][concurrency][catch2]") {
    TempDirGuard tmp("yams_concurrent_compress_");
    StorageConfig cfg{.basePath = tmp.path / "storage", .shardDepth = 2, .mutexPoolSize = 32};
    auto underlying = std::make_shared<StorageEngine>(std::move(cfg));

    CompressedStorageEngine::Config compCfg{};
    compCfg.enableCompression = true;
    compCfg.asyncCompression = false;
    compCfg.compressionThreshold = 1024;
    compCfg.policyRules.neverCompressBelow = 1024;
    compCfg.policyRules.enforceCpuUsageLimit = false;
    compCfg.policyRules.enforceConcurrentCompressionLimit = false;
    compCfg.policyRules.enforceFreeSpaceLimit = false;

    auto compressed = std::make_shared<CompressedStorageEngine>(underlying, compCfg);

    const auto payload = makeCompressible(16 * 1024, 11);
    const auto hash = crypto::SHA256Hasher::hash(payload);
    REQUIRE(underlying->store(hash, payload).has_value());

    std::atomic<bool> stop{false};
    std::atomic<size_t> readSuccesses{0};
    std::atomic<size_t> readFailures{0};
    std::atomic<size_t> dataMismatches{0};

    auto readerFn = [&] {
        while (!stop.load(std::memory_order_relaxed)) {
            auto res = compressed->retrieve(hash);
            if (!res) {
                readFailures.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            if (res.value() != payload) {
                dataMismatches.fetch_add(1, std::memory_order_relaxed);
            } else {
                readSuccesses.fetch_add(1, std::memory_order_relaxed);
            }
        }
    };

    struct ReaderJoinGuard {
        std::atomic<bool>& stopFlag;
        std::vector<std::thread> threads;

        ~ReaderJoinGuard() {
            stopFlag.store(true, std::memory_order_relaxed);
            for (auto& t : threads) {
                if (t.joinable()) {
                    t.join();
                }
            }
        }
    } readers{stop, {}};

    readers.threads.emplace_back(readerFn);
    readers.threads.emplace_back(readerFn);

    for (int iter = 0; iter < 15; ++iter) {
        REQUIRE(compressed->compressExisting(hash, /*force=*/true).has_value());
        REQUIRE(compressed->decompressExisting(hash).has_value());
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (readSuccesses.load(std::memory_order_relaxed) == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& t : readers.threads) {
        if (t.joinable()) {
            t.join();
        }
    }

    CHECK(readSuccesses.load() > 0);
    CHECK(readFailures.load() == 0);
    CHECK(dataMismatches.load() == 0);

    // Also verify CompressedStorageEngine::replace() compresses eligible data transparently.
    REQUIRE(compressed->replace(hash, payload).has_value());
    auto rawAfterReplace = compressed->retrieveRaw(hash);
    REQUIRE(rawAfterReplace.has_value());
    CHECK(rawAfterReplace.value().header.has_value());
    REQUIRE(compressed->retrieve(hash).value() == payload);

    // And decompressExisting() still leaves the block uncompressed on disk.
    REQUIRE(compressed->decompressExisting(hash).has_value());
    auto rawAfterDecompress = compressed->retrieveRaw(hash);
    REQUIRE(rawAfterDecompress.has_value());
    CHECK_FALSE(rawAfterDecompress.value().header.has_value());
}

TEST_CASE(
    "repairBlockReferences rejects truncated CNRK headers instead of trusting uncompressedSize",
    "[storage][integrity][repair][catch2]") {
    TempDirGuard tmp("yams_repair_truncated_cnrk_");
    const auto storageDir = tmp.path / "storage";
    const auto objectsDir = storageDir / "objects";
    const auto refsDbPath = storageDir / "refs.db";

    {
        auto built = api::ContentStoreBuilder()
                         .withStoragePath(storageDir)
                         .withChunkSize(32768)
                         .withCompression(true)
                         .withDeduplication(true)
                         .build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        const auto large = makeCompressible(96 * 1024, 19);
        REQUIRE(store->storeBytes(large).has_value());
    }

    // Find a compressed block in refs.db.
    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open(refsDbPath.string().c_str(), &db) == SQLITE_OK);
    sqlite3_stmt* st = nullptr;
    REQUIRE(sqlite3_prepare_v2(db,
                               "SELECT block_hash, block_size, uncompressed_size FROM "
                               "block_references WHERE uncompressed_size > block_size LIMIT 1",
                               -1, &st, nullptr) == SQLITE_OK);
    REQUIRE(sqlite3_step(st) == SQLITE_ROW);
    const std::string targetHash = reinterpret_cast<const char*>(sqlite3_column_text(st, 0));
    const int64_t origUncompressed = sqlite3_column_int64(st, 2);
    sqlite3_finalize(st);
    sqlite3_close(db);

    // Truncate the compressed object by 1 byte on disk so diskSize != SIZE + header.compressedSize.
    const auto objPath = objectPathFor(storageDir, targetHash);
    auto bytes = readFileBytes(objPath);
    REQUIRE(bytes.size() > CompressionHeader::SIZE + 1);
    bytes.pop_back();
    const auto truncatedDiskSize = static_cast<int64_t>(bytes.size());
    writeFileBytes(objPath, bytes);

    auto repairResult = repairBlockReferences(objectsDir, refsDbPath);
    REQUIRE(repairResult.has_value());

    // Re-read the row: repair must NOT trust the truncated header's uncompressedSize.
    REQUIRE(sqlite3_open(refsDbPath.string().c_str(), &db) == SQLITE_OK);
    REQUIRE(sqlite3_prepare_v2(
                db,
                "SELECT block_size, uncompressed_size FROM block_references WHERE block_hash = ?",
                -1, &st, nullptr) == SQLITE_OK);
    sqlite3_bind_text(st, 1, targetHash.c_str(), -1, SQLITE_TRANSIENT);
    REQUIRE(sqlite3_step(st) == SQLITE_ROW);
    const int64_t repairedBlockSize = sqlite3_column_int64(st, 0);
    const int64_t repairedUncompressed = sqlite3_column_int64(st, 1);
    sqlite3_finalize(st);
    sqlite3_close(db);

    CHECK(repairedBlockSize == truncatedDiskSize);
    CHECK(repairedUncompressed == truncatedDiskSize);
    CHECK(repairedUncompressed != origUncompressed);
}

TEST_CASE("StorageEngine retrieve with verifyReads=true validates CNRK blocks",
          "[storage][integrity][compression][catch2]") {
    TempDirGuard tmp("yams_verify_reads_cnrk_");
    StorageConfig cfg{
        .basePath = tmp.path, .shardDepth = 2, .mutexPoolSize = 16, .verifyReads = true};
    StorageEngine engine(std::move(cfg));

    const auto content = makeCompressible(8192, 23);
    const auto hash = crypto::SHA256Hasher::hash(content);
    const auto cnrkBlob = makeCnrkBlob(content);
    REQUIRE(engine.store(hash, cnrkBlob).has_value());

    // Intact CNRK block succeeds under verifyReads=true.
    auto ok = engine.retrieve(hash);
    REQUIRE(ok.has_value());
    CHECK(ok.value() == cnrkBlob);

    // Corrupted CNRK payload bit fails under verifyReads=true.
    auto badBlob = cnrkBlob;
    badBlob.back() ^= std::byte{0x01};
    writeFileBytes(objectPathFor(tmp.path, hash), badBlob);
    auto corruptedRes = engine.retrieve(hash);
    CHECK_FALSE(corruptedRes.has_value());

    // Truncated CNRK block fails under verifyReads=true with CorruptedData.
    auto truncatedBlob = cnrkBlob;
    truncatedBlob.pop_back();
    writeFileBytes(objectPathFor(tmp.path, hash), truncatedBlob);
    auto truncatedRes = engine.retrieve(hash);
    REQUIRE_FALSE(truncatedRes.has_value());
    CHECK(truncatedRes.error().code == ErrorCode::CorruptedData);
}

TEST_CASE("CompressedStorageEngine::retrieve rejects truncated and extended CNRK blobs",
          "[storage][integrity][compression][catch2]") {
    TempDirGuard tmp("yams_truncated_cnrk_");
    StorageConfig cfg{.basePath = tmp.path, .shardDepth = 2, .mutexPoolSize = 16};
    std::shared_ptr<IStorageEngine> underlying = std::make_shared<StorageEngine>(std::move(cfg));

    CompressedStorageEngine::Config compCfg{};
    compCfg.enableCompression = true;
    compCfg.asyncCompression = false;
    compCfg.compressionThreshold = 1024;
    compCfg.policyRules.neverCompressBelow = 1024;
    compCfg.policyRules.enforceCpuUsageLimit = false;
    compCfg.policyRules.enforceConcurrentCompressionLimit = false;
    compCfg.policyRules.enforceFreeSpaceLimit = false;

    CompressedStorageEngine compressed(underlying, compCfg);
    const auto payload = makeCompressible(16 * 1024, 29);
    const auto hash = crypto::SHA256Hasher::hash(payload);
    REQUIRE(compressed.store(hash, payload).has_value());

    const auto objPath = objectPathFor(tmp.path, hash);
    const auto intactBlob = readFileBytes(objPath);
    REQUIRE(intactBlob.size() > CompressionHeader::SIZE);

    SECTION("truncated CNRK blob returns CorruptedData instead of raw bytes") {
        auto truncated = intactBlob;
        truncated.resize(intactBlob.size() - 3);
        writeFileBytes(objPath, truncated);

        auto res = compressed.retrieve(hash);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::CorruptedData);
    }

    SECTION("extended CNRK blob returns CorruptedData instead of raw bytes") {
        auto extended = intactBlob;
        extended.push_back(std::byte{0xAB});
        writeFileBytes(objPath, extended);

        auto res = compressed.retrieve(hash);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::CorruptedData);
    }
}

TEST_CASE("decodeFramedPayload and ManifestManager::deserialize reject malformed inputs cleanly",
          "[storage][integrity][regression][catch2]") {
    const auto sample = makeCompressible(4096, 31);
    auto encoded = compression::encodeFramedPayload(sample);
    REQUIRE(encoded.has_value());

    SECTION("decodeFramedPayload rejects truncated header") {
        std::vector<std::byte> truncated(encoded.value().begin(), encoded.value().begin() + 32);
        CHECK_FALSE(compression::decodeFramedPayload(truncated).has_value());
    }

    SECTION("decodeFramedPayload rejects uncompressedSize = UINT64_MAX") {
        auto parsed = CompressionHeader::parse(encoded.value());
        REQUIRE(parsed.has_value());
        auto header = parsed.value();
        header.uncompressedSize = std::numeric_limits<uint64_t>::max();
        auto headerBytes = header.serialize();

        auto mutated = encoded.value();
        std::memcpy(mutated.data(), headerBytes.data(), headerBytes.size());
        CHECK_FALSE(compression::decodeFramedPayload(mutated).has_value());
    }

    SECTION("decodeFramedPayload rejects trailing bytes") {
        auto mutated = encoded.value();
        mutated.push_back(std::byte{0x42});
        CHECK_FALSE(compression::decodeFramedPayload(mutated).has_value());
    }

    SECTION("ManifestManager::deserialize rejects malformed and truncated inputs") {
        manifest::ManifestManager::Config cfg;
        cfg.enableCaching = false;
        manifest::ManifestManager manager(cfg);

        // Empty input
        CHECK_FALSE(manager.deserialize({}).has_value());

        // Truncated CNRK header passed to manifest deserializer
        std::vector<std::byte> truncatedHeader(encoded.value().begin(),
                                               encoded.value().begin() + 24);
        CHECK_FALSE(manager.deserialize(truncatedHeader).has_value());

        // Oversized varint / garbage protobuf bytes
        std::vector<std::byte> badVarint(64, std::byte{0xFF});
        CHECK_FALSE(manager.deserialize(badVarint).has_value());

        // Valid manifest with trailing garbage bytes
        FileInfo fileInfo{};
        fileInfo.hash = crypto::SHA256Hasher::hash(sample);
        fileInfo.size = sample.size();
        fileInfo.originalName = "sample.txt";
        fileInfo.mimeType = "text/plain";
        std::vector<manifest::ChunkRef> chunks{
            {.hash = fileInfo.hash, .offset = 0, .size = static_cast<uint32_t>(sample.size())}};
        auto created = manager.createManifest(fileInfo, chunks);
        REQUIRE(created.has_value());
        auto serialized = manager.serialize(created.value());
        REQUIRE(serialized.has_value());

        auto withTrailing = serialized.value();
        withTrailing.push_back(std::byte{0xDE});
        withTrailing.push_back(std::byte{0xAD});
        withTrailing.push_back(std::byte{0xBE});
        withTrailing.push_back(std::byte{0xEF});
        // Must either fail cleanly or never crash/throw.
        auto trailingRes = manager.deserialize(withTrailing);
        (void)trailingRes;
    }
}
