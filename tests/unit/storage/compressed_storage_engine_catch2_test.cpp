// Catch2 tests for compressed storage engine
// Migrated from GTest: compressed_storage_engine_test.cpp
// NOTE: Some GTest tests referenced APIs that don't exist in the actual headers.
// This file tests the actual CompressedStorageEngine API as documented.

#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <format>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <thread>
#include <vector>

#include <yams/compression/compression_header.h>
#include <yams/compression/compression_policy.h>
#include <yams/compression/compression_stats.h>
#include <yams/crypto/hasher.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/storage_engine.h>

#include "common/test_helpers_catch2.h"
#include "src/compression/zstandard_compressor.h"

using namespace yams;
using namespace yams::storage;
using namespace yams::compression;

namespace {

std::vector<std::byte> generateCompressibleData(size_t size) {
    std::vector<std::byte> data(size);
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> pattern(0, 15);
    std::byte patternByte = static_cast<std::byte>(pattern(gen));
    for (size_t i = 0; i < size; ++i) {
        if (i % 16 == 0) {
            patternByte = static_cast<std::byte>(pattern(gen));
        }
        data[i] = patternByte;
    }
    return data;
}

std::vector<std::byte> generateHighEntropyData(size_t size) {
    std::vector<std::byte> data(size);
    uint64_t state = 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < size; ++i) {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        data[i] = static_cast<std::byte>((state * 0x2545F4914F6CDD1DULL) >> 56);
    }
    return data;
}

void disableLiveResourceGates(CompressionPolicy::Rules& rules) {
    rules.enforceCpuUsageLimit = false;
    rules.enforceConcurrentCompressionLimit = false;
    rules.enforceFreeSpaceLimit = false;
}

struct CompressedStorageFixture {
    CompressedStorageFixture() {
        testDir = std::filesystem::temp_directory_path() /
                  std::format("yams_compressed_catch2_{}",
                              std::chrono::steady_clock::now().time_since_epoch().count());
        storagePath = testDir / "storage";
        std::filesystem::create_directories(storagePath);

        // Create underlying storage engine
        StorageConfig storageConfig{.basePath = storagePath, .shardDepth = 2, .mutexPoolSize = 64};
        underlying = std::make_shared<StorageEngine>(std::move(storageConfig));
    }

    ~CompressedStorageFixture() {
        underlying.reset();
        std::error_code ec;
        std::filesystem::remove_all(testDir, ec);
    }

    std::filesystem::path testDir;
    std::filesystem::path storagePath;
    std::shared_ptr<StorageEngine> underlying;
};

class CapturingStorageEngine final : public IStorageEngine {
public:
    Result<void> store(std::string_view hash, std::span<const std::byte> data) override {
        std::lock_guard lock(mutex_);
        objects_[std::string(hash)] = std::vector<std::byte>(data.begin(), data.end());
        return {};
    }

    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override {
        auto raw = retrieveRaw(hash);
        if (!raw) {
            return raw.error();
        }
        return raw.value().data;
    }

    Result<RawObject> retrieveRaw(std::string_view hash) const override {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(std::string(hash));
        if (it == objects_.end()) {
            return Error{ErrorCode::ChunkNotFound, "captured key not found"};
        }
        RawObject out;
        out.data = it->second;
        auto parsed = CompressionHeader::parse(out.data);
        if (parsed) {
            const auto& header = parsed.value();
            if (header.compressedSize <= out.data.size() &&
                out.data.size() ==
                    CompressionHeader::SIZE + static_cast<size_t>(header.compressedSize)) {
                out.header = header;
            }
        }
        return out;
    }

    Result<bool> exists(std::string_view hash) const noexcept override {
        try {
            std::lock_guard lock(mutex_);
            return objects_.contains(std::string(hash));
        } catch (...) {
            return Error{ErrorCode::InternalError, "exists failed"};
        }
    }

    Result<void> remove(std::string_view hash) override {
        std::lock_guard lock(mutex_);
        objects_.erase(std::string(hash));
        return {};
    }

    Result<uint64_t> getBlockSize(std::string_view hash) const override {
        auto raw = retrieveRaw(hash);
        if (!raw) {
            return raw.error();
        }
        return static_cast<uint64_t>(raw.value().data.size());
    }

    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override {
        return std::async(std::launch::async,
                          [this, hash = std::string(hash),
                           copy = std::vector<std::byte>(data.begin(), data.end())]() {
                              return store(hash, copy);
                          });
    }

    std::future<Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view hash) const override {
        return std::async(std::launch::async,
                          [this, hash = std::string(hash)]() { return retrieve(hash); });
    }

    std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const override {
        return std::async(std::launch::async,
                          [this, hash = std::string(hash)]() { return retrieveRaw(hash); });
    }

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override {
        {
            std::lock_guard lock(mutex_);
            ++batchCalls_;
        }
        std::vector<Result<void>> out;
        out.reserve(items.size());
        for (const auto& [hash, data] : items) {
            out.push_back(store(hash, data));
        }
        return out;
    }

    yams::storage::StorageStats getStats() const noexcept override { return {}; }

    Result<std::vector<std::string>> list(std::string_view = "") const override {
        std::lock_guard lock(mutex_);
        std::vector<std::string> keys;
        for (const auto& [k, _] : objects_) {
            keys.push_back(k);
        }
        return keys;
    }

    Result<uint64_t> getStorageSize() const override {
        std::lock_guard lock(mutex_);
        uint64_t total = 0;
        for (const auto& [_, data] : objects_) {
            total += data.size();
        }
        return total;
    }

    std::vector<std::byte> captured(std::string_view hash) const {
        std::lock_guard lock(mutex_);
        return objects_.at(std::string(hash));
    }

    std::size_t batchCalls() const {
        std::lock_guard lock(mutex_);
        return batchCalls_;
    }

private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<std::byte>> objects_;
    std::size_t batchCalls_{0};
};

struct ScopedZstdUnavailable {
    ScopedZstdUnavailable() {
        CompressionRegistry::instance().registerCompressor(CompressionAlgorithm::Zstandard,
                                                           [] { return nullptr; });
    }

    ~ScopedZstdUnavailable() {
        CompressionRegistry::instance().registerCompressor(CompressionAlgorithm::Zstandard, [] {
            return std::make_unique<ZstandardCompressor>();
        });
    }
};

} // namespace

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine basic store retrieve",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.compressionThreshold = 1024;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    // Generate test data
    auto data = generateCompressibleData(4096);
    std::string hash(64, 'a'); // Valid 64-char hash

    // Store data
    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    // Retrieve data
    auto retrieveResult = engine->retrieve(hash);
    REQUIRE(retrieveResult.has_value());
    CHECK((retrieveResult.value() == data));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine exists check",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.compressionThreshold = 1024;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::string hash(64, 'b');
    auto data = generateCompressibleData(2048);

    // Check non-existent
    auto exists1 = engine->exists(hash);
    REQUIRE(exists1.has_value());
    CHECK_FALSE(exists1.value());

    // Store and check again
    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    auto exists2 = engine->exists(hash);
    REQUIRE(exists2.has_value());
    CHECK((exists2.value()));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine compression disabled",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);
    CHECK_FALSE(engine->isCompressionEnabled());

    std::string hash(64, 'c');
    auto data = generateCompressibleData(4096);

    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    auto retrieveResult = engine->retrieve(hash);
    REQUIRE(retrieveResult.has_value());
    CHECK((retrieveResult.value() == data));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine toggle compression",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);
    CHECK((engine->isCompressionEnabled()));

    engine->setCompressionEnabled(false);
    CHECK_FALSE(engine->isCompressionEnabled());

    engine->setCompressionEnabled(true);
    CHECK((engine->isCompressionEnabled()));
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "CompressedStorageEngine compressExisting and decompressExisting rewrite on disk",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = false;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::string hash(64, 'e');
    auto data = generateCompressibleData(8192);

    // Store uncompressed first.
    REQUIRE(engine->store(hash, data).has_value());
    auto rawBefore = underlying->retrieveRaw(hash);
    REQUIRE(rawBefore.has_value());
    CHECK_FALSE(rawBefore.value().header.has_value());
    CHECK(rawBefore.value().data.size() == data.size());

    // compressExisting(force=true) must replace the on-disk object with compressed bytes.
    REQUIRE(engine->compressExisting(hash, true).has_value());
    auto rawCompressed = underlying->retrieveRaw(hash);
    REQUIRE(rawCompressed.has_value());
    CHECK(CompressionHeader::parse(rawCompressed.value().data).has_value());
    CHECK(rawCompressed.value().data.size() < data.size());

    auto roundTrip = engine->retrieve(hash);
    REQUIRE(roundTrip.has_value());
    CHECK(roundTrip.value() == data);

    // decompressExisting() must replace the on-disk object back with uncompressed bytes.
    REQUIRE(engine->decompressExisting(hash).has_value());
    auto rawDecompressed = underlying->retrieveRaw(hash);
    REQUIRE(rawDecompressed.has_value());
    CHECK_FALSE(CompressionHeader::parse(rawDecompressed.value().data).has_value());
    CHECK(rawDecompressed.value().data == data);
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine statistics",
                 "[storage][compressed][stats][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.compressionThreshold = 1024;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    // Store multiple objects
    for (int i = 0; i < 5; ++i) {
        std::string hash = std::format("{:064x}", i);
        auto data = generateCompressibleData(4096 + i * 100);
        auto storeResult = engine->store(hash, data);
        REQUIRE(storeResult.has_value());
    }

    // Get stats
    auto stats = engine->getStats();
    CHECK((stats.totalObjects.load() > 0));

    auto compressionStats = engine->getCompressionStats();
    // Check that stats have reasonable values
    static_cast<void>(compressionStats.totalCompressedFiles.load());
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine remove",
                 "[storage][compressed][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::string hash(64, 'd');
    auto data = generateCompressibleData(2048);

    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());
    REQUIRE(engine->exists(hash).value());

    auto removeResult = engine->remove(hash);
    REQUIRE(removeResult.has_value());
    CHECK_FALSE(engine->exists(hash).value());
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "storeBatchWithSizes returns exact stored sizes and reuses batch worker pool",
                 "[storage][compressed][batch][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.compressionThreshold = 1024;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    // Run 3 consecutive multi-item batches to exercise persistent pool reuse.
    for (int round = 0; round < 3; ++round) {
        std::vector<std::pair<std::string, std::vector<std::byte>>> batch;
        batch.reserve(8);
        for (int i = 0; i < 8; ++i) {
            std::string hash = std::format("{:064x}", round * 100 + i + 1);
            // Mix small (uncompressed) and large compressible payloads.
            auto data = (i % 2 == 0) ? generateCompressibleData(256)
                                     : generateCompressibleData(4096 + i * 64);
            batch.emplace_back(std::move(hash), std::move(data));
        }

        auto sizes = engine->storeBatchWithSizes(batch);
        REQUIRE(sizes.size() == batch.size());
        for (std::size_t i = 0; i < batch.size(); ++i) {
            REQUIRE(sizes[i].has_value());
            auto diskSize = engine->getBlockSize(batch[i].first);
            REQUIRE(diskSize.has_value());
            CHECK(sizes[i].value() == diskSize.value());
            if (i % 2 == 0) {
                CHECK(sizes[i].value() == batch[i].second.size());
            } else {
                CHECK(sizes[i].value() < batch[i].second.size());
            }
            auto roundTrip = engine->retrieve(batch[i].first);
            REQUIRE(roundTrip.has_value());
            CHECK(roundTrip.value() == batch[i].second);
        }
    }
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine policy rules",
                 "[storage][compressed][policy][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    // Get and set policy rules
    auto rules = engine->getPolicyRules();

    CompressionPolicy::Rules newRules;
    newRules.neverCompressBelow = 8192;                      // Change from default 4096
    newRules.alwaysCompressAbove = 5ULL * 1024ULL * 1024ULL; // 5MB instead of 10MB
    engine->setPolicyRules(newRules);

    auto updatedRules = engine->getPolicyRules();
    CHECK((updatedRules.neverCompressBelow == 8192));
    CHECK((updatedRules.alwaysCompressAbove == 5ULL * 1024ULL * 1024ULL));

    auto data = generateCompressibleData(4096);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));
    REQUIRE(engine->store(hash, data).has_value());

    auto raw = underlying->retrieveRaw(hash);
    REQUIRE(raw.has_value());
    CHECK_FALSE(raw.value().header.has_value());
    CHECK((raw.value().data == data));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine concurrent access",
                 "[storage][compressed][concurrent][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    const int numThreads = 4;
    const int itemsPerThread = 10;
    std::vector<std::thread> threads;
    std::atomic<int> successCount{0};

    for (int t = 0; t < numThreads; ++t) {
        threads.emplace_back([&engine, &successCount, t]() {
            for (int i = 0; i < itemsPerThread; ++i) {
                std::string hash = std::format("{:064x}", t * 1000 + i);
                auto data = generateCompressibleData(2048);
                if (engine->store(hash, data).has_value()) {
                    successCount++;
                }
            }
        });
    }

    for (auto& thread : threads) {
        thread.join();
    }

    CHECK((successCount.load() == numThreads * itemsPerThread));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine async operations",
                 "[storage][compressed][async][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = true;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::string hash(64, 'e');
    auto data = generateCompressibleData(4096);

    // Async store
    auto storeFuture = engine->storeAsync(hash, data);
    auto storeResult = storeFuture.get();
    REQUIRE(storeResult.has_value());

    // Async retrieve
    auto retrieveFuture = engine->retrieveAsync(hash);
    auto retrieveResult = retrieveFuture.get();
    REQUIRE(retrieveResult.has_value());
    CHECK((retrieveResult.value() == data));
}

TEST_CASE_METHOD(CompressedStorageFixture, "CompressedStorageEngine batch operations",
                 "[storage][compressed][batch][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::vector<std::pair<std::string, std::vector<std::byte>>> items;
    for (int i = 0; i < 5; ++i) {
        std::string hash = std::format("{:064x}", 100 + i);
        items.emplace_back(hash, generateCompressibleData(1024));
    }

    auto results = engine->storeBatch(items);
    CHECK((results.size() == items.size()));

    int successCount = 0;
    for (const auto& result : results) {
        if (result.has_value()) {
            successCount++;
        }
    }
    CHECK((successCount == static_cast<int>(items.size())));
}

TEST_CASE("CompressedStorageEngine preserves the underlying batch boundary",
          "[storage][compressed][batch][boundary][catch2]") {
    auto underlying = std::make_shared<CapturingStorageEngine>();
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.compressionThreshold = 64;
    config.asyncCompression = false;
    disableLiveResourceGates(config.policyRules);
    CompressedStorageEngine engine(underlying, config);

    std::vector<std::pair<std::string, std::vector<std::byte>>> items;
    items.emplace_back(std::string(64, 'a'), generateCompressibleData(1024));
    items.emplace_back(std::string(64, 'b'), generateHighEntropyData(1024));

    auto results = engine.storeBatch(items);
    REQUIRE(results.size() == items.size());
    REQUIRE(results[0].has_value());
    REQUIRE(results[1].has_value());
    CHECK(underlying->batchCalls() == 1);
    auto first = engine.retrieve(items[0].first);
    REQUIRE(first.has_value());
    CHECK(first.value() == items[0].second);
    auto second = engine.retrieve(items[1].first);
    REQUIRE(second.has_value());
    CHECK(second.value() == items[1].second);
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "CompressedStorageEngine does not treat KRNC-prefixed raw data as compressed",
                 "[storage][compressed][header][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    std::string hash = std::format("{:064x}", 0xabc123);
    std::vector<std::byte> data(CompressionHeader::SIZE, std::byte{0x42});
    const uint32_t magic = CompressionHeader::MAGIC;
    std::memcpy(data.data(), &magic, sizeof(magic));

    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    auto retrieveResult = engine->retrieve(hash);
    REQUIRE(retrieveResult.has_value());
    CHECK((retrieveResult.value() == data));
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "CompressedStorageEngine stores blocks that base StorageEngine can verify",
                 "[storage][compressed][integrity][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    auto data = generateCompressibleData(8192);
    auto hasher = yams::crypto::createSHA256Hasher();
    auto hash = hasher->hash(data);

    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    auto verifyResult = underlying->verify();
    REQUIRE(verifyResult.has_value());
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "CompressedStorageEngine stores original bytes when compression is not smaller",
                 "[storage][compressed][optimality][catch2]") {
    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    auto engine = std::make_unique<CompressedStorageEngine>(underlying, config);

    auto data = generateHighEntropyData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    auto storeResult = engine->store(hash, data);
    REQUIRE(storeResult.has_value());

    auto raw = underlying->retrieveRaw(hash);
    REQUIRE(raw.has_value());
    CHECK_FALSE(raw.value().header.has_value());
    CHECK((raw.value().data.size() == data.size()));
    CHECK((raw.value().data == data));
}

TEST_CASE("CompressedStorageEngine compresses before generic backend store",
          "[storage][compressed][backend][remote][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data = generateCompressibleData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    REQUIRE(engine.store(hash, data).has_value());

    auto uploaded = capturing->captured(hash);
    CHECK((uploaded.size() < data.size()));
    CHECK((CompressionHeader::parse(uploaded).has_value()));

    auto readBack = engine.retrieve(hash);
    REQUIRE(readBack.has_value());
    CHECK((readBack.value() == data));
}

TEST_CASE("CompressedStorageEngine stores incompressible bytes unchanged for generic backend",
          "[storage][compressed][backend][remote][optimality][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data = generateHighEntropyData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    REQUIRE(engine.store(hash, data).has_value());

    auto uploaded = capturing->captured(hash);
    CHECK((uploaded == data));
    CHECK_FALSE(CompressionHeader::parse(uploaded).has_value());
}

TEST_CASE("CompressedStorageEngine rejects CRC corruption when bypass environment is set",
          "[storage][compressed][backend][corrupt][catch2]") {
    yams::test::ScopedEnvVar skipCrc("YAMS_SKIP_DECOMPRESS_CRC", std::string("1"));
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data = generateCompressibleData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    REQUIRE(engine.store(hash, data).has_value());
    auto corrupted = capturing->captured(hash);
    REQUIRE((corrupted.size() > CompressionHeader::SIZE));

    SECTION("compressed payload CRC") {
        corrupted[CompressionHeader::SIZE] ^= std::byte{0x01};
        REQUIRE(capturing->store(hash, corrupted).has_value());

        auto readBack = engine.retrieve(hash);
        REQUIRE_FALSE(readBack.has_value());
        CHECK((readBack.error().code == ErrorCode::HashMismatch));
    }

    SECTION("decompressed payload CRC") {
        auto parsed = CompressionHeader::parse(corrupted);
        REQUIRE(parsed.has_value());
        auto header = parsed.value();
        header.uncompressedCRC32 ^= 0x01;
        auto serialized = header.serialize();
        std::copy(serialized.begin(), serialized.end(), corrupted.begin());
        REQUIRE(capturing->store(hash, corrupted).has_value());

        auto readBack = engine.retrieve(hash);
        REQUIRE_FALSE(readBack.has_value());
        CHECK((readBack.error().code == ErrorCode::HashMismatch));
    }
}

TEST_CASE("CompressedStorageEngine rejects truncated or extended CNRK frames as CorruptedData",
          "[storage][compressed][backend][corrupt][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    CompressionHeader header;
    header.algorithm = static_cast<uint8_t>(CompressionAlgorithm::Zstandard);
    header.level = 3;
    header.uncompressedSize = 100;
    header.compressedSize = 10;

    SECTION("truncated CNRK payload") {
        auto raw = header.serialize();
        raw.resize(CompressionHeader::SIZE + 5, std::byte{0x5a});
        std::string hash(64, 'f');
        REQUIRE(capturing->store(hash, raw).has_value());

        auto rawObject = engine.retrieveRaw(hash);
        REQUIRE(rawObject.has_value());
        CHECK_FALSE(rawObject.value().header.has_value());

        auto readBack = engine.retrieve(hash);
        REQUIRE_FALSE(readBack.has_value());
        CHECK((readBack.error().code == ErrorCode::CorruptedData));
    }

    SECTION("extended CNRK payload with trailing bytes") {
        auto raw = header.serialize();
        raw.resize(CompressionHeader::SIZE + 14, std::byte{0x5a});
        std::string hash(64, 'e');
        REQUIRE(capturing->store(hash, raw).has_value());

        auto rawObject = engine.retrieveRaw(hash);
        REQUIRE(rawObject.has_value());
        CHECK_FALSE(rawObject.value().header.has_value());

        auto readBack = engine.retrieve(hash);
        REQUIRE_FALSE(readBack.has_value());
        CHECK((readBack.error().code == ErrorCode::CorruptedData));
    }
}

TEST_CASE("CompressedStorageEngine stores raw bytes when compressor is unavailable",
          "[storage][compressed][backend][registry][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data = generateCompressibleData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    {
        ScopedZstdUnavailable unavailable;
        REQUIRE(engine.store(hash, data).has_value());
    }

    auto uploaded = capturing->captured(hash);
    CHECK((uploaded == data));
    CHECK_FALSE(CompressionHeader::parse(uploaded).has_value());
}

TEST_CASE("CompressedStorageEngine rejects compressed bytes when decompressor is unavailable",
          "[storage][compressed][backend][registry][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data = generateCompressibleData(8192);
    auto hash = yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data));

    REQUIRE(engine.store(hash, data).has_value());
    auto uploaded = capturing->captured(hash);
    REQUIRE(CompressionHeader::parse(uploaded).has_value());

    {
        ScopedZstdUnavailable unavailable;
        auto readBack = engine.retrieve(hash);
        REQUIRE_FALSE(readBack.has_value());
        CHECK((readBack.error().code == ErrorCode::InvalidArgument));
    }
}

TEST_CASE("CompressedStorageEngine shutdown clears queued async compression jobs",
          "[storage][compressed][async][shutdown][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.maxAsyncQueue = 4;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    REQUIRE(engine.testing_enqueueCompressionJob(std::string(64, '1')).has_value());
    REQUIRE(engine.testing_enqueueCompressionJob(std::string(64, '2')).has_value());
    CHECK((engine.testing_asyncQueueDepth() == 2));

    engine.testing_shutdownAsyncWorkers();

    CHECK((engine.testing_asyncQueueDepth() == 0));
    CHECK((engine.waitForAsyncOperations(std::chrono::milliseconds{0})));
    auto rejected = engine.testing_enqueueCompressionJob(std::string(64, '3'));
    REQUIRE_FALSE(rejected.has_value());
    CHECK((rejected.error().code == ErrorCode::SystemShutdown));
}

TEST_CASE("CompressedStorageEngine triggerCompressionScan queues uncompressed objects",
          "[storage][compressed][scan][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = true;
    config.maxAsyncQueue = 100;
    config.compressionThreshold = 0;
    config.policyRules.neverCompressBelow = 0;
    config.policyRules.neverCompressBefore = std::chrono::hours{0};
    disableLiveResourceGates(config.policyRules);
    config.policyRules.defaultZstdLevel = 3;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    auto data1 = generateCompressibleData(4096);
    auto hash1 = crypto::createSHA256Hasher()->hash(data1);
    auto data2 = generateCompressibleData(8192);
    auto hash2 = crypto::createSHA256Hasher()->hash(data2);

    REQUIRE(capturing->store(hash1, data1).has_value());
    REQUIRE(capturing->store(hash2, data2).has_value());

    auto queued = engine.triggerCompressionScan();
    REQUIRE(queued.has_value());
    CHECK((queued.value() == 2));

    bool finished = engine.waitForAsyncOperations(std::chrono::seconds{5});
    CHECK((finished));

    auto uploaded1 = capturing->captured(hash1);
    CHECK((CompressionHeader::parse(uploaded1).has_value()));

    auto uploaded2 = capturing->captured(hash2);
    CHECK((CompressionHeader::parse(uploaded2).has_value()));
}

TEST_CASE("CompressedStorageEngine fast-skips already-compressed magic headers",
          "[storage][compressed][incompressible][hot-path][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    struct MagicSample {
        const char* name;
        std::vector<uint8_t> prefix;
        std::size_t offset{0};
    };

    const std::vector<MagicSample> samples = {
        {"png", {0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}},
        {"jpeg", {0xFF, 0xD8, 0xFF, 0xE0}},
        {"gif89a", {'G', 'I', 'F', '8', '9', 'a'}},
        {"webp", {'R', 'I', 'F', 'F', 0x00, 0x10, 0x00, 0x00, 'W', 'E', 'B', 'P'}},
        {"zip", {'P', 'K', 0x03, 0x04}},
        {"gzip", {0x1F, 0x8B, 0x08, 0x00}},
        {"zstd", {0x28, 0xB5, 0x2F, 0xFD}},
        {"xz", {0xFD, '7', 'z', 'X', 'Z', 0x00}},
        {"bzip2", {'B', 'Z', 'h', '9'}},
        {"lz4", {0x04, 0x22, 0x4D, 0x18}},
        {"mp4_ftyp", {0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p'}},
        {"ogg", {'O', 'g', 'g', 'S'}},
        {"flac", {'f', 'L', 'a', 'C'}},
        {"woff2", {'w', 'O', 'F', '2'}},
        {"7z", {'7', 'z', 0xBC, 0xAF, 0x27, 0x1C}},
        {"rar", {'R', 'a', 'r', '!'}},
        {"cnrk_raw", {'C', 'N', 'R', 'K'}},
    };

    // Build highly repetitive payloads after each magic prefix: if Zstd were called,
    // it would compress these from 8 KiB down to < 100 bytes. Fast-skip must leave them raw.
    std::vector<std::pair<std::string, std::vector<std::byte>>> batchItems;
    for (std::size_t i = 0; i < samples.size(); ++i) {
        std::vector<std::byte> payload(8192, std::byte{0x41});
        for (std::size_t j = 0; j < samples[i].prefix.size(); ++j) {
            payload[samples[i].offset + j] = static_cast<std::byte>(samples[i].prefix[j]);
        }

        const auto hash = std::format("{:064x}", 0x1000 + i);
        REQUIRE(engine.store(hash, payload).has_value());
        const auto stored = capturing->captured(hash);
        INFO("Format: " << samples[i].name);
        CHECK((stored == payload));
        CHECK_FALSE(CompressionHeader::parse(stored).has_value());

        const auto roundTrip = engine.retrieve(hash);
        REQUIRE(roundTrip.has_value());
        CHECK((roundTrip.value() == payload));

        batchItems.emplace_back(std::format("{:064x}", 0x2000 + i), payload);
    }

    // Also verify prepareBatch / storeBatch skips all incompressible items without compressing.
    auto batchResults = engine.storeBatch(batchItems);
    REQUIRE(batchResults.size() == batchItems.size());
    for (std::size_t i = 0; i < batchItems.size(); ++i) {
        REQUIRE(batchResults[i].has_value());
        const auto stored = capturing->captured(batchItems[i].first);
        CHECK((stored == batchItems[i].second));
        CHECK_FALSE(CompressionHeader::parse(stored).has_value());
    }

    const auto stats = engine.getCompressionStats();
    CHECK(stats.totalCompressedFiles.load() == 0);
    CHECK(stats.onDemandCompressions.load() == 0);
}

TEST_CASE("CompressedStorageEngine atomic stats remain accurate under concurrent store/retrieve",
          "[storage][compressed][stats][concurrency][catch2]") {
    auto capturing = std::make_shared<CapturingStorageEngine>();

    CompressedStorageEngine::Config config;
    config.enableCompression = true;
    config.asyncCompression = false;
    config.compressionThreshold = 64;
    config.policyRules.neverCompressBelow = 64;

    CompressedStorageEngine engine(std::static_pointer_cast<IStorageEngine>(capturing), config);

    constexpr std::size_t kThreads = 8;
    constexpr std::size_t kItemsPerThread = 20;
    constexpr std::size_t kPayloadSize = 4096;

    std::vector<std::thread> workers;
    std::atomic<std::size_t> failures{0};
    workers.reserve(kThreads);

    for (std::size_t t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            for (std::size_t i = 0; i < kItemsPerThread; ++i) {
                std::vector<std::byte> payload(kPayloadSize,
                                               static_cast<std::byte>((t + i) & 0x7F));
                const auto hash = std::format("{:032x}{:032x}", t + 1, i + 1);
                if (!engine.store(hash, payload).has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                auto retrieved = engine.retrieve(hash);
                if (!retrieved.has_value() || retrieved.value() != payload) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
                // Exercise concurrent stats snapshot reads alongside writes.
                if (i % 5 == 0) {
                    auto snap = engine.getCompressionStats();
                    (void)snap.totalCompressedFiles.load();
                }
            }
        });
    }

    for (auto& w : workers) {
        w.join();
    }

    REQUIRE(failures.load() == 0);

    constexpr std::size_t kTotalOps = kThreads * kItemsPerThread;
    const auto stats = engine.getCompressionStats();
    CHECK(stats.totalCompressedFiles.load() == kTotalOps);
    CHECK(stats.onDemandCompressions.load() == kTotalOps);
    CHECK(stats.totalUncompressedBytes.load() == kTotalOps * kPayloadSize);
    CHECK(stats.totalCompressedBytes.load() > 0);
    CHECK(stats.totalCompressedBytes.load() < stats.totalUncompressedBytes.load());
    CHECK(stats.totalSpaceSaved.load() ==
          stats.totalUncompressedBytes.load() - stats.totalCompressedBytes.load());

    REQUIRE(stats.algorithmStats.contains(CompressionAlgorithm::Zstandard));
    const auto& zstd = stats.algorithmStats.at(CompressionAlgorithm::Zstandard);
    CHECK(zstd.filesCompressed.load() == kTotalOps);
    CHECK(zstd.filesDecompressed.load() == kTotalOps);
    CHECK(zstd.compressionErrors.load() == 0);
    CHECK(zstd.decompressionErrors.load() == 0);
}

TEST_CASE_METHOD(CompressedStorageFixture,
                 "StorageEngine::replaceIfExists does not resurrect deleted blocks",
                 "[storage][compressed][hardening][catch2]") {
    const std::string hash(64, '7');
    auto payload = generateCompressibleData(2048);

    // Absent block must fail with ChunkNotFound and not be created.
    auto missing = underlying->replaceIfExists(hash, payload);
    REQUIRE_FALSE(missing.has_value());
    CHECK(missing.error().code == ErrorCode::ChunkNotFound);
    CHECK_FALSE(underlying->exists(hash).value());

    // Store, then remove (simulating GC), then replaceIfExists must not resurrect it.
    REQUIRE(underlying->store(hash, payload).has_value());
    REQUIRE(underlying->remove(hash).has_value());
    auto afterDelete = underlying->replaceIfExists(hash, payload);
    REQUIRE_FALSE(afterDelete.has_value());
    CHECK(afterDelete.error().code == ErrorCode::ChunkNotFound);
    CHECK_FALSE(underlying->exists(hash).value());
}

TEST_CASE("CompressedStorageEngine::retrieve honors StorageConfig::verifyReads",
          "[storage][compressed][verifyReads][hardening][catch2]") {
    const auto testDir =
        std::filesystem::temp_directory_path() /
        ("yams_comp_verify_" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::filesystem::create_directories(testDir);

    StorageConfig baseCfg;
    baseCfg.basePath = testDir;
    baseCfg.verifyReads = true;
    auto baseEngine = std::make_shared<StorageEngine>(baseCfg);

    CompressedStorageEngine::Config compCfg;
    compCfg.enableCompression = true;
    compCfg.asyncCompression = false;
    compCfg.compressionThreshold = 64;
    disableLiveResourceGates(compCfg.policyRules);
    CompressedStorageEngine engine(baseEngine, compCfg);

    auto payload = generateCompressibleData(2048);
    const std::string goodHash = yams::crypto::SHA256Hasher::hash(payload);
    REQUIRE(engine.store(goodHash, payload).has_value());
    auto okRead = engine.retrieve(goodHash);
    REQUIRE(okRead.has_value());
    CHECK(okRead.value() == payload);

    // Storing mismatched content under a different valid hex hash must fail verifyReads on read.
    const std::string wrongHash(64, 'a');
    REQUIRE(wrongHash != goodHash);
    REQUIRE(engine.store(wrongHash, payload).has_value());
    auto badRead = engine.retrieve(wrongHash);
    REQUIRE_FALSE(badRead.has_value());
    CHECK(badRead.error().code == ErrorCode::HashMismatch);

    std::error_code ec;
    std::filesystem::remove_all(testDir, ec);
}
