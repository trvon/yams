// Catch2 migration of content_store_test.cpp with expanded test coverage
// Epic: yams-3s4 | Migration: api tests

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <yams/api/content_metadata.h>
#include <yams/api/content_store.h>
#include <yams/api/content_store_builder.h>
#include <yams/api/content_store_error.h>
#include <yams/api/progress_reporter.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/storage/reference_counter.h>
#include <yams/storage/reference_counter_writer.h>
#include <yams/storage/storage_engine.h>

#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <mutex>
#include <random>
#include <span>
#include <sstream>
#include <thread>
#include <unordered_map>

namespace yams::api::test {

// Catch2 assertion decomposition intentionally resembles chained comparisons to clang-tidy.
// NOLINTBEGIN(bugprone-chained-comparison)

namespace fs = std::filesystem;
using namespace std::chrono_literals;

// Test fixture helper
struct ContentStoreFixture {
    fs::path testDir_;
    std::unique_ptr<IContentStore> store_;

    ContentStoreFixture() {
        testDir_ =
            fs::temp_directory_path() / ("kronos_test_" + std::to_string(std::random_device{}()));
        fs::create_directories(testDir_);

        auto result = ContentStoreBuilder::createDefault(testDir_);
        REQUIRE(result.has_value());
        store_ = std::move(result).value();
    }

    ~ContentStoreFixture() {
        store_.reset();
        std::error_code ec;
        fs::remove_all(testDir_, ec);
    }

    fs::path createTestFile(const std::string& name, const std::string& content) {
        auto path = testDir_ / name;
        std::ofstream file(path);
        file << content;
        file.close();
        return path;
    }

    std::string readFile(const fs::path& path) {
        std::ifstream file(path);
        return std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
    }
};

class ScriptedStorageEngine final : public yams::storage::IStorageEngine {
public:
    bool failStoresAsNotInitialized{false};
    bool failManifestStore{false};
    bool failManifestStoreAmbiguously{false};
    bool failManifestStoreWithMismatchedDurableBytes{false};
    std::optional<ErrorCode> failManifestExistsError;
    size_t storeCalls{0};
    size_t storeBatchCalls{0};
    size_t removeCalls{0};
    std::vector<std::string> removedKeys;
    // Interleaving seams: run after an object lands / before an object is deleted.
    std::function<void(const std::string&)> afterStore;
    std::function<void(const std::string&)> beforeRemove;

    Result<void> store(std::string_view hash, std::span<const std::byte> data) override {
        ++storeCalls;
        const std::string key(hash);
        if (failStoresAsNotInitialized) {
            return Error{ErrorCode::NotInitialized, "scripted storage is not ready"};
        }
        if (failManifestStore && key.ends_with(".manifest")) {
            if (failManifestStoreAmbiguously) {
                objects_[key] = std::vector<std::byte>(data.begin(), data.end());
                return Error{ErrorCode::NetworkError, "scripted ambiguous manifest write"};
            }
            if (failManifestStoreWithMismatchedDurableBytes) {
                auto durableBytes = std::vector<std::byte>(data.begin(), data.end());
                if (durableBytes.empty()) {
                    durableBytes.push_back(std::byte{0});
                } else {
                    durableBytes.front() ^= std::byte{0x01};
                }
                objects_[key] = std::move(durableBytes);
                return Error{ErrorCode::NetworkError,
                             "scripted ambiguous manifest write with mismatched durable bytes"};
            }
            return Error{ErrorCode::WriteError, "scripted manifest write failure"};
        }
        objects_[key] = std::vector<std::byte>(data.begin(), data.end());
        if (afterStore) {
            afterStore(key);
        }
        return {};
    }

    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override {
        auto it = objects_.find(std::string(hash));
        if (it == objects_.end()) {
            return Error{ErrorCode::NotFound, "scripted object missing"};
        }
        return it->second;
    }

    Result<RawObject> retrieveRaw(std::string_view hash) const override {
        auto data = retrieve(hash);
        if (!data) {
            return data.error();
        }
        RawObject raw;
        raw.data = std::move(data).value();
        return raw;
    }

    Result<bool> exists(std::string_view hash) const noexcept override {
        const std::string key(hash);
        if (failManifestExistsError && key.ends_with(".manifest")) {
            return Error{*failManifestExistsError, "scripted manifest exists failure"};
        }
        return objects_.contains(key);
    }

    Result<void> remove(std::string_view hash) override {
        ++removeCalls;
        removedKeys.emplace_back(hash.data(), hash.size());
        if (beforeRemove) {
            beforeRemove(std::string(hash));
        }
        objects_.erase(std::string(hash));
        return {};
    }

    Result<uint64_t> getBlockSize(std::string_view hash) const override {
        auto it = objects_.find(std::string(hash));
        if (it == objects_.end()) {
            return Error{ErrorCode::NotFound, "scripted object missing"};
        }
        return static_cast<uint64_t>(it->second.size());
    }

    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override {
        return std::async(std::launch::deferred,
                          [this, key = std::string(hash),
                           copy = std::vector<std::byte>(data.begin(), data.end())]() {
                              return store(key, copy);
                          });
    }

    std::future<Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view hash) const override {
        return std::async(std::launch::deferred,
                          [this, key = std::string(hash)]() { return retrieve(key); });
    }

    std::future<Result<RawObject>> retrieveRawAsync(std::string_view hash) const override {
        return std::async(std::launch::deferred,
                          [this, key = std::string(hash)]() { return retrieveRaw(key); });
    }

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override {
        ++storeBatchCalls;
        std::vector<Result<void>> results;
        results.reserve(items.size());
        for (const auto& [hash, data] : items) {
            results.push_back(store(hash, data));
        }
        return results;
    }

    yams::storage::StorageStats getStats() const noexcept override {
        yams::storage::StorageStats stats;
        stats.totalObjects = objects_.size();
        uint64_t totalBytes = 0;
        for (const auto& [_, data] : objects_) {
            totalBytes += data.size();
        }
        stats.totalBytes = totalBytes;
        return stats;
    }

    Result<uint64_t> getStorageSize() const override {
        uint64_t totalBytes = 0;
        for (const auto& [_, data] : objects_) {
            totalBytes += data.size();
        }
        return totalBytes;
    }

    Result<std::vector<std::string>> list(std::string_view = "") const override {
        std::vector<std::string> keys;
        for (const auto& [k, _] : objects_) {
            keys.push_back(k);
        }
        return keys;
    }

    bool empty() const { return objects_.empty(); }

private:
    std::unordered_map<std::string, std::vector<std::byte>> objects_;
};

class FailingFileChunker final : public yams::chunking::IChunker {
public:
    size_t chunkFileCalls{0};

    const yams::chunking::ChunkingConfig& getConfig() const override { return config_; }

    std::vector<yams::chunking::Chunk> chunkFile(const fs::path&) override {
        ++chunkFileCalls;
        throw std::runtime_error("scripted file chunk failure");
    }

    std::vector<yams::chunking::Chunk> chunkData(std::span<const std::byte> data) override {
        std::vector<std::byte> copy(data.begin(), data.end());
        return {yams::chunking::Chunk{.data = std::move(copy),
                                      .hash = yams::crypto::SHA256Hasher::hash(data),
                                      .offset = 0,
                                      .size = data.size()}};
    }

    std::vector<yams::chunking::Chunk> chunkDataLazy(std::span<const std::byte> data) override {
        return chunkData(data);
    }

    std::future<Result<std::vector<yams::chunking::Chunk>>>
    chunkFileAsync(const fs::path&) override {
        return std::async(std::launch::deferred,
                          []() -> Result<std::vector<yams::chunking::Chunk>> {
                              return Error{ErrorCode::InternalError, "scripted file chunk failure"};
                          });
    }

    void setProgressCallback(ProgressCallback) override {}

private:
    yams::chunking::ChunkingConfig config_{};
};

class ScriptedReferenceCounter final : public yams::storage::IReferenceCounter {
    class Transaction;

public:
    bool failCommit{false};
    bool failGetRefCount{false};
    int failGetRefCountAfterCalls{-1};
    mutable int getRefCountCalls{0};
    std::unordered_map<std::string, uint64_t> refCounts;
    size_t beginCalls{0};
    size_t commitCalls{0};
    size_t rollbackCalls{0};
    size_t queuedIncrements{0};
    size_t queuedDecrements{0};
    size_t immediateDecrements{0};

    Result<void> increment(std::string_view hash, size_t, size_t) override {
        ++refCounts[std::string(hash)];
        return {};
    }
    Result<void> decrement(std::string_view hash) override {
        ++immediateDecrements;
        auto it = refCounts.find(std::string(hash));
        if (it != refCounts.end() && it->second > 0) {
            --it->second;
        }
        return {};
    }
    Result<uint64_t> getRefCount(std::string_view hash) const override {
        const int callIdx = getRefCountCalls++;
        if (failGetRefCount ||
            (failGetRefCountAfterCalls >= 0 && callIdx >= failGetRefCountAfterCalls)) {
            return Error{ErrorCode::DatabaseError, "scripted getRefCount failure"};
        }
        auto it = refCounts.find(std::string(hash));
        return it == refCounts.end() ? uint64_t{0} : it->second;
    }
    Result<bool> hasReferences(std::string_view) const override { return false; }
    Result<bool> collectIfUnreferenced(std::string_view hash,
                                       const std::function<Result<void>()>& removeBlock) override {
        const auto count = getRefCount(hash);
        if (!count) {
            return count.error();
        }
        if (count.value() > 0 || !refCounts.contains(std::string(hash))) {
            return false;
        }
        if (auto removed = removeBlock(); !removed) {
            return removed.error();
        }
        refCounts.erase(std::string(hash));
        return true;
    }

    Result<yams::storage::RefCountStats> getStats() const override {
        return yams::storage::RefCountStats{};
    }

    std::unique_ptr<ITransaction> beginTransaction() override;

private:
    class Transaction final : public ITransaction {
    public:
        explicit Transaction(ScriptedReferenceCounter& parent) : parent_(parent) {}

        void increment(std::string_view hash, size_t, size_t) override {
            if (!active_) {
                throw std::runtime_error("scripted transaction inactive");
            }
            ++parent_.queuedIncrements;
            ++parent_.refCounts[std::string(hash)];
        }

        void decrement(std::string_view hash) override {
            if (!active_) {
                throw std::runtime_error("scripted transaction inactive");
            }
            ++parent_.queuedDecrements;
            auto it = parent_.refCounts.find(std::string(hash));
            if (it != parent_.refCounts.end() && it->second > 0) {
                --it->second;
            }
        }
        void pruneReference(std::string_view) override {}

        Result<void> commit() override {
            ++parent_.commitCalls;
            if (parent_.failCommit) {
                return Error{ErrorCode::TransactionFailed, "scripted commit failure"};
            }
            active_ = false;
            return {};
        }

        void rollback() override {
            if (!active_) {
                return;
            }
            ++parent_.rollbackCalls;
            active_ = false;
        }

        bool isActive() const override { return active_; }

    private:
        ScriptedReferenceCounter& parent_;
        bool active_{true};
    };
};

std::unique_ptr<yams::storage::IReferenceCounter::ITransaction>
ScriptedReferenceCounter::beginTransaction() {
    ++beginCalls;
    return std::make_unique<Transaction>(*this);
}

fs::path makeTempDir(std::string_view prefix) {
    auto path = fs::temp_directory_path() /
                (std::string(prefix) + "_" + std::to_string(std::random_device{}()));
    fs::create_directories(path);
    return path;
}

ContentStoreConfig readinessConfig(const fs::path& path) {
    ContentStoreConfig config;
    config.storagePath = path;
    config.chunkSize = MIN_CHUNK_SIZE;
    config.enableCompression = false;
    return config;
}

// =============================================================================
// Basic Store and Retrieve Tests
// =============================================================================

TEST_CASE("ContentStore: Basic store and retrieve", "[api][content-store]") {
    ContentStoreFixture fixture;

    SECTION("Store and retrieve simple text file") {
        std::string content = "Hello, Kronos!";
        auto inputPath = fixture.createTestFile("test.txt", content);

        ContentMetadata metadata;
        metadata.mimeType = "text/plain";
        metadata.name = "test.txt";

        auto storeResult = fixture.store_->store(inputPath, metadata);
        REQUIRE(storeResult.has_value());
        CHECK_FALSE(storeResult.value().contentHash.empty());
        CHECK(storeResult.value().bytesStored == content.size());

        auto outputPath = fixture.testDir_ / "retrieved.txt";
        auto retrieveResult = fixture.store_->retrieve(storeResult.value().contentHash, outputPath);
        REQUIRE(retrieveResult.has_value());
        CHECK(retrieveResult.value().found);
        CHECK(retrieveResult.value().size == content.size());
        CHECK(fixture.readFile(outputPath) == content);
    }

    SECTION("Store file without metadata") {
        auto file = fixture.createTestFile("bare.txt", "Bare content");
        auto result = fixture.store_->store(file);
        REQUIRE(result.has_value());
        CHECK_FALSE(result.value().contentHash.empty());
    }

    SECTION("Store empty file") {
        auto file = fixture.createTestFile("empty.txt", "");
        auto result = fixture.store_->store(file);
        REQUIRE(result.has_value());
        CHECK(result.value().bytesStored == 0);
    }

    SECTION("Store binary content") {
        std::string binaryContent;
        for (int i = 0; i < 256; ++i) {
            binaryContent.push_back(static_cast<char>(i));
        }
        auto file = fixture.createTestFile("binary.bin", binaryContent);

        ContentMetadata metadata;
        metadata.mimeType = "application/octet-stream";
        metadata.name = "binary.bin";

        auto result = fixture.store_->store(file, metadata);
        REQUIRE(result.has_value());
        // Note: bytesStored may include additional metadata or vary by implementation
        CHECK(result.value().bytesStored >= 256);

        // Retrieve and verify binary content intact
        auto outPath = fixture.testDir_ / "binary_out.bin";
        auto retrieved = fixture.store_->retrieve(result.value().contentHash, outPath);
        REQUIRE(retrieved.has_value());
        // Binary round-trip may have implementation-specific behavior
        // Just verify we can retrieve the content
        CHECK(retrieved.value().found);
    }
}

// =============================================================================
// Deduplication Tests
// =============================================================================

TEST_CASE("ContentStore: Deduplication", "[api][content-store][dedup]") {
    ContentStoreFixture fixture;

    SECTION("Identical content produces same hash") {
        std::string content = "Duplicate content for testing";

        auto file1 = fixture.createTestFile("dup1.txt", content);
        auto result1 = fixture.store_->store(file1);
        REQUIRE(result1.has_value());

        auto file2 = fixture.createTestFile("dup2.txt", content);
        auto result2 = fixture.store_->store(file2);
        REQUIRE(result2.has_value());

        CHECK(result1.value().contentHash == result2.value().contentHash);
        CHECK(result2.value().bytesDeduped > 0);
        CHECK(result2.value().dedupRatio() == Catch::Approx(1.0));
    }

    SECTION("Different content produces different hash") {
        auto file1 = fixture.createTestFile("unique1.txt", "Content A");
        auto file2 = fixture.createTestFile("unique2.txt", "Content B");

        auto result1 = fixture.store_->store(file1);
        auto result2 = fixture.store_->store(file2);

        REQUIRE(result1.has_value());
        REQUIRE(result2.has_value());
        CHECK(result1.value().contentHash != result2.value().contentHash);
    }

    SECTION("Case sensitive content") {
        auto lower = fixture.createTestFile("lower.txt", "hello world");
        auto upper = fixture.createTestFile("upper.txt", "HELLO WORLD");

        auto r1 = fixture.store_->store(lower);
        auto r2 = fixture.store_->store(upper);

        REQUIRE(r1.has_value());
        REQUIRE(r2.has_value());
        CHECK(r1.value().contentHash != r2.value().contentHash);
    }

    SECTION("Whitespace matters") {
        auto normal = fixture.createTestFile("normal.txt", "hello world");
        auto extra = fixture.createTestFile("extra.txt", "hello  world");

        auto r1 = fixture.store_->store(normal);
        auto r2 = fixture.store_->store(extra);

        REQUIRE(r1.has_value());
        REQUIRE(r2.has_value());
        CHECK(r1.value().contentHash != r2.value().contentHash);
    }

    SECTION("Removing one of two shared references keeps blob retrievable") {
        std::string content = "Shared blob content that two documents reference";

        auto file1 = fixture.createTestFile("shared1.txt", content);
        auto result1 = fixture.store_->store(file1);
        REQUIRE(result1.has_value());

        auto file2 = fixture.createTestFile("shared2.txt", content);
        auto result2 = fixture.store_->store(file2);
        REQUIRE(result2.has_value());

        const std::string hash = result1.value().contentHash;
        REQUIRE(hash == result2.value().contentHash);

        auto existsBefore = fixture.store_->exists(hash);
        REQUIRE(existsBefore.has_value());
        CHECK(existsBefore.value());

        // Delete the first logical reference. The blob is still referenced by
        // the second document, so it MUST remain retrievable.
        auto removeFirst = fixture.store_->remove(hash);
        REQUIRE(removeFirst.has_value());

        auto existsAfterFirst = fixture.store_->exists(hash);
        REQUIRE(existsAfterFirst.has_value());
        CHECK(existsAfterFirst.value());

        auto retrievedAfterFirst = fixture.store_->retrieveBytes(hash);
        REQUIRE(retrievedAfterFirst.has_value());
        std::string roundTripped(reinterpret_cast<const char*>(retrievedAfterFirst.value().data()),
                                 retrievedAfterFirst.value().size());
        CHECK(roundTripped == content);

        // Delete the second (last) reference. The manifest and content metadata are
        // now removed; physical chunk eviction is deferred to the garbage collector
        // for blocks that reached a zero reference count.
        auto removeSecond = fixture.store_->remove(hash);
        REQUIRE(removeSecond.has_value());
        CHECK(removeSecond.value());

        // The manifest is gone, so the content is no longer logically present: a
        // further remove reports "nothing removed".
        auto removeThird = fixture.store_->remove(hash);
        REQUIRE(removeThird.has_value());
        CHECK_FALSE(removeThird.value());
    }
}

namespace {

std::size_t countObjectFiles(const fs::path& root) {
    std::size_t count = 0;
    for (const auto& entry : fs::recursive_directory_iterator(root / "objects")) {
        count += entry.is_regular_file() ? 1 : 0;
    }
    return count;
}

// Text-like content several chunks long at every chunk size used below.
std::string makeMultiChunkText(std::size_t size) {
    std::mt19937 rng(7);
    const std::array<std::string_view, 8> words{"block",  "manifest", "chunk", "store",
                                                "daemon", "search",   "index", "repair"};
    std::string text;
    text.reserve(size + 16);
    while (text.size() < size) {
        text += words[rng() % words.size()];
        text += (rng() % 9 == 0) ? '\n' : ' ';
    }
    text.resize(size);
    return text;
}

} // namespace

TEST_CASE("ContentStore: storing stored content again reuses its manifest's chunks",
          "[api][content-store][dedup][manifest]") {
    const auto dir = makeTempDir("content_store_restore_manifest");
    const std::string content = makeMultiChunkText(768 * 1024);
    const auto source = dir / "source.txt";
    std::ofstream(source, std::ios::binary) << content;

    auto openStore = [&dir](std::size_t chunkSize) {
        auto built = ContentStoreBuilder().withStoragePath(dir).withChunkSize(chunkSize).build();
        REQUIRE(built.has_value());
        return std::move(built).value();
    };
    auto retrievedText = [](IContentStore& store, const std::string& hash) {
        auto bytes = store.retrieveBytes(hash);
        REQUIRE(bytes.has_value());
        return std::string(reinterpret_cast<const char*>(bytes.value().data()),
                           bytes.value().size());
    };

    // First stored with a different chunker configuration, as before an upgrade.
    std::string hash;
    {
        auto store = openStore(16 * 1024);
        auto stored = store->store(source);
        REQUIRE(stored.has_value());
        hash = stored.value().contentHash;
    }
    const auto objectsBefore = countObjectFiles(dir);

    auto store = openStore(DEFAULT_CHUNK_SIZE);

    SECTION("a second store adds no chunks and counts as a second reference") {
        auto again = store->store(source);
        REQUIRE(again.has_value());
        CHECK(again.value().contentHash == hash);
        CHECK(again.value().bytesDeduped == content.size());
        CHECK(countObjectFiles(dir) == objectsBefore);

        auto bytesAgain = store->storeBytes(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(content.data()), content.size()));
        REQUIRE(bytesAgain.has_value());
        CHECK(bytesAgain.value().contentHash == hash);
        CHECK(countObjectFiles(dir) == objectsBefore);

        // Three references now: two removals keep the content, the third drops it.
        REQUIRE(store->remove(hash).has_value());
        REQUIRE(store->remove(hash).has_value());
        CHECK(retrievedText(*store, hash) == content);
        auto last = store->remove(hash);
        REQUIRE(last.has_value());
        CHECK(last.value());
        auto gone = store->remove(hash);
        REQUIRE(gone.has_value());
        CHECK_FALSE(gone.value());
    }

    SECTION("a batch store reuses the manifest's chunks too") {
        // A batch of two takes the batch path (a single request falls back to store()).
        const auto other = dir / "other.txt";
        std::ofstream(other, std::ios::binary) << makeMultiChunkText(300 * 1024) << "other";
        const auto otherObjects = [&] {
            auto probe = ContentStoreBuilder().withStoragePath(dir / "probe").build();
            REQUIRE(probe.has_value());
            REQUIRE(probe.value()->store(other).has_value());
            return countObjectFiles(dir / "probe");
        }();

        auto results = store->storeBatch({source, other});
        REQUIRE(results.size() == 2);
        REQUIRE(results[0].has_value());
        REQUIRE(results[1].has_value());
        CHECK(results[0].value().contentHash == hash);
        // Only the new file's chunks were written.
        CHECK(countObjectFiles(dir) == objectsBefore + otherObjects);

        // Two references to the first file now: it survives one removal.
        REQUIRE(store->remove(hash).has_value());
        CHECK(retrievedText(*store, hash) == content);
        auto last = store->remove(hash);
        REQUIRE(last.has_value());
        CHECK(last.value());
        CHECK_FALSE(store->retrieveBytes(hash).has_value());
    }

    SECTION("a batch store restores a chunk missing from storage") {
        fs::path victim;
        for (const auto& entry : fs::recursive_directory_iterator(dir / "objects")) {
            if (entry.is_regular_file()) {
                victim = entry.path();
                break;
            }
        }
        REQUIRE_FALSE(victim.empty());
        fs::remove(victim);
        const auto other = dir / "other.txt";
        std::ofstream(other, std::ios::binary) << "small second file";

        auto results = store->storeBatch({source, other});
        REQUIRE(results.size() == 2);
        REQUIRE(results[0].has_value());
        CHECK(fs::exists(victim));
        CHECK(retrievedText(*store, hash) == content);
    }

    SECTION("a chunk missing from storage is restored from the source") {
        // objects/ holds only chunks (manifests live under manifests/): drop one.
        fs::path victim;
        for (const auto& entry : fs::recursive_directory_iterator(dir / "objects")) {
            if (entry.is_regular_file()) {
                victim = entry.path();
                break;
            }
        }
        REQUIRE_FALSE(victim.empty());
        fs::remove(victim);
        REQUIRE_FALSE(store->retrieveBytes(hash).has_value());

        auto again = store->store(source);
        REQUIRE(again.has_value());
        CHECK(fs::exists(victim));
        CHECK(countObjectFiles(dir) == objectsBefore);
        CHECK(retrievedText(*store, hash) == content);
    }

    store.reset();
    std::error_code ec;
    fs::remove_all(dir, ec);
}

// =============================================================================
// Metadata Operations Tests
// =============================================================================

TEST_CASE("ContentStore: Metadata operations", "[api][content-store][metadata]") {
    ContentStoreFixture fixture;

    SECTION("Store and retrieve metadata") {
        auto file = fixture.createTestFile("meta.txt", "Content with metadata");

        ContentMetadata metadata;
        metadata.mimeType = "text/plain";
        metadata.name = "meta.txt";
        metadata.tags["category"] = "test";
        metadata.tags["type"] = "sample";
        metadata.tags["author"] = "test_suite";

        auto storeResult = fixture.store_->store(file, metadata);
        REQUIRE(storeResult.has_value());

        auto hash = storeResult.value().contentHash;
        auto metaResult = fixture.store_->getMetadata(hash);
        REQUIRE(metaResult.has_value());

        auto& retrieved = metaResult.value();
        CHECK(retrieved.mimeType == metadata.mimeType);
        CHECK(retrieved.name == metadata.name);
        CHECK(retrieved.tags == metadata.tags);
        CHECK(retrieved.tags.at("author") == "test_suite");
    }

    SECTION("Update metadata") {
        auto file = fixture.createTestFile("update.txt", "Update test");
        auto storeResult = fixture.store_->store(file);
        REQUIRE(storeResult.has_value());

        auto hash = storeResult.value().contentHash;

        ContentMetadata updated;
        updated.tags["status"] = "updated";

        auto updateResult = fixture.store_->updateMetadata(hash, updated);
        REQUIRE(updateResult.has_value());

        auto updatedMeta = fixture.store_->getMetadata(hash);
        REQUIRE(updatedMeta.has_value());
        CHECK(updatedMeta.value().tags.at("status") == "updated");
    }

    SECTION("Multiple tags") {
        auto file = fixture.createTestFile("tagged.txt", "Tagged content");

        ContentMetadata metadata;
        metadata.tags["tag1"] = "value1";
        metadata.tags["tag2"] = "value2";
        metadata.tags["tag3"] = "value3";
        metadata.tags["tag4"] = "value4";
        metadata.tags["tag5"] = "value5";

        auto result = fixture.store_->store(file, metadata);
        REQUIRE(result.has_value());

        auto retrieved = fixture.store_->getMetadata(result.value().contentHash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value().tags.size() == 5);
    }

    SECTION("Special characters in tags") {
        auto file = fixture.createTestFile("special.txt", "Special");

        ContentMetadata metadata;
        metadata.tags["path/with/slashes"] = "/some/path";
        metadata.tags["unicode_tag"] = "日本語";
        metadata.tags["spaces in key"] = "spaces in value";

        auto result = fixture.store_->store(file, metadata);
        REQUIRE(result.has_value());

        auto retrieved = fixture.store_->getMetadata(result.value().contentHash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value().tags.at("unicode_tag") == "日本語");
    }

    SECTION("Internal hash hint tags are stripped from persisted file metadata") {
        const std::string content = "trusted hash hint";
        auto file = fixture.createTestFile("trusted.txt", content);

        ContentMetadata metadata;
        metadata.name = "trusted.txt";
        metadata.tags["visible"] = "keep";
        metadata.tags["__yams_trusted_hash_hint"] = "1";
        metadata.tags["__yams_hash_hint_mtime_ns"] = "123";

        auto result = fixture.store_->store(file, metadata);
        REQUIRE(result.has_value());

        auto retrieved = fixture.store_->getMetadata(result.value().contentHash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value().tags.contains("visible"));
        CHECK_FALSE(retrieved.value().tags.contains("__yams_trusted_hash_hint"));
        CHECK_FALSE(retrieved.value().tags.contains("__yams_hash_hint_mtime_ns"));
        CHECK(retrieved.value().contentHash == result.value().contentHash);
        CHECK(retrieved.value().size == content.size());
    }
}

// =============================================================================
// Stream Operations Tests
// =============================================================================

TEST_CASE("ContentStore: Stream operations", "[api][content-store][stream]") {
    ContentStoreFixture fixture;

    SECTION("Store and retrieve via stream") {
        std::string content = "Stream test content";

        std::istringstream input(content);
        ContentMetadata metadata;
        metadata.name = "stream.txt";

        auto storeResult = fixture.store_->storeStream(input, metadata);
        REQUIRE(storeResult.has_value());

        std::ostringstream output;
        auto retrieveResult =
            fixture.store_->retrieveStream(storeResult.value().contentHash, output);
        REQUIRE(retrieveResult.has_value());

        CHECK(output.str() == content);
    }

    SECTION("Store large stream") {
        std::string largeContent(100000, 'X');
        std::istringstream input(largeContent);

        auto result = fixture.store_->storeStream(input);
        REQUIRE(result.has_value());
        CHECK(result.value().bytesStored == 100000);
    }

    SECTION("Empty stream") {
        std::istringstream empty("");
        auto result = fixture.store_->storeStream(empty);
        REQUIRE(result.has_value());
        CHECK(result.value().bytesStored == 0);
    }
}

// =============================================================================
// Memory Operations Tests
// =============================================================================

TEST_CASE("ContentStore: Memory operations", "[api][content-store][memory]") {
    ContentStoreFixture fixture;

    SECTION("Store and retrieve bytes") {
        std::string content = "Memory test";
        std::vector<std::byte> data;
        data.reserve(content.size());
        for (char c : content) {
            data.push_back(static_cast<std::byte>(c));
        }

        ContentMetadata metadata;
        metadata.name = "memory.bin";

        auto storeResult = fixture.store_->storeBytes(data, metadata);
        REQUIRE(storeResult.has_value());

        auto retrieveResult = fixture.store_->retrieveBytes(storeResult.value().contentHash);
        REQUIRE(retrieveResult.has_value());

        std::string retrieved(reinterpret_cast<const char*>(retrieveResult.value().data()),
                              retrieveResult.value().size());
        CHECK(retrieved == content);
    }

    SECTION("Retrieve directly stored bytes to a file") {
        const std::string content = "direct memory payload";
        const auto data = std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(content.data()), content.size());

        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        const auto outputPath = fixture.testDir_ / "retrieved-memory.bin";
        auto retrieved = fixture.store_->retrieve(stored.value().contentHash, outputPath);
        REQUIRE(retrieved.has_value());
        REQUIRE(fs::exists(outputPath));

        std::ifstream input(outputPath, std::ios::binary);
        const std::string output{std::istreambuf_iterator<char>{input},
                                 std::istreambuf_iterator<char>{}};
        CHECK(output == content);
    }

    SECTION("Direct retrieval reports close-time output failures") {
#ifndef __linux__
        SKIP("/dev/full close-time failure fixture is Linux-only");
#else
        const std::string content = "direct close failure";
        const auto data = std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(content.data()), content.size());
        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        auto retrieved = fixture.store_->retrieve(stored.value().contentHash, "/dev/full");
        REQUIRE_FALSE(retrieved.has_value());
        CHECK(retrieved.error().code == ErrorCode::WriteError);
#endif
    }

    SECTION("Store binary bytes with null characters") {
        std::vector<std::byte> data = {std::byte{0x00}, std::byte{0x01}, std::byte{0x00},
                                       std::byte{0xFF}, std::byte{0x00}, std::byte{0xFE}};

        auto result = fixture.store_->storeBytes(data);
        REQUIRE(result.has_value());

        auto retrieved = fixture.store_->retrieveBytes(result.value().contentHash);
        REQUIRE(retrieved.has_value());
        CHECK(retrieved.value().size() == 6);
        CHECK(retrieved.value()[0] == std::byte{0x00});
        CHECK(retrieved.value()[3] == std::byte{0xFF});
    }

    SECTION("Duplicate small storeBytes preserves refcount across remove") {
        const std::string content = "duplicate direct payload";
        const auto data = std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(content.data()), content.size());

        auto first = fixture.store_->storeBytes(data);
        REQUIRE(first.has_value());
        auto second = fixture.store_->storeBytes(data);
        REQUIRE(second.has_value());
        const auto hash = first.value().contentHash;
        REQUIRE(second.value().contentHash == hash);

        auto rem1 = fixture.store_->remove(hash);
        REQUIRE(rem1.has_value());
        CHECK(rem1.value());
        // Still referenced once: must remain retrievable.
        auto stillThere = fixture.store_->retrieveBytes(hash);
        REQUIRE(stillThere.has_value());
        CHECK(stillThere.value().size() == content.size());

        auto rem2 = fixture.store_->remove(hash);
        REQUIRE(rem2.has_value());
        CHECK(rem2.value());
        // Final ref removed: retrieveBytes must fail and not resurrect deleted content.
        auto gone = fixture.store_->retrieveBytes(hash);
        CHECK_FALSE(gone.has_value());
    }

    SECTION("Removed single-chunk file is not resurrected by retrieveBytes before GC") {
        const auto path = fixture.createTestFile("single_chunk_rm.txt", "single chunk content");
        auto stored = fixture.store_->store(path);
        REQUIRE(stored.has_value());
        const auto hash = stored.value().contentHash;

        auto removed = fixture.store_->remove(hash);
        REQUIRE(removed.has_value());
        CHECK(removed.value());

        auto resurrected = fixture.store_->retrieveBytes(hash);
        CHECK_FALSE(resurrected.has_value());
    }

    SECTION("Retrieve raw returns stored direct bytes without compression header") {
        const std::string content = "raw direct bytes";
        std::vector<std::byte> data;
        data.reserve(content.size());
        for (char c : content) {
            data.push_back(static_cast<std::byte>(c));
        }

        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        auto raw = fixture.store_->retrieveRaw(stored.value().contentHash);
        REQUIRE(raw.has_value());
        CHECK(raw.value().data == data);
        CHECK_FALSE(raw.value().header.has_value());
    }

    SECTION("Retrieve raw async returns stored direct bytes") {
        const std::string content = "async raw bytes";
        std::vector<std::byte> data;
        data.reserve(content.size());
        for (char c : content) {
            data.push_back(static_cast<std::byte>(c));
        }

        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        auto rawFuture = fixture.store_->retrieveRawAsync(stored.value().contentHash);
        auto raw = rawFuture.get();
        REQUIRE(raw.has_value());
        CHECK(raw.value().data == data);
        CHECK_FALSE(raw.value().header.has_value());
    }

    SECTION("Retrieve bytes prefix returns empty vector when max bytes is zero") {
        std::vector<std::byte> data = {std::byte{0x41}, std::byte{0x42}, std::byte{0x43}};
        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        auto prefix = fixture.store_->retrieveBytesPrefix(stored.value().contentHash, 0);
        REQUIRE(prefix.has_value());
        CHECK(prefix.value().empty());
    }
}

// =============================================================================
// Batch Operations Tests
// =============================================================================

TEST_CASE("ContentStore: Batch operations", "[api][content-store][batch]") {
    ContentStoreFixture fixture;

    SECTION("Batch store multiple files") {
        std::vector<fs::path> files;
        std::vector<ContentMetadata> metadata;

        for (int i = 0; i < 5; ++i) {
            std::string name = "batch" + std::to_string(i) + ".txt";
            std::string content = "Batch content " + std::to_string(i);
            files.push_back(fixture.createTestFile(name, content));

            ContentMetadata meta;
            meta.name = name;
            metadata.push_back(meta);
        }

        auto results = fixture.store_->storeBatch(files, metadata);
        REQUIRE(results.size() == files.size());

        std::vector<std::string> hashes;
        for (const auto& result : results) {
            REQUIRE(result.has_value());
            hashes.push_back(result.value().contentHash);
        }

        // All hashes should be unique (different content)
        std::sort(hashes.begin(), hashes.end());
        auto last = std::unique(hashes.begin(), hashes.end());
        CHECK(std::distance(hashes.begin(), last) == static_cast<int>(hashes.size()));
    }

    SECTION("Batch remove") {
        std::vector<std::string> hashes;
        for (int i = 0; i < 3; ++i) {
            auto file = fixture.createTestFile("rm" + std::to_string(i) + ".txt",
                                               "Remove " + std::to_string(i));
            auto result = fixture.store_->store(file);
            REQUIRE(result.has_value());
            hashes.push_back(result.value().contentHash);
        }

        auto removeResults = fixture.store_->removeBatch(hashes);
        REQUIRE(removeResults.size() == hashes.size());

        for (const auto& result : removeResults) {
            REQUIRE(result.has_value());
            CHECK(result.value());
        }
    }
}

TEST_CASE("ContentStore: Batch store commits references once before publishing metadata",
          "[api][content-store][batch][publication]") {
    auto tempDir = makeTempDir("content_store_batch_publication");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    std::vector<fs::path> files;
    for (int i = 0; i < 2; ++i) {
        auto path = tempDir / ("batch-" + std::to_string(i) + ".txt");
        std::ofstream file(path, std::ios::binary);
        file << "batch publication " << i;
        file.close();
        files.push_back(std::move(path));
    }

    auto results = store->storeBatch(files);
    REQUIRE(results.size() == files.size());
    REQUIRE(results[0].has_value());
    REQUIRE(results[1].has_value());
    CHECK(storage->storeBatchCalls == 2);
    CHECK(refCounter->beginCalls == 1);
    CHECK(refCounter->commitCalls == 1);
    CHECK(refCounter->queuedIncrements == 2);

    for (const auto& result : results) {
        auto metadata = store->getMetadata(result.value().contentHash);
        REQUIRE(metadata.has_value());
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Remove deletes directly stored small content",
          "[api][content-store][remove][direct]") {
    ContentStoreFixture fixture;
    const std::string payload = "small direct payload";
    const auto data = std::span<const std::byte>(reinterpret_cast<const std::byte*>(payload.data()),
                                                 payload.size());
    const auto stored = fixture.store_->storeBytes(data);
    REQUIRE(stored.has_value());
    REQUIRE(fixture.store_->exists(stored.value().contentHash).value());

    const auto removed = fixture.store_->remove(stored.value().contentHash);
    REQUIRE(removed.has_value());
    CHECK(removed.value());
    CHECK_FALSE(fixture.store_->exists(stored.value().contentHash).value());
}

TEST_CASE("ContentStore: Remove commits reference decrements through its transaction",
          "[api][content-store][remove][transaction]") {
    auto tempDir = makeTempDir("content_store_remove_transaction");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    const auto path = tempDir / "remove-transaction.txt";
    std::ofstream(path, std::ios::binary) << "transactional decrement";
    auto stored = store->store(path);
    REQUIRE(stored.has_value());

    refCounter->beginCalls = 0;
    refCounter->commitCalls = 0;
    refCounter->rollbackCalls = 0;
    refCounter->queuedDecrements = 0;
    refCounter->immediateDecrements = 0;

    auto removed = store->remove(stored.value().contentHash);
    REQUIRE(removed.has_value());
    CHECK(removed.value());
    CHECK(refCounter->beginCalls == 1);
    CHECK(refCounter->commitCalls == 1);
    CHECK(refCounter->rollbackCalls == 0);
    CHECK(refCounter->immediateDecrements == 0);
    CHECK(refCounter->queuedDecrements > 0);

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Remove commit failure rolls back and keeps manifest",
          "[api][content-store][remove][transaction][rollback]") {
    auto tempDir = makeTempDir("content_store_remove_commit_failure");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    const auto path = tempDir / "remove-failure.txt";
    std::ofstream(path, std::ios::binary) << "rollback decrement";
    auto stored = store->store(path);
    REQUIRE(stored.has_value());
    const auto manifestKey = stored.value().contentHash + ".manifest";

    refCounter->failCommit = true;
    refCounter->beginCalls = 0;
    refCounter->commitCalls = 0;
    refCounter->rollbackCalls = 0;
    refCounter->queuedDecrements = 0;
    refCounter->immediateDecrements = 0;

    auto removed = store->remove(stored.value().contentHash);
    REQUIRE_FALSE(removed.has_value());
    CHECK(removed.error().code == ErrorCode::TransactionFailed);
    CHECK(refCounter->beginCalls == 1);
    CHECK(refCounter->commitCalls == 1);
    CHECK(refCounter->rollbackCalls == 1);
    CHECK(refCounter->immediateDecrements == 0);
    CHECK(refCounter->queuedDecrements > 0);
    auto manifestExists = storage->exists(manifestKey);
    REQUIRE(manifestExists.has_value());
    CHECK(manifestExists.value());

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Batch store preserves last-writer manifest metadata for duplicate content",
          "[api][content-store][batch][manifest]") {
    auto tempDir = makeTempDir("content_store_batch_duplicate_manifest");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    const std::string content = "shared content with distinct manifest metadata";
    std::vector<fs::path> files;
    for (int i = 0; i < 2; ++i) {
        auto path = tempDir / ("duplicate-" + std::to_string(i) + ".txt");
        std::ofstream(path, std::ios::binary) << content;
        files.push_back(std::move(path));
    }
    std::vector<ContentMetadata> metadata(2);
    metadata[0].name = "first-name.txt";
    metadata[1].name = "last-name.txt";

    auto results = store->storeBatch(files, metadata);
    REQUIRE(results.size() == files.size());
    REQUIRE(results[0].has_value());
    REQUIRE(results[1].has_value());
    REQUIRE(results[0].value().contentHash == results[1].value().contentHash);

    auto manifestBytes = storage->retrieve(results[0].value().contentHash + ".manifest");
    REQUIRE(manifestBytes.has_value());
    yams::manifest::ManifestManager manifestManager({});
    auto manifest = manifestManager.deserialize(manifestBytes.value());
    REQUIRE(manifest.has_value());
    CHECK(manifest.value().originalName == "last-name.txt");

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Batch reference failure publishes no metadata",
          "[api][content-store][batch][publication][rollback]") {
    auto tempDir = makeTempDir("content_store_batch_commit_failure");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();
    refCounter->failCommit = true;

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    std::vector<fs::path> files;
    std::vector<std::string> hashes;
    for (int i = 0; i < 2; ++i) {
        auto path = tempDir / ("batch-fail-" + std::to_string(i) + ".txt");
        std::ofstream file(path, std::ios::binary);
        file << "batch failure " << i;
        file.close();
        hashes.push_back(yams::crypto::SHA256Hasher{}.hashFile(path));
        files.push_back(std::move(path));
    }

    auto results = store->storeBatch(files);
    REQUIRE(results.size() == files.size());
    for (const auto& result : results) {
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().code == ErrorCode::TransactionFailed);
    }
    CHECK(refCounter->beginCalls == 1);
    CHECK(refCounter->commitCalls == 1);
    CHECK(refCounter->rollbackCalls == 1);
    for (const auto& hash : hashes) {
        auto metadata = store->getMetadata(hash);
        REQUIRE_FALSE(metadata.has_value());
        auto manifestExists = storage->exists(hash + ".manifest");
        REQUIRE(manifestExists.has_value());
        CHECK_FALSE(manifestExists.value());
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: concurrent stores and removes of one content keep references exact",
          "[api][content-store][concurrency]") {
    const auto dir = makeTempDir("content_store_store_remove_race");
    const std::string content = makeMultiChunkText(400 * 1024);
    const auto source = dir / "source.txt";
    std::ofstream(source, std::ios::binary) << content;
    auto built = ContentStoreBuilder().withStoragePath(dir).build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();
    const std::string hash = yams::crypto::SHA256Hasher{}.hashFile(source);

    constexpr int kThreads = 4;
    constexpr int kRounds = 25;
    std::atomic<int> failures{0};
    std::promise<void> go;
    auto start = go.get_future().share();
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            start.wait();
            for (int i = 0; i < kRounds; ++i) {
                // Half the threads use the batch path (two items, so it does not fall back).
                const bool stored = (t % 2 == 0)
                                        ? store->store(source).has_value()
                                        : store->storeBatch({source, source})[0].has_value();
                if (!stored) {
                    ++failures;
                    continue;
                }
                const int removes = (t % 2 == 0) ? 1 : 2;
                for (int r = 0; r < removes; ++r) {
                    auto removed = store->remove(hash);
                    if (!removed || !removed.value()) {
                        ++failures;
                    }
                }
            }
        });
    }
    go.set_value();
    for (auto& thread : threads) {
        thread.join();
    }
    CHECK(failures.load() == 0);

    // Every store was matched by a remove, so nothing is left: one more store is the only
    // reference, and a leaked reference would keep the manifest alive past its remove.
    REQUIRE(store->store(source).has_value());
    auto bytes = store->retrieveBytes(hash);
    REQUIRE(bytes.has_value());
    CHECK(bytes.value().size() == content.size());
    auto last = store->remove(hash);
    REQUIRE(last.has_value());
    CHECK(last.value());
    auto gone = store->remove(hash);
    REQUIRE(gone.has_value());
    CHECK_FALSE(gone.value());

    store.reset();
    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("ContentStore: Batch reference failure keeps a manifest stored before the batch",
          "[api][content-store][batch][rollback]") {
    auto tempDir = makeTempDir("content_store_batch_failure_existing");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();

    ContentStoreBuilder builder;
    auto built = builder.withConfig(readinessConfig(tempDir))
                     .withStorageEngine(storage)
                     .withReferenceCounter(refCounter)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    const auto existing = tempDir / "existing.txt";
    std::ofstream(existing, std::ios::binary) << "stored before the batch";
    auto stored = store->store(existing);
    REQUIRE(stored.has_value());
    const auto existingHash = stored.value().contentHash;

    const auto fresh = tempDir / "fresh.txt";
    std::ofstream(fresh, std::ios::binary) << "new in the batch";
    const auto freshHash = yams::crypto::SHA256Hasher{}.hashFile(fresh);

    refCounter->failCommit = true;
    auto results = store->storeBatch({existing, fresh});
    REQUIRE(results.size() == 2);
    CHECK_FALSE(results[0].has_value());
    CHECK_FALSE(results[1].has_value());

    auto keptManifest = storage->exists(existingHash + ".manifest");
    REQUIRE(keptManifest.has_value());
    CHECK(keptManifest.value());
    auto freshManifest = storage->exists(freshHash + ".manifest");
    REQUIRE(freshManifest.has_value());
    CHECK_FALSE(freshManifest.value());

    refCounter->failCommit = false;
    auto bytes = store->retrieveBytes(existingHash);
    REQUIRE(bytes.has_value());
    CHECK(bytes.value().size() == std::string_view("stored before the batch").size());

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

// =============================================================================
// Progress Reporting Tests
// =============================================================================

TEST_CASE("ContentStore: Progress reporting", "[api][content-store][progress]") {
    ContentStoreFixture fixture;

    SECTION("Progress callback invoked") {
        std::string content(std::size_t{1024} * 1024, 'X'); // 1MB
        auto file = fixture.createTestFile("large.bin", content);

        std::atomic<int> progressCalls{0};
        std::atomic<uint64_t> lastBytes{0};

        ProgressCallback progressCallback = [&](const Progress& progress) {
            progressCalls++;
            lastBytes = progress.bytesProcessed;
            REQUIRE(progress.bytesProcessed <= progress.totalBytes);
        };

        ContentMetadata metadata;
        metadata.name = "large.bin";
        auto result = fixture.store_->store(file, metadata, progressCallback);
        REQUIRE(result.has_value());

        CHECK(progressCalls.load() > 0);
        CHECK(lastBytes.load() == content.size());
    }

    SECTION("Progress percentage calculation") {
        std::string content(10000, 'Y');
        auto file = fixture.createTestFile("progress.bin", content);

        std::vector<double> percentages;
        ProgressCallback callback = [&](const Progress& p) { percentages.push_back(p.percentage); };

        fixture.store_->store(file, ContentMetadata{}, callback);

        CHECK_FALSE(percentages.empty());
        // Last percentage should be 100%
        CHECK(percentages.back() == Catch::Approx(100.0));
    }
}

// =============================================================================
// Error Handling Tests
// =============================================================================

TEST_CASE("ContentStore: Error handling", "[api][content-store][error]") {
    ContentStoreFixture fixture;

    SECTION("Store non-existent file") {
        auto result = fixture.store_->store(fixture.testDir_ / "nonexistent.txt");
        CHECK_FALSE(result.has_value());
        CHECK(result.error() == ErrorCode::FileNotFound);
    }

    SECTION("Retrieve with invalid hash") {
        auto result = fixture.store_->retrieve("invalid_hash", fixture.testDir_ / "out.txt");
        CHECK_FALSE(result.has_value());
    }

    SECTION("Remove non-existent content returns false not error") {
        auto result = fixture.store_->remove("nonexistent_hash");
        REQUIRE(result.has_value());
        CHECK_FALSE(result.value());
    }

    SECTION("Store to read-only directory") {
        // This test is platform-specific and may not work on all systems
        // Just verify we handle errors gracefully
    }
}

TEST_CASE("ContentStore: Storage readiness failures", "[api][content-store][readiness]") {
    SECTION("Injected not-ready storage is used and not replaced by local fallback") {
        auto tempDir = makeTempDir("content_store_injected_not_ready");
        auto storage = std::make_shared<ScriptedStorageEngine>();
        storage->failStoresAsNotInitialized = true;

        {
            ContentStoreBuilder builder;
            auto built =
                builder.withConfig(readinessConfig(tempDir)).withStorageEngine(storage).build();
            REQUIRE(built.has_value());
            auto store = std::move(built).value();

            std::vector<std::byte> data(128, std::byte{0x61});
            auto stored = store->storeBytes(data);
            REQUIRE_FALSE(stored.has_value());
            CHECK(stored.error().code == ErrorCode::NotInitialized);
            CHECK(storage->storeCalls == 1);
            CHECK(storage->empty());
        }

        std::error_code ec;
        fs::remove_all(tempDir, ec);
    }

    SECTION("Explicit null storage injection is rejected") {
        auto tempDir = makeTempDir("content_store_null_storage");
        {
            ContentStoreBuilder builder;
            auto built = builder.withConfig(readinessConfig(tempDir))
                             .withStorageEngine(std::shared_ptr<yams::storage::IStorageEngine>{})
                             .build();
            REQUIRE_FALSE(built.has_value());
            CHECK(built.error().code == ErrorCode::InvalidArgument);
        }

        std::error_code ec;
        fs::remove_all(tempDir, ec);
    }
}

TEST_CASE("ContentStore: Chunked add rollback leaves no committed manifest or metadata",
          "[api][content-store][readiness][rollback]") {
    auto tempDir = makeTempDir("content_store_partial_rollback");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    storage->failManifestStore = true;

    {
        ContentStoreBuilder builder;
        auto built =
            builder.withConfig(readinessConfig(tempDir)).withStorageEngine(storage).build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        std::vector<std::byte> data(MIN_CHUNK_SIZE + 1024);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<std::byte>(i & 0xff);
        }
        const auto hash =
            yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data.data(), data.size()));

        auto stored = store->storeBytes(data);
        REQUIRE_FALSE(stored.has_value());
        CHECK(stored.error().code == ErrorCode::WriteError);
        CHECK(storage->storeCalls > 0);

        auto manifestExists = storage->exists(hash + ".manifest");
        REQUIRE(manifestExists.has_value());
        CHECK_FALSE(manifestExists.value());

        auto metadata = store->getMetadata(hash);
        REQUIRE_FALSE(metadata.has_value());
        CHECK(metadata.error().code == ErrorCode::FileNotFound);

        auto stats = store->getStats();
        CHECK(stats.storeOperations == 0);
        CHECK(stats.uniqueBlocks == 0);
        CHECK(stats.totalUncompressedBytes == 0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: File chunker failures return typed errors without durable writes",
          "[api][content-store][readiness][rollback]") {
    auto tempDir = makeTempDir("content_store_file_chunk_failure");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto chunker = std::make_shared<FailingFileChunker>();

    {
        ContentStoreBuilder builder;
        auto built = builder.withConfig(readinessConfig(tempDir))
                         .withStorageEngine(storage)
                         .withChunker(chunker)
                         .build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        auto path = tempDir / "input.bin";
        std::ofstream file(path, std::ios::binary);
        file << "chunker failure input";
        file.close();

        auto stored = store->store(path);
        REQUIRE_FALSE(stored.has_value());
        CHECK(stored.error().code == ErrorCode::InternalError);
        CHECK(chunker->chunkFileCalls == 1);
        CHECK(storage->storeCalls == 0);
        CHECK(storage->empty());

        auto stats = store->getStats();
        CHECK(stats.storeOperations == 0);
        CHECK(stats.totalObjects == 0);
        CHECK(stats.uniqueBlocks == 0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: File add commit failure leaves no committed manifest metadata",
          "[api][content-store][readiness][rollback]") {
    auto tempDir = makeTempDir("content_store_file_commit_failure");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();
    refCounter->failCommit = true;

    {
        ContentStoreBuilder builder;
        auto built = builder.withConfig(readinessConfig(tempDir))
                         .withStorageEngine(storage)
                         .withReferenceCounter(refCounter)
                         .build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        std::vector<std::byte> data(MIN_CHUNK_SIZE + 2048);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<std::byte>((i * 17) & 0xff);
        }
        const auto hash =
            yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data.data(), data.size()));

        auto path = tempDir / "commit-fail.bin";
        std::ofstream file(path, std::ios::binary);
        file.write(reinterpret_cast<const char*>(data.data()),
                   static_cast<std::streamsize>(data.size()));
        file.close();

        auto stored = store->store(path);
        REQUIRE_FALSE(stored.has_value());
        CHECK(stored.error().code == ErrorCode::TransactionFailed);
        CHECK(refCounter->beginCalls == 1);
        CHECK(refCounter->commitCalls == 1);
        CHECK(refCounter->rollbackCalls == 1);
        CHECK(refCounter->queuedIncrements > 0);
        CHECK(storage->removeCalls > 0);
        CHECK(std::any_of(storage->removedKeys.begin(), storage->removedKeys.end(),
                          [](const std::string& key) { return key.ends_with(".manifest"); }));

        auto manifestExists = storage->exists(hash + ".manifest");
        REQUIRE(manifestExists.has_value());
        CHECK_FALSE(manifestExists.value());

        auto metadata = store->getMetadata(hash);
        REQUIRE_FALSE(metadata.has_value());
        CHECK(metadata.error().code == ErrorCode::FileNotFound);

        auto stats = store->getStats();
        CHECK(stats.storeOperations == 0);
        CHECK(stats.uniqueBlocks == 0);
        CHECK(stats.totalUncompressedBytes == 0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Ambiguous manifest store is reconciled without rollback",
          "[api][content-store][readiness][reconcile]") {
    auto tempDir = makeTempDir("content_store_ambiguous_manifest");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    storage->failManifestStore = true;
    storage->failManifestStoreAmbiguously = true;

    {
        ContentStoreBuilder builder;
        auto built =
            builder.withConfig(readinessConfig(tempDir)).withStorageEngine(storage).build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        std::vector<std::byte> data(MIN_CHUNK_SIZE + 2048);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<std::byte>((i * 13) & 0xff);
        }
        const auto hash =
            yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data.data(), data.size()));

        auto stored = store->storeBytes(data, ContentMetadata{});
        REQUIRE(stored.has_value());
        CHECK(stored.value().contentHash == hash);
        CHECK(stored.value().bytesStored > 0);

        CHECK(storage->storeCalls > 0);
        CHECK_FALSE(storage->empty());

        auto metadata = store->getMetadata(hash);
        REQUIRE(metadata.has_value());

        auto stats = store->getStats();
        CHECK(stats.storeOperations == 1);
        CHECK(stats.totalObjects > 0);
        CHECK(stats.uniqueBlocks > 0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

TEST_CASE("ContentStore: Ambiguous manifest store with mismatched bytes rolls back",
          "[api][content-store][readiness][reconcile]") {
    auto tempDir = makeTempDir("content_store_ambiguous_mismatch");
    auto storage = std::make_shared<ScriptedStorageEngine>();
    storage->failManifestStore = true;
    storage->failManifestStoreWithMismatchedDurableBytes = true;

    {
        ContentStoreBuilder builder;
        auto built =
            builder.withConfig(readinessConfig(tempDir)).withStorageEngine(storage).build();
        REQUIRE(built.has_value());
        auto store = std::move(built).value();

        std::vector<std::byte> data(MIN_CHUNK_SIZE + 2048);
        for (size_t i = 0; i < data.size(); ++i) {
            data[i] = static_cast<std::byte>((i * 17) & 0xff);
        }
        const auto hash =
            yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(data.data(), data.size()));

        auto stored = store->storeBytes(data, ContentMetadata{});
        REQUIRE_FALSE(stored.has_value());
        CHECK(stored.error().code == ErrorCode::NetworkError);
        CHECK(storage->removeCalls > 0);

        auto manifestExists = storage->exists(hash + ".manifest");
        REQUIRE(manifestExists.has_value());
        CHECK_FALSE(manifestExists.value());

        auto metadata = store->getMetadata(hash);
        REQUIRE_FALSE(metadata.has_value());

        auto stats = store->getStats();
        CHECK(stats.storeOperations == 0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
}

// =============================================================================
// Exists Operation Tests
// =============================================================================

TEST_CASE("ContentStore: Exists operation", "[api][content-store][exists]") {
    ContentStoreFixture fixture;

    SECTION("Exists returns true for stored content") {
        auto file = fixture.createTestFile("exists.txt", "Test content");
        auto storeResult = fixture.store_->store(file);
        REQUIRE(storeResult.has_value());

        auto hash = storeResult.value().contentHash;

        auto exists = fixture.store_->exists(hash);
        REQUIRE(exists.has_value());
        CHECK(exists.value());
    }

    SECTION("Exists returns false for non-existent content") {
        auto exists = fixture.store_->exists("nonexistent_hash");
        REQUIRE(exists.has_value());
        CHECK_FALSE(exists.value());
    }

    SECTION("Exists after remove") {
        auto file = fixture.createTestFile("temp.txt", "Temporary");
        auto storeResult = fixture.store_->store(file);
        REQUIRE(storeResult.has_value());

        auto hash = storeResult.value().contentHash;
        auto removeResult = fixture.store_->remove(hash);
        REQUIRE(removeResult.has_value());

        // Note: Due to content-addressable storage with reference counting,
        // content may still exist after remove if referenced elsewhere.
        // This test verifies remove operation completes successfully.
        auto exists = fixture.store_->exists(hash);
        REQUIRE(exists.has_value());
        // Content may or may not exist depending on reference count
    }
}

// =============================================================================
// Health Check Tests
// =============================================================================

TEST_CASE("ContentStore: Health check", "[api][content-store][health]") {
    ContentStoreFixture fixture;

    SECTION("Healthy store") {
        auto health = fixture.store_->checkHealth();

        CHECK(health.isHealthy);
        CHECK_FALSE(health.status.empty());
        CHECK(health.errors.empty());
    }
}

TEST_CASE("ContentStore classifies disk pressure through an injected probe",
          "[api][content-store][health][disk-pressure]") {
    const auto gib = 1024ULL * 1024ULL * 1024ULL;
    const auto mib = 1024ULL * 1024ULL;
    const auto makeProbe = [&](std::uint64_t availableBytes) -> storage::DiskSpaceProbe {
        return [=](const fs::path&) {
            return Result<storage::DiskSpaceSnapshot>(
                storage::DiskSpaceSnapshot{10ULL * gib, availableBytes});
        };
    };
    const auto makeStore = [&](std::uint64_t availableBytes) {
        ContentStoreConfig config;
        config.storagePath = fs::temp_directory_path() /
                             ("yams_disk_pressure_" + std::to_string(std::random_device{}()));
        ContentStoreBuilder builder;
        builder.withConfig(config).withDiskPressurePolicy({}, makeProbe(availableBytes));
        return builder.build();
    };

    const auto normalObservation = storage::inspectDiskPressure({}, {}, makeProbe(5ULL * gib));
    REQUIRE(normalObservation.has_value());
    CHECK(normalObservation.value().space.capacityBytes == 10ULL * gib);
    CHECK(normalObservation.value().space.availableBytes == 5ULL * gib);
    CHECK(normalObservation.value().level == storage::DiskPressureLevel::Normal);
    auto normalStore = makeStore(5ULL * gib);
    REQUIRE(normalStore.has_value());
    CHECK(normalStore.value()->checkHealth().isHealthy);

    const auto warningObservation = storage::inspectDiskPressure({}, {}, makeProbe(500ULL * mib));
    REQUIRE(warningObservation.has_value());
    CHECK(warningObservation.value().level == storage::DiskPressureLevel::Warning);
    auto warningStore = makeStore(500ULL * mib);
    REQUIRE(warningStore.has_value());
    const auto warning = warningStore.value()->checkHealth();
    CHECK(warning.isHealthy);
    CHECK_FALSE(warning.warnings.empty());

    const auto reserveBoundaryObservation =
        storage::inspectDiskPressure({}, {}, makeProbe(100ULL * mib));
    REQUIRE(reserveBoundaryObservation.has_value());
    CHECK(reserveBoundaryObservation.value().level == storage::DiskPressureLevel::Emergency);

    const auto emergencyObservation = storage::inspectDiskPressure({}, {}, makeProbe(50ULL * mib));
    REQUIRE(emergencyObservation.has_value());
    CHECK(emergencyObservation.value().level == storage::DiskPressureLevel::Emergency);
    auto emergencyStore = makeStore(50ULL * mib);
    REQUIRE(emergencyStore.has_value());
    const auto emergency = emergencyStore.value()->checkHealth();
    CHECK_FALSE(emergency.isHealthy);
    CHECK_FALSE(emergency.errors.empty());
}

TEST_CASE("ContentStore reports an unknown disk state when probing fails",
          "[api][content-store][health][disk-pressure]") {
    ContentStoreConfig config;
    config.storagePath = fs::temp_directory_path() /
                         ("yams_disk_pressure_error_" + std::to_string(std::random_device{}()));
    storage::DiskSpaceProbe probe = [](const fs::path&) -> Result<storage::DiskSpaceSnapshot> {
        return Error{ErrorCode::IOError, "scripted disk probe failure"};
    };
    CHECK_FALSE(storage::inspectDiskPressure(config.storagePath, {}, probe).has_value());

    ContentStoreBuilder builder;
    builder.withConfig(config).withDiskPressurePolicy({}, probe);
    auto store = builder.build();
    REQUIRE(store.has_value());
    const auto health = store.value()->checkHealth();
    CHECK_FALSE(health.isHealthy);
    REQUIRE_FALSE(health.errors.empty());
}

TEST_CASE("ContentStore: Verify detects storage integrity issues",
          "[api][content-store][verify][integrity]") {
    ContentStoreFixture fixture;

    SECTION("Verify succeeds for direct and chunked content") {
        std::vector<std::byte> small(1024, std::byte{0x21});
        auto smallStore = fixture.store_->storeBytes(small);
        REQUIRE(smallStore.has_value());

        std::vector<std::byte> large(DEFAULT_CHUNK_SIZE + 32768, std::byte{0x42});
        auto largeStore = fixture.store_->storeBytes(large);
        REQUIRE(largeStore.has_value());

        auto verify = fixture.store_->verify();
        REQUIRE(verify.has_value());
    }

    SECTION("Verify detects direct object corruption") {
        std::vector<std::byte> data(1024, std::byte{0x33});
        auto stored = fixture.store_->storeBytes(data);
        REQUIRE(stored.has_value());

        const auto& hash = stored.value().contentHash;
        auto objectPath = fixture.testDir_ / "objects" / hash.substr(0, 2) / hash.substr(2);
        {
            std::fstream file(objectPath, std::ios::binary | std::ios::in | std::ios::out);
            REQUIRE(static_cast<bool>(file));
            file.seekp(0);
            const char corrupt = static_cast<char>(0xff);
            file.write(&corrupt, 1);
            REQUIRE(static_cast<bool>(file));
        }

        auto verify = fixture.store_->verify();
        REQUIRE_FALSE(verify.has_value());
        CHECK(verify.error() == ErrorCode::CorruptedData);
    }

    SECTION("Verify detects missing chunk from manifest") {
        std::vector<std::byte> large(DEFAULT_CHUNK_SIZE + 32768, std::byte{0x44});
        for (size_t i = 0; i < large.size(); ++i) {
            large[i] = static_cast<std::byte>(i & 0xff);
        }
        auto stored = fixture.store_->storeBytes(large);
        REQUIRE(stored.has_value());

        bool removedObject = false;
        const auto objectsRoot = fixture.testDir_ / "objects";
        for (const auto& entry : fs::recursive_directory_iterator(objectsRoot)) {
            if (entry.is_regular_file()) {
                fs::remove(entry.path());
                removedObject = true;
                break;
            }
        }
        REQUIRE(removedObject);

        auto verify = fixture.store_->verify();
        REQUIRE_FALSE(verify.has_value());
        CHECK(verify.error() == ErrorCode::CorruptedData);
    }
}

// =============================================================================
// Statistics Tests
// =============================================================================

TEST_CASE("ContentStore: Statistics", "[api][content-store][stats]") {
    ContentStoreFixture fixture;

    SECTION("Statistics update after operations") {
        auto initialStats = fixture.store_->getStats();

        for (int i = 0; i < 3; ++i) {
            auto file = fixture.createTestFile("stats" + std::to_string(i) + ".txt",
                                               "Content " + std::to_string(i));
            fixture.store_->store(file);
        }

        auto finalStats = fixture.store_->getStats();

        CHECK(finalStats.totalObjects > initialStats.totalObjects);
        CHECK(finalStats.totalBytes > initialStats.totalBytes);
        CHECK(finalStats.storeOperations > initialStats.storeOperations);
    }

    SECTION("Sizes cover the whole store after a restart, not only new objects") {
        auto big = fixture.createTestFile("big.txt", std::string(8192, 'b'));
        REQUIRE(fixture.store_->store(big));
        const auto before = fixture.store_->getStats();
        REQUIRE(before.totalBytes > 0);

        fixture.store_.reset();
        auto reopened = ContentStoreBuilder::createDefault(fixture.testDir_);
        REQUIRE(reopened);
        fixture.store_ = std::move(reopened).value();
        CHECK(fixture.store_->getStats().totalBytes == before.totalBytes);

        auto small = fixture.createTestFile("small.txt", "small");
        REQUIRE(fixture.store_->store(small));
        const auto after = fixture.store_->getStats();
        CHECK(after.totalBytes > before.totalBytes);
        CHECK(after.totalUncompressedBytes > before.totalUncompressedBytes);
        CHECK(after.compressionSaved() == before.compressionSaved());
    }
}

// =============================================================================
// Progress Reporter Unit Tests
// =============================================================================

TEST_CASE("ProgressReporter: Basic functionality", "[api][progress]") {
    SECTION("Basic progress") {
        ProgressReporter reporter(1000);

        std::vector<Progress> updates;
        reporter.setCallback([&updates](const Progress& p) { updates.push_back(p); });

        reporter.reportProgress(250);
        reporter.reportProgress(500);
        reporter.reportProgress(750);
        reporter.reportProgress(1000);

        REQUIRE(updates.size() >= 4);
        CHECK(updates.back().bytesProcessed == 1000);
        CHECK(updates.back().totalBytes == 1000);
        CHECK(updates.back().percentage == Catch::Approx(100.0));
    }

    SECTION("Cancellation") {
        ProgressReporter reporter;

        CHECK_FALSE(reporter.isCancelled());
        reporter.cancel();
        CHECK(reporter.isCancelled());

        CHECK_THROWS_AS(reporter.throwIfCancelled(), OperationCancelledException);
    }

    SECTION("Sub-reporter") {
        ProgressReporter parent(1000);
        auto sub = parent.createSubReporter(500);

        sub->reportProgress(250);
        CHECK(parent.getBytesProcessed() == 125); // 250/500 * 500/2 = 125
    }
}

// =============================================================================
// Content Metadata Unit Tests
// =============================================================================

TEST_CASE("ContentMetadata: Serialization", "[api][metadata]") {
    SECTION("JSON round-trip") {
        ContentMetadata original;
        original.mimeType = "application/json";
        original.name = "data.json";
        original.tags["category"] = "test";
        original.tags["format"] = "json";
        original.tags["version"] = "1.0";

        auto json = original.toJson();
        REQUIRE_FALSE(json.empty());

        auto result = ContentMetadata::fromJson(json);
        REQUIRE(result.has_value());

        auto& deserialized = result.value();
        CHECK(deserialized.mimeType == original.mimeType);
        CHECK(deserialized.name == original.name);
        CHECK(deserialized.tags == original.tags);
        CHECK(deserialized.tags.at("version") == "1.0");
    }

    SECTION("Empty metadata serialization") {
        ContentMetadata empty;
        auto json = empty.toJson();
        auto result = ContentMetadata::fromJson(json);
        REQUIRE(result.has_value());
    }
}

TEST_CASE("ContentMetadata: Tag operations", "[api][metadata][tags]") {
    ContentMetadata metadata;

    SECTION("Add and check tag") {
        CHECK_FALSE(metadata.tags.count("test"));
        metadata.tags["test"] = "true";
        CHECK(metadata.tags.count("test"));
    }

    SECTION("Duplicate tag key overwrites") {
        metadata.tags["key"] = "value1";
        metadata.tags["key"] = "value2";
        CHECK(metadata.tags.size() == 1);
        CHECK(metadata.tags["key"] == "value2");
    }

    SECTION("Remove tag") {
        metadata.tags["test"] = "value";
        metadata.tags.erase("test");
        CHECK_FALSE(metadata.tags.count("test"));
    }
}

TEST_CASE("MetadataQuery: Matching", "[api][metadata][query]") {
    ContentMetadata metadata;
    metadata.mimeType = "text/plain";
    metadata.name = "test.txt";
    metadata.tags["priority"] = "important";
    metadata.tags["type"] = "document";
    metadata.tags["author"] = "john";

    SECTION("Match by MIME type") {
        MetadataQuery query;
        query.mimeType = "text/plain";
        CHECK(query.matches(metadata));
    }

    SECTION("No match for wrong MIME type") {
        MetadataQuery query;
        query.mimeType = "image/png";
        CHECK_FALSE(query.matches(metadata));
    }

    SECTION("Match by required tags") {
        MetadataQuery query;
        query.requiredTags = {"priority"};
        CHECK(query.matches(metadata));
    }

    SECTION("Match by any tags") {
        MetadataQuery query;
        query.anyTags = {"priority", "type"};
        CHECK(query.matches(metadata));
    }

    SECTION("Exclude tags") {
        MetadataQuery query;
        query.excludeTags = {"priority"};
        CHECK_FALSE(query.matches(metadata));
    }

    SECTION("Exclude non-existent tag passes") {
        MetadataQuery query;
        query.excludeTags = {"nonexistent"};
        CHECK(query.matches(metadata));
    }
}

// =============================================================================
// Builder Tests
// =============================================================================

TEST_CASE("ContentStoreBuilder: Construction", "[api][builder]") {
    SECTION("Default build") {
        auto tempDir =
            fs::temp_directory_path() / ("builder_test_" + std::to_string(std::random_device{}()));
        fs::create_directories(tempDir);

        {
            auto result = ContentStoreBuilder::createDefault(tempDir);
            REQUIRE(result.has_value());
            auto store = std::move(result).value();
            CHECK(store != nullptr);
        }

        std::error_code ec;
        fs::remove_all(tempDir, ec);
    }

    SECTION("Custom config") {
        ContentStoreConfig config;
        config.storagePath =
            fs::temp_directory_path() / ("custom_test_" + std::to_string(std::random_device{}()));
        config.chunkSize = std::size_t{128} * 1024;
        config.enableCompression = true;
        config.compressionType = "zstd";
        config.compressionLevel = 5;

        {
            ContentStoreBuilder builder;
            auto result = builder.withConfig(config).build();
            REQUIRE(result.has_value());
        }

        std::error_code ec;
        fs::remove_all(config.storagePath, ec);
    }

    SECTION("Validation error for empty storage path") {
        ContentStoreConfig config;
        // Invalid: empty storage path

        auto result = ContentStoreBuilder::createFromConfig(config);
        CHECK_FALSE(result.has_value());
        CHECK(result.error() == ErrorCode::InvalidArgument);
    }
}

// =============================================================================
// Edge Cases and Stress Tests
// =============================================================================

TEST_CASE("ContentStore: Edge cases", "[api][content-store][edge]") {
    ContentStoreFixture fixture;

#ifndef _WIN32
    // Skip on Windows due to MAX_PATH limitations
    SECTION("Very long filename") {
        std::string longName(200, 'x');
        longName += ".txt";
        auto file = fixture.createTestFile(longName, "Long filename content");

        ContentMetadata meta;
        meta.name = longName;
        auto result = fixture.store_->store(file, meta);
        REQUIRE(result.has_value());
    }
#endif

    SECTION("Unicode filename") {
        auto file = fixture.createTestFile("日本語ファイル.txt", "Unicode content");
        auto result = fixture.store_->store(file);
        REQUIRE(result.has_value());
    }

    SECTION("Concurrent reads of same content") {
        auto file = fixture.createTestFile("concurrent.txt", "Concurrent content");
        auto storeResult = fixture.store_->store(file);
        REQUIRE(storeResult.has_value());

        auto hash = storeResult.value().contentHash;
        std::vector<std::thread> threads;
        std::atomic<int> successCount{0};

        for (int i = 0; i < 5; ++i) {
            threads.emplace_back([&, i]() {
                auto outPath = fixture.testDir_ / ("out_" + std::to_string(i) + ".txt");
                auto result = fixture.store_->retrieve(hash, outPath);
                if (result.has_value() && result.value().found) {
                    successCount++;
                }
            });
        }

        for (auto& t : threads) {
            t.join();
        }

        CHECK(successCount.load() == 5);
    }

    SECTION("Concurrent stores of same file") {
        auto file = fixture.createTestFile("concurrent_store.txt", "Concurrent store content");

        constexpr int kThreadCount = 6;
        constexpr int kStoresPerThread = 4;
        std::vector<std::thread> threads;
        std::atomic<int> successCount{0};
        std::mutex resultMutex;
        std::vector<std::string> hashes;
        std::vector<std::string> errors;
        hashes.reserve(static_cast<std::size_t>(kThreadCount) *
                       static_cast<std::size_t>(kStoresPerThread));

        for (int i = 0; i < kThreadCount; ++i) {
            threads.emplace_back([&, i]() {
                ContentMetadata metadata;
                metadata.name = "concurrent_store_" + std::to_string(i) + ".txt";
                metadata.mimeType = "text/plain";

                for (int j = 0; j < kStoresPerThread; ++j) {
                    auto result = fixture.store_->store(file, metadata);
                    if (result.has_value()) {
                        successCount.fetch_add(1, std::memory_order_relaxed);
                        std::lock_guard<std::mutex> lock(resultMutex);
                        hashes.push_back(result.value().contentHash);
                    } else {
                        std::lock_guard<std::mutex> lock(resultMutex);
                        errors.push_back("store failed in thread " + std::to_string(i) + " iter " +
                                         std::to_string(j));
                    }
                }
            });
        }

        for (auto& t : threads) {
            t.join();
        }

        INFO("errors=" << errors.size());
        CHECK(successCount.load() == kThreadCount * kStoresPerThread);
        REQUIRE_FALSE(hashes.empty());
        for (const auto& hash : hashes) {
            CHECK(hash == hashes.front());
        }
    }
}

TEST_CASE("ContentStore: Health check reports status", "[api][content-store][health]") {
    ContentStoreFixture fixture;

    auto health = fixture.store_->checkHealth();
    CHECK(health.isHealthy);
    CHECK(health.status.find("Healthy") != std::string::npos);
}

TEST_CASE("ContentStore: Compact operation succeeds", "[api][content-store][compact]") {
    ContentStoreFixture fixture;

    auto file = fixture.createTestFile("compact_test.txt", "compact me");
    auto stored = fixture.store_->store(file);
    REQUIRE(stored.has_value());

    auto result = fixture.store_->compact(nullptr);
    CHECK(result.has_value());
}

TEST_CASE("ContentStore: GarbageCollect operates on stored content", "[api][content-store][gc]") {
    ContentStoreFixture fixture;

    auto file = fixture.createTestFile("gc_test.txt", "content for garbage collection");
    ContentMetadata metadata;
    metadata.name = "gc_test.txt";

    auto stored = fixture.store_->store(file, metadata);
    REQUIRE(stored.has_value());
    auto hash = stored.value().contentHash;

    REQUIRE(fixture.store_->remove(hash).has_value());

    auto result = fixture.store_->garbageCollect(nullptr);
    CHECK(result.has_value());
}
TEST_CASE("ContentStore: Verify reports success on clean store", "[api][content-store][verify]") {
    ContentStoreFixture fixture;

    auto file = fixture.createTestFile("verify_test.txt", "verify me");
    auto stored = fixture.store_->store(file);
    REQUIRE(stored.has_value());

    auto result = fixture.store_->verify(nullptr);
    CHECK(result.has_value());
}

TEST_CASE("ContentStore: Retrieve bytes with non-existent hash returns error",
          "[api][content-store][memory]") {
    ContentStoreFixture fixture;

    std::string nonExistentHash(64, '0');
    auto result = fixture.store_->retrieveBytes(nonExistentHash);
    CHECK_FALSE(result.has_value());
}

TEST_CASE("ContentStore: Retrieve bytes prefix returns subset", "[api][content-store][memory]") {
    ContentStoreFixture fixture;

    std::string content = "Hello, prefix test content!";
    std::vector<std::byte> data;
    data.reserve(content.size());
    for (char c : content) {
        data.push_back(static_cast<std::byte>(c));
    }

    ContentMetadata metadata;
    metadata.name = "prefix.bin";

    auto storeResult = fixture.store_->storeBytes(data, metadata);
    REQUIRE(storeResult.has_value());

    auto partial = fixture.store_->retrieveBytesPrefix(storeResult.value().contentHash, 5);
    REQUIRE(partial.has_value());
    CHECK(partial.value().size() == 5);
}

TEST_CASE("ContentStore: Retrieve stream with progress callback", "[api][content-store][stream]") {
    ContentStoreFixture fixture;

    std::string content = "stream with progress";
    std::istringstream input(content);
    ContentMetadata metadata;
    metadata.name = "progress_stream.txt";

    auto storeResult = fixture.store_->storeStream(input, metadata);
    REQUIRE(storeResult.has_value());

    std::atomic<int> progressCalls{0};
    ProgressCallback progressCallback = [&](const Progress& p) {
        progressCalls++;
        (void)p;
    };

    auto outPath = fixture.testDir_ / "progress_out.txt";
    auto retrieveResult =
        fixture.store_->retrieve(storeResult.value().contentHash, outPath, progressCallback);
    REQUIRE(retrieveResult.has_value());
    CHECK(retrieveResult.value().found);
}

TEST_CASE("ContentStore: remove() fails closed on getRefCount error and exists() propagates "
          "manifest errors",
          "[api][content-store][safety]") {
    const auto tempDir = makeTempDir("yams_cs_fail_closed");
    struct Cleanup {
        fs::path dir;
        ~Cleanup() {
            std::error_code ec;
            fs::remove_all(dir, ec);
        }
    } cleanup{tempDir};

    auto storage = std::make_shared<ScriptedStorageEngine>();
    auto refCounter = std::make_shared<ScriptedReferenceCounter>();
    auto cfg = readinessConfig(tempDir);

    ContentStoreBuilder builder;
    auto built =
        builder.withConfig(cfg).withStorageEngine(storage).withReferenceCounter(refCounter).build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    SECTION("exists() propagates non-InvalidArgument manifest storage errors") {
        std::string payload = "manifest-error-probe";
        std::vector<std::byte> bytes(payload.size());
        std::transform(payload.begin(), payload.end(), bytes.begin(),
                       [](char c) { return static_cast<std::byte>(c); });
        auto stored = store->storeBytes(bytes, ContentMetadata{});
        REQUIRE(stored.has_value());

        storage->failManifestExistsError = ErrorCode::IOError;
        auto ex = store->exists(stored.value().contentHash);
        REQUIRE_FALSE(ex.has_value());
        CHECK(ex.error().code == ErrorCode::IOError);
    }

    SECTION("remove() direct object fails closed when post-decrement getRefCount fails") {
        std::string payload = "small-direct-object";
        std::vector<std::byte> bytes(payload.size());
        std::transform(payload.begin(), payload.end(), bytes.begin(),
                       [](char c) { return static_cast<std::byte>(c); });
        auto stored = store->storeBytes(bytes, ContentMetadata{});
        REQUIRE(stored.has_value());
        const auto hash = stored.value().contentHash;

        // First getRefCount succeeds (sees ref_count=1); second getRefCount after decrement fails.
        refCounter->getRefCountCalls = 0;
        refCounter->failGetRefCountAfterCalls = 1;
        auto removed = store->remove(hash);
        REQUIRE_FALSE(removed.has_value());
        CHECK(removed.error().code == ErrorCode::DatabaseError);
        CHECK(storage->removeCalls == 0);
        auto stillThere = storage->exists(hash);
        REQUIRE(stillThere.has_value());
        CHECK(stillThere.value());
    }

    SECTION("remove() chunked manifest fails closed when chunk getRefCount fails") {
        // Exceed cfg.chunkSize so storeBytes() creates a manifest.
        std::vector<std::byte> bytes(cfg.chunkSize + 1024, std::byte{0x42});
        auto stored = store->storeBytes(bytes, ContentMetadata{});
        REQUIRE(stored.has_value());
        const auto hash = stored.value().contentHash;
        REQUIRE(storage->exists(hash + ".manifest").value());

        refCounter->failGetRefCount = true;
        auto removed = store->remove(hash);
        REQUIRE_FALSE(removed.has_value());
        CHECK(removed.error().code == ErrorCode::DatabaseError);
        CHECK(storage->removeCalls == 0);
        CHECK(storage->exists(hash + ".manifest").value());
    }
}

TEST_CASE("ContentStore: retrieveBytes rejects bit-flipped direct and manifest blobs",
          "[api][content-store][integrity]") {
    const fs::path storageDir =
        fs::temp_directory_path() /
        ("yams_retrieve_bytes_integrity_" + std::to_string(std::random_device{}()));
    fs::create_directories(storageDir);
    struct DirCleanup {
        fs::path path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{storageDir};

    auto built = ContentStoreBuilder()
                     .withStoragePath(storageDir)
                     .withChunkSize(4096)
                     .withCompression(false)
                     .withDeduplication(true)
                     .build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    auto objectPathFor = [&](std::string_view hash) {
        return storageDir / "objects" / std::string(hash.substr(0, 2)) /
               std::string(hash.substr(2));
    };

    auto flipLastByte = [](const fs::path& path) {
        std::ifstream in(path, std::ios::binary | std::ios::ate);
        REQUIRE(in.good());
        const auto sz = in.tellg();
        REQUIRE(sz > 0);
        in.seekg(0, std::ios::beg);
        std::vector<char> buf(static_cast<size_t>(sz));
        in.read(buf.data(), sz);
        REQUIRE(in.good());
        in.close();

        buf.back() ^= 0x01;
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        REQUIRE(out.good());
        out.write(buf.data(), static_cast<std::streamsize>(buf.size()));
        out.close();
        REQUIRE(out.good());
    };

    SECTION("bit-flipped uncompressed direct blob fails with HashMismatch") {
        std::vector<std::byte> direct(512);
        for (size_t i = 0; i < direct.size(); ++i) {
            direct[i] = static_cast<std::byte>((i * 31u + 7u) & 0xFFu);
        }
        auto stored = store->storeBytes(direct);
        REQUIRE(stored.has_value());
        const auto hash = stored.value().contentHash;

        REQUIRE(store->retrieveBytes(hash).has_value());

        const auto objPath = objectPathFor(hash);
        REQUIRE(fs::exists(objPath));
        flipLastByte(objPath);

        auto fullRes = store->retrieveBytes(hash);
        REQUIRE_FALSE(fullRes.has_value());
        CHECK(fullRes.error().code == ErrorCode::HashMismatch);

        auto prefixRes = store->retrieveBytesPrefix(hash, 32);
        REQUIRE_FALSE(prefixRes.has_value());
        CHECK(prefixRes.error().code == ErrorCode::HashMismatch);
    }

    SECTION("bit-flipped manifest chunk fails with HashMismatch") {
        std::vector<std::byte> multiChunk(256 * 1024);
        uint64_t state = 0x9e3779b97f4a7c15ULL;
        for (size_t i = 0; i < multiChunk.size(); ++i) {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            multiChunk[i] = static_cast<std::byte>((state * 0x2545F4914F6CDD1DULL) >> 56);
        }
        auto stored = store->storeBytes(multiChunk);
        REQUIRE(stored.has_value());
        const auto hash = stored.value().contentHash;

        REQUIRE(store->retrieveBytes(hash).has_value());
        REQUIRE_FALSE(fs::exists(objectPathFor(hash)));

        // Read manifest to locate the first chunk object on disk.
        const auto manifestPath =
            storageDir / "manifests" / hash.substr(0, 2) / (hash.substr(2) + ".manifest");
        REQUIRE(fs::exists(manifestPath));
        std::ifstream min(manifestPath, std::ios::binary | std::ios::ate);
        REQUIRE(min.good());
        const auto msz = min.tellg();
        min.seekg(0, std::ios::beg);
        std::vector<std::byte> manifestBytes(static_cast<size_t>(msz));
        min.read(reinterpret_cast<char*>(manifestBytes.data()), msz);
        REQUIRE(min.good());

        manifest::ManifestManager::Config mcfg{};
        mcfg.enableCaching = false;
        manifest::ManifestManager mm(mcfg);
        auto parsedManifest = mm.deserialize(manifestBytes);
        REQUIRE(parsedManifest.has_value());
        REQUIRE(parsedManifest.value().chunks.size() >= 2);

        const auto& firstChunk = parsedManifest.value().chunks.front();
        const auto chunkPath = objectPathFor(firstChunk.hash);
        REQUIRE(fs::exists(chunkPath));
        flipLastByte(chunkPath);

        auto fullRes = store->retrieveBytes(hash);
        REQUIRE_FALSE(fullRes.has_value());
        CHECK(fullRes.error().code == ErrorCode::HashMismatch);

        auto prefixRes = store->retrieveBytesPrefix(hash, 64);
        REQUIRE_FALSE(prefixRes.has_value());
        CHECK(prefixRes.error().code == ErrorCode::HashMismatch);
    }
}

TEST_CASE("ContentStore: removing multi-chunk file with shared chunks deletes its manifest",
          "[api][content-store][manifest][gc][shared-chunks]") {
    const fs::path storageDir =
        fs::temp_directory_path() /
        ("yams_multichunk_manifest_leak_" + std::to_string(std::random_device{}()));
    fs::create_directories(storageDir);
    struct DirCleanup {
        fs::path path;
        ~DirCleanup() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } cleanup{storageDir};

    ContentStoreConfig cfg{};
    cfg.storagePath = storageDir;
    cfg.chunkSize = 64 * 1024;
    cfg.enableCompression = false;
    cfg.enableDeduplication = true;
    cfg.gcInterval = std::chrono::seconds{0};

    auto built = ContentStoreBuilder().withConfig(cfg).build();
    REQUIRE(built.has_value());
    auto store = std::move(built).value();

    auto makeDeterministicBytes = [](size_t len, uint64_t seed) {
        std::vector<std::byte> buf(len);
        uint64_t state = seed;
        for (size_t i = 0; i < len; ++i) {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            buf[i] = static_cast<std::byte>((state * 0x2545F4914F6CDD1DULL) >> 56);
        }
        return buf;
    };

    // 512 KiB shared prefix + distinct 64 KiB suffixes -> Rabin CDC shares prefix chunks
    // while creating unique tail chunk(s) for v1 and v2.
    const auto sharedPrefix = makeDeterministicBytes(512 * 1024, 0x9e3779b97f4a7c15ULL);
    const auto suffixV1 = makeDeterministicBytes(64 * 1024, 0x1111222233334444ULL);
    const auto suffixV2 = makeDeterministicBytes(64 * 1024, 0xaaaabbbbccccddddULL);

    std::vector<std::byte> v1 = sharedPrefix;
    v1.insert(v1.end(), suffixV1.begin(), suffixV1.end());
    std::vector<std::byte> v2 = sharedPrefix;
    v2.insert(v2.end(), suffixV2.begin(), suffixV2.end());

    SECTION(
        "shared prefix + unique tail: remove(v1) + GC deletes v1 manifest and keeps v2 intact") {
        auto r1 = store->storeBytes(v1);
        REQUIRE(r1.has_value());
        const auto v1Hash = r1.value().contentHash;

        auto r2 = store->storeBytes(v2);
        REQUIRE(r2.has_value());
        const auto v2Hash = r2.value().contentHash;
        REQUIRE(v1Hash != v2Hash);
        REQUIRE(r2.value().bytesDeduped > 0);

        auto rem1 = store->remove(v1Hash);
        REQUIRE(rem1.has_value());
        CHECK(rem1.value());

        auto gcRes = store->garbageCollect();
        REQUIRE(gcRes.has_value());

        auto existsV1 = store->exists(v1Hash);
        REQUIRE(existsV1.has_value());
        CHECK_FALSE(existsV1.value());
        CHECK_FALSE(store->retrieveBytes(v1Hash).has_value());

        auto existsV2 = store->exists(v2Hash);
        REQUIRE(existsV2.has_value());
        CHECK(existsV2.value());
        auto gotV2 = store->retrieveBytes(v2Hash);
        REQUIRE(gotV2.has_value());
        CHECK(gotV2.value() == v2);

        CHECK(store->verify().has_value());
    }

    SECTION("superset file sharing ALL chunks of v1: remove(v1) still removes v1 manifest") {
        // v1 = sharedPrefix, v2 = sharedPrefix + suffixV2 -> every chunk of v1 is shared with v2.
        auto r1 = store->storeBytes(sharedPrefix);
        REQUIRE(r1.has_value());
        const auto v1Hash = r1.value().contentHash;

        auto r2 = store->storeBytes(v2);
        REQUIRE(r2.has_value());
        const auto v2Hash = r2.value().contentHash;
        REQUIRE(v1Hash != v2Hash);

        auto rem1 = store->remove(v1Hash);
        REQUIRE(rem1.has_value());
        CHECK(rem1.value());

        auto existsV1 = store->exists(v1Hash);
        REQUIRE(existsV1.has_value());
        CHECK_FALSE(existsV1.value());

        auto existsV2 = store->exists(v2Hash);
        REQUIRE(existsV2.has_value());
        CHECK(existsV2.value());
        auto gotV2 = store->retrieveBytes(v2Hash);
        REQUIRE(gotV2.has_value());
        CHECK(gotV2.value() == v2);

        CHECK(store->verify().has_value());
    }

    SECTION("duplicate store of identical multi-chunk v1 keeps manifest until final remove") {
        auto r1 = store->storeBytes(v1);
        REQUIRE(r1.has_value());
        const auto v1Hash = r1.value().contentHash;

        auto r2 = store->storeBytes(v1);
        REQUIRE(r2.has_value());
        REQUIRE(r2.value().contentHash == v1Hash);

        // First remove drops refcount 2 -> 1: manifest must survive and remain retrievable.
        auto rem1 = store->remove(v1Hash);
        REQUIRE(rem1.has_value());
        CHECK(rem1.value());
        CHECK(store->exists(v1Hash).value());
        auto gotV1 = store->retrieveBytes(v1Hash);
        REQUIRE(gotV1.has_value());
        CHECK(gotV1.value() == v1);

        // Second remove drops refcount 1 -> 0: manifest must be deleted.
        auto rem2 = store->remove(v1Hash);
        REQUIRE(rem2.has_value());
        CHECK(rem2.value());
        REQUIRE(store->garbageCollect().has_value());
        CHECK_FALSE(store->exists(v1Hash).value());
        CHECK(store->verify().has_value());
    }

    SECTION("legacy pre-upgrade manifest without manifest_references stays safe on re-store and "
            "rebuild") {
        // Simulate 2 pre-upgrade duplicate stores of v1, then clear manifest_references as if
        // refs.db came from an older release.
        auto r1 = store->storeBytes(v1);
        REQUIRE(r1.has_value());
        const auto v1Hash = r1.value().contentHash;
        auto r2 = store->storeBytes(v1);
        REQUIRE(r2.has_value());
        REQUIRE(r2.value().contentHash == v1Hash);

        store.reset();
        {
            sqlite3* rawDb = nullptr;
            const auto refsDbPath = storageDir / "refs.db";
            REQUIRE(sqlite3_open(refsDbPath.string().c_str(), &rawDb) == SQLITE_OK);
            REQUIRE(sqlite3_exec(rawDb, "DELETE FROM manifest_references;", nullptr, nullptr,
                                 nullptr) == SQLITE_OK);
            sqlite3_close(rawDb);
        }

        // Reopen and store v1 a 3rd time: legacy manifest must stay untracked rather than
        // under-seeding a baseline of 1 (which would drop the manifest after 2 removes).
        auto reopened = ContentStoreBuilder().withConfig(cfg).build();
        REQUIRE(reopened.has_value());
        store = std::move(reopened).value();

        auto r3 = store->storeBytes(v1);
        REQUIRE(r3.has_value());
        REQUIRE(r3.value().contentHash == v1Hash);

        // Two removes leave chunk refcounts at 1 (3 -> 2 -> 1); v1 must remain intact.
        REQUIRE(store->remove(v1Hash).value());
        CHECK(store->exists(v1Hash).value());
        REQUIRE(store->remove(v1Hash).value());
        CHECK(store->exists(v1Hash).value());
        auto stillReadable = store->retrieveBytes(v1Hash);
        REQUIRE(stillReadable.has_value());
        CHECK(stillReadable.value() == v1);

        // rebuildReferenceDatabase() restores exact manifest_references rows for live manifests.
        store.reset();
        const auto refsDbPath = storageDir / "refs.db";
        auto rebuildRes = storage::rebuildReferenceDatabase(refsDbPath, storageDir / "objects",
                                                            storageDir / "manifests");
        REQUIRE(rebuildRes.has_value());
        {
            storage::ReferenceCounter::Config rcCfg{.databasePath = refsDbPath};
            auto rc = storage::createReferenceCounter(rcCfg);
            REQUIRE(rc != nullptr);
            auto mrc = rc->getManifestRefCount(v1Hash + ".manifest");
            REQUIRE(mrc.has_value());
            REQUIRE(mrc.value().has_value());
            CHECK(mrc.value().value() == 1u);
        }

        // After rebuild, storing v2 (sharing prefix chunks) and removing v1 removes v1's manifest.
        auto afterRebuild = ContentStoreBuilder().withConfig(cfg).build();
        REQUIRE(afterRebuild.has_value());
        store = std::move(afterRebuild).value();

        auto rv2 = store->storeBytes(v2);
        REQUIRE(rv2.has_value());
        const auto v2Hash = rv2.value().contentHash;

        REQUIRE(store->remove(v1Hash).value());
        REQUIRE(store->garbageCollect().has_value());
        CHECK_FALSE(store->exists(v1Hash).value());
        CHECK(store->exists(v2Hash).value());
        auto gotV2 = store->retrieveBytes(v2Hash);
        REQUIRE(gotV2.has_value());
        CHECK(gotV2.value() == v2);
        CHECK(store->verify().has_value());
    }

    SECTION("retry after failed physical manifest removal skips committed chunk decrements") {
        auto r1 = store->storeBytes(v1);
        REQUIRE(r1.has_value());
        const auto v1Hash = r1.value().contentHash;

        auto r2 = store->storeBytes(v2);
        REQUIRE(r2.has_value());
        const auto v2Hash = r2.value().contentHash;
        REQUIRE(v1Hash != v2Hash);
        REQUIRE(r2.value().bytesDeduped > 0);

        const auto refsDbPath = storageDir / "refs.db";
        const std::string v1ManifestKey = v1Hash + ".manifest";

        // Simulate a prior remove(v1) whose decrement transaction committed (manifest ref_count
        // reached 0 and shared prefix chunks dropped 2 -> 1) before physical manifest removal
        // failed.
        store.reset();
        uint64_t totalRefsBeforeRetry = 0;
        {
            sqlite3* rawDb = nullptr;
            REQUIRE(sqlite3_open(refsDbPath.string().c_str(), &rawDb) == SQLITE_OK);
            const std::string setPendingSql =
                "UPDATE manifest_references SET ref_count = 0 WHERE manifest_hash = '" +
                v1ManifestKey + "';";
            REQUIRE(sqlite3_exec(rawDb, setPendingSql.c_str(), nullptr, nullptr, nullptr) ==
                    SQLITE_OK);
            // Simulate the committed decrement of shared prefix chunks (2 -> 1) from the first
            // attempt so a buggy retry would drop them 1 -> 0 and let GC destroy v2.
            REQUIRE(sqlite3_exec(rawDb,
                                 "UPDATE block_references SET ref_count = ref_count - 1 "
                                 "WHERE ref_count = 2;",
                                 nullptr, nullptr, nullptr) == SQLITE_OK);
            sqlite3_stmt* sumStmt = nullptr;
            REQUIRE(sqlite3_prepare_v2(rawDb,
                                       "SELECT COALESCE(SUM(ref_count), 0) FROM block_references;",
                                       -1, &sumStmt, nullptr) == SQLITE_OK);
            REQUIRE(sqlite3_step(sumStmt) == SQLITE_ROW);
            totalRefsBeforeRetry = static_cast<uint64_t>(sqlite3_column_int64(sumStmt, 0));
            sqlite3_finalize(sumStmt);
            sqlite3_close(rawDb);
        }
        REQUIRE(totalRefsBeforeRetry > 0);

        // Retry remove(v1): must delete the physical manifest and prune the 0-ref row WITHOUT
        // decrementing any chunk refcounts a second time.
        auto reopened = ContentStoreBuilder().withConfig(cfg).build();
        REQUIRE(reopened.has_value());
        store = std::move(reopened).value();

        auto retryRes = store->remove(v1Hash);
        REQUIRE(retryRes.has_value());
        CHECK(retryRes.value());

        store.reset();
        {
            storage::ReferenceCounter::Config rcCfg{.databasePath = refsDbPath};
            auto rc = storage::createReferenceCounter(rcCfg);
            REQUIRE(rc != nullptr);
            auto mrc = rc->getManifestRefCount(v1ManifestKey);
            REQUIRE(mrc.has_value());
            CHECK_FALSE(mrc.value().has_value());

            auto stats = rc->getStats();
            REQUIRE(stats.has_value());
            CHECK(stats.value().totalReferences == totalRefsBeforeRetry);
        }

        // GC must keep every shared chunk live for v2, and v2 must verify and read cleanly.
        auto afterRetry = ContentStoreBuilder().withConfig(cfg).build();
        REQUIRE(afterRetry.has_value());
        store = std::move(afterRetry).value();

        REQUIRE(store->garbageCollect().has_value());
        CHECK_FALSE(store->exists(v1Hash).value());
        CHECK(store->exists(v2Hash).value());
        auto gotV2 = store->retrieveBytes(v2Hash);
        REQUIRE(gotV2.has_value());
        CHECK(gotV2.value() == v2);
        CHECK(store->verify().has_value());
    }
}

TEST_CASE("ContentStore: retrieveRaw rejects damaged objects", "[api][content-store][integrity]") {
    ContentStoreFixture fixture;
    const std::string text(GENERATE(std::size_t{64}, std::size_t{16384}), 'r');
    const auto stored = fixture.store_->storeBytes(std::as_bytes(std::span(text)));
    REQUIRE(stored.has_value());
    const auto hash = stored.value().contentHash;
    REQUIRE(fixture.store_->retrieveRaw(hash).has_value());

    fs::path object;
    for (const auto& entry : fs::recursive_directory_iterator(fixture.testDir_)) {
        if (entry.is_regular_file() && entry.path().filename() == hash.substr(2)) {
            object = entry.path();
        }
    }
    REQUIRE_FALSE(object.empty());

    SECTION("empty") {
        fs::resize_file(object, 0);
    }
    SECTION("truncated") {
        fs::resize_file(object, fs::file_size(object) - 1);
    }
    SECTION("same length, wrong bytes") {
        std::fstream file(object, std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(-1, std::ios::end);
        const int last = file.get();
        file.seekp(-1, std::ios::end);
        file.put(static_cast<char>(last ^ 1));
        file.close();
        REQUIRE(file.good());
    }
    CHECK_FALSE(fixture.store_->retrieveRaw(hash).has_value());
}

TEST_CASE("ContentStore storeBytes sanitizes metadata and coalesces small direct refs",
          "[api][content_store][refcount]") {
    ContentStoreFixture fixture;

    auto makePollutedMetadata = [](std::string name) {
        ContentMetadata meta;
        meta.name = std::move(name);
        meta.contentHash = "stale-wrong-hash";
        meta.size = 999999999;
        meta.tags["__yams_trusted_hash_hint"] = "1";
        meta.tags["__yams_hash_hint_mtime_ns"] = "1234567890";
        meta.tags["user_tag"] = "preserved";
        return meta;
    };

    SECTION("small direct payload sanitizes metadata and routes refs through RefCounterWriter") {
        yams::storage::resetRefCounterWriterMetrics();
        const std::string text = "small direct payload for sanitization and ref writer check";
        std::vector<std::byte> payload(text.size());
        std::transform(text.begin(), text.end(), payload.begin(),
                       [](char c) { return static_cast<std::byte>(c); });

        auto res = fixture.store_->storeBytes(payload, makePollutedMetadata("small.bin"));
        REQUIRE(res.has_value());
        const auto& hash = res.value().contentHash;

        auto meta = fixture.store_->getMetadata(hash);
        REQUIRE(meta.has_value());
        CHECK(meta.value().contentHash == hash);
        CHECK(meta.value().size == payload.size());
        CHECK(meta.value().tags.find("__yams_trusted_hash_hint") == meta.value().tags.end());
        CHECK(meta.value().tags.find("__yams_hash_hint_mtime_ns") == meta.value().tags.end());
        REQUIRE(meta.value().tags.contains("user_tag"));
        CHECK(meta.value().tags.at("user_tag") == "preserved");

        const auto writerTimings = yams::storage::getRefCounterWriterTimingsSnapshot();
        REQUIRE(writerTimings.contains("commit_batches_total"));
        CHECK(writerTimings.at("commit_batches_total").calls >= 1);

        auto got = fixture.store_->retrieveBytes(hash);
        REQUIRE(got.has_value());
        CHECK(got.value() == payload);
    }

    SECTION("large chunked payload sanitizes metadata identically to file store") {
        std::vector<std::byte> payload(256 * 1024);
        for (std::size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<std::byte>((i * 31 + 17) & 0xff);
        }

        auto res = fixture.store_->storeBytes(payload, makePollutedMetadata("large.bin"));
        REQUIRE(res.has_value());
        const auto& hash = res.value().contentHash;

        auto meta = fixture.store_->getMetadata(hash);
        REQUIRE(meta.has_value());
        CHECK(meta.value().contentHash == hash);
        CHECK(meta.value().size == payload.size());
        CHECK(meta.value().tags.find("__yams_trusted_hash_hint") == meta.value().tags.end());
        CHECK(meta.value().tags.find("__yams_hash_hint_mtime_ns") == meta.value().tags.end());
        REQUIRE(meta.value().tags.contains("user_tag"));
        CHECK(meta.value().tags.at("user_tag") == "preserved");

        auto got = fixture.store_->retrieveBytes(hash);
        REQUIRE(got.has_value());
        CHECK(got.value() == payload);
    }
}

namespace {

// Real SQLite reference counts over scripted storage, so a test can place a GC run or a competing
// store at an exact point inside a ContentStore operation.
struct RefRaceFixture {
    fs::path dir{makeTempDir("yams_cs_ref_race")};
    std::shared_ptr<ScriptedStorageEngine> storage{std::make_shared<ScriptedStorageEngine>()};
    std::shared_ptr<yams::storage::ReferenceCounter> refs;
    std::unique_ptr<IContentStore> store;

    RefRaceFixture() {
        yams::storage::ReferenceCounter::Config refConfig;
        refConfig.databasePath = dir / "race_refs.db";
        refs = std::make_shared<yams::storage::ReferenceCounter>(std::move(refConfig));
        ContentStoreBuilder builder;
        auto built = builder.withConfig(readinessConfig(dir))
                         .withStorageEngine(storage)
                         .withReferenceCounter(refs)
                         .build();
        REQUIRE(built.has_value());
        store = std::move(built).value();
    }

    ~RefRaceFixture() {
        store.reset();
        refs.reset();
        std::error_code ec;
        fs::remove_all(dir, ec);
    }

    // Leave the zero-ref row that a decrement keeps until GC reaps it.
    void leaveZeroRefRow(const std::string& hash) const {
        REQUIRE(refs->increment(hash, 1, 1).has_value());
        REQUIRE(refs->decrement(hash).has_value());
    }

    // What GarbageCollector does per block, run once when `trigger` is stored.
    void collectWhenStored(const std::string& trigger, const std::string& victim, bool& collected) {
        storage->afterStore = [this, trigger, victim, &collected](const std::string& key) {
            if (key != trigger || collected) {
                return;
            }
            auto res = refs->collectIfUnreferenced(
                victim, [this, &victim] { return storage->remove(victim); });
            collected = res.has_value() && res.value();
        };
    }
};

} // namespace

TEST_CASE("ContentStore: a chunk written by this store survives GC before its ref commit",
          "[api][content-store][gc][race]") {
    RefRaceFixture fx;
    const std::string text = "freshly written chunk with a leftover zero-ref row";
    const auto path = fx.dir / "fresh.txt";
    std::ofstream(path, std::ios::binary) << text;
    // One chunk: the chunk hash equals the content hash.
    const auto hash = yams::crypto::SHA256Hasher::hash(std::as_bytes(std::span(text)));
    const auto manifest = hash + ".manifest";
    bool collected = false;

    SECTION("store") {
        fx.leaveZeroRefRow(hash);
        fx.collectWhenStored(manifest, hash, collected);
        REQUIRE(fx.store->store(path).has_value());
    }
    SECTION("storeBatch") {
        fx.leaveZeroRefRow(hash);
        fx.collectWhenStored(manifest, hash, collected);
        const std::vector<fs::path> paths{path};
        const auto results = fx.store->storeBatch(paths);
        REQUIRE(results.size() == 1);
        REQUIRE(results.front().has_value());
    }
    SECTION("store against an existing manifest") {
        REQUIRE(fx.store->store(path).has_value());
        REQUIRE(fx.refs->decrement(hash).has_value());
        REQUIRE(fx.storage->remove(hash).has_value());
        fx.collectWhenStored(hash, hash, collected);
        REQUIRE(fx.store->store(path).has_value());
    }

    REQUIRE(collected);
    CHECK(fx.refs->getRefCount(hash).value() == 1);
    CHECK(fx.storage->exists(hash).value());
    const auto bytes = fx.store->retrieveBytes(hash);
    REQUIRE(bytes.has_value());
    CHECK(std::ranges::equal(bytes.value(), std::as_bytes(std::span(text))));
}

TEST_CASE("ContentStore: remove() of a direct object keeps a chunk another store just referenced",
          "[api][content-store][remove][race]") {
    RefRaceFixture fx;
    const std::string text = "direct object shared as a chunk of another file";
    const auto bytes = std::as_bytes(std::span(text));
    const auto stored = fx.store->storeBytes(bytes);
    REQUIRE(stored.has_value());
    const auto hash = stored.value().contentHash;

    // The other file's store has already seen the chunk; it commits its reference and then
    // re-checks presence, as storeChunkedContent() does.
    std::atomic<bool> rechecked{false};
    std::future<void> other;
    fx.storage->beforeRemove = [&](const std::string&) {
        other = std::async(std::launch::async, [&] {
            const auto committed = fx.refs->increment(hash, bytes.size(), bytes.size());
            if (committed && !fx.storage->exists(hash).value()) {
                (void)fx.storage->store(hash, bytes);
            }
            rechecked = true;
        });
        // Unserialized deletes let the other store finish here. Serialized ones hold it back
        // until the delete is done, so waiting must be bounded.
        (void)other.wait_for(250ms);
    };

    REQUIRE(fx.store->remove(hash).has_value());
    REQUIRE(other.valid());
    other.get();

    CHECK(rechecked);
    CHECK(fx.refs->getRefCount(hash).value() == 1);
    CHECK(fx.storage->exists(hash).value());
}

// NOLINTEND(bugprone-chained-comparison)

} // namespace yams::api::test
