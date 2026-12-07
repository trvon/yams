// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>

#include <catch2/catch_test_macros.hpp>

#include <yams/metadata/tree_builder.h>
#include <yams/storage/storage_engine.h>

namespace fs = std::filesystem;
using namespace yams;
using namespace yams::metadata;
using namespace yams::storage;

namespace {

// Mock storage engine for testing
class MockStorageEngine : public IStorageEngine {
public:
    Result<void> store(std::string_view hash, std::span<const std::byte> data) override {
        std::vector<uint8_t> uint8Data(data.size());
        if (!data.empty()) {
            std::memcpy(uint8Data.data(), data.data(), data.size());
        }
        storage_[std::string(hash)] = std::move(uint8Data);
        return {};
    }

    Result<std::vector<std::byte>> retrieve(std::string_view hash) const override {
        auto it = storage_.find(std::string(hash));
        if (it == storage_.end()) {
            return Error{ErrorCode::NotFound, "Hash not found"};
        }
        std::vector<std::byte> byteData(it->second.size());
        if (!it->second.empty()) {
            std::memcpy(byteData.data(), it->second.data(), it->second.size());
        }
        return byteData;
    }

    Result<IStorageEngine::RawObject> retrieveRaw(std::string_view hash) const override {
        auto it = storage_.find(std::string(hash));
        if (it == storage_.end()) {
            return Error{ErrorCode::NotFound, "Hash not found"};
        }
        IStorageEngine::RawObject obj;
        obj.data.resize(it->second.size());
        if (!it->second.empty()) {
            std::memcpy(obj.data.data(), it->second.data(), it->second.size());
        }
        obj.header = std::nullopt;
        return obj;
    }

    Result<bool> exists(std::string_view hash) const noexcept override {
        return storage_.find(std::string(hash)) != storage_.end();
    }

    Result<void> remove(std::string_view hash) override {
        storage_.erase(std::string(hash));
        return {};
    }

    std::future<Result<void>> storeAsync(std::string_view hash,
                                         std::span<const std::byte> data) override {
        std::promise<Result<void>> promise;
        promise.set_value(store(hash, data));
        return promise.get_future();
    }

    std::future<Result<std::vector<std::byte>>>
    retrieveAsync(std::string_view hash) const override {
        std::promise<Result<std::vector<std::byte>>> promise;
        promise.set_value(retrieve(hash));
        return promise.get_future();
    }

    std::future<Result<IStorageEngine::RawObject>>
    retrieveRawAsync(std::string_view hash) const override {
        std::promise<Result<IStorageEngine::RawObject>> promise;
        promise.set_value(retrieveRaw(hash));
        return promise.get_future();
    }

    std::vector<Result<void>>
    storeBatch(const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) override {
        std::vector<Result<void>> results;
        results.reserve(items.size());
        for (const auto& [hash, data] : items) {
            std::span<const std::byte> span(data.data(), data.size());
            results.push_back(store(hash, span));
        }
        return results;
    }

    storage::StorageStats getStats() const noexcept override { return storage::StorageStats{}; }

    Result<std::vector<std::string>> list(std::string_view = "") const override { return {}; }

    Result<uint64_t> getStorageSize() const override {
        uint64_t total = 0;
        for (const auto& [_, data] : storage_) {
            total += data.size();
        }
        return total;
    }

    Result<uint64_t> getBlockSize(std::string_view hash) const override {
        auto it = storage_.find(std::string(hash));
        if (it == storage_.end()) {
            return Error{ErrorCode::NotFound, "Hash not found"};
        }
        return static_cast<uint64_t>(it->second.size());
    }

    void clear() { storage_.clear(); }

private:
    mutable std::unordered_map<std::string, std::vector<uint8_t>> storage_;
};

fs::path tempTestDir(const char* prefix) {
    const char* t = std::getenv("YAMS_TEST_TMPDIR");
    auto base = (t && *t) ? fs::path(t) : fs::temp_directory_path();
    std::error_code ec;
    fs::create_directories(base, ec);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    return base / (std::string(prefix) + std::to_string(ts));
}

struct TreeBuilderFixture {
    TreeBuilderFixture() {
        storage_ = std::make_shared<MockStorageEngine>();
        builder_ = std::make_unique<TreeBuilder>(storage_);
        tempDir_ = tempTestDir("yams_tree_builder_catch2_test_");
        fs::create_directories(tempDir_);
    }

    ~TreeBuilderFixture() {
        std::error_code ec;
        if (fs::exists(tempDir_)) {
            fs::remove_all(tempDir_, ec);
        }
        storage_->clear();
    }

    void createFile(const fs::path& path, const std::string& content) {
        fs::create_directories(path.parent_path());
        std::ofstream file(path);
        file << content;
    }

    std::shared_ptr<MockStorageEngine> storage_;
    std::unique_ptr<TreeBuilder> builder_;
    fs::path tempDir_;
};

} // namespace

// -----------------------------------------------------------------------------
// TreeNode Tests
// -----------------------------------------------------------------------------

TEST_CASE("TreeNode: empty node", "[unit][metadata][tree_builder]") {
    TreeNode node;
    CHECK(node.empty());
    CHECK(node.size() == 0);
}

TEST_CASE("TreeNode: add entry", "[unit][metadata][tree_builder]") {
    TreeNode node;

    TreeEntry entry1;
    entry1.name = "file1.txt";
    entry1.hash = "a" + std::string(63, '0'); // 64-char hex hash
    entry1.mode = 0100644;

    node.addEntry(entry1);
    CHECK(node.size() == 1);
    CHECK_FALSE(node.empty());
}

TEST_CASE("TreeNode: entries are sorted", "[unit][metadata][tree_builder]") {
    TreeNode node;

    TreeEntry entry1, entry2, entry3;
    entry1.name = "zebra.txt";
    entry1.hash = "a" + std::string(63, '0');
    entry2.name = "alpha.txt";
    entry2.hash = "b" + std::string(63, '0');
    entry3.name = "middle.txt";
    entry3.hash = "c" + std::string(63, '0');

    // Add in non-sorted order
    node.addEntry(entry1);
    node.addEntry(entry2);
    node.addEntry(entry3);

    // Verify sorted order
    const auto& entries = node.entries();
    REQUIRE(entries.size() == 3);
    CHECK(entries[0].name == "alpha.txt");
    CHECK(entries[1].name == "middle.txt");
    CHECK(entries[2].name == "zebra.txt");
}

TEST_CASE("TreeNode: compute hash", "[unit][metadata][tree_builder]") {
    TreeNode node;

    TreeEntry entry;
    entry.name = "test.txt";
    entry.hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    entry.mode = 0100644;

    node.addEntry(entry);

    std::string hash = node.computeHash();
    CHECK(hash.size() == 64);            // SHA-256 hex = 64 chars
    CHECK(hash != std::string(64, '0')); // Should not be all zeros
}

TEST_CASE("TreeNode: compute hash is cached", "[unit][metadata][tree_builder]") {
    TreeNode node;

    TreeEntry entry;
    entry.name = "test.txt";
    entry.hash = std::string(64, 'a');
    entry.mode = 0100644;

    node.addEntry(entry);

    std::string hash1 = node.computeHash();
    std::string hash2 = node.computeHash();

    // Should return same hash (cached)
    CHECK(hash1 == hash2);
}

TEST_CASE("TreeNode: serialize and deserialize", "[unit][metadata][tree_builder]") {
    TreeNode node;

    TreeEntry entry1, entry2;
    entry1.name = "file1.txt";
    entry1.hash = "a" + std::string(63, '0');
    entry1.mode = 0100644;
    entry1.isDirectory = false;

    entry2.name = "subdir";
    entry2.hash = "b" + std::string(63, '0');
    entry2.mode = 040000;
    entry2.isDirectory = true;

    node.addEntry(entry1);
    node.addEntry(entry2);

    // Serialize
    auto serialized = node.serialize();
    REQUIRE(serialized.size() > 0);

    // Deserialize
    auto result = TreeNode::deserialize(serialized);
    REQUIRE(result.has_value());

    const auto& deserialized = result.value();
    REQUIRE(deserialized.size() == 2);

    const auto& entries = deserialized.entries();
    CHECK(entries[0].name == "file1.txt");
    CHECK(entries[0].hash == entry1.hash);
    CHECK(entries[0].mode == entry1.mode);

    CHECK(entries[1].name == "subdir");
    CHECK(entries[1].hash == entry2.hash);
    CHECK(entries[1].mode == entry2.mode);
}

// -----------------------------------------------------------------------------
// TreeBuilder Tests
// -----------------------------------------------------------------------------

TEST_CASE("TreeBuilder: build from empty entries", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    std::vector<TreeEntry> entries;

    auto result = fix.builder_->buildFromEntries(entries);
    REQUIRE(result.has_value());

    std::string treeHash = result.value();
    CHECK(treeHash.size() == 64);

    // Verify stored in CAS
    auto exists = fix.storage_->exists(treeHash);
    REQUIRE(exists.has_value());
    CHECK(exists.value());
}

TEST_CASE("TreeBuilder: build from single entry", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    std::vector<TreeEntry> entries;

    TreeEntry entry;
    entry.name = "test.txt";
    entry.hash = std::string(64, 'a');
    entry.mode = 0100644;

    entries.push_back(entry);

    auto result = fix.builder_->buildFromEntries(entries);
    REQUIRE(result.has_value());

    std::string treeHash = result.value();
    CHECK(treeHash.size() == 64);

    // Retrieve and verify
    auto treeResult = fix.builder_->getTree(treeHash);
    REQUIRE(treeResult.has_value());

    const auto& tree = treeResult.value();
    CHECK(tree.size() == 1);
    CHECK(tree.entries()[0].name == "test.txt");
}

TEST_CASE("TreeBuilder: build from empty directory", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result.has_value());

    std::string treeHash = result.value();
    CHECK(treeHash.size() == 64);
}

TEST_CASE("TreeBuilder: build from directory with single file", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "test.txt", "hello world");

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result.has_value());

    std::string treeHash = result.value();

    // Retrieve tree
    auto treeResult = fix.builder_->getTree(treeHash);
    REQUIRE(treeResult.has_value());

    const auto& tree = treeResult.value();
    CHECK(tree.size() == 1);
    CHECK(tree.entries()[0].name == "test.txt");
    CHECK_FALSE(tree.entries()[0].isDirectory);
}

TEST_CASE("TreeBuilder: build from directory with multiple files",
          "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "file1.txt", "content1");
    fix.createFile(fix.tempDir_ / "file2.txt", "content2");
    fix.createFile(fix.tempDir_ / "file3.txt", "content3");

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result.has_value());

    std::string treeHash = result.value();

    // Retrieve tree
    auto treeResult = fix.builder_->getTree(treeHash);
    REQUIRE(treeResult.has_value());

    const auto& tree = treeResult.value();
    CHECK(tree.size() == 3);

    // Entries should be sorted
    CHECK(tree.entries()[0].name == "file1.txt");
    CHECK(tree.entries()[1].name == "file2.txt");
    CHECK(tree.entries()[2].name == "file3.txt");
}

TEST_CASE("TreeBuilder: build from directory with subdirectories",
          "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "root.txt", "root");
    fix.createFile(fix.tempDir_ / "subdir1" / "file1.txt", "content1");
    fix.createFile(fix.tempDir_ / "subdir2" / "file2.txt", "content2");
    fix.createFile(fix.tempDir_ / "subdir1" / "nested" / "deep.txt", "deep");

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result.has_value());

    std::string rootTreeHash = result.value();

    // Retrieve root tree
    auto rootTreeResult = fix.builder_->getTree(rootTreeHash);
    REQUIRE(rootTreeResult.has_value());

    const auto& rootTree = rootTreeResult.value();
    CHECK(rootTree.size() == 3); // root.txt, subdir1, subdir2

    // Find subdir1 entry
    const TreeEntry* subdir1Entry = nullptr;
    for (const auto& entry : rootTree.entries()) {
        if (entry.name == "subdir1") {
            subdir1Entry = &entry;
            break;
        }
    }
    REQUIRE(subdir1Entry != nullptr);
    CHECK(subdir1Entry->isDirectory);

    // Retrieve subdir1 tree
    auto subdir1TreeResult = fix.builder_->getTree(subdir1Entry->hash);
    REQUIRE(subdir1TreeResult.has_value());

    const auto& subdir1Tree = subdir1TreeResult.value();
    CHECK(subdir1Tree.size() == 2); // file1.txt, nested
}

TEST_CASE("TreeBuilder: build with exclude patterns", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "include.txt", "include");
    fix.createFile(fix.tempDir_ / "exclude.log", "exclude");
    fix.createFile(fix.tempDir_ / ".git" / "config", "git");

    std::vector<std::string> excludePatterns = {".git", ".log"};

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string(), excludePatterns);
    REQUIRE(result.has_value());

    std::string treeHash = result.value();

    // Retrieve tree
    auto treeResult = fix.builder_->getTree(treeHash);
    REQUIRE(treeResult.has_value());

    const auto& tree = treeResult.value();

    // Should only have files not matching exclude patterns
    bool hasExcludeLog = false;
    bool hasGitDir = false;
    for (const auto& entry : tree.entries()) {
        if (entry.name == "exclude.log")
            hasExcludeLog = true;
        if (entry.name == ".git")
            hasGitDir = true;
    }

    CHECK_FALSE(hasExcludeLog);
    CHECK_FALSE(hasGitDir);
}

TEST_CASE("TreeBuilder: build with glob exclusions", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fs::create_directories(fix.tempDir_ / "build" / "tmp");
    fs::create_directories(fix.tempDir_ / "src");
    fs::create_directories(fix.tempDir_ / "dist");
    fix.createFile(fix.tempDir_ / "build" / "tmp" / "a.o", "obj");
    fix.createFile(fix.tempDir_ / "src" / "foo.tmp", "tmp");
    fix.createFile(fix.tempDir_ / "src" / "foo.txt", "ok");
    fix.createFile(fix.tempDir_ / "dist" / "keep.txt", "ok");

    std::vector<std::string> excludePatterns = {"build/*", "**/*.tmp"};

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string(), excludePatterns);
    REQUIRE(result.has_value());

    const auto rootTreeHash = result.value();
    auto rootTree = fix.builder_->getTree(rootTreeHash);
    REQUIRE(rootTree.has_value());

    // Collect names in root tree for quick checks
    std::vector<std::string> names;
    for (const auto& e : rootTree.value().entries())
        names.push_back(e.name);

    // Excluded directory 'build' should not appear
    CHECK(std::find(names.begin(), names.end(), "build") == names.end());

    // 'src' directory exists and should not contain foo.tmp
    const TreeEntry* srcEntry = nullptr;
    for (const auto& e : rootTree.value().entries())
        if (e.name == "src")
            srcEntry = &e;
    REQUIRE(srcEntry != nullptr);
    auto srcTree = fix.builder_->getTree(srcEntry->hash);
    REQUIRE(srcTree.has_value());
    bool hasTmp = false, hasTxt = false;
    for (const auto& e : srcTree.value().entries()) {
        if (e.name == "foo.tmp")
            hasTmp = true;
        if (e.name == "foo.txt")
            hasTxt = true;
    }
    CHECK_FALSE(hasTmp);
    CHECK(hasTxt);
}

TEST_CASE("TreeBuilder: build with deduplication", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "file1.txt", "same content");
    fix.createFile(fix.tempDir_ / "file2.txt", "same content");

    auto result = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result.has_value());

    std::string treeHash = result.value();

    // Retrieve tree
    auto treeResult = fix.builder_->getTree(treeHash);
    REQUIRE(treeResult.has_value());

    const auto& tree = treeResult.value();
    CHECK(tree.size() == 2);

    // Both files should have same hash (deduplicated)
    CHECK(tree.entries()[0].hash == tree.entries()[1].hash);
}

TEST_CASE("TreeBuilder: build from nonexistent directory fails", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;

    auto result = fix.builder_->buildFromDirectory("/nonexistent/path");
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().code == ErrorCode::NotFound);
}

TEST_CASE("TreeBuilder: build from file (not directory) fails", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "file.txt", "content");

    auto result = fix.builder_->buildFromDirectory((fix.tempDir_ / "file.txt").string());
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().code == ErrorCode::InvalidArgument);
}

TEST_CASE("TreeBuilder: hasTree for existing tree", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    std::vector<TreeEntry> entries;
    TreeEntry entry;
    entry.name = "test.txt";
    entry.hash = std::string(64, 'a');
    entry.mode = 0100644;
    entries.push_back(entry);

    auto buildResult = fix.builder_->buildFromEntries(entries);
    REQUIRE(buildResult.has_value());

    std::string treeHash = buildResult.value();

    auto hasResult = fix.builder_->hasTree(treeHash);
    REQUIRE(hasResult.has_value());
    CHECK(hasResult.value());
}

TEST_CASE("TreeBuilder: hasTree for nonexistent tree", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    std::string fakeHash = std::string(64, 'f');

    auto hasResult = fix.builder_->hasTree(fakeHash);
    REQUIRE(hasResult.has_value());
    CHECK_FALSE(hasResult.value());
}

TEST_CASE("TreeBuilder: getTree for nonexistent tree fails", "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    std::string fakeHash = std::string(64, 'f');

    auto result = fix.builder_->getTree(fakeHash);
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().code == ErrorCode::NotFound);
}

TEST_CASE("TreeBuilder: snapshot root stability — same dir produces same root hash",
          "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;
    fix.createFile(fix.tempDir_ / "a.txt", "stable content");
    fix.createFile(fix.tempDir_ / "b" / "c.txt", "nested");

    auto result1 = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result1.has_value());

    auto result2 = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(result2.has_value());

    CHECK(result1.value() == result2.value());

    auto tree1 = fix.builder_->getTree(result1.value());
    auto tree2 = fix.builder_->getTree(result2.value());
    REQUIRE(tree1.has_value());
    REQUIRE(tree2.has_value());
    CHECK(tree1.value().size() == tree2.value().size());
}

TEST_CASE("TreeNode: hex LUT round-trip across all byte values and malformed input rejection",
          "[unit][metadata][tree_builder]") {
    // 8 entries covering all 256 byte values 0x00..0xFF, mixing uppercase and lowercase hex.
    TreeNode node;
    std::vector<std::string> expectedLowerHashes;
    for (int group = 0; group < 8; ++group) {
        std::string hex;
        std::string lowerHex;
        hex.reserve(64);
        lowerHex.reserve(64);
        static constexpr char kLower[] = "0123456789abcdef";
        static constexpr char kUpper[] = "0123456789ABCDEF";
        for (int j = 0; j < 32; ++j) {
            const uint8_t b = static_cast<uint8_t>(group * 32 + j);
            const char* lut = ((group + j) % 2 == 0) ? kUpper : kLower;
            hex.push_back(lut[b >> 4]);
            hex.push_back(lut[b & 0x0F]);
            lowerHex.push_back(kLower[b >> 4]);
            lowerHex.push_back(kLower[b & 0x0F]);
        }
        TreeEntry entry;
        entry.mode = 0100644;
        entry.name = "byte_group_" + std::to_string(group) + ".bin";
        entry.hash = hex;
        entry.isDirectory = false;
        node.addEntry(entry);
        expectedLowerHashes.push_back(lowerHex);
    }

    auto serialized = node.serialize();
    REQUIRE_FALSE(serialized.empty());

    // Round-trip via std::span<const uint8_t>
    auto decUint8 = TreeNode::deserialize(std::span<const uint8_t>(serialized));
    REQUIRE(decUint8.has_value());
    REQUIRE(decUint8.value().size() == 8);
    for (size_t i = 0; i < 8; ++i) {
        CHECK(decUint8.value().entries()[i].hash == expectedLowerHashes[i]);
    }

    // Round-trip via zero-copy std::span<const std::byte>
    std::span<const std::byte> byteSpan(reinterpret_cast<const std::byte*>(serialized.data()),
                                        serialized.size());
    auto decByte = TreeNode::deserialize(byteSpan);
    REQUIRE(decByte.has_value());
    REQUIRE(decByte.value().size() == 8);
    CHECK(decByte.value().computeHash() == node.computeHash());

    SECTION("malformed hex hashes are rejected without corrupting sibling valid entries") {
        TreeNode mixed;
        TreeEntry valid{0100644, "good.txt", std::string(64, 'a'), false, 1};
        TreeEntry badChar{0100644, "bad_char.txt", "zz" + std::string(62, 'a'), false, 1};
        TreeEntry badSlash{0100644, "bad_slash.txt", "//" + std::string(62, '0'), false, 1};
        TreeEntry badLen{0100644, "bad_len.txt", "abcd", false, 1};
        mixed.addEntry(valid);
        mixed.addEntry(badChar);
        mixed.addEntry(badSlash);
        mixed.addEntry(badLen);

        auto bytes = mixed.serialize();
        auto parsed = TreeNode::deserialize(bytes);
        REQUIRE(parsed.has_value());
        REQUIRE(parsed.value().size() == 1);
        CHECK(parsed.value().entries()[0].name == "good.txt");
        CHECK(parsed.value().entries()[0].hash == valid.hash);
    }

    SECTION("deserialize rejects malformed mode without throwing") {
        const std::string badMode = "notanumber file.txt";
        std::vector<uint8_t> buf(badMode.begin(), badMode.end());
        buf.push_back(0);
        buf.resize(buf.size() + 32, 0xAB);
        auto parsed = TreeNode::deserialize(buf);
        REQUIRE_FALSE(parsed.has_value());
        CHECK(parsed.error().code == ErrorCode::InvalidArgument);
    }
}

TEST_CASE("TreeBuilder: storeTree hash matches TreeNode::computeHash and buffered file read "
          "handles empty and >64 KiB files",
          "[unit][metadata][tree_builder]") {
    TreeBuilderFixture fix;

    // Verify storeTree (via buildFromEntries) produces exact same hash as TreeNode::computeHash()
    std::vector<TreeEntry> entries = {
        TreeEntry{0100644, "b.txt", std::string(64, 'b'), false, 12},
        TreeEntry{0100644, "a.txt", std::string(64, 'a'), false, 34},
    };
    TreeNode expectedNode(entries);
    const std::string expectedHash = expectedNode.computeHash();

    auto storedHashRes = fix.builder_->buildFromEntries(entries);
    REQUIRE(storedHashRes.has_value());
    CHECK(storedHashRes.value() == expectedHash);

    // Verify buffered read handles empty file and >64 KiB file identically across repeated builds
    fix.createFile(fix.tempDir_ / "empty.txt", "");
    std::string bigPayload(100 * 1024, '\0');
    for (size_t i = 0; i < bigPayload.size(); ++i) {
        bigPayload[i] = static_cast<char>('a' + (i % 26));
    }
    fix.createFile(fix.tempDir_ / "big.txt", bigPayload);

    auto dirHash = fix.builder_->buildFromDirectory(fix.tempDir_.string());
    REQUIRE(dirHash.has_value());
    auto rootTree = fix.builder_->getTree(dirHash.value());
    REQUIRE(rootTree.has_value());
    REQUIRE(rootTree.value().size() == 2);
    CHECK(rootTree.value().entries()[0].name == "big.txt");
    CHECK(rootTree.value().entries()[1].name == "empty.txt");
    // SHA-256 of empty content
    CHECK(rootTree.value().entries()[1].hash ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
}
