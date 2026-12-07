// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2025 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store.h>
#include <yams/app/services/prune_planner.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>

#include "../../../common/metadata_test_db.h"
#include "../../../common/metadata_test_documents.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

using namespace yams;
using namespace yams::app::services;
using namespace yams::metadata;
using yams::test::makeDocInfo;

namespace {

struct PrunePlannerFixture {
    PrunePlannerFixture() {
        dbPath = yams::test::migrated_metadata_db_template().clone("yams_prune_planner_db_");

        ConnectionPoolConfig poolConfig;
        poolConfig.minConnections = 1;
        poolConfig.maxConnections = 2;
        pool = std::make_shared<ConnectionPool>(dbPath.string(), poolConfig);
        auto poolInitRes = pool->initialize();
        REQUIRE((poolInitRes.has_value()));

        repo = std::make_shared<MetadataRepository>(
            *pool, nullptr, MetadataRepository::SchemaBootstrapMode::AssumeReady);
    }

    ~PrunePlannerFixture() {
        repo.reset();
        pool.reset();
        yams::test::remove_sqlite_artifacts(dbPath);
    }

    void insert(const DocumentInfo& doc) {
        auto result = repo->insertDocument(doc);
        REQUIRE(result);
    }

    std::filesystem::path dbPath;
    std::shared_ptr<ConnectionPool> pool;
    std::shared_ptr<MetadataRepository> repo;
};

std::vector<std::string> sortedHashes(const std::vector<PruneCandidate>& candidates) {
    std::vector<std::string> hashes;
    hashes.reserve(candidates.size());
    for (const auto& candidate : candidates) {
        hashes.push_back(candidate.hash);
    }
    std::ranges::sort(hashes);
    return hashes;
}

} // namespace

TEST_CASE_METHOD(PrunePlannerFixture, "Prune candidates include stored native build artifacts",
                 "[prune][app][services][catch2]") {
    insert(makeDocInfo("/workspace/x64/Release/tool.ilk", "build-ilk"));
    insert(makeDocInfo("/workspace/build/Debug/tool.dSYM/Contents/Resources/DWARF/tool",
                       "build-dsym"));
    insert(makeDocInfo("/workspace/src/tool.cpp", "source-cpp"));

    PruneConfig config;
    config.categories = {"build-artifacts"};
    const auto result = queryPruneCandidates(*repo, config);
    REQUIRE(result);
    const auto& candidates = result.value();

    REQUIRE(candidates.size() == 2);
    CHECK(sortedHashes(candidates) == std::vector<std::string>{"build-dsym", "build-ilk"});
    for (const auto& candidate : candidates) {
        INFO(candidate.path);
        CHECK(candidate.category == "build-object");
        CHECK(candidate.fileSize == 100);
        if (candidate.hash == "build-ilk") {
            CHECK(candidate.path.ends_with("tool.ilk"));
        } else {
            CHECK(candidate.path.ends_with("/DWARF/tool"));
        }
    }
}

TEST_CASE_METHOD(PrunePlannerFixture, "Prune candidates match dotted metadata extensions",
                 "[prune][app][services][catch2]") {
    auto log = makeDocInfo("/workspace/logs/daemon.log", "dotted-log");
    log.fileExtension = ".log";
    insert(log);

    PruneConfig config;
    config.categories = {"all"};
    const auto result = queryPruneCandidates(*repo, config);
    REQUIRE(result);
    const auto& candidates = result.value();

    REQUIRE(candidates.size() == 1);
    CHECK(candidates.front().hash == "dotted-log");
    CHECK(candidates.front().path.ends_with("daemon.log"));
    CHECK(candidates.front().category == "logs");
    CHECK(candidates.front().fileSize == 100);
}

TEST_CASE_METHOD(PrunePlannerFixture, "Prune extension filter ignores case and a leading dot",
                 "[prune][app][services][catch2]") {
    auto upper = makeDocInfo("/workspace/logs/DAEMON.LOG", "upper-log");
    upper.fileExtension = ".LOG";
    insert(upper);
    auto bare = makeDocInfo("/workspace/logs/worker.log", "bare-log");
    bare.fileExtension = "log";
    insert(bare);
    insert(makeDocInfo("/workspace/notes/readme.txt", "notes-txt"));

    for (const std::string filter : {"log", ".log", "LOG", ".Log"}) {
        INFO("extension filter: " << filter);
        PruneConfig config;
        config.extensions = {filter};
        const auto result = queryPruneCandidates(*repo, config);
        REQUIRE(result);
        CHECK(sortedHashes(result.value()) == std::vector<std::string>{"bare-log", "upper-log"});
    }
}

namespace {

class QueryFailingMetadataRepository : public MetadataRepository {
public:
    explicit QueryFailingMetadataRepository(ConnectionPool& pool)
        : MetadataRepository(pool, nullptr, SchemaBootstrapMode::AssumeReady) {}

    Result<std::vector<DocumentInfo>> queryDocuments(const DocumentQueryOptions&) override {
        return Error{ErrorCode::DatabaseError, "injected query failure"};
    }
};

} // namespace

TEST_CASE_METHOD(PrunePlannerFixture, "Prune planning reports a failed metadata query",
                 "[prune][app][services][catch2]") {
    insert(makeDocInfo("/workspace/logs/daemon.log", "unreached-log"));
    QueryFailingMetadataRepository failing(*pool);

    const auto result = queryPruneCandidates(failing, PruneConfig{});

    REQUIRE_FALSE(result);
    CHECK(result.error().code == ErrorCode::DatabaseError);
    CHECK(result.error().message.find("injected query failure") != std::string::npos);
}

namespace {

class SpyMetadataRepository : public MetadataRepository {
public:
    explicit SpyMetadataRepository(ConnectionPool& pool)
        : MetadataRepository(pool, nullptr, SchemaBootstrapMode::AssumeReady) {}

    Result<std::vector<DocumentInfo>> queryDocuments(const DocumentQueryOptions& options) override {
        lastOptions = options;
        auto res = MetadataRepository::queryDocuments(options);
        if (res) {
            lastReturnedRowCount = res.value().size();
        }
        return res;
    }

    std::optional<DocumentQueryOptions> lastOptions;
    std::size_t lastReturnedRowCount = 0;
};

class CountingPruneContentStore final : public api::IContentStore {
public:
    void put(const std::string& hash, std::vector<uint8_t> data) {
        std::vector<std::byte> bytes(data.size());
        if (!data.empty()) {
            std::memcpy(bytes.data(), data.data(), data.size());
        }
        blobs_[hash] = std::move(bytes);
    }

    Result<api::StoreResult> store(const std::filesystem::path&, const api::ContentMetadata&,
                                   api::ProgressCallback) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<api::RetrieveResult> retrieve(const std::string&, const std::filesystem::path&,
                                         api::ProgressCallback) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<api::StoreResult> storeStream(std::istream&, const api::ContentMetadata&,
                                         api::ProgressCallback) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<api::RetrieveResult> retrieveStream(const std::string&, std::ostream&,
                                               api::ProgressCallback) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<api::StoreResult> storeBytes(std::span<const std::byte>,
                                        const api::ContentMetadata&) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<std::vector<std::byte>> retrieveBytes(const std::string&) override {
        ++retrieveBytesCalls;
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<std::vector<std::byte>> retrieveBytesPrefix(const std::string& hash,
                                                       std::size_t maxBytes) override {
        ++retrieveBytesPrefixCalls;
        auto it = blobs_.find(hash);
        if (it == blobs_.end()) {
            return Error{ErrorCode::NotFound, "missing"};
        }
        const std::size_t take = std::min(maxBytes, it->second.size());
        return std::vector<std::byte>(it->second.begin(),
                                      it->second.begin() + static_cast<std::ptrdiff_t>(take));
    }
    Result<RawContent> retrieveRaw(const std::string&) override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    std::future<Result<RawContent>> retrieveRawAsync(const std::string&) override {
        std::promise<Result<RawContent>> p;
        p.set_value(Error{ErrorCode::NotImplemented, "unused"});
        return p.get_future();
    }
    Result<bool> exists(const std::string& hash) const override {
        return blobs_.find(hash) != blobs_.end();
    }
    Result<bool> remove(const std::string&) override { return false; }
    Result<api::ContentMetadata> getMetadata(const std::string&) const override {
        return Error{ErrorCode::NotImplemented, "unused"};
    }
    Result<void> updateMetadata(const std::string&, const api::ContentMetadata&) override {
        return {};
    }
    std::vector<Result<api::StoreResult>>
    storeBatch(const std::vector<std::filesystem::path>&,
               const std::vector<api::ContentMetadata>&) override {
        return {};
    }
    std::vector<Result<bool>> removeBatch(const std::vector<std::string>&) override { return {}; }
    api::ContentStoreStats getStats() const override { return {}; }
    api::HealthStatus checkHealth() const override { return {}; }
    Result<void> verify(api::ProgressCallback) override { return {}; }
    Result<void> compact(api::ProgressCallback) override { return {}; }
    Result<void> garbageCollect(api::ProgressCallback) override { return {}; }

    std::size_t retrieveBytesCalls = 0;
    std::size_t retrieveBytesPrefixCalls = 0;

private:
    std::unordered_map<std::string, std::vector<std::byte>> blobs_;
};

} // namespace

TEST_CASE_METHOD(PrunePlannerFixture,
                 "Prune pushes minSize, maxSize, modifiedBefore, and extensions into SQL query",
                 "[prune][app][services][sql][catch2]") {
    const auto nowSec =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());

    auto oldSmall = makeDocInfo("/workspace/logs/old_small.log", "old-small");
    oldSmall.fileExtension = ".LOG";
    oldSmall.fileSize = 50;
    oldSmall.modifiedTime = nowSec - std::chrono::hours(48);
    insert(oldSmall);

    auto oldMid = makeDocInfo("/workspace/logs/old_mid.log", "old-mid");
    oldMid.fileExtension = ".log";
    oldMid.fileSize = 500;
    oldMid.modifiedTime = nowSec - std::chrono::hours(48);
    insert(oldMid);

    auto oldHuge = makeDocInfo("/workspace/logs/old_huge.log", "old-huge");
    oldHuge.fileExtension = "log";
    oldHuge.fileSize = 5000;
    oldHuge.modifiedTime = nowSec - std::chrono::hours(48);
    insert(oldHuge);

    auto freshMid = makeDocInfo("/workspace/logs/fresh_mid.log", "fresh-mid");
    freshMid.fileExtension = ".log";
    freshMid.fileSize = 500;
    freshMid.modifiedTime = nowSec - std::chrono::minutes(5);
    insert(freshMid);

    auto oldMidTxt = makeDocInfo("/workspace/notes/old_mid.txt", "old-mid-txt");
    oldMidTxt.fileExtension = ".txt";
    oldMidTxt.fileSize = 500;
    oldMidTxt.modifiedTime = nowSec - std::chrono::hours(48);
    insert(oldMidTxt);

    SpyMetadataRepository spy(*pool);
    PruneConfig config;
    config.minAge = std::chrono::hours(24);
    config.minSize = 100;
    config.maxSize = 1000;
    config.extensions = {"LOG"};

    const auto result = queryPruneCandidates(spy, config);
    REQUIRE(result.has_value());
    REQUIRE(spy.lastOptions.has_value());
    CHECK(spy.lastOptions->modifiedBefore.has_value());
    CHECK(spy.lastOptions->minFileSize == 100);
    CHECK(spy.lastOptions->maxFileSize == 1000);
    CHECK(spy.lastOptions->extensionsCaseInsensitive);
    CHECK_FALSE(spy.lastOptions->extensions.empty());
    // SQLite itself filtered out the other 4 rows before hydration!
    CHECK(spy.lastReturnedRowCount == 1);
    REQUIRE(result.value().size() == 1);
    CHECK(result.value()[0].hash == "old-mid");
}

TEST_CASE_METHOD(PrunePlannerFixture,
                 "Prune skips retrieveBytesPrefix when MIME is specific or category cannot match "
                 "magic signatures",
                 "[prune][app][services][perf][catch2]") {
    auto store = std::make_shared<CountingPruneContentStore>();
    // ELF header bytes
    const std::vector<uint8_t> elfBytes = {0x7F, 'E', 'L', 'F', 0x02, 0x01, 0x01, 0x00};

    auto specificMimeText = makeDocInfo("/workspace/tools/README", "extless-text");
    specificMimeText.fileExtension = "";
    specificMimeText.mimeType = "text/plain";
    insert(specificMimeText);
    store->put("extless-text", elfBytes);

    auto specificMimeExec = makeDocInfo("/workspace/build/runner", "extless-known-exec");
    specificMimeExec.fileExtension = "";
    specificMimeExec.mimeType = "application/x-executable";
    insert(specificMimeExec);
    store->put("extless-known-exec", elfBytes);

    auto genericOctet = makeDocInfo("/workspace/tools/mystery", "extless-octet");
    genericOctet.fileExtension = "";
    genericOctet.mimeType = "application/octet-stream";
    insert(genericOctet);
    store->put("extless-octet", elfBytes);

    SECTION("requesting non-binary category 'logs' performs zero retrieveBytesPrefix calls") {
        PruneConfig config;
        config.categories = {"logs"};
        const auto result = queryPruneCandidates(*repo, config, store);
        REQUIRE(result.has_value());
        CHECK(result.value().empty());
        CHECK(store->retrieveBytesPrefixCalls == 0);
        CHECK(store->retrieveBytesCalls == 0);
    }

    SECTION("requesting 'build-artifacts' skips specific MIME files and only probes generic "
            "octet-stream") {
        PruneConfig config;
        config.categories = {"build-artifacts"};
        const auto result = queryPruneCandidates(*repo, config, store);
        REQUIRE(result.has_value());
        // Only extless-octet needed a magic-byte prefix read; extless-text (text/plain) and
        // extless-known-exec (application/x-executable) were classified without CAS I/O!
        CHECK(store->retrieveBytesPrefixCalls == 1);
        CHECK(store->retrieveBytesCalls == 0);
        CHECK(sortedHashes(result.value()) ==
              std::vector<std::string>{"extless-known-exec", "extless-octet"});
        for (const auto& c : result.value()) {
            CHECK(c.category == "build-executable");
        }
    }

    SECTION("extensionless ELF under .cache/ is probed and excluded when pruning --category "
            "cache") {
        auto cachedElf = makeDocInfo("/workspace/.cache/my_tool", "cached-elf");
        cachedElf.fileExtension = "";
        cachedElf.mimeType = "";
        insert(cachedElf);
        store->put("cached-elf", elfBytes);

        auto cachedNote = makeDocInfo("/workspace/.cache/entry.dat", "cached-dat");
        cachedNote.fileExtension = ".dat";
        cachedNote.mimeType = "application/octet-stream";
        insert(cachedNote);

        PruneConfig config;
        config.categories = {"cache"};
        const auto result = queryPruneCandidates(*repo, config, store);
        REQUIRE(result.has_value());
        // Only cached-elf needed probing (path matched cache, extensionless, empty MIME);
        // extless-octet (path=None) and extless-text (specific MIME) were skipped.
        CHECK(store->retrieveBytesPrefixCalls == 1);
        CHECK(store->retrieveBytesCalls == 0);
        // cached-elf was overridden to BuildExecutable and excluded from cache prune!
        CHECK(sortedHashes(result.value()) == std::vector<std::string>{"cached-dat"});
    }
}
