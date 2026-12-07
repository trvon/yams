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

TEST_CASE_METHOD(PrunePlannerFixture,
                 "updateDocument syncs document_path_heads modified_time and path rename for prune",
                 "[prune][app][services][metadata][catch2]") {
    const auto nowSec = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());

    auto doc = makeDocInfo("/workspace/logs/aged_via_update.log", "aged-update-hash");
    doc.fileExtension = ".log";
    doc.fileSize = 4096;
    doc.modifiedTime = nowSec;
    auto inserted = repo->insertDocument(doc);
    REQUIRE(inserted.has_value());
    doc.id = inserted.value();
    const std::vector<std::pair<std::string, MetadataValue>> headMetadata = {
        {"tag:ci-prune", MetadataValue("ci-prune")},
    };
    REQUIRE(repo->recordDocumentPath(doc, doc.id, headMetadata).has_value());
    auto initialHeadRev = repo->getPathHeadRevision("/workspace/logs/aged_via_update.log");
    REQUIRE(initialHeadRev.has_value());
    REQUIRE(initialHeadRev.value().has_value());

    // Initially fresh: must not match olderThan=1d.
    PruneConfig ageConfig;
    ageConfig.extensions = {"log"};
    ageConfig.minAge = std::chrono::hours(24);
    auto beforeUpdate = queryPruneCandidates(*repo, ageConfig);
    REQUIRE(beforeUpdate.has_value());
    CHECK(beforeUpdate.value().empty());

    // Backdate modifiedTime via updateDocument(): document_path_heads must stay in sync so
    // usePathLocations=true prune queries see the updated timestamp.
    doc.modifiedTime = nowSec - std::chrono::hours(48);
    REQUIRE(repo->updateDocument(doc).has_value());

    auto afterUpdate = queryPruneCandidates(*repo, ageConfig);
    REQUIRE(afterUpdate.has_value());
    REQUIRE(afterUpdate.value().size() == 1);
    CHECK(afterUpdate.value()[0].hash == "aged-update-hash");
    CHECK(afterUpdate.value()[0].path == "/workspace/logs/aged_via_update.log");

    // Path rename via updateDocument() must also move the active document_path_heads entry.
    doc.filePath = "/workspace/logs/renamed_aged.log";
    doc.fileName = "renamed_aged.log";
    REQUIRE(repo->updateDocument(doc).has_value());

    auto afterRename = queryPruneCandidates(*repo, ageConfig);
    REQUIRE(afterRename.has_value());
    REQUIRE(afterRename.value().size() == 1);
    CHECK(afterRename.value()[0].hash == "aged-update-hash");
    CHECK(afterRename.value()[0].path == "/workspace/logs/renamed_aged.log");

    // Verify metadata_json survived the path-head move and old path no longer resolves.
    DocumentQueryOptions renamedTagQuery;
    renamedTagQuery.usePathLocations = true;
    renamedTagQuery.tags = {"ci-prune"};
    auto taggedDocs = repo->queryDocuments(renamedTagQuery);
    REQUIRE(taggedDocs.has_value());
    REQUIRE(taggedDocs.value().size() == 1);
    CHECK(taggedDocs.value()[0].filePath == "/workspace/logs/renamed_aged.log");

    DocumentQueryOptions oldPathQuery;
    oldPathQuery.usePathLocations = true;
    oldPathQuery.exactPath = "/workspace/logs/aged_via_update.log";
    auto oldPathDocs = repo->queryDocuments(oldPathQuery);
    REQUIRE(oldPathDocs.has_value());
    CHECK(oldPathDocs.value().empty());

    auto oldLookup = repo->findDocumentByExactPath("/workspace/logs/aged_via_update.log");
    REQUIRE(oldLookup.has_value());
    CHECK_FALSE(oldLookup.value().has_value());

    auto newHeadRev = repo->getPathHeadRevision("/workspace/logs/renamed_aged.log");
    REQUIRE(newHeadRev.has_value());
    REQUIRE(newHeadRev.value().has_value());
    CHECK(newHeadRev.value().value() == 1);

    auto newMeta = repo->getDocumentPathMetadata("/workspace/logs/renamed_aged.log", doc.id);
    REQUIRE(newMeta.has_value());
    REQUIRE(newMeta.value().has_value());
    CHECK(newMeta.value()->at("series_key").asString() == "/workspace/logs/renamed_aged.log");
    CHECK(newMeta.value()->at("version").asString() == "1");
    CHECK(newMeta.value()->at("is_latest").asString() == "1");
}

TEST_CASE_METHOD(
    PrunePlannerFixture,
    "updateDocument path-head edge cases: unnormalized, multi-version, aliases, retired target, "
    "empty path",
    "[prune][app][services][metadata][catch2]") {
    const auto nowSec = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    const auto agedSec = nowSec - std::chrono::hours(48);

    SECTION("Unnormalized path update and rename never produce duplicate rows") {
        auto doc = makeDocInfo("/workspace/logs/norm_test.log", "norm-hash");
        doc.fileExtension = ".log";
        doc.modifiedTime = nowSec;
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted.has_value());
        doc.id = inserted.value();
        REQUIRE(repo->recordDocumentPath(doc, doc.id, {}).has_value());

        // Same-path update with redundant slashes and '..' segment.
        doc.filePath = "/workspace/logs/../logs//norm_test.log";
        doc.modifiedTime = agedSec;
        REQUIRE(repo->updateDocument(doc).has_value());

        PruneConfig cfg;
        cfg.extensions = {"log"};
        cfg.minAge = std::chrono::hours(24);
        auto res = queryPruneCandidates(*repo, cfg);
        REQUIRE(res.has_value());
        REQUIRE(res.value().size() == 1);
        CHECK(res.value()[0].path == "/workspace/logs/norm_test.log");

        // Unnormalized rename must keep main.documents and document_path_heads aligned.
        doc.filePath = "/workspace/logs/../logs//norm_renamed.log";
        doc.fileName = "norm_renamed.log";
        REQUIRE(repo->updateDocument(doc).has_value());

        auto renamedRes = queryPruneCandidates(*repo, cfg);
        REQUIRE(renamedRes.has_value());
        REQUIRE(renamedRes.value().size() == 1);
        CHECK(renamedRes.value()[0].path == "/workspace/logs/norm_renamed.log");
    }

    SECTION("Renaming latest version of a multi-version path does not resurrect v1") {
        auto v1 = makeDocInfo("/workspace/logs/versioned.log", "ver-hash-1");
        v1.fileExtension = ".log";
        v1.modifiedTime = agedSec;
        auto v1Id = repo->insertDocument(v1);
        REQUIRE(v1Id.has_value());
        v1.id = v1Id.value();
        REQUIRE(repo->recordDocumentPath(v1, v1.id, {}).has_value());

        auto v2 = makeDocInfo("/workspace/logs/versioned.log", "ver-hash-2");
        v2.fileExtension = ".log";
        v2.modifiedTime = agedSec;
        auto v2Id = repo->insertDocument(v2);
        REQUIRE(v2Id.has_value());
        v2.id = v2Id.value();
        REQUIRE(repo->recordDocumentPath(v2, v2.id, {}).has_value());

        v2.filePath = "/workspace/logs/versioned_moved.log";
        v2.fileName = "versioned_moved.log";
        REQUIRE(repo->updateDocument(v2).has_value());

        // Old path must remain retired (must not fall back to v1 via branch2).
        auto oldExact = repo->findDocumentByExactPath("/workspace/logs/versioned.log");
        REQUIRE(oldExact.has_value());
        CHECK_FALSE(oldExact.value().has_value());

        DocumentQueryOptions oldQuery;
        oldQuery.usePathLocations = true;
        oldQuery.exactPath = "/workspace/logs/versioned.log";
        auto oldDocs = repo->queryDocuments(oldQuery);
        REQUIRE(oldDocs.has_value());
        CHECK(oldDocs.value().empty());

        auto newExact = repo->findDocumentByExactPath("/workspace/logs/versioned_moved.log");
        REQUIRE(newExact.has_value());
        REQUIRE(newExact.value().has_value());
        CHECK(newExact.value()->sha256Hash == "ver-hash-2");
    }

    SECTION("Multi-alias document keeps sibling alias untouched on update and rename") {
        auto doc = makeDocInfo("/workspace/logs/alias_a.log", "shared-alias-hash");
        doc.fileExtension = ".log";
        doc.modifiedTime = nowSec;
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted.has_value());
        doc.id = inserted.value();
        REQUIRE(repo->recordDocumentPath(doc, doc.id, {{"tag:alias", MetadataValue("alias")}})
                    .has_value());

        auto aliasB = makeDocInfo("/workspace/logs/alias_b.log", "shared-alias-hash");
        aliasB.fileExtension = ".log";
        aliasB.modifiedTime = nowSec;
        REQUIRE(
            repo->recordDocumentPath(aliasB, doc.id, {{"tag:sibling", MetadataValue("sibling")}})
                .has_value());

        // Backdate and rename canonical path alias_a -> alias_a2.
        doc.modifiedTime = agedSec;
        REQUIRE(repo->updateDocument(doc).has_value());

        auto siblingAfterUpdate = repo->findDocumentByExactPath("/workspace/logs/alias_b.log");
        REQUIRE(siblingAfterUpdate.has_value());
        REQUIRE(siblingAfterUpdate.value().has_value());
        CHECK(siblingAfterUpdate.value()->modifiedTime == nowSec);

        doc.filePath = "/workspace/logs/alias_a2.log";
        doc.fileName = "alias_a2.log";
        REQUIRE(repo->updateDocument(doc).has_value());

        auto siblingAfterRename = repo->findDocumentByExactPath("/workspace/logs/alias_b.log");
        REQUIRE(siblingAfterRename.has_value());
        REQUIRE(siblingAfterRename.value().has_value());
        CHECK(siblingAfterRename.value()->modifiedTime == nowSec);
        auto siblingMeta = repo->getDocumentPathMetadata("/workspace/logs/alias_b.log", doc.id);
        REQUIRE(siblingMeta.has_value());
        REQUIRE(siblingMeta.value().has_value());
        CHECK(siblingMeta.value()->at("tag:sibling").asString() == "sibling");
    }

    SECTION("Rename onto a retired target bumps revision and keeps metadata version in sync") {
        auto prior = makeDocInfo("/workspace/logs/retired_target.log", "retired-target-hash");
        prior.fileExtension = ".log";
        prior.modifiedTime = nowSec;
        auto priorId = repo->insertDocument(prior);
        REQUIRE(priorId.has_value());
        prior.id = priorId.value();
        REQUIRE(repo->recordDocumentPath(prior, prior.id, {}).has_value());
        REQUIRE(repo->retireDocumentPath("/workspace/logs/retired_target.log").has_value());

        auto mover = makeDocInfo("/workspace/logs/mover.log", "mover-hash");
        mover.fileExtension = ".log";
        mover.modifiedTime = agedSec;
        auto moverId = repo->insertDocument(mover);
        REQUIRE(moverId.has_value());
        mover.id = moverId.value();
        REQUIRE(repo->recordDocumentPath(mover, mover.id, {{"tag:moved", MetadataValue("moved")}})
                    .has_value());

        mover.filePath = "/workspace/logs/retired_target.log";
        mover.fileName = "retired_target.log";
        REQUIRE(repo->updateDocument(mover).has_value());

        auto rev = repo->getPathHeadRevision("/workspace/logs/retired_target.log");
        REQUIRE(rev.has_value());
        REQUIRE(rev.value().has_value());
        CHECK(rev.value().value() == 2);

        auto meta = repo->getDocumentPathMetadata("/workspace/logs/retired_target.log", mover.id);
        REQUIRE(meta.has_value());
        REQUIRE(meta.value().has_value());
        CHECK(meta.value()->at("version").asString() == "2");
        CHECK(meta.value()->at("series_key").asString() == "/workspace/logs/retired_target.log");
        CHECK(meta.value()->at("is_latest").asString() == "1");
        CHECK(meta.value()->at("tag:moved").asString() == "moved");
    }

    SECTION("Clearing filePath via updateDocument does not insert an empty path head") {
        auto doc = makeDocInfo("/workspace/logs/clear_me.log", "clear-path-hash");
        doc.fileExtension = ".log";
        doc.modifiedTime = agedSec;
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted.has_value());
        doc.id = inserted.value();
        REQUIRE(repo->recordDocumentPath(doc, doc.id, {}).has_value());

        doc.filePath.clear();
        doc.fileName.clear();
        REQUIRE(repo->updateDocument(doc).has_value());

        auto oldExact = repo->findDocumentByExactPath("/workspace/logs/clear_me.log");
        REQUIRE(oldExact.has_value());
        CHECK_FALSE(oldExact.value().has_value());

        auto checkEmptyHeads = pool->withConnection([](Database& db) -> Result<int64_t> {
            auto stmt = db.prepare("SELECT COUNT(*) FROM document_path_heads WHERE file_path = ''");
            if (!stmt) {
                return stmt.error();
            }
            auto stepped = stmt.value().step();
            if (!stepped) {
                return stepped.error();
            }
            return stepped.value() ? stmt.value().getInt64(0) : int64_t{0};
        });
        REQUIRE(checkEmptyHeads.has_value());
        CHECK(checkEmptyHeads.value() == 0);
    }

    SECTION("Legacy row rename tombstones old path and activates tombstoned destination") {
        // Retired destination tombstone.
        auto deadDest = makeDocInfo("/workspace/logs/legacy_dest.log", "dead-dest-hash");
        deadDest.fileExtension = ".log";
        auto deadDestId = repo->insertDocument(deadDest);
        REQUIRE(deadDestId.has_value());
        deadDest.id = deadDestId.value();
        REQUIRE(repo->recordDocumentPath(deadDest, deadDest.id, {}).has_value());
        REQUIRE(repo->retireDocumentPath("/workspace/logs/legacy_dest.log").has_value());

        // Two legacy rows (no document_path_heads row) at the same old path.
        auto legacyV1 = makeDocInfo("/workspace/logs/legacy_src.log", "legacy-v1-hash");
        legacyV1.fileExtension = ".log";
        legacyV1.modifiedTime = agedSec;
        REQUIRE(repo->insertDocument(legacyV1).has_value());

        auto legacyV2 = makeDocInfo("/workspace/logs/legacy_src.log", "legacy-v2-hash");
        legacyV2.fileExtension = ".log";
        legacyV2.modifiedTime = agedSec;
        auto legacyV2Id = repo->insertDocument(legacyV2);
        REQUIRE(legacyV2Id.has_value());
        legacyV2.id = legacyV2Id.value();
        REQUIRE(repo->setMetadata(legacyV2.id, "tag:legacy-tag", MetadataValue("legacy-tag"))
                    .has_value());

        // Rename legacyV2 onto the tombstoned destination.
        legacyV2.filePath = "/workspace/logs/legacy_dest.log";
        legacyV2.fileName = "legacy_dest.log";
        REQUIRE(repo->updateDocument(legacyV2).has_value());

        // Old path must be tombstoned (must not expose legacyV1).
        auto oldExact = repo->findDocumentByExactPath("/workspace/logs/legacy_src.log");
        REQUIRE(oldExact.has_value());
        CHECK_FALSE(oldExact.value().has_value());

        // Destination must be visible (not hidden by prior tombstone) with seeded metadata.
        auto destExact = repo->findDocumentByExactPath("/workspace/logs/legacy_dest.log");
        REQUIRE(destExact.has_value());
        REQUIRE(destExact.value().has_value());
        CHECK(destExact.value()->sha256Hash == "legacy-v2-hash");

        auto destMeta =
            repo->getDocumentPathMetadata("/workspace/logs/legacy_dest.log", legacyV2.id);
        REQUIRE(destMeta.has_value());
        REQUIRE(destMeta.value().has_value());
        CHECK(destMeta.value()->at("tag:legacy-tag").asString() == "legacy-tag");
        CHECK(destMeta.value()->at("version").asString() == "2");
        CHECK(destMeta.value()->at("series_key").asString() == "/workspace/logs/legacy_dest.log");
        CHECK(destMeta.value()->at("is_latest").asString() == "1");
    }

    SECTION("Renaming a superseded doc does not retire another document's active head") {
        auto v1 = makeDocInfo("/workspace/logs/shared_owner.log", "owner-v1-hash");
        v1.fileExtension = ".log";
        v1.modifiedTime = agedSec;
        auto v1Id = repo->insertDocument(v1);
        REQUIRE(v1Id.has_value());
        v1.id = v1Id.value();
        REQUIRE(repo->recordDocumentPath(v1, v1.id, {}).has_value());

        auto v2 = makeDocInfo("/workspace/logs/shared_owner.log", "owner-v2-hash");
        v2.fileExtension = ".log";
        v2.modifiedTime = nowSec;
        auto v2Id = repo->insertDocument(v2);
        REQUIRE(v2Id.has_value());
        v2.id = v2Id.value();
        REQUIRE(repo->recordDocumentPath(v2, v2.id, {}).has_value());

        // Rename superseded v1 elsewhere; v2 must remain the active head at shared_owner.log.
        v1.filePath = "/workspace/logs/archived_v1.log";
        v1.fileName = "archived_v1.log";
        REQUIRE(repo->updateDocument(v1).has_value());

        auto activeOwner = repo->findDocumentByExactPath("/workspace/logs/shared_owner.log");
        REQUIRE(activeOwner.has_value());
        REQUIRE(activeOwner.value().has_value());
        CHECK(activeOwner.value()->sha256Hash == "owner-v2-hash");

        auto archived = repo->findDocumentByExactPath("/workspace/logs/archived_v1.log");
        REQUIRE(archived.has_value());
        REQUIRE(archived.value().has_value());
        CHECK(archived.value()->sha256Hash == "owner-v1-hash");
    }

    SECTION("URI filePath keeps scheme double-slash intact across updateDocument") {
        DocumentInfo urlDoc;
        urlDoc.filePath = "https://example.org/docs/report.pdf?dl=1";
        urlDoc.fileName = "https://example.org/docs/report.pdf?dl=1";
        urlDoc.sha256Hash = "url-scheme-preserve-hash";
        urlDoc.mimeType = "application/pdf";
        urlDoc.modifiedTime = nowSec;
        auto urlId = repo->insertDocument(urlDoc);
        REQUIRE(urlId.has_value());
        urlDoc.id = urlId.value();
        REQUIRE(repo->recordDocumentPath(urlDoc, urlDoc.id, {}).has_value());

        urlDoc.fileName = "report.pdf";
        urlDoc.fileExtension = ".pdf";
        REQUIRE(repo->updateDocument(urlDoc).has_value());

        auto fetched = repo->getDocument(urlDoc.id);
        REQUIRE(fetched.has_value());
        REQUIRE(fetched.value().has_value());
        CHECK(fetched.value()->filePath == "https://example.org/docs/report.pdf?dl=1");
        CHECK(fetched.value()->fileName == "report.pdf");
    }
}
