// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <spdlog/spdlog.h>
#include <catch2/catch_test_macros.hpp>

#include "../../common/metadata_test_db.h"

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/storage/corpus_stats.h>

using namespace yams;
using namespace yams::metadata;

namespace {
std::filesystem::path tempDbPath(const char* prefix) {
    static const bool kSuppressInfoLogs = [] {
        spdlog::set_level(spdlog::level::warn);
        return true;
    }();
    (void)kSuppressInfoLogs;
    return yams::test::migrated_metadata_db_template().clone(prefix);
}

DocumentInfo makeDocumentWithPath(const std::string& path, const std::string& hash) {
    DocumentInfo info;
    info.filePath = path;
    info.fileName = std::filesystem::path(path).filename().string();
    info.fileExtension = std::filesystem::path(path).extension().string();
    info.fileSize = 1234;
    info.sha256Hash = hash;
    info.mimeType = "text/plain";
    info.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    info.modifiedTime = info.createdTime;
    info.indexedTime = info.createdTime;
    populatePathDerivedFields(info);
    info.contentExtracted = true;
    info.extractionStatus = ExtractionStatus::Success;
    return info;
}

struct MetadataRepositoryFixture {
    MetadataRepositoryFixture() {
        dbPath = tempDbPath("metadata_repo_tag_stats_");

        ConnectionPoolConfig config;
        config.minConnections = 1;
        config.maxConnections = 2;

        pool = std::make_unique<ConnectionPool>(dbPath.string(), config);
        REQUIRE(pool->initialize().has_value());
        repository = std::make_unique<MetadataRepository>(
            *pool, nullptr, MetadataRepository::SchemaBootstrapMode::AssumeReady);
    }

    ~MetadataRepositoryFixture() {
        repository.reset();
        pool->shutdown();
        pool.reset();
        yams::test::remove_sqlite_artifacts(dbPath);
    }

    Result<void> installMetadataInsertAbortTrigger(const std::string& triggerName) {
        return pool->withConnection([&](Database& db) -> Result<void> {
            return db.execute("CREATE TRIGGER " + triggerName +
                              " BEFORE INSERT ON metadata "
                              "BEGIN "
                              "SELECT RAISE(ABORT, 'injected metadata insert failure'); "
                              "END");
        });
    }

    Result<void> installDocumentDeleteAbortTrigger(int64_t documentId,
                                                   const std::string& triggerName) {
        return pool->withConnection([&](Database& db) -> Result<void> {
            return db.execute("CREATE TRIGGER " + triggerName +
                              " BEFORE DELETE ON documents "
                              "WHEN OLD.id = " +
                              std::to_string(documentId) +
                              " BEGIN "
                              "SELECT RAISE(ABORT, 'injected document delete failure'); "
                              "END");
        });
    }

    std::filesystem::path dbPath;
    std::unique_ptr<ConnectionPool> pool;
    std::unique_ptr<MetadataRepository> repository;
};
} // namespace

TEST_CASE("MetadataRepository tag writes refresh cached corpus stats",
          "[unit][metadata][repository][metadata][corpus-stats]") {
    MetadataRepositoryFixture fix;

    auto doc = makeDocumentWithPath("/tmp/tag-stats.txt", "tag-stats-hash");
    auto insert = fix.repository->insertDocument(doc);
    REQUIRE(insert.has_value());
    const int64_t docId = insert.value();

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().tagCount == 0));
    CHECK((warmStats.value().docsWithTags == 0));

    REQUIRE(fix.repository->setMetadata(docId, "tag:genre", MetadataValue("jazz")).has_value());
    auto taggedStats = fix.repository->getCorpusStats();
    REQUIRE(taggedStats.has_value());
    CHECK((taggedStats.value().tagCount == 1));
    CHECK((taggedStats.value().docsWithTags == 1));

    REQUIRE(fix.repository->removeMetadata(docId, "tag:genre").has_value());
    auto removedStats = fix.repository->getCorpusStats();
    REQUIRE(removedStats.has_value());
    CHECK((removedStats.value().tagCount == 0));
    CHECK((removedStats.value().docsWithTags == 0));
}

TEST_CASE("MetadataRepository batch tag writes refresh cached corpus stats",
          "[unit][metadata][repository][metadata][corpus-stats][batch]") {
    MetadataRepositoryFixture fix;

    auto doc = makeDocumentWithPath("/tmp/tag-batch-stats.txt", "tag-batch-stats-hash");
    auto insert = fix.repository->insertDocument(doc);
    REQUIRE(insert.has_value());
    const int64_t docId = insert.value();

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().tagCount == 0));
    CHECK((warmStats.value().docsWithTags == 0));

    std::vector<std::tuple<int64_t, std::string, MetadataValue>> entries = {
        {docId, "tag:genre", MetadataValue("jazz")},
        {docId, "tag:source", MetadataValue("import")},
        {docId, "title", MetadataValue("Batch tag stats")},
    };
    REQUIRE(fix.repository->setMetadataBatch(entries).has_value());

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().tagCount == 2));
    CHECK((stats.value().docsWithTags == 1));
}

TEST_CASE("MetadataRepository batch tag overwrites keep cached corpus stats stable",
          "[unit][metadata][repository][metadata][corpus-stats][batch]") {
    MetadataRepositoryFixture fix;

    auto doc = makeDocumentWithPath("/tmp/tag-batch-overwrite-stats.txt",
                                    "tag-batch-overwrite-stats-hash");
    auto insert = fix.repository->insertDocument(doc);
    REQUIRE(insert.has_value());
    const int64_t docId = insert.value();

    REQUIRE(fix.repository->setMetadata(docId, "tag:genre", MetadataValue("jazz")).has_value());

    std::vector<std::tuple<int64_t, std::string, MetadataValue>> entries = {
        {docId, "tag:genre", MetadataValue("fusion")},
        {docId, "tag:genre", MetadataValue("fusion-live")},
        {docId, "title", MetadataValue("Batch tag overwrite")},
    };
    REQUIRE(fix.repository->setMetadataBatch(entries).has_value());

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().tagCount == 1));
    CHECK((stats.value().docsWithTags == 1));

    auto stored = fix.repository->getMetadata(docId, "tag:genre");
    REQUIRE(stored.has_value());
    REQUIRE(stored.value().has_value());
    CHECK((stored.value()->asString() == "fusion-live"));
}

TEST_CASE(
    "MetadataRepository insertDocumentWithMetadata refreshes cached tag stats for existing doc",
    "[unit][metadata][repository][metadata][corpus-stats]") {
    MetadataRepositoryFixture fix;

    auto doc =
        makeDocumentWithPath("/tmp/insert-with-metadata-tag.txt", "insert-with-metadata-tag-hash");
    auto insert = fix.repository->insertDocument(doc);
    REQUIRE(insert.has_value());

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().tagCount == 0));
    CHECK((warmStats.value().docsWithTags == 0));

    std::vector<std::pair<std::string, MetadataValue>> metadata = {
        {"tag:source", MetadataValue("import")}, {"title", MetadataValue("Cached tag stats")}};
    auto upsert = fix.repository->insertDocumentWithMetadata(doc, metadata, nullptr);
    REQUIRE(upsert.has_value());
    CHECK((upsert.value() == insert.value()));

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().tagCount == 1));
    CHECK((stats.value().docsWithTags == 1));

    auto stored = fix.repository->getMetadata(insert.value(), "tag:source");
    REQUIRE(stored.has_value());
    REQUIRE(stored.value().has_value());
    CHECK((stored.value()->asString() == "import"));
}

TEST_CASE("MetadataRepository insertDocumentWithMetadata keeps corpus stats coherent for new docs",
          "[unit][metadata][repository][metadata][corpus-stats][crud]") {
    MetadataRepositoryFixture fix;
    fix.repository->initializeCounters();

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().docCount == 0));

    auto doc = makeDocumentWithPath("/tmp/corpus/new-note.md", "insert-with-metadata-new-hash");
    doc.fileSize = 777;

    std::vector<std::pair<std::string, MetadataValue>> metadata = {
        {"tag:topic", MetadataValue("notes")}, {"title", MetadataValue("Fresh document")}};
    auto insert = fix.repository->insertDocumentWithMetadata(doc, metadata, nullptr);
    REQUIRE(insert.has_value());

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().docCount == 1));
    CHECK((stats.value().totalSizeBytes == 777));
    CHECK((stats.value().contentExtractedCount == 1));
    CHECK((stats.value().tagCount == 1));
    CHECK((stats.value().docsWithTags == 1));
    auto extIt = stats.value().extensionCounts.find(".md");
    REQUIRE((extIt != stats.value().extensionCounts.end()));
    CHECK((extIt->second == 1));
}

TEST_CASE("MetadataRepository updateDocument refreshes cached corpus stats and extracted counters",
          "[unit][metadata][repository][metadata][corpus-stats][crud]") {
    MetadataRepositoryFixture fix;
    fix.repository->initializeCounters();

    auto doc = makeDocumentWithPath("/tmp/corpus/original.md", "update-corpus-stats-hash");
    doc.fileSize = 100;
    doc.contentExtracted = false;
    doc.extractionStatus = ExtractionStatus::Pending;

    auto insert = fix.repository->insertDocument(doc);
    REQUIRE(insert.has_value());
    doc.id = insert.value();

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().totalSizeBytes == 100));
    CHECK((warmStats.value().contentExtractedCount == 0));
    auto warmExtIt = warmStats.value().extensionCounts.find(".md");
    REQUIRE((warmExtIt != warmStats.value().extensionCounts.end()));
    CHECK((warmExtIt->second == 1));

    doc.filePath = "/tmp/corpus/nested/code/original.cpp";
    doc.fileName = std::filesystem::path(doc.filePath).filename().string();
    doc.fileExtension = std::filesystem::path(doc.filePath).extension().string();
    doc.fileSize = 900;
    doc.modifiedTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.indexedTime = doc.modifiedTime;
    doc.contentExtracted = true;
    doc.extractionStatus = ExtractionStatus::Success;
    populatePathDerivedFields(doc);

    REQUIRE(fix.repository->updateDocument(doc).has_value());
    CHECK((fix.repository->getCachedExtractedCount() == 1));

    auto updated = fix.repository->getDocument(doc.id);
    REQUIRE(updated.has_value());
    REQUIRE(updated.value().has_value());
    CHECK((updated.value()->fileExtension == ".cpp"));
    CHECK((updated.value()->fileSize == 900));
    CHECK((updated.value()->contentExtracted));

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().docCount == 1));
    CHECK((stats.value().totalSizeBytes == 900));
    CHECK((stats.value().contentExtractedCount == 1));
    auto cppIt = stats.value().extensionCounts.find(".cpp");
    REQUIRE((cppIt != stats.value().extensionCounts.end()));
    CHECK((cppIt->second == 1));
    CHECK((stats.value().extensionCounts.find(".md") == stats.value().extensionCounts.end()));
}

TEST_CASE("MetadataRepository insertDocumentWithMetadata preserves cached counters on rollback",
          "[unit][metadata][repository][metadata][corpus-stats][rollback]") {
    MetadataRepositoryFixture fix;
    fix.repository->initializeCounters();

    auto doc = makeDocumentWithPath("/tmp/corpus/rollback-note.md", "rollback-insert-metadata");
    doc.fileSize = 321;

    REQUIRE(fix.installMetadataInsertAbortTrigger("abort_metadata_insert_for_counter_rollback")
                .has_value());

    std::vector<std::pair<std::string, MetadataValue>> metadata = {
        {"tag:topic", MetadataValue("rollback")}, {"title", MetadataValue("Should fail")}};
    auto insert = fix.repository->insertDocumentWithMetadata(doc, metadata, nullptr);
    REQUIRE_FALSE(insert.has_value());
    CHECK((insert.error().message.find("constraint failed") != std::string::npos));
    CHECK((insert.error().message.find("injected metadata insert failure") != std::string::npos));
    CHECK((fix.repository->getCachedDocumentCount() == 0));
    CHECK((fix.repository->getCachedExtractedCount() == 0));

    auto persisted = fix.repository->getDocumentByHash("rollback-insert-metadata");
    REQUIRE(persisted.has_value());
    CHECK_FALSE(persisted.value().has_value());
}

TEST_CASE("MetadataRepository insertDocumentWithMetadata does not amplify lock retries",
          "[unit][metadata][repository][metadata][contention]") {
    const auto dbPath = tempDbPath("metadata_repo_insert_with_metadata_lock_");

    ConnectionPoolConfig repoCfg;
    repoCfg.minConnections = 1;
    repoCfg.maxConnections = 1;
    repoCfg.busyTimeout = std::chrono::milliseconds(10);
    auto repoPool = std::make_unique<ConnectionPool>(dbPath.string(), repoCfg);
    REQUIRE((repoPool->initialize().has_value()));

    auto repository = std::make_unique<MetadataRepository>(
        *repoPool, nullptr, MetadataRepository::SchemaBootstrapMode::AssumeReady);

    ConnectionPoolConfig lockerCfg;
    lockerCfg.minConnections = 1;
    lockerCfg.maxConnections = 1;
    lockerCfg.busyTimeout = std::chrono::milliseconds(10);
    auto lockerPool = std::make_unique<ConnectionPool>(dbPath.string(), lockerCfg);
    REQUIRE((lockerPool->initialize().has_value()));

    auto heldConnResult = lockerPool->acquire();
    REQUIRE((heldConnResult.has_value()));
    auto heldConn = std::move(heldConnResult.value());
    REQUIRE(((*heldConn)->execute("BEGIN IMMEDIATE").has_value()));

    auto doc = makeDocumentWithPath("/tmp/corpus/locked-insert-note.md",
                                    "locked-insert-with-metadata-hash");
    std::vector<std::pair<std::string, MetadataValue>> metadata = {
        {"tag:topic", MetadataValue("locked")},
        {"title", MetadataValue("Locked insert")},
        {"title", MetadataValue("Locked insert newest")}};

    const auto start = std::chrono::steady_clock::now();
    auto insert = repository->insertDocumentWithMetadata(doc, metadata, nullptr);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);

    REQUIRE_FALSE(insert.has_value());
    CHECK((insert.error().message.find("locked") != std::string::npos));
    CHECK((elapsed < std::chrono::milliseconds(3000)));

    REQUIRE(((*heldConn)->execute("ROLLBACK").has_value()));

    lockerPool->shutdown();
    lockerPool.reset();
    repository.reset();
    repoPool->shutdown();
    repoPool.reset();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository deleteDocumentsBatch keeps cached counters and tag stats aligned",
          "[unit][metadata][repository][metadata][corpus-stats][crud]") {
    MetadataRepositoryFixture fix;
    fix.repository->initializeCounters();

    auto doomed = makeDocumentWithPath("/tmp/corpus/doomed.md", "delete-corpus-doomed-hash");
    doomed.fileSize = 150;
    auto survivor = makeDocumentWithPath("/tmp/corpus/survivor.txt", "delete-corpus-survivor-hash");
    survivor.fileSize = 250;
    survivor.contentExtracted = false;
    survivor.extractionStatus = ExtractionStatus::Pending;

    auto doomedInsert = fix.repository->insertDocument(doomed);
    auto survivorInsert = fix.repository->insertDocument(survivor);
    REQUIRE(doomedInsert.has_value());
    REQUIRE(survivorInsert.has_value());
    const auto doomedId = doomedInsert.value();

    REQUIRE(
        fix.repository->setMetadata(doomedId, "tag:kind", MetadataValue("temporary")).has_value());
    REQUIRE(
        fix.repository->insertContent(DocumentContent{doomedId, "doomed content", 14, "test", "en"})
            .has_value());
    REQUIRE(fix.repository
                ->indexDocumentContent(doomedId, doomed.fileName, "doomed content", doomed.mimeType)
                .has_value());
    REQUIRE(
        fix.repository->updateDocumentEmbeddingStatusByHash(doomed.sha256Hash, true, "embed-model")
            .has_value());

    auto warmStats = fix.repository->getCorpusStats();
    REQUIRE(warmStats.has_value());
    CHECK((warmStats.value().docCount == 2));
    CHECK((warmStats.value().tagCount == 1));
    CHECK((warmStats.value().docsWithTags == 1));
    CHECK((warmStats.value().embeddingCount == 1));
    CHECK((warmStats.value().ftsIndexedCount == 1));
    CHECK((warmStats.value().contentExtractedCount == 1));

    auto deleted = fix.repository->deleteDocumentsBatch({doomedId, 999999});
    REQUIRE(deleted.has_value());
    CHECK((deleted.value() == 1));
    CHECK((fix.repository->getCachedDocumentCount() == 1));
    CHECK((fix.repository->getCachedExtractedCount() == 0));
    CHECK((fix.repository->getCachedIndexedCount() == 0));
    CHECK((fix.repository->getCachedEmbeddedCount() == 0));

    auto stats = fix.repository->getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK((stats.value().docCount == 1));
    CHECK((stats.value().totalSizeBytes == 250));
    CHECK((stats.value().contentExtractedCount == 0));
    CHECK((stats.value().embeddingCount == 0));
    CHECK((stats.value().ftsIndexedCount == 0));
    CHECK((stats.value().tagCount == 0));
    CHECK((stats.value().docsWithTags == 0));
    auto txtIt = stats.value().extensionCounts.find(".txt");
    REQUIRE((txtIt != stats.value().extensionCounts.end()));
    CHECK((txtIt->second == 1));
}

TEST_CASE("MetadataRepository deleteDocumentsBatch preserves cached counters on rollback",
          "[unit][metadata][repository][metadata][corpus-stats][rollback]") {
    MetadataRepositoryFixture fix;
    fix.repository->initializeCounters();

    auto doomed = makeDocumentWithPath("/tmp/corpus/rollback-doomed.md", "rollback-doomed-hash");
    auto blocker =
        makeDocumentWithPath("/tmp/corpus/rollback-blocker.txt", "rollback-blocker-hash");
    blocker.contentExtracted = false;
    blocker.extractionStatus = ExtractionStatus::Pending;

    auto doomedInsert = fix.repository->insertDocument(doomed);
    auto blockerInsert = fix.repository->insertDocument(blocker);
    REQUIRE(doomedInsert.has_value());
    REQUIRE(blockerInsert.has_value());
    const auto doomedId = doomedInsert.value();
    const auto blockerId = blockerInsert.value();

    REQUIRE(
        fix.repository->setMetadata(doomedId, "tag:rollback", MetadataValue("yes")).has_value());
    REQUIRE(fix.repository
                ->insertContent(DocumentContent{doomedId, "rollback content", 16, "test", "en"})
                .has_value());
    REQUIRE(
        fix.repository
            ->indexDocumentContent(doomedId, doomed.fileName, "rollback content", doomed.mimeType)
            .has_value());
    REQUIRE(
        fix.repository->updateDocumentEmbeddingStatusByHash(doomed.sha256Hash, true, "embed-model")
            .has_value());

    REQUIRE(
        fix.installDocumentDeleteAbortTrigger(blockerId, "abort_second_delete_for_counter_rollback")
            .has_value());

    auto deleted = fix.repository->deleteDocumentsBatch({doomedId, blockerId});
    REQUIRE_FALSE(deleted.has_value());
    CHECK((deleted.error().message.find("constraint failed") != std::string::npos));
    CHECK((fix.repository->getCachedDocumentCount() == 2));
    CHECK((fix.repository->getCachedExtractedCount() == 1));
    CHECK((fix.repository->getCachedIndexedCount() == 1));
    CHECK((fix.repository->getCachedEmbeddedCount() == 1));

    auto doomedAfter = fix.repository->getDocument(doomedId);
    auto blockerAfter = fix.repository->getDocument(blockerId);
    REQUIRE(doomedAfter.has_value());
    REQUIRE(blockerAfter.has_value());
    REQUIRE((doomedAfter.value().has_value()));
    REQUIRE((blockerAfter.value().has_value()));
}

TEST_CASE("Series add merges omitted prior metadata and tags on non-CAS and CAS updates",
          "[unit][metadata][repository][series-metadata-merge]") {
    MetadataRepositoryFixture fix;

    SECTION("non-CAS series update preserves omitted keys in metadata table and path heads") {
        auto v1 = makeDocumentWithPath("notes/board.md", "hash-board-v1");
        std::vector<BatchDocumentInsert> batch1;
        batch1.push_back(BatchDocumentInsert{
            .info = v1,
            .tags = {{"task", MetadataValue("pbi-099")},
                     {"phase", MetadataValue("start")},
                     {"tag:active", MetadataValue("active")}},
        });
        auto r1 = fix.repository->batchInsertDocumentsWithMetadata(batch1);
        REQUIRE(r1.has_value());
        REQUIRE(r1.value().size() == 1);
        REQUIRE(fix.repository->recordDocumentPath(v1, r1.value()[0].documentId, batch1[0].tags)
                    .has_value());

        auto v2 = makeDocumentWithPath("notes/board.md", "hash-board-v2");
        std::vector<BatchDocumentInsert> batch2;
        batch2.push_back(BatchDocumentInsert{
            .info = v2,
            .tags = {{"phase", MetadataValue("complete")}},
        });
        auto r2 = fix.repository->batchInsertDocumentsWithMetadata(batch2);
        REQUIRE(r2.has_value());
        REQUIRE(r2.value().size() == 1);
        REQUIRE(fix.repository->recordDocumentPath(v2, r2.value()[0].documentId, batch2[0].tags)
                    .has_value());

        auto metaRes = fix.repository->getAllMetadata(r2.value()[0].documentId);
        REQUIRE(metaRes.has_value());
        CHECK(metaRes.value().at("task").asString() == "pbi-099");
        CHECK(metaRes.value().at("phase").asString() == "complete");
        CHECK(metaRes.value().at("tag:active").asString() == "active");

        DocumentQueryOptions q;
        q.metadataFilters.emplace_back("task", "pbi-099");
        q.metadataFilters.emplace_back("phase", "complete");
        q.tags = {"active"};
        auto docs = fix.repository->queryDocuments(q);
        REQUIRE(docs.has_value());
        REQUIRE(docs.value().size() == 1);
        CHECK(docs.value()[0].sha256Hash == "hash-board-v2");
    }

    SECTION("CAS series update preserves omitted keys in metadata table and path heads") {
        auto v1 = makeDocumentWithPath("notes/cas-board.md", "hash-cas-v1");
        std::vector<std::pair<std::string, MetadataValue>> tags1 = {
            {"task", MetadataValue("pbi-100")},
            {"owner", MetadataValue("alice")},
            {"phase", MetadataValue("start")},
            {"tag:pinned", MetadataValue("pinned")},
        };
        auto cas1 = fix.repository->insertDocumentWithMetadataCas(v1, tags1, "none");
        REQUIRE(cas1.has_value());

        auto v2 = makeDocumentWithPath("notes/cas-board.md", "hash-cas-v2");
        std::vector<std::pair<std::string, MetadataValue>> tags2 = {
            {"phase", MetadataValue("checkpoint")},
        };
        auto cas2 = fix.repository->insertDocumentWithMetadataCas(v2, tags2, "hash-cas-v1");
        REQUIRE(cas2.has_value());

        auto metaRes = fix.repository->getAllMetadata(cas2.value());
        REQUIRE(metaRes.has_value());
        CHECK(metaRes.value().at("task").asString() == "pbi-100");
        CHECK(metaRes.value().at("owner").asString() == "alice");
        CHECK(metaRes.value().at("phase").asString() == "checkpoint");
        CHECK(metaRes.value().at("tag:pinned").asString() == "pinned");

        DocumentQueryOptions q;
        q.metadataFilters.emplace_back("task", "pbi-100");
        q.metadataFilters.emplace_back("owner", "alice");
        q.metadataFilters.emplace_back("phase", "checkpoint");
        q.tags = {"pinned"};
        auto docs = fix.repository->queryDocuments(q);
        REQUIRE(docs.has_value());
        REQUIRE(docs.value().size() == 1);
        CHECK(docs.value()[0].sha256Hash == "hash-cas-v2");
    }

    SECTION("auto-managed metadata keys are not inherited across versions") {
        auto v1 = makeDocumentWithPath("notes/auto-managed.md", "hash-auto-v1");
        std::vector<std::pair<std::string, MetadataValue>> tags1 = {
            {"task", MetadataValue("pbi-101")},
            {"snapshot_id", MetadataValue("snap-1")},
            {"snapshot_time", MetadataValue("1700000000")},
            {"snapshot_label", MetadataValue("nightly")},
            {"mime_type", MetadataValue("text/plain")},
            {"no_embeddings", MetadataValue("1")},
        };
        auto cas1 = fix.repository->insertDocumentWithMetadataCas(v1, tags1, "none");
        REQUIRE(cas1.has_value());

        auto v2 = makeDocumentWithPath("notes/auto-managed.md", "hash-auto-v2");
        std::vector<std::pair<std::string, MetadataValue>> tags2 = {
            {"phase", MetadataValue("complete")},
        };
        auto cas2 = fix.repository->insertDocumentWithMetadataCas(v2, tags2, "hash-auto-v1");
        REQUIRE(cas2.has_value());

        auto metaRes = fix.repository->getAllMetadata(cas2.value());
        REQUIRE(metaRes.has_value());
        CHECK(metaRes.value().at("task").asString() == "pbi-101");
        CHECK(metaRes.value().at("phase").asString() == "complete");
        CHECK_FALSE(metaRes.value().contains("snapshot_id"));
        CHECK_FALSE(metaRes.value().contains("snapshot_time"));
        CHECK_FALSE(metaRes.value().contains("snapshot_label"));
        CHECK_FALSE(metaRes.value().contains("mime_type"));
        CHECK_FALSE(metaRes.value().contains("no_embeddings"));
    }

    SECTION("multi-version same-path batch carries forward metadata within the batch") {
        auto v1 = makeDocumentWithPath("notes/batch-series.md", "hash-batch-v1");
        std::vector<BatchDocumentInsert> seedBatch;
        seedBatch.push_back(BatchDocumentInsert{
            .info = v1,
            .tags = {{"task", MetadataValue("pbi-102")}},
        });
        auto r1 = fix.repository->batchInsertDocumentsWithMetadata(seedBatch);
        REQUIRE(r1.has_value());
        REQUIRE(fix.repository->recordDocumentPath(v1, r1.value()[0].documentId, seedBatch[0].tags)
                    .has_value());

        auto v2 = makeDocumentWithPath("notes/batch-series.md", "hash-batch-v2");
        auto v3 = makeDocumentWithPath("notes/batch-series.md", "hash-batch-v3");
        std::vector<BatchDocumentInsert> multiBatch;
        multiBatch.push_back(BatchDocumentInsert{
            .info = v2,
            .tags = {{"owner", MetadataValue("bob")}},
        });
        multiBatch.push_back(BatchDocumentInsert{
            .info = v3,
            .tags = {{"phase", MetadataValue("complete")}},
        });
        auto r23 = fix.repository->batchInsertDocumentsWithMetadata(multiBatch);
        REQUIRE(r23.has_value());
        REQUIRE(r23.value().size() == 2);

        auto v3Meta = fix.repository->getAllMetadata(r23.value()[1].documentId);
        REQUIRE(v3Meta.has_value());
        CHECK(v3Meta.value().at("task").asString() == "pbi-102");
        CHECK(v3Meta.value().at("owner").asString() == "bob");
        CHECK(v3Meta.value().at("phase").asString() == "complete");
    }

    SECTION("single-txn batch insert atomically records path head, content, and FTS5") {
        auto doc = makeDocumentWithPath("notes/atomic-inline.md", "hash-atomic-inline-1");
        BatchContentEntry contentEntry;
        contentEntry.title = doc.fileName;
        contentEntry.contentText = "Quantum entanglement verification sentinel phrase";
        contentEntry.mimeType = "text/markdown";
        contentEntry.extractionMethod = "inline_store_sync";

        std::vector<BatchDocumentInsert> batch;
        batch.push_back(BatchDocumentInsert{
            .info = doc,
            .tags = {{"topic", MetadataValue("physics")}},
            .updatePathTreeInTransaction = true,
            .initializePathSeriesInTransaction = true,
            .recordPathHeadInTransaction = true,
            .inlineContent = std::move(contentEntry),
        });
        auto res = fix.repository->batchInsertDocumentsWithMetadata(batch);
        REQUIRE(res.has_value());
        REQUIRE(res.value().size() == 1);
        CHECK(res.value()[0].pathHeadRecorded);
        CHECK(res.value()[0].inlineContentIndexed);

        const int64_t docId = res.value()[0].documentId;
        auto storedContent = fix.repository->getContent(docId);
        REQUIRE(storedContent.has_value());
        REQUIRE(storedContent.value().has_value());
        CHECK(storedContent.value()->contentText ==
              "Quantum entanglement verification sentinel phrase");

        auto ftsRes = fix.repository->search("entanglement", 10);
        REQUIRE(ftsRes.has_value());
        REQUIRE(ftsRes.value().results.size() == 1);
        CHECK(ftsRes.value().results[0].document.id == docId);

        DocumentQueryOptions q;
        q.metadataFilters.emplace_back("topic", "physics");
        auto docs = fix.repository->queryDocuments(q);
        REQUIRE(docs.has_value());
        REQUIRE(docs.value().size() == 1);
        CHECK(docs.value()[0].id == docId);
    }
}
